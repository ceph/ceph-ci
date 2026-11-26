// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// ceph-qos: each tick an owner notifies a group's shards with the cap level
// and computes the next from the members' acks. A non-expiring lock plus a
// watch on the control object marks the owner; a lock whose holder no
// longer watches is broken by a peer, and the old holder notices on its next
// per-tick read of the control object.
//
// One thread runs an io_context, so daemon state needs no locks; all I/O is
// asynchronous neorados. A control coroutine discovers groups and balances
// them between daemons, one step at a time; each owned group ticks in a
// coroutine of its own, so its ticks never wait on discovery, takeovers or
// another group's I/O.

#include "cls/lock/cls_lock_types.h"
#include "common/Clock.h"
#include "common/ceph_argparse.h"
#include "common/ceph_time.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/error_code.h"
#include "global/global_init.h"
#include "global/signal_handler.h"
#include "include/neorados/RADOS.hpp"
#include "include/rados/librados.hpp"
#include "include/rbd_types.h"
#include "include/stringify.h"
#include "neorados/cls/lock.h"
#include "qos/Controller.h"
#include "qos/Types.h"

#include <boost/asio/as_tuple.hpp>
#include <boost/asio/basic_waitable_timer.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/deferred.hpp>
#include <boost/asio/experimental/parallel_group.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>

#include <algorithm>
#include <atomic>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <tuple>
#include <vector>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_ceph_qos
#undef dout_prefix
#define dout_prefix *_dout << "ceph-qos: " << __func__ << ": "

namespace qos = ceph::qos;
namespace asio = boost::asio;

namespace {

using Clock = ceph::mono_clock;
using Timer = asio::basic_waitable_timer<Clock>;
using asio::awaitable;
// errors are values, never exceptions: an expired notify returns -ETIMEDOUT
// together with the acks it collected
constexpr auto use_tuple = asio::as_tuple(asio::use_awaitable);

using OmapVals = boost::container::flat_map<std::string, bufferlist>;
using WatcherId = std::pair<uint64_t, uint64_t>;   // (gid, cookie)
using Acks = boost::container::flat_map<WatcherId, bufferlist>;
using Missed = boost::container::flat_set<WatcherId>;

constexpr uint32_t KEEP_TICKS = 3;
constexpr uint32_t RESHARD_TICKS = 3;
constexpr auto BALANCE_INTERVAL = std::chrono::seconds(15);
constexpr auto POOL_BACKOFF_MIN = std::chrono::seconds(15);
constexpr auto POOL_BACKOFF_MAX = std::chrono::minutes(5);
constexpr auto GROUP_BACKOFF = std::chrono::minutes(1);
constexpr uint64_t MAX_KEYS_PER_READ = 1024;

int to_r(const boost::system::error_code& ec) {
  return ceph::from_error_code(ec);
}

// a coroutine that escapes with an exception is a bug: abort, the service
// manager restarts us
void abort_on_exception(std::exception_ptr e) {
  ceph_assert(!e);
}

std::atomic<bool> g_stop = false;

struct Member {
  uint64_t gid = 0;
  uint64_t cookie = 0;
  qos::AckPayload ack;   // all zero for an idle member
  Clock::time_point reported;

  bool operator<(const Member& rhs) const {
    return gid < rhs.gid || (gid == rhs.gid && cookie < rhs.cookie);
  }
};

// a pool whose ops time out is skipped for a delay that doubles with each
// timeout and starts over after POOL_BACKOFF_MAX without one
struct Backoff {
  Clock::time_point until;
  Clock::duration delay = Clock::duration::zero();

  void timed_out() {
    auto now = Clock::now();
    if (delay == Clock::duration::zero() || now - until >= POOL_BACKOFF_MAX) {
      delay = POOL_BACKOFF_MIN;
    } else {
      delay = std::min<Clock::duration>(2 * delay, POOL_BACKOFF_MAX);
    }
    until = now + delay;
  }
};

// owned groups watch their control object: peers see the owner alive
struct Group {
  Group(asio::io_context& context, const neorados::IOContext& ioc,
        const std::string& id)
    : ioc(ioc), id(id),
      control_oid(qos::control_oid(qos::KIND_RBD_GROUP, id)),
      timer(context) {
  }

  neorados::IOContext ioc;
  std::string id;
  std::string control_oid;
  Timer timer;              // of its run_group
  bool owned = false;
  // its run_group is alive: not taken again before that one has returned.
  // Only the control coroutine takes and releases, and never a busy group,
  // so after an await !owned means this ownership was lost
  bool busy = false;
  bool watch_failed = false;
  Clock::time_point backoff_until;
  uint64_t watch_handle = 0;
  bufferlist status_bl;     // the last tick's encoded status, for notifiers

  qos::Spec spec;
  bufferlist spec_bl;
  qos::Level level;
  // ticks a new owner keeps the members' caps, until it hears from all
  uint32_t keep_ticks = 0;
  qos::Controller iops_controller;
  qos::Controller bps_controller;
  uint32_t reshard_ticks = 0;
  uint64_t removed_generation = 0;    // all old shards removed for it

  // members per shard, sorted by (gid, cookie)
  std::vector<std::vector<Member>> shard_members;
  std::vector<Clock::time_point> shard_backoff;
  qos::Status status;
};

struct Registry {
  std::string name;
  int64_t pool_id = 0;
  neorados::IOContext ioc;
  uint64_t watch_handle = 0;
  bool watch_error = false;
  bool rescan = false;
  bool seen = false;
  std::map<std::string, std::shared_ptr<Group>> groups;
};

// members not heard from this tick keep their caps: what they may still
// use comes off the budget of those that are, instead of being given out
// again. That is their whole cap while it holds them, else their last
// usage.
struct Reserved {
  uint64_t use = 0;
  uint64_t used = 0;       // their last usage, for the status
  uint32_t limited = 0;

  void add(uint64_t member_used, uint64_t cap, uint64_t own_limit,
           bool held) {
    uint64_t bound = (cap != 0 ? cap : UINT64_MAX);
    if (own_limit != 0) {
      bound = std::min(bound, own_limit);
    }
    use += (held && cap != 0 ? bound : std::min(member_used, bound));
    used += member_used;
    limited += held;
  }
  // the controller reads a budget of 0 as no limit
  uint64_t budget_left(uint64_t limit) const {
    return limit == 0 ? 0 :
           std::max<uint64_t>(1, limit - std::min(limit, use));
  }
};

// returns false if an ack does not decode
bool parse_acks(const Acks& acks, std::vector<Member>* fresh) {
  try {
    for (auto& [key, ack] : acks) {   // sorted by (gid, cookie)
      Member member{key.first, key.second};
      if (ack.length() > 0) {
        auto it = ack.cbegin();
        decode(member.ack, it);
      }
      fresh->push_back(member);
    }
  } catch (const buffer::error& err) {
    derr << "failed to decode notify ack: " << err.what() << dendl;
    return false;
  }
  return true;
}

class Daemon {
public:
  int init();
  int run();
  // from any thread
  void wake() {
    asio::post(m_context, [this] { m_wake.cancel(); });
  }

private:
  asio::io_context m_context;
  Timer m_wake{m_context};   // the control coroutine's wait
  bool m_rescan = false;
  // the service daemon and pool applications; neorados shares its client
  librados::Rados m_rados;
  std::optional<neorados::RADOS> m_neo;
  std::string m_name;
  std::string m_cookie = "ceph-qos";
  std::map<std::string, std::shared_ptr<Registry>> m_registries;
  qos::ControllerConfig m_iops_config;
  qos::ControllerConfig m_bps_config;
  uint64_t m_tick_overruns = 0;
  std::map<int64_t, Backoff> m_pool_backoff;
  bool m_blocklisted = false;

  void load_config();
  awaitable<void> control_loop();
  awaitable<void> shut_down();
  awaitable<void> discover();
  awaitable<int> list_keys(const neorados::IOContext& ioc,
                           const std::string& oid, const std::string& prefix,
                           std::vector<std::string>* keys);
  awaitable<int> scan_registry(std::shared_ptr<Registry> registry);
  awaitable<void> registry_events(std::shared_ptr<Registry> registry,
                                  uint64_t cookie);
  void request_rescan(Registry& registry);
  bool backed_off(int64_t pool_id, Clock::time_point now);
  void pool_timed_out(int64_t pool_id);
  void check(int r);
  void backoff_on_timeout(Group& group, int r);
  awaitable<void> balance(Registry& registry);
  awaitable<void> try_take(std::shared_ptr<Group> group);
  awaitable<bool> break_dead_owner(std::shared_ptr<Group> group,
                                   rados::cls::lock::locker_id_t locker,
                                   rados::cls::lock::locker_info_t info);
  awaitable<void> release(std::shared_ptr<Group> group);
  awaitable<void> lose(std::shared_ptr<Group> group);
  awaitable<int> watch(std::shared_ptr<Group> group);
  awaitable<void> group_events(std::shared_ptr<Group> group,
                               uint64_t cookie);
  awaitable<void> rewatch_failed();

  awaitable<int> read(const neorados::IOContext& ioc, const std::string& oid,
                      neorados::ReadOp op);
  awaitable<int> write(const neorados::IOContext& ioc,
                       const std::string& oid, neorados::WriteOp op);

  awaitable<void> run_group(std::shared_ptr<Group> group);
  awaitable<void> tick(std::shared_ptr<Group> group);
  bool account_replies(Group& group, const qos::Spec& spec,
                       const std::vector<uint32_t>& sent,
                       const std::vector<boost::system::error_code>& ecs,
                       const std::vector<Acks>& acks,
                       const std::vector<Missed>& missed);
  awaitable<bool> apply_control_read(std::shared_ptr<Group> group, int r,
                                     OmapVals& vals);
  awaitable<void> remove_old_shards(std::shared_ptr<Group> group,
                                    qos::Spec spec);
  awaitable<void> write_spec(std::shared_ptr<Group> group);

  void update_service_status();
};

std::atomic<Daemon*> g_daemon = nullptr;

void handle_signal(int signum) {
  g_stop = true;
  if (auto daemon = g_daemon.load(); daemon != nullptr) {
    daemon->wake();
  }
}

int Daemon::init() {
  int r = m_rados.init_with_context(g_ceph_context);
  if (r < 0) {
    derr << "failed to initialize rados: " << cpp_strerror(r) << dendl;
    return r;
  }
  r = m_rados.connect();
  if (r < 0) {
    derr << "failed to connect: " << cpp_strerror(r) << dendl;
    return r;
  }
  m_neo.emplace(neorados::RADOS::make_with_librados(m_rados));

  m_name = g_conf()->name.to_str();
  r = m_rados.service_daemon_register(
    "ceph-qos", stringify(m_rados.get_instance_id()), {{"id", m_name}});
  if (r < 0) {
    derr << "failed to register service daemon: " << cpp_strerror(r)
         << dendl;
    return r;
  }

  load_config();
  return 0;
}

void Daemon::load_config() {
  auto& conf = g_ceph_context->_conf;
  m_iops_config.floor = conf.get_val<uint64_t>("ceph_qos_iops_floor");
  m_bps_config.floor = conf.get_val<Option::size_t>("ceph_qos_bps_floor");
}

int Daemon::run() {
  asio::co_spawn(m_context, control_loop(), abort_on_exception);
  m_context.run();   // until shut_down() let every group and watch go
  m_registries.clear();
  return m_blocklisted ? -EBLOCKLISTED : 0;
}

// rewatch, discovery and balancing run one at a time: they walk the
// registries and groups across awaits, and only this coroutine changes them
awaitable<void> Daemon::control_loop() {
  auto discovery_interval = std::chrono::seconds(
    g_conf().get_val<uint64_t>("ceph_qos_discovery_interval"));
  Clock::time_point next_discovery;
  Clock::time_point next_balance;

  while (!g_stop) {
    co_await rewatch_failed();

    auto now = Clock::now();
    bool rescan = std::exchange(m_rescan, false);
    if (now >= next_discovery) {
      co_await discover();
      next_discovery = now + discovery_interval;
      next_balance = now;
    } else if (rescan) {
      for (auto& [key, registry] : m_registries) {
        if (std::exchange(registry->rescan, false) &&
            !backed_off(registry->pool_id, now) &&
            co_await scan_registry(registry) == -ETIMEDOUT) {
          pool_timed_out(registry->pool_id);
        }
      }
      next_balance = now;
    }
    if (now >= next_balance) {
      for (auto& [key, registry] : m_registries) {
        if (!backed_off(registry->pool_id, now)) {
          co_await balance(*registry);
        }
      }
      update_service_status();
      next_balance = now + BALANCE_INTERVAL;
    }

    // flags are set before wake() cancels the timer, and both run on this
    // thread: one set before the wait starts is seen here
    bool failed = false;
    for (auto& [key, registry] : m_registries) {
      for (auto& [id, group] : registry->groups) {
        failed |= group->watch_failed;
      }
    }
    if (!g_stop && !m_rescan && !failed) {
      m_wake.expires_at(std::min(next_discovery, next_balance));
      co_await m_wake.async_wait(use_tuple);
    }
  }
  co_await shut_down();
}

// hand groups over now instead of when the watches time out; m_context
// runs until the last tick and watch coroutine has returned
awaitable<void> Daemon::shut_down() {
  for (auto& [key, registry] : m_registries) {
    for (auto& [id, group] : registry->groups) {
      co_await release(group);
    }
    if (registry->watch_handle != 0) {
      co_await m_neo->unwatch(std::exchange(registry->watch_handle, 0),
                              registry->ioc, use_tuple);
    }
  }
}

awaitable<void> Daemon::discover() {
  dout(10) << dendl;

  auto pools = co_await m_neo->list_pools(asio::use_awaitable);
  for (auto& [key, registry] : m_registries) {
    registry->seen = false;
  }

  auto now = Clock::now();
  std::set<int64_t> kept;
  for (auto& [pool_id, pool_name] : pools) {
    // on a failed read keep what is known about the pool until a later scan
    auto keep_pool = [&kept, pool_id=pool_id] { kept.insert(pool_id); };
    if (backed_off(pool_id, now)) {
      keep_pool();
      continue;
    }

    // librados for the applications, from the current osdmap: it waits for
    // the latest one only for a pool missing from it, which just listed it
    librados::IoCtx io_ctx;
    int r = m_rados.ioctx_create2(pool_id, io_ctx);
    if (r < 0) {
      derr << "failed to open pool " << pool_name << ": " << cpp_strerror(r)
           << dendl;
      keep_pool();
      continue;
    }
    std::set<std::string> apps;
    r = io_ctx.application_list(&apps);
    if (r < 0) {
      derr << "failed to list applications of pool " << pool_name << ": "
           << cpp_strerror(r) << dendl;
      keep_pool();
      continue;
    } else if (apps.count("rbd") == 0) {
      continue;
    }

    std::vector<std::string> namespaces;
    neorados::IOContext pool_ioc(pool_id);
    r = co_await list_keys(pool_ioc, RBD_NAMESPACE, "name_", &namespaces);
    if (r == -EOPNOTSUPP) {
      continue;   // no omap (an erasure coded data pool): no registry
    } else if (r < 0 && r != -ENOENT) {
      derr << "failed to list namespaces of pool " << pool_name << ": "
           << cpp_strerror(r) << dendl;
      check(r);
      if (r == -ETIMEDOUT) {
        pool_timed_out(pool_id);
      }
      keep_pool();
      continue;
    }
    namespaces.insert(namespaces.begin(), "");
    for (auto& ns : namespaces) {
      std::string key = stringify(pool_id) + "/" + ns;
      auto it = m_registries.find(key);
      if (it == m_registries.end()) {
        auto registry = std::make_shared<Registry>();
        registry->name = pool_name + "/" + ns;
        registry->pool_id = pool_id;
        registry->ioc = neorados::IOContext(pool_id, ns);
        it = m_registries.emplace(key, std::move(registry)).first;
      }
      r = co_await scan_registry(it->second);
      if (r == -ETIMEDOUT) {
        pool_timed_out(pool_id);
        keep_pool();
        break;
      }
    }
  }

  for (auto& [key, registry] : m_registries) {
    registry->seen |= (kept.count(registry->pool_id) > 0);
    if (registry->seen) {
      continue;
    }
    for (auto& [id, group] : registry->groups) {
      co_await release(group);
    }
    if (registry->watch_handle != 0) {
      co_await m_neo->unwatch(std::exchange(registry->watch_handle, 0),
                              registry->ioc, use_tuple);
    }
  }
  std::erase_if(m_registries, [](auto& item) { return !item.second->seen; });
}

// the keys of oid with prefix, the prefix stripped
awaitable<int> Daemon::list_keys(const neorados::IOContext& ioc,
                                 const std::string& oid,
                                 const std::string& prefix,
                                 std::vector<std::string>* keys) {
  for (bool more = true; more; ) {
    std::string after = keys->empty() ? std::string() : prefix + keys->back();
    OmapVals vals;
    neorados::ReadOp op;
    op.get_omap_vals(after, prefix, MAX_KEYS_PER_READ, &vals, &more);
    int r = co_await read(ioc, oid, std::move(op));
    if (r < 0) {
      co_return r;
    }
    more &= !vals.empty();
    for (auto& [key, val] : vals) {
      keys->push_back(key.substr(prefix.size()));
    }
  }
  co_return 0;
}

bool Daemon::backed_off(int64_t pool_id, Clock::time_point now) {
  auto it = m_pool_backoff.find(pool_id);
  return it != m_pool_backoff.end() && now < it->second.until;
}

void Daemon::pool_timed_out(int64_t pool_id) {
  auto& backoff = m_pool_backoff[pool_id];
  backoff.timed_out();
  derr << "ops on pool " << pool_id << " time out, skipping it for "
       << std::chrono::duration_cast<std::chrono::seconds>(
            backoff.delay).count() << "s" << dendl;
}

void Daemon::backoff_on_timeout(Group& group, int r) {
  check(r);
  if (r == -ETIMEDOUT) {
    derr << group.id << ": ops time out, backing off" << dendl;
    group.backoff_until = Clock::now() + GROUP_BACKOFF;
  }
}

void Daemon::check(int r) {
  if (r == -EBLOCKLISTED && !m_blocklisted) {
    // nothing works any more: exit so the service manager restarts us
    derr << "client was blocklisted, exiting" << dendl;
    m_blocklisted = true;
    g_stop = true;
    wake();
  }
}

void Daemon::request_rescan(Registry& registry) {
  registry.rescan = true;
  m_rescan = true;
  wake();
}

awaitable<int> Daemon::scan_registry(std::shared_ptr<Registry> registry) {
  std::vector<std::string> keys;
  int r = co_await list_keys(registry->ioc, qos::DIRECTORY_OID, "", &keys);
  if (r == -ENOENT || r == -EOPNOTSUPP) {
    co_return 0;   // no QoS groups here; dropped as unseen
  } else if (r < 0) {
    derr << registry->name << ": failed to read registry: "
         << cpp_strerror(r) << dendl;
    check(r);
    registry->seen = true;   // keep current state
    co_return r;
  }
  std::set<std::string> ids;
  for (auto& key : keys) {
    auto id = qos::directory_key_id(qos::KIND_RBD_GROUP, key);
    if (!id.empty()) {
      ids.insert(id);
    }
  }
  registry->seen = true;

  // the registry's watchers are the live daemons for it
  if (registry->watch_handle != 0 && registry->watch_error) {
    co_await m_neo->unwatch(std::exchange(registry->watch_handle, 0),
                            registry->ioc, use_tuple);
  }
  if (registry->watch_handle == 0) {
    registry->watch_error = false;
    auto [ec, cookie] = co_await m_neo->watch(
      neorados::Object(qos::DIRECTORY_OID), registry->ioc, use_tuple);
    if (ec) {
      derr << registry->name << ": failed to watch registry: "
           << cpp_strerror(to_r(ec)) << dendl;
      check(to_r(ec));
    } else {
      registry->watch_handle = cookie;
      asio::co_spawn(m_context, registry_events(registry, cookie),
                     abort_on_exception);
    }
  }

  for (auto& [id, group] : registry->groups) {
    if (ids.count(id) == 0) {
      dout(5) << registry->name << ": group " << id << " removed" << dendl;
      co_await release(group);
    }
  }
  std::erase_if(registry->groups,
                [&ids](auto& item) { return ids.count(item.first) == 0; });
  for (auto& id : ids) {
    if (registry->groups.count(id) == 0) {
      registry->groups.emplace(
        id, std::make_shared<Group>(m_context, registry->ioc, id));
    }
  }
  co_return 0;
}

// a group was added or removed: rescan only this registry. Returns once
// the watch was replaced or dropped, or failed
awaitable<void> Daemon::registry_events(std::shared_ptr<Registry> registry,
                                        uint64_t cookie) {
  while (true) {
    boost::system::error_code ec;
    auto notification = co_await m_neo->next_notification(
      cookie, asio::redirect_error(asio::use_awaitable, ec));
    if (ec == asio::error::operation_aborted ||
        registry->watch_handle != cookie) {
      co_return;   // unwatched
    } else if (ec && ec != neorados::errc::notification_overflow) {
      registry->watch_error = true;   // watched again by the rescan
      request_rescan(*registry);
      co_return;
    } else if (!ec) {
      co_await m_neo->notify_ack(neorados::Object(qos::DIRECTORY_OID),
                                 registry->ioc, notification.notify_id,
                                 notification.cookie, {}, use_tuple);
    }
    request_rescan(*registry);
  }
}

awaitable<void> Daemon::balance(Registry& registry) {
  if (registry.groups.empty()) {
    co_return;
  }

  std::vector<neorados::ObjWatcher> watchers;
  neorados::ReadOp op;
  op.list_watchers(&watchers);
  int r = co_await read(registry.ioc, qos::DIRECTORY_OID, std::move(op));
  size_t live = (r == 0 ? std::max<size_t>(1, watchers.size()) : 1);
  size_t target = (registry.groups.size() + live - 1) / live;

  // counted again after each await: a tick can lose a group meanwhile
  auto count_owned = [&registry] {
      size_t owned = 0;
      for (auto& [id, group] : registry.groups) {
        owned += group->owned;
      }
      return owned;
    };
  size_t owned = count_owned();
  for (auto& [id, group] : registry.groups) {
    if (owned == target) {
      co_return;   // nothing left to take or release
    } else if (owned > target && group->owned) {
      dout(5) << registry.name << ": releasing group " << id << dendl;
      co_await release(group);
      owned = count_owned();
    } else if (owned < target && !group->owned && !group->busy &&
               Clock::now() >= group->backoff_until) {
      co_await try_take(group);
      owned = count_owned();
    }
  }
}

awaitable<void> Daemon::try_take(std::shared_ptr<Group> group) {
  namespace lock = neorados::cls::lock;
  std::map<rados::cls::lock::locker_id_t,
           rados::cls::lock::locker_info_t> lockers;
  // the lock holder and the spec in one read; the takeover below compares
  // the spec and level, so a change after this read is caught there
  OmapVals vals;
  neorados::ReadOp read_op;
  read_op.exec(lock::get_info(qos::OWNER_LOCK_NAME, &lockers, nullptr,
                              nullptr));
  read_op.get_omap_vals_by_keys({qos::SPEC_KEY, qos::LEVEL_KEY}, &vals);
  int r = co_await read(group->ioc, group->control_oid, std::move(read_op));
  qos::Spec spec;
  qos::Level level;
  r = (r < 0 ? r : qos::decode_control(vals, &spec, &level));
  backoff_on_timeout(*group, r);
  if (r < 0 || !spec.valid() || level.state != qos::STATE_ENABLED) {
    co_return;
  } else if (!lockers.empty() &&
             !co_await break_dead_owner(group, lockers.begin()->first,
                                        lockers.begin()->second)) {
    co_return;
  }
  auto spec_bl = vals[qos::SPEC_KEY];
  auto level_bl = vals[qos::LEVEL_KEY];

  // QoS objects of a group removed while a setter raced it: not served
  OmapVals dir_vals;
  neorados::ReadOp dir_op;
  dir_op.get_omap_vals_by_keys({"id_" + group->id}, &dir_vals);
  r = co_await read(group->ioc, RBD_GROUP_DIRECTORY, std::move(dir_op));
  backoff_on_timeout(*group, r);
  if (r < 0 || dir_vals.empty()) {
    dout(10) << group->id << ": group not found: " << cpp_strerror(r)
             << dendl;
    co_return;
  }

  // watched before locked: peers never see the lock without the watch
  group->status_bl.clear();
  r = co_await watch(group);
  if (r < 0) {
    derr << group->id << ": failed to watch: " << cpp_strerror(r) << dendl;
    co_return;
  }

  // comparing the level keeps the epoch increasing across racing takeovers
  ++level.owner_epoch;

  vals.clear();
  encode(level, vals[qos::LEVEL_KEY]);
  neorados::WriteOp op;
  op.cmp_omap({{qos::SPEC_KEY, neorados::cmp_op::eq, spec_bl},
               {qos::LEVEL_KEY, neorados::cmp_op::eq, level_bl}});
  op.exec(lock::lock(qos::OWNER_LOCK_NAME, ClsLockType::EXCLUSIVE, m_cookie,
                     "", "ceph-qos", utime_t(), 0));
  op.set_omap(vals);
  r = co_await write(group->ioc, group->control_oid, std::move(op));
  backoff_on_timeout(*group, r);
  if (r < 0) {
    dout(10) << group->id << ": not taken: " << cpp_strerror(r) << dendl;
    co_await lose(group);   // drops the watch
    co_return;
  }

  dout(5) << "took group " << group->id << ", owner_epoch="
          << level.owner_epoch << dendl;
  group->owned = true;
  group->spec = spec;
  group->spec_bl = spec_bl;
  group->level = level;
  group->keep_ticks = KEEP_TICKS;
  group->status = {};
  group->reshard_ticks = 0;
  group->removed_generation = 0;
  group->shard_backoff.clear();
  group->busy = true;
  asio::co_spawn(m_context, run_group(group), abort_on_exception);
}

// breaks the lock of a holder no longer watching, this daemon's too
awaitable<bool> Daemon::break_dead_owner(
    std::shared_ptr<Group> group, rados::cls::lock::locker_id_t locker,
    rados::cls::lock::locker_info_t info) {
  auto address = info.addr.get_legacy_str();
  std::vector<neorados::ObjWatcher> watchers;
  neorados::ReadOp read_op;
  read_op.list_watchers(&watchers);
  int r = co_await read(group->ioc, group->control_oid, std::move(read_op));
  backoff_on_timeout(*group, r);
  if (r < 0) {
    co_return false;
  }
  for (auto& watcher : watchers) {
    if (watcher.addr == address) {
      co_return false;   // alive
    }
  }
  // not blocklisted: a cut off owner sees the lock gone on its next read,
  // and members ignore it once they hear the new owner's higher epoch
  dout(1) << group->id << ": owner " << locker.locker << " at " << address
          << " no longer watches the group, breaking its lock" << dendl;

  neorados::WriteOp op;
  op.exec(neorados::cls::lock::break_lock(qos::OWNER_LOCK_NAME, locker.cookie,
                                          locker.locker));
  r = co_await write(group->ioc, group->control_oid, std::move(op));
  backoff_on_timeout(*group, r);
  if (r < 0 && r != -ENOENT) {
    derr << group->id << ": failed to break the lock: " << cpp_strerror(r)
         << dendl;
    co_return false;
  }
  co_return true;
}

awaitable<void> Daemon::release(std::shared_ptr<Group> group) {
  if (!group->owned) {
    co_return;
  }
  // unlocked before unwatched, as watched before locked
  neorados::WriteOp op;
  op.exec(neorados::cls::lock::unlock(qos::OWNER_LOCK_NAME, m_cookie));
  int r = co_await write(group->ioc, group->control_oid, std::move(op));
  if (r < 0 && r != -ENOENT) {
    derr << group->id << ": failed to release: " << cpp_strerror(r) << dendl;
  }
  if (group->owned) {   // else a tick lost it meanwhile
    co_await lose(group);
  }
}

// every change comes before the first await, so a tick of the group that
// is suspended sees it lost when it resumes
awaitable<void> Daemon::lose(std::shared_ptr<Group> group) {
  group->owned = false;
  group->watch_failed = false;
  group->shard_members.clear();
  group->timer.cancel();
  if (auto handle = std::exchange(group->watch_handle, 0); handle != 0) {
    co_await m_neo->unwatch(handle, group->ioc, use_tuple);
  }
}

awaitable<int> Daemon::watch(std::shared_ptr<Group> group) {
  group->watch_failed = false;
  auto [ec, cookie] = co_await m_neo->watch(
    neorados::Object(group->control_oid), group->ioc, use_tuple,
    std::chrono::seconds(qos::OWNER_TIMEOUT_MS / 1000));
  int r = to_r(ec);
  backoff_on_timeout(*group, r);
  if (r == 0) {
    group->watch_handle = cookie;
    asio::co_spawn(m_context, group_events(group, cookie),
                   abort_on_exception);
  }
  co_return r;
}

// status requests for an owner, and the error that makes it watch again;
// returns once the watch was replaced or dropped, or failed
awaitable<void> Daemon::group_events(std::shared_ptr<Group> group,
                                     uint64_t cookie) {
  while (true) {
    boost::system::error_code ec;
    auto notification = co_await m_neo->next_notification(
      cookie, asio::redirect_error(asio::use_awaitable, ec));
    if (ec == asio::error::operation_aborted ||
        group->watch_handle != cookie) {
      co_return;   // unwatched
    } else if (ec == neorados::errc::notification_overflow) {
      continue;    // those status requests time out
    } else if (ec) {
      group->watch_failed = true;   // rewatch_failed() watches again
      wake();
      co_return;
    }
    co_await m_neo->notify_ack(neorados::Object(group->control_oid),
                               group->ioc, notification.notify_id,
                               notification.cookie, group->status_bl,
                               use_tuple);
  }
}

// peers take an owner without a watch for dead: watch again at once
awaitable<void> Daemon::rewatch_failed() {
  for (auto& [key, registry] : m_registries) {
    for (auto& [id, group] : registry->groups) {
      if (!std::exchange(group->watch_failed, false) || !group->owned) {
        continue;
      }
      dout(5) << group->id << ": watch failed, watching again" << dendl;
      if (auto handle = std::exchange(group->watch_handle, 0); handle != 0) {
        co_await m_neo->unwatch(handle, group->ioc, use_tuple);
      }
      if (!group->owned) {
        continue;   // lost meanwhile
      }
      int r = co_await watch(group);
      if (!group->owned) {
        // lost while watching, before the new handle was set
        if (r == 0 && group->watch_handle != 0) {
          co_await m_neo->unwatch(std::exchange(group->watch_handle, 0),
                                  group->ioc, use_tuple);
        }
      } else if (r < 0) {
        derr << group->id << ": failed to watch again, releasing: "
             << cpp_strerror(r) << dendl;
        co_await release(group);
      }
    }
  }
}

awaitable<int> Daemon::read(const neorados::IOContext& ioc,
                            const std::string& oid, neorados::ReadOp op) {
  auto [ec] = co_await m_neo->execute(neorados::Object(oid), ioc,
                                      std::move(op), nullptr, use_tuple);
  co_return to_r(ec);
}

awaitable<int> Daemon::write(const neorados::IOContext& ioc,
                             const std::string& oid, neorados::WriteOp op) {
  auto [ec] = co_await m_neo->execute(neorados::Object(oid), ioc,
                                      std::move(op), use_tuple);
  co_return to_r(ec);
}

// one per ownership; try_take() set group->busy
awaitable<void> Daemon::run_group(std::shared_ptr<Group> group) {
  auto next = Clock::now();
  while (group->owned) {
    group->timer.expires_at(next);
    co_await group->timer.async_wait(use_tuple);   // lose() cancels it
    if (!group->owned) {
      break;
    }
    co_await tick(group);

    constexpr auto period = std::chrono::milliseconds(qos::TICK_MS);
    next += period;
    if (next < Clock::now()) {
      ++m_tick_overruns;
      next = Clock::now() + period;
    }
  }
  group->busy = false;
}

awaitable<void> Daemon::tick(std::shared_ptr<Group> group) {
  // what this tick removes is decided from the spec it started with
  const qos::Spec spec = group->spec;
  qos::NotifyPayload payload;
  payload.generation = spec.generation;
  payload.owner_epoch = group->level.owner_epoch;
  payload.state = qos::STATE_ENABLED;
  payload.shards = spec.shards;
  payload.iops_level = group->status.iops.level;
  payload.bps_level = group->status.bps.level;
  payload.keep_level = (group->keep_ticks > 0);
  bufferlist bl;
  encode(payload, bl);

  // while shrinking, members on the old shards still need the new count
  uint32_t shards = std::max(spec.shards, spec.old_shards);
  // the OSD takes whole seconds
  constexpr auto timeout = std::chrono::seconds(
    std::max<uint32_t>(1, qos::TICK_MS / 2000));
  group->shard_members.resize(shards);
  group->shard_backoff.resize(shards);

  // all notifies and the control read go out before any reply is awaited
  using NotifyOp = decltype(m_neo->notify(
    neorados::Object(std::string()), group->ioc, bl,
    std::optional<std::chrono::seconds>(), asio::deferred));
  std::vector<NotifyOp> notifies;
  std::vector<uint32_t> sent;
  notifies.reserve(shards);
  sent.reserve(shards);
  auto now = Clock::now();
  for (uint32_t n = 0; n < shards; ++n) {
    if (now >= group->shard_backoff[n]) {
      sent.push_back(n);
      notifies.push_back(m_neo->notify(
        neorados::Object(qos::shard_oid(qos::KIND_RBD_GROUP, group->id,
                                        spec.incarnation, n)),
        group->ioc, bl, timeout, asio::deferred));
    }
  }
  OmapVals vals;
  neorados::ReadOp read_op;
  read_op.get_omap_vals_by_keys({qos::SPEC_KEY, qos::LEVEL_KEY}, &vals);
  read_op.exec(neorados::cls::lock::assert_locked(
    qos::OWNER_LOCK_NAME, ClsLockType::EXCLUSIVE, m_cookie, ""));
  auto control_read = m_neo->execute(
    neorados::Object(group->control_oid), group->ioc, std::move(read_op),
    nullptr, asio::deferred);

  std::vector<boost::system::error_code> ecs;
  std::vector<Acks> acks;
  std::vector<Missed> missed;
  boost::system::error_code read_ec;
  if (notifies.empty()) {
    // a ranged group without operations never completes
    auto [ec] = co_await std::move(control_read)(use_tuple);
    read_ec = ec;
  } else {
    // results come in the order the operations were given
    std::tie(std::ignore, std::ignore, ecs, acks, missed, read_ec) =
      co_await asio::experimental::make_parallel_group(
        asio::experimental::make_parallel_group(std::move(notifies))
          .async_wait(asio::experimental::wait_for_all(), asio::deferred),
        std::move(control_read))
      .async_wait(asio::experimental::wait_for_all(), asio::use_awaitable);
  }
  if (!group->owned) {
    co_return;   // lost meanwhile
  }

  bool remove = account_replies(*group, spec, sent, ecs, acks, missed);
  if (!co_await apply_control_read(group, to_r(read_ec), vals)) {
    co_return;
  }
  if (remove) {
    co_await remove_old_shards(group, spec);
  }
  if (group->owned &&
      group->spec.old_shards > group->spec.shards &&
      group->removed_generation == group->spec.generation) {
    co_await write_spec(group);
  }
}

// returns whether to remove the old shards of a shrink this tick
bool Daemon::account_replies(Group& group, const qos::Spec& spec,
                             const std::vector<uint32_t>& sent,
                             const std::vector<boost::system::error_code>& ecs,
                             const std::vector<Acks>& acks,
                             const std::vector<Missed>& missed) {
  auto& status = group.status;
  uint32_t shards = std::max(spec.shards, spec.old_shards);
  status.members = 0;
  status.timed_out = 0;
  status.max_shard_watchers = 0;
  std::vector<qos::DemandInput> iops_inputs, bps_inputs;
  Reserved reserved_iops, reserved_bps;
  bool heard_all = true;   // from every watcher of every shard
  auto reserve = [&](const std::vector<Member>& members) {
      status.members += members.size();
      for (auto& member : members) {
        reserved_iops.add(member.ack.used_iops, member.ack.iops_cap,
                          member.ack.own_iops_limit,
                          (member.ack.flags & qos::ACK_LIMITED_IOPS) != 0);
        reserved_bps.add(member.ack.used_bps, member.ack.bps_cap,
                         member.ack.own_bps_limit,
                         (member.ack.flags & qos::ACK_LIMITED_BPS) != 0);
      }
    };
  auto count = [&](const std::vector<Member>& members) {
      status.members += members.size();
      for (auto& member : members) {
        iops_inputs.push_back(
          {member.ack.used_iops, member.ack.own_iops_limit,
           (member.ack.flags & qos::ACK_LIMITED_IOPS) != 0});
        bps_inputs.push_back(
          {member.ack.used_bps, member.ack.own_bps_limit,
           (member.ack.flags & qos::ACK_LIMITED_BPS) != 0});
      }
    };

  size_t i = 0;   // into sent, ecs, acks and missed
  for (uint32_t n = 0; n < shards; ++n) {
    bool skipped = (i == sent.size() || sent[i] != n);
    size_t reply = i;
    if (!skipped) {
      int r = to_r(ecs[i++]);
      check(r);
      if (r == -ETIMEDOUT && acks[reply].empty() && missed[reply].empty()) {
        // the op timed out: an expired notify still returns the acks
        derr << group.id << ": shard " << n << " times out, skipping it"
             << dendl;
        group.shard_backoff[n] = Clock::now() + GROUP_BACKOFF;
        skipped = true;
      } else if (r < 0 && r != -ETIMEDOUT && r != -ENOENT) {
        // not reached: its members keep their caps as for a timeout. On
        // -ENOENT the shard is not created yet or already removed
        dout(5) << group.id << ": shard " << n << " notify: "
                << cpp_strerror(r) << dendl;
        skipped = true;
      }
    }
    if (skipped) {
      // its members keep their caps, so what they may use is reserved
      // until a tick before their stale grace runs out
      heard_all = false;
      auto& members = group.shard_members[n];
      auto end = Clock::now() + std::chrono::milliseconds(qos::TICK_MS);
      std::erase_if(members, [end](const Member& member) {
          return end >= member.reported +
                        std::chrono::seconds(member.ack.stale_grace);
        });
      status.timed_out += members.size();
      reserve(members);
      continue;
    }

    std::vector<Member> fresh, carried;
    heard_all &= parse_acks(acks[reply], &fresh);
    for (auto& member : fresh) {
      member.reported = Clock::now();
    }
    auto& members = group.shard_members[n];
    for (auto& key : missed[reply]) {
      Member probe{key.first, key.second};
      auto it = std::lower_bound(members.begin(), members.end(), probe);
      if (it != members.end() && it->gid == key.first &&
          it->cookie == key.second) {
        carried.push_back(*it);
      }
    }

    members.clear();
    std::merge(fresh.begin(), fresh.end(),
               carried.begin(), carried.end(),
               std::back_inserter(members));

    status.max_shard_watchers = std::max<uint32_t>(
      status.max_shard_watchers, fresh.size() + missed[reply].size());
    status.timed_out += missed[reply].size();
    count(fresh);
    reserve(carried);   // until their watch is gone from the OSD
  }

  uint64_t iops_budget = reserved_iops.budget_left(spec.iops_limit);
  uint64_t bps_budget = reserved_bps.budget_left(spec.bps_limit);
  if (group.keep_ticks > 0) {
    // a new owner resumes from the caps in force
    uint64_t iops_cap = 0;
    uint64_t bps_cap = 0;
    for (auto& members : group.shard_members) {
      for (auto& member : members) {
        iops_cap = std::max(iops_cap, member.ack.iops_cap);
        bps_cap = std::max(bps_cap, member.ack.bps_cap);
      }
    }
    group.iops_controller.reset(iops_cap, iops_budget);
    group.bps_controller.reset(bps_cap, bps_budget);
    group.keep_ticks = (heard_all && status.timed_out == 0 ?
                        0 : group.keep_ticks - 1);
  }
  auto iops = group.iops_controller.update(iops_budget, m_iops_config,
                                           iops_inputs);
  auto bps = group.bps_controller.update(bps_budget, m_bps_config,
                                         bps_inputs);

  status.owner = m_name;
  status.incarnation = spec.incarnation;
  status.owner_epoch = group.level.owner_epoch;
  status.last_tick = ceph_clock_now();
  // relaxed (level 0), each member is still held to the group's limit, so
  // a burst stays bounded until the next tick caps it
  auto cap = [](uint64_t level, uint64_t limit) {
      return level != 0 ? level : limit;
    };
  status.iops = {cap(iops.level, iops_budget),
                 iops.used + reserved_iops.used,
                 iops.limited + reserved_iops.limited, iops.oversubscribed};
  status.bps = {cap(bps.level, bps_budget), bps.used + reserved_bps.used,
                bps.limited + reserved_bps.limited, bps.oversubscribed};
  group.status_bl.clear();
  encode(status, group.status_bl);

  dout(15) << group.id << ": members=" << status.members << ", iops used="
           << iops.used << " level=" << iops.level << ", bps used="
           << bps.used << " level=" << bps.level << dendl;

  // shrink: remove old shards once members moved, then store the spec
  return spec.old_shards > spec.shards &&
         group.removed_generation != spec.generation &&
         ++group.reshard_ticks >= RESHARD_TICKS;
}

// false once the group is lost or released
awaitable<bool> Daemon::apply_control_read(std::shared_ptr<Group> group,
                                           int r, OmapVals& vals) {
  backoff_on_timeout(*group, r);
  if (r == -ETIMEDOUT || r == -EBUSY || r == -ENOENT) {
    // the lock was broken, or QoS removed with the control object; on a
    // timeout peers break the lock once the watch is gone
    dout(5) << group->id << ": lost ownership: " << cpp_strerror(r) << dendl;
    co_await lose(group);
    co_return false;
  } else if (r < 0) {
    derr << group->id << ": failed to read control object: "
         << cpp_strerror(r) << dendl;
    co_return true;
  }

  qos::Spec spec;
  qos::Level level;
  r = qos::decode_control(vals, &spec, &level);
  if (r < 0) {
    derr << group->id << ": bad control object: " << cpp_strerror(r) << dendl;
    co_return true;
  }
  auto& spec_bl = vals[qos::SPEC_KEY];

  if (!spec.valid() || level.state != qos::STATE_ENABLED ||
      spec.incarnation != group->spec.incarnation) {
    // disabled, or removed and enabled again
    dout(5) << group->id << ": disabled or removed" << dendl;
    co_await release(group);
    co_return false;
  }
  if (spec_bl.contents_equal(group->spec_bl)) {
    co_return true;
  }

  dout(5) << group->id << ": spec generation " << spec.generation << dendl;
  if (spec.shards != group->spec.shards ||
      spec.old_shards != group->spec.old_shards) {
    group->reshard_ticks = 0;
  }
  group->spec = spec;
  group->spec_bl = spec_bl;
  co_return true;
}

// all removals go out before any is awaited; the admin stamps the shards of
// a newer spec with its generation
awaitable<void> Daemon::remove_old_shards(std::shared_ptr<Group> group,
                                          qos::Spec spec) {
  using RemoveOp = decltype(m_neo->execute(
    neorados::Object(std::string()), group->ioc, neorados::WriteOp(),
    asio::deferred));
  std::vector<RemoveOp> removals;
  std::vector<uint32_t> sent;
  bool done = true;
  auto now = Clock::now();
  for (uint32_t n = spec.shards; n < spec.old_shards; ++n) {
    if (now < group->shard_backoff[n]) {
      done = false;
      continue;
    }
    neorados::WriteOp op;
    op.cmpxattr(qos::SHARD_GENERATION_XATTR, neorados::cmp_op::gte,
                spec.generation);
    op.remove();
    sent.push_back(n);
    removals.push_back(m_neo->execute(
      neorados::Object(qos::shard_oid(qos::KIND_RBD_GROUP, group->id,
                                      spec.incarnation, n)),
      group->ioc, std::move(op), asio::deferred));
  }

  if (!removals.empty()) {
    std::vector<boost::system::error_code> ecs;
    std::tie(std::ignore, ecs) =
      co_await asio::experimental::make_parallel_group(std::move(removals))
        .async_wait(asio::experimental::wait_for_all(), asio::use_awaitable);
    if (!group->owned) {
      co_return;
    }
    for (size_t i = 0; i < sent.size(); ++i) {
      int r = to_r(ecs[i]);
      check(r);
      if (r == -ECANCELED) {
        done = false;   // stamped by a newer spec
      } else if (r < 0 && r != -ENOENT) {
        derr << group->id << ": failed to remove an old shard: "
             << cpp_strerror(r) << dendl;
        if (r == -ETIMEDOUT) {
          group->shard_backoff[sent[i]] = Clock::now() + GROUP_BACKOFF;
        }
        done = false;
      }
    }
  }
  if (done && group->spec.generation == spec.generation) {
    group->removed_generation = spec.generation;
  }
}

// stores the spec of a completed shrink, unless an admin changed it
awaitable<void> Daemon::write_spec(std::shared_ptr<Group> group) {
  auto spec = group->spec;
  spec.old_shards = 0;
  OmapVals vals;
  encode(spec, vals[qos::SPEC_KEY]);
  neorados::WriteOp op;
  op.cmp_omap({{qos::SPEC_KEY, neorados::cmp_op::eq, group->spec_bl}});
  op.exec(neorados::cls::lock::assert_locked(
    qos::OWNER_LOCK_NAME, ClsLockType::EXCLUSIVE, m_cookie, ""));
  op.set_omap(vals);
  int r = co_await write(group->ioc, group->control_oid, std::move(op));
  if (!group->owned) {
    co_return;
  }
  backoff_on_timeout(*group, r);
  if (r < 0) {
    // the next tick's read sees a new spec or a lost lock
    dout(5) << group->id << ": spec not stored: " << cpp_strerror(r) << dendl;
    if (r == -ETIMEDOUT) {
      co_await lose(group);
    }
    co_return;
  }
  group->spec = spec;
  group->spec_bl = vals[qos::SPEC_KEY];
  group->shard_members.resize(group->spec.shards);
  group->reshard_ticks = 0;
}

void Daemon::update_service_status() {
  uint64_t owned = 0;
  uint64_t members = 0;
  for (auto& [key, registry] : m_registries) {
    for (auto& [id, group] : registry->groups) {
      if (group->owned) {
        ++owned;
        members += group->status.members;
      }
    }
  }
  m_rados.service_daemon_update_status({
    {"groups_owned", stringify(owned)},
    {"members_served", stringify(members)},
    {"tick_overruns", stringify(m_tick_overruns)}});
}

void usage() {
  std::cout << "usage: ceph-qos [options...]" << std::endl;
  std::cout << "options:\n";
  std::cout << "  -m monaddress[:port]      connect to specified monitor\n";
  std::cout << "  --keyring=<path>          path to keyring\n";
  std::cout << "  --log-file=<logfile>      file to log debug output\n";
  std::cout << "  --debug-ceph-qos=<log-level>/<memory-level>\n";
  generic_server_usage();
}

} // anonymous namespace

int main(int argc, const char **argv) {
  auto args = argv_to_vec(argc, argv);
  if (args.empty()) {
    std::cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_DAEMON,
                         CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS);
  // every op is bounded, so that a slow pool cannot hold a group for long
  for (auto option : {"rados_osd_op_timeout", "rados_mon_op_timeout"}) {
    if (g_conf().get_val<std::chrono::seconds>(option).count() == 0) {
      g_conf().set_val_or_die(option, "10");
    }
  }
  g_conf().apply_changes(nullptr);
  if (g_conf()->daemonize) {
    global_init_daemonize(g_ceph_context);
  }
  common_init_finish(g_ceph_context);

  init_async_signal_handler();
  register_async_signal_handler(SIGHUP, sighup_handler);
  register_async_signal_handler_oneshot(SIGINT, handle_signal);
  register_async_signal_handler_oneshot(SIGTERM, handle_signal);

  int r;
  {
    Daemon daemon;
    g_daemon = &daemon;
    r = daemon.init();
    if (r == 0) {
      r = daemon.run();
    }
    // no handler may run once the daemon is gone
    unregister_async_signal_handler(SIGINT, handle_signal);
    unregister_async_signal_handler(SIGTERM, handle_signal);
    g_daemon = nullptr;
  }

  unregister_async_signal_handler(SIGHUP, sighup_handler);
  shutdown_async_signal_handler();
  return r < 0 ? EXIT_FAILURE : EXIT_SUCCESS;
}
