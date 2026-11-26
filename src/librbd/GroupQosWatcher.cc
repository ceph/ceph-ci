// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/GroupQosWatcher.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "include/neorados/RADOS.hpp"
#include "include/random.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/Watcher.h"
#include "librbd/asio/ContextWQ.h"
#include "qos/Types.h"
#include <algorithm>
#include <cmath>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::GroupQosWatcher: " << this << " " \
                           << __func__ << ": "

namespace librbd {

namespace qos = ceph::qos;
using util::create_rados_callback;

class GroupQosWatcher::ShardWatcher : public Watcher {
public:
  ShardWatcher(GroupQosWatcher* parent, librados::IoCtx& io_ctx,
               asio::ContextWQ* work_queue, const std::string& oid)
    : Watcher(io_ctx, work_queue, oid), m_parent(parent) {
  }

  void handle_notify(uint64_t notify_id, uint64_t handle,
                     uint64_t notifier_id, bufferlist& bl) override {
    bufferlist out;
    bool kick = m_parent->handle_notify(bl, &out);
    acknowledge_notify(notify_id, handle, out);
    if (kick) {
      // kick after the ack, so the unwatch it may start can't overtake it
      m_parent->kick();
    }
  }

  void handle_rewatch_complete(int r) override {
    m_parent->handle_rewatch_complete(r);
  }

  GroupQosWatcher* m_parent;
};

GroupQosWatcher::GroupQosWatcher(CephContext* cct,
                                 librados::IoCtx& image_io_ctx,
                                 neorados::RADOS& rados_api,
                                 asio::ContextWQ* work_queue,
                                 Listener* listener,
                                 const std::string& poll_header_oid)
  : m_cct(cct), m_image_io_ctx(image_io_ctx), m_rados_api(rados_api),
    m_work_queue(work_queue),
    m_listener(listener), m_poll_header_oid(poll_header_oid),
    m_nonce(ceph::util::generate_random_number<uint64_t>()),
    m_lock(ceph::make_mutex(util::unique_lock_name(
      "librbd::GroupQosWatcher::m_lock", this))) {
  ImageCtx::get_timer_instance(cct, &m_timer, &m_timer_lock);
}

GroupQosWatcher::~GroupQosWatcher() {
  ceph_assert(!m_watcher);
}

void GroupQosWatcher::update(const cls::rbd::GroupSpec& group_spec,
                             bool participate, uint64_t stale_grace) {
  std::lock_guard locker{m_lock};
  if (m_shutting_down) {
    return;
  }
  m_participate = participate;
  m_conf_stale_grace = stale_grace;
  schedule_poll_locked();

  if (group_spec == m_spec && (m_joined || !group_spec.is_valid())) {
    return;
  }

  ldout(m_cct, 10) << "group_id=" << group_spec.group_id << ", pool_id="
                   << group_spec.pool_id << dendl;
  if (group_spec != m_spec) {
    m_no_access = false;   // another group may be accessible
    m_stale = false;
  }
  m_spec = group_spec;
  kick_locked();
}

void GroupQosWatcher::shut_down(Context* on_finish) {
  ldout(m_cct, 10) << dendl;
  {
    std::lock_guard locker{m_lock};
    m_shutting_down = true;
    {
      std::lock_guard timer_locker{*m_timer_lock};
      for (auto event : {&m_stale_event, &m_retry_event, &m_poll_event}) {
        if (*event != nullptr) {
          m_timer->cancel_event(*event);
          *event = nullptr;
        }
      }
    }
    kick_locked();
  }

  m_async_op_tracker.wait_for_ops(new LambdaContext(
    [this, on_finish](int r) {
      // complete outside of the op tracker callback
      m_work_queue->queue(on_finish, 0);
    }));
}

void GroupQosWatcher::kick_locked() {
  if (m_in_progress) {
    m_pending = true;
    return;
  }

  m_in_progress = true;
  m_async_op_tracker.start_op();
  m_work_queue->queue(new LambdaContext([this](int) { process(); }), 0);
}

void GroupQosWatcher::process() {
  std::unique_lock locker{m_lock};
  m_pending = false;

  bool want = (!m_shutting_down && !m_no_access && m_spec.is_valid());
  if (m_watcher) {
    bool keep = want && m_joined && m_shard == m_nonce % m_shards &&
                m_watch_spec == m_spec;
    locker.unlock();
    if (keep) {
      finish();
    } else {
      m_watcher->unregister_watch(new LambdaContext([this](int r) {
          handle_unregister_watcher(r);
        }));
    }
    return;
  }

  if (!want) {
    // shut_down() cancelled the timers and none is armed after it
    bool shutting_down = m_shutting_down;
    locker.unlock();
    if (!shutting_down) {
      leave();
    }
    finish();
    return;
  }

  locker.unlock();
  read_control();
}

void GroupQosWatcher::finish() {
  {
    std::lock_guard locker{m_lock};
    if (m_pending) {
      m_work_queue->queue(new LambdaContext([this](int) { process(); }), 0);
      return;
    }
    m_in_progress = false;
  }
  m_async_op_tracker.finish_op();
}

void GroupQosWatcher::handle_unregister_watcher(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // free the watcher once its callback has returned
  m_work_queue->queue(new LambdaContext([this](int) {
      {
        std::lock_guard locker{m_lock};
        m_watcher.reset();
        m_joined = false;
      }
      process();
    }), 0);
}

void GroupQosWatcher::read_control() {
  cls::rbd::GroupSpec spec;
  {
    std::lock_guard locker{m_lock};
    spec = m_spec;
    m_read_vals.clear();
  }
  ldout(m_cct, 10) << "group_id=" << spec.group_id << dendl;

  {
    // for a pool missing from the current osdmap, create_ioctx() would
    // block this executor waiting for the latest one: retry later instead.
    // This lookup never waits, and unlike pool_list2() it finds a pool
    // that is a migration source, which still serves the group's objects
    int r = 0;
    try {
      m_rados_api.get_pool_alignment(spec.pool_id);
    } catch (const boost::system::system_error&) {
      r = -EAGAIN;
    }
    librados::IoCtx io_ctx;
    r = (r < 0 ? r : util::create_ioctx(m_image_io_ctx, "group", spec.pool_id,
                                        {}, &io_ctx));
    if (r < 0) {
      handle_read_control(r, spec);
      return;
    }
    std::lock_guard locker{m_lock};
    m_io_ctx = io_ctx;
  }

  librados::ObjectReadOperation op;
  op.omap_get_vals_by_keys({qos::SPEC_KEY, qos::LEVEL_KEY}, &m_read_vals,
                           nullptr);
  auto comp = create_rados_callback(new LambdaContext(
    [this, spec](int r) { handle_read_control(r, spec); }));
  int r = m_io_ctx.aio_operate(qos::control_oid(qos::KIND_RBD_GROUP,
                                                spec.group_id),
                               comp, &op, nullptr);
  ceph_assert(r == 0);
  comp->release();
}

void GroupQosWatcher::handle_read_control(int r, cls::rbd::GroupSpec spec) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  std::unique_lock locker{m_lock};
  if (m_shutting_down || spec != m_spec) {
    locker.unlock();
    process();
    return;
  }

  qos::Spec qos_spec;
  qos::Level level;
  bool enabled = false;
  if (r == 0) {
    int decode_r = qos::decode_control(m_read_vals, &qos_spec, &level);
    if (decode_r == -EBADMSG) {
      lderr(m_cct) << "failed to decode group QoS control object" << dendl;
    }
    enabled = (decode_r == 0 && qos_spec.valid() &&
               level.state == qos::STATE_ENABLED);
  }

  if (r == -EPERM || r == -EAGAIN) {   // read-only caps, or pool not in map
    ldout(m_cct, 5) << "not participating: " << cpp_strerror(r) << dendl;
    retry_failed_join_locked(r);
  } else if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "failed to read group QoS control object: "
                 << cpp_strerror(r) << dendl;
    retry_failed_join_locked(r);
    locker.unlock();
    finish();
    return;
  }

  if (r < 0 || !enabled) {
    locker.unlock();
    leave();
    finish();
    return;
  }

  m_shards = qos_spec.shards;
  m_owner_epoch = level.owner_epoch;
  m_generation = qos_spec.generation;
  uint32_t shard = m_nonce % m_shards;
  m_watch_spec = spec;
  m_watch_incarnation = qos_spec.incarnation;
  m_watcher = std::make_unique<ShardWatcher>(
    this, m_io_ctx, m_work_queue,
    qos::shard_oid(qos::KIND_RBD_GROUP, spec.group_id, qos_spec.incarnation,
                   shard));
  locker.unlock();

  // the owner's level is not stored: until its first notify, no more than
  // the group's limits
  ldout(m_cct, 10) << "joining shard " << shard << "/" << qos_spec.shards
                   << dendl;
  m_watcher->register_watch(new LambdaContext(
    [this, shard, iops_cap=qos_spec.iops_limit,
     bps_cap=qos_spec.bps_limit](int r) {
      handle_register_watcher(r, shard, iops_cap, bps_cap);
    }));
}

void GroupQosWatcher::handle_register_watcher(int r, uint32_t shard,
                                              uint64_t iops_cap,
                                              uint64_t bps_cap) {
  std::unique_lock locker{m_lock};
  if (r == 0) {
    m_joined = true;
    m_shard = shard;
    m_retry_delay = 0;
    reset_stale_timer_locked();
    if (!m_stale && m_watch_spec == m_spec &&
        m_cap_incarnation != m_watch_incarnation) {
      // count from here: usage before the join is not reported
      GroupQosUsage usage;
      m_listener->get_group_qos_usage(&usage);
      m_last_sample = ceph::mono_clock::now();
      set_group_qos_locked(true, iops_cap, bps_cap);
    }
    // else a move between shards, which keeps the cap in force and its
    // usage, or a rejoin after going stale: the group may have no owner,
    // so stay on per-image limits until a notify; the stale timer re-checks
    // the group again after another grace
    locker.unlock();
    finish();
    return;
  }

  retry_failed_join_locked(r);
  bool no_access = m_no_access;
  locker.unlock();

  m_work_queue->queue(new LambdaContext([this, no_access](int) {
      {
        std::lock_guard locker{m_lock};
        m_watcher.reset();
      }
      if (no_access) {
        leave();
      }
      finish();
    }), 0);
}

void GroupQosWatcher::leave() {
  std::unique_lock locker{m_lock};
  m_stale = false;
  cancel_stale_timer_locked();
  set_group_qos_locked(false, 0, 0);
}

// returns whether to kick the state machine once the notify is acked
bool GroupQosWatcher::handle_notify(bufferlist& bl, bufferlist* out) {
  qos::NotifyPayload payload;
  try {
    auto it = bl.cbegin();
    decode(payload, it);
  } catch (const buffer::error& err) {
    lderr(m_cct) << "failed to decode group QoS notify: " << err.what()
                 << dendl;
    return false;
  }

  std::unique_lock locker{m_lock};
  if (m_shutting_down || !m_joined ||
      payload.owner_epoch < m_owner_epoch) {
    return false;
  }
  m_owner_epoch = payload.owner_epoch;
  // an owner that has not seen the latest spec yet sends its shard count
  bool current = (payload.generation >= m_generation);
  m_generation = std::max(m_generation, payload.generation);

  auto now = ceph::mono_clock::now();
  double elapsed = std::chrono::duration<double>(now - m_last_sample).count();
  m_last_sample = now;

  if (payload.state != qos::STATE_ENABLED) {
    ldout(m_cct, 5) << "group QoS disabled" << dendl;
    m_joined = false;
    m_stale = false;
    cancel_stale_timer_locked();
    set_group_qos_locked(false, 0, 0);
    return true;
  }

  reset_stale_timer_locked();
  if (current && payload.shards > 0 && payload.shards != m_shards) {
    m_shards = payload.shards;
    if (m_nonce % m_shards != m_shard) {
      // spread the move over one tick
      schedule_retry_locked(ceph::util::generate_random_number<double>(
        0.0, qos::TICK_MS / 1000.0));
    }
  }
  if (!payload.keep_level) {
    m_stale = false;   // back from the per-image fallback, if it was there
    set_group_qos_locked(true, payload.iops_level, payload.bps_level);
  }

  GroupQosUsage usage;
  m_listener->get_group_qos_usage(&usage);
  qos::AckPayload ack;
  ack.iops_cap = m_cap_iops;
  ack.bps_cap = m_cap_bps;
  ack.stale_grace = std::lround(stale_grace_locked());
  locker.unlock();
  if (usage.ops == 0 && usage.bytes == 0 && !usage.limited_iops &&
      !usage.limited_bps) {
    return false;
  }

  elapsed = std::max(elapsed, 0.001);
  ack.used_iops = std::llround(usage.ops / elapsed);
  ack.used_bps = std::llround(usage.bytes / elapsed);
  ack.flags = (usage.limited_iops ? qos::ACK_LIMITED_IOPS : 0) |
              (usage.limited_bps ? qos::ACK_LIMITED_BPS : 0);
  ack.own_iops_limit = usage.own_iops_limit;
  ack.own_bps_limit = usage.own_bps_limit;
  encode(ack, *out);
  return false;
}

// the listener is called under m_lock, so caps decided on different threads
// are applied in the order they were decided
void GroupQosWatcher::set_group_qos_locked(bool member, uint64_t iops_cap,
                                           uint64_t bps_cap) {
  m_cap_incarnation = (member ? m_watch_incarnation : 0);
  m_cap_iops = (member ? iops_cap : 0);
  m_cap_bps = (member ? bps_cap : 0);
  m_listener->set_group_qos(member, iops_cap, bps_cap);
}

void GroupQosWatcher::kick() {
  std::lock_guard locker{m_lock};
  if (!m_shutting_down) {
    kick_locked();
  }
}

void GroupQosWatcher::handle_rewatch_complete(int r) {
  // other errors are retried by Watcher before getting here
  if (r != -ENOENT && r != -EBLOCKLISTED) {
    return;
  }

  // shard deleted (reshard or QoS removed), or this client blocklisted
  std::lock_guard locker{m_lock};
  if (r == -EBLOCKLISTED) {
    m_no_access = true;
  }
  m_joined = false;
  if (!m_shutting_down) {
    kick_locked();
  }
}

// called with m_timer_lock held; fn runs on the work queue
void GroupQosWatcher::add_timer_event(Context** event, double seconds,
                                      std::function<void()> fn) {
  *event = m_timer->add_event_after(seconds, new LambdaContext(
    [this, event, fn=std::move(fn)](int) {
      *event = nullptr;   // m_timer_lock is held
      m_work_queue->queue(new C_TrackedOp(m_async_op_tracker,
        new LambdaContext([fn](int) { fn(); })), 0);
    }));
}

void GroupQosWatcher::schedule_retry_locked(double seconds) {
  std::lock_guard timer_locker{*m_timer_lock};
  if (m_shutting_down || m_retry_event != nullptr) {
    return;
  }

  add_timer_event(&m_retry_event, seconds, [this] {
      std::lock_guard locker{m_lock};
      if (!m_shutting_down) {
        m_no_access = false;   // caps may have been fixed
        kick_locked();
      }
    });
}

// back off exponentially from one tick to the stale grace; a blocklisted
// client never succeeds
void GroupQosWatcher::retry_failed_join_locked(int r) {
  if (r == -EBLOCKLISTED) {
    lderr(m_cct) << "client is blocklisted, not participating" << dendl;
    m_no_access = true;
    return;
  }
  m_no_access = (r == -EPERM);   // read-only caps
  m_retry_delay = std::min(r == -EPERM ? stale_grace_locked() :
                           (m_retry_delay == 0 ? qos::TICK_MS / 1000.0 :
                                                 m_retry_delay * 2),
                           stale_grace_locked());
  schedule_retry_locked(m_retry_delay);
}

double GroupQosWatcher::stale_grace_locked() const {
  constexpr double minimum =
    (2.0 * qos::OWNER_TIMEOUT_MS + 2.0 * qos::TICK_MS) / 1000.0;
  return std::max<double>(m_conf_stale_grace, minimum);
}

// a notify only records its time; the timer, armed at most once, re-arms
// itself for the rest of the grace when it fires early
void GroupQosWatcher::reset_stale_timer_locked() {
  m_last_notify = ceph::mono_clock::now();
  arm_stale_timer_locked(stale_grace_locked());
}

void GroupQosWatcher::arm_stale_timer_locked(double seconds) {
  std::lock_guard timer_locker{*m_timer_lock};
  if (m_shutting_down || m_stale_event != nullptr) {
    return;
  }
  uint64_t seq = ++m_stale_seq;
  add_timer_event(&m_stale_event, seconds, [this, seq] { handle_stale(seq); });
}

void GroupQosWatcher::cancel_stale_timer_locked() {
  ++m_stale_seq;   // a timer that already fired is ignored
  std::lock_guard timer_locker{*m_timer_lock};
  if (m_stale_event != nullptr) {
    m_timer->cancel_event(m_stale_event);
    m_stale_event = nullptr;
  }
}

void GroupQosWatcher::schedule_poll_locked() {
  // update() starts polling again when participation is turned back on
  if (m_poll_header_oid.empty() || !m_participate) {
    return;
  }
  double interval = stale_grace_locked();
  std::lock_guard timer_locker{*m_timer_lock};
  if (m_shutting_down || m_polling) {
    return;
  }

  m_polling = true;
  add_timer_event(&m_poll_event, interval, [this] { poll_membership(); });
}

void GroupQosWatcher::poll_membership() {
  librados::ObjectReadOperation op;
  cls_client::image_group_get_start(&op);
  m_poll_bl.clear();
  auto comp = create_rados_callback(new C_TrackedOp(
    m_async_op_tracker, new LambdaContext([this](int r) {
      handle_poll_membership(r);
    })));
  int r = m_image_io_ctx.aio_operate(m_poll_header_oid, comp, &op,
                                     &m_poll_bl);
  ceph_assert(r == 0);
  comp->release();
}

void GroupQosWatcher::handle_poll_membership(int r) {
  cls::rbd::GroupSpec spec;
  if (r == 0) {
    auto it = m_poll_bl.cbegin();
    r = cls_client::image_group_get_finish(&it, &spec);
  }
  ldout(m_cct, 20) << "r=" << r << ", group_id=" << spec.group_id << dendl;

  std::lock_guard locker{m_lock};
  m_polling = false;
  if (m_shutting_down) {
    return;
  }
  if (r < 0) {
    if (r != -ENOENT) {
      lderr(m_cct) << "failed to read image group: " << cpp_strerror(r)
                   << dendl;
    }
  } else if (m_participate && spec != m_spec) {
    ldout(m_cct, 10) << "group changed to " << spec.group_id << dendl;
    m_no_access = false;
    m_stale = false;
    m_spec = spec;
    kick_locked();
  } else if (m_participate && spec.is_valid() && !m_joined) {
    // QoS may have been enabled since the last check
    kick_locked();
  }
  schedule_poll_locked();
}

void GroupQosWatcher::handle_stale(uint64_t seq) {
  std::unique_lock locker{m_lock};
  // a join or leave since the timer fired re-armed or cancelled it
  if (m_shutting_down || seq != m_stale_seq) {
    return;
  }
  double grace = stale_grace_locked();
  double elapsed = std::chrono::duration<double>(
    ceph::mono_clock::now() - m_last_notify).count();
  if (elapsed < grace) {
    arm_stale_timer_locked(grace - elapsed);
    return;
  }
  if (!m_stale) {
    m_stale = true;
    lderr(m_cct) << "no group QoS notify for " << stale_grace_locked()
                 << "s, falling back to per-image limits" << dendl;
    set_group_qos_locked(false, 0, 0);
    // usage of the stale period is not reported later
    GroupQosUsage usage;
    m_listener->get_group_qos_usage(&usage);
    m_last_sample = ceph::mono_clock::now();
  }

  // rejoin now and after every grace while stale: the owner may not
  // notify this shard (a setter racing a shrink recreated it) and the
  // control object names the right one; per-image limits apply until a notify
  m_joined = false;
  kick_locked();
}

} // namespace librbd
