// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/api/GroupQos.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/dout.h"
#include "common/Throttle.h"
#include "include/Context.h"
#include "include/random.h"
#include "include/stringify.h"
#include "include/rados/librados.hpp"
#include "include/rbd_types.h"
#include "librbd/Utils.h"
#include "librbd/WatchNotifyTypes.h"
#include "librbd/api/Group.h"
#include "qos/Types.h"
#include <algorithm>
#include <limits>
#include <numeric>
#include <optional>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::api::GroupQos: " << __func__ << ": "

// Lifecycle of a group's QoS objects. Each enable picks a random
// incarnation, which is part of the shard object names and the registry
// key. A setter stores the spec in the control object, then the registry
// entry (whose value is the incarnation's shard count), then the shards,
// then re-checks the control object and undoes its own incarnation's
// objects if QoS (or the group) was removed meanwhile. Removal finds every
// shard name from the control object, or from a registry entry left by a
// setter that failed or crashed; whatever acts for an earlier incarnation
// only touches that incarnation's objects.
//
// One case is not recovered: a setter that crashes (or loses the cluster)
// after a concurrent removal swept its registry entry, and after it created
// shards again, leaves up to spec.shards empty shard objects. Concurrent
// shard count changes may leave unused shards until QoS is removed.

namespace librbd {
namespace api {

namespace qos = ceph::qos;

namespace {

constexpr int MAX_ATTEMPTS = 10;
constexpr size_t NOTIFY_WINDOW = 32;
constexpr uint64_t NOTIFY_TIMEOUT_MS = 5000;

struct Control {
  qos::Spec spec;
  bufferlist spec_bl;
  qos::Level level;
};

std::string control_oid(const std::string& group_id) {
  return qos::control_oid(qos::KIND_RBD_GROUP, group_id);
}

std::string shard_oid(const std::string& group_id, const qos::Spec& spec,
                      uint32_t shard) {
  return qos::shard_oid(qos::KIND_RBD_GROUP, group_id, spec.incarnation,
                        shard);
}

int read_control(librados::IoCtx& io_ctx, const std::string& group_id,
                 Control* control) {
  std::map<std::string, bufferlist> vals;
  int r = io_ctx.omap_get_vals_by_keys(
    control_oid(group_id), {qos::SPEC_KEY, qos::LEVEL_KEY}, &vals);
  r = (r < 0 ? r : qos::decode_control(vals, &control->spec, &control->level));
  control->spec_bl = (r == 0 ? vals[qos::SPEC_KEY] : bufferlist());
  return r;
}

// with control, -ENOENT unless the group has QoS enabled
int get_group_id(librados::IoCtx& io_ctx, const char* group_name,
                 std::string* group_id, Control* control = nullptr) {
  int r = cls_client::dir_get_id(&io_ctx, RBD_GROUP_DIRECTORY, group_name,
                                 group_id);
  if (r < 0 || control == nullptr) {
    return r;
  }
  r = read_control(io_ctx, *group_id, control);
  return r == 0 && control->level.state != qos::STATE_ENABLED ? -ENOENT : r;
}

int write_control(librados::IoCtx& io_ctx, const std::string& group_id,
                  const bufferlist& old_bl, const qos::Spec& spec,
                  const qos::Level* level) {
  std::map<std::string, bufferlist> vals;
  encode(spec, vals[qos::SPEC_KEY]);
  if (level != nullptr) {
    encode(*level, vals[qos::LEVEL_KEY]);
  }

  librados::ObjectWriteOperation op;
  if (old_bl.length() == 0) {
    op.create(true);   // enabling
  } else {
    op.omap_cmp({{qos::SPEC_KEY, {old_bl, LIBRADOS_CMPXATTR_OP_EQ}}}, nullptr);
  }
  op.omap_set(vals);
  return io_ctx.operate(control_oid(group_id), &op);
}

template <typename F>
std::vector<int> operate_shards(librados::IoCtx& io_ctx,
                                const std::string& group_id,
                                const qos::Spec& spec,
                                const std::vector<uint32_t>& shards,
                                F&& prepare) {
  std::vector<int> results(shards.size(), 0);
  SimpleThrottle throttle(NOTIFY_WINDOW, false);
  for (size_t i = 0; i < shards.size(); ++i) {
    librados::ObjectWriteOperation op;
    prepare(&op);
    throttle.start_op();
    auto comp = util::create_rados_callback(new LambdaContext(
      [&, i](int r) { results[i] = r; throttle.end_op(0); }));
    int r = io_ctx.aio_operate(shard_oid(group_id, spec, shards[i]), comp,
                               &op);
    ceph_assert(r == 0);
    comp->release();
  }
  throttle.wait_for_ret();
  return results;
}

// create any missing shards of the spec and raise each one's generation to
// the spec's, so an owner holding an older spec cannot remove them
int create_shards(librados::IoCtx& io_ctx, const std::string& group_id,
                  const qos::Spec& spec) {
  bufferlist generation_bl;
  generation_bl.append(stringify(spec.generation));
  std::vector<uint32_t> todo(spec.shards);
  std::iota(todo.begin(), todo.end(), 0);

  for (int attempt = 0; !todo.empty() && attempt < MAX_ATTEMPTS; ++attempt) {
    auto results = operate_shards(
      io_ctx, group_id, spec, todo,
      [](librados::ObjectWriteOperation* op) { op->create(false); });
    for (int r : results) {
      if (r < 0) {
        return r;
      }
    }

    // never lower it: a newer spec may already have raised it
    results = operate_shards(
      io_ctx, group_id, spec, todo,
      [&](librados::ObjectWriteOperation* op) {
        op->cmpxattr(qos::SHARD_GENERATION_XATTR.c_str(),
                     LIBRADOS_CMPXATTR_OP_GT, spec.generation);
        op->setxattr(qos::SHARD_GENERATION_XATTR.c_str(), generation_bl);
      });
    std::vector<uint32_t> removed;
    for (size_t i = 0; i < todo.size(); ++i) {
      if (results[i] == -ENOENT) {
        removed.push_back(todo[i]);
      } else if (results[i] < 0 && results[i] != -ECANCELED) {
        return results[i];
      }
    }
    todo.swap(removed);
  }
  return todo.empty() ? 0 : -ENOENT;
}

int remove_shards(librados::IoCtx& io_ctx, const std::string& group_id,
                  const qos::Spec& spec, uint32_t count) {
  std::vector<uint32_t> shards(count);
  std::iota(shards.begin(), shards.end(), 0);
  auto results = operate_shards(
    io_ctx, group_id, spec, shards,
    [](librados::ObjectWriteOperation* op) { op->remove(); });
  for (int r : results) {
    if (r < 0 && r != -ENOENT) {
      return r;
    }
  }
  return 0;
}

int update_registry(librados::IoCtx& io_ctx, const std::string& group_id,
                    const qos::Spec& spec, bool add) {
  auto key = qos::directory_key(qos::KIND_RBD_GROUP, group_id,
                                spec.incarnation);
  int r;
  if (add) {
    std::map<std::string, bufferlist> vals;
    encode(spec.max_shards, vals[key]);
    r = io_ctx.omap_set(qos::DIRECTORY_OID, vals);
  } else {
    r = io_ctx.omap_rm_keys(qos::DIRECTORY_OID, {key});
  }
  if (r < 0 && (add || r != -ENOENT)) {
    return r;
  }
  bufferlist bl;   // wake the ceph-qos daemons
  io_ctx.notify2(qos::DIRECTORY_OID, bl, NOTIFY_TIMEOUT_MS, nullptr);
  return 0;
}

// entries, and the shards, of incarnations whose setter failed or crashed
// before cleaning up; only called while the group has no control object
int remove_stale_incarnations(librados::IoCtx& io_ctx,
                              const std::string& group_id) {
  auto prefix = qos::KIND_RBD_GROUP + "." + group_id + ".";
  std::map<std::string, bufferlist> vals;
  bool more = false;
  int r = io_ctx.omap_get_vals2(qos::DIRECTORY_OID, "", prefix, 1024, &vals,
                                &more);
  if (r < 0) {
    return r == -ENOENT ? 0 : r;
  }
  for (auto& [key, val] : vals) {
    qos::Spec spec;
    spec.incarnation = strtoull(key.substr(prefix.size()).c_str(), nullptr,
                                16);
    try {
      auto it = val.cbegin();
      decode(spec.max_shards, it);
    } catch (const buffer::error& err) {
      spec.max_shards = 0;
    }
    r = remove_shards(io_ctx, group_id, spec, spec.max_shards);
    if (r < 0) {
      return r;
    }
    r = io_ctx.omap_rm_keys(qos::DIRECTORY_OID, {key});
    if (r < 0 && r != -ENOENT) {
      return r;
    }
  }
  // each entry listed was removed: list again from the start
  return more ? remove_stale_incarnations(io_ctx, group_id) : 0;
}

// send a header update to every member image so open clients refresh and
// join (or leave) the group's QoS. A timeout (a watcher that did not ack)
// or a missing image or pool is not an error.
int notify_members(librados::IoCtx& io_ctx, const std::string& group_id) {
  std::vector<cls::rbd::GroupImageStatus> images;
  int r = Group<>::image_list_by_id(io_ctx, group_id, &images);
  if (r < 0) {
    return r;
  }

  bufferlist bl;
  encode(watch_notify::NotifyMessage(
    new watch_notify::HeaderUpdatePayload()), bl);

  std::map<int64_t, librados::IoCtx> io_ctxs;
  SimpleThrottle throttle(NOTIFY_WINDOW, true);
  for (auto& image : images) {
    auto it = io_ctxs.find(image.spec.pool_id);
    if (it == io_ctxs.end()) {
      librados::IoCtx image_io_ctx;
      r = util::create_ioctx(io_ctx, "image", image.spec.pool_id, {},
                             &image_io_ctx);
      if (r == -ENOENT) {
        continue;
      } else if (r < 0) {
        throttle.wait_for_ret();
        return r;
      }
      it = io_ctxs.emplace(image.spec.pool_id, image_io_ctx).first;
    }

    throttle.start_op();
    auto comp = util::create_rados_callback(new LambdaContext(
      [&throttle](int r) {
        throttle.end_op(r == -ETIMEDOUT ? 0 : r);
      }));
    r = it->second.aio_notify(util::header_name(image.spec.image_id), comp,
                              bl, NOTIFY_TIMEOUT_MS, nullptr);
    ceph_assert(r == 0);
    comp->release();
  }
  return throttle.wait_for_ret();
}

} // anonymous namespace

int GroupQos::set(librados::IoCtx& io_ctx, const char* group_name,
                  uint64_t iops_limit, uint64_t bps_limit, uint32_t shards) {
  auto cct = reinterpret_cast<CephContext*>(io_ctx.cct());
  ldout(cct, 20) << "group=" << group_name << ", iops_limit=" << iops_limit
                 << ", bps_limit=" << bps_limit << ", shards=" << shards
                 << dendl;

  if (shards > qos::MAX_SHARDS ||
      (iops_limit != RBD_GROUP_QOS_LIMIT_UNCHANGED &&
       iops_limit > qos::MAX_LIMIT) ||
      (bps_limit != RBD_GROUP_QOS_LIMIT_UNCHANGED &&
       bps_limit > qos::MAX_LIMIT)) {
    lderr(cct) << "shards must be at most " << qos::MAX_SHARDS
               << " and limits at most " << qos::MAX_LIMIT << dendl;
    return -EINVAL;
  }

  std::string group_id;
  int r = get_group_id(io_ctx, group_name, &group_id);
  if (r < 0) {
    return r;
  }

  qos::Spec spec;
  bool enabled = false;   // by this call
  for (int attempt = 0; ; ++attempt) {
    if (attempt == MAX_ATTEMPTS) {
      return -ECANCELED;
    }

    Control control;
    r = read_control(io_ctx, group_id, &control);
    if (r < 0 && r != -ENOENT) {
      return r;
    }

    // limits not given keep their stored value (0 = none when enabling)
    auto merge = [](uint64_t limit, uint64_t current) {
        return limit == RBD_GROUP_QOS_LIMIT_UNCHANGED ? current : limit;
      };
    uint64_t new_iops = merge(iops_limit, r == 0 ? control.spec.iops_limit : 0);
    uint64_t new_bps = merge(bps_limit, r == 0 ? control.spec.bps_limit : 0);
    if (new_iops == 0 && new_bps == 0) {
      lderr(cct) << "at least one group limit is required" << dendl;
      return -EINVAL;
    }

    spec = control.spec;   // defaults when enabling
    enabled = (r == -ENOENT);
    if (enabled) {
      // enable: the control object first, so that removal knows every shard
      // name
      if (shards == 0) {
        std::vector<cls::rbd::GroupImageStatus> images;
        r = Group<>::image_list_by_id(io_ctx, group_id, &images);
        if (r < 0) {
          return r;
        }
        spec.shards = spec.max_shards = std::clamp<uint64_t>(
          (images.size() + qos::TARGET_WATCHERS_PER_SHARD - 1) /
            qos::TARGET_WATCHERS_PER_SHARD,
          qos::MIN_SHARDS, qos::MAX_SHARDS);
      }
      spec.incarnation = ceph::util::generate_random_number<uint64_t>(
        1, std::numeric_limits<uint64_t>::max());
    }

    if (control.level.state != qos::STATE_ENABLED) {
      lderr(cct) << "group QoS removal is incomplete, remove it first"
                 << dendl;
      return -EBUSY;
    }

    spec.iops_limit = new_iops;
    spec.bps_limit = new_bps;
    ++spec.generation;
    if (shards != 0 && shards != spec.shards) {
      // the owner deletes [shards, old_shards) once members have moved
      uint32_t previous = std::max(spec.shards, spec.old_shards);
      spec.old_shards = (previous > shards ? previous : 0);
      spec.shards = shards;
      spec.max_shards = std::max(spec.max_shards, shards);
    }

    r = write_control(io_ctx, group_id, control.spec_bl, spec,
                      enabled ? &control.level : nullptr);
    if (r == 0) {
      break;
    } else if (r != -ECANCELED && r != -ENOENT && r != -EEXIST) {
      // -ENOENT/-EEXIST: removed/enabled meanwhile, try again
      return r;
    }
  }

  // before the shards: an entry left behind by a failure names them
  r = update_registry(io_ctx, group_id, spec, true);
  if (r < 0) {
    return r;
  }

  // also recreates shards that went missing
  int create_r = create_shards(io_ctx, group_id, spec);

  // a removal of QoS or of the group that ran meanwhile may have missed the
  // registry entry and shards created above, even if creating failed part
  // way: they are then garbage. Both sides write before they check, so at
  // least one sees the other.
  Control control;
  r = read_control(io_ctx, group_id, &control);
  if (r == -ENOENT ||
      (r == 0 && (control.spec.incarnation != spec.incarnation ||
                  control.level.state != qos::STATE_ENABLED))) {
    // the registry entry is the only record of our shards: drop it last
    r = remove_shards(io_ctx, group_id, spec, spec.max_shards);
    if (r == 0) {
      update_registry(io_ctx, group_id, spec, false);
    }
    lderr(cct) << "group QoS was removed concurrently" << dendl;
    return -ECANCELED;
  } else if (r < 0) {
    return r;
  }

  // the namespace may be being removed: its removal disables the image
  // directory, then checks for registry entries such as the one above. An
  // update's entry predates that check, so the removal backs off, and only
  // QoS enabled by this call is undone here.
  if (!io_ctx.get_namespace().empty()) {
    r = cls_client::dir_state_assert(&io_ctx, RBD_DIRECTORY,
                                     cls::rbd::DIRECTORY_STATE_READY);
    if (r == -ENOENT) {
      lderr(cct) << "namespace is being removed" << dendl;
      if (!enabled) {
        return -EBUSY;
      }
      remove_by_id(io_ctx, group_id);
      return -ENOENT;
    } else if (r < 0) {
      return r;
    }
  }

  std::string name;
  r = cls_client::dir_get_name(&io_ctx, RBD_GROUP_DIRECTORY, group_id, &name);
  if (r == -ENOENT) {
    remove_by_id(io_ctx, group_id);
    lderr(cct) << "group was removed concurrently" << dendl;
    return -ENOENT;
  } else if (r < 0) {
    return r;
  }

  if (create_r < 0) {
    return create_r;   // set again to finish
  }

  // librbd has no periodic refresh: tell open members to join
  return notify_members(io_ctx, group_id);
}

int GroupQos::get(librados::IoCtx& io_ctx, const char* group_name,
                  group_qos_spec_t* spec) {
  std::string group_id;
  Control control;
  int r = get_group_id(io_ctx, group_name, &group_id, &control);
  if (r < 0) {
    return r;
  }

  spec->iops_limit = control.spec.iops_limit;
  spec->bps_limit = control.spec.bps_limit;
  spec->shards = control.spec.shards;
  return 0;
}

int GroupQos::remove(librados::IoCtx& io_ctx, const char* group_name) {
  std::string group_id;
  int r = get_group_id(io_ctx, group_name, &group_id);
  if (r < 0) {
    return r;
  }
  return remove_by_id(io_ctx, group_id);
}

namespace {

// removes the current incarnation; -ENOENT if QoS is not enabled
int remove_control(librados::IoCtx& io_ctx, const std::string& group_id) {
  // disable first: the owner's next tick reads it and lets the group go,
  // and setters stop with -EBUSY
  qos::Spec spec;
  bufferlist disabled_bl;
  int r = 0;
  for (int attempt = 0; ; ++attempt) {
    if (attempt == MAX_ATTEMPTS) {
      return -ECANCELED;
    }
    Control control;
    r = read_control(io_ctx, group_id, &control);
    if (r < 0) {
      return r;
    }

    spec = control.spec;
    if (control.level.state != qos::STATE_ENABLED) {
      disabled_bl = control.spec_bl;   // another removal disabled it
      break;
    }
    ++spec.generation;
    qos::Level level = control.level;
    level.state = qos::STATE_DISABLED;
    r = write_control(io_ctx, group_id, control.spec_bl, spec, &level);
    if (r == 0) {
      encode(spec, disabled_bl);
      break;
    } else if (r != -ECANCELED) {
      return r;
    }
  }

  // tell members to drop the cap; members that miss it get -ENOENT when
  // the shard objects are deleted
  qos::NotifyPayload payload;
  payload.generation = spec.generation;
  payload.owner_epoch = std::numeric_limits<uint64_t>::max();
  payload.state = qos::STATE_DISABLED;
  payload.shards = spec.shards;
  bufferlist bl;
  encode(payload, bl);

  uint32_t shards = spec.max_shards;
  std::vector<librados::AioCompletion*> comps;
  for (uint32_t n = 0; n < shards; ++n) {
    auto comp = librados::Rados::aio_create_completion();
    r = io_ctx.aio_notify(shard_oid(group_id, spec, n), comp, bl,
                          NOTIFY_TIMEOUT_MS, nullptr);
    ceph_assert(r == 0);
    comps.push_back(comp);
  }
  for (auto comp : comps) {
    comp->wait_for_complete();
    comp->release();
  }

  r = remove_shards(io_ctx, group_id, spec, shards);
  if (r < 0) {
    return r;
  }

  // only while it is this incarnation's disabled control object: if QoS was
  // enabled again meanwhile, remove_by_id sees the new one
  librados::ObjectWriteOperation op;
  op.omap_cmp({{qos::SPEC_KEY, {disabled_bl, LIBRADOS_CMPXATTR_OP_EQ}}},
              nullptr);
  op.remove();
  r = io_ctx.operate(control_oid(group_id), &op);
  if (r < 0 && r != -ENOENT && r != -ECANCELED) {
    return r;
  }
  // last: it records what is left for a removal after a failure
  return update_registry(io_ctx, group_id, spec, false);
}

} // anonymous namespace

int GroupQos::remove_by_id(librados::IoCtx& io_ctx,
                           const std::string& group_id) {
  auto cct = reinterpret_cast<CephContext*>(io_ctx.cct());
  ldout(cct, 20) << "group_id=" << group_id << dendl;

  bool removed = false;
  for (int attempt = 0; attempt < MAX_ATTEMPTS; ++attempt) {
    int r = remove_control(io_ctx, group_id);
    if (r == 0) {
      removed = true;
    } else if (r != -ENOENT) {
      return r;
    } else if (attempt > 0) {   // nothing enabled since the sweep
      return removed ? 0 : -ENOENT;
    }

    // with no control object, every registry entry left is stale
    r = remove_stale_incarnations(io_ctx, group_id);
    if (r < 0) {
      return r;
    }

    // a setter that enabled QoS meanwhile may have lost its entry above;
    // the next pass removes it too, as if it had run first
  }
  return -ECANCELED;
}

int GroupQos::prepare_namespace_remove(librados::IoCtx& ns_ctx) {
  std::string after;
  for (bool more = true; more; ) {
    std::map<std::string, bufferlist> vals;
    int r = ns_ctx.omap_get_vals2(qos::DIRECTORY_OID, after, "", 1024,
                                  &vals, &more);
    if (r == -ENOENT || (r == 0 && vals.empty())) {
      break;
    } else if (r < 0) {
      return r;
    }
    after = vals.rbegin()->first;
    for (auto& [key, val] : vals) {
      auto id = qos::directory_key_id(qos::KIND_RBD_GROUP, key);
      std::string name;
      r = (id.empty() ? 0 : cls_client::dir_get_name(
             &ns_ctx, RBD_GROUP_DIRECTORY, id, &name));
      if (r == -ENOENT) {
        r = remove_by_id(ns_ctx, id);
        r = (r == -ENOENT ? 0 : r);
      } else if (r == 0) {
        return -EBUSY;   // the group exists, or an unknown kind of entry
      }
      if (r < 0) {
        return r;
      }
    }
  }

  // an enable that failed between writing the control object and the
  // registry entry left a control object that only the group leads to
  std::string start;
  for (bool more = true; more; ) {
    std::map<std::string, std::string> groups;   // name -> id
    int r = cls_client::group_dir_list(&ns_ctx, RBD_GROUP_DIRECTORY, start,
                                       1024, &groups);
    if (r == -ENOENT) {
      break;
    } else if (r < 0) {
      return r;
    }
    for (auto& [name, id] : groups) {
      uint64_t size;
      time_t mtime;
      r = ns_ctx.stat(
        control_oid(id), &size, &mtime);
      if (r == 0) {
        return -EBUSY;
      } else if (r != -ENOENT) {
        return r;
      }
    }
    more = (groups.size() == 1024);
    start = (more ? groups.rbegin()->first : start);
  }
  return 0;
}

int GroupQos::status(librados::IoCtx& io_ctx, const char* group_name,
                     group_qos_status_t* status) {
  std::string group_id;
  Control control;
  int r = get_group_id(io_ctx, group_name, &group_id, &control);
  if (r < 0) {
    return r;
  }

  *status = {};
  status->iops_limit = control.spec.iops_limit;
  status->bps_limit = control.spec.bps_limit;
  status->shards = control.spec.shards;
  status->owner_epoch = control.level.owner_epoch;

  // the owner, the only watcher of the control object, replies with its
  // last tick; a dead owner's lingering watch makes this wait the timeout
  bufferlist bl;
  bufferlist reply;
  r = io_ctx.notify2(control_oid(group_id), bl, NOTIFY_TIMEOUT_MS, &reply);
  if (r < 0 && r != -ETIMEDOUT) {
    return r;
  }
  std::map<std::pair<uint64_t, uint64_t>, bufferlist> acks;
  try {
    auto it = reply.cbegin();
    decode(acks, it);
  } catch (const buffer::error& err) {
    acks.clear();
  }
  // the current owner's reply: an owner deposed, or of an earlier enable,
  // may still be watching until it notices
  std::optional<qos::Status> current;
  for (auto& [watcher, bl] : acks) {
    qos::Status s;
    try {
      auto it = bl.cbegin();
      decode(s, it);
    } catch (const buffer::error& err) {
      continue;   // an owner that has not ticked yet replies empty
    }
    if (s.incarnation == control.spec.incarnation &&
        s.owner_epoch >= control.level.owner_epoch &&
        (!current || s.owner_epoch > current->owner_epoch)) {
      current = std::move(s);
    }
  }
  if (current) {
    auto& s = *current;
    status->owner = s.owner;
    status->owner_epoch = s.owner_epoch;   // newer after a takeover
    status->last_tick = s.last_tick.sec();
    status->members = s.members;
    status->timed_out = s.timed_out;
    status->iops_level = s.iops.level;
    status->bps_level = s.bps.level;
    status->iops_used = s.iops.used;
    status->bps_used = s.bps.used;
    status->iops_limited = s.iops.limited;
    status->bps_limited = s.bps.limited;
    status->iops_oversubscribed = s.iops.oversubscribed;
    status->bps_oversubscribed = s.bps.oversubscribed;
    status->max_shard_watchers = s.max_shard_watchers;
  }
  return 0;
}

} // namespace api
} // namespace librbd
