// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_QOS_TYPES_H
#define CEPH_QOS_TYPES_H

#include "include/encoding.h"
#include "include/utime.h"
#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <map>
#include <string>
#include <vector>

// Objects, omap keys and wire payloads shared by ceph-qos and its members.
namespace ceph::qos {

inline const std::string DIRECTORY_OID("ceph_qos_directory");
inline const std::string KIND_RBD_GROUP("rbd_group");

inline const std::string SPEC_KEY("spec");
inline const std::string LEVEL_KEY("level");

inline const std::string OWNER_LOCK_NAME("ceph_qos_owner");
// highest spec generation that uses a shard object; guards shard removal
inline const std::string SHARD_GENERATION_XATTR("ceph_qos_generation");

// every owner ticks at this period
inline constexpr uint32_t TICK_MS = 5000;
// watchers per shard object; every op on a shard copies its watcher list
inline constexpr uint32_t TARGET_WATCHERS_PER_SHARD = 128;
inline constexpr uint32_t MIN_SHARDS = 4;
inline constexpr uint32_t MAX_SHARDS = 4096;
// limits are handled as doubles by the controller
inline constexpr uint64_t MAX_LIMIT = 1ull << 53;

inline std::string incarnation_str(uint64_t incarnation) {
  char buf[17];
  snprintf(buf, sizeof(buf), "%016llx", (unsigned long long)incarnation);
  return buf;
}

// "<kind>.<id>.<incarnation>": an entry belongs to one enable of a group,
// so an earlier enable's cleanup cannot remove a later one's entry
inline std::string directory_key(const std::string& kind,
                                 const std::string& id,
                                 uint64_t incarnation) {
  return kind + "." + id + "." + incarnation_str(incarnation);
}

// the group id of a directory key of this kind, or "" if it is not one
inline std::string directory_key_id(const std::string& kind,
                                    const std::string& key) {
  auto prefix = kind + ".";
  auto dot = key.rfind('.');
  if (key.compare(0, prefix.size(), prefix) != 0 || dot == std::string::npos ||
      dot <= prefix.size()) {
    return {};
  }
  return key.substr(prefix.size(), dot - prefix.size());
}

inline std::string control_oid(const std::string& kind,
                               const std::string& id) {
  return "ceph_qos." + kind + "." + id;
}

// shard names carry the incarnation, so nothing acting for an earlier
// enable of the same group can touch the shards of a later one
inline std::string shard_oid(const std::string& kind, const std::string& id,
                             uint64_t incarnation, uint32_t shard) {
  return control_oid(kind, id) + "." + incarnation_str(incarnation) + "." +
         std::to_string(shard);
}

// how long a group may go without notifies while a new owner takes over
// from a dead one; also the timeout of the owner's watch on the control
// object, after which the OSD drops a dead owner's watch
inline constexpr uint32_t OWNER_TIMEOUT_MS = std::max<uint32_t>(30000,
                                                                3 * TICK_MS);

enum State : uint8_t {
  STATE_ENABLED = 0,
  STATE_DISABLED = 1,
};

// written by the admin (CLI/API); the owner only clears old_shards once
// a shrink is done
struct Spec {
  uint64_t incarnation = 0;  // random, chosen when QoS is enabled
  uint64_t iops_limit = 0;   // 0 = no group IOPS limit
  uint64_t bps_limit = 0;    // 0 = no group bandwidth limit
  uint32_t shards = 0;
  uint32_t old_shards = 0;   // non-zero while shrinking shards
  uint32_t max_shards = 0;   // most shards this incarnation ever had
  uint64_t generation = 0;

  DENC(Spec, v, p) {
    DENC_START(1, 1, p);
    denc(v.incarnation, p);
    denc(v.iops_limit, p);
    denc(v.bps_limit, p);
    denc(v.shards, p);
    denc(v.old_shards, p);
    denc(v.max_shards, p);
    denc(v.generation, p);
    DENC_FINISH(p);
  }
  bool valid() const {
    return incarnation != 0 && shards > 0;
  }
};

// written when QoS is enabled or disabled and when a new owner takes the
// group, never per tick: the cap levels live in the owner and its notifies
struct Level {
  uint64_t owner_epoch = 0;
  uint8_t state = STATE_ENABLED;

  DENC(Level, v, p) {
    DENC_START(1, 1, p);
    denc(v.owner_epoch, p);
    denc(v.state, p);
    DENC_FINISH(p);
  }
};

// owner's last tick summary, its reply to a notify on the control object;
// size depends only on the number of shards
struct Status {
  struct Type {
    uint64_t level = 0;     // per-member cap in force, 0 = none
    uint64_t used = 0;      // summed per-second usage
    uint32_t limited = 0;   // members held by the group cap
    bool oversubscribed = false;

    DENC(Type, v, p) {
      DENC_START(1, 1, p);
      denc(v.level, p);
      denc(v.used, p);
      denc(v.limited, p);
      denc(v.oversubscribed, p);
      DENC_FINISH(p);
    }
  };

  std::string owner;
  // a deposed owner's reply, or one for an earlier enable, is not the status
  uint64_t incarnation = 0;
  uint64_t owner_epoch = 0;
  utime_t last_tick;
  uint32_t members = 0;
  uint32_t timed_out = 0;
  Type iops;
  Type bps;
  uint32_t max_shard_watchers = 0;   // of any one shard

  DENC(Status, v, p) {
    DENC_START(1, 1, p);
    denc(v.owner, p);
    denc(v.incarnation, p);
    denc(v.owner_epoch, p);
    denc(v.last_tick, p);
    denc(v.members, p);
    denc(v.timed_out, p);
    denc(v.iops, p);
    denc(v.bps, p);
    denc(v.max_shard_watchers, p);
    DENC_FINISH(p);
  }
};

// owner -> members, once per tick
struct NotifyPayload {
  uint64_t generation = 0;   // of the owner's spec
  uint64_t owner_epoch = 0;
  uint8_t state = STATE_ENABLED;
  uint32_t shards = 0;
  uint64_t iops_level = 0;
  uint64_t bps_level = 0;
  // a new owner's first notify: it has no level yet, so members keep their
  // cap and only report usage
  bool keep_level = false;

  DENC(NotifyPayload, v, p) {
    DENC_START(1, 1, p);
    denc(v.generation, p);
    denc(v.owner_epoch, p);
    denc(v.state, p);
    denc(v.shards, p);
    denc(v.iops_level, p);
    denc(v.bps_level, p);
    denc(v.keep_level, p);
    DENC_FINISH(p);
  }
};

enum AckFlags : uint8_t {
  ACK_LIMITED_IOPS = 1 << 0,
  ACK_LIMITED_BPS = 1 << 1,
};

// member -> owner, once per tick; an idle member acks with an empty payload
struct AckPayload {
  uint64_t used_iops = 0;   // per second since the previous notify
  uint64_t used_bps = 0;
  uint64_t own_iops_limit = 0;
  uint64_t own_bps_limit = 0;
  // the group cap in force, 0 = none: a new owner resumes from it
  uint64_t iops_cap = 0;
  uint64_t bps_cap = 0;
  // seconds the member keeps the cap without notifies
  uint32_t stale_grace = 0;
  uint8_t flags = 0;

  DENC(AckPayload, v, p) {
    DENC_START(1, 1, p);
    denc(v.used_iops, p);
    denc(v.used_bps, p);
    denc(v.flags, p);
    denc(v.own_iops_limit, p);
    denc(v.own_bps_limit, p);
    denc(v.iops_cap, p);
    denc(v.bps_cap, p);
    denc(v.stale_grace, p);
    DENC_FINISH(p);
  }
};

} // namespace ceph::qos

WRITE_CLASS_DENC(ceph::qos::Spec)
WRITE_CLASS_DENC(ceph::qos::Level)
WRITE_CLASS_DENC(ceph::qos::Status::Type)
WRITE_CLASS_DENC(ceph::qos::Status)
WRITE_CLASS_DENC(ceph::qos::NotifyPayload)
WRITE_CLASS_DENC(ceph::qos::AckPayload)

namespace ceph::qos {
// -ENOENT if a key is missing, -EBADMSG if one does not decode; vals is a
// std::map or a boost flat_map of omap values
template <typename Map>
int decode_control(Map& vals, Spec* spec, Level* level) {
  if (vals.count(SPEC_KEY) == 0 || vals.count(LEVEL_KEY) == 0) {
    return -ENOENT;
  }
  try {
    auto it = vals[SPEC_KEY].cbegin();
    decode(*spec, it);
    it = vals[LEVEL_KEY].cbegin();
    decode(*level, it);
  } catch (const ceph::buffer::error& err) {
    return -EBADMSG;
  }
  return 0;
}
} // namespace ceph::qos

#endif // CEPH_QOS_TYPES_H
