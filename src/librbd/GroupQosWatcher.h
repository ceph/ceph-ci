// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_GROUP_QOS_WATCHER_H
#define CEPH_LIBRBD_GROUP_QOS_WATCHER_H

#include "cls/rbd/cls_rbd_types.h"
#include "common/AsyncOpTracker.h"
#include "common/ceph_mutex.h"
#include "common/ceph_time.h"
#include "common/Timer.h"
#include "include/rados/librados.hpp"
#include <functional>
#include <map>
#include <memory>
#include <string>

class Context;

namespace neorados { class RADOS; }

namespace librbd {

namespace asio { struct ContextWQ; }

struct GroupQosUsage {
  uint64_t ops = 0;
  uint64_t bytes = 0;
  bool limited_iops = false;
  bool limited_bps = false;
  uint64_t own_iops_limit = 0;
  uint64_t own_bps_limit = 0;
};

// Member side of RBD group QoS: one per open image in a QoS-enabled group.
// Watches one shard object of the group, applies the cap level from each
// notify and acks with the image's usage since the previous notify.
class GroupQosWatcher {
public:
  struct Listener {
    virtual ~Listener() {}
    // member: count usage and drop the image's own bursts; a cap of 0
    // removes the group cap for that type. Called with the watcher's lock
    // held, so it must not call back into the watcher.
    virtual void set_group_qos(bool member, uint64_t iops_cap,
                               uint64_t bps_cap) = 0;
    // returns usage since the previous call and resets it
    virtual void get_group_qos_usage(GroupQosUsage* usage) = 0;
  };

  // poll_header_oid: set for read-only opens, which do not watch their
  // header: it is polled for the group, re-checked while not joined
  GroupQosWatcher(CephContext* cct, librados::IoCtx& image_io_ctx,
                  neorados::RADOS& rados_api, asio::ContextWQ* work_queue,
                  Listener* listener,
                  const std::string& poll_header_oid);
  ~GroupQosWatcher();

  // never blocks; joins, moves or leaves asynchronously; group_spec is
  // empty when the image does not participate
  void update(const cls::rbd::GroupSpec& group_spec, bool participate,
              uint64_t stale_grace);
  void shut_down(Context* on_finish);

private:
  class ShardWatcher;

  CephContext* m_cct;
  librados::IoCtx& m_image_io_ctx;
  neorados::RADOS& m_rados_api;
  asio::ContextWQ* m_work_queue;
  Listener* m_listener;
  const std::string m_poll_header_oid;
  const uint64_t m_nonce;   // picks the shard: m_nonce % shards

  SafeTimer* m_timer = nullptr;
  ceph::mutex* m_timer_lock = nullptr;
  Context* m_stale_event = nullptr;   // protected by m_timer_lock
  Context* m_retry_event = nullptr;   // protected by m_timer_lock
  Context* m_poll_event = nullptr;    // protected by m_timer_lock

  AsyncOpTracker m_async_op_tracker;

  mutable ceph::mutex m_lock;
  cls::rbd::GroupSpec m_spec;         // group to be a member of
  cls::rbd::GroupSpec m_watch_spec;   // group of m_watcher
  librados::IoCtx m_io_ctx;           // group pool and namespace
  std::unique_ptr<ShardWatcher> m_watcher;
  bool m_joined = false;
  bool m_in_progress = false;
  bool m_pending = false;
  bool m_shutting_down = false;
  bool m_no_access = false;
  bool m_stale = false;
  bool m_polling = false;   // a poll is armed or in flight
  bool m_participate = false;
  uint64_t m_watch_incarnation = 0;
  // the group cap in force: its incarnation (0 = none) and levels
  uint64_t m_cap_incarnation = 0;
  uint64_t m_cap_iops = 0;
  uint64_t m_cap_bps = 0;
  ceph::mono_time m_last_notify;
  uint64_t m_stale_seq = 0;       // identifies the armed stale timer
  uint64_t m_conf_stale_grace = 0;
  double m_retry_delay = 0;       // backoff of failed joins, in seconds
  uint64_t m_generation = 0;      // newest spec generation seen
  uint32_t m_shards = 0;
  uint32_t m_shard = 0;
  uint64_t m_owner_epoch = 0;
  ceph::mono_time m_last_sample;

  std::map<std::string, bufferlist> m_read_vals;
  bufferlist m_poll_bl;

  void kick_locked();
  void process();
  void finish();

  void handle_unregister_watcher(int r);

  void read_control();
  void handle_read_control(int r, cls::rbd::GroupSpec spec);

  void handle_register_watcher(int r, uint32_t shard, uint64_t iops_cap,
                               uint64_t bps_cap);

  void leave();
  void set_group_qos_locked(bool member, uint64_t iops_cap, uint64_t bps_cap);

  void schedule_poll_locked();
  void poll_membership();
  void handle_poll_membership(int r);

  bool handle_notify(bufferlist& bl, bufferlist* out);
  void kick();
  void handle_rewatch_complete(int r);

  void add_timer_event(Context** event, double seconds,
                       std::function<void()> fn);
  void schedule_retry_locked(double seconds);
  void retry_failed_join_locked(int r);
  void reset_stale_timer_locked();
  void arm_stale_timer_locked(double seconds);
  void cancel_stale_timer_locked();
  void handle_stale(uint64_t seq);
  double stale_grace_locked() const;
};

} // namespace librbd

#endif // CEPH_LIBRBD_GROUP_QOS_WATCHER_H
