// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_QOS_IMAGE_DISPATCH_H
#define CEPH_LIBRBD_IO_QOS_IMAGE_DISPATCH_H

#include <list>
#include <memory>

#include "librbd/io/ImageDispatchInterface.h"
#include "include/int_types.h"
#include "include/buffer.h"
#include "common/zipkin_trace.h"
#include "common/Throttle.h"
#include "librbd/GroupQosWatcher.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Types.h"

struct Context;

namespace librbd {

struct ImageCtx;

namespace io {

struct AioCompletion;
template <typename> class FlushTracker;

struct EffectiveLimit {
  uint64_t limit;
  uint64_t burst;
  uint64_t burst_seconds;
  bool binding;   // the group cap, not the image's own limit, holds the image
};

// what a throttle applies: the image's own limit or the group cap,
// whichever is lower, and no own burst while the image is in a QoS group,
// capped or not, since bursting members add up to group overshoot
inline EffectiveLimit effective_limit(uint64_t limit, uint64_t burst,
                                      uint64_t burst_seconds,
                                      uint64_t group_cap, bool group_member) {
  EffectiveLimit effective{limit, burst, burst_seconds, false};
  if (group_cap != 0) {
    effective.binding = (limit == 0 || group_cap <= limit);
    if (effective.binding) {
      effective.limit = group_cap;
    }
  }
  if (group_member || group_cap != 0) {
    effective.burst = 0;
    effective.burst_seconds = 1;
  }
  return effective;
}

template <typename ImageCtxT>
class QosImageDispatch : public ImageDispatchInterface,
                         private GroupQosWatcher::Listener {
public:
  struct Tag {
    std::atomic<uint32_t>* image_dispatch_flags;
    Context* on_dispatched;
    uint64_t length;   // for group QoS usage

    Tag(std::atomic<uint32_t>* image_dispatch_flags, Context* on_dispatched,
        uint64_t length)
      : image_dispatch_flags(image_dispatch_flags),
        on_dispatched(on_dispatched), length(length) {
    }
  };

  QosImageDispatch(ImageCtxT* image_ctx);
  ~QosImageDispatch() override;

  ImageDispatchLayer get_dispatch_layer() const override {
    return IMAGE_DISPATCH_LAYER_QOS;
  }

  void shut_down(Context* on_finish) override;

  void apply_qos_schedule_tick_min(uint64_t tick);
  void apply_qos_limit(uint64_t flag, uint64_t limit, uint64_t burst,
                       uint64_t burst_seconds);
  void apply_qos_exclude_ops(uint64_t exclude_ops);
  void update_group_qos(const cls::rbd::GroupSpec& group_spec);

  bool read(
      AioCompletion* aio_comp, Extents &&image_extents,
      ReadResult &&read_result, IOContext io_context, int op_flags,
      int read_flags, const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  bool write(
      AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  bool discard(
      AioCompletion* aio_comp, Extents &&image_extents,
      uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  bool write_same(
      AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  bool compare_and_write(
      AioCompletion* aio_comp, Extents &&image_extents,
      bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
      int op_flags, const ZTracer::Trace &parent_trace,
      uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;
  bool flush(
      AioCompletion* aio_comp, FlushSource flush_source,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  bool list_snaps(
      AioCompletion* aio_comp, Extents&& image_extents, SnapIds&& snap_ids,
      int list_snaps_flags, SnapshotDelta* snapshot_delta,
      const ZTracer::Trace &parent_trace, uint64_t tid,
      std::atomic<uint32_t>* image_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override {
    return false;
  }

  bool invalidate_cache(Context* on_finish) override {
    return false;
  }

private:
  ImageCtxT* m_image_ctx;

  std::list<std::pair<uint64_t, TokenBucketThrottle*> > m_throttles;
  std::atomic<uint64_t> m_qos_enabled_flag = 0;
  uint64_t m_qos_exclude_ops = 0;

  struct Limit {
    uint64_t limit = 0;
    uint64_t burst = 0;
    uint64_t burst_seconds = 1;
    uint64_t group_cap = 0;
    EffectiveLimit applied{0, 0, 0, false};  // never applied: burst_seconds 0
  };
  ceph::mutex m_limit_lock;
  Limit m_iops_limit;
  Limit m_bps_limit;

  // group QoS usage, written on the IO path
  struct alignas(64) GroupUsage {
    std::atomic<bool> accounting = false;
    std::atomic<uint64_t> binding_flags = 0;  // throttles held by group cap
    std::atomic<uint64_t> limited_flags = 0;
    std::atomic<uint64_t> ops = 0;
    std::atomic<uint64_t> bytes = 0;
  };
  GroupUsage m_group_usage;

  std::unique_ptr<GroupQosWatcher> m_group_qos_watcher;

  std::unique_ptr<FlushTracker<ImageCtxT>> m_flush_tracker;

  void set_throttle_limit(uint64_t flag, uint64_t limit, uint64_t burst,
                          uint64_t burst_seconds);
  void apply_limit_locked(uint64_t flag, Limit& limit, bool force);
  void account_group_qos(uint64_t length);

  void set_group_qos(bool member, uint64_t iops_cap,
                     uint64_t bps_cap) override;
  void get_group_qos_usage(GroupQosUsage* usage) override;

  void handle_finished(int r, uint64_t tid);

  bool set_throttle_flags(std::atomic<uint32_t>* image_dispatch_flags,
                          uint32_t flags);
  // whether the IO waits for a throttle; IO that goes on at once is
  // counted for group QoS here
  bool needs_throttle(bool read_op, const Extents& image_extents, uint64_t tid,
                      std::atomic<uint32_t>* image_dispatch_flags,
                      DispatchResult* dispatch_result, Context** on_finish,
                      Context* on_dispatched);
  void handle_throttle_ready(Tag&& tag, uint64_t flag);

};

} // namespace io
} // namespace librbd

extern template class librbd::io::QosImageDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IO_QOS_IMAGE_DISPATCH_H
