// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#pragma once

#include <utility>

#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>

namespace crimson::osd {

/**
 * reservation_events_t
 *
 * A reserver calls the two contexts of a reservation in order: the grant,
 * and maybe later the preemption.  Each of them starts a peering event of the
 * PG, and the tasks that take them there can overtake each other.  Seastar
 * shuffles its tasks in a debug build, and in other builds a task that has to
 * yield goes to the end of the queue.  PeeringState has no reaction for the
 * preemption of a reservation that it does not have yet, and aborts.
 *
 * So start the event of the preemption once that of the grant was handled.
 * Use it on the core of the PG only.
 *
 * See: https://tracker.ceph.com/issues/77753
 */
class reservation_events_t
  : public seastar::enable_lw_shared_from_this<reservation_events_t> {
  seastar::promise<> grant_handled;

public:
  /// start() starts the event; its future resolves when that was handled
  template <typename Func>
  seastar::future<> grant(Func &&start) {
    return seastar::futurize_invoke(std::forward<Func>(start)
    ).finally([self=shared_from_this()] {
      self->grant_handled.set_value();
    });
  }

  /// Must be called at most once, for a reservation that was granted
  template <typename Func>
  seastar::future<> preempt(Func &&start) {
    return grant_handled.get_future().then(std::forward<Func>(start));
  }
};

} // namespace crimson::osd
