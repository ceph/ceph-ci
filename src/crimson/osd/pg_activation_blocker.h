// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>

#include "crimson/common/operation.h"
#include "crimson/osd/osd_operation.h"

namespace crimson::osd {

class PG;

class PGActivationBlocker : public crimson::BlockerT<PGActivationBlocker> {
  PG *pg;
  /// also when the PG has too few OSDs for client IO
  const bool peered_is_enough;

  const spg_t pgid;
  seastar::shared_promise<> p;

protected:
  void dump_detail(Formatter *f) const;

public:
  static constexpr const char *type_name = "PGActivationBlocker";
  using Blocker = PGActivationBlocker;

  explicit PGActivationBlocker(PG *pg, bool peered_is_enough = false)
    : pg(pg), peered_is_enough(peered_is_enough) {}
  void unblock();
  seastar::future<> wait(PGActivationBlocker::BlockingEvent::TriggerI&&);
  /// Fails those that wait, and those that will. May be called again.
  seastar::future<> stop();
};

/// Holds client requests of an active PG while PG::check_readable() is false
class PGReadableBlocker : public crimson::BlockerT<PGReadableBlocker> {
  PG *pg;

  seastar::shared_promise<> p;

protected:
  void dump_detail(Formatter *f) const;

public:
  static constexpr const char *type_name = "PGReadableBlocker";
  using Blocker = PGReadableBlocker;

  PGReadableBlocker(PG *pg) : pg(pg) {}
  void unblock();
  /// Resolves with the next unblock(). Check again: the PG may be unreadable.
  seastar::future<> wait(PGReadableBlocker::BlockingEvent::TriggerI&&);
  /// Fails those that wait, and those that will. May be called again.
  seastar::future<> stop();
};

} // namespace crimson::osd
