// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <mutex>

#include <seastar/core/shared_mutex.hh>

namespace crimson::osd {

using lock_guard_t = std::unique_lock<seastar::shared_mutex>;

/// Waits for the mutex. An interruption is noticed only after we got the lock,
/// which must be dropped then: so it comes as a guard. Do not wait for
/// mutex.lock() itself.
template <typename Interruptor>
auto lock_interruptible(seastar::shared_mutex &mutex)
{
  return Interruptor::make_interruptible(seastar::get_unique_lock(mutex));
}

}
