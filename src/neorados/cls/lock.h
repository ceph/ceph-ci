// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * See file COPYING for license information.
 *
 */

#pragma once

/// \file neorados/cls/lock.h
///
/// \brief NeoRADOS interface to the advisory lock class
///
/// The `lock` object class keeps named locks on an object, each held
/// by one or more lockers, identified by their entity name and a
/// cookie. A lock is exclusive or shared and may expire. These
/// functions build the class calls to pass to `ReadOp::exec` and
/// `WriteOp::exec`.

#include <cstdint>
#include <map>
#include <string>

#include <boost/system/error_code.hpp>

#include "include/neorados/RADOS.hpp"

#include "include/buffer.h"
#include "include/encoding.h"
#include "include/utime.h"

#include "cls/lock/cls_lock_ops.h"
#include "cls/lock/cls_lock_types.h"

#include "neorados/cls/common.h"

namespace neorados::cls::lock {
/// \brief Take a lock
///
/// Append a call to a write operation that takes the lock `name` for
/// this client and `cookie`. The operation fails with
/// `std::errc::device_or_resource_busy` if the lock is held in a way
/// that conflicts, and with `std::errc::file_exists` if this client
/// already holds it with `cookie`.
///
/// \param name Name of the lock
/// \param type Exclusive or shared
/// \param cookie Distinguishes holders within one client
/// \param tag Shared lockers must all use the same tag
/// \param description Free text shown to users
/// \param duration Zero for a lock that does not expire
/// \param flags `LOCK_FLAG_*` from cls_lock_types.h
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
[[nodiscard]] inline auto lock(std::string name, ClsLockType type,
                               std::string cookie, std::string tag,
                               std::string description,
                               const utime_t& duration, std::uint8_t flags)
{
  cls_lock_lock_op call;
  call.name = std::move(name);
  call.type = type;
  call.cookie = std::move(cookie);
  call.tag = std::move(tag);
  call.description = std::move(description);
  call.duration = duration;
  call.flags = flags;
  buffer::list in;
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    op.exec(::rados::cls::lock::method::lock, in);
  }};
}

/// \brief Release a lock
///
/// Append a call to a write operation that releases this client's
/// hold of the lock `name` with `cookie`. The operation fails with
/// `std::errc::no_such_file_or_directory` if it is not held.
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
[[nodiscard]] inline auto unlock(std::string name, std::string cookie)
{
  cls_lock_unlock_op call;
  call.name = std::move(name);
  call.cookie = std::move(cookie);
  buffer::list in;
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    op.exec(::rados::cls::lock::method::unlock, in);
  }};
}

/// \brief Break another locker's hold of a lock
///
/// Append a call to a write operation that removes `locker`'s hold of
/// the lock `name` with `cookie`. The operation fails with
/// `std::errc::no_such_file_or_directory` if it is not held.
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
[[nodiscard]] inline auto break_lock(std::string name, std::string cookie,
                                     const entity_name_t& locker)
{
  cls_lock_break_op call;
  call.name = std::move(name);
  call.cookie = std::move(cookie);
  call.locker = locker;
  buffer::list in;
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    op.exec(::rados::cls::lock::method::break_lock, in);
  }};
}

/// \brief Assert that this client holds a lock
///
/// Append a call to an operation that fails with
/// `std::errc::device_or_resource_busy` unless this client holds the
/// lock `name` with `cookie`, `type` and `tag`.
///
/// \return The ClsOp to be passed to {Read,Write}Op::exec
[[nodiscard]] inline auto assert_locked(std::string name, ClsLockType type,
                                        std::string cookie, std::string tag)
{
  cls_lock_assert_op call;
  call.name = std::move(name);
  call.type = type;
  call.cookie = std::move(cookie);
  call.tag = std::move(tag);
  buffer::list in;
  encode(call, in);
  return ClsOp{[in = std::move(in)](Op& op) {
    op.exec(::rados::cls::lock::method::assert_locked, in);
  }};
}

/// \brief Read the holders of a lock
///
/// Append a call to a read operation that reads who holds the lock
/// `name`. A reply that does not decode fails the operation.
///
/// \param lockers Where to store the holders (may be null)
/// \param type Where to store the lock's type (may be null)
/// \param tag Where to store the lock's tag (may be null)
///
/// \return The ClsReadOp to be passed to ReadOp::exec
[[nodiscard]] inline auto get_info(
  std::string name,
  std::map<::rados::cls::lock::locker_id_t,
           ::rados::cls::lock::locker_info_t>* lockers,
  ClsLockType* type, std::string* tag)
{
  cls_lock_get_info_op call;
  call.name = std::move(name);
  buffer::list in;
  encode(call, in);
  return ClsReadOp{[in = std::move(in), lockers, type, tag](ReadOp& op) {
    op.exec(::rados::cls::lock::method::get_info, in,
            [lockers, type, tag](boost::system::error_code ec,
                                 const buffer::list& bl) {
              if (ec) {
                return;   // the operation reports it
              }
              cls_lock_get_info_reply ret;
              auto iter = bl.cbegin();
              decode(ret, iter);   // Objecter fails the operation on throw
              if (lockers) {
                *lockers = std::move(ret.lockers);
              }
              if (type) {
                *type = ret.lock_type;
              }
              if (tag) {
                *tag = std::move(ret.tag);
              }
            });
  }};
}
} // namespace neorados::cls::lock
