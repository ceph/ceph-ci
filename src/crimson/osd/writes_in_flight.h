// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "osd/osd_types.h"

namespace crimson::osd {

/// Looks for the write with this version among those that not all replicas
/// have answered. A lower version there says nothing: writes to different
/// objects can finish out of order.
template <typename Writes>
auto find_write_in_flight(Writes &writes, const eversion_t &at_version)
  -> decltype(&writes.begin()->second)
{
  for (auto &[tid, write] : writes) {
    if (write.at_version == at_version && write.pending) {
      return &write;
    }
  }
  return nullptr;
}

}
