// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>

/*
 * An error that came too late to be returned to the caller it belongs to.
 * fsync reports it instead.
 *
 * This works like errseq_t in the kernel: every handle reports the error
 * once. A handle that is opened later also does, unless somebody has been
 * told already.
 */
class AsyncError {
public:
  void set(int err) {
    m_err = err;
    ++m_seq;
  }

  // for a new handle, to pass to check_and_advance()
  uint64_t sample() const {
    return m_reported;
  }

  // the last error if it is new to this handle, else 0
  int check_and_advance(uint64_t *since) {
    if (*since == m_seq) {
      return 0;
    }
    *since = m_reported = m_seq;
    return m_err;
  }

  // for callers without a handle, the last error if nobody has been told yet
  int take_unreported() {
    uint64_t since = m_reported;
    return check_and_advance(&since);
  }

private:
  int m_err = 0;
  uint64_t m_seq = 0;
  uint64_t m_reported = 0;
};
