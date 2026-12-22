// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "include/rados/librados.hpp"
#include "librados/ObjectOperationImpl.h"

// Operations for which a test adds the ops as the Objecter sends them. The
// kernel clients and the MDS send vectors and fields that librados does not let
// its users set.
struct RawWriteOperation : public librados::ObjectWriteOperation {
  ::ObjectOperation& raw() {
    return impl->o;
  }
};

struct RawReadOperation : public librados::ObjectReadOperation {
  ::ObjectOperation& raw() {
    return impl->o;
  }
};
