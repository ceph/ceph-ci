// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_API_GROUP_QOS_H
#define CEPH_LIBRBD_API_GROUP_QOS_H

#include "include/rbd/librbd.hpp"
#include "include/rados/librados_fwd.hpp"
#include <string>

namespace librbd {
namespace api {

// Admin side of RBD group QoS: the control, shard and registry objects.
struct GroupQos {
  // shards == 0: automatic on enable, unchanged on update
  static int set(librados::IoCtx& io_ctx, const char* group_name,
                 uint64_t iops_limit, uint64_t bps_limit, uint32_t shards);
  static int get(librados::IoCtx& io_ctx, const char* group_name,
                 group_qos_spec_t* spec);
  static int remove(librados::IoCtx& io_ctx, const char* group_name);
  static int remove_by_id(librados::IoCtx& io_ctx,
                          const std::string& group_id);
  // for namespace removal, once the namespace's image directory is
  // disabled: removes the QoS objects of groups that are gone (left by a
  // client without group QoS, or by a group removal that failed late);
  // -EBUSY while a group in it still has QoS objects
  static int prepare_namespace_remove(librados::IoCtx& ns_ctx);
  static int status(librados::IoCtx& io_ctx, const char* group_name,
                    group_qos_status_t* status);
};

} // namespace api
} // namespace librbd

#endif // CEPH_LIBRBD_API_GROUP_QOS_H
