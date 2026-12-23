// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <exception>
#include <map>
#include <vector>

#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>

#include "common/hobject.h"
#include "include/types.h"
#include "osd/osd_types.h"

class OSDMap;

class MOSDOpReply;

namespace crimson::osd {

class ShardServices;

/**
 * Reads objects of other PGs on behalf of a PG: the source of a copy_from.
 * There is one per reactor. As the Objecter, it sends an op to the primary of
 * the object, also if that is this OSD, and again when a new map changes the
 * target. It does not know cache tiers and pool migration, which crimson OSDs
 * do not support.
 */
class OSDObjecter {
public:
  struct result_t {
    int result = 0;             ///< negative errno if the read failed
    version_t user_version = 0; ///< of the object
    std::vector<OSDOp> ops;     ///< with the outdata, empty if none was sent
  };

  OSDObjecter(ShardServices& shard_services, int whoami)
    : shard_services(shard_services), whoami(whoami) {}

  /// Resolves once the primary has replied, or with -ENOENT if there is no such
  /// pool. An interruption of the caller does not end the wait: the PG 'owner'
  /// must cancel() it. 'flags' are added to those of any read.
  seastar::future<result_t> read(
    const spg_t& owner,
    const object_t& oid,
    const object_locator_t& oloc,
    snapid_t snapid,
    std::vector<OSDOp>&& ops,
    uint32_t flags);

  /// Fail the reads of a PG that has a new interval, or stops.
  void cancel(const spg_t& owner, std::exception_ptr error);

  /// Called for each osdmap, once ShardServices has it.
  void handle_map();

  void handle_reply(boost::intrusive_ptr<MOSDOpReply> m);

  /// Fail all the reads, and any later one.
  void stop();

  /// Wait until nothing refers to this object any more. After stop().
  seastar::future<> close() {
    return gate.close();
  }

private:
  struct target_t {
    int osd = -1;       ///< -1 if there is nobody to send the op to
    epoch_t up_from = 0;
    spg_t pgid;
    unsigned pg_num = 0;
    bool operator==(const target_t&) const = default;
  };
  struct op_t {
    spg_t owner;
    object_t oid;
    object_locator_t oloc;
    snapid_t snapid;
    std::vector<OSDOp> ops;
    uint32_t flags = 0;
    hobject_t hobj;
    target_t target;
    int attempts = 0;
    seastar::promise<result_t> done;
  };
  // references to the ops stay valid
  using ops_t = std::map<ceph_tid_t, op_t>;

  /// Returns 0, or the error to complete the op with
  static int calc_target(const OSDMap& osdmap, op_t& op, target_t& target);

  void maybe_send(ops_t::iterator it, bool force);
  void send(ceph_tid_t tid, op_t& op, epoch_t epoch);
  void complete(ops_t::iterator it, result_t&& result);

  template <typename Func>
  void in_background(Func&& func);

  ShardServices& shard_services;
  const int whoami;
  ops_t in_flight;
  epoch_t last_epoch = 0;
  bool stopped = false;
  seastar::gate gate;
};

} // namespace crimson::osd
