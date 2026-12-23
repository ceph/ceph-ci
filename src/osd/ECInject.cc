// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#include "ECInject.h"
#include "common/ceph_mutex.h"

#include <map>

namespace ECInject {

  // Error inject interfaces
  static ceph::recursive_mutex lock =
    ceph::make_recursive_mutex("ECCommon::lock");
  static std::map<ghobject_t,std::pair<int64_t,int64_t>> read_failures0;
  static std::map<ghobject_t,std::pair<int64_t,int64_t>> read_failures1;
  static std::map<ghobject_t,std::pair<int64_t,int64_t>> write_failures0;
  static std::map<ghobject_t,std::pair<int64_t,int64_t>> write_failures1;
  static std::map<ghobject_t,std::pair<int64_t,int64_t>> write_failures2;
  static std::map<ghobject_t,std::pair<int64_t,int64_t>> write_failures3;
  static std::map<ghobject_t,shard_id_t> write_failures0_shard;
  static std::set<osd_reqid_t> write_failures0_reqid;
  // peers that miss a write, and the start of the interval of that write
  static std::map<std::pair<pg_t,pg_shard_t>,epoch_t> cut_off;
  static std::set<hobject_t> parity_reads;
  /**
   * Configure a read error inject that typically forces additional reads of
   * shards in an EC pool to recover data using the redundancy. With multiple
   * errors it is possible to force client reads to fail.
   *
   * Type 0 - Simulate a medium error. Fail a read with -EIO to force
   * additional reads and a decode
   *
   * Type 1 - Simulate a missing OSD. Dont even try to read a shard
   *
   * @brief Set up a read error inject for an object in an EC pool.
   * @param o Target object for the error inject.
   * @param when Error inject starts after this many object store reads.
   * @param duration Error inject affects this many object store reads.
   * @param type Type of error inject 0 = EIO, 1 = missing shard.
   * @return string Result of configuring the error inject.
   */
  std::string read_error(const ghobject_t& o,
				   const int64_t type,
				   const int64_t when,
				   const int64_t duration) {
    std::lock_guard<ceph::recursive_mutex> l(lock);
    ghobject_t os = o;
    if (os.hobj.oid.name == "*") {
      os.hobj.set_hash(0);
    }
    switch (type) {
    case 0:
      read_failures0[os] = std::pair(when, duration);
      return "ok - read returns EIO";
    case 1:
      read_failures1[os] = std::pair(when, duration);
      return "ok - read pretends shard is missing";
    default:
      break;
    }
    return "unrecognized error inject type";
  }

  /**
   * Configure a write error inject that either fails an OSD or causes a
   * client write operation to be rolled back.
   *
   * Type 0 - Tests rollback. Drop a write I/O to a shard, then simulate an OSD
   * down to force rollback to occur, lastly fail the retried write from the
   * client so the results of the rollback can be inspected.
   *
   * Type 1 - Drop a write I/O to a shard, and all later ones of the PG to this
   * shard until the next interval. When the write only lacks this shard, a
   * type 2 inject follows, as the write I/O would hang otherwise.
   *
   * Type 2 - Simulate an OSD down (ceph osd down) to force a new epoch when a
   * write I/O only lacks the commit of one shard.
   *
   * Type 3 - Abort when an OSD processes a write I/O to a shard. Typically the
   * client write will be commited while the OSD is absent which will result in
   * recovery or backfill later when the OSD returns.
   *
   * @brief Set up a write error inject for an object in an EC pool.
   * @param o Target object for the error inject.
   * @param when Error inject starts after this many object store reads.
   * @param duration Error inject affects this many object store reads.
   * @param type Type of error inject 0 = EIO, 1 = missing shard.
   * @return string Result of configuring the error inect.
   */
  std::string write_error(const ghobject_t& o,
				    const int64_t type,
				    const int64_t when,
				    const int64_t duration) {
    std::lock_guard<ceph::recursive_mutex> l(lock);
    std::map<ghobject_t,std::pair<int64_t,int64_t>> *failures;
    ghobject_t os = o;
    bool no_shard = true;
    std::string result;
    switch (type) {
    case 0:
      failures = &write_failures0;
      result = "ok - drop write, sim OSD down and fail client retry with EINVAL";
      break;
    case 1:
      failures = &write_failures1;
      no_shard = false;
      result = "ok - drop write to shard";
      break;
    case 2:
      failures = &write_failures2;
      result = "ok - inject OSD down";
      break;
    case 3:
      if (duration != 1) {
        return "duration must be 1";
      }
      failures = &write_failures3;
      result = "ok - write abort OSDs";
      break;
    default:
      return "unrecognized error inject type";
    }
    if (no_shard) {
      os.set_shard(shard_id_t::NO_SHARD);
    }
    if (os.hobj.oid.name == "*") {
      os.hobj.set_hash(0);
    }
    (*failures)[os] = std::pair(when, duration);
    if (type == 0) {
      write_failures0_shard[os] = o.shard_id;
    }
    return result;
  }

  /**
   * Configure a parity read inject that typically forces parity shards in an
   * EC pool to be returned along with the data shards.
   *
   * @brief Set up a parity read inject for an object in an EC pool.
   * @param o Target object for the parity read inject.
   * @return string Result of configuring the inject.
   */
  std::string parity_read(const hobject_t& o) {
    std::lock_guard<ceph::recursive_mutex> l(lock);
    parity_reads.insert(o);
    return "ok - parity read inject set";
  }

  /**
   * @brief Clear a previously configured read error inject.
   * @param o Target object for the error inject.
   * @param type Type of error inject 0 = EIO, 1 = missing shard.
   * @return string Indication of how many errors were cleared.
   */
  std::string clear_read_error(const ghobject_t& o,
				         const int64_t type) {
    std::lock_guard<ceph::recursive_mutex> l(lock);
    std::map<ghobject_t,std::pair<int64_t,int64_t>> *failures;
    ghobject_t os = o;
    int64_t remaining = 0;
    switch (type) {
    case 0:
      failures = &read_failures0;
      break;
    case 1:
      failures = &read_failures1;
      break;
    default:
      return "unrecognized error inject type";
    }
    if (os.hobj.oid.name == "*") {
      os.hobj.set_hash(0);
    }
    auto it = failures->find(os);
    if (it != failures->end()) {
      remaining = it->second.second;
      failures->erase(it);
    }
    if (remaining == 0) {
      return "no outstanding error injects";
    } else if (remaining == 1) {
      return "ok - 1 inject cleared";
    }
    return "ok - " + std::to_string(remaining) + " injects cleared";
  }

  /**
   * @brief Clear a previously configured write error inject.
   * @param o Target object for the error inject.
   * @param type Type of error inject 0 = EIO, 1 = missing shard.
   * @return string Indication of how many errors were cleared.
   */
  std::string clear_write_error(const ghobject_t& o,
					  const int64_t type) {
    std::lock_guard<ceph::recursive_mutex> l(lock);
    std::map<ghobject_t,std::pair<int64_t,int64_t>> *failures;
    ghobject_t os = o;
    bool no_shard = true;
    int64_t remaining = 0;
    switch (type) {
    case 0:
      failures = &write_failures0;
      break;
    case 1:
      failures = &write_failures1;
      no_shard = false;
      break;
    case 2:
      failures = &write_failures2;
      break;
    case 3:
      failures = &write_failures3;
      break;
    default:
      return "unrecognized error inject type";
    }
    if (no_shard) {
      os.set_shard(shard_id_t::NO_SHARD);
    }
    if (os.hobj.oid.name == "*") {
      os.hobj.set_hash(0);
    }
    auto it = failures->find(os);
    if (it != failures->end()) {
      remaining = it->second.second;
      failures->erase(it);
      if (type == 0) {
        write_failures0_shard.erase(os);
      }
    }
    if (remaining == 0) {
      return "no outstanding error injects";
    } else if (remaining == 1) {
      return "ok - 1 inject cleared";
    }
    return "ok - " + std::to_string(remaining) + " injects cleared";
  }

  /**
   * @brief Clear a previously configured parity read inject.
   * @param o Target object for the clear parity read inject.
   * @return string Indication of whether the inject was cleared.
   */
  std::string clear_parity_read(const hobject_t& o) {
    std::lock_guard<ceph::recursive_mutex> l(lock);
    if (!parity_reads.count(o)) {
      return "no outstanding parity read inject";
    }
    parity_reads.erase(o);
    return "ok - parity read inject cleared";
  }

  /**
   * @brief Find the error inject that applies to an object.
   *
   * One for the object itself goes first. The object name "*" stands for all
   * objects of a namespace, and without a namespace for all objects of the
   * pool. Both include clones and objects with a locator key.
   */
  static std::map<ghobject_t,std::pair<int64_t,int64_t>>::iterator find_error(
    const ghobject_t& o,
    std::map<ghobject_t,std::pair<int64_t,int64_t>> *failures)
  {
    auto it = failures->find(o);
    if (it == failures->end()) {
      ghobject_t os = o;
      os.hobj.oid.name = "*";
      os.hobj.set_key("");
      os.hobj.snap = CEPH_NOSNAP;
      os.hobj.set_hash(0);
      it = failures->find(os);
      if (it == failures->end()) {
        os.hobj.nspace.clear();
        it = failures->find(os);
      }
    }
    return it;
  }

  static bool test_error(const ghobject_t& o,
    std::map<ghobject_t,std::pair<int64_t,int64_t>> *failures)
  {
    std::lock_guard<ceph::recursive_mutex> l(lock);
    auto it = find_error(o, failures);
    if (it != failures->end()) {
      auto && [when,duration] = it->second;
      if (when > 0) {
        when--;
        return false;
      }
      if (--duration <= 0) {
        failures->erase(it);
      }
      return true;
    }
    return false;
  }

  bool test_read_error0(const ghobject_t& o)
  {
    return test_error(o, &read_failures0);
  }

  bool test_read_error1(const ghobject_t& o)
  {
    return test_error(o, &read_failures1);
  }

  bool test_write_error0(const hobject_t& o,
				   const osd_reqid_t& reqid) {
    std::lock_guard<ceph::recursive_mutex> l(lock);
    ghobject_t os = ghobject_t(o, ghobject_t::NO_GEN, shard_id_t::NO_SHARD);
    if (write_failures0_reqid.count(reqid)) {
      // Matched reqid of retried write - flag for failure
      write_failures0_reqid.erase(reqid);
      return true;
    }
    auto it = find_error(os, &write_failures0);
    if (it != write_failures0.end()) {
      auto && [when, duration] = it->second;
      auto shard = write_failures0_shard.find(it->first)->second;
      if (when > 0) {
        when--;
      } else {
        if (--duration <= 0) {
	  write_failures0_shard.erase(it->first);
	  write_failures0.erase(it);
        }
        // Error inject triggered - save reqid
        write_failures0_reqid.insert(reqid);
        // Set up error inject to drop message to primary
        write_error(ghobject_t(o, ghobject_t::NO_GEN, shard), 1, 0, 1);
      }
    }
    return false;
  }

  /**
   * @brief Test whether a peer has missed a write in this interval.
   *
   * It must not get any later log entry of the PG then: OSDs rely on their
   * connections to lose nothing while an interval lasts, so peering would not
   * notice the hole in the log of the shard, and its copy of the object would
   * stay old.
   *
   * @param pgid The PG.
   * @param peer OSD and shard that the write is for.
   * @param interval First epoch of the current interval.
   */
  bool test_cut_off(const pg_t& pgid, const pg_shard_t& peer,
				   epoch_t interval) {
    std::lock_guard<ceph::recursive_mutex> l(lock);
    auto it = cut_off.find({pgid, peer});
    return it != cut_off.end() && it->second == interval;
  }

  bool test_write_error1(const hobject_t& o, const pg_t& pgid,
				   const pg_shard_t& peer, epoch_t interval) {
    std::lock_guard<ceph::recursive_mutex> l(lock);
    if (test_cut_off(pgid, peer, interval)) {
      return true;
    }
    const ghobject_t os(o, ghobject_t::NO_GEN, peer.shard);
    bool rc = test_error(os, &write_failures1);
    if (rc) {
      // Set up error inject to generate OSD down
      write_error(os, 2, 0, 1);
      cut_off[{pgid, peer}] = interval;
    }
    return rc;
  }

  bool test_write_error2(const hobject_t& o) {
    return test_error(
      ghobject_t(o, ghobject_t::NO_GEN, shard_id_t::NO_SHARD),
      &write_failures2);
  }

  bool test_write_error3(const hobject_t& o) {
    return test_error(
      ghobject_t(o, ghobject_t::NO_GEN, shard_id_t::NO_SHARD),
      &write_failures3);
  }

  /**
   * @brief Test whether parity read inject is set for a particular object.
   * @param o Target object for the parity read inject.
   * @return bool true if set, otherwise false.
   */
  bool test_parity_read(const hobject_t& o)
  {
    std::lock_guard<ceph::recursive_mutex> l(lock);
    return (parity_reads.count(o));
  }
} // ECInject