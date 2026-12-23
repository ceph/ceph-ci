// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "common/dout.h"
#include "include/buffer.h"
#include "os/Transaction.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"

/*
 * The counterpart of osd/PGLogTrimmer.h: what applies the rollback info of
 * a log entry when a shard has to undo the entry, and what records which
 * shards an entry did not write to.
 *
 * They are shared by the classic and the crimson OSD, as the shards of a PG
 * have to agree on the outcome. All of it only adds to a transaction.
 * Backend is the type that holds the PG's state; it must provide:
 *
 *  - get_parent(), returning a pointer to an object with get_pool(),
 *    whoami_shard(), get_info(), get_dpp(), pgb_get_osdmap(),
 *    pgb_get_osdmap_epoch(), pgb_set_object_snap_mapping(hoid, snaps, t)
 *    and pgb_clear_object_snap_mapping(hoid, t)
 *  - object_size_to_shard_size(size, shard): the size that an object of
 *    this size has on the shard
 */
namespace pg_log_rollback {

template <typename Backend>
struct RollbackVisitor : public ObjectModDesc::Visitor {
  const hobject_t &hoid;
  Backend *pg;
  const pg_log_entry_t &entry;
  const coll_t coll;
  ceph::os::Transaction t;
  RollbackVisitor(
    Backend *pg,
    const pg_log_entry_t &entry)
    : hoid(entry.soid), pg(pg), entry(entry),
      coll(pg->get_parent()->get_info().pgid) {}
  void append(uint64_t old_size) override {
    ceph::os::Transaction temp;
    auto dpp = pg->get_parent()->get_dpp();
    const uint64_t shard_size = pg->object_size_to_shard_size(old_size,
		     pg->get_parent()->whoami_shard().shard);
    ldpp_dout(dpp, 20) << " entry " << entry.version
		       << " rollback append object_size " << old_size
		       << " shard_size " << shard_size << dendl;
    ceph_assert(!hoid.is_temp());
    temp.truncate(coll, get_ghobject(), shard_size);
    temp.append(t);
    temp.swap(t);
  }
  void setattrs(std::map<std::string, std::optional<ceph::buffer::list>> &attrs) override {
    auto dpp = pg->get_parent()->get_dpp();
    const pg_pool_t &pool = pg->get_parent()->get_pool();
    if (pool.is_nonprimary_shard(pg->get_parent()->whoami_shard().shard)) {
      if (entry.is_written_shard(pool.get_relative_shard(pg->get_parent()->whoami_shard().shard))) {
        // Written shard - only rollback OI attr
	ldpp_dout(dpp, 20) << " entry " << entry.version
			   << " written shard OI attr rollback "
			   << pg->get_parent()->whoami_shard().shard
			   << dendl;
	ceph::os::Transaction temp;
	rollback_setattrs(attrs, &temp, true);
	temp.append(t);
	temp.swap(t);
      } else {
	// Unwritten shard - nothing to rollback
	ldpp_dout(dpp, 20) << " entry " << entry.version
			   << " unwritten shard skipping attr rollback "
			   << pg->get_parent()->whoami_shard().shard
			   << dendl;
      }
    } else {
      // Primary shard - rollback all attrs
      ldpp_dout(dpp, 20) << " entry " << entry.version
			 << " primary_shard attr rollback "
			 << pg->get_parent()->whoami_shard().shard
			 << dendl;
      ceph::os::Transaction temp;
      rollback_setattrs(attrs, &temp, false);
      temp.append(t);
      temp.swap(t);
    }
  }
  void rmobject(version_t old_version) override {
    ceph::os::Transaction temp;
    ceph_assert(!hoid.is_temp());
    temp.remove(coll, get_ghobject());
    temp.collection_move_rename(
      coll,
      get_ghobject(old_version),
      coll,
      get_ghobject());
    temp.append(t);
    temp.swap(t);
  }
  void try_rmobject(version_t old_version) override {
    ceph::os::Transaction temp;
    ceph_assert(!hoid.is_temp());
    ldpp_dout(pg->get_parent()->get_dpp(), 20)
      << __func__ << " " << hoid << " " << old_version << dendl;
    temp.remove(coll, get_ghobject());
    temp.try_rename(
      coll,
      get_ghobject(old_version),
      get_ghobject());
    temp.append(t);
    temp.swap(t);
  }
  void create() override {
    ceph::os::Transaction temp;
    ceph_assert(!hoid.is_temp());
    temp.remove(coll, get_ghobject());
    pg->get_parent()->pgb_clear_object_snap_mapping(hoid, &temp);
    temp.append(t);
    temp.swap(t);
  }
  void update_snaps(const std::set<snapid_t> &snaps) override {
    ceph::os::Transaction temp;
    pg->get_parent()->pgb_set_object_snap_mapping(hoid, snaps, &temp);
    temp.append(t);
    temp.swap(t);
  }
  void rollback_extents(
    const version_t gen,
    const std::vector<std::pair<uint64_t, uint64_t>> &extents,
    const uint64_t object_size,
    const std::vector<shard_id_set> &shards) override {
    ceph::os::Transaction temp;
    const pg_pool_t& pool = pg->get_parent()->get_pool();
    ceph_assert(entry.written_shards.empty() ||
		pool.allows_ecoptimizations());
    auto dpp = pg->get_parent()->get_dpp();
    bool donework = false;
    const shard_id_t rel_shard =
      pool.get_relative_shard(pg->get_parent()->whoami_shard().shard);
    ceph_assert(shards.empty() || shards.size() == extents.size());
    for (unsigned int i = 0; i < extents.size(); i++) {
      if (shards.empty() ||
	  shards[i].empty() ||
          shards[i].contains(rel_shard)) {
	// Written shard - rollback extents
	const uint64_t shard_size = pg->object_size_to_shard_size(
				      object_size,
				      pg->get_parent()->whoami_shard().shard);
	ldpp_dout(dpp, 20) << " entry " << entry.version
			   << " written shard rollback_extents "
			   << entry.written_shards
			   << " shards "
			   << (shards.empty() ? shard_id_set() : shards[i])
			   << " " << pg->get_parent()->whoami_shard().shard
			   << " " << object_size
			   << " " << shard_size
			   << dendl;
	rollback_extent(gen, extents[i].first, extents[i].second,
			shard_size, &temp);
	donework = true;
      } else {
	// Unwritten shard - nothing to rollback
	ldpp_dout(dpp, 20) << " entry " << entry.version
			   << " unwritten shard skipping rollback_extents "
			   << entry.written_shards
			   << " " << pg->get_parent()->whoami_shard().shard
			   << dendl;
      }
    }
    if (donework) {
      t.remove(coll, get_ghobject(gen));
      temp.append(t);
      temp.swap(t);
    }
  }

private:
  /// The object on this shard, or what an entry stashed of it
  ghobject_t get_ghobject(gen_t gen = ghobject_t::NO_GEN) const {
    return ghobject_t(hoid, gen, pg->get_parent()->whoami_shard().shard);
  }

  /// Reapply old attributes
  void rollback_setattrs(
    std::map<std::string, std::optional<ceph::buffer::list>> &old_attrs,
    ceph::os::Transaction *t,
    bool only_oi) {
    std::map<std::string, ceph::buffer::list, std::less<>> to_set;
    ceph_assert(!hoid.is_temp());
    for (auto i = old_attrs.begin(); i != old_attrs.end(); ++i) {
      if (i->second) {
	to_set[i->first] = *(i->second);
      } else if (!only_oi) {
	t->rmattr(
	  coll,
	  get_ghobject(),
	  i->first);
      }
    }
    if (only_oi) {
      auto oi_iter = to_set.find(OI_ATTR);
      ceph_assert(oi_iter != to_set.end());
      object_info_t oi;
      auto p = oi_iter->second.cbegin();
      decode(oi, p);

      shard_id_t my_shard = pg->get_parent()->whoami_shard().shard;
      const shard_id_t rel_shard = pg->get_parent()->get_pool().get_relative_shard(my_shard);
      if (oi.shard_versions.contains(rel_shard) && oi.shard_versions.at(rel_shard) != oi.version) {
	oi.version = oi.shard_versions.at(rel_shard);
	std::erase_if(oi.shard_versions,
	  [&oi](const auto& kv) { return kv.second >= oi.version; });

	ceph::buffer::list bl;
	encode(oi, bl, pg->get_parent()->pgb_get_osdmap()->get_features(
	  CEPH_ENTITY_TYPE_OSD, nullptr));

	t->setattr(
	  coll,
	  get_ghobject(),
	  OI_ATTR,
	  bl);
      } else {
	t->setattr(
	  coll,
	  get_ghobject(),
	  OI_ATTR,
	  oi_iter->second);
      }
    } else {
      t->setattrs(
	coll,
	get_ghobject(),
	to_set);
    }
  }

  /// Clone an extent back into place
  void rollback_extent(
    version_t gen,
    const uint64_t offset,
    uint64_t length,
    const uint64_t shard_size,
    ceph::os::Transaction *t) {
    auto dpp = pg->get_parent()->get_dpp();
    if (offset >= shard_size) {
      // extent on this shard is beyond the end of the object - nothing to do
      ldpp_dout(dpp, 20) << __func__ << " " << hoid << " "
	       << offset << "~" << length << " is out of range "
	       << shard_size << dendl;
    } else {
      if (offset + length > shard_size) {
	ldpp_dout(dpp, 20) << __func__ << " " << length << " is being truncated" << dendl;
	// extent on this shard goes beyond end of the object - truncate length
	length = shard_size - offset;
      }
      ldpp_dout(dpp, 20) << __func__ << " " << hoid << " " << offset << "~" << length
	       << dendl;
      t->clone_range(
	coll,
	get_ghobject(gen),
	get_ghobject(),
	offset,
	length,
	offset);
    }
  }
};

/// Undo an entry, which must be one that can be rolled back
template <typename Backend>
void rollback(
  Backend *pg,
  const pg_log_entry_t &entry,
  ceph::os::Transaction *t)
{
  ceph_assert(entry.mod_desc.can_rollback());
  RollbackVisitor<Backend> vis(pg, entry);
  entry.mod_desc.visit(&vis);
  t->append(vis.t);
}

/// Record in info which shards the entry did not write to
template <typename Backend>
void partial_write(
  Backend *pg,
  pg_info_t *info,
  eversion_t previous_version,
  const pg_log_entry_t &entry)
{
  ceph_assert(info != nullptr);
  if (entry.written_shards.empty() && info->partial_writes_last_complete.empty()) {
    return;
  }
  const pg_pool_t &pool = pg->get_parent()->get_pool();
  if (pool.is_nonprimary_shard(pg->get_parent()->whoami_shard().shard)) {
    // Don't update pwlc on nonprimary shards because they only
    // observe writes that update their shard
    return;
  }
  auto dpp = pg->get_parent()->get_dpp();
  ldpp_dout(dpp, 20) << __func__ << " version=" << entry.version
		     << " written_shards=" << entry.written_shards
		     << " pwlc=e" << info->partial_writes_last_complete_epoch
		     << ":" << info->partial_writes_last_complete
		     << " previous_version=" << previous_version
		     << dendl;
  for (shard_id_t shard : pool.nonprimary_shards) {
    // nonprimary_shards and partial_writes_last_complete are keyed by absolute
    // shard id, but written_shards holds relative ids.
    auto pwlc_iter = info->partial_writes_last_complete.find(shard);
    if (!entry.is_written_shard(pool.get_relative_shard(shard))) {
      if (pwlc_iter == info->partial_writes_last_complete.end()) {
	// 1st partial write since all logs were updated
	info->partial_writes_last_complete[shard] =
	  std::pair(previous_version, entry.version);
        info->partial_writes_last_complete_epoch = pg->get_parent()->pgb_get_osdmap_epoch();
	continue;
      }
      auto &&[old_v,  new_v] = pwlc_iter->second;
      if (old_v == new_v) {
        if (old_v.version == eversion_t::max().version) {
	  // shard is backfilling or in async recovery, pwlc is
	  // invalid
	  ldpp_dout(dpp, 20) << __func__ << " pwlc invalid " << shard
			   << dendl;
	} else if (old_v >= entry.version) {
	  // Abnormal case - consider_adjusting_pwlc may advance pwlc
	  // during peering because all shards have updates but these
	  // have not been marked complete. At the end of peering
	  // partial_write catches up with these entries - these need
	  // to be ignored to preserve old_v.epoch
	  ldpp_dout(dpp, 20) << __func__ << " pwlc is ahead of entry " << shard
			   << dendl;
	} else {
	  old_v = previous_version;
	  new_v = entry.version;
	  info->partial_writes_last_complete_epoch = pg->get_parent()->pgb_get_osdmap_epoch();
	}
      } else if (new_v == previous_version) {
	// Subsequent partial write, contiguous versions
	new_v = entry.version;
	info->partial_writes_last_complete_epoch = pg->get_parent()->pgb_get_osdmap_epoch();
      } else {
	// Subsequent partial write, discontiguous versions
	ldpp_dout(dpp, 20) << __func__ << " cannot update shard " << shard
			   << dendl;
      }
    } else if (pwlc_iter != info->partial_writes_last_complete.end()) {
      auto &&[old_v,  new_v] = pwlc_iter->second;
      // Log updated or shard absent, partial write entry is a no-op
      if (old_v.version == eversion_t::max().version) {
	// shard is backfilling or in async recovery, pwlc is invalid
	ldpp_dout(dpp, 20) << __func__ << " pwlc invalid " << shard
			   << dendl;
      } else if (old_v >= entry.version) {
	// Abnormal case - see above
	ldpp_dout(dpp, 20) << __func__ << " pwlc is ahead of entry " << shard
			   << dendl;
      } else {
	old_v = new_v = entry.version;
	info->partial_writes_last_complete_epoch = pg->get_parent()->pgb_get_osdmap_epoch();
      }
    }
  }
  ldpp_dout(dpp, 20) << __func__ << " after pwlc=e"
		     << info->partial_writes_last_complete_epoch
		     << ":" << info->partial_writes_last_complete << dendl;
}

} // namespace pg_log_rollback
