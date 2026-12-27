// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <chrono>
#include <boost/intrusive/list.hpp>
#include <boost/intrusive_ptr.hpp>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/timer.hh>
#include "crimson/common/exception.h"
#include "erasure-code/ErasureCodeInterface.h"
#include "erasure-code/ErasureCodePlugin.h"
#include "include/buffer_fwd.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"
#include "osd/ECCommon.h"
#include "osd/ECUtil.h"
#include "osd/osd_types.h"
#include "pg_backend.h"

namespace crimson::osd {

class PG;

class ECBackend : public PGBackend,
		  public ECCommon
{
  static ceph::ErasureCodeInterfaceRef create_ec_impl(
    const ec_profile_t& ec_profile);

public:
  ECBackend(pg_shard_t whoami,
	    crimson::osd::PG& pg,
	    CollectionRef coll,
	    crimson::osd::ShardServices& shard_services,
	    store_index_t store_index,
	    const ec_profile_t& ec_profile,
	    uint64_t stripe_width,
	    bool fast_read,
	    bool allows_ecoverwrites,
	    DoutPrefixProvider &dpp,
	    ECListener &eclistener);
  ~ECBackend() override {
    rmw_pipeline.cancel_deferred_roll_forward();
  }
  seastar::future<> stop() final {
    rmw_pipeline.cancel_deferred_roll_forward();
    unlogged_local_tids.clear();
    unlogged_local_cv.broken();
    return seastar::now();
  }
  void on_actingset_changed(bool same_primary) final;

  // the outer future resolves once the sub-write is in the log and
  // submitted to the store, the inner one once it is committed
  using rep_write_ret_t = std::tuple<interruptible_future<>>;
  interruptible_future<rep_write_ret_t> handle_rep_write_op(
    Ref<MOSDECSubOpWrite>,
    crimson::osd::PG& pg);
  write_iertr::future<> handle_rep_write_reply(ECSubWriteReply&& op);
  ll_read_ierrorator::future<ECSubReadReply> handle_rep_read_op(ECSubRead&);
  ll_read_ierrorator::future<ECSubReadReply> handle_rep_read_op(Ref<MOSDECSubOpRead>);
  ll_read_ierrorator::future<> handle_rep_read_reply(ECSubReadReply& mop);
  ll_read_ierrorator::future<> handle_rep_read_reply(Ref<MOSDECSubOpReadReply>);
  ll_read_ierrorator::future<> local_sub_read(ECSubRead op);
  // Returns a future that resolves once any in-flight sub-writes to the
  // objects read by `op` have committed to the local object store.
  seastar::future<> wait_for_pending_sub_writes(const ECSubRead &op) const;
  // Resolves once every earlier local sub-write is in the log. Hold the
  // units while adding entries to the log another way, to keep the
  // entries in order.
  interruptible_future<seastar::semaphore_units<>> order_local_log();

  IsPGRecoverablePredicate *get_is_recoverable_predicate() const final {
    return new ECRecPred(&sinfo, ec_impl);
  }
  IsPGReadablePredicate *get_is_readable_predicate() const final {
    return new ECReadPred(whoami, &sinfo, ec_impl);
  }

  PGBackend::get_attr_ierrorator::future<ceph::bufferlist> getxattr(
    const hobject_t& soid,
    std::string&& key) const final;

  // used by PG::PGLogEntryHandler, see osd/PGLogTrimmer.h
  const ECUtil::stripe_info_t &ec_get_sinfo() const {
    return sinfo;
  }
  std::pair<gen_t, bool> omap_get_generation(const hobject_t &hoid) const {
    return ec_omap_journal.get_generation(hoid);
  }
  bool remove_ec_omap_journal_entry(
    const hobject_t &hoid,
    const ECOmapJournalEntry &entry) {
    return ec_omap_journal.remove_entry(hoid, entry);
  }
  void omap_trim_delete_from_journal(
    const hobject_t &hoid,
    const version_t version) {
    ec_omap_journal.trim_delete(hoid, version);
  }

private:
  friend class ECRecoveryBackend;

  ll_read_ierrorator::future<ceph::bufferlist>
  _read(const hobject_t& hoid,
        uint64_t object_size,
        uint64_t off,
        uint64_t len,
        uint32_t flags) final;
  rep_op_fut_t
  submit_transaction(const std::set<pg_shard_t> &pg_shards,
       crimson::osd::ObjectContextRef&& obc,
       crimson::osd::ObjectContextRef&& new_clone,
       crimson::osd::ObjectContextRef&& rollback_to,
       crimson::osd::ObjectContextRef&& head_obc,
       ceph::os::Transaction&& txn,
       osd_op_params_t&& req,
       epoch_t min_epoch, epoch_t max_epoch,
       std::vector<pg_log_entry_t>&& log_entries,
       const PGLog &pg_log) final;
  seastar::future<> request_committed(const osd_reqid_t& reqid,
				       const eversion_t& version) final {
    return seastar::now();
  }

  // snap_txn: the snap mapper keys to apply with the sub-write, if any
  write_iertr::future<> handle_sub_write(
    pg_shard_t from,
    ECSubWrite&& op,
    ECListener& pg,
    std::optional<ceph::os::Transaction> &&snap_txn);
  // the primary's own sub-write, and its reply to itself
  write_iertr::future<> handle_local_sub_write(
    pg_shard_t from,
    ECSubWrite &op,
    crimson::osd::PG& pg);
  // keeps the primary's own sub-writes, which can wait for
  // update_snap_map(), in order in the log
  seastar::semaphore local_log_order{1};
  // tids of primary ops submitted to rmw_pipeline whose log entries have not
  // yet been appended via pg.log_operation(); order_local_log() waits for
  // this set to drain so submit_error_log() cannot append a higher version
  // ahead of an EC op still waiting on RMW reads.
  std::set<ceph_tid_t> unlogged_local_tids;
  seastar::condition_variable unlogged_local_cv;

  // Tracks in-flight sub-writes per object until their store transaction
  // commits so subsequent ECSubReads on SeaStore cannot observe stale data
  // from an earlier sub-write still queued in pending_txns.
  struct PendingSubWrite {
    uint64_t seq = 0;
    seastar::lw_shared_ptr<seastar::shared_promise<>> pr;
  };
  std::map<hobject_t, PendingSubWrite> pending_sub_writes;
  uint64_t next_sub_write_seq = 0;

  struct SubWriteCommitGuard {
    ECBackend* backend = nullptr;
    uint64_t seq = 0;
    std::vector<hobject_t> oids;
    seastar::lw_shared_ptr<seastar::shared_promise<>> pr;

    SubWriteCommitGuard() = default;
    SubWriteCommitGuard(
      ECBackend* backend,
      uint64_t seq,
      std::vector<hobject_t>&& oids,
      seastar::lw_shared_ptr<seastar::shared_promise<>>&& pr)
      : backend(backend), seq(seq), oids(std::move(oids)), pr(std::move(pr)) {}
    SubWriteCommitGuard(const SubWriteCommitGuard&) = delete;
    SubWriteCommitGuard& operator=(const SubWriteCommitGuard&) = delete;
    SubWriteCommitGuard(SubWriteCommitGuard&& other) noexcept
      : backend(std::exchange(other.backend, nullptr)),
        seq(other.seq),
        oids(std::move(other.oids)),
        pr(std::move(other.pr)) {}
    SubWriteCommitGuard& operator=(SubWriteCommitGuard&& other) noexcept {
      if (this != &other) {
        finish();
        backend = std::exchange(other.backend, nullptr);
        seq = other.seq;
        oids = std::move(other.oids);
        pr = std::move(other.pr);
      }
      return *this;
    }
    ~SubWriteCommitGuard() {
      finish();
    }
    void finish() {
      if (!backend) {
        return;
      }
      auto* b = std::exchange(backend, nullptr);
      for (const auto& oid : oids) {
        auto it = b->pending_sub_writes.find(oid);
        if (it != b->pending_sub_writes.end() && it->second.seq == seq) {
          b->pending_sub_writes.erase(it);
        }
      }
      if (pr) {
        pr->set_value();
        pr = nullptr;
      }
    }
  };
  SubWriteCommitGuard register_pending_sub_write(const ECSubWrite &op);

  void handle_sub_write(
    pg_shard_t from,
    OpRequestRef msg,
    ECSubWrite &op,
    const ZTracer::Trace &trace,
    ECListener& eclistener) override;

  void handle_sub_read_n_reply(
    pg_shard_t from,
    ECSubRead &op,
    const ZTracer::Trace &trace) override;

  ll_read_errorator::future<ceph::bufferlist> maybe_chunked_read(
    const hobject_t& obj,
    const ECSubRead& op,
    std::uint64_t off,
    std::uint64_t size,
    std::uint32_t flags);

  void objects_read_and_reconstruct(
    const std::map<hobject_t, std::list<ec_align_t>> &reads,
    bool fast_read,
    uint64_t object_size,
    GenContextURef<ec_extents_t &&> &&func) override;

  void objects_read_and_reconstruct_for_rmw(
    std::map<hobject_t, read_request_t> &&to_read,
    GenContextURef<ec_extents_t&&> &&func) override;

  crimson::osd::PG& pg;
  ceph::ErasureCodeInterfaceRef ec_impl;
  const ECUtil::stripe_info_t sinfo;

  const bool fast_read;
  const bool allows_ecoverwrites;

  class C_ECReadComplete;
  struct PendingRead : boost::intrusive::list_base_hook<
      boost::intrusive::link_mode<boost::intrusive::auto_unlink>> {
    virtual ~PendingRead() = default;
    virtual void cancel(const crimson::common::actingset_changed& e) = 0;
  };
  // Declared before read_pipeline so in-flight C_ECReadComplete objects
  // unlink safely if read_pipeline is destroyed while reads are pending.
  boost::intrusive::list<
    PendingRead,
    boost::intrusive::constant_time_size<false>> pending_reads;

  ECCommon::ReadPipeline read_pipeline;
  ECCommon::RMWPipeline rmw_pipeline;

  static constexpr std::chrono::milliseconds ROLL_FORWARD_DELAY{500};
  seastar::timer<seastar::lowres_clock> roll_forward_timer;
  // Temporarily set during roll_forward_timer's flush_deferred_roll_forward()
  // so handle_sub_write() hands its local-shard future back to
  // interruptor::with_interruption() instead of detaching it.
  interruptible_future<> *local_sub_write_collector = nullptr;

  bool is_erasure() const override { return true; }
};

}
