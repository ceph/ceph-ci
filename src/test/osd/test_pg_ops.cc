// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Runs single ops in a PrimaryLogPG with a MemStore, without a cluster. The
 * backend can hold back what an EC pool does later than a replicated one, so
 * that a test decides what happens in between.
 */

#include <functional>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include <unistd.h>

#include <gtest/gtest.h>

#include "cls/cephfs/cls_cephfs.h"
#include "cls/version/cls_version_types.h"
#include "common/Cond.h"
#include "common/Finisher.h"
#include "common/HeartbeatMap.h"
#include "common/WorkQueue.h"
#include "global/global_context.h"
#include "include/Context.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "os/ObjectStore.h"
#include "osd/ClassHandler.h"
#include "osd/OSD.h"
#include "osd/PrimaryLogPG.h"
#include "osd/ReplicatedBackend.h"
#include "osd/scrubber/PrimaryLogScrub.h"
#include "osd/scrubber/scrub_backend.h"
#include "osdc/Objecter.h"
#include "test/osd/MockConnection.h"
#include "test/osd/OSDMapTestHelpers.h"

using namespace std;

struct TestOSD : public OSD {
  using OSD::OSD;
  OSDService &get_service() { return service; }
};

// Keeps the replies
struct ClientConnection : public MockConnection {
  vector<boost::intrusive_ptr<MOSDOpReply>> replies;

  int send_msg(MessageRef &&m) override {
    replies.push_back(boost::static_pointer_cast<MOSDOpReply>(std::move(m)));
    return 0;
  }
  vector<ceph_tid_t> tids() const {
    vector<ceph_tid_t> tids;
    for (auto &reply : replies) {
      tids.push_back(reply->get_tid());
    }
    return tids;
  }
};

// Everything here needs the PG lock
struct TestBackend : public ReplicatedBackend {
  using ReplicatedBackend::ReplicatedBackend;

  struct Write {
    hobject_t oid;
    object_stat_sum_t delta_stats;
    eversion_t version;
    PGTransactionUPtr t;
    eversion_t trim_to;
    eversion_t committed_to;
    vector<pg_log_entry_t> log_entries;
    optional<pg_hit_set_history_t> hset_history;
    Context *on_all_commit;
    ceph_tid_t tid;
    osd_reqid_t reqid;
    OpRequestRef op;
  };
  struct Read {
    hobject_t oid;
    list<pair<ec_align_t, pair<bufferlist*, Context*>>> extents;
    Context *on_complete;
  };

  // Writes that are neither logged nor in the store yet
  bool hold_writes = false;
  list<Write> held_writes;
  // Writes that are in the store, but the PG was not told that they are
  // committed
  bool hold_commits = false;
  map<eversion_t, Context*> held_commits;
  // Entries for the PG log that belong to no write, such as errors. An EC pool
  // does not merge them before earlier writes have got that far.
  bool hold_log_entries = false;
  list<function<void()>> held_log_entries;
  // Only a PG of an EC pool has these
  list<Read> held_reads;
  // The PG of a replicated pool cannot read these
  set<hobject_t> bad_objects;
  // The PG asked another OSD for these. It never gets them from there.
  vector<hobject_t> pulls;

  void submit_transaction(
    const hobject_t &oid,
    const object_stat_sum_t &delta_stats,
    const eversion_t &version,
    PGTransactionUPtr &&t,
    const eversion_t &trim_to,
    const eversion_t &committed_to,
    vector<pg_log_entry_t> &&log_entries,
    optional<pg_hit_set_history_t> &hset_history,
    Context *on_all_commit,
    ceph_tid_t tid,
    osd_reqid_t reqid,
    OpRequestRef op) override {
    held_writes.push_back(Write{
      oid, delta_stats, version, std::move(t), trim_to, committed_to,
      std::move(log_entries), hset_history, on_all_commit, tid, reqid, op});
    if (!hold_writes) {
      submit_next();
    }
  }
  void submit_next() {
    Write write = std::move(held_writes.front());
    held_writes.pop_front();
    if (hold_commits) {
      held_commits[write.version] = std::exchange(
        write.on_all_commit, new LambdaContext([](int) {}));
    }
    ReplicatedBackend::submit_transaction(
      write.oid, write.delta_stats, write.version, std::move(write.t),
      write.trim_to, write.committed_to, std::move(write.log_entries),
      write.hset_history, write.on_all_commit, write.tid, write.reqid,
      write.op);
  }
  void commit(eversion_t version) {
    held_commits.extract(version).mapped()->complete(0);
  }

  void call_write_ordered(function<void(void)> &&cb) override {
    held_log_entries.push_back(std::move(cb));
    if (!hold_log_entries) {
      merge_next();
    }
  }
  void merge_next() {
    auto merge = std::move(held_log_entries.front());
    held_log_entries.pop_front();
    merge();
  }

  int objects_read_sync(
    const hobject_t &oid, uint64_t offset, uint64_t length, uint32_t op_flags,
    bufferlist *bl, uint64_t object_size,
    optional<CoroHandles> coro) override {
    if (bad_objects.contains(oid)) {
      return -EIO;
    }
    return ReplicatedBackend::objects_read_sync(oid, offset, length, op_flags,
                                                bl, object_size, coro);
  }

  // Scrub asks this for an EC pool. Not all plugins can do it.
  bool get_ec_supports_crc_encode_decode() const override {
    return false;
  }

  int recover_object(const hobject_t &oid, eversion_t version,
                     ObjectContextRef head, ObjectContextRef obc,
                     RecoveryHandle *handle) override {
    pulls.push_back(oid);
    return 0;
  }

  void objects_read_async(
    const hobject_t &oid,
    uint64_t object_size,
    const list<pair<ec_align_t, pair<bufferlist*, Context*>>> &to_read,
    Context *on_complete,
    bool fast_read) override {
    held_reads.push_back(Read{oid, to_read, on_complete});
  }
  void finish_read() {
    Read read = std::move(held_reads.front());
    held_reads.pop_front();
    for (auto &[extent, out] : read.extents) {
      out.second->complete(store->read(ch, ghobject_t(read.oid), extent.offset,
                                       extent.size, *out.first));
    }
    read.on_complete->complete(0);
  }

  void on_change() override {
    for (auto &write : held_writes) {
      delete write.on_all_commit;
    }
    held_writes.clear();
    for (auto &[version, on_all_commit] : held_commits) {
      delete on_all_commit;
    }
    held_commits.clear();
    held_log_entries.clear();
    for (auto &read : held_reads) {
      for (auto &[extent, out] : read.extents) {
        delete out.second;
      }
      delete read.on_complete;
    }
    held_reads.clear();
    ReplicatedBackend::on_change();
  }
};

// Runs single steps of a scrub
struct TestScrubber : public PrimaryLogScrub {
  using PrimaryLogScrub::PrimaryLogScrub;

  // [start, end) was selected, so that new writes to it have to wait
  bool can_scrub(const hobject_t &start, const hobject_t &end) {
    m_start = start;
    m_end = end;
    set_subset_last_update(search_log_for_updates());
    return has_pg_marked_new_updates();
  }

  // Ends a repair of an object. This OSD and the replica have the same copy,
  // but the bad one cannot be read. One more OSD can have none. Returns how many
  // copies are to be replaced by recovery.
  int repair(const hobject_t &oid, pg_shard_t replica, pg_shard_t bad,
             std::optional<pg_shard_t> without = std::nullopt) {
    set<pg_shard_t> acting{m_pg_whoami, replica};
    if (without) {
      acting.insert(*without);
    }
    ScrubBackend repair(*this, *m_pg, m_pg_whoami, true, scrub_level_t::deep,
                        acting);
    ObjectStore *store = m_osds->store;
    const ghobject_t goid(oid);
    ScrubMap::object copy;
    struct stat st;
    ceph_assert(0 == store->stat(m_pg->ch, goid, &st));
    copy.size = st.st_size;
    ceph_assert(0 <= store->getattrs(m_pg->ch, goid, copy.attrs));

    repair.new_chunk();
    auto receive = [&](pg_shard_t from, const ScrubMap &objects) {
      auto reply = ceph::make_message<MOSDRepScrubMap>(
        m_pg_id, get_osdmap_epoch(), from);
      encode(objects, reply->get_data());
      repair.decode_received_map(from, *reply);
    };
    copy.read_error = (bad == replica);
    ScrubMap objects;
    objects.objects[oid] = copy;
    receive(replica, objects);
    if (without) {
      receive(*without, ScrubMap());
    }
    copy.read_error = (bad == m_pg_whoami);
    repair.get_primary_scrubmap().objects[oid] = copy;
    repair.scrub_compare_maps(true, get_snap_mapper_accessor());
    ceph_assert(1 == repair.authoritative_peers_count());
    return repair.scrub_process_inconsistent();
  }
};

struct TestPG : public PrimaryLogPG {
  TestBackend *const backend;
  TestScrubber *const scrubber;

  TestPG(OSDService *service, OSDMapRef osdmap, const PGPool &pool,
         spg_t pgid, ECExtentCache::LRU &lru)
    : PrimaryLogPG(service, osdmap, pool, map<string, string>(), pgid, lru),
      backend(new TestBackend(this, coll, ch, service->store, cct)),
      scrubber(new TestScrubber(this)) {
    pgbackend.reset(backend);
    m_scrubber.reset(scrubber);
  }

  using PrimaryLogPG::already_complete;
  using PrimaryLogPG::close_op_ctx;
  using PrimaryLogPG::get_object_context;
  using PrimaryLogPG::object_contexts;
  using PrimaryLogPG::projected_log;
  using PrimaryLogPG::simple_opc_submit;
  using PrimaryLogPG::snapset_contexts;
  using PrimaryLogPG::state_clear;
  using PrimaryLogPG::state_set;
  using PrimaryLogPG::waiting_for_ondisk;

  // The PG treats its pool as an erasure coded one from now on: a read is
  // pending until the backend finishes it. Call this before object contexts are
  // loaded, as these keep the xattrs then.
  void make_pool_erasure() {
    auto &info = const_cast<pg_pool_t&>(pool.info);
    info.type = pg_pool_t::TYPE_ERASURE;
    info.set_flag(pg_pool_t::FLAG_EC_OVERWRITES);
  }

  // What do_op() does with an op after its checks. Most of these are left out:
  // they would stop it, as the PG does not get as far as being active. An op
  // that has to wait for the writes before it, or for a missing object, is run
  // again by run_requeued().
  void run(const OpRequestRef &op) {
    if (op->includes_pg_op()) {
      do_pg_op(op);
      return;
    }
    auto *m = static_cast<MOSDOp*>(op->get_nonconst_req());
    if (is_unreadable_object(m->get_hobj())) {
      wait_for_unreadable_object(m->get_hobj(), op);
      return;
    }
    auto obc = get_object_context(m->get_hobj(), op->may_write());
    ceph_assert(obc);
    auto *ctx = new OpContext(op, m->get_reqid(), &m->ops, obc, this);
    if (!m->has_flag(CEPH_OSD_FLAG_SKIPRWLOCKS) &&
        !get_rw_locks(op->rwordered(), ctx)) {
      close_op_ctx(ctx);
      return;
    }
    execute_ctx(ctx);
  }

  // Runs the ops that the PG has put back into the queue of the OSD. No other
  // thread takes them, as the OSD was not init()ed.
  void run_requeued(OSD &osd) {
    list<OpRequestRef> ops;
    for (auto *shard : osd.shards) {
      scoped_lock l{shard->shard_lock};
      while (!shard->scheduler->empty()) {
        auto work = shard->scheduler->dequeue();
        auto *item = std::get_if<ceph::osd::scheduler::OpSchedulerItem>(&work);
        if (!item) {
          // nothing left that is due, as an op that was put back always is
          break;
        }
        if (auto op = item->maybe_get_op()) {
          ops.push_back(*op);
        }
      }
    }
    for (auto &op : ops) {
      run(op);
    }
  }

  // Ends the copy that an op waits for, as if its first read of the source had
  // got all of an object with this data
  void finish_copy(const hobject_t &oid, const string &data) {
    auto cop = copy_ops.at(oid);
    const ceph_tid_t tid = cop->objecter_tid;
    cop->data.append(data);
    cop->cursor.data_offset = data.size();
    cop->cursor.attr_complete = true;
    cop->cursor.data_complete = true;
    cop->cursor.omap_complete = true;
    cop->results.object_size = data.size();
    cop->results.user_version = 1;
    cop->rval = 0;
    process_copy_chunk(oid, tid, 0);
    // it still has a reference to the PG
    end_read_of_source(tid, -ECANCELED);
  }

  // Ends the copy with an error of its first read of the source. The caller
  // must not have the PG lock, as the completion of the read takes it.
  void fail_copy(const hobject_t &oid, int r) {
    end_read_of_source(copy_ops.at(oid)->objecter_tid, r);
  }

  // The read itself never gets anywhere. It is completed in a thread that is
  // not running, as the OSD was not init()ed.
  void end_read_of_source(ceph_tid_t tid, int r) {
    auto *finisher = osd->get_objecter_finisher(get_pg_shard());
    finisher->start();
    osd->objecter->op_cancel(tid, r);
    finisher->wait_for_empty();
    finisher->stop();
  }

  // Another OSD has good copies of all objects that are there now
  pg_shard_t add_replica() {
    const pg_shard_t replica(
      pg_whoami.osd + 1 + recovery_state.get_peer_missing().size());
    auto &infos = const_cast<map<pg_shard_t, pg_info_t>&>(
      recovery_state.get_peer_info());
    infos.insert_or_assign(replica, info);
    auto &missing = const_cast<map<pg_shard_t, pg_missing_t>&>(
      recovery_state.get_peer_missing());
    missing[replica];
    const_cast<set<pg_shard_t>&>(
      recovery_state.get_acting_recovery_backfill()).insert(replica);
    return replica;
  }

  // The version of the object that this shard misses. 0'0 if it has the object.
  eversion_t needed_version(pg_shard_t shard, const hobject_t &oid) const {
    pg_missing_item item;
    const auto *missing = maybe_get_shard_missing(shard);
    return missing && missing->is_missing(oid, &item) ? item.need
                                                      : eversion_t();
  }

  // This OSD gets the objects of the PG by backfill, and has these already. It
  // is down in the map, so that no message is sent.
  void start_backfill(pg_shard_t target,
                      const map<hobject_t, eversion_t> &objects) {
    const_cast<set<pg_shard_t>&>(get_backfill_targets()).insert(target);
    auto &infos = const_cast<map<pg_shard_t, pg_info_t>&>(
      recovery_state.get_peer_info());
    infos[target].last_backfill = hobject_t();
    last_backfill_started = recovery_state.earliest_backfill();
    new_backfill = true;
    state_set(PG_STATE_ACTIVE);
    // asks the OSD for its objects
    backfill();
    ceph_assert(waiting_on_backfill.contains(target));
    // the answer
    auto &interval = peer_backfill_info.at(target);
    interval.end = hobject_t::get_max();
    interval.objects = objects;
    waiting_on_backfill.clear();
    finish_recovery_op(hobject_t::get_max());
  }

  // Goes on with backfill until it has to wait, or has started to copy so many
  // objects. With 0 it only looks at the ops that came since the last time.
  void backfill(uint64_t max = 100) {
    unqueue_recovery();
    auto *heartbeats = cct->get_heartbeat_map();
    auto *worker = heartbeats->add_worker("backfill", pthread_self());
    ThreadPool::TPHandle handle(cct, worker, ceph::make_timespan(60),
                                ceph::make_timespan(0));
    bool work_started = false;
    const bool was_done = is_backfilled(*get_backfill_targets().begin());
    recover_backfill(max, handle, &work_started);
    heartbeats->remove_worker(worker);
    if (!was_done && is_backfilled(*get_backfill_targets().begin())) {
      // the target acknowledges that it is done
      finish_recovery_op(hobject_t::get_max());
      unqueue_recovery();
    }
  }
  // The OSD does no recovery by itself, and must not keep the PG for it
  void unqueue_recovery() {
    if (recovery_queued) {
      recovery_queued = false;
      osd->clear_queued_recovery(this);
    }
  }
  // Something has woken up backfill, or recovery
  bool is_recovery_queued() const {
    return recovery_queued;
  }
  bool is_backfilled(pg_shard_t target) const {
    return recovery_state.get_peer_info(target).last_backfill.is_max();
  }

  // The PG has to recover this version of the object, which the store does not
  // have. Each object needs a version of its own.
  void miss_object(const hobject_t &oid, eversion_t version) {
    recovery_state.force_object_missing(pg_whoami, oid, version);
  }

  // The object is in the store now
  void recover_object(const hobject_t &oid, eversion_t version) {
    ObjectStore::Transaction t;
    recovery_state.recover_got(oid, version, false, t);
    ceph_assert(0 == osd->store->queue_transaction(ch, std::move(t)));
    requeue_object_waiters(waiting_for_unreadable_object,
                           OpWaitingList::UNREADABLE_OBJECT);
  }

  // The objects that ops wait for, as they have to be recovered first
  vector<hobject_t> waited_for() const {
    vector<hobject_t> oids;
    for (auto &[oid, ops] : waiting_for_unreadable_object) {
      oids.push_back(oid);
    }
    return oids;
  }

  struct Dup {
    eversion_t version;
    version_t user_version = 0;
    int r = 0;
    vector<pg_log_op_return_item_t> op_returns;
  };
  // How do_op() finds out that it has seen an op before
  optional<Dup> find_dup(const OpRequestRef &op) const {
    Dup dup;
    if (check_in_progress_op(op->get_req<MOSDOp>()->get_reqid(), &dup.version,
                             &dup.user_version, &dup.r, &dup.op_returns)) {
      return dup;
    }
    return nullopt;
  }
  // What do_op() does then
  void resend(const OpRequestRef &op) {
    auto dup = find_dup(op);
    ceph_assert(dup);
    if (already_complete(dup->version)) {
      osd->reply_op_error(op, dup->r, dup->version, dup->user_version,
                          dup->op_returns);
    } else {
      waiting_for_ondisk[dup->version].emplace_back(
        op, dup->user_version, dup->r, dup->op_returns);
    }
  }
};

class PGOpsTest : public ::testing::Test {
protected:
  static constexpr int64_t pool_id = 1;

  unique_ptr<ceph::async::io_context_pool> icp;
  unique_ptr<MonClient> monc;
  unique_ptr<OpTracker> tracker;
  TestOSD *osd = nullptr;
  ObjectStore *store = nullptr;
  ECExtentCache::LRU lru{0};
  shared_ptr<OSDMap> osdmap = make_shared<OSDMap>();
  boost::intrusive_ptr<TestPG> pg;
  ceph::ref_t<ClientConnection> con = ceph::make_ref<ClientConnection>();

  void SetUp() override {
    CephContext *cct = g_ceph_context;
    icp = make_unique<ceph::async::io_context_pool>(1);
    monc = make_unique<MonClient>(cct, *icp);
    monc->build_initial_monmap();
    tracker = make_unique<OpTracker>(cct, false, 1);
    Messenger *ms = Messenger::create(cct, "async", entity_name_t::OSD(0),
                                      "pg_ops", getpid());
    ms->set_default_policy(Messenger::Policy::stateless_server(0));
    // without a path it keeps everything in memory
    auto memstore = ObjectStore::create(cct, "memstore", "", "");
    ASSERT_EQ(0, memstore->mkfs());
    ASSERT_EQ(0, memstore->mount());
    store = memstore.get();
    // as OSD::mkfs(). Each PG keeps the snaps of its clones in this object.
    auto meta_ch = store->create_new_collection(coll_t::meta());
    ObjectStore::Transaction meta;
    meta.create_collection(coll_t::meta(), 0);
    meta.touch(coll_t::meta(), OSD::make_snapmapper_oid());
    ASSERT_EQ(0, store->queue_transaction(meta_ch, std::move(meta)));
    osd = new TestOSD(cct, std::move(memstore), 0,
                      ms, ms, ms, ms, ms, ms, ms, monc.get(), "", "", *icp);

    uuid_d fsid;
    ASSERT_EQ(0, osdmap->build_simple(cct, 1, fsid, 1));
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 1;
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(osdmap, pool_id, pool, "p");
    OSDMapTestHelpers::add_osd(osdmap, 0);
    OSDMapTestHelpers::mark_osd_up(osdmap, 0);
    osdmap->require_osd_release = ceph_release_t(CEPH_RELEASE);
    // comes with the release: a missing set can have deletes
    osdmap->set_flag(CEPH_OSDMAP_RECOVERY_DELETES);
    osd->get_service().pre_publish_map(osdmap);
    osd->get_service().publish_map(osdmap);

    spg_t pgid(pg_t(0, pool_id));
    pg = new TestPG(
      &osd->get_service(), osdmap,
      PGPool(osdmap, pool_id, *osdmap->get_pg_pool(pool_id), "p"), pgid, lru);
    pg->ch = store->create_new_collection(pg->get_coll());
    PeeringCtx rctx;
    create_pg_collection(rctx.transaction, pgid, 0);
    init_pg_ondisk(rctx.transaction, pgid, osdmap->get_pg_pool(pool_id));
    pg_history_t history;
    history.epoch_created = history.epoch_pool_created =
      history.same_interval_since = history.same_up_since =
      history.same_primary_since = osdmap->get_epoch();
    {
      scoped_lock l{*pg};
      pg->init(0, {0}, 0, {0}, 0, history, PastIntervals(), rctx.transaction);
      // the PG gets as far as choosing the acting set
      pg->handle_initialize(rctx);
      pg->handle_activate_map(rctx, osdmap->get_epoch());
      ASSERT_EQ(0, store->queue_transaction(pg->ch,
                                            std::move(rctx.transaction)));
    }
    // there must be no object contexts before the flush of peering is done
    wait_for_commits();
  }

  void TearDown() override {
    if (pg) {
      wait_for_commits();
      // the object contexts have references to the PG
      pg->shutdown();
    }
    if (store) {
      store->umount();
    }
    pg.reset();
    tracker.reset();
    // as in unittest_osdscrub, the OSD was never init()ed and is not freed
  }

  // The PG knows of all commits of the store when this returns. These take the
  // PG lock, so the caller must not have it.
  void wait_for_commits() {
    C_SaferCond done;
    ObjectStore::Transaction t;
    t.register_on_commit(&done);
    ASSERT_EQ(0, store->queue_transaction(pg->ch, std::move(t)));
    done.wait();
  }

  // Puts the ops that are not finished back into the queue of the OSD, see
  // run_requeued(). The caller has the PG lock.
  void change_interval() {
    ObjectStore::Transaction t;
    pg->on_change(t);
    ASSERT_EQ(0, store->queue_transaction(pg->ch, std::move(t)));
  }

  static hobject_t hoid(const string &name, snapid_t snap = CEPH_NOSNAP) {
    return hobject_t(object_t(name), "", snap, 0x1234, pool_id, "");
  }

  // An object that was there before the PG was loaded
  void put_object(const object_info_t &oi, const SnapSet &snapset = SnapSet(),
                  const map<string, string> &xattrs = {}) {
    const coll_t coll = pg->get_coll();
    const ghobject_t oid(oi.soid);
    ObjectStore::Transaction t;
    t.touch(coll, oid);
    if (oi.size) {
      bufferlist data;
      data.append(string(oi.size, 'x'));
      t.write(coll, oid, 0, oi.size, data);
    }
    bufferlist bl;
    encode(oi, bl, osdmap->get_features(CEPH_ENTITY_TYPE_OSD, nullptr));
    t.setattr(coll, oid, OI_ATTR, bl);
    if (oi.soid.is_head()) {
      bl.clear();
      encode(snapset, bl);
      t.setattr(coll, oid, SS_ATTR, bl);
    }
    for (auto &[name, value] : xattrs) {
      bl.clear();
      bl.append(value);
      t.setattr(coll, oid, "_" + name, bl);
    }
    ASSERT_EQ(0, store->queue_transaction(pg->ch, std::move(t)));
  }

  static OSDOp write(uint64_t offset, const string &data) {
    OSDOp op(CEPH_OSD_OP_WRITE);
    op.op.extent.offset = offset;
    op.op.extent.length = data.size();
    op.indata.append(data);
    return op;
  }

  static OSDOp read(uint64_t offset, uint64_t length) {
    OSDOp op(CEPH_OSD_OP_READ);
    op.op.extent.offset = offset;
    op.op.extent.length = length;
    return op;
  }

  static OSDOp call(const string &cls, const string &method) {
    OSDOp op(CEPH_OSD_OP_CALL);
    op.op.cls.class_len = cls.size();
    op.op.cls.method_len = method.size();
    op.indata.append(cls + method);
    return op;
  }

  static OSDOp cmpext(uint64_t offset, const string &data) {
    OSDOp op(CEPH_OSD_OP_CMPEXT);
    op.op.extent.offset = offset;
    op.op.extent.length = data.size();
    op.indata.append(data);
    return op;
  }

  // The size in the output of a STAT
  static uint64_t stat_size(const OSDOp &op) {
    uint64_t size = 0;
    utime_t mtime;
    auto p = op.outdata.cbegin();
    decode(size, p);
    decode(mtime, p);
    return size;
  }

  // Call let_objecter_wait() before one of these runs
  static OSDOp copy_from(const string &source, uint32_t truncate_seq = 0,
                         uint64_t truncate_size = 0) {
    OSDOp op(CEPH_OSD_OP_COPY_FROM2);
    op.op.copy_from.snapid = CEPH_NOSNAP;
    op.op.copy_from.flags = CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ;
    encode(object_t(source), op.indata);
    encode(object_locator_t(pool_id), op.indata);
    encode(truncate_seq, op.indata);
    encode(truncate_size, op.indata);
    return op;
  }

  // What the OSD of the target sends for a copy_from
  static OSDOp copy_get() {
    OSDOp op(CEPH_OSD_OP_COPY_GET);
    const uint64_t max = 1024;
    op.op.copy_get.max = max;
    encode(object_copy_cursor_t(), op.indata);
    encode(max, op.indata);
    return op;
  }

  // The Objecter has no map, and there is no mon that it could ask for one. Let
  // it think that it has done so.
  void let_objecter_wait() {
    monc->sub_want("osdmap", 0, CEPH_SUBSCRIBE_ONETIME);
  }

  // The tids of different ops must rise, one with the same tid is a resend
  OpRequestRef request(ceph_tid_t tid, const string &name,
                       const vector<OSDOp> &ops, int flags = 0,
                       const SnapContext &snapc = SnapContext()) {
    for (auto &op : ops) {
      flags |= ceph_osd_op_mode_modify(op.op.op) ? CEPH_OSD_FLAG_WRITE :
        CEPH_OSD_FLAG_READ;
    }
    spg_t pgid = pg->pg_id;
    auto *m = new MOSDOp(0, tid, hoid(name), pgid, osdmap->get_epoch(), flags,
                         0);
    m->set_src(entity_name_t::CLIENT(4795));
    m->set_connection(con);
    m->ops = ops;
    m->set_snap_seq(snapc.seq);
    m->set_snaps(snapc.snaps);
    auto op = tracker->create_request<OpRequest, Message*>(m);
    ceph_assert(op->maybe_init_op_info(*osdmap) == 0);
    return op;
  }
};

TEST_F(PGOpsTest, WriteAndRead)
{
  {
    scoped_lock l{*pg};
    pg->run(request(1, "foo", {write(0, "some data")}));
  }
  wait_for_commits();
  ASSERT_EQ(1u, con->replies.size());
  EXPECT_EQ(0, con->replies[0]->get_result());

  scoped_lock l{*pg};
  pg->run(request(2, "foo", {read(5, 4)}));
  ASSERT_EQ(2u, con->replies.size());
  EXPECT_EQ(0, con->replies[1]->get_result());
  auto &ops = con->replies[1]->get_ops();
  ASSERT_EQ(1u, ops.size());
  EXPECT_EQ("data", ops[0].outdata.to_str());
}

// A failed write is sent again while its error waits for earlier writes, and
// newer writes are on their way. It must not run again.
TEST_F(PGOpsTest, ResentBeforeErrorIsLogged)
{
  auto remove = [&] {
    return request(1, "foo", {OSDOp(CEPH_OSD_OP_DELETE)});
  };
  {
    scoped_lock l{*pg};
    auto &backend = *pg->backend;
    backend.hold_log_entries = true;
    backend.hold_writes = true;
    pg->run(remove());
    pg->run(request(2, "foo", {write(0, "data")}));
    ASSERT_EQ(1u, backend.held_log_entries.size());
    ASSERT_EQ(1u, backend.held_writes.size());

    auto dup = pg->find_dup(remove());
    ASSERT_TRUE(dup) << "the remove would run again";
    EXPECT_EQ(-ENOENT, dup->r);
    EXPECT_FALSE(pg->already_complete(dup->version));
    pg->resend(remove());
    EXPECT_TRUE(con->replies.empty());

    // the PG log takes over
    backend.merge_next();
    ASSERT_TRUE(pg->find_dup(remove()));
    EXPECT_EQ(dup->version, pg->find_dup(remove())->version);
    backend.submit_next();
    EXPECT_TRUE(pg->projected_log.log.empty());
  }
  wait_for_commits();
  ASSERT_EQ((vector<ceph_tid_t>{1, 1, 2}), con->tids());
  EXPECT_EQ(-ENOENT, con->replies[0]->get_result());
  EXPECT_EQ(-ENOENT, con->replies[1]->get_result());
  EXPECT_EQ(0, con->replies[2]->get_result());
  EXPECT_TRUE(pg->waiting_for_ondisk.empty());
}

// A failed op runs again if the interval changes before its error is in the PG
// log. By then an earlier write has come, and it fails in another place. Its
// reply must have the results of that run only.
TEST_F(PGOpsTest, ResultsAfterIntervalChange)
{
  OSDOp create(CEPH_OSD_OP_CREATE);
  create.op.flags = CEPH_OSD_OP_FLAG_EXCL;
  {
    scoped_lock l{*pg};
    auto &backend = *pg->backend;
    backend.hold_log_entries = true;
    pg->run(request(2, "foo", {create, cmpext(0, "data")},
                    CEPH_OSD_FLAG_RETURNVEC));
    ASSERT_EQ(1u, backend.held_log_entries.size());
    EXPECT_TRUE(con->replies.empty());

    change_interval();
    backend.hold_log_entries = false;
    pg->run(request(1, "foo", {write(0, "data")}));
  }
  // the write has a lock on the object until it is committed
  wait_for_commits();
  {
    scoped_lock l{*pg};
    pg->run_requeued(*osd);
  }
  wait_for_commits();
  ASSERT_EQ((vector<ceph_tid_t>{1, 2}), con->tids());
  EXPECT_EQ(0, con->replies[0]->get_result());
  EXPECT_EQ(-EEXIST, con->replies[1]->get_result());
  auto &ops = con->replies[1]->get_ops();
  ASSERT_EQ(2u, ops.size());
  EXPECT_EQ(-EEXIST, ops[0].rval);
  EXPECT_EQ(0, ops[1].rval) << "this op did not run";
}

// The length of a read is cut to the size of the object, and that of a compare
// as well. If the op runs again in a new interval the object may be longer.
TEST_F(PGOpsTest, ReadRunsAgainOnLongerObject)
{
  pg->make_pool_erasure();
  {
    scoped_lock l{*pg};
    pg->run(request(1, "foo", {write(0, "abcd")}));
  }
  wait_for_commits();
  {
    scoped_lock l{*pg};
    pg->run(request(3, "foo", {read(2, 10), cmpext(0, "abcdefgh")}));
    ASSERT_EQ(1u, pg->backend->held_reads.size());
    change_interval();
    ASSERT_TRUE(pg->backend->held_reads.empty());
    pg->run(request(2, "foo", {write(4, "efgh")}));
  }
  wait_for_commits();
  {
    scoped_lock l{*pg};
    pg->run_requeued(*osd);
    ASSERT_EQ(1u, pg->backend->held_reads.size());
    pg->backend->finish_read();
  }
  ASSERT_EQ((vector<ceph_tid_t>{1, 2, 3}), con->tids());
  EXPECT_EQ(0, con->replies[2]->get_result());
  auto &ops = con->replies[2]->get_ops();
  ASSERT_EQ(2u, ops.size());
  EXPECT_EQ("cdefgh", ops[0].outdata.to_str());
  EXPECT_EQ(0, ops[1].rval) << "the end was not compared";
}

// A write that is not committed can still be lost, so an ordered read that
// comes after it must not be answered before it
TEST_F(PGOpsTest, OrderedStatWaitsForCommit)
{
  scoped_lock l{*pg};
  auto &backend = *pg->backend;
  backend.hold_commits = true;
  pg->run(request(1, "foo", {write(0, string(100, 'x'))}));
  pg->run(request(2, "foo", {OSDOp(CEPH_OSD_OP_STAT)},
                  CEPH_OSD_FLAG_RWORDERED));
  pg->run_requeued(*osd);
  ASSERT_EQ(1u, backend.held_commits.size());
  ASSERT_EQ(vector<ceph_tid_t>{}, con->tids())
    << "the STAT did not wait for the commit";

  backend.commit(backend.held_commits.begin()->first);
  pg->run_requeued(*osd);
  ASSERT_EQ((vector<ceph_tid_t>{1, 2}), con->tids());
  EXPECT_EQ(0, con->replies[0]->get_result());
  EXPECT_EQ(0, con->replies[1]->get_result());
  EXPECT_EQ(100u, stat_size(con->replies[1]->get_ops()[0]));

  // now there is nothing to wait for
  pg->run(request(3, "foo", {OSDOp(CEPH_OSD_OP_STAT)},
                  CEPH_OSD_FLAG_RWORDERED));
  ASSERT_EQ((vector<ceph_tid_t>{1, 2, 3}), con->tids());
  EXPECT_EQ(100u, stat_size(con->replies[2]->get_ops()[0]));
}

// It is the same without the flag
TEST_F(PGOpsTest, StatWaitsForCommit)
{
  scoped_lock l{*pg};
  auto &backend = *pg->backend;
  backend.hold_commits = true;
  pg->run(request(1, "foo", {write(0, string(100, 'x'))}));
  pg->run(request(2, "foo", {OSDOp(CEPH_OSD_OP_STAT)}));
  pg->run_requeued(*osd);
  ASSERT_EQ(1u, backend.held_commits.size());
  ASSERT_EQ(vector<ceph_tid_t>{}, con->tids());

  backend.commit(backend.held_commits.begin()->first);
  pg->run_requeued(*osd);
  ASSERT_EQ((vector<ceph_tid_t>{1, 2}), con->tids());
  EXPECT_EQ(0, con->replies[1]->get_result());
  EXPECT_EQ(100u, stat_size(con->replies[1]->get_ops()[0]));
}

// RBD sends a STAT with each write to a clone. Such writes run side by side:
// their replies wait for their own commits anyway.
TEST_F(PGOpsTest, StatAndWriteDoNotWait)
{
  scoped_lock l{*pg};
  auto &backend = *pg->backend;
  backend.hold_commits = true;
  const OSDOp stat(CEPH_OSD_OP_STAT);
  pg->run(request(1, "foo", {write(0, string(100, 'x'))}));
  pg->run(request(2, "foo", {stat, write(100, string(100, 'x'))},
                  CEPH_OSD_FLAG_RETURNVEC));
  pg->run(request(3, "foo", {stat, write(200, string(100, 'x'))},
                  CEPH_OSD_FLAG_RETURNVEC | CEPH_OSD_FLAG_RWORDERED));
  ASSERT_EQ(3u, backend.held_commits.size()) << "a write waited";
  EXPECT_EQ(vector<ceph_tid_t>{}, con->tids());

  while (!backend.held_commits.empty()) {
    backend.commit(backend.held_commits.begin()->first);
  }
  ASSERT_EQ((vector<ceph_tid_t>{1, 2, 3}), con->tids());
  for (auto &reply : con->replies) {
    EXPECT_EQ(0, reply->get_result());
  }
  EXPECT_EQ(100u, stat_size(con->replies[1]->get_ops()[0]));
  EXPECT_EQ(200u, stat_size(con->replies[2]->get_ops()[0]));
}

// A write to an EC pool may read first, and has no version until then. A scrub
// must wait for it: some shards could be scrubbed before the write changes
// them, and others after that.
TEST_F(PGOpsTest, ScrubWaitsForReadsOfWrite)
{
  pg->make_pool_erasure();
  object_info_t oi(hoid("foo"));
  oi.size = 1000;
  oi.version = eversion_t(1, 1);
  put_object(oi);

  scoped_lock l{*pg};
  auto &backend = *pg->backend;
  TestScrubber scrubber(pg.get());
  const hobject_t begin, end = hobject_t::get_max();
  EXPECT_TRUE(scrubber.can_scrub(begin, end));

  // a read alone changes nothing
  pg->run(request(1, "foo", {read(0, 4)}));
  ASSERT_EQ(1u, backend.held_reads.size());
  EXPECT_TRUE(scrubber.can_scrub(begin, end));
  backend.finish_read();
  ASSERT_EQ(1u, con->replies.size());

  backend.hold_writes = true;
  pg->run(request(2, "foo", {cmpext(0, "xxxx"), write(0, "data")}));
  ASSERT_EQ(1u, backend.held_reads.size());
  ASSERT_TRUE(backend.held_writes.empty());
  EXPECT_FALSE(scrubber.can_scrub(begin, end)) << "the write reads";
  // other objects do not matter
  EXPECT_TRUE(scrubber.can_scrub(begin, hoid("foo")));

  backend.finish_read();
  ASSERT_EQ(1u, backend.held_writes.size());
  EXPECT_FALSE(scrubber.can_scrub(begin, end)) << "the write is not applied";
  backend.submit_next();
  EXPECT_TRUE(scrubber.can_scrub(begin, end));
}

// The user versions of an object rise, also if a write of it runs after a
// delete that is not logged yet
TEST_F(PGOpsTest, UserVersionsInFlight)
{
  // the PG has larger user versions than versions, as after a COPY_FROM
  object_info_t oi(hoid("copied"));
  oi.size = 10;
  oi.version = eversion_t(1, 1);
  oi.user_version = 999;
  put_object(oi);
  {
    scoped_lock l{*pg};
    pg->run(request(1, "copied", {write(0, "data")}));

    auto &backend = *pg->backend;
    backend.hold_writes = true;
    pg->run(request(2, "foo", {write(0, "data")}));
    pg->run(request(3, "foo", {OSDOp(CEPH_OSD_OP_DELETE)}));
    pg->run(request(4, "foo", {write(0, "data")}));
    ASSERT_EQ(3u, backend.held_writes.size());
    while (!backend.held_writes.empty()) {
      backend.submit_next();
    }
  }
  wait_for_commits();
  ASSERT_EQ((vector<ceph_tid_t>{1, 2, 3, 4}), con->tids());
  vector<version_t> user_versions;
  for (auto &reply : con->replies) {
    EXPECT_EQ(0, reply->get_result());
    user_versions.push_back(reply->get_user_version());
  }
  EXPECT_EQ((vector<version_t>{1000, 1001, 1002, 1003}), user_versions);
}

// With the last clone of a deleted object its whiteout goes, too. An object
// that is made again must not start with the snapset of the old one.
TEST_F(PGOpsTest, SnapsetAfterTrim)
{
  const snapid_t snap = 4;
  const hobject_t head = hoid("foo"), clone = hoid("foo", snap);
  object_info_t clone_oi(clone), head_oi(head);
  clone_oi.size = 10;
  clone_oi.version = eversion_t(1, 1);
  put_object(clone_oi);
  SnapSet snapset;
  snapset.seq = 8;
  snapset.clones = {snap};
  snapset.clone_snaps[snap] = {snap};
  snapset.clone_size[snap] = clone_oi.size;
  snapset.clone_overlap[snap];
  head_oi.version = eversion_t(1, 2);
  head_oi.set_flag(object_info_t::FLAG_WHITEOUT);
  put_object(head_oi, snapset);

  scoped_lock l{*pg};
  auto head_obc = pg->get_object_context(head, false);
  ASSERT_TRUE(head_obc);
  ASSERT_TRUE(head_obc->obs.exists);
  ASSERT_TRUE(head_obc->ssc->exists);
  ASSERT_EQ(snapset.seq, head_obc->ssc->snapset.seq);

  PrimaryLogPG::OpContextUPtr ctx;
  ASSERT_EQ(0, pg->trim_object(true, clone, snap, &ctx));
  // what the trimmer would log and submit now is not of interest
  pg->close_op_ctx(ctx.release());
  EXPECT_FALSE(head_obc->obs.exists);
  EXPECT_FALSE(head_obc->ssc->exists);
  EXPECT_EQ(snapid_t(0), head_obc->ssc->snapset.seq);
}

// A vector with a read runs again when the read is done. The ops before the
// read must not add their output to that of the first run.
TEST_F(PGOpsTest, OutputBeforeRead)
{
  object_info_t oi(hoid("foo"));
  oi.size = 4096;
  oi.version = eversion_t(1, 1);
  put_object(oi, SnapSet(), {{"name", "value"}});
  OSDOp getxattr(CEPH_OSD_OP_GETXATTR);
  getxattr.op.xattr.name_len = 4;
  getxattr.indata.append("name");

  scoped_lock l{*pg};
  pg->make_pool_erasure();
  pg->run(request(1, "foo", {OSDOp(CEPH_OSD_OP_STAT), getxattr,
                             OSDOp(CEPH_OSD_OP_GETXATTRS), read(0, 4096)}));
  ASSERT_EQ(1u, pg->backend->held_reads.size());
  EXPECT_TRUE(con->replies.empty());
  pg->backend->finish_read();
  EXPECT_TRUE(pg->backend->held_reads.empty());

  ASSERT_EQ(1u, con->replies.size());
  EXPECT_EQ(0, con->replies[0]->get_result());
  auto &ops = con->replies[0]->get_ops();
  ASSERT_EQ(4u, ops.size());
  // size and mtime
  EXPECT_EQ(16u, ops[0].outdata.length());
  EXPECT_EQ("value", ops[1].outdata.to_str());
  map<string, bufferlist> xattrs;
  xattrs["name"].append("value");
  bufferlist encoded;
  encode(xattrs, encoded);
  EXPECT_EQ(encoded.to_str(), ops[2].outdata.to_str());
  EXPECT_EQ(string(4096, 'x'), ops[3].outdata.to_str());
}

// Requests to an EC pool with a class method that runs an op of its own:
// version.read gets an xattr
class PGOpsCallTest : public PGOpsTest {
protected:
  void SetUp() override {
    ASSERT_NO_FATAL_FAILURE(PGOpsTest::SetUp());
    // This directory comes from CEPH_LIB, which ctest sets
    ClassHandler::ClassData *cls;
    ASSERT_EQ(0, ClassHandler::get_instance().open_class("version", &cls))
      << "in " << g_ceph_context->_conf->osd_class_dir;

    object_info_t oi(hoid("foo"));
    oi.size = 4096;
    oi.version = eversion_t(1, 1);
    bufferlist version;
    encode(obj_version(7, "tag"), version);
    put_object(oi, SnapSet(), {{"ceph.objclass.version", version.to_str()}});
    scoped_lock l{*pg};
    pg->make_pool_erasure();
  }

  static OSDOp version_read() {
    return call("version", "read");
  }

  // Runs the ops in one request, and returns the output of each. The caller has
  // the PG lock.
  vector<string> outputs(const vector<OSDOp> &ops) {
    const size_t tid = con->replies.size() + 1;
    pg->run(request(tid, "foo", ops));
    while (!pg->backend->held_reads.empty()) {
      pg->backend->finish_read();
    }
    vector<string> out;
    EXPECT_EQ(tid, con->replies.size());
    if (tid == con->replies.size()) {
      EXPECT_EQ(0, con->replies.back()->get_result());
      for (auto &op : con->replies.back()->get_ops()) {
        out.push_back(op.outdata.to_str());
      }
    }
    return out;
  }
};

TEST_F(PGOpsCallTest, ReadAfterCall)
{
  scoped_lock l{*pg};
  const auto version = outputs({version_read()});
  ASSERT_EQ(1u, version.size());
  EXPECT_NE(string::npos, version[0].find("tag"));
  EXPECT_EQ((vector<string>{version[0], string(100, 'x')}),
            outputs({version_read(), read(0, 100)}));
}

// The last read must not be taken for one of those before the call
TEST_F(PGOpsCallTest, ReadsAroundCall)
{
  scoped_lock l{*pg};
  const auto alone = outputs({OSDOp(CEPH_OSD_OP_STAT), version_read()});
  ASSERT_EQ(2u, alone.size());
  EXPECT_EQ((vector<string>{string(100, 'x'), alone[0], string(50, 'x'),
                            alone[1], string(30, 'x')}),
            outputs({read(0, 100), OSDOp(CEPH_OSD_OP_STAT), read(200, 50),
                     version_read(), read(1000, 30)}));
}

// The name of a clone that was trimmed can come again while the PG still has the
// context of the old one. A reference that is lost then keeps the PG and the
// snapset of the object in memory.
TEST_F(PGOpsTest, CloneNameUsedAgain)
{
  const snapid_t older = 3, newer = 5;
  const hobject_t head = hoid("foo"), clone = hoid("foo", newer);
  object_info_t head_oi(head);
  head_oi.size = 10;
  head_oi.version = eversion_t(1, 1);
  SnapSet snapset;
  snapset.seq = older;
  put_object(head_oi, snapset);
  const int refs = pg->get_num_ref();

  ceph_tid_t tid = 0;
  auto run = [&](const OSDOp &op, const SnapContext &snapc) {
    {
      scoped_lock l{*pg};
      pg->run(request(++tid, "foo", {op}, 0, snapc));
    }
    wait_for_commits();
    ASSERT_EQ(tid, con->replies.size());
    ASSERT_EQ(0, con->replies.back()->get_result());
  };
  auto clone_exists = [&] {
    return store->exists(pg->ch, ghobject_t(clone));
  };

  ASSERT_NO_FATAL_FAILURE(run(write(0, "one"), {newer, {newer, older}}));
  ASSERT_TRUE(clone_exists());
  {
    scoped_lock l{*pg};
    PrimaryLogPG::OpContextUPtr ctx;
    ASSERT_EQ(0, pg->trim_object(true, clone, newer, &ctx));
    pg->simple_opc_submit(std::move(ctx));
  }
  wait_for_commits();
  ASSERT_FALSE(clone_exists());

  // the seq of the snap context stays when the newest snap is removed
  const SnapContext after_removal(newer, {older});
  ASSERT_NO_FATAL_FAILURE(run(OSDOp(CEPH_OSD_OP_DELETE), after_removal));
  // by a client that does not know of the snaps yet
  ASSERT_NO_FATAL_FAILURE(run(write(0, "two"), SnapContext()));
  ASSERT_NO_FATAL_FAILURE(run(write(0, "three"), after_removal));
  ASSERT_TRUE(clone_exists());

  scoped_lock l{*pg};
  pg->object_contexts.clear();
  EXPECT_TRUE(pg->snapset_contexts.empty());
  EXPECT_EQ(refs, pg->get_num_ref());
}

// What CephFS clients send for a file that was never truncated
constexpr uint32_t untruncated_seq = 1;
constexpr uint64_t untruncated_size = -1;

// OSDs once stored this pair for a copied object. A write to it must not be
// taken for one from before a truncate, and be cut off.
TEST_F(PGOpsTest, WriteToUntruncatedCopy)
{
  object_info_t oi(hoid("foo"));
  oi.size = 4096;
  oi.version = eversion_t(1, 1);
  oi.truncate_seq = untruncated_seq;
  oi.truncate_size = untruncated_size;
  put_object(oi);
  auto op = write(4096, string(4096, 'y'));
  op.op.extent.truncate_seq = untruncated_seq;
  op.op.extent.truncate_size = untruncated_size;
  {
    scoped_lock l{*pg};
    pg->run(request(1, "foo", {op}));
    auto obc = pg->get_object_context(hoid("foo"), false);
    ASSERT_TRUE(obc);
    EXPECT_EQ(8192u, obc->obs.oi.size);
  }
  wait_for_commits();
  ASSERT_EQ(1u, con->replies.size());
  EXPECT_EQ(0, con->replies[0]->get_result());
}

// COPY_FROM2 must not store the pair
TEST_F(PGOpsTest, CopyOfUntruncated)
{
  let_objecter_wait();
  {
    scoped_lock l{*pg};
    pg->run(request(1, "foo", {copy_from("source", untruncated_seq,
                                         untruncated_size)}));
    pg->finish_copy(hoid("foo"), "data");
    auto obc = pg->get_object_context(hoid("foo"), false);
    ASSERT_TRUE(obc);
    EXPECT_TRUE(obc->obs.exists);
    EXPECT_EQ(4u, obc->obs.oi.size);
    EXPECT_EQ(0u, obc->obs.oi.truncate_seq);
    EXPECT_EQ(0u, obc->obs.oi.truncate_size);
  }
  wait_for_commits();
  ASSERT_EQ(1u, con->replies.size());
  EXPECT_EQ(0, con->replies[0]->get_result());
}

// A client that lost the connection sends a copy again. If it failed the first
// time it must not run now: a newer write has changed the object since, and the
// source may be there by now.
TEST_F(PGOpsTest, FailedCopyIsNotRunAgain)
{
  let_objecter_wait();
  {
    scoped_lock l{*pg};
    pg->run(request(1, "foo", {copy_from("source")}));
  }
  pg->fail_copy(hoid("foo"), -ENOENT);
  {
    scoped_lock l{*pg};
    pg->run(request(2, "foo", {write(0, "newer")}));
  }
  wait_for_commits();
  ASSERT_EQ((vector<ceph_tid_t>{1, 2}), con->tids());
  EXPECT_EQ(-ENOENT, con->replies[0]->get_result());
  EXPECT_EQ(0, con->replies[1]->get_result());

  scoped_lock l{*pg};
  auto again = request(1, "foo", {copy_from("source")});
  auto dup = pg->find_dup(again);
  ASSERT_TRUE(dup) << "the copy would run again";
  EXPECT_EQ(-ENOENT, dup->r);
  pg->resend(again);
  pg->run(request(3, "foo", {read(0, 0)}));
  ASSERT_EQ((vector<ceph_tid_t>{1, 2, 1, 3}), con->tids());
  EXPECT_EQ(-ENOENT, con->replies[2]->get_result());
  EXPECT_EQ("newer", con->replies[3]->get_ops()[0].outdata.to_str());
}

// Both replies to a copy that failed are the same: they have the output of the
// other ops only if the client asked for it
TEST_F(PGOpsTest, RepliesToFailedCopy)
{
  let_objecter_wait();
  object_info_t oi(hoid("foo"));
  oi.size = 10;
  oi.version = eversion_t(1, 1);
  put_object(oi);
  ceph_tid_t tid = 0;
  for (bool returnvec : {false, true}) {
    auto copy = [&] {
      return request(tid, "foo",
                     {OSDOp(CEPH_OSD_OP_STAT), copy_from("source")},
                     returnvec ? CEPH_OSD_FLAG_RETURNVEC : 0);
    };
    con->replies.clear();
    ++tid;
    {
      scoped_lock l{*pg};
      pg->run(copy());
    }
    pg->fail_copy(hoid("foo"), -ENOENT);
    wait_for_commits();
    {
      scoped_lock l{*pg};
      ASSERT_TRUE(pg->find_dup(copy()));
      pg->resend(copy());
    }
    ASSERT_EQ(2u, con->replies.size());
    for (auto &reply : con->replies) {
      EXPECT_EQ(-ENOENT, reply->get_result());
      auto &ops = reply->get_ops();
      ASSERT_EQ(2u, ops.size());
      EXPECT_EQ(0, ops[0].rval);
      // size and mtime
      EXPECT_EQ(returnvec ? 16u : 0u, ops[0].outdata.length());
      EXPECT_EQ(-ENOENT, ops[1].rval);
    }
  }
}

// cephfs-data-scan lists the first objects of the files that have no scrub tag
// yet. The primary cannot tell this for an object that it still has to recover,
// and has to wait for that. It must not wait for other objects, that the filter
// leaves out by their names.
TEST_F(PGOpsTest, FilteredListWaitsForRecovery)
{
  ClassHandler::ClassData *cls;
  if (ClassHandler::get_instance().open_class("cephfs", &cls) != 0) {
    GTEST_SKIP() << "no class cephfs in "
                 << g_ceph_context->_conf->osd_class_dir;
  }
  const string tag = "scrub1";
  auto put = [&] (const string &name, bool tagged) {
    object_info_t oi(hoid(name));
    oi.version = eversion_t(1, 1);
    map<string, string> xattrs;
    if (tagged) {
      bufferlist value;
      encode(tag, value);
      xattrs["scrub_tag"] = value.to_str();
    }
    put_object(oi, SnapSet(), xattrs);
  };
  put("1.00000000", false);
  put("2.00000000", true);
  put("5.00000000", false);
  put("6.00000000", false);
  // the PG needs a version for each object that it misses
  {
    scoped_lock l{*pg};
    for (ceph_tid_t tid : {1, 2, 3}) {
      pg->run(request(tid, "other", {write(0, "data")}));
    }
  }
  wait_for_commits();
  ASSERT_EQ(3u, con->replies.size());

  scoped_lock l{*pg};
  const map<string, pair<eversion_t, bool>> missing = {
    // made while this OSD was down
    {"3.00000000", {con->replies[0]->get_replay_version(), false}},
    {"4.00000001", {con->replies[1]->get_replay_version(), false}},
    // tagged while this OSD was down
    {"5.00000000", {con->replies[2]->get_replay_version(), true}}};
  for (auto &[name, newest] : missing) {
    pg->miss_object(hoid(name), newest.first);
  }

  bufferlist filter;
  encode(string("cephfs.inode_tag"), filter);
  InodeTagFilterArgs args;
  args.scrub_tag = tag;
  args.encode(filter);

  // as a client does
  vector<string> listed, waited_for;
  collection_list_handle_t from;
  for (ceph_tid_t tid = 4; ; ++tid) {
    ASSERT_GT(20u, tid) << "the list does not end";
    ObjectOperation list;
    list.pg_nls(100, filter, from, osdmap->get_epoch());
    con->replies.clear();
    pg->run(request(tid, "", {list.ops[0]}));
    if (con->replies.empty()) {
      ASSERT_EQ(1u, pg->waited_for().size());
      const hobject_t oid = pg->waited_for().front();
      auto &[version, tagged] = missing.at(oid.oid.name);
      waited_for.push_back(oid.oid.name);
      put(oid.oid.name, tagged);
      pg->recover_object(oid, version);
      pg->run_requeued(*osd);
    }
    ASSERT_EQ((vector<ceph_tid_t>{tid}), con->tids());
    ASSERT_LE(0, con->replies[0]->get_result());
    pg_nls_response_t response;
    auto p = con->replies[0]->get_ops()[0].outdata.cbegin();
    decode(response, p);
    for (auto &entry : response.entries) {
      listed.push_back(entry.oid);
    }
    if (con->replies[0]->get_result() == 1) {
      break;
    }
    ASSERT_LT(from, response.handle);
    from = response.handle;
  }
  EXPECT_EQ((vector<string>{"1.00000000", "3.00000000", "6.00000000"}), listed);
  EXPECT_EQ((vector<string>{"3.00000000", "5.00000000"}), waited_for);
}

// A class method shares the lock of the object with a write that is not
// committed, and finds that the copy of the primary is bad. To get the object
// back from another OSD the primary needs the lock, so it must not start with
// that before the write is committed. Writes that come later must wait, too.
TEST_F(PGOpsTest, RepairWaitsForCommit)
{
  ClassHandler::ClassData *cls;
  ASSERT_EQ(0, ClassHandler::get_instance().open_class("hello", &cls))
    << "in " << g_ceph_context->_conf->osd_class_dir;
  const hobject_t foo = hoid("foo");
  // behind the back of the PG
  auto store_data = [&] (const string &data) {
    bufferlist bl;
    bl.append(data);
    ObjectStore::Transaction t;
    t.write(pg->get_coll(), ghobject_t(foo), 0, bl.length(), bl);
    ASSERT_EQ(0, store->queue_transaction(pg->ch, std::move(t)));
  };
  {
    scoped_lock l{*pg};
    auto &backend = *pg->backend;
    // a repair does not start before the PG is clean
    pg->state_set(PG_STATE_CLEAN);
    backend.hold_commits = true;
    pg->run(request(1, "foo", {write(0, "data")}));
    ASSERT_EQ(1u, backend.held_commits.size());
    const eversion_t version = backend.held_commits.begin()->first;

    store_data("bad!");
    // reads the object and writes it in upper case
    pg->run(request(2, "foo", {call("hello", "turn_it_to_11")}));
    EXPECT_FALSE(pg->is_missing_object(foo)) << "the write is not committed";
    pg->run(request(3, "foo", {write(4, "more")}));
    EXPECT_EQ(1u, backend.held_commits.size()) << "a later write did not wait";

    backend.hold_commits = false;
    backend.commit(version);
    pg->run_requeued(*osd);
    ASSERT_TRUE(pg->is_missing_object(foo));
    EXPECT_EQ((vector<hobject_t>{foo}), pg->waited_for());

    store_data("data");
    pg->recover_object(foo, version);
    pg->run_requeued(*osd);
  }
  wait_for_commits();
  scoped_lock l{*pg};
  pg->run(request(4, "foo", {read(0, 0)}));
  ASSERT_EQ((vector<ceph_tid_t>{1, 2, 3, 4}), con->tids());
  for (auto &reply : con->replies) {
    EXPECT_EQ(0, reply->get_result());
  }
  EXPECT_EQ("DATAmore", con->replies[3]->get_ops()[0].outdata.to_str());
}

// A write that returns too much with RETURNVEC fails. The object context must
// not have the update, as the store never gets it.
TEST_F(PGOpsTest, ReturnvecOverflow)
{
  constexpr uint64_t length = 100;
  ASSERT_LT(g_ceph_context->_conf->osd_max_write_op_reply_len, length);
  object_info_t oi(hoid("foo"));
  oi.size = 1000;
  oi.version = eversion_t(1, 7);
  oi.user_version = 9;
  put_object(oi);
  auto op = request(1, "foo", {write(4000, string(1000, 'y')), read(0, length)},
                    CEPH_OSD_FLAG_RETURNVEC);
  // with this snap context, a write that succeeds makes a clone, too
  auto *m = static_cast<MOSDOp*>(op->get_nonconst_req());
  m->set_snap_seq(4);
  m->set_snaps({4});
  {
    scoped_lock l{*pg};
    pg->run(op);
    auto obc = pg->get_object_context(hoid("foo"), false);
    ASSERT_TRUE(obc);
    EXPECT_EQ(oi.size, obc->obs.oi.size);
    EXPECT_EQ(oi.version, obc->obs.oi.version);
    EXPECT_EQ(oi.user_version, obc->obs.oi.user_version);
    EXPECT_EQ(snapid_t(0), obc->ssc->snapset.seq);
    EXPECT_TRUE(obc->ssc->snapset.clones.empty());

    // the same op again gets the same error
    auto dup = pg->find_dup(op);
    ASSERT_TRUE(dup);
    EXPECT_EQ(-EOVERFLOW, dup->r);
  }
  wait_for_commits();
  ASSERT_EQ(1u, con->replies.size());
  EXPECT_EQ(-EOVERFLOW, con->replies[0]->get_result());
}

// A repair ends that found a bad copy on the primary. It must not mark the
// object as missing while a write has the lock of the object. The write may
// still have to read, and would then change an object that is missing. An OSD
// without a copy has to wait, too: recovery would read the one of the primary.
TEST_F(PGOpsTest, RepairLeavesOutObjectInUse)
{
  const hobject_t foo = hoid("foo");
  const pg_shard_t primary = pg->get_primary();
  pg->make_pool_erasure();
  {
    scoped_lock l{*pg};
    pg->run(request(1, "foo", {write(0, "data")}));
  }
  wait_for_commits();

  scoped_lock l{*pg};
  auto &backend = *pg->backend;
  const pg_shard_t replica = pg->add_replica();
  const pg_shard_t empty = pg->add_replica();
  pg->run(request(2, "foo", {cmpext(0, "data"), write(0, "more")}));
  ASSERT_EQ(1u, backend.held_reads.size());
  EXPECT_EQ(0, pg->scrubber->repair(foo, replica, primary, empty));
  EXPECT_FALSE(pg->is_missing_object(foo)) << "the write reads";
  EXPECT_EQ(eversion_t(), pg->needed_version(empty, foo));

  backend.hold_commits = true;
  backend.finish_read();
  ASSERT_EQ(1u, backend.held_commits.size());
  const eversion_t version = backend.held_commits.begin()->first;
  EXPECT_EQ(0, pg->scrubber->repair(foo, replica, primary, empty));
  EXPECT_FALSE(pg->is_missing_object(foo)) << "the write is not committed";
  EXPECT_EQ(eversion_t(), pg->needed_version(empty, foo));

  backend.commit(version);
  ASSERT_EQ((vector<ceph_tid_t>{1, 2}), con->tids());
  EXPECT_EQ(0, con->replies[1]->get_result());
  EXPECT_EQ(2, pg->scrubber->repair(foo, replica, primary, empty));
  EXPECT_EQ(version, pg->needed_version(primary, foo));
  EXPECT_EQ(version, pg->needed_version(empty, foo));
  EXPECT_EQ(eversion_t(), pg->needed_version(replica, foo));
}

// If only another OSD has a bad copy, the lock does not matter: the primary
// waits for it before it reads the object for that OSD
TEST_F(PGOpsTest, RepairOfReplicaWhileInUse)
{
  const hobject_t foo = hoid("foo");
  pg->make_pool_erasure();
  {
    scoped_lock l{*pg};
    pg->run(request(1, "foo", {write(0, "data")}));
  }
  wait_for_commits();

  scoped_lock l{*pg};
  auto &backend = *pg->backend;
  const eversion_t version =
    pg->get_object_context(foo, false)->obs.oi.version;
  const pg_shard_t replica = pg->add_replica();
  pg->run(request(2, "foo", {cmpext(0, "data"), write(0, "more")}));
  ASSERT_EQ(1u, backend.held_reads.size());
  EXPECT_EQ(1, pg->scrubber->repair(foo, replica, replica));
  EXPECT_EQ(version, pg->needed_version(replica, foo));
  EXPECT_FALSE(pg->is_missing_object(foo));
}

// The primary cannot read its copy of an object that is the source of a copy.
// If it can, it gets the object back from another OSD before it answers, as it
// does for a read. If not, the copy fails: it must not wait, as the target of
// the copy is locked.
TEST_F(PGOpsTest, CopyOfDamagedObject)
{
  const hobject_t foo = hoid("foo");
  {
    scoped_lock l{*pg};
    pg->run(request(1, "foo", {write(0, "data")}));
  }
  wait_for_commits();

  scoped_lock l{*pg};
  auto &backend = *pg->backend;
  const eversion_t version =
    pg->get_object_context(foo, false)->obs.oi.version;
  backend.bad_objects.insert(foo);
  pg->state_set(PG_STATE_CLEAN);
  // no other OSD has a copy
  pg->run(request(2, "foo", {copy_get()}));
  pg->add_replica();
  // the copy of a cache flush
  pg->run(request(3, "foo", {copy_get()}, CEPH_OSD_FLAG_SKIPRWLOCKS));
  pg->state_clear(PG_STATE_CLEAN);
  pg->run(request(4, "foo", {copy_get()}));
  ASSERT_EQ((vector<ceph_tid_t>{1, 2, 3, 4}), con->tids());
  for (int i : {1, 2, 3}) {
    EXPECT_EQ(-EIO, con->replies[i]->get_result()) << i + 1;
  }
  EXPECT_FALSE(pg->is_missing_object(foo));
  EXPECT_TRUE(backend.pulls.empty());

  pg->state_set(PG_STATE_CLEAN);
  pg->run(request(5, "foo", {copy_get()}));
  ASSERT_EQ(4u, con->replies.size()) << "the copy failed";
  EXPECT_TRUE(pg->is_missing_object(foo));
  EXPECT_EQ((vector<hobject_t>{foo}), pg->waited_for());
  EXPECT_EQ((vector<hobject_t>{foo}), backend.pulls);

  backend.bad_objects.clear();
  pg->recover_object(foo, version);
  pg->run_requeued(*osd);
  ASSERT_EQ((vector<ceph_tid_t>{1, 2, 3, 4, 5}), con->tids());
  ASSERT_EQ(0, con->replies[4]->get_result());
  object_copy_data_t copied;
  auto p = con->replies[4]->get_ops()[0].outdata.cbegin();
  decode(copied, p);
  EXPECT_EQ("data", copied.data.to_str());
}

// A write of an object and then its delete are in flight. In an EC pool the
// write may have to read first, and the delete waits behind it. Backfill must
// not pass the object as if it was deleted already. The write would then go to
// the new OSD, which does not have the object, and aborts.
TEST_F(PGOpsTest, BackfillWaitsForWriteBeforeDelete)
{
  const hobject_t foo = hoid("foo");
  const pg_shard_t target(1);
  auto &backend = *pg->backend;
  ceph_tid_t tid = 0;
  auto run = [&] (bool target_has_object, bool write_seen) {
    SCOPED_TRACE(testing::Message() << "target has object "
                 << target_has_object << ", write seen " << write_seen);
    {
      scoped_lock l{*pg};
      pg->run(request(++tid, "foo", {write(0, "data")}));
    }
    wait_for_commits();
    {
      scoped_lock l{*pg};
      map<hobject_t, eversion_t> objects;
      if (target_has_object) {
        objects[foo] = pg->get_object_context(foo, false)->obs.oi.version;
      }
      pg->start_backfill(target, objects);

      backend.hold_writes = true;
      pg->run(request(++tid, "foo", {write(4, "more")}));
      if (write_seen) {
        pg->backfill(0);
      }
      pg->run(request(++tid, "foo", {OSDOp(CEPH_OSD_OP_DELETE)}));
      ASSERT_EQ(2u, backend.held_writes.size());
      pg->backfill();
      EXPECT_FALSE(pg->should_send_op(target, foo))
        << "the write goes to an OSD that does not have the object";
      EXPECT_FALSE(pg->is_backfilled(target));
      EXPECT_FALSE(pg->is_recovery_queued());

      backend.hold_writes = false;
      backend.submit_next();
      backend.submit_next();
    }
    wait_for_commits();
    scoped_lock l{*pg};
    EXPECT_TRUE(pg->is_recovery_queued());
    pg->backfill();
    EXPECT_TRUE(pg->is_backfilled(target));
  };
  for (bool target_has_object : {false, true}) {
    for (bool write_seen : {false, true}) {
      run(target_has_object, write_seen);
    }
  }
  ASSERT_EQ(tid, con->replies.size());
  for (auto &reply : con->replies) {
    EXPECT_EQ(0, reply->get_result());
  }
}
