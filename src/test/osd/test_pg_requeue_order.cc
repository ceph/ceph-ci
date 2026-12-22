// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Order of client ops that PG::requeue_op() moves between waiting lists.
 *
 * Each test parks the ops of one client on several lists, oldest op on the
 * list that is checked last, opens the gates in some order and compares the
 * order in which the ops reach the op queue.
 */

#include <unistd.h>

#include <gtest/gtest.h>

#include "global/global_context.h"
#include "messages/MOSDOp.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "os/ObjectStore.h"
#include "osd/OSD.h"
#include "osd/PrimaryLogPG.h"
#include "test/osd/OSDMapTestHelpers.h"

using namespace std;

using Tids = vector<ceph_tid_t>;

struct TestOSD : public OSD {
  using OSD::OSD;
  OSDService &get_service() { return service; }

  // take everything out of the op queue
  Tids drain() {
    Tids tids;
    for (auto *shard : shards) {
      while (!shard->scheduler->empty()) {
        auto work = shard->scheduler->dequeue();
        auto *item = get_if<ceph::osd::scheduler::OpSchedulerItem>(&work);
        ceph_assert(item);
        tids.push_back((*item->maybe_get_op())->get_req()->get_tid());
      }
    }
    return tids;
  }
};

struct TestPG : public PrimaryLogPG {
  using PrimaryLogPG::PrimaryLogPG;
  using PG::OpWaitingList;
  using PG::objects_blocked_on_unreadable_snap;
  using PG::waiting_for_degraded_object;
  using PG::waiting_for_unreadable_object;
  using PrimaryLogPG::finish_unreadable_object;
  using PrimaryLogPG::kick_unreadable_object_waiters;
  using PrimaryLogPG::recover_adjacent_clones;

  // stands in for the waiters of the ObjectContexts
  map<hobject_t, list<OpRequestRef>> waiting_for_lock;

  list<OpRequestRef> &waiters(OpWaitingList l, const hobject_t &oid) {
    switch (l) {
    case OpWaitingList::UNREADABLE_OBJECT:
      return waiting_for_unreadable_object[oid];
    case OpWaitingList::DEGRADED_OBJECT:
      return waiting_for_degraded_object[oid];
    case OpWaitingList::SCRUB:
      return waiting_for_scrub;
    case OpWaitingList::CACHE_NOT_FULL:
      return waiting_for_cache_not_full;
    case OpWaitingList::POOL_MIGRATION_COMMIT:
      return waiting_for_pool_migration_commit;
    case OpWaitingList::BLOCKED_OBJECT:
      return waiting_for_blocked_object[oid];
    case OpWaitingList::OBJECT_LOCK:
      return waiting_for_lock[oid];
    default:
      ceph_abort();
    }
  }
  void release(OpWaitingList l, const hobject_t &oid) {
    requeue_ops(waiters(l, oid), l);
  }
  // as on_change() does
  void release_all_degraded() {
    requeue_object_waiters(waiting_for_degraded_object,
                           OpWaitingList::DEGRADED_OBJECT);
  }

  // the primary has not got the object; somebody recovers it already
  void lose(const hobject_t &oid) {
    recovery_state.force_object_missing(recovery_state.get_primary(), oid,
                                        eversion_t());
    recovering[oid] = nullptr;
  }

  void wait_for_map(const OpRequestRef &op) {
    waiting_for_map[op->get_source()].push_back(op);
  }
  void wait_for_readable(const OpRequestRef &op) {
    waiting_for_readable.push_back(op);
  }
  void wait_for_coro_op(const OpRequestRef &op) {
    coro_op_in_flight = true;
    waiting_for_coro_op.push_back(op);
  }

  void became_active(list<OpRequestRef> ops) {
    requeue_ops(ops, OpWaitingList::ACTIVE);
  }
  void object_recovered(list<OpRequestRef> ops) {
    requeue_ops(ops, OpWaitingList::DEGRADED_OBJECT);
  }
  void map_arrived() {
    requeue_map_waiters();
  }
  void became_readable() {
    requeue_ops(waiting_for_readable, OpWaitingList::READABLE);
  }
};

class RequeueOrderTest : public ::testing::Test {
protected:
  static constexpr int64_t pool_id = 1;
  static constexpr int client = 4795;

  unique_ptr<ceph::async::io_context_pool> icp;
  unique_ptr<MonClient> monc;
  unique_ptr<OpTracker> tracker;
  TestOSD *osd = nullptr;
  ECExtentCache::LRU lru{0};
  unique_ptr<TestPG> pg;

  void SetUp() override {
    CephContext *cct = g_ceph_context;
    icp = make_unique<ceph::async::io_context_pool>(1);
    monc = make_unique<MonClient>(cct, *icp);
    monc->build_initial_monmap();
    tracker = make_unique<OpTracker>(cct, false, 1);
    Messenger *ms = Messenger::create(cct, "async", entity_name_t::OSD(0),
                                      "requeue_order", getpid());
    ms->set_default_policy(Messenger::Policy::stateless_server(0));
    osd = new TestOSD(cct, ObjectStore::create(cct, "memstore", "", ""), 0,
                      ms, ms, ms, ms, ms, ms, ms, monc.get(), "", "", *icp);

    auto osdmap = make_shared<OSDMap>();
    uuid_d fsid;
    ceph_assert(osdmap->build_simple(cct, 1, fsid, 1) == 0);
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 1;
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(osdmap, pool_id, pool, "p");
    pg = make_unique<TestPG>(
      &osd->get_service(), osdmap,
      PGPool(osdmap, pool_id, *osdmap->get_pg_pool(pool_id), "p"),
      map<string, string>(), spg_t(pg_t(0, pool_id)), lru);
  }

  void TearDown() override {
    pg.reset();
    tracker.reset();
    // as in unittest_osdscrub, the OSD was never init()ed and is not freed
  }

  OpRequestRef op(ceph_tid_t tid) {
    spg_t pgid(pg_t(0, pool_id));
    auto *m = new MOSDOp(0, tid, hobject_t(), pgid, 1, 0, 0);
    m->set_src(entity_name_t::CLIENT(client));
    return tracker->create_request<OpRequest, Message*>(m);
  }

  using List = TestPG::OpWaitingList;
  const hobject_t foo = object("foo"), bar = object("bar");
  const hobject_t foo_clone = object("foo", 4);

  static hobject_t object(const string &name, snapid_t snap = CEPH_NOSNAP) {
    return hobject_t(object_t(name), "", snap, 0x1234, pool_id, "");
  }

  // an op that do_op() has seen
  OpRequestRef object_op(ceph_tid_t tid, const hobject_t &oid, int code,
                         int from = client) {
    spg_t pgid(pg_t(0, pool_id));
    auto *m = new MOSDOp(0, tid, oid, pgid, 1, 0, 0);
    m->set_src(entity_name_t::CLIENT(from));
    m->add_simple_op(code, 0, 1);
    auto op = tracker->create_request<OpRequest, Message*>(m);
    ceph_assert(op->maybe_init_op_info(*pg->get_osdmap()) == 0);
    return op;
  }
  OpRequestRef write(ceph_tid_t tid, const hobject_t &oid, int from = client) {
    return object_op(tid, oid, CEPH_OSD_OP_WRITE, from);
  }
  OpRequestRef read(ceph_tid_t tid, const hobject_t &oid) {
    return object_op(tid, oid, CEPH_OSD_OP_READ);
  }
};

// Writes 1 and 2 wait for the recovery of their object. Newer ops wait for a
// coroutine op, the newest one for a map. This is teuthology job 869327.
TEST_F(RequeueOrderTest, CoroAndMapWaitersMapFirst)
{
  pg->wait_for_coro_op(op(3));
  pg->wait_for_coro_op(op(4));
  pg->wait_for_map(op(5));

  pg->object_recovered({op(1), op(2)});
  pg->map_arrived();
  pg->on_coroutine_complete();
  EXPECT_EQ(Tids({1, 2, 3, 4, 5}), osd->drain());
}

TEST_F(RequeueOrderTest, CoroAndMapWaitersCoroFirst)
{
  pg->wait_for_coro_op(op(3));
  pg->wait_for_coro_op(op(4));
  pg->wait_for_map(op(5));

  pg->object_recovered({op(1), op(2)});
  pg->on_coroutine_complete();
  pg->map_arrived();
  EXPECT_EQ(Tids({1, 2, 3, 4, 5}), osd->drain());
}

TEST_F(RequeueOrderTest, ReadableAndMapWaiters)
{
  pg->wait_for_readable(op(3));
  pg->wait_for_readable(op(4));
  pg->wait_for_map(op(5));

  pg->object_recovered({op(1), op(2)});
  pg->became_readable();
  pg->map_arrived();
  EXPECT_EQ(Tids({1, 2, 3, 4, 5}), osd->drain());
}

// One closed gate at a time
TEST_F(RequeueOrderTest, CoroWaiters)
{
  pg->wait_for_coro_op(op(3));

  pg->object_recovered({op(1), op(2)});
  pg->on_coroutine_complete();
  EXPECT_EQ(Tids({1, 2, 3}), osd->drain());
}

TEST_F(RequeueOrderTest, MapWaiters)
{
  pg->wait_for_map(op(3));

  pg->object_recovered({op(1), op(2)});
  pg->map_arrived();
  EXPECT_EQ(Tids({1, 2, 3}), osd->drain());
}

// Ops that never got as far as the readable check do not join its waiters
TEST_F(RequeueOrderTest, ActiveAndReadableWaiters)
{
  pg->wait_for_readable(op(1));
  pg->wait_for_readable(op(2));

  pg->became_active({op(3), op(4)});
  pg->became_readable();
  EXPECT_EQ(Tids({1, 2, 3, 4}), osd->drain());
}

// The lists of an object, in the order in which do_op() checks them. Write 1
// waits in a later one than writes 2 and 3 and is released first, as happens
// when the earlier list starts to block again: a scrub, backfill or migration
// gets to the object, or a read error makes it unreadable.
TEST_F(RequeueOrderTest, ObjectWaiters)
{
  const vector<pair<List, string>> lists = {
    {List::UNREADABLE_OBJECT, "waiting for missing object"},
    {List::DEGRADED_OBJECT, "waiting for degraded object"},
    {List::SCRUB, "waiting for scrub"},
    {List::CACHE_NOT_FULL, "waiting for cache not full"},
    {List::POOL_MIGRATION_COMMIT,
     "waiting for pool migration delete to commit"},
    {List::BLOCKED_OBJECT, "waiting for blocked object"},
    {List::OBJECT_LOCK, "waiting for rw locks"}
  };
  for (size_t late = 1; late < lists.size(); ++late) {
    for (size_t early = 0; early < late; ++early) {
      auto oldest = write(1, foo);
      pg->waiters(lists[late].first, foo).push_back(oldest);
      pg->waiters(lists[early].first, foo).push_back(write(2, foo));
      pg->waiters(lists[early].first, foo).push_back(write(3, foo));

      pg->release(lists[late].first, foo);
      // what dump_ops_in_flight shows
      EXPECT_EQ(lists[early].second, oldest->state_string());
      pg->release(lists[early].first, foo);
      EXPECT_EQ(Tids({1, 2, 3}), osd->drain())
        << "older op " << lists[late].second
        << ", newer ops " << lists[early].second;
    }
  }
}

// Newer ops wait in an object's list, for a coroutine op and for a map
TEST_F(RequeueOrderTest, ObjectCoroAndMapWaiters)
{
  pg->waiters(List::OBJECT_LOCK, foo).push_back(write(1, foo));
  pg->waiters(List::SCRUB, foo).push_back(write(2, foo));
  pg->wait_for_coro_op(write(3, foo));
  pg->wait_for_map(write(4, foo));

  pg->release(List::OBJECT_LOCK, foo);
  pg->release(List::SCRUB, foo);
  pg->map_arrived();
  pg->on_coroutine_complete();
  EXPECT_EQ(Tids({1, 2, 3, 4}), osd->drain());
}

// Write 1 rolls foo back and waits for the clone to be backfilled. Then the
// backfill gets to the head, for which write 2 waits.
TEST_F(RequeueOrderTest, CloneAndHeadWaiters)
{
  pg->waiters(List::DEGRADED_OBJECT, foo_clone).push_back(write(1, foo));
  pg->waiters(List::DEGRADED_OBJECT, foo).push_back(write(2, foo));

  pg->release(List::DEGRADED_OBJECT, foo_clone);
  pg->release(List::DEGRADED_OBJECT, foo);
  EXPECT_EQ(Tids({1, 2}), osd->drain());
}

TEST_F(RequeueOrderTest, CloneAndHeadWaitersNewInterval)
{
  pg->waiters(List::DEGRADED_OBJECT, foo_clone).push_back(write(1, foo));
  pg->waiters(List::DEGRADED_OBJECT, foo).push_back(write(2, foo));

  pg->release_all_degraded();
  EXPECT_EQ(Tids({1, 2}), osd->drain());
}

// Write 1 had the lock when it hit a read error; write 2 waited for the lock
// and is newer than the op in the earlier list.
TEST_F(RequeueOrderTest, OlderOpWentBack)
{
  pg->waiters(List::OBJECT_LOCK, foo).push_back(write(2, foo));
  pg->waiters(List::UNREADABLE_OBJECT, foo).push_back(write(1, foo));

  pg->release(List::OBJECT_LOCK, foo);
  // do_op() puts it at the back of the list
  EXPECT_EQ(Tids({2}), osd->drain());
  pg->release(List::UNREADABLE_OBJECT, foo);
  EXPECT_EQ(Tids({1}), osd->drain());
}

// Only newer ops of the same client on the same object matter, and only for
// writes
TEST_F(RequeueOrderTest, UnrelatedWaiters)
{
  pg->waiters(List::OBJECT_LOCK, foo).push_back(write(1, foo));
  pg->waiters(List::SCRUB, foo).push_back(write(2, bar));
  pg->waiters(List::DEGRADED_OBJECT, foo).push_back(
    write(3, foo, client + 1));
  pg->release(List::OBJECT_LOCK, foo);
  EXPECT_EQ(Tids({1}), osd->drain());

  pg->waiters(List::OBJECT_LOCK, foo).push_back(read(4, foo));
  pg->waiters(List::SCRUB, foo).push_back(write(5, foo));
  pg->release(List::OBJECT_LOCK, foo);
  EXPECT_EQ(Tids({4}), osd->drain());
}

// The ops that wait for a clone go on when the primary can read it, and the
// clone does not hold the head back any more. Those that wait for an object
// that is still missing stay where they are.
TEST_F(RequeueOrderTest, UnreadableWaiters)
{
  pg->objects_blocked_on_unreadable_snap[foo] = foo_clone.snap;
  pg->waiters(List::UNREADABLE_OBJECT, foo_clone).push_back(write(1, foo));
  pg->waiters(List::UNREADABLE_OBJECT, foo_clone).push_back(write(2, foo));
  pg->lose(bar);
  pg->waiters(List::UNREADABLE_OBJECT, bar).push_back(write(3, bar));

  pg->kick_unreadable_object_waiters(foo_clone);
  pg->kick_unreadable_object_waiters(bar);
  EXPECT_EQ(Tids({1, 2}), osd->drain());
  EXPECT_TRUE(pg->objects_blocked_on_unreadable_snap.empty());
  EXPECT_FALSE(pg->waiting_for_unreadable_object.contains(foo_clone));
  EXPECT_EQ(1u, pg->waiting_for_unreadable_object[bar].size());
}

// The head of a manifest object, and its clone is unreadable
struct AdjacentCloneTest : public RequeueOrderTest {
  SnapSetContext ssc{foo};
  ObjectContextRef obc = make_shared<ObjectContext>();

  void SetUp() override {
    RequeueOrderTest::SetUp();
    ssc.snapset.clones = {foo_clone.snap};
    obc->obs.oi.soid = foo;
    obc->obs.exists = true;
    obc->obs.oi.manifest.type = object_manifest_t::TYPE_CHUNKED;
    obc->ssc = &ssc;
    pg->lose(foo_clone);
  }
  bool held() const {
    auto i = pg->objects_blocked_on_unreadable_snap.find(foo);
    return i != pg->objects_blocked_on_unreadable_snap.end() &&
      i->second == foo_clone.snap;
  }
};

// Write 1 needs the clone. A rollback does not look at it here, so write 1 must
// hold it back.
TEST_F(AdjacentCloneTest, WriteHoldsHead)
{
  auto rollback = object_op(2, foo, CEPH_OSD_OP_ROLLBACK);
  EXPECT_FALSE(pg->recover_adjacent_clones(obc, rollback));
  EXPECT_FALSE(held());

  EXPECT_TRUE(pg->recover_adjacent_clones(obc, write(1, foo)));
  EXPECT_TRUE(held());
  EXPECT_EQ(1u, pg->waiting_for_unreadable_object[foo_clone].size());

  pg->release(List::UNREADABLE_OBJECT, foo_clone);
  pg->finish_unreadable_object(foo_clone);
  EXPECT_FALSE(held());
  EXPECT_EQ(Tids({1}), osd->drain());
}

// Any number of reads may wait for the clone. They hold nothing back.
TEST_F(AdjacentCloneTest, ReadDoesNotHoldHead)
{
  EXPECT_TRUE(pg->recover_adjacent_clones(obc, read(1, foo)));
  EXPECT_FALSE(held());
  EXPECT_TRUE(pg->recover_adjacent_clones(obc, write(2, foo)));
  EXPECT_TRUE(held());
  EXPECT_TRUE(pg->recover_adjacent_clones(obc, read(3, foo)));
  EXPECT_EQ(3u, pg->waiting_for_unreadable_object[foo_clone].size());
}

// Rollback 1 waits for the lock, which the recovery of the head has, when
// write 2 begins to wait for the clone
TEST_F(AdjacentCloneTest, LockAndCloneWaiters)
{
  auto rollback = object_op(1, foo, CEPH_OSD_OP_ROLLBACK);
  EXPECT_FALSE(pg->recover_adjacent_clones(obc, rollback));
  pg->waiters(List::OBJECT_LOCK, foo).push_back(rollback);
  EXPECT_TRUE(pg->recover_adjacent_clones(obc, write(2, foo)));

  pg->release(List::OBJECT_LOCK, foo);
  EXPECT_EQ("waiting for missing object", rollback->state_string());
  EXPECT_EQ(Tids({}), osd->drain());
  pg->release(List::UNREADABLE_OBJECT, foo_clone);
  EXPECT_EQ(Tids({1, 2}), osd->drain());
}
