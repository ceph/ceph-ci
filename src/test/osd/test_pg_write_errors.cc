// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * PrimaryLogPG::record_write_error(): a write that failed, or had nothing to
 * do, is added to the PG log, so that it is answered and not run again when
 * the client sends it again.
 */

#include <filesystem>
#include <list>
#include <optional>
#include <string>
#include <vector>

#include <unistd.h>

#include <fmt/format.h>
#include <gtest/gtest.h>

#include "common/Cond.h"
#include "global/global_context.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "os/ObjectStore.h"
#include "osd/OSD.h"
#include "osd/PrimaryLogPG.h"
#include "osd/ReplicatedBackend.h"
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
};

// Stands in for the backend of an EC pool, where the PG log is not changed
// before the writes that came earlier have got that far.
struct OrderedBackend : public ReplicatedBackend {
  using ReplicatedBackend::ReplicatedBackend;
  list<function<void()>> waiting;

  void call_write_ordered(function<void(void)> &&cb) override {
    waiting.push_back(std::move(cb));
  }
  void run_next() {
    auto cb = std::move(waiting.front());
    waiting.pop_front();
    cb();
  }
};

struct TestPG : public PrimaryLogPG {
  using PrimaryLogPG::PrimaryLogPG;
  using PrimaryLogPG::already_complete;
  using PrimaryLogPG::get_object_context;

  OrderedBackend *use_ordered_backend(ObjectStore *store) {
    auto *backend = new OrderedBackend(this, coll, ch, store, cct);
    pgbackend.reset(backend);
    return backend;
  }

  struct Dup {
    eversion_t version;
    int r = 0;
    vector<pg_log_op_return_item_t> op_returns;
  };
  // what do_op() looks for
  optional<Dup> find_dup(const OpRequestRef &op) const {
    Dup dup;
    version_t user_version;
    if (check_in_progress_op(op->get_req<MOSDOp>()->get_reqid(), &dup.version,
                             &user_version, &dup.r, &dup.op_returns)) {
      return dup;
    }
    return nullopt;
  }
  bool in_pg_log(eversion_t version) const {
    return recovery_state.get_pg_log().get_head() >= version;
  }
  // Runs an op. If it waits for a copy, that one fails with r.
  void run_with_failing_copy(const OpRequestRef &op, ObjectContextRef obc,
                             int r) {
    auto *m = static_cast<MOSDOp*>(op->get_nonconst_req());
    execute_ctx(new OpContext(op, m->get_reqid(), &m->ops, obc, this));
    if (auto copy = copy_ops.find(obc->obs.oi.soid); copy != copy_ops.end()) {
      process_copy_chunk(copy->first, copy->second->objecter_tid, r);
    }
  }
  size_t num_projected() const {
    return projected_log.log.size();
  }
};

class WriteErrorsTest : public ::testing::Test {
protected:
  static constexpr int64_t pool_id = 1;

  const string data_dir = fmt::format("write_errors.{}", getpid());
  const hobject_t foo{object_t("foo"), "", CEPH_NOSNAP, 0x1234, pool_id, ""};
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
                                      "write_errors", getpid());
    ms->set_default_policy(Messenger::Policy::stateless_server(0));
    filesystem::create_directory(data_dir);
    auto memstore = ObjectStore::create(cct, "memstore", data_dir, "");
    store = memstore.get();
    ASSERT_EQ(0, store->mkfs());
    ASSERT_EQ(0, store->mount());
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
    osd->get_service().publish_map(osdmap);

    spg_t pgid(pg_t(0, pool_id));
    pg = new TestPG(
      &osd->get_service(), osdmap,
      PGPool(osdmap, pool_id, *osdmap->get_pg_pool(pool_id), "p"),
      map<string, string>(), pgid, lru);
    pg->ch = store->create_new_collection(pg->coll);
    PeeringCtx rctx;
    create_pg_collection(rctx.transaction, pgid, 0);
    init_pg_ondisk(rctx.transaction, pgid, osdmap->get_pg_pool(pool_id));
    pg_history_t history;
    history.epoch_created = history.epoch_pool_created =
      history.same_interval_since = history.same_up_since =
      history.same_primary_since = osdmap->get_epoch();
    scoped_lock l{*pg};
    pg->init(0, {0}, 0, {0}, 0, history, PastIntervals(), rctx.transaction);
    // the PG gets as far as choosing the acting set
    pg->handle_initialize(rctx);
    pg->handle_activate_map(rctx, osdmap->get_epoch());
    ASSERT_EQ(0, store->queue_transaction(pg->ch, std::move(rctx.transaction)));
  }

  void TearDown() override {
    if (store) {
      store->umount();
    }
    pg.reset();
    tracker.reset();
    filesystem::remove_all(data_dir);
    // as in unittest_osdscrub, the OSD was never init()ed and is not freed
  }

  // the flush that belongs to peering is done when this returns; before that
  // the PG must not have object contexts
  void wait_for_flush() {
    C_SaferCond done;
    ObjectStore::Transaction t;
    t.register_on_commit(&done);
    ASSERT_EQ(0, store->queue_transaction(pg->ch, std::move(t)));
    done.wait();
  }

  // the messages of commits are sent when this returns
  void wait_for_commits() {
    ASSERT_EQ(0, store->umount());
    store = nullptr;
  }

  OpRequestRef write(ceph_tid_t tid, int flags = 0,
                     const vector<int> &opcodes = {CEPH_OSD_OP_READ,
                                                   CEPH_OSD_OP_WRITE}) {
    spg_t pgid = pg->pg_id;
    auto *m = new MOSDOp(0, tid, foo, pgid, 1, CEPH_OSD_FLAG_WRITE | flags, 0);
    m->set_src(entity_name_t::CLIENT(4795));
    m->set_connection(con);
    for (int opcode : opcodes) {
      m->add_simple_op(opcode, 0, 0);
    }
    auto op = tracker->create_request<OpRequest, Message*>(m);
    ceph_assert(op->maybe_init_op_info(*osdmap) == 0);
    return op;
  }
};

// The second reply to an op has output data only if the first one has it, too
TEST_F(WriteErrorsTest, Output)
{
  ceph_tid_t tid = 0;
  for (bool returnvec : {false, true}) {
    auto op = write(++tid, returnvec ? CEPH_OSD_FLAG_RETURNVEC : 0);
    auto *m = static_cast<MOSDOp*>(op->get_nonconst_req());
    m->ops[0].outdata.append("data");
    m->ops[1].rval = -EIO;

    scoped_lock l{*pg};
    PrimaryLogPG::OpContext ctx(op, m->get_reqid(), &m->ops, pg.get());
    pg->record_write_error(op, foo, nullptr, -EIO, &ctx);

    auto dup = pg->find_dup(op);
    ASSERT_TRUE(dup);
    EXPECT_EQ(-EIO, dup->r);
    ASSERT_EQ(2u, dup->op_returns.size());
    EXPECT_EQ(returnvec ? "data" : "", dup->op_returns[0].bl.to_str());
    EXPECT_EQ(0, dup->op_returns[0].rval);
    EXPECT_EQ(-EIO, dup->op_returns[1].rval);
  }
  wait_for_commits();
  ASSERT_EQ(2u, con->replies.size());
  for (auto &reply : con->replies) {
    vector<OSDOp> ops;
    reply->claim_ops(ops);
    ASSERT_EQ(2u, ops.size());
    EXPECT_EQ(-EIO, reply->get_result());
    EXPECT_EQ(reply->get_tid() == 2 ? "data" : "", ops[0].outdata.to_str());
    EXPECT_EQ(-EIO, ops[1].rval);
  }
}

// An op may be sent again while its error waits for earlier writes
TEST_F(WriteErrorsTest, BeforeTheMerge)
{
  {
    scoped_lock l{*pg};
    auto *backend = pg->use_ordered_backend(store);
    // a remove of a missing object, and a write that has nothing to do
    auto failed = write(1), noop = write(2);
    EXPECT_FALSE(pg->find_dup(failed));
    pg->record_write_error(failed, foo, nullptr, -ENOENT);
    pg->record_write_error(noop, foo, nullptr, 0);
    ASSERT_EQ(2u, backend->waiting.size());

    auto first = pg->find_dup(failed), second = pg->find_dup(noop);
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    EXPECT_EQ(-ENOENT, first->r);
    EXPECT_EQ(0, second->r);
    EXPECT_FALSE(pg->in_pg_log(first->version));
    EXPECT_FALSE(pg->already_complete(first->version));
    EXPECT_FALSE(pg->already_complete(second->version));

    // the PG log takes over, one by one
    EXPECT_EQ(2u, pg->num_projected());
    backend->run_next();
    EXPECT_EQ(1u, pg->num_projected());
    EXPECT_TRUE(pg->in_pg_log(first->version));
    EXPECT_FALSE(pg->in_pg_log(second->version));
    backend->run_next();
    EXPECT_EQ(0u, pg->num_projected());
    EXPECT_TRUE(pg->in_pg_log(second->version));
    EXPECT_TRUE(pg->find_dup(failed));
    EXPECT_TRUE(pg->find_dup(noop));
  }
  wait_for_commits();
  ASSERT_EQ(2u, con->replies.size());
  EXPECT_EQ(-ENOENT, con->replies[0]->get_result());
  EXPECT_EQ(0, con->replies[1]->get_result());
}

// The error of a promote is the result of that op, also behind others that run
// an op of their own, as APPEND does.
TEST_F(WriteErrorsTest, TierPromote)
{
  // The Objecter has no map, and there is no mon that it could ask for one. Let
  // it think that it has done so.
  monc->sub_want("osdmap", 0, CEPH_SUBSCRIBE_ONETIME);
  wait_for_flush();
  {
    scoped_lock l{*pg};
    auto obc = pg->get_object_context(foo, true);
    obc->obs.exists = true;
    obc->obs.oi.set_flag(object_info_t::FLAG_MANIFEST);
    obc->obs.oi.manifest.type = object_manifest_t::TYPE_REDIRECT;
    obc->obs.oi.manifest.redirect_target = foo;
    obc->obs.oi.manifest.redirect_target.oid = "missing";

    auto alone = write(1, CEPH_OSD_FLAG_RETURNVEC, {CEPH_OSD_OP_TIER_PROMOTE});
    pg->run_with_failing_copy(alone, obc, -ENOENT);
    auto dup = pg->find_dup(alone);
    ASSERT_TRUE(dup);
    EXPECT_EQ(-ENOENT, dup->r);
    ASSERT_EQ(1u, dup->op_returns.size());
    EXPECT_EQ(-ENOENT, dup->op_returns[0].rval);

    auto last = write(2, CEPH_OSD_FLAG_RETURNVEC,
                      {CEPH_OSD_OP_APPEND, CEPH_OSD_OP_APPEND,
                       CEPH_OSD_OP_APPEND, CEPH_OSD_OP_TIER_PROMOTE});
    pg->run_with_failing_copy(last, obc, -ENOENT);
    dup = pg->find_dup(last);
    ASSERT_TRUE(dup);
    EXPECT_GT(0, dup->r);
    ASSERT_EQ(4u, dup->op_returns.size());
    EXPECT_EQ(0, dup->op_returns[2].rval);
    EXPECT_EQ(dup->r, dup->op_returns[3].rval);
  }
  wait_for_commits();
  ASSERT_EQ(2u, con->replies.size());
  for (auto &reply : con->replies) {
    vector<OSDOp> ops;
    reply->claim_ops(ops);
    ASSERT_FALSE(ops.empty());
    EXPECT_GT(0, reply->get_result());
    EXPECT_EQ(reply->get_result(), ops.back().rval);
    ops.pop_back();
    for (auto &op : ops) {
      EXPECT_EQ(0, op.rval);
    }
  }
}
