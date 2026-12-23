// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

/**
 * What the Objecter does with a notify, or a watch, when the OSDMap changes.
 *
 * As in test_objecter_direct_reads.cc, there is a session per OSD whose
 * connection records what is sent on it; maps are delivered through
 * handle_osd_map() and what an OSD sends through ms_fast_dispatch2().
 *
 * Pool 1 is replicated and has one PG, 1.0, on osd.0 (the primary), osd.1
 * and osd.2.
 */

#include <chrono>

#include <gtest/gtest.h>

#include <boost/asio/io_context.hpp>

#include "global/global_context.h"
#include "include/rados.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDOpReply.h"
#include "messages/MWatchNotify.h"
#include "mon/MonClient.h"
#include "msg/SimplePolicyMessenger.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "osdc/Objecter.h"
#include "osdc/error_code.h"
#include "test/osd/MockConnection.h"
#include "test/osd/OSDMapTestHelpers.h"

using namespace std::chrono_literals;
namespace bs = boost::system;

class RecordingConnection : public MockConnection {
public:
  using MockConnection::MockConnection;
  std::vector<MessageRef> sent;

protected:
  int send_msg(MessageRef&& m) override {
    sent.push_back(std::move(m));
    return 0;
  }
};

// Connects to nothing, but remembers the connections.
class RecordingMessenger : public SimplePolicyMessenger {
public:
  RecordingMessenger()
    : SimplePolicyMessenger(g_ceph_context, entity_name_t::CLIENT(-1)) {}

  std::vector<ceph::ref_t<RecordingConnection>> connected;

  ConnectionRef connect_to(int, const entity_addrvec_t& addrs,
                           bool, bool) override {
    connected.push_back(ceph::make_ref<RecordingConnection>());
    connected.back()->set_peer_addrs(addrs);
    return connected.back();
  }

  bool set_addr_unknowns(const entity_addrvec_t&) override { return true; }
  int get_dispatch_queue_len() const override { return 0; }
  double get_dispatch_queue_max_age(utime_t) const override { return 0; }
  void set_cluster_protocol(int) override {}
  int bind(const entity_addr_t&,
           std::optional<entity_addrvec_t>) override { return 0; }
  int client_bind(const entity_addr_t&) override { return 0; }
  int client_reset() override { return 0; }
  void wait() override {}
  int send_to(Message *m, int, const entity_addrvec_t&) override {
    m->put();
    return 0;
  }
  void dump(Formatter*,
            std::function<bool(const std::string&)>) const override {}
  ConnectionRef get_loopback_connection() override { return nullptr; }
  void mark_down(const entity_addr_t&) override {}
  void mark_down_all() override {}
};

class TestObjecterLinger : public ::testing::Test {
protected:
  using SentOp = ceph::ref_t<_mosdop::MOSDOp<osdc_opvec>>;

  static constexpr int num_osds = 3;
  static constexpr int64_t pool_id = 1;
  static constexpr int primary = 0;
  const pg_t pgid{0, pool_id};

  boost::asio::io_context ioc;
  MonClient monc{g_ceph_context, ioc};
  RecordingMessenger msgr;
  std::unique_ptr<Objecter> objecter;
  std::map<int, ceph::ref_t<RecordingConnection>> cons;

  // the notify or watch of the test, and what its caller was told
  boost::intrusive_ptr<Objecter::LingerOp> linger;
  std::optional<bs::error_code> registered;
  std::optional<bs::error_code> finished;
  version_t objver = 0;

  // set while no thread has time for what is queued in the io_context
  bool busy = false;

  void SetUp() override
  {
    objecter = std::make_unique<Objecter>(g_ceph_context, &msgr, &monc, ioc);
    objecter->init();

    OSDMap map;
    uuid_d fsid;
    fsid.generate_random();
    ceph_assert(map.build_simple(g_ceph_context, 1, fsid, num_osds) == 0);
    // Up but out, so that only the pg_temp set below gives PG 1.0 its OSDs.
    for (int i = 0; i < num_osds; i++) {
      map.set_state(i, CEPH_OSD_EXISTS | CEPH_OSD_UP);
    }
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 3;
    pool.min_size = 1;
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, pool_id, pool);
    OSDMapTestHelpers::set_pg_acting(map, pgid, {primary, 1, 2});
    objecter->start(&map);

    for (int osd = 0; osd < num_osds; osd++) {
      auto s = new Objecter::OSDSession(g_ceph_context, osd, ioc.get_executor());
      cons[osd] = ceph::make_ref<RecordingConnection>(osd);
      s->con = cons[osd];
      s->con->set_priv(RefCountedPtr{s});
      objecter->osd_sessions[osd] = s;
    }
  }

  void TearDown() override
  {
    if (linger) {
      objecter->linger_cancel(linger.get());
      linger.reset();
    }
    objecter->shutdown();
    objecter.reset();
    g_ceph_context->_conf.rm_val("objecter_tick_interval");
    g_ceph_context->_conf.apply_changes(nullptr);
  }

  void poll()
  {
    if (busy) {
      return;
    }
    ioc.restart();
    ioc.poll();
  }

  // As if an OSD had taken the notify that much earlier
  void let_notify_wait(std::chrono::seconds time)
  {
    ASSERT_TRUE(linger->notify_deadline);
    *linger->notify_deadline -= time;
  }

  void set_tick_interval(const char *secs)
  {
    g_ceph_context->_conf.set_val_or_die("objecter_tick_interval", secs);
    g_ceph_context->_conf.apply_changes(nullptr);
  }

  void get_map(OSDMap *map)
  {
    objecter->with_osdmap([map](const OSDMap& o) {
      map->deepish_copy_from(o);
    });
  }

  void deliver(MOSDMap *m, epoch_t e)
  {
    // Wanting the next map already, as _maybe_request_map() does, stops the
    // unconnected MonClient opening a session.
    monc.sub_want("osdmap", e + 1, CEPH_SUBSCRIBE_ONETIME);
    objecter->handle_osd_map(m);
    poll();
  }

  void advance_map(const std::function<void(OSDMap::Incremental&)>& change)
  {
    OSDMap map;
    get_map(&map);
    OSDMap::Incremental inc(map.get_epoch() + 1);
    inc.fsid = map.get_fsid();
    change(inc);
    auto m = ceph::make_message<MOSDMap>(monc.get_fsid(),
                                         CEPH_FEATURES_SUPPORTED_DEFAULT);
    inc.encode(m->incremental_maps[inc.epoch],
               CEPH_FEATURES_SUPPORTED_DEFAULT | CEPH_FEATURE_RESERVED);
    deliver(m.get(), inc.epoch);
  }

  void modify_pool(const std::function<void(pg_pool_t&)>& change)
  {
    auto pool = objecter->with_osdmap([](const OSDMap& o) {
      return *o.get_pg_pool(pool_id);
    });
    change(pool);
    advance_map([&pool](OSDMap::Incremental& inc) {
      inc.new_pools[pool_id] = pool;
    });
  }

  // The PG peers again, with the same OSDs: they drop its watches and
  // notifies, without a word to the client.
  void new_interval()
  {
    modify_pool([](pg_pool_t& pool) {
      pool.min_size = pool.min_size == 1 ? 2 : 1;
    });
  }

  void notify(uint32_t timeout)
  {
    linger = objecter->linger_register(object_t("obj"),
                                       object_locator_t(pool_id), 0);
    linger->on_notify_finish = [this](bs::error_code ec, bufferlist) {
      finished = ec;
    };
    ObjectOperation op;
    bufferlist bl, inbl;
    op.assert_version(1);   // librados can put this before the notify
    op.notify(linger->get_cookie(), 1, timeout, bl, &inbl);
    objecter->linger_notify(
      linger.get(), op, CEPH_NOSNAP, inbl,
      [this](bs::error_code ec, bufferlist) { registered = ec; }, &objver);
    poll();
  }

  void watch()
  {
    linger = objecter->linger_register(object_t("obj"),
                                       object_locator_t(pool_id), 0);
    ObjectOperation op;
    bufferlist inbl;
    op.watch(linger->get_cookie(), CEPH_OSD_WATCH_OP_WATCH, 0);
    objecter->linger_watch(
      linger.get(), op, SnapContext(), ceph::real_clock::now(), inbl,
      [this](bs::error_code ec, bufferlist) { registered = ec; }, &objver);
    poll();
  }

  std::vector<SentOp> sent()
  {
    std::vector<SentOp> ops;
    for (auto& m : cons[primary]->sent) {
      if (m->get_type() == CEPH_MSG_OSD_OP) {   // not a ping of the tick
        ops.push_back(boost::static_pointer_cast<SentOp::element_type>(m));
      }
    }
    return ops;
  }

  // The timeouts, in seconds, of the notifies that were sent
  std::vector<uint32_t> sent_timeouts()
  {
    std::vector<uint32_t> timeouts;
    for (auto& m : sent()) {
      ceph_assert(m->ops.back().op.op == CEPH_OSD_OP_NOTIFY);
      ceph_assert(m->ops.back().op.notify.cookie == linger->get_cookie());
      uint32_t ver, timeout;
      bufferlist payload;
      auto p = m->ops.back().indata.cbegin();
      decode(ver, p);
      decode(timeout, p);
      decode(payload, p);
      ceph_assert(p.end());
      timeouts.push_back(timeout);
    }
    return timeouts;
  }

  // The primary took the last op that was sent.
  void reply(uint64_t notify_id, version_t version = 1)
  {
    send_reply(notify_id, version);
    poll();
  }

  void send_reply(uint64_t notify_id, version_t version = 1, int result = 0)
  {
    auto op = sent().back();
    auto r = ceph::make_message<MOSDOpReply>();
    r->set_tid(op->get_tid());
    r->set_result(result);
    r->set_op_returns(std::vector<pg_log_op_return_item_t>(op->ops.size()));
    r->set_reply_versions(eversion_t(), version);
    bufferlist bl;
    encode(notify_id, bl);
    r->set_data(bl);
    r->set_connection(cons[primary]);
    objecter->ms_fast_dispatch2(r);
  }

  // The primary has the answers of all watchers, or the time is up.
  void complete(uint64_t notify_id, int result)
  {
    bufferlist bl;
    auto m = ceph::make_message<MWatchNotify>(
      linger->get_cookie(), 1, notify_id, CEPH_WATCH_EVENT_NOTIFY_COMPLETE,
      bl, 0);
    m->return_code = result;
    m->set_connection(cons[primary]);
    objecter->ms_fast_dispatch2(m);
    poll();
  }
};

// Every new interval of the PG makes the Objecter send the notify again. The
// OSD then waits for the timeout in that op, so it has to be what is left.
TEST_F(TestObjecterLinger, NotifyTimeoutGoesOnInNewInterval)
{
  notify(30);
  EXPECT_EQ((std::vector<uint32_t>{30}), sent_timeouts());

  // It does not run before an OSD has taken the notify.
  EXPECT_FALSE(linger->notify_deadline);
  new_interval();
  EXPECT_EQ((std::vector<uint32_t>{30, 30}), sent_timeouts());
  reply(1);
  ASSERT_TRUE(registered);
  EXPECT_FALSE(*registered);

  let_notify_wait(12s);
  new_interval();
  ASSERT_EQ(3u, sent().size());
  EXPECT_LE(sent_timeouts().back(), 18u);
  EXPECT_GT(sent_timeouts().back(), 10u);
  reply(2);

  // No time is left, but the watchers have to get to the new primary.
  let_notify_wait(20s);
  new_interval();
  ASSERT_EQ(4u, sent().size());
  EXPECT_EQ(10u, sent_timeouts().back());
  reply(3);

  EXPECT_FALSE(finished);
  complete(3, -ETIMEDOUT);
  ASSERT_TRUE(finished);
  EXPECT_EQ(bs::errc::timed_out, *finished);
}

// How soon a watcher sees the new map depends on its own tick interval, not
// on that of the client that sends the notify.
TEST_F(TestObjecterLinger, NotifyLeavesWatchersTwoTicks)
{
  notify(30);
  reply(1);
  let_notify_wait(25s);
  set_tick_interval("1");
  new_interval();
  EXPECT_EQ((std::vector<uint32_t>{30, 10}), sent_timeouts());

  // but they may well have the same configuration
  set_tick_interval("7.7");
  new_interval();
  EXPECT_EQ((std::vector<uint32_t>{30, 10, 16}), sent_timeouts());
}

// A timeout that is shorter than what the watchers may need to get to the new
// primary starts again.
TEST_F(TestObjecterLinger, ShortNotifyTimeoutStartsAgainInNewInterval)
{
  notify(8);
  reply(1);
  let_notify_wait(5s);
  new_interval();
  EXPECT_EQ((std::vector<uint32_t>{8, 8}), sent_timeouts());
}

// What the Objecter does with the reply to a watch waits for a thread of the
// io_context, and a map that makes it send the watch again can be faster. The
// caller then has its answer from the first op, and can free the memory for
// the version, while the second op is still under way.
TEST_F(TestObjecterLinger, LateReplyToWatchDoesNotWriteVersion)
{
  watch();
  send_reply(0, 5);
  new_interval();
  ASSERT_EQ(2u, sent().size());
  ASSERT_TRUE(registered);
  EXPECT_FALSE(*registered);
  EXPECT_EQ(5u, objver);

  objver = 1234;   // something else is there now
  reply(0, 6);
  EXPECT_EQ(1234u, objver);
}

// The same for a notify, whose caller also waits for the end of it.
TEST_F(TestObjecterLinger, LateReplyToNotifyDoesNotWriteVersion)
{
  notify(30);
  busy = true;
  send_reply(1, 5);
  new_interval();
  ASSERT_EQ(2u, sent().size());
  busy = false;
  complete(2, 0);
  ASSERT_TRUE(registered);
  EXPECT_FALSE(*registered);
  ASSERT_TRUE(finished);
  EXPECT_FALSE(*finished);
  EXPECT_EQ(5u, objver);

  objver = 1234;
  reply(2, 6);
  EXPECT_EQ(1234u, objver);
}

TEST_F(TestObjecterLinger, VersionInErrorReply)
{
  watch();
  send_reply(0, 5, -ENOENT);
  poll();
  ASSERT_TRUE(registered);
  EXPECT_EQ(bs::errc::no_such_file_or_directory, *registered);
  EXPECT_EQ(5u, objver);
}

// What the Objecter does with the reply to a notify waits for a thread of the
// io_context, and a map that makes it send the notify again can be faster.
TEST_F(TestObjecterLinger, LateReplyDoesNotHideCompletion)
{
  notify(30);
  send_reply(1);
  new_interval();
  ASSERT_EQ(2u, sent().size());
  ASSERT_TRUE(registered);
  EXPECT_FALSE(*registered);

  // The end of the second notify overtakes the reply to it.
  complete(2, 0);
  ASSERT_TRUE(finished);
  EXPECT_FALSE(*finished);

  // The caller is gone when that comes.
  objver = 1234;
  reply(2);
  EXPECT_EQ(1234u, objver);
}

// A notify writes nothing, so an OSD does not drop it because the pool is
// full; sending it again calls all watchers again.
TEST_F(TestObjecterLinger, NotifySentOnceToFullPool)
{
  notify(30);
  reply(1);
  modify_pool([](pg_pool_t& pool) { pool.set_flag(pg_pool_t::FLAG_FULL); });
  advance_map([](OSDMap::Incremental& inc) {});
  advance_map([](OSDMap::Incremental& inc) {});
  EXPECT_EQ(1u, sent().size());

  complete(1, 0);
  ASSERT_TRUE(finished);
  EXPECT_FALSE(*finished);
}

// A watch does write, so it can have been dropped. It waits for free space.
TEST_F(TestObjecterLinger, WatchSentAgainAfterFullPool)
{
  watch();
  modify_pool([](pg_pool_t& pool) { pool.set_flag(pg_pool_t::FLAG_FULL); });
  EXPECT_EQ(1u, sent().size());
  modify_pool([](pg_pool_t& pool) { pool.unset_flag(pg_pool_t::FLAG_FULL); });
  EXPECT_EQ(2u, sent().size());
}

// The client was away for so long that the monitors no longer have all the
// maps it missed. The PG is where it was, but its primary has restarted.
TEST_F(TestObjecterLinger, SessionAfterMissedMaps)
{
  notify(30);
  reply(1);

  OSDMap map;
  get_map(&map);
  OSDMap::Incremental inc(map.get_epoch() + 1);
  inc.fsid = map.get_fsid();
  entity_addrvec_t addrs;
  addrs.parse("v2:127.0.0.1:1/1");
  inc.new_up_client[primary] = addrs;
  inc.new_hb_back_up[primary] = addrs;
  inc.new_hb_front_up[primary] = addrs;
  ceph_assert(map.apply_incremental(inc) == 0);
  map.set_epoch(map.get_epoch() + 100);

  auto m = ceph::make_message<MOSDMap>(monc.get_fsid(),
                                       CEPH_FEATURES_SUPPORTED_DEFAULT);
  map.encode(m->maps[map.get_epoch()],
             CEPH_FEATURES_SUPPORTED_DEFAULT | CEPH_FEATURE_RESERVED);
  m->cluster_osdmap_trim_lower_bound = map.get_epoch();
  deliver(m.get(), map.get_epoch());

  ASSERT_EQ(1u, msgr.connected.size());
  EXPECT_EQ(addrs, msgr.connected.back()->get_peer_addrs());
  cons[primary] = msgr.connected.back();
  EXPECT_EQ(1u, sent().size());

  // and it stays with that session
  new_interval();
  EXPECT_EQ(2u, sent().size());
}

// The caller cancels a notify or a watch that failed.
TEST_F(TestObjecterLinger, PoolWithEIO)
{
  modify_pool([](pg_pool_t& pool) { pool.set_flag(pg_pool_t::FLAG_EIO); });
  notify(30);
  EXPECT_TRUE(sent().empty());
  ASSERT_TRUE(registered);
  EXPECT_EQ(make_error_code(osdc_errc::pool_eio), *registered);
  ASSERT_TRUE(finished);
  EXPECT_EQ(make_error_code(osdc_errc::pool_eio), *finished);
  objecter->linger_cancel(linger.get());
  linger.reset();
}

// Two maps in one message: the first has a new interval, so that the watch is
// to be sent again, and the pool is gone in the second.
TEST_F(TestObjecterLinger, PoolDeletedAfterNewInterval)
{
  watch();
  reply(0);
  new_interval();
  ASSERT_EQ(2u, sent().size());

  OSDMap map;
  get_map(&map);
  OSDMap::Incremental inc1(map.get_epoch() + 1), inc2(map.get_epoch() + 2);
  inc1.fsid = inc2.fsid = map.get_fsid();
  pg_pool_t pool = *map.get_pg_pool(pool_id);
  pool.min_size = 3;
  inc1.new_pools[pool_id] = pool;
  inc2.old_pools.insert(pool_id);
  auto m = ceph::make_message<MOSDMap>(monc.get_fsid(),
                                       CEPH_FEATURES_SUPPORTED_DEFAULT);
  for (auto inc : {&inc1, &inc2}) {
    inc->encode(m->incremental_maps[inc->epoch],
                CEPH_FEATURES_SUPPORTED_DEFAULT | CEPH_FEATURE_RESERVED);
  }
  deliver(m.get(), inc2.epoch);
  EXPECT_EQ(2u, sent().size());
  EXPECT_FALSE(objecter->linger_by_cookie(linger->get_cookie()));
}
