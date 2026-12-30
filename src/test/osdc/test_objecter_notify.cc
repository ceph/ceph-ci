// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

/**
 * Which notify_complete message ends a notify, and which reply to the op of a
 * watch or a notify gives the user the version of the object.
 *
 * The Objecter is initialised with a session for the only OSD, whose
 * connection keeps the tids of the ops sent on it. The replies of the OSD
 * and its notify_complete messages are delivered through ms_fast_dispatch2(),
 * new OSD maps through handle_osd_map().
 */

#include <optional>
#include <set>

#include <gtest/gtest.h>

#include <boost/asio/io_context.hpp>

#include "global/global_context.h"
#include "include/rados.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDOpReply.h"
#include "messages/MWatchNotify.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "osdc/Objecter.h"
#include "test/osd/MockConnection.h"
#include "test/osd/OSDMapTestHelpers.h"

namespace {

class RecordingConnection : public MockConnection {
public:
  using MockConnection::MockConnection;
  std::vector<ceph_tid_t> tids;

protected:
  int send_msg(MessageRef&& m) override {
    if (m->get_type() == CEPH_MSG_OSD_OP) {
      tids.push_back(m->get_tid());
    }
    return 0;
  }
};

} // anonymous namespace

class TestObjecterNotify : public ::testing::Test {
protected:
  static constexpr int osd = 0;
  static constexpr int64_t pool_id = 1;

  boost::asio::io_context ioc;
  MonClient monc{g_ceph_context, ioc};
  std::unique_ptr<Messenger> msgr{
    Messenger::create_client_messenger(g_ceph_context, "client")};
  std::unique_ptr<Objecter> objecter;
  ceph::ref_t<RecordingConnection> con;

  /// how the notify ended
  struct End {
    int r;
    std::string data;
    bool operator==(const End&) const = default;
  };
  std::optional<End> end;
  boost::intrusive_ptr<Objecter::LingerOp> linger;

  /// The user's variable for the version of the object. That of a synchronous
  /// call is on its stack, so when the user has been told that the op is done,
  /// something else may be there
  version_t objver;
  static constexpr version_t something_else = 0xdeadbeef;
  /// the version when the user was told
  std::optional<version_t> told;

  Context *tell_user()
  {
    objver = something_else;
    told.reset();
    return new LambdaContext([this](int) {
      ASSERT_FALSE(told);
      told = std::exchange(objver, something_else);
    });
  }

  void SetUp() override
  {
    start_objecter();
    notify();
  }

  void start_objecter()
  {
    objecter = std::make_unique<Objecter>(g_ceph_context, msgr.get(), &monc, ioc);
    objecter->init();

    OSDMap map;
    uuid_d fsid;
    fsid.generate_random();
    ceph_assert(map.build_simple(g_ceph_context, 1, fsid, 1) == 0);
    map.set_state(osd, CEPH_OSD_EXISTS | CEPH_OSD_UP);
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_REPLICATED;
    pool.size = 1;
    pool.min_size = 1;
    pool.set_pg_num(1);
    pool.set_pgp_num(1);
    OSDMapTestHelpers::add_pool(map, pool_id, pool);
    OSDMapTestHelpers::set_pg_acting(map, pg_t(0, pool_id), {osd});
    objecter->start(&map);

    auto s = new Objecter::OSDSession(g_ceph_context, osd, ioc.get_executor());
    con = ceph::make_ref<RecordingConnection>(osd);
    s->con = con;
    s->con->set_priv(RefCountedPtr{s});
    objecter->osd_sessions[osd] = s;
  }

  /// forget the last watch or notify, and begin a new one
  void new_linger()
  {
    if (linger) {
      objecter->linger_cancel(linger.get());
      linger.reset();
    }
    end.reset();
    linger = objecter->linger_register(object_t("obj"), object_locator_t(pool_id), 0);
  }

  void watch()
  {
    new_linger();
    const auto sent = con->tids.size();
    ObjectOperation op;
    op.watch(linger->get_cookie(), CEPH_OSD_WATCH_OP_WATCH, 30);
    ceph::buffer::list inbl;
    objecter->linger_watch(linger.get(), op, SnapContext(), ceph::real_clock::now(),
                           inbl, tell_user(), &objver);
    poll();
    ASSERT_EQ(sent + 1, con->tids.size());
  }

  void notify()
  {
    new_linger();
    const auto sent = con->tids.size();
    linger->on_notify_finish = boost::asio::bind_executor(
      ioc.get_executor(),
      [this](boost::system::error_code ec, ceph::buffer::list bl) {
        ASSERT_FALSE(end);
        end = End{ceph::from_error_code(ec), bl.to_str()};
      });
    ObjectOperation op;
    ceph::buffer::list payload, inbl;
    op.notify(linger->get_cookie(), 1, 30, payload, &inbl);
    objecter->linger_notify(linger.get(), op, CEPH_NOSNAP, inbl, nullptr,
                            tell_user(), &objver);
    poll();
    ASSERT_EQ(sent + 1, con->tids.size());
  }

  void TearDown() override
  {
    objecter->linger_cancel(linger.get());
    linger.reset();
    objecter->shutdown();
    objecter.reset();
  }

  void poll()
  {
    ioc.restart();
    ioc.poll();
  }

  /// The reply to the last op, with the version of the object, and the
  /// notify_id for a notify. The Objecter does the rest of its work in poll()
  void deliver_reply(version_t version, uint64_t notify_id = 0, int result = 0)
  {
    ceph::buffer::list bl;
    if (!linger->is_watch) {
      encode(notify_id, bl);
    }
    auto r = ceph::make_message<MOSDOpReply>();
    r->set_tid(con->tids.back());
    r->set_result(result);
    r->set_op_returns(std::vector<pg_log_op_return_item_t>(1));
    r->set_reply_versions(eversion_t(), version);
    r->set_data(bl);
    r->set_connection(con);
    objecter->ms_fast_dispatch2(r);
  }

  /// the reply to the last notify op: it has this notify_id
  void reply(uint64_t notify_id)
  {
    deliver_reply(1, notify_id);
    poll();
    ASSERT_EQ(notify_id, linger->notify_id);
  }

  /// A new map makes the Objecter send the op again, as it also does when the
  /// connection breaks
  void send_again()
  {
    const auto sent = con->tids.size();
    const auto [epoch, fsid, old_pool] = objecter->with_osdmap([](const OSDMap& o) {
      return std::make_tuple(o.get_epoch(), o.get_fsid(), *o.get_pg_pool(pool_id));
    });
    OSDMap::Incremental inc(epoch + 1);
    inc.fsid = fsid;
    inc.new_pools[pool_id] = old_pool;
    inc.new_pools[pool_id].set_last_force_op_resend(epoch + 1);
    auto m = ceph::make_message<MOSDMap>(monc.get_fsid(),
                                         CEPH_FEATURES_SUPPORTED_DEFAULT);
    inc.encode(m->incremental_maps[inc.epoch],
               CEPH_FEATURES_SUPPORTED_DEFAULT | CEPH_FEATURE_RESERVED);
    objecter->handle_osd_map(m.get());
    ASSERT_EQ(sent + 1, con->tids.size());
  }

  /// the OSD has the answers of all watchers, or has given up
  void complete(uint64_t notify_id, const std::string& data, int r = 0,
                std::optional<uint64_t> cookie = std::nullopt)
  {
    auto m = ceph::make_message<MWatchNotify>(
      cookie.value_or(linger->get_cookie()), 0, notify_id,
      CEPH_WATCH_EVENT_NOTIFY_COMPLETE, ceph::buffer::list());
    ceph::buffer::list bl;
    bl.append(data);
    m->set_data(bl);
    m->return_code = r;
    m->set_connection(con);
    objecter->ms_fast_dispatch2(m);
    poll();
  }
};

TEST_F(TestObjecterNotify, CompleteAfterReply)
{
  reply(12);
  EXPECT_FALSE(end);
  // of another notify
  complete(11, "others");
  EXPECT_FALSE(end);
  complete(12, "acks");
  EXPECT_EQ((End{0, "acks"}), end);
  // only once
  complete(12, "again");
  EXPECT_EQ((End{0, "acks"}), end);
}

// With nobody to wait for, the OSD completes the notify before it replies
TEST_F(TestObjecterNotify, CompleteBeforeReply)
{
  complete(12, "nobody");
  reply(12);
  EXPECT_EQ((End{0, "nobody"}), end);
}

TEST_F(TestObjecterNotify, TimeoutBeforeReply)
{
  complete(12, "missed", -ETIMEDOUT);
  reply(12);
  EXPECT_EQ((End{-ETIMEDOUT, "missed"}), end);
}

// A notify is sent again when its connection is reset. The OSD may then
// complete it twice, and the second message may come when a new notify waits.
TEST_F(TestObjecterNotify, CompleteOfAnEarlierNotify)
{
  // the memory of the old one is likely to be used again
  for (uint64_t id = 11; id < 20; ++id) {
    SCOPED_TRACE(id);
    const auto earlier = linger->get_cookie();
    reply(id);
    complete(id, "acks of the earlier one");
    EXPECT_EQ((End{0, "acks of the earlier one"}), end);
    notify();
    complete(id, "acks of the earlier one", 0, earlier);
    EXPECT_FALSE(end);
    EXPECT_NE(earlier, linger->get_cookie());
  }
  reply(20);
  EXPECT_FALSE(end);
  complete(20, "acks");
  EXPECT_EQ((End{0, "acks"}), end);
}

// Users such as librbd find their own watcher in the list of an object by the
// cookie, so another client should not have the same one
TEST_F(TestObjecterNotify, CookieIsNotThatOfAnotherClient)
{
  std::set<uint64_t> cookies{linger->get_cookie()};
  for (int i = 0; i < 10; ++i) {
    TearDown();
    SetUp();
    EXPECT_TRUE(cookies.insert(linger->get_cookie()).second);
  }
}

TEST_F(TestObjecterNotify, Version)
{
  deliver_reply(7, 12);
  poll();
  EXPECT_EQ(7u, told);

  watch();
  deliver_reply(8);
  poll();
  EXPECT_EQ(8u, told);
}

// The OSD sets the version for an object that does not exist, too
TEST_F(TestObjecterNotify, VersionInErrorReply)
{
  watch();
  deliver_reply(7, 0, -ENOENT);
  poll();
  EXPECT_EQ(7u, told);
}

// For example after rados_osd_op_timeout
TEST_F(TestObjecterNotify, VersionWithoutAReply)
{
  objecter->op_cancel(con->tids.back(), -ETIMEDOUT);
  poll();
  EXPECT_EQ(0u, told);

  watch();
  objecter->op_cancel(con->tids.back(), -ETIMEDOUT);
  poll();
  EXPECT_EQ(0u, told);
}

// Nobody has answered the first op, so the version comes from the second one
TEST_F(TestObjecterNotify, VersionWhenSentAgain)
{
  send_again();
  poll();
  EXPECT_FALSE(told);
  deliver_reply(7, 12);
  poll();
  EXPECT_EQ(7u, told);

  watch();
  send_again();
  poll();
  EXPECT_FALSE(told);
  deliver_reply(8);
  poll();
  EXPECT_EQ(8u, told);
}

// The Objecter does not finish its work on a reply at once. When the op is
// sent again before that, there is a second reply, after the user was told
TEST_F(TestObjecterNotify, NoVersionAfterTheUserWasTold)
{
  deliver_reply(7, 12);
  send_again();
  poll();
  EXPECT_EQ(7u, told);
  deliver_reply(9, 13);
  poll();
  EXPECT_EQ(something_else, objver);

  watch();
  deliver_reply(8);
  send_again();
  poll();
  EXPECT_EQ(8u, told);
  deliver_reply(9);
  poll();
  EXPECT_EQ(something_else, objver);
}
