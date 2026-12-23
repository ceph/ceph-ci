// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Reads that name a shard of an EC pool that is not the primary.
 *
 * Such a shard serves only direct reads, of data that it has itself. It answers
 * -EAGAIN to all others, so that the client sends them to the primary. These
 * tests make the messages themselves, to choose the shard and the flags.
 *
 * They expect that the PG stays as it is, and that no connection is lost. So
 * run them in a cluster of their own, see
 * qa/standalone/erasure-code/test-erasure-direct-read.sh.
 */

#include <chrono>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "gtest/gtest.h"

#include "common/async/blocked_completion.h"
#include "common/async/context_pool.h"
#include "common/ceph_mutex.h"
#include "global/global_context.h"
#include "include/ceph_features.h"
#include "include/rados/librados.hpp"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "mon/MonClient.h"
#include "msg/Dispatcher.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"
#include "osdc/Objecter.h"
#include "test/librados/crimson_utils.h"
#include "test/librados/test_cxx.h"
#include "test/librados/test_pool_types.h"

using namespace std::chrono_literals;
using ceph::test::PoolType;

namespace {

/// A client that sends an op to the shard that the caller names
class ShardClient : public Dispatcher {
  ceph::async::io_context_pool poolctx;
  std::unique_ptr<MonClient> monc;
  std::unique_ptr<Messenger> msgr;
  std::unique_ptr<Objecter> objecter; ///< only keeps the OSD map
  bool started = false;

  ceph::mutex lock = ceph::make_mutex("ShardClient::lock");
  ceph::condition_variable cond;
  ceph_tid_t last_tid = 0;
  ConnectionRef con; ///< to the OSD of the op that is in progress
  ceph::ref_t<MOSDOpReply> reply;
  bool was_reset = false;

  void handle_reset(Connection *c) {
    std::lock_guard l{lock};
    if (c == con.get()) {
      was_reset = true;
      cond.notify_all();
    }
  }

public:
  ShardClient() : Dispatcher(g_ceph_context) {}
  ~ShardClient() override { shutdown(); }

  int init() {
    monc = std::make_unique<MonClient>(cct, poolctx);
    msgr.reset(Messenger::create_client_messenger(cct, "shardclient"));
    msgr->set_default_policy(
      Messenger::Policy::lossy_client(CEPH_FEATURE_OSDREPLYMUX));
    objecter = std::make_unique<Objecter>(cct, msgr.get(), monc.get(), poolctx);

    if (int r = monc->build_initial_monmap(); r < 0) {
      return r;
    }
    poolctx.start(1);
    objecter->set_client_incarnation(0);
    objecter->init();
    // before the Objecter, which knows nothing of these ops
    msgr->add_dispatcher_head(this);
    msgr->add_dispatcher_tail(objecter.get());
    msgr->start();
    started = true;

    monc->set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD);
    monc->set_messenger(msgr.get());
    if (int r = monc->init(); r < 0) {
      return r;
    }
    if (int r = monc->authenticate(60); r < 0) {
      return r;
    }
    msgr->set_myname(entity_name_t::CLIENT(monc->get_global_id()));
    objecter->start();
    objecter->wait_for_osd_map();
    return 0;
  }

  void shutdown() {
    if (!started) {
      return;
    }
    started = false;
    objecter->shutdown();
    monc->shutdown();
    msgr->shutdown();
    msgr->wait();
    poolctx.finish();
    con.reset();
  }

  void wait_for_latest_osdmap() {
    boost::system::error_code ec;
    objecter->wait_for_latest_osdmap(ceph::async::use_blocked[ec]);
    ASSERT_FALSE(ec) << ec.message();
  }

  template<typename Callback>
  decltype(auto) with_osdmap(Callback&& cb) {
    return objecter->with_osdmap(std::forward<Callback>(cb));
  }

  /**
   * Send ops for an object to a shard of its PG, and wait for the reply.
   *
   * @return the result, -ECONNRESET if the connection was lost, or -ETIMEDOUT
   *         if there was no reply
   */
  int operate(int64_t pool, const std::string& oid, shard_id_t shard,
              int flags, const std::vector<OSDOp>& ops,
              std::vector<OSDOp> *out_ops = nullptr,
              snapid_t snap = CEPH_NOSNAP) {
    ceph::ref_t<MOSDOp> m;
    entity_addrvec_t addrs;
    std::unique_lock l{lock};
    const ceph_tid_t tid = ++last_tid;
    l.unlock();
    int r = with_osdmap([&](const OSDMap& osdmap) {
      const pg_t raw_pg = osdmap.object_locator_to_pg(
        object_t(oid), object_locator_t(pool));
      const pg_t pg = osdmap.raw_pg_to_pg(raw_pg);
      std::vector<int> acting;
      osdmap.pg_to_acting_osds(pg, acting);
      const int osd = acting.at(static_cast<int>(shard));
      if (!osdmap.is_up(osd)) {
        return -ENXIO;
      }
      addrs = osdmap.get_addrs(osd);
      spg_t spgid(pg, shard);
      m = ceph::make_message<MOSDOp>(
        0, tid,
        hobject_t(object_t(oid), "", snap, raw_pg.ps(), pool, ""),
        spgid, osdmap.get_epoch(),
        flags | CEPH_OSD_FLAG_READ | CEPH_OSD_FLAG_ONDISK |
          CEPH_OSD_FLAG_KNOWN_REDIR | CEPH_OSD_FLAG_SUPPORTSPOOLEIO,
        CEPH_FEATURES_SUPPORTED_DEFAULT);
      return 0;
    });
    if (r < 0) {
      return r;
    }
    m->set_snapid(snap);
    m->set_retry_attempt(0);
    m->ops = ops;

    // under the lock, so that handle_reset() finds con set
    l.lock();
    con = msgr->connect_to_osd(addrs);
    ConnectionRef c = con;
    reply.reset();
    was_reset = false;
    l.unlock();
    c->send_message2(std::move(m));

    l.lock();
    if (!cond.wait_for(l, 60s, [this] { return reply || was_reset; })) {
      return -ETIMEDOUT;
    }
    if (!reply) {
      return -ECONNRESET;
    }
    if (out_ops) {
      out_ops->resize(ops.size());
      if (reply->get_result() >= 0) {
        reply->claim_ops(*out_ops);
      }
    }
    return reply->get_result();
  }

  bool ms_can_fast_dispatch_any() const override { return true; }
  bool ms_can_fast_dispatch(const Message *m) const override {
    return m->get_type() == CEPH_MSG_OSD_OPREPLY;
  }
  void ms_fast_dispatch2(const MessageRef& m) override {
    std::lock_guard l{lock};
    if (m->get_tid() == last_tid) {
      reply = ceph::ref_cast<MOSDOpReply>(m);
      cond.notify_all();
    }
  }
  dispatch_result_t ms_dispatch2(const MessageRef&) override {
    return UNHANDLED();
  }
  bool ms_handle_reset(Connection *c) override {
    handle_reset(c);
    return false;
  }
  void ms_handle_remote_reset(Connection *c) override { handle_reset(c); }
  bool ms_handle_refused(Connection *c) override {
    handle_reset(c);
    return false;
  }
};

OSDOp extent_op(int code, uint64_t off, uint64_t len)
{
  OSDOp o;
  o.op.op = code;
  o.op.extent.offset = off;
  o.op.extent.length = len;
  return o;
}

OSDOp checksum_op(uint64_t off, uint64_t len)
{
  OSDOp o;
  o.op.op = CEPH_OSD_OP_CHECKSUM;
  o.op.checksum.type = CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C;
  o.op.checksum.offset = off;
  o.op.checksum.length = len;
  o.op.checksum.chunk_size = 0;
  encode(uint32_t(-1), o.indata);
  return o;
}

OSDOp cmpext_op(uint64_t off, const bufferlist& bl)
{
  OSDOp o = extent_op(CEPH_OSD_OP_CMPEXT, off, bl.length());
  o.indata = bl;
  return o;
}

OSDOp getxattr_op(const std::string& name)
{
  OSDOp o;
  o.op.op = CEPH_OSD_OP_GETXATTR;
  o.op.xattr.name_len = name.size();
  o.indata.append(name);
  return o;
}

OSDOp omap_get_keys_op()
{
  OSDOp o;
  o.op.op = CEPH_OSD_OP_OMAPGETKEYS;
  encode(std::string(), o.indata);
  encode(uint64_t(10), o.indata);
  return o;
}

OSDOp copy_get_op()
{
  OSDOp o;
  o.op.op = CEPH_OSD_OP_COPY_GET;
  encode(object_copy_cursor_t(), o.indata);
  encode(uint64_t(1 << 20), o.indata);
  return o;
}

OSDOp simple_op(int code)
{
  OSDOp o;
  o.op.op = code;
  return o;
}

// a call of a class method that is registered as a read
OSDOp call_op()
{
  const std::string cls = "hello", method = "say_hello";
  OSDOp o;
  o.op.op = CEPH_OSD_OP_CALL;
  o.op.cls.class_len = cls.size();
  o.op.cls.method_len = method.size();
  o.op.cls.indata_len = 0;
  o.indata.append(cls);
  o.indata.append(method);
  return o;
}

bufferlist pattern(uint64_t len)
{
  std::string s(len, 0);
  for (uint64_t i = 0; i < len; i++) {
    s[i] = static_cast<char>((i * 131) % 251);
  }
  bufferlist bl;
  bl.append(s);
  return bl;
}

} // anonymous namespace

class LibRadosECShardRead : public ::testing::TestWithParam<PoolType> {
protected:
  static librados::Rados s_cluster;
  static std::unique_ptr<ShardClient> s_client;

  const std::string oid = "foo";
  std::string pool_name;
  int64_t pool = -1;
  librados::IoCtx ioctx;
  uint64_t chunk_size = 0;
  int k = 0;
  bufferlist data; ///< two stripes, the contents of the object
  shard_id_t primary = shard_id_t::NO_SHARD;
  std::vector<shard_id_t> others; ///< the shards that are not the primary

  static void SetUpTestSuite() {
    if (is_crimson_cluster()) {
      return;
    }
    ASSERT_EQ("", connect_cluster_pp(s_cluster));
    // fail and do not wait for ever if the PG is not active
    ASSERT_EQ(0, s_cluster.conf_set("rados_osd_op_timeout", "60"));
    s_client = std::make_unique<ShardClient>();
    ASSERT_EQ(0, s_client->init());
  }

  static void TearDownTestSuite() {
    s_client.reset();
    s_cluster.shutdown();
  }

  void SetUp() override {
    SKIP_IF_CRIMSON();
    pool_name = get_temp_pool_name("ec-shard-read-");
    ASSERT_EQ("", create_pool_by_type(pool_name, s_cluster, GetParam()));
    ASSERT_EQ(0, s_cluster.ioctx_create(pool_name.c_str(), ioctx));
    pool = ioctx.get_id();
    s_client->wait_for_latest_osdmap();
    s_client->with_osdmap([this](const OSDMap& osdmap) {
      const pg_pool_t *pi = osdmap.get_pg_pool(pool);
      ASSERT_TRUE(pi);
      k = pi->get_ec_data_shard_count();
      chunk_size = pi->get_stripe_width() / k;
    });

    data = pattern(2 * k * chunk_size);
    librados::ObjectWriteOperation write;
    write.write_full(data);
    bufferlist xattr;
    xattr.append("value");
    write.setxattr("key", xattr);
    ASSERT_EQ(0, ioctx.operate(oid, &write));

    // A shard sends every read back until it knows that all shards have the
    // last write of the object. The next write of the PG tells it.
    uint32_t hash = 0, other_hash = 0;
    ASSERT_EQ(0, ioctx.get_object_pg_hash_position2(oid, &hash));
    std::string other = "other";
    while (true) {
      ASSERT_EQ(0, ioctx.get_object_pg_hash_position2(other, &other_hash));
      if (hash == other_hash) {
        break;
      }
      other += ".";
    }
    ASSERT_EQ(0, ioctx.write_full(other, data));

    s_client->wait_for_latest_osdmap();
    s_client->with_osdmap([this](const OSDMap& osdmap) {
      const pg_t pg = osdmap.raw_pg_to_pg(osdmap.object_locator_to_pg(
        object_t(oid), object_locator_t(pool)));
      spg_t spgid;
      ASSERT_TRUE(osdmap.get_primary_shard(pg, &spgid));
      primary = spgid.shard;
      std::vector<int> acting;
      osdmap.pg_to_acting_osds(pg, acting);
      for (int i = 0; i < std::ssize(acting); i++) {
        if (shard_id_t(i) != primary && osdmap.is_up(acting[i])) {
          others.push_back(shard_id_t(i));
        }
      }
    });
    ASSERT_FALSE(others.empty());

    if (GetParam() == PoolType::FAST_EC) {
      // A shard also sends every read back until it has a lease from the
      // primary. In a new PG that can take a few seconds.
      for (const auto shard : others) {
        int r = -EAGAIN;
        for (int i = 0; i < 60 && r == -EAGAIN; i++) {
          if (i > 0) {
            sleep(1);
          }
          r = operate(shard, CEPH_OSD_FLAG_EC_DIRECT_READ,
                      {simple_op(CEPH_OSD_OP_GET_INTERNAL_VERSIONS_V2)});
        }
        ASSERT_LE(0, r) << "shard " << shard << " serves no direct read";
      }
    }
  }

  void TearDown() override {
    if (pool < 0) {
      return;
    }
    if (!HasFatalFailure()) {
      // the object is still good
      bufferlist bl;
      EXPECT_EQ(static_cast<int>(data.length()),
                ioctx.read(oid, bl, data.length(), 0));
      EXPECT_TRUE(bl.contents_equal(data));
    }
    ioctx.close();
    EXPECT_EQ(0, destroy_pool_by_type(pool_name, s_cluster, GetParam()));
  }

  bufferlist part_of_data(uint64_t off, uint64_t len) const {
    bufferlist bl;
    bl.substr_of(data, off, len);
    return bl;
  }

  int operate(shard_id_t shard, int flags, const std::vector<OSDOp>& ops,
              std::vector<OSDOp> *out_ops = nullptr,
              snapid_t snap = CEPH_NOSNAP) {
    return s_client->operate(pool, oid, shard, flags, ops, out_ops, snap);
  }

  /// the reads that only the primary can serve
  std::vector<std::pair<std::string, OSDOp>> primary_reads() const {
    const uint64_t len = data.length();
    return {
      {"read of a chunk", extent_op(CEPH_OSD_OP_READ, 0, chunk_size)},
      {"read", extent_op(CEPH_OSD_OP_READ, 0, len)},
      {"sync read", extent_op(CEPH_OSD_OP_SYNC_READ, 0, len)},
      {"sparse read", extent_op(CEPH_OSD_OP_SPARSE_READ, 0, len)},
      {"checksum", checksum_op(0, len)},
      {"cmpext", cmpext_op(0, data)},
      {"copy get", copy_get_op()},
      {"call", call_op()},
      {"stat", simple_op(CEPH_OSD_OP_STAT)},
      {"getxattr", getxattr_op("key")},
      {"omap get keys", omap_get_keys_op()},
    };
  }
};

librados::Rados LibRadosECShardRead::s_cluster;
std::unique_ptr<ShardClient> LibRadosECShardRead::s_client;

// A balanced or localized read that is not a direct read needs more shards
// than the one that it was sent to.
TEST_P(LibRadosECShardRead, PlainReadIsSentBack) {
  for (const auto shard : others) {
    for (const int flag : {CEPH_OSD_FLAG_BALANCE_READS,
                           CEPH_OSD_FLAG_LOCALIZE_READS}) {
      for (const auto& [name, op] : primary_reads()) {
        ASSERT_EQ(-EAGAIN, operate(shard, flag, {op}))
          << name << " to shard " << shard << " flag 0x" << std::hex << flag;
      }
    }
  }
}

// The primary serves the same reads, whatever the flags are.
TEST_P(LibRadosECShardRead, PrimaryServesPlainRead) {
  for (const int flag : {0, int(CEPH_OSD_FLAG_BALANCE_READS),
                         int(CEPH_OSD_FLAG_LOCALIZE_READS)}) {
    std::vector<OSDOp> out;
    ASSERT_LE(0, operate(primary, flag,
                         {extent_op(CEPH_OSD_OP_READ, 0, data.length()),
                          checksum_op(0, data.length())}, &out));
    EXPECT_TRUE(out[0].outdata.contents_equal(data));
    EXPECT_LT(0u, out[1].outdata.length());
  }
}

// A direct read of the data of a shard is served by that shard, also with an op
// for the version of the data. With any other op it is sent back.
TEST_P(LibRadosECShardRead, DirectRead) {
  if (GetParam() != PoolType::FAST_EC) {
    GTEST_SKIP() << "only optimized EC pools have direct reads";
  }
  int served = 0;
  for (const auto shard : others) {
    const int raw_shard = s_client->with_osdmap([&](const OSDMap& osdmap) {
      const pg_pool_t *pi = osdmap.get_pg_pool(pool);
      for (int raw = 0; raw < k; raw++) {
        if (pi->get_shard(raw_shard_id_t(raw)) == shard) {
          return raw;
        }
      }
      return -1; // it has only parity
    });
    if (raw_shard < 0) {
      continue;
    }
    const uint64_t off = raw_shard * chunk_size;
    const bufferlist chunk = part_of_data(off, chunk_size);
    const OSDOp read = extent_op(CEPH_OSD_OP_READ, off, chunk_size);

    std::vector<OSDOp> out;
    ASSERT_LE(0, operate(shard, CEPH_OSD_FLAG_EC_DIRECT_READ, {read}, &out));
    EXPECT_TRUE(out[0].outdata.contents_equal(chunk));
    ASSERT_LE(0, operate(shard, CEPH_OSD_FLAG_EC_DIRECT_READ,
                         {extent_op(CEPH_OSD_OP_SPARSE_READ, off, chunk_size)}));
    for (const int code : {CEPH_OSD_OP_GET_INTERNAL_VERSIONS,
                           CEPH_OSD_OP_GET_INTERNAL_VERSIONS_V2}) {
      ASSERT_LE(0, operate(shard, CEPH_OSD_FLAG_EC_DIRECT_READ,
                           {read, simple_op(code)}));
    }

    const std::vector<std::pair<std::string, OSDOp>> sent_back = {
      {"sync read", extent_op(CEPH_OSD_OP_SYNC_READ, off, chunk_size)},
      {"checksum", checksum_op(off, chunk_size)},
      {"cmpext", cmpext_op(off, chunk)},
      {"copy get", copy_get_op()},
      {"call", call_op()},
      {"stat", simple_op(CEPH_OSD_OP_STAT)},
      {"getxattr", getxattr_op("key")},
    };
    for (const auto& [name, op] : sent_back) {
      ASSERT_EQ(-EAGAIN, operate(shard, CEPH_OSD_FLAG_EC_DIRECT_READ,
                                 {read, op})) << name;
    }
    ASSERT_EQ(-EAGAIN, operate(shard, CEPH_OSD_FLAG_EC_DIRECT_READ,
                               {simple_op(CEPH_OSD_OP_LIST_SNAPS)}, nullptr,
                               CEPH_SNAPDIR));
    served++;
  }
  // there is at least one data shard that is not the primary
  EXPECT_LT(0, served);
}

INSTANTIATE_TEST_SUITE_P(
  LibRadosECShardReadTests, LibRadosECShardRead,
  ::testing::Values(PoolType::FAST_EC, PoolType::LEGACY_EC),
  [](const ::testing::TestParamInfo<PoolType>& info) {
    return ceph::test::pool_type_name(info.param);
  });
