// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <iostream>
#include <errno.h>
#include <string>
#include <thread>

#include <fmt/format.h>

#include "cls/hello/cls_hello_ops.h"
#include "common/ceph_json.h"
#include "common/json/OSDStructures.h"
#include "crush/crush.h"
#include "include/rados/librados.hpp"
#include "include/encoding.h"
#include "include/scope_guard.h"
#include "test/librados/test_cxx.h"
#include "test/librados/test_pool_types.h"
#include "gtest/gtest.h"
#include "json_spirit/json_spirit.h"

using namespace librados;
using namespace cls::hello;
using ceph::test::PoolType;
using ceph::test::pool_type_name;
using ceph::test::create_pool_by_type;
using ceph::test::destroy_pool_by_type;

static std::string _get_required_osd_release(Rados& rados)
{
  std::string cmd = std::string("{\"prefix\": \"osd dump\",\"format\":\"json\"}");
  bufferlist outbl;
  int r = rados.mon_command(std::move(cmd), {}, &outbl, NULL);
  ceph_assert(r >= 0);
  std::string outstr(outbl.c_str(), outbl.length());
  json_spirit::Value v;
  if (!json_spirit::read(outstr, v)) {
    std::cerr <<" unable to parse json " << outstr << std::endl;
    return "";
  }

  json_spirit::Object& o = v.get_obj();
  for (json_spirit::Object::size_type i=0; i<o.size(); i++) {
    json_spirit::Pair& p = o[i];
    if (p.name_ == "require_osd_release") {
      std::cout << "require_osd_release = " << p.value_.get_str() << std::endl;
      return p.value_.get_str();
    }
  }
  std::cerr << "didn't find require_osd_release in " << outstr << std::endl;
  return "";
}

class TestClsHello : public ceph::test::ClsTestFixture {
  // Inherits: rados, ioctx, pool_name, pool_type, SetUp(), TearDown()
};

TEST_P(TestClsHello, SayHello) {
  bufferlist in, out;
  ASSERT_EQ(-ENOENT, ioctx.exec("myobject", method::say_hello, in, out));
  ASSERT_EQ(0, ioctx.write_full("myobject", in));
  ASSERT_EQ(0, ioctx.exec("myobject", method::say_hello, in, out));
  ASSERT_EQ(std::string("Hello, world!"), std::string(out.c_str(), out.length()));

  out.clear();
  in.append("Tester");
  ASSERT_EQ(0, ioctx.exec("myobject", method::say_hello, in, out));
  ASSERT_EQ(std::string("Hello, Tester!"), std::string(out.c_str(), out.length()));

  out.clear();
  in.clear();
  char buf[4096];
  memset(buf, 1, sizeof(buf));
  in.append(buf, sizeof(buf));
  ASSERT_EQ(-EINVAL, ioctx.exec("myobject", method::say_hello, in, out));
}

TEST_P(TestClsHello, RecordHello) {
  bufferlist in, out;
  {
    ObjectWriteOperation write_operation;
    int rval;
    write_operation.exec(method::record_hello, in, &out, &rval);
    ASSERT_EQ(0, ioctx.operate("myobject", &write_operation));
    ASSERT_EQ(0, rval);
  }
  {
    ObjectWriteOperation write_operation;
    int rval;
    write_operation.exec(method::record_hello, in, &out, &rval);
    ASSERT_EQ(-EEXIST, ioctx.operate("myobject", &write_operation));
    ASSERT_EQ(-EEXIST, rval);
  }

  in.append("Tester");
  {
    ObjectWriteOperation write_operation;
    int rval;
    write_operation.exec(method::record_hello, in, &out, &rval);
    ASSERT_EQ(0, ioctx.operate("myobject2", &write_operation));
    ASSERT_EQ(0, rval);
  }

  {
    ObjectWriteOperation write_operation;
    int rval;
    write_operation.exec(method::record_hello, in, &out, &rval);
    ASSERT_EQ(-EEXIST, ioctx.operate("myobject2", &write_operation));
    ASSERT_EQ(-EEXIST, rval);
    ASSERT_EQ(0u, out.length());
  }

  in.clear();
  out.clear();
  ASSERT_EQ(0, ioctx.exec("myobject", method::replay, in, out));
  ASSERT_EQ(std::string("Hello, world!"), std::string(out.c_str(), out.length()));
  out.clear();
  ASSERT_EQ(0, ioctx.exec("myobject2", method::replay, in, out));
  ASSERT_EQ(std::string("Hello, Tester!"), std::string(out.c_str(), out.length()));
}

TEST_P(TestClsHello, WriteReturnData) {
  // skip test if not yet mimic
  if (_get_required_osd_release(rados) < "octopus") {
    std::cout << "cluster is not yet octopus, skipping test" << std::endl;
    return;
  }

  // this will return nothing -- no flag is set
  bufferlist in, out;
  ObjectWriteOperation write_operation;
  int rval;
  write_operation.exec(method::write_return_data, in, &out, &rval);
  ASSERT_EQ(0, ioctx.operate("myobject", &write_operation));
  ASSERT_EQ(42, rval); // Returned by method.
  ASSERT_EQ(std::string(), std::string(out.c_str(), out.length()));

  // this will return an error due to unexpected input.
  // note that we set the RETURNVEC flag here so that we *reliably* get the
  // "too much input data!" return data string.  do it lots of times so we are
  // more likely to resend a request and hit the dup op handling path.
  char buf[4096];
  memset(buf, 1, sizeof(buf));
  for (unsigned i=0; i<1000; ++i) {
    std::cout << i << std::endl;
    in.clear();
    in.append(buf, sizeof(buf));
    int rval;
    ObjectWriteOperation o;
    o.exec(method::write_return_data, in, &out, &rval);
    librados::AioCompletion *completion = rados.aio_create_completion();
    ASSERT_EQ(0, ioctx.aio_operate("foo", completion, &o,
				   librados::OPERATION_RETURNVEC));
    completion->wait_for_complete();
    ASSERT_EQ(-EINVAL, completion->get_return_value());
    ASSERT_EQ(-EINVAL, rval);
    ASSERT_EQ(std::string("too much input data!"), std::string(out.c_str(), out.length()));
  }
  ASSERT_EQ(-ENOENT, ioctx.getxattr("myobject2", "foo", out));

  // this *will* return data due to the RETURNVEC flag
  // using a-sync call
  {
    in.clear();
    out.clear();
    int rval;
    ObjectWriteOperation o;
    o.exec(method::write_return_data, in, &out, &rval);
    librados::AioCompletion *completion = rados.aio_create_completion();
    ASSERT_EQ(0, ioctx.aio_operate("foo", completion, &o,
				 librados::OPERATION_RETURNVEC));
    completion->wait_for_complete();
    ASSERT_EQ(42, completion->get_return_value());
    ASSERT_EQ(42, rval);
    out.hexdump(std::cout);
    ASSERT_EQ("you might see this", std::string(out.c_str(), out.length()));
  }
  // using sync call
  {
    in.clear();
    out.clear();
    int rval;
    ObjectWriteOperation o;
    o.exec(method::write_return_data, in, &out, &rval);
    ASSERT_EQ(42, ioctx.operate("foo", &o,
				 librados::OPERATION_RETURNVEC));
    ASSERT_EQ(42, rval);
    out.hexdump(std::cout);
    ASSERT_EQ("you might see this", std::string(out.c_str(), out.length()));
  }

  // this will overflow because the return data is too big
  {
    in.clear();
    out.clear();
    int rval;
    ObjectWriteOperation o;
    o.exec(method::write_too_much_return_data, in, &out, &rval);
    librados::AioCompletion *completion = rados.aio_create_completion();
    ASSERT_EQ(0, ioctx.aio_operate("foo", completion, &o,
				   librados::OPERATION_RETURNVEC));
    completion->wait_for_complete();
    ASSERT_EQ(-EOVERFLOW, completion->get_return_value());
    ASSERT_EQ(-EOVERFLOW, rval);
    ASSERT_EQ("", std::string(out.c_str(), out.length()));
  }
}

// An EC read goes async and the OSD runs the whole op again when it
// completes. The CALL runs both times.
TEST_P(TestClsHello, SayHelloAfterRead) {
  const std::string content = "data";
  bufferlist data, in, read_out, out;
  data.append(content);
  ASSERT_EQ(0, ioctx.write_full("myobject", data));

  ObjectReadOperation op;
  int read_rval = -1;
  int rval = -1;
  op.read(0, content.size(), &read_out, &read_rval);
  op.exec(method::say_hello, in, &out, &rval);
  ASSERT_EQ(0, ioctx.operate("myobject", &op, nullptr));
  ASSERT_EQ(0, read_rval);
  ASSERT_EQ(0, rval);
  ASSERT_EQ(content, read_out.to_str());
  ASSERT_EQ("Hello, world!", out.to_str());
}

// The command's output, or "error <r>"
static std::string osd_command(Rados& rados, int osd, const std::string& cmd)
{
  bufferlist out;
  int r = rados.osd_command(osd, std::string(cmd), {}, &out, nullptr);
  if (r != 0) {
    return "error " + std::to_string(r);
  }
  std::string s = out.to_str();
  if (!s.empty() && s.back() == '\n') {
    s.pop_back();
  }
  return s;
}

static std::string inject_ec_write_error(Rados& rados, int osd,
                                         const std::string& pool,
                                         const std::string& oid,
                                         int shard, int type)
{
  return osd_command(rados, osd, fmt::format(
    R"({{"prefix": "injectecwriteerr", "pool": "{}", "objname": "{}", )"
    R"("shardid": {}, "type": {}, "when": 0, "duration": 1}})",
    pool, oid, shard, type));
}

static std::string clear_ec_write_error(Rados& rados, int osd,
                                        const std::string& pool,
                                        const std::string& oid,
                                        int shard, int type)
{
  return osd_command(rados, osd, fmt::format(
    R"({{"prefix": "injectecclearwriteerr", "pool": "{}", "objname": "{}", )"
    R"("shardid": {}, "type": {}}})",
    pool, oid, shard, type));
}

static int set_min_size(Rados& rados, const std::string& pool, int min_size)
{
  return rados.mon_command(fmt::format(
    R"({{"prefix": "osd pool set", "pool": "{}", "var": "min_size", "val": "{}"}})",
    pool, min_size), {}, nullptr, nullptr);
}

static int get_min_size(Rados& rados, const std::string& pool)
{
  bufferlist out;
  int r = rados.mon_command(fmt::format(
    R"({{"prefix": "osd pool get", "pool": "{}", "var": "min_size", "format": "json"}})",
    pool), {}, &out, nullptr);
  JSONParser p;
  if (r != 0 || !p.parse(out.c_str(), out.length())) {
    return -1;
  }
  int min_size = -1;
  JSONDecoder::decode_json("min_size", min_size, &p);
  return min_size;
}

static bool osd_map(Rados& rados, const std::string& pool,
                    const std::string& oid,
                    ceph::messaging::osd::OSDMapReply* map)
{
  ceph::messaging::osd::OSDMapRequest request{pool, oid, ""};
  JSONFormatter f;
  encode_json("OSDMapRequest", request, &f);
  std::ostringstream cmd;
  f.flush(cmd);
  bufferlist out;
  JSONParser p;
  if (rados.mon_command(cmd.str(), {}, &out, nullptr) != 0 ||
      !p.parse(out.c_str(), out.length())) {
    return false;
  }
  map->decode_json(&p);
  return true;
}

// The PG's last_update and same_interval_since, or {"", 0}
static std::pair<std::string, epoch_t> pg_info(Rados& rados,
                                               const std::string& pgid)
{
  bufferlist out;
  JSONParser p;
  if (rados.pg_command(pgid.c_str(), fmt::format(
        R"({{"prefix": "pg", "cmd": "query", "pgid": "{}"}})", pgid),
        {}, &out, nullptr) != 0 ||
      !p.parse(out.c_str(), out.length()) || !p.find_obj("info") ||
      !p.find_obj("info")->find_obj("history")) {
    return {"", 0};
  }
  std::string lu;
  epoch_t sis = 0;
  JSONDecoder::decode_json("last_update", lu, p.find_obj("info"));
  JSONDecoder::decode_json("same_interval_since", sis,
                           p.find_obj("info")->find_obj("history"));
  return {lu, sis};
}

// A new interval with the same primary requeues a write that is waiting for
// its commit. An EC PG takes the oldest log, so when only the primary has the
// write's entry the entry is rolled back and the OSD runs the write again
// from the same message. The reply carries the CALL's data once.
TEST_P(TestClsHello, WriteReturnDataAfterRollback) {
  SKIP_IF_CRIMSON();
  if (pool_type != PoolType::FAST_EC) {
    GTEST_SKIP() << "a replicated primary keeps its own log entries";
  }
  // The inject commands take the namespace up to the first '/', and the
  // fixture's namespace holds one
  IoCtx io;
  ASSERT_EQ(0, rados.ioctx_create(pool_name.c_str(), io));
  const int min_size = get_min_size(rados, pool_name);
  ASSERT_LT(0, min_size);
  // Large enough for every shard to get a sub write
  const std::string content(256 * 1024, 'a');

  // OSD thrashing can change the PG's interval before the min_size change
  // does: then try again with another object
  bool forced_rerun = false;
  for (int attempt = 0; attempt < 5 && !forced_rerun; ++attempt) {
    // A PG with a shard missing is no use: there the primary's own commit
    // leaves one commit to come, which sets off the mark down of the
    // primary (below) in the write's first run
    std::string oid;
    ceph::messaging::osd::OSDMapReply map;
    for (int i = 0; i < 100 && oid.empty(); ++i) {
      const std::string name =
        fmt::format("write_return_data_after_rollback.{}.{}", attempt, i);
      if (osd_map(rados, pool_name, name, &map) && map.acting_primary >= 0 &&
          std::ranges::find(map.acting, CRUSH_ITEM_NONE) == map.acting.end()) {
        oid = name;
      }
    }
    if (oid.empty()) {
      GTEST_SKIP() << "no PG of the pool has all its shards up";
    }
    const int primary = map.acting_primary;
    ASSERT_LT(min_size, (int)map.acting.size());
    bufferlist data;
    data.append(content);
    ASSERT_EQ(0, io.write_full(oid, data));

    bufferlist out;
    int rval = -1;
    std::unique_ptr<AioCompletion> c{rados.aio_create_completion()};
    auto restore = make_scope_guard([&] {
      set_min_size(rados, pool_name, min_size);
      for (int shard = 0; shard < (int)map.acting.size(); ++shard) {
        clear_ec_write_error(rados, primary, pool_name, oid, shard, 1);
      }
      clear_ec_write_error(rados, primary, pool_name, oid, 0, 2);
      osd_command(rados, primary,
        R"({"prefix": "config unset", "var": "bluestore_debug_inject_read_err"})");
      io.remove(oid);
    });
    // The commands fail when the primary has gone down
    bool injected = !osd_command(rados, primary,
      R"({"prefix": "config set", "var": "bluestore_debug_inject_read_err", "val": ["true"]})")
      .starts_with("error");
    for (int shard = 0; injected && shard < (int)map.acting.size(); ++shard) {
      injected = map.acting[shard] == primary ||
        inject_ec_write_error(rados, primary, pool_name, oid, shard, 1) ==
          "ok - drop write to shard";
    }
    const std::string before = pg_info(rados, map.pgid).first;
    if (!injected || before.empty()) {
      std::cout << "attempt " << attempt << ": osd." << primary
                << " did not answer" << std::endl;
      continue;
    }

    bufferlist new_data, in;
    new_data.append(content);
    ObjectWriteOperation o;
    o.write_full(new_data);
    o.exec(method::write_return_data, in, &out, &rval);
    ASSERT_EQ(0, io.aio_operate(oid, c.get(), &o, librados::OPERATION_RETURNVEC));

    // The query waits for the PG lock, which the write holds until it has
    // sent its sub writes: a new last_update means the write ran and they
    // were dropped
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    for (std::string after = before;
         (after.empty() || after == before) &&
           std::chrono::steady_clock::now() < deadline;
         after = pg_info(rados, map.pgid).first) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    for (int shard = 0; shard < (int)map.acting.size(); ++shard) {
      clear_ec_write_error(rados, primary, pool_name, oid, shard, 1);
    }
    // A dropped sub write also arms a mark down of the primary, which the
    // commits of the write's second run would set off. It is not there when
    // an interval change ran the write again first, or another OSD ran it.
    forced_rerun = clear_ec_write_error(rados, primary, pool_name, oid, 0, 2) ==
      "ok - 1 inject cleared";
    if (!forced_rerun) {
      std::cout << "attempt " << attempt << ": the PG changed before the "
                << "min_size change did" << std::endl;
    }

    // Thrashing can leave the PG without enough shards for min_size + 1:
    // put min_size back once the PG has its new interval
    const epoch_t sis = pg_info(rados, map.pgid).second;
    bool raised = forced_rerun;
    if (raised) {
      ASSERT_EQ(0, set_min_size(rados, pool_name, min_size + 1));
    }
    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(300);
    while (!c->is_complete()) {
      ASSERT_LT(std::chrono::steady_clock::now(), deadline);
      if (raised && pg_info(rados, map.pgid).second != sis) {
        ASSERT_EQ(0, set_min_size(rados, pool_name, min_size));
        raised = false;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    ASSERT_EQ(42, c->get_return_value());
    ASSERT_EQ(42, rval);
    ASSERT_EQ("you might see this", out.to_str());
  }
  ASSERT_TRUE(forced_rerun) << "every attempt was disturbed";
}

TEST_P(TestClsHello, Loud) {
  bufferlist in, out;
  int rval;
  {
    ObjectWriteOperation write_operation;
    write_operation.exec(method::record_hello, in, &out, &rval);
    ASSERT_EQ(0, ioctx.operate("myobject", &write_operation));
  }
  ASSERT_EQ(0, ioctx.exec("myobject", method::replay, in, out));
  ASSERT_EQ(std::string("Hello, world!"), std::string(out.c_str(), out.length()));

  {
    ObjectWriteOperation write_operation;
    write_operation.exec(method::turn_it_to_11, in, &out, &rval);
    ASSERT_EQ(0, ioctx.operate("myobject", &write_operation));
  }
  ASSERT_EQ(0, ioctx.exec("myobject", method::replay, in, out));
  ASSERT_EQ(std::string("HELLO, WORLD!"), std::string(out.c_str(), out.length()));
}

TEST_P(TestClsHello, BadMethods) {
  bufferlist in, out;

  ASSERT_EQ(0, ioctx.write_full("myobject", in));
  ObjectWriteOperation write_operation;
  int rval;
  write_operation.exec(method::bad_reader, in, &out, &rval);
  ASSERT_EQ(-EIO, ioctx.operate("myobject", &write_operation));
  ASSERT_EQ(-EIO, ioctx.exec("myobject", method::bad_writer, in, out));
}

TEST_P(TestClsHello, Filter) {
  char buf[128];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist obj_content;
  obj_content.append(buf, sizeof(buf));

  std::string target_str = "content";

  // Write xattr bare, no ::encod'ing
  bufferlist target_val;
  target_val.append(target_str);
  bufferlist nontarget_val;
  nontarget_val.append("rhubarb");

  ASSERT_EQ(0, ioctx.write("has_xattr", obj_content, obj_content.length(), 0));
  ASSERT_EQ(0, ioctx.write("has_wrong_xattr", obj_content, obj_content.length(), 0));
  ASSERT_EQ(0, ioctx.write("no_xattr", obj_content, obj_content.length(), 0));

  ASSERT_EQ(0, ioctx.setxattr("has_xattr", "theattr", target_val));
  ASSERT_EQ(0, ioctx.setxattr("has_wrong_xattr", "theattr", nontarget_val));

  bufferlist filter_bl;
  std::string filter_name = "hello.hello";
  encode(filter_name, filter_bl);
  encode("_theattr", filter_bl);
  encode(target_str, filter_bl);

  NObjectIterator iter(ioctx.nobjects_begin(filter_bl));
  bool foundit = false;
  int k = 0;
  while (iter != ioctx.nobjects_end()) {
    foundit = true;
    // We should only see the object that matches the filter
    ASSERT_EQ((*iter).get_oid(), "has_xattr");
    // We should only see it once
    ASSERT_EQ(k, 0);
    ++iter;
    ++k;
  }
  ASSERT_TRUE(foundit);
}

INSTANTIATE_TEST_SUITE_P(
    ,
    TestClsHello,
    ::testing::Values(PoolType::REPLICATED, PoolType::FAST_EC),
    [](const ::testing::TestParamInfo<PoolType>& info) {
      return pool_type_name(info.param);
    }
);
