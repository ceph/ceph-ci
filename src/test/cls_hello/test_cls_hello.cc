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

#include "cls/hello/cls_hello_ops.h"
#include "include/rados/librados.hpp"
#include "include/encoding.h"
#include "test/librados/crimson_utils.h"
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

TEST_P(TestClsHello, BadMethodsFailOK) {
  SKIP_IF_CRIMSON();

  bufferlist in, out, data;
  data.append("data");
  ASSERT_EQ(0, ioctx.write_full("myobject", data));

  // Nothing was written: FAILOK applies, and the next op is done
  {
    bufferlist attr;
    attr.append("value");
    int rval = 0;
    ObjectWriteOperation op;
    op.exec(method::bad_reader, in, &out, &rval);
    op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    op.setxattr("attr", attr);
    ASSERT_EQ(0, ioctx.operate("myobject", &op));
    ASSERT_EQ(5, ioctx.getxattr("myobject", "attr", out));
  }

  // A write that the flags of the method do not allow is an error even with
  // FAILOK, and the object does not change
  {
    in.append("other data");
    int rval = 0;
    ObjectReadOperation op;
    op.exec(method::bad_writer, in, &out, &rval);
    op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    bufferlist reply;
    ASSERT_EQ(-EIO, ioctx.operate("myobject", &op, &reply));
    bufferlist got;
    ASSERT_EQ(int(data.length()), ioctx.read("myobject", got, 100, 0));
    ASSERT_TRUE(got.contents_equal(data));
  }

  // The same behind another write, which is not done either
  {
    bufferlist attr;
    attr.append("value");
    int rval = 0;
    ObjectWriteOperation op;
    op.setxattr("other", attr);
    op.exec(method::bad_writer, in, &out, &rval);
    op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    ASSERT_EQ(-EIO, ioctx.operate("myobject", &op));
    bufferlist got;
    ASSERT_EQ(-ENODATA, ioctx.getxattr("myobject", "other", got));
    ASSERT_EQ(int(data.length()), ioctx.read("myobject", got, 100, 0));
    ASSERT_TRUE(got.contents_equal(data));
  }
}

// The op of a method that throws fails with EIO, what the method has changed is
// dropped, and the OSD goes on. The error in the cluster log is expected (see
// log-ignorelist in rados_cls_all.yaml).
TEST_P(TestClsHello, BadMethodThrows) {
  SKIP_IF_CRIMSON();

  bufferlist data, attr;
  data.append("data");
  attr.append("value");
  ASSERT_EQ(0, ioctx.write_full("myobject", data));

  for (const bool changed : {false, true}) {
    for (const bool failok : {false, true}) {
      SCOPED_TRACE(testing::Message() << "changed " << changed
                   << " failok " << failok);
      bufferlist in, out;
      if (changed) {
        in = attr;
      }
      int rval = 0;
      ObjectWriteOperation op;
      op.exec(method::bad_decoder, in, &out, &rval);
      if (failok) {
        op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
      }
      op.setxattr("next_op", attr);

      // FAILOK applies only if there is nothing to drop
      const bool ok = failok && !changed;
      bufferlist value, got;
      ASSERT_EQ(ok ? 0 : -EIO, ioctx.operate("myobject", &op));
      ASSERT_EQ(ok ? int(attr.length()) : -ENODATA,
                ioctx.getxattr("myobject", "next_op", value));
      if (ok) {
        ASSERT_EQ(0, ioctx.rmxattr("myobject", "next_op"));
      }
      ASSERT_EQ(-ENODATA, ioctx.getxattr("myobject", "bad_decoder", got));
      ASSERT_EQ(int(data.length()), ioctx.read("myobject", got, 100, 0));
      ASSERT_TRUE(got.contents_equal(data));
    }
  }

  // the same method, with an object that it can decode
  data.clear();
  encode("data", data);
  ASSERT_EQ(0, ioctx.write_full("myobject", data));
  ObjectWriteOperation op;
  op.exec(method::bad_decoder, attr);
  ASSERT_EQ(0, ioctx.operate("myobject", &op));
  bufferlist value;
  ASSERT_EQ(int(attr.length()), ioctx.getxattr("myobject", "bad_decoder", value));
}

// FAILOK is about the error of its own op, not about that of another one
TEST_P(TestClsHello, FailOKOfAnotherOp) {
  bufferlist in, out, attr;
  ASSERT_EQ(0, ioctx.write_full("myobject", in));

  attr.append("value");
  int rval = 0;
  ObjectWriteOperation op;
  op.exec(method::bad_reader, in, &out, &rval);
  op.setxattr("attr", attr);
  op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
  ASSERT_EQ(-EIO, ioctx.operate("myobject", &op));
  ASSERT_EQ(-ENODATA, ioctx.getxattr("myobject", "attr", out));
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
