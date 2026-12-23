// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>
#include <functional>
#include <map>
#include <sstream>
#include <string>
#include <regex>

#include "gtest/gtest.h"

#include "include/err.h"
#include "include/buffer.h"
#include "include/rbd_types.h"
#include "include/rados.h"
#include "include/rados/librados.hpp"
#include "include/scope_guard.h"
#include "include/stringify.h"
#include "common/Checksummer.h"
#include "common/config_proxy.h" // for class ConfigProxy
#include "mds/mdstypes.h"
#include "global/global_context.h"
#include "test/librados/testcase_cxx.h"
#include "test/librados/test_cxx.h"
#include "test/librados/test_pool_types.h"
#include "test/librados/raw_operation.h"
#include "cls/cas/cls_cas_internal.h"
#include "cls/version/cls_version_ops.h"
#include "cls/rbd/cls_rbd_types.h"
#include "erasure-code/consistency/RadosCommands.h"

#include "crimson_utils.h"

using namespace std;
using namespace librados;

typedef RadosTestPP LibRadosMiscPP;
typedef RadosTestECPP LibRadosMiscECPP;

TEST(LibRadosMiscVersion, VersionPP) {
  int major, minor, extra;
  Rados::version(&major, &minor, &extra);
}

TEST_P(LibRadosMiscPP, WaitOSDMapPP) {
  ASSERT_EQ(0, cluster.wait_for_latest_osdmap());
}

TEST_P(LibRadosMiscPP, LongNamePP) {
  bufferlist bl;
  bl.append("content");
  int maxlen = g_conf()->osd_max_object_name_len;
  ASSERT_EQ(0, ioctx.write(string(maxlen/2, 'a').c_str(), bl, bl.length(), 0));
  ASSERT_EQ(0, ioctx.write(string(maxlen-1, 'a').c_str(), bl, bl.length(), 0));
  ASSERT_EQ(0, ioctx.write(string(maxlen, 'a').c_str(), bl, bl.length(), 0));
  ASSERT_EQ(-ENAMETOOLONG, ioctx.write(string(maxlen+1, 'a').c_str(), bl, bl.length(), 0));
  ASSERT_EQ(-ENAMETOOLONG, ioctx.write(string(maxlen*2, 'a').c_str(), bl, bl.length(), 0));
}

TEST_P(LibRadosMiscPP, LongLocatorPP) {
  SKIP_IF_CRIMSON();
  bufferlist bl;
  bl.append("content");
  int maxlen = g_conf()->osd_max_object_name_len;
  ioctx.locator_set_key(
    string((maxlen/2), 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.locator_set_key(
    string(maxlen - 1, 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.locator_set_key(
    string(maxlen, 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.locator_set_key(
    string(maxlen+1, 'a'));
  ASSERT_EQ(
    -ENAMETOOLONG,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.locator_set_key(
    string((maxlen*2), 'a'));
  ASSERT_EQ(
    -ENAMETOOLONG,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
}

TEST_P(LibRadosMiscPP, LongNSpacePP) {
  bufferlist bl;
  bl.append("content");
  int maxlen = g_conf()->osd_max_object_namespace_len;
  ioctx.set_namespace(
    string((maxlen/2), 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.set_namespace(
    string(maxlen - 1, 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.set_namespace(
    string(maxlen, 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.set_namespace(
    string(maxlen+1, 'a'));
  ASSERT_EQ(
    -ENAMETOOLONG,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.set_namespace(
    string((maxlen*2), 'a'));
  ASSERT_EQ(
    -ENAMETOOLONG,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
}

TEST_P(LibRadosMiscPP, LongAttrNamePP) {
  bufferlist bl;
  bl.append("content");
  int maxlen = g_conf()->osd_max_attr_name_len;
  ASSERT_EQ(0, ioctx.setxattr("bigattrobj", string(maxlen/2, 'a').c_str(), bl));
  ASSERT_EQ(0, ioctx.setxattr("bigattrobj", string(maxlen-1, 'a').c_str(), bl));
  ASSERT_EQ(0, ioctx.setxattr("bigattrobj", string(maxlen, 'a').c_str(), bl));
  ASSERT_EQ(-ENAMETOOLONG, ioctx.setxattr("bigattrobj", string(maxlen+1, 'a').c_str(), bl));
  ASSERT_EQ(-ENAMETOOLONG, ioctx.setxattr("bigattrobj", string(maxlen*2, 'a').c_str(), bl));
}

TEST_P(LibRadosMiscPP, ExecPP) {
  bufferlist bl;
  ASSERT_EQ(0, ioctx.write("foo", bl, 0, 0));
  bufferlist bl2, out;
  int r = ioctx.exec("foo", cls::rbd::method::get_all_features, bl2, out);
  ASSERT_EQ(0, r);
  auto iter = out.cbegin();
  uint64_t all_features;
  decode(all_features, iter);
  // make sure *some* features are specified; don't care which ones
  ASSERT_NE(all_features, (unsigned)0);
}

void set_completion_complete(rados_completion_t cb, void *arg)
{
  bool *my_aio_complete = (bool*)arg;
  *my_aio_complete = true;
}

TEST_P(LibRadosMiscPP, BadFlagsPP) {
  unsigned badflags = CEPH_OSD_FLAG_PARALLELEXEC;
  {
    bufferlist bl;
    bl.append("data");
    ASSERT_EQ(0, ioctx.write("badfoo", bl, bl.length(), 0));
  }
  {
    ASSERT_EQ(-EINVAL, ioctx.remove("badfoo", badflags));
  }
}

TEST_P(LibRadosMiscPP, Operate1PP) {
  ObjectWriteOperation o;
  {
    bufferlist bl;
    o.write(0, bl);
  }
  std::string val1("val1");
  {
    bufferlist bl;
    bl.append(val1.c_str(), val1.size() + 1);
    o.setxattr("key1", bl);
    o.omap_clear(); // shouldn't affect attrs!
  }
  ASSERT_EQ(0, ioctx.operate("foo", &o));

  ObjectWriteOperation empty;
  ASSERT_EQ(0, ioctx.operate("foo", &empty));

  {
    bufferlist bl;
    ASSERT_GT(ioctx.getxattr("foo", "key1", bl), 0);
    ASSERT_EQ(0, strcmp(bl.c_str(), val1.c_str()));
  }
  ObjectWriteOperation o2;
  {
    bufferlist bl;
    bl.append(val1);
    o2.cmpxattr("key1", CEPH_OSD_CMPXATTR_OP_EQ, bl);
    o2.rmxattr("key1");
  }
  ASSERT_EQ(-ECANCELED, ioctx.operate("foo", &o2));
  ObjectWriteOperation o3;
  {
    bufferlist bl;
    bl.append(val1);
    o3.cmpxattr("key1", CEPH_OSD_CMPXATTR_OP_EQ, bl);
  }
  ASSERT_EQ(-ECANCELED, ioctx.operate("foo", &o3));
}

TEST_P(LibRadosMiscPP, Operate2PP) {
  ObjectWriteOperation o;
  {
    bufferlist bl;
    bl.append("abcdefg");
    o.write(0, bl);
  }
  std::string val1("val1");
  {
    bufferlist bl;
    bl.append(val1.c_str(), val1.size() + 1);
    o.setxattr("key1", bl);
    o.truncate(0);
  }
  ASSERT_EQ(0, ioctx.operate("foo", &o));
  uint64_t size;
  time_t mtime;
  ASSERT_EQ(0, ioctx.stat("foo", &size, &mtime));
  ASSERT_EQ(0U, size);
}

TEST_P(LibRadosMiscPP, BigObjectPP) {
  bufferlist bl;
  bl.append("abcdefg");
  ASSERT_EQ(0, ioctx.write("foo", bl, bl.length(), 0));

  {
    ObjectWriteOperation o;
    o.truncate(500000000000ull);
    ASSERT_EQ(-EFBIG, ioctx.operate("foo", &o));
  }
  {
    ObjectWriteOperation o;
    o.zero(500000000000ull, 1);
    ASSERT_EQ(-EFBIG, ioctx.operate("foo", &o));
  }
  {
    ObjectWriteOperation o;
    o.zero(1, 500000000000ull);
    ASSERT_EQ(-EFBIG, ioctx.operate("foo", &o));
  }
  {
    ObjectWriteOperation o;
    o.zero(500000000000ull, 500000000000ull);
    ASSERT_EQ(-EFBIG, ioctx.operate("foo", &o));
  }

#ifdef __LP64__
  // this test only works on 64-bit platforms
  ASSERT_EQ(-EFBIG, ioctx.write("foo", bl, bl.length(), 500000000000ull));
#endif
}

TEST_P(LibRadosMiscPP, AioOperatePP) {
  bool my_aio_complete = false;
  AioCompletion *my_completion = cluster.aio_create_completion(
	  (void*)&my_aio_complete, set_completion_complete);
  AioCompletion *my_completion_null = NULL;
  ASSERT_NE(my_completion, my_completion_null);

  ObjectWriteOperation o;
  {
    bufferlist bl;
    o.write(0, bl);
  }
  std::string val1("val1");
  {
    bufferlist bl;
    bl.append(val1.c_str(), val1.size() + 1);
    o.setxattr("key1", bl);
    bufferlist bl2;
    char buf2[1024];
    memset(buf2, 0xdd, sizeof(buf2));
    bl2.append(buf2, sizeof(buf2));
    o.append(bl2);
  }
  ASSERT_EQ(0, ioctx.aio_operate("foo", my_completion, &o));
  ASSERT_EQ(0, my_completion->wait_for_complete_and_cb());
  ASSERT_EQ(my_aio_complete, true);
  my_completion->release();

  uint64_t size;
  time_t mtime;
  ASSERT_EQ(0, ioctx.stat("foo", &size, &mtime));
  ASSERT_EQ(1024U, size);
}

TEST_P(LibRadosMiscPP, AssertExistsPP) {
  char buf[64];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));

  ObjectWriteOperation op;
  op.assert_exists();
  op.write(0, bl);
  ASSERT_EQ(-ENOENT, ioctx.operate("asdffoo", &op));
  ASSERT_EQ(0, ioctx.create("asdffoo", true));
  ASSERT_EQ(0, ioctx.operate("asdffoo", &op));
  ASSERT_EQ(-EEXIST, ioctx.create("asdffoo", true));
}

TEST_P(LibRadosMiscPP, AssertVersionPP) {
  char buf[64];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));

  // Create test object...
  ASSERT_EQ(0, ioctx.create("asdfbar", true));
  // ...then write it again to guarantee that the
  // (unsigned) version must be at least 1 (not 0)
  // since we want to decrement it by 1 later.
  ASSERT_EQ(0, ioctx.write_full("asdfbar", bl));

  uint64_t v = ioctx.get_last_version();
  ObjectWriteOperation op1;
  op1.assert_version(v+1);
  op1.write(0, bl);
  ASSERT_EQ(-EOVERFLOW, ioctx.operate("asdfbar", &op1));
  ObjectWriteOperation op2;
  op2.assert_version(v-1);
  op2.write(0, bl);
  ASSERT_EQ(-ERANGE, ioctx.operate("asdfbar", &op2));
  ObjectWriteOperation op3;
  op3.assert_version(v);
  op3.write(0, bl);
  ASSERT_EQ(0, ioctx.operate("asdfbar", &op3));
}

TEST_P(LibRadosMiscPP, BigAttrPP) {
  char buf[64];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));

  ASSERT_EQ(0, ioctx.create("foo", true));

  bufferlist got;

  cout << "osd_max_attr_size = " << g_conf()->osd_max_attr_size << std::endl;
  if (g_conf()->osd_max_attr_size) {
    bl.clear();
    got.clear();
    bl.append(buffer::create(g_conf()->osd_max_attr_size));
    ASSERT_EQ(0, ioctx.setxattr("foo", "one", bl));
    ASSERT_EQ((int)bl.length(), ioctx.getxattr("foo", "one", got));
    ASSERT_TRUE(bl.contents_equal(got));

    bl.clear();
    bl.append(buffer::create(g_conf()->osd_max_attr_size+1));
    ASSERT_EQ(-EFBIG, ioctx.setxattr("foo", "one", bl));
  } else {
    cout << "osd_max_attr_size == 0; skipping test" << std::endl;
  }

  for (int i=0; i<1000; i++) {
    bl.clear();
    got.clear();
    bl.append(buffer::create(std::min<uint64_t>(g_conf()->osd_max_attr_size,
						1024)));
    char n[10];
    snprintf(n, sizeof(n), "a%d", i);
    ASSERT_EQ(0, ioctx.setxattr("foo", n, bl));
    ASSERT_EQ((int)bl.length(), ioctx.getxattr("foo", n, got));
    ASSERT_TRUE(bl.contents_equal(got));
  }
}

// SeaStore keeps one xattr or omap entry only if key + value is at most
// 16,382 B, and one omap key only if it is at most 2,030 B. It keeps the
// omap header as an xattr with the 11 B key "omap_header".
namespace {
constexpr size_t large_entry_max_kv = 16382;  // get_max_kv_length()
constexpr size_t large_entry_max_key = 2030;  // get_max_key_length()
constexpr size_t large_entry_max_header = large_entry_max_kv - 11;

bufferlist make_filled_bl(size_t len, char c)
{
  bufferlist bl;
  bl.append(std::string(len, c));
  return bl;
}

// The OSD applies its own osd_max_attr_size, which can differ from the
// client's, so ask the primary OSD of the object. 0 means no limit.
void get_osd_max_attr_size(Rados &cluster, IoCtx &ioctx,
                           const std::string &oid, uint64_t *max_attr_size)
{
  ceph::consistency::RadosCommands rados_commands(cluster);
  const int primary = rados_commands.get_primary_osd(
    ioctx.get_pool_name(), oid, ioctx.get_namespace());
  bufferlist outbl;
  ASSERT_EQ(0, cluster.osd_command(
    primary,
    R"({"prefix": "config get", "var": "osd_max_attr_size"})",
    {}, &outbl, nullptr));
  std::smatch m;
  const std::string out = outbl.to_str();
  ASSERT_TRUE(std::regex_search(
    out, m, std::regex(R"("osd_max_attr_size"\s*:\s*"?(\d+))"))) << out;
  *max_attr_size = std::stoull(m[1].str());
}

void check_xattr_set(IoCtx &ioctx, const std::string &oid,
                     const std::string &name, bufferlist bl)
{
  bufferlist got;
  ASSERT_EQ(0, ioctx.setxattr(oid, name.c_str(), bl));
  ASSERT_EQ((int)bl.length(), ioctx.getxattr(oid, name.c_str(), got));
  ASSERT_TRUE(bl.contents_equal(got));
}

void check_omap_set(IoCtx &ioctx, const std::string &oid,
                    const std::map<std::string, bufferlist> &to_set)
{
  ASSERT_EQ(0, ioctx.omap_set(oid, to_set));
  std::set<std::string> keys;
  for (auto &[k, v] : to_set) {
    keys.insert(k);
  }
  std::map<std::string, bufferlist> got;
  ASSERT_EQ(0, ioctx.omap_get_vals_by_keys(oid, keys, &got));
  ASSERT_EQ(to_set.size(), got.size());
  for (auto &[k, v] : to_set) {
    ASSERT_TRUE(v.contents_equal(got[k])) << "key length " << k.size();
  }
}

void check_omap_header_set(IoCtx &ioctx, const std::string &oid,
                           const bufferlist &bl)
{
  bufferlist got;
  ASSERT_EQ(0, ioctx.omap_set_header(oid, bl));
  ASSERT_EQ(0, ioctx.omap_get_header(oid, &got));
  ASSERT_TRUE(bl.contents_equal(got));
}
} // anonymous namespace

// Entries at the SeaStore limit. All object stores must keep them.
TEST_P(LibRadosMiscPP, LargeEntryAtLimitPP) {
  const std::string oid = "large_entry_at_limit";
  ASSERT_EQ(0, ioctx.create(oid, true));

  // xattr: the OSD stores the name as "_" + name
  uint64_t max_attr_size = 0;
  ASSERT_NO_FATAL_FAILURE(
    get_osd_max_attr_size(cluster, ioctx, oid, &max_attr_size));
  const std::string name = "a";
  bufferlist xattr_bl = make_filled_bl(
    large_entry_max_kv - 1 - name.size(), 'a');
  if (max_attr_size == 0 || xattr_bl.length() <= max_attr_size) {
    ASSERT_NO_FATAL_FAILURE(check_xattr_set(ioctx, oid, name, xattr_bl));
  }

  const std::string key(16, 'k');
  ASSERT_NO_FATAL_FAILURE(check_omap_set(ioctx, oid, {
    {key, make_filled_bl(large_entry_max_kv - key.size(), 'v')},
    {std::string(large_entry_max_key, 'l'), make_filled_bl(1, 'v')}}));

  ASSERT_NO_FATAL_FAILURE(check_omap_header_set(
    ioctx, oid, make_filled_bl(large_entry_max_header, 'h')));
}

// Entries above the SeaStore limit. Classic keeps them.
TEST_P(LibRadosMiscPP, LargeEntryOverLimitPP) {
  // SeaStore cannot keep them yet: the crimson OSD returns -EFBIG/-ENAMETOOLONG
  SKIP_IF_CRIMSON();
  const std::string oid = "large_entry_over_limit";
  ASSERT_EQ(0, ioctx.create(oid, true));

  uint64_t max_attr_size = 0;
  ASSERT_NO_FATAL_FAILURE(
    get_osd_max_attr_size(cluster, ioctx, oid, &max_attr_size));
  bufferlist xattr_bl = make_filled_bl(20 << 10, 'b');
  if (max_attr_size == 0 || xattr_bl.length() <= max_attr_size) {
    ASSERT_NO_FATAL_FAILURE(check_xattr_set(ioctx, oid, "b", xattr_bl));
  }

  // value too large, and key too large
  ASSERT_NO_FATAL_FAILURE(check_omap_set(ioctx, oid, {
    {"small", make_filled_bl(8, 's')},
    {"m", make_filled_bl(20 << 10, 'v')},
    {std::string(3 << 10, 'n'), make_filled_bl(1, 'v')}}));

  for (size_t len : {large_entry_max_header + 1, size_t(20 << 10)}) {
    ASSERT_NO_FATAL_FAILURE(
      check_omap_header_set(ioctx, oid, make_filled_bl(len, 'i')))
      << "len = " << len;
  }
}

TEST_P(LibRadosMiscPP, CopyPP) {
  SKIP_IF_CRIMSON();
  bufferlist bl, x;
  bl.append("hi there");
  x.append("bar");

  // small object
  bufferlist blc = bl;
  bufferlist xc = x;
  ASSERT_EQ(0, ioctx.write_full("foo", blc));
  ASSERT_EQ(0, ioctx.setxattr("foo", "myattr", xc));

  version_t uv = ioctx.get_last_version();
  {
    // pass future version
    ObjectWriteOperation op;
    op.copy_from("foo", ioctx, uv + 1, LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
    ASSERT_EQ(-EOVERFLOW, ioctx.operate("foo.copy", &op));
  }
  {
    // pass old version
    ObjectWriteOperation op;
    op.copy_from("foo", ioctx, uv - 1, LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
    ASSERT_EQ(-ERANGE, ioctx.operate("foo.copy", &op));
  }
  {
    ObjectWriteOperation op;
    op.copy_from("foo", ioctx, uv, LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
    ASSERT_EQ(0, ioctx.operate("foo.copy", &op));

    bufferlist bl2, x2;
    ASSERT_EQ((int)bl.length(), ioctx.read("foo.copy", bl2, 10000, 0));
    ASSERT_TRUE(bl.contents_equal(bl2));
    ASSERT_EQ((int)x.length(), ioctx.getxattr("foo.copy", "myattr", x2));
    ASSERT_TRUE(x.contents_equal(x2));
  }

  // small object without a version
  {
    ObjectWriteOperation op;
    op.copy_from("foo", ioctx, 0, LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
    ASSERT_EQ(0, ioctx.operate("foo.copy2", &op));

    bufferlist bl2, x2;
    ASSERT_EQ((int)bl.length(), ioctx.read("foo.copy2", bl2, 10000, 0));
    ASSERT_TRUE(bl.contents_equal(bl2));
    ASSERT_EQ((int)x.length(), ioctx.getxattr("foo.copy2", "myattr", x2));
    ASSERT_TRUE(x.contents_equal(x2));
  }

  // do a big object
  bl.append(buffer::create(g_conf()->osd_copyfrom_max_chunk * 3));
  bl.zero();
  bl.append("tail");
  blc = bl;
  xc = x;
  ASSERT_EQ(0, ioctx.write_full("big", blc));
  ASSERT_EQ(0, ioctx.setxattr("big", "myattr", xc));

  {
    ObjectWriteOperation op;
    op.copy_from("big", ioctx, ioctx.get_last_version(), LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
    ASSERT_EQ(0, ioctx.operate("big.copy", &op));

    bufferlist bl2, x2;
    ASSERT_EQ((int)bl.length(), ioctx.read("big.copy", bl2, bl.length(), 0));
    ASSERT_TRUE(bl.contents_equal(bl2));
    ASSERT_EQ((int)x.length(), ioctx.getxattr("foo.copy", "myattr", x2));
    ASSERT_TRUE(x.contents_equal(x2));
  }

  {
    ObjectWriteOperation op;
    op.copy_from("big", ioctx, 0, LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL);
    ASSERT_EQ(0, ioctx.operate("big.copy2", &op));

    bufferlist bl2, x2;
    ASSERT_EQ((int)bl.length(), ioctx.read("big.copy2", bl2, bl.length(), 0));
    ASSERT_TRUE(bl.contents_equal(bl2));
    ASSERT_EQ((int)x.length(), ioctx.getxattr("foo.copy2", "myattr", x2));
    ASSERT_TRUE(x.contents_equal(x2));
  }
}

class LibRadosTwoPoolsECPP : public RadosTestECPP
{
public:
  LibRadosTwoPoolsECPP() {};
  ~LibRadosTwoPoolsECPP() override {};
protected:
  static void SetUpTestCase() {
    SKIP_IF_CRIMSON();
    pool_name_default = get_temp_pool_name();
    pool_name_fast = get_temp_pool_name();
    src_pool_name = get_temp_pool_name();
    ASSERT_EQ("", connect_cluster_pp(s_cluster));
    ASSERT_EQ(0, s_cluster.pool_create(src_pool_name.c_str()));

    ASSERT_EQ("", create_ec_pool_pp(pool_name_default, s_cluster, false));
    ASSERT_EQ("", create_ec_pool_pp(pool_name_fast, s_cluster, true));

    librados::IoCtx ioctx;
    ASSERT_EQ(0, s_cluster.ioctx_create(src_pool_name.c_str(), ioctx));
    ioctx.application_enable("rados", true);
  }
  static void TearDownTestCase() {
    SKIP_IF_CRIMSON();
    for (const std::string& pool_name : {pool_name_default, pool_name_fast, src_pool_name}) {
      ASSERT_EQ(0, destroy_pool_pp(pool_name, s_cluster));
    }
    s_cluster.shutdown();
  }
  static std::string src_pool_name;

  void SetUp() override {
    SKIP_IF_CRIMSON();
    RadosTestECPP::SetUp();
    ASSERT_EQ(0, cluster.ioctx_create(src_pool_name.c_str(), src_ioctx));
    src_ioctx.set_namespace(nspace);
  }
  void TearDown() override {
    SKIP_IF_CRIMSON();
    // wait for maps to settle before next test
    cluster.wait_for_latest_osdmap();

    RadosTestECPP::TearDown();

    cleanup_default_namespace(src_ioctx);
    cleanup_namespace(src_ioctx, nspace);

    src_ioctx.close();
  }

  librados::IoCtx src_ioctx;
};
std::string LibRadosTwoPoolsECPP::src_pool_name;

//copy_from between ecpool and no-ecpool.
TEST_P(LibRadosTwoPoolsECPP, CopyFrom) {
  SKIP_IF_CRIMSON();
  bufferlist z;
  z.append_zero(4194304*2);
  bufferlist b;
  b.append("copyfrom");

  // Check if target pool supports omap
  bool target_supports_omap = false;
  ASSERT_EQ(0, ceph::test::get_pool_supports_omap(
    cluster, ioctx.get_pool_name(), &target_supports_omap));

  // create big object w/ omapheader
  {
    ASSERT_EQ(0, src_ioctx.write_full("foo", z));
    ASSERT_EQ(0, src_ioctx.omap_set_header("foo", b));
    version_t uv = src_ioctx.get_last_version();
    ObjectWriteOperation op;
    op.copy_from("foo", src_ioctx, uv, 0);
    int expected = target_supports_omap ? 0 : -EOPNOTSUPP;
    ASSERT_EQ(expected, ioctx.operate("foo.copy", &op));
  }

  // same with small object
  {
    ASSERT_EQ(0, src_ioctx.omap_set_header("bar", b));
    version_t uv = src_ioctx.get_last_version();
    ObjectWriteOperation op;
    op.copy_from("bar", src_ioctx, uv, 0);
    int expected = target_supports_omap ? 0 : -EOPNOTSUPP;
    ASSERT_EQ(expected, ioctx.operate("bar.copy", &op));
  }
}

TEST_P(LibRadosMiscPP, CopyScrubPP) {
  SKIP_IF_CRIMSON();
  bufferlist bl, x;
  for (int i=0; i<100; ++i)
    x.append("barrrrrrrrrrrrrrrrrrrrrrrrrr");
  bl.append(buffer::create(g_conf()->osd_copyfrom_max_chunk * 3));
  bl.zero();
  bl.append("tail");
  bufferlist cbl;

  map<string, bufferlist> to_set;
  for (int i=0; i<1000; ++i)
    to_set[string("foo") + stringify(i)] = x;

  // small
  cbl = x;
  ASSERT_EQ(0, ioctx.write_full("small", cbl));
  ASSERT_EQ(0, ioctx.setxattr("small", "myattr", x));

  // big
  cbl = bl;
  ASSERT_EQ(0, ioctx.write_full("big", cbl));

  // without header
  cbl = bl;
  ASSERT_EQ(0, ioctx.write_full("big2", cbl));
  ASSERT_EQ(0, ioctx.setxattr("big2", "myattr", x));
  ASSERT_EQ(0, ioctx.setxattr("big2", "myattr2", x));
  ASSERT_EQ(0, ioctx.omap_set("big2", to_set));

  // with header
  cbl = bl;
  ASSERT_EQ(0, ioctx.write_full("big3", cbl));
  ASSERT_EQ(0, ioctx.omap_set_header("big3", x));
  ASSERT_EQ(0, ioctx.omap_set("big3", to_set));

  // deep scrub to ensure digests are in place
  {
    for (int i=0; i<10; ++i) {
      ostringstream ss;
      ss << "{\"prefix\": \"pg deep-scrub\", \"pgid\": \""
	 << ioctx.get_id() << "." << i
	 << "\"}";
      cluster.mon_command(ss.str(), {}, NULL, NULL);
    }

    // give it a few seconds to go.  this is sloppy but is usually enough time
    cout << "waiting for initial deep scrubs..." << std::endl;
    sleep(30);
    cout << "done waiting, doing copies" << std::endl;
  }

  {
    ObjectWriteOperation op;
    op.copy_from("small", ioctx, 0, 0);
    ASSERT_EQ(0, ioctx.operate("small.copy", &op));
  }

  {
    ObjectWriteOperation op;
    op.copy_from("big", ioctx, 0, 0);
    ASSERT_EQ(0, ioctx.operate("big.copy", &op));
  }

  {
    ObjectWriteOperation op;
    op.copy_from("big2", ioctx, 0, 0);
    ASSERT_EQ(0, ioctx.operate("big2.copy", &op));
  }

  {
    ObjectWriteOperation op;
    op.copy_from("big3", ioctx, 0, 0);
    ASSERT_EQ(0, ioctx.operate("big3.copy", &op));
  }

  // deep scrub to ensure digests are correct
  {
    for (int i=0; i<10; ++i) {
      ostringstream ss;
      ss << "{\"prefix\": \"pg deep-scrub\", \"pgid\": \""
	 << ioctx.get_id() << "." << i
	 << "\"}";
      cluster.mon_command(ss.str(), {}, NULL, NULL);
    }

    // give it a few seconds to go.  this is sloppy but is usually enough time
    cout << "waiting for final deep scrubs..." << std::endl;
    sleep(30);
    cout << "done waiting" << std::endl;
  }
}

TEST_P(LibRadosMiscPP, WriteSamePP) {
  bufferlist bl;
  char buf[128];
  bufferlist fl;
  char full[128 * 4];
  char *cmp;

  /* zero the full range before using writesame */
  memset(full, 0, sizeof(full));
  fl.append(full, sizeof(full));
  ASSERT_EQ(0, ioctx.write("ws", fl, fl.length(), 0));

  memset(buf, 0xcc, sizeof(buf));
  bl.clear();
  bl.append(buf, sizeof(buf));
  /* write the same buf four times */
  ASSERT_EQ(0, ioctx.writesame("ws", bl, sizeof(full), 0));

  /* read back the full buffer and confirm that it matches */
  fl.clear();
  fl.append(full, sizeof(full));
  ASSERT_EQ((int)fl.length(), ioctx.read("ws", fl, fl.length(), 0));

  for (cmp = fl.c_str(); cmp < fl.c_str() + fl.length(); cmp += sizeof(buf)) {
    ASSERT_EQ(0, memcmp(cmp, buf, sizeof(buf)));
  }

  /* write_len not a multiple of data_len should throw error */
  bl.clear();
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(-EINVAL, ioctx.writesame("ws", bl, (sizeof(buf) * 4) - 1, 0));
  ASSERT_EQ(-EINVAL,
	    ioctx.writesame("ws", bl, bl.length() / 2, 0));
  /* write_len = data_len, i.e. same as write() */
  ASSERT_EQ(0, ioctx.writesame("ws", bl, sizeof(buf), 0));
  bl.clear();
  ASSERT_EQ(-EINVAL,
	    ioctx.writesame("ws", bl, sizeof(buf), 0));
}

// The data to repeat is a single byte
TEST_P(LibRadosMiscPP, WriteSameByte) {
  bufferlist bl;
  bl.append('x');
  for (uint64_t len : {1ull << 40, 1ull << 63}) {
    ObjectWriteOperation op;
    op.writesame(0, len, bl);
    ASSERT_EQ(-EFBIG, ioctx.operate("ws", &op));
  }
  ASSERT_EQ(-ENOENT, ioctx.stat("ws", nullptr, nullptr));

  const size_t len = 1 << 20;
  ASSERT_EQ(0, ioctx.writesame("ws", bl, len, 1));
  bufferlist out;
  ASSERT_EQ((int)len + 1, ioctx.read("ws", out, 0, 0));
  ASSERT_EQ(std::string(1, '\0') + std::string(len, 'x'), out.to_str());

  // SeaStore has a lower limit for the size of an object than
  // osd_max_object_size, and the OSD has to look at that one
  bufferlist page;
  page.append(std::string(4096, 'y'));
  const size_t max = 16 << 20;
  for (auto [length, offset] :
	 {std::pair{max + page.length(), size_t{0}}, {page.length(), max}}) {
    const int r = ioctx.writesame("ws", page, length, offset);
    if (is_crimson_cluster() && r == -EFBIG) {
      continue;
    }
    ASSERT_EQ(0, r);
    out.clear();
    ASSERT_EQ((int)page.length(),
	      ioctx.read("ws", out, page.length(), offset + length - page.length()));
    ASSERT_TRUE(out.contents_equal(page));
  }
  ASSERT_EQ(0, ioctx.stat("ws", nullptr, nullptr));
}

template <typename T>
class LibRadosChecksum : public RadosTestPPNS {
public:
  typedef typename T::alg_t alg_t;
  typedef typename T::value_t value_t;
  typedef typename alg_t::init_value_t init_value_t;

  static const rados_checksum_type_t type = T::type;

  bufferlist content_bl;

  using RadosTestPPNS::SetUpTestCase;
  using RadosTestPPNS::TearDownTestCase;

  void SetUp() override {
    RadosTestPPNS::SetUp();

    std::string content(4096, '\0');
    for (size_t i = 0; i < content.length(); ++i) {
      content[i] = static_cast<char>(rand() % (126 - 33) + 33);
    }
    content_bl.append(content);
    ASSERT_EQ(0, ioctx.write("foo", content_bl, content_bl.length(), 0));
  }
};

template <rados_checksum_type_t _type, typename AlgT, typename ValueT>
class LibRadosChecksumParams {
public:
  typedef AlgT alg_t;
  typedef ValueT value_t;
  static const rados_checksum_type_t type = _type;
};

typedef ::testing::Types<
    LibRadosChecksumParams<LIBRADOS_CHECKSUM_TYPE_XXHASH32,
			   Checksummer::xxhash32, ceph_le32>,
    LibRadosChecksumParams<LIBRADOS_CHECKSUM_TYPE_XXHASH64,
			   Checksummer::xxhash64, ceph_le64>,
    LibRadosChecksumParams<LIBRADOS_CHECKSUM_TYPE_CRC32C,
			   Checksummer::crc32c, ceph_le32>
  > LibRadosChecksumTypes;

TYPED_TEST_SUITE(LibRadosChecksum, LibRadosChecksumTypes);

TYPED_TEST(LibRadosChecksum, Subset) {
  uint32_t chunk_size = 1024;
  uint32_t csum_count = this->content_bl.length() / chunk_size;

  typename TestFixture::init_value_t init_value = -1;
  bufferlist init_value_bl;
  encode(init_value, init_value_bl);

  std::vector<bufferlist> checksum_bls(csum_count);
  std::vector<int> checksum_rvals(csum_count);

  // individual checksum ops for each chunk
  ObjectReadOperation op;
  for (uint32_t i = 0; i < csum_count; ++i) {
    op.checksum(TestFixture::type, init_value_bl, i * chunk_size, chunk_size,
		0, &checksum_bls[i], &checksum_rvals[i]);
  }
  ASSERT_EQ(0, this->ioctx.operate("foo", &op, NULL));

  for (uint32_t i = 0; i < csum_count; ++i) {
    ASSERT_EQ(0, checksum_rvals[i]);

    auto bl_it = checksum_bls[i].cbegin();
    uint32_t count;
    decode(count, bl_it);
    ASSERT_EQ(1U, count);

    typename TestFixture::value_t value;
    decode(value, bl_it);

    bufferlist content_sub_bl;
    content_sub_bl.substr_of(this->content_bl, i * chunk_size, chunk_size);

    typename TestFixture::value_t expected_value;
    bufferptr expected_value_bp = buffer::create_static(
      sizeof(expected_value), reinterpret_cast<char*>(&expected_value));
    Checksummer::template calculate<typename TestFixture::alg_t>(
      init_value, chunk_size, 0, chunk_size, content_sub_bl,
      &expected_value_bp);
    ASSERT_EQ(expected_value, value);
  }
}

TYPED_TEST(LibRadosChecksum, Chunked) {
  uint32_t chunk_size = 1024;
  uint32_t csum_count = this->content_bl.length() / chunk_size;

  typename TestFixture::init_value_t init_value = -1;
  bufferlist init_value_bl;
  encode(init_value, init_value_bl);

  bufferlist checksum_bl;
  int checksum_rval;

  // single op with chunked checksum results
  ObjectReadOperation op;
  op.checksum(TestFixture::type, init_value_bl, 0, this->content_bl.length(),
	      chunk_size, &checksum_bl, &checksum_rval);
  ASSERT_EQ(0, this->ioctx.operate("foo", &op, NULL));
  ASSERT_EQ(0, checksum_rval);

  auto bl_it = checksum_bl.cbegin();
  uint32_t count;
  decode(count, bl_it);
  ASSERT_EQ(csum_count, count);

  std::vector<typename TestFixture::value_t> expected_values(csum_count);
  bufferptr expected_values_bp = buffer::create_static(
    csum_count * sizeof(typename TestFixture::value_t),
    reinterpret_cast<char*>(&expected_values[0]));

  Checksummer::template calculate<typename TestFixture::alg_t>(
    init_value, chunk_size, 0, this->content_bl.length(), this->content_bl,
    &expected_values_bp);

  for (uint32_t i = 0; i < csum_count; ++i) {
    typename TestFixture::value_t value;
    decode(value, bl_it);
    ASSERT_EQ(expected_values[i], value);
  }
}

TEST_P(LibRadosMiscPP, CmpExtPP) {
  bufferlist cmp_bl, bad_cmp_bl, write_bl;
  char stored_str[] = "1234567891";
  char mismatch_str[] = "1234577777";

  write_bl.append(stored_str);
  ioctx.write("cmpextpp", write_bl, write_bl.length(), 0);
  cmp_bl.append(stored_str);
  ASSERT_EQ(0, ioctx.cmpext("cmpextpp", 0, cmp_bl));

  bad_cmp_bl.append(mismatch_str);
  ASSERT_EQ(-MAX_ERRNO - 5, ioctx.cmpext("cmpextpp", 0, bad_cmp_bl));
}

TEST_P(LibRadosMiscPP, Applications) {
  // Applications are pool-level, not namespace-level, so they persist across
  // parameterized test runs. Skip this test for split_ops to avoid conflicts.
  if (split_ops) {
    GTEST_SKIP() << "Applications test not relevant for split_ops";
  }

  bufferlist outbl;
  string outs;
  ASSERT_EQ(0, cluster.mon_command("{\"prefix\": \"osd dump\"}",
				   {}, &outbl, &outs));
  ASSERT_LT(0u, outbl.length());
  ASSERT_LE(0u, outs.length());
  if (!std::regex_search(outbl.to_str(),
			 std::regex("require_osd_release [l-z]"))) {
    std::cout << "SKIPPING";
    return;
  }

  std::set<std::string> expected_apps = {"rados"};
  std::set<std::string> apps;
  ASSERT_EQ(0, ioctx.application_list(&apps));
  ASSERT_EQ(expected_apps, apps);

  ASSERT_EQ(0, ioctx.application_enable("app1", true));
  ASSERT_EQ(-EPERM, ioctx.application_enable("app2", false));
  ASSERT_EQ(0, ioctx.application_enable("app2", true));

  expected_apps = {"app1", "app2", "rados"};
  ASSERT_EQ(0, ioctx.application_list(&apps));
  ASSERT_EQ(expected_apps, apps);

  std::map<std::string, std::string> expected_meta;
  std::map<std::string, std::string> meta;
  ASSERT_EQ(-ENOENT, ioctx.application_metadata_list("dne", &meta));
  ASSERT_EQ(0, ioctx.application_metadata_list("app1", &meta));
  ASSERT_EQ(expected_meta, meta);

  ASSERT_EQ(-ENOENT, ioctx.application_metadata_set("dne", "key1", "value1"));
  ASSERT_EQ(0, ioctx.application_metadata_set("app1", "key1", "value1"));
  ASSERT_EQ(0, ioctx.application_metadata_set("app1", "key2", "value2"));

  expected_meta = {{"key1", "value1"}, {"key2", "value2"}};
  ASSERT_EQ(0, ioctx.application_metadata_list("app1", &meta));
  ASSERT_EQ(expected_meta, meta);

  ASSERT_EQ(0, ioctx.application_metadata_remove("app1", "key1"));

  expected_meta = {{"key2", "value2"}};
  ASSERT_EQ(0, ioctx.application_metadata_list("app1", &meta));
  ASSERT_EQ(expected_meta, meta);
}

// An object that is created again must not have the xattrs of the
// removed object.
static void check_xattrs_after_recreate(IoCtx& ioctx)
{
  const std::string oid = "xattr_recreate";
  bufferlist data, v1, got;
  data.append("ceph");
  v1.append("value1");

  ObjectWriteOperation create;
  create.write_full(data);
  create.setxattr("key", v1);
  ASSERT_EQ(0, ioctx.operate(oid, &create));
  ASSERT_EQ((int)v1.length(), ioctx.getxattr(oid, "key", got));

  ASSERT_EQ(0, ioctx.remove(oid));
  got.clear();
  ASSERT_EQ(-ENOENT, ioctx.getxattr(oid, "key", got));

  ASSERT_EQ(0, ioctx.write_full(oid, data));
  got.clear();
  ASSERT_EQ(-ENODATA, ioctx.getxattr(oid, "key", got));
  std::map<std::string, bufferlist> attrs;
  ASSERT_EQ(0, ioctx.getxattrs(oid, attrs));
  ASSERT_TRUE(attrs.empty());
}

TEST_P(LibRadosMiscPP, XattrsAfterRecreate) {
  check_xattrs_after_recreate(ioctx);
}

TEST_P(LibRadosMiscECPP, XattrsAfterRecreate) {
  check_xattrs_after_recreate(ioctx);
}

// Read one integer value of a pool, such as "size", from the monitor.
static int pool_get_int(Rados& cluster, const std::string& pool_name,
                        const std::string& var, int* val)
{
  bufferlist outbl;
  int r = cluster.mon_command(
    "{\"prefix\": \"osd pool get\", \"pool\": \"" + pool_name +
    "\", \"var\": \"" + var + "\", \"format\": \"json\"}",
    {}, &outbl, nullptr);
  if (r < 0) {
    return r;
  }
  std::smatch m;
  const std::string out = outbl.to_str();
  if (!std::regex_search(out, m, std::regex("\"" + var + "\":([0-9]+)"))) {
    return -EINVAL;
  }
  *val = std::stoi(m[1]);
  return 0;
}

// Change min_size and set it back. Each change starts a new interval for
// the PGs of this pool, so their primaries drop all obcs and load them
// again from the store on the next op.
static void force_new_interval(Rados& cluster, const std::string& pool_name)
{
  int size, min_size;
  ASSERT_EQ(0, pool_get_int(cluster, pool_name, "size", &size));
  ASSERT_EQ(0, pool_get_int(cluster, pool_name, "min_size", &min_size));
  if (size < 2) {
    GTEST_SKIP() << "min_size of a pool with size " << size
                 << " cannot change";
  }
  const int other = min_size < size ? min_size + 1 : min_size - 1;
  for (int v : {other, min_size}) {
    ASSERT_EQ(0, cluster.mon_command(
      "{\"prefix\": \"osd pool set\", \"pool\": \"" + pool_name +
      "\", \"var\": \"min_size\", \"val\": \"" + std::to_string(v) +
      "\"}", {}, nullptr, nullptr));
  }
  // ops sent from now on wait until the OSDs have the new map
  ASSERT_EQ(0, cluster.wait_for_latest_osdmap());
}

static void expect_omap_header(IoCtx& ioctx, const std::string& oid,
                               const std::string& expected)
{
  bufferlist got;
  ASSERT_EQ(0, ioctx.omap_get_header(oid, &got));
  ASSERT_EQ(expected, got.to_str());
}

static bufferlist bl_of(const std::string& s)
{
  bufferlist bl;
  bl.append(s);
  return bl;
}

// An omap header read must return the header after all the earlier
// requests: after writes, OMAP_CLEAR, DELETE and CREATE, a clone, a
// ROLLBACK, and after the primary loads the obc again from the store.
// Replicated pools only: crimson has no omap on EC pools. RMATTRS is not
// a librados op, so unittest-crimson-attr-cache-update covers it.
TEST_P(LibRadosMiscPP, OmapHeaderAfterWrites) {
  const std::string oid = "omap_header_after_writes";
  const bufferlist data = bl_of("ceph");

  {
    ObjectWriteOperation op;
    op.write_full(data);
    op.omap_set_header(bl_of("h1"));
    ASSERT_EQ(0, ioctx.operate(oid, &op));
  }
  expect_omap_header(ioctx, oid, "h1");

  ASSERT_EQ(0, ioctx.omap_set_header(oid, bl_of("h2")));
  expect_omap_header(ioctx, oid, "h2");

  ASSERT_EQ(0, ioctx.omap_clear(oid));
  expect_omap_header(ioctx, oid, "");

  // DELETE and CREATE in one request, as RGW does
  ASSERT_EQ(0, ioctx.omap_set_header(oid, bl_of("h3")));
  {
    ObjectWriteOperation op;
    op.remove();
    op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    op.create(false);
    op.write_full(data);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
  }
  expect_omap_header(ioctx, oid, "");
  {
    ObjectWriteOperation op;
    op.remove();
    op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    op.create(false);
    op.omap_set_header(bl_of("h4"));
    op.write_full(data);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
  }
  expect_omap_header(ioctx, oid, "h4");

  // the omap header is not an xattr
  std::map<std::string, bufferlist> attrs;
  ASSERT_EQ(0, ioctx.getxattrs(oid, attrs));
  ASSERT_TRUE(attrs.empty());

  // a write after a snapshot makes a clone with the header from before
  // the write
  uint64_t snap;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
  auto remove_snap = make_scope_guard([&] {
    std::vector<snap_t> no_snaps;
    ioctx.selfmanaged_snap_set_write_ctx(0, no_snaps);
    ioctx.snap_set_read(LIBRADOS_SNAP_HEAD);
    ioctx.selfmanaged_snap_remove(snap);
  });
  std::vector<snap_t> snaps{snap};
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
  ASSERT_EQ(0, ioctx.omap_set_header(oid, bl_of("h5")));
  expect_omap_header(ioctx, oid, "h5");
  ioctx.snap_set_read(snap);
  expect_omap_header(ioctx, oid, "h4");
  ioctx.snap_set_read(LIBRADOS_SNAP_HEAD);

  ASSERT_EQ(0, ioctx.selfmanaged_snap_rollback(oid, snap));
  expect_omap_header(ioctx, oid, "h4");

  // read after the obc is loaded again
  force_new_interval(cluster, pool_name);
  if (HasFatalFailure() || IsSkipped()) {
    return;
  }
  expect_omap_header(ioctx, oid, "h4");

  // write after the obc is loaded again
  ASSERT_EQ(0, ioctx.omap_set_header(oid, bl_of("h6")));
  expect_omap_header(ioctx, oid, "h6");
  force_new_interval(cluster, pool_name);
  if (HasFatalFailure()) {
    return;
  }
  expect_omap_header(ioctx, oid, "h6");
}

TEST_P(LibRadosMiscECPP, CompareExtentRange) {
  bufferlist bl1;
  bl1.append("ceph");
  ObjectWriteOperation write;
  write.write(0, bl1);
  ASSERT_EQ(0, ioctx.operate("foo", &write));

  bufferlist bl2;
  bl2.append("ph");
  bl2.append(std::string(2, '\0'));
  ObjectReadOperation read1;
  read1.cmpext(2, bl2, nullptr);
  ASSERT_EQ(0, ioctx.operate("foo", &read1, nullptr));

  bufferlist bl3;
  bl3.append(std::string(4, '\0'));
  ObjectReadOperation read2;
  read2.cmpext(2097152, bl3, nullptr);
  ASSERT_EQ(0, ioctx.operate("foo", &read2, nullptr));
}

// One op that removes the object, makes it, and removes it again
static void check_remove_twice_in_one_op(IoCtx& ioctx)
{
  bufferlist bl = bl_of(std::string(20000, 'a'));
  ASSERT_EQ(0, ioctx.write_full("foo", bl));

  ObjectWriteOperation replace;
  replace.remove();
  replace.create(false);
  replace.remove();
  replace.write_full(bl_of(std::string(100, 'b')));
  ASSERT_EQ(0, ioctx.operate("foo", &replace));
  bufferlist read_bl;
  ASSERT_EQ(100, ioctx.read("foo", read_bl, 0, 0));
  ASSERT_EQ(std::string(100, 'b'), read_bl.to_str());

  ObjectWriteOperation remove;
  remove.remove();
  remove.create(false);
  remove.remove();
  ASSERT_EQ(0, ioctx.operate("foo", &remove));
  ASSERT_EQ(-ENOENT, ioctx.stat("foo", nullptr, nullptr));
  // The list shows what is on disk
  for (auto i = ioctx.nobjects_begin(); i != ioctx.nobjects_end(); ++i) {
    ASSERT_NE("foo", i->get_oid());
  }
}

TEST_P(LibRadosMiscPP, RemoveTwiceInOneOp) {
  SKIP_IF_CRIMSON();
  check_remove_twice_in_one_op(ioctx);
}

TEST_P(LibRadosMiscECPP, RemoveTwiceInOneOp) {
  SKIP_IF_CRIMSON();
  check_remove_twice_in_one_op(ioctx);
}

// Reads around the call of a class method that reads too: each gets its own
// data, also where the reads of the op are done later, as on an EC pool.
static void check_reads_around_calls(IoCtx& ioctx)
{
  std::string data(300000, 0);
  for (size_t i = 0; i < data.size(); ++i) {
    data[i] = 'a' + (i / 1000 + i) % 26;
  }
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full("foo", bl));

  const std::vector<std::pair<uint64_t, size_t>> extents{
    {0, 5000}, {70001, 3000}, {140002, 2000}, {210003, 1000}};
  std::vector<bufferlist> out(extents.size());
  std::vector<int> rval(extents.size(), 1);
  bufferlist in;
  uint64_t size = 0;
  ObjectReadOperation read;
  for (size_t i = 0; i < extents.size(); ++i) {
    read.read(extents[i].first, extents[i].second, &out[i], &rval[i]);
    if (i == 0) {
      read.stat(&size, nullptr, nullptr);
    } else {
      read.exec(cls::version::method::read, in, nullptr, nullptr);
    }
  }
  ASSERT_EQ(0, ioctx.operate("foo", &read, nullptr));
  ASSERT_EQ(data.size(), size);
  for (size_t i = 0; i < extents.size(); ++i) {
    ASSERT_EQ(0, rval[i]) << "read " << i;
    ASSERT_EQ(data.substr(extents[i].first, extents[i].second),
              out[i].to_str()) << "read " << i;
  }
}

TEST_P(LibRadosMiscPP, ReadsAroundCalls) {
  check_reads_around_calls(ioctx);
}

TEST_P(LibRadosMiscECPP, ReadsAroundCalls) {
  SKIP_IF_CRIMSON();
  check_reads_around_calls(ioctx);
}

// An op with a read may run twice on an EC pool: once to start the read, and
// again when the data is there. The other ops must not return their output
// twice for that.
static void check_output_before_read(IoCtx& ioctx)
{
  bufferlist bl = bl_of(std::string(20000, 'a'));
  ASSERT_EQ(0, ioctx.write_full("foo", bl));

  bufferlist in, alone, before_read, data;
  ObjectReadOperation call;
  call.exec(cls::version::method::read, in, &alone, nullptr);
  ASSERT_EQ(0, ioctx.operate("foo", &call, nullptr));
  ASSERT_LT(0u, alone.length());

  ObjectReadOperation call_and_read;
  call_and_read.exec(cls::version::method::read, in, &before_read, nullptr);
  call_and_read.read(0, 20000, &data, nullptr);
  ASSERT_EQ(0, ioctx.operate("foo", &call_and_read, nullptr));
  ASSERT_EQ(20000u, data.length());
  ASSERT_EQ(alone.length(), before_read.length());
  ASSERT_EQ(alone.to_str(), before_read.to_str());
}

TEST_P(LibRadosMiscPP, OutputBeforeRead) {
  check_output_before_read(ioctx);
}

TEST_P(LibRadosMiscECPP, OutputBeforeRead) {
  SKIP_IF_CRIMSON();
  check_output_before_read(ioctx);
}

// A write with a CMPEXT runs twice on an EC pool. The pool's statistics must
// count what it wrote once.
TEST_P(LibRadosMiscECPP, AppendAndCmpextStats) {
  SKIP_IF_CRIMSON();
  // A pool of its own, as the statistics of the others are never still
  const std::string pool = get_temp_pool_name("LibRadosMiscECPP_");
  ASSERT_EQ("", create_ec_pool_pp(pool, cluster, fast_ec));
  auto destroy = make_scope_guard([&] { destroy_pool_pp(pool, cluster); });
  IoCtx io;
  ASSERT_EQ(0, cluster.ioctx_create(pool.c_str(), io));

  bufferlist bl = bl_of(std::string(alignment, 'a'));
  ASSERT_EQ(0, io.append("foo", bl, bl.length()));
  ObjectWriteOperation append;
  append.append(bl);
  append.cmpext(0, bl, nullptr);
  ASSERT_EQ(0, io.operate("foo", &append));

  // Not num_bytes: that is the space in use on the OSDs, not what the PG counts
  uint64_t num_wr = 0;
  for (int i = 0; i < 120 && num_wr < 2; ++i) {
    sleep(1);
    std::list<std::string> pools{pool};
    std::map<std::string, librados::pool_stat_t> stats;
    ASSERT_EQ(0, cluster.get_pool_stats(pools, stats));
    num_wr = stats[pool].num_wr;
  }
  ASSERT_EQ(2u, num_wr);
}

// A SET_CHUNK waits until the chunk has its reference, and then the vector runs
// again. The references of the old chunks must be dropped only once: here the
// second time would take the new one, and the chunk is removed with its last.
TEST_P(LibRadosMiscPP, UnsetAndSetChunkInOneOp) {
  SKIP_IF_CRIMSON();
  bufferlist bl = bl_of(std::string(8192, 'a'));
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  ASSERT_EQ(0, ioctx.write_full("chunk", bl));
  auto set_chunk = [&] (RawWriteOperation& op) {
    op.raw().set_chunk(0, 8192, object_locator_t(ioctx.get_id(), nspace),
                       object_t("chunk"), 0, CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  };
  RawWriteOperation set;
  set_chunk(set);
  ASSERT_EQ(0, ioctx.operate("foo", &set));
  bufferlist one_reference;
  ASSERT_LT(0, ioctx.getxattr("chunk", CHUNK_REFCOUNT_ATTR, one_reference));

  RawWriteOperation unset_and_set;
  unset_and_set.unset_manifest();
  set_chunk(unset_and_set);
  ASSERT_EQ(0, ioctx.operate("foo", &unset_and_set));

  // The OSD drops the reference after the reply
  auto has_one_reference = [&] {
    bufferlist refs;
    return ioctx.getxattr("chunk", CHUNK_REFCOUNT_ATTR, refs) > 0 &&
      refs.contents_equal(one_reference);
  };
  for (int i = 0; i < 60 && !has_one_reference(); ++i) {
    ASSERT_EQ(0, ioctx.stat("chunk", nullptr, nullptr));
    sleep(1);
  }
  sleep(2);
  ASSERT_TRUE(has_one_reference());
}

// A read returns the data from before the op. The checksum that the object info
// has for the new data does not fit that.
static void check_write_full_and_read(IoCtx& ioctx)
{
  // a write may return no more than osd_max_write_op_reply_len
  const std::string before(30, 'a'), after(30, 'b');
  for (const bool sparse : {false, true}) {
    SCOPED_TRACE(sparse ? "sparse_read" : "read");
    bufferlist before_bl = bl_of(before);
    ASSERT_EQ(0, ioctx.write_full("foo", before_bl));
    RawWriteOperation op;
    op.write_full(bl_of(after));
    bufferlist out;
    std::map<uint64_t, uint64_t> extents;
    int rval = 1;
    if (sparse) {
      op.raw().sparse_read(0, 30, &extents, &out, &rval);
    } else {
      op.raw().read(0, 0, &out, &rval, nullptr);
    }
    ASSERT_EQ(0, ioctx.operate("foo", &op, OPERATION_RETURNVEC));
    ASSERT_EQ(0, rval);
    ASSERT_EQ(before, out.to_str());
    bufferlist now;
    ASSERT_EQ(30, ioctx.read("foo", now, 0, 0));
    ASSERT_EQ(after, now.to_str());
  }
}

TEST_P(LibRadosMiscPP, WriteFullAndRead) {
  SKIP_IF_CRIMSON();
  check_write_full_and_read(ioctx);
}

TEST_P(LibRadosMiscECPP, WriteFullAndRead) {
  SKIP_IF_CRIMSON();
  check_write_full_and_read(ioctx);
}

// A vector that writes and reads. The read returns what was there before; on
// an EC pool the vector waits for it and then runs again.
static void check_write_and_read(IoCtx& ioctx)
{
  const std::string before(20000, 'a'), after(20000, 'b');
  bufferlist before_bl = bl_of(before), value = bl_of("value");
  ASSERT_EQ(0, ioctx.write_full("foo", before_bl));

  for (const bool write_data : {false, true}) {
    RawWriteOperation op;
    if (write_data) {
      op.write_full(bl_of(after));
    } else {
      op.setxattr("name", value);
    }
    bufferlist out;
    int rval = 1;
    // a write may return no more than osd_max_write_op_reply_len
    op.raw().read(0, 50, &out, &rval, nullptr);
    ASSERT_EQ(0, ioctx.operate("foo", &op, OPERATION_RETURNVEC));
    ASSERT_EQ(0, rval);
    ASSERT_EQ(before.substr(0, 50), out.to_str());

    // the log of the PG goes on as usual
    ASSERT_EQ(0, ioctx.setxattr("foo", "another", value));
  }
  bufferlist now, name;
  ASSERT_EQ(20000, ioctx.read("foo", now, 0, 0));
  ASSERT_EQ(after, now.to_str());
  ASSERT_EQ(5, ioctx.getxattr("foo", "name", name));
}

TEST_P(LibRadosMiscPP, WriteAndRead) {
  SKIP_IF_CRIMSON();
  check_write_and_read(ioctx);
}

TEST_P(LibRadosMiscECPP, WriteAndRead) {
  SKIP_IF_CRIMSON();
  check_write_and_read(ioctx);
}

// A read and then an op that waits for another object. On an EC pool the read
// waits too; both waits must not run at the same time.
static void check_read_and_wait_for_object(IoCtx& ioctx, const std::string& ns)
{
  const std::string before(20000, 'a'), source(30000, 's');
  bufferlist before_bl = bl_of(before), source_bl = bl_of(source);

  // a write may return no more than osd_max_write_op_reply_len
  bufferlist out;
  std::map<uint64_t, uint64_t> extents;
  const bufferlist compare = bl_of(before.substr(0, 50));
  bufferlist crc;
  encode(static_cast<uint32_t>(-1), crc);
  const std::vector<std::pair<std::string,
                              std::function<void(RawWriteOperation&, int*)>>>
    reads{
      {"read", [&] (auto& op, int* rval) {
        op.raw().read(0, 50, &out, rval, nullptr); }},
      {"sparse_read", [&] (auto& op, int* rval) {
        op.raw().sparse_read(0, 20, &extents, &out, rval); }},
      {"cmpext", [&] (auto& op, int* rval) {
        op.cmpext(0, compare, rval); }},
      {"checksum", [&] (auto& op, int* rval) {
        op.raw().checksum(CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C, crc, 0, 4096, 0,
                          &out, rval, nullptr); }}};
  for (const auto& [name, add_read] : reads) {
    for (const bool copy : {true, false}) {
      const std::string oid = name + (copy ? "_copy" : "_redirect");
      const std::string other = oid + "_source";
      SCOPED_TRACE(oid);
      ASSERT_EQ(0, ioctx.write_full(other, source_bl));
      ASSERT_EQ(0, ioctx.write_full(oid, before_bl));
      RawWriteOperation op;
      int rval = 1;
      out.clear();
      add_read(op, &rval);
      if (copy) {
        op.copy_from(other, ioctx, 0, 0);
      } else {
        op.raw().set_redirect(object_t(other), CEPH_NOSNAP,
                              object_locator_t(ioctx.get_id(), ns), 0,
                              CEPH_OSD_OP_FLAG_WITH_REFERENCE);
      }
      ASSERT_EQ(0, ioctx.operate(oid, &op, OPERATION_RETURNVEC));
      ASSERT_EQ(0, rval);
      if (name == "read") {
        ASSERT_EQ(before.substr(0, 50), out.to_str());
      } else if (name == "sparse_read") {
        ASSERT_EQ(before.substr(0, 20), out.to_str());
      }
      bufferlist now;
      ASSERT_EQ(30000, ioctx.read(oid, now, 0, 0));
      ASSERT_EQ(source, now.to_str());
      if (!copy) {
        // so that the end of the test can remove the object itself
        RawWriteOperation unset;
        unset.raw().unset_manifest();
        ASSERT_EQ(0, ioctx.operate(oid, &unset));
      }
    }
  }
}

TEST_P(LibRadosMiscPP, ReadAndWaitForObject) {
  SKIP_IF_CRIMSON();
  check_read_and_wait_for_object(ioctx, nspace);
}

TEST_P(LibRadosMiscECPP, ReadAndWaitForObject) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_read_and_wait_for_object(ioctx, nspace);
}

// A read after a copy gets what was there before the op, as after any write
static void check_copy_from_and_read(IoCtx& ioctx)
{
  bufferlist source = bl_of(std::string(30000, 's'));
  ASSERT_EQ(0, ioctx.write_full("source", source));
  const std::string before(30, 'a');
  for (const bool exists : {false, true}) {
    for (const bool sparse : {false, true}) {
      const std::string oid = std::string(exists ? "shorter" : "new") +
        (sparse ? "_sparse" : "");
      SCOPED_TRACE(oid);
      if (exists) {
        bufferlist bl = bl_of(before);
        ASSERT_EQ(0, ioctx.write_full(oid, bl));
      }
      RawWriteOperation op;
      op.copy_from("source", ioctx, 0, 0);
      bufferlist out;
      std::map<uint64_t, uint64_t> extents;
      int rval = 1;
      if (sparse) {
        op.raw().sparse_read(0, 20000, &extents, &out, &rval);
      } else {
        op.raw().read(0, 20000, &out, &rval, nullptr);
      }
      const int expected = exists ? 0 : -ENOENT;
      ASSERT_EQ(expected, ioctx.operate(oid, &op, OPERATION_RETURNVEC));
      uint64_t size = 0;
      ASSERT_EQ(expected, ioctx.stat(oid, &size, nullptr));
      if (exists) {
        ASSERT_EQ(0, rval);
        ASSERT_EQ(before, out.to_str());
        ASSERT_EQ(30000u, size);
      }
    }
  }
}

TEST_P(LibRadosMiscPP, CopyFromAndRead) {
  SKIP_IF_CRIMSON();
  check_copy_from_and_read(ioctx);
}

TEST_P(LibRadosMiscECPP, CopyFromAndRead) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_copy_from_and_read(ioctx);
}

// What a CephFS client does for copy_file_range() and a write after it. It
// sends (1, -1) as (truncate_seq, truncate_size) if the file was never
// truncated.
static void check_copy_from2_then_extend(IoCtx& ioctx, const std::string& ns)
{
  for (const uint32_t seq : {0, 1}) {
    const std::string dst = "dst" + stringify(seq);
    bufferlist bl = bl_of(std::string(8192, 's'));
    ASSERT_EQ(0, ioctx.write_full("src", bl));
    RawWriteOperation copy;
    copy.raw().copy_from2(object_t("src"), CEPH_NOSNAP,
                          object_locator_t(ioctx.get_id(), ns), 0,
                          CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ,
                          seq, seq ? -1ULL : 0, 0);
    ASSERT_EQ(0, ioctx.operate(dst, &copy));

    bufferlist more = bl_of(std::string(4096, 'w'));
    RawWriteOperation write;
    write.raw().write(65536, more, -1ULL, 1);
    ASSERT_EQ(0, ioctx.operate(dst, &write));

    bufferlist out;
    ASSERT_EQ(65536 + 4096, ioctx.read(dst, out, 0, 0)) << "seq " << seq;
    ASSERT_EQ(std::string(8192, 's') + std::string(65536 - 8192, '\0') +
              std::string(4096, 'w'), out.to_str()) << "seq " << seq;
  }
}

TEST_P(LibRadosMiscPP, CopyFrom2ThenExtend) {
  SKIP_IF_CRIMSON();
  check_copy_from2_then_extend(ioctx, nspace);
}

TEST_P(LibRadosMiscECPP, CopyFrom2ThenExtend) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_copy_from2_then_extend(ioctx, nspace);
}

// A write that returns more than osd_max_write_op_reply_len fails, and nothing
// of it is seen: not by the next read, and not by the next write either.
static void check_returnvec_overflow(IoCtx& ioctx)
{
  bufferlist big = bl_of(std::string(200, 'B')), bl = bl_of("aaaa");
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  ASSERT_EQ(0, ioctx.setxattr("foo", "big", big));

  for (const bool read_data : {false, true}) {
    bufferlist old = bl_of(std::string(1000, 'a'));
    ASSERT_EQ(0, ioctx.write_full("foo", old));
    RawWriteOperation op;
    op.setxattr("new", bl_of("value"));
    op.write_full(bl_of(std::string(5000, 'b')));
    bufferlist out;
    int rval = 0;
    if (read_data) {
      op.raw().read(0, 200, &out, &rval, nullptr);
    } else {
      op.raw().getxattr("big", &out, &rval);
    }
    ASSERT_EQ(-EOVERFLOW, ioctx.operate("foo", &op, OPERATION_RETURNVEC));
    ASSERT_EQ(-EOVERFLOW, rval);
    ASSERT_EQ(0u, out.length());

    uint64_t size = 0;
    ASSERT_EQ(0, ioctx.stat("foo", &size, nullptr));
    ASSERT_EQ(1000u, size);
    bufferlist data, xattr;
    ASSERT_EQ(1000, ioctx.read("foo", data, 0, 0));
    ASSERT_EQ(std::string(1000, 'a'), data.to_str());
    ASSERT_EQ(-ENODATA, ioctx.getxattr("foo", "new", xattr));
  }

  // A rollback to what the object is now only changes its object info
  uint64_t snap;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
  std::vector<uint64_t> snaps{snap};
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
  RawWriteOperation rollback;
  rollback.selfmanaged_snap_rollback(snap);
  bufferlist out;
  int rval = 0;
  rollback.raw().getxattr("big", &out, &rval);
  ASSERT_EQ(-EOVERFLOW, ioctx.operate("foo", &rollback, OPERATION_RETURNVEC));
  ASSERT_EQ(-EOVERFLOW, rval);
  ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
}

TEST_P(LibRadosMiscPP, ReturnvecOverflow) {
  SKIP_IF_CRIMSON();
  check_returnvec_overflow(ioctx);
}

TEST_P(LibRadosMiscECPP, ReturnvecOverflow) {
  SKIP_IF_CRIMSON();
  check_returnvec_overflow(ioctx);
}

// A rollback or a large copy makes the object from another one. An EC pool
// cannot change that data in the same operation: it has to refuse, not store
// the wrong data.
TEST_P(LibRadosMiscECPP, ChangeAfterRollbackInOneOp) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  bufferlist before = bl_of(std::string(20000, 'b'));
  bufferlist after = bl_of(std::string(30000, 'a'));
  ASSERT_EQ(0, ioctx.write_full("foo", before));
  uint64_t snap;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
  std::vector<uint64_t> snaps{snap};
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
  ASSERT_EQ(0, ioctx.write_full("foo", after));

  const bufferlist change = bl_of(std::string(100, 'c'));
  const std::vector<std::pair<const char*,
                              std::function<void(ObjectWriteOperation&)>>>
    changes{
      {"write", [&] (auto& op) { op.write(5000, change); }},
      {"write_full", [&] (auto& op) { op.write_full(change); }},
      {"truncate", [&] (auto& op) { op.truncate(100); }},
      {"append", [&] (auto& op) { op.append(change); }}};
  for (const auto& [name, add_change] : changes) {
    ObjectWriteOperation op;
    op.selfmanaged_snap_rollback(snap);
    add_change(op);
    ASSERT_EQ(-EOPNOTSUPP, ioctx.operate("foo", &op)) << name;
    bufferlist bl;
    ASSERT_EQ(30000, ioctx.read("foo", bl, 0, 0)) << name;
    ASSERT_EQ(std::string(30000, 'a'), bl.to_str()) << name;
  }

  // In two operations it works
  ObjectWriteOperation rollback;
  rollback.selfmanaged_snap_rollback(snap);
  ASSERT_EQ(0, ioctx.operate("foo", &rollback));
  bufferlist write = change, bl;
  ASSERT_EQ(0, ioctx.write("foo", write, 100, 5000));
  ASSERT_EQ(20000, ioctx.read("foo", bl, 0, 0));
  ASSERT_EQ(std::string(5000, 'b') + std::string(100, 'c') +
            std::string(14900, 'b'), bl.to_str());
  ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
}

// Larger than osd_copyfrom_max_chunk: all but the last part goes to a
// temporary object, which is renamed in the transaction that adds the rest
TEST_P(LibRadosMiscECPP, CopyFromInParts) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  std::string chunk;
  ASSERT_EQ(0, cluster.conf_get("osd_copyfrom_max_chunk", chunk));
  const uint64_t size = std::stoull(chunk) * 2 + 12345;
  std::string data(size, 0);
  for (uint64_t i = 0; i < size; ++i) {
    data[i] = 'a' + (i / 1000 + i) % 26;
  }
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  auto check = [&] (const std::string& expected) {
    bufferlist copied;
    ASSERT_EQ(static_cast<int>(expected.size()),
              ioctx.read("foo.copy", copied, 0, 0));
    // not with ASSERT_EQ, which would print all of it
    ASSERT_TRUE(expected == copied.to_str());
  };
  // One that is new, and one that is there
  for (int again = 0; again < 2; ++again) {
    ObjectWriteOperation op;
    op.copy_from("foo", ioctx, 0, 0);
    ASSERT_EQ(0, ioctx.operate("foo.copy", &op));
    ASSERT_NO_FATAL_FAILURE(check(data));
  }

  const bufferlist change = bl_of(std::string(100, 'C'));
  // This changes data that comes from the temporary object
  ObjectWriteOperation copy_and_write;
  copy_and_write.copy_from("foo", ioctx, 0, 0);
  copy_and_write.write(0, change);
  ASSERT_EQ(-EOPNOTSUPP, ioctx.operate("foo.copy", &copy_and_write));
  ASSERT_NO_FATAL_FAILURE(check(data));

  // This does not
  ObjectWriteOperation copy_and_append;
  copy_and_append.copy_from("foo", ioctx, 0, 0);
  copy_and_append.append(change);
  ASSERT_EQ(0, ioctx.operate("foo.copy", &copy_and_append));
  ASSERT_NO_FATAL_FAILURE(check(data + std::string(100, 'C')));
}

// The rename of the temporary object that a large copy uses cannot be undone
// by a later op of the same operation
static void check_undo_large_copy(Rados& cluster, IoCtx& ioctx)
{
  std::string chunk;
  ASSERT_EQ(0, cluster.conf_get("osd_copyfrom_max_chunk", chunk));
  bufferlist bl = bl_of(std::string(std::stoull(chunk) + 12345, 'l'));
  ASSERT_EQ(0, ioctx.write_full("large", bl));
  bufferlist before = bl_of("before"), after = bl_of("after");
  ASSERT_EQ(0, ioctx.write_full("foo", before));
  uint64_t snap;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
  std::vector<uint64_t> snaps{snap};
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
  ASSERT_EQ(0, ioctx.write_full("foo", after));

  const std::vector<std::pair<const char*,
                              std::function<void(ObjectWriteOperation&)>>>
    undos{
      {"remove", [&] (auto& op) { op.remove(); }},
      {"rollback", [&] (auto& op) { op.selfmanaged_snap_rollback(snap); }}};
  for (const std::string oid : {"foo", "new"}) {
    for (const auto& [name, add_undo] : undos) {
      ObjectWriteOperation op;
      op.copy_from("large", ioctx, 0, 0);
      add_undo(op);
      ASSERT_EQ(-EOPNOTSUPP, ioctx.operate(oid, &op)) << oid << " " << name;
    }
  }
  bufferlist now;
  ASSERT_EQ(5, ioctx.read("foo", now, 0, 0));
  ASSERT_EQ("after", now.to_str());
  ASSERT_EQ(-ENOENT, ioctx.stat("new", nullptr, nullptr));
  ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
}

TEST_P(LibRadosMiscPP, UndoLargeCopyInOneOp) {
  SKIP_IF_CRIMSON();
  check_undo_large_copy(cluster, ioctx);
}

TEST_P(LibRadosMiscECPP, UndoLargeCopyInOneOp) {
  SKIP_IF_CRIMSON();
  check_undo_large_copy(cluster, ioctx);
}

// An op that waits for another object by itself, to copy it or to get a
// reference to it. The number is its position in the vector.
using WaitForObject =
  std::pair<std::string, std::function<void(RawWriteOperation&, int)>>;

// A vector with two of them is refused: it does nothing, and the object can be
// used as before
static void check_wait_for_two_objects(IoCtx& ioctx, const std::string& oid,
                                       const WaitForObject& first,
                                       const WaitForObject& second)
{
  SCOPED_TRACE(oid + ": " + first.first + ", " + second.first);
  bufferlist before;
  ASSERT_LE(0, ioctx.read(oid, before, 0, 0));
  RawWriteOperation op;
  first.second(op, 0);
  second.second(op, 1);
  ASSERT_EQ(-EOPNOTSUPP, ioctx.operate(oid, &op));
  bufferlist now;
  ASSERT_EQ(static_cast<int>(before.length()), ioctx.read(oid, now, 0, 0));
  ASSERT_TRUE(before.contents_equal(now));
  bufferlist value = bl_of("value");
  ASSERT_EQ(0, ioctx.setxattr(oid, "name", value));
}

static void check_wait_twice(Rados& cluster, IoCtx& ioctx,
                             const std::string& ns, bool chunks)
{
  std::string max_chunk;
  ASSERT_EQ(0, cluster.conf_get("osd_copyfrom_max_chunk", max_chunk));
  bufferlist before = bl_of(std::string(20000, 'b')),
    small = bl_of(std::string(30000, 's')),
    large = bl_of(std::string(std::stoull(max_chunk) + 12345, 'l'));
  ASSERT_EQ(0, ioctx.write_full("small", small));
  ASSERT_EQ(0, ioctx.write_full("large", large));

  const object_locator_t oloc(ioctx.get_id(), ns);
  const WaitForObject
    copy{"copy", [&] (auto& op, int) {
      op.copy_from("small", ioctx, 0, 0); }},
    large_copy{"large copy", [&] (auto& op, int) {
      op.copy_from("large", ioctx, 0, 0); }},
    redirect{"redirect", [&] (auto& op, int) {
      op.raw().set_redirect(object_t("small"), CEPH_NOSNAP, oloc, 0,
                            CEPH_OSD_OP_FLAG_WITH_REFERENCE); }},
    chunk{"chunk", [&] (auto& op, int i) {
      op.raw().set_chunk(i * 8192, 8192, oloc, object_t("small"), 0,
                         CEPH_OSD_OP_FLAG_WITH_REFERENCE); }},
    promote{"promote", [&] (auto& op, int) {
      op.raw().tier_promote(); }},
    flush{"flush", [&] (auto& op, int) {
      op.raw().tier_flush(); }};
  std::vector<WaitForObject> waits{copy, large_copy, redirect};
  if (chunks) {
    waits.push_back(chunk);
  }
  ASSERT_EQ(0, ioctx.write_full("foo", before));
  for (const auto& first : waits) {
    for (const auto& second : waits) {
      ASSERT_NO_FATAL_FAILURE(
        check_wait_for_two_objects(ioctx, "foo", first, second));
    }
  }
  // The first one has not started, so it did not get a reference
  bufferlist refs;
  ASSERT_EQ(-ENODATA, ioctx.getxattr("small", "chunk_refs", refs));
  for (const auto& first : waits) {
    // Only as the second one: a flush runs for itself, not as a part of the op
    ASSERT_NO_FATAL_FAILURE(
      check_wait_for_two_objects(ioctx, "foo", first, flush));
  }

  // The object is a redirect first, and has its own copy in the end. Both read
  // the same.
  ASSERT_EQ(0, ioctx.write_full("promoted", before));
  RawWriteOperation make_redirect;
  make_redirect.raw().set_redirect(object_t("small"), CEPH_NOSNAP, oloc, 0, 0);
  ASSERT_EQ(0, ioctx.operate("promoted", &make_redirect));
  ASSERT_NO_FATAL_FAILURE(
    check_wait_for_two_objects(ioctx, "promoted", copy, promote));
  ASSERT_NO_FATAL_FAILURE(
    check_wait_for_two_objects(ioctx, "promoted", promote, copy));
  // so that the end of the test can remove the object itself
  RawWriteOperation unset;
  unset.raw().unset_manifest();
  ASSERT_EQ(0, ioctx.operate("promoted", &unset));

  if (chunks) {
    // Only the older of two snapshots has a chunk, so a rollback to it needs a
    // reference
    ASSERT_EQ(0, ioctx.write_full("old", before));
    RawWriteOperation set_chunk;
    chunk.second(set_chunk, 0);
    ASSERT_EQ(0, ioctx.operate("old", &set_chunk));
    std::vector<uint64_t> snaps;
    for (int i = 0; i < 2; ++i) {
      uint64_t snap;
      ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
      snaps.insert(snaps.begin(), snap);
      ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
      ASSERT_EQ(0, ioctx.write("old", before, before.length(), 0));
    }
    const WaitForObject rollback{"rollback", [&] (auto& op, int) {
      op.selfmanaged_snap_rollback(snaps.back()); }};
    ASSERT_NO_FATAL_FAILURE(
      check_wait_for_two_objects(ioctx, "old", copy, rollback));
    ASSERT_NO_FATAL_FAILURE(
      check_wait_for_two_objects(ioctx, "old", rollback, copy));
    for (const uint64_t snap : snaps) {
      ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
    }
  }
}

TEST_P(LibRadosMiscPP, WaitTwiceInOneOp) {
  SKIP_IF_CRIMSON();
  check_wait_twice(cluster, ioctx, nspace, true);
}

TEST_P(LibRadosMiscECPP, WaitTwiceInOneOp) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  // an EC pool has no chunks
  check_wait_twice(cluster, ioctx, nspace, false);
}

// An op that needs no new reference does not wait, so another op can. This is so
// when the snapshot next to the object has the same chunk.
TEST_P(LibRadosMiscPP, WaitOnceWithSharedChunks) {
  SKIP_IF_CRIMSON();
  const std::string data = std::string(4096, '1') + std::string(4096, '2') +
    std::string(4096, '3');
  bufferlist bl = bl_of(data), newer = bl_of(std::string(12288, 'n'));
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  auto set_chunk = [&] (RawWriteOperation& op, int i, const std::string& chunk) {
    op.raw().set_chunk(i * 4096, 4096, object_locator_t(ioctx.get_id(), nspace),
                       object_t(chunk), 0, CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  };
  std::map<std::string, bufferlist> refs;
  for (int i = 0; i < 2; ++i) {
    const std::string chunk = "shared" + std::to_string(i);
    bufferlist chunk_bl = bl_of(data.substr(i * 4096, 4096));
    ASSERT_EQ(0, ioctx.write_full(chunk, chunk_bl));
    RawWriteOperation op;
    set_chunk(op, i, chunk);
    ASSERT_EQ(0, ioctx.operate("foo", &op));
    ASSERT_LT(0, ioctx.getxattr(chunk, CHUNK_REFCOUNT_ATTR, refs[chunk]));
  }
  for (const std::string chunk : {"other1", "other2"}) {
    bufferlist chunk_bl = bl_of(std::string(4096, 'o'));
    ASSERT_EQ(0, ioctx.write_full(chunk, chunk_bl));
  }
  uint64_t snap;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
  std::vector<uint64_t> snaps{snap};
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));

  // From here on only the snapshot has the chunks
  ASSERT_EQ(0, ioctx.write_full("foo", newer));
  RawWriteOperation none_waits;
  set_chunk(none_waits, 0, "shared0");
  set_chunk(none_waits, 1, "shared1");
  ASSERT_EQ(0, ioctx.operate("foo", &none_waits));

  ASSERT_EQ(0, ioctx.write_full("foo", newer));
  RawWriteOperation second_waits;
  set_chunk(second_waits, 0, "shared0");
  set_chunk(second_waits, 1, "other1");
  ASSERT_EQ(0, ioctx.operate("foo", &second_waits));

  ASSERT_EQ(0, ioctx.write_full("foo", newer));
  RawWriteOperation after_rollback;
  after_rollback.selfmanaged_snap_rollback(snap);
  set_chunk(after_rollback, 2, "other2");
  ASSERT_EQ(0, ioctx.operate("foo", &after_rollback));
  bufferlist now;
  ASSERT_EQ(static_cast<int>(bl.length()), ioctx.read("foo", now, 0, 0));
  ASSERT_TRUE(bl.contents_equal(now));

  for (const auto& [chunk, before] : refs) {
    bufferlist after;
    ASSERT_LT(0, ioctx.getxattr(chunk, CHUNK_REFCOUNT_ATTR, after));
    ASSERT_TRUE(before.contents_equal(after)) << chunk;
  }
  ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
}

// A copy replaces the chunks of an object like any other data
TEST_P(LibRadosMiscPP, CopyFromToObjectWithChunk) {
  SKIP_IF_CRIMSON();
  bufferlist bl = bl_of(std::string(8192, 'a'));
  bufferlist source = bl_of(std::string(20000, 's'));
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  ASSERT_EQ(0, ioctx.write_full("chunk", bl));
  ASSERT_EQ(0, ioctx.write_full("source", source));
  RawWriteOperation set_chunk;
  set_chunk.raw().set_chunk(0, 8192, object_locator_t(ioctx.get_id(), nspace),
                            object_t("chunk"), 0,
                            CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  ASSERT_EQ(0, ioctx.operate("foo", &set_chunk));

  ObjectWriteOperation copy;
  copy.copy_from("source", ioctx, 0, 0);
  ASSERT_EQ(0, ioctx.operate("foo", &copy));
  bufferlist now;
  ASSERT_EQ(20000, ioctx.read("foo", now, 0, 0));
  ASSERT_TRUE(source.contents_equal(now));

  // The OSD drops the reference after the reply. It was the only one, which
  // removes the chunk.
  int r = 0;
  for (int i = 0; i < 60 && r == 0; ++i) {
    r = ioctx.stat("chunk", nullptr, nullptr);
    if (r == 0) {
      sleep(1);
    }
  }
  ASSERT_EQ(-ENOENT, r);
}

// The same after a rollback to a snapshot, both with the chunk of the object
TEST_P(LibRadosMiscPP, CopyFromAfterRollbackToChunk) {
  SKIP_IF_CRIMSON();
  const std::string data(8192, 'a'), source(20000, 's');
  bufferlist bl = bl_of(data), source_bl = bl_of(source),
    newer = bl_of(std::string(4096, 'n'));
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  ASSERT_EQ(0, ioctx.write_full("chunk", bl));
  ASSERT_EQ(0, ioctx.write_full("source", source_bl));
  RawWriteOperation set_chunk;
  set_chunk.raw().set_chunk(0, 4096, object_locator_t(ioctx.get_id(), nspace),
                            object_t("chunk"), 0,
                            CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  ASSERT_EQ(0, ioctx.operate("foo", &set_chunk));
  uint64_t snap;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
  std::vector<uint64_t> snaps{snap};
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
  ASSERT_EQ(0, ioctx.write("foo", newer, newer.length(), 4096));

  ObjectWriteOperation rollback_and_copy;
  rollback_and_copy.selfmanaged_snap_rollback(snap);
  rollback_and_copy.copy_from("source", ioctx, 0, 0);
  ASSERT_EQ(0, ioctx.operate("foo", &rollback_and_copy));
  bufferlist now;
  ASSERT_EQ(20000, ioctx.read("foo", now, 0, 0));
  ASSERT_TRUE(source_bl.contents_equal(now));
  IoCtx at_snap;
  at_snap.dup(ioctx);
  at_snap.snap_set_read(snap);
  bufferlist old;
  ASSERT_EQ(8192, at_snap.read("foo", old, 0, 0));
  ASSERT_TRUE(bl.contents_equal(old));
  ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
}

// A promote writes to the object by itself, so no other op can be with it
static void check_promote_with_read(IoCtx& ioctx, const std::string& ns,
                                    bool chunks)
{
  bufferlist bl = bl_of(std::string(8192, 's'));
  ASSERT_EQ(0, ioctx.write_full("target", bl));
  const object_locator_t oloc(ioctx.get_id(), ns);
  std::vector<std::pair<std::string,
                        std::function<void(RawWriteOperation&)>>> manifests{
    {"redirect", [&] (auto& op) {
      op.raw().set_redirect(object_t("target"), CEPH_NOSNAP, oloc, 0, 0); }}};
  if (chunks) {
    manifests.emplace_back("chunk", [&] (auto& op) {
      op.raw().set_chunk(0, 8192, oloc, object_t("target"), 0,
                         CEPH_OSD_OP_FLAG_WITH_REFERENCE); });
  }
  bufferlist out;
  const std::vector<std::pair<const char*,
                              std::function<void(RawWriteOperation&)>>> reads{
    {"read", [&] (auto& op) { op.raw().read(0, 10, &out, nullptr, nullptr); }},
    {"cmpxattr", [&] (auto& op) {
      op.cmpxattr("name", LIBRADOS_CMPXATTR_OP_EQ, bufferlist()); }}};
  for (const auto& [oid, make_manifest] : manifests) {
    ASSERT_EQ(0, ioctx.write_full(oid, bl));
    RawWriteOperation make;
    make_manifest(make);
    ASSERT_EQ(0, ioctx.operate(oid, &make));
    for (const auto& [name, add_read] : reads) {
      SCOPED_TRACE(oid + ": " + name);
      RawWriteOperation op;
      add_read(op);
      op.tier_promote();
      ASSERT_EQ(-EOPNOTSUPP, ioctx.operate(oid, &op));
    }
    SCOPED_TRACE(oid);
    ObjectWriteOperation promote;
    promote.tier_promote();
    ASSERT_EQ(0, ioctx.operate(oid, &promote));
    bufferlist now;
    ASSERT_EQ(8192, ioctx.read(oid, now, 0, 0));
    ASSERT_TRUE(bl.contents_equal(now));
    // so that the end of the test can remove the object itself. The promote of a
    // redirect has made an ordinary object of it already.
    ObjectWriteOperation unset;
    unset.unset_manifest();
    ASSERT_EQ(oid == "redirect" ? -EOPNOTSUPP : 0, ioctx.operate(oid, &unset));
  }
}

TEST_P(LibRadosMiscPP, PromoteWithRead) {
  SKIP_IF_CRIMSON();
  check_promote_with_read(ioctx, nspace, true);
}

TEST_P(LibRadosMiscECPP, PromoteWithRead) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  // an EC pool has no chunks
  check_promote_with_read(ioctx, nspace, false);
}

// Every write to an object gets a new version, also when it was deleted
// while writes to it were in flight. The user version of a PG is larger than
// its version once it has a copy of an object that was written more often.
TEST_P(LibRadosMiscECPP, UserVersionsDoNotRepeat) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  uint32_t foo_pg;
  ASSERT_EQ(0, ioctx.get_object_pg_hash_position2("foo", &foo_pg));
  // One object in another PG, and one in the PG of "foo"
  std::string source, big;
  for (int i = 0; source.empty() || big.empty(); ++i) {
    ASSERT_LT(i, 1000);
    const std::string name = "object" + std::to_string(i);
    uint32_t pg;
    ASSERT_EQ(0, ioctx.get_object_pg_hash_position2(name, &pg));
    (pg == foo_pg ? big : source) = name;
  }
  const bufferlist small = bl_of(std::string(100, 'x'));
  for (int i = 0; i < 200; ++i) {
    bufferlist bl = small;
    ASSERT_EQ(0, ioctx.write_full(source, bl));
  }
  ObjectWriteOperation op;
  op.copy_from(source, ioctx, 0, 0);
  ASSERT_EQ(0, ioctx.operate("foo", &op));

  // The start of this object is no longer in the cache of an OSD, so a small
  // write there has to read first. The writes of the PG that come after it
  // wait for that, and only then are they logged.
  const uint64_t piece = 4 << 20;
  for (uint64_t off = 0; off < 6 * piece; off += piece) {
    bufferlist bl = bl_of(std::string(piece, 'b'));
    ASSERT_EQ(0, ioctx.write(big, bl, piece, off));
  }

  std::vector<std::unique_ptr<AioCompletion>> completions, big_completions;
  for (int i = 0; i < 99; ++i) {
    if (i % 3 == 0) {
      big_completions.emplace_back(cluster.aio_create_completion());
      ASSERT_EQ(0, ioctx.aio_write(big, big_completions.back().get(),
                                   small, 100, i / 3 * (256 << 10) + 10));
    }
    completions.emplace_back(cluster.aio_create_completion());
    if (i % 3 == 1) {
      ASSERT_EQ(0, ioctx.aio_remove("foo", completions.back().get()));
    } else {
      ASSERT_EQ(0, ioctx.aio_write("foo", completions.back().get(),
                                   small, 100, 10 + 50 * (i % 3)));
    }
  }
  uint64_t last = 0;
  for (auto &c : completions) {
    ASSERT_EQ(0, c->wait_for_complete());
    ASSERT_EQ(0, c->get_return_value());
    EXPECT_LT(last, c->get_version64());
    last = c->get_version64();
  }
  for (auto &c : big_completions) {
    ASSERT_EQ(0, c->wait_for_complete());
    ASSERT_EQ(0, c->get_return_value());
  }
}

// A read in an op that makes the object, or more of it, gets what was there
// before. An EC pool starts the read when the other ops have run.
static void check_extend_and_read(IoCtx& ioctx)
{
  const std::string before(30, 'a');
  struct {
    const char *name;
    bool exists;
    uint64_t offset, length;
    int result;
    std::string expected;
  } const cases[] = {
    {"new object", false, 0, 50, -ENOENT, ""},
    {"behind the old end", true, 65536, 50, 0, ""},
    {"over the old end", true, 0, 50000, 0, before}};
  for (const auto& c : cases) {
    for (const bool sparse : {false, true}) {
      const std::string oid = std::string(c.name) + (sparse ? " sparse" : "");
      SCOPED_TRACE(oid);
      if (c.exists) {
        bufferlist bl = bl_of(before);
        ASSERT_EQ(0, ioctx.write_full(oid, bl));
      }
      RawWriteOperation op;
      op.write_full(bl_of(std::string(100000, 'b')));
      bufferlist out;
      std::map<uint64_t, uint64_t> extents;
      int rval = 1;
      if (sparse) {
        op.raw().sparse_read(c.offset, c.length, &extents, &out, &rval);
      } else {
        op.raw().read(c.offset, c.length, &out, &rval, nullptr);
      }
      ASSERT_EQ(c.result, ioctx.operate(oid, &op, OPERATION_RETURNVEC));
      uint64_t size = 0;
      ASSERT_EQ(c.result, ioctx.stat(oid, &size, nullptr));
      if (c.result == 0) {
        ASSERT_EQ(0, rval);
        ASSERT_EQ(c.expected, out.to_str());
        ASSERT_EQ(100000u, size);
      }
    }
  }
}

TEST_P(LibRadosMiscPP, ExtendAndRead) {
  SKIP_IF_CRIMSON();
  check_extend_and_read(ioctx);
}

TEST_P(LibRadosMiscECPP, ExtendAndRead) {
  SKIP_IF_CRIMSON();
  check_extend_and_read(ioctx);
}

// The same for the other ops that read, and for a class method
static void check_extend_and_compare(IoCtx& ioctx, bool class_can_read)
{
  const std::string before(30, 'a');
  const std::string and_zeros = before + std::string(50000 - 30, '\0');
  bufferlist crc, in, out;
  encode(static_cast<uint32_t>(-1), crc);
  using AddRead = std::function<void(RawWriteOperation&)>;
  auto compare = [] (uint64_t off, const std::string& with) -> AddRead {
    return [=] (auto& op) { op.cmpext(off, bl_of(with), nullptr); };
  };
  auto checksum = [&] (uint64_t off, uint64_t len) -> AddRead {
    return [&crc, &out, off, len] (auto& op) {
      op.raw().checksum(CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C, crc, off, len, 0,
                        &out, nullptr, nullptr);
    };
  };
  struct Case {
    std::string name;
    bool exists;
    AddRead add_read;
    int result;
  };
  std::vector<Case> cases{
    {"compare new", false, compare(0, std::string(50, '\0')), 0},
    {"compare behind", true, compare(65536, std::string(50, '\0')), 0},
    {"compare over", true, compare(0, and_zeros), 0},
    {"compare written", true, compare(65536, std::string(50, 'b')),
     -MAX_ERRNO},
    {"checksum new", false, checksum(0, 50), -ENOENT},
    {"checksum behind", true, checksum(65536, 50), -EINVAL},
    {"checksum over", true, checksum(0, 50000), -EINVAL}};
  if (class_can_read) {
    // It reads more than the object had before
    AddRead call = [&] (auto& op) {
      op.raw().call("hello", "replay", in, &out, nullptr, nullptr); };
    cases.push_back({"class new", false, call, -ENOENT});
    cases.push_back({"class over", true, call, 0});
  }
  bufferlist before_bl = bl_of(before);
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    if (c.exists) {
      ASSERT_EQ(0, ioctx.write_full(c.name, before_bl));
    }
    RawWriteOperation op;
    op.write_full(bl_of(std::string(100000, 'b')));
    out.clear();
    c.add_read(op);
    ASSERT_EQ(c.result, ioctx.operate(c.name, &op, OPERATION_RETURNVEC));
    uint64_t size = 0;
    const int r = ioctx.stat(c.name, &size, nullptr);
    if (c.result == 0) {
      ASSERT_EQ(0, r);
      ASSERT_EQ(100000u, size);
    } else if (c.exists) {
      ASSERT_EQ(0, r);
      ASSERT_EQ(30u, size);
    } else {
      ASSERT_EQ(-ENOENT, r);
    }
    if (c.name == "class over") {
      ASSERT_EQ(before, out.to_str());
    }
  }

  // New data of the same size has another checksum
  ASSERT_EQ(0, ioctx.write_full("same size", before_bl));
  bufferlist expected;
  RawReadOperation read;
  read.raw().checksum(CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C, crc, 0, 30, 0,
                      &expected, nullptr, nullptr);
  ASSERT_EQ(0, ioctx.operate("same size", &read, nullptr));
  for (const auto& add_read : {checksum(0, 30), compare(0, before)}) {
    ASSERT_EQ(0, ioctx.write_full("same size", before_bl));
    RawWriteOperation op;
    op.write_full(bl_of(std::string(30, 'b')));
    out.clear();
    add_read(op);
    ASSERT_EQ(0, ioctx.operate("same size", &op, OPERATION_RETURNVEC));
    if (out.length()) {
      ASSERT_TRUE(expected.contents_equal(out));
    }
  }

  // A client that knows of a newer truncate, to more than the object has
  ASSERT_EQ(0, ioctx.write_full("truncate", before_bl));
  RawReadOperation newer;
  bufferlist and_zeros_bl = bl_of(and_zeros);
  newer.raw().cmpext(0, and_zeros_bl, nullptr);
  newer.raw().ops[0].op.extent.truncate_size = 40000;
  newer.raw().ops[0].op.extent.truncate_seq = 1;
  ASSERT_EQ(0, ioctx.operate("truncate", &newer, nullptr));
}

TEST_P(LibRadosMiscPP, ExtendAndCompare) {
  SKIP_IF_CRIMSON();
  check_extend_and_compare(ioctx, true);
}

TEST_P(LibRadosMiscECPP, ExtendAndCompare) {
  SKIP_IF_CRIMSON();
  // the other EC pools do not let a class read data
  check_extend_and_compare(ioctx, fast_ec);
}

// An update of a tmap: add key with this value
static bufferlist tmap_set(const std::string& key, const std::string& val)
{
  bufferlist bl;
  encode((__u8)CEPH_OSD_TMAP_SET, bl);
  encode(key, bl);
  encode(bl_of(val), bl);
  return bl;
}

// The write of the changed tmap fails
TEST_P(LibRadosMiscPP, TmapUpdateTooLarge) {
  SKIP_IF_CRIMSON();
  std::string max;
  ASSERT_EQ(0, cluster.conf_get("osd_max_object_size", max));
  const size_t len = std::stoull(max) * 5 / 8;
  bufferlist set = tmap_set("a", std::string(len, '1'));
  ASSERT_EQ(0, ioctx.tmap_update("foo", set));
  uint64_t size;
  ASSERT_EQ(0, ioctx.stat("foo", &size, nullptr));
  ASSERT_LT(len, size);

  set = tmap_set("b", std::string(len, '2'));
  ASSERT_EQ(-EFBIG, ioctx.tmap_update("foo", set));
  // Keys out of order take another way through the code
  set = tmap_set("c", std::string(len, '3'));
  set.append(tmap_set("b", "4"));
  ASSERT_EQ(-EFBIG, ioctx.tmap_update("foo", set));
  uint64_t size_after;
  ASSERT_EQ(0, ioctx.stat("foo", &size_after, nullptr));
  ASSERT_EQ(size, size_after);
}

// An ordered read that comes after a write sees it, so it must be answered
// after it: a write that is not committed can still be lost.
static void check_ordered_read_waits_for_commit(const std::string& pool_name)
{
  // Of its own, with one thread, so that completions keep their order
  Rados cluster;
  ASSERT_EQ("", connect_cluster_pp(cluster, {{"librados_thread_count", "1"}}));
  IoCtx ioctx;
  ASSERT_EQ(0, cluster.ioctx_create(pool_name.c_str(), ioctx));

  const uint64_t len = 16384;
  for (int i = 0; i < 100; ++i) {
    bufferlist bl = bl_of(std::string(len, 'a' + i % 26));
    auto write = std::unique_ptr<AioCompletion>{
      Rados::aio_create_completion()};
    ASSERT_EQ(0, ioctx.aio_write("foo", write.get(), bl, len, i * len));

    uint64_t size = 0;
    ObjectReadOperation op;
    bufferlist in, out;
    if (i % 2) {
      op.stat(&size, nullptr, nullptr);
    } else {
      op.exec(cls::version::method::read, in, &out, nullptr);
    }
    auto read = std::unique_ptr<AioCompletion>{
      Rados::aio_create_completion()};
    ASSERT_EQ(0, ioctx.aio_operate("foo", read.get(), &op,
				   OPERATION_ORDER_READS_WRITES, nullptr));
    read->wait_for_complete();
    ASSERT_EQ(0, read->get_return_value());
    ASSERT_TRUE(write->is_complete()) << "op " << i;
    ASSERT_EQ(0, write->get_return_value());
    if (i % 2) {
      ASSERT_EQ((i + 1) * len, size);
    }
  }
  ASSERT_EQ(0, ioctx.remove("foo"));
}

TEST_P(LibRadosMiscPP, OrderedReadWaitsForCommit) {
  SKIP_IF_CRIMSON();
  check_ordered_read_waits_for_commit(pool_name);
}

TEST_P(LibRadosMiscECPP, OrderedReadWaitsForCommit) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_ordered_read_waits_for_commit(pool_name);
}

static void check_object(IoCtx& ioctx, const std::string& oid,
                         const std::string& data)
{
  bufferlist bl;
  ASSERT_EQ((int)data.size(), ioctx.read(oid, bl, 0, 0));
  ASSERT_EQ(data, bl.to_str());
}

// The copy gets the truncate_seq and truncate_size given to copy_from2(), so a
// write from before that truncate cannot make it larger.
static void check_copy_from2_truncate_seq(IoCtx& ioctx)
{
  const std::string data(8192, 'a');
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full("src", bl));
  ObjectWriteOperation copy;
  copy.copy_from2("src", ioctx, 0, 5, data.size(), 0);
  ASSERT_EQ(0, ioctx.operate("dst", &copy));
  // librados writes with a truncate_seq of 0
  ASSERT_EQ(0, ioctx.write("dst", bl, bl.length(), data.size()));
  check_object(ioctx, "dst", data);
}

TEST_P(LibRadosMiscPP, CopyFrom2TruncateSeq) {
  SKIP_IF_CRIMSON();
  check_copy_from2_truncate_seq(ioctx);
}

TEST_P(LibRadosMiscECPP, CopyFrom2TruncateSeq) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_copy_from2_truncate_seq(ioctx);
}

// A copy that fails says so in the result of its own op too
static void check_copy_error_of_op(IoCtx& ioctx)
{
  RawWriteOperation copy;
  copy.create(false);
  copy.copy_from("nosuch", ioctx, 0, 0);
  int rval[2] = {1, 1};
  copy.raw().out_rval[0] = &rval[0];
  copy.raw().out_rval[1] = &rval[1];
  ASSERT_EQ(-ENOENT, ioctx.operate("dst", &copy));
  ASSERT_EQ(0, rval[0]);
  ASSERT_EQ(-ENOENT, rval[1]);
}

TEST_P(LibRadosMiscPP, CopyErrorOfOp) {
  SKIP_IF_CRIMSON();
  check_copy_error_of_op(ioctx);
}

TEST_P(LibRadosMiscECPP, CopyErrorOfOp) {
  SKIP_IF_CRIMSON();
  check_copy_error_of_op(ioctx);
}

// The same goes for an op that waits for a reference count to change
TEST_P(LibRadosMiscPP, ReferenceErrorOfOp) {
  SKIP_IF_CRIMSON();
  const std::string data = "hi there";
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  ASSERT_EQ(0, ioctx.write_full("target", bl));
  bufferlist bad = bl_of("not a reference count");
  ASSERT_EQ(0, ioctx.setxattr("target", CHUNK_REFCOUNT_ATTR, bad));

  RawWriteOperation op;
  op.set_redirect("target", ioctx, 0, CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  int rval = 1;
  op.raw().out_rval[0] = &rval;
  ASSERT_EQ(-EIO, ioctx.operate("foo", &op));
  ASSERT_EQ(-EIO, rval);
  check_object(ioctx, "foo", data);
}

// A chunk that does not start at 0, with a target whose reference count cannot
// be changed
TEST_P(LibRadosMiscPP, SetChunkReferenceError) {
  SKIP_IF_CRIMSON();
  const std::string data = "hi there";
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  ASSERT_EQ(0, ioctx.write_full("target", bl));
  bufferlist bad = bl_of("not a reference count");
  ASSERT_EQ(0, ioctx.setxattr("target", CHUNK_REFCOUNT_ATTR, bad));

  ObjectReadOperation op;
  op.set_chunk(2, 2, ioctx, "target", 0, CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  auto completion = std::unique_ptr<AioCompletion>{
    Rados::aio_create_completion()};
  ASSERT_EQ(0, ioctx.aio_operate("foo", completion.get(), &op,
				 OPERATION_NOFLAG, nullptr));
  for (int i = 0; i < 30 && !completion->is_complete(); ++i) {
    sleep(1);
  }
  if (!completion->is_complete()) {
    ioctx.aio_cancel(completion.get());
    completion->wait_for_complete();
    FAIL() << "no answer";
  }
  ASSERT_EQ(-EIO, completion->get_return_value());
  // foo is not blocked
  check_object(ioctx, "foo", data);
}

// Set the truncate_seq and truncate_size of the last op, as CephFS does
static void set_truncate(RawWriteOperation& op, uint32_t seq, uint64_t size)
{
  auto& extent = op.raw().ops.back().op.extent;
  extent.truncate_seq = seq;
  extent.truncate_size = size;
}

// A TRUNCATE whose two sizes differ is an error, a ZERO does not use the second
static void check_truncate_to_two_sizes(IoCtx& ioctx)
{
  const std::string data(8192, 'a');
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full("foo", bl));

  RawWriteOperation truncate;
  truncate.truncate(4096);
  set_truncate(truncate, 5, 0);
  ASSERT_EQ(-EINVAL, ioctx.operate("foo", &truncate));
  check_object(ioctx, "foo", data);

  RawWriteOperation zero;
  zero.zero(4096, 4096);
  set_truncate(zero, 5, 0);
  ASSERT_EQ(0, ioctx.operate("foo", &zero));
  check_object(ioctx, "foo", data.substr(0, 4096));

  // truncate_seq is still 0, or this would be an old write past the end
  bufferlist more = bl_of(std::string(4096, 'b'));
  ASSERT_EQ(0, ioctx.write("foo", more, 4096, 4096));
  check_object(ioctx, "foo", data.substr(0, 4096) + std::string(4096, 'b'));
}

TEST_P(LibRadosMiscPP, TruncateToTwoSizes) {
  SKIP_IF_CRIMSON();
  check_truncate_to_two_sizes(ioctx);
}

TEST_P(LibRadosMiscECPP, TruncateToTwoSizes) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_truncate_to_two_sizes(ioctx);
}

// A write that comes before a truncate to more than an object can have
static void check_write_before_huge_truncate(IoCtx& ioctx)
{
  const std::string data(8192, 'a');
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full("foo", bl));

  uint32_t seq = 5;
  for (uint64_t truncate_size : {1ull << 40, 200ull << 20}) {
    RawWriteOperation write;
    write.write(0, bl_of(std::string(4096, 'b')));
    set_truncate(write, seq++, truncate_size);
    ASSERT_EQ(0, ioctx.operate("foo", &write));
    check_object(ioctx, "foo", std::string(4096, 'b') + data.substr(0, 4096));
  }

  // A write from before that is kept as a whole, also behind the end
  RawWriteOperation older;
  older.write(6144, bl_of(std::string(4096, 'o')));
  set_truncate(older, 3, 4096);
  ASSERT_EQ(0, ioctx.operate("foo", &older));
  check_object(ioctx, "foo", std::string(4096, 'b') + data.substr(0, 2048) +
	       std::string(4096, 'o'));

  // One that an object can have still makes the object as large as that
  RawWriteOperation write;
  write.write(0, bl_of(std::string(4096, 'c')));
  set_truncate(write, seq, 12288);
  ASSERT_EQ(0, ioctx.operate("foo", &write));
  const std::string now = std::string(4096, 'c') + data.substr(0, 2048) +
    std::string(4096, 'o') + std::string(2048, '\0');
  check_object(ioctx, "foo", now);
  // and then what an older write has behind the end was cut off
  RawWriteOperation too_old;
  too_old.write(12288, bl_of(std::string(4096, 'd')));
  set_truncate(too_old, 3, 4096);
  ASSERT_EQ(0, ioctx.operate("foo", &too_old));
  check_object(ioctx, "foo", now);

  // The same if the write with the huge truncate_size makes the object
  RawWriteOperation create;
  create.write(0, bl_of(std::string(4096, 'c')));
  set_truncate(create, 5, 200ull << 20);
  ASSERT_EQ(0, ioctx.operate("new", &create));
  check_object(ioctx, "new", std::string(4096, 'c'));
  RawWriteOperation older_than_create;
  older_than_create.write(8192, bl_of(std::string(4096, 'o')));
  set_truncate(older_than_create, 3, 4096);
  ASSERT_EQ(0, ioctx.operate("new", &older_than_create));
  check_object(ioctx, "new", std::string(4096, 'c') + std::string(4096, '\0') +
	       std::string(4096, 'o'));
}

TEST_P(LibRadosMiscPP, WriteBeforeHugeTruncate) {
  SKIP_IF_CRIMSON();
  check_write_before_huge_truncate(ioctx);
}

TEST_P(LibRadosMiscECPP, WriteBeforeHugeTruncate) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_write_before_huge_truncate(ioctx);
}

TEST_P(LibRadosMiscPP, TmapUpdateBadInput) {
  SKIP_IF_CRIMSON();
  // Here comes a new header, but it does not
  bufferlist no_header = bl_of(std::string(1, CEPH_OSD_TMAP_HDR));
  ASSERT_EQ(-EINVAL, ioctx.tmap_update("foo", no_header));

  // The object is not a tmap, or has more in it than its count of keys says.
  // Keys out of order take another way through the code.
  bufferlist more_than_keys;
  encode(bufferlist(), more_than_keys);
  encode((uint32_t)0, more_than_keys);
  encode(std::string("key"), more_than_keys);
  encode(bl_of("val"), more_than_keys);
  for (auto& data : {bl_of(std::string(100, '\xff')), more_than_keys}) {
    bufferlist bl = data;
    ASSERT_EQ(0, ioctx.write_full("foo", bl));
    bufferlist set = tmap_set("b", "1");
    set.append(tmap_set("a", "2"));
    ASSERT_EQ(-EINVAL, ioctx.tmap_update("foo", set));
    check_object(ioctx, "foo", data.to_str());
  }
}

TEST_P(LibRadosMiscPP, TmapPutBadInput) {
  SKIP_IF_CRIMSON();
  auto put = [this] (const bufferlist& tmap) {
    bufferlist bl = tmap;
    RawWriteOperation op;
    op.raw().add_data(CEPH_OSD_OP_TMAPPUT, 0, bl.length(), bl);
    return ioctx.operate("foo", &op);
  };
  using keys_t = std::vector<std::pair<std::string, bufferlist>>;
  auto tmap_of = [] (const keys_t& keys) {
    bufferlist bl;
    encode(bl_of("header"), bl);
    encode(keys, bl);
    return bl;
  };

  const bufferlist sorted = tmap_of({{"a", bl_of("1")}, {"b", bl_of("2")}});
  ASSERT_EQ(0, put(sorted));
  check_object(ioctx, "foo", sorted.to_str());

  // Ends within the header, or within a key
  bufferlist part;
  for (unsigned len : {6u, sorted.length() - 3}) {
    part.substr_of(sorted, 0, len);
    ASSERT_EQ(-EINVAL, put(part));
  }

  // Out of order, with something after the last key
  bufferlist unsorted = tmap_of({{"b", bl_of("3")}, {"a", bl_of("4")}});
  unsorted.append("x");
  ASSERT_EQ(-EINVAL, put(unsorted));
  check_object(ioctx, "foo", sorted.to_str());

  // Out of order, with a key that occurs twice: the first one counts
  ASSERT_EQ(0, put(tmap_of({{"b", bl_of("5")}, {"a", bl_of("6")},
			    {"a", bl_of("7")}})));
  check_object(ioctx, "foo",
	       tmap_of({{"a", bl_of("6")}, {"b", bl_of("5")}}).to_str());
}

// Ops with less data than the names and values that they should have. The OSD
// must answer them, and must be able to print them after that.
static void check_too_little_data(Rados& cluster, IoCtx& ioctx,
				  const std::string& pool_name,
				  const std::string& nspace)
{
  bufferlist bl = bl_of("value");
  ASSERT_EQ(0, ioctx.setxattr("foo", "name", bl));

  bufferlist out;
  RawReadOperation getxattr;
  getxattr.getxattr("name", &out, nullptr);
  getxattr.raw().ops[0].op.xattr.name_len = 10;
  ASSERT_EQ(-EINVAL, ioctx.operate("foo", &getxattr, nullptr));

  RawReadOperation cmpxattr;
  cmpxattr.cmpxattr("name", CEPH_OSD_CMPXATTR_OP_EQ, bl);
  cmpxattr.raw().ops[0].op.xattr.value_len = 10;
  ASSERT_EQ(-EINVAL, ioctx.operate("foo", &cmpxattr, nullptr));

  RawWriteOperation setxattr;
  setxattr.setxattr("name", bl);
  setxattr.raw().ops[0].op.xattr.value_len = 10;
  ASSERT_EQ(-EINVAL, ioctx.operate("foo", &setxattr));

  RawWriteOperation rmxattr;
  rmxattr.rmxattr("name");
  rmxattr.raw().ops[0].op.xattr.name_len = 0xffffffff;
  ASSERT_EQ(-EINVAL, ioctx.operate("foo", &rmxattr));

  for (auto [class_len, method_len, indata_len] :
	 {std::tuple{200, 4, 0}, {7, 200, 0}, {7, 4, 1}}) {
    RawReadOperation call;
    bufferlist in;
    call.exec(cls::version::method::read, in, &out, nullptr);
    auto& cls = call.raw().ops[0].op.cls;
    ASSERT_EQ(7, cls.class_len);
    ASSERT_EQ(4, cls.method_len);
    cls.class_len = class_len;
    cls.method_len = method_len;
    cls.indata_len = indata_len;
    ASSERT_EQ(-EINVAL, ioctx.operate("foo", &call, nullptr));
  }

  // Names that are longer than 255 bytes together
  RawReadOperation long_name;
  const std::string name(200, 'n');
  bufferlist in = bl_of("input");
  long_name.raw().call(name.c_str(), name.c_str(), in);
  ASSERT_EQ(-EOPNOTSUPP, ioctx.operate("foo", &long_name, nullptr));

  // The OSD can print them.  Only the one that got them has them in its history,
  // so this cannot be done where OSDs are stopped during the test.
  if (!std::getenv("CEPH_TEST_EXTERNAL_ERROR_INJECT")) {
    ceph::consistency::RadosCommands commands(cluster);
    const int primary = commands.get_primary_osd(pool_name, "foo", nspace);
    bufferlist history;
    ASSERT_EQ(0, cluster.osd_command(primary,
				     R"({"prefix": "dump_historic_ops"})",
				     {}, &history, nullptr));
    ASSERT_LT(0u, history.length());
  }

  // The attr is as it was
  out.clear();
  ASSERT_EQ(5, ioctx.getxattr("foo", "name", out));
  ASSERT_EQ("value", out.to_str());
}

TEST_P(LibRadosMiscPP, TooLittleData) {
  SKIP_IF_CRIMSON();
  check_too_little_data(cluster, ioctx, pool_name, nspace);
}

TEST_P(LibRadosMiscECPP, TooLittleData) {
  SKIP_IF_CRIMSON();
  check_too_little_data(cluster, ioctx, pool_name, nspace);
}

// The message says that an op has data, but has none. There is no answer to
// one that cannot be decoded, but the OSD goes on.
static void check_too_short_message(IoCtx& ioctx)
{
  bufferlist bl = bl_of("data");
  ASSERT_EQ(0, ioctx.write_full("foo", bl));

  RawReadOperation bad;
  bad.stat(nullptr, nullptr, nullptr);
  bad.raw().ops[0].op.payload_len = 100;
  auto completion = std::unique_ptr<AioCompletion>{
    Rados::aio_create_completion()};
  ASSERT_EQ(0, ioctx.aio_operate("foo", completion.get(), &bad, nullptr));
  // This one comes after it
  check_object(ioctx, "foo", "data");
  ASSERT_FALSE(completion->is_complete());
  ASSERT_EQ(0, ioctx.aio_cancel(completion.get()));
  completion->wait_for_complete();
  ASSERT_EQ(-ECANCELED, completion->get_return_value());
}

TEST_P(LibRadosMiscPP, TooShortMessage) {
  SKIP_IF_CRIMSON();
  check_too_short_message(ioctx);
}

TEST_P(LibRadosMiscECPP, TooShortMessage) {
  SKIP_IF_CRIMSON();
  check_too_short_message(ioctx);
}

// An op with nothing to do. operate() does not send it, but aio_operate() does.
static void check_empty_op(IoCtx& ioctx)
{
  bufferlist bl = bl_of("data");
  ASSERT_EQ(0, ioctx.write_full("foo", bl));

  const int returnvec = OPERATION_RETURNVEC;
  const int ordered = OPERATION_ORDER_READS_WRITES;
  for (const std::string oid : {"foo", "nosuch"}) {
    for (int flags : {0, returnvec, ordered, returnvec | ordered}) {
      SCOPED_TRACE(oid + " " + std::to_string(flags));
      ObjectReadOperation read;
      auto completion = std::unique_ptr<AioCompletion>{
	Rados::aio_create_completion()};
      ASSERT_EQ(0, ioctx.aio_operate(oid, completion.get(), &read, flags,
				     nullptr));
      completion->wait_for_complete();
      ASSERT_EQ(-EINVAL, completion->get_return_value());

      ObjectWriteOperation write;
      completion.reset(Rados::aio_create_completion());
      ASSERT_EQ(0, ioctx.aio_operate(oid, completion.get(), &write, flags));
      completion->wait_for_complete();
      ASSERT_EQ(-EINVAL, completion->get_return_value());
    }
  }

  // A code that is not for an op, and says neither that it reads nor that it
  // writes
  RawReadOperation bad;
  bad.stat(nullptr, nullptr, nullptr);
  bad.raw().ops[0].op.op = 0;
  for (int flags : {0, returnvec}) {
    ASSERT_EQ(-EINVAL, ioctx.operate("foo", &bad, nullptr, flags));
  }
  check_object(ioctx, "foo", "data");
}

TEST_P(LibRadosMiscPP, EmptyOp) {
  check_empty_op(ioctx);
}

TEST_P(LibRadosMiscECPP, EmptyOp) {
  check_empty_op(ioctx);
}

// Reads of all that comes after an offset
static void check_read_to_end(IoCtx& ioctx)
{
  const std::string tail(4096, 'b');
  bufferlist bl = bl_of(std::string(4096, 'a') + tail);
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  bufferlist crc_init;
  encode(static_cast<uint32_t>(-1), crc_init);

  for (const uint64_t len : {~0ull, ~0ull - 4095}) {
    SCOPED_TRACE(len);
    bufferlist out;
    int rval = 1;
    ObjectReadOperation read;
    read.read(4096, len, &out, &rval);
    ASSERT_EQ(0, ioctx.operate("foo", &read, nullptr));
    ASSERT_EQ(0, rval);
    ASSERT_EQ(tail, out.to_str());

    // There is nothing at the end of the object, or after it
    for (const uint64_t off : {8192, 8193}) {
      ObjectReadOperation read_nothing;
      read_nothing.read(off, len, &out, &rval);
      ASSERT_EQ(0, ioctx.operate("foo", &read_nothing, nullptr));
      ASSERT_EQ(0u, out.length());
    }

    std::map<uint64_t, uint64_t> extents;
    ObjectReadOperation sparse_read;
    sparse_read.sparse_read(4096, len, &extents, &out, &rval);
    ASSERT_EQ(0, ioctx.operate("foo", &sparse_read, nullptr));
    ASSERT_EQ(0, rval);
    ASSERT_EQ(tail, out.to_str());

    // The client knows about a truncate that the OSD has not seen
    ObjectReadOperation truncated;
    truncated.sparse_read(4096, len, &extents, &out, &rval, 5000, 1);
    ASSERT_EQ(0, ioctx.operate("foo", &truncated, nullptr));
    ASSERT_EQ(0, rval);
    ASSERT_EQ(tail.substr(0, 5000 - 4096), out.to_str());

    ObjectReadOperation checksum;
    checksum.checksum(LIBRADOS_CHECKSUM_TYPE_CRC32C, crc_init, 4096, len, 0,
		      &out, &rval);
    ASSERT_EQ(0, ioctx.operate("foo", &checksum, nullptr));
    ASSERT_EQ(0, rval);
    auto p = out.cbegin();
    uint32_t count, crc;
    decode(count, p);
    decode(crc, p);
    ASSERT_EQ(1u, count);
    ASSERT_EQ(bl_of(tail).crc32c(-1), crc);
  }
}

TEST_P(LibRadosMiscPP, ReadToEnd) {
  SKIP_IF_CRIMSON();
  check_read_to_end(ioctx);
}

TEST_P(LibRadosMiscECPP, ReadToEnd) {
  SKIP_IF_CRIMSON();
  check_read_to_end(ioctx);
}

// A redirect does not need to have a reference to its target
static void check_clone_of_redirect(IoCtx& ioctx)
{
  bufferlist bl = bl_of(std::string(8192, 't'));
  std::vector<uint64_t> no_snaps;
  for (const auto& [oid, flag] : std::map<std::string, int>{
	 {"plain", 0}, {"counted", CEPH_OSD_OP_FLAG_WITH_REFERENCE}}) {
    SCOPED_TRACE(oid);
    ASSERT_EQ(0, ioctx.write_full("target", bl));
    ASSERT_EQ(0, ioctx.create(oid, true));
    ObjectWriteOperation redirect;
    redirect.set_redirect("target", ioctx, 0, flag);
    ASSERT_EQ(0, ioctx.operate(oid, &redirect));

    uint64_t snap;
    ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
    std::vector<uint64_t> snaps{snap};
    ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
    ObjectWriteOperation unset;
    unset.unset_manifest();
    ASSERT_EQ(0, ioctx.operate(oid, &unset));
    ioctx.snap_set_read(LIBRADOS_SNAP_DIR);
    snap_set_t clones;
    const int r = ioctx.list_snaps(oid, &clones);
    ioctx.snap_set_read(LIBRADOS_SNAP_HEAD);
    ASSERT_EQ(0, r);
    ASSERT_EQ(2u, clones.clones.size());
    check_object(ioctx, oid, "");

    ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(0, no_snaps));
    ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
    ASSERT_EQ(0, ioctx.remove(oid));
  }
}

TEST_P(LibRadosMiscPP, CloneOfRedirect) {
  SKIP_IF_CRIMSON();
  check_clone_of_redirect(ioctx);
}

TEST_P(LibRadosMiscECPP, CloneOfRedirect) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_clone_of_redirect(ioctx);
}

// A redirect can be to a snapshot of an object. The snapshots of that object
// are then not those of the one that is promoted.
static void check_promote_from_snap(IoCtx& ioctx)
{
  const std::string before(8192, 'b'), after(4096, 'a');
  bufferlist before_bl = bl_of(before), after_bl = bl_of(after);
  ASSERT_EQ(0, ioctx.write_full("target", before_bl));
  ASSERT_EQ(0, ioctx.write_full("foo", after_bl));
  // Nothing is written between these two, so there is one clone for both
  std::vector<uint64_t> snaps(2);
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snaps[1]));
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snaps[0]));
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snaps[0], snaps));
  ASSERT_EQ(0, ioctx.write_full("target", after_bl));

  // The hash of a locator is not a part of the name of an object
  RawWriteOperation redirect_with_hash;
  redirect_with_hash.raw().set_redirect(
    object_t("foo"), CEPH_NOSNAP,
    object_locator_t(ioctx.get_id(), ioctx.get_namespace(), 12345), 0, 0);
  ASSERT_EQ(-EINVAL, ioctx.operate("foo", &redirect_with_hash));

  IoCtx at_snap;
  at_snap.dup(ioctx);
  for (const auto snap : snaps) {
    SCOPED_TRACE(snap == snaps[0] ? "newer snapshot" : "older snapshot");
    at_snap.snap_set_read(snap);
    ObjectWriteOperation redirect_to_self;
    redirect_to_self.set_redirect("foo", at_snap, 0);
    ASSERT_EQ(-EINVAL, ioctx.operate("foo", &redirect_to_self));

    ObjectWriteOperation redirect;
    redirect.set_redirect("target", at_snap, 0);
    ASSERT_EQ(0, ioctx.operate("foo", &redirect));
    ObjectWriteOperation promote;
    promote.tier_promote();
    ASSERT_EQ(0, ioctx.operate("foo", &promote));
    check_object(ioctx, "foo", before);
    check_object(at_snap, "foo", after);
    check_object(ioctx, "target", after);
    // It is an ordinary object now
    ObjectWriteOperation unset;
    unset.unset_manifest();
    ASSERT_EQ(-EOPNOTSUPP, ioctx.operate("foo", &unset));
  }

  // A client can write to the redirect itself. The clone of that does not have
  // the data that a promote gets from the target.
  ObjectWriteOperation redirect;
  redirect.set_redirect("target", at_snap, 0);
  ASSERT_EQ(0, ioctx.operate("foo", &redirect));
  ObjectWriteOperation write;
  write.write(0, bl_of(std::string(8192, 'w')));
  ASSERT_EQ(0, ioctx.operate("foo", &write, OPERATION_IGNORE_REDIRECT));
  uint64_t snap;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
  snaps.insert(snaps.begin(), snap);
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
  ObjectWriteOperation write_half;
  write_half.write(0, bl_of(std::string(4096, 'x')));
  ASSERT_EQ(0, ioctx.operate("foo", &write_half, OPERATION_IGNORE_REDIRECT));

  auto get_overlap = [&] (std::vector<std::pair<uint64_t, uint64_t>> *overlap) {
    at_snap.snap_set_read(LIBRADOS_SNAP_DIR);
    snap_set_t clones;
    ASSERT_EQ(0, at_snap.list_snaps("foo", &clones));
    for (const auto& clone : clones.clones) {
      if (clone.cloneid == static_cast<snap_t>(snap)) {
	*overlap = clone.overlap;
	return;
      }
    }
    FAIL() << "there is no clone";
  };
  std::vector<std::pair<uint64_t, uint64_t>> overlap;
  ASSERT_NO_FATAL_FAILURE(get_overlap(&overlap));
  const std::vector<std::pair<uint64_t, uint64_t>> other_half{{4096, 4096}};
  ASSERT_EQ(other_half, overlap);
  ObjectWriteOperation promote;
  promote.tier_promote();
  ASSERT_EQ(0, ioctx.operate("foo", &promote));
  check_object(ioctx, "foo", before);
  ASSERT_NO_FATAL_FAILURE(get_overlap(&overlap));
  ASSERT_TRUE(overlap.empty());

  for (const auto s : snaps) {
    ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(s));
  }
}

TEST_P(LibRadosMiscPP, PromoteFromSnap) {
  SKIP_IF_CRIMSON();
  check_promote_from_snap(ioctx);
}

TEST_P(LibRadosMiscECPP, PromoteFromSnap) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_promote_from_snap(ioctx);
}

// A redirect to a head does not have the snapshots of it, either
static void check_promote_keeps_snaps(IoCtx& ioctx)
{
  const std::string oldest(8192, 'o'), newer(8192, 'n');
  const std::string target(8192, 't'), newer_target(8192, 'u');
  auto write_full = [&] (const std::string& oid, const std::string& data) {
    bufferlist bl = bl_of(data);
    return ioctx.write_full(oid, bl);
  };
  std::vector<uint64_t> snaps;
  auto take_snap = [&] {
    uint64_t snap;
    if (int r = ioctx.selfmanaged_snap_create(&snap); r < 0) {
      return r;
    }
    snaps.insert(snaps.begin(), snap);
    return ioctx.selfmanaged_snap_set_write_ctx(snap, snaps);
  };
  auto redirect_foo = [&] {
    ObjectWriteOperation op;
    op.set_redirect("target", ioctx, 0);
    return ioctx.operate("foo", &op);
  };
  auto promote_foo = [&] {
    ObjectWriteOperation op;
    op.tier_promote();
    return ioctx.operate("foo", &op);
  };
  IoCtx at_snap;
  at_snap.dup(ioctx);

  ASSERT_EQ(0, write_full("target", target));
  ASSERT_EQ(0, write_full("foo", oldest));
  ASSERT_EQ(0, take_snap());
  ASSERT_EQ(0, write_full("foo", newer));
  const uint64_t first = snaps[0];
  ASSERT_EQ(0, redirect_foo());
  ASSERT_EQ(0, promote_foo());
  check_object(ioctx, "foo", target);
  at_snap.snap_set_read(first);
  check_object(at_snap, "foo", oldest);

  // The data that the target had at this snapshot is not in foo
  ASSERT_EQ(0, redirect_foo());
  ASSERT_EQ(0, take_snap());
  const uint64_t second = snaps[0];
  ASSERT_EQ(0, write_full("target", newer_target));
  ASSERT_EQ(0, promote_foo());
  check_object(ioctx, "foo", newer_target);
  check_object(at_snap, "foo", oldest);
  bufferlist bl;
  at_snap.snap_set_read(second);
  ASSERT_EQ(-ENOENT, at_snap.read("foo", bl, 0, 0));

  // A write makes a clone for the snapshots after the promote only
  ASSERT_EQ(0, take_snap());
  ASSERT_EQ(0, write_full("foo", newer));
  at_snap.snap_set_read(snaps[0]);
  check_object(at_snap, "foo", newer_target);
  at_snap.snap_set_read(second);
  ASSERT_EQ(-ENOENT, at_snap.read("foo", bl, 0, 0));
  at_snap.snap_set_read(first);
  check_object(at_snap, "foo", oldest);

  ObjectWriteOperation rollback;
  rollback.selfmanaged_snap_rollback(first);
  ASSERT_EQ(0, ioctx.operate("foo", &rollback));
  check_object(ioctx, "foo", oldest);

  // A target that is a redirect itself does not tell which snapshots it has
  ASSERT_EQ(0, ioctx.create("between", true));
  ObjectWriteOperation redirect_between, redirect_to_between;
  redirect_between.set_redirect("target", ioctx, 0);
  redirect_to_between.set_redirect("between", ioctx, 0);
  ASSERT_EQ(0, ioctx.operate("between", &redirect_between));
  ASSERT_EQ(0, ioctx.operate("foo", &redirect_to_between));
  ASSERT_EQ(-EINVAL, promote_foo());
  check_object(ioctx, "foo", newer_target);
  check_object(at_snap, "foo", oldest);

  // The OSDs need not know of a snapshot before a client writes after it
  const uint64_t unknown = 1 << 30;
  std::vector<uint64_t> no_snaps;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(unknown, no_snaps));
  ASSERT_EQ(0, write_full("late", target));
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snaps[0], snaps));
  ASSERT_EQ(0, ioctx.create("bar", true));
  ObjectWriteOperation redirect_to_late, promote_bar;
  redirect_to_late.set_redirect("late", ioctx, 0);
  promote_bar.tier_promote();
  ASSERT_EQ(0, ioctx.operate("bar", &redirect_to_late));
  ASSERT_EQ(0, ioctx.operate("bar", &promote_bar));
  check_object(ioctx, "bar", target);
  at_snap.snap_set_read(unknown);
  ASSERT_EQ(-ENOENT, at_snap.read("late", bl, 0, 0));
  ASSERT_EQ(-ENOENT, at_snap.read("bar", bl, 0, 0));
  for (const auto snap : snaps) {
    ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
  }
}

TEST_P(LibRadosMiscPP, PromoteKeepsSnaps) {
  SKIP_IF_CRIMSON();
  check_promote_keeps_snaps(ioctx);
}

TEST_P(LibRadosMiscECPP, PromoteKeepsSnaps) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_promote_keeps_snaps(ioctx);
}

// The snap ids of the pool of the target mean nothing for the object
TEST_P(LibRadosTwoPoolsECPP, PromoteThenSnapshot) {
  SKIP_IF_CRIMSON();
  const std::string data(8192, 't');
  bufferlist bl = bl_of(data), old_bl = bl_of("old"), newer_bl = bl_of("newer");
  // later than all snapshots of the other pool
  std::vector<uint64_t> no_snaps;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(1 << 30, no_snaps));
  ASSERT_EQ(0, ioctx.write_full("target", bl));
  ASSERT_EQ(0, src_ioctx.write_full("foo", old_bl));
  ObjectWriteOperation redirect;
  redirect.set_redirect("target", ioctx, 0);
  ASSERT_EQ(0, src_ioctx.operate("foo", &redirect));
  ObjectWriteOperation promote;
  promote.tier_promote();
  ASSERT_EQ(0, src_ioctx.operate("foo", &promote));
  check_object(src_ioctx, "foo", data);

  uint64_t snap;
  ASSERT_EQ(0, src_ioctx.selfmanaged_snap_create(&snap));
  std::vector<uint64_t> snaps{snap};
  ASSERT_EQ(0, src_ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
  ASSERT_EQ(0, src_ioctx.write_full("foo", newer_bl));
  check_object(src_ioctx, "foo", "newer");
  src_ioctx.snap_set_read(snap);
  check_object(src_ioctx, "foo", data);
  src_ioctx.snap_set_read(LIBRADOS_SNAP_HEAD);
  ASSERT_EQ(0, src_ioctx.selfmanaged_snap_remove(snap));
}

// Does not wait for ever
static int wait_with_limit(IoCtx& ioctx, AioCompletion* completion)
{
  for (int i = 0; i < 600 && !completion->is_complete(); ++i) {
    usleep(100000);
  }
  if (!completion->is_complete()) {
    ioctx.aio_cancel(completion);
  }
  completion->wait_for_complete();
  return completion->get_return_value();
}

static int operate_with_limit(IoCtx& ioctx, const std::string& oid,
			      ObjectWriteOperation& op)
{
  std::unique_ptr<AioCompletion> completion{Rados::aio_create_completion()};
  EXPECT_EQ(0, ioctx.aio_operate(oid, completion.get(), &op));
  return wait_with_limit(ioctx, completion.get());
}

// The object is blocked while it is copied to. Its source can lead back to it.
static void check_copy_in_a_circle(IoCtx& ioctx)
{
  const std::string data(8192, 'f');
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.create("foo", true));
  ASSERT_EQ(0, ioctx.create("bar", true));
  ObjectWriteOperation to_bar, to_foo, promote, unset_foo, unset_bar;
  to_bar.set_redirect("bar", ioctx, 0);
  to_foo.set_redirect("foo", ioctx, 0);
  promote.tier_promote();
  unset_foo.unset_manifest();
  unset_bar.unset_manifest();
  ASSERT_EQ(0, ioctx.operate("foo", &to_bar));
  ASSERT_EQ(0, ioctx.operate("bar", &to_foo));
  ASSERT_EQ(-EINVAL, operate_with_limit(ioctx, "foo", promote));
  ASSERT_EQ(0, ioctx.operate("foo", &unset_foo));

  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  check_object(ioctx, "bar", data);
  ObjectWriteOperation copy_from_redirect;
  copy_from_redirect.copy_from("bar", ioctx, 0, 0);
  ASSERT_EQ(-EINVAL, operate_with_limit(ioctx, "foo", copy_from_redirect));
  check_object(ioctx, "foo", data);
  ASSERT_EQ(0, ioctx.operate("bar", &unset_bar));
}

TEST_P(LibRadosMiscPP, CopyInACircle) {
  SKIP_IF_CRIMSON();
  check_copy_in_a_circle(ioctx);
}

TEST_P(LibRadosMiscECPP, CopyInACircle) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_copy_in_a_circle(ioctx);
}

// A CephFS client restores a file from its snapshot with copy_file_range():
// each object is copied from a snapshot of itself. If the file was truncated
// before, then the MDS truncates the objects, before or after the copy. If not,
// then the snapshot can still be the head. The OSD only makes the copy if the
// client sends the snapshots of the object with it.
static void check_copy_from_own_snap(Rados& cluster, IoCtx& ioctx)
{
  const uint32_t truncate_seq = 5;
  std::string chunk;
  ASSERT_EQ(0, cluster.conf_get("osd_copyfrom_max_chunk", chunk));
  const std::string more(4096, 'w');
  bufferlist attr = bl_of("value"), other_attr = bl_of("other");
  // CephFS kernel clients send no snapshots with the copy, and read and write
  // instead if they get EXDEV
  IoCtx no_snaps;
  no_snaps.dup(ioctx);

  const auto truncate = [&] (const std::string& oid) {
    RawWriteOperation op;
    op.raw().add_op(CEPH_OSD_OP_TRIMTRUNC);
    set_truncate(op, truncate_seq, 0);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
  };
  int n = 0;
  for (const size_t size : {size_t(8192), size_t(std::stoull(chunk) + 12345)}) {
    for (const bool has_clone : {false, true}) {
      const std::string oid = "foo" + stringify(n++);
      SCOPED_TRACE(oid + ", size " + stringify(size) +
		   (has_clone ? ", has a clone" : ", is the head"));
      const std::string data(size, 'o');
      bufferlist bl = bl_of(data);
      ASSERT_EQ(0, ioctx.write_full(oid, bl));
      ASSERT_EQ(0, ioctx.setxattr(oid, "attr", attr));
      uint64_t snap;
      ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
      std::vector<uint64_t> snaps{snap};
      ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
      IoCtx at_snap;
      at_snap.dup(ioctx);
      at_snap.snap_set_read(snap);
      if (has_clone) {
	ASSERT_NO_FATAL_FAILURE(truncate(oid));
	ASSERT_EQ(0, ioctx.setxattr(oid, "attr", other_attr));
	check_object(ioctx, oid, "");
      }

      ObjectWriteOperation copy_without_snaps, copy;
      copy_without_snaps.copy_from2(oid, at_snap, 0, truncate_seq, 0, 0);
      ASSERT_EQ(-EXDEV,
		operate_with_limit(no_snaps, oid, copy_without_snaps));
      check_object(ioctx, oid, has_clone ? "" : data);
      copy.copy_from2(oid, at_snap, 0, truncate_seq, 0, 0);
      ASSERT_EQ(0, operate_with_limit(ioctx, oid, copy));
      check_object(ioctx, oid, data);
      check_object(at_snap, oid, data);
      bufferlist now;
      ASSERT_EQ((int)attr.length(), ioctx.getxattr(oid, "attr", now));
      ASSERT_TRUE(attr.contents_equal(now));

      // The object has the truncate_seq of the copy: a truncate with the same
      // one has been done, and an older write cannot make the object larger
      ASSERT_NO_FATAL_FAILURE(truncate(oid));
      bufferlist more_bl = bl_of(more);
      ASSERT_EQ(0, ioctx.write(oid, more_bl, more.size(), size));
      check_object(ioctx, oid, data);

      RawWriteOperation write;
      write.raw().write(4096, more_bl, 0, truncate_seq);
      ASSERT_EQ(0, ioctx.operate(oid, &write));
      std::string newer = data;
      newer.replace(4096, more.size(), more);
      check_object(ioctx, oid, newer);
      check_object(at_snap, oid, data);
      ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
    }
  }
}

TEST_P(LibRadosMiscPP, CopyFromOwnSnap) {
  SKIP_IF_CRIMSON();
  check_copy_from_own_snap(cluster, ioctx);
}

TEST_P(LibRadosMiscECPP, CopyFromOwnSnap) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_copy_from_own_snap(cluster, ioctx);
}

// An object is copied from its older snapshot while the newer one is still the
// head. The data of the newer one must not be lost, also if the client does not
// send the snapshots.
static void check_copy_from_older_own_snap(IoCtx& ioctx)
{
  const std::string older(8192, 'o'), newer(8192, 'n');
  bufferlist older_bl = bl_of(older), newer_bl = bl_of(newer);
  IoCtx no_snaps;
  no_snaps.dup(ioctx);
  uint64_t older_snap, newer_snap;
  ASSERT_EQ(0, ioctx.write_full("foo", older_bl));
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&older_snap));
  std::vector<uint64_t> snaps{older_snap};
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(older_snap, snaps));
  IoCtx at_older;
  at_older.dup(ioctx);
  at_older.snap_set_read(older_snap);
  ASSERT_EQ(0, ioctx.write_full("foo", newer_bl));
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&newer_snap));
  snaps.insert(snaps.begin(), newer_snap);
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(newer_snap, snaps));
  IoCtx at_newer;
  at_newer.dup(ioctx);
  at_newer.snap_set_read(newer_snap);

  ObjectWriteOperation copy_without_snaps, copy;
  copy_without_snaps.copy_from("foo", at_older, 0, 0);
  ASSERT_EQ(-EXDEV, operate_with_limit(no_snaps, "foo", copy_without_snaps));
  check_object(ioctx, "foo", newer);
  check_object(at_newer, "foo", newer);
  copy.copy_from("foo", at_older, 0, 0);
  ASSERT_EQ(0, operate_with_limit(ioctx, "foo", copy));
  check_object(ioctx, "foo", older);
  check_object(at_older, "foo", older);
  check_object(at_newer, "foo", newer);
  ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(newer_snap));
  ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(older_snap));
}

TEST_P(LibRadosMiscPP, CopyFromOlderOwnSnap) {
  SKIP_IF_CRIMSON();
  check_copy_from_older_own_snap(ioctx);
}

TEST_P(LibRadosMiscECPP, CopyFromOlderOwnSnap) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_copy_from_older_own_snap(ioctx);
}

// The other ways in which such a copy is like one from another object, and
// what it cannot do
static void check_copy_from_own_snap_in_op(IoCtx& ioctx)
{
  const std::string data(8192, 'o'), newer(8192, 'n');
  bufferlist bl = bl_of(data), newer_bl = bl_of(newer), attr = bl_of("value");
  for (const bool has_clone : {false, true}) {
    SCOPED_TRACE(has_clone ? "has a clone" : "is the head");
    const std::string oid = has_clone ? "clone" : "head";
    const std::string now = has_clone ? newer : data;
    ASSERT_EQ(0, ioctx.write_full(oid, newer_bl));
    ASSERT_EQ(0, ioctx.write_full(oid, bl));
    const uint64_t version = ioctx.get_last_version();
    uint64_t snap;
    ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
    std::vector<uint64_t> snaps{snap};
    ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
    if (has_clone) {
      ASSERT_EQ(0, ioctx.write_full(oid, newer_bl));
    }
    IoCtx at_snap;
    at_snap.dup(ioctx);
    at_snap.snap_set_read(snap);

    ObjectWriteOperation older, later, same;
    older.copy_from(oid, at_snap, version - 1, 0);
    ASSERT_EQ(-ERANGE, operate_with_limit(ioctx, oid, older));
    later.copy_from(oid, at_snap, version + 1, 0);
    ASSERT_EQ(-EOVERFLOW, operate_with_limit(ioctx, oid, later));
    check_object(ioctx, oid, now);

    // Without a clone, nothing has the state from before the first op any more
    ObjectWriteOperation change_and_copy;
    change_and_copy.setxattr("attr", attr);
    change_and_copy.copy_from(oid, at_snap, 0, 0);
    ASSERT_EQ(has_clone ? 0 : -EXDEV,
	      operate_with_limit(ioctx, oid, change_and_copy));
    check_object(ioctx, oid, data);
    bufferlist out;
    ASSERT_EQ(-ENODATA, ioctx.getxattr(oid, "attr", out));

    same.copy_from(oid, at_snap, version, 0);
    same.setxattr("attr", attr);
    ASSERT_EQ(0, operate_with_limit(ioctx, oid, same));
    check_object(ioctx, oid, data);
    check_object(at_snap, oid, data);
    ASSERT_EQ((int)attr.length(), ioctx.getxattr(oid, "attr", out));
    ASSERT_EQ(-ENODATA, at_snap.getxattr(oid, "attr", out));

    ObjectWriteOperation copy_from_head;
    copy_from_head.copy_from(oid, ioctx, 0, 0);
    ASSERT_EQ(-EINVAL, operate_with_limit(ioctx, oid, copy_from_head));
    ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
  }
}

TEST_P(LibRadosMiscPP, CopyFromOwnSnapInOp) {
  SKIP_IF_CRIMSON();
  check_copy_from_own_snap_in_op(ioctx);
}

TEST_P(LibRadosMiscECPP, CopyFromOwnSnapInOp) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_copy_from_own_snap_in_op(ioctx);
}

// An object is blocked while it gets a reference to its target. That can lead
// back to it.
static void check_reference_in_a_circle(IoCtx& ioctx, const std::string& ns,
					bool chunks)
{
  const std::string data(8192, 'f');
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  ASSERT_EQ(0, ioctx.create("bar", true));
  ObjectWriteOperation to_foo;
  to_foo.set_redirect("foo", ioctx, 0);
  ASSERT_EQ(0, ioctx.operate("bar", &to_foo));

  ObjectWriteOperation to_bar;
  to_bar.set_redirect("bar", ioctx, 0, CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  ASSERT_EQ(-EINVAL, operate_with_limit(ioctx, "foo", to_bar));
  if (chunks) {
    for (const std::string target : {"foo", "bar"}) {
      SCOPED_TRACE(target);
      RawWriteOperation set_chunk;
      set_chunk.raw().set_chunk(0, 4096, object_locator_t(ioctx.get_id(), ns),
				object_t(target), 0,
				CEPH_OSD_OP_FLAG_WITH_REFERENCE);
      ASSERT_EQ(-EINVAL, operate_with_limit(ioctx, "foo", set_chunk));
    }
  }
  check_object(ioctx, "foo", data);
  bufferlist refs;
  ASSERT_EQ(-ENODATA, ioctx.getxattr("foo", "chunk_refs", refs));

  ObjectWriteOperation unset_bar;
  unset_bar.unset_manifest();
  ASSERT_EQ(0, ioctx.operate("bar", &unset_bar));
  if (!chunks) {
    return;
  }

  // Only the older of two snapshots has a chunk, so a rollback to it needs a
  // reference. By then the chunk is a redirect to the object.
  ASSERT_EQ(0, ioctx.write_full("bar", bl));
  RawWriteOperation set_chunk;
  set_chunk.raw().set_chunk(0, 8192, object_locator_t(ioctx.get_id(), ns),
			    object_t("bar"), 0,
			    CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  ASSERT_EQ(0, ioctx.operate("foo", &set_chunk));
  const std::string newer(8192, 'n');
  bufferlist newer_bl = bl_of(newer);
  std::vector<uint64_t> snaps;
  for (int i = 0; i < 2; ++i) {
    uint64_t snap;
    ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
    snaps.insert(snaps.begin(), snap);
    ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
    ASSERT_EQ(0, ioctx.write("foo", newer_bl, newer_bl.length(), 0));
  }
  ObjectWriteOperation bar_to_foo, rollback, unset_bar_again;
  bar_to_foo.set_redirect("foo", ioctx, 0);
  ASSERT_EQ(0, ioctx.operate("bar", &bar_to_foo));
  rollback.selfmanaged_snap_rollback(snaps.back());
  ASSERT_EQ(-EINVAL, operate_with_limit(ioctx, "foo", rollback));
  check_object(ioctx, "foo", newer);
  unset_bar_again.unset_manifest();
  ASSERT_EQ(0, ioctx.operate("bar", &unset_bar_again));
  for (const uint64_t snap : snaps) {
    ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
  }
}

TEST_P(LibRadosMiscPP, ReferenceInACircle) {
  SKIP_IF_CRIMSON();
  check_reference_in_a_circle(ioctx, nspace, true);
}

TEST_P(LibRadosMiscECPP, ReferenceInACircle) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  // an EC pool has no chunks
  check_reference_in_a_circle(ioctx, nspace, false);
}

// As CopyInACircle, with a source that is a chunk. An EC pool does not have
// these.
TEST_P(LibRadosMiscPP, PromoteChunksInACircle) {
  SKIP_IF_CRIMSON();
  const std::string data(8192, 'f'), newer(4096, 'n');
  bufferlist bl = bl_of(data), newer_bl = bl_of(newer);
  for (const std::string oid : {"foo", "bar", "chunk"}) {
    ASSERT_EQ(0, ioctx.write_full(oid, bl));
  }
  for (const auto& [offset, oid] : std::map<uint64_t, std::string>{
	 {0, "bar"}, {4096, "chunk"}}) {
    ObjectReadOperation set_chunk;
    set_chunk.set_chunk(offset, 4096, ioctx, oid, offset,
			CEPH_OSD_OP_FLAG_WITH_REFERENCE);
    ASSERT_EQ(0, ioctx.operate("foo", &set_chunk, nullptr));
  }
  ObjectWriteOperation to_foo, promote;
  to_foo.set_redirect("foo", ioctx, 0);
  ASSERT_EQ(0, ioctx.operate("bar", &to_foo));
  promote.tier_promote();
  ASSERT_EQ(-EINVAL, operate_with_limit(ioctx, "foo", promote));
  check_object(ioctx, "foo", data);

  // A rollback promotes the clone, and blocks the head until that is done
  uint64_t snap;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
  std::vector<uint64_t> snaps{snap};
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
  ASSERT_EQ(0, ioctx.write("foo", newer_bl, newer_bl.length(), 0));
  IoCtx at_snap;
  at_snap.dup(ioctx);
  at_snap.snap_set_read(snap);
  ObjectReadOperation evict;
  evict.tier_evict();
  ASSERT_EQ(0, at_snap.operate("foo", &evict, nullptr));
  ObjectWriteOperation rollback;
  rollback.selfmanaged_snap_rollback(snap);
  ASSERT_EQ(-EINVAL, operate_with_limit(ioctx, "foo", rollback));
  check_object(ioctx, "foo", newer + data.substr(newer.size()));

  // So does a copy from the clone
  ObjectWriteOperation copy;
  copy.copy_from("foo", at_snap, 0, 0);
  ASSERT_EQ(-EXDEV, operate_with_limit(ioctx, "foo", copy));
  check_object(ioctx, "foo", newer + data.substr(newer.size()));

  ObjectWriteOperation unset_bar;
  unset_bar.unset_manifest();
  ASSERT_EQ(0, ioctx.operate("bar", &unset_bar));
  ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
}

// The head has chunks, and the snapshot is from when it was a redirect
TEST_P(LibRadosMiscPP, RollbackToRedirect) {
  SKIP_IF_CRIMSON();
  bufferlist bl = bl_of(std::string(8192, 't'));
  const std::string data(8192, 'f');
  bufferlist data_bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full("target", bl));
  ASSERT_EQ(0, ioctx.write_full("chunk", bl));
  ASSERT_EQ(0, ioctx.create("foo", true));
  ObjectWriteOperation redirect;
  redirect.set_redirect("target", ioctx, 0, CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  ASSERT_EQ(0, ioctx.operate("foo", &redirect));

  uint64_t snap;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
  std::vector<uint64_t> snaps{snap};
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
  ObjectWriteOperation unset;
  unset.unset_manifest();
  ASSERT_EQ(0, ioctx.operate("foo", &unset));
  ASSERT_EQ(0, ioctx.write_full("foo", data_bl));
  ObjectReadOperation set_chunk;
  set_chunk.set_chunk(0, 8192, ioctx, "chunk", 0,
		      CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  ASSERT_EQ(0, ioctx.operate("foo", &set_chunk, nullptr));

  ObjectWriteOperation rollback;
  rollback.selfmanaged_snap_rollback(snap);
  ASSERT_EQ(-EOPNOTSUPP, ioctx.operate("foo", &rollback));
  check_object(ioctx, "foo", data);
  ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
}

// A rollback waits until the chunks of its clone are promoted, while a read has
// those of another clone promoted
TEST_P(LibRadosMiscPP, RollbackDuringPromoteOfOtherSnap) {
  SKIP_IF_CRIMSON();
  const std::string data(8192, 'f'), newer(4096, 'n');
  bufferlist bl = bl_of(data), newer_bl = bl_of(newer);
  ASSERT_EQ(0, ioctx.write_full("chunk", bl));
  std::vector<std::string> oids;
  for (int i = 0; i < 10; ++i) {
    oids.push_back("foo" + std::to_string(i));
    ASSERT_EQ(0, ioctx.write_full(oids.back(), bl));
    for (const uint64_t offset : {0, 4096}) {
      ObjectReadOperation set_chunk;
      set_chunk.set_chunk(offset, 4096, ioctx, "chunk", offset,
			  CEPH_OSD_OP_FLAG_WITH_REFERENCE);
      ASSERT_EQ(0, ioctx.operate(oids.back(), &set_chunk, nullptr));
    }
  }
  // The second half stays a chunk
  std::vector<uint64_t> snaps;
  for (int i = 0; i < 2; ++i) {
    uint64_t snap;
    ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
    snaps.insert(snaps.begin(), snap);
    ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
    for (const auto& oid : oids) {
      ASSERT_EQ(0, ioctx.write(oid, newer_bl, newer_bl.length(), 0));
    }
  }

  IoCtx at_snap;
  at_snap.dup(ioctx);
  for (const auto& oid : oids) {
    SCOPED_TRACE(oid);
    for (const auto snap : snaps) {
      at_snap.snap_set_read(snap);
      ObjectReadOperation evict;
      evict.tier_evict();
      ASSERT_EQ(0, at_snap.operate(oid, &evict, nullptr));
    }
    at_snap.snap_set_read(snaps[0]);
    std::unique_ptr<AioCompletion> completion{Rados::aio_create_completion()};
    bufferlist read_bl;
    ASSERT_EQ(0, at_snap.aio_read(oid, completion.get(), &read_bl, 65536, 0));
    ObjectWriteOperation rollback;
    rollback.selfmanaged_snap_rollback(snaps[1]);
    EXPECT_EQ(0, operate_with_limit(ioctx, oid, rollback));
    ASSERT_EQ(static_cast<int>(data.size()),
	      wait_with_limit(ioctx, completion.get()));
    ASSERT_EQ(newer + data.substr(newer.size()), read_bl.to_str());
    check_object(ioctx, oid, data);
  }
  for (const auto snap : snaps) {
    ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
  }
}

// The range of a chunk has to be in the object
TEST_P(LibRadosMiscPP, SetChunkRange) {
  SKIP_IF_CRIMSON();
  const std::string data(8192, 'f');
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  ASSERT_EQ(0, ioctx.write_full("chunk", bl));
  struct range_t {
    uint64_t src_offset, src_length, tgt_offset;
    int expected;
  };
  const std::vector<range_t> ranges{
    {0, 8193, 0, -ERANGE},
    {8192, 1, 0, -ERANGE},
    // The end does not fit in 64 bits
    {4096, ~0ull, 0, -ERANGE},
    {4096, ~0ull - 4000, 0, -ERANGE},
    {~0ull - 4095, 8192, 0, -ERANGE},
    // The object info has 32 bits for the offset in the target
    {4096, 4096, 1ull << 32, -ERANGE},
    {4096, 4096, (1ull << 32) + 4096, -ERANGE},
    {4096, 4096, ~0ull, -ERANGE},
    {4096, 4096, 4096, 0}};
  for (const auto& range : ranges) {
    SCOPED_TRACE(std::to_string(range.src_offset) + "~" +
		 std::to_string(range.src_length) + " to " +
		 std::to_string(range.tgt_offset));
    ObjectReadOperation op;
    op.set_chunk(range.src_offset, range.src_length, ioctx, "chunk",
		 range.tgt_offset, CEPH_OSD_OP_FLAG_WITH_REFERENCE);
    ASSERT_EQ(range.expected, ioctx.operate("foo", &op, nullptr));
    check_object(ioctx, "foo", data);
  }
}

// Sends a number of equal reads at once, and does not wait for ever
static void check_reads(IoCtx& ioctx, const std::string& oid, int num,
			size_t len, uint64_t off, const std::string& expected)
{
  struct read_t {
    std::unique_ptr<AioCompletion> completion{Rados::aio_create_completion()};
    bufferlist bl;
  };
  std::vector<read_t> reads(num);
  for (auto& read : reads) {
    ASSERT_EQ(0, ioctx.aio_read(oid, read.completion.get(), &read.bl, len, off));
  }
  for (int i = 0; i < 60; ++i) {
    if (std::all_of(reads.begin(), reads.end(), [] (auto& read) {
	  return read.completion->is_complete(); })) {
      break;
    }
    sleep(1);
  }
  for (auto& read : reads) {
    if (!read.completion->is_complete()) {
      ioctx.aio_cancel(read.completion.get());
    }
    read.completion->wait_for_complete();
    EXPECT_EQ(static_cast<int>(expected.size()),
	      read.completion->get_return_value());
    EXPECT_EQ(expected, read.bl.to_str());
  }
}

// A length of 0 is all of the object from the offset on
TEST_P(LibRadosMiscPP, ReadAllOfEvictedChunk) {
  SKIP_IF_CRIMSON();
  const std::string data(8192, 'f');
  bufferlist bl = bl_of(data);
  for (const uint64_t offset : {0, 4096}) {
    SCOPED_TRACE(offset);
    const std::string oid = "foo" + std::to_string(offset);
    ASSERT_EQ(0, ioctx.write_full(oid, bl));
    ASSERT_EQ(0, ioctx.write_full("chunk", bl));
    ObjectReadOperation set_chunk;
    set_chunk.set_chunk(0, 8192, ioctx, "chunk", 0,
			CEPH_OSD_OP_FLAG_WITH_REFERENCE);
    ASSERT_EQ(0, ioctx.operate(oid, &set_chunk, nullptr));
    ObjectReadOperation evict;
    evict.tier_evict();
    ASSERT_EQ(0, ioctx.operate(oid, &evict, nullptr));
    check_reads(ioctx, oid, 1, 0, offset, data.substr(offset));
  }

  // The same outside of the chunks, which are not evicted here
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  ObjectReadOperation set_chunk;
  set_chunk.set_chunk(0, 4096, ioctx, "chunk", 0,
		      CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  ASSERT_EQ(0, ioctx.operate("foo", &set_chunk, nullptr));
  check_reads(ioctx, "foo", 1, 0, 4096, data.substr(4096));
}

// Reads that need the evicted chunks of a snapshot wait for the same promote
TEST_P(LibRadosMiscPP, ReadsOfEvictedSnap) {
  SKIP_IF_CRIMSON();
  const std::string data(8192, 'f');
  bufferlist bl = bl_of(data), part = bl_of("new");
  ASSERT_EQ(0, ioctx.write_full("foo", bl));
  ASSERT_EQ(0, ioctx.write_full("chunk", bl));
  ObjectReadOperation set_chunk;
  set_chunk.set_chunk(0, 8192, ioctx, "chunk", 0,
		      CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  ASSERT_EQ(0, ioctx.operate("foo", &set_chunk, nullptr));
  uint64_t snap;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
  std::vector<uint64_t> snaps{snap};
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
  ASSERT_EQ(0, ioctx.write("foo", part, part.length(), 0));

  IoCtx at_snap;
  at_snap.dup(ioctx);
  at_snap.snap_set_read(snap);
  for (const size_t len : {0, 65536}) {
    SCOPED_TRACE(len);
    ObjectReadOperation evict;
    evict.tier_evict();
    ASSERT_EQ(0, at_snap.operate("foo", &evict, nullptr));
    check_reads(at_snap, "foo", 4, len, 0, data);
  }
  ASSERT_EQ(0, ioctx.selfmanaged_snap_remove(snap));
}

// A client can write to a redirect itself. A promote replaces what it wrote.
static void check_promote_over_data(IoCtx& ioctx)
{
  const std::string data(8192, 't');
  bufferlist bl = bl_of(data), end = bl_of("e");
  ASSERT_EQ(0, ioctx.write_full("target", bl));
  ASSERT_EQ(0, ioctx.create("foo", true));
  ObjectWriteOperation redirect;
  redirect.set_redirect("target", ioctx, 0);
  ASSERT_EQ(0, ioctx.operate("foo", &redirect));
  ObjectWriteOperation write;
  write.write(0, bl_of(std::string(16384, 'w')));
  ASSERT_EQ(0, ioctx.operate("foo", &write, OPERATION_IGNORE_REDIRECT));

  ObjectWriteOperation promote;
  promote.tier_promote();
  ASSERT_EQ(0, ioctx.operate("foo", &promote));
  check_object(ioctx, "foo", data);
  // Nothing of the old data is there when the object grows
  ASSERT_EQ(0, ioctx.write("foo", end, end.length(), 12288));
  check_object(ioctx, "foo", data + std::string(4096, '\0') + "e");
}

TEST_P(LibRadosMiscPP, PromoteOverData) {
  SKIP_IF_CRIMSON();
  check_promote_over_data(ioctx);
}

TEST_P(LibRadosMiscECPP, PromoteOverData) {
  SKIP_IF_CRIMSON();
  set_allow_ec_overwrites();
  check_promote_over_data(ioctx);
}

TEST_P(LibRadosMiscPP, MinCompatOSD) {
  int8_t require_osd_release;
  ASSERT_EQ(0, cluster.get_min_compatible_osd(&require_osd_release));
  ASSERT_LE(-1, require_osd_release);
  ASSERT_GT(CEPH_RELEASE_MAX, require_osd_release);
}

TEST_P(LibRadosMiscPP, MinCompatClient) {
  int8_t min_compat_client;
  int8_t require_min_compat_client;
  ASSERT_EQ(0, cluster.get_min_compatible_client(&min_compat_client,
                                                 &require_min_compat_client));
  ASSERT_LE(-1, min_compat_client);
  ASSERT_GT(CEPH_RELEASE_MAX, min_compat_client);

  ASSERT_LE(-1, require_min_compat_client);
  ASSERT_GT(CEPH_RELEASE_MAX, require_min_compat_client);
}

TEST_P(LibRadosMiscPP, Conf) {
  const char* const option = "bluestore_throttle_bytes";
  size_t new_size = 1 << 20;
  std::string original;
  ASSERT_EQ(0, cluster.conf_get(option, original));
  auto restore_setting = make_scope_guard([&] {
    cluster.conf_set(option, original.c_str());
  });
  std::string expected = std::to_string(new_size);
  ASSERT_EQ(0, cluster.conf_set(option, expected.c_str()));
  std::string actual;
  ASSERT_EQ(0, cluster.conf_get(option, actual));
  ASSERT_EQ(expected, actual);
}

TEST_P(LibRadosMiscPP, NoVer) {
  bufferlist bl;
  bl.append("ceph");
  ObjectWriteOperation write, write2;
  ObjectReadOperation read, read2;

  write.write_full(bl);
  ASSERT_EQ(0, ioctx.operate("foo", &write));
  uint64_t version = ioctx.get_last_version();

  ioctx.set_no_version_on_read(true);
  bl.append("moreceph");
  write2.write_full(bl);
  ASSERT_EQ(0, ioctx.operate("foo", &write2));

  // Write versioning should still work.
  ASSERT_EQ(++version, ioctx.get_last_version());

  // Asserting the version should still work.
  read.assert_version(version);
  read.read(0, bl.length(), NULL, NULL);
  ASSERT_EQ(0, ioctx.operate("foo", &read, &bl));

  // However, version read should be invalid.
  ASSERT_EQ(std::numeric_limits<version_t>::max(), ioctx.get_last_version());

  // Re-enable versioning and check we can re-establish the version on a read.
  ioctx.set_no_version_on_read(false);
  read2.read(0, bl.length(), NULL, NULL);
  ASSERT_EQ(0, ioctx.operate("foo", &read2, &bl));
  ASSERT_EQ(0, memcmp(bl.c_str(), "ceph", 4));

  // last version should now have been corrected.
  ASSERT_EQ(version, ioctx.get_last_version());
}

// The data of an evicted chunk is only in the object of the chunk. A read that
// needs more than that must get the rest too.
TEST_P(LibRadosMiscPP, ReadPastEvictedChunk) {
  SKIP_IF_CRIMSON();
  const std::string a(4096, 'a'), b(4096, 'b'), c(4096, 'c'), d(4096, 'd');
  bufferlist data, chunk;
  data.append(a + b + c + d);
  chunk.append(a + b);
  ASSERT_EQ(0, ioctx.write_full("foo", data));
  ASSERT_EQ(0, ioctx.write_full("chunk", chunk));

  ObjectReadOperation set, evict;
  set.set_chunk(0, chunk.length(), ioctx, "chunk", 0,
                CEPH_OSD_OP_FLAG_WITH_REFERENCE);
  ASSERT_EQ(0, ioctx.operate("foo", &set, nullptr));
  evict.tier_evict();
  ASSERT_EQ(0, ioctx.operate("foo", &evict, nullptr));

  bufferlist to_the_end_of_the_chunk;
  ASSERT_EQ(4096, ioctx.read("foo", to_the_end_of_the_chunk, 4096, 4096));
  ASSERT_EQ(b, to_the_end_of_the_chunk.to_str());

  bufferlist past_the_chunk;
  ASSERT_EQ(8192, ioctx.read("foo", past_the_chunk, 8192, 4096));
  ASSERT_EQ(b + c, past_the_chunk.to_str());

  bufferlist all;
  ASSERT_EQ(16384, ioctx.read("foo", all, 16384, 0));
  ASSERT_EQ(data.to_str(), all.to_str());
}

INSTANTIATE_TEST_SUITE_P_REPLICA(LibRadosMiscPP);
INSTANTIATE_TEST_SUITE_P_EC(LibRadosTwoPoolsECPP);
INSTANTIATE_TEST_SUITE_P_EC(LibRadosMiscECPP);
