// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * The model and the checker of ceph_test_rados_client_ops: that they accept
 * what an OSD may answer, and nothing else.
 */

#include <fmt/format.h>

#include "gtest/gtest.h"

#include "acconfig.h"
#include "cls/lock/cls_lock_ops.h"
#include "cls/log/cls_log_ops.h"
#include "cls/refcount/cls_refcount_client.h"
#include "cls/version/cls_version_ops.h"
#ifdef WITH_RADOSGW
#include "cls/rgw/cls_rgw_ops.h"
#endif

#include "client_ops/Checker.h"
#include "client_ops/Cluster.h"

using namespace client_ops;
using namespace std::chrono_literals;
using std::string;
using std::vector;

namespace {

bufferlist bl(const string& s)
{
  bufferlist b;
  b.append(s);
  return b;
}

class ClientOpsModel : public ::testing::Test {
protected:
  Pool pool;
  World base;
  vector<Record> burst;
  uint64_t counter = 0;

  /// In flight at the same time as all others, unless start and end are set
  template <typename Op>
  Record& add(Op& op, int rc, uint64_t version, bool write) {
    auto& r = burst.emplace_back();
    r.shape = "test";
    r.ops.assign(op.raw().ops.begin(), op.raw().ops.end());
    r.may_write = write;
    r.env.pool = &pool;
    r.env.oid = "o";
    r.start = ++counter;
    r.end = 1000;
    r.start_time = r.end_time = ceph::real_clock::now();
    r.rc = rc;
    r.version = version;
    r.rvals.resize(r.ops.size());
    r.outs.resize(r.ops.size());
    return r;
  }
  Record& write(uint64_t off, const string& data, uint64_t version) {
    WOp op;
    op.write(off, bl(data));
    return add(op, 0, version, true);
  }
  Record& remove(int rc, uint64_t version) {
    WOp op;
    op.remove();
    return add(op, rc, version, true);
  }
  Record& read(const string& data, uint64_t version) {
    ROp op;
    op.read(0, 100, nullptr, nullptr);
    auto& r = add(op, 0, version, false);
    r.outs[0] = bl(data);
    return r;
  }
  /// Of an object with this version, by a client of its own
  Record& copy(const string& data, uint64_t version) {
    auto source = std::make_shared<Obj>();
    source->exists = true;
    source->size = data.size();
    source->user_version = version;
    source->data.write(0, make_value(bl(data)));
    WOp op;
    op.raw().copy_from2(object_t("s"), CEPH_NOSNAP, object_locator_t(), 0,
                        CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ, 1, -1ull, 0);
    auto& r = add(op, 0, version, true);
    r.copy = true;
    r.client = 1;
    r.env.source = [source] (const string&, snapid_t) { return source.get(); };
    return r;
  }
  Record& read_enoent() {
    ROp op;
    op.read(0, 100, nullptr, nullptr);
    return add(op, -ENOENT, 0, false);
  }
  /// One after the other
  static void after(Record& later, const Record& earlier) {
    later.start = earlier.end + 1;
    later.end = later.start + 1000;
  }
  std::optional<World> check() {
    Checker checker(base, burst);
    auto w = checker.check();
    explained = w ? "" : checker.explain();
    return w;
  }
  string explained;

  /// What the head becomes when all goes one by one
  void apply(WOp& op, SnapContext snapc = {}) {
    OpEnv env;
    env.pool = &pool;
    env.oid = "o";
    env.snapc = snapc;
    env.now = ceph::real_clock::now();
    vector<OSDOp> ops(op.raw().ops.begin(), op.raw().ops.end());
    World next;
    Exec exec(base, ops, env);
    const auto result = exec.run(base.version + 1, &next);
    EXPECT_EQ("", result.undefined);
    EXPECT_EQ(0, result.rc);
    if (result.modified) {
      base = next;
    }
  }
  string head() { return base.head.data.read(0, base.head.size).to_str(); }
};

/// With an OSD: the same model, but with a clock, versions and random numbers of
/// its own, which the checker is not told.
class ClientOpsUnknowns : public ClientOpsModel {
protected:
  const ceph::real_time begin = ceph::real_clock::now();
  World osd;
  uint64_t pg_version = 0;      ///< of the last write
  uint64_t errors = 0;          ///< that were logged since, and used up versions
  uint64_t seed = 1ull << 40;

  /// Sent at one time, answered at another; the OSD ran it in between
  struct When { std::chrono::milliseconds sent, answered, ran; };

  OpResult run_on_osd(const vector<OSDOp>& ops, OpEnv env, std::chrono::milliseconds ran) {
    env.pool = &pool;
    env.oid = "o";
    env.now = begin + ran;
    env.cls_version = pg_version;
    env.seed = ++seed;
    World next;
    const uint64_t version = pg_version + errors + 1;
    Exec exec(osd, ops, env);
    auto result = exec.run(version, &next);
    EXPECT_EQ("", result.undefined);
    if (result.modified) {
      osd = next;
      pg_version = version;
      errors = 0;
    } else if (result.rc < 0 && may_write(ops)) {
      ++errors;
    }
    return result;
  }
  /// The tests call these one by one, in the order in which the OSD runs them
  template <typename Op>
  Record& run(Op& op, When when, int client = 0, SnapContext snapc = {},
              snapid_t snap = CEPH_NOSNAP) {
    vector<OSDOp> ops(op.raw().ops.begin(), op.raw().ops.end());
    OpEnv env;
    env.mtime = utime_t(begin + when.sent);
    env.client.name = entity_name_t::CLIENT(100 + client);
    env.snapc = snapc;
    env.snap = snap;
    const auto result = run_on_osd(ops, env, when.ran);
    const bool write = may_write(ops);
    auto& r = add(op, result.rc, result.modified ? pg_version : osd.head.user_version, write);
    if (result.rc < 0 && !write) {
      r.version = 0;
    }
    r.client = client;
    env.pool = &pool;
    env.oid = "o";
    r.env = env;
    r.start = when.sent.count() * 100 + ++counter;
    r.end = when.answered.count() * 100 + ++counter;
    r.start_time = begin + when.sent;
    r.end_time = begin + when.answered;
    r.rvals = result.rvals;
    r.outs.clear();
    for (auto& o : result.outs) {
      r.outs.push_back(o.bl);
    }
    return r;
  }
  /// Its client was blocklisted before the reply came
  static void fence(Record& r) {
    r.unknown = true;
    r.rc = -EBLOCKLISTED;
    r.version = 0;
    r.outs.assign(r.ops.size(), {});
  }

  static ObjContent content(const Obj *o) {
    ObjContent c;
    if (!o || !o->visible()) {
      c.rc = -ENOENT;
      return c;
    }
    c.size = o->size;
    c.mtime = o->mtime;
    c.version = o->user_version;
    c.data = o->data.read(0, c.size);
    if (o->omap_header) {
      c.omap_header = o->omap_header->bl;
    }
    for (auto& [k, v] : *o->xattrs) {
      c.xattrs[k] = v->bl;
    }
    for (auto& [k, v] : *o->omap) {
      c.omap[k] = v->bl;
    }
    return c;
  }
  ObjContent content() const { return content(&osd.head); }
  Audit audit(std::initializer_list<uint64_t> snaps = {}) {
    Audit a;
    ROp op;
    op.list_snaps(nullptr, nullptr);
    a.snaps.ops.assign(op.raw().ops.begin(), op.raw().ops.end());
    a.snaps.env.pool = &pool;
    a.snaps.env.oid = "o";
    a.snaps.env.snap = CEPH_SNAPDIR;
    const auto result = run_on_osd(a.snaps.ops, a.snaps.env, 0ms);
    a.snaps.rc = result.rc;
    a.snaps.outs.push_back(result.outs[0].bl);
    a.content[CEPH_NOSNAP] = content();
    for (snapid_t s : snaps) {
      a.content[s] = content(osd.at_snap(s));
    }
    return a;
  }

  /// Why the replies and the audit cannot be right, or nothing. If they can, the
  /// next burst can begin with what they tell.
  string wrong(const Audit& a) {
    auto sent = burst;
    std::ranges::stable_sort(sent, {}, &Record::start);
    Checker checker(base, sent);
    auto w = checker.check();
    if (!w) {
      return checker.explain();
    }
    auto bad = a.compare(*w);
    if (!bad.empty() && checker.open()) {
      Checker again(base, sent);
      if (auto other = again.check([&] (const World& w) { return a.compare(w); }); other) {
        w = other;
        bad.clear();
      }
    }
    if (bad.empty()) {
      a.adopt(*w);
      after = *w;
    }
    return bad;
  }
  string wrong(const ObjContent& head) {
    auto a = audit();
    a.content[CEPH_NOSNAP] = head;
    return wrong(a);
  }
  string wrong() { return wrong(audit()); }
  World after;
  void next_burst() {
    base = after;
    burst.clear();
  }
  /// The OSD and the model start with this
  void start_with(const World& w) {
    base = osd = w;
    pg_version = w.version;
    burst.clear();
  }

  static WOp log_add(ceph::real_time t, const vector<string>& names) {
    cls::log::ops::add_op add;
    for (auto& n : names) {
      add.entries.emplace_back(t, "section", n, bl("data of " + n));
    }
    WOp op;
    op.call("log", "add", add);
    return op;
  }
  static WOp lock(ClsLockType type, const string& cookie, int seconds,
                  const string& name = "l") {
    cls_lock_lock_op l;
    l.name = name;
    l.type = type;
    l.cookie = cookie;
    l.duration = utime_t(seconds, 0);
    l.flags = LOCK_FLAG_MAY_RENEW;
    WOp op;
    op.call("lock", "lock", l);
    return op;
  }
  static WOp unlock(const string& cookie, const string& name = "l") {
    cls_lock_unlock_op u;
    u.name = name;
    u.cookie = cookie;
    WOp op;
    op.call("lock", "unlock", u);
    return op;
  }
  static ROp assert_locked(const string& cookie) {
    cls_lock_assert_op a;
    a.name = "l";
    a.type = ClsLockType::EXCLUSIVE;
    a.cookie = cookie;
    ROp op;
    op.call("lock", "assert_locked", a);
    return op;
  }
  static WOp version_inc() {
    WOp op;
    op.call("version", "inc", cls_version_inc_op());
    return op;
  }
  static WOp write_op(uint64_t off, const string& data) {
    WOp op;
    op.write(off, bl(data));
    return op;
  }
};

/// A value as an object class encodes it
template <typename... T>
string encoded(const T&... t)
{
  using ceph::encode;
  bufferlist b;
  (encode(t, b), ...);
  return b.to_str();
}

} // anonymous namespace

TEST_F(ClientOpsModel, WritesInTheOrderOfTheirVersions)
{
  write(0, "aaaa", 2);
  write(2, "bbbb", 1).client = 1;
  read("aaaabb", 2);
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ(2u, w->version);
  EXPECT_EQ(6u, w->head.size);
}

TEST_F(ClientOpsModel, OrderOfAClientsWrites)
{
  // Both in flight, but from one client: they stay in the order it sent them
  write(0, "aaaa", 2);
  write(2, "bbbb", 1);
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, LostWrite)
{
  write(0, "aaaa", 1);
  write(0, "bbbb", 2);
  read("aaaa", 2);
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, StaleRead)
{
  auto& first = write(0, "aaaa", 1);
  first.end = 10;
  burst.reserve(10);
  auto& second = write(0, "bbbb", 2);
  second.start = 11;
  second.end = 20;
  auto& stale = read("aaaa", 1);
  stale.start = 21;
  EXPECT_FALSE(check());
  // It is fine as long as the second write has not been answered
  burst.back().start = 15;
  EXPECT_TRUE(check()) << explained;
}

TEST_F(ClientOpsModel, OrderOfWritesThatDidNotOverlap)
{
  burst.reserve(10);
  auto& first = write(0, "aaaa", 2);
  first.end = 10;
  auto& second = write(0, "bbbb", 1);
  second.client = 1;
  EXPECT_TRUE(check()) << explained;
  second.start = 11;
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, SameVersionTwice)
{
  write(0, "aaaa", 1);
  write(0, "bbbb", 1);
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, ReadSeesAllOfAVectorOrNothing)
{
  WOp op;
  op.write(0, bl("aaaa"));
  op.setxattr("key", bl("value"));
  add(op, 0, 1, true);
  ROp both;
  both.getxattr("key", nullptr, nullptr);
  both.read(0, 4, nullptr, nullptr);
  auto& r = add(both, 0, 1, false);
  r.outs[0] = bl("value");
  r.outs[1] = bl("aaaa");
  EXPECT_TRUE(check()) << explained;
  burst.back().outs[1] = bl("");
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, FailedGuardChangesNothing)
{
  WOp make;
  make.write(0, bl("aaaa"));
  apply(make);
  WOp op;
  op.assert_version(7);
  op.write(0, bl("bbbb"));
  auto& r = add(op, -EOVERFLOW, 1, true);
  r.rvals[0] = -EOVERFLOW;
  read("aaaa", 1);
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ(1u, w->version);
  burst.back().outs[0] = bl("bbbb");
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, ReplyToAResentWrite)
{
  // The first reply was lost. The second comes from the log: without output.
  WOp op;
  op.write(0, bl("aaaa"));
  add(op, 0, 1, true);
  remove(0, 2);
  read_enoent();
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_FALSE(w->head.visible());
}

TEST_F(ClientOpsModel, DeleteOfNothing)
{
  remove(-ENOENT, 0).rvals[0] = -ENOENT;
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_FALSE(w->head.exists);
  burst.back().rc = 0;
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, WriteOfABlocklistedClient)
{
  // May or may not have come through; what others read tells
  write(0, "aaaa", 1);
  auto& fenced = write(0, "bbbb", 0);
  fenced.client = 1;
  fenced.unknown = true;
  fenced.rc = -EBLOCKLISTED;
  read("bbbb", 2);
  EXPECT_TRUE(check()) << explained;
  burst.back().outs[0] = bl("aaaa");
  burst.back().version = 1;
  EXPECT_TRUE(check()) << explained;
  burst.back().outs[0] = bl("bbaa");
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, OldTruncateSeq)
{
  WOp make;
  make.write(0, bl("aaaaaaaa"));
  make.truncated(5, 8);
  apply(make);
  // Sent before the truncation, and arrives late: nothing past the end
  WOp late;
  late.write(6, bl("bbbb"));
  late.truncated(4, 100);
  apply(late);
  EXPECT_EQ("aaaaaabb", head());
  // Sent after a truncation that the object has not seen
  WOp next;
  next.write(5, bl("c"));
  next.truncated(6, 2);
  apply(next);
  EXPECT_EQ(string("aa\0\0\0c", 6), head());
}

TEST_F(ClientOpsModel, ReadOfATruncatedFile)
{
  WOp make;
  make.write(0, bl("aaaaaaaa"));
  make.truncated(4, 100);
  apply(make);
  ROp op;
  op.read(0, 100, nullptr, nullptr);
  op.truncated(5, 3);
  auto& r = add(op, 0, 1, false);
  r.outs[0] = bl("aaa");
  EXPECT_TRUE(check()) << explained;
  r.outs[0] = bl("aaaaaaaa");
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, CloneAndRollback)
{
  WOp make;
  make.write(0, bl("aaaa"));
  make.setxattr("key", bl("old"));
  apply(make, SnapContext(1, {1}));
  WOp change;
  change.write(0, bl("bb"));
  change.setxattr("key", bl("new"));
  apply(change, SnapContext(2, {2, 1}));
  EXPECT_EQ("bbaa", head());
  auto at = base.at_snap(2);
  ASSERT_TRUE(at);
  EXPECT_EQ("aaaa", at->data.read(0, at->size).to_str());
  WOp back;
  back.selfmanaged_snap_rollback(2);
  apply(back, SnapContext(2, {2, 1}));
  EXPECT_EQ("aaaa", head());
  EXPECT_EQ("old", base.head.xattrs->find("key")->second->bl.to_str());
}

TEST_F(ClientOpsModel, OmapInOneVector)
{
  WOp op;
  op.omap_set({{"a", bl("1")}, {"b", bl("2")}});
  op.omap_clear();
  op.omap_set({{"c", bl("3")}, {"d", bl("4")}});
  op.omap_rm_keys({"c"});
  op.omap_set_header(bl("header"));
  apply(op);
  ASSERT_EQ(1u, base.head.omap->size());
  EXPECT_EQ("d", base.head.omap->begin()->first);
  EXPECT_EQ("header", base.head.omap_header->bl.to_str());
}

TEST_F(ClientOpsModel, WhiteoutUntilItsClonesAreTrimmed)
{
  WOp make;
  make.write(0, bl("aaaa"));
  apply(make);
  WOp change;
  change.write(0, bl("bb"));
  apply(change, SnapContext(2, {2}));
  base.remove_snap(2);
  WOp del;
  del.remove();
  apply(del, SnapContext(2, {}));
  ASSERT_TRUE(base.head.whiteout);
  // changes nothing; the version is of the mark, or 0 when it is gone
  WOp zero;
  zero.zero(0, 10);
  add(zero, 0, base.version, true);
  EXPECT_TRUE(check()) << explained;
  burst.back().version = 0;
  EXPECT_TRUE(check()) << explained;
  burst.back().version = base.version - 1;
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, TwoWritesOfWhichOneChangesNothing)
{
  // The first that drops the reference changes the object, and the other does
  // not. Their versions are the same, so they do not tell which was first.
  WOp make;
  make.create(false);
  apply(make);
  for (auto tag : {"one", "two"}) {
    WOp get;                    // a method sees the xattrs from before the op
    cls_refcount_get(get, tag);
    apply(get);
  }
  for (int i = 0; i < 2; ++i) {
    WOp op;
    cls_refcount_put(op, "one");
    auto& r = add(op, 0, base.version + 1, true);
    r.client = i;
    r.env.mtime = utime_t(100 + i, 0);
  }
  auto w = check();
  ASSERT_TRUE(w) << explained;
  ObjContent real;
  real.version = base.version + 1;
  for (auto& [name, value] : *w->head.xattrs) {
    real.xattrs[name] = value->bl;
  }
  for (int i = 0; i < 2; ++i) {
    Obj model = w->head;
    real.mtime = utime_t(100 + i, 0);
    Learned learned;
    EXPECT_EQ("", compare(model, real, {}, {}, learned));
    adopt(model, real, {});
    EXPECT_EQ(real.mtime, model.mtime);
  }
  real.mtime = utime_t(99, 0);
  Learned learned;
  EXPECT_NE("", compare(w->head, real, {}, {}, learned));
}

/// A copy has the version of its source. That can be lower than what the
/// object had before, and does not say when the copy was made.
TEST_F(ClientOpsModel, CopyAmongWrites)
{
  burst.reserve(10);
  write(0, "before", 5);
  copy("copied", 3);
  read("copied", 3).client = 2;
  read("before", 5).client = 3;
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ(5u, w->version);
  EXPECT_EQ(3u, w->head.user_version);
  EXPECT_EQ(0u, w->head.truncate_seq);

  auto& late = write(0, "after!", 6);
  late.client = 4;
  after(late, burst[1]);
  w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ("after!", w->head.data.read(0, 6).to_str());

  // the copy came after that: so nobody could see what it replaced
  after(burst[1], late);
  late.start = 1;
  late.end = 1000;
  after(read("after!", 6), burst[1]);
  EXPECT_FALSE(check());
}

/// Both orders explain the replies. What is there at the end tells which it was
TEST_F(ClientOpsModel, CopyOrWriteFirst)
{
  burst.reserve(10);
  auto& copied = copy("copied", 3);
  auto& other = write(0, "WR", 5);

  Checker checker(base, burst);
  for (string all : {"copied", "WRpied"}) {
    auto w = checker.check([&] (const World& w) {
      return w.head.data.read(0, 6).to_str() == all ? "" : "not that";
    });
    ASSERT_TRUE(w) << all;
    EXPECT_TRUE(checker.open());
  }
  EXPECT_FALSE(checker.check([] (const World&) { return "neither"; }));

  after(other, copied);
  Checker one_way(base, burst);
  auto w = one_way.check();
  ASSERT_TRUE(w);
  EXPECT_FALSE(one_way.open());
  EXPECT_EQ("WRpied", w->head.data.read(0, 6).to_str());
}

/// The version in the ENOENT is that of the PG. The one of the copy is of
/// another PG, and does not say where this one was.
TEST_F(ClientOpsModel, DeleteOfNothingAndACopy)
{
  base.version = 57;
  burst.reserve(10);
  remove(-ENOENT, 90).rvals[0] = -ENOENT;
  auto& copied = copy("copied", 80);
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ("copied", w->head.data.read(0, 6).to_str());
  EXPECT_EQ(80u, w->version);

  // The PG was at v80 at least once the copy was there
  burst[0].version = 70;
  EXPECT_TRUE(check()) << explained;
  burst[0].version = 90;
  after(burst[0], copied);
  EXPECT_FALSE(check());

  // A write does say where the PG was
  burst.clear();
  remove(-ENOENT, 90).rvals[0] = -ENOENT;
  write(0, "aaaa", 80);
  EXPECT_FALSE(check());
}

/// Each op overlaps the next ones, so the object is not idle for long. A copy
/// could go anywhere, as its version does not say when it was made.
TEST_F(ClientOpsModel, ManyCopiesInALongBurst)
{
  constexpr int n = 40;
  burst.reserve(n);
  string data = "........";
  uint64_t version = 0;
  for (int i = 0; i < n; ++i) {
    Record *r;
    if (i % 4 == 3) {
      r = &read(data, version);
    } else if (i % 4 == 0) {
      const string two = std::to_string(10 + i);
      version = 1000 + i;
      r = &write(i % 7, two, version);
      data.replace(i % 7, 2, two);
    } else {
      version = 10 + i / 8;
      data = "copy" + std::to_string(1000 + i / 8);
      r = &copy(data, version);
    }
    r->client = i % 5;
    r->start = 10 * i + 1;
    r->end = 10 * i + 45;
  }
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ(data, w->head.data.read(0, 8).to_str());

  // When there are too many orders to try, nobody knows
  Checker impatient(base, burst);
  impatient.patience = 20;
  EXPECT_FALSE(impatient.check());
  EXPECT_TRUE(impatient.undecided());

  burst[3].outs[0] = bl("nonsense");
  Checker wrong(base, burst);
  EXPECT_FALSE(wrong.check());
  EXPECT_FALSE(wrong.undecided());
  EXPECT_NE(string::npos, wrong.explain().find("first difference")) << wrong.explain();
}

/// While the pool is full its client holds back the writes that do not say that
/// they may run then
TEST_F(ClientOpsModel, WritesThatAFullPoolHoldsBack)
{
  base.version = 99;
  write(0, "aaaa", 101);
  remove(0, 100).passes_full = true;
  base.head.exists = true;
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ("aaaa", w->head.data.read(0, 4).to_str());
  burst[1].passes_full = false;
  EXPECT_FALSE(check());
  burst[0].passes_full = burst[1].passes_full = true;
  EXPECT_FALSE(check());

  // It holds back a read that waits for writes, too
  burst.clear();
  read_enoent().rwordered = true;
  remove(0, 100);
  EXPECT_FALSE(check());
  burst[1].passes_full = true;
  EXPECT_TRUE(check()) << explained;

  // and those of a client that is blocklisted after that
  burst.clear();
  write(0, "aaaa", 0);
  write(0, "bbbb", 0);
  for (auto& r : burst) {
    r.unknown = true;
    r.rc = -EBLOCKLISTED;
  }
  read("bbbb", 100).client = 1;
  read("aaaa", 101).client = 1;
  EXPECT_FALSE(check());
  burst[1].passes_full = true;
  EXPECT_TRUE(check()) << explained;
}

TEST_F(ClientOpsModel, OrderedReadsAndTheWritesOfTheirClient)
{
  // All in flight at the same time
  write(0, "aaaa", 1);
  read("aaaa", 1).rwordered = true;
  write(0, "bbbb", 2);
  EXPECT_TRUE(check()) << explained;
  // It must not see the write that was sent after it
  burst[1].outs[0] = bl("bbbb");
  burst[1].version = 2;
  EXPECT_FALSE(check());
  burst[1].rwordered = false;
  EXPECT_TRUE(check()) << explained;
  // nor miss the one that was sent before it
  burst.clear();
  write(0, "aaaa", 1);
  write(0, "bbbb", 2);
  read("aaaa", 1);
  EXPECT_TRUE(check()) << explained;
  burst[2].rwordered = true;
  EXPECT_FALSE(check());
  burst[2].client = 1;
  EXPECT_TRUE(check()) << explained;
}

TEST_F(ClientOpsModel, FailedGuardOfAWriteSawTheVersionInItsReply)
{
  write(0, "aaaa", 1);
  write(0, "bbbb", 2);
  WOp op;
  op.cmpext(0, bl("bbbb"), nullptr);
  op.write(0, bl("cccc"));
  auto& r = add(op, -4095, 1, true);
  r.client = 1;
  r.rvals[0] = -4095;
  EXPECT_TRUE(check()) << explained;
  // That it was judged on version 1 would explain it, but it was not
  r.version = 2;
  EXPECT_FALSE(check());
  // The reply to a resent one does not say
  r.version = 0;
  EXPECT_TRUE(check()) << explained;
}

TEST_F(ClientOpsModel, OneVersionForAWriteOfABlocklistedClient)
{
  write(0, "aaaa", 10);
  auto& fenced = write(0, "bbbb", 0);
  fenced.client = 1;
  fenced.unknown = true;
  fenced.rc = -EBLOCKLISTED;
  read("bbbb", 12);
  read("bbbb", 12);
  auto w = check();
  ASSERT_TRUE(w) << explained;
  EXPECT_EQ(12u, w->head.user_version);
  // Seen with two versions, it was applied twice
  burst.back().version = 15;
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, TmapUpdate)
{
  auto update = [&] (std::initializer_list<std::pair<char, string>> commands) {
    bufferlist cmd;
    for (auto& [command, key] : commands) {
      encode(__u8(command), cmd);
      encode(key, cmd);
      if (command == CEPH_OSD_TMAP_SET) {
        encode(bl("v" + key), cmd);
      }
    }
    WOp op;
    op.tmap_update(cmd);
    return op;
  };
  auto expect_entries = [&] (const std::map<string, bufferlist>& entries) {
    bufferlist data;
    encode(bufferlist(), data);
    encode(entries, data);
    EXPECT_EQ(data.to_str(), head());
  };
  auto set = update({{CEPH_OSD_TMAP_SET, "b"}});
  apply(set);
  expect_entries({{"b", bl("vb")}});
  auto rename = update({{CEPH_OSD_TMAP_SET, "c"}, {CEPH_OSD_TMAP_RM, "b"}});
  apply(rename);
  expect_entries({{"c", bl("vc")}});
  // A key that is not there: nothing changes
  auto wrong = update({{CEPH_OSD_TMAP_SET, "a"}, {CEPH_OSD_TMAP_RM, "x"}});
  add(wrong, -ENOENT, 0, true).rvals[0] = -ENOENT;
  EXPECT_TRUE(check()) << explained;
  expect_entries({{"c", bl("vc")}});
}

TEST_F(ClientOpsModel, NoSpaceOnlyForWhatNeedsSome)
{
  WOp make;
  make.write(0, bl("aaaa"));
  apply(make);
  write(2, "bbbb", 0).rc = -ENOSPC;
  EXPECT_FALSE(check());
  burst.back().full_try = true;
  EXPECT_TRUE(check()) << explained;
  burst.clear();
  write(0, "bb", 0).rc = -ENOSPC;
  burst.back().full_try = true;
  EXPECT_FALSE(check());
  burst.clear();
  remove(-ENOSPC, 0).full_try = true;
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsModel, EnoentHasTheVersionOfThePG)
{
  write(0, "aaaa", 5);
  remove(0, 7);
  read_enoent().version = 8;    // of another object, meanwhile
  EXPECT_TRUE(check()) << explained;
  burst.back().version = 6;     // it was still there
  EXPECT_FALSE(check());
}

TEST_F(ClientOpsUnknowns, OmapUpdates)
{
  pg_version = base.version = osd.version = 40;
  auto first = log_add(begin, {"one", "two"});
  auto second = log_add(begin + 1s, {"three"});
  run(first, {0ms, 10ms, 5ms});
  const auto before = content();
  errors = 7;
  run(second, {20ms, 30ms, 25ms});
  const auto real = content();
  ASSERT_EQ(3u, real.omap.size());
  EXPECT_EQ("", wrong());

  // The omap update of the second one got lost
  auto bad = real;
  bad.omap = before.omap;
  EXPECT_NE("", wrong(bad));
  // only that of the header
  bad = real;
  bad.omap_header = before.omap_header;
  EXPECT_NE("", wrong(bad));
  // A key has the value of another
  bad = real;
  std::swap(bad.omap.begin()->second, std::next(bad.omap.begin())->second);
  EXPECT_NE("", wrong(bad));
  // or the version of one that never was
  bad = real;
  auto last = bad.omap.extract(std::prev(bad.omap.end()));
  const auto dot = last.key().rfind('.');
  last.key().replace(dot - 2, 2, "30");
  bad.omap.insert(std::move(last));
  EXPECT_NE("", wrong(bad));
}

TEST_F(ClientOpsUnknowns, KeysOfSeveralOpsWithOneTime)
{
  // All with the time of the header, and versions that become a digit longer
  pg_version = base.version = osd.version = 90;
  int n = 0;
  for (int errors_before : {8, 3, 1, 2, 1}) {
    errors = errors_before;
    vector<string> names;
    for (int i = 0; i < 12 + errors_before; ++i) {
      names.push_back("name" + std::to_string(n++));
    }
    auto op = log_add(begin, names);
    run(op, {n * 1ms, n * 1ms + 500ms, n * 1ms + 100ms}, errors_before);
  }
  const auto real = content();
  ASSERT_EQ(size_t(n), real.omap.size());
  EXPECT_EQ("", wrong());
  next_burst();
  for (auto& [k, v] : real.omap) {
    ASSERT_TRUE(base.head.omap->count(k));
    EXPECT_TRUE(base.head.omap->find(k)->second->bl.contents_equal(v));
  }
}

TEST_F(ClientOpsUnknowns, CounterNextToARandomTag)
{
  auto inc = version_inc();
  run(inc, {0ms, 10ms, 5ms});
  const auto before = content();
  run(inc, {20ms, 30ms, 25ms});
  EXPECT_EQ("", wrong());
  auto lost = content();
  lost.xattrs = before.xattrs;
  EXPECT_NE("", wrong(lost));
}

TEST_F(ClientOpsUnknowns, WhatAReadSawIsUsedByTheNextOp)
{
  auto inc = version_inc();
  run(inc, {0ms, 10ms, 5ms});
  ROp get;
  get.call("version", "read", bufferlist());
  auto& r = run(get, {20ms, 30ms, 25ms});
  cls_version_read_ret ret;
  auto p = r.outs[0].cbegin();
  decode(ret, p);
  cls_version_inc_op same_tag;
  same_tag.conds.emplace_back();
  same_tag.conds.back().ver = ret.objv;
  same_tag.conds.back().cond = VER_COND_EQ;
  WOp again;
  again.call("version", "inc", same_tag);
  EXPECT_EQ(0, run(again, {40ms, 50ms, 45ms}).rc);
  EXPECT_EQ("", wrong());
  // One that the object never had
  same_tag.conds.back().ver.tag[3] ^= 1;
  same_tag.conds.back().ver.ver++;
  WOp other;
  other.call("version", "inc", same_tag);
  auto& bad = run(other, {60ms, 70ms, 65ms});
  EXPECT_EQ(-ECANCELED, bad.rc);
  EXPECT_EQ("", wrong());
  bad.rc = bad.rvals[0] = 0;
  bad.version++;
  EXPECT_NE("", wrong());
}

TEST_F(ClientOpsUnknowns, OutputWithAKeyThatTheModelNamed)
{
  auto add = log_add(begin, {"one", "two"});
  errors = 3;
  run(add, {0ms, 10ms, 5ms});
  cls::log::ops::list_op list;
  list.from_time = begin - 1h;
  list.to_time = begin + 1h;
  list.max_entries = 1;
  ROp op;
  op.call("log", "list", list);
  run(op, {20ms, 30ms, 25ms});
  // The marker is a key
  cls::log::ops::list_ret ret;
  auto p = burst.back().outs[0].cbegin();
  decode(ret, p);
  list.marker = ret.marker;
  ROp more;
  more.call("log", "list", list);
  auto& last = run(more, {40ms, 50ms, 45ms});
  EXPECT_EQ("", wrong());
  p = last.outs[0].cbegin();
  decode(ret, p);
  ASSERT_EQ(1u, ret.entries.size());
  EXPECT_EQ("two", ret.entries.front().name);
  // The first page again
  last.outs[0] = burst[1].outs[0];
  EXPECT_NE("", wrong());
}

TEST_F(ClientOpsUnknowns, LockThatWasTakenLate)
{
  // The PG was down for 20 s
  auto take = lock(ClsLockType::EXCLUSIVE, "a", 1);
  auto held = assert_locked("a");
  run(take, {0ms, 20000ms, 19900ms});
  ASSERT_EQ(0, run(held, {20010ms, 20020ms, 20015ms}).rc);
  EXPECT_EQ("", wrong());

  // It can also have been taken at once, when only the reply was late
  start_with({});
  run(take, {0ms, 20000ms, 10ms});
  auto& expired = run(held, {10000ms, 10010ms, 10005ms});
  ASSERT_EQ(-EBUSY, expired.rc);
  EXPECT_EQ("", wrong());
  // But it does not last longer than it should
  expired.start_time = begin + 25s;
  expired.end_time = begin + 25s;
  expired.rc = expired.rvals[0] = 0;
  expired.version = 1;
  EXPECT_NE("", wrong());
}

TEST_F(ClientOpsUnknowns, OneThatExpiresInBetween)
{
  // No time at the start or the end of the first explains both others
  auto take = lock(ClsLockType::EXCLUSIVE, "a", 10);
  auto held = assert_locked("a");
  run(take, {0ms, 40000ms, 20000ms});
  ASSERT_EQ(0, run(held, {28000ms, 29000ms, 28500ms}).rc);
  ASSERT_EQ(-EBUSY, run(held, {31000ms, 32000ms, 31500ms}).rc);
  EXPECT_EQ("", wrong());
}

TEST_F(ClientOpsUnknowns, OpsThatWaitedPastAnExpiry)
{
  // One runs after the first lock has expired, and the next one before the
  // second lock has. Both were under way for a long time.
  auto one = lock(ClsLockType::EXCLUSIVE, "a", 10, "one");
  auto two = lock(ClsLockType::EXCLUSIVE, "a", 11, "two");
  run(one, {0ms, 10ms, 5ms});
  run(two, {20ms, 30ms, 25ms});
  auto take = lock(ClsLockType::EXCLUSIVE, "b", 0, "one");
  auto drop = unlock("a", "two");
  ASSERT_EQ(0, run(take, {1000ms, 40000ms, 10500ms}, 1).rc);
  ASSERT_EQ(0, run(drop, {1000ms, 40000ms, 10800ms}).rc);
  EXPECT_EQ("", wrong());

  // A lock that had expired when the op ran, though not when it was sent
  start_with({});
  run(one, {0ms, 10ms, 5ms});
  auto gone = unlock("a", "one");
  auto& r = run(gone, {1000ms, 40000ms, 30000ms});
  ASSERT_EQ(-ENOENT, r.rc);
  EXPECT_EQ("", wrong());
  r.end_time = begin + 2s;
  EXPECT_NE("", wrong());
}

TEST_F(ClientOpsUnknowns, OnlyTheAuditTells)
{
  // Whether the first holder is dropped does not show in the reply
  auto first = lock(ClsLockType::SHARED, "a", 5);
  run(first, {0ms, 10ms, 5ms});
  ASSERT_EQ("", wrong());
  next_burst();
  const auto before = osd;
  auto second = lock(ClsLockType::SHARED, "b", 3600);
  run(second, {1000ms, 9000ms, 8000ms});
  const auto one_holder = content();
  EXPECT_EQ("", wrong());
  burst.clear();
  osd = before;
  pg_version = before.version;
  run(second, {1000ms, 9000ms, 2000ms});
  const auto two_holders = content();
  EXPECT_GT(two_holders.xattrs.begin()->second.length(),
            one_holder.xattrs.begin()->second.length());
  EXPECT_EQ("", wrong());
  // The first had expired when this one was sent
  burst.back().start_time = begin + 6s;
  EXPECT_NE("", wrong());
}

TEST_F(ClientOpsUnknowns, ClocksThatDoNotAgree)
{
  // That of the OSD is 1.5 s ahead
  auto take = lock(ClsLockType::EXCLUSIVE, "a", 100);
  cls_lock_get_info_op g;
  g.name = "l";
  ROp info;
  info.call("lock", "get_info", g);
  run(take, {0ms, 10ms, 1505ms});
  run(info, {20ms, 30ms, 1525ms});
  EXPECT_NE("", wrong());
  for (auto [skew, right] : {std::pair(1000ms, false), std::pair(2000ms, true)}) {
    Checker checker(base, burst);
    checker.skew = skew;
    EXPECT_EQ(right, checker.check().has_value());
  }
}

TEST_F(ClientOpsUnknowns, ExpiryOutsideTheOp)
{
  auto take = lock(ClsLockType::EXCLUSIVE, "a", 100);
  run(take, {0ms, 1000ms, 900ms});
  EXPECT_EQ("", wrong());
  burst.back().end_time = begin + 100ms;
  EXPECT_NE("", wrong());
}

#ifdef WITH_RADOSGW
TEST_F(ClientOpsUnknowns, KeysWithRandomNames)
{
  // A ping of an unknown site stores it under a new UUID, and a list has the
  // sites in the order of these
  auto call = [] (const char *method, auto... args) {
    bufferlist in;
    (encode(args, in), ...);
    WOp op;
    op.call("rbd", method, in);
    return op;
  };
  auto uuid = call("mirror_uuid_set", string("me"));
  auto mode = call("mirror_mode_set", uint32_t(1));
  vector<WOp> pings;
  for (int i = 0; i < 3; ++i) {
    pings.push_back(call("mirror_peer_ping", "site" + std::to_string(i),
                         "fsid" + std::to_string(i), uint8_t(1)));
  }
  ROp list;
  list.call("rbd", "mirror_peer_list", bufferlist());
  std::set<vector<char>> orders;
  for (int i = 0; i < 20; ++i) {
    SCOPED_TRACE(i);
    start_with({});
    int t = 0;
    auto step = [&] (auto& op) -> auto& {
      t += 10;
      auto& r = run(op, {t * 1ms, (t + 5) * 1ms, (t + 2) * 1ms});
      EXPECT_EQ(0, r.rc);
      return r;
    };
    step(uuid);
    step(mode);
    for (auto& ping : pings) {
      step(ping);
    }
    auto& r = step(list);
    const string all = r.outs[0].to_str();
    vector<char> order;
    for (size_t at = 0; (at = all.find("site", at)) != string::npos; at += 4) {
      order.push_back(all[at + 4]);
    }
    orders.insert(order);
    EXPECT_EQ("", wrong());
    // Another site
    string bad = all;
    bad[bad.find("site") + 4] = '7';
    r.outs[0] = bl(bad);
    EXPECT_NE("", wrong());
  }
  EXPECT_GT(orders.size(), 3u);
}

TEST_F(ClientOpsUnknowns, EpochsInTheOlhLogGoUp)
{
  // The epoch of an entry is the time at which it was added. A gateway deletes
  // all up to one that it read.
  auto link = [] (const string& instance) {
    // rgw_cls_link_olh_op, whose zones_trace would need more than its header
    bufferlist in;
    using ceph::encode;
    ENCODE_START(5, 1, in);
    encode(cls_rgw_obj_key("key", instance), in);
    encode(string("olh"), in);                          // olh_tag
    encode(true, in);                                   // delete_marker
    encode("tag of " + instance, in);                   // op_tag
    encode(rgw_bucket_dir_entry_meta(), in);
    encode(uint64_t(0), in);                            // olh_epoch
    encode(false, in);                                  // log_op
    encode(uint16_t(0), in);                            // bilog_flags
    encode(uint64_t(0), in);
    encode(ceph::real_time(), in);                      // unmod_since
    encode(false, in);                                  // high_precision_time
    encode(std::set<string>(), in);                     // zones_trace
    ENCODE_FINISH(in);
    WOp op;
    op.call("rgw", "bucket_link_olh", in);
    return op;
  };
  auto list = [] {
    rgw_cls_read_olh_log_op r;
    r.olh.name = "key";
    r.olh_tag = "olh";
    ROp op;
    op.call("rgw", "bucket_read_olh_log", r);
    return op;
  };
  auto epochs = [] (const Record& r) {
    rgw_cls_read_olh_log_ret ret;
    auto p = r.outs[0].cbegin();
    decode(ret, p);
    vector<uint64_t> found;
    for (auto& [epoch, entries] : ret.log) {
      found.push_back(epoch);
    }
    return found;
  };
  WOp init;
  init.create(false);
  init.call("rgw", "bucket_init_index", bufferlist());
  ASSERT_EQ(0, run(init, {0ms, 1ms, 1ms}).rc);
  auto one = link("one"), two = link("two");
  auto read = list();
  ASSERT_EQ(0, run(one, {10ms, 30ms, 25ms}).rc);
  const auto first = epochs(run(read, {24ms, 27ms, 26ms}, 2));
  ASSERT_EQ(1u, first.size());
  // Sent long before the first one ran
  ASSERT_EQ(0, run(two, {11ms, 35ms, 32ms}, 1).rc);
  rgw_cls_trim_olh_log_op t;
  t.olh.name = "key";
  t.olh_tag = "olh";
  t.ver = first[0];
  WOp trim;
  trim.call("rgw", "bucket_trim_olh_log", t);
  ASSERT_EQ(0, run(trim, {28ms, 40ms, 36ms}, 2).rc);
  auto& last = run(read, {37ms, 45ms, 42ms}, 3);
  ASSERT_EQ(1u, epochs(last).size());
  EXPECT_GT(epochs(last)[0], first[0]);
  EXPECT_EQ("", wrong());
  // The entry of the second one got lost
  last.outs[0].clear();
  encode(rgw_cls_read_olh_log_ret(), last.outs[0]);
  EXPECT_NE("", wrong());
}
#endif

TEST_F(ClientOpsUnknowns, WriteOfABlocklistedClientUntilTheAudit)
{
  auto make = write_op(0, "aaaaaaaa"), fenced = write_op(4, "bbbb"), next = write_op(0, "cc");
  ROp stat;
  stat.stat(nullptr, nullptr, nullptr);
  auto others = [&] {
    run(next, {20ms, 30ms, 25ms});
    run(stat, {40ms, 50ms, 45ms});
  };
  // It got in, and all that the others are told is a size
  run(make, {0ms, 1ms, 1ms});
  const auto before = osd;
  fence(run(fenced, {10ms, 15ms, 12ms}, 1));
  others();
  EXPECT_EQ("ccaabbbb", content().data.to_str());
  EXPECT_EQ("", wrong());
  EXPECT_EQ("ccaabbbb", after.head.data.read(0, 8).to_str());
  auto bad = content();
  bad.data = bl("ccaabbaa");
  EXPECT_NE("", wrong(bad));
  // The OSD knew that it had to refuse it
  burst[1].refused = true;
  EXPECT_NE("", wrong());
  bad.data = bl("ccaaaaaa");
  EXPECT_EQ("", wrong(bad));

  // It did not get in
  osd = before;
  pg_version = before.version;
  errors = 3;
  burst.resize(2);
  burst[1].refused = false;
  others();
  EXPECT_EQ("ccaaaaaa", content().data.to_str());
  EXPECT_EQ("", wrong());
  EXPECT_EQ("ccaaaaaa", after.head.data.read(0, 8).to_str());
}

TEST_F(ClientOpsUnknowns, VersionOfTheLastWriteOfABlocklistedClient)
{
  auto make = write_op(0, "aaaa"), fenced = write_op(0, "bbbb");
  run(make, {0ms, 1ms, 1ms});
  errors = 5;
  fence(run(fenced, {10ms, 15ms, 12ms}, 1));
  EXPECT_EQ(7u, content().version);
  EXPECT_EQ("", wrong());
  EXPECT_EQ(7u, after.head.user_version);
  EXPECT_EQ(7u, after.version);
  auto bad = content();
  bad.version = 1;
  EXPECT_NE("", wrong(bad));
}

/// The version of an op that found nothing is that of the PG, so the write that
/// nobody knows of may still have another one
TEST_F(ClientOpsUnknowns, WriteOfABlocklistedClientAfterAnEnoent)
{
  auto make = write_op(0, "aaaa"), fenced = write_op(0, "bbbb"), gone = unlock("a");
  apply(make);
  base.version = base.head.user_version = 100;
  start_with(base);
  auto& r = run(gone, {0ms, 10ms, 1ms});
  ASSERT_EQ(-ENOENT, r.rc);
  r.version = pg_version = 101;
  errors = 3;
  fence(run(fenced, {0ms, 15ms, 12ms}, 1));
  ASSERT_EQ(105u, content().version);
  EXPECT_EQ("", wrong());
  EXPECT_EQ(105u, after.head.user_version);
}

/// An OSD learns some time later that a snapshot was removed. Until then it
/// makes a clone for it.
TEST_F(ClientOpsUnknowns, SnapshotThatTheOSDStillHas)
{
  auto make = write_op(0, "aaaa"), change = write_op(0, "bb");
  WOp del, again;
  del.remove();
  again.create(false);
  again.setxattr("parent", bl("backtrace"));
  const SnapContext old(5, {5}), current(5, {});
  apply(make);
  const auto start = base;
  for (bool knows : {false, true}) {
    for (bool written : {false, true}) {
      for (bool at_once : {false, true}) {
        SCOPED_TRACE(fmt::format("knows {} written {} at once {}", knows, written, at_once));
        start_with(start);
        base.remove_snap(5);
        auto send = [&] (WOp& op, std::chrono::milliseconds t, SnapContext snapc) {
          run(op, {t, t + 1ms, t + 1ms}, 0, snapc);
          if (knows) {
            osd.finish_trim();          // there never was a clone
          }
        };
        if (knows) {
          osd.remove_snap(5);
        }
        if (written) {
          send(change, 0ms, old);
          if (!at_once) {
            EXPECT_EQ("", wrong());
            EXPECT_EQ(!knows, !after.trimming.empty());
            next_burst();
          }
          send(del, 2ms, current);
        } else {
          send(del, 2ms, old);
        }
        EXPECT_EQ(!knows, osd.head.whiteout);
        if (!at_once) {
          EXPECT_EQ("", wrong());
          EXPECT_EQ(!knows, after.head.whiteout);
          next_burst();
        }
        send(again, 4ms, SnapContext());
        EXPECT_EQ(knows ? 0u : 5u, osd.ss.seq);
        EXPECT_EQ("", wrong());
        EXPECT_EQ(osd.ss.seq, after.ss.seq);
        next_burst();
        // Once the clone is gone a delete leaves nothing
        osd.remove_snap(5);
        osd.finish_trim();
        EXPECT_EQ("", wrong());
        next_burst();
        run(del, {6ms, 7ms, 7ms}, 0, current);
        EXPECT_FALSE(osd.head.exists);
        EXPECT_EQ("", wrong());
        EXPECT_FALSE(after.head.exists);
      }
    }
  }
  // It has to know of one that was removed before that, and makes none for it
  start_with(start);
  base.removed_snaps.insert(5);
  run(del, {0ms, 1ms, 1ms}, 0, current);
  auto bad = audit();
  bad.snaps.rc = 0;
  EXPECT_NE("", wrong(bad));
}

/// One lock after the other expires while an op is under way
TEST_F(ClientOpsUnknowns, OpBetweenTwoExpiries)
{
  cls_lock_get_info_op g;
  g.name = "l";
  ROp info;
  info.call("lock", "get_info", g);
  auto a = lock(ClsLockType::SHARED, "a", 1), b = lock(ClsLockType::SHARED, "b", 1),
    c = lock(ClsLockType::SHARED, "c", 1), d = lock(ClsLockType::SHARED, "d", 1);
  cls_lock_get_info_reply reply;
  auto holders = [&] {
    auto p = burst.back().outs[0].cbegin();
    decode(reply, p);
    return reply.lockers.size();
  };
  run(a, {300ms, 300ms, 300ms});
  run(b, {450ms, 450ms, 450ms});
  ASSERT_EQ(0, run(info, {1000ms, 2000ms, 1400ms}).rc);
  ASSERT_EQ(1u, holders());
  EXPECT_EQ("", wrong());
  // It never had only the one that expires first
  auto holder = reply.lockers.extract(reply.lockers.begin());
  ASSERT_EQ("b", holder.key().cookie);
  holder.key().cookie = "a";
  reply.lockers.insert(std::move(holder));
  burst.back().outs[0].clear();
  encode(reply, burst.back().outs[0], 0);
  EXPECT_NE("", wrong());

  // Of a write only the audit shows how many had
  start_with({});
  run(a, {0ms, 0ms, 0ms});
  run(b, {100ms, 100ms, 100ms});
  run(c, {200ms, 200ms, 200ms});
  EXPECT_EQ("", wrong());
  next_burst();
  run(d, {500ms, 1210ms, 1120ms});
  run(info, {1210ms, 1210ms, 1210ms});
  ASSERT_EQ(1u, holders());
  burst.pop_back();
  EXPECT_EQ("", wrong());
}

TEST_F(ClientOpsUnknowns, DeleteBeforeItsLastCloneIsTrimmed)
{
  auto make = write_op(0, "aaaa"), change = write_op(0, "bb"), more = write_op(0, "cccc"),
    last = write_op(0, "dd");
  apply(make, SnapContext(1, {1}));
  apply(change, SnapContext(2, {2, 1}));
  ASSERT_EQ(1u, base.clones.size());
  base.remove_snap(2);
  const auto start = base;
  WOp del;
  del.remove();
  WOp guard;
  guard.assert_version(1);
  guard.write(0, bl("x"));
  ROp list;
  list.list_snaps(nullptr, nullptr);
  for (int trimmed_after : {0, 1, 2, 9}) {
    SCOPED_TRACE(trimmed_after);
    start_with(start);
    int n = 0;
    auto step = [&] (WOp& op, std::chrono::milliseconds t, SnapContext snapc) {
      if (n++ == trimmed_after) {
        osd.finish_trim();
      }
      EXPECT_EQ(0, run(op, {t, t + 5ms, t + 1ms}, 0, snapc).rc);
    };
    step(del, 0ms, SnapContext(2, {1}));
    // A whiteout has the version of the delete, and nothing has none
    EXPECT_EQ(trimmed_after ? -ERANGE : -EOVERFLOW, run(guard, {6ms, 7ms, 7ms}).rc);
    EXPECT_EQ("", wrong());
    step(more, 10ms, SnapContext());
    // and it kept the seq
    run(list, {16ms, 17ms, 17ms}, 0, {}, CEPH_SNAPDIR);
    EXPECT_EQ(trimmed_after < 2 ? 0u : 2u, osd.ss.seq);
    EXPECT_EQ("", wrong());
    step(last, 20ms, SnapContext(2, {1}));
    // so the last write makes no clone; else it does
    const bool clone = trimmed_after < 2;
    EXPECT_EQ(clone, osd.at_snap(1) != nullptr);
    EXPECT_EQ("", wrong(audit({1})));
    EXPECT_EQ(clone, after.at_snap(1) != nullptr);

    // Without the list only the audit tells, or a read at the snapshot
    std::erase_if(burst, [] (const Record& r) { return r.env.snap == CEPH_SNAPDIR; });
    EXPECT_EQ("", wrong(audit({1})));
    EXPECT_EQ(clone, after.at_snap(1) != nullptr);
    if (clone) {
      auto bad = audit({1});
      bad.content[1].data = bl("dddd");
      EXPECT_NE("", wrong(bad));
      bad.content[1] = content(nullptr);
      EXPECT_NE("", wrong(bad)) << "the list of clones has it";
    }
    ROp read;
    read.read(0, 0, nullptr, nullptr);
    auto& r = run(read, {30ms, 35ms, 31ms}, 0, {}, 1);
    EXPECT_EQ(clone ? 0 : -ENOENT, r.rc);
    EXPECT_EQ("", wrong(audit({1})));
    if (clone) {
      r.outs[0] = bl("dddd");
      EXPECT_NE("", wrong(audit({1})));
    }
  }
}

TEST(ClientOpsSame, OnlyWhatWasMadeUpMayDiffer)
{
  const utime_t t(ceph::real_clock::now()), other_t(t.to_real_time() + other_clock);
  auto value = [] (utime_t t, uint64_t version, uint64_t count, const string& tag) {
    return encoded(count, t, "key_" + std::to_string(version) + ".2", tag, uint32_t(7));
  };
  const string guess = value(t, 99, 41, "ABCD"),
    other = value(other_t, other_version(99), 41, "VUXW");
  const Slack slack{1s, 5s, 10, 3};
  auto fits = [&] (const string& real) {
    Learned learned;
    return same(guess, &other, real, slack, learned);
  };
  auto later = [&] (std::chrono::nanoseconds d) { return utime_t(t.to_real_time() + d); };
  EXPECT_TRUE(fits(guess));
  EXPECT_TRUE(fits(value(later(3s), 97, 41, "x/9+")));
  EXPECT_TRUE(fits(value(later(-1s), 102, 41, "ABCD")));       // longer
  EXPECT_FALSE(fits(value(later(6s), 99, 41, "ABCD")));
  EXPECT_FALSE(fits(value(later(-2s), 99, 41, "ABCD")));
  EXPECT_FALSE(fits(value(t, 103, 41, "ABCD")));
  EXPECT_FALSE(fits(value(t, 88, 41, "ABCD")));
  EXPECT_FALSE(fits(value(t, 99, 40, "ABCD")));
  EXPECT_FALSE(fits(value(t, 99, 41, "ABCDE")));
  EXPECT_FALSE(fits(value(t, 99, 41, "A_CD")));
  EXPECT_FALSE(fits(guess + "x"));
  EXPECT_FALSE(fits(guess.substr(0, guess.size() - 1)));
}

TEST(ClientOpsSame, VersionsAsNumbers)
{
  // The last byte of 227 and 2275 is the same, and 99 and 995 differ in both
  for (uint64_t version : {99, 227, 228, 64000}) {
    SCOPED_TRACE(version);
    auto value = [] (uint64_t v) { return encoded(uint8_t(9), v, uint64_t(41)); };
    const string guess = value(version), other = value(other_version(version));
    auto fits = [&] (const string& real) {
      Learned learned;
      return same(guess, &other, real, {0s, 0s, 6, 1}, learned);
    };
    EXPECT_TRUE(fits(guess));
    EXPECT_TRUE(fits(value(version - 6)));
    EXPECT_TRUE(fits(value(version + 1)));
    EXPECT_FALSE(fits(value(version - 7)));
    EXPECT_FALSE(fits(value(version + 2)));
    EXPECT_FALSE(fits(encoded(uint8_t(9), version, uint64_t(40))));
  }
}

TEST(ClientOpsSame, RandomBytesThatLookLikeDigits)
{
  // "6" and "65" could be a version, and so could "0" and "05"
  const string random = "\x60\x90\x75\xe4\xa6\x46\xb1\x2d";
  string second = random;
  for (auto& c : second) {
    c ^= other_random;
  }
  ASSERT_EQ('5', second[0]);
  for (string before : {"\xfe" "6", "\xfe" "0", "\xfe"}) {
    auto value = [&] (const string& random) { return before + random + encoded(41); };
    const string guess = value(random), other = value(second);
    Learned learned;
    EXPECT_TRUE(same(guess, &other, value("\xef\xbc\xae\x2b\x6e\xc4\x0d\x85"), {}, learned));
    EXPECT_FALSE(same(guess, &other, value(random), {}, learned)) << "it was another one";
  }
}

TEST(ClientOpsSame, PrintedTimes)
{
  const auto now = ceph::real_clock::now();
  auto value = [] (ceph::real_time t) {
    const uint64_t ns = t.time_since_epoch().count();
    return fmt::format("1_{:011}.{:09}/{:010}.{:06}_{:020}v2{:020}/", ns / 1000000000,
                       ns % 1000000000, ns / 1000000000, ns / 1000 % 1000000, UINT64_MAX - ns,
                       UINT64_MAX - ns) +
      encoded(ns, ns - 1);
  };
  const string guess = value(now), other = value(now + other_clock);
  const Slack slack{0s, 5s, 0, 0};
  Learned learned;
  EXPECT_TRUE(same(guess, &other, value(now + 3s), slack, learned));
  EXPECT_FALSE(same(guess, &other, value(now + 2s), slack, learned)) << "it was 3 s before";
  learned = {};
  EXPECT_FALSE(same(guess, &other, value(now + 6s), slack, learned));
}

TEST(ClientOpsSame, LearnedInsteadOfMadeUp)
{
  const utime_t t(ceph::real_clock::now()), other_t(t.to_real_time() + other_clock);
  auto v = make_value(bl(encoded(t, string("_17.1"), string("AAAA"))),
                      bl(encoded(other_t, string("_175.1"), string("VVVV"))));
  const auto real = bl(encoded(utime_t(t.to_real_time() + 1s), string("_14.1"), string("/tag")));
  Learned learned;
  ASSERT_TRUE(same(v->bl, v->other, real, {0s, 2s, 5, 0}, learned));
  auto fixed = learn(v, learned);
  EXPECT_FALSE(fixed->soft());
  EXPECT_TRUE(fixed->bl.contents_equal(real));
  // Not all of it is known
  learned.strings.clear();
  auto partly = learn(v, learned);
  EXPECT_TRUE(partly->soft());
  EXPECT_TRUE(same(partly->bl, partly->other, real, {}, learned));
}

TEST(ClientOpsData, HardBytesNextToSoftOnes)
{
  Data d;
  d.write(0, make_value(bl("hard")));
  d.write(4, make_value(bl("AAAA"), bl("VVVV")));
  d.write(6, make_value(bl("hard")));
  auto other = [] (Data o) {
    o.replace_soft([] (const ValueRef& v) { return make_value(*v->other); });
    return std::optional(o.read(0, 10));
  };
  Learned learned;
  EXPECT_TRUE(same(d.read(0, 10), other(d), bl("hardxyhard"), {}, learned));
  learned = {};
  EXPECT_FALSE(same(d.read(0, 10), other(d), bl("hbrdxyhard"), {}, learned));
  const Data clone = d;
  d.adopt(bl("hardxyhard"));
  EXPECT_FALSE(d.any_soft());
  EXPECT_EQ("hardxyhard", d.read(0, 10).to_str());
  EXPECT_TRUE(clone.any_soft());
}

TEST(ClientOpsData, ExtentsAndHoles)
{
  Data d;
  d.write(0, make_value(bl("aaaaaaaa")));
  d.write(2, make_value(bl("bb")));
  d.zero(5, 1);
  EXPECT_EQ(string("aabba\0aa", 8), d.read(0, 8).to_str());
  d.truncate(3);
  EXPECT_EQ(string("aab\0\0", 5), d.read(0, 5).to_str());
  Data copy = d;
  copy.write(0, make_value(bl("c")));
  EXPECT_EQ("aab", d.read(0, 3).to_str());
  EXPECT_EQ("cab", copy.read(0, 3).to_str());
}
