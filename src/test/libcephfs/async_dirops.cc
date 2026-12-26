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

// Tests for client_async_dirops: create and unlink return before the MDS has
// answered. Most of them make the MDS hold back its replies, so that there is
// time to look at what happens in between. They change settings of rank 0, so
// don't run two of them at the same time.

#include "gtest/gtest.h"
#include "include/compat.h"
#include "include/cephfs/libcephfs.h"
#include "include/rados.h" // for EBLOCKLISTED
#include "common/ceph_json.h"

#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <map>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <fmt/format.h>

using namespace std::chrono_literals;

class AsyncDirops : public ::testing::Test {
protected:
  // The client that uses async dirops, another one to see what it sees, and one
  // that is only there to control the MDS.
  struct ceph_mount_info *a = nullptr;
  struct ceph_mount_info *b = nullptr;
  struct ceph_mount_info *c = nullptr;
  std::string dir;
  std::set<std::string> mds_config;  // what we have changed
  bool replies_held = false;
  std::string probe_dir;  // where c finds out what the MDS does
  std::future<int> probe;  // see hold_replies()

  using options_t = std::map<std::string, std::string>;

  static struct ceph_mount_info *new_mount(const options_t& options,
                                           const std::string& root = "/")
  {
    struct ceph_mount_info *cmount = nullptr;
    EXPECT_EQ(0, ceph_create(&cmount, nullptr));
    EXPECT_EQ(0, ceph_conf_read_file(cmount, nullptr));
    EXPECT_EQ(0, ceph_conf_parse_env(cmount, nullptr));
    // not everybody runs this as root
    EXPECT_EQ(0, ceph_conf_set(cmount, "client_permissions", "false"));
    // for delay_messages()
    EXPECT_EQ(0, ceph_conf_set(cmount, "ms_inject_delay_type", "mds"));
    EXPECT_EQ(0, ceph_conf_set(cmount, "ms_inject_delay_max", "5"));
    for (const auto& [name, value] : options) {
      EXPECT_EQ(0, ceph_conf_set(cmount, name.c_str(), value.c_str()));
    }
    EXPECT_EQ(0, ceph_mount(cmount, root.c_str()));
    return cmount;
  }

  void remount_a(options_t options = {})
  {
    ceph_shutdown(a);
    options.emplace("client_async_dirops", "true");
    a = new_mount(options);
  }

  // With several active MDSs, a client can start with any of them. This gets b
  // a session with the one that has the directories. It couldn't open one
  // later, while hold_replies() keeps that MDS from journaling.
  void open_session_b()
  {
    EXPECT_EQ(0, ceph_setxattr(b, probe_dir.c_str(), "user.b", "x", 1, 0));
  }

  // Nobody gets Fx on a directory while another client has a cap on it, so b
  // has to let go of it before a can go async again.
  void remount_b()
  {
    ceph_shutdown(b);
    b = new_mount({{"client_async_dirops", "false"}});
    open_session_b();
  }

  void SetUp() override
  {
    a = new_mount({{"client_async_dirops", "true"}});
    b = new_mount({{"client_async_dirops", "false"}});
    c = new_mount({{"client_async_dirops", "false"}});
    auto *info = ::testing::UnitTest::GetInstance()->current_test_info();
    dir = fmt::format("/{}.{}.{}", info->test_suite_name(), info->name(), getpid());
    ASSERT_EQ(0, ceph_mkdir(a, dir.c_str(), 0777));
    probe_dir = dir + ".probe";
    ASSERT_EQ(0, ceph_mkdir(c, probe_dir.c_str(), 0777));
    open_session_b();
  }

  void TearDown() override
  {
    hold_replies(false);
    while (!mds_config.empty()) {
      mds_config_unset(*mds_config.begin());
    }
    delay_messages(a, false);
    delay_messages(b, false);
    ceph_shutdown(a);
    remove_all(dir);
    if (probe.valid()) {
      EXPECT_EQ(0, probe.get());
    }
    remove_all(probe_dir);
    ceph_shutdown(b);
    ceph_shutdown(c);
  }

  void remove_all(const std::string& path)
  {
    for (const auto& name : list(b, path)) {
      auto p = path + "/" + name;
      if (ceph_unlink(b, p.c_str()) < 0) {
        remove_all(p);
      }
    }
    EXPECT_EQ(0, ceph_rmdir(b, path.c_str()));
  }

  std::string path(std::string_view name) const
  {
    return fmt::format("{}/{}", dir, name);
  }

  static std::set<std::string> list(struct ceph_mount_info *cmount,
                                    const std::string& path)
  {
    std::set<std::string> names;
    struct ceph_dir_result *dirp;
    EXPECT_EQ(0, ceph_opendir(cmount, path.c_str(), &dirp));
    while (struct dirent *de = ceph_readdir(cmount, dirp)) {
      std::string name = de->d_name;
      if (name != "." && name != "..") {
        names.insert(name);
      }
    }
    EXPECT_EQ(0, ceph_closedir(cmount, dirp));
    return names;
  }

  int mds_command(const std::string& cmd, std::string *out = nullptr,
                  const char *rank = "0")
  {
    const char *cmdv[] = {cmd.c_str()};
    char *outb = nullptr, *outs = nullptr;
    size_t outb_len = 0, outs_len = 0;
    int r = ceph_mds_command(c, rank, cmdv, 1, nullptr, 0,
                             &outb, &outb_len, &outs, &outs_len);
    if (out) {
      out->assign(outb ? outb : "", outb_len);
    }
    ceph_buffer_free(outb);
    ceph_buffer_free(outs);
    return r;
  }

  void mds_config_set(const std::string& name, std::string_view value)
  {
    mds_config.insert(name);
    ASSERT_EQ(0, mds_command(fmt::format(
      R"({{"prefix": "config set", "var": "{}", "val": ["{}"]}})",
      name, value)));
  }

  void mds_config_unset(std::string name)
  {
    mds_config.erase(name);
    EXPECT_EQ(0, mds_command(fmt::format(
      R"({{"prefix": "config unset", "var": "{}"}})", name)));
  }

  // While the replies are held the MDS handles requests, but the clients don't
  // get an answer, as the journal doesn't make progress.
  void hold_replies(bool hold)
  {
    if (hold == replies_held) {
      return;
    }
    if (hold) {
      mds_config_set("mds_early_reply", "false");
      mds_config_set("mds_log_pause", "true");
      // The MDS says that this is done a bit before it really is. So send
      // requests that don't matter until one of them gets no answer.
      while (true) {
        probe = std::async(std::launch::async, [this] {
          return ceph_setxattr(c, probe_dir.c_str(), "user.probe", "x", 1, 0);
        });
        if (probe.wait_for(200ms) != std::future_status::ready) {
          break;
        }
        ASSERT_EQ(0, probe.get());
      }
    } else {
      mds_config_unset("mds_early_reply");
      mds_config_unset("mds_log_pause");
      EXPECT_EQ(0, probe.get());
    }
    replies_held = hold;
  }

  // Let the MDS refuse to create files, except in an empty directory. This also
  // takes a moment.
  void refuse_creates(bool refuse)
  {
    if (refuse) {
      create(c, probe_dir + "/f");
      mds_config_set("mds_dir_max_entries", "1");
    } else {
      mds_config_unset("mds_dir_max_entries");
    }
    const auto p = probe_dir + "/new";
    for (bool refused = !refuse; refused != refuse;) {
      int r = create(c, p);
      refused = r == -ENOSPC;
      if (!refused) {
        ASSERT_EQ(0, r);
        ASSERT_EQ(0, ceph_unlink(c, p.c_str()));
      }
    }
  }

  // Errors don't need the journal, so this is for them. Every message from the
  // MDS gets to this client up to 5 s late. They stay in order, so the last one
  // of many takes almost that long.
  static void delay_messages(struct ceph_mount_info *cmount, bool delay)
  {
    EXPECT_EQ(0, ceph_conf_set(cmount, "ms_inject_delay_probability",
                               delay ? "1" : "0"));
  }

  // The other direction, for what a sends to the MDS. That works only for a
  // connection that was made after this call.
  void remount_a_for_delay_requests(options_t options = {})
  {
    mds_config_set("ms_inject_delay_type", "client");
    mds_config_set("ms_inject_delay_max", "5");
    remount_a(options);
  }

  void delay_requests(bool delay)
  {
    if (delay) {
      mds_config_set("ms_inject_delay_probability", "1");
    } else {
      mds_config_unset("ms_inject_delay_probability");
    }
  }

  // With the dmclock scheduler, requests wait in a queue, and all else that a
  // client sends may overtake them. After this the MDS takes two creates or
  // unlinks per second from the clients that have mounted "/". There is another
  // queue for each other root, and those are fast.
  void slow_down_requests()
  {
    mds_config_set("mds_dmclock_enable", "true");
    for (int i = 0; i < 100; i++) {
      std::string out;
      ASSERT_EQ(0, mds_command(
        R"({"prefix": "qos set", "path": "/", "reservation": 6, "weight": 6, "limit": 6})",
        &out));
      JSONParser jp;
      ASSERT_TRUE(jp.parse(out.c_str(), out.size())) << out;
      bool done = false;
      JSONDecoder::decode_json("return_code", done, &jp);
      if (done) {
        return;
      }
      std::this_thread::sleep_for(100ms);  // not enabled yet
    }
    FAIL() << "can't set the limit";
  }

  int quiesce_db(std::string_view args)
  {
    return mds_command(fmt::format(
      R"({{"prefix": "quiesce db", "set_id": "{}", "await": true, {}}})",
      dir.substr(1), args));
  }

  int quiesce(double timeout)
  {
    return quiesce_db(fmt::format(
      R"("roots": ["{}"], "timeout": {:.1f}, "expiration": 60.0)",
      dir, timeout));
  }

  int release_quiesce()
  {
    return quiesce_db(R"("release": true)");
  }

  int evict(struct ceph_mount_info *cmount)
  {
    return mds_command(fmt::format(
      R"({{"prefix": "client evict", "filters": ["id={}"]}})",
      ceph_get_instance_id(cmount)));
  }

  // What the MDS believes that a client has. Both are empty without a cap.
  struct cap_t {
    std::string pending, issued;
  };
  cap_t cap_on_mds(struct ceph_mount_info *cmount, uint64_t ino)
  {
    std::string out;
    EXPECT_EQ(0, mds_command(fmt::format(
      R"({{"prefix": "dump inode", "number": {}}})", ino), &out));
    JSONParser jp;
    EXPECT_TRUE(jp.parse(out.c_str(), out.size()));
    auto *caps = jp.find_obj("client_caps");
    EXPECT_TRUE(caps) << out;
    if (caps) {
      for (auto it = caps->find_first(); !it.end(); ++it) {
        uint64_t id = 0;
        JSONDecoder::decode_json("client_id", id, *it);
        if (id == ceph_get_instance_id(cmount)) {
          cap_t cap;
          JSONDecoder::decode_json("pending", cap.pending, *it);
          JSONDecoder::decode_json("issued", cap.issued, *it);
          return cap;
        }
      }
    }
    return {};
  }

  // Rank 0 starts again and has to replay its journal.
  void restart_mds()
  {
    ASSERT_EQ(0, mds_command(R"({"prefix": "respawn"})"));
    mds_config.clear();
    replies_held = false;
  }

  static uint64_t counter(struct ceph_mount_info *cmount,
                          const std::string& name)
  {
    char *dump = nullptr;
    int len = ceph_get_perf_counters(cmount, &dump);
    EXPECT_GT(len, 0);
    JSONParser jp;
    EXPECT_TRUE(jp.parse(dump, len));
    uint64_t val = 0;
    JSONDecoder::decode_json(name.c_str(), val, jp.find_obj("client"), true);
    free(dump);
    return val;
  }

  static int create(struct ceph_mount_info *cmount, const std::string& path,
                    int flags = O_CREAT | O_EXCL | O_WRONLY)
  {
    int fd = ceph_open(cmount, path.c_str(), flags, 0644);
    return fd < 0 ? fd : ceph_close(cmount, fd);
  }

  static std::string read_file(struct ceph_mount_info *cmount,
                               const std::string& path)
  {
    std::string data(1 << 16, 0);
    int fd = ceph_open(cmount, path.c_str(), O_RDONLY, 0);
    if (fd < 0) {
      return fmt::format("open: {}", fd);
    }
    int r = ceph_read(cmount, fd, data.data(), data.size(), 0);
    EXPECT_EQ(0, ceph_close(cmount, fd));
    if (r < 0) {
      return fmt::format("read: {}", r);
    }
    data.resize(r);
    return data;
  }

  static int create_with_data(struct ceph_mount_info *cmount,
                              const std::string& path,
                              const std::string& data)
  {
    int fd = ceph_open(cmount, path.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0644);
    if (fd < 0) {
      return fd;
    }
    int r = ceph_write(cmount, fd, data.c_str(), data.size(), 0);
    int err = ceph_close(cmount, fd);
    return r < 0 ? r : err;
  }

  static int stat_path(struct ceph_mount_info *cmount, const std::string& path,
                       struct ceph_statx *stx = nullptr)
  {
    struct ceph_statx tmp;
    return ceph_statx(cmount, path.c_str(), stx ? stx : &tmp,
                      CEPH_STATX_ALL_STATS, AT_SYMLINK_NOFOLLOW);
  }

  void create_files(std::string_view prefix, int n)
  {
    for (int i = 0; i < n; i++) {
      ASSERT_EQ(0, create(a, path(fmt::format("{}{}", prefix, i))));
    }
    ASSERT_EQ(0, ceph_sync_fs(a));
  }

  // With the first few ops the client gets what it needs to go async: the caps,
  // some inode numbers and the layout of new files.
  void warm_up()
  {
    auto p = path("warm_up");
    for (int i = 0; i < 50; i++) {
      auto creates = counter(a, "async_create");
      auto unlinks = counter(a, "async_unlink");
      ASSERT_EQ(0, create(a, p));
      ASSERT_EQ(0, ceph_unlink(a, p.c_str()));
      if (counter(a, "async_create") > creates &&
          counter(a, "async_unlink") > unlinks) {
        ASSERT_EQ(0, ceph_sync_fs(a));
        return;
      }
    }
    FAIL() << "the MDS doesn't give us Dc and Du";
  }

  // open for an async create, returns the file descriptor
  int open_new(const std::string& path, mode_t mode = 0644)
  {
    int fd = -1;
    expect_no_wait(0, [&] {
      fd = ceph_open(a, path.c_str(), O_CREAT | O_EXCL | O_RDWR, mode);
      return std::min(fd, 0);
    });
    return fd;
  }

  // f must return although nobody gets a reply
  template<typename F>
  void expect_no_wait(int expected, F&& f)
  {
    auto fut = std::async(std::launch::async, std::forward<F>(f));
    if (fut.wait_for(20s) != std::future_status::ready) {
      ADD_FAILURE() << "waits for the MDS";
      hold_replies(false);
    }
    EXPECT_EQ(expected, fut.get());
  }

  // f must not return before the MDS replies
  template<typename F>
  void expect_wait(int expected, F&& f)
  {
    ASSERT_TRUE(replies_held);
    auto fut = std::async(std::launch::async, std::forward<F>(f));
    EXPECT_EQ(std::future_status::timeout, fut.wait_for(2s));
    hold_replies(false);
    EXPECT_EQ(expected, fut.get());
  }
};

TEST_F(AsyncDirops, Unlink)
{
  create_files("f", 10);
  ASSERT_NO_FATAL_FAILURE(warm_up());
  auto before = counter(a, "async_unlink");

  hold_replies(true);
  for (int i = 0; i < 9; i++) {
    auto p = path(fmt::format("f{}", i));
    expect_no_wait(0, [&] { return ceph_unlink(a, p.c_str()); });
    // for this client it's gone, and that needs no reply either
    expect_no_wait(-ENOENT, [&] { return stat_path(a, p); });
    expect_no_wait(-ENOENT, [&] { return ceph_unlink(a, p.c_str()); });
  }
  EXPECT_EQ(before + 9, counter(a, "async_unlink"));
  EXPECT_EQ(9u, counter(a, "async_dirops"));

  // others have to wait and then see the same
  expect_wait(-ENOENT, [&] { return stat_path(b, path("f0")); });
  EXPECT_EQ(std::set<std::string>{"f9"}, list(b, dir));
  EXPECT_EQ(std::set<std::string>{"f9"}, list(a, dir));
  EXPECT_EQ(0u, counter(a, "async_dirops"));
  EXPECT_EQ(0u, counter(a, "async_dirop_err"));
}

// The client doesn't give the caps of the directory back before the MDS has
// answered.
TEST_F(AsyncDirops, KeepCaps)
{
  create_files("f", 1);
  struct ceph_statx stx;
  ASSERT_EQ(0, stat_path(a, dir, &stx));
  ASSERT_NO_FATAL_FAILURE(warm_up());

  hold_replies(true);
  expect_no_wait(0, [&] { return ceph_unlink(a, path("f0").c_str()); });
  expect_no_wait(0, [&] { return create(a, path("n0")); });
  // b wants Fs on the directory, so the MDS takes Fx, Dc and Du back
  auto fut = std::async(std::launch::async, [&] { return stat_path(b, dir); });
  EXPECT_EQ(std::future_status::timeout, fut.wait_for(2s));

  auto cap = cap_on_mds(a, stx.stx_ino);
  EXPECT_EQ(std::string::npos, cap.pending.find("Fsx")) << cap.pending;
  EXPECT_NE(std::string::npos, cap.issued.find("Fsxcr")) << cap.issued;

  hold_replies(false);
  EXPECT_EQ(0, fut.get());
}

TEST_F(AsyncDirops, UnlinkFsyncDir)
{
  create_files("f", 3);
  ASSERT_NO_FATAL_FAILURE(warm_up());
  int fd = ceph_open(a, dir.c_str(), O_RDONLY | O_DIRECTORY, 0);
  ASSERT_LE(0, fd);

  hold_replies(true);
  expect_no_wait(0, [&] { return ceph_unlink(a, path("f0").c_str()); });
  expect_wait(0, [&] { return ceph_fsync(a, fd, 0); });

  hold_replies(true);
  expect_no_wait(0, [&] { return ceph_unlink(a, path("f1").c_str()); });
  expect_wait(0, [&] { return ceph_sync_fs(a); });
  EXPECT_EQ(0u, counter(a, "async_dirops"));
  EXPECT_EQ(0, ceph_close(a, fd));
}

// The MDS can only tell if a directory is empty after it has handled the async
// ops in there. rm -r depends on that.
TEST_F(AsyncDirops, Rmdir)
{
  const auto top = dir;
  dir = path("sub");
  ASSERT_EQ(0, ceph_mkdir(a, dir.c_str(), 0777));
  create_files("f", 3);
  // This is ENOTEMPTY, but not every platform has the same number for it.
  const int not_empty = ceph_rmdir(b, dir.c_str());
  ASSERT_GT(0, not_empty);
  for (const auto *name : {"f0", "f1", "f2"}) {
    ASSERT_EQ(0, ceph_unlink(a, path(name).c_str()));
  }

  remount_b();
  ASSERT_NO_FATAL_FAILURE(warm_up());
  hold_replies(true);
  expect_no_wait(0, [&] { return create(a, path("n0")); });
  expect_wait(not_empty, [&] { return ceph_rmdir(a, dir.c_str()); });

  create_files("f", 3);
  ASSERT_NO_FATAL_FAILURE(warm_up());
  hold_replies(true);
  for (const auto *name : {"n0", "f0", "f1", "f2"}) {
    expect_no_wait(0, [&] { return ceph_unlink(a, path(name).c_str()); });
  }
  EXPECT_EQ(4u, counter(a, "async_dirops"));
  expect_wait(0, [&] { return ceph_rmdir(a, dir.c_str()); });
  EXPECT_EQ(0u, counter(a, "async_dirop_err"));

  dir = top;
  EXPECT_EQ(std::set<std::string>{}, list(b, dir));
}

// An open file whose name is gone has a link count of 0.
TEST_F(AsyncDirops, UnlinkOpenFile)
{
  create_files("f", 1);
  int fd = ceph_open(a, path("f0").c_str(), O_RDWR, 0);
  ASSERT_LE(0, fd);
  ASSERT_NO_FATAL_FAILURE(warm_up());

  hold_replies(true);
  expect_no_wait(0, [&] { return ceph_unlink(a, path("f0").c_str()); });
  EXPECT_EQ(4, ceph_write(a, fd, "data", 4, 0));
  struct ceph_statx stx;
  expect_wait(0, [&] {
    return ceph_fstatx(a, fd, &stx, CEPH_STATX_ALL_STATS, 0);
  });
  EXPECT_EQ(0u, stx.stx_nlink);
  EXPECT_EQ(4u, stx.stx_size);
  EXPECT_EQ(0, ceph_close(a, fd));
}

// Another op on the same name has to wait for the async one.
TEST_F(AsyncDirops, UnlinkSameName)
{
  create_files("f", 3);
  struct ceph_statx old_stx, stx;
  ASSERT_EQ(0, stat_path(a, path("f0"), &old_stx));
  ASSERT_NO_FATAL_FAILURE(warm_up());

  hold_replies(true);
  expect_no_wait(0, [&] { return ceph_unlink(a, path("f0").c_str()); });
  expect_wait(0, [&] { return ceph_mkdir(a, path("f0").c_str(), 0755); });
  ASSERT_EQ(0, stat_path(b, path("f0"), &stx));
  EXPECT_TRUE(S_ISDIR(stx.stx_mode));
  EXPECT_NE(old_stx.stx_ino, stx.stx_ino);
}

// Only the primary link can go async.
TEST_F(AsyncDirops, UnlinkHardLink)
{
  create_files("f", 1);
  ASSERT_EQ(0, ceph_link(a, path("f0").c_str(), path("l0").c_str()));
  ASSERT_NO_FATAL_FAILURE(warm_up());

  auto before = counter(a, "async_unlink");
  EXPECT_EQ(0, ceph_unlink(a, path("l0").c_str()));
  EXPECT_EQ(before, counter(a, "async_unlink"));

  struct ceph_statx stx;
  EXPECT_EQ(0, stat_path(a, path("f0"), &stx));
  EXPECT_EQ(1u, stx.stx_nlink);
}

TEST_F(AsyncDirops, Limit)
{
  create_files("f", 4);
  ASSERT_NO_FATAL_FAILURE(warm_up());
  ASSERT_EQ(0, ceph_conf_set(a, "client_async_dirops_max", "2"));

  hold_replies(true);
  expect_no_wait(0, [&] { return ceph_unlink(a, path("f0").c_str()); });
  expect_no_wait(0, [&] { return create(a, path("n0")); });
  expect_wait(0, [&] { return ceph_unlink(a, path("f2").c_str()); });
  EXPECT_EQ(1u, counter(a, "async_dirop_limit"));

  hold_replies(true);
  expect_no_wait(0, [&] { return ceph_unlink(a, path("f1").c_str()); });
  expect_no_wait(0, [&] { return create(a, path("n1")); });
  expect_wait(0, [&] { return create(a, path("n2")); });
  EXPECT_EQ(2u, counter(a, "async_dirop_limit"));
}

// The time that a user sets on a directory must survive the async ops that
// came before, even though the MDS gets to them later.
TEST_F(AsyncDirops, UnlinkThenUtimes)
{
  create_files("f", 1);
  ASSERT_NO_FATAL_FAILURE(warm_up());

  hold_replies(true);
  expect_no_wait(0, [&] { return ceph_unlink(a, path("f0").c_str()); });
  struct timeval times[2] = {{1000000000, 0}, {1000000000, 0}};
  expect_wait(0, [&] { return ceph_utimes(a, dir.c_str(), times); });
  EXPECT_EQ(0, ceph_sync_fs(a));

  struct ceph_statx stx;
  ASSERT_EQ(0, stat_path(b, dir, &stx));
  EXPECT_EQ(1000000000, stx.stx_mtime.tv_sec);
}

// The older of two ops can be the last one that gets a reply.
TEST_F(AsyncDirops, UnlinkFsyncDirOutOfOrder)
{
  create_files("f", 2);
  int fd = ceph_open(a, dir.c_str(), O_RDONLY | O_DIRECTORY, 0);
  ASSERT_LE(0, fd);

  // The MDS wants a cap back from b before it can unlink f0. With this link b
  // gets that cap, but none on the directory.
  auto link = dir + ".link";
  ASSERT_EQ(0, ceph_link(a, path("f0").c_str(), link.c_str()));
  ASSERT_NO_FATAL_FAILURE(warm_up());
  ASSERT_EQ(0, stat_path(a, path("f0")));
  ASSERT_EQ(0, stat_path(b, link));

  auto before = counter(a, "async_unlink");
  delay_messages(b, true);
  ASSERT_EQ(0, ceph_unlink(a, path("f0").c_str()));
  ASSERT_EQ(0, ceph_unlink(a, path("f1").c_str()));
  EXPECT_EQ(before + 2, counter(a, "async_unlink"));
  EXPECT_EQ(0, ceph_fsync(a, fd, 0));
  EXPECT_EQ(0u, counter(a, "async_dirops"));
  delay_messages(b, false);
  EXPECT_EQ(0, ceph_unlink(b, link.c_str()));
  EXPECT_EQ(0, ceph_close(a, fd));
}

TEST_F(AsyncDirops, Create)
{
  ASSERT_NO_FATAL_FAILURE(warm_up());
  auto before = counter(a, "async_create");

  hold_replies(true);
  std::map<std::string, struct ceph_statx> files;
  for (int i = 0; i < 10; i++) {
    auto name = fmt::format("f{}", i);
    int fd = open_new(path(name), 0640);
    char buf[10] = {};
    int len = name.size();
    expect_no_wait(len, [&] {
      return ceph_write(a, fd, name.c_str(), len, 0);
    });
    expect_no_wait(len, [&] { return ceph_read(a, fd, buf, sizeof(buf), 0); });
    EXPECT_EQ(name, buf);
    expect_no_wait(0, [&] { return ceph_close(a, fd); });
    expect_no_wait(0, [&] { return stat_path(a, path(name), &files[name]); });
    expect_no_wait(-EEXIST, [&] { return create(a, path(name)); });
  }
  EXPECT_EQ(before + 10, counter(a, "async_create"));
  EXPECT_EQ(10u, counter(a, "async_dirops"));

  // others have to wait and then see the same
  expect_wait(0, [&] { return stat_path(b, path("f0")); });
  std::set<std::string> names;
  for (const auto& [name, mine] : files) {
    struct ceph_statx stx;
    ASSERT_EQ(0, stat_path(b, path(name), &stx));
    EXPECT_EQ(mine.stx_ino, stx.stx_ino);
    EXPECT_EQ(S_IFREG | 0640u, stx.stx_mode);
    EXPECT_EQ(mine.stx_mode, stx.stx_mode);
    EXPECT_EQ(mine.stx_uid, stx.stx_uid);
    EXPECT_EQ(mine.stx_gid, stx.stx_gid);
    EXPECT_EQ(1u, stx.stx_nlink);
    EXPECT_EQ(mine.stx_nlink, stx.stx_nlink);
    EXPECT_EQ(name.size(), stx.stx_size);
    EXPECT_EQ(mine.stx_btime.tv_sec, stx.stx_btime.tv_sec);
    EXPECT_EQ(mine.stx_btime.tv_nsec, stx.stx_btime.tv_nsec);
    EXPECT_EQ(mine.stx_mtime.tv_sec, stx.stx_mtime.tv_sec);
    EXPECT_EQ(mine.stx_mtime.tv_nsec, stx.stx_mtime.tv_nsec);
    EXPECT_EQ(name, read_file(b, path(name)));
    names.insert(name);
  }
  EXPECT_EQ(names, list(b, dir));
  EXPECT_EQ(names, list(a, dir));
  EXPECT_EQ(0u, counter(a, "async_dirops"));
  EXPECT_EQ(0u, counter(a, "async_dirop_err"));
}

// A listing by the same client must have the new file too.
TEST_F(AsyncDirops, CreateThenList)
{
  create_files("f", 2);
  ASSERT_NO_FATAL_FAILURE(warm_up());
  // now it's all in the cache
  EXPECT_EQ((std::set<std::string>{"f0", "f1"}), list(a, dir));
  ASSERT_NO_FATAL_FAILURE(warm_up());

  hold_replies(true);
  expect_no_wait(0, [&] { return create(a, path("new")); });
  std::set<std::string> names;
  expect_wait(0, [&] { names = list(a, dir); return 0; });
  EXPECT_EQ((std::set<std::string>{"f0", "f1", "new"}), names);
}

TEST_F(AsyncDirops, CreateFsync)
{
  ASSERT_NO_FATAL_FAILURE(warm_up());
  int dirfd = ceph_open(a, dir.c_str(), O_RDONLY | O_DIRECTORY, 0);
  ASSERT_LE(0, dirfd);

  const std::function<int(int)> syncs[] = {
    [&](int fd) { return ceph_fsync(a, fd, 0); },
    [&](int fd) { return ceph_fsync(a, fd, 1); },
    [&](int fd) { return ceph_fsync(a, dirfd, 0); },
    [&](int fd) { return ceph_sync_fs(a); },
  };
  int i = 0;
  for (const auto& sync : syncs) {
    SCOPED_TRACE(i);
    hold_replies(true);
    int fd = open_new(path(fmt::format("f{}", i++)));
    EXPECT_EQ(4, ceph_write(a, fd, "data", 4, 0));
    EXPECT_EQ(1u, counter(a, "async_dirops"));
    expect_wait(0, [&] { return sync(fd); });
    EXPECT_EQ(0u, counter(a, "async_dirops"));
    EXPECT_EQ(0, ceph_close(a, fd));
  }
  EXPECT_EQ(0, ceph_close(a, dirfd));
}

// Until the MDS has answered, there is only room for one stripe unit.
TEST_F(AsyncDirops, CreateLargeWrite)
{
  ASSERT_NO_FATAL_FAILURE(warm_up());
  std::string data(6 << 20, 'x');

  hold_replies(true);
  int fd = open_new(path("f0"));
  expect_no_wait(4 << 20, [&] {
    return ceph_write(a, fd, data.data(), 4 << 20, 0);
  });
  expect_wait(data.size(), [&] {
    return ceph_write(a, fd, data.data(), data.size(), 0);
  });
  EXPECT_EQ(0, ceph_close(a, fd));

  struct ceph_statx stx;
  ASSERT_EQ(0, stat_path(b, path("f0"), &stx));
  EXPECT_EQ(data.size(), stx.stx_size);
}

// The client has the caps to change these on its own.
TEST_F(AsyncDirops, CreateThenSetattr)
{
  remount_a({{"client_caps_release_delay", "1"}});
  EXPECT_TRUE(list(a, dir).empty());
  ASSERT_NO_FATAL_FAILURE(warm_up());

  hold_replies(true);
  int fd = open_new(path("f0"));
  expect_no_wait(0, [&] { return ceph_fchmod(a, fd, 0751); });
  struct timeval times[2] = {{1000000000, 0}, {1000000001, 0}};
  expect_no_wait(0, [&] { return ceph_futimes(a, fd, times); });
  EXPECT_EQ(0, ceph_close(a, fd));
  // Normally it would send the changes to the MDS now. But that may not have
  // the file yet, so the client has to do it later.
  std::this_thread::sleep_for(3s);
  EXPECT_EQ(1u, counter(a, "async_dirops"));
  expect_wait(0, [&] { return stat_path(b, path("f0")); });

  for (auto *cmount : {a, b}) {
    struct ceph_statx stx;
    ASSERT_EQ(0, stat_path(cmount, path("f0"), &stx));
    EXPECT_EQ(S_IFREG | 0751u, stx.stx_mode);
    EXPECT_EQ(1000000000, stx.stx_atime.tv_sec);
    EXPECT_EQ(1000000001, stx.stx_mtime.tv_sec);
  }
}

TEST_F(AsyncDirops, CreateSetgid)
{
  ASSERT_EQ(0, ceph_chown(b, dir.c_str(), -1, 12345));
  ASSERT_EQ(0, ceph_chmod(b, dir.c_str(), 02777));
  remount_b();
  ASSERT_NO_FATAL_FAILURE(warm_up());

  hold_replies(true);
  expect_no_wait(0, [&] { return create(a, path("f0")); });
  EXPECT_EQ(1u, counter(a, "async_dirops"));
  struct ceph_statx mine, stx;
  expect_no_wait(0, [&] { return stat_path(a, path("f0"), &mine); });
  expect_wait(0, [&] { return stat_path(b, path("f0"), &stx); });
  EXPECT_EQ(12345u, mine.stx_gid);
  EXPECT_EQ(12345u, stx.stx_gid);
  EXPECT_EQ(mine.stx_mode, stx.stx_mode);
}

TEST_F(AsyncDirops, CreateLayout)
{
  ASSERT_NO_FATAL_FAILURE(warm_up());

  // Somebody changes the layout after we have learned the old one.
  const std::string su = "1048576";
  ASSERT_EQ(0, ceph_setxattr(b, dir.c_str(), "ceph.dir.layout.stripe_unit",
                             su.c_str(), su.size(), 0));
  remount_b();

  // The client gets Dc back with a file that has a layout of its own. That says
  // nothing about the next file, so it must not believe that the old one is
  // still right.
  auto before = counter(a, "async_create");
  auto unknown = counter(a, "async_create_no_layout");
  for (int i = 0; i < 10; i++) {
    int fd = ceph_open_layout(a, path(fmt::format("g{}", i)).c_str(),
                              O_CREAT | O_EXCL | O_WRONLY, 0644, 1 << 16, 1,
                              1 << 22, nullptr);
    ASSERT_LE(0, fd);
    EXPECT_EQ(1 << 16, ceph_get_file_stripe_unit(a, fd));
    EXPECT_EQ(0, ceph_close(a, fd));
  }
  EXPECT_EQ(before, counter(a, "async_create"));
  int fd = ceph_open(a, path("h0").c_str(), O_CREAT | O_EXCL | O_WRONLY, 0644);
  ASSERT_LE(0, fd);
  EXPECT_EQ(1 << 20, ceph_get_file_stripe_unit(a, fd));
  EXPECT_EQ(0, ceph_close(a, fd));
  EXPECT_EQ(before, counter(a, "async_create"));
  EXPECT_LT(unknown, counter(a, "async_create_no_layout"));

  ASSERT_NO_FATAL_FAILURE(warm_up());
  hold_replies(true);
  fd = open_new(path("f0"));
  EXPECT_EQ(1u, counter(a, "async_dirops"));
  EXPECT_EQ(1 << 20, ceph_get_file_stripe_unit(a, fd));
  hold_replies(false);
  EXPECT_EQ(0, ceph_fsync(a, fd, 0));
  EXPECT_EQ(1 << 20, ceph_get_file_stripe_unit(a, fd));
  EXPECT_EQ(0, ceph_close(a, fd));
  fd = ceph_open(b, path("f0").c_str(), O_RDONLY, 0);
  ASSERT_LE(0, fd);
  EXPECT_EQ(1 << 20, ceph_get_file_stripe_unit(b, fd));
  EXPECT_EQ(0, ceph_close(b, fd));
  remount_b();

  // We don't know if the MDS likes this one, so ask. And the next file must get
  // the layout of the directory again.
  ASSERT_NO_FATAL_FAILURE(warm_up());
  before = counter(a, "async_create");
  fd = ceph_open_layout(a, path("f1").c_str(), O_CREAT | O_EXCL | O_WRONLY,
                        0644, 1 << 16, 1, 1 << 22, nullptr);
  ASSERT_LE(0, fd);
  EXPECT_EQ(before, counter(a, "async_create"));
  EXPECT_EQ(1 << 16, ceph_get_file_stripe_unit(a, fd));
  EXPECT_EQ(0, ceph_close(a, fd));
  fd = ceph_open(a, path("f2").c_str(), O_CREAT | O_EXCL | O_WRONLY, 0644);
  ASSERT_LE(0, fd);
  EXPECT_EQ(1 << 20, ceph_get_file_stripe_unit(a, fd));
  EXPECT_EQ(0, ceph_close(a, fd));
}

// What names the new file has to wait until the MDS has answered.
TEST_F(AsyncDirops, CreateSameName)
{
  ASSERT_NO_FATAL_FAILURE(warm_up());
  struct ceph_statx old_stx, stx;

  hold_replies(true);
  expect_no_wait(0, [&] { return create(a, path("f0")); });
  ASSERT_EQ(0, stat_path(a, path("f0"), &old_stx));
  expect_wait(0, [&] { return ceph_unlink(a, path("f0").c_str()); });
  EXPECT_EQ(-ENOENT, stat_path(b, path("f0")));

  remount_b();
  ASSERT_NO_FATAL_FAILURE(warm_up());
  hold_replies(true);
  expect_no_wait(0, [&] { return create(a, path("f0")); });
  ASSERT_EQ(0, stat_path(a, path("f0"), &stx));
  EXPECT_NE(old_stx.stx_ino, stx.stx_ino);
  old_stx = stx;
  expect_wait(0, [&] {
    return ceph_rename(a, path("f0").c_str(), path("f1").c_str());
  });
  EXPECT_EQ(-ENOENT, stat_path(b, path("f0")));
  ASSERT_EQ(0, stat_path(b, path("f1"), &stx));
  EXPECT_EQ(old_stx.stx_ino, stx.stx_ino);

  remount_b();
  ASSERT_NO_FATAL_FAILURE(warm_up());
  hold_replies(true);
  expect_no_wait(0, [&] { return create(a, path("f2")); });
  expect_wait(0, [&] {
    return ceph_link(a, path("f2").c_str(), path("f3").c_str());
  });
  for (auto *cmount : {a, b}) {
    ASSERT_EQ(0, stat_path(cmount, path("f3"), &stx));
    EXPECT_EQ(2u, stx.stx_nlink);
  }
}

TEST_F(AsyncDirops, Mask)
{
  create_files("f", 2);
  ASSERT_NO_FATAL_FAILURE(warm_up());

  ASSERT_EQ(0, ceph_conf_set(a, "client_async_dirop_mask", "1"));
  hold_replies(true);
  expect_no_wait(0, [&] { return ceph_unlink(a, path("f0").c_str()); });
  expect_wait(0, [&] { return create(a, path("n0")); });

  ASSERT_EQ(0, ceph_conf_set(a, "client_async_dirop_mask", "2"));
  hold_replies(true);
  expect_no_wait(0, [&] { return create(a, path("n1")); });
  expect_wait(0, [&] { return ceph_unlink(a, path("f1").c_str()); });
}

// More files than there are inode numbers, and none at all.
TEST_F(AsyncDirops, CreateNoInode)
{
  remount_a({{"client_async_dirops_max", "100000"}});
  ASSERT_NO_FATAL_FAILURE(warm_up());
  auto before = counter(a, "async_create");
  hold_replies(true);
  std::atomic<int> created = 0;
  expect_wait(0, [&] {
    while (counter(a, "async_create_no_ino") == 0) {
      if (int r = create(a, path(fmt::format("f{}", created++))); r < 0) {
        return r;
      }
    }
    return 0;
  });
  EXPECT_LT(before + 100, counter(a, "async_create"));
  EXPECT_EQ(created, std::ssize(list(b, dir)));

  mds_config_set("mds_client_prealloc_inos", "0");
  remount_a();
  remount_b();
  for (int i = 0; i < 20; i++) {
    ASSERT_EQ(0, create(a, path(fmt::format("g{}", i))));
  }
  EXPECT_EQ(0u, counter(a, "async_create"));
  EXPECT_LT(0u, counter(a, "async_create_no_ino"));
}

// The MDS issues the caps of the new file with the trace of the reply. If there
// is none, the client has to ask again.
TEST_F(AsyncDirops, Traceless)
{
  create_files("f", 5);
  ASSERT_NO_FATAL_FAILURE(warm_up());

  int dirfd = ceph_open(a, dir.c_str(), O_RDONLY | O_DIRECTORY, 0);
  ASSERT_LE(0, dirfd);

  mds_config_set("mds_inject_traceless_reply_probability", "1");
  auto before = counter(a, "async_create");
  int fds[5];
  for (int i = 0; i < 5; i++) {
    auto name = fmt::format("n{}", i);
    fds[i] = ceph_open(a, path(name).c_str(), O_CREAT | O_EXCL | O_WRONLY,
                       0644);
    ASSERT_LE(0, fds[i]);
    EXPECT_EQ(2, ceph_write(a, fds[i], name.c_str(), name.size(), 0));
    EXPECT_EQ(0, ceph_unlink(a, path(fmt::format("f{}", i)).c_str()));
  }
  EXPECT_LT(before, counter(a, "async_create"));
  EXPECT_EQ(0, ceph_fsync(a, dirfd, 0));
  EXPECT_EQ(0, ceph_close(a, dirfd));
  EXPECT_EQ(0u, counter(a, "async_dirops"));
  EXPECT_EQ(0u, counter(a, "async_dirop_err"));
  mds_config_unset("mds_inject_traceless_reply_probability");

  // The data is still in the cache of a, only the MDS can get it out of there.
  for (int i = 0; i < 5; i++) {
    auto name = fmt::format("n{}", i);
    EXPECT_EQ(name, read_file(b, path(name)));
    EXPECT_EQ(0, ceph_close(a, fds[i]));
  }
  for (auto *cmount : {b, a}) {
    EXPECT_EQ((std::set<std::string>{"n0", "n1", "n2", "n3", "n4"}),
              list(cmount, dir));
  }
}

// The MDS refuses to create a file that a program is using already.
TEST_F(AsyncDirops, CreateFails)
{
  create_files("f", 20);
  ASSERT_NO_FATAL_FAILURE(warm_up());
  int dirfd = ceph_open(a, dir.c_str(), O_RDONLY | O_DIRECTORY, 0);
  ASSERT_LE(0, dirfd);
  refuse_creates(true);

  delay_messages(a, true);
  for (int i = 0; i < 15; i++) {
    ASSERT_EQ(0, ceph_unlink(a, path(fmt::format("f{}", i)).c_str()));
  }
  auto p = path("lost");
  int fd = ceph_open(a, p.c_str(), O_CREAT | O_RDWR, 0644);
  ASSERT_LE(0, fd);
  EXPECT_EQ(4, ceph_write(a, fd, "data", 4, 0));
  EXPECT_EQ(0, stat_path(a, p));
  // This one has to wait and finds out.
  std::string data(6 << 20, 'x');
  EXPECT_EQ(-EIO, ceph_write(a, fd, data.data(), data.size(), 0));
  delay_messages(a, false);
  EXPECT_EQ(1u, counter(a, "async_dirop_err"));

  // The first fsync tells why, and it doesn't get better after that.
  EXPECT_EQ(-ENOSPC, ceph_fsync(a, fd, 0));
  EXPECT_EQ(-EIO, ceph_fsync(a, fd, 0));
  EXPECT_EQ(-EIO, ceph_write(a, fd, "data", 4, 0));
  char buf[4];
  EXPECT_EQ(-EIO, ceph_read(a, fd, buf, sizeof(buf), 0));
  EXPECT_EQ(-ENOENT, stat_path(a, p));
  EXPECT_EQ(-ENOENT, stat_path(b, p));
  EXPECT_EQ(list(b, dir), list(a, dir));
  EXPECT_EQ(-ENOSPC, ceph_fsync(a, dirfd, 0));
  EXPECT_EQ(0, ceph_fsync(a, dirfd, 0));
  EXPECT_EQ(-ENOSPC, ceph_sync_fs(a));
  EXPECT_EQ(0, ceph_sync_fs(a));
  EXPECT_EQ(0, ceph_close(a, dirfd));
  EXPECT_EQ(0, ceph_close(a, fd));

  // and once more, while nobody has the directory open
  remount_b();
  refuse_creates(false);
  ASSERT_NO_FATAL_FAILURE(warm_up());
  refuse_creates(true);
  fd = ceph_open(a, p.c_str(), O_CREAT | O_RDWR, 0644);
  ASSERT_LE(0, fd);
  EXPECT_EQ(-ENOSPC, ceph_sync_fs(a));
  EXPECT_EQ(2u, counter(a, "async_dirop_err"));
  EXPECT_EQ(-ENOSPC, ceph_close(a, fd));
  dirfd = ceph_open(a, dir.c_str(), O_RDONLY | O_DIRECTORY, 0);
  ASSERT_LE(0, dirfd);
  EXPECT_EQ(-ENOSPC, ceph_fsync(a, dirfd, 0));
  EXPECT_EQ(0, ceph_fsync(a, dirfd, 0));
  EXPECT_EQ(0, ceph_close(a, dirfd));

  // The name is still good.
  refuse_creates(false);
  EXPECT_EQ(0, create_with_data(a, p, "data"));
  EXPECT_EQ("data", read_file(b, p));
}

// The MDS throws the client out while there are ops without a reply.
TEST_F(AsyncDirops, Evict)
{
  remount_a_for_delay_requests();
  create_files("f", 20);
  ASSERT_NO_FATAL_FAILURE(warm_up());
  int dirfd = ceph_open(a, dir.c_str(), O_RDONLY | O_DIRECTORY, 0);
  ASSERT_LE(0, dirfd);

  delay_requests(true);
  for (int i = 0; i < 15; i++) {
    ASSERT_EQ(0, ceph_unlink(a, path(fmt::format("f{}", i)).c_str()));
  }
  int fd = ceph_open(a, path("new").c_str(), O_CREAT | O_RDWR, 0644);
  ASSERT_LE(0, fd);
  EXPECT_EQ(4, ceph_write(a, fd, "data", 4, 0));
  ASSERT_EQ(0, evict(a));

  expect_no_wait(-EBLOCKLISTED, [&] { return ceph_fsync(a, dirfd, 0); });
  EXPECT_GT(0, ceph_fsync(a, fd, 0));
  EXPECT_GT(0, ceph_write(a, fd, "data", 4, 0));
  EXPECT_EQ(0u, counter(a, "async_dirops"));
  EXPECT_LT(0u, counter(a, "async_dirop_err"));
  ceph_close(a, fd);
  ceph_close(a, dirfd);
  expect_no_wait(0, [&] { return ceph_unmount(a); });
}

// The same, but the client may come back with a new session.
TEST_F(AsyncDirops, EvictReconnect)
{
  remount_a_for_delay_requests({{"client_reconnect_stale", "true"}});
  mds_config_set("mds_session_blocklist_on_evict", "false");
  create_files("f", 20);
  ASSERT_NO_FATAL_FAILURE(warm_up());

  delay_requests(true);
  for (int i = 0; i < 15; i++) {
    ASSERT_EQ(0, ceph_unlink(a, path(fmt::format("f{}", i)).c_str()));
  }
  int fd = ceph_open(a, path("lost").c_str(), O_CREAT | O_RDWR, 0644);
  ASSERT_LE(0, fd);
  ASSERT_EQ(0, evict(a));
  delay_requests(false);
  expect_no_wait(-EIO, [&] { return ceph_fsync(a, fd, 0); });
  EXPECT_EQ(-EIO, ceph_write(a, fd, "data", 4, 0));
  EXPECT_EQ(0u, counter(a, "async_dirops"));
  EXPECT_LT(0u, counter(a, "async_dirop_err"));
  ceph_close(a, fd);

  // Whatever has become of these ops, both must see the same.
  EXPECT_EQ(-EIO, ceph_sync_fs(a));
  EXPECT_EQ(list(b, dir), list(a, dir));
  EXPECT_EQ(0, create_with_data(a, path("new"), "data"));
  EXPECT_EQ("data", read_file(b, path("new")));
  remount_b();
  ASSERT_NO_FATAL_FAILURE(warm_up());
}

// Every op must take effect, and only once.
class AsyncDiropsFailover : public AsyncDirops {
protected:
  // Call the first function before the ops and the second one halfway.
  void test_failover(std::function<void()> before,
                     std::function<void()> halfway = [] {})
  {
    create_files("f", 20);
    // Now the client knows all names. If not, it would look up every new one.
    EXPECT_EQ(20u, list(a, dir).size());
    ASSERT_NO_FATAL_FAILURE(warm_up());
    // so that the new MDS has to load the directory
    ASSERT_EQ(0, mds_command(R"({"prefix": "flush journal"})"));

    before();
    int fd = open_new(path("open"));
    EXPECT_EQ(4, ceph_write(a, fd, "some", 4, 0));
    std::set<std::string> names = {"open"};
    std::map<std::string, uint64_t> inos;
    for (int i = 0; i < 20; i++) {
      if (i == 10) {
        halfway();
      }
      auto name = fmt::format("n{}", i);
      EXPECT_EQ(0, create_with_data(a, path(name), name));
      EXPECT_EQ(0, ceph_unlink(a, path(fmt::format("f{}", i)).c_str()));
      struct ceph_statx stx;
      EXPECT_EQ(0, stat_path(a, path(name), &stx));
      inos[name] = stx.stx_ino;
      names.insert(name);
    }
    EXPECT_LE(20u, counter(a, "async_dirops"));
    restart_mds();

    auto fut = std::async(std::launch::async, [&] { return ceph_sync_fs(a); });
    ASSERT_EQ(std::future_status::ready, fut.wait_for(180s));
    EXPECT_EQ(0, fut.get());
    delay_messages(a, false);
    EXPECT_EQ(0u, counter(a, "async_dirops"));
    EXPECT_EQ(0u, counter(a, "async_dirop_err"));

    // the open file must still be good
    EXPECT_EQ(5, ceph_write(a, fd, " data", 5, 4));
    EXPECT_EQ(0, ceph_fsync(a, fd, 0));
    EXPECT_EQ(0, ceph_close(a, fd));
    EXPECT_EQ("some data", read_file(b, path("open")));

    EXPECT_EQ(names, list(a, dir));
    EXPECT_EQ(names, list(b, dir));
    for (const auto& [name, ino] : inos) {
      struct ceph_statx stx;
      EXPECT_EQ(0, stat_path(b, path(name), &stx));
      EXPECT_EQ(ino, stx.stx_ino);
      EXPECT_EQ(name, read_file(b, path(name)));
    }
    // and it goes on as before
    remount_b();
    ASSERT_NO_FATAL_FAILURE(warm_up());
  }
};

TEST_F(AsyncDiropsFailover, NotReceived)
{
  remount_a_for_delay_requests();
  test_failover([&] { delay_requests(true); });
}

TEST_F(AsyncDiropsFailover, NotJournaled)
{
  test_failover([&] { hold_replies(true); });
}

// The MDS has done all of it. The new one must recognize that when the client
// asks again.
TEST_F(AsyncDiropsFailover, NotAnswered)
{
  test_failover([&] { delay_messages(a, true); });
}

// Half of the ops have their first reply but are not in the journal either.
TEST_F(AsyncDiropsFailover, Unsafe)
{
  test_failover([&] {
    hold_replies(true);
    mds_config_unset("mds_early_reply");
  }, [&] {
    while (counter(a, "async_dirops") > 0) {
      std::this_thread::sleep_for(10ms);
    }
    mds_config_set("mds_early_reply", "false");
  });
}

// A snapshot has every file that was there before, with its data.
TEST_F(AsyncDirops, Snapshot)
{
  ASSERT_NO_FATAL_FAILURE(warm_up());
  for (int i = 0; i < 10; i++) {
    auto name = fmt::format("f{}", i);
    ASSERT_EQ(0, create_with_data(a, path(name), name));
  }
  int fd = ceph_open(a, path("f9").c_str(), O_WRONLY, 0);
  ASSERT_LE(0, fd);
  ASSERT_EQ(0, ceph_mksnap(b, dir.c_str(), "s", 0755, nullptr, 0));
  // Until a has heard of the snapshot, what it writes may still get into it.
  EXPECT_EQ(0, stat_path(a, path(".snap/s")));
  EXPECT_EQ(5, ceph_write(a, fd, "after", 5, 0));
  EXPECT_EQ(0, ceph_close(a, fd));
  EXPECT_EQ(0, create(a, path("late")));

  EXPECT_EQ(10u, list(b, path(".snap/s")).size());
  for (int i = 0; i < 10; i++) {
    auto name = fmt::format("f{}", i);
    EXPECT_EQ(name, read_file(b, path(".snap/s/" + name)));
  }
  EXPECT_EQ("after", read_file(b, path("f9")));
  EXPECT_EQ(0, ceph_rmsnap(b, dir.c_str(), "s"));
}

// To quiesce a directory the MDS has to wait for what is under way. After that
// nothing changes until the quiesce is released.
TEST_F(AsyncDirops, Quiesce)
{
  create_files("f", 2);
  ASSERT_NO_FATAL_FAILURE(warm_up());

  hold_replies(true);
  expect_no_wait(0, [&] { return create(a, path("n0")); });
  expect_no_wait(0, [&] { return ceph_unlink(a, path("f0").c_str()); });
  expect_wait(0, [&] { return quiesce(60); });
  EXPECT_EQ(0u, counter(a, "async_dirops"));

  auto before = counter(a, "async_create");
  auto fut = std::async(std::launch::async, [&] {
    return create(a, path("n1"));
  });
  EXPECT_EQ(std::future_status::timeout, fut.wait_for(2s));
  EXPECT_EQ(0, release_quiesce());
  EXPECT_EQ(0, fut.get());
  EXPECT_EQ(before, counter(a, "async_create"));

  EXPECT_EQ((std::set<std::string>{"f1", "n0", "n1"}), list(b, dir));
  remount_b();
  ASSERT_NO_FATAL_FAILURE(warm_up());
}

// The first unlink in a directory isn't async, it only makes the MDS prepare
// for the next ones. That must not get in the way of a quiesce which has come
// while the unlink had to wait for something else.
TEST_F(AsyncDirops, QuiesceDuringFirstUnlink)
{
  // a hard link in another directory, so that b has no cap on this one
  const auto link = dir + ".link";
  ASSERT_EQ(0, create(b, path("f0")));
  ASSERT_EQ(0, ceph_link(b, path("f0").c_str(), link.c_str()));
  remount_b();
  ASSERT_NO_FATAL_FAILURE(create_files("f1", 5));
  // no lookups later on, they would have to wait too
  ASSERT_EQ(0, stat_path(a, path("f0")));
  ASSERT_EQ(0, stat_path(b, link));

  // this locks the file until its reply comes
  hold_replies(true);
  auto unlink_link = std::async(std::launch::async, [&] {
    return ceph_unlink(b, link.c_str());
  });
  EXPECT_EQ(std::future_status::timeout, unlink_link.wait_for(1s));
  // and this has locked the directory by the time it needs the file
  auto unlink_f0 = std::async(std::launch::async, [&] {
    return ceph_unlink(a, path("f0").c_str());
  });
  EXPECT_EQ(std::future_status::timeout, unlink_f0.wait_for(1s));
  expect_wait(0, [&] { return quiesce(20); });
  EXPECT_EQ(0, release_quiesce());
  EXPECT_EQ(0, unlink_link.get());
  EXPECT_EQ(0, unlink_f0.get());
}

class AsyncDiropsQueue : public AsyncDirops {
protected:
  std::set<std::string> names;  // what has to be there in the end

  void SetUp() override
  {
    AsyncDirops::SetUp();
    ASSERT_NO_FATAL_FAILURE(create_files("old", 5));
    ASSERT_NO_FATAL_FAILURE(warm_up());
    ASSERT_NO_FATAL_FAILURE(slow_down_requests());
  }

  // The MDS sees the last of these about 5 s later.
  void fill_queue()
  {
    for (int i = 0; i < 5; i++) {
      auto name = fmt::format("new{}", i);
      expect_no_wait(0, [&] { return create(a, path(name)); });
      names.insert(name);
      expect_no_wait(0, [&] {
        return ceph_unlink(a, path(fmt::format("old{}", i)).c_str());
      });
    }
    EXPECT_LT(5u, counter(a, "async_dirops"));
  }

  void check()
  {
    EXPECT_EQ(0u, counter(a, "async_dirops"));
    EXPECT_EQ(0u, counter(a, "async_dirop_err"));
    EXPECT_EQ(0, ceph_sync_fs(a));
    EXPECT_EQ(names, list(a, dir));
    EXPECT_EQ(names, list(b, dir));
  }
};

// Another client looks at the directory. It has to see all that we have done.
TEST_F(AsyncDiropsQueue, List)
{
  ASSERT_NO_FATAL_FAILURE(fill_queue());
  auto *d = new_mount({}, dir);
  EXPECT_EQ(names, list(d, "/"));
  check();
  ceph_shutdown(d);
}

TEST_F(AsyncDiropsQueue, Quiesce)
{
  ASSERT_NO_FATAL_FAILURE(fill_queue());
  EXPECT_EQ(0, quiesce(30));
  EXPECT_EQ(0u, counter(a, "async_dirops"));
  EXPECT_EQ(0, release_quiesce());
  check();
}

// Here the client also has something to flush, so it answers the MDS before it
// has the replies.
TEST_F(AsyncDiropsQueue, QuiesceDirtyDir)
{
  struct utimbuf times = {1000, 2000};
  expect_no_wait(0, [&] { return ceph_utime(a, dir.c_str(), &times); });
  ASSERT_NO_FATAL_FAILURE(fill_queue());
  EXPECT_EQ(0, quiesce(30));
  EXPECT_EQ(0u, counter(a, "async_dirops"));
  EXPECT_EQ(0, release_quiesce());
  check();
}

// Another MDS takes over the directory.
TEST_F(AsyncDiropsQueue, Export)
{
  std::string out;
  if (mds_command(R"({"prefix": "status"})", &out, "1") < 0) {
    GTEST_SKIP() << "needs a second active MDS";
  }
  ASSERT_NO_FATAL_FAILURE(fill_queue());
  ASSERT_EQ(0, mds_command(fmt::format(
    R"({{"prefix": "export dir", "path": "{}", "rank": 1}})", dir), &out));
  for (int i = 0; i < 300; i++) {
    ASSERT_EQ(0, mds_command(R"({"prefix": "get subtrees"})", &out, "1"));
    if (out.find(dir) != std::string::npos) {
      break;
    }
    std::this_thread::sleep_for(100ms);
  }
  EXPECT_NE(std::string::npos, out.find(dir)) << out;
  check();
}

// More files than the client has inode numbers for, and more than may be under
// way at once. If mds_bal_split_size is as small as in qa, the MDS also splits
// the directory in the meantime.
TEST_F(AsyncDirops, ManyFiles)
{
  ASSERT_NO_FATAL_FAILURE(warm_up());
  auto creates = counter(a, "async_create");
  auto unlinks = counter(a, "async_unlink");

  std::set<std::string> names;
  for (int i = 0; i < 2000; i++) {
    auto name = fmt::format("f{}", i);
    expect_no_wait(0, [&] { return create(a, path(name)); });
    names.insert(name);
  }
  // the last creates may not have been answered yet
  for (int i = 1999; i >= 0; i -= 2) {
    auto name = fmt::format("f{}", i);
    expect_no_wait(0, [&] { return ceph_unlink(a, path(name).c_str()); });
    names.erase(name);
  }
  EXPECT_LT(creates, counter(a, "async_create"));
  EXPECT_LT(unlinks, counter(a, "async_unlink"));

  EXPECT_EQ(names, list(a, dir));
  EXPECT_EQ(names, list(b, dir));
  EXPECT_EQ(0u, counter(a, "async_dirops"));
  EXPECT_EQ(0u, counter(a, "async_dirop_err"));
}

// Many threads work in one directory. From time to time another client looks at
// it, so that the caps for async ops come and go.
TEST_F(AsyncDirops, Stress)
{
  std::atomic<bool> stop = false;
  auto other = std::async(std::launch::async, [&] {
    while (!stop) {
      auto *c = new_mount({});
      list(c, dir);
      ceph_shutdown(c);
      std::this_thread::sleep_for(500ms);
    }
  });

  using files_t = std::map<std::string, std::string>;  // name -> data
  auto work = [&](int id) {
    files_t files;
    std::mt19937 rng(id);
    for (int i = 0; i < 2000; i++) {
      auto name = fmt::format("t{}.{}", id, rng() % 8);
      auto p = path(name);
      auto it = files.find(name);
      if (it == files.end()) {
        auto data = fmt::format("{} {}", name, i);
        EXPECT_EQ(-ENOENT, stat_path(a, p));
        EXPECT_EQ(0, create_with_data(a, p, data));
        files[name] = data;
        continue;
      }
      switch (rng() % 6) {
      case 0:
        EXPECT_EQ(it->second, read_file(a, p));
        break;
      case 1:
        {
          auto to = fmt::format("t{}.{}", id, rng() % 8);
          if (to != name) {
            EXPECT_EQ(0, ceph_rename(a, p.c_str(), path(to).c_str()));
            files[to] = it->second;
            files.erase(it);
          }
        }
        break;
      case 2:
        {
          struct ceph_statx stx;
          EXPECT_EQ(0, stat_path(a, p, &stx));
          EXPECT_EQ(it->second.size(), stx.stx_size);
          EXPECT_EQ(1u, stx.stx_nlink);
        }
        break;
      case 3:
        {
          int fd = ceph_open(a, p.c_str(), O_WRONLY | O_APPEND, 0);
          EXPECT_LE(0, fd);
          EXPECT_EQ(1, ceph_write(a, fd, "+", 1, -1));
          EXPECT_EQ(0, ceph_close(a, fd));
          it->second += "+";
        }
        break;
      default:
        EXPECT_EQ(0, ceph_unlink(a, p.c_str()));
        files.erase(it);
        break;
      }
    }
    return files;
  };
  std::vector<std::future<files_t>> threads;
  for (int i = 0; i < 8; i++) {
    threads.push_back(std::async(std::launch::async, work, i));
  }
  files_t files;
  for (auto& t : threads) {
    files.merge(t.get());
  }
  stop = true;
  other.get();
  EXPECT_EQ(0, ceph_sync_fs(a));
  EXPECT_EQ(0u, counter(a, "async_dirops"));
  EXPECT_EQ(0u, counter(a, "async_dirop_err"));

  std::set<std::string> names;
  for (const auto& [name, data] : files) {
    EXPECT_EQ(data, read_file(b, path(name)));
    names.insert(name);
  }
  EXPECT_EQ(names, list(a, dir));
  EXPECT_EQ(names, list(b, dir));
  EXPECT_LT(0u, counter(a, "async_create"));
  EXPECT_LT(0u, counter(a, "async_unlink"));
}

TEST_F(AsyncDirops, Off)
{
  remount_a({{"client_async_dirops", "false"}});
  for (int i = 0; i < 50; i++) {
    auto p = path(fmt::format("f{}", i));
    ASSERT_EQ(0, create(a, p));
    ASSERT_EQ(0, ceph_unlink(a, p.c_str()));
  }
  EXPECT_EQ(0u, counter(a, "async_create"));
  EXPECT_EQ(0u, counter(a, "async_unlink"));

  // It can be turned off at any time.
  remount_a();
  create_files("f", 2);
  ASSERT_NO_FATAL_FAILURE(warm_up());
  ASSERT_EQ(0, ceph_conf_set(a, "client_async_dirops", "false"));
  hold_replies(true);
  expect_wait(0, [&] { return create(a, path("n0")); });
  hold_replies(true);
  expect_wait(0, [&] { return ceph_unlink(a, path("f0").c_str()); });
}

int main(int argc, char **argv)
{
  ::testing::InitGoogleTest(&argc, argv);
  srand(getpid());
  return RUN_ALL_TESTS();
}
