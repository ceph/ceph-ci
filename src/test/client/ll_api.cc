// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <errno.h>
#include <atomic>
#include <chrono>
#include <random>
#include <shared_mutex>
#include <thread>
#include <vector>

#include <iostream>
#include <string>

#include <fmt/format.h>

#include "test/client/TestClient.h"

TEST_F(TestClient, LL_Walk) {
  auto dir = fmt::format("/{}_{}", ::testing::UnitTest::GetInstance()->current_test_info()->name(), getpid());
  ASSERT_EQ(0, client->mkdir(dir.c_str(), 0777, myperm));

  ASSERT_EQ(0, client->chdir(dir.c_str(), myperm));
  std::string cwd;
  ASSERT_EQ(0, client->getcwd(cwd, myperm));
  ASSERT_STREQ(cwd.c_str(), dir.c_str());

  Inode* in = nullptr;
  struct ceph_statx xbuf;
  ASSERT_EQ(0, client->ll_walk(dir.c_str(), &in, &xbuf, 0, 0, myperm));

  ASSERT_EQ(0, client->rmdir(dir.c_str(), myperm));
}

/*
 * The client is unmounted while its threads read, write and getattr
 * through the paths that do not take client_lock: the unmount waits for
 * the calls in progress, every call made after it returns ENOTCONN
 * without touching the file handle or the inode it dropped, and none
 * hangs or crashes.  This is done on the Client itself: ceph_unmount()
 * also frees the client, so through libcephfs no call may follow it.
 */
TEST_F(TestClient, LL_UnmountWhileBusy) {
  using namespace std::chrono_literals;
  Inode *root = client->get_root();
  ASSERT_NE(nullptr, root);
  std::string name = fmt::format("ll_umount_busy.{}", getpid());
  Inode *in = nullptr;
  Fh *fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, client->ll_createx(root, name.c_str(), 0644,
                                  O_RDWR | O_CREAT | O_TRUNC,
                                  &in, &fh, &stx, 0, 0, myperm));
  const int BLK = 4096;
  std::string d(BLK, 'u');
  for (int b = 0; b < 64; b++)
    ASSERT_EQ(BLK, client->ll_write(fh, b * BLK, BLK, d.data()));
  std::atomic<bool> stop{false};
  std::atomic<int> finished{0}, calls{0}, enotconn{0};
  std::vector<std::thread> th;
  for (int t = 0; t < 6; t++) {
    th.emplace_back([&, t] {
      std::mt19937 rng(t);
      while (!stop) {
        int64_t off = (rng() % 64) * BLK;
        int r;
        switch (t % 3) {
        case 0:
          r = client->ll_write(fh, off, BLK, d.data());
          break;
        case 1: {
          bufferlist bl;
          r = client->ll_read(fh, off, BLK, &bl);
          break;
        }
        default: {
          struct ceph_statx sx;
          r = client->ll_getattrx(in, &sx, CEPH_STATX_SIZE, 0, myperm);
        }
        }
        if (r == -ENOTCONN)
          enotconn++;
        calls++;
      }
      finished++;
    });
  }
  std::this_thread::sleep_for(1s);
  client->unmount();
  std::this_thread::sleep_for(1s);
  stop = true;
  auto deadline = std::chrono::steady_clock::now() + 60s;
  while (finished < int(th.size()) && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(100ms);
  if (finished < int(th.size())) {
    ADD_FAILURE() << int(th.size()) - finished << " calls hang after the unmount";
    std::abort();
  }
  for (auto& x : th)
    x.join();
  EXPECT_GT(calls.load(), 0);
  EXPECT_GT(enotconn.load(), 0);
}

/*
 * A lookup of a cached name reads the optional metadata of the directory
 * under its Inode::lock alone, without client_lock: the quarantine flag,
 * which is kept there too, may only change under that lock.
 */
TEST_F(TestClient, LL_QuarantineFlagUnderInodeLock) {
  using namespace std::chrono_literals;
  Inode *root = client->get_root();
  ASSERT_NE(nullptr, root);
  std::string name = fmt::format("ll_quarantine.{}", getpid());
  Inode *dir = nullptr, *in = nullptr;
  Fh *fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, client->ll_mkdirx(root, name.c_str(), 0755, &dir, &stx, 0, 0,
                                 myperm));
  ASSERT_EQ(0, client->ll_createx(dir, "f", 0644, O_RDWR | O_CREAT,
                                  &in, &fh, &stx, 0, 0, myperm));
  for (bool on : {true, false}) {
    std::atomic<bool> done{false};
    std::thread setter;
    {
      std::shared_lock l(dir->lock);  // as a lookup holds it
      setter = std::thread([&] {
        client->set_quarantine(dir, on);
        done = true;
      });
      std::this_thread::sleep_for(100ms);
      EXPECT_FALSE(done.load()) << "changed under a lookup, on=" << on;
    }
    setter.join();
  }
  // and the lookups go on while it changes
  std::atomic<bool> stop{false};
  std::atomic<int> err{0}, lookups{0};
  std::vector<std::thread> th;
  for (int t = 0; t < 4; t++) {
    th.emplace_back([&] {
      while (!stop) {
        Inode *i = nullptr;
        struct ceph_statx sx;
        if (client->ll_lookupx(dir, "f", &i, &sx, CEPH_STATX_INO, 0, myperm) ||
            i != in)
          err++;
        if (i)
          client->ll_put(i);
        lookups++;
      }
    });
  }
  for (int n = 0; n < 2000; n++)
    client->set_quarantine(dir, n % 2 == 0);
  stop = true;
  for (auto& x : th)
    x.join();
  EXPECT_EQ(0, err.load());
  EXPECT_GT(lookups.load(), 0);
  ASSERT_EQ(0, client->ll_release(fh));
  client->ll_put(in);
  ASSERT_EQ(0, client->ll_unlink(dir, "f", myperm));
  client->ll_put(dir);
  ASSERT_EQ(0, client->ll_rmdir(root, name.c_str(), myperm));
}

/*
 * An open that does not take client_lock meets the first delegation of
 * the client (from then on every open takes it).  Either the open is
 * there first and the delegation is refused, or the delegation is there
 * first and the open recalls it: never both without a recall.  Both are
 * held up at the Inode::lock here, the open past its first look for
 * delegations, and go on together.  A client has one first delegation:
 * so many instances of the test.
 */
class TestClientFirstDeleg : public TestClient,
                             public ::testing::WithParamInterface<int> {};

TEST_P(TestClientFirstDeleg, LL_OpenAgainstIt) {
  using namespace std::chrono_literals;
  ASSERT_EQ(0, client->set_deleg_timeout(60));
  Inode *root = client->get_root();
  ASSERT_NE(nullptr, root);
  std::string name = fmt::format("ll_first_deleg.{}.{}", getpid(), GetParam());
  Inode *in = nullptr;
  Fh *dfh = nullptr, *fh = nullptr;
  struct ceph_statx stx;
  ASSERT_EQ(0, client->ll_createx(root, name.c_str(), 0644, O_RDWR | O_CREAT,
                                  &in, &dfh, &stx, 0, 0, myperm));
  std::atomic<bool> recalled{false}, opened{false}, delegating{false};
  int open_r = -1, deleg_r = -1;
  std::thread opener, delegator;
  {
    std::scoped_lock l(in->lock);
    opener = std::thread([&] {
      open_r = client->ll_open(in, O_RDWR, &fh, myperm);
      opened = true;
    });
    std::this_thread::sleep_for(20ms);
    delegator = std::thread([&] {
      delegating = true;
      deleg_r = client->ll_delegation(dfh, CEPH_DELEGATION_WR,
        [](Fh *, void *p) {
          static_cast<std::atomic<bool>*>(p)->store(true);
        }, &recalled);
    });
    // the open sleeps by now: let go while the delegation has just come,
    // for it to be the first to get the lock
    while (!delegating)
      ;
    auto until = std::chrono::steady_clock::now() + GetParam() * 2us;
    while (std::chrono::steady_clock::now() < until)
      ;
    EXPECT_FALSE(opened.load());
  }
  delegator.join();
  EXPECT_TRUE(deleg_r == 0 || deleg_r == -EAGAIN) << deleg_r;
  while (!opened && !recalled)
    std::this_thread::sleep_for(1ms);
  if (deleg_r == 0) {
    EXPECT_TRUE(recalled.load()) << "an open next to a write delegation";
    client->ll_delegation(dfh, CEPH_DELEGATION_NONE, nullptr, nullptr);
  }
  RecordProperty("granted", deleg_r == 0);
  opener.join();
  EXPECT_EQ(0, open_r);
  if (open_r == 0) {
    EXPECT_EQ(0, client->ll_release(fh));
  }
  EXPECT_EQ(0, client->ll_release(dfh));
  client->ll_put(in);
  EXPECT_EQ(0, client->ll_unlink(root, name.c_str(), myperm));
}

INSTANTIATE_TEST_SUITE_P(Rounds, TestClientFirstDeleg, ::testing::Range(0, 16));
