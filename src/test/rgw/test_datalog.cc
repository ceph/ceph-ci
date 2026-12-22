// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "rgw_datalog.h"

#include <algorithm>
#include <chrono>
#include <string_view>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <boost/system/errc.hpp>
#include <boost/system/error_code.hpp>

#include <fmt/format.h>

#include "include/neorados/RADOS.hpp"

#include "neorados/cls/sem_set.h"

#include "test/neorados/common_tests.h"

#include "gtest/gtest.h"

namespace asio = boost::asio;
namespace ss = neorados::cls::sem_set;

using neorados::WriteOp;

class DataLogTestBase : public CoroTest {
private:
  const std::string prefix_{std::string{"test framework "} +
			    testing::UnitTest::GetInstance()->
			    current_test_info()->name() +
			    std::string{": "}};

  std::optional<neorados::RADOS> rados_;
  neorados::IOContext pool_;
  const std::string pool_name_ = get_temp_pool_name(
    testing::UnitTest::GetInstance()->current_test_info()->name());
  std::unique_ptr<DoutPrefix> dpp_;

  boost::asio::awaitable<uint64_t> create_pool() {
    co_return co_await ::create_pool(rados(), pool_name(),
				     boost::asio::use_awaitable);
  }

  boost::asio::awaitable<void> clean_pool() {
    co_await rados().delete_pool(pool().get_pool(),
				boost::asio::use_awaitable);
  }

  virtual asio::awaitable<std::unique_ptr<RGWDataChangesLog>>
  create_datalog() = 0;

protected:

  std::unique_ptr<RGWDataChangesLog> datalog;

  neorados::RADOS& rados() noexcept { return *rados_; }
  const std::string& pool_name() const noexcept { return pool_name_; }
  const neorados::IOContext& pool() const noexcept { return pool_; }
  std::string_view prefix() const noexcept { return prefix_; }
  const DoutPrefixProvider* dpp() const noexcept { return dpp_.get(); }
  auto execute(std::string_view oid, neorados::WriteOp&& op,
	       std::uint64_t* ver = nullptr) {
    return rados().execute(oid, pool(), std::move(op),
			   boost::asio::use_awaitable, ver);
  }
  auto execute(std::string_view oid, neorados::ReadOp&& op,
	       std::uint64_t* ver = nullptr) {
    return rados().execute(oid, pool(), std::move(op), nullptr,
			   boost::asio::use_awaitable, ver);
  }
  auto execute(std::string_view oid, neorados::WriteOp&& op,
	       neorados::IOContext ioc, std::uint64_t* ver = nullptr) {
    return rados().execute(oid, std::move(ioc), std::move(op),
			   boost::asio::use_awaitable, ver);
  }
  auto execute(std::string_view oid, neorados::ReadOp&& op,
	       neorados::IOContext ioc, std::uint64_t* ver = nullptr) {
    return rados().execute(oid, std::move(ioc), std::move(op), nullptr,
			   boost::asio::use_awaitable, ver);
  }

  asio::awaitable<void>
  read_all_sems(int index,
		bc::flat_map<std::string, uint64_t>* out) {
    std::string cursor;
    do {
      try {
	co_await rados().execute(
	  datalog->get_sem_set_oid(index), datalog->loc,
	  neorados::ReadOp{}.exec(ss::list(datalog->sem_max_keys, cursor, out,
					   &cursor)),
	  nullptr, asio::use_awaitable);
      } catch (const sys::system_error& e) {
	if (e.code() == sys::errc::no_such_file_or_directory) {
	  break;
	} else {
	  throw;
	}
      }
    } while (!cursor.empty());
    co_return;
  }

  asio::awaitable<bc::flat_map<std::string, uint64_t>>
  read_all_sems_all_shards() {
    bc::flat_map<std::string, uint64_t> all_sems;

    for (auto i = 0; i < datalog->num_shards; ++i) {
      co_await read_all_sems(i, &all_sems);
    }
    co_return std::move(all_sems);
  }

  asio::awaitable<bc::flat_map<BucketGen, uint64_t>>
  read_all_log(const DoutPrefixProvider* dpp) {
    bc::flat_map<BucketGen, uint64_t> all_keys;

    RGWDataChangesLogMarker marker;
    do {
      std::vector<rgw_data_change_log_entry> entries;
      std::tie(entries, marker, std::ignore) =
	co_await datalog->list_entries(dpp, 1'000,
				       std::move(marker));
      for (const auto& entry : entries) {
	auto key = fmt::format("{}:{}", entry.entry.key, entry.entry.gen);
	all_keys[BucketGen{key}] += 1;
      }
    } while (marker);
    co_return std::move(all_keys);
  }

  asio::awaitable<void> add_entry(const DoutPrefixProvider* dpp,
                                  const BucketGen& bg) {
    RGWBucketInfo bi;
    bi.bucket = bg.shard.bucket;
    rgw::bucket_log_layout_generation gen;
    gen.gen = bg.gen;
    co_await datalog->add_entry(dpp, bi, gen, bg.shard.shard_id);
    co_return;
  }

  auto renew_entries(const DoutPrefixProvider* dpp) {
    return datalog->renew_entries(dpp);
  }

  auto oid(const BucketGen& bg) {
    return datalog->get_oid(0, datalog->choose_oid(bg.shard));
  }

  auto sem_set_oid(const BucketGen& bg) {
    return datalog->get_sem_set_oid(datalog->choose_oid(bg.shard));
  }

  auto loc() {
    return datalog->loc;
  }

  auto recover(const DoutPrefixProvider* dpp) {
    return datalog->recover(dpp);
  }

  void add_to_cur_cycle(const BucketGen& bg) {
    std::unique_lock l(datalog->lock);
    datalog->cur_cycle.insert(bg);
  }

  void add_to_semaphores(const BucketGen& bg, RGWDataChangesLog& log) {
    std::unique_lock l(log.lock);
    log.semaphores[log.choose_oid(bg.shard)].insert(bg.get_key());
  }

  void add_to_semaphores(const BucketGen& bg) {
    add_to_semaphores(bg, *datalog);
  }

  bool has_semaphores() {
    std::unique_lock l(datalog->lock);
    return std::ranges::any_of(datalog->semaphores,
                               [](const auto& s) { return !s.empty(); });
  }

  // Make every access to the semaphore of an entry fail
  asio::awaitable<void> break_semaphore(const BucketGen& bg,
                                        RGWDataChangesLog& log) {
    ceph::buffer::list bl;
    bl.append("not a semaphore");
    bc::flat_map<std::string, ceph::buffer::list> kv;
    kv.emplace("CLS_SEM_SET_" + bg.get_key(), std::move(bl));
    co_await rados().execute(log.get_sem_set_oid(log.choose_oid(bg.shard)),
                             pool(), WriteOp{}.set_omap(kv),
                             asio::use_awaitable);
  }

  // The renewal waits for its next cycle
  bool renewal_waits() {
    return datalog->renew_timer &&
      datalog->renew_timer->expiry() > std::chrono::steady_clock::now();
  }

  asio::awaitable<bool> head_is_empty(const DoutPrefixProvider* dpp) {
    auto be = datalog->bes->head();
    co_return co_await be->is_empty(dpp);
  }

  asio::awaitable<void> trim_all(const DoutPrefixProvider* dpp) {
    for (auto i = 0; i < datalog->num_shards; ++i) {
      co_await datalog->trim_entries(dpp, i, datalog->max_marker());
    }
  }

  // Make pushes to the shard of an entry fail, before it is used
  asio::awaitable<void> break_shard(const BucketGen& bg) {
    ceph::buffer::list bl;
    bl.append("not a fifo");
    co_await rados().execute(oid(bg), loc(), WriteOp{}.write_full(std::move(bl)),
                             asio::use_awaitable);
  }

  asio::awaitable<void> repair_shard(const BucketGen& bg) {
    co_await rados().execute(oid(bg), loc(), WriteOp{}.remove(),
                             asio::use_awaitable);
  }

public:

  /// \brief Create RADOS handle and pool for the test
  boost::asio::awaitable<void> CoSetUp() override {
    rados_ = co_await neorados::RADOS::Builder{}
      .build(asio_context, boost::asio::use_awaitable);
    dpp_ = std::make_unique<DoutPrefix>(rados().cct(), 0, prefix().data());
    pool_.set_pool(co_await create_pool());
    datalog = co_await create_datalog();
    co_return;
  }

  ~DataLogTestBase() override = default;

  /// \brief Delete pool used for testing
  boost::asio::awaitable<void> CoTearDown() override {
    co_await datalog->async_shutdown();
    co_await clean_pool();
    co_return;
  }
};

class DataLogTest : public DataLogTestBase {
private:
  asio::awaitable<std::unique_ptr<RGWDataChangesLog>> create_datalog() override {
    auto datalog = std::make_unique<RGWDataChangesLog>(rados().cct(), true,
						       rados());
    co_await datalog->start(dpp(), rgw_pool(pool_name()), false, true, false);
    co_return std::move(datalog);
  }
};

class DataLogWatchless : public DataLogTestBase {
private:
  asio::awaitable<std::unique_ptr<RGWDataChangesLog>> create_datalog() override {
    auto datalog = std::make_unique<RGWDataChangesLog>(rados().cct(), true,
						       rados());
    co_await datalog->start(dpp(), rgw_pool(pool_name()), false, false, false);
    co_return std::move(datalog);
  }
};

class DataLogBulky : public DataLogTestBase {
private:
  asio::awaitable<std::unique_ptr<RGWDataChangesLog>> create_datalog() override {
    // Decrease max push/list and force everything into one shard so we
    // can test iterated increment/decrement/list code.
    auto datalog = std::make_unique<RGWDataChangesLog>(rados().cct(), true,
						       rados(), 1, 7);
    co_await datalog->start(dpp(), rgw_pool(pool_name()), false, true, false);
    co_return std::move(datalog);
  }
};



// The renewal starts with a semaphore that it can't decrement
class DataLogRenew : public DataLogTestBase {
private:
  asio::awaitable<std::unique_ptr<RGWDataChangesLog>> create_datalog() override {
    auto datalog = std::make_unique<RGWDataChangesLog>(rados().cct(), true,
						       rados());
    const BucketGen bg{{{"fred", "foo"}, 32}, 3};
    co_await break_semaphore(bg, *datalog);
    add_to_semaphores(bg, *datalog);
    co_await datalog->start(dpp(), rgw_pool(pool_name()), false, true, true);
    co_return std::move(datalog);
  }
};

const std::vector<BucketGen> ref{
  {{{"fred", "foo"}, 32}, 3},
  {{{"fred", "foo"}, 32}, 0},
  {{{"fred", "foo"}, 13}, 0},
  {{{"", "bar"}, 13}, 0},
  {{{"", "bar", "zardoz"}, 11}, 0}};

const auto bulky =
  []() {
    std::vector<BucketGen> ref;
    for (auto i = 0; i < 30; ++i) {
      ref.push_back({{{"", fmt::format("bucket{}", i)}, i}, 0});
      ref.push_back({{{fmt::format("tenant{}", i),
	               fmt::format("bucket{}", i)}, i}, 0});
      ref.push_back({{{fmt::format("tenant{}", i),
	               fmt::format("bucket{}", i),
	               fmt::format("instance{}", i)}, i}, 0});
    }
    return ref;
  }();

TEST(DataLogBG, TestRoundTrip) {
  for (const auto& bg : ref) {
    ASSERT_EQ(bg, BucketGen{bg.get_key()});
  }
}

CORO_TEST_F(DataLog, TestSem, DataLogTest) {
  for (const auto& bg : ref) {
    co_await add_entry(dpp(), bg);
    // Second send adds it to working set and creates the semaphore
    co_await add_entry(dpp(), bg);
    // Third should *not* increment the semaphore again.
    co_await add_entry(dpp(), bg);
  }
  auto sems = co_await read_all_sems_all_shards();
  for (const auto& bg : ref) {
    EXPECT_TRUE(sems.contains(bg.get_key()));
    EXPECT_EQ(1, sems[bg.get_key()]);
  }
  co_await renew_entries(dpp());
  sems.clear();
  sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.empty());
  const auto log_entries = co_await read_all_log(dpp());
  for (const auto& bg : ref) {
    EXPECT_TRUE(log_entries.contains(bg));
  }
  co_return;
}

CORO_TEST_F(DataLog, SimpleRecovery, DataLogTest) {
  for (const auto& bg : ref) {
    co_await rados().execute(sem_set_oid(bg), loc(),
			     WriteOp{}.exec(ss::increment(bg.get_key())),
			     asio::use_awaitable);
  }
  co_await recover(dpp());
  auto sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.empty());

  auto log_entries = co_await read_all_log(dpp());
  for (const auto& bg : ref) {
    EXPECT_TRUE(log_entries.contains(bg));
  }

  co_return;
}

CORO_TEST_F(DataLog, CycleRecovery, DataLogTest) {
  for (const auto& bg : ref) {
    co_await rados().execute(sem_set_oid(bg), loc(),
			     WriteOp{}.exec(ss::increment(bg.get_key())),
			     asio::use_awaitable);
  }
  add_to_cur_cycle(ref[0]);
  add_to_cur_cycle(ref[1]);
  co_await recover(dpp());
  auto sems = co_await read_all_sems_all_shards();
  for (const auto& bg : {ref[0], ref[1]}) {
    EXPECT_TRUE(sems.contains(bg.get_key()));
  }
  for (const auto& bg : {ref[2], ref[3], ref[4]}) {
    EXPECT_FALSE(sems.contains(bg.get_key()));
  }

  auto log_entries = co_await read_all_log(dpp());
  for (const auto& bg : ref) {
    EXPECT_TRUE(log_entries.contains(bg));
  }

  co_return;
}

CORO_TEST_F(DataLog, SemaphoresRecovery, DataLogTest) {
  for (const auto& bg : ref) {
    co_await rados().execute(sem_set_oid(bg), loc(),
			     WriteOp{}.exec(ss::increment(bg.get_key())),
			     asio::use_awaitable);
  }
  add_to_semaphores(ref[0]);
  add_to_semaphores(ref[1]);
  co_await recover(dpp());
  auto sems = co_await read_all_sems_all_shards();
  for (const auto& bg : {ref[0], ref[1]}) {
    EXPECT_TRUE(sems.contains(bg.get_key()));
  }
  for (const auto& bg : {ref[2], ref[3], ref[4]}) {
    EXPECT_FALSE(sems.contains(bg.get_key()));
  }

  const auto log_entries = co_await read_all_log(dpp());
  for (const auto& bg : ref) {
    EXPECT_EQ(1, log_entries.at(bg));
  }

  co_return;
}

// A push that fails is not reported, so the entry has to get into the log later
CORO_TEST_F(DataLog, AddEntryPushFails, DataLogTest) {
  const auto& bg = ref[0];
  co_await break_shard(bg);
  co_await add_entry(dpp(), bg);
  // in case this process dies
  auto sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.contains(bg.get_key()));
  co_await repair_shard(bg);

  co_await renew_entries(dpp());
  const auto log_entries = co_await read_all_log(dpp());
  EXPECT_TRUE(log_entries.contains(bg));
  sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.empty());
  co_return;
}

// The object is written by then, so this must not become an error of the write
CORO_TEST_F(DataLog, AddEntryPushAndSemaphoreFail, DataLogTest) {
  const auto& bg = ref[0];
  co_await break_shard(bg);
  co_await break_semaphore(bg, *datalog);
  co_await add_entry(dpp(), bg);
  co_await repair_shard(bg);
  co_await rados().execute(sem_set_oid(bg), loc(), WriteOp{}.remove(),
			   asio::use_awaitable);

  co_await renew_entries(dpp());
  const auto log_entries = co_await read_all_log(dpp());
  EXPECT_TRUE(log_entries.contains(bg));
  co_return;
}

CORO_TEST_F(DataLog, SemaphoreFailsWithinWindow, DataLogTest) {
  const auto& bg = ref[0];
  co_await add_entry(dpp(), bg);
  co_await break_semaphore(bg, *datalog);
  co_await add_entry(dpp(), bg);
  co_await rados().execute(sem_set_oid(bg), loc(), WriteOp{}.remove(),
			   asio::use_awaitable);

  co_await renew_entries(dpp());
  const auto log_entries = co_await read_all_log(dpp());
  EXPECT_EQ(2, log_entries.at(bg));
  co_return;
}

CORO_TEST_F(DataLog, RenewPushFails, DataLogTest) {
  const auto& bg = ref[0];
  co_await rados().execute(sem_set_oid(bg), loc(),
			   WriteOp{}.exec(ss::increment(bg.get_key())),
			   asio::use_awaitable);
  add_to_cur_cycle(bg);
  co_await break_shard(bg);
  co_await renew_entries(dpp());
  auto sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.contains(bg.get_key()));
  co_await repair_shard(bg);

  // The semaphore must not go before the entry is in the log
  co_await renew_entries(dpp());
  const auto log_entries = co_await read_all_log(dpp());
  EXPECT_TRUE(log_entries.contains(bg));
  sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.empty());
  co_return;
}

// trim_generations() deletes old generations that are empty
CORO_TEST_F(DataLog, IsEmpty, DataLogTest) {
  EXPECT_TRUE(co_await head_is_empty(dpp()));
  co_await add_entry(dpp(), ref[0]);
  EXPECT_FALSE(co_await head_is_empty(dpp()));
  co_await trim_all(dpp());
  EXPECT_TRUE(co_await head_is_empty(dpp()));
  co_return;
}

CORO_TEST_F(DataLog, IsEmptyUnreadable, DataLogTest) {
  co_await break_shard(ref[0]);
  EXPECT_FALSE(co_await head_is_empty(dpp()));
  co_return;
}

CORO_TEST_F(DataLogWatchless, NotWatching, DataLogWatchless) {
  for (const auto& bg : ref) {
    co_await add_entry(dpp(), bg);
    // With watch down, we should bypass the data window and get two entries
    co_await add_entry(dpp(), bg);
  }
  auto sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.empty());
  const auto log_entries = co_await read_all_log(dpp());
  for (const auto& bg : ref) {
    EXPECT_EQ(2, log_entries.at(bg));
  }
  co_return;
}

CORO_TEST_F(DataLogWatchless, AddEntryPushFails, DataLogWatchless) {
  const auto& bg = ref[0];
  co_await break_shard(bg);
  co_await add_entry(dpp(), bg);
  auto sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.contains(bg.get_key()));
  co_await repair_shard(bg);

  co_await renew_entries(dpp());
  const auto log_entries = co_await read_all_log(dpp());
  EXPECT_TRUE(log_entries.contains(bg));
  sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.empty());
  co_return;
}

CORO_TEST_F(DataLogBulky, TestSemBulky, DataLogBulky) {
  for (const auto& bg : bulky) {
    co_await add_entry(dpp(), bg);
    // Second send adds it to working set and creates the semaphore
    co_await add_entry(dpp(), bg);
  }
  auto sems = co_await read_all_sems_all_shards();
  for (const auto& bg : bulky) {
    EXPECT_TRUE(sems.contains(bg.get_key()));
    EXPECT_EQ(1, sems[bg.get_key()]);
  }
  co_await renew_entries(dpp());
  sems.clear();
  sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.empty());
  const auto log_entries = co_await read_all_log(dpp());
  for (const auto& bg : bulky) {
    EXPECT_TRUE(log_entries.contains(bg));
  }
  co_return;
}

// One semaphore that is not there must not keep the others from being released
CORO_TEST_F(DataLogBulky, MissingSemaphores, DataLogBulky) {
  for (auto i = 0u; i < bulky.size(); ++i) {
    if (i % 5 != 0) {
      co_await rados().execute(sem_set_oid(bulky[i]), loc(),
			       WriteOp{}.exec(ss::increment(bulky[i].get_key())),
			       asio::use_awaitable);
    }
    add_to_semaphores(bulky[i]);
  }
  co_await renew_entries(dpp());
  auto sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.empty());
  EXPECT_FALSE(has_semaphores());
  co_return;
}

// Those that were released before another one failed must not be released again
CORO_TEST_F(DataLogBulky, BrokenSemaphore, DataLogBulky) {
  // in the order in which they are decremented
  const BucketGen missing{{{"", "a"}, 0}, 0};
  const BucketGen shared{{{"", "b"}, 0}, 0};
  const BucketGen broken{{{"", "c"}, 0}, 0};
  // by this RGW and another one
  for (auto i = 0; i < 2; ++i) {
    co_await rados().execute(sem_set_oid(shared), loc(),
			     WriteOp{}.exec(ss::increment(shared.get_key())),
			     asio::use_awaitable);
  }
  co_await break_semaphore(broken, *datalog);
  add_to_semaphores(missing);
  add_to_semaphores(shared);
  add_to_semaphores(broken);

  for (auto i = 0; i < 2; ++i) {
    auto failed = false;
    try {
      co_await renew_entries(dpp());
    } catch (const sys::system_error&) {
      failed = true;
    }
    EXPECT_TRUE(failed);
  }

  // GCC 13 cannot compile a list in braces in the expression that is awaited
  boost::container::flat_set<std::string> keys;
  keys.insert("CLS_SEM_SET_" + broken.get_key());
  co_await rados().execute(sem_set_oid(broken), loc(),
			   WriteOp{}.rm_omap_keys(keys), asio::use_awaitable);
  auto sems = co_await read_all_sems_all_shards();
  EXPECT_EQ(1, sems[shared.get_key()]);
  co_return;
}

CORO_TEST_F(DataLogBulky, BulkyRecovery, DataLogBulky) {
  for (const auto& bg : bulky) {
    co_await rados().execute(sem_set_oid(bg), loc(),
			     WriteOp{}.exec(ss::increment(bg.get_key())),
			     asio::use_awaitable);
  }
  co_await recover(dpp());
  auto sems = co_await read_all_sems_all_shards();
  EXPECT_TRUE(sems.empty());

  auto log_entries = co_await read_all_log(dpp());
  for (const auto& bg : bulky) {
    EXPECT_TRUE(log_entries.contains(bg));
  }

  co_return;
}

CORO_TEST_F(DataLogBulky, BulkyCycleRecovery, DataLogBulky) {
  for (const auto& bg : bulky) {
    co_await rados().execute(sem_set_oid(bg), loc(),
			     WriteOp{}.exec(ss::increment(bg.get_key())),
			     asio::use_awaitable);
  }
  for (auto i = 0u; i < bulky.size(); ++i) {
    if (i % 2 == 0) {
      add_to_cur_cycle(bulky[i]);
    }
  }
  co_await recover(dpp());
  auto sems = co_await read_all_sems_all_shards();
  for (auto i = 0u; i < bulky.size(); ++i) {
    if (i % 2 == 0) {
      EXPECT_TRUE(sems.contains(bulky[i].get_key()));
    } else {
      EXPECT_FALSE(sems.contains(bulky[i].get_key()));
    }
  }

  auto log_entries = co_await read_all_log(dpp());
  for (const auto& bg : bulky) {
    EXPECT_TRUE(log_entries.contains(bg));
  }
  co_return;
}

// trim_entries with max_marker() must not crash on a single-generation cluster.
CORO_TEST_F(DataLogBulky, TrimWithMaxMarker, DataLogBulky) {
  for (const auto& bg : bulky) {
    co_await add_entry(dpp(), bg);
  }
  co_await renew_entries(dpp());
  co_await datalog->trim_entries(dpp(), 0, datalog->max_marker());
  co_return;
}

CORO_TEST_F(DataLogBulky, BulkySemaphoresRecovery, DataLogBulky) {
  for (const auto& bg : bulky) {
    co_await rados().execute(sem_set_oid(bg), loc(),
			     WriteOp{}.exec(ss::increment(bg.get_key())),
			     asio::use_awaitable);
  }
  for (auto i = 0u; i < bulky.size(); ++i) {
    if (i % 2 == 0) {
      add_to_semaphores(bulky[i]);
    }
  }
  co_await recover(dpp());
  auto sems = co_await read_all_sems_all_shards();
  for (auto i = 0u; i < bulky.size(); ++i) {
    if (i % 2 == 0) {
      EXPECT_TRUE(sems.contains(bulky[i].get_key()));
    } else {
      EXPECT_FALSE(sems.contains(bulky[i].get_key()));
    }
  }

  auto log_entries = co_await read_all_log(dpp());
  for (const auto& bg : bulky) {
    EXPECT_TRUE(log_entries.contains(bg));
  }
  co_return;
}

// It must not try again and again without a pause
CORO_TEST_F(DataLogRenew, WaitsAfterError, DataLogRenew) {
  asio::steady_timer timer{co_await asio::this_coro::executor};
  for (auto i = 0; i < 100 && !renewal_waits(); ++i) {
    timer.expires_after(std::chrono::milliseconds(100));
    co_await timer.async_wait(asio::use_awaitable);
  }
  EXPECT_TRUE(renewal_waits());
  EXPECT_TRUE(has_semaphores());
  co_return;
}
