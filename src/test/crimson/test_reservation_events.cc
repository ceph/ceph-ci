// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <stdexcept>
#include <string>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/util/later.hh>

#include "crimson/osd/reservation_events.h"
#include "test/crimson/gtest_seastar.h"

using crimson::osd::reservation_events_t;
using names_t = std::vector<std::string>;

struct reservation_events_test_t : public seastar_test_suite_t {
  names_t handled;

  // An event that takes a while, like one that commits a transaction
  auto event(std::string name) {
    return [this, name] {
      return seastar::yield().then([] {
	return seastar::yield();
      }).then([this, name] {
	handled.push_back(name);
      });
    };
  }
};

TEST_F(reservation_events_test_t, preemption_after_grant)
{
  run([this] {
    auto events = seastar::make_lw_shared<reservation_events_t>();
    auto granted = events->grant(event("grant"));
    auto preempted = events->preempt(event("preempt"));
    return seastar::when_all_succeed(
      std::move(granted), std::move(preempted)).discard_result();
  });
  EXPECT_EQ(handled, (names_t{"grant", "preempt"}));
}

// See: https://tracker.ceph.com/issues/77753
TEST_F(reservation_events_test_t, preemption_overtakes_grant)
{
  run([this] {
    auto events = seastar::make_lw_shared<reservation_events_t>();
    auto preempted = events->preempt(event("preempt"));
    return seastar::yield().then([this, events] {
      EXPECT_TRUE(handled.empty());
      return events->grant(event("grant"));
    }).then([preempted=std::move(preempted)]() mutable {
      return std::move(preempted);
    });
  });
  EXPECT_EQ(handled, (names_t{"grant", "preempt"}));
}

// The OSD stops: no event can be started, and nothing may wait for it
TEST_F(reservation_events_test_t, grant_fails)
{
  run([this] {
    auto events = seastar::make_lw_shared<reservation_events_t>();
    auto preempted = events->preempt(event("preempt"));
    return events->grant([]() -> seastar::future<> {
      throw std::runtime_error("stopping");
    }).then_wrapped([preempted=std::move(preempted)](auto f) mutable {
      EXPECT_TRUE(f.failed());
      f.ignore_ready_future();
      return std::move(preempted);
    });
  });
  EXPECT_EQ(handled, (names_t{"preempt"}));
}
