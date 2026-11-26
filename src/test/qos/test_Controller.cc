// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "qos/Controller.h"
#include "gtest/gtest.h"

using namespace ceph::qos;

namespace {

ControllerConfig config(uint64_t floor = 10) {
  ControllerConfig c;
  c.floor = floor;
  return c;
}

DemandInput busy(uint64_t used, bool limited = false, uint64_t own = 0) {
  return {used, own, limited};
}

} // anonymous namespace

TEST(QosController, TwoBusyMembersSplitBudget) {
  Controller c;
  auto r = c.update(1000, config(), {busy(800), busy(800)});
  EXPECT_EQ(500u, r.level);
  r = c.update(1000, config(), {busy(500, true), busy(500, true)});
  EXPECT_EQ(500u, r.level);
  EXPECT_EQ(2u, r.limited);
}

TEST(QosController, SuddenDemandDropRelaxesAfterRelaxTicks) {
  Controller c;
  auto r = c.update(1000, config(), {busy(800), busy(800)});
  EXPECT_EQ(500u, r.level);
  r = c.update(1000, config(), {busy(50), busy(50)});
  EXPECT_EQ(500u, r.level);   // never tightens or drops at once
  r = c.update(1000, config(), {busy(50), busy(50)});
  EXPECT_EQ(500u, r.level);
  r = c.update(1000, config(), {busy(50), busy(50)});
  EXPECT_EQ(0u, r.level);
}

TEST(QosController, HeldMembersKeepTheCap) {
  // most busy members stop: the one still held by a low cap probes up and
  // is never released uncapped while it is held
  Controller c;
  auto r = c.update(3000, config(), {busy(2000), busy(2000), busy(2000)});
  EXPECT_EQ(1000u, r.level);
  uint64_t level = r.level;
  for (int i = 0; i < 10; ++i) {
    r = c.update(3000, config(), {busy(level, true), busy(0), busy(0)});
    EXPECT_GE(r.level, level);
    level = r.level;
  }
  EXPECT_EQ(3000u, level);
}
