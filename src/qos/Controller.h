// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_QOS_CONTROLLER_H
#define CEPH_QOS_CONTROLLER_H

#include <cstdint>
#include <vector>

namespace ceph::qos {

struct ControllerConfig {
  double growth = 0.25;      // limited members probe up by this factor
  double headroom = 0.1;     // slack below budget needed to relax
  uint32_t relax_ticks = 3;  // consecutive slack ticks, with no member held
                             // by the cap, before relaxing
  uint64_t floor = 1;        // minimum level, never 0
};

struct DemandInput {
  uint64_t used = 0;       // per-second usage since the previous tick
  uint64_t own_limit = 0;  // member's own (per-image) limit, 0 = none
  bool limited = false;    // member waited on the group cap
};

// Computes one cap level L for a budget B so that sum(min(d_i, L)) ~= B
// (max-min fair water-filling). One instance per group and limit type.
class Controller {
public:
  struct Result {
    uint64_t level = 0;      // 0 = no cap in force
    uint64_t used = 0;
    uint32_t limited = 0;
    bool oversubscribed = false;
  };

  // resume from a stored level (0 = relaxed), computed for budget
  void reset(uint64_t level, uint64_t budget = 0);

  Result update(uint64_t budget, const ControllerConfig& config,
                const std::vector<DemandInput>& inputs);

private:
  uint64_t m_level = 0;           // 0 = relaxed
  uint64_t m_budget = 0;          // budget of the previous update
  uint32_t m_slack_ticks = 0;
  std::vector<double> m_demands;  // reused across ticks
};

} // namespace ceph::qos

#endif // CEPH_QOS_CONTROLLER_H
