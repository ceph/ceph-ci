// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "qos/Controller.h"
#include <algorithm>
#include <cmath>

namespace ceph::qos {

namespace {

// find L with sum(min(d_i, L)) == budget; demands must sum above budget
double water_fill(std::vector<double>& demands, double budget) {
  std::sort(demands.begin(), demands.end());
  double remaining = budget;
  size_t n = demands.size();
  for (size_t i = 0; i < n; ++i) {
    double share = remaining / (n - i);
    if (demands[i] >= share) {
      return share;
    }
    remaining -= demands[i];
  }
  return demands.empty() ? budget : demands.back();
}

} // anonymous namespace

void Controller::reset(uint64_t level, uint64_t budget) {
  m_level = level;
  m_budget = budget;
  m_slack_ticks = 0;
}

Controller::Result Controller::update(uint64_t budget,
                                      const ControllerConfig& config,
                                      const std::vector<DemandInput>& inputs) {
  Result result;
  const double floor = std::max<uint64_t>(1, config.floor);
  if (m_level != 0 && m_budget != 0 && budget != 0 && budget != m_budget) {
    // keep the members' shares when the budget changes, instead of probing
    // a raised budget up 25% a tick
    double scaled = static_cast<double>(m_level) * budget / m_budget;
    m_level = static_cast<uint64_t>(
      std::clamp<double>(std::round(scaled), 1, budget));
  }
  m_budget = budget;
  const bool relaxed = (m_level == 0);
  const double prev = relaxed ? budget : m_level;

  m_demands.clear();
  double sum = 0;
  double max_demand = 0;
  for (auto& input : inputs) {
    result.used += input.used;
    double demand = input.used;
    if (input.limited) {
      ++result.limited;
      // at least one more unit: below 1/growth the level would otherwise
      // round back to itself and never grow
      demand = std::max(
        std::max<double>(input.used, prev) * (1.0 + config.growth),
        prev + 1);
    }
    if (input.own_limit > 0) {
      demand = std::min<double>(demand, input.own_limit);
    }
    m_demands.push_back(demand);
    sum += demand;
    max_demand = std::max(max_demand, demand);
  }

  if (budget == 0) {
    reset(0);
    return result;
  }

  // a member still held by the cap has more demand than it reports, so
  // the cap is only dropped once nobody is held by it
  if (sum <= budget * (1.0 - config.headroom) && result.limited == 0) {
    ++m_slack_ticks;
  } else {
    m_slack_ticks = 0;
  }

  if (m_slack_ticks >= config.relax_ticks || (relaxed && sum <= budget)) {
    m_level = 0;
    return result;
  }

  double level;
  if (sum > budget) {
    level = water_fill(m_demands, budget);
  } else {
    // slack: never tighten, let capped members keep probing up
    level = std::min<double>(budget, std::max(prev, max_demand));
  }

  // the floor can hold the group above its budget, but no member goes
  // above the budget for it
  double member_floor = std::min<double>(floor, budget);
  result.oversubscribed = (sum > budget && level < member_floor);
  level = std::max(level, member_floor);

  m_level = static_cast<uint64_t>(level);
  result.level = m_level;
  return result;
}

} // namespace ceph::qos
