// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <set>
#include <string>
#include <utility>
#include <vector>

#include "common/config_obs.h"
#include "crimson/common/config_proxy.h"

namespace crimson::common {

/**
 * Shard-local cache for a single configuration option backed by ConfigProxy.
 *
 * Registers as a ConfigProxy observer on the owning shard so reads avoid
 * per-op string lookups while still reflecting live configuration updates.
 */
template <typename ValueT>
class ConfigCacher final : public ceph::md_config_obs_impl<ConfigProxy> {
  ConfigProxy& conf;
  const std::string option_name;
  ValueT value_cache;
  bool registered = false;

  std::vector<std::string> get_tracked_keys() const noexcept override {
    return {option_name};
  }

  void handle_conf_change(const ConfigProxy& c,
                          const std::set<std::string>& changed) override {
    if (changed.contains(option_name)) {
      value_cache = c.template get_val<ValueT>(option_name);
    }
  }

public:
  ConfigCacher(ConfigProxy& conf, std::string option_name)
    : conf(conf),
      option_name(std::move(option_name)),
      value_cache(conf.template get_val<ValueT>(this->option_name)) {
    conf.add_observer(this);
    registered = true;
  }

  explicit ConfigCacher(std::string option_name)
    : ConfigCacher(local_conf(), std::move(option_name)) {}

  ConfigCacher(const ConfigCacher&) = delete;
  ConfigCacher& operator=(const ConfigCacher&) = delete;

  void stop() {
    if (registered) {
      conf.remove_observer(this);
      registered = false;
    }
  }

  ~ConfigCacher() override {
    stop();
  }

  const ValueT& operator*() const noexcept {
    return value_cache;
  }
};

} // namespace crimson::common
