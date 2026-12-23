// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <sstream>

#include "common/ostream_temp.h"

class LogChannel;

namespace crimson::osd {

/// Takes messages for the cluster log on any reactor, and passes them on to
/// PRIMARY_CORE, the only one that may use the LogChannel of the OSD.
class ClusterLog final : public OstreamTemp::OstreamTempSink {
public:
  static ClusterLog& get();

  /// nullptr drops the messages. Only to be called on PRIMARY_CORE.
  void set_channel(LogChannel *new_channel);

  void do_log(clog_type prio, std::stringstream& ss) final;

private:
  ClusterLog() = default;

  LogChannel *channel = nullptr;
};

} // namespace crimson::osd
