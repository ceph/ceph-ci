// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: decides whether the replies to a burst of
 * concurrent ops on one object can be right.
 *
 * Replies carry the user_version of the object, so the state most ops saw is
 * known exactly. What is left is to find the write that made each version, and
 * to place the few replies that have no version (failed guards in a read, and
 * resent writes that changed nothing) somewhere real time allows.
 *
 * What a class method did can depend on when it ran, and that is only known to
 * be between the request and the reply. If the replies do not fit, other times
 * are tried.
 */

#pragma once

#include <deque>
#include <functional>
#include <iosfwd>
#include <optional>
#include <set>

#include "Model.h"

namespace client_ops {

/// One op that was sent, and its reply
struct Record {
  std::string shape;
  int client = 0;
  std::vector<OSDOp> ops;
  OpEnv env;
  bool may_write = false;
  bool full_try = false;
  bool passes_full = false;     ///< or forced: its client sends it to a full pool, too
  bool copy = false;            ///< has a COPY_FROM: its version is that of the source
  bool any_replica = false;     ///< not only the primary may answer it
  bool rwordered = false;       ///< a read that waits for the writes before it

  ceph_tid_t tid = 0;
  uint64_t start = 0;           ///< from one counter for all ops
  uint64_t end = 0;
  ceph::real_time start_time;
  ceph::real_time end_time;

  int rc = 0;
  uint64_t version = 0;
  std::vector<int> rvals;
  std::vector<bufferlist> outs;
  /// The client was blocklisted: the op may or may not have been applied
  bool unknown = false;
  /// Sent when the OSD had to know that already, so it was not applied
  bool refused = false;

  bool head_read() const { return env.snap == CEPH_NOSNAP; }
  /// Its client sent both, and the OSD keeps their order. When the pool is full
  /// the client holds back those that do not pass a full pool, and only those.
  bool in_order_with(const Record& o) const {
    return client == o.client && (may_write || rwordered) &&
      (o.may_write || o.rwordered) && passes_full == o.passes_full;
  }
  /// It took effect before the other one did, whatever the replies say
  bool before(const Record& o) const {
    return end < o.start || (start < o.start && in_order_with(o));
  }
};
std::ostream& operator<<(std::ostream& out, const Record& r);

/// The clocks of the hosts have to be this close
constexpr std::chrono::milliseconds clock_skew{300};

class Checker {
public:
  /// base is the state before the burst; records in the order they were sent
  Checker(const World& base, const std::vector<Record>& records);

  /// The state after the burst, or nothing if no order explains the replies.
  /// With accept, only a state for which it returns an empty string.
  using Accept = std::function<std::string(const World&)>;
  std::optional<World> check(const Accept& accept = {});

  /// All states of the burst. [0] is the one before it
  const std::deque<World>& history() const { return states; }
  /// The record that made each of them; -1 for the first
  const std::vector<int>& makers() const { return made_by; }

  /// Why check() returned nothing
  std::string explain() const;
  /// It returned nothing because there are too many orders to try all of them:
  /// the replies may be right
  bool undecided() const { return gave_up; }
  /// How many times it may run the model, or place an op, in one search
  int patience = 50000;
  /// To find out whether replies would be right with worse clocks
  std::chrono::milliseconds skew = clock_skew;

  /// Stats: how many replies had no version to place them by
  int placed_by_result = 0;
  /// Ops that a pool without space refused, and nothing else would have
  int no_space = 0;

  /// The replies fit another state as well. Only an audit can tell whether a
  /// write of a blocklisted client got in, when one ran that asked for the time,
  /// whether the last clone was gone when one made the object again, or which
  /// was first of a copy and the write of another client.
  bool open() const { return has_unknown || timed || trimming || raced; }

private:
  using Time = ceph::real_time;
  const World& base;
  const std::vector<Record>& records;
  Accept accept;
  struct Window { Time from, to; };
  std::vector<Window> windows;           ///< when each record can have run

  std::deque<World> states;              ///< [0] is base; solve() keeps references
  std::vector<int> made_by;              ///< record that made states[i]; -1
  std::vector<int> placed;               ///< state each record saw or made
  std::vector<int> settled;              ///< with so many states a reply was right
  std::set<uint64_t> reported;           ///< versions in the replies
  bool has_unknown = false;
  bool timed = false;
  bool trimming = false;
  bool raced = false;                    ///< a copy, with other writes
  std::string best_reason;
  int best_depth = -1;
  int steps = 0;
  int max_steps = 0;
  bool gave_up = false;

  /// What the OSD may have told a class method
  struct Chance {
    Time now;
    std::optional<uint64_t> cls_version;        ///< else the likely one
    bool trimmed = false;               ///< the last clone had gone
    uint64_t random = 0;                ///< other random numbers
  };
  // A write that asks for the time is taken to have run at the first of its
  // chances that explains its own reply. This many may have had another one.
  bool latest_first = false;
  int changes_left = 0;

  struct Match {
    bool ok = false;
    bool modified = false;
    bool used_clock = false;
    bool used_version = false;
    bool random_name = false;
    bool no_space = false;
    size_t outline = 0;         ///< with the clock: the same if the result looks the same
    std::string why;
  };
  std::deque<std::map<int, Match>> seen_by;     ///< of each state, by record
  Match match(int record, const World& state, const Chance& chance,
              uint64_t version, World *out, Learned& learned);
  Match match_reader(int record, const World& state, Learned& learned);
  std::vector<Time> times(int record, const World& state, bool latest_first) const;
  std::vector<Time> between(int record, const World& state, const Chance& chance,
                            uint64_t version, std::vector<Time> tried);
  bool apply(int record, uint64_t version, Chance chance, Match *match);
  void undo();
  bool solve(std::vector<int> writers, std::vector<int> unknown,
             std::vector<int> copies);
  bool read_back(World& state, Learned& learned);
  struct Range { int from, to; };        ///< of states
  bool made(int record) const {
    const int s = placed[record];
    return s >= 0 && s < int(made_by.size()) && made_by[s] == record;
  }
  Range range(int record, bool writes_only) const;
  int find_state(int record, Range in, bool *full);
  bool may_go_on(const std::vector<int>& writers, const std::vector<int>& copies);
  bool place_readers();
  bool is_guess(int state) const {
    return made_by[state] >= 0 && records[made_by[state]].unknown &&
      !reported.count(states[state].version);
  }
  /// Its reply says which version of the object it was judged on
  static bool pinned(const Record& r);
  std::vector<int> pinned_to(const Record& r) const;
  World result() const;
  template <typename... T>
  void fail(const T&... why);
};

/// All there is in an object or a clone, read while nothing else ran
struct ObjContent {
  int rc = 0;                           ///< -ENOENT, or 0
  uint64_t size = 0;
  utime_t mtime;
  std::map<std::string, bufferlist> xattrs;
  bufferlist data;
  bufferlist omap_header;
  std::map<std::string, bufferlist> omap;
  uint64_t version = 0;
};
struct AuditOptions {
  bool mtime = true;
  bool omap = true;
};
/// Compare with the model: an empty string if all is well. What the model made
/// up is added to learned, and must be the same everywhere.
std::string compare(const Obj& model, const ObjContent& real,
                    const AuditOptions& options, const Slack& slack,
                    Learned& learned);
/// Put the real bytes in the place of all that the model made up
void adopt(Obj& model, const ObjContent& real, const AuditOptions& options);

/// What the OSDs have of an object while nothing else runs
struct Audit {
  Record snaps;                         ///< a LIST_SNAPS
  std::map<snapid_t, ObjContent> content;       ///< of the head, and at snapshots
  AuditOptions options;

  /// An empty string if it is what the model has
  std::string compare(const World& model) const;
  void adopt(World& model) const;
};

} // namespace client_ops
