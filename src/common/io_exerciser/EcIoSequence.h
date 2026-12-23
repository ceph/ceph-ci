#pragma once

#include <list>

#include "IoSequence.h"

namespace ceph {
namespace io_exerciser {
class EcIoSequence : public IoSequence {
 public:
  virtual bool is_supported(Sequence sequence) const override;
  // partial_writes: the pool sends a write only to the shards that it changes,
  // as with EC optimizations
  static std::unique_ptr<IoSequence> generate_sequence(
      Sequence s, std::pair<int, int> obj_size_range,
      std::optional<std::pair<int, int>> km,
      std::optional<std::pair<std::string_view, std::string_view>>
          mappinglayers,
      int seed,
      bool check_consistency,
      bool partial_writes);

 protected:
  bool setup_inject;
  bool clear_inject;
  std::optional<uint64_t> shard_to_inject;
  InjectOpType inject_op_type;

  EcIoSequence(std::pair<int, int> obj_size_range, int seed, bool check_consistency);

  // Writes cannot be sent to injected on shard zero, so selections seperated
  // out
  void select_random_data_shard_to_inject_read_error(
      std::optional<std::pair<int, int>> km,
      std::optional<std::pair<std::string_view, std::string_view>>
          mappinglayers);
  void select_random_data_shard_to_inject_write_error(
      std::optional<std::pair<int, int>> km,
      std::optional<std::pair<std::string_view, std::string_view>>
          mappinglayers);
  void select_random_shard_to_inject_read_error(
      std::optional<std::pair<int, int>> km,
      std::optional<std::pair<std::string_view, std::string_view>>
          mappinglayers);
  void select_random_shard_to_inject_write_error(
      std::optional<std::pair<int, int>> km,
      std::optional<std::pair<std::string_view, std::string_view>>
          mappinglayers,
      bool partial_writes);
  void generate_random_read_inject_type();
  void generate_random_write_inject_type();
};

class ReadInjectSequence : public EcIoSequence {
 public:
  ReadInjectSequence(
      std::pair<int, int> obj_size_range, int seed, Sequence s,
      std::optional<std::pair<int, int>> km,
      std::optional<std::pair<std::string_view, std::string_view>>
          mappinglayers,
      bool check_consistency);

  Sequence get_id() const override;
  std::string get_name() const override;
  virtual std::unique_ptr<IoOp> next() override;
  std::unique_ptr<IoOp> _next() override;

 private:
  std::unique_ptr<IoSequence> child_sequence;
  std::list<std::unique_ptr<IoOp>> next_ops;

  std::unique_ptr<IoOp> generate_inject() const;
  std::unique_ptr<IoOp> generate_clear_inject() const;
};

class Seq10 : public EcIoSequence {
 public:
  Seq10(std::pair<int, int> obj_size_range, int seed,
        std::optional<std::pair<int, int>> km,
        std::optional<std::pair<std::string_view, std::string_view>>
            mappinglayers,
        bool check_consistency, bool partial_writes);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  uint64_t offset;
  uint64_t length;

  bool inject_error_done;
  bool failed_write_done;
  bool read_done;
  bool clear_inject_done;
  bool successful_write_done;
  bool test_all_lengths;
  bool test_all_sizes;
};

// Seq19: for each WriteTruncate/WriteTruncate2 case, first injects a write
// error and issues a FailedWriteTruncate/FailedWriteTruncate2, reading the
// object to ensure it rolled back. Then clears the injection and issues the
// same operation successfully, reading the object to ensure it was applied.
class Seq19 : public EcIoSequence {
 public:
  Seq19(std::pair<int, int> obj_size_range, int seed,
        std::optional<std::pair<int, int>> km,
        std::optional<std::pair<std::string_view, std::string_view>>
            mappinglayers,
        bool check_consistency, bool partial_writes);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  enum class Stage {
    INJECT_ERROR,
    FAILED_WRITE_TRUNCATE,
    READ_AFTER_FAILURE,
    CLEAR_INJECT,
    WRITE_TRUNCATE,
    READ_AFTER_SUCCESS,
    RESET
  };

  std::vector<WriteTruncateCase> cases;
  size_t case_idx;
  Stage stage;
};

// Seq25: the failed write and roll back of Seq19, for the writes of the
// sequences 20 to 24
class Seq25 : public EcIoSequence {
 public:
  Seq25(std::pair<int, int> obj_size_range, int seed,
        std::optional<std::pair<int, int>> km,
        std::optional<std::pair<std::string_view, std::string_view>>
            mappinglayers,
        bool check_consistency, bool partial_writes);

  Sequence get_id() const override;
  std::string get_name() const override;
  std::unique_ptr<IoOp> _next() override;

 private:
  enum class Stage {
    INJECT_ERROR,
    FAILED_WRITE,
    READ_AFTER_FAILURE,
    CLEAR_INJECT,
    WRITE,
    READ_AFTER_SUCCESS,
    RESET
  };

  // The same write twice: once to fail and once to succeed
  struct Case {
    std::unique_ptr<IoOp> failed_write;
    std::unique_ptr<IoOp> write;
  };

  template <typename FailedOp, typename Op, typename... Args>
  void add_case(Args... args) {
    cases.push_back({FailedOp::generate(args...), Op::generate(args...)});
  }

  std::vector<Case> cases;
  size_t case_idx = 0;
  Stage stage = Stage::INJECT_ERROR;
};
}  // namespace io_exerciser
}  // namespace ceph