// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 smarttab

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <new>
#include <set>
#include <utility>
#include <vector>

#include "common/io_exerciser/EcIoSequence.h"
#include "common/io_exerciser/IoOp.h"
#include "common/io_exerciser/IoSequence.h"
#include "common/io_exerciser/ObjectModel.h"

using ceph::io_exerciser::EcIoSequence;
using ceph::io_exerciser::InjectWriteErrorOp;
using ceph::io_exerciser::IoOp;
using ceph::io_exerciser::IoSequence;
using ceph::io_exerciser::ObjectModel;
using ceph::io_exerciser::OpType;
using ceph::io_exerciser::ReadInjectSequence;
using ceph::io_exerciser::Seq15;
using ceph::io_exerciser::Sequence;

namespace ceph::io_exerciser {
static void PrintTo(OpType op, std::ostream* os) {
  *os << fmt::format("{}", op);
}
}  // namespace ceph::io_exerciser

static std::vector<Sequence> supported_sequences() {
  std::vector<Sequence> sequences;
  for (Sequence s = Sequence::SEQUENCE_BEGIN; s != Sequence::SEQUENCE_END;
       s = IoSequence::generate_sequence(s, {1, 32}, 1, false)
               ->getNextSupportedSequenceId()) {
    sequences.push_back(s);
  }
  return sequences;
}

// Returns the op types of a whole run. The step cap makes a sequence that
// never reaches Done fail with its name instead of hanging until the ctest
// timeout; the longest sequence here takes about 30,000 steps.
static std::vector<OpType> run_sequence(IoSequence& sequence) {
  std::vector<OpType> ops;
  for (auto op = sequence.next(); op->getOpType() != OpType::Done;
       op = sequence.next()) {
    ops.push_back(op->getOpType());
    if (ops.size() >= 1000000) {
      ADD_FAILURE() << sequence.get_name_with_seqseed() << " did not finish";
      break;
    }
  }
  return ops;
}

static std::vector<OpType> run_sequence(Sequence seq, int seed,
                                        bool check_consistency) {
  auto sequence = IoSequence::generate_sequence(seq, {1, 32}, seed,
                                                check_consistency);
  if (!sequence) {
    ADD_FAILURE() << seq << " not generated";
    return {};
  }
  return run_sequence(*sequence);
}

// The id of a sequence says which one runs next. With --testrecovery the tool
// goes through all of them, so each must exist and have its own id.
TEST(IoSequence, EcSequencesHaveTheirOwnId) {
  for (int s = static_cast<int>(Sequence::SEQUENCE_BEGIN);
       s < static_cast<int>(Sequence::SEQUENCE_END); s++) {
    const Sequence seq = static_cast<Sequence>(s);
    auto sequence = EcIoSequence::generate_sequence(
        seq, {1, 32}, std::make_pair(2, 2), std::nullopt, 1, false, true);
    ASSERT_TRUE(sequence) << seq;
    EXPECT_EQ(sequence->get_id(), seq);
    EXPECT_EQ(static_cast<int>(sequence->getNextSupportedSequenceId()), s + 1);
  }
}

// The consistency check reads all shards, so no read error may be active then.
// All other ops of an object, before and after a check, run with the error.
TEST(IoSequence, NoReadErrorDuringConsistencyCheck) {
  int sequences = 0;
  for (int s = static_cast<int>(Sequence::SEQUENCE_BEGIN);
       s < static_cast<int>(Sequence::SEQUENCE_END); s++) {
    const Sequence seq = static_cast<Sequence>(s);
    // The seed decides on the type of the error
    for (int seed = 1; seed <= 6; seed++) {
      auto sequence = EcIoSequence::generate_sequence(
          seq, {1, 32}, std::make_pair(2, 2), std::nullopt, seed, true, true);
      ASSERT_TRUE(sequence) << seq;
      if (!dynamic_cast<ReadInjectSequence*>(sequence.get())) {
        break;
      }
      sequences += seed == 1;
      auto ops = run_sequence(*sequence);
      // Of the object that the ops go to and of the one that Swap changes to
      bool injected = false;
      bool other_injected = false;
      int checks = 0;
      for (size_t step = 0; step < ops.size(); step++) {
        SCOPED_TRACE(testing::Message()
                     << seq << " seed " << seed << " step " << step << " "
                     << fmt::format("{}", ops[step]));
        switch (ops[step]) {
          case OpType::InjectReadError:
            ASSERT_FALSE(injected);
            injected = true;
            break;
          case OpType::ClearReadErrorInject:
            ASSERT_TRUE(injected);
            injected = false;
            break;
          case OpType::Consistency:
            ASSERT_FALSE(injected);
            checks++;
            break;
          case OpType::Create:
          case OpType::Remove:
            ASSERT_FALSE(injected);
            break;
          case OpType::Swap:
            std::swap(injected, other_injected);
            break;
          case OpType::Barrier:
            break;
          default:
            ASSERT_TRUE(injected);
            break;
        }
      }
      EXPECT_GT(checks, 0) << seq << " seed " << seed;
    }
  }
  EXPECT_GT(sequences, 0);
}

// A write has to fail while a write error is active, so the shard with the
// error must be one that gets every write. With partial writes that is the
// parity only. The primary never gets an error.
TEST(IoSequence, WriteErrorOnShardThatGetsEveryWrite) {
  const int k = 4;
  const int m = 2;
  for (bool partial_writes : {false, true}) {
    int sequences = 0;
    for (int s = static_cast<int>(Sequence::SEQUENCE_BEGIN);
         s < static_cast<int>(Sequence::SEQUENCE_END); s++) {
      const Sequence seq = static_cast<Sequence>(s);
      std::set<int> shards;
      for (int i = 1; i <= 100; i++) {
        // Seeds far from each other: std::default_random_engine begins with a
        // small number for each small seed
        const int seed = i * 20000003;
        auto sequence = EcIoSequence::generate_sequence(
            seq, {1, 32}, std::make_pair(k, m), std::nullopt, seed, false,
            partial_writes);
        ASSERT_TRUE(sequence) << seq;
        if (dynamic_cast<ReadInjectSequence*>(sequence.get())) {
          break;
        }
        std::unique_ptr<IoOp> op;
        do {
          op = sequence->next();
          ASSERT_NE(op->getOpType(), OpType::Done) << seq;
        } while (op->getOpType() != OpType::InjectWriteError);
        shards.insert(static_cast<InjectWriteErrorOp&>(*op).shard);
      }
      if (shards.empty()) {
        continue;
      }
      sequences++;
      const std::set<int> expected =
          partial_writes ? std::set<int>{4, 5} : std::set<int>{1, 2, 3, 4, 5};
      EXPECT_EQ(shards, expected) << seq << " partial " << partial_writes;
    }
    EXPECT_GT(sequences, 0);
  }
}

// A sequence asked not to check consistency must never issue a Consistency
// op: RadosIo has no consistency checker for a replicated pool.
TEST(IoSequence, NoConsistencyOpsUnlessRequested) {
  for (Sequence seq : supported_sequences()) {
    for (int seed = 1; seed <= 3; seed++) {
      auto ops = run_sequence(seq, seed, false);
      for (size_t step = 0; step < ops.size(); step++) {
        EXPECT_NE(ops[step], OpType::Consistency)
            << seq << " seed " << seed << " step " << step;
      }
    }
  }
}

TEST(IoSequence, Seq16ChecksConsistencyWhenRequested) {
  auto ops = run_sequence(Sequence::SEQUENCE_SEQ16, 1, true);
  EXPECT_GT(std::count(ops.begin(), ops.end(), OpType::Consistency), 0);
}

// A sequence must not depend on what the memory it is constructed in held:
// build Seq15 in zeroed memory and in memory full of 5 (Seq15's
// SWAP_TO_PRIMARY stage) and expect the same ops.
TEST(IoSequence, Seq15IgnoresPriorMemoryContents) {
  alignas(Seq15) uint32_t zeroed[sizeof(Seq15) / sizeof(uint32_t) + 1] = {};
  alignas(Seq15) uint32_t filled[sizeof(Seq15) / sizeof(uint32_t) + 1];
  for (auto& word : filled) {
    word = 5;
  }
  auto* a = new (zeroed) Seq15({1, 32}, 1, false);
  auto* b = new (filled) Seq15({1, 32}, 1, false);
  auto a_ops = run_sequence(*a);
  auto b_ops = run_sequence(*b);
  a->~Seq15();
  b->~Seq15();
  EXPECT_EQ(a_ops, b_ops);
}

// What the OSD does with a zero depends on where the object ends
TEST(ObjectModel, Zero) {
  ObjectModel model("primary", "secondary", 4096, 1);
  auto apply = [&model](std::unique_ptr<ceph::io_exerciser::IoOp> op) {
    model.applyIoOp(*op);
    model.applyIoOp(*ceph::io_exerciser::BarrierOp::generate());
  };
  apply(ceph::io_exerciser::CreateOp::generate(6));
  const int first = model.get_seed(0);
  const int last = model.get_seed(5);

  apply(ceph::io_exerciser::ZeroOp::generate(1, 2));
  EXPECT_EQ(model.get_size(), 6u);
  EXPECT_EQ(model.get_seed(0), first);
  EXPECT_EQ(model.get_seed(1), 0);
  EXPECT_EQ(model.get_seed(2), 0);
  EXPECT_NE(model.get_seed(3), 0);
  EXPECT_EQ(model.get_seed(5), last);

  // Past the end: nothing happens
  apply(ceph::io_exerciser::ZeroOp::generate(6, 1));
  EXPECT_EQ(model.get_size(), 6u);

  // Up to the end: a truncate
  apply(ceph::io_exerciser::ZeroOp::generate(4, 2));
  EXPECT_EQ(model.get_size(), 4u);

  // The write after the zero starts past the new end: zeros in between
  apply(ceph::io_exerciser::ZeroWriteOp::generate(1, 9, 3, 1));
  EXPECT_EQ(model.get_size(), 4u);
  EXPECT_EQ(model.get_seed(0), first);
  EXPECT_EQ(model.get_seed(2), 0);
  EXPECT_NE(model.get_seed(3), 0);
}

// ObjectModel only stops a read overlapping an in-flight Write, so a
// sequence must issue a barrier between an op that rewrites a whole object
// (copy, truncate, create, remove) and the next read of that object.
// Without it a balanced read can reach a replica before that op does and
// return the old object.
TEST(IoSequence, NoReadWhileWholeObjectWriteInFlight) {
  for (Sequence seq : supported_sequences()) {
    for (int seed = 1; seed <= 3; seed++) {
      auto ops = run_sequence(seq, seed, false);
      int primary = 0;
      bool in_flight[2] = {false, false};
      for (size_t step = 0; step < ops.size(); step++) {
        switch (ops[step]) {
          case OpType::Barrier:
            in_flight[0] = in_flight[1] = false;
            break;
          case OpType::Swap:
            primary = 1 - primary;
            break;
          case OpType::Copy:
            in_flight[1 - primary] = true;
            break;
          case OpType::Create:
          case OpType::Remove:
          case OpType::Truncate:
          case OpType::TruncateWrite:
          case OpType::TruncateWrite2:
          case OpType::TruncateWrite3:
          case OpType::WriteTruncate:
          case OpType::WriteTruncate2:
          case OpType::FailedWriteTruncate:
          case OpType::FailedWriteTruncate2:
          case OpType::Zero:
          case OpType::ZeroWrite:
          case OpType::WriteSame:
          case OpType::WriteFull:
          case OpType::CmpExtWrite:
          case OpType::FailedZero:
          case OpType::FailedZeroWrite:
          case OpType::FailedWriteSame:
          case OpType::FailedWriteFull:
          case OpType::FailedCmpExtWrite:
            in_flight[primary] = true;
            break;
          case OpType::Read:
          case OpType::Read2:
          case OpType::Read3:
          case OpType::SparseRead:
          case OpType::ReadAll:
          case OpType::Consistency:
            EXPECT_FALSE(in_flight[primary])
                << seq << " seed " << seed << " step " << step;
            break;
          case OpType::Done:
          case OpType::Write:
          case OpType::Write2:
          case OpType::Write3:
          case OpType::Append:
          case OpType::FailedWrite:
          case OpType::FailedWrite2:
          case OpType::FailedWrite3:
          case OpType::InjectReadError:
          case OpType::InjectWriteError:
          case OpType::ClearReadErrorInject:
          case OpType::ClearWriteErrorInject:
            break;
        }
      }
    }
  }
}
