// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 smarttab

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>
#include <set>
#include <utility>
#include <vector>

#include "common/io_exerciser/DataGenerator.h"
#include "common/io_exerciser/EcIoSequence.h"
#include "common/io_exerciser/IoOp.h"
#include "common/io_exerciser/IoSequence.h"
#include "common/io_exerciser/ObjectModel.h"

using ceph::io_exerciser::EcIoSequence;
using ceph::io_exerciser::InjectReadErrorOp;
using ceph::io_exerciser::InjectWriteErrorOp;
using ceph::io_exerciser::IoOp;
using ceph::io_exerciser::IoSequence;
using ceph::io_exerciser::ObjectModel;
using ceph::io_exerciser::OpType;
using ceph::io_exerciser::ReadInjectSequence;
using ceph::io_exerciser::Seq10;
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

// A read error has to last until it is cleared. The OSD takes the duration as
// an int64_t, and an error whose duration is not positive ends after one use.
TEST(IoSequence, ReadErrorLastsUntilItIsCleared) {
  int sequences = 0;
  for (int s = static_cast<int>(Sequence::SEQUENCE_BEGIN);
       s < static_cast<int>(Sequence::SEQUENCE_END); s++) {
    const Sequence seq = static_cast<Sequence>(s);
    // The seed decides on the type of the error
    for (int seed = 1; seed <= 6; seed++) {
      auto sequence = EcIoSequence::generate_sequence(
          seq, {1, 32}, std::make_pair(2, 2), std::nullopt, seed, false,
          true);
      ASSERT_TRUE(sequence) << seq;
      if (!dynamic_cast<ReadInjectSequence*>(sequence.get())) {
        break;
      }
      sequences += seed == 1;
      std::unique_ptr<IoOp> op;
      do {
        op = sequence->next();
        ASSERT_NE(op->getOpType(), OpType::Done) << seq;
      } while (op->getOpType() != OpType::InjectReadError);
      const auto& duration = static_cast<InjectReadErrorOp&>(*op).duration;
      ASSERT_TRUE(duration) << seq;
      EXPECT_EQ(static_cast<int64_t>(*duration),
                std::numeric_limits<int64_t>::max())
          << seq << " seed " << seed;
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

// A read that returns less than was asked for must fail the check. The memory
// after the buffer can hold just what the model expects, above all zeros.
TEST(DataGenerator, ShortReadIsAMiscompare) {
  using namespace ceph::io_exerciser;
  constexpr unsigned block_size = 4096;
  ObjectModel model("primary", "secondary", block_size, 1);
  model.applyIoOp(*CreateOp::generate(4));
  model.applyIoOp(*BarrierOp::generate());
  // Adds two blocks of zeros
  model.applyIoOp(*TruncateOp::generate(6));
  auto generator = data_generation::DataGenerator::create_generator(
      data_generation::GenerationType::HeaderedSeededRandom, model);

  const std::string data = generator->generate_data(0, 6).to_str();
  ASSERT_EQ(data.size(), 6 * block_size);
  const ceph::bufferptr object(data.data(), data.size());
  auto check_read_of = [&](unsigned length) {
    ceph::bufferlist bl;
    bl.append(ceph::bufferptr(object, 0, length));
    return generator->validate(bl, 0, 6, "pool", Sequence::SEQUENCE_END, -1);
  };
  EXPECT_TRUE(check_read_of(6 * block_size));
  EXPECT_FALSE(check_read_of(5 * block_size));
  EXPECT_FALSE(check_read_of(4 * block_size + 100));
  EXPECT_FALSE(check_read_of(4 * block_size - 100));
  EXPECT_FALSE(check_read_of(0));
}

// A write that should fail must send other data than the object has, or the
// read after it cannot see whether the write was rolled back. The model still
// expects the old data.
TEST(ObjectModel, FailedWriteSendsNewData) {
  using namespace ceph::io_exerciser;
  constexpr uint64_t size = 8;
  ObjectModel model("primary", "secondary", 4096, 1);
  model.applyIoOp(*CreateOp::generate(size));
  model.applyIoOp(*BarrierOp::generate());
  auto get_seeds = [&model] {
    std::vector<int> seeds;
    for (uint64_t block = 0; block < size; block++) {
      seeds.push_back(model.get_seed(block));
    }
    return seeds;
  };
  const std::vector<int> old_seeds = get_seeds();

  auto check = [&](std::unique_ptr<IoOp> op, std::vector<uint64_t> written) {
    SCOPED_TRACE(op->to_string(4096));
    model.applyIoOp(*op);
    const std::vector<int> sent_seeds = get_seeds();
    for (uint64_t block = 0; block < size; block++) {
      if (std::ranges::find(written, block) != written.end()) {
        EXPECT_NE(sent_seeds[block], old_seeds[block]) << "block " << block;
      } else {
        EXPECT_EQ(sent_seeds[block], old_seeds[block]) << "block " << block;
      }
    }
    model.applyIoOp(*BarrierOp::generate());
    EXPECT_EQ(get_seeds(), old_seeds);
  };
  check(SingleFailedWriteOp::generate(1, 2), {1, 2});
  check(DoubleFailedWriteOp::generate(0, 1, 4, 2), {0, 4, 5});
  check(TripleFailedWriteOp::generate(0, 1, 2, 1, 6, 2), {0, 2, 6, 7});
  check(SingleFailedWriteTruncateOp::generate(3, 2, 4), {3, 4});
  check(DoubleFailedWriteTruncateOp::generate(5, 3, 2, 10), {5, 6, 7});
}

// Seq10 built in zeroed memory and in memory full of 1 (true in every bool)
// must issue the same ops, clearing every write error it injects.
TEST(EcIoSequence, Seq10IgnoresPriorMemoryContents) {
  alignas(Seq10) uint32_t zeroed[sizeof(Seq10) / sizeof(uint32_t) + 1] = {};
  alignas(Seq10) uint32_t filled[sizeof(Seq10) / sizeof(uint32_t) + 1];
  for (auto& word : filled) {
    word = 0x01010101;
  }
  auto* a = new (zeroed) Seq10({1, 32}, 1, std::make_pair(2, 2), std::nullopt,
                               false, false);
  auto* b = new (filled) Seq10({1, 32}, 1, std::make_pair(2, 2), std::nullopt,
                               false, false);
  auto a_ops = run_sequence(*a);
  auto b_ops = run_sequence(*b);
  a->~Seq10();
  b->~Seq10();
  EXPECT_EQ(a_ops, b_ops);
  EXPECT_EQ(std::count(b_ops.begin(), b_ops.end(), OpType::InjectWriteError),
            std::count(b_ops.begin(), b_ops.end(),
                       OpType::ClearWriteErrorInject));
}
