#include "RadosIo.h"

#include <fmt/format.h>
#include <json_spirit/json_spirit.h>

#include <algorithm>
#include <functional>
#include <optional>
#include <ranges>

#include "DataGenerator.h"
#include "IoOp.h"
#include "common/ceph_json.h"
#include "common/io_exerciser/IoSequence.h"
#include "common/json/OSDStructures.h"
#include "include/err.h"
#include "librados/librados_asio.h"

#include <boost/asio/io_context.hpp>

using RadosIo = ceph::io_exerciser::RadosIo;
using ConsistencyChecker = ceph::consistency::ConsistencyChecker;

using GenerationType = ceph::io_exerciser::data_generation::GenerationType;

namespace {
template <typename S>
int send_osd_command(int osd, S& s, librados::Rados& rados, const char* name,
                     ceph::buffer::list&& inbl, ceph::buffer::list* outbl,
                     Formatter* f) {
  encode_json(name, s, f);

  std::ostringstream oss;
  f->flush(oss);
  int rc = rados.osd_command(osd, oss.str(), std::move(inbl), outbl, nullptr);
  return rc;
}

template <typename S>
int send_mon_command(S& s, librados::Rados& rados, const char* name,
                     ceph::buffer::list&& inbl, ceph::buffer::list* outbl,
                     Formatter* f) {
  encode_json(name, s, f);

  std::ostringstream oss;
  f->flush(oss);
  int rc = rados.mon_command(oss.str(), std::move(inbl), outbl, nullptr);
  return rc;
}
}  // namespace

RadosIo::RadosIo(librados::Rados& rados, boost::asio::io_context& asio,
                 const std::string& pool, const std::string& primary_oid, const std::string& secondary_oid,
                 uint64_t block_size, int seed, int threads, ceph::mutex& lock,
                 ceph::condition_variable& cond, bool is_replicated_pool,
                 bool ec_optimizations, int balanced_read_percentage,
                 GenerationType data_generation_type, bool delete_objects)
    : Model(primary_oid, secondary_oid, block_size, delete_objects),
      rados(rados),
      asio(asio),
      om(std::make_unique<ObjectModel>(primary_oid, secondary_oid, block_size, seed, delete_objects)),
      db(data_generation::DataGenerator::create_generator(
          data_generation_type, *om)),
      pool(pool),
      threads(threads),
      lock(lock),
      cond(cond),
      outstanding_io(0),
      rng(seed),
      balanced_read_percentage(balanced_read_percentage) {
  int rc;
  rc = rados.ioctx_create(pool.c_str(), io);
  ceph_assert(rc == 0);
  io.set_no_version_on_read(true);
  if (!is_replicated_pool) {
    cc = std::make_unique<ConsistencyChecker>(rados, asio, pool);
  }
}

RadosIo::~RadosIo() {}

void RadosIo::set_sequence(std::shared_ptr<IoSequence> new_seq) {
  seq = std::move(new_seq);
}

ceph::io_exerciser::Sequence RadosIo::get_sequence_id() const {
  return seq ? seq->get_id() : Sequence::SEQUENCE_END;
}

int RadosIo::get_sequence_step() const {
  return seq ? seq->get_step() : -1;
}

void RadosIo::start_io() {
  std::lock_guard l(lock);
  outstanding_io++;
}

void RadosIo::finish_io() {
  std::lock_guard l(lock);
  ceph_assert(outstanding_io > 0);
  outstanding_io--;
  cond.notify_all();
}

void RadosIo::wait_for_io(int count) {
  std::unique_lock l(lock);
  while (outstanding_io > count) {
    cond.wait(l);
  }
}

template <int N>
RadosIo::AsyncOpInfo<N>::AsyncOpInfo(const std::array<uint64_t, N>& offset,
                                     const std::array<uint64_t, N>& length)
    : offset(offset), length(length) {}

bool RadosIo::readyForIoOp(IoOp& op) {
  ceph_assert(
      ceph_mutex_is_locked_by_me(lock));  // Must be called with lock held
  if (!om->readyForIoOp(op)) {
    return false;
  }

  switch (op.getOpType()) {
    case OpType::Done:
    case OpType::Barrier:
      return outstanding_io == 0;
    default:
      return outstanding_io < threads;
  }
}

void RadosIo::applyIoOp(IoOp& op) {
  // The compared data must be read and checked before the op changes the model
  bufferlist cmp_bl;
  if (op.getOpType() == OpType::CmpExtWrite) {
    CmpExtWriteOp& cmpWriteOp = static_cast<CmpExtWriteOp&>(op);
    cmp_bl = read_for_compare(cmpWriteOp.cmp_offset, cmpWriteOp.cmp_length);
  } else if (op.getOpType() == OpType::FailedCmpExtWrite) {
    FailedCmpExtWriteOp& cmpWriteOp = static_cast<FailedCmpExtWriteOp&>(op);
    cmp_bl = read_for_compare(cmpWriteOp.cmp_offset, cmpWriteOp.cmp_length);
  }

  om->applyIoOp(op);

  // If there are thread concurrent I/Os in flight then wait for
  // at least one I/O to complete
  wait_for_io(threads - 1);

  switch (op.getOpType()) {
    case OpType::Done:
      [[fallthrough]];
    case OpType::Barrier:
      // Wait for all outstanding I/O to complete
      wait_for_io(0);
      break;

    case OpType::Swap:
      swap_primary_secondary_oid();
      break;

    case OpType::Create: {
      start_io();
      uint64_t opSize = static_cast<CreateOp&>(op).size;
      std::shared_ptr<AsyncOpInfo<1>> op_info =
          std::make_shared<AsyncOpInfo<1>>(std::array<uint64_t, 1>{0},
                                           std::array<uint64_t, 1>{opSize});
      op_info->bufferlist[0] = db->generate_data(0, opSize);
      librados::ObjectWriteOperation wop;
      wop.write_full(op_info->bufferlist[0]);
      auto create_cb = [this](boost::system::error_code ec, version_t ver) {
        ceph_assert(ec == boost::system::errc::success);
        finish_io();
      };
      librados::async_operate(asio.get_executor(), io, primary_oid,
                              std::move(wop), 0, nullptr, create_cb);
      break;
    }

    case OpType::Truncate: {
      start_io();
      uint64_t opSize = static_cast<TruncateOp&>(op).size;
      auto op_info = std::make_shared<AsyncOpInfo<0>>();
      librados::ObjectWriteOperation wop;
      wop.truncate(opSize * block_size);
      auto truncate_cb = [this](boost::system::error_code ec, version_t ver) {
        ceph_assert(ec == boost::system::errc::success);
        finish_io();
      };
      librados::async_operate(asio.get_executor(), io, primary_oid, std::move(wop), 0,
                              nullptr, truncate_cb);
      break;
    }

    case OpType::Remove: {
      if (!delete_objects) {
        const std::string new_primary_oid = primary_oid_base + "_" + std::to_string(++num_objects);
        set_primary_oid(new_primary_oid);
        break;
      }
      start_io();
      auto op_info = std::make_shared<AsyncOpInfo<0>>();
      librados::ObjectWriteOperation wop;
      wop.remove();
      auto remove_cb = [this](boost::system::error_code ec, version_t ver) {
        ceph_assert(ec == boost::system::errc::success);
        finish_io();
      };
      librados::async_operate(asio.get_executor(), io, primary_oid,
                              std::move(wop), 0, nullptr, remove_cb);
      break;
    }

    case OpType::Consistency: {
      start_io();
      ceph_assert(cc);
      bool is_consistent =
        cc->single_read_and_check_consistency(primary_oid, block_size, 0, 0);
      if (!is_consistent) {
        std::stringstream strstream;
        cc->print_results(strstream);
        std::cerr << strstream.str() << std::endl;
      }
      ceph_assert(is_consistent);
      finish_io();
      break;
    }

    case OpType::Copy: {
      start_io();
      auto op_info = std::make_shared<AsyncOpInfo<0>>();
      librados::ObjectWriteOperation wop;
      // Version 0 copies the object whatever its version is. The last version
      // of io does not help: no read sets it to the version of the object.
      wop.copy_from(primary_oid.c_str(), io, 0, 0);
      auto write_cb = [this](boost::system::error_code ec, version_t ver) {
        ceph_assert(ec == boost::system::errc::success);
        finish_io();
      };
      librados::async_operate(asio.get_executor(), io, secondary_oid,
                              std::move(wop), 0, nullptr, write_cb);
      break;
    }

    case OpType::Read:
      [[fallthrough]];
    case OpType::Read2:
      [[fallthrough]];
    case OpType::Read3:
      [[fallthrough]];
    case OpType::SparseRead:
      [[fallthrough]];
    case OpType::Write:
      [[fallthrough]];
    case OpType::Write2:
      [[fallthrough]];
    case OpType::Write3:
      [[fallthrough]];
    case OpType::Append:
      [[fallthrough]];
    case OpType::FailedWrite:
      [[fallthrough]];
    case OpType::FailedWrite2:
      [[fallthrough]];
    case OpType::FailedWrite3:
      applyReadWriteOp(op);
      break;
    case OpType::TruncateWrite:
      [[fallthrough]];
    case OpType::TruncateWrite2:
      [[fallthrough]];
    case OpType::TruncateWrite3:
      applyTruncateWriteOp(op);
      break;
    case OpType::WriteTruncate:
      [[fallthrough]];
    case OpType::WriteTruncate2:
      [[fallthrough]];
    case OpType::FailedWriteTruncate:
      [[fallthrough]];
    case OpType::FailedWriteTruncate2:
      applyWriteTruncateOp(op);
      break;
    case OpType::ReadAll:
      applyReadAllOp(op);
      break;
    case OpType::Zero:
      [[fallthrough]];
    case OpType::ZeroWrite:
      [[fallthrough]];
    case OpType::WriteSame:
      [[fallthrough]];
    case OpType::WriteFull:
      [[fallthrough]];
    case OpType::CmpExtWrite:
      [[fallthrough]];
    case OpType::FailedZero:
      [[fallthrough]];
    case OpType::FailedZeroWrite:
      [[fallthrough]];
    case OpType::FailedWriteSame:
      [[fallthrough]];
    case OpType::FailedWriteFull:
      [[fallthrough]];
    case OpType::FailedCmpExtWrite:
      applyWholeObjectWriteOp(op, std::move(cmp_bl));
      break;
    case OpType::InjectReadError:
      [[fallthrough]];
    case OpType::InjectWriteError:
      [[fallthrough]];
    case OpType::ClearReadErrorInject:
      [[fallthrough]];
    case OpType::ClearWriteErrorInject:
      applyInjectOp(op);
      break;
    default:
      ceph_abort_msg("Unrecognised Op");
      break;
  }
}

void RadosIo::applyReadWriteOp(IoOp& op) {
  auto applyReadOp = [this]<OpType opType, int N>(
                         ReadWriteOp<opType, N> readOp) {
    auto op_info =
        std::make_shared<AsyncOpInfo<N>>(readOp.offset, readOp.length);

    librados::ObjectReadOperation rop;
    for (int i = 0; i < N; i++) {
      rop.read(readOp.offset[i] * block_size,
               readOp.length[i] * block_size, &op_info->bufferlist[i],
               nullptr);
    }
    // By the time that the read completes, the sequence can be some steps on
    auto read_cb = [this, op_info, seq_id = get_sequence_id(),
                    step = get_sequence_step()](boost::system::error_code ec,
                                                version_t ver, bufferlist bl) {
      ceph_assert(ec == boost::system::errc::success);
      for (int i = 0; i < N; i++) {
        ceph_assert(db->validate(op_info->bufferlist[i], op_info->offset[i],
                                 op_info->length[i], pool, seq_id, step));
      }
      finish_io();
    };

    int flags = 0;
    if (readOp.balanced_read.has_value()) {
      if (*readOp.balanced_read) {
        flags = librados::OPERATION_BALANCE_READS;
      }
      // Else: keep flags == 0
    } else {
      ceph_assert(balanced_read_percentage >= 0);
      ceph_assert(balanced_read_percentage <= 100);
      uint64_t range = 100;
      uint64_t rand_value = rng();
      int index = rand_value % range;
      if (index < balanced_read_percentage) {
        flags = librados::OPERATION_BALANCE_READS;
      }
    }
    librados::async_operate(asio.get_executor(), io, primary_oid,
                            std::move(rop), flags, nullptr, read_cb);
    num_io++;
  };

  auto applyWriteOp = [this]<OpType opType, int N>(
                          ReadWriteOp<opType, N> writeOp) {
    auto op_info =
        std::make_shared<AsyncOpInfo<N>>(writeOp.offset, writeOp.length);
    librados::ObjectWriteOperation wop;
    for (int i = 0; i < N; i++) {
      op_info->bufferlist[i] =
          db->generate_data(writeOp.offset[i], writeOp.length[i]);
      wop.write(writeOp.offset[i] * block_size,
                op_info->bufferlist[i]);
    }
    auto write_cb = [this](boost::system::error_code ec, version_t ver) {
      ceph_assert(ec == boost::system::errc::success);
      finish_io();
    };
    librados::async_operate(asio.get_executor(), io, primary_oid,
                            std::move(wop), 0, nullptr, write_cb);
    num_io++;
  };

  auto applyFailedWriteOp = [this]<OpType opType, int N>(
                                ReadWriteOp<opType, N> writeOp) {
    auto op_info =
        std::make_shared<AsyncOpInfo<N>>(writeOp.offset, writeOp.length);
    librados::ObjectWriteOperation wop;
    for (int i = 0; i < N; i++) {
      op_info->bufferlist[i] =
          db->generate_data(writeOp.offset[i], writeOp.length[i]);
      wop.write(writeOp.offset[i] * block_size,
                op_info->bufferlist[i]);
    }
    auto write_cb = [this, writeOp](boost::system::error_code ec,
                                    version_t ver) {
      ceph_assert(ec != boost::system::errc::success);
      finish_io();
    };
    librados::async_operate(asio.get_executor(), io, primary_oid,
                            std::move(wop), 0, nullptr, write_cb);
    num_io++;
  };

  switch (op.getOpType()) {
    case OpType::Read: {
      start_io();
      SingleReadOp& readOp = static_cast<SingleReadOp&>(op);
      applyReadOp(readOp);
      break;
    }
    case OpType::Read2: {
      start_io();
      DoubleReadOp& readOp = static_cast<DoubleReadOp&>(op);
      applyReadOp(readOp);
      break;
    }
    case OpType::Read3: {
      start_io();
      TripleReadOp& readOp = static_cast<TripleReadOp&>(op);
      applyReadOp(readOp);
      break;
    }
    case OpType::SparseRead: {
      // Issues CEPH_OSD_OP_SPARSE_READ — the only client op that routes to
      // PrimaryLogPG::do_sparse_read(). Used to exercise the rep_repair path.
      start_io();
      SingleSparseReadOp& sparseOp = static_cast<SingleSparseReadOp&>(op);
      auto op_info = std::make_shared<AsyncOpInfo<1>>(sparseOp.offset,
                                                      sparseOp.length);
      librados::ObjectReadOperation rop;
      auto extents = std::make_shared<std::map<uint64_t, uint64_t>>();
      rop.sparse_read(sparseOp.offset[0] * block_size,
                      sparseOp.length[0] * block_size,
                      extents.get(),
                      &op_info->bufferlist[0],
                      nullptr);
      int flags = 0;
      if (sparseOp.balanced_read.has_value() && *sparseOp.balanced_read) {
        flags = librados::OPERATION_BALANCE_READS;
      } else if (!sparseOp.balanced_read.has_value()) {
        // Honour balanced_read_percentage just like normal reads
        uint64_t rand_value = rng();
        if ((int)(rand_value % 100) < balanced_read_percentage) {
          flags = librados::OPERATION_BALANCE_READS;
        }
      }
      auto sparse_read_cb = [this, extents, op_info](boost::system::error_code ec,
                                                     version_t ver, bufferlist bl) {
        // The call must succeed (or return EIO/EAGAIN after fix).
        // A crash on the OSD side would be visible as a connection error.
        ceph_assert(ec == boost::system::errc::success ||
                    ec == boost::system::errc::io_error ||
                    ec.value() == EAGAIN);
        finish_io();
      };
      librados::async_operate(asio.get_executor(), io, primary_oid,
                              std::move(rop), flags, nullptr, sparse_read_cb);
      num_io++;
      break;
    }
    case OpType::Write: {
      start_io();
      SingleWriteOp& writeOp = static_cast<SingleWriteOp&>(op);
      applyWriteOp(writeOp);
      break;
    }
    case OpType::Write2: {
      start_io();
      DoubleWriteOp& writeOp = static_cast<DoubleWriteOp&>(op);
      applyWriteOp(writeOp);
      break;
    }
    case OpType::Write3: {
      start_io();
      TripleWriteOp& writeOp = static_cast<TripleWriteOp&>(op);
      applyWriteOp(writeOp);
      break;
    }

    case OpType::Append: {
      start_io();
      SingleAppendOp& appendOp = static_cast<SingleAppendOp&>(op);
      applyWriteOp(appendOp);
      break;
    }

    case OpType::FailedWrite: {
      start_io();
      SingleFailedWriteOp& writeOp = static_cast<SingleFailedWriteOp&>(op);
      applyFailedWriteOp(writeOp);
      break;
    }
    case OpType::FailedWrite2: {
      start_io();
      DoubleFailedWriteOp& writeOp = static_cast<DoubleFailedWriteOp&>(op);
      applyFailedWriteOp(writeOp);
      break;
    }
    case OpType::FailedWrite3: {
      start_io();
      TripleFailedWriteOp& writeOp = static_cast<TripleFailedWriteOp&>(op);
      applyFailedWriteOp(writeOp);
      break;
    }

    default:
      ceph_abort_msg(
          fmt::format("Unsupported Read/Write operation ({})", op.getOpType()));
      break;
  }
}

void RadosIo::applyTruncateWriteOp(IoOp& op) {
  auto applyTruncateWriteOp = [this]<OpType opType, int N>(
                                  TruncateWriteOp<opType, N> truncWriteOp) {
    auto op_info =
        std::make_shared<AsyncOpInfo<N>>(truncWriteOp.offset, truncWriteOp.length);
    librados::ObjectWriteOperation wop;
    
    // First, add the truncate operation
    wop.truncate(truncWriteOp.size * block_size);
    
    // Then, add the write operations
    for (int i = 0; i < N; i++) {
      op_info->bufferlist[i] =
          db->generate_data(truncWriteOp.offset[i], truncWriteOp.length[i]);
      wop.write(truncWriteOp.offset[i] * block_size,
                op_info->bufferlist[i]);
    }
    
    auto write_cb = [this](boost::system::error_code ec, version_t ver) {
      ceph_assert(ec == boost::system::errc::success);
      finish_io();
    };
    librados::async_operate(asio.get_executor(), io, primary_oid,
                            std::move(wop), 0, nullptr, write_cb);
    num_io++;
  };

  switch (op.getOpType()) {
    case OpType::TruncateWrite: {
      start_io();
      SingleTruncateWriteOp& truncWriteOp = static_cast<SingleTruncateWriteOp&>(op);
      applyTruncateWriteOp(truncWriteOp);
      break;
    }
    case OpType::TruncateWrite2: {
      start_io();
      DoubleTruncateWriteOp& truncWriteOp = static_cast<DoubleTruncateWriteOp&>(op);
      applyTruncateWriteOp(truncWriteOp);
      break;
    }
    case OpType::TruncateWrite3: {
      start_io();
      TripleTruncateWriteOp& truncWriteOp = static_cast<TripleTruncateWriteOp&>(op);
      applyTruncateWriteOp(truncWriteOp);
      break;
    }
    default:
      ceph_abort_msg(
          fmt::format("Unsupported TruncateWrite operation ({})", op.getOpType()));
      break;
  }
}

void RadosIo::applyWriteTruncateOp(IoOp& op) {
  auto applyWriteTruncateOp = [this]<OpType opType, int N>(
                                  WriteTruncateOp<opType, N> writeTruncOp) {
    auto op_info =
        std::make_shared<AsyncOpInfo<1>>(std::array<uint64_t, 1>{writeTruncOp.offset},
                                         std::array<uint64_t, 1>{writeTruncOp.length});
    librados::ObjectWriteOperation wop;

    // First, add the write operation
    op_info->bufferlist[0] =
        db->generate_data(writeTruncOp.offset, writeTruncOp.length);
    wop.write(writeTruncOp.offset * block_size,
              op_info->bufferlist[0]);

    // Then, add the truncate operations
    for (int i = 0; i < N; i++) {
      wop.truncate(writeTruncOp.size[i] * block_size);
    }

    auto write_cb = [this](boost::system::error_code ec, version_t ver) {
      if constexpr (opType == OpType::FailedWriteTruncate ||
                    opType == OpType::FailedWriteTruncate2) {
        ceph_assert(ec != boost::system::errc::success);
      } else {
        ceph_assert(ec == boost::system::errc::success);
      }
      finish_io();
    };
    librados::async_operate(asio.get_executor(), io, primary_oid,
                            std::move(wop), 0, nullptr, write_cb);
    num_io++;
  };

  switch (op.getOpType()) {
    case OpType::WriteTruncate: {
      start_io();
      SingleWriteTruncateOp& writeTruncOp = static_cast<SingleWriteTruncateOp&>(op);
      applyWriteTruncateOp(writeTruncOp);
      break;
    }
    case OpType::WriteTruncate2: {
      start_io();
      DoubleWriteTruncateOp& writeTruncOp = static_cast<DoubleWriteTruncateOp&>(op);
      applyWriteTruncateOp(writeTruncOp);
      break;
    }
    case OpType::FailedWriteTruncate: {
      start_io();
      SingleFailedWriteTruncateOp& writeTruncOp = static_cast<SingleFailedWriteTruncateOp&>(op);
      applyWriteTruncateOp(writeTruncOp);
      break;
    }
    case OpType::FailedWriteTruncate2: {
      start_io();
      DoubleFailedWriteTruncateOp& writeTruncOp = static_cast<DoubleFailedWriteTruncateOp&>(op);
      applyWriteTruncateOp(writeTruncOp);
      break;
    }
    default:
      ceph_abort_msg(
          fmt::format("Unsupported WriteTruncate operation ({})", op.getOpType()));
      break;
  }
}

void RadosIo::applyReadAllOp(IoOp& op) {
  start_io();
  ReadAllOp& readOp = static_cast<ReadAllOp&>(op);
  auto op_info = std::make_shared<AsyncOpInfo<1>>(
      std::array<uint64_t, 1>{0}, std::array<uint64_t, 1>{readOp.length});

  librados::ObjectReadOperation rop;
  rop.read(0, (readOp.length + 1) * block_size, &op_info->bufferlist[0],
           nullptr);
  auto read_cb = [this, op_info](boost::system::error_code ec, version_t ver,
                                 bufferlist bl) {
    ceph_assert(ec == boost::system::errc::success);
    const uint64_t expected_size = op_info->length[0] * block_size;
    const uint64_t read_size = op_info->bufferlist[0].length();
    if (read_size != expected_size) {
      std::cerr << fmt::format(
                       "Size mismatch for oid={} pool={}: expected {} bytes "
                       "but read {} bytes",
                       primary_oid, pool, expected_size, read_size)
                << std::endl;
    }
    ceph_assert(db->validate(op_info->bufferlist[0], 0, op_info->length[0],
                             pool, seq ? seq->get_id() : Sequence::SEQUENCE_END,
                             seq ? seq->get_step() : -1));
    ceph_assert(read_size == expected_size);
    finish_io();
  };

  int flags = 0;
  if (readOp.balanced_read.has_value()) {
    if (*readOp.balanced_read) {
      flags = librados::OPERATION_BALANCE_READS;
    }
  } else if (static_cast<int>(rng() % 100) < balanced_read_percentage) {
    flags = librados::OPERATION_BALANCE_READS;
  }
  librados::async_operate(asio.get_executor(), io, primary_oid, std::move(rop),
                          flags, nullptr, read_cb);
  num_io++;
}

// Returns what the object has in an extent, for a cmpext op to compare with.
// The model alone cannot give it: a block can hold the time it was written at.
// What is past the end of the object compares as zeros.
bufferlist RadosIo::read_for_compare(uint64_t offset, uint64_t length) {
  uint64_t blocks_in_object = 0;
  if (offset < om->get_size()) {
    blocks_in_object = std::min(length, om->get_size() - offset);
  }

  bufferlist bl;
  if (blocks_in_object > 0) {
    int rc = io.read(primary_oid, bl, blocks_in_object * block_size,
                     offset * block_size);
    ceph_assert(rc >= 0);
    ceph_assert(db->validate(bl, offset, blocks_in_object, pool,
                             seq ? seq->get_id() : Sequence::SEQUENCE_END,
                             seq ? seq->get_step() : -1));
  }
  bl.append_zero((length - blocks_in_object) * block_size);
  return bl;
}

void RadosIo::applyWholeObjectWriteOp(IoOp& op, bufferlist&& cmp_bl) {
  start_io();
  librados::ObjectWriteOperation wop;
  // Unset when any error will do, as an injected error can give several
  std::optional<int> expected_error = 0;

  auto add_zero_write = [this, &wop](auto& zeroWriteOp) {
    wop.zero(zeroWriteOp.zero_offset * block_size,
             zeroWriteOp.zero_length * block_size);
    wop.write(zeroWriteOp.offset * block_size,
              db->generate_data(zeroWriteOp.offset, zeroWriteOp.length));
  };
  auto add_write_same = [this, &wop](auto& writeSameOp) {
    wop.writesame(writeSameOp.offset * block_size,
                  writeSameOp.length * block_size,
                  db->generate_data(writeSameOp.offset,
                                    writeSameOp.pattern_length));
  };
  auto add_cmpext_write = [this, &wop, &cmp_bl](auto& cmpWriteOp) {
    wop.cmpext(cmpWriteOp.cmp_offset * block_size, cmp_bl, nullptr);
    wop.write(cmpWriteOp.offset * block_size,
              db->generate_data(cmpWriteOp.offset, cmpWriteOp.length));
  };

  switch (op.getOpType()) {
    case OpType::Zero: {
      ZeroOp& zeroOp = static_cast<ZeroOp&>(op);
      wop.zero(zeroOp.offset * block_size, zeroOp.length * block_size);
      break;
    }
    case OpType::ZeroWrite:
      add_zero_write(static_cast<ZeroWriteOp&>(op));
      break;
    case OpType::WriteSame:
      add_write_same(static_cast<WriteSameOp&>(op));
      break;
    case OpType::WriteFull:
      wop.write_full(db->generate_data(0, static_cast<WriteFullOp&>(op).size));
      break;
    case OpType::CmpExtWrite:
      add_cmpext_write(static_cast<CmpExtWriteOp&>(op));
      break;
    case OpType::FailedZero: {
      FailedZeroOp& zeroOp = static_cast<FailedZeroOp&>(op);
      wop.zero(zeroOp.offset * block_size, zeroOp.length * block_size);
      expected_error.reset();
      break;
    }
    case OpType::FailedZeroWrite:
      add_zero_write(static_cast<FailedZeroWriteOp&>(op));
      expected_error.reset();
      break;
    case OpType::FailedWriteSame:
      add_write_same(static_cast<FailedWriteSameOp&>(op));
      expected_error.reset();
      break;
    case OpType::FailedWriteFull:
      wop.write_full(
          db->generate_data(0, static_cast<FailedWriteFullOp&>(op).size));
      expected_error.reset();
      break;
    case OpType::FailedCmpExtWrite: {
      FailedCmpExtWriteOp& cmpWriteOp = static_cast<FailedCmpExtWriteOp&>(op);
      const uint64_t mismatch = cmpWriteOp.mismatch * block_size;
      char* const data = cmp_bl.c_str();
      std::transform(data + mismatch, data + cmp_bl.length(), data + mismatch,
                     std::bit_not<char>());
      // The data was received from the OSD, and has a CRC that is sent with it
      cmp_bl.invalidate_crc();
      add_cmpext_write(cmpWriteOp);
      // The error says where the first difference is
      expected_error = MAX_ERRNO + mismatch;
      break;
    }
    default:
      ceph_abort_msg(
          fmt::format("Unsupported write operation ({})", op.getOpType()));
      break;
  }

  auto write_cb = [this, expected_error](boost::system::error_code ec,
                                         version_t ver) {
    if (expected_error) {
      if (ec.value() != *expected_error) {
        std::cerr << fmt::format(
                         "Write to oid={} pool={} returned {} instead of {}",
                         primary_oid, pool, -ec.value(), -*expected_error)
                  << std::endl;
      }
      ceph_assert(ec.value() == *expected_error);
    } else {
      ceph_assert(ec != boost::system::errc::success);
    }
    finish_io();
  };
  librados::async_operate(asio.get_executor(), io, primary_oid, std::move(wop),
                          0, nullptr, write_cb);
  num_io++;
}

void RadosIo::applyInjectOp(IoOp& op) {
  bufferlist osdmap_outbl, inject_outbl;
  auto formatter = std::make_unique<JSONFormatter>(false);

  int osd = -1;
  std::vector<int> shard_order;

  ceph::messaging::osd::OSDMapRequest osdMapRequest{pool, get_primary_oid(), ""};
  int rc = send_mon_command(osdMapRequest, rados, "OSDMapRequest", {},
                            &osdmap_outbl, formatter.get());
  ceph_assert(rc == 0);

  JSONParser p;
  bool success = p.parse(osdmap_outbl.c_str(), osdmap_outbl.length());
  ceph_assert(success);

  ceph::messaging::osd::OSDMapReply reply;
  reply.decode_json(&p);

  osd = reply.acting_primary;
  shard_order = reply.acting;

  switch (op.getOpType()) {
    case OpType::InjectReadError: {
      InjectReadErrorOp& errorOp = static_cast<InjectReadErrorOp&>(op);

      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECErrorRequest<InjectOpType::ReadEIO>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        ceph_assert(rc == 0);
      } else if (errorOp.type == 1) {
        ceph::messaging::osd::InjectECErrorRequest<
            InjectOpType::ReadMissingShard>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        ceph_assert(rc == 0);
      } else {
        ceph_abort_msg("Unsupported inject type");
      }
      break;
    }
    case OpType::InjectWriteError: {
      InjectWriteErrorOp& errorOp = static_cast<InjectWriteErrorOp&>(op);

      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECErrorRequest<
            InjectOpType::WriteFailAndRollback>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        ceph_assert(rc == 0);
      } else if (errorOp.type == 3) {
        ceph::messaging::osd::InjectECErrorRequest<InjectOpType::WriteOSDAbort>
            injectErrorRequest{pool,         primary_oid,          errorOp.shard,
                               errorOp.type, errorOp.when, errorOp.duration};
        int rc = send_osd_command(osd, injectErrorRequest, rados,
                                  "InjectECErrorRequest", {},
                                  &inject_outbl, formatter.get());
        ceph_assert(rc == 0);

        // This inject is sent directly to the shard we want to inject the error
        // on
        osd = shard_order[errorOp.shard];
      } else {
        ceph_abort("Unsupported inject type");
      }

      break;
    }
    case OpType::ClearReadErrorInject: {
      ClearReadErrorInjectOp& errorOp =
          static_cast<ClearReadErrorInjectOp&>(op);

      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECClearErrorRequest<InjectOpType::ReadEIO>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        ceph_assert(rc == 0);
      } else if (errorOp.type == 1) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::ReadMissingShard>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        ceph_assert(rc == 0);
      } else {
        ceph_abort("Unsupported inject type");
      }

      break;
    }
    case OpType::ClearWriteErrorInject: {
      ClearReadErrorInjectOp& errorOp =
          static_cast<ClearReadErrorInjectOp&>(op);

      if (errorOp.type == 0) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::WriteFailAndRollback>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        ceph_assert(rc == 0);
      } else if (errorOp.type == 3) {
        ceph::messaging::osd::InjectECClearErrorRequest<
            InjectOpType::WriteOSDAbort>
            clearErrorInject{pool, primary_oid, errorOp.shard, errorOp.type};
        int rc = send_osd_command(osd, clearErrorInject, rados,
                                  "InjectECClearErrorRequest", {},
                                  &inject_outbl, formatter.get());
        ceph_assert(rc == 0);
      } else {
        ceph_abort("Unsupported inject type");
      }

      break;
    }
    default:
      ceph_abort_msg(
          fmt::format("Unsupported inject operation ({})", op.getOpType()));
      break;
  }
}
