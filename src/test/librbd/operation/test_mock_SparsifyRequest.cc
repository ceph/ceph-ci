// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/librbd/test_mock_fixture.h"
#include "test/librbd/test_support.h"
#include "test/librbd/mock/MockImageCtx.h"
#include "test/librados_test_stub/MockTestMemIoCtxImpl.h"
#include "include/err.h"
#include "librbd/internal.h"
#include "librbd/io/Utils.h"
#include "librbd/operation/SparsifyRequest.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"

#include <shared_mutex> // for std::shared_lock

namespace librbd {

namespace {

struct MockTestImageCtx : public MockImageCtx {
  MockTestImageCtx(ImageCtx &image_ctx) : MockImageCtx(image_ctx) {
  }
};

} // anonymous namespace

template <>
struct AsyncRequest<MockTestImageCtx> : public AsyncRequest<MockImageCtx> {
  MockTestImageCtx &m_image_ctx;

  AsyncRequest(MockTestImageCtx &image_ctx, Context *on_finish)
    : AsyncRequest<MockImageCtx>(image_ctx, on_finish), m_image_ctx(image_ctx) {
  }
};

namespace io {
namespace util {

template <>
std::pair<Extents, ImageArea> object_to_area_extents(
    MockTestImageCtx* image_ctx, uint64_t object_no,
    const Extents& object_extents) {
  return {object_extents, ImageArea::DATA};
}

} // namespace util
} // namespace io
} // namespace librbd

// template definitions
#include "librbd/AsyncRequest.cc"
#include "librbd/AsyncObjectThrottle.cc"
#include "librbd/operation/Request.cc"
#include "librbd/operation/SparsifyRequest.cc"

namespace librbd {
namespace operation {

using ::testing::_;
using ::testing::InSequence;
using ::testing::Invoke;
using ::testing::Return;
using ::testing::StrEq;
using ::testing::WithArg;
using ::testing::WithArgs;

class TestMockOperationSparsifyRequest : public TestMockFixture {
public:
  typedef SparsifyRequest<MockTestImageCtx> MockSparsifyRequest;

  void expect_get_object_count(MockTestImageCtx &mock_image_ctx,
                               uint64_t count) {
    EXPECT_CALL(mock_image_ctx, get_object_count(CEPH_NOSNAP))
      .WillOnce(Return(count));
  }

  void expect_get_object_name(MockTestImageCtx &mock_image_ctx,
                              uint64_t object_no, const std::string& oid) {
    EXPECT_CALL(mock_image_ctx, get_object_name(object_no))
      .WillOnce(Return(oid));
  }

  void expect_get_parent_overlap(MockTestImageCtx &mock_image_ctx,
                                 uint64_t overlap) {
    EXPECT_CALL(mock_image_ctx, get_parent_overlap(CEPH_NOSNAP, _))
      .WillOnce(WithArg<1>(Invoke([overlap](uint64_t *o) {
                             *o = overlap;
                             return 0;
                           })));
  }

  void expect_sparsify(MockTestImageCtx &mock_image_ctx,
                       const std::string& oid, int r) {
    EXPECT_CALL(get_mock_io_ctx(mock_image_ctx.data_ctx),
                exec_internal(oid, _, StrEq("rbd"), StrEq("sparsify"), _, _, _,
                              _))
      .WillOnce(Return(r));
  }

  void expect_sparse_read(MockTestImageCtx &mock_image_ctx,
                          const std::string& oid, const std::string& data) {
    EXPECT_CALL(get_mock_io_ctx(mock_image_ctx.data_ctx),
                sparse_read(oid, 0, mock_image_ctx.layout.object_size, _, _, _))
      .WillOnce(WithArgs<3, 4>(Invoke(
        [data](std::map<uint64_t, uint64_t>* extent_map, bufferlist* bl) {
          *extent_map = {{0, data.size()}};
          bl->append(data);
          return 0;
        })));
  }

  void expect_cmpext(MockTestImageCtx &mock_image_ctx, const std::string& oid,
                     uint64_t offset, int r) {
    EXPECT_CALL(get_mock_io_ctx(mock_image_ctx.data_ctx),
                cmpext(oid, offset, _, _))
      .WillOnce(Return(r));
  }

  void expect_truncate(MockTestImageCtx &mock_image_ctx, const std::string& oid,
                       uint64_t offset, int r) {
    EXPECT_CALL(get_mock_io_ctx(mock_image_ctx.data_ctx),
                truncate(oid, offset, _))
      .WillOnce(Return(r));
  }

  int when_sparsify(MockTestImageCtx &mock_image_ctx, size_t sparse_size) {
    C_SaferCond cond_ctx;
    librbd::NoOpProgressContext prog_ctx;
    auto req = new MockSparsifyRequest(mock_image_ctx, sparse_size, &cond_ctx,
                                       prog_ctx);
    {
      std::shared_lock owner_locker{mock_image_ctx.owner_lock};
      req->send();
    }
    return cond_ctx.wait();
  }
};

// The OSD can't run the class method (EC pool without optimizations): the
// zeros at the end of the object are cut off with cmpext + truncate.
TEST_F(TestMockOperationSparsifyRequest, Trim) {
  librbd::ImageCtx *ictx;
  ASSERT_EQ(0, open_image(m_image_name, &ictx));

  MockTestImageCtx mock_image_ctx(*ictx);
  expect_op_work_queue(mock_image_ctx);

  InSequence seq;
  expect_get_object_count(mock_image_ctx, 1);
  expect_get_object_name(mock_image_ctx, 0, "object0");
  expect_get_parent_overlap(mock_image_ctx, 0);
  expect_sparsify(mock_image_ctx, "object0", -EOPNOTSUPP);
  expect_sparse_read(mock_image_ctx, "object0",
                     std::string(4096, '1') + std::string(4096, '\0'));
  expect_cmpext(mock_image_ctx, "object0", 4096, 0);
  expect_truncate(mock_image_ctx, "object0", 4096, 0);

  ASSERT_EQ(0, when_sparsify(mock_image_ctx, 4096));
}

// A write into the zeros between the read and the trim: read again.
TEST_F(TestMockOperationSparsifyRequest, TrimRacesWithWrite) {
  librbd::ImageCtx *ictx;
  ASSERT_EQ(0, open_image(m_image_name, &ictx));

  MockTestImageCtx mock_image_ctx(*ictx);
  expect_op_work_queue(mock_image_ctx);

  InSequence seq;
  expect_get_object_count(mock_image_ctx, 1);
  expect_get_object_name(mock_image_ctx, 0, "object0");
  expect_get_parent_overlap(mock_image_ctx, 0);
  expect_sparsify(mock_image_ctx, "object0", -EOPNOTSUPP);
  expect_sparse_read(mock_image_ctx, "object0",
                     std::string(4096, '1') + std::string(4096, '\0'));
  expect_cmpext(mock_image_ctx, "object0", 4096, -MAX_ERRNO - 1);
  expect_sparse_read(mock_image_ctx, "object0", std::string(8192, '1'));

  ASSERT_EQ(0, when_sparsify(mock_image_ctx, 4096));
}

} // namespace operation
} // namespace librbd
