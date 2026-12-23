// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"

#include "cls/queue/cls_queue_types.h"
#include "cls/queue/cls_queue_client.h"
#include "cls/queue/cls_queue_ops.h"

#include "gtest/gtest.h"
#include "test/librados/test_cxx.h"
#include "test/librados/test_pool_types.h"
#include "global/global_context.h"

#include <string>
#include <vector>
#include <algorithm>
#include <thread>
#include <chrono>
#include <atomic>

using namespace std;
using namespace ceph::test;

class TestClsQueue : public ClsTestFixture {
protected:

  void test_enqueue(const std::string& queue_name, 
          int number_of_ops, 
          int number_of_elements,
          int expected_rc) {
    librados::ObjectWriteOperation op;
    // test multiple enqueues
    for (auto i = 0; i < number_of_ops; ++i) {
      const std::string element_prefix("op-" +to_string(i) + "-element-");
      std::vector<bufferlist> data(number_of_elements);
      // create vector of buffer lists
      std::generate(data.begin(), data.end(), [j = 0, &element_prefix] () mutable {
            bufferlist bl;
            bl.append(element_prefix + to_string(j++));
            return bl;
          });

      // enqueue vector
      cls_queue_enqueue(op, 0, data);
      ASSERT_EQ(expected_rc, ioctx.operate(queue_name, &op));
    }
  }
};

TEST_P(TestClsQueue, GetCapacity)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  uint64_t size;
  const int ret = cls_queue_get_capacity(ioctx, queue_name, size);
  ASSERT_EQ(0, ret);
  ASSERT_EQ(queue_size, size);
}

TEST_P(TestClsQueue, Enqueue)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  // test multiple enqueues
  // 10 iterations, 100 elements each
  // expect 0 (OK)
  test_enqueue(queue_name, 10, 100, 0);
}

TEST_P(TestClsQueue, QueueFull)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  // 8 iterations, 5 elements each
  // expect 0 (OK)
  test_enqueue(queue_name, 8, 5, 0);
  // 2 iterations, 5 elements each
  // expect -28 (Q FULL)
  test_enqueue(queue_name, 2, 5, -28);
}

// An entry that fills the queue to the last byte, and more entries in the same
// op behind it. They must not overwrite what is in the queue.
TEST_P(TestClsQueue, QueueFullInOneOp)
{
  const std::string queue_name = "my-queue";
  auto make_data = [](const std::string& s) {
    bufferlist bl;
    bl.append(s);
    return bl;
  };
  const auto a = make_data("aaaaaaaaaa"), b = make_data("bbbbbbbbbb"), c = make_data("cccccccccc");
  // room for two entries
  const uint64_t queue_size = 2 * (QUEUE_ENTRY_OVERHEAD + a.length());
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  std::string next_marker;
  auto expect_entries = [&](const std::vector<bufferlist>& expected) {
    std::vector<cls_queue_entry> entries;
    bool truncated = true;
    ASSERT_EQ(0, cls_queue_list_entries(ioctx, queue_name, "", 10, entries, &truncated, next_marker));
    ASSERT_FALSE(truncated);
    ASSERT_EQ(expected.size(), entries.size());
    for (size_t i = 0; i < expected.size(); i++) {
      ASSERT_TRUE(expected[i].contents_equal(entries[i].data));
    }
  };

  cls_queue_enqueue(op, 0, {a, b, c});
  ASSERT_EQ(-ENOSPC, ioctx.operate(queue_name, &op));
  expect_entries({});

  cls_queue_enqueue(op, 0, {a, b});
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
  cls_queue_enqueue(op, 0, {c});
  ASSERT_EQ(-ENOSPC, ioctx.operate(queue_name, &op));
  expect_entries({a, b});

  // remove the first one: the free space is in front of the second one
  std::vector<cls_queue_entry> entries;
  bool truncated = false;
  ASSERT_EQ(0, cls_queue_list_entries(ioctx, queue_name, "", 1, entries, &truncated, next_marker));
  cls_queue_remove_entries(op, next_marker);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
  cls_queue_enqueue(op, 0, {c, a});
  ASSERT_EQ(-ENOSPC, ioctx.operate(queue_name, &op));
  expect_entries({b});
  cls_queue_enqueue(op, 0, {c});
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
  expect_entries({b, c});

  cls_queue_remove_entries(op, next_marker);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
  expect_entries({});
}

TEST_P(TestClsQueue, List)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
  const auto number_of_ops = 10;
  const auto number_of_elements = 100;

  // test multiple enqueues
  test_enqueue(queue_name, number_of_ops, number_of_elements, 0);

  const auto max_elements = 42;
  std::string marker;
  bool truncated = false;
  std::string next_marker;
  auto total_elements = 0;
  do {
    std::vector<cls_queue_entry> entries;
    const auto ret = cls_queue_list_entries(ioctx, queue_name, marker, max_elements, entries, &truncated, next_marker);
    ASSERT_EQ(0, ret);
    marker = next_marker;
    total_elements += entries.size();
  } while (truncated);

  ASSERT_EQ(total_elements, number_of_ops*number_of_elements);
}

TEST_P(TestClsQueue, ListByEndMarker)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
  const auto number_of_ops = 10;
  const auto number_of_elements = 100;

  // test multiple enqueues
  test_enqueue(queue_name, number_of_ops, number_of_elements, 0);

  const auto max_elements = 42;
  std::string marker, end_marker;
  bool truncated = false;
  std::string max_op_next_marker;
  auto total_elements = 0;
  do {
    std::vector<cls_queue_entry> entries;
    auto ret = cls_queue_list_entries(ioctx, queue_name, marker, max_elements, entries, &truncated, max_op_next_marker);
    ASSERT_EQ(0, ret);
    end_marker = max_op_next_marker;

    std::vector<cls_queue_entry> end_marker_entries;
    std::string end_marker_next_marker;
    bool end_marker_truncated = false;
    ret = cls_queue_list_entries(ioctx, queue_name, marker, end_marker, end_marker_entries,
                                 &end_marker_truncated, end_marker_next_marker);
    ASSERT_EQ(0, ret);

    ASSERT_EQ(end_marker_next_marker, end_marker);
    ASSERT_EQ(end_marker_entries.size(), entries.size());
    for (auto i = 0U; i < end_marker_entries.size() && i < entries.size(); ++i) {
      ASSERT_EQ(end_marker_entries[i].marker, entries[i].marker);
    }

    marker = max_op_next_marker;
    total_elements += entries.size();
  } while (truncated);

  ASSERT_EQ(total_elements, number_of_ops*number_of_elements);
}

TEST_P(TestClsQueue, ListInvalidMarker)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
  const auto number_of_ops = 2;
  const auto number_of_elements = 10;

  test_enqueue(queue_name, number_of_ops, number_of_elements, 0);

  const auto max_elements = 100;
  bool truncated = false;
  std::string next_marker;
  std::vector<cls_queue_entry> entries;
  // the marker of an entry is a position that the queue holds
  ASSERT_EQ(0, cls_queue_list_entries(ioctx, queue_name, "", max_elements, entries, &truncated, next_marker));
  ASSERT_EQ(entries.size(), number_of_ops*number_of_elements);
  const auto first_marker = entries.front().marker;
  ASSERT_EQ(0, cls_queue_list_entries(ioctx, queue_name, first_marker, max_elements, entries, &truncated, next_marker));
  ASSERT_EQ(entries.size(), number_of_ops*number_of_elements);

  // a marker that is not "<gen>/<offset>" is rejected, instead of being taken
  // for the front of the queue
  ASSERT_EQ(-EINVAL, cls_queue_list_entries(ioctx, queue_name, "not-a-marker", max_elements, entries, &truncated, next_marker));
  // and so is a position that the queue does not hold, which would otherwise
  // be read past the end of the queue forever
  ASSERT_EQ(-EINVAL, cls_queue_list_entries(ioctx, queue_name, "0/" + to_string(queue_size), max_elements, entries, &truncated, next_marker));
}

// A listing ends at the tail, also if the generation that is counted up on the
// way is not the one of the tail. A caller that goes on while the result is
// truncated would list the same entries again and again.
TEST_P(TestClsQueue, ListOtherGeneration)
{
  const std::string queue_name = "my-queue";
  // full with two entries
  bufferlist data;
  data.append("0123456789");
  const uint64_t queue_size = 2 * (QUEUE_ENTRY_OVERHEAD + data.length());
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
  cls_queue_enqueue(op, 0, {data, data});
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  bool truncated = true;
  std::string tail_marker, next_marker;
  std::vector<cls_queue_entry> entries;
  ASSERT_EQ(0, cls_queue_list_entries(ioctx, queue_name, "", 2, entries, &truncated, tail_marker));
  ASSERT_EQ(2, entries.size());
  ASSERT_FALSE(truncated);

  // the start marker has a generation that is behind the one of the tail
  cls_queue_marker start_marker;
  ASSERT_EQ(0, start_marker.from_str(entries.front().marker.c_str()));
  start_marker.gen += 5;
  ASSERT_EQ(0, cls_queue_list_entries(ioctx, queue_name, start_marker.to_str(), 1, entries, &truncated, next_marker));
  ASSERT_EQ(1, entries.size());
  ASSERT_TRUE(truncated);
  ASSERT_EQ(0, cls_queue_list_entries(ioctx, queue_name, next_marker, 1, entries, &truncated, next_marker));
  ASSERT_EQ(1, entries.size());
  ASSERT_FALSE(truncated);
  ASSERT_EQ(tail_marker, next_marker);

  // The tail is at the end of the queue, and not wrapped around. The class does
  // not store it like that.
  cls_queue_head head;
  head.max_head_size = QUEUE_HEAD_SIZE_1K;
  head.queue_size = head.max_head_size + queue_size;
  head.front.offset = head.max_head_size;
  head.tail.offset = head.queue_size;
  bufferlist bl_head, bl;
  encode(head, bl_head);
  encode(static_cast<uint16_t>(QUEUE_HEAD_START), bl);
  encode(static_cast<uint64_t>(bl_head.length()), bl);
  bl.claim_append(bl_head);
  ASSERT_EQ(0, ioctx.write(queue_name, bl, bl.length(), 0));
  ASSERT_EQ(0, cls_queue_list_entries(ioctx, queue_name, "", 2, entries, &truncated, next_marker));
  ASSERT_EQ(2, entries.size());
  ASSERT_FALSE(truncated);
}

TEST_P(TestClsQueue, Dequeue)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  // test multiple enqueues
  test_enqueue(queue_name, 10, 100, 0);

  // get the end marker for 42 elements
  const auto remove_elements = 42;
  const std::string marker;
  bool truncated;
  std::string end_marker;
  std::vector<cls_queue_entry> entries;
  const auto ret = cls_queue_list_entries(ioctx, queue_name, marker, remove_elements, entries, &truncated, end_marker);
  ASSERT_EQ(0, ret);
  ASSERT_EQ(truncated, true);
  // remove up to end marker
  cls_queue_remove_entries(op, end_marker); 
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
}

TEST_P(TestClsQueue, DequeueMarker)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  // test multiple enqueues
  test_enqueue(queue_name, 10, 1000, 0);

  const auto remove_elements = 1024;
  const std::string marker;
  bool truncated;
  std::string end_marker;
  std::vector<cls_queue_entry> entries;
  auto ret = cls_queue_list_entries(ioctx, queue_name, marker, remove_elements, entries, &truncated, end_marker);
  ASSERT_EQ(0, ret);
  ASSERT_EQ(truncated, true);
  cls_queue_marker after_deleted_marker;
  // remove specific markers
  for (const auto& entry : entries) {
    cls_queue_marker marker;
    marker.from_str(entry.marker.c_str());
    ASSERT_EQ(marker.from_str(entry.marker.c_str()), 0);
    if (marker.offset > 0 && marker.offset % 2 == 0) {
      after_deleted_marker = marker;
      cls_queue_remove_entries(op, marker.to_str());
    }
  }
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
  entries.clear();
  ret = cls_queue_list_entries(ioctx, queue_name, marker, remove_elements, entries, &truncated, end_marker);
  ASSERT_EQ(0, ret);
  for (const auto& entry : entries) {
    cls_queue_marker marker;
    marker.from_str(entry.marker.c_str());
    ASSERT_EQ(marker.from_str(entry.marker.c_str()), 0);
    ASSERT_GE(marker.gen, after_deleted_marker.gen);    
    ASSERT_GE(marker.offset, after_deleted_marker.offset);    
  }
}

TEST_P(TestClsQueue, DequeueInvalidMarker)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
  test_enqueue(queue_name, 1, 10, 0);

  // in the head, and behind the end of the queue
  for (const cls_queue_marker marker : {cls_queue_marker{QUEUE_HEAD_SIZE_1K - 1, 1},
                                        cls_queue_marker{queue_size + QUEUE_HEAD_SIZE_1K + 1, 0}}) {
    librados::ObjectWriteOperation op;
    cls_queue_remove_entries(op, cls_queue_marker(marker).to_str());
    ASSERT_EQ(-EINVAL, ioctx.operate(queue_name, &op));
  }

  std::vector<cls_queue_entry> entries;
  bool truncated = true;
  std::string next_marker;
  ASSERT_EQ(0, cls_queue_list_entries(ioctx, queue_name, "", 100, entries, &truncated, next_marker));
  ASSERT_EQ(10u, entries.size());
  ASSERT_FALSE(truncated);
}

TEST(cls_queue_head, valid_offsets)
{
  // an empty queue, at its start
  cls_queue_head head;
  head.max_head_size = 2048;
  head.queue_size = 4096;
  head.front.offset = head.tail.offset = 2048;
  ASSERT_TRUE(head.has_valid_offsets());

  for (auto offset : {&head.front.offset, &head.tail.offset}) {
    for (uint64_t valid : {2049, 4095, 4096}) {
      *offset = valid;
      ASSERT_TRUE(head.has_valid_offsets());
    }
    for (uint64_t invalid : {0, 2047, 4097}) {
      *offset = invalid;
      ASSERT_FALSE(head.has_valid_offsets());
    }
    *offset = 2048;
  }

  // a head that is larger than the queue
  head.max_head_size = head.front.offset = head.tail.offset = 8192;
  ASSERT_FALSE(head.has_valid_offsets());

  // a head that is too small
  head.front.offset = head.tail.offset = 2048;
  for (uint64_t size : {0, 1023}) {
    head.max_head_size = size;
    ASSERT_FALSE(head.has_valid_offsets());
  }
  head.max_head_size = 1024;
  ASSERT_TRUE(head.has_valid_offsets());
}

TEST_P(TestClsQueue, ListEmpty)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  const auto max_elements = 50;
  const std::string marker;
  bool truncated;
  std::string next_marker;
  std::vector<cls_queue_entry> entries;
  const auto ret = cls_queue_list_entries(ioctx, queue_name, marker, max_elements, entries, &truncated, next_marker);
  ASSERT_EQ(0, ret);
  ASSERT_EQ(truncated, false);
  ASSERT_EQ(entries.size(), 0);
}

TEST_P(TestClsQueue, DequeueEmpty)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  const auto max_elements = 50;
  const std::string marker;
  bool truncated;
  std::string end_marker;
  std::vector<cls_queue_entry> entries;
  const auto ret = cls_queue_list_entries(ioctx, queue_name, marker, max_elements, entries, &truncated, end_marker);
  ASSERT_EQ(0, ret);
  cls_queue_remove_entries(op, end_marker);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
}

TEST_P(TestClsQueue, ListAll)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  // test multiple enqueues
  test_enqueue(queue_name, 10, 100, 0);

  const auto total_elements = 10*100;
  std::string marker;
  bool truncated;
  std::string next_marker;
  std::vector<cls_queue_entry> entries;
  const auto ret = cls_queue_list_entries(ioctx, queue_name, marker, total_elements, entries, &truncated, next_marker);
  ASSERT_EQ(0, ret);
  ASSERT_EQ(entries.size(), total_elements);
  ASSERT_EQ(truncated, false);
}

TEST_P(TestClsQueue, DeleteAll)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  // test multiple enqueues
  test_enqueue(queue_name, 10, 100, 0);

  const auto total_elements = 10*100;
  const std::string marker;
  bool truncated;
  std::string end_marker;
  std::vector<cls_queue_entry> entries;
  auto ret = cls_queue_list_entries(ioctx, queue_name, marker, total_elements, entries, &truncated, end_marker);
  ASSERT_EQ(0, ret);
  cls_queue_remove_entries(op, end_marker);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));
  // list again to make sure that queue is empty
  ret = cls_queue_list_entries(ioctx, queue_name, marker, 10, entries, &truncated, end_marker);
  ASSERT_EQ(0, ret);
  ASSERT_EQ(truncated, false);
  ASSERT_EQ(entries.size(), 0);
}

TEST_P(TestClsQueue, EnqueueDequeue)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  std::atomic<bool> done{false};
  const int number_of_ops = 10;
  const int number_of_elements = 100;

  std::thread producer([this, &queue_name, &done] {
          test_enqueue(queue_name, number_of_ops, number_of_elements, 0);
          done = true;
          });

  auto consume_count = 0U;
  std::thread consumer([this, &queue_name, &consume_count, &done] {
          const auto max_elements = 42;
          const std::string marker;
          bool truncated = false;
          std::string end_marker;
          std::vector<cls_queue_entry> entries;
          bool last = false;
          while (!last || truncated) {
            // before the listing: it has all that was enqueued until then
            last = done;
            const auto ret = cls_queue_list_entries(ioctx, queue_name, marker, max_elements, entries, &truncated, end_marker);
            ASSERT_EQ(0, ret);
            consume_count += entries.size();
            librados::ObjectWriteOperation op;
            cls_queue_remove_entries(op, end_marker);
            ASSERT_EQ(0, ioctx.operate(queue_name, &op));
          }
       });

  producer.join();
  consumer.join();
  ASSERT_EQ(consume_count, number_of_ops*number_of_elements);
}

TEST_P(TestClsQueue, QueueFullDequeue)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 4096;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  std::atomic<bool> done{false};
  const auto number_of_ops = 100;
  const auto number_of_elements = 50;

  std::thread producer([this, &queue_name, &done] {
          librados::ObjectWriteOperation op;
          // test multiple enqueues
          for (auto i = 0; i < number_of_ops; ++i) {
            const std::string element_prefix("op-" +to_string(i) + "-element-");
            std::vector<bufferlist> data(number_of_elements);
            // create vector of buffer lists
            std::generate(data.begin(), data.end(), [j = 0, &element_prefix] () mutable {
                    bufferlist bl;
                    bl.append(element_prefix + to_string(j++));
                    return bl;
            });

            // enqueue vector
            cls_queue_enqueue(op, 0, data);
            if (ioctx.operate(queue_name, &op) == -28) {
              // queue is full - wait and retry
              --i;
              std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
          }
          done = true;
        });

  auto consume_count = 0;
  std::thread consumer([this, &queue_name, &consume_count, &done] {
          const auto max_elements = 42;
          std::string marker;
          bool truncated = false;
          std::string end_marker;
          std::vector<cls_queue_entry> entries;
          bool last = false;
          while (!last || truncated) {
            // before the listing: it has all that was enqueued until then
            last = done;
            auto ret = cls_queue_list_entries(ioctx, queue_name, marker, max_elements, entries, &truncated, end_marker);
            ASSERT_EQ(0, ret);
            consume_count += entries.size();
            librados::ObjectWriteOperation op;
            cls_queue_remove_entries(op, end_marker);
            ASSERT_EQ(0, ioctx.operate(queue_name, &op));
          }
       });

  producer.join();
  consumer.join();
  ASSERT_EQ(consume_count, number_of_ops*number_of_elements);
}

TEST_P(TestClsQueue, MultiProducer)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  const int max_producer_count = 10;
  std::atomic<int> producer_count{max_producer_count};
  const int number_of_ops = 10;
  const int number_of_elements = 100;

  std::vector<std::thread> producers(max_producer_count);
  for (auto& p : producers) {
    p = std::thread([this, &queue_name, &producer_count] {
		      test_enqueue(queue_name, number_of_ops, number_of_elements, 0);
		      --producer_count;
		    });
  }

  auto consume_count = 0U;
  std::thread consumer([this, &queue_name, &consume_count, &producer_count] {
          const auto max_elements = 42;
          const std::string marker;
          bool truncated = false;
          std::string end_marker;
          std::vector<cls_queue_entry> entries;
          bool last = false;
          while (!last || truncated) {
            // before the listing: it has all that was enqueued until then
            last = producer_count == 0;
            const auto ret = cls_queue_list_entries(ioctx, queue_name, marker, max_elements, entries, &truncated, end_marker);
            ASSERT_EQ(0, ret);
            consume_count += entries.size();
            librados::ObjectWriteOperation op;
            cls_queue_remove_entries(op, end_marker);
            ASSERT_EQ(0, ioctx.operate(queue_name, &op));
          }
       });

  for (auto& p : producers) {
      p.join();
  }
  consumer.join();
  ASSERT_EQ(consume_count, number_of_ops*number_of_elements*max_producer_count);
}

TEST_P(TestClsQueue, MultiConsumer)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  std::atomic<bool> done{false};
  const int number_of_ops = 10;
  const int number_of_elements = 100;

  std::thread producer([this, &queue_name, &done] {
          test_enqueue(queue_name, number_of_ops, number_of_elements, 0);
          done = true;
          });

  int consume_count = 0;
  std::mutex list_and_remove_lock;

  std::vector<std::thread> consumers(10);
  for (auto& c : consumers) {
    c = std::thread([this, &queue_name, &consume_count, &done, &list_and_remove_lock] {
          const auto max_elements = 42;
          const std::string marker;
          bool truncated = false;
          std::string end_marker;
          std::vector<cls_queue_entry> entries;
          bool last = false;
          while (!last || truncated) {
            // before the listing: it has all that was enqueued until then
            last = done;
            std::lock_guard lock(list_and_remove_lock);
            const auto ret = cls_queue_list_entries(ioctx, queue_name, marker, max_elements, entries, &truncated, end_marker);
            ASSERT_EQ(0, ret);
            consume_count += entries.size();
            librados::ObjectWriteOperation op;
            cls_queue_remove_entries(op, end_marker);
            ASSERT_EQ(0, ioctx.operate(queue_name, &op));
          }
    });
  }

  producer.join();
  for (auto& c : consumers) {
      c.join();
  }
  ASSERT_EQ(consume_count, number_of_ops*number_of_elements);
}

TEST_P(TestClsQueue, NoLockMultiConsumer)
{
  const std::string queue_name = "my-queue";
  const uint64_t queue_size = 1024*1024;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  std::atomic<bool> done{false};
  const int number_of_ops = 10;
  const int number_of_elements = 100;

  std::thread producer([this, &queue_name, &done] {
          test_enqueue(queue_name, number_of_ops, number_of_elements, 0);
          done = true;
          });

  std::vector<std::thread> consumers(5);
  for (auto& c : consumers) {
    c = std::thread([this, &queue_name, &done] {
          const auto max_elements = 42;
          const std::string marker;
          bool truncated = false;
          std::string end_marker;
          std::vector<cls_queue_entry> entries;
          bool last = false;
          while (!last || truncated) {
            // before the listing: it has all that was enqueued until then
            last = done;
            const auto ret = cls_queue_list_entries(ioctx, queue_name, marker, max_elements, entries, &truncated, end_marker);
            ASSERT_EQ(0, ret);
            librados::ObjectWriteOperation op;
            cls_queue_remove_entries(op, end_marker);
            // EINVAL: other consumers have already removed more than that
            const auto r = ioctx.operate(queue_name, &op);
            ASSERT_TRUE(r == 0 || r == -EINVAL) << r;
          }
    });
  }

  producer.join();
  for (auto& c : consumers) {
      c.join();
  }

  // make sure queue is empty
  const auto max_elements = 1000;
  const std::string marker;
  bool truncated = false;
  std::string end_marker;
  std::vector<cls_queue_entry> entries;
  const auto ret = cls_queue_list_entries(ioctx, queue_name, marker, max_elements, entries, &truncated, end_marker);
  ASSERT_EQ(0, ret);
  ASSERT_EQ(entries.size(), 0);
  ASSERT_EQ(truncated, false);
}

TEST_P(TestClsQueue, WrapAround)
{
  const std::string queue_name = "my-queue";
  const auto number_of_entries = 10U;
  const auto max_entry_size = 2000;
  const auto min_entry_size = 1000;
  const uint64_t queue_size = number_of_entries*max_entry_size;
  const auto entry_overhead = 10;
  librados::ObjectWriteOperation op;
  op.create(true);
  cls_queue_init(op, queue_name, queue_size);
  ASSERT_EQ(0, ioctx.operate(queue_name, &op));

  std::list<bufferlist> total_bl;

  // fill up the queue
  for (auto i = 0U; i < number_of_entries; ++i) {
    const auto entry_size = rand()%(max_entry_size - min_entry_size + 1) + min_entry_size;
    std::string entry_str(entry_size-entry_overhead, 0);
    std::generate_n(entry_str.begin(), entry_str.size(), [](){return (char)(rand());});
    bufferlist entry_bl;
    entry_bl.append(entry_str);
    std::vector<bufferlist> data{{entry_bl}};
    // enqueue vector
    cls_queue_enqueue(op, 0, data);
    ASSERT_EQ(0, ioctx.operate(queue_name, &op));
    total_bl.push_back(entry_bl);
  }

  std::string marker;
  for (auto j = 0; j < 10; ++j) {
    // empty half+1 of the queue
    const auto max_elements = number_of_entries/2 + 1;
    bool truncated;
    std::string end_marker;
    std::vector<cls_queue_entry> entries;
    const auto ret = cls_queue_list_entries(ioctx, queue_name, marker, max_elements, entries, &truncated, end_marker);
    ASSERT_EQ(0, ret);
    for (auto& entry : entries) {
      ASSERT_EQ(entry.data, total_bl.front());
      total_bl.pop_front();
    }
    marker = end_marker;
    cls_queue_remove_entries(op, end_marker);
    ASSERT_EQ(0, ioctx.operate(queue_name, &op));
   
    // fill half+1 of the queue
    for (auto i = 0U; i < number_of_entries/2 + 1; ++i) {
      const auto entry_size = rand()%(max_entry_size - min_entry_size + 1) + min_entry_size;
      std::string entry_str(entry_size-entry_overhead, 0);
      std::generate_n(entry_str.begin(), entry_str.size(), [](){return (char)(rand());});
      bufferlist entry_bl;
      entry_bl.append(entry_str);
      std::vector<bufferlist> data{{entry_bl}};
      cls_queue_enqueue(op, 0, data);
      ASSERT_EQ(0, ioctx.operate(queue_name, &op));
      total_bl.push_back(entry_bl);
    }
  }
}

INSTANTIATE_TEST_SUITE_P(, TestClsQueue,
  ::testing::Values(PoolType::REPLICATED, PoolType::FAST_EC),
  [](const ::testing::TestParamInfo<PoolType>& info) {
  return pool_type_name(info.param);
  }
);

