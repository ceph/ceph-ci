// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat
 *
 * This is free software; you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License version 2.1, as published
 * by the Free Software Foundation.  See file COPYING.
 *
 */

/* Wire round-trip tests for the dual-trace (blkin + otel) message versions
 * introduced by the OpenTelemetry amendment (otel-amend/design.md §4).
 *
 * Per design.md §8.2, for every new dual version this pins:
 *  - encode with vampire features emits the new version and the otel span
 *    context survives encode->decode;
 *  - encode with pre-vampire features emits the legacy version and layout
 *    (blkin trace only), byte-identical on re-encode;
 *  - the shipped v22.0.0 MOSDECSubOpRead v4 layout (blkin trace followed
 *    by the mClock cost) still decodes -- the P1 regression guard.
 */

#include <cstring>
#include <functional>

#include <gtest/gtest.h>

#include "common/tracer.h"
#include "global/global_context.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDRepOp.h"
#include "messages/MOSDRepOpReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "msg/Message.h"
#include "include/msgr_encoder.h"

using ceph::buffer::list;
using ceph::make_message;

namespace {

uint64_t feats_vampire()
{
  // a peer carrying SERVER_VAMPIRE (bit 53)
  return CEPH_FEATURES_ALL;
}

uint64_t feats_umbrella()
{
  // an umbrella-era peer: advertises everything except bit 53. Clear only
  // CEPH_FEATURE_SERVER_VAMPIRE (the bit), not CEPH_FEATUREMASK_SERVER_VAMPIRE,
  // which also holds the incarnation bits (57) shared by every jewel-era
  // feature mask -- dragging those out would fake a pre-jewel peer.
  return CEPH_FEATURES_ALL & ~CEPH_FEATURE_SERVER_VAMPIRE;
}

otel_span_context_t valid_span_ctx()
{
#ifdef HAVE_JAEGER
  std::array<uint8_t, tracing::TraceIdkSize> trace_id = {};
  std::array<uint8_t, tracing::SpanIdkSize> span_id = {};
  trace_id[0] = 0x5a;
  span_id[0] = 0xa5;
  using namespace opentelemetry;
  using namespace opentelemetry::trace;
  return SpanContext(
      TraceId(nostd::span<uint8_t, tracing::TraceIdkSize>(trace_id)),
      SpanId(nostd::span<uint8_t, tracing::SpanIdkSize>(span_id)),
      TraceFlags(1), true);
#else
  // no-jaeger stub: IsValid() is always false; the valid-context round
  // trips only run on WITH_JAEGER builds (what build_jaeger.sh produces)
  return {};
#endif
}

// encode m with the given peer features, assert the emitted wire version,
// then decode it back through the full message envelope.
ceph::ref_t<Message> roundtrip(Message* m, uint64_t features,
                               int expect_version)
{
  // Message::encode() skips encode_payload() when the payload is already
  // populated; clear both buffers so each roundtrip genuinely re-encodes
  m->clear_payload();
  m->clear_data();
  list bl;
  encode_message(m, features, bl);
  EXPECT_EQ(expect_version, (int)m->get_header().version);
  auto p = bl.cbegin();
  ceph::ref_t<Message> dm{decode_message(g_ceph_context, 0, p)};
  EXPECT_NE(dm.get(), nullptr);
  return dm;
}

// Drive one message through both emission paths and verify the amended
// invariants (design.md §4): dual version to bit-53 peers with the otel
// context intact, legacy version and layout to everyone else.
template <typename T>
void dual_trace_roundtrip(Message* m, int new_version, int legacy_version,
                          const std::function<void(T*)>& check = nullptr)
{
  m->otel_trace = valid_span_ctx();

  // dual emission to a vampire (bit 53) peer
  {
    auto dm = roundtrip(m, feats_vampire(), new_version);
    if (dm) {
      auto* r = static_cast<T*>(dm.get());
#ifdef HAVE_JAEGER
      ASSERT_TRUE(r->otel_trace.IsValid());
      EXPECT_EQ(0, memcmp(r->otel_trace.trace_id().Id().data(),
                          m->otel_trace.trace_id().Id().data(),
                          tracing::TraceIdkSize));
      EXPECT_EQ(0, memcmp(r->otel_trace.span_id().Id().data(),
                          m->otel_trace.span_id().Id().data(),
                          tracing::SpanIdkSize));
#else
      ASSERT_FALSE(r->otel_trace.IsValid());
#endif
      if (check) {
        check(r);
      }
    }
  }

  // legacy emission to an umbrella-era (no bit 53) peer: the otel slot
  // must not appear and the decoded context stays invalid
  {
    auto dm = roundtrip(m, feats_umbrella(), legacy_version);
    if (dm) {
      auto* r = static_cast<T*>(dm.get());
      ASSERT_FALSE(r->otel_trace.IsValid());
      if (check) {
        check(r);
      }
    }
  }
}

// legacy emission must be byte-stable: encode -> decode -> (finish_decode)
// -> re-encode reproduces the identical wire bytes.
template <typename T>
void legacy_emission_stable(Message* m, int legacy_version,
                            const std::function<void(T*)>& after_decode = nullptr)
{
  list first;
  encode_message(m, feats_umbrella(), first);
  EXPECT_EQ(legacy_version, (int)m->get_header().version);

  auto p = first.cbegin();
  ceph::ref_t<Message> dm{decode_message(g_ceph_context, 0, p)};
  ASSERT_NE(dm.get(), nullptr);
  T* r = static_cast<T*>(dm.get());
  if (after_decode) {
    after_decode(r);
  }

  // clear the decoded buffers so the re-encode re-runs encode_payload()
  // instead of re-serializing the payload that decode installed
  r->clear_payload();
  r->clear_data();
  list second;
  encode_message(r, feats_umbrella(), second);
  EXPECT_EQ(legacy_version, (int)r->get_header().version);
  EXPECT_EQ(first.length(), second.length());
  EXPECT_TRUE(first.contents_equal(second));
}

} // anonymous namespace

// ---------------------------------------------------------------------------
// dual round-trips, per message
// ---------------------------------------------------------------------------

TEST(MOSDWire, DualRoundtripMOSDOpReply)
{
#ifndef HAVE_JAEGER
  GTEST_SKIP() << "valid otel contexts need a WITH_JAEGER build";
#endif
  auto req = make_message<MOSDOp>();
  auto m = make_message<MOSDOpReply>(req.get(), 42, 77,
                                     CEPH_OSD_FLAG_ACK, true);
  dual_trace_roundtrip<MOSDOpReply>(
      m.get(), 10, 9, [](MOSDOpReply* r) {
        EXPECT_EQ(42, r->get_result());
      });
}

TEST(MOSDWire, DualRoundtripMOSDRepOp)
{
#ifndef HAVE_JAEGER
  GTEST_SKIP() << "valid otel contexts need a WITH_JAEGER build";
#endif
  auto m = make_message<MOSDRepOp>();
  m->map_epoch = 111;
  m->min_epoch = 222;
  dual_trace_roundtrip<MOSDRepOp>(m.get(), 5, 4, [](MOSDRepOp* r) {
    EXPECT_EQ(111u, r->map_epoch);
    EXPECT_EQ(222u, r->min_epoch);
  });
}

TEST(MOSDWire, DualRoundtripMOSDRepOpReply)
{
#ifndef HAVE_JAEGER
  GTEST_SKIP() << "valid otel contexts need a WITH_JAEGER build";
#endif
  auto m = make_message<MOSDRepOpReply>();
  m->map_epoch = 111;
  m->min_epoch = 222;
  m->result = -42;
  dual_trace_roundtrip<MOSDRepOpReply>(
      m.get(), 3, 2, [](MOSDRepOpReply* r) {
        // result rides in the finish_decode section of the partial decode
        r->finish_decode();
        EXPECT_EQ(-42, r->result);
      });
}

TEST(MOSDWire, DualRoundtripMOSDECSubOpRead)
{
#ifndef HAVE_JAEGER
  GTEST_SKIP() << "valid otel contexts need a WITH_JAEGER build";
#endif
  auto m = make_message<MOSDECSubOpRead>();
  m->pgid = spg_t(pg_t(1, 2), shard_id_t(3));
  m->map_epoch = 111;
  m->min_epoch = 222;
  m->cost = 333;
  dual_trace_roundtrip<MOSDECSubOpRead>(
      m.get(), 5, 4, [](MOSDECSubOpRead* r) {
        EXPECT_EQ(spg_t(pg_t(1, 2), shard_id_t(3)), r->pgid);
        EXPECT_EQ(111u, r->map_epoch);
        EXPECT_EQ(222u, r->min_epoch);
        // the mClock cost must ride after the trace slots, intact, in
        // both the dual and the legacy layout
        EXPECT_EQ(333u, r->cost);
      });
}

TEST(MOSDWire, DualRoundtripMOSDECSubOpReadReply)
{
#ifndef HAVE_JAEGER
  GTEST_SKIP() << "valid otel contexts need a WITH_JAEGER build";
#endif
  auto m = make_message<MOSDECSubOpReadReply>();
  m->pgid = spg_t(pg_t(1, 2), shard_id_t(3));
  m->map_epoch = 111;
  m->min_epoch = 222;
  dual_trace_roundtrip<MOSDECSubOpReadReply>(
      m.get(), 3, 2, [](MOSDECSubOpReadReply* r) {
        EXPECT_EQ(111u, r->map_epoch);
        EXPECT_EQ(222u, r->min_epoch);
      });
}

TEST(MOSDWire, DualRoundtripMOSDECSubOpWrite)
{
#ifndef HAVE_JAEGER
  GTEST_SKIP() << "valid otel contexts need a WITH_JAEGER build";
#endif
  auto m = make_message<MOSDECSubOpWrite>();
  m->pgid = spg_t(pg_t(1, 2), shard_id_t(3));
  m->map_epoch = 111;
  m->min_epoch = 222;
  dual_trace_roundtrip<MOSDECSubOpWrite>(
      m.get(), 3, 2, [](MOSDECSubOpWrite* r) {
        EXPECT_EQ(111u, r->map_epoch);
        EXPECT_EQ(222u, r->min_epoch);
      });
}

TEST(MOSDWire, DualRoundtripMOSDECSubOpWriteReply)
{
#ifndef HAVE_JAEGER
  GTEST_SKIP() << "valid otel contexts need a WITH_JAEGER build";
#endif
  auto m = make_message<MOSDECSubOpWriteReply>();
  m->pgid = spg_t(pg_t(1, 2), shard_id_t(3));
  m->map_epoch = 111;
  m->min_epoch = 222;
  dual_trace_roundtrip<MOSDECSubOpWriteReply>(
      m.get(), 3, 2, [](MOSDECSubOpWriteReply* r) {
        EXPECT_EQ(111u, r->map_epoch);
        EXPECT_EQ(222u, r->min_epoch);
      });
}

// invalid-context round-trip: an unset otel trace costs ~7 bytes in the
// dual version and must stay invalid end to end (runs on any build)
TEST(MOSDWire, DualRoundtripInvalidCtx)
{
  auto m = make_message<MOSDECSubOpRead>();
  m->pgid = spg_t(pg_t(1, 2), shard_id_t(3));
  m->map_epoch = 111;
  m->min_epoch = 222;
  m->cost = 333;
  m->otel_trace = otel_span_context_t{false, false};

  auto dm = roundtrip(m.get(), feats_vampire(), 5);
  ASSERT_NE(dm.get(), nullptr);
  auto* r = static_cast<MOSDECSubOpRead*>(dm.get());
  ASSERT_FALSE(r->otel_trace.IsValid());
  EXPECT_EQ(333u, r->cost);
}

// ---------------------------------------------------------------------------
// legacy emission byte-stability
// ---------------------------------------------------------------------------

TEST(MOSDWire, LegacyEmissionStable)
{
  {
    auto req = make_message<MOSDOp>();
    auto m = make_message<MOSDOpReply>(req.get(), 42, 77,
                                       CEPH_OSD_FLAG_ACK, true);
    legacy_emission_stable<MOSDOpReply>(m.get(), 9);
  }
  {
    auto m = make_message<MOSDRepOp>();
    m->map_epoch = 111;
    m->min_epoch = 222;
    legacy_emission_stable<MOSDRepOp>(m.get(), 4, [](MOSDRepOp* r) {
      r->finish_decode();
    });
  }
  {
    auto m = make_message<MOSDRepOpReply>();
    m->map_epoch = 111;
    m->min_epoch = 222;
    legacy_emission_stable<MOSDRepOpReply>(m.get(), 2, [](MOSDRepOpReply* r) {
      r->finish_decode();
    });
  }
  {
    auto m = make_message<MOSDECSubOpRead>();
    m->pgid = spg_t(pg_t(1, 2), shard_id_t(3));
    m->map_epoch = 111;
    m->min_epoch = 222;
    m->cost = 333;
    legacy_emission_stable<MOSDECSubOpRead>(m.get(), 4);
  }
  {
    auto m = make_message<MOSDECSubOpWrite>();
    m->pgid = spg_t(pg_t(1, 2), shard_id_t(3));
    m->map_epoch = 111;
    m->min_epoch = 222;
    legacy_emission_stable<MOSDECSubOpWrite>(m.get(), 2);
  }
}

// ---------------------------------------------------------------------------
// pin the SHIPPED v22.0.0 MOSDECSubOpRead v4 layout (P1 guard)
// ---------------------------------------------------------------------------

// v4 as shipped in v22.0.0 (tag, src/messages/MOSDECSubOpRead.h):
//   [pgid, map_epoch, ECSubRead, min_epoch, <24-byte blkin_trace_info>, cost]
// The blkin slot is three raw int64s (trace_id, span_id, parent_span_id),
// all zero for an idle trace (src/common/zipkin_trace.h). A payload built
// with that layout must decode on this binary with the mClock cost intact;
// if v4 is ever redefined to carry the otel struct there instead, the
// decode below fails -- exactly the P1 defect class.
TEST(MOSDWire, PinShippedECSubOpReadV4)
{
  const spg_t pgid{pg_t(1, 2), shard_id_t(3)};
  const epoch_t map_epoch = 111;
  const epoch_t min_epoch = 222;
  const uint64_t cost = 333;
  ECSubRead op;
  op.from = pg_shard_t(1, shard_id_t(3));

  list front;
  {
    using ceph::encode;
    encode(pgid, front);
    encode(map_epoch, front);
    encode(op, front, CEPH_FEATURES_ALL);
    encode(min_epoch, front);
    static const char idle_blkin[24] = {};  // blkin_trace_info{0, 0, 0}
    front.append(idle_blkin, sizeof(idle_blkin));
    encode(cost, front);
  }

  ceph_msg_header h = {};
  h.type = MSG_OSD_EC_READ;
  h.version = 4;
  h.src = entity_name_t(CEPH_ENTITY_TYPE_OSD, 5);
  h.tid = 7;
  h.front_len = front.length();
  ceph_msg_footer_old fo = {};
  list empty;

  list bl;
  {
    using ceph::encode;
    encode(h, bl);
    encode(fo, bl);
    encode(front, bl);
    encode(empty, bl);
    encode(empty, bl);
  }

  auto p = bl.cbegin();
  ceph::ref_t<Message> m{decode_message(g_ceph_context, 0, p)};
  ASSERT_NE(m.get(), nullptr);
  auto* r = static_cast<MOSDECSubOpRead*>(m.get());
  ASSERT_EQ(4, (int)r->get_header().version);
  EXPECT_EQ(pgid, r->pgid);
  EXPECT_EQ(map_epoch, r->map_epoch);
  EXPECT_EQ(min_epoch, r->min_epoch);
  EXPECT_EQ(cost, r->cost);
  EXPECT_FALSE(r->otel_trace.IsValid());
}

// ---------------------------------------------------------------------------
// tracing::encode byte-format pin (design.md §8.2; runs on any build)
// ---------------------------------------------------------------------------

// The otel span-context wire encoding (src/common/tracer.cc):
//   ENCODE_START(1,1) wrapper + bool is_valid [+ 16B trace_id + 8B span_id
//   + 1B flags]. Pin the exact byte length for valid and invalid contexts
// so no refactor can change wire bytes in flight.
TEST(TracingWire, SpanContextEncodingShape)
{
  auto valid = valid_span_ctx();
  list bl;
  tracing::encode(valid, bl);
#ifdef HAVE_JAEGER
  // 1 (start version) + 1 (compat) + 4 (struct len) + 1 (is_valid)
  // + 16 + 8 + 1 = 32 bytes; the invalid case drops the trailing 25.
  ASSERT_EQ(32u, bl.length());
  otel_span_context_t decoded{false, false};
  auto p = bl.cbegin();
  tracing::decode(decoded, p);
  ASSERT_TRUE(decoded.IsValid());
  EXPECT_EQ(0, memcmp(decoded.trace_id().Id().data(), "\x5a", 1));
#else
  // no-jaeger stub: wrapper + is_valid=false only
  ASSERT_EQ(7u, bl.length());
#endif
  otel_span_context_t invalid{false, false};
  list bl2;
  tracing::encode(invalid, bl2);
#ifdef HAVE_JAEGER
  ASSERT_EQ(7u, bl2.length());
  auto p2 = bl2.cbegin();
  tracing::decode(invalid, p2);
  ASSERT_FALSE(invalid.IsValid());
#endif
}
