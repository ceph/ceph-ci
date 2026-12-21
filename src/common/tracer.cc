// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/common_fwd.h"
#include "common/ceph_context.h"
#include "tracer.h"
#include "common/debug.h"
#include "include/encoding.h"

#include <cstdlib>
#include <memory>

#ifdef HAVE_JAEGER
#include "opentelemetry/sdk/trace/batch_span_processor.h"
#include "opentelemetry/sdk/trace/tracer_provider.h"
#include "opentelemetry/exporters/otlp/otlp_grpc_exporter.h"

#define dout_subsys ceph_subsys_trace
#undef dout_prefix
#define dout_prefix (*_dout << "otel_tracing: ")

namespace TOPNSPC::tracing {

using bufferlist = ceph::buffer::list;

// File-scope (not a Tracer member) to keep the SDK header out of tracer.h.  
static std::shared_ptr<opentelemetry::sdk::trace::TracerProvider> installed_provider;

Tracer::Tracer(CephContext* _cct,
	       opentelemetry::nostd::string_view service_name) {
  init(_cct, service_name);
}

//Note: cct could be crimson::common::CephContext or ceph::common::CephContext
void Tracer::init(CephContext* _cct, opentelemetry::nostd::string_view library_name) {
  // No reinit!
  if (tracer) return;
  ceph_assert(_cct);
  cct = _cct;

  // Check if root service name has been set, otherwise use default "io.ceph"
  std::string provider_service_name;
  {
    std::lock_guard<std::mutex> lock(provider_config_mutex);
    if (root_service_name_set) {
      provider_service_name = root_service_name;
    } else {
      provider_service_name = "io.ceph";
    }
  }

  ldout(_cct, 3) << "Initializing tracer for component: " << library_name << dendl;

  if (!is_enabled()) {
    // Tracing is disabled: just use a noop tracer
    ldout(_cct, 3) << "tracing is disabled (jaeger_tracing_enable=false), "
                    << "using a no-op tracer for library: " << library_name << dendl;
    opentelemetry::nostd::shared_ptr<opentelemetry::trace::TracerProvider> noop_provider(
      new opentelemetry::trace::NoopTracerProvider);
    tracer = noop_provider->GetTracer(library_name, OPENTELEMETRY_SDK_VERSION);
    return;
  }

  // Only install a provider if the current provider (which is global) is still the
  // opentelemetry API's no-op default, i.e. nobody -- has
  // installed a real one yet. This allows host programs that we are linked to
  // to set their own tracer provider. 
  std::lock_guard<std::mutex> lock(provider_config_mutex);
  auto current = opentelemetry::trace::Provider::GetTracerProvider();
  if (dynamic_cast<opentelemetry::trace::NoopTracerProvider*>(current.get())) {
    opentelemetry::exporter::otlp::OtlpGrpcExporterOptions exporter_options;
    exporter_options.endpoint = cct->_conf.get_val<std::string>("jaeger_agent");
    ldout(_cct, 3) << "Initializing tracer provider for service: " << provider_service_name
                    << " on endpoint: " << exporter_options.endpoint << dendl;
    const opentelemetry::sdk::trace::BatchSpanProcessorOptions processor_options;
    opentelemetry::sdk::resource::ResourceAttributes attrs{
      {"service.name", provider_service_name}
    };
    for (const auto& [key, value] : resource_attributes) {
      ldout(_cct, 3) << "Adding tracer resource attribute: "
                      << key << "=" << value << dendl;
      attrs[key] = value;
    }

    const auto resource = opentelemetry::sdk::resource::Resource::Create(std::move(attrs));
    auto otlp_exporter = std::unique_ptr<opentelemetry::sdk::trace::SpanExporter>(new opentelemetry::exporter::otlp::OtlpGrpcExporter(exporter_options));
    auto processor = std::unique_ptr<opentelemetry::sdk::trace::SpanProcessor>(
      new opentelemetry::sdk::trace::BatchSpanProcessor(std::move(otlp_exporter), processor_options));
    std::shared_ptr<opentelemetry::sdk::trace::TracerProvider> sdk_provider(
      new opentelemetry::sdk::trace::TracerProvider(std::move(processor), resource));
    opentelemetry::trace::Provider::SetTracerProvider(
      opentelemetry::nostd::shared_ptr<opentelemetry::trace::TracerProvider>(sdk_provider));
    installed_provider = sdk_provider;
    // Nothing else tears the provider down, and daemons return from
    // main() without destroying their CephContext, so the spans still
    // buffered behind the batch processor's scheduling delay would be
    // lost on every exit.  std::atexit runs before static destruction,
    // while the exporter's gRPC machinery is still alive.
    std::atexit(&Tracer::shutdown_provider);
  } else {
    ldout(_cct, 3) << "tracer provider " << current.get() << " is already "
                    << "installed by the embedding application or another "
                    << "component, adopting it for library: " << library_name
                    << dendl;
  }

  auto provider = opentelemetry::trace::Provider::GetTracerProvider();
  ldout(_cct, 3) << "Using tracer provider " << provider.get() << " (service: " << provider_service_name << ") for library: " << library_name << dendl;
  tracer = provider->GetTracer(library_name, OPENTELEMETRY_SDK_VERSION);
}

void Tracer::shutdown_provider()
{
  std::lock_guard<std::mutex> lock(provider_config_mutex);
  if (!installed_provider) {
    return;
  }
  // Shutdown() drains the batch processor's and joins its worker thread. 
  installed_provider->Shutdown();
  installed_provider.reset();
}

void Tracer::set_root_service_name(std::string_view name) {
  std::lock_guard<std::mutex> lock(provider_config_mutex);
  
  if (root_service_name_set) {
    // Already set - this is an error
    throw std::runtime_error(
      std::string("Root service name already set to '") + root_service_name +
      "', cannot set to '" + std::string(name) + "'");
  }
  
  root_service_name = std::string(name);
  root_service_name_set = true;
}

std::string Tracer::get_root_service_name() {
  std::lock_guard<std::mutex> lock(provider_config_mutex);
  return root_service_name;
}

bool Tracer::has_root_service_name() {
  std::lock_guard<std::mutex> lock(provider_config_mutex);
  return root_service_name_set;
}

void Tracer::set_resource_attribute(std::string_view key, std::string_view value) {
  std::lock_guard<std::mutex> lock(provider_config_mutex);
  resource_attributes[std::string(key)] = std::string(value);
}

otel_span_ref Tracer::start_trace(opentelemetry::nostd::string_view trace_name) {
  ceph_assert(cct);
  if (is_enabled()) {
    ceph_assert(tracer);
    ldout(cct, 20) << "start trace for " << trace_name << " " << dendl;
    return tracer->StartSpan(trace_name);
  }
  return noop_span();
}

otel_span_ref Tracer::start_trace(opentelemetry::nostd::string_view trace_name, bool trace_is_enabled) {
  ceph_assert(cct);
  ldout(cct, 20) << "start trace enabled " << trace_is_enabled << " " << dendl;
  if (trace_is_enabled) {
    ceph_assert(tracer);
    ldout(cct, 20) << "start trace for " << trace_name << " " << dendl;
    return tracer->StartSpan(trace_name);
  }
  return noop_span();
}

// WARNING: When working with Messages, do NOT use Message::trace as parent_span!
// Message::trace is NOT serialized over the network and will be noop_span on the
// receiving side (IsRecording() will return false). Instead, use the overload that
// takes otel_span_context_t and pass Message::otel_trace, which contains the serialized
// span context (trace_id, span_id) needed to create proper child spans.
otel_span_ref Tracer::add_span(opentelemetry::nostd::string_view span_name, const otel_span_ref& parent_span) {
  if (is_enabled() && parent_span && parent_span->IsRecording()) {
    opentelemetry::trace::StartSpanOptions span_opts;
    span_opts.parent = parent_span->GetContext();
    ldout(cct, 20) << "adding span " << span_name << " " << dendl;
    return tracer->StartSpan(span_name, span_opts);
  }
  return noop_span();
}

otel_span_ref Tracer::add_span(opentelemetry::nostd::string_view span_name, const otel_span_context_t& parent_ctx) {
  if (is_enabled() && parent_ctx.IsValid()) {
    ceph_assert(tracer);
    opentelemetry::trace::StartSpanOptions span_opts;
    span_opts.parent = parent_ctx;
    ldout(cct, 20) << "adding span " << span_name << " " << dendl;
    return tracer->StartSpan(span_name, span_opts);
  }
  return noop_span();
}

bool Tracer::is_enabled() const {
  if (!cct) [[unlikely]] {
    return false;
  }
  return cct->_conf->jaeger_tracing_enable;
}

void encode(const otel_span_context_t& span_ctx, bufferlist& bl, uint64_t f) {
  ENCODE_START(1, 1, bl);
  using namespace opentelemetry;
  using namespace trace;
  auto is_valid = span_ctx.IsValid();
  encode(is_valid, bl);
  if (is_valid) {
    encode_nohead(std::string_view(reinterpret_cast<const char*>(span_ctx.trace_id().Id().data()), TraceIdkSize), bl);
    encode_nohead(std::string_view(reinterpret_cast<const char*>(span_ctx.span_id().Id().data()), SpanIdkSize), bl);
    encode(span_ctx.trace_flags().flags(), bl);
  }
  ENCODE_FINISH(bl);
}

void decode(otel_span_context_t& span_ctx, bufferlist::const_iterator& bl) {
  using namespace opentelemetry;
  using namespace trace;
  DECODE_START(1, bl);
  bool is_valid;
  decode(is_valid, bl);
  if (is_valid) {
    std::array<uint8_t, TraceIdkSize> trace_id;
    std::array<uint8_t, SpanIdkSize> span_id;
    uint8_t flags;
    decode(trace_id, bl);
    decode(span_id, bl);
    decode(flags, bl);
    span_ctx = SpanContext(
      TraceId(nostd::span<uint8_t, TraceIdkSize>(trace_id)),
      SpanId(nostd::span<uint8_t, SpanIdkSize>(span_id)),
      TraceFlags(flags),
      true);
  }
  DECODE_FINISH(bl);
}

} // namespace TOPNSPC::tracing

#else  // !HAVE_JAEGER

namespace TOPNSPC::tracing {

void encode(const otel_span_context_t& span_ctx, bufferlist& bl, uint64_t f) {
  ENCODE_START(1, 1, bl);
  // jaeger is missing, set "is_valid" to false.
  bool is_valid = false;
  encode(is_valid, bl);
  ENCODE_FINISH(bl);
}

void decode(otel_span_context_t& span_ctx, bufferlist::const_iterator& bl) {
  DECODE_START(254, bl);
  // jaeger is missing, consume the buffer but do not decode it.
  DECODE_FINISH(bl);
}

} // namespace TOPNSPC::tracing

#endif // !HAVE_JAEGER
