/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/channels/channel_packet_dispatcher.hpp"

#include "runtime/channels/channel_handler_entry.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"

#include <exception>
#include <optional>
#include <utility>
#include <functional>
#include <string_view>

namespace zlink::framework::detail
{

namespace
{

/// Builds the inbound context once from the decoded envelope so request, send and publish handlers
/// see the same universal fields.
inbound_message_context_t make_inbound_context (std::string_view channel_name,
                                                runtime::messaging::envelope_header_t &header,
                                                std::function<void ()> before_application_handler,
                                                std::chrono::system_clock::time_point received_at)
{
    inbound_message_context_t inbound{.message = {.received_at = received_at}};
    inbound.message.channel_name = channel_name;
    inbound.message.packet_name = header.message_name;
    inbound.message.content_type = std::move (header.content_type);
    inbound.message.metadata = message_metadata_t (std::move (header.metadata).take_values ());
    if (!header.correlation_id.empty ()) {
        inbound.message.correlation_id = header.correlation_id;
    }
    if (header.topic) {
        inbound.topic = *header.topic;
    }
    inbound.source = header.source;
    inbound.before_application_handler = std::move (before_application_handler);
    return inbound;
}

} // namespace

channel_packet_dispatcher_t::channel_packet_dispatcher_t (channel_runtime_t runtime) :
    _runtime (std::move (runtime))
{
}

result_t<runtime::messaging::message_parts_t> channel_packet_dispatcher_t::dispatch_server_message (
  std::string channel_name,
  runtime::messaging::message_parts_t parts,
  service_provider_t &services,
  serializer_registry_t &serializers,
  const handler_registry_t &handlers,
  std::function<void ()> before_application_handler,
  std::chrono::system_clock::time_point received_at) const
{
    return dispatch_server_message_in_handler (
             std::move (channel_name), std::move (parts), services, serializers, handlers,
             std::move (before_application_handler), {}, nullptr, {}, received_at)
      .result ();
}

namespace
{
runtime::messaging::message_parts_t
encode_reply_record (const runtime::messaging::envelope_header_t &header,
                     const zlink::message_t &body)
{
    return runtime::messaging::message_parts_t::single (
      runtime::messaging::envelope_codec_t{}.encode_channel_record (header, body.bytes ()));
}

result_t<runtime::messaging::message_parts_t>
complete_channel_request (const channel_runtime_t &runtime,
                          std::string channel_name,
                          const runtime::messaging::envelope_header_t &header,
                          const result_t<zlink::message_t> &reply)
{
    message_flow_tracer_t flow (runtime.dispatch_options_ref ());
    channel_reply_writer_t writer;
    if (!reply) {
        framework_exception_t error (
          reply.error_kind (), reply.error () ? reply.error ()->what () : "channel request failed");
        dispatch_error_reporter_t (runtime.dispatch_options_ref ()).report_lazy ([&] {
            return message_dispatch_error_event_t{
              dispatch_error_surface_t::channel,
              dispatch_message_kind_t::request,
              dispatch_reason_from_error (reply.error ()),
              dispatch_error_action_t::reply_error,
              header.message_name,
              channel_name,
              header.topic,
              std::nullopt,
              std::nullopt,
              std::nullopt,
              header.correlation_id,
              reply.error () ? std::make_exception_ptr (*reply.error ()) : std::exception_ptr{}};
        });
        return result_t<runtime::messaging::message_parts_t>::success (
          writer.reply_error_record (channel_name, header, error));
    }
    if (flow.enabled_for (message_flow_outcome_t::replied)) {
        flow.trace (message_flow_outcome_t::replied,
                    header.flow_id ? std::string_view (*header.flow_id) : std::string_view{}, [&] {
                        message_flow_event_t event{message_flow_outcome_t::replied,
                                                   dispatch_error_surface_t::channel,
                                                   dispatch_message_kind_t::response,
                                                   header.message_name,
                                                   channel_name,
                                                   header.topic,
                                                   header.correlation_id,
                                                   std::nullopt,
                                                   std::nullopt,
                                                   std::nullopt,
                                                   std::nullopt};
                        event.flow_id = header.flow_id;
                        event.flow_origin = header.flow_origin;
                        return event;
                    });
    }
    return result_t<runtime::messaging::message_parts_t>::success (
      encode_reply_record (writer.create_reply_header (runtime::messaging::message_kind_t::response,
                                                       std::move (channel_name), header),
                           reply.value ()));
}

result_t<runtime::messaging::message_parts_t>
complete_channel_send (const channel_runtime_t &runtime,
                       const std::string &channel_name,
                       const runtime::messaging::envelope_header_t &header,
                       dispatch_message_kind_t inbound_kind,
                       const result_t<zlink::message_t> &result)
{
    if (!result) {
        dispatch_error_reporter_t (runtime.dispatch_options_ref ()).report_lazy ([&] {
            return message_dispatch_error_event_t{
              dispatch_error_surface_t::channel,
              inbound_kind,
              dispatch_reason_from_error (result.error ()),
              dispatch_error_action_t::drop,
              header.message_name,
              channel_name,
              header.topic,
              std::nullopt,
              std::nullopt,
              std::nullopt,
              header.correlation_id,
              result.error () ? std::make_exception_ptr (*result.error ()) : std::exception_ptr{}};
        });
        return result_t<runtime::messaging::message_parts_t>::success (
          runtime::messaging::message_parts_t{});
    }
    message_flow_tracer_t flow (runtime.dispatch_options_ref ());
    if (inbound_kind != dispatch_message_kind_t::publish
        && flow.enabled_for (message_flow_outcome_t::completed)) {
        flow.trace (message_flow_outcome_t::completed,
                    header.flow_id ? std::string_view (*header.flow_id) : std::string_view{}, [&] {
                        message_flow_event_t event{message_flow_outcome_t::completed,
                                                   dispatch_error_surface_t::channel,
                                                   inbound_kind,
                                                   header.message_name,
                                                   channel_name,
                                                   header.topic,
                                                   header.correlation_id,
                                                   std::nullopt,
                                                   std::nullopt,
                                                   std::nullopt,
                                                   std::nullopt};
                        event.flow_id = header.flow_id;
                        event.flow_origin = header.flow_origin;
                        return event;
                    });
    }
    return result_t<runtime::messaging::message_parts_t>::success (
      runtime::messaging::message_parts_t{});
}

/// One accepted channel job until its outcome is published. The no-filter entry callback points at
/// `permit`, so a job stays in place until its handler has entered.
template <typename Completion> struct channel_job_t
{
    std::function<void ()> before_application_handler;
    runtime::application_job_queue_t::permit_t permit;
    std::optional<service_scope_t> scope;
    std::optional<Completion> completion;

    /// Settles the permit, then lets `outcome` build, trace and report the result, then publishes it.
    template <typename Outcome>
    result_t<runtime::messaging::message_parts_t>
    finish (Outcome &&outcome, const runtime::messaging::envelope_header_t *header)
    {
        // Still owned here only when no handler invocation took it over.
        before_application_handler = {};
        permit.release_without_handler ();
        result_t<runtime::messaging::message_parts_t> result = outcome ();
        auto publish = std::exchange (completion, std::nullopt);
        auto finished_scope = std::exchange (scope, std::nullopt);
        if (publish)
            (*publish) (result, header);
        return result;
    }
};

/// Members end in reverse order: the reply path is gone before the record leaves the in-flight count.
struct client_server_completion_t
{
    runtime::client_server::client_server_dispatch_queue_t::active_guard_t active;
    std::optional<zlink::routing_id_t> routing_id;
    std::optional<zlink::reply_token_t> reply_token;
    channel_packet_dispatcher_t::client_server_dispatch_sink_t sink;

    void operator() (const result_t<runtime::messaging::message_parts_t> &result,
                     const runtime::messaging::envelope_header_t *header)
    {
        if (sink.complete)
            sink.complete (sink.context, std::move (routing_id), std::move (reply_token), result,
                           *header);
    }
};

dispatch_message_kind_t dispatch_kind_of (const runtime::messaging::envelope_header_t &header)
{
    switch (header.kind) {
        case runtime::messaging::message_kind_t::request:
            return dispatch_message_kind_t::request;
        case runtime::messaging::message_kind_t::publish:
            return dispatch_message_kind_t::publish;
        default:
            return dispatch_message_kind_t::send;
    }
}

result_t<runtime::messaging::message_parts_t>
complete_channel_message (const channel_runtime_t &runtime,
                          const std::string &channel_name,
                          const runtime::messaging::envelope_header_t &header,
                          dispatch_message_kind_t kind,
                          const result_t<zlink::message_t> &handled)
{
    return kind == dispatch_message_kind_t::request
             ? complete_channel_request (runtime, channel_name, header, handled)
             : complete_channel_send (runtime, channel_name, header, kind, handled);
}

template <typename Completion>
task_t<runtime::messaging::message_parts_t>
await_channel_handler (const channel_runtime_t &runtime,
                       std::string channel_name,
                       runtime::messaging::envelope_header_t header,
                       dispatch_message_kind_t kind,
                       channel_job_t<Completion> job,
                       runtime::offload_executor_t::retained_work_t physical_work,
                       task_t<zlink::message_t> pending)
{
    try {
        message_flow_tracer_t flow (runtime.dispatch_options_ref ());
        auto flow_scope = runtime::flow_context_t::enter (
          header.flow_id, header.flow_origin, flow.mode (), flow_origin_t::inbound, std::nullopt);
        std::optional<result_t<zlink::message_t>> handled;
        try {
            handled.emplace (result_t<zlink::message_t>::success (co_await pending));
        }
        catch (const framework_exception_t &error) {
            handled.emplace (detail::result_access_t::failure<zlink::message_t> (error));
        }
        co_return job.finish (
          [&] { return complete_channel_message (runtime, channel_name, header, kind, *handled); },
          &header);
    }
    catch (...) {
        co_return job.finish (
          [] { return current_exception_result<runtime::messaging::message_parts_t> (); }, &header);
    }
}

/// The outcome of a handler that finished in this call, or the task of one that suspended.
struct channel_dispatch_t
{
    std::optional<result_t<runtime::messaging::message_parts_t>> finished;
    std::optional<task_t<runtime::messaging::message_parts_t>> suspended;
};

/// Runs one decoded record. `header` may view the wire in `body`. A filter takes the body with it, so
/// a filtered dispatch owns its header first; otherwise the body stays with the caller.
template <typename Completion>
channel_dispatch_t run_channel_handler (const channel_runtime_t &runtime,
                                        const std::string &channel_name,
                                        runtime::messaging::envelope_header_t &header,
                                        zlink::message_t &&body,
                                        service_provider_t &services,
                                        serializer_registry_t &serializers,
                                        const handler_registry_t &handlers,
                                        channel_job_t<Completion> &job,
                                        runtime::offload_executor_t *executor,
                                        std::chrono::system_clock::time_point received_at,
                                        std::optional<payload_slice_t> payload = std::nullopt)
{
    try {
        const auto kind = dispatch_kind_of (header);
        message_flow_tracer_t flow (runtime.dispatch_options_ref ());
        auto flow_scope = runtime::flow_context_t::enter (
          header.flow_id, header.flow_origin, flow.mode (), flow_origin_t::inbound, std::nullopt);
        if (kind == dispatch_message_kind_t::send
            && header.kind != runtime::messaging::message_kind_t::command)
            return {job.finish (
                      [] {
                          return result_t<runtime::messaging::message_parts_t>::failure (
                            framework_error_kind_t::protocol_error,
                            "unsupported channel message kind");
                      },
                      &header),
                    std::nullopt};
        const bool filtered = runtime.has_handler_filters (handlers);
        if (filtered)
            header.ensure_owned ();
        if (job.permit)
            job.before_application_handler = permit_handler_entry (job.permit, filtered);
        job.before_application_handler =
          trace_handler_entry (std::move (job.before_application_handler),
                               runtime.dispatch_options_ref (), header, channel_name, kind);
        std::optional<result_t<zlink::message_t>> handled;
        try {
            const std::string_view topic =
              header.topic ? std::string_view (*header.topic) : std::string_view{};
            auto &invocation_services = job.scope ? job.scope->provider () : services;
            auto inbound = make_inbound_context (
              channel_name, header, std::move (job.before_application_handler), received_at);
            inbound.payload = payload;
            auto pending =
              kind == dispatch_message_kind_t::request
                ? runtime.dispatch_request_in_handler (channel_name, topic, header.message_name,
                                                       invocation_services, serializers, handlers,
                                                       std::move (body), std::move (inbound))
                : runtime.dispatch_send_in_handler (channel_name, topic, header.message_name,
                                                    invocation_services, serializers, handlers,
                                                    std::move (body), std::move (inbound));
            if (!pending.await_ready ()) {
                header.ensure_owned ();
                auto physical_work = executor ? executor->retain_internal_work ()
                                              : runtime::offload_executor_t::retained_work_t{};
                return {std::nullopt,
                        await_channel_handler<Completion> (
                          runtime, channel_name, std::move (header), kind, std::move (job),
                          std::move (physical_work), std::move (pending))};
            }
            handled.emplace (std::move (pending).result ());
        }
        catch (const framework_exception_t &error) {
            handled.emplace (detail::result_access_t::failure<zlink::message_t> (error));
        }
        return {job.finish (
                  [&] {
                      return complete_channel_message (runtime, channel_name, header, kind,
                                                       *handled);
                  },
                  &header),
                std::nullopt};
    }
    catch (...) {
        return {job.finish (
                  [] { return current_exception_result<runtime::messaging::message_parts_t> (); },
                  &header),
                std::nullopt};
    }
}
} // namespace

void channel_packet_dispatcher_t::dispatch_client_server_message_in_handler (
  const std::string &channel_name,
  runtime::messaging::envelope_header_t &&header,
  zlink::message_t &&body,
  service_provider_t &services,
  serializer_registry_t &serializers,
  const handler_registry_t &handlers,
  runtime::application_job_queue_t::permit_t &&permit,
  runtime::client_server::client_server_dispatch_queue_t::active_guard_t &&active,
  std::optional<zlink::routing_id_t> &&routing_id,
  std::optional<zlink::reply_token_t> &&reply_token,
  std::optional<service_scope_t> &&scope,
  runtime::offload_executor_t *executor,
  client_server_dispatch_sink_t sink,
  std::chrono::system_clock::time_point received_at,
  std::optional<payload_slice_t> payload) const
{
    channel_job_t<client_server_completion_t> job{
      {},
      std::move (permit),
      std::move (scope),
      client_server_completion_t{std::move (active), std::move (routing_id),
                                 std::move (reply_token), sink}};
    static_cast<void> (run_channel_handler (_runtime, channel_name, header, std::move (body),
                                            services, serializers, handlers, job, executor,
                                            received_at, payload));
}

task_t<runtime::messaging::message_parts_t>
channel_packet_dispatcher_t::dispatch_server_message_in_handler (
  std::string channel_name,
  runtime::messaging::message_parts_t &&incoming_parts,
  service_provider_t &services,
  serializer_registry_t &serializers,
  const handler_registry_t &handlers,
  std::function<void ()> incoming_before,
  std::optional<service_scope_t> incoming_scope,
  runtime::offload_executor_t *executor,
  channel_completion_t incoming_complete,
  std::chrono::system_clock::time_point received_at) const
{
    auto parts = std::move (incoming_parts);
    channel_job_t<channel_completion_t> job{std::exchange (incoming_before, {}),
                                            {},
                                            std::exchange (incoming_scope, std::nullopt),
                                            std::nullopt};
    if (incoming_complete)
        job.completion.emplace (std::exchange (incoming_complete, {}));
    using dispatched_t = task_t<runtime::messaging::message_parts_t>;
    try {
        runtime::messaging::envelope_codec_t codec;
        message_flow_tracer_t flow (_runtime.dispatch_options_ref ());
        auto header = codec.decode_header (parts, flow.flow_tracing ());
        if (!header) {
            return dispatched_t (job.finish (
              [&] {
                  return detail::propagate_failure<runtime::messaging::message_parts_t> (
                    header, "channel envelope header decode failed");
              },
              nullptr));
        }
        auto body = codec.take_body (parts);
        if (!body) {
            const auto body_failure = [&] () -> result_t<runtime::messaging::message_parts_t> {
                const auto kind = dispatch_kind_of (header.value ());
                const bool request = kind == dispatch_message_kind_t::request;
                dispatch_error_reporter_t (_runtime.dispatch_options_ref ()).report_lazy ([&] {
                    return message_dispatch_error_event_t{
                      dispatch_error_surface_t::channel,
                      kind,
                      dispatch_error_reason_t::payload_decode_failed,
                      request ? dispatch_error_action_t::reply_error
                              : dispatch_error_action_t::drop,
                      header.value ().message_name,
                      channel_name,
                      header.value ().topic,
                      std::nullopt,
                      std::nullopt,
                      std::nullopt,
                      header.value ().correlation_id,
                      body.error () ? std::make_exception_ptr (*body.error ())
                                    : std::exception_ptr{}};
                });
                if (!request)
                    return detail::propagate_failure<runtime::messaging::message_parts_t> (
                      body, "channel body decode failed");
                const framework_exception_t error (body.error_kind (),
                                                   body.error () ? body.error ()->what ()
                                                                 : "channel body decode failed");
                return result_t<runtime::messaging::message_parts_t>::success (
                  channel_reply_writer_t{}.reply_error_record (channel_name, header.value (),
                                                               error));
            };
            return dispatched_t (job.finish (body_failure, &header.value ()));
        }
        auto dispatched =
          run_channel_handler (_runtime, channel_name, header.value (), std::move (body.value ()),
                               services, serializers, handlers, job, executor, received_at);
        return dispatched.suspended ? std::move (*dispatched.suspended)
                                    : dispatched_t (std::move (*dispatched.finished));
    }
    catch (...) {
        return dispatched_t (job.finish (
          [] { return current_exception_result<runtime::messaging::message_parts_t> (); },
          nullptr));
    }
}

} // namespace zlink::framework::detail
