/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/channels/channel_packet_dispatcher.hpp"

#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/handlers/handler_registry_runtime.hpp"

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
    inbound.topic = header.topic.value_or ("");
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
    std::vector<zlink::message_t> parts;
    parts.push_back (
      runtime::messaging::envelope_codec_t{}.encode_channel_record (header, body.bytes ()));
    return runtime::messaging::message_parts_t (std::move (parts));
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
                       const result_t<void> &result)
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

task_t<runtime::messaging::message_parts_t> await_pending_channel_request (
  const channel_runtime_t &runtime,
  std::string channel_name,
  runtime::messaging::envelope_header_t header,
  std::optional<service_scope_t> scope,
  runtime::offload_executor_t::retained_work_t physical_work,
  std::function<void (const result_t<runtime::messaging::message_parts_t> &,
                      const runtime::messaging::envelope_header_t &)> complete,
  task_t<zlink::message_t> pending)
{
    auto finish_result = [&] (result_t<runtime::messaging::message_parts_t> result) {
        auto finish = std::exchange (complete, {});
        auto finished_scope = std::exchange (scope, std::nullopt);
        if (finish)
            finish (result, header);
        return result;
    };
    try {
        message_flow_tracer_t flow (runtime.dispatch_options_ref ());
        auto flow_scope = runtime::flow_context_t::enter (
          header.flow_id, header.flow_origin, flow.mode (), flow_origin_t::inbound, std::nullopt);
        std::optional<result_t<zlink::message_t>> reply;
        try {
            reply.emplace (result_t<zlink::message_t>::success (co_await pending));
        }
        catch (const framework_exception_t &error) {
            reply.emplace (detail::result_access_t::failure<zlink::message_t> (error));
        }
        co_return finish_result (
          complete_channel_request (runtime, std::move (channel_name), header, *reply));
    }
    catch (...) {
        co_return finish_result (current_exception_result<runtime::messaging::message_parts_t> ());
    }
}

task_t<runtime::messaging::message_parts_t> await_pending_channel_send (
  const channel_runtime_t &runtime,
  std::string channel_name,
  runtime::messaging::envelope_header_t header,
  dispatch_message_kind_t inbound_kind,
  std::optional<service_scope_t> scope,
  runtime::offload_executor_t::retained_work_t physical_work,
  std::function<void (const result_t<runtime::messaging::message_parts_t> &,
                      const runtime::messaging::envelope_header_t &)> complete,
  task_t<zlink::message_t> pending)
{
    auto finish_result = [&] (result_t<runtime::messaging::message_parts_t> result) {
        auto finish = std::exchange (complete, {});
        auto finished_scope = std::exchange (scope, std::nullopt);
        if (finish)
            finish (result, header);
        return result;
    };
    try {
        message_flow_tracer_t flow (runtime.dispatch_options_ref ());
        auto flow_scope = runtime::flow_context_t::enter (
          header.flow_id, header.flow_origin, flow.mode (), flow_origin_t::inbound, std::nullopt);
        auto result = result_t<void>::success ();
        try {
            static_cast<void> (co_await pending);
        }
        catch (const framework_exception_t &error) {
            result = detail::result_access_t::failure<void> (error);
        }
        co_return finish_result (
          complete_channel_send (runtime, channel_name, header, inbound_kind, result));
    }
    catch (...) {
        co_return finish_result (current_exception_result<runtime::messaging::message_parts_t> ());
    }
}

task_t<runtime::messaging::message_parts_t> dispatch_decoded_channel_message (
  const channel_runtime_t &runtime,
  std::string channel_name,
  runtime::messaging::envelope_header_t header,
  zlink::message_t body,
  service_provider_t &services,
  serializer_registry_t &serializers,
  const handler_registry_t &handlers,
  std::function<void ()> before_application_handler,
  std::optional<service_scope_t> scope,
  runtime::offload_executor_t *executor,
  std::function<void (const result_t<runtime::messaging::message_parts_t> &,
                      const runtime::messaging::envelope_header_t &)> complete,
  std::chrono::system_clock::time_point received_at)
{
    auto &invocation_services = scope ? scope->provider () : services;
    auto finish_result = [&] (result_t<runtime::messaging::message_parts_t> result) {
        auto finish = std::exchange (complete, {});
        auto finished_scope = std::exchange (scope, std::nullopt);
        if (finish)
            finish (result, header);
        return task_t<runtime::messaging::message_parts_t> (std::move (result));
    };
    try {
        message_flow_tracer_t flow (runtime.dispatch_options_ref ());
        const auto inbound_kind = [&] {
            switch (header.kind) {
                case runtime::messaging::message_kind_t::request:
                    return dispatch_message_kind_t::request;
                case runtime::messaging::message_kind_t::publish:
                    return dispatch_message_kind_t::publish;
                default:
                    return dispatch_message_kind_t::send;
            }
        }();
        auto flow_scope = runtime::flow_context_t::enter (
          header.flow_id, header.flow_origin, flow.mode (), flow_origin_t::inbound, std::nullopt);
        if (inbound_kind != dispatch_message_kind_t::publish
            && flow.enabled_for (message_flow_outcome_t::dispatched)) {
            before_application_handler = [before = std::move (before_application_handler),
                                          &options = runtime.dispatch_options_ref (),
                                          header_copy = header, channel_name, inbound_kind] {
                if (before)
                    before ();
                message_flow_tracer_t active_flow (options);
                if (active_flow.enabled_for (message_flow_outcome_t::dispatched)) {
                    active_flow.trace (message_flow_outcome_t::dispatched,
                                       header_copy.flow_id ? std::string_view (*header_copy.flow_id)
                                                           : std::string_view{},
                                       [&] {
                                           message_flow_event_t event{
                                             message_flow_outcome_t::dispatched,
                                             dispatch_error_surface_t::channel,
                                             inbound_kind,
                                             header_copy.message_name,
                                             channel_name,
                                             header_copy.topic,
                                             header_copy.correlation_id,
                                             std::nullopt,
                                             std::nullopt,
                                             std::nullopt,
                                             std::nullopt};
                                           event.flow_id = header_copy.flow_id;
                                           event.flow_origin = header_copy.flow_origin;
                                           return event;
                                       });
                }
            };
        }

        if (header.kind == runtime::messaging::message_kind_t::request) {
            std::optional<result_t<zlink::message_t>> reply;
            try {
                const std::string_view topic =
                  header.topic ? std::string_view (*header.topic) : std::string_view{};
                auto pending = runtime.dispatch_request_in_handler (
                  channel_name, topic, std::string_view (header.message_name),
                  invocation_services, serializers, handlers, std::move (body),
                  make_inbound_context (channel_name, header, before_application_handler,
                                        received_at));
                if (!pending.await_ready ()) {
                    auto physical_work = executor ? executor->retain_internal_work ()
                                                  : runtime::offload_executor_t::retained_work_t{};
                    return await_pending_channel_request (
                      runtime, std::move (channel_name), std::move (header), std::move (scope),
                      std::move (physical_work), std::move (complete), std::move (pending));
                }
                reply.emplace (std::move (pending).result ());
            }
            catch (const framework_exception_t &error) {
                reply.emplace (detail::result_access_t::failure<zlink::message_t> (error));
            }
            return finish_result (
              complete_channel_request (runtime, std::move (channel_name), header, *reply));
        }

        if (header.kind == runtime::messaging::message_kind_t::command
            || header.kind == runtime::messaging::message_kind_t::publish) {
            auto result = result_t<void>::success ();
            try {
                const std::string_view topic =
                  header.topic ? std::string_view (*header.topic) : std::string_view{};
                auto pending = runtime.dispatch_send_in_handler (
                  channel_name, topic, std::string_view (header.message_name),
                  invocation_services, serializers, handlers, std::move (body),
                  make_inbound_context (channel_name, header, before_application_handler,
                                        received_at));
                if (!pending.await_ready ()) {
                    auto physical_work = executor ? executor->retain_internal_work ()
                                                  : runtime::offload_executor_t::retained_work_t{};
                    return await_pending_channel_send (runtime, std::move (channel_name),
                                                       std::move (header), inbound_kind,
                                                       std::move (scope), std::move (physical_work),
                                                       std::move (complete), std::move (pending));
                }
                auto completed = std::move (pending).result ();
                if (!completed)
                    result = detail::result_access_t::failure<void> (completed.exception ());
            }
            catch (const framework_exception_t &error) {
                result = detail::result_access_t::failure<void> (error);
            }
            return finish_result (
              complete_channel_send (runtime, channel_name, header, inbound_kind, result));
        }

        return finish_result (result_t<runtime::messaging::message_parts_t>::failure (
          framework_error_kind_t::protocol_error, "unsupported channel message kind"));
    }
    catch (...) {
        return finish_result (current_exception_result<runtime::messaging::message_parts_t> ());
    }
}
} // namespace

task_t<void> await_pending_cs_request (
  const channel_runtime_t &runtime,
  std::string channel_name,
  runtime::messaging::envelope_header_t header,
  std::optional<service_scope_t> scope,
  runtime::offload_executor_t::retained_work_t physical_work,
  runtime::client_server::client_server_dispatch_queue_t::active_guard_t active,
  std::optional<zlink::routing_id_t> routing_id,
  std::optional<zlink::reply_token_t> reply_token,
  channel_packet_dispatcher_t::client_server_dispatch_sink_t sink,
  task_t<zlink::message_t> pending)
{
    auto finish_result = [&] (const result_t<runtime::messaging::message_parts_t> &result) {
        auto finished_scope = std::exchange (scope, std::nullopt);
        auto moved_routing_id = std::exchange (routing_id, std::nullopt);
        auto moved_reply_token = std::exchange (reply_token, std::nullopt);
        if (sink.complete)
            sink.complete (sink.context, std::move (moved_routing_id),
                           std::move (moved_reply_token), result, header);
        moved_reply_token.reset ();
        moved_routing_id.reset ();
        active.reset ();
    };
    try {
        message_flow_tracer_t flow (runtime.dispatch_options_ref ());
        auto flow_scope = runtime::flow_context_t::enter (
          header.flow_id, header.flow_origin, flow.mode (), flow_origin_t::inbound, std::nullopt);
        std::optional<result_t<zlink::message_t>> reply;
        try {
            reply.emplace (result_t<zlink::message_t>::success (co_await pending));
        }
        catch (const framework_exception_t &error) {
            reply.emplace (detail::result_access_t::failure<zlink::message_t> (error));
        }
        finish_result (
          complete_channel_request (runtime, std::move (channel_name), header, *reply));
    }
    catch (...) {
        finish_result (current_exception_result<runtime::messaging::message_parts_t> ());
    }
    co_return;
}

task_t<void> await_pending_cs_send (
  const channel_runtime_t &runtime,
  std::string channel_name,
  runtime::messaging::envelope_header_t header,
  dispatch_message_kind_t inbound_kind,
  std::optional<service_scope_t> scope,
  runtime::offload_executor_t::retained_work_t physical_work,
  runtime::client_server::client_server_dispatch_queue_t::active_guard_t active,
  std::optional<zlink::routing_id_t> routing_id,
  std::optional<zlink::reply_token_t> reply_token,
  channel_packet_dispatcher_t::client_server_dispatch_sink_t sink,
  task_t<zlink::message_t> pending)
{
    auto finish_result = [&] (const result_t<runtime::messaging::message_parts_t> &result) {
        auto finished_scope = std::exchange (scope, std::nullopt);
        auto moved_routing_id = std::exchange (routing_id, std::nullopt);
        auto moved_reply_token = std::exchange (reply_token, std::nullopt);
        if (sink.complete)
            sink.complete (sink.context, std::move (moved_routing_id),
                           std::move (moved_reply_token), result, header);
        moved_reply_token.reset ();
        moved_routing_id.reset ();
        active.reset ();
    };
    try {
        message_flow_tracer_t flow (runtime.dispatch_options_ref ());
        auto flow_scope = runtime::flow_context_t::enter (
          header.flow_id, header.flow_origin, flow.mode (), flow_origin_t::inbound, std::nullopt);
        auto result = result_t<void>::success ();
        try {
            static_cast<void> (co_await pending);
        }
        catch (const framework_exception_t &error) {
            result = detail::result_access_t::failure<void> (error);
        }
        finish_result (complete_channel_send (runtime, channel_name, header, inbound_kind, result));
    }
    catch (...) {
        finish_result (current_exception_result<runtime::messaging::message_parts_t> ());
    }
    co_return;
}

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
  std::size_t payload_offset,
  std::size_t payload_size) const
{
    auto &invocation_services = scope ? scope->provider () : services;
    auto finish_sync = [&] (const result_t<runtime::messaging::message_parts_t> &result) {
        auto finished_scope = std::exchange (scope, std::nullopt);
        auto moved_routing_id = std::exchange (routing_id, std::nullopt);
        auto moved_reply_token = std::exchange (reply_token, std::nullopt);
        if (sink.complete)
            sink.complete (sink.context, std::move (moved_routing_id),
                           std::move (moved_reply_token), result, header);
        moved_reply_token.reset ();
        moved_routing_id.reset ();
        active.reset ();
    };
    try {
        message_flow_tracer_t flow (_runtime.dispatch_options_ref ());
        const auto inbound_kind = [&] {
            switch (header.kind) {
                case runtime::messaging::message_kind_t::request:
                    return dispatch_message_kind_t::request;
                case runtime::messaging::message_kind_t::publish:
                    return dispatch_message_kind_t::publish;
                default:
                    return dispatch_message_kind_t::send;
            }
        }();
        auto flow_scope = runtime::flow_context_t::enter (
          header.flow_id, header.flow_origin, flow.mode (), flow_origin_t::inbound, std::nullopt);

        const bool trace_dispatched = inbound_kind != dispatch_message_kind_t::publish
                                      && flow.enabled_for (message_flow_outcome_t::dispatched);
        std::function<void ()> before_application_handler;
        pending_permit_scope_t permit_scope (trace_dispatched ? nullptr : &permit);
        if (trace_dispatched) {
            std::function<void ()> release_before;
            if (permit) {
                release_before = [job =
                                    std::make_shared<runtime::application_job_queue_t::permit_t> (
                                      std::move (permit))] { job->release_for_handler_entry (); };
            }
            before_application_handler = [before = std::move (release_before),
                                          &options = _runtime.dispatch_options_ref (),
                                          header_copy = header, channel_name, inbound_kind] {
                if (before)
                    before ();
                message_flow_tracer_t active_flow (options);
                if (active_flow.enabled_for (message_flow_outcome_t::dispatched)) {
                    active_flow.trace (message_flow_outcome_t::dispatched,
                                       header_copy.flow_id ? std::string_view (*header_copy.flow_id)
                                                           : std::string_view{},
                                       [&] {
                                           message_flow_event_t event{
                                             message_flow_outcome_t::dispatched,
                                             dispatch_error_surface_t::channel,
                                             inbound_kind,
                                             header_copy.message_name,
                                             channel_name,
                                             header_copy.topic,
                                             header_copy.correlation_id,
                                             std::nullopt,
                                             std::nullopt,
                                             std::nullopt,
                                             std::nullopt};
                                           event.flow_id = header_copy.flow_id;
                                           event.flow_origin = header_copy.flow_origin;
                                           return event;
                                       });
                }
            };
        } else if (permit) {
            // Raw pointer fits inside std::function SBO (zero heap allocation).
            // handler_registry_t invokes this synchronously on the no-filter fast path
            // and promotes permit via pending_permit_scope_t if filters are registered.
            before_application_handler = [p = &permit] {
                if (*p)
                    p->release_for_handler_entry ();
            };
        }

        auto retained_wire = body.copy ();
        if (header.kind == runtime::messaging::message_kind_t::request) {
            std::optional<result_t<zlink::message_t>> reply;
            try {
                detail::inbound_payload_slice_scope_t payload_slice (payload_offset, payload_size);
                const std::string_view topic =
                  header.topic ? std::string_view (*header.topic) : std::string_view{};
                auto pending = _runtime.dispatch_request_in_handler (
                  channel_name, topic, std::string_view (header.message_name), invocation_services,
                  serializers, handlers, std::move (body),
                  make_inbound_context (channel_name, header,
                                        std::move (before_application_handler), received_at));
                if (!pending.await_ready ()) {
                    header.ensure_owned ();
                    auto physical_work = executor ? executor->retain_internal_work ()
                                                  : runtime::offload_executor_t::retained_work_t{};
                    static_cast<void> (await_pending_cs_request (
                      _runtime, channel_name, std::move (header), std::move (scope),
                      std::move (physical_work), std::move (active), std::move (routing_id),
                      std::move (reply_token), sink, std::move (pending)));
                    return;
                }
                reply.emplace (std::move (pending).result ());
            }
            catch (const framework_exception_t &error) {
                reply.emplace (detail::result_access_t::failure<zlink::message_t> (error));
            }
            finish_sync (complete_channel_request (_runtime, channel_name, header, *reply));
            return;
        }

        if (header.kind == runtime::messaging::message_kind_t::command
            || header.kind == runtime::messaging::message_kind_t::publish) {
            auto result = result_t<void>::success ();
            try {
                detail::inbound_payload_slice_scope_t payload_slice (payload_offset, payload_size);
                const std::string_view topic =
                  header.topic ? std::string_view (*header.topic) : std::string_view{};
                auto pending = _runtime.dispatch_send_in_handler (
                  channel_name, topic, std::string_view (header.message_name), invocation_services,
                  serializers, handlers, std::move (body),
                  make_inbound_context (channel_name, header,
                                        std::move (before_application_handler), received_at));
                if (!pending.await_ready ()) {
                    header.ensure_owned ();
                    auto physical_work = executor ? executor->retain_internal_work ()
                                                  : runtime::offload_executor_t::retained_work_t{};
                    static_cast<void> (await_pending_cs_send (
                      _runtime, channel_name, std::move (header), inbound_kind, std::move (scope),
                      std::move (physical_work), std::move (active), std::move (routing_id),
                      std::move (reply_token), sink, std::move (pending)));
                    return;
                }
                auto completed = std::move (pending).result ();
                if (!completed)
                    result = detail::result_access_t::failure<void> (completed.exception ());
            }
            catch (const framework_exception_t &error) {
                result = detail::result_access_t::failure<void> (error);
            }
            finish_sync (
              complete_channel_send (_runtime, channel_name, header, inbound_kind, result));
            return;
        }

        finish_sync (result_t<runtime::messaging::message_parts_t>::failure (
          framework_error_kind_t::protocol_error, "unsupported channel message kind"));
    }
    catch (...) {
        finish_sync (current_exception_result<runtime::messaging::message_parts_t> ());
    }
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
  std::function<void (const result_t<runtime::messaging::message_parts_t> &,
                      const runtime::messaging::message_parts_t &)> incoming_complete,
  std::chrono::system_clock::time_point received_at,
  std::optional<runtime::messaging::envelope_header_t> predecoded_header) const
{
    auto parts = std::move (incoming_parts);
    auto scope = std::move (incoming_scope);
    auto before_application_handler = std::move (incoming_before);
    auto complete = std::move (incoming_complete);
    incoming_scope.reset ();
    incoming_before = {};
    incoming_complete = {};
    auto finish_result = [&] (result_t<runtime::messaging::message_parts_t> result) {
        auto finish = std::exchange (complete, {});
        auto finished_scope = std::exchange (scope, std::nullopt);
        if (finish)
            finish (result, parts);
        return task_t<runtime::messaging::message_parts_t> (std::move (result));
    };
    try {
        runtime::messaging::envelope_codec_t codec;
        message_flow_tracer_t flow (_runtime.dispatch_options_ref ());
        auto header = predecoded_header ? result_t<runtime::messaging::envelope_header_t>::success (
                                            std::move (*predecoded_header))
                                        : codec.decode_header (parts, flow.flow_tracing ());
        if (!header) {
            return finish_result (detail::propagate_failure<runtime::messaging::message_parts_t> (
              header, "channel envelope header decode failed"));
        }
        const auto inbound_kind = [&] {
            switch (header.value ().kind) {
                case runtime::messaging::message_kind_t::request:
                    return dispatch_message_kind_t::request;
                case runtime::messaging::message_kind_t::publish:
                    return dispatch_message_kind_t::publish;
                default:
                    return dispatch_message_kind_t::send;
            }
        }();
        auto body = codec.take_body (parts);
        if (!body) {
            dispatch_error_reporter_t (_runtime.dispatch_options_ref ()).report_lazy ([&] {
                return message_dispatch_error_event_t{
                  dispatch_error_surface_t::channel,
                  inbound_kind,
                  dispatch_error_reason_t::payload_decode_failed,
                  header.value ().kind == runtime::messaging::message_kind_t::request
                    ? dispatch_error_action_t::reply_error
                    : dispatch_error_action_t::drop,
                  header.value ().message_name,
                  channel_name,
                  header.value ().topic,
                  std::nullopt,
                  std::nullopt,
                  std::nullopt,
                  header.value ().correlation_id,
                  body.error () ? std::make_exception_ptr (*body.error ()) : std::exception_ptr{}};
            });
            if (header.value ().kind == runtime::messaging::message_kind_t::request) {
                channel_reply_writer_t writer;
                framework_exception_t error (body.error_kind (), body.error ()
                                                                   ? body.error ()->what ()
                                                                   : "channel body decode failed");
                return finish_result (result_t<runtime::messaging::message_parts_t>::success (
                  writer.reply_error_record (channel_name, header.value (), error)));
            }
            return finish_result (detail::propagate_failure<runtime::messaging::message_parts_t> (
              body, "channel body decode failed"));
        }
        std::function<void (const result_t<runtime::messaging::message_parts_t> &,
                            const runtime::messaging::envelope_header_t &)>
          wrapped_complete;
        if (complete) {
            auto held_parts =
              std::make_shared<runtime::messaging::message_parts_t> (std::move (parts));
            wrapped_complete =
              [finish = std::move (complete), held_parts = std::move (held_parts)] (
                const result_t<runtime::messaging::message_parts_t> &result,
                const runtime::messaging::envelope_header_t &) { finish (result, *held_parts); };
        }
        return dispatch_decoded_channel_message (
          _runtime, std::move (channel_name), std::move (header.value ()),
          std::move (body.value ()), services, serializers, handlers,
          std::move (before_application_handler), std::move (scope), executor,
          std::move (wrapped_complete), received_at);
    }
    catch (...) {
        return finish_result (current_exception_result<runtime::messaging::message_parts_t> ());
    }
}

} // namespace zlink::framework::detail
