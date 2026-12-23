/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/client_server/client_server_location_runtime.hpp"

#include "runtime/channels/channel_handler_entry.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/diagnostics/dispatch_diagnostics_names.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/execution/task_result.hpp"

#include <zlink/Contracts/Messaging/message.hpp>

#include <chrono>
#include <exception>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace zlink::framework::runtime::client_server
{

namespace
{
void report_client_server_dispatch_error (const dispatch_options_t &options,
                                          const std::string &channel_name,
                                          const client_server_record_t &record,
                                          std::string_view packet_name,
                                          dispatch_message_kind_t message_kind,
                                          dispatch_error_action_t action,
                                          const framework_exception_t &error) noexcept
{
    zlink::framework::detail::dispatch_error_reporter_t (options).report_lazy ([&] {
        std::optional<std::string> correlation;
        if (!record.header.correlation_id.empty ())
            correlation = std::string (record.header.correlation_id);
        return message_dispatch_error_event_t{
          dispatch_error_surface_t::channel,
          message_kind,
          zlink::framework::detail::dispatch_reason_from_error (&error),
          action,
          std::string (packet_name),
          channel_name,
          std::nullopt,
          std::nullopt,
          std::nullopt,
          std::nullopt,
          std::move (correlation),
          std::make_exception_ptr (error)};
    });
}
} // namespace

task_t<void> client_server_location_runtime_t::dispatch_server_record (
  std::shared_ptr<raw_client_server_server_t> owner,
  client_server_dispatch_queue_t::active_record_t claimed)
{
    auto &record = claimed.record;
    const auto &channel_name = owner->channel_name ();
    if (_stopping.load (std::memory_order_acquire)) {
        (void) co_await owner->reject_shutting_down (record);
        co_return;
    }
    if (!record.received.is_single_part ())
        co_return;
    auto &header = record.header;
    const bool request = record.received.reply_token ().has_value ();
    const auto kind = request ? dispatch_message_kind_t::request : dispatch_message_kind_t::send;
    const auto &options = _channel_runtime.dispatch_options_ref ();
    std::optional<zlink::message_t> pending_reply;
    std::optional<framework_exception_t> failure;
    {
        detail::message_flow_tracer_t flow (options);
        auto flow_scope = runtime::flow_context_t::enter (
          header.flow_id, header.flow_origin, flow.mode (), flow_origin_t::inbound, std::nullopt);
        std::optional<zlink::framework::detail::service_scope_t> scope;
        try {
            /* Ingress validated the envelope and captured its flow fields. The header may view the
             * wire, which stays in the record unless a filter takes it. */
            const bool filtered = _channel_runtime.has_handler_filters (*_handlers);
            if (filtered)
                header.ensure_owned ();
            const auto received_at = record.received_at == std::chrono::system_clock::time_point{}
                                       ? std::chrono::system_clock::now ()
                                       : record.received_at;
            detail::inbound_message_context_t inbound{.message = {.received_at = received_at}};
            inbound.message.channel_name = channel_name;
            inbound.message.packet_name = header.message_name;
            inbound.message.content_type = header.content_type;
            inbound.message.metadata =
              message_metadata_t (std::move (header.metadata).take_values ());
            if (!header.correlation_id.empty ())
                inbound.message.correlation_id = header.correlation_id;
            inbound.before_application_handler =
              detail::trace_handler_entry (detail::permit_handler_entry (record.permit, filtered),
                                           options, header, channel_name, kind);
            scope.emplace (zlink::framework::detail::service_scope_t::create (
              _services, zlink::framework::detail::service_scope_kind_t::handler_invocation));
            inbound.payload = record.payload;
            auto &message = record.received.first_part ();
            auto pending =
              request ? _channel_runtime.dispatch_request_in_handler (
                          channel_name, {}, header.message_name, scope->provider (), *_serializers,
                          *_handlers, std::move (message), std::move (inbound))
                      : _channel_runtime.dispatch_send_in_handler (
                          channel_name, {}, header.message_name, scope->provider (), *_serializers,
                          *_handlers, std::move (message), std::move (inbound));
            auto handled = co_await pending;
            if (request)
                pending_reply.emplace (std::move (handled));
            else if (flow.enabled_for (message_flow_outcome_t::completed)) {
                flow.trace (
                  message_flow_outcome_t::completed,
                  header.flow_id ? std::string_view (*header.flow_id) : std::string_view{}, [&] {
                      message_flow_event_t event{
                        message_flow_outcome_t::completed,
                        dispatch_error_surface_t::channel,
                        dispatch_message_kind_t::send,
                        header.message_name,
                        channel_name,
                        std::nullopt,
                        header.correlation_id.empty ()
                          ? std::nullopt
                          : std::optional<std::string> (header.correlation_id),
                        std::nullopt,
                        std::nullopt,
                        std::nullopt,
                        std::nullopt};
                      event.flow_id = header.flow_id;
                      event.flow_origin = header.flow_origin;
                      return event;
                  });
            }
        }
        catch (const framework_exception_t &error) {
            failure = error;
        }
        catch (const std::exception &error) {
            failure.emplace (framework_error_kind_t::internal_failure, error.what ());
        }
        catch (...) {
            failure.emplace (framework_error_kind_t::internal_failure,
                             "ClientServer dispatch failed");
        }
        // Still owned here only when no handler invocation took it over.
        record.permit.release_without_handler ();
        // The failure is reported before the handler scope closes.
        if (failure) {
            pending_reply.reset ();
            report_client_server_dispatch_error (
              options, channel_name, record,
              header.message_name.empty () ? zlink::framework::detail::diagnostic_absent_value
                                           : std::string_view (header.message_name),
              kind, request ? dispatch_error_action_t::reply_error : dispatch_error_action_t::drop,
              *failure);
        }
    }
    if (request) {
        detail::message_flow_tracer_t flow (_channel_runtime.dispatch_options_ref ());
        if (flow.enabled_for (message_flow_outcome_t::replied)) {
            flow.trace (
              message_flow_outcome_t::replied,
              header.flow_id ? std::string_view (*header.flow_id) : std::string_view{}, [&] {
                  message_flow_event_t event{message_flow_outcome_t::replied,
                                             dispatch_error_surface_t::channel,
                                             header.kind == messaging::message_kind_t::request
                                               ? dispatch_message_kind_t::request
                                               : dispatch_message_kind_t::send,
                                             header.message_name,
                                             channel_name,
                                             std::nullopt,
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
    }
    try {
        if (pending_reply)
            (void) co_await owner->reply (
              record, std::move (*pending_reply),
              runtime::messaging::envelope_codec_t::default_content_type);
        else if (request && failure)
            (void) co_await owner->reply (record, *failure);
    }
    catch (...) {
        detail::dispatch_error_reporter_t (_channel_runtime.dispatch_options_ref ())
          .report_lazy ([&] {
              return message_dispatch_error_event_t{dispatch_error_surface_t::channel,
                                                    dispatch_message_kind_t::request,
                                                    dispatch_error_reason_t::reply_path_missing,
                                                    dispatch_error_action_t::drop,
                                                    std::nullopt,
                                                    channel_name,
                                                    std::nullopt,
                                                    std::nullopt,
                                                    std::nullopt,
                                                    std::nullopt,
                                                    std::nullopt,
                                                    std::current_exception ()};
          });
    }
    co_return;
}

boost::asio::awaitable<result_t<void>> client_server_location_runtime_t::drain_server_owner (
  std::shared_ptr<raw_client_server_server_t> owner)
{
    auto &queue = owner->queue ();
    const auto deadline = std::chrono::steady_clock::now () + dispatch_limits::owner_time_budget;
    bool first = true;
    for (;;) {
        auto claimed = queue.try_pop (first);
        first = false;
        if (!claimed)
            break;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (_after_claim_hook_for_tests)
            _after_claim_hook_for_tests ();
#endif
        // The hot task enters the pipeline in FIFO order and holds claimed->active
        // through its physical reply terminal.
        auto terminal = [&] {
            // A suspended record retains its own flow through task continuations.
            // Restore the drain context before entering the next pipeline.
            runtime::flow_context_t::scope_t flow_scope (runtime::flow_context_t::current ());
            return dispatch_server_record (owner, std::move (*claimed));
        }();
        detail::observe_task_terminal (terminal, [this] (const result_t<void> &result) {
            if (!result)
                _channel_runtime.runtime_failures ()->report (result.exception ());
        });
        if (std::chrono::steady_clock::now () >= deadline)
            break;
    }
    co_return result_t<void>::success ();
}

} // namespace zlink::framework::runtime::client_server
