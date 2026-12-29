/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/messaging/application_failure.hpp"
#include "runtime/client_server/client_server_location_runtime.hpp"

#include "runtime/execution/task_result.hpp"
#include "runtime/diagnostics/topology_projection.hpp"
#include "runtime/execution/infrastructure_wait_guard.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/client_server/client_server_failure_mapper.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/dispatch_diagnostics_names.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/configuration/service_scope.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/monitoring/framework_runtime.hpp>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <variant>

namespace zlink::framework::runtime::client_server
{

namespace
{
void report_client_server_dispatch_error (const dispatch_options_t &options,
                                          const mesh::service_mailbox_record_t &record,
                                          std::string_view packet_name,
                                          dispatch_message_kind_t message_kind,
                                          dispatch_error_action_t action,
                                          const framework_exception_t &error) noexcept
{
    zlink::framework::detail::dispatch_error_reporter_t (options).report_lazy ([&] {
        std::optional<std::string> correlation;
        if (record.correlation)
            correlation = std::to_string (*record.correlation);
        return message_dispatch_error_event_t{
          dispatch_error_surface_t::channel,
          message_kind,
          zlink::framework::detail::dispatch_reason_from_error (&error),
          action,
          std::string (packet_name),
          record.owner,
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
  std::shared_ptr<raw_client_server_server_t> owner, mesh::service_mailbox_record_t record)
{
    if (_expired.load () || _stopping.load (std::memory_order_acquire)) {
        if (record.reply_token ()) {
            const framework_exception_t error (
              framework_error_kind_t::shutting_down,
              "ClientServer is shutting down and rejects application work");
            (void) co_await owner->reply (record, error);
        }
        co_return;
    }
    if (record.parts ().size () != 2)
        co_return;
    std::optional<zlink::message_t> pending_reply;
    std::optional<framework_exception_t> pending_failure_reply;
    try {
        /* Ingress validates the envelope and captures flow fields.
         * The worker consumes its header and the native payload. */
        auto &request_envelope = record.envelope_header;
        auto message = std::move (record.body_parts ()[0]);
        detail::inbound_message_context_t inbound{
          .message = {.received_at = record.application_received_at ()}};
        inbound.before_application_handler = record.before_application_handler;
        inbound.message.channel_name = record.owner;
        inbound.message.packet_name = request_envelope.message_name;
        inbound.message.content_type = request_envelope.content_type;
        inbound.message.metadata =
          message_metadata_t (std::move (request_envelope.metadata).take_values ());
        if (!request_envelope.correlation_id.empty ())
            inbound.message.correlation_id = request_envelope.correlation_id;
        detail::message_flow_tracer_t flow (_channel_runtime.dispatch_options_ref ());
        auto flow_scope =
          runtime::flow_context_t::enter (request_envelope.flow_id, request_envelope.flow_origin,
                                          flow.mode (), flow_origin_t::inbound, std::nullopt);
        if (flow.enabled_for (message_flow_outcome_t::dispatched)) {
            inbound.before_application_handler = [before =
                                                    std::move (inbound.before_application_handler),
                                                  &flow, &request_envelope, &record] {
                if (before)
                    before ();
                if (flow.enabled_for (message_flow_outcome_t::dispatched)) {
                    flow.trace (message_flow_outcome_t::dispatched,
                                request_envelope.flow_id
                                  ? std::string_view (*request_envelope.flow_id)
                                  : std::string_view{},
                                [&] {
                                    message_flow_event_t event{
                                      message_flow_outcome_t::dispatched,
                                      dispatch_error_surface_t::channel,
                                      request_envelope.kind == messaging::message_kind_t::request
                                        ? dispatch_message_kind_t::request
                                        : dispatch_message_kind_t::send,
                                      request_envelope.message_name,
                                      record.owner,
                                      std::nullopt,
                                      request_envelope.correlation_id,
                                      std::nullopt,
                                      std::nullopt,
                                      std::nullopt,
                                      std::nullopt};
                                    event.flow_id = request_envelope.flow_id;
                                    event.flow_origin = request_envelope.flow_origin;
                                    return event;
                                });
                }
            };
        }
        auto scope = zlink::framework::detail::service_scope_t::create (
          _services, zlink::framework::detail::service_scope_kind_t::handler_invocation);
        if (record.reply_token ()) {
            auto reply = co_await _channel_runtime.dispatch_request_on_handler_executor (
              record.owner, {}, request_envelope.message_name, scope.provider (), *_serializers,
              *_handlers, std::move (message), inbound);
            if (reply) {
                pending_reply.emplace (std::move (reply.value ()));
            } else {
                const auto error =
                  reply.error () ? *reply.error ()
                                 : framework_exception_t (detail::failure_kind (reply),
                                                          "ClientServer request handler failed");
                report_client_server_dispatch_error (
                  _channel_runtime.dispatch_options_ref (), record, request_envelope.message_name,
                  dispatch_message_kind_t::request, dispatch_error_action_t::reply_error, error);
                pending_failure_reply = error;
            }
        } else {
            try {
                co_await _channel_runtime.dispatch_send_on_handler_executor (
                  record.owner, {}, request_envelope.message_name, scope.provider (), *_serializers,
                  *_handlers, std::move (message), inbound);
                if (flow.enabled_for (message_flow_outcome_t::completed)) {
                    flow.trace (message_flow_outcome_t::completed,
                                request_envelope.flow_id
                                  ? std::string_view (*request_envelope.flow_id)
                                  : std::string_view{},
                                [&] {
                                    message_flow_event_t event{message_flow_outcome_t::completed,
                                                               dispatch_error_surface_t::channel,
                                                               dispatch_message_kind_t::send,
                                                               request_envelope.message_name,
                                                               record.owner,
                                                               std::nullopt,
                                                               inbound.message.correlation_id,
                                                               std::nullopt,
                                                               std::nullopt,
                                                               std::nullopt,
                                                               std::nullopt};
                                    event.flow_id = request_envelope.flow_id;
                                    event.flow_origin = request_envelope.flow_origin;
                                    return event;
                                });
                }
            }
            catch (const framework_exception_t &error) {
                report_client_server_dispatch_error (
                  _channel_runtime.dispatch_options_ref (), record, request_envelope.message_name,
                  dispatch_message_kind_t::send, dispatch_error_action_t::drop, error);
            }
        }
    }
    catch (const framework_exception_t &error) {
        report_client_server_dispatch_error (
          _channel_runtime.dispatch_options_ref (), record,
          record.parts ().size () > 1 ? zlink::framework::detail::diagnostic_decoded_value
                                      : zlink::framework::detail::diagnostic_absent_value,
          record.reply_token () ? dispatch_message_kind_t::request : dispatch_message_kind_t::send,
          record.reply_token () ? dispatch_error_action_t::reply_error
                                : dispatch_error_action_t::drop,
          error);
        if (record.reply_token ()) {
            pending_reply.reset ();
            pending_failure_reply = error;
        }
    }
    catch (const std::exception &) {
        const auto failure = runtime::messaging::application_failure_from_current_exception ();
        report_client_server_dispatch_error (
          _channel_runtime.dispatch_options_ref (), record,
          record.parts ().size () > 1 ? zlink::framework::detail::diagnostic_decoded_value
                                      : zlink::framework::detail::diagnostic_absent_value,
          record.reply_token () ? dispatch_message_kind_t::request : dispatch_message_kind_t::send,
          record.reply_token () ? dispatch_error_action_t::reply_error
                                : dispatch_error_action_t::drop,
          failure);
        if (record.reply_token ()) {
            pending_reply.reset ();
            pending_failure_reply = failure;
        }
    }
    catch (...) {
        const framework_exception_t failure (framework_error_kind_t::internal_failure,
                                             "ClientServer dispatch failed");
        report_client_server_dispatch_error (
          _channel_runtime.dispatch_options_ref (), record,
          record.parts ().size () > 1 ? zlink::framework::detail::diagnostic_decoded_value
                                      : zlink::framework::detail::diagnostic_absent_value,
          record.reply_token () ? dispatch_message_kind_t::request : dispatch_message_kind_t::send,
          record.reply_token () ? dispatch_error_action_t::reply_error
                                : dispatch_error_action_t::drop,
          failure);
        if (record.reply_token ()) {
            pending_reply.reset ();
            pending_failure_reply = failure;
        }
    }
    if (pending_reply || pending_failure_reply) {
        detail::message_flow_tracer_t flow (_channel_runtime.dispatch_options_ref ());
        const auto &header = record.envelope_header;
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
                                             record.owner,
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
        else if (pending_failure_reply)
            (void) co_await owner->reply (record, *pending_failure_reply);
    }
    catch (...) {
        detail::dispatch_error_reporter_t (_channel_runtime.dispatch_options_ref ())
          .report_lazy ([&] {
              return message_dispatch_error_event_t{dispatch_error_surface_t::channel,
                                                    dispatch_message_kind_t::request,
                                                    dispatch_error_reason_t::reply_path_missing,
                                                    dispatch_error_action_t::drop,
                                                    std::nullopt,
                                                    record.owner,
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
  std::shared_ptr<raw_client_server_server_t> owner, std::string owner_name)
{
    auto &mailbox = owner->mailbox ();
    if (!mailbox.begin_application_drain (owner_name))
        co_return result_t<void>::success ();
    const auto deadline = std::chrono::steady_clock::now () + dispatch_limits::owner_time_budget;
    std::shared_ptr<mesh::service_mailbox_claim_t> active_claim;
    try {
        for (;;) {
            // P5: Reserve the active application drain count BEFORE claiming from the mailbox
            // so wait_for_accepted_callbacks_until() cannot observe pending==0 && active==0
            // in the window between try_claim_owner() and dispatch_server_record().
            running_calls_t::ticket_t ticket;
            running_calls_t::name_t *name = nullptr;
            {
                std::lock_guard lock (_server_progress_mutex);
                ticket = _running.start (nullptr, &name);
                ++_active_application_drains;
            }
            bool drain_owned_by_observer = false;
            const auto release_drain = [&] () noexcept {
                if (drain_owned_by_observer)
                    return;
                std::lock_guard lock (_server_progress_mutex);
                _running.finish (ticket);
                if (--_active_application_drains == 0)
                    _server_progress_changed.notify_all ();
            };
            try {
                std::optional<mesh::service_mailbox_record_t> original;
                active_claim = mailbox.try_claim_owner (
                  mesh::service_mailbox_domain_t::application, owner_name, 1,
                  dispatch_limits::receive_batch_bytes, [&] (const auto &claim) noexcept {
                      original.emplace (std::move (*claim->records.front ()));
                      claim->records.front ()->application.reset ();
                  });
                if (!active_claim) {
                    release_drain ();
                    break;
                }
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
                if (_after_claim_hook_for_tests)
                    _after_claim_hook_for_tests ();
#endif
                // The hot task enters the pipeline in FIFO order and owns the original
                // through its reply terminal. The claim only reserves the FIFO prefix.
                if (name) {
                    if (const auto *entry =
                          _handlers->find (original->owner, original->envelope_header.message_name))
                        name->store (&entry->packet_name, std::memory_order_release);
                }
                auto terminal = [&] {
                    // A suspended record retains its own flow through task continuations.
                    // Restore the drain context before entering the next pipeline.
                    runtime::flow_context_t::scope_t flow_scope (
                      runtime::flow_context_t::current ());
                    return dispatch_server_record (owner, std::move (*original));
                }();
                detail::observe_task_terminal (
                  terminal, [this, ticket] (const result_t<void> &result) {
                      if (!result)
                          _channel_runtime.runtime_failures ()->report (result.exception ());
                      std::lock_guard lock (_server_progress_mutex);
                      _running.finish (ticket);
                      if (--_active_application_drains == 0)
                          _server_progress_changed.notify_all ();
                  });
                drain_owned_by_observer = true;
            }
            catch (...) {
                release_drain ();
                throw;
            }
            (void) mailbox.release (*active_claim);
            active_claim.reset ();
            if (std::chrono::steady_clock::now () >= deadline)
                break;
        }
    }
    catch (...) {
        if (active_claim)
            (void) mailbox.release (*active_claim);
        mailbox.end_application_drain (owner_name);
        throw;
    }
    mailbox.end_application_drain (owner_name);
    co_return result_t<void>::success ();
}

} // namespace zlink::framework::runtime::client_server
