/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/messaging/application_failure.hpp"
#include "runtime/client_server/client_server_reply_queue.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "spot_runtime_ingress_internal.hpp"
#include "runtime/execution/task_result.hpp"

#include <algorithm>

namespace zlink::framework
{

namespace detail
{

namespace
{
void reply_actor_request_error (const runtime::messaging::envelope_header_t &request_header,
                                const runtime::host::reply_token_t &reply_token,
                                const framework_exception_t &error)
{
    std::optional<runtime::messaging::message_parts_t> encoded;
    try {
        channel_reply_writer_t writer;
        encoded.emplace (encode_actor_reply (
          writer.create_error_header (request_header.channel_name, request_header, error),
          zlink::message_t{}));
    }
    catch (...) {
    }
    try {
        if (encoded)
            (void) runtime::host::reply (reply_token, encoded->items ());
        else
            (void) runtime::host::reply (reply_token, {});
    }
    catch (...) {
    }
}

void reply_actor_request_outcome (const runtime::messaging::envelope_header_t &request_header,
                                  const runtime::host::reply_token_t &reply_token,
                                  bool ok,
                                  const zlink::message_t *payload,
                                  const framework_exception_t *error,
                                  framework_error_kind_t fallback_kind)
{
    std::optional<runtime::messaging::message_parts_t> encoded;
    try {
        channel_reply_writer_t writer;
        encoded.emplace (
          ok ? encode_actor_reply (
                 writer.create_reply_header (runtime::messaging::message_kind_t::response,
                                             request_header.channel_name, request_header),
                 payload ? payload->copy () : zlink::message_t{})
             : encode_actor_reply (
                 writer.create_error_header (
                   request_header.channel_name, request_header,
                   error ? *error : framework_exception_t (fallback_kind, "Actor handler failed")),
                 zlink::message_t{}));
    }
    catch (const framework_exception_t &encode_error) {
        reply_actor_request_error (request_header, reply_token, encode_error);
        return;
    }
    catch (const std::exception &encode_error) {
        reply_actor_request_error (
          request_header, reply_token,
          framework_exception_t (framework_error_kind_t::internal_failure, encode_error.what ()));
        return;
    }
    catch (...) {
        reply_actor_request_error (request_header, reply_token,
                                   framework_exception_t (framework_error_kind_t::internal_failure,
                                                          "Actor reply encoding failed"));
        return;
    }
    try {
        (void) runtime::host::reply (reply_token, encoded->items ());
    }
    catch (...) {
    }
}
} // namespace

template <typename TJoinResult>
task_t<void> spot_node_runtime_t::run_actor_join_admission_task (
  spot_node_runtime_t runtime,
  std::shared_ptr<TJoinResult> join_result,
  actor_ref_t actor,
  runtime::host::actor_control_t control,
  std::string join_spot_id,
  std::vector<zlink::message_t> parts,
  bool remote_transfer,
  zlink::message_t request,
  bool targets_entry_spot,
  std::string local_node_rid,
  service_provider_t *services,
  serializer_registry_t *serializers,
  std::optional<std::chrono::steady_clock::time_point> deadline,
  std::string create_content_type)
{
    join_result->joined.emplace (co_await runtime::await_result (runtime.run_actor_join_control (
      actor, control, join_spot_id, parts, request, remote_transfer, targets_entry_spot,
      local_node_rid, *services, *serializers, &join_result->source_leave, deadline,
      std::move (create_content_type), &join_result->has_reply)));
}

bool spot_node_runtime_t::dispatch_mesh_record (
  const runtime::host::ready_record_t &owner,
  const runtime::host::receive_record_t &record,
  std::vector<zlink::message_t> &parts,
  const std::optional<runtime::messaging::envelope_header_t> &decoded_header,
  service_provider_t &services,
  serializer_registry_t &serializers,
  std::function<void ()> deferred_terminal,
  bool *terminal_deferred,
  runtime::handler_entry_t before_application_handler,
  runtime::serial_execution_queue_t::async_completion_t application_completed,
  runtime::application_dispatch_terminal_owner_t *local_terminal)
{
    std::shared_ptr<runtime::application_dispatch_terminal_owner_t> promoted_terminal;
    const auto defer_terminal = [&] () -> std::function<void ()> {
        if (!local_terminal)
            return std::move (deferred_terminal);
        promoted_terminal = std::make_shared<runtime::application_dispatch_terminal_owner_t> (
          std::move (*local_terminal));
        local_terminal = nullptr;
        return [owned = promoted_terminal] { owned->settle (); };
    };
    if (terminal_deferred)
        *terminal_deferred = false;
    if (owner.owner_kind == runtime::host::owner_kind_t::spot
        && record.kind == runtime::host::record_kind_t::spot_multicast) {
        const auto binding =
          _state->lane
            .run ([&] {
                auto context = find_context_core (spot_id_t (owner.spot_id));
                if (!context) {
                    const auto pending = _state->pending_spot_creations_by_id.find (owner.spot_id);
                    if (pending != _state->pending_spot_creations_by_id.end ()) {
                        if (auto preparing = pending->second.context.lock ())
                            context.emplace (spot_context_t (std::move (preparing)));
                    }
                }
                auto native = context ? context->_state->native_spot.lock ()
                                      : std::shared_ptr<runtime::host::spot_t>{};
                if (context && record.spot_route
                    && (!native || native->spot_id () != record.spot_route->spot_id
                        || native->status ().lifecycle_generation ()
                             != record.spot_route->object_generation))
                    context.reset ();
                return std::make_pair (std::move (context), std::move (native));
            })
            .get ();
        const auto &context = binding.first;
        if (!context)
            return true;
        // Relocated work settles its accepted record at the handler terminal. A further
        // export keeps the record unsettled for the queue that receives it.
        using accepted_t = std::weak_ptr<runtime::serial_application_record_t>;
        const auto accepted = record.application_record
                                ? std::make_shared<accepted_t> (record.application_record)
                                : std::shared_ptr<accepted_t>{};
        std::function<void ()> on_export;
        if (accepted)
            on_export = [accepted] { accepted->reset (); };
        auto submission = dispatch_subscription (
          *context, record.topic, parts, services, serializers,
          std::move (before_application_handler), record.release_mailbox_reservation,
          record.transferred_owner_byte_cost, &record, std::move (on_export));
        auto dispatched =
          submission && submission.value ()
            ? std::move (*submission.value ())
            : task_t<zlink::message_t> (submission ? result_t<zlink::message_t>::success ({})
                                                   : result_t<zlink::message_t>::failure (
                                                       detail::failure_kind (submission),
                                                       submission.error ()
                                                         ? submission.error ()->what ()
                                                         : "SPOT subscription dispatch failed"));
        if (terminal_deferred && (deferred_terminal || local_terminal))
            *terminal_deferred = true;
        detail::observe_task_terminal (dispatched, [state = _state, topic = record.topic,
                                                    context_state = context->_state, accepted,
                                                    deferred_terminal = defer_terminal ()] (
                                                     const result_t<zlink::message_t> &result) {
            if (const auto application = accepted ? accepted->lock () : nullptr)
                (void) application->complete_native (std::nullopt);
            if (!result) {
                const framework_exception_t error (
                  detail::failure_kind (result),
                  result.error () ? result.error ()->what () : "SPOT subscription dispatch failed");
                report_spot_dispatch_error (
                  state, dispatch_error_surface_t::spot_route, dispatch_message_kind_t::send,
                  dispatch_reason_from_error (error.kind ()), dispatch_error_action_t::drop,
                  std::nullopt, topic, std::string (context_state->spot_id), std::nullopt,
                  std::make_exception_ptr (error));
            }
            if (deferred_terminal)
                deferred_terminal ();
        });
        return true;
    }
    const bool route_send = record.kind == runtime::host::record_kind_t::spot_send
                            || record.kind == runtime::host::record_kind_t::node_send
                            || record.kind == runtime::host::record_kind_t::channel_send;
    const bool route_request = record.kind == runtime::host::record_kind_t::spot_request
                               || record.kind == runtime::host::record_kind_t::node_request
                               || record.kind == runtime::host::record_kind_t::channel_request;
    const bool spot_record = owner.owner_kind == runtime::host::owner_kind_t::spot
                             && (record.kind == runtime::host::record_kind_t::spot_send
                                 || record.kind == runtime::host::record_kind_t::spot_request);
    const bool node_record = owner.owner_kind == runtime::host::owner_kind_t::node
                             && (record.kind == runtime::host::record_kind_t::node_send
                                 || record.kind == runtime::host::record_kind_t::node_request);
    if (route_send || route_request) {
        const auto route_client =
          std::atomic_load_explicit (&_state->route_client, std::memory_order_acquire);
        runtime::messaging::message_parts_t encoded (std::move (parts));
        runtime::messaging::envelope_codec_t codec;
        const auto &header = *decoded_header;
        if (record.kind == runtime::host::record_kind_t::spot_request && record.application_record
            && !record.application_record->request_deadline && header.deadline) {
            auto receipt = runtime::messaging::request_receipt_t::now ();
            if (record.received_at < receipt.utc) {
                receipt.at -= std::chrono::duration_cast<std::chrono::steady_clock::duration> (
                  receipt.utc - record.received_at);
                receipt.utc = record.received_at;
            }
            record.application_record->request_deadline = runtime::client_server::request_deadline (
              std::string_view (*header.deadline), receipt);
        }
        if (!route_client) {
            parts = std::move (encoded).take_items ();
            return false;
        }

        if (node_record && record.kind == runtime::host::record_kind_t::node_send
            && header.message_name == actor_handoff_terminal_packet) {
            const auto &metadata = header.metadata.values ();
            const auto terminal_route =
              handoff_terminal_route (read_handoff_identity (metadata), metadata);
            const auto success =
              handoff_u64 (header.metadata.values (), actor_handoff_terminal_success_key);
            if (!terminal_route || !success || *success > 1) {
                if (!terminal_route)
                    report_handoff_terminal_drop (_state, "missing_parking_node");
                return true;
            }
            auto settle = [] (std::shared_ptr<spot_node_builder_state_t> node,
                              runtime::messaging::message_parts_t encoded,
                              runtime::messaging::envelope_header_t header,
                              zlink::routing_id_t source_node_rid, auto terminal_route,
                              std::uint64_t success) -> task_t<void> {
                const auto key =
                  handoff_pending_key (terminal_route->source_owner_node, terminal_route->operation,
                                       terminal_route->source_fence);
                using identity_t = std::tuple<actor_ref_t, runtime::protocol::actor_route_fence_t,
                                              std::chrono::steady_clock::time_point>;
                const auto identity =
                  co_await node->lane.run_task ([&] () -> std::optional<identity_t> {
                      const auto found = node->pending_handoff_requests.find (key);
                      if (found == node->pending_handoff_requests.end ()
                          || found->second.reply_route_id != terminal_route->reply_route_id
                          || terminal_route->parking_node.to_string ()
                               != detail::effective_spot_node_rid (node->snapshot))
                          return std::nullopt;
                      return identity_t{found->second.actor, found->second.source_fence,
                                        found->second.deadline};
                  });
                if (!identity)
                    co_return;
                const auto admitted =
                  co_await node->actor_transfer_coordinator->message_follow_targets_node_async (
                    actor_key (std::get<0> (*identity)), source_node_rid, std::get<1> (*identity));
                if (!admitted)
                    co_return;
                const auto pending = co_await node->lane.run_task ([&] {
                    const auto found = node->pending_handoff_requests.find (key);
                    if (found == node->pending_handoff_requests.end ()
                        || found->second.reply_route_id != terminal_route->reply_route_id
                        || actor_key (found->second.actor) != actor_key (std::get<0> (*identity))
                        || found->second.source_fence != std::get<1> (*identity)
                        || found->second.deadline != std::get<2> (*identity))
                        return std::shared_ptr<
                          spot_node_builder_state_t::pending_handoff_request_t>{};
                    auto result =
                      std::make_shared<spot_node_builder_state_t::pending_handoff_request_t> (
                        std::move (found->second));
                    node->pending_handoff_requests.erase (found);
                    return result;
                });
                if (!pending)
                    co_return;
                result_t<zlink::message_t> completed = result_t<zlink::message_t>::failure (
                  framework_error_kind_t::internal_failure, "Actor handoff request failed");
                if (success == 1) {
                    auto body = runtime::messaging::envelope_codec_t{}.decode_body (encoded);
                    completed = body
                                  ? result_t<zlink::message_t>::success (std::move (body.value ()))
                                  : result_t<zlink::message_t>::failure (
                                      framework_error_kind_t::protocol_error,
                                      "Actor handoff terminal body missing");
                } else {
                    const auto error_kind_value = handoff_u64 (
                      header.metadata.values (), actor_handoff_terminal_error_kind_key);
                    const auto error_message =
                      header.metadata.find (std::string (actor_handoff_terminal_error_message_key));
                    completed = result_t<zlink::message_t>::failure (
                      error_kind_value ? static_cast<framework_error_kind_t> (*error_kind_value)
                                       : framework_error_kind_t::internal_failure,
                      error_message == header.metadata.end () ? "Actor handoff request failed"
                                                              : error_message->second);
                }
                settle_pending_handoff_request (std::move (*pending), completed);
                co_return;
            }(_state, std::move (encoded), header, record.source_node_rid, terminal_route,
                                                     *success);
            if (deferred_terminal || local_terminal) {
                detail::observe_task_completion (
                  settle, [node = _state,
                           deferred_terminal = defer_terminal ()] (const result_t<void> &terminal) {
                      const auto failures = node->runtime_failures ();
                      if (!terminal)
                          failures->report (terminal.exception ());
                      failures->capture ([&] { deferred_terminal (); });
                  });
                if (terminal_deferred)
                    *terminal_deferred = true;
            } else {
                settle.result ().value ();
            }
            return true;
        }

        /* Native SPOT delivery bypasses the RouteMesh packet dispatcher after
         * the envelope has been decoded. Re-enter the wire flow here so the
         * remote Spot handler observes the same flow as the originating
         * STREAM/session request. */
        const auto flow_mode = detail::message_flow_tracer_t (_state->dispatch).mode ();
        auto flow_scope = runtime::flow_context_t::enter (
          header.flow_id, header.flow_origin, flow_mode, flow_origin_t::inbound,
          runtime::flow_context_t::tracing (flow_mode) && record.source_session_rid
            ? std::optional<std::string> (record.source_session_rid->to_hex ())
            : std::nullopt);

        auto &actor_gateway = services.get_required<actor_gateway_runtime_t> ();
        spot_route_internal_dispatcher_t dispatcher (*this, actor_gateway, *route_client,
                                                     serializers);
        if (route_send && dispatcher.can_handle_send (header.message_name)) {
            route_received_packet_t received{record.source_node_rid,
                                             record.operation_id.low == 0
                                               ? std::nullopt
                                               : std::make_optional (record.operation_id.low),
                                             std::move (encoded), std::nullopt, record.received_at};
            const auto report = [node = _state, header, spot_id = owner.spot_id,
                                 operation_low =
                                   record.operation_id.low] (const result_t<void> &dispatched) {
                if (!dispatched) {
                    const framework_exception_t error (detail::failure_kind (dispatched),
                                                       dispatched.error () != nullptr
                                                         ? dispatched.error ()->what ()
                                                         : "SPOT route send failed");
                    report_spot_dispatch_error (
                      node, dispatch_error_surface_t::spot_route, dispatch_message_kind_t::send,
                      dispatch_reason_from_error (error.kind ()), dispatch_error_action_t::drop,
                      header.message_name, std::nullopt,
                      spot_id.empty () ? std::nullopt : std::make_optional (spot_id), std::nullopt,
                      std::make_exception_ptr (error),
                      operation_low == 0 ? std::nullopt
                                         : std::make_optional (std::to_string (operation_low)));
                }
            };
            auto dispatched = dispatcher.dispatch_send (received, header, services);
            detail::observe_task_completion (
              dispatched, [report] (const result_t<result_t<void>> &terminal) {
                  report (terminal ? terminal.value ()
                                   : detail::propagate_failure<void> (
                                       terminal, "SPOT route send dispatch failed"));
              });
            return true;
        }
        if (route_request && dispatcher.can_handle_request (header.message_name)) {
            if (header.message_name == spot_actor_admission_route_request_t::packet_name) {
                report_spot_dispatch_trace (_state, message_flow_outcome_t::received,
                                            dispatch_error_surface_t::spot_route,
                                            dispatch_message_kind_t::request, header.message_name,
                                            {}, owner.spot_id, {}, header.correlation_id);
            }
            route_received_packet_t received{record.source_node_rid,
                                             record.operation_id.low == 0
                                               ? std::nullopt
                                               : std::make_optional (record.operation_id.low),
                                             std::move (encoded), std::nullopt, record.received_at};
            detail::channel_reply_writer_t replies;
            if (deferred_terminal || local_terminal) {
                const auto async_dispatched = dispatcher.dispatch_request_async (
                  received, header, services,
                  [reply_token = record.reply_token, request_header = header,
                   deferred_terminal =
                     defer_terminal ()] (result_t<zlink::message_t> response) mutable {
                      try {
                          detail::channel_reply_writer_t async_replies;
                          const auto reply_parts =
                            response
                              ? async_replies.reply_raw_envelope (
                                  async_replies.create_reply_header (
                                    runtime::messaging::message_kind_t::response,
                                    request_header.channel_name, request_header),
                                  std::move (response.value ()))
                              : async_replies.reply_raw_envelope (
                                  async_replies.create_error_header (
                                    request_header.channel_name, request_header,
                                    /* Internal route dispatcher failures are
                                     * framework-generated (zlink.origin marker). */
                                    detail::make_framework_origin_exception (
                                      detail::failure_kind (response),
                                      response.error ()
                                        ? std::string (runtime::messaging::remote_failure_message (
                                            *response.error ()))
                                        : "SPOT route request failed")),
                                  zlink::message_t::from (""));
                          (void) runtime::host::reply (reply_token, reply_parts.items ());
                      }
                      catch (...) {
                      }
                      deferred_terminal ();
                  },
                  runtime::protocol::wire_operation_id_t{record.operation_id.high,
                                                         record.operation_id.low},
                  record.reply_route_id);
                if (async_dispatched) {
                    if (terminal_deferred)
                        *terminal_deferred = true;
                    return true;
                }
            }
            auto response = dispatcher.dispatch_request (received, header, services);
            const auto reply_parts =
              response
                ? replies.reply_raw_envelope (
                    replies.create_reply_header (runtime::messaging::message_kind_t::response,
                                                 header.channel_name, header),
                    std::move (response.value ()))
                : replies.reply_raw_envelope (
                    replies.create_error_header (
                      header.channel_name, header,
                      /* Internal route dispatcher failures are framework-
                       * generated (zlink.origin marker). */
                      detail::make_framework_origin_exception (
                        detail::failure_kind (response),
                        response.error ()
                          ? std::string (
                              runtime::messaging::remote_failure_message (*response.error ()))
                          : "SPOT route request failed")),
                    zlink::message_t::from (""));
            (void) runtime::host::reply (record.reply_token, reply_parts.items ());
            return true;
        }
        if (spot_record) {
            detail::channel_reply_writer_t replies;
            auto reply_error = [&] (const framework_exception_t &error) {
                if (record.kind != runtime::host::record_kind_t::spot_request) {
                    return;
                }
                auto reply = replies.reply_raw_envelope (
                  replies.create_error_header (header.channel_name, header, error),
                  zlink::message_t::from (""));
                (void) runtime::host::reply (record.reply_token, reply.items ());
            };
            auto target = record.application_record ? record.application_record->target : nullptr;
            if (!target) {
                const auto prepared =
                  prepare_spot_dispatch (owner.spot_id, record.spot_route).result ();
                if (!prepared) {
                    reply_error (prepared.error ()
                                   ? *prepared.error ()
                                   : framework_exception_t (detail::failure_kind (prepared),
                                                            "Spot dispatch target unavailable"));
                    return true;
                }
                target = prepared.value ();
            }
            if (const auto error = std::get_if<framework_exception_t> (&target->context)) {
                reply_error (*error);
                return true;
            }
            const auto context_state = std::static_pointer_cast<spot_context_state_t> (
              std::get<std::shared_ptr<void>> (target->context));
            try {
                /* Complete route admission before creating the typed body. */
                auto body = codec.decode_body (encoded);
                if (!body) {
                    reply_error (detail::make_framework_origin_exception (
                      detail::failure_kind (body), body.error ()
                                                     ? body.error ()->what ()
                                                     : "Spot request envelope body is invalid"));
                    return true;
                }
                spot_inbound_message_t inbound{.content_type = header.content_type,
                                               .values = header.metadata.values (),
                                               .received_at = record.received_at};
                const auto *identity =
                  record.application_record ? record.application_record->identity () : nullptr;
                using frozen_kind_t = runtime::protocol::frozen_record_kind_t;
                const bool instance_activation =
                  identity
                  && ((identity->application_record
                       && identity->application_record->kind
                            == frozen_kind_t::instance_spot_activation)
                      || (identity->frozen_record
                          && identity->frozen_record->record.body ().has_case_14 ()));
                if (instance_activation) {
                    inbound.mesh_name = context_state->mesh_name;
                    inbound.source = record.source_node_rid.to_string ();
                    if (record.operation_id.high != 0 || record.operation_id.low != 0)
                        inbound.correlation_id = std::to_string (record.operation_id.high) + ":"
                                                 + std::to_string (record.operation_id.low);
                }
                const bool request = record.kind == runtime::host::record_kind_t::spot_request;
                const auto message_kind =
                  request ? dispatch_message_kind_t::request : dispatch_message_kind_t::send;
                report_spot_dispatch_trace (
                  _state, message_flow_outcome_t::received, dispatch_error_surface_t::spot_route,
                  message_kind, header.message_name, {}, owner.spot_id, {}, header.correlation_id);
                using terminal_t = std::function<void (const result_t<zlink::message_t> &)>;
                std::shared_ptr<terminal_t> terminal;
                if (request
                    || (record.application_record && record.application_record->native_reply)
                    || detail::message_flow_tracer_t (_state->dispatch).capture_enabled ()) {
                    terminal = std::make_shared<terminal_t> (
                      [state = _state, header, spot_id = owner.spot_id, message_kind,
                       accepted = std::weak_ptr (record.application_record),
                       reply_token =
                         record.reply_token] (const result_t<zlink::message_t> &result) {
                          auto action = dispatch_error_action_t::drop;
                          if (message_kind == dispatch_message_kind_t::request) {
                              detail::channel_reply_writer_t writer;
                              auto reply = result
                                             ? writer.reply_raw_envelope (
                                                 writer.create_reply_header (
                                                   runtime::messaging::message_kind_t::response,
                                                   header.channel_name, header),
                                                 result.value ().copy ())
                                             : writer.reply_raw_envelope (
                                                 writer.create_error_header (
                                                   header.channel_name, header,
                                                   result.error ()
                                                     ? *result.error ()
                                                     : framework_exception_t (
                                                         framework_error_kind_t::internal_failure,
                                                         "Spot handler failed")),
                                                 zlink::message_t::from (""));
                              if (runtime::host::reply (reply_token, reply.items ())
                                  == zlink::submit_result_t::ok)
                                  action = dispatch_error_action_t::reply_error;
                          } else if (const auto application = accepted.lock ()) {
                              (void) application->complete_native (std::nullopt);
                          }
                          if (!result) {
                              detail::dispatch_error_reporter_t (state->dispatch).report_lazy ([&] {
                                  message_dispatch_error_event_t event{
                                    .surface = dispatch_error_surface_t::spot_route,
                                    .message_kind = message_kind,
                                    .reason = detail::spot_handler_failure_reason (result.error ()),
                                    .action = action,
                                    .packet_name = header.message_name,
                                    .spot_id = spot_id,
                                    .exception = result.exception (),
                                    .mesh_name = state->snapshot.name};
                                  if (!header.correlation_id.empty ())
                                      event.correlation_id = header.correlation_id;
                                  return event;
                              });
                              return;
                          }
                          report_spot_handler_completed (state, message_kind, header.message_name,
                                                         spot_id, header.correlation_id);
                      });
                }
                const auto release_target = [weak = std::weak_ptr (record.application_record)] {
                    if (const auto accepted = weak.lock ())
                        accepted->target.reset ();
                };
                std::function<void ()> on_export = release_target;
                if (terminal)
                    on_export = [terminal, release_target] {
                        *terminal = {};
                        release_target ();
                    };
                auto handled =
                  spot_handler_registry_t (context_state)
                    .invoke_erased (
                      std::move (before_application_handler), spot_handler_kind_t::packet,
                      header.message_name, {}, std::type_index (typeid (void)),
                      target->instance.get (), nullptr, services, serializers, body.value (),
                      std::move (inbound), true, {}, {}, {},
                      spot_handler_registry_t::actor_queue_dispatch_t::acquire,
                      [target] { target->release (); }, record.release_mailbox_reservation,
                      record.transferred_owner_byte_cost, {}, {}, {}, record.application_record,
                      std::move (on_export));
                if (terminal_deferred)
                    *terminal_deferred = true;
                detail::observe_task_completion (
                  handled, [terminal, deferred_terminal = defer_terminal ()] (
                             const result_t<zlink::message_t> &result) mutable {
                      try {
                          if (terminal) {
                              if (auto complete = std::exchange (*terminal, {}))
                                  complete (result);
                          }
                      }
                      catch (...) {
                          if (deferred_terminal)
                              deferred_terminal ();
                          throw;
                      }
                      if (deferred_terminal)
                          deferred_terminal ();
                  });
                return true;
            }
            catch (const framework_exception_t &error) {
                reply_error (error);
                return true;
            }
            catch (...) {
                reply_error (runtime::messaging::application_failure_from_current_exception ());
                return true;
            }
        }
        parts = std::move (encoded).take_items ();
        return false;
    }
    if (owner.owner_kind == runtime::host::owner_kind_t::actor
        && (record.kind == runtime::host::record_kind_t::actor_send
            || record.kind == runtime::host::record_kind_t::actor_request)) {
        const auto actor_id = std::string (owner.actor->actor_id ().value ());
        const bool has_bound_session_source = record.source_session_rid.has_value ()
                                              || record.source_binding_generation != 0
                                              || record.source_session_sequence != 0;
        using actor_route_admission_t = decltype (_state->actor_route_admission);
        using actor_message_follow_relay_t = decltype (_state->actor_message_follow_relay);
        // These node-owned values all feed this mesh-record dispatch phase.
        // Calls through the projected ports remain outside the state lane.
        struct actor_mesh_dispatch_state_snapshot_t
        {
            std::string actor_type;
            std::string actor_key;
            std::shared_ptr<runtime::host::mesh_node_t> native_node;
            std::shared_ptr<runtime::stateful::authority_relocation_port_t> relocation_authority;
            actor_route_admission_t actor_route_admission;
            actor_message_follow_relay_t actor_message_follow_relay;
            std::optional<runtime::protocol::actor_route_fence_t> authority_fence;
            std::string relay_parking_node_rid;
            std::shared_ptr<actor_dispatch_admission_token_t> admission_token;
            bool actor_ended = false;
        };
        const bool session_disconnected =
          record.kind == runtime::host::record_kind_t::actor_request
          && decoded_header->message_name == runtime::protocol::session_disconnected_packet_name;
        if (session_disconnected && record.application_record)
            record.application_record->request_deadline.reset ();
        const auto project_actor_mesh_dispatch_state =
          [&] (std::optional<std::string_view> resolved_type) {
              return _state->lane
                .run ([&] {
                    actor_mesh_dispatch_state_snapshot_t snapshot;
                    const auto found = _state->actor_types_by_id.find (actor_id);
                    if (resolved_type && !resolved_type->empty ()) {
                        snapshot.actor_type = *resolved_type;
                        _state->actor_types_by_id[actor_id] = snapshot.actor_type;
                    } else if (found != _state->actor_types_by_id.end ()
                               && !found->second.empty ()) {
                        snapshot.actor_type = found->second;
                    }
                    if (snapshot.actor_type.empty ()) {
                        // The end of a destroy also removes the Actor's type from this node.
                        snapshot.actor_ended =
                          session_disconnected
                          && std::ranges::any_of (_state->actor_factories, [&] (const auto &entry) {
                                 return _state->actor_ended (entry.first + ":" + actor_id,
                                                             owner.actor->object_generation ());
                             });
                        return snapshot;
                    }

                    snapshot.actor_key = snapshot.actor_type + ":" + actor_id;
                    snapshot.native_node = _state->native_node.lock ();
                    snapshot.relocation_authority = _state->relocation_authority;
                    snapshot.actor_route_admission = _state->actor_route_admission;
                    snapshot.actor_message_follow_relay = _state->actor_message_follow_relay;
                    std::optional<runtime::protocol::actor_route_fence_t> token_authority_fence;
                    const auto current = _state->actor_authority_fences.find (snapshot.actor_key);
                    if (current != _state->actor_authority_fences.end ()) {
                        token_authority_fence = current->second;
                        if (record.actor_route && !has_bound_session_source)
                            snapshot.authority_fence = current->second;
                    }
                    snapshot.relay_parking_node_rid =
                      detail::effective_spot_node_rid (_state->snapshot);
                    snapshot.admission_token = std::make_shared<actor_dispatch_admission_token_t> (
                      _state, snapshot.actor_key,
                      _state->actor_destroy_rejection (snapshot.actor_key),
                      std::move (token_authority_fence), snapshot.actor_message_follow_relay);
                    if (session_disconnected)
                        snapshot.actor_ended = _state->actor_ended (
                          snapshot.actor_key, owner.actor->object_generation ());
                    return snapshot;
                })
                .get ();
          };
        auto dispatch_snapshot = project_actor_mesh_dispatch_state (std::nullopt);
        auto actor_type = dispatch_snapshot.actor_type;
        if (actor_type.empty () && !dispatch_snapshot.actor_ended) {
            const auto located = actor_type_from_authority (
              services.get_required<runtime::live_location_reader_t> (), actor_id);
            if (located && !located->empty ()) {
                dispatch_snapshot = project_actor_mesh_dispatch_state (
                  std::make_optional<std::string_view> (*located));
                actor_type = dispatch_snapshot.actor_type;
            }
        }
        runtime::messaging::message_parts_t encoded (std::move (parts));
        runtime::messaging::envelope_codec_t codec;
        const auto &header = *decoded_header;
        const auto flow_mode = detail::message_flow_tracer_t (_state->dispatch).mode ();
        std::optional<runtime::flow_context_t::scope_t> flow_scope;
        if (runtime::flow_context_t::tracing (flow_mode))
            flow_scope.emplace (runtime::flow_context_t::enter (
              header.flow_id, header.flow_origin, flow_mode, flow_origin_t::inbound,
              record.source_session_rid
                ? std::optional<std::string> (record.source_session_rid->to_hex ())
                : std::nullopt));
        detail::channel_reply_writer_t replies;
        auto reply_error = [&] (const framework_exception_t &error) {
            if (record.kind != runtime::host::record_kind_t::actor_request)
                return;
            auto reply = detail::encode_actor_reply (
              replies.create_error_header (header.channel_name, header, error),
              zlink::message_t::from (""));
            (void) runtime::host::reply (record.reply_token, reply.items ());
        };
        // Spec 04-actor-model 6.8: a destroyed Actor drops this notification without an error.
        // The destroy steps remove what the route admission below compares, so this comes first.
        if (dispatch_snapshot.actor_ended) {
            const auto reply = detail::encode_actor_reply (
              replies.create_reply_header (runtime::messaging::message_kind_t::response,
                                           header.channel_name, header),
              zlink::message_t{});
            (void) runtime::host::reply (record.reply_token, reply.items ());
            return true;
        }
        if (actor_type.empty ()) {
            reply_error (framework_exception_t (framework_error_kind_t::not_found,
                                                "Actor type is not registered"));
            return true;
        }
        const actor_ref_t actor = ::zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string (std::string (owner.actor->node_rid ().value ())), actor_type,
          std::string (owner.actor->actor_id ().value ()), owner.actor->object_generation (),
          std::string (owner.actor->mesh_name ()));
        const auto actor_dispatch_kind = record.kind == runtime::host::record_kind_t::actor_send
                                           ? dispatch_message_kind_t::actor_send
                                           : dispatch_message_kind_t::actor_request;
        auto &actor_gateway = services.get_required<actor_gateway_runtime_t> ();
        if (has_bound_session_source
            && (!record.source_session_rid || record.source_binding_generation == 0
                || record.source_session_sequence == 0)) {
            reply_error (framework_exception_t (framework_error_kind_t::protocol_error,
                                                "Bound Session relay source fence is incomplete"));
            return true;
        }
        const auto *direct_source_node_rid =
          record.message_follow_hop_count == 0 ? &record.source_node_rid : nullptr;
        std::optional<result_t<actor_context_t>> session_relay_admission;
        runtime::admitted_bound_session_reply_target_t admitted_reply_target;
        bool targets_current_authority = false;
        bool admitted_message_follow_route = false;
        auto native_node = std::move (dispatch_snapshot.native_node);
        auto relocation_authority = std::move (dispatch_snapshot.relocation_authority);
        auto actor_route_admission = std::move (dispatch_snapshot.actor_route_admission);
        const auto authority_fence = std::move (dispatch_snapshot.authority_fence);
        const auto relay_parking_node_rid = std::move (dispatch_snapshot.relay_parking_node_rid);
        auto admission_token = std::move (dispatch_snapshot.admission_token);
        if (record.actor_route) {
            const auto &route = *record.actor_route;
            const auto local =
              native_node ? native_node->status () : runtime::host::node_status_t{};
            const bool targets_local_actor =
              native_node && route.actor_id == actor.actor_id ().value ()
              && route.target_node_routing_id == local.routing_id ().to_bytes ()
              && route.target_node_generation == local.lifecycle_generation ();
            const bool targets_exact_incarnation =
              targets_local_actor && route.object_generation == actor.object_generation ();
            const auto coordinator_snapshot =
              targets_exact_incarnation
                ? _state->actor_transfer_coordinator->project_dispatch_state (
                    dispatch_snapshot.actor_key, &route)
                : detail::actor_transfer_dispatch_state_snapshot_t{};
            const bool follows_committed_source =
              targets_exact_incarnation && coordinator_snapshot.matches_message_follow_source;
            const bool follows_in_flight_source =
              targets_exact_incarnation && coordinator_snapshot.transfer_in_progress;
            admitted_message_follow_route = follows_committed_source || follows_in_flight_source;
            const bool requires_exact_incarnation =
              header.message_name == actor_bound_session_bind_route_request_t::packet_name
              || header.message_name == actor_bound_session_route_request_t::packet_name;
            if (has_bound_session_source && targets_exact_incarnation) {
                session_relay_admission.emplace (actor_gateway.admit_session_relay_context (
                  actor, direct_source_node_rid, *record.source_session_rid,
                  record.source_binding_generation, record.source_session_sequence, &route,
                  &admitted_reply_target));
            }
            // Binding admission owns its terminal error. Its result on the exact
            // Actor route must reach the session terminal path below instead of
            // being replaced with a generic route rejection.
            const bool targets_current_bound_route = session_relay_admission.has_value ();
            if (!has_bound_session_source) {
                targets_current_authority =
                  authority_fence && authority_fence->actor_id == route.actor_id
                  && authority_fence->target_node_routing_id == route.target_node_routing_id
                  && authority_fence->target_node_generation == route.target_node_generation
                  && authority_fence->authority_owner_generation == route.authority_owner_generation
                  && authority_fence->owner_lease_generation == route.owner_lease_generation;
                if (!targets_current_authority && relocation_authority) {
                    try {
                        const auto committed = relocation_authority->read (
                          runtime::stateful::object_kind_t::actor, route.actor_id);
                        targets_current_authority =
                          committed
                          && committed->target.kind == runtime::stateful::object_kind_t::actor
                          && committed->target.key == route.actor_id
                          && committed->target.node_id
                               == zlink::routing_id_t::from (route.target_node_routing_id)
                                    .to_string ()
                          && committed->target.authority_owner_generation
                               == route.authority_owner_generation
                          && committed->target_owner.lease_generation > 0
                          && static_cast<std::uint64_t> (committed->target_owner.lease_generation)
                               == route.owner_lease_generation;
                    }
                    catch (...) {
                        targets_current_authority = false;
                    }
                }
                if (!targets_current_authority && actor_route_admission)
                    targets_current_authority = actor_route_admission (route);
            }
            const bool admitted = targets_local_actor
                                  && (!requires_exact_incarnation || targets_exact_incarnation)
                                  && (follows_committed_source || targets_current_authority
                                      || targets_current_bound_route
                                      || (follows_in_flight_source && !requires_exact_incarnation));
            if (_state
                && detail::message_flow_tracer_t (_state->dispatch)
                     .enabled (message_flow_log_mode_t::detailed)) {
                report_actor_dispatch_stage_trace_lazy (
                  _state, message_flow_outcome_t::received, actor_dispatch_kind,
                  header.message_name, owner.spot_id, actor.actor_id ().value (),
                  "dispatch_mesh_record.route_admission", [&] {
                      return std::string ("accepted=") + (admitted ? "true" : "false")
                             + " local=" + (targets_local_actor ? "true" : "false")
                             + " incarnation=" + (targets_exact_incarnation ? "true" : "false")
                             + " committed_source=" + (follows_committed_source ? "true" : "false")
                             + " current_authority="
                             + (targets_current_authority ? "true" : "false")
                             + " current_bound_route="
                             + (targets_current_bound_route ? "true" : "false")
                             + " in_flight_source=" + (follows_in_flight_source ? "true" : "false");
                  });
            }
            if (!admitted) {
                const bool exact_generation_mismatch =
                  requires_exact_incarnation && targets_local_actor && !targets_exact_incarnation;
                reply_error (framework_exception_t (
                  exact_generation_mismatch ? framework_error_kind_t::invalid_operation
                                            : framework_error_kind_t::unavailable,
                  exact_generation_mismatch
                    ? "Bound session route Actor generation does not match"
                    : "Actor route owner identity is stale or not admitted"));
                return true;
            }
        } else {
            report_actor_dispatch_stage_trace (
              _state, message_flow_outcome_t::received, actor_dispatch_kind, header.message_name,
              owner.spot_id, actor.actor_id ().value (), "dispatch_mesh_record.route_admission",
              "required=false");
        }
        if (has_bound_session_source) {
            if (!session_relay_admission) {
                session_relay_admission.emplace (actor_gateway.admit_session_relay_context (
                  actor, direct_source_node_rid, *record.source_session_rid,
                  record.source_binding_generation, record.source_session_sequence, nullptr,
                  &admitted_reply_target));
            }
            if (*session_relay_admission && record.application_record
                && admitted_reply_target.session_owner_rid) {
                record.application_record->admitted_bound_session_reply_target =
                  admitted_reply_target;
            }
            if (_state
                && detail::message_flow_tracer_t (_state->dispatch)
                     .enabled (message_flow_log_mode_t::detailed)) {
                report_actor_dispatch_stage_trace_lazy (
                  _state, message_flow_outcome_t::received, actor_dispatch_kind,
                  header.message_name, owner.spot_id, actor.actor_id ().value (),
                  "dispatch_mesh_record.session_admission", [&] {
                      if (*session_relay_admission)
                          return std::string ("accepted=true");
                      return std::string ("accepted=false reason=")
                             + (session_relay_admission->error ()
                                  ? session_relay_admission->error ()->what ()
                                  : "Bound Session relay source fence was rejected");
                  });
            }
            if (!*session_relay_admission) {
                const auto error =
                  framework_exception_t (detail::failure_kind (*session_relay_admission),
                                         session_relay_admission->error ()
                                           ? session_relay_admission->error ()->what ()
                                           : "Bound Session relay source fence was rejected");
                if (record.kind == runtime::host::record_kind_t::actor_request) {
                    detail::dispatch_error_reporter_t (_state->dispatch).report_lazy ([&] {
                        return message_dispatch_error_event_t{
                          .surface = dispatch_error_surface_t::stream_session,
                          .message_kind = dispatch_message_kind_t::request,
                          .reason = dispatch_error_reason_t::stale_target,
                          .action = dispatch_error_action_t::reply_error,
                          .packet_name = header.message_name,
                          .actor_id = std::string (actor.actor_id ().value ()),
                          .source_rid = record.source_node_rid.to_hex (),
                          .correlation_id = header.correlation_id,
                          .exception = std::make_exception_ptr (error)};
                    });
                } else {
                    detail::message_flow_tracer_t (_state->dispatch)
                      .trace (message_flow_outcome_t::dropped, [&] {
                          auto event = message_flow_event_t{
                            message_flow_outcome_t::dropped,
                            dispatch_error_surface_t::stream_session, dispatch_message_kind_t::send,
                            header.message_name};
                          event.actor_id = std::string (actor.actor_id ().value ());
                          event.source_rid = record.source_node_rid.to_hex ();
                          event.stream_session_id = record.source_session_rid->to_hex ();
                          event.correlation_id = header.correlation_id;
                          event.reason = message_flow_reason_t::stale_target;
                          event.exception = std::make_exception_ptr (error);
                          return event;
                      });
                }
                reply_error (error);
                return true;
            }
        } else {
            report_actor_dispatch_stage_trace (
              _state, message_flow_outcome_t::received, actor_dispatch_kind, header.message_name,
              owner.spot_id, actor.actor_id ().value (), "dispatch_mesh_record.session_admission",
              "required=false");
        }
        /* Route admission is complete before creating the typed body. This
         * keeps stale authority, owner, and node generations out of the
         * application deserializer and handler path. */
        auto body = codec.decode_body (encoded);
        if (!body) {
            reply_error (framework_exception_t (framework_error_kind_t::protocol_error,
                                                "Actor request envelope body is invalid"));
            return true;
        }
        if (header.message_name == actor_bound_session_bind_route_request_t::packet_name) {
            const auto route_client =
              std::atomic_load_explicit (&_state->route_client, std::memory_order_acquire);
            if (!route_client) {
                reply_error (framework_exception_t (
                  framework_error_kind_t::unavailable,
                  "Remote Actor session binding requires a RouteMesh client"));
                return true;
            }
            spot_route_internal_dispatcher_t dispatcher (*this, actor_gateway, *route_client,
                                                         serializers);
            route_received_packet_t received{record.source_node_rid,
                                             record.operation_id.low == 0
                                               ? std::nullopt
                                               : std::make_optional (record.operation_id.low),
                                             std::move (encoded), std::nullopt, record.received_at};
            auto response = dispatcher.dispatch_request (received, header, services);
            const auto reply_parts =
              response ? detail::encode_actor_reply (replies.create_reply_header (
                                                       runtime::messaging::message_kind_t::response,
                                                       header.channel_name, header),
                                                     std::move (response.value ()))
                       : detail::encode_actor_reply (
                           replies.create_error_header (
                             header.channel_name, header,
                             response.error ()
                               ? *response.error ()
                               : framework_exception_t (detail::failure_kind (response),
                                                        "Remote Actor session binding failed")),
                           zlink::message_t::from (""));
            (void) runtime::host::reply (record.reply_token, reply_parts.items ());
            return true;
        }
        auto actor_context =
          session_relay_admission
            ? std::move (session_relay_admission->value ())
            : actor_gateway.actor_context (actor, record.source_binding_generation);
        const auto handoff_operation =
          runtime::protocol::wire_operation_id_t{record.operation_id.high, record.operation_id.low};
        // A nonzero requested operation fixes the handoff identity. Stateful redelivery reuses
        // an application record's accepted typed identity; otherwise this transport record
        // supplies it (source node, operation, reply route; this node parks it). A legacy header
        // marker still prevents a second pending registration.
        const bool stamp_handoff = record.kind == service::record_kind_t::actor_request
                                   && (handoff_operation.high != 0 || handoff_operation.low != 0);
        auto accepted_handoff = [&] {
            if (!stamp_handoff)
                return read_handoff_identity (header.metadata.values ());
            if (record.application_record && record.application_record->actor_handoff_identity
                && record.application_record->actor_handoff_identity->project_to_wire)
                return *record.application_record->actor_handoff_identity;
            return handoff_identity_t{
              record.source_node_rid, zlink::routing_id_t::from (relay_parking_node_rid),
              handoff_identity_t::request_t{handoff_operation, record.reply_route_id}, true};
        }();
        std::optional<spot_node_builder_state_t::pending_handoff_request_key_t> handoff_pending;
        bool deferred_handoff_request = false;
        /* Native accepted records carry their original reply terminal. For
         * records without that owner, a request operation travels with a handoff
         * terminal route naming THIS node as the parking node, so its reply may return as a handoff terminal
         * whenever any downstream hop parks it — during the local transfer,
         * or on the follow target while its join is still completing. The
         * pending entry that restores the original reply token must exist
         * under exactly that stamping condition: gating it on the local
         * transfer state orphaned the terminal of a request that this node
         * relayed immediately but the target parked (the reply was replaced
         * by an empty one). An entry whose reply arrives inline instead is
         * erased by the relay observer below; an untouched entry expires at
         * its 30s deadline. A request without an attached route fence (e.g.
         * a local requester on the current owner) parks and replays exactly
         * like a fenced one; requiring the fence here silently orphaned its
         * terminal, leaving the requester waiting forever. */
        if (stamp_handoff
            && (!record.application_record || !record.application_record->native_reply)
            && !header.metadata.contains (detail::actor_handoff_source_node_key)) {
            const auto now = std::chrono::steady_clock::now ();
            auto handoff_source_fence =
              record.actor_route.value_or (runtime::protocol::actor_route_fence_t{});
            handoff_pending =
              handoff_pending_key (*accepted_handoff.source_owner_node,
                                   accepted_handoff.request->operation, handoff_source_fence);
            auto pending_request = spot_node_builder_state_t::pending_handoff_request_t{
              actor,
              std::move (handoff_source_fence),
              accepted_handoff.request->reply_route_id,
              record.reply_token,
              header,
              now + spot_node_builder_state_t::pending_handoff_request_t::default_timeout};
            if (admission_token) {
                admission_token->reserve_handoff_reply (*handoff_pending,
                                                        std::move (pending_request));
            } else {
                _state->lane
                  .run ([&] {
                      if (_state->pending_handoff_requests.size ()
                          < detail::max_pending_handoff_requests) {
                          const auto [_, inserted] = _state->pending_handoff_requests.emplace (
                            *handoff_pending, std::move (pending_request));
                          _state->management_next_due.store (
                            spot_node_builder_state_t::management_due_now,
                            std::memory_order_release);
                          deferred_handoff_request = inserted;
                      }
                  })
                  .get ();
            }
        }
        const auto request_header = header;
        auto terminal_claimed = std::make_shared<std::atomic_bool> (false);
        std::shared_ptr<std::atomic_bool> reply_settled;
        auto terminal_owner = std::make_shared<std::function<void ()>> (defer_terminal ());
        std::function<void ()> after_application_admission;
        if (record.kind == runtime::host::record_kind_t::actor_send && *terminal_owner) {
            // Spec 05 section 4.3 defines one-way acceptance at the target
            // mailbox/relay queue. Do not retain the source Session ingress
            // until application-handler completion: relocation sealing may be
            // queued behind that same handler.
            after_application_admission = [terminal_claimed, terminal_owner] {
                if (!terminal_claimed->exchange (true, std::memory_order_acq_rel))
                    (*terminal_owner) ();
            };
        }
        auto relayed = [&] {
            auto relay_metadata = spot_inbound_message_t{.content_type = header.content_type,
                                                         .values = header.metadata.values (),
                                                         .received_at = record.received_at};
            if (record.kind == runtime::host::record_kind_t::actor_request
                && !header.correlation_id.empty ()) {
                // Application correlation remains distinct from the service
                // OperationId used for terminal deduplication.
                relay_metadata.values.insert_or_assign (detail::actor_request_id_key,
                                                        header.correlation_id);
            }
            if (record.actor_route) {
                stamp_handoff_actor_route (relay_metadata.values, *record.actor_route,
                                           record.message_follow_hop_count);
            }
            std::function<void (const result_t<zlink::message_t> &)> settle_before_turn_end;
            if (!application_completed && record.kind == runtime::host::record_kind_t::actor_request
                && !record.reply_token.stream_reply_submission) {
                reply_settled = std::make_shared<std::atomic_bool> (false);
                settle_before_turn_end =
                  [request_header, reply_token = record.reply_token,
                   reply_settled] (const result_t<zlink::message_t> &result) mutable {
                      if (reply_settled->exchange (true, std::memory_order_acq_rel))
                          return;
                      reply_actor_request_outcome (request_header, reply_token,
                                                   static_cast<bool> (result),
                                                   result ? &result.value () : nullptr,
                                                   result.error (), detail::failure_kind (result));
                  };
            }
            return relay_actor_packet (
              actor, std::move (actor_context),
              record.kind == runtime::host::record_kind_t::actor_send
                ? stream_message_kind_t::send
                : stream_message_kind_t::request,
              header.message_name, body.value (), services, serializers, std::move (relay_metadata),
              admitted_message_follow_route && record.actor_route ? &*record.actor_route : nullptr,
              std::move (before_application_handler), std::move (after_application_admission),
              record.source_node_rid, handoff_operation, record.reply_route_id, header.deadline,
              record.release_mailbox_reservation, record.transferred_owner_byte_cost,
              admission_token, record.application_record,
              application_completed ? spot_handler_registry_t::actor_queue_dispatch_t::current_turn
                                    : spot_handler_registry_t::actor_queue_dispatch_t::acquire,
              std::move (accepted_handoff), false, record.reply_token.stream_reply_submission,
              std::move (settle_before_turn_end));
        }();
        if (!*terminal_owner && record.kind != runtime::host::record_kind_t::actor_request) {
            parts = std::move (encoded).take_items ();
            return false;
        }
        detail::observe_task_completion (
          relayed,
          [state = _state, admission_token, deferred_handoff_request,
           handoff_pending = std::move (handoff_pending), request_header, record_kind = record.kind,
           reply_token = record.reply_token, terminal_claimed, reply_settled, terminal_owner,
           application_completed, application_record = record.application_record] (
            const result_t<std::optional<zlink::message_t>> &result) mutable {
              /* An empty relay result retains the existing native reply owner
               * or the legacy pending entry while handoff replay owns the request.
               * For the legacy path, the reply token stays
               * in pending_handoff_requests and the handoff terminal from the
               * follow target restores the reply. Replying (or erasing the
               * entry) here would orphan that terminal. Any other outcome —
               * an immediate relayed reply or a relay failure — is terminal
               * right now, so the entry is settled and the requester answered
               * directly; without this, a cross-node request relayed through
               * the committed Message Follow source between the relocation
               * commit and the source cleanup lost its reply forever (the
               * requester's wire operation simply timed out). */
              const auto finish_application = [application_completed, result] {
                  if (application_completed)
                      application_completed ([result] { result.value (); });
              };
              const bool handoff_reserved =
                deferred_handoff_request
                || (admission_token && admission_token->handoff_reserved ());
              const bool parked =
                (handoff_reserved || (application_record && application_record->native_reply))
                && result && !result.value ();
              if (!parked && handoff_reserved) {
                  try {
                      state->lane
                        .run ([&] { state->pending_handoff_requests.erase (*handoff_pending); })
                        .get ();
                  }
                  catch (...) {
                  }
              }
              if (!parked && record_kind == runtime::host::record_kind_t::actor_request
                  && (!reply_settled
                      || !reply_settled->exchange (true, std::memory_order_acq_rel))) {
                  const zlink::message_t *payload =
                    result && result.value () ? &*result.value () : nullptr;
                  reply_actor_request_outcome (request_header, reply_token,
                                               static_cast<bool> (result), payload, result.error (),
                                               detail::failure_kind (result));
              }
              if (*terminal_owner && !terminal_claimed->exchange (true, std::memory_order_acq_rel))
                  (*terminal_owner) ();
              finish_application ();
          });
        if (terminal_deferred)
            *terminal_deferred = true;
        return true;
    }
    if (owner.owner_kind != runtime::host::owner_kind_t::spot
        || record.kind != runtime::host::record_kind_t::spot_control || !record.actor_control) {
        return false;
    }
    const auto &control = *record.actor_control;
    if (control.kind != runtime::host::lifecycle_kind_t::joined) {
        return true;
    }
    if (record.operation_kind != runtime::host::operation_kind_t::actor_join) {
        // The remote source emits a post-commit JOINED lifecycle notification
        // after the target has already admitted and materialized the actor.
        // It has no admission payload or reply token and must not re-enter the
        // admission handler.
        return true;
    }

    struct actor_join_dispatch_state_snapshot_t
    {
        std::string actor_type;
        bool targets_entry_spot = false;
        std::string local_node_rid;
    };
    auto join_dispatch_snapshot =
      _state->lane
        .run ([&] {
            actor_join_dispatch_state_snapshot_t result;
            const auto found = _state->actor_types_by_id.find (
              std::string (control.current_actor.actor_id ().value ()));
            if (found != _state->actor_types_by_id.end ())
                result.actor_type = found->second;
            if (_state->snapshot.entry_spot_name) {
                const auto entry =
                  _state->spot_ids_by_name.find (*_state->snapshot.entry_spot_name);
                result.targets_entry_spot =
                  entry != _state->spot_ids_by_name.end () && entry->second == owner.spot_id;
            }
            result.local_node_rid = detail::effective_spot_node_rid (_state->snapshot);
            return result;
        })
        .get ();
    auto &actor_type = join_dispatch_snapshot.actor_type;
    try {
        if (actor_type.empty ()) {
            const auto actor_id = std::string (control.current_actor.actor_id ().value ());
            const auto located = actor_type_from_authority (
              services.get_required<runtime::live_location_reader_t> (), actor_id);
            if (located && !located->empty ()) {
                actor_type = *located;
                _state->lane.run ([&] { _state->actor_types_by_id[actor_id] = actor_type; }).get ();
            }
        }
    }
    catch (...) {
        (void) runtime::host::actor_join_reply (
          record.reply_token,
          detail::result_access_t::failure<runtime::host::actor_join_result_t> (
            std::current_exception ()),
          {});
        return true;
    }
    if (actor_type.empty ()) {
        (void) runtime::host::actor_join_reply (
          record.reply_token,
          result_t<runtime::host::actor_join_result_t>::failure (
            framework_error_kind_t::not_found, "Actor Join target Actor type was not found"),
          {});
        return true;
    }

    const actor_ref_t actor = ::zlink::framework::detail::actor_ref_access_t::make (
      node_rid_t::from_string (std::string (control.current_actor.node_rid ().value ())),
      actor_type, std::string (control.current_actor.actor_id ().value ()),
      control.current_actor.object_generation (), std::string (control.current_actor.mesh_name ()));
    struct join_result_t
    {
        std::optional<result_t<actor_join_reply_t>> joined;
        std::function<void (std::function<void (result_t<void>)>)> source_leave;
        // A reply may have 0 bytes, so its size cannot tell that the Spot gave one.
        bool has_reply = false;
    };
    auto join_result = std::make_shared<join_result_t> ();
    /* The Join runs as the target Spot's lifecycle item and owns the reply and
     * the record terminal from here (Spot-Actor membership: Join on the
     * lifecycle lane). The Spot lifecycle drain waits for it at shutdown. */
    auto reply = std::make_shared<std::function<void (result_t<actor_join_reply_t>)>> (
      [reply_token = record.reply_token, join_result,
       deferred_terminal = defer_terminal ()] (result_t<actor_join_reply_t> joined) {
          if (!joined) {
              (void) runtime::host::actor_join_reply (
                reply_token,
                detail::propagate_failure<runtime::host::actor_join_result_t> (
                  joined, "target Actor Join failed"),
                {});
          } else {
              const std::vector<zlink::message_t> reply_parts =
                join_result->has_reply ? std::vector<zlink::message_t>{joined.value ().reply}
                                       : std::vector<zlink::message_t>{};
              (void) runtime::host::actor_join_reply (
                reply_token,
                result_t<runtime::host::actor_join_result_t>::success (
                  joined.value ().result_code == 0 ? runtime::host::actor_join_result_t::accepted
                                                   : runtime::host::actor_join_result_t::rejected),
                reply_parts);
          }
          if (deferred_terminal)
              deferred_terminal ();
      });
    const auto settle_once = [reply] (result_t<actor_join_reply_t> joined) {
        if (auto owned = std::exchange (*reply, {}))
            owned (std::move (joined));
    };
    const bool remote_transfer =
      parts.size () >= 10 && owner.spot_id != join_dispatch_snapshot.local_node_rid;
    dispatch_wire_actor_join_admission (
      spot_id_t (owner.spot_id), remote_transfer ? actor.actor_id ().value () : std::string_view{},
      [runtime = spot_node_runtime_t (_state), join_result, actor, control,
       join_spot_id = owner.spot_id, parts, remote_transfer,
       request = parts.empty () ? zlink::message_t{} : parts.front (),
       targets_entry_spot = join_dispatch_snapshot.targets_entry_spot,
       local_node_rid = join_dispatch_snapshot.local_node_rid, services = &services,
       serializers = &serializers, deadline = record.operation_deadline,
       create_content_type = control.content_type] () mutable -> task_t<void> {
          return run_actor_join_admission_task (
            std::move (runtime), std::move (join_result), std::move (actor), std::move (control),
            std::move (join_spot_id), std::move (parts), remote_transfer, std::move (request),
            targets_entry_spot, std::move (local_node_rid), services, serializers, deadline,
            std::move (create_content_type));
      },
      [join_result, settle_once] (result_t<void> rejected) {
          if (!join_result->joined)
              settle_once (detail::propagate_failure<actor_join_reply_t> (
                rejected, "Actor Join target admission failed"));
      },
      [join_result, settle_once] {
          if (!join_result->joined)
              return;
          auto joined = std::move (*join_result->joined);
          if (join_result->source_leave)
              join_result->source_leave ({});
          settle_once (std::move (joined));
      });
    if (terminal_deferred)
        *terminal_deferred = true;
    return true;
}

} // namespace detail
} // namespace zlink::framework
