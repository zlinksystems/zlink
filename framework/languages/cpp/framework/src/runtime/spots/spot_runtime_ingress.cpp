/* SPDX-License-Identifier: Elastic-2.0 */

#include "service_wire_validator.generated.hpp"

#include "spot_runtime_ingress_internal.hpp"
#include "runtime/messaging/application_failure.hpp"
#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/diagnostics/actor_delivery_diagnostics.hpp"

namespace zlink::framework
{

namespace
{
void report_actor_packet_rejection (const detail::spot_node_builder_state_t &state,
                                    std::string_view actor_id,
                                    std::string_view packet_name,
                                    bool request,
                                    std::exception_ptr error,
                                    auto &&enrich)
{
    detail::dispatch_error_reporter_t (state.dispatch).report_lazy ([&] {
        message_dispatch_error_event_t event{
          .surface = dispatch_error_surface_t::spot_actor,
          .message_kind =
            request ? dispatch_message_kind_t::actor_request : dispatch_message_kind_t::actor_send,
          .reason = dispatch_error_reason_t::stale_target,
          .action = request ? dispatch_error_action_t::reply_error : dispatch_error_action_t::drop,
          .packet_name = std::string (packet_name),
          .actor_id = std::string (actor_id),
          .exception = std::move (error),
          .mesh_name = state.snapshot.name};
        enrich (event);
        return event;
    });
    runtime::runtime_metrics_t metrics (state.monitoring);
    if (!request && metrics.enabled ())
        metrics.counter ("zlink.mesh_node.messages.dropped", "{message}", 1,
                         {{"mesh_name", state.snapshot.name},
                          {"surface", "actor"},
                          {"message_kind", "send"},
                          {"reason", "stale_target"}});
}

/* Spec 04-actor-model 6.8: a session disconnect that arrives while the Closing CAS is unresolved
 * waits for it. A failed CAS leaves the Actor alive, so `relay` judges the notification again; a
 * successful one drops it. `relay` is a coroutine parameter, so the arguments it owns outlive the
 * relay. */
template <typename Relay>
task_t<std::optional<zlink::message_t>> relay_after_actor_destroy (
  std::shared_ptr<detail::spot_node_builder_state_t::actor_destroy_t> destroy, Relay relay)
{
    const auto accepted = co_await runtime::await_result (destroy->accepted.task ());
    if (accepted)
        co_return result_t<std::optional<zlink::message_t>>::success (zlink::message_t{});
    co_return co_await relay ();
}

runtime::messaging::message_parts_t
handoff_reply_envelope (const runtime::messaging::envelope_header_t &request_header,
                        const result_t<zlink::message_t> &completed)
{
    detail::channel_reply_writer_t replies;
    auto terminal =
      completed ? detail::encode_actor_reply (
                    replies.create_reply_header (runtime::messaging::message_kind_t::response,
                                                 request_header.channel_name, request_header),
                    completed.value ())
                : detail::encode_actor_reply (
                    replies.create_error_header (
                      request_header.channel_name, request_header,
                      completed.error () ? *completed.error ()
                                         : framework_exception_t (detail::failure_kind (completed),
                                                                  "Actor handoff request failed")),
                    zlink::message_t{});
    return terminal;
}

void report_actor_handoff_request_trace (
  const std::shared_ptr<detail::spot_node_builder_state_t> &state,
  std::string marker,
  const actor_ref_t &actor_ref,
  std::string request_id,
  std::string transfer_id)
{
    if (!state || request_id.empty () || transfer_id.empty ()) {
        return;
    }
    if (detail::message_flow_tracer_t (state->dispatch)
          .enabled_for (message_flow_outcome_t::dispatched)) {
        detail::message_flow_tracer_t (state->dispatch)
          .trace (message_flow_outcome_t::dispatched, transfer_id, [&] {
              return message_flow_event_t{.outcome = message_flow_outcome_t::dispatched,
                                          .surface = dispatch_error_surface_t::spot_actor,
                                          .message_kind = dispatch_message_kind_t::actor_request,
                                          .packet_name = marker,
                                          .channel_name = "request",
                                          .correlation_id = request_id,
                                          .actor_id = std::string (actor_ref.actor_id ().value ()),
                                          .flow_id = transfer_id,
                                          .flow_origin = flow_origin_t::lifecycle};
          });
    }
}
} // namespace

namespace detail
{

std::string actor_request_dedup_key (std::string_view actor_key,
                                     const runtime::protocol::wire_operation_id_t &operation)
{
    auto result = actor_request_dedup_prefix (actor_key);
    result += std::to_string (operation.high);
    result += ":";
    result += std::to_string (operation.low);
    return result;
}

std::optional<std::uint64_t> handoff_u64 (const std::map<std::string, std::string> &metadata,
                                          std::string_view key)
{
    const auto found = metadata.find (std::string (key));
    if (found == metadata.end () || found->second.empty ())
        return std::nullopt;
    std::uint64_t value = 0;
    const auto parsed =
      std::from_chars (found->second.data (), found->second.data () + found->second.size (), value);
    if (parsed.ec != std::errc{} || parsed.ptr != found->second.data () + found->second.size ())
        return std::nullopt;
    return value;
}

namespace
{
bool valid_handoff_rid (const zlink::routing_id_t &rid) noexcept
{
    return std::any_of (rid.data (), rid.data () + rid.size (),
                        [] (auto byte) { return byte != 0; });
}

// Single decision owner for rejecting unhosted Actor delivery without implicit Entry Spot creation.
std::optional<framework_error_kind_t> unhosted_actor_rejection_kind (
  const runtime::protocol::actor_route_fence_t *admitted_message_follow_target,
  const zlink::routing_id_t &inbound_source_node_rid,
  bool allow_implicit_entry_creation) noexcept
{
    if (admitted_message_follow_target != nullptr)
        return framework_error_kind_t::unavailable;
    if (!allow_implicit_entry_creation || valid_handoff_rid (inbound_source_node_rid))
        return framework_error_kind_t::not_found;
    return std::nullopt;
}

std::optional<zlink::routing_id_t>
handoff_routing_id (const std::map<std::string, std::string> &metadata, const std::string &key)
{
    const auto found = metadata.find (key);
    if (found == metadata.end () || found->second.empty ())
        return std::nullopt;
    try {
        auto value = zlink::routing_id_t::from_hex (found->second);
        if (!valid_handoff_rid (value)) {
            return std::nullopt;
        }
        return value;
    }
    catch (...) {
        return std::nullopt;
    }
}
} // namespace

const zlink::routing_id_t *handoff_identity_t::requester () const noexcept
{
    return source_owner_node && valid_handoff_rid (*source_owner_node) ? &*source_owner_node
                                                                       : nullptr;
}

bool handoff_identity_t::can_forward () const noexcept
{
    return request && requester ();
}

bool handoff_identity_t::can_settle () const noexcept
{
    return can_forward () && parking_node && valid_handoff_rid (*parking_node)
           && (request->operation.high != 0 || request->operation.low != 0);
}

handoff_identity_t read_handoff_identity (const handoff_metadata_t &metadata)
{
    handoff_identity_t identity;
    identity.source_owner_node = handoff_routing_id (metadata, actor_handoff_source_node_key);
    if (!identity.source_owner_node)
        return identity;
    identity.parking_node =
      handoff_routing_id (metadata, std::string (actor_handoff_parking_node_key));
    const auto high = handoff_u64 (metadata, actor_handoff_operation_high_key);
    const auto low = handoff_u64 (metadata, actor_handoff_operation_low_key);
    const auto reply_id = handoff_u64 (metadata, actor_handoff_reply_route_key);
    if (high && low && reply_id)
        identity.request = handoff_identity_t::request_t{{*high, *low}, *reply_id};
    return identity;
}

std::optional<handoff_terminal_route_t> handoff_terminal_route (const handoff_identity_t &identity,
                                                                const handoff_metadata_t &metadata)
{
    if (!identity.can_settle ())
        return std::nullopt;
    return handoff_terminal_route_t{
      *identity.parking_node, *identity.source_owner_node, identity.request->operation,
      identity.request->reply_route_id,
      handoff_actor_route (metadata).value_or (runtime::protocol::actor_route_fence_t{})};
}

void settle_pending_handoff_request (
  detail::spot_node_builder_state_t::pending_handoff_request_t pending,
  const result_t<zlink::message_t> &completed)
{
    auto terminal = handoff_reply_envelope (pending.request_header, completed);
    (void) runtime::host::reply (*pending.reply_token, terminal.items ());
}

task_t<bool> send_handoff_terminal (std::shared_ptr<detail::spot_node_builder_state_t> state,
                                    std::optional<handoff_terminal_route_t> route,
                                    result_t<zlink::message_t> completed)
{
    if (!route) {
        report_handoff_terminal_drop (state, "missing_parking_node");
        co_return true;
    }
    const auto local_node_rid = co_await state->lane.run_task (
      [&] { return detail::effective_spot_node_rid (state->snapshot); });
    if (route->parking_node.to_string () == local_node_rid) {
        const auto pending = co_await state->lane.run_task (
          [&] () -> std::optional<detail::spot_node_builder_state_t::pending_handoff_request_t> {
              const auto found = state->pending_handoff_requests.find (handoff_pending_key (
                route->source_owner_node, route->operation, route->source_fence));
              if (found == state->pending_handoff_requests.end ()
                  || found->second.reply_route_id != route->reply_route_id
                  || route->parking_node.to_string () != local_node_rid) {
                  return std::nullopt;
              }
              auto pending = std::move (found->second);
              state->pending_handoff_requests.erase (found);
              return pending;
          });
        if (!pending) {
            co_return true;
        }
        settle_pending_handoff_request (std::move (*pending), completed);
        co_return true;
    }
    const auto terminal_sender =
      co_await state->lane.run_task ([&] { return state->actor_handoff_terminal_sender; });
    if (!terminal_sender)
        co_return false;
    co_return co_await terminal_sender (route->parking_node, route->source_owner_node,
                                        route->operation, route->reply_route_id,
                                        route->source_fence, completed);
}

task_t<bool> settle_handoff_packet (std::shared_ptr<detail::spot_node_builder_state_t> state,
                                    std::shared_ptr<runtime::serial_application_record_t> record,
                                    bool request,
                                    std::optional<handoff_terminal_route_t> route,
                                    result_t<zlink::message_t> completed)
{
    const auto has_native_terminal = record && record->native_reply;
    // The admitted handoff packet determines whether completion carries an application reply.
    if (!request)
        co_return !has_native_terminal || record->complete_native (std::nullopt);
    if (!has_native_terminal)
        co_return co_await send_handoff_terminal (state, route, completed);
    auto header = detail::decode_actor_packet_header (
      record->application_header (), detail::stream_message_kind_t::request, false);
    if (!header)
        std::rethrow_exception (header.exception ());
    auto terminal = handoff_reply_envelope (header.value (), completed);
    co_return record->complete_native (
      runtime::protocol::application_payload_t::from_parts (terminal.items ()));
}

task_t<void> fail_handoff_backlog (std::shared_ptr<detail::spot_node_builder_state_t> state,
                                   std::vector<detail::handoff_packet_t> discarded,
                                   const actor_ref_t *sealed_actor)
{
    if (sealed_actor) {
        if (auto native = state->native_node.lock ())
            native->fail_pending_actor_ingress (*sealed_actor);
    }
    const auto report = [state] (const result_t<bool> &result) {
        if (!result || !result.value ())
            report_handoff_terminal_drop (state, "discarded_backlog_terminal_failed");
        return result_t<void>::success ();
    };
    std::vector<task_t<void>> pending;
    for (auto &packet : discarded) {
        auto failure = result_t<zlink::message_t>::failure (
          framework_error_kind_t::unavailable, sealed_actor
                                                 ? "Actor Join completion failed"
                                                 : "Actor transfer ended before backlog replay");
        if (sealed_actor) {
            if (!packet.is_request)
                detail::trace_actor_send_drop (state->dispatch, sealed_actor->actor_id ().value (),
                                               packet.application_record.get (),
                                               packet.packet_name);
            report_actor_packet_rejection (
              *state, sealed_actor->actor_id ().value (), packet.packet_name, packet.is_request,
              failure.exception (), [&] (message_dispatch_error_event_t &event) {
                  if (const auto *rid = packet.identity.requester ())
                      event.source_rid = rid->to_hex ();
                  else if (const auto *record = packet.application_record
                                                  ? packet.application_record->identity ()
                                                  : nullptr) {
                      std::span<const std::uint8_t> rid;
                      if (record->application_record)
                          rid = record->application_record->source.node_routing_id;
                      else if (record->frozen_record)
                          rid = runtime::protocol::frozen_source_node_rid (
                            record->frozen_record->record);
                      if (!rid.empty ())
                          event.source_rid =
                            zlink::routing_id_t::from (rid.data (), rid.size ()).to_hex ();
                  }
                  if (const auto corr = packet.metadata.find (actor_request_id_key);
                      corr != packet.metadata.end ())
                      event.correlation_id = corr->second;
              });
        }
        auto terminal = settle_handoff_packet (
          state, std::move (packet.application_record), packet.is_request,
          handoff_terminal_route (packet.identity, packet.metadata), std::move (failure));
        if (terminal.await_ready ())
            report (detail::task_result_access_t::read (terminal));
        else
            pending.push_back (detail::project_task_terminal<void> (terminal, report));
    }
    discarded.clear ();
    for (auto &terminal : pending)
        co_await terminal;
}

std::optional<runtime::protocol::actor_route_fence_t>
handoff_actor_route (const std::map<std::string, std::string> &metadata)
{
    const auto actor_id = metadata.find (std::string (detail::actor_handoff_route_actor_id_key));
    const auto target_node =
      handoff_routing_id (metadata, std::string (detail::actor_handoff_route_target_node_key));
    const auto object_generation =
      handoff_u64 (metadata, detail::actor_handoff_route_object_generation_key);
    const auto target_node_generation =
      handoff_u64 (metadata, detail::actor_handoff_route_target_node_generation_key);
    const auto authority_generation =
      handoff_u64 (metadata, detail::actor_handoff_route_authority_generation_key);
    const auto lease_generation =
      handoff_u64 (metadata, detail::actor_handoff_route_lease_generation_key);
    if (actor_id == metadata.end () || actor_id->second.empty () || !target_node
        || !object_generation || !target_node_generation || !authority_generation
        || !lease_generation || *object_generation == 0 || *target_node_generation == 0
        || *authority_generation == 0 || *lease_generation == 0) {
        return std::nullopt;
    }
    return runtime::protocol::actor_route_fence_t{actor_id->second,         *object_generation,
                                                  target_node->to_bytes (), *target_node_generation,
                                                  *authority_generation,    *lease_generation};
}

void spot_node_runtime_t::on_actor_packet_relay (
  std::function<
    task_t<std::optional<zlink::message_t>> (const actor_ref_t &,
                                             actor_context_t,
                                             stream_message_kind_t,
                                             std::string_view,
                                             const zlink::message_t &,
                                             service_provider_t &,
                                             serializer_registry_t &,
                                             spot_inbound_message_t,
                                             const runtime::protocol::actor_route_fence_t *)> relay)
{
    _state->lane.run ([&] { _state->actor_packet_relay = std::move (relay); }).get ();
}

void spot_node_runtime_t::on_actor_message_follow (
  std::function<
    task_t<std::optional<zlink::message_t>> (const actor_ref_t &,
                                             const runtime::messaging::envelope_header_t &,
                                             const zlink::message_t &,
                                             std::chrono::milliseconds,
                                             const zlink::routing_id_t &,
                                             const runtime::protocol::actor_route_fence_t &,
                                             std::uint8_t,
                                             const runtime::protocol::wire_operation_id_t &,
                                             std::uint64_t)> relay)
{
    _state->lane.run ([&] { _state->actor_message_follow_relay = std::move (relay); }).get ();
}

void spot_node_runtime_t::on_actor_handoff_terminal (
  std::function<task_t<bool> (const zlink::routing_id_t &,
                              const zlink::routing_id_t &,
                              const runtime::protocol::wire_operation_id_t &,
                              std::uint64_t,
                              const runtime::protocol::actor_route_fence_t &,
                              const result_t<zlink::message_t> &)> sender)
{
    _state->lane.run ([&] { _state->actor_handoff_terminal_sender = std::move (sender); }).get ();
}

void spot_node_runtime_t::on_actor_leave_notification (
  std::function<task_t<zlink::submit_result_t> (const zlink::routing_id_t &,
                                                std::vector<zlink::message_t>)> sender)
{
    _state->lane.run ([&] { _state->actor_leave_notification_sender = std::move (sender); }).get ();
}

void spot_node_runtime_t::invalidate_message_follow_route (
  const runtime::protocol::message_follow_notice_t &notice)
{
    const auto *source = std::get_if<runtime::protocol::spot_route_fence_t> (&notice.source);
    const auto *target = std::get_if<runtime::protocol::spot_route_fence_t> (&notice.target);
    if (!source || !target || source->spot_id != target->spot_id || source->object_generation == 0
        || source->object_generation != target->object_generation
        || source->target_node_routing_id.empty () || source->target_node_generation == 0
        || source->owner_lease_generation == 0 || target->target_node_routing_id.empty ()
        || target->target_node_generation == 0 || target->owner_lease_generation == 0
        || target->authority_owner_generation <= source->authority_owner_generation)
        return;
    const auto resolver = _state->lane.run ([&] { return _state->spot_location_resolver; }).get ();
    if (!resolver)
        return;
    runtime::spot_address_t expected;
    expected.spot_id = source->spot_id;
    expected.node_rid = zlink::routing_id_t::from (source->target_node_routing_id);
    expected.node_generation = source->target_node_generation;
    expected.object_generation = source->object_generation;
    expected.authority_owner_generation = source->authority_owner_generation;
    expected.owner.lease_generation = static_cast<std::int64_t> (source->owner_lease_generation);
    (void) resolver->invalidate_spot_address_if_matches (source->spot_id, expected);
}

task_t<std::optional<zlink::message_t>>
spot_node_runtime_t::relay_actor_packet (const actor_ref_t &actor_ref,
                                         actor_context_t actor_context,
                                         std::string_view packet_name,
                                         const zlink::message_t &message,
                                         service_provider_t &services,
                                         serializer_registry_t &serializers,
                                         spot_inbound_message_t metadata)
{
    co_return co_await relay_actor_packet (actor_ref, std::move (actor_context),
                                           stream_message_kind_t::request, packet_name, message,
                                           services, serializers, std::move (metadata));
}

task_t<std::optional<zlink::message_t>> spot_node_runtime_t::relay_actor_packet (
  const actor_ref_t &actor_ref,
  actor_context_t actor_context,
  stream_message_kind_t message_kind,
  std::string_view packet_name,
  const zlink::message_t &message,
  service_provider_t &services,
  serializer_registry_t &serializers,
  spot_inbound_message_t metadata,
  const runtime::protocol::actor_route_fence_t *admitted_message_follow_target,
  runtime::handler_entry_t before_application_handler,
  std::function<void ()> after_application_admission,
  zlink::routing_id_t inbound_source_node_rid,
  runtime::protocol::wire_operation_id_t inbound_operation,
  std::uint64_t inbound_reply_route_id,
  std::optional<std::string> inbound_deadline,
  std::function<void ()> transfer_owner_reservation,
  std::size_t transferred_owner_byte_cost,
  std::shared_ptr<actor_dispatch_admission_token_t> admission_token,
  std::shared_ptr<runtime::serial_application_record_t> application_record,
  spot_handler_registry_t::actor_queue_dispatch_t actor_queue_dispatch,
  std::optional<handoff_identity_t> accepted_handoff,
  bool allow_implicit_entry_creation,
  std::shared_ptr<stream_reply_submission_t> reply_submission,
  std::function<void (const result_t<zlink::message_t> &)> settle_before_turn_end)
{
    // This member coroutine can be entered through a short-lived runtime
    // wrapper. Keep the node state in the frame for the terminal path below:
    // a handler may suspend for a relocating Join, after which completion
    // updates the request deduplication table.
    const auto state_owner = _state;
    if (application_record && before_application_handler)
        application_record->admission.retain_initial (std::move (before_application_handler));
    if (!accepted_handoff)
        accepted_handoff = read_handoff_identity (metadata.values);
    if (application_record && message_kind == stream_message_kind_t::request)
        application_record->actor_handoff_identity =
          std::make_shared<const handoff_identity_t> (*accepted_handoff);
    if (::zlink::framework::detail::actor_ref_access_t::empty (actor_ref)) {
        co_return result_t<std::optional<zlink::message_t>>::failure (
          framework_error_kind_t::not_found, "actor ref is empty");
    }

    const auto key = actor_key (actor_ref);
    const auto dispatch_kind = message_kind == stream_message_kind_t::send
                                 ? dispatch_message_kind_t::actor_send
                                 : dispatch_message_kind_t::actor_request;
    report_actor_dispatch_stage_trace (
      _state, message_flow_outcome_t::received, dispatch_kind, packet_name, {},
      actor_ref.actor_id ().value (), "relay_actor_packet.enter",
      admitted_message_follow_target == nullptr ? "follow_fence=none" : "follow_fence=present");
    const bool session_disconnected =
      message_kind == stream_message_kind_t::request
      && packet_name == runtime::protocol::session_disconnected_packet_name;
    struct actor_relay_prefence_state_snapshot_t
    {
        std::optional<framework_error_kind_t> destroy_rejection;
        bool authority_projected = false;
        bool has_current_authority = false;
        std::optional<runtime::protocol::actor_route_fence_t> authority_fence;
        // Set only for a session disconnect, which no destroy rejects.
        bool actor_ended = false;
        std::shared_ptr<detail::spot_node_builder_state_t::actor_destroy_t> pending_destroy{};
    };
    // The token remembers what its first admission saw. A session disconnect can come back here
    // after a destroy failed, so it always reads the current state.
    const auto prefence_snapshot =
      admission_token && !session_disconnected
        ? actor_relay_prefence_state_snapshot_t{admission_token->initial_destroy_rejection (), true,
                                                admission_token->initial_authority_fence ()
                                                  .has_value (),
                                                admission_token->initial_authority_fence ()}
        : _state->lane.run_sync ([&] {
              actor_relay_prefence_state_snapshot_t snapshot;
              if (session_disconnected) {
                  const auto generation = actor_ref.object_generation ();
                  snapshot.actor_ended = _state->actor_ended (key, generation);
                  snapshot.pending_destroy = _state->actor_destroy (key, generation);
              } else {
                  snapshot.destroy_rejection = _state->actor_destroy_rejection (key);
              }
              if (snapshot.destroy_rejection || snapshot.actor_ended || snapshot.pending_destroy)
                  return snapshot;
              snapshot.authority_projected = admitted_message_follow_target != nullptr;
              const auto current = _state->actor_authority_fences.find (key);
              snapshot.has_current_authority = current != _state->actor_authority_fences.end ();
              if (snapshot.has_current_authority && snapshot.authority_projected)
                  snapshot.authority_fence = current->second;
              return snapshot;
          });
    if (prefence_snapshot.destroy_rejection) {
        co_return result_t<std::optional<zlink::message_t>>::failure (
          *prefence_snapshot.destroy_rejection, "actor destruction is pending");
    }
    if (prefence_snapshot.actor_ended)
        co_return result_t<std::optional<zlink::message_t>>::success (zlink::message_t{});
    if (prefence_snapshot.pending_destroy) {
        // The wait keeps neither the receive supply nor the Actor's turn: other work of this Actor
        // is judged meanwhile, and the notification takes a new turn if the Actor survives.
        if (application_record)
            application_record->admission.discard ();
        else
            before_application_handler ();
        if (actor_queue_dispatch == spot_handler_registry_t::actor_queue_dispatch_t::current_turn) {
            if (const auto turn = detail::capture_current_serial_turn ())
                (void) turn->finish_handler ({}, true);
        }
        auto relayed = [&] {
            auto context = detail::capture_ambient_context ();
            context.wait_owner = {};
            detail::serial_turn_scope_t no_turn (nullptr);
            const auto ambient = detail::enter_ambient_context (context, false);
            return relay_after_actor_destroy (
              prefence_snapshot.pending_destroy,
              [runtime = *this, actor = actor_ref, actor_context = std::move (actor_context),
               body = message, &services, &serializers, metadata = std::move (metadata),
               follow_target = admitted_message_follow_target
                                 ? std::make_optional (*admitted_message_follow_target)
                                 : std::nullopt,
               after_application_admission = std::move (after_application_admission),
               inbound_source_node_rid, inbound_operation, inbound_reply_route_id,
               inbound_deadline = std::move (inbound_deadline),
               transfer_owner_reservation = std::move (transfer_owner_reservation),
               transferred_owner_byte_cost, admission_token = std::move (admission_token),
               application_record = std::move (application_record),
               accepted_handoff = std::move (accepted_handoff),
               allow_implicit_entry_creation] () mutable {
                  return runtime.relay_actor_packet (
                    actor, std::move (actor_context), stream_message_kind_t::request,
                    runtime::protocol::session_disconnected_packet_name, body, services,
                    serializers, std::move (metadata), follow_target ? &*follow_target : nullptr,
                    {}, std::move (after_application_admission), inbound_source_node_rid,
                    inbound_operation, inbound_reply_route_id, std::move (inbound_deadline),
                    std::move (transfer_owner_reservation), transferred_owner_byte_cost,
                    std::move (admission_token), std::move (application_record),
                    spot_handler_registry_t::actor_queue_dispatch_t::acquire,
                    std::move (accepted_handoff), allow_implicit_entry_creation);
              });
        }();
        co_return co_await relayed;
    }
    // A cold hit carries no follow fence (e.g. a client probing the actor's
    // former owner directly, unaware it already relocated). Relocation
    // preserves ObjectGeneration, so a retained Message Follow route for this
    // key at the actor's believed generation is this node's own source fence
    // for that route; borrow it so the fence-validated relay path below
    // (which normally only runs for an already-fenced hop) also covers the
    // very first hop instead of falling through to a local spot lookup that
    // can never resolve (the route points at the remote target's spot).
    runtime::protocol::actor_route_fence_t synthesized_follow_fence;
    if (admitted_message_follow_target == nullptr) {
        if (const auto found =
              _state->actor_transfer_coordinator->message_follow_source_for_generation (
                key, actor_ref.object_generation ())) {
            synthesized_follow_fence = *found;
            admitted_message_follow_target = &synthesized_follow_fence;
        }
    }
    if (admitted_message_follow_target != nullptr) {
        auto current_fence = prefence_snapshot.authority_fence;
        if (!prefence_snapshot.authority_projected) {
            current_fence = _state->lane.run_sync ([&] {
                const auto current = _state->actor_authority_fences.find (key);
                return current == _state->actor_authority_fences.end ()
                         ? std::optional<runtime::protocol::actor_route_fence_t>{}
                         : std::make_optional (current->second);
            });
        }
        // The exact adoption fence gates only when this node retains state
        // that could be confused with an older incarnation: a recorded
        // adoption fence or a retained Message Follow source route. A
        // fenced packet the mesh route admission already accepted for an
        // actor without either dispatches to the current local authority.
        bool targets_current_authority =
          current_fence ? *current_fence == *admitted_message_follow_target
                        : !_state->actor_transfer_coordinator->has_message_follow_route (key);
        if (!targets_current_authority && current_fence) {
            //  Spec 21 §6.3: a followed message is deliverable when the
            //  new owner's AuthorityOwnerGeneration is greater than the
            //  edge value the previous owner retained at move
            //  completion — forwarding can traverse several moves, so
            //  the final owner's fence is ordered against, not equal
            //  to, the followed edge's fence. The object incarnation
            //  and the fenced target node must still match exactly.
            const auto &m = *admitted_message_follow_target;
            targets_current_authority =
              current_fence->actor_id == m.actor_id
              && current_fence->object_generation == m.object_generation
              && current_fence->target_node_routing_id == m.target_node_routing_id
              && current_fence->authority_owner_generation > m.authority_owner_generation;
        }
        if (!targets_current_authority
            && !matches_actor_message_follow_source (actor_ref, *admitted_message_follow_target)) {
            report_actor_dispatch_stage_trace (
              _state, message_flow_outcome_t::received, dispatch_kind, packet_name, {},
              actor_ref.actor_id ().value (), "relay_actor_packet.follow_admission",
              "accepted=false");
            {
                //  Spec 26 Detailed-scope diagnostics: retain both fence
                //  tuples in the Detailed-only stage/result extension without
                //  overloading any standard address attribute.
                detail::message_flow_tracer_t (_state->dispatch)
                  .trace (message_flow_outcome_t::dropped, [&, current_fence] {
                      const auto describe = [] (
                                              const runtime::protocol::actor_route_fence_t &fence) {
                          return fence.actor_id + "/og=" + std::to_string (fence.object_generation)
                                 + "/ng=" + std::to_string (fence.target_node_generation)
                                 + "/ag=" + std::to_string (fence.authority_owner_generation)
                                 + "/lg=" + std::to_string (fence.owner_lease_generation);
                      };
                      auto event = message_flow_event_t{
                        message_flow_outcome_t::dropped, dispatch_error_surface_t::spot_actor,
                        dispatch_message_kind_t::actor_send, std::string ("follow_fence")};
                      event.detail_stage = "admission";
                      event.detail_result = !current_fence ? std::string ("local=none")
                                                           : "local=" + describe (*current_fence);
                      event.detail_result = *event.detail_result + " message="
                                            + describe (*admitted_message_follow_target);
                      event.actor_id = std::string (actor_ref.actor_id ().value ());
                      event.reason = message_flow_reason_t::stale_target;
                      return event;
                  });
            }
            co_return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::unavailable,
              "Actor Message Follow target fence is not admitted");
        }
        report_actor_dispatch_stage_trace (_state, message_flow_outcome_t::received, dispatch_kind,
                                           packet_name, {}, actor_ref.actor_id ().value (),
                                           "relay_actor_packet.follow_admission", "accepted=true");
    } else {
        report_actor_dispatch_stage_trace (_state, message_flow_outcome_t::received, dispatch_kind,
                                           packet_name, {}, actor_ref.actor_id ().value (),
                                           "relay_actor_packet.follow_admission", "required=false");
    }
    if (!prefence_snapshot.has_current_authority
        && (admitted_message_follow_target == nullptr
            || !matches_actor_message_follow_source (actor_ref, *admitted_message_follow_target))) {
        if (const auto host = _state->native_node.lock ();
            host
            && host->objects ().finalized_relocation_source (
              runtime::stateful::object_kind_t::actor, std::string (actor_ref.actor_id ().value ()),
              actor_ref.object_generation ())) {
            co_return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::unavailable,
              "Actor relocation source has no Message Follow route");
        }
    }
    const auto handoff = metadata.values.find ("__zlink.actorHandoffBacklog");
    const auto handoff_transfer_id = metadata.values.find ("__zlink.actorTransferId");
    if (handoff != metadata.values.end () && handoff->second == "true"
        && handoff_transfer_id != metadata.values.end () && !handoff_transfer_id->second.empty ()) {
        if (actor_transfer_marker_enabled ()) {
            emit_actor_transfer_marker ("backlog_enqueued", actor_ref, handoff_transfer_id->second,
                                        actor_spot (actor_ref));
        }
    }
    // A node can become the current owner again while an older source route
    // for the same Actor incarnation is still retained. Resolve that exact
    // authority before choosing the handoff backlog: packets admitted through
    // a committed source Message Follow edge must relay immediately. Keeping
    // those post-commit arrivals in the source backlog lets a continuous
    // producer prevent finish_move_replay() from ever observing it empty.
    std::optional<runtime::protocol::actor_route_fence_t> phase_authority_fence;
    std::optional<actor_dispatch_admission_token_t::phase_snapshot_t::warm_materialization_t>
      warm_materialization;
    const auto actor_request_packet_name =
      message_kind == stream_message_kind_t::request ? packet_name : std::string_view{};
    if (admission_token) {
        const auto phase =
          admission_token->acquire_dispatch_phase (actor_ref, actor_request_packet_name);
        if (!phase) {
            co_return detail::propagate_failure<std::optional<zlink::message_t>> (
              phase, "actor dispatch admission failed");
        }
        phase_authority_fence = phase.value ().authority_fence;
        warm_materialization = std::move (phase.value ().warm_materialization);
    }
    bool targets_current_authority = admitted_message_follow_target == nullptr;
    if (admitted_message_follow_target != nullptr) {
        const auto current_fence =
          admission_token ? phase_authority_fence : _state->lane.run_sync ([&] {
              const auto current = _state->actor_authority_fences.find (key);
              return current == _state->actor_authority_fences.end ()
                       ? std::optional<runtime::protocol::actor_route_fence_t>{}
                       : std::make_optional (current->second);
          });
        targets_current_authority =
          current_fence ? *current_fence == *admitted_message_follow_target
                        : !_state->actor_transfer_coordinator->has_message_follow_route (key);
        if (!targets_current_authority && current_fence) {
            const auto &m = *admitted_message_follow_target;
            targets_current_authority =
              current_fence->actor_id == m.actor_id
              && current_fence->object_generation == m.object_generation
              && current_fence->target_node_routing_id == m.target_node_routing_id
              && current_fence->authority_owner_generation > m.authority_owner_generation;
        }
    }
    // Both initial and final admission use the same Message Follow operation,
    // preserving its identity, payload, reply route and original deadline.
    auto relay_message_follow =
      [&] (const runtime::protocol::actor_route_fence_t &source_fence,
           const detail::handoff_packet_t &packet) -> task_t<std::optional<zlink::message_t>> {
        auto relay =
          admission_token
            ? admission_token->actor_message_follow_relay ()
            : state_owner->lane.run_sync ([&] { return state_owner->actor_message_follow_relay; });
        if (!relay)
            co_return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::unavailable, "Actor Message Follow relay is unavailable");
        std::uint8_t incoming_hop_count = 0;
        if (const auto hop = packet.metadata.find ("__zlink.messageFollowHopCount");
            hop != packet.metadata.end ()) {
            const auto parsed = std::stoul (hop->second);
            if (parsed > runtime::protocol::service_wire::BOUNDS.messageFollowHopCount)
                co_return result_t<std::optional<zlink::message_t>>::failure (
                  framework_error_kind_t::protocol_error,
                  "Actor Message Follow hop count is invalid");
            incoming_hop_count = static_cast<std::uint8_t> (parsed);
        }
        runtime::messaging::envelope_header_t header;
        header.kind = packet.is_request ? runtime::messaging::message_kind_t::request
                                        : runtime::messaging::message_kind_t::command;
        header.channel_name = "actor";
        header.message_name = packet.packet_name;
        header.content_type = packet.content_type;
        auto wire_metadata = packet.metadata;
        write_handoff_identity (wire_metadata, packet.identity);
        header.metadata = std::move (wire_metadata);
        header.deadline = std::move (inbound_deadline);
        co_return co_await relay (actor_ref, header, message, std::chrono::seconds (30),
                                  inbound_source_node_rid, source_fence, incoming_hop_count,
                                  inbound_operation, inbound_reply_route_id);
    };
    const auto dispatch_flow = message_kind == stream_message_kind_t::send
                                   && runtime::flow_context_t::tracing (
                                     detail::message_flow_tracer_t (state_owner->dispatch).mode ())
                                 ? runtime::flow_context_t::current ()
                                 : std::optional<runtime::flow_value_t>{};
    const auto report_rejection = [&] (std::exception_ptr error = {}) {
        report_actor_packet_rejection (
          *state_owner, actor_ref.actor_id ().value (), packet_name,
          message_kind == stream_message_kind_t::request, std::move (error),
          [&] (message_dispatch_error_event_t &event) {
              event.source_rid = inbound_source_node_rid.to_hex ();
              event.correlation_id = metadata.correlation_id;
              if (const auto corr = metadata.values.find (detail::actor_request_id_key);
                  !event.correlation_id && corr != metadata.values.end ())
                  event.correlation_id = corr->second;
              if (dispatch_flow) {
                  event.flow_id = dispatch_flow->flow_id;
                  event.flow_origin = dispatch_flow->origin;
              }
          });
    };
    const auto reject_handoff_packet = [&] (detail::handoff_append_result_t admission) {
        if (admission == detail::handoff_append_result_t::join_completion_failed) {
            auto failure = result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::unavailable, "Actor Join completion failed");
            report_rejection (failure.exception ());
            if (message_kind == stream_message_kind_t::send) {
                detail::trace_actor_send_drop (state_owner->dispatch,
                                               actor_ref.actor_id ().value (), nullptr, packet_name,
                                               dispatch_flow ? &*dispatch_flow : nullptr);
                return result_t<std::optional<zlink::message_t>>::success (zlink::message_t{});
            }
            return failure;
        }
        return detail::result_access_t::failure<std::optional<zlink::message_t>> (
          detail::make_origin_exception (framework_error_kind_t::unavailable,
                                         detail::failure_origin_t::actor_transfer_in_progress,
                                         "actor transfer is in progress"));
    };
    // Initial admission may release this packet while materialization prepares
    // the Actor queue. Final admission rechecks and posts in one coordinator turn.
    std::optional<detail::handoff_packet_t> dispatch_packet;
    {
        if (message_kind == stream_message_kind_t::request && inbound_deadline)
            metadata.values[std::string (detail::actor_handoff_deadline_key)] = *inbound_deadline;
        // In-flight handoff (§10.2-1): actor packets that arrive while the actor
        // is moving are preserved in arrival order and travel to the target with
        // the commit. Sends co_return
        // the empty success shape so preservation is indistinguishable from
        // immediate dispatch. A preserved request keeps its source reply token;
        // the target sends one internal terminal envelope after replay.
        const bool is_request = message_kind == stream_message_kind_t::request;
        auto packet_admission = _state->actor_transfer_coordinator->admit_dispatch_packet (
          key, admitted_message_follow_target, targets_current_authority,
          detail::handoff_packet_t{std::string (packet_name),
                                   application_record ? std::vector<std::uint8_t>{}
                                                      : message.to_bytes (),
                                   metadata.content_type, metadata.values, is_request,
                                   application_record, *accepted_handoff});
        const auto targets_committed_source = !targets_current_authority
                                              && admitted_message_follow_target != nullptr
                                              && packet_admission.matches_message_follow_source;
        const auto append_result = packet_admission.append_result;
        dispatch_packet = std::move (packet_admission.released_packet);
        const auto append_result_name = [&] {
            switch (append_result) {
                case detail::handoff_append_result_t::not_moving:
                    return "not_moving";
                case detail::handoff_append_result_t::appended:
                    return "appended";
                case detail::handoff_append_result_t::duplicate_request:
                    return "duplicate_request";
                case detail::handoff_append_result_t::join_completion_failed:
                    return "join_completion_failed";
            }
            return "unknown";
        }();
        if (_state
            && detail::message_flow_tracer_t (_state->dispatch)
                 .enabled (message_flow_log_mode_t::detailed)) {
            report_actor_dispatch_stage_trace_lazy (
              _state,
              append_result == detail::handoff_append_result_t::appended && !application_record
                ? message_flow_outcome_t::admitted
                : message_flow_outcome_t::received,
              dispatch_kind, packet_name, {}, actor_ref.actor_id ().value (),
              "relay_actor_packet.try_append_backlog",
              [&] { return "result=" + std::string (append_result_name); });
        }
        if (append_result == detail::handoff_append_result_t::appended) {
            if (actor_transfer_marker_enabled ()) {
                emit_actor_transfer_marker (
                  "handoff_backlog", actor_ref,
                  _state->actor_transfer_coordinator->transfer_id (key).value_or (key));
            }
            if (is_request) {
                const auto request_id = metadata.values.find ("__zlink.actorRequestId");
                if (request_id != metadata.values.end ()) {
                    if (detail::message_flow_tracer_t (_state->dispatch)
                          .enabled_for (message_flow_outcome_t::dispatched)) {
                        report_actor_handoff_request_trace (
                          _state, "handoff_request_frame", actor_ref, request_id->second,
                          _state->actor_transfer_coordinator->transfer_id (key).value_or (key));
                    }
                }
            }
            if (after_application_admission)
                after_application_admission ();
            if (!is_request) {
                co_return result_t<std::optional<zlink::message_t>>::success (zlink::message_t{});
            }
            co_return result_t<std::optional<zlink::message_t>>::success (std::nullopt);
        }
        if (append_result != detail::handoff_append_result_t::not_moving)
            co_return reject_handoff_packet (append_result);

        // Only the exact committed target fence may bypass an older Message
        // Follow route; matching the node or ObjectGeneration alone is
        // insufficient (Spec 21 §6.3).
        if (!targets_current_authority && !targets_committed_source) {
            co_return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::unavailable,
              "Actor Message Follow target fence is no longer current");
        }
        if (!targets_current_authority && targets_committed_source)
            co_return co_await relay_message_follow (*admitted_message_follow_target,
                                                     *dispatch_packet);
    }

    using actor_factory_registration_t =
      detail::spot_node_builder_state_t::actor_factory_registration_t;
    struct actor_dispatch_plan_t
    {
        spot_id_t current_spot_id;
        std::uint64_t current_generation = 0;
        std::optional<runtime::protocol::actor_route_fence_t> authority_fence;
        std::optional<actor_ref_t> current_actor_ref;
        std::shared_ptr<detail::spot_context_state_t> context_state;
        std::shared_ptr<void> spot_instance;
        std::string mesh_name;
        bool dispatch_on_spot_serial = true;
    };
    auto project_actor_dispatch_state =
      [&] (const std::optional<spot_id_t> &found_location) -> result_t<actor_dispatch_plan_t> {
        if (!found_location) {
            if (message_kind == stream_message_kind_t::send)
                report_rejection ();
            return result_t<actor_dispatch_plan_t>::failure (
              framework_error_kind_t::not_found, "actor spot route disappeared before dispatch");
        }

        actor_dispatch_plan_t plan;
        if (const auto authority = _state->actor_authority_fences.find (key);
            authority != _state->actor_authority_fences.end ())
            plan.authority_fence = authority->second;
        // Actor movement can replace or erase the route while a user callback
        // is suspended. Keep the complete derived dispatch projection in this turn.
        plan.current_spot_id = *found_location;
        const auto found_generation = _state->actor_generations.find (key);
        plan.current_generation = found_generation != _state->actor_generations.end ()
                                    ? found_generation->second
                                    : actor_ref.object_generation ();
        const auto current_actor_node_rid = actor_ref.node_rid ().empty ()
                                              ? detail::effective_spot_node_rid (_state->snapshot)
                                              : std::string (actor_ref.node_rid ().value ());
        plan.current_actor_ref = ::zlink::framework::detail::actor_ref_access_t::make (
          node_rid_t::from_string (current_actor_node_rid),
          std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)),
          std::string (actor_ref.actor_id ().value ()), plan.current_generation,
          _state->snapshot.name);
        const auto context = _state->spot_contexts_by_id.find (std::string (plan.current_spot_id));
        if (context == _state->spot_contexts_by_id.end () || !context->second._state
            || !context->second._state->spot_instance) {
            if (message_kind == stream_message_kind_t::send)
                report_rejection ();
            return result_t<actor_dispatch_plan_t>::failure (
              framework_error_kind_t::not_found,
              "actor spot context is not registered. node="
                + detail::effective_spot_node_rid (_state->snapshot) + ", actor="
                + std::string (actor_ref.actor_id ().value ()) + ", spot=" + plan.current_spot_id);
        }
        plan.context_state = context->second._state;
        plan.spot_instance = plan.context_state->spot_instance;
        plan.mesh_name = plan.context_state->mesh_name;
        if (admission_token) {
            const auto inherited = admission_token->inherit_materialized_context (
              plan.context_state, actor_request_packet_name);
            if (!inherited) {
                return detail::propagate_failure<actor_dispatch_plan_t> (
                  inherited, "actor dispatch lifecycle admission failed");
            }
        }
        if (_state->snapshot.entry_spot_name) {
            const auto entry_id = _state->spot_ids_by_name.find (*_state->snapshot.entry_spot_name);
            plan.dispatch_on_spot_serial = entry_id == _state->spot_ids_by_name.end ()
                                           || entry_id->second != plan.current_spot_id;
        }
        if (const auto coordinator = plan.context_state->ensure_spot_serial_executor ())
            (void) coordinator->ensure_actor_queue (key);
        if (plan.context_state->execution_mode == user_spot_execution_mode_t::per_actor) {
            plan.dispatch_on_spot_serial = false;
        }
        return result_t<actor_dispatch_plan_t>::success (std::move (plan));
    };
    struct actor_state_snapshot_t
    {
        actor_factory_registration_t factory;
        std::optional<spot_id_t> found_location;
        std::shared_ptr<void> actor_instance;
        std::string actor_mesh_name;
        std::optional<result_t<actor_dispatch_plan_t>> dispatch;
    };
    auto materialized = [&] () -> result_t<actor_state_snapshot_t> {
        if (warm_materialization) {
            auto warm = std::move (*warm_materialization);
            actor_dispatch_plan_t dispatch;
            dispatch.current_spot_id = warm.found_location;
            dispatch.current_generation = warm.current_generation;
            dispatch.authority_fence = std::move (phase_authority_fence);
            const auto current_actor_node_rid =
              actor_ref.node_rid ().empty () ? detail::effective_spot_node_rid (_state->snapshot)
                                             : std::string (actor_ref.node_rid ().value ());
            dispatch.current_actor_ref = ::zlink::framework::detail::actor_ref_access_t::make (
              node_rid_t::from_string (current_actor_node_rid),
              std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref)),
              std::string (actor_ref.actor_id ().value ()), dispatch.current_generation,
              warm.mesh_name);
            dispatch.context_state = std::move (warm.context_state);
            dispatch.spot_instance = std::move (warm.spot_instance);
            dispatch.mesh_name = std::move (warm.mesh_name);
            dispatch.dispatch_on_spot_serial = warm.dispatch_on_spot_serial;

            actor_state_snapshot_t plan;
            plan.factory = std::move (warm.factory);
            plan.found_location = std::move (warm.found_location);
            plan.actor_instance = std::move (warm.actor_instance);
            plan.dispatch.emplace (result_t<actor_dispatch_plan_t>::success (std::move (dispatch)));
            return result_t<actor_state_snapshot_t>::success (std::move (plan));
        }

        return _state->lane
          .run ([&] () -> result_t<actor_state_snapshot_t> {
              const auto actor_type_key = std::string (
                ::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref));
              const auto found_factory = _state->actor_factories.find (actor_type_key);
              if (found_factory == _state->actor_factories.end ()) {
                  return result_t<actor_state_snapshot_t>::failure (
                    framework_error_kind_t::not_found, "actor factory is not registered");
              }

              actor_state_snapshot_t plan;
              plan.factory = found_factory->second;
              const auto found_location = _state->actor_spot_ids.find (key);
              if (found_location != _state->actor_spot_ids.end ()) {
                  plan.found_location = found_location->second;
              } else if (_state->actor_disposed (key)) {
                  return result_t<actor_state_snapshot_t>::failure (
                    framework_error_kind_t::not_found, "actor has been destroyed");
              }

              const auto found_instance = _state->actor_instances.find (key);
              if (found_instance != _state->actor_instances.end () && found_instance->second) {
                  plan.actor_instance = found_instance->second;
                  if (plan.found_location) {
                      plan.dispatch = project_actor_dispatch_state (plan.found_location);
                  }
              } else if (plan.factory.create_context_instance) {
                  plan.actor_mesh_name = _state->snapshot.name;
                  if (plan.found_location) {
                      const auto actor_spot_context =
                        _state->spot_contexts_by_id.find (std::string (*plan.found_location));
                      if (actor_spot_context != _state->spot_contexts_by_id.end ()
                          && actor_spot_context->second._state) {
                          plan.actor_mesh_name = actor_spot_context->second._state->mesh_name;
                      }
                  }
              }
              return result_t<actor_state_snapshot_t>::success (std::move (plan));
          })
          .get ();
    }();
    if (!materialized) {
        co_return detail::propagate_failure<std::optional<zlink::message_t>> (
          materialized, "actor materialization failed");
    }
    auto materialization = std::move (materialized.value ());
    auto factory = std::move (materialization.factory);
    const auto initial_location = materialization.found_location;
    if (!initial_location) {
        if (const auto rejection = unhosted_actor_rejection_kind (admitted_message_follow_target,
                                                                  inbound_source_node_rid,
                                                                  allow_implicit_entry_creation)) {
            if (message_kind == stream_message_kind_t::send)
                report_rejection ();
            co_return result_t<std::optional<zlink::message_t>>::failure (
              *rejection, "actor is not hosted on this node");
        }
    }

    /* Same double-checked registration as the join paths. */
    std::shared_ptr<void> actor_instance = std::move (materialization.actor_instance);
    if (!actor_instance) {
        std::shared_ptr<void> created_instance;
        if (factory.create_context_instance) {
            auto materialization_context = actor_context_t (
              actor_context._state, actor_ref, actor_context._source_binding_generation,
              std::move (materialization.actor_mesh_name));
            created_instance =
              factory.create_context_instance (std::move (materialization_context));
        } else {
            created_instance =
              factory.create_instance (std::string (actor_ref.actor_id ().value ()));
        }
        if (!created_instance) {
            co_return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::not_found, "actor factory returned null");
        }
        actor_instance = _state->lane
                           .run ([&] {
                               const auto slot = _state->actor_instances.find (key);
                               if (slot != _state->actor_instances.end () && slot->second)
                                   return slot->second;
                               if (_state->actor_disposed (key))
                                   return std::shared_ptr<void>{};
                               _state->set_actor_instance (key, actor_ref, created_instance);
                               return created_instance;
                           })
                           .get ();
        if (!actor_instance) {
            co_return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::not_found, "actor has been destroyed");
        }
    }

    if (!initial_location) {
        struct entry_admission_plan_t
        {
            std::shared_ptr<detail::spot_context_state_t> context_state;
            std::shared_ptr<void> spot_instance;
            std::optional<spot_actor_admission_callbacks_t> admission;
            bool creation_reserved = false;
        };
        auto entry_planned =
          _state->lane
            .run ([&] () -> result_t<entry_admission_plan_t> {
                if (const auto rejected = _state->host_relocation_admission_rejection ()) {
                    return result_t<entry_admission_plan_t>::failure (
                      *rejected, *rejected == framework_error_kind_t::shutting_down
                                   ? "spot node is draining and rejects new actor creation"
                                   : "spot node is relocating and rejects new actor creation");
                }
                if (!_state->snapshot.entry_spot_name) {
                    return result_t<entry_admission_plan_t>::failure (
                      framework_error_kind_t::not_found, "entry spot is not registered");
                }
                const auto entry_id =
                  _state->spot_ids_by_name.find (*_state->snapshot.entry_spot_name);
                if (entry_id == _state->spot_ids_by_name.end ()) {
                    return result_t<entry_admission_plan_t>::failure (
                      framework_error_kind_t::not_found, "entry spot is not created");
                }
                const auto entry_context =
                  _state->spot_contexts_by_id.find (std::string (entry_id->second));
                if (entry_context == _state->spot_contexts_by_id.end ()
                    || !entry_context->second._state
                    || !entry_context->second._state->spot_instance) {
                    return result_t<entry_admission_plan_t>::failure (
                      framework_error_kind_t::not_found, "entry spot context is not registered");
                }

                entry_admission_plan_t plan;
                plan.context_state = entry_context->second._state;
                plan.spot_instance = plan.context_state->spot_instance;
                detail::record_actor_context_route_unlocked (
                  *_state, key, detail::effective_spot_node_rid (_state->snapshot),
                  *plan.context_state, actor_ref.object_generation ());
                const auto admission =
                  plan.context_state->actor_admissions.find (factory.actor_type);
                if (admission != plan.context_state->actor_admissions.end ()) {
                    plan.admission = admission->second;
                    plan.creation_reserved = plan.admission->on_create_actor
                                             && _state->actor_created_keys.insert (key).second;
                }
                return result_t<entry_admission_plan_t>::success (std::move (plan));
            })
            .get ();
        if (!entry_planned) {
            co_return detail::propagate_failure<std::optional<zlink::message_t>> (
              entry_planned, "entry spot admission failed");
        }
        auto entry_plan = std::move (entry_planned.value ());
        bool created_entry_actor = false;
        if (entry_plan.admission) {
            if (entry_plan.creation_reserved) {
                const auto create_request =
                  actor_context.create_payload ().value_or (zlink::message_t{});
                const auto created =
                  entry_plan.admission
                    ->on_create_actor (entry_plan.spot_instance.get (), actor_instance.get (),
                                       create_request, serializers, {})
                    .result ();
                if (!created || !created.value ().accepted) {
                    _state->lane
                      .run ([&] {
                          _state->actor_created_keys.erase (key);
                          erase_actor_route_unlocked (*_state, key);
                      })
                      .get ();
                    if (!created)
                        co_return detail::propagate_failure<std::optional<zlink::message_t>> (
                          created, "Entry Spot Actor creation failed");
                    co_return result_t<std::optional<zlink::message_t>>::failure (
                      framework_error_kind_t::rejected, "Entry Spot rejected Actor creation");
                }
                created_entry_actor = true;
            }
            if (!created_entry_actor && entry_plan.admission->on_actor_joined) {
                // The relay continues when the lifecycle item completes.
                std::optional<framework_exception_t> join_failure;
                try {
                    co_await entry_plan.context_state->run_serial_task ("spot-lifecycle-join", [&] {
                        return entry_plan.admission->on_actor_joined (
                          entry_plan.spot_instance.get (), actor_instance.get ());
                    });
                }
                catch (const framework_exception_t &error) {
                    join_failure = error;
                }
                if (join_failure)
                    co_return detail::result_access_t::failure<std::optional<zlink::message_t>> (
                      *join_failure);
            }
        }
    }

    auto dispatch_planned = std::move (materialization.dispatch);
    if (!dispatch_planned) {
        dispatch_planned = _state->lane
                             .run ([&] {
                                 const auto found_location = _state->actor_spot_ids.find (key);
                                 return project_actor_dispatch_state (
                                   found_location == _state->actor_spot_ids.end ()
                                     ? std::optional<spot_id_t>{}
                                     : std::make_optional (found_location->second));
                             })
                             .get ();
    }
    if (!*dispatch_planned) {
        co_return detail::propagate_failure<std::optional<zlink::message_t>> (
          *dispatch_planned, "actor dispatch state projection failed");
    }
    auto dispatch_plan = std::move (dispatch_planned->value ());
    // The session was bound to an earlier incarnation of this key.
    if (session_disconnected && dispatch_plan.current_generation != actor_ref.object_generation ())
        co_return result_t<std::optional<zlink::message_t>>::success (zlink::message_t{});
    if (admission_token && admission_token->lifecycle_claimed ()
        && !admission_token->protects_context (dispatch_plan.context_state)) {
        co_return result_t<std::optional<zlink::message_t>>::failure (
          framework_error_kind_t::unavailable, "actor spot changed after lifecycle admission");
    }
    const auto current_spot_id = dispatch_plan.current_spot_id;
    const auto &current_actor_ref = *dispatch_plan.current_actor_ref;
    if (!factory.create_context_instance) {
        auto current_actor_context =
          actor_context_t (actor_context._state, current_actor_ref,
                           actor_context._source_binding_generation, dispatch_plan.mesh_name);
        factory.configure_instance (actor_instance.get (), current_actor_ref,
                                    &current_actor_context);
    }
    const bool dispatch_on_spot_serial = dispatch_plan.dispatch_on_spot_serial;

    const auto handler_kind = message_kind == stream_message_kind_t::send
                                ? spot_handler_kind_t::actor_send
                                : spot_handler_kind_t::actor_request;
    // Submit §6: terminal identity is the complete original OperationId.
    const auto dedup_operation =
      message_kind == stream_message_kind_t::request && accepted_handoff->can_settle ()
        ? std::make_optional (accepted_handoff->request->operation)
        : std::nullopt;
    auto request_claim = runtime::exactly_once_claim_state::pending;
    auto claim_request =
      [&] (const zlink::message_t &,
           const spot_inbound_message_t &) -> std::optional<result_t<zlink::message_t>> {
        if (!dedup_operation)
            return std::nullopt;
        auto claim = state_owner->dispatched_request_replies.claim (
          actor_request_dedup_key (key, *dedup_operation));
        request_claim = claim.state;
        if (claim.state == runtime::exactly_once_claim_state::completed && claim.value)
            return result_t<zlink::message_t>::success (*claim.value);
        if (claim.state == runtime::exactly_once_claim_state::pending)
            return result_t<zlink::message_t>::failure (framework_error_kind_t::unavailable,
                                                        "actor request dispatch is in flight");
        return std::nullopt;
    };
    report_spot_dispatch_trace (_state, message_flow_outcome_t::received,
                                dispatch_error_surface_t::spot_actor, dispatch_kind, packet_name,
                                {}, current_spot_id, actor_ref.actor_id ().value ());
    const bool request_delivery = message_kind == stream_message_kind_t::request;
    std::optional<detail::actor_transfer_packet_admission_t> final_admission;
    std::function<std::optional<bool> (std::function<bool ()>)> admit_queue;
    if (actor_queue_dispatch == spot_handler_registry_t::actor_queue_dispatch_t::acquire)
        admit_queue = [&] (std::function<bool ()> submit) {
            final_admission = state_owner->actor_transfer_coordinator->admit_dispatch_packet (
              key, admitted_message_follow_target, targets_current_authority,
              std::move (*dispatch_packet), std::move (submit),
              dispatch_plan.authority_fence ? &*dispatch_plan.authority_fence : nullptr,
              current_actor_ref.object_generation ());
            if (final_admission->append_result == detail::handoff_append_result_t::appended)
                report_actor_dispatch_stage_trace (
                  state_owner,
                  application_record ? message_flow_outcome_t::received
                                     : message_flow_outcome_t::admitted,
                  dispatch_kind, packet_name, {}, actor_ref.actor_id ().value (),
                  "relay_actor_packet.try_append_backlog", "result=appended");
            return final_admission->queue_submission;
        };
    auto invoked = result_t<zlink::message_t>::success ({});
    try {
        invoked = result_t<zlink::message_t>::success (
          co_await spot_handler_registry_t (dispatch_plan.context_state)
            .invoke_erased (
              std::move (before_application_handler), handler_kind, packet_name, {},
              factory.actor_type, dispatch_plan.spot_instance.get (), actor_instance.get (),
              services, serializers, message, std::move (metadata), dispatch_on_spot_serial, key,
              current_spot_id, claim_request, actor_queue_dispatch, after_application_admission,
              std::move (transfer_owner_reservation), transferred_owner_byte_cost,
              admission_token ? admission_token->handler_terminal () : std::function<void ()>{},
              admit_queue, {}, application_record,
              [&final_admission] {
                  final_admission.emplace ();
                  final_admission->append_result = detail::handoff_append_result_t::appended;
              },
              actor_ref.actor_id ().value (), std::move (reply_submission),
              std::move (settle_before_turn_end)));
    }
    catch (const framework_exception_t &) {
        invoked = detail::result_access_t::failure<zlink::message_t> (
          runtime::messaging::handler_failure (std::current_exception ()));
    }
    catch (...) {
        invoked = detail::result_access_t::failure<zlink::message_t> (
          runtime::messaging::application_failure_from_current_exception ());
    }
    if (invoked && final_admission && !final_admission->queue_submission) {
        if (final_admission->message_follow_source)
            co_return co_await relay_message_follow (*final_admission->message_follow_source,
                                                     *final_admission->released_packet);
        if (final_admission->append_result == detail::handoff_append_result_t::appended) {
            if (actor_transfer_marker_enabled ()) {
                emit_actor_transfer_marker (
                  "handoff_backlog", actor_ref,
                  state_owner->actor_transfer_coordinator->transfer_id (key).value_or (key));
            }
            co_return result_t<std::optional<zlink::message_t>>::success (
              request_delivery ? std::optional<zlink::message_t>{}
                               : std::make_optional (zlink::message_t{}));
        }
        co_return reject_handoff_packet (final_admission->append_result);
    }
    if (message_kind == stream_message_kind_t::send && application_record
        && application_record->admission.durable () && application_record->native_reply) {
        // Ordinary delivery and replay use the same native terminal owner.
        (void) co_await settle_handoff_packet (state_owner, application_record, false, std::nullopt,
                                               invoked);
    }
    if (!invoked) {
        if (const auto *failure = invoked.error ();
            failure && detail::error_origin (*failure) == detail::error_origin_t::application) {
            detail::dispatch_error_reporter_t (state_owner->dispatch).report_lazy ([&] {
                return message_dispatch_error_event_t{
                  .surface = dispatch_error_surface_t::spot_actor,
                  .message_kind = dispatch_kind,
                  .reason = detail::spot_handler_failure_reason (failure),
                  .action = request_delivery ? dispatch_error_action_t::reply_error
                                             : dispatch_error_action_t::drop,
                  .packet_name = std::string (packet_name),
                  .spot_id = current_spot_id,
                  .actor_id = std::string (actor_ref.actor_id ().value ()),
                  .exception = invoked.exception (),
                  .mesh_name = state_owner->snapshot.name};
            });
        }
        if (dedup_operation && request_claim == runtime::exactly_once_claim_state::claimed)
            (void) state_owner->dispatched_request_replies.erase (
              actor_request_dedup_key (key, *dedup_operation));
        co_return detail::propagate_failure<std::optional<zlink::message_t>> (
          invoked, "Actor handler failed");
    }
    if (dedup_operation && request_claim == runtime::exactly_once_claim_state::claimed) {
        (void) state_owner->dispatched_request_replies.complete (
          actor_request_dedup_key (key, *dedup_operation), invoked.value ());
    }
    co_return result_t<std::optional<zlink::message_t>>::success (invoked.value ());
}

} // namespace detail

std::optional<actor_ref_t> spot_manager_t::current_actor_ref (const actor_ref_t &actor_ref) const
{
    return detail::spot_node_runtime_t (_state).current_actor_ref (actor_ref);
}

task_t<std::optional<zlink::message_t>>
spot_manager_t::relay_actor_packet (const actor_ref_t &actor_ref,
                                    actor_context_t actor_context,
                                    std::string_view packet_name,
                                    const zlink::message_t &message,
                                    service_provider_t &services,
                                    serializer_registry_t &serializers,
                                    spot_inbound_message_t metadata)
{
    co_return co_await relay_actor_packet (actor_ref, std::move (actor_context),
                                           detail::stream_message_kind_t::request, packet_name,
                                           message, services, serializers, std::move (metadata));
}

task_t<std::optional<zlink::message_t>> spot_manager_t::relay_actor_packet (
  const actor_ref_t &actor_ref,
  actor_context_t actor_context,
  detail::stream_message_kind_t message_kind,
  std::string_view packet_name,
  const zlink::message_t &message,
  service_provider_t &services,
  serializer_registry_t &serializers,
  spot_inbound_message_t metadata,
  const runtime::protocol::actor_route_fence_t *admitted_message_follow_target)
{
    const auto actor_packet_relay =
      _state->lane.run_sync ([&] { return _state->actor_packet_relay; });
    if (actor_packet_relay) {
        co_return co_await actor_packet_relay (
          actor_ref, std::move (actor_context), message_kind, packet_name, message, services,
          serializers, std::move (metadata), admitted_message_follow_target);
    }
    // `relay_actor_packet` is a coroutine.  Do not invoke that member on a
    // temporary: after its first suspension the coroutine frame retains the
    // receiver (`this`), not the temporary object.  In particular, a Join can
    // relocate the Actor before the handler task completes, so its completion
    // resumes this call after the full handler turn has unwound.  Keep the
    // runtime wrapper in this coroutine frame until that resume is finished.
    auto runtime = detail::spot_node_runtime_t (_state);
    co_return co_await runtime.relay_actor_packet (
      actor_ref, std::move (actor_context), message_kind, packet_name, message, services,
      serializers, std::move (metadata), admitted_message_follow_target);
}

} // namespace zlink::framework
