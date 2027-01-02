/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/stateful/public_host_runtime_internal.hpp"
#include "runtime/stateful/public_host_runtime_authority_shared.hpp"

#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/session_binding_diagnostics.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/dispatch/receive_batch_budget.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/stateful/relocation_transfer.hpp"

#include <algorithm>
#include <exception>
#include <functional>
#include <iomanip>
#include <limits>
#include <ranges>
#include <runtime/locations/location_repository.hpp>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <zlink/framework/contracts/detail/handler_invocation.hpp>

namespace zlink::framework::runtime::host
{

using public_host_runtime_detail::session_relocation_key;
using public_host_runtime_detail::stateful_failure_pair;
using public_host_runtime_detail::trace_mesh_host_enabled;
using ::zlink::framework::detail::mesh_trace_enabled;

namespace
{

messaging::request_wire_failure_t dispatch_failure_reply (const result_t<void> &failure)
{
    if (const auto *error = failure.error ();
        error && error->kind () == framework_error_kind_t::deadline_exceeded)
        return {protocol::pb::REQUEST_TERMINAL_RESULT_TIMED_OUT,
                protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
    const messaging::request_failure_mapper_t mapper;
    const auto reply = mapper.target_failure_reply (failure.exception ()).value ();
    if (reply.failure_code != protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED)
        return reply;
    // A failed Store read cannot prove that the operation has no reservation (§7).
    return mapper.target_failure_reply (framework_error_kind_t::internal_failure).value ();
}

task_t<user_spot_materialize_result_t> materialize_user_spot (user_spot_target_t target,
                                                              user_spot_materializer_t materializer,
                                                              stateful::object_ref_t object,
                                                              std::string stable_type,
                                                              std::vector<std::byte> payload,
                                                              std::string content_type)
{
    // The callback can settle after its caller has timed out. Keep its inputs alive.
    co_return co_await materializer (target, object, stable_type, payload, content_type);
}

bool user_spot_operation_replay_expired (std::uint64_t deadline_unix_ms,
                                         std::int64_t now_unix_ms,
                                         std::chrono::milliseconds replay_retention)
{
    return now_unix_ms >= 0 && static_cast<std::uint64_t> (now_unix_ms) > deadline_unix_ms
           && static_cast<std::uint64_t> (now_unix_ms) - deadline_unix_ms
                > static_cast<std::uint64_t> (
                  std::max<std::int64_t> (0, replay_retention.count ()));
}

std::uint64_t unix_milliseconds_now ()
{
    return static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                         std::chrono::system_clock::now ().time_since_epoch ())
                                         .count ());
}
} // namespace

bool public_host_runtime_t::register_or_join_user_spot_create_attempt_on_lane (
  const std::string &operation_key,
  std::uint64_t deadline_unix_ms,
  std::shared_ptr<const mesh::service_mailbox_reply_target_t> reply_source,
  std::uint64_t correlation,
  std::uint64_t &attempt_id)
{
    const auto found = _user_spot_terminals.find (operation_key);
    if (found != _user_spot_terminals.end ()
        && found->second.kind == protocol::service_command_t::kUserSpotCreate && found->second.reply
        && std::holds_alternative<std::monostate> (found->second.reply.value ())) {
        found->second.waiting.emplace_back (std::move (reply_source), correlation);
        return true;
    }
    attempt_id = _next_user_spot_create_attempt_id++;
    _user_spot_terminals.insert_or_assign (
      operation_key,
      user_spot_terminal_record_t{.kind = protocol::service_command_t::kUserSpotCreate,
                                  .attempt_id = attempt_id,
                                  .deadline_unix_ms = deadline_unix_ms,
                                  .request_fingerprint = {},
                                  .application_reply = std::nullopt,
                                  .waiting = {}});
    return false;
}

void public_host_runtime_t::erase_user_spot_create_attempt (const std::string &operation_key,
                                                            std::uint64_t attempt_id,
                                                            user_spot_create_waiters_t *waiting)
{
    _user_spot_terminal_lane.run_sync ([&] {
        const auto found = _user_spot_terminals.find (operation_key);
        if (found != _user_spot_terminals.end ()
            && found->second.kind == protocol::service_command_t::kUserSpotCreate
            && found->second.attempt_id == attempt_id) {
            if (waiting)
                *waiting = std::move (found->second.waiting);
            _user_spot_terminals.erase (found);
        }
    });
}

std::string wire_operation_key (const std::vector<std::uint8_t> &source,
                                std::uint64_t source_generation,
                                const protocol::wire_operation_id_t &operation)
{
    std::ostringstream stream;
    stream << std::hex << std::setfill ('0');
    for (const auto value : source)
        stream << std::setw (2) << static_cast<unsigned> (value);
    stream << ':' << source_generation << ':' << operation.high << ':' << operation.low;
    return stream.str ();
}

std::shared_ptr<void> public_host_runtime_t::reserve_owned_infrastructure_task ()
{
    auto host = shared_from_this ();
    {
        const std::lock_guard lock (_owned_infrastructure_mutex);
        if (_owned_infrastructure_closing)
            return {};
        ++_owned_infrastructure_task_count;
    }
    auto *const host_pointer = host.get ();
    return std::shared_ptr<void> (host_pointer, [host = std::move (host)] (void *) {
        host->release_owned_infrastructure_task ();
    });
}

void public_host_runtime_t::observe_owned_infrastructure_task (task_t<void> task)
{
    auto running = std::make_shared<task_t<void>> (std::move (task));
    detail::observe_task_terminal (
      *running, [host = shared_from_this (), running] (const result_t<void> &result) {
          if (!result)
              host->_options.mesh.runtime_failures->report (result.exception ());
      });
}

void public_host_runtime_t::release_owned_infrastructure_task () noexcept
{
    {
        const std::lock_guard lock (_owned_infrastructure_mutex);
        if (_owned_infrastructure_task_count > 0)
            --_owned_infrastructure_task_count;
    }
    _owned_infrastructure_changed.notify_all ();
}

void public_host_runtime_t::drain_owned_infrastructure_tasks (
  std::optional<std::chrono::steady_clock::time_point> deadline) noexcept
{
    {
        const std::lock_guard lock (_owned_infrastructure_mutex);
        _owned_infrastructure_closing = true;
    }
    _owned_infrastructure_changed.notify_all ();
    _sessions.force_close_all ();
    std::unique_lock lock (_owned_infrastructure_mutex);
    const auto drained = [this] { return _owned_infrastructure_task_count == 0; };
    if (deadline)
        (void) _owned_infrastructure_changed.wait_until (lock, *deadline, drained);
    else
        _owned_infrastructure_changed.wait (lock, drained);
}

task_t<void> public_host_runtime_t::complete_session_relocation_seal (
  protocol::session_relocation_seal_t seal,
  location_owner_token_t owner,
  std::vector<std::uint8_t> response_routing_id,
  std::function<void (const std::vector<std::uint8_t> &)> reconcile,
  std::shared_ptr<void> reservation)
{
    const auto [accepted, immediate] =
      co_await admit_session_relocation_seal (seal, owner, response_routing_id, {}, reconcile);
    if (!accepted)
        detail::trace_session_binding_control_drop (_options.mesh.dispatch, response_routing_id,
                                                    seal.actor.actor_id, "sessionRelocationSeal",
                                                    message_flow_reason_t::stale_target);
    else if (immediate)
        (void) co_await _transport->send_session_relocation_sealed (response_routing_id,
                                                                    *immediate);
    reservation.reset ();
}

task_t<void> public_host_runtime_t::complete_bound_session_close (
  mesh::service_mailbox_record_t record, task_t<void> close, std::shared_ptr<void> reservation)
{
    const auto result = co_await runtime::await_result (std::move (close));
    const auto failure =
      result ? std::optional<messaging::request_wire_failure_t>{}
             : messaging::request_failure_mapper_t{}.target_failure_reply (*result.error ());
    _transport->reply_bound_session_bind (
      record,
      failure ? failure->terminal_result
              : static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_OK),
      failure ? failure->failure_code
              : static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED));
    reservation.reset ();
}

task_t<std::pair<std::size_t, receive_batch_budget_t>>
public_host_runtime_t::dispatch_user_spot_batch (
  std::shared_ptr<location_repository_t> store,
  user_spot_materializer_t materializer,
  user_spot_closer_t user_spot_closer,
  actor_destroy_target_t actor_destroy_target,
  actor_create_operation_target_t actor_create_target,
  actor_join_operation_target_t actor_join_target,
  std::function<std::optional<location_owner_token_t> ()> session_route_owner_resolver,
  std::function<void (const protocol::message_follow_notice_t &)> message_follow_handler,
  bound_session_operations_t bound_session_operations,
  std::function<void (const protocol::session_relocation_route_t &)>
    late_session_route_update_reporter,
  receive_batch_budget_t infrastructure_budget,
  std::size_t count,
  std::shared_ptr<mesh::service_mailbox_claim_t> claim)
{
    for (std::size_t index = 0; index < claim->claimed_messages; ++index) {
        const mesh::service_mailbox_t::claim_handle_t slot{claim, index};
        auto ingress = _transport->mailbox ().take_unless (
          slot, [] (auto &original) -> std::optional<mesh::service_mailbox_record_t *> {
              try {
                  if (original.service_header ().kind
                      == protocol::service_command_t::kRelocationPrepare)
                      return &original;
              }
              catch (const protocol::service_wire_error_t &) {
                  // The ordinary infrastructure path owns rejection.
              }
              return std::nullopt;
          });
        auto *original = std::get_if<mesh::service_mailbox_record_t> (&ingress);
        const auto retained_prepare = std::get_if<mesh::service_mailbox_record_t *> (&ingress);
        if (retained_prepare)
            original = *retained_prepare;
        if (!original)
            continue;
        const auto &parts = original->parts ();
        std::shared_ptr<const mesh::service_mailbox_reply_target_t> ready_reply;
        std::size_t record_bytes = 0;
        for (const auto &part : parts)
            record_bytes = part.size () > std::numeric_limits<std::size_t>::max () - record_bytes
                             ? std::numeric_limits<std::size_t>::max ()
                             : record_bytes + part.size ();
        infrastructure_budget.account (record_bytes);
        ++count;
        activation_terminal_t preparation_terminal;
        std::optional<messaging::request_wire_failure_t> dispatch_failure;
        const messaging::request_failure_mapper_t failure_mapper;
        std::optional<protocol::command> kind;
        try {
            const auto kind = original->service_header ().kind;
            if (kind == protocol::service_command_t::kInstanceSpot
                || kind == protocol::service_command_t::kInstanceSpotFollow) {
                const bool followed = kind == protocol::service_command_t::kInstanceSpotFollow;
                const auto *instance = original->instance_spot.get ();
                if (!instance)
                    throw protocol::service_wire_error_t (
                      "Instance Spot ingress projection is missing");
                auto request = instance->activation;
                auto metadata = instance->metadata;
                auto application = protocol::application_payload_t::from_service_frame (
                  instance->packet_name, instance->content_type, parts.back ().copy ());
                if (!followed && request.target.authority_owner_generation != 0)
                    ready_reply = original->reply_source ();
                if (ready_reply && !request.request) {
                    const auto &peer = ready_reply->source_routing_id;
                    const auto peer_generation = original->source_node_generation;
                    if (co_await accept_relocated_instance_spot_send (
                          request, metadata, application, peer, peer_generation))
                        continue;
                    if (request.source_node_routing_id != peer
                        || (peer_generation != 0
                            && request.source_node_generation != peer_generation))
                        throw protocol::service_wire_error_t (
                          "Instance Spot relay has no matching target attempt");
                }
                if (!request.request && request.target.authority_owner_generation != 0) {
                    const bool invalid_follow =
                      followed
                      && (request.target.target_node_routing_id
                            != _options.mesh.descriptor.node_routing_id
                          || request.target.target_node_generation
                               != _options.mesh.descriptor.lifecycle_generation);
                    auto route = stateful::stateful_error_t::conflict;
                    if (!invalid_follow)
                        route = co_await _objects.forward_committed_instance_spot (
                          request, metadata, application);
                    if (route != stateful::stateful_error_t::not_found) {
                        if (route != stateful::stateful_error_t::none)
                            stateful::report_instance_spot_follow_drop (*_transport, request,
                                                                        application);
                        continue;
                    }
                }
                auto running = dispatch_instance_spot_activation (
                  {std::move (request), std::move (metadata), std::move (application)},
                  ready_reply ? ready_reply : original->reply_source (), {},
                  ready_reply ? std::make_optional (std::move (*original)) : std::nullopt);
                if (ready_reply || followed) {
                    co_await std::move (running);
                } else {
                    detail::observe_task_terminal (
                      running, [self = shared_from_this ()] (const result_t<void> &result) {
                          if (!result)
                              self->_options.mesh.runtime_failures->report (result.exception ());
                      });
                }
                continue;
            }
            auto &mailbox_record = *original;
            const auto wire = mailbox_record.service_header ();
            if (wire.kind == protocol::service_command_t::kActorLeft) {
                if (_actor_left_target) {
                    auto command = protocol::read_actor_left (
                      mailbox_record.service_control->record.actor_left ());
                    auto pending =
                      _actor_left_target (std::move (command), mailbox_record.source_routing_id,
                                          mailbox_record.source_node_generation);
                    detail::observe_task_completion (pending, [] (const result_t<void> &result) {
                        if (!result && result.error ())
                            trace_mesh_host ("actor-left-failed", result.error ()->what ());
                    });
                }
                continue;
            }
            if (wire.kind == protocol::service_command_t::kActorDestroy) {
                if (actor_destroy_target) {
                    auto command = protocol::read_actor_destroy (
                      mailbox_record.service_control->record.actor_destroy ());
                    auto pending = actor_destroy_target (std::move (command.actor));
                    detail::observe_task_completion (pending, [] (const result_t<bool> &result) {
                        if (!result && result.error ())
                            trace_mesh_host ("actor-destroy-failed", result.error ()->what ());
                    });
                }
                continue;
            }
            if (wire.kind == protocol::service_command_t::kMessageFollow) {
                if (mailbox_record.source_node_generation == 0)
                    continue;
                const auto notice = protocol::read_message_follow (
                  mailbox_record.service_control->record.message_follow ());
                if (message_follow_handler) {
                    try {
                        message_follow_handler (notice);
                    }
                    catch (...) {
                        _options.mesh.runtime_failures->report (std::current_exception ());
                    }
                }
                continue;
            }
            if (wire.kind == protocol::service_command_t::kBoundSessionBind) {
                const auto bind = protocol::read_bound_session_bind (
                  mailbox_record.service_control->record.bound_session_bind ());
                const auto local = status ();
                const auto actor = co_await _objects.find_async (stateful::object_kind_t::actor,
                                                                 bind.actor.actor_id);
                const auto authority_matches = bound_session_bind_actor_matches (
                  bind.actor, actor, local.routing_id (), local.lifecycle_generation ());
                const auto admission = classify_bound_session_bind_admission (authority_matches);
                trace_mesh_host ("bound-session-bind-admission",
                                 "actor=" + bind.actor.actor_id + " admission="
                                   + (admission == bound_session_bind_admission_t::ready ? "ready"
                                      : admission == bound_session_bind_admission_t::stale_route
                                        ? "stale_route"
                                        : "actor_not_ready")
                                   + " requested_authority="
                                   + std::to_string (bind.actor.authority_owner_generation)
                                   + " requested_lease="
                                   + std::to_string (bind.actor.owner_lease_generation)
                                   + " authority_matches=" + (authority_matches ? "true" : "false")
                                   + " local_actor=" + (actor ? "found" : "missing"));
                bound_session_bind_operation_result_t operation_result{
                  stateful::stateful_error_t::conflict, std::nullopt};
                bool terminal_replied = false;
                const auto session_owner_rid = mailbox_record.source_rid ();
                std::optional<location_owner_token_t> session_owner;
                if (admission == bound_session_bind_admission_t::ready
                    && bound_session_operations.bind && bound_session_operations.session_owner)
                    session_owner = co_await bound_session_operations.session_owner (
                      session_owner_rid, mailbox_record.source_node_generation);
                if (admission == bound_session_bind_admission_t::ready && session_owner) {
                    operation_result = co_await bound_session_operations.bind (
                      bind, session_owner_rid, mailbox_record.source_node_generation,
                      *session_owner,
                      [this, &mailbox_record,
                       &terminal_replied] (std::uint32_t terminal, std::uint32_t failure,
                                           std::optional<protocol::stream_bind_reply_tail_t> tail) {
                          terminal_replied = _transport->reply_bound_session_bind (
                            mailbox_record, terminal, failure, std::move (tail));
                          return terminal_replied;
                      });
                }
                // One terminal per bind. Session-Actor binding §4: without the Session
                // owner descriptor the bind is Unavailable.
                const auto [terminal, code] =
                  operation_result.terminal_result
                    ? std::pair{static_cast<protocol::pb::RequestTerminalResult> (
                                  *operation_result.terminal_result),
                                static_cast<protocol::pb::FrameworkErrorCode> (
                                  operation_result.failure_code)}
                  : operation_result.error == stateful::stateful_error_t::none
                    ? std::pair{protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED}
                  : admission == bound_session_bind_admission_t::stale_route
                    ? std::pair{protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT,
                                protocol::pb::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE}
                  : admission == bound_session_bind_admission_t::actor_not_ready
                    ? std::pair{protocol::pb::REQUEST_TERMINAL_RESULT_BUSY,
                                protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED}
                    : std::pair{protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED};
                const auto replied =
                  terminal_replied
                  || _transport->reply_bound_session_bind (
                    mailbox_record, static_cast<std::uint32_t> (terminal),
                    static_cast<std::uint32_t> (code), operation_result.reply_tail);
                if (replied && operation_result.replacement) {
                    (void) co_await _transport->send_bound_session_replaced (
                      operation_result.replacement->retired_session.session_owner_node_routing_id,
                      *operation_result.replacement);
                }
                continue;
            }
            if (wire.kind == protocol::service_command_t::kBoundSessionClose) {
                const auto request = protocol::read_bound_session_close (
                  mailbox_record.service_control->record.bound_session_close ());
                const auto local = status ();
                // Session-Actor binding §4: compare with this host's current
                // descriptor identity.
                const auto owner =
                  session_route_owner_resolver ? session_route_owner_resolver () : std::nullopt;
                auto closed = result_t<void>::failure (framework_error_kind_t::unavailable,
                                                       "Session owner has no live descriptor");
                if (owner && owner->lease_generation > 0) {
                    auto reservation = reserve_owned_infrastructure_task ();
                    if (!reservation) {
                        const auto failure =
                          messaging::request_failure_mapper_t{}.target_failure_reply (
                            framework_exception_t (framework_error_kind_t::unavailable,
                                                   "Session host is shutting down"));
                        _transport->reply_bound_session_bind (
                          mailbox_record,
                          failure ? failure->terminal_result
                                  : static_cast<std::uint32_t> (
                                      protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                          failure ? failure->failure_code
                                  : static_cast<std::uint32_t> (
                                      protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED));
                        continue;
                    }
                    const auto same_host_request =
                      mailbox_record.source_routing_id == local.routing_id ().to_bytes ();
                    const foundation::call_id_t operation{local.lifecycle_generation (),
                                                          request.correlation};
                    const auto operations = _transport->operation_registry ();
                    auto admitted_close =
                      co_await runtime::await_result (_sessions.admit_close_current (
                        request,
                        {local.routing_id ().to_bytes (),
                         local.lifecycle_generation (),
                         owner->owner_id,
                         static_cast<std::uint64_t> (owner->lease_generation),
                         {},
                         0},
                        [operations, operation, same_host_request] {
                            return !same_host_request || operations->contains (operation);
                        },
                        std::move (mailbox_record.outbound_ready),
                        std::move (mailbox_record.outbound_ticket), same_host_request));
                    if (!admitted_close) {
                        const auto failure =
                          messaging::request_failure_mapper_t{}.target_failure_reply (
                            admitted_close.exception ());
                        _transport->reply_bound_session_bind (
                          mailbox_record,
                          failure ? failure->terminal_result
                                  : static_cast<std::uint32_t> (
                                      protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                          failure ? failure->failure_code
                                  : static_cast<std::uint32_t> (
                                      protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED));
                        continue;
                    }
                    auto close = std::move (admitted_close.value ());
                    observe_owned_infrastructure_task (complete_bound_session_close (
                      std::move (mailbox_record), std::move (*close), std::move (reservation)));
                    continue;
                }
                const auto failure =
                  closed
                    ? std::optional<messaging::request_wire_failure_t>{}
                    : messaging::request_failure_mapper_t{}.target_failure_reply (*closed.error ());
                _transport->reply_bound_session_bind (
                  mailbox_record,
                  failure ? failure->terminal_result
                          : static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_OK),
                  failure
                    ? failure->failure_code
                    : static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED));
                continue;
            }
            if (wire.kind == protocol::service_command_t::kBoundSessionReplaced) {
                const auto replacement = protocol::read_bound_session_replaced (
                  mailbox_record.service_control->record.bound_session_replaced ());
                trace_mesh_host ("bound-session-replacement-received",
                                 "actor=" + replacement.actor_authority.actor_id);
                if (bound_session_operations.replaced)
                    bound_session_operations.replaced (replacement);
                continue;
            }
            if (wire.kind == protocol::service_command_t::kBoundSessionUnbound) {
                const auto unbound = protocol::read_bound_session_unbound (
                  mailbox_record.service_control->record.bound_session_unbound ());
                const auto local = status ();
                const auto owner =
                  session_route_owner_resolver ? session_route_owner_resolver () : std::nullopt;
                if (owner && owner->lease_generation > 0) {
                    if (auto reservation = reserve_owned_infrastructure_task ()) {
                        auto on_unbound = bound_session_operations.unbound;
                        auto owner_fence = protocol::retired_bound_session_route_fence_t{
                          local.routing_id ().to_bytes (),
                          local.lifecycle_generation (),
                          owner->owner_id,
                          static_cast<std::uint64_t> (owner->lease_generation),
                          {},
                          0};
                        auto run =
                          [] (stateful::stream_session_registry_t &sessions,
                              protocol::bound_session_unbound_t req,
                              protocol::retired_bound_session_route_fence_t fence,
                              std::function<task_t<void> (const stateful::stream_binding_t &)> cb,
                              std::optional<task_t<void>> ready, std::shared_ptr<void> ticket,
                              std::shared_ptr<void> hold) -> task_t<void> {
                            (void) hold;
                            co_await sessions.admit_unbound_current (
                              std::move (req), std::move (fence), std::move (cb), std::move (ready),
                              std::move (ticket));
                        };
                        observe_owned_infrastructure_task (run (
                          _sessions, unbound, std::move (owner_fence), std::move (on_unbound),
                          std::move (mailbox_record.outbound_ready),
                          std::move (mailbox_record.outbound_ticket), std::move (reservation)));
                    }
                }
                continue;
            }
            if (wire.kind == protocol::service_command_t::kRelocationPrepare) {
                if (!mailbox_record.reply_token () || !session_route_owner_resolver) {
                    (void) _transport->mailbox ().take (slot);
                    continue;
                }
                const auto received_at =
                  std::get<std::chrono::steady_clock::time_point> (mailbox_record.received_at);
                const auto *prepare = std::get_if<protocol::relocation_prepare_t> (
                  mailbox_record.relocation_control.get ());
                const auto local = status ();
                const auto owner = session_route_owner_resolver ();
                if (!prepare || !owner
                    || prepare->initiator_role != protocol::pb::RELOCATION_ROLE_SOURCE
                    || prepare->target.target_node_routing_id != local.routing_id ().to_bytes ()
                    || prepare->target.target_node_generation != local.lifecycle_generation ()
                    || prepare->target.target_owner_id != owner->owner_id
                    || prepare->target.target_owner_lease_generation
                         != static_cast<std::uint64_t> (owner->lease_generation)
                    || prepare->source_node_routing_id != mailbox_record.source_routing_id
                    || prepare->source_node_generation != mailbox_record.source_node_generation) {
                    (void) _transport->mailbox ().take (slot);
                    continue;
                }

                const relocation_attempt_key_t key{prepare->relocation.high,
                                                   prepare->relocation.low,
                                                   prepare->target_attempt_generation};
                enum class prepare_state_t
                {
                    fresh,
                    duplicate,
                    foreign,
                    conflict,
                    rejected
                };
                const auto deadline =
                  messaging::request_deadline_from_unix_ms (prepare->deadline_unix_ms);
                const auto [prepare_state, prior_ready, other_attempt] =
                  co_await _relocation_session_terminal_lane.run_task ([&] {
                      using state_t =
                        std::tuple<prepare_state_t, std::shared_ptr<task_completion_source_t<void>>,
                                   bool>;
                      const auto existing = [&] (const auto &prior, auto ready) -> state_t {
                          if (prior.source_node_routing_id != prepare->source_node_routing_id
                              || prior.source_node_generation != prepare->source_node_generation
                              || prior.coordinator != prepare->coordinator
                              || prior.target != prepare->target || prior.object != prepare->object)
                              return {prepare_state_t::foreign, nullptr, false};
                          if (prior != *prepare || !ready)
                              return {prepare_state_t::conflict, nullptr, false};
                          return {prepare_state_t::duplicate, ready, false};
                      };
                      const auto attempt = _relocation_target_attempts.find (key);
                      if (attempt != _relocation_target_attempts.end ())
                          return existing (attempt->second.prepare,
                                           attempt->second.pending ? attempt->second.pending->ready
                                                                   : nullptr);
                      const auto assembly = _relocation_assemblies.find (key);
                      if (assembly != _relocation_assemblies.end ())
                          return existing (assembly->second.prepare, assembly->second.ready);
                      // The generated Prepare validator owns the wire upper bounds.
                      if (prepare->payload_total_length == 0 || prepare->payload_chunk_count == 0)
                          return state_t{prepare_state_t::conflict, nullptr, false};
                      if (_options.mesh.shutdown_admission_seal->load (std::memory_order_acquire)
                          || local.state == node_status_t::state_t::draining
                          || local.state == node_status_t::state_t::stopped
                          || local.state == node_status_t::state_t::error)
                          return state_t{prepare_state_t::rejected, nullptr, false};
                      if (prepare->object.kind != protocol::relocation_object_kind_t::actor)
                          return state_t{prepare_state_t::fresh, nullptr, false};
                      const relocation_attempt_key_t first{prepare->relocation.high,
                                                           prepare->relocation.low, 0};
                      const auto same_relocation = [&] (const auto &candidate) {
                          return std::get<0> (candidate) == prepare->relocation.high
                                 && std::get<1> (candidate) == prepare->relocation.low;
                      };
                      const auto assembly_for_transfer = _relocation_assemblies.lower_bound (first);
                      const auto attempt_for_transfer =
                        _relocation_target_attempts.lower_bound (first);
                      const bool other_attempt =
                        (assembly_for_transfer != _relocation_assemblies.end ()
                         && same_relocation (assembly_for_transfer->first))
                        || (attempt_for_transfer != _relocation_target_attempts.end ()
                            && same_relocation (attempt_for_transfer->first));
                      return state_t{prepare_state_t::fresh, nullptr, other_attempt};
                  });

                const auto ready = prepare_state == prepare_state_t::fresh
                                     ? std::make_shared<task_completion_source_t<void>> ()
                                     : nullptr;
                std::optional<result_t<void>> join_prepare;
                if (prepare_state == prepare_state_t::fresh
                    && _actor_join_relocation_prepare_validator)
                    join_prepare = co_await _actor_join_relocation_prepare_validator (
                      *prepare, received_at, deadline, other_attempt ? nullptr : ready);
                // The sweep can see the original until the admission decision completes.
                auto request = _transport->mailbox ().take (slot);
                // The active batch owns this FIFO slot through validation, even during mailbox close.
                if (!request)
                    continue;
                const auto reply_failed = [&] (framework_error_kind_t failure) {
                    (void) _transport->reply_relocation_failed (
                      *request,
                      protocol::relocation_failed_t{
                        prepare->relocation, prepare->target_attempt_generation,
                        prepare->coordinator, prepare->target, prepare->object,
                        protocol::pb::RELOCATION_ROLE_TARGET,
                        messaging::request_failure_mapper_t{}.target_failure_code (failure)});
                };
                if (prepare_state == prepare_state_t::foreign)
                    continue;
                if (join_prepare && !*join_prepare) {
                    reply_failed (detail::failure_kind (*join_prepare));
                } else if (join_prepare && other_attempt) {
                    reply_failed (framework_error_kind_t::unavailable);
                } else if (prepare_state == prepare_state_t::fresh) {
                    // PREPARE and State use the same infrastructure mailbox owner.
                    // Keep its claim until the admitted assembly is visible.
                    const auto installed =
                      co_await _relocation_session_terminal_lane.run_task ([&] {
                          if (_options.mesh.shutdown_admission_seal->load (
                                std::memory_order_acquire))
                              return false;
                          const auto expires_at = join_prepare ? deadline
                                                               : std::chrono::steady_clock::now ()
                                                                   + relocation_assembly_retention;
                          _relocation_assemblies.emplace (
                            key, pending_relocation_assembly_t{
                                   *prepare, std::move (*request),
                                   stateful::relocation_state_assembly_t{
                                     prepare->relocation,
                                     prepare->target_attempt_generation,
                                     prepare->coordinator,
                                     prepare->object,
                                     {prepare->payload_total_length, prepare->payload_chunk_count,
                                      prepare->payload_checksum_crc32c}},
                                   expires_at, ready});
                          lower_relocation_next_due_on_lane (expires_at);
                          return true;
                      });
                    if (!installed) {
                        ready->complete (result_t<void>::failure (
                          framework_error_kind_t::shutting_down, "Relocation admission stopped"));
                        reply_failed (framework_error_kind_t::shutting_down);
                    }
                } else if (prepare_state == prepare_state_t::duplicate) {
                    observe_relocation_ready (prior_ready, std::move (*request), *prepare);
                } else {
                    reply_failed (prepare_state == prepare_state_t::conflict
                                    ? framework_error_kind_t::data_lost
                                    : framework_error_kind_t::shutting_down);
                }
                continue;
            }
            if (wire.kind == protocol::service_command_t::kRelocationState) {
                const auto *state = std::get_if<protocol::relocation_state_t> (
                  mailbox_record.relocation_control.get ());
                if (!state || state->sender_role != protocol::pb::RELOCATION_ROLE_SOURCE
                    || state->chunk_data.empty ())
                    continue;
                const relocation_attempt_key_t key{state->relocation.high, state->relocation.low,
                                                   state->target_attempt_generation};
                std::shared_ptr<pending_relocation_assembly_t> completed;
                std::optional<pending_relocation_assembly_t> failed;
                const auto assembly_current =
                  co_await _relocation_session_terminal_lane.run_task ([&] {
                      const auto found = _relocation_assemblies.find (key);
                      if (found == _relocation_assemblies.end ()
                          || found->second.prepare.coordinator != state->coordinator
                          || found->second.prepare.object != state->object
                          || found->second.prepare.source_node_routing_id
                               != mailbox_record.source_routing_id
                          || found->second.prepare.source_node_generation
                               != mailbox_record.source_node_generation)
                          return false;
                      const auto accepted = found->second.assembly.accept (*state);
                      if (accepted == stateful::relocation_assembly_result_t::conflict) {
                          failed.emplace (std::move (found->second));
                          _relocation_assemblies.erase (found);
                      } else if (accepted == stateful::relocation_assembly_result_t::completed) {
                          completed = std::make_shared<pending_relocation_assembly_t> (
                            std::move (found->second));
                          relocation_target_attempt_t attempt;
                          attempt.prepare = completed->prepare;
                          attempt.pending = completed;
                          attempt.terminal = std::make_shared<task_completion_source_t<void>> ();
                          lower_relocation_next_due_on_lane (relocation_due_now);
                          _relocation_target_attempts.emplace (key, std::move (attempt));
                          _relocation_assemblies.erase (found);
                      }
                      return true;
                  });
                if (!assembly_current)
                    continue;
                if (failed)
                    reply_relocation_assembly_failure (
                      *failed, protocol::pb::FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST);
                if (completed) {
                    auto assembly = complete_relocation_assembly (key, std::move (completed));
                    detail::observe_task_terminal (
                      assembly, [self = shared_from_this ()] (const auto &result) {
                          if (!result)
                              self->_options.mesh.runtime_failures->report (result.exception ());
                      });
                }
                continue;
            }
            if (wire.kind == protocol::service_command_t::kRelocationCutover) {
                const auto *cutover = std::get_if<protocol::relocation_cutover_t> (
                  mailbox_record.relocation_control.get ());
                if (!cutover || cutover->sender_role != protocol::pb::RELOCATION_ROLE_SOURCE)
                    continue;
                const relocation_attempt_key_t key{cutover->relocation.high,
                                                   cutover->relocation.low,
                                                   cutover->target_attempt_generation};
                std::shared_ptr<std::vector<store_put_t>> replies;
                location_owner_token_t writer;
                std::optional<std::vector<
                  std::tuple<stateful::object_ref_t, protocol::relocation_data_t, std::uint64_t>>>
                  verified;
                std::optional<relocation_target_attempt_t> mismatched;
                std::optional<task_t<void>> subscriptions;
                std::optional<std::uint32_t> checksum;
                co_await _relocation_session_terminal_lane.run_task ([&] {
                    const auto found = _relocation_target_attempts.find (key);
                    if (found == _relocation_target_attempts.end ()
                        || !relocation_target_wire_ready (found->second)
                        || found->second.prepare.coordinator != cutover->coordinator
                        || found->second.prepare.object != cutover->object
                        || found->second.prepare.source_node_routing_id
                             != mailbox_record.source_routing_id
                        || found->second.prepare.source_node_generation
                             != mailbox_record.source_node_generation
                        || _options.mesh.shutdown_admission_seal->load (std::memory_order_acquire)
                        || found->second.phase != relocation_target_phase_t::waiting_cutover) {
                        /* Late or duplicate cutover (28 §4.4): the
                           * boundary already resolved and is never
                           * re-verified or changed. */
                        return;
                    }
                    /* The batch the source sent right before this
                       * cutover on the ordered connection is the
                       * received suffix of the declared length; a
                       * retransmitted whole batch replaces any partial
                       * earlier copy (28 §4.4). */
                    auto &batch = found->second.boundary_batch;
                    const auto count = cutover->boundary_record_count;
                    if (count <= batch.size ()) {
                        const auto records = std::ranges::subrange (
                          batch.end () - static_cast<std::ptrdiff_t> (count), batch.end ());
                        checksum = stateful::compute_relocation_boundary_checksum (
                          records, [] (const auto &entry) {
                              return std::span<const std::uint8_t> (
                                std::get<1> (entry).frozen_wire_bytes);
                          });
                    }
                    if (checksum == cutover->boundary_checksum_crc32c) {
                        found->second.phase = relocation_target_phase_t::cutover_received;
                        set_relocation_finalize_at_on_lane (
                          found->second, std::chrono::steady_clock::time_point::max ());
                        replies = found->second.replies;
                        const auto &target = found->second.prepare.target;
                        writer = {target.target_owner_id,
                                  static_cast<std::int64_t> (target.target_owner_lease_generation)};
                        const auto &primary = stateful::relocation_primary (found->second.targets);
                        if (primary.kind == stateful::object_kind_t::user_spot)
                            subscriptions.emplace (_objects.open_relocation_subscriptions (
                              primary,
                              {found->second.restore_identity,
                               {target.target_owner_id, target.target_owner_lease_generation,
                                target.target_node_routing_id, target.target_node_generation}}));
                        verified.emplace (std::make_move_iterator (
                                            batch.end () - static_cast<std::ptrdiff_t> (count)),
                                          std::make_move_iterator (batch.end ()));
                        batch.clear ();
                        return;
                    }
                    /* Ordered connection: a declared batch that does
                       * not match what arrived before it is an
                       * implementation defect, not a retryable
                       * condition (28 §4.4) — no CAS on a possibly
                       * incomplete batch; discard the staging. */
                    mismatched = take_relocation_target_discard (found->second);
                });
                if (mismatched) {
                    const auto received = mismatched->boundary_batch.size ();
                    const auto declared = cutover->boundary_record_count;
                    detail::diagnostic_event_sink_t::log_if_configured (
                      detail::dispatch_options_access_t::logger (_options.mesh.dispatch),
                      log_level_t::error, "zlink.runtime.relocation.cutover_mismatch",
                      {{"reason", checksum ? "crc32c" : "count"},
                       {"object_id", cutover->object.object_id},
                       {"boundary_record_count", std::to_string (declared)},
                       {"received_record_count", std::to_string (received)},
                       {"received_checksum_crc32c",
                        checksum ? std::to_string (*checksum) : "unavailable"},
                       {"boundary_checksum_crc32c",
                        std::to_string (cutover->boundary_checksum_crc32c)}});
                }
                if (verified) {
                    bool staged = true;
                    try {
                        if (subscriptions)
                            co_await *subscriptions;
                        for (auto &[target, data, participant_id] : *verified) {
                            if (!co_await stage_relocation_record (target, data, participant_id,
                                                                   writer, *replies)) {
                                staged = false;
                                break;
                            }
                        }
                    }
                    catch (...) {
                        _options.mesh.runtime_failures->report (std::current_exception ());
                        staged = false;
                    }
                    co_await _relocation_session_terminal_lane.run_task ([&] {
                        const auto found = _relocation_target_attempts.find (key);
                        if (found == _relocation_target_attempts.end ())
                            return;
                        if (staged) {
                            set_relocation_finalize_at_on_lane (found->second,
                                                                std::chrono::steady_clock::now ());
                            return;
                        }
                        mismatched = take_relocation_target_discard (found->second);
                    });
                    if (staged)
                        start_relocation_target_finalize (key);
                }
                if (mismatched) {
                    std::vector<relocation_target_attempt_t> cleanup;
                    cleanup.push_back (std::move (*mismatched));
                    co_await discard_relocation_target_attempts (std::move (cleanup));
                }
                continue;
            }
            if (wire.kind == protocol::service_command_t::kRelocationData
                || wire.kind == protocol::service_command_t::kReplyRelay
                || wire.kind == protocol::service_command_t::kReplyRelayAck) {
                (void) co_await _relocation_wire->process (mailbox_record);
                continue;
            }
            if (wire.kind != protocol::service_command_t::kSessionRelocationSeal
                && wire.kind != protocol::service_command_t::kSessionRelocationRoute
                && wire.kind != protocol::service_command_t::kUserSpotCreate
                && wire.kind != protocol::service_command_t::kUserSpotClose
                && wire.kind != protocol::service_command_t::kActorCreate
                && wire.kind != protocol::service_command_t::kActorJoin)
                throw protocol::service_wire_error_t ("unsupported infrastructure mailbox command");

            if (wire.kind == protocol::service_command_t::kSessionRelocationSeal) {
                const auto seal = protocol::read_session_relocation_seal (
                  mailbox_record.service_control->record.session_relocation_seal ());
                const auto owner =
                  session_route_owner_resolver ? session_route_owner_resolver () : std::nullopt;
                if (!owner) {
                    detail::trace_session_binding_control_drop (
                      _options.mesh.dispatch, mailbox_record.source_routing_id, seal.actor.actor_id,
                      "sessionRelocationSeal", message_flow_reason_t::location_unavailable);
                    continue;
                }
                const auto reconcile = _transport->peer_reconcile ();
                auto reservation = reserve_owned_infrastructure_task ();
                if (!reservation) {
                    const protocol::session_relocation_sealed_t rejected{
                      seal.relocation,
                      seal.coordinator,
                      seal.actor,
                      seal.session_owner_node_routing_id,
                      seal.session_owner_node_generation,
                      seal.session_owner_id,
                      seal.session_owner_lease_generation,
                      seal.session_routing_id,
                      seal.binding_generation,
                      protocol::pb::SESSION_SEAL_RESULT_BINDING_ABSENT};
                    (void) co_await _transport->send_session_relocation_sealed (
                      mailbox_record.source_routing_id, rejected);
                    continue;
                }
                observe_owned_infrastructure_task (
                  complete_session_relocation_seal (seal, *owner, mailbox_record.source_routing_id,
                                                    reconcile, std::move (reservation)));
                continue;
            }

            if (wire.kind == protocol::service_command_t::kSessionRelocationRoute) {
                if (!session_route_owner_resolver) {
                    continue;
                }
                const auto route = protocol::read_session_relocation_route (
                  mailbox_record.service_control->record.session_relocation_route ());
                const auto authenticated_sender =
                  route.route.action == protocol::session_relocation_route_action_t::commit
                    ? route.sender_role == protocol::pb::RELOCATION_ROLE_TARGET
                        && mailbox_record.source_node_generation != 0
                        && mailbox_record.source_routing_id == route.route.target_node_routing_id
                        && mailbox_record.source_node_generation
                             == route.route.target_node_generation
                    : route.sender_role == protocol::pb::RELOCATION_ROLE_SOURCE
                        && mailbox_record.source_node_generation != 0
                        && mailbox_record.source_routing_id == route.coordinator.node_routing_id
                        && mailbox_record.source_node_generation
                             == route.coordinator.node_generation;
                if (!authenticated_sender) {
                    continue;
                }

                const auto owner = session_route_owner_resolver ();
                if (!owner || owner->owner_id != route.session_owner_id
                    || route.session_owner_lease_generation
                         > static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ())
                    || owner->lease_generation
                         != static_cast<std::int64_t> (route.session_owner_lease_generation)) {
                    continue;
                }

                const auto relocation_key = session_relocation_key (route);
                bool late_session_route_update = false;
                const auto route_matches_seal =
                  co_await _relocation_session_terminal_lane.run_task ([&] {
                      const auto sealed = _session_seal_terminals.find (relocation_key);
                      if (sealed == _session_seal_terminals.end () || sealed->second.consumed
                          || sealed->second.sealed.seal_result
                               == protocol::pb::SESSION_SEAL_RESULT_BINDING_ABSENT) {
                          late_session_route_update = true;
                          return true;
                      }
                      if (!sealed->second.ready
                          || sealed->second.seal.relocation != route.relocation
                          || sealed->second.seal.actor.actor_id != route.actor.actor_id
                          || sealed->second.seal.actor.object_generation
                               != route.actor.object_generation
                          || sealed->second.seal.session_owner_node_routing_id
                               != route.session_owner_node_routing_id
                          || sealed->second.seal.session_owner_node_generation
                               != route.session_owner_node_generation
                          || sealed->second.seal.session_owner_id != route.session_owner_id
                          || sealed->second.seal.session_owner_lease_generation
                               != route.session_owner_lease_generation
                          || sealed->second.seal.session_routing_id != route.session_routing_id
                          || sealed->second.seal.binding_generation != route.binding_generation)
                          return false;
                      return true;
                  });
                if (!route_matches_seal)
                    continue;
                if (late_session_route_update) {
                    if (late_session_route_update_reporter) {
                        try {
                            late_session_route_update_reporter (route);
                        }
                        catch (...) {
                            _options.mesh.runtime_failures->report (std::current_exception ());
                        }
                    }
                    continue;
                }

                const auto session_id = stateful::stream_session_registry_t::connection_key (
                  zlink::routing_id_t::from (route.session_routing_id));
                stateful::stream_route_admission_t admission;
                if (route.route.action == protocol::session_relocation_route_action_t::commit) {
                    const auto current = _sessions.current_binding (route.actor.actor_id);
                    if (!current) {
                        continue;
                    }
                    const auto target_node =
                      zlink::routing_id_t::from (route.route.target_node_routing_id);
                    auto target = current->actor;
                    target.node_id = target_node.to_string ();
                    target.authority_owner_generation =
                      route.route.target_authority_owner_generation;
                    stateful::stream_session_registry_t::route_terminal_commit_t commit_projection;
                    if (bound_session_operations.commit_relocation_route) {
                        commit_projection = [&route, &bound_session_operations,
                                             previous = *current] (
                                              const stateful::stream_route_admission_t &committed) {
                            return committed.binding
                                   && bound_session_operations.commit_relocation_route (
                                     route, previous, *committed.binding);
                        };
                    }
                    admission = _sessions.commit_remote_route (
                      session_id, route.binding_generation, route.actor.actor_id,
                      route.actor.object_generation, std::move (target),
                      route.route.target_node_generation, route.route.target_owner_lease_generation,
                      std::move (commit_projection));
                } else {
                    _sessions.abort_remote_route_seal (
                      session_id, route.binding_generation, route.actor.actor_id,
                      route.actor.object_generation, route.relocation);
                    admission = _sessions.acknowledge_remote_abort (
                      session_id, route.binding_generation, route.actor.actor_id,
                      route.actor.object_generation);
                }
                if (admission.error != stateful::stateful_error_t::none || !admission.binding) {
                    continue;
                }

                co_await _relocation_session_terminal_lane.run_task ([&] {
                    const auto sealed = _session_seal_terminals.find (relocation_key);
                    if (sealed != _session_seal_terminals.end () && !sealed->second.consumed
                        && sealed->second.ready)
                        sealed->second.consumed = true;
                });
                continue;
            }

            if (wire.kind == protocol::service_command_t::kActorCreate) {
                const auto request = protocol::read_actor_create (
                  mailbox_record.service_control->record.actor_create ());
                auto creation_payload =
                  mesh_node_host_service_detail::extract_creation_payload_frame (
                    mailbox_record.parts ());
                if (!actor_create_target || request.deadline_unix_ms <= unix_milliseconds_now ()
                    || !creation_payload) {
                    actor_create_operation_result_t result;
                    result.reply.header.correlation = request.correlation;
                    result.reply.header.terminal_result =
                      !actor_create_target ? protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR
                      : !creation_payload  ? protocol::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR
                                           : protocol::pb::REQUEST_TERMINAL_RESULT_TIMED_OUT;
                    result.reply.header.failure_code =
                      !actor_create_target
                        ? static_cast<std::uint32_t> (
                            protocol::pb::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED)
                      : !creation_payload
                        ? static_cast<std::uint32_t> (
                            protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR)
                        : 0u;
                    (void) _transport->reply_actor_create (mailbox_record, result.reply,
                                                           std::move (result.application_reply));
                } else {
                    auto completed = std::make_shared<std::atomic_bool> (false);
                    auto reply = [weak = weak_from_this (),
                                  reply_source = mailbox_record.reply_source (),
                                  completed] (actor_create_operation_result_t result) mutable {
                        if (completed->exchange (true, std::memory_order_acq_rel))
                            return;
                        // Pitfalls #5, #6, #7: suppress wire reply when outcome is unconfirmed.
                        if (result.suppress_reply)
                            return;
                        const auto host = weak.lock ();
                        if (!host)
                            return;
                        try {
                            (void) host->_transport->reply_actor_create (
                              *reply_source, result.reply, std::move (result.application_reply));
                        }
                        catch (...) {
                            host->_options.mesh.runtime_failures->report (
                              std::current_exception ());
                        }
                    };
                    try {
                        actor_create_target (request, std::move (*creation_payload), reply);
                    }
                    catch (...) {
                        actor_create_operation_result_t result;
                        result.reply.header = {
                          request.correlation, protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                          static_cast<std::uint32_t> (
                            protocol::pb::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED)};
                        reply (std::move (result));
                    }
                }
                continue;
            }

            if (wire.kind == protocol::service_command_t::kActorJoin) {
                if (!mailbox_record.actor_join)
                    throw protocol::service_wire_error_t (
                      "Actor Join ingress projection is missing");
                const auto &request = mailbox_record.actor_join->request;
                auto payload = std::move (mailbox_record.actor_join->payload);
                if (!actor_join_target) {
                    (void) _transport->reply_actor_join (
                      mailbox_record, protocol::actor_join_result_t::rejected, std::nullopt, 0, 0);
                    continue;
                }
                auto completed = std::make_shared<std::atomic_bool> (false);
                auto reply = [weak = weak_from_this (),
                              reply_source = mailbox_record.reply_source (),
                              completed] (actor_join_operation_result_t result) mutable {
                    if (completed->exchange (true, std::memory_order_acq_rel))
                        return;
                    const auto host = weak.lock ();
                    if (!host)
                        return;
                    try {
                        (void) host->_transport->reply_actor_join (
                          *reply_source, result.join_result, result.spot, result.membership_epoch,
                          result.receive_chunk_limit_bytes, result.terminal_result,
                          result.failure_code, std::move (result.application_reply));
                    }
                    catch (...) {
                        host->_options.mesh.runtime_failures->report (std::current_exception ());
                    }
                };
                try {
                    actor_join_target (request, std::move (payload), reply);
                }
                catch (...) {
                    reply (actor_join_operation_result_t{});
                }
                continue;
            }

            if (wire.kind == protocol::service_command_t::kUserSpotCreate) {
                const auto request = protocol::read_user_spot_create (
                  mailbox_record.service_control->record.user_spot_create ());
                auto creation_payload_frame =
                  mesh_node_host_service_detail::extract_creation_payload_frame (
                    mailbox_record.parts ());
                const auto reply_wire_failure = [&] (messaging::request_wire_failure_t failure) {
                    protocol::user_spot_create_reply_t reply{
                      {request.correlation, failure.terminal_result, failure.failure_code},
                      protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED,
                      {},
                      0};
                    (void) _transport->reply_user_spot_create (mailbox_record, reply, std::nullopt);
                };
                const auto reply_failure = [&] (protocol::pb::RequestTerminalResult result,
                                                protocol::pb::FrameworkErrorCode failure) {
                    reply_wire_failure (
                      {static_cast<std::uint32_t> (result), static_cast<std::uint32_t> (failure)});
                };
                if (!creation_payload_frame
                    || request.payload_descriptor.packet_name
                         != protocol::kCreationRequestPacketName) {
                    reply_failure (protocol::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                                   protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR);
                    continue;
                }
                const auto local_status = status ();
                const auto owner_token = session_route_owner_resolver
                                           ? session_route_owner_resolver ()
                                           : std::optional<location_owner_token_t>{};
                // Pre-reserve validation: no reservation exists in Store, so routeNotConnected is valid (§7).
                if (!store
                    || request.target_node_routing_id != local_status.routing_id ().to_bytes ()
                    || request.target_node_generation != local_status.lifecycle_generation ()) {
                    reply_failure (protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                                   protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED);
                    continue;
                }
                if (!owner_token) {
                    reply_wire_failure (
                      failure_mapper.target_failure_reply (framework_error_kind_t::shutting_down)
                        .value ());
                    continue;
                }
                std::shared_ptr<unconfirmed_reservation_tracker_t> tracker;
                std::function<std::optional<location_owner_token_t> ()> reply_owner;
                std::function<bool ()> configured_owns_live;
                on_owner_lease_ended_fn configured_lease_ended;
                cleanup_discarded_reservation_fn configured_cleanup;
                co_await _lifecycle_configuration_lane.run_task ([&] {
                    tracker = _target_reservation_tracker;
                    reply_owner = _target_reply_owner;
                    configured_owns_live = _target_owns_live;
                    configured_lease_ended = _target_on_owner_lease_ended;
                    configured_cleanup = _target_cleanup_reservation;
                });
                if (!tracker)
                    tracker = unconfirmed_reservation_tracker_t::create ();
                const auto attempt = _begin_creation ? _begin_creation () : object_creation_t{};
                const auto owns_live = [configured_owns_live, session_route_owner_resolver, attempt,
                                        owner_token] {
                    if (attempt.discarded () || (configured_owns_live && !configured_owns_live ()))
                        return false;
                    if (!session_route_owner_resolver)
                        return true;
                    const auto current = session_route_owner_resolver ();
                    return current && current->owner_id == owner_token->owner_id
                           && current->lease_generation == owner_token->lease_generation;
                };
                auto ops = mesh_node_host_service_detail::make_target_reservation_ops (
                  store, owns_live, std::move (configured_lease_ended),
                  std::move (configured_cleanup));
                ops.target_owner = std::move (reply_owner);
                // Scope _user_spot_terminals dedup strictly to IN-FLIGHT for kUserSpotCreate;
                // erase the entry by attempt_id when creation finishes so persisted creation
                // terminals handle repeats without affecting concurrent attempts.
                const auto operation_key =
                  wire_operation_key (request.source_node_routing_id,
                                      request.source_node_generation, request.operation);
                std::uint64_t attempt_id = 0;
                const bool joined_in_flight = co_await _user_spot_terminal_lane.run_task ([&] {
                    return register_or_join_user_spot_create_attempt_on_lane (
                      operation_key, request.deadline_unix_ms, mailbox_record.reply_source (),
                      request.correlation, attempt_id);
                });
                if (joined_in_flight)
                    continue;

                const auto finish_in_flight =
                  [self = shared_from_this (), operation_key, attempt_id, request,
                   answered = std::make_shared<std::atomic_bool> (false),
                   target_id = local_status.routing_id ().to_bytes (),
                   reply_source = mailbox_record.reply_source ()] (
                    bool suppress_reply, std::uint32_t terminal_result, std::uint32_t failure_code,
                    protocol::pb::UserSpotCreateResult result, const std::string &spot,
                    std::uint64_t generation,
                    std::optional<protocol::application_payload_t> application_reply = std::nullopt,
                    std::exception_ptr local_cause = {}) {
                      if (answered->exchange (true))
                          return;
                      user_spot_create_waiters_t waiting;
                      self->erase_user_spot_create_attempt (operation_key, attempt_id, &waiting);
                      if (suppress_reply) {
                          // A local source has already lost the reply. Do not send a wire response.
                          if (reply_source->source_routing_id == target_id) {
                              const auto lost =
                                std::make_exception_ptr (target_outcome_unconfirmed_exception_t ());
                              const auto notify = [&] (const auto &destination) {
                                  (void) self->_transport->reply_user_spot_create (
                                    *destination,
                                    detail::result_access_t::failure<
                                      protocol::user_spot_create_reply_t> (lost),
                                    std::nullopt, lost);
                              };
                              notify (reply_source);
                              for (const auto &waiter : waiting)
                                  notify (waiter.first);
                          }
                          return;
                      }
                      protocol::user_spot_create_reply_t reply{
                        {request.correlation, terminal_result, failure_code},
                        result,
                        spot,
                        generation};
                      (void) self->_transport->reply_user_spot_create (
                        *reply_source, reply, application_reply, std::move (local_cause));
                      for (const auto &[target_reply, waiter_correlation] : waiting) {
                          auto copy = reply;
                          copy.header.correlation = waiter_correlation;
                          (void) self->_transport->reply_user_spot_create (*target_reply, copy,
                                                                           application_reply);
                      }
                  };

                auto run_user_spot_create =
                  [] (std::shared_ptr<public_host_runtime_t> self,
                      std::shared_ptr<location_repository_t> store,
                      user_spot_materializer_t materializer, target_reservation_ops_t ops,
                      std::shared_ptr<unconfirmed_reservation_tracker_t> tracker,
                      messaging::request_failure_mapper_t failure_mapper,
                      protocol::user_spot_create_header_t request,
                      std::optional<std::vector<std::uint8_t>> creation_payload_frame,
                      decltype (local_status) local_status, object_creation_t attempt,
                      std::optional<location_owner_token_t> owner_token,
                      auto finish_in_flight) -> task_t<void> {
                    activation_terminal_t preparation_terminal;

                    const auto operation_deadline =
                      messaging::request_deadline_utc_from_unix_ms (request.deadline_unix_ms);
                    const auto deadline_steady =
                      messaging::request_deadline_from_unix_ms (request.deadline_unix_ms);
                    const auto interruption = mesh_node_host_service_detail::creation_interruption (
                      attempt, operation_deadline);
                    if (interruption || !materializer) {
                        const auto wire_failure = failure_mapper
                                                    .target_failure_reply (interruption.value_or (
                                                      framework_error_kind_t::not_configured))
                                                    .value ();
                        finish_in_flight (false, wire_failure.terminal_result,
                                          wire_failure.failure_code,
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        co_return;
                    }

                    const creation_operation_identity_t operation{
                      node_rid_t::from_string (
                        zlink::routing_id_t::from (request.source_node_routing_id).to_string ()),
                      request.source_node_generation,
                      {request.operation.high, request.operation.low}};
                    const auto retained =
                      co_await store->read_creation_terminal_for_new_work (operation);
                    if (!ops.owns_live ()) {
                        finish_in_flight (true, 0, 0,
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        co_return;
                    }
                    if (retained) {
                        const auto decoded =
                          mesh_node_host_service_detail::decode_user_spot_creation_terminal (
                            retained->terminal_envelope, request);
                        if (decoded) {
                            finish_in_flight (false, decoded->reply.header.terminal_result,
                                              decoded->reply.header.failure_code,
                                              decoded->reply.result, decoded->reply.spot_id,
                                              decoded->reply.object_generation,
                                              decoded->application_reply);
                            co_return;
                        }
                        finish_in_flight (false,
                                          static_cast<std::uint32_t> (
                                            protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                                          static_cast<std::uint32_t> (
                                            protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED),
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        co_return;
                    }

                    store->require_admission ();
                    const auto &global_id = request.spot_id;
                    const object_creation_key_t key{placement_object_kind_t::user_spot, global_id};
                    const auto local_rid =
                      node_rid_t::from_string (local_status.routing_id ().to_string ());
                    const object_creation_target_t reserve_target{
                      self->_options.mesh.descriptor.mesh_name, local_rid,
                      local_status.lifecycle_generation (), *owner_token};
                    object_reserve_request_t reserve_request{
                      .key = key,
                      .intent = {.stable_type = request.stable_type},
                      .target = reserve_target,
                      .creating_payload = encode_user_spot_authority_payload (
                        {.state = user_spot_authority_state_t::creating,
                         .stable_type = request.stable_type,
                         .spot_id = global_id,
                         .owner_id = owner_token->owner_id,
                         .owner_lease_generation =
                           static_cast<std::uint64_t> (owner_token->lease_generation),
                         .mesh_name = reserve_target.mesh_name,
                         .node_rid = local_rid,
                         .node_generation = local_status.lifecycle_generation ()}),
                      .capacity_bundle = {0, 1,
                                          spot_type_capacity_delta_t{
                                            placement_object_kind_t::user_spot, request.stable_type,
                                            1}},
                      .operation_deadline = operation_deadline};

                    const auto reserved_outcome = co_await await_result (reserve_target_creation (
                      {ops, tracker, std::move (reserve_request), operation, deadline_steady, {}}));
                    if (!reserved_outcome) {
                        bool suppressed = false;
                        try {
                            std::rethrow_exception (reserved_outcome.exception ());
                        }
                        catch (const target_outcome_unconfirmed_exception_t &) {
                            suppressed = true;
                        }
                        catch (...) {
                        }
                        if (suppressed) {
                            finish_in_flight (
                              true, 0, 0, protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                            co_return;
                        }
                        const auto wire_failure =
                          failure_mapper.target_failure_reply (reserved_outcome.exception ())
                            .value ();
                        finish_in_flight (false, wire_failure.terminal_result,
                                          wire_failure.failure_code,
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        co_return;
                    }
                    const auto &reserve_result = reserved_outcome.value ().result;
                    auto tracked = reserved_outcome.value ().tracked;
                    if (const auto *completed =
                          std::get_if<target_reserve_already_completed_t> (&reserve_result)) {
                        const auto decoded =
                          mesh_node_host_service_detail::decode_user_spot_creation_terminal (
                            completed->terminal.terminal_envelope, request);
                        if (decoded) {
                            finish_in_flight (false, decoded->reply.header.terminal_result,
                                              decoded->reply.header.failure_code,
                                              decoded->reply.result, decoded->reply.spot_id,
                                              decoded->reply.object_generation,
                                              decoded->application_reply);
                        } else {
                            finish_in_flight (
                              false,
                              static_cast<std::uint32_t> (
                                protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                              static_cast<std::uint32_t> (
                                protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED),
                              protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        }
                        co_return;
                    }
                    if (std::holds_alternative<object_placement_capacity_exhausted_t> (
                          reserve_result)) {
                        finish_in_flight (false,
                                          static_cast<std::uint32_t> (
                                            protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                                          static_cast<std::uint32_t> (
                                            protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED),
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        co_return;
                    }
                    if (const auto *conflict =
                          std::get_if<object_reserve_conflict_t> (&reserve_result)) {
                        const bool route_unavailable =
                          std::holds_alternative<authority_missing_t> (conflict->current);
                        const auto terminal =
                          route_unavailable ? protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR
                                            : protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT;
                        const auto code = route_unavailable
                                            ? protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED
                                            : protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING;
                        finish_in_flight (false, static_cast<std::uint32_t> (terminal),
                                          static_cast<std::uint32_t> (code),
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        co_return;
                    }
                    if (std::holds_alternative<object_type_mismatch_t> (reserve_result)) {
                        finish_in_flight (false,
                                          static_cast<std::uint32_t> (
                                            protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT),
                                          static_cast<std::uint32_t> (
                                            protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH),
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        co_return;
                    }
                    const auto *winner = std::get_if<object_reserved_t> (&reserve_result);
                    if (!winner) {
                        finish_in_flight (false,
                                          static_cast<std::uint32_t> (
                                            protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT),
                                          static_cast<std::uint32_t> (
                                            protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING),
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        co_return;
                    }
                    const auto fence = winner->fence;
                    const auto creating_snapshot = winner->creating;
                    const stateful::object_ref_t exact_ref{
                      stateful::object_kind_t::user_spot,
                      request.spot_id,
                      fence.object_generation,
                      fence.authority_owner_generation,
                      fence.target.mesh_name,
                      std::string (fence.target.node_rid.value ())};

                    // Pre-callback abort helper: cancels reservation only (never Failed terminal).
                    const auto cancel_reservation =
                      [] (target_reservation_ops_t ops,
                          unconfirmed_reservation_tracker_t::handle_t tracked,
                          object_creation_key_t key, object_reservation_fence_t fence,
                          creation_operation_identity_t operation,
                          std::chrono::steady_clock::time_point deadline_steady, const auto &self,
                          const auto &request, const auto &local_status,
                          const auto &finish_in_flight,
                          const messaging::request_failure_mapper_t &failure_mapper,
                          messaging::request_wire_failure_t failure) -> task_t<void> {
                        const bool confirmed =
                          co_await abort_reservation_without_terminal (ops, tracked, key, fence);
                        if (!confirmed && ops.owns_live && !ops.owns_live ()) {
                            if (request.source_node_routing_id
                                != local_status.routing_id ().to_bytes ()) {
                                const auto observed = co_await confirm_remote_abort (
                                  ops, tracked, key, fence, operation, deadline_steady);
                                if (!observed) {
                                    finish_in_flight (
                                      true, 0, 0, protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED,
                                      {}, 0);
                                    co_return;
                                }
                                const auto current = self->status ();
                                if (current.lifecycle_generation ()
                                      == request.target_node_generation
                                    && current.state == decltype (current.state)::serving) {
                                    if (!observed.value ()) {
                                        const auto unavailable =
                                          failure_mapper
                                            .target_failure_reply (
                                              framework_error_kind_t::unavailable)
                                            .value ();
                                        finish_in_flight (
                                          false, unavailable.terminal_result,
                                          unavailable.failure_code,
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                                        co_return;
                                    }
                                    if (auto decoded = mesh_node_host_service_detail::
                                          decode_user_spot_creation_terminal (
                                            observed.value ()->terminal_envelope, request)) {
                                        finish_in_flight (
                                          false, decoded->reply.header.terminal_result,
                                          decoded->reply.header.failure_code, decoded->reply.result,
                                          decoded->reply.spot_id, decoded->reply.object_generation,
                                          decoded->application_reply);
                                        co_return;
                                    }
                                }
                            }
                            finish_in_flight (
                              true, 0, 0, protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                            co_return;
                        }
                        finish_in_flight (false, failure.terminal_result, failure.failure_code,
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                    };
                    const auto abort_only = [&] (messaging::request_wire_failure_t failure) {
                        return cancel_reservation (ops, tracked, key, fence, operation,
                                                   deadline_steady, self, request, local_status,
                                                   finish_in_flight, failure_mapper, failure);
                    };

                    auto applied_ready = std::make_shared<std::optional<authority_snapshot_t>> ();
                    const auto settle_terminal =
                      [&] (bool accepted, bool rejected,
                           std::vector<std::byte> envelope) -> task_t<settle_outcome_t> {
                        return [] (
                                 public_host_runtime_t *self,
                                 std::shared_ptr<location_repository_t> store,
                                 target_reservation_ops_t ops,
                                 unconfirmed_reservation_tracker_t::handle_t tracked,
                                 protocol::user_spot_create_header_t request,
                                 creation_operation_identity_t operation, object_creation_key_t key,
                                 authority_snapshot_t creating_snapshot,
                                 object_reservation_fence_t fence, stateful::object_ref_t exact_ref,
                                 activation_terminal_t &preparation_terminal,
                                 std::shared_ptr<std::optional<authority_snapshot_t>> applied_ready,
                                 const object_creation_t &attempt, const auto &finish_in_flight,
                                 bool accepted, bool rejected,
                                 std::vector<std::byte> envelope) -> task_t<settle_outcome_t> {
                            const auto ready_payload =
                              accepted ? ready_user_spot_authority_payload (
                                           exact_ref, request.stable_type, fence.target)
                                       : std::vector<std::byte>{};
                            std::optional<
                              std::function<task_t<void> (std::optional<authority_snapshot_t>)>>
                              confirm;
                            if (accepted)
                                confirm = co_await self->prepare_store_ready (exact_ref);
                            creation_terminal_publication_t publication{
                              operation, std::move (envelope),
                              messaging::request_deadline_utc_from_unix_ms (
                                request.deadline_unix_ms)};
                            // The Store response can outlive the attempt when the lease ends.
                            const auto shutdown_stop =
                              self ? self->relocation_stop_token () : std::stop_token{};
                            const auto complete =
                              [] (
                                std::shared_ptr<location_repository_t> store,
                                object_creation_key_t key, object_reservation_fence_t current_fence,
                                bool accepted, bool rejected,
                                creation_terminal_publication_t publication, auto ready_payload,
                                std::shared_ptr<std::optional<authority_snapshot_t>> applied_ready,
                                std::stop_token shutdown_stop,
                                const authority_snapshot_t &refreshed) -> task_t<bool> {
                                current_fence.expected_store_version = refreshed.store_version;
                                object_creation_completion_t completion;
                                if (accepted)
                                    completion =
                                      object_creation_completed_t{ready_payload, publication};
                                else if (rejected)
                                    completion = object_creation_rejected_t{publication};
                                else
                                    completion = object_creation_failed_t{publication};
                                const auto result = co_await store->complete_creation (
                                  {key, current_fence, std::move (completion)}, shutdown_stop);
                                const auto *completed =
                                  std::get_if<object_creation_completed_result_t> (&result);
                                if (completed)
                                    *applied_ready = completed->ready;
                                co_return completed != nullptr;
                            };
                            const auto settled = co_await settle_target_creation (
                              {ops, spot_authority_key (request.spot_id), creating_snapshot,
                               fence.reservation_id, operation,
                               [complete, store, key, fence, accepted, rejected, publication,
                                ready_payload, applied_ready,
                                shutdown_stop] (const authority_snapshot_t &refreshed) {
                                   return complete (store, key, fence, accepted, rejected,
                                                    publication, ready_payload, applied_ready,
                                                    shutdown_stop, refreshed);
                               }});
                            if (settled.outcome == settle_outcome_t::lease_ended) {
                                co_await end_preparation (preparation_terminal, attempt);
                                finish_in_flight (true, 0, 0,
                                                  protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED,
                                                  {}, 0);
                                co_return settle_outcome_t::lease_ended;
                            }
                            if (settled.outcome == settle_outcome_t::terminal_found
                                && settled.terminal) {
                                tracked.mark_creation_finished ();
                                if (accepted
                                    && matches_own_created_terminal (settled, operation,
                                                                     publication.terminal_envelope,
                                                                     key.kind, fence)) {
                                    *applied_ready = settled.ready_snapshot ();
                                    if (confirm && *confirm)
                                        co_await (*confirm) (*applied_ready);
                                    co_return settle_outcome_t::applied;
                                }
                                const auto decoded = mesh_node_host_service_detail::
                                  decode_user_spot_creation_terminal (
                                    settled.terminal->terminal_envelope, request);
                                co_await end_preparation (preparation_terminal, attempt);
                                if (decoded) {
                                    finish_in_flight (false, decoded->reply.header.terminal_result,
                                                      decoded->reply.header.failure_code,
                                                      decoded->reply.result, decoded->reply.spot_id,
                                                      decoded->reply.object_generation,
                                                      decoded->application_reply);
                                } else {
                                    finish_in_flight (
                                      false,
                                      static_cast<std::uint32_t> (
                                        protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                                      static_cast<std::uint32_t> (
                                        protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED),
                                      protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                                }
                                co_return settle_outcome_t::terminal_found;
                            }
                            if (settled.outcome != settle_outcome_t::applied) {
                                co_await end_preparation (preparation_terminal, attempt);
                                tracked.finish_processing ();
                                finish_in_flight (false,
                                                  static_cast<std::uint32_t> (
                                                    protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT),
                                                  static_cast<std::uint32_t> (
                                                    protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING),
                                                  protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED,
                                                  {}, 0);
                                co_return settle_outcome_t::reservation_ended;
                            }
                            if (accepted && confirm && *confirm)
                                co_await (*confirm) (*applied_ready);
                            tracked.mark_creation_finished ();
                            co_return settle_outcome_t::applied;
                        }(self.get (), store, ops, tracked, request, operation, key,
                                                                  creating_snapshot, fence,
                                                                  exact_ref, preparation_terminal,
                                                                  applied_ready, attempt,
                                                                  finish_in_flight, accepted,
                                                                  rejected, std::move (envelope));
                    };

                    std::vector<std::byte> creation_payload_bytes;
                    creation_payload_bytes.reserve (creation_payload_frame->size ());
                    for (const auto value : *creation_payload_frame)
                        creation_payload_bytes.push_back (static_cast<std::byte> (value));
                    auto preparing =
                      co_await await_result (self->_objects.begin_reserved_object_async (
                        exact_ref, request.stable_type, *creation_payload_frame));
                    if (!preparing) {
                        const auto interrupted =
                          mesh_node_host_service_detail::creation_interruption (
                            attempt, operation_deadline, preparing.exception ());
                        co_await abort_only (
                          failure_mapper
                            .target_failure_reply (
                              interrupted ? std::make_exception_ptr (framework_exception_t (
                                              *interrupted, "User Spot creation was interrupted"))
                                          : preparing.exception ())
                            .value ());
                        co_return;
                    }
                    const auto &local = preparing.value ();
                    if (local.status == stateful::create_status_t::existing) {
                        tracked.mark_creation_finished ();
                        finish_in_flight (
                          false,
                          static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_OK), 0,
                          protocol::pb::USER_SPOT_CREATE_RESULT_EXISTING, request.spot_id,
                          exact_ref.object_generation);
                        co_return;
                    }
                    if (!local.factory_owner) {
                        const auto [classified_terminal, classified_code] =
                          stateful_failure_pair (local.error);
                        if (local.status != stateful::create_status_t::joined)
                            co_await abort_only ({classified_terminal, classified_code});
                        else
                            finish_in_flight (false, classified_terminal, classified_code,
                                              protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {},
                                              0);
                        co_return;
                    }
                    if (const auto interrupted =
                          mesh_node_host_service_detail::creation_interruption (
                            attempt, operation_deadline)) {
                        (void) self->_objects.abort_create (local.attempt);
                        co_await abort_only (
                          failure_mapper.target_failure_reply (*interrupted).value ());
                        co_return;
                    }
                    auto materialization = co_await observe_until (
                      materialize_user_spot (user_spot_target_t{self, attempt}, materializer,
                                             exact_ref, request.stable_type, creation_payload_bytes,
                                             request.payload_descriptor.content_type),
                      deadline_steady, attempt.stop (), std::chrono::steady_clock::now,
                      [] (const user_spot_materialize_result_t &late) {
                          (void) activation_terminal_t{.preparation = late.preparation_terminal};
                      });
                    if (materialization)
                        preparation_terminal.preparation =
                          std::move (materialization.value ().preparation_terminal);
                    if (const auto interrupted =
                          mesh_node_host_service_detail::creation_interruption (
                            attempt, operation_deadline, materialization.exception ())) {
                        co_await end_preparation (preparation_terminal, attempt);
                        (void) self->_objects.abort_create (local.attempt);
                        co_await abort_only (
                          failure_mapper
                            .target_failure_reply (attempt.discarded ()
                                                     ? framework_error_kind_t::unavailable
                                                     : *interrupted)
                            .value ());
                        co_return;
                    }
                    if (!materialization) {
                        (void) self->_objects.abort_create (local.attempt);
                        if (materialization.error ()
                            && detail::error_origin (*materialization.error ())
                                 == detail::error_origin_t::framework) {
                            co_await abort_only (
                              failure_mapper.target_failure_reply (materialization.exception ())
                                .value ());
                        } else {
                            const auto settled = co_await settle_terminal (
                              false, false,
                              mesh_node_host_service_detail::creation_failed_envelope (key.kind));
                            if (settled == settle_outcome_t::applied)
                                finish_in_flight (
                                  false,
                                  static_cast<std::uint32_t> (
                                    protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                                  static_cast<std::uint32_t> (
                                    protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED),
                                  protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0,
                                  std::nullopt, materialization.exception ());
                        }
                        co_return;
                    }
                    auto &materialized = materialization.value ();
                    const auto spot_identity =
                      ::zlink::framework::detail::actor_ref_access_t::make (
                        fence.target.node_rid, fence.target.mesh_name, key.global_id,
                        fence.object_generation, fence.target.mesh_name);
                    // 01-location-runtime §7: check reply encoding AND serialized terminal result <=
                    // 1,048,576 bytes before submitting. Either failure (approval OR rejection) is
                    // treated identically to a callback exception: delete Creating, return capacity,
                    // discard object, record typed Failed once, and finish with InternalFailure.
                    auto prepared_terminal =
                      mesh_node_host_service_detail::prepare_creation_terminal_envelope (
                        key.kind, protocol::pb::REQUEST_TERMINAL_RESULT_OK, std::nullopt,
                        materialized.accepted ? protocol::actor_create_result_t::created
                                              : protocol::actor_create_result_t::rejected,
                        spot_identity, materialized.application_reply);
                    if (prepared_terminal.failed ()) {
                        co_await end_preparation (preparation_terminal, attempt);
                        (void) self->_objects.abort_create (local.attempt);
                        const auto settled = co_await settle_terminal (
                          false, false, std::move (prepared_terminal.envelope));
                        if (settled == settle_outcome_t::applied)
                            finish_in_flight (
                              false,
                              static_cast<std::uint32_t> (
                                protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                              static_cast<std::uint32_t> (
                                protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED),
                              protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        co_return;
                    }
                    if (!materialized.accepted) {
                        co_await end_preparation (preparation_terminal, attempt);
                        (void) self->_objects.abort_create (local.attempt);
                        const auto settled = co_await settle_terminal (
                          false, true, std::move (prepared_terminal.envelope));
                        if (settled == settle_outcome_t::applied)
                            finish_in_flight (
                              false,
                              static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_OK),
                              0, protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, request.spot_id,
                              exact_ref.object_generation,
                              std::move (materialized.application_reply));
                        co_return;
                    }
                    const auto publication_result = co_await await_result (
                      settle_terminal (true, false, std::move (prepared_terminal.envelope)));
                    if (!publication_result && !*applied_ready) {
                        (void) self->_objects.abort_create (local.attempt);
                        const auto cleanup =
                          co_await await_result (end_preparation (preparation_terminal, attempt));
                        const auto failure =
                          failure_mapper.target_failure_reply (publication_result.exception ())
                            .value ();
                        co_await abort_only (failure);
                        if (!cleanup)
                            self->_options.mesh.runtime_failures->report (cleanup.exception ());
                        co_return;
                    }
                    if (publication_result
                        && (publication_result.value () != settle_outcome_t::applied
                            || attempt.discarded ())) {
                        (void) self->_objects.abort_create (local.attempt);
                        co_await end_preparation (preparation_terminal, attempt);
                        if (publication_result.value () == settle_outcome_t::lease_ended
                            || attempt.discarded ())
                            co_await attempt.clean_up (key, fence);
                        if (publication_result.value () == settle_outcome_t::applied)
                            finish_in_flight (
                              true, 0, 0, protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        co_return;
                    }
                    bool published = false;
                    if (publication_result) {
                        const auto committed = co_await await_result (
                          self->_objects.commit_create_async (local.attempt));
                        published =
                          committed && committed.value () == stateful::stateful_error_t::none;
                        if (!published) {
                            const auto recovery =
                              co_await await_result (self->_objects.begin_reserved_object_async (
                                exact_ref, request.stable_type, *creation_payload_frame));
                            if (recovery) {
                                const auto &reconciled = recovery.value ();
                                published = reconciled.status == stateful::create_status_t::existing
                                            && reconciled.object == exact_ref;
                                if ((reconciled.status == stateful::create_status_t::reserved
                                     || reconciled.status == stateful::create_status_t::joined)
                                    && reconciled.attempt != 0) {
                                    const auto retry = co_await await_result (
                                      self->_objects.commit_create_async (reconciled.attempt));
                                    published =
                                      retry && retry.value () == stateful::stateful_error_t::none;
                                    if (!published)
                                        (void) self->_objects.abort_create (reconciled.attempt);
                                }
                            }
                        }
                    }
                    if (!published) {
                        (void) self->_objects.abort_create (local.attempt);
                        const auto cleanup =
                          co_await await_result (end_preparation (preparation_terminal, attempt));
                        if (*applied_ready
                            && applied_ready->value ().object_generation == fence.object_generation
                            && applied_ready->value ().authority_owner_generation
                                 == fence.authority_owner_generation)
                            co_await release_uncommitted_spot (
                              store, ops, spot_authority_key (request.spot_id), **applied_ready);
                        finish_in_flight (!ops.owns_live (),
                                          static_cast<std::uint32_t> (
                                            protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                                          static_cast<std::uint32_t> (
                                            protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED),
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        if (!cleanup)
                            self->_options.mesh.runtime_failures->report (cleanup.exception ());
                        co_return;
                    }
                    if (attempt.discarded ()) {
                        co_await end_preparation (preparation_terminal, attempt);
                        co_await attempt.clean_up (key, fence);
                        finish_in_flight (true, 0, 0,
                                          protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                        co_return;
                    }
                    co_await preparation_terminal.finish ();
                    finish_in_flight (
                      false, static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_OK),
                      0, protocol::pb::USER_SPOT_CREATE_RESULT_CREATED, request.spot_id,
                      exact_ref.object_generation, std::move (materialized.application_reply));
                    co_return;
                };
                // Dispatch kUserSpotCreate asynchronously (matching kActorCreate) so a paused
                // Store write does not head-of-line block concurrent creations for the same SpotId.
                auto reservation = reserve_owned_infrastructure_task ();
                if (!reservation) {
                    const auto failure =
                      failure_mapper.target_failure_reply (framework_error_kind_t::shutting_down)
                        .value ();
                    finish_in_flight (false, failure.terminal_result, failure.failure_code,
                                      protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0);
                    continue;
                }
                auto launched = run_user_spot_create (
                  shared_from_this (), store, materializer, std::move (ops), std::move (tracker),
                  failure_mapper, request, std::move (creation_payload_frame), local_status,
                  attempt, owner_token, finish_in_flight);
                detail::observe_task_completion (
                  launched, [self = shared_from_this (), reservation = std::move (reservation),
                             finish_in_flight, owns_live] (const result_t<void> &outcome) {
                      if (outcome)
                          return;
                      const auto failure = dispatch_failure_reply (outcome);
                      finish_in_flight (!owns_live (), failure.terminal_result,
                                        failure.failure_code,
                                        protocol::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0,
                                        std::nullopt, outcome.exception ());
                      self->_options.mesh.runtime_failures->report (outcome.exception ());
                  });
                continue;
            }

            const auto request = protocol::read_user_spot_close (
              mailbox_record.service_control->record.user_spot_close ());
            auto fingerprint_request = request;
            fingerprint_request.correlation = 1;
            const auto request_fingerprint =
              protocol::encode_user_spot_close_header (fingerprint_request);
            const auto operation_key = wire_operation_key (
              request.source_node_routing_id, request.source_node_generation, request.operation);
            /* One operation ID has one terminal result (§7.1). The table
             * decides in one lane turn whether this record replays the
             * terminal, joins the running operation, or starts it. */
            enum class admission_t
            {
                start,
                replay,
                joined,
                expired
            };
            std::optional<user_spot_terminal_record_t> cached;
            const auto admission = co_await _user_spot_terminal_lane.run_task ([&] {
                const auto now = unix_milliseconds_now ();
                std::erase_if (_user_spot_terminals, [this, now] (const auto &entry) {
                    return (!entry.second.reply
                            || !std::holds_alternative<std::monostate> (
                              entry.second.reply.value ()))
                           && user_spot_operation_replay_expired (
                             entry.second.deadline_unix_ms, now,
                             _options.user_spot_operation_replay_retention);
                });
                const auto found = _user_spot_terminals.find (operation_key);
                if (found != _user_spot_terminals.end ()) {
                    if (found->second.kind != protocol::service_command_t::kUserSpotClose
                        || found->second.request_fingerprint != request_fingerprint)
                        throw protocol::service_wire_error_t (
                          "user spot operation identity was reused with a different "
                          "request");
                    if (found->second.reply
                        && std::holds_alternative<std::monostate> (found->second.reply.value ())) {
                        found->second.waiting.emplace_back (mailbox_record.reply_source (),
                                                            request.correlation);
                        return admission_t::joined;
                    }
                    cached = found->second;
                    return admission_t::replay;
                }
                if (request.deadline_unix_ms <= now)
                    return admission_t::expired;
                _user_spot_terminals.insert_or_assign (
                  operation_key,
                  user_spot_terminal_record_t{.kind = protocol::service_command_t::kUserSpotClose,
                                              .deadline_unix_ms = request.deadline_unix_ms,
                                              .request_fingerprint = request_fingerprint,
                                              .application_reply = std::nullopt,
                                              .waiting = {}});
                return admission_t::start;
            });
            if (admission == admission_t::joined)
                continue;
            if (admission == admission_t::replay) {
                auto reply = std::get<protocol::user_spot_close_reply_t> (cached->reply.value ());
                reply.header.correlation = request.correlation;
                (void) _transport->reply_user_spot_close (mailbox_record, reply);
                continue;
            }
            if (admission == admission_t::expired) {
                protocol::user_spot_close_reply_t reply{
                  {request.correlation, protocol::pb::REQUEST_TERMINAL_RESULT_TIMED_OUT,
                   protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                  false};
                (void) _transport->reply_user_spot_close (mailbox_record, reply);
                continue;
            }
            auto terminal = [this, transport = _transport,
                             reply_source = mailbox_record.reply_source (), operation_key,
                             correlation = request.correlation] (std::uint32_t terminal_result,
                                                                 std::uint32_t failure_code,
                                                                 bool closed) {
                std::vector<std::pair<std::shared_ptr<const mesh::service_mailbox_reply_target_t>,
                                      std::uint64_t>>
                  waiting;
                _user_spot_terminal_lane.run_sync ([&] {
                    auto &stored = _user_spot_terminals[operation_key];
                    stored.reply = result_t<user_spot_terminal_record_t::reply_t>::success (
                      protocol::user_spot_close_reply_t{
                        {correlation, terminal_result, failure_code}, closed});
                    waiting = std::exchange (stored.waiting, {});
                });
                waiting.emplace (waiting.begin (), reply_source, correlation);
                for (const auto &[record, record_correlation] : waiting) {
                    protocol::user_spot_close_reply_t reply{
                      {record_correlation, terminal_result, failure_code}, closed};
                    (void) transport->reply_user_spot_close (*record, reply);
                }
            };
            if (!store) {
                terminal (
                  protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
                  static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED),
                  false);
                continue;
            }
            // The owner runtime checks the authority and runs every Close
            // step on the Spot lifecycle lane (Spot address messaging §7.1).
            auto begin = [this, target = request.target] { return begin_user_spot_close (target); };
            auto done = [terminal] (result_t<bool> result) {
                if (result) {
                    terminal (protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                              protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED, result.value ());
                    return;
                }
                const auto failure =
                  messaging::request_failure_mapper_t{}.target_failure_reply (result.exception ());
                terminal (failure->terminal_result, failure->failure_code, false);
            };
            // The started operation settles its terminal record once, also
            // when the Close cannot be scheduled.
            try {
                if (user_spot_closer)
                    user_spot_closer (
                      request.target.spot_id, request.target.object_generation,
                      messaging::request_deadline_utc_from_unix_ms (request.deadline_unix_ms),
                      begin, done);
                else
                    run_authority_close (begin, done, {});
            }
            catch (...) {
                done (detail::current_exception_result<bool> ());
            }
        }
        catch (const protocol::service_wire_error_t &) {
            dispatch_failure = {protocol::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                                static_cast<std::uint32_t> (
                                  protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR)};
        }
        catch (...) {
            dispatch_failure = dispatch_failure_reply (detail::current_exception_result<void> ());
        }
        if (dispatch_failure) {
            const auto cleanup = co_await await_result (preparation_terminal.finish (false));
            if (!cleanup) {
                const auto failure =
                  messaging::request_failure_mapper_t{}.target_failure_reply (*cleanup.error ());
                if (failure)
                    dispatch_failure = *failure;
            }
            if (ready_reply) {
                (void) _transport->reply_instance_spot_activation (
                  *ready_reply, dispatch_failure->terminal_result, dispatch_failure->failure_code,
                  std::nullopt);
            } else {
                auto failed_prepare =
                  retained_prepare ? _transport->mailbox ().take (slot) : std::nullopt;
                const auto &failed = failed_prepare ? *failed_prepare : *original;
                if (failed.reply_token () && failed.correlation)
                    (void) _transport->reply_failure (failed, dispatch_failure->terminal_result,
                                                      dispatch_failure->failure_code);
            }
        }
    }
    co_return std::pair{count, infrastructure_budget};
}

} // namespace zlink::framework::runtime::host
