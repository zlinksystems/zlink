/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/placement_refusal.hpp"
#include "service_wire_validator.generated.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"
#include "runtime/protocol/operation_id_sequence.hpp"

#include "runtime/configuration/service_scope.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/host/app_internal.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/location_store_limits.hpp"
#include "runtime/locations/relocation_authority_payload.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/async_delay.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <set>
#include <stdexcept>
#include <utility>

namespace zlink::framework::runtime
{

using mesh_node_host_service_detail::choose_placement_target;
using mesh_node_host_service_detail::placement_candidates;

task_t<spot_create_result_t>
mesh_node_host_service_t::create_user_spot (bool exclusive,
                                            std::optional<spot_id_t> spot_id,
                                            std::string stable_type,
                                            std::optional<std::string> mesh_name,
                                            std::optional<message_t> request,
                                            std::chrono::milliseconds timeout)
{
    const auto cancellation = detail::current_wait_owner ();
    if (const auto admission = mesh_node_host_service_detail::creation_admission_failure (
          _status_access ? _status_access->runtime_state () : framework_runtime_state_t::stopped))
        co_return result_t<spot_create_result_t>::failure (
          *admission, "User Spot creation is unavailable in the current host state");
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    const auto operation_deadline = std::chrono::system_clock::now () + timeout;
    if (!_location_store)
        co_return result_t<spot_create_result_t>::failure (
          framework_error_kind_t::not_configured, "User Spot creation requires a Location Store");
    if (stable_type.empty ())
        co_return result_t<spot_create_result_t>::failure (
          framework_error_kind_t::not_configured, "User Spot creation requires a stable type");
    auto selected = select_object_mesh (mesh_name);
    if (!selected)
        co_return result_t<spot_create_result_t>::failure (selected.error_kind (),
                                                           selected.error ()->what ());
    const auto source = selected.value ();
    const auto native = source->pin_creation_node ();
    if (!native)
        co_return result_t<spot_create_result_t>::failure (framework_error_kind_t::shutting_down,
                                                           "User Spot creation source is stopping");
    const auto source_status = native->status ();
    const auto selected_mesh = mesh_name.value_or (source->mesh_name ());
    if (!spot_id) {
        spot_id = detail::new_user_spot_id ();
    } else {
        try {
            detail::require_spot_id (*spot_id);
        }
        catch (const std::invalid_argument &error) {
            co_return result_t<spot_create_result_t>::failure (
              framework_error_kind_t::not_configured, error.what ());
        }
        if (!exclusive && detail::is_framework_entry_spot_id (*spot_id)) {
            co_return result_t<spot_create_result_t>::failure (
              framework_error_kind_t::not_configured,
              "caller-provided SpotId uses the reserved Entry Spot format");
        }
    }

    std::vector<std::uint8_t> request_body;
    std::string content_type;
    if (request) {
        const auto raw = detail::message_to_raw (*request, *_serializers);
        if (raw.bytes ().size () > protocol::kMaxCreationRequestPayloadBytes)
            co_return result_t<spot_create_result_t>::failure (
              framework_error_kind_t::invalid_operation,
              "User Spot creation request exceeds 1 MiB");
        request_body = raw.to_bytes ();
        content_type = request->content_type (*_serializers);
    }
    if (content_type.empty ())
        content_type = std::string (messaging::envelope_codec_t::default_content_type);

    // 05-host-relocation-flow §7: check local host relocation/shutdown admission AFTER
    // call-argument validation and BEFORE reading Location Store (even for existing objects
    // or remote placement). Relocating / Relocated -> Unavailable; Draining -> ShuttingDown.
    {
        std::optional<framework_error_kind_t> denied;
        for (const auto &registration : _registrations) {
            if (!registration || !registration->spot_state)
                continue;
            const auto error = registration->spot_state->host_relocation_admission_rejection ();
            if (error == framework_error_kind_t::shutting_down) {
                denied = error;
                break;
            }
            if (error)
                denied = error;
        }
        if (denied)
            co_return result_t<spot_create_result_t>::failure (
              *denied, *denied == framework_error_kind_t::unavailable
                         ? "Host is relocating and rejects User Spot creation"
                         : "Host is shutting down and rejects User Spot creation");
    }

    const protocol::wire_operation_id_t wire_op{source_status.lifecycle_generation (),
                                                protocol::next_operation_sequence ()};
    const creation_operation_identity_t operation{
      node_rid_t::from_string (source_status.routing_id ().to_string ()),
      source_status.lifecycle_generation (),
      {wire_op.high, wire_op.low}};
    const auto renew_timeout = _location_runtime
                                 ? _location_runtime->options ().owner_lease_renew_timeout
                                 : default_stored_terminal_renew_timeout;

    std::set<std::pair<std::string, std::uint64_t>> excluded_targets;
    live_location_reader_t authority_reader (*_location_store);
    const auto wire_deadline = static_cast<std::uint64_t> (
      std::chrono::duration_cast<std::chrono::milliseconds> (operation_deadline.time_since_epoch ())
        .count ());

    // Static coroutine with by-value inputs (CP.51).
    struct select_user_spot_target_t
    {
        static task_t<std::optional<mesh_node_descriptor_t>>
        run (mesh_node_host_service_t *self,
             std::string mesh,
             std::string type,
             std::shared_ptr<host::public_host_runtime_t> origin,
             std::chrono::steady_clock::time_point until,
             std::set<std::pair<std::string, std::uint64_t>> excluded,
             spot_id_t id,
             std::shared_ptr<bool> refresh_available)
        {
            const auto candidates = co_await placement_candidates (
              self->_services->get_required<live_location_reader_t> (), mesh,
              placement_object_kind_t::user_spot, type, origin, self->current_location_owner (),
              until,
              [&excluded] (const auto &candidate) {
                  return excluded.contains (
                    {candidate.rid.to_hex (), candidate.lifecycle_generation});
              },
              *refresh_available);
            if (candidates.empty ())
                co_return std::nullopt;
            co_return choose_placement_target (candidates, id);
        }
    };

    const auto decode_stored_outcome =
      [&] (const creation_terminal_record_t &stored,
           const mesh_node_descriptor_t &target) -> result_t<spot_create_result_t> {
        protocol::user_spot_create_header_t header;
        header.correlation = 0;
        header.spot_id = *spot_id;
        header.target_node_routing_id = target.rid.to_bytes ();
        header.target_node_generation = target.lifecycle_generation;
        const auto decoded = mesh_node_host_service_detail::decode_user_spot_creation_terminal (
          stored.terminal_envelope, header);
        if (!decoded)
            return result_t<spot_create_result_t>::failure (
              framework_error_kind_t::data_lost,
              "Stored User Spot creation terminal is unreadable");
        if (decoded->reply.header.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK)
            return result_t<spot_create_result_t>::failure (
              user_spot_terminal::map_user_spot_operation_failure (
                foundation::operation_terminal_t::completed, decoded->reply.header, true),
              "User Spot creation operation previously failed");
        std::optional<message_t> decoded_reply;
        if (decoded->application_reply)
            decoded_reply = message_t::from_raw (
              protocol::encode_service_payload_frame (*decoded->application_reply), _serializers);
        return result_t<spot_create_result_t>::success (
          {{spot_id_t (decoded->reply.spot_id), decoded->reply.object_generation, target.mesh_name,
            node_rid_t::from_string (target.rid.to_string ())},
           decoded->reply.result == protocol::pb::USER_SPOT_CREATE_RESULT_EXISTING
             ? spot_create_state_t::existing
           : decoded->reply.result == protocol::pb::USER_SPOT_CREATE_RESULT_CREATED
             ? spot_create_state_t::created
             : spot_create_state_t::rejected,
           std::move (decoded_reply)});
    };

    auto store_keepalive = std::make_shared<
      std::pair<std::shared_ptr<location_repository_t>, std::shared_ptr<location_store_t>>> (
      _location_store,
      _services && _services->get<location_store_t> ()
        ? detail::service_scope_access_t::resolve_shared<location_store_t> (*_services)
        : nullptr);
    const auto source_attempt =
      _location_runtime ? _location_runtime->begin_creation () : object_creation_t{};
    const bool source_accepted_open = !source_attempt.paused ();
    auto placement_refresh_available = std::make_shared<bool> (true);
    while (true) {
        if (std::chrono::steady_clock::now () >= deadline)
            co_return result_t<spot_create_result_t>::failure (
              framework_error_kind_t::deadline_exceeded,
              "Timed out waiting for User Spot authority");
        if (_stop.load ())
            co_return result_t<spot_create_result_t>::failure (
              framework_error_kind_t::shutting_down, "User Spot creation source is stopping");
        if (source_accepted_open && source_attempt.paused ()) {
            const auto opened = co_await await_result (source_attempt.await_open (deadline));
            if (!opened)
                co_return detail::propagate_failure<spot_create_result_t> (
                  opened, "User Spot creation source execution wait failed");
            if (!opened.value ())
                co_return result_t<spot_create_result_t>::failure (
                  framework_error_kind_t::unavailable,
                  "User Spot creation source is no longer active");
        }
        if (source_attempt.discarded ())
            co_return result_t<spot_create_result_t>::failure (
              framework_error_kind_t::unavailable, "User Spot creation source is no longer active");
        auto read_result = co_await await_within_deadline (
          _location_store->read_authority (spot_authority_key (*spot_id)), deadline,
          "User Spot creation deadline elapsed", store_keepalive);
        if (!read_result)
            co_return detail::propagate_failure<spot_create_result_t> (
              read_result, "User Spot authority lookup failed");
        auto &read = read_result.value ();
        if (_stop.load () || native->status ().state != host::node_status_t::state_t::serving)
            co_return result_t<spot_create_result_t>::failure (
              framework_error_kind_t::shutting_down, "User Spot creation source is stopping");
        if (auto *current = std::get_if<authority_snapshot_t> (&read)) {
            if (exclusive)
                co_return result_t<spot_create_result_t>::failure (
                  framework_error_kind_t::already_exists,
                  "Framework-generated User SpotId already has an authority claim");
            if (current->allocation.object_kind != placement_object_kind_t::user_spot
                || current->allocation.stable_type != stable_type)
                co_return result_t<spot_create_result_t>::failure (
                  framework_error_kind_t::type_mismatch, "User Spot stable type does not match");
            const bool reservation_pending =
              current->allocation.state == placement_allocation_state_t::reserved
              && current->pending_creation;
            bool owner_unavailable = false;
            if (!reservation_pending) {
                const auto owner_available_result = co_await await_within_deadline (
                  authority_reader.owner_available (current->owner), deadline,
                  "User Spot creation deadline elapsed", store_keepalive);
                if (!owner_available_result)
                    co_return detail::propagate_failure<spot_create_result_t> (
                      owner_available_result, "User Spot owner lease lookup failed");
                owner_unavailable = !owner_available_result.value ();
            }
            if (reservation_pending || owner_unavailable) {
                object_reserve_request_t release_request;
                release_request.key = {placement_object_kind_t::user_spot, *spot_id};
                release_request.intent.stable_type = stable_type;
                release_request.operation_deadline = operation_deadline;
                const auto released_result = co_await await_within_deadline (
                  _location_store->release_ended_reservation (
                    spot_authority_key (*spot_id), current->store_version, {}, release_request),
                  deadline, "User Spot creation deadline elapsed", store_keepalive);
                if (!released_result)
                    co_return detail::propagate_failure<spot_create_result_t> (
                      released_result, "User Spot ended reservation release failed");
                if (released_result.value ())
                    continue;
                auto after_release_result = co_await await_within_deadline (
                  _location_store->read_authority (spot_authority_key (*spot_id)), deadline,
                  "User Spot creation deadline elapsed", store_keepalive);
                if (!after_release_result)
                    co_return detail::propagate_failure<spot_create_result_t> (
                      after_release_result, "User Spot authority re-read failed");
                const auto *same =
                  std::get_if<authority_snapshot_t> (&after_release_result.value ());
                if (!same || same->store_version != current->store_version)
                    continue;
                // Pitfall +C: surface Unavailable cleanly for dead owner without tight-looping.
                const auto same_owner_result = co_await await_within_deadline (
                  authority_reader.owner_available (same->owner), deadline,
                  "User Spot creation deadline elapsed", store_keepalive);
                if (!same_owner_result)
                    co_return detail::propagate_failure<spot_create_result_t> (
                      same_owner_result, "User Spot owner lease re-read failed");
                if (!same_owner_result.value ())
                    co_return result_t<spot_create_result_t>::failure (
                      framework_error_kind_t::unavailable,
                      "User Spot authority cannot be released after its owner ended");
            }
            const auto authority = decode_direct_user_spot_authority_payload (current->payload);
            if (current->allocation.state == placement_allocation_state_t::active && authority
                && authority->state == user_spot_authority_state_t::ready)
                co_return result_t<spot_create_result_t>::success (
                  {spot_ref_t{*spot_id, current->object_generation,
                              current->allocation.target.mesh_name,
                              current->allocation.target.node_rid},
                   spot_create_state_t::existing, std::nullopt});
            if (!(current->allocation.state == placement_allocation_state_t::reserved
                  && current->pending_creation)
                && !(current->allocation.state == placement_allocation_state_t::active && authority
                     && authority->state == user_spot_authority_state_t::closing))
                co_return result_t<spot_create_result_t>::failure (
                  framework_error_kind_t::unavailable, "User Spot creation authority changed");
            co_await detail::delay (
              _services->get_required<detail::delay_owner_t> (),
              std::min (creation_authority_poll_interval,
                        std::chrono::duration_cast<std::chrono::milliseconds> (
                          deadline - std::chrono::steady_clock::now ())));
            continue;
        }

        // Source does NOT reserve (§7): choose candidate and send cmd 47 directly with frame 2.
        const auto placement_target = co_await select_user_spot_target_t::run (
          this, selected_mesh, stable_type, native, deadline, excluded_targets, *spot_id,
          placement_refresh_available);
        if (_stop.load () || native->status ().state != host::node_status_t::state_t::serving)
            co_return result_t<spot_create_result_t>::failure (
              framework_error_kind_t::shutting_down, "User Spot creation source is stopping");
        if (!placement_target) {
            auto raced = co_await await_within_deadline (
              _location_store->read_authority (spot_authority_key (*spot_id)), deadline,
              "User Spot creation deadline elapsed", store_keepalive);
            if (!raced) {
                if (raced.error_kind () == framework_error_kind_t::deadline_exceeded)
                    co_return result_t<spot_create_result_t>::failure (
                      framework_error_kind_t::unavailable, "No eligible User Spot target is ready");
                co_return detail::propagate_failure<spot_create_result_t> (
                  raced, "User Spot authority lookup failed");
            }
            if (!std::holds_alternative<authority_missing_t> (raced.value ()))
                continue;
            co_return result_t<spot_create_result_t>::failure (
              framework_error_kind_t::unavailable, "No eligible User Spot target is ready");
        }
        const auto &target = *placement_target;
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
          deadline - std::chrono::steady_clock::now ());
        if (remaining <= std::chrono::milliseconds::zero ())
            co_return result_t<spot_create_result_t>::failure (
              framework_error_kind_t::deadline_exceeded, "User Spot creation deadline elapsed");

        protocol::user_spot_create_header_t command{
          0,
          wire_op,
          source_status.routing_id ().to_bytes (),
          source_status.lifecycle_generation (),
          *spot_id,
          stable_type,
          wire_deadline,
          target.rid.to_bytes (),
          target.lifecycle_generation,
          {std::string (protocol::kCreationRequestPacketName), content_type}};

        struct create_wire_outcome_t
        {
            bool not_submitted = false;
            foundation::operation_terminal_t terminal =
              foundation::operation_terminal_t::transport_failed;
            result_t<protocol::user_spot_create_reply_t> reply =
              result_t<protocol::user_spot_create_reply_t>::failure (
                framework_error_kind_t::unavailable, "User Spot creation did not complete");
            std::optional<protocol::application_payload_t> application_reply;
        };
        auto completion = std::make_shared<task_completion_source_t<create_wire_outcome_t>> ();
        auto output = completion->task ();
        auto on_complete =
          [completion] (foundation::operation_terminal_t terminal,
                        result_t<protocol::user_spot_create_reply_t> outcome,
                        std::optional<protocol::application_payload_t> application_reply) {
              completion->complete (result_t<create_wire_outcome_t>::success (
                {false, terminal, std::move (outcome), std::move (application_reply)}));
          };
        try {
            auto accepted = native->create_user_spot_remote (target.rid, std::move (command),
                                                             request_body, remaining, on_complete);
            detail::observe_task_completion (
              accepted, [completion] (const result_t<bool> &result) mutable {
                  if (result && result.value ())
                      return;
                  // Only an explicit false confirms the request was never submitted.
                  completion->complete (result_t<create_wire_outcome_t>::success (
                    {result && !result.value (), foundation::operation_terminal_t::transport_failed,
                     result_t<protocol::user_spot_create_reply_t>::failure (
                       result ? framework_error_kind_t::rejected : detail::failure_kind (result),
                       result && !result.value ()
                         ? "User Spot create operation was not admitted"
                         : (result.error () ? result.error ()->what ()
                                            : "User Spot create submission failed")),
                     std::nullopt}));
              });
        }
        catch (const framework_exception_t &error) {
            completion->complete (result_t<create_wire_outcome_t>::success (
              {false, foundation::operation_terminal_t::transport_failed,
               detail::result_access_t::failure<protocol::user_spot_create_reply_t> (error),
               std::nullopt}));
        }
        catch (const std::exception &error) {
            completion->complete (result_t<create_wire_outcome_t>::success (
              {false, foundation::operation_terminal_t::transport_failed,
               result_t<protocol::user_spot_create_reply_t>::failure (
                 framework_error_kind_t::internal_failure, error.what ()),
               std::nullopt}));
        }

        // Pitfall #9: local & remote callers both honor caller deadline while target
        // settlement continues independently in the background.
        const auto waited = co_await observe_until (std::move (output), deadline);
        bool lost_answer = false;
        result_t<spot_create_result_t> fallback = result_t<spot_create_result_t>::failure (
          framework_error_kind_t::unavailable, "User Spot creation did not complete");
        if (!waited) {
            lost_answer = true;
            fallback = detail::propagate_failure<spot_create_result_t> (
              waited, "User Spot creation wait interrupted");
        } else {
            const auto &outcome = waited.value ();
            if (outcome.not_submitted
                || outcome.terminal == foundation::operation_terminal_t::route_unavailable) {
                // Request was never submitted to transport: safe to exclude and retry.
                excluded_targets.emplace (target.rid.to_hex (), target.lifecycle_generation);
                continue;
            }
            if (!outcome.reply) {
                if (outcome.terminal == foundation::operation_terminal_t::completed) {
                    try {
                        std::rethrow_exception (outcome.reply.exception ());
                    }
                    catch (const target_outcome_unconfirmed_exception_t &) {
                        // Resolve the submitted operation from its stored terminal below (§7).
                    }
                    catch (...) {
                        co_return detail::propagate_failure<spot_create_result_t> (
                          outcome.reply, "User Spot creation failed");
                    }
                }
                lost_answer = true;
                fallback = detail::propagate_failure<spot_create_result_t> (
                  outcome.reply, "User Spot creation failed");
            } else {
                const auto &reply = outcome.reply.value ();
                if (outcome.terminal == foundation::operation_terminal_t::completed
                    && reply.header.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK) {
                    if (placement_refusal (reply.header.failure_code)
                        == placement_refusal_t::exclude_run) {
                        // Target confirmed no reservation in Store: exclude host run.
                        excluded_targets.emplace (target.rid.to_hex (),
                                                  target.lifecycle_generation);
                        continue;
                    }
                    if (placement_refusal (reply.header.failure_code)
                        == placement_refusal_t::refresh_authority) {
                        if (exclusive)
                            co_return result_t<spot_create_result_t>::failure (
                              framework_error_kind_t::already_exists,
                              "Framework-generated User SpotId already has an authority claim");
                        // Authority changed: re-read authority without excluding candidate.
                        continue;
                    }
                    const auto mapped_kind = user_spot_terminal::map_user_spot_operation_failure (
                      outcome.terminal, reply.header, true);
                    co_return result_t<spot_create_result_t>::failure (
                      mapped_kind,
                      "Remote User Spot creation failed (kind="
                        + std::to_string (static_cast<int> (mapped_kind)) + ", operationTerminal="
                        + std::to_string (static_cast<int> (outcome.terminal))
                        + ", terminalResult=" + std::to_string (reply.header.terminal_result)
                        + ", failureCode=" + std::to_string (reply.header.failure_code) + ")");
                }
                if (outcome.terminal != foundation::operation_terminal_t::completed) {
                    lost_answer = true;
                    const auto mapped_kind = user_spot_terminal::map_user_spot_operation_failure (
                      outcome.terminal, reply.header, true);
                    fallback = result_t<spot_create_result_t>::failure (
                      mapped_kind, "Remote User Spot creation transport did not complete");
                } else {
                    std::optional<message_t> decoded_reply;
                    if (outcome.application_reply)
                        decoded_reply = message_t::from_raw (
                          protocol::encode_service_payload_frame (*outcome.application_reply),
                          _serializers);
                    co_return result_t<spot_create_result_t>::success (
                      {{spot_id_t (reply.spot_id), reply.object_generation, target.mesh_name,
                        node_rid_t::from_string (target.rid.to_string ())},
                       reply.result == protocol::pb::USER_SPOT_CREATE_RESULT_EXISTING
                         ? spot_create_state_t::existing
                       : reply.result == protocol::pb::USER_SPOT_CREATE_RESULT_CREATED
                         ? spot_create_state_t::created
                         : spot_create_state_t::rejected,
                       std::move (decoded_reply)});
                }
            }
        }

        if (lost_answer) {
            // Location Runtime §7 (PR #1229): single stored-result read after lost answer.
            const auto lookup = co_await read_stored_creation_terminal_once (
              {[store = _location_store] (const creation_operation_identity_t &op) {
                   return store->read_creation_terminal (op);
               },
               operation, deadline, renew_timeout, cancellation});
            if (lookup.status == stored_terminal_status_t::data_lost)
                co_return result_t<spot_create_result_t>::failure (
                  framework_error_kind_t::data_lost, lookup.error_message);
            if (lookup.status == stored_terminal_status_t::deadline_exceeded)
                co_return result_t<spot_create_result_t>::failure (
                  framework_error_kind_t::deadline_exceeded, "User Spot creation deadline elapsed");
            if (lookup.status == stored_terminal_status_t::cancelled)
                co_return result_t<spot_create_result_t>::failure (
                  framework_error_kind_t::shutting_down, "User Spot creation was cancelled");
            if (lookup.status == stored_terminal_status_t::found && lookup.terminal)
                co_return decode_stored_outcome (*lookup.terminal, target);
            co_return fallback;
        }
    }
}

task_t<std::optional<spot_ref_t>> mesh_node_host_service_t::find_user_spot (spot_id_t spot_id)
{
    if (!_location_store)
        co_return result_t<std::optional<spot_ref_t>>::failure (
          framework_error_kind_t::not_configured, "Spot manager requires a Location Store");
    const auto read = co_await _location_store->read_authority (spot_authority_key (spot_id));
    const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
    if (!snapshot || snapshot->allocation.object_kind != placement_object_kind_t::user_spot
        || snapshot->allocation.state != placement_allocation_state_t::active)
        co_return result_t<std::optional<spot_ref_t>>::success (std::nullopt);
    co_return result_t<std::optional<spot_ref_t>>::success (
      spot_ref_t{std::move (spot_id), snapshot->object_generation,
                 snapshot->allocation.target.mesh_name, snapshot->allocation.target.node_rid});
}

task_t<bool>
mesh_node_host_service_t::close_user_spot (std::shared_ptr<detail::mesh_node_runtime_t>,
                                           spot_ref_t spot,
                                           std::chrono::steady_clock::time_point deadline,
                                           std::uint64_t wire_deadline)
{
    if (!_location_store)
        co_return result_t<bool>::failure (framework_error_kind_t::not_configured,
                                           "Spot manager requires a Location Store");
    const auto source_node = std::find_if (_nodes.begin (), _nodes.end (), [&] (const auto &node) {
        return node && node->mesh_name () == spot.mesh_name ();
    });
    if (source_node == _nodes.end ())
        co_return result_t<bool>::failure (framework_error_kind_t::not_found,
                                           "The SpotRef Mesh is not registered in this process");
    const auto source = *source_node;
    const auto read =
      co_await _location_store->read_authority (spot_authority_key (spot.spot_id ()));
    const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
    if (!snapshot)
        co_return result_t<bool>::success (false);
    const auto source_status = source->native_node ().status ();
    protocol::user_spot_close_header_t command{
      0,
      {source_status.lifecycle_generation (), protocol::next_operation_sequence ()},
      source_status.routing_id ().to_bytes (),
      source_status.lifecycle_generation (),
      {spot.spot_id (), spot.object_generation (),
       zlink::routing_id_t::from (std::string (snapshot->allocation.target.node_rid.value ()))
         .to_bytes (),
       snapshot->allocation.target.node_lifecycle_generation, snapshot->authority_owner_generation,
       snapshot->store_version},
      wire_deadline};
    auto completion = std::make_shared<task_completion_source_t<bool>> ();
    auto output = completion->task ();
    auto accepted = source->native_node ().close_user_spot_remote (
      zlink::routing_id_t::from (std::string (snapshot->allocation.target.node_rid.value ())),
      std::move (command), deadline,
      [completion] (foundation::operation_terminal_t terminal,
                    protocol::user_spot_close_reply_t reply) {
          if (terminal != foundation::operation_terminal_t::completed
              || reply.header.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK) {
              completion->complete (result_t<bool>::failure (
                user_spot_terminal::map_user_spot_operation_failure (terminal, reply.header, false),
                "Remote User Spot close failed"));
              return;
          }
          completion->complete (result_t<bool>::success (reply.closed));
      });
    detail::observe_task_completion (accepted, [completion] (const result_t<bool> &result) mutable {
        if (result && result.value ())
            return;
        completion->complete (result_t<bool>::failure (
          result ? framework_error_kind_t::rejected : detail::failure_kind (result),
          result && !result.value ()
            ? "User Spot close operation was not admitted"
            : (result.error () ? result.error ()->what () : "User Spot close submission failed")));
    });
    co_return co_await output;
}

} // namespace zlink::framework::runtime
