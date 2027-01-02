/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/stateful/raw_stateful_dispatch.hpp"

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/streams/stream_header_codec.hpp"

#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "service_wire_validator.generated.hpp"

#include <algorithm>
#include <cstring>
#include <iterator>
#include <limits>
#include <tuple>
#include <utility>

namespace zlink::framework::runtime::stateful
{

protocol::frozen_application_record_t accepted_actor_record (
  const protocol::actor_message_header_t &header,
  protocol::request_source_fence_t source,
  protocol::application_payload_t application,
  bool request,
  std::optional<std::chrono::steady_clock::time_point> received_request_deadline)
{
    protocol::frozen_application_record_t record;
    record.kind = request ? protocol::frozen_record_kind_t::actor_request
                          : protocol::frozen_record_kind_t::actor_send;
    record.source = std::move (source);
    if (header.bound_session_source) {
        record.source_kind = protocol::frozen_source_kind_t::bound_session;
        record.source_actor =
          std::make_pair (header.target.actor_id, header.target.object_generation);
        record.source_session_routing_id = header.bound_session_source->session_routing_id;
        record.source_binding_generation = header.bound_session_source->binding_generation;
        record.source_session_sequence = header.bound_session_source->session_sequence;
    } else {
        record.source_kind = header.source_actor ? protocol::frozen_source_kind_t::actor
                                                 : protocol::frozen_source_kind_t::node;
        record.source_actor = header.source_actor;
    }
    record.message_follow_hop_count = header.message_follow_hop_count;
    record.operation = header.operation;
    record.operation_kind = request ? service::v1::MESH_OPERATION_KIND_ACTOR_REQUEST
                                    : service::v1::MESH_OPERATION_KIND_UNSPECIFIED;
    record.reply_route_id = header.correlation;
    record.deadline_unix_ms = request ? header.deadline_unix_ms : std::nullopt;
    record.received_request_deadline = request ? received_request_deadline : std::nullopt;
    record.body = protocol::frozen_actor_application_body_t{header.target, std::move (application)};
    return record;
}
protocol::frozen_application_record_t
accepted_spot_record (const protocol::spot_message_header_t &header,
                      protocol::request_source_fence_t source,
                      protocol::application_payload_t application,
                      bool request)
{
    protocol::frozen_application_record_t record;
    record.kind = request ? protocol::frozen_record_kind_t::spot_request
                          : protocol::frozen_record_kind_t::spot_send;
    record.source = std::move (source);
    record.source_kind = header.source_spot_id.empty () ? protocol::frozen_source_kind_t::node
                                                        : protocol::frozen_source_kind_t::spot;
    if (!header.source_spot_id.empty ())
        record.source_spot_id = header.source_spot_id;
    record.message_follow_hop_count = header.message_follow_hop_count;
    record.operation = header.operation;
    record.operation_kind = request ? service::v1::MESH_OPERATION_KIND_SPOT_REQUEST
                                    : service::v1::MESH_OPERATION_KIND_UNSPECIFIED;
    record.reply_route_id = header.correlation;
    record.body = protocol::frozen_spot_application_body_t{
      header.target, header.target.owner_lease_generation, std::move (application)};
    return record;
}

namespace
{

using authority_result_t = std::pair<stateful_error_t, std::optional<accepted_record_authority_t>>;


class mailbox_claim_release_guard_t final
{
  public:
    explicit mailbox_claim_release_guard_t (accepted_mailbox_reservation_t claim) :
        _claim (std::move (claim))
    {
    }

    ~mailbox_claim_release_guard_t () noexcept
    {
        if (_claim)
            _claim ();
    }

    mailbox_claim_release_guard_t (const mailbox_claim_release_guard_t &) = delete;
    mailbox_claim_release_guard_t &operator= (const mailbox_claim_release_guard_t &) = delete;

    void dismiss () noexcept { _claim = {}; }

  private:
    accepted_mailbox_reservation_t _claim;
};

class application_claim_release_guard_t final
{
  public:
    explicit application_claim_release_guard_t (
      const std::function<stateful_error_t ()> &release) noexcept :
        _release (&release)
    {
    }
    ~application_claim_release_guard_t () noexcept
    {
        if (_release)
            (void) release ();
    }
    application_claim_release_guard_t (const application_claim_release_guard_t &) = delete;
    application_claim_release_guard_t &
    operator= (const application_claim_release_guard_t &) = delete;

    stateful_error_t release ()
    {
        const auto callback = std::exchange (_release, nullptr);
        return callback ? (*callback) () : stateful_error_t::none;
    }

  private:
    const std::function<stateful_error_t ()> *_release;
};

void reply_failure_then_release_claim (mesh::raw_mesh_node_owner_t &transport,
                                       mesh::service_mailbox_record_t request,
                                       std::uint32_t terminal_result,
                                       std::uint32_t failure_code,
                                       accepted_mailbox_reservation_t claim)
{
    mailbox_claim_release_guard_t release (std::move (claim));
    try {
        (void) transport.reply_failure (request, terminal_result, failure_code);
    }
    catch (...) {
    }
}

void invoke_relocated_failure_then_release_claim (
  const raw_stateful_dispatch_t::relocated_failure_t &failure_callback,
  std::uint32_t terminal_result,
  std::uint32_t failure_code,
  accepted_mailbox_reservation_t claim)
{
    mailbox_claim_release_guard_t release (std::move (claim));
    try {
        (void) failure_callback (terminal_result, failure_code);
    }
    catch (...) {
    }
}

bool nonzero (const protocol::wire_operation_id_t &value) noexcept
{
    return value.high != 0 || value.low != 0;
}

bool nonzero (const protocol::relocation_id_t &value) noexcept
{
    return value.high != 0 || value.low != 0;
}

bool valid_source (const protocol::request_source_fence_t &value) noexcept
{
    return !value.owner_id.empty () && value.lease_generation != 0
           && !value.node_routing_id.empty () && value.node_generation != 0;
}

bool valid_coordinator (const protocol::relocation_coordinator_fence_t &value) noexcept
{
    return !value.owner_id.empty () && value.lease_generation != 0
           && !value.node_routing_id.empty () && value.node_generation != 0
           && !value.expected_authority_store_version.empty ();
}

bool valid_relocation_object (const protocol::relocation_object_t &value) noexcept
{
    if (value.object_id.empty () || value.object_generation == 0)
        return false;
    switch (value.kind) {
        case protocol::relocation_object_kind_t::actor:
        case protocol::relocation_object_kind_t::user_spot:
            return value.expected_authority_owner_generation != 0;
        case protocol::relocation_object_kind_t::instance_spot:
            return !value.stable_type.empty ();
    }
    return false;
}

std::size_t retained_bytes (const raw_relocation_terminal_target_registration_t &registration)
{
    auto total = registration.request_source.owner_id.size ()
                 + registration.request_source.node_routing_id.size ();
    return total
           + protocol::reply_relay_wire_size (
             registration.relay,
             registration.application_reply ? &*registration.application_reply : nullptr);
}

}

bool frozen_matches_relocation_participant (const service::v1::FrozenRecord &frozen,
                                            const protocol::relocation_object_t &participant)
{
    using kind_t = protocol::relocation_object_kind_t;
    using body_t = service::v1::FrozenRecordBody;
    const auto matches = [&] (std::string_view id, std::uint64_t generation,
                              std::uint64_t authority_generation) {
        return id == participant.object_id && generation == participant.object_generation
               && authority_generation == participant.expected_authority_owner_generation;
    };
    const auto matches_spot = [&] (const service::v1::SpotRouteFence &spot) {
        return participant.kind != kind_t::actor
               && matches (spot.spot_id (), spot.spot_object_generation (),
                           spot.expected_authority_owner_generation ());
    };
    const auto matches_actor = [&] (const service::v1::ActorRouteFence &actor) {
        return participant.kind == kind_t::actor
               && matches (actor.actor_id (), actor.actor_object_generation (),
                           actor.expected_authority_owner_generation ());
    };
    const auto &body = frozen.body ();
    switch (body.selected_case_case ()) {
        case body_t::kCase5:
            return matches_spot (body.case_5 ().target_spot ());
        case body_t::kCase6:
            return matches_spot (body.case_6 ().target_spot ());
        case body_t::kCase7:
            // A publish names no target: the participant that carries it is the target. Only a
            // User Spot subscribes (01-spot-model).
            return participant.kind == kind_t::user_spot;
        case body_t::kCase9:
            return matches_actor (body.case_9 ().target_actor ());
        case body_t::kCase10:
            return matches_actor (body.case_10 ().target_actor ());
        case body_t::kCase14: {
            const auto &route = body.case_14 ().route ();
            const auto &spot = route.case_1 ();
            const auto &authority = spot.authority ();
            return participant.kind == kind_t::instance_spot && route.has_case_1 ()
                   && authority.authority_owner_generation () != 0
                   && matches (spot.target_spot_id (), authority.object_generation (),
                               authority.authority_owner_generation ());
        }
        default:
            return false;
    }
}

namespace
{
accepted_record_authority_resolver_t
make_store_authority_resolver (std::shared_ptr<live_location_reader_t> reader)
{
    struct resolve_store_authority_t
    {
        static task_t<std::optional<accepted_record_authority_t>>
        run (std::decay_t<decltype (reader)> reader, accepted_record_authority_query_t query)
        {
            try {
                std::uint64_t target_lease = 0;
                {
                    const auto authority =
                      co_await reader->read_authority (query.target.kind == object_kind_t::actor
                                                         ? actor_authority_key (query.target.key)
                                                         : spot_authority_key (query.target.key));
                    const auto *snapshot = std::get_if<authority_snapshot_t> (&authority);
                    const auto target_rid = node_rid_t::from_string (
                      zlink::routing_id_t::from (query.target_node_routing_id).to_string ());
                    // A Spot wire address covers both User and Instance Spots. The
                    // native facade is a mailbox owner; Store owns the placement kind.
                    const bool matches_kind =
                      snapshot
                      && (query.target.kind == object_kind_t::actor
                            ? snapshot->allocation.object_kind == placement_object_kind_t::actor
                            : snapshot->allocation.object_kind == placement_object_kind_t::user_spot
                                || snapshot->allocation.object_kind
                                     == placement_object_kind_t::instance_spot);
                    if (!matches_kind
                        || snapshot->object_generation != query.target.object_generation
                        || (query.target.kind == object_kind_t::actor
                            && snapshot->authority_owner_generation
                                 != query.target.authority_owner_generation)
                        || ((query.target.kind != object_kind_t::actor
                             || snapshot->object_generation == query.requested_object_generation)
                            && snapshot->authority_owner_generation
                                 != query.requested_authority_owner_generation)
                        || snapshot->allocation.target.mesh_name != query.target.mesh_name
                        || snapshot->allocation.target.node_rid.value () != target_rid.value ()
                        || snapshot->allocation.target.node_lifecycle_generation
                             != query.target_node_generation) {
                        co_return std::nullopt;
                    }

                    target_lease = static_cast<std::uint64_t> (
                      snapshot->allocation.target.owner.lease_generation);
                    if (query.disconnect_notification) {
                        const auto &owner = snapshot->allocation.target.owner;
                        if (owner.owner_id.empty () || owner.lease_generation <= 0)
                            co_return std::nullopt;
                        co_return accepted_record_authority_t{{owner.owner_id, target_lease,
                                                               query.target_node_routing_id,
                                                               query.target_node_generation},
                                                              target_lease};
                    }
                }
                const auto cached = reader->cached_request_source (query.target.mesh_name,
                                                                   query.source_node_routing_id,
                                                                   query.source_node_generation);
                std::shared_ptr<const mesh_node_descriptor_t> source;
                if (cached)
                    source = *cached;
                else
                    source = co_await reader->request_source (query.target.mesh_name,
                                                              query.source_node_routing_id,
                                                              query.source_node_generation);
                if (!source)
                    co_return std::nullopt;
                co_return accepted_record_authority_t{
                  {source->owner_id, static_cast<std::uint64_t> (source->lease_generation),
                   query.source_node_routing_id, query.source_node_generation},
                  target_lease};
            }
            catch (const framework_exception_t &error) {
                if (error.kind () == framework_error_kind_t::data_lost
                    || error.kind () == framework_error_kind_t::shutting_down)
                    throw;
            }
            catch (...) {
                // Other Store failures leave the authority unresolved.
            }
            co_return std::nullopt;
        }
    };
    return [reader] (const accepted_record_authority_query_t &query)
             -> task_t<std::optional<accepted_record_authority_t>> {
        return resolve_store_authority_t::run (reader, query);
    };
}
} // namespace

accepted_record_authority_resolver_t
make_location_store_authority_resolver (location_repository_t &store)
{
    return make_store_authority_resolver (std::make_shared<live_location_reader_t> (store));
}

accepted_record_authority_resolver_t
make_location_store_authority_resolver (live_location_reader_t &reader)
{
    return make_store_authority_resolver (
      std::shared_ptr<live_location_reader_t> (&reader, [] (live_location_reader_t *) noexcept {}));
}

raw_stateful_dispatch_t::raw_stateful_dispatch_t (
  stateful_object_runtime_t &objects,
  mesh::raw_mesh_node_owner_t &transport,
  accepted_record_authority_resolver_t authority_resolver) :
    _objects (&objects),
    _transport (&transport),
    _authority_resolver (std::move (authority_resolver))
{
}

template <class Take>
auto raw_stateful_dispatch_t::admit_accepted_ingress (turn_record_t &turn,
                                                      pending_delivery_t &pending,
                                                      Take &take,
                                                      stateful_error_t collision_error,
                                                      ingress_admission_t &admission)
{
    admission.trace_admitted = detail::message_flow_tracer_t (_transport->dispatch_options ())
                                 .enabled_for (message_flow_outcome_t::admitted);
    if (admission.trace_admitted && turn.frozen_record) {
        const auto &saved = *turn.frozen_record;
        if (const auto *descriptor = protocol::saved_application_descriptor (saved.record))
            pending.frozen.application = protocol::application_payload_t::from_service_frame (
              descriptor->packet_name (), descriptor->content_type (), saved.payload.copy ());
    }
    // The state lane places the turn in the same turn that takes its original, so a cut
    // of the owner's seal is wholly before or after both (relocation flow §4.2).
    return [this, &turn, &pending, &take, &admission, collision_error] (
             const relocation_seal_binding_t *binding, const object_ref_t &accepted_owner) {
        stateful_object_runtime_t::admitted_turn_t admitted;
        if (!take (binding, pending, admitted.after_cut)) {
            admitted.error = stateful_error_t::not_found;
            return admitted;
        }
        pending.owner = accepted_owner;
        admitted.error =
          register_accepted_ingress (accepted_owner, turn, pending, collision_error, admission);
        if (admitted.error == stateful_error_t::none)
            admitted.turn = std::move (turn);
        return admitted;
    };
}

namespace
{
void describe_accepted_application (message_flow_event_t &event,
                                    const protocol::application_payload_t &application,
                                    bool actor,
                                    bool request,
                                    const detail::message_flow_tracer_t &tracer)
{
    event.packet_name = application.packet_name ();
    event.flow_id = application.flow_id;
    event.flow_origin = application.flow_origin;
    if (application.packet_name () == protocol::framework_multipart_packet_name_text ()
        && application.content_type () == protocol::framework_multipart_content_type_text ()) {
        const messaging::message_parts_t parts (protocol::decode_application_parts (application));
        if (parts.size () != 0) {
            const auto header =
              actor
                ? detail::decode_actor_packet_header (parts,
                                                      request
                                                        ? detail::stream_message_kind_t::request
                                                        : detail::stream_message_kind_t::send,
                                                      tracer.capture_enabled ())
                : messaging::envelope_codec_t{}.decode_header (parts[0], tracer.capture_enabled ());
            if (header) {
                event.packet_name = header.value ().message_name;
                event.channel_name = header.value ().channel_name;
                if (!header.value ().correlation_id.empty ())
                    event.correlation_id = header.value ().correlation_id;
                event.flow_id = header.value ().flow_id;
                event.flow_origin = header.value ().flow_origin;
            }
        }
    }
}
void trace_discarded_actor_turn (const dispatch_options_t &options,
                                 const object_ref_t &owner,
                                 turn_record_t &discarded)
{
    detail::message_flow_tracer_t tracer (options);
    tracer.trace (message_flow_outcome_t::dropped, [&] {
        message_flow_event_t event{message_flow_outcome_t::dropped,
                                   dispatch_error_surface_t::spot_actor,
                                   dispatch_message_kind_t::actor_send,
                                   {}};
        event.actor_id = owner.key;
        event.reason = message_flow_reason_t::stale_target;
        with_accepted_application (discarded, [&] (auto, const auto &application) {
            describe_accepted_application (event, application, true, false, tracer);
        });
        return event;
    });
}
} // namespace

template <class Take>
task_t<stateful_error_t> raw_stateful_dispatch_t::commit_accepted_ingress (
  const object_ref_t &owner,
  turn_record_t turn,
  pending_delivery_t pending,
  Take take,
  stateful_error_t collision_error,
  ingress_admission_t &admission,
  const committed_target_ingress_t *committed_target,
  object_ref_t *accepted_owner_out)
{
    const auto &fallback_owner = committed_target ? committed_target->target : owner;
    if (committed_target)
        pending.owner = fallback_owner;
    stateful_object_runtime_t::enqueue_outcome_t outcome;
    try {
        outcome = co_await _objects->enqueue_admitted (
          owner, admit_accepted_ingress (turn, pending, take, collision_error, admission), false,
          committed_target);
    }
    catch (...) {
        outcome.error = stateful_error_t::backpressured;
    }
    const auto resolved_owner =
      outcome.error == stateful_error_t::none && !outcome.owner.key.empty () ? outcome.owner
                                                                             : fallback_owner;
    if (outcome.error == stateful_error_t::unavailable && owner.kind == object_kind_t::actor
        && !admission.registered && !pending.request)
        trace_discarded_actor_turn (_transport->dispatch_options (), owner, turn);
    const auto finished = finish_accepted_ingress (resolved_owner, std::move (outcome), admission);
    if (finished == stateful_error_t::none && accepted_owner_out)
        *accepted_owner_out = resolved_owner;
    co_return finished;
}

stateful_error_t
raw_stateful_dispatch_t::register_accepted_ingress (const object_ref_t &owner,
                                                    turn_record_t &turn,
                                                    pending_delivery_t &pending,
                                                    stateful_error_t collision_error,
                                                    ingress_admission_t &admission) noexcept
{
    const auto reject = [&] (stateful_error_t error) {
        admission.rejected.emplace (std::move (pending));
        return error;
    };
    const auto owner_key = delivery_key (owner, 0);
    std::lock_guard lock (_mutex);
    const auto discarding = _discarding_owners.find (owner_key);
    if (discarding != _discarding_owners.end () && discarding->second == owner)
        return reject (collision_error);

    std::map<std::pair<object_kind_t, std::string>, std::uint64_t>::iterator next_sequence;
    try {
        const auto inserted =
          _next_sequence.try_emplace ({owner.kind, owner.key}, std::uint64_t{1});
        next_sequence = inserted.first;
        admission.inserted_sequence = inserted.second;
    }
    catch (...) {
        return reject (stateful_error_t::backpressured);
    }
    const auto unregister_sequence = [&] {
        if (admission.inserted_sequence)
            _next_sequence.erase (next_sequence);
    };
    if (next_sequence->second == 0
        || next_sequence->second == std::numeric_limits<std::uint64_t>::max ()) {
        unregister_sequence ();
        return reject (stateful_error_t::conflict);
    }
    turn.sequence = next_sequence->second;
    admission.pending_key = delivery_key (owner, turn.sequence);
    if (_pending.contains (admission.pending_key)) {
        unregister_sequence ();
        return reject (collision_error);
    }
    if (admission.trace_admitted)
        admission.admitted_application = std::move (pending.frozen.application);
    admission.admitted_request = pending.request;
    admission.admitted_operation = pending.frozen.operation;
    // Pending owns terminal identity and reply routing; the native turn owns body bytes.
    pending.frozen.application.reset ();
    (void) pending.transport.take_parts ();
    try {
        _pending.emplace (admission.pending_key, std::move (pending));
    }
    catch (...) {
        unregister_sequence ();
        return reject (stateful_error_t::backpressured);
    }
    ++next_sequence->second;
    admission.registered = true;
    return stateful_error_t::none;
}

stateful_error_t raw_stateful_dispatch_t::finish_accepted_ingress (
  const object_ref_t &owner,
  stateful_object_runtime_t::enqueue_outcome_t outcome,
  ingress_admission_t &admission)
{
    if (!admission.registered)
        return outcome.error;
    detail::message_flow_tracer_t tracer (_transport->dispatch_options ());
    accepted_mailbox_reservation_t claim;
    if (outcome.error != stateful_error_t::none || outcome.relocation_handoff) {
        std::lock_guard lock (_mutex);
        const auto entry = _pending.find (admission.pending_key);
        if (outcome.error != stateful_error_t::none) {
            if (entry != _pending.end ()) {
                admission.rejected.emplace (std::move (entry->second));
                _pending.erase (entry);
            }
            // A rejected turn returns its sequence while it is still the latest one.
            const auto next = _next_sequence.find ({owner.kind, owner.key});
            if (next != _next_sequence.end ()
                && next->second == admission.pending_key.sequence + 1) {
                if (admission.inserted_sequence)
                    _next_sequence.erase (next);
                else
                    --next->second;
            }
            return outcome.error;
        }
        if (entry != _pending.end ())
            claim = std::move (entry->second.mailbox_claim);
    }
    {
        // Relocation owns the accepted record; _pending keeps the original
        // reply token while the ordinary mailbox permit is returned.
        mailbox_claim_release_guard_t release (std::move (claim));
    }
    if (admission.admitted_application) {
        if (tracer.enabled_for (message_flow_outcome_t::admitted)) {
            tracer.trace (message_flow_outcome_t::admitted, [&] {
                message_flow_event_t event{};
                event.outcome = message_flow_outcome_t::admitted;
                const bool actor = owner.kind == object_kind_t::actor;
                const auto request = admission.admitted_request;
                event.surface = actor ? dispatch_error_surface_t::spot_actor
                                      : dispatch_error_surface_t::spot_route;
                event.message_kind = actor ? (request ? dispatch_message_kind_t::actor_request
                                                      : dispatch_message_kind_t::actor_send)
                                           : (request ? dispatch_message_kind_t::request
                                                      : dispatch_message_kind_t::send);
                if (actor)
                    event.actor_id = owner.key;
                else
                    event.spot_id = owner.key;
                describe_accepted_application (event, *admission.admitted_application, actor,
                                               request, tracer);
                if (tracer.enabled (message_flow_log_mode_t::detailed)) {
                    event.detail_stage = "canonical_application.commit_accepted_ingress";
                    event.detail_result =
                      "sequence=" + std::to_string (admission.pending_key.sequence)
                      + " operation_high=" + std::to_string (admission.admitted_operation.high)
                      + " operation_low=" + std::to_string (admission.admitted_operation.low);
                }
                return event;
            });
        }
    }
    if (outcome.delivery)
        outcome.delivery ();
    return stateful_error_t::none;
}

void report_instance_spot_follow_drop (mesh::raw_mesh_node_owner_t &transport,
                                       const protocol::instance_spot_activation_header_t &header,
                                       const protocol::application_payload_t &payload)
{
    detail::dispatch_error_reporter_t (transport.dispatch_options ()).report_lazy ([&] {
        return message_dispatch_error_event_t{
          .surface = dispatch_error_surface_t::instance_spot,
          .message_kind = dispatch_message_kind_t::send,
          .reason = dispatch_error_reason_t::stale_target,
          .action = dispatch_error_action_t::drop,
          .packet_name = payload.packet_name (),
          .spot_id = header.target.spot_id,
          .source_rid = zlink::routing_id_t::from (header.source_node_routing_id).to_string (),
          .exception = std::make_exception_ptr (framework_exception_t (
            framework_error_kind_t::unavailable, "Instance Spot Follow route is unavailable")),
          .flow_id = payload.flow_id,
          .flow_origin = payload.flow_origin};
    });
}

task_t<bool>
raw_stateful_dispatch_t::forward_accepted (object_ref_t owner,
                                           turn_record_t turn,
                                           std::vector<std::uint8_t> target_routing_id,
                                           std::uint64_t target_generation,
                                           std::uint64_t target_lease_generation,
                                           std::chrono::milliseconds window,
                                           std::optional<std::uint64_t> target_authority_generation)
{
    auto application =
      turn.instance_follow ? protocol::frozen_record_t{}
      : turn.application_record
        ? protocol::summarize_frozen_application_record (std::move (*turn.application_record))
      : turn.frozen_record ? protocol::project_saved_record (*turn.frozen_record)
                           : protocol::decode_frozen_record (turn.payload);
    const auto previous_hop = turn.instance_follow
                                ? turn.instance_follow->header.message_follow_hop_count
                                : application.message_follow_hop_count;
    const bool advances = target_authority_generation
                          && *target_authority_generation > owner.authority_owner_generation;
    const auto hop = previous_hop + (advances ? 1 : 0);
    const bool can_forward = target_authority_generation
                             && *target_authority_generation >= owner.authority_owner_generation
                             && hop <= protocol::service_wire::BOUNDS.messageFollowHopCount;
    if (turn.instance_follow) {
        const auto &send = *turn.instance_follow;
        if (can_forward && advances) {
            const protocol::spot_route_fence_t target{
              owner.key,         owner.object_generation,      target_routing_id,
              target_generation, *target_authority_generation, target_lease_generation};
            const auto submitted =
              co_await runtime::await_result (_transport->send_instance_spot_follow (
                send.header, target, hop, send.metadata, send.payload));
            if (submitted && submitted.value ())
                co_return true;
        }
        report_instance_spot_follow_drop (*_transport, send.header, send.payload);
        co_return false;
    }

    if (!application.application)
        co_return false;
    if (application.kind == protocol::frozen_record_kind_t::instance_spot_activation) {
        if (!can_forward || application.reply_route_id || !application.instance_route)
            co_return false;

        std::map<std::string, std::string> entries;
        for (auto &entry : application.instance_metadata)
            entries.emplace (std::move (entry.key), std::move (entry.value));
        std::optional<std::map<std::string, std::string>> metadata;
        if (!entries.empty ())
            metadata = std::move (entries);
        protocol::instance_spot_activation_header_t header{
          .target = std::move (application.instance_route->target),
          .source_node_generation = application.instance_route->source_node_generation,
          .source_node_routing_id = std::move (application.source.node_routing_id),
          .source_spot_id = std::move (application.source_spot_id),
          .operation = application.operation,
          .has_metadata = metadata.has_value ()};
        if (advances) {
            const protocol::spot_route_fence_t target{
              owner.key,         owner.object_generation,      target_routing_id,
              target_generation, *target_authority_generation, target_lease_generation};
            co_return co_await _transport->send_instance_spot_follow (
              header, target, hop, std::move (metadata), std::move (*application.application));
        }
        header.target.target_node_routing_id = std::move (target_routing_id);
        header.target.target_node_generation = target_generation;
        co_return co_await _transport->relay_instance_spot_send (
          std::move (header), std::move (metadata), std::move (*application.application));
    }
    const auto sequence = turn.sequence;
    if (!can_forward) {
        if (!application.reply_route_id) {
            co_return discard_pending (owner, sequence) == stateful_error_t::none;
        }
        const auto failure = messaging::request_failure_mapper_t{}
                               .target_failure_reply (framework_error_kind_t::unavailable)
                               .value ();
        const protocol::reply_relay_t relay{
          application.operation,
          *application.reply_route_id,
          {},
          0,
          {},
          0,
          sequence,
          failure.terminal_result,
          static_cast<protocol::pb::FrameworkErrorCode> (failure.failure_code)};
        co_return co_await complete_relocated_source_async (owner, sequence, relay, std::nullopt);
    }

    const bool register_local_bound_session_hop =
      owner.kind == object_kind_t::actor && application.reply_route_id.has_value ()
      && application.source_session_routing_id.has_value () && hop > 0 && turn.accepted_owner
      && turn.accepted_owner->local_bound_session_origin.has_value ();
    const foundation::call_id_t local_bs_op{application.operation.high, application.operation.low};
    std::shared_ptr<foundation::operation_registry_t> local_bs_operations;
    if (register_local_bound_session_hop) {
        const auto &origin = *turn.accepted_owner->local_bound_session_origin;
        local_bs_operations =
          origin.operation_registry ? origin.operation_registry : _transport->operation_registry ();
    }
    auto complete = foundation::completion_sink_t::with_reply (
      [this, owner, sequence, operation = application.operation,
       reply_route = application.reply_route_id, register_local_bound_session_hop, local_bs_op,
       local_bs_operations] (foundation::operation_terminal_t terminal,
                             foundation::completion_payload_t completion_payload) {
          const auto *failed = completion_payload.reply_status ();
          // A hop with no observed terminal retains the original delivery for
          // authority settlement. An explicit application failure is a reply.
          if (terminal != foundation::operation_terminal_t::completed && !failed) {
              if (register_local_bound_session_hop
                  && (!local_bs_operations || !local_bs_operations->contains (local_bs_op)))
                  _transport->erase_local_bound_session_request (local_bs_op);
              return;
          }
          const bool bound_session_replied = terminal == foundation::operation_terminal_t::completed
                                             && failed && failed->bound_session_replied;
          std::optional<protocol::application_payload_t> reply;
          protocol::reply_relay_t relay{operation,
                                        *reply_route,
                                        {},
                                        0,
                                        {},
                                        0,
                                        sequence,
                                        protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                        protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
          if (terminal == foundation::operation_terminal_t::completed) {
              if (completion_payload.application ())
                  reply = std::move (*completion_payload.application ());
          } else {
              relay.terminal_result = failed->terminal_result;
              relay.failure_code =
                static_cast<protocol::pb::FrameworkErrorCode> (failed->failure_code);
          }
          auto completion = std::make_shared<task_t<bool>> (
            complete_relocated_source_async (owner, sequence, relay, reply, bound_session_replied));
          auto transport = _transport;
          detail::observe_task_completion (
            *completion,
            [completion, transport = std::move (transport),
             erase_local_bs = register_local_bound_session_hop && !bound_session_replied,
             local_bs_op] (const result_t<bool> &) {
                if (erase_local_bs)
                    transport->erase_local_bound_session_request (local_bs_op);
            });
      });
    bool sent = false;
    if (owner.kind == object_kind_t::actor) {
        protocol::actor_route_fence_t target{owner.key, owner.object_generation,      {},
                                             0,         *target_authority_generation, 0};
        target.target_node_routing_id = target_routing_id;
        target.target_node_generation = target_generation;
        target.owner_lease_generation = target_lease_generation;
        std::optional<protocol::actor_message_header_t::bound_session_source_t> session;
        if (application.source_session_routing_id)
            session = protocol::actor_message_header_t::bound_session_source_t{
              *application.source_session_routing_id, application.source_binding_generation,
              application.source_session_sequence};
        if (application.reply_route_id.has_value ()) {
            struct local_bs_guard_t
            {
                mesh::raw_mesh_node_owner_t *transport = nullptr;
                foundation::call_id_t op{};
                ~local_bs_guard_t ()
                {
                    if (transport)
                        transport->erase_local_bound_session_request (op);
                }
            } local_bs_guard;
            if (register_local_bound_session_hop) {
                const auto &origin = *turn.accepted_owner->local_bound_session_origin;
                _transport->register_local_bound_session_request (
                  local_bs_operations, local_bs_op, owner.key, owner.object_generation,
                  session->binding_generation, session->session_sequence, origin.reply_submission);
                local_bs_guard.transport = _transport;
                local_bs_guard.op = local_bs_op;
            }
            const auto wire_deadline =
              application.application
                  && application.application->packet_name ()
                       == protocol::session_disconnected_packet_name
                ? mesh::raw_mesh_node_owner_t::actor_wire_deadline_t::omitted ()
                : mesh::raw_mesh_node_owner_t::actor_wire_deadline_t::relayed (
                    application.deadline_unix_ms);
            sent = co_await _transport->request_to_actor (
              target_routing_id, application.source_actor, target, *application.application, window,
              std::move (complete), application.operation, session, std::nullopt, hop, {}, {}, {},
              foundation::operation_scope_t::request, {}, wire_deadline);
            if (sent)
                local_bs_guard.transport = nullptr;
        } else {
            sent = co_await _transport->send_to_actor (target_routing_id, application.source_actor,
                                                       target, std::move (*application.application),
                                                       session, application.operation, hop);
        }
    } else {
        protocol::spot_route_fence_t target{owner.key, owner.object_generation,      {},
                                            0,         *target_authority_generation, 0};
        target.target_node_routing_id = target_routing_id;
        target.target_node_generation = target_generation;
        target.owner_lease_generation = target_lease_generation;
        if (application.reply_route_id.has_value ())
            sent = co_await _transport->request_to_spot (
              target_routing_id, application.source_spot_id.value_or (""), target,
              *application.application, window, std::move (complete), application.operation,
              std::nullopt, hop);
        else
            sent = co_await _transport->send_to_spot (
              target_routing_id, application.source_spot_id.value_or (""), target,
              std::move (*application.application), application.operation, hop);
        if (sent && advances && nonzero (application.operation)
            && !application.source.node_routing_id.empty ()) {
            const auto retained = co_await _objects->retained_relocation_source (owner);
            if (retained && retained->owner.object_generation != 0
                && retained->owner.authority_owner_generation != 0
                && !retained->fence.node_routing_id.empty () && retained->fence.node_generation != 0
                && retained->fence.lease_generation != 0
                && target.authority_owner_generation > retained->owner.authority_owner_generation) {
                const protocol::spot_route_fence_t source_fence{
                  owner.key,
                  retained->owner.object_generation,
                  retained->fence.node_routing_id,
                  retained->fence.node_generation,
                  retained->owner.authority_owner_generation,
                  retained->fence.lease_generation};
                if (co_await _objects->try_begin_message_follow_notification (owner, source_fence,
                                                                              target)) {
                    const protocol::message_follow_notice_t notice{
                      source_fence,
                      target,
                      static_cast<std::uint8_t> (hop),
                      1,
                      static_cast<std::uint32_t> (
                        std::min<std::size_t> (turn.application_payload_bytes.value_or (0),
                                               std::numeric_limits<std::uint32_t>::max ())),
                      application.operation,
                      application.reply_route_id.value_or (0)};
                    bool accepted = false;
                    try {
                        if (application.source.node_routing_id
                            == source_fence.target_node_routing_id) {
                            std::function<void (const protocol::message_follow_notice_t &)> local;
                            {
                                std::lock_guard lock (_mutex);
                                local = _local_message_follow_handler;
                            }
                            if (local) {
                                local (notice);
                                accepted = true;
                            }
                        } else {
                            accepted = co_await _transport->send_message_follow (
                              application.source.node_routing_id, notice);
                        }
                    }
                    catch (...) {
                        accepted = false;
                    }
                    (void) co_await _objects->complete_message_follow_notification (
                      owner, source_fence, target, accepted);
                }
            }
        }
    }
    co_return sent;
}

claimed_ingress_t claimed_ingress_t::prepare (mesh::service_mailbox_record_t &original,
                                              live_location_reader_t *sources,
                                              const std::string &mesh_name)
{
    claimed_ingress_t query;
    query.source_routing_id = original.source_routing_id;
    query.source_node_generation = original.source_node_generation;
    if (!original.source_original && sources) {
        if (auto cached = sources->cached_request_source (mesh_name, original.source_routing_id,
                                                          original.source_node_generation)) {
            original.source_original = mesh::request_source_t{std::move (*cached)};
        } else {
            auto lookup = std::make_shared<mesh::request_source_lookup_state_t> ();
            original.source_original = mesh::request_source_t{lookup};
            lookup->start = [sources, mesh_name, rid = original.source_routing_id,
                             generation = original.source_node_generation] (
                              const mesh::request_source_lookup_t &lookup) {
                using descriptor_t = std::shared_ptr<const mesh_node_descriptor_t>;
                try {
                    auto reading = std::make_shared<task_t<descriptor_t>> (
                      sources->request_source (mesh_name, rid, generation));
                    detail::observe_task_completion (
                      *reading, [reading, lookup] (const result_t<descriptor_t> &result) {
                          lookup->completion.complete (result);
                      });
                }
                catch (...) {
                    lookup->completion.complete (detail::current_exception_result<descriptor_t> ());
                }
            };
        }
    }
    query.source_original = original.source_original;
    query.bound_session = original.bound_session_source.has_value ();
    if (original.parts ().size () == 2) {
        query.body.emplace (original.parts ()[1].copy ());
        try {
            query.service_header = original.service_header ();
            query.application_route = original.application_route;
            const auto body = protocol::message_bytes (original.parts ()[1]);
            if (query.application_route) {
                const auto &route = *query.application_route;
                query.body_bytes = protocol::application_payload_hwm_bytes (
                  route.packet_name, route.content_type, body);
            }
        }
        catch (...) {
            query.error = std::current_exception ();
        }
    }
    return query;
}

task_t<stateful_error_t>
raw_stateful_dispatch_t::ingest_claimed (object_ref_t owner,
                                         ingress_original_t original,
                                         std::optional<retained_relocation_source_t> retained,
                                         std::optional<claimed_ingress_t> prepared,
                                         object_ref_t *accepted_owner)
{
    // Only immutable header/source values and shared frames survive authority suspension.
    // The original stays in the canonical mailbox slot until the handoff wins its take.
    auto *const slot = std::get_if<mesh::service_mailbox_t::claim_handle_t> (&original);
    auto *const owned = std::get_if<mesh::service_mailbox_record_t> (&original);
    if (!prepared) {
        const auto prepare = [this, &owner] (mesh::service_mailbox_record_t &record) {
            return claimed_ingress_t::prepare (record, _transport->request_sources (),
                                               owner.mesh_name);
        };
        prepared =
          slot ? _transport->mailbox ().prepare (*slot, prepare) : std::optional{prepare (*owned)};
    }
    if (!prepared)
        co_return stateful_error_t::not_found;
    const auto take_original = [&] () -> std::optional<mesh::service_mailbox_record_t> {
        if (slot)
            return _transport->mailbox ().take (*slot);
        return std::move (*owned);
    };
    auto validation = result_t<stateful_error_t>::success (stateful_error_t::none);
    protocol::frozen_application_record_t frozen;
    protocol::application_payload_t payload;
    std::size_t application_payload_bytes = 0;
    std::optional<protocol::service_command_t> application_command;
    std::optional<protocol::actor_message_header_t> actor_header;
    std::optional<protocol::spot_message_header_t> spot_header;
    std::optional<accepted_record_authority_t> accepted_authority;
    try {
        if (prepared->error)
            std::rethrow_exception (prepared->error);
        if (!prepared->application_route || !_authority_resolver
            || prepared->source_routing_id.empty () || !prepared->source_node_generation)
            validation = result_t<stateful_error_t>::success (stateful_error_t::invalid);
        else {
            application_payload_bytes = prepared->body_bytes;
        }

        if (validation.value () != stateful_error_t::none)
            throw protocol::service_wire_error_t ("invalid application wire record");
        const auto header = prepared->service_header.value ();
        const auto &route = *prepared->application_route;
        payload = protocol::application_payload_t::from_service_frame (
          route.packet_name, route.content_type, std::move (*prepared->body));

        if (validation.value () == stateful_error_t::none && owner.kind == object_kind_t::actor) {
            if (header.kind != protocol::service_command_t::kActorSend
                && header.kind != protocol::service_command_t::kActorRequest) {
                validation = result_t<stateful_error_t>::success (stateful_error_t::invalid);
            } else {
                auto actor =
                  std::get<protocol::actor_message_header_t> (prepared->application_route->route);
                auto [error, authority] = co_await accepted_actor_authority (
                  owner, actor, std::move (prepared->source_routing_id),
                  prepared->source_node_generation, std::move (prepared->source_original),
                  prepared->bound_session, std::move (retained),
                  header.kind == protocol::service_command_t::kActorRequest ? &payload : nullptr);
                validation = result_t<stateful_error_t>::success (error);
                if (validation.value () == stateful_error_t::none) {
                    application_command = header.kind;
                    actor_header = std::move (actor);
                    accepted_authority = *authority;
                }
            }
        } else if (validation.value () == stateful_error_t::none) {
            if (header.kind != protocol::service_command_t::kSpotSend
                && header.kind != protocol::service_command_t::kSpotRequest) {
                validation = result_t<stateful_error_t>::success (stateful_error_t::invalid);
            } else {
                auto spot =
                  std::get<protocol::spot_message_header_t> (prepared->application_route->route);
                auto [error, authority] = co_await accepted_spot_authority (
                  owner, spot, std::move (prepared->source_routing_id),
                  prepared->source_node_generation, std::move (prepared->source_original),
                  std::move (retained));
                validation = result_t<stateful_error_t>::success (error);
                if (validation.value () == stateful_error_t::none) {
                    application_command = header.kind;
                    spot_header = std::move (spot);
                    accepted_authority = *authority;
                }
            }
        }
    }
    catch (const protocol::service_wire_error_t &) {
        validation = result_t<stateful_error_t>::success (stateful_error_t::invalid);
    }
    catch (...) {
        validation = detail::current_exception_result<stateful_error_t> ();
    }

    // The accepted record reads the shared body; the original is not taken for it.
    bool malformed = false;
    if (validation && validation.value () == stateful_error_t::none) {
        try {
            if (actor_header) {
                auto accepted_target = actor_header->target;
                accepted_target.object_generation = owner.object_generation;
                accepted_target.owner_lease_generation =
                  accepted_authority->target_owner_lease_generation;
                actor_header->target = std::move (accepted_target);
                frozen = accepted_actor_record (
                  *actor_header, accepted_authority->source, std::move (payload),
                  *application_command == protocol::service_command_t::kActorRequest,
                  prepared->application_route->received_request_deadline);
            } else {
                auto accepted_target = spot_header->target;
                accepted_target.owner_lease_generation =
                  accepted_authority->target_owner_lease_generation;
                spot_header->target = std::move (accepted_target);
                frozen = accepted_spot_record (
                  *spot_header, accepted_authority->source, std::move (payload),
                  *application_command == protocol::service_command_t::kSpotRequest);
            }
        }
        catch (const protocol::service_wire_error_t &) {
            malformed = true;
        }
    }
    if (!validation || validation.value () != stateful_error_t::none || malformed) {
        auto taken = take_original ();
        if (!taken)
            co_return stateful_error_t::not_found;
        auto record = std::move (*taken);
        accepted_mailbox_reservation_t reservation = std::exchange (record.transferred, {});
        mailbox_claim_release_guard_t claim_guard (reservation);
        if (malformed) {
            if (record.reply_token () && record.correlation) {
                claim_guard.dismiss ();
                reply_failure_then_release_claim (
                  *_transport, std::move (record),
                  static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR),
                  static_cast<std::uint32_t> (
                    protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR),
                  reservation);
            }
            co_return stateful_error_t::invalid;
        }
        if (record.reply_token () && record.correlation) {
            // moving replies with the retryable relocation terminal
            // (conflict + spotMoving maps to a retryable unavailable on the
            // requester), so the session owner keeps redelivery ownership.
            const auto failure = !validation
                                   ? messaging::request_failure_mapper_t{}.target_failure_reply (
                                       validation.exception ())
                                 : validation.value () == stateful_error_t::unavailable
                                   ? messaging::request_failure_mapper_t{}.target_failure_reply (
                                       framework_error_kind_t::unavailable)
                                   : std::nullopt;
            const auto terminal_result =
              failure ? failure->terminal_result
              : validation.value () == stateful_error_t::generation_stale
                  || validation.value () == stateful_error_t::moving
                ? static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_CONFLICT)
              : validation.value () == stateful_error_t::conflict
                ? static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_REJECTED)
                : static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR);
            const auto failure_code =
              failure ? failure->failure_code
              : validation.value () == stateful_error_t::generation_stale
                ? static_cast<std::uint32_t> (
                    protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE)
              : validation.value () == stateful_error_t::moving
                ? static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING)
              : validation.value () == stateful_error_t::conflict
                ? static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED)
                : static_cast<std::uint32_t> (
                    protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR);
            claim_guard.dismiss ();
            reply_failure_then_release_claim (*_transport, std::move (record), terminal_result,
                                              failure_code, reservation);
        }
        co_return validation ? validation.value () : stateful_error_t::invalid;
    }

    protocol::frozen_record_t accepted_frozen;
    try {
        accepted_frozen = protocol::summarize_frozen_application_record (frozen);
    }
    catch (...) {
        if (auto taken = take_original ())
            mailbox_claim_release_guard_t release (std::exchange (taken->transferred, {}));
        co_return stateful_error_t::backpressured;
    }
    const auto request = frozen.reply_route_id.has_value ();
    // A cut-taken original was accepted before its owner's seal bound; it keeps the source
    // FIFO position after the ingress already there.
    auto take = [&] (const relocation_seal_binding_t *binding, pending_delivery_t &pending,
                     bool &after_cut) {
        auto taken =
          slot ? _transport->mailbox ().take (
                   *slot,
                   [&] { after_cut = binding && binding->bound.load (std::memory_order_acquire); })
               : std::optional{std::move (*owned)};
        if (!taken)
            return false;
        pending.mailbox_claim = std::exchange (taken->transferred, {});
        pending.transport = std::move (*taken);
        return true;
    };
    ingress_admission_t admission;
    const auto enqueued = co_await commit_accepted_ingress (
      owner, turn_record_t{0, {}, application_payload_bytes, std::move (frozen)},
      pending_delivery_t{owner, std::move (accepted_frozen), {}, request, {}, {}}, take,
      stateful_error_t::conflict, admission, accepted_authority->committed_target.get (),
      accepted_owner);
    if (enqueued == stateful_error_t::none)
        co_return enqueued;
    // A turn the owner did not accept is answered once by whoever holds its original: the
    // admission that took it, or this ingress when the owner refused before the take.
    std::optional<mesh::service_mailbox_record_t> rejected;
    accepted_mailbox_reservation_t reservation;
    if (admission.rejected) {
        reservation = std::move (admission.rejected->mailbox_claim);
        rejected.emplace (std::move (admission.rejected->transport));
    } else if (auto taken = take_original ()) {
        reservation = std::exchange (taken->transferred, {});
        rejected.emplace (std::move (*taken));
    }
    if (rejected && rejected->reply_token () && rejected->correlation) {
        if (enqueued == stateful_error_t::unavailable) {
            const auto failure = messaging::request_failure_mapper_t{}
                                   .target_failure_reply (framework_error_kind_t::unavailable)
                                   .value ();
            reply_failure_then_release_claim (*_transport, std::move (*rejected),
                                              failure.terminal_result, failure.failure_code,
                                              reservation);
        } else {
            reply_failure_then_release_claim (
              *_transport, std::move (*rejected),
              static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_REJECTED),
              static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED),
              reservation);
        }
    } else
        mailbox_claim_release_guard_t release (std::move (reservation));
    co_return enqueued;
}
std::pair<stateful_error_t, std::optional<stateful_delivery_t>>
raw_stateful_dispatch_t::try_claim (const object_ref_t &owner,
                                    std::function<void ()> *before_application_handler,
                                    std::string *stable_type)
{
    auto [error, turn] = _objects->try_claim (owner, turn_domain_t::application, stable_type);
    if (error != stateful_error_t::none || !turn)
        return {error, std::nullopt};
    auto result = claim_turn (owner, std::move (*turn), before_application_handler);
    if (!result.second)
        (void) release_application_claim (owner);
    return result;
}

task_t<raw_stateful_dispatch_t::owner_delivery_t>
raw_stateful_dispatch_t::try_claim_async (object_ref_t owner)
{
    using ready_t = task_t<owner_delivery_t>;
    auto claimed = _objects->try_claim_async (owner, turn_domain_t::application);
    // Only a claim or an unclaimed-turn release that is still pending owns a frame (#2418).
    return continue_task<owner_delivery_t> (
      std::move (claimed),
      [this, owner = std::move (owner)] (
        stateful_object_runtime_t::owner_claim_t claim) mutable -> ready_t {
          owner_delivery_t result;
          result.error = claim.error;
          if (claim.error != stateful_error_t::none || !claim.turn)
              return ready_t (result_t<owner_delivery_t>::success (std::move (result)));
          result.stable_type = std::move (claim.stable_type);
          std::tie (result.error, result.delivery) =
            claim_turn (owner, std::move (*claim.turn), &result.before_application_handler);
          if (result.delivery)
              return ready_t (result_t<owner_delivery_t>::success (std::move (result)));
          return continue_task<owner_delivery_t> (
            _objects->complete_claim_async (std::move (owner), turn_domain_t::application),
            [result = std::move (result)] (stateful_error_t) mutable {
                return ready_t (result_t<owner_delivery_t>::success (std::move (result)));
            });
      });
}

std::pair<stateful_error_t, std::optional<stateful_delivery_t>>
raw_stateful_dispatch_t::claim_turn (const object_ref_t &owner,
                                     turn_record_t turn,
                                     std::function<void ()> *before_application_handler)
{
    std::unique_lock lock (_mutex);
    auto pending = _pending.find (delivery_key (owner, turn.sequence));
    if (pending == _pending.end () && owner.kind != object_kind_t::actor && turn.accepted_owner) {
        lock.unlock ();
        auto accepted = std::exchange (turn.accepted_owner, {});
        if (!turn.application_record && !turn.frozen_record) {
            auto &materialized = accepted->payload ();
            if (!materialized)
                throw std::runtime_error ("native source original has no payload");
            turn = std::move (*materialized);
            materialized.reset ();
        }
        auto frozen = turn.application_record
                        ? protocol::summarize_frozen_application_record (*turn.application_record)
                        : protocol::project_saved_record (*turn.frozen_record);
        const auto request = frozen.reply_route_id.has_value ();
        return {stateful_error_t::none,
                stateful_delivery_t{owner, std::move (turn), std::move (frozen), request,
                                    std::move (accepted)}};
    }
    if (pending == _pending.end ()) {
        lock.unlock ();
        return {stateful_error_t::conflict, std::nullopt};
    }
    // Terminal completion still reads the retained operation/source identity.
    // Claim copies that summary; commit already removed its payload bytes.
    auto frozen = pending->second.frozen;
    auto accepted_owner = std::exchange (turn.accepted_owner, {});
    auto &transport = pending->second.transport;
    if (transport.application_permit
        && (*transport.application_permit
            || transport.application_permit->needs_reacquisition ())) {
        if (!accepted_owner)
            accepted_owner = std::make_shared<runtime::serial_application_record_t> ();
        accepted_owner->admission.retain_initial (
          runtime::handler_entry_t (std::exchange (transport.before_application_handler, {}),
                                    std::move (*transport.application_permit)));
    } else if (before_application_handler) {
        *before_application_handler = std::exchange (transport.before_application_handler, {});
    }
    return {stateful_error_t::none,
            stateful_delivery_t{owner, std::move (turn), std::move (frozen),
                                pending->second.request, std::move (accepted_owner)}};
}

task_t<stateful_error_t> raw_stateful_dispatch_t::accept_local (
  const object_ref_t &owner,
  std::shared_ptr<runtime::serial_application_record_t> application_record,
  ingress_original_t original,
  std::optional<mesh::service_mailbox_record_t> &taken,
  std::function<bool (const std::optional<protocol::application_payload_t> &)> terminal,
  const committed_target_ingress_t *committed_target,
  relocated_failure_t failure_terminal,
  std::function<bool ()> claim_admission)
{
    if (!application_record || !application_record->payload ()
        || !application_record->payload ()->application_record)
        co_return stateful_error_t::invalid;
    auto frozen = protocol::summarize_frozen_application_record (
      *application_record->payload ()->application_record);
    const auto request = frozen.reply_route_id.has_value ();
    auto turn = std::move (*application_record->payload ());
    turn.application_payload_bytes = protocol::application_payload_hwm_bytes (*frozen.application);
    application_record->payload ().reset ();
    if (owner.kind == object_kind_t::actor)
        turn.accepted_owner = std::move (application_record);
    auto *const slot = std::get_if<mesh::service_mailbox_t::claim_handle_t> (&original);
    auto *const owned = std::get_if<mesh::service_mailbox_record_t> (&original);
    // The local original's mailbox credit returns at this accept boundary; the accepted
    // owner keeps the application permit and native terminal (payload ownership §4).
    accepted_mailbox_reservation_t credit;
    auto take = [&] (const relocation_seal_binding_t *binding, pending_delivery_t &pending,
                     bool &after_cut) {
        if (claim_admission && !claim_admission ())
            return false;
        const auto observe_cut = [&] {
            after_cut = binding && binding->bound.load (std::memory_order_acquire);
        };
        if (slot)
            taken = _transport->mailbox ().take (*slot, observe_cut);
        else {
            // Relocation §4.2. Only an application original taken by the cut precedes it.
            if (owned->domain == mesh::service_mailbox_domain_t::infrastructure)
                observe_cut ();
            taken.emplace (std::move (*owned));
        }
        if (!taken)
            return false;
        credit = std::exchange (taken->transferred, {});
        pending.transport.before_application_handler =
          std::move (taken->before_application_handler);
        pending.transport.application_permit = std::move (taken->application_permit);
        // The accepted record owns the body now; the original keeps its reply route only.
        // A slot take is its only reader from here; a cut-taken original may still be read
        // by the claim that lost its take, so it keeps its parts.
        if (slot && taken->application)
            taken->application->parts.clear ();
        return true;
    };
    ingress_admission_t admission;
    const auto accepted = co_await commit_accepted_ingress (
      owner, std::move (turn),
      pending_delivery_t{owner,
                         std::move (frozen),
                         {},
                         request,
                         std::move (terminal),
                         std::move (failure_terminal),
                         {}},
      take, stateful_error_t::conflict, admission, committed_target);
    // An owner that refused before the take leaves the original for its caller's reply.
    if (accepted != stateful_error_t::none && !taken) {
        if (slot)
            taken = _transport->mailbox ().take (*slot);
        else
            taken.emplace (std::move (*owned));
        if (taken)
            credit = std::exchange (taken->transferred, {});
    }
    mailbox_claim_release_guard_t release (std::move (credit));
    co_return accepted;
}

namespace
{
bool is_disconnect_notification (const protocol::application_payload_t &request)
{
    if (request.packet_name () != protocol::framework_multipart_packet_name_text ()
        || request.content_type () != protocol::framework_multipart_content_type_text ())
        return false;
    // A third slot distinguishes an exact pair from a longer multipart message.
    std::array<std::span<const std::byte>, 3> parts;
    if (protocol::decode_application_part_views (request, parts) != 2)
        return false;
    const auto header = detail::decode_stream_header_view (parts[0], false, [] (auto, auto) {});
    return header && header.value ().kind == detail::stream_message_kind_t::request
           && header.value ().packet_name == protocol::session_disconnected_packet_name;
}
} // namespace

task_t<std::pair<stateful_error_t, std::optional<accepted_record_authority_t>>>
raw_stateful_dispatch_t::accepted_actor_authority (
  object_ref_t owner,
  protocol::actor_message_header_t actor,
  std::vector<std::uint8_t> source_node_routing_id,
  std::uint64_t source_node_generation,
  std::optional<mesh::request_source_t> source_original,
  bool bound_session_routed,
  std::optional<retained_relocation_source_t> retained,
  const protocol::application_payload_t *request) const
{
    if (!matches_application_route (owner, actor.target))
        return task_t<authority_result_t> (
          result_t<authority_result_t>::success ({stateful_error_t::conflict, std::nullopt}));
    if ((bound_session_routed || actor.bound_session_source)
        && !(actor.bound_session_source && !actor.bound_session_source->session_routing_id.empty ()
             && actor.bound_session_source->binding_generation != 0
             && actor.bound_session_source->session_sequence != 0))
        return task_t<authority_result_t> (
          result_t<authority_result_t>::success ({stateful_error_t::moving, std::nullopt}));
    accepted_record_authority_query_t query;
    query.target = std::move (owner);
    query.requested_authority_owner_generation = actor.target.authority_owner_generation;
    query.requested_object_generation = actor.target.object_generation;
    query.direct_actor_message = !actor.bound_session_source && actor.message_follow_hop_count == 0;
    query.direct_bound_session_send =
      !request && actor.bound_session_source && actor.message_follow_hop_count == 0;
    // Session binding §7 checks the body in the Actor turn, even after Message Follow.
    // Keep an already accepted sender for relocation replies, but never wait for a
    // departed Session owner's descriptor to admit a disconnect.
    query.disconnect_notification =
      request && !actor.source_actor && !actor.bound_session_source
      && (!source_original
          || std::holds_alternative<mesh::request_source_lookup_t> (*source_original))
      && is_disconnect_notification (*request);
    query.source_node_routing_id = std::move (source_node_routing_id);
    query.source_node_generation = source_node_generation;
    query.source_original = std::move (source_original);
    query.target_node_routing_id = std::move (actor.target.target_node_routing_id);
    query.target_node_generation = actor.target.target_node_generation;
    query.source_kind = actor.bound_session_source ? protocol::frozen_source_kind_t::bound_session
                        : actor.source_actor       ? protocol::frozen_source_kind_t::actor
                                                   : protocol::frozen_source_kind_t::node;
    query.source_actor = std::move (actor.source_actor);
    if (actor.bound_session_source) {
        query.source_session_routing_id =
          std::move (actor.bound_session_source->session_routing_id);
        query.source_binding_generation = actor.bound_session_source->binding_generation;
        query.source_session_sequence = actor.bound_session_source->session_sequence;
    }
    return resolve_accepted_authority (std::move (query), actor.target.owner_lease_generation,
                                       std::move (retained));
}

task_t<std::pair<stateful_error_t, std::optional<accepted_record_authority_t>>>
raw_stateful_dispatch_t::accepted_spot_authority (
  object_ref_t owner,
  protocol::spot_message_header_t spot,
  std::vector<std::uint8_t> source_node_routing_id,
  std::uint64_t source_node_generation,
  std::optional<mesh::request_source_t> source_original,
  std::optional<retained_relocation_source_t> retained) const
{
    if (!matches_application_route (owner, spot.target))
        return task_t<authority_result_t> (
          result_t<authority_result_t>::success ({stateful_error_t::conflict, std::nullopt}));
    accepted_record_authority_query_t query;
    query.target = std::move (owner);
    query.requested_authority_owner_generation = spot.target.authority_owner_generation;
    query.requested_object_generation = spot.target.object_generation;
    query.target.object_generation = spot.target.object_generation;
    query.source_node_routing_id = std::move (source_node_routing_id);
    query.source_node_generation = source_node_generation;
    query.source_original = std::move (source_original);
    query.target_node_routing_id = std::move (spot.target.target_node_routing_id);
    query.target_node_generation = spot.target.target_node_generation;
    query.source_kind = spot.source_spot_id.empty () ? protocol::frozen_source_kind_t::node
                                                     : protocol::frozen_source_kind_t::spot;
    if (!spot.source_spot_id.empty ())
        query.source_spot_id = std::move (spot.source_spot_id);
    return resolve_accepted_authority (std::move (query), spot.target.owner_lease_generation,
                                       std::move (retained));
}

task_t<std::pair<stateful_error_t, std::optional<accepted_record_authority_t>>>
raw_stateful_dispatch_t::resolve_accepted_authority (
  accepted_record_authority_query_t query,
  std::uint64_t target_owner_lease_generation,
  std::optional<retained_relocation_source_t> retained) const
{
    std::optional<accepted_record_authority_t> authority;
    if (retained) {
        // Location §7.3: the retained source owns the target Follow fence.
        // This newly received request still records its sender once (§9.3).
        const auto matching = match_relocation_follow_source (
          retained->owner, retained->fence, query.requested_object_generation,
          query.requested_authority_owner_generation, query.target_node_routing_id,
          query.target_node_generation, target_owner_lease_generation);
        if (matching != stateful_error_t::none)
            co_return std::pair{matching, std::nullopt};
    }
    if (!_authority_resolver)
        co_return std::pair{stateful_error_t::invalid, std::nullopt};
    try {
        authority = co_await _authority_resolver (query);
    }
    catch (const framework_exception_t &error) {
        if (detail_boundary_state (error) == detail::boundary_error_t::stale_generation)
            co_return std::pair{stateful_error_t::conflict, std::nullopt};
        if (error.kind () != framework_error_kind_t::unavailable)
            throw;
    }
    if (authority && retained)
        authority->target_owner_lease_generation = retained->fence.lease_generation;
    if (!authority)
        co_return std::pair{stateful_error_t::unavailable, std::nullopt};
    if ((target_owner_lease_generation != 0
         && target_owner_lease_generation != authority->target_owner_lease_generation))
        co_return std::pair{stateful_error_t::conflict, std::nullopt};
    co_return std::pair{stateful_error_t::none, std::move (authority)};
}

stateful_error_t raw_stateful_dispatch_t::release_application_claim (const object_ref_t &owner)
{
    return _objects->complete_claim (owner, turn_domain_t::application);
}

accepted_mailbox_reservation_t
raw_stateful_dispatch_t::take_claim_reservation (const object_ref_t &owner, std::uint64_t sequence)
{
    std::lock_guard lock (_mutex);
    const auto pending = _pending.find (delivery_key (owner, sequence));
    return pending == _pending.end () ? accepted_mailbox_reservation_t{}
                                      : std::exchange (pending->second.mailbox_claim, {});
}

stateful_error_t raw_stateful_dispatch_t::transfer_application_claim (const object_ref_t &owner,
                                                                      std::uint64_t sequence)
{
    mailbox_claim_release_guard_t mailbox (take_claim_reservation (owner, sequence));
    return release_application_claim (owner);
}

task_t<stateful_error_t>
raw_stateful_dispatch_t::transfer_application_claim_async (object_ref_t owner,
                                                           std::uint64_t sequence)
{
    mailbox_claim_release_guard_t mailbox (take_claim_reservation (owner, sequence));
    co_return co_await _objects->complete_claim_async (std::move (owner),
                                                       turn_domain_t::application);
}

task_t<stateful_error_t>
raw_stateful_dispatch_t::complete_async (const stateful_delivery_t &delivery,
                                         std::optional<protocol::application_payload_t> reply)
{
    co_return complete (delivery, std::move (reply));
}

stateful_error_t
raw_stateful_dispatch_t::complete (const stateful_delivery_t &delivery,
                                   std::optional<protocol::application_payload_t> reply)
{
    const auto release = [this, &delivery] { return release_application_claim (delivery.owner); };
    return complete_with_claim (delivery, std::move (reply), std::cref (release));
}

stateful_error_t raw_stateful_dispatch_t::complete (
  const stateful_delivery_t &delivery,
  std::optional<protocol::application_payload_t> reply,
  const std::shared_ptr<runtime::serial_application_record_t> &accepted_record)
{
    const auto release = [&accepted_record] {
        accepted_record->release_native_claim ();
        return stateful_error_t::none;
    };
    const auto *admitted_reply_target =
      accepted_record && accepted_record->admitted_bound_session_reply_target
        ? &*accepted_record->admitted_bound_session_reply_target
        : nullptr;
    return complete_with_claim (delivery, std::move (reply), std::cref (release),
                                admitted_reply_target);
}

stateful_error_t raw_stateful_dispatch_t::complete_with_claim (
  const stateful_delivery_t &delivery,
  std::optional<protocol::application_payload_t> reply,
  const std::function<stateful_error_t ()> &release_claim,
  const runtime::admitted_bound_session_reply_target_t *admitted_reply_target)
{
    pending_delivery_t pending;
    bound_session_reply_handler_t bound_session_reply_handler;
    {
        std::lock_guard lock (_mutex);
        const auto found = _pending.find (delivery_key (delivery.owner, delivery.turn.sequence));
        if (found == _pending.end ())
            return stateful_error_t::conflict;
        pending = std::move (found->second);
        _pending.erase (found);
        if (!pending.relocated_terminal && delivery.request && admitted_reply_target
            && pending.owner.kind == object_kind_t::actor
            && pending.frozen.source_session_routing_id
            && pending.frozen.source_binding_generation != 0
            && pending.frozen.source_session_sequence != 0 && pending.transport.reply_token ()) {
            bound_session_reply_handler = _bound_session_reply_handler;
        }
    }
    application_claim_release_guard_t application_guard (release_claim);
    mailbox_claim_release_guard_t mailbox_guard (std::move (pending.mailbox_claim));
    bool completed = true;
    if (pending.relocated_terminal) {
        completed = pending.relocated_terminal (reply);
    } else if (delivery.request) {
        if (bound_session_reply_handler) {
            completed =
              bound_session_reply_handler (pending.owner, pending.frozen, *admitted_reply_target,
                                           std::move (pending.transport), std::move (reply));
        } else {
            completed =
              !reply
                ? _transport->reply_failure (
                    pending.transport,
                    static_cast<std::uint32_t> (
                      protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR),
                    static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED))
                : _transport->reply (pending.transport, *reply);
        }
    }
    const auto claim_error = application_guard.release ();
    return claim_error != stateful_error_t::none ? claim_error
           : completed                           ? stateful_error_t::none
                                                 : stateful_error_t::conflict;
}

task_t<stateful_error_t> raw_stateful_dispatch_t::stage_relocated (
  const object_ref_t &owner,
  turn_record_t turn,
  std::function<bool (const std::optional<protocol::application_payload_t> &)> terminal,
  const relocation_restore_identity_t *temporary,
  object_ref_t *accepted_owner_out)
{
    turn.accepted_owner.reset ();
    protocol::frozen_record_t frozen;
    try {
        if (!turn.frozen_record) {
            if (turn.application_record) {
                auto captured = protocol::freeze_saved_record (*turn.application_record);
                if (const auto error = protocol::service_wire::validate (captured.record))
                    throw protocol::service_wire_validation_error_t (error->rule,
                                                                     error->field.view ());
                turn.frozen_record = std::move (captured);
            } else {
                turn.frozen_record = protocol::decode_saved_record (turn.payload);
            }
        }
        turn.application_record.reset ();
        turn.payload.clear ();
        frozen = protocol::project_saved_record_header (turn.frozen_record->record);
        if (!frozen.application)
            co_return stateful_error_t::invalid;
        if (!turn.application_payload_bytes)
            turn.application_payload_bytes = protocol::application_payload_hwm_bytes (
              frozen.application->packet_name (), frozen.application->content_type (),
              protocol::message_bytes (turn.frozen_record->payload));
        frozen.application.reset ();
    }
    catch (...) {
        co_return stateful_error_t::invalid;
    }
    const auto request = frozen.reply_route_id.has_value ();
    pending_delivery_t pending{owner, std::move (frozen), {}, request, std::move (terminal), {}};
    auto take = [] (const relocation_seal_binding_t *binding, pending_delivery_t &,
                    bool &after_cut) {
        after_cut = binding && binding->bound.load (std::memory_order_acquire);
        return true;
    };
    ingress_admission_t admission;
    try {
        auto outcome = co_await _objects->enqueue_admitted (
          owner,
          admit_accepted_ingress (turn, pending, take, stateful_error_t::already_exists, admission),
          !temporary, nullptr, temporary);
        const auto resolved_owner =
          outcome.error == stateful_error_t::none && !outcome.owner.key.empty () ? outcome.owner
                                                                                 : owner;
        const auto finished =
          finish_accepted_ingress (resolved_owner, std::move (outcome), admission);
        if (finished == stateful_error_t::none && accepted_owner_out)
            *accepted_owner_out = resolved_owner;
        co_return finished;
    }
    catch (...) {
        co_return stateful_error_t::backpressured;
    }
}

task_t<bool> raw_stateful_dispatch_t::complete_relocated_source_async (
  const object_ref_t &owner,
  std::uint64_t sequence,
  const protocol::reply_relay_t &relay,
  const std::optional<protocol::application_payload_t> &reply,
  bool bound_session_replied)
{
    std::function<bool (const std::optional<protocol::application_payload_t> &)> relocated_terminal;
    relocated_failure_t relocated_failure;
    std::shared_ptr<const mesh::service_mailbox_reply_target_t> reply_source;
    delivery_key_t pending_key{owner.kind, owner.key, sequence};
    {
        std::unique_lock lock (_mutex);
        const auto matches = [&] (const auto &entry) {
            return entry.second.owner == owner && entry.second.request
                   && entry.second.frozen.operation == relay.operation
                   && entry.second.frozen.reply_route_id == relay.reply_route_id
                   && (entry.second.relocated_terminal
                       || (entry.second.transport.reply_token ()
                           && entry.second.transport.correlation));
        };
        auto found = _pending.find (pending_key);
        if (found == _pending.end () || !matches (*found))
            found = std::find_if (_pending.begin (), _pending.end (), matches);
        if (found == _pending.end ()) {
            lock.unlock ();
            // Native originals complete through the requester's existing registry.
            co_return _transport->complete_relocated_request (relay, reply);
        }
        if (found->second.relocated_completing)
            co_return false;
        pending_key = found->first;
        relocated_terminal = found->second.relocated_terminal;
        relocated_failure = found->second.relocated_failure;
        if (found->second.transport.reply_token () && found->second.transport.correlation != 0)
            reply_source = found->second.transport.reply_source ();
        found->second.relocated_completing = true;
    }
    bool delivered = false;
    try {
        if (bound_session_replied)
            // Target already sent BoundSessionReply(56) directly to the Session owner.
            // Propagate bound_session_replied upstream when we have a wire reply_source;
            // otherwise (staged relocation or local-source hop) retire cleanly without
            // invoking relocated_terminal(nullopt), which would emit an error ReplyRelay(33).
            delivered =
              reply_source ? _transport->reply_bound_session_replied (*reply_source) : true;
        else if (relay.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK
                 && relocated_failure)
            delivered = relocated_failure (relay.terminal_result,
                                           static_cast<std::uint32_t> (relay.failure_code));
        else if (relocated_terminal)
            delivered = relocated_terminal (
              relay.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK ? reply
                                                                                : std::nullopt);
        else if (relay.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK && reply)
            delivered = _transport->reply (*reply_source, *reply);
        else
            delivered = _transport->reply_failure (
              *reply_source,
              relay.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK
                ? static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR)
                : relay.terminal_result,
              static_cast<std::uint32_t> (relay.failure_code));
    }
    catch (...) {
        delivered = false;
    }
    if (!delivered) {
        std::lock_guard lock (_mutex);
        const auto found = _pending.find (pending_key);
        if (found != _pending.end ())
            found->second.relocated_completing = false;
        co_return false;
    }

    accepted_mailbox_reservation_t claim;
    {
        std::lock_guard lock (_mutex);
        const auto found = _pending.find (pending_key);
        if (found == _pending.end ())
            co_return true;
        claim = std::move (found->second.mailbox_claim);
        _pending.erase (found);
    }
    (void) _objects->discard_application (owner, pending_key.sequence);
    mailbox_claim_release_guard_t mailbox_guard (std::move (claim));
    co_return true;
}

void raw_stateful_dispatch_t::release_relocated_payloads (
  const object_ref_t &owner, const std::vector<turn_record_t> &committed)
{
    std::vector<std::pair<accepted_mailbox_reservation_t, runtime::handler_entry_t>> reservations;
    {
        std::lock_guard lock (_mutex);
        reservations.reserve (committed.size ());
        for (const auto &turn : committed) {
            const auto entry = _pending.find (delivery_key (owner, turn.sequence));
            if (entry == _pending.end () || entry->second.owner != owner)
                continue;
            auto &pending = entry->second;
            reservations.emplace_back (
              std::move (pending.mailbox_claim),
              runtime::handler_entry_t (
                std::exchange (pending.transport.before_application_handler, {}),
                pending.transport.application_permit
                  ? std::move (*pending.transport.application_permit)
                  : application_job_queue_t::permit_t{}));
            _pending.erase (entry);
        }
    }
    for (auto &[claim, initial_reservation] : reservations) {
        {
            mailbox_claim_release_guard_t release (std::move (claim));
        }
        if (initial_reservation)
            initial_reservation ();
    }
}

stateful_error_t raw_stateful_dispatch_t::discard_pending (const object_ref_t &owner)
{
    return discard_owner_pending (owner, false);
}

stateful_error_t raw_stateful_dispatch_t::fail_pending_unavailable (const object_ref_t &owner)
{
    return discard_owner_pending (owner, true);
}

stateful_error_t raw_stateful_dispatch_t::discard_owner_pending (const object_ref_t &owner,
                                                                 bool reply_unavailable)
{
    const auto owner_key = delivery_key (owner, 0);
    struct cleanup_t
    {
        std::uint64_t sequence;
        accepted_mailbox_reservation_t claim;
        std::optional<mesh::service_mailbox_record_t> request;
        relocated_failure_t relocated_failure;
    };
    std::vector<cleanup_t> cleanup;
    {
        std::lock_guard lock (_mutex);
        try {
            const auto [_, inserted] = _discarding_owners.emplace (owner_key, owner);
            if (!inserted)
                return stateful_error_t::conflict;
        }
        catch (...) {
            return stateful_error_t::backpressured;
        }
        try {
            const auto count =
              std::count_if (_pending.begin (), _pending.end (),
                             [&] (const auto &entry) { return entry.second.owner == owner; });
            cleanup.reserve (count);
        }
        catch (...) {
            _discarding_owners.erase (owner_key);
            return stateful_error_t::backpressured;
        }
        for (auto entry = _pending.begin (); entry != _pending.end ();) {
            if (entry->second.owner != owner) {
                ++entry;
                continue;
            }
            cleanup.push_back ({entry->first.sequence, std::move (entry->second.mailbox_claim),
                                reply_unavailable && entry->second.request
                                  ? std::make_optional (std::move (entry->second.transport))
                                  : std::nullopt,
                                reply_unavailable && entry->second.request
                                  ? std::move (entry->second.relocated_failure)
                                  : relocated_failure_t{}});
            entry = _pending.erase (entry);
        }
    }
    for (auto &item : cleanup) {
        const bool dropped = reply_unavailable && owner.kind == object_kind_t::actor
                             && !item.request && !item.relocated_failure;
        turn_record_t discarded;
        const auto removed =
          _objects->discard_application (owner, item.sequence, dropped ? &discarded : nullptr);
        if (dropped && removed == stateful_error_t::none)
            trace_discarded_actor_turn (_transport->dispatch_options (), owner, discarded);
        if (item.relocated_failure) {
            const auto failure = messaging::request_failure_mapper_t{}
                                   .target_failure_reply (framework_error_kind_t::unavailable)
                                   .value ();
            invoke_relocated_failure_then_release_claim (
              item.relocated_failure, failure.terminal_result, failure.failure_code,
              std::move (item.claim));
        } else if (item.request) {
            const auto failure = messaging::request_failure_mapper_t{}
                                   .target_failure_reply (framework_error_kind_t::unavailable)
                                   .value ();
            reply_failure_then_release_claim (*_transport, std::move (*item.request),
                                              failure.terminal_result, failure.failure_code,
                                              std::move (item.claim));
        } else {
            mailbox_claim_release_guard_t release (std::move (item.claim));
        }
    }
    {
        std::lock_guard lock (_mutex);
        _discarding_owners.erase (owner_key);
    }
    return stateful_error_t::none;
}

stateful_error_t raw_stateful_dispatch_t::discard_pending (const object_ref_t &owner,
                                                           std::uint64_t sequence)
{
    if (sequence == 0)
        return stateful_error_t::invalid;
    const auto pending_key = delivery_key (owner, sequence);
    accepted_mailbox_reservation_t claim;
    stateful_error_t object_error = stateful_error_t::none;
    {
        std::lock_guard lock (_mutex);
        const auto found = _pending.find (pending_key);
        if (found == _pending.end ())
            return stateful_error_t::not_found;
        if (found->second.owner != owner)
            return stateful_error_t::conflict;
        claim = std::move (found->second.mailbox_claim);
        _pending.erase (found);
    }
    object_error = _objects->discard_application (owner, sequence);
    mailbox_claim_release_guard_t release (std::move (claim));
    return object_error == stateful_error_t::not_found ? stateful_error_t::none : object_error;
}

bool raw_stateful_dispatch_t::delivery_key_t::operator< (const delivery_key_t &other) const noexcept
{
    return std::tie (kind, key, sequence) < std::tie (other.kind, other.key, other.sequence);
}

bool raw_stateful_dispatch_t::matches_application_route (const object_ref_t &owner,
                                                         const protocol::actor_route_fence_t &route)
{
    // The authority resolver owns Ready and exact relocation-source address fences together.
    return owner.kind == object_kind_t::actor && owner.key == route.actor_id;
}

bool raw_stateful_dispatch_t::matches_application_route (const object_ref_t &owner,
                                                         const protocol::spot_route_fence_t &route)
{
    // Instance activation can reuse its mailbox facade across authority generations.
    // The accepted authority resolver validates the public address's full fence.
    return owner.kind != object_kind_t::actor && owner.key == route.spot_id;
}

raw_stateful_dispatch_t::delivery_key_t
raw_stateful_dispatch_t::delivery_key (const object_ref_t &owner, std::uint64_t sequence)
{
    return {owner.kind, owner.key, sequence};
}


raw_relocation_replay_coordinator_t::raw_relocation_replay_coordinator_t (
  mesh::raw_mesh_node_owner_t &transport, std::chrono::milliseconds relay_retry_interval) :
    _transport (&transport), _relay_retry_interval (relay_retry_interval)
{
    if (_relay_retry_interval <= std::chrono::milliseconds::zero ())
        throw std::invalid_argument ("relocation relay interval must be positive");
}

bool raw_relocation_replay_coordinator_t::key_t::operator< (const key_t &other) const noexcept
{
    return std::tie (relocation.high, relocation.low, target_attempt_generation, object)
           < std::tie (other.relocation.high, other.relocation.low, other.target_attempt_generation,
                       other.object);
}

bool raw_relocation_replay_coordinator_t::terminal_key_t::operator< (
  const terminal_key_t &other) const noexcept
{
    return std::tie (relocation.high, relocation.low, operation.high, operation.low)
           < std::tie (other.relocation.high, other.relocation.low, other.operation.high,
                       other.operation.low);
}

raw_relocation_replay_coordinator_t::key_t
raw_relocation_replay_coordinator_t::key (const protocol::relocation_id_t &relocation,
                                          std::uint64_t target_attempt_generation,
                                          const protocol::relocation_object_t &object)
{
    return {relocation, target_attempt_generation, object};
}

raw_relocation_replay_coordinator_t::target_activity_guard_t::target_activity_guard_t (
  raw_relocation_replay_coordinator_t *owner, key_t target) noexcept :
    owner (owner), target (target)
{
}

raw_relocation_replay_coordinator_t::target_activity_guard_t::~target_activity_guard_t () noexcept
{
    if (active && owner)
        owner->release_target_activity (target);
}

void raw_relocation_replay_coordinator_t::release_target_activity (const key_t &target) noexcept
{
    try {
        _lane
          .run ([this, &target] {
              const auto found = _targets.find (target);
              if (found != _targets.end () && found->second.active_stages != 0)
                  --found->second.active_stages;
          })
          .get ();
        std::lock_guard lock (_activity_wait_mutex);
        _activity_changed.notify_all ();
    }
    catch (...) {
    }
}

raw_relocation_replay_coordinator_t::terminal_key_t
raw_relocation_replay_coordinator_t::terminal_key (const protocol::relocation_id_t &relocation,
                                                   const protocol::wire_operation_id_t &operation)
{
    return {relocation, operation};
}

bool raw_relocation_replay_coordinator_t::terminal_target_key_t::operator< (
  const terminal_target_key_t &other) const noexcept
{
    return std::tie (request, source.owner_id, source.lease_generation, source.node_routing_id,
                     source.node_generation)
           < std::tie (other.request, other.source.owner_id, other.source.lease_generation,
                       other.source.node_routing_id, other.source.node_generation);
}

std::function<bool ()> raw_relocation_replay_coordinator_t::erase_terminal_target_on_lane (
  terminal_targets_t::iterator target)
{
    // Releasing a turn can synchronously start the next Session submission.
    // Transfer it to the caller before destroying the registration on the lane.
    auto release = std::move (target->second.registration->binding_turn);
    _terminal_retained_bytes -= target->second.retained_bytes;
    _terminal_targets.erase (target);
    return release;
}

bool raw_relocation_replay_coordinator_t::register_target (
  raw_relocation_target_registration_t registration)
{
    if (!nonzero (registration.relocation) || registration.target_attempt_generation == 0
        || !valid_coordinator (registration.coordinator)
        || registration.relocation_source_node_routing_id.empty ()
        || registration.relocation_source_node_generation == 0
        || registration.object.expected_authority_owner_generation == 0
        || !valid_relocation_object (registration.object) || !registration.stage)
        return false;
    try {
        return _lane
          .run ([this, registration = std::move (registration)] () mutable {
              auto target_key = key (registration.relocation,
                                     registration.target_attempt_generation, registration.object);
              return _targets
                .emplace (std::move (target_key), target_state_t{std::move (registration)})
                .second;
          })
          .get ();
    }
    catch (...) {
        return false;
    }
}

bool raw_relocation_replay_coordinator_t::unregister_target (
  const protocol::relocation_id_t &relocation,
  std::uint64_t target_attempt_generation,
  const protocol::relocation_object_t &object)
{
    const auto target_key = key (relocation, target_attempt_generation, object);
    if (!_lane
           .run ([this, &target_key] {
               const auto found = _targets.find (target_key);
               if (found == _targets.end () || found->second.removing)
                   return false;
               found->second.removing = true;
               found->second.closing = true;
               return true;
           })
           .get ())
        return false;
    std::unique_lock wait_lock (_activity_wait_mutex);
    _activity_changed.wait (wait_lock, [this, &target_key] {
        return _lane
          .run ([this, &target_key] {
              const auto current = _targets.find (target_key);
              return current == _targets.end () || current->second.active_stages == 0;
          })
          .get ();
    });
    return _lane
      .run ([this, &target_key] {
          const auto found = _targets.find (target_key);
          if (found == _targets.end () || found->second.active_stages != 0)
              return false;
          _targets.erase (found);
          return true;
      })
      .get ();
}

task_t<raw_relocation_replay_result_t>
raw_relocation_replay_coordinator_t::process (const mesh::service_mailbox_record_t &record)
{
    if (record.parts ().empty ())
        co_return raw_relocation_replay_result_t::invalid;
    try {
        const auto header = record.service_header ();
        if (header.kind == protocol::service_command_t::kRelocationData) {
            auto *data =
              std::get_if<protocol::relocation_data_t> (record.relocation_control.get ());
            co_return data ? process_data (record, *data) : raw_relocation_replay_result_t::invalid;
        }
        if (header.kind == protocol::service_command_t::kReplyRelay)
            co_return co_await process_reply_relay (
              record, protocol::read_reply_relay (record.service_control->record.reply_relay ()));
        if (header.kind == protocol::service_command_t::kReplyRelayAck)
            co_return co_await process_reply_relay_ack (
              record,
              protocol::read_reply_relay_ack (record.service_control->record.reply_relay_ack ()));
    }
    catch (const protocol::service_wire_error_t &) {
        co_return raw_relocation_replay_result_t::invalid;
    }
    co_return raw_relocation_replay_result_t::invalid;
}

raw_relocation_replay_result_t
raw_relocation_replay_coordinator_t::process_data (const mesh::service_mailbox_record_t &record,
                                                   protocol::relocation_data_t &data)
{
    const auto state_key = key (data.relocation, data.target_attempt_generation, data.object);
    target_activity_guard_t activity_guard (this, state_key);
    struct stage_work_t
    {
        raw_relocation_replay_result_t result = raw_relocation_replay_result_t::restore_failed;
        std::function<bool (protocol::relocation_data_t &)> stage;
        std::function<void (const protocol::relocation_data_t &)> rollback;
    };
    auto work =
      _lane
        .run ([this, &state_key, &record, &data] {
            stage_work_t work;
            const auto found = _targets.find (state_key);
            if (found == _targets.end ()) {
                work.result = raw_relocation_replay_result_t::not_registered;
                return work;
            }
            auto &state = found->second;
            const auto &registration = state.registration;
            if (registration.coordinator != data.coordinator
                || record.source_routing_id != registration.relocation_source_node_routing_id
                || record.source_node_generation != registration.relocation_source_node_generation
                || !frozen_matches_relocation_participant (data.record.record,
                                                           registration.object)) {
                work.result = raw_relocation_replay_result_t::stale_fence;
                return work;
            }
            if (state.closing || state.removing) {
                work.result = raw_relocation_replay_result_t::stale_fence;
                return work;
            }
            try {
                work.stage = registration.stage;
                work.rollback = registration.rollback;
                ++state.active_stages;
                work.result = raw_relocation_replay_result_t::applied;
            }
            catch (...) {
                work.result = raw_relocation_replay_result_t::restore_failed;
            }
            return work;
        })
        .get ();
    if (work.result != raw_relocation_replay_result_t::applied)
        return work.result;
    activity_guard.activate ();

    bool staged = false;
    try {
        staged = work.stage (data);
    }
    catch (...) {
        staged = false;
    }

    if (!staged) {
        if (work.rollback) {
            try {
                work.rollback (data);
            }
            catch (...) {
            }
        }
        return raw_relocation_replay_result_t::restore_failed;
    }
    return raw_relocation_replay_result_t::applied;
}

bool raw_relocation_replay_coordinator_t::register_terminal_target (
  raw_relocation_terminal_target_registration_t registration)
{
    const auto &relay = registration.relay;
    if (!nonzero (relay.relocation) || !nonzero (relay.operation)
        || !valid_coordinator (relay.coordinator) || !valid_source (registration.request_source)
        || relay.target_attempt_generation == 0 || relay.participant_id == 0 || relay.sequence == 0
        || relay.reply_route_id == 0 || !registration.persist_ack
        || !registration.persist_source_lease_expiry
        || (relay.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK
            && registration.application_reply)
        || (relay.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK
            && relay.failure_code == protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED))
        return false;
    const auto bytes = retained_bytes (registration);
    const auto registered =
      _lane
        .run ([this, &registration, bytes] {
            const terminal_target_key_t item_key{
              terminal_key (registration.relay.relocation, registration.relay.operation),
              registration.request_source};
            const auto existing = _terminal_targets.find (item_key);
            if (existing != _terminal_targets.end ())
                return existing->second.registration->relay == registration.relay
                       && existing->second.registration->request_source
                            == registration.request_source
                       && existing->second.registration->application_reply
                            == registration.application_reply;
            terminal_target_state_t state;
            state.registration = std::make_shared<raw_relocation_terminal_target_registration_t> (
              std::move (registration));
            state.retained_bytes = bytes;
            state.next_retry = clock_t::time_point::min ();
            _terminal_targets.emplace (item_key, std::move (state));
            _next_due.store (due_now, std::memory_order_release);
            _terminal_retained_bytes += bytes;
            return true;
        })
        .get ();
    if (registered)
        _transport->signal_activity ();
    return registered;
}

task_t<std::size_t>
raw_relocation_replay_coordinator_t::retry_terminal_relays (clock_t::time_point now)
{
    if (!due (now))
        return task_t<std::size_t> (result_t<std::size_t>::success (0));
    return retry_due_terminal_relays (now);
}

task_t<std::size_t>
raw_relocation_replay_coordinator_t::retry_due_terminal_relays (clock_t::time_point now)
{
    struct pending_send_t
    {
        terminal_target_key_t key;
        protocol::reply_relay_t relay;
        std::optional<protocol::application_payload_t> reply;
        decltype (raw_relocation_terminal_target_registration_t::prepare_delivery) prepare;
        std::weak_ptr<raw_relocation_terminal_target_registration_t> registration;
        bool holds_binding_turn;
    };
    auto pending =
      _lane
        .run ([this, now] {
            std::vector<pending_send_t> pending;
            for (auto &[item_key, state] : _terminal_targets) {
                if (state.acknowledging || state.next_retry > now)
                    continue;
                const auto &registered = *state.registration;
                pending.push_back ({item_key, registered.relay, registered.application_reply,
                                    registered.prepare_delivery, state.registration,
                                    static_cast<bool> (registered.binding_turn)});
                state.next_retry = now + _relay_retry_interval;
            }
            publish_next_due_on_lane ();
            return pending;
        })
        .get ();
    std::size_t sent = 0;
    for (auto &item : pending) {
        std::shared_ptr<const std::vector<std::vector<std::uint8_t>>> outbound;
        if (item.registration.expired ())
            continue;
        if (item.prepare) {
            const auto retire = [&] {
                _lane
                  .run ([this, &item] () -> std::function<bool ()> {
                      const auto found = _terminal_targets.find (item.key);
                      if (found == _terminal_targets.end () || item.registration.expired ()
                          || found->second.acknowledging)
                          return {};
                      auto release = erase_terminal_target_on_lane (found);
                      publish_next_due_on_lane ();
                      return release;
                  })
                  .get ();
            };
            raw_relocation_delivery_t delivery;
            try {
                delivery = item.prepare (item.relay, item.reply, outbound, item.holds_binding_turn);
            }
            catch (...) {
                retire ();
                throw;
            }
            if (delivery == raw_relocation_delivery_t::source_lease_expired) {
                (void) confirm_terminal_source_lease_expired (
                  item.relay.relocation, item.relay.operation, item.key.source);
                continue;
            }
            if (delivery == raw_relocation_delivery_t::already_confirmed) {
                retire ();
                continue;
            }
            if (delivery == raw_relocation_delivery_t::retry)
                continue;
        }
        try {
            // A retired registration is distinct from a live reply without a binding.
            // Recheck after Store I/O, on the same lane that parks the relay.
            const auto admitted =
              _lane
                .run ([this, &item] {
                    const auto found = _terminal_targets.find (item.key);
                    if (found == _terminal_targets.end () || item.registration.expired ()
                        || found->second.acknowledging)
                        return false;
                    const auto &turn = found->second.registration->binding_turn;
                    if (!turn || turn ())
                        return true;
                    found->second.next_retry = clock_t::time_point::max ();
                    publish_next_due_on_lane ();
                    return false;
                })
                .get ();
            if (!admitted)
                continue;
            auto delivery =
              outbound
                ? _transport->send_reply_relay_frames (item.key.source.node_routing_id, *outbound)
                : _transport->send_reply_relay (item.key.source.node_routing_id, item.relay,
                                                std::move (item.reply));
            if (co_await delivery) {
                ++sent;
                if (item.holds_binding_turn) {
                    _lane
                      .run ([this, &item] () -> std::function<bool ()> {
                          const auto found = _terminal_targets.find (item.key);
                          if (found == _terminal_targets.end () || item.registration.expired ())
                              return {};
                          return std::exchange (found->second.registration->binding_turn, {});
                      })
                      .get ();
                }
            }
        }
        catch (...) {
            // The durable target record remains registered for the next retry.
        }
    }
    co_return sent;
}

task_t<raw_relocation_replay_result_t> raw_relocation_replay_coordinator_t::process_reply_relay (
  const mesh::service_mailbox_record_t &record, const protocol::reply_relay_t &relay)
{
    auto release_ticket = [&record] () noexcept { record.outbound_ticket.reset (); };
    if (!_transport->authenticates_relocation_reply (record, relay.coordinator)) {
        release_ticket ();
        co_return raw_relocation_replay_result_t::stale_fence;
    }
    std::optional<protocol::application_payload_t> reply;
    const auto &wire = record.service_control->record.reply_relay ();
    if (wire.has_payload_descriptor ()) {
        const auto &descriptor = wire.payload_descriptor ();
        reply = protocol::application_payload_t::from_service_frame (
          descriptor.packet_name (), descriptor.content_type (), record.parts ()[1].copy ());
    }
    if ((relay.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK) != reply.has_value ()
        || (relay.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK
            && relay.failure_code == protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED)) {
        release_ticket ();
        co_return raw_relocation_replay_result_t::invalid;
    }

    const auto source = _transport->local_relocation_reply_source ();
    if (!source) {
        release_ticket ();
        co_return raw_relocation_replay_result_t::stale_fence;
    }
    if (record.outbound_ready && !record.outbound_ready->await_ready ())
        co_await *record.outbound_ready;
    const auto completed =
      _transport->complete_relocated_request (relay, reply, std::move (record.outbound_ticket));
    const protocol::reply_relay_ack_t ack{
      relay.relocation,
      relay.coordinator,
      relay.operation,
      relay.reply_route_id,
      *source,
      completed ? ::zlink::framework::service::v1::REPLY_RELAY_ACK_STATUS_TERMINAL_RECEIVED
                : ::zlink::framework::service::v1::REPLY_RELAY_ACK_STATUS_ALREADY_TERMINAL};
    try {
        if (!(co_await _transport->send_reply_relay_ack (record.source_routing_id, ack)))
            co_return raw_relocation_replay_result_t::transport_failed;
    }
    catch (...) {
        co_return raw_relocation_replay_result_t::transport_failed;
    }
    co_return completed ? raw_relocation_replay_result_t::terminal_received
                        : raw_relocation_replay_result_t::terminal_duplicate;
}

namespace
{
template <typename Persist> std::pair<bool, std::exception_ptr> persist_terminal (Persist persist)
{
    try {
        return {persist (), {}};
    }
    catch (const framework_exception_t &error) {
        if (detail::is_transient_error (error.kind ()))
            return {false, {}};
        return {false, std::current_exception ()};
    }
    catch (...) {
        return {false, std::current_exception ()};
    }
}
}

task_t<raw_relocation_replay_result_t>
raw_relocation_replay_coordinator_t::process_reply_relay_ack (
  const mesh::service_mailbox_record_t &record, const protocol::reply_relay_ack_t &ack)
{
    if (record.parts ().size () != 1)
        co_return raw_relocation_replay_result_t::invalid;
    const terminal_target_key_t item_key{terminal_key (ack.relocation, ack.operation),
                                         ack.request_source};
    struct ack_work_t
    {
        std::function<bool ()> release;
        raw_relocation_replay_result_t failure = raw_relocation_replay_result_t::not_registered;
        std::function<bool (protocol::reply_relay_ack_status_t)> persist;
        bool proceed = false;
    };
    auto work =
      _lane
        .run ([this, &item_key, &ack, &record] {
            ack_work_t work;
            const auto found = _terminal_targets.find (item_key);
            if (found == _terminal_targets.end ())
                return work;
            auto &state = found->second;
            const auto &registration = *state.registration;
            if (ack.relocation != registration.relay.relocation
                || ack.coordinator != registration.relay.coordinator
                || ack.operation != registration.relay.operation
                || ack.reply_route_id != registration.relay.reply_route_id
                || ack.request_source != registration.request_source
                || record.source_routing_id != registration.request_source.node_routing_id
                || record.source_node_generation != registration.request_source.node_generation) {
                work.failure = raw_relocation_replay_result_t::stale_fence;
                return work;
            }
            if (state.acknowledging) {
                work.failure = raw_relocation_replay_result_t::ack_ignored;
                return work;
            }
            state.acknowledging = true;
            work.persist = std::move (state.registration->persist_ack);
            work.proceed = true;
            return work;
        })
        .get ();
    if (!work.proceed)
        co_return work.failure;

    const auto [persisted, failure] = persist_terminal ([&] { return work.persist (ack.status); });
    const auto result = _lane
                          .run ([this, &item_key, persisted, &failure, &work] {
                              const auto found = _terminal_targets.find (item_key);
                              if (found == _terminal_targets.end ())
                                  return raw_relocation_replay_result_t::not_registered;
                              found->second.acknowledging = false;
                              _next_due.store (due_now, std::memory_order_release);
                              if (!persisted && !failure) {
                                  found->second.registration->persist_ack =
                                    std::move (work.persist);
                                  return raw_relocation_replay_result_t::persistence_failed;
                              }
                              work.release = erase_terminal_target_on_lane (found);
                              return raw_relocation_replay_result_t::relay_acknowledged;
                          })
                          .get ();
    work.release = {};
    if (failure)
        std::rethrow_exception (failure);
    if (result == raw_relocation_replay_result_t::persistence_failed)
        _transport->signal_activity ();
    co_return result;
}

bool raw_relocation_replay_coordinator_t::confirm_terminal_source_lease_expired (
  const protocol::relocation_id_t &relocation,
  const protocol::wire_operation_id_t &operation,
  const protocol::request_source_fence_t &exact_source)
{
    const terminal_target_key_t item_key{terminal_key (relocation, operation), exact_source};
    struct expiry_work_t
    {
        std::function<bool ()> release;
        std::function<bool ()> persist;
        bool proceed = false;
    };
    auto work = _lane
                  .run ([this, &item_key, &exact_source] {
                      expiry_work_t work;
                      const auto found = _terminal_targets.find (item_key);
                      if (found == _terminal_targets.end ()
                          || found->second.registration->request_source != exact_source
                          || found->second.acknowledging)
                          return work;
                      found->second.acknowledging = true;
                      work.persist =
                        std::move (found->second.registration->persist_source_lease_expiry);
                      work.proceed = true;
                      return work;
                  })
                  .get ();
    if (!work.proceed)
        return false;
    const auto [persisted, failure] = persist_terminal ([&] { return work.persist (); });
    bool retry_reactivated = false;
    const auto confirmed =
      _lane
        .run ([this, &item_key, persisted, &failure, &work, &retry_reactivated] {
            const auto found = _terminal_targets.find (item_key);
            if (found == _terminal_targets.end ())
                return false;
            found->second.acknowledging = false;
            _next_due.store (due_now, std::memory_order_release);
            if (!persisted && !failure) {
                found->second.registration->persist_source_lease_expiry = std::move (work.persist);
                retry_reactivated = true;
                return false;
            }
            work.release = erase_terminal_target_on_lane (found);
            return true;
        })
        .get ();
    work.release = {};
    if (failure)
        std::rethrow_exception (failure);
    if (retry_reactivated)
        _transport->signal_activity ();
    return confirmed;
}

void raw_relocation_replay_coordinator_t::resume_terminal_relay (
  const protocol::relocation_id_t &relocation,
  const protocol::wire_operation_id_t &operation,
  const protocol::request_source_fence_t &source)
{
    const terminal_target_key_t key{terminal_key (relocation, operation), source};
    const auto resume = [this, &key] {
        const auto found = _terminal_targets.find (key);
        if (found == _terminal_targets.end ()
            || found->second.next_retry != clock_t::time_point::max ())
            return false;
        found->second.next_retry = clock_t::time_point::min ();
        _next_due.store (due_now, std::memory_order_release);
        return true;
    };
    const bool resumed = _lane.is_on_lane () ? resume () : _lane.run (resume).get ();
    if (resumed)
        _transport->signal_activity ();
}

bool raw_relocation_replay_coordinator_t::due (clock_t::time_point now) const noexcept
{
    return now.time_since_epoch ().count () >= _next_due.load (std::memory_order_acquire);
}

void raw_relocation_replay_coordinator_t::publish_next_due_on_lane () const
{
    auto next = never_due;
    for (const auto &[key, state] : _terminal_targets) {
        if (!state.acknowledging)
            next = std::min (next, state.next_retry.time_since_epoch ().count ());
    }
    _next_due.store (next, std::memory_order_release);
}

std::optional<raw_relocation_replay_coordinator_t::clock_t::time_point>
raw_relocation_replay_coordinator_t::next_activity () const
{
    auto next = _next_due.load (std::memory_order_acquire);
    if (next == due_now) {
        _lane.run ([this] { publish_next_due_on_lane (); }).get ();
        next = _next_due.load (std::memory_order_acquire);
    }
    if (next == never_due)
        return std::nullopt;
    return clock_t::time_point (clock_t::duration (next));
}

std::size_t raw_relocation_replay_coordinator_t::pending_terminal_relays () const
{
    return _lane.run ([this] { return _terminal_targets.size (); }).get ();
}

std::size_t raw_relocation_replay_coordinator_t::terminal_retained_bytes () const
{
    return _lane.run ([this] { return _terminal_retained_bytes; }).get ();
}


} // namespace zlink::framework::runtime::stateful
