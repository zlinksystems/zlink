/* SPDX-License-Identifier: Elastic-2.0 */

#include "service_wire_validator.generated.hpp"
#include "runtime/mesh/mesh_node_runtime_internal.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_repository.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/protocol/actor_join_recovery_record.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/spots/join_settlement_test_probe.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/streams/stream_runtime.hpp"

#include <algorithm>
#include <chrono>
#include <limits>
#include <utility>

namespace wire_pb = ::zlink::framework::service::v1;

namespace zlink::framework::detail
{
using mesh_node_runtime_internal::send_relocation_data_task;

framework_error_kind_t classify_remote_actor_join_target_failure (
  const std::optional<runtime::protocol::pb::FrameworkErrorCode> &failure_code) noexcept
{
    return failure_code ? runtime::host::classify_relocation_failure_code (
                            static_cast<std::uint32_t> (*failure_code))
                        : framework_error_kind_t::internal_failure;
}

namespace
{

framework_error_kind_t remote_join_failure_kind (const std::exception &error)
{
    if (const auto *typed = dynamic_cast<const framework_exception_t *> (&error))
        return typed->kind ();
    return detail::is_cancellation_exception (error) ? framework_error_kind_t::shutting_down
                                                     : framework_error_kind_t::internal_failure;
}

std::string node_submit_target (const zlink::routing_id_t &node)
{
    return "mesh:node:" + node.to_hex ();
}

std::string channel_submit_target (const std::string &channel)
{
    return "mesh:channel:" + channel;
}

std::string spot_submit_target (const zlink::routing_id_t &node, const std::string &spot)
{
    return "mesh:spot:" + node.to_hex () + ":" + spot;
}

std::string actor_submit_target (const actor_ref_t &actor)
{
    return "mesh:actor:" + std::string (actor.node_rid ().value ()) + ":"
           + std::string (actor.actor_id ().value ()) + ":"
           + std::to_string (actor.object_generation ());
}

std::string send_ready_target (const host::send_ready_data_t &ready)
{
    using kind_t = host::send_ready_data_t::destination_kind_t;
    switch (ready.destination_kind) {
        case kind_t::node:
            return node_submit_target (ready.target_node_rid);
        case kind_t::channel:
            return channel_submit_target (ready.channel_name);
        case kind_t::spot:
            return spot_submit_target (ready.target_node_rid, ready.target_spot_id);
        case kind_t::actor:
        case kind_t::bound_session:
            return actor_submit_target (ready.target_actor);
    }
    return {};
}

} // namespace

void mesh_node_runtime_t::assign_remote_actor_join_operation_id (remote_actor_join_state_t &s)
{
    s.completion_operation_id_low =
      _state->next_join_completion_operation.fetch_add (1, std::memory_order_relaxed);
    // MeshNode lifecycle generations use 63 bits. The high bit separates
    // Deferred Join IDs from local operations that use the same generation.
    constexpr auto deferred_join_domain = std::uint64_t{1} << 63;
    s.completion_operation_id_high =
      _node->status ().lifecycle_generation () | deferred_join_domain;
}

task_t<actor_join_reply_t> mesh_node_runtime_t::fail_remote_actor_join (
  const remote_actor_join_state_t &s, const result_t<actor_join_reply_t> &r, std::string m)
{
    const auto failed = detail::propagate_failure<actor_join_reply_t> (r, std::move (m));
    if (s.route_resolver)
        runtime::invalidate_stale_spot_route (*s.route_resolver, s.target.spot_id, failed.error ());
    if (!s.completion_requested)
        co_return failed;
    const auto delivered = co_await deliver_actor_join (
      s.actor, s.completion_operation_id_high, s.completion_operation_id_low, failed, std::nullopt);
    co_return delivered ? failed
                        : detail::propagate_failure<actor_join_reply_t> (
                            delivered, "remote Actor Join failure completion callback failed");
}

task_t<actor_join_reply_t> mesh_node_runtime_t::join_remote_application_actor_to_spot (
  std::shared_ptr<remote_actor_join_state_t> s, std::optional<observed_spot_authority_t> observed)
{
    assign_remote_actor_join_operation_id (*s);
    const bool pre_admitted = s->admission_already_reserved
                              || spot_node_runtime_t (_state->spot_state)
                                   .reserved_actor_transfer_id (s->actor)
                                   .has_value ();
    if (!pre_admitted) {
        if (const auto rejected = co_await _state->spot_state->lane.run_task (
              [&] { return _state->spot_state->host_relocation_admission_rejection (); })) {
            co_return co_await fail_remote_actor_join (
              *s,
              result_t<actor_join_reply_t>::failure (
                *rejected, *rejected == framework_error_kind_t::shutting_down
                             ? "spot node is draining and rejects new actor joins"
                             : "spot node is relocating and rejects new actor joins"),
              "Actor Join rejected by host lifecycle state");
        }
    }
    // The source owns the policy in its immutable startup factory catalog.
    const auto &factories = _state->spot_state->actor_factories;
    const auto factory =
      factories.find (std::string (detail::actor_ref_access_t::actor_type (s->actor)));
    if (factory != factories.end ()
        && factory->second.relocation.kind == detail::factory_relocation_kind_t::disabled) {
        co_return co_await fail_remote_actor_join (
          *s,
          result_t<actor_join_reply_t>::failure (framework_error_kind_t::rejected,
                                                 "Actor relocation is disabled"),
          "Actor relocation is disabled");
    }
    if (observed) {
        co_return co_await admit_remote_application_actor_join_via_wire (std::move (s), *observed);
    }
    std::optional<result_t<actor_join_reply_t>> failure;
    try {
        co_return co_await admit_remote_application_actor_join (s);
    }
    catch (const framework_exception_t &) {
        failure.emplace (
          detail::result_access_t::failure<actor_join_reply_t> (std::current_exception ()));
    }
    catch (const std::exception &error) {
        failure.emplace (result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::internal_failure, error.what ()));
    }
    co_return co_await fail_remote_actor_join (*s, *failure, "remote Actor Join failed");
}

task_t<actor_join_reply_t> mesh_node_runtime_t::admit_remote_application_actor_join (
  std::shared_ptr<remote_actor_join_state_t> s)
{
    if (!_serializers || !s->source_spot) {
        co_return result_t<actor_join_reply_t>::failure (
          !_serializers ? framework_error_kind_t::protocol_error
                        : framework_error_kind_t::not_found,
          !_serializers ? "MeshNode serializers are not configured"
                        : "source Actor is not joined to a local Spot");
    }
    spot_node_runtime_t spot (_state->spot_state);
    const auto source_spot_generation =
      co_await spot.resolve_spot_version (_node->status ().routing_id (), *s->source_spot);
    if (!source_spot_generation) {
        const auto failed = result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::not_found, "source Spot generation is unavailable");
        co_return co_await fail_remote_actor_join (*s, failed,
                                                   "source Spot generation is unavailable");
    }
    s->source_spot_generation = source_spot_generation->object_generation;
    const auto source = co_await _node->resolve_actor_async (s->actor);
    if (!source || source->authority_owner_generation == 0) {
        const auto failed = result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::not_found, "source Framework Actor authority is unavailable");
        co_return co_await fail_remote_actor_join (
          *s, failed, "source Framework Actor authority is unavailable");
    }
    const auto source_owner = session_route_owner ();
    const auto source_status = _node->status ();
    if (!source_owner || source_owner->lease_generation <= 0
        || source_status.lifecycle_generation () == 0) {
        const auto failed = result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::unavailable, "source Actor Join authority fence is unavailable");
        co_return co_await fail_remote_actor_join (
          *s, failed, "source Actor Join authority fence is unavailable");
    }
    const auto correlation = (s->completion_operation_id_low << 1) | 1ULL;
    // Recovery encodes the transfer ID as a UUID, so use the same canonical handoff ID as the
    // wire Join path instead of the non-UUID reservation counter string.
    s->transfer_id = canonical_actor_join_handoff_id (
      source_status.routing_id ().to_bytes (), s->actor.actor_id ().value (),
      s->actor.object_generation (), source_status.lifecycle_generation (), correlation);
    s->source_actor = *source;
    s->actor_authority_owner_generation = source->authority_owner_generation;
    if (const auto ready = co_await runtime::await_result (await_actor_join_capture (*s)); !ready)
        co_return co_await fail_remote_actor_join (
          *s, detail::propagate_failure<actor_join_reply_t> (ready, "Actor Join capture preflight"),
          "Actor Join capture preflight failed");
    const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
      s->deadline - std::chrono::steady_clock::now ());
    runtime::messaging::client_call_codec_t codec;
    const auto request = spot_actor_admission_route_request_t{
      s->transfer_id,
      std::string (s->actor.node_rid ().value ()),
      std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (s->actor)),
      std::string (s->actor.actor_id ().value ()),
      s->actor.object_generation (),
      source_status.lifecycle_generation (),
      s->actor_authority_owner_generation,
      static_cast<std::uint64_t> (source_owner->lease_generation),
      s->completion_operation_id_high,
      s->completion_operation_id_low,
      *s->source_spot,
      s->target.spot_id,
      s->request.to_bytes (),
      s->target.object_generation,
      s->target.authority_owner_generation};
    const auto header =
      codec.create_envelope (runtime::messaging::message_kind_t::request, "spot",
                             spot_actor_admission_route_request_t::packet_name, remaining);
    auto encoded = codec.encode_envelope_parts (header, request, *_serializers);
    auto parts = co_await request_actor_join_spot_route (s->target, std::move (encoded), remaining);
    const auto reply = codec.decode_envelope_reply<spot_actor_admission_route_reply_t> (
      parts, *_serializers, "remote Actor admission reply is empty",
      "remote Actor admission reply decode failed", "ActorTransferAdmission");
    if (!reply)
        co_return co_await fail_remote_actor_join (
          *s,
          detail::propagate_failure<actor_join_reply_t> (reply, "remote Actor admission failed"),
          "remote Actor admission failed");
    // Older peers omit hasReply, so fall back to non-empty bytes for them.
    const bool has_reply = reply.value ().has_reply.value_or (!reply.value ().payload.empty ());
    if (!reply.value ().accepted) {
        const auto rejected = result_t<actor_join_reply_t>::success (
          actor_join_reply_t{1, s->actor, zlink::message_t::from (reply.value ().payload)});
        if (!s->completion_requested)
            co_return rejected;
        const auto delivered = co_await deliver_actor_join (
          s->actor, s->completion_operation_id_high, s->completion_operation_id_low, rejected,
          has_reply ? std::make_optional (rejected.value ().reply) : std::nullopt);
        co_return delivered ? rejected
                            : detail::propagate_failure<actor_join_reply_t> (
                                delivered, "remote Actor Join rejected completion callback failed");
    }
    s->admission_payload = has_reply ? reply.value ().payload : std::vector<std::uint8_t>{};
    s->admission_reply_content_type =
      has_reply ? std::string (runtime::protocol::framework_multipart_content_type_text ())
                : std::string{};
    co_return co_await seal_remote_application_actor_join (std::move (s));
}

task_t<bool>
mesh_node_runtime_t::abort_remote_actor_join_seal (std::shared_ptr<remote_actor_join_state_t> s)
{
    if (s->session_seal.checkpoints.empty ())
        co_return true;
    try {
        co_await abort_relocation_session_routes (s->session_seal);
        co_return !s->session_seal.recovery_required;
    }
    catch (...) {
        co_return false;
    }
}

namespace
{
std::string observed_spot_authority_key (const zlink::routing_id_t &target_node_rid,
                                         const std::string &target_spot_id,
                                         std::uint64_t object_generation)
{
    return target_node_rid.to_hex () + "|" + target_spot_id + "|"
           + std::to_string (object_generation);
}
} // namespace

void mesh_node_runtime_t::observe_spot_authority (const zlink::routing_id_t &target_node_rid,
                                                  const std::string &target_spot_id,
                                                  std::uint64_t object_generation,
                                                  std::uint64_t target_node_generation,
                                                  std::uint64_t authority_owner_generation,
                                                  std::uint64_t owner_lease_generation)
{
    if (target_spot_id.empty () || object_generation == 0 || target_node_generation == 0
        || authority_owner_generation == 0 || owner_lease_generation == 0)
        return;
    _observed_spot_authority_lane
      .run ([&] {
          _observed_spot_authorities[observed_spot_authority_key (
            target_node_rid, target_spot_id, object_generation)] = observed_spot_authority_t{
            target_node_generation, authority_owner_generation, owner_lease_generation};
      })
      .get ();
}

std::optional<mesh_node_runtime_t::observed_spot_authority_t>
mesh_node_runtime_t::observed_spot_authority (const zlink::routing_id_t &target_node_rid,
                                              const std::string &target_spot_id,
                                              std::uint64_t object_generation) const
{
    return _observed_spot_authority_lane
      .run ([&] () -> std::optional<observed_spot_authority_t> {
          const auto found = _observed_spot_authorities.find (
            observed_spot_authority_key (target_node_rid, target_spot_id, object_generation));
          if (found == _observed_spot_authorities.end ())
              return std::nullopt;
          return found->second;
      })
      .get ();
}

namespace
{
std::string negotiated_receive_chunk_limit_key (const actor_ref_t &actor)
{
    return std::string (actor.actor_id ().value ()) + ":"
           + std::to_string (actor.object_generation ());
}
} // namespace

void mesh_node_runtime_t::record_negotiated_receive_chunk_limit (const actor_ref_t &actor,
                                                                 std::uint32_t limit_bytes)
{
    _negotiated_receive_chunk_limit_lane
      .run ([&] {
          _negotiated_receive_chunk_limits[negotiated_receive_chunk_limit_key (actor)] =
            limit_bytes;
      })
      .get ();
}

std::optional<std::uint32_t>
mesh_node_runtime_t::negotiated_receive_chunk_limit_bytes (const actor_ref_t &actor) const
{
    return _negotiated_receive_chunk_limit_lane
      .run ([&] () -> std::optional<std::uint32_t> {
          const auto found =
            _negotiated_receive_chunk_limits.find (negotiated_receive_chunk_limit_key (actor));
          if (found == _negotiated_receive_chunk_limits.end ())
              return std::nullopt;
          return found->second;
      })
      .get ();
}

std::uint64_t mesh_node_runtime_t::negotiated_receive_chunk_limit_bytes (
  const std::vector<runtime::stateful::object_ref_t> &sources) const
{
    return _negotiated_receive_chunk_limit_lane
      .run ([&] {
          std::uint64_t negotiated = 0;
          for (const auto &source : sources) {
              if (source.kind != runtime::stateful::object_kind_t::actor)
                  continue;
              const auto found = _negotiated_receive_chunk_limits.find (
                source.key + ":" + std::to_string (source.object_generation));
              if (found != _negotiated_receive_chunk_limits.end () && found->second != 0) {
                  negotiated = negotiated == 0
                                 ? found->second
                                 : std::min<std::uint64_t> (negotiated, found->second);
              }
          }
          return negotiated;
      })
      .get ();
}

// actorJoin(28) originate fence-gate: only taken when (a) this node has
// explicitly observed the target Spot's authority fence via
// observe_spot_authority -- and (b) the target peer
// is admitted at exactly that observed lifecycle generation. The request
// correlation uses the source's sequence and must be nonzero.
task_t<actor_join_reply_t> mesh_node_runtime_t::admit_remote_application_actor_join_via_wire (
  std::shared_ptr<remote_actor_join_state_t> s, observed_spot_authority_t observed)
{
    if (!_serializers || !s->source_spot) {
        co_return result_t<actor_join_reply_t>::failure (
          !_serializers ? framework_error_kind_t::protocol_error
                        : framework_error_kind_t::not_found,
          !_serializers ? "MeshNode serializers are not configured"
                        : "source Actor is not joined to a local Spot");
    }
    const auto source = co_await _node->resolve_actor_async (s->actor);
    if (!source || source->authority_owner_generation == 0) {
        co_return co_await fail_remote_actor_join (
          *s,
          result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                 "source Framework Actor authority is unavailable"),
          "source Framework Actor authority is unavailable");
    }
    // The wire actor-route-fence's ownerLeaseGeneration fences the *local
    // node's* current lease (cpp analog of dotnet's _localOwnerLeaseGeneration
    // read at ActorJoinRequest send time), not a per-actor lease -- the JSON
    // admission path (spot_actor_admission_route_request_t) has no per-actor
    // lease field at this phase either.
    const auto local_owner = session_route_owner ();
    if (!local_owner || local_owner->lease_generation <= 0) {
        co_return co_await fail_remote_actor_join (
          *s,
          result_t<actor_join_reply_t>::failure (
            framework_error_kind_t::unavailable,
            "local owner lease is unavailable for wire Actor join"),
          "local owner lease is unavailable for wire Actor join");
    }
    const auto local = _node->status ();
    const auto correlation = (s->completion_operation_id_low << 1) | 1ULL;
    spot_node_runtime_t spot (_state->spot_state);
    const auto source_spot_generation =
      co_await spot.resolve_spot_version (local.routing_id (), *s->source_spot);
    if (!source_spot_generation) {
        co_return co_await fail_remote_actor_join (
          *s,
          result_t<actor_join_reply_t>::failure (framework_error_kind_t::not_found,
                                                 "source Spot generation is unavailable"),
          "source Spot generation is unavailable");
    }
    s->source_spot_generation = source_spot_generation->object_generation;
    s->source_actor = *source;
    s->actor_authority_owner_generation = source->authority_owner_generation;
    s->transfer_id = canonical_actor_join_handoff_id (
      local.routing_id ().to_bytes (), s->actor.actor_id ().value (), s->actor.object_generation (),
      local.lifecycle_generation (), correlation);
    if (const auto ready = co_await runtime::await_result (await_actor_join_capture (*s)); !ready)
        co_return co_await fail_remote_actor_join (
          *s, detail::propagate_failure<actor_join_reply_t> (ready, "Actor Join capture preflight"),
          "Actor Join capture preflight failed");
    const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
      s->deadline - std::chrono::steady_clock::now ());
    const runtime::protocol::actor_join_request_t wire_request{
      correlation,
      runtime::protocol::actor_route_fence_t{
        std::string (s->actor.actor_id ().value ()), s->actor.object_generation (),
        local.routing_id ().to_bytes (), local.lifecycle_generation (),
        source->authority_owner_generation,
        static_cast<std::uint64_t> (local_owner->lease_generation)},
      s->target_entry,
      runtime::protocol::spot_route_fence_t{
        s->target.spot_id, s->target.object_generation, s->target.node_rid.to_bytes (),
        observed.target_node_generation, observed.authority_owner_generation,
        observed.owner_lease_generation}};
    const auto payload =
      canonical_actor_join_application_payload (s->application_content_type, s->request);
    auto outcome = co_await _node->transport ().request_actor_join (
      s->target.node_rid.to_bytes (), wire_request, payload, remaining);
    if (!outcome.reply) {
        //  Spec 32 §5: classify instead of collapsing every failure to
        //  Unavailable — a malformed/identity-mismatched reply is
        //  ProtocolError, deadline expiry is DeadlineExceeded, and only a
        //  routing/transport loss is Unavailable.
        switch (outcome.failure) {
            case runtime::mesh::actor_join_wire_failure_t::protocol_error:
                co_return co_await fail_remote_actor_join (
                  *s,
                  result_t<actor_join_reply_t>::failure (
                    framework_error_kind_t::protocol_error,
                    "wire Actor join reply was malformed or identity-fenced"),
                  "wire Actor join reply was malformed or identity-fenced");
            case runtime::mesh::actor_join_wire_failure_t::deadline_exceeded:
                co_return co_await fail_remote_actor_join (
                  *s,
                  result_t<actor_join_reply_t>::failure (
                    framework_error_kind_t::deadline_exceeded,
                    "wire Actor join deadline elapsed before a reply"),
                  "wire Actor join deadline elapsed before a reply");
            case runtime::mesh::actor_join_wire_failure_t::shutting_down:
                co_return co_await fail_remote_actor_join (
                  *s,
                  result_t<actor_join_reply_t>::failure (
                    framework_error_kind_t::shutting_down,
                    "wire Actor join was cancelled during host shutdown"),
                  "wire Actor join was cancelled during host shutdown");
            case runtime::mesh::actor_join_wire_failure_t::unavailable:
            default:
                co_return co_await fail_remote_actor_join (
                  *s,
                  result_t<actor_join_reply_t>::failure (
                    framework_error_kind_t::unavailable,
                    "wire Actor join route or transport was unavailable"),
                  "wire Actor join route or transport was unavailable");
        }
    }
    const auto &tail = *outcome.reply;
    if (tail.header.terminal_result != wire_pb::REQUEST_TERMINAL_RESULT_OK) {
        const runtime::messaging::request_failure_mapper_t failure_mapper;
        const auto failure = failure_mapper.reply_header_exception (
          tail.header.terminal_result, tail.header.failure_code, "wire Actor join admission");
        co_return co_await fail_remote_actor_join (
          *s, detail::result_access_t::failure<actor_join_reply_t> (failure),
          "wire Actor join admission failed");
    }
    if (tail.join_result == runtime::protocol::actor_join_result_t::accepted
        && (!tail.spot || tail.spot->object_generation != s->target.object_generation)) {
        co_return co_await fail_remote_actor_join (
          *s,
          result_t<actor_join_reply_t>::failure (
            framework_error_kind_t::protocol_error,
            "wire Actor join reply target Spot generation does not match the resolved authority"),
          "wire Actor join reply target Spot generation does not match the resolved authority");
    }
    // Validate and unwrap the optional application reply before recording any
    // negotiated state: a malformed reply frame must fail the admission without
    // leaving a stale per-actor chunk-limit entry behind.
    std::vector<std::uint8_t> application_reply_payload;
    if (outcome.application_reply) {
        std::optional<std::string> reply_error;
        try {
            application_reply_payload =
              unwrap_canonical_actor_join_application_reply (*outcome.application_reply);
        }
        catch (const runtime::protocol::service_wire_error_t &error) {
            reply_error = error.what ();
        }
        if (reply_error) {
            co_return co_await fail_remote_actor_join (
              *s,
              result_t<actor_join_reply_t>::failure (framework_error_kind_t::protocol_error,
                                                     *reply_error),
              "wire Actor join application reply was malformed");
        }
    }
    if (tail.join_result == runtime::protocol::actor_join_result_t::accepted
        && tail.receive_chunk_limit_bytes != 0) {
        // The relocation callers consume this per-actor value when they plan
        // direct-transfer chunks for the admission this reply approved.
        record_negotiated_receive_chunk_limit (s->actor, tail.receive_chunk_limit_bytes);
    }
    if (tail.join_result == runtime::protocol::actor_join_result_t::rejected) {
        const auto rejected = result_t<actor_join_reply_t>::success (
          actor_join_reply_t{1, s->actor, zlink::message_t::from (application_reply_payload)});
        if (!s->completion_requested)
            co_return rejected;
        const auto delivered = co_await deliver_actor_join (
          s->actor, s->completion_operation_id_high, s->completion_operation_id_low, rejected,
          outcome.application_reply ? std::make_optional (rejected.value ().reply) : std::nullopt);
        co_return delivered ? rejected
                            : detail::propagate_failure<actor_join_reply_t> (
                                delivered, "remote Actor Join completion callback failed");
    }
    if (outcome.application_reply)
        s->admission_payload = std::move (application_reply_payload);
    s->admission_reply_content_type =
      outcome.application_reply
        ? std::string (runtime::protocol::framework_multipart_content_type_text ())
        : std::string{};
    co_return co_await seal_remote_application_actor_join (std::move (s));
}

task_t<void> mesh_node_runtime_t::await_actor_join_capture (const remote_actor_join_state_t &state)
{
    if (spot_node_runtime_t (_state->spot_state)
          .reserved_with_pending_relocation_request (state.actor))
        throw framework_exception_t (
          framework_error_kind_t::unavailable,
          "Actor Join cannot wait for captured request delivery in its own Actor turn");
    if (!_user_spot_store)
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "Actor relocation authority is unavailable");

    const auto key = runtime::actor_authority_key (state.actor.actor_id ().value ());
    const auto read = co_await _user_spot_store->read_authority (key);
    if (const auto *published = std::get_if<authority_snapshot_t> (&read)) {
        const auto previous = runtime::finishing_relocation (*published);
        const bool waited = co_await _node->await_previous_relocation_target (
          previous ? runtime::protocol::actor_join_relocation_id (previous->id)
                   : runtime::protocol::relocation_id_t{},
          previous ? previous->attempt_generation : 0, state.source_actor, state.deadline);
        if (previous || waited) {
            const auto current = co_await _user_spot_store->read_authority (key);
            if (const auto *snapshot = std::get_if<authority_snapshot_t> (&current);
                !snapshot || runtime::finishing_relocation (*snapshot))
                throw framework_exception_t (
                  framework_error_kind_t::unavailable,
                  "The previous relocation still holds the Actor authority publication");
        }
    }
    if (std::chrono::steady_clock::now () >= state.deadline)
        throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                     "Actor Join deadline elapsed before capture");
}

task_t<actor_join_reply_t> mesh_node_runtime_t::seal_remote_application_actor_join (
  std::shared_ptr<remote_actor_join_state_t> s)
{
    if (!_user_spot_store || s->target.mesh_name.empty () || s->target.node_generation == 0
        || s->target.owner.owner_id.empty () || s->target.owner.lease_generation <= 0) {
        co_return co_await fail_remote_actor_join (
          *s,
          result_t<actor_join_reply_t>::failure (
            framework_error_kind_t::unavailable,
            "target Actor relocation authority is unavailable"),
          "target Actor relocation authority is unavailable");
    }
    std::optional<result_t<actor_join_reply_t>> authority_lookup_error;
    try {
        const auto key = runtime::actor_authority_key (s->actor.actor_id ().value ());
        const auto read = co_await _user_spot_store->read_authority (key);
        if (_state->spot_state->host_draining ())
            throw framework_exception_t (framework_error_kind_t::shutting_down,
                                         "Actor Join interrupted by host shutdown");
        const auto *authority = std::get_if<authority_snapshot_t> (&read);
        const auto status = _node->status ();
        if (!authority || authority->allocation.state != placement_allocation_state_t::active
            || authority->allocation.object_kind != placement_object_kind_t::actor
            || runtime::finishing_relocation (*authority)
            || authority->object_generation != s->actor.object_generation ()
            || authority->authority_owner_generation != s->actor_authority_owner_generation
            || authority->allocation.target.node_rid.value () != s->source_actor.node_id
            || authority->allocation.target.node_lifecycle_generation
                 != status.lifecycle_generation ()
            || authority->owner.lease_generation <= 0 || authority->store_version.empty ()) {
            co_return co_await fail_remote_actor_join (
              *s,
              result_t<actor_join_reply_t>::failure (
                framework_error_kind_t::unavailable,
                "source Actor authority changed during Join admission"),
              "source Actor authority changed during Join admission");
        }
        const auto projection = runtime::decode_actor_authority_payload (
          authority->payload, authority->object_generation, s->actor.actor_id ().value ());
        if (!projection || projection->spot_id.empty () || projection->spot_generation == 0) {
            co_return co_await fail_remote_actor_join (
              *s,
              result_t<actor_join_reply_t>::failure (
                framework_error_kind_t::protocol_error,
                "source Actor Authority CurrentSpot is unavailable"),
              "source Actor Authority CurrentSpot is unavailable");
        }
        s->source_authority = *authority;
        // The authority payload can still describe the Actor's creation Spot
        // while local membership has already moved to another User Spot. The
        // source runtime captured the exact current membership before
        // relocation admission; retain that identity for the target's
        // one-way OnLeave notification.
        s->source_mesh_name = authority->allocation.target.mesh_name;
        s->source_owner_lease_generation =
          static_cast<std::uint64_t> (authority->owner.lease_generation);
        s->source_node_rid = status.routing_id ().to_bytes ();
        s->source_node_generation = status.lifecycle_generation ();
        bool target_descriptor_found = false;
        location_page_request_t page;
        do {
            const auto listed =
              co_await _user_spot_store->list_mesh_nodes (s->target.mesh_name, page);
            const auto descriptor = std::find_if (listed.items.begin (), listed.items.end (),
                                                  [s] (const mesh_node_descriptor_t &candidate) {
                                                      return candidate.rid == s->target.node_rid
                                                             && candidate.lifecycle_generation
                                                                  == s->target.node_generation;
                                                  });
            if (descriptor != listed.items.end ()) {
                if (descriptor->application_version < 0) {
                    co_return co_await fail_remote_actor_join (
                      *s,
                      result_t<actor_join_reply_t>::failure (
                        framework_error_kind_t::protocol_error,
                        "target descriptor applicationVersion is invalid"),
                      "target descriptor applicationVersion is invalid");
                }
                s->target_application_version =
                  static_cast<std::uint64_t> (descriptor->application_version);
                target_descriptor_found = true;
                break;
            }
            page.continuation_token = listed.continuation_token;
        } while (page.continuation_token);
        if (!target_descriptor_found) {
            co_return co_await fail_remote_actor_join (
              *s,
              result_t<actor_join_reply_t>::failure (
                framework_error_kind_t::unavailable,
                "target descriptor is unavailable for Actor Join relocation"),
              "target descriptor is unavailable for Actor Join relocation");
        }
    }
    catch (const std::exception &e) {
        authority_lookup_error =
          result_t<actor_join_reply_t>::failure (remote_join_failure_kind (e), e.what ());
    }
    if (authority_lookup_error)
        co_return co_await fail_remote_actor_join (*s, *authority_lookup_error,
                                                   "Actor relocation authority lookup failed");
    co_return co_await seal_remote_application_actor_join_call (std::move (s));
}

task_t<actor_join_reply_t> mesh_node_runtime_t::seal_remote_application_actor_join_call (
  std::shared_ptr<remote_actor_join_state_t> s)
{
    const auto now = std::chrono::steady_clock::now ();
    if (now >= s->deadline) {
        co_return co_await fail_remote_actor_join (
          *s,
          result_t<actor_join_reply_t>::failure (framework_error_kind_t::deadline_exceeded,
                                                 "bound Session relocation seal deadline elapsed"),
          "bound Session relocation seal deadline elapsed");
    }
    std::optional<result_t<actor_join_reply_t>> session_seal_error;
    try {
        const auto relocation = runtime::protocol::actor_join_relocation_id (s->transfer_id);
        const auto &authority = *s->source_authority;
        const runtime::protocol::relocation_coordinator_fence_t coordinator{
          authority.owner.owner_id, static_cast<std::uint64_t> (authority.owner.lease_generation),
          s->source_node_rid, s->source_node_generation, authority.store_version};
        s->relocation = relocation;
        s->relocation_coordinator = coordinator;
        const auto remaining =
          std::chrono::duration_cast<std::chrono::milliseconds> (s->deadline - now);
        auto completion =
          std::make_shared<task_completion_source_t<session_relocation_seal_outcome_t>> ();
        auto output = completion->task ();
        auto attempt =
          std::make_shared<task_t<session_relocation_seal_outcome_t>> (seal_bound_sessions (
            {{s->source_actor, authority}}, relocation, coordinator, s->target.node_rid,
            s->target.node_generation, remaining, s->deadline));
        detail::observe_task_completion (
          *attempt,
          [completion, attempt] (const result_t<session_relocation_seal_outcome_t> &settled) {
              completion->complete (settled);
          });
        s->session_seal = co_await output;
    }
    catch (const std::exception &e) {
        session_seal_error =
          result_t<actor_join_reply_t>::failure (remote_join_failure_kind (e), e.what ());
    }
    if (session_seal_error)
        co_return co_await fail_remote_actor_join (*s, *session_seal_error,
                                                   "bound Session relocation seal failed");
    if (s->session_seal.shutting_down) {
        co_return co_await fail_remote_actor_join (
          *s,
          result_t<actor_join_reply_t>::failure (
            framework_error_kind_t::shutting_down,
            "bound Session relocation seal was cancelled during host shutdown"),
          "bound Session relocation seal was cancelled during host shutdown");
    }
    if (!s->session_seal.completed || s->session_seal.checkpoints.size () > 1) {
        co_return co_await fail_remote_actor_join (
          *s,
          result_t<actor_join_reply_t>::failure (framework_error_kind_t::unavailable,
                                                 "bound Session relocation seal did not complete"),
          "bound Session relocation seal did not complete");
    }
    co_return co_await prepare_remote_application_actor_join (std::move (s));
}

task_t<actor_join_reply_t> mesh_node_runtime_t::prepare_remote_application_actor_join (
  std::shared_ptr<remote_actor_join_state_t> s)
{
    spot_node_runtime_t spot (_state->spot_state);
    /* The canonical relocation unit captures the Actor while sealing its
     * immutable envelope.  Only start the source move here; capturing now
     * would create a stale, unused snapshot and invoke Capture twice. */
    const auto prepared = co_await spot.transfer_actor_out (
      s->actor, s->transfer_id, s->actor_authority_owner_generation, *s->source_spot,
      s->source_spot_generation, s->target.node_rid, s->target.node_generation);
    if (!prepared) {
        const auto failed =
          detail::propagate_failure<actor_join_reply_t> (prepared, "Actor transfer-out failed");
        (void) co_await abort_remote_actor_join_seal (s);
        co_return co_await fail_remote_actor_join (*s, failed, "Actor transfer-out failed");
    }
    s->relocation_content_type = prepared.value ();
    auto *maintenance = _node->maintenance ();
    if (!maintenance || !s->source_authority || !s->source_spot) {
        spot.fail_remote_actor_transfer (s->actor, false);
        (void) co_await abort_remote_actor_join_seal (s);
        co_return co_await fail_remote_actor_join (
          *s,
          result_t<actor_join_reply_t>::failure (
            framework_error_kind_t::not_configured,
            "canonical Actor Join relocation runtime is unavailable"),
          "canonical Actor Join relocation runtime is unavailable");
    }
    auto recovery = runtime::protocol::make_actor_join_recovery_record (
      s->relocation, runtime::protocol::actor_join_relocation_id (s->transfer_id),
      {s->completion_operation_id_high, s->completion_operation_id_low}, s->completion_requested,
      {s->relocation_coordinator.owner_id, s->relocation_coordinator.lease_generation,
       s->source_node_rid, s->source_node_generation},
      s->relocation_coordinator);
    auto &metadata = *recovery.payload.mutable_metadata ();
    metadata.set_actor_id (s->actor.actor_id ().value ());
    metadata.set_actor_type (::zlink::framework::detail::actor_ref_access_t::actor_type (s->actor));
    metadata.set_source_spot_id (std::string (*s->source_spot));
    metadata.set_actor_generation (s->actor.object_generation ());
    metadata.set_actor_authority_owner_generation (s->actor_authority_owner_generation);
    metadata.set_actor_node_generation (s->source_node_generation);
    metadata.set_expected_owner_lease_generation (s->source_owner_lease_generation);
    metadata.set_relocation_content_type (s->relocation_content_type);
    metadata.set_request_content_type (s->application_content_type.empty ()
                                         ? std::string (stream_content_type (stream_codec_t::raw))
                                         : s->application_content_type);
    metadata.set_reservation_token (s->transfer_id);
    metadata.set_reserved_payload_bytes (runtime::protocol::actor_join_reserved_payload_bytes (
      s->request.size (), s->relocation_content_type));
    metadata.set_target_spot_id (s->target.spot_id);
    const auto target_rid = s->target.node_rid.to_bytes ();
    metadata.set_target_node_rid (target_rid.data (), target_rid.size ());
    metadata.set_target_node_generation (s->target.node_generation);
    metadata.set_target_spot_generation (s->target.object_generation);
    metadata.set_target_authority_owner_generation (s->actor_authority_owner_generation);
    metadata.set_target_spot_authority_owner_generation (s->target.authority_owner_generation);
    recovery.payload.set_request (s->request.data (), s->request.size ());
    if (!s->admission_reply_content_type.empty ())
        recovery.payload.set_reply_content_type (s->admission_reply_content_type);
    if (!s->admission_payload.empty ())
        recovery.payload.set_reply (s->admission_payload.data (), s->admission_payload.size ());
    const runtime::protocol::relocation_object_t object{
      runtime::protocol::relocation_object_kind_t::actor, metadata.actor_type (),
      metadata.actor_id (), metadata.actor_generation (),
      metadata.actor_authority_owner_generation ()};
    runtime::protocol::frozen_record_t recovery_frozen;
    std::string recovery_encode_error;
    try {
        recovery_frozen =
          runtime::protocol::encode_actor_join_recovery_saved_work (std::move (recovery));
    }
    catch (const std::exception &error) {
        recovery_encode_error = error.what ();
    }
    if (!recovery_encode_error.empty ()) {
        spot.fail_remote_actor_transfer (s->actor, false);
        (void) co_await abort_remote_actor_join_seal (s);
        co_return co_await fail_remote_actor_join (
          *s,
          result_t<actor_join_reply_t>::failure (framework_error_kind_t::protocol_error,
                                                 recovery_encode_error),
          "Actor Join recovery encode failed");
    }

    std::vector<runtime::stateful::relocation_session_binding_t> session_bindings;
    session_bindings.reserve (s->session_seal.checkpoints.size ());
    for (const auto &checkpoint : s->session_seal.checkpoints)
        session_bindings.push_back (make_session_binding (checkpoint));
    const auto target_route = [this, s] {
        return _node->transport ().peer_route (s->target.node_rid.to_bytes (),
                                               s->target.node_generation);
    };
    runtime::stateful::eligible_relocation_unit_t::canonical_wire_context_t wire{
      .relocation = s->relocation,
      .target_attempt_generation = runtime::stateful::first_target_attempt_generation,
      .coordinator = s->relocation_coordinator,
      .target_node_routing_id = s->target.node_rid.to_bytes (),
      .target_node_generation = s->target.node_generation,
      .application_version = s->target_application_version,
      .actor_target_spot =
        runtime::stateful::actor_relocation_spot_t{s->target.spot_id, s->target.object_generation,
                                                   s->target_entry
                                                     ? runtime::actor_authority_spot_kind_t::entry
                                                     : runtime::actor_authority_spot_kind_t::user},
      .session_bindings = std::move (session_bindings),
      .augment_frozen =
        [object, recovery_frozen = std::move (recovery_frozen)] (
          std::vector<runtime::stateful::frozen_object_state_t> &participants) {
            const auto actor = std::find_if (
              participants.begin (), participants.end (), [&object] (const auto &candidate) {
                  return candidate.owner.kind == runtime::stateful::object_kind_t::actor
                         && candidate.owner.key == object.object_id
                         && candidate.owner.object_generation == object.object_generation
                         && candidate.owner.authority_owner_generation
                              == object.expected_authority_owner_generation;
              });
            if (actor == participants.end ())
                return false;
            actor->pending_application.push_back (runtime::stateful::turn_record_t{
              .frozen_record = runtime::protocol::freeze_saved_record (recovery_frozen)});
            return true;
        },
      .abort_session_routes = [this, s] () -> task_t<void> {
          (void) co_await abort_remote_actor_join_seal (s);
      },
      .prepare_target = [this, s,
                         object] (const std::vector<runtime::stateful::frozen_object_state_t> &,
                                  const runtime::stateful::relocation_payload_manifest_t &manifest)
        -> task_t<runtime::stateful::relocation_prepare_result_t> {
          co_return co_await _node->prepare_relocation_remote (
            s->target.node_rid,
            runtime::protocol::relocation_prepare_t{
              s->relocation,
              runtime::stateful::first_target_attempt_generation,
              s->relocation_coordinator,
              {s->target.node_rid.to_bytes (), s->target.node_generation, s->target.owner.owner_id,
               static_cast<std::uint64_t> (s->target.owner.lease_generation)},
              runtime::protocol::pb::RELOCATION_ROLE_SOURCE,
              object,
              s->source_node_rid,
              s->source_node_generation,
              manifest.total_length,
              manifest.chunk_count,
              manifest.checksum_crc32c,
              s->target_application_version,
              s->deadline_unix_ms},
            s->timeout);
      },
      .send_state_chunk = [this,
                           s] (const runtime::protocol::relocation_state_t &chunk) -> task_t<bool> {
          co_return co_await _node->transport ().send_relocation_control (
            s->target.node_rid.to_bytes (), chunk);
      },
      .send_state_chunk_result = [this, s] (const runtime::protocol::relocation_state_t &chunk)
        -> task_t<zlink::submit_result_t> {
          co_return co_await _node->transport ().send_relocation_control_result (
            s->target.node_rid.to_bytes (), chunk);
      },
      .send_relocation_data =
        [this, s] (const std::vector<runtime::protocol::relocation_data_t> &records,
                   const runtime::stateful::relocation_ingress_batch_t &) -> task_t<bool> {
          return send_relocation_data_task (_node, s->target.node_rid.to_bytes (), records);
      },
      .send_application =
        [this, target = s->target] (const runtime::stateful::object_ref_t &owner,
                                    const runtime::stateful::turn_record_t &record,
                                    std::optional<std::uint64_t> target_authority_generation) {
            _node->forward_relocation_application (
              owner, record, target.node_rid.to_bytes (), target.node_generation,
              static_cast<std::uint64_t> (target.owner.lease_generation),
              default_request_timeout (), target_authority_generation);
        },
      .send_cutover = [this,
                       s] (const runtime::protocol::relocation_cutover_t &cutover) -> task_t<bool> {
          co_return co_await _node->cutover_relocation_remote (s->target.node_rid, cutover);
      },
      .restore_deadline = s->deadline,
      .observe_target_actor_leave =
        [this, s] () -> task_t<std::optional<std::chrono::steady_clock::time_point>> {
          spot_node_runtime_t spot (_state->spot_state);
          co_return co_await spot.observe_target_actor_leave (
            s->actor, s->transfer_id, *s->source_spot, s->source_spot_generation,
            s->actor_authority_owner_generation, s->target.node_rid.to_bytes (),
            s->target.node_generation, s->source_node_generation);
      },
      .target_route = target_route,
      .abort_target_before_cutover = [] { return true; },
      .before_source_preserved_resume =
        [this,
         s] (const runtime::stateful::source_relocation_settlement_t &settled) -> task_t<void> {
          if (settled.outcome != runtime::stateful::relocation_authority_t::source_preserved
              || !s->completion_requested)
              co_return;
          const auto failures = _state->spot_state->runtime_failures ();
          try {
              spot_node_runtime_t spot (_state->spot_state);
              const auto source = s;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
              if (before_preserved_join_delivery)
                  co_await before_preserved_join_delivery ();
#endif
              const actor_join_failed_t completion{
                source->completion_operation_id_high, source->completion_operation_id_low,
                settled.preserve_failure_kind.value_or (framework_error_kind_t::deadline_exceeded)};
              if (spot.actor_uses_spot_execution_gate (source->actor)) {
                  // Post ahead of the retained replay prefix without waiting on the sealed gate.
                  auto delivery = spot.deliver_actor_join_completion (
                    source->actor, completion,
                    "Actor Join stopped after source preserved ownership");
                  detail::observe_task_terminal (
                    delivery, [failures] (const result_t<result_t<void>> &result) {
                        if (auto failure =
                              result ? result.value ().exception () : result.exception ())
                            failures->report (std::move (failure));
                    });
                  co_return;
              }
              auto delivered = co_await spot.deliver_actor_join_completion (
                source->actor, completion, "Actor Join stopped after source preserved ownership");
              if (!delivered)
                  failures->report (delivered.exception ());
          }
          catch (...) {
              failures->report (std::current_exception ());
          }
          co_return;
      }};
    configure_relocation_metric_context (wire, s->source_actor.kind, object.stable_type);
    const auto inventory_digest =
      runtime::stateful::maintenance_runtime_t::compute_inventory_digest ({s->source_actor});
    auto preparation = co_await maintenance->relocate_to_ready (
      s->source_actor, s->target.node_rid.to_string (),
      {s->target.owner.owner_id, s->target.owner.lease_generation},
      runtime::protocol::service_wire::BOUNDS.relocationEnvelopeBytes, inventory_digest, wire, {},
      negotiated_receive_chunk_limit_bytes (s->actor).value_or (
        detail::spot_actor_join_advertised_receive_chunk_limit_bytes));
    const auto target_actor = ::zlink::framework::detail::actor_ref_access_t::make (
      node_rid_t::from_string (s->target.node_rid.to_string ()),
      std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (s->actor)),
      std::string (s->actor.actor_id ().value ()), s->actor.object_generation (),
      std::string (s->actor.mesh_name ()));
    if (const auto *failed = std::get_if<runtime::stateful::relocation_result_t> (&preparation)) {
        const auto cleanup = co_await runtime::await_result (
          settle_remote_application_actor_join_source (s, *failed, target_actor));
        co_return co_await fail_remote_actor_join (
          *s,
          detail::propagate_failure<actor_join_reply_t> (cleanup, "Actor Join preparation failed"),
          "Actor Join preparation failed");
    }
    const auto cleanup =
      std::get<runtime::stateful::relocation_source_cleanup_t> (std::move (preparation));
    co_return actor_join_reply_t{
      actor_join_reply_t::relayed, target_actor, zlink::message_t::from (s->admission_payload),
      [this, s, cleanup, target_actor] {
          return [] (mesh_node_runtime_t *self, std::shared_ptr<remote_actor_join_state_t> source,
                     runtime::stateful::relocation_source_cleanup_t settle,
                     actor_ref_t target) -> task_t<void> {
              // The relayed Join owns source cleanup through authority settlement.
              // Keep the accepted work in the host drain barrier while it runs.
              struct finish_work_t
              {
                  mesh_node_runtime_t &node;
                  ~finish_work_t () { node.application_work_finished (); }
              };
              constexpr auto unsettled_error = framework_error_kind_t::unavailable;
              constexpr auto unsettled_message = "Actor Join authority unsettled at stop deadline";
              const auto failures = self->_state->spot_state->runtime_failures ();
              self->_active_application_callbacks.fetch_add (1, std::memory_order_relaxed);
              const finish_work_t finish_work{*self};
              try {
                  auto relocated = co_await settle ();
                  if (relocated.reason
                      != runtime::stateful::relocation_reason_t::authority_unsettled_at_stop) {
                      co_await self->settle_remote_application_actor_join_source (
                        std::move (source), std::move (relocated), std::move (target));
                      co_return;
                  }
                  // Membership §4 and §11: the target may have already delivered
                  // Accepted. Leave the source sealed and report only the diagnostic.
                  spot_node_runtime_t spot (self->_state->spot_state);
                  co_await spot.discard_source_actor_leaves (source->actor);
                  detail::message_flow_tracer_t (self->_state->spot_state->dispatch)
                    .trace (message_flow_outcome_t::dropped, message_flow_result_t::failed, [&] {
                        return message_flow_event_t{
                          .outcome = message_flow_outcome_t::dropped,
                          .surface = dispatch_error_surface_t::spot_actor,
                          .message_kind = dispatch_message_kind_t::actor_request,
                          .packet_name = "JoinSpot",
                          .correlation_id = std::to_string (source->completion_operation_id_high)
                                            + ":"
                                            + std::to_string (source->completion_operation_id_low),
                          .actor_id = std::string (source->actor.actor_id ().value ()),
                          .error_reason = dispatch_error_reason_t::handler_exception,
                          .error_action = dispatch_error_action_t::drop,
                          .exception = std::make_exception_ptr (
                            framework_exception_t (unsettled_error, unsettled_message)),
                          .result = message_flow_result_t::failed,
                          .reason = message_flow_reason_t::shutdown};
                    });
              }
              catch (...) {
                  failures->report (std::current_exception ());
                  throw;
              }
              // Keep the gateway's source reference when settlement ends without a commit.
              const auto failure = std::make_exception_ptr (framework_exception_t (
                unsettled_error, "Actor Join authority unsettled at stop deadline for "
                                   + actor_submit_target (source->actor)));
              std::rethrow_exception (failure);
          }(this, s, cleanup, target_actor);
      }};
}

task_t<void> mesh_node_runtime_t::settle_remote_application_actor_join_source (
  std::shared_ptr<remote_actor_join_state_t> s,
  runtime::stateful::relocation_result_t relocated,
  actor_ref_t target_actor)
{
    spot_node_runtime_t spot (_state->spot_state);
    if (relocated.terminal != runtime::stateful::relocation_terminal_t::completed) {
        const auto data_lost =
          relocated.terminal == runtime::stateful::relocation_terminal_t::data_lost
          || relocated.reason == runtime::stateful::relocation_reason_t::checksum_mismatch;
        const auto authority_lost =
          data_lost
          || relocated.reason == runtime::stateful::relocation_reason_t::owner_lease_expired
          || relocated.reason == runtime::stateful::relocation_reason_t::authority_missing;
        const auto source_preserved =
          !authority_lost
          && relocated.settlement.outcome
               == runtime::stateful::relocation_authority_t::source_preserved;
        if (authority_lost) {
            const runtime::protocol::actor_route_fence_t source_fence{
              std::string (s->actor.actor_id ().value ()),
              s->actor.object_generation (),
              s->source_node_rid,
              s->source_node_generation,
              s->actor_authority_owner_generation,
              s->source_owner_lease_generation};
            co_await spot.fast_fail_reconcile_backlog (
              s->actor,
              std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (s->actor))
                + ":" + std::string (s->actor.actor_id ().value ()),
              source_fence);
        } else {
            spot.fail_remote_actor_transfer (s->actor, false);
        }
        (void) co_await abort_remote_actor_join_seal (s);
        const auto failure_kind =
          data_lost        ? framework_error_kind_t::data_lost
          : authority_lost ? framework_error_kind_t::unavailable
          : relocated.target_failure_code
            ? classify_remote_actor_join_target_failure (relocated.target_failure_code)
          : source_preserved ? framework_error_kind_t::deadline_exceeded
                             : framework_error_kind_t::internal_failure;
        throw framework_exception_t (
          failure_kind,
          "canonical Actor Join relocation did not complete (terminal="
            + std::to_string (static_cast<int> (relocated.terminal))
            + ", reason=" + std::to_string (static_cast<int> (relocated.reason)) + ")"
            + (relocated.reason == runtime::stateful::relocation_reason_t::authority_missing
                 ? ": authority missing"
                 : ""));
    }
    co_await clear_relocation_session_terminals (s->session_seal);
    const auto followed = relocated.settlement.follow_generations.find (
      std::pair{s->source_actor.kind, s->source_actor.key});
    s->committed_actor_authority_owner_generation =
      followed == relocated.settlement.follow_generations.end ()
        ? std::nullopt
        : std::optional<std::uint64_t>{followed->second};
    co_await finalize_remote_application_actor_join (std::move (s), std::move (target_actor));
    co_return;
}

task_t<void> mesh_node_runtime_t::finalize_remote_application_actor_join (
  std::shared_ptr<remote_actor_join_state_t> s, actor_ref_t target_actor)
{
    spot_node_runtime_t spot (_state->spot_state);
    const auto source =
      runtime::protocol::actor_route_fence_t{std::string (s->actor.actor_id ().value ()),
                                             s->actor.object_generation (),
                                             s->source_node_rid,
                                             s->source_node_generation,
                                             s->actor_authority_owner_generation,
                                             s->source_owner_lease_generation};
    const auto target = runtime::protocol::relocation_target_fence_t{
      s->target.node_rid.to_bytes (), s->target.node_generation, s->target.owner.owner_id,
      static_cast<std::uint64_t> (s->target.owner.lease_generation)};
    co_await spot.complete_remote_actor_transfer (
      s->actor, target_actor,
      {node_rid_t::from_string (s->target.node_rid.to_string ()),
       spot_id_t (s->target.spot_id),
       {}},
      source, target, s->committed_actor_authority_owner_generation, s->transfer_id);
    co_return;
}

result_t<std::shared_ptr<deferred_barrier_t>>
mesh_node_runtime_t::reserve_application_actor_join_barrier (const actor_ref_t &actor)
{
    spot_node_runtime_t spot_runtime (_state->spot_state);
    if (!spot_runtime.actor_spot (actor)) {
        return result_t<std::shared_ptr<deferred_barrier_t>>::failure (
          framework_error_kind_t::not_found, "Deferred Actor join source runtime was not found");
    }
    return spot_runtime.reserve_actor_join_barrier (actor,
                                                    _node->has_pending_relocation_requests (actor));
}

result_t<actor_join_reply_t> mesh_node_runtime_t::actor_join_reply_from_completion (
  const host::receive_record_t &record,
  const std::vector<zlink::message_t> &parts,
  const actor_ref_t &actor,
  const std::shared_ptr<mesh_node_builder_state_t> &state)
{
    if (record.join_completion && !*record.join_completion)
        return detail::propagate_failure<actor_join_reply_t> (*record.join_completion,
                                                              "Local Actor join failed");
    if (record.terminal_result != wire_pb::REQUEST_TERMINAL_RESULT_OK) {
        //  Spec 32-framework-error-model:119-136 — a Framework failure carried
        //  on the completion (prerequisite or post-accept commit failure) is
        //  not an application rejection; classify it via the shared wire
        //  mapper instead of returning typed Rejected.
        const runtime::messaging::request_failure_mapper_t failure_mapper;
        const auto failure = failure_mapper.reply_header_exception (
          static_cast<std::uint32_t> (record.terminal_result),
          static_cast<std::uint32_t> (record.failure_errno), "Local Actor join");
        return detail::result_access_t::failure<actor_join_reply_t> (
          detail::with_error_origin (failure, detail::error_origin_t::framework));
    }
    if (!record.join_completion) {
        return result_t<actor_join_reply_t>::failure (
          framework_error_kind_t::protocol_error,
          "Actor Spot completion did not carry a join result (terminal result "
            + std::to_string (record.terminal_result) + ", errno "
            + std::to_string (record.failure_errno) + ")");
    }
    const auto &joined = record.join_completion->value ();
    const bool has_reply = !parts.empty ();
    const auto reply = has_reply ? parts.front () : zlink::message_t{};
    if (joined.join_result == host::join_admission_t::rejected) {
        return result_t<actor_join_reply_t>::success (
          actor_join_reply_t{1, actor, reply, {}, has_reply});
    }
    const auto &native = joined.current_actor;
    state->spot_state->lane
      .run ([&] {
          ++state->spot_state
              ->core_actor_membership_epochs[std::string (actor.actor_id ().value ())];
      })
      .get ();
    return result_t<actor_join_reply_t>::success (actor_join_reply_t{
      0,
      ::zlink::framework::detail::actor_ref_access_t::make (
        native.node_rid (),
        std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor)),
        std::string (native.actor_id ().value ()), native.object_generation (),
        std::string (native.mesh_name ())),
      reply,
      {},
      has_reply});
}
} // namespace zlink::framework::detail
