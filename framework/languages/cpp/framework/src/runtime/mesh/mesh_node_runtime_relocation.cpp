/* SPDX-License-Identifier: Elastic-2.0 */

#include "service_wire_validator.generated.hpp"
#include "runtime/mesh/mesh_node_runtime_internal.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/utils/relocation_id_generator.hpp"

#include <algorithm>
#include <chrono>
#include <utility>

namespace zlink::framework::detail
{
namespace mesh_node_runtime_internal
{
task_t<bool>
send_relocation_data_task (std::shared_ptr<runtime::host::public_host_runtime_t> node,
                           std::vector<std::uint8_t> target,
                           const std::vector<runtime::protocol::relocation_data_t> &records)
{
    for (const auto &record : records) {
        if (!co_await node->transport ().send_relocation_control (target, record))
            co_return false;
    }
    co_return true;
}
} // namespace mesh_node_runtime_internal

using mesh_node_runtime_internal::send_relocation_data_task;

namespace
{

runtime::relocation_id_generator_t &relocation_ids ()
{
    static runtime::relocation_id_generator_t value;
    return value;
}

} // namespace

task_t<mesh_node_runtime_t::session_relocation_seal_outcome_t>
mesh_node_runtime_t::seal_bound_sessions (
  std::vector<std::pair<runtime::stateful::object_ref_t, authority_snapshot_t>> participants,
  runtime::protocol::relocation_id_t relocation,
  runtime::protocol::relocation_coordinator_fence_t coordinator,
  zlink::routing_id_t target_node,
  std::uint64_t target_node_generation,
  std::chrono::milliseconds timeout,
  std::chrono::steady_clock::time_point operation_deadline,
  runtime::foundation::operation_scope_t scope)
{
    using runtime::foundation::operation_terminal_t;
    session_relocation_seal_outcome_t outcome;
    if (!_bound_session_relocation_resolver) {
        outcome.completed = true;
        co_return outcome;
    }
    if (!_node || timeout <= std::chrono::milliseconds::zero ())
        co_return outcome;

    const auto abort_prepared = [&] () -> task_t<bool> {
        if (outcome.checkpoints.empty ())
            co_return true;
        co_return co_await abort_bound_sessions (outcome.checkpoints);
    };

    const auto report_resolver_failure = [this] (const runtime::stateful::object_ref_t &source) {
        message_flow_tracer_t (_state->spot_state->dispatch)
          .trace (message_flow_outcome_t::completed, message_flow_result_t::failed, [&] {
              return message_flow_event_t{.outcome = message_flow_outcome_t::completed,
                                          .surface = dispatch_error_surface_t::actor_relocation,
                                          .message_kind = dispatch_message_kind_t::control,
                                          .source_rid = source.node_id,
                                          .actor_id = source.key,
                                          .exception = std::current_exception (),
                                          .mesh_name = _state->mesh_name,
                                          .reason = message_flow_reason_t::location_unavailable};
          });
    };

    for (const auto &[source, authority] : participants) {
        if (source.kind != runtime::stateful::object_kind_t::actor)
            continue;

        std::optional<bound_session_relocation_route_t> session;
        bool resolver_failed = false;
        try {
            session = co_await _bound_session_relocation_resolver (source);
        }
        catch (...) {
            report_resolver_failure (source);
            resolver_failed = true;
        }
        if (resolver_failed) {
            outcome.recovery_required = !co_await abort_prepared ();
            co_return outcome;
        }
        if (!session)
            continue;
        if (session->session_owner_node.to_bytes ().empty ()
            || session->session_owner_node_generation == 0
            || session->session_owner.owner_id.empty ()
            || session->session_owner.lease_generation <= 0 || session->session.to_bytes ().empty ()
            || session->binding_generation == 0
            || authority.object_generation != source.object_generation
            || authority.authority_owner_generation != source.authority_owner_generation
            || authority.owner.owner_id.empty () || authority.owner.lease_generation <= 0) {
            outcome.recovery_required = !co_await abort_prepared ();
            co_return outcome;
        }

        const runtime::protocol::session_relocation_seal_t seal{
          relocation,
          coordinator,
          runtime::protocol::pb::RELOCATION_ROLE_SOURCE,
          {source.key, source.object_generation, coordinator.node_routing_id,
           coordinator.node_generation, source.authority_owner_generation,
           static_cast<std::uint64_t> (authority.owner.lease_generation)},
          session->session_owner_node.to_bytes (),
          session->session_owner_node_generation,
          session->session_owner.owner_id,
          static_cast<std::uint64_t> (session->session_owner.lease_generation),
          session->session.to_bytes (),
          session->binding_generation,
          target_node.to_bytes (),
          target_node_generation};

        struct completion_t
        {
            operation_terminal_t terminal = operation_terminal_t::transport_failed;
            std::optional<host::session_relocation_seal_result_t> result;
        };
        auto completion = std::make_shared<task_completion_source_t<completion_t>> ();
        auto completion_task = completion->task ();
        bool submitted = false;
        try {
            submitted = co_await _node->seal_session_remote (
              session->session_owner_node, seal, timeout, operation_deadline,
              [completion] (operation_terminal_t terminal,
                            std::optional<host::session_relocation_seal_result_t> result) {
                  completion->complete (
                    result_t<completion_t>::success ({terminal, std::move (result)}));
              },
              scope);
        }
        catch (...) {
            submitted = false;
        }
        if (!submitted) {
            outcome.recovery_required = !co_await abort_prepared ();
            co_return outcome;
        }
        const auto completed = co_await completion_task;
        if (completed.terminal != operation_terminal_t::completed || !completed.result) {
            // The reply deadline leads to the coordinator's abort of confirmed seals.
            outcome.shutting_down = completed.terminal == operation_terminal_t::shutdown;
            outcome.recovery_required = completed.terminal != operation_terminal_t::timed_out;
            co_return outcome;
        }

        if (completed.result->sealed.seal_result
            == runtime::protocol::pb::SESSION_SEAL_RESULT_SEALED)
            outcome.checkpoints.push_back ({source, *session, *completed.result});
    }
    outcome.completed = true;
    co_return outcome;
}

task_t<std::optional<std::vector<runtime::stateful::relocation_session_binding_t>>>
mesh_node_runtime_t::capture_session_bindings (
  std::vector<std::pair<runtime::stateful::object_ref_t, authority_snapshot_t>> participants,
  runtime::protocol::relocation_id_t relocation,
  runtime::protocol::relocation_coordinator_fence_t coordinator,
  zlink::routing_id_t target_node,
  std::uint64_t target_node_generation,
  std::shared_ptr<session_relocation_seal_outcome_t> outcome,
  std::shared_ptr<bool> attempted,
  std::chrono::steady_clock::time_point operation_deadline)
{
    *attempted = true;
    *outcome = co_await seal_bound_sessions (
      participants, relocation, coordinator, std::move (target_node), target_node_generation,
      _session_relocation_seal_timeout, operation_deadline,
      runtime::foundation::operation_scope_t::relocation_unit);
    if (!outcome->completed)
        co_return std::nullopt;
    std::vector<runtime::stateful::relocation_session_binding_t> bindings;
    bindings.reserve (outcome->checkpoints.size ());
    for (const auto &checkpoint : outcome->checkpoints)
        bindings.push_back (make_session_binding (checkpoint));
    co_return bindings;
}

task_t<void> mesh_node_runtime_t::abort_relocation_session_routes (
  session_relocation_seal_outcome_t &session_seal)
{
    auto checkpoints = std::exchange (session_seal.checkpoints, {});
    if (!co_await abort_bound_sessions (checkpoints))
        session_seal.recovery_required = true;
}

task_t<void> mesh_node_runtime_t::clear_relocation_session_terminals (
  session_relocation_seal_outcome_t &session_seal)
{
    auto checkpoints = std::exchange (session_seal.checkpoints, {});
    if (!_node || checkpoints.empty ())
        co_return;
    for (const auto &checkpoint : checkpoints) {
        co_await _node->clear_session_journal_terminal (checkpoint.seal.sealed.relocation,
                                                        checkpoint.source.key);
    }
}

task_t<bool> mesh_node_runtime_t::abort_bound_sessions (
  const std::vector<session_relocation_checkpoint_t> &checkpoints)
{
    if (!_node)
        co_return checkpoints.empty ();
    co_return co_await abort_bound_sessions_with (
      checkpoints, [node = _node] (const zlink::routing_id_t &owner,
                                   const runtime::protocol::session_relocation_route_t &route) {
          return node->route_session_remote (owner, route);
      });
}

task_t<bool> mesh_node_runtime_t::abort_bound_sessions_with (
  std::vector<session_relocation_checkpoint_t> checkpoints,
  std::function<task_t<bool> (const zlink::routing_id_t &,
                              const runtime::protocol::session_relocation_route_t &)> send_route)
{
    if (!_node)
        co_return checkpoints.empty ();
    bool any_failed = false;
    for (const auto &checkpoint : checkpoints) {
        bool sent = false;
        try {
            const auto route = make_session_relocation_abort (checkpoint);
            sent = co_await send_route (checkpoint.session.session_owner_node, route);
        }
        catch (...) {
            sent = false;
        }
        co_await _node->clear_session_journal_terminal (checkpoint.seal.sealed.relocation,
                                                        checkpoint.source.key);
        if (!sent)
            any_failed = true;
    }
    co_return !any_failed;
}

runtime::stateful::relocation_session_binding_t
mesh_node_runtime_t::make_session_binding (const session_relocation_checkpoint_t &checkpoint)
{
    // The envelope encoder assigns participant ids in canonical inventory order.
    return {runtime::protocol::actor_identity_t{checkpoint.source.key,
                                                checkpoint.source.object_generation},
            runtime::protocol::relocation_envelope_session_binding_t{
              .session_owner_node_rid = checkpoint.session.session_owner_node.to_bytes (),
              .session_owner_node_generation = checkpoint.session.session_owner_node_generation,
              .session_owner_id = checkpoint.session.session_owner.owner_id,
              .session_owner_lease_generation =
                static_cast<std::uint64_t> (checkpoint.session.session_owner.lease_generation),
              .session_rid = checkpoint.session.session.to_bytes (),
              .binding_generation = checkpoint.session.binding_generation}};
}

runtime::protocol::session_relocation_route_t mesh_node_runtime_t::make_session_relocation_abort (
  const session_relocation_checkpoint_t &checkpoint) const
{
    auto [actor, binding] = make_session_binding (checkpoint);
    return runtime::protocol::session_relocation_route_t{
      checkpoint.seal.sealed.relocation,
      checkpoint.seal.sealed.coordinator,
      runtime::protocol::pb::RELOCATION_ROLE_SOURCE,
      std::move (actor),
      std::move (binding.session_owner_node_rid),
      binding.session_owner_node_generation,
      std::move (binding.session_owner_id),
      binding.session_owner_lease_generation,
      std::move (binding.session_rid),
      binding.binding_generation,
      {.action = runtime::protocol::session_relocation_route_action_t::abort,
       .current_authority_owner_generation = checkpoint.source.authority_owner_generation}};
}

task_t<runtime::stateful::relocation_result_t> mesh_node_runtime_t::relocate_application_actor (
  const actor_ref_t &actor,
  const mesh_node_descriptor_t &target,
  const authority_snapshot_t &authority,
  std::chrono::steady_clock::time_point restore_deadline)
{
    const auto blocked = [] {
        return runtime::stateful::relocation_result_t{
          runtime::stateful::relocation_terminal_t::blocked,
          runtime::stateful::relocation_reason_t::restore_failed, std::nullopt};
    };
    if (!_node || target.lifecycle_generation == 0 || target.owner_id.empty ()
        || target.lease_generation <= 0)
        co_return blocked ();
    auto *maintenance = _node->maintenance ();
    const auto source = co_await _node->resolve_actor_async (actor);
    const auto status = _node->status ();
    if (!maintenance || !source || authority.object_generation != source->object_generation
        || authority.authority_owner_generation != source->authority_owner_generation
        || authority.owner.owner_id.empty () || authority.owner.lease_generation <= 0
        || authority.store_version.empty ()
        || authority.allocation.target.node_rid.value () != status.routing_id ().to_string ())
        co_return blocked ();

    const auto deadline_unix_ms = runtime::messaging::request_deadline_unix_ms (restore_deadline);
    runtime::protocol::relocation_id_t relocation;
    try {
        relocation = relocation_ids ().issue ();
    }
    catch (...) {
        co_return blocked ();
    }
    const runtime::protocol::relocation_coordinator_fence_t coordinator{
      authority.owner.owner_id, static_cast<std::uint64_t> (authority.owner.lease_generation),
      status.routing_id ().to_bytes (), status.lifecycle_generation (), authority.store_version};
    auto session_seal = std::make_shared<session_relocation_seal_outcome_t> ();
    auto session_checkpoint_attempted = std::make_shared<bool> (false);

    runtime::stateful::eligible_relocation_unit_t::canonical_wire_context_t wire{
      .relocation = relocation,
      .target_attempt_generation = runtime::stateful::first_target_attempt_generation,
      .coordinator = coordinator,
      .target_node_routing_id = target.rid.to_bytes (),
      .target_node_generation = target.lifecycle_generation,
      .application_version =
        static_cast<std::uint64_t> (std::max<std::int64_t> (0, target.application_version)),
      .actor_target_spot = target.entry_spot_id
                             ? std::optional{runtime::stateful::actor_relocation_spot_t{
                                 *target.entry_spot_id, target.lifecycle_generation,
                                 runtime::actor_authority_spot_kind_t::entry}}
                             : std::nullopt,
      .capture_session_bindings =
        [this, source = *source, authority, target, relocation, coordinator, session_seal,
         session_checkpoint_attempted, restore_deadline] () {
            return capture_session_bindings ({{source, authority}}, relocation, coordinator,
                                             target.rid, target.lifecycle_generation, session_seal,
                                             session_checkpoint_attempted, restore_deadline);
        },
      .abort_session_routes =
        [this, session_seal] { return abort_relocation_session_routes (*session_seal); },
      .prepare_target = [this, target, source_status = status, source = *source,
                         stable_type = std::string (
                           ::zlink::framework::detail::actor_ref_access_t::actor_type (actor)),
                         relocation, coordinator, deadline_unix_ms] (
                          const std::vector<runtime::stateful::frozen_object_state_t> &,
                          const runtime::stateful::relocation_payload_manifest_t &manifest)
        -> task_t<runtime::stateful::relocation_prepare_result_t> {
          runtime::protocol::relocation_object_kind_t kind;
          switch (source.kind) {
              case runtime::stateful::object_kind_t::actor:
                  kind = runtime::protocol::relocation_object_kind_t::actor;
                  break;
              case runtime::stateful::object_kind_t::user_spot:
                  kind = runtime::protocol::relocation_object_kind_t::user_spot;
                  break;
              case runtime::stateful::object_kind_t::instance_spot:
                  kind = runtime::protocol::relocation_object_kind_t::instance_spot;
                  break;
              default:
                  co_return runtime::stateful::relocation_prepare_result_t{
                    runtime::stateful::relocation_reason_t::restore_failed};
          }
          const auto prepared = co_await _node->prepare_relocation_remote (
            target.rid,
            runtime::protocol::relocation_prepare_t{
              relocation,
              runtime::stateful::first_target_attempt_generation,
              coordinator,
              {target.rid.to_bytes (), target.lifecycle_generation, target.owner_id,
               static_cast<std::uint64_t> (target.lease_generation)},
              runtime::protocol::pb::RELOCATION_ROLE_SOURCE,
              {kind, stable_type, source.key, source.object_generation,
               source.authority_owner_generation},
              source_status.routing_id ().to_bytes (),
              source_status.lifecycle_generation (),
              manifest.total_length,
              manifest.chunk_count,
              manifest.checksum_crc32c,
              static_cast<std::uint64_t> (std::max<std::int64_t> (0, target.application_version)),
              deadline_unix_ms},
            std::chrono::seconds (5), runtime::foundation::operation_scope_t::relocation_unit);
          co_return prepared;
      },
      .send_state_chunk =
        [this, target] (const runtime::protocol::relocation_state_t &chunk) -> task_t<bool> {
          co_return co_await _node->transport ().send_relocation_control (target.rid.to_bytes (),
                                                                          chunk);
      },
      .send_relocation_data =
        [this, target] (const std::vector<runtime::protocol::relocation_data_t> &records,
                        const runtime::stateful::relocation_ingress_batch_t &) -> task_t<bool> {
          return send_relocation_data_task (_node, target.rid.to_bytes (), records);
      },
      .send_application =
        [this, target] (const runtime::stateful::object_ref_t &owner,
                        const runtime::stateful::turn_record_t &record,
                        std::optional<std::uint64_t> target_authority_generation) {
            _node->forward_relocation_application (
              owner, record, target.rid.to_bytes (), target.lifecycle_generation,
              static_cast<std::uint64_t> (target.lease_generation), _state->default_request_timeout,
              target_authority_generation);
        },
      .send_cutover =
        [this, target] (const runtime::protocol::relocation_cutover_t &cutover) -> task_t<bool> {
          co_return co_await _node->cutover_relocation_remote (target.rid, cutover);
      },
      .restore_deadline = restore_deadline,
      .target_route =
        [this, target] {
            return _node->transport ().peer_route (target.rid.to_bytes (),
                                                   target.lifecycle_generation);
        },
      .abort_target_before_cutover = [] { return true; }};

    configure_relocation_metric_context (
      wire, source->kind,
      std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor)));
    std::vector<std::byte> inventory_bytes;
    inventory_bytes.reserve (source->key.size () + sizeof (source->object_generation)
                             + sizeof (source->authority_owner_generation));
    for (const auto value : source->key)
        inventory_bytes.push_back (static_cast<std::byte> (static_cast<unsigned char> (value)));
    for (int shift = 56; shift >= 0; shift -= 8) {
        inventory_bytes.push_back (
          static_cast<std::byte> ((source->object_generation >> shift) & 0xffu));
        inventory_bytes.push_back (
          static_cast<std::byte> ((source->authority_owner_generation >> shift) & 0xffu));
    }
    const auto public_digest = runtime::sha256 (inventory_bytes);
    runtime::stateful::inventory_digest_t inventory_digest{};
    for (std::size_t index = 0; index != inventory_digest.size (); ++index)
        inventory_digest[index] = std::to_integer<std::uint8_t> (public_digest[index]);

    const auto receive_chunk_limit_bytes =
      negotiated_receive_chunk_limit_bytes (actor).value_or (0);
    auto result = co_await maintenance->relocate (
      *source, target.rid.to_string (), {target.owner_id, target.lease_generation},
      runtime::protocol::service_wire::BOUNDS.relocationEnvelopeBytes, inventory_digest, wire, {},
      receive_chunk_limit_bytes);
    if (*session_checkpoint_attempted
        && (!session_seal->completed || session_seal->recovery_required)) {
        result.terminal = session_seal->recovery_required
                            ? runtime::stateful::relocation_terminal_t::recovery_required
                            : runtime::stateful::relocation_terminal_t::blocked;
        result.reason = runtime::stateful::relocation_reason_t::bound_session_fence_incomplete;
        co_return result;
    }
    if (result.terminal == runtime::stateful::relocation_terminal_t::blocked) {
        co_await wire.abort_session_routes ();
        if (session_seal->recovery_required) {
            result.terminal = runtime::stateful::relocation_terminal_t::recovery_required;
            result.reason = runtime::stateful::relocation_reason_t::bound_session_fence_incomplete;
        }
    } else if (result.terminal == runtime::stateful::relocation_terminal_t::completed) {
        co_await clear_relocation_session_terminals (*session_seal);
    }
    co_return result;
}

task_t<result_t<bool>> mesh_node_runtime_t::destroy_application_actor (
  actor_ref_t actor, std::string expected_store_version, bool authority_closing)
{
    co_return co_await spot_node_runtime_t (_state->spot_state)
      .destroy_actor (actor, std::nullopt, std::move (expected_store_version), authority_closing);
}

task_t<runtime::stateful::aggregate_relocation_result_t>
mesh_node_runtime_t::relocate_application_unit (
  std::vector<runtime::stateful::object_ref_t> sources,
  std::vector<std::string> stable_types,
  const mesh_node_descriptor_t &target,
  const std::vector<authority_snapshot_t> &authorities,
  std::chrono::steady_clock::time_point restore_deadline)
{
    using namespace runtime::stateful;
    const auto blocked = [] {
        return runtime::stateful::aggregate_relocation_result_t{
          runtime::stateful::relocation_terminal_t::blocked,
          runtime::stateful::relocation_reason_t::restore_failed,
          {}};
    };
    if (!_node || sources.empty () || sources.size () != stable_types.size ()
        || sources.size () != authorities.size () || target.lifecycle_generation == 0
        || target.owner_id.empty () || target.lease_generation <= 0)
        co_return blocked ();
    auto *maintenance = _node->maintenance ();
    const auto status = _node->status ();
    if (!maintenance)
        co_return blocked ();
    for (std::size_t index = 0; index != sources.size (); ++index) {
        if (stable_types[index].empty ()
            || authorities[index].object_generation != sources[index].object_generation
            || authorities[index].authority_owner_generation
                 != sources[index].authority_owner_generation
            || authorities[index].owner.owner_id.empty ()
            || authorities[index].owner.lease_generation <= 0
            || authorities[index].store_version.empty ()
            || authorities[index].allocation.target.node_rid.value ()
                 != status.routing_id ().to_string ())
            co_return blocked ();
    }

    struct participant_input_t
    {
        object_ref_t source;
        std::string stable_type;
        authority_snapshot_t authority;
    };
    std::vector<participant_input_t> input;
    input.reserve (sources.size ());
    for (std::size_t index = 0; index != sources.size (); ++index) {
        input.push_back (
          {std::move (sources[index]), std::move (stable_types[index]), authorities[index]});
    }
    std::sort (input.begin (), input.end (), [] (const auto &left, const auto &right) {
        if (left.source.kind != right.source.kind)
            return left.source.kind < right.source.kind;
        return left.source.key < right.source.key;
    });
    sources.clear ();
    stable_types.clear ();
    for (std::size_t index = 0; index != input.size (); ++index) {
        sources.push_back (input[index].source);
        stable_types.push_back (input[index].stable_type);
    }
    const auto principal =
      std::find_if (input.begin (), input.end (), [] (const auto &participant) {
          return participant.source.kind == object_kind_t::user_spot;
      });
    const auto principal_index =
      principal != input.end ()
        ? static_cast<std::size_t> (std::distance (input.begin (), principal))
        : 0u;

    const auto deadline_unix_ms = runtime::messaging::request_deadline_unix_ms (restore_deadline);
    runtime::protocol::relocation_id_t relocation;
    try {
        relocation = relocation_ids ().issue ();
    }
    catch (...) {
        co_return blocked ();
    }
    const auto &coordinator_authority = input[principal_index].authority;
    const runtime::protocol::relocation_coordinator_fence_t coordinator{
      coordinator_authority.owner.owner_id,
      static_cast<std::uint64_t> (coordinator_authority.owner.lease_generation),
      status.routing_id ().to_bytes (), status.lifecycle_generation (),
      coordinator_authority.store_version};
    std::vector<std::pair<object_ref_t, authority_snapshot_t>> session_participants;
    session_participants.reserve (input.size ());
    for (const auto &participant : input)
        session_participants.emplace_back (participant.source, participant.authority);
    auto session_seal = std::make_shared<session_relocation_seal_outcome_t> ();
    auto session_checkpoint_attempted = std::make_shared<bool> (false);
    eligible_relocation_unit_t::canonical_wire_context_t wire{
      .relocation = relocation,
      .target_attempt_generation = runtime::stateful::first_target_attempt_generation,
      .coordinator = coordinator,
      .target_node_routing_id = target.rid.to_bytes (),
      .target_node_generation = target.lifecycle_generation,
      .application_version =
        static_cast<std::uint64_t> (std::max<std::int64_t> (0, target.application_version)),
      .capture_session_bindings =
        [this, session_participants, target, relocation, coordinator, session_seal,
         session_checkpoint_attempted, restore_deadline] () {
            return capture_session_bindings (session_participants, relocation, coordinator,
                                             target.rid, target.lifecycle_generation, session_seal,
                                             session_checkpoint_attempted, restore_deadline);
        },
      .abort_session_routes =
        [this, session_seal] { return abort_relocation_session_routes (*session_seal); },
      .prepare_target =
        [this, target, status, sources, stable_types, principal_index, relocation, coordinator,
         deadline_unix_ms] (const std::vector<frozen_object_state_t> &,
                            const runtime::stateful::relocation_payload_manifest_t &manifest)
        -> task_t<runtime::stateful::relocation_prepare_result_t> {
          runtime::protocol::relocation_object_kind_t kind;
          switch (sources[principal_index].kind) {
              case object_kind_t::actor:
                  kind = runtime::protocol::relocation_object_kind_t::actor;
                  break;
              case object_kind_t::user_spot:
                  kind = runtime::protocol::relocation_object_kind_t::user_spot;
                  break;
              case object_kind_t::instance_spot:
                  kind = runtime::protocol::relocation_object_kind_t::instance_spot;
                  break;
              default:
                  co_return runtime::stateful::relocation_prepare_result_t{
                    runtime::stateful::relocation_reason_t::restore_failed};
          }
          const auto prepared = co_await _node->prepare_relocation_remote (
            target.rid,
            runtime::protocol::relocation_prepare_t{
              relocation,
              runtime::stateful::first_target_attempt_generation,
              coordinator,
              {target.rid.to_bytes (), target.lifecycle_generation, target.owner_id,
               static_cast<std::uint64_t> (target.lease_generation)},
              runtime::protocol::pb::RELOCATION_ROLE_SOURCE,
              {kind, stable_types[principal_index], sources[principal_index].key,
               sources[principal_index].object_generation,
               sources[principal_index].authority_owner_generation},
              status.routing_id ().to_bytes (),
              status.lifecycle_generation (),
              manifest.total_length,
              manifest.chunk_count,
              manifest.checksum_crc32c,
              static_cast<std::uint64_t> (std::max<std::int64_t> (0, target.application_version)),
              deadline_unix_ms},
            std::chrono::seconds (5), runtime::foundation::operation_scope_t::relocation_unit);
          co_return prepared;
      },
      .send_state_chunk =
        [this, target] (const runtime::protocol::relocation_state_t &chunk) -> task_t<bool> {
          co_return co_await _node->transport ().send_relocation_control (target.rid.to_bytes (),
                                                                          chunk);
      },
      .send_relocation_data =
        [this, target] (const std::vector<runtime::protocol::relocation_data_t> &records,
                        const relocation_ingress_batch_t &) -> task_t<bool> {
          return send_relocation_data_task (_node, target.rid.to_bytes (), records);
      },
      .send_application =
        [this, target] (const runtime::stateful::object_ref_t &owner,
                        const runtime::stateful::turn_record_t &record,
                        std::optional<std::uint64_t> target_authority_generation) {
            _node->forward_relocation_application (
              owner, record, target.rid.to_bytes (), target.lifecycle_generation,
              static_cast<std::uint64_t> (target.lease_generation), _state->default_request_timeout,
              target_authority_generation);
        },
      .send_cutover =
        [this, target] (const runtime::protocol::relocation_cutover_t &cutover) -> task_t<bool> {
          co_return co_await _node->cutover_relocation_remote (target.rid, cutover);
      },
      .restore_deadline = restore_deadline,
      .target_route =
        [this, target] {
            return _node->transport ().peer_route (target.rid.to_bytes (),
                                                   target.lifecycle_generation);
        },
      .abort_target_before_cutover = [] { return true; }};

    configure_relocation_metric_context (wire, input[principal_index].source.kind,
                                         input[principal_index].stable_type);
    std::vector<std::byte> inventory;
    for (const auto &source : sources) {
        for (const auto value : source.key)
            inventory.push_back (static_cast<std::byte> (static_cast<unsigned char> (value)));
        for (int shift = 56; shift >= 0; shift -= 8) {
            inventory.push_back (static_cast<std::byte> (source.object_generation >> shift));
            inventory.push_back (
              static_cast<std::byte> (source.authority_owner_generation >> shift));
        }
    }
    const auto public_digest = runtime::sha256 (inventory);
    runtime::stateful::inventory_digest_t digest{};
    for (std::size_t index = 0; index != digest.size (); ++index)
        digest[index] = std::to_integer<std::uint8_t> (public_digest[index]);
    const auto receive_chunk_limit_bytes = negotiated_receive_chunk_limit_bytes (sources);
    if (sources.size () == 1) {
        auto result = co_await maintenance->relocate (
          sources.front (), target.rid.to_string (), {target.owner_id, target.lease_generation},
          runtime::protocol::service_wire::BOUNDS.relocationEnvelopeBytes, digest, wire, {},
          receive_chunk_limit_bytes);
        if (*session_checkpoint_attempted
            && (!session_seal->completed || session_seal->recovery_required)) {
            result.terminal = session_seal->recovery_required
                                ? relocation_terminal_t::recovery_required
                                : relocation_terminal_t::blocked;
            result.reason = runtime::stateful::relocation_reason_t::bound_session_fence_incomplete;
        }
        if (result.terminal == relocation_terminal_t::blocked) {
            co_await wire.abort_session_routes ();
            if (session_seal->recovery_required) {
                result.terminal = relocation_terminal_t::recovery_required;
                result.reason =
                  runtime::stateful::relocation_reason_t::bound_session_fence_incomplete;
            }
        } else if (result.terminal == relocation_terminal_t::completed) {
            co_await clear_relocation_session_terminals (*session_seal);
        }
        co_return runtime::stateful::aggregate_relocation_result_t{
          result.terminal, result.reason, {}, result.replay_records, result.target_handoff};
    }
    auto result = co_await maintenance->relocate_aggregate (
      sources, target.rid.to_string (), {target.owner_id, target.lease_generation},
      runtime::protocol::service_wire::BOUNDS.relocationEnvelopeBytes, digest, wire, {},
      receive_chunk_limit_bytes);
    if (*session_checkpoint_attempted
        && (!session_seal->completed || session_seal->recovery_required)) {
        result.terminal = session_seal->recovery_required ? relocation_terminal_t::recovery_required
                                                          : relocation_terminal_t::blocked;
        result.reason = runtime::stateful::relocation_reason_t::bound_session_fence_incomplete;
    }
    if (result.terminal == relocation_terminal_t::blocked) {
        co_await wire.abort_session_routes ();
        if (session_seal->recovery_required) {
            result.terminal = relocation_terminal_t::recovery_required;
            result.reason = runtime::stateful::relocation_reason_t::bound_session_fence_incomplete;
        }
    } else if (result.terminal == relocation_terminal_t::completed) {
        co_await clear_relocation_session_terminals (*session_seal);
    }
    co_return result;
}
} // namespace zlink::framework::detail
