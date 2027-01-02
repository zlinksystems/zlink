/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/host/host_relocation_test_probe.hpp"
#include "runtime/stateful/maintenance_runtime.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/timers/async_delay.hpp"
#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "service_wire_validator.generated.hpp"

#include <algorithm>
#include <cassert>
#include <charconv>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <stop_token>
#include <string_view>
#include <utility>

namespace zlink::framework::runtime::stateful
{
authority_key_t relocation_authority_key (const object_ref_t &object)
{
    return object.kind == object_kind_t::actor ? actor_authority_key (object.key)
                                               : spot_authority_key (object.key);
}

namespace
{

template <typename T> class settlement_wait_task_t
{
  public:
    explicit settlement_wait_task_t (task_t<T> task) : _task (std::move (task)) {}

    bool await_ready () const noexcept { return _task.await_ready (); }

    template <typename TPromise> void await_suspend (std::coroutine_handle<TPromise> continuation)
    {
        // Store settlement outlives the handler turn. Release it before binding
        // the wait, then resume through its scheduler into a new turn.
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        std::optional<std::stop_token> injected_previous_owner;
        if (::zlink::framework::runtime::settlement_wait_owner_source) {
            injected_previous_owner.emplace (::zlink::framework::detail::exchange_wait_owner (
              ::zlink::framework::runtime::settlement_wait_owner_source ()));
            if (::zlink::framework::runtime::settlement_wait_owner_observer)
                ::zlink::framework::runtime::settlement_wait_owner_observer (
                  ::zlink::framework::detail::current_wait_owner ());
        }
#endif
        auto turn = ::zlink::framework::detail::capture_current_serial_turn ();
        auto scheduler = turn && !turn->released ()
                           ? ::zlink::framework::detail::release_serial_turn_for_resume (*turn)
                           : ::zlink::framework::detail::task_scheduler_t{};
        _task = ::zlink::framework::detail::with_task_resume_scheduler (std::move (_task),
                                                                        std::move (scheduler));
        auto previous_turn = ::zlink::framework::detail::exchange_current_serial_turn ({});
        auto previous = ::zlink::framework::detail::exchange_wait_owner ({});
        try {
            _task.await_suspend (continuation);
        }
        catch (...) {
            ::zlink::framework::detail::exchange_wait_owner (std::move (previous));
            ::zlink::framework::detail::exchange_current_serial_turn (std::move (previous_turn));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            if (injected_previous_owner)
                ::zlink::framework::detail::exchange_wait_owner (
                  std::move (*injected_previous_owner));
#endif
            throw;
        }
        ::zlink::framework::detail::exchange_wait_owner (std::move (previous));
        ::zlink::framework::detail::exchange_current_serial_turn (std::move (previous_turn));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (injected_previous_owner)
            ::zlink::framework::detail::exchange_wait_owner (std::move (*injected_previous_owner));
#endif
    }

    decltype (auto) await_resume ()
    {
        // The serial turn only schedules this continuation; its loss does not
        // decide source settlement. The Store task and its own deadline do.
        (void) ::zlink::framework::detail::take_serial_resume_failure ();
        return _task.await_resume ();
    }

  private:
    task_t<T> _task;
};

template <typename T> settlement_wait_task_t<T> settlement_wait (task_t<T> task)
{
    return settlement_wait_task_t<T> (std::move (task));
}

bool participant_order_less (const object_ref_t &, const object_ref_t &) noexcept;

std::vector<const frozen_object_state_t *>
canonical_participants (const std::vector<frozen_object_state_t> &participants)
{
    std::vector<const frozen_object_state_t *> ordered;
    ordered.reserve (participants.size ());
    for (const auto &participant : participants)
        ordered.push_back (&participant);
    std::sort (ordered.begin (), ordered.end (), [] (const auto left, const auto right) {
        return participant_order_less (left->owner, right->owner);
    });
    return ordered;
}

constexpr std::uint32_t max_logical_timers = 4096;

protocol::relocation_object_kind_t to_wire_object_kind (object_kind_t kind)
{
    switch (kind) {
        case object_kind_t::actor:
            return protocol::relocation_object_kind_t::actor;
        case object_kind_t::user_spot:
            return protocol::relocation_object_kind_t::user_spot;
        case object_kind_t::instance_spot:
            return protocol::relocation_object_kind_t::instance_spot;
    }
    throw std::invalid_argument ("invalid stateful object kind");
}

} // namespace

class maintenance_runtime_t::relocation_metric_operation_t
{
  public:
    relocation_metric_operation_t (
      const eligible_relocation_unit_t::canonical_wire_context_t &context,
      object_kind_t kind,
      std::string actor_id) :
        _metrics (context.monitoring)
    {
        using policy_t = framework::detail::factory_relocation_kind_t;
        const bool metric_enabled =
          _metrics.enabled ()
          && (context.policy == policy_t::recreate || context.policy == policy_t::preserve_state);
        if (metric_enabled) {
            const auto *object_kind = runtime::metric_object_kind (kind);
            _tags = {
              {"mesh_name", context.mesh_name},
              {"object_kind", object_kind},
              {"policy", context.policy == policy_t::preserve_state ? "snapshot" : "recreate"}};
        }
        if (kind == object_kind_t::actor && context.dispatch) {
            detail::message_flow_tracer_t flow (*context.dispatch);
            if (flow.flow_tracing ())
                _flow_context = runtime::flow_context_t::current ();
            _trace_flow = _flow_context.has_value ();
        }
        if (_tags.empty () && !_trace_flow)
            return;
        _started = std::chrono::steady_clock::now ();
        _dispatch = context.dispatch;
        _mesh_name = context.mesh_name;
        _actor_id = std::move (actor_id);
        if (!_tags.empty ())
            _metrics.counter ("zlink.relocation.started", "{relocation}", 1, _tags);
    }

    relocation_metric_operation_t (relocation_metric_operation_t &&other) noexcept :
        _metrics (std::move (other._metrics)),
        _tags (std::move (other._tags)),
        _started (std::exchange (other._started, {})),
        _dispatch (other._dispatch),
        _flow_context (std::move (other._flow_context)),
        _mesh_name (std::move (other._mesh_name)),
        _actor_id (std::move (other._actor_id)),
        _trace_flow (std::exchange (other._trace_flow, false))
    {
    }
    relocation_metric_operation_t (const relocation_metric_operation_t &) = delete;
    ~relocation_metric_operation_t () { complete (std::nullopt); }

    void record_bytes (std::size_t bytes) const
    {
        if (!_tags.empty () && _started != std::chrono::steady_clock::time_point{})
            _metrics.histogram ("zlink.relocation.bytes", "By", static_cast<double> (bytes), _tags);
    }

    void complete (std::optional<relocation_authority_t> settlement)
    {
        const auto started = std::exchange (_started, {});
        if (started == std::chrono::steady_clock::time_point{})
            return;
        const char *outcome = "failed";
        if (settlement) {
            switch (*settlement) {
                case relocation_authority_t::target_committed:
                    outcome = "completed";
                    break;
                case relocation_authority_t::source_preserved:
                case relocation_authority_t::closed_before_relocation:
                    outcome = "aborted";
                    break;
                // A stop deadline ends settlement without a confirmed owner.
                case relocation_authority_t::unsettled:
                    outcome = "shutdown";
                    break;
                default:
                    break;
            }
        }
        if (!_tags.empty ()) {
            _tags.emplace ("outcome", outcome);
            _metrics.counter ("zlink.relocation.completed", "{relocation}", 1, _tags);
            _metrics.histogram (
              "zlink.relocation.duration", "s",
              std::chrono::duration<double> (std::chrono::steady_clock::now () - started).count (),
              _tags);
        }
        if (_trace_flow && _dispatch && _flow_context) {
            const auto result =
              std::string_view (outcome) == "completed"  ? message_flow_result_t::succeeded
              : std::string_view (outcome) == "shutdown" ? message_flow_result_t::shutdown
                                                         : message_flow_result_t::failed;
            runtime::flow_context_t::scope_t flow_scope (_flow_context);
            detail::message_flow_tracer_t flow (*_dispatch);
            if (flow.enabled_for (message_flow_outcome_t::completed, result)) {
                flow.trace (message_flow_outcome_t::completed, result, [&] {
                    return message_flow_event_t{.outcome = message_flow_outcome_t::completed,
                                                .surface =
                                                  dispatch_error_surface_t::actor_relocation,
                                                .message_kind = dispatch_message_kind_t::control,
                                                .actor_id = _actor_id,
                                                .flow_id = _flow_context->flow_id,
                                                .flow_origin = _flow_context->origin,
                                                .detail_stage = "source_terminal",
                                                .detail_result = outcome,
                                                .mesh_name = _mesh_name};
                });
            }
        }
    }

  private:
    runtime_metrics_t _metrics;
    std::map<std::string, std::string> _tags;
    std::chrono::steady_clock::time_point _started{};
    const ::zlink::framework::dispatch_options_t *_dispatch = nullptr;
    std::optional<runtime::flow_value_t> _flow_context;
    std::string _mesh_name;
    std::string _actor_id;
    bool _trace_flow = false;
};

struct maintenance_runtime_t::relocation_terminal_state_t
{
    object_ref_t source;
    std::string target_node_id;
    location_owner_token_t target_owner;
    std::size_t encoded_upper_bound = 0;
    inventory_digest_t inventory_digest{};
    eligible_relocation_unit_t::canonical_wire_context_t context;
    std::stop_token cancellation;
    std::shared_ptr<permit_t> permit;
    aggregate_relocation_seal_attempt_t seal_attempt;
    std::vector<std::uint8_t> payload;
    relocation_payload_manifest_t manifest;
    std::uint64_t effective_chunk_limit = 0;
    /* Target-advertised inbound chunk-size cap (bytes); 0 = not
     * advertised. */
    std::uint64_t advertised_receive_chunk_limit_bytes = 0;
    std::uint64_t budget_reserved = 0;
    std::chrono::steady_clock::time_point sealed_at{};
    /* SafeToShutdown pending-unit accounting: set once the unit is sealed
     * (begin_pending_relocation_unit), released explicitly at S4 in
     * retain_message_follow, or implicitly by destruction of this state
     * when the unit settles any other way. */
    std::shared_ptr<void> pending_unit_token;
    std::optional<target_only_cas_t> handoff;
    relocation_ingress_batch_t batch;
    relocation_reason_t failure = relocation_reason_t::restore_failed;
    std::optional<std::vector<protocol::relocation_data_t>> records;
    std::optional<relocation_result_t> result;
    bool prepare_reply_unknown = false;
    std::unique_ptr<std::atomic<int>> first_unknown_failure_kind =
      std::make_unique<std::atomic<int>> (-1);

    void record_first_unknown_failure_kind (framework_error_kind_t kind) noexcept
    {
        int expected = -1;
        first_unknown_failure_kind->compare_exchange_strong (expected, static_cast<int> (kind),
                                                             std::memory_order_acq_rel);
    }

    framework_error_kind_t resolve_preserve_failure_kind () const noexcept
    {
        const int recorded = first_unknown_failure_kind->load (std::memory_order_acquire);
        return recorded < 0 ? framework_error_kind_t::deadline_exceeded
                            : static_cast<framework_error_kind_t> (recorded);
    }
    std::optional<protocol::relocation_cutover_t> cutover_record;
    std::uint64_t submitted_route_generation = 0;
    /* S1 (cutover submit terminal), on the source clock. Used as the start
     * of the route_convergence window (25 §"zlink.relocation"), which ends
     * at S4 (Message Follow route removable). */
    std::chrono::steady_clock::time_point cutover_terminal_at{};
    std::chrono::steady_clock::time_point follow_deadline{};
    std::optional<relocation_metric_operation_t> metric;
};

maintenance_runtime_t::maintenance_runtime_t (
  stateful_object_runtime_t &objects,
  std::shared_ptr<authority_relocation_port_t> authority,
  relocation_limits_t limits,
  observer_t observer,
  std::shared_ptr<aggregate_authority_port_t> aggregate_authority) :
    _objects (objects),
    _authority (std::move (authority)),
    _aggregate_authority (std::move (aggregate_authority)),
    _limits (limits),
    _observer (std::move (observer))
{
    if (!_authority || _limits.outbound_units == 0 || _limits.inbound_units == 0
        || _limits.capture_callbacks == 0 || _limits.restore_callbacks == 0) {
        throw std::invalid_argument ("maintenance runtime configuration is invalid");
    }
}

maintenance_runtime_t::maintenance_runtime_t (stateful_object_runtime_t &objects,
                                              maintenance_provider_set_t providers,
                                              relocation_limits_t limits,
                                              observer_t observer) :
    maintenance_runtime_t (objects,
                           std::move (providers.authority),
                           limits,
                           std::move (observer),
                           std::move (providers.aggregate_authority))
{
    if (!_aggregate_authority)
        throw std::invalid_argument ("maintenance provider set is incomplete");
}

void maintenance_runtime_t::attach_committed_terminal (committed_terminal_t terminal) noexcept
{
    _committed_terminal = std::move (terminal);
}

void maintenance_runtime_t::attach_unavailable_terminal (
  std::function<void (const object_ref_t &)> terminal) noexcept
{
    _unavailable_terminal = std::move (terminal);
}

void maintenance_runtime_t::configure_route_convergence_metric (
  std::function<void (double)> metric) noexcept
{
    std::lock_guard lock (_shutdown_tracking->metric_mutex);
    _shutdown_tracking->route_convergence_metric = std::move (metric);
}

bool maintenance_runtime_t::relocation_units_settled () const noexcept
{
    return _shutdown_tracking->pending_units.load (std::memory_order_acquire) <= 0;
}

std::optional<std::vector<protocol::relocation_data_t>>
maintenance_runtime_t::build_boundary_records (
  const std::vector<frozen_object_state_t> &participants,
  const eligible_relocation_unit_t::canonical_wire_context_t &context,
  const relocation_ingress_batch_t &batch,
  relocation_reason_t &failure_reason) const
{
    failure_reason = relocation_reason_t::restore_failed;
    if ((context.relocation.high == 0 && context.relocation.low == 0)
        || context.target_attempt_generation == 0 || context.coordinator.owner_id.empty ()
        || context.coordinator.lease_generation == 0 || context.coordinator.node_routing_id.empty ()
        || context.coordinator.node_generation == 0
        || context.coordinator.expected_authority_store_version.empty ()
        || context.target_node_routing_id.empty () || context.target_node_generation == 0
        || !context.prepare_target || !context.send_state_chunk || !context.send_relocation_data
        || !context.send_cutover || !context.abort_target_before_cutover)
        return std::nullopt;

    std::vector<protocol::relocation_data_t> records;
    try {
        for (const auto &batch_participant : batch.participants) {
            const auto frozen = std::find_if (participants.begin (), participants.end (),
                                              [&] (const frozen_object_state_t &candidate) {
                                                  return candidate.owner == batch_participant.owner;
                                              });
            if (frozen == participants.end ())
                return std::nullopt;
            const protocol::relocation_object_t object{
              to_wire_object_kind (frozen->owner.kind), frozen->stable_type, frozen->owner.key,
              frozen->owner.object_generation, frozen->owner.authority_owner_generation};
            for (const auto &turn : batch_participant.records) {
                if (!turn.application_record)
                    return std::nullopt;
                auto record = protocol::freeze_saved_record (*turn.application_record);
                records.push_back ({context.relocation, context.target_attempt_generation,
                                    context.coordinator, protocol::pb::RELOCATION_ROLE_SOURCE,
                                    object, std::move (record)});
                protocol::prepare_relocation_data (records.back ());
            }
        }
    }
    catch (const protocol::service_wire_error_t &) {
        return std::nullopt;
    }
    return records;
}

protocol::reply_relay_t maintenance_runtime_t::terminal_identity (
  const protocol::relocation_id_t &relocation,
  std::uint64_t target_attempt_generation,
  const protocol::relocation_coordinator_fence_t &coordinator,
  std::uint64_t participant_id,
  const protocol::wire_operation_id_t &operation,
  std::uint64_t reply_route_id)
{
    return {.operation = operation,
            .reply_route_id = reply_route_id,
            .relocation = relocation,
            .target_attempt_generation = target_attempt_generation,
            .coordinator = coordinator,
            .participant_id = participant_id,
            .sequence = operation.low != 0 ? operation.low : operation.high};
}

task_t<stateful_error_t> maintenance_runtime_t::abort_relocation_before_cutover (
  std::shared_ptr<relocation_terminal_state_t> state,
  bool before_ready,
  std::span<const object_ref_t> before_capture)
{
    auto resumed = stateful_error_t::none;
    // §9.4 allows dispatch to reopen before clearing progress on an exact
    // pre-ready cancellation. After Ready, Preserve still fences the target.
    if (before_ready) {
        resumed =
          co_await _objects.abort_relocation_before_cutover (state->seal_attempt.seal.token);
        if (state->context.abort_session_routes)
            co_await state->context.abort_session_routes ();
    }
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (source_authority_lost_probe && source_authority_lost_probe ())
        co_return stateful_error_t::generation_stale;
#endif
    if (!co_await _authority->cancel_source_capture (source_fence (*state))) {
        std::vector<object_ref_t> participants (before_capture.begin (), before_capture.end ());
        for (const auto &sealed : state->seal_attempt.seal.participants)
            participants.push_back (sealed.owner);
        const auto settlement = co_await settle_relocation (state, std::move (participants), true);
        if (settlement.outcome != relocation_authority_t::source_preserved) {
            state->metric->complete (settlement.outcome);
            co_return stateful_error_t::generation_stale;
        }
    }
    if (!before_ready)
        co_return co_await resume_preserved_source (state);
    if (resumed == stateful_error_t::none)
        state->metric->complete (relocation_authority_t::source_preserved);
    co_return resumed;
}

task_t<stateful_error_t> maintenance_runtime_t::resume_preserved_source (
  const std::shared_ptr<relocation_terminal_state_t> &state)
{
    const auto aborted =
      co_await _objects.abort_relocation_before_cutover (state->seal_attempt.seal.token);
    if (aborted == stateful_error_t::none)
        state->metric->complete (relocation_authority_t::source_preserved);
    co_return aborted;
}

task_t<relocation_prepare_result_t> maintenance_runtime_t::prepare_target (
  const eligible_relocation_unit_t::canonical_wire_context_t &context,
  const std::vector<frozen_object_state_t> &participants,
  const relocation_payload_manifest_t &manifest)
{
    try {
        co_return co_await context.prepare_target (participants, manifest);
    }
    catch (...) {
        co_return relocation_prepare_result_t{relocation_reason_t::restore_failed};
    }
}

std::uint64_t maintenance_runtime_t::effective_in_flight_budget () const noexcept
{
    /* Phase 1: min of the configured connection and node budgets (zero
     * disables a budget) and the fixed conservative constant, pending a
     * Core observation API for per-pipe effective HWM. */
    auto budget = relocation_conservative_in_flight_budget_bytes;
    if (_limits.in_flight_payload_budget_bytes != 0)
        budget = std::min (budget, _limits.in_flight_payload_budget_bytes);
    if (_limits.node_in_flight_payload_budget_bytes != 0)
        budget = std::min (budget, _limits.node_in_flight_payload_budget_bytes);
    return budget;
}

task_t<void> maintenance_runtime_t::acquire_transfer_budget (std::uint64_t bytes)
{
    if (bytes == 0)
        co_return;
    const auto budget = effective_in_flight_budget ();
    for (;;) {
        std::shared_ptr<task_completion_source_t<bool>> waiter;
        {
            std::lock_guard lock (_budget_mutex);
            if (_budget_in_flight_bytes == 0 || _budget_in_flight_bytes + bytes <= budget) {
                _budget_in_flight_bytes += bytes;
                co_return;
            }
            waiter = std::make_shared<task_completion_source_t<bool>> ();
            _budget_waiters.emplace_back (bytes, waiter);
        }
        (void) co_await waiter->task ();
    }
}

void maintenance_runtime_t::release_transfer_budget (std::uint64_t bytes) noexcept
{
    std::vector<std::shared_ptr<task_completion_source_t<bool>>> released;
    {
        std::lock_guard lock (_budget_mutex);
        _budget_in_flight_bytes =
          _budget_in_flight_bytes > bytes ? _budget_in_flight_bytes - bytes : 0;
        while (!_budget_waiters.empty ()) {
            released.push_back (std::move (_budget_waiters.front ().second));
            _budget_waiters.pop_front ();
        }
    }
    for (auto &waiter : released) {
        try {
            waiter->complete (result_t<bool>::success (true));
        }
        catch (...) {
        }
    }
}

task_t<bool> maintenance_runtime_t::relocate_send_state_chunks (
  std::shared_ptr<relocation_terminal_state_t> state, std::function<bool ()> target_failed)
{
    if (!state->context.send_state_chunk && !state->context.send_state_chunk_result)
        co_return false;
    const auto record_chunk_failure = [&state, &target_failed] (framework_error_kind_t kind) {
        if (target_failed && target_failed ())
            return;
        state->record_first_unknown_failure_kind (kind);
    };
    const auto &participants = state->seal_attempt.seal.participants;
    const auto found = std::find_if (
      participants.begin (), participants.end (), [] (const frozen_object_state_t &candidate) {
          return candidate.owner.kind == object_kind_t::user_spot
                 || candidate.owner.kind == object_kind_t::instance_spot;
      });
    const auto &principal = found != participants.end () ? *found : participants.front ();
    const protocol::relocation_object_t object{
      to_wire_object_kind (principal.owner.kind), principal.stable_type, principal.owner.key,
      principal.owner.object_generation, principal.owner.authority_owner_generation};
    for (std::uint32_t ordinal = 0; ordinal != state->manifest.chunk_count; ++ordinal) {
        if (target_failed && target_failed ())
            co_return false;
        auto chunk = make_relocation_state_chunk (
          state->context.relocation, state->context.target_attempt_generation,
          state->context.coordinator, object, state->payload, ordinal,
          state->effective_chunk_limit);
        bool sent = false;
        try {
            if (state->context.send_state_chunk_result) {
                const auto submit = co_await state->context.send_state_chunk_result (chunk);
                sent = submit == zlink::submit_result_t::ok;
                if (!sent) {
                    const auto kind = (submit == zlink::submit_result_t::not_connected
                                       || submit == zlink::submit_result_t::not_found)
                                        ? framework_error_kind_t::unavailable
                                        : framework_error_kind_t::deadline_exceeded;
                    record_chunk_failure (kind);
                }
            } else {
                sent = co_await state->context.send_state_chunk (chunk);
                if (!sent)
                    record_chunk_failure (framework_error_kind_t::deadline_exceeded);
            }
        }
        catch (const framework_exception_t &error) {
            sent = false;
            record_chunk_failure (error.kind () == framework_error_kind_t::unavailable
                                    ? framework_error_kind_t::unavailable
                                    : framework_error_kind_t::deadline_exceeded);
        }
        catch (...) {
            sent = false;
            record_chunk_failure (framework_error_kind_t::deadline_exceeded);
        }
        if (!sent)
            co_return false;
        if (target_failed && target_failed ())
            co_return false;
    }
    co_return true;
}

task_t<bool> maintenance_runtime_t::send_boundary_records (
  const eligible_relocation_unit_t::canonical_wire_context_t &context,
  const std::vector<protocol::relocation_data_t> &records,
  const relocation_ingress_batch_t &batch)
{
    try {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (reject_boundary_probe && reject_boundary_probe ())
            co_return false;
#endif
        co_return co_await context.send_relocation_data (records, batch);
    }
    catch (...) {
        co_return false;
    }
}

static relocation_terminal_t
source_abort_terminal (stateful_error_t resumed,
                       relocation_terminal_t preserved = relocation_terminal_t::blocked)
{
    return resumed == stateful_error_t::none ? preserved : relocation_terminal_t::recovery_required;
}

task_t<relocation_terminal_t> maintenance_runtime_t::settle_boundary_failure (
  const std::shared_ptr<relocation_terminal_state_t> &state)
{
    if (!abort_target_before_cutover (state->context))
        co_return relocation_terminal_t::recovery_required;
    const auto resumed = co_await abort_relocation_before_cutover (state, false);
    co_return source_abort_terminal (resumed);
}

task_t<void> maintenance_runtime_t::submit_cutover (
  const eligible_relocation_unit_t::canonical_wire_context_t &context,
  const protocol::relocation_cutover_t &cutover)
{
    try {
        (void) co_await context.send_cutover (cutover);
        co_return;
    }
    catch (const framework_exception_t &error) {
        if (error.kind () != framework_error_kind_t::shutting_down)
            throw;
        // Relocation flow §4.4: a cancelled submit does not decide authority.
        co_return;
    }
}

bool maintenance_runtime_t::abort_target_before_cutover (
  const eligible_relocation_unit_t::canonical_wire_context_t &context) noexcept
{
    try {
        return context.abort_target_before_cutover ();
    }
    catch (...) {
        return false;
    }
}

std::shared_ptr<void> maintenance_runtime_t::begin_pending_relocation_unit () noexcept
{
    auto tracking = _shutdown_tracking;
    tracking->pending_units.fetch_add (1, std::memory_order_acq_rel);
    /* The deleter (not `this`) owns the decrement, so it runs correctly
     * even if this maintenance_runtime_t is torn down while the token is
     * still held (Message Follow retention outliving the runtime). */
    return std::shared_ptr<void> (static_cast<void *> (nullptr), [tracking] (void *) {
        tracking->pending_units.fetch_sub (1, std::memory_order_acq_rel);
    });
}

void maintenance_runtime_t::retain_message_follow (
  std::shared_ptr<relocation_terminal_state_t> state)
{
    /* Confirmed target commit (28 §4.4, §10): the source releases its payload
     * and boundary copies and keeps only the Message Follow route. S4, the
     * route becoming removable (18 §2.4), is MessageFollowDuration after the
     * confirmed commit; route_convergence and the SafeToShutdown
     * pending-unit token both end there. */
    state->payload.clear ();
    state->payload.shrink_to_fit ();
    state->records.reset ();
    state->cutover_record.reset ();
    auto tracking = _shutdown_tracking;
    const auto cutover_terminal_at = state->cutover_terminal_at;
    auto token = std::move (state->pending_unit_token);
    const auto cleanup_follow =
      _objects.message_follow_expiry_callback (state->seal_attempt.seal.token);
    const auto deadline = state->follow_deadline;
    const auto now = std::chrono::steady_clock::now ();
    auto retention = std::make_shared<task_t<void>> (
      deadline > now
        ? ::zlink::framework::detail::delay (
            _delay_owner, std::chrono::duration_cast<std::chrono::milliseconds> (deadline - now))
        : task_t<void> (result_t<void>::success ()));
    detail::observe_task_terminal (
      *retention,
      [retention, tracking, cutover_terminal_at, metrics = _metrics, kind = state->source.kind,
       token = std::move (token),
       cleanup_follow = std::move (cleanup_follow)] (const result_t<void> &result) mutable {
          if (cleanup_follow)
              cleanup_follow ();
          if (cutover_terminal_at == std::chrono::steady_clock::time_point{})
              return;
          {
              std::lock_guard lock (tracking->metric_mutex);
              if (result && tracking->route_convergence_metric) {
                  const auto elapsed = std::chrono::duration<double> (
                    std::chrono::steady_clock::now () - cutover_terminal_at);
                  tracking->route_convergence_metric (elapsed.count ());
              }
          }
          if (result && metrics)
              metrics->convergence (kind, std::chrono::duration<double> (
                                            std::chrono::steady_clock::now () - cutover_terminal_at)
                                            .count ());
          token.reset ();
      });
}

relocation_authority_fence_t
maintenance_runtime_t::source_fence (const relocation_terminal_state_t &state)
{
    const auto &coordinator = state.context.coordinator;
    return {state.source.kind,
            state.source.key,
            coordinator.expected_authority_store_version,
            {coordinator.owner_id, static_cast<std::int64_t> (coordinator.lease_generation)},
            state.target_owner,
            state.context.relocation,
            coordinator.node_routing_id,
            coordinator.node_generation,
            state.context.target_attempt_generation,
            state.context.target_node_routing_id,
            state.context.target_node_generation};
}

task_t<source_relocation_settlement_t>
maintenance_runtime_t::settle_relocation (std::shared_ptr<relocation_terminal_state_t> state,
                                          std::vector<object_ref_t> participants,
                                          bool before_cutover)
{
    /* Source authority settlement (28 §4.4, 01 §6.1/§10), the only place that
     * ends a unit after relay-ready: the cutover submit terminal is neither
     * success nor failure. Before the Restore deadline the source reads the
     * primary authority row. Restore expiry or the start of host drain
     * permits the Preserve fence until the stop deadline. */
    const auto fence = source_fence (*state);
    std::stop_source settlement_stop;
    const auto host_stop =
      _delay_owner ? _delay_owner->relocation_stop_token () : std::stop_token{};
    std::stop_callback cancel_settlement (host_stop,
                                          [&settlement_stop] { settlement_stop.request_stop (); });
    location_store_cancellation_t cancellation;
    if (_delay_owner) {
        cancellation = {settlement_stop.get_token (),
                        std::make_shared<const std::function<void ()>> (
                          [owner = _delay_owner, source = settlement_stop] () mutable {
                              if (owner->relocation_deadline_reached ())
                                  source.request_stop ();
                          })};
    }
    std::optional<std::chrono::steady_clock::time_point> missing_observed_at;
    std::optional<std::chrono::steady_clock::time_point> lease_expires_at;
    source_relocation_settlement_t last_missing;
    for (;;) {
        const auto stop_at = _delay_owner ? _delay_owner->stop_deadline () : std::nullopt;
        const auto now = std::chrono::steady_clock::now ();
        if (cancellation.stop_requested ())
            co_return source_relocation_settlement_t{};
        const auto preserve =
          before_cutover || stop_at.has_value () || now >= state->context.restore_deadline;
        if (!missing_observed_at) {
            const auto settled = co_await settlement_wait (
              _authority->settle_source_relocation (fence, participants, preserve, cancellation));
            if (settled.outcome == relocation_authority_t::source_lease_expired
                && settled.authority_missing && !before_cutover
                && state->context.observe_target_actor_leave) {
                missing_observed_at = std::chrono::steady_clock::now ();
                last_missing = settled;
            } else if (settled.outcome != relocation_authority_t::unsettled) {
                co_return settled;
            }
        }
        if (cancellation.stop_requested ())
            co_return source_relocation_settlement_t{};
        if (missing_observed_at) {
            const auto lease = co_await settlement_wait (
              _authority->observe_owner_lease (fence.source_owner, cancellation));
            if (cancellation.stop_requested ())
                co_return source_relocation_settlement_t{};
            if (lease.state == owner_lease_state_t::expired)
                lease_expires_at = std::chrono::steady_clock::time_point::min ();
            else if (lease.state == owner_lease_state_t::live)
                lease_expires_at = lease.expires_at;
            // Sample time before checking the notice so a timely notice cannot lose
            // to check ordering (Location runtime §10).
            const auto check_now = std::chrono::steady_clock::now ();
            const auto evidence_deadline =
              lease_expires_at ? std::min (state->context.restore_deadline, *lease_expires_at)
                               : state->context.restore_deadline;
            const auto arrived_at =
              co_await settlement_wait (state->context.observe_target_actor_leave ());
            if (cancellation.stop_requested ())
                co_return source_relocation_settlement_t{};
            if (arrived_at
                && (*arrived_at <= *missing_observed_at || *arrived_at < evidence_deadline))
                co_return source_relocation_settlement_t{
                  relocation_authority_t::target_committed, {}, false};
            if (check_now >= evidence_deadline)
                co_return last_missing;
        }
        // Relocation flow §4.4: only a different selected route can
        // require another complete boundary batch. Wait for its admission.
        const auto route = state->context.target_route ? state->context.target_route ()
                                                       : std::pair<std::uint64_t, bool>{0, false};
        const auto draining = _delay_owner && _delay_owner->stop_deadline ().has_value ();
        if (!preserve && !missing_observed_at
            && (draining || std::chrono::steady_clock::now () >= state->context.restore_deadline))
            continue;
        if (state->cutover_record && !preserve && !missing_observed_at && route.second
            && route.first != state->submitted_route_generation) {
            state->submitted_route_generation = route.first;
            if (co_await settlement_wait (
                  send_boundary_records (state->context, *state->records, state->batch))
                && !cancellation.stop_requested ())
                co_await settlement_wait (submit_cutover (state->context, *state->cutover_record));
        }
        try {
            co_await settlement_wait (::zlink::framework::detail::delay (
              _delay_owner, dispatch_limits::management_retry_interval, draining));
        }
        catch (const framework_exception_t &error) {
            if (error.kind () != framework_error_kind_t::shutting_down)
                throw;
            // Host drain wakes the management wait. The authority decision
            // remains with the Store until the stop deadline (Relocation flow §4.4, Host relocation §14).
        }
    }
}

std::optional<std::uint64_t> maintenance_runtime_t::committed_message_follow_target (
  const decltype (source_relocation_settlement_t::follow_generations) &routes,
  const object_ref_t &source,
  std::chrono::steady_clock::time_point deadline)
{
    // Heterogeneous lookup avoids allocating a key on each message.
    const auto target = routes.find (std::pair{source.kind, std::string_view{source.key}});
    if (target == routes.end () || std::chrono::steady_clock::now () >= deadline)
        return std::nullopt;
    return target->second;
}

task_t<std::pair<relocation_terminal_t, relocation_reason_t>>
maintenance_runtime_t::apply_relocation_settlement (
  const std::shared_ptr<relocation_terminal_state_t> &state,
  const std::vector<object_ref_t> &participants,
  const source_relocation_settlement_t &settled)
{
    const auto token = state->seal_attempt.seal.token;
    if (settled.outcome == relocation_authority_t::target_committed)
        state->follow_deadline =
          std::chrono::steady_clock::now () + _limits.message_follow_duration;
    const auto deliver =
      [forward = state->context.send_application, deadline = state->follow_deadline,
       follows = std::make_shared<const decltype (settled.follow_generations)> (
         settled.follow_generations)] (const object_ref_t &owner, const turn_record_t &record) {
          if (!forward)
              return;
          forward (owner, record, committed_message_follow_target (*follows, owner, deadline));
      };
    switch (settled.outcome) {
        case relocation_authority_t::target_committed: {
            state->metric->complete (settled.outcome);
            const auto finalized = co_await _objects.finalize_relocation_cutover (token, deliver);
            if (finalized == stateful_error_t::none && _committed_terminal) {
                auto &captured_participants = state->seal_attempt.seal.participants;
                auto &boundary_participants = state->batch.participants;
                assert (captured_participants.size () == boundary_participants.size ());
                for (std::size_t index = 0; index != captured_participants.size (); ++index) {
                    auto &captured = captured_participants[index];
                    auto &boundary = boundary_participants[index];
                    assert (captured.owner == boundary.owner);
                    auto committed = std::move (captured.pending_application);
                    committed.insert (committed.end (),
                                      std::make_move_iterator (boundary.records.begin ()),
                                      std::make_move_iterator (boundary.records.end ()));
                    _committed_terminal (captured.owner, committed);
                }
            }
            co_return std::pair{relocation_terminal_t::completed, relocation_reason_t::none};
        }
        case relocation_authority_t::source_preserved:
            if (state->context.before_source_preserved_resume) {
                try {
                    co_await state->context.before_source_preserved_resume (settled);
                }
                catch (...) {
                }
            }
            /* The captured queue and timers, then the retained boundary and
             * post-boundary records, return to the source queue in original
             * acceptance order and dispatch reopens. */
            (void) co_await resume_preserved_source (state);
            co_return std::pair{relocation_terminal_t::blocked,
                                relocation_reason_t::restore_failed};
        case relocation_authority_t::closed_before_relocation:
            state->metric->complete (settled.outcome);
            (void) co_await resume_preserved_source (state);
            co_return std::pair{relocation_terminal_t::closed_before_relocation,
                                relocation_reason_t::none};
        case relocation_authority_t::unsettled:
            state->metric->complete (settled.outcome);
            // Keep the source sealed. The next owner lookup decides authority.
            co_return std::pair{relocation_terminal_t::blocked,
                                relocation_reason_t::authority_unsettled_at_stop};
        case relocation_authority_t::source_lease_expired:
        case relocation_authority_t::data_lost:
            state->metric->complete (settled.outcome);
            /* Expired-owner terminal: dispatch and Store changes stop for
             * good; each pending request gets Unavailable once. */
            (void) co_await _objects.finalize_relocation_cutover (token, deliver);
            if (_unavailable_terminal) {
                for (const auto &participant : participants) {
                    try {
                        _unavailable_terminal (participant);
                    }
                    catch (...) {
                    }
                }
            }
            co_return settled.outcome == relocation_authority_t::data_lost
              ? std::pair{relocation_terminal_t::data_lost, relocation_reason_t::authority_conflict}
              : std::pair{relocation_terminal_t::recovery_required,
                          settled.authority_missing ? relocation_reason_t::authority_missing
                                                    : relocation_reason_t::owner_lease_expired};
    }
}

task_t<relocation_result_t> maintenance_runtime_t::relocate (
  const object_ref_t &source,
  std::string target_node_id,
  location_owner_token_t target_owner,
  std::size_t encoded_upper_bound,
  inventory_digest_t inventory_digest,
  const std::optional<eligible_relocation_unit_t::canonical_wire_context_t> &canonical_wire,
  std::stop_token cancellation,
  std::uint64_t advertised_receive_chunk_limit_bytes)
{
    auto prepared = co_await relocate_to_ready (
      source, std::move (target_node_id), std::move (target_owner), encoded_upper_bound,
      inventory_digest, canonical_wire, cancellation, advertised_receive_chunk_limit_bytes);
    if (const auto *failed = std::get_if<relocation_result_t> (&prepared))
        co_return *failed;
    co_return co_await std::get<relocation_source_cleanup_t> (prepared) ();
}

task_t<relocation_preparation_t> maintenance_runtime_t::relocate_to_ready (
  const object_ref_t &source,
  std::string target_node_id,
  location_owner_token_t target_owner,
  std::size_t encoded_upper_bound,
  inventory_digest_t inventory_digest,
  const std::optional<eligible_relocation_unit_t::canonical_wire_context_t> &canonical_wire,
  std::stop_token cancellation,
  std::uint64_t advertised_receive_chunk_limit_bytes)
{
    if (!canonical_wire) {
        return task_t<relocation_preparation_t> (
          result_t<relocation_preparation_t>::success (relocation_preparation_t{finish (
            {relocation_terminal_t::blocked, relocation_reason_t::restore_failed, std::nullopt})}));
    }
    auto state = std::make_shared<relocation_terminal_state_t> (
      relocation_terminal_state_t{source, std::move (target_node_id), std::move (target_owner),
                                  encoded_upper_bound, inventory_digest, *canonical_wire,
                                  cancellation, std::make_shared<permit_t> (try_acquire ())});
    state->advertised_receive_chunk_limit_bytes = advertised_receive_chunk_limit_bytes;
    if (!*state->permit) {
        return task_t<relocation_preparation_t> (
          result_t<relocation_preparation_t>::success (relocation_preparation_t{
            finish ({relocation_terminal_t::blocked, relocation_reason_t::permit_unavailable,
                     std::nullopt})}));
    }
    state->metric.emplace (*canonical_wire, source.kind, source.key);
    return relocate_prepare_ready (std::move (state));
}

task_t<relocation_preparation_t>
maintenance_runtime_t::relocate_prepare_ready (std::shared_ptr<relocation_terminal_state_t> state)
{
    /* The in-flight payload budget is acquired before the source admission
     * seal so a unit waiting on the budget keeps serving messages. Chunk
     * sends are awaited one at a time, so one reservation of the effective
     * chunk size bounds this unit's in-flight bytes. */
    state->effective_chunk_limit = std::min<std::uint64_t> (
      _limits.payload_chunk_limit_bytes ? _limits.payload_chunk_limit_bytes
                                        : protocol::service_wire::BOUNDS.relocationChunkBytes,
      protocol::service_wire::BOUNDS.relocationChunkBytes);
    state->effective_chunk_limit = apply_advertised_receive_chunk_limit (
      state->effective_chunk_limit, state->advertised_receive_chunk_limit_bytes);
    state->budget_reserved = std::min (state->effective_chunk_limit, effective_in_flight_budget ());
    co_await acquire_transfer_budget (state->budget_reserved);
    const auto release_reservation = [this, state] {
        if (state->budget_reserved != 0) {
            release_transfer_budget (state->budget_reserved);
            state->budget_reserved = 0;
        }
    };
    const std::vector<object_ref_t> participants{state->source};
    if (!co_await relocate_capture (state, participants)) {
        release_reservation ();
        co_return relocation_preparation_t{std::move (*state->result)};
    }
    /* Start the Restore request first: the eager task enqueues the request
     * frame on the ordered connection before its first suspension, so the
     * relocationState chunks sent next arrive after it. A target can reply
     * with relocationFailed while chunks are still in flight; observe that
     * existing terminal between sends so it stops the outbound transfer.
     * Relay-ready still arrives only after every chunk was assembled and
     * restored, and is awaited after the chunk sends complete. */
    auto prepared = relocate_prepare_target (state);
    const auto chunks_sent = co_await relocate_send_state_chunks (state, [&prepared] {
        if (!prepared.await_ready ())
            return false;
        const auto &result = detail::task_result_access_t::read (prepared);
        return !result || !result.value ();
    });
    release_reservation ();
    const auto target_ready = co_await prepared;
    if (!target_ready && !state->prepare_reply_unknown)
        co_return relocation_preparation_t{std::move (*state->result)};
    if (target_ready && !chunks_sent) {
        /* The target replied ready without every chunk — treat it as an
         * exact target failure before cutover. */
        const auto terminal = co_await settle_boundary_failure (state);
        state->result.emplace (
          finish ({terminal, relocation_reason_t::restore_failed, std::nullopt}));
        co_return relocation_preparation_t{std::move (*state->result)};
    }
    co_return relocation_preparation_t{
      relocation_source_cleanup_t{[this, state] { return relocate_source_cleanup (state); }}};
}

task_t<relocation_result_t>
maintenance_runtime_t::relocate_source_cleanup (std::shared_ptr<relocation_terminal_state_t> state)
{
    if (state->prepare_reply_unknown) {
        // §9: no boundary or cutover may be submitted without a matching Ready;
        // start Preserve immediately without waiting for restore_deadline.
        state->permit.reset ();
        const std::vector<object_ref_t> participants{state->source};
        auto settled = co_await settle_relocation (state, participants, /*before_cutover=*/true);
        if (settled.outcome == relocation_authority_t::source_preserved) {
            settled.preserve_failure_kind = state->resolve_preserve_failure_kind ();
        }
        if (settled.outcome == relocation_authority_t::target_committed
            || settled.outcome == relocation_authority_t::source_lease_expired
            || settled.outcome == relocation_authority_t::data_lost) {
            auto [error, batch] =
              _objects.begin_relocation_boundary (state->seal_attempt.seal.token, {}, {});
            if (error != stateful_error_t::none)
                throw framework_exception_t (framework_error_kind_t::internal_failure,
                                             "Cannot close the settled source capture");
            state->batch = std::move (batch);
        }
        const auto [terminal, reason] =
          co_await apply_relocation_settlement (state, participants, settled);
        if (terminal == relocation_terminal_t::completed)
            retain_message_follow (state);
        co_return finish ({terminal, reason, std::nullopt, {}, state->handoff, {}, settled});
    }
    if (!co_await relocate_boundary_and_send (state))
        co_return std::move (*state->result);
    (void) co_await relocate_cutover (state);
    co_return std::move (*state->result);
}

task_t<bool> maintenance_runtime_t::capture_relocation_session_bindings (
  eligible_relocation_unit_t::canonical_wire_context_t &context)
{
    if (!context.capture_session_bindings)
        co_return true;
    auto bindings = co_await context.capture_session_bindings ();
    if (!bindings)
        co_return false;
    context.session_bindings = std::move (*bindings);
    co_return true;
}

task_t<bool>
maintenance_runtime_t::relocate_capture (std::shared_ptr<relocation_terminal_state_t> state,
                                         const std::vector<object_ref_t> &participants)
{
    const auto seal_sessions = [this, state] {
        return capture_relocation_session_bindings (state->context);
    };
    std::optional<std::string> preparing_version;
    const auto begin_capture = [] (maintenance_runtime_t &runtime,
                                   relocation_terminal_state_t &source_state,
                                   const std::vector<object_ref_t> &sealed,
                                   std::optional<std::string> &version) -> task_t<bool> {
        source_state.sealed_at = std::chrono::steady_clock::now ();
        source_state.pending_unit_token = runtime.begin_pending_relocation_unit ();
        version = co_await runtime._authority->begin_source_capture (
          sealed, source_fence (source_state), source_state.context.application_version);
        co_return version.has_value ();
    };
    state->seal_attempt = co_await _objects.try_seal_relocation_aggregate (
      participants, state->cancellation, seal_sessions, [&, this] (const auto &sealed) {
          return begin_capture (*this, *state, sealed, preparing_version);
      });
    if (state->seal_attempt.error != stateful_error_t::none) {
        const bool preparing_attempted = state->seal_attempt.seal.token != 0;
        // Host relocation §12. Observe Closing before releasing the seal lets
        // destroy delete the row. A failed Preparing has no fence to poll.
        const auto settlement = co_await settlement_wait (_authority->settle_source_relocation (
          source_fence (*state), participants, false, state->cancellation));
        auto resumed = stateful_error_t::none;
        if (preparing_attempted)
            resumed = co_await abort_relocation_before_cutover (state, true, participants);
        if (settlement.outcome == relocation_authority_t::closed_before_relocation) {
            state->metric->complete (settlement.outcome);
            state->result.emplace (finish ({relocation_terminal_t::closed_before_relocation,
                                            relocation_reason_t::none, std::nullopt}));
            co_return false;
        }
        if (!preparing_attempted)
            state->metric->complete (std::nullopt);
        const bool store_failed = preparing_attempted && !preparing_version;
        const auto terminal =
          source_abort_terminal (resumed, store_failed ? relocation_terminal_t::store_failed
                                                       : relocation_terminal_t::blocked);
        const auto reason = state->seal_attempt.error == stateful_error_t::backpressured
                              ? relocation_reason_t::turn_active
                              : relocation_reason_t::restore_failed;
        state->result.emplace (
          finish ({terminal, store_failed ? relocation_reason_t::store_write_failed : reason,
                   std::nullopt}));
        co_return false;
    }
    co_return co_await relocate_encode (state, *preparing_version);
}

task_t<bool>
maintenance_runtime_t::relocate_encode (std::shared_ptr<relocation_terminal_state_t> state,
                                        const std::string &preparing_version)
{
    /* The captured payload stays only in source memory: it is chunked onto
     * the wire and retained until authority settles. Nothing is
     * written to the Relocation Store on this path. */
    std::optional<std::pair<relocation_terminal_t, relocation_reason_t>> failed;
    std::exception_ptr cause;
    const auto reject = [&] (relocation_reason_t reason) {
        failed.emplace (relocation_terminal_t::blocked, reason);
        cause = std::current_exception ();
    };
    try {
        if (state->context.augment_frozen
            && !state->context.augment_frozen (state->seal_attempt.seal.participants))
            throw protocol::service_wire_error_t (
              "Relocation participants do not contain the Actor of this Join");
        std::uint32_t checksum = 0;
        state->payload = encode_envelope (
          state->seal_attempt.seal.participants, state->context.relocation,
          state->context.application_version, state->context.session_bindings, &checksum);
        if (state->payload.size () > state->encoded_upper_bound)
            throw std::length_error ("Relocation payload exceeds the source's encoded bound");
        state->manifest =
          plan_relocation_payload (state->payload.size (), state->effective_chunk_limit, checksum);
        if (state->manifest.chunk_count > protocol::service_wire::BOUNDS.relocationChunkCount)
            throw std::length_error ("Relocation payload exceeds the wire chunk count");
    }
    catch (const std::length_error &) {
        reject (relocation_reason_t::payload_bound_exceeded);
    }
    catch (...) {
        reject (relocation_reason_t::payload_encoding_failed);
    }
    if (!failed) {
        if (co_await _authority->capture_source (state->source, preparing_version)) {
            state->metric->record_bytes (state->payload.size ());
            co_return true;
        }
        failed.emplace (relocation_terminal_t::store_failed,
                        relocation_reason_t::store_write_failed);
    }
    const auto resumed = co_await abort_relocation_before_cutover (state, true);
    state->result.emplace (
      finish ({source_abort_terminal (resumed, failed->first), failed->second, std::nullopt}));
    // The host result carries neither the object nor the cause, so the host log keeps both.
    if (cause && state->context.monitoring) {
        std::string message = std::string ("Relocation source could not encode ")
                              + runtime::metric_object_kind (state->source.kind) + " '"
                              + state->source.key + "'";
        try {
            std::rethrow_exception (cause);
        }
        catch (const std::exception &error) {
            message.append (": ").append (error.what ());
        }
        catch (...) {
        }
        state->context.monitoring->runtime_failures->report_diagnostic (
          std::make_exception_ptr (std::runtime_error (message)));
    }
    co_return false;
}

task_t<bool>
maintenance_runtime_t::relocate_prepare_target (std::shared_ptr<relocation_terminal_state_t> state)
{
    state->handoff.emplace (target_only_cas_t{{state->source},
                                              state->target_node_id,
                                              state->target_owner,
                                              state->inventory_digest,
                                              state->manifest});
    const std::vector<frozen_object_state_t> participants{
      state->seal_attempt.seal.participants.front ()};
    const auto prepared = co_await runtime::await_result (
      prepare_target (state->context, participants, state->manifest));
    if (!prepared)
        co_return detail::propagate_failure<bool> (prepared,
                                                   "relocation target preparation failed");
    if (prepared.value ().reason != relocation_reason_t::none) {
        // An Actor Join with no matching failure still needs a Store decision (§9).
        if (!prepared.value ().failure_code && state->context.observe_target_actor_leave) {
            state->prepare_reply_unknown = true;
            state->record_first_unknown_failure_kind (
              prepared.value ().unknown_failure_kind.value_or (
                framework_error_kind_t::deadline_exceeded));
            co_return false;
        }
        const auto resumed = co_await abort_relocation_before_cutover (
          state, prepared.value ().failure_code.has_value ());
        auto result =
          finish ({source_abort_terminal (resumed), prepared.value ().reason, std::nullopt});
        result.target_failure_code = prepared.value ().failure_code;
        state->result.emplace (std::move (result));
        co_return false;
    }
    co_return true;
}

task_t<bool> maintenance_runtime_t::relocate_boundary_and_send (
  std::shared_ptr<relocation_terminal_state_t> state)
{
    const auto boundary = _objects.begin_relocation_boundary (
      state->seal_attempt.seal.token,
      [forward = state->context.send_application] (const object_ref_t &owner,
                                                   const turn_record_t &record) {
          if (forward)
              forward (owner, record, owner.authority_owner_generation);
      },
      {state->context.coordinator.owner_id, state->context.coordinator.lease_generation,
       state->context.coordinator.node_routing_id, state->context.coordinator.node_generation});
    const auto boundary_error = boundary.first;
    state->batch = boundary.second;
    if (boundary_error != stateful_error_t::none) {
        const auto terminal = co_await settle_boundary_failure (state);
        state->result.emplace (
          finish ({terminal, relocation_reason_t::restore_failed, std::nullopt}));
        co_return false;
    }
    state->records = build_boundary_records ({state->seal_attempt.seal.participants.front ()},
                                             state->context, state->batch, state->failure);
    if (state->context.target_route) {
        const auto route = state->context.target_route ();
        state->submitted_route_generation = route.second ? route.first : 0;
    }
    bool records_sent = false;
    if (state->records)
        records_sent =
          co_await send_boundary_records (state->context, *state->records, state->batch);
    if (!records_sent) {
        const auto terminal = co_await settle_boundary_failure (state);
        state->result.emplace (finish (
          {terminal, state->failure, std::nullopt,
           state->records.value_or (std::vector<protocol::relocation_data_t>{}), state->handoff}));
        co_return false;
    }
    co_return true;
}

task_t<bool>
maintenance_runtime_t::relocate_cutover (std::shared_ptr<relocation_terminal_state_t> state)
{
    const protocol::relocation_object_t object{
      to_wire_object_kind (state->source.kind),
      state->seal_attempt.seal.participants.front ().stable_type, state->source.key,
      state->source.object_generation, state->source.authority_owner_generation};
    auto cutover = protocol::relocation_cutover_t{
      state->context.relocation, state->context.target_attempt_generation,
      state->context.coordinator, protocol::pb::RELOCATION_ROLE_SOURCE, object};
    cutover.boundary_record_count = state->records->size ();
    cutover.boundary_checksum_crc32c = compute_relocation_boundary_checksum (
      *state->records, &protocol::relocation_data_t::frozen_wire_bytes);
    const auto cutover_result = co_await await_result (submit_cutover (state->context, cutover));
    const auto terminal_now = std::chrono::steady_clock::now ();
    state->cutover_terminal_at = terminal_now;
    if (_metrics && state->sealed_at != std::chrono::steady_clock::time_point{})
        _metrics->interruption (
          state->source.kind,
          std::chrono::duration<double> (terminal_now - state->sealed_at).count ());
    const auto stall = state->sealed_at != std::chrono::steady_clock::time_point{}
                         ? terminal_now - state->sealed_at
                         : std::chrono::steady_clock::duration::zero ();
    cutover_result.value ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (runtime::after_cutover_submission)
        co_await runtime::after_cutover_submission ();
#endif
    state->cutover_record = cutover;
    // The relocation execution permit ends at the cutover submit terminal.
    state->permit.reset ();
    const std::vector<object_ref_t> participants{state->source};
    const auto settled = co_await settle_relocation (state, participants);
    const auto applied = co_await apply_relocation_settlement (state, participants, settled);
    const auto terminal = applied.first;
    const auto reason = applied.second;
    state->result.emplace (
      finish ({terminal, reason, std::nullopt, *state->records, state->handoff, stall, settled}));
    if (terminal == relocation_terminal_t::completed)
        retain_message_follow (state);
    co_return terminal == relocation_terminal_t::completed;
}

relocation_result_t maintenance_runtime_t::recover (object_kind_t kind,
                                                    const std::string &key,
                                                    stateful_object_runtime_t &target,
                                                    std::stop_token cancellation)
{
    std::optional<authority_relocation_reference_t> authority;
    try {
        authority = _authority->read (kind, key);
    }
    catch (...) {
        return finish ({relocation_terminal_t::recovery_required,
                        relocation_reason_t::authority_publish_failed, std::nullopt});
    }
    if (!authority) {
        return finish (
          {relocation_terminal_t::conflict, relocation_reason_t::authority_conflict, std::nullopt});
    }
    /* Direct transfer keeps the payload's only original in the source
     * process memory. A store-mediated payload recovery path no longer
     * exists; an interrupted transfer whose source is gone is data loss.
     * The unused arguments stay for the recovery-orchestration callers. */
    (void) target;
    (void) cancellation;
    return finish (
      {relocation_terminal_t::data_lost, relocation_reason_t::payload_missing, authority});
}

aggregate_relocation_result_t
maintenance_runtime_t::recover_aggregate (const std::vector<object_ref_t> &sources,
                                          stateful_object_runtime_t &target,
                                          std::stop_token cancellation)
{
    if (sources.size () < 2) {
        return {relocation_terminal_t::conflict, relocation_reason_t::inventory_mismatch, {}};
    }
    std::vector<authority_relocation_reference_t> authority;
    try {
        auto canonical_sources = sources;
        std::sort (canonical_sources.begin (), canonical_sources.end (),
                   [] (const object_ref_t &left, const object_ref_t &right) {
                       if (left.kind != right.kind)
                           return left.kind < right.kind;
                       return left.key < right.key;
                   });
        for (std::size_t index = 1; index != canonical_sources.size (); ++index) {
            if (canonical_sources[index - 1].kind == canonical_sources[index].kind
                && canonical_sources[index - 1].key == canonical_sources[index].key) {
                return {
                  relocation_terminal_t::conflict, relocation_reason_t::inventory_mismatch, {}};
            }
        }
        authority.reserve (sources.size ());
        for (const auto &source : sources) {
            const auto current = _authority->read (source.kind, source.key);
            if (!current || current->source != source) {
                return {
                  relocation_terminal_t::conflict, relocation_reason_t::authority_conflict, {}};
            }
            authority.push_back (*current);
        }
    }
    catch (...) {
        return {relocation_terminal_t::recovery_required,
                relocation_reason_t::authority_publish_failed,
                {}};
    }

    const auto &root = authority.front ();
    for (const auto &current : authority) {
        if (!authority_relocation_payload_codec_t::same_settlement_identity (current, root)) {
            return {relocation_terminal_t::data_lost, relocation_reason_t::inventory_mismatch,
                    authority};
        }
    }

    /* Direct transfer keeps the payload's only original in the source
     * process memory; there is no store-mediated aggregate payload to
     * recover from. */
    (void) target;
    (void) cancellation;
    return {relocation_terminal_t::data_lost, relocation_reason_t::payload_missing, authority};
}

task_t<aggregate_relocation_result_t> maintenance_runtime_t::relocate_aggregate (
  const std::vector<object_ref_t> &sources,
  std::string target_node_id,
  location_owner_token_t target_owner,
  std::size_t encoded_upper_bound,
  inventory_digest_t inventory_digest,
  const std::optional<eligible_relocation_unit_t::canonical_wire_context_t> &canonical_wire,
  std::stop_token cancellation,
  std::uint64_t advertised_receive_chunk_limit_bytes)
{
    if (sources.size () < 2 || !canonical_wire || !_aggregate_authority) {
        co_return aggregate_relocation_result_t{
          relocation_terminal_t::blocked, relocation_reason_t::restore_failed, {}};
    }
    auto permit = std::make_shared<permit_t> (try_acquire ());
    if (!*permit) {
        co_return aggregate_relocation_result_t{
          relocation_terminal_t::blocked, relocation_reason_t::permit_unavailable, {}};
    }
    auto state = std::make_shared<relocation_terminal_state_t> ();
    state->source = relocation_primary (sources);
    state->target_node_id = target_node_id;
    state->target_owner = target_owner;
    state->encoded_upper_bound = encoded_upper_bound;
    state->context = *canonical_wire;
    state->cancellation = cancellation;
    state->metric.emplace (state->context, state->source.kind, state->source.key);
    state->advertised_receive_chunk_limit_bytes = advertised_receive_chunk_limit_bytes;
    state->effective_chunk_limit = std::min<std::uint64_t> (
      _limits.payload_chunk_limit_bytes ? _limits.payload_chunk_limit_bytes
                                        : protocol::service_wire::BOUNDS.relocationChunkBytes,
      protocol::service_wire::BOUNDS.relocationChunkBytes);
    state->effective_chunk_limit = apply_advertised_receive_chunk_limit (
      state->effective_chunk_limit, state->advertised_receive_chunk_limit_bytes);
    if (!co_await relocate_capture (state, sources))
        co_return aggregate_relocation_result_t{state->result->terminal, state->result->reason, {}};
    const auto &seal = state->seal_attempt.seal;
    state->budget_reserved = std::min (state->effective_chunk_limit, effective_in_flight_budget ());
    co_await acquire_transfer_budget (state->budget_reserved);
    auto prepared = std::make_shared<task_t<relocation_prepare_result_t>> (
      prepare_target (state->context, state->seal_attempt.seal.participants, state->manifest));
    const auto chunks_sent = co_await relocate_send_state_chunks (state, [prepared] {
        if (!prepared->await_ready ())
            return false;
        const auto &result = detail::task_result_access_t::read (*prepared);
        return !result || result.value ().reason != relocation_reason_t::none;
    });
    release_transfer_budget (state->budget_reserved);
    state->budget_reserved = 0;
    auto target_prepare = relocation_prepare_result_t{relocation_reason_t::restore_failed};
    try {
        target_prepare = co_await *prepared;
    }
    catch (...) {
        target_prepare.reason = relocation_reason_t::restore_failed;
    }
    if (target_prepare.reason != relocation_reason_t::none || !chunks_sent) {
        const auto resumed = co_await abort_relocation_before_cutover (
          state, target_prepare.failure_code.has_value ());
        co_return aggregate_relocation_result_t{source_abort_terminal (resumed),
                                                target_prepare.reason != relocation_reason_t::none
                                                  ? target_prepare.reason
                                                  : relocation_reason_t::restore_failed,
                                                {}};
    }
    const target_only_cas_t handoff{sources, target_node_id, target_owner, inventory_digest,
                                    state->manifest};
    const auto [boundary_error, batch] = _objects.begin_relocation_boundary (
      seal.token,
      [forward = state->context.send_application] (const object_ref_t &owner,
                                                   const turn_record_t &record) {
          if (forward)
              forward (owner, record, owner.authority_owner_generation);
      },
      {state->context.coordinator.owner_id, state->context.coordinator.lease_generation,
       state->context.coordinator.node_routing_id, state->context.coordinator.node_generation});
    auto failure = relocation_reason_t::restore_failed;
    const auto records =
      boundary_error == stateful_error_t::none
        ? build_boundary_records (seal.participants, state->context, batch, failure)
        : std::nullopt;
    if (state->context.target_route) {
        const auto route = state->context.target_route ();
        state->submitted_route_generation = route.second ? route.first : 0;
    }
    bool records_sent = false;
    if (records)
        records_sent = co_await send_boundary_records (state->context, *records, batch);
    if (!records_sent) {
        const auto terminal = co_await settle_boundary_failure (state);
        co_return aggregate_relocation_result_t{
          terminal,
          failure,
          {},
          records.value_or (std::vector<protocol::relocation_data_t>{}),
          handoff};
    }
    /* 28 §6 (target-only owner CAS): the multi-object location update's
     * atomic authority CAS is the target's decision, driven by
     * commit_relocation_target_authority /
     * _aggregate_relocation_authority on the public host layer (after
     * cutover is observed there, or on the ready-fallback timeout) — same
     * as the single-object path, which never runs a source-side
     * prepare/commit at all. Running a second 2-phase prepare+commit here,
     * on the source, ahead of cutover, would let the source (and any peer
     * observing its store) see a committed authority before the target
     * has verified anything, which is exactly the ordering 28 §6
     * forbids. The source's only remaining job is to hand the boundary
     * records to the wire and send cutover; the target owns the CAS. */
    /* Cutover carries the same principal object identity as the Restore
     * request so the target binds it to the prepared attempt. */
    const auto principal =
      std::find_if (seal.participants.begin (), seal.participants.end (),
                    [] (const frozen_object_state_t &candidate) {
                        return candidate.owner.kind == object_kind_t::user_spot
                               || candidate.owner.kind == object_kind_t::instance_spot;
                    });
    const auto &root =
      principal != seal.participants.end () ? *principal : seal.participants.front ();
    auto cutover = protocol::relocation_cutover_t{
      state->context.relocation,
      state->context.target_attempt_generation,
      state->context.coordinator,
      protocol::pb::RELOCATION_ROLE_SOURCE,
      {to_wire_object_kind (root.owner.kind), root.stable_type, root.owner.key,
       root.owner.object_generation, root.owner.authority_owner_generation}};
    cutover.boundary_record_count = records->size ();
    cutover.boundary_checksum_crc32c = compute_relocation_boundary_checksum (
      *records, &protocol::relocation_data_t::frozen_wire_bytes);
    const auto cutover_result = co_await await_result (submit_cutover (state->context, cutover));
    state->cutover_terminal_at = std::chrono::steady_clock::now ();
    if (_metrics)
        _metrics->interruption (
          state->source.kind,
          std::chrono::duration<double> (state->cutover_terminal_at - state->sealed_at).count ());
    cutover_result.value ();
    state->target_owner = target_owner;
    state->batch = batch;
    state->records = *records;
    state->cutover_record = cutover;
    const auto settled = co_await settle_relocation (state, sources);
    const auto applied = co_await apply_relocation_settlement (state, sources, settled);
    const auto terminal = applied.first;
    const auto reason = applied.second;
    if (terminal == relocation_terminal_t::completed)
        retain_message_follow (state);
    co_return aggregate_relocation_result_t{terminal, reason, {}, *records, handoff, settled};
}

relocation_gate_snapshot_t maintenance_runtime_t::gate_snapshot () const
{
    std::lock_guard lock (_shutdown_tracking->gate_mutex);
    return _shutdown_tracking->gate;
}

std::uint64_t maintenance_runtime_t::apply_advertised_receive_chunk_limit (
  std::uint64_t local_limit_bytes, std::uint64_t advertised_receive_chunk_limit_bytes) noexcept
{
    if (advertised_receive_chunk_limit_bytes == 0)
        return local_limit_bytes;
    return std::min (local_limit_bytes, advertised_receive_chunk_limit_bytes);
}

std::uint32_t maintenance_runtime_t::crc32c (const std::vector<std::uint8_t> &payload) noexcept
{
    std::uint32_t crc = 0xffffffffu;
    for (const auto byte : payload) {
        crc ^= byte;
        for (int bit = 0; bit != 8; ++bit)
            crc =
              (crc >> 1)
              ^ (0x82f63b78u & static_cast<std::uint32_t> (-static_cast<std::int32_t> (crc & 1u)));
    }
    return ~crc;
}

namespace
{

std::string_view participant_sort_word (object_kind_t kind) noexcept
{
    return kind == object_kind_t::actor ? "actor" : "spot";
}

/* Canonical participant inventory order (28 §4.2): UTF-8 authority-key
 * bytes. The cross-language authority-key preimage is
 * "authority\0{actor|spot}\0{Id}", so the order is the kind word first and
 * the raw object-id bytes second. */
bool participant_order_less (const object_ref_t &left, const object_ref_t &right) noexcept
{
    const auto left_word = participant_sort_word (left.kind);
    const auto right_word = participant_sort_word (right.kind);
    if (left_word != right_word)
        return left_word < right_word;
    return left.key < right.key;
}

bool all_digits (std::string_view value) noexcept
{
    if (value.empty () || value.size () > 20)
        return false;
    for (const auto character : value) {
        if (character < '0' || character > '9')
            return false;
    }
    return true;
}

/* Synthetic identity for a logical timer that was registered without the
 * enriched schema fields. Its schema name is the decimal timer id and the
 * handler type is this sentinel, which lets a C++ target reconstruct the
 * original bare registration exactly. */
constexpr std::string_view bare_timer_handler_type = "LogicalTimer";

} // namespace

std::vector<std::uint8_t> maintenance_runtime_t::encode_envelope (
  const std::vector<frozen_object_state_t> &participants,
  const protocol::relocation_id_t &relocation,
  std::uint64_t application_version,
  const std::vector<relocation_session_binding_t> &session_bindings,
  std::uint32_t *checksum)
{
    if (participants.empty () || (relocation.high == 0 && relocation.low == 0))
        throw protocol::service_wire_error_t ("Relocation envelope has no identity");
    const auto ordered = canonical_participants (participants);
    for (std::size_t index = 0; index != ordered.size (); ++index) {
        const auto &frozen = *ordered[index];
        if (frozen.owner.key.empty () || frozen.stable_type.empty ()
            || frozen.owner.object_generation == 0 || frozen.owner.authority_owner_generation == 0)
            throw protocol::service_wire_error_t ("Relocation participant has no identity");
        if (frozen.timers.size () > max_logical_timers)
            throw std::length_error ("Relocation participant exceeds the timer count");
        if (index != 0 && !participant_order_less (ordered[index - 1]->owner, frozen.owner))
            throw protocol::service_wire_error_t ("Relocation participants are not unique");
    }
    const auto principal = std::find_if (
      participants.begin (), participants.end (), [] (const frozen_object_state_t &candidate) {
          return candidate.owner.kind == object_kind_t::user_spot
                 || candidate.owner.kind == object_kind_t::instance_spot;
      });
    const auto &root = principal != participants.end () ? *principal : participants.front ();

    protocol::relocation_envelope_t envelope;
    envelope.relocation = relocation;
    envelope.object = {to_wire_object_kind (root.owner.kind), root.stable_type, root.owner.key,
                       root.owner.object_generation, root.owner.authority_owner_generation};
    if (application_version
        > static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ()))
        throw protocol::service_wire_error_t ("Relocation application version is out of range");
    envelope.application_version = static_cast<std::int64_t> (application_version);
    for (std::size_t index = 0; index != ordered.size (); ++index) {
        const auto &participant = *ordered[index];
        const auto binding = std::find_if (
          session_bindings.begin (), session_bindings.end (),
          [&participant] (const auto &candidate) {
              return participant.owner.kind == object_kind_t::actor
                     && candidate.first.actor_id == participant.owner.key
                     && candidate.first.object_generation == participant.owner.object_generation;
          });
        if (binding != session_bindings.end ()) {
            auto token = binding->second;
            token.participant_id = static_cast<std::uint64_t> (index + 1);
            envelope.session_bindings.push_back (std::move (token));
        }
    }
    if (envelope.session_bindings.size () != session_bindings.size ())
        throw protocol::service_wire_error_t (
          "relocation Session binding does not match the participant inventory");


    for (std::size_t index = 0; index != ordered.size (); ++index) {
        const auto &frozen = *ordered[index];
        const auto participant_id = static_cast<std::uint64_t> (index) + 1;
        envelope.application_states.push_back ({participant_id, true, frozen.application_state});

        // The queue position is the wire order. A turn's own sequence names its admission on
        // this node, and a native Spot original has none.
        std::uint64_t order = 0;
        for (const auto &record : frozen.pending_application) {
            if (record.frozen_record)
                envelope.saved_work.push_back ({participant_id, ++order, *record.frozen_record});
            else if (record.application_record)
                envelope.saved_work.push_back (
                  {participant_id, ++order,
                   protocol::freeze_saved_record (*record.application_record)});
            else if (!record.payload.empty ())
                envelope.saved_work.push_back ({participant_id, ++order, record.payload});
        }

        std::vector<std::pair<std::string, const logical_timer_t *>> timers;
        timers.reserve (frozen.timers.size ());
        for (const auto &timer : frozen.timers) {
            auto name = timer.name.empty () ? std::to_string (timer.timer_id) : timer.name;
            timers.emplace_back (std::move (name), &timer);
        }
        std::sort (timers.begin (), timers.end (),
                   [] (const auto &left, const auto &right) { return left.first < right.first; });
        for (std::size_t position = 1; position < timers.size (); ++position) {
            if (timers[position - 1].first == timers[position].first)
                throw protocol::service_wire_error_t ("Relocation timer names are not unique");
        }
        for (const auto &[name, timer] : timers) {
            const auto bare = timer->name.empty ();
            protocol::relocation_envelope_timer_t registration;
            registration.participant_id = participant_id;
            registration.name = name;
            registration.handler_type = timer->handler_type.empty ()
                                          ? std::string (bare_timer_handler_type)
                                          : timer->handler_type;
            registration.period_milliseconds =
              timer->period_milliseconds != 0
                ? timer->period_milliseconds
                : (timer->due_after_milliseconds != 0 ? timer->due_after_milliseconds : 1);
            registration.overrun_policy =
              timer->overrun_policy >= 1 && timer->overrun_policy <= 3 ? timer->overrun_policy : 1;
            registration.max_catch_up_ticks =
              timer->max_catch_up_ticks != 0 ? timer->max_catch_up_ticks : 1;
            registration.stop_on_unhandled_exception = timer->stop_on_unhandled_exception;
            if (bare) {
                const auto completed =
                  timer->next_tick_sequence != 0 ? timer->next_tick_sequence - 1 : 0;
                registration.last_completed_delivery_index = completed;
                registration.last_completed_scheduled_index = completed;
                registration.next_scheduled_at_unix_milliseconds = timer->due_after_milliseconds;
            } else {
                registration.last_completed_delivery_index = timer->last_completed_delivery_index;
                registration.last_completed_scheduled_index = timer->last_completed_scheduled_index;
                registration.next_scheduled_at_unix_milliseconds =
                  timer->next_scheduled_at_unix_milliseconds != 0
                    ? timer->next_scheduled_at_unix_milliseconds
                    : timer->due_after_milliseconds;
            }
            envelope.timer_registrations.push_back (std::move (registration));
            for (const auto &tick : timer->pending_ticks) {
                envelope.pending_timer_ticks.push_back (
                  {participant_id, ++order, name, tick.delivery_index, tick.scheduled_index,
                   tick.scheduled_at_unix_milliseconds, tick.skipped_ticks});
            }
        }
    }
    return protocol::encode_relocation_envelope (envelope, checksum);
}

std::optional<std::vector<frozen_object_state_t>> maintenance_runtime_t::materialize_envelope (
  protocol::relocation_envelope_t envelope,
  std::vector<relocation_participant_identity_t> inventory) noexcept
try {
    if (inventory.empty () || inventory.size () != envelope.application_states.size ())
        return std::nullopt;
    std::sort (inventory.begin (), inventory.end (),
               [] (const relocation_participant_identity_t &left,
                   const relocation_participant_identity_t &right) {
                   return participant_order_less (left.owner, right.owner);
               });
    for (std::size_t index = 0; index != inventory.size (); ++index) {
        const auto &identity = inventory[index];
        if (identity.owner.key.empty () || identity.stable_type.empty ()
            || identity.owner.object_generation == 0
            || identity.owner.authority_owner_generation == 0)
            return std::nullopt;
        if (index != 0 && !participant_order_less (inventory[index - 1].owner, identity.owner))
            return std::nullopt;
        /* participantId is deliberately absent from the stream: it is this
         * sorted inventory's zero-based index plus one. */
        if (envelope.application_states[index].participant_id
            != static_cast<std::uint64_t> (index) + 1)
            return std::nullopt;
    }

    std::vector<frozen_object_state_t> participants;
    participants.reserve (inventory.size ());
    for (std::size_t index = 0; index != inventory.size (); ++index) {
        const auto &identity = inventory[index];
        auto &state = envelope.application_states[index];
        participants.push_back (frozen_object_state_t{.owner = identity.owner,
                                                      .stable_type = identity.stable_type,
                                                      .application_state = std::move (state.state),
                                                      .pending_application = {},
                                                      .timers = {}});
    }

    for (auto &entry : envelope.saved_work) {
        if (entry.participant_id == 0 || entry.participant_id > participants.size ())
            return std::nullopt;
        auto &participant = participants[static_cast<std::size_t> (entry.participant_id) - 1];
        auto &record = std::get<protocol::stored_frozen_record_t> (entry.record);
        const auto application_payload_bytes = protocol::saved_application_payload_bytes (record);
        participant.pending_application.push_back (turn_record_t{
          entry.order, {}, application_payload_bytes, std::nullopt, std::move (record)});
    }

    /* Rebuild the runtime timer model. A schema registration whose handler
     * type is the bare sentinel and whose name is the decimal timer id was
     * written from a bare C++ registration and reconstructs it exactly;
     * anything else keeps the enriched fields and derives the local timer
     * id from the name when it is numeric, or sequentially otherwise. */
    std::map<std::uint64_t, std::set<std::uint64_t>> used_ids;
    for (const auto &registration : envelope.timer_registrations) {
        if (registration.participant_id == 0 || registration.participant_id > participants.size ())
            return std::nullopt;
        auto &participant =
          participants[static_cast<std::size_t> (registration.participant_id) - 1];
        auto &ids = used_ids[registration.participant_id];
        std::uint64_t timer_id = 0;
        if (all_digits (registration.name)) {
            std::uint64_t parsed = 0;
            const auto *first = registration.name.data ();
            const auto *last = first + registration.name.size ();
            if (std::from_chars (first, last, parsed).ec == std::errc{} && parsed != 0
                && !ids.contains (parsed))
                timer_id = parsed;
        }
        if (timer_id == 0) {
            timer_id = ids.empty () ? 1 : *ids.rbegin () + 1;
            while (ids.contains (timer_id))
                ++timer_id;
        }
        ids.insert (timer_id);
        const auto bare =
          registration.handler_type == bare_timer_handler_type && all_digits (registration.name);
        logical_timer_t timer;
        timer.timer_id = timer_id;
        timer.period_milliseconds = registration.period_milliseconds;
        timer.due_after_milliseconds = registration.next_scheduled_at_unix_milliseconds != 0
                                         ? registration.next_scheduled_at_unix_milliseconds
                                         : registration.period_milliseconds;
        timer.next_tick_sequence = registration.last_completed_delivery_index + 1;
        if (!bare) {
            timer.name = registration.name;
            timer.handler_type = registration.handler_type;
            timer.overrun_policy = registration.overrun_policy;
            timer.max_catch_up_ticks = registration.max_catch_up_ticks;
            timer.stop_on_unhandled_exception = registration.stop_on_unhandled_exception;
            timer.last_completed_delivery_index = registration.last_completed_delivery_index;
            timer.last_completed_scheduled_index = registration.last_completed_scheduled_index;
            timer.next_scheduled_at_unix_milliseconds =
              registration.next_scheduled_at_unix_milliseconds;
        }
        participant.timers.push_back (std::move (timer));
    }
    for (const auto &tick : envelope.pending_timer_ticks) {
        if (tick.participant_id == 0 || tick.participant_id > participants.size ())
            return std::nullopt;
        auto &participant = participants[static_cast<std::size_t> (tick.participant_id) - 1];
        const auto registration =
          std::find_if (envelope.timer_registrations.begin (), envelope.timer_registrations.end (),
                        [&tick] (const protocol::relocation_envelope_timer_t &candidate) {
                            return candidate.participant_id == tick.participant_id
                                   && candidate.name == tick.timer_name;
                        });
        if (registration == envelope.timer_registrations.end ())
            return std::nullopt;
        const auto position = static_cast<std::size_t> (std::distance (
          std::find_if (envelope.timer_registrations.begin (), envelope.timer_registrations.end (),
                        [&tick] (const auto &candidate) {
                            return candidate.participant_id == tick.participant_id;
                        }),
          registration));
        if (position >= participant.timers.size ())
            return std::nullopt;
        participant.timers[position].pending_ticks.push_back (
          {tick.delivery_index, tick.scheduled_index, tick.scheduled_at_unix_milliseconds,
           tick.skipped_ticks});
    }
    return participants;
}
catch (...) {
    return std::nullopt;
}

inventory_digest_t
maintenance_runtime_t::compute_inventory_digest (const std::vector<object_ref_t> &participants)
{
    auto sorted = participants;
    std::sort (sorted.begin (), sorted.end (),
               [] (const object_ref_t &left, const object_ref_t &right) {
                   if (left.kind != right.kind)
                       return left.kind < right.kind;
                   return left.key < right.key;
               });
    std::vector<std::byte> seed;
    for (const auto &source : sorted) {
        for (const auto value : source.key)
            seed.push_back (static_cast<std::byte> (static_cast<unsigned char> (value)));
        for (int shift = 56; shift >= 0; shift -= 8) {
            seed.push_back (static_cast<std::byte> (source.object_generation >> shift));
            seed.push_back (static_cast<std::byte> (source.authority_owner_generation >> shift));
        }
    }
    const auto digest = runtime::sha256 (seed);
    inventory_digest_t output{};
    for (std::size_t index = 0; index != output.size (); ++index)
        output[index] = std::to_integer<std::uint8_t> (digest[index]);
    return output;
}

maintenance_runtime_t::permit_t::permit_t (std::shared_ptr<shutdown_tracking_state_t> owner) :
    _owner (std::move (owner))
{
}

maintenance_runtime_t::permit_t::~permit_t ()
{
    if (_owner)
        maintenance_runtime_t::release (*_owner);
}

maintenance_runtime_t::permit_t::permit_t (permit_t &&other) noexcept :
    _owner (std::move (other._owner))
{
}

maintenance_runtime_t::permit_t &
maintenance_runtime_t::permit_t::operator= (permit_t &&other) noexcept
{
    if (this == &other)
        return *this;
    if (_owner)
        maintenance_runtime_t::release (*_owner);
    _owner = std::move (other._owner);
    return *this;
}

maintenance_runtime_t::permit_t::operator bool () const noexcept
{
    return _owner != nullptr;
}

maintenance_runtime_t::permit_t maintenance_runtime_t::try_acquire ()
{
    std::lock_guard lock (_shutdown_tracking->gate_mutex);
    auto &gate = _shutdown_tracking->gate;
    if (gate.outbound_units >= _limits.outbound_units || gate.inbound_units >= _limits.inbound_units
        || gate.capture_callbacks >= _limits.capture_callbacks
        || gate.restore_callbacks >= _limits.restore_callbacks) {
        return {};
    }
    ++gate.outbound_units;
    ++gate.inbound_units;
    ++gate.capture_callbacks;
    ++gate.restore_callbacks;
    return permit_t (_shutdown_tracking);
}

void maintenance_runtime_t::release (shutdown_tracking_state_t &state) noexcept
{
    std::lock_guard lock (state.gate_mutex);
    auto &gate = state.gate;
    --gate.outbound_units;
    --gate.inbound_units;
    --gate.capture_callbacks;
    --gate.restore_callbacks;
}

relocation_result_t maintenance_runtime_t::finish (relocation_result_t result)
{
    if (_observer) {
        try {
            _observer (result);
        }
        catch (...) {
        }
    }
    return result;
}

host_maintenance_runtime_t::host_maintenance_runtime_t (
  stateful_object_runtime_t &objects,
  stream_session_registry_t &sessions,
  std::function<task_t<void> ()> seal_targets) :
    _objects (objects), _sessions (sessions), _seal_targets (std::move (seal_targets))
{
}

task_t<termination_result_t> host_maintenance_runtime_t::terminate ()
{
    struct start_t
    {
        std::shared_ptr<task_completion_source_t<termination_result_t>> completion;
        std::optional<termination_result_t> immediate;
        bool started = false;
    };
    auto start = _lane
                   .run ([this] {
                       start_t start;
                       if (_terminal)
                           start.immediate = *_terminal;
                       else if (_active_completion)
                           start.completion = _active_completion;
                       else {
                           start.completion =
                             std::make_shared<task_completion_source_t<termination_result_t>> ();
                           _active_completion = start.completion;
                           start.started = true;
                       }
                       return start;
                   })
                   .get ();
    if (start.immediate) {
        return task_t<termination_result_t> (
          result_t<termination_result_t>::success (*start.immediate));
    }
    auto output = start.completion->task ();
    if (!start.started)
        return output;
    auto running = std::make_shared<task_t<termination_result_t>> (run_termination ());
    detail::observe_task_completion (*running, [completion = start.completion, running] (
                                                 const result_t<termination_result_t> &settled) {
        completion->complete (settled);
    });
    return output;
}

task_t<termination_result_t> host_maintenance_runtime_t::run_termination ()
{
    const auto result = co_await run_shutdown ();
    co_await complete_termination (result);
    co_return result;
}

task_t<termination_result_t> host_maintenance_runtime_t::run_shutdown ()
{
    if (_seal_targets)
        co_await _seal_targets ();
    const auto inventory = co_await _objects.try_begin_maintenance_inventory ();
    if (!inventory) {
        co_return termination_result_t{termination_outcome_t::force_stopped,
                                       termination_reason_t::teardown_failed};
    }
    const auto sealed = _sessions.try_seal_all ();
    if (!sealed)
        _sessions.force_close_all ();
    co_return termination_result_t{
      sealed ? termination_outcome_t::stopped : termination_outcome_t::force_stopped,
      sealed ? termination_reason_t::none : termination_reason_t::teardown_failed};
}

task_t<void> host_maintenance_runtime_t::complete_termination (termination_result_t result)
{
    return _lane.run_task ([this, result] {
        _terminal = result;
        _active_completion.reset ();
    });
}

} // namespace zlink::framework::runtime::stateful

namespace zlink::framework::runtime::host
{

void public_host_runtime_t::attach_relocation_terminals (
  stateful::maintenance_runtime_t &maintenance)
{
    if (_delay_owner)
        maintenance.bind_delay_owner (*_delay_owner);
    maintenance.attach_committed_terminal (
      [this] (const stateful::object_ref_t &owner,
              const std::vector<stateful::turn_record_t> &committed) {
          if (_stateful_dispatch)
              _stateful_dispatch->release_relocated_payloads (owner, committed);
      });
    maintenance.attach_unavailable_terminal ([this] (const stateful::object_ref_t &owner) {
        if (_stateful_dispatch)
            (void) _stateful_dispatch->fail_pending_unavailable (owner);
    });
}

void public_host_runtime_t::configure_relocation (
  std::shared_ptr<stateful::authority_relocation_port_t> authority,
  std::shared_ptr<stateful::aggregate_authority_port_t> aggregate_authority,
  stateful::relocation_limits_t limits,
  stateful::maintenance_runtime_t::observer_t relocation_observer)
{
    if (!authority)
        throw std::invalid_argument ("relocation authority provider must not be null");
    std::lock_guard lock (_mutex);
    if (_started || _maintenance || _termination) {
        throw std::logic_error ("relocation providers must be configured once before host start");
    }
    _relocation_authority = authority;
    _aggregate_relocation_authority = aggregate_authority;
    _relocation_cutover_wait = limits.cutover_wait_timeout;
    auto maintenance = std::make_unique<stateful::maintenance_runtime_t> (
      _objects, std::move (authority), limits, std::move (relocation_observer),
      std::move (aggregate_authority));
    maintenance->configure_metrics (_relocation_metrics);
    attach_relocation_terminals (*maintenance);
    _maintenance = std::move (maintenance);
}

void public_host_runtime_t::configure_relocation_target_metrics (
  relocation_target_metrics_t metrics)
{
    std::lock_guard lock (_mutex);
    _relocation_target_metrics = std::move (metrics);
}

void public_host_runtime_t::configure_relocation_source_metrics (
  std::function<void (double)> route_convergence_metric)
{
    stateful::maintenance_runtime_t *maintenance_ptr;
    {
        std::lock_guard lock (_mutex);
        maintenance_ptr = _maintenance.get ();
    }
    if (maintenance_ptr)
        maintenance_ptr->configure_route_convergence_metric (std::move (route_convergence_metric));
}

void public_host_runtime_t::configure_maintenance (
  stateful::maintenance_provider_set_t providers,
  stateful::relocation_limits_t limits,
  stateful::maintenance_runtime_t::observer_t relocation_observer)
{
    std::lock_guard lock (_mutex);
    if (_started || _maintenance || _termination) {
        throw std::logic_error ("maintenance providers must be configured once before host start");
    }
    _relocation_authority = providers.authority;
    _aggregate_relocation_authority = providers.aggregate_authority;
    _relocation_cutover_wait = limits.cutover_wait_timeout;
    auto maintenance = std::make_unique<stateful::maintenance_runtime_t> (
      _objects, std::move (providers), limits, std::move (relocation_observer));
    maintenance->configure_metrics (_relocation_metrics);
    attach_relocation_terminals (*maintenance);
    auto termination = std::make_unique<stateful::host_maintenance_runtime_t> (
      _objects, _sessions, [this] { return seal_relocation_targets (); });
    _maintenance = std::move (maintenance);
    _termination = std::move (termination);
    _maintenance_closing = [this] { _termination->terminate ().result ().value (); };
}

stateful::maintenance_runtime_t *public_host_runtime_t::maintenance () noexcept
{
    std::lock_guard lock (_mutex);
    return _maintenance.get ();
}

stateful::host_maintenance_runtime_t *public_host_runtime_t::termination () noexcept
{
    std::lock_guard lock (_mutex);
    return _termination.get ();
}

} // namespace zlink::framework::runtime::host
