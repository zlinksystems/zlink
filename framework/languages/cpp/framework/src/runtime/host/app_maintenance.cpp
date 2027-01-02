/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/host/app_internal.hpp"
#include "runtime/host/shutdown_observation.hpp"
#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/host/host_relocation_test_probe.hpp"
#include "runtime/host/relocation_target_eligibility.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/utils/poll_interval_wait.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include <algorithm>
#include <cstdint>
#include <exception>
#include <functional>
#include <iterator>
#include <map>
#include <set>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <typeindex>
#include <utility>
#include <variant>

namespace zlink::framework::detail
{

void app_state_t::relocation_operation_t::start_worker_locked (std::function<void ()> run)
{
    // Allocate the slot before starting the worker so an allocation failure
    // cannot destroy a running future while the caller holds the mutex.
    auto &slot = workers.emplace_back ();
    try {
        slot = std::async (std::launch::async, [this, own = &slot, run = std::move (run)] {
            run ();
            std::list<std::future<void>> finished;
            std::lock_guard lock (mutex);
            for (auto it = workers.begin (); it != workers.end ();) {
                auto current = it++;
                if (&*current != own
                    && current->wait_for (std::chrono::seconds::zero ())
                         == std::future_status::ready)
                    finished.splice (finished.end (), workers, current);
            }
        });
    }
    catch (...) {
        workers.pop_back ();
        throw;
    }
}

void app_state_t::relocation_operation_t::join_workers ()
{
    std::list<std::future<void>> remaining;
    {
        std::lock_guard lock (mutex);
        remaining.swap (workers);
    }
    for (auto &worker : remaining)
        worker.wait ();
}

void app_state_t::wait_relocation_cleanup ()
{
    {
        std::unique_lock lock (termination_teardown_mutex);
        termination_teardown_changed.wait (lock, [&] { return active_relocation_preflights == 0; });
    }
    std::shared_ptr<relocation_waiter_t> waiter;
    auto terminal = [&] {
        std::lock_guard lock (relocation_operation.mutex);
        return relocation_operation.register_terminal_waiter_locked (waiter);
    }();
    // Timers are already stopped. Observe the accepted source owner's
    // cutoff cleanup before hosted services release its native resources.
    (void) detail::task_result_access_t::read (terminal);
}

std::exception_ptr app_state_t::release_termination_stores () noexcept
{
    try {
        auto provider = services.build_provider ();
        service_scope_access_t::release_store_instances (provider);
        return {};
    }
    catch (...) {
        return std::current_exception ();
    }
}

void app_state_t::complete_termination (termination_result_t terminal)
{
    std::vector<std::shared_ptr<termination_waiter_t>> waiters;
    bool explicit_shutdown;
    {
        std::lock_guard lock (termination_operation.mutex);
        if (termination_operation.terminal)
            return;
        termination_operation.terminal = true;
        termination_operation.result = terminal;
        explicit_shutdown = termination_operation.deadline_at.has_value ();
        waiters.swap (termination_operation.waiters);
        auto expected = framework_runtime_state_t::draining;
        (void) runtime_state.compare_exchange_strong (expected, framework_runtime_state_t::stopped,
                                                      std::memory_order_acq_rel);
    }
    if (explicit_shutdown)
        monitoring_runtime_t (monitoring)
          .publish_drain (terminal.outcome == termination_outcome_t::force_stopped
                            ? drain_state_t::force_stopping
                            : drain_state_t::stopped);
    if (framework_options)
        dispatch_options_access_t::retire_telemetry (framework_options->configure_dispatch ());
    for (auto &waiter : waiters) {
        waiter->complete (terminal);
    }
}

} // namespace zlink::framework::detail

namespace zlink::framework
{

namespace
{

enum class shutdown_force_reason_t
{
    deadline_exceeded,
    teardown_failed
};

struct shutdown_completed_t
{
};

struct shutdown_forced_t
{
    shutdown_force_reason_t reason;
};

using shutdown_progress_t = std::variant<shutdown_completed_t, shutdown_forced_t>;

termination_result_t resolve_shutdown_termination (const shutdown_progress_t &progress,
                                                   bool store_release_failed,
                                                   bool store_calls_handed_off,
                                                   bool force_teardown_failed) noexcept
{
    if (store_release_failed || store_calls_handed_off || force_teardown_failed) {
        return {termination_outcome_t::force_stopped, termination_reason_t::teardown_failed};
    }
    if (const auto *forced = std::get_if<shutdown_forced_t> (&progress)) {
        return {termination_outcome_t::force_stopped,
                forced->reason == shutdown_force_reason_t::deadline_exceeded
                  ? termination_reason_t::deadline_exceeded
                  : termination_reason_t::teardown_failed};
    }
    return {termination_outcome_t::stopped, termination_reason_t::none};
}

task_t<termination_result_t>
start_host_shutdown (detail::app_state_t &state,
                     std::chrono::milliseconds deadline,
                     std::stop_token wait_cancellation,
                     bool force_teardown_failed,
                     void (*run_shutdown) (detail::app_state_t &) noexcept)
{
    if (deadline <= std::chrono::milliseconds::zero ())
        throw std::invalid_argument ("shutdown deadline must be greater than zero");
    {
        std::lock_guard relocation_lock (state.relocation_operation.mutex);
        if (state.relocation_operation.started && !state.relocation_operation.terminal) {
            state.relocation_operation.shutdown_requested = true;
        }
    }
    auto &operation = state.termination_operation;
    std::shared_ptr<detail::app_state_t::termination_waiter_t> waiter;
    task_t<termination_result_t> task (result_t<termination_result_t>::success ({}));
    bool first_shutdown = false;
    std::chrono::steady_clock::time_point deadline_at;
    {
        std::lock_guard lock (operation.mutex);
        if (operation.terminal) {
            return task_t<termination_result_t> (
              result_t<termination_result_t>::success (operation.result));
        }
        if (force_teardown_failed) {
            operation.force_teardown_failed = true;
        }
        if (!operation.started) {
            operation.metric_started = std::chrono::steady_clock::now ();
            deadline_at = operation.metric_started + deadline;
            state.delays.request_stop (deadline_at, operation.cleanup_cancellation);
            operation.started = true;
            operation.deadline = deadline;
            operation.deadline_at = std::chrono::system_clock::now () + deadline;
            state.runtime_state.store (framework_runtime_state_t::draining,
                                       std::memory_order_release);
            state.draining->store (true, std::memory_order_release);
            first_shutdown = true;
        }
        waiter = std::make_shared<detail::app_state_t::termination_waiter_t> ();
        task = waiter->task ();
        operation.waiters.push_back (waiter);
    }
    if (first_shutdown) {
        for (const auto &service : state.hosted_services) {
            if (auto *lifecycle = detail::lifecycle_of (service.get ()))
                lifecycle->begin_drain (deadline_at);
        }
        try {
            std::lock_guard lock (operation.mutex);
            auto *raw_state = &state;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            if (runtime::before_shutdown_worker_start)
                runtime::before_shutdown_worker_start ();
#endif
            operation.worker =
              std::thread ([raw_state, run_shutdown] { run_shutdown (*raw_state); });
        }
        catch (...) {
            // A running host completes the operation after teardown.
            if (!state.signal_host_stop ())
                (void) state.finish_host_termination (true);
        }
    }
    waiter->arm (wait_cancellation);
    return task;
}

struct relocation_preflight_t
{
    std::optional<relocation_reason_t> blocker;
    std::int64_t effective_target_application_version = 0;
    std::int64_t source_application_version = 0;
};

std::int64_t relocation_target_application_version (const relocation_options_t &options,
                                                    std::int64_t source_version)
{
    if (options.mode == relocation_mode_t::planned_maintenance)
        return source_version;
    if (*options.target_application_version <= source_version) {
        throw std::invalid_argument (
          "rolling update target application version must be greater than the source version");
    }
    return *options.target_application_version;
}

template <typename Source>
bool matches_relocation_generation (const Source &source,
                                    std::uint64_t generation,
                                    std::optional<std::uint64_t> owner_generation = std::nullopt)
{
    return source.object_generation == generation
           && (!owner_generation || source.authority_owner_generation == *owner_generation);
}

// Both the open preflight and the sealed inventory use the factory policy
// of this activation. A Closing decision can remove the whole unit.
task_t<bool>
has_disabled_relocation_unit (const detail::spot_node_runtime_t &local,
                              const detail::spot_node_runtime_t::relocation_units_t &units,
                              std::chrono::steady_clock::time_point deadline)
{
    const auto node = local.weak_state ().lock ();
    if (!node)
        co_return false;
    const auto [actors, spots] = co_await node->lane.run_task ([&] {
        const auto disabled_actor = [&] (const auto &unit) {
            const auto type = detail::actor_ref_access_t::actor_type (unit.actor);
            const auto found = node->actor_factories.find (std::string (type));
            return found != node->actor_factories.end ()
                   && found->second.relocation.kind == detail::factory_relocation_kind_t::disabled;
        };
        std::vector<std::size_t> actors, spots;
        for (std::size_t i = 0; i != units.standalone_actors.size (); ++i)
            if (disabled_actor (units.standalone_actors[i]))
                actors.push_back (i);
        for (std::size_t i = 0; i != units.spots.size (); ++i) {
            const auto &spot = units.spots[i];
            const auto found = node->spot_factory_relocations.find (spot.spot_type);
            if ((found != node->spot_factory_relocations.end ()
                 && found->second.kind == detail::factory_relocation_kind_t::disabled)
                || std::ranges::any_of (spot.actors, disabled_actor))
                spots.push_back (i);
        }
        return std::pair{std::move (actors), std::move (spots)};
    });
    for (const auto index : actors)
        if (!co_await local.closed_before_relocation (units.standalone_actors[index].actor,
                                                      deadline))
            co_return true;
    for (const auto index : spots)
        if (!co_await local.closed_before_relocation (units.spots[index], deadline))
            co_return true;
    co_return false;
}

task_t<relocation_preflight_t> relocation_topology_preflight_once (
  detail::app_state_t &state,
  relocation_options_t options,
  std::map<std::string, detail::spot_node_runtime_t::relocation_units_t> inventory,
  bool has_inflight_work,
  std::chrono::steady_clock::time_point deadline)
{
    if (state.has_manual_service_topology && state.has_manual_service_topology ())
        co_return relocation_preflight_t{relocation_reason_t::manual_topology_unsupported, 0};
    try {
        const bool has_units =
          std::any_of (inventory.begin (), inventory.end (),
                       [] (const auto &entry) { return !entry.second.empty (); });
        const bool requires_target = has_units || has_inflight_work;
        if (!requires_target) {
            const auto source_version = mesh_node_descriptor_t{}.application_version;
            co_return relocation_preflight_t{
              std::nullopt, relocation_target_application_version (options, source_version),
              source_version};
        }
        for (const auto &[mesh, units] : inventory) {
            if (units.empty ())
                continue;
            const auto local = detail::spot_node_runtime_t::from (state.zlink, mesh);
            if (!local)
                co_return relocation_preflight_t{relocation_reason_t::runtime_not_ready, 0};
            if (co_await has_disabled_relocation_unit (*local, units, deadline))
                co_return relocation_preflight_t{relocation_reason_t::relocation_disabled,
                                                 options.target_application_version.value_or (
                                                   mesh_node_descriptor_t{}.application_version)};
        }
        if (!state.services.contains (std::type_index (typeid (location_repository_t)))) {
            co_return relocation_preflight_t{relocation_reason_t::store_unavailable, 0};
        }

        auto provider = state.services.build_provider ();
        auto &store = provider.get_required<location_repository_t> ();
        auto &live = provider.get_required<runtime::live_location_reader_t> ();

        std::set<std::pair<std::string, std::string>> local_identities;
        std::optional<std::int64_t> source_application_version;
        for (const auto &node : state.route_mesh_nodes) {
            if (node) {
                const auto rid = co_await node->routing_id_async ();
                if (rid)
                    local_identities.emplace (node->mesh_name (), rid->to_hex ());
            }
        }

        for (const auto &node : state.route_mesh_nodes) {
            if (!node)
                continue;
            const auto [node_mesh, local_rid] = co_await node->identity_async ();
            const auto status = node->status ();
            if (!local_rid || status.lifecycle_generation () == 0)
                co_return relocation_preflight_t{relocation_reason_t::runtime_not_ready, 0};

            std::vector<mesh_node_descriptor_t> descriptors;
            location_page_request_t page;
            do {
                auto listed = co_await store.list_mesh_nodes (node_mesh, page);
                descriptors.insert (descriptors.end (),
                                    std::make_move_iterator (listed.items.begin ()),
                                    std::make_move_iterator (listed.items.end ()));
                page.continuation_token = std::move (listed.continuation_token);
            } while (page.continuation_token);

            const auto source = std::find_if (
              descriptors.begin (), descriptors.end (),
              [&] (const mesh_node_descriptor_t &descriptor) {
                  return descriptor.rid.to_hex () == local_rid->to_hex ()
                         && descriptor.lifecycle_generation == status.lifecycle_generation ();
              });
            std::optional<std::chrono::steady_clock::duration> source_lifetime;
            if (source != descriptors.end ())
                source_lifetime = co_await live.owner_admission_lifetime (source->owner_id);
            if (!source_lifetime) {
                co_return relocation_preflight_t{relocation_reason_t::store_unavailable, 0};
            }
            if (source_application_version
                && *source_application_version != source->application_version) {
                co_return relocation_preflight_t{relocation_reason_t::state_incompatible, 0};
            }
            source_application_version = source->application_version;
            const auto target_application_version =
              relocation_target_application_version (options, source->application_version);

            if (co_await node->native_node ().has_finishing_relocation_target ())
                co_return relocation_preflight_t{relocation_reason_t::operation_in_progress,
                                                 target_application_version,
                                                 source->application_version};
            if (const auto found_units = inventory.find (node_mesh);
                found_units != inventory.end ()) {
                const auto &units = found_units->second;
                // Host relocation §7.1 fixes ownership after admission closes.
                const auto local = detail::spot_node_runtime_t::from (state.zlink, node_mesh);
                if (!local)
                    co_return relocation_preflight_t{relocation_reason_t::runtime_not_ready, 0};
                struct candidate_t
                {
                    authority_key_t key;
                    std::uint64_t generation;
                    std::function<task_t<bool> ()> closed;
                };
                std::vector<candidate_t> keys;
                for (const auto &unit : units.standalone_actors)
                    keys.push_back (
                      {runtime::actor_authority_key (unit.actor.actor_id ().value ()),
                       unit.actor.object_generation (),
                       [&] { return local->closed_before_relocation (unit.actor, deadline); }});
                for (const auto &unit : units.spots) {
                    const auto closed = [&] {
                        return local->closed_before_relocation (unit, deadline);
                    };
                    keys.push_back (
                      {runtime::spot_authority_key (unit.spot_id), unit.object_generation, closed});
                    for (const auto &member : unit.actors)
                        keys.push_back (
                          {runtime::actor_authority_key (member.actor.actor_id ().value ()),
                           member.actor.object_generation (), closed});
                }
                for (const auto &[key, generation, closed] : keys) {
                    const auto read = co_await store.read_authority (key);
                    const auto *authority = std::get_if<authority_snapshot_t> (&read);
                    if (!authority)
                        continue;
                    if (co_await closed ())
                        continue;
                    if (runtime::finishing_relocation (*authority))
                        co_return relocation_preflight_t{relocation_reason_t::operation_in_progress,
                                                         target_application_version,
                                                         source->application_version};
                    if (!matches_relocation_generation (*authority, generation))
                        co_return relocation_preflight_t{relocation_reason_t::state_incompatible,
                                                         target_application_version,
                                                         source->application_version};
                }
            }

            bool replacement = false;
            for (const auto &candidate : descriptors) {
                if (local_identities.contains ({node_mesh, candidate.rid.to_hex ()})
                    || candidate.lifecycle_generation == 0)
                    continue;
                const auto candidate_lifetime =
                  co_await live.owner_admission_lifetime (candidate.owner_id);
                if (candidate_lifetime
                    && relocation_host_target_eligible (*source, candidate,
                                                        target_application_version)
                    && node->has_admitted_peer (candidate.rid, candidate.lifecycle_generation)) {
                    replacement = true;
                    break;
                }
            }
            if (!replacement) {
                co_return relocation_preflight_t{relocation_reason_t::target_unavailable,
                                                 target_application_version};
            }
        }
        const auto source_version = *source_application_version;
        const auto effective = relocation_target_application_version (options, source_version);
        co_return relocation_preflight_t{std::nullopt, effective, source_version};
    }
    catch (const std::invalid_argument &) {
        throw;
    }
    catch (...) {
        co_return relocation_preflight_t{relocation_reason_t::store_unavailable, 0};
    }
}

std::chrono::milliseconds relocation_topology_poll_interval (detail::app_state_t &state) noexcept
{
    try {
        auto provider = state.services.build_provider ();
        if (auto runtime = provider.get<runtime::location_runtime_t> ()) {
            return std::max (runtime->get ().options ().polling_interval,
                             std::chrono::milliseconds (1));
        }
    }
    catch (...) {
    }
    return std::chrono::milliseconds (25);
}

task_t<relocation_preflight_t>
relocation_topology_preflight_until (detail::app_state_t &state,
                                     const relocation_options_t &options,
                                     std::chrono::steady_clock::time_point deadline_at,
                                     const std::function<bool ()> &shutdown_requested = {})
{
    const auto polling_interval = relocation_topology_poll_interval (state);
    for (;;) {
        if (shutdown_requested && shutdown_requested ()) {
            co_return relocation_preflight_t{relocation_reason_t::shutdown_requested, 0};
        }
        std::map<std::string, detail::spot_node_runtime_t::relocation_units_t> inventory;
        bool has_inflight_work = false;
        for (const auto &node : state.route_mesh_nodes) {
            if (!node)
                continue;
            const auto mesh = node->mesh_name ();
            if (inventory.contains (mesh))
                continue;
            const auto runtime = detail::spot_node_runtime_t::from (state.zlink, mesh);
            if (!runtime)
                continue;
            if (co_await runtime->has_discarded_for_relocation ()) {
                co_return relocation_preflight_t{relocation_reason_t::relocation_failed, 0};
            }
            inventory.emplace (mesh, co_await runtime->read_relocation_units ());
            if (!has_inflight_work)
                has_inflight_work = co_await runtime->has_inflight_relocation_work_async ();
        }
        auto result = co_await relocation_topology_preflight_once (state, options, inventory,
                                                                   has_inflight_work, deadline_at);
        if (result.blocker != relocation_reason_t::target_unavailable
            || std::chrono::steady_clock::now () >= deadline_at) {
            co_return result;
        }
        co_await detail::delay (
          state.delays,
          std::chrono::ceil<std::chrono::milliseconds> (
            std::min (deadline_at, std::chrono::steady_clock::now () + polling_interval)
            - std::chrono::steady_clock::now ()));
    }
}

enum class relocation_source_state_t
{
    ready,
    closing,
    missing,
    incompatible
};

// Host relocation §12. Closing is a payload transition on an active allocation.
// Validate the inventoried incarnation before accepting either Ready or Closing.
relocation_source_state_t
relocation_source_state (const mesh_node_descriptor_t &host,
                         placement_object_kind_t kind,
                         std::string_view id,
                         std::string_view type,
                         std::uint64_t generation,
                         std::uint64_t owner_generation,
                         const std::optional<runtime::stateful::object_ref_t> &local,
                         const authority_snapshot_t *authority)
{
    using state_t = relocation_source_state_t;
    using kind_t = runtime::stateful::object_kind_t;
    const auto local_kind = kind == placement_object_kind_t::actor       ? kind_t::actor
                            : kind == placement_object_kind_t::user_spot ? kind_t::user_spot
                                                                         : kind_t::instance_spot;
    if (local
        && (local->kind != local_kind || local->key != id
            || !matches_relocation_generation (*local, generation, owner_generation)
            || local->mesh_name != host.mesh_name || local->node_id != host.rid.to_string ()))
        return state_t::incompatible;
    if (!authority)
        return state_t::missing;
    const auto &allocation = authority->allocation;
    const auto &target = allocation.target;
    if (allocation.state != placement_allocation_state_t::active || allocation.object_kind != kind
        || allocation.stable_type != type
        || !matches_relocation_generation (*authority, generation, owner_generation)
        || authority->pending_creation || authority->store_version.empty ()
        || host.owner_id.empty () || host.lease_generation <= 0
        || (authority->aggregate && authority->aggregate->relocation
            && authority->aggregate->relocation->phase != "aborted")
        || authority->owner.owner_id != host.owner_id
        || authority->owner.lease_generation != host.lease_generation
        || target.owner.owner_id != host.owner_id
        || target.owner.lease_generation != host.lease_generation
        || target.mesh_name != host.mesh_name || target.node_rid.value () != host.rid.to_string ()
        || target.node_lifecycle_generation != host.lifecycle_generation)
        return state_t::incompatible;

    const auto classify = [&] (const auto &payload) {
        using payload_state_t = decltype (payload.state);
        if (payload.stable_type != type || payload.owner_id != host.owner_id
            || payload.owner_lease_generation != static_cast<std::uint64_t> (host.lease_generation)
            || payload.mesh_name != host.mesh_name
            || payload.node_rid.value () != target.node_rid.value ()
            || payload.node_generation != host.lifecycle_generation)
            return state_t::incompatible;
        if (payload.state == payload_state_t::closing)
            return state_t::closing;
        return payload.state == payload_state_t::ready ? state_t::ready : state_t::incompatible;
    };
    if (kind == placement_object_kind_t::actor) {
        const auto actor = runtime::decode_direct_actor_authority_payload (authority->payload);
        return actor && actor->actor_id == id && !actor->has_relocation_state
                 ? classify (*actor)
                 : state_t::incompatible;
    }
    if (kind == placement_object_kind_t::instance_spot) {
        const auto spot = runtime::decode_instance_spot_authority_payload (authority->payload);
        return spot && spot->spot_id == id ? classify (*spot) : state_t::incompatible;
    }
    const auto spot = runtime::decode_direct_user_spot_authority_payload (authority->payload);
    return spot && spot->spot_id == id ? classify (*spot) : state_t::incompatible;
}

template <typename Classify, typename Closed>
task_t<relocation_source_state_t>
settle_relocation_source (authority_read_result_t &read,
                          const std::optional<runtime::stateful::object_ref_t> &local,
                          Classify classify,
                          Closed closed)
{
    using state_t = relocation_source_state_t;
    if (co_await closed ())
        co_return state_t::closing;
    const auto status = classify (std::get_if<authority_snapshot_t> (&read));
    co_return status == state_t::ready && !local ? state_t::incompatible : status;
}

task_t<std::optional<mesh_node_descriptor_t>>
wait_for_relocation_target (runtime::store_location_resolvers_t &peers,
                            detail::delay_owner_t &delays,
                            std::string mesh_name,
                            std::chrono::steady_clock::time_point deadline_at,
                            std::chrono::milliseconds polling_interval,
                            const std::function<bool ()> &shutdown_requested,
                            const detail::mesh_node_runtime_t &node,
                            const mesh_node_descriptor_t &source,
                            std::int64_t effective_target_application_version,
                            std::optional<relocation_spot_requirement_t> spot,
                            const std::vector<std::string> &actor_types,
                            std::function<task_t<bool> ()> closed,
                            relocation_reason_t &failure_reason)
{
    for (;;) {
        auto live = co_await peers.list_live_mesh_nodes (mesh_name);
        // Spec step 6: apply node-wide placement weight to the final eligible
        // candidate set with a deterministic weighted draw instead of taking the
        // first eligible node in store order. The candidate key pairs RID with
        // lifecycle generation so a manual fixed-RID node appearing at two
        // generations is not collapsed and the winner maps back to the exact
        // descriptor.
        const auto candidate_key = [] (const mesh_node_descriptor_t &candidate) {
            return candidate.rid.to_hex () + '\0' + std::to_string (candidate.lifecycle_generation);
        };
        std::vector<std::pair<std::string, std::uint32_t>> eligible_by_weight;
        for (const auto &candidate : live) {
            if (candidate.rid != source.rid
                && relocation_unit_target_eligible (
                  source, candidate, effective_target_application_version, spot, actor_types)
                && node.has_admitted_peer (candidate.rid, candidate.lifecycle_generation)) {
                eligible_by_weight.emplace_back (
                  candidate_key (candidate),
                  static_cast<std::uint32_t> (candidate.placement_weight));
            }
        }
        if (const auto chosen = select_weighted_relocation_target (eligible_by_weight)) {
            const auto target =
              std::find_if (live.begin (), live.end (), [&] (const auto &candidate) {
                  return candidate_key (candidate) == *chosen;
              });
            if (target != live.end ())
                co_return *target;
        }
        if (shutdown_requested ()) {
            failure_reason = relocation_reason_t::shutdown_requested;
            co_return std::nullopt;
        }
        // A later unit may close while the host waits for an eligible peer.
        // The caller still checks the Store fence before excluding it.
        if (co_await closed ()) {
            failure_reason = relocation_reason_t::none;
            co_return std::nullopt;
        }
        if (std::chrono::steady_clock::now () >= deadline_at) {
            failure_reason = relocation_reason_t::target_unavailable;
            co_return std::nullopt;
        }
        try {
            co_await detail::delay (
              delays,
              std::max (std::chrono::milliseconds::zero (),
                        std::chrono::ceil<std::chrono::milliseconds> (
                          std::min<std::chrono::steady_clock::duration> (
                            deadline_at - std::chrono::steady_clock::now (), polling_interval))));
        }
        catch (const framework_exception_t &error) {
            if (error.kind () != framework_error_kind_t::shutting_down)
                throw;
            failure_reason = relocation_reason_t::shutdown_requested;
            co_return std::nullopt;
        }
    }
}

bool publish_mesh_descriptor_state (detail::app_state_t &state,
                                    framework_runtime_state_t desired) noexcept
{
    bool published = true;
    for (const auto &service : state.hosted_services) {
        auto *lifecycle = detail::lifecycle_of (service.get ());
        if (lifecycle && !lifecycle->publish_descriptor_state (desired)) {
            published = false;
        }
    }
    return published;
}

std::vector<std::string> begin_application_relocation_readiness (detail::app_state_t &state)
{
    std::vector<std::string> meshes;
    for (const auto &service : state.hosted_services) {
        auto *lifecycle = detail::lifecycle_of (service.get ());
        if (!lifecycle)
            continue;
        lifecycle->visit_relocation_nodes ([&] (const auto &node) {
            if (!node
                || std::find (meshes.begin (), meshes.end (), node->mesh_name ()) != meshes.end ())
                return;
            auto runtime = detail::spot_node_runtime_t::from (state.zlink, node->mesh_name ());
            if (!runtime)
                return;
            runtime->begin_relocation_readiness ();
            meshes.push_back (node->mesh_name ());
        });
    }
    return meshes;
}

void record_host_relocation (detail::app_state_t &state,
                             const relocation_result_t &result,
                             std::chrono::steady_clock::time_point started)
{
    runtime::runtime_metrics_t metrics (state.monitoring);
    if (!metrics.enabled ())
        return;
    const char *mode = result.mode == relocation_mode_t::planned_maintenance ? "planned_maintenance"
                                                                             : "rolling_update";
    metrics.histogram (
      "zlink.host.relocation.duration", "s",
      std::chrono::duration<double> (std::chrono::steady_clock::now () - started).count (),
      {{"mode", mode},
       {"outcome", result.outcome == relocation_outcome_t::relocated ? "relocated" : "blocked"}});
    if (result.outcome == relocation_outcome_t::blocked) {
        constexpr const char *reasons[] = {"none",
                                           "target_unavailable",
                                           "store_unavailable",
                                           "relocation_disabled",
                                           "state_incompatible",
                                           "deadline_exceeded",
                                           "relocation_failed",
                                           "runtime_not_ready",
                                           "manual_topology_unsupported",
                                           "shutdown_requested",
                                           "operation_in_progress"};
        metrics.counter (
          "zlink.host.relocation.blocked", "{operation}", 1,
          {{"mode", mode}, {"reason", reasons[static_cast<unsigned> (result.reason)]}});
    }
}

struct shared_relocation_completion_t
{
    detail::app_state_t &state;
    std::vector<std::string> &readiness_meshes;
    std::vector<std::string> &sealed_meshes;
    std::vector<std::string> &discard_tracking_meshes;
    std::map<std::string, std::vector<spot_id_t>> &relocated_ready_spots;
    std::size_t &committed_units;
    bool &relocating_publish_attempted;
    relocation_result_t &terminal;
    void (*run_shutdown) (detail::app_state_t &) noexcept;
};

task_t<bool> any_discarded_for_relocation (detail::app_state_t &state,
                                           const std::vector<std::string> &meshes)
{
    for (const auto &mesh : meshes) {
        if (auto runtime = detail::spot_node_runtime_t::from (state.zlink, mesh)) {
            if (co_await runtime->has_discarded_for_relocation ())
                co_return true;
        }
    }
    co_return false;
}

task_t<void> release_inventory_seals (detail::app_state_t &owner, std::vector<std::string> &meshes)
{
    for (const auto &mesh : meshes) {
        if (auto runtime = detail::spot_node_runtime_t::from (owner.zlink, mesh))
            co_await runtime->end_relocation_units ();
    }
    meshes.clear ();
}

task_t<void> complete_shared_relocation (shared_relocation_completion_t &ctx,
                                         relocation_result_t result,
                                         bool authority_lost = false)
{
    auto &state = ctx.state;
    auto &operation = state.relocation_operation;
    std::unique_lock lock (operation.mutex);
    const bool interrupted = operation.shutdown_requested;
    if (interrupted) {
        result.outcome = relocation_outcome_t::blocked;
        result.reason = relocation_reason_t::shutdown_requested;
    }
    bool rollback_failed = false;
    if (!interrupted) {
        if (result.outcome == relocation_outcome_t::relocated) {
            if (!publish_mesh_descriptor_state (state, framework_runtime_state_t::relocated)) {
                result.outcome = relocation_outcome_t::blocked;
                result.reason = relocation_reason_t::store_unavailable;
            }
        }
        if (result.outcome == relocation_outcome_t::relocated) {
            state.runtime_state.store (framework_runtime_state_t::relocated,
                                       std::memory_order_release);
        } else if (ctx.committed_units != 0 || authority_lost) {
            state.runtime_state.store (framework_runtime_state_t::error, std::memory_order_release);
        } else if (ctx.relocating_publish_attempted) {
            // Spec 30 §13: source admission stays closed until Serving is confirmed.
            if (publish_mesh_descriptor_state (state, framework_runtime_state_t::serving)) {
                state.runtime_state.store (framework_runtime_state_t::serving,
                                           std::memory_order_release);
            } else {
                rollback_failed = true;
                result.outcome = relocation_outcome_t::blocked;
                result.reason = relocation_reason_t::relocation_failed;
                state.runtime_state.store (framework_runtime_state_t::draining,
                                           std::memory_order_release);
            }
        } else {
            state.runtime_state.store (framework_runtime_state_t::serving,
                                       std::memory_order_release);
        }
    }

    lock.unlock ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (runtime::during_relocation_complete_cleanup)
        runtime::during_relocation_complete_cleanup ();
#endif
    co_await release_inventory_seals (state, ctx.sealed_meshes);
    for (const auto &mesh_name : ctx.readiness_meshes) {
        auto runtime = detail::spot_node_runtime_t::from (state.zlink, mesh_name);
        if (runtime) {
            const auto found = ctx.relocated_ready_spots.find (mesh_name);
            runtime->end_relocation_readiness (
              found != ctx.relocated_ready_spots.end () ? found->second : std::vector<spot_id_t>{});
        }
    }
    for (const auto &mesh_name : ctx.discard_tracking_meshes) {
        if (auto runtime = detail::spot_node_runtime_t::from (state.zlink, mesh_name))
            runtime->end_relocation_discard_tracking ();
    }
    ctx.discard_tracking_meshes.clear ();
    lock.lock ();

    if (result.outcome != relocation_outcome_t::relocated && operation.shutdown_requested) {
        result.outcome = relocation_outcome_t::blocked;
        result.reason = relocation_reason_t::shutdown_requested;
        rollback_failed = false;
    }
    if (rollback_failed) {
        // Lock order: relocation_operation.mutex -> termination_operation.mutex.
        // No other path nests these two mutexes. Recording force_teardown_failed
        // before clearing operation.started ensures an external shutdown entering
        // before post_finish terminates as ForceStopped/TeardownFailed.
        std::lock_guard termination_lock (state.termination_operation.mutex);
        state.termination_operation.force_teardown_failed = true;
    }

    std::vector<std::shared_ptr<detail::app_state_t::relocation_waiter_t>> waiters;
    operation.terminal = result.outcome == relocation_outcome_t::relocated;
    operation.started = operation.terminal;
    if (!operation.terminal) {
        operation.shutdown_requested = false;
        operation.deadline_at.reset ();
    }
    record_host_relocation (state, result, operation.metric_started);
    operation.result = result;
    waiters = std::move (operation.waiters);
    operation.waiters.clear ();
    if (rollback_failed) {
        auto *owner_state = &state;
        auto run_shutdown = ctx.run_shutdown;
        operation.post_finish = [owner_state, run_shutdown, waiters = std::move (waiters),
                                 result] () mutable {
            (void) start_host_shutdown (*owner_state, std::chrono::seconds (2), {}, true,
                                        run_shutdown)
              .result ();
            for (auto &waiter : waiters)
                waiter->complete (result);
        };
        lock.unlock ();
        co_return;
    }
    lock.unlock ();
    for (auto &waiter : waiters)
        waiter->complete (result);
    co_return;
}

template <typename Unit>
task_t<bool> record_shared_relocation_settlement (shared_relocation_completion_t &ctx,
                                                  const Unit &unit)
{
    using unit_state = runtime::stateful::relocation_terminal_t;
    if (unit.terminal == unit_state::completed) {
        // Source retirement can fail after the target has acquired authority.
        ++ctx.committed_units;
        co_return true;
    }
    // A pre-commit conflict can preserve the source. Settlement determines authority.
    const bool authority_lost =
      unit.terminal == unit_state::data_lost || unit.terminal == unit_state::recovery_required
      || unit.reason == runtime::stateful::relocation_reason_t::authority_unsettled_at_stop;
    ctx.terminal.reason = relocation_reason_t::relocation_failed;
    co_await complete_shared_relocation (ctx, ctx.terminal, authority_lost);
    co_return false;
}

} // namespace

task_t<relocation_result_t> app_t::relocate (relocation_options_t options,
                                             std::stop_token wait_cancellation)
{
    if (options.mode == relocation_mode_t::planned_maintenance
        && options.target_application_version) {
        throw std::invalid_argument (
          "planned maintenance does not accept a target application version");
    }
    if (options.mode == relocation_mode_t::rolling_update && !options.target_application_version) {
        throw std::invalid_argument ("rolling update requires a target application version");
    }
    const auto deadline = options.deadline.value_or (std::chrono::seconds (30));
    if (deadline <= std::chrono::milliseconds::zero ())
        throw std::invalid_argument ("relocation deadline must be greater than zero");
    options.deadline = deadline;
    return relocate_async (std::move (options), wait_cancellation);
}

task_t<relocation_result_t> app_t::relocate_async (relocation_options_t options,
                                                   std::stop_token wait_cancellation)
{
    const auto metric_started = std::chrono::steady_clock::now ();
    const auto rejected = [&] (relocation_result_t result) {
        record_host_relocation (*_state, result, metric_started);
        return result_t<relocation_result_t>::success (result);
    };
    detail::app_state_t::relocation_preflight_guard_t preflight_guard (*_state);
    const auto preflight_deadline_at = std::chrono::steady_clock::now () + *options.deadline;

    auto &operation = _state->relocation_operation;
    relocation_preflight_t preflight;
    if (runtime_state () != framework_runtime_state_t::serving) {
        preflight.blocker = relocation_reason_t::runtime_not_ready;
    } else {
        try {
            preflight = co_await relocation_topology_preflight_until (*_state, options,
                                                                      preflight_deadline_at);
        }
        catch (const framework_exception_t &error) {
            if (error.kind () != framework_error_kind_t::shutting_down)
                throw;
            preflight.blocker = relocation_reason_t::shutdown_requested;
        }
    }

    std::shared_ptr<detail::app_state_t::relocation_waiter_t> waiter;
    task_t<relocation_result_t> task (result_t<relocation_result_t>::success ({}));
    {
        std::lock_guard lock (operation.mutex);
        if (operation.started && !operation.terminal) {
            // A concurrent call joins the running operation when it targets the
            // same mode and effective target application version. The deadline
            // is not part of the join key: the first call's deadline fixes the
            // shared operation, and a later joining call neither extends nor
            // shortens it.
            const bool joins_running_operation =
              operation.options.mode == options.mode
              && operation.options.target_application_version == options.target_application_version;
            if (!joins_running_operation) {
                // The rejected call's result reflects the valid option it
                // requested, not the running operation's target: rolling_update
                // requests its explicit target version, planned_maintenance
                // requests the source application version.
                const auto rejected_effective_target = relocation_target_application_version (
                  options, operation.source_application_version);
                co_return rejected ({options.mode, rejected_effective_target,
                                     relocation_outcome_t::blocked,
                                     relocation_reason_t::operation_in_progress});
            }
        } else if (operation.terminal) {
            co_return result_t<relocation_result_t>::success (operation.result);
        } else {
            if (preflight.blocker) {
                co_return rejected ({options.mode, preflight.effective_target_application_version,
                                     relocation_outcome_t::blocked, *preflight.blocker});
            }
            operation.deadline = std::chrono::duration_cast<std::chrono::milliseconds> (
              preflight_deadline_at - std::chrono::steady_clock::now ());
            if (operation.deadline <= std::chrono::milliseconds::zero ()) {
                co_return rejected ({options.mode, preflight.effective_target_application_version,
                                     relocation_outcome_t::blocked,
                                     relocation_reason_t::target_unavailable});
            }
            operation.metric_started = metric_started;
            operation.started = true;
            operation.options = options;
            operation.source_application_version = preflight.source_application_version;
            operation.deadline_at = std::chrono::system_clock::now () + operation.deadline;
            operation.result.mode = options.mode;
            operation.result.effective_target_application_version =
              preflight.effective_target_application_version;
            auto *state = _state.get ();
            try {
                operation.start_worker_locked ([state] {
                    (void) run_shared_relocation (*state).result ();
                    std::function<void ()> finish;
                    {
                        std::lock_guard lock (state->relocation_operation.mutex);
                        finish = std::move (state->relocation_operation.post_finish);
                    }
                    if (finish) {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
                        if (runtime::before_relocation_post_finish)
                            runtime::before_relocation_post_finish ();
#endif
                        finish ();
                    }
                });
            }
            catch (...) {
                operation.started = false;
                operation.deadline_at.reset ();
                throw;
            }
        }
        task = operation.register_terminal_waiter_locked (waiter);
    }
    waiter->arm (wait_cancellation);
    preflight_guard.release ();
    co_return co_await runtime::await_result (std::move (task));
}

task_t<void> app_t::run_shared_relocation (detail::app_state_t &state)
{
    auto &operation = state.relocation_operation;
    const auto deadline_at = std::chrono::steady_clock::now () + operation.deadline;
    relocation_result_t terminal{
      operation.options.mode, operation.result.effective_target_application_version,
      relocation_outcome_t::blocked, relocation_reason_t::relocation_failed};
    std::vector<std::string> readiness_meshes;
    std::vector<std::string> sealed_meshes;
    std::vector<std::string> discard_tracking_meshes;
    std::map<std::string, detail::spot_node_runtime_t::relocation_units_t> inventory;
    std::map<std::string, std::vector<spot_id_t>> relocated_ready_spots;
    std::size_t committed_units = 0;
    bool relocating_publish_attempted = false;
    shared_relocation_completion_t completion{state,
                                              readiness_meshes,
                                              sealed_meshes,
                                              discard_tracking_meshes,
                                              relocated_ready_spots,
                                              committed_units,
                                              relocating_publish_attempted,
                                              terminal,
                                              &app_t::run_shared_shutdown};

    auto shutdown_requested = [&] {
        std::lock_guard lock (operation.mutex);
        return operation.shutdown_requested;
    };

    try {
        std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> relocation_nodes;
        for (const auto &service : state.hosted_services) {
            if (auto *lifecycle = detail::lifecycle_of (service.get ()))
                lifecycle->visit_relocation_nodes ([&] (const auto &node) {
                    if (!node)
                        return;
                    relocation_nodes.push_back (node);
                });
        }

        auto initial_provider = state.services.build_provider ();
        auto initial_location_runtime = initial_provider.get<runtime::location_runtime_t> ();
        const auto initial_owner_token = initial_location_runtime
                                           ? initial_location_runtime->get ().current_owner_token ()
                                           : std::nullopt;
        const auto is_initial_owner_lease_lost = [&] {
            if (!initial_location_runtime)
                return true;
            auto &lr = initial_location_runtime->get ();
            if (!lr.owner_lease_usable ())
                return true;
            const auto current = lr.current_owner_token ();
            return !current || !initial_owner_token
                   || current->owner_id != initial_owner_token->owner_id
                   || current->lease_generation != initial_owner_token->lease_generation;
        };
        std::vector<std::string> relocation_meshes;
        for (const auto &node : relocation_nodes) {
            if (!node)
                continue;
            const auto mesh = node->mesh_name ();
            if (std::find (relocation_meshes.begin (), relocation_meshes.end (), mesh)
                != relocation_meshes.end ())
                continue;
            if (auto runtime = detail::spot_node_runtime_t::from (state.zlink, mesh)) {
                relocation_meshes.push_back (mesh);
                runtime->begin_relocation_discard_tracking ();
                discard_tracking_meshes.push_back (mesh);
            }
        }

        for (;;) {
            if (shutdown_requested ()) {
                terminal.reason = relocation_reason_t::shutdown_requested;
                co_await complete_shared_relocation (completion, terminal);
                co_return;
            }
            if (std::chrono::steady_clock::now () >= deadline_at) {
                terminal.reason = relocation_reason_t::deadline_exceeded;
                co_await complete_shared_relocation (completion, terminal);
                co_return;
            }
            inventory.clear ();
            for (const auto &mesh : relocation_meshes) {
                if (auto runtime = detail::spot_node_runtime_t::from (state.zlink, mesh)) {
                    inventory.emplace (mesh,
                                       co_await runtime->begin_relocation_units (deadline_at));
                    sealed_meshes.push_back (mesh);
                }
            }
            if (shutdown_requested ()) {
                co_await release_inventory_seals (state, sealed_meshes);
                terminal.reason = relocation_reason_t::shutdown_requested;
                co_await complete_shared_relocation (completion, terminal);
                co_return;
            }
            if (std::chrono::steady_clock::now () >= deadline_at) {
                co_await release_inventory_seals (state, sealed_meshes);
                terminal.reason = relocation_reason_t::deadline_exceeded;
                co_await complete_shared_relocation (completion, terminal);
                co_return;
            }
            const auto post_seal_observed = co_await runtime::observe_until (
              relocation_topology_preflight_once (state, operation.options, inventory, false,
                                                  deadline_at),
              deadline_at);
            if (!post_seal_observed) {
                co_await release_inventory_seals (state, sealed_meshes);
                if (shutdown_requested ()) {
                    terminal.reason = relocation_reason_t::shutdown_requested;
                    co_await complete_shared_relocation (completion, terminal);
                    co_return;
                }
                (void) post_seal_observed.value ();
            }
            const auto post_seal = std::move (post_seal_observed.value ());
            if (!post_seal.blocker)
                break;
            co_await release_inventory_seals (state, sealed_meshes);
            bool discarded = false;
            if (!shutdown_requested ())
                discarded = co_await any_discarded_for_relocation (state, discard_tracking_meshes);
            if (discarded) {
                terminal.reason = relocation_reason_t::relocation_failed;
                co_await complete_shared_relocation (completion, terminal,
                                                     is_initial_owner_lease_lost ());
                co_return;
            }
            if (post_seal.blocker != relocation_reason_t::target_unavailable) {
                terminal.reason = *post_seal.blocker;
                co_await complete_shared_relocation (completion, terminal);
                co_return;
            }
            const auto waited = co_await relocation_topology_preflight_until (
              state, operation.options, deadline_at, shutdown_requested);
            discarded = false;
            if (!shutdown_requested ())
                discarded = co_await any_discarded_for_relocation (state, discard_tracking_meshes);
            if (discarded) {
                terminal.reason = relocation_reason_t::relocation_failed;
                co_await complete_shared_relocation (completion, terminal,
                                                     is_initial_owner_lease_lost ());
                co_return;
            }
            if (waited.blocker) {
                terminal.reason = *waited.blocker;
                co_await complete_shared_relocation (completion, terminal);
                co_return;
            }
        }
        if (shutdown_requested ()) {
            co_await release_inventory_seals (state, sealed_meshes);
            terminal.reason = relocation_reason_t::shutdown_requested;
            co_await complete_shared_relocation (completion, terminal);
            co_return;
        }
        if (std::chrono::steady_clock::now () >= deadline_at) {
            co_await release_inventory_seals (state, sealed_meshes);
            terminal.reason = relocation_reason_t::deadline_exceeded;
            co_await complete_shared_relocation (completion, terminal);
            co_return;
        }
        if (co_await any_discarded_for_relocation (state, discard_tracking_meshes)) {
            co_await release_inventory_seals (state, sealed_meshes);
            terminal.reason = relocation_reason_t::relocation_failed;
            co_await complete_shared_relocation (completion, terminal,
                                                 is_initial_owner_lease_lost ());
            co_return;
        }
        relocating_publish_attempted = true;
        if (!publish_mesh_descriptor_state (state, framework_runtime_state_t::relocating)) {
            terminal.reason = relocation_reason_t::store_unavailable;
            co_await complete_shared_relocation (completion, terminal);
            co_return;
        }
        readiness_meshes = begin_application_relocation_readiness (state);
        state.runtime_state.store (framework_runtime_state_t::relocating,
                                   std::memory_order_release);
        co_await release_inventory_seals (state, sealed_meshes);

        struct mesh_relocation_plan_t
        {
            std::shared_ptr<detail::mesh_node_runtime_t> node;
            std::string node_mesh;
            detail::spot_node_runtime_t spot_runtime;
            mesh_node_descriptor_t source_descriptor;
            detail::spot_node_runtime_t::relocation_units_t units;
        };

        std::vector<mesh_relocation_plan_t> plans;
        auto provider = state.services.build_provider ();
        auto peers = provider.get<runtime::store_location_resolvers_t> ();
        auto location_store = provider.get<location_repository_t> ();
        auto location_runtime = provider.get<runtime::location_runtime_t> ();
        const auto is_source_owner_lease_lost = [&] (const mesh_node_descriptor_t &descriptor) {
            if (!location_runtime)
                return true;
            auto &lr = location_runtime->get ();
            if (!lr.owner_lease_usable ())
                return true;
            const auto current = lr.current_owner_token ();
            return !current || current->owner_id != descriptor.owner_id
                   || current->lease_generation != descriptor.lease_generation;
        };
        const auto topology_poll_interval = relocation_topology_poll_interval (state);
        for (const auto &node : relocation_nodes) {
            const auto [node_mesh, local_rid] = co_await node->identity_async ();
            auto spot_runtime = detail::spot_node_runtime_t::from (state.zlink, node_mesh);
            if (!spot_runtime)
                continue;
            const auto units_found = inventory.find (node_mesh);
            if (units_found == inventory.end () || units_found->second.empty ())
                continue;

            if (!peers || !location_store) {
                terminal.reason = relocation_reason_t::store_unavailable;
                co_await complete_shared_relocation (completion, terminal);
                co_return;
            }

            // Source's own descriptor supplies the maintenance wave and the
            // declared relocation policy per capability for the candidate
            // narrowing below. Match RID *and* lifecycle generation exactly as
            // the preflight does, so a stale generation of a fixed-RID source is
            // never used to drive eligibility; and fail closed if the source
            // can't be read, matching the preflight's store_unavailable — never
            // proceed with a default descriptor, which would silently disable
            // the maintenance-wave and snapshot-policy gates.
            mesh_node_descriptor_t source_descriptor;
            {
                const auto source_generation = node->status ().lifecycle_generation ();
                auto live_source = co_await peers->get ().list_live_mesh_nodes (node_mesh);
                const auto found =
                  std::find_if (live_source.begin (), live_source.end (),
                                [&] (const mesh_node_descriptor_t &descriptor) {
                                    return local_rid
                                           && descriptor.rid.to_hex () == local_rid->to_hex ()
                                           && descriptor.lifecycle_generation == source_generation;
                                });
                if (found == live_source.end ()) {
                    terminal.reason = relocation_reason_t::store_unavailable;
                    co_await complete_shared_relocation (completion, terminal);
                    co_return;
                }
                source_descriptor = *found;
            }

            auto units = units_found->second;
            plans.push_back ({node, node_mesh, std::move (*spot_runtime),
                              std::move (source_descriptor), std::move (units)});
        }

        // Host §7: all Actor units settle before any Spot aggregate starts.
        for (auto &[node, node_mesh, spot_runtime, source_descriptor, units] : plans) {
            for (const auto &[actor, owner_generation] : units.standalone_actors) {
                if (shutdown_requested ()) {
                    terminal.reason = relocation_reason_t::shutdown_requested;
                    co_await complete_shared_relocation (completion, terminal);
                    co_return;
                }
                const auto now = std::chrono::steady_clock::now ();
                if (now >= deadline_at) {
                    terminal.reason = relocation_reason_t::deadline_exceeded;
                    co_await complete_shared_relocation (completion, terminal);
                    co_return;
                }
                const std::vector<std::string> actor_types{
                  std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor))};
                const auto closed = [&] {
                    return spot_runtime.closed_before_relocation (actor, deadline_at);
                };
                const auto target = co_await wait_for_relocation_target (
                  peers->get (), state.delays, node_mesh, deadline_at, topology_poll_interval,
                  shutdown_requested, *node, source_descriptor,
                  terminal.effective_target_application_version, std::nullopt, actor_types, closed,
                  terminal.reason);
                if (!target && terminal.reason != relocation_reason_t::none) {
                    co_await complete_shared_relocation (completion, terminal);
                    co_return;
                }

                const auto authority_key =
                  runtime::actor_authority_key (actor.actor_id ().value ());
                auto authority_read =
                  co_await location_store->get ().read_authority (authority_key);
                const auto source = co_await node->native_node ().resolve_actor_async (actor);
                if (co_await spot_runtime.discarded_for_relocation (actor)) {
                    terminal.reason = relocation_reason_t::relocation_failed;
                    co_await complete_shared_relocation (
                      completion, terminal, is_source_owner_lease_lost (source_descriptor));
                    co_return;
                }
                const auto status = co_await settle_relocation_source (
                  authority_read, source,
                  [&] (const authority_snapshot_t *authority) {
                      return relocation_source_state (
                        source_descriptor, placement_object_kind_t::actor,
                        actor.actor_id ().value (), actor_types.front (),
                        actor.object_generation (), owner_generation, source, authority);
                  },
                  closed);
                if (status == relocation_source_state_t::closing)
                    continue;
                if (status != relocation_source_state_t::ready || !target) {
                    if (co_await spot_runtime.discarded_for_relocation (actor)) {
                        terminal.reason = relocation_reason_t::relocation_failed;
                        co_await complete_shared_relocation (
                          completion, terminal, is_source_owner_lease_lost (source_descriptor));
                        co_return;
                    }
                    terminal.reason = relocation_reason_t::state_incompatible;
                    co_await complete_shared_relocation (completion, terminal);
                    co_return;
                }
                auto moved = co_await node->relocate_application_actor (
                  actor, *target, std::get<authority_snapshot_t> (authority_read), deadline_at);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
                if (runtime::actor_settlement_probe)
                    runtime::actor_settlement_probe (moved);
#endif
                if (co_await spot_runtime.discarded_for_relocation (actor)) {
                    terminal.reason = relocation_reason_t::relocation_failed;
                    co_await complete_shared_relocation (
                      completion, terminal, is_source_owner_lease_lost (source_descriptor));
                    co_return;
                }
                if (moved.terminal
                    == runtime::stateful::relocation_terminal_t::closed_before_relocation)
                    continue;
                if (!(co_await record_shared_relocation_settlement (completion, moved)))
                    co_return;
                const std::vector<runtime::stateful::object_ref_t> source_unit{source.value ()};
                co_await spot_runtime.retire_relocation_source (source_unit);
            }
        }

        for (auto &[node, node_mesh, spot_runtime, source_descriptor, units] : plans) {
            if (units.spots.empty ())
                continue;
            while (!co_await spot_runtime.relocation_ready_async ()) {
                if (shutdown_requested () || std::chrono::steady_clock::now () >= deadline_at) {
                    terminal.reason = shutdown_requested ()
                                        ? relocation_reason_t::shutdown_requested
                                        : relocation_reason_t::deadline_exceeded;
                    co_await complete_shared_relocation (completion, terminal);
                    co_return;
                }
                co_await detail::delay (state.delays, std::chrono::milliseconds (1));
            }
            for (const auto &unit : units.spots) {
                const auto spot_key = runtime::spot_authority_key (unit.spot_id);
                std::vector<std::string> actor_types;
                actor_types.reserve (unit.actors.size ());
                for (const auto &member : unit.actors)
                    actor_types.emplace_back (
                      detail::actor_ref_access_t::actor_type (member.actor));
                const auto closed = [&] {
                    return spot_runtime.closed_before_relocation (unit, deadline_at);
                };
                const auto target = co_await wait_for_relocation_target (
                  peers->get (), state.delays, node_mesh, deadline_at, topology_poll_interval,
                  shutdown_requested, *node, source_descriptor,
                  terminal.effective_target_application_version,
                  relocation_spot_requirement_t{unit.kind, unit.spot_type}, actor_types, closed,
                  terminal.reason);
                if (!target && terminal.reason != relocation_reason_t::none) {
                    co_await complete_shared_relocation (completion, terminal);
                    co_return;
                }

                auto spot_authority = co_await location_store->get ().read_authority (spot_key);
                const auto spot_source =
                  co_await node->native_node ().resolve_spot_async (unit.spot_id);
                const auto status = co_await settle_relocation_source (
                  spot_authority, spot_source,
                  [&] (const authority_snapshot_t *authority) {
                      return relocation_source_state (source_descriptor, unit.kind, unit.spot_id,
                                                      unit.spot_type, unit.object_generation,
                                                      unit.activation->authority_owner_generation,
                                                      spot_source, authority);
                  },
                  closed);
                if (co_await spot_runtime.has_discarded_for_relocation ()) {
                    terminal.reason = relocation_reason_t::relocation_failed;
                    co_await complete_shared_relocation (
                      completion, terminal, is_source_owner_lease_lost (source_descriptor));
                    co_return;
                }
                if (status == relocation_source_state_t::missing) {
                    terminal.reason = relocation_reason_t::relocation_failed;
                    co_await complete_shared_relocation (completion, terminal, true);
                    co_return;
                }
                if (status == relocation_source_state_t::closing && unit.actors.empty ())
                    continue;
                if (status != relocation_source_state_t::ready || !target) {
                    terminal.reason = relocation_reason_t::state_incompatible;
                    co_await complete_shared_relocation (completion, terminal);
                    co_return;
                }
                std::vector<runtime::stateful::object_ref_t> sources{*spot_source};
                std::vector<std::string> stable_types{unit.spot_type};
                std::vector<authority_snapshot_t> authorities;
                authorities.push_back (std::get<authority_snapshot_t> (std::move (spot_authority)));
                // A SpotWide member cannot be destroyed until it returns to Entry.
                // Losing one never permits dropping the rest of the aggregate (§12).
                for (const auto &[actor, owner_generation] : unit.actors) {
                    auto read = co_await location_store->get ().read_authority (
                      runtime::actor_authority_key (actor.actor_id ().value ()));
                    const auto source = co_await node->native_node ().resolve_actor_async (actor);
                    auto *authority = std::get_if<authority_snapshot_t> (&read);
                    const auto type = detail::actor_ref_access_t::actor_type (actor);
                    if (!source
                        || relocation_source_state (
                             source_descriptor, placement_object_kind_t::actor,
                             actor.actor_id ().value (), type, actor.object_generation (),
                             owner_generation, source, authority)
                             != relocation_source_state_t::ready) {
                        terminal.reason = relocation_reason_t::state_incompatible;
                        co_await complete_shared_relocation (completion, terminal);
                        co_return;
                    }
                    sources.push_back (*source);
                    stable_types.emplace_back (type);
                    authorities.push_back (std::move (*authority));
                }

                const auto moved = co_await node->relocate_application_unit (
                  sources, std::move (stable_types), *target, authorities, deadline_at);
                if (moved.terminal
                    == runtime::stateful::relocation_terminal_t::closed_before_relocation)
                    continue;
                if (!(co_await record_shared_relocation_settlement (completion, moved)))
                    co_return;
                co_await spot_runtime.retire_relocation_source (sources);
                relocated_ready_spots[node_mesh].push_back (unit.spot_id);
            }
        }
        if (co_await any_discarded_for_relocation (state, discard_tracking_meshes)) {
            terminal.reason = relocation_reason_t::relocation_failed;
            co_await complete_shared_relocation (completion, terminal,
                                                 is_initial_owner_lease_lost ());
            co_return;
        }
        terminal.outcome = relocation_outcome_t::relocated;
        terminal.reason = relocation_reason_t::none;
    }
    catch (const framework_exception_t &error) {
        // Closed Location admission is also ShuttingDown, so the error kind does not name the
        // host's stop. complete () misses a stop that began before this relocation was started.
        if (state.delays.stop_deadline () || shutdown_requested ())
            terminal.reason = relocation_reason_t::shutdown_requested;
        else if (error.kind () == framework_error_kind_t::deadline_exceeded)
            terminal.reason = relocation_reason_t::deadline_exceeded;
        else
            terminal.reason = relocation_reason_t::store_unavailable;
    }
    catch (...) {
        terminal.reason = (state.delays.stop_deadline () || shutdown_requested ())
                            ? relocation_reason_t::shutdown_requested
                            : relocation_reason_t::store_unavailable;
    }
    co_await complete_shared_relocation (completion, terminal);
    co_return;
}

task_t<termination_result_t> app_t::shutdown (std::chrono::milliseconds deadline,
                                              std::stop_token wait_cancellation)
{
    return start_host_shutdown (*_state, deadline, wait_cancellation, false,
                                &app_t::run_shared_shutdown);
}

void app_t::run_shared_shutdown (detail::app_state_t &state) noexcept
{
    const auto deadline_at = state.delays.stop_deadline ().value ();
    auto monitoring = detail::monitoring_runtime_t (state.monitoring);
    monitoring.publish_drain (detail::drain_state_t::draining);

    std::vector<detail::spot_node_runtime_t> nodes;
    for (const auto &snapshot : detail::spot_node_runtime_t::snapshots (state.zlink)) {
        if (auto node = detail::spot_node_runtime_t::from (state.zlink, snapshot.name))
            nodes.push_back (*node);
    }
    detail::shutdown_observation_t observation (
      state.termination_operation.cleanup_cancellation.get_token (), [&] {
          std::string record;
          for (auto &node : nodes)
              record += node.running_application ();
          for (const auto &service : state.hosted_services) {
              if (auto *lifecycle = detail::lifecycle_of (service.get ()))
                  record += lifecycle->running_application ();
          }
          if (!record.empty ())
              state.monitoring->diagnostics_logger.error ("shutdown_pending" + record);
      });
    const auto deadline_expired = [&] {
        return state.termination_operation.cleanup_cancellation.stop_requested ()
               || std::chrono::steady_clock::now () >= deadline_at;
    };
    shutdown_progress_t result = shutdown_completed_t{};
    {
        std::lock_guard lock (state.termination_operation.mutex);
        if (state.termination_operation.force_teardown_failed) {
            result = shutdown_forced_t{shutdown_force_reason_t::teardown_failed};
        }
    }
    auto force = [&] {
        if (!std::holds_alternative<shutdown_completed_t> (result))
            return;
        const auto reason = deadline_expired () ? shutdown_force_reason_t::deadline_exceeded
                                                : shutdown_force_reason_t::teardown_failed;
        result = shutdown_forced_t{reason};
        if (reason == shutdown_force_reason_t::deadline_exceeded)
            state.termination_operation.cleanup_cancellation.request_stop ();
    };

    while (std::chrono::steady_clock::now () < deadline_at) {
        bool relocation_active = false;
        {
            std::lock_guard lock (state.relocation_operation.mutex);
            relocation_active =
              state.relocation_operation.started && !state.relocation_operation.terminal;
        }
        if (!relocation_active)
            break;
        zlink::framework::runtime::wait_poll_interval (std::chrono::milliseconds (1));
    }
    {
        std::lock_guard lock (state.relocation_operation.mutex);
        if (state.relocation_operation.started && !state.relocation_operation.terminal) {
            force ();
        }
    }

    if (std::holds_alternative<shutdown_completed_t> (result))
        state.runtime_state.store (framework_runtime_state_t::draining, std::memory_order_release);

    for (const auto &service : state.hosted_services) {
        if (auto *lifecycle = detail::lifecycle_of (service.get ())) {
            lifecycle->seal_application_dispatch ();
        }
    }

    auto publish_draining_markers = [&] {
        bool marker_published = false;
        try {
            auto provider = state.services.build_provider ();
            if (auto location_runtime = provider.get<runtime::location_runtime_t> ()) {
                location_runtime->get ().set_draining (true);
                marker_published = location_runtime->get ().republish_peer_rows_draining ();
            } else {
                marker_published = true;
            }
        }
        catch (...) {
            marker_published = false;
        }
        while (std::chrono::steady_clock::now () < deadline_at && !marker_published) {
            std::this_thread::sleep_until (std::min (
              deadline_at, std::chrono::steady_clock::now () + std::chrono::milliseconds (100)));
            try {
                auto provider = state.services.build_provider ();
                if (auto location_runtime = provider.get<runtime::location_runtime_t> ()) {
                    marker_published = location_runtime->get ().republish_peer_rows_draining ();
                }
            }
            catch (...) {
            }
        }
        if (!marker_published) {
            force ();
            return;
        }
    };

    /* Publish the draining state before waiting for accepted callbacks. A
     * caller must stop selecting this host while an already accepted handler
     * is still completing. */
    if (std::holds_alternative<shutdown_completed_t> (result)) {
        publish_draining_markers ();
        if (std::holds_alternative<shutdown_completed_t> (result)
            && !publish_mesh_descriptor_state (state, framework_runtime_state_t::draining)) {
            force ();
        }
    }

    /* Admission is sealed before this barrier. Each callback accepted before
     * the seal owns a pending/active count until its terminal reply or send
     * completion, so a normal request completion cannot close its Spot. */
    auto outbound_pending = [&state] () -> bool {
        try {
            return detail::channel_runtime_t::from (state.zlink.message_bus ()).pending_count ()
                   > 0;
        }
        catch (...) {
        }
        return false;
    };
    const auto accepted_work_settled = [&] {
        bool pending = outbound_pending ();
        while (pending && std::chrono::steady_clock::now () < deadline_at) {
            std::this_thread::sleep_until (std::min (
              deadline_at, std::chrono::steady_clock::now () + std::chrono::milliseconds (50)));
            pending = outbound_pending ();
        }
        return !pending && std::ranges::all_of (state.hosted_services, [&] (const auto &service) {
            auto *lifecycle = detail::lifecycle_of (service.get ());
            return !lifecycle || lifecycle->wait_for_accepted_callbacks_until (deadline_at);
        });
    };
    if (std::holds_alternative<shutdown_completed_t> (result)) {
        // A handler that ended while a later service was awaited may have sent
        // work through a service the first pass had already checked.
        if (!accepted_work_settled () || !accepted_work_settled ())
            force ();
    }

    if (std::holds_alternative<shutdown_completed_t> (result)) {
        for (const auto &service : state.hosted_services) {
            auto *lifecycle = detail::lifecycle_of (service.get ());
            if (lifecycle && !lifecycle->drain_sessions_until (deadline_at)) {
                force ();
                break;
            }
        }
    }

    // A STREAM session's handler can send work until its session is drained.
    if (std::holds_alternative<shutdown_completed_t> (result) && !accepted_work_settled ())
        force ();

    bool waits_cancelled = false;
    const auto cancel_waits = [&] {
        if (std::exchange (waits_cancelled, true))
            return;
        for (auto &node : nodes)
            node.cancel_application_waits ();
        detail::cancel_handler_waits (state.handlers);
        for (const auto &service : state.hosted_services) {
            if (auto *lifecycle = detail::lifecycle_of (service.get ())) {
                lifecycle->cancel_execution_waits ();
                lifecycle->visit_relocation_nodes ([] (const auto &node) {
                    if (node)
                        node->cancel_pending_dispatch_waits ();
                });
            }
        }
    };
    if (deadline_expired ())
        force ();
    if (std::holds_alternative<shutdown_forced_t> (result))
        cancel_waits ();

    {
        std::vector<std::function<bool ()>> closes;
        const auto force_and_cancel = [&] {
            force ();
            cancel_waits ();
        };
        // A failed Spot changes the result, but other closing callbacks can
        // still submit work until the shared deadline.
        const auto close_failed = [&] {
            force ();
            if (deadline_expired ())
                cancel_waits ();
        };
        for (auto &node : nodes) {
            try {
                closes.push_back (node.begin_close_all_spots (
                  deadline_at, state.termination_operation.deadline_at.value (),
                  state.termination_operation.cleanup_cancellation, force_and_cancel));
            }
            catch (const std::exception &error) {
                close_failed ();
                state.monitoring->diagnostics_logger.error (
                  std::string ("Host shutdown Spot teardown failed: ") + error.what ());
            }
        }
        for (auto &wait : closes) {
            if (!wait ()) {
                close_failed ();
                state.monitoring->diagnostics_logger.error (
                  "Host shutdown Spot teardown did not complete");
            }
        }
        for (auto &node : nodes) {
            if (!node.wait_for_workers_until (deadline_at)) {
                force_and_cancel ();
                node.wait_for_workers_until (std::chrono::steady_clock::time_point::max ());
            }
        }
    }

    if (std::holds_alternative<shutdown_forced_t> (result)) {
        cancel_waits ();
        for (const auto &service : state.hosted_services) {
            if (auto *lifecycle = detail::lifecycle_of (service.get ()))
                lifecycle->wait_for_application_return ();
        }
    }

    observation.stop ();
    {
        try {
            auto provider = state.services.build_provider ();
            if (auto location_runtime = provider.get<runtime::location_runtime_t> ()) {
                if (!location_runtime->get ().cleanup_owner (
                      deadline_at, state.termination_operation.renewals.get (),
                      state.termination_operation.cleanup_cancellation.get_token ())) {
                    force ();
                }
            }
        }
        catch (...) {
            force ();
        }
    }

    const bool force_stopped = std::holds_alternative<shutdown_forced_t> (result);
    if (force_stopped) {
        cancel_waits ();
        /* graceful-drain-handoff §7: active sessions receive the reason code
         * before forced teardown; the notification is bounded and never
         * blocks the terminal result indefinitely. */
        try {
            for (const auto &service : state.hosted_services) {
                if (auto *lifecycle = detail::lifecycle_of (service.get ())) {
                    lifecycle->force_close_sessions ();
                }
            }
        }
        catch (...) {
        }
    }
    state.signal_host_stop ();
    (void) state.teardown.wait_ended_before (deadline_at, [&] {
        if (force_stopped)
            state.termination_operation.cleanup_cancellation.request_stop ();
        else
            force ();
    });

    state.delays.finish_shutdown_deadline ();
    const auto store_release_failure = state.release_termination_stores ();

    bool force_teardown_failed = false;
    {
        std::lock_guard lock (state.termination_operation.mutex);
        force_teardown_failed = state.termination_operation.force_teardown_failed;
    }
    const auto terminal = resolve_shutdown_termination (
      result, static_cast<bool> (store_release_failure),
      state.termination_operation.store_calls_handed_off->load (), force_teardown_failed);
    if (store_release_failure)
        state.monitoring->runtime_failures->report_diagnostic (store_release_failure);
    runtime::runtime_metrics_t metrics (state.monitoring);
    if (metrics.enabled ()) {
        metrics.histogram (
          "zlink.host.shutdown.duration", "s",
          std::chrono::duration<double> (std::chrono::steady_clock::now ()
                                         - state.termination_operation.metric_started)
            .count (),
          {{"outcome",
            terminal.outcome == termination_outcome_t::stopped ? "stopped" : "force_stopped"}});
        if (terminal.outcome == termination_outcome_t::force_stopped)
            metrics.counter ("zlink.host.shutdown.forced", "{operation}", 1,
                             {{"reason", terminal.reason == termination_reason_t::deadline_exceeded
                                           ? "deadline_exceeded"
                                           : "teardown_failed"}});
    }
    state.complete_termination (terminal);
}

} // namespace zlink::framework
