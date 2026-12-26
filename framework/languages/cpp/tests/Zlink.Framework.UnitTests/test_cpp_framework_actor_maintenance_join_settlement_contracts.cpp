/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_maintenance_join_actors.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/spot_node_runtime_test_access.hpp"
#include "../support/stateful_object_runtime_test_access.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/maintenance_runtime.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <zlink/framework.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <variant>
#include <vector>

namespace zlink::framework::test::actor_maintenance_join
{
namespace
{
using namespace std::chrono_literals;

fw::store_key_t contract_actor_store_key ()
{
    static constexpr std::string_view prefix{"authority\0actor\0",
                                             sizeof ("authority\0actor\0") - 1};
    return fw::store_key_t{std::string (prefix) + actor_id};
}

bool is_owner_lease_key (const fw::store_key_t &key)
{
    static constexpr std::string_view prefix{"owner-lease\0", sizeof ("owner-lease\0") - 1};
    return key.value.size () >= prefix.size ()
           && std::string_view (key.value).substr (0, prefix.size ()) == prefix;
}

bool is_mesh_node_key (const std::string &value)
{
    static constexpr std::string_view prefix{"mesh-node\0", sizeof ("mesh-node\0") - 1};
    return value.size () >= prefix.size ()
           && std::string_view (value).substr (0, prefix.size ()) == prefix;
}

class preflight_store_t final : public fw::location_store_t
{
  public:
    explicit preflight_store_t (std::shared_ptr<fw::location_store_t> inner) :
        _inner (std::move (inner))
    {
    }

    void watch_relocation_scan (std::atomic_bool *sealed_flag, bool hold_post_seal)
    {
        _sealed_flag.store (sealed_flag, std::memory_order_release);
        _hold_post_seal_scan.store (hold_post_seal, std::memory_order_release);
        _record_mesh_scans.store (true, std::memory_order_release);
    }

    void release_held_scan () { _release_post_seal_scan.complete (fw::result_t<void>::success ()); }

    fw::task_t<void> mesh_scan_completed () { return _mesh_scan_completed.task (); }
    fw::task_t<void> post_seal_scan_entered () { return _post_seal_scan_entered.task (); }
    int relocating_descriptor_writes () const
    {
        return _relocating_descriptor_writes.load (std::memory_order_acquire);
    }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        co_return co_await _inner->read (std::move (key));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        const bool mesh_scan = is_mesh_node_key (request.prefix);
        if (mesh_scan && _hold_post_seal_scan.load (std::memory_order_acquire)) {
            const auto *sealed = _sealed_flag.load (std::memory_order_acquire);
            if (sealed && sealed->load (std::memory_order_acquire)
                && !_held_post_seal.exchange (true, std::memory_order_acq_rel)) {
                _post_seal_scan_entered.complete (fw::result_t<void>::success ());
                co_await _release_post_seal_scan.task ();
            }
        }
        auto result = co_await _inner->scan (std::move (request));
        if (mesh_scan && _record_mesh_scans.load (std::memory_order_acquire))
            _mesh_scan_completed.complete (fw::result_t<void>::success ());
        co_return result;
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        for (const auto &mutation : request.mutations) {
            const auto *put = std::get_if<fw::store_put_t> (&mutation);
            if (!put || !is_mesh_node_key (put->key.value))
                continue;
            try {
                const auto doc = nlohmann::json::parse (put->bytes);
                if (doc.contains ("state") && doc["state"].is_string ()
                    && doc["state"].get<std::string> () == "relocating") {
                    _relocating_descriptor_writes.fetch_add (1, std::memory_order_acq_rel);
                }
            }
            catch (...) {
            }
        }
        co_return co_await _inner->write (std::move (request));
    }

  private:
    std::shared_ptr<fw::location_store_t> _inner;
    std::atomic<std::atomic_bool *> _sealed_flag{nullptr};
    std::atomic<bool> _record_mesh_scans{false};
    std::atomic<bool> _hold_post_seal_scan{false};
    std::atomic<bool> _held_post_seal{false};
    std::atomic<int> _relocating_descriptor_writes{0};
    fw::task_completion_source_t<void> _mesh_scan_completed;
    fw::task_completion_source_t<void> _post_seal_scan_entered;
    fw::task_completion_source_t<void> _release_post_seal_scan;
};

struct spot_create_gate_t
{
    std::atomic<bool> hold_next{false};
    std::atomic<int> create_calls{0};
    fw::task_completion_source_t<void> entered;
    fw::task_completion_source_t<void> release;
    ~spot_create_gate_t () { release.complete (fw::result_t<void>::success ()); }
};

class holding_spot_t final : public fw::spot_t<actor_t>
{
  public:
    holding_spot_t (fw::spot_context_t context, std::shared_ptr<spot_create_gate_t> gate) :
        _context (std::move (context)), _gate (std::move (gate))
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override { _context.handlers ().add_handler<&holding_spot_t::probe> (); }
    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &) override
    {
        if (_gate) {
            _gate->create_calls.fetch_add (1, std::memory_order_acq_rel);
            if (_gate->hold_next.exchange (false, std::memory_order_acq_rel)) {
                _gate->entered.complete (fw::result_t<void>::success ());
                co_await _gate->release.task ();
            }
        }
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<probe_t> probe (const probe_t &request) { co_return probe_t{request.value}; }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (actor_t &) override { co_return; }

  private:
    fw::spot_context_t _context;
    std::shared_ptr<spot_create_gate_t> _gate;
};

constexpr auto holding_room_type = "holding-room";
constexpr auto restoring_room_type = "restoring-room";

class restoring_spot_t final : public fw::spot_t<actor_t>
{
  public:
    restoring_spot_t (fw::spot_context_t context, std::shared_ptr<spot_create_gate_t> gate) :
        _context (std::move (context)), _gate (std::move (gate))
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override {}
    fw::task_t<fw::spot_create_response_t> on_create (const fw::message_t &) override
    {
        co_return fw::spot_create_response_t::accept ();
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (actor_t &) override { co_return; }
    fw::task_t<void> wait_restore_gate ()
    {
        if (_gate) {
            _gate->create_calls.fetch_add (1, std::memory_order_acq_rel);
            if (_gate->hold_next.exchange (false, std::memory_order_acq_rel)) {
                _gate->entered.complete (fw::result_t<void>::success ());
                co_await _gate->release.task ();
            }
        }
        co_return;
    }

  private:
    fw::spot_context_t _context;
    std::shared_ptr<spot_create_gate_t> _gate;
};

class restoring_spot_adapter_t final : public fw::spot_relocation_adapter_t<restoring_spot_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (restoring_spot_t &, std::stop_token) override
    {
        co_return std::vector<std::byte>{};
    }

    fw::task_t<void>
    restore (restoring_spot_t &spot, std::vector<std::byte>, std::stop_token) override
    {
        co_await spot.wait_restore_gate ();
    }
};

void configure_holding_host (host_t &host,
                             const std::shared_ptr<observations_t> &observations,
                             const std::shared_ptr<spot_create_gate_t> &gate,
                             const std::string &rid,
                             std::shared_ptr<fw::location_store_t> store,
                             std::shared_ptr<fw::relocation_store_t> relocations,
                             std::optional<int> placement_weight = std::nullopt)
{
    auto &options = host.app.add_zlink_framework ();
    options.configure_locations ().owner_lease_renew_interval = 10ms;
    options.configure_locations ().owner_lease_fencing_margin =
      zlink::framework::test::short_owner_lease_fencing_margin;
    options.add_location_store (std::move (store));
    options.add_relocation_store (std::move (relocations));
    auto mesh = options.add_route_mesh (mesh_name);
    mesh.set_object_role (fw::object_role_t::server)
      .set_routing_id (zlink::routing_id_t::from (rid))
      .listen ("tcp://127.0.0.1:0");
    if (placement_weight)
        mesh.set_placement_weight (*placement_weight);
    mesh
      .add_entry_spot<entry_t> ([evidence = observations] (fw::entry_spot_context_t context) {
          return std::make_shared<entry_t> (std::move (context), evidence);
      })
      .add_spot_factory<room_t> (
        room_type,
        [evidence = observations] (fw::spot_context_t context) {
            return std::make_shared<room_t> (std::move (context), evidence);
        },
        [] (auto &factory) { factory.recreate_on_relocation (); })
      .add_spot_factory<holding_spot_t> (
        holding_room_type,
        [gate] (fw::spot_context_t context) {
            return std::make_shared<holding_spot_t> (std::move (context), gate);
        },
        [] (auto &factory) { factory.recreate_on_relocation (); })
      .add_spot_factory<restoring_spot_t> (
        restoring_room_type,
        [gate] (fw::spot_context_t context) {
            return std::make_shared<restoring_spot_t> (std::move (context), gate);
        },
        [] (auto &factory) { factory.template preserve_state_with<restoring_spot_adapter_t> (); })
      .add_actor_factory<actor_t, factory_t> (
        actor_type, std::make_shared<factory_t> (observations),
        [] (auto &factory) { factory.recreate_on_relocation (); });
}

std::optional<std::string> contract_relocation_phase (const std::vector<std::byte> &bytes)
{
    try {
        const auto doc = nlohmann::json::parse (bytes);
        const auto agg = doc.find ("aggregate");
        if (agg == doc.end () || agg->is_null ())
            return std::nullopt;
        const auto rel = agg->find ("relocation");
        if (rel == agg->end () || rel->is_null ())
            return std::nullopt;
        const auto phase = rel->find ("phase");
        if (phase == rel->end () || phase->is_null () || !phase->is_string ())
            return std::nullopt;
        return phase->get<std::string> ();
    }
    catch (...) {
        return std::nullopt;
    }
}

bool contract_has_version_condition (const fw::store_write_request_t &request,
                                     const fw::store_key_t &key)
{
    for (const auto &cond : request.conditions) {
        if (const auto *ver = std::get_if<fw::store_version_condition_t> (&cond)) {
            if (ver->key.value == key.value)
                return true;
        }
    }
    return false;
}

bool contract_wait_until (const std::function<bool ()> &predicate,
                          std::chrono::milliseconds budget);

bool contract_wait_task (fw::task_t<void> task, std::chrono::milliseconds budget)
{
    const auto deadline = std::chrono::steady_clock::now () + budget;
    while (!task.await_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (5ms);
    return task.await_ready ();
}

class post_commit_store_t final : public fw::location_store_t
{
  public:
    enum class mode_t
    {
        single_transient_read,
        single_transient_normalization,
        healthy,
        permanent_read_failure,
        repeated_transient_read,
        transient_read_then_expire_lease
    };

    post_commit_store_t (std::shared_ptr<fw::location_store_t> inner, mode_t mode) :
        _inner (std::move (inner)), _mode (mode), _actor_row (contract_actor_store_key ())
    {
    }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        if (_expire_target_lease.load (std::memory_order_acquire) && is_owner_lease_key (key)) {
            co_return fw::store_read_result_t{fw::store_missing_t{}};
        }
        if (key.value == _actor_row.value && _committed.load (std::memory_order_acquire)) {
            const auto count = _post_commit_reads.fetch_add (1, std::memory_order_acq_rel) + 1;
            if (_mode == mode_t::single_transient_read && count == 1) {
                _fault_count.fetch_add (1, std::memory_order_acq_rel);
                _injected.complete (fw::result_t<void>::success ());
                throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                 "transient store read failure");
            }
            if (_mode == mode_t::permanent_read_failure) {
                _fault_count.fetch_add (1, std::memory_order_acq_rel);
                _injected.complete (fw::result_t<void>::success ());
                throw fw::framework_exception_t (fw::framework_error_kind_t::invalid_operation,
                                                 "permanent store read failure");
            }
            if (_mode == mode_t::repeated_transient_read) {
                const auto faults = _fault_count.fetch_add (1, std::memory_order_acq_rel) + 1;
                if (faults == 1)
                    _injected.complete (fw::result_t<void>::success ());
                if (faults == 2)
                    _retried.complete (fw::result_t<void>::success ());
                throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                 "transient store read failure");
            }
            if (_mode == mode_t::transient_read_then_expire_lease) {
                const auto faults = _fault_count.fetch_add (1, std::memory_order_acq_rel) + 1;
                _expire_target_lease.store (true, std::memory_order_release);
                if (faults == 1)
                    _injected.complete (fw::result_t<void>::success ());
                throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                 "transient store read failure");
            }
        }
        co_return co_await _inner->read (std::move (key));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        co_return co_await _inner->scan (std::move (request));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        bool mark_committed = false;
        const bool versioned = contract_has_version_condition (request, _actor_row);
        for (const auto &mutation : request.mutations) {
            const auto *put = std::get_if<fw::store_put_t> (&mutation);
            if (!put || put->key.value != _actor_row.value)
                continue;
            const auto phase = contract_relocation_phase (put->bytes);
            if (versioned && phase == "committed")
                mark_committed = true;
            if (_mode == mode_t::single_transient_normalization && !phase && versioned
                && _committed.load (std::memory_order_acquire)
                && !_norm_fault_injected.exchange (true, std::memory_order_acq_rel)) {
                _fault_count.fetch_add (1, std::memory_order_acq_rel);
                _injected.complete (fw::result_t<void>::success ());
                throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                 "transient normalization write failure");
            }
        }
        auto result = co_await _inner->write (std::move (request));
        if (mark_committed && std::holds_alternative<fw::store_write_applied_t> (result))
            _committed.store (true, std::memory_order_release);
        co_return result;
    }

    fw::task_t<void> injected () { return _injected.task (); }
    fw::task_t<void> retried () { return _retried.task (); }
    void resume_reads () { _mode.store (mode_t::healthy); }
    int fault_count () const { return _fault_count.load (std::memory_order_acquire); }

  private:
    std::shared_ptr<fw::location_store_t> _inner;
    std::atomic<mode_t> _mode;
    fw::store_key_t _actor_row;
    std::atomic<bool> _committed{false};
    std::atomic<bool> _norm_fault_injected{false};
    std::atomic<bool> _expire_target_lease{false};
    std::atomic<int> _post_commit_reads{0};
    std::atomic<int> _fault_count{0};
    fw::task_completion_source_t<void> _injected;
    fw::task_completion_source_t<void> _retried;
};

void start_cross_node_join_pair (host_t &source,
                                 host_t &target,
                                 const std::shared_ptr<observations_t> &evidence,
                                 const std::shared_ptr<fw::location_store_t> &source_store,
                                 const std::shared_ptr<fw::location_store_t> &target_store,
                                 const std::function<void ()> &before_send = {})
{
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    configure (target, evidence, second_rid, target_store, relocations, default_follow_duration, 0,
               false, entry_kind_t::none);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    auto spot_created = target_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (local_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    ASSERT_EQ (spot_created.value ().spot.node_rid ().value (), second_rid);

    configure (source, evidence, first_rid, source_store, relocations, default_follow_duration);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created) << (actor_created.error () ? actor_created.error ()->what () : "");
    ASSERT_TRUE (std::holds_alternative<fw::actor_create_created_t> (actor_created.value ()));
    ASSERT_EQ (
      std::get<fw::actor_create_created_t> (actor_created.value ()).actor.node_rid ().value (),
      first_rid);

    if (before_send)
        before_send ();
    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{local_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
}

TEST (ActorMaintenanceJoinSettlementContracts, CrossNodeJoinCompletesWhenPostCommitReadRetries)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto target_store = std::make_shared<post_commit_store_t> (
      shared, post_commit_store_t::mode_t::single_transient_read);

    host_t source, target;
    release_callbacks_t release{*evidence};
    start_cross_node_join_pair (source, target, evidence, shared, target_store);
    ASSERT_TRUE (contract_wait_task (target_store->injected (), 10s));

    bool got_completion = false;
    {
        std::unique_lock lock (evidence->mutex);
        got_completion =
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); });
        if (got_completion) {
            lock.unlock ();
            std::this_thread::sleep_for (150ms);
            lock.lock ();
        }
        ASSERT_TRUE (got_completion);
        EXPECT_EQ (evidence->completions.size (), 1u);
        EXPECT_EQ (evidence->completion_owners[0], second_rid);
        EXPECT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]));
    }
    EXPECT_EQ (target_store->fault_count (), 1);

    auto target_services = target.app.advanced ().services ().build_provider ();
    auto probe = target_services.get_required<fw::actor_client_t> ()
                   .request (fw::actor_id_t (actor_id), probe_t{7})
                   .timeout (5s)
                   .async<probe_t> ()
                   .result ();
    ASSERT_TRUE (probe) << (probe.error () ? probe.error ()->what () : "");
    EXPECT_EQ (probe.value ().value, 7);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      CrossNodeJoinCompletesWhenPostCommitNormalizationRetries)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto target_store = std::make_shared<post_commit_store_t> (
      shared, post_commit_store_t::mode_t::single_transient_normalization);

    host_t source, target;
    release_callbacks_t release{*evidence};
    start_cross_node_join_pair (source, target, evidence, shared, target_store);
    ASSERT_TRUE (contract_wait_task (target_store->injected (), 10s));

    {
        std::unique_lock lock (evidence->mutex);
        const bool got_completion =
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); });
        if (got_completion) {
            lock.unlock ();
            std::this_thread::sleep_for (150ms);
            lock.lock ();
        }
        ASSERT_TRUE (got_completion);
        EXPECT_EQ (evidence->completions.size (), 1u);
        EXPECT_EQ (evidence->completion_owners[0], second_rid);
        EXPECT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]));
    }
    EXPECT_EQ (target_store->fault_count (), 1);

    auto target_services = target.app.advanced ().services ().build_provider ();
    auto probe = target_services.get_required<fw::actor_client_t> ()
                   .request (fw::actor_id_t (actor_id), probe_t{11})
                   .timeout (5s)
                   .async<probe_t> ()
                   .result ();
    ASSERT_TRUE (probe) << (probe.error () ? probe.error ()->what () : "");
    EXPECT_EQ (probe.value ().value, 11);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      PostCommitNormalizeOwnershipMismatchAbortsBeforeJoinCallbackAndDispatch)
{
    struct replace_authority_on_normalize_store_t final : public fw::location_store_t
    {
        explicit replace_authority_on_normalize_store_t (
          std::shared_ptr<fw::location_store_t> inner) :
            _inner (std::move (inner)), _actor_row (contract_actor_store_key ())
        {
        }

        fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
        {
            co_return co_await _inner->read (std::move (key));
        }

        fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
        {
            co_return co_await _inner->scan (std::move (request));
        }

        fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
        {
            bool mark_committed = false;
            bool mark_completed = false;
            const bool versioned = contract_has_version_condition (request, _actor_row);
            for (const auto &mutation : request.mutations) {
                const auto *put = std::get_if<fw::store_put_t> (&mutation);
                if (!put || put->key.value != _actor_row.value)
                    continue;
                const auto phase = contract_relocation_phase (put->bytes);
                if (versioned && phase == "committed")
                    mark_committed = true;
                if (versioned && phase == "completed")
                    mark_completed = true;
            }
            if (mark_completed && _committed.load (std::memory_order_acquire)
                && !_replaced.exchange (true, std::memory_order_acq_rel)) {
                const auto current = co_await _inner->read (_actor_row);
                const auto *found = std::get_if<fw::store_found_t> (&current);
                if (found) {
                    auto doc = nlohmann::json::parse (found->value.bytes);
                    {
                        std::lock_guard lock (_mutex);
                        _previous_owner_id = doc["ownerId"].get<std::string> ();
                        _previous_lease_gen =
                          std::stoll (doc["ownerLeaseGeneration"].get<std::string> ());
                    }
                    const auto next_gen =
                      std::stoull (doc["authorityOwnerGeneration"].get<std::string> ()) + 1u;
                    doc["authorityOwnerGeneration"] = std::to_string (next_gen);
                    doc["ownerId"] = "replacement-owner";
                    doc["ownerLeaseGeneration"] = "999999";
                    doc["allocation"]["descriptor"]["routingIdHex"] =
                      zlink::routing_id_t::from (first_rid).to_hex ();
                    doc.erase ("aggregate");
                    const auto dumped = doc.dump ();
                    std::vector<std::byte> bytes (dumped.size ());
                    std::transform (dumped.begin (), dumped.end (), bytes.begin (),
                                    [] (char ch) { return static_cast<std::byte> (ch); });
                    fw::store_write_request_t replacement;
                    replacement.conditions.push_back (
                      fw::store_version_condition_t{_actor_row, found->value.version});
                    replacement.mutations.push_back (
                      fw::store_put_t{_actor_row, std::move (bytes), std::nullopt});
                    (void) co_await _inner->write (std::move (replacement));
                }
                _injected.complete (fw::result_t<void>::success ());
            }
            auto result = co_await _inner->write (std::move (request));
            if (mark_committed && std::holds_alternative<fw::store_write_applied_t> (result))
                _committed.store (true, std::memory_order_release);
            co_return result;
        }

        fw::task_t<void> injected () { return _injected.task (); }

        std::pair<std::string, std::int64_t> previous_owner () const
        {
            std::lock_guard lock (_mutex);
            return {_previous_owner_id, _previous_lease_gen};
        }

      private:
        std::shared_ptr<fw::location_store_t> _inner;
        fw::store_key_t _actor_row;
        mutable std::mutex _mutex;
        std::atomic<bool> _committed{false};
        std::atomic<bool> _replaced{false};
        std::string _previous_owner_id;
        std::int64_t _previous_lease_gen = 0;
        fw::task_completion_source_t<void> _injected;
    };

    auto evidence = std::make_shared<observations_t> ();
    std::atomic<int> joined_callbacks{0};
    evidence->joined_view = [&joined_callbacks] (fw::actor_id_t) -> fw::task_t<void> {
        joined_callbacks.fetch_add (1, std::memory_order_acq_rel);
        co_return;
    };
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto target_store = std::make_shared<replace_authority_on_normalize_store_t> (shared);

    host_t source, target;
    release_callbacks_t release{*evidence};
    start_cross_node_join_pair (source, target, evidence, shared, target_store);
    ASSERT_TRUE (contract_wait_task (target_store->injected (), 10s));

    const auto &target_registrations =
      fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ());
    ASSERT_FALSE (target_registrations.empty ());
    const auto target_state = target_registrations.front ()->spot_state;
    ASSERT_NE (target_state, nullptr);
    const auto target_native = fw::detail::spot_node_runtime_t (target_state).native_node ();
    ASSERT_NE (target_native, nullptr);

    ASSERT_TRUE (contract_wait_until (
      [&] { return !target_native->has_finishing_relocation_target ().result ().value (); }, 10s));

    // Confirm the previous target's owner lease is still live in the Store.
    const auto [prev_owner_id, prev_lease_gen] = target_store->previous_owner ();
    ASSERT_FALSE (prev_owner_id.empty ());
    ASSERT_GT (prev_lease_gen, 0);
    auto target_services = target.app.advanced ().services ().build_provider ();
    const auto lease_read = target_services.get_required<fw::location_repository_t> ()
                              .read_owner_lease (prev_owner_id)
                              .result ();
    ASSERT_TRUE (lease_read);
    const auto *lease = std::get_if<fw::owner_lease_found_t> (&lease_read.value ());
    ASSERT_NE (lease, nullptr);
    EXPECT_EQ (lease->token.owner_id, prev_owner_id);
    EXPECT_EQ (lease->token.lease_generation, prev_lease_gen);
    EXPECT_GT (lease->lease_expires_at, lease->store_now);

    // Join callbacks and local dispatch must not open on the superseded target.
    EXPECT_EQ (joined_callbacks.load (std::memory_order_acquire), 0);
    {
        std::lock_guard lock (evidence->mutex);
        EXPECT_EQ (std::count (evidence->completion_owners.begin (),
                               evidence->completion_owners.end (), second_rid),
                   0);
    }
    const std::size_t target_instances =
      target_state->lane.run ([&] { return target_state->actor_instances.size (); }).get ();
    EXPECT_EQ (target_instances, 0u);

    // _objects must not remain stuck in recovering.
    const auto object =
      target_native->objects ().find (fw::runtime::stateful::object_kind_t::actor, actor_id);
    EXPECT_FALSE (object.has_value ());
    const auto inventory =
      target_native->objects ()
        .try_begin_maintenance_inventory (true, std::chrono::steady_clock::now () + 2s)
        .result ();
    ASSERT_TRUE (inventory);
    ASSERT_TRUE (inventory.value ().has_value ());
    const auto &items = *inventory.value ();
    const auto recovering = std::find_if (items.begin (), items.end (), [] (const auto &item) {
        return item.owner.kind == fw::runtime::stateful::object_kind_t::actor
               && item.owner.key == actor_id
               && item.state == fw::runtime::stateful::object_state_t::recovering;
    });
    EXPECT_EQ (recovering, items.end ());
    target_native->objects ().end_maintenance_inventory ().result ().value ();

    const auto stopped = target.app.shutdown (5s).result ();
    ASSERT_TRUE (stopped);
}

TEST (ActorMaintenanceJoinSettlementContracts, PostCommitReadPermanentFailureStopsRetrying)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto target_store = std::make_shared<post_commit_store_t> (
      shared, post_commit_store_t::mode_t::permanent_read_failure);

    host_t source, target;
    release_callbacks_t release{*evidence};
    start_cross_node_join_pair (source, target, evidence, shared, target_store, [&] {
        const auto state =
          fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ())
            .front ()
            ->spot_state;
        auto native = fw::detail::spot_node_runtime_t (state).native_node ();
        evidence->join_completion_view = [native] () -> fw::task_t<void> {
            EXPECT_TRUE (fw::runtime::stateful::stateful_object_runtime_test_access_t::
                           has_actor_location_fence (native->objects (), actor_id));
            co_return;
        };
        // Keep finalize from confirming a missing fence after materialization returns.
        native->objects ().configure_relocation_materialization (
          [state] (const auto &frozen, const auto &object, const auto &spot,
                   std::stop_token cancellation) {
              return fw::detail::spot_node_runtime_t (state).materialize_relocation_state (
                frozen, object, spot, cancellation);
          },
          [state, evidence] (const auto &objects, const auto &before_join_completion,
                             const auto &dispatch_open) {
              const auto committed =
                fw::detail::spot_node_runtime_t (state).commit_relocation_materialization (
                  objects, before_join_completion, dispatch_open);
              if (committed)
                  EXPECT_TRUE (evidence->join_completed.task ().result_for (wait_budget));
              return committed;
          },
          [state] (const auto &objects) {
              return fw::detail::spot_node_runtime_t (state)
                .abort_relocation_materialization_async (objects);
          });
    });
    ASSERT_TRUE (contract_wait_task (target_store->injected (), 10s));

    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        EXPECT_EQ (evidence->completion_owners.front (), second_rid);
        EXPECT_TRUE (
          std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions.front ()));
    }
    std::this_thread::sleep_for (400ms);
    EXPECT_EQ (target_store->fault_count (), 1);

    const auto &target_registrations =
      fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ());
    ASSERT_FALSE (target_registrations.empty ());
    const auto target_state = target_registrations.front ()->spot_state;
    ASSERT_NE (target_state, nullptr);
    const std::size_t target_instances =
      target_state->lane.run ([&] { return target_state->actor_instances.size (); }).get ();
    EXPECT_EQ (target_instances, 1u);

    const auto target_native = fw::detail::spot_node_runtime_t (target_state).native_node ();
    ASSERT_NE (target_native, nullptr);
    const auto inventory =
      target_native->objects ()
        .try_begin_maintenance_inventory (true, std::chrono::steady_clock::now () + 2s)
        .result ();
    ASSERT_TRUE (inventory);
    ASSERT_TRUE (inventory.value ().has_value ());
    const auto &items = *inventory.value ();
    const auto actor_entry = std::find_if (items.begin (), items.end (), [] (const auto &item) {
        return item.owner.kind == fw::runtime::stateful::object_kind_t::actor
               && item.owner.key == actor_id;
    });
    ASSERT_NE (actor_entry, items.end ());
    EXPECT_EQ (actor_entry->state, fw::runtime::stateful::object_state_t::ready);
    target_native->objects ().end_maintenance_inventory ().result ().value ();

    const auto committed = shared->read (contract_actor_store_key ()).result ();
    ASSERT_TRUE (committed && std::holds_alternative<fw::store_found_t> (committed.value ()));
    target_store->resume_reads ();
    fw::detail::spot_node_runtime_t node (target_state);
    const auto queue = node.actor_application_queue (actor_id).result ().value ();
    ASSERT_TRUE (queue);
    using status_t = fw::runtime::serial_execution_queue_t::execution_status_t;
    node
      .request_location_execution_discard ([queue] (const auto &gate) {
          return &gate == queue.get () ? status_t::ownership_lost : status_t::allowed;
      })
      .result ()
      .value ();
    EXPECT_TRUE (contract_wait_until (
      [&] {
          const auto row = shared->read (contract_actor_store_key ()).result ();
          return row && std::holds_alternative<fw::store_missing_t> (row.value ());
      },
      2s));

    const auto stopped = target.app.shutdown (5s).result ();
    ASSERT_TRUE (stopped);
}

TEST (ActorMaintenanceJoinSettlementContracts, PostCommitTransientRetryStopsWhenHostDrains)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto target_store = std::make_shared<post_commit_store_t> (
      shared, post_commit_store_t::mode_t::repeated_transient_read);

    host_t source, target;
    release_callbacks_t release{*evidence};
    start_cross_node_join_pair (source, target, evidence, shared, target_store);
    ASSERT_TRUE (contract_wait_task (target_store->injected (), 10s));
    ASSERT_TRUE (contract_wait_task (target_store->retried (), 10s));

    const auto stopped = target.app.shutdown (5s).result ();
    ASSERT_TRUE (stopped);
    const int after_shutdown = target_store->fault_count ();
    std::this_thread::sleep_for (300ms);
    EXPECT_EQ (target_store->fault_count (), after_shutdown);
}

TEST (ActorMaintenanceJoinSettlementContracts, PostCommitTransientRetryStopsWhenOwnerLeaseExpires)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto target_store = std::make_shared<post_commit_store_t> (
      shared, post_commit_store_t::mode_t::transient_read_then_expire_lease);

    host_t source, target;
    release_callbacks_t release{*evidence};
    start_cross_node_join_pair (source, target, evidence, shared, target_store);
    ASSERT_TRUE (contract_wait_task (target_store->injected (), 10s));

    std::this_thread::sleep_for (400ms);
    EXPECT_EQ (target_store->fault_count (), 1);

    const auto stopped = target.app.shutdown (5s).result ();
    ASSERT_TRUE (stopped);
}

class preserve_first_pair_t
{
  public:
    explicit preserve_first_pair_t (std::shared_ptr<fw::location_store_t> inner) :
        _inner (std::move (inner)),
        _actor_row (contract_actor_store_key ()),
        source_store (std::make_shared<wrapper_t> (*this, true)),
        target_store (std::make_shared<wrapper_t> (*this, false))
    {
    }

    void release_target_commit () { _release_target.complete (fw::result_t<void>::success ()); }

    fw::task_t<void> target_commit_held () { return _target_held.task (); }
    fw::task_t<void> source_preserved () { return _source_preserved.task (); }
    fw::task_t<void> target_write_done () { return _target_write_done.task (); }
    bool target_write_conflicted () const { return _target_conflicted.load (); }

    std::shared_ptr<fw::location_store_t> source_store;
    std::shared_ptr<fw::location_store_t> target_store;

  private:
    class wrapper_t final : public fw::location_store_t
    {
      public:
        wrapper_t (preserve_first_pair_t &parent, bool is_source) :
            _parent (parent), _is_source (is_source)
        {
        }

        fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
        {
            return _parent._inner->read (std::move (key));
        }

        fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
        {
            return _parent._inner->scan (std::move (request));
        }

        fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
        {
            bool is_aborted = false;
            bool is_cleared_after_hold = false;
            bool is_committed = false;
            for (const auto &mutation : request.mutations) {
                const auto *put = std::get_if<fw::store_put_t> (&mutation);
                if (!put || put->key.value != _parent._actor_row.value)
                    continue;
                const auto phase = contract_relocation_phase (put->bytes);
                if (phase == "aborted")
                    is_aborted = true;
                if (!phase && _parent._held_once.load (std::memory_order_acquire))
                    is_cleared_after_hold = true;
                if (phase == "committed")
                    is_committed = true;
            }
            if (!_is_source && is_committed && !_parent._held_once.exchange (true)) {
                _parent._target_held.complete (fw::result_t<void>::success ());
                co_await _parent._release_target.task ();
                auto result = co_await _parent._inner->write (std::move (request));
                _parent._target_conflicted.store (
                  std::holds_alternative<fw::store_write_conflict_t> (result));
                _parent._target_write_done.complete (fw::result_t<void>::success ());
                co_return result;
            }
            auto result = co_await _parent._inner->write (std::move (request));
            if (_is_source && (is_aborted || is_cleared_after_hold)
                && std::holds_alternative<fw::store_write_applied_t> (result)) {
                _parent._source_preserved.complete (fw::result_t<void>::success ());
            }
            co_return result;
        }

      private:
        preserve_first_pair_t &_parent;
        bool _is_source;
    };

    std::shared_ptr<fw::location_store_t> _inner;
    fw::store_key_t _actor_row;
    std::atomic<bool> _held_once{false};
    std::atomic<bool> _target_conflicted{false};
    fw::task_completion_source_t<void> _target_held;
    fw::task_completion_source_t<void> _release_target;
    fw::task_completion_source_t<void> _source_preserved;
    fw::task_completion_source_t<void> _target_write_done;
};

TEST (ActorMaintenanceJoinSettlementContracts,
      DeferredJoinDeliversFailureWhenSourcePreservesOwnership)
{
    auto evidence = std::make_shared<observations_t> ();
    evidence->join_timeout = 700ms;
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    preserve_first_pair_t pair (shared);
    struct release_guard_t
    {
        preserve_first_pair_t &p;
        ~release_guard_t () { p.release_target_commit (); }
    };

    host_t source, target;
    release_callbacks_t release{*evidence};
    release_guard_t release_target{pair};
    start_cross_node_join_pair (source, target, evidence, pair.source_store, pair.target_store);

    ASSERT_TRUE (contract_wait_task (pair.target_commit_held (), 10s));
    // Verify on_join_completed fires strictly before buffered work resumes.
    std::atomic<std::size_t> probe_count_at_completion{999};
    evidence->join_completion_view = [&] () -> fw::task_t<void> {
        std::lock_guard lock (evidence->mutex);
        probe_count_at_completion.store (evidence->intake_probe_values.size (),
                                         std::memory_order_release);
        co_return;
    };
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto buffered_probe = source_services.get_required<fw::actor_client_t> ()
                            .request (fw::actor_id_t (actor_id), probe_t{42})
                            .timeout (5s)
                            .async<probe_t> ();

    ASSERT_TRUE (contract_wait_task (pair.source_preserved (), 10s));
    pair.release_target_commit ();

    {
        std::unique_lock lock (evidence->mutex);
        const bool got_completion =
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); });
        if (got_completion) {
            lock.unlock ();
            std::this_thread::sleep_for (200ms);
            lock.lock ();
        }
        ASSERT_TRUE (got_completion);
        EXPECT_EQ (evidence->completions.size (), 1u);
        EXPECT_EQ (evidence->completion_owners[0], first_rid);
        const auto *fail = std::get_if<fw::actor_join_failed_t> (&evidence->completions[0]);
        ASSERT_NE (fail, nullptr);
        EXPECT_EQ (fail->error_kind, fw::framework_error_kind_t::deadline_exceeded);
    }
    EXPECT_TRUE (pair.target_write_conflicted ());

    auto probe = buffered_probe.result ();
    ASSERT_TRUE (probe) << "err_kind=" << static_cast<int> (probe.error_kind ())
                        << " err=" << (probe.error () ? probe.error ()->what () : "");
    EXPECT_EQ (probe.value ().value, 42);
    EXPECT_EQ (probe_count_at_completion.load (std::memory_order_acquire), 0u);
    {
        std::lock_guard lock (evidence->mutex);
        EXPECT_EQ (evidence->intake_probe_values, (std::vector<int>{42}));
    }
}

class hold_commit_store_t final : public fw::location_store_t
{
  public:
    explicit hold_commit_store_t (std::shared_ptr<fw::location_store_t> inner) :
        _inner (std::move (inner)), _actor_row (contract_actor_store_key ())
    {
    }

    void release () { _release.complete (fw::result_t<void>::success ()); }
    fw::task_t<void> held () { return _held.task (); }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        co_return co_await _inner->read (std::move (key));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        co_return co_await _inner->scan (std::move (request));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        bool is_commit = false;
        for (const auto &mutation : request.mutations) {
            const auto *put = std::get_if<fw::store_put_t> (&mutation);
            if (!put || put->key.value != _actor_row.value)
                continue;
            if (contract_relocation_phase (put->bytes) == "committed")
                is_commit = true;
        }
        if (is_commit && !_held_once.exchange (true)) {
            _held.complete (fw::result_t<void>::success ());
            co_await _release.task ();
        }
        co_return co_await _inner->write (std::move (request));
    }

  private:
    std::shared_ptr<fw::location_store_t> _inner;
    fw::store_key_t _actor_row;
    std::atomic<bool> _held_once{false};
    fw::task_completion_source_t<void> _held;
    fw::task_completion_source_t<void> _release;
};

struct spot_context_test_access_t final : fw::spot_context_t
{
    using fw::spot_context_t::leave_actor_erased;
};

TEST (ActorMaintenanceJoinSettlementContracts, HostRelocationRejectsCreateAndJoinWhileRelocating)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto target_store = std::make_shared<hold_commit_store_t> (shared);
    struct release_guard_t
    {
        hold_commit_store_t &s;
        ~release_guard_t () { s.release (); }
    };
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source, target;
    release_callbacks_t release{*evidence};
    release_guard_t release_commit{*target_store};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, false,
               entry_kind_t::member, 1);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    configure (target, evidence, second_rid, target_store, relocations, default_follow_duration, 0,
               false, entry_kind_t::member, 10);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_task (target_store->held (), 10s));

    const auto status = source_services.get_required<fw::framework_runtime_t> ().status ();
    ASSERT_EQ (status.state, fw::framework_runtime_state_t::relocating);

    const auto &registrations =
      fw::detail::mesh_node_runtime_t::registrations (source.app.advanced ().zlink ());
    ASSERT_FALSE (registrations.empty ());
    fw::detail::spot_node_runtime_t source_spots (registrations.front ()->spot_state);

    // Local Spot creation directly on the Relocating node must fail with Unavailable.
    auto local_spot_create =
      source_spots
        .get_or_create_spot_async (room_type, fw::spot_id_t ("relocating-create-spot"),
                                   zlink::message_t{})
        .result ();
    ASSERT_FALSE (local_spot_create);
    EXPECT_EQ (local_spot_create.error_kind (), fw::framework_error_kind_t::unavailable);

    // Cluster-wide Spot placement must never select the Relocating source node.
    auto placed_spot = source_services.get_required<fw::spot_manager_t> ()
                         .get_or_create (fw::spot_id_t ("relocating-placed-spot"), room_type)
                         .timeout (wait_budget)
                         .async ()
                         .result ();
    ASSERT_TRUE (placed_spot) << (placed_spot.error () ? placed_spot.error ()->what () : "");
    EXPECT_NE (placed_spot.value ().spot.node_rid ().value (), first_rid);
    auto &gateway = source_services.get_required<fw::detail::actor_gateway_runtime_t> ();
    auto actor_ctx = gateway.actor_context (actor_ref);
    auto entry_join = source_spots
                        .join_actor_to_entry_spot_erased (
                          actor_ref, fw::node_rid_t::from_string (first_rid), zlink::message_t{},
                          std::nullopt, gateway.actor_context (actor_ref))
                        .result ();
    ASSERT_FALSE (entry_join);
    EXPECT_EQ (entry_join.error_kind (), fw::framework_error_kind_t::unavailable);
    auto remote_join =
      source_spots
        .join_remote_actor_to_spot_erased (actor_ref, fw::spot_id_t (local_spot),
                                           zlink::message_t{}, gateway.actor_context (actor_ref))
        .result ();
    ASSERT_FALSE (remote_join);
    EXPECT_EQ (remote_join.error_kind (), fw::framework_error_kind_t::unavailable);

    auto local_join =
      source_spots
        .join_actor_to_spot_erased (actor_ref, fw::spot_id_t (local_spot), zlink::message_t{},
                                    std::nullopt, gateway.actor_context (actor_ref), 0, 0)
        .result ();
    ASSERT_FALSE (local_join);
    EXPECT_EQ (local_join.error_kind (), fw::framework_error_kind_t::unavailable);

    auto admission =
      source_spots
        .admit_remote_actor_to_spot ("relocating-admission", actor_ref, fw::spot_id_t (local_spot),
                                     fw::spot_id_t (local_spot), zlink::message_t{})
        .result ();
    ASSERT_FALSE (admission);
    EXPECT_EQ (admission.error_kind (), fw::framework_error_kind_t::unavailable);

    // leave_actor must reject with Unavailable without altering membership or calling on_leave_actor.
    const auto leave_before = [&] {
        std::lock_guard lock (evidence->mutex);
        return std::pair{evidence->entry_left, evidence->leave_entered};
    }();
    auto source_state = registrations.front ()->spot_state;
    std::shared_ptr<fw::detail::spot_context_state_t> actor_spot_state;
    source_state->lane
      .run ([&] {
          for (const auto &[id, ctx] : source_state->spot_contexts_by_id) {
              const auto ctx_state = fw::detail::spot_context_access_t::state (ctx);
              if (ctx_state && ctx_state->is_entry_spot ()) {
                  actor_spot_state = ctx_state;
                  break;
              }
          }
      })
      .get ();
    ASSERT_NE (actor_spot_state, nullptr);
    auto leave_result = spot_context_test_access_t::leave_actor_erased (
                          actor_spot_state, actor_ref, std::type_index (typeid (void)), nullptr, {})
                          .result ();
    ASSERT_FALSE (leave_result);
    EXPECT_EQ (leave_result.error_kind (), fw::framework_error_kind_t::unavailable);
    {
        std::lock_guard lock (evidence->mutex);
        EXPECT_EQ (evidence->entry_left, leave_before.first);
        EXPECT_EQ (evidence->leave_entered, leave_before.second);
    }

    target_store->release ();
    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      AdmissionReopensWhenRelocatingTransitionFailsAndClosesWithShuttingDownOnDrain)
{
    struct fail_relocating_store_t final : public fw::location_store_t
    {
        std::shared_ptr<fw::location_store_t> inner;
        std::atomic<bool> fail_descriptors{false};

        explicit fail_relocating_store_t (std::shared_ptr<fw::location_store_t> s) :
            inner (std::move (s))
        {
        }
        fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
        {
            co_return co_await inner->read (std::move (key));
        }
        fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
        {
            co_return co_await inner->scan (std::move (request));
        }
        fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
        {
            if (fail_descriptors.load (std::memory_order_acquire)) {
                throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                 "descriptor store unavailable");
            }
            co_return co_await inner->write (std::move (request));
        }
    };

    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto source_store = std::make_shared<fail_relocating_store_t> (shared);
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, source_store, relocations, default_follow_duration, 0,
               false, entry_kind_t::member, 1);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    source_store->fail_descriptors.store (true, std::memory_order_release);
    auto blocked =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 5s})
        .result ();
    ASSERT_TRUE (blocked);
    EXPECT_EQ (blocked.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (source_services.get_required<fw::framework_runtime_t> ().status ().state,
               fw::framework_runtime_state_t::serving);
    source_store->fail_descriptors.store (false, std::memory_order_release);

    // Admission must be open again while Serving.
    auto spot_after_rollback =
      source_services.get_required<fw::spot_manager_t> ()
        .get_or_create (fw::spot_id_t ("spot-after-serving-rollback"), room_type)
        .timeout (wait_budget)
        .async ()
        .result ();
    ASSERT_TRUE (spot_after_rollback)
      << (spot_after_rollback.error () ? spot_after_rollback.error ()->what () : "");

    // Draining must reject with ShuttingDown.
    const auto &registrations =
      fw::detail::mesh_node_runtime_t::registrations (source.app.advanced ().zlink ());
    ASSERT_FALSE (registrations.empty ());
    fw::detail::spot_node_runtime_t source_spots (registrations.front ()->spot_state);
    auto &gateway = source_services.get_required<fw::detail::actor_gateway_runtime_t> ();
    auto actor_ctx = gateway.actor_context (actor_ref);
    auto stopped = source.app.shutdown (5s).result ();
    ASSERT_TRUE (stopped);

    auto remote_join =
      source_spots
        .join_remote_actor_to_spot_erased (actor_ref, fw::spot_id_t ("spot-after-serving-rollback"),
                                           zlink::message_t{}, gateway.actor_context (actor_ref))
        .result ();
    ASSERT_FALSE (remote_join);
    EXPECT_EQ (remote_join.error_kind (), fw::framework_error_kind_t::shutting_down);

    auto admission = source_spots
                       .admit_remote_actor_to_spot (
                         "draining-admission", actor_ref, fw::spot_id_t (local_spot),
                         fw::spot_id_t ("spot-after-serving-rollback"), zlink::message_t{})
                       .result ();
    ASSERT_FALSE (admission);
    EXPECT_EQ (admission.error_kind (), fw::framework_error_kind_t::shutting_down);

    std::shared_ptr<fw::detail::spot_context_state_t> entry_state;
    registrations.front ()
      ->spot_state->lane
      .run ([&] {
          for (const auto &[id, ctx] : registrations.front ()->spot_state->spot_contexts_by_id) {
              const auto ctx_state = fw::detail::spot_context_access_t::state (ctx);
              if (ctx_state && ctx_state->is_entry_spot ()) {
                  entry_state = ctx_state;
                  break;
              }
          }
      })
      .get ();
    if (entry_state) {
        auto leave_draining =
          spot_context_test_access_t::leave_actor_erased (
            entry_state, actor_ref, std::type_index (typeid (void)), nullptr, {})
            .result ();
        ASSERT_FALSE (leave_draining);
        EXPECT_EQ (leave_draining.error_kind (), fw::framework_error_kind_t::shutting_down);
    }
}

bool contract_wait_until (const std::function<bool ()> &predicate, std::chrono::milliseconds budget)
{
    const auto deadline = std::chrono::steady_clock::now () + budget;
    while (!predicate () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (2ms);
    return predicate ();
}

std::shared_ptr<fw::detail::spot_node_builder_state_t> spot_state_of (host_t &host)
{
    const auto &registrations =
      fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ());
    EXPECT_FALSE (registrations.empty ());
    return registrations.empty () ? nullptr : registrations.front ()->spot_state;
}

void signal_spot_relocation_ready (host_t &host, std::string_view spot_id)
{
    auto services = host.app.advanced ().services ().build_provider ();
    auto client = host.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    ASSERT_TRUE (client.send_to_spot (fw::spot_id_t (spot_id), ready_t{}).async ().result ());
}

TEST (ActorMaintenanceJoinSettlementContracts, HostRelocationWaitsForAdmittedJoinBeforeSnapshotting)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto target_store = std::make_shared<hold_commit_store_t> (shared);
    struct release_guard_t
    {
        hold_commit_store_t &s;
        ~release_guard_t () { s.release (); }
    };

    host_t source, target;
    release_callbacks_t release{*evidence};
    release_guard_t release_commit{*target_store};
    start_cross_node_join_pair (source, target, evidence, shared, target_store);
    ASSERT_TRUE (contract_wait_task (target_store->held (), 10s));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->relocation_admission_sealed.load (std::memory_order_acquire); },
      10s));
    EXPECT_FALSE (reloc_task.await_ready ());

    target_store->release ();
    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);

    {
        std::unique_lock lock (evidence->mutex);
        const bool got_completion =
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); });
        ASSERT_TRUE (got_completion);
        EXPECT_EQ (evidence->completion_owners[0], second_rid);
        EXPECT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]));
    }

    auto target_services = target.app.advanced ().services ().build_provider ();
    auto probe = target_services.get_required<fw::actor_client_t> ()
                   .request (fw::actor_id_t (actor_id), probe_t{99})
                   .timeout (5s)
                   .async<probe_t> ()
                   .result ();
    ASSERT_TRUE (probe);
    EXPECT_EQ (probe.value ().value, 99);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      IncomingRemoteJoinBeforeClaimRegistrationIsRejectedWhenRelocationSeals)
{
    auto evidence = std::make_shared<observations_t> ();
    evidence->hold_join_admission = true;
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source, target;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    ASSERT_EQ (
      std::get<fw::actor_create_created_t> (actor_created.value ()).actor.node_rid ().value (),
      first_rid);

    configure (target, evidence, second_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 1);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    ASSERT_TRUE (set_published_placement_weight (source_services, 0, &target_services));
    auto spot_created = target_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (local_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    ASSERT_EQ (spot_created.value ().spot.node_rid ().value (), second_rid);
    ASSERT_TRUE (set_published_placement_weight (source_services, 10, &target_services));

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{local_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_TRUE (contract_wait_task (evidence->join_admission_entered.task (), 10s));

    const auto target_state = spot_state_of (target);
    ASSERT_NE (target_state, nullptr);
    auto reloc_task =
      target.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    const bool sealed = contract_wait_until (
      [&] {
          return target_state->relocation_admission_sealed.load (std::memory_order_acquire)
                 || target_services.get_required<fw::framework_runtime_t> ().status ().state
                      == fw::framework_runtime_state_t::relocating
                 || reloc_task.await_ready ();
      },
      10s);
    ASSERT_TRUE (sealed);
    if (reloc_task.await_ready ()) {
        const auto early = reloc_task.result ();
        FAIL () << "reloc finished early: outcome="
                << (early ? static_cast<int> (early.value ().outcome) : -1)
                << " reason=" << (early ? static_cast<int> (early.value ().reason) : -1);
    }

    evidence->release_join_admission.complete (fw::result_t<void>::success ());
    {
        std::unique_lock lock (evidence->mutex);
        const bool got_completion =
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); });
        ASSERT_TRUE (got_completion);
        const auto *failed = std::get_if<fw::actor_join_failed_t> (&evidence->completions[0]);
        ASSERT_NE (failed, nullptr);
        EXPECT_EQ (failed->error_kind, fw::framework_error_kind_t::unavailable);
        EXPECT_EQ (evidence->completion_owners[0], first_rid);
    }

    ASSERT_TRUE (contract_wait_until (
      [&] {
          return target.app.runtime_state () == fw::framework_runtime_state_t::relocating
                 || reloc_task.await_ready ();
      },
      10s));
    if (target.app.runtime_state () == fw::framework_runtime_state_t::relocating)
        signal_spot_relocation_ready (target, local_spot);
    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);

    auto probe = source_services.get_required<fw::actor_client_t> ()
                   .request (fw::actor_id_t (actor_id), probe_t{77})
                   .timeout (5s)
                   .async<probe_t> ()
                   .result ();
    ASSERT_TRUE (probe) << (probe.error () ? probe.error ()->what () : "");
    EXPECT_EQ (probe.value ().value, 77);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      IncomingRemoteJoinAfterClaimRegistrationCompletesBeforeInventorySnapshot)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto target_store = std::make_shared<hold_commit_store_t> (shared);
    struct release_guard_t
    {
        hold_commit_store_t &s;
        ~release_guard_t () { s.release (); }
    };
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source, target;
    release_callbacks_t release{*evidence};
    release_guard_t release_commit{*target_store};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    ASSERT_EQ (
      std::get<fw::actor_create_created_t> (actor_created.value ()).actor.node_rid ().value (),
      first_rid);

    configure (target, evidence, second_rid, target_store, relocations, default_follow_duration, 0,
               true, entry_kind_t::member, 1);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    ASSERT_TRUE (set_published_placement_weight (source_services, 0, &target_services));
    auto spot_created = target_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (local_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    ASSERT_EQ (spot_created.value ().spot.node_rid ().value (), second_rid);
    ASSERT_TRUE (set_published_placement_weight (source_services, 10, &target_services));

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{local_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_TRUE (contract_wait_task (target_store->held (), 10s));

    const auto target_state = spot_state_of (target);
    ASSERT_NE (target_state, nullptr);
    auto reloc_task =
      target.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_until (
      [&] { return target_state->relocation_admission_sealed.load (std::memory_order_acquire); },
      10s));
    EXPECT_FALSE (reloc_task.await_ready ());
    EXPECT_EQ (target_services.get_required<fw::framework_runtime_t> ().status ().state,
               fw::framework_runtime_state_t::serving);

    target_store->release ();
    ASSERT_TRUE (contract_wait_until (
      [&] {
          return target.app.runtime_state () == fw::framework_runtime_state_t::relocating
                 || reloc_task.await_ready ();
      },
      10s));
    if (target.app.runtime_state () == fw::framework_runtime_state_t::relocating)
        signal_spot_relocation_ready (target, local_spot);
    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);

    // Target must have no active instance for the actor; source must own it at gen >= 3.
    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    const std::size_t target_instances =
      target_state->lane.run ([&] { return target_state->actor_instances.size (); }).get ();
    const std::size_t source_instances =
      source_state->lane.run ([&] { return source_state->actor_instances.size (); }).get ();
    EXPECT_EQ (target_instances, 0u);
    EXPECT_EQ (source_instances, 1u);

    // Aggregate commit makes the new owner authoritative immediately; verify the
    // logical authority view right away, then wait for raw participant row
    // normalization to clear the committed aggregate marker.
    const auto authority_read = source_services.get_required<fw::location_repository_t> ()
                                  .read_authority (fw::runtime::actor_authority_key (actor_id))
                                  .result ();
    ASSERT_TRUE (authority_read);
    const auto *authority = std::get_if<fw::authority_snapshot_t> (&authority_read.value ());
    ASSERT_NE (authority, nullptr);
    EXPECT_EQ (authority->allocation.target.node_rid.value (), first_rid);
    EXPECT_GE (authority->authority_owner_generation, 3u);

    nlohmann::json doc;
    ASSERT_TRUE (contract_wait_until (
      [&] {
          const auto store_row = shared->read (contract_actor_store_key ()).result ();
          if (!store_row || !std::holds_alternative<fw::store_found_t> (store_row.value ()))
              return false;
          doc =
            nlohmann::json::parse (std::get<fw::store_found_t> (store_row.value ()).value.bytes);
          return (!doc.contains ("aggregate") || doc["aggregate"].is_null ())
                 && doc["allocation"]["descriptor"]["routingIdHex"].get<std::string> ()
                      == zlink::routing_id_t::from (first_rid).to_hex ()
                 && std::stoull (doc["authorityOwnerGeneration"].get<std::string> ()) >= 3u;
      },
      5s))
      << doc.dump ();
    EXPECT_EQ (doc["allocation"]["descriptor"]["routingIdHex"].get<std::string> (),
               zlink::routing_id_t::from (first_rid).to_hex ());
    EXPECT_GE (std::stoull (doc["authorityOwnerGeneration"].get<std::string> ()), 3u);

    // Wait briefly for route refresh from the relocated target back to source.
    auto &client = source_services.get_required<fw::actor_client_t> ();
    fw::result_t<probe_t> probe =
      fw::result_t<probe_t>::failure (fw::framework_error_kind_t::unavailable, "pending");
    const auto probe_deadline = std::chrono::steady_clock::now () + 5s;
    while (std::chrono::steady_clock::now () < probe_deadline) {
        probe = client.request (fw::actor_id_t (actor_id), probe_t{88})
                  .timeout (2s)
                  .async<probe_t> ()
                  .result ();
        if (probe)
            break;
        std::this_thread::sleep_for (10ms);
    }
    ASSERT_TRUE (probe) << (probe.error () ? probe.error ()->what () : "");
    EXPECT_EQ (probe.value ().value, 88);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      HostRelocationWaitsForFinishingIncomingJoinTargetBeforePostSealPreflight)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto target_store = std::make_shared<hold_commit_store_t> (shared);
    struct release_guard_t
    {
        hold_commit_store_t &s;
        ~release_guard_t () { s.release (); }
    };
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source, target;
    release_callbacks_t release{*evidence};
    release_guard_t release_commit{*target_store};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);

    configure (target, evidence, second_rid, target_store, relocations, default_follow_duration, 0,
               true, entry_kind_t::member, 1);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    ASSERT_TRUE (set_published_placement_weight (source_services, 0, &target_services));
    auto spot_created = target_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (local_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    ASSERT_TRUE (set_published_placement_weight (source_services, 10, &target_services));

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{local_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_TRUE (contract_wait_task (target_store->held (), 10s));

    const auto target_state = spot_state_of (target);
    ASSERT_NE (target_state, nullptr);
    const auto target_native = fw::detail::spot_node_runtime_t (target_state).native_node ();
    ASSERT_NE (target_native, nullptr);
    const auto spot_object =
      target_native->objects ().find (fw::runtime::stateful::object_kind_t::user_spot, local_spot);
    ASSERT_TRUE (spot_object);

    auto waiting_for_finishing_target = std::make_shared<fw::task_completion_source_t<void>> ();
    fw::runtime::host::public_host_runtime_test_access_t::observe_finishing_relocation_target_wait (
      *target_native, [waiting_for_finishing_target] {
          waiting_for_finishing_target->complete (fw::result_t<void>::success ());
      });
    struct wait_observer_guard_t
    {
        fw::runtime::host::mesh_node_t *native;
        ~wait_observer_guard_t ()
        {
            if (native)
                fw::runtime::host::public_host_runtime_test_access_t::
                  observe_finishing_relocation_target_wait (*native, {});
        }
    } wait_observer_guard{target_native.get ()};

    auto reloc_task =
      target.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_until (
      [&] { return target_state->relocation_admission_sealed.load (std::memory_order_acquire); },
      10s));

    // Simulate a committed incoming target attempt whose terminal has not yet
    // completed when inventory quiescence returns.
    auto [finishing_terminal, unused_delivery] =
      fw::runtime::host::public_host_runtime_test_access_t::track_previous_target (
        *target_native, *spot_object, false);
    (void) unused_delivery;
    struct terminal_guard_t
    {
        std::shared_ptr<fw::task_completion_source_t<void>> terminal;
        ~terminal_guard_t ()
        {
            if (terminal)
                terminal->complete (fw::result_t<void>::success ());
        }
    } guard{finishing_terminal};

    target_store->release ();
    const bool waiting_observed = contract_wait_until (
      [&] {
          return waiting_for_finishing_target->task ().await_ready ()
                 || target.app.runtime_state () == fw::framework_runtime_state_t::relocating
                 || reloc_task.await_ready ();
      },
      10s);
    ASSERT_TRUE (waiting_observed);
    ASSERT_TRUE (waiting_for_finishing_target->task ().await_ready ())
      << "post-seal preflight bypassed waiting for finishing incoming target";
    EXPECT_NE (target.app.runtime_state (), fw::framework_runtime_state_t::relocating);
    EXPECT_FALSE (reloc_task.await_ready ())
      << "post-seal preflight must wait for finishing incoming target instead of returning "
         "operation_in_progress";

    finishing_terminal->complete (fw::result_t<void>::success ());
    guard.terminal.reset ();

    ASSERT_TRUE (contract_wait_until (
      [&] {
          return target.app.runtime_state () == fw::framework_runtime_state_t::relocating
                 || reloc_task.await_ready ();
      },
      10s));
    if (target.app.runtime_state () == fw::framework_runtime_state_t::relocating)
        signal_spot_relocation_ready (target, local_spot);
    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);

    // Aggregate commit makes the new owner authoritative immediately; verify the
    // logical authority view right away, then wait for raw participant row
    // normalization to clear the committed aggregate marker.
    const auto authority_read = source_services.get_required<fw::location_repository_t> ()
                                  .read_authority (fw::runtime::actor_authority_key (actor_id))
                                  .result ();
    ASSERT_TRUE (authority_read);
    const auto *authority = std::get_if<fw::authority_snapshot_t> (&authority_read.value ());
    ASSERT_NE (authority, nullptr);
    EXPECT_EQ (authority->allocation.target.node_rid.value (), first_rid);
    EXPECT_GE (authority->authority_owner_generation, 3u);

    nlohmann::json doc;
    ASSERT_TRUE (contract_wait_until (
      [&] {
          const auto store_row = shared->read (contract_actor_store_key ()).result ();
          if (!store_row || !std::holds_alternative<fw::store_found_t> (store_row.value ()))
              return false;
          doc =
            nlohmann::json::parse (std::get<fw::store_found_t> (store_row.value ()).value.bytes);
          return (!doc.contains ("aggregate") || doc["aggregate"].is_null ())
                 && doc["allocation"]["descriptor"]["routingIdHex"].get<std::string> ()
                      == zlink::routing_id_t::from (first_rid).to_hex ()
                 && std::stoull (doc["authorityOwnerGeneration"].get<std::string> ()) >= 3u;
      },
      5s))
      << doc.dump ();
    EXPECT_EQ (doc["allocation"]["descriptor"]["routingIdHex"].get<std::string> (),
               zlink::routing_id_t::from (first_rid).to_hex ());
    EXPECT_GE (std::stoull (doc["authorityOwnerGeneration"].get<std::string> ()), 3u);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      HostRelocationDeadlineReopensAdmissionWhileLeaveCallbackIsInFlight)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source, target;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 1);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (previous_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");

    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    configure (target, evidence, second_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{previous_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]));
    }

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    std::shared_ptr<fw::detail::spot_context_state_t> room_state;
    source_state->lane
      .run ([&] {
          const auto found = source_state->spot_contexts_by_id.find (fw::spot_id_t (previous_spot));
          if (found != source_state->spot_contexts_by_id.end ())
              room_state = fw::detail::spot_context_access_t::state (found->second);
      })
      .get ();
    ASSERT_NE (room_state, nullptr);

    auto &gateway = source_services.get_required<fw::detail::actor_gateway_runtime_t> ();
    auto actor_ctx = gateway.actor_context (actor_ref);
    auto leave_task = spot_context_test_access_t::leave_actor_erased (
      room_state, actor_ref, std::type_index (typeid (actor_t)), nullptr, {});
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return evidence->leave_entered; }));
    }

    const auto blocked =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 300ms})
        .result ();
    ASSERT_TRUE (blocked);
    EXPECT_EQ (blocked.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (blocked.value ().reason, fw::relocation_reason_t::deadline_exceeded);
    EXPECT_EQ (source_services.get_required<fw::framework_runtime_t> ().status ().state,
               fw::framework_runtime_state_t::serving);

    // Admission must be reopened on source while the held leave callback is still running.
    fw::detail::spot_node_runtime_t source_spots (source_state);
    auto spot_after_deadline =
      source_spots
        .get_or_create_spot_async (room_type, fw::spot_id_t ("spot-after-leave-deadline"),
                                   zlink::message_t{})
        .result ();
    ASSERT_TRUE (spot_after_deadline)
      << (spot_after_deadline.error () ? spot_after_deadline.error ()->what () : "");

    evidence->release_leave.complete (fw::result_t<void>::success ());
    const auto left = leave_task.result ();
    ASSERT_TRUE (left) << (left.error () ? left.error ()->what () : "");
}

TEST (ActorMaintenanceJoinSettlementContracts,
      ConcurrentRelocationSealAttemptPreservesActiveAdmissionSeal)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, false,
               entry_kind_t::member, 1);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    fw::detail::spot_node_runtime_t source_spots (source_state);
    auto source_native = source_spots.native_node ();
    ASSERT_NE (source_native, nullptr);

    const auto deadline = std::chrono::steady_clock::now () + 10s;
    const auto first_units = source_spots.begin_relocation_units (deadline).result ();
    ASSERT_TRUE (first_units) << (first_units.error () ? first_units.error ()->what () : "");
    struct seal_guard_t
    {
        fw::detail::spot_node_runtime_t &spots;
        bool active = true;
        ~seal_guard_t ()
        {
            if (active)
                (void) spots.end_relocation_units ().result ();
        }
    } guard{source_spots};

    const auto second_units = source_spots.begin_relocation_units (deadline).result ();
    ASSERT_FALSE (second_units);
    EXPECT_EQ (second_units.error_kind (), fw::framework_error_kind_t::unavailable);

    // Active spot and native seals must both remain enforced after the rejected attempt.
    auto spot_create =
      source_spots
        .get_or_create_spot_async (room_type, fw::spot_id_t ("sealed-spot"), zlink::message_t{})
        .result ();
    ASSERT_FALSE (spot_create);
    EXPECT_EQ (spot_create.error_kind (), fw::framework_error_kind_t::unavailable);

    auto admission =
      source_spots
        .admit_remote_actor_to_spot ("sealed-admission", actor_ref, fw::spot_id_t (local_spot),
                                     fw::spot_id_t (local_spot), zlink::message_t{})
        .result ();
    ASSERT_FALSE (admission);
    EXPECT_EQ (admission.error_kind (), fw::framework_error_kind_t::unavailable);

    const auto native_inventory =
      source_native->objects ().try_begin_maintenance_inventory (true, deadline).result ();
    ASSERT_TRUE (native_inventory);
    EXPECT_FALSE (native_inventory.value ().has_value ());

    guard.active = false;
    ASSERT_TRUE (source_spots.end_relocation_units ().result ());

    auto spot_after_release =
      source_spots
        .get_or_create_spot_async (room_type, fw::spot_id_t ("reopened-spot"), zlink::message_t{})
        .result ();
    ASSERT_TRUE (spot_after_release)
      << (spot_after_release.error () ? spot_after_release.error ()->what () : "");
}

TEST (ActorMaintenanceJoinSettlementContracts,
      HostRelocationKeepsAdmissionOpenWhileWaitingForTarget)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto source_store = std::make_shared<preflight_store_t> (shared);
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source, target;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, source_store, relocations, default_follow_duration, 0,
               true, entry_kind_t::member, 1);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    fw::detail::spot_node_runtime_t source_spots (source_state);
    source_store->watch_relocation_scan (&source_state->relocation_admission_sealed, false);

    // No target exists yet; Relocate must wait with admission open.
    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_task (source_store->mesh_scan_completed (), 10s));
    EXPECT_FALSE (reloc_task.await_ready ());
    EXPECT_FALSE (source_state->relocation_admission_sealed.load (std::memory_order_acquire));
    EXPECT_EQ (source_services.get_required<fw::framework_runtime_t> ().status ().state,
               fw::framework_runtime_state_t::serving);

    const fw::spot_id_t waiting_spot ("spot-while-waiting");
    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (waiting_spot, room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{"spot-while-waiting"})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]));
    }

    std::shared_ptr<fw::detail::spot_context_state_t> room_state;
    source_state->lane
      .run ([&] {
          const auto found =
            source_state->spot_contexts_by_id.find (fw::spot_id_t ("spot-while-waiting"));
          if (found != source_state->spot_contexts_by_id.end ())
              room_state = fw::detail::spot_context_access_t::state (found->second);
      })
      .get ();
    ASSERT_NE (room_state, nullptr);
    auto &gateway = source_services.get_required<fw::detail::actor_gateway_runtime_t> ();
    auto actor_ctx = gateway.actor_context (actor_ref);
    auto left = spot_context_test_access_t::leave_actor_erased (
                  room_state, actor_ref, std::type_index (typeid (actor_t)), nullptr, {})
                  .result ();
    ASSERT_TRUE (left) << (left.error () ? left.error ()->what () : "");

    configure (target, evidence, second_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    target.start ();
    ASSERT_TRUE (ready (target));

    ASSERT_TRUE (contract_wait_until (
      [&] {
          return source.app.runtime_state () == fw::framework_runtime_state_t::relocating
                 || reloc_task.await_ready ();
      },
      10s));
    if (source.app.runtime_state () == fw::framework_runtime_state_t::relocating)
        signal_spot_relocation_ready (source, "spot-while-waiting");
    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);

    auto target_services = target.app.advanced ().services ().build_provider ();
    auto probe = target_services.get_required<fw::actor_client_t> ()
                   .request (fw::actor_id_t (actor_id), probe_t{55})
                   .timeout (5s)
                   .async<probe_t> ()
                   .result ();
    ASSERT_TRUE (probe) << (probe.error () ? probe.error ()->what () : "");
    EXPECT_EQ (probe.value ().value, 55);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      HostRelocationWaitsForTargetWhileInFlightOperationExists)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto source_store = std::make_shared<preflight_store_t> (shared);
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto gate = std::make_shared<spot_create_gate_t> ();
    gate->hold_next.store (true, std::memory_order_release);

    host_t source;
    struct gate_release_t
    {
        std::shared_ptr<spot_create_gate_t> g;
        ~gate_release_t () { g->release.complete (fw::result_t<void>::success ()); }
    } gate_release{gate};
    release_callbacks_t release{*evidence};
    configure_holding_host (source, evidence, gate, first_rid, source_store, relocations, 1);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);

    // Zero existing units, but an in-flight Spot on_create keeps relocation waiting for a target.
    auto create_task = source_services.get_required<fw::spot_manager_t> ()
                         .get_or_create (fw::spot_id_t ("inflight-create-spot"), holding_room_type)
                         .timeout (wait_budget)
                         .async ();
    ASSERT_TRUE (contract_wait_task (gate->entered.task (), 10s));

    source_store->watch_relocation_scan (&source_state->relocation_admission_sealed, false);
    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_task (source_store->mesh_scan_completed (), 10s));
    EXPECT_FALSE (reloc_task.await_ready ());
    EXPECT_FALSE (source_state->relocation_admission_sealed.load (std::memory_order_acquire));
    EXPECT_EQ (source_services.get_required<fw::framework_runtime_t> ().status ().state,
               fw::framework_runtime_state_t::serving);

    gate->release.complete (fw::result_t<void>::success ());
    auto created = create_task.result ();
    ASSERT_TRUE (created) << (created.error () ? created.error ()->what () : "");
    ASSERT_TRUE (
      source_services.get_required<fw::spot_manager_t> ().close (created.value ().spot).result ());

    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      HostRelocationReopensAdmissionWhenTargetDisappearsBeforeRelocating)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source, target, replacement;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 1);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (previous_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");

    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    configure (target, evidence, second_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{previous_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]));
    }

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    std::shared_ptr<fw::detail::spot_context_state_t> room_state;
    source_state->lane
      .run ([&] {
          const auto found = source_state->spot_contexts_by_id.find (fw::spot_id_t (previous_spot));
          if (found != source_state->spot_contexts_by_id.end ())
              room_state = fw::detail::spot_context_access_t::state (found->second);
      })
      .get ();
    ASSERT_NE (room_state, nullptr);

    auto &gateway = source_services.get_required<fw::detail::actor_gateway_runtime_t> ();
    auto actor_ctx = gateway.actor_context (actor_ref);
    auto leave_task = spot_context_test_access_t::leave_actor_erased (
      room_state, actor_ref, std::type_index (typeid (actor_t)), nullptr, {});
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return evidence->leave_entered; }));
    }

    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->relocation_admission_sealed.load (std::memory_order_acquire); },
      10s));

    // Remove the target before source finishes draining and transitions to Relocating.
    ASSERT_TRUE (target.app.shutdown (5s).result ());
    evidence->release_leave.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (leave_task.result ());

    ASSERT_TRUE (contract_wait_until (
      [&] {
          return !source_state->relocation_admission_sealed.load (std::memory_order_acquire)
                 && source_services.get_required<fw::framework_runtime_t> ().status ().state
                      == fw::framework_runtime_state_t::serving;
      },
      10s));
    EXPECT_FALSE (reloc_task.await_ready ());

    auto reopened_spot = source_services.get_required<fw::spot_manager_t> ()
                           .get_or_create (fw::spot_id_t ("spot-after-target-lost"), room_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (reopened_spot) << (reopened_spot.error () ? reopened_spot.error ()->what () : "");

    configure (replacement, evidence, third_rid, shared, relocations, default_follow_duration, 0,
               true, entry_kind_t::member, 10);
    replacement.start ();
    ASSERT_TRUE (ready (replacement));

    ASSERT_TRUE (contract_wait_until (
      [&] {
          return source.app.runtime_state () == fw::framework_runtime_state_t::relocating
                 || reloc_task.await_ready ();
      },
      10s));
    if (source.app.runtime_state () == fw::framework_runtime_state_t::relocating) {
        signal_spot_relocation_ready (source, previous_spot);
        signal_spot_relocation_ready (source, "spot-after-target-lost");
    }
    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      HostRelocationDrainsAdmittedSpotCreationBeforeInventorySnapshot)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto gate = std::make_shared<spot_create_gate_t> ();
    gate->hold_next.store (true, std::memory_order_release);

    host_t source, target;
    struct gate_release_t
    {
        std::shared_ptr<spot_create_gate_t> g;
        ~gate_release_t () { g->release.complete (fw::result_t<void>::success ()); }
    } gate_release{gate};
    release_callbacks_t release{*evidence};
    configure_holding_host (source, evidence, gate, first_rid, shared, relocations, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    configure_holding_host (target, evidence, nullptr, second_rid, shared, relocations, 0);
    target.start ();
    ASSERT_TRUE (ready (target));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    const auto source_state = spot_state_of (source);
    const auto target_state = spot_state_of (target);
    ASSERT_NE (source_state, nullptr);
    ASSERT_NE (target_state, nullptr);

    const fw::spot_id_t spot_id ("first-admitted-spot");
    auto create_task = source_services.get_required<fw::spot_manager_t> ()
                         .get_or_create (spot_id, holding_room_type)
                         .timeout (wait_budget)
                         .async ();
    ASSERT_TRUE (contract_wait_task (gate->entered.task (), 10s));
    ASSERT_TRUE (set_published_placement_weight (target_services, 10, &source_services));

    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->relocation_admission_sealed.load (std::memory_order_acquire); },
      10s));
    EXPECT_FALSE (reloc_task.await_ready ());

    gate->release.complete (fw::result_t<void>::success ());
    auto created = create_task.result ();
    ASSERT_TRUE (created) << (created.error () ? created.error ()->what () : "");

    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);

    bool on_target = false;
    target_state->lane
      .run ([&] { on_target = target_state->spot_contexts_by_id.contains (std::string (spot_id)); })
      .get ();
    EXPECT_TRUE (on_target);

    auto route = target.app.advanced ().zlink ().route_client (
      target_services.get_required<fw::serializer_registry_t> ());
    auto probe = route.request_to_spot (spot_id, probe_t{77}).async<probe_t> ().result ();
    ASSERT_TRUE (probe) << (probe.error () ? probe.error ()->what () : "");
    EXPECT_EQ (probe.value ().value, 77);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      HostRelocationDeadlineReopensAdmissionWhileSpotCreationIsInFlight)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto gate = std::make_shared<spot_create_gate_t> ();
    gate->hold_next.store (true, std::memory_order_release);

    host_t source, target;
    struct gate_release_t
    {
        std::shared_ptr<spot_create_gate_t> g;
        ~gate_release_t () { g->release.complete (fw::result_t<void>::success ()); }
    } gate_release{gate};
    release_callbacks_t release{*evidence};
    configure_holding_host (source, evidence, gate, first_rid, shared, relocations, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    configure_holding_host (target, evidence, nullptr, second_rid, shared, relocations, 0);
    target.start ();
    ASSERT_TRUE (ready (target));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);

    auto create_task = source_services.get_required<fw::spot_manager_t> ()
                         .get_or_create (fw::spot_id_t ("held-spot"), holding_room_type)
                         .timeout (wait_budget)
                         .async ();
    ASSERT_TRUE (contract_wait_task (gate->entered.task (), 10s));
    ASSERT_TRUE (set_published_placement_weight (target_services, 10, &source_services));

    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 250ms});
    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::deadline_exceeded);
    EXPECT_EQ (source_services.get_required<fw::framework_runtime_t> ().status ().state,
               fw::framework_runtime_state_t::serving);
    EXPECT_FALSE (source_state->relocation_admission_sealed.load (std::memory_order_acquire));

    fw::detail::spot_node_runtime_t source_spots (source_state);
    const fw::spot_id_t reopened_id ("spot-after-creation-deadline");
    auto reopened =
      source_spots.get_or_create_spot_async (room_type, reopened_id, zlink::message_t{}).result ();
    ASSERT_TRUE (reopened) << (reopened.error () ? reopened.error ()->what () : "");

    gate->release.complete (fw::result_t<void>::success ());
    auto created = create_task.result ();
    ASSERT_TRUE (created) << (created.error () ? created.error ()->what () : "");
}

TEST (ActorMaintenanceJoinSettlementContracts,
      HostRelocationRejectsRelocatingWhenPostSealPreflightExceedsDeadline)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto source_store = std::make_shared<preflight_store_t> (shared);
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source, target;
    struct scan_release_t
    {
        std::shared_ptr<preflight_store_t> s;
        ~scan_release_t () { s->release_held_scan (); }
    } scan_release{source_store};
    release_callbacks_t release{*evidence};
    configure_holding_host (source, evidence, nullptr, first_rid, source_store, relocations, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    configure_holding_host (target, evidence, nullptr, second_rid, shared, relocations, 0);
    target.start ();
    ASSERT_TRUE (ready (target));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t ("post-seal-unit"), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    ASSERT_TRUE (set_published_placement_weight (target_services, 10, &source_services));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    source_store->watch_relocation_scan (&source_state->relocation_admission_sealed, true);

    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 300ms});
    ASSERT_TRUE (contract_wait_task (source_store->post_seal_scan_entered (), 10s));

    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::deadline_exceeded);

    source_store->release_held_scan ();
    std::this_thread::sleep_for (150ms);

    EXPECT_EQ (source_store->relocating_descriptor_writes (), 0);
    EXPECT_EQ (source_services.get_required<fw::framework_runtime_t> ().status ().state,
               fw::framework_runtime_state_t::serving);
    EXPECT_FALSE (source_state->relocation_admission_sealed.load (std::memory_order_acquire));

    ASSERT_TRUE (set_published_placement_weight (target_services, 0, &source_services));
    auto reopened = source_services.get_required<fw::spot_manager_t> ()
                      .get_or_create (fw::spot_id_t ("spot-after-post-seal-deadline"), room_type)
                      .timeout (wait_budget)
                      .async ()
                      .result ();
    ASSERT_TRUE (reopened) << (reopened.error () ? reopened.error ()->what () : "");
}

struct handler_hold_t
{
    std::mutex mutex;
    std::condition_variable cv;
    bool entered = false;
    bool released = false;
    ~handler_hold_t () { release (); }
    void enter_and_wait ()
    {
        std::unique_lock lock (mutex);
        entered = true;
        cv.notify_all ();
        cv.wait (lock, [&] { return released; });
    }
    bool wait_entered (std::chrono::milliseconds budget)
    {
        std::unique_lock lock (mutex);
        return cv.wait_for (lock, budget, [&] { return entered; });
    }
    void release ()
    {
        std::lock_guard lock (mutex);
        released = true;
        cv.notify_all ();
    }
};

TEST (ActorMaintenanceJoinSettlementContracts,
      PreAdmittedSameNodeJoinCompletesWhenRelocationSealsDuringHandler)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto hold = std::make_shared<handler_hold_t> ();
    evidence->after_move_deferred = [hold] { hold->enter_and_wait (); };

    host_t source, target;
    struct hold_release_t
    {
        std::shared_ptr<handler_hold_t> h;
        ~hold_release_t () { h->release (); }
    } hold_release{hold};
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    configure (target, evidence, second_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 0);
    target.start ();
    ASSERT_TRUE (ready (target));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (previous_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    ASSERT_TRUE (set_published_placement_weight (target_services, 10, &source_services));

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{previous_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_TRUE (hold->wait_entered (10s));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->relocation_admission_sealed.load (std::memory_order_acquire); },
      10s));

    hold->release ();
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]))
          << "expected Accepted for pre-admitted same-node Join";
    }

    ASSERT_TRUE (contract_wait_until (
      [&] {
          return source.app.runtime_state () == fw::framework_runtime_state_t::relocating
                 || reloc_task.await_ready ();
      },
      10s));
    if (source.app.runtime_state () == fw::framework_runtime_state_t::relocating)
        signal_spot_relocation_ready (source, previous_spot);
    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      PreAdmittedCrossNodeJoinCompletesWhenRelocationSealsDuringHandler)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto hold = std::make_shared<handler_hold_t> ();
    evidence->after_move_deferred = [hold] { hold->enter_and_wait (); };

    host_t source, target;
    struct hold_release_t
    {
        std::shared_ptr<handler_hold_t> h;
        ~hold_release_t () { h->release (); }
    } hold_release{hold};
    release_callbacks_t release{*evidence};
    configure (target, evidence, second_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::none, 10);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    auto spot_created = target_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (local_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");

    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    ASSERT_TRUE (set_published_placement_weight (target_services, 0, &source_services));
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    ASSERT_TRUE (set_published_placement_weight (target_services, 10, &source_services));

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{local_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_TRUE (hold->wait_entered (10s));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->relocation_admission_sealed.load (std::memory_order_acquire); },
      10s));

    hold->release ();
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        EXPECT_EQ (evidence->completion_owners[0], second_rid);
        ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions[0]))
          << "expected Accepted for pre-admitted cross-node Join";
    }

    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      PreAdmittedJoinCompletesWhenShutdownOverlapsDuringHandler)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto hold = std::make_shared<handler_hold_t> ();
    evidence->after_move_deferred = [hold] { hold->enter_and_wait (); };

    host_t source;
    struct hold_release_t
    {
        std::shared_ptr<handler_hold_t> h;
        ~hold_release_t () { h->release (); }
    } hold_release{hold};
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (previous_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{previous_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_TRUE (hold->wait_entered (10s));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    auto shutdown_task = source.app.shutdown (5s);
    ASSERT_TRUE (contract_wait_until ([&] { return source_state->host_draining (); }, 10s));

    hold->release ();
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        const auto &completion = evidence->completions[0];
        std::string detail;
        if (const auto *failed = std::get_if<fw::actor_join_failed_t> (&completion)) {
            detail = "Failed(error_kind=" + std::to_string (static_cast<int> (failed->error_kind))
                     + ", op=" + std::to_string (failed->operation_id_high) + ":"
                     + std::to_string (failed->operation_id_low) + ")";
        } else if (const auto *rejected = std::get_if<fw::actor_join_rejected_t> (&completion)) {
            detail = "Rejected(has_reply=" + std::to_string (rejected->reply.has_value ())
                     + ", op=" + std::to_string (rejected->operation_id_high) + ":"
                     + std::to_string (rejected->operation_id_low) + ")";
        } else {
            detail = "variant_index=" + std::to_string (completion.index ());
        }
        ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (completion))
          << "expected Accepted for pre-admitted Join overlapping Shutdown, got " << detail;
    }
    const auto stopped = shutdown_task.result ();
    ASSERT_TRUE (stopped);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      PreAdmittedJoinCompletesAfterDrainingMarkersPublishedDuringHandler)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto hold = std::make_shared<handler_hold_t> ();
    evidence->after_move_deferred = [hold] { hold->enter_and_wait (); };

    host_t source;
    struct hold_release_t
    {
        std::shared_ptr<handler_hold_t> h;
        ~hold_release_t () { h->release (); }
    } hold_release{hold};
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (previous_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);

    auto sent = source_services.get_required<fw::actor_client_t> ()
                  .send (fw::actor_id_t (actor_id), move_t{previous_spot})
                  .async ()
                  .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_TRUE (hold->wait_entered (10s));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    auto &location_runtime = source_services.get_required<fw::runtime::location_runtime_t> ();
    auto shutdown_task = source.app.shutdown (5s);
    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->host_draining () && location_runtime.draining (); }, 10s));

    hold->release ();
    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        const auto &completion = evidence->completions[0];
        std::string detail;
        if (const auto *failed = std::get_if<fw::actor_join_failed_t> (&completion)) {
            detail = "Failed(error_kind=" + std::to_string (static_cast<int> (failed->error_kind))
                     + ", op=" + std::to_string (failed->operation_id_high) + ":"
                     + std::to_string (failed->operation_id_low) + ")";
        } else if (const auto *rejected = std::get_if<fw::actor_join_rejected_t> (&completion)) {
            detail = "Rejected(has_reply=" + std::to_string (rejected->reply.has_value ())
                     + ", op=" + std::to_string (rejected->operation_id_high) + ":"
                     + std::to_string (rejected->operation_id_low) + ")";
        } else {
            detail = "variant_index=" + std::to_string (completion.index ());
        }
        ASSERT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (completion))
          << "expected Accepted for pre-admitted Join after draining markers, got " << detail;
    }
    const auto stopped = shutdown_task.result ();
    ASSERT_TRUE (stopped);
}

TEST (ActorMaintenanceJoinSettlementContracts, ReservedSpotCreationContinuesAfterAdmissionSeals)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    fw::detail::spot_node_runtime_t source_spots (source_state);
    source_state->lane
      .run (
        [&] { source_state->relocation_admission_sealed.store (true, std::memory_order_release); })
      .get ();

    struct unseal_t
    {
        std::shared_ptr<fw::detail::spot_node_builder_state_t> s;
        ~unseal_t ()
        {
            s->lane
              .run (
                [&] { s->relocation_admission_sealed.store (false, std::memory_order_release); })
              .get ();
        }
    } unseal{source_state};

    // Unreserved direct create_spot_context rejects with Unavailable when sealed.
    auto unreserved =
      fw::detail::spot_node_runtime_test_access_t::create_spot_context (
        source_spots, room_type, fw::spot_id_t ("unreserved-spot"), zlink::message_t{})
        .result ();
    ASSERT_FALSE (unreserved);
    EXPECT_EQ (unreserved.error_kind (), fw::framework_error_kind_t::unavailable);

    // Pre-reserved create_spot_context continues despite sealed admission.
    auto reserved = fw::detail::spot_node_runtime_test_access_t::create_spot_context (
                      source_spots, room_type, fw::spot_id_t ("reserved-spot"), zlink::message_t{},
                      1, {}, {}, 1, {}, nullptr, {}, true)
                      .result ();
    ASSERT_TRUE (reserved) << (reserved.error () ? reserved.error ()->what () : "");
}

TEST (ActorMaintenanceJoinSettlementContracts,
      InTurnLeaveActorCompletesWhenRelocationSealsDuringHandler)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto hold = std::make_shared<handler_hold_t> ();

    host_t source, target;
    struct hold_release_t
    {
        std::shared_ptr<handler_hold_t> h;
        ~hold_release_t () { h->release (); }
    } hold_release{hold};
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));
    configure (target, evidence, second_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 0);
    target.start ();
    ASSERT_TRUE (ready (target));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (target_services.get_required<fw::route_mesh_runtime_t> (), first_rid));

    auto spot_created = source_services.get_required<fw::spot_manager_t> ()
                          .get_or_create (fw::spot_id_t (previous_spot), room_type)
                          .timeout (wait_budget)
                          .async ()
                          .result ();
    ASSERT_TRUE (spot_created) << (spot_created.error () ? spot_created.error ()->what () : "");
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    ASSERT_TRUE (
      move_to (source_services.get_required<fw::actor_client_t> (), *evidence, previous_spot, 1));
    ASSERT_TRUE (set_published_placement_weight (target_services, 10, &source_services));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    std::shared_ptr<fw::detail::spot_context_state_t> room_state;
    source_state->lane
      .run ([&] {
          const auto found = source_state->spot_contexts_by_id.find (fw::spot_id_t (previous_spot));
          if (found != source_state->spot_contexts_by_id.end ())
              room_state = fw::detail::spot_context_access_t::state (found->second);
      })
      .get ();
    ASSERT_NE (room_state, nullptr);

    std::atomic<bool> leave_accepted{false};
    evidence->before_room_probe_reply = [&] () -> fw::task_t<void> {
        auto accepted = co_await spot_context_test_access_t::leave_actor_erased (
          room_state, actor_ref, std::type_index (typeid (actor_t)), nullptr, {});
        leave_accepted.store (!fw::detail::actor_ref_access_t::empty (accepted),
                              std::memory_order_release);
        hold->enter_and_wait ();
        co_return;
    };

    auto probe_task = source_services.get_required<fw::actor_client_t> ()
                        .request (fw::actor_id_t (actor_id), probe_t{64})
                        .timeout (10s)
                        .async<probe_t> ();
    ASSERT_TRUE (hold->wait_entered (10s));
    ASSERT_TRUE (leave_accepted.load (std::memory_order_acquire));

    auto reloc_task =
      source.app.relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = 10s});
    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->relocation_admission_sealed.load (std::memory_order_acquire); },
      10s));
    EXPECT_FALSE (reloc_task.await_ready ());
    EXPECT_NE (source.app.runtime_state (), fw::framework_runtime_state_t::relocating);

    hold->release ();
    const auto probe = probe_task.result ();
    ASSERT_TRUE (probe) << (probe.error () ? probe.error ()->what () : "");

    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return evidence->leave_entered; }));
    }
    EXPECT_NE (source.app.runtime_state (), fw::framework_runtime_state_t::relocating);

    evidence->release_leave.complete (fw::result_t<void>::success ());
    ASSERT_TRUE (contract_wait_until (
      [&] {
          return source.app.runtime_state () == fw::framework_runtime_state_t::relocating
                 || reloc_task.await_ready ();
      },
      10s));
    if (source.app.runtime_state () == fw::framework_runtime_state_t::relocating)
        signal_spot_relocation_ready (source, previous_spot);

    const auto relocated = reloc_task.result ();
    ASSERT_TRUE (relocated);
    EXPECT_EQ (relocated.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (relocated.value ().reason);
    EXPECT_EQ (relocated.value ().reason, fw::relocation_reason_t::none);
}

TEST (ActorMaintenanceJoinSettlementContracts,
      DeferredJoinReportsDeadlineExceededWhenSourcePreservedBeforeJoinDeadline)
{
    auto evidence = std::make_shared<observations_t> ();
    // Long Join deadline so source_preserved happens while stopping and before s->deadline.
    evidence->join_timeout = 10s;
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    preserve_first_pair_t pair (shared);
    struct release_guard_t
    {
        preserve_first_pair_t &p;
        ~release_guard_t () { p.release_target_commit (); }
    };

    host_t source, target;
    release_callbacks_t release{*evidence};
    release_guard_t release_target{pair};
    start_cross_node_join_pair (source, target, evidence, pair.source_store, pair.target_store);
    ASSERT_TRUE (contract_wait_task (pair.target_commit_held (), 10s));

    auto shutdown_task = source.app.shutdown (1s);
    ASSERT_TRUE (contract_wait_task (pair.source_preserved (), 10s));
    pair.release_target_commit ();
    ASSERT_TRUE (contract_wait_task (pair.target_write_done (), 10s));

    {
        std::unique_lock lock (evidence->mutex);
        ASSERT_TRUE (
          evidence->changed.wait_for (lock, 10s, [&] { return !evidence->completions.empty (); }));
        const auto *fail = std::get_if<fw::actor_join_failed_t> (&evidence->completions[0]);
        ASSERT_NE (fail, nullptr);
        EXPECT_EQ (fail->error_kind, fw::framework_error_kind_t::deadline_exceeded);
    }
    EXPECT_TRUE (pair.target_write_conflicted ());
    (void) shutdown_task.result ();
    (void) target.app.shutdown (1s).result ();
}

TEST (ActorMaintenanceJoinSettlementContracts, SourcePreservedResumeRunsWhenHookThrows)
{
    namespace st = fw::runtime::stateful;
    struct noop_store_t final : public st::relocation_store_port_t
    {
        st::relocation_stored_t put (const std::vector<std::uint8_t> &,
                                     std::chrono::hours,
                                     std::chrono::steady_clock::time_point) override
        {
            return {"ref-1", 0};
        }
        std::optional<std::vector<std::uint8_t>> get (const std::string &) override
        {
            return std::nullopt;
        }
        void remove (const std::string &) override {}
    };
    struct preserve_authority_t final : public st::authority_relocation_port_t
    {
        st::source_relocation_settlement_t
        settle_source_relocation (const st::relocation_authority_fence_t &,
                                  const std::vector<st::object_ref_t> &,
                                  bool,
                                  fw::location_store_cancellation_t) override
        {
            return {st::relocation_authority_t::source_preserved, {}, false};
        }
        st::authority_publish_result_t publish (const st::object_ref_t &,
                                                const st::object_ref_t &,
                                                fw::location_owner_token_t,
                                                fw::object_creation_target_t,
                                                std::string,
                                                std::uint32_t,
                                                st::inventory_digest_t,
                                                std::string,
                                                fw::runtime::protocol::relocation_id_t,
                                                fw::location_owner_token_t,
                                                const fw::runtime::protocol::relocation_prepare_t *,
                                                const std::optional<st::actor_relocation_spot_t> &,
                                                std::vector<std::byte>,
                                                std::span<const fw::store_put_t>) override
        {
            return {st::authority_publish_status_t::conflict, {}};
        }
        std::optional<st::authority_relocation_reference_t> read (st::object_kind_t,
                                                                  const std::string &) override
        {
            return std::nullopt;
        }
    };

    st::stateful_object_runtime_t objects;
    objects.replace_placement_candidates ({{"mesh", "source", {"member"}, 10, 10, 0, 10, 0}});
    objects.configure_relocation_state (
      [] (const st::object_ref_t &, const std::string &,
          std::stop_token) -> fw::task_t<st::frozen_object_state_t> {
          st::frozen_object_state_t captured;
          captured.application_state = {0x42};
          co_return captured;
      },
      [] (const st::frozen_object_state_t &, const st::object_ref_t &,
          std::stop_token) -> fw::task_t<bool> { co_return true; });
    auto created = objects.begin_create (st::create_request_t{
      .kind = st::object_kind_t::actor,
      .key = "hook-throw-actor",
      .stable_type = "member",
      .mesh_name = "mesh",
    });
    ASSERT_TRUE (created.factory_owner);
    ASSERT_EQ (objects.commit_create (created.attempt), st::stateful_error_t::none);
    const auto actor = created.object;

    auto authority = std::make_shared<preserve_authority_t> ();
    auto store = std::make_shared<noop_store_t> ();
    st::maintenance_runtime_t maintenance (objects, authority, store);

    std::atomic<bool> hook_called{false};
    st::eligible_relocation_unit_t::canonical_wire_context_t wire{
      .relocation = {0x1217, 1},
      .target_attempt_generation = 1,
      .coordinator = {"source-owner", 1, {'s'}, 1, "1"},
      .target_node_routing_id = {'t'},
      .target_node_generation = 1,
      .application_version = 1,
      .prepare_target = [] (const std::vector<st::frozen_object_state_t> &,
                            const st::relocation_payload_manifest_t &)
        -> fw::task_t<st::relocation_prepare_result_t> {
          co_return st::relocation_prepare_result_t{st::relocation_reason_t::none};
      },
      .send_state_chunk = [] (const fw::runtime::protocol::relocation_state_t &)
        -> fw::task_t<bool> { co_return true; },
      .send_relocation_data = [] (const std::vector<fw::runtime::protocol::relocation_data_t> &,
                                  const st::relocation_ingress_batch_t &) -> fw::task_t<bool> {
          co_return true;
      },
      .send_cutover = [] (const fw::runtime::protocol::relocation_cutover_t &) -> fw::task_t<bool> {
          co_return false;
      },
      .restore_deadline = std::chrono::steady_clock::now () + 5s,
      .abort_target_before_cutover = [] { return true; },
      .before_source_preserved_resume =
        [&] (const st::source_relocation_settlement_t &) -> fw::task_t<void> {
          hook_called.store (true, std::memory_order_release);
          throw std::runtime_error ("hook failure");
      }};
    auto result = maintenance
                    .relocate (actor, "target", {"target-owner", 1}, 1024 * 1024,
                               st::inventory_digest_t{}, wire, {}, 0)
                    .result ();
    ASSERT_TRUE (result);
    const auto failed = result.value ();
    EXPECT_EQ (failed.terminal, st::relocation_terminal_t::blocked)
      << "reason=" << static_cast<int> (failed.reason);
    EXPECT_EQ (failed.reason, st::relocation_reason_t::restore_failed);
    EXPECT_TRUE (hook_called.load (std::memory_order_acquire));

    // Source must be unsealed (ready) and able to accept a new application turn.
    auto found =
      objects.find_async (st::object_kind_t::actor, "hook-throw-actor", st::object_state_t::ready)
        .result ();
    ASSERT_TRUE (found);
    EXPECT_TRUE (found.value ().has_value ());
}

TEST (ActorMaintenanceJoinSettlementContracts, ReservedActorJoinBarrierBlocksShutdownUntilReleased)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    fw::detail::spot_node_runtime_t source_spots (source_state);
    const auto key = std::string (actor_type) + ":" + std::string (actor_id);
    ASSERT_TRUE (contract_wait_until (
      [&] {
          return source_state->lane
                   .run ([&] { return source_state->actor_spot_ids.contains (key); })
                   .get ()
                 && !source_state->actor_transfer_coordinator->phase (key).has_value ();
      },
      10s));

    auto reserved = source_spots.reserve_actor_join_barrier (actor_ref);
    ASSERT_TRUE (reserved) << (reserved.error () ? reserved.error ()->what () : "");
    auto barrier = reserved.value ();
    ASSERT_NE (barrier, nullptr);
    struct barrier_guard_t
    {
        std::shared_ptr<fw::detail::deferred_barrier_t> b;
        bool active = true;
        ~barrier_guard_t ()
        {
            if (active && b)
                b->cancel ();
        }
    } guard{barrier};

    EXPECT_TRUE (source_spots.reserved_actor_transfer_id (actor_ref).has_value ());
    const auto pending_count =
      source_state->lane.run ([&] { return source_state->pending_join_delivery_work.size (); })
        .get ();
    EXPECT_EQ (pending_count, 1u);

    const auto shutdown_started = std::chrono::steady_clock::now ();
    auto shutdown_task = source.app.shutdown (5s);
    ASSERT_TRUE (contract_wait_until ([&] { return source_state->host_draining (); }, 10s));

    std::this_thread::sleep_for (150ms);
    EXPECT_FALSE (shutdown_task.await_ready ());

    auto rejected_during_shutdown = source_spots.reserve_actor_join_barrier (actor_ref);
    ASSERT_FALSE (rejected_during_shutdown);
    EXPECT_EQ (rejected_during_shutdown.error_kind (), fw::framework_error_kind_t::shutting_down);

    guard.active = false;
    const auto activated = barrier->activate ([] {});
    ASSERT_TRUE (activated) << (activated.error () ? activated.error ()->what () : "");

    const auto stopped = shutdown_task.result ();
    const auto elapsed = std::chrono::steady_clock::now () - shutdown_started;
    ASSERT_TRUE (stopped);
    EXPECT_LT (elapsed, 3s);
    EXPECT_FALSE (source_spots.reserved_actor_transfer_id (actor_ref).has_value ());
}

TEST (ActorMaintenanceJoinSettlementContracts,
      ReservedActorJoinBarrierBlocksExecutorDrainUntilReleased)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();

    host_t source;
    release_callbacks_t release{*evidence};
    configure (source, evidence, first_rid, shared, relocations, default_follow_duration, 0, true,
               entry_kind_t::member, 10);
    source.start ();
    ASSERT_TRUE (ready (source));

    auto source_services = source.app.advanced ().services ().build_provider ();
    auto actor_created = source_services.get_required<fw::actor_manager_t> ()
                           .get_or_create (fw::actor_id_t (actor_id), actor_type)
                           .timeout (wait_budget)
                           .async ()
                           .result ();
    ASSERT_TRUE (actor_created);
    const auto actor_ref = std::get<fw::actor_create_created_t> (actor_created.value ()).actor;

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    fw::detail::spot_node_runtime_t source_spots (source_state);
    const auto key = std::string (actor_type) + ":" + std::string (actor_id);
    ASSERT_TRUE (contract_wait_until (
      [&] {
          return source_state->lane
                   .run ([&] { return source_state->actor_spot_ids.contains (key); })
                   .get ()
                 && !source_state->actor_transfer_coordinator->phase (key).has_value ();
      },
      10s));

    auto reserved = source_spots.reserve_actor_join_barrier (actor_ref);
    ASSERT_TRUE (reserved) << (reserved.error () ? reserved.error ()->what () : "");
    auto barrier = reserved.value ();
    ASSERT_NE (barrier, nullptr);
    struct barrier_guard_t
    {
        std::shared_ptr<fw::detail::deferred_barrier_t> b;
        bool active = true;
        ~barrier_guard_t ()
        {
            if (active && b)
                b->cancel ();
        }
    } guard{barrier};

    std::atomic<bool> drain_done{false};
    const auto drain_started = std::chrono::steady_clock::now ();
    std::thread drainer ([&] {
        source_spots.cancel_pending_work (std::chrono::steady_clock::now () + 5s);
        drain_done.store (true, std::memory_order_release);
    });
    struct thread_joiner_t
    {
        std::thread &t;
        ~thread_joiner_t ()
        {
            if (t.joinable ())
                t.join ();
        }
    } joiner{drainer};

    ASSERT_TRUE (contract_wait_until (
      [&] { return source_state->stopping.load (std::memory_order_acquire); }, 10s));

    std::this_thread::sleep_for (150ms);
    EXPECT_FALSE (drain_done.load (std::memory_order_acquire));

    auto rejected_during_drain = source_spots.reserve_actor_join_barrier (actor_ref);
    ASSERT_FALSE (rejected_during_drain);
    EXPECT_EQ (rejected_during_drain.error_kind (), fw::framework_error_kind_t::shutting_down);

    guard.active = false;
    const auto activated = barrier->activate ([] {});
    ASSERT_TRUE (activated) << (activated.error () ? activated.error ()->what () : "");

    drainer.join ();
    const auto elapsed = std::chrono::steady_clock::now () - drain_started;
    EXPECT_TRUE (drain_done.load (std::memory_order_acquire));
    EXPECT_LT (elapsed, 3s);
    EXPECT_FALSE (source_spots.reserved_actor_transfer_id (actor_ref).has_value ());
    ASSERT_TRUE (source.app.shutdown (5s).result ());
}

TEST (ActorMaintenanceJoinSettlementContracts, SpotRestoreReservationRespectsDrainAndSeal)
{
    auto evidence = std::make_shared<observations_t> ();
    auto shared = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    auto gate = std::make_shared<spot_create_gate_t> ();
    gate->hold_next.store (true, std::memory_order_release);

    host_t source;
    struct gate_release_t
    {
        std::shared_ptr<spot_create_gate_t> g;
        ~gate_release_t () { g->release.complete (fw::result_t<void>::success ()); }
    } gate_release{gate};
    release_callbacks_t release{*evidence};
    configure_holding_host (source, evidence, gate, first_rid, shared, relocations, 10);
    source.start ();
    ASSERT_TRUE (ready (source));

    const auto source_state = spot_state_of (source);
    ASSERT_NE (source_state, nullptr);
    fw::detail::spot_node_runtime_t source_spots (source_state);

    const auto make_frozen = [] (const std::string &id) {
        return fw::runtime::stateful::frozen_object_state_t{
          .owner = {.kind = fw::runtime::stateful::object_kind_t::user_spot,
                    .key = id,
                    .object_generation = 1,
                    .authority_owner_generation = 1,
                    .mesh_name = mesh_name,
                    .node_id = first_rid},
          .stable_type = restoring_room_type,
          .application_state = {0x01},
          .pending_application = {},
          .timers = {}};
    };
    const auto make_target = [] (const std::string &id) {
        return fw::runtime::stateful::object_ref_t{
          .kind = fw::runtime::stateful::object_kind_t::user_spot,
          .key = id,
          .object_generation = 2,
          .authority_owner_generation = 2,
          .mesh_name = mesh_name,
          .node_id = first_rid};
    };

    auto pre_reserved = source_spots.restore_spot_relocation_state (make_frozen ("pre-seal-spot"),
                                                                    make_target ("pre-seal-spot"));
    ASSERT_TRUE (contract_wait_task (gate->entered.task (), 10s));

    source_state->lane
      .run (
        [&] { source_state->relocation_admission_sealed.store (true, std::memory_order_release); })
      .get ();

    auto rejected_sealed = source_spots
                             .restore_spot_relocation_state (make_frozen ("post-seal-spot"),
                                                             make_target ("post-seal-spot"))
                             .result ();
    ASSERT_FALSE (rejected_sealed);
    EXPECT_EQ (rejected_sealed.error_kind (), fw::framework_error_kind_t::unavailable);
    EXPECT_FALSE (source_state->activation_admission->holds (
      fw::detail::activation_admission_t::spot_key ("post-seal-spot")));
    EXPECT_FALSE (
      source_state->lane
        .run (
          [&] { return source_state->pending_spot_creations_by_id.contains ("post-seal-spot"); })
        .get ());

    source_state->lane.run ([&] { source_state->stopping.store (true, std::memory_order_release); })
      .get ();

    auto rejected_stopping = source_spots
                               .restore_spot_relocation_state (make_frozen ("post-stop-spot"),
                                                               make_target ("post-stop-spot"))
                               .result ();
    ASSERT_FALSE (rejected_stopping);
    EXPECT_EQ (rejected_stopping.error_kind (), fw::framework_error_kind_t::shutting_down);
    EXPECT_FALSE (source_state->activation_admission->holds (
      fw::detail::activation_admission_t::spot_key ("post-stop-spot")));
    EXPECT_FALSE (
      source_state->lane
        .run (
          [&] { return source_state->pending_spot_creations_by_id.contains ("post-stop-spot"); })
        .get ());

    gate->release.complete (fw::result_t<void>::success ());
    const auto pre_result = pre_reserved.result ();
    ASSERT_TRUE (pre_result) << (pre_result.error () ? pre_result.error ()->what () : "");
    EXPECT_TRUE (pre_result.value ());

    // End the uncommitted restore preparation so host shutdown can close it normally.
    std::shared_ptr<fw::detail::spot_context_state_t> pre_context;
    source_state->lane
      .run ([&] {
          source_state->stopping.store (false, std::memory_order_release);
          source_state->relocation_admission_sealed.store (false, std::memory_order_release);
          if (const auto found = source_state->spot_contexts_by_id.find ("pre-seal-spot");
              found != source_state->spot_contexts_by_id.end ())
              pre_context = fw::detail::spot_context_access_t::state (found->second);
      })
      .get ();
    if (pre_context)
        ASSERT_TRUE (pre_context->complete_preparation (false).result ());

    auto shutdown_task = source.app.shutdown (5s);
    ASSERT_TRUE (contract_wait_until ([&] { return source_state->host_draining (); }, 10s));

    auto rejected_draining = source_spots
                               .restore_spot_relocation_state (make_frozen ("post-drain-spot"),
                                                               make_target ("post-drain-spot"))
                               .result ();
    ASSERT_FALSE (rejected_draining);
    EXPECT_EQ (rejected_draining.error_kind (), fw::framework_error_kind_t::shutting_down);
    EXPECT_FALSE (source_state->activation_admission->holds (
      fw::detail::activation_admission_t::spot_key ("post-drain-spot")));
    EXPECT_FALSE (
      source_state->lane
        .run (
          [&] { return source_state->pending_spot_creations_by_id.contains ("post-drain-spot"); })
        .get ());

    ASSERT_TRUE (shutdown_task.result ());
}

} // namespace
} // namespace zlink::framework::test::actor_maintenance_join
