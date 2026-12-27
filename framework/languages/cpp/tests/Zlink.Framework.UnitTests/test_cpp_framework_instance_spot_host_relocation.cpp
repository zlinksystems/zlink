/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/instance_spot_activation_messages.hpp"
#include "../support/relocated_spot_initialization.hpp"
#include "../support/scope_exit.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/relocation_completion_store.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <mutex>
#include <optional>
#include <system_error>
#include <thread>

#include "../support/instance_spot_host_relocation_fixture.hpp"

namespace
{
namespace fw = zlink::framework;
namespace stateful = fw::runtime::stateful;
namespace wire = fw::runtime::protocol;
namespace messaging = fw::runtime::messaging;
using namespace framework_instance_spot_host_relocation_fixture;
using namespace std::chrono_literals;

// The state of the source as observer's RouteMesh status reports it. A source that relocates or has
// relocated takes no new work, which leaves the observer's own mesh ready.
std::optional<fw::peer_state_t> source_state_in_ready_mesh (fw::app_t &observer)
{
    EXPECT_EQ (observer.runtime_state (), fw::framework_runtime_state_t::serving);
    auto services = observer.advanced ().services ().build_provider ();
    const auto status = services.get_required<fw::route_mesh_runtime_t> ().snapshot (mesh_name);
    EXPECT_TRUE (status->is_ready);
    const auto peer = std::ranges::find (status->peers, zlink::routing_id_t::from (source_rid),
                                         [] (const auto &entry) { return entry.node_rid; });
    return peer == status->peers.end () ? std::nullopt : std::optional{peer->state};
}

TEST_F (InstanceSpotHostRelocation, RelocatingSourceKeepsTheTargetMeshReady)
{
    auto restoring_started = std::make_shared<fw::task_completion_source_t<void>> ();
    auto continue_restore = std::make_shared<fw::task_completion_source_t<void>> ();
    restoring = [restoring_started, continue_restore] () -> fw::task_t<void> {
        restoring_started->complete (fw::result_t<void>::success ());
        co_await continue_restore->task ();
    };
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());

    const auto moving = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    fw::test::scope_exit_t release ([continue_restore] {
        if (!continue_restore->task ().await_ready ())
            continue_restore->complete (fw::result_t<void>::success ());
    });
    ASSERT_TRUE (observe ([&] { return restoring_started->task ().await_ready (); }));
    ASSERT_EQ (source.app.runtime_state (), fw::framework_runtime_state_t::relocating);

    const auto source_id = zlink::routing_id_t::from (source_rid);
    const auto runtime =
      fw::detail::spot_node_runtime_t::from (target.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (runtime);
    const auto native = runtime->native_node ();
    ASSERT_TRUE (native);
    const auto peer = native->transport ().topology ().peer (source_id.to_bytes ());
    EXPECT_TRUE (peer && peer->ready);
    // The target reads the source's new location record at its next refresh.
    EXPECT_TRUE (observe (
      [&] { return source_state_in_ready_mesh (target.app) == fw::peer_state_t::draining; }));

    release.run ();
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);
}

TEST_F (InstanceSpotHostRelocation, RelocatedSourceIsDrainingToANewHostWhoseMeshIsReady)
{
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());
    ASSERT_NO_FATAL_FAILURE (relocate ());
    ASSERT_EQ (source.app.runtime_state (), fw::framework_runtime_state_t::relocated);
    host_t observer;
    configure (observer, "instance-observer");
    ASSERT_TRUE (observer.start ());

    const auto runtime =
      fw::detail::spot_node_runtime_t::from (observer.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (runtime);
    const auto native = runtime->native_node ();
    ASSERT_TRUE (native);
    const auto source_bytes = zlink::routing_id_t::from (source_rid).to_bytes ();
    const auto target_bytes = zlink::routing_id_t::from (target_rid).to_bytes ();
    const auto &topology = native->transport ().topology ();
    EXPECT_TRUE (observe ([&] {
        const auto source_peer = topology.peer (source_bytes);
        const auto target_peer = topology.peer (target_bytes);
        return source_peer && source_peer->ready && target_peer && target_peer->ready;
    }));
    EXPECT_TRUE (observe (
      [&] { return source_state_in_ready_mesh (observer.app) == fw::peer_state_t::draining; }));
}

TEST_F (InstanceSpotHostRelocation, RequestsTheRestoredReadyInstance)
{
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());

    auto services = target.app.advanced ().services ().build_provider ();
    auto client = target.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    const auto request = [&] {
        return client.request_to_spot (spot_id, request_t{})
          .instance_spot (stable_type)
          .timeout (wait_budget)
          .async<reply_t> ()
          .result ();
    };
    ASSERT_TRUE (client.send_to_spot (spot_id, event_t{7}).async ().result ());
    const auto seeded = request ();
    ASSERT_TRUE (seeded) << (seeded.error () ? seeded.error ()->what () : "");
    ASSERT_EQ (seeded.value ().value, 7);
    ASSERT_NO_FATAL_FAILURE (relocate ());

    const auto authority = std::get<fw::authority_snapshot_t> (read_authority ());
    ASSERT_EQ (authority.allocation.target.node_rid.value (), target_rid);
    ASSERT_EQ (restores.load (), 1u);
    ASSERT_TRUE (target_spot);
    const auto restored = target_spot;
    const auto reply = request ();
    ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "") << " failure_code="
                        << (reply.error () ? fw::detail::failure_code (*reply.error ()) : 0);
    EXPECT_EQ (reply.value ().value, 7);
    EXPECT_EQ (restored->requests.load (), 1u);
    EXPECT_EQ (target_activations.load (), 1u);
    EXPECT_EQ (source_spot->requests.load (), 2u);
}

TEST_F (InstanceSpotHostRelocation, MovesAnInstanceOnlyHost)
{
    ASSERT_NO_FATAL_FAILURE (start_source ());
    const auto before = std::get<fw::authority_snapshot_t> (read_authority ());
    ASSERT_NO_FATAL_FAILURE (start_target ());
    auto services = target.app.advanced ().services ().build_provider ();
    auto &serializers = services.get_required<fw::serializer_registry_t> ();
    auto client = target.app.advanced ().zlink ().route_client (serializers);
    const auto read = [&] {
        return client.request_to_spot (spot_id, request_t{})
          .timeout (wait_budget)
          .async<reply_t> ()
          .result ();
    };
    ASSERT_TRUE (client.send_to_spot (spot_id, event_t{7}).async ().result ());
    const auto seeded = read ();
    ASSERT_TRUE (seeded) << (seeded.error () ? seeded.error ()->what () : "");
    ASSERT_EQ (seeded.value ().value, 7);
    ASSERT_NO_FATAL_FAILURE (relocate ());

    const auto after = std::get<fw::authority_snapshot_t> (read_authority ());
    ASSERT_EQ (after.allocation.target.node_rid.value (), target_rid);
    EXPECT_EQ (after.object_generation, before.object_generation);
    EXPECT_GT (after.authority_owner_generation, before.authority_owner_generation);
    const auto ready = fw::runtime::decode_instance_spot_authority_payload (after.payload);
    ASSERT_TRUE (ready);
    EXPECT_EQ (ready->state, fw::runtime::instance_spot_authority_state_t::ready);
    EXPECT_EQ (ready->spot_id, spot_id);
    EXPECT_EQ (ready->stable_type, stable_type);
    EXPECT_EQ (ready->owner_id, after.owner.owner_id);
    EXPECT_EQ (ready->owner_lease_generation, after.owner.lease_generation);
    EXPECT_EQ (ready->node_rid.value (), target_rid);
    EXPECT_EQ (ready->node_generation, after.allocation.target.node_lifecycle_generation);
    EXPECT_EQ (restores.load (), 1u);

    // Submit against the captured fence to exercise packets that were already
    // addressed to the previous owner when the Store changed.
    const auto runtime =
      fw::detail::spot_node_runtime_t::from (target.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (runtime);
    const auto native = runtime->native_node ();
    ASSERT_TRUE (native);
    auto &transport = native->transport ();
    const auto caller_spot = native->entry_spot ().spot_id ();
    const auto old_rid = zlink::routing_id_t::from (source_rid).to_bytes ();
    const wire::spot_route_fence_t old_fence{
      spot_id,
      before.object_generation,
      old_rid,
      before.allocation.target.node_lifecycle_generation,
      before.authority_owner_generation,
      static_cast<std::uint64_t> (before.owner.lease_generation)};
    const messaging::client_call_codec_t codec;
    const auto encode = [&]<typename T> (messaging::message_kind_t kind, const T &message) {
        const auto envelope = codec.create_envelope (kind, mesh_name, T::packet_name, wait_budget);
        return codec.encode_envelope_parts (envelope, message, serializers)
          .take_application_payload ();
    };
    const auto sent =
      transport
        .send_to_spot_result (old_rid, caller_spot, old_fence,
                              encode (messaging::message_kind_t::command, event_t{8}))
        .result ();
    ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "");
    ASSERT_EQ (sent.value (), zlink::submit_result_t::ok);

    using terminal_t = fw::runtime::foundation::operation_terminal_t;
    using response_t = std::pair<terminal_t, fw::runtime::foundation::completion_payload_t>;
    const auto response = std::make_shared<fw::task_completion_source_t<response_t>> ();
    const auto submitted =
      transport
        .request_to_spot (old_rid, caller_spot, old_fence,
                          encode (messaging::message_kind_t::request, request_t{}), wait_budget,
                          fw::runtime::foundation::completion_sink_t::with_reply (
                            [response] (terminal_t terminal,
                                        fw::runtime::foundation::completion_payload_t payload) {
                                response->complete (fw::result_t<response_t>::success (
                                  {terminal, std::move (payload)}));
                            }))
        .result ();
    ASSERT_TRUE (submitted && submitted.value ())
      << (submitted.error () ? submitted.error ()->what () : "");
    const auto received = response->task ().result_for (wait_budget);
    ASSERT_TRUE (received && *received);
    const auto &[terminal, payload] = received->value ();
    ASSERT_EQ (terminal, terminal_t::completed);
    ASSERT_TRUE (payload.frame ())
      << (payload.frame ().error () ? payload.frame ().error ()->what () : "");
    ASSERT_TRUE (payload.application ());
    const auto parts = wire::decode_application_parts (*payload.application ());
    const auto reply = codec.decode_envelope_reply<reply_t> (messaging::message_parts_t (parts),
                                                             serializers, "Empty Spot reply",
                                                             "Invalid Spot reply", "Spot request");
    ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
    EXPECT_EQ (reply.value ().value, 78);
    const auto late_close = source_spot->context ().close ().result ();
    ASSERT_FALSE (late_close);
    EXPECT_EQ (late_close.error_kind (), fw::framework_error_kind_t::unavailable);
    EXPECT_EQ (
      fw::detail::failure_code (*late_close.error ()),
      static_cast<std::uint32_t> (fw::runtime::protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
    const auto after_close = std::get<fw::authority_snapshot_t> (read_authority ());
    EXPECT_TRUE (after_close.same_incarnation (after));
}

class InstanceSpotInitialization : public InstanceSpotHostRelocation,
                                   public testing::WithParamInterface<bool>
{
};

TEST_P (InstanceSpotInitialization, PreservesStateAndAcceptedWork)
{
    const auto probe = std::make_shared<fw::test::relocated_spot_initialization_t> ();
    if (GetParam ()) {
        initialize = [probe] { probe->initialize (); };
        observe_target_flow = [probe] (const auto &event) { probe->observe (event, spot_id); };
    }
    auto restoring_started = std::make_shared<fw::task_completion_source_t<void>> ();
    auto continue_restore = std::make_shared<fw::task_completion_source_t<void>> ();
    restoring = [restoring_started, continue_restore] () -> fw::task_t<void> {
        restoring_started->complete (fw::result_t<void>::success ());
        co_await continue_restore->task ();
    };
    const auto release = std::shared_ptr<void> (nullptr, [continue_restore] (void *) {
        if (!continue_restore->task ().await_ready ())
            continue_restore->complete (fw::result_t<void>::success ());
    });
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());

    const auto source_runtime =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    const auto target_runtime =
      fw::detail::spot_node_runtime_t::from (target.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (source_runtime);
    ASSERT_TRUE (target_runtime);
    auto source_native = source_runtime->native_node ();
    auto target_native = target_runtime->native_node ();
    const auto owner =
      source_native->objects ().find (stateful::object_kind_t::instance_spot, spot_id);
    ASSERT_TRUE (owner);
    constexpr std::uint64_t next_due = 2000000000000ULL;
    const stateful::logical_timer_t timer{
      .timer_id = 1,
      .due_after_milliseconds = next_due,
      .period_milliseconds = 1000,
      .next_tick_sequence = 2,
      .name = "pulse",
      .handler_type = "test.pulse",
      .overrun_policy = 2,
      .max_catch_up_ticks = 2,
      .last_completed_delivery_index = 1,
      .last_completed_scheduled_index = 1,
      .next_scheduled_at_unix_milliseconds = next_due,
      .pending_ticks = {{2, 2, next_due - 2000, 0}, {3, 3, next_due - 1000, 0}}};
    ASSERT_EQ (source_native->objects ().register_timer (*owner, timer),
               stateful::stateful_error_t::none);

    auto services = target.app.advanced ().services ().build_provider ();
    auto client = target.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    ASSERT_TRUE (client.send_to_spot (spot_id, event_t{7}).async ().result ());
    const auto initial = client.request_to_spot (spot_id, request_t{})
                           .timeout (wait_budget)
                           .async<reply_t> ()
                           .result ();
    ASSERT_TRUE (initial);
    ASSERT_EQ (initial.value ().value, 7);
    const auto moving = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    ASSERT_TRUE (observe ([&] { return restoring_started->task ().await_ready (); }));
    const auto precommit = std::get<fw::authority_snapshot_t> (read_authority ());
    EXPECT_EQ (precommit.allocation.target.node_rid.value (), source_rid);
    EXPECT_FALSE (target_native->objects ().find (stateful::object_kind_t::instance_spot, spot_id,
                                                  stateful::object_state_t::ready));
    for (int value : {1, 2})
        ASSERT_TRUE (client.send_to_spot (spot_id, event_t{value}).async ().result ());
    ASSERT_TRUE (observe ([&] {
        return source_native->objects ().pending (*owner, stateful::turn_domain_t::application)
               == 2;
    }));

    continue_restore->complete (fw::result_t<void>::success ());
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
      << "reason=" << static_cast<int> (moved.value ().reason);
    const auto replayed = client.request_to_spot (spot_id, request_t{})
                            .timeout (wait_budget)
                            .async<reply_t> ()
                            .result ();
    ASSERT_TRUE (replayed) << (replayed.error () ? replayed.error ()->what () : "");
    EXPECT_EQ (replayed.value ().value, 712);
    EXPECT_EQ (probe->calls.load (), GetParam () ? 1 : 0);
    if (GetParam ())
        ASSERT_TRUE (observe ([&] { return probe->diagnostics.load () == 1; }));
    EXPECT_EQ (restores.load (), 1u);
    const auto relocated = target_native->objects ().find (
      stateful::object_kind_t::instance_spot, spot_id, stateful::object_state_t::ready);
    ASSERT_TRUE (relocated);
    EXPECT_EQ (target_native->objects ().timers (*relocated),
               std::vector<stateful::logical_timer_t>{timer});
}

INSTANTIATE_TEST_SUITE_P (Lifecycle, InstanceSpotInitialization, testing::Bool ());

TEST_F (InstanceSpotHostRelocation, DoesNotActivateAnInstanceMissingFromTheSourceRegistry)
{
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());
    const auto before = std::get<fw::authority_snapshot_t> (read_authority ());
    ASSERT_EQ (before.allocation.target.node_rid.value (), source_rid);

    const auto source_runtime =
      fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
    const auto target_runtime =
      fw::detail::spot_node_runtime_t::from (target.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (source_runtime);
    ASSERT_TRUE (target_runtime);
    const auto source_native = source_runtime->native_node ();
    const auto target_native = target_runtime->native_node ();
    ASSERT_TRUE (source_native);
    ASSERT_TRUE (target_native);

    // Remove only the native record, leaving the host inventory and Store authority intact.
    const auto owner = source_native->resolve_spot_async (spot_id).result ().value ();
    ASSERT_TRUE (owner);
    const auto [error, removed] = source_native->objects ().close_spot (*owner);
    ASSERT_EQ (error, stateful::stateful_error_t::none);
    ASSERT_TRUE (removed);
    ASSERT_FALSE (source_native->resolve_spot_async (spot_id).result ().value ());
    const auto inventory = source_runtime->read_relocation_units ().result ().value ();
    ASSERT_EQ (inventory.spots.size (), 1u);
    ASSERT_EQ (inventory.spots.front ().spot_id, spot_id);
    ASSERT_EQ (inventory.spots.front ().kind, fw::placement_object_kind_t::instance_spot);
    ASSERT_EQ (inventory.spots.front ().object_generation, before.object_generation);

    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    EXPECT_EQ (moved.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (moved.value ().reason, fw::relocation_reason_t::state_incompatible);

    EXPECT_FALSE (target_native->resolve_spot_async (spot_id).result ().value ());
    const auto authority = read_authority ();
    const auto *after = std::get_if<fw::authority_snapshot_t> (&authority);
    ASSERT_TRUE (after);
    EXPECT_TRUE (after->same_incarnation (before));
    EXPECT_EQ (target_activations.load (), 0u);
}

TEST_F (InstanceSpotHostRelocation, SkipsAnInstanceWhoseClosingFenceCommittedFirst)
{
    ASSERT_NO_FATAL_FAILURE (start_source ());
    auto closing_started = std::make_shared<fw::task_completion_source_t<void>> ();
    auto continue_close = std::make_shared<fw::task_completion_source_t<void>> ();
    source_spot->closing = [closing_started, continue_close] () -> fw::task_t<void> {
        closing_started->complete (fw::result_t<void>::success ());
        co_await continue_close->task ();
    };
    const auto release = std::shared_ptr<void> (nullptr, [continue_close] (void *) {
        if (!continue_close->task ().await_ready ())
            continue_close->complete (fw::result_t<void>::success ());
    });
    const auto closing = source_spot->context ().close ();
    ASSERT_TRUE (observe ([&] { return closing_started->task ().await_ready (); }));
    const auto reads_before_observation = locations->authority_reads.load ();
    const auto current = std::get<fw::authority_snapshot_t> (read_authority ());
    const auto closing_payload =
      fw::runtime::decode_instance_spot_authority_payload (current.payload);
    ASSERT_TRUE (closing_payload);
    ASSERT_EQ (closing_payload->state, fw::runtime::instance_spot_authority_state_t::closing);
    const auto reads_after_closing_observed = locations->authority_reads.load ();
    ASSERT_EQ (reads_after_closing_observed, reads_before_observation + 1);

    ASSERT_NO_FATAL_FAILURE (relocate ());
    EXPECT_EQ (locations->authority_reads.load (), reads_after_closing_observed)
      << "relocation must use the authority settlement result instead of rereading Store";
    const auto during_close = std::get<fw::authority_snapshot_t> (read_authority ());
    EXPECT_EQ (during_close.store_version, current.store_version);
    EXPECT_EQ (restores.load (), 0u);

    continue_close->complete (fw::result_t<void>::success ());
    const auto closed = closing.result ();
    ASSERT_TRUE (closed);
    ASSERT_TRUE (closed.value ());
    EXPECT_TRUE (std::holds_alternative<fw::authority_missing_t> (read_authority ()));
}

class InstanceSpotRelocationLifecycle : public InstanceSpotHostRelocation
{
  protected:
    void close_after_inventory (bool finish_close, bool activate = false)
    {
        auto restoring_first = std::make_shared<fw::task_completion_source_t<void>> ();
        auto resume_restore = std::make_shared<fw::task_completion_source_t<void>> ();
        restoring = [restoring_first, resume_restore] () -> fw::task_t<void> {
            if (restoring_first->complete (fw::result_t<void>::success ()))
                co_await resume_restore->task ();
        };
        ASSERT_NO_FATAL_FAILURE (start_source ());
        const auto second = source_spot;
        constexpr auto first_id = "instance-0";
        constexpr auto last_id = "instance-z";
        auto services = source.app.advanced ().services ().build_provider ();
        auto client = source.app.advanced ().zlink ().route_client (
          services.get_required<fw::serializer_registry_t> ());
        for (const auto id : {first_id, last_id}) {
            const auto activated = client.request_to_spot (id, request_t{})
                                     .instance_spot (stable_type)
                                     .timeout (wait_budget)
                                     .async<reply_t> ()
                                     .result ();
            ASSERT_TRUE (activated);
            ASSERT_NE (second, source_spot);
        }
        ASSERT_NO_FATAL_FAILURE (start_target ());

        auto on_closing = std::make_shared<fw::task_completion_source_t<void>> ();
        auto resume_close = std::make_shared<fw::task_completion_source_t<void>> ();
        second->closing = [on_closing, resume_close] () -> fw::task_t<void> {
            on_closing->complete (fw::result_t<void>::success ());
            co_await resume_close->task ();
        };
        const auto moving = source.app.relocate (
          {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
        fw::test::scope_exit_t release_restore (
          [resume_restore] { resume_restore->complete (fw::result_t<void>::success ()); });
        fw::test::scope_exit_t release_close (
          [resume_close] { resume_close->complete (fw::result_t<void>::success ()); });
        ASSERT_TRUE (observe ([&] { return restoring_first->task ().await_ready (); }));
        const auto closing = second->context ().close ();
        ASSERT_TRUE (observe ([&] { return on_closing->task ().await_ready (); }));
        const auto current = std::get<fw::authority_snapshot_t> (read_authority ());
        ASSERT_TRUE (fw::runtime::decode_instance_closing_state (current));
        if (finish_close) {
            release_close.run ();
            const auto closed = closing.result ();
            ASSERT_TRUE (closed && closed.value ());
            ASSERT_TRUE (std::holds_alternative<fw::authority_missing_t> (read_authority ()));
            const auto runtime =
              fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
            ASSERT_TRUE (runtime);
            ASSERT_FALSE (runtime->native_node ()->resolve_spot_async (spot_id).result ().value ());
        }

        if (activate) {
            auto provider = target.app.advanced ().services ().build_provider ();
            auto remote = target.app.advanced ().zlink ().route_client (
              provider.get_required<fw::serializer_registry_t> ());
            const auto created = remote.request_to_spot (spot_id, request_t{})
                                   .instance_spot (stable_type)
                                   .timeout (wait_budget)
                                   .async<reply_t> ()
                                   .result ();
            ASSERT_TRUE (created);
            const auto next = std::get<fw::authority_snapshot_t> (read_authority ());
            ASSERT_NE (next.object_generation, current.object_generation);
            ASSERT_EQ (next.allocation.target.node_rid.value (), target_rid);
        }
        release_restore.run ();
        const auto moved = moving.result ();
        ASSERT_TRUE (moved);
        ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated);
        EXPECT_EQ (restores.load (), 2u);
        EXPECT_EQ (target_activations.load (), activate ? 3u : 2u);
        for (const auto id : {first_id, last_id}) {
            const auto transferred = services.get_required<fw::location_repository_t> ()
                                       .read_authority (fw::runtime::spot_authority_key (id))
                                       .result ();
            ASSERT_TRUE (transferred);
            const auto &after = std::get<fw::authority_snapshot_t> (transferred.value ());
            EXPECT_EQ (after.allocation.target.node_rid.value (), target_rid);
        }
        if (!finish_close) {
            const auto during = std::get<fw::authority_snapshot_t> (read_authority ());
            EXPECT_EQ (during.store_version, current.store_version);
            release_close.run ();
            const auto closed = closing.result ();
            ASSERT_TRUE (closed && closed.value ());
        }
    }
};

TEST_F (InstanceSpotRelocationLifecycle, AppliesSectionTwelveToPlacement)
{
    ASSERT_NO_FATAL_FAILURE (close_after_inventory (true, true));
}

class InstanceSpotIdleEvictionRelocation : public InstanceSpotHostRelocation
{
  protected:
    void exercise_idle_eviction_relocation (bool close_cas_succeeds)
    {
        ASSERT_NO_FATAL_FAILURE (start_source ());
        ASSERT_NO_FATAL_FAILURE (start_target ());
        auto runtime =
          fw::detail::spot_node_runtime_t::from (source.app.advanced ().zlink (), mesh_name);
        ASSERT_TRUE (runtime);
        const auto units = runtime->read_relocation_units ().result ().value ();
        ASSERT_EQ (units.spots.size (), 1u);
        const auto state = runtime->weak_state ().lock ();
        ASSERT_TRUE (state);
        const auto original = state->admit_instance_spot_idle_eviction;
        const auto timeout = state->instance_spot_idle_timeout;
        std::mutex gate_mutex;
        std::condition_variable gate_changed;
        bool cas_waiting = false;
        bool release_cas = false;
        state->lane
          .run ([&] {
              state->instance_spot_idle_timeout = 1ms;
              units.spots.front ().activation->last_application_work_completed_ns.store (1);
              state->admit_instance_spot_idle_eviction =
                [&] (const auto &id, auto type, auto generation, auto owner, auto commit) {
                    {
                        std::lock_guard lock (gate_mutex);
                        cas_waiting = true;
                    }
                    gate_changed.notify_one ();
                    {
                        std::unique_lock lock (gate_mutex);
                        gate_changed.wait (lock, [&] { return release_cas; });
                    }
                    return original (id, type, close_cas_succeeds ? generation : generation + 1,
                                     owner, std::move (commit));
                };
          })
          .get ();

        std::thread eviction ([&] { runtime->evict_idle_spots (); });
        fw::test::scope_exit_t release_and_join ([&] {
            {
                std::lock_guard lock (gate_mutex);
                release_cas = true;
            }
            gate_changed.notify_one ();
            if (eviction.joinable ())
                eviction.join ();
            state->lane
              .run ([&] {
                  state->admit_instance_spot_idle_eviction = original;
                  state->instance_spot_idle_timeout = timeout;
              })
              .get ();
        });
        ASSERT_TRUE (observe ([&] {
            std::lock_guard lock (gate_mutex);
            return cas_waiting;
        }));
        const auto close_decision =
          state->lane.run ([&] { return units.spots.front ().activation->closing_decision; })
            .get ();
        ASSERT_TRUE (close_decision);
        const auto decision_owners_before_relocation = close_decision.use_count ();

        const auto reads_before_relocation = locations->authority_reads.load ();
        const auto moving = source.app.relocate (
          {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
        ASSERT_TRUE (observe ([&] {
            return locations->authority_reads.load () > reads_before_relocation
                   && close_decision.use_count () > decision_owners_before_relocation;
        }));
        const auto during_cas = std::get<fw::authority_snapshot_t> (read_authority ());
        const auto during_payload =
          fw::runtime::decode_instance_spot_authority_payload (during_cas.payload);
        ASSERT_TRUE (during_payload);
        EXPECT_EQ (during_payload->state, fw::runtime::instance_spot_authority_state_t::ready);
        EXPECT_FALSE (moving.await_ready ());
        EXPECT_EQ (restores.load (), 0u);

        {
            std::lock_guard lock (gate_mutex);
            release_cas = true;
        }
        gate_changed.notify_one ();
        eviction.join ();
        release_and_join.run ();

        const auto moved = moving.result ();
        ASSERT_TRUE (moved);
        EXPECT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated)
          << "reason=" << static_cast<int> (moved.value ().reason);
        EXPECT_EQ (restores.load (), close_cas_succeeds ? 0u : 1u);
    }
};

TEST_F (InstanceSpotIdleEvictionRelocation, ClosingCasExcludesTheIdleSpotFromRelocation)
{
    exercise_idle_eviction_relocation (true);
}

TEST_F (InstanceSpotIdleEvictionRelocation, FailedClosingCasReleasesReservationForRelocation)
{
    exercise_idle_eviction_relocation (false);
}

TEST_F (InstanceSpotRelocationLifecycle, CoordinatesActiveCleanup)
{
    ASSERT_NO_FATAL_FAILURE (close_after_inventory (false));
}

TEST_F (InstanceSpotRelocationLifecycle, CoordinatesCompletedCleanup)
{
    ASSERT_NO_FATAL_FAILURE (close_after_inventory (true));
}

TEST_F (InstanceSpotHostRelocation, RespectsSourceSeal)
{
    auto started = std::make_shared<fw::task_completion_source_t<void>> ();
    auto resume = std::make_shared<fw::task_completion_source_t<void>> ();
    restoring = [started, resume] () -> fw::task_t<void> {
        started->complete (fw::result_t<void>::success ());
        co_await resume->task ();
    };
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());
    const auto before = std::get<fw::authority_snapshot_t> (read_authority ());
    const auto moving = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget});
    fw::test::scope_exit_t release (
      [resume] { resume->complete (fw::result_t<void>::success ()); });
    ASSERT_TRUE (observe ([&] { return started->task ().await_ready (); }));
    const auto closing = source_spot->context ().close ();
    ASSERT_TRUE (observe ([&] { return closing.await_ready (); }));
    const auto closed = closing.result ();
    ASSERT_FALSE (closed);
    ASSERT_EQ (closed.error_kind (), fw::framework_error_kind_t::unavailable);
    ASSERT_TRUE (closed.error ());
    ASSERT_EQ (fw::detail::failure_code (*closed.error ()),
               static_cast<std::uint32_t> (wire::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
    const auto sealed = std::get<fw::authority_snapshot_t> (read_authority ());
    ASSERT_EQ (sealed.allocation.target.node_rid.value (), source_rid);
    ASSERT_EQ (sealed.object_generation, before.object_generation);
    ASSERT_EQ (sealed.authority_owner_generation, before.authority_owner_generation);
    ASSERT_TRUE (sealed.aggregate && sealed.aggregate->relocation);
    const auto &phase = sealed.aggregate->relocation->phase;
    ASSERT_TRUE (phase == "preparing" || phase == "captured" || phase == "prepared") << phase;
    ASSERT_FALSE (moving.await_ready ());

    release.run ();
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, fw::relocation_outcome_t::relocated);
    const auto after = std::get<fw::authority_snapshot_t> (read_authority ());
    EXPECT_EQ (after.allocation.target.node_rid.value (), target_rid);
    EXPECT_EQ (restores.load (), 1u);
}

TEST_F (InstanceSpotHostRelocation, ValidatesSourceAuthority)
{
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());
    auto services = source.app.advanced ().services ().build_provider ();
    const auto before = std::get<fw::authority_snapshot_t> (read_authority ());
    const auto removed =
      services.get_required<fw::location_repository_t> ()
        .compare_exchange_authority (fw::runtime::spot_authority_key (spot_id),
                                     before.store_version, fw::authority_delete_t{})
        .result ();
    ASSERT_TRUE (removed && std::holds_alternative<fw::authority_deleted_t> (removed.value ()));
    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    EXPECT_EQ (moved.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (moved.value ().reason, fw::relocation_reason_t::relocation_failed);
    EXPECT_EQ (target_activations.load (), 0u);
}

TEST_F (InstanceSpotHostRelocation, ValidatesSourceGeneration)
{
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());
    auto services = source.app.advanced ().services ().build_provider ();
    const auto before = std::get<fw::authority_snapshot_t> (read_authority ());
    auto payload = fw::runtime::decode_instance_spot_authority_payload (before.payload);
    ASSERT_TRUE (payload);
    payload->state = fw::runtime::instance_spot_authority_state_t::closing;
    const auto replaced = services.get_required<fw::location_repository_t> ()
                            .compare_exchange_authority (
                              fw::runtime::spot_authority_key (spot_id), before.store_version,
                              fw::authority_reincarnate_t{
                                fw::runtime::encode_instance_spot_authority_payload (*payload)})
                            .result ();
    ASSERT_TRUE (replaced);
    const auto other = std::get<fw::authority_stored_t> (replaced.value ()).snapshot;
    ASSERT_NE (other.object_generation, before.object_generation);
    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    EXPECT_EQ (moved.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (moved.value ().reason, fw::relocation_reason_t::state_incompatible);
    EXPECT_EQ (target_activations.load (), 0u);
}

TEST_F (InstanceSpotHostRelocation, MissingAuthorityDuringSettlementFailsRelocation)
{
    locations->remove_after_prepared = true;
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());
    auto services = target.app.advanced ().services ().build_provider ();
    auto &repository = services.get_required<fw::location_repository_t> ();
    const auto descriptors = repository.list_mesh_nodes (mesh_name).result ();
    ASSERT_TRUE (descriptors);
    const auto &nodes = descriptors.value ().items;
    const auto target_node = std::ranges::find_if (
      nodes, [] (const auto &node) { return node.rid.to_string () == target_rid; });
    ASSERT_NE (target_node, nodes.end ());
    // After checking the source result, let the target discard its staging on lease loss.
    const auto release =
      std::shared_ptr<void> (nullptr, [this, owner_id = target_node->owner_id] (void *) {
          const auto removed = locations->remove_owner_lease (owner_id).result ();
          EXPECT_TRUE (removed
                       && std::holds_alternative<fw::store_write_applied_t> (removed.value ()));
      });

    const auto moved =
      source.app
        .relocate ({.mode = fw::relocation_mode_t::planned_maintenance, .deadline = wait_budget})
        .result ();
    ASSERT_TRUE (moved);
    ASSERT_TRUE (locations->prepared_authority_removed.load ());
    EXPECT_EQ (restores.load (), 1u);
    EXPECT_EQ (moved.value ().outcome, fw::relocation_outcome_t::blocked);
    EXPECT_EQ (moved.value ().reason, fw::relocation_reason_t::relocation_failed);
    EXPECT_EQ (source.app.runtime_state (), fw::framework_runtime_state_t::error);
    EXPECT_TRUE (std::holds_alternative<fw::authority_missing_t> (read_authority ()));
}

class stale_instance_route_t final : public fw::runtime::spot_address_resolver_t
{
  public:
    stale_instance_route_t (fw::runtime::spot_address_resolver_t &authority,
                            fw::runtime::spot_address_t stale) :
        _authority (authority), _stale (std::move (stale))
    {
    }

    fw::task_t<std::optional<fw::runtime::spot_address_t>>
    resolve_spot_address (std::string mesh, std::string spot) override
    {
        if (_stale)
            co_return _stale;
        ++refreshes;
        if (hold_refresh)
            co_await release_refresh.task ();
        co_return co_await _authority.resolve_spot_address (std::move (mesh), std::move (spot),
                                                            true);
    }

    void invalidate_spot_address (std::string_view spot) override
    {
        _stale.reset ();
        _authority.invalidate_spot_address (spot);
    }

    void invalidate_all_routes_after_store_recovery () override
    {
        _authority.invalidate_all_routes_after_store_recovery ();
    }

    std::atomic<unsigned> refreshes{0};
    bool hold_refresh = false;
    fw::task_completion_source_t<void> release_refresh;

  private:
    fw::runtime::spot_address_resolver_t &_authority;
    std::optional<fw::runtime::spot_address_t> _stale;
};

TEST_F (InstanceSpotHostRelocation, InstanceRequestFollowsStaleAuthorityWithOriginalOperation)
{
    struct observation_t
    {
        std::mutex mutex;
        std::vector<std::pair<std::string, std::string>> sends;
        std::vector<std::uint32_t> failures;
    };
    const auto observation = std::make_shared<observation_t> ();
    observe_target_flow = [observation] (const fw::message_flow_event_t &event) {
        if (event.spot_id != spot_id || event.message_kind != fw::dispatch_message_kind_t::request)
            return;
        const std::lock_guard lock (observation->mutex);
        if (event.outcome == fw::message_flow_outcome_t::sent && event.target_rid
            && event.correlation_id)
            observation->sends.emplace_back (*event.target_rid, *event.correlation_id);
        if (event.outcome == fw::message_flow_outcome_t::reply_received) {
            if (const auto error = fw::detail::framework_error (event.exception))
                observation->failures.push_back (fw::detail::failure_code (*error));
        }
    };
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());
    auto services = target.app.advanced ().services ().build_provider ();
    auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
    ASSERT_TRUE (observe ([&] { return routes.snapshot (mesh_name)->ready_peer_count == 1; }));
    auto &authority = services.get_required<fw::runtime::store_location_resolvers_t> ();
    auto ready = authority.resolve_spot_address ({}, spot_id, true).result ().value ();
    ASSERT_TRUE (ready);
    ASSERT_EQ (ready->node_rid.to_string (), source_rid);
    auto stale = *ready;
    stale.node_rid = zlink::routing_id_t::from (target_rid);
    const auto runtime =
      fw::detail::spot_node_runtime_t::from (target.app.advanced ().zlink (), mesh_name);
    stale.node_generation =
      runtime->native_node ()->transport ().topology ().local_descriptor ().lifecycle_generation;
    auto channel =
      fw::detail::channel_runtime_t::from (target.app.advanced ().zlink ().message_bus ());
    auto client = target.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    auto resolver = std::make_shared<stale_instance_route_t> (authority, stale);
    channel.bind_spot_address_resolver (resolver);

    const auto reply = client.request_to_spot (spot_id, request_t{})
                         .instance_spot (stable_type)
                         .timeout (wait_budget)
                         .async<reply_t> ()
                         .result ();
    ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "");
    EXPECT_EQ (1u, resolver->refreshes.load ());
    EXPECT_EQ (0u, target_admitted_requests.load ());
    EXPECT_EQ (2u, source_spot->requests.load ());
    ASSERT_TRUE (observe ([&] {
        const std::lock_guard lock (observation->mutex);
        return !observation->failures.empty ();
    }));
    {
        const std::lock_guard lock (observation->mutex);
        ASSERT_EQ (observation->failures.size (), 1u);
        EXPECT_EQ (observation->failures.front (),
                   static_cast<std::uint32_t> (wire::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
        ASSERT_EQ (observation->sends.size (), 2u);
        EXPECT_EQ (observation->sends.front ().first, target_rid);
        EXPECT_EQ (observation->sends.back ().first, source_rid);
        EXPECT_EQ (observation->sends.front ().second, observation->sends.back ().second);
    }

    auto held = std::make_shared<stale_instance_route_t> (authority, stale);
    held->hold_refresh = true;
    channel.bind_spot_address_resolver (held);
    const fw::test::scope_exit_t release (
      [held] { held->release_refresh.complete (fw::result_t<void>::success ()); });
    auto expiring = client.request_to_spot (spot_id, request_t{})
                      .instance_spot (stable_type)
                      .timeout (500ms)
                      .async<reply_t> ();
    ASSERT_TRUE (observe ([&] { return held->refreshes == 1; }));
    const auto expired = expiring.result ();
    ASSERT_FALSE (expired);
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, expired.error_kind ());
    {
        const std::lock_guard lock (observation->mutex);
        ASSERT_EQ (observation->sends.size (), 3u);
        EXPECT_EQ (observation->sends.back ().first, target_rid);
    }
}

TEST_F (InstanceSpotHostRelocation, SourceNodeReachesInstanceSpotRightAfterRelocation)
{
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());
    auto services = source.app.advanced ().services ().build_provider ();
    auto client = source.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    // Seed state and ensure source's positive route cache holds the pre-move route.
    ASSERT_TRUE (client.send_to_spot (spot_id, event_t{7}).async ().result ());
    const auto before = client.request_to_spot (spot_id, request_t{})
                          .timeout (wait_budget)
                          .async<reply_t> ()
                          .result ();
    ASSERT_TRUE (before) << (before.error () ? before.error ()->what () : "");
    ASSERT_EQ (before.value ().value, 7);

    ASSERT_NO_FATAL_FAILURE (relocate ());
    ASSERT_TRUE (target_spot);
    const auto first = client.request_to_spot (spot_id, request_t{})
                         .timeout (wait_budget)
                         .async<reply_t> ()
                         .result ();
    ASSERT_TRUE (first) << (first.error () ? first.error ()->what () : "");
    EXPECT_EQ (first.value ().value, 7);
    EXPECT_EQ (target_spot->requests.load (), 1u);
}

class FollowRequest : public InstanceSpotHostRelocation, public ::testing::WithParamInterface<bool>
{
};

INSTANTIATE_TEST_SUITE_P (ReplyAndFailure, FollowRequest, ::testing::Bool ());

TEST_P (FollowRequest, ObserverFollowsRelocatedInstanceSpotAndInvalidatesRouteCache)
{
    ASSERT_NO_FATAL_FAILURE (start_source ());
    ASSERT_NO_FATAL_FAILURE (start_target ());
    host_t observer;
    {
        // Client-only role keeps relocation strictly targeting target_rid.
        auto &options = observer.app.add_zlink_framework ();
        options.add_location_store (locations);
        options.add_relocation_store (relocations);
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::client)
          .set_routing_id (zlink::routing_id_t::from ("instance-observer"))
          .listen ("tcp://127.0.0.1:0");
    }
    ASSERT_TRUE (observer.start ());
    auto observer_services = observer.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (observe ([&] {
        return observer_services.get_required<fw::route_mesh_runtime_t> ()
                 .snapshot (mesh_name)
                 ->ready_peer_count
               == 2;
    }));
    auto observer_spot =
      fw::detail::spot_node_runtime_t::from (observer.app.advanced ().zlink (), mesh_name);
    ASSERT_TRUE (observer_spot);
    auto &observer_resolver =
      observer_services.get_required<fw::runtime::store_location_resolvers_t> ();
    struct invalidation_spy_t final : fw::runtime::spot_address_resolver_t
    {
        explicit invalidation_spy_t (fw::runtime::spot_address_resolver_t &inner) : inner (inner) {}
        fw::task_t<std::optional<fw::runtime::spot_address_t>>
        resolve_spot_address (std::string mesh, std::string spot) override
        {
            return inner.resolve_spot_address (std::move (mesh), std::move (spot));
        }
        fw::task_t<std::optional<fw::runtime::spot_address_t>>
        resolve_spot_address (std::string mesh, std::string spot, bool instance_intent) override
        {
            return inner.resolve_spot_address (std::move (mesh), std::move (spot), instance_intent);
        }
        void invalidate_spot_address (std::string_view spot) override
        {
            inner.invalidate_spot_address (spot);
        }
        bool
        invalidate_spot_address_if_matches (std::string_view spot,
                                            const fw::runtime::spot_address_t &expected) override
        {
            const bool removed = inner.invalidate_spot_address_if_matches (spot, expected);
            if (removed) {
                std::lock_guard lock (mutex);
                invalidated.push_back (expected);
                changed.notify_all ();
            }
            return removed;
        }
        void invalidate_all_routes_after_store_recovery () override
        {
            inner.invalidate_all_routes_after_store_recovery ();
        }

        fw::runtime::spot_address_resolver_t &inner;
        std::mutex mutex;
        std::condition_variable changed;
        std::vector<fw::runtime::spot_address_t> invalidated;
    };
    auto spy = std::make_shared<invalidation_spy_t> (observer_resolver);
    observer_spot->bind_spot_location_resolver (spy);
    auto observer_native = observer_spot->native_node ();
    ASSERT_TRUE (observer_native);
    std::mutex notices_mutex;
    std::condition_variable notices_changed;
    std::vector<wire::message_follow_notice_t> notices;
    observer_native->configure_message_follow_handler (
      [&, observer_spot] (const wire::message_follow_notice_t &notice) mutable {
          {
              std::lock_guard lock (notices_mutex);
              notices.push_back (notice);
              notices_changed.notify_all ();
          }
          observer_spot->invalidate_message_follow_route (notice);
      });
    fw::test::scope_exit_t reset_notice_handler ([observer_native, observer_spot] {
        observer_native->configure_message_follow_handler (
          [observer_spot] (const wire::message_follow_notice_t &notice) mutable {
              observer_spot->invalidate_message_follow_route (notice);
          });
    });
    auto observer_client = observer.app.advanced ().zlink ().route_client (
      observer_services.get_required<fw::serializer_registry_t> ());
    ASSERT_TRUE (observer_client.send_to_spot (spot_id, event_t{5}).async ().result ());
    const auto before = observer_client.request_to_spot (spot_id, request_t{})
                          .timeout (wait_budget)
                          .async<reply_t> ()
                          .result ();
    ASSERT_TRUE (before) << (before.error () ? before.error ()->what () : "");
    ASSERT_EQ (before.value ().value, 5);

    // Malformed target fences must be rejected before cache invalidation.
    const auto cached_before_move =
      observer_resolver.resolve_spot_address ({}, spot_id, true).result ();
    ASSERT_TRUE (cached_before_move && cached_before_move.value ());
    const wire::spot_route_fence_t valid_source_fence{
      spot_id,
      cached_before_move.value ()->object_generation,
      cached_before_move.value ()->node_rid.to_bytes (),
      cached_before_move.value ()->node_generation,
      cached_before_move.value ()->authority_owner_generation,
      static_cast<std::uint64_t> (cached_before_move.value ()->owner.lease_generation)};
    const wire::spot_route_fence_t valid_target_fence{
      spot_id,
      valid_source_fence.object_generation,
      zlink::routing_id_t::from (target_rid).to_bytes (),
      valid_source_fence.target_node_generation + 1,
      valid_source_fence.authority_owner_generation + 1,
      valid_source_fence.owner_lease_generation + 1};
    {
        auto missing_rid = valid_target_fence;
        missing_rid.target_node_routing_id.clear ();
        observer_spot->invalidate_message_follow_route (
          {valid_source_fence, missing_rid, 1, 1, 1, {1, 1}, 1});
        auto zero_node_gen = valid_target_fence;
        zero_node_gen.target_node_generation = 0;
        observer_spot->invalidate_message_follow_route (
          {valid_source_fence, zero_node_gen, 1, 1, 1, {1, 1}, 1});
        auto zero_lease_gen = valid_target_fence;
        zero_lease_gen.owner_lease_generation = 0;
        observer_spot->invalidate_message_follow_route (
          {valid_source_fence, zero_lease_gen, 1, 1, 1, {1, 1}, 1});
        std::lock_guard lock (spy->mutex);
        EXPECT_TRUE (spy->invalidated.empty ());
    }

    ASSERT_NO_FATAL_FAILURE (relocate ());
    ASSERT_TRUE (target_spot);
    const auto first = observer_client.request_to_spot (spot_id, request_t{GetParam () ? -1 : 0})
                         .timeout (wait_budget)
                         .async<reply_t> ()
                         .result ();
    if (GetParam ()) {
        ASSERT_FALSE (first);
        EXPECT_EQ (first.error_kind (), fw::framework_error_kind_t::not_found);
    } else {
        ASSERT_TRUE (first) << (first.error () ? first.error ()->what () : "");
        EXPECT_EQ (first.value ().value, 5);
    }
    EXPECT_EQ (target_spot->requests.load (), 1u);
    {
        std::unique_lock lock (notices_mutex);
        ASSERT_TRUE (
          notices_changed.wait_for (lock, wait_budget, [&] { return !notices.empty (); }));
        const auto &notice = notices.front ();
        const auto *source_fence = std::get_if<wire::spot_route_fence_t> (&notice.source);
        const auto *target_fence = std::get_if<wire::spot_route_fence_t> (&notice.target);
        ASSERT_NE (source_fence, nullptr);
        ASSERT_NE (target_fence, nullptr);
        EXPECT_EQ (source_fence->spot_id, spot_id);
        EXPECT_EQ (source_fence->target_node_routing_id,
                   zlink::routing_id_t::from (source_rid).to_bytes ());
        EXPECT_NE (source_fence->object_generation, 0u);
        EXPECT_NE (source_fence->target_node_generation, 0u);
        EXPECT_NE (source_fence->authority_owner_generation, 0u);
        EXPECT_NE (source_fence->owner_lease_generation, 0u);
        EXPECT_EQ (target_fence->spot_id, spot_id);
        EXPECT_EQ (target_fence->object_generation, source_fence->object_generation);
        EXPECT_EQ (target_fence->target_node_routing_id,
                   zlink::routing_id_t::from (target_rid).to_bytes ());
        EXPECT_NE (target_fence->target_node_generation, 0u);
        EXPECT_GT (target_fence->authority_owner_generation,
                   source_fence->authority_owner_generation);
        EXPECT_NE (target_fence->owner_lease_generation, 0u);
        EXPECT_EQ (notice.hop_count, 1u);
        EXPECT_EQ (notice.queued_messages, 1u);
        EXPECT_GT (notice.queued_bytes, 0u);
        EXPECT_TRUE (notice.original_operation.high != 0 || notice.original_operation.low != 0);
        EXPECT_NE (notice.original_reply_route_id, 0u);
    }
    {
        std::unique_lock lock (spy->mutex);
        ASSERT_TRUE (
          spy->changed.wait_for (lock, wait_budget, [&] { return !spy->invalidated.empty (); }));
        const auto &expected = spy->invalidated.front ();
        EXPECT_EQ (expected.spot_id, spot_id);
        EXPECT_EQ (expected.node_rid.to_string (), source_rid);
        EXPECT_NE (expected.node_generation, 0u);
        EXPECT_NE (expected.object_generation, 0u);
        EXPECT_NE (expected.authority_owner_generation, 0u);
        EXPECT_GT (expected.owner.lease_generation, 0);
    }
    const auto reads_before_second = locations->authority_reads.load ();
    const auto second = observer_client.request_to_spot (spot_id, request_t{})
                          .timeout (wait_budget)
                          .async<reply_t> ()
                          .result ();
    ASSERT_TRUE (second) << (second.error () ? second.error ()->what () : "");
    EXPECT_EQ (second.value ().value, 5);
    EXPECT_EQ (target_spot->requests.load (), 2u);
    // Route cache invalidation forces the next request to re-read authority.
    EXPECT_GT (locations->authority_reads.load (), reads_before_second);
    const auto resolved = observer_resolver.resolve_spot_address ({}, spot_id, true).result ();
    ASSERT_TRUE (resolved && resolved.value ());
    EXPECT_EQ (resolved.value ()->node_rid.to_string (), target_rid);
}
}
