/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/owner_lease_options.hpp"

#include <gtest/gtest.h>
#include "../support/host_lifecycle_remote_create_spot.hpp"
#include "../support/host_lifecycle_wait.hpp"

#include <zlink/framework.hpp>
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "service-wire-v1.pb.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace
{
using namespace std::chrono_literals;
using namespace zlink::framework;
using namespace zlink::framework::runtime;
using test::host_lifecycle::configuration_actor_factory_t;
using test::host_lifecycle::configuration_actor_t;
using test::host_lifecycle::degraded_object_message_t;
using test::host_lifecycle::wait_until;

class creation_store_t final : public location_store_t
{
  public:
    in_memory_location_store_t inner;
    std::atomic_int creation_reads{0};
    std::atomic_int creation_writes{0};
    std::atomic_int terminal_writes{0};
    std::atomic_bool pause_write{false};
    task_completion_source_t<void> writing;
    task_completion_source_t<void> release;
    std::mutex mutex;
    store_key_t last_terminal;
    std::atomic_bool defer_commit{false};
    std::optional<store_write_request_t> deferred;
    std::atomic_bool committed_between_reads{false};

    task_t<store_read_result_t> read (store_key_t key) override
    {
        const bool authority = key.value.starts_with (std::string ("authority") + '\0');
        if (authority || key.value.starts_with (std::string ("creation-terminal") + '\0'))
            ++creation_reads;
        auto read = co_await inner.read (std::move (key));
        if (authority) {
            std::optional<store_write_request_t> pending;
            {
                std::lock_guard lock (mutex);
                pending = std::exchange (deferred, std::nullopt);
            }
            if (pending) {
                EXPECT_TRUE (std::holds_alternative<store_found_t> (read));
                const auto applied = co_await write (std::move (*pending));
                committed_between_reads = std::holds_alternative<store_write_applied_t> (applied);
            }
        }
        co_return read;
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        std::optional<store_key_t> terminal;
        bool creation_mutation = false;
        for (const auto &mutation : request.mutations) {
            if (const auto *put = std::get_if<store_put_t> (&mutation)) {
                if (put->key.value.starts_with (std::string ("authority") + '\0')
                    || put->key.value.starts_with (std::string ("creation-terminal") + '\0'))
                    creation_mutation = true;
                if (put->key.value.starts_with (std::string ("creation-terminal") + '\0'))
                    terminal = put->key;
            }
        }
        if (creation_mutation)
            ++creation_writes;
        if (terminal && defer_commit.exchange (false)) {
            std::lock_guard lock (mutex);
            deferred = std::move (request);
            throw framework_exception_t (framework_error_kind_t::unavailable, "Write pending");
        }
        if (terminal && pause_write.exchange (false)) {
            writing.complete (result_t<void>::success ());
            co_await release.task ();
        }
        auto result = co_await inner.write (std::move (request));
        if (terminal && std::holds_alternative<store_write_applied_t> (result)) {
            std::lock_guard lock (mutex);
            last_terminal = *terminal;
            ++terminal_writes;
        }
        co_return result;
    }
    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return inner.scan (std::move (request));
    }
};

enum class reply_case_t
{
    normal,
    approve,
    reject,
    empty_protobuf_accept,
    empty_protobuf_reject,
    large_accept,
    large_reject,
    encode_accept,
    encode_reject
};

template <class Response> Response creation_reply (reply_case_t scenario)
{
    switch (scenario) {
        case reply_case_t::large_accept:
            return Response::accept (std::string (1024 * 1024, 'x'));
        case reply_case_t::large_reject:
            return Response::reject (std::string (1024 * 1024, 'x'));
        case reply_case_t::encode_accept:
            return Response::accept (std::numeric_limits<double>::infinity ());
        case reply_case_t::encode_reject:
            return Response::reject (std::numeric_limits<double>::infinity ());
        case reply_case_t::approve:
            return Response::accept (std::string ("approved"));
        case reply_case_t::reject:
            return Response::reject (std::string ("declined"));
        case reply_case_t::empty_protobuf_accept:
            return Response::accept (service::v1::CreationOperationTerminalV2{});
        case reply_case_t::empty_protobuf_reject:
            return Response::reject (service::v1::CreationOperationTerminalV2{});
        case reply_case_t::normal:
            return Response::accept ();
    }
    throw std::logic_error ("Unknown creation reply");
}

class creation_entry_t final : public entry_spot_t<configuration_actor_t>
{
  public:
    creation_entry_t (entry_spot_context_t context, std::atomic<reply_case_t> &scenario) :
        _context (std::move (context)), _scenario (scenario)
    {
    }
    entry_spot_context_t &context () noexcept override { return _context; }
    const entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_request<&creation_entry_t::echo> ();
    }
    degraded_object_message_t
    echo (configuration_actor_t &, message_context_t &, const degraded_object_message_t &message)
    {
        return {message.value + 1};
    }
    task_t<actor_create_response_t> on_create_actor (configuration_actor_t &,
                                                     const message_t &) override
    {
        co_return creation_reply<actor_create_response_t> (
          _scenario.exchange (reply_case_t::normal));
    }
    task_t<void> on_actor_joined (configuration_actor_t &) override { co_return; }
    task_t<void> on_leave_actor (configuration_actor_t &) override { co_return; }

  private:
    entry_spot_context_t _context;
    std::atomic<reply_case_t> &_scenario;
};

class creation_room_t final : public spot_t<configuration_actor_t>
{
  public:
    creation_room_t (spot_context_t context, std::atomic<reply_case_t> &scenario) :
        _context (std::move (context)), _scenario (scenario)
    {
    }
    spot_context_t &context () noexcept override { return _context; }
    const spot_context_t &context () const noexcept override { return _context; }
    void configure () override {}
    task_t<spot_create_response_t> on_create (const message_t &) override
    {
        co_return creation_reply<spot_create_response_t> (
          _scenario.exchange (reply_case_t::normal));
    }
    task_t<void> on_initialize () override { co_return; }
    task_t<spot_actor_join_result_t> on_actor_join (std::string_view, const message_t &) override
    {
        co_return spot_actor_join_result_t::reject ();
    }
    task_t<void> on_actor_joined (configuration_actor_t &) override { co_return; }
    task_t<void> on_leave_actor (configuration_actor_t &) override { co_return; }

  private:
    spot_context_t _context;
    std::atomic<reply_case_t> &_scenario;
};

struct creation_host_t
{
    std::atomic<reply_case_t> scenario{reply_case_t::normal};
    app_t app = app_t::create ();
    std::thread runner;

    creation_host_t (std::shared_ptr<creation_store_t> store, std::string rid)
    {
        app.add_zlink_framework ([this, store, rid] (zlink_framework_options_t &options) {
            options.add_location_store (store);
            options.configure_locations ().owner_lease_renew_interval = 10ms;
            options.configure_locations ().owner_lease_fencing_margin =
              zlink::framework::test::short_owner_lease_fencing_margin;
            options.configure_locations ().polling_interval = 10ms;
            auto mesh = options.add_route_mesh ("creation");
            mesh.set_object_role (object_role_t::server)
              .set_routing_id (zlink::routing_id_t::from (rid))
              .listen ("tcp://127.0.0.1:0")
              .add_entry_spot<creation_entry_t> ([this] (entry_spot_context_t context) {
                  return std::make_shared<creation_entry_t> (std::move (context), scenario);
              })
              .add_actor_factory<configuration_actor_t, configuration_actor_factory_t> (
                "player", std::make_shared<configuration_actor_factory_t> (),
                [] (auto &factory) { factory.recreate_on_relocation (); });
            mesh.add_spot_factory<creation_room_t> (
              "room",
              [this] (spot_context_t context) {
                  return std::make_shared<creation_room_t> (std::move (context), scenario);
              },
              [] (auto &factory) { factory.recreate_on_relocation (); });
        });
        runner = std::thread ([this] {
            char name[] = "creation";
            char *args[] = {name, nullptr};
            app.run (1, args);
        });
    }
    bool ready ()
    {
        return wait_until ([this] { return app.is_ready (); }, 5s);
    }
    ~creation_host_t ()
    {
        (void) app.shutdown (5s).result ();
        runner.join ();
    }
};

void check_creation_replies (reply_case_t accept, reply_case_t reject)
{
    auto store = std::make_shared<creation_store_t> ();
    creation_host_t host (store, "creator");
    ASSERT_TRUE (host.ready ());
    auto services = host.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<actor_manager_t> ();
    auto &spots = services.get_required<spot_manager_t> ();
    provider_location_repository_t repo (store->inner);
    for (const bool actor : {true, false}) {
        for (const auto scenario : {accept, reject}) {
            const std::string id =
              std::string (actor ? "actor-" : "room-") + (scenario == accept ? "a" : "r");
            SCOPED_TRACE (id);
            const auto before = store->terminal_writes.load ();
            const auto prior = repo.list_mesh_nodes ("creation").result ().value ();
            ASSERT_EQ (prior.items.size (), 1u);
            host.scenario = scenario;
            if (actor) {
                auto result =
                  actors.get_or_create (actor_id_t (id), "player").timeout (5s).async ().result ();
                EXPECT_FALSE (result);
                if (!result)
                    EXPECT_EQ (result.error_kind (), framework_error_kind_t::internal_failure);
            } else {
                auto result =
                  spots.get_or_create (spot_id_t (id), "room").timeout (5s).async ().result ();
                EXPECT_FALSE (result);
                if (!result)
                    EXPECT_EQ (result.error_kind (), framework_error_kind_t::internal_failure);
            }
            EXPECT_EQ (host.scenario.load (), reply_case_t::normal);
            EXPECT_EQ (store->terminal_writes.load (), before + 1);
            store_key_t terminal_key;
            {
                std::lock_guard lock (store->mutex);
                terminal_key = store->last_terminal;
            }
            if (store->terminal_writes.load () > before) {
                const auto read = store->inner.read (terminal_key).result ().value ();
                ASSERT_TRUE (std::holds_alternative<store_found_t> (read));
                const auto &bytes = std::get<store_found_t> (read).value.bytes;
                service::v1::CreationOperationTerminalV2 decoded;
                ASSERT_TRUE (
                  decoded.ParseFromArray (bytes.data (), static_cast<int> (bytes.size ())));
                EXPECT_EQ (decoded.terminal_result (),
                           service::v1::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR);
                EXPECT_FALSE (decoded.has_creation ());
                EXPECT_EQ (decoded.failure_code (),
                           actor ? service::v1::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED
                                 : service::v1::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED);
            }
            const auto key = actor ? actor_authority_key (id) : spot_authority_key (id);
            EXPECT_TRUE (std::holds_alternative<authority_missing_t> (
              repo.read_authority (key).result ().value ()));
            const auto nodes = repo.list_mesh_nodes ("creation").result ().value ();
            ASSERT_EQ (nodes.items.size (), 1u);
            const auto &capacity = nodes.items.front ().capacity;
            EXPECT_EQ (capacity.actors.active, prior.items.front ().capacity.actors.active);
            EXPECT_EQ (capacity.spots.active, prior.items.front ().capacity.spots.active);
            EXPECT_EQ (capacity.actors.reserved, 0u);
            EXPECT_EQ (capacity.spots.reserved, 0u);
            for (const auto &type : capacity.spot_types)
                EXPECT_EQ (type.usage.reserved, 0u);
            if (actor) {
                auto retry =
                  actors.get_or_create (actor_id_t (id), "player").timeout (5s).async ().result ();
                EXPECT_TRUE (retry
                             && std::holds_alternative<actor_create_created_t> (retry.value ()));
            } else {
                auto retry =
                  spots.get_or_create (spot_id_t (id), "room").timeout (5s).async ().result ();
                EXPECT_TRUE (retry && retry.value ().state == spot_create_state_t::created);
            }
            EXPECT_EQ (store->terminal_writes.load (), before + 2);
            const auto ready = repo.read_authority (key).result ().value ();
            ASSERT_TRUE (std::holds_alternative<authority_snapshot_t> (ready));
            EXPECT_EQ (std::get<authority_snapshot_t> (ready).allocation.state,
                       placement_allocation_state_t::active);
        }
    }
}

TEST (CreationTerminalSizeTest, EmptyProtobufReplyPreservedOnAcceptAndReject)
{
    auto store = std::make_shared<creation_store_t> ();
    creation_host_t host (store, "creator");
    ASSERT_TRUE (host.ready ());
    auto services = host.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<actor_manager_t> ();
    auto &spots = services.get_required<spot_manager_t> ();

    // Baseline normal creation (no prior generation) Store call counts.
    const auto actor_reads_before = store->creation_reads.load ();
    const auto actor_writes_before = store->creation_writes.load ();
    host.scenario = reply_case_t::normal;
    const auto plain_actor =
      actors.get_or_create (actor_id_t ("plain-actor"), "player").timeout (5s).async ().result ();
    ASSERT_TRUE (plain_actor);
    const auto *plain_created = std::get_if<actor_create_created_t> (&plain_actor.value ());
    ASSERT_NE (plain_created, nullptr);
    EXPECT_FALSE (plain_created->reply.has_value ());
    const auto actor_reads = store->creation_reads.load () - actor_reads_before;
    const auto actor_writes = store->creation_writes.load () - actor_writes_before;

    const auto spot_reads_before = store->creation_reads.load ();
    const auto spot_writes_before = store->creation_writes.load ();
    host.scenario = reply_case_t::normal;
    const auto plain_spot =
      spots.get_or_create (spot_id_t ("plain-room"), "room").timeout (5s).async ().result ();
    ASSERT_TRUE (plain_spot);
    EXPECT_EQ (plain_spot.value ().state, spot_create_state_t::created);
    EXPECT_FALSE (plain_spot.value ().reply.has_value ());
    const auto spot_reads = store->creation_reads.load () - spot_reads_before;
    const auto spot_writes = store->creation_writes.load () - spot_writes_before;

    std::printf ("NORMAL_CREATION_STORE_CALLS actor_reads=%d actor_writes=%d spot_reads=%d "
                 "spot_writes=%d\n",
                 actor_reads, actor_writes, spot_reads, spot_writes);

    // 0-byte protobuf reply on Actor reject & accept.
    host.scenario = reply_case_t::empty_protobuf_reject;
    const auto rejected_actor =
      actors.get_or_create (actor_id_t ("empty-actor"), "player").timeout (5s).async ().result ();
    ASSERT_TRUE (rejected_actor);
    const auto *declined_actor = std::get_if<actor_create_rejected_t> (&rejected_actor.value ());
    ASSERT_NE (declined_actor, nullptr);
    ASSERT_TRUE (declined_actor->reply.has_value ());
    EXPECT_TRUE (declined_actor->reply->empty ());
    EXPECT_NO_THROW (
      (void) declined_actor->reply->decode<service::v1::CreationOperationTerminalV2> ());

    host.scenario = reply_case_t::empty_protobuf_accept;
    const auto accepted_actor =
      actors.get_or_create (actor_id_t ("empty-actor"), "player").timeout (5s).async ().result ();
    ASSERT_TRUE (accepted_actor);
    const auto *created_actor = std::get_if<actor_create_created_t> (&accepted_actor.value ());
    ASSERT_NE (created_actor, nullptr);
    ASSERT_TRUE (created_actor->reply.has_value ());
    EXPECT_TRUE (created_actor->reply->empty ());
    EXPECT_NO_THROW (
      (void) created_actor->reply->decode<service::v1::CreationOperationTerminalV2> ());
}

TEST (CreationTerminalSizeTest, OversizedResultRecordsFailedOnceReleasesAndAllowsFreshCreate)
{
    check_creation_replies (reply_case_t::large_accept, reply_case_t::large_reject);
}

TEST (CreationTerminalSizeTest, UnencodableAcceptAndRejectBecomeTypedFailedOnceAndAllowRetry)
{
    check_creation_replies (reply_case_t::encode_accept, reply_case_t::encode_reject);
}

TEST (CreationTerminalSizeTest, EntrySpotReturnsApprovalAndRejectionPayloads)
{
    auto store = std::make_shared<creation_store_t> ();
    creation_host_t host (store, "creator");
    ASSERT_TRUE (host.ready ());
    auto services = host.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<actor_manager_t> ();
    const actor_id_t id ("applicant");
    host.scenario = reply_case_t::reject;
    const auto rejected =
      actors.get_or_create (id, "player").timeout (5s).async ().result ().value ();
    const auto *declined = std::get_if<actor_create_rejected_t> (&rejected);
    ASSERT_TRUE (declined && declined->reply);
    EXPECT_EQ (declined->reply->decode<std::string> (), "declined");
    store->defer_commit = true;
    host.scenario = reply_case_t::approve;
    const auto accepted =
      actors.get_or_create (id, "player").timeout (5s).async ().result ().value ();
    const auto *created = std::get_if<actor_create_created_t> (&accepted);
    ASSERT_TRUE (created && created->reply);
    EXPECT_EQ (created->reply->decode<std::string> (), "approved");
    EXPECT_TRUE (store->committed_between_reads.load ());
    EXPECT_EQ (store->terminal_writes.load (), 2);
    auto &client = services.get_required<actor_client_t> ();
    auto reply = client.request (id, degraded_object_message_t{41})
                   .timeout (5s)
                   .async<degraded_object_message_t> ()
                   .result ();
    ASSERT_TRUE (reply);
    EXPECT_EQ (reply.value ().value, 42);
}

TEST (LocalCreationAdmissionTest, EvaluatesAfterArgValidationAndBeforeStoreRead)
{
    auto store = std::make_shared<creation_store_t> ();
    creation_host_t host (store, "local");
    ASSERT_TRUE (host.ready ());
    auto services = host.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<actor_manager_t> ();
    auto &spots = services.get_required<spot_manager_t> ();
    auto node = detail::spot_node_runtime_t::from (host.app.advanced ().zlink (), "creation");
    ASSERT_TRUE (node);
    const auto original = node->weak_state ().lock ()->host_lifecycle;
    const std::string oversized (1024 * 1024 + 1, 'x');
    for (auto phase : {framework_runtime_state_t::relocating, framework_runtime_state_t::relocated,
                       framework_runtime_state_t::draining}) {
        node->bind_host_lifecycle ([phase] {
            detail::host_lifecycle_snapshot_t state;
            state.phase = phase;
            return state;
        });
        const auto expected = phase == framework_runtime_state_t::draining
                                ? framework_error_kind_t::shutting_down
                                : framework_error_kind_t::unavailable;
        const auto before = store->creation_reads.load ();
        EXPECT_EQ (actors.get_or_create (actor_id_t ("player"), "player")
                     .creation_request (oversized)
                     .async ()
                     .result ()
                     .error_kind (),
                   framework_error_kind_t::invalid_operation);
        EXPECT_EQ (spots.get_or_create (spot_id_t ("room"), "room")
                     .creation_request (oversized)
                     .async ()
                     .result ()
                     .error_kind (),
                   framework_error_kind_t::invalid_operation);
        EXPECT_EQ (
          actors.get_or_create (actor_id_t ("player"), "player").async ().result ().error_kind (),
          expected);
        EXPECT_EQ (
          spots.get_or_create (spot_id_t ("room"), "room").async ().result ().error_kind (),
          expected);
        EXPECT_EQ (store->creation_reads.load (), before);
    }
    node->bind_host_lifecycle (original);
    const auto before = store->creation_reads.load ();
    EXPECT_TRUE (actors.get_or_create (actor_id_t ("player"), "player").async ().result ());
    EXPECT_GT (store->creation_reads.load (), before);
}

TEST (ActorRelocationContractTest, RelocatedActorAcceptsMessagesWithoutPreReadyRejection)
{
    auto store = std::make_shared<creation_store_t> ();
    creation_host_t source (store, "before");
    ASSERT_TRUE (source.ready ());
    auto services = source.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<actor_manager_t> ();
    const actor_id_t id ("relocated");
    ASSERT_TRUE (actors.get_or_create (id, "player").timeout (5s).async ().result ());
    creation_host_t target (store, "after");
    ASSERT_TRUE (target.ready ());
    auto moved = source.app.relocate ({.mode = relocation_mode_t::planned_maintenance}).result ();
    ASSERT_TRUE (moved);
    ASSERT_EQ (moved.value ().outcome, relocation_outcome_t::relocated);
    provider_location_repository_t repo (store->inner);
    auto read = repo.read_authority (actor_authority_key (id.value ())).result ().value ();
    ASSERT_EQ (std::get<authority_snapshot_t> (read).allocation.target.node_rid.value (), "after");
    auto &client = services.get_required<actor_client_t> ();
    auto reply = client.request (id, degraded_object_message_t{41})
                   .timeout (5s)
                   .async<degraded_object_message_t> ()
                   .result ();
    ASSERT_TRUE (reply);
    EXPECT_EQ (reply.value ().value, 42);
}

TEST (TargetReservationTest, LocalActorDeadlineBoundsOnlyTheCaller)
{
    auto store = std::make_shared<creation_store_t> ();
    creation_host_t host (store, "creator");
    ASSERT_TRUE (host.ready ());
    auto services = host.app.advanced ().services ().build_provider ();
    auto &actors = services.get_required<actor_manager_t> ();
    const actor_id_t id ("delayed");
    store->pause_write = true;
    auto writing = store->writing.task ();
    constexpr auto caller_timeout = 3s;
    auto creating = actors.create (id, "player").timeout (caller_timeout).async ();
    EXPECT_TRUE (wait_until ([&] { return writing.await_ready () || creating.await_ready (); },
                             caller_timeout + 2s));
    EXPECT_TRUE (writing.await_ready ());
    EXPECT_TRUE (wait_until ([&] { return creating.await_ready (); }, caller_timeout + 2s));
    EXPECT_EQ (store->terminal_writes.load (), 0);
    store->release.complete (result_t<void>::success ());
    auto result = creating.result ();
    ASSERT_FALSE (result);
    EXPECT_EQ (result.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_TRUE (wait_until ([&] { return store->terminal_writes.load () == 1; }, 2s));
    auto &client = services.get_required<actor_client_t> ();
    auto reply = client.request (id, degraded_object_message_t{41})
                   .timeout (5s)
                   .async<degraded_object_message_t> ()
                   .result ();
    ASSERT_TRUE (reply);
    EXPECT_EQ (reply.value ().value, 42);
}
} // namespace
