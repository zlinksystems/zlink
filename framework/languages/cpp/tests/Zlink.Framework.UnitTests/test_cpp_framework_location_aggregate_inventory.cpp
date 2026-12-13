/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/aggregate_authority_payload.hpp"
#include "runtime/locations/aggregate_inventory.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_store_limits.hpp"
#include "runtime/locations/location_store_write.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "../support/location_aggregate_fixture.hpp"
#include "../support/scope_exit.hpp"

#include <gtest/gtest.h>

#include <functional>
#include <set>
#include <stop_token>
#include <type_traits>

namespace zlink::framework::runtime
{
struct provider_location_repository_test_access_t
{
    static store_key_t key_authority (std::string_view value)
    {
        return provider_location_repository_t::key_authority (value);
    }
};
} // namespace zlink::framework::runtime

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::runtime;
using zlink::framework::test::opaque_store::bytes;
using namespace std::chrono_literals;

class observed_inventory_store_t final : public location_store_t
{
  public:
    task_t<store_read_result_t> read (store_key_t key) override
    {
        if (interrupted_read && key.value == *interrupted_read) {
            interrupted_read.reset ();
            co_return result_t<store_read_result_t>::failure (
              framework_error_kind_t::internal_failure, "interrupted write reconciliation");
        }
        auto row = co_await inner.read (key);
        if (pause_after_read && key.value == pause_after_read->value) {
            pause_after_read.reset ();
            read_paused.complete (result_t<void>::success ());
            co_await resume_read.task ();
        }
        co_return row;
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return inner.scan (std::move (request));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        if (before_first_write)
            std::exchange (before_first_write, nullptr) ();
        if (!seeded && (seed_identical_on_first_write || seed_different_on_first_write)) {
            const auto first = std::find_if (request.mutations.begin (), request.mutations.end (),
                                             [] (const auto &mutation) {
                                                 return std::holds_alternative<store_put_t> (
                                                   mutation);
                                             });
            if (first != request.mutations.end ()) {
                const auto &put = std::get<store_put_t> (*first);
                auto value = put.bytes;
                if (seed_different_on_first_write && !value.empty ())
                    value.front () = static_cast<std::byte> (
                      std::to_integer<unsigned int> (value.front ()) ^ 0x01u);
                const auto seeded_write = inner.write (
                  {{store_missing_condition_t{put.key}},
                   {store_put_t{put.key, value, std::nullopt}}})
                                            .result ()
                                            .value ();
                if (!std::holds_alternative<store_write_applied_t> (seeded_write))
                    throw std::runtime_error ("failed to seed inventory conflict");
                seeded = true;
            }
        }
        bool interrupt = false;
        bool is_reservation = false;
        for (const auto &mutation : request.mutations) {
            if (const auto *put = std::get_if<store_put_t> (&mutation);
                put && interrupt_after_put && put->key.value == *interrupt_after_put)
                interrupt = true;
            if (const auto *put = std::get_if<store_put_t> (&mutation);
                put && cancel_after_reservation
                && put->key.value.starts_with ("zlink:v11:aggregate:"))
                is_reservation = true;
            if (const auto *removed = std::get_if<store_delete_t> (&mutation);
                removed
                && (removed->key.value.starts_with ("zlink:v11:aggregate-inventory:")
                    || removed->key.value.starts_with ("zlink:v11:aggregate:")))
                deletion_order.push_back (removed->key.value);
        }
        write_requests.push_back (request);
        auto written = co_await inner.write (std::move (request));
        if (is_reservation && std::holds_alternative<store_write_applied_t> (written))
            std::exchange (cancel_after_reservation, nullptr)->request_stop ();
        if (interrupt && std::holds_alternative<store_write_applied_t> (written)) {
            // Simulate interruption after the Store applied the write and before
            // the repository could reconcile the missing response.
            interrupted_read = std::exchange (interrupt_after_put, std::nullopt);
            co_return result_t<store_write_result_t>::failure (
              framework_error_kind_t::internal_failure, "interrupted after aggregate write");
        }
        co_return written;
    }

    in_memory_location_store_t inner;
    std::vector<store_write_request_t> write_requests;
    std::vector<std::string> deletion_order;
    bool seed_identical_on_first_write = false;
    bool seed_different_on_first_write = false;
    bool seeded = false;
    std::stop_source *cancel_after_reservation = nullptr;
    std::function<void ()> before_first_write;
    std::optional<std::string> interrupt_after_put;
    std::optional<std::string> interrupted_read;
    std::optional<store_key_t> pause_after_read;
    task_completion_source_t<void> read_paused;
    task_completion_source_t<void> resume_read;
};

class LocationAggregateInventory : public zlink::framework::test::location_aggregate_fixture_t
{
  protected:
    void replace_progress (location_repository_t &repository,
                           aggregate_participant_t &participant,
                           authority_aggregate_codec::json_t progress)
    {
        auto snapshot = current (repository, participant.key);
        authority_put_t put{snapshot.payload};
        put.replace_aggregate = authority_aggregate_codec::replace (snapshot.aggregate, progress);
        const auto changed =
          repository
            .compare_exchange_authority (participant.key, snapshot.store_version, std::move (put))
            .result ()
            .value ();
        ASSERT_TRUE (std::holds_alternative<authority_stored_t> (changed));
        participant.expected_store_version =
          std::get<authority_stored_t> (changed).snapshot.store_version;
    }

    void reject_unprojectable_relocation (location_repository_t &repository,
                                          placement_object_kind_t invalid_kind)
    {
        auto request = make_request (repository);
        actor_authority_payload_t actor;
        actor.stable_type = "player";
        actor.current_spot_id = "spot";
        actor.current_spot_generation = 1;
        set_authority_owner_location (actor, source);
        if (invalid_kind != placement_object_kind_t::actor) {
            for (std::size_t index = 0; index != 2; ++index) {
                actor.actor_id = index == 0 ? "actor-a" : "actor-b";
                request.participants[index].authority_payload =
                  encode_actor_authority_payload (actor);
            }
        }
        auto &representative = request.participants.back ();
        if (invalid_kind != placement_object_kind_t::user_spot) {
            user_spot_authority_payload_t spot;
            spot.stable_type = "room";
            spot.spot_id = "spot";
            set_authority_owner_location (spot, source);
            representative.authority_payload = encode_user_spot_authority_payload (spot);
        }
        auto coordinator = position (source);
        coordinator["expectedStoreVersion"] = representative.expected_store_version;
        auto destination = position (target);
        destination["attemptGeneration"] = "1";
        replace_progress (repository, representative,
                          {{"relocationId", aggregate_inventory::uuid (request.aggregate_id)},
                           {"phase", "prepared"},
                           {"source", position (source)},
                           {"target", destination},
                           {"coordinator", coordinator},
                           {"sourceInventorySha256", std::string (64, '0')},
                           {"applicationVersion", "1"}});
        request.relocation_attempt = aggregate_relocation_attempt_t{representative.key, 1};
        const auto prepared = repository.prepare_aggregate (request).result ().value ();
        ASSERT_TRUE (std::holds_alternative<aggregate_prepared_t> (prepared));
        const auto fence = std::get<aggregate_prepared_t> (prepared).fence;
        const auto result = repository.commit_aggregate (fence).result ();
        EXPECT_FALSE (result);
        if (!result)
            EXPECT_EQ (result.error ()->kind (), framework_error_kind_t::data_lost);
        for (const auto &participant : request.participants) {
            SCOPED_TRACE (participant.key.value);
            const auto found = current (repository, participant.key);
            EXPECT_EQ (found.owner.owner_id, source.owner.owner_id);
            EXPECT_EQ (found.owner.lease_generation, source.owner.lease_generation);
            EXPECT_EQ (found.payload, bytes ("before"));
        }
        EXPECT_EQ (repository.abort_aggregate (fence).result ().value (),
                   aggregate_abort_result_t::aborted);
    }

    static nlohmann::json position (const object_creation_target_t &placement)
    {
        return {{"nodeRid",
                 zlink::routing_id_t::from (std::string (placement.node_rid.value ())).to_hex ()},
                {"nodeGeneration", std::to_string (placement.node_lifecycle_generation)},
                {"ownerId", placement.owner.owner_id},
                {"ownerLeaseGeneration", std::to_string (placement.owner.lease_generation)}};
    }

    void verify_terminal_cleanup (bool commit, bool use_provider)
    {
        observed_inventory_store_t provider;
        provider_location_repository_t persistent (provider);
        in_memory_location_repository_t memory;
        auto &repository = use_provider ? static_cast<location_repository_t &> (persistent)
                                        : static_cast<location_repository_t &> (memory);
        auto request = make_request (repository);
        auto &first = request.participants[0];
        auto &second = request.participants[1];
        auto &representative = request.participants[2];
        const auto id = aggregate_inventory::uuid (request.aggregate_id);
        for (auto *participant : {&first, &representative}) {
            auto coordinator = position (source);
            coordinator["expectedStoreVersion"] = participant->expected_store_version;
            auto destination = position (target);
            destination["attemptGeneration"] = "1";
            replace_progress (repository, *participant,
                              {{"relocationId", id},
                               {"phase", "prepared"},
                               {"source", position (source)},
                               {"target", destination},
                               {"coordinator", coordinator},
                               {"sourceInventorySha256", std::string (64, '0')},
                               {"applicationVersion", "1"}});
        }
        const auto tree = aggregate_inventory::build_tree (request.participants);
        const auto digest = tree.root.at ("digestSha256").get<std::string> ();
        ASSERT_TRUE (
          repository
            .seal_relocation_inventory ({request.aggregate_id, request.aggregate_generation},
                                        digest, request.participants)
            .result ()
            .value ());
        const auto prepared = repository.prepare_aggregate (request).result ().value ();
        ASSERT_TRUE (std::holds_alternative<aggregate_prepared_t> (prepared));
        const auto fence = std::get<aggregate_prepared_t> (prepared).fence;
        if (commit)
            ASSERT_EQ (repository.commit_aggregate (fence).result ().value (),
                       aggregate_commit_result_t::committed);
        else
            ASSERT_EQ (repository.abort_aggregate (fence).result ().value (),
                       aggregate_abort_result_t::aborted);

        replace_progress (repository, representative, nullptr);
        ASSERT_TRUE (repository.delete_relocation_inventory (fence).result ().value ());
        EXPECT_TRUE (repository.read_aggregate_participants (fence).result ().value ());
        EXPECT_TRUE (provider.deletion_order.empty ());
        const auto still_in_progress = current (repository, first.key);
        ASSERT_TRUE (still_in_progress.aggregate && still_in_progress.aggregate->relocation);
        EXPECT_EQ (still_in_progress.aggregate->relocation->relocation_id, id);

        replace_progress (repository, first, nullptr);
        std::optional<task_t<authority_read_result_t>> pending_read;
        zlink::framework::test::scope_exit_t release_read ([&] {
            if (pending_read) {
                provider.resume_read.complete (result_t<void>::success ());
                (void) pending_read->result ();
            }
        });
        if (use_provider) {
            // Observe a raw marker just before its terminal aggregate records are retired.
            provider.pause_after_read =
              store_key_t{std::string ("authority\0actor\0", 16) + "actor-b"};
            pending_read.emplace (repository.read_authority (second.key));
            provider.read_paused.task ().result ().value ();
        }
        ASSERT_TRUE (repository.delete_relocation_inventory (fence).result ().value ());
        if (pending_read) {
            release_read.run ();
            const auto observed = pending_read->result ().value ();
            ASSERT_TRUE (std::holds_alternative<authority_snapshot_t> (observed));
            EXPECT_EQ (std::get<authority_snapshot_t> (observed).payload,
                       bytes (commit ? "after" : "before"));
        }
        EXPECT_FALSE (repository.read_aggregate_participants (fence).result ().value ());
        EXPECT_FALSE (repository.read_relocation_inventory (fence, digest).result ().value ());
        for (const auto &participant : {first, second, representative}) {
            const auto snapshot = current (repository, participant.key);
            EXPECT_EQ (snapshot.owner.owner_id,
                       commit ? target.owner.owner_id : source.owner.owner_id);
            EXPECT_EQ (snapshot.payload, bytes (commit ? "after" : "before"));
            EXPECT_FALSE (snapshot.aggregate);
        }

        if (use_provider) {
            const auto suffix = aggregate_inventory::key_suffix (fence);
            const auto inventory_prefix = "zlink:v11:aggregate-inventory:" + suffix + ":";
            const auto rows = provider.scan ({inventory_prefix, {}, 10}).result ().value ();
            EXPECT_TRUE (std::get<store_scan_page_t> (rows).items.empty ());
            const auto &deletions = provider.deletion_order;
            ASSERT_EQ (deletions.size (), 9u);
            EXPECT_EQ (deletions.back (), "zlink:v11:aggregate:" + suffix);
            EXPECT_EQ (deletions[deletions.size () - 2], inventory_prefix + "root");
            for (std::size_t index = 0; index + 2 < deletions.size (); ++index)
                EXPECT_TRUE (deletions[index].starts_with (inventory_prefix));
        }
    }
};

std::vector<aggregate_participant_t> batch_test_participants (std::size_t count,
                                                               std::size_t body_bytes)
{
    std::vector<aggregate_participant_t> participants;
    participants.reserve (count);
    for (std::size_t index = 0; index < count; ++index) {
        auto id = std::to_string (index);
        id.insert (0, 6 - std::min<std::size_t> (6, id.size ()), '0');
        id = "inventory-batch-" + id;
        aggregate_participant_t participant;
        participant.key = actor_authority_key (id);
        participant.expected_store_version = "1";
        participant.owner_transition = authority_generation_transition_t::preserve;
        participant.authority_payload.assign (body_bytes, std::byte{0x01});
        participant.membership_mutation.assign (body_bytes, std::byte{0x02});
        participants.push_back (std::move (participant));
    }
    return participants;
}

bool seal_batch_test_inventory (provider_location_repository_t &repository,
                                const std::vector<aggregate_participant_t> &participants)
{
    aggregate_fence_t fence;
    fence.aggregate_id.value[6] = std::byte{0x40};
    fence.aggregate_id.value[8] = std::byte{0x80};
    fence.aggregate_id.value[15] = std::byte{0x26};
    fence.aggregate_generation = 1;
    const auto tree = aggregate_inventory::build_tree (participants);
    return repository
      .seal_relocation_inventory (
        fence, tree.root.at ("digestSha256").get<std::string> (), participants)
      .result ()
      .value ();
}

std::size_t request_unique_keys (const store_write_request_t &request)
{
    std::set<std::string> keys;
    for (const auto &condition : request.conditions)
        std::visit (
          [&] (const auto &value) {
              if constexpr (std::is_same_v<std::decay_t<decltype (value)>,
                                           store_sum_at_most_condition_t>) {
                  for (const auto &key : value.keys)
                      keys.insert (key.value);
              }
              else
                  keys.insert (value.key.value);
          },
          condition);
    for (const auto &mutation : request.mutations)
        std::visit ([&] (const auto &value) { keys.insert (value.key.value); }, mutation);
    return keys.size ();
}

TEST_F (LocationAggregateInventory, ProviderRejectsUnprojectableRelocationPayload)
{
    for (const auto kind : {placement_object_kind_t::actor, placement_object_kind_t::user_spot}) {
        SCOPED_TRACE (static_cast<int> (kind));
        in_memory_location_store_t provider;
        provider_location_repository_t repository (provider);
        reject_unprojectable_relocation (repository, kind);
    }
}

TEST_F (LocationAggregateInventory, InMemoryRejectsUnprojectableRelocationPayload)
{
    for (const auto kind : {placement_object_kind_t::actor, placement_object_kind_t::user_spot}) {
        SCOPED_TRACE (static_cast<int> (kind));
        in_memory_location_repository_t repository;
        reject_unprojectable_relocation (repository, kind);
    }
}

TEST_F (LocationAggregateInventory, InMemoryPreparedReplayChecksNonRepresentativeVersion)
{
    in_memory_location_repository_t repository;
    auto request = make_request (repository);
    auto result = repository.prepare_aggregate (request).result ().value ();
    ASSERT_TRUE (std::holds_alternative<aggregate_prepared_t> (result));
    result = repository.prepare_aggregate (request).result ().value ();
    EXPECT_TRUE (std::holds_alternative<aggregate_already_prepared_t> (result));
    request.participants.front ().prepared_store_version = "different-version";
    result = repository.prepare_aggregate (request).result ().value ();
    EXPECT_TRUE (std::holds_alternative<aggregate_prepare_stale_t> (result));
}

TEST_F (LocationAggregateInventory, InstanceSpotCannotProjectAnAggregateOwnerChange)
{
    in_memory_location_repository_t repository;
    source = publish (repository, "source");
    target = publish (repository, "target");
    instance_spot_authority_payload_t spot;
    spot.stable_type = "instance";
    spot.spot_id = "instance-1";
    set_authority_owner_location (spot, source);
    const auto payload = encode_instance_spot_authority_payload (spot);
    try {
        (void) project_aggregate_authority_payload (payload, placement_object_kind_t::instance_spot,
                                                    target);
        ADD_FAILURE () << "Instance Spot source owner bytes passed aggregate projection";
    }
    catch (const framework_exception_t &error) {
        EXPECT_EQ (error.kind (), framework_error_kind_t::data_lost);
    }
}

TEST_F (LocationAggregateInventory, RetainsTerminalInventoryUntilEveryParticipantClearsProgress)
{
    for (const bool provider : {true, false}) {
        for (const bool commit : {true, false}) {
            SCOPED_TRACE (testing::Message () << "provider=" << provider << " commit=" << commit);
            verify_terminal_cleanup (commit, provider);
        }
    }
}

TEST_F (LocationAggregateInventory, SealsInventoryBeforePreparingClaim)
{
    for (const auto boundary : {"page", "root", "claim"}) {
        SCOPED_TRACE (boundary);
        observed_inventory_store_t provider;
        provider_location_repository_t repository (provider);
        const auto request = make_request (repository);
        const aggregate_fence_t fence{request.aggregate_id, request.aggregate_generation};
        const auto suffix = aggregate_inventory::key_suffix (fence);
        const store_key_t aggregate_key{"zlink:v11:aggregate:" + suffix};
        const auto inventory_prefix = "zlink:v11:aggregate-inventory:" + suffix + ":";
        const store_key_t root_key{inventory_prefix + "root"};
        const std::string_view point (boundary);
        provider.interrupt_after_put = point == "page"   ? inventory_prefix + "page:0:0"
                                       : point == "root" ? root_key.value
                                                         : aggregate_key.value;

        const auto interrupted = repository.prepare_aggregate (request).result ();
        ASSERT_FALSE (interrupted);
        const auto aggregate = provider.read (aggregate_key).result ().value ();
        const auto root = provider.read (root_key).result ().value ();
        EXPECT_EQ (std::holds_alternative<store_found_t> (aggregate), point == "claim");
        EXPECT_EQ (std::holds_alternative<store_found_t> (root), point != "page");
        if (point == "claim") {
            const auto *found = std::get_if<store_found_t> (&aggregate);
            ASSERT_NE (found, nullptr);
            EXPECT_EQ (nlohmann::json::parse (found->value.bytes).at ("state"), "preparing");
        }
        for (const auto &participant : request.participants)
            EXPECT_EQ (current (repository, participant.key).store_version,
                       participant.expected_store_version);

        provider_location_repository_t restarted (provider);
        const auto prepared = restarted.prepare_aggregate (request).result ().value ();
        ASSERT_TRUE (std::holds_alternative<aggregate_prepared_t> (prepared));
        const auto repeated = restarted.prepare_aggregate (request).result ().value ();
        EXPECT_TRUE (std::holds_alternative<aggregate_already_prepared_t> (repeated));
    }
}

TEST_F (LocationAggregateInventory, AbortedRetargetRetryLeavesRemovedInventoryMissing)
{
    observed_inventory_store_t provider;
    provider_location_repository_t repository (provider);
    const auto request = make_request (repository);
    const auto &actor = request.participants.front ();

    std::stop_source cancel;
    provider.cancel_after_reservation = &cancel;
    const auto first = repository
                         .compare_exchange_authority (actor.key, actor.expected_store_version,
                                                      authority_retarget_t{bytes ("moved"), target},
                                                      cancel.get_token ())
                         .result ();
    ASSERT_TRUE (cancel.stop_requested ());
    ASSERT_TRUE (first);
    ASSERT_TRUE (std::holds_alternative<authority_conflict_t> (first.value ()));

    const std::string aggregate_prefix = "zlink:v11:aggregate:";
    const auto aggregates = provider.scan ({aggregate_prefix, {}, 10}).result ().value ();
    const auto &aggregate_rows = std::get<store_scan_page_t> (aggregates).items;
    ASSERT_EQ (aggregate_rows.size (), 1u);
    const auto &aggregate = aggregate_rows.front ();
    ASSERT_EQ (nlohmann::json::parse (aggregate.value.bytes).at ("state"), "aborted");
    const auto inventory_prefix = "zlink:v11:aggregate-inventory:"
                                  + aggregate.key.value.substr (aggregate_prefix.size ()) + ":";
    const auto inventory = provider.scan ({inventory_prefix, {}, 10}).result ().value ();
    const auto &inventory_rows = std::get<store_scan_page_t> (inventory).items;
    ASSERT_EQ (inventory_rows.size (), 4u);

    // Stop cleanup after removing the root, while the terminal aggregate still exists.
    store_write_request_t cleanup;
    for (const auto &row : inventory_rows)
        cleanup.mutations.emplace_back (store_delete_t{row.key});
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      provider.inner.write (std::move (cleanup)).result ().value ()));
    const auto retry = repository
                         .compare_exchange_authority (actor.key, actor.expected_store_version,
                                                      authority_retarget_t{bytes ("moved"), target})
                         .result ()
                         .value ();
    EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (retry));
    const auto remaining = provider.scan ({inventory_prefix, {}, 10}).result ().value ();
    EXPECT_EQ (std::get<store_scan_page_t> (remaining).items.size (), 0u);
}

TEST_F (LocationAggregateInventory, LateRetargetAfterFullCleanupAppliesNoInventoryWrites)
{
    observed_inventory_store_t provider;
    provider_location_repository_t repository (provider);
    const auto request = make_request (repository);
    const auto &actor = request.participants.front ();

    // Cleanup removed pages, participants, root and the aggregate row; the authority
    // then moves between the retarget's check and its first inventory write.
    provider.before_first_write = [&] {
        const auto authority_key = provider_location_repository_test_access_t::key_authority (actor.key.value);
        const auto stored = provider.inner.read (authority_key).result ().value ();
        const auto *found = std::get_if<store_found_t> (&stored);
        ASSERT_NE (found, nullptr);
        // Rewriting the same bytes still moves the Store version.
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          provider.inner
            .write ({{}, {store_put_t{authority_key, found->value.bytes, std::nullopt}}})
            .result ()
            .value ()));
    };
    const auto late = repository
                        .compare_exchange_authority (actor.key, actor.expected_store_version,
                                                     authority_retarget_t{bytes ("moved"), target})
                        .result ()
                        .value ();
    EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (late));
    const auto inventory =
      provider.inner.scan ({"zlink:v11:aggregate-inventory:", {}, 10}).result ().value ();
    EXPECT_EQ (std::get<store_scan_page_t> (inventory).items.size (), 0u);
    const auto aggregates = provider.inner.scan ({"zlink:v11:aggregate:", {}, 10}).result ().value ();
    EXPECT_EQ (std::get<store_scan_page_t> (aggregates).items.size (), 0u);
}

TEST_F (LocationAggregateInventory, SealedRetryLeavesPartiallyCleanedRecordsMissing)
{
    observed_inventory_store_t provider;
    provider_location_repository_t repository (provider);
    const auto participants = batch_test_participants (2, 1);
    ASSERT_TRUE (seal_batch_test_inventory (repository, participants));
    ASSERT_EQ (provider.write_requests.size (), 3u);
    const auto payload = std::get<store_put_t> (provider.write_requests[0].mutations[0]).key;
    const auto page = std::get<store_put_t> (provider.write_requests[1].mutations[0]).key;
    const auto root = std::get<store_put_t> (provider.write_requests[2].mutations[0]).key;
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      provider.inner.write ({{}, {store_delete_t{payload}, store_delete_t{page}}})
        .result ()
        .value ()));
    ASSERT_TRUE (std::holds_alternative<store_found_t> (provider.read (root).result ().value ()));

    provider.write_requests.clear ();
    ASSERT_TRUE (seal_batch_test_inventory (repository, participants));
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (provider.read (payload).result ().value ()));
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (provider.read (page).result ().value ()));
    EXPECT_TRUE (provider.write_requests.empty ());
}

TEST_F (LocationAggregateInventory, InventoryParticipantBatchesSplitAt2048UniqueKeys)
{
    observed_inventory_store_t provider;
    provider_location_repository_t repository (provider);
    const auto participants = batch_test_participants (1'025, 1);

    ASSERT_TRUE (seal_batch_test_inventory (repository, participants));
    ASSERT_GE (provider.write_requests.size (), 2u);
    EXPECT_EQ (request_unique_keys (provider.write_requests[0]), 2'047u);
    EXPECT_EQ (provider.write_requests[0].mutations.size (), 2'046u);
    EXPECT_EQ (request_unique_keys (provider.write_requests[1]), 5u);
    EXPECT_EQ (provider.write_requests[1].mutations.size (), 4u);
    for (std::size_t index = 0; index < 2; ++index) {
        EXPECT_LE (request_unique_keys (provider.write_requests[index]),
                   location_store_limits::write_keys);
        EXPECT_LE (location_write_bytes (provider.write_requests[index]),
                   location_store_limits::write_bytes);
    }
}

TEST_F (LocationAggregateInventory, InventoryParticipantBatchesSplitAtFourMiB)
{
    observed_inventory_store_t provider;
    provider_location_repository_t repository (provider);
    const auto participants = batch_test_participants (3, 750'000);

    ASSERT_TRUE (seal_batch_test_inventory (repository, participants));
    ASSERT_GE (provider.write_requests.size (), 2u);
    EXPECT_EQ (provider.write_requests[0].mutations.size (), 4u);
    EXPECT_EQ (provider.write_requests[1].mutations.size (), 2u);
    for (std::size_t index = 0; index < 2; ++index) {
        EXPECT_LE (request_unique_keys (provider.write_requests[index]),
                   location_store_limits::write_keys);
        EXPECT_LE (location_write_bytes (provider.write_requests[index]),
                   location_store_limits::write_bytes);
    }
}

TEST_F (LocationAggregateInventory, InventoryParticipantBatchesUse22WritesFor10100Participants)
{
    observed_inventory_store_t provider;
    provider_location_repository_t repository (provider);
    const auto participants = batch_test_participants (10'100, 1);
    const auto tree = aggregate_inventory::build_tree (participants);
    ASSERT_EQ (tree.pages.size (), 11u);

    ASSERT_TRUE (seal_batch_test_inventory (repository, participants));
    ASSERT_EQ (provider.write_requests.size (), 22u);
    for (std::size_t index = 0; index < 10; ++index) {
        const auto &request = provider.write_requests[index];
        EXPECT_TRUE (std::all_of (request.mutations.begin (), request.mutations.end (),
                                  [] (const auto &mutation) {
                                      const auto *put = std::get_if<store_put_t> (&mutation);
                                      return put && put->key.value.find (":participant:")
                                                       != std::string::npos;
                                  }));
        EXPECT_LE (request_unique_keys (request), location_store_limits::write_keys);
        EXPECT_LE (location_write_bytes (request), location_store_limits::write_bytes);
    }
    for (std::size_t index = 10; index < 21; ++index)
        EXPECT_TRUE (std::get<store_put_t> (provider.write_requests[index].mutations.front ())
                       .key.value.find (":page:")
                     != std::string::npos);
    EXPECT_TRUE (std::get<store_put_t> (provider.write_requests.back ().mutations.front ())
                   .key.value.ends_with (":root"));
}

TEST_F (LocationAggregateInventory, IdenticalBatchConflictRetriesOnlyMissingRecords)
{
    observed_inventory_store_t provider;
    provider.seed_identical_on_first_write = true;
    provider_location_repository_t repository (provider);
    const auto participants = batch_test_participants (3, 1);

    ASSERT_TRUE (seal_batch_test_inventory (repository, participants));
    ASSERT_GE (provider.write_requests.size (), 2u);
    EXPECT_EQ (provider.write_requests.front ().mutations.size (), 6u);
    EXPECT_EQ (provider.write_requests[1].mutations.size (), 5u);
    EXPECT_EQ (provider.write_requests[1].conditions.size (), 6u);
}

TEST_F (LocationAggregateInventory, DifferentBatchConflictRemainsAConflict)
{
    observed_inventory_store_t provider;
    provider.seed_different_on_first_write = true;
    provider_location_repository_t repository (provider);
    const auto participants = batch_test_participants (3, 1);

    EXPECT_FALSE (seal_batch_test_inventory (repository, participants));
    ASSERT_EQ (provider.write_requests.size (), 1u);
}

TEST_F (LocationAggregateInventory, DifferentInventoryConflictsBeforeClaim)
{
    observed_inventory_store_t provider;
    provider_location_repository_t repository (provider);
    const auto first = make_request (repository);
    auto second = first;
    second.participants.front ().authority_payload = bytes ("different");
    const aggregate_fence_t fence{first.aggregate_id, first.aggregate_generation};
    const auto suffix = aggregate_inventory::key_suffix (fence);
    provider.pause_after_read = store_key_t{"zlink:v11:aggregate:" + suffix};

    provider_location_repository_t challenger (provider);
    auto pending = challenger.prepare_aggregate (second);
    zlink::framework::test::scope_exit_t release_claim ([&] {
        provider.resume_read.complete (result_t<void>::success ());
        (void) pending.result ();
    });
    provider.read_paused.task ().result ().value ();
    const auto winner = repository.prepare_aggregate (first).result ().value ();
    ASSERT_TRUE (std::holds_alternative<aggregate_prepared_t> (winner));
    release_claim.run ();
    const auto loser = pending.result ().value ();
    EXPECT_TRUE (std::holds_alternative<aggregate_prepare_conflict_t> (loser));
    const auto repeated = repository.prepare_aggregate (first).result ().value ();
    EXPECT_TRUE (std::holds_alternative<aggregate_already_prepared_t> (repeated));
}
} // namespace
