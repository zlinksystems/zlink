/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/opaque_store_descriptor_fixture.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "../support/location_reclaim_clock.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/provider_relocation_repository.hpp"
#include "runtime/execution/infrastructure_wait_guard.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include <fstream>
#include <condition_variable>
#include <zlink/framework/contracts/configuration/app.hpp>

#include <gtest/gtest.h>
#include <zlink/framework/contracts/detail/handler_invocation.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <functional>
#include <limits>
#include <span>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "../support/opaque_store_record_fixture.hpp"
#include "../support/opaque_store_reclaim_fixture.hpp"

namespace
{
using namespace std::chrono_literals;
using namespace zlink::framework;
using namespace zlink::framework::runtime;
using namespace zlink::framework::test::opaque_store;

TEST (CppFrameworkOpaqueLocationStore, ReleaseWaitNeedsBothClocksForEachOwnerToken)
{
    using access = location_reclaim_test_access_t;
    in_memory_location_repository_t repository;
    access clock;
    clock.bind (repository);
    const location_owner_token_t owner{"owner", 1};
    const location_owner_token_t next{"owner", 2};
    const auto start = std::chrono::system_clock::time_point{} + 24h;
    const auto wait = access::default_wait;
    EXPECT_EQ (wait, owner_release_wait (60s, 5s, 30s));

    EXPECT_FALSE (access::observe (repository, owner, start));
    clock.advance_monotonic (wait);
    // Only the monotonic clock passed: the Store may have been stopped.
    EXPECT_FALSE (access::observe (repository, owner, start + wait - 1ms));
    EXPECT_TRUE (access::observe (repository, owner, start + wait));
    // A delayed response keeps its own Store time and cannot shorten or restart the wait.
    EXPECT_FALSE (access::observe (repository, owner, start));
    EXPECT_TRUE (access::observe (repository, owner, start + wait));

    // Another generation of the same owner is another token.
    EXPECT_FALSE (access::observe (repository, next, start));
    clock.advance_monotonic (wait - 1ms);
    // Only the Store time passed: it may run ahead.
    EXPECT_FALSE (access::observe (repository, next, start + wait));
    clock.advance_monotonic (1ms);
    EXPECT_TRUE (access::observe (repository, next, start + wait));
    EXPECT_EQ (access::observations (repository), 2u);

    // A changed Store drops every observation of the old one.
    repository.forget_store ();
    EXPECT_EQ (access::observations (repository), 0u);
    EXPECT_FALSE (access::observe (repository, owner, start + wait));
}

TEST (CppFrameworkOpaqueLocationStore, FixedRidWaitsOnlyForAnotherExecutionsDescriptor)
{
    for (const bool use_provider : {false, true}) {
        SCOPED_TRACE (use_provider ? "provider" : "in-memory");
        reclaim_scan_store_t opaque;
        provider_location_repository_t provider (opaque);
        in_memory_location_repository_t memory;
        location_repository_t &repository = use_provider
                                              ? static_cast<location_repository_t &> (provider)
                                              : static_cast<location_repository_t &> (memory);
        const auto claim_owner = [&] (const char *id) {
            return std::get<owner_lease_claimed_t> (
                     repository.claim_owner_lease (id, 600s).result ().value ())
              .token;
        };
        const auto old_owner = claim_owner ("review-old");
        const auto next_owner = claim_owner ("review-next");
        const auto publish = [&] (mesh_node_descriptor_t &descriptor) {
            return repository
              .update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
              .result ()
              .value ()
              .status;
        };
        auto descriptor = review_mesh_descriptor (old_owner);
        // No descriptor: nobody can still be running under this RID.
        ASSERT_EQ (publish (descriptor), location_write_status_t::stored);
        auto rejoined = descriptor;
        rejoined.owner_id = next_owner.owner_id;
        rejoined.lease_generation = next_owner.lease_generation;
        auto other = rejoined;
        ++other.lifecycle_generation;
        EXPECT_EQ (publish (other), location_write_status_t::rejected_conflict);
        repository.release_owner_lease (old_owner).result ().value ();
        EXPECT_EQ (publish (other), location_write_status_t::waiting);
        // The same execution generation replaces its own old owner at once.
        EXPECT_EQ (publish (rejoined), location_write_status_t::stored);
        // A removed descriptor needs no wait even while its owner token is still observed.
        EXPECT_EQ (
          repository.remove_mesh_node ({descriptor.mesh_name, descriptor.rid}, next_owner)
            .result ()
            .value (),
          location_write_status_t::stored);
        EXPECT_EQ (publish (other), location_write_status_t::stored);
    }
}

TEST (CppFrameworkOpaqueLocationStore, LateDescriptorPublishKeepsReplacementTokenObservation)
{
    reclaim_scan_store_t opaque;
    provider_location_repository_t repository (opaque);
    location_reclaim_test_access_t clock;
    clock.bind (repository);
    clock.bind (opaque.inner);
    repository.configure_release_wait (0ms);
    const auto old_owner = std::get<owner_lease_claimed_t> (
                             repository.claim_owner_lease ("publish-old", 600s).result ().value ())
                             .token;
    const auto next_owner = std::get<owner_lease_claimed_t> (
                              repository.claim_owner_lease ("publish-next", 600s).result ().value ())
                              .token;
    const auto contender =
      std::get<owner_lease_claimed_t> (
        repository.claim_owner_lease ("publish-contender", 600s).result ().value ())
        .token;
    auto descriptor = review_mesh_descriptor (old_owner);
    ASSERT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);
    repository.configure_release_wait (35s);
    repository.release_owner_lease (old_owner).result ().value ();
    descriptor.owner_id = contender.owner_id;
    descriptor.lease_generation = contender.lease_generation;
    ++descriptor.lifecycle_generation;
    ASSERT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::waiting);
    clock.advance (35s);
    task_completion_source_t<void> owner_read_held;
    task_completion_source_t<void> release_owner_read;
    opaque.after_read_key = {std::string ("owner-lease") + '\0' + old_owner.owner_id};
    opaque.after_read = [&] () -> task_t<void> {
        owner_read_held.complete (result_t<void>::success ());
        co_await release_owner_read.task ();
    };
    auto replacement = descriptor;
    replacement.owner_id = next_owner.owner_id;
    replacement.lease_generation = next_owner.lease_generation;
    ++replacement.lifecycle_generation;
    auto publication =
      repository.update_mesh_node (replacement, location_write_intent_t::fixed_rid_new_claim);
    owner_read_held.task ().result ().value ();
    task_completion_source_t<void> read_held;
    task_completion_source_t<void> release_read;
    opaque.before_read_key = {std::string ("mesh-node") + '\0' + descriptor.mesh_name + '\0'
                              + descriptor.rid.to_hex ()};
    opaque.before_read = [&] () -> task_t<void> {
        read_held.complete (result_t<void>::success ());
        co_await release_read.task ();
    };
    auto contender_claim =
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim);
    read_held.task ().result ().value ();
    task_completion_source_t<void> write_held;
    task_completion_source_t<void> release_write;
    opaque.after_write = [&] () -> task_t<void> {
        write_held.complete (result_t<void>::success ());
        co_await release_write.task ();
    };
    release_owner_read.complete (result_t<void>::success ());
    write_held.task ().result ().value ();
    repository.release_owner_lease (next_owner).result ().value ();
    release_read.complete (result_t<void>::success ());
    EXPECT_EQ (contender_claim.result ().value ().status, location_write_status_t::waiting);
    EXPECT_EQ (location_reclaim_test_access_t::observations (repository), 2u);
    release_write.complete (result_t<void>::success ());
    EXPECT_EQ (publication.result ().value ().status, location_write_status_t::stored);
    EXPECT_EQ (location_reclaim_test_access_t::observations (repository), 2u);
    clock.advance (35s - 1ms);
    EXPECT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::waiting);
    clock.advance (1ms);
    EXPECT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);
    EXPECT_EQ (location_reclaim_test_access_t::observations (repository), 2u);
}

TEST (CppFrameworkOpaqueLocationStore, LateSameTokenRenewKeepsInvalidObservation)
{
    reclaim_scan_store_t opaque;
    provider_location_repository_t repository (opaque);
    location_reclaim_test_access_t clock;
    clock.bind (repository);
    clock.bind (opaque.inner);
    repository.configure_release_wait (0ms);
    const auto owner = std::get<owner_lease_claimed_t> (
                         repository.claim_owner_lease ("renew-owner", 600s).result ().value ())
                         .token;
    const auto contender =
      std::get<owner_lease_claimed_t> (
        repository.claim_owner_lease ("renew-contender", 600s).result ().value ())
        .token;
    auto descriptor = review_mesh_descriptor (owner);
    ASSERT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               location_write_status_t::stored);
    repository.configure_release_wait (35s);
    task_completion_source_t<void> applied;
    task_completion_source_t<void> release;
    release_descriptor_on_exit_t release_on_exit{release};
    opaque.after_write = [&] () -> task_t<void> {
        applied.complete (result_t<void>::success ());
        co_await release.task ();
    };
    ++descriptor.descriptor_revision;
    auto renewal = repository.update_mesh_node (descriptor, location_write_intent_t::renew);
    applied.task ().result ().value ();
    opaque.expired_lease_key = {std::string ("owner-lease") + '\0' + owner.owner_id};
    descriptor.owner_id = contender.owner_id;
    descriptor.lease_generation = contender.lease_generation;
    ++descriptor.lifecycle_generation;
    const auto claim = [&] {
        return repository
          .update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
          .result ()
          .value ()
          .status;
    };
    ASSERT_EQ (claim (), location_write_status_t::waiting);
    ASSERT_EQ (location_reclaim_test_access_t::observations (repository), 1u);
    release.complete (result_t<void>::success ());
    EXPECT_EQ (renewal.result ().value ().status, location_write_status_t::stored);
    EXPECT_EQ (location_reclaim_test_access_t::observations (repository), 1u);
    clock.advance (35s - 1ms);
    EXPECT_EQ (claim (), location_write_status_t::waiting);
    clock.advance (1ms);
    EXPECT_EQ (claim (), location_write_status_t::stored);
    EXPECT_EQ (location_reclaim_test_access_t::observations (repository), 1u);
}

void verify_late_descriptor_live_read (bool observed_before)
{
    SCOPED_TRACE (observed_before ? "repeated invalid observation" : "first invalid observation");
    reclaim_scan_store_t opaque;
    provider_location_repository_t repository (opaque);
    location_reclaim_test_access_t clock;
    clock.bind (repository);
    clock.bind (opaque.inner);
    repository.configure_release_wait (0ms);
    const auto old_owner = std::get<owner_lease_claimed_t> (
                             repository.claim_owner_lease ("review-old", 600s).result ().value ())
                             .token;
    const auto next_owner = std::get<owner_lease_claimed_t> (
                              repository.claim_owner_lease ("review-next", 600s).result ().value ())
                              .token;
    auto descriptor = review_mesh_descriptor (old_owner);
    ASSERT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);
    repository.configure_release_wait (35s);
    descriptor.owner_id = next_owner.owner_id;
    descriptor.lease_generation = next_owner.lease_generation;
    ++descriptor.lifecycle_generation;
    if (observed_before) {
        const store_key_t owner_key{std::string ("owner-lease") + '\0' + old_owner.owner_id};
        const auto saved_owner =
          std::get<store_found_t> (opaque.inner.read (owner_key).result ().value ());
        repository.release_owner_lease (old_owner).result ().value ();
        EXPECT_EQ (
          repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
            .result ()
            .value ()
            .status,
          location_write_status_t::waiting);
        opaque.inner.write ({{}, {store_put_t{owner_key, saved_owner.value.bytes, 600s}}})
          .result ()
          .value ();
    }
    task_completion_source_t<void> held;
    task_completion_source_t<void> release;
    opaque.after_read_key = {std::string ("owner-lease") + '\0' + old_owner.owner_id};
    opaque.after_read = [&] () -> task_t<void> {
        held.complete (result_t<void>::success ());
        co_await release.task ();
    };
    auto older =
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim);
    held.task ().result ().value ();
    repository.release_owner_lease (old_owner).result ().value ();
    const auto waiting =
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ();
    ASSERT_TRUE (waiting);
    EXPECT_EQ (waiting.value ().status, location_write_status_t::waiting);
    clock.advance (35s - 1ms);
    release.complete (result_t<void>::success ());
    EXPECT_EQ (older.result ().value ().status, location_write_status_t::rejected_conflict);
    EXPECT_EQ (location_reclaim_test_access_t::observations (repository), 1u);
    const auto before_boundary =
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ();
    ASSERT_TRUE (before_boundary);
    EXPECT_EQ (before_boundary.value ().status, location_write_status_t::waiting);
    clock.advance (1ms);
    const auto at_boundary =
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ();
    ASSERT_TRUE (at_boundary);
    EXPECT_EQ (at_boundary.value ().status, location_write_status_t::stored);
}

TEST (CppFrameworkOpaqueLocationStore, DescriptorLateLiveReadPreservesNewInvalidObservation)
{
    verify_late_descriptor_live_read (false);
    verify_late_descriptor_live_read (true);
}

TEST (CppFrameworkOpaqueLocationStore, DescriptorLateInvalidReadKeepsItsOwnStoreTime)
{
    reclaim_scan_store_t opaque;
    provider_location_repository_t repository (opaque);
    repository.configure_release_wait (0ms);
    location_reclaim_test_access_t clock;
    clock.bind (repository);
    clock.bind (opaque.inner);
    const auto old_owner =
      std::get<owner_lease_claimed_t> (
        repository.claim_owner_lease ("invalid-read-old", 600s).result ().value ())
        .token;
    const auto next_owner =
      std::get<owner_lease_claimed_t> (
        repository.claim_owner_lease ("invalid-read-next", 600s).result ().value ())
        .token;
    auto descriptor = review_mesh_descriptor (old_owner);
    ASSERT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);
    repository.release_owner_lease (old_owner).result ().value ();
    repository.configure_release_wait (35s);
    descriptor.owner_id = next_owner.owner_id;
    descriptor.lease_generation = next_owner.lease_generation;
    ++descriptor.lifecycle_generation;
    ASSERT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::waiting);
    task_completion_source_t<void> held;
    task_completion_source_t<void> release;
    opaque.after_read_key = {std::string ("owner-lease") + '\0' + old_owner.owner_id};
    opaque.after_read = [&] () -> task_t<void> {
        held.complete (result_t<void>::success ());
        co_await release.task ();
    };
    auto older =
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim);
    held.task ().result ().value ();
    EXPECT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::waiting);
    clock.advance (35s);
    release.complete (result_t<void>::success ());
    // The delayed response carries the Store time of its own read, which is before the boundary.
    EXPECT_EQ (older.result ().value ().status, location_write_status_t::waiting);
    EXPECT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);
}

TEST (CppFrameworkOpaqueLocationStore, LateDescriptorDeleteKeepsReplacementTokenObservation)
{
    reclaim_scan_store_t opaque;
    provider_location_repository_t repository (opaque);
    repository.configure_release_wait (0ms);
    location_reclaim_test_access_t clock;
    clock.bind (repository);
    clock.bind (opaque.inner);
    const auto old_owner = std::get<owner_lease_claimed_t> (
                             repository.claim_owner_lease ("delete-old", 600s).result ().value ())
                             .token;
    const auto next_owner = std::get<owner_lease_claimed_t> (
                              repository.claim_owner_lease ("delete-next", 600s).result ().value ())
                              .token;
    const auto contender =
      std::get<owner_lease_claimed_t> (
        repository.claim_owner_lease ("delete-contender", 600s).result ().value ())
        .token;
    auto descriptor = review_mesh_descriptor (old_owner);
    ASSERT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);
    task_completion_source_t<void> held;
    task_completion_source_t<void> release;
    opaque.after_write = [&] () -> task_t<void> {
        held.complete (result_t<void>::success ());
        co_await release.task ();
    };
    auto deletion = repository.remove_mesh_node ({descriptor.mesh_name, descriptor.rid}, old_owner);
    held.task ().result ().value ();
    descriptor.owner_id = next_owner.owner_id;
    descriptor.lease_generation = next_owner.lease_generation;
    ++descriptor.lifecycle_generation;
    EXPECT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);
    repository.configure_release_wait (35s);
    repository.release_owner_lease (next_owner).result ().value ();
    descriptor.owner_id = contender.owner_id;
    descriptor.lease_generation = contender.lease_generation;
    ++descriptor.lifecycle_generation;
    const auto waiting =
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ();
    EXPECT_TRUE (waiting);
    if (waiting)
        EXPECT_EQ (waiting.value ().status, location_write_status_t::waiting);
    EXPECT_EQ (location_reclaim_test_access_t::observations (repository), 1u);
    release.complete (result_t<void>::success ());
    EXPECT_EQ (deletion.result ().value (), location_write_status_t::stored);
    EXPECT_EQ (location_reclaim_test_access_t::observations (repository), 1u);
    clock.advance (35s);
    EXPECT_EQ (
      repository.update_mesh_node (descriptor, location_write_intent_t::fixed_rid_new_claim)
        .result ()
        .value ()
        .status,
      location_write_status_t::stored);
}
}
