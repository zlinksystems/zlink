/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/host_lifecycle_remote_create_spot.hpp"
#include "host_lifecycle_tests.hpp"

#include <zlink/json.hpp>

#include <zlink/framework.hpp>
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_repository.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_records.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <exception>
#include <functional>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "../support/host_lifecycle_actor_fixture.hpp"

#include "../support/host_lifecycle_wait.hpp"

namespace zlink::framework::test::host_lifecycle
{
std::vector<std::byte> bytes_from_hex (std::string_view value)
{
    const auto digit = [] (char character) -> unsigned char {
        return character <= '9' ? static_cast<unsigned char> (character - '0')
                                : static_cast<unsigned char> (character - 'a' + 10);
    };
    std::vector<std::byte> result;
    result.reserve (value.size () / 2);
    for (std::size_t index = 0; index < value.size (); index += 2)
        result.push_back (
          static_cast<std::byte> ((digit (value[index]) << 4) | digit (value[index + 1])));
    return result;
}

void configure_remote_actor_create_app (
  zlink::framework::app_t &app,
  const std::shared_ptr<observing_actor_creation_store_t> &location_store,
  std::string routing_id,
  bool actor_target,
  std::function<task_t<void> ()> before_accept = {},
  std::chrono::milliseconds polling = std::chrono::milliseconds (10))
{
    app.add_zlink_framework ([location_store, routing_id = std::move (routing_id), actor_target,
                              polling, before_accept = std::move (before_accept)] (
                               zlink::framework::zlink_framework_options_t &options) {
        options.add_location_store (location_store);
        options.configure_locations ().polling_interval = polling;
        auto mesh = options.add_route_mesh ("host-remote-actor-create-mesh");
        mesh.set_object_role (zlink::framework::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (routing_id))
          .listen ("tcp://127.0.0.1:0");
        if (actor_target) {
            mesh
              .add_entry_spot<remote_create_entry_spot_t> (
                [before_accept] (zlink::framework::entry_spot_context_t context) {
                    return std::make_shared<remote_create_entry_spot_t> (std::move (context),
                                                                         before_accept);
                })
              .add_actor_factory<configuration_actor_t, configuration_actor_factory_t> (
                "remote-create-actor", std::make_shared<configuration_actor_factory_t> (),
                [] (auto &factory) { factory.disable_relocation (); });
        }
    });
}

bool verify_remote_actor_create_target_owns_completion ()
{
    configuration_actor_factory_t::create_count.store (0, std::memory_order_relaxed);
    remote_create_entry_spot_t::created_count.store (0, std::memory_order_release);
    remote_create_entry_spot_t::joined_count.store (0, std::memory_order_release);
    auto location_store =
      std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    auto target_location_store =
      std::make_shared<observing_actor_creation_store_t> (location_store);
    auto source_location_store =
      std::make_shared<observing_actor_creation_store_t> (location_store);

    target_location_store->republish_descriptor.store (true, std::memory_order_release);

    std::atomic_bool late_callback_started{false};
    task_completion_source_t<void> release_late_callback;
    auto target = zlink::framework::app_t::create ();
    configure_remote_actor_create_app (target, target_location_store, "host-remote-create-target",
                                       true, [&] {
                                           late_callback_started.store (true);
                                           return release_late_callback.task ();
                                       });
    char target_program[] = "host-remote-create-target";
    char *target_arguments[] = {target_program, nullptr};
    int target_exit_code = -1;
    std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });
    if (!wait_until ([&] { return target.is_ready (); }, std::chrono::seconds (3))) {
        target.request_stop ();
        target_thread.join ();
        std::cerr << "remote Actor create target must reach Serving\n";
        return false;
    }

    auto source = zlink::framework::app_t::create ();
    configure_remote_actor_create_app (source, source_location_store, "host-remote-create-source",
                                       false);
    char source_program[] = "host-remote-create-source";
    char *source_arguments[] = {source_program, nullptr};
    int source_exit_code = -1;
    std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
    if (!wait_until ([&] { return source.is_ready (); }, std::chrono::seconds (3))) {
        source.request_stop ();
        target.request_stop ();
        source_thread.join ();
        target_thread.join ();
        std::cerr << "remote Actor create source must reach Serving\n";
        return false;
    }

    auto source_services = source.advanced ().services ().build_provider ();
    auto &routes = source_services.get_required<zlink::framework::route_mesh_runtime_t> ();
    const auto route_ready = wait_until (
      [&] { return routes.snapshot ("host-remote-actor-create-mesh")->ready_peer_count == 1; },
      std::chrono::seconds (5));

    auto &actors = source_services.get_required<zlink::framework::actor_manager_t> ();
    const auto created =
      actors.get_or_create (zlink::framework::actor_id_t ("actor-a"), "remote-create-actor")
        .timeout (std::chrono::seconds (5))
        .async ()
        .result ();
    const bool descriptor_rebuilt_once =
      target_location_store->descriptor_conflicts.load (std::memory_order_relaxed) == 1
      && configuration_actor_factory_t::create_count.load (std::memory_order_relaxed) == 1
      && remote_create_entry_spot_t::created_count.load (std::memory_order_acquire) == 1;
    auto &location_repository =
      source_services.get_required<zlink::framework::location_repository_t> ();
    const auto authority =
      location_repository
        .read_authority_core (zlink::framework::runtime::actor_authority_key ("actor-a"))
        .result ()
        .value ();
    const auto *authority_snapshot =
      std::get_if<zlink::framework::authority_snapshot_t> (&authority);
    const bool authority_active =
      authority_snapshot
      && authority_snapshot->allocation.state
           == zlink::framework::placement_allocation_state_t::active
      && authority_snapshot->allocation.target.node_rid.value () == "host-remote-create-target"
      && !authority_snapshot->pending_creation;
    // The requester probes once before reserving; another terminal read would
    // mean it tried to complete the target-owned reservation after the reply.
    const auto source_terminal_reads =
      source_location_store->terminal_reads.load (std::memory_order_acquire);
    std::uint64_t expected_generation = 1;
    if (const auto floor_read =
          location_store->read ({"zlink:v12:generation-floor"}).result ().value ();
        const auto *found = std::get_if<zlink::framework::store_found_t> (&floor_read)) {
        const std::string text (reinterpret_cast<const char *> (found->value.bytes.data ()),
                                found->value.bytes.size ());
        expected_generation = std::stoull (text);
    }
    const auto encode_creation_terminal_empty = [] (std::uint64_t generation) {
        std::vector<std::byte> varint;
        std::uint64_t value = generation;
        do {
            auto byte = static_cast<unsigned char> (value & 0x7fu);
            value >>= 7;
            if (value != 0)
                byte |= 0x80u;
            varint.push_back (static_cast<std::byte> (byte));
        } while (value != 0);
        const std::string_view actor_id = "actor-a";
        const auto inner_len =
          static_cast<unsigned char> (2 + actor_id.size () + 1 + varint.size ());
        const auto outer_len = static_cast<unsigned char> (2 + inner_len);
        std::vector<std::byte> encoded = {
          std::byte{0x08}, std::byte{0x01},
          std::byte{0x1a}, std::byte{outer_len},
          std::byte{0x12}, std::byte{inner_len},
          std::byte{0x0a}, static_cast<std::byte> (actor_id.size ())};
        for (const char ch : actor_id)
            encoded.push_back (static_cast<std::byte> (static_cast<unsigned char> (ch)));
        encoded.push_back (std::byte{0x10});
        encoded.insert (encoded.end (), varint.begin (), varint.end ());
        return encoded;
    };
    // creation-operation-terminal-v2.json, creationTerminalEmpty.
    const auto node_terminal = bytes_from_hex ("08011a0d120b0a076163746f722d611001");
    bool cpp_schema_encoded = false;
    {
        std::lock_guard lock (target_location_store->terminal_mutex);
        cpp_schema_encoded = encode_creation_terminal_empty (1) == node_terminal
                             && authority_snapshot
                             && authority_snapshot->object_generation == expected_generation
                             && target_location_store->published_terminal
                                  == encode_creation_terminal_empty (expected_generation);
    }
    source_location_store->terminal_override = node_terminal;
    const auto node_terminal_replay =
      actors.get_or_create (zlink::framework::actor_id_t ("actor-a"), "remote-create-actor")
        .timeout (std::chrono::seconds (5))
        .async ()
        .result ();
    const auto *node_created =
      node_terminal_replay
        ? std::get_if<zlink::framework::actor_create_created_t> (&node_terminal_replay.value ())
        : nullptr;
    const bool node_schema_decoded =
      node_created && node_created->actor.actor_id ().value () == "actor-a"
      && node_created->actor.node_rid ().value () == "host-remote-create-target"
      && node_created->actor.object_generation () == 1;

    source_location_store->terminal_override.reset ();
    target_location_store->hide_terminal_reads.store (true, std::memory_order_release);
    target_location_store->force_terminal_write_conflict.store (true, std::memory_order_release);
    const auto exceptional_terminal_reads_before =
      source_location_store->terminal_reads.load (std::memory_order_acquire);
    const auto exceptional_reply_replay =
      actors
        .get_or_create (zlink::framework::actor_id_t ("actor-exception-replay"),
                        "remote-create-actor")
        .timeout (std::chrono::seconds (5))
        .async ()
        .result ();
    const auto *exception_created =
      exceptional_reply_replay
        ? std::get_if<zlink::framework::actor_create_created_t> (&exceptional_reply_replay.value ())
        : nullptr;
    // This distinct Actor ID starts at the fresh Store's generation floor.
    const bool exceptional_reply_replayed =
      exception_created && exception_created->actor.actor_id ().value () == "actor-exception-replay"
      && exception_created->actor.object_generation () == expected_generation
      && source_location_store->terminal_reads.load (std::memory_order_acquire)
           == exceptional_terminal_reads_before + 2;

    target_location_store->hide_terminal_reads.store (false, std::memory_order_release);
    target_location_store->force_terminal_write_conflict.store (false, std::memory_order_release);
    auto target_services = target.advanced ().services ().build_provider ();
    auto &target_repository =
      target_services.get_required<zlink::framework::location_repository_t> ();
    auto access = std::make_shared<zlink::framework::location_repository_t::access_t> ();
    access->admit = [] { return false; };
    target_repository.configure_access (std::move (access));
    const auto factories_before =
      configuration_actor_factory_t::create_count.load (std::memory_order_acquire);
    const auto terminal_rows = [&] {
        const auto scanned =
          location_store->scan ({std::string ("creation-terminal") + '\0', std::nullopt}).result ();
        return std::get<zlink::framework::store_scan_page_t> (scanned.value ()).items;
    };
    const auto closed_terminals_before = terminal_rows ();
    const auto closed_reply =
      actors
        .get_or_create (zlink::framework::actor_id_t ("actor-closed-admission"),
                        "remote-create-actor")
        .timeout (std::chrono::seconds (5))
        .async ()
        .result ();
    const bool closed_admission_reported =
      !closed_reply
      && closed_reply.error_kind () == zlink::framework::framework_error_kind_t::shutting_down
      && configuration_actor_factory_t::create_count.load (std::memory_order_acquire)
           == factories_before;
    const auto closed_authority =
      location_repository
        .read_authority_core (
          zlink::framework::runtime::actor_authority_key ("actor-closed-admission"))
        .result ();
    const bool closed_authority_missing =
      closed_authority
      && std::holds_alternative<zlink::framework::authority_missing_t> (closed_authority.value ());
    const auto *closed_snapshot =
      closed_authority
        ? std::get_if<zlink::framework::authority_snapshot_t> (&closed_authority.value ())
        : nullptr;
    const auto descriptors =
      location_repository.list_mesh_nodes_core ("host-remote-actor-create-mesh").result ().value ();
    const auto target_descriptor =
      std::ranges::find (descriptors.items, zlink::routing_id_t::from ("host-remote-create-target"),
                         &zlink::framework::mesh_node_descriptor_t::rid);
    const bool closed_capacity_returned = target_descriptor != descriptors.items.end ()
                                          && target_descriptor->capacity.actors.reserved == 0;
    const bool closed_terminal_absent =
      !closed_terminals_before.empty ()
      && std::ranges::equal (closed_terminals_before, terminal_rows (),
                             [] (const auto &before, const auto &after) {
                                 return before.key.value == after.key.value
                                        && before.value.version.value == after.value.version.value;
                             });
    const actor_id_t failed_read_actor ("actor-closed-target-read");
    const auto target_terminal_reads_before =
      target_location_store->terminal_reads.load (std::memory_order_acquire);
    target_location_store->fail_terminal_reads.store (true, std::memory_order_release);
    const auto failed_read_reply = actors.get_or_create (failed_read_actor, "remote-create-actor")
                                     .timeout (std::chrono::seconds (5))
                                     .async ()
                                     .result ();
    target_location_store->fail_terminal_reads.store (false, std::memory_order_release);
    const bool closed_target_read_reported =
      target_location_store->terminal_reads.load (std::memory_order_acquire)
        > target_terminal_reads_before
      && !failed_read_reply
      && failed_read_reply.error_kind () == framework_error_kind_t::shutting_down
      && configuration_actor_factory_t::create_count.load (std::memory_order_acquire)
           == factories_before;
    // A failed terminal read ends the target operation before it reaches reservation cleanup.
    const auto failed_read_authority =
      location_repository
        .read_authority_core (runtime::actor_authority_key (failed_read_actor.value ()))
        .result ()
        .value ();
    bool failed_read_released = std::holds_alternative<authority_missing_t> (failed_read_authority);
    if (const auto *snapshot = std::get_if<authority_snapshot_t> (&failed_read_authority);
        snapshot && snapshot->pending_creation) {
        const auto aborted =
          location_repository
            .abort ({{placement_object_kind_t::actor, std::string (failed_read_actor.value ())},
                     {snapshot->pending_creation->reservation_id, snapshot->store_version,
                      snapshot->object_generation, snapshot->authority_owner_generation,
                      snapshot->allocation.target, snapshot->allocation.capacity_bundle}})
            .result ();
        failed_read_released =
          aborted && std::holds_alternative<object_aborted_t> (aborted.value ());
    }
    target_repository.configure_access ({});
    const auto created_callbacks = remote_create_entry_spot_t::created_count.load ();
    const auto joined_callbacks = remote_create_entry_spot_t::joined_count.load ();
    const auto live_actors = configuration_actor_t::live_count.load ();
    target_location_store->hide_terminal_reads.store (false);
    target_location_store->force_terminal_write_conflict.store (false);
    const auto terminal_count = [&] {
        const auto terminals =
          location_store->scan ({std::string ("creation-terminal") + '\0', std::nullopt})
            .result ()
            .value ();
        return std::get<store_scan_page_t> (terminals).items.size ();
    };
    const auto terminals_before = terminal_count ();
    const actor_id_t late_actor_id ("actor-late-accept");
    const auto late_key = runtime::actor_authority_key (late_actor_id.value ());
    const auto late_creation = actors.get_or_create (late_actor_id, "remote-create-actor")
                                 .timeout (std::chrono::milliseconds (500))
                                 .async ();
    const bool entered =
      wait_until ([&] { return late_callback_started.load (); }, std::chrono::seconds (2));
    const auto creating = location_repository.read_authority_core (late_key).result ().value ();
    const auto *creating_snapshot = std::get_if<authority_snapshot_t> (&creating);
    // Target-owned creation (§7) keeps pending_creation on authority without storing a
    // separate creation-request record in Location Store.
    const bool pending_request =
      creating_snapshot && creating_snapshot->pending_creation
      && !location_repository.read_creation_request (*creating_snapshot->pending_creation)
            .result ()
            .value ()
            .has_value ();
    const bool actor_was_live = configuration_actor_t::live_count.load () == live_actors + 1;
    const auto &late_failure = late_creation.result ();
    const auto authority_missing = [&] {
        return std::holds_alternative<authority_missing_t> (
          location_repository.read_authority_core (late_key).result ().value ());
    };
    const bool aborted = wait_until (authority_missing, std::chrono::seconds (2));
    release_late_callback.complete (result_t<void>::success ());
    const bool discarded = wait_until (
      [&] {
          return remote_create_entry_spot_t::created_count.load () == created_callbacks + 1
                 && configuration_actor_t::live_count.load () == live_actors;
      },
      std::chrono::seconds (2));
    const bool late_accept_cleaned =
      entered && actor_was_live && pending_request && !late_failure && late_failure.error ()
      && late_failure.error ()->kind () == framework_error_kind_t::deadline_exceeded && aborted
      && discarded && authority_missing ()
      && !location_repository.read_creation_request (*creating_snapshot->pending_creation)
            .result ()
            .value ()
      && terminal_count () == terminals_before;
    if (!late_accept_cleaned)
        std::cerr << "late Actor creation Accept must leave no Actor or creation records: "
                  << "entered=" << entered << " pending-request=" << pending_request
                  << " actor-was-live=" << actor_was_live << " abort-before-release=" << aborted
                  << " actor-discarded=" << discarded
                  << " authority-missing=" << authority_missing ()
                  << " new-terminal-count=" << terminal_count () << " before=" << terminals_before
                  << " failure-kind="
                  << (late_failure.error () ? static_cast<int> (late_failure.error_kind ()) : -1)
                  << " failure=" << (late_failure.error () ? late_failure.error ()->what () : "-")
                  << " live-actors=" << configuration_actor_t::live_count.load ()
                  << " before=" << live_actors << '\n';

    // Location runtime §5.1: the host that receives the call ends the creation before the Store
    // is read, so an unreadable Store cannot replace the result with Unavailable.
    auto closed_source = std::make_shared<zlink::framework::location_repository_t::access_t> ();
    closed_source->admit = [] { return false; };
    location_repository.configure_access (std::move (closed_source));
    const auto closed_terminal_reads = source_location_store->terminal_reads.load ();
    const auto ended_shutting_down = [] (const auto &result) {
        return !result
               && result.error_kind () == zlink::framework::framework_error_kind_t::shutting_down;
    };
    const bool closed_source_actor_ended =
      ended_shutting_down (
        actors.create (zlink::framework::actor_id_t ("actor-closed-source"), "remote-create-actor")
          .timeout (std::chrono::seconds (5))
          .async ()
          .result ())
      && ended_shutting_down (
        actors
          .get_or_create (zlink::framework::actor_id_t ("actor-closed-source"),
                          "remote-create-actor")
          .timeout (std::chrono::seconds (5))
          .async ()
          .result ())
      && source_location_store->terminal_reads.load () == closed_terminal_reads;
    const bool closed_source_spot_ended =
      ended_shutting_down (source_services.get_required<zlink::framework::spot_manager_t> ()
                             .create ("remote-create-room")
                             .timeout (std::chrono::seconds (5))
                             .async ()
                             .result ());
    location_repository.configure_access ({});

    const auto source_stopped = source.shutdown (std::chrono::seconds (2)).result ().value ();
    const auto target_stopped = target.shutdown (std::chrono::seconds (2)).result ().value ();
    source_thread.join ();
    target_thread.join ();

    const bool passed =
      descriptor_rebuilt_once && route_ready && created && authority_active && cpp_schema_encoded
      && node_schema_decoded && exceptional_reply_replayed && closed_admission_reported
      && closed_target_read_reported && failed_read_released && closed_authority_missing
      && closed_capacity_returned && closed_terminal_absent && closed_source_actor_ended
      && closed_source_spot_ended && source_terminal_reads == 1
      && std::holds_alternative<zlink::framework::actor_create_created_t> (created.value ())
      && created_callbacks == 2 && joined_callbacks == 0 && late_accept_cleaned
      && source_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && target_stopped.outcome == zlink::framework::termination_outcome_t::stopped
      && source_exit_code == 0 && target_exit_code == 0;
    if (!passed) {
        std::cerr
          << "remote Actor create target must publish the terminal before replying: "
             "route-ready="
          << route_ready
          << " created-callback=" << remote_create_entry_spot_t::created_count.load ()
          << " joined-callback=" << remote_create_entry_spot_t::joined_count.load ()
          << " created=" << static_cast<bool> (created) << " authority-active=" << authority_active
          << " cpp-schema-encoded=" << cpp_schema_encoded
          << " node-schema-decoded=" << node_schema_decoded
          << " exceptional-reply-replayed=" << exceptional_reply_replayed
          << " exceptional-result=" << static_cast<bool> (exceptional_reply_replay)
          << " exceptional-actor="
          << (exception_created ? exception_created->actor.actor_id ().value () : "-")
          << " exceptional-generation="
          << (exception_created ? exception_created->actor.object_generation () : 0)
          << " exceptional-error="
          << (exceptional_reply_replay.error () ? exceptional_reply_replay.error ()->what () : "-")
          << " source-terminal-reads=" << source_terminal_reads
          << " closed-target-read=" << closed_target_read_reported
          << " closed-target-read-released=" << failed_read_released << " closed-target-read-error="
          << (failed_read_reply.error () ? failed_read_reply.error ()->what () : "-")
          << " closed-admission=" << closed_admission_reported
          << " closed-authority-missing=" << closed_authority_missing
          << " closed-capacity-returned=" << closed_capacity_returned
          << " closed-terminal-absent=" << closed_terminal_absent
          << " closed-source-actor=" << closed_source_actor_ended
          << " closed-source-spot=" << closed_source_spot_ended << " closed-pending-reservation="
          << (closed_snapshot && closed_snapshot->pending_creation.has_value ())
          << " closed-error=" << (closed_reply.error () ? closed_reply.error ()->what () : "-")
          << " error=" << (created.error () ? created.error ()->what () : "-") << '\n';
    }
    return passed;
}

/* Actor model §5 and Spot-Actor membership §2: a Created result publishes the
 * Ready authority and message admission together, so the first request to the
 * created Actor is accepted. The caller starts before the Actor node, waits for
 * the public ready peer as the perf ActorCaller does, creates, and requests at
 * once (#1385). */
/* Actor model §5 and Spot-Actor membership §2: a Created result publishes the
 * Ready authority and message admission together, so the first request to the
 * created Actor is accepted. The caller starts before the Actor node, waits for
 * the public ready peer as the perf ActorCaller does, creates, and requests at
 * once (#1385). */
bool verify_first_request_after_remote_actor_create (int iterations)
{
    for (int iteration = 0; iteration < iterations; ++iteration) {
        auto location_store =
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
        auto target_location_store =
          std::make_shared<observing_actor_creation_store_t> (location_store);
        auto source_location_store =
          std::make_shared<observing_actor_creation_store_t> (location_store);

        auto source = zlink::framework::app_t::create ();
        configure_remote_actor_create_app (source, source_location_store,
                                           "host-first-request-source", false);
        char source_program[] = "host-first-request-source";
        char *source_arguments[] = {source_program, nullptr};
        int source_exit_code = -1;
        std::thread source_thread ([&] { source_exit_code = source.run (1, source_arguments); });
        const bool source_ready =
          wait_until ([&] { return source.is_ready (); }, std::chrono::seconds (3));

        task_completion_source_t<void> publication;
        task_completion_source_t<void> resume;
        target_location_store->before_write =
          [&] (const store_write_request_t &request) -> task_t<void> {
            for (const auto &mutation : request.mutations) {
                const auto *put = std::get_if<store_put_t> (&mutation);
                if (!put || !put->key.value.starts_with (std::string ("mesh-node") + '\0'))
                    continue;
                const std::string_view record (reinterpret_cast<const char *> (put->bytes.data ()),
                                               put->bytes.size ());
                if (record.find ("serving") == std::string_view::npos)
                    continue;
                publication.complete (result_t<void>::success ());
                co_await resume.task ();
            }
        };
        const auto release = [&] { resume.complete (result_t<void>::success ()); };
        auto target = zlink::framework::app_t::create ();
        configure_remote_actor_create_app (target, target_location_store,
                                           "host-first-request-target", true, {},
                                           std::chrono::hours (1));
        char target_program[] = "host-first-request-target";
        char *target_arguments[] = {target_program, nullptr};
        int target_exit_code = -1;
        std::thread target_thread ([&] { target_exit_code = target.run (1, target_arguments); });

        const auto publishing = publication.task ().result_for (std::chrono::seconds (5));
        bool waited = false;
        bool route_ready = false;
        std::string created_error = "-";
        std::string request_error = "-";
        bool created = false;
        bool replied = false;
        if (source_ready) {
            auto source_services = source.advanced ().services ().build_provider ();
            auto &routes = source_services.get_required<zlink::framework::route_mesh_runtime_t> ();
            route_ready = wait_until (
              [&] {
                  return routes.snapshot ("host-remote-actor-create-mesh")->ready_peer_count == 1;
              },
              std::chrono::seconds (5));
            const auto actor_id = "actor-first-request-" + std::to_string (iteration);
            if (route_ready) {
                auto &actors = source_services.get_required<zlink::framework::actor_manager_t> ();
                auto &reader = source_services.get_required<runtime::live_location_reader_t> ();
                const auto observed =
                  reader.poll_mesh_sources ("host-remote-actor-create-mesh").result ();
                auto creation =
                  actors
                    .get_or_create (zlink::framework::actor_id_t (actor_id), "remote-create-actor")
                    .timeout (std::chrono::seconds (5))
                    .async ();
                waited = publishing && observed
                         && std::any_of (observed.value ()->begin (), observed.value ()->end (),
                                         [] (const auto &row) {
                                             return row.descriptor.state
                                                    == framework_runtime_state_t::preparing;
                                         })
                         && !creation.result_for (std::chrono::milliseconds (50));
                release ();
                const auto result = creation.result ();
                created = result
                          && std::holds_alternative<zlink::framework::actor_create_created_t> (
                            result.value ());
                if (!result && result.error ())
                    created_error = result.error ()->what ();
            }
            if (created) {
                auto &client = source_services.get_required<zlink::framework::actor_client_t> ();
                const auto reply = client
                                     .request (zlink::framework::actor_id_t (actor_id),
                                               degraded_object_message_t{iteration})
                                     .timeout (std::chrono::seconds (5))
                                     .async<degraded_object_message_t> ()
                                     .result ();
                replied = reply && reply.value ().value == iteration + 1;
                if (!reply && reply.error ())
                    request_error = reply.error ()->what ();
            }
        }

        release ();
        source.request_stop ();
        target.request_stop ();
        source_thread.join ();
        target_thread.join ();
        if (!source_ready || !route_ready || !waited || !created || !replied) {
            std::cerr << "first request after remote Actor create must be accepted: iteration="
                      << iteration << " source-ready=" << source_ready
                      << " route-ready=" << route_ready << " waited=" << waited
                      << " created=" << created << " create-error=" << created_error
                      << " replied=" << replied << " request-error=" << request_error << '\n';
            return false;
        }
    }
    return true;
}
}
