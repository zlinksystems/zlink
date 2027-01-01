/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_gateway_cases.hpp"
#include "../support/actor_gateway_fixture.hpp"
#include "../support/actor_gateway_task_result.hpp"
#include "../support/allocation_counter.hpp"
#include "../support/cpp_source_root.hpp"
#include "../support/frozen_record_fixture.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/scope_exit.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <typeindex>
#include <utility>
#include <vector>
#include <zlink/framework/contracts/configuration/logging.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>

namespace zlink::framework::test::actor_gateway
{
// All relay cases enter through the native receive-record path and observe
// its original reply token. The terminal callback marks parking completion.
struct native_actor_relay_fixture_t
{
    using host_t = zlink::framework::runtime::host::public_host_runtime_t;
    zlink::framework::logging_builder_t logging;
    zlink::framework::serializer_registry_t serializers;
    zlink::framework::service_provider_t provider;
    std::shared_ptr<host_t> reply_host;
    zlink::framework::runtime::host::ready_record_t owner;
    struct reply_probe_t
    {
        std::promise<std::vector<zlink::message_t>> replied;
        std::atomic_int calls{0};
    };
    std::shared_ptr<reply_probe_t> probe = std::make_shared<reply_probe_t> ();
    std::future<std::vector<zlink::message_t>> reply = probe->replied.get_future ();

    native_actor_relay_fixture_t (
      const std::shared_ptr<zlink::framework::detail::spot_node_builder_state_t> &node,
      const zlink::framework::actor_ref_t &actor,
      bool trace = true) :
        owner{.owner_kind = zlink::framework::runtime::host::owner_kind_t::actor,
              .domain = zlink::framework::runtime::host::ready_domain_t::application,
              .actor = actor}
    {
        auto dispatch = node->dispatch;
        if (trace) {
            logging.use_file ("native-relay.flow")
              .set_min_level (zlink::framework::log_level_t::debug);
            dispatch.message_flow (zlink::framework::message_flow_log_mode_t::detailed);
            zlink::framework::detail::dispatch_options_access_t::set_logger (
              dispatch, logging.create_logger ("native-relay"));
        }
        zlink::framework::runtime::host::host_options_t options{
          .mesh = {.descriptor = {.mesh_name = "native-relay",
                                  .node_routing_id =
                                    zlink::routing_id_t::from ("actor-a").to_bytes (),
                                  .lifecycle_generation = 2,
                                  .descriptor_revision = 1,
                                  .advertised_endpoint = "tcp://127.0.0.1:0"},
                   .runtime_failures =
                     std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()},
          .object_stable_types = {"player"}};

        options.mesh.dispatch = dispatch;
        reply_host = std::make_shared<host_t> (std::move (options));
        node->dispatch = dispatch;
        zlink::framework::service_collection_t services;
        services.add_singleton<zlink::framework::detail::actor_gateway_runtime_t> ();
        services.add_singleton<zlink::framework::serializer_registry_t> ();
        provider = services.build_provider ();
        node->root_services = provider;
        node->actor_types_by_id.emplace (std::string (actor.actor_id ().value ()), "player");
        node->native_node = reply_host;
    }

    ~native_actor_relay_fixture_t () { reply_host->close (); }

    void observe_reply (zlink::framework::runtime::host::reply_token_t &token)
    {
        auto original = std::move (token.local_reply);
        token.local_reply = [probe = probe, original = std::move (original)] (const auto &parts) {
            const auto invocation = probe->calls.fetch_add (1, std::memory_order_acq_rel);
            const auto accepted = !original || original (parts);
            if (invocation == 0)
                probe->replied.set_value (parts);
            return accepted;
        };
    }

    zlink::framework::runtime::host::receive_record_t
    request_record (const zlink::routing_id_t &source,
                    zlink::framework::runtime::host::call_id_t operation,
                    std::uint64_t reply_route)
    {
        namespace host = zlink::framework::runtime::host;
        host::receive_record_t record{.kind = host::record_kind_t::actor_request,
                                      .domain = host::ready_domain_t::application};
        record.operation_id = operation;
        record.source_node_rid = source;
        record.reply_route_id = reply_route;
        record.reply_token.host = reply_host;
        observe_reply (record.reply_token);
        return record;
    }

    // Returns once the record is handed to its owner. The future becomes ready at
    // the terminal, and is already ready when the dispatch did not defer one.
    std::optional<std::future<void>>
    start_dispatch_parts (zlink::framework::detail::spot_node_runtime_t &spots,
                          const zlink::framework::runtime::host::receive_record_t &record,
                          std::vector<zlink::message_t> &parts,
                          runtime::handler_entry_t handler_entry = {})
    {
        auto parked = std::make_shared<std::promise<void>> ();
        auto parking = parked->get_future ();
        bool deferred = false;
        const auto header =
          zlink::framework::runtime::decode_mesh_record_header (record, parts, false);
        if (!header
            || !spots.dispatch_mesh_record (
              owner, record, parts, header.value (), provider, serializers,
              [parked] { parked->set_value (); }, &deferred, std::move (handler_entry)))
            return std::nullopt;
        if (deferred)
            return parking;
        std::promise<void> finished;
        finished.set_value ();
        return finished.get_future ();
    }

    bool dispatch_parts (zlink::framework::detail::spot_node_runtime_t &spots,
                         const zlink::framework::runtime::host::receive_record_t &record,
                         std::vector<zlink::message_t> &parts,
                         runtime::handler_entry_t handler_entry = {})
    {
        const auto parking = start_dispatch_parts (spots, record, parts, std::move (handler_entry));
        return parking && parking->wait_for (std::chrono::seconds (2)) == std::future_status::ready;
    }

    bool dispatch (zlink::framework::detail::spot_node_runtime_t &spots,
                   const zlink::framework::runtime::host::receive_record_t &record,
                   const zlink::framework::runtime::messaging::envelope_header_t &header,
                   std::string payload)
    {
        auto encoded =
          zlink::framework::detail::encode_actor_packet (header, zlink::message_t::from (payload));
        auto parts = std::move (encoded).take_items ();
        return dispatch_parts (spots, record, parts);
    }
};

template <typename Invoke>
void install_native_relay_handler (const std::shared_ptr<detail::spot_node_builder_state_t> &node,
                                   const actor_ref_t &actor,
                                   serializer_registry_t &serializers,
                                   std::string packet_name,
                                   Invoke invoke,
                                   spot_handler_kind_t kind = spot_handler_kind_t::actor_request)
{
    using namespace detail;
    const auto key = "player:" + std::string (actor.actor_id ().value ());
    spot_node_builder_state_t::actor_factory_registration_t factory;
    factory.actor_type = std::type_index (typeid (int));
    factory.create_instance = [] (std::string) { return std::make_shared<int> (7); };
    factory.configure_instance = [] (void *, const actor_ref_t &, void *) {};
    node->actor_factories.emplace ("player", std::move (factory));
    node->actor_instances.emplace (key, std::make_shared<int> (7));
    node->actor_generations.emplace (key, actor.object_generation ());

    auto spot = std::make_shared<spot_context_state_t> ();
    spot->node = node;
    spot->node_rid = actor.node_rid ();
    spot->spot_id = spot_id_t ("stable-spot");
    spot->spot_name = "stable";
    spot->spot_instance = std::make_shared<int> (1);
    spot->channel_runtime = runtime_failure_fixture<channel_runtime_state_t> ();
    spot->channel_runtime->serializers = &serializers;
    spot->serial_executor = node->worker_executor;
    node->spot_contexts_by_id.emplace (spot->spot_id, spot_context_access_t::create (spot));
    node->actor_spot_ids.emplace (key, spot->spot_id);
    node->actor_routes.emplace (key, spot_route_t{actor.node_rid (), spot->spot_id, "stable"});

    spot->handlers.push_back (
      spot_handler_descriptor_t{kind, std::move (packet_name), "", std::type_index (typeid (int)),
                                std::type_index (typeid (void)), std::type_index (typeid (int)),
                                std::type_index (typeid (void))});
    spot->handler_invokers.push_back (std::move (invoke));
}

int stable_actor_dispatch_skips_handoff_metadata_allocations ()
{
    using namespace zlink::framework::detail;
    namespace host = runtime::host;
    namespace allocations = zlink::framework::tests;
    const std::array handoff_keys{std::string_view (actor_handoff_source_node_key),
                                  actor_handoff_parking_node_key, actor_handoff_operation_high_key,
                                  actor_handoff_operation_low_key, actor_handoff_reply_route_key};
    // Calibrate the allocation sizes on this standard library. The measured
    // payload and its ordinary metadata fit in short strings.
    std::array<allocations::allocation_event_t, handoff_keys.size ()> key_events{};
    allocations::allocation_event_log_t keys{key_events.data (), key_events.size ()};
    std::array<std::string, handoff_keys.size ()> strings;
    {
        allocations::allocation_event_scope_t track_keys (keys);
        (void) allocations::count_allocations ([&] {
            std::transform (handoff_keys.begin (), handoff_keys.end (), strings.begin (),
                            [] (const auto key) { return std::string (key); });
        });
    }
    if (keys.overflow || keys.count != key_events.size ()
        || !std::equal (strings.begin (), strings.end (), handoff_keys.begin ()))
        return 1;

    constexpr auto wait_limit = std::chrono::seconds (5);
    const auto dispatch = [&] (host::record_kind_t kind,
                               bool with_metadata) -> std::optional<std::size_t> {
        const auto is_request = kind == host::record_kind_t::actor_request;
        auto node = runtime_failure_fixture<spot_node_builder_state_t> ("actor-a");
        node->worker_executor =
          std::make_shared<runtime::offload_executor_t> (1, "stable-owner-worker");
        const auto actor = test_actor_ref ("actor-a", "player", "stable-actor", 1);
        spot_node_runtime_t spots (node);
        native_actor_relay_fixture_t fixture (node, actor, false);
        auto handler_calls = std::make_shared<std::atomic_uint> (0);
        auto received_handoff_keys = std::make_shared<std::atomic_uint> (0);
        auto handler_entered = std::make_shared<std::promise<bool>> ();
        auto entry = handler_entered->get_future ();
        // The thread that completes a request also builds its deduplication key,
        // whose size matches a handoff key. Holding the handler until the
        // measurement ends keeps that work on the owner worker; the handoff lookups
        // all run before the handler is queued.
        std::promise<void> measurement_ended;
        const auto handler_released = measurement_ended.get_future ().share ();
        install_native_relay_handler (
          node, actor, fixture.serializers, "StablePacket",
          [handler_released, wait_limit, handler_calls, received_handoff_keys, handler_entered,
           handoff_keys,
           with_metadata] (void *, void *, service_provider_t &, serializer_registry_t &,
                           const zlink::message_t &payload,
                           const spot_inbound_message_t &metadata) -> task_t<zlink::message_t> {
              if (handler_released.wait_for (wait_limit) != std::future_status::ready) {
                  std::cerr << "handler was not released: the measurement did not "
                               "end in time\n";
                  co_return result_t<zlink::message_t>::failure (
                    framework_error_kind_t::internal_failure, "handler was not released");
              }
              const auto count =
                std::count_if (handoff_keys.begin (), handoff_keys.end (),
                               [&] (const auto key) { return metadata.contains (key); });
              received_handoff_keys->fetch_add (static_cast<unsigned> (count),
                                                std::memory_order_relaxed);
              if (handler_calls->fetch_add (1, std::memory_order_relaxed) == 0) {
                  const auto marker = metadata.find ("app");
                  handler_entered->set_value (with_metadata ? marker == "tag" : !marker);
              }
              co_return payload;
          },
          is_request ? spot_handler_kind_t::actor_request : spot_handler_kind_t::actor_send);
        runtime::messaging::envelope_header_t header;
        header.kind = is_request ? runtime::messaging::message_kind_t::request
                                 : runtime::messaging::message_kind_t::command;
        header.message_name = "StablePacket";
        if (with_metadata)
            header.metadata.insert_or_assign ("app", "tag");
        auto parts = encode_actor_packet (header, zlink::message_t::from ("payload")).take_items ();
        host::receive_record_t inbound{.kind = kind, .domain = host::ready_domain_t::application};
        inbound.source_node_rid = zlink::routing_id_t::from ("requester");
        if (is_request)
            inbound = fixture.request_record (inbound.source_node_rid, {41, 43}, 47);

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        actor_handoff_metadata_writes.store (0, std::memory_order_relaxed);
#endif
        std::array<allocations::allocation_event_t, 512> events{};
        allocations::allocation_event_log_t log{events.data (), events.size ()};
        std::optional<std::future<void>> parking;
        {
            allocations::allocation_event_scope_t track_dispatch (log);
            (void) allocations::count_allocations (
              [&] { parking = fixture.start_dispatch_parts (spots, inbound, parts); });
        }
        measurement_ended.set_value ();
        const auto surface = is_request ? "actor_request" : "actor_send";
        if (!parking || log.overflow) {
            std::cerr << surface << " dispatched=" << parking.has_value ()
                      << " overflow=" << log.overflow << '\n';
            return std::nullopt;
        }
        if (parking->wait_for (wait_limit) != std::future_status::ready) {
            std::cerr << surface << " dispatch did not finish after the handler was released\n";
            return std::nullopt;
        }
        if (is_request) {
            if (fixture.reply.wait_for (wait_limit) != std::future_status::ready) {
                std::cerr << surface << " reply did not arrive\n";
                return std::nullopt;
            }
            const auto terminal =
              decode_actor_reply (runtime::messaging::message_parts_t (fixture.reply.get ()));
            if (!terminal || !terminal.value () || terminal.value ()->to_string () != "payload")
                return std::nullopt;
        }
        if (entry.wait_for (wait_limit) != std::future_status::ready) {
            std::cerr << surface << " handler did not run\n";
            return std::nullopt;
        }
        if (!entry.get ()) {
            std::cerr << surface << " handler observed unexpected application metadata\n";
            return std::nullopt;
        }
        node->worker_executor->drain ();
        const auto handlers = handler_calls->load (std::memory_order_relaxed);
        const auto replies = fixture.probe->calls.load (std::memory_order_acquire);
        const auto handoff_keys_received = received_handoff_keys->load (std::memory_order_relaxed);
        const auto matching =
          std::count_if (events.begin (), events.begin () + log.count, [&] (const auto &event) {
              return std::any_of (key_events.begin (), key_events.end (),
                                  [&] (const auto &key) { return key.size == event.size; });
          });
        std::cerr << surface << " app_metadata=" << with_metadata
                  << " handoff_key_sized_allocations=" << matching << " handler_calls=" << handlers
                  << " reply_calls=" << replies
                  << " handoff_keys_received=" << handoff_keys_received << '\n';
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        const auto writes = actor_handoff_metadata_writes.load (std::memory_order_relaxed);
        std::cerr << "handoff_metadata_writes=" << writes << " expected=0\n";
        if (writes != 0)
            return std::nullopt;
#endif
        spots.release_native_handles ();
        if (handoff_keys_received != 0 || handlers != 1 || replies != (is_request ? 1 : 0))
            return std::nullopt;
        return matching;
    };

    bool passed = true;
    // An empty metadata map controls for other allocations of the same sizes.
    for (const auto kind : {host::record_kind_t::actor_send, host::record_kind_t::actor_request}) {
        const auto empty = dispatch (kind, false);
        const auto populated = dispatch (kind, true);
        passed &= empty && populated && *empty == *populated;
    }
    std::cerr << "sizeof(serial_application_record_t)="
              << sizeof (runtime::serial_application_record_t) << '\n';
    return passed ? 0 : 5;
}

int local_relay_failure_returns_without_waiting_for_handoff_deadline ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    namespace runtime = zlink::framework::runtime;
    auto node =
      zlink::framework::test::runtime_failure_fixture<spot_node_builder_state_t> ("actor-a");
    spot_node_builder_state_t::actor_factory_registration_t factory;
    factory.actor_type = std::type_index (typeid (int));
    factory.create_instance = [] (std::string) { return std::make_shared<int> (7); };
    factory.configure_instance = [] (void *, const actor_ref_t &, void *) {};
    node->actor_factories.emplace ("player", std::move (factory));
    const auto actor = test_actor_ref ("actor-a", "player", "missing-actor", 1);
    spot_node_runtime_t spots (node);
    native_actor_relay_fixture_t fixture (node, actor);
    runtime::messaging::envelope_header_t header;
    header.kind = runtime::messaging::message_kind_t::request;
    header.message_name = "MissingActorProbe";
    auto record = fixture.request_record (zlink::routing_id_t::from ("actor-a"), {41, 43}, 47);
    if (!fixture.dispatch (spots, record, header, "ping")
        || fixture.reply.wait_for (std::chrono::seconds (2)) != std::future_status::ready)
        return 1;
    const auto failed =
      decode_actor_reply (runtime::messaging::message_parts_t (fixture.reply.get ()));
    const auto pending_empty =
      node->lane.run ([&] { return node->pending_handoff_requests.empty (); }).get ();
    return !failed && failed.error_kind () == framework_error_kind_t::not_found
               && fixture.probe->calls.load (std::memory_order_acquire) == 1 && pending_empty
             ? 0
             : 2;
}

namespace
{
enum class handoff_race_t
{
    cancel,
    deadline,
    shutdown,
    reply
};

int run_handoff_terminal_race (handoff_race_t race)
{
    using namespace detail;
    using namespace std::chrono_literals;
    namespace host = runtime::host;

    auto node = runtime_failure_fixture<spot_node_builder_state_t> ("actor-a");
    node->worker_executor = std::make_shared<runtime::offload_executor_t> (1, "handoff-race");
    const auto actor = test_actor_ref ("actor-a", "player", "race-actor", 1);
    spot_node_runtime_t spots (node);
    native_actor_relay_fixture_t fixture (node, actor);
    if (!node->actor_transfer_coordinator->try_begin_local ("player:race-actor"))
        return 1;
    fixture.reply_host->configure_stateful_dispatch (
      [] (const runtime::stateful::accepted_record_authority_query_t &query)
        -> task_t<std::optional<runtime::stateful::accepted_record_authority_t>> {
          co_return runtime::stateful::accepted_record_authority_t{
            {"race-requester", 17, query.source_node_routing_id, query.source_node_generation}, 37};
      });
    fixture.reply_host->start ();
    const auto native_actor = fixture.reply_host->create_actor ("player", "race-actor");

    auto handler_calls = std::make_shared<std::atomic_uint> (0);
    auto handler_entered = std::make_shared<task_completion_source_t<void>> ();
    auto release_reply = std::make_shared<task_completion_source_t<void>> ();
    install_native_relay_handler (node, actor, fixture.serializers, "RaceRequest",
                                  [handler_calls, handler_entered, release_reply] (
                                    void *, void *, service_provider_t &, serializer_registry_t &,
                                    const zlink::message_t &body,
                                    const spot_inbound_message_t &) -> task_t<zlink::message_t> {
                                      handler_calls->fetch_add (1, std::memory_order_relaxed);
                                      handler_entered->complete (result_t<void>::success ());
                                      co_await release_reply->task ();
                                      co_return body;
                                  });
    auto queue = spots.actor_application_queue ("race-actor").result ().value ();
    if (!queue)
        return 2;
    auto release_open = std::make_shared<task_completion_source_t<void>> ();
    const auto gated_open = [] (spot_node_runtime_t runtime, actor_ref_t target,
                                task_t<void> released) -> task_t<result_t<void>> {
        co_await released;
        co_return co_await runtime.open_local_actor_handoff (std::move (target));
    };

    runtime::messaging::envelope_header_t header;
    header.kind = runtime::messaging::message_kind_t::request;
    header.message_name = "RaceRequest";
    auto parts =
      encode_actor_packet (header, zlink::message_t::from ("race-payload")).take_items ();
    host::pending_operation_t pending;
    auto terminal_calls = std::make_shared<std::atomic_uint> (0);
    auto observed = std::make_shared<task_completion_source_t<host::operation_completion_t>> ();
    auto completion = pending.completion->task ();
    detail::observe_task_terminal (completion, [terminal_calls, observed] (auto result) {
        terminal_calls->fetch_add (1, std::memory_order_relaxed);
        observed->complete (std::move (result));
    });
    auto submitted =
      fixture.reply_host->request_to_actor (native_actor.ref (), parts, pending, 30s);
    if (const auto outcome = finite_task_result (std::move (submitted), 2s);
        !outcome || !*outcome || outcome->value () != zlink::submit_result_t::ok)
        return 3;
    const auto submitted_at = runtime::foundation::operation_registry_t::clock_t::now ();
    runtime::application_job_queue_t jobs (runtime::application_job_queue_configuration_t{});
    auto supply =
      jobs.try_reserve_supply (runtime::application_job_queue_t::source_kind_t::unpausable);
    if (!supply
        || jobs.try_reserve_supply (runtime::application_job_queue_t::source_kind_t::unpausable))
        return 4;
    auto permit_returns = std::make_shared<std::atomic_uint> (0);
    bool dispatched = false;
    auto dispatch = fixture.reply_host->dispatch_ready (
      [&] (const auto &, const auto &incoming, auto frames, auto) {
          if (incoming.kind != host::record_kind_t::actor_request)
              return;
          runtime::handler_entry_t entry (
            [release = incoming.before_application_handler, permit_returns] {
                permit_returns->fetch_add (1, std::memory_order_relaxed);
                if (release)
                    release ();
            },
            std::move (*supply));
          dispatched = fixture.dispatch_parts (spots, incoming, frames, std::move (entry));
      });
    const auto dispatched_result = finite_task_result (std::move (dispatch), 2s);
    if (!dispatched_result || !*dispatched_result || !dispatched
        || observed->task ().await_ready ())
        return 5;

    auto opening = gated_open (spots, actor, release_open->task ());
    scope_exit_t clear_gates ([&] {
        release_open->complete (result_t<void>::success ());
        release_reply->complete (result_t<void>::success ());
        queue->drain ();
    });
    if (race == handoff_race_t::cancel) {
        spots.cancel_local_actor_handoff (actor);
    } else {
        release_open->complete (result_t<void>::success ());
        const auto entered = finite_task_result (handler_entered->task (), 2s);
        if (!entered || !*entered || observed->task ().await_ready ())
            return 6;
        if (race == handoff_race_t::deadline) {
            const auto expired = finite_task_result (
              fixture.reply_host->transport ().expire_requests (submitted_at + 30s + 1ms), 2s);
            if (!expired || !*expired || expired->value () != 1)
                return 7;
        } else if (race == handoff_race_t::shutdown) {
            fixture.reply_host->close ();
        } else {
            release_reply->complete (result_t<void>::success ());
        }
    }
    const auto terminal = finite_task_result (observed->task (), 2s);
    if (!terminal)
        return 8;
    if (race == handoff_race_t::cancel) {
        if (!*terminal || terminal->value ().record.operation_id != pending.id)
            return 9;
        const auto reply =
          decode_actor_reply (runtime::messaging::message_parts_t (terminal->value ().parts));
        if (reply || reply.error_kind () != framework_error_kind_t::unavailable)
            return 10;
    } else if (race == handoff_race_t::reply) {
        if (!*terminal || terminal->value ().record.operation_id != pending.id)
            return 9;
        const auto reply =
          decode_actor_reply (runtime::messaging::message_parts_t (terminal->value ().parts));
        const auto expired = finite_task_result (
          fixture.reply_host->transport ().expire_requests (submitted_at + 30s + 1ms), 2s);
        if (!reply || !reply.value () || reply.value ()->to_string () != "race-payload" || !expired
            || !*expired || expired->value () != 0)
            return 10;
        fixture.reply_host->close ();
    } else if (*terminal
               || terminal->error_kind ()
                    != (race == handoff_race_t::deadline ? framework_error_kind_t::deadline_exceeded
                                                         : framework_error_kind_t::shutting_down)) {
        std::cerr << "unexpected handoff race terminal "
                  << static_cast<int> (terminal->error_kind ()) << '\n';
        return 11;
    }
    clear_gates.run ();
    const auto opened = finite_task_result (std::move (opening), 2s);
    const auto handler_count = handler_calls->load (std::memory_order_relaxed);
    const auto reply_count = terminal_calls->load (std::memory_order_relaxed);
    const auto permit_count = permit_returns->load (std::memory_order_relaxed);
    const auto reclaimed =
      jobs.try_reserve_supply (runtime::application_job_queue_t::source_kind_t::unpausable);
    std::cerr << "handoff_race=" << static_cast<int> (race) << " handlers=" << handler_count
              << " replies=" << reply_count << " permit_returns=" << permit_count << '\n';
    spots.release_native_handles ();
    return opened && *opened && opened->value () && reclaimed
               && !jobs.try_reserve_supply (
                 runtime::application_job_queue_t::source_kind_t::unpausable)
               && handler_count == (race == handoff_race_t::cancel ? 0u : 1u) && reply_count == 1
               && permit_count == 1
             ? 0
             : 12;
}
} // namespace

int native_handoff_terminal_races ()
{
    for (const auto race : {handoff_race_t::cancel, handoff_race_t::deadline,
                            handoff_race_t::shutdown, handoff_race_t::reply}) {
        if (const auto result = run_handoff_terminal_race (race); result != 0) {
            std::cerr << "handoff_race=" << static_cast<int> (race) << " result=" << result << '\n';
            return result;
        }
    }
    return 0;
}

int local_turn_registers_reply_before_followup_push ()
{
    using namespace zlink::framework;
    using namespace detail;
    namespace host = runtime::host;

    const auto run = [] (user_spot_execution_mode_t mode, bool fail_reply, bool disconnect,
                         bool entry_spot, int relay_scenario) {
        const auto fail = [&] (std::string_view stage) {
            std::cerr << "reply_order stage=" << stage << " mode=" << static_cast<int> (mode)
                      << " entry=" << entry_spot << " error=" << fail_reply
                      << " disconnect=" << disconnect << " relays=" << relay_scenario << '\n';
            return false;
        };
        auto node = runtime_failure_fixture<spot_node_builder_state_t> ("actor-a");
        node->worker_executor = std::make_shared<runtime::offload_executor_t> (1, "reply-order");
        const auto actor = test_actor_ref ("actor-a", "player", "reply-order-actor", 1);
        spot_node_runtime_t spots (node);
        native_actor_relay_fixture_t fixture (node, actor, false);
        auto handler_calls = std::make_shared<std::atomic_uint> (0);
        auto push_calls = std::make_shared<std::atomic_uint> (0);
        auto push_entered = std::make_shared<std::promise<void>> ();
        auto push_entered_future = push_entered->get_future ();
        install_native_relay_handler (
          node, actor, fixture.serializers, "ReplyOrderRequest",
          [handler_calls, fail_reply] (void *, void *, service_provider_t &,
                                       serializer_registry_t &, const zlink::message_t &payload,
                                       const spot_inbound_message_t &) -> task_t<zlink::message_t> {
              handler_calls->fetch_add (1, std::memory_order_relaxed);
              if (fail_reply)
                  return task_t<zlink::message_t> (result_t<zlink::message_t>::failure (
                    framework_error_kind_t::invalid_operation, "request rejected"));
              return task_t<zlink::message_t> (result_t<zlink::message_t>::success (payload));
          });
        const auto spot_found = node->spot_contexts_by_id.find (spot_id_t ("stable-spot"));
        if (spot_found == node->spot_contexts_by_id.end ())
            return false;
        const auto spot = spot_context_access_t::state (spot_found->second);
        spot->execution_mode = mode;
        if (entry_spot)
            spot->lifecycle_domain = spot_lifecycle_domain_t::entry ();
        spot->handlers.push_back (spot_handler_descriptor_t{
          spot_handler_kind_t::actor_send, "ReplyOrderPush", "", std::type_index (typeid (int)),
          std::type_index (typeid (void)), std::type_index (typeid (int)),
          std::type_index (typeid (void))});
        spot->handler_invokers.push_back (
          [push_calls, push_entered] (void *, void *, service_provider_t &, serializer_registry_t &,
                                      const zlink::message_t &,
                                      const spot_inbound_message_t &) -> task_t<zlink::message_t> {
              push_calls->fetch_add (1, std::memory_order_relaxed);
              push_entered->set_value ();
              return task_t<zlink::message_t> (
                result_t<zlink::message_t>::success (zlink::message_t{}));
          });

        auto closed = std::make_shared<std::stop_source> ();
        auto reply_submission = std::make_shared<stream_reply_submission_t> (
          std::shared_ptr<void>{}, closed->get_token ());
        auto admit_reply = std::make_shared<std::function<void ()>> ();
        auto slot_reserved = std::make_shared<std::promise<void>> ();
        auto slot_reserved_future = slot_reserved->get_future ();
        reply_submission->reply_reservation (
          [admit_reply, slot_reserved] (std::function<void ()> on_admission) {
              *admit_reply = std::move (on_admission);
              slot_reserved->set_value ();
              return std::static_pointer_cast<void> (std::make_shared<int> (0));
          });
        auto relay_guard = reply_submission->begin_relay ();
        stream_reply_submission_t::relay_guard_t overlapping_relay_guard;
        if (relay_scenario == 1) {
            relay_guard = {};
            overlapping_relay_guard = reply_submission->begin_relay ();
        } else if (relay_scenario == 2) {
            overlapping_relay_guard = reply_submission->begin_relay ();
        }
        auto request =
          fixture.request_record (zlink::routing_id_t::from ("session-owner"), {17, 19}, 23);
        request.reply_token.stream_reply_submission = reply_submission;
        runtime::messaging::envelope_header_t request_header;
        request_header.kind = runtime::messaging::message_kind_t::request;
        request_header.message_name = "ReplyOrderRequest";
        auto request_parts =
          encode_actor_packet (request_header, zlink::message_t::from ("request")).take_items ();
        auto request_terminal = fixture.start_dispatch_parts (spots, request, request_parts);
        if (!request_terminal)
            return fail ("request-dispatch");
        const bool overlapping = relay_scenario == 2;
        const auto limit = std::chrono::seconds (2);
        if (overlapping) {
            // Neither overlapping relay owns the final reply slot.
            if (fixture.reply.wait_for (limit) != std::future_status::ready
                || slot_reserved_future.wait_for (std::chrono::milliseconds::zero ())
                     == std::future_status::ready)
                return fail ("overlapping-reply");
        } else if (slot_reserved_future.wait_for (limit) != std::future_status::ready
                   || fixture.reply.wait_for (std::chrono::milliseconds::zero ())
                        == std::future_status::ready)
            return fail ("reply-submit");

        host::receive_record_t followup{.kind = host::record_kind_t::actor_send,
                                        .domain = host::ready_domain_t::application};
        followup.source_node_rid = zlink::routing_id_t::from ("session-owner");
        runtime::messaging::envelope_header_t push_header;
        push_header.kind = runtime::messaging::message_kind_t::command;
        push_header.message_name = "ReplyOrderPush";
        auto push_parts = encode_actor_packet (push_header, zlink::message_t{}).take_items ();
        auto push_terminal = fixture.start_dispatch_parts (spots, followup, push_parts);
        if (!push_terminal || push_entered_future.wait_for (limit) != std::future_status::ready)
            return fail ("turn-release");

        if (!overlapping) {
            if (request_terminal->wait_for (std::chrono::milliseconds::zero ())
                  == std::future_status::ready
                || fixture.reply.wait_for (std::chrono::milliseconds::zero ())
                     == std::future_status::ready)
                return fail ("premature-reply");
            if (!*admit_reply)
                return fail ("reply-slot");
            (*admit_reply) ();
        }
        relay_guard = {};
        overlapping_relay_guard = {};
        if (fixture.reply.wait_for (limit) != std::future_status::ready)
            return fail ("reply-admission");
        const auto response =
          decode_actor_reply (runtime::messaging::message_parts_t (fixture.reply.get ()));
        if (fixture.probe->calls.load (std::memory_order_acquire) != 1
            || (fail_reply
                  ? response || response.error_kind () != framework_error_kind_t::invalid_operation
                  : !response || !response.value ()
                      || response.value ()->to_string () != "request"))
            return fail ("reply-payload");

        if (disconnect)
            closed->request_stop ();
        else
            reply_submission->complete ();
        if (request_terminal->wait_for (limit) != std::future_status::ready
            || push_terminal->wait_for (limit) != std::future_status::ready
            || push_entered_future.wait_for (limit) != std::future_status::ready
            || handler_calls->load (std::memory_order_acquire) != 1
            || push_calls->load (std::memory_order_acquire) != 1)
            return fail ("turn-release");
        node->worker_executor->drain ();
        spots.release_native_handles ();
        return true;
    };

    for (const auto mode :
         {user_spot_execution_mode_t::per_actor, user_spot_execution_mode_t::spot_wide}) {
        for (const bool fail_reply : {false, true}) {
            for (int relay_scenario = 0; relay_scenario < 3; ++relay_scenario) {
                if (!run (mode, fail_reply, false, false, relay_scenario)
                    || !run (mode, fail_reply, true, false, relay_scenario))
                    return 1;
            }
        }
    }
    for (const bool fail_reply : {false, true}) {
        for (int relay_scenario = 0; relay_scenario < 3; ++relay_scenario) {
            if (!run (user_spot_execution_mode_t::spot_wide, fail_reply, false, true,
                      relay_scenario)
                || !run (user_spot_execution_mode_t::spot_wide, fail_reply, true, true,
                         relay_scenario))
                return 2;
        }
    }
    return 0;
}

int acquire_turn_settles_reply_before_followup_push ()
{
    using namespace zlink::framework;
    using namespace detail;
    namespace host = runtime::host;

    const auto run = [] (user_spot_execution_mode_t mode, bool fail_reply, bool entry_spot) {
        const auto fail = [&] (std::string_view stage) {
            std::cerr << "acquire_reply_order stage=" << stage
                      << " mode=" << static_cast<int> (mode) << " entry=" << entry_spot
                      << " error=" << fail_reply << '\n';
            return false;
        };
        auto node = runtime_failure_fixture<spot_node_builder_state_t> ("actor-a");
        node->worker_executor =
          std::make_shared<runtime::offload_executor_t> (1, "acquire-reply-order");
        const auto actor = test_actor_ref ("actor-a", "player", "acquire-reply-order-actor", 1);
        spot_node_runtime_t spots (node);
        native_actor_relay_fixture_t fixture (node, actor, false);
        auto handler_calls = std::make_shared<std::atomic_uint> (0);
        auto push_calls = std::make_shared<std::atomic_uint> (0);
        auto turn1_entered = std::make_shared<std::promise<void>> ();
        auto turn1_entered_future = turn1_entered->get_future ();
        auto turn1_completion = std::make_shared<task_completion_source_t<zlink::message_t>> ();
        auto reply_entered = std::make_shared<std::promise<void>> ();
        auto reply_entered_future = reply_entered->get_future ();
        auto release_reply = std::make_shared<std::promise<void>> ();
        auto release_reply_future = release_reply->get_future ().share ();
        auto reply_released = std::make_shared<std::atomic_bool> (false);
        auto reply_finished = std::make_shared<std::atomic_bool> (false);
        auto push_saw_reply_finished = std::make_shared<std::atomic_bool> (false);
        auto push_entered = std::make_shared<std::promise<void>> ();
        auto push_entered_future = push_entered->get_future ();
        const auto ensure_reply_released = [release_reply, reply_released] {
            if (!reply_released->exchange (true, std::memory_order_acq_rel))
                release_reply->set_value ();
        };
        struct release_guard_t
        {
            std::function<void ()> release;
            ~release_guard_t ()
            {
                if (release)
                    release ();
            }
        } release_guard{ensure_reply_released};

        install_native_relay_handler (
          node, actor, fixture.serializers, "AcquireReplyOrderRequest",
          [handler_calls, turn1_entered, turn1_completion] (
            void *, void *, service_provider_t &, serializer_registry_t &, const zlink::message_t &,
            const spot_inbound_message_t &) -> task_t<zlink::message_t> {
              handler_calls->fetch_add (1, std::memory_order_relaxed);
              turn1_entered->set_value ();
              return turn1_completion->task ();
          });
        const auto spot_found = node->spot_contexts_by_id.find (spot_id_t ("stable-spot"));
        if (spot_found == node->spot_contexts_by_id.end ())
            return fail ("spot-missing");
        const auto spot = spot_context_access_t::state (spot_found->second);
        spot->execution_mode = mode;
        if (entry_spot)
            spot->lifecycle_domain = spot_lifecycle_domain_t::entry ();
        spot->handlers.push_back (spot_handler_descriptor_t{
          spot_handler_kind_t::actor_send, "AcquireReplyOrderPush", "",
          std::type_index (typeid (int)), std::type_index (typeid (void)),
          std::type_index (typeid (int)), std::type_index (typeid (void))});
        spot->handler_invokers.push_back (
          [push_calls, reply_finished, push_saw_reply_finished, push_entered] (
            void *, void *, service_provider_t &, serializer_registry_t &, const zlink::message_t &,
            const spot_inbound_message_t &) -> task_t<zlink::message_t> {
              push_calls->fetch_add (1, std::memory_order_relaxed);
              push_saw_reply_finished->store (reply_finished->load (std::memory_order_acquire),
                                              std::memory_order_release);
              push_entered->set_value ();
              return task_t<zlink::message_t> (
                result_t<zlink::message_t>::success (zlink::message_t{}));
          });

        auto request =
          fixture.request_record (zlink::routing_id_t::from ("session-owner"), {29, 31}, 37);
        auto original_local_reply = std::move (request.reply_token.local_reply);
        request.reply_token.local_reply = [original_local_reply = std::move (original_local_reply),
                                           reply_entered, release_reply_future,
                                           reply_finished] (const auto &parts) {
            reply_entered->set_value ();
            (void) release_reply_future.wait_for (std::chrono::seconds (2));
            const bool accepted = !original_local_reply || original_local_reply (parts);
            reply_finished->store (true, std::memory_order_release);
            return accepted;
        };

        runtime::messaging::envelope_header_t request_header;
        request_header.kind = runtime::messaging::message_kind_t::request;
        request_header.message_name = "AcquireReplyOrderRequest";
        auto request_parts =
          encode_actor_packet (request_header, zlink::message_t::from ("request")).take_items ();
        auto request_terminal = fixture.start_dispatch_parts (spots, request, request_parts);
        if (!request_terminal)
            return fail ("request-dispatch");

        const auto limit = std::chrono::seconds (2);
        if (turn1_entered_future.wait_for (limit) != std::future_status::ready)
            return fail ("turn1-enter");

        host::receive_record_t followup{.kind = host::record_kind_t::actor_send,
                                        .domain = host::ready_domain_t::application};
        followup.source_node_rid = zlink::routing_id_t::from ("session-owner");
        runtime::messaging::envelope_header_t push_header;
        push_header.kind = runtime::messaging::message_kind_t::command;
        push_header.message_name = "AcquireReplyOrderPush";
        auto push_parts = encode_actor_packet (push_header, zlink::message_t{}).take_items ();
        auto push_terminal = fixture.start_dispatch_parts (spots, followup, push_parts);
        if (!push_terminal)
            return fail ("push-dispatch");
        if (push_entered_future.wait_for (std::chrono::milliseconds (50))
            == std::future_status::ready)
            return fail ("push-before-turn1-complete");

        std::thread completer ([turn1_completion, fail_reply] {
            if (fail_reply) {
                turn1_completion->complete (result_t<zlink::message_t>::failure (
                  framework_error_kind_t::invalid_operation, "request rejected"));
            } else {
                turn1_completion->complete (
                  result_t<zlink::message_t>::success (zlink::message_t::from ("request")));
            }
        });
        struct join_guard_t
        {
            std::thread &thread;
            std::function<void ()> release;
            ~join_guard_t ()
            {
                if (release)
                    release ();
                if (thread.joinable ())
                    thread.join ();
            }
        } join_guard{completer, ensure_reply_released};

        if (reply_entered_future.wait_for (limit) != std::future_status::ready)
            return fail ("reply-enter");
        if (push_entered_future.wait_for (std::chrono::milliseconds (50))
            == std::future_status::ready) {
            ensure_reply_released ();
            completer.join ();
            node->worker_executor->drain ();
            spots.release_native_handles ();
            return fail ("push-before-reply-settled");
        }

        ensure_reply_released ();
        completer.join ();
        if (push_entered_future.wait_for (limit) != std::future_status::ready)
            return fail ("push-enter");
        if (!push_saw_reply_finished->load (std::memory_order_acquire))
            return fail ("push-saw-unsettled-reply");
        if (fixture.reply.wait_for (limit) != std::future_status::ready)
            return fail ("reply-future");
        const auto response =
          decode_actor_reply (runtime::messaging::message_parts_t (fixture.reply.get ()));
        if (fixture.probe->calls.load (std::memory_order_acquire) != 1
            || (fail_reply
                  ? response || response.error_kind () != framework_error_kind_t::invalid_operation
                  : !response || !response.value ()
                      || response.value ()->to_string () != "request"))
            return fail ("reply-payload");
        if (request_terminal->wait_for (limit) != std::future_status::ready
            || push_terminal->wait_for (limit) != std::future_status::ready
            || handler_calls->load (std::memory_order_acquire) != 1
            || push_calls->load (std::memory_order_acquire) != 1)
            return fail ("turn-release");
        node->worker_executor->drain ();
        spots.release_native_handles ();
        return true;
    };

    for (const auto mode :
         {user_spot_execution_mode_t::per_actor, user_spot_execution_mode_t::spot_wide}) {
        for (const bool fail_reply : {false, true}) {
            if (!run (mode, fail_reply, false))
                return 1;
        }
    }
    for (const bool fail_reply : {false, true}) {
        if (!run (user_spot_execution_mode_t::spot_wide, fail_reply, true))
            return 2;
    }
    return 0;
}

int session_actor_binding_section5_reply_slot_lifecycle ()
{
    using namespace zlink::framework::detail;
    for (const bool overlapping : {false, true}) {
        auto submission = std::make_shared<stream_reply_submission_t> ();
        bool prior_slot_released = false;
        bool prior_delivery = false;
        submission->reply_reservation ([&] (std::function<void ()>) {
            return std::shared_ptr<void> (new int (0), [&] (void *value) {
                prior_slot_released = true;
                delete static_cast<int *> (value);
            });
        });
        auto first_relay = submission->begin_relay ();
        if (!first_relay || !submission->reserve_reply ([&] { prior_delivery = true; }))
            return 1;
        if (!overlapping)
            first_relay = {};
        auto second_relay = submission->begin_relay ();
        if (!second_relay || !prior_slot_released || !prior_delivery)
            return 2;
        if (overlapping) {
            if (submission->reserve_reply ([] {}))
                return 3;
            first_relay = {};
        }
        if (!submission->reserve_reply ([] {}))
            return 4;
    }
    return 0;
}

namespace
{
bool expect_handoff_bytes (std::string_view boundary,
                           const std::vector<std::vector<std::uint8_t>> &frames)
{
    std::ifstream fixture (cpp_source_root () / "tests/fixtures/actor-handoff-boundary-bytes.txt");
    const auto prefix = std::string (boundary) + '=';
    std::vector<std::string> expected;
    for (std::string line; std::getline (fixture, line);) {
        if (line.starts_with (prefix))
            expected.push_back (line.substr (prefix.size ()));
    }
    if (expected.empty () || expected.size () != frames.size ()) {
        std::cerr << boundary << " expected_frames=" << expected.size ()
                  << " actual_frames=" << frames.size () << '\n';
        return false;
    }

    constexpr std::string_view digits = "0123456789abcdef";
    for (std::size_t index = 0; index < frames.size (); ++index) {
        std::string hex;
        hex.reserve (frames[index].size () * 2);
        for (const auto byte : frames[index]) {
            hex += digits[byte >> 4];
            hex += digits[byte & 15];
        }
        if (hex != expected[index]) {
            const auto difference = std::mismatch (
              hex.begin (), hex.end (), expected[index].begin (), expected[index].end ());
            std::cerr << boundary << " frame=" << index
                      << " first_different_byte=" << (difference.first - hex.begin ()) / 2
                      << " expected_bytes=" << expected[index].size () / 2
                      << " actual_bytes=" << frames[index].size () << '\n';
            return false;
        }
    }
    return true;
}

bool expect_handoff_parts (std::string_view boundary,
                           const runtime::messaging::message_parts_t &parts)
{
    std::vector<std::vector<std::uint8_t>> frames;
    for (const auto &part : parts.items ())
        frames.push_back (part.to_bytes ());
    return expect_handoff_bytes (boundary, frames);
}

bool expect_handoff_codec_bytes (const detail::handoff_packet_t &packet,
                                 const actor_ref_t &actor,
                                 const runtime::protocol::actor_route_fence_t &source_fence)
{
    namespace protocol = runtime::protocol;
    using namespace detail;
    auto metadata =
      spot_inbound_message_t{.content_type = packet.content_type, .values = packet.metadata};
    metadata.values.insert_or_assign ("__zlink.messageFollowHopCount", "3");
    const auto routed = make_spot_actor_packet_route_request (
      actor, spot_id_t ("source"), packet.packet_name, zlink::message_t::from (packet.payload),
      metadata, source_fence, &packet.identity);
    const auto follow_json =
      service_packet_codec_t<spot_actor_packet_route_request_t>::make_serializer ()
        .serialize (routed)
        .to_string ();
    const bool follow_matches =
      expect_handoff_bytes ("follow-output", {{follow_json.begin (), follow_json.end ()}});

    spot_actor_commit_route_request_t commit;
    commit.handoff_backlog.push_back ({packet.packet_name, packet.payload, packet.content_type,
                                       packet.metadata, true, packet.identity});
    const auto backlog_json =
      service_packet_codec_t<spot_actor_commit_route_request_t>::make_serializer ()
        .serialize (commit)
        .to_string ();
    const bool backlog_matches =
      expect_handoff_bytes ("handoff-backlog-json", {{backlog_json.begin (), backlog_json.end ()}});

    runtime::messaging::envelope_header_t terminal;
    terminal.kind = runtime::messaging::message_kind_t::command;
    terminal.channel_name = "node";
    terminal.message_name = "__zlink.actorHandoffTerminal";
    terminal.deadline = "2030-01-02T03:04:05Z";
    const bool terminal_matches = expect_handoff_parts (
      "legacy-terminal", encode_legacy_handoff_terminal (
                           std::move (terminal), packet.identity, source_fence,
                           result_t<zlink::message_t>::success (zlink::message_t::from ("reply"))));

    runtime::messaging::envelope_header_t original;
    original.kind = runtime::messaging::message_kind_t::request;
    original.message_name = packet.packet_name;
    original.content_type = packet.content_type;
    original.metadata.insert_or_assign ("app", "opaque");
    auto parts =
      encode_actor_packet (original, zlink::message_t::from (packet.payload)).take_items ();
    std::vector<std::uint8_t> expected_payload;
    const auto append_size = [&expected_payload] (std::size_t size) {
        for (int shift : {24, 16, 8, 0})
            expected_payload.push_back (static_cast<std::uint8_t> (size >> shift));
    };
    append_size (parts.size ());
    for (const auto &part : parts) {
        const auto bytes = part.to_bytes ();
        append_size (bytes.size ());
        expected_payload.insert (expected_payload.end (), bytes.begin (), bytes.end ());
    }
    protocol::actor_message_header_t transport;
    transport.operation = {41, 43};
    transport.correlation = 47;
    transport.target = source_fence;
    runtime::serial_application_record_t serial;
    serial.actor_handoff_identity = std::make_shared<const handoff_identity_t> (packet.identity);
    serial.payload ().emplace ();
    serial.payload ()->application_record = runtime::stateful::accepted_actor_record (
      transport, {"owner", 1, zlink::routing_id_t::from ("upstream-node").to_bytes (), 1},
      protocol::application_payload_t::from_parts (std::move (parts)), true);
    ::zlink::framework::service::v1::FrozenRecord expected_record;
    auto &source = *expected_record.mutable_source ()->mutable_case_1 ();
    source.set_source_node_rid ("upstream-node");
    source.set_source_node_generation (1);
    source.set_source_owner_id ("owner");
    source.set_source_owner_lease_generation (1);
    expected_record.set_operation_kind (
      ::zlink::framework::service::v1::MESH_OPERATION_KIND_ACTOR_REQUEST);
    expected_record.mutable_operation_id ()->set_high (41);
    expected_record.mutable_operation_id ()->set_low (43);
    expected_record.mutable_reply_route ()->mutable_case_4 ()->set_reply_route_id (47);
    auto &body = *expected_record.mutable_body ()->mutable_case_10 ();
    auto &target = *body.mutable_target_actor ();
    target.set_actor_id (source_fence.actor_id);
    target.set_actor_object_generation (source_fence.object_generation);
    target.set_target_node_rid (source_fence.target_node_routing_id.data (),
                                source_fence.target_node_routing_id.size ());
    target.set_target_node_generation (source_fence.target_node_generation);
    target.set_expected_authority_owner_generation (source_fence.authority_owner_generation);
    target.set_expected_owner_lease_generation (source_fence.owner_lease_generation);
    body.mutable_payload_descriptor ()->set_packet_name ("ZLinkFrameworkMultipart");
    body.mutable_payload_descriptor ()->set_content_type ("application/x-zlink-multipart");
    const auto expected_journal = tests::frame_saved_turn (expected_record, expected_payload);
    const auto actual_journal =
      tests::encode_saved_turn_fixture (*serial.payload ()->application_record);
    expected_record.mutable_operation_id ()->set_low (44);
    const auto wrong_journal = tests::frame_saved_turn (expected_record, expected_payload);
    const bool journal_matches = actual_journal == expected_journal
                                 && actual_journal != wrong_journal
                                 && expect_handoff_bytes ("serial-journal", {actual_journal});
    if (!journal_matches)
        std::cerr << "serial-journal expected_bytes=" << expected_journal.size ()
                  << " actual_bytes=" << actual_journal.size () << '\n';
    return follow_matches && backlog_matches && terminal_matches && journal_matches;
}
} // namespace

int local_relay_preserves_handoff_request_route (bool has_original_operation,
                                                 bool expire_native,
                                                 bool check_codec_bytes)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    namespace runtime = zlink::framework::runtime;

    auto node = zlink::framework::test::runtime_failure_fixture<
      zlink::framework::detail::spot_node_builder_state_t> ("actor-a");
    node->worker_executor =
      std::make_shared<runtime::offload_executor_t> (1, "local-relay-route-worker");
    const auto actor = test_actor_ref ("actor-a", "player", "local-relay-actor", 1);
    const auto key = std::string ("player:local-relay-actor");
    const auto moving =
      has_original_operation
        ? node->actor_transfer_coordinator->try_begin_source_remote (key, "local-relay-hop")
        : node->actor_transfer_coordinator->try_begin_local (key);
    if (!moving)
        return 1;

    runtime::messaging::envelope_header_t header;
    header.kind = runtime::messaging::message_kind_t::request;
    header.message_name = "LocalRelayProbe";
    header.content_type = "application/octet-stream";
    header.correlation_id = "local-relay-correlation";
    const auto source = has_original_operation ? zlink::routing_id_t::from ("upstream-node")
                                               : zlink::routing_id_t::from (std::uint32_t{0});
    const auto operation = has_original_operation ? runtime::protocol::wire_operation_id_t{41, 43}
                                                  : runtime::protocol::wire_operation_id_t{};
    const auto source_fence =
      has_original_operation
        ? runtime::protocol::actor_route_fence_t{"local-relay-actor",
                                                 1,
                                                 zlink::routing_id_t::from ("actor-a").to_bytes (),
                                                 2,
                                                 3,
                                                 5}
        : runtime::protocol::actor_route_fence_t{};
    spot_node_runtime_t spots (node);
    native_actor_relay_fixture_t fixture (node, actor);
    runtime::host::pending_operation_t native_operation;
    auto native_completion = native_operation.completion->task ();
    const auto native_terminals = std::make_shared<std::atomic_int> (0);
    const auto native_terminal_observed =
      std::make_shared<task_completion_source_t<runtime::host::operation_completion_t>> ();
    detail::observe_task_terminal (
      native_completion, [native_terminals, native_terminal_observed] (const auto &result) {
          native_terminals->fetch_add (1, std::memory_order_acq_rel);
          native_terminal_observed->complete (result);
      });
    using operation_clock_t = runtime::foundation::operation_registry_t::clock_t;
    operation_clock_t::time_point registered_before;
    operation_clock_t::time_point registered_after;
    auto record = fixture.request_record (source, {operation.high, operation.low},
                                          has_original_operation ? 47 : 0);
    if (has_original_operation) {
        record.actor_route = source_fence;
        record.message_follow_hop_count = 3;
        if (!fixture.dispatch (spots, record, header, "payload"))
            return 6;
    } else {
        // The caller provides no operation identity. Use the real local host
        // registry and retain its original completion from before submission.
        fixture.reply_host->configure_stateful_dispatch (
          [] (const runtime::stateful::accepted_record_authority_query_t &query)
            -> task_t<std::optional<runtime::stateful::accepted_record_authority_t>> {
              co_return runtime::stateful::accepted_record_authority_t{
                {"native-relay-source-owner", 17, query.source_node_routing_id,
                 query.source_node_generation},
                37};
          });
        fixture.reply_host->start ();
        const auto native_actor = fixture.reply_host->create_actor ("player", "local-relay-actor");
        auto encoded =
          encode_actor_packet (header, zlink::message_t::from (std::string ("payload")));
        registered_before = operation_clock_t::now ();
        const auto submitted = finite_task_result (fixture.reply_host->request_to_actor (
          native_actor.ref (), encoded.items (), native_operation, std::chrono::seconds (30)));
        registered_after = operation_clock_t::now ();
        if (!submitted || !*submitted || submitted->value () != zlink::submit_result_t::ok)
            return 7;
        bool received = false;
        const auto dispatched = finite_task_result (fixture.reply_host->dispatch_ready (
          [&] (const auto &, const auto &incoming, auto parts, auto) {
              if (incoming.kind != runtime::host::record_kind_t::actor_request)
                  return;
              record = incoming;
              fixture.observe_reply (record.reply_token);
              received = fixture.dispatch_parts (spots, record, parts);
          }));
        if (!dispatched || !*dispatched || !received
            || native_operation.id == runtime::host::call_id_t{}
            || record.operation_id != native_operation.id || record.reply_route_id == 0)
            return 8;
    }
    auto backlog = spots.take_actor_handoff_backlog (actor);
    if (backlog.size () != 1 || !backlog.front ().is_request
        || backlog.front ().packet_name != "LocalRelayProbe"
        || backlog.front ().metadata.at ("__zlink.actorRequestId") != header.correlation_id
        // Relocation flow §9 keeps the absolute deadline at the client.
        || backlog.front ().metadata.contains (std::string (actor_handoff_deadline_key)))
        return 2;
    const auto &identity = backlog.front ().identity;
    const auto &metadata = backlog.front ().metadata;
    if (!identity.can_settle () || identity.source_owner_node != record.source_node_rid
        || identity.parking_node != zlink::routing_id_t::from ("actor-a")
        || identity.request->operation
             != runtime::protocol::wire_operation_id_t{record.operation_id.high,
                                                       record.operation_id.low}
        || identity.request->reply_route_id != record.reply_route_id
        || (has_original_operation
            && (metadata.at (std::string (actor_handoff_route_actor_id_key))
                  != source_fence.actor_id
                || metadata.at (std::string (actor_handoff_route_lease_generation_key)) != "5"
                || metadata.at (std::string (actor_handoff_hop_count_key)) != "3")))
        return 3;
    if (metadata.contains (std::string (actor_handoff_source_node_key))
        || metadata.contains (std::string (actor_handoff_parking_node_key))
        || metadata.contains (std::string (actor_handoff_operation_high_key))
        || metadata.contains (std::string (actor_handoff_operation_low_key))
        || metadata.contains (std::string (actor_handoff_reply_route_key)))
        return 18;
    if (fixture.reply.wait_for (std::chrono::milliseconds::zero ()) == std::future_status::ready
        || (!has_original_operation && native_completion.await_ready ()))
        return 10;
    if (has_original_operation) {
        if (check_codec_bytes) {
            if (!expect_handoff_codec_bytes (backlog.front (), actor, source_fence))
                return 19;
            node->actor_transfer_coordinator->prepend_source_suffix (key, std::move (backlog));
        }
        auto send_header = header;
        send_header.kind = runtime::messaging::message_kind_t::command;
        send_header.message_name = "LocalRelaySendProbe";
        auto send_record = record;
        send_record.kind = runtime::host::record_kind_t::actor_send;
        send_record.operation_id = {};
        send_record.reply_route_id = 0;
        send_record.reply_token = {};
        if (!fixture.dispatch (spots, send_record, send_header, "send-payload"))
            return 9;
        // The follow handler can run after an early return, so it owns its flag and
        // fence.
        auto replay_preserved_route = std::make_shared<std::atomic_bool> (false);
        auto replay_preserved_identity = std::make_shared<std::atomic_bool> (false);
        spots.on_actor_message_follow (
          [replay_preserved_route, replay_preserved_identity, source, source_fence,
           check_codec_bytes] (
            const actor_ref_t &, const runtime::messaging::envelope_header_t &replay_header,
            const zlink::message_t &body, std::chrono::milliseconds,
            const zlink::routing_id_t &requester,
            const runtime::protocol::actor_route_fence_t &route, std::uint8_t hop,
            const runtime::protocol::wire_operation_id_t &operation,
            std::uint64_t reply_id) -> task_t<std::optional<zlink::message_t>> {
              if (check_codec_bytes
                  && replay_header.kind == runtime::messaging::message_kind_t::request) {
                  replay_preserved_identity->store (
                    requester == source && route == source_fence && hop == 3
                      && operation == runtime::protocol::wire_operation_id_t{41, 43}
                      && reply_id == 47
                      && expect_handoff_parts ("late-actor-header",
                                               encode_actor_packet (replay_header, body)),
                    std::memory_order_release);
                  co_return result_t<std::optional<zlink::message_t>>::success (std::nullopt);
              }
              replay_preserved_route->store (replay_header.message_name == "LocalRelaySendProbe"
                                               && route == source_fence && hop == 3,
                                             std::memory_order_release);
              co_return result_t<std::optional<zlink::message_t>>::success (std::nullopt);
          });
        const auto target = test_actor_ref ("actor-b", "player", "local-relay-actor", 1);
        const runtime::protocol::actor_route_fence_t target_fence{
          "local-relay-actor", 1, zlink::routing_id_t::from ("actor-b").to_bytes (), 2, 4, 6};
        const auto completed_move = finite_task_result (spots.complete_remote_actor_transfer (
          actor, target,
          spot_route_t{node_rid_t::from_string ("actor-b"), spot_id_t ("actor-b-user"), "user"},
          source_fence,
          {target_fence.target_node_routing_id,
           target_fence.target_node_generation,
           {},
           target_fence.owner_lease_generation},
          target_fence.authority_owner_generation, "local-relay-hop"));
        if (!completed_move || !*completed_move
            || !replay_preserved_route->load (std::memory_order_acquire)
            || (check_codec_bytes && !replay_preserved_identity->load (std::memory_order_acquire)))
            return 11;
    }
    if (!has_original_operation) {
        // The real native registry owns this request's terminal; cancellation
        // must use that owner without a second Framework reply reservation.
        const auto native_record = backlog.front ().application_record;
        if (!native_record || !native_record->native_reply
            || !node->lane.run ([&] { return node->pending_handoff_requests.empty (); }).get ())
            return 4;
        node->actor_transfer_coordinator->prepend_source_suffix (key, std::move (backlog));
        if (expire_native) {
            const auto original_operation = native_operation.id;
            const auto original_reply_route = record.reply_route_id;
            if (fixture.reply_host->transport ()
                    .expire_requests (registered_before + std::chrono::seconds (30)
                                      - operation_clock_t::duration (1))
                    .result ()
                    .value ()
                  != 0
                || native_completion.await_ready ())
                return 14;
            // Only the observation includes the wheel's 1ms rounding bound;
            // the request's registered timeout remains 30s.
            const auto expiry_time =
              registered_after + std::chrono::seconds (30) + std::chrono::milliseconds (1);
            const auto expiry_count =
              fixture.reply_host->transport ().expire_requests (expiry_time).result ().value ();
            if (expiry_count != 1) {
                std::cerr << "native deadline expiry count=" << expiry_count
                          << " registration_span_ns="
                          << std::chrono::duration_cast<std::chrono::nanoseconds> (
                               registered_after - registered_before)
                               .count ()
                          << " observation_ticks=" << expiry_time.time_since_epoch ().count ()
                          << " elapsed_since_registration_ns="
                          << std::chrono::duration_cast<std::chrono::nanoseconds> (
                               operation_clock_t::now () - registered_after)
                               .count ()
                          << '\n';
                return 15;
            }
            const auto terminal = finite_task_result (native_terminal_observed->task ());
            if (!terminal || *terminal
                || terminal->error_kind () != framework_error_kind_t::deadline_exceeded
                || native_operation.id != original_operation
                || record.operation_id != original_operation
                || record.reply_route_id != original_reply_route
                || native_terminals->load (std::memory_order_acquire) != 1)
                return 16;
            spots.cancel_local_actor_handoff (actor);
            const auto expired_at =
              std::chrono::steady_clock::now () + std::chrono::hours (24 * 365 * 100);
            return !native_record->native_reply && !native_record->complete_native (std::nullopt)
                       && native_terminals->load (std::memory_order_acquire) == 1
                       && fixture.probe->calls.load (std::memory_order_acquire) == 0
                       && spots.cleanup_expired_actor_admissions_at (expired_at) == 0
                       && fixture.reply_host->transport ()
                              .expire_requests (expiry_time)
                              .result ()
                              .value ()
                            == 0
                       && node->lane.run ([&] { return node->pending_handoff_requests.empty (); })
                            .get ()
                     ? 0
                     : 17;
        }
        spots.cancel_local_actor_handoff (actor);
        const auto terminal = finite_task_result (native_terminal_observed->task ());
        if (!terminal || !*terminal
            || terminal->value ().record.operation_id != native_operation.id)
            return 12;
        const auto native_reply =
          decode_actor_reply (runtime::messaging::message_parts_t (terminal->value ().parts));
        if (native_reply || native_reply.error_kind () != framework_error_kind_t::unavailable
            || native_terminals->load (std::memory_order_acquire) != 1)
            return 13;
        const auto expired_at =
          std::chrono::steady_clock::now () + std::chrono::hours (24 * 365 * 100);
        return !native_record->native_reply && !native_record->complete_native (std::nullopt)
                   && fixture.probe->calls.load (std::memory_order_acquire) == 0
                   && native_terminals->load (std::memory_order_acquire) == 1
                   && spots.cleanup_expired_actor_admissions_at (expired_at) == 0
                   && node->lane.run ([&] { return node->pending_handoff_requests.empty (); })
                        .get ()
                 ? 0
                 : 8;
    }
    const auto recorded =
      node->lane
        .run ([&] {
            if (node->pending_handoff_requests.size () != 1)
                return false;
            const auto &pending = *node->pending_handoff_requests.begin ();
            return pending.first.source_fence
                     == record.actor_route.value_or (runtime::protocol::actor_route_fence_t{})
                   && pending.first.operation_high == record.operation_id.high
                   && pending.first.operation_low == record.operation_id.low
                   && pending.second.reply_route_id == record.reply_route_id
                   && pending.second.reply_token.has_value ()
                   && pending.second.request_header.correlation_id == header.correlation_id
                   && pending.second.request_header.message_name == header.message_name;
        })
        .get ();
    if (fixture.reply.wait_for (std::chrono::milliseconds::zero ()) == std::future_status::ready)
        return 10;
    if (!recorded)
        return 4;
    const auto expired_at = std::chrono::steady_clock::now () + std::chrono::hours (24 * 365 * 100);
    if (spots.cleanup_expired_actor_admissions_at (expired_at) == 0)
        return 5;
    if (fixture.reply.wait_for (std::chrono::seconds (2)) != std::future_status::ready)
        return 8;
    auto completed = fixture.reply.get ();
    const auto reply = decode_actor_reply (runtime::messaging::message_parts_t (completed));

    return !reply && reply.error_kind () == framework_error_kind_t::unavailable
               && fixture.probe->calls.load (std::memory_order_acquire) == 1
               && spots.cleanup_expired_actor_admissions_at (expired_at) == 0
               && fixture.probe->calls.load (std::memory_order_acquire) == 1
               && node->lane.run ([&] { return node->pending_handoff_requests.empty (); }).get ()
             ? 0
             : 8;
}
} // namespace zlink::framework::test::actor_gateway
