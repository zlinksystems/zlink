/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/streams/stream_header_codec.hpp"

#include <zlink/framework.hpp>

#include <cstdint>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace
{
namespace host = zlink::framework::runtime::host;
namespace mesh = zlink::framework::runtime::mesh;
namespace protocol = zlink::framework::runtime::protocol;
namespace stateful = zlink::framework::runtime::stateful;
using namespace zlink::framework;
using namespace zlink::framework::detail;

constexpr auto kMeshName = "zl291-mesh";
constexpr auto kActorId = "actor-1";
constexpr std::uint64_t kActorGen = 3;
constexpr std::uint64_t kAuthorityOwnerGen = 4;
constexpr std::uint64_t kTargetNodeGen = 11;
constexpr std::uint64_t kSourceNodeGen = 7;
constexpr std::uint64_t kBindingGen = 2;
constexpr std::uint64_t kInitialSessionLeaseGen = 10;
constexpr std::uint64_t kTargetLeaseGen = 20;

struct fixture_t
{
    zlink::routing_id_t source_rid = zlink::routing_id_t::from ("zl291-source");
    zlink::routing_id_t target_rid = zlink::routing_id_t::from ("zl291-target");
    zlink::routing_id_t session_rid = zlink::routing_id_t::from ("zl291-session");
    runtime::in_memory_location_repository_t store;
    runtime::live_location_reader_t reader{store};
    actor_gateway_runtime_t gateway;
    std::shared_ptr<const location_owner_token_t> target_lease =
      std::make_shared<const location_owner_token_t> (
        location_owner_token_t{"target-owner-1", static_cast<std::int64_t> (kTargetLeaseGen)});
    std::shared_ptr<host::public_host_runtime_t> target;
    stateful::object_ref_t actor_obj{
      stateful::object_kind_t::actor, kActorId, kActorGen, kAuthorityOwnerGen, kMeshName,
      target_rid.to_string ()};
    actor_ref_t actor_ref =
      actor_ref_access_t::make (node_rid_t::from_string (target_rid.to_string ()),
                                "actor-type",
                                kActorId,
                                kActorGen,
                                kMeshName);
    std::unique_ptr<stateful::raw_stateful_dispatch_t> dispatch;

    fixture_t ()
    {
        target = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
          .mesh = {.descriptor = {.mesh_name = kMeshName,
                                  .node_routing_id = target_rid.to_bytes (),
                                  .lifecycle_generation = kTargetNodeGen,
                                  .descriptor_revision = 1,
                                  .advertised_endpoint = "tcp://127.0.0.1:0"},
                   .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});

        host::bound_session_operations_t ops;
        ops.bind = [] (const auto &, const auto &, auto, const auto &,
                       auto) -> task_t<host::bound_session_bind_operation_result_t> {
            co_return host::bound_session_bind_operation_result_t{};
        };
        ops.send = [] (const auto &, const auto &, auto, auto *) -> task_t<void> { co_return; };
        ops.replaced = [] (const auto &) {};
        ops.commit_relocation_route = [] (const auto &, const auto &, const auto &) {
            return false;
        };
        ops.prepare_relocation_target_route = [] (const auto &, auto) { return false; };
        ops.bound_session_send_source =
          [weak = gateway.weak_state ()] (
            const std::string &actor_id, std::uint64_t actor_object_generation,
            const std::vector<std::uint8_t> &source_node_routing_id,
            std::uint64_t source_node_generation,
            const std::vector<std::uint8_t> &source_session_routing_id,
            std::uint64_t source_binding_generation)
          -> std::optional<protocol::request_source_fence_t> {
            auto state = weak.lock ();
            if (!state)
                return std::nullopt;
            return actor_gateway_runtime_t (std::move (state))
              .match_bound_session_send_source (
                actor_id, actor_object_generation, source_node_routing_id, source_node_generation,
                source_session_routing_id, source_binding_generation);
        };
        target->configure_bound_session_operations (std::move (ops));

        dispatch = std::make_unique<stateful::raw_stateful_dispatch_t> (
          target->objects (), target->transport (),
          [this] (stateful::accepted_record_authority_query_t q) {
              return target->accepted_record_authority (std::move (q), target_lease, &reader);
          });
    }

    ~fixture_t ()
    {
        dispatch.reset ();
        if (target)
            target->close ();
    }

    bool install_binding (std::uint64_t session_lease_gen,
                          std::uint64_t binding_gen = kBindingGen,
                          std::optional<zlink::routing_id_t> sid = std::nullopt)
    {
        actor_bound_session_route_t route{.node_rid = source_rid,
                                          .session_rid = sid ? *sid : session_rid};
        route.object_generation = kActorGen;
        route.node_generation = kSourceNodeGen;
        route.authority_owner_generation = kAuthorityOwnerGen;
        route.owner_lease_generation = kTargetLeaseGen;
        route.binding_generation = binding_gen;
        route.binding_token = binding_gen;
        route.session_owner_id = "session-owner-1";
        route.session_owner_lease_generation = session_lease_gen;
        route.mesh_name = kMeshName;
        auto res = gateway.record_bound_session_route_transition (actor_ref, std::move (route));
        return static_cast<bool> (res);
    }

    protocol::actor_message_header_t
    make_bound_header (std::uint64_t sequence,
                       std::uint64_t binding_gen = kBindingGen,
                       std::optional<std::vector<std::uint8_t>> sid = std::nullopt,
                       std::uint32_t hop = 0) const
    {
        protocol::actor_message_header_t header;
        header.target = {kActorId,       kActorGen,          target_rid.to_bytes (),
                         kTargetNodeGen, kAuthorityOwnerGen, kTargetLeaseGen};
        header.operation = {1, sequence};
        header.message_follow_hop_count = hop;
        header.bound_session_source = protocol::actor_message_header_t::bound_session_source_t{
          sid ? *sid : session_rid.to_bytes (), binding_gen, sequence};
        return header;
    }

    protocol::application_payload_t make_disconnect_payload () const
    {
        const std::map<std::string, std::string> empty_metadata;
        const stream_header_view_t sh{{stream_message_kind_t::request, stream_codec_t::raw,
                                       stream_header_flags_t::none, std::uint64_t{1},
                                       protocol::session_disconnected_packet_name, std::nullopt,
                                       std::nullopt, std::nullopt, std::nullopt},
                                      empty_metadata};
        auto part0 = encode_stream_header_message (sh).value ();
        auto part1 = protocol::encode_session_disconnected (
          {source_rid.to_bytes (), kSourceNodeGen, kBindingGen});
        std::vector<zlink::message_t> parts;
        parts.push_back (std::move (part0));
        parts.push_back (zlink::message_t::from (part1));
        return protocol::application_payload_t::from_parts (std::move (parts));
    }
};

bool test_bound_session_send_and_disconnect_accepted_when_sender_lease_missing ()
{
    fixture_t f;
    if (!f.install_binding (kInitialSessionLeaseGen)) {
        std::cerr << "FAIL: install_binding failed\n";
        return false;
    }

    // Direct bound-session Send when sender lease is absent from Store.
    auto header = f.make_bound_header (1);
    auto send_res =
      f.dispatch
        ->accepted_actor_authority (f.actor_obj, header, f.source_rid.to_bytes (), kSourceNodeGen,
                                    std::nullopt, true, std::nullopt, nullptr)
        .result ()
        .value ();
    if (send_res.first != stateful::stateful_error_t::none || !send_res.second) {
        std::cerr << "FAIL: bound-session Send rejected when sender lease missing (error="
                  << static_cast<int> (send_res.first) << ")\n";
        return false;
    }
    if (send_res.second->source.owner_id != "session-owner-1"
        || send_res.second->source.lease_generation != kInitialSessionLeaseGen
        || send_res.second->source.node_routing_id != f.source_rid.to_bytes ()
        || send_res.second->source.node_generation != kSourceNodeGen) {
        std::cerr << "FAIL: bound-session Send recorded wrong source fence\n";
        return false;
    }

    // Disconnect notification after Send when sender lease is absent from Store.
    protocol::actor_message_header_t disc_header;
    disc_header.target = header.target;
    disc_header.operation = {1, 2};
    auto disc_payload = f.make_disconnect_payload ();
    auto disc_res = f.dispatch
                      ->accepted_actor_authority (f.actor_obj, disc_header,
                                                  f.source_rid.to_bytes (), kSourceNodeGen,
                                                  std::nullopt, false, std::nullopt, &disc_payload)
                      .result ()
                      .value ();
    if (disc_res.first != stateful::stateful_error_t::none || !disc_res.second) {
        std::cerr << "FAIL: disconnect notification rejected when sender lease missing\n";
        return false;
    }
    if (disc_res.second->source.owner_id != "target-owner-1"
        || disc_res.second->source.lease_generation != kTargetLeaseGen) {
        std::cerr << "FAIL: disconnect notification did not use local target owner\n";
        return false;
    }
    return true;
}

bool test_bound_session_send_records_refreshed_session_owner_lease ()
{
    fixture_t f;
    if (!f.install_binding (kInitialSessionLeaseGen, kBindingGen)
        || !f.install_binding (15, kBindingGen + 1)) {
        std::cerr << "FAIL: install_binding refresh failed\n";
        return false;
    }

    auto header = f.make_bound_header (1, kBindingGen + 1);
    auto res =
      f.dispatch
        ->accepted_actor_authority (f.actor_obj, header, f.source_rid.to_bytes (), kSourceNodeGen,
                                    std::nullopt, true, std::nullopt, nullptr)
        .result ()
        .value ();
    if (res.first != stateful::stateful_error_t::none || !res.second) {
        std::cerr << "FAIL: refreshed bound-session Send rejected\n";
        return false;
    }
    if (res.second->source.owner_id != "session-owner-1"
        || res.second->source.lease_generation != 15u) {
        std::cerr << "FAIL: expected refreshed lease_generation 15, got "
                  << res.second->source.lease_generation << "\n";
        return false;
    }
    return true;
}

bool test_mismatched_identity_or_unbound_falls_through_to_store ()
{
    fixture_t f;
    if (!f.install_binding (kInitialSessionLeaseGen))
        return false;

    const auto expect_unavailable = [&] (const char *label,
                                         const protocol::actor_message_header_t &h,
                                         std::uint64_t src_gen, bool bound_routed) {
        auto res = f.dispatch
                     ->accepted_actor_authority (f.actor_obj, h, f.source_rid.to_bytes (), src_gen,
                                                 std::nullopt, bound_routed, std::nullopt, nullptr)
                     .result ()
                     .value ();
        if (res.first != stateful::stateful_error_t::unavailable || res.second) {
            std::cerr << "FAIL: " << label << " expected unavailable, got "
                      << static_cast<int> (res.first) << "\n";
            return false;
        }
        return true;
    };

    if (!expect_unavailable ("wrong binding_generation", f.make_bound_header (1, kBindingGen + 1),
                             kSourceNodeGen, true))
        return false;
    if (!expect_unavailable (
          "wrong session_rid",
          f.make_bound_header (1, kBindingGen, zlink::routing_id_t::from ("other").to_bytes ()),
          kSourceNodeGen, true))
        return false;
    if (!expect_unavailable ("wrong source_node_generation", f.make_bound_header (1),
                             kSourceNodeGen + 1, true))
        return false;
    if (!expect_unavailable ("forwarded hop > 0",
                             f.make_bound_header (1, kBindingGen, std::nullopt, 1), kSourceNodeGen,
                             true))
        return false;

    protocol::actor_message_header_t unbound = f.make_bound_header (1);
    unbound.bound_session_source.reset ();
    if (!expect_unavailable ("unbound ActorSend", unbound, kSourceNodeGen, false))
        return false;

    return true;
}

bool test_fast_path_send_does_not_overtake_earlier_store_wait ()
{
    fixture_t f;
    if (!f.install_binding (kInitialSessionLeaseGen))
        return false;

    // Message 1: unbound ActorSend waiting on an unresolved Store lookup.
    auto held_lookup = std::make_shared<mesh::request_source_lookup_state_t> ();
    bool lookup_started = false;
    held_lookup->start = [&] (const mesh::request_source_lookup_t &) { lookup_started = true; };

    protocol::actor_message_header_t unbound = f.make_bound_header (1);
    unbound.bound_session_source.reset ();
    auto task1 = f.dispatch->accepted_actor_authority (
      f.actor_obj, unbound, f.source_rid.to_bytes (), kSourceNodeGen,
      mesh::request_source_t{held_lookup}, false, std::nullopt, nullptr);
    if (!lookup_started || task1.await_ready ()) {
        std::cerr << "FAIL: unbound message did not suspend on Store lookup\n";
        return false;
    }

    // Message 2: direct bound-session Send with its own lazy lookup must NOT start Store lookup.
    auto fast_lookup = std::make_shared<mesh::request_source_lookup_state_t> ();
    bool fast_lookup_started = false;
    fast_lookup->start = [&] (const mesh::request_source_lookup_t &) {
        fast_lookup_started = true;
    };
    auto bound = f.make_bound_header (2);
    auto task2 = f.dispatch->accepted_actor_authority (
      f.actor_obj, bound, f.source_rid.to_bytes (), kSourceNodeGen,
      mesh::request_source_t{fast_lookup}, true, std::nullopt, nullptr);
    if (fast_lookup_started || !task2.await_ready ()) {
        std::cerr << "FAIL: fast-path bound-session Send started Store lookup or suspended\n";
        auto fallback = std::make_shared<mesh_node_descriptor_t> ();
        held_lookup->completion.complete (
          result_t<std::shared_ptr<const mesh_node_descriptor_t>>::success (fallback));
        fast_lookup->completion.complete (
          result_t<std::shared_ptr<const mesh_node_descriptor_t>>::success (fallback));
        return false;
    }
    auto res2 = task2.result ().value ();
    if (res2.first != stateful::stateful_error_t::none || !res2.second) {
        std::cerr << "FAIL: fast-path bound-session Send failed\n";
        return false;
    }

    // Release message 1's Store lookup.
    auto desc = std::make_shared<mesh_node_descriptor_t> ();
    desc->owner_id = "other-owner";
    desc->lease_generation = 1;
    held_lookup->completion.complete (
      result_t<std::shared_ptr<const mesh_node_descriptor_t>>::success (desc));
    auto res1 = task1.result ().value ();
    if (res1.first != stateful::stateful_error_t::none || !res1.second
        || res1.second->source.owner_id != "other-owner") {
        std::cerr << "FAIL: held unbound message did not complete after Store release\n";
        return false;
    }
    return true;
}

} // namespace

int main (int, char **)
{
    completion_owner_t completion_owner;
    runtime::install_host_context_hooks ();
    int failures = 0;
    if (!test_bound_session_send_and_disconnect_accepted_when_sender_lease_missing ())
        ++failures;
    if (!test_bound_session_send_records_refreshed_session_owner_lease ())
        ++failures;
    if (!test_mismatched_identity_or_unbound_falls_through_to_store ())
        ++failures;
    if (!test_fast_path_send_does_not_overtake_earlier_store_wait ())
        ++failures;
    std::cerr << "bound_session_send_source_acceptance: " << (4 - failures) << "/4 passed\n";
    return failures == 0 ? 0 : 1;
}
