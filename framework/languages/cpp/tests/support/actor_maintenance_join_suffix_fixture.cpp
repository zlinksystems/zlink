/* SPDX-License-Identifier: Elastic-2.0 */

#include "actor_maintenance_join_suffix_fixture.hpp"
#include "actor_maintenance_join_host_fixture.hpp"
#include "actor_maintenance_join_packets.hpp"
#include "spot_node_runtime_test_access.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/relocation_completion_store.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <atomic>
#include <cstdio>
#include <string_view>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace zlink::framework::test::actor_maintenance_join
{
namespace completion = fw::runtime::relocation_completion;

namespace
{
// Hold the authenticated delivery CAS while the next Join runs. The relay
// can reach the requester, but its durable result must remain pending.
class suffix_location_store_t final : public fw::location_store_t
{
  public:
    explicit suffix_location_store_t (bool hold_ack) : _hold_ack (hold_ack) {}

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        return _store.read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        if (_hold_ack.load ())
            for (const auto &mutation : request.mutations) {
                const auto *put = std::get_if<fw::store_put_t> (&mutation);
                if (!put || !put->key.value.starts_with (completion::key_prefix))
                    continue;
                const auto value = nlohmann::json::parse (std::string_view{
                  reinterpret_cast<const char *> (put->bytes.data ()), put->bytes.size ()});
                if (completion::is_terminal_state (value.at ("state").get<std::string> ()))
                    throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                     "Test holds relocation delivery confirmation");
            }
        return _store.write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return _store.scan (std::move (request));
    }

    void release_ack () { _hold_ack.store (false); }

  private:
    std::atomic<bool> _hold_ack;
    fw::runtime::in_memory_location_store_t _store;
};

std::string suffix_failure_snapshot (host_t &host)
{
    namespace st = fw::runtime::stateful;
    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ()).front ();
    const auto node = fw::detail::spot_node_runtime_t (registration->spot_state).native_node ();
    std::string result;
    const auto inventory = node->objects ().inventory_async ().result ().value ();
    for (const auto &item : inventory) {
        if (item.owner.kind == st::object_kind_t::actor && item.owner.key == actor_id) {
            result += " kernel_state=" + std::to_string (static_cast<int> (item.state))
                      + " kernel_pending="
                      + std::to_string (
                        node->objects ().pending (item.owner, st::turn_domain_t::application));
        }
    }
    result += " native_pending="
              + std::to_string (node->transport ().mailbox ().pending_messages (
                fw::runtime::mesh::service_mailbox_domain_t::application));
    return result;
}
} // namespace

void remote_join_backlog (bool successor)
{
    auto owner = std::make_shared<observations_t> ();
    auto &evidence = *owner;
    evidence.joined_payloads = {1, 2, 3};
    evidence.transfer_suffix = successor;
    evidence.completion_to_hold = 1;
    evidence.hold_replay_prefix = true;
    auto store = std::make_shared<suffix_location_store_t> (false);
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t source, target;
    release_callbacks_t release{evidence};
    configure (source, owner, first_rid, store, relocations);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    ASSERT_TRUE (services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (suffix_spot), room_type)
                   .async ()
                   .result ());
    configure (target, owner, second_rid, store, relocations);
    target.start ();
    ASSERT_TRUE (ready (target));
    ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    auto remote = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (set_published_placement_weight (services, 0, &remote));
    ASSERT_TRUE (remote.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), room_type)
                   .async ()
                   .result ());
    const auto state =
      fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ())
        .front ()
        ->spot_state;
    ASSERT_TRUE (services.get_required<fw::actor_client_t> ()
                   .send (fw::actor_id_t (actor_id), move_t{local_spot})
                   .async ()
                   .result ());
    {
        std::unique_lock lock (evidence.mutex);
        ASSERT_TRUE (evidence.changed.wait_for (lock, wait_budget,
                                                [&] { return !evidence.completions.empty (); }));
        ASSERT_EQ (evidence.completion_owners.front (), second_rid);
    }
    // Pin the records to the target backlog before OnJoinCompleted returns. A native
    // send alone can still be in the restored mailbox at this point.
    const auto key = std::string (actor_type) + ":" + actor_id;
    const auto target_fence =
      state->lane.run ([&] { return state->actor_authority_fences.at (key); }).get ();
    const auto source_state =
      fw::detail::mesh_node_runtime_t::registrations (source.app.advanced ().zlink ())
        .front ()
        ->spot_state;
    const auto source_local = fw::detail::spot_node_runtime_t (source_state)
                                .native_node ()
                                ->transport ()
                                .topology ()
                                .local_descriptor ();
    for (int value : evidence.joined_payloads) {
        fw::runtime::messaging::envelope_header_t header;
        header.kind = fw::runtime::messaging::message_kind_t::command;
        header.message_name = probe_t::packet_name;
        header.content_type = "application/json";
        auto encoded = fw::detail::encode_actor_packet (
          header, zlink::message_t::from (zlink::detail::json_profile::encode (probe_t{value})));
        namespace wire = fw::runtime::protocol;
        wire::frozen_application_record_t frozen;
        frozen.kind = wire::frozen_record_kind_t::actor_send;
        frozen.source_kind = wire::frozen_source_kind_t::node;
        frozen.source = {first_rid, 1, source_local.node_routing_id,
                         source_local.lifecycle_generation};
        frozen.operation = {1, static_cast<std::uint64_t> (value)};
        frozen.body = wire::frozen_actor_application_body_t{
          target_fence,
          wire::application_payload_t::from_parts (std::move (encoded).take_items ())};
        fw::detail::handoff_packet_t packet;
        packet.packet_name = probe_t::packet_name;
        packet.content_type = header.content_type;
        packet.application_record = std::make_shared<fw::runtime::serial_application_record_t> ();
        packet.application_record->payload ().emplace ();
        packet.application_record->payload ()->application_record = std::move (frozen);
        ASSERT_EQ (state->actor_transfer_coordinator->try_append_backlog (key, std::move (packet)),
                   fw::detail::handoff_append_result_t::appended);
    }
    evidence.release_completion.complete (fw::result_t<void>::success ());
    {
        std::unique_lock lock (evidence.mutex);
        ASSERT_TRUE (evidence.changed.wait_for (lock, wait_budget,
                                                [&] { return evidence.replay_prefix_entered; }));
    }
    fw::detail::spot_node_runtime_t runtime (state);
    auto queue = runtime.actor_application_queue (actor_id).result ().value ();
    ASSERT_TRUE (queue);
    EXPECT_EQ (queue->pending_count (fw::runtime::serial_work_lane_t::application), 3u);
    if (!successor) {
        auto node = runtime.native_node ();
        const auto accepted = kernel_accepted (*node).result ().value ();
        ASSERT_TRUE (remote.get_required<fw::actor_client_t> ()
                       .send (fw::actor_id_t (actor_id), probe_t{4})
                       .async ()
                       .result ());
        ASSERT_TRUE (wait_kernel_accepted (*node, accepted + 1));
    }
    evidence.release_replay_prefix.complete (fw::result_t<void>::success ());
    std::unique_lock lock (evidence.mutex);
    const auto count = successor ? 3u : 4u;
    ASSERT_TRUE (evidence.changed.wait_for (
      lock, wait_budget, [&] { return evidence.handled_payloads.size () >= count; }));
    if (successor) {
        EXPECT_EQ (evidence.handled_payloads, (std::vector<int>{1, 2, 3}));
        EXPECT_EQ (evidence.handled_nodes,
                   (std::vector<std::string>{second_rid, first_rid, first_rid}));
        EXPECT_EQ (evidence.handled_completion_counts, (std::vector<std::size_t>{1, 2, 2}));
    } else
        EXPECT_EQ (evidence.handled_payloads, (std::vector<int>{1, 2, 3, 4}));
}

void next_join_suffix (bool remote,
                       bool request,
                       bool restore_source,
                       bool native_initiator,
                       bool hold_native_suffix,
                       bool join_from_captured_request)
{
    auto evidence_owner = std::make_shared<observations_t> ();
    auto &evidence = *evidence_owner;
    evidence.joined_payloads = {1, 2};
    evidence.transfer_suffix = true;
    evidence.suffix_request = request;
    evidence.fail_remote_factory = restore_source;
    if (hold_native_suffix)
        evidence.native_handoff_hold = std::make_shared<native_handoff_hold_t> ();
    constexpr auto following_spot = "join-from-captured-request";
    if (join_from_captured_request)
        evidence.suffix_request_join_target = following_spot;
    auto store = std::make_shared<suffix_location_store_t> (join_from_captured_request);
    auto relocations = std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    host_t source, target, initiator;
    release_callbacks_t release{evidence};
    configure (source, evidence_owner, first_rid, store, relocations);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    auto &spots = services.get_required<fw::spot_manager_t> ();
    ASSERT_TRUE (spots.get_or_create (fw::spot_id_t (local_spot), room_type).async ().result ());
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    if (join_from_captured_request)
        ASSERT_TRUE (
          spots.get_or_create (fw::spot_id_t (following_spot), room_type).async ().result ());
    if (remote) {
        configure (target, evidence_owner, second_rid, store, relocations);
        target.start ();
        ASSERT_TRUE (ready (target));
        ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> (), second_rid));
        auto target_services = target.app.advanced ().services ().build_provider ();
        ASSERT_TRUE (set_published_placement_weight (services, 0, &target_services));
        ASSERT_TRUE (target_services.get_required<fw::spot_manager_t> ()
                       .get_or_create (fw::spot_id_t (suffix_spot), room_type)
                       .async ()
                       .result ());
    } else {
        ASSERT_TRUE (
          spots.get_or_create (fw::spot_id_t (suffix_spot), room_type).async ().result ());
    }
    auto &sender = services.get_required<fw::actor_client_t> ();
    evidence.joined_sender = &sender;
    fw::actor_client_t *initial_sender = &sender;
    std::optional<fw::service_provider_t> initiator_services;
    if (native_initiator) {
        configure (initiator, evidence_owner, third_rid, store, relocations);
        initiator.start ();
        ASSERT_TRUE (ready (initiator));
        ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> (), third_rid));
        initiator_services.emplace (initiator.app.advanced ().services ().build_provider ());
        // MeshNode §7.1: each node is Ready on the ADMIT it receives; the sender needs its own.
        ASSERT_TRUE (
          peer_ready (initiator_services->get_required<fw::route_mesh_runtime_t> (), first_rid));
        initial_sender = &initiator_services->get_required<fw::actor_client_t> ();
    }
    const auto initial_sent =
      initial_sender->send (fw::actor_id_t (actor_id), move_t{local_spot}).async ().result ();
    ASSERT_TRUE (initial_sent) << "kind=" << static_cast<int> (initial_sent.error_kind ())
                               << " error="
                               << (initial_sent.error () ? initial_sent.error ()->what ()
                                                         : "no error");
    if (const auto hold = evidence.native_handoff_hold) {
        std::unique_lock lock (evidence.mutex);
        ASSERT_TRUE (evidence.changed.wait_for (lock, wait_budget, [&] {
            return hold->entered.task ().await_ready ()
                   && hold->preceding_h_finished.task ().await_ready ()
                   && hold->next_join_started.task ().await_ready ()
                   && hold->next_join_terminal.task ().await_ready ();
        }));
        EXPECT_EQ (evidence.handled_payloads, (std::vector<int>{1}));
        EXPECT_EQ (evidence.handled_completion_counts, (std::vector<std::size_t>{1}));
        EXPECT_FALSE (hold->release.task ().await_ready ());
        const auto registration = fw::detail::mesh_node_runtime_t::registrations (
                                    (remote ? target : source).app.advanced ().zlink ())
                                    .front ();
        const auto node = fw::detail::spot_node_runtime_t (registration->spot_state).native_node ();
        const auto owner =
          node->objects ().find (fw::runtime::stateful::object_kind_t::actor, actor_id);
        EXPECT_TRUE (owner);
        if (owner)
            EXPECT_EQ (
              node->objects ().pending (*owner, fw::runtime::stateful::turn_domain_t::application),
              0u);
        const auto *failed = std::get_if<fw::actor_join_failed_t> (&evidence.completions.back ());
        std::printf ("held-join-terminal-before-release type=%zu error_kind=%d release_ready=%d "
                     "completions=%zu\n",
                     evidence.completions.back ().index (),
                     failed ? static_cast<int> (failed->error_kind) : -1,
                     hold->release.task ().await_ready (), evidence.completions.size ());
        if (!remote && owner) {
            const auto target_spot =
              node->objects ().find (fw::runtime::stateful::object_kind_t::user_spot, suffix_spot);
            EXPECT_TRUE (target_spot);
            if (target_spot) {
                auto [prepare, token] = node->objects ()
                                          .begin_membership_move_async (*owner, *target_spot)
                                          .result ()
                                          .value ();
                std::printf ("held-kernel-membership-before-release error=%d expected_ready=%d "
                             "release_ready=%d actor=%s generation=%llu authority=%llu\n",
                             static_cast<int> (prepare),
                             static_cast<int> (fw::runtime::stateful::stateful_error_t::none),
                             hold->release.task ().await_ready (), owner->key.c_str (),
                             static_cast<unsigned long long> (owner->object_generation),
                             static_cast<unsigned long long> (owner->authority_owner_generation));
                EXPECT_EQ (prepare, fw::runtime::stateful::stateful_error_t::none);
                if (prepare == fw::runtime::stateful::stateful_error_t::none)
                    EXPECT_EQ (
                      node->objects ().abort_membership_move_async (token).result ().value (),
                      fw::runtime::stateful::stateful_error_t::none);
            }
        }
        std::printf (
          "native-publication-hold entries=%d Hdone=%d next_join_started=%d handlers=%zu%s\n",
          hold->entries, hold->preceding_h_finished.task ().await_ready (),
          hold->next_join_started.task ().await_ready (), evidence.handled_payloads.size (),
          suffix_failure_snapshot (source).c_str ());
        lock.unlock ();
        hold->release.complete (fw::result_t<void>::success ());
    }
    std::unique_lock lock (evidence.mutex);
    const std::size_t expected_completions = join_from_captured_request ? 3 : 2;
    ASSERT_TRUE (evidence.changed.wait_for (lock, wait_budget,
                                            [&] {
                                                return evidence.completions.size ()
                                                         >= expected_completions
                                                       && evidence.handled_payloads.size () >= 2;
                                            }))
      << "completions=" << evidence.completions.size ()
      << " handled=" << evidence.handled_payloads.size () << suffix_failure_snapshot (source);
    EXPECT_EQ (evidence.handled_payloads, (std::vector<int>{1, 2}));
    EXPECT_EQ (evidence.handled_spots,
               (std::vector<std::string>{local_spot, restore_source ? local_spot : suffix_spot}));
    EXPECT_EQ (
      evidence.handled_nodes,
      (std::vector<std::string>{first_rid, remote && !restore_source ? second_rid : first_rid}));
    EXPECT_EQ (evidence.handled_completion_counts, (std::vector<std::size_t>{1, 2}));
    ASSERT_EQ (evidence.completions.size (), expected_completions);
    EXPECT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence.completions.front ()));
    if (restore_source) {
        EXPECT_FALSE (
          std::holds_alternative<fw::actor_join_accepted_t> (evidence.completions.back ()));
        EXPECT_EQ (evidence.remote_factory_failure_count, 1);
    } else
        EXPECT_TRUE (
          std::holds_alternative<fw::actor_join_accepted_t> (evidence.completions.back ()));
    if (join_from_captured_request) {
        EXPECT_TRUE (std::holds_alternative<fw::actor_join_accepted_t> (evidence.completions[1]));
        EXPECT_EQ (evidence.completion_owners.back (), first_rid);
        EXPECT_EQ (evidence.completion_spots.back (), fw::spot_id_t (following_spot));
    }
    const auto reply = evidence.suffix_reply;
    lock.unlock ();
    if (request) {
        ASSERT_TRUE (reply);
        const auto result = reply ();
        ASSERT_TRUE (result) << (result.error () ? result.error ()->what () : "no error");
        EXPECT_EQ (result.value (), 2);
    }
    if (join_from_captured_request) {
        const auto scanned =
          store->scan ({std::string (completion::key_prefix), {}, 10}).result ().value ();
        const auto *page = std::get_if<fw::store_scan_page_t> (&scanned);
        ASSERT_NE (page, nullptr);
        ASSERT_EQ (page->items.size (), 1u);
        const auto &bytes = page->items.front ().value.bytes;
        const auto value = nlohmann::json::parse (
          std::string_view{reinterpret_cast<const char *> (bytes.data ()), bytes.size ()});
        EXPECT_EQ (value.at ("state").get<std::string> (),
                   std::string (completion::state_name (completion::delivery_t::pending)));
        store->release_ack ();
    }
}
} // namespace zlink::framework::test::actor_maintenance_join
