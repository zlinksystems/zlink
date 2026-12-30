/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/cpp_source_root.hpp"
#include "../support/stateful_ingress_fixture.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "../support/m6b_cases.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/m6b_mesh_fixture.hpp"
#include "../support/m6b_task.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/telemetry_observation.hpp"
#include "../support/raw_mesh_node_owner_test_access.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/host/app_internal.hpp"
#include "runtime/host/bound_session_bind.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/streams/stream_host_service_internal.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <array>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <cstdint>
#include <functional>
#include <fstream>
#include <future>
#include <iostream>
#include <memory>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>
#include <nlohmann/json.hpp>

namespace mesh = zlink::framework::runtime::mesh;
namespace protocol = zlink::framework::runtime::protocol;
namespace stateful = zlink::framework::runtime::stateful;
namespace host = zlink::framework::runtime::host;

namespace zlink::framework::test::m6b
{
void verify_bound_session_push_wire (std::string_view fixture_name)
{
    using clock = std::chrono::steady_clock;
    using namespace std::chrono_literals;
    const auto golden = nlohmann::json::parse (
      std::ifstream (zlink::framework::test::wire_golden ("bound-session-send-v2.json")));
    const auto failures = std::make_shared<runtime::runtime_failure_collector_t> ();
    const auto make_host = [&] (mesh::service_node_descriptor_t local) {
        return std::make_shared<host::public_host_runtime_t> (
          host::host_options_t{mesh::raw_mesh_node_options_t{.descriptor = std::move (local),
                                                             .runtime_failures = failures}});
    };
    auto actor_descriptor = descriptor ("dst");
    actor_descriptor.lifecycle_generation = 2;
    auto source = make_host (actor_descriptor);
    auto target = make_host (descriptor ("session-owner"));
    const bool local_drop = fixture_name == "localDrop";
    const bool roundtrip = fixture_name == "roundtrip" || local_drop;
    auto builder = runtime_failure_builder ();
    builder.stream ("record36").bind ("udp://127.0.0.1:0");
    serializer_registry_t serializers;
    detail::bind_stream_serializers (builder, serializers);
    auto streams = detail::stream_runtime_t::from (builder);
    auto stream = streams.open_session ("record36");
    detail::actor_gateway_runtime_t session_gateway;
    auto session_actors = session_gateway.manager ();
    session_gateway.bind_serializers (serializers);
    detail::actor_gateway_runtime_t actor_gateway;
    actor_gateway.bind_serializers (serializers);
    const auto actor_node = local_drop ? "session-owner" : "dst";
    const auto actor_ref = detail::actor_ref_access_t::make (node_rid_t::from_string (actor_node),
                                                             "player", "actor-a", 1, {});
    std::vector<detail::stream_header_t> writes;
    std::vector<std::string> written_payloads;
    if (roundtrip) {
        streams.attach_unreliable_receive (stream, {});
        detail::session_actor_manager_access_t::attach (session_actors, stream);
        detail::session_actor_manager_access_t::bind_disconnect (session_actors, {}, {});
        const auto gateway_state = session_gateway.weak_state ();
        streams.attach_transport_writer (stream,
                                         [&, gateway_state] (const detail::stream_header_t &header,
                                                             const zlink::message_t &payload) {
                                             assert (!gateway_state.lock ()->lane.is_on_lane ());
                                             writes.push_back (header);
                                             written_payloads.push_back (payload.to_string ());
                                             return task_t<void> (result_t<void>::success ());
                                         });
        session_gateway.bind_session_stream ("actor-a", stream, stream_codec_t::json,
                                             stream.session_id (), 5, actor_ref, 11);
        assert (session_gateway.record_bound_session_route (
          actor_ref, zlink::routing_id_t::from ("session-owner"),
          std::shared_ptr<stateful::stream_session_registry_t> (target, &target->sessions ()),
          zlink::routing_id_t::from ("session"), 1, 3, 4, 5, 0, 0, false, {}, 0));
    }
    const auto attach_refusing_writer = [&] (bool remote) {
        streams.attach_transport_writer (
          stream,
          [remote] (const detail::stream_header_t &header, const zlink::message_t &, const auto &,
                    stateful::stream_push_diagnostics_t *push_diagnostics) -> task_t<void> {
              assert (push_diagnostics);
              assert (push_diagnostics->source_node_rid.empty () == !remote);
              assert (!remote || header.unreliable);
              try {
                  throw zlink::submit_error_t (zlink::submit_result_t::not_supported, ENOTSUP);
              }
              catch (const zlink::submit_error_t &error) {
                  try {
                      runtime::throw_core_submit_failure (error, header.unreliable.has_value (),
                                                          false, push_diagnostics);
                  }
                  catch (const framework_exception_t &mapped) {
                      std::cerr << "Core NOT_SUPPORTED: remote=" << remote
                                << ", unreliable=" << header.unreliable.has_value ()
                                << ", error=" << mapped.what () << '\n';
                      assert (mapped.kind () == framework_error_kind_t::internal_failure);
                      throw;
                  }
              }
          });
    };
    const auto session_id = zlink::routing_id_t::from ("session").to_hex ();
    auto connection = target->sessions ().open (session_id);
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "actor-a", 1, 3, "m6b-mesh", actor_node};
    const auto [binding_error, binding] =
      target->sessions ().bind_remote (connection, actor, 2, 4, {}, 5);
    assert (binding_error == stateful::stateful_error_t::none && binding.binding_generation == 5);
    auto observed = std::make_shared<telemetry_observations_t<message_flow_event_t>> ();
    dispatch_options_t diagnostics;
    detail::dispatch_options_access_t::set_observer_for_tests (
      diagnostics, [observed] (const auto &event) { observed->record (event); });
    if (local_drop) {
        session_gateway.set_dispatch (diagnostics);
        const auto reliable_only = detail::actor_ref_access_t::make (
          node_rid_t::from_string (actor_node), "player", "reliable-only", 1, {});
        assert (session_gateway.bind_session_sink (
          reliable_only, [] (std::string, stream_codec_t, const zlink::message_t &) {
              assert (false && "unsupported unreliable push entered the reliable sink");
              return task_t<void> (result_t<void>::success ());
          }));
        const auto unsupported = session_gateway.actor_context (reliable_only)
                                   .bound_session ()
                                   .send (std::string ("unsupported"))
                                   .unreliable (255)
                                   .async ()
                                   .result ();
        assert (unsupported.error_kind () == framework_error_kind_t::invalid_operation);
        acknowledge_delivery (clock::now () + 5s);
        assert (observed->snapshot ().empty ());
        std::cerr << "same-node unsupported unreliable: InvalidOperation, 0 traces\n";

        auto bound =
          session_gateway.actor_context (actor_ref, binding.binding_generation).bound_session ();
        const auto [error, updated] =
          target->sessions ().bind_remote (connection, actor, 2, 4, {}, 6);
        assert (error == stateful::stateful_error_t::none && updated.binding_generation == 6);
        session_gateway.bind_session_stream ("actor-a", stream, stream_codec_t::json,
                                             stream.session_id (), updated.binding_generation,
                                             actor_ref, 11);
        assert (session_gateway.record_bound_session_route (
          actor_ref, zlink::routing_id_t::from ("session-owner"),
          std::shared_ptr<stateful::stream_session_registry_t> (target, &target->sessions ()),
          zlink::routing_id_t::from ("session"), 1, 3, 4, updated.binding_generation, 0, 0, false,
          {}, 0));
        const auto expect_stale_drop = [&] (const result_t<void> &terminal, const char *mode) {
            assert (terminal.error_kind () == framework_error_kind_t::unavailable);
            acknowledge_delivery (clock::now () + 5s);
            const auto drops = observed->snapshot ();
            std::cerr << "same-node stale " << mode << ": Unavailable, " << drops.size ()
                      << " traces\n";
            assert (drops.size () == 1);
            assert (drops.front ().outcome == message_flow_outcome_t::dropped);
            assert (drops.front ().surface == dispatch_error_surface_t::stream_session);
            assert (drops.front ().error_action == dispatch_error_action_t::drop);
            assert (drops.front ().reason == message_flow_reason_t::stale_target);
            assert (drops.front ().actor_id == actor.key && !drops.front ().stream_session_id);
            assert (!drops.front ().source_rid);
            observed->clear ();
        };
        expect_stale_drop (bound.send (std::string ("stale reliable")).async ().result (),
                           "reliable");
        expect_stale_drop (
          bound.send (std::string ("stale unreliable")).unreliable (255).async ().result (),
          "unreliable");
        assert (writes.empty ());

        attach_refusing_writer (false);
        auto current =
          session_gateway.actor_context (actor_ref, updated.binding_generation).bound_session ();
        const auto native_unsupported =
          current.send (std::string ("unsupported writer")).unreliable (255).async ().result ();
        acknowledge_delivery (clock::now () + 5s);
        const auto native_drops = observed->snapshot ();
        std::cerr << "same-node unreliable NOT_SUPPORTED: kind="
                  << static_cast<int> (native_unsupported.error_kind ())
                  << ", traces=" << native_drops.size () << '\n';
        assert (native_unsupported.error_kind () == framework_error_kind_t::invalid_operation);
        assert (native_drops.empty ());

        const auto reliable_unsupported =
          current.send (std::string ("unsupported reliable writer")).async ().result ();
        acknowledge_delivery (clock::now () + 5s);
        const auto reliable_drops = observed->snapshot ();
        std::cerr << "same-node reliable NOT_SUPPORTED: kind="
                  << static_cast<int> (reliable_unsupported.error_kind ())
                  << ", traces=" << reliable_drops.size () << '\n';
        assert (reliable_unsupported.error_kind () == framework_error_kind_t::internal_failure);
        assert (reliable_drops.empty ());

        auto stale_on_replacement = current.send (std::string ("stale after Session replacement"));
        const auto replacement = target->sessions ().open ("replacement");
        assert (replacement != connection);
        const auto [replacement_error, replaced] =
          target->sessions ().bind_remote (replacement, actor, 2, 4, {}, 7);
        assert (replacement_error == stateful::stateful_error_t::none
                && replaced.connection == replacement && replaced.binding_generation == 7);
        expect_stale_drop (stale_on_replacement.unreliable (255).async ().result (),
                           "unreliable after Session replacement");
        return;
    }
    host::public_host_runtime_test_access_t::set_dispatch (*target, std::move (diagnostics));
    const bool compression = fixture_name == "compression";
    // LZ4 pickle stores the two-byte payload verbatim behind a zero header.
    const auto payload = compression ? bytes (std::string ("\0{}", 3)) : bytes ("{}");
    const std::byte *wire_stream_payload = nullptr;
    std::optional<protocol::bound_session_send_t> delivered;
    std::size_t expected_frame_count = 1;
    bool reject_submission = false;
    bool submission_at_capacity = false;
    target->configure_bound_session_operations (
      {.bind =
         [] (const auto &, const auto &, std::uint64_t, const auto &, auto) {
             using binding_result_t = host::bound_session_bind_operation_result_t;
             return task_t<binding_result_t> (
               result_t<binding_result_t>::success (binding_result_t{}));
         },
       .send =
         [&] (const protocol::bound_session_send_t &record,
              const stateful::stream_binding_t &matched,
              std::pair<detail::stream_header_t, zlink::message_t> frame,
              stateful::stream_push_diagnostics_t *push_diagnostics) {
             if (roundtrip) {
                 assert (frame.second.bytes ().data () == wire_stream_payload);
                 return detail::submit_bound_session_frame (session_gateway, record, matched,
                                                            std::move (frame), push_diagnostics);
             }
             assert (frame.first.packet_name () == "push");
             assert (frame.second.to_bytes () == payload);
             if (compression)
                 assert (frame.first.flags () == detail::stream_header_flags_t::payload_compressed);
             assert (!delivered);
             delivered = record;
             if (submission_at_capacity)
                 push_diagnostics->drop_reason = message_flow_reason_t::backpressure;
             // PM 판정 '다', 스펙 결정 대기(#30 대표님 결정 요청).
             if (fixture_name == "drops" && record.channel)
                 return detail::submit_bound_session_frame (session_gateway, record, matched,
                                                            std::move (frame), push_diagnostics);
             return task_t<void> (reject_submission || submission_at_capacity
                                    ? result_t<void>::failure (framework_error_kind_t::unavailable,
                                                               "submission rejected")
                                    : result_t<void>::success ());
         },
       .replaced = [] (const auto &) {},
       .commit_relocation_route = [] (const auto &, const auto &, const auto &) { return false; },
       .prepare_relocation_target_route = [] (const auto &, std::uint64_t) { return false; }});
    source->start ();
    target->start ();
    const auto target_rid = target->status ().routing_id ();
    const auto source_rid = actor_descriptor.node_routing_id;
    const auto target_bytes = target_rid.to_bytes ();
    assert (source->connect_peer (target->transport ().endpoint (), target_rid));
    const auto discard = [] (const host::ready_record_t &, const host::receive_record_t &, auto,
                             auto) {};
    const auto connect_deadline = clock::now () + 5s;
    while ((!ready_peer (source->transport ().topology (), target_bytes)
            || !ready_peer (target->transport ().topology (), source_rid))
           && clock::now () < connect_deadline) {
        await_task (source->dispatch_ready (discard));
        await_task (target->dispatch_ready (discard));
    }
    assert (ready_peer (source->transport ().topology (), target_bytes));
    assert (ready_peer (target->transport ().topology (), source_rid));

    const auto golden_head = [] (const nlohmann::json &sample) {
        const auto hex = sample.at ("framesHex").at (0).get<std::string> ();
        std::vector<std::uint8_t> head;
        for (std::size_t offset = 0; offset < hex.size (); offset += 2)
            head.push_back (
              static_cast<std::uint8_t> (std::stoul (hex.substr (offset, 2), nullptr, 16)));
        return head;
    };
    const auto pump = [&] {
        const auto deadline = clock::now () + 5s;
        auto ingress = mesh::raw_mesh_pump_result_t::no_data;
        do {
            ingress = await_task (target->transport ().pump_one (clock::now ()));
        } while (ingress != mesh::raw_mesh_pump_result_t::application
                 && ingress != mesh::raw_mesh_pump_result_t::protocol_error
                 && clock::now () < deadline);
        return ingress;
    };
    if (roundtrip) {
        auto local =
          session_gateway.actor_context (actor_ref).bound_session ().send (std::string ("local"));
        local.unreliable (255).async ().result ().value ();
        assert (writes.size () == 1 && writes.front ().unreliable);
        const auto local_generation = writes.front ().unreliable->binding_generation;
        assert (local_generation != 0 && writes.front ().actor_slot () == 11);
        struct actor_instance_t final : actor_t
        {
            explicit actor_instance_t (actor_context_t context) : state (std::move (context)) {}
            actor_context_t &context () noexcept override { return state; }
            const actor_context_t &context () const noexcept override { return state; }
            actor_context_t state;
        };
        auto spots = std::make_shared<detail::spot_node_builder_state_t> ("record36");
        spots->actor_instances.emplace (
          "player:actor-a",
          std::make_shared<actor_instance_t> (actor_gateway.actor_context (actor_ref)));
        auto &factory = spots->actor_factories["player"];
        factory.actor_type = typeid (actor_instance_t);
        factory.as_actor = [] (void *instance) {
            return static_cast<actor_instance_t *> (instance);
        };
        factory.duplicate_bind_is_default = true;
        factory.session_bound_is_default = true;
        std::mutex delays_mutex;
        detail::delay_owner_t delays (delays_mutex);
        unsigned terminal_replies = 0;
        const protocol::bound_session_bind_t bind{
          1,
          {"actor-a", 1, source_rid, 2, 3, 4},
          zlink::routing_id_t::from ("session").to_bytes (),
          {protocol::bound_session_binding_state_t::active, 5}};
        const auto bound = await_task (detail::apply_bound_session_bind_async (
          actor_gateway.weak_state (), [source] { return source; }, spots, actor_ref, bind,
          target_rid, target->status ().lifecycle_generation (), {"session-owner", 1},
          [&] (auto terminal, auto failure, auto tail) {
              ++terminal_replies;
              assert (terminal
                      == static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_OK));
              assert (failure == 0 && tail && tail->binding_generation == 5);
              return true;
          },
          delays, 2s, {}, {}));
        assert (bound.error == stateful::stateful_error_t::none && terminal_replies == 1);
        struct session_t final : packet_stream_session_t
        {
            explicit session_t (host::public_host_runtime_t &owner) : owner (owner) {}
            task_t<void> on_connected (stream_t &) override { co_return; }
            task_t<void> on_disconnected (stream_t &) override { co_return; }
            task_t<void> on_error (stream_t &, const stream_error_t &) override { co_return; }
            task_t<void>
            on_packet (stream_t &, const session_message_context_t &, const message_t &) override
            {
                assert (detail::capture_current_serial_turn ());
                const auto handled = co_await owner.dispatch_ready (
                  [] (const host::ready_record_t &, const host::receive_record_t &, auto, auto) {});
                assert (handled == 1);
            }
            host::public_host_runtime_t &owner;
        } session (*target);
        detail::configure_stream_dispatch_executor ();
        const struct executor_guard_t
        {
            ~executor_guard_t () { detail::shutdown_stream_dispatch_executor (); }
        } executor_guard;
        const detail::stream_header_t trigger_header (
          detail::stream_message_kind_t::send, stream_codec_t::json,
          detail::stream_header_flags_t::none, std::nullopt, "dispatch");
        const auto trigger_payload = zlink::message_t::from ("{}");
        const auto &canonical = golden.at ("canonical");
        for (std::size_t index = 0; index < canonical.size (); ++index) {
            const auto channel =
              index == 0
                ? std::optional<std::uint8_t>{}
                : std::optional<std::uint8_t>{static_cast<std::uint8_t> (index == 1 ? 0 : 255)};
            auto call = actor_gateway.actor_context (actor_ref).bound_session ().send (
              std::string (512, 'r'));
            if (channel)
                call.unreliable (*channel);
            call.async ().result ().value ();
            assert (pump () == mesh::raw_mesh_pump_result_t::application);
            auto &mailbox = target->transport ().mailbox ();
            auto received = mailbox.cut_owners (
              {"bound-session:actor-a"}, [] (const auto &) { return true; }, [] {});
            assert (received && received->front ().size () == 1);
            auto &record = received->front ().front ();
            assert (record.parts ().size () == 2);
            assert (record.service_header ().kind
                    == protocol::service_command_t::kBoundSessionSend);
            const auto head_bytes = record.parts ().front ().to_bytes ();
            const auto expected_bytes = golden_head (canonical.at (index));
            ::zlink::framework::service::v1::ServiceRecord actual_head;
            ::zlink::framework::service::v1::ServiceRecord expected_head;
            assert (actual_head.ParseFromArray (head_bytes.data (),
                                                static_cast<int> (head_bytes.size ())));
            assert (expected_head.ParseFromArray (expected_bytes.data (),
                                                  static_cast<int> (expected_bytes.size ())));
            const auto &descriptor = actual_head.bound_session_send ().payload_descriptor ();
            assert (descriptor.packet_name () == protocol::framework_multipart_packet_name_text ());
            assert (descriptor.content_type ()
                    == protocol::framework_multipart_content_type_text ());
            *actual_head.mutable_bound_session_send ()->mutable_payload_descriptor () =
              expected_head.bound_session_send ().payload_descriptor ();
            assert (actual_head.SerializeAsString () == expected_head.SerializeAsString ());
            auto wire_parts = protocol::decode_service_multipart_views (
              protocol::message_bytes (record.parts ().back ()), std::pmr::get_default_resource ());
            assert (wire_parts.size () == 1);
            const auto frame =
              std::span (reinterpret_cast<const std::uint8_t *> (wire_parts.front ().data ()),
                         wire_parts.front ().size ());
            wire_stream_payload = wire_parts.front ().data ()
                                  + detail::stream_runtime_t::frame_prefix_size
                                  + detail::stream_runtime_t::frame_header_length (frame);
            assert (mailbox.try_enqueue (std::move (record)));

            std::promise<void> dispatched;
            auto finished = dispatched.get_future ();
            assert (streams.dispatch_packet_async (session, stream, trigger_header, trigger_payload,
                                                   [&] (const auto &result) {
                                                       assert (result);
                                                       dispatched.set_value ();
                                                   }));
            assert (finished.wait_for (5s) == std::future_status::ready);
            assert (writes.size () == index + 2);
            assert (written_payloads.back () == nlohmann::json (std::string (512, 'r')).dump ());
            assert (writes.back ().kind () == detail::stream_message_kind_t::send);
            assert (writes.back ().actor_slot () == writes.front ().actor_slot ());
            assert (writes.back ().unreliable.has_value () == channel.has_value ());
            if (channel) {
                assert (writes.back ().unreliable->channel == *channel);
                assert (writes.back ().unreliable->binding_generation == local_generation);
            }
        }
        return;
    }
    const detail::stream_header_t header (detail::stream_message_kind_t::send, stream_codec_t::json,
                                          compression
                                            ? detail::stream_header_flags_t::payload_compressed
                                            : detail::stream_header_flags_t::none,
                                          std::nullopt, "push");
    const auto valid_frame =
      streams.encode_frame (header, zlink::message_t::from (payload)).value ();
    auto frame_bytes = std::span<const std::uint8_t> (valid_frame);
    const auto canonical_send = [&] (const nlohmann::json &sample) {
        const auto bytes = golden_head (sample);
        ::zlink::framework::service::v1::ServiceRecord record;
        assert (protocol::parse_service_record_head (bytes, record));
        assert (record.has_bound_session_send ());
        return protocol::read_bound_session_send (record.bound_session_send ());
    };
    const auto encode_head = [&] (const protocol::bound_session_send_t &send) {
        const auto application =
          protocol::application_payload_t::from_parts ({zlink::message_t::from (frame_bytes)});
        const auto body = protocol::encode_service_payload_frame (application);
        return protocol::encode_bound_session_service_send (send, application, body.size ())
          .to_bytes ();
    };
    const auto send_frame = [&] (const std::vector<std::uint8_t> &head,
                                 bool extra_body_part = false) {
        delivered.reset ();
        protocol::application_payload_t application{
          protocol::framework_multipart_packet_name_text (),
          protocol::framework_multipart_content_type_text (),
          {0, 0, 0, 0}};
        if (expected_frame_count == 1) {
            application =
              protocol::application_payload_t::from_parts ({zlink::message_t::from (frame_bytes)});
        } else if (expected_frame_count == 2) {
            application = protocol::application_payload_t::from_parts (
              {zlink::message_t::from (frame_bytes.first (3)),
               zlink::message_t::from (frame_bytes.subspan (3))});
        }
        assert (await_task (mesh::raw_mesh_node_owner_test_access_t::push (
                  source->transport (), target_bytes, zlink::message_t::from (head), application,
                  extra_body_part))
                == zlink::submit_result_t::ok);
        return pump ();
    };
    const auto submit = [&] (const nlohmann::json &sample, bool valid, bool should_deliver = true) {
        const auto name = sample.at ("name").get<std::string> ();
        const bool canonical =
          name == "reliable" || name == "unreliableChannel0" || name == "unreliableChannel255";
        const auto head = canonical ? encode_head (canonical_send (sample)) : golden_head (sample);
        const auto ingress = send_frame (head);
        if (!valid) {
            assert (ingress == mesh::raw_mesh_pump_result_t::protocol_error);
            assert (!delivered);
            return;
        }
        assert (ingress == mesh::raw_mesh_pump_result_t::application);
        assert (await_task (target->dispatch_ready (discard)) == 1);
        if (!should_deliver) {
            assert (!delivered);
            return;
        }
        assert (delivered);
        assert (delivered->actor.actor_id == "actor-a" && delivered->actor.object_generation == 1);
        assert (delivered->actor.target_node_routing_id == source_rid);
        assert (delivered->actor.target_node_generation == 2);
        assert (delivered->actor.authority_owner_generation == 3);
        assert (delivered->actor.owner_lease_generation == 4);
        assert (delivered->expected_binding_generation == 5);
        assert (delivered->channel.has_value () == (sample.at ("name") != "reliable"));
    };
    if (compression) {
        const auto &canonical = golden.at ("canonical");
        for (const bool unreliable : {false, true}) {
            const auto ingress =
              send_frame (encode_head (canonical_send (canonical.at (unreliable ? 1 : 0))));
            const auto dispatched = await_task (target->dispatch_ready (discard));
            acknowledge_delivery (clock::now () + 5s);
            const auto drops = observed->snapshot ().size ();
            assert (ingress
                    == (unreliable ? mesh::raw_mesh_pump_result_t::protocol_error
                                   : mesh::raw_mesh_pump_result_t::application));
            assert (dispatched == (unreliable ? 0u : 1u));
            assert (delivered.has_value () == !unreliable);
            assert (drops == 0);
        }
        return;
    }
    if (fixture_name == "frameCount") {
        const auto reject_frame = [&] (const nlohmann::json &sample, bool extra_body_part = false) {
            const auto ingress =
              send_frame (encode_head (canonical_send (sample)), extra_body_part);
            assert (ingress == mesh::raw_mesh_pump_result_t::protocol_error);
            assert (await_task (target->dispatch_ready (discard)) == 0);
            assert (!delivered);
        };
        const auto &canonical = golden.at ("canonical");
        reject_frame (canonical.at (0), true);
        expected_frame_count = 2;
        for (const auto &sample : canonical)
            reject_frame (sample);
        acknowledge_delivery (clock::now () + 5s);
        assert (!delivered && observed->snapshot ().empty ());
        expected_frame_count = 0;
        for (const auto &sample : canonical)
            reject_frame (sample);
        expected_frame_count = 1;
        for (const auto &sample : canonical) {
            frame_bytes = std::span<const std::uint8_t> (valid_frame).first (1);
            reject_frame (sample);
            auto invalid_header = valid_frame;
            invalid_header[detail::stream_runtime_t::frame_prefix_size] = 0xff;
            frame_bytes = invalid_header;
            reject_frame (sample);
        }
        acknowledge_delivery (clock::now () + 5s);
        assert (observed->snapshot ().empty ());
        return;
    }
    if (fixture_name == "malformed") {
        assert (golden.at ("reject").size () == 3);
        for (const auto &sample : golden.at ("reject"))
            submit (sample, false);
        acknowledge_delivery (clock::now () + 5s);
        assert (observed->snapshot ().empty ());
        return;
    }
    if (fixture_name == "drops") {
        const auto expected_source_rid = zlink::routing_id_t::from (source_rid).to_string ();
        const auto &reliable = golden.at ("canonical").at (0);
        reject_submission = true;
        submit (reliable, true);
        acknowledge_delivery (clock::now () + 5s);
        auto drops = observed->snapshot ();
        assert (drops.size () == 1);
        assert (drops.front ().outcome == message_flow_outcome_t::dropped);
        assert (drops.front ().error_action == dispatch_error_action_t::drop);
        assert (drops.front ().reason == message_flow_reason_t::target_closed);
        assert (!drops.front ().packet_name && drops.front ().stream_session_id == session_id);
        assert (drops.front ().source_rid == expected_source_rid);
        std::cerr << "remote drop source_rid=" << *drops.front ().source_rid << '\n';
        observed->clear ();
        reject_submission = false;
        submission_at_capacity = true;
        submit (reliable, true);
        acknowledge_delivery (clock::now () + 5s);
        drops = observed->snapshot ();
        assert (drops.size () == 1);
        assert (drops.front ().error_action == dispatch_error_action_t::drop);
        assert (drops.front ().reason == message_flow_reason_t::backpressure);
        assert (!drops.front ().packet_name && drops.front ().stream_session_id == session_id);
        assert (drops.front ().source_rid == expected_source_rid);
        std::cerr << "remote drop source_rid=" << *drops.front ().source_rid << '\n';
        observed->clear ();
        submission_at_capacity = false;
        const auto replacement =
          target->sessions ().open (zlink::routing_id_t::from ("replacement").to_hex ());
        const auto [rebind_error, updated] =
          target->sessions ().bind_remote (replacement, actor, 2, 4, {}, 6);
        assert (rebind_error == stateful::stateful_error_t::none
                && updated.binding_generation == 6);
        for (const int index : {0, 2}) {
            submit (golden.at ("canonical").at (index), true, false);
            acknowledge_delivery (clock::now () + 5s);
            drops = observed->snapshot ();
            assert (drops.size () == 1);
            assert (drops.front ().outcome == message_flow_outcome_t::dropped);
            assert (drops.front ().surface == dispatch_error_surface_t::stream_session);
            assert (drops.front ().error_action == dispatch_error_action_t::drop);
            assert (drops.front ().reason == message_flow_reason_t::stale_target);
            assert (drops.front ().actor_id == actor.key && !drops.front ().stream_session_id);
            assert (!drops.front ().packet_name);
            assert (drops.front ().source_rid == expected_source_rid);
            std::cerr << "remote stale " << (index == 0 ? "reliable" : "unreliable")
                      << ": dispatch rejected, 1 stale_target trace\n";
            observed->clear ();
        }
        // PM 판정 '다', 스펙 결정 대기(#30 대표님 결정 요청).
        streams.attach_unreliable_receive (stream, {});
        session_gateway.bind_session_stream ("actor-a", stream, stream_codec_t::json,
                                             stream.session_id (), updated.binding_generation,
                                             actor_ref, 11);
        attach_refusing_writer (true);
        auto send = canonical_send (golden.at ("canonical").at (2));
        send.expected_binding_generation = updated.binding_generation;
        const auto ingress = send_frame (encode_head (send));
        const auto dispatched = await_task (target->dispatch_ready (discard));
        acknowledge_delivery (clock::now () + 5s);
        drops = observed->snapshot ();
        const auto *drop = drops.empty () ? nullptr : &drops.front ();
        const auto field = [] (const auto &value) {
            return value ? std::to_string (static_cast<int> (*value)) : std::string ("none");
        };
        std::cerr << "remote unsupported: ingress=" << static_cast<int> (ingress)
                  << ", dispatch_ready=" << dispatched << ", writer=" << delivered.has_value ()
                  << ", traces=" << drops.size ()
                  << ", reason=" << (drop ? field (drop->reason) : "none")
                  << ", error_reason=" << (drop ? field (drop->error_reason) : "none")
                  << ", session_id=" << (drop ? drop->stream_session_id.value_or ("none") : "none")
                  << '\n';
        assert (ingress == mesh::raw_mesh_pump_result_t::application);
        assert (dispatched == 0);
        assert (delivered && *delivered == send);
        assert (drops.empty ());
        failures->rethrow_if_failed ();
        std::cerr << "runtime failure collector: empty\n";
        return;
    }
    for (const auto &sample : golden.at ("canonical")) {
        if (sample.at ("name").get<std::string> () == fixture_name) {
            submit (sample, true);
            return;
        }
    }
    assert (false && "unknown bound Session send golden sample");
}

void verify_bound_session_push_uses_session_registry_when_gateway_projection_rejects ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;

    auto session_owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("projection-session-owner"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    const auto source_node = zlink::routing_id_t::from ("projection-actor-owner");
    const stateful::object_ref_t previous{
      stateful::object_kind_t::actor, "projection-actor", 7, 11, "m6b-mesh", "projection-old-node"};
    const auto connection = session_owner->sessions ().open ("projection-session");
    const auto [bind_error, binding] =
      session_owner->sessions ().bind_remote (connection, previous, 13, 17);
    assert (bind_error == stateful::stateful_error_t::none);
    const auto sealed = session_owner->sessions ().seal_remote_route (
      connection.connection_id, binding.binding_generation, previous.key,
      previous.object_generation, binding.owner_lease_generation);
    assert (sealed.error == stateful::stateful_error_t::none);
    auto target = previous;
    target.node_id = source_node.to_string ();
    ++target.authority_owner_generation;
    const auto committed = session_owner->sessions ().commit_remote_route (
      connection.connection_id, binding.binding_generation, previous.key,
      previous.object_generation, target, 19, 23);
    assert (committed.error == stateful::stateful_error_t::none);
    assert (committed.binding && committed.binding->owner_lease_generation == 23);

    auto gateway_state = std::make_shared<actor_gateway_state_t> ();
    actor_gateway_runtime_t gateway (gateway_state);
    auto jobs = std::make_shared<runtime::application_job_queue_t> (
      runtime::application_job_queue_configuration_t{application_job_queue_profile_t::balanced,
                                                     std::uint32_t{1}, 1, 1});
    std::atomic_int deliveries{0};
    const auto previous_actor = actor_ref_access_t::make (
      node_rid_t::from_string (previous.node_id), {}, previous.key, previous.object_generation, {});
    auto stream_builder = runtime_failure_builder ();
    stream_builder.stream ("projection").bind ("tcp://127.0.0.1:0");
    auto streams = stream_runtime_t::from (stream_builder);
    auto stream = streams.open_session ("projection");
    streams.attach_transport_writer (
      stream, [&deliveries] (const stream_header_t &, const zlink::message_t &) {
          deliveries.fetch_add (1, std::memory_order_acq_rel);
          return task_t<void> (result_t<void>::success ());
      });
    gateway.bind_session_stream (previous.key, stream, stream_codec_t::message_pack,
                                 stream.session_id (), binding.binding_generation, previous_actor,
                                 1);
    assert (gateway.record_bound_session_route (
      previous_actor, session_owner->status ().routing_id (), {},
      zlink::routing_id_t::from (connection.connection_id),
      session_owner->status ().lifecycle_generation (), previous.authority_owner_generation, 17,
      binding.binding_generation, 0, 0));

    session_owner->configure_bound_session_operations (host::bound_session_operations_t{
      .bind =
        [] (const protocol::bound_session_bind_t &bind, const zlink::routing_id_t &, std::uint64_t,
            const zlink::framework::location_owner_token_t &,
            std::function<bool (std::uint32_t, std::uint32_t,
                                std::optional<protocol::stream_bind_reply_tail_t>)>
              submit_terminal_reply) {
            (void) submit_terminal_reply (
              static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_OK),
              static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED),
              protocol::stream_bind_reply_tail_t{bind.binding.generation,
                                                 bind.actor.authority_owner_generation});
            using bind_result_t = host::bound_session_bind_operation_result_t;
            return zlink::framework::task_t<bind_result_t> (
              zlink::framework::result_t<bind_result_t>::success (bind_result_t{}));
        },
      .send =
        [gateway, jobs] (const protocol::bound_session_send_t &send,
                         const stateful::stream_binding_t &matched,
                         std::pair<stream_header_t, zlink::message_t> frame,
                         stateful::stream_push_diagnostics_t *push_diagnostics) {
            assert (jobs->snapshot ().permits_in_use == 0);
            assert (frame.first.packet_name () == "ProjectionPush");
            assert (frame.second.to_string () == "{}");
            return detail::submit_bound_session_frame (gateway, send, matched, std::move (frame),
                                                       push_diagnostics);
        },
      .replaced = [] (const protocol::bound_session_replaced_t &) {},
      .commit_relocation_route = [] (const protocol::session_relocation_route_t &,
                                     const stateful::stream_binding_t &,
                                     const stateful::stream_binding_t &) { return false; },
      .prepare_relocation_target_route = [] (const protocol::session_relocation_route_t &,
                                             std::uint64_t) { return true; }});

    const protocol::bound_session_send_t send{
      protocol::actor_route_fence_t{target.key, target.object_generation, source_node.to_bytes (),
                                    19, target.authority_owner_generation, 23},
      binding.binding_generation};
    const stream_header_t push_header (stream_message_kind_t::send, stream_codec_t::message_pack,
                                       stream_header_flags_t::none, std::nullopt, "ProjectionPush");
    const auto push_frame =
      stream_runtime_t::encode_frame_message (push_header, zlink::message_t::from ("{}"));
    assert (push_frame);
    const auto application =
      protocol::application_payload_t::from_parts ({push_frame.value ().copy ()});
    auto queued = mesh::service_mailbox_record_t::from_parts (
      "bound-session:" + target.key, mesh::service_mailbox_domain_t::application,
      zlink::framework::test::stateful_route_frames (send, application), source_node.to_bytes (),
      std::nullopt, 19);
    auto permit =
      jobs->try_reserve_supply (runtime::application_job_queue_t::source_kind_t::pausable);
    assert (permit);
    queued.application_permit.emplace (std::move (*permit));
    queued.application_permit->mark_queued (0);
    assert (jobs->snapshot ().queued_application_jobs == 1);
    assert (session_owner->transport ().mailbox ().try_enqueue (std::move (queued)));
    const auto noop_dispatch = [] (const host::ready_record_t &, const host::receive_record_t &,
                                   std::vector<zlink::message_t>, auto) {};
    assert (session_owner->dispatch_ready (noop_dispatch).result ().value () == 1);
    assert (jobs->snapshot ().permits_in_use == 0);
    const auto current = session_owner->sessions ().current_binding (target.key);
    const auto lagging_projection =
      gateway.bound_session_route_async (previous_actor).result ().value ();
    assert (deliveries.load (std::memory_order_acquire) == 1);
    // Session-Actor binding §8.1: a push never rewrites the Session-owned route.
    assert (current && current->owner_lease_generation == 23);
    assert (lagging_projection
            && lagging_projection->authority_owner_generation == previous.authority_owner_generation
            && lagging_projection->owner_lease_generation == 17);
}

// Session-Actor binding §3 item 3 and §8.1: the Session owner admits a push by
// SessionRid, binding generation, ActorId and ObjectGeneration only. Owner
// lifecycle fields carried by the record (authority owner generation, owner
// lease) neither reject nor hold the push.
void verify_bound_session_push_admission_uses_only_session_owned_fields ()
{
    auto session_owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("fw06-session-owner"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    const auto actor_node = zlink::routing_id_t::from ("fw06-actor-owner");
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "fw06-actor", 7, 11, "m6b-mesh", actor_node.to_string ()};
    const auto connection = session_owner->sessions ().open ("fw06-session");
    const auto [bind_error, binding] =
      session_owner->sessions ().bind_remote (connection, actor, 13, 17);
    assert (bind_error == stateful::stateful_error_t::none);

    std::atomic_int deliveries{0};
    session_owner->configure_bound_session_operations (host::bound_session_operations_t{
      .bind =
        [] (const protocol::bound_session_bind_t &bind, const zlink::routing_id_t &, std::uint64_t,
            const zlink::framework::location_owner_token_t &,
            std::function<bool (std::uint32_t, std::uint32_t,
                                std::optional<protocol::stream_bind_reply_tail_t>)>
              submit_terminal_reply) {
            (void) submit_terminal_reply (
              static_cast<std::uint32_t> (protocol::pb::REQUEST_TERMINAL_RESULT_OK),
              static_cast<std::uint32_t> (protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED),
              protocol::stream_bind_reply_tail_t{bind.binding.generation,
                                                 bind.actor.authority_owner_generation});
            using bind_result_t = host::bound_session_bind_operation_result_t;
            return zlink::framework::task_t<bind_result_t> (
              zlink::framework::result_t<bind_result_t>::success (bind_result_t{}));
        },
      .send =
        [&deliveries] (const protocol::bound_session_send_t &, const stateful::stream_binding_t &,
                       auto, auto *) {
            deliveries.fetch_add (1, std::memory_order_acq_rel);
            return task_t<void> (result_t<void>::success ());
        },
      .replaced = [] (const protocol::bound_session_replaced_t &) {},
      .commit_relocation_route = [] (const protocol::session_relocation_route_t &,
                                     const stateful::stream_binding_t &,
                                     const stateful::stream_binding_t &) { return false; },
      .prepare_relocation_target_route = [] (const protocol::session_relocation_route_t &,
                                             std::uint64_t) { return true; }});

    const detail::stream_header_t push_header (
      detail::stream_message_kind_t::send, stream_codec_t::raw, detail::stream_header_flags_t::none,
      std::nullopt, "ProjectionPush");
    const auto push_frame =
      detail::stream_runtime_t::encode_frame_message (push_header, zlink::message_t::from ("{}"));
    assert (push_frame);
    const auto application =
      protocol::application_payload_t::from_parts ({push_frame.value ().copy ()});
    const auto noop_dispatch = [] (const host::ready_record_t &, const host::receive_record_t &,
                                   std::vector<zlink::message_t>, auto) {};
    const auto push = [&] (std::uint64_t authority_owner_generation,
                           std::uint64_t owner_lease_generation, std::uint64_t binding_generation) {
        const protocol::bound_session_send_t send{
          protocol::actor_route_fence_t{actor.key, actor.object_generation, actor_node.to_bytes (),
                                        13, authority_owner_generation, owner_lease_generation},
          binding_generation};
        assert (session_owner->transport ().mailbox ().try_enqueue (
          mesh::service_mailbox_record_t::from_parts (
            "bound-session:" + actor.key, mesh::service_mailbox_domain_t::application,
            zlink::framework::test::stateful_route_frames (send, application),
            actor_node.to_bytes (), std::nullopt, 13)));
        (void) session_owner->dispatch_ready (noop_dispatch).result ();
    };

    // Owner lifecycle fields changed after the binding was made.
    push (actor.authority_owner_generation + 1, 31, binding.binding_generation);
    assert (deliveries.load (std::memory_order_acquire) == 1);
    // A source whose owner fence copies are older than the Session binding.
    push (actor.authority_owner_generation - 1, 5, binding.binding_generation);
    assert (deliveries.load (std::memory_order_acquire) == 2);
    // The binding generation is Session-owned: a stale one is rejected.
    push (actor.authority_owner_generation, 17, binding.binding_generation + 1);
    assert (deliveries.load (std::memory_order_acquire) == 2);
}

// Session-Actor binding §3 item 3: the push source sends by SessionRid and
// binding generation and does not pre-judge the push with its own copies.
// The Actor owner node is checked once, at the transport boundary, which
// refuses the frame; the host no longer answers `not_found` for it.
void verify_bound_session_push_source_does_not_prejudge_current_binding ()
{
    using namespace zlink::framework;

    auto actor_owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("fw06-push-source"),
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    const auto other_node =
      node_rid_t::from_string (zlink::routing_id_t::from ("fw06-other-node").to_string ());
    const auto actor =
      detail::actor_ref_access_t::make (other_node, "player", "fw06-source-actor", 7, {});
    const auto submitted =
      actor_owner
        ->send_bound_session (
          actor, zlink::routing_id_t::from ("fw06-session-owner"), 3, 11, 13,
          protocol::application_payload_t::from_parts ({zlink::message_t::from ("{}")}))
        .result ();
    assert (!submitted || submitted.value () != zlink::submit_result_t::not_found);
}

// A node is never its own peer: a push whose Session owner is this node goes
// to local Session owner admission instead of a peer send. A current binding
// is delivered; a stale binding generation is accepted by the mailbox and
// refused by the Session owner admission with one stale_target trace; and a
// physical transport refusal is traced only for remote ingress.
void verify_bound_session_push_to_local_session_owner_uses_local_admission ()
{
    using namespace zlink::framework;

    auto observed = std::make_shared<telemetry_observations_t<message_flow_event_t>> ();
    dispatch_options_t dispatch;
    dispatch.message_flow (message_flow_log_mode_t::errors);
    detail::dispatch_options_access_t::set_observer_for_tests (
      dispatch, [observed] (const message_flow_event_t &event) {
          if (event.outcome == message_flow_outcome_t::dropped)
              observed->record (event);
      });

    auto session_owner = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = descriptor ("fw06-local-owner"),
        .dispatch = dispatch,
        .runtime_failures =
          std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()}});
    const auto self = session_owner->status ().routing_id ();
    const stateful::object_ref_t bound_actor{
      stateful::object_kind_t::actor, "fw06-local-actor", 7, 11, "m6b-mesh", self.to_string ()};
    const auto connection = session_owner->sessions ().open ("fw06-local-session");
    const auto [bind_error, binding] =
      session_owner->sessions ().bind_remote (connection, bound_actor, 13, 17);
    assert (bind_error == stateful::stateful_error_t::none);

    std::atomic_int deliveries{0};
    std::atomic_bool refuse_writer{false};
    session_owner->configure_bound_session_operations (host::bound_session_operations_t{
      .bind =
        [] (const protocol::bound_session_bind_t &, const zlink::routing_id_t &, std::uint64_t,
            const zlink::framework::location_owner_token_t &,
            std::function<bool (std::uint32_t, std::uint32_t,
                                std::optional<protocol::stream_bind_reply_tail_t>)>) {
            using bind_result_t = host::bound_session_bind_operation_result_t;
            return zlink::framework::task_t<bind_result_t> (
              zlink::framework::result_t<bind_result_t>::success (bind_result_t{}));
        },
      .send =
        [&deliveries, &refuse_writer] (const protocol::bound_session_send_t &,
                                       const stateful::stream_binding_t &, auto, auto *) {
            if (refuse_writer.load (std::memory_order_acquire))
                return task_t<void> (detail::boundary_failure<void> (
                  detail::boundary_error_t::disconnected, "Session closed"));
            deliveries.fetch_add (1, std::memory_order_acq_rel);
            return task_t<void> (result_t<void>::success ());
        },
      .replaced = [] (const protocol::bound_session_replaced_t &) {},
      .commit_relocation_route = [] (const protocol::session_relocation_route_t &,
                                     const stateful::stream_binding_t &,
                                     const stateful::stream_binding_t &) { return false; },
      .prepare_relocation_target_route = [] (const protocol::session_relocation_route_t &,
                                             std::uint64_t) { return true; }});

    const auto actor = detail::actor_ref_access_t::make (
      node_rid_t::from_string (self.to_string ()), "player", "fw06-local-actor", 7, {});
    const detail::stream_header_t push_header (
      detail::stream_message_kind_t::send, stream_codec_t::raw, detail::stream_header_flags_t::none,
      std::nullopt, "LocalOwnerPush");
    const auto push_frame =
      detail::stream_runtime_t::encode_frame_message (push_header, zlink::message_t::from ("{}"));
    assert (push_frame);
    const auto noop_dispatch = [] (const host::ready_record_t &, const host::receive_record_t &,
                                   std::vector<zlink::message_t>, auto) {};
    std::vector<std::pair<std::string, std::string>> trace_events;
    const auto trace_recorder = [&trace_events] (std::string_view stage, std::string_view result) {
        trace_events.emplace_back (stage, result);
    };
    const auto push = [&] (std::uint64_t binding_generation) {
        const auto submitted = session_owner
                                 ->send_bound_session (actor, self, binding_generation, 11, 13,
                                                       protocol::application_payload_t::from_parts (
                                                         {push_frame.value ().copy ()}),
                                                       trace_recorder)
                                 .result ();
        (void) session_owner->dispatch_ready (noop_dispatch).result ();
        return submitted;
    };

    const auto current = push (binding.binding_generation);
    assert (current);
    if (current.value () != zlink::submit_result_t::ok) {
        std::cerr << "local session owner push failed with submit_result="
                  << static_cast<int> (current.value ()) << '\n';
        assert (current.value () == zlink::submit_result_t::ok);
    }
    assert (deliveries.load (std::memory_order_acquire) == 1);
    assert (trace_events.size () == 1 && trace_events.back ().first == "router_admission_submit"
            && trace_events.back ().second == "local");
    acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (5));
    assert (observed->snapshot ().empty ());

    // Stale binding generation: admitted to mailbox (ok), refused by Session owner with one trace.
    const auto stale = push (binding.binding_generation + 1);
    assert (stale && stale.value () == zlink::submit_result_t::ok);
    assert (deliveries.load (std::memory_order_acquire) == 1);
    assert (trace_events.size () == 2 && trace_events.back ().first == "router_admission_submit"
            && trace_events.back ().second == "local");
    acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (5));
    {
        const auto drops = observed->snapshot ();
        assert (drops.size () == 1);
        assert (drops.front ().reason == message_flow_reason_t::stale_target);
    }

    // Physical refusal is traced only for remote ingress, not same-node push.
    refuse_writer.store (true, std::memory_order_release);
    const auto local_refused = push (binding.binding_generation);
    assert (local_refused && local_refused.value () == zlink::submit_result_t::ok);
    acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (5));
    assert (observed->snapshot ().size () == 1);

    const auto remote_node = zlink::routing_id_t::from ("fw06-remote-actor-owner");
    const protocol::bound_session_send_t remote_send{
      protocol::actor_route_fence_t{bound_actor.key, bound_actor.object_generation,
                                    remote_node.to_bytes (), 13, 11, 17},
      binding.binding_generation};
    assert (session_owner->transport ().mailbox ().try_enqueue (
      mesh::service_mailbox_record_t::from_parts (
        "bound-session:" + bound_actor.key, mesh::service_mailbox_domain_t::application,
        zlink::framework::test::stateful_route_frames (
          remote_send, protocol::application_payload_t::from_parts ({push_frame.value ().copy ()})),
        remote_node.to_bytes (), std::nullopt, 13)));
    (void) session_owner->dispatch_ready (noop_dispatch).result ();
    acknowledge_delivery (std::chrono::steady_clock::now () + std::chrono::seconds (5));
    {
        const auto drops = observed->snapshot ();
        assert (drops.size () == 2);
        assert (drops.back ().reason == message_flow_reason_t::target_closed);
    }

    // Closed local mailbox: returns terminated (mapped to shutting_down) and traces terminated.
    refuse_writer.store (false, std::memory_order_release);
    session_owner->transport ().close ();
    const auto closed_push =
      session_owner
        ->send_bound_session (
          actor, self, binding.binding_generation, 11, 13,
          protocol::application_payload_t::from_parts ({push_frame.value ().copy ()}),
          trace_recorder)
        .result ();
    assert (closed_push && closed_push.value () == zlink::submit_result_t::terminated);
    assert (trace_events.back ().first == "router_admission_submit"
            && trace_events.back ().second == "terminated");
    const auto mapped_closed =
      detail::one_way_native_submit_result (closed_push.value (), "local closed push");
    assert (!mapped_closed && mapped_closed.error_kind () == framework_error_kind_t::shutting_down);
    (void) session_owner->dispatch_ready (noop_dispatch).result ();
    assert (deliveries.load (std::memory_order_acquire) == 1);
    session_owner->close ();
}
}
