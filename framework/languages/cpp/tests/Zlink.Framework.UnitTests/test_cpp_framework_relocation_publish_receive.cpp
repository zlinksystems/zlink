/* SPDX-License-Identifier: Elastic-2.0 */

// Relocation flow §4.2, §4.4 and §4.6: a publish that the source accepted for a Spot reaches the
// target in the saved work or in a record before the cutover. The target runs it once, in the
// accepted order of that Spot's work, and only after its commit is confirmed.

#include "../support/actor_authority_fixture.hpp"
#include "../support/frozen_record_fixture.hpp"
#include "../support/m6c_relocation_store_fixture.hpp"
#include "../support/m6c_task.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/protocol/relocation_envelope_codec.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/stateful/relocation_transfer.hpp"
#include "runtime/timers/async_delay.hpp"

#include <gtest/gtest.h>
#include <zlink/framework.hpp>
#include <zlink/json.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

namespace
{
struct sent_t
{
    static constexpr const char *packet_name = "publish-receive-sent";
    int item = 0;
};
struct published_t
{
    static constexpr const char *packet_name = "publish-receive-published";
    int item = 0;
};
}

template <> struct zlink::json::dto_traits<sent_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("item", &sent_t::item)};
};
template <> struct zlink::json::dto_traits<published_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("item", &published_t::item)};
};

namespace
{
namespace fw = zlink::framework;
namespace detail = fw::detail;
namespace rt = fw::runtime;
namespace host = rt::host;
namespace mesh = rt::mesh;
namespace messaging = rt::messaging;
namespace sf = rt::stateful;
namespace wire = rt::protocol;
using namespace std::chrono_literals;
using m6c_test::await_task;

constexpr auto mesh_name = "publish-receive";
constexpr auto room_type = "room";
constexpr auto room_id = "publish-receive-room";
constexpr auto member_type = "member";
constexpr auto member_id = "publish-receive-member";
constexpr auto channel = "border";
constexpr auto topic = "entered";
constexpr auto unhandled_topic = "left";
constexpr auto wait_budget = 5s;
constexpr std::uint64_t source_lease = 1;
constexpr std::uint64_t target_lease = 9;

// The bytes that protoc encoded for a publish from a Spot (packet "Packet", payload 01 02).
constexpr std::string_view protoc_publish_hex =
  "720802226e080110011a680a2612240a066e6f64652d731108000000000000001a076f776e65722d7320092a0673"
  "706f742d73120e0a0c0a0574726163651203616263322e3a2c0a076368616e6e656c1205746f7069631a1a0a0650"
  "61636b657412106170706c69636174696f6e2f6a736f6e0102";

std::vector<zlink::message_t>
item_parts (messaging::message_kind_t kind, const char *packet_name, int item)
{
    messaging::envelope_header_t header;
    header.kind = kind;
    header.channel_name = channel;
    header.message_name = packet_name;
    if (kind == messaging::message_kind_t::publish)
        header.topic = topic;
    return messaging::envelope_codec_t{}
      .encode_raw_body_parts (header,
                              zlink::message_t::from ("{\"item\":" + std::to_string (item) + "}"))
      .take_items ();
}

std::vector<zlink::message_t> publish_parts (int item)
{
    return item_parts (messaging::message_kind_t::publish, published_t::packet_name, item);
}

// A publish carries only its sender's node, so the relocating host is the record's source.
wire::frozen_application_record_t publish_record (wire::request_source_fence_t source,
                                                  std::string published_topic,
                                                  std::vector<zlink::message_t> parts,
                                                  std::string trace)
{
    wire::frozen_application_record_t record;
    record.kind = wire::frozen_record_kind_t::spot_multicast;
    record.source = std::move (source);
    record.metadata.push_back ({"trace", std::move (trace)});
    record.body = wire::frozen_spot_multicast_body_t{
      channel, std::move (published_topic),
      wire::application_payload_t::from_parts (std::move (parts))};
    return record;
}

wire::relocation_object_t room_object ()
{
    return {wire::relocation_object_kind_t::user_spot, room_type, room_id, 1, 1};
}

wire::relocation_object_t member_object ()
{
    return {wire::relocation_object_kind_t::actor, member_type, member_id, 1, 1};
}

TEST (RelocationPublishRecord, EnvelopeKeepsEveryField)
{
    const wire::request_source_fence_t source{"source-owner", source_lease, {'s'}, 7};
    const auto stored =
      wire::freeze_saved_record (publish_record (source, topic, publish_parts (1), "abc"));
    const wire::relocation_envelope_t envelope{
      {1, 2}, room_object (), 1, {{1, false, {}}}, {{1, 1, stored}}, {}, {}, {}};
    std::uint32_t checksum = 0;
    const auto bytes = wire::encode_relocation_envelope (envelope, &checksum);
    wire::relocation_stream_reader_t reader (bytes.size (), checksum);
    reader.push (bytes);
    const auto restored = reader.finish ();
    EXPECT_EQ (restored, envelope);
    EXPECT_EQ (wire::encode_relocation_envelope (restored), bytes);

    ASSERT_EQ (restored.saved_work.size (), 1u);
    const auto record = wire::project_saved_record (
      std::get<wire::stored_frozen_record_t> (restored.saved_work.front ().record));
    EXPECT_EQ (record.kind, wire::frozen_record_kind_t::spot_multicast);
    EXPECT_EQ (record.source, source);
    EXPECT_EQ (record.channel_name, channel);
    EXPECT_EQ (record.topic, topic);
    EXPECT_EQ (record.instance_metadata,
               (std::vector<wire::frozen_metadata_entry_t>{{"trace", "abc"}}));
    EXPECT_EQ (record.operation, wire::wire_operation_id_t{});
    EXPECT_FALSE (record.reply_route_id);
    EXPECT_FALSE (record.target);
    ASSERT_TRUE (record.application);
    const auto received = wire::decode_application_parts (*record.application);
    const auto sent = publish_parts (1);
    ASSERT_EQ (received.size (), sent.size ());
    for (std::size_t part = 0; part < sent.size (); ++part)
        EXPECT_EQ (received[part].to_bytes (), sent[part].to_bytes ()) << part;
}

TEST (RelocationPublishRecord, MatchesTheBytesOfAnIndependentEncoder)
{
    std::vector<std::uint8_t> bytes;
    for (const auto byte : fw::tests::from_hex (protoc_publish_hex))
        bytes.push_back (std::to_integer<std::uint8_t> (byte));
    const auto record = wire::decode_frozen_record (bytes);
    EXPECT_EQ (record.kind, wire::frozen_record_kind_t::spot_multicast);
    EXPECT_EQ (record.channel_name, "channel");
    EXPECT_EQ (record.topic, "topic");
    EXPECT_EQ (record.source_spot_id, std::optional<std::string>{"spot-s"});
    EXPECT_FALSE (record.reply_route_id);
    ASSERT_TRUE (record.application);

    wire::frozen_application_record_t typed;
    typed.kind = record.kind;
    typed.source_kind = record.source_kind;
    typed.source = record.source;
    typed.source_spot_id = record.source_spot_id;
    typed.metadata = record.instance_metadata;
    typed.body =
      wire::frozen_spot_multicast_body_t{record.channel_name, record.topic, *record.application};
    EXPECT_EQ (fw::tests::encode_saved_turn_fixture (typed), bytes);
}

TEST (RelocationPublishRecord, OnlyAUserSpotParticipantTakesIt)
{
    const auto stored = wire::freeze_saved_record (
      publish_record ({"source-owner", source_lease, {'s'}, 7}, topic, publish_parts (1), "abc"));
    EXPECT_TRUE (sf::frozen_matches_relocation_participant (stored.record, room_object ()));
    EXPECT_FALSE (sf::frozen_matches_relocation_participant (stored.record, member_object ()));
    const wire::relocation_object_t instance{wire::relocation_object_kind_t::instance_spot,
                                             room_type, room_id, 1, 1};
    EXPECT_FALSE (sf::frozen_matches_relocation_participant (stored.record, instance));
}

struct published_room_t
{
    void sent (const sent_t &message)
    {
        std::lock_guard lock (mutex);
        items.push_back (message.item);
    }
    void published (const fw::publish_message_context_t &context, const published_t &event)
    {
        std::lock_guard lock (mutex);
        items.push_back (event.item);
        publishes.push_back (context.channel_name.value_or ("") + "/" + context.topic + "/"
                             + std::string (context.metadata.find ("trace").value_or ("")));
    }
    std::vector<int> executed ()
    {
        std::lock_guard lock (mutex);
        return items;
    }

    std::mutex mutex;
    std::vector<int> items;
    std::vector<std::string> publishes;
};

mesh::raw_mesh_node_options_t node_options (std::string_view rid)
{
    return {.descriptor = {mesh_name,
                           {rid.begin (), rid.end ()},
                           1,
                           1,
                           "tcp://127.0.0.1:0",
                           {},
                           mesh::service_node_state_t::preparing},
            .application_jobs = std::make_shared<rt::application_job_queue_t> (
              rt::application_job_queue_configuration_t{}),
            .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()};
}

// One target host that owns the execution gate and the handlers of the restored Spot. The test
// is the source: it sends the payload, the records before the cutover, and the cutover.
class target_authority_t final : public m6c_test::memory_authority_store_t
{
  public:
    fw::task_t<bool> record_target_prepared (const sf::object_ref_t &,
                                             const wire::relocation_prepare_t &prepare,
                                             std::string *version) override
    {
        const auto generation = prepare.target_attempt_generation;
        if (generation == rejected)
            co_return false;
        if (version)
            *version = std::to_string (generation);
        co_return true;
    }

    fw::task_t<sf::relocation_authority_t>
    abort_prepared_actor (const sf::relocation_authority_fence_t &fence,
                          const std::string &version,
                          std::stop_token) override
    {
        EXPECT_EQ (version, std::to_string (fence.target_attempt_generation));
        discarded.store (fence.target_attempt_generation);
        const auto count = ++submissions;
        if (fail_submissions && count <= 2)
            throw fw::framework_exception_t (count == 1 ? fw::framework_error_kind_t::unavailable
                                                        : fw::framework_error_kind_t::data_lost,
                                             "Actor authority update failed");
        if (response)
            co_return co_await response->task ();
        co_return sf::relocation_authority_t::source_preserved;
    }

    sf::relocation_authority_t
    observe_contended_relocation (const sf::relocation_authority_fence_t &fence) override
    {
        ++contended_reads;
        return observe_relocation (fence);
    }

    std::atomic<int> contended_reads{0};
    std::atomic<std::uint64_t> rejected{0};
    std::atomic<std::uint64_t> discarded{0};
    std::atomic<int> submissions{0};
    bool fail_submissions = false;
    std::shared_ptr<fw::task_completion_source_t<sf::relocation_authority_t>> response;
};

class RelocationPublishReceive : public testing::Test
{
  protected:
    RelocationPublishReceive () :
        node (fw::test::runtime_failure_fixture<detail::spot_node_builder_state_t> (mesh_name)),
        state (std::make_shared<detail::spot_context_state_t> ()),
        context (detail::spot_context_access_t::create (state)),
        runtime (node),
        source (node_options ("publish-source")),
        target (std::make_shared<host::public_host_runtime_t> (target_options ()))
    {
    }

    host::host_options_t target_options ()
    {
        host::host_options_t options{node_options ("publish-target")};
        options.mesh.runtime_failures = failures;
        options.object_stable_types.insert ("framework.spot");
        options.mesh.descriptor.channels = {{channel, 100}};
        logging.use_provider ("cutover", [events = errors] (const fw::log_record_t &event) {
            if (event.level == fw::log_level_t::error
                && event.message == "zlink.runtime.relocation.cutover_mismatch")
                events->record (event);
        });
        detail::dispatch_options_access_t::set_logger (options.mesh.dispatch,
                                                       logging.create_logger ("cutover"));
        return options;
    }

    void SetUp () override
    {
        state->node = node;
        state->spot_id = fw::spot_id_t (room_id);
        state->serial_executor = std::make_shared<rt::offload_executor_t> (2, "publish-receive");
        state->spot_instance = room;
        context.handlers ().add_handler<&published_room_t::sent> ();
        context.handlers ().add_subscribe<&published_room_t::published> (channel, topic);
        ASSERT_TRUE (state->ensure_spot_serial_executor ());
        node->lane
          .run ([this] {
              node->spot_contexts_by_id.emplace (state->spot_id,
                                                 detail::spot_context_access_t::create (state));
          })
          .get ();
        runtime.set_route_client (fw::route_client_t{});
        services.add_singleton<detail::actor_gateway_runtime_t> ();
        provider.emplace (services.build_provider ());

        dispatch = [this] (const host::ready_record_t &owner, const host::receive_record_t &record,
                           std::vector<zlink::message_t> parts, auto) {
            const auto header = rt::decode_mesh_record_header (record, parts, false);
            ASSERT_TRUE (header);
            bool deferred = false;
            EXPECT_TRUE (runtime.dispatch_mesh_record (
              owner, record, parts, header.value (), *provider, serializers,
              record.complete_stateful_dispatch, &deferred));
            if (!deferred && record.complete_stateful_dispatch)
                record.complete_stateful_dispatch ();
        };
        target->configure_relocation (
          authority, std::make_shared<m6c_test::memory_relocation_repository_t> ());
        target->configure_stateful_dispatch (
          [] (sf::accepted_record_authority_query_t)
            -> fw::task_t<std::optional<sf::accepted_record_authority_t>> {
              co_return std::nullopt;
          });
        target->configure_session_route_owner ([] {
            return std::optional<fw::location_owner_token_t>{
              {"target-owner", static_cast<std::int64_t> (target_lease)}};
        });
        target->configure_relocation_gate (
          [gate = state->serial_queue] (const sf::object_ref_t &owner)
            -> fw::task_t<std::shared_ptr<rt::serial_execution_queue_t>> {
              co_return owner.kind == sf::object_kind_t::user_spot &&owner.key == room_id ? gate
                                                                                          : nullptr;
          },
          {}, dispatch);
        source.start ();
        target->start ();
        from = source.topology ().local_descriptor ();
        to = target->transport ().topology ().local_descriptor ();
        ASSERT_TRUE (source.connect_peer (to.advertised_endpoint, to));
        ASSERT_TRUE (pump_until ([this] {
            return source.peer_route (to.node_routing_id).second
                   && target->transport ().peer_route (from.node_routing_id).second;
        }));
    }

    void TearDown () override
    {
        auto sealed = target->seal_relocation_targets ();
        EXPECT_TRUE (pump_until ([&] { return sealed.await_ready (); }));
        target->close ();
        source.close ();
        state->drain_serial ();
        node->lane.run ([this] { node->spot_contexts_by_id.clear (); }).get ();
    }

    void pump ()
    {
        (void) await_task (source.pump_one (std::chrono::steady_clock::now ()));
        (void) await_task (target->dispatch_hosted_ready (dispatch));
    }

    bool pump_until (const std::function<bool ()> &done)
    {
        return m6c_test::wait_until_bounded (
          [&] {
              if (!done ())
                  pump ();
              return done ();
          },
          wait_budget);
    }

    wire::stored_frozen_record_t message (int item) const
    {
        wire::frozen_application_record_t record;
        record.kind = wire::frozen_record_kind_t::spot_send;
        record.source = sender ();
        record.operation = {1, static_cast<std::uint64_t> (item)};
        record.body = wire::frozen_spot_application_body_t{
          {room_id, 1, to.node_routing_id, to.lifecycle_generation, 1, target_lease},
          target_lease,
          wire::application_payload_t::from_parts (
            item_parts (messaging::message_kind_t::command, sent_t::packet_name, item))};
        return wire::freeze_saved_record (record);
    }

    wire::stored_frozen_record_t publish (int item, std::string published_topic = topic) const
    {
        return wire::freeze_saved_record (publish_record (
          sender (), std::move (published_topic), publish_parts (item), std::to_string (item)));
    }

    wire::stored_frozen_record_t member_message () const
    {
        wire::frozen_application_record_t record;
        record.kind = wire::frozen_record_kind_t::actor_send;
        record.source = sender ();
        record.operation = {2, 1};
        record.body = wire::frozen_actor_application_body_t{
          {member_id, 1, to.node_routing_id, to.lifecycle_generation, 1, target_lease},
          wire::application_payload_t::from_parts (
            item_parts (messaging::message_kind_t::command, sent_t::packet_name, 1))};
        return wire::freeze_saved_record (record);
    }

    // Sends the payload and returns whether the target became ready to receive the relay.
    auto request_restore (const wire::relocation_object_t &object,
                          const std::vector<wire::stored_frozen_record_t> &saved,
                          std::uint64_t generation = 1,
                          bool aggregate = false,
                          bool duplicate = false,
                          std::uint64_t deadline = std::numeric_limits<std::int64_t>::max ())
    {
        relocated = object;
        if (generation == 1 && !duplicate)
            ++relocation.low;
        {
            std::lock_guard lock (authority->mutex);
            const auto kind = object.kind == wire::relocation_object_kind_t::actor
                                ? sf::object_kind_t::actor
                                : sf::object_kind_t::user_spot;
            const sf::object_ref_t owner{
              kind,
              object.object_id,
              object.object_generation,
              object.expected_authority_owner_generation,
              mesh_name,
              zlink::routing_id_t::from (from.node_routing_id).to_string ()};
            authority->participant_identities = {
              sf::relocation_participant_identity_t{owner, object.stable_type, std::nullopt}};
            if (aggregate)
                authority->participant_identities.push_back (
                  {{sf::object_kind_t::actor, member_id, 1, 1, mesh_name, owner.node_id},
                   member_type,
                   std::pair{std::string (room_id), std::uint64_t{1}}});
        }
        wire::relocation_envelope_t envelope{relocation, object, 1,  {{1, false, {}}},
                                             {},         {},     {}, {}};
        if (aggregate)
            envelope.application_states.push_back ({2, false, {}});
        for (const auto &record : saved)
            envelope.saved_work.push_back ({1, envelope.saved_work.size () + 1, record});
        std::uint32_t checksum = 0;
        const auto payload = wire::encode_relocation_envelope (envelope, &checksum);
        const auto manifest = sf::plan_relocation_payload (payload.size (), 1024, checksum);
        const wire::relocation_prepare_t prepare{
          relocation,
          generation,
          coordinator (),
          {to.node_routing_id, to.lifecycle_generation, "target-owner", target_lease},
          wire::pb::RELOCATION_ROLE_SOURCE,
          object,
          from.node_routing_id,
          from.lifecycle_generation,
          manifest.total_length,
          manifest.chunk_count,
          manifest.checksum_crc32c,
          1,
          deadline};
        requests.push_back (prepare);
        auto reply =
          source.request_relocation_prepare (to.node_routing_id, requests.back (), wait_budget);
        for (std::uint32_t ordinal = 0; ordinal != manifest.chunk_count; ++ordinal)
            send (sf::make_relocation_state_chunk (relocation, generation, coordinator (), object,
                                                   payload, ordinal, 1024));
        return reply;
    }

    int inventories ()
    {
        std::lock_guard lock (authority->mutex);
        return authority->inventory_reads;
    }

    void observe (std::uint64_t move, sf::relocation_authority_t result)
    {
        std::lock_guard lock (authority->mutex);
        authority->observed_moves[move] = result;
    }

    bool restore (const wire::relocation_object_t &object,
                  const std::vector<wire::stored_frozen_record_t> &saved,
                  std::uint64_t generation = 1)
    {
        auto reply = request_restore (object, saved, generation);
        EXPECT_TRUE (pump_until ([&] { return reply.await_ready (); }));
        const auto &answered = reply.result ();
        EXPECT_TRUE (answered && (answered.value ().ready || answered.value ().failed))
          << "the target must answer the restore request";
        if (answered && answered.value ().failed)
            last_failure = answered.value ().failed->failure_code;
        return answered && answered.value ().ready;
    }

    // The source checks identity against the original request after receiving the reply.
    std::deque<wire::relocation_prepare_t> requests;
    std::uint32_t last_failure = 0;

    // Relays the records and then the cutover that declares them.
    wire::relocation_cutover_t relay (const std::vector<wire::stored_frozen_record_t> &boundary)
    {
        sf::relocation_boundary_checksum_t checksum;
        for (const auto &record : boundary) {
            wire::relocation_data_t data{relocation,     sf::first_target_attempt_generation,
                                         coordinator (), wire::pb::RELOCATION_ROLE_SOURCE,
                                         relocated,      record};
            wire::prepare_relocation_data (data);
            checksum.add (data.frozen_wire_bytes);
            send (data);
        }
        return wire::relocation_cutover_t{relocation,       sf::first_target_attempt_generation,
                                          coordinator (),   wire::pb::RELOCATION_ROLE_SOURCE,
                                          relocated,        boundary.size (),
                                          checksum.value ()};
    }

    void cut_over (const std::vector<wire::stored_frozen_record_t> &boundary)
    {
        send (relay (boundary));
    }

    void subscribe ()
    {
        const auto owner = target->objects ().find (sf::object_kind_t::user_spot, room_id,
                                                    sf::object_state_t::recovering);
        ASSERT_TRUE (owner);
        native = std::make_shared<host::spot_t> (target, *owner);
        node->lane.run_sync ([this] { state->native_spot = native; });
        native->set_subscription (channel, topic);
    }

    void publish_local (int item, std::size_t matches)
    {
        EXPECT_EQ (await_task (target->objects ().multicast_local_targets (channel, topic)).size (),
                   matches);
        await_task (target->entry_spot ().publish (channel, topic, publish_parts (item),
                                                   {{"trace", std::to_string (item)}}));
        pump ();
    }

    void send (const wire::relocation_control_t &control)
    {
        EXPECT_TRUE (await_task (source.send_relocation_control (to.node_routing_id, control)));
    }

    // The Location Store answers no commit while it is unavailable.
    void set_store_available (bool available)
    {
        std::lock_guard lock (authority->mutex);
        authority->throw_before_publish = !available;
    }

    int commit_attempts ()
    {
        std::lock_guard lock (authority->mutex);
        return authority->publish_count;
    }

    bool target_holds (const wire::relocation_object_t &object)
    {
        const auto objects = await_task (target->objects ().inventory_async ());
        return std::ranges::any_of (objects, [&] (const sf::object_inventory_t &item) {
            return item.owner.key == object.object_id;
        });
    }

    wire::request_source_fence_t sender () const
    {
        return {"source-owner", source_lease, from.node_routing_id, from.lifecycle_generation};
    }

    wire::relocation_coordinator_fence_t coordinator () const
    {
        return {"source-owner", source_lease, from.node_routing_id, from.lifecycle_generation,
                "authority-v1"};
    }

    std::mutex delay_mutex;
    detail::delay_owner_t delays{delay_mutex};
    std::shared_ptr<target_authority_t> authority = std::make_shared<target_authority_t> ();
    std::shared_ptr<published_room_t> room = std::make_shared<published_room_t> ();
    std::shared_ptr<detail::spot_node_builder_state_t> node;
    std::shared_ptr<detail::spot_context_state_t> state;
    fw::spot_context_t context;
    detail::spot_node_runtime_t runtime;
    fw::service_collection_t services;
    std::optional<fw::service_provider_t> provider;
    fw::serializer_registry_t serializers;
    mesh::service_mailbox_t::application_dispatch_t dispatch;
    mesh::service_node_descriptor_t from, to;
    wire::relocation_id_t relocation{1, 0};
    wire::relocation_object_t relocated;
    mesh::raw_mesh_node_owner_t source;
    fw::logging_builder_t logging;
    std::shared_ptr<fw::test::telemetry_observations_t<fw::log_record_t>> errors =
      std::make_shared<fw::test::telemetry_observations_t<fw::log_record_t>> ();
    std::shared_ptr<rt::runtime_failure_collector_t> failures =
      std::make_shared<rt::runtime_failure_collector_t> ();
    std::shared_ptr<host::public_host_runtime_t> target;
    std::shared_ptr<host::spot_t> native;
};

TEST_F (RelocationPublishReceive, TargetPreparationSectionFour)
{
    ASSERT_TRUE (restore (room_object (), {}));
    EXPECT_FALSE (restore (room_object (), {}, 3));
    EXPECT_EQ (last_failure, wire::pb::FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS);
    EXPECT_TRUE (restore (room_object (), {}, 2));
}

TEST_F (RelocationPublishReceive, TargetInventorySectionFour)
{
    ASSERT_TRUE (restore (member_object (), {}));
    const auto first = relocation.low;
    const auto baseline = inventories ();
    auto waiting = request_restore (room_object (), {}, 1, true);
    ASSERT_TRUE (pump_until ([&] { return inventories () > baseline; }));
    auto duplicate = request_restore (room_object (), {}, 1, true, true);
    ASSERT_TRUE (restore (room_object (), {}));
    EXPECT_EQ (inventories (), baseline + 2);
    EXPECT_FALSE (waiting.await_ready ());
    EXPECT_FALSE (duplicate.await_ready ());
    {
        std::lock_guard lock (authority->mutex);
        authority->participant_identities.push_back (
          {{sf::object_kind_t::actor, member_id, 1, 1, mesh_name,
            zlink::routing_id_t::from (from.node_routing_id).to_string ()},
           member_type,
           std::pair{std::string (room_id), std::uint64_t{1}}});
    }
    observe (first, sf::relocation_authority_t::source_preserved);
    ASSERT_TRUE (pump_until ([&] { return inventories () > baseline + 2; }));
    EXPECT_FALSE (waiting.await_ready ());
    EXPECT_FALSE (duplicate.await_ready ());
    observe (relocation.low, sf::relocation_authority_t::source_lease_expired);
    ASSERT_TRUE (pump_until ([&] { return waiting.await_ready () && duplicate.await_ready (); }));
    EXPECT_TRUE (waiting.result ().value ().ready);
    EXPECT_TRUE (duplicate.result ().value ().ready);
    EXPECT_EQ (inventories (), baseline + 4);
}

TEST_F (RelocationPublishReceive, TargetRollbackSectionFour)
{
    auto restoring = std::make_shared<fw::task_completion_source_t<bool>> ();
    auto rollback = std::make_shared<fw::task_completion_source_t<void>> ();
    auto calls = std::make_shared<std::atomic<int>> ();
    auto aborting = std::make_shared<std::atomic<bool>> ();
    target->objects ().configure_relocation_materialization (
      [calls, restoring] (const auto &, const auto &, const auto &, auto) -> fw::task_t<bool> {
          if (++*calls == 1)
              co_return co_await restoring->task ();
          co_return true;
      },
      [] (const auto &, const auto &, const auto &) { return false; },
      [aborting, rollback] (const auto &) {
          aborting->store (true);
          return rollback->task ();
      });
    auto first = request_restore (member_object (), {});
    EXPECT_TRUE (pump_until ([&] { return calls->load () == 1; }));
    const auto before = inventories ();
    auto next = request_restore (room_object (), {}, 1, true);
    EXPECT_TRUE (pump_until ([&] { return inventories () > before; }));
    restoring->complete (fw::result_t<bool>::success (false));
    EXPECT_TRUE (pump_until ([&] { return aborting->load (); }));
    EXPECT_EQ (calls->load (), 1);
    EXPECT_FALSE (next.await_ready ());
    {
        std::lock_guard lock (authority->mutex);
        authority->participant_identities.pop_back ();
    }
    rollback->complete (fw::result_t<void>::success ());
    ASSERT_TRUE (pump_until ([&] { return first.await_ready () && next.await_ready (); }));
    EXPECT_TRUE (first.result ().value ().failed);
    EXPECT_TRUE (next.result ().value ().failed);
    EXPECT_EQ (inventories (), before + 2);
    EXPECT_EQ (calls->load (), 1);
}

TEST_F (RelocationPublishReceive, TargetPollingSectionFour)
{
    ASSERT_TRUE (restore (room_object (), {}));
    const auto first = relocation;
    auto next = request_restore (room_object (), {});
    ASSERT_TRUE (pump_until ([&] { return authority->contended_reads.load () != 0; }));
    host::public_host_runtime_test_access_t::cancel_target_prepare (*target, relocation);
    ASSERT_TRUE (pump_until ([&] { return next.await_ready (); }));
    EXPECT_TRUE (next.result ().value ().failed);
    EXPECT_TRUE (
      host::public_host_runtime_test_access_t::waiting_for_cutover_warning (*target, first));
}

TEST_F (RelocationPublishReceive, TargetObservationSectionFour)
{
    ASSERT_TRUE (restore (room_object (), {}));
    const auto first = relocation.low;
    {
        std::lock_guard lock (authority->mutex);
        authority->throw_on_read = true;
    }
    auto next = request_restore (room_object (), {});
    const auto observed = [&] {
        std::lock_guard lock (authority->mutex);
        return authority->observations;
    };
    ASSERT_TRUE (
      pump_until ([&] { return observed () >= 1 && authority->contended_reads.load () > 0; }));
    EXPECT_FALSE (next.await_ready ());
    {
        std::lock_guard lock (authority->mutex);
        authority->throw_on_read = false;
    }
    const auto before = observed ();
    ASSERT_TRUE (pump_until ([&] { return observed () > before; }));
    EXPECT_TRUE (target_holds (room_object ()));
    EXPECT_FALSE (next.await_ready ());
    observe (first, sf::relocation_authority_t::source_lease_expired);
    ASSERT_TRUE (pump_until ([&] { return next.await_ready (); }));
    EXPECT_TRUE (next.result ().value ().ready);
}

TEST_F (RelocationPublishReceive, TargetCutoverSectionNine)
{
    set_store_available (false);
    ASSERT_TRUE (restore (room_object (), {}));
    cut_over ({});
    ASSERT_TRUE (pump_until ([&] { return commit_attempts () > 0; }));
    EXPECT_FALSE (restore (room_object (), {}, 2));
    EXPECT_TRUE (target_holds (room_object ()));
    set_store_available (true);
    EXPECT_TRUE (pump_until ([&] {
        return target->objects ()
          .find (sf::object_kind_t::user_spot, room_id, sf::object_state_t::ready)
          .has_value ();
    }));
}

TEST_F (RelocationPublishReceive, TargetPublicationSectionFour)
{
    ASSERT_TRUE (restore (room_object (), {}));
    const auto &prepare = requests.front ();
    {
        std::lock_guard lock (authority->mutex);
        const auto owner = authority->participant_identities.front ().owner;
        auto committed = owner;
        ++committed.authority_owner_generation;
        committed.node_id = zlink::routing_id_t::from (to.node_routing_id).to_string ();
        authority->rows[m6c_test::authority_key (owner.kind, owner.key)] = {
          .source = owner,
          .target = committed,
          .relocation_reference =
            sf::authority_relocation_payload_codec_t::make_restore_identity_reference (
              prepare.relocation.high, prepare.relocation.low, prepare.target_attempt_generation),
          .checksum_crc32c = prepare.payload_checksum_crc32c,
          .target_owner = {"target-owner", target_lease}};
    }
    auto next = request_restore (room_object (), {});
    ASSERT_TRUE (pump_until ([&] { return next.await_ready (); }));
    EXPECT_TRUE (
      target->objects ().find (sf::object_kind_t::user_spot, room_id, sf::object_state_t::ready));
    EXPECT_EQ (commit_attempts (), 0);
}

TEST_F (RelocationPublishReceive, TargetDeadlineSectionFour)
{
    ASSERT_TRUE (restore (room_object (), {}));
    const auto original = relocation;
    auto expired = request_restore (room_object (), {}, 1, false, false, 1);
    ASSERT_TRUE (pump_until ([&] { return expired.await_ready (); }));
    EXPECT_TRUE (expired.result ().value ().failed);
    EXPECT_TRUE (target_holds (room_object ()));
    relocation = original;
    cut_over ({});
    EXPECT_TRUE (pump_until ([&] { return commit_attempts () == 1; }));
}

TEST_F (RelocationPublishReceive, TargetTerminalSectionFour)
{
    ASSERT_TRUE (restore (room_object (), {}));
    host::public_host_runtime_test_access_t::advance_target_generation (*target, relocation);
    observe (relocation.low, sf::relocation_authority_t::source_preserved);
    EXPECT_FALSE (restore (room_object (), {}));
    try {
        failures->rethrow_if_failed ();
        FAIL () << "Target diagnostic was not recorded";
    }
    catch (const fw::framework_exception_t &error) {
        const std::string diagnostic = error.what ();
        EXPECT_NE (diagnostic.find (room_id), std::string::npos);
        EXPECT_NE (diagnostic.find ("1/1/1"), std::string::npos);
        EXPECT_NE (diagnostic.find ("1/2/1"), std::string::npos);
    }
}

TEST_F (RelocationPublishReceive, TargetShutdownSectionFour)
{
    ASSERT_TRUE (restore (room_object (), {}));
    auto started = std::make_shared<std::atomic<bool>> (false);
    auto release = std::make_shared<fw::task_completion_source_t<void>> ();
    target->objects ().configure_relocation_materialization (
      [] (const auto &, const auto &, const auto &, auto) -> fw::task_t<bool> { co_return true; },
      [] (const auto &, const auto &, const auto &) { return false; },
      [started, release] (const auto &) {
          started->store (true);
          return release->task ();
      });
    const auto baseline = inventories ();
    auto waiting = request_restore (room_object (), {});
    ASSERT_TRUE (pump_until ([&] { return inventories () > baseline; }));
    auto closing = target->seal_relocation_targets ();
    const auto during = pump_until ([&] { return started->load () && waiting.await_ready (); });
    EXPECT_FALSE (closing.await_ready ());
    EXPECT_EQ (inventories (), baseline + 1);
    release->complete (fw::result_t<void>::success ());
    EXPECT_TRUE (during);
    ASSERT_TRUE (pump_until ([&] { return closing.await_ready (); }));
    EXPECT_TRUE (closing.result ());
    EXPECT_FALSE (target_holds (room_object ()));
}

TEST_F (RelocationPublishReceive, ActorHandoverSectionNine)
{
    ASSERT_TRUE (restore (member_object (), {}));
    ASSERT_TRUE (restore (member_object (), {}, 2));
    EXPECT_EQ (authority->submissions.load (), 0);
    authority->rejected = 3;
    EXPECT_FALSE (restore (member_object (), {}, 3));
    ASSERT_TRUE (pump_until ([&] { return authority->submissions.load () != 0; }));
    EXPECT_EQ (authority->discarded.load (), 2u);
    EXPECT_EQ (authority->submissions.load (), 1);
}

TEST_F (RelocationPublishReceive, ActorTargetSectionTen)
{
    target->set_delay_owner (delays);
    ASSERT_TRUE (restore (member_object (), {}));
    authority->fail_submissions = true;
    auto closing = target->seal_relocation_targets ();
    ASSERT_TRUE (pump_until ([&] { return closing.await_ready (); }));
    EXPECT_TRUE (closing.result ());
    EXPECT_EQ (authority->submissions.load (), 2);
    try {
        failures->rethrow_if_failed ();
        FAIL () << "Target diagnostic was not recorded";
    }
    catch (const fw::framework_exception_t &error) {
        EXPECT_EQ (error.kind (), fw::framework_error_kind_t::data_lost);
    }
}

TEST_F (RelocationPublishReceive, TargetHostSectionFourteen)
{
    target->set_delay_owner (delays);
    ASSERT_TRUE (restore (member_object (), {}));
    authority->response =
      std::make_shared<fw::task_completion_source_t<sf::relocation_authority_t>> ();
    auto closing = target->seal_relocation_targets ();
    const auto submitted = pump_until ([&] { return authority->submissions.load () != 0; });
    EXPECT_TRUE (submitted);
    EXPECT_FALSE (target_holds (member_object ()));
    EXPECT_FALSE (closing.await_ready ());
    delays.request_stop ();
    EXPECT_TRUE (pump_until ([&] { return closing.await_ready (); }));
    authority->response->complete (
      fw::result_t<sf::relocation_authority_t>::success (sf::relocation_authority_t::unsettled));
    EXPECT_EQ (authority->submissions.load (), 1);
}

TEST_F (RelocationPublishReceive, TargetHandoverSectionNine)
{
    ASSERT_TRUE (restore (room_object (), {}));
    const auto first = relocation;
    const auto baseline = inventories ();
    auto second = request_restore (room_object (), {});
    auto third = request_restore (room_object (), {});
    ASSERT_TRUE (pump_until ([&] { return inventories () >= baseline + 2; }));
    auto started = std::make_shared<std::atomic<bool>> (false);
    auto release = std::make_shared<fw::task_completion_source_t<void>> ();
    target->objects ().configure_relocation_materialization (
      [] (const auto &, const auto &, const auto &, auto) -> fw::task_t<bool> { co_return true; },
      [] (const auto &, const auto &, const auto &) { return false; },
      [started, release] (const auto &) {
          started->store (true);
          return release->task ();
      });
    relocation = first;
    auto next = request_restore (room_object (), {}, 2);
    const bool entered = pump_until ([&] { return started->load (); });
    EXPECT_FALSE (second.await_ready ());
    EXPECT_FALSE (third.await_ready ());
    EXPECT_FALSE (next.await_ready ());
    release->complete (fw::result_t<void>::success ());
    ASSERT_TRUE (entered);
    ASSERT_TRUE (pump_until ([&] { return next.await_ready (); }));
    EXPECT_TRUE (next.result ().value ().ready);
    EXPECT_FALSE (second.await_ready ());
    EXPECT_FALSE (third.await_ready ());
    observe (first.low, sf::relocation_authority_t::source_preserved);
    ASSERT_TRUE (pump_until ([&] { return second.await_ready () || third.await_ready (); }));
    EXPECT_NE (second.await_ready (), third.await_ready ());
    observe (first.low + 1, sf::relocation_authority_t::source_preserved);
    observe (first.low + 2, sf::relocation_authority_t::source_preserved);
    ASSERT_TRUE (pump_until ([&] { return second.await_ready () && third.await_ready (); }));
    EXPECT_TRUE (second.result ().value ().ready);
    EXPECT_TRUE (third.result ().value ().ready);
}

TEST_F (RelocationPublishReceive, CutoverValidatesEachBoundaryField)
{
    for (const bool count : {true, false}) {
        ASSERT_TRUE (restore (room_object (), {}));
        auto control = relay ({publish (1)});
        if (count)
            ++control.boundary_record_count;
        else
            control.boundary_checksum_crc32c ^= 1;
        send (control);
        send (control);
        ASSERT_TRUE (pump_until ([this] { return !target_holds (room_object ()); }));
        EXPECT_EQ (commit_attempts (), 0);
        fw::test::acknowledge_delivery (std::chrono::steady_clock::now () + wait_budget);
        std::lock_guard lock (errors->mutex);
        EXPECT_EQ (errors->events.size (), count ? 1u : 2u);
        if (!errors->events.empty ())
            EXPECT_TRUE (
              std::ranges::any_of (errors->events.back ().fields, [count] (const auto &field) {
                  return field.key == "reason" && field.value == (count ? "count" : "crc32c");
              }));
    }
}

TEST_F (RelocationPublishReceive, HostRelocationSectionSevenReceive)
{
    ASSERT_TRUE (restore (room_object (), {}));
    auto started = std::make_shared<std::atomic<bool>> (false);
    auto release = std::make_shared<fw::task_completion_source_t<void>> ();
    target->objects ().configure_relocation_materialization (
      [] (const auto &, const auto &, const auto &, auto) -> fw::task_t<bool> { co_return true; },
      [] (const auto &, const auto &, const auto &) { return false; },
      [started, release] (const auto &) {
          started->store (true);
          return release->task ();
      });
    auto control = relay ({});
    ++control.boundary_record_count;
    send (control);
    ASSERT_TRUE (m6c_test::wait_until_bounded (
      [&] {
          (void) await_task (target->transport ().pump_one (std::chrono::steady_clock::now ()));
          return target->transport ().mailbox ().pending_messages (
                   mesh::service_mailbox_domain_t::infrastructure)
                 != 0;
      },
      wait_budget));

    std::atomic<bool> delivered{false};
    std::thread receiver ([&] {
        auto first = target->dispatch_ready (dispatch);
        const auto worker = std::this_thread::get_id ();
        const auto receive = [&] (const auto &, const auto &, auto parts, auto) {
            if (parts.size () == 1 && parts.front ().to_string () == "following")
                delivered = worker == std::this_thread::get_id () && !first.await_ready ();
        };
        (void) m6c_test::wait_until_bounded (
          [&] {
              (void) await_task (target->dispatch_ready (receive));
              return delivered.load () || first.await_ready ();
          },
          wait_budget);
        const auto result = first.result_for (wait_budget);
        EXPECT_TRUE (result && *result);
    });
    const bool discarding =
      m6c_test::wait_until_bounded ([&] { return started->load (); }, wait_budget);
    if (discarding)
        EXPECT_TRUE (await_task (source.send_to_node (
          to.node_routing_id, wire::application_payload_t::from_parts (
                                {zlink::message_t::from (std::string ("following"))}))));
    const bool progressed =
      discarding && m6c_test::wait_until_bounded ([&] { return delivered.load (); }, wait_budget);
    release->complete (fw::result_t<void>::success ());
    receiver.join ();
    EXPECT_TRUE (discarding);
    EXPECT_TRUE (progressed);
    EXPECT_FALSE (target_holds (room_object ()));
}

TEST_F (RelocationPublishReceive, CutoverOpensLocalMatchingBehindTheBoundary)
{
    set_store_available (false);
    ASSERT_TRUE (restore (room_object (), {message (1)}));
    ASSERT_NO_FATAL_FAILURE (subscribe ());
    publish_local (0, 0);
    (void) relay ({publish (2)});
    const auto control = relay ({publish (2), message (3)});
    send (control);
    send (control);
    ASSERT_TRUE (pump_until ([this] { return commit_attempts () >= 1; }));
    publish_local (4, 1);
    EXPECT_TRUE (room->executed ().empty ());
    set_store_available (true);
    ASSERT_TRUE (pump_until ([this] { return room->executed ().size () >= 4; }));
    state->drain_serial ();
    EXPECT_EQ (room->executed (), (std::vector<int>{1, 2, 3, 4}));
    EXPECT_EQ (room->publishes, (std::vector<std::string>{"border/entered/2", "border/entered/4"}));
}

TEST_F (RelocationPublishReceive, RunsOnceInAcceptedOrderAfterTheCommit)
{
    set_store_available (false);
    ASSERT_TRUE (restore (room_object (), {message (1), publish (2), message (3),
                                           publish (4, unhandled_topic), message (5)}));
    EXPECT_TRUE (room->executed ().empty ()) << "saved work must wait for the commit";
    cut_over ({publish (6), message (7)});
    ASSERT_TRUE (pump_until ([this] { return commit_attempts () >= 2; }));
    EXPECT_TRUE (room->executed ().empty ()) << "an unconfirmed commit must not open the Spot";

    set_store_available (true);
    ASSERT_TRUE (pump_until ([this] {
        const auto items = room->executed ();
        return !items.empty () && items.back () == 7;
    }));
    // The Spot runs its work in order, so a second execution of an earlier item precedes the last.
    state->drain_serial ();
    // Item 4 has no matching handler and must not stop the work behind it.
    EXPECT_EQ (room->executed (), (std::vector<int>{1, 2, 3, 5, 6, 7}));
    EXPECT_EQ (room->publishes, (std::vector<std::string>{"border/entered/2", "border/entered/6"}));
}

TEST_F (RelocationPublishReceive, IsDiscardedWhenTheSourceKeepsTheSpot)
{
    set_store_available (false);
    ASSERT_TRUE (restore (room_object (), {publish (1), message (2)}));
    ASSERT_NO_FATAL_FAILURE (subscribe ());
    cut_over ({publish (3)});
    ASSERT_TRUE (pump_until ([this] { return commit_attempts () >= 1; }));
    publish_local (4, 1);
    {
        std::lock_guard lock (authority->mutex);
        authority->source_preserved = true;
    }
    ASSERT_TRUE (pump_until ([this] { return !target_holds (room_object ()); }))
      << "the target must discard the Spot that its source keeps";
    publish_local (5, 0);
    state->drain_serial ();
    EXPECT_TRUE (room->executed ().empty ()) << "discarded work must not run";
}

TEST_F (RelocationPublishReceive, ActorParticipantCannotCarryItInTheSavedWork)
{
    EXPECT_FALSE (restore (member_object (), {publish (1)}));
    EXPECT_FALSE (target_holds (member_object ()));
    EXPECT_TRUE (restore (member_object (), {member_message ()}))
      << "the same Actor must be restored with its own work";
}

TEST_F (RelocationPublishReceive, ActorParticipantCannotCarryItBeforeTheCutover)
{
    ASSERT_TRUE (restore (member_object (), {}));
    ASSERT_TRUE (target_holds (member_object ()));
    cut_over ({publish (1)});
    EXPECT_TRUE (pump_until ([this] { return !target_holds (member_object ()); }))
      << "a cutover that declares a refused record must discard the target";
    EXPECT_EQ (commit_attempts (), 0);
}
} // namespace
