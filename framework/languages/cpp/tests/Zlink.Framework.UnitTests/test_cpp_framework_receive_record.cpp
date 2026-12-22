/* SPDX-License-Identifier: Elastic-2.0 */
#include "mailbox_claim_fixture.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/mesh/receive_path_probe.hpp"
#include "runtime/protocol/instance_spot_service_record.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "../support/native_call_counter.hpp"
#include "../support/allocation_counter.hpp"

#include "service_wire_validator.generated.hpp"

#include <gtest/gtest.h>
#include <zlink.hpp>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstdio>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#include <future>
#include <optional>
#include <string_view>
#include <thread>
#include <type_traits>

namespace wire_pb = ::zlink::framework::service::v1;

namespace mesh = zlink::framework::runtime::mesh;
namespace wire = zlink::framework::runtime::protocol;
namespace backend = zlink::framework::detail::backend;
using namespace std::chrono_literals;

namespace zlink::framework::runtime::mesh
{
struct raw_mesh_node_owner_test_access_t
{
    static auto lease (raw_mesh_node_owner_t &node) { return node.lease_receive_port (); }
};
}

namespace
{
struct native_original_t
{
    const void *body = nullptr;
    std::size_t size = 0;
    std::optional<zlink::routing_id_t> rid;
    std::optional<zlink::reply_token_t> token;
    std::uint64_t generation = 0;
};
struct observation_t
{
    mesh::raw_mesh_node_owner_t *node;
    std::array<native_original_t, 3> originals;
    std::size_t records = 0;
    std::size_t body_copies = 0;
    std::string_view fault;
};
// Counts metadata detached from the original at the reply entry boundary. The
// serializer and binding submit run after that boundary and keep their own costs.
struct reply_entry_counts_t
{
    const mesh::service_mailbox_record_t *original;
    std::size_t entries = 0;
    std::size_t allocations = 0;
    std::size_t rid_copies = 0;
    std::size_t token_copies = 0;
};
thread_local reply_entry_counts_t *reply_watch = nullptr;

thread_local observation_t *body_watch = nullptr;
}

namespace
{
bool exclude_native_body (const void *data, std::size_t size) noexcept
{
    if (body_watch)
        for (std::size_t index = 0; index < body_watch->records; ++index)
            if (data == body_watch->originals[index].body
                && size == body_watch->originals[index].size)
                return false;
    return true;
}

void observe_body_copy (const zlink::message_t &message)
{
    if (body_watch)
        for (std::size_t index = 0; index < body_watch->records; ++index)
            if (message.data () == body_watch->originals[index].body
                && message.size () == body_watch->originals[index].size) {
                ++body_watch->body_copies;
                break;
            }
}
}

// Observe public binding body materialization, including a discarded extra clone.
// Native message handle copies share the body and are not charged here.
extern "C" std::vector<std::uint8_t>
__real__ZNK5zlink9message_t8to_bytesEv (const zlink::message_t *message);
extern "C" std::vector<std::uint8_t>
__wrap__ZNK5zlink9message_t8to_bytesEv (const zlink::message_t *message)
{
    observe_body_copy (*message);
    return __real__ZNK5zlink9message_t8to_bytesEv (message);
}
extern "C" zlink::message_t __real__ZNK5zlink9message_t5cloneEv (const zlink::message_t *message);
extern "C" zlink::message_t __wrap__ZNK5zlink9message_t5cloneEv (const zlink::message_t *message)
{
    observe_body_copy (*message);
    return __real__ZNK5zlink9message_t5cloneEv (message);
}

extern "C" bool
__real__ZN5zlink9framework7runtime4mesh21raw_mesh_node_owner_t5replyENS2_28service_mailbox_reply_view_tERKNS1_8protocol21application_payload_tE (
  mesh::raw_mesh_node_owner_t *node,
  mesh::service_mailbox_reply_view_t request,
  const wire::application_payload_t &payload);
extern "C" bool
__wrap__ZN5zlink9framework7runtime4mesh21raw_mesh_node_owner_t5replyENS2_28service_mailbox_reply_view_tERKNS1_8protocol21application_payload_tE (
  mesh::raw_mesh_node_owner_t *node,
  mesh::service_mailbox_reply_view_t request,
  const wire::application_payload_t &payload)
{
    if (reply_watch) {
        ++reply_watch->entries;
        reply_watch->allocations = zlink::framework::tests::tracked_allocation_count;
        reply_watch->rid_copies += std::addressof (request.source_rid ())
                                   != std::addressof (*reply_watch->original->routing_id ());
        reply_watch->token_copies += std::addressof (request.reply_token ())
                                     != std::addressof (reply_watch->original->reply_token ());
    }
    return __real__ZN5zlink9framework7runtime4mesh21raw_mesh_node_owner_t5replyENS2_28service_mailbox_reply_view_tERKNS1_8protocol21application_payload_tE (
      node, request, payload);
}

namespace
{
std::vector<std::uint8_t> record_bytes (std::span<const std::uint8_t> head,
                                        std::span<const std::uint8_t> payload)
{
    return wire::encode_record (wire::record_kind_t::service, std::as_bytes (head),
                                std::as_bytes (payload))
      .to_bytes ();
}

std::string_view fault ()
{
    const auto value = std::getenv ("ZLINK_RECEIVE_RECORD_NEGATIVE");
    return value ? std::string_view (value) : std::string_view{};
}

class probe_scope_t
{
  public:
    explicit probe_scope_t (observation_t &observation) : _probe{.context = &observation}
    {
        _probe.received = [] (void *context, mesh::service_mailbox_record_t &record,
                              std::span<const std::byte> wire_payload) {
            auto &observation = *static_cast<observation_t *> (context);
            if (observation.records >= observation.originals.size ()
                || record.parts ().size () != 2)
                return;
            const auto &body = record.parts ().back ();
            observation.originals[observation.records++] = {
              wire_payload.data (), wire_payload.size (), record.routing_id (),
              record.reply_token (), record.route_generation ()};
            if (observation.records != 1)
                return;
            if (observation.fault == "copy") {
                const auto extra = body.copy ();
                EXPECT_EQ (extra.size (), body.size ());
            } else if (observation.fault == "clone") {
                const auto extra = body.clone ();
                EXPECT_EQ (extra.size (), body.size ());
            } else if (observation.fault == "classification") {
                (void) record.service_header ();
                record.replace_parts (record.take_parts ());
            } else if (observation.fault == "lease") {
                (void) mesh::raw_mesh_node_owner_test_access_t::lease (*observation.node);
            }
        };
        body_watch = &observation;
        mesh::receive_path_probe = &_probe;
    }
    ~probe_scope_t () { stop (); }
    void stop ()
    {
        mesh::receive_path_probe = nullptr;
        body_watch = nullptr;
    }
    const mesh::receive_path_probe_t &counts () const { return _probe; }

  private:
    mesh::receive_path_probe_t _probe;
};

mesh::raw_mesh_node_options_t options (std::string_view name, std::uint64_t generation)
{
    mesh::raw_mesh_node_options_t result;
    result.runtime_failures =
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
    result.descriptor = {.mesh_name = "receive-record",
                         .node_routing_id = {name.begin (), name.end ()},
                         .lifecycle_generation = generation,
                         .descriptor_revision = 1,
                         .advertised_endpoint = "inproc://" + std::string (name)};
    return result;
}

class ReceiveRecord : public testing::Test
{
  protected:
    zlink::framework::completion_owner_t completion_owner;
    std::shared_ptr<zlink::context_t> context = std::make_shared<zlink::context_t> ();
    mesh::raw_mesh_node_owner_t source{options ("receive-source", 101), context};
    mesh::raw_mesh_node_owner_t target{options ("receive-target", 201), context};
    std::atomic_size_t completed = 0;
    std::atomic_size_t failed = 0;

    static auto now () { return mesh::service_liveness_registry_t::clock_t::now (); }
    void progress (mesh::raw_mesh_node_owner_t &node)
    {
        (void) node.observe_routes ();
        (void) node.pump_one (now ()).result ().value ();
    }
    void SetUp () override
    {
        source.start ();
        target.start ();
        ASSERT_TRUE (
          source.connect_peer (target.endpoint (), target.topology ().local_descriptor ()));
        const auto deadline = now () + 3s;
        const auto admitted = [&] {
            const auto first =
              source.topology ().peer (target.startup_descriptor ().node_routing_id);
            const auto second =
              target.topology ().peer (source.startup_descriptor ().node_routing_id);
            return first && first->ready && second && second->ready;
        };
        while (!admitted () && now () < deadline) {
            progress (source);
            progress (target);
        }
        ASSERT_TRUE (admitted ());
        // Complete the existing handshake before observing application ingress.
        for (int index = 0; index != 4; ++index) {
            progress (source);
            progress (target);
        }
    }
    void TearDown () override
    {
        target.close ();
        source.close ();
    }
    wire::application_payload_t payload ()
    {
        return {"receive.probe", "application/octet-stream", std::vector<std::uint8_t> (4096, 42)};
    }
    void request ()
    {
        auto caller = source.request_to_node (
          target.startup_descriptor ().node_routing_id, payload (), 3s,
          [this] (auto terminal, auto) {
              if (terminal
                  == zlink::framework::runtime::foundation::operation_terminal_t::completed)
                  completed.fetch_add (1, std::memory_order_relaxed);
              else
                  failed.fetch_add (1, std::memory_order_relaxed);
          });
        ASSERT_TRUE (caller.result ().value ());
        // The caller's wrapper is destroyed while its original is still queued.
    }
    auto take ()
    {
        auto claim = zlink::framework::test::claim_mailbox (
          target.mailbox (), mesh::service_mailbox_domain_t::application, 1, 65536);
        if (!claim)
            throw std::runtime_error ("receive fixture has no queued record");
        return claim;
    }
};

TEST_F (ReceiveRecord, CountsAndOriginalTokenAcrossOneRotation)
{
    for (int index = 0; index != 3; ++index)
        request ();
    observation_t observation{.node = &target, .fault = fault ()};
    probe_scope_t probe (observation);
    zlink::framework::tests::native_call_scope_t native (exclude_native_body);
    {
        const auto turn = target.begin_receive_turn ();
        for (int index = 0; index != 3; ++index)
            ASSERT_EQ (target.receive_next (turn, now ()),
                       mesh::raw_mesh_pump_result_t::application);
        EXPECT_EQ (target.receive_next (turn, now ()), mesh::raw_mesh_pump_result_t::no_data);
    }
    ASSERT_EQ (observation.records, 3u);
    std::array<std::optional<mesh::service_mailbox_record_t>, 3> owned_records;
    for (std::size_t index = 0; index != 3; ++index) {
        auto claim = take ();
        ASSERT_EQ (claim->claimed_messages, 1u);
        owned_records[index].emplace (std::move (claim.originals.front ()));
        auto &record = owned_records[index];
        ASSERT_TRUE (record);
        const auto &original = observation.originals[index];
        ASSERT_EQ (record->parts ().size (), 2u);
        EXPECT_EQ (record->parts ().back ().data (), original.body);
        EXPECT_EQ (record->parts ().back ().size (), original.size);
        EXPECT_EQ (record->routing_id (), original.rid);
        EXPECT_EQ (record->route_generation (), original.generation);
        EXPECT_EQ (record->reply_token (), observation.fault == "token" && index == 0
                                             ? observation.originals[1].token
                                             : original.token);
        EXPECT_EQ (record->service_header ().kind, wire::service_command_t::kNodeRequest);
        EXPECT_EQ (record->application_kind (),
                   zlink::framework::runtime::host::record_kind_t::node_request);
        EXPECT_EQ (record->owner, "node");
        EXPECT_TRUE (target.reply (*record, payload ()));
        EXPECT_TRUE (target.mailbox ().release (*claim));
    }
    EXPECT_NE (observation.originals[0].token, observation.originals[1].token);
    EXPECT_EQ (observation.body_copies, 0u);
    EXPECT_EQ (native[6], 0u);
    EXPECT_EQ (probe.counts ().classifications, 3u);
    EXPECT_EQ (probe.counts ().port_leases, 1u);
    std::printf ("receive records=%zu body_copies=%zu native_body_copies=%zu classifications=%zu "
                 "port_leases=%zu fault=%.*s\n",
                 observation.records, observation.body_copies, native[6],
                 probe.counts ().classifications, probe.counts ().port_leases,
                 static_cast<int> (observation.fault.size ()),
                 observation.fault.empty () ? "" : observation.fault.data ());
    probe.stop ();
    const auto deadline = now () + 3s;
    while (completed.load (std::memory_order_relaxed) != 3 && now () < deadline)
        progress (source);
    EXPECT_EQ (completed.load (std::memory_order_relaxed), 3u);
    EXPECT_EQ (failed.load (std::memory_order_relaxed), 0u);
}

TEST_F (ReceiveRecord, CallerWrapperDestructionKeepsQueuedNativeStorage)
{
    request ();
    const auto turn = target.begin_receive_turn ();
    const void *original_body = nullptr;
    std::optional<zlink::reply_token_t> original_token;
    {
        zlink::received_t caller_wrapper;
        ASSERT_TRUE (
          turn.port->receive_if_ready (caller_wrapper, zlink::poll_event_flag_t::pollin));
        const auto view =
          wire::decode_record (caller_wrapper.parts (), wire::record_kind_t::service);
        original_body = view.payload.data ();
        original_token = caller_wrapper.reply_token ();
        wire::retain_record_fields (caller_wrapper.parts (), view, true);
        auto record = mesh::service_mailbox_record_t::from_received (
          "node", mesh::service_mailbox_domain_t::application, std::move (caller_wrapper));
        wire::route_mesh_ingress_t ingress;
        wire::read_route_mesh_ingress (wire::message_bytes (record.parts ().front ()),
                                       record.parts ().back ().size (),
                                       record.reply_token ().has_value (), ingress);
        ASSERT_TRUE (ingress.reply);
        ASSERT_EQ (ingress.reply->first, wire::service_command_t::kNodeRequest);
        record.correlation = ingress.reply->second;
        record.classify ({ingress.record.command_case (), 0});
        ASSERT_TRUE (target.mailbox ().try_enqueue (std::move (record)));
    }
    auto claim = take ();
    if (fault () == "drop")
        claim.originals.front ().replace_parts ({});
    auto record =
      std::optional<mesh::service_mailbox_record_t> (std::move (claim.originals.front ()));
    ASSERT_TRUE (record);
    ASSERT_EQ (record->parts ().size (), 2u);
    EXPECT_EQ (record->parts ().back ().data (), original_body);
    EXPECT_EQ (record->reply_token (), original_token);
    EXPECT_TRUE (target.reply (*record, payload ()));
    (void) target.mailbox ().release (*claim);
}

TEST_F (ReceiveRecord, ImmediateReplyBorrowsMetadataWithoutEntryAllocationsOrCopies)
{
    static_assert (!std::is_convertible_v<const mesh::service_mailbox_record_t &,
                                          mesh::service_mailbox_reply_target_t>);
    static_assert (std::is_trivially_copy_constructible_v<mesh::service_mailbox_reply_view_t>);
    static_assert (
      std::is_same_v<decltype (std::declval<mesh::service_mailbox_reply_view_t> ().source_rid ()),
                     const zlink::routing_id_t &>);
    request ();
    const auto turn = target.begin_receive_turn ();
    ASSERT_EQ (target.receive_next (turn, now ()), mesh::raw_mesh_pump_result_t::application);
    auto claim = take ();
    auto record =
      std::optional<mesh::service_mailbox_record_t> (std::move (claim.originals.front ()));
    ASSERT_TRUE (record);
    ASSERT_TRUE (record->routing_id ());
    ASSERT_TRUE (record->reply_token ());
    ASSERT_FALSE (record->source_routing_id.empty ());
    const auto reply_payload = payload ();
    const auto negative = fault () == "immediate-reply";
    reply_entry_counts_t counts{.original = std::addressof (*record)};
    const auto previous = std::exchange (reply_watch, &counts);
    const auto restore = [previous] (void *) { reply_watch = previous; };
    std::unique_ptr<void, decltype (restore)> scope (&counts, restore);
    bool sent = false;
    (void) zlink::framework::tests::count_allocations ([&] {
        if (negative) {
            // Reintroduce the former owning conversion, including logical identity.
            const mesh::service_mailbox_reply_target_t copied (*record);
            sent = target.reply (copied, reply_payload);
        } else {
            sent = target.reply (*record, reply_payload);
        }
    });
    scope.reset ();
    EXPECT_TRUE (sent);
    EXPECT_EQ (counts.entries, 1u);
    EXPECT_EQ (counts.allocations, 0u);
    EXPECT_EQ (counts.rid_copies, 0u);
    EXPECT_EQ (counts.token_copies, 0u);
    std::printf ("reply_entry allocations=%zu rid_copies=%zu token_copies=%zu negative=%d\n",
                 counts.allocations, counts.rid_copies, counts.token_copies, negative);
    (void) target.mailbox ().release (*claim);
    const auto deadline = now () + 3s;
    while (completed.load (std::memory_order_relaxed) != 1 && now () < deadline)
        progress (source);
    EXPECT_EQ (completed.load (std::memory_order_relaxed), 1u);
    EXPECT_EQ (failed.load (std::memory_order_relaxed), 0u);
}

TEST_F (ReceiveRecord, ReplySourceRetainsOnlyTargetWithoutPartCopies)
{
    request ();
    const auto turn = target.begin_receive_turn ();
    ASSERT_EQ (target.receive_next (turn, now ()), mesh::raw_mesh_pump_result_t::application);
    auto claim = take ();
    auto record =
      std::optional<mesh::service_mailbox_record_t> (std::move (claim.originals.front ()));
    ASSERT_TRUE (record);
    ASSERT_EQ (record->parts ().size (), 2u);
    ASSERT_FALSE (record->source_routing_id.empty ());
    const auto rid = record->routing_id ();
    const auto token = record->reply_token ();
    const auto generation = record->route_generation ();
    const auto correlation = record->correlation;
    std::shared_ptr<const mesh::service_mailbox_reply_target_t> reply_source;
    std::size_t allocations = 0;
    std::size_t copies = 0;
    {
        zlink::framework::tests::native_call_scope_t native;
        allocations = zlink::framework::tests::count_allocations ([&] {
            if (fault () == "reply-source") {
                // Reproduce the discarded payload copy from the former reply_source.
                auto copied_parts = record->parts ();
                copied_parts.clear ();
            }
            reply_source = record->reply_source ();
        });
        copies = native[3];
    }
    EXPECT_EQ (allocations, 2u);
    EXPECT_EQ (copies, 0u);
    ASSERT_TRUE (reply_source);
    EXPECT_EQ (reply_source->source_routing_id, record->source_routing_id);
    EXPECT_NE (reply_source->source_routing_id.data (), record->source_routing_id.data ());
    EXPECT_EQ (reply_source->routing_id (), rid);
    EXPECT_EQ (reply_source->reply_token (), token);
    EXPECT_EQ (reply_source->route_generation (), generation);
    EXPECT_EQ (reply_source->correlation, correlation);
    EXPECT_EQ (record->parts ().size (), 2u);
    record.reset ();
    (void) target.mailbox ().release (*claim);
    EXPECT_TRUE (target.reply (*reply_source, payload ()));
    const auto deadline = now () + 3s;
    while (completed.load (std::memory_order_relaxed) != 1 && now () < deadline)
        progress (source);
    EXPECT_EQ (completed.load (std::memory_order_relaxed), 1u);
    EXPECT_EQ (failed.load (std::memory_order_relaxed), 0u);
}

TEST_F (ReceiveRecord, EmptyLogicalSourceKeepsNativeContextButRejectsReplies)
{
    request ();
    const auto turn = target.begin_receive_turn ();
    ASSERT_EQ (target.receive_next (turn, now ()), mesh::raw_mesh_pump_result_t::application);
    auto claim = take ();
    auto record =
      std::optional<mesh::service_mailbox_record_t> (std::move (claim.originals.front ()));
    ASSERT_TRUE (record);
    ASSERT_TRUE (record->routing_id ());
    ASSERT_TRUE (record->reply_token ());
    record->source_routing_id.clear ();
    const auto retained = record->reply_source ();
    const wire::user_spot_close_reply_t close_reply{{*record->correlation,
                                                     wire::pb::REQUEST_TERMINAL_RESULT_OK,
                                                     wire::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                                                    false};
    const auto reply_payload = payload ();
    const auto check = [&] (mesh::service_mailbox_reply_view_t request) {
        EXPECT_FALSE (target.reply (request, reply_payload));
        EXPECT_FALSE (target.reply_relocation_failed (request, wire::relocation_failed_t{}));
        EXPECT_FALSE (target.prepare_relocation_ready_reply (request, wire::relocation_ready_t{})
                        .result ()
                        .value ());
        EXPECT_THROW (target.reply_failure (request, wire::pb::REQUEST_TERMINAL_RESULT_REJECTED,
                                            wire::pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED),
                      std::invalid_argument);
        EXPECT_THROW (target.reply_user_spot_close (request, close_reply), std::invalid_argument);
        EXPECT_FALSE (target.reply_actor_join (
          request, wire::actor_join_result_t::rejected, std::nullopt, 0, 0,
          wire_pb::REQUEST_TERMINAL_RESULT_UNSPECIFIED, wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED));
    };
    check (*record);
    check (*retained);
    record->source_routing_id = source.startup_descriptor ().node_routing_id;
    EXPECT_TRUE (target.reply (*record, reply_payload));
    (void) target.mailbox ().release (*claim);
    const auto deadline = now () + 3s;
    while (completed.load (std::memory_order_relaxed) != 1 && now () < deadline)
        progress (source);
    EXPECT_EQ (completed.load (std::memory_order_relaxed), 1u);
    EXPECT_EQ (failed.load (std::memory_order_relaxed), 0u);
}

TEST_F (ReceiveRecord, LocalReplyDecisionsUseLogicalIdentityDespiteDifferentNativeRouting)
{
    request ();
    const auto turn = target.begin_receive_turn ();
    ASSERT_EQ (target.receive_next (turn, now ()), mesh::raw_mesh_pump_result_t::application);
    auto claim = take ();
    auto record =
      std::optional<mesh::service_mailbox_record_t> (std::move (claim.originals.front ()));
    ASSERT_TRUE (record);
    ASSERT_TRUE (record->routing_id ());
    const auto correlation = record->correlation;
    record->source_routing_id = target.startup_descriptor ().node_routing_id;
    ASSERT_NE (record->routing_id ()->to_bytes (), record->source_routing_id);
    for (int kind = 0; kind != 5; ++kind) {
        for (int retained = 0; retained != 2; ++retained) {
            const auto operation =
              target.register_local_operation_async (now () + 3s, [] (auto, auto) {})
                .result ()
                .value ();
            ASSERT_TRUE (operation);
            record->correlation = operation->low;
            const auto source = retained ? record->reply_source () : nullptr;
            const auto request = source ? mesh::service_mailbox_reply_view_t (*source)
                                        : mesh::service_mailbox_reply_view_t (*record);
            const wire::reply_header_t header{operation->low, wire::pb::REQUEST_TERMINAL_RESULT_OK,
                                              wire::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
            // Failed create replies encode only the header, so no object fields apply.
            const wire::reply_header_t rejected_header{
              operation->low, wire::pb::REQUEST_TERMINAL_RESULT_REJECTED,
              wire::pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED};
            if (kind == 0) {
                EXPECT_TRUE (
                  target.reply_failure (request, wire::pb::REQUEST_TERMINAL_RESULT_REJECTED,
                                        wire::pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED));
            } else if (kind == 1) {
                EXPECT_TRUE (target.reply_user_spot_close (
                  request, wire::user_spot_close_reply_t{header, false}));
            } else if (kind == 2) {
                EXPECT_TRUE (target.reply_user_spot_create (
                  request, wire::user_spot_create_reply_t{
                             rejected_header, wire::pb::USER_SPOT_CREATE_RESULT_REJECTED, {}, 0}));
            } else if (kind == 3) {
                EXPECT_TRUE (target.reply_actor_create (
                  request, wire::actor_create_reply_t{
                             rejected_header, wire::actor_create_result_t::rejected, {}, {}, 0}));
            } else {
                EXPECT_TRUE (target.reply_instance_spot_activation (
                  request, wire::pb::REQUEST_TERMINAL_RESULT_REJECTED,
                  wire::pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED));
            }
            EXPECT_FALSE (target.operation_pending (*operation));
            (void) target.unregister_local_operation (*operation);
        }
    }
    record->correlation = correlation;
    record->source_routing_id = source.startup_descriptor ().node_routing_id;
    EXPECT_TRUE (target.reply (*record, payload ()));
    (void) target.mailbox ().release (*claim);
    const auto deadline = now () + 3s;
    while (completed.load (std::memory_order_relaxed) != 1 && now () < deadline)
        progress (source);
    EXPECT_EQ (completed.load (std::memory_order_relaxed), 1u);
    EXPECT_EQ (failed.load (std::memory_order_relaxed), 0u);
}

TEST_F (ReceiveRecord, RetainedLocalReplyDoesNotRequireNativeContext)
{
    const auto operation =
      target.register_local_operation_async (now () + 3s, [] (auto, auto) {}).result ().value ();
    ASSERT_TRUE (operation);
    const auto record = mesh::service_mailbox_record_t::from_parts (
      "node", mesh::service_mailbox_domain_t::infrastructure, {},
      target.startup_descriptor ().node_routing_id, operation->low);
    const auto source = record.reply_source ();
    EXPECT_FALSE (source->routing_id ());
    EXPECT_FALSE (source->reply_token ());
    EXPECT_TRUE (target.reply_failure (*source, wire::pb::REQUEST_TERMINAL_RESULT_REJECTED,
                                       wire::pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED));
    EXPECT_FALSE (target.operation_pending (*operation));
    (void) target.unregister_local_operation (*operation);
}

TEST (ReceiveRecordClassification, WholePartsReplacementReclassifiesAndBodyEditsDoNot)
{
    mesh::receive_path_probe_t probe;
    const auto previous = std::exchange (mesh::receive_path_probe, &probe);
    const auto restore = [previous] (void *) { mesh::receive_path_probe = previous; };
    const std::unique_ptr<void, decltype (restore)> scope (&probe, restore);
    const wire::application_payload_t descriptor{"Probe", "application/json", {}};
    auto record = mesh::service_mailbox_record_t::from_parts (
      "node", mesh::service_mailbox_domain_t::application,
      {wire::encode_route_mesh_send (std::nullopt, descriptor, 4),
       zlink::message_t::from ("body")});
    static_assert (std::is_const_v<std::remove_reference_t<decltype (record.parts ())>>);
    EXPECT_EQ (record.service_header ().kind, wire::service_command_t::kNodeSend);
    EXPECT_EQ (record.application_kind (),
               zlink::framework::runtime::host::record_kind_t::node_send);
    record.body_parts ()[0] = zlink::message_t::from ("replacement body");
    EXPECT_EQ (record.service_header ().kind, wire::service_command_t::kNodeSend);
    EXPECT_EQ (probe.classifications, 1u);
    record.replace_parts ({wire::encode_route_mesh_send (std::nullopt, descriptor, 12, 17),
                           zlink::message_t::from ("request body")});
    EXPECT_EQ (record.service_header ().kind, wire::service_command_t::kNodeRequest);
    EXPECT_EQ (record.application_kind (),
               zlink::framework::runtime::host::record_kind_t::node_request);
    EXPECT_EQ (probe.classifications, 2u);
    record.replace_parts ({zlink::message_t::from (
      wire::encode_route_mesh_reply (wire::service_command_t::kNodeRequest,
                                     {17, wire::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                                      wire::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR}))});
    EXPECT_FALSE (record.classified_command ());
    // A free-standing mailbox record lacks the original request context.
    EXPECT_THROW ((void) record.service_header (), wire::service_wire_validation_error_t);
    const auto head = wire::message_bytes (record.parts ().front ());
    const auto terminal =
      wire::decode_route_mesh_reply (wire::service_command_t::kNodeRequest, 17, head, std::nullopt);
    EXPECT_EQ (terminal.terminal_result, wire::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR);
    EXPECT_FALSE (record.classified_command ());
    EXPECT_EQ (probe.classifications, 3u);
    record.replace_parts ({zlink::message_t::from (
      wire::encode_liveness (wire::service_command_t::kLivenessProbe, 17))});
    EXPECT_EQ (record.service_header ().kind, wire::service_command_t::kLivenessProbe);
    EXPECT_FALSE (record.application_kind ());
    EXPECT_EQ (probe.classifications, 4u);
    record.replace_parts ({zlink::message_t::from ("malformed prefix")});
    EXPECT_THROW ((void) record.service_header (), wire::service_wire_error_t);
    EXPECT_EQ (probe.classifications, 5u);
}

TEST_F (ReceiveRecord, ReplyCompletionUsesTheOriginalRequestContext)
{
    namespace foundation = zlink::framework::runtime::foundation;
    using completion_t =
      std::pair<foundation::operation_terminal_t, foundation::completion_payload_t>;
    std::promise<completion_t> promise;
    auto completion = promise.get_future ();
    ASSERT_TRUE (
      source
        .request_to_node (target.startup_descriptor ().node_routing_id, payload (), 3s,
                          foundation::completion_sink_t::with_reply (
                            [promise = std::move (promise)] (
                              auto terminal, foundation::completion_payload_t reply) mutable {
                                promise.set_value ({terminal, std::move (reply)});
                            }))
        .result ()
        .value ());
    const auto turn = target.begin_receive_turn ();
    ASSERT_EQ (target.receive_next (turn, now ()), mesh::raw_mesh_pump_result_t::application);
    auto claim = take ();
    const auto &request = claim.originals.front ();
    ASSERT_EQ (request.service_header ().kind, wire::service_command_t::kNodeRequest);
    ASSERT_TRUE (request.correlation);
    const auto correlation = *request.correlation;
    ASSERT_TRUE (target.reply_failure (request, wire::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                                       wire::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR));
    ASSERT_TRUE (target.mailbox ().release (*claim));

    const auto deadline = now () + 3s;
    while (completion.wait_for (0ms) != std::future_status::ready && now () < deadline)
        progress (source);
    ASSERT_EQ (completion.wait_for (0ms), std::future_status::ready);
    const auto [terminal, payload] = completion.get ();
    EXPECT_EQ (terminal, foundation::operation_terminal_t::transport_failed);
    EXPECT_EQ (payload.application (), nullptr);
    const auto *reply = payload.reply_status ();
    ASSERT_TRUE (reply);
    EXPECT_EQ (reply->correlation, correlation);
    EXPECT_EQ (reply->terminal_result, wire::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR);
    EXPECT_EQ (reply->failure_code, wire::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR);
}

TEST (ReceiveRecordClassification, BodyPartsWithoutPrefixAreEmpty)
{
    const wire::application_payload_t descriptor{"Probe", "application/json", {}};
    mesh::service_mailbox_record_t record;
    EXPECT_TRUE (record.body_parts ().empty ());
    record.replace_parts ({wire::encode_route_mesh_send (std::nullopt, descriptor, 4)});
    EXPECT_TRUE (record.body_parts ().empty ());
    record.replace_parts ({wire::encode_route_mesh_send (std::nullopt, descriptor, 4),
                           zlink::message_t::from ("body")});
    ASSERT_EQ (record.body_parts ().size (), 1u);
    auto moved = std::move (record);
    EXPECT_TRUE (record.body_parts ().empty ());
    ASSERT_EQ (moved.body_parts ().size (), 1u);
    auto parts = moved.take_parts ();
    EXPECT_TRUE (moved.body_parts ().empty ());
    moved.replace_parts (std::move (parts));
    ASSERT_EQ (moved.body_parts ().size (), 1u);
    moved.replace_parts ({});
    EXPECT_TRUE (moved.body_parts ().empty ());
}

TEST_F (ReceiveRecord, CloseDuringRotationKeepsLeaseAndRejectsLaterReply)
{
    request ();
    const auto turn = target.begin_receive_turn ();
    ASSERT_EQ (target.receive_next (turn, now ()), mesh::raw_mesh_pump_result_t::application);
    auto claim = take ();
    auto record =
      std::optional<mesh::service_mailbox_record_t> (std::move (claim.originals.front ()));
    ASSERT_TRUE (record);
    const auto token = record->reply_token ();
    const auto generation = record->route_generation ();
    std::promise<void> entered;
    auto entered_future = entered.get_future ();
    auto poll = std::async (std::launch::async, [port = turn.port, &entered] {
        entered.set_value ();
        return port->poll (2s);
    });
    entered_future.get ();
    std::jthread closer ([&] { target.close (); });
    closer.join ();
    ASSERT_EQ (poll.wait_for (2s), std::future_status::ready);
    EXPECT_NO_THROW ((void) poll.get ());
    EXPECT_EQ (target.receive_next (turn, now ()), mesh::raw_mesh_pump_result_t::no_data);
    EXPECT_EQ (record->reply_token (), token);
    EXPECT_EQ (record->route_generation (), generation);
    EXPECT_FALSE (target.reply (*record, payload ()));
    EXPECT_EQ (record->parts ().size (), 2u);
    (void) target.mailbox ().release (*claim);
}

TEST_F (ReceiveRecord, InstanceSpotFollowRejectsInvalidHopsAndReservedCommands)
{
    const auto remote = target.topology ().local_descriptor ();
    wire::instance_spot_activation_header_t original;
    original.source_node_routing_id = {'o', 'r', 'i', 'g', 'i', 'n'};
    original.source_node_generation = 17;
    const auto application = payload ();
    const auto body = wire::encode_service_payload_frame (application).to_bytes ();
    const auto head = wire::encode_instance_spot_follow_service_record (
      original, {"room", 7, remote.node_routing_id, remote.lifecycle_generation, 12, 5}, 1,
      std::nullopt, application.packet_name (), application.content_type (), body.size ());
    wire::service_wire::pb::ServiceRecord command;
    ASSERT_TRUE (wire::parse_service_record_head (head, command));
    const auto port = mesh::raw_mesh_node_owner_test_access_t::lease (source);
    const auto reject = [&] (std::vector<std::uint8_t> invalid) {
        ASSERT_TRUE (
          port->send (remote.node_routing_id, {record_bytes (invalid, body)}).result ().value ());
        const auto turn = target.begin_receive_turn ();
        EXPECT_EQ (target.receive_next (turn, now ()),
                   mesh::raw_mesh_pump_result_t::protocol_error);
    };
    const std::array<std::uint32_t, 2> invalid_hops{
      0, wire::service_wire::BOUNDS.messageFollowHopCount + 1};
    for (const auto hop : invalid_hops) {
        command.mutable_instance_spot_follow ()->set_message_follow_hop_count (hop);
        const auto invalid = command.SerializeAsString ();
        reject ({invalid.begin (), invalid.end ()});
    }
    reject ({0xc2, 0x03, 0x00}); // Field 56, length-delimited.
    reject ({0xfa, 0x0f, 0x00}); // Field 255, length-delimited.
    EXPECT_EQ (target.mailbox ().pending_messages (mesh::service_mailbox_domain_t::infrastructure),
               0u);
    EXPECT_EQ (target.mailbox ().pending_messages (mesh::service_mailbox_domain_t::application),
               0u);
    ASSERT_TRUE (
      port->send (remote.node_routing_id, {record_bytes (head, body)}).result ().value ());
    const auto turn = target.begin_receive_turn ();
    EXPECT_EQ (target.receive_next (turn, now ()), mesh::raw_mesh_pump_result_t::infrastructure);
    EXPECT_EQ (target.mailbox ().pending_messages (mesh::service_mailbox_domain_t::infrastructure),
               1u);
}

TEST_F (ReceiveRecord, MalformedPrefixTruncationAndPartCountsKeepProtocolError)
{
    const auto body = wire::encode_service_payload_frame (payload ()).to_bytes ();
    const auto good_header =
      wire::encode_route_mesh_send (std::nullopt, payload (), body.size (), 17).to_bytes ();
    const auto valid = record_bytes (good_header, body);
    const std::array<backend::raw_message_t, 5> bad{
      backend::raw_message_t{{3, 0, 0, 0, 0}}, backend::raw_message_t{{1, 0, 0, 0}},
      backend::raw_message_t{{1, 0xff, 0xff, 0xff, 0xff}},
      backend::raw_message_t{
        record_bytes (std::span (good_header).first (good_header.size () - 1), body)},
      backend::raw_message_t{valid, body}};
    const auto port = mesh::raw_mesh_node_owner_test_access_t::lease (source);
    std::vector<zlink::framework::task_t<backend::raw_request_completion_t>> pending;
    for (const auto &parts : bad) {
        pending.push_back (
          port->request (target.startup_descriptor ().node_routing_id,
                         fault () == "malformed" ? backend::raw_message_t{valid} : parts, 3s));
        const auto turn = target.begin_receive_turn ();
        EXPECT_EQ (target.receive_next (turn, now ()),
                   mesh::raw_mesh_pump_result_t::protocol_error);
        EXPECT_EQ (target.mailbox ().pending_messages (mesh::service_mailbox_domain_t::application),
                   0u);
    }
    // Each request ends at its own 3 s timeout, so this bound must be longer than that.
    const auto deadline = now () + 10s;
    while (std::ranges::any_of (pending, [] (auto &request) { return !request.await_ready (); })
           && now () < deadline)
        (void) port->poll (10ms);
    for (auto &request : pending) {
        ASSERT_TRUE (request.await_ready ());
        EXPECT_EQ (request.result ().value ().terminal, zlink::request_result_t::timed_out);
    }

    wire::pb::ServiceRecord malformed;
    ASSERT_TRUE (
      malformed.ParseFromArray (good_header.data (), static_cast<int> (good_header.size ())));
    // A valid envelope with a parseable request can still carry a protocol error terminal.
    auto invalid_descriptor = malformed;
    invalid_descriptor.mutable_node_request ()->clear_payload_descriptor ();
    const auto serialized = invalid_descriptor.SerializeAsString ();
    auto recoverable = port->request (
      target.startup_descriptor ().node_routing_id,
      {record_bytes (
        {reinterpret_cast<const std::uint8_t *> (serialized.data ()), serialized.size ()}, body)},
      3s);
    EXPECT_EQ (target.receive_next (target.begin_receive_turn (), now ()),
               mesh::raw_mesh_pump_result_t::protocol_error);
    const auto reply_deadline = now () + 3s;
    while (!recoverable.await_ready () && now () < reply_deadline)
        (void) port->poll (10ms);
    ASSERT_TRUE (recoverable.await_ready ());
    const auto &reply = recoverable.result ().value ();
    ASSERT_EQ (reply.terminal, zlink::request_result_t::ok);
    ASSERT_EQ (reply.parts.size (), 1u);
    const auto reply_view = wire::decode_record (reply.parts, wire::record_kind_t::service);
    EXPECT_TRUE (reply_view.payload.empty ());
    const auto terminal = wire::decode_route_mesh_reply (wire::service_command_t::kNodeRequest, 17,
                                                         wire::record_octets (reply_view.head), {});
    EXPECT_EQ (terminal.correlation, 17u);
    EXPECT_EQ (terminal.terminal_result,
               static_cast<std::uint32_t> (wire::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR));
    EXPECT_EQ (terminal.failure_code,
               static_cast<std::uint32_t> (wire::pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR));
    for (const auto invalid : {std::uint64_t{0}, std::uint64_t{1} << 63}) {
        malformed.mutable_node_request ()->set_correlation (invalid);
        const auto bytes = malformed.SerializeAsString ();
        auto invalid_request = port->request (
          target.startup_descriptor ().node_routing_id,
          {record_bytes ({reinterpret_cast<const std::uint8_t *> (bytes.data ()), bytes.size ()},
                         body)},
          1s);
        const auto turn = target.begin_receive_turn ();
        EXPECT_EQ (target.receive_next (turn, now ()),
                   mesh::raw_mesh_pump_result_t::protocol_error);
        const auto deadline = now () + 3s;
        while (!invalid_request.await_ready () && now () < deadline)
            (void) port->poll (10ms);
        ASSERT_TRUE (invalid_request.await_ready ());
        EXPECT_EQ (invalid_request.result ().value ().terminal, zlink::request_result_t::timed_out);
    }
    // The same complete shape remains accepted.
    ASSERT_TRUE (source.send_to_node (target.startup_descriptor ().node_routing_id, payload ())
                   .result ()
                   .value ());
    const auto valid_turn = target.begin_receive_turn ();
    EXPECT_EQ (target.receive_next (valid_turn, now ()), mesh::raw_mesh_pump_result_t::application);
}
}
