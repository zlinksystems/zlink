/* SPDX-License-Identifier: Elastic-2.0 */

// Spot address messaging §4.2 on two hosts: one-way messages and requests that another node sent to
// one Instance Spot run in the order in which they reached the target. Each test holds the step
// that could let a later message pass an earlier one and orders the rest by signals.

#include "../support/instance_spot_activation_messages.hpp"
#include "../support/spot_authority_fixture.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/mesh/service_mailbox.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <gtest/gtest.h>
#include <zlink/framework.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace
{
namespace fw = zlink::framework;
namespace wire = fw::runtime::protocol;
namespace messaging = fw::runtime::messaging;
namespace fixture = framework_instance_spot_activation_fixture;
using namespace std::chrono_literals;
using in_memory_store_t = fw::runtime::in_memory_location_store_t;
using fw::test::spot_host_relocation::host_t;
using fw::test::spot_host_relocation::observe;
using fw::test::spot_host_relocation::wait_budget;

constexpr auto mesh_name = "instance-arrival-order";
constexpr auto stable_type = "ordered-instance";
constexpr auto source_type = "source-only-instance";
constexpr auto source_rid = "arrival-source";
constexpr auto target_rid = "arrival-target";
constexpr auto ordered_spot = "ordered-spot";
constexpr auto other_spot = "other-spot";

// The Location Store as the target sees it. It can hold the reads of the ordered Spot's
// authority and the answer to the write that made that authority Ready.
class held_location_store_t final : public fw::location_store_t
{
  public:
    explicit held_location_store_t (std::shared_ptr<in_memory_store_t> store) :
        _store (std::move (store))
    {
    }

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        const auto hold = begin_read (key);
        if (hold)
            co_await hold->task ();
        co_return co_await _store->read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        const bool stores_authority =
          std::ranges::any_of (request.mutations, [this] (const auto &mutation) {
              const auto *put = std::get_if<fw::store_put_t> (&mutation);
              return put && put->key.value == _authority_key;
          });
        auto result = co_await _store->write (std::move (request));
        if (stores_authority && hold_ready_answer) {
            const bool stored = co_await ready ();
            if (stored && hold_ready_answer.exchange (false)) {
                ready_stored = true;
                co_await ready_answer.task ();
            }
        }
        co_return std::move (result);
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return _store->scan (std::move (request));
    }

    void hold_reads ()
    {
        const std::lock_guard lock (_mutex);
        _holding = true;
    }

    std::size_t started_reads () const
    {
        const std::lock_guard lock (_mutex);
        return _started;
    }

    bool end_first_read () { return end_read (false); }
    bool end_last_read () { return end_read (true); }

    void open ()
    {
        {
            const std::lock_guard lock (_mutex);
            _holding = false;
        }
        while (end_first_read ()) {
        }
        ready_answer.complete (fw::result_t<void>::success ());
    }

    std::atomic<bool> hold_ready_answer{false};
    std::atomic<bool> ready_stored{false};
    fw::task_completion_source_t<void> ready_answer;

  private:
    using hold_t = std::shared_ptr<fw::task_completion_source_t<void>>;

    hold_t begin_read (const fw::store_key_t &key)
    {
        const std::lock_guard lock (_mutex);
        if (!_holding || key.value != _authority_key)
            return {};
        ++_started;
        return _held.emplace_back (std::make_shared<fw::task_completion_source_t<void>> ());
    }

    bool end_read (bool last)
    {
        hold_t read;
        {
            const std::lock_guard lock (_mutex);
            if (_held.empty ())
                return false;
            const auto found = last ? std::prev (_held.end ()) : _held.begin ();
            read = *found;
            _held.erase (found);
        }
        read->complete (fw::result_t<void>::success ());
        return true;
    }

    fw::task_t<bool> ready ()
    {
        fw::runtime::provider_location_repository_t repository (*_store);
        const auto read =
          co_await repository.read_authority (fw::runtime::spot_authority_key (ordered_spot));
        const auto *authority = std::get_if<fw::authority_snapshot_t> (&read);
        co_return authority
          && authority->allocation.state == fw::placement_allocation_state_t::active;
    }

    const std::shared_ptr<in_memory_store_t> _store;
    // The location repository passes a NUL-delimited authority key to the Store.
    const std::string _authority_key =
      std::string (std::string_view{"authority\0spot\0", sizeof ("authority\0spot\0") - 1})
      + ordered_spot;
    mutable std::mutex _mutex;
    bool _holding = false;
    std::size_t _started = 0;
    std::vector<hold_t> _held;
};

// What the ordered Spot received, and the initializer the test can hold.
struct ordered_spot_state_t
{
    void receive (int value)
    {
        const std::lock_guard lock (mutex);
        received.push_back (value);
    }

    std::vector<int> values () const
    {
        const std::lock_guard lock (mutex);
        return received;
    }

    mutable std::mutex mutex;
    std::vector<int> received;
    std::atomic<bool> initializing{false};
    fw::task_completion_source_t<void> initialized;
};

class ordered_instance_t final : public fw::instance_spot_t
{
  public:
    ordered_instance_t (fw::instance_spot_context_t context, ordered_spot_state_t &state) :
        _context (std::move (context)), _state (state)
    {
    }

    fw::instance_spot_context_t &context () noexcept override { return _context; }
    const fw::instance_spot_context_t &context () const noexcept override { return _context; }

    void configure () override
    {
        _context.handlers ()
          .add_handler<&ordered_instance_t::on_event> ()
          .add_handler<&ordered_instance_t::on_request> ()
          .add_handler<&ordered_instance_t::on_other_request> ();
    }

    fw::task_t<void> on_initialize () override
    {
        if (std::string (_context.spot_id ()) != ordered_spot)
            co_return;
        _state.initializing = true;
        co_await _state.initialized.task ();
    }

    void on_event (const fixture::event_t &event) { _state.receive (event.value); }

    fixture::reply_t on_request (const fixture::request_t &request)
    {
        _state.receive (request.value);
        return {request.value};
    }

    fixture::traced_reply_t on_other_request (const fixture::traced_request_t &request)
    {
        return {request.value};
    }

  private:
    fw::instance_spot_context_t _context;
    ordered_spot_state_t &_state;
};

class InstanceSpotArrivalOrder : public ::testing::Test
{
  protected:
    void SetUp () override
    {
        configure (_target, target_rid, stable_type, locations);
        configure (_source, source_rid, source_type, _store);
        fw::detail::mesh_node_runtime_t::registrations (_target.app.advanced ().zlink ())
          .front ()
          ->spot_state->handler_invocation_for_tests =
          [this] (fw::detail::handler_invocation_phase_t phase, std::string_view packet,
                  std::string_view, std::string_view) {
              if (phase == fw::detail::handler_invocation_phase_t::before_admission
                  && packet != fixture::traced_request_t::packet_name && hold_entry
                  && !entry_held.exchange (true))
                  (void) observe ([this] { return !hold_entry; });
          };
        ASSERT_TRUE (_target.start ());
        ASSERT_TRUE (_source.start ());
        for (auto *host : {&_source, &_target}) {
            auto services = host->app.advanced ().services ().build_provider ();
            auto &routes = services.get_required<fw::route_mesh_runtime_t> ();
            ASSERT_TRUE (
              observe ([&] { return routes.snapshot (mesh_name)->ready_peer_count == 1; }));
        }
        _source_node = native_node (_source);
        _target_node = native_node (_target);
        const auto nodes = repository ().list_mesh_nodes (mesh_name).result ().value ();
        const auto found = std::ranges::find_if (nodes.items, [] (const auto &node) {
            return node.rid == zlink::routing_id_t::from (std::string (target_rid));
        });
        ASSERT_NE (found, nodes.items.end ());
        _placement = *found;
    }

    void TearDown () override
    {
        hold_entry = false;
        spot.initialized.complete (fw::result_t<void>::success ());
        locations->open ();
        if (_initializer.joinable ())
            _initializer.join ();
    }

    // A message of a sender that found no Spot.
    wire::instance_spot_activation_header_t cold (std::string spot_id = ordered_spot)
    {
        const auto deadline = std::chrono::duration_cast<std::chrono::milliseconds> (
          (std::chrono::system_clock::now () + wait_budget).time_since_epoch ());
        return {.target = {.target_node_routing_id = _placement.rid.to_bytes (),
                           .target_node_generation = _placement.lifecycle_generation,
                           .spot_id = std::move (spot_id),
                           .mesh_name = mesh_name,
                           .stable_type = stable_type,
                           .descriptor_version = std::to_string (_placement.descriptor_revision),
                           .deadline_unix_ms = static_cast<std::uint64_t> (deadline.count ())}};
    }

    // A message of a sender that knows the stored Ready authority.
    wire::instance_spot_activation_header_t ready ()
    {
        fw::runtime::provider_location_repository_t store (*_store);
        const auto read =
          store.read_authority (fw::runtime::spot_authority_key (ordered_spot)).result ().value ();
        const auto &authority = std::get<fw::authority_snapshot_t> (read);
        return {.target = {.target_node_routing_id = _placement.rid.to_bytes (),
                           .target_node_generation = _placement.lifecycle_generation,
                           .spot_id = ordered_spot,
                           .object_generation = authority.object_generation,
                           .authority_owner_generation = authority.authority_owner_generation,
                           .owner_id = authority.owner.owner_id,
                           .owner_lease_generation =
                             static_cast<std::uint64_t> (authority.owner.lease_generation),
                           .store_version = authority.store_version,
                           .instance_intent = true}};
    }

    void send (wire::instance_spot_activation_header_t header, int value)
    {
        ASSERT_TRUE (_source_node
                       ->send_instance_spot_activation_remote (
                         _placement.rid, from_source (std::move (header), false), {},
                         application (messaging::message_kind_t::command,
                                      fixture::event_t::packet_name, value))
                       .result ()
                       .value ());
    }

    using reply_t = fw::task_t<std::uint32_t>;

    reply_t request (wire::instance_spot_activation_header_t header,
                     int value,
                     const char *packet_name = fixture::request_t::packet_name)
    {
        auto completion = std::make_shared<fw::task_completion_source_t<std::uint32_t>> ();
        const auto submitted =
          _source_node
            ->activate_instance_spot_remote (
              _placement.rid, from_source (std::move (header), true), {},
              application (messaging::message_kind_t::request, packet_name, value), wait_budget,
              [completion] (fw::runtime::foundation::operation_terminal_t terminal,
                            wire::reply_header_t reply,
                            std::optional<wire::application_payload_t>) {
                  if (terminal == fw::runtime::foundation::operation_terminal_t::completed)
                      completion->complete (
                        fw::result_t<std::uint32_t>::success (reply.terminal_result));
                  else
                      completion->complete (fw::result_t<std::uint32_t>::failure (
                        fw::framework_error_kind_t::unavailable, "no reply"));
              })
            .result ()
            .value ();
        EXPECT_TRUE (submitted);
        return completion->task ();
    }

    static void expect_answered (const reply_t &reply)
    {
        const auto answered = reply.result_for (wait_budget);
        ASSERT_TRUE (answered && *answered);
        EXPECT_EQ (answered->value (),
                   static_cast<std::uint32_t> (wire::pb::REQUEST_TERMINAL_RESULT_OK));
    }

    // The target visits its input in arrival order, so an answer from another Spot tells that it
    // has already visited every message sent before.
    void visit_earlier_messages ()
    {
        expect_answered (request (cold (other_spot), 0, fixture::traced_request_t::packet_name));
    }

    // Messages to the ordered Spot that have reached the target and still wait in its mailbox.
    std::size_t in_mailbox ()
    {
        std::size_t count = 0;
        (void) _target_node->transport ().mailbox ().any_pending_infrastructure (
          [&count] (const auto &record) {
              if (record.instance_spot
                  && record.instance_spot->activation.target.spot_id == ordered_spot)
                  ++count;
              return false;
          });
        return count;
    }

    bool observe_received (std::size_t count)
    {
        return observe ([&] { return spot.values ().size () >= count; });
    }

    // Ends the first read, and from then on always the read that started last. Every step waits
    // until the read it ended let a message in or led to another read.
    void end_reads_out_of_order (std::size_t count)
    {
        auto received = spot.values ().size ();
        auto started = locations->started_reads ();
        ASSERT_TRUE (locations->end_first_read ());
        for (;;) {
            ASSERT_TRUE (observe ([&] {
                return spot.values ().size () > received || locations->started_reads () > started;
            }));
            received = spot.values ().size ();
            started = locations->started_reads ();
            if (received >= count)
                return;
            (void) locations->end_last_read ();
        }
    }

    // Stores the Ready authority of a Spot that the target has not created.
    void store_ready_authority ()
    {
        fw::object_reserve_request_t reserve;
        reserve.key = {fw::placement_object_kind_t::instance_spot, ordered_spot};
        reserve.intent.stable_type = stable_type;
        reserve.intent.request_content_reference = "arrival-order";
        reserve.intent.request_encoded_size = 1;
        reserve.target = {mesh_name,
                          fw::node_rid_t::from_string (_placement.rid.to_string ()),
                          _placement.lifecycle_generation,
                          {_placement.owner_id, _placement.lease_generation}};
        reserve.creating_payload = fw::test::spot_authority_fixture (reserve, true);
        const fw::spot_type_capacity_delta_t capacity{fw::placement_object_kind_t::instance_spot,
                                                      stable_type, 1};
        reserve.capacity_bundle = {0, 1, capacity};
        const auto reserved = repository ().reserve (reserve).result ().value ();
        const auto *reservation = std::get_if<fw::object_reserved_t> (&reserved);
        ASSERT_NE (reservation, nullptr);
        const auto committed = repository ()
                                 .commit ({reserve.key, reservation->fence,
                                           fw::test::spot_authority_fixture (reserve, false)})
                                 .result ()
                                 .value ();
        ASSERT_TRUE (std::holds_alternative<fw::object_committed_t> (committed));
    }

    // Three messages arrive while the initializer runs. Then the first message to leave its
    // preparation is stopped just before it enters the Spot's queue.
    void stop_the_first_entry_after_initialization (std::optional<reply_t> &reply)
    {
        ASSERT_NO_FATAL_FAILURE (store_ready_authority ());
        send (ready (), 1);
        ASSERT_TRUE (observe ([&] { return spot.initializing.load (); }));
        reply = request (ready (), 2);
        send (ready (), 3);
        ASSERT_NO_FATAL_FAILURE (visit_earlier_messages ());
        EXPECT_TRUE (spot.values ().empty ());

        hold_entry = true;
        // The initializer's continuation can run on the thread that completes it.
        _initializer =
          std::thread ([this] { spot.initialized.complete (fw::result_t<void>::success ()); });
        ASSERT_TRUE (observe ([&] { return entry_held.load (); }));
    }

    const std::shared_ptr<in_memory_store_t> _store = std::make_shared<in_memory_store_t> ();
    const std::shared_ptr<held_location_store_t> locations =
      std::make_shared<held_location_store_t> (_store);
    ordered_spot_state_t spot;
    std::atomic<bool> hold_entry{false};
    std::atomic<bool> entry_held{false};

  private:
    void configure (host_t &host,
                    const char *rid,
                    const char *type,
                    std::shared_ptr<fw::location_store_t> store)
    {
        auto &options = host.app.add_zlink_framework ();
        options.add_location_store (std::move (store));
        options.add_relocation_store (_relocations);
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin = 1ms;
        options.add_route_mesh (mesh_name)
          .set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (std::string (rid)))
          .listen ("tcp://127.0.0.1:0")
          .add_instance_spot_factory<ordered_instance_t> (
            type,
            [this] (fw::instance_spot_context_t context) {
                return std::make_shared<ordered_instance_t> (std::move (context), spot);
            },
            [] (auto &factory) { factory.disable_relocation (); });
    }

    static std::shared_ptr<fw::runtime::host::public_host_runtime_t> native_node (host_t &host)
    {
        return fw::detail::spot_node_runtime_t::from (host.app.advanced ().zlink (), mesh_name)
          ->native_node ();
    }

    fw::location_repository_t &repository ()
    {
        if (!_target_services)
            _target_services.emplace (_target.app.advanced ().services ().build_provider ());
        return _target_services->get_required<fw::location_repository_t> ();
    }

    wire::instance_spot_activation_header_t
    from_source (wire::instance_spot_activation_header_t header, bool request)
    {
        const auto status = _source_node->status ();
        header.source_node_generation = status.lifecycle_generation ();
        header.source_node_routing_id = status.routing_id ().to_bytes ();
        header.request = request;
        // The wire carries no operation of a one-way message on a Ready route.
        if (request || header.target.authority_owner_generation == 0)
            header.operation = {1, ++_operations};
        return header;
    }

    static wire::application_payload_t
    application (messaging::message_kind_t kind, const char *packet_name, int value)
    {
        return messaging::encode_instance_spot_application (
          {.kind = kind, .message_name = packet_name, .content_type = "application/json"},
          zlink::message_t::from ("{\"value\":" + std::to_string (value) + "}"));
    }

    const std::shared_ptr<fw::runtime::in_memory_relocation_store_t> _relocations =
      std::make_shared<fw::runtime::in_memory_relocation_store_t> ();
    std::uint64_t _operations = 0;
    std::thread _initializer;
    host_t _source;
    host_t _target;
    std::optional<fw::service_provider_t> _target_services;
    std::shared_ptr<fw::runtime::host::public_host_runtime_t> _source_node;
    std::shared_ptr<fw::runtime::host::public_host_runtime_t> _target_node;
    fw::mesh_node_descriptor_t _placement;
};

TEST_F (InstanceSpotArrivalOrder, ColdMessagesToAMissingSpot)
{
    spot.initialized.complete (fw::result_t<void>::success ());
    locations->hold_reads ();
    send (cold (), 1);
    const auto reply = request (cold (), 2);
    send (cold (), 3);
    ASSERT_NO_FATAL_FAILURE (visit_earlier_messages ());
    ASSERT_TRUE (observe ([&] { return locations->started_reads () != 0; }));
    EXPECT_EQ (locations->started_reads (), 1u) << "Only the first message reads the Store";
    EXPECT_TRUE (spot.values ().empty ());

    ASSERT_NO_FATAL_FAILURE (end_reads_out_of_order (3));
    locations->open ();
    EXPECT_EQ (spot.values (), (std::vector{1, 2, 3}));
    expect_answered (reply);
}

TEST_F (InstanceSpotArrivalOrder, ReadyMessagesToALocalSpot)
{
    spot.initialized.complete (fw::result_t<void>::success ());
    ASSERT_NO_FATAL_FAILURE (expect_answered (request (cold (), 0)));

    locations->hold_reads ();
    send (ready (), 1);
    const auto reply = request (ready (), 2);
    send (ready (), 3);
    // The first message keeps its place in the mailbox until it is on the Spot's queue, and the
    // target visits no later message before that.
    ASSERT_TRUE (observe ([&] { return locations->started_reads () != 0; }));
    EXPECT_TRUE (observe ([&] { return in_mailbox () == 3; }));
    EXPECT_EQ (locations->started_reads (), 1u) << "One message at a time reads the Store";
    EXPECT_EQ (spot.values (), (std::vector{0}));

    ASSERT_NO_FATAL_FAILURE (end_reads_out_of_order (4));
    locations->open ();
    EXPECT_EQ (spot.values (), (std::vector{0, 1, 2, 3}));
    expect_answered (reply);
}

TEST_F (InstanceSpotArrivalOrder, ReadyMessageBehindJoinedColdMessages)
{
    spot.initialized.complete (fw::result_t<void>::success ());
    locations->hold_ready_answer = true;
    send (cold (), 1);
    const auto reply = request (cold (), 2);
    // The Store already names this Spot Ready, but neither cold message is on its queue.
    ASSERT_TRUE (observe ([&] { return locations->ready_stored.load (); }));
    send (ready (), 3);
    ASSERT_NO_FATAL_FAILURE (visit_earlier_messages ());
    EXPECT_TRUE (spot.values ().empty ());

    locations->ready_answer.complete (fw::result_t<void>::success ());
    EXPECT_TRUE (observe_received (3));
    EXPECT_EQ (spot.values (), (std::vector{1, 2, 3}));
    expect_answered (reply);
}

TEST_F (InstanceSpotArrivalOrder, ReadyMessagesToASpotThatIsStillInitializing)
{
    std::optional<reply_t> reply;
    ASSERT_NO_FATAL_FAILURE (stop_the_first_entry_after_initialization (reply));
    ASSERT_NO_FATAL_FAILURE (visit_earlier_messages ());
    EXPECT_TRUE (spot.values ().empty ()) << "A later message entered before the first one";

    hold_entry = false;
    EXPECT_TRUE (observe_received (3));
    EXPECT_EQ (spot.values (), (std::vector{1, 2, 3}));
    expect_answered (*reply);
}

TEST_F (InstanceSpotArrivalOrder, ReadyMessageThatArrivesJustAfterInitialization)
{
    std::optional<reply_t> reply;
    ASSERT_NO_FATAL_FAILURE (stop_the_first_entry_after_initialization (reply));
    send (ready (), 4);
    ASSERT_NO_FATAL_FAILURE (visit_earlier_messages ());
    EXPECT_TRUE (spot.values ().empty ()) << "A later message entered before the first one";

    hold_entry = false;
    EXPECT_TRUE (observe_received (4));
    EXPECT_EQ (spot.values (), (std::vector{1, 2, 3, 4}));
    expect_answered (*reply);
}
} // namespace
