/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/instance_spot_activation_deadline_fixture.hpp"
#include "../support/location_reclaim_clock.hpp"
#include "../support/location_runtime_test_access.hpp"
#include "../support/public_host_runtime_test_access.hpp"
#include "runtime/host/runtime_failure_collector.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_record_fields.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/timers/async_delay.hpp"
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

// Location runtime §3.4, §6.1, §7.1 and §10: the first message of an Instance Spot exists only in
// the memory of the node that received it. These tests end its owner and lose Store answers.
namespace
{
using namespace std::chrono_literals;
namespace fw = zlink::framework;
namespace rt = fw::runtime;
namespace host = rt::host;
using access_t = host::public_host_runtime_test_access_t;
using gate_t = fw::task_completion_source_t<void>;

constexpr auto mesh = "first-message";
constexpr auto spot = "first-message-room";
constexpr auto room = "room";
constexpr auto wait_budget = 10s;
constexpr auto release_wait = 15s;

fw::framework_exception_t store_failure ()
{
    return fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                      "injected Store failure");
}

// Loses the answers of chosen writes, and optionally stays unreachable after that.
class interrupted_location_store_t final : public fw::location_store_t
{
  public:
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        ++read_attempts;
        if (gate_reads.load (std::memory_order_acquire) && key.value == authority_key ()) {
            if (read_gate_skip.load (std::memory_order_acquire) > 0) {
                --read_gate_skip;
            } else if (const auto wait = read_gate) {
                ++read_waiting;
                co_await wait->task ();
            }
        }
        if (offline.load (std::memory_order_acquire))
            throw store_failure ();
        if (_unread > 0) {
            --_unread;
            throw store_failure ();
        }
        if (key.value == authority_key ()) {
            const int count = ++authority_reads;
            if (fail_authority_read_at > 0 && count == fail_authority_read_at)
                throw store_failure ();
        }
        co_return co_await inner.read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        if (commits (request))
            ++commit_attempts;
        if (offline.load (std::memory_order_acquire))
            throw store_failure ();
        if (const auto wait = gate; wait && gated (request)) {
            ++waiting;
            co_await wait->task ();
        }
        if (reserves (request)) {
            ++reserve_writes;
            if (refuses)
                co_return fw::store_write_corrupt_t{};
        }
        if (losses > 0 && loses && loses (request)) {
            --losses;
            if (std::exchange (applies, false)) {
                const auto result = co_await inner.write (request);
                applied = std::holds_alternative<fw::store_write_applied_t> (result);
            }
            // The answer and the read that would settle it are both lost.
            if (read_gate)
                gate_reads.store (true, std::memory_order_release);
            if (stays_offline)
                offline = true;
            else
                ++_unread;
            throw store_failure ();
        }
        co_return co_await inner.write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        if (offline.load (std::memory_order_acquire))
            throw store_failure ();
        co_return co_await inner.scan (std::move (request));
    }

    static bool reserves (const fw::store_write_request_t &request)
    {
        return puts (request) && conditioned_on_missing (request);
    }

    static bool commits (const fw::store_write_request_t &request)
    {
        return puts (request) && !conditioned_on_missing (request);
    }

    static std::string authority_key ()
    {
        return std::string ("authority") + '\0' + "spot" + '\0' + spot;
    }

    std::function<bool (const fw::store_write_request_t &)> loses;
    int losses = 0;
    bool applies = false;
    bool applied = false;
    bool stays_offline = false;
    std::atomic_bool offline{false};
    // Answers a reservation with a refusal.
    bool refuses = false;
    int reserve_writes = 0;
    std::atomic_int read_attempts{0};
    std::atomic_int commit_attempts{0};
    int authority_reads = 0;
    int fail_authority_read_at = 0;
    // Holds the writes that `gated` names.
    std::shared_ptr<gate_t> gate;
    bool (*gated) (const fw::store_write_request_t &) = nullptr;
    std::atomic_int waiting{0};
    std::shared_ptr<gate_t> read_gate;
    std::atomic_bool gate_reads{false};
    std::atomic_int read_gate_skip{0};
    std::atomic_int read_waiting{0};
    rt::in_memory_location_store_t inner;

  private:
    static bool puts (const fw::store_write_request_t &request)
    {
        return std::ranges::any_of (request.mutations, [] (const auto &mutation) {
            const auto *put = std::get_if<fw::store_put_t> (&mutation);
            return put && put->key.value == authority_key ();
        });
    }

    static bool conditioned_on_missing (const fw::store_write_request_t &request)
    {
        return std::ranges::any_of (request.conditions, [] (const auto &condition) {
            const auto *missing = std::get_if<fw::store_missing_condition_t> (&condition);
            return missing && missing->key.value == authority_key ();
        });
    }

    int _unread = 0;
};

struct answer_t
{
    rt::foundation::operation_terminal_t terminal;
    rt::protocol::reply_header_t header;
    std::optional<fw::framework_error_kind_t> channel_error_kind;
    std::string channel_error_message;

    // Empty when the request succeeded.
    std::optional<fw::framework_error_kind_t> error () const
    {
        if (terminal != rt::foundation::operation_terminal_t::completed)
            return fw::framework_error_kind_t::deadline_exceeded;
        if (header.terminal_result
            == static_cast<std::uint32_t> (rt::protocol::pb::REQUEST_TERMINAL_RESULT_OK))
            return channel_error_kind;
        return rt::messaging::request_failure_mapper_t{}
          .reply_header_exception (header.terminal_result, header.failure_code, "first message")
          .kind ();
    }
};

class first_message_host_t
{
  public:
    first_message_host_t (std::shared_ptr<fw::location_repository_t> store,
                          std::string rid,
                          std::uint64_t lifecycle,
                          fw::location_owner_token_t token,
                          bool fail_prepare_ready_once = false) :
        owner (std::move (token)),
        fail_prepare_ready (fail_prepare_ready_once),
        _rid (zlink::routing_id_t::from (rid)),
        _lifecycle (lifecycle)
    {
        _target = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
          .mesh = {.descriptor = {.mesh_name = mesh,
                                  .node_routing_id = _rid.to_bytes (),
                                  .lifecycle_generation = lifecycle,
                                  .descriptor_revision = 1,
                                  .advertised_endpoint = "tcp://127.0.0.1:0"},
                   .shutdown_admission_seal = seal,
                   .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
        host::instance_spot_activation_materializer_t materializer;
        materializer.prepare = [this] (const auto &, const auto &authority,
                                       auto &preparation) -> fw::task_t<bool> {
            if (authority.allocation.state == fw::placement_allocation_state_t::active)
                co_return true;
            ++factories;
            if (fail_factory)
                throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                 "room factory refused");
            preparation = [this] (bool ready) -> fw::task_t<void> {
                if (!ready && discard_gate) {
                    discarding = true;
                    co_await discard_gate->task ();
                }
                local_prepared_results.push_back (ready);
                co_return;
            };
            co_return true;
        };
        materializer.dispatch =
          [this] (auto command, auto,
                  auto accept_activation) -> fw::task_t<host::instance_spot_activation_result_t> {
            const auto wait = held;
            ++handled;
            if (command) {
                std::lock_guard lock (_state_mutex);
                handled_operations.push_back (command->activation.operation.low);
            }
            accept_activation ();
            if (wait)
                co_await wait->task ();
            co_return host::instance_spot_activation_result_t{
              static_cast<std::uint32_t> (rt::protocol::pb::REQUEST_TERMINAL_RESULT_OK),
              static_cast<std::uint32_t> (rt::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED),
              rt::protocol::application_payload_t{"reply", "application/json", {'1'}}};
        };
        materializer.cleanup_reservation =
          [this] (fw::discarded_reservation_t reservation) -> fw::task_t<void> {
            discarded.push_back (std::move (reservation));
            co_return;
        };
        _target->configure_instance_spot_operations (
          std::move (store), [this] { return closed ? std::nullopt : std::optional{owner}; },
          std::move (materializer));
        _target->configure_location_execution (
          [] { return std::chrono::steady_clock::now (); },
          [this] (rt::stateful::object_ref_t)
            -> fw::task_t<rt::serial_execution_queue_t::ready_confirmation_t> {
              if (fail_prepare_ready.exchange (false)) {
                  if (on_prepare_ready_failure)
                      on_prepare_ready_failure ();
                  throw store_failure ();
              }
              co_return rt::serial_execution_queue_t::ready_confirmation_t{};
          },
          [this] {
              return rt::object_creation_t (
                _execution_right, _execution_epoch, _creation_stop.get_token (),
                [this] (fw::authority_key_t, fw::authority_snapshot_t snapshot,
                        fw::task_t<void>) -> fw::task_t<void> {
                    std::lock_guard lock (_state_mutex);
                    cleaned_attempts.push_back (std::move (snapshot));
                    co_return;
                });
          });
        _target->configure_target_reservation_hooks (
          {}, [this] { return lease_live.load (std::memory_order_acquire); },
          [this] (std::function<void ()> listener) -> std::function<void ()> {
              std::size_t index = 0;
              {
                  std::lock_guard lock (_state_mutex);
                  index = _lease_ended_listeners.size ();
                  _lease_ended_listeners.push_back (std::move (listener));
              }
              return [this, index] {
                  std::lock_guard lock (_state_mutex);
                  if (index < _lease_ended_listeners.size ())
                      _lease_ended_listeners[index] = {};
              };
          },
          {}, {});
        _target->set_delay_owner (_delay_owner);
        _target->start ();
    }

    ~first_message_host_t ()
    {
        release_handler ();
        _delay_owner.stop_and_join ();
        _target->close ();
    }

    void end_lease ()
    {
        closed.store (true, std::memory_order_release);
        lease_live.store (false, std::memory_order_release);
        std::vector<std::function<void ()>> listeners;
        {
            std::lock_guard lock (_state_mutex);
            listeners = _lease_ended_listeners;
        }
        for (const auto &listener : listeners) {
            if (listener)
                listener ();
        }
    }

    void request_shutdown (
      std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::now ())
    {
        _delay_owner.request_stop (deadline);
    }

    void stop_shutdown_now () { _delay_owner.stop_and_join (); }

    std::vector<std::uint64_t> handled_order () const
    {
        std::lock_guard lock (_state_mutex);
        return handled_operations;
    }

    std::size_t cleaned_attempt_count () const
    {
        std::lock_guard lock (_state_mutex);
        return cleaned_attempts.size ();
    }

    std::shared_future<answer_t> submit (std::string stable_type = room)
    {
        const auto deadline = std::chrono::duration_cast<std::chrono::milliseconds> (
          (std::chrono::system_clock::now () + wait_budget).time_since_epoch ());
        const auto operation = ++_operation;
        last_deadline = static_cast<std::uint64_t> (deadline.count ());
        const rt::protocol::instance_spot_activation_header_t request{
          {_rid.to_bytes (), _lifecycle, spot, mesh, std::move (stable_type), "1", last_deadline},
          _lifecycle,
          _rid.to_bytes (),
          std::nullopt,
          true,
          {_lifecycle, operation},
          operation,
          false};
        auto reply = std::make_shared<std::promise<answer_t>> ();
        auto result = reply->get_future ().share ();
        EXPECT_TRUE (_target
                       ->activate_instance_spot_remote (
                         _rid, request, std::nullopt,
                         rt::protocol::application_payload_t{"probe", "application/json", {1}},
                         std::chrono::duration_cast<std::chrono::milliseconds> (wait_budget),
                         [reply] (auto terminal, auto header, auto payload) {
                             std::optional<fw::framework_error_kind_t> channel_error_kind;
                             std::string channel_error_message;
                             if (payload
                                 && header.terminal_result
                                      == static_cast<std::uint32_t> (
                                        rt::protocol::pb::REQUEST_TERMINAL_RESULT_OK)) {
                                 const auto decoded =
                                   rt::messaging::decode_instance_spot_application (
                                     *payload, rt::messaging::message_kind_t::response);
                                 if (!decoded && decoded.error ()) {
                                     channel_error_kind = decoded.error_kind ();
                                     channel_error_message = decoded.error ()->what ();
                                 }
                             }
                             reply->set_value ({terminal, header, channel_error_kind,
                                                std::move (channel_error_message)});
                         })
                       .result ()
                       .value ());
        return result;
    }

    bool pump_until (const std::function<bool ()> &done)
    {
        const auto until = std::chrono::steady_clock::now () + wait_budget;
        while (!done ()) {
            if (std::chrono::steady_clock::now () >= until)
                return false;
            EXPECT_TRUE (
              _target->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}, false)
                .result ());
            std::this_thread::yield ();
        }
        return true;
    }

    void expire_caller_requests ()
    {
        (void) _target->transport ()
          .expire_requests (std::chrono::steady_clock::now () + wait_budget + 1s)
          .result ();
    }

    void pump_once ()
    {
        EXPECT_TRUE (_target->dispatch_ready ([] (const auto &, const auto &, auto, auto) {}, false)
                       .result ());
    }

    // Empty when the request succeeded.
    std::optional<fw::framework_error_kind_t> finish (const std::shared_future<answer_t> &reply)
    {
        const bool answered =
          pump_until ([&] { return reply.wait_for (0ms) == std::future_status::ready; });
        EXPECT_TRUE (answered) << "The request did not end";
        return answered ? reply.get ().error ()
                        : std::optional{fw::framework_error_kind_t::deadline_exceeded};
    }

    std::optional<fw::framework_error_kind_t> ask (std::string stable_type = room)
    {
        return finish (submit (std::move (stable_type)));
    }

    // Submits a message and leaves its handler running.
    std::shared_future<answer_t> hold ()
    {
        held = std::make_shared<gate_t> ();
        const auto before = handled.load ();
        auto reply = submit ();
        EXPECT_TRUE (pump_until ([&] { return handled.load () != before; }));
        return reply;
    }

    // Submits a message and returns when it waits behind the activation under way.
    std::shared_future<answer_t> join ()
    {
        const auto before = access_t::latest_activation (*_target, spot);
        EXPECT_NE (nullptr, before);
        auto reply = submit ();
        EXPECT_TRUE (
          pump_until ([&] { return access_t::latest_activation (*_target, spot) != before; }));
        return reply;
    }

    fw::result_t<std::size_t> release_ended ()
    {
        return _target->release_ended_instance_spots ().result ();
    }

    void release_handler ()
    {
        if (const auto wait = std::exchange (held, {}))
            wait->complete (fw::result_t<void>::success ());
    }

    fw::location_owner_token_t owner;
    std::shared_ptr<std::atomic_bool> seal = std::make_shared<std::atomic_bool> (false);
    std::atomic_bool closed{false};
    std::atomic_bool fail_factory{false};
    std::atomic_bool fail_prepare_ready{false};
    std::atomic_int factories{0};
    std::atomic_int handled{0};
    std::shared_ptr<gate_t> discard_gate;
    std::atomic_bool discarding{false};
    void hold_discard () { discard_gate = std::make_shared<gate_t> (); }
    std::shared_ptr<gate_t> held;
    std::uint64_t last_deadline = 0;
    std::atomic_bool lease_live{true};
    std::function<void ()> on_prepare_ready_failure;
    // Reservations that the node left to its owner lease renewal.
    std::vector<fw::discarded_reservation_t> discarded;
    std::vector<bool> local_prepared_results;

  private:
    mutable std::mutex _state_mutex;
    std::vector<std::uint64_t> handled_operations;
    std::vector<fw::authority_snapshot_t> cleaned_attempts;
    std::vector<std::function<void ()>> _lease_ended_listeners;
    std::shared_ptr<rt::execution_right_t> _execution_right;
    std::uint64_t _execution_epoch = 0;
    std::stop_source _creation_stop;
    std::mutex _delay_mutex;
    fw::detail::delay_owner_t _delay_owner{_delay_mutex};
    zlink::routing_id_t _rid;
    std::uint64_t _lifecycle;
    std::uint64_t _operation = 0;
    std::shared_ptr<host::public_host_runtime_t> _target;
};

struct first_message_world_t
{
    explicit first_message_world_t (bool provider)
    {
        if (provider)
            store = std::make_shared<rt::provider_location_repository_t> (*opaque);
        else
            store = std::make_shared<rt::in_memory_location_repository_t> ();
        store->configure_release_wait (5s);
        clock.bind (*store);
        if (provider)
            clock.bind (opaque->inner);
    }

    fw::location_owner_token_t claim (const std::string &owner_id)
    {
        return std::get<fw::owner_lease_claimed_t> (
                 store->claim_owner_lease (owner_id, 1h).result ().value ())
          .token;
    }

    void publish (const std::string &rid,
                  std::uint64_t lifecycle,
                  const fw::location_owner_token_t &owner)
    {
        fw::mesh_node_descriptor_t descriptor;
        descriptor.mesh_name = mesh;
        descriptor.rid = zlink::routing_id_t::from (rid);
        descriptor.lifecycle_generation = lifecycle;
        descriptor.descriptor_revision = 1;
        descriptor.endpoint = "tcp://127.0.0.1:7101";
        descriptor.security_identity = rid;
        descriptor.owner_id = owner.owner_id;
        descriptor.lease_generation = owner.lease_generation;
        descriptor.object_role = fw::object_role_t::server;
        descriptor.state = fw::framework_runtime_state_t::serving;
        // The Store takes the types in their order only.
        for (const auto *type : {"other", room}) {
            descriptor.object_capabilities.push_back (
              {fw::placement_object_kind_t::instance_spot, type,
               fw::maintenance_policy_kind_t::recreate, false, 0});
            descriptor.capacity.spot_types.push_back (
              {fw::placement_object_kind_t::instance_spot, type, {0, 0, 0}});
        }
        ASSERT_EQ (fw::location_write_status_t::stored,
                   store->update_mesh_node (descriptor, fw::location_write_intent_t::new_claim)
                     .result ()
                     .value ()
                     .status);
    }

    void withdraw (const std::string &rid, const fw::location_owner_token_t &owner)
    {
        ASSERT_EQ (fw::location_write_status_t::stored,
                   store->remove_mesh_node ({mesh, zlink::routing_id_t::from (rid)}, owner)
                     .result ()
                     .value ());
    }

    void end (const fw::location_owner_token_t &owner)
    {
        ASSERT_TRUE (std::holds_alternative<fw::owner_lease_released_t> (
          store->release_owner_lease (owner).result ().value ()));
    }

    std::unique_ptr<first_message_host_t> start (const std::string &rid,
                                                 std::uint64_t lifecycle = 1,
                                                 bool fail_prepare_ready_once = false)
    {
        const auto owner = claim ("owner-" + rid);
        publish (rid, lifecycle, owner);
        return std::make_unique<first_message_host_t> (store, rid, lifecycle, owner,
                                                       fail_prepare_ready_once);
    }

    fw::authority_read_result_t read () const
    {
        return store->read_authority (rt::spot_authority_key (spot)).result ().value ();
    }

    bool missing () const { return std::holds_alternative<fw::authority_missing_t> (read ()); }

    fw::authority_snapshot_t authority () const
    {
        return std::get<fw::authority_snapshot_t> (read ());
    }

    // The reservation of a node that did not reach Ready.
    void reserve (const std::string &rid,
                  const fw::location_owner_token_t &owner,
                  std::shared_ptr<fw::object_reservation_attempt_t> attempt = {},
                  std::uint64_t lifecycle = 1)
    {
        fw::object_reserve_request_t request;
        request.attempt = std::move (attempt);
        request.key = {fw::placement_object_kind_t::instance_spot, spot};
        request.intent.stable_type = room;
        request.target = {mesh, fw::node_rid_t::from_string (rid), lifecycle, owner};
        request.capacity_bundle = {
          0, 1,
          fw::spot_type_capacity_delta_t{fw::placement_object_kind_t::instance_spot, room, 1}};
        rt::instance_spot_authority_payload_t payload;
        payload.state = rt::instance_spot_authority_state_t::cold_activating;
        payload.stable_type = room;
        payload.spot_id = spot;
        payload.owner_id = owner.owner_id;
        payload.owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation);
        payload.mesh_name = mesh;
        payload.node_rid = request.target.node_rid;
        payload.node_generation = lifecycle;
        request.creating_payload = rt::encode_instance_spot_authority_payload (payload);
        ASSERT_TRUE (std::holds_alternative<fw::object_reserved_t> (
          store->reserve (request).result ().value ()));
    }

    // What one owner lease renewal does with the reservation that the node left to it.
    bool renew (const fw::discarded_reservation_t &left, const fw::location_owner_token_t &owner)
    {
        return store->cleanup_reservations ({left}, owner).result ().value ().empty ();
    }

    std::string stored_record () const
    {
        const auto found = std::get<fw::store_found_t> (
          opaque->inner.read ({interrupted_location_store_t::authority_key ()}).result ().value ());
        return {reinterpret_cast<const char *> (found.value.bytes.data ()),
                found.value.bytes.size ()};
    }

    void replace_record (const std::string &record) const
    {
        const auto *bytes = reinterpret_cast<const std::byte *> (record.data ());
        fw::store_put_t put;
        put.key = {interrupted_location_store_t::authority_key ()};
        put.bytes.assign (bytes, bytes + record.size ());
        fw::store_write_request_t write;
        write.mutations.push_back (std::move (put));
        ASSERT_TRUE (std::holds_alternative<fw::store_write_applied_t> (
          opaque->inner.write (std::move (write)).result ().value ()));
    }

    void lose (bool (*write) (const fw::store_write_request_t &),
               int losses,
               bool applies,
               bool stays_offline)
    {
        opaque->loses = write;
        opaque->losses = losses;
        opaque->applies = applies;
        opaque->stays_offline = stays_offline;
    }

    void hold (bool (*write) (const fw::store_write_request_t &))
    {
        opaque->gated = write;
        opaque->gate = std::make_shared<gate_t> ();
    }
    void release () { std::exchange (opaque->gate, {})->complete (fw::result_t<void>::success ()); }

    std::shared_ptr<interrupted_location_store_t> opaque =
      std::make_shared<interrupted_location_store_t> ();
    std::shared_ptr<fw::location_repository_t> store;
    fw::location_reclaim_test_access_t clock;
};

class InstanceSpotFirstMessage : public ::testing::TestWithParam<bool>
{
  protected:
    first_message_world_t world{GetParam ()};
};

// The old host still runs its first handler, but its lease has ended. The ID is free after the
// release wait, and the late end of that handler does not touch the new incarnation.
TEST_P (InstanceSpotFirstMessage, AnUnfinishedFirstHandlerDoesNotKeepTheIdOfAnEndedOwner)
{
    const auto old = world.start ("old");
    const auto next = world.start ("next");
    const auto first = old->hold ();
    const auto left = world.authority ();

    // A live owner keeps its record, whatever time passes.
    world.clock.advance (release_wait);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, next->ask ());
    world.end (old->owner);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, next->ask ());
    EXPECT_EQ (left.store_version, world.authority ().store_version);
    EXPECT_EQ (0, next->factories);

    world.clock.advance (release_wait);
    const auto second = next->hold ();
    const auto created = world.authority ();
    EXPECT_GT (created.object_generation, left.object_generation);
    EXPECT_EQ (1, next->factories);

    old->release_handler ();
    (void) old->finish (first);
    EXPECT_EQ (created.store_version, world.authority ().store_version);
    EXPECT_EQ (created.payload, world.authority ().payload);

    next->release_handler ();
    EXPECT_EQ (std::nullopt, next->finish (second));
    EXPECT_EQ (created.object_generation, world.authority ().object_generation);
    // The interrupted message never ran again.
    EXPECT_EQ (1, old->handled);
    EXPECT_EQ (1, next->handled);
}

TEST_P (InstanceSpotFirstMessage, AnotherTypeDoesNotReleaseTheRecordOfAnEndedOwner)
{
    const auto old = world.start ("old");
    const auto next = world.start ("next");
    (void) old->hold ();
    const auto left = world.authority ();
    world.end (old->owner);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, next->ask ());
    world.clock.advance (release_wait);

    EXPECT_EQ (fw::framework_error_kind_t::type_mismatch, next->ask ("other"));
    EXPECT_EQ (left.store_version, world.authority ().store_version);
    EXPECT_EQ (0, next->factories);
    EXPECT_EQ (std::nullopt, next->ask ());
}

// A restarted node releases what its previous process left Creating before it serves.
TEST_P (InstanceSpotFirstMessage, ARestartedNodeReleasesTheReservationOfItsPreviousProcess)
{
    const auto owner = world.claim ("previous-same");
    world.publish ("same", 1, owner);
    world.reserve ("same", owner);
    const auto left = world.authority ();
    world.withdraw ("same", owner);
    world.end (owner);

    const auto host = world.start ("same", 2);
    const auto released = host->release_ended ();
    ASSERT_TRUE (released) << (released.error () ? released.error ()->what () : "");
    EXPECT_EQ (1u, released.value ());
    EXPECT_TRUE (world.missing ());
    EXPECT_EQ (0, host->handled);
    EXPECT_EQ (std::nullopt, host->ask ());
    EXPECT_GT (world.authority ().object_generation, left.object_generation);
}

INSTANTIATE_TEST_SUITE_P (ProviderAndInMemory, InstanceSpotFirstMessage, ::testing::Bool ());

// Two lost answers also defeat the check of the repository, so the activation reads the record.
TEST (InstanceSpotFirstMessageStoreAnswer, AReservationWhoseAnswerIsLostIsContinued)
{
    for (const int losses : {1, 2}) {
        SCOPED_TRACE (losses);
        first_message_world_t world{true};
        const auto host = world.start ("host");
        world.lose (&interrupted_location_store_t::reserves, losses, true, false);
        EXPECT_EQ (std::nullopt, host->ask ());
        EXPECT_TRUE (world.opaque->applied);
        EXPECT_EQ (0, world.opaque->losses);
        EXPECT_EQ (1, host->factories);
        EXPECT_EQ (1, host->handled);
        EXPECT_TRUE (host->discarded.empty ());
    }
}

// The write did not land, so the same request makes the reservation.
TEST (InstanceSpotFirstMessageStoreAnswer, AReservationThatDidNotLandIsSubmittedAgain)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.lose (&interrupted_location_store_t::reserves, 2, false, false);
    EXPECT_EQ (std::nullopt, host->ask ());
    EXPECT_EQ (0, world.opaque->losses);
    EXPECT_EQ (3, world.opaque->reserve_writes);
    EXPECT_EQ (1, host->factories);
    EXPECT_EQ (1, host->handled);
    EXPECT_TRUE (host->discarded.empty ());
}

TEST (InstanceSpotFirstMessageStoreAnswer, TheDeadlineEndsTheSubmissionsOfAReservation)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    // Every write of the reservation loses its answer. The repository repeats a write once.
    world.lose (&interrupted_location_store_t::reserves, 1000, false, false);
    world.hold (&interrupted_location_store_t::reserves);
    const auto first = host->submit ();
    ASSERT_TRUE (host->pump_until ([&] { return world.opaque->waiting.load () == 1; }));
    framework_instance_spot_activation_fixture::advance_activation_deadline (host->last_deadline)
      .get ();
    world.release ();
    EXPECT_NE (std::nullopt, host->finish (first));
    ASSERT_TRUE (host->pump_until ([&] { return host->discarded.size () == 1; }));
    EXPECT_EQ (2, world.opaque->reserve_writes);
    EXPECT_EQ (0, host->factories);
    EXPECT_EQ (0, host->handled);
}

// The Store answered that it wrote nothing, so there is nothing to watch.
TEST (InstanceSpotFirstMessageStoreAnswer, ARefusedReservationIsNotWatched)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.opaque->refuses = true;
    EXPECT_NE (std::nullopt, host->ask ());
    EXPECT_EQ (1, world.opaque->reserve_writes);
    EXPECT_TRUE (host->discarded.empty ());
    world.opaque->refuses = false;
    EXPECT_EQ (std::nullopt, host->ask ());
}

TEST (InstanceSpotFirstMessageStoreAnswer, OneCleanupWatchesEveryReservationOfASpot)
{
    using lease_access = rt::location_runtime_test_access_t;
    first_message_world_t world{true};
    rt::location_runtime_t runtime (*world.store, {}, "owner-host");
    runtime.renew_owner_lease_once ();
    const auto owner = runtime.current_owner_token ().value ();
    world.publish ("host", 1, owner);
    const auto watch = runtime.discarded_reservation_cleanup ();
    const auto leave = [&] (const std::string &id) {
        fw::discarded_reservation_t left;
        left.key = {fw::placement_object_kind_t::instance_spot, spot};
        left.authority_key = rt::spot_authority_key (spot);
        left.reservation_id = id;
        left.owner = owner;
        watch (std::move (left)).result ().value ();
    };
    const auto land_and_renew = [&] (const std::string &id) {
        auto attempt = std::make_shared<fw::object_reservation_attempt_t> ();
        attempt->reservation_id = id;
        world.reserve ("host", owner, std::move (attempt));
        lease_access::heartbeat (runtime, std::chrono::steady_clock::now ());
        lease_access::wait_heartbeat_followups (runtime);
        EXPECT_TRUE (world.missing ());
    };
    leave ("first");
    leave ("second");
    EXPECT_EQ (1u, lease_access::pending_discarded_cleanups (runtime));
    land_and_renew ("second");
    EXPECT_EQ (1u, lease_access::pending_discarded_cleanups (runtime));
    land_and_renew ("first");
    EXPECT_EQ (0u, lease_access::pending_discarded_cleanups (runtime));
    leave ("third");
    EXPECT_EQ (1u, lease_access::pending_discarded_cleanups (runtime));
}

// The write landed, but the node could not see it. The renewal of its lease deletes it.
TEST (InstanceSpotFirstMessageStoreAnswer, AnUnseenReservationIsDeletedByItsTarget)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.lose (&interrupted_location_store_t::reserves, 1, true, true);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->ask ());
    ASSERT_TRUE (world.opaque->applied);
    world.opaque->offline = false;
    EXPECT_EQ (0, host->factories);
    ASSERT_EQ (1u, host->discarded.size ());
    EXPECT_FALSE (host->discarded.front ().stored);
    // Until then the reservation holds the ID.
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->ask ());
    ASSERT_EQ (1u, host->discarded.size ());

    EXPECT_TRUE (world.renew (host->discarded.front (), host->owner));
    EXPECT_TRUE (world.missing ());
    EXPECT_EQ (std::nullopt, host->ask ());
    EXPECT_EQ (1, host->handled);
}

// Reading Missing does not prove that the submitted write is gone.
TEST (InstanceSpotFirstMessageStoreAnswer, AnUnknownReservationIsWatchedUntilItIsSettled)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.lose (&interrupted_location_store_t::reserves, 1, false, true);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->ask ());
    world.opaque->offline = false;
    ASSERT_EQ (1u, host->discarded.size ());
    const auto lost = host->discarded.front ();
    EXPECT_TRUE (world.missing ());
    EXPECT_FALSE (world.renew (lost, host->owner));

    // The cleanup leaves the reservation of a later request alone.
    world.hold (&interrupted_location_store_t::commits);
    const auto later = host->submit ();
    ASSERT_TRUE (host->pump_until ([&] { return world.opaque->waiting.load () == 1; }));
    EXPECT_FALSE (world.renew (lost, host->owner));
    EXPECT_EQ (fw::placement_allocation_state_t::reserved, world.authority ().allocation.state);
    world.release ();
    EXPECT_EQ (std::nullopt, host->finish (later));
    EXPECT_EQ (1u, host->discarded.size ());

    // The release of an ended owner is another rule (§6.1).
    auto next = host->owner;
    ++next.lease_generation;
    const auto ready = world.stored_record ();
    EXPECT_TRUE (world.renew (lost, next));
    EXPECT_EQ (ready, world.stored_record ());
    EXPECT_EQ (1, host->factories);
    EXPECT_EQ (1, host->handled);
}

TEST (InstanceSpotFirstMessageStoreAnswer, APausedOwnerEndsTheFirstRequestWithoutReselection)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    host->closed = true;
    auto reply = host->submit ();
    ASSERT_TRUE (
      host->pump_until ([&] { return reply.wait_for (0s) == std::future_status::ready; }));
    EXPECT_EQ (rt::protocol::pb::REQUEST_TERMINAL_RESULT_TERMINATED,
               reply.get ().header.terminal_result);
    EXPECT_EQ (rt::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
               reply.get ().header.failure_code);
    EXPECT_EQ (0, world.opaque->reserve_writes);
    EXPECT_EQ (0, host->factories);
}

TEST (InstanceSpotFirstMessageStoreAnswer, AStoppingHostRefusesTheFirstRequestBeforeReserve)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    host->seal->store (true);
    auto reply = host->submit ();
    ASSERT_TRUE (
      host->pump_until ([&] { return reply.wait_for (0s) == std::future_status::ready; }));
    EXPECT_EQ (rt::protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
               reply.get ().header.terminal_result);
    EXPECT_EQ (rt::protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED,
               reply.get ().header.failure_code);
    EXPECT_EQ (0, world.opaque->reserve_writes);
    EXPECT_EQ (0, host->factories);
}

TEST (InstanceSpotFirstMessageStoreAnswer, AStoppingHostCannotExcludeItsRunAfterAReadFailure)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.opaque->offline = true;
    host->seal->store (true);
    auto reply = host->submit ();
    ASSERT_TRUE (
      host->pump_until ([&] { return reply.wait_for (0s) == std::future_status::ready; }));
    EXPECT_EQ (rt::protocol::pb::REQUEST_TERMINAL_RESULT_TERMINATED,
               reply.get ().header.terminal_result);
    EXPECT_EQ (rt::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
               reply.get ().header.failure_code);
    EXPECT_EQ (0, world.opaque->reserve_writes);
    EXPECT_EQ (0, host->factories);
}

TEST (InstanceSpotFirstMessageStoreAnswer, AFactoryFailureIsAnApplicationReply)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    host->fail_factory = true;
    auto reply = host->submit ();
    ASSERT_TRUE (
      host->pump_until ([&] { return reply.wait_for (0s) == std::future_status::ready; }));
    EXPECT_EQ (rt::protocol::pb::REQUEST_TERMINAL_RESULT_OK, reply.get ().header.terminal_result);
    EXPECT_EQ (rt::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
               reply.get ().header.failure_code);
    EXPECT_EQ (1, host->factories);
    EXPECT_EQ (0, host->handled);
    EXPECT_TRUE (world.missing ());
}

TEST (InstanceSpotFirstMessageStoreAnswer, AnOldWatchLeavesTheNextOwnersReservationAlone)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.lose (&interrupted_location_store_t::reserves, 1, false, true);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->ask ());
    world.opaque->offline = false;
    ASSERT_EQ (1u, host->discarded.size ());
    const auto lost = host->discarded.front ();
    EXPECT_FALSE (world.renew (lost, host->owner));

    world.withdraw ("host", host->owner);
    world.end (host->owner);
    const auto next = world.start ("host", 2);
    ASSERT_NE (host->owner.lease_generation, next->owner.lease_generation);
    world.reserve ("host", next->owner, {}, 2);
    const auto creating = world.stored_record ();
    EXPECT_TRUE (world.renew (lost, next->owner));
    EXPECT_EQ (creating, world.stored_record ());
}

TEST (InstanceSpotFirstMessageStoreAnswer, AStoredReadyRecordWhoseAnswerIsLostRunsTheMessageOnce)
{
    for (const int losses : {1, 2}) {
        SCOPED_TRACE (losses);
        first_message_world_t world{true};
        const auto host = world.start ("host");
        world.lose (&interrupted_location_store_t::commits, losses, true, false);
        EXPECT_EQ (std::nullopt, host->ask ());
        EXPECT_TRUE (world.opaque->applied);
        EXPECT_EQ (0, world.opaque->losses);
        EXPECT_EQ (1, host->factories);
        EXPECT_EQ (1, host->handled);
        EXPECT_EQ (fw::placement_allocation_state_t::active, world.authority ().allocation.state);
    }
}

TEST (InstanceSpotFirstMessageStoreAnswer, RenewalPreservesReadyAfterLostReply)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.hold (&interrupted_location_store_t::commits);
    world.lose (&interrupted_location_store_t::commits, 2, true, false);
    const auto reply = host->submit ();
    ASSERT_TRUE (host->pump_until ([&] { return world.opaque->waiting.load () == 1; }));
    const auto creating = world.authority ();
    ASSERT_TRUE (creating.pending_creation);
    fw::discarded_reservation_t item;
    item.key = {fw::placement_object_kind_t::instance_spot, spot};
    item.authority_key = rt::spot_authority_key (spot);
    item.reservation_id = creating.pending_creation->reservation_id;
    item.owner = host->owner;
    item.stored = true;
    world.release ();
    EXPECT_EQ (std::nullopt, host->finish (reply));
    const auto ready = world.stored_record ();
    EXPECT_TRUE (world.renew (item, host->owner));
    EXPECT_EQ (ready, world.stored_record ());
    EXPECT_EQ (fw::placement_allocation_state_t::active, world.authority ().allocation.state);
}

TEST (InstanceSpotFirstMessageStoreAnswer, LocalDiscardPrecedesReservationRemoval)
{
    first_message_world_t world{true};
    const auto host = world.start ("host", 1, true);
    host->hold_discard ();
    const auto reply = host->submit ();
    ASSERT_TRUE (host->pump_until ([&] { return host->discarding.load (); }));
    EXPECT_TRUE (host->discarded.empty ());
    EXPECT_TRUE (world.authority ().pending_creation.has_value ());
    host->discard_gate->complete (fw::result_t<void>::success ());
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->finish (reply));
    EXPECT_TRUE (world.missing ());
}

// Location runtime §7.1, §10 (ZL-451): while the owner lease is live, transient failures of both
// the Ready commit and its recovery read retry until Ready without discarding the created Spot.
TEST (InstanceSpotFirstMessageStoreAnswer,
      ReadyCommitAndReadFailuresRetryUntilReadyWhileLeaseIsLive)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.hold (&interrupted_location_store_t::commits);
    world.lose (&interrupted_location_store_t::commits, 2, false, false);
    const auto first = host->submit ();
    ASSERT_TRUE (host->pump_until ([&] { return world.opaque->waiting.load () == 1; }));
    const auto second = host->join ();
    const auto third = host->join ();
    EXPECT_EQ (0, host->handled);
    world.release ();

    for (const auto &reply : {first, second, third})
        EXPECT_EQ (std::nullopt, host->finish (reply));
    EXPECT_EQ (0, world.opaque->losses);
    EXPECT_EQ (1, host->factories);
    EXPECT_EQ (3, host->handled);
    EXPECT_EQ ((std::vector<std::uint64_t>{1, 2, 3}), host->handled_order ());
    EXPECT_EQ (std::vector<bool>{true}, host->local_prepared_results);
    EXPECT_EQ (fw::placement_allocation_state_t::active, world.authority ().allocation.state);
}

TEST (InstanceSpotFirstMessageStoreAnswer, APrepareReadyFailureDiscardsReservationAndLocalSpot)
{
    first_message_world_t world{true};
    const auto host = world.start ("host", 1, true);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->ask ());
    EXPECT_EQ (1, host->factories);
    EXPECT_EQ (0, host->handled);
    EXPECT_EQ (std::vector<bool>{false}, host->local_prepared_results);
    EXPECT_TRUE (world.missing ());
    EXPECT_TRUE (host->discarded.empty ());

    EXPECT_EQ (std::nullopt, host->ask ());
    EXPECT_EQ (2, host->factories);
    EXPECT_EQ (1, host->handled);
    EXPECT_EQ (fw::placement_allocation_state_t::active, world.authority ().allocation.state);
}

// The Ready record is under way when the deadline passes, so the deadline ends the call of the
// caller only. The first message still runs, and before the message that waits behind it.
TEST (InstanceSpotFirstMessageStoreAnswer, ADeadlineAfterTheReadySubmissionDoesNotEndTheActivation)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.hold (&interrupted_location_store_t::commits);
    const auto first = host->submit ();
    const auto deadline = host->last_deadline;
    ASSERT_TRUE (host->pump_until ([&] { return world.opaque->waiting.load () == 1; }));
    framework_instance_spot_activation_fixture::advance_activation_deadline (deadline).get ();
    EXPECT_TRUE (host->discarded.empty ());
    EXPECT_EQ (fw::placement_allocation_state_t::reserved, world.authority ().allocation.state);
    EXPECT_EQ (0, host->handled);
    world.release ();
    EXPECT_TRUE (host->pump_until ([&] { return host->handled.load () == 1; }));
    EXPECT_EQ (fw::placement_allocation_state_t::active, world.authority ().allocation.state);
    (void) host->finish (first);
    EXPECT_EQ (std::nullopt, host->ask ());
    EXPECT_EQ (2, host->handled);
}

// Location runtime §7.1, §10 (ZL-451): when Ready was stored but both the reply and recovery reads
// are lost past the caller deadline, the first caller gets DeadlineExceeded, the Spot is kept, and
// once the Store recovers the queued messages run in order [first, second, third] on the same Spot.
TEST (InstanceSpotFirstMessageStoreAnswer, AnUnseenReadyRecordTimesOutCallerAndReusesSpotInOrder)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.lose (&interrupted_location_store_t::commits, 1, true, true);
    const auto first = host->submit ();
    const auto first_deadline = host->last_deadline;
    ASSERT_TRUE (host->pump_until ([&] { return world.opaque->offline.load (); }));
    EXPECT_EQ (0, host->handled);
    framework_instance_spot_activation_fixture::advance_activation_deadline (first_deadline).get ();
    host->expire_caller_requests ();
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, host->finish (first));

    const auto second = host->join ();
    const auto third = host->join ();
    world.opaque->offline.store (false, std::memory_order_release);
    const auto stored = world.authority ();
    EXPECT_EQ (fw::placement_allocation_state_t::active, stored.allocation.state);

    EXPECT_EQ (std::nullopt, host->finish (second));
    EXPECT_EQ (std::nullopt, host->finish (third));
    EXPECT_EQ (1, host->factories);
    EXPECT_EQ (3, host->handled);
    EXPECT_EQ ((std::vector<std::uint64_t>{1, 2, 3}), host->handled_order ());
    EXPECT_EQ (stored.object_generation, world.authority ().object_generation);
    EXPECT_TRUE (host->discarded.empty ());
}

// Location runtime §7.1, §10 (ZL-451): when the Store stays unreachable past the caller deadline
// before Ready lands, the caller gets DeadlineExceeded, the created Spot stays alive, and once the
// Store recovers Ready is committed and subsequent calls reuse the same Spot.
TEST (InstanceSpotFirstMessageStoreAnswer,
      DeadlineDuringStoreOutageBeforeReadyReusesSpotAfterRecovery)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.lose (&interrupted_location_store_t::commits, 1, false, true);
    const auto first = host->submit ();
    const auto first_deadline = host->last_deadline;
    ASSERT_TRUE (host->pump_until ([&] { return world.opaque->offline.load (); }));
    framework_instance_spot_activation_fixture::advance_activation_deadline (first_deadline).get ();
    host->expire_caller_requests ();
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, host->finish (first));
    EXPECT_EQ (1, host->factories);
    EXPECT_EQ (0, host->handled);

    world.opaque->offline.store (false, std::memory_order_release);
    ASSERT_TRUE (host->pump_until ([&] { return host->handled.load () == 1; }));
    EXPECT_EQ (fw::placement_allocation_state_t::active, world.authority ().allocation.state);
    EXPECT_EQ (std::nullopt, host->ask ());
    EXPECT_EQ (1, host->factories);
    EXPECT_EQ (2, host->handled);
    EXPECT_EQ ((std::vector<std::uint64_t>{1, 2}), host->handled_order ());
    EXPECT_EQ (std::vector<bool>{true}, host->local_prepared_results);
}

// Location runtime §7.1 (ZL-451): when Missing or another reservation is confirmed while Ready
// settlement is in flight, the local Spot is discarded and a late commit with the old fence fails.
TEST (InstanceSpotFirstMessageStoreAnswer,
      SupersededOrMissingAuthorityDiscardsSpotAndRejectsLateCommit)
{
    for (const bool replace_with_other : {false, true}) {
        SCOPED_TRACE (replace_with_other ? "other_reservation" : "missing");
        first_message_world_t world{true};
        const auto host = world.start ("host");
        // Lose the Ready commit reply and the first recovery read, then hold the second recovery
        // read so we prove settlement retries across transient read failures and discards the Spot
        // only when recovery readback confirms Missing or another reservation.
        world.opaque->read_gate = std::make_shared<gate_t> ();
        world.opaque->read_gate_skip.store (3, std::memory_order_release);
        world.lose (&interrupted_location_store_t::commits, 1, false, true);
        const auto first = host->submit ();
        ASSERT_TRUE (host->pump_until ([&] { return world.opaque->read_waiting.load () == 1; }));
        EXPECT_TRUE (host->local_prepared_results.empty ());
        const auto commits_before_readback = world.opaque->commit_attempts.load ();

        world.opaque->gate_reads.store (false, std::memory_order_release);
        world.opaque->offline.store (false, std::memory_order_release);
        const auto creating = world.authority ();
        ASSERT_TRUE (creating.pending_creation);
        fw::object_reservation_fence_t old_fence;
        old_fence.reservation_id = creating.pending_creation->reservation_id;
        old_fence.expected_store_version = creating.store_version;
        old_fence.object_generation = creating.object_generation;
        old_fence.authority_owner_generation = creating.authority_owner_generation;
        old_fence.target = creating.allocation.target;
        old_fence.capacity_bundle = creating.allocation.capacity_bundle;

        ASSERT_TRUE (std::holds_alternative<fw::object_aborted_t> (
          world.store->abort ({{fw::placement_object_kind_t::instance_spot, spot}, old_fence})
            .result ()
            .value ()));
        std::string other_reservation_id;
        if (replace_with_other) {
            const auto other_owner = world.claim ("owner-other");
            world.publish ("other", 1, other_owner);
            world.reserve ("other", other_owner);
            other_reservation_id = world.authority ().pending_creation->reservation_id;
        }
        world.opaque->read_gate->complete (fw::result_t<void>::success ());

        EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->finish (first));
        EXPECT_EQ (commits_before_readback, world.opaque->commit_attempts.load ());
        EXPECT_EQ (0, host->handled);
        EXPECT_EQ (std::vector<bool>{false}, host->local_prepared_results);
        if (replace_with_other) {
            const auto current = world.authority ();
            ASSERT_TRUE (current.pending_creation);
            EXPECT_EQ (other_reservation_id, current.pending_creation->reservation_id);
        } else {
            EXPECT_TRUE (world.missing ());
        }

        // A late commit carrying the discarded reservation fence must be rejected by CAS/fence.
        const auto late =
          world.store->commit ({{fw::placement_object_kind_t::instance_spot, spot}, old_fence, {}})
            .result ()
            .value ();
        EXPECT_FALSE (std::holds_alternative<fw::object_committed_t> (late));
        EXPECT_FALSE (std::holds_alternative<fw::object_already_committed_t> (late));
    }
}

// Location runtime §7.1 (ZL-451): receiving STALE when our own Creating reservation is still stored
// retries Ready settlement to completion.
TEST (InstanceSpotFirstMessageStoreAnswer, StaleCommitWithOwnCreatingRetriesToReady)
{
    class stale_once_repository_t final : public rt::in_memory_location_repository_t
    {
      public:
        fw::task_t<fw::object_commit_result_t>
        commit_core (fw::object_commit_request_t request,
                     std::stop_token cancellation = {},
                     std::chrono::system_clock::time_point operation_deadline = {}) override
        {
            ++commit_calls;
            if (stale_once.exchange (false))
                co_return fw::object_commit_result_t{fw::object_commit_stale_t{}};
            co_return co_await rt::in_memory_location_repository_t::commit_core (
              std::move (request), cancellation, operation_deadline);
        }

        std::atomic_bool stale_once{true};
        std::atomic_int commit_calls{0};
    };

    auto repo = std::make_shared<stale_once_repository_t> ();
    repo->configure_release_wait (5s);
    const auto owner = std::get<fw::owner_lease_claimed_t> (
                         repo->claim_owner_lease ("owner-host", 1h).result ().value ())
                         .token;
    fw::mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = mesh;
    descriptor.rid = zlink::routing_id_t::from ("host");
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7101";
    descriptor.security_identity = "host";
    descriptor.owner_id = owner.owner_id;
    descriptor.lease_generation = owner.lease_generation;
    descriptor.object_role = fw::object_role_t::server;
    descriptor.state = fw::framework_runtime_state_t::serving;
    for (const auto *type : {"other", room}) {
        descriptor.object_capabilities.push_back ({fw::placement_object_kind_t::instance_spot, type,
                                                   fw::maintenance_policy_kind_t::recreate, false,
                                                   0});
        descriptor.capacity.spot_types.push_back (
          {fw::placement_object_kind_t::instance_spot, type, {0, 0, 0}});
    }
    ASSERT_EQ (fw::location_write_status_t::stored,
               repo->update_mesh_node (descriptor, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);
    first_message_host_t host{repo, "host", 1, owner};

    EXPECT_EQ (std::nullopt, host.ask ());
    EXPECT_EQ (2, repo->commit_calls.load ());
    EXPECT_EQ (1, host.factories);
    EXPECT_EQ (1, host.handled);
    const auto authority = std::get<fw::authority_snapshot_t> (
      repo->read_authority (rt::spot_authority_key (spot)).result ().value ());
    EXPECT_EQ (fw::placement_allocation_state_t::active, authority.allocation.state);
}

// Location runtime §7.1 (ZL-451): losing the owner lease stops Ready retry immediately, discards
// the local Spot, and leaves cleanup to the existing tracker without creating a new path.
TEST (InstanceSpotFirstMessageStoreAnswer, LeaseLossStopsReadyRetryImmediately)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.opaque->read_gate = std::make_shared<gate_t> ();
    world.opaque->read_gate_skip.store (3, std::memory_order_release);
    world.lose (&interrupted_location_store_t::commits, 1, false, true);
    const auto first = host->submit ();
    ASSERT_TRUE (host->pump_until ([&] { return world.opaque->offline.load (); }));
    ASSERT_TRUE (host->pump_until ([&] { return world.opaque->read_waiting.load () == 1; }));
    const auto reads_at_lease_loss = world.opaque->read_attempts.load ();
    const auto commits_at_lease_loss = world.opaque->commit_attempts.load ();

    // Ending the lease must stop settlement immediately even while the recovery read is still held.
    host->end_lease ();
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->finish (first));
    EXPECT_EQ (0, host->handled);
    EXPECT_EQ (std::vector<bool>{false}, host->local_prepared_results);
    EXPECT_EQ (1u, host->cleaned_attempt_count ());
    EXPECT_EQ (1u, host->discarded.size ());

    // Releasing the held recovery read after lease loss must not trigger another read or commit.
    world.opaque->gate_reads.store (false, std::memory_order_release);
    world.opaque->offline.store (false, std::memory_order_release);
    world.opaque->read_gate->complete (fw::result_t<void>::success ());
    host->pump_once ();
    EXPECT_EQ (reads_at_lease_loss, world.opaque->read_attempts.load ());
    EXPECT_EQ (commits_at_lease_loss, world.opaque->commit_attempts.load ());
}

// Location runtime §7.1, Host relocation §14 (ZL-451): starting shutdown with a future deadline
// does not stop an accepted Ready settlement, while reaching the shutdown stop token stops it.
TEST (InstanceSpotFirstMessageStoreAnswer,
      ShutdownDeadlineStopsReadyRetryWhileShutdownStartContinues)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.lose (&interrupted_location_store_t::commits, 1, false, true);
    const auto first = host->submit ();
    ASSERT_TRUE (host->pump_until ([&] { return world.opaque->offline.load (); }));

    // Starting shutdown with a future deadline must NOT stop the already-accepted settlement.
    host->request_shutdown (std::chrono::steady_clock::now () + 60s);
    const auto reads_before = world.opaque->read_attempts.load ();
    ASSERT_TRUE (
      host->pump_until ([&] { return world.opaque->read_attempts.load () > reads_before; }));
    EXPECT_TRUE (host->local_prepared_results.empty ());

    // Reaching the shutdown stop token stops settlement immediately and records cleanup.
    host->stop_shutdown_now ();
    const auto error = host->finish (first);
    ASSERT_TRUE (error.has_value ());
    EXPECT_TRUE (*error == fw::framework_error_kind_t::shutting_down
                 || *error == fw::framework_error_kind_t::unavailable);
    EXPECT_EQ (0, host->handled);
    EXPECT_EQ (std::vector<bool>{false}, host->local_prepared_results);
    EXPECT_EQ (1u, host->cleaned_attempt_count ());
    EXPECT_EQ (1u, host->discarded.size ());
}

// A reservation whose release is not confirmed holds the ID until the node deletes it.
TEST (InstanceSpotFirstMessageStoreAnswer, AnUnconfirmedReleaseOfAReservationIsRepeated)
{
    first_message_world_t world{true};
    const auto host = world.start ("host", 1, true);
    host->on_prepare_ready_failure = [&] {
        world.opaque->offline.store (true, std::memory_order_release);
    };
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->ask ());
    world.opaque->offline.store (false, std::memory_order_release);
    EXPECT_EQ (fw::placement_allocation_state_t::reserved, world.authority ().allocation.state);
    ASSERT_EQ (1u, host->discarded.size ());
    EXPECT_TRUE (host->discarded.front ().stored);

    EXPECT_TRUE (world.renew (host->discarded.front (), host->owner));
    EXPECT_TRUE (world.missing ());
    EXPECT_EQ (0, host->handled);
    EXPECT_EQ (std::nullopt, host->ask ());
}

// Location runtime §3.4: Creating names the reservation and nothing else. Every language writes this
// form, and a record with another form is unreadable. Nothing is created over it.
TEST (InstanceSpotFirstMessageRecord, AReservationNamesOnlyItsReservationId)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.reserve ("host", host->owner);
    const auto creating = world.authority ();
    ASSERT_TRUE (creating.pending_creation);
    const auto &reservation = creating.pending_creation->reservation_id;
    ASSERT_FALSE (reservation.empty ());
    const auto text = world.stored_record ();
    const auto written = R"("pendingCreation":{"reservationId":")" + reservation + R"("})";
    EXPECT_NE (std::string::npos, text.find (written)) << text;

    // The reader takes the same letters from another language.
    world.replace_record (nlohmann::json::parse (text).dump ());
    EXPECT_EQ (reservation, world.authority ().pending_creation->reservation_id);
}

TEST (InstanceSpotFirstMessageRecord, AReservationWithAnotherFormIsUnreadable)
{
    namespace fields = rt::location_record_fields;
    std::vector<std::pair<std::string, nlohmann::json>> other_forms;
    other_forms.emplace_back (fields::requestContentReference, "zlr-01");
    other_forms.emplace_back (fields::requestSha256, std::string (64, '0'));
    other_forms.emplace_back (fields::requestEncodedSize, 1);
    other_forms.emplace_back ("other", "legacy");
    other_forms.emplace_back (fields::reservationId, 7);
    other_forms.emplace_back (fields::reservationId, nullptr);
    for (const auto &[field, value] : other_forms) {
        SCOPED_TRACE (field + "=" + value.dump ());
        first_message_world_t world{true};
        const auto host = world.start ("host");
        world.reserve ("host", host->owner);
        auto record = nlohmann::json::parse (world.stored_record ());
        record.at (fields::pendingCreation)[field] = value;
        world.replace_record (record.dump ());

        const auto read = world.store->read_authority (rt::spot_authority_key (spot)).result ();
        ASSERT_FALSE (read);
        EXPECT_EQ (fw::framework_error_kind_t::data_lost, read.error_kind ());
        EXPECT_EQ (fw::framework_error_kind_t::data_lost, host->ask ());
        EXPECT_EQ (0, host->factories);
        EXPECT_EQ (0, host->handled);
    }
}

TEST (InstanceSpotFirstMessageStoreAnswer, InitialAuthorityReadReturnsChannelErrorReply)
{
    first_message_world_t world{true};
    const auto host = world.start ("host");
    world.opaque->offline = true;
    auto reply = host->submit ();
    ASSERT_TRUE (
      host->pump_until ([&] { return reply.wait_for (0s) == std::future_status::ready; }));
    const auto answer = reply.get ();
    EXPECT_EQ (rt::protocol::pb::REQUEST_TERMINAL_RESULT_OK, answer.header.terminal_result);
    EXPECT_EQ (rt::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED, answer.header.failure_code);
    EXPECT_EQ (std::optional{fw::framework_error_kind_t::unavailable}, answer.channel_error_kind);
    EXPECT_FALSE (answer.channel_error_message.empty ());
    EXPECT_EQ (0, world.opaque->reserve_writes);
    EXPECT_EQ (0, host->factories);
    EXPECT_EQ (0, host->handled);

    world.opaque->offline = false;
    EXPECT_EQ (std::nullopt, host->ask ());
    EXPECT_EQ (1, host->factories);
    EXPECT_EQ (1, host->handled);
}

// Location runtime §7.1: an unavailable ended-reservation release ends with a channel error reply.
TEST (InstanceSpotFirstMessageStoreAnswer, ReleaseEndedReservationFailureReturnsChannelErrorReply)
{
    first_message_world_t world{true};
    const auto old = world.start ("old");
    const auto next = world.start ("next");
    ASSERT_EQ (std::nullopt, old->ask ());

    world.opaque->authority_reads = 0;
    world.opaque->fail_authority_read_at = 2;
    auto reply = next->submit ();
    ASSERT_TRUE (
      next->pump_until ([&] { return reply.wait_for (0s) == std::future_status::ready; }));
    const auto answer = reply.get ();
    EXPECT_EQ (rt::protocol::pb::REQUEST_TERMINAL_RESULT_OK, answer.header.terminal_result);
    EXPECT_EQ (rt::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED, answer.header.failure_code);
    EXPECT_EQ (std::optional{fw::framework_error_kind_t::unavailable}, answer.channel_error_kind);
    EXPECT_FALSE (answer.channel_error_message.empty ());
    EXPECT_EQ (2, world.opaque->authority_reads);
    EXPECT_EQ (0, next->factories);
    EXPECT_EQ (0, next->handled);
}

// Location runtime §7.1: an unavailable refreshed authority read ends with a channel error reply.
TEST (InstanceSpotFirstMessageStoreAnswer, RefreshedAuthorityReadFailureReturnsChannelErrorReply)
{
    first_message_world_t world{true};
    const auto old = world.start ("old");
    const auto next = world.start ("next");
    ASSERT_EQ (std::nullopt, old->ask ());

    world.opaque->authority_reads = 0;
    world.opaque->fail_authority_read_at = 3;
    auto reply = next->submit ();
    ASSERT_TRUE (
      next->pump_until ([&] { return reply.wait_for (0s) == std::future_status::ready; }));
    const auto answer = reply.get ();
    EXPECT_EQ (rt::protocol::pb::REQUEST_TERMINAL_RESULT_OK, answer.header.terminal_result);
    EXPECT_EQ (rt::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED, answer.header.failure_code);
    EXPECT_EQ (std::optional{fw::framework_error_kind_t::unavailable}, answer.channel_error_kind);
    EXPECT_FALSE (answer.channel_error_message.empty ());
    EXPECT_EQ (3, world.opaque->authority_reads);
    EXPECT_EQ (0, next->factories);
    EXPECT_EQ (0, next->handled);
}
} // namespace
