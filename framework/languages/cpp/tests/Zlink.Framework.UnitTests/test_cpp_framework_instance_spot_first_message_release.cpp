/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/location_reclaim_clock.hpp"
#include "runtime/host/runtime_failure_collector.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/provider_relocation_repository.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

// Location runtime §6.1, §7.1 and §10: what happens to the stored first message of an Instance Spot
// when its owner ends, when a request is refused, and when a Store answer is lost.
namespace
{
using namespace std::chrono_literals;
namespace fw = zlink::framework;
namespace rt = fw::runtime;
namespace host = rt::host;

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

class message_store_t final : public fw::relocation_store_t
{
  public:
    fw::task_t<fw::blob_put_result_t> put (fw::blob_reference_t reference,
                                           std::span<const std::byte> payload,
                                           std::chrono::milliseconds retention) override
    {
        const auto stored = co_await _inner.put (reference, payload, retention);
        {
            const std::lock_guard lock (_mutex);
            _references.insert (reference.value);
        }
        if (on_put)
            on_put ();
        co_return stored;
    }

    fw::task_t<fw::blob_read_result_t> read (fw::blob_reference_t reference) override
    {
        return _inner.read (std::move (reference));
    }

    fw::task_t<fw::blob_renew_result_t> renew (fw::blob_reference_t reference,
                                               std::chrono::milliseconds retention) override
    {
        return _inner.renew (std::move (reference), retention);
    }

    fw::task_t<void> erase (fw::blob_reference_t reference) override
    {
        {
            const std::lock_guard lock (_mutex);
            ++_removals[reference.value];
        }
        if (on_erase)
            co_await on_erase (reference.value);
        co_await _inner.erase (reference);
        const std::lock_guard lock (_mutex);
        _references.erase (reference.value);
    }

    std::set<std::string> references () const
    {
        const std::lock_guard lock (_mutex);
        return _references;
    }

    int removals (const std::string &reference) const
    {
        const std::lock_guard lock (_mutex);
        const auto found = _removals.find (reference);
        return found == _removals.end () ? 0 : found->second;
    }

    std::function<void ()> on_put;
    std::function<fw::task_t<void> (std::string)> on_erase;

  private:
    rt::in_memory_relocation_store_t _inner;
    mutable std::mutex _mutex;
    std::set<std::string> _references;
    std::map<std::string, int> _removals;
};

// Holds every removal of a stored message. A product that waits for one goes on after the budget and
// finds that the removal is no longer held, so its test fails instead of stopping.
class held_removal_t
{
  public:
    explicit held_removal_t (message_store_t &messages)
    {
        messages.on_erase = [gate = _gate] (std::string) -> fw::task_t<void> {
            co_await gate->task ();
        };
        _budget = std::jthread ([this] (std::stop_token stop) {
            std::mutex mutex;
            std::unique_lock lock (mutex);
            std::condition_variable_any ended;
            if (!ended.wait_for (lock, stop, wait_budget, [] { return false; })
                && !stop.stop_requested ())
                release ();
        });
    }

    ~held_removal_t ()
    {
        _budget = std::jthread ();
        release ();
    }

    bool holding () const { return !_gate->task ().await_ready (); }

    void release () { (void) _gate->complete (fw::result_t<void>::success ()); }

  private:
    std::shared_ptr<fw::task_completion_source_t<void>> _gate =
      std::make_shared<fw::task_completion_source_t<void>> ();
    std::jthread _budget;
};

fw::task_t<void> refuse_removal (std::string)
{
    throw store_failure ();
    co_return;
}

// Loses the answers of one write, and optionally stays unreachable after that.
class interrupted_location_store_t final : public fw::location_store_t
{
  public:
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        if (offline)
            throw store_failure ();
        if (_unread > 0) {
            --_unread;
            throw store_failure ();
        }
        co_return co_await _inner.read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        if (offline)
            throw store_failure ();
        if (losses > 0 && loses && loses (request)) {
            --losses;
            if (std::exchange (applies, false))
                applied = std::holds_alternative<fw::store_write_applied_t> (
                  co_await _inner.write (request));
            // The answer and the read that would settle it are both lost.
            if (stays_offline)
                offline = true;
            else
                ++_unread;
            throw store_failure ();
        }
        co_return co_await _inner.write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        if (offline)
            throw store_failure ();
        co_return co_await _inner.scan (std::move (request));
    }

    static bool reserves (const fw::store_write_request_t &request)
    {
        return puts (request) && conditioned_on_missing (request);
    }

    static bool commits (const fw::store_write_request_t &request)
    {
        return puts (request) && !conditioned_on_missing (request);
    }

    static bool releases (const fw::store_write_request_t &request)
    {
        return std::ranges::any_of (request.mutations, [] (const auto &mutation) {
            const auto *deleted = std::get_if<fw::store_delete_t> (&mutation);
            return deleted && deleted->key.value == authority_key ();
        });
    }

    std::function<bool (const fw::store_write_request_t &)> loses;
    int losses = 0;
    bool applies = false;
    bool applied = false;
    bool stays_offline = false;
    bool offline = false;

  private:
    static std::string authority_key ()
    {
        return std::string ("authority") + '\0' + "spot" + '\0' + spot;
    }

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

    rt::in_memory_location_store_t _inner;
    int _unread = 0;
};

struct answer_t
{
    rt::foundation::operation_terminal_t terminal;
    rt::protocol::reply_header_t header;

    // Empty when the request succeeded.
    std::optional<fw::framework_error_kind_t> error () const
    {
        if (terminal != rt::foundation::operation_terminal_t::completed)
            return fw::framework_error_kind_t::deadline_exceeded;
        if (header.terminal_result
            == static_cast<std::uint32_t> (rt::protocol::pb::REQUEST_TERMINAL_RESULT_OK))
            return std::nullopt;
        return rt::messaging::request_failure_mapper_t{}
          .reply_header_exception (header.terminal_result, header.failure_code, "first message")
          .kind ();
    }
};

class first_message_host_t
{
  public:
    first_message_host_t (std::shared_ptr<fw::location_repository_t> store,
                          std::shared_ptr<rt::stateful::relocation_store_port_t> messages,
                          std::string rid,
                          std::uint64_t lifecycle,
                          fw::location_owner_token_t token) :
        owner (std::move (token)), _rid (zlink::routing_id_t::from (rid)), _lifecycle (lifecycle)
    {
        _target = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
          .mesh = {.descriptor = {.mesh_name = mesh,
                                  .node_routing_id = _rid.to_bytes (),
                                  .lifecycle_generation = lifecycle,
                                  .descriptor_revision = 1,
                                  .advertised_endpoint = "tcp://127.0.0.1:0"},
                   .runtime_failures = std::make_shared<rt::runtime_failure_collector_t> ()}});
        _target->configure_instance_spot_operations (
          std::move (store), std::move (messages), [this] { return owner; },
          host::instance_spot_activation_materializer_t{
            [this] (const auto &, const auto &, auto &) -> fw::task_t<bool> {
                ++factories;
                co_return true;
            },
            [this] (auto, auto,
                    auto accept_activation) -> fw::task_t<host::instance_spot_activation_result_t> {
                if (refusal) {
                    const auto failure =
                      rt::messaging::request_failure_mapper_t{}.target_failure_reply (*refusal);
                    co_return host::instance_spot_activation_result_t{
                      failure->terminal_result, failure->failure_code, std::nullopt};
                }
                accept_activation ();
                const auto wait = held;
                ++handled;
                if (wait)
                    co_await wait->task ();
                co_return host::instance_spot_activation_result_t{
                  static_cast<std::uint32_t> (rt::protocol::pb::REQUEST_TERMINAL_RESULT_OK),
                  static_cast<std::uint32_t> (rt::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED),
                  rt::protocol::application_payload_t{"reply", "application/json", {'1'}}};
            }});
        _target->start ();
    }

    ~first_message_host_t ()
    {
        release_handler ();
        _target->close ();
    }

    std::shared_future<answer_t> submit (std::string stable_type = room)
    {
        const auto deadline = std::chrono::duration_cast<std::chrono::milliseconds> (
          (std::chrono::system_clock::now () + wait_budget).time_since_epoch ());
        const auto operation = ++_operation;
        const rt::protocol::instance_spot_activation_header_t request{
          {_rid.to_bytes (), _lifecycle, spot, mesh, std::move (stable_type), "1",
           static_cast<std::uint64_t> (deadline.count ())},
          _lifecycle,
          _rid.to_bytes (),
          std::nullopt,
          true,
          {_lifecycle, operation},
          operation,
          false};
        auto reply = std::make_shared<std::promise<answer_t>> ();
        auto result = reply->get_future ().share ();
        EXPECT_TRUE (
          _target
            ->activate_instance_spot_remote (
              _rid, request, std::nullopt,
              rt::protocol::application_payload_t{"probe", "application/json", {1}},
              std::chrono::duration_cast<std::chrono::milliseconds> (wait_budget),
              [reply] (auto terminal, auto header, auto) { reply->set_value ({terminal, header}); })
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
        held = std::make_shared<fw::task_completion_source_t<void>> ();
        const auto before = handled.load ();
        auto reply = submit ();
        EXPECT_TRUE (pump_until ([&] { return handled.load () != before; }));
        return reply;
    }

    // What a restarted host does before it serves.
    fw::result_t<std::size_t> recover ()
    {
        return _target->recover_instance_spot_activations ().result ();
    }

    void release_handler ()
    {
        if (const auto wait = std::exchange (held, {}))
            wait->complete (fw::result_t<void>::success ());
    }

    fw::location_owner_token_t owner;
    std::atomic_int factories{0};
    std::atomic_int handled{0};
    std::shared_ptr<fw::task_completion_source_t<void>> held;
    // Ends an activation with this failure before its handler accepts the message.
    std::optional<fw::framework_error_kind_t> refusal;

  private:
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
        store->configure_reclaim_margin (5s);
        clock.bind (*store);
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
                                                 std::uint64_t lifecycle = 1)
    {
        const auto owner = claim ("owner-" + rid);
        publish (rid, lifecycle, owner);
        return std::make_unique<first_message_host_t> (store, relocations, rid, lifecycle, owner);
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

    // A reservation and its stored message, left behind by an earlier process of the same node.
    std::string leave_reservation (const std::string &rid)
    {
        const auto owner = claim ("previous-" + rid);
        publish (rid, 1, owner);
        const auto message =
          relocations->put ({1}, 24h, std::chrono::steady_clock::now () + wait_budget).reference;
        seed (rid, owner, false, message);
        withdraw (rid, owner);
        end (owner);
        return message;
    }

    // A record that another process left behind. By default its message is not stored any more.
    void seed (const std::string &rid,
               const fw::location_owner_token_t &owner,
               bool ready,
               const std::string &message = lost_message)
    {
        fw::object_reserve_request_t request;
        request.key = {fw::placement_object_kind_t::instance_spot, spot};
        request.intent.stable_type = room;
        request.intent.request_content_reference = message;
        request.intent.request_encoded_size = 1;
        request.target = {mesh, fw::node_rid_t::from_string (rid), 1, owner};
        request.capacity_bundle = {
          0, 1,
          fw::spot_type_capacity_delta_t{fw::placement_object_kind_t::instance_spot, room, 1}};
        rt::instance_spot_authority_payload_t payload{
          .state = rt::instance_spot_authority_state_t::cold_activating,
          .stable_type = room,
          .spot_id = spot,
          .owner_id = owner.owner_id,
          .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
          .mesh_name = mesh,
          .node_rid = request.target.node_rid,
          .node_generation = 1};
        request.creating_payload = rt::encode_instance_spot_authority_payload (payload);
        const auto reserved = store->reserve (request).result ().value ();
        ASSERT_TRUE (std::holds_alternative<fw::object_reserved_t> (reserved));
        if (!ready)
            return;
        payload.state = rt::instance_spot_authority_state_t::ready;
        payload.activation_recovery = rt::activation_recovery_pointer_t{
          .reference = message, .encoded_size = 1, .inbox_sequence = 1};
        ASSERT_TRUE (std::holds_alternative<fw::object_committed_t> (
          store
            ->commit ({request.key, std::get<fw::object_reserved_t> (reserved).fence,
                       rt::encode_instance_spot_authority_payload (payload)})
            .result ()
            .value ()));
    }

    // The new owner token of a process that lost its lease and got it again.
    void replace_token (first_message_host_t &host, const std::string &rid)
    {
        withdraw (rid, host.owner);
        end (host.owner);
        host.owner = claim (host.owner.owner_id);
        publish (rid, 1, host.owner);
    }

    bool eventually (const std::function<bool ()> &done) const
    {
        const auto until = std::chrono::steady_clock::now () + wait_budget;
        while (!done ()) {
            if (std::chrono::steady_clock::now () >= until)
                return false;
            std::this_thread::yield ();
        }
        return true;
    }

    static constexpr auto lost_message = "zlr-00000000000000000000000000000001";
    std::shared_ptr<interrupted_location_store_t> opaque =
      std::make_shared<interrupted_location_store_t> ();
    std::shared_ptr<fw::location_repository_t> store;
    std::shared_ptr<message_store_t> messages = std::make_shared<message_store_t> ();
    std::shared_ptr<rt::stateful::relocation_store_port_t> relocations =
      std::make_shared<rt::stateful::public_relocation_store_adapter_t> (
        std::make_shared<rt::provider_relocation_repository_t> (*messages));
    fw::location_reclaim_test_access_t clock;
};

class FirstMessageRelease : public ::testing::TestWithParam<bool>
{
  protected:
    first_message_world_t world{GetParam ()};
};

// The old host still runs its handler, but its lease has ended. The ID is free after the release
// wait, and the late end of that handler does not touch what the new incarnation stored.
TEST_P (FirstMessageRelease, AnUnfinishedFirstMessageDoesNotKeepTheId)
{
    const auto old = world.start ("old");
    const auto next = world.start ("next");
    const auto first = old->hold ();
    const auto left = world.authority ();
    ASSERT_EQ (1u, world.messages->references ().size ());
    const auto kept = *world.messages->references ().begin ();

    // A live owner keeps its record, whatever time passes.
    world.clock.advance (release_wait);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, next->ask ());
    world.end (old->owner);
    for (int refusal = 0; refusal != 3; ++refusal) {
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, next->ask ());
        EXPECT_EQ (left.store_version, world.authority ().store_version);
        EXPECT_EQ (std::set{kept}, world.messages->references ());
    }
    EXPECT_EQ (0, next->factories);

    world.clock.advance (release_wait);
    const auto second = next->hold ();
    const auto created = world.authority ();
    EXPECT_GT (created.object_generation, left.object_generation);
    EXPECT_EQ (1, next->factories);
    ASSERT_TRUE (world.eventually ([&] { return !world.messages->references ().contains (kept); }));
    const auto stored = world.messages->references ();
    EXPECT_EQ (1u, stored.size ());

    old->release_handler ();
    EXPECT_TRUE (old->finish (first).has_value ());
    EXPECT_EQ (created.store_version, world.authority ().store_version);
    EXPECT_EQ (created.payload, world.authority ().payload);
    EXPECT_EQ (stored, world.messages->references ());

    next->release_handler ();
    EXPECT_EQ (std::nullopt, next->finish (second));
    EXPECT_EQ (created.object_generation, world.authority ().object_generation);
    // The interrupted message never ran again.
    EXPECT_EQ (1, old->handled);
    EXPECT_EQ (1, next->handled);
    EXPECT_TRUE (world.eventually ([&] { return world.messages->references ().empty (); }));
}

TEST_P (FirstMessageRelease, AFailedRemovalDoesNotFailTheRequest)
{
    const auto old = world.start ("old");
    const auto next = world.start ("next");
    (void) old->hold ();
    const auto kept = *world.messages->references ().begin ();
    world.end (old->owner);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, next->ask ());
    world.clock.advance (release_wait);
    world.messages->on_erase = [kept] (std::string reference) -> fw::task_t<void> {
        if (reference == kept)
            throw store_failure ();
        co_return;
    };

    EXPECT_EQ (std::nullopt, next->ask ());
    EXPECT_EQ (1, world.messages->removals (kept));
    EXPECT_EQ (std::set{kept}, world.messages->references ());
}

TEST_P (FirstMessageRelease, ARemovalThatDoesNotEndDoesNotHoldTheRequest)
{
    const auto old = world.start ("old");
    const auto next = world.start ("next");
    (void) old->hold ();
    const auto kept = *world.messages->references ().begin ();
    world.end (old->owner);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, next->ask ());
    world.clock.advance (release_wait);
    const auto stalled = std::make_shared<fw::task_completion_source_t<void>> ();
    world.messages->on_erase = [kept, stalled] (std::string reference) -> fw::task_t<void> {
        if (reference == kept)
            co_await stalled->task ();
    };

    EXPECT_EQ (std::nullopt, next->ask ());
    EXPECT_EQ (1, world.messages->removals (kept));
    EXPECT_EQ (std::set{kept}, world.messages->references ());
    stalled->complete (fw::result_t<void>::success ());
    EXPECT_TRUE (world.eventually ([&] { return world.messages->references ().empty (); }));
}

// The message of the request itself is removed under the same rule once it was handled.
TEST_P (FirstMessageRelease, AFailedRemovalOfAHandledMessageDoesNotFailTheRequest)
{
    const auto host = world.start ("host");
    world.messages->on_erase = refuse_removal;

    EXPECT_EQ (std::nullopt, host->ask ());
    const auto kept = world.messages->references ();
    ASSERT_EQ (1u, kept.size ());
    EXPECT_EQ (1, world.messages->removals (*kept.begin ()));
    EXPECT_EQ (1, host->handled);
}

TEST_P (FirstMessageRelease, ARemovalOfAHandledMessageThatDoesNotEndDoesNotHoldTheRequest)
{
    const auto host = world.start ("host");
    held_removal_t removal (*world.messages);

    EXPECT_EQ (std::nullopt, host->ask ());
    EXPECT_TRUE (removal.holding ()) << "The request waited for the removal";
    EXPECT_EQ (1u, world.messages->references ().size ());
    EXPECT_EQ (1, host->handled);
    removal.release ();
    EXPECT_TRUE (world.eventually ([&] { return world.messages->references ().empty (); }));
}

// The activation ends before its handler accepts the message. Its record is released and the
// caller gets that failure, whatever happens to the stored message.
TEST_P (FirstMessageRelease, AFailedRemovalDoesNotReplaceTheFailureOfAnActivation)
{
    const auto host = world.start ("host");
    host->refusal = fw::framework_error_kind_t::not_found;
    world.messages->on_erase = refuse_removal;

    EXPECT_EQ (fw::framework_error_kind_t::not_found, host->ask ());
    EXPECT_TRUE (world.missing ());
    const auto kept = world.messages->references ();
    ASSERT_EQ (1u, kept.size ());
    EXPECT_EQ (1, world.messages->removals (*kept.begin ()));
    EXPECT_EQ (0, host->handled);
}

TEST_P (FirstMessageRelease, ARemovalThatDoesNotEndDoesNotHoldTheFailureOfAnActivation)
{
    const auto host = world.start ("host");
    host->refusal = fw::framework_error_kind_t::not_found;
    held_removal_t removal (*world.messages);

    EXPECT_EQ (fw::framework_error_kind_t::not_found, host->ask ());
    EXPECT_TRUE (removal.holding ()) << "The request waited for the removal";
    EXPECT_TRUE (world.missing ());
    removal.release ();
    EXPECT_TRUE (world.eventually ([&] { return world.messages->references ().empty (); }));
}

TEST_P (FirstMessageRelease, AFailedRemovalDoesNotStopTheRecovery)
{
    const auto message = world.leave_reservation ("same");
    const auto host = world.start ("same", 2);
    world.messages->on_erase = refuse_removal;

    const auto recovered = host->recover ();
    EXPECT_TRUE (recovered) << (recovered.error () ? recovered.error ()->what () : "");
    EXPECT_TRUE (world.missing ());
    EXPECT_EQ (1, world.messages->removals (message));
    EXPECT_EQ (std::set{message}, world.messages->references ());
}

TEST_P (FirstMessageRelease, ARemovalThatDoesNotEndDoesNotHoldTheRecovery)
{
    const auto message = world.leave_reservation ("same");
    const auto host = world.start ("same", 2);
    held_removal_t removal (*world.messages);

    EXPECT_TRUE (host->recover ());
    EXPECT_TRUE (removal.holding ()) << "The recovery waited for the removal";
    EXPECT_TRUE (world.missing ());
    EXPECT_EQ (1, world.messages->removals (message));
    removal.release ();
    EXPECT_TRUE (world.eventually ([&] { return world.messages->references ().empty (); }));
}

TEST_P (FirstMessageRelease, AnotherTypeDoesNotReleaseTheRecord)
{
    const auto old = world.start ("old");
    const auto next = world.start ("next");
    (void) old->hold ();
    const auto left = world.authority ();
    const auto kept = world.messages->references ();
    world.end (old->owner);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, next->ask ());
    world.clock.advance (release_wait);

    EXPECT_EQ (fw::framework_error_kind_t::type_mismatch, next->ask ("other"));
    EXPECT_EQ (left.store_version, world.authority ().store_version);
    EXPECT_EQ (kept, world.messages->references ());
    EXPECT_EQ (0, next->factories);
    EXPECT_EQ (std::nullopt, next->ask ());
}

// The stored message of an ended token is not read: its retention may have ended.
TEST_P (FirstMessageRelease, AReadyRecordOfAnEndedTokenIsReleasedWithoutItsMessage)
{
    const auto host = world.start ("same");
    world.seed ("same", host->owner, true);
    const auto left = world.authority ();
    // The recovery of a record that this token owns still needs the message.
    EXPECT_EQ (fw::framework_error_kind_t::data_lost, host->ask ());

    world.replace_token (*host, "same");
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->ask ());
    EXPECT_EQ (left.store_version, world.authority ().store_version);
    world.clock.advance (release_wait);
    EXPECT_EQ (std::nullopt, host->ask ());
    EXPECT_GT (world.authority ().object_generation, left.object_generation);
    EXPECT_EQ (1, host->factories);
}

TEST_P (FirstMessageRelease, AReservationOfAnEndedTokenIsReleasedWithoutItsMessage)
{
    const auto host = world.start ("same");
    world.seed ("same", host->owner, false);
    const auto left = world.authority ();
    EXPECT_EQ (fw::framework_error_kind_t::data_lost, host->ask ());

    world.replace_token (*host, "same");
    EXPECT_EQ (std::nullopt, host->ask ());
    EXPECT_GT (world.authority ().object_generation, left.object_generation);
    EXPECT_EQ (1, host->factories);
}

INSTANTIATE_TEST_SUITE_P (ProviderAndInMemory, FirstMessageRelease, ::testing::Bool ());

class FirstMessageStoreAnswer : public ::testing::Test
{
  protected:
    void lose (bool (*write) (const fw::store_write_request_t &),
               int losses,
               bool applies,
               bool stays_offline)
    {
        world.opaque->loses = write;
        world.opaque->losses = losses;
        world.opaque->applies = applies;
        world.opaque->stays_offline = stays_offline;
    }

    first_message_world_t world{true};
};

TEST_F (FirstMessageStoreAnswer, ARequestThatFailsBeforeItsReservationLeavesNoMessage)
{
    const auto host = world.start ("host");
    world.messages->on_put = [this] { world.opaque->offline = true; };
    for (int refusal = 0; refusal != 3; ++refusal) {
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->ask ());
        world.opaque->offline = false;
        EXPECT_TRUE (world.missing ());
        EXPECT_TRUE (world.messages->references ().empty ());
    }
    world.messages->on_put = {};
    EXPECT_EQ (std::nullopt, host->ask ());
}

// One lost answer ends in a conflict with the reservation of the request itself, two end in an
// error. The Store names the reservation either way, and the activation goes on.
TEST_F (FirstMessageStoreAnswer, AReservationWhoseAnswerIsLostIsFoundAgain)
{
    for (const int losses : {1, 2}) {
        SCOPED_TRACE (losses);
        first_message_world_t each{true};
        const auto host = each.start ("host");
        each.opaque->loses = &interrupted_location_store_t::reserves;
        each.opaque->losses = losses;
        each.opaque->applies = true;
        const auto reply = host->hold ();
        EXPECT_TRUE (each.opaque->applied);
        EXPECT_EQ (0, each.opaque->losses);
        EXPECT_EQ (1u, each.messages->references ().size ());
        host->release_handler ();
        EXPECT_EQ (std::nullopt, host->finish (reply));
        EXPECT_EQ (1, host->factories);
        EXPECT_TRUE (each.messages->references ().empty ());
    }
}

TEST_F (FirstMessageStoreAnswer, AnUnknownReservationKeepsItsMessage)
{
    const auto host = world.start ("host");
    lose (&interrupted_location_store_t::reserves, 1, true, true);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, host->ask ());
    ASSERT_TRUE (world.opaque->applied);
    world.opaque->offline = false;
    const auto made = world.authority ();
    ASSERT_TRUE (made.pending_creation);
    EXPECT_EQ (std::set{made.pending_creation->request_content_reference},
               world.messages->references ());
    EXPECT_EQ (0, host->factories);
}

TEST_F (FirstMessageStoreAnswer, AReadyCommitWhoseAnswerIsLostKeepsItsMessage)
{
    const auto host = world.start ("host");
    lose (&interrupted_location_store_t::commits, 2, true, false);
    EXPECT_TRUE (host->ask ().has_value ());
    ASSERT_TRUE (world.opaque->applied);
    const auto ready = rt::decode_instance_spot_authority_payload (world.authority ().payload);
    ASSERT_TRUE (ready && ready->activation_recovery);
    EXPECT_EQ (std::set{ready->activation_recovery->reference}, world.messages->references ());
    // The same owner still resumes its record with that message.
    EXPECT_EQ (std::nullopt, host->ask ());
}

// The recovery handles the message that such a record kept, and ends without its removal.
TEST_F (FirstMessageStoreAnswer, ARecoveredMessageIsHandledWhateverItsRemovalDoes)
{
    for (const bool fails : {true, false}) {
        SCOPED_TRACE (fails);
        first_message_world_t each{true};
        const auto host = each.start ("host");
        each.opaque->loses = &interrupted_location_store_t::commits;
        each.opaque->losses = 2;
        each.opaque->applies = true;
        EXPECT_TRUE (host->ask ().has_value ());
        ASSERT_EQ (1u, each.messages->references ().size ());
        const auto message = *each.messages->references ().begin ();
        std::optional<held_removal_t> removal;
        if (fails)
            each.messages->on_erase = refuse_removal;
        else
            removal.emplace (*each.messages);

        const auto recovered = host->recover ();
        ASSERT_TRUE (recovered) << (recovered.error () ? recovered.error ()->what () : "");
        EXPECT_EQ (1u, recovered.value ());
        EXPECT_EQ (1, host->handled);
        EXPECT_EQ (1, each.messages->removals (message));
        const auto ready = rt::decode_instance_spot_authority_payload (each.authority ().payload);
        ASSERT_TRUE (ready);
        EXPECT_FALSE (ready->activation_recovery);
        if (removal) {
            EXPECT_TRUE (removal->holding ()) << "The recovery waited for the removal";
            removal->release ();
            EXPECT_TRUE (each.eventually ([&] { return each.messages->references ().empty (); }));
        }
    }
}

// A record may still name the message of an activation that failed, so it stays with the record.
TEST_F (FirstMessageStoreAnswer, AnUnknownReleaseOfAFailedActivationKeepsItsMessage)
{
    for (const bool applies : {false, true}) {
        SCOPED_TRACE (applies);
        first_message_world_t each{true};
        const auto host = each.start ("host");
        host->refusal = fw::framework_error_kind_t::not_found;
        each.opaque->loses = &interrupted_location_store_t::releases;
        each.opaque->losses = 1;
        each.opaque->applies = applies;
        each.opaque->stays_offline = true;
        EXPECT_TRUE (host->ask ().has_value ());
        each.opaque->offline = false;
        EXPECT_EQ (0, each.opaque->losses);
        EXPECT_EQ (applies, each.opaque->applied);
        EXPECT_EQ (applies, each.missing ());
        const auto kept = each.messages->references ();
        ASSERT_EQ (1u, kept.size ());
        EXPECT_EQ (0, each.messages->removals (*kept.begin ()));
        if (applies)
            continue;
        const auto ready = rt::decode_instance_spot_authority_payload (each.authority ().payload);
        ASSERT_TRUE (ready && ready->activation_recovery);
        EXPECT_EQ (*kept.begin (), ready->activation_recovery->reference);
    }
}

TEST_F (FirstMessageStoreAnswer, AnUnknownReleaseKeepsTheOldMessage)
{
    for (const bool applies : {false, true}) {
        SCOPED_TRACE (applies);
        first_message_world_t each{true};
        const auto old = each.start ("old");
        const auto next = each.start ("next");
        (void) old->hold ();
        const auto kept = *each.messages->references ().begin ();
        each.end (old->owner);
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, next->ask ());
        each.clock.advance (release_wait);
        each.opaque->loses = &interrupted_location_store_t::releases;
        each.opaque->losses = 1;
        each.opaque->applies = applies;
        each.opaque->stays_offline = true;
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, next->ask ());
        each.opaque->offline = false;
        EXPECT_EQ (applies, each.opaque->applied);
        EXPECT_EQ (applies, each.missing ());
        EXPECT_EQ (std::set{kept}, each.messages->references ());
        EXPECT_EQ (0, each.messages->removals (kept));
        EXPECT_EQ (0, next->factories);

        EXPECT_EQ (std::nullopt, next->ask ());
        // Only the request that saw its own release confirmed removes the message.
        EXPECT_EQ (applies ? 0 : 1, each.messages->removals (kept));
    }
}
} // namespace
