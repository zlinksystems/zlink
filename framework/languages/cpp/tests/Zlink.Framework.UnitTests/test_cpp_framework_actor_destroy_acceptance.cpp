/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_destroy_end.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_events.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>

// Spec 04-actor-model §6.5 and §6.8: every destroy call returns at acceptance. The remaining steps
// follow the turn when a turn of the Actor or of its Entry Spot started them.
namespace zlink::framework::test::actor_destroy_acceptance
{
namespace
{
namespace fw = zlink::framework;
namespace rt = zlink::framework::runtime;
using namespace std::chrono_literals;
using actor_maintenance_join::host_t;
using actor_maintenance_join::probe_t;

// Bounds a wait for a signal that the contract guarantees.
constexpr auto signal_limit = 10s;
// A creation that must be refused before submission; a wait would end with DeadlineExceeded.
constexpr auto creation_limit = 2s;
constexpr auto mesh_name = "destroy-acceptance";
constexpr auto node_rid = "destroy-owner";
constexpr auto member_type = "member";
constexpr auto member_id = "member";
constexpr auto other_id = "other";
constexpr auto room_type = "room";
constexpr auto room_id = "room";
constexpr auto channel = "destroy-work";
constexpr auto topic = "run";
constexpr auto removal_failure = "Removal was refused";
constexpr auto start_failure = "The steps were not started";
constexpr auto ownership_loss = "object no longer owns execution";

struct signal_t
{
    void set () { source.complete (fw::result_t<void>::success ()); }
    fw::task_t<void> wait () const { return source.task (); }
    bool is_set () const { return source.task ().await_ready (); }
    bool reached () const
    {
        const auto result = source.task ().result_for (signal_limit);
        return result && *result;
    }

    fw::task_completion_source_t<void> source;
};

using work_t = std::function<fw::task_t<void> ()>;

class work_slot_t
{
  public:
    void put (work_t work)
    {
        std::lock_guard lock (_mutex);
        _work = std::move (work);
    }

    // The caller's frame keeps the callable until its coroutine ends.
    fw::task_t<void> run ()
    {
        work_t work;
        {
            std::lock_guard lock (_mutex);
            work = std::exchange (_work, {});
        }
        if (work)
            co_await work ();
    }

  private:
    std::mutex _mutex;
    work_t _work;
};

class member_t final : public fw::actor_t
{
  public:
    explicit member_t (fw::actor_context_t context) : _context (std::move (context)) {}
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }
    bool is_subject () const { return _context.actor_ref ().actor_id ().value () == member_id; }

  private:
    fw::actor_context_t _context;
};

class entry_t;

struct shared_t
{
    work_slot_t handler;
    work_slot_t timer;
    work_slot_t closing;
    std::atomic<bool> initialized_in_turn{false};
    std::atomic<unsigned> closing_count{0};
    work_slot_t disconnect;
    work_slot_t room;
    signal_t member_disconnected;
    std::atomic<unsigned> member_probes{0};
    std::mutex mutex;
    std::weak_ptr<entry_t> entry;
    std::weak_ptr<member_t> member;
};

class member_factory_t final : public fw::actor_factory_t<member_t>
{
  public:
    explicit member_factory_t (std::shared_ptr<shared_t> shared) : _shared (std::move (shared)) {}
    fw::task_t<std::shared_ptr<member_t>> create (fw::actor_context_t context,
                                                  std::stop_token) override
    {
        auto created = std::make_shared<member_t> (std::move (context));
        if (created->is_subject ()) {
            std::lock_guard lock (_shared->mutex);
            _shared->member = created;
        }
        co_return created;
    }

  private:
    std::shared_ptr<shared_t> _shared;
};

struct tick_handler_t
{
    fw::task_t<void> handle (entry_t &entry, const fw::timer_tick_t &);
};

class entry_t final : public fw::entry_spot_t<member_t>
{
  public:
    entry_t (fw::entry_spot_context_t context, std::shared_ptr<shared_t> shared) :
        _context (std::move (context)), _shared (std::move (shared))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_subscribe<&entry_t::handle> (channel, topic);
        _context.handlers ().add_actor_request<&entry_t::probe> ();
    }
    fw::task_t<void> on_initialize () override
    {
        _shared->initialized_in_turn =
          static_cast<bool> (fw::detail::capture_current_serial_turn ());
        _timer = _context.add_timer<tick_handler_t> ("destroy-work", 5ms);
        co_return;
    }
    fw::task_t<void> on_closing (const fw::spot_closing_context_t &, std::stop_token) override
    {
        ++_shared->closing_count;
        co_await _shared->closing.run ();
        co_await stop_timer ();
    }
    fw::task_t<void> handle (const probe_t &) { co_await _shared->handler.run (); }
    fw::task_t<void> stop_timer () { return _timer.cancel (); }
    fw::task_t<void> tick () { co_await _shared->timer.run (); }
    probe_t probe (member_t &actor, fw::message_context_t &, const probe_t &request)
    {
        if (actor.is_subject ())
            ++_shared->member_probes;
        return request;
    }
    fw::task_t<void> on_actor_joined (member_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (member_t &) override { co_return; }
    fw::task_t<void> on_disconnect_actor (member_t &actor) override
    {
        if (actor.is_subject ())
            _shared->member_disconnected.set ();
        else
            co_await _shared->disconnect.run ();
    }

  private:
    fw::entry_spot_context_t _context;
    std::shared_ptr<shared_t> _shared;
    fw::timer_t _timer;
};

fw::task_t<void> tick_handler_t::handle (entry_t &entry, const fw::timer_tick_t &)
{
    co_await entry.tick ();
}

class room_t final : public fw::spot_t<member_t>
{
  public:
    room_t (fw::spot_context_t context, std::shared_ptr<shared_t> shared) :
        _context (std::move (context)), _shared (std::move (shared))
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_subscribe<&room_t::handle> (channel, topic);
    }
    fw::task_t<void> handle (const probe_t &) { co_await _shared->room.run (); }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (member_t &) override { co_return; }

  private:
    fw::spot_context_t _context;
    std::shared_ptr<shared_t> _shared;
};

// Stands at the node's authority port: the Closing CAS (step 1) and the removal (step 4).
struct authority_t
{
    std::atomic<bool> hold_closing{false};
    std::atomic<bool> fail_closing{false};
    std::atomic<bool> throw_closing{false};
    // Runs after the Closing CAS succeeded and before its result reaches the destroy.
    std::function<void ()> after_closing;
    std::atomic<bool> hold_removal{false};
    std::atomic<bool> fail_removal{false};
    signal_t closing_reached;
    signal_t closing_release;
    signal_t removal_reached;
    signal_t removal_release;
    signal_t removed;
    std::atomic<const char *> expected_failure{removal_failure};
    std::atomic<unsigned> failure_reports{0};
    signal_t failure_reported;
};

// Throws where a queue asks it to run accepted work.
class refusing_executor_t final : public rt::offload_executor_t
{
  public:
    refusing_executor_t () : rt::offload_executor_t (1, "refusing-steps") {}

    bool try_submit_internal (std::function<void ()> work) override
    {
        if (refuse)
            throw std::runtime_error (start_failure);
        return rt::offload_executor_t::try_submit_internal (std::move (work));
    }

    std::atomic<bool> refuse{false};
};

enum class place_t
{
    handler,
    timer,
    lifecycle,
    actor,
    room,
    other_actor,
    outside
};

enum class api_t
{
    context,
    manager
};

const char *name_of (place_t place)
{
    switch (place) {
        case place_t::handler:
            return "Handler";
        case place_t::timer:
            return "Timer";
        case place_t::lifecycle:
            return "LifecycleCallback";
        case place_t::actor:
            return "OwnActorTurn";
        case place_t::room:
            return "UserSpotTurn";
        case place_t::other_actor:
            return "OtherActorTurn";
        case place_t::outside:
            return "OutsideATurn";
    }
    return "Unknown";
}

class ActorDestroyAcceptance : public testing::Test
{
  protected:
    void SetUp () override
    {
        configure ();
        host.start ();
        ASSERT_TRUE (actor_maintenance_join::ready (host));
        services = host.app.advanced ().services ().build_provider ();
        manager = services->get_required<fw::actor_manager_t> ();
        ASSERT_NO_FATAL_FAILURE (create (member_id, member));
        ASSERT_NO_FATAL_FAILURE (create (other_id, other));
        const auto room = services->get_required<fw::spot_manager_t> ()
                            .get_or_create (fw::spot_id_t (room_id), room_type)
                            .async ()
                            .result_for (signal_limit);
        ASSERT_TRUE (room && *room);

        node = fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
                 .front ()
                 ->spot_state;
        spots.emplace (node);
        const auto entry_id = spots->resolve_entry_spot_id ();
        ASSERT_TRUE (entry_id.has_value ());
        node->lane.run_sync ([&] {
            entry_spot = context_state (std::string (*entry_id));
            room_spot = context_state (room_id);
            wrap_authority ();
        });
        ASSERT_TRUE (entry_spot && room_spot);
        const auto mailbox = entry_spot->spot_serial_executor->find_actor_executor (member_key);
        ASSERT_TRUE (mailbox);
        member_queue = mailbox->queue ();
    }

    // Turns that a failed case left waiting end before the state that they use.
    void TearDown () override
    {
        for (auto *signal :
             {&go, &finish, &authority->closing_release, &authority->removal_release})
            signal->set ();
        if (refusing)
            refusing->refuse = false;
        if (complete_holder)
            complete_holder ([] {});
        host.app.request_stop ();
        if (host.thread.joinable ())
            host.thread.join ();
    }

    void configure ()
    {
        auto &options = host.app.add_zlink_framework ();
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          options.configure_dispatch (),
          [authority = authority] (const fw::message_dispatch_error_event_t &event) {
              if (event.actor_id == member_id && event.error_message
                  && event.error_message->find (authority->expected_failure.load ())
                       != std::string::npos) {
                  ++authority->failure_reports;
                  authority->failure_reported.set ();
              }
          });
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (std::make_shared<rt::in_memory_location_store_t> ());
        options.add_relocation_store (std::make_shared<rt::in_memory_relocation_store_t> ());
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (node_rid))
          .listen ("tcp://127.0.0.1:0");
        mesh.channel (channel).server ();
        mesh.add_entry_spot<entry_t> ([shared = shared] (fw::entry_spot_context_t context) {
            auto entry = std::make_shared<entry_t> (std::move (context), shared);
            std::lock_guard lock (shared->mutex);
            shared->entry = entry;
            return entry;
        });
        mesh
          .add_spot_factory<room_t> (
            room_type,
            [shared = shared] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), shared);
            },
            [] (auto &factory) { factory.disable_relocation (); })
          .add_actor_factory<member_t, member_factory_t> (
            member_type, std::make_shared<member_factory_t> (shared),
            [] (auto &factory) { factory.recreate_on_relocation (); });
    }

    void create (const char *id, std::optional<fw::actor_ref_t> &reference)
    {
        const auto created = manager.get_or_create (fw::actor_id_t (id), member_type)
                               .async ()
                               .result_for (signal_limit);
        ASSERT_TRUE (created && *created);
        reference = std::get<fw::actor_create_created_t> (created->value ()).actor;
        // An application reply confirms that the initial Entry handoff released the move seal.
        ASSERT_NO_FATAL_FAILURE (expect_served (id, 17));
    }

    void expect_served (const char *id, int value)
    {
        const auto reply = services->get_required<fw::actor_client_t> ()
                             .request (fw::actor_id_t (id), probe_t{value})
                             .async<probe_t> ()
                             .result_for (signal_limit);
        ASSERT_TRUE (reply && *reply);
        ASSERT_EQ (value, reply->value ().value);
    }

    std::shared_ptr<fw::detail::spot_context_state_t> context_state (const std::string &id) const
    {
        const auto found = node->spot_contexts_by_id.find (id);
        return found == node->spot_contexts_by_id.end ()
                 ? nullptr
                 : fw::detail::spot_context_access_t::state (found->second);
    }

    void wrap_authority ()
    {
        const auto publish = [authority = authority, close = node->close_actor_authority] (
                               fw::actor_ref_t actor, std::string version) -> fw::task_t<void> {
            authority->closing_reached.set ();
            if (authority->hold_closing)
                co_await authority->closing_release.wait ();
            if (authority->fail_closing)
                throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                 "Closing was refused");
            co_await close (std::move (actor), std::move (version));
            if (authority->after_closing)
                authority->after_closing ();
        };
        node->close_actor_authority = [authority = authority, publish] (fw::actor_ref_t actor,
                                                                        std::string version) {
            if (authority->throw_closing)
                throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                 "Closing was not submitted");
            return publish (std::move (actor), std::move (version));
        };
        node->delete_actor_authority =
          [authority = authority,
           remove = node->delete_actor_authority] (fw::actor_ref_t actor) -> fw::task_t<void> {
            authority->removal_reached.set ();
            if (authority->hold_removal)
                co_await authority->removal_release.wait ();
            if (authority->fail_removal)
                throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                 removal_failure);
            co_await remove (std::move (actor));
            authority->removed.set ();
        };
    }

    // Runs work in one turn of the place and keeps the operation that carries it.
    void run_in (place_t place, work_t work)
    {
        switch (place) {
            case place_t::handler:
                shared->handler.put (std::move (work));
                dispatch (entry_spot);
                return;
            case place_t::timer:
                shared->timer.put (std::move (work));
                return;
            case place_t::lifecycle:
                shared->disconnect.put (std::move (work));
                disconnecting_other.emplace (disconnect (*other, [] {}));
                return;
            case place_t::room:
                shared->room.put (std::move (work));
                dispatch (room_spot);
                return;
            case place_t::actor:
            case place_t::other_actor:
                actor_turn.emplace (spots->run_actor_turn (
                  place == place_t::actor ? *member : *other,
                  [work = std::move (work)] (fw::actor_t &,
                                             std::stop_token) -> fw::task_t<fw::result_t<bool>> {
                      co_await work ();
                      co_return fw::result_t<bool>::success (true);
                  }));
                return;
            case place_t::outside:
                // The closure stays until the coroutine that it starts ends.
                outside_work = std::move (work);
                outside_call.emplace (outside_work ());
                return;
        }
    }

    void dispatch (const std::shared_ptr<fw::detail::spot_context_state_t> &spot)
    {
        rt::messaging::envelope_header_t header;
        header.kind = rt::messaging::message_kind_t::publish;
        header.channel_name = channel;
        header.topic = topic;
        header.message_name = probe_t::packet_name;
        header.content_type = rt::messaging::envelope_codec_t::default_content_type;
        const auto parts = rt::messaging::envelope_codec_t{}.encode_raw_body_parts (
          header, zlink::message_t::from (std::string ("{\"value\":1}")));
        auto submitted = spots->dispatch_subscription (
          fw::detail::spot_context_access_t::create (spot), topic, parts.items (), *services,
          services->get_required<fw::serializer_registry_t> ());
        ASSERT_TRUE (submitted && submitted.value ()) << "No Spot handler accepted the message";
    }

    // The notification that a closed session sends to its Actor.
    fw::task_t<std::optional<zlink::message_t>> disconnect (const fw::actor_ref_t &actor,
                                                            std::function<void ()> started)
    {
        return spots->relay_actor_packet (
          actor,
          services->get_required<fw::detail::actor_gateway_runtime_t> ().actor_context (actor),
          fw::detail::stream_message_kind_t::request,
          rt::protocol::session_disconnected_packet_name, disconnect_body, *services,
          services->get_required<fw::serializer_registry_t> (), {}, nullptr,
          rt::handler_entry_t (std::move (started)));
    }

    std::optional<fw::result_t<std::optional<zlink::message_t>>>
    probe_directly (const fw::actor_ref_t &actor, int value)
    {
        fw::spot_inbound_message_t metadata;
        metadata.content_type = rt::messaging::envelope_codec_t::default_content_type;
        const auto body =
          zlink::message_t::from (std::string ("{\"value\":") + std::to_string (value) + "}");
        return spots
          ->relay_actor_packet (
            actor,
            services->get_required<fw::detail::actor_gateway_runtime_t> ().actor_context (actor),
            fw::detail::stream_message_kind_t::request, probe_t::packet_name, body, *services,
            services->get_required<fw::serializer_registry_t> (), std::move (metadata))
          .result_for (signal_limit);
    }

    fw::task_t<void> destroy (api_t api)
    {
        if (api == api_t::manager) {
            const bool owned = co_await manager.destroy (*member);
            EXPECT_TRUE (owned);
            co_return;
        }
        std::shared_ptr<entry_t> entry;
        std::shared_ptr<member_t> instance;
        {
            std::lock_guard lock (shared->mutex);
            entry = shared->entry.lock ();
            instance = shared->member.lock ();
        }
        EXPECT_TRUE (entry && instance);
        if (entry && instance)
            co_await entry->context ().destroy_actor (*instance);
    }

    using creation_t = std::optional<fw::result_t<fw::actor_create_result_t>>;

    fw::task_t<void> create_again (creation_t &exclusive, creation_t &get_or_create)
    {
        exclusive =
          co_await rt::await_result (manager.create (fw::actor_id_t (member_id), member_type)
                                       .timeout (creation_limit)
                                       .async ());
        get_or_create =
          co_await rt::await_result (manager.get_or_create (fw::actor_id_t (member_id), member_type)
                                       .timeout (creation_limit)
                                       .async ());
    }

    void expect_refused (const creation_t &creation, fw::framework_error_kind_t kind)
    {
        ASSERT_TRUE (creation.has_value ());
        ASSERT_FALSE (*creation);
        EXPECT_EQ (kind, creation->error_kind ());
        ASSERT_NE (nullptr, creation->error ());
        const std::string message = creation->error ()->what ();
        EXPECT_NE (std::string::npos, message.find ("This turn destroyed the Actor")) << message;
        EXPECT_NE (std::string::npos, message.find ("after the turn ends")) << message;
    }

    void expect_destroyed ()
    {
        EXPECT_TRUE (authority->removed.reached ()) << "The authority was not removed";
        EXPECT_TRUE (destroy_completed (node, *member, signal_limit));
    }

    void expect_new_incarnation ()
    {
        const auto created = manager.get_or_create (fw::actor_id_t (member_id), member_type)
                               .async ()
                               .result_for (signal_limit);
        ASSERT_TRUE (created && *created);
        const auto *replacement = std::get_if<fw::actor_create_created_t> (&created->value ());
        ASSERT_NE (nullptr, replacement);
        EXPECT_GT (replacement->actor.object_generation (), member->object_generation ());
    }

    const std::string member_key = std::string (member_type) + ":" + member_id;
    std::shared_ptr<shared_t> shared = std::make_shared<shared_t> ();
    std::shared_ptr<authority_t> authority = std::make_shared<authority_t> ();
    signal_t entered;
    signal_t go;
    signal_t returned;
    signal_t finish;
    signal_t disconnect_started;
    signal_t passed;
    std::optional<fw::result_t<void>> destroyed;
    creation_t exclusive_creation;
    creation_t shared_creation;
    host_t host;
    std::optional<fw::service_provider_t> services;
    fw::actor_manager_t manager;
    std::optional<fw::actor_ref_t> member;
    std::optional<fw::actor_ref_t> other;
    std::shared_ptr<fw::detail::spot_node_builder_state_t> node;
    std::optional<fw::detail::spot_node_runtime_t> spots;
    const zlink::message_t disconnect_body =
      zlink::message_t::from (rt::protocol::encode_session_disconnected (
        {zlink::routing_id_t::from ("session-owner").to_bytes (), 2, 7}));
    std::shared_ptr<fw::detail::spot_context_state_t> entry_spot;
    std::shared_ptr<fw::detail::spot_context_state_t> room_spot;
    std::shared_ptr<rt::serial_execution_queue_t> member_queue;
    std::shared_ptr<refusing_executor_t> refusing;
    rt::serial_execution_queue_t::async_completion_t complete_holder;
    std::optional<fw::task_t<std::optional<zlink::message_t>>> disconnecting_other;
    std::optional<fw::task_t<fw::result_t<bool>>> actor_turn;
    work_t outside_work;
    std::optional<fw::task_t<void>> outside_call;
};

class ActorDestroyInEntrySpotTurn : public ActorDestroyAcceptance,
                                    public testing::WithParamInterface<std::tuple<place_t, api_t>>
{
};

class ActorDestroyInAcceptingTurn : public ActorDestroyAcceptance,
                                    public testing::WithParamInterface<place_t>
{
};

class ActorDestroyWithoutSteps : public ActorDestroyAcceptance,
                                 public testing::WithParamInterface<place_t>
{
};

class ActorDestroyOnAClosedQueue : public ActorDestroyAcceptance,
                                   public testing::WithParamInterface<bool>
{
};

class ActorDestroyElsewhere : public ActorDestroyAcceptance,
                              public testing::WithParamInterface<std::tuple<place_t, api_t>>
{
};

class ActorDestroyFromAThread : public ActorDestroyAcceptance,
                                public testing::WithParamInterface<api_t>
{
};
} // namespace

TEST_F (ActorDestroyAcceptance, EntrySpotShutdownTurn)
{
    shared->closing.put ([this] () -> fw::task_t<void> {
        EXPECT_TRUE (entry_spot->owns_current_serial_turn ());
        entered.set ();
        co_await finish.wait ();
        returned.set ();
    });
    std::stop_source cancelled;
    cancelled.request_stop ();
    const auto deadline = std::chrono::system_clock::now ();
    auto callback = node->lane.run_sync_result (
      [this] { return std::exchange (entry_spot->lifecycle.on_closing, {}); });
    const auto closed = entry_spot->invoke_spot_closing (
      std::move (callback), entry_spot->spot_instance.get (),
      fw::spot_closing_context_t{fw::spot_close_reason_t::host_shutdown, deadline},
      cancelled.get_token ());
    ASSERT_TRUE (entered.reached ());
    EXPECT_FALSE (closed.await_ready ());
    finish.set ();
    const auto completed = closed.result_for (signal_limit);
    ASSERT_TRUE (completed && *completed);
    EXPECT_TRUE (returned.is_set ());
    EXPECT_EQ (1u, shared->closing_count.load ());
}

TEST_F (ActorDestroyAcceptance, EntrySpotLifecycleTurns)
{
    EXPECT_TRUE (shared->initialized_in_turn.load ());
    shared->closing.put ([this] () -> fw::task_t<void> {
        EXPECT_TRUE (entry_spot->owns_current_serial_turn ());
        destroyed = co_await rt::await_result (destroy (api_t::context));
        returned.set ();
        co_await finish.wait ();
        EXPECT_FALSE (authority->removal_reached.is_set ());
    });
    host.app.request_stop ();
    ASSERT_TRUE (returned.reached ());
    ASSERT_TRUE (destroyed && *destroyed);
    EXPECT_FALSE (authority->removal_reached.is_set ());
    finish.set ();
    ASSERT_TRUE (authority->removal_reached.reached ());
    authority->removal_release.set ();
    if (host.thread.joinable ())
        host.thread.join ();
    EXPECT_EQ (1u, shared->closing_count.load ());
}

TEST_P (ActorDestroyInEntrySpotTurn, ReturnsAtAcceptanceAndTheRemainingStepsFollow)
{
    const auto [place, api] = GetParam ();
    run_in (place, [this, api = api] () -> fw::task_t<void> {
        entered.set ();
        co_await go.wait ();
        destroyed = co_await rt::await_result (destroy (api));
        returned.set ();
        co_await finish.wait ();
    });
    ASSERT_TRUE (entered.reached ()) << "The turn did not start";
    // Work that the Actor accepted before its destroy runs before the remaining steps.
    const auto disconnecting = disconnect (*member, [this] { disconnect_started.set (); });
    ASSERT_TRUE (disconnect_started.reached ()) << "The disconnect notification did not start";
    go.set ();
    ASSERT_TRUE (returned.reached ()) << "The destroy call did not return at its acceptance";
    ASSERT_TRUE (destroyed.has_value ());
    EXPECT_TRUE (*destroyed);
    EXPECT_FALSE (shared->member_disconnected.is_set ());
    EXPECT_FALSE (authority->removal_reached.is_set ());

    finish.set ();
    EXPECT_TRUE (shared->member_disconnected.reached ()) << "The disconnect callback did not run";
    const auto notified = disconnecting.result_for (signal_limit);
    EXPECT_TRUE (notified && *notified);
    expect_destroyed ();
}

INSTANTIATE_TEST_SUITE_P (
  SpecActorModel68,
  ActorDestroyInEntrySpotTurn,
  testing::Combine (testing::Values (place_t::handler, place_t::timer, place_t::lifecycle),
                    testing::Values (api_t::context, api_t::manager)),
  [] (const auto &info) {
      return std::string (name_of (std::get<0> (info.param)))
             + (std::get<1> (info.param) == api_t::context ? "Context" : "Manager");
  });

TEST_P (ActorDestroyInAcceptingTurn, RemainingStepsStartAfterTheTurn)
{
    authority->hold_removal = true;
    run_in (GetParam (), [this] () -> fw::task_t<void> {
        destroyed = co_await rt::await_result (destroy (api_t::manager));
        returned.set ();
        co_await finish.wait ();
    });
    ASSERT_TRUE (returned.reached ()) << "The destroy call did not return at its acceptance";
    ASSERT_TRUE (destroyed && *destroyed);
    // The Actor's queue is FIFO: started steps would hold it at the removal, before this work.
    const bool posted = member_queue->try_post (
      "after-destroy", [this] { passed.set (); },
      rt::serial_work_options_t{rt::serial_work_lane_t::lifecycle});
    ASSERT_TRUE (posted);
    // The Actor's own turn holds its queue until it ends.
    if (GetParam () != place_t::actor)
        EXPECT_TRUE (passed.reached ()) << "The remaining steps started inside the calling turn";
    EXPECT_FALSE (authority->removal_reached.is_set ());

    finish.set ();
    EXPECT_TRUE (passed.reached ()) << "The remaining steps started inside the calling turn";
    EXPECT_TRUE (authority->removal_reached.reached ());
    authority->removal_release.set ();
    expect_destroyed ();
}

TEST_P (ActorDestroyInAcceptingTurn, CreationOfTheSameActorIsRefusedUntilTheTurnEnds)
{
    run_in (GetParam (), [this] () -> fw::task_t<void> {
        destroyed = co_await rt::await_result (destroy (api_t::manager));
        co_await create_again (exclusive_creation, shared_creation);
        returned.set ();
        co_await finish.wait ();
    });
    ASSERT_TRUE (returned.reached ()) << "The turn did not continue after the acceptance";
    ASSERT_TRUE (destroyed && *destroyed);
    expect_refused (exclusive_creation, fw::framework_error_kind_t::already_exists);
    expect_refused (shared_creation, fw::framework_error_kind_t::invalid_operation);

    finish.set ();
    expect_new_incarnation ();
}

INSTANTIATE_TEST_SUITE_P (SpecActorModel68,
                          ActorDestroyInAcceptingTurn,
                          testing::Values (place_t::handler, place_t::actor),
                          [] (const auto &info) { return std::string (name_of (info.param)); });

TEST_F (ActorDestroyAcceptance, RemainingStepsRunAfterAFailedTurn)
{
    run_in (place_t::handler, [this] () -> fw::task_t<void> {
        destroyed = co_await rt::await_result (destroy (api_t::context));
        returned.set ();
        throw std::runtime_error ("the turn failed after its destroy was accepted");
    });
    ASSERT_TRUE (returned.reached ());
    ASSERT_TRUE (destroyed && *destroyed);
    EXPECT_TRUE (authority->removal_reached.reached ());
    expect_destroyed ();
}

TEST_F (ActorDestroyAcceptance, JoiningTurnReturnsAtAcceptanceAndCannotCreateAgain)
{
    authority->hold_removal = true;
    const auto first = manager.destroy (*member).result_for (signal_limit);
    ASSERT_TRUE (first && *first && first->value ());
    ASSERT_TRUE (authority->removal_reached.reached ());
    run_in (place_t::handler, [this] () -> fw::task_t<void> {
        destroyed = co_await rt::await_result (destroy (api_t::manager));
        co_await create_again (exclusive_creation, shared_creation);
        returned.set ();
        co_await finish.wait ();
    });
    ASSERT_TRUE (returned.reached ()) << "The joining call did not return at the acceptance";
    ASSERT_TRUE (destroyed && *destroyed);
    expect_refused (exclusive_creation, fw::framework_error_kind_t::already_exists);
    expect_refused (shared_creation, fw::framework_error_kind_t::invalid_operation);

    // The caller outside the turn started this destroy, so its steps do not wait for the turn.
    authority->removal_release.set ();
    expect_destroyed ();
    finish.set ();
    expect_new_incarnation ();
}

TEST_F (ActorDestroyAcceptance, ExclusiveCreateReportsAlreadyExistsWhileClosing)
{
    authority->hold_closing = true;
    const auto destroying = manager.destroy (*member);
    ASSERT_TRUE (authority->closing_reached.reached ());

    const auto exclusive = manager.create (fw::actor_id_t (member_id), member_type)
                             .timeout (creation_limit)
                             .async ()
                             .result ();
    ASSERT_FALSE (exclusive);
    EXPECT_EQ (exclusive.error_kind (), fw::framework_error_kind_t::already_exists);

    authority->closing_release.set ();
    const auto destroyed_result = destroying.result_for (signal_limit);
    ASSERT_TRUE (destroyed_result && *destroyed_result);
    expect_destroyed ();
}

TEST_F (ActorDestroyAcceptance, FailedClosingEndsTheCallAndKeepsTheActor)
{
    authority->fail_closing = true;
    run_in (place_t::handler, [this] () -> fw::task_t<void> {
        destroyed = co_await rt::await_result (destroy (api_t::context));
        co_await create_again (exclusive_creation, shared_creation);
        returned.set ();
    });
    ASSERT_TRUE (returned.reached ());
    ASSERT_TRUE (destroyed.has_value ());
    ASSERT_FALSE (*destroyed);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, destroyed->error_kind ());
    // The refused destroy leaves no trace in its turn: the Actor is found as it was.
    ASSERT_TRUE (shared_creation && *shared_creation);
    EXPECT_TRUE (std::holds_alternative<fw::actor_create_existing_t> (shared_creation->value ()));
    ASSERT_NO_FATAL_FAILURE (expect_served (member_id, 23));
    EXPECT_FALSE (authority->removal_reached.is_set ());

    authority->fail_closing = false;
    const auto accepted = manager.destroy (*member).result_for (signal_limit);
    ASSERT_TRUE (accepted && *accepted && accepted->value ());
    expect_destroyed ();
}

TEST_F (ActorDestroyAcceptance, UnsubmittedClosingEndsTheCallAndKeepsTheActor)
{
    authority->throw_closing = true;
    const auto failed = manager.destroy (*member).result_for (signal_limit);
    ASSERT_TRUE (failed.has_value ());
    ASSERT_FALSE (*failed);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, failed->error_kind ());
    EXPECT_FALSE (
      node->lane.run_sync ([&] { return node->destroying_actors.contains (member_key); }))
      << "A destroy that failed is still registered";
    ASSERT_NO_FATAL_FAILURE (expect_served (member_id, 31));

    authority->throw_closing = false;
    const auto accepted = manager.destroy (*member).result_for (signal_limit);
    ASSERT_TRUE (accepted && *accepted && accepted->value ());
    expect_destroyed ();
}

TEST_F (ActorDestroyAcceptance, JoiningTurnReceivesTheClosingFailure)
{
    authority->hold_closing = true;
    authority->fail_closing = true;
    const auto first = manager.destroy (*member);
    ASSERT_TRUE (authority->closing_reached.reached ());
    run_in (place_t::handler, [this] () -> fw::task_t<void> {
        destroyed = co_await rt::await_result (destroy (api_t::context));
        returned.set ();
    });
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] {
          return node->lane.run_sync ([&] {
              const auto found = node->destroying_actors.find (member_key);
              return found != node->destroying_actors.end ()
                     && !found->second->accepted_turns.empty ();
          });
      },
      signal_limit))
      << "The turn did not join the destroy";
    EXPECT_FALSE (returned.is_set ());
    authority->closing_release.set ();
    ASSERT_TRUE (returned.reached ());
    const auto failed = first.result_for (signal_limit);
    ASSERT_TRUE (failed.has_value () && destroyed.has_value ());
    ASSERT_FALSE (*failed);
    ASSERT_FALSE (*destroyed);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, failed->error_kind ());
    EXPECT_EQ (failed->error_kind (), destroyed->error_kind ());
    ASSERT_NO_FATAL_FAILURE (expect_served (member_id, 29));
}

TEST_P (ActorDestroyElsewhere, ReturnsAtAcceptanceAndTheRemainingStepsStartAtOnce)
{
    const auto [place, api] = GetParam ();
    authority->hold_removal = true;
    run_in (place, [this, api = api] () -> fw::task_t<void> {
        destroyed = co_await rt::await_result (destroy (api));
        returned.set ();
        co_await finish.wait ();
    });
    ASSERT_TRUE (returned.reached ()) << "The destroy call did not return at its acceptance";
    ASSERT_TRUE (destroyed && *destroyed);
    // The calling work is still open here, and the steps do not wait for it.
    EXPECT_TRUE (authority->removal_reached.reached ());
    EXPECT_FALSE (authority->removed.is_set ());
    authority->removal_release.set ();
    expect_destroyed ();
    finish.set ();
}

INSTANTIATE_TEST_SUITE_P (
  SpecActorModel68,
  ActorDestroyElsewhere,
  testing::Combine (testing::Values (place_t::room, place_t::other_actor, place_t::outside),
                    testing::Values (api_t::context, api_t::manager)),
  [] (const auto &info) {
      return std::string (name_of (std::get<0> (info.param)))
             + (std::get<1> (info.param) == api_t::context ? "Context" : "Manager");
  });

TEST_P (ActorDestroyFromAThread, CallFromAnExternalThreadReturnsToTheHandlerThatAwaitsIt)
{
    run_in (place_t::handler, [this] () -> fw::task_t<void> {
        entered.set ();
        co_await go.wait ();
        co_await returned.wait ();
        finish.set ();
    });
    ASSERT_TRUE (entered.reached ()) << "The turn did not start";
    const auto disconnecting = disconnect (*member, [this] { disconnect_started.set (); });
    ASSERT_TRUE (disconnect_started.reached ()) << "The disconnect notification did not start";
    go.set ();
    // The runtime does not know a turn on this thread, while the handler keeps its turn for it.
    const auto call = destroy (GetParam ());
    const auto accepted = call.result_for (signal_limit);
    ASSERT_TRUE (accepted) << "The destroy call did not return at its acceptance";
    EXPECT_TRUE (*accepted);
    EXPECT_FALSE (shared->member_disconnected.is_set ());
    returned.set ();
    EXPECT_TRUE (finish.reached ());
    EXPECT_TRUE (shared->member_disconnected.reached ()) << "The disconnect callback did not run";
    expect_destroyed ();
}

TEST_P (ActorDestroyFromAThread, CallFromAnApplicationWorkerReturnsToTheHandlerThatAwaitsIt)
{
    run_in (place_t::handler, [this] () -> fw::task_t<void> {
        entered.set ();
        co_await go.wait ();
        std::shared_ptr<entry_t> entry;
        {
            std::lock_guard lock (shared->mutex);
            entry = shared->entry.lock ();
        }
        auto worker = entry->context ().run_io_worker ([this] { return destroy (GetParam ()); });
        destroyed = co_await rt::await_result (worker.async ());
        returned.set ();
        co_await finish.wait ();
    });
    ASSERT_TRUE (entered.reached ()) << "The turn did not start";
    const auto disconnecting = disconnect (*member, [this] { disconnect_started.set (); });
    ASSERT_TRUE (disconnect_started.reached ()) << "The disconnect notification did not start";
    go.set ();
    ASSERT_TRUE (returned.reached ()) << "The destroy call did not return at its acceptance";
    ASSERT_TRUE (destroyed && *destroyed);
    EXPECT_FALSE (shared->member_disconnected.is_set ());
    finish.set ();
    EXPECT_TRUE (shared->member_disconnected.reached ()) << "The disconnect callback did not run";
    expect_destroyed ();
}

INSTANTIATE_TEST_SUITE_P (SpecActorModel68,
                          ActorDestroyFromAThread,
                          testing::Values (api_t::context, api_t::manager),
                          [] (const auto &info) {
                              return info.param == api_t::context ? "Context" : "Manager";
                          });

TEST_F (ActorDestroyAcceptance, FailedRemovalIsDiagnosedAndKeepsTheCallResult)
{
    authority->fail_removal = true;
    const auto accepted = manager.destroy (*member).result_for (signal_limit);
    ASSERT_TRUE (accepted && *accepted && accepted->value ());
    EXPECT_FALSE (destroy_completed (node, *member, signal_limit));
    EXPECT_TRUE (authority->failure_reported.reached ())
      << "The owner did not report the original failure";
    const auto later = manager.destroy (*member).result_for (signal_limit);
    ASSERT_TRUE (later && *later && later->value ());
}

TEST_P (ActorDestroyWithoutSteps, FailedStartIsDiagnosedAndKeepsTheCallResult)
{
    refusing = std::make_shared<refusing_executor_t> ();
    entry_spot->spot_serial_executor->replace_actor_queue (
      member_key, std::make_shared<rt::serial_execution_queue_t> (refusing));
    authority->expected_failure = start_failure;
    authority->after_closing = [this] { refusing->refuse = true; };
    run_in (GetParam (), [this] () -> fw::task_t<void> {
        destroyed = co_await rt::await_result (destroy (api_t::manager));
        returned.set ();
    });
    ASSERT_TRUE (returned.reached ()) << "The destroy call did not return at its acceptance";
    ASSERT_TRUE (destroyed.has_value ());
    EXPECT_TRUE (*destroyed) << "The start of the steps changed the accepted result";
    EXPECT_TRUE (authority->failure_reported.reached ())
      << "The owner did not report the original failure";
    EXPECT_FALSE (destroy_completed (node, *member, signal_limit));
    EXPECT_FALSE (authority->removal_reached.is_set ());
}

TEST_F (ActorDestroyAcceptance, FailedStartBeforeEraseRejectsNewRequestsAsNotFound)
{
    const auto before = shared->member_probes.load ();
    const auto warm = probe_directly (*member, 41);
    ASSERT_TRUE (warm && *warm && warm->value ().has_value ())
      << "A direct request did not reach the Actor before destroy";
    EXPECT_EQ (before + 1, shared->member_probes.load ());

    refusing = std::make_shared<refusing_executor_t> ();
    entry_spot->spot_serial_executor->replace_actor_queue (
      member_key, std::make_shared<rt::serial_execution_queue_t> (refusing));
    authority->expected_failure = start_failure;
    authority->after_closing = [this] { refusing->refuse = true; };
    run_in (place_t::outside, [this] () -> fw::task_t<void> {
        destroyed = co_await rt::await_result (destroy (api_t::manager));
        returned.set ();
    });
    ASSERT_TRUE (returned.reached ()) << "The destroy call did not return at its acceptance";
    ASSERT_TRUE (destroyed.has_value ());
    ASSERT_TRUE (*destroyed);
    ASSERT_TRUE (authority->failure_reported.reached ());
    EXPECT_FALSE (destroy_completed (node, *member, signal_limit));
    EXPECT_FALSE (authority->removal_reached.is_set ());
    ASSERT_TRUE (node->lane.run_sync ([&] { return node->actor_spot_ids.contains (member_key); }));

    refusing->refuse = false;
    const auto calls_after_failure = shared->member_probes.load ();
    const auto after = probe_directly (*member, 42);
    ASSERT_TRUE (after.has_value ()) << "The request after a failed destroy did not complete";
    ASSERT_FALSE (*after) << "The Actor accepted a new request after a failed destroy";
    EXPECT_EQ (fw::framework_error_kind_t::not_found, after->error_kind ());
    ASSERT_NE (nullptr, after->error ());
    EXPECT_STREQ ("actor destruction is pending", after->error ()->what ());
    EXPECT_EQ (calls_after_failure, shared->member_probes.load ());
}

TEST_P (ActorDestroyWithoutSteps, FailedEntryGateSubmissionEndsTheSteps)
{
    const auto entry = [&] {
        std::lock_guard lock (shared->mutex);
        return shared->entry.lock ();
    }();
    ASSERT_TRUE (entry);
    const auto stopped = entry->stop_timer ().result_for (signal_limit);
    ASSERT_TRUE (stopped && *stopped);

    // Keep the Actor mailbox on its own worker so the Entry Spot can refuse the next submission.
    refusing = std::make_shared<refusing_executor_t> ();
    const auto gate = std::make_shared<rt::serial_execution_queue_t> (refusing);
    member_queue = std::make_shared<rt::serial_execution_queue_t> (node->worker_executor);
    node->lane.run_sync ([&] {
        auto executor = std::make_shared<fw::detail::spot_serial_executor_t> (
          node->worker_executor, node->lane, rt::serial_lane_policy_t::spot_wide (), gate);
        executor->replace_actor_queue (member_key, member_queue);
        entry_spot->serial_queue = gate;
        entry_spot->spot_serial_executor = std::move (executor);
    });
    const rt::serial_work_options_t lifecycle{rt::serial_work_lane_t::lifecycle};
    ASSERT_TRUE (member_queue->try_post_async (
      "holder",
      [this] (auto complete) {
          complete_holder = std::move (complete);
          entered.set ();
      },
      lifecycle));
    ASSERT_TRUE (entered.reached ());
    const auto holding = member_queue->pending_count (rt::serial_work_lane_t::lifecycle);

    authority->expected_failure = start_failure;
    run_in (GetParam (), [this] () -> fw::task_t<void> {
        destroyed = co_await rt::await_result (destroy (api_t::manager));
        returned.set ();
    });
    ASSERT_TRUE (returned.reached ());
    ASSERT_TRUE (destroyed && *destroyed);
    // For the handler case, this also waits for the turn that defers the destroy's steps.
    gate->drain ();
    ASSERT_EQ (holding + 1, member_queue->pending_count (rt::serial_work_lane_t::lifecycle));
    refusing->refuse = true;
    std::exchange (complete_holder, {}) ([] {});

    const auto operation =
      node->lane.run_sync ([&] { return node->destroying_actors.at (member_key); });
    const auto ended = operation->terminal.task ().result_for (signal_limit);
    ASSERT_TRUE (ended.has_value ()) << "The failed gate submission did not end the destroy";
    ASSERT_FALSE (*ended);
    EXPECT_THROW (ended->value (), std::runtime_error);
    ASSERT_TRUE (authority->failure_reported.reached ());

    ASSERT_TRUE (member_queue->try_post ("after-failure", [this] { passed.set (); }, lifecycle));
    ASSERT_TRUE (passed.reached ()) << "The Actor's queue did not get its turn back";
    EXPECT_EQ (1u, authority->failure_reports.load ());
    EXPECT_FALSE (authority->removal_reached.is_set ());
}

INSTANTIATE_TEST_SUITE_P (SpecActorModel68,
                          ActorDestroyWithoutSteps,
                          testing::Values (place_t::handler, place_t::outside),
                          [] (const auto &info) { return std::string (name_of (info.param)); });

TEST_P (ActorDestroyOnAClosedQueue, TheReasonOfTheQueueIsDiagnosed)
{
    using status_t = rt::serial_execution_queue_t::execution_status_t;
    const bool queued = GetParam ();
    authority->expected_failure = ownership_loss;
    if (queued) {
        // Work that holds the Actor's queue keeps the steps behind it.
        const bool holding = member_queue->try_post_async (
          "holder",
          [this] (auto complete) {
              complete_holder = std::move (complete);
              passed.set ();
          },
          rt::serial_work_options_t{rt::serial_work_lane_t::lifecycle});
        ASSERT_TRUE (holding);
        ASSERT_TRUE (passed.reached ());
    } else {
        authority->after_closing = [this] {
            member_queue->cancel_pending (status_t::ownership_lost);
        };
    }
    const auto accepted = manager.destroy (*member).result_for (signal_limit);
    ASSERT_TRUE (accepted.has_value ());
    ASSERT_TRUE (*accepted) << "The closed queue changed the accepted result";
    if (queued)
        member_queue->cancel_pending (status_t::ownership_lost);
    EXPECT_TRUE (authority->failure_reported.reached ())
      << "The owner did not report why the queue refused the steps";
    EXPECT_FALSE (destroy_completed (node, *member, signal_limit));
    EXPECT_FALSE (authority->removal_reached.is_set ());
}

INSTANTIATE_TEST_SUITE_P (
  SpecActorModel68, ActorDestroyOnAClosedQueue, testing::Bool (), [] (const auto &info) {
      return info.param ? "AfterTheStepsWereQueued" : "BeforeTheStepsWereQueued";
  });

TEST_F (ActorDestroyAcceptance, FailedDestroyKeepsOnlyTheTurnThatJoinsIt)
{
    authority->fail_removal = true;
    const auto accepted = manager.destroy (*member).result_for (signal_limit);
    ASSERT_TRUE (accepted && *accepted && accepted->value ());
    ASSERT_FALSE (destroy_completed (node, *member, signal_limit));
    for (int turn = 0; turn < 3; ++turn) {
        const auto joined = std::make_shared<signal_t> ();
        run_in (place_t::handler, [this, joined] () -> fw::task_t<void> {
            for (int call = 0; call < 2; ++call) {
                const bool owned = co_await manager.destroy (*member);
                EXPECT_TRUE (owned);
            }
            joined->set ();
        });
        ASSERT_TRUE (joined->reached ()) << "The turn did not join the destroy";
    }
    const auto recorded = node->lane.run_sync (
      [&] { return node->destroying_actors.at (member_key)->accepted_turns.size (); });
    EXPECT_EQ (1u, recorded);
}

// A turn that runs deferred work still owns its queue, so the steps of its destroy follow it.
TEST (ActorDestroyTurn, DeferredWorkRunsInATurnOfItsQueue)
{
    const auto executor = std::make_shared<rt::offload_executor_t> (1, "destroy-turn");
    const auto queue = std::make_shared<rt::serial_execution_queue_t> (executor);
    const auto elsewhere = std::make_shared<rt::serial_execution_queue_t> (executor);
    using operation_t = fw::detail::spot_node_builder_state_t::actor_destroy_t;
    operation_t own (1, {}, queue);
    operation_t foreign (1, elsewhere, elsewhere);
    bool joined = false;
    bool joined_foreign = true;
    signal_t ran;
    const bool posted = queue->try_post ("handler", [&] {
        const bool deferred = queue->try_post_deferred ("deferred", [&] {
            const auto turn = fw::detail::capture_current_serial_turn ();
            joined = own.join (turn);
            joined_foreign = foreign.join (turn);
            ran.set ();
        });
        EXPECT_TRUE (deferred);
    });
    ASSERT_TRUE (posted);
    EXPECT_TRUE (ran.reached ());
    queue->drain ();
    EXPECT_TRUE (joined);
    EXPECT_FALSE (joined_foreign);
    EXPECT_FALSE (own.join (nullptr));
}

TEST (ActorDestroyTurn, WorkAfterATurnRunsOnceForEveryOutcome)
{
    enum class outcome_t
    {
        success,
        failure,
        closed
    };
    for (const auto outcome : {outcome_t::success, outcome_t::failure, outcome_t::closed}) {
        SCOPED_TRACE (static_cast<int> (outcome));
        const auto executor = std::make_shared<rt::offload_executor_t> (1, "after-turn");
        const auto queue = std::make_shared<rt::serial_execution_queue_t> (executor);
        std::atomic<int> runs{0};
        std::atomic<int> runs_in_turn{0};
        std::shared_ptr<fw::detail::serial_turn_t> turn;
        signal_t ran;
        const bool posted = queue->try_post ("handler", [&] {
            turn = fw::detail::capture_current_serial_turn ();
            rt::serial_execution_queue_t::run_after_turn (turn, [&] {
                ++runs;
                ran.set ();
            });
            runs_in_turn = runs.load ();
            if (outcome == outcome_t::closed)
                queue->cancel_pending ();
            if (outcome == outcome_t::failure)
                throw std::runtime_error ("the turn failed");
        });
        ASSERT_TRUE (posted);
        EXPECT_TRUE (ran.reached ());
        queue->drain ();
        EXPECT_EQ (0, runs_in_turn.load ());
        EXPECT_EQ (1, runs.load ());
        // An ended turn has nothing left to wait for.
        rt::serial_execution_queue_t::run_after_turn (turn, [&] { ++runs; });
        EXPECT_EQ (2, runs.load ());
    }
}
} // namespace zlink::framework::test::actor_destroy_acceptance
