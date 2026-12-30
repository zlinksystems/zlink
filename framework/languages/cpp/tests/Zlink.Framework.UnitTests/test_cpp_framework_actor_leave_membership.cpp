/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/actor_destroy_end.hpp"
#include "../support/actor_maintenance_join_actors.hpp"
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "../support/actor_maintenance_join_location_store_fixtures.hpp"
#include "../support/actor_maintenance_join_packets.hpp"
#include "../support/host_lifecycle_wait.hpp"
#include "../support/owner_lease_options.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <coroutine>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

// Spec 02-handler-turn-and-execution-gate §2 and 05-spot-actor-membership §1 and §4: an Actor leaves
// its Spot through one committed membership change, and each callback runs in a turn of its Spot.
namespace zlink::framework::test::actor_leave_membership
{
namespace
{
namespace fw = zlink::framework;
namespace rt = zlink::framework::runtime;
using namespace std::chrono_literals;
using actor_maintenance_join::host_t;
using actor_maintenance_join::move_t;
using actor_maintenance_join::observed_location_store_t;
using actor_maintenance_join::probe_t;

// Bounds a wait for a signal that the contract guarantees.
constexpr auto signal_limit = 10s;
constexpr auto mesh_name = "leave-membership";
constexpr auto node_rid = "leave-owner";
constexpr auto member_type = "member";
constexpr auto member_id = "member";
constexpr auto room_type = "room";
constexpr auto room_id = "room";
constexpr auto channel = "leave-work";
constexpr auto topic = "run";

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

template <typename Node>
fw::task_t<void> leave_joined_view (std::weak_ptr<Node> weak,
                                    signal_t &accepted,
                                    fw::actor_id_t id,
                                    std::string_view actor_type_name,
                                    std::string_view spot_id)
{
    const auto owner = weak.lock ();
    const auto key = std::string (actor_type_name) + ":" + std::string (id.value ());
    auto [state, actor] = owner->lane.run_sync ([&] {
        return std::pair{fw::detail::spot_context_access_t::state (
                           owner->spot_contexts_by_id.at (fw::spot_id_t (spot_id))),
                         owner->actor_instances.at (key)};
    });
    auto room = fw::detail::spot_context_access_t::create (state);
    co_await room.leave_actor (*static_cast<actor_maintenance_join::actor_t *> (actor.get ()));
    accepted.set ();
}

// Signals `entered` only after this coroutine has suspended and registered its continuation on
// `release`, so `release.set()` cannot complete before `co_await` actually suspends.
struct suspend_on_t
{
    signal_t &entered;
    signal_t &release;

    bool await_ready () const noexcept { return false; }

    template <typename TPromise> void await_suspend (std::coroutine_handle<TPromise> continuation)
    {
        auto wait = release.wait ();
        auto *done = &entered;
        wait.await_suspend (continuation);
        done->set ();
    }

    void await_resume () const
    {
        if (const auto failure = fw::detail::take_serial_resume_failure ())
            throw fw::framework_exception_t (failure->kind, failure->message);
    }
};

using work_t = std::function<fw::task_t<void> ()>;

class member_t;

struct shared_t
{
    // The caller's frame keeps the callable until its coroutine ends.
    fw::task_t<void> run_room_work ()
    {
        work_t work;
        {
            std::lock_guard lock (mutex);
            work = std::exchange (room_work, {});
        }
        if (work)
            co_await work ();
    }

    std::mutex mutex;
    work_t room_work;
    work_t after_registration;
    std::weak_ptr<member_t> member;
    std::optional<fw::actor_join_completion_t> completion;
    std::function<fw::task_t<void> (member_t &)> entry_joined_work;
    std::function<fw::task_t<void> ()> room_joined_work;
    std::atomic<bool> fail_room_joined{false};
    std::atomic<bool> fail_entry_joined{false};
    std::atomic<int> room_left{0};
    std::atomic<int> completions{0};
    std::atomic<int> entry_joined{0};
    std::atomic<int> entry_left{0};
    signal_t join_completed;
    signal_t entry_joined_entered;
    signal_t entry_left_entered;
    signal_t entry_left_again;
    std::atomic<bool> joined_before_left{false};
    std::atomic<bool> left_before_closing{false};
    signal_t room_leave_entered;
    signal_t room_leave_release;
    signal_t room_leave_finished;
};

class member_t final : public fw::actor_t
{
  public:
    member_t (fw::actor_context_t context, std::shared_ptr<shared_t> shared) :
        _context (std::move (context)), _shared (std::move (shared))
    {
    }
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }
    fw::task_t<void> on_join_completed (const fw::actor_join_completion_t &completion) override
    {
        {
            std::lock_guard lock (_shared->mutex);
            _shared->completion.emplace (completion);
        }
        ++_shared->completions;
        _shared->join_completed.set ();
        co_return;
    }

  private:
    fw::actor_context_t _context;
    std::shared_ptr<shared_t> _shared;
};

class member_factory_t final : public fw::actor_factory_t<member_t>
{
  public:
    explicit member_factory_t (std::shared_ptr<shared_t> shared) : _shared (std::move (shared)) {}
    fw::task_t<std::shared_ptr<member_t>> create (fw::actor_context_t context,
                                                  std::stop_token) override
    {
        auto created = std::make_shared<member_t> (std::move (context), _shared);
        std::lock_guard lock (_shared->mutex);
        _shared->member = created;
        co_return created;
    }

  private:
    std::shared_ptr<shared_t> _shared;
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
        _context.handlers ().add_actor_send<&entry_t::move> ();
        _context.handlers ().add_actor_request<&entry_t::probe> ();
    }
    void move (member_t &actor, fw::message_context_t &, const move_t &request)
    {
        actor.context ().join_spot (fw::spot_id_t (request.target)).defer ();
    }
    probe_t probe (member_t &, fw::message_context_t &, const probe_t &request) { return request; }
    fw::task_t<void> on_actor_joined (member_t &actor) override
    {
        ++_shared->entry_joined;
        if (_shared->fail_entry_joined) {
            _shared->entry_joined_entered.set ();
            throw std::runtime_error ("Entry Spot joined callback failed");
        }
        if (_shared->entry_joined_work)
            co_await _shared->entry_joined_work (actor);
        _shared->entry_joined_entered.set ();
    }
    fw::task_t<void> on_leave_actor (member_t &) override
    {
        if (++_shared->entry_left == 2) {
            _shared->joined_before_left = _shared->entry_joined_entered.is_set ();
            _shared->entry_left_again.set ();
        }
        _shared->entry_left_entered.set ();
        co_return;
    }

  private:
    fw::entry_spot_context_t _context;
    std::shared_ptr<shared_t> _shared;
};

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
        _context.handlers ().add_actor_send<&room_t::move> ();
        _context.handlers ().add_subscribe<&room_t::handle> (channel, topic);
        _context.handlers ().add_actor_request<&room_t::probe> ();
    }
    fw::task_t<void> move (member_t &actor, fw::message_context_t &, const move_t &request)
    {
        actor.context ().join_spot (fw::spot_id_t (request.target)).defer ();
        if (_shared->after_registration)
            co_await _shared->after_registration ();
    }
    fw::task_t<void> handle (const probe_t &) { co_await _shared->run_room_work (); }
    probe_t probe (member_t &, fw::message_context_t &, const probe_t &request) { return request; }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (member_t &) override
    {
        if (_shared->fail_room_joined)
            throw std::runtime_error ("User Spot joined callback failed");
        if (_shared->room_joined_work)
            co_await _shared->room_joined_work ();
    }
    fw::task_t<void> on_leave_actor (member_t &) override
    {
        ++_shared->room_left;
        _shared->room_leave_entered.set ();
        co_await _shared->room_leave_release.wait ();
        _shared->room_leave_finished.set ();
    }
    fw::task_t<void> on_closing (const fw::spot_closing_context_t &, std::stop_token) override
    {
        _shared->left_before_closing = _shared->room_leave_finished.is_set ();
        co_return;
    }

  private:
    fw::spot_context_t _context;
    std::shared_ptr<shared_t> _shared;
};

class ActorLeaveMembership : public testing::Test
{
  protected:
    fw::task_t<void> leave_in_joined_callback ()
    {
        left = co_await rt::await_result (leave ());
        callback_before_return = shared->room_leave_entered.is_set ();
        EXPECT_EQ (std::string (*entry_id), stored_spot ());
    }

    fw::task_t<void> leave_after_registration ()
    {
        left = co_await rt::await_result (leave ());
        returned.set ();
    }

    fw::task_t<void> signal_next_ran ()
    {
        next_ran.set ();
        co_return;
    }

    void SetUp () override
    {
        configure ();
        host.start ();
        ASSERT_TRUE (actor_maintenance_join::ready (host));
        services = host.app.advanced ().services ().build_provider ();
        actors = services->get_required<fw::actor_manager_t> ();
        const auto created = actors.get_or_create (fw::actor_id_t (member_id), member_type)
                               .async ()
                               .result_for (signal_limit);
        ASSERT_TRUE (created && *created);
        member = std::get<fw::actor_create_created_t> (created->value ()).actor;
        const auto opened = services->get_required<fw::spot_manager_t> ()
                              .get_or_create (fw::spot_id_t (room_id), room_type)
                              .async ()
                              .result_for (signal_limit);
        ASSERT_TRUE (opened && *opened);
        room = opened->value ().spot;

        node = fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
                 .front ()
                 ->spot_state;
        spots.emplace (node);
        entry_id = spots->resolve_entry_spot_id ();
        ASSERT_TRUE (entry_id.has_value ());
        room_state = node->lane.run_sync ([&] {
            const auto found = node->spot_contexts_by_id.find (room_id);
            return found == node->spot_contexts_by_id.end ()
                     ? nullptr
                     : fw::detail::spot_context_access_t::state (found->second);
        });
        ASSERT_TRUE (room_state);
    }

    // Turns that a failed case left waiting end before the state that they use.
    void TearDown () override
    {
        for (auto *signal : {&go, &finish, &commit_release, &shared->room_leave_release})
            signal->set ();
        host.app.request_stop ();
        if (host.thread.joinable ())
            host.thread.join ();
    }

    fw::user_spot_execution_mode_t mode = fw::user_spot_execution_mode_t::spot_wide;
    void configure ()
    {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (store);
        options.add_relocation_store (std::make_shared<rt::in_memory_relocation_store_t> ());
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (node_rid))
          .listen ("tcp://127.0.0.1:0");
        mesh.channel (channel).server ();
        mesh.add_entry_spot<entry_t> ([shared = shared] (fw::entry_spot_context_t context) {
            return std::make_shared<entry_t> (std::move (context), shared);
        });
        mesh
          .add_spot_factory<room_t> (
            room_type,
            [shared = shared] (fw::spot_context_t context) {
                return std::make_shared<room_t> (std::move (context), shared);
            },
            [mode = mode] (auto &factory) {
                factory.set_execution_mode (mode);
                if (mode == fw::user_spot_execution_mode_t::per_actor)
                    factory.recreate_on_relocation ();
                else
                    factory.disable_relocation ();
            })
          .add_actor_factory<member_t, member_factory_t> (
            member_type, std::make_shared<member_factory_t> (shared),
            [] (auto &factory) { factory.disable_relocation (); });
    }

    void open_other_room ()
    {
        const auto opened = services->get_required<fw::spot_manager_t> ()
                              .get_or_create (fw::spot_id_t ("other-room"), room_type)
                              .async ()
                              .result_for (signal_limit);
        ASSERT_TRUE (opened && *opened);
        other_room = opened->value ().spot;
    }

    void join_other_room ()
    {
        ASSERT_NO_FATAL_FAILURE (open_other_room ());
        shared->room_joined_work = [this] () -> fw::task_t<void> {
            next_ran.set ();
            co_return;
        };
        ASSERT_NO_FATAL_FAILURE (send_move ("other-room"));
        ASSERT_TRUE (next_ran.reached ());
        ASSERT_NO_FATAL_FAILURE (expect_served (31));
    }

    void send_move (std::string target)
    {
        const auto sent = services->get_required<fw::actor_client_t> ()
                            .send (fw::actor_id_t (member_id), move_t{std::move (target)})
                            .async ()
                            .result_for (signal_limit);
        ASSERT_TRUE (sent && *sent);
    }

    void close_room (bool expected)
    {
        const auto closed =
          services->get_required<fw::spot_manager_t> ().close (*room).result_for (signal_limit);
        ASSERT_TRUE (closed && *closed);
        ASSERT_EQ (expected, closed->value ());
    }

    void submit_join ()
    {
        ASSERT_NO_FATAL_FAILURE (send_move (room_id));
        ASSERT_TRUE (shared->join_completed.reached ()) << "The Join did not complete";
    }

    void join_room ()
    {
        ASSERT_NO_FATAL_FAILURE (submit_join ());
        ASSERT_TRUE (joined_as_accepted ());
        ASSERT_TRUE (shared->entry_left_entered.reached ());
        // The reply shows that the Actor's queue is open in the User Spot.
        ASSERT_NO_FATAL_FAILURE (expect_served (17));
    }

    bool joined_as_accepted ()
    {
        std::lock_guard lock (shared->mutex);
        return shared->completion
               && std::holds_alternative<fw::actor_join_accepted_t> (*shared->completion);
    }

    void expect_served (int value)
    {
        const auto reply = services->get_required<fw::actor_client_t> ()
                             .request (fw::actor_id_t (member_id), probe_t{value})
                             .async<probe_t> ()
                             .result_for (signal_limit);
        ASSERT_TRUE (reply && *reply);
        ASSERT_EQ (value, reply->value ().value);
    }

    std::shared_ptr<member_t> instance () const
    {
        std::lock_guard lock (shared->mutex);
        return shared->member.lock ();
    }

    fw::task_t<void> leave ()
    {
        const auto actor = instance ();
        auto context = fw::detail::spot_context_access_t::create (room_state);
        co_await context.leave_actor (*actor);
    }

    std::string stored_spot ()
    {
        const auto found = actors.find_spot (fw::actor_id_t (member_id)).result_for (signal_limit);
        return found && *found && found->value () ? std::string (found->value ()->spot_id ())
                                                  : std::string{};
    }

    // Runs work in one handler turn of the User Spot.
    void run_in_room (work_t work)
    {
        {
            std::lock_guard lock (shared->mutex);
            shared->room_work = std::move (work);
        }
        rt::messaging::envelope_header_t header;
        header.kind = rt::messaging::message_kind_t::publish;
        header.channel_name = channel;
        header.topic = topic;
        header.message_name = probe_t::packet_name;
        header.content_type = rt::messaging::envelope_codec_t::default_content_type;
        const auto parts = rt::messaging::envelope_codec_t{}.encode_raw_body_parts (
          header, zlink::message_t::from (std::string ("{\"value\":1}")));
        auto submitted = spots->dispatch_subscription (
          fw::detail::spot_context_access_t::create (room_state), topic, parts.items (), *services,
          services->get_required<fw::serializer_registry_t> ());
        ASSERT_TRUE (submitted && submitted.value ()) << "No Spot handler accepted the message";
    }

    // Runs work before or after the next Store write that is conditioned on the Actor's current
    // record.
    void before_next_commit (std::function<fw::task_t<void> ()> work,
                             bool lose_reply = false,
                             std::function<fw::task_t<void> ()> after_work = {})
    {
        store->before_next_write_when (
          [repository = repository,
           key = authority_key] (const fw::store_write_request_t &request) -> fw::task_t<bool> {
              const auto row = co_await repository->read_authority (key);
              const auto *current = std::get_if<fw::authority_snapshot_t> (&row);
              co_return current &&std::ranges::any_of (
                request.conditions, [&] (const auto &condition) {
                    const auto *version = std::get_if<fw::store_version_condition_t> (&condition);
                    return version && version->expected.value == current->store_version;
                });
          },
          std::move (work), lose_reply, std::move (after_work));
    }

    std::shared_ptr<shared_t> shared = std::make_shared<shared_t> ();
    std::shared_ptr<observed_location_store_t> store =
      std::make_shared<observed_location_store_t> ();
    std::shared_ptr<rt::provider_location_repository_t> repository =
      std::make_shared<rt::provider_location_repository_t> (*store);
    const fw::authority_key_t authority_key = rt::actor_authority_key (member_id);
    signal_t entered;
    signal_t go;
    signal_t returned;
    signal_t finish;
    signal_t next_ran;
    signal_t commit_reached;
    signal_t commit_release;
    std::atomic<bool> callback_before_return{false};
    std::atomic<bool> suspended_before_leave{false};
    std::atomic<bool> next_followed_callback{false};
    std::string spot_at_joined;
    std::optional<fw::result_t<void>> left;
    host_t host;
    std::optional<fw::service_provider_t> services;
    fw::actor_manager_t actors;
    std::optional<fw::actor_ref_t> member;
    std::optional<fw::spot_ref_t> room;
    std::optional<fw::spot_ref_t> other_room;
    std::optional<fw::spot_id_t> entry_id;
    std::shared_ptr<fw::detail::spot_node_builder_state_t> node;
    std::optional<fw::detail::spot_node_runtime_t> spots;
    std::shared_ptr<fw::detail::spot_context_state_t> room_state;
};

class ActorLeaveModes : public ActorLeaveMembership,
                        public testing::WithParamInterface<fw::user_spot_execution_mode_t>
{
    void SetUp () override
    {
        mode = GetParam ();
        ActorLeaveMembership::SetUp ();
    }
};

INSTANTIATE_TEST_SUITE_P (Membership,
                          ActorLeaveModes,
                          testing::Values (fw::user_spot_execution_mode_t::spot_wide,
                                           fw::user_spot_execution_mode_t::per_actor));

class ActorLeaveCallbackTurn : public ActorLeaveMembership, public testing::WithParamInterface<bool>
{
};
} // namespace

TEST_P (ActorLeaveCallbackTurn, RunsInItsOwnTurnOfTheSpot)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    run_in_room ([this, suspended = GetParam ()] () -> fw::task_t<void> {
        if (suspended)
            co_await suspend_on_t{entered, go};
        else
            entered.set ();
        suspended_before_leave = !room_state->is_current_callback_thread ();
        left = co_await rt::await_result (leave ());
        callback_before_return = shared->room_leave_entered.is_set ();
        returned.set ();
    });
    ASSERT_TRUE (entered.reached ()) << "The turn did not start";
    if (GetParam ())
        go.set ();
    ASSERT_TRUE (returned.reached ()) << "The leave call did not return";
    ASSERT_TRUE (left && *left);
    EXPECT_EQ (GetParam (), suspended_before_leave.load ());
    EXPECT_FALSE (callback_before_return) << "on_leave_actor started inside the calling turn";

    ASSERT_TRUE (shared->room_leave_entered.reached ()) << "on_leave_actor did not run";
    run_in_room ([this] () -> fw::task_t<void> {
        next_followed_callback = shared->room_leave_finished.is_set ();
        next_ran.set ();
        co_return;
    });
    // The handler either waits in the Spot's queue or has started.
    ASSERT_TRUE (host_lifecycle::wait_until (
      [this] {
          return next_ran.is_set ()
                 || room_state->serial_queue->pending_count (rt::serial_work_lane_t::application)
                      != 0;
      },
      signal_limit));
    EXPECT_FALSE (next_ran.is_set ()) << "A handler ran while on_leave_actor was waiting";
    shared->room_leave_release.set ();
    ASSERT_TRUE (next_ran.reached ());
    EXPECT_TRUE (next_followed_callback) << "A handler ran while on_leave_actor was waiting";
}

INSTANTIATE_TEST_SUITE_P (SpecExecutionGate2,
                          ActorLeaveCallbackTurn,
                          testing::Bool (),
                          [] (const auto &info) {
                              return info.param ? "AfterTheHandlerWaited" : "BeforeAnyWait";
                          });

TEST_F (ActorLeaveMembership, CommitsTheEntrySpotToTheLocationStore)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    ASSERT_EQ (room_id, stored_spot ());
    shared->entry_joined_work = [this] (member_t &) -> fw::task_t<void> {
        const auto found = co_await actors.find_spot (fw::actor_id_t (member_id));
        spot_at_joined = found ? std::string (found->spot_id ()) : std::string{};
    };
    const auto call = leave ().result_for (signal_limit);
    ASSERT_TRUE (call && *call);
    ASSERT_TRUE (shared->entry_joined_entered.reached ());
    EXPECT_EQ (std::string (*entry_id), spot_at_joined)
      << "The commit follows the callback that observes it";
    EXPECT_EQ (std::string (*entry_id), stored_spot ());
    EXPECT_TRUE (shared->room_leave_entered.reached ());
    ASSERT_NO_FATAL_FAILURE (expect_served (19));
}

TEST_F (ActorLeaveMembership, LetsTheEmptyUserSpotClose)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    const auto call = leave ().result_for (signal_limit);
    ASSERT_TRUE (call && *call);
    ASSERT_TRUE (shared->room_leave_finished.reached ());
    ASSERT_NO_FATAL_FAILURE (close_room (true))
      << "The User Spot still counts the Actor as its member";
}

TEST_P (ActorLeaveModes, FailedCommitKeepsTheMembershipAndRunsNoCallback)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    before_next_commit ([repository = repository, key = authority_key] () -> fw::task_t<void> {
        const auto row = co_await repository->read_authority (key);
        const auto &current = std::get<fw::authority_snapshot_t> (row);
        const auto written = co_await repository->compare_exchange_authority (
          key, current.store_version, fw::authority_put_t{current.payload});
        EXPECT_TRUE (std::holds_alternative<fw::authority_stored_t> (written));
    });
    const auto call = leave ().result_for (signal_limit);
    ASSERT_TRUE (call.has_value ());
    ASSERT_FALSE (*call) << "The leave ignored the refused commit";
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, call->error_kind ());
    EXPECT_TRUE (store->intercepted_write_conflicted ());
    EXPECT_EQ (room_id, stored_spot ());
    EXPECT_EQ (room_id, std::string (*spots->actor_spot (*member)));
    EXPECT_EQ (0, shared->entry_joined.load ());
    EXPECT_EQ (0, shared->room_left.load ());
    ASSERT_NO_FATAL_FAILURE (expect_served (23));

    const auto later = leave ().result_for (signal_limit);
    ASSERT_TRUE (later && *later);
    EXPECT_EQ (std::string (*entry_id), stored_spot ());
    EXPECT_TRUE (shared->room_leave_entered.reached ());
}

TEST_F (ActorLeaveMembership, NextLeaveFinishesACommitWhoseReplyWasLost)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    before_next_commit ([] () -> fw::task_t<void> { co_return; }, true);
    const auto lost = leave ().result_for (signal_limit);
    ASSERT_TRUE (lost.has_value ());
    ASSERT_FALSE (*lost);
    ASSERT_EQ (std::string (*entry_id), stored_spot ());
    ASSERT_EQ (room_id, std::string (*spots->actor_spot (*member)));
    EXPECT_EQ (0, shared->entry_joined.load ());
    EXPECT_EQ (0, shared->room_left.load ());

    const auto next = leave ().result_for (signal_limit);
    ASSERT_TRUE (next && *next);
    EXPECT_EQ (std::string (*entry_id), std::string (*spots->actor_spot (*member)));
    EXPECT_EQ (std::string (*entry_id), stored_spot ());
    ASSERT_TRUE (shared->room_leave_finished.reached ()) << "on_leave_actor did not run";
    EXPECT_EQ (1, shared->entry_joined.load ());
    EXPECT_EQ (1, shared->room_left.load ());
    ASSERT_NO_FATAL_FAILURE (expect_served (43));
    ASSERT_NO_FATAL_FAILURE (close_room (true));
}

TEST_P (ActorLeaveModes, SecondLeaveChangesNothing)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    const auto first = leave ().result_for (signal_limit);
    ASSERT_TRUE (first && *first);
    ASSERT_TRUE (shared->room_leave_finished.reached ());
    const auto second = leave ().result_for (signal_limit);
    ASSERT_TRUE (second && *second);
    EXPECT_EQ (1, shared->entry_joined.load ());
    EXPECT_EQ (1, shared->room_left.load ());
    ASSERT_NO_FATAL_FAILURE (expect_served (29));
}

TEST_P (ActorLeaveModes, SourceMembership)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    ASSERT_NO_FATAL_FAILURE (join_other_room ());
    const auto call = leave ().result_for (signal_limit);
    ASSERT_TRUE (call && !*call);
    EXPECT_EQ (fw::framework_error_kind_t::not_found, call->error_kind ());
    EXPECT_EQ ("other-room", stored_spot ());
    EXPECT_EQ (0, shared->entry_joined.load ());
}

TEST_P (ActorLeaveModes, EntryMembershipCallbacks)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    const auto call = leave ().result_for (signal_limit);
    ASSERT_TRUE (call && *call);
    ASSERT_NO_FATAL_FAILURE (join_other_room ());
    ASSERT_TRUE (shared->entry_left_again.reached ());
    EXPECT_TRUE (shared->joined_before_left.load ());
}

TEST_F (ActorLeaveMembership, JoinedRoomSurvivesAnOlderLeave)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    before_next_commit ([this] () -> fw::task_t<void> {
        commit_reached.set ();
        co_await commit_release.wait ();
    });
    const auto leaving = leave ();
    ASSERT_TRUE (commit_reached.reached ());
    ASSERT_NO_FATAL_FAILURE (join_other_room ());
    commit_release.set ();
    const auto finished = leaving.result_for (signal_limit);
    ASSERT_TRUE (finished);
    ASSERT_FALSE (*finished);
    EXPECT_EQ (fw::framework_error_kind_t::not_found, finished->error_kind ());
    ASSERT_TRUE (shared->room_leave_finished.reached ());
    EXPECT_EQ ("other-room", stored_spot ());
    EXPECT_EQ (0, shared->entry_joined.load ());
    EXPECT_EQ (1, shared->room_left.load ());
}

TEST_F (ActorLeaveMembership, SameRoomRejoinSurvivesAnOlderLeave)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    // Hold the first leave after its Store commit has applied Entry, before it touches the lane.
    before_next_commit ({}, false, [this] () -> fw::task_t<void> {
        commit_reached.set ();
        co_await commit_release.wait ();
    });
    const auto older = leave ();
    ASSERT_TRUE (commit_reached.reached ());
    const auto newer = leave ().result_for (signal_limit);
    ASSERT_TRUE (newer && *newer);
    ASSERT_TRUE (shared->room_leave_finished.reached ());
    ASSERT_EQ (std::string (*entry_id), stored_spot ());

    shared->room_joined_work = [this] () -> fw::task_t<void> {
        next_ran.set ();
        co_return;
    };
    ASSERT_NO_FATAL_FAILURE (send_move (room_id));
    ASSERT_TRUE (next_ran.reached ());
    ASSERT_NO_FATAL_FAILURE (expect_served (59));

    commit_release.set ();
    const auto finished = older.result_for (signal_limit);
    ASSERT_TRUE (finished && *finished);
    EXPECT_EQ (room_id, stored_spot ());
    EXPECT_EQ (room_id, std::string (*spots->actor_spot (*member)));
    EXPECT_EQ (1, shared->entry_joined.load ());
    EXPECT_EQ (1, shared->room_left.load ());
    const auto native = node->native_node.lock ();
    ASSERT_TRUE (native);
    const auto actor = native->resolve_actor_async (*member).result ().value ();
    ASSERT_TRUE (actor);
    EXPECT_EQ (room_id, native->objects ().actor_membership (*actor));
    ASSERT_NO_FATAL_FAILURE (expect_served (61));
    ASSERT_NO_FATAL_FAILURE (close_room (false));
}

TEST_F (ActorLeaveMembership, EntryTurnMembership)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    const auto entry_state = node->lane.run_sync ([&] {
        const auto found = node->spot_contexts_by_id.find (std::string (*entry_id));
        return found == node->spot_contexts_by_id.end ()
                 ? nullptr
                 : fw::detail::spot_context_access_t::state (found->second);
    });
    ASSERT_TRUE (entry_state);
    const auto key = std::string (member_type) + ":" + member_id;
    const auto epoch_before_move =
      node->lane.run_sync ([&] { return node->actor_membership_epochs.at (key); });
    auto entry_turn = entry_state->run_serial_task ("entry-leave", [this] () -> fw::task_t<void> {
        left = co_await rt::await_result (leave ());
        callback_before_return = shared->room_leave_entered.is_set ();
        entered.set ();
        co_await go.wait ();
    });
    ASSERT_TRUE (entered.reached ()) << "The Entry Spot turn did not start";
    ASSERT_TRUE (left && *left);
    EXPECT_FALSE (callback_before_return) << "on_leave_actor started inside the calling turn";
    EXPECT_EQ (std::string (*entry_id), stored_spot ());
    go.set ();
    const auto turn_done = entry_turn.result_for (signal_limit);
    ASSERT_TRUE (turn_done && *turn_done);
    ASSERT_TRUE (shared->entry_joined_entered.reached ());

    ASSERT_NO_FATAL_FAILURE (join_other_room ());
    ASSERT_TRUE (shared->room_leave_finished.reached ());
    EXPECT_EQ (1, shared->room_left.load ());
    shared->room_joined_work = [this] () -> fw::task_t<void> {
        finish.set ();
        co_return;
    };
    ASSERT_NO_FATAL_FAILURE (send_move (room_id));
    ASSERT_TRUE (finish.reached ());
    ASSERT_NO_FATAL_FAILURE (expect_served (59));
    // Both room_id and other-room use room_t, so wait for other-room's leave callback too.
    ASSERT_TRUE (
      host_lifecycle::wait_until ([this] { return shared->room_left.load () == 2; }, signal_limit));
    const auto epoch_after_rejoin =
      node->lane.run_sync ([&] { return node->actor_membership_epochs.at (key); });
    EXPECT_GT (epoch_after_rejoin, epoch_before_move);
    ASSERT_EQ (room_id, stored_spot ());
    EXPECT_EQ (room_id, std::string (*spots->actor_spot (*member)));
    const auto native = node->native_node.lock ();
    ASSERT_TRUE (native);
    const auto actor = native->resolve_actor_async (*member).result ().value ();
    ASSERT_TRUE (actor);
    EXPECT_EQ (room_id, native->objects ().actor_membership (*actor));
    EXPECT_EQ (1, shared->entry_joined.load ());
    EXPECT_EQ (2, shared->room_left.load ());
    ASSERT_NO_FATAL_FAILURE (expect_served (61));
    ASSERT_NO_FATAL_FAILURE (close_room (false));
}

TEST_P (ActorLeaveModes, NewRoomKeepsNativeMembershipAfterEntryReturns)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    shared->entry_joined_work = [this] (member_t &) -> fw::task_t<void> {
        entered.set ();
        co_await go.wait ();
    };
    const auto leaving = leave ();
    ASSERT_TRUE (entered.reached ());
    const auto finished = leaving.result_for (signal_limit);
    ASSERT_TRUE (finished && *finished);
    ASSERT_NO_FATAL_FAILURE (open_other_room ());
    shared->room_joined_work = [this] { return signal_next_ran (); };
    ASSERT_NO_FATAL_FAILURE (send_move ("other-room"));
    go.set ();
    ASSERT_TRUE (next_ran.reached ());
    ASSERT_NO_FATAL_FAILURE (expect_served (31));
    ASSERT_TRUE (shared->entry_left_again.reached ());
    EXPECT_TRUE (shared->joined_before_left.load ());
    ASSERT_TRUE (shared->room_leave_finished.reached ());
    const auto native = node->native_node.lock ();
    ASSERT_TRUE (native);
    const auto actor = native->resolve_actor_async (*member).result ().value ();
    ASSERT_TRUE (actor);
    EXPECT_EQ ("other-room", native->objects ().actor_membership (*actor));
    const auto closed =
      services->get_required<fw::spot_manager_t> ().close (*other_room).result_for (signal_limit);
    ASSERT_TRUE (closed && *closed);
    EXPECT_FALSE (closed->value ());
}

TEST_F (ActorLeaveMembership, AbortedMoveRestoresTheEntryMembership)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    const auto native = node->native_node.lock ();
    ASSERT_TRUE (native);
    const auto actor = native->resolve_actor_async (*member).result ().value ();
    ASSERT_TRUE (actor);
    auto target = *actor;
    target.kind = rt::stateful::object_kind_t::user_spot;
    target.key = "other-room";
    target.node_id = "other-node";
    auto &objects = native->objects ();
    const auto move =
      objects.begin_remote_membership_move_async (*actor, target).result ().value ();
    ASSERT_EQ (rt::stateful::stateful_error_t::none, move.first);
    const auto finished = leave ().result_for (signal_limit);
    const auto aborted = objects.abort_membership_move_async (move.second).result ().value ();
    ASSERT_EQ (rt::stateful::stateful_error_t::none, aborted);
    ASSERT_TRUE (finished && *finished);
    ASSERT_TRUE (shared->room_leave_finished.reached ());
    EXPECT_EQ (std::string (*entry_id), objects.actor_membership (*actor));
}

TEST_F (ActorLeaveMembership, EntryCallbackSeesTheNativeMembership)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    const auto native = node->native_node.lock ();
    ASSERT_TRUE (native);
    const auto actor = native->resolve_actor_async (*member).result ().value ();
    ASSERT_TRUE (actor);
    shared->entry_joined_work = [this, native, actor] (member_t &) -> fw::task_t<void> {
        EXPECT_EQ (std::string (*entry_id), native->objects ().actor_membership (*actor));
        co_return;
    };
    const auto finished = leave ().result_for (signal_limit);
    ASSERT_TRUE (finished && *finished);
    ASSERT_TRUE (shared->room_leave_finished.reached ());
}

TEST_P (ActorLeaveModes, SourceApplicationTurn)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    shared->entry_joined_work = [this] (member_t &) -> fw::task_t<void> {
        entered.set ();
        co_await go.wait ();
    };
    const auto left_room = leave ().result_for (signal_limit);
    ASSERT_TRUE (left_room && *left_room);
    ASSERT_TRUE (entered.reached ());
    run_in_room ([this] () -> fw::task_t<void> {
        next_ran.set ();
        go.set ();
        co_return;
    });
    ASSERT_TRUE (next_ran.reached ());
    ASSERT_TRUE (shared->room_leave_finished.reached ());
}

TEST_P (ActorLeaveModes, CloseWhileEntryIsJoiningPreservesTheSourceCallback)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    shared->entry_joined_work = [this] (member_t &) -> fw::task_t<void> {
        entered.set ();
        co_await go.wait ();
    };
    const auto leaving = leave ();
    ASSERT_TRUE (entered.reached ());
    const auto left_room = leaving.result_for (signal_limit);
    ASSERT_TRUE (left_room && *left_room);
    const auto closing = services->get_required<fw::spot_manager_t> ().close (*room);
    go.set ();
    const auto closed = closing.result_for (signal_limit);
    ASSERT_TRUE (closed && *closed && closed->value ());
    EXPECT_TRUE (shared->left_before_closing.load ());
    ASSERT_TRUE (shared->room_leave_finished.reached ()) << "on_leave_actor did not run";
    EXPECT_EQ (1, shared->room_left.load ());
}

TEST_F (ActorLeaveMembership, CloseWhileTheNextRoomIsJoiningPreservesTheSourceCallback)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    ASSERT_NO_FATAL_FAILURE (open_other_room ());
    shared->room_leave_release.set ();
    shared->room_joined_work = [this] () -> fw::task_t<void> {
        entered.set ();
        co_await go.wait ();
    };
    ASSERT_NO_FATAL_FAILURE (send_move ("other-room"));
    ASSERT_TRUE (entered.reached ());
    // A Join keeps the Actor as a member of the source until on_leave_actor is submitted.
    ASSERT_NO_FATAL_FAILURE (close_room (false));
    go.set ();
    ASSERT_TRUE (shared->room_leave_finished.reached ()) << "on_leave_actor did not run";
    ASSERT_NO_FATAL_FAILURE (expect_served (41));
    ASSERT_NO_FATAL_FAILURE (close_room (true));
    EXPECT_EQ (1, shared->room_left.load ());
}

TEST_F (ActorLeaveMembership, ConcurrentLeavesPublishOnce)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->room_leave_release.set ();
    before_next_commit ([this] () -> fw::task_t<void> {
        commit_reached.set ();
        co_await commit_release.wait ();
    });
    const auto first = leave ();
    ASSERT_TRUE (commit_reached.reached ());
    const auto second = leave ().result_for (signal_limit);
    commit_release.set ();
    ASSERT_TRUE (second && *second);
    const auto finished = first.result_for (signal_limit);
    ASSERT_TRUE (finished && *finished);
    ASSERT_TRUE (shared->room_leave_finished.reached ());
    EXPECT_EQ (1, shared->entry_joined.load ());
    EXPECT_EQ (1, shared->room_left.load ());
}

TEST_F (ActorLeaveMembership, DestroyBeforeTheCommitIsRefused)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    before_next_commit ([this] () -> fw::task_t<void> {
        commit_reached.set ();
        co_await commit_release.wait ();
    });
    const auto call = leave ();
    ASSERT_TRUE (commit_reached.reached ()) << "The leave wrote no membership";
    const auto destroyed = actors.destroy (*member).result_for (signal_limit);
    ASSERT_TRUE (destroyed.has_value ());
    ASSERT_FALSE (*destroyed);
    EXPECT_EQ (fw::framework_error_kind_t::invalid_operation, destroyed->error_kind ());
    commit_release.set ();
    const auto finished = call.result_for (signal_limit);
    ASSERT_TRUE (finished && *finished);
    EXPECT_EQ (std::string (*entry_id), stored_spot ());
    EXPECT_TRUE (shared->room_leave_entered.reached ());
}

TEST_F (ActorLeaveMembership, DestroyInTheEntryCallbackIsAcceptedAfterTheCommit)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    std::optional<fw::result_t<bool>> destroyed;
    shared->entry_joined_work = [this, &destroyed] (member_t &) -> fw::task_t<void> {
        destroyed = co_await rt::await_result (actors.destroy (*member));
    };
    const auto call = leave ().result_for (signal_limit);
    ASSERT_TRUE (call && *call);
    ASSERT_TRUE (shared->entry_joined_entered.reached ());
    ASSERT_TRUE (destroyed && *destroyed);
    EXPECT_TRUE (destroyed->value ());
    EXPECT_TRUE (shared->room_leave_entered.reached ()) << "on_leave_actor did not run";
    EXPECT_TRUE (destroy_completed (node, *member, signal_limit));
    EXPECT_EQ (1, shared->room_left.load ());
}

TEST_F (ActorLeaveMembership, RegisteredJoinOwnsTheMembership)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    ASSERT_NO_FATAL_FAILURE (open_other_room ());
    shared->room_leave_release.set ();
    shared->room_joined_work = [this] { return signal_next_ran (); };
    shared->after_registration = [this] { return leave_after_registration (); };
    ASSERT_NO_FATAL_FAILURE (send_move ("other-room"));
    ASSERT_TRUE (returned.reached ());
    ASSERT_TRUE (left);
    EXPECT_FALSE (*left);
    if (!*left)
        EXPECT_EQ (fw::framework_error_kind_t::unavailable, left->error_kind ());
    ASSERT_TRUE (next_ran.reached ());
    ASSERT_NO_FATAL_FAILURE (expect_served (73));
    EXPECT_EQ ("other-room", stored_spot ());
    EXPECT_EQ (0, shared->entry_joined.load ());
}

TEST_P (ActorLeaveModes, LeaveInTheJoinedCallbackFollowsTheJoin)
{
    shared->room_joined_work = [this] { return leave_in_joined_callback (); };
    ASSERT_NO_FATAL_FAILURE (submit_join ());
    EXPECT_TRUE (joined_as_accepted ());
    ASSERT_TRUE (left && *left);
    EXPECT_FALSE (callback_before_return) << "on_leave_actor started inside the calling turn";
    ASSERT_TRUE (shared->room_leave_entered.reached ()) << "on_leave_actor did not run";
    EXPECT_EQ (1, shared->entry_joined.load ());
    EXPECT_EQ (std::string (*entry_id), stored_spot ());
    shared->room_leave_release.set ();
    ASSERT_TRUE (shared->room_leave_finished.reached ());
    ASSERT_NO_FATAL_FAILURE (expect_served (74));
    EXPECT_EQ (1, shared->completions.load ());
}

TEST_F (ActorLeaveMembership, FailedEntryCallbackKeepsTheLeave)
{
    ASSERT_NO_FATAL_FAILURE (join_room ());
    shared->fail_entry_joined = true;
    const auto call = leave ().result_for (signal_limit);
    ASSERT_TRUE (call.has_value ());
    EXPECT_TRUE (*call) << "The callback failure changed the committed leave";
    EXPECT_TRUE (shared->room_leave_entered.reached ()) << "on_leave_actor did not run";
    EXPECT_EQ (std::string (*entry_id), stored_spot ());
}

TEST_F (ActorLeaveMembership, FailedJoinedCallbackKeepsTheSameNodeJoin)
{
    shared->fail_room_joined = true;
    ASSERT_NO_FATAL_FAILURE (submit_join ());
    EXPECT_TRUE (joined_as_accepted ()) << "The callback failure changed the committed Join";
    EXPECT_TRUE (shared->entry_left_entered.reached ()) << "on_leave_actor did not run";
    EXPECT_EQ (1, shared->entry_left.load ());
    EXPECT_EQ (room_id, stored_spot ());
    ASSERT_NO_FATAL_FAILURE (expect_served (31));
}

TEST (ActorLeaveAfterARemoteJoin, JoinedCallbackMembership)
{
    using namespace actor_maintenance_join;
    auto evidence = std::make_shared<observations_t> ();
    auto locations = std::make_shared<observed_location_store_t> ();
    auto relocations = std::make_shared<rt::in_memory_relocation_store_t> ();
    signal_t accepted;
    host_t source, target;
    release_callbacks_t release_callbacks{*evidence};
    actor_maintenance_join::configure (source, evidence, first_rid, locations, relocations);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    actor_maintenance_join::configure (target, evidence, second_rid, locations, relocations);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto destination = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (peer_ready (services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (peer_ready (destination.get_required<fw::route_mesh_runtime_t> (), first_rid));
    ASSERT_TRUE (set_published_placement_weight (services, 0, &destination));
    ASSERT_TRUE (destination.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), actor_maintenance_join::room_type)
                   .async ()
                   .result ());
    const auto node =
      fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ())
        .front ()
        ->spot_state;
    const auto entry = fw::detail::spot_node_runtime_t (node).resolve_entry_spot_id ();
    ASSERT_TRUE (entry);
    std::vector<std::string> timeline;
    auto push_event = [&] (std::string event) {
        {
            std::lock_guard lock (evidence->mutex);
            timeline.push_back (std::move (event));
        }
        evidence->changed.notify_all ();
    };
    evidence->on_room_leave = [&] (std::string_view spot) {
        if (spot == local_spot)
            push_event ("room:left");
    };
    fw::task_completion_source_t<void> joined_delay;
    std::jthread release_joined_delay;
    evidence->joined_view = [&] (fw::actor_id_t id) -> fw::task_t<void> {
        push_event ("room:joined-start");
        co_await leave_joined_view (std::weak_ptr (node), accepted, std::move (id), actor_type,
                                    local_spot);
        push_event ("room:leave-ended");
        release_joined_delay = std::jthread ([&joined_delay] {
            std::this_thread::sleep_for (std::chrono::milliseconds (50));
            joined_delay.complete (fw::result_t<void>::success ());
        });
        co_await joined_delay.task ();
        push_event ("room:joined-end");
    };
    ASSERT_TRUE (services.get_required<fw::actor_client_t> ()
                   .send (fw::actor_id_t (actor_id), move_t{local_spot})
                   .async ()
                   .result ());
    ASSERT_TRUE (accepted.reached ());
    const auto completed = evidence->join_completed.task ().result_for (signal_limit);
    ASSERT_TRUE (completed && *completed);
    ASSERT_TRUE (host_lifecycle::wait_until (
      [&] {
          std::lock_guard lock (evidence->mutex);
          return evidence->entry_joined != 0
                 && std::find (timeline.begin (), timeline.end (), "room:left") != timeline.end ();
      },
      signal_limit));
    const auto reply = destination.get_required<fw::actor_client_t> ()
                         .request (fw::actor_id_t (actor_id), probe_t{75})
                         .async<probe_t> ()
                         .result_for (signal_limit);
    ASSERT_TRUE (reply && *reply);
    EXPECT_EQ (75, reply->value ().value);
    auto manager = destination.get_required<fw::actor_manager_t> ();
    const auto found = manager.find_spot (fw::actor_id_t (actor_id)).result_for (signal_limit);
    ASSERT_TRUE (found && *found && found->value ());
    EXPECT_EQ (std::string (*entry), std::string (found->value ()->spot_id ()));
    EXPECT_EQ (second_rid, found->value ()->node_rid ().value ());
    std::lock_guard lock (evidence->mutex);
    EXPECT_EQ (1, evidence->entry_joined);
    EXPECT_EQ ((std::vector<std::string>{"room:joined-start", "room:leave-ended", "room:joined-end",
                                         "room:left"}),
               timeline);
    ASSERT_EQ (1u, evidence->completions.size ());
    EXPECT_TRUE (
      std::holds_alternative<fw::actor_join_accepted_t> (evidence->completions.front ()));
}

// The Actor arrives from another node, so its membership was committed by the remote Join.
// An accepted request during capture keeps normalization after dispatch opens, so leave_actor must
// wait for relocation publication before reading the Store.
TEST (ActorLeaveAfterARemoteJoin, CommitsTheEntrySpotOfTheCurrentNode)
{
    using namespace actor_maintenance_join;
    auto evidence = std::make_shared<observations_t> ();
    evidence->actor_capture = std::make_shared<actor_relocation_gate_t> ();
    auto locations = std::make_shared<observed_location_store_t> ();
    auto repository = std::make_shared<rt::provider_location_repository_t> (*locations);
    auto relocations = std::make_shared<rt::in_memory_relocation_store_t> ();
    signal_t normalization_reached;
    signal_t normalization_release;
    std::string authority_store_key;
    host_t source, target;
    struct release_gates_t
    {
        std::shared_ptr<actor_relocation_gate_t> capture;
        signal_t &normalization;
        ~release_gates_t ()
        {
            capture->release.complete (fw::result_t<void>::success ());
            normalization.set ();
        }
    } release_gates{evidence->actor_capture, normalization_release};
    release_callbacks_t release_callbacks{*evidence};
    actor_maintenance_join::configure (source, evidence, first_rid, locations, relocations);
    source.start ();
    ASSERT_TRUE (ready (source));
    auto source_services = source.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (source_services.get_required<fw::actor_manager_t> ()
                   .get_or_create (fw::actor_id_t (actor_id), actor_type)
                   .async ()
                   .result ());
    ASSERT_TRUE (set_published_placement_weight (source_services, 0));
    actor_maintenance_join::configure (target, evidence, second_rid, locations, relocations);
    target.start ();
    ASSERT_TRUE (ready (target));
    auto target_services = target.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (
      peer_ready (source_services.get_required<fw::route_mesh_runtime_t> (), second_rid));
    ASSERT_TRUE (target_services.get_required<fw::spot_manager_t> ()
                   .get_or_create (fw::spot_id_t (local_spot), actor_maintenance_join::room_type)
                   .async ()
                   .result ());
    const auto source_native =
      fw::detail::mesh_node_runtime_t::registrations (source.app.advanced ().zlink ())
        .front ()
        ->spot_state->native_node.lock ();
    ASSERT_TRUE (source_native);
    ASSERT_TRUE (source_services.get_required<fw::actor_client_t> ()
                   .send (fw::actor_id_t (actor_id), move_t{local_spot})
                   .async ()
                   .result ());
    const auto capture_entered = evidence->actor_capture->entered.task ().result_for (signal_limit);
    ASSERT_TRUE (capture_entered && *capture_entered);
    const auto accepted_before_probe = kernel_accepted (*source_native).result_for (signal_limit);
    ASSERT_TRUE (accepted_before_probe && *accepted_before_probe);
    auto pending_probe = source_services.get_required<fw::actor_client_t> ()
                           .request (fw::actor_id_t (actor_id), probe_t{37})
                           .async<probe_t> ();
    ASSERT_TRUE (wait_kernel_accepted (*source_native, accepted_before_probe->value () + 1,
                                       evidence->callbacks_released.get_token ()));
    locations->before_next_write_when (
      [repository, &authority_store_key, key = rt::actor_authority_key (actor_id)] (
        const fw::store_write_request_t &request) -> fw::task_t<bool> {
          const auto row = co_await repository->read_authority (key);
          const auto *current = std::get_if<fw::authority_snapshot_t> (&row);
          if (!current || current->allocation.target.node_rid.value () != second_rid
              || !rt::finishing_relocation (*current))
              co_return false;
          for (const auto &condition : request.conditions) {
              const auto *version = std::get_if<fw::store_version_condition_t> (&condition);
              if (version && version->expected.value == current->store_version) {
                  authority_store_key = version->key.value;
                  co_return true;
              }
          }
          co_return false;
      },
      [&normalization_reached, &normalization_release] () -> fw::task_t<void> {
          normalization_reached.set ();
          co_await normalization_release.wait ();
      });
    evidence->actor_capture->release.complete (fw::result_t<void>::success ());
    const auto joined = evidence->join_completed.task ().result_for (signal_limit);
    ASSERT_TRUE (joined && *joined);
    ASSERT_TRUE (normalization_reached.reached ()) << "The remote Join did not defer normalization";
    ASSERT_FALSE (authority_store_key.empty ());
    const auto sealed =
      repository->read_authority (rt::actor_authority_key (actor_id)).result_for (signal_limit);
    ASSERT_TRUE (sealed && *sealed);
    const auto *sealed_snapshot = std::get_if<fw::authority_snapshot_t> (&sealed->value ());
    ASSERT_TRUE (sealed_snapshot);
    ASSERT_TRUE (rt::finishing_relocation (*sealed_snapshot).has_value ());

    const auto node =
      fw::detail::mesh_node_runtime_t::registrations (target.app.advanced ().zlink ())
        .front ()
        ->spot_state;
    const auto entry_id = fw::detail::spot_node_runtime_t (node).resolve_entry_spot_id ();
    ASSERT_TRUE (entry_id.has_value ());
    std::shared_ptr<fw::detail::spot_context_state_t> room;
    std::shared_ptr<void> instance;
    node->lane.run_sync ([&] {
        room = fw::detail::spot_context_access_t::state (node->spot_contexts_by_id.at (local_spot));
        instance = node->actor_instances.at (std::string (actor_type) + ":" + actor_id);
    });
    auto context = fw::detail::spot_context_access_t::create (room);
    // Release normalization only after leave_actor reads the sealed authority row. Without
    // await_actor_relocation_publication, commit_accepted_actor_join sees that sealed row and
    // fails with Unavailable.
    locations->after_next_read (authority_store_key,
                                [&normalization_release] () -> fw::task_t<void> {
                                    normalization_release.set ();
                                    co_return;
                                });
    // The callbacks are registered for the fixture's Actor type, not for its framework base.
    const auto left =
      context.leave_actor (*static_cast<actor_maintenance_join::actor_t *> (instance.get ()))
        .result_for (signal_limit);
    ASSERT_TRUE (left && *left);
    const auto served = pending_probe.result_for (signal_limit);
    ASSERT_TRUE (served && *served);
    EXPECT_EQ (37, served->value ().value);
    auto manager = target_services.get_required<fw::actor_manager_t> ();
    const auto found = manager.find_spot (fw::actor_id_t (actor_id)).result_for (signal_limit);
    ASSERT_TRUE (found && *found && found->value ());
    EXPECT_EQ (std::string (*entry_id), std::string (found->value ()->spot_id ()));
    EXPECT_EQ (second_rid, found->value ()->node_rid ().value ());
    std::lock_guard lock (evidence->mutex);
    EXPECT_EQ (1, evidence->entry_joined);
}

namespace
{
constexpr auto two_member_a_id = "member-a";
constexpr auto two_member_b_id = "member-b";
constexpr auto two_member_room_id = "two-member-room";

struct two_member_turn_guard_t
{
    std::atomic<bool> &active;
    std::atomic<bool> &finished;
    signal_t &exited;

    ~two_member_turn_guard_t ()
    {
        active.store (false, std::memory_order_release);
        finished.store (true, std::memory_order_release);
        exited.set ();
    }
};

class two_member_t;

struct two_member_shared_t
{
    std::shared_ptr<two_member_t> find_member (const std::string &id) const
    {
        std::lock_guard lock (mutex);
        const auto found = members.find (id);
        return found == members.end () ? nullptr : found->second.lock ();
    }

    mutable std::mutex mutex;
    std::map<std::string, std::weak_ptr<two_member_t>> members;
    std::shared_ptr<fw::detail::spot_context_state_t> room_state;

    std::atomic<bool> start_timer_in_a_turn{false};
    std::atomic<bool> hold_room_leave{false};
    std::atomic<bool> leave_other_on_join{false};
    std::string hold_entry_joined_actor;

    std::atomic<bool> a_turn_active{false};
    std::atomic<bool> a_finished{false};
    std::atomic<bool> overlap_detected{false};
    std::atomic<bool> b_leave_before_a_return{false};
    std::atomic<bool> b_leave_saw_a_finished{false};
    std::atomic<bool> b_leave_owned_spot_turn{false};
    std::atomic<bool> a_leave_saw_a_finished{false};
    std::atomic<bool> spot_handler_saw_a_finished{false};
    std::atomic<bool> timer_saw_a_finished{false};
    std::atomic<bool> b_entry_joined_finished{false};
    std::atomic<bool> b_entry_joined_finished_when_a_resumed{false};
    std::atomic<int> entry_left_count{0};
    std::atomic<int> room_left_count{0};

    std::optional<fw::result_t<void>> a_leave_result;

    signal_t a_entered;
    signal_t a_leave_returned;
    signal_t start_timer_now;
    signal_t timer_started;
    signal_t a_release;
    signal_t a_handler_exited;
    signal_t spot_handler_entered;
    signal_t timer_entered;
    signal_t a_leave_entered;
    signal_t a_leave_release;
    signal_t a_leave_finished;
    signal_t b_leave_entered;
    signal_t b_leave_release;
    signal_t b_leave_finished;
    signal_t a_entry_joined_entered;
    signal_t b_entry_joined_entered;
    signal_t b_entry_joined_release;

    void release_all ()
    {
        for (auto *signal : {&start_timer_now, &a_release, &a_leave_release, &b_leave_release,
                             &b_entry_joined_release})
            signal->set ();
    }
};

struct two_member_release_guard_t
{
    std::shared_ptr<two_member_shared_t> shared;
    ~two_member_release_guard_t ()
    {
        if (shared)
            shared->release_all ();
    }
};

class two_member_t final : public fw::actor_t
{
  public:
    two_member_t (fw::actor_context_t context, std::shared_ptr<two_member_shared_t> shared) :
        _context (std::move (context)), _shared (std::move (shared))
    {
    }
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }

  private:
    fw::actor_context_t _context;
    std::shared_ptr<two_member_shared_t> _shared;
};

class two_member_factory_t final : public fw::actor_factory_t<two_member_t>
{
  public:
    explicit two_member_factory_t (std::shared_ptr<two_member_shared_t> shared) :
        _shared (std::move (shared))
    {
    }
    fw::task_t<std::shared_ptr<two_member_t>> create (fw::actor_context_t context,
                                                      std::stop_token) override
    {
        auto created = std::make_shared<two_member_t> (std::move (context), _shared);
        const std::string id (created->context ().actor_id ().value ());
        std::lock_guard lock (_shared->mutex);
        _shared->members[id] = created;
        co_return created;
    }

  private:
    std::shared_ptr<two_member_shared_t> _shared;
};

class two_member_entry_t final : public fw::entry_spot_t<two_member_t>
{
  public:
    two_member_entry_t (fw::entry_spot_context_t context,
                        std::shared_ptr<two_member_shared_t> shared) :
        _context (std::move (context)), _shared (std::move (shared))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_send<&two_member_entry_t::move> ();
        _context.handlers ().add_actor_request<&two_member_entry_t::probe> ();
    }
    void move (two_member_t &actor, fw::message_context_t &, const move_t &request)
    {
        actor.context ().join_spot (fw::spot_id_t (request.target)).defer ();
    }
    probe_t probe (two_member_t &, fw::message_context_t &, const probe_t &request)
    {
        return request;
    }
    fw::task_t<void> on_actor_joined (two_member_t &actor) override
    {
        const std::string id (actor.context ().actor_id ().value ());
        bool should_hold = false;
        {
            std::lock_guard lock (_shared->mutex);
            should_hold = _shared->hold_entry_joined_actor == id;
        }
        if (id == two_member_a_id)
            _shared->a_entry_joined_entered.set ();
        if (id == two_member_b_id) {
            _shared->b_entry_joined_entered.set ();
            if (should_hold)
                co_await _shared->b_entry_joined_release.wait ();
            _shared->b_entry_joined_finished.store (true, std::memory_order_release);
        }
    }
    fw::task_t<void> on_leave_actor (two_member_t &) override
    {
        _shared->entry_left_count.fetch_add (1, std::memory_order_release);
        co_return;
    }

  private:
    fw::entry_spot_context_t _context;
    std::shared_ptr<two_member_shared_t> _shared;
};

class two_member_room_t;

struct two_member_timer_t
{
    fw::task_t<void> handle (two_member_room_t &spot, const fw::timer_tick_t &);
};

class two_member_room_t final : public fw::spot_t<two_member_t>
{
  public:
    two_member_room_t (fw::spot_context_t context, std::shared_ptr<two_member_shared_t> shared) :
        _context (std::move (context)), _shared (std::move (shared))
    {
    }
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_actor_send<&two_member_room_t::leave_target> ();
        _context.handlers ().add_subscribe<&two_member_room_t::spot_probe> (channel, topic);
        _context.handlers ().add_actor_request<&two_member_room_t::probe> ();
    }
    fw::task_t<void> on_closing (const fw::spot_closing_context_t &, std::stop_token) override
    {
        if (_has_timer) {
            _has_timer = false;
            co_await _timer.cancel ();
        }
    }
    fw::task_t<void> leave_target (two_member_t &, fw::message_context_t &, const move_t &request)
    {
        auto target = _shared->find_member (request.target);
        if (!target)
            co_return;
        _shared->a_turn_active.store (true, std::memory_order_release);
        two_member_turn_guard_t guard{_shared->a_turn_active, _shared->a_finished,
                                      _shared->a_handler_exited};
        _shared->a_entered.set ();
        auto result = co_await rt::await_result (_context.leave_actor (*target));
        _shared->a_leave_result.emplace (std::move (result));
        if (request.target == two_member_b_id) {
            _shared->b_leave_before_a_return.store (_shared->b_leave_entered.is_set (),
                                                    std::memory_order_release);
            _shared->b_entry_joined_finished_when_a_resumed.store (
              _shared->b_entry_joined_finished.load (std::memory_order_acquire),
              std::memory_order_release);
        }
        _shared->a_leave_returned.set ();
        if (_shared->start_timer_in_a_turn.load (std::memory_order_acquire)) {
            co_await _shared->start_timer_now.wait ();
            if (!_has_timer) {
                _timer = _context.add_timer<two_member_timer_t> ("two-member-gate-timer", 5ms);
                _has_timer = true;
            }
            _shared->timer_started.set ();
        }
        co_await _shared->a_release.wait ();
    }
    fw::task_t<void> spot_probe (const probe_t &)
    {
        if (_shared->a_turn_active.load (std::memory_order_acquire))
            _shared->overlap_detected.store (true, std::memory_order_release);
        _shared->spot_handler_saw_a_finished.store (
          _shared->a_finished.load (std::memory_order_acquire), std::memory_order_release);
        _shared->spot_handler_entered.set ();
        co_return;
    }
    void record_timer_tick ()
    {
        if (_shared->a_turn_active.load (std::memory_order_acquire))
            _shared->overlap_detected.store (true, std::memory_order_release);
        if (!_shared->timer_entered.is_set ()) {
            _shared->timer_saw_a_finished.store (
              _shared->a_finished.load (std::memory_order_acquire), std::memory_order_release);
            _shared->timer_entered.set ();
        }
    }
    probe_t probe (two_member_t &, fw::message_context_t &, const probe_t &request)
    {
        return request;
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (two_member_t &) override
    {
        if (_shared->leave_other_on_join.exchange (false)) {
            auto other = _shared->find_member (two_member_a_id);
            _shared->a_leave_result.emplace (
              co_await rt::await_result (_context.leave_actor (*other)));
            _shared->a_leave_returned.set ();
            co_await _shared->a_release.wait ();
        }
    }
    fw::task_t<void> on_leave_actor (two_member_t &actor) override
    {
        const std::string id (actor.context ().actor_id ().value ());
        _shared->room_left_count.fetch_add (1, std::memory_order_release);
        if (_shared->a_turn_active.load (std::memory_order_acquire))
            _shared->overlap_detected.store (true, std::memory_order_release);
        const bool saw_finished = _shared->a_finished.load (std::memory_order_acquire);
        if (id == two_member_a_id) {
            _shared->a_leave_saw_a_finished.store (saw_finished, std::memory_order_release);
            _shared->a_leave_entered.set ();
            if (_shared->hold_room_leave.load (std::memory_order_acquire))
                co_await _shared->a_leave_release.wait ();
            _shared->a_leave_finished.set ();
        } else if (id == two_member_b_id) {
            _shared->b_leave_saw_a_finished.store (saw_finished, std::memory_order_release);
            _shared->b_leave_owned_spot_turn.store (
              _shared->room_state && _shared->room_state->owns_current_serial_turn (),
              std::memory_order_release);
            _shared->b_leave_entered.set ();
            if (_shared->hold_room_leave.load (std::memory_order_acquire))
                co_await _shared->b_leave_release.wait ();
            _shared->b_leave_finished.set ();
        }
    }

  private:
    fw::spot_context_t _context;
    std::shared_ptr<two_member_shared_t> _shared;
    fw::timer_t _timer;
    bool _has_timer = false;
};

fw::task_t<void> two_member_timer_t::handle (two_member_room_t &spot, const fw::timer_tick_t &)
{
    spot.record_timer_tick ();
    co_return;
}

class TwoMemberActorLeave : public testing::Test
{
  protected:
    void SetUpWithMode (fw::user_spot_execution_mode_t mode)
    {
        auto &options = host.app.add_zlink_framework ();
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
        options.add_location_store (store);
        options.add_relocation_store (std::make_shared<rt::in_memory_relocation_store_t> ());
        auto mesh = options.add_route_mesh (mesh_name);
        mesh.set_object_role (fw::object_role_t::server)
          .set_routing_id (zlink::routing_id_t::from (node_rid))
          .listen ("tcp://127.0.0.1:0");
        mesh.channel (channel).server ();
        mesh.add_entry_spot<two_member_entry_t> (
          [shared = shared] (fw::entry_spot_context_t context) {
              return std::make_shared<two_member_entry_t> (std::move (context), shared);
          });
        mesh
          .add_spot_factory<two_member_room_t> (
            room_type,
            [shared = shared] (fw::spot_context_t context) {
                return std::make_shared<two_member_room_t> (std::move (context), shared);
            },
            [mode] (auto &factory) {
                factory.set_execution_mode (mode);
                if (mode == fw::user_spot_execution_mode_t::per_actor)
                    factory.recreate_on_relocation ();
                else
                    factory.disable_relocation ();
            })
          .add_actor_factory<two_member_t, two_member_factory_t> (
            member_type, std::make_shared<two_member_factory_t> (shared),
            [] (auto &factory) { factory.disable_relocation (); });

        host.start ();
        ASSERT_TRUE (actor_maintenance_join::ready (host));
        services = host.app.advanced ().services ().build_provider ();
        actors = services->get_required<fw::actor_manager_t> ();
        const auto opened = services->get_required<fw::spot_manager_t> ()
                              .get_or_create (fw::spot_id_t (two_member_room_id), room_type)
                              .async ()
                              .result_for (signal_limit);
        ASSERT_TRUE (opened && *opened);
        node = fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
                 .front ()
                 ->spot_state;
        spots.emplace (node);
        entry_id = spots->resolve_entry_spot_id ();
        ASSERT_TRUE (entry_id.has_value ());
        room_state = node->lane.run_sync ([&] {
            const auto found = node->spot_contexts_by_id.find (two_member_room_id);
            return found == node->spot_contexts_by_id.end ()
                     ? nullptr
                     : fw::detail::spot_context_access_t::state (found->second);
        });
        ASSERT_TRUE (room_state);
        shared->room_state = room_state;
    }

    void TearDown () override
    {
        shared->release_all ();
        host.app.request_stop ();
        if (host.thread.joinable ())
            host.thread.join ();
    }

    void create_and_join_member (const std::string &id, int expected_left_count, int probe_value)
    {
        const auto created = actors.get_or_create (fw::actor_id_t (id), member_type)
                               .async ()
                               .result_for (signal_limit);
        ASSERT_TRUE (created && *created);
        const auto moved = services->get_required<fw::actor_client_t> ()
                             .send (fw::actor_id_t (id), move_t{two_member_room_id})
                             .async ()
                             .result_for (signal_limit);
        ASSERT_TRUE (moved && *moved);
        ASSERT_TRUE (host_lifecycle::wait_until (
          [&] {
              return shared->entry_left_count.load (std::memory_order_acquire)
                     >= expected_left_count;
          },
          signal_limit));
        const auto reply = services->get_required<fw::actor_client_t> ()
                             .request (fw::actor_id_t (id), probe_t{probe_value})
                             .async<probe_t> ()
                             .result_for (signal_limit);
        ASSERT_TRUE (reply && *reply);
        ASSERT_EQ (probe_value, reply->value ().value);
    }

    void send_leave_command (const std::string &caller_id, const std::string &target_id)
    {
        const auto sent = services->get_required<fw::actor_client_t> ()
                            .send (fw::actor_id_t (caller_id), move_t{target_id})
                            .async ()
                            .result_for (signal_limit);
        ASSERT_TRUE (sent && *sent);
    }

    void post_spot_probe ()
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
          fw::detail::spot_context_access_t::create (room_state), topic, parts.items (), *services,
          services->get_required<fw::serializer_registry_t> ());
        ASSERT_TRUE (submitted && submitted.value ()) << "No Spot handler accepted the message";
    }

    std::string stored_spot (const std::string &id)
    {
        const auto found = actors.find_spot (fw::actor_id_t (id)).result_for (signal_limit);
        return found && *found && found->value () ? std::string (found->value ()->spot_id ())
                                                  : std::string{};
    }

    std::shared_ptr<two_member_shared_t> shared = std::make_shared<two_member_shared_t> ();
    std::shared_ptr<observed_location_store_t> store =
      std::make_shared<observed_location_store_t> ();
    host_t host;
    std::optional<fw::service_provider_t> services;
    fw::actor_manager_t actors;
    std::optional<fw::spot_id_t> entry_id;
    std::shared_ptr<fw::detail::spot_node_builder_state_t> node;
    std::optional<fw::detail::spot_node_runtime_t> spots;
    std::shared_ptr<fw::detail::spot_context_state_t> room_state;
};
} // namespace

class LifecycleMemberLeave : public TwoMemberActorLeave,
                             public testing::WithParamInterface<fw::user_spot_execution_mode_t>
{
};

TEST_P (LifecycleMemberLeave, MembershipCommit)
{
    two_member_release_guard_t guard{shared};
    ASSERT_NO_FATAL_FAILURE (SetUpWithMode (GetParam ()));
    ASSERT_NO_FATAL_FAILURE (create_and_join_member (two_member_a_id, 1, 11));
    shared->leave_other_on_join = true;
    auto joining =
      std::async (std::launch::async, [this] { create_and_join_member (two_member_b_id, 2, 12); });
    EXPECT_TRUE (shared->a_leave_returned.reached ());
    EXPECT_EQ (std::string (*entry_id), stored_spot (two_member_a_id));
    EXPECT_FALSE (shared->a_leave_entered.is_set ());
    shared->a_release.set ();
    joining.get ();
    ASSERT_TRUE (shared->a_leave_result && *shared->a_leave_result);
    EXPECT_TRUE (shared->a_leave_finished.reached ());
}

INSTANTIATE_TEST_SUITE_P (Membership,
                          LifecycleMemberLeave,
                          testing::Values (fw::user_spot_execution_mode_t::spot_wide,
                                           fw::user_spot_execution_mode_t::per_actor));

TEST_F (TwoMemberActorLeave, SpotWideMemberGate)
{
    two_member_release_guard_t guard{shared};
    ASSERT_NO_FATAL_FAILURE (SetUpWithMode (fw::user_spot_execution_mode_t::spot_wide));
    ASSERT_NO_FATAL_FAILURE (create_and_join_member (two_member_a_id, 1, 11));
    ASSERT_NO_FATAL_FAILURE (create_and_join_member (two_member_b_id, 2, 12));
    shared->start_timer_in_a_turn.store (true, std::memory_order_release);
    shared->hold_room_leave.store (true, std::memory_order_release);

    ASSERT_NO_FATAL_FAILURE (send_leave_command (two_member_a_id, two_member_b_id));
    ASSERT_TRUE (shared->a_entered.reached ()) << "Member A handler did not enter";
    ASSERT_TRUE (shared->a_leave_returned.reached ())
      << "SpotWide leave_actor(other) deadlocked inside member A's turn";
    ASSERT_TRUE (shared->a_leave_result && *shared->a_leave_result);

    EXPECT_EQ (std::string (*entry_id), stored_spot (two_member_b_id));
    EXPECT_FALSE (shared->b_leave_before_a_return.load (std::memory_order_acquire));
    EXPECT_FALSE (shared->b_leave_entered.is_set ());
    EXPECT_FALSE (shared->timer_entered.is_set ());

    const auto pending_before_probe =
      room_state->serial_queue->pending_count (rt::serial_work_lane_t::application);
    ASSERT_NO_FATAL_FAILURE (post_spot_probe ());
    ASSERT_TRUE (host_lifecycle::wait_until (
      [this, pending_before_probe] {
          return shared->spot_handler_entered.is_set ()
                 || room_state->serial_queue->pending_count (rt::serial_work_lane_t::application)
                      > pending_before_probe;
      },
      signal_limit));
    EXPECT_FALSE (shared->spot_handler_entered.is_set ())
      << "Spot handler overlapped with member A's active turn";
    const auto pending_after_probe =
      room_state->serial_queue->pending_count (rt::serial_work_lane_t::application);
    ASSERT_GT (pending_after_probe, pending_before_probe);

    shared->start_timer_now.set ();
    ASSERT_TRUE (shared->timer_started.reached ());
    ASSERT_TRUE (host_lifecycle::wait_until (
      [this, pending_after_probe] {
          return shared->timer_entered.is_set ()
                 || room_state->serial_queue->pending_count (rt::serial_work_lane_t::application)
                      > pending_after_probe;
      },
      signal_limit));
    EXPECT_FALSE (shared->spot_handler_entered.is_set ())
      << "Spot handler overlapped with member A's active turn";
    EXPECT_FALSE (shared->b_leave_entered.is_set ())
      << "Member B on_leave_actor overlapped with member A's active turn";
    EXPECT_FALSE (shared->timer_entered.is_set ())
      << "Spot timer overlapped with member A's active turn";
    EXPECT_FALSE (shared->a_handler_exited.is_set ())
      << "Member A turn exited before explicit release";

    shared->a_release.set ();
    ASSERT_TRUE (shared->a_handler_exited.reached ());
    ASSERT_TRUE (shared->b_leave_entered.reached ()) << "Member B on_leave_actor did not run";
    EXPECT_TRUE (shared->b_leave_saw_a_finished.load (std::memory_order_acquire));
    EXPECT_TRUE (shared->b_leave_owned_spot_turn.load (std::memory_order_acquire));
    shared->b_leave_release.set ();
    ASSERT_TRUE (shared->b_leave_finished.reached ());
    ASSERT_TRUE (shared->spot_handler_entered.reached ()) << "Queued Spot handler did not run";
    ASSERT_TRUE (shared->timer_entered.reached ()) << "Spot timer did not run after turn ended";
    ASSERT_TRUE (shared->b_entry_joined_entered.reached ());

    EXPECT_FALSE (shared->overlap_detected.load (std::memory_order_acquire));
    EXPECT_TRUE (shared->spot_handler_saw_a_finished.load (std::memory_order_acquire));
    EXPECT_TRUE (shared->timer_saw_a_finished.load (std::memory_order_acquire));
    EXPECT_EQ (std::string (*entry_id), stored_spot (two_member_b_id));
    EXPECT_EQ (two_member_room_id, stored_spot (two_member_a_id));
}

TEST_F (TwoMemberActorLeave, PerActorMemberLeaveOtherMemberWaitsForCompletion)
{
    two_member_release_guard_t guard{shared};
    ASSERT_NO_FATAL_FAILURE (SetUpWithMode (fw::user_spot_execution_mode_t::per_actor));
    ASSERT_NO_FATAL_FAILURE (create_and_join_member (two_member_a_id, 1, 21));
    ASSERT_NO_FATAL_FAILURE (create_and_join_member (two_member_b_id, 2, 22));
    {
        std::lock_guard lock (shared->mutex);
        shared->hold_entry_joined_actor = two_member_b_id;
    }

    ASSERT_NO_FATAL_FAILURE (send_leave_command (two_member_a_id, two_member_b_id));
    ASSERT_TRUE (shared->a_entered.reached ()) << "Member A handler did not enter";
    ASSERT_TRUE (shared->b_entry_joined_entered.reached ())
      << "Member B leave did not enter Entry Spot callback";
    ASSERT_TRUE (shared->a_leave_returned.reached ());
    EXPECT_EQ (std::string (*entry_id), stored_spot (two_member_b_id));

    shared->b_entry_joined_release.set ();
    shared->a_release.set ();
    ASSERT_TRUE (shared->a_leave_returned.reached ());
    ASSERT_TRUE (shared->a_handler_exited.reached ());
    ASSERT_TRUE (shared->b_leave_finished.reached ());
    ASSERT_TRUE (shared->a_leave_result && *shared->a_leave_result);
    EXPECT_FALSE (shared->b_entry_joined_finished_when_a_resumed.load (std::memory_order_acquire));
    EXPECT_EQ (std::string (*entry_id), stored_spot (two_member_b_id));
    EXPECT_EQ (two_member_room_id, stored_spot (two_member_a_id));
}

TEST_F (TwoMemberActorLeave, PerActorMemberTurn)
{
    two_member_release_guard_t guard{shared};
    ASSERT_NO_FATAL_FAILURE (SetUpWithMode (fw::user_spot_execution_mode_t::per_actor));
    ASSERT_NO_FATAL_FAILURE (create_and_join_member (two_member_a_id, 1, 31));
    shared->hold_room_leave.store (true, std::memory_order_release);

    ASSERT_NO_FATAL_FAILURE (send_leave_command (two_member_a_id, two_member_a_id));
    ASSERT_TRUE (shared->a_entered.reached ()) << "Member A handler did not enter";
    ASSERT_TRUE (shared->a_leave_returned.reached ())
      << "PerActor leave_actor(self) deadlocked inside member A's turn";
    ASSERT_TRUE (shared->a_leave_result && *shared->a_leave_result);

    EXPECT_FALSE (shared->a_leave_entered.is_set ());
    EXPECT_EQ (std::string (*entry_id), stored_spot (two_member_a_id));

    shared->a_release.set ();
    ASSERT_TRUE (shared->a_handler_exited.reached ());
    ASSERT_TRUE (shared->a_leave_entered.reached ()) << "Member A on_leave_actor did not run";
    shared->a_leave_release.set ();
    ASSERT_TRUE (shared->a_leave_finished.reached ());
    ASSERT_TRUE (shared->a_entry_joined_entered.reached ());
    EXPECT_TRUE (shared->a_leave_saw_a_finished.load (std::memory_order_acquire));
    EXPECT_EQ (std::string (*entry_id), stored_spot (two_member_a_id));
}
} // namespace zlink::framework::test::actor_leave_membership
