/* SPDX-License-Identifier: Elastic-2.0 */
// Same-host jobs reach the mailbox in the order their callers submitted them,
// also while the host's application job permits are short. Every order below is
// fixed by a parked thread or a parked lane turn, never by timing.

#include "../support/telemetry_observation.hpp"

#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/stateful/public_host_runtime.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <functional>
#include <future>
#include <latch>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace zlink::framework::runtime::host
{
struct public_host_runtime_test_access_t
{
    static void admit (public_host_runtime_t &host,
                       local_application_dispatch_t dispatch,
                       std::shared_ptr<task_completion_source_t<void>> admitted = {})
    {
        host._local_dispatch_completion_lane.run_sync (
          [&] { host.admit_local_application (std::move (dispatch), {}, std::move (admitted)); });
    }

    static bool post_lane (public_host_runtime_t &host, std::function<void ()> work)
    {
        return host._local_dispatch_completion_lane.try_post (std::move (work));
    }
};
} // namespace zlink::framework::runtime::host

namespace
{
namespace fw = zlink::framework;
namespace host = fw::runtime::host;
namespace foundation = fw::runtime::foundation;
using access_t = host::public_host_runtime_test_access_t;
using queue_t = fw::runtime::application_job_queue_t;
using order_t = std::vector<std::string>;

std::vector<zlink::message_t> payload (const std::string &label)
{
    std::vector<zlink::message_t> parts;
    parts.push_back (zlink::message_t::from (label));
    return parts;
}

// A host without a native object kernel keeps every local job in one FIFO, so a
// test observes one total order across send, request, Spot, multicast and Join.
struct fixture_t
{
    std::vector<std::pair<std::uint64_t, std::uint32_t>> backlog_warnings;
    std::shared_ptr<queue_t> jobs;
    std::shared_ptr<host::public_host_runtime_t> native;
    std::optional<host::spot_t> spot;
    std::optional<host::actor_t> actor;
    std::vector<std::unique_ptr<host::pending_operation_t>> operations;

    explicit fixture_t (std::uint32_t maximum,
                        std::function<void (host::host_options_t &)> configure = {})
    {
        jobs = std::make_shared<queue_t> (
          fw::runtime::application_job_queue_configuration_t{
            fw::application_job_queue_profile_t::balanced, maximum, 1, maximum},
          queue_t::receive_flow_config_failure_sink_t{},
          [this] (std::uint64_t waiting, std::uint32_t limit) {
              backlog_warnings.emplace_back (waiting, limit);
          });
        host::host_options_t options{
          .mesh = {.descriptor = {.mesh_name = "local-job-order",
                                  .node_routing_id =
                                    zlink::routing_id_t::from ("local-node").to_bytes (),
                                  .lifecycle_generation = 1,
                                  .descriptor_revision = 1,
                                  .advertised_endpoint = "tcp://127.0.0.1:0"},
                   .application_jobs = jobs,
                   .runtime_failures =
                     std::make_shared<fw::runtime::runtime_failure_collector_t> ()},
          .object_stable_types = {"framework.spot", "player"}};
        if (configure)
            configure (options);
        native = std::make_shared<host::public_host_runtime_t> (std::move (options));
        native->configure_spot_route_fence_resolver (
          [] (auto, auto, auto) -> fw::task_t<std::optional<host::route_fence_t>> {
              co_return host::route_fence_t{1, 1, 1};
          });
        native->start ();
        spot.emplace (native->get_or_create_spot ("local-spot"));
        actor.emplace (native->create_actor ("player", "local-actor"));
    }

    ~fixture_t ()
    {
        if (native)
            native->close ();
    }

    host::pending_operation_t &operation ()
    {
        return *operations.emplace_back (std::make_unique<host::pending_operation_t> ());
    }

    // The parts outlive a submission that is still waiting for its lane turn.
    std::vector<std::unique_ptr<std::vector<zlink::message_t>>> payloads;
    const std::vector<zlink::message_t> &retain (const std::string &label)
    {
        return *payloads.emplace_back (
          std::make_unique<std::vector<zlink::message_t>> (payload (label)));
    }

    fw::task_t<zlink::submit_result_t> submit_actor_send (const std::string &label)
    {
        return actor->send_to (actor->ref (), retain (label));
    }

    void actor_send (const std::string &label)
    {
        ASSERT_EQ (zlink::submit_result_t::ok, submit_actor_send (label).result ().value ());
    }

    void spot_send (const std::string &label)
    {
        ASSERT_EQ (
          zlink::submit_result_t::ok,
          spot->send_to_spot (native->status ().routing_id (), "local-spot", 1, retain (label))
            .result ()
            .value ());
    }

    foundation::call_id_t actor_request (const std::string &label)
    {
        auto &pending = operation ();
        EXPECT_EQ (zlink::submit_result_t::ok,
                   actor
                     ->request_to (actor->ref (), retain (label), pending,
                                   zlink::send_flags_t::none, std::chrono::seconds (30))
                     .result ()
                     .value ());
        return pending.id;
    }

    foundation::call_id_t spot_request (const std::string &label)
    {
        auto &pending = operation ();
        EXPECT_EQ (zlink::submit_result_t::ok,
                   spot
                     ->request_to_spot (native->status ().routing_id (), "local-spot", 1,
                                        retain (label), pending, zlink::send_flags_t::none,
                                        std::chrono::seconds (30))
                     .result ()
                     .value ());
        return pending.id;
    }

    // The admission of a Spot multicast target, with or without the permit its
    // received original brought.
    void multicast (const std::string &label, queue_t::permit_t permit = {})
    {
        host::local_application_dispatch_t dispatch;
        dispatch.record.kind = host::record_kind_t::spot_multicast;
        dispatch.parts = payload (label);
        dispatch.application_permit = std::move (permit);
        access_t::admit (*native, std::move (dispatch));
    }

    // The admission control of a same-host Actor Join.
    void join (const std::string &label)
    {
        const auto reservation =
          native->transport ().prepare_local_operation_async ().result ().value ();
        ASSERT_TRUE (reservation.has_value ());
        ASSERT_TRUE (native->transport ().register_prepared_local_operation (
          *reservation,
          foundation::operation_registry_t::clock_t::now () + std::chrono::seconds (30),
          [] (foundation::operation_terminal_t, fw::result_t<zlink::message_t>) {}));
        host::local_application_dispatch_t dispatch;
        dispatch.record.kind = host::record_kind_t::spot_control;
        dispatch.record.operation_id = reservation->first;
        dispatch.parts = payload (label);
        access_t::admit (*native, std::move (dispatch));
    }

    void cancel (foundation::call_id_t operation)
    {
        ASSERT_TRUE (native->transport ().fail_local_operation (
          operation, foundation::operation_terminal_t::cancelled));
    }

    std::uint64_t waiters () const { return jobs->snapshot ().capacity_waiters; }
    std::uint64_t in_use () const { return jobs->snapshot ().permits_in_use; }

    // Runs published jobs in mailbox order until nothing more is published.
    order_t run (std::size_t expected)
    {
        order_t ran;
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (10);
        while (ran.size () < expected && std::chrono::steady_clock::now () < deadline) {
            // A lane turn first settles grants that are already on their way.
            (void) native->next_dispatch_activity_async ().result ();
            (void) native
              ->dispatch_ready (
                [&] (const auto &, const auto &record, auto parts, auto permit) {
                    ran.push_back (parts.front ().to_string ());
                    fw::runtime::handler_entry_t entry (record.before_application_handler,
                                                        std::move (permit));
                    if (entry)
                        entry ();
                },
                false)
              .result ()
              .value ();
        }
        return ran;
    }
};

queue_t::permit_batch_t take_all (queue_t &jobs)
{
    return jobs.try_reserve_supply_batch (jobs.snapshot ().effective_max_queued_application_jobs);
}

// A waiter ahead of the local jobs. Both leave the queue's line in one release,
// so while its callback is parked the releasing thread has taken the first local
// job's grant out of the line and has not carried it to the host yet.
class carrier_t
{
  public:
    carrier_t (queue_t &jobs, bool parked) :
        _waiter (jobs.wait_for_supply (
          [this, parked] (std::optional<queue_t::permit_t> permit) {
              _permit = std::move (permit);
              _entered.count_down ();
              if (parked)
                  _leave.wait ();
          },
          queue_t::origin_t::remote))
    {
    }
    ~carrier_t () { finish (); }

    void release (queue_t::permit_batch_t permits)
    {
        _thread = std::thread (
          [permits = std::move (permits)] () mutable { permits.release_without_handler (); });
        _entered.wait ();
    }

    void finish ()
    {
        if (!_thread.joinable ())
            return;
        _leave.count_down ();
        _thread.join ();
        _permit.reset ();
    }

  private:
    std::latch _entered{1}, _leave{1};
    std::optional<queue_t::permit_t> _permit;
    std::thread _thread;
    queue_t::waiter_t _waiter;
};

// The first job's grant is parked between the queue's line and the host. The
// second job either waited behind the first or arrives now and could find a free
// permit. The control lets the first grant arrive before the second one leaves.
void expect_order_across_a_parked_grant (
  const std::function<void (fixture_t &, const std::string &)> &submit)
{
    for (const bool second_waits : {true, false}) {
        for (const bool parked : {true, false}) {
            SCOPED_TRACE (std::string (second_waits ? "second waits" : "second arrives late")
                          + (parked ? ", parked" : ", control"));
            fixture_t fixture (8);
            auto held = take_all (*fixture.jobs);
            ASSERT_EQ (8u, held.size ());
            {
                carrier_t carrier (*fixture.jobs, parked);
                submit (fixture, "first");
                if (second_waits)
                    submit (fixture, "second");
                carrier.release (held.take_batch (2));
                if (!parked)
                    carrier.finish ();
                held.release_without_handler ();
                if (!second_waits)
                    submit (fixture, "second");
                // What could pass the first job has passed it when this turn ends.
                (void) fixture.native->next_dispatch_activity_async ().result ();
            }
            EXPECT_EQ ((order_t{"first", "second"}), fixture.run (2));
            EXPECT_EQ (0u, fixture.in_use ());
            EXPECT_EQ (0u, fixture.waiters ());
        }
    }
}

TEST (LocalJobOrder, ActorSendsKeepOrderAcrossAParkedGrant)
{
    expect_order_across_a_parked_grant (
      [] (fixture_t &fixture, const std::string &label) { fixture.actor_send (label); });
}

TEST (LocalJobOrder, SpotSendsKeepOrderAcrossAParkedGrant)
{
    expect_order_across_a_parked_grant (
      [] (fixture_t &fixture, const std::string &label) { fixture.spot_send (label); });
}

TEST (LocalJobOrder, RequestsKeepOrderAcrossAParkedGrant)
{
    expect_order_across_a_parked_grant (
      [] (fixture_t &fixture, const std::string &label) { (void) fixture.actor_request (label); });
}

TEST (LocalJobOrder, ARequestDoesNotPassAnEarlierSend)
{
    expect_order_across_a_parked_grant ([] (fixture_t &fixture, const std::string &label) {
        if (label == "first")
            fixture.actor_send (label);
        else
            (void) fixture.actor_request (label);
    });
}

TEST (LocalJobOrder, AJobAdmittedAheadOfAPostedGrantStaysBehindIt)
{
    fixture_t fixture (4);
    auto held = take_all (*fixture.jobs);
    fixture.actor_send ("first");
    // The lane runs this turn, then the second admission, then the first grant.
    std::latch running (1), leave (1);
    ASSERT_TRUE (access_t::post_lane (*fixture.native, [&] {
        running.count_down ();
        leave.wait ();
    }));
    running.wait ();
    auto second = fixture.submit_actor_send ("second");
    EXPECT_FALSE (second.await_ready ());
    held.release_without_handler ();
    leave.count_down ();
    EXPECT_EQ (zlink::submit_result_t::ok, second.result ().value ());
    EXPECT_EQ ((order_t{"first", "second"}), fixture.run (2));
    EXPECT_EQ (0u, fixture.in_use ());
}

TEST (LocalJobOrder, EveryKindOfLocalJobSharesOneOrder)
{
    fixture_t fixture (8);
    auto held = take_all (*fixture.jobs);
    fixture.actor_send ("send");
    fixture.join ("join");
    (void) fixture.actor_request ("request");
    fixture.multicast ("multicast");
    fixture.spot_send ("spot-send");
    (void) fixture.spot_request ("spot-request");
    fixture.actor_send ("last");
    held.release_without_handler ();
    EXPECT_EQ (
      (order_t{"send", "join", "request", "multicast", "spot-send", "spot-request", "last"}),
      fixture.run (7));
    EXPECT_EQ (0u, fixture.in_use ());
    EXPECT_EQ (0u, fixture.waiters ());
}

TEST (LocalJobOrder, OneWaiterServesALineLongerThanABatch)
{
    constexpr std::size_t count = fw::runtime::dispatch_limits::receive_batch_messages * 2 + 5;
    fixture_t fixture (static_cast<std::uint32_t> (count));
    auto held = take_all (*fixture.jobs);
    order_t expected;
    for (std::size_t index = 0; index != count; ++index) {
        expected.push_back (std::to_string (index));
        fixture.actor_send (expected.back ());
        ASSERT_EQ (1u, fixture.waiters ());
    }
    held.release_without_handler ();
    EXPECT_EQ (expected, fixture.run (count));
    EXPECT_EQ (0u, fixture.in_use ());
    EXPECT_EQ (0u, fixture.waiters ());
}

TEST (LocalJobOrder, OnePermitAtATimeKeepsTheLineInOrder)
{
    fixture_t fixture (1);
    auto held = take_all (*fixture.jobs);
    order_t expected;
    for (int index = 0; index != 6; ++index) {
        expected.push_back (std::to_string (index));
        index % 2 ? (void) fixture.actor_request (expected.back ())
                  : fixture.actor_send (expected.back ());
    }
    held.release_without_handler ();
    EXPECT_EQ (expected, fixture.run (expected.size ()));
    EXPECT_EQ (1u, fixture.jobs->snapshot ().peak_permits_in_use);
    EXPECT_EQ (0u, fixture.in_use ());
}

TEST (LocalJobOrder, APermitBroughtByAWaitingJobServesTheFront)
{
    fixture_t fixture (2);
    auto held = take_all (*fixture.jobs);
    fixture.actor_send ("first");
    fixture.multicast ("received", held.take ());
    // The received job's permit already published the first job.
    EXPECT_EQ ((order_t{"first"}), fixture.run (1));
    held.release_without_handler ();
    EXPECT_EQ ((order_t{"received"}), fixture.run (1));
    EXPECT_EQ (0u, fixture.in_use ());
    EXPECT_EQ (0u, fixture.waiters ());
}

TEST (LocalJobOrder, WithdrawnRequestsLeaveTheOthersInOrder)
{
    for (const bool expire : {false, true}) {
        SCOPED_TRACE (expire ? "deadline" : "cancel");
        fixture_t fixture (4);
        auto held = take_all (*fixture.jobs);
        const auto front = fixture.actor_request ("front");
        fixture.actor_send ("a");
        const auto middle = fixture.spot_request ("middle");
        fixture.actor_send ("b");
        const auto back = fixture.actor_request ("back");
        if (expire) {
            EXPECT_EQ (3u, fixture.native->transport ()
                             .expire_requests (foundation::operation_registry_t::clock_t::now ()
                                               + std::chrono::seconds (60))
                             .result ()
                             .value ());
        } else {
            fixture.cancel (middle);
            fixture.cancel (front);
            fixture.cancel (back);
        }
        for (const auto &operation : fixture.operations)
            EXPECT_FALSE (operation->completion->task ().result ());
        EXPECT_EQ (1u, fixture.waiters ());
        held.release_without_handler ();
        EXPECT_EQ ((order_t{"a", "b"}), fixture.run (2));
        EXPECT_EQ (0u, fixture.in_use ());
        EXPECT_EQ (0u, fixture.waiters ());
    }
}

TEST (LocalJobOrder, AGrantWhoseRequestWasWithdrawnServesTheNextJob)
{
    for (const bool followed : {true, false}) {
        SCOPED_TRACE (followed ? "followed" : "alone");
        fixture_t fixture (4);
        auto held = take_all (*fixture.jobs);
        {
            carrier_t carrier (*fixture.jobs, true);
            const auto request = fixture.actor_request ("withdrawn");
            if (followed)
                fixture.actor_send ("next");
            carrier.release (held.take_batch (2));
            // The request's grant is on its way while its caller gives up.
            fixture.cancel (request);
            EXPECT_FALSE (fixture.operations.back ()->completion->task ().result ());
        }
        if (followed)
            EXPECT_EQ ((order_t{"next"}), fixture.run (1));
        // Nothing else was published, and the grant has settled when this turn ends.
        EXPECT_FALSE (fixture.native->next_dispatch_activity_async ().result ().value ().first);
        held.release_without_handler ();
        EXPECT_EQ (0u, fixture.in_use ());
        EXPECT_EQ (0u, fixture.waiters ());
        // The line works again after the grant that found it empty.
        held = take_all (*fixture.jobs);
        ASSERT_EQ (4u, held.size ());
        fixture.actor_send ("later");
        EXPECT_EQ (1u, fixture.waiters ());
        held.release_without_handler ();
        EXPECT_EQ ((order_t{"later"}), fixture.run (1));
    }
}

TEST (LocalJobOrder, StopAndCloseEndEveryWaitingJobOnce)
{
    enum class end_t
    {
        stop,
        close,
        close_with_grant_on_its_way
    };
    for (const auto end : {end_t::stop, end_t::close, end_t::close_with_grant_on_its_way}) {
        SCOPED_TRACE (static_cast<int> (end));
        auto drops = std::make_shared<
          fw::test::telemetry_observations_t<fw::message_dispatch_error_event_t>> ();
        fixture_t fixture (4, [drops] (host::host_options_t &options) {
            options.mesh.dispatch.message_flow (fw::message_flow_log_mode_t::normal);
            fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
              options.mesh.dispatch, [drops] (const auto &event) { drops->record (event); });
        });
        auto held = take_all (*fixture.jobs);
        {
            carrier_t carrier (*fixture.jobs, end == end_t::close_with_grant_on_its_way);
            fixture.actor_send ("a");
            (void) fixture.actor_request ("request");
            fixture.spot_send ("b");
            fixture.actor_send ("c");
            if (end == end_t::close_with_grant_on_its_way)
                carrier.release (held.take_batch (2));
            if (end == end_t::stop)
                fixture.jobs->stop ();
            else
                fixture.native->close ();
            if (end != end_t::close)
                EXPECT_EQ (0u, fixture.waiters ());
        }
        fw::test::acknowledge_delivery (std::chrono::steady_clock::now ()
                                        + std::chrono::seconds (5));
        const auto events = drops->snapshot ();
        EXPECT_EQ (3u, events.size ());
        for (const auto &event : events) {
            EXPECT_EQ (fw::dispatch_error_reason_t::shutdown, event.reason);
            EXPECT_EQ (fw::dispatch_error_action_t::drop, event.action);
        }
        fixture.native->close ();
        held.release_without_handler ();
        EXPECT_EQ (0u, fixture.in_use ());
        EXPECT_EQ (0u, fixture.waiters ());
    }
}

// No permit is free, and none has to come back for these results.
TEST (LocalJobOrder, AJobThatArrivesAfterCloseEndsAtOnce)
{
    fixture_t fixture (1);
    const auto held = take_all (*fixture.jobs);
    fixture.native->close ();
    for (const auto kind : {host::record_kind_t::spot_multicast, host::record_kind_t::actor_send}) {
        host::local_application_dispatch_t dispatch;
        dispatch.record.kind = kind;
        dispatch.parts = payload ("late");
        auto admitted = std::make_shared<fw::task_completion_source_t<void>> ();
        auto result = admitted->task ();
        access_t::admit (*fixture.native, std::move (dispatch), admitted);
        ASSERT_TRUE (result.await_ready ());
        EXPECT_FALSE (result.result ());
        EXPECT_EQ (0u, fixture.waiters ());
    }
}

TEST (LocalJobOrder, BacklogWarningCountsJobsNotWaiters)
{
    fixture_t fixture (3);
    for (std::size_t episode = 1; episode <= 2; ++episode) {
        auto held = take_all (*fixture.jobs);
        for (int index = 0; index != 3; ++index)
            fixture.actor_send (std::to_string (index));
        EXPECT_EQ (episode - 1, fixture.backlog_warnings.size ());
        fixture.actor_send ("over");
        fixture.actor_send ("again");
        ASSERT_EQ (episode, fixture.backlog_warnings.size ());
        EXPECT_EQ (4u, fixture.backlog_warnings.back ().first);
        EXPECT_EQ (3u, fixture.backlog_warnings.back ().second);
        held.release_without_handler ();
        EXPECT_EQ (5u, fixture.run (5).size ());
    }
}
} // namespace
