/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/receive_management_test_probe.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <stop_token>
#include <thread>

namespace wire_pb = ::zlink::framework::service::v1;

namespace
{
using namespace zlink::framework;
using namespace std::chrono_literals;
using runtime::mesh::receive_management_test_probe;
using runtime::mesh::receive_management_test_probe_t;
using clock_t = std::chrono::steady_clock;
using deadline_t = receive_management_test_probe_t::deadline_t;

struct management_observation_t
{
    explicit management_observation_t (clock_t::time_point old_deadline) :
        probe{[this] {
                  std::lock_guard lock (mutex);
                  ++starts;
                  changed.notify_all ();
              },
              [this, old_deadline] (deadline_t deadline) {
                  std::lock_guard lock (mutex);
                  if (!held && deadline == old_deadline) {
                      held = true;
                      starts_at_hold = starts;
                      changed.notify_all ();
                      return release.task ();
                  }
                  return task_t<void> (result_t<void>::success ());
              },
              [this] (deadline_t deadline) {
                  std::lock_guard lock (mutex);
                  if (!released && !deadline) {
                      ++waits_before_release;
                      changed.notify_all ();
                  }
                  if (released && deadline && !wait_deadline) {
                      wait_deadline = deadline;
                      starts_at_wait = starts;
                      changed.notify_all ();
                  }
              }}
    {
        receive_management_test_probe = &probe;
    }

    ~management_observation_t () { receive_management_test_probe = nullptr; }

    std::mutex mutex;
    std::condition_variable changed;
    task_completion_source_t<void> release;
    bool held = false;
    bool released = false;
    std::size_t waits_before_release = 0;
    std::size_t starts = 0;
    std::size_t starts_at_hold = 0;
    std::size_t starts_at_wait = 0;
    deadline_t wait_deadline;
    const receive_management_test_probe_t probe;
};

class ReceiveManagement : public testing::Test
{
  protected:
    ReceiveManagement ()
    {
        app.add_zlink_framework ([] (zlink_framework_options_t &options) {
            options.add_location_store (std::make_shared<runtime::in_memory_location_store_t> ());
            options.add_route_mesh ("management")
              .set_object_role (object_role_t::none)
              .set_routing_id (zlink::routing_id_t::from ("management-node"))
              .listen ("tcp://127.0.0.1:0");
        });
        state = detail::mesh_node_runtime_t::registrations (app.advanced ().zlink ())
                  .front ()
                  ->spot_state;
        state->pending_remote_source_cleanups.push_back (
          cleanup_t{.source_actor = detail::actor_ref_access_t::make (rid, "player", "waiting", 1, {}),
                    .transfer_id = "waiting",
                    .target_spot_id = spot_id_t ("target"),
                    .not_before = old_deadline,
                    .leave_deadline = old_deadline});
        state->management_next_due.store (detail::spot_node_builder_state_t::management_due_now);
    }

    void start_and_hold_management ()
    {
        host = std::jthread ([this] (std::stop_token stop) {
            std::stop_callback shutdown (stop, [this] {
                observation.release.complete (result_t<void>::success ());
                app.request_stop ();
            });
            char name[] = "receive-management";
            char *args[]{name, nullptr};
            EXPECT_EQ (app.run (1, args), 0);
        });
        std::unique_lock lock (observation.mutex);
        ASSERT_TRUE (observation.changed.wait_for (
          lock, 5s, [&] { return observation.held && observation.waits_before_release != 0; }));
        waits_while_held = observation.waits_before_release;
    }

    void release_after_activity_wake ()
    {
        {
            std::unique_lock lock (observation.mutex);
            // Let I0 consume the activity wake before releasing the completion wake.
            ASSERT_TRUE (observation.changed.wait_for (
              lock, 5s, [&] { return observation.waits_before_release > waits_while_held; }));
            observation.released = true;
        }
        observation.release.complete (result_t<void>::success ());
    }

    using cleanup_t = detail::spot_node_builder_state_t::pending_remote_source_cleanup_t;
    const node_rid_t rid = node_rid_t::from_string ("management-node");
    const clock_t::time_point not_before = clock_t::now () + 60s;
    const clock_t::time_point old_deadline = not_before + 60s;
    management_observation_t observation{old_deadline};
    app_t app = app_t::create ();
    std::shared_ptr<detail::spot_node_builder_state_t> state;

  private:
    std::size_t waits_while_held = 0;
    std::jthread host;
};

TEST_F (ReceiveManagement, RecalculatesDeadlineAfterOnLeaveTerminal)
{
    state->pending_remote_source_cleanups.push_back (
      cleanup_t{.source_actor = detail::actor_ref_access_t::make (rid, "player", "leaving", 1, {}),
                .transfer_id = "leaving",
                .target_spot_id = spot_id_t ("target"),
                .not_before = not_before,
                .leave_submitted = true,
                .leave_deadline = old_deadline});
    ASSERT_NO_FATAL_FAILURE (start_and_hold_management ());

    const auto native = detail::spot_node_runtime_t (state).native_node ();
    ASSERT_TRUE (native);
    // Apply the OnLeave terminal on the Spot lane while the result is held.
    state->lane
      .run ([&] {
          state->pending_remote_source_cleanups.back ().leave_completed = true;
          native->signal_dispatch_activity ();
      })
      .get ();
    ASSERT_NO_FATAL_FAILURE (release_after_activity_wake ());

    std::unique_lock lock (observation.mutex);
    ASSERT_TRUE (observation.changed.wait_for (
      lock, 5s, [&] { return observation.wait_deadline.has_value (); }));
    EXPECT_LE (*observation.wait_deadline, not_before)
      << "poll deadline exceeds OnLeave not_before by "
      << std::chrono::duration_cast<std::chrono::milliseconds> (*observation.wait_deadline
                                                                - not_before)
           .count ()
      << " ms";
    EXPECT_GT (observation.starts_at_wait, observation.starts_at_hold);
    EXPECT_FALSE (observation.changed.wait_for (
      lock, 100ms, [&] { return observation.starts != observation.starts_at_wait; }))
      << "management restarted without an activity signal";
}

TEST_F (ReceiveManagement, RecalculatesDeadlineAfterRelocationRelayRegistration)
{
    ASSERT_NO_FATAL_FAILURE (start_and_hold_management ());

    const auto native = detail::spot_node_runtime_t (state).native_node ();
    ASSERT_TRUE (native);
    namespace protocol = runtime::protocol;
    const auto local = native->transport ().topology ().local_descriptor ();
    const protocol::relocation_coordinator_fence_t coordinator{
      "management-owner", 7, local.node_routing_id, local.lifecycle_generation, "management-store"};
    const protocol::request_source_fence_t source{
      "request-owner", 9, zlink::routing_id_t::from ("source").to_bytes (), 11};
    const protocol::reply_relay_t relay{{1, 2},
                                        3,
                                        {4, 5},
                                        6,
                                        coordinator,
                                        7,
                                        8,
                                        wire_pb::REQUEST_TERMINAL_RESULT_OK,
                                        protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
    auto &relocation = native->relocation_wire ();
    ASSERT_TRUE (relocation.register_terminal_target (
      {relay, source, std::nullopt, [] (protocol::reply_relay_ack_status_t) { return true; },
       [] { return true; }}));
    ASSERT_NO_FATAL_FAILURE (release_after_activity_wake ());

    std::unique_lock lock (observation.mutex);
    ASSERT_TRUE (observation.changed.wait_for (
      lock, 5s, [&] { return observation.wait_deadline.has_value (); }));
    const auto relay_deadline = relocation.next_activity ();
    ASSERT_TRUE (relay_deadline);
    EXPECT_LT (*relay_deadline, old_deadline);
    EXPECT_LE (*observation.wait_deadline, *relay_deadline)
      << "poll deadline exceeds relocation relay deadline by "
      << std::chrono::duration_cast<std::chrono::milliseconds> (*observation.wait_deadline
                                                                - *relay_deadline)
           .count ()
      << " ms";
    EXPECT_GT (observation.starts_at_wait, observation.starts_at_hold);
}
}
