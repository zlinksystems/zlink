/* SPDX-License-Identifier: Elastic-2.0 */

#include "owner_lease_options.hpp"
#include "actor_maintenance_join_host_fixture.hpp"
#include "actor_maintenance_join_actors.hpp"
#include "public_host_runtime_test_access.hpp"
#include "host_lifecycle_wait.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/framework.hpp>
#include <gtest/gtest.h>
#include <algorithm>
#include <cstdio>

namespace zlink::framework::test::actor_maintenance_join
{
class other_actor_t final : public fw::actor_t
{
  public:
    explicit other_actor_t (fw::actor_context_t context) : _context (std::move (context)) {}
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }

  private:
    fw::actor_context_t _context;
};
class other_factory_t final : public fw::actor_factory_t<other_actor_t>
{
  public:
    fw::task_t<std::shared_ptr<other_actor_t>> create (fw::actor_context_t context,
                                                       std::stop_token) override
    {
        co_return std::make_shared<other_actor_t> (std::move (context));
    }
};
class other_entry_t final : public fw::entry_spot_t<other_actor_t>
{
  public:
    explicit other_entry_t (fw::entry_spot_context_t context) : _context (std::move (context)) {}
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override {}
    fw::task_t<void> on_actor_joined (other_actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (other_actor_t &) override { co_return; }

  private:
    fw::entry_spot_context_t _context;
};
class room_state_t final : public fw::spot_relocation_adapter_t<room_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (room_t &, std::stop_token) override
    {
        EXPECT_TRUE (fw::detail::capture_current_serial_turn ());
        co_return std::vector<std::byte>{std::byte{1}};
    }
    fw::task_t<void> restore (room_t &room, std::vector<std::byte>, std::stop_token) override
    {
        if (room.observations->reject_room_restore) {
            room.observations->room_restore_rejected.complete (fw::result_t<void>::success ());
            throw std::runtime_error ("injected Spot restore failure");
        }
        co_return;
    }
};

class gated_actor_relocation_t final : public fw::actor_relocation_adapter_t<actor_t>
{
  public:
    fw::task_t<std::vector<std::byte>> capture (actor_t &actor, std::stop_token) override
    {
        co_await hold (actor.observations->actor_capture);
        co_return std::vector<std::byte>{std::byte{1}};
    }

    fw::task_t<void>
    restore (actor_t &actor, std::vector<std::byte> payload, std::stop_token) override
    {
        EXPECT_EQ (payload, std::vector<std::byte>{std::byte{1}});
        co_await hold (actor.observations->actor_restore);
    }

  private:
    static fw::task_t<void> hold (std::shared_ptr<actor_relocation_gate_t> gate)
    {
        if (gate) {
            ++gate->calls;
            gate->entered.complete (fw::result_t<void>::success ());
            co_await gate->release.task ();
        }
    }
};

release_callbacks_t::~release_callbacks_t ()
{
    {
        std::lock_guard lock (e.mutex);
        e.release_replay_post = true;
    }
    e.changed.notify_all ();
    e.callbacks_released.request_stop ();
    e.release_replay_prefix.complete (fw::result_t<void>::success ());
    e.release_leave.complete (fw::result_t<void>::success ());
    e.release_join_admission.complete (fw::result_t<void>::success ());
    e.release_completion.complete (fw::result_t<void>::success ());
    if (e.native_handoff_hold)
        e.native_handoff_hold->release.complete (fw::result_t<void>::success ());
}

host_t::~host_t ()
{
    app.request_stop ();
    if (thread.joinable ())
        thread.join ();
    for (const auto &registration :
         fw::detail::mesh_node_runtime_t::registrations (app.advanced ().zlink ()))
        registration->spot_state->handler_invocation_for_tests = {};
}

void host_t::start ()
{
    thread = std::thread ([this] {
        char name[] = "maintenance-join";
        char *argv[]{name, nullptr};
        exit_code = app.run (1, argv);
    });
}

void configure (host_t &host,
                const std::shared_ptr<observations_t> &observations,
                const std::string &rid,
                std::shared_ptr<fw::location_store_t> store,
                std::chrono::milliseconds follow_duration,
                int spot_limit,
                bool application_signaled,
                entry_kind_t entry,
                std::optional<int> placement_weight,
                std::optional<std::chrono::milliseconds> owner_lease_renew_interval)
{
    auto &options = host.app.add_zlink_framework ();
    if (follow_duration != default_follow_duration) {
        options.configure_locations ().route_cache_max_age = 0ms;
        options.set_message_follow_duration (follow_duration);
    }
    host.app.logging ().use_file (rid + ".flow").set_min_level (fw::log_level_t::debug);
    options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::detailed);
    fw::detail::dispatch_options_access_t::set_observer_for_tests (
      options.configure_dispatch (), [obs = observations] (const fw::message_flow_event_t &event) {
          const auto hold = obs->native_handoff_hold;
          if (hold && event.actor_id == actor_id && event.spot_id == suffix_spot
              && event.outcome == fw::message_flow_outcome_t::sent
              && event.message_kind == fw::dispatch_message_kind_t::actor_request
              && !event.packet_name) {
              hold->next_join_started.complete (fw::result_t<void>::success ());
              obs->changed.notify_all ();
          }
          if (hold && event.actor_id == actor_id && event.packet_name == probe_t::packet_name) {
              if (event.spot_id == local_spot
                  && event.detail_stage == "invoke_erased.application_handler"
                  && event.detail_result == "result=finished success=true") {
                  hold->preceding_h_finished.complete (fw::result_t<void>::success ());
                  obs->changed.notify_all ();
              }
          }
          {
              std::lock_guard lock (obs->mutex);
              if (event.packet_name == "handoff_replay_failed")
                  obs->replay_failures.push_back (event);
          }
          obs->changed.notify_all ();
      });
    if (owner_lease_renew_interval) {
        options.configure_locations ().owner_lease_renew_interval = *owner_lease_renew_interval;
        if (*owner_lease_renew_interval >= std::chrono::seconds (10)) {
            options.configure_locations ().owner_lease_ttl =
              *owner_lease_renew_interval * 2
              + options.configure_locations ().owner_lease_renew_timeout;
            options.configure_locations ().owner_isolation_timeout =
              options.configure_locations ().owner_lease_ttl + *owner_lease_renew_interval
              + std::chrono::seconds (30);
        }
        const auto isolation = options.configure_locations ().owner_isolation_timeout.value_or (
          options.configure_locations ().owner_lease_ttl + std::chrono::seconds (30));
        const auto required_margin =
          std::chrono::milliseconds ((isolation.count () + 2'000'000 + 1998) / 1999);
        options.configure_locations ().owner_lease_fencing_margin =
          std::max (zlink::framework::test::short_owner_lease_fencing_margin, required_margin);
    }
    options.add_location_store (store);
    auto mesh = options.add_route_mesh (mesh_name);
    mesh.set_object_role (fw::object_role_t::server)
      .set_routing_id (zlink::routing_id_t::from (rid))
      .listen ("tcp://127.0.0.1:0");
    if (placement_weight)
        mesh.set_placement_weight (*placement_weight);
    if (entry == entry_kind_t::member)
        mesh.add_entry_spot<entry_t> ([evidence = observations] (fw::entry_spot_context_t context) {
            return std::make_shared<entry_t> (std::move (context), evidence);
        });
    if (entry == entry_kind_t::other)
        mesh
          .add_entry_spot<other_entry_t> ([] (fw::entry_spot_context_t context) {
              return std::make_shared<other_entry_t> (std::move (context));
          })
          .add_actor_factory<other_actor_t, other_factory_t> (
            other_actor_type, std::make_shared<other_factory_t> (),
            [] (auto &factory) { factory.recreate_on_relocation (); });
    mesh
      .add_spot_factory<room_t> (
        room_type,
        [evidence = observations] (fw::spot_context_t context) {
            {
                std::lock_guard lock (evidence->mutex);
                ++evidence->room_factories;
            }
            return std::make_shared<room_t> (std::move (context), evidence);
        },
        [spot_limit, application_signaled] (auto &factory) {
            if (application_signaled) {
                factory.set_relocation_coordination_mode (
                  fw::spot_relocation_coordination_mode_t::application_signaled);
                factory.template preserve_state_with<room_state_t> ();
            } else
                factory.disable_relocation ();
            if (spot_limit > 0)
                factory.set_stable_type_limit (spot_limit);
        })
      .add_actor_factory<actor_t, factory_t> (
        actor_type, std::make_shared<factory_t> (observations), [observations] (auto &factory) {
            if (observations->actor_capture || observations->actor_restore)
                factory.template preserve_state_with<gated_actor_relocation_t> ();
            else
                factory.recreate_on_relocation ();
        });
    for (const auto &registration :
         fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ()))
        registration->spot_state->handler_invocation_for_tests =
          [obs = observations] (fw::detail::handler_invocation_phase_t phase,
                                std::string_view packet, std::string_view spot,
                                std::string_view actor) {
              if (actor != actor_id)
                  return;
              if (phase == fw::detail::handler_invocation_phase_t::before_admission) {
                  const auto hold = obs->native_handoff_hold;
                  if (hold && packet == probe_t::packet_name) {
                      bool entered;
                      {
                          std::lock_guard lock (obs->mutex);
                          entered = ++hold->entries == 2;
                      }
                      if (entered) {
                          hold->entered.complete (fw::result_t<void>::success ());
                          obs->changed.notify_all ();
                          hold->release.task ().result ().value ();
                      }
                  }
              } else if (obs->joined_sender && !obs->send_after_close
                         && packet == move_t::packet_name && spot == local_spot) {
                  std::unique_lock lock (obs->mutex);
                  obs->changed.wait (lock, [obs] { return obs->release_replay_post; });
              }
          };
}

fw::task_t<std::size_t> kernel_accepted (fw::runtime::host::public_host_runtime_t &node)
{
    const auto accepted =
      fw::runtime::host::public_host_runtime_test_access_t::accepted_records (node, actor_id)[2];
    // One turn of the object lane counts a record and then places it, so after passing that lane
    // every counted record is placed.
    co_await node.objects ().find_async (fw::runtime::stateful::object_kind_t::actor, actor_id);
    co_return accepted;
}

bool wait_kernel_accepted (fw::runtime::host::public_host_runtime_t &node,
                           std::size_t count,
                           std::stop_token released)
{
    return host_lifecycle::wait_until (
      [&] {
          return released.stop_requested () || kernel_accepted (node).result ().value () >= count;
      },
      wait_budget);
}

bool ready (host_t &host)
{
    const auto deadline = std::chrono::steady_clock::now () + wait_budget;
    while (!host.app.is_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    return host.app.is_ready ();
}

bool ready_with_manual_lease_renewal (host_t &host)
{
    const auto deadline = std::chrono::steady_clock::now () + wait_budget;
    while (!host.app.is_ready () && std::chrono::steady_clock::now () < deadline) {
        auto services = host.app.advanced ().services ().build_provider ();
        if (auto location = services.get<fw::runtime::location_runtime_t> ();
            location && location->get ().current_owner_token ().has_value ()) {
            try {
                (void) location->get ().renew_owner_lease_once ();
            }
            catch (...) {
            }
        }
        std::this_thread::sleep_for (std::chrono::milliseconds (2));
    }
    return host.app.is_ready ();
}

bool move_to (fw::actor_client_t &sender,
              observations_t &evidence,
              std::string target,
              std::size_t count)
{
    auto sent =
      sender.send (fw::actor_id_t (actor_id), move_t{std::move (target)}).async ().result ();
    if (!sent) {
        std::fprintf (stderr, "maintenance move send failed: kind=%d error=%s\n",
                      static_cast<int> (sent.error_kind ()),
                      sent.error () ? sent.error ()->what () : "no error");
        return false;
    }
    std::unique_lock lock (evidence.mutex);
    return evidence.changed.wait_for (lock, wait_budget,
                                      [&] { return evidence.completions.size () >= count; });
}

bool peer_ready (fw::route_mesh_runtime_t &routes, std::string_view peer_rid, std::size_t count)
{
    const auto ready = [&] {
        const auto snapshot = routes.snapshot (mesh_name);
        return snapshot->ready_peer_count >= count
               && std::any_of (
                 snapshot->peers.begin (), snapshot->peers.end (), [&] (const auto &peer) {
                     return peer.state == fw::peer_state_t::ready
                            && (peer_rid.empty () || peer.node_rid.to_string () == peer_rid);
                 });
    };
    const auto deadline = std::chrono::steady_clock::now () + wait_budget;
    while (!ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    return ready ();
}
} // namespace zlink::framework::test::actor_maintenance_join
