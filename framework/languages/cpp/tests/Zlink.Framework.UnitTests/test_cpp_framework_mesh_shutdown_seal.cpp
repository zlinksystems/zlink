/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/mesh/raw_mesh_node_owner.hpp"

#include "fd_capture.hpp"

#include <array>
#include <atomic>
#include <cassert>
#include <cstdlib>
#include <future>
#include <string_view>
#include <thread>
#include <unordered_set>

namespace mesh = zlink::framework::runtime::mesh;
using namespace std::chrono_literals;

namespace
{
mesh::raw_mesh_node_options_t options (char rid,
                                       std::string endpoint = "tcp://127.0.0.1:0",
                                       std::shared_ptr<std::atomic_bool> seal = {})
{
    mesh::raw_mesh_node_options_t result;
    result.runtime_failures =
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ();
    result.descriptor = {
      "shutdown-seal", {static_cast<std::uint8_t> (rid)}, 1, 1, std::move (endpoint),
      {{"alpha", 100}}};
    result.shutdown_admission_seal = std::move (seal);
    return result;
}

void pump (mesh::raw_mesh_node_owner_t &node)
{
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    node.observe_routes ();
    assert (node.pump_one (now).result ().value () != mesh::raw_mesh_pump_result_t::protocol_error);
}

// An upper bound for slow machines. It exceeds request_timeout, so a request
// that is not ended early reports its own deadline.
constexpr auto request_timeout = 20s;
constexpr auto wait_limit = 25s;

template <typename Predicate, typename Progress> void until (Predicate predicate, Progress progress)
{
    const auto deadline = std::chrono::steady_clock::now () + wait_limit;
    while (!predicate () && std::chrono::steady_clock::now () < deadline) {
        progress ();
        std::this_thread::sleep_for (1ms);
    }
    assert (predicate ());
}

void connect (mesh::raw_mesh_node_owner_t &source, mesh::raw_mesh_node_owner_t &target)
{
    const auto remote = target.topology ().local_descriptor ();
    assert (source.connect_peer (target.endpoint (), remote));
    until (
      [&] {
          const auto source_peers = source.topology ().peers ();
          const auto target_peers = target.topology ().peers ();
          return source_peers.size () == 1 && source_peers.front ().ready
                 && target_peers.size () == 1 && target_peers.front ().ready;
      },
      [&] {
          pump (source);
          pump (target);
      });
}

void verify_route_change_wakes_ingress_without_application_permit ()
{
    mesh::raw_mesh_node_owner_t source (options ('g'));
    mesh::raw_mesh_node_owner_t target (options ('h'));
    source.start ();
    target.start ();
    auto waiting =
      std::async (std::launch::async, [&] { return target.wait_for_activity (-1ms, false); });
    assert (waiting.wait_for (20ms) == std::future_status::timeout);
    assert (source.connect_peer (target.endpoint (), target.topology ().local_descriptor ()));
    assert (waiting.wait_for (500ms) == std::future_status::ready);
    assert (waiting.get ());
    assert (target.observe_routes () > 0);
}

void verify_close_wakes_unbounded_ingress_wait ()
{
    mesh::raw_mesh_node_owner_t node (options ('i'));
    node.start ();
    auto waiting =
      std::async (std::launch::async, [&] { return node.wait_for_activity (-1ms, false); });
    assert (waiting.wait_for (20ms) == std::future_status::timeout);
    node.close ();
    assert (waiting.wait_for (500ms) == std::future_status::ready);
    (void) waiting.get ();
}

void verify_restart (bool sealed, bool draining)
{
    auto seal = std::make_shared<std::atomic_bool> (false);
    mesh::raw_mesh_node_owner_t source (options ('a', "tcp://127.0.0.1:0", seal));
    auto target = std::make_unique<mesh::raw_mesh_node_owner_t> (options ('b'));
    source.start ();
    target->start ();
    connect (source, *target);
    const auto endpoint = target->endpoint ();
    seal->store (sealed, std::memory_order_release);
    if (draining) {
        source.publish_draining ().result ().value ();
        until (
          [&] {
              return target->topology ().peer (std::array<std::uint8_t, 1>{'a'})->descriptor.state
                     == mesh::service_node_state_t::draining;
          },
          [&] { pump (*target); });
    }
    target->close ();
    target.reset ();
    until ([&] { return source.topology ().peers ().empty (); }, [&] { pump (source); });
    const auto expected_state =
      draining ? mesh::service_node_state_t::draining : mesh::service_node_state_t::serving;
    assert (source.topology ().local_descriptor ().state == expected_state);

    // A sealed restarted peer stays silent. Re-admission requires both
    // peers to remain unsealed, including the peer accepting Hello.
    target = std::make_unique<mesh::raw_mesh_node_owner_t> (
      options ('b', endpoint, std::make_shared<std::atomic_bool> (sealed)));
    target->start ();
    std::size_t ready_events = 0;
    until ([&] { return ready_events != 0; }, [&] { ready_events += source.observe_routes (); });
    std::size_t remote_ready = 0;
    until ([&] { return remote_ready != 0; }, [&] { remote_ready += target->observe_routes (); });
    if (sealed) {
        const auto deadline = std::chrono::steady_clock::now () + 200ms;
        while (std::chrono::steady_clock::now () < deadline) {
            pump (source);
            assert (target->pump_one (mesh::service_liveness_registry_t::clock_t::now ())
                      .result ()
                      .value ()
                    == mesh::raw_mesh_pump_result_t::no_data);
            assert (source.topology ().peers ().empty ());
            assert (source.topology ().local_descriptor ().state == expected_state);
            std::this_thread::sleep_for (1ms);
        }
    } else {
        until (
          [&] {
              return source.topology ().peers ().size () == 1
                     && target->topology ().peers ().size () == 1;
          },
          [&] {
              pump (source);
              pump (*target);
          });
        assert (target->topology ().peer (std::array<std::uint8_t, 1>{'a'})->descriptor.state
                == expected_state);
        assert (source.topology ().local_descriptor ().state == expected_state);
    }
    const auto close_started = std::chrono::steady_clock::now ();
    source.close ();
    target->close ();
    assert (std::chrono::steady_clock::now () - close_started < 2s);
    assert (!source.started ());
}

void verify_inbound_hello (bool sealed)
{
    auto seal = std::make_shared<std::atomic_bool> (sealed);
    mesh::raw_mesh_node_owner_t source (options ('g'));
    mesh::raw_mesh_node_owner_t target (options ('h', "tcp://127.0.0.1:0", seal));
    source.start ();
    target.start ();
    std::size_t target_changes = 0;
    std::vector<bool> target_readiness;
    target.topology ().set_change_handler ([&] {
        ++target_changes;
        const auto peer = target.topology ().peer (std::array<std::uint8_t, 1>{'g'});
        assert (peer);
        target_readiness.push_back (peer->ready);
        // HELLO records admission before its ADMIT is submitted; remote ADMIT
        // publishes the separate send-ready transition on that same route.
        assert (target_changes == (peer->ready ? 2 : 1));
    });
    if (!sealed) {
        connect (source, target);
        assert (target_changes == 2);
        assert ((target_readiness == std::vector<bool>{false, true}));
        assert (target.topology ().peer (std::array<std::uint8_t, 1>{'g'}));
        assert (source.topology ().peer (std::array<std::uint8_t, 1>{'h'}));
    } else {
        assert (source.connect_peer (target.endpoint (), target.topology ().local_descriptor ()));
        bool hello_received = false;
        until ([&] { return hello_received; },
               [&] {
                   const auto now = mesh::service_liveness_registry_t::clock_t::now ();
                   source.observe_routes ();
                   target.observe_routes ();
                   const auto result = target.pump_one (now).result ().value ();
                   assert (result == mesh::raw_mesh_pump_result_t::no_data
                           || result == mesh::raw_mesh_pump_result_t::infrastructure);
                   hello_received = result == mesh::raw_mesh_pump_result_t::infrastructure;
               });
        // Source sends Hello on READY but has no other control traffic.
        // Observe its receive pump after target consumed that Hello: neither
        // Admit nor Reject may be returned by the sealed target.
        const auto deadline = std::chrono::steady_clock::now () + 200ms;
        while (std::chrono::steady_clock::now () < deadline) {
            pump (target);
            assert (source.pump_one (mesh::service_liveness_registry_t::clock_t::now ())
                      .result ()
                      .value ()
                    == mesh::raw_mesh_pump_result_t::no_data);
            assert (target.topology ().peers ().empty ());
            assert (source.topology ().peers ().empty ());
            assert (target_changes == 0);
            std::this_thread::sleep_for (1ms);
        }
    }
    target.topology ().set_change_handler ({});
}

void verify_admitted_peer_update_after_seal ()
{
    auto seal = std::make_shared<std::atomic_bool> (false);
    mesh::raw_mesh_node_owner_t source (options ('i', "tcp://127.0.0.1:0", seal));
    mesh::raw_mesh_node_owner_t target (options ('j'));
    source.start ();
    target.start ();
    connect (source, target);
    const auto admitted = source.topology ().peer (std::array<std::uint8_t, 1>{'j'});
    seal->store (true, std::memory_order_release);
    source.publish_draining ().result ().value ();
    until (
      [&] {
          return target.topology ().peer (std::array<std::uint8_t, 1>{'i'})->descriptor
                 == source.topology ().local_descriptor ();
      },
      [&] { pump (target); });
    assert (target.topology ().peer (std::array<std::uint8_t, 1>{'i'})->descriptor.state
            == mesh::service_node_state_t::draining);

    target.publish_draining ().result ().value ();
    until (
      [&] {
          return source.topology ().peer (std::array<std::uint8_t, 1>{'j'})->descriptor
                 == target.topology ().local_descriptor ();
      },
      [&] { pump (source); });
    const auto updated = source.topology ().peer (std::array<std::uint8_t, 1>{'j'});
    assert (updated->descriptor.state == mesh::service_node_state_t::draining);
    assert (updated->descriptor.descriptor_revision > admitted->descriptor.descriptor_revision);
    assert (updated->connection_id == admitted->connection_id);
    assert (source.topology ().local_descriptor ().state == mesh::service_node_state_t::draining);
}

void verify_liveness_and_failed_update_preserve_draining ()
{
    auto seal = std::make_shared<std::atomic_bool> (false);
    mesh::raw_mesh_node_owner_t source (options ('c', "tcp://127.0.0.1:0", seal));
    mesh::raw_mesh_node_owner_t target (options ('d'));
    source.start ();
    target.start ();
    connect (source, target);
    seal->store (true, std::memory_order_release);
    source.publish_draining ().result ().value ();
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    const auto tick = source.tick_liveness (now + 16s).result ().value ();
    assert (tick.timed_out_nodes.size () == 1);
    assert (source.topology ().peers ().empty ());
    assert (source.topology ().local_descriptor ().state == mesh::service_node_state_t::draining);
    target.close ();
    // Keep an admitted logical peer after transport removal so Update meets
    // a real control-send failure; local publication must remain Draining.
    const auto peer = target.topology ().local_descriptor ();
    assert (source.admit_peer (peer, {'x'}, now) == mesh::peer_admission_result_t::admitted);
    source.disconnect_peer (target.endpoint ());
    assert (source.admit_peer (peer, {'y'}, now) == mesh::peer_admission_result_t::admitted);
    source.publish_draining ().result ().value ();
    assert (source.topology ().local_descriptor ().state == mesh::service_node_state_t::draining);
    source.close ();
}

// Draining ends a request that has not left the node; a request that has left keeps its reply.
void verify_draining_ends_only_requests_waiting_for_a_peer ()
{
    namespace protocol = zlink::framework::runtime::protocol;
    using terminal_t = zlink::framework::runtime::foundation::operation_terminal_t;
    using failure_t = mesh::actor_join_wire_failure_t;
    mesh::raw_mesh_node_owner_t source (options ('m'));
    mesh::raw_mesh_node_owner_t target (options ('n'));
    source.start ();
    target.start ();
    connect (source, target);
    const std::vector<std::uint8_t> connected{'n'};
    const std::vector<std::uint8_t> absent{'k'};
    const auto join = [&] (const std::vector<std::uint8_t> &node, std::uint64_t correlation) {
        const auto local = source.topology ().local_descriptor ();
        const protocol::actor_join_request_t request{
          correlation,
          protocol::actor_route_fence_t{"actor-" + std::to_string (correlation), 4,
                                        local.node_routing_id, local.lifecycle_generation, 11, 12},
          false, protocol::spot_route_fence_t{"spot", 9, node, 1, 21, 22}};
        return source.request_actor_join (node, request, std::nullopt, request_timeout);
    };

    auto sent = join (connected, 1);
    std::shared_ptr<mesh::service_mailbox_claim_t> claim;
    until ([&] { return claim != nullptr; },
           [&] {
               pump (target);
               claim = target.mailbox ().try_claim (mesh::service_mailbox_domain_t::infrastructure,
                                                    1, 4096);
           });

    auto waiting_join = join (absent, 2);
    std::promise<terminal_t> spot_terminal;
    auto spot_ended = spot_terminal.get_future ();
    auto waiting_spot = source.request_to_spot (
      absent, "source-spot", protocol::spot_route_fence_t{"spot", 1, absent, 1, 1, 1},
      protocol::application_payload_t{"Draining", "application/json", {}}, request_timeout,
      [&spot_terminal] (auto terminal, auto) { spot_terminal.set_value (terminal); });
    assert (source.pending_operation_count () == 3);
    assert (!waiting_join.await_ready ());

    source.publish_draining ().result ().value ();
    until ([&] { return waiting_join.await_ready (); }, [] {});
    const auto &joined = waiting_join.result ().value ();
    assert (!joined.reply && joined.failure == failure_t::shutting_down);
    assert (spot_ended.wait_for (wait_limit) == std::future_status::ready);
    assert (spot_ended.get () == terminal_t::shutdown);
    assert (!waiting_spot.result ());

    auto later_join = join (absent, 3);
    until ([&] { return later_join.await_ready (); }, [] {});
    const auto &later = later_join.result ().value ();
    assert (!later.reply && later.failure == failure_t::shutting_down);

    assert (!sent.await_ready ());
    assert (source.pending_operation_count () == 1);
    assert (target.reply_actor_join (*claim->records.front (),
                                     protocol::actor_join_result_t::accepted,
                                     protocol::actor_join_reply_spot_ref_t{"spot", 9}, 3, 8192));
    assert (target.mailbox ().release (*claim));
    until ([&] { return sent.await_ready (); }, [&] { pump (source); });
    const auto &answered = sent.result ().value ();
    assert (answered.reply
            && answered.reply->join_result == protocol::actor_join_result_t::accepted);
    assert (source.pending_operation_count () == 0);
    source.close ();
    target.close ();
}

// A request whose deadline has passed ends as timed out, also on a Draining node.
void verify_draining_preserves_an_expired_request ()
{
    namespace protocol = zlink::framework::runtime::protocol;
    using terminal_t = zlink::framework::runtime::foundation::operation_terminal_t;
    mesh::raw_mesh_node_owner_t source (options ('p'));
    mesh::raw_mesh_node_owner_t target (options ('q'));
    source.start ();
    target.start ();
    connect (source, target);
    source.publish_draining ().result ().value ();
    const std::vector<std::uint8_t> node{'q'};
    const auto peer = source.topology ().peer (node);
    assert (peer && peer->ready);

    // Submission and the admission decision share one owner turn, so the
    // registry's own deadline visit cannot end this request first.
    std::promise<terminal_t> terminal;
    auto ended = terminal.get_future ();
    const auto submitted = source.request_to_actor (
      node, std::nullopt,
      protocol::actor_route_fence_t{"actor", 4, node, peer->descriptor.lifecycle_generation, 11,
                                    12},
      protocol::application_payload_t{"Expired", "application/json", {}}, request_timeout,
      [&terminal] (auto result, auto) { terminal.set_value (result); }, std::nullopt, std::nullopt,
      std::nullopt, 0, {}, {}, std::chrono::steady_clock::now ());
    assert (ended.wait_for (wait_limit) == std::future_status::ready);
    assert (ended.get () == terminal_t::timed_out);
    assert (!submitted.result ());
    source.close ();
    target.close ();
}

bool has_ordered_handshake (const std::string &log, std::string_view source)
{
    const auto source_field = " source=" + std::string (source) + " ";
    std::unordered_set<std::string> awaiting_owners;
    for (std::size_t begin = 0; begin < log.size ();) {
        const auto end = log.find ('\n', begin);
        if (end == std::string::npos)
            break;
        const std::string_view line (log.data () + begin, end - begin);
        begin = end + 1;
        if (line.find (source_field) == std::string_view::npos)
            continue;
        const auto owner_field = line.find (" owner=");
        if (owner_field == std::string_view::npos)
            continue;
        const auto owner_begin = owner_field + sizeof (" owner=") - 1;
        const auto owner_end = line.find (' ', owner_begin);
        if (owner_end == std::string_view::npos)
            continue;
        const std::string owner (line.substr (owner_begin, owner_end - owner_begin));
        if (line.find ("handshake phase=local-admission-awaiting-remote-admit")
            != std::string_view::npos)
            awaiting_owners.insert (owner);
        if (line.find ("handshake phase=bilateral-ready") != std::string_view::npos
            && line.find (" result=1 peer=present") != std::string_view::npos
            && awaiting_owners.contains (owner))
            return true;
    }
    return false;
}

void verify_crossed_admission_diagnostics ()
{
    assert (!has_ordered_handshake (
      "handshake phase=local-admission-awaiting-remote-admit owner=a source=65\n"
      "handshake phase=bilateral-ready owner=b source=65 result=1 peer=present\n",
      "65"));
    assert (!has_ordered_handshake (
      "handshake phase=bilateral-ready owner=a source=65 result=1 peer=present\n"
      "handshake phase=local-admission-awaiting-remote-admit owner=a source=65\n",
      "65"));
    mesh::raw_mesh_node_owner_t source (options ('e'));
    mesh::raw_mesh_node_owner_t target (options ('f'));
    source.start ();
    target.start ();
    std::size_t source_changes = 0;
    std::size_t target_changes = 0;
    std::vector<bool> source_readiness;
    std::vector<bool> target_readiness;
    source.topology ().set_change_handler ([&] {
        ++source_changes;
        const auto peer = source.topology ().peer (std::array<std::uint8_t, 1>{'f'});
        assert (peer);
        source_readiness.push_back (peer->ready);
        assert (source_changes == (peer->ready ? 2 : 1));
    });
    target.topology ().set_change_handler ([&] {
        ++target_changes;
        const auto peer = target.topology ().peer (std::array<std::uint8_t, 1>{'e'});
        assert (peer);
        target_readiness.push_back (peer->ready);
        assert (target_changes == (peer->ready ? 2 : 1));
    });
    zlink::framework::test::fd_stderr_capture_t trace;
    connect (source, target);
    // Telemetry delivery is asynchronous; the wait
    // ends only after both sources have complete, ordered phase lines.
    until (
      [&] {
          const auto log = trace.text ();
          return has_ordered_handshake (log, "65") && has_ordered_handshake (log, "66");
      },
      [] {});
    trace.close ();
    source.topology ().set_change_handler ({});
    target.topology ().set_change_handler ({});
    assert (source_changes == 2);
    assert (target_changes == 2);
    assert ((source_readiness == std::vector<bool>{false, true}));
    assert ((target_readiness == std::vector<bool>{false, true}));
    const auto log = trace.text ();
    for (const auto *rid : {"65", "66"})
        assert (has_ordered_handshake (log, rid));
    const auto before = source.topology ().peer (std::array<std::uint8_t, 1>{'f'});
    assert (source.topology ().admit (before->descriptor, before->connection_id)
            == mesh::peer_admission_result_t::duplicate_connection);
    assert (source.topology ().peer (std::array<std::uint8_t, 1>{'f'})->admission_epoch
            == before->admission_epoch);
}
} // namespace

int main (int, char **)
{
#ifdef _WIN32
    _putenv_s ("ZLINK_CPP_MESH_TRACE", "1");
#else
    setenv ("ZLINK_CPP_MESH_TRACE", "1", 1);
#endif
    verify_route_change_wakes_ingress_without_application_permit ();
    verify_close_wakes_unbounded_ingress_wait ();
    verify_inbound_hello (true);
    verify_inbound_hello (false);
    verify_admitted_peer_update_after_seal ();
    verify_crossed_admission_diagnostics ();
    verify_restart (true, true);
    verify_restart (false, false);
    verify_restart (false, true);
    verify_liveness_and_failed_update_preserve_draining ();
    verify_draining_ends_only_requests_waiting_for_a_peer ();
    verify_draining_preserves_an_expired_request ();
    return 0;
}
