/* SPDX-License-Identifier: Elastic-2.0 */

#include "m6a_runtime_tests.hpp"
#include "../support/m6a_mesh_fixture.hpp"
#include "../support/m6a_native_calls.hpp"
#include "../support/require.hpp"

#include "mailbox_claim_fixture.hpp"

#include "../support/runtime_failure_fixture.hpp"


#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include <limits>
#include <zlink/framework/contracts/dispatch/request_task.hpp>
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/backend/raw_route_port.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/locations/service_descriptor_registry.hpp"
#include "runtime/fanout/raw_fanout_owner.hpp"
#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink/socket/api.h>
#include "runtime/client_server/weighted_selector.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "../support/cpp_source_root.hpp"


#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <future>
#include <initializer_list>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <map>
#include <memory>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

namespace zlink::framework::test::m6a
{
namespace mesh = zlink::framework::runtime::mesh;
namespace locations = zlink::framework::runtime::locations;
namespace fanout = zlink::framework::runtime::fanout;
namespace client_server = zlink::framework::runtime::client_server;
namespace foundation = zlink::framework::runtime::foundation;
namespace protocol = zlink::framework::runtime::protocol;
namespace runtime = zlink::framework::runtime;
using namespace std::chrono_literals;
using zlink::framework::test::require;

void verify_liveness_shared_record_contract ()
{
    const auto root = zlink::framework::test::repository_root ();
    std::ifstream fixture (root / "framework/test/fixtures/liveness-any-record.tsv");
    assert (fixture.is_open ());
    std::string row;
    std::size_t count = 0;
    while (std::getline (fixture, row)) {
        if (row.empty () || row.front () == '#')
            continue;
        ++count;
        std::string kind;
        std::int64_t received_ms, alive_ms, expires_ms;
        std::size_t expected_probes;
        std::istringstream fields (row);
        assert (fields >> kind >> received_ms >> alive_ms >> expires_ms >> expected_probes);
        zlink::framework::runtime::state_lane_t owner_lane;
        mesh::service_liveness_registry_t owner (owner_lane);
        const auto start = mesh::service_liveness_registry_t::clock_t::time_point{};
        const auto peer = bytes ("peer");
        auto receipt = owner.admit (peer, bytes ("current"), start);
        (void) owner.tick (start + 5s);
        if (kind == "retired_connection")
            owner.admit (peer, bytes ("replacement"), start + 6s);
        else if (kind == "other_connection")
            receipt = owner.admit (bytes ("other"), bytes ("other"), start);
        if (kind == "previous_ack")
            assert (!owner.acknowledge (peer, bytes ("current"), 2,
                                        start + std::chrono::milliseconds (received_ms)));
        else
            receipt->record_received (start + std::chrono::milliseconds (received_ms));
        const auto alive = owner.tick (start + std::chrono::milliseconds (alive_ms));
        assert (std::find (alive.timed_out_nodes.begin (), alive.timed_out_nodes.end (), peer)
                == alive.timed_out_nodes.end ());
        assert (static_cast<std::size_t> (std::count_if (
                  alive.probes.begin (), alive.probes.end (),
                  [&peer] (const auto &probe) { return probe.node_routing_id == peer; }))
                == expected_probes);
        const auto expired = owner.tick (start + std::chrono::milliseconds (expires_ms));
        assert (std::find (expired.timed_out_nodes.begin (), expired.timed_out_nodes.end (), peer)
                != expired.timed_out_nodes.end ());
    }
    assert (count == 9);
}

void verify_liveness_pause_suspends_deadline_and_keeps_probes ()
{
    const auto start = mesh::service_liveness_registry_t::clock_t::time_point{};

    // (1) 10s quiet -> 20s pause (probes keep firing, disconnect is immediate,
    // next_activity excludes deadlines) -> resume with no receive expires at +5s.
    // A peer admitted while paused keeps its full 15s remaining on resume.
    {
        zlink::framework::runtime::state_lane_t owner_lane;
        mesh::service_liveness_registry_t owner (owner_lane);
        const auto peer = bytes ("paused-peer");
        const auto connection = bytes ("paused-conn");
        const auto gone = bytes ("disconnect-while-paused");
        const auto gone_conn = bytes ("disconnect-conn");
        const auto late = bytes ("admitted-while-paused");
        const auto late_conn = bytes ("late-conn");
        owner.admit (peer, connection, start);
        owner.admit (gone, gone_conn, start);
        require (owner.tick (start).probes.size () == 2);
        require (owner.tick (start + 5s).timed_out_nodes.empty ());
        require (owner.tick (start + 10s).timed_out_nodes.empty ());

        (void) owner.begin_receive_turn (false, start + 10s);
        require (owner.next_activity () == start + 15s);
        require (owner.disconnect (gone, gone_conn));
        require (!owner.connection (gone));

        owner.admit (late, late_conn, start + 15s);
        for (const auto step : {15s, 20s, 25s, 30s}) {
            const auto ticked = owner.tick (start + step);
            require (ticked.timed_out_nodes.empty ());
            require (ticked.probes.size () == 2);
            // Even after peer's original deadline (start + 15s), next_activity
            // must report the next probe instant, never a paused deadline.
            require (owner.next_activity () == start + step + 5s);
        }

        const auto resume_at = start + 30s;
        require (owner.begin_receive_turn (true, resume_at));
        owner.receive_drained (resume_at);
        require (!owner.begin_receive_turn (true, resume_at));
        require (owner.tick (resume_at + 5s - 1ms).timed_out_nodes.empty ());
        require (owner.tick (resume_at + 5s).timed_out_nodes
                 == std::vector<std::vector<std::uint8_t>>{peer});
        require (owner.tick (resume_at + 15s - 1ms).timed_out_nodes.empty ());
        require (owner.tick (resume_at + 15s).timed_out_nodes
                 == std::vector<std::vector<std::uint8_t>>{late});
    }

    // (2) Cycling pause/resume every 3s still expires after 15s total active time.
    {
        zlink::framework::runtime::state_lane_t owner_lane;
        mesh::service_liveness_registry_t owner (owner_lane);
        const auto peer = bytes ("cycling-peer");
        owner.admit (peer, bytes ("cycling-conn"), start);
        for (int i = 0; i < 4; ++i) {
            const auto cycle_start = start + i * 6s;
            require (owner.tick (cycle_start + 3s).timed_out_nodes.empty ());
            (void) owner.begin_receive_turn (false, cycle_start + 3s);
            require (owner.tick (cycle_start + 6s).timed_out_nodes.empty ());
            (void) owner.begin_receive_turn (true, cycle_start + 6s);
            owner.receive_drained (cycle_start + 6s);
        }
        const auto after_cycles = start + 24s; // 12s active, 12s paused -> 3s remaining.
        require (owner.tick (after_cycles + 3s - 1ms).timed_out_nodes.empty ());
        require (owner.tick (after_cycles + 3s).timed_out_nodes
                 == std::vector<std::vector<std::uint8_t>>{peer});
    }

    // (3) A reply during the pause leaves the peer paused with a full 15s
    // remaining: no expiry while the pause lasts, and never more than 15s after it.
    {
        zlink::framework::runtime::state_lane_t owner_lane;
        mesh::service_liveness_registry_t owner (owner_lane);
        const auto peer = bytes ("buffered-peer");
        owner.admit (peer, bytes ("buffered-conn"), start);
        (void) owner.begin_receive_turn (false, start + 14s);
        require (owner.tick (start + 20s).timed_out_nodes.empty ());
        owner.connection (peer)->record_received (start + 21s);
        require (owner.tick (start + 60s).timed_out_nodes.empty ());
        const auto resume_at = start + 61s;
        (void) owner.begin_receive_turn (true, resume_at);
        owner.receive_drained (resume_at);
        require (owner.connection (peer)->deadline.load () == resume_at + 15s);
        require (owner.tick (resume_at + 15s - 1ms).timed_out_nodes.empty ());
        require (owner.tick (resume_at + 15s).timed_out_nodes
                 == std::vector<std::vector<std::uint8_t>>{peer});
    }

    // (4) A peer admitted during the pause is paused from its admission, with no
    // tick in between: all of its 15s remain when the pause ends.
    {
        zlink::framework::runtime::state_lane_t owner_lane;
        mesh::service_liveness_registry_t owner (owner_lane);
        const auto peer = bytes ("untouched-peer");
        (void) owner.begin_receive_turn (false, start);
        owner.admit (peer, bytes ("untouched-conn"), start + 1s);
        const auto resume_at = start + 31s;
        (void) owner.begin_receive_turn (true, resume_at);
        owner.receive_drained (resume_at);
        require (owner.tick (resume_at + 15s - 1ms).timed_out_nodes.empty ());
        require (owner.tick (resume_at + 15s).timed_out_nodes
                 == std::vector<std::vector<std::uint8_t>>{peer});
    }
}

void verify_liveness_pause_ends_at_the_peers_own_first_read ()
{
    const auto start = mesh::service_liveness_registry_t::clock_t::time_point{};
    const auto resume_at = start + 60s;
    const auto busy = bytes ("busy-peer");
    const auto quiet = bytes ("quiet-peer");
    // Two peers with 1ms left each, blocked, then readable again but not read yet.
    const auto resumed = [&] (mesh::service_liveness_registry_t &owner) {
        owner.admit (busy, bytes ("busy-conn"), start);
        owner.admit (quiet, bytes ("quiet-conn"), start);
        (void) owner.tick (start);
        (void) owner.begin_receive_turn (false, start + 15s - 1ms);
        require (owner.tick (resume_at).timed_out_nodes.empty ());
        require (owner.begin_receive_turn (true, resume_at));
    };

    // (1) Neither the return of supply, nor another peer's record, nor a turn
    // that ended at its limit is this peer's turn.
    {
        zlink::framework::runtime::state_lane_t owner_lane;
        mesh::service_liveness_registry_t owner (owner_lane);
        resumed (owner);
        require (owner.tick (resume_at + 5s).timed_out_nodes.empty ());
        require (!owner.received (*owner.connection (busy), resume_at + 5s));
        require (owner.tick (resume_at + 10s).timed_out_nodes.empty ());
        require (owner.begin_receive_turn (true, resume_at + 10s));
        require (owner.tick (resume_at + 15s).timed_out_nodes.empty ());
        // The busy peer was read: its own 15s run.
        require (owner.tick (resume_at + 20s).timed_out_nodes
                 == std::vector<std::vector<std::uint8_t>>{busy});
        // The quiet peer's record arrives last and gives it a full timeout.
        require (!owner.received (*owner.connection (quiet), resume_at + 20s));
        require (owner.tick (resume_at + 35s - 1ms).timed_out_nodes.empty ());
        require (owner.tick (resume_at + 35s).timed_out_nodes
                 == std::vector<std::vector<std::uint8_t>>{quiet});
    }

    // (2) An empty socket, or a second record of one peer, proves that every
    // peer had its turn. A silent peer then keeps only what it had left.
    for (const bool drained : {true, false}) {
        zlink::framework::runtime::state_lane_t owner_lane;
        mesh::service_liveness_registry_t owner (owner_lane);
        resumed (owner);
        require (!owner.received (*owner.connection (busy), resume_at));
        if (!drained)
            require (owner.received (*owner.connection (busy), resume_at));
        owner.receive_drained (resume_at);
        require (!owner.begin_receive_turn (true, resume_at));
        require (owner.next_activity () == resume_at + 1ms);
        require (owner.tick (resume_at + 1ms - 1ns).timed_out_nodes.empty ());
        require (owner.tick (resume_at + 1ms).timed_out_nodes
                 == std::vector<std::vector<std::uint8_t>>{quiet});
    }

    // (3) Supply that ends again before the first read keeps the first pause.
    {
        zlink::framework::runtime::state_lane_t owner_lane;
        mesh::service_liveness_registry_t owner (owner_lane);
        resumed (owner);
        (void) owner.begin_receive_turn (false, resume_at + 5s);
        (void) owner.begin_receive_turn (true, resume_at + 10s);
        owner.receive_drained (resume_at + 10s);
        require (owner.tick (resume_at + 10s + 1ms - 1ns).timed_out_nodes.empty ());
        require (owner.tick (resume_at + 10s + 1ms).timed_out_nodes.size () == 2);
    }

    // A route change starts first reads over. Re-reading a peer in the new pass is not a
    // duplicate from the prior pass, and a peer that has not been read keeps its 1ms pause.
    {
        const auto busy_peer = bytes ("route-phase-busy");
        const auto leaving_peer = bytes ("route-phase-leaving");
        const auto next_peer = bytes ("route-phase-next");
        const auto last_peer = bytes ("route-phase-last");
        const auto busy_connection = bytes ("route-phase-busy-conn");
        const auto leaving_connection = bytes ("route-phase-leaving-conn");
        const auto resume_at = start + 60s;
        const auto prepare = [&] (mesh::service_liveness_registry_t &owner) {
            owner.admit (busy_peer, busy_connection, start);
            owner.admit (leaving_peer, leaving_connection, start);
            owner.admit (next_peer, bytes ("route-phase-next-conn"), start);
            owner.admit (last_peer, bytes ("route-phase-last-conn"), start);
            require (owner.tick (start).timed_out_nodes.empty ());
            (void) owner.begin_receive_turn (false, start + 15s - 1ms);
            require (owner.tick (resume_at).timed_out_nodes.empty ());
            require (owner.begin_receive_turn (true, resume_at));
            require (!owner.received (*owner.connection (busy_peer), resume_at));
            require (!owner.received (*owner.connection (leaving_peer), resume_at + 1ms));
            owner.connection (busy_peer)->record_received (resume_at + 1s);

            const auto left_at = resume_at + 15s + 1ms;
            require (owner.tick (left_at).timed_out_nodes
                     == std::vector<std::vector<std::uint8_t>>{leaving_peer});
            require (owner.size () == 3);
            return left_at;
        };

        // New readable turn models the changed route's first-read restart.
        {
            zlink::framework::runtime::state_lane_t owner_lane;
            mesh::service_liveness_registry_t owner (owner_lane);
            const auto left_at = prepare (owner);
            (void) owner.begin_receive_turn (false, left_at);
            require (owner.begin_receive_turn (true, left_at));
            require (!owner.received (*owner.connection (next_peer), left_at + 1ms));
            require (!owner.received (*owner.connection (busy_peer), left_at + 2ms));
            require (owner.tick (left_at + 10ms).timed_out_nodes.empty ());
            require (!owner.received (*owner.connection (last_peer), left_at + 10ms));
            require (owner.connection (last_peer)->deadline.load () == left_at + 10ms + 15s);
        }

        // Without the restart, busy is a same-pass duplicate. Draining then resumes last's
        // original 1ms, so it expires before the 10ms observation.
        {
            zlink::framework::runtime::state_lane_t owner_lane;
            mesh::service_liveness_registry_t owner (owner_lane);
            const auto left_at = prepare (owner);
            require (!owner.received (*owner.connection (next_peer), left_at + 1ms));
            require (owner.received (*owner.connection (busy_peer), left_at + 2ms));
            owner.receive_drained (left_at + 2ms);
            require (owner.tick (left_at + 10ms).timed_out_nodes
                     == std::vector<std::vector<std::uint8_t>>{last_peer});
        }
    }
}

void verify_liveness_expired_deadline_does_not_pause ()
{
    zlink::framework::runtime::state_lane_t owner_lane;
    mesh::service_liveness_registry_t owner (owner_lane);
    const auto start = mesh::service_liveness_registry_t::clock_t::time_point{};
    const auto expired = bytes ("expired-peer");
    const auto alive = bytes ("alive-peer");
    owner.admit (expired, bytes ("expired-conn"), start);
    owner.admit (alive, bytes ("alive-conn"), start + 1ms);
    // No tick ran since the deadline passed; the pause must not hide it.
    (void) owner.begin_receive_turn (false, start + 15s);
    require (owner.tick (start + 15s).timed_out_nodes
             == std::vector<std::vector<std::uint8_t>>{expired});
    require (owner.tick (start + 60s).timed_out_nodes.empty ());
}

namespace
{
// One started node and DEALER peers that stand in for other nodes. Over inproc a send returns
// with the record in the peer's pipe, so records have arrived when the test reads them.
struct paused_node_t
{
    using clock_t = mesh::service_liveness_registry_t::clock_t;
    struct peer_t
    {
        explicit peer_t (zlink::context_t &context, const std::string &name) :
            identity (descriptor (name)), socket (context)
        {
            socket.set_routing_id (zlink::routing_id_t::from (identity.node_routing_id));
        }
        mesh::service_node_descriptor_t identity;
        zlink::dealer_socket_t socket;
    };

    explicit paused_node_t (const std::string &name) :
        node (zlink::framework::test::runtime_failure_options (
                mesh::raw_mesh_node_options_t{descriptor (name, "inproc://" + name)}),
              context)
    {
        node.start ();
    }

    bool routed (const peer_t &peer)
    {
        return node.peer_route (peer.identity.node_routing_id).first != 0;
    }

    template <typename Ready> void wait_until (Ready ready)
    {
        const auto until = clock_t::now () + 5s;
        bool is_ready = ready ();
        while (!is_ready && clock_t::now () < until) {
            (void) node.observe_routes ();
            is_ready = ready ();
        }
        require (is_ready);
    }

    // Admits every peer, then ends supply when each has 1ms left.
    void admit_and_pause (std::initializer_list<peer_t *> peers)
    {
        using zlink::framework::detail::backend::route_connection_id;
        for (auto *peer : peers)
            peer->socket.connect (node.endpoint ());
        for (const auto *peer : peers)
            wait_until ([&] { return routed (*peer); });
        const auto start = clock_t::now ();
        for (const auto *peer : peers) {
            const auto &identity = peer->identity;
            const auto route = node.peer_route (identity.node_routing_id).first;
            require (node.admit_peer (identity, route_connection_id (route), start)
                     == mesh::peer_admission_result_t::admitted);
        }
        (void) await_task (node.tick_liveness (start));
        (void) await_task (node.pump_one (start + 15s - 1ms, false));
        resume_at = start + 60s;
    }

    static void send (peer_t &peer, int count = 1)
    {
        for (int index = 0; index < count; ++index) {
            const auto record = protocol::encode_control_record (
              protocol::encode_liveness (protocol::service_command_t::kLivenessAck, 1));
            peer.socket.send ().message (zlink::message_t::from (record)).submit ();
        }
    }

    void read_one (clock_t::time_point at)
    {
        const auto until = clock_t::now () + 5s;
        while (clock_t::now () < until) {
            const auto remaining =
              std::chrono::ceil<std::chrono::milliseconds> (until - clock_t::now ());
            const auto readiness = node.wait_for_activity (remaining, true);
            if (!readiness)
                break;
            if ((static_cast<short> (*readiness)
                 & static_cast<short> (zlink::poll_event_flag_t::pollin))
                != 0) {
                (void) await_task (node.pump_one (at, true));
                return;
            }
        }
        require (false);
    }
    void read_until (const peer_t &peer, clock_t::time_point at)
    {
        const auto until = clock_t::now () + 5s;
        bool received = read_at (peer, at);
        while (!received && clock_t::now () < until) {
            read_one (at);
            received = read_at (peer, at);
        }
        require (received);
    }
    // Reading a record gives its peer a full timeout from that moment.
    bool read_at (const peer_t &peer, clock_t::time_point at)
    {
        const auto connection = node.liveness ().connection (peer.identity.node_routing_id);
        return connection && connection->deadline.load () == at + 15s;
    }
    bool none_expired (clock_t::time_point at)
    {
        return await_task (node.tick_liveness (at)).timed_out_nodes.empty ();
    }

    std::shared_ptr<zlink::context_t> context = std::make_shared<zlink::context_t> ();
    mesh::raw_mesh_node_owner_t node;
    clock_t::time_point resume_at;
};
}

void verify_liveness_backlog_does_not_expire_a_paused_peer ()
{
    paused_node_t paused ("liveness-paused-node");
    paused_node_t::peer_t busy (*paused.context, "liveness-busy-peer");
    paused_node_t::peer_t quiet (*paused.context, "liveness-short-peer");
    paused.admit_and_pause ({&busy, &quiet});
    paused.send (busy, 200);
    paused.send (quiet);

    // The clock passes what the short peer had left after every single read.
    const auto resume_at = paused.resume_at;
    require (paused.none_expired (resume_at));
    paused.read_one (resume_at);
    require (paused.read_at (busy, resume_at) && !paused.read_at (quiet, resume_at));
    require (paused.none_expired (resume_at + 2ms));
    paused.read_one (resume_at);
    require (paused.read_at (quiet, resume_at));
    for (int count = 0; count < 100; ++count)
        paused.read_one (resume_at);
    require (paused.none_expired (resume_at + 15s - 1ms));
    paused.node.close ();
}

// The ROUTER fills the place of a pipe that leaves with the last one. A peer that had not been
// read yet can so move behind one that is read a second time.
void verify_liveness_route_end_starts_the_first_reads_over ()
{
    paused_node_t paused ("liveness-route-end-node");
    paused_node_t::peer_t busy (*paused.context, "liveness-end-busy");
    paused_node_t::peer_t leaving (*paused.context, "liveness-end-leaving");
    paused_node_t::peer_t next (*paused.context, "liveness-end-next");
    paused_node_t::peer_t last (*paused.context, "liveness-end-last");
    leaving.socket.options ().reconnect_interval (0ms);
    paused.admit_and_pause ({&busy, &leaving, &next, &last});
    paused.send (busy);
    const auto resume_at = paused.resume_at;
    paused.read_until (busy, resume_at);

    paused.send (leaving);
    paused.read_until (leaving, resume_at);

    // Only the leaving peer stays silent after its record, so the node closes its connection.
    // The ROUTER drops the pipe in the step that ends the route.
    paused.node.liveness ()
      .connection (busy.identity.node_routing_id)
      ->record_received (resume_at + 1s);
    const auto left_at = resume_at + 15s;
    require (await_task (paused.node.tick_liveness (left_at)).timed_out_nodes
             == std::vector<std::vector<std::uint8_t>>{leaving.identity.node_routing_id});
    paused.wait_until ([&] { return !paused.routed (leaving); });

    paused.send (next);
    paused.read_until (next, left_at + 1ms);

    paused.send (busy);
    paused.read_until (busy, left_at + 2ms);
    // The last peer had 1ms left and no turn yet.
    require (paused.none_expired (left_at + 10ms));

    paused.send (last);
    paused.read_until (last, left_at + 10ms);
    paused.node.close ();
}

void verify_liveness_reuses_probe_and_fences_reconnect ()
{
    {
        // Transport liveness §3: admission immediately makes the first probe due.
        zlink::framework::runtime::state_lane_t owner_lane;
        mesh::service_liveness_registry_t owner (owner_lane);
        const auto admitted = mesh::service_liveness_registry_t::clock_t::time_point{};
        owner.admit (bytes ("initial-peer"), bytes ("initial-pair"), admitted);
        assert (owner.tick (admitted).probes.size () == 1);
        assert (owner.tick (admitted + 5s - 1ns).probes.empty ());
        assert (owner.tick (admitted + 5s).probes.size () == 1);
    }
    {
        zlink::framework::runtime::state_lane_t owner_lane;
        mesh::service_liveness_registry_t owner (owner_lane);
        const auto start = mesh::service_liveness_registry_t::clock_t::time_point{};
        const auto peer = bytes ("peer");
        const auto connection = bytes ("pair");
        owner.admit (peer, connection, start);
        const auto probe = owner.tick (start + 5s).probes.front ().probe_id;
        assert (!owner.acknowledge (peer, connection, probe + 1, start + 14s));
        assert (owner.tick (start + 15s).timed_out_nodes.empty ());
        assert (owner.tick (start + 20s).probes.front ().probe_id == probe);
        assert (owner.tick (start + 29s).timed_out_nodes
                == std::vector<std::vector<std::uint8_t>>{peer});
    }
    zlink::framework::runtime::state_lane_t liveness_lane;
    mesh::service_liveness_registry_t liveness (liveness_lane, 10ms, 30ms);
    const auto node = bytes ("peer");
    const auto first_connection = bytes ("connection-a");
    const auto replacement_connection = bytes ("connection-b");
    const auto start = mesh::service_liveness_registry_t::clock_t::now ();
    liveness.admit (node, first_connection, start);

    const auto first = liveness.tick (start + 10ms);
    assert (first.probes.size () == 1);
    const auto probe_id = first.probes.front ().probe_id;
    const auto retransmit = liveness.tick (start + 20ms);
    assert (retransmit.probes.size () == 1);
    assert (retransmit.probes.front ().probe_id == probe_id);
    assert (!liveness.acknowledge (node, first_connection, probe_id + 1, start + 21ms));
    assert (liveness.acknowledge (node, first_connection, probe_id, start + 21ms));

    liveness.admit (node, replacement_connection, start + 22ms);
    assert (!liveness.disconnect (node, first_connection));
    assert (!liveness.acknowledge (node, first_connection, probe_id, start + 23ms));
    assert (liveness.tick (start + 53ms).timed_out_nodes
            == std::vector<std::vector<std::uint8_t>>{node});
}

// Transport liveness §3: a stalled host does not accept the ACK of a probe it sent before.
void verify_liveness_confirmation_replaces_the_outstanding_probe ()
{
    zlink::framework::runtime::state_lane_t lane;
    mesh::service_liveness_registry_t liveness (lane);
    const auto start = mesh::service_liveness_registry_t::clock_t::time_point{};
    const auto peer = bytes ("peer");
    const auto connection = bytes ("pair");
    liveness.admit (peer, connection, start);
    const auto before_stall = liveness.tick (start).probes.front ().probe_id;

    const auto confirming = liveness.confirm (peer, connection, 7, start + 9s);
    assert (confirming && confirming->probe_id != before_stall);
    assert (confirming->node_routing_id == peer && confirming->connection_id == connection);
    assert (!liveness.acknowledge (peer, connection, before_stall, start + 9s));
    // Asking again for the same confirmation keeps the ID on its way.
    assert (!liveness.confirm (peer, connection, 7, start + 10s));
    // The next periodic probe is one interval later and repeats the new ID.
    assert (liveness.next_activity () == start + 14s);
    assert (liveness.tick (start + 14s - 1ns).probes.empty ());
    assert (liveness.tick (start + 14s).probes.front ().probe_id == confirming->probe_id);

    // A further stall replaces it once more, and a late request of the earlier one does not.
    const auto again = liveness.confirm (peer, connection, 8, start + 15s);
    assert (again && again->probe_id != confirming->probe_id);
    assert (!liveness.confirm (peer, connection, 7, start + 15s));
    assert (!liveness.acknowledge (peer, connection, confirming->probe_id, start + 15s));
    assert (liveness.acknowledge (peer, connection, again->probe_id, start + 15s)
            == std::optional<std::uint64_t> (8));
    // Only the first ACK answers it, and the next periodic probe confirms nothing.
    assert (!liveness.acknowledge (peer, connection, again->probe_id, start + 15s));
    const auto periodic = liveness.tick (start + 20s).probes.front ().probe_id;
    assert (periodic != again->probe_id);
    assert (liveness.acknowledge (peer, connection, periodic, start + 20s)
            == std::optional<std::uint64_t> (0));

    // Another connection of the node is not the one that has to answer.
    assert (!liveness.confirm (peer, bytes ("other"), 9, start + 20s));
    assert (!liveness.confirm (bytes ("other"), connection, 9, start + 20s));
    // A confirmation is no evidence of life: the deadline stays 15 s after the last record.
    assert (liveness.confirm (peer, connection, 9, start + 34s));
    assert (liveness.tick (start + 35s - 1ns).timed_out_nodes.empty ());
    assert (liveness.tick (start + 35s).timed_out_nodes
            == std::vector<std::vector<std::uint8_t>>{peer});
}

void verify_liveness_physical_close (bool receive, bool replacement)
{
    auto context = std::make_shared<zlink::context_t> ();
    context->options ().auto_hwm_enabled (false);
    mesh::raw_mesh_node_owner_t source (
      zlink::framework::test::runtime_failure_options (
        mesh::raw_mesh_node_options_t{descriptor ("liveness-source")}),
      context);
    zlink::dealer_socket_t target (*context);
    const auto remote = descriptor ("liveness-target");
    target.set_routing_id (zlink::routing_id_t::from (remote.node_routing_id));
    constexpr std::size_t record_bytes = 1024 * 1024;
    target.options ().recv_hwm (zlink::byte_count_t::bytes (record_bytes + 256));
    target.set_receive_flow_state (zlink::receive_flow_state_t::paused);
    source.start ();
    target.connect (source.endpoint ());
    const auto selected_by = mesh::service_liveness_registry_t::clock_t::now () + 2s;
    std::size_t selected = 0;
    while (selected == 0 && mesh::service_liveness_registry_t::clock_t::now () < selected_by)
        selected += source.observe_routes ();
    assert (selected == 1);
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    assert (source.admit_peer (remote, bytes ("old-route"), now)
            == mesh::peer_admission_result_t::admitted);
    const auto old = source.liveness ().connection (remote.node_routing_id);
    const auto control_pending = source.pending_operation_count ();
    std::optional<zlink::framework::task_t<zlink::submit_result_t>> pending;
    std::vector<std::string> native_completions;
    const auto local = source.topology ().local_descriptor ();
    const protocol::bound_session_send_t session{
      {"liveness-actor", 1, local.node_routing_id, local.lifecycle_generation, 1, 1}, 1};
    const protocol::application_payload_t payload{"LivenessPressure", "application/json",
                                                  std::vector<std::uint8_t> (record_bytes)};
    for (std::size_t record = 0; record < 32 && !pending; ++record) {
        native_completions.clear ();
        auto send = source.send_bound_session_result (
          remote.node_routing_id, session, payload,
          [&native_completions] (std::string_view stage, std::string_view result) {
              if (stage == "router_admission_complete")
                  native_completions.emplace_back (result);
          });
        if (source.pending_operation_count () > control_pending)
            pending.emplace (std::move (send));
        else
            assert (await_task (std::move (send)) == zlink::submit_result_t::ok);
    }
    assert (pending && !pending->await_ready ());
    if (source.pending_operation_count () != control_pending + 1)
        throw std::runtime_error ("SEND pending before=" + std::to_string (control_pending)
                                  + " after=" + std::to_string (source.pending_operation_count ()));
    if (receive)
        old->record_received (now + 14s);
    if (replacement)
        assert (source.admit_peer (remote, bytes ("new-route"), now + 14s)
                == mesh::peer_admission_result_t::admitted);
    const auto expired = await_task (source.tick_liveness (now + 15s));
    assert (expired.timed_out_nodes.empty () == (receive || replacement));
    if (receive || replacement) {
        assert (source.topology ().peer (remote.node_routing_id));
        assert (source.observe_routes () == 0);
        assert (!pending->await_ready ());
        source.close ();
        return;
    } else {
        assert (!source.topology ().peer (remote.node_routing_id));
        assert (await_task (source.tick_liveness (now + 16s)).timed_out_nodes.empty ());
    }
    const auto settled_by = mesh::service_liveness_registry_t::clock_t::now () + 2s;
    while (!pending->await_ready ()
           && mesh::service_liveness_registry_t::clock_t::now () < settled_by)
        (void) await_task (
          source.pump_one (mesh::service_liveness_registry_t::clock_t::now (), false));
    assert (pending->await_ready ());
    assert (native_completions == std::vector<std::string>{"not_found"});
    assert (await_task (std::move (*pending)) != zlink::submit_result_t::ok);
    source.close ();
}

void verify_liveness_without_selected_route ()
{
    auto context = std::make_shared<zlink::context_t> ();
    mesh::raw_mesh_node_owner_t source (
      zlink::framework::test::runtime_failure_options (
        mesh::raw_mesh_node_options_t{descriptor ("liveness-missing-source")}),
      context);
    source.start ();
    const auto remote = descriptor ("liveness-missing-target");
    zlink::dealer_socket_t departed (*context);
    departed.set_routing_id (zlink::routing_id_t::from (remote.node_routing_id));
    departed.connect (source.endpoint ());
    const auto selected_by = mesh::service_liveness_registry_t::clock_t::now () + 2s;
    std::size_t selected = 0;
    while (!selected && mesh::service_liveness_registry_t::clock_t::now () < selected_by)
        selected += source.observe_routes ();
    assert (selected == 1);
    departed.close ();
    (void) source.disconnect_peer (remote.node_routing_id, remote.advertised_endpoint);
    while (source.peer_route (remote.node_routing_id).first != 0
           && mesh::service_liveness_registry_t::clock_t::now () < selected_by)
        (void) source.observe_routes ();
    assert (source.peer_route (remote.node_routing_id).first == 0);
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    // Preserve a stale logical admission after Core has ended the physical RID.
    assert (source.admit_peer (remote, bytes ("missing-route"), now)
            == mesh::peer_admission_result_t::admitted);
    const protocol::application_payload_t payload{"LivenessAfterCleanup", "application/json",
                                                  bytes ("delivered")};
    // Mandatory directed SEND reports an absent route as NotConnected (Core ROUTER section 5).
    // The logical admission remains for liveness to perform disconnect_rid cleanup.
    const auto absent_route =
      await_task (source.send_to_node_result (remote.node_routing_id, payload));
    assert (absent_route == zlink::submit_result_t::not_connected);
    assert (peer_ready (source, remote.node_routing_id));
    const auto expired = await_task (source.tick_liveness (now + 15s));
    assert (expired.timed_out_nodes
            == std::vector<std::vector<std::uint8_t>>{remote.node_routing_id});
    assert (!source.topology ().peer (remote.node_routing_id));
    assert (await_task (source.tick_liveness (now + 16s)).timed_out_nodes.empty ());
    assert (source.pending_operation_count () == 0);

    mesh::raw_mesh_node_owner_t survivor (zlink::framework::test::runtime_failure_options (
      mesh::raw_mesh_node_options_t{descriptor ("liveness-survivor")}));
    survivor.start ();
    const auto local = source.topology ().local_descriptor ();
    const auto live = survivor.topology ().local_descriptor ();
    survivor.expect_peer (local);
    assert (source.connect_peer (survivor.endpoint (), live));
    const auto deadline = mesh::service_liveness_registry_t::clock_t::now () + 2s;
    while (
      (!peer_ready (source, live.node_routing_id) || !peer_ready (survivor, local.node_routing_id))
      && mesh::service_liveness_registry_t::clock_t::now () < deadline) {
        (void) await_task (source.pump_one (now));
        (void) await_task (survivor.pump_one (now));
    }
    assert (peer_ready (source, live.node_routing_id));
    assert (peer_ready (survivor, local.node_routing_id));
    assert (await_task (source.send_to_node (live.node_routing_id, payload)));
    assert (await_task (survivor.send_to_node (local.node_routing_id, payload)));
    for (auto *receiver : {&source, &survivor}) {
        zlink::framework::test::mailbox_claim_t claim;
        while (!claim && mesh::service_liveness_registry_t::clock_t::now () < deadline) {
            (void) await_task (receiver->pump_one (now));
            claim = zlink::framework::test::claim_mailbox (
              receiver->mailbox (), mesh::service_mailbox_domain_t::application, 1, 4096);
        }
        assert (claim && claim->records.size () == 1);
        const auto &frames = claim->records.front ()->parts ();
        protocol::route_mesh_ingress_t ingress;
        protocol::read_route_mesh_ingress (protocol::message_bytes (frames.front ()),
                                           frames.at (1).size (), false, ingress);
        assert (ingress.record.has_node_send ());
        const auto &descriptor = ingress.record.node_send ().payload_descriptor ();
        assert (descriptor.packet_name () == payload.packet_name ());
        assert (descriptor.content_type () == payload.content_type ());
        assert (
          std::ranges::equal (protocol::message_bytes (frames.at (1)), payload.payload_view ()));
        assert (receiver->mailbox ().release (*claim));
    }
    survivor.close ();
    source.close ();
}

#if !defined(_WIN32)
void verify_liveness_propagates_binding_failure (bool missing)
{
    auto context = std::make_shared<zlink::context_t> ();
    mesh::raw_mesh_node_owner_t source (
      zlink::framework::test::runtime_failure_options (
        mesh::raw_mesh_node_options_t{descriptor ("liveness-terminated-source")}),
      context);
    source.start ();
    const auto remote = descriptor ("liveness-terminated-target");
    auto second = descriptor ("liveness-terminated-second");
    auto third = descriptor ("liveness-terminated-third");
    const auto now = mesh::service_liveness_registry_t::clock_t::now ();
    std::vector<zlink::framework::task_t<bool>> pending;
    std::vector<std::future<foundation::operation_terminal_t>> terminals;
    for (const auto &peer : {remote, second, third}) {
        assert (source.topology ().admit (peer, bytes ("terminated-route"), now,
                                          protocol::service_command_t::kHello)
                == mesh::peer_admission_result_t::admitted);
        auto terminal = std::make_shared<std::promise<foundation::operation_terminal_t>> ();
        terminals.push_back (terminal->get_future ());
        pending.push_back (source.request_to_node (
          peer.node_routing_id, {"PendingCleanup", "application/json", bytes ("request")}, 2s,
          [terminal] (auto result, auto) { terminal->set_value (result); }));
    }
    assert (source.pending_operation_count () == 3);
    int notifications = 0;
    source.topology ().set_change_handler ([&] {
        ++notifications;
        assert (source.topology ().peers ().empty ());
    });
    const auto timeout_at =
      source.liveness ().connection (remote.node_routing_id)->deadline.load ();
    const auto prior_injections = injected_disconnect_rid_calls.load (std::memory_order_relaxed);
    injected_disconnect_result.store (
      missing ? ZLINK_CONNECT_NOT_FOUND : ZLINK_CONNECT_INTERNAL_ERROR, std::memory_order_relaxed);
    fail_next_disconnect_rid.store (true, std::memory_order_release);
    bool observed = false;
    try {
        (void) await_task (source.tick_liveness (timeout_at));
    }
    catch (const zlink::connect_error_t &error) {
        observed = true;
        assert (error.result () == zlink::connect_result_t::internal_error);
        assert (error.internal_errno () == EIO);
    }
    assert (observed == !missing);
    assert (source.topology ().peers ().empty ());
    assert (notifications == 3);
    assert (source.pending_operation_count () == 0);
    for (auto &terminal : terminals)
        assert (terminal.get () == foundation::operation_terminal_t::route_unavailable);
    for (auto &request : pending)
        assert (!request.result ());
    assert (await_task (source.tick_liveness (timeout_at + 1s)).timed_out_nodes.empty ());
    assert (notifications == 3);
    source.topology ().set_change_handler ({});
    assert (injected_disconnect_rid_calls.load (std::memory_order_relaxed) == prior_injections + 1);
    source.close ();
}
#endif
}
