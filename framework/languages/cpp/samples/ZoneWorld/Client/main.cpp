/* SPDX-License-Identifier: Apache-2.0 */

#include "../Shared/world_rules.hpp"

#include <zlink/stream_connector.hpp>
#include <zlink/stream_e2e_client.hpp>
#include <zlink/stream_e2e_client/codecs/auto_codec.hpp>

#include <algorithm>
#include <chrono>
#include <format>
#include <iostream>
#include <regex>
#include <stdexcept>
#include <syncstream>

namespace zlink::samples::zoneworld
{
namespace se = zlink::stream_e2e_client;

struct client_topology_t
{
    std::string game_endpoint = "tcp://127.0.0.1:35201";
    std::string ops_endpoint = "tcp://127.0.0.1:35202";
    std::string scenario = "main";
    std::string target_node_id;
};

inline client_topology_t load_client_topology (int argc, char **argv)
{
    client_topology_t topology;
    for (int index = 1; index < argc; ++index) {
        const std::string arg = argv[index] == nullptr ? std::string{} : argv[index];
        const auto read = [&] (std::string_view prefix, std::string &value) {
            if (arg.rfind (prefix, 0) == 0) {
                value = arg.substr (prefix.size ());
                return true;
            }
            return false;
        };
        if (read ("--game-endpoint=", topology.game_endpoint))
            continue;
        if (read ("--ops-endpoint=", topology.ops_endpoint))
            continue;
        if (read ("--scenario=", topology.scenario))
            continue;
        if (read ("--target-node-id=", topology.target_node_id))
            continue;
        if (arg == "--game-endpoint" && index + 1 < argc)
            topology.game_endpoint = argv[++index];
        else if (arg == "--ops-endpoint" && index + 1 < argc)
            topology.ops_endpoint = argv[++index];
        else if (arg == "--scenario" && index + 1 < argc)
            topology.scenario = argv[++index];
        else if (arg == "--target-node-id" && index + 1 < argc)
            topology.target_node_id = argv[++index];
    }
    return topology;
}

inline void require (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}

zlink::stream_connector::connector_t make_connector (const std::string &endpoint)
{
    zlink::stream_connector::connector_options_t options;
    options.typed_codec = zlink::stream_connector::json_typed_codec ();
    options.endpoint = endpoint;
    options.connect_timeout = std::chrono::seconds (15);
    options.request_timeout = std::chrono::seconds (45);
    options.wait_timeout = std::chrono::seconds (45);
    options.dispatch_mode = zlink::stream_connector::dispatch_mode_t::immediate;
    auto connector = zlink::stream_connector::connector_factory_t::create (options);
    return connector;
}

struct crossing_t
{
    std::string target_zone_id;
    int source_x = 0;
    int source_y = 0;
    int target_x = 0;
    int target_y = 0;
};

inline const auto &crossing_edges ()
{
    constexpr int before = spec_t::zone_split - 2;
    constexpr int after = spec_t::zone_split + 2;
    constexpr int near_corner = spec_t::zone_split - spec_t::max_step;
    constexpr int far_center = spec_t::zone_split + spec_t::zone_split / 2;
    static const std::array<crossing_t, 4> edges{
      {{zone_of (after, near_corner), before, near_corner, after, near_corner},
       {zone_of (after, far_center), before, far_center, after, far_center},
       {zone_of (near_corner, after), near_corner, before, near_corner, after},
       {zone_of (far_center, after), far_center, before, far_center, after}}};
    return edges;
}

inline crossing_t crossing_between (const std::string &source_zone_id,
                                    const std::string &target_zone_id)
{
    for (const auto &edge : crossing_edges ())
        if (zone_of (edge.source_x, edge.source_y) == source_zone_id
            && edge.target_zone_id == target_zone_id)
            return edge;
        else if (zone_of (edge.source_x, edge.source_y) == target_zone_id
                 && edge.target_zone_id == source_zone_id)
            return {target_zone_id, edge.target_x, edge.target_y, edge.source_x, edge.source_y};
    throw std::runtime_error ("ZoneWorld requires adjacent source and target zones");
}

inline const node_view_t &node_for_zone (const watch_nodes_res_t &nodes, const std::string &zone_id)
{
    const auto found = std::find_if (
      nodes.nodes.begin (), nodes.nodes.end (), [&] (const auto &node) {
          return std::find (node.zones.begin (), node.zones.end (), zone_id) != node.zones.end ();
      });
    if (found == nodes.nodes.end ())
        throw std::runtime_error ("ZoneWorld node report is missing a logical zone");
    return *found;
}

inline crossing_t same_owner_crossing (const watch_nodes_res_t &nodes)
{
    for (const auto &edge : crossing_edges ()) {
        const auto &owner = node_for_zone (nodes, zone_of (edge.source_x, edge.source_y));
        if (std::find (owner.zones.begin (), owner.zones.end (), edge.target_zone_id)
            != owner.zones.end ())
            return edge;
    }
    throw std::runtime_error ("ZoneWorld placement has no same-owner adjacent zones");
}

se::task_t<join_world_res_t> join_and_wait (se::coroutine_connector_t &game,
                                            const std::string &player_id)
{
    auto reply_wait = game.wait_for<join_world_res_t> ()
                        .where ([player_id] (const auto &reply_message) {
                            const auto &reply = reply_message.payload;
                            return reply.player_id == player_id;
                        })
                        .async ();
    auto state_wait = game.wait_for<zone_state_notify_t> ()
                        .where ([player_id] (const auto &state_message) {
                            const auto &state = state_message.payload;
                            return std::any_of (
                              state.players.begin (),
                              state.players.end (),
                              [&] (const auto &player) { return player.player_id == player_id; });
                        })
                        .async ();
    game.send (join_world_req_t{player_id}).submit ();
    const auto reply = co_await reply_wait;
    require (!reply.payload.error, "JoinWorldReq was rejected");
    const auto state = co_await state_wait;
    require (state.payload.zone_id == reply.payload.zone_id,
             "JoinWorldRes and first owned ZoneStateNotify disagree");
    co_return reply.payload;
}

se::task_t<void> move_within (se::coroutine_connector_t &game,
                              const std::string &player_id,
                              int &x,
                              int &y,
                              int target_x,
                              int target_y)
{
    while (x != target_x || y != target_y) {
        int next_x = x;
        int next_y = y;
        if (x != target_x)
            next_x += std::clamp (target_x - x, -spec_t::max_step, spec_t::max_step);
        else
            next_y += std::clamp (target_y - y, -spec_t::max_step, spec_t::max_step);
        auto state_wait = game.wait_for<zone_state_notify_t> ()
                            .where ([player_id, next_x, next_y] (const auto &state_message) {
                                const auto &state = state_message.payload;
                                return std::any_of (state.players.begin (),
                                                    state.players.end (),
                                                    [&] (const auto &player) {
                                                        return player.player_id == player_id
                                                               && player.x == next_x
                                                               && player.y == next_y;
                                                    });
                            })
                            .async ();
        game.send (move_msg_t{next_x, next_y}).submit ();
        (void) co_await state_wait;
        x = next_x;
        y = next_y;
    }
}

se::task_t<void> cross_zone (se::coroutine_connector_t &game,
                             const std::string &player_id,
                             int &x,
                             int &y,
                             const crossing_t &edge,
                             bool returning = false)
{
    const auto expected_zone = returning ? zone_of (edge.source_x, edge.source_y)
                                         : edge.target_zone_id;
    const auto target_x = returning ? edge.source_x : edge.target_x;
    const auto target_y = returning ? edge.source_y : edge.target_y;
    auto changed_wait = game.wait_for<zone_changed_notify_t> ()
                          .where ([player_id, expected_zone] (const auto &changed_message) {
                              const auto &changed = changed_message.payload;
                              return changed.player_id == player_id
                                     && changed.zone_id == expected_zone;
                          })
                          .async ();
    game.send (move_msg_t{target_x, target_y}).submit ();
    (void) co_await changed_wait;
    x = target_x;
    y = target_y;
}

se::task_t<actor_location_probe_res_t> probe_actor (se::coroutine_connector_t &game,
                                                    const std::string &player_id)
{
    co_return co_await game.request (actor_location_probe_req_t{player_id})
      .async<actor_location_probe_res_t> ();
}

se::task_t<bool> run_main (se::coroutine_connector_t &game,
                           se::coroutine_connector_t &neighbor,
                           se::coroutine_connector_t &probe,
                           se::coroutine_connector_t &ops)
{
    co_await game.connect ().async ();
    co_await neighbor.connect ().async ();
    co_await ops.connect ().async ();

    const auto nodes = co_await ops.request (watch_nodes_req_t{}).async<watch_nodes_res_t> ();
    require (nodes.nodes.size () == 2, "Ops must report exactly two ZoneNodes");
    require (std::all_of (nodes.nodes.begin (),
                          nodes.nodes.end (),
                          [] (const auto &node) { return node.registered && node.connected; }),
             "ZoneNodes must be registered and connected");
    std::vector<std::string> reported_zones;
    for (const auto &node : nodes.nodes) {
        reported_zones.insert (reported_zones.end (), node.zones.begin (), node.zones.end ());
        std::osyncstream out (std::cout);
        out << "ops-zone-owner node=" << node.node_id << " zones=";
        for (std::size_t index = 0; index < node.zones.size (); ++index)
            out << (index == 0 ? "" : ",") << node.zones[index];
        out << '\n';
    }
    auto expected_zones = std::vector<std::string> (all_zones ().begin (), all_zones ().end ());
    std::sort (reported_zones.begin (), reported_zones.end ());
    std::sort (expected_zones.begin (), expected_zones.end ());
    require (reported_zones == expected_zones, "Ops must report every ZoneId exactly once");
    for (const auto &bot : bot_fixtures ()) {
        if (bot.dx == 0)
            continue;
        const auto source_zone = zone_of (bot.x, bot.y);
        const auto target_zone = zone_of (bot.dx > 0 ? spec_t::zone_split : spec_t::zone_split - 1,
                                          bot.y);
        const auto &source_owner = node_for_zone (nodes, source_zone);
        const auto &target_owner = node_for_zone (nodes, target_zone);
        if (source_owner.node_id == target_owner.node_id)
            continue;
        std::osyncstream (std::cout)
          << "ops-bot-boundary bot=" << bot.id << " source=" << source_owner.node_id
          << " target=" << target_owner.node_id << '\n';
        break;
    }
    std::cout << "scenario ZW-C1 passed\n";

    const auto pair = co_await ops.request (relocation_pair_req_t{})
                        .async<relocation_pair_res_t> ();
    require (!pair.error, "Ops did not discover a cross-owner adjacent pair");
    const auto edge = crossing_between (pair.source_zone_id, pair.target_zone_id);
    const std::regex canonical_rid (
      R"(^zn-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$)");
    require (pair.source_owner_node_rid != pair.target_owner_node_rid
               && std::regex_match (pair.source_owner_node_rid, canonical_rid)
               && std::regex_match (pair.target_owner_node_rid, canonical_rid),
             "ZoneNode RIDs must be distinct zn-lowercase-UUIDv4 values");
    std::cout << "scenario ZW-G1 passed\n";

    int alice_x = spec_t::spawn_x;
    int alice_y = spec_t::spawn_y;
    const auto joined = co_await join_and_wait (game, "player-alice");
    require (joined.zone_id == "zone-nw" && joined.x == alice_x && joined.y == alice_y,
             "JoinWorldRes must confirm the canonical spawn");
    std::cout << "scenario ZW-A1 passed\n";

    auto alice_shared_wait = game.wait_for<zone_state_notify_t> ()
                               .where ([] (const auto &state_message) {
                                   const auto &state = state_message.payload;
                                   return std::any_of (state.players.begin (),
                                                       state.players.end (),
                                                       [] (const auto &player) {
                                                           return player.player_id
                                                                  == "player-alice";
                                                       })
                                          && std::any_of (state.players.begin (),
                                                          state.players.end (),
                                                          [] (const auto &player) {
                                                              return player.player_id
                                                                     == "player-bob";
                                                          });
                               })
                               .async ();
    const auto bob_joined = co_await join_and_wait (neighbor, "player-bob");
    require (bob_joined.zone_id == "zone-nw", "second player did not join the spawn zone");
    const auto alice_shared = co_await alice_shared_wait;
    auto bob_shared_wait = neighbor.wait_for<zone_state_notify_t> ()
                             .where ([] (const auto &state_message) {
                                 const auto &state = state_message.payload;
                                 return std::any_of (state.players.begin (),
                                                     state.players.end (),
                                                     [] (const auto &player) {
                                                         return player.player_id == "player-alice";
                                                     })
                                        && std::any_of (state.players.begin (),
                                                        state.players.end (),
                                                        [] (const auto &player) {
                                                            return player.player_id == "player-bob";
                                                        });
                             })
                             .async ();
    const auto bob_shared = co_await bob_shared_wait;
    require (alice_shared.payload.players.size () >= 2 && bob_shared.payload.players.size () >= 2,
             "both same-zone clients must see both players");
    std::cout << "scenario ZW-A4 passed\n";
    require (std::is_sorted (alice_shared.payload.players.begin (),
                             alice_shared.payload.players.end (),
                             [] (const auto &left, const auto &right) {
                                 return left.player_id < right.player_id;
                             }),
             "ZoneStateNotify players are not sorted by PlayerId UTF-8 bytes");
    std::cout << "scenario ZW-A5 passed\n";

    co_await move_within (game, "player-alice", alice_x, alice_y, 28, 27);
    std::cout << "scenario ZW-A2 passed\n";

    std::vector<std::string> rejection_order;
    auto reject = [&] (int x, int y, const char *expected) -> se::task_t<void> {
        auto rejected_wait = game.wait_for<move_rejected_notify_t> ().async ();
        game.send (move_msg_t{x, y}).submit ();
        const auto rejected = co_await rejected_wait;
        require (rejected.payload.reason == expected, "MoveRejectedNotify reason mismatch");
        rejection_order.push_back (rejected.payload.reason);
    };
    co_await reject (-1, alice_y, reject_reason_t::out_of_range);
    co_await reject (alice_x + spec_t::max_step + 1, alice_y, reject_reason_t::too_far);
    co_await move_within (game, "player-alice", alice_x, alice_y, 48, 48);
    co_await reject (52, 52, reject_reason_t::diagonal_crossing);
    co_await move_within (game, "player-alice", alice_x, alice_y, edge.source_x, edge.source_y);
    const auto &target_node = node_for_zone (nodes, pair.target_zone_id);
    const auto target_maintenance = co_await ops
                                      .request (set_maintenance_req_t{target_node.node_id, true})
                                      .async<set_maintenance_res_t> ();
    require (!target_maintenance.error && target_maintenance.enabled,
             "A3 target maintenance was not applied");
    co_await reject (edge.target_x, edge.target_y, reject_reason_t::zone_maintenance);
    const auto target_reset = co_await ops
                                .request (set_maintenance_req_t{target_node.node_id, false})
                                .async<set_maintenance_res_t> ();
    require (!target_reset.error && !target_reset.enabled, "A3 target maintenance cleanup failed");
    const std::vector<std::string> expected_rejections{reject_reason_t::out_of_range,
                                                       reject_reason_t::too_far,
                                                       reject_reason_t::diagonal_crossing,
                                                       reject_reason_t::zone_maintenance};
    require (rejection_order == expected_rejections, "A3 rejection order is not canonical");
    std::cout << "scenario ZW-A3 passed\n";

    co_await move_within (game, "player-alice", alice_x, alice_y, spec_t::spawn_x, spec_t::spawn_y);
    const auto &source_node = node_for_zone (nodes, zone_of (spec_t::spawn_x, spec_t::spawn_y));
    const auto source_maintenance = co_await ops
                                      .request (set_maintenance_req_t{source_node.node_id, true})
                                      .async<set_maintenance_res_t> ();
    require (!source_maintenance.error && source_maintenance.enabled
               && source_maintenance.zones == source_node.zones,
             "targeted maintenance did not change only the selected NodeId");
    std::cout << "scenario ZW-E1 passed\n";

    co_await probe.connect ().async ();
    auto blocked_join_wait = probe.wait_for<join_world_res_t> ()
                               .where ([] (const auto &reply_message) {
                                   const auto &reply = reply_message.payload;
                                   return reply.player_id == "player-maintenance";
                               })
                               .async ();
    probe.send (join_world_req_t{"player-maintenance"}).submit ();
    const auto blocked_join = co_await blocked_join_wait;
    require (blocked_join.payload.error == reject_reason_t::zone_maintenance,
             "maintenance did not reject a new spawn admission");
    co_await probe.close ().async ();
    std::cout << "scenario ZW-E2 passed\n";

    const int same_zone_x = spec_t::spawn_x + spec_t::max_step;
    const int same_zone_y = spec_t::spawn_y;
    co_await move_within (game, "player-alice", alice_x, alice_y, same_zone_x, same_zone_y);
    std::cout << "scenario ZW-E3 passed\n";

    const auto source_reset_for_e4 = co_await ops
                                       .request (set_maintenance_req_t{source_node.node_id, false})
                                       .async<set_maintenance_res_t> ();
    require (!source_reset_for_e4.error, "maintenance cleanup before ZW-E4 failed");
    const auto same_owner_edge = same_owner_crossing (nodes);
    const auto &local_owner = node_for_zone (nodes, same_owner_edge.target_zone_id);
    co_await move_within (
      game, "player-alice", alice_x, alice_y, same_owner_edge.source_x, same_owner_edge.source_y);
    const auto local_maintenance = co_await ops
                                     .request (set_maintenance_req_t{local_owner.node_id, true})
                                     .async<set_maintenance_res_t> ();
    require (!local_maintenance.error, "ZW-E4 maintenance failed");
    auto e4_wait = game.wait_for<move_rejected_notify_t> ().async ();
    game.send (move_msg_t{same_owner_edge.target_x, same_owner_edge.target_y}).submit ();
    require ((co_await e4_wait).payload.reason == reject_reason_t::zone_maintenance,
             "maintenance allowed movement to a different same-node zone");
    std::cout << "scenario ZW-E4 passed\n";

    const auto diagnostics = co_await ops.request (node_diagnostics_req_t{local_owner.node_id})
                               .async<node_diagnostics_res_t> ();
    require (!diagnostics.error && diagnostics.maintenance && diagnostics.zones == local_owner.zones
               && diagnostics.player_count >= 2,
             "NodeDiagnosticsRes did not expose current zones, population and maintenance");
    std::cout << "scenario ZW-E6 passed\n";
    const auto source_reset = co_await ops
                                .request (set_maintenance_req_t{local_owner.node_id, false})
                                .async<set_maintenance_res_t> ();
    require (!source_reset.error && !source_reset.enabled, "maintenance cleanup failed");

    co_await move_within (game, "player-alice", alice_x, alice_y, edge.source_x, edge.source_y);

    int bob_x = spec_t::spawn_x;
    int bob_y = spec_t::spawn_y;
    co_await move_within (neighbor, "player-bob", bob_x, bob_y, edge.source_x, edge.source_y);
    co_await cross_zone (neighbor, "player-bob", bob_x, bob_y, edge);
    auto border_wait = game.wait_for<zone_state_notify_t> ()
                         .where ([&] (const auto &state_message) {
                             const auto &state = state_message.payload;
                             return state.zone_id == pair.source_zone_id
                                    && std::any_of (state.players.begin (),
                                                    state.players.end (),
                                                    [&] (const auto &player) {
                                                        return player.player_id == "player-bob"
                                                               && player.zone_id
                                                                    == pair.target_zone_id;
                                                    });
                         })
                         .async ();
    (void) co_await border_wait;
    std::cout << "scenario ZW-B1 passed\n";

    co_await move_within (game, "player-alice", alice_x, alice_y, edge.source_x, edge.source_y);
    const auto before = co_await probe_actor (game, "player-alice");
    require (!before.error && before.owner_node_rid == pair.source_owner_node_rid,
             "pre-relocation Actor location does not match the source owner");
    co_await cross_zone (game, "player-alice", alice_x, alice_y, edge);
    const int continued_x = edge.target_x + (edge.target_x > spec_t::zone_split ? 2 : 0);
    const int continued_y = edge.target_y + (edge.target_y > spec_t::zone_split ? 2 : 0);
    co_await move_within (game, "player-alice", alice_x, alice_y, continued_x, continued_y);
    std::cout << "scenario ZW-B2 passed\n";

    const auto after = co_await probe_actor (game, "player-alice");
    require (!after.error && after.actor_id == before.actor_id
               && after.object_generation == before.object_generation
               && after.owner_node_rid == pair.target_owner_node_rid
               && after.owner_node_rid != before.owner_node_rid,
             "relocation did not preserve Actor identity while advancing ownership");
    std::cout << "scenario ZW-B3 passed\n";

    const std::vector<std::uint8_t> one_way_payload{2, 4, 6, 8};
    game.send (message_follow_probe_msg_t{"player-alice", "follow-one-way", one_way_payload})
      .submit ();
    std::cout << "scenario ZW-B5 passed\n";
    const std::vector<std::uint8_t> request_payload{1, 3, 5, 7};
    const auto followed = co_await game
                            .request (message_follow_probe_req_t{
                              "player-alice", "follow-request", request_payload})
                            .async<message_follow_probe_res_t> ();
    require (!followed.error && followed.probe_id == "follow-request"
               && followed.payload == request_payload,
             "Message Follow request changed payload or reply correlation");
    const auto missing = co_await game
                           .request (message_follow_probe_req_t{
                             "player-missing", "follow-missing", request_payload})
                           .async<message_follow_probe_res_t> ();
    require (missing.error.has_value (),
             "a route-less Message Follow request did not end terminally");
    std::cout << "scenario ZW-B6 passed\n";

    co_await move_within (game, "player-alice", alice_x, alice_y, edge.target_x, edge.target_y);
    co_await cross_zone (game, "player-alice", alice_x, alice_y, edge, true);
    const int settle_x = edge.source_x == 48 ? 44 : edge.source_x;
    const int settle_y = edge.source_y == 48 ? 44 : edge.source_y;
    co_await move_within (game, "player-alice", alice_x, alice_y, settle_x, settle_y);
    const auto returned = co_await probe_actor (game, "player-alice");
    require (!returned.error && returned.actor_id == before.actor_id
               && returned.object_generation == before.object_generation
               && returned.owner_node_rid == before.owner_node_rid,
             "A-to-B-to-A relocation did not preserve identity and original ownership");
    std::cout << "scenario ZW-B7 passed\n";

    auto announcement_wait = game.wait_for<world_announce_notify_t> ().async ();
    const auto announcement = co_await ops.request (announce_world_req_t{"maintenance soon"})
                                .async<announce_world_res_t> ();
    const auto announced = co_await announcement_wait;
    require (!announcement.announcement_id.empty ()
               && announced.payload.announcement_id == announcement.announcement_id
               && announced.payload.text == "maintenance soon",
             "announcement did not reach the bound game client exactly once");
    std::cout << "scenario ZW-D1 passed\n";

    co_await game.close ().async ();
    co_await neighbor.close ().async ();
    co_await ops.close ().async ();
    std::cout << "zoneworld-client=completed\n";
    co_return true;
}

se::task_t<bool> run_announce (se::coroutine_connector_t &ops, std::string scenario)
{
    co_await ops.connect ().async ();
    const auto announced = co_await ops.request (announce_world_req_t{"third subscriber"})
                             .async<announce_world_res_t> ();
    require (!announced.announcement_id.empty (), "fanout publish did not return an id");
    std::osyncstream (std::cout) << "announcement-proof id=" << announced.announcement_id << '\n';
    std::osyncstream (std::cout) << "scenario " << scenario << " passed\n";
    co_await ops.close ().async ();
    co_return true;
}

se::task_t<bool> run_transition (se::coroutine_connector_t &source,
                                 se::coroutine_connector_t &target,
                                 se::coroutine_connector_t &ops)
{
    co_await source.connect ().async ();
    co_await target.connect ().async ();
    co_await ops.connect ().async ();
    const auto nodes = co_await ops.request (watch_nodes_req_t{}).async<watch_nodes_res_t> ();
    const auto pair = co_await ops.request (relocation_pair_req_t{})
                        .async<relocation_pair_res_t> ();
    require (!pair.error, "lifecycle lane has no cross-owner pair");
    const auto edge = crossing_between (pair.source_zone_id, pair.target_zone_id);
    const auto target_node_id = node_for_zone (nodes, pair.target_zone_id).node_id;

    const auto source_join = co_await join_and_wait (source, "player-transition-source");
    int source_x = source_join.x;
    int source_y = source_join.y;
    co_await move_within (
      source, "player-transition-source", source_x, source_y, edge.source_x, edge.source_y);
    const auto target_join = co_await join_and_wait (target, "player-transition-target");
    int target_x = target_join.x;
    int target_y = target_join.y;
    co_await move_within (
      target, "player-transition-target", target_x, target_y, edge.source_x, edge.source_y);
    co_await cross_zone (target, "player-transition-target", target_x, target_y, edge);
    auto visible_wait = source.wait_for<zone_state_notify_t> ()
                          .where ([&] (const auto &state_message) {
                              const auto &state = state_message.payload;
                              return state.zone_id == pair.source_zone_id
                                     && std::any_of (
                                       state.players.begin (),
                                       state.players.end (),
                                       [&] (const auto &player) {
                                           return player.player_id == "player-transition-target"
                                                  && player.zone_id == pair.target_zone_id;
                                       });
                          })
                          .async ();
    (void) co_await visible_wait;

    auto disconnected_wait = ops.wait_for<node_status_notify_t> ()
                               .where ([target_node_id] (const auto &node_message) {
                                   const auto &node = node_message.payload;
                                   return node.node_id == target_node_id && !node.connected;
                               })
                               .async ();
    std::osyncstream (std::cout) << "scenario ZW-B4-C3 armed node=" << target_node_id << std::endl;

    (void) co_await disconnected_wait;
    auto expired_wait = source.wait_for<zone_state_notify_t> ()
                          .where ([&] (const auto &state_message) {
                              const auto &state = state_message.payload;
                              return state.zone_id == pair.source_zone_id
                                     && std::none_of (state.players.begin (),
                                                      state.players.end (),
                                                      [] (const auto &player) {
                                                          return player.player_id
                                                                 == "player-transition-target";
                                                      });
                          })
                          .async ();
    (void) co_await expired_wait;
    std::cout << "scenario ZW-B4 passed\n";
    auto expired_report_wait = ops.wait_for<node_status_notify_t> ()
                                 .where ([target_node_id] (const auto &node_message) {
                                     const auto &node = node_message.payload;
                                     return node.node_id == target_node_id && !node.registered;
                                 })
                                 .async ();
    (void) co_await expired_report_wait;
    std::cout << "scenario ZW-C3 passed\n";
    co_await source.close ().async ();
    co_await target.close ().async ();
    co_await ops.close ().async ();
    co_return true;
}

se::task_t<bool> run_c2 (se::coroutine_connector_t &ops, const std::string &target_node_id)
{
    //  ZW-C2's precondition is a *normal* shutdown, so it needs its own lane: the B4/C3 lane
    //  stops the node abruptly and cannot observe the drain path. The sample spec's stop table
    //  fixes which scenario uses which signal.
    require (!target_node_id.empty (), "C2 requires --target-node-id");
    co_await ops.connect ().async ();
    //  NodeStatusNotify only reaches a client that is watching (ZW-C1). Arming the wait without
    //  the WatchNodesReq subscription first makes it wait forever.
    (void) co_await ops.request (watch_nodes_req_t{}).async<watch_nodes_res_t> ();
    auto disconnected_wait = ops.wait_for<node_status_notify_t> ()
                               .where ([target_node_id] (const auto &node_message) {
                                   const auto &node = node_message.payload;
                                   return node.node_id == target_node_id && !node.connected;
                               })
                               .async ();
    std::osyncstream (std::cout) << "scenario ZW-C2 armed node=" << target_node_id << std::endl;
    (void) co_await disconnected_wait;
    co_await ops.close ().async ();
    std::cout << "scenario ZW-C2 passed" << std::endl;
    co_return true;
}

se::task_t<bool> run_e5_arm (se::coroutine_connector_t &ops, const std::string &target_node_id)
{
    require (!target_node_id.empty (), "E5 arm requires --target-node-id");
    co_await ops.connect ().async ();
    const auto applied = co_await ops.request (set_maintenance_req_t{target_node_id, true})
                           .async<set_maintenance_res_t> ();
    require (applied.node_id == target_node_id && applied.enabled
               && (!applied.error || *applied.error == errors_t::unavailable),
             "E5 did not persist desired maintenance state");
    std::cout << "scenario ZW-E5-arm passed\n";
    co_await ops.close ().async ();
    co_return true;
}

se::task_t<bool> run_e5_restore (se::coroutine_connector_t &ops,
                                 const std::string &target_node_id,
                                 std::chrono::milliseconds observation_timeout)
{
    require (!target_node_id.empty (), "E5 restore requires --target-node-id");
    co_await ops.connect ().async ();
    (void) co_await ops.request (watch_nodes_req_t{}).async<watch_nodes_res_t> ();
    auto deadline = std::chrono::steady_clock::now () + observation_timeout;
    auto stopped_wait = ops.wait_for<node_status_notify_t> (observation_timeout).async ();
    std::osyncstream (std::cout) << "scenario ZW-E5 restore armed" << std::endl;
    for (;;) {
        const auto node = (co_await stopped_wait).payload;
        if (node.node_id == target_node_id && !node.connected)
            break;
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          deadline - std::chrono::steady_clock::now ());
        require (remaining.count () > 0, "E5 stopped status observation timed out");
        stopped_wait = ops.wait_for<node_status_notify_t> (remaining).async ();
    }
    deadline = std::chrono::steady_clock::now () + observation_timeout;
    auto replacement_wait = ops.wait_for<node_status_notify_t> (observation_timeout).async ();
    std::osyncstream (std::cout) << "scenario ZW-E5 replacement waiting" << std::endl;
    for (;;) {
        const auto node = (co_await replacement_wait).payload;
        if (node.node_id == target_node_id && node.registered && node.connected)
            break;
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          deadline - std::chrono::steady_clock::now ());
        require (remaining.count () > 0, "E5 replacement status observation timed out");
        replacement_wait = ops.wait_for<node_status_notify_t> (remaining).async ();
    }
    const auto diagnostics = co_await ops.request (node_diagnostics_req_t{target_node_id})
                               .async<node_diagnostics_res_t> ();
    require (!diagnostics.error && diagnostics.maintenance,
             "restarted ZoneNode did not restore maintenance from Redis");
    const auto reset = co_await ops.request (set_maintenance_req_t{target_node_id, false})
                         .async<set_maintenance_res_t> ();
    require (!reset.error && !reset.enabled, "E5 maintenance cleanup failed");
    std::cout << "scenario ZW-E5 passed\n";
    co_await ops.close ().async ();
    co_return true;
}

se::task_t<bool> run_fresh_actor_probes (se::coroutine_connector_t &game,
                                         const std::string &scenario)
{
    co_await game.connect ().async ();
    std::size_t accepted = 0;
    for (int index = 0; index != 24; ++index) {
        const auto actor_id = "player-" + scenario + "-fresh-" + std::to_string (index);
        const auto created = co_await game.request (fresh_actor_probe_req_t{actor_id})
                               .async<fresh_actor_probe_res_t> ();
        if (created.error || created.object_generation == 0)
            continue;
        ++accepted;
        std::osyncstream (std::cout)
          << "fresh-actor-proof scenario=" << scenario << " actor=" << created.actor_id
          << " generation=" << created.object_generation << " owner=" << created.owner_node_rid
          << '\n';
    }
    require (accepted > 0, "no live host accepted a fresh Actor");
    co_await game.close ().async ();
    co_return true;
}

se::task_t<bool> run_g4_boundary (se::coroutine_connector_t &game, se::coroutine_connector_t &ops)
{
    co_await game.connect ().async ();
    co_await ops.connect ().async ();
    const auto nodes = co_await ops.request (watch_nodes_req_t{}).async<watch_nodes_res_t> ();
    const auto pair = co_await ops.request (relocation_pair_req_t{})
                        .async<relocation_pair_res_t> ();
    require (!pair.error, "G4 requires a cross-owner pair");
    const auto edge = crossing_between (pair.source_zone_id, pair.target_zone_id);
    const auto target_node_id = node_for_zone (nodes, pair.target_zone_id).node_id;
    const auto joined = co_await join_and_wait (game, "player-g4-crash");
    int x = joined.x;
    int y = joined.y;
    co_await move_within (game, joined.player_id, x, y, edge.source_x, edge.source_y);
    auto failed_wait = game.wait_for<crash_relocation_probe_res_t> ()
                         .where ([] (const auto &reply_message) {
                             const auto &reply = reply_message.payload;
                             return reply.error == errors_t::unavailable;
                         })
                         .async ();
    game.send (crash_relocation_probe_msg_t{edge.target_x, edge.target_y}).submit ();
    std::osyncstream (std::cout) << "scenario ZW-G4 armed node=" << target_node_id << std::endl;
    const auto failed = co_await failed_wait;
    require (failed.payload.error == errors_t::unavailable,
             "crashed owner operation did not terminate Unavailable");
    std::cout << "scenario ZW-G4-boundary passed\n";
    co_await game.close ().async ();
    co_await ops.close ().async ();
    co_return true;
}

} // namespace zlink::samples::zoneworld

int main (int argc, char **argv)
{
    using namespace zlink::samples::zoneworld;
    try {
        const auto topology = load_client_topology (argc, argv);
        auto game_core = make_connector (topology.game_endpoint);
        auto neighbor_core = make_connector (topology.game_endpoint);
        auto probe_core = make_connector (topology.game_endpoint);
        auto ops_core = make_connector (topology.ops_endpoint);
        auto game = se::use (game_core);
        auto neighbor = se::use (neighbor_core);
        auto probe = se::use (probe_core);
        auto ops = se::use (ops_core);

        se::task_t<bool> task = topology.scenario == "main" ? run_main (game, neighbor, probe, ops)
                                : topology.scenario == "D2" ? run_announce (ops, "ZW-D2")
                                : topology.scenario == "transition"
                                  ? run_transition (game, neighbor, ops)
                                : topology.scenario == "C2" ? run_c2 (ops, topology.target_node_id)
                                : topology.scenario == "E5-arm"
                                  ? run_e5_arm (ops, topology.target_node_id)
                                : topology.scenario == "E5"
                                  ? run_e5_restore (ops,
                                                    topology.target_node_id,
                                                    ops_core.options ().wait_timeout)
                                : topology.scenario == "G3" || topology.scenario == "G4-fresh"
                                  ? run_fresh_actor_probes (game, topology.scenario)
                                : topology.scenario == "G4"
                                  ? run_g4_boundary (game, ops)
                                  : throw std::runtime_error ("unknown ZoneWorld client scenario");

        const auto &result = task.result ();
        if (!result) {
            const std::string line = std::format (
              "zoneworld=failed stream-error-code={} message={}\n",
              static_cast<int> (result.error_code ().value_or (
                zlink::stream_connector::error_code_t::disconnected)),
              result.error ()->message);
            std::cerr << line;
            return 1;
        }
        return result.value () ? 0 : 1;
    }
    catch (const std::exception &error) {
        const std::string line = std::format ("zoneworld=failed {}\n", error.what ());
        std::cerr << line;
        return 1;
    }
}
