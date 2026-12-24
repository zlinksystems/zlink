/* SPDX-License-Identifier: Apache-2.0 */

#include "../Configuration/sample_names.hpp"
#include "../Configuration/sample_configuration.hpp"
#include "../Configuration/sample_readiness.hpp"
#include "../../Shared/Contracts/messages.hpp"

#include <zlink/framework.hpp>
#include <zlink/locations/redis.hpp>


#include <chrono>
#include <ctime>
#include <format>
#include <iostream>
#include <sstream>
#include <algorithm>
#include <map>
#include <optional>
#include <memory>
#include <mutex>
#include <string>
#include <syncstream>
#include <utility>
#include <vector>

namespace zlink::samples::gamequest
{

using namespace framework;

struct gameplay_fact_t
{
    std::string event_id;
    std::string player_id;
    std::string type;
    std::string value;
    int count = 0;
    long long occurred_at_unix_ms = 0;
};

gameplay_fact_t decode_gameplay (const gameplay_msg_t &message)
{
    const auto payload = gameplay_payload (message);
    return {.event_id = message.event_id,
            .player_id = message.player_id,
            .type = message.type,
            .value = payload.value ("value", std::string{}),
            .count = payload.value ("count", 0),
            .occurred_at_unix_ms = message.occurred_at_unix_ms};
}

/* 공통 sample spec §10: quest event stream이 진실의 원천(append-only)이고, projection은 그
 * stream을 fold해서 만든다. 같은 gameplay event가 다시 와도(재시도) event를 또 append하지
 * 않는다 — source event id로 판정한다. */
class quest_event_store_t
{
  public:
    struct evaluation_t
    {
        std::vector<quest_progress_t> projection;
        std::string completed_quest_id;
        std::string reconciled_quest_id;
        bool reward_granted = false;
    };

    evaluation_t apply (const gameplay_fact_t &event)
    {
        const std::lock_guard lock (_mutex);
        auto &stream = _streams[event.player_id];
        const auto already_applied = std::any_of (
          stream.begin (), stream.end (), [&] (const stored_quest_event_t &stored) {
              return stored.source_event_id && *stored.source_event_id == event.event_id;
          });
        if (already_applied) {
            /* reward 멱등: 이미 반영한 gameplay event는 stream을 늘리지 않고 현재 projection만
             * 돌려준다. */
            return {projection_unlocked (event.player_id), {}, {}, false};
        }

        // --8<-- [start:doc-gq-process]
        const auto rule = quest_rule_for (event);
        if (!rule) {
            return {projection_unlocked (event.player_id), {}, {}, false};
        }

        auto projection = replay_unlocked (event.player_id);
        const auto current = find_progress (projection, rule->quest_id);
        const auto previous_count = current ? current->current_count : 0;
        const auto previous_status = current ? current->status
                                             : std::string (quest_status_t::active);
        const auto reconciliation = event.type == "SnapshotKillCount";
        if (!reconciliation && previous_status == quest_status_t::reward_granted) {
            return {projection, {}, {}, false};
        }

        const auto next_count = reconciliation
                                  ? std::max (previous_count, event.count)
                                  : std::min (previous_count + rule->delta, rule->required_count);
        if (next_count == previous_count) {
            return {projection_unlocked (event.player_id), {}, {}, false};
        }
        append_unlocked (stream,
                         reconciliation ? stored_quest_event_t::reconciled
                                        : stored_quest_event_t::progressed,
                         event,
                         *rule,
                         next_count - previous_count,
                         next_count);
        // --8<-- [end:doc-gq-process]

        std::string completed_quest_id;
        bool reward_granted = false;
        if (next_count >= rule->required_count && previous_status == quest_status_t::active) {
            append_unlocked (stream, stored_quest_event_t::completed, event, *rule, 0, next_count);
            append_unlocked (
              stream, stored_quest_event_t::reward_granted, event, *rule, 0, next_count);
            completed_quest_id = rule->quest_id;
            reward_granted = true;
        }

        const std::string line = std::format (
          "gamequest-mission processed player={} quest={}\n", event.player_id, rule->quest_id);
        std::osyncstream (std::cout) << line << std::flush;
        auto updated = replay_unlocked (event.player_id);
        _projections[event.player_id] = updated;
        return {std::move (updated),
                completed_quest_id,
                reconciliation ? rule->quest_id : std::string{},
                reward_granted};
    }

    std::vector<quest_progress_t> projection (const std::string &player_id) const
    {
        const std::lock_guard lock (_mutex);
        return projection_unlocked (player_id);
    }

    void delete_projection (const std::string &player_id, const std::string &quest_id)
    {
        const std::lock_guard lock (_mutex);
        auto &projection = _projections[player_id];
        projection.erase (
          std::remove_if (projection.begin (),
                          projection.end (),
                          [&] (const auto &item) { return item.quest_id == quest_id; }),
          projection.end ());
    }

    std::vector<quest_progress_t> rebuild_projection (const std::string &player_id)
    {
        const std::lock_guard lock (_mutex);
        auto rebuilt = replay_unlocked (player_id);
        _projections[player_id] = rebuilt;
        return rebuilt;
    }

    int rehydrate_owner (const std::string &player_id)
    {
        const std::lock_guard lock (_mutex);
        _projections[player_id] = replay_unlocked (player_id);
        ++_rehydrate_count[player_id];
        return _rehydrate_count[player_id];
    }

    int rehydrate_count (const std::string &player_id) const
    {
        const std::lock_guard lock (_mutex);
        const auto found = _rehydrate_count.find (player_id);
        return found == _rehydrate_count.end () ? 0 : found->second;
    }

  private:
    struct quest_rule_t
    {
        std::string quest_id;
        int delta = 0;
        int required_count = 0;
    };

    static std::optional<quest_rule_t> quest_rule_for (const gameplay_fact_t &event)
    {
        if (event.type == "MonsterKilled" && event.value == "wolf") {
            return quest_rule_t{quest_ids_t::first_hunt, event.count, 3};
        }
        if (event.type == "SnapshotKillCount") {
            return quest_rule_t{quest_ids_t::first_hunt, event.count, 3};
        }
        if (event.type == "ItemCollected" && event.value == "healing-herb") {
            return quest_rule_t{quest_ids_t::herb_gathering, event.count, 5};
        }
        if (event.type == "AreaEntered" && event.value == "ruins") {
            return quest_rule_t{quest_ids_t::visit_ruins, 1, 1};
        }
        return std::nullopt;
    }

    static const quest_progress_t *find_progress (const std::vector<quest_progress_t> &projection,
                                                  const std::string &quest_id)
    {
        const auto found = std::find_if (
          projection.begin (), projection.end (), [&] (const quest_progress_t &item) {
              return item.quest_id == quest_id;
          });
        return found == projection.end () ? nullptr : &*found;
    }

    void append_unlocked (std::vector<stored_quest_event_t> &stream,
                          const char *type,
                          const gameplay_fact_t &source,
                          const quest_rule_t &rule,
                          int delta,
                          int current_count)
    {
        stored_quest_event_t stored;
        stored.event_id = source.event_id + ":" + type;
        stored.player_id = source.player_id;
        stored.quest_id = rule.quest_id;
        stored.type = type;
        stored.source_event_id = source.event_id;
        stored.payload = nlohmann::json{{"delta", delta},
                                        {"currentCount", current_count},
                                        {"requiredCount", rule.required_count}};
        stored.version = static_cast<long long> (stream.size ()) + 1;
        stored.created_at_unix_ms = source.occurred_at_unix_ms;
        stream.push_back (std::move (stored));
    }

    std::vector<quest_progress_t> replay_unlocked (const std::string &player_id) const
    {
        std::vector<quest_progress_t> projection;
        const auto stream = _streams.find (player_id);
        if (stream == _streams.end ()) {
            return projection;
        }
        for (const auto &stored : stream->second) {
            auto found = std::find_if (
              projection.begin (), projection.end (), [&] (const quest_progress_t &item) {
                  return item.quest_id == stored.quest_id;
              });
            if (found == projection.end ()) {
                quest_progress_t progress;
                progress.player_id = stored.player_id;
                progress.quest_id = stored.quest_id;
                progress.status = quest_status_t::active;
                projection.push_back (progress);
                found = std::prev (projection.end ());
            }
            if (stored.type == stored_quest_event_t::progressed
                || stored.type == stored_quest_event_t::reconciled) {
                found->current_count = stored.payload.value ("currentCount", 0);
                found->required_count = stored.payload.value ("requiredCount", 0);
            } else if (stored.type == stored_quest_event_t::completed) {
                found->status = quest_status_t::completed;
            } else if (stored.type == stored_quest_event_t::reward_granted) {
                found->status = quest_status_t::reward_granted;
            }
            found->last_source_event_id = stored.source_event_id;
            found->version = stored.version;
            found->updated_at_unix_ms = stored.created_at_unix_ms;
        }
        return projection;
    }

    std::vector<quest_progress_t> projection_unlocked (const std::string &player_id) const
    {
        const auto found = _projections.find (player_id);
        return found == _projections.end () ? std::vector<quest_progress_t>{} : found->second;
    }

    mutable std::mutex _mutex;
    std::map<std::string, std::vector<stored_quest_event_t>> _streams;
    std::map<std::string, std::vector<quest_progress_t>> _projections;
    std::map<std::string, int> _rehydrate_count;
};

class player_quest_spot_t : public instance_spot_t
{
  public:
    player_quest_spot_t (instance_spot_context_t context,
                         quest_event_store_t &store,
                         actor_directory_t &directory,
                         actor_client_t &actors,
                         sample_topology_t &topology) :
        _store (store),
        _directory (directory),
        _actors (actors),
        _topology (topology),
        _context (std::move (context))
    {
    }

    instance_spot_context_t &context () noexcept override { return _context; }
    const instance_spot_context_t &context () const noexcept override { return _context; }

    // --8<-- [start:doc-gq-apply-handler]
    void configure () override
    {
        _context.handlers ()
          .add_handler<&player_quest_spot_t::apply> (gameplay_msg_t::packet_name)
          .add_handler<&player_quest_spot_t::sync> (sync_quest_progress_owner_req_t::packet_name)
          .add_handler<&player_quest_spot_t::get> (get_quest_progress_req_t::packet_name)
          .add_handler<&player_quest_spot_t::admin> (projection_admin_req_t::packet_name)
          .add_handler<&player_quest_spot_t::close> (close_player_quest_msg_t::packet_name);
    }
    // --8<-- [end:doc-gq-apply-handler]

    // --8<-- [start:doc-gq-spot-init]
    task_t<void> on_initialize () override
    {
        const auto spot_id = _context.spot_id ();
        constexpr std::string_view prefix = "player:";
        _player_id = spot_id.starts_with (prefix) ? spot_id.substr (prefix.size ()) : spot_id;
        const auto generation = _store.rehydrate_owner (_player_id);
        const auto projection = _store.projection (_player_id);
        const std::string owner_ready_line = std::format (
          "gamequest-owner ready player={} node={}\n", _player_id, _topology.mission_name);
        std::osyncstream (std::cout) << owner_ready_line << std::flush;
        if (!projection.empty ()) {
            const std::string replayed_line = std::format (
              "gamequest-mission replayed player={} generation={} objectGeneration={}\n",
              _player_id,
              generation,
              _context.object_generation ());
            std::osyncstream (std::cout) << replayed_line << std::flush;
        }
        co_return;
    }
    // --8<-- [end:doc-gq-spot-init]

    task_t<void> on_closing (const spot_closing_context_t &, std::stop_token) override
    {
        const std::string line = std::format (
          "gamequest-owner closing-entered player={} objectGeneration={}\n",
          _player_id,
          _context.object_generation ());
        std::osyncstream (std::cout) << line << std::flush;
        co_return;
    }

    /* 공통 sample spec §11.2: gameplay event는 응답 없는 one-way다. 진행 notify는 player의 현재
     * session binding이 가리키는 노드의 entry spot으로 route한다 — binding이 없으면 생략(§12). */
    task_t<void> apply (const gameplay_msg_t &message)
    {
        auto result = _store.apply (decode_gameplay (message));
        // --8<-- [start:doc-gq-notify-actor]
        auto actor = co_await _directory.find (message.player_id);
        if (!actor) {
            const std::string line = std::format ("gamequest mission kept projection while the "
                                                  "player has no session binding. player={}\n",
                                                  message.player_id);
            std::cerr << line;
            co_return;
        }
        co_await _actors
          .send (actor->actor_id (),
                 notify_quest_progress_msg_t{
                   message.player_id, result.projection, result.completed_quest_id})
          .async ();
        // --8<-- [end:doc-gq-notify-actor]
        const std::string line = std::format ("gamequest mission notified player={} completed={}\n",
                                              message.player_id,
                                              result.completed_quest_id);
        std::cerr << line;
        co_return;
    }

    // --8<-- [start:doc-gq-sync]
    sync_quest_progress_res_t sync (const sync_quest_progress_owner_req_t &request)
    {
        if (request.snapshot_kill_count > 0) {
            const gameplay_msg_t snapshot{request.player_id + "-snapshot-"
                                            + std::to_string (request.snapshot_kill_count),
                                          request.player_id,
                                          "SnapshotKillCount",
                                          gameplay_payload ("kills", request.snapshot_kill_count),
                                          static_cast<long long> (std::time (nullptr)) * 1000LL};
            auto result = _store.apply (decode_gameplay (snapshot));
            if (!result.reconciled_quest_id.empty ()) {
                const std::string line = std::format (
                  "gamequest-mission reconciled player={} quest={}\n",
                  request.player_id,
                  result.reconciled_quest_id);
                std::osyncstream (std::cout) << line << std::flush;
            }
            return {std::move (result.projection)};
        }
        return {_store.projection (request.player_id)};
    }
    // --8<-- [end:doc-gq-sync]

    get_quest_progress_res_t get (const get_quest_progress_req_t &request)
    {
        return {_store.projection (request.player_id)};
    }

    // --8<-- [start:doc-gq-close-handler]
    task_t<void> close (const close_player_quest_msg_t &)
    {
        (void) _context.close ();
        co_return;
    }
    // --8<-- [end:doc-gq-close-handler]

    task_t<projection_admin_res_t> admin (const projection_admin_req_t &request)
    {
        if (request.operation == "delete") {
            _store.delete_projection (request.player_id, request.quest_id);
            co_return projection_admin_res_t{true, _store.projection (request.player_id)};
        }
        if (request.operation == "rebuild") {
            co_return projection_admin_res_t{true, _store.rebuild_projection (request.player_id)};
        }
        if (request.operation == "deactivate") {
            const auto projection = _store.projection (request.player_id);
            (void) _context.close ();
            co_return projection_admin_res_t{true, projection};
        }
        co_return projection_admin_res_t{false, _store.projection (request.player_id)};
    }

  private:
    quest_event_store_t &_store;
    actor_directory_t &_directory;
    actor_client_t &_actors;
    sample_topology_t &_topology;
    std::string _player_id;
    instance_spot_context_t _context;
};

} // namespace zlink::samples::gamequest

int main (int argc, char **argv)
{
    using namespace zlink::framework;
    using namespace zlink::samples::gamequest;

    // The runner reads this output while the server runs, and Windows has no stdbuf.
    std::cout << std::unitbuf;

    auto app = app_t::create ();
    const auto configuration = load_sample_configuration (app, argc, argv);
    const auto &topology = configuration.topology;
    app.logging ().use_file (configuration.flow_log_path ());
    auto &options = app.add_zlink_framework ();
    options.configure_dispatch ().message_flow (message_flow_log_mode_t::normal);
    options.services ().add_singleton<quest_event_store_t> ();
    options.services ().add_singleton<sample_topology_t> (
      std::make_unique<sample_topology_t> (topology));
    options.add_location_store<redis::redis_location_store_t> ()
      .set_connection_string (topology.redis_endpoint)
      .set_key_prefix (topology.redis_key_prefix);
    options.add_relocation_store<redis::redis_relocation_store_t> ()
      .set_connection_string (topology.redis_endpoint)
      .set_key_prefix (topology.redis_key_prefix + "relocation:");
    /* QuestMission은 PlayerQuestSpot factory를 제공하는 Object Server다. API와
         * 같은 RouteMesh를 사용하므로 별도 spot router와 ChannelName을 만들지 않는다. */
    // --8<-- [start:doc-gq-mission-register]
    auto gamequest = options.add_route_mesh ("gamequest");
    gamequest
      .set_routing_id (zlink::routing_id_t::from (topology.mission_name == "mission-b"
                                                    ? sample_names_t::mission_b_rid
                                                    : sample_names_t::mission_a_rid))
      .listen (topology.selected_mission_spot_route_endpoint ());
    /* GameApi owns the outbound peer connections for this RouteMesh. A
         * RouteMesh connection carries traffic in both directions, so the
         * owner spot can send notifications over the accepted API link
         * without creating a duplicate admission path here. */
    gamequest.objects ()
      .server ()
      .add_instance_spot_factory<player_quest_spot_t,
                                 quest_event_store_t,
                                 actor_directory_t,
                                 actor_client_t,
                                 sample_topology_t> (sample_names_t::player_quest_spot)
      .recreate_on_relocation ();
    // --8<-- [end:doc-gq-mission-register]
    app.add_hosted_service (
      std::make_unique<sample_readiness_service_t> ("instance-factory", topology.mission_name));
    return app.run (argc, argv);
}
