/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include "../../Actors/player_actor.hpp"
#include "../../protobuf_messages.hpp"
#include "../../../../../Configuration/sample_names.hpp"
#include "../../../../Domain/Bingo/bingo_room_game.hpp"

#include <zlink/framework.hpp>

#include <chrono>
#include <iostream>
#include <map>
#include <optional>
#include <stdexcept>
#include <syncstream>
#include <system_error>
#include <string_view>
#include <vector>

namespace zlink::samples::bingo
{

using namespace framework;
using framework::actor_ref_t;
using framework::message_t;

class bingo_room_spot_t;

struct bingo_room_relocation_state_t
{
    bingo_room_state_t game;
    bool is_observer = false;
    std::string observed_room_id;
    bool cleanup_started = false;
};

inline void to_json (nlohmann::json &json, const bingo_room_relocation_state_t &value)
{
    pb::BingoRoomState game_message;
    write_message (value.game, game_message);
    const auto game_bytes = game_message.SerializeAsString ();
    json = {{"game", std::vector<std::uint8_t> (game_bytes.begin (), game_bytes.end ())},
            {"isObserver", value.is_observer},
            {"observedRoomId", value.observed_room_id},
            {"cleanupStarted", value.cleanup_started}};
}

inline void from_json (const nlohmann::json &json, bingo_room_relocation_state_t &value)
{
    const auto game_bytes = json.value ("game", std::vector<std::uint8_t>{});
    pb::BingoRoomState game_message;
    if (!game_message.ParseFromArray (game_bytes.data (), static_cast<int> (game_bytes.size ()))) {
        throw std::runtime_error ("bingo relocation game state is invalid");
    }
    value.game = read_message (game_message);
    value.is_observer = json.value ("isObserver", false);
    value.observed_room_id = json.value ("observedRoomId", std::string{});
    value.cleanup_started = json.value ("cleanupStarted", false);
}

class bingo_room_draw_timer_handler_t
{
  public:
    task_t<void> handle (bingo_room_spot_t &spot, const timer_tick_t &tick) const;
};

class bingo_room_close_timer_handler_t
{
  public:
    task_t<void> handle (bingo_room_spot_t &spot, const timer_tick_t &tick) const;
};

class bingo_room_spot_t : public spot_t<player_actor_t>
{
  public:
    bingo_room_spot_t () = default;

    explicit bingo_room_spot_t (std::string room_id) : _game (std::move (room_id)) {}

    explicit bingo_room_spot_t (spot_context_t context) : _context (std::move (context)) {}

    spot_context_t &context () noexcept override { return *_context; }
    const spot_context_t &context () const noexcept override { return *_context; }

    bool try_request_close ()
    {
        if (_close_requested)
            return false;
        _close_requested = true;
        return true;
    }

    void configure () override
    {
        _context->handlers ().add_handler<&bingo_room_spot_t::observation> ();
        _context->handlers ().add_actor_request<&bingo_room_spot_t::submit_card> ();
        _context->handlers ().add_actor_request<&bingo_room_spot_t::observe_events> ();
        _context->handlers ().add_actor_request<&bingo_room_spot_t::stop_observing_events> ();
        _context->handlers ().add_subscribe<&bingo_room_spot_t::on_reward_acquired> (
          sample_names_t::room_spot_mesh, sample_names_t::reward_topic);
    }

    get_bingo_observation_res_t observation (const get_bingo_observation_req_t &) const
    {
        if (_is_observer)
            throw std::runtime_error ("Observer room does not own game state.");
        const auto &state = _game.snapshot ();
        get_bingo_observation_res_t response;
        write_message (state, *response.mutable_state ());
        if (auto reward = reward_for (state))
            *response.mutable_reward () = std::move (*reward);
        return response;
    }

    task_t<spot_create_response_t> on_create (const message_t &request) override
    {
        if (!request.empty ()) {
            const auto create = request.decode<bingo_room_create_req_t> ();
            const auto &settings = create.settings ();
            _is_observer = settings.purpose () == "Observer";
            _observed_room_id = settings.has_observed_room_id () ? settings.observed_room_id ()
                                                                 : "";
        }
        const auto spot_id = _context->spot_id ();
        if (!_is_observer && !std::string_view (spot_id).starts_with ("observe:"))
            _game.set_room_id_if_empty (std::string (spot_id));
        co_return spot_create_response_t::accept ();
    }

    task_t<void> on_initialize () override
    {
        using namespace std::chrono_literals;
        _draw_timer = _context->add_timer<bingo_room_draw_timer_handler_t> ("bingo-draw", 200ms);
        co_return;
    }

    task_t<void> on_closing (const spot_closing_context_t &, std::stop_token) override
    {
        co_await _draw_timer.cancel ();
        if (_close_timer)
            co_await _close_timer->cancel ();
        co_return;
    }

    task_t<void>
    on_relocation_ready_completed (const spot_relocation_ready_completion_t &completion) override
    {
        std::osyncstream (std::cout)
          << "bingo room relocation-ready completed room=" << _context->spot_id () << " outcome="
          << (completion.outcome == spot_relocation_ready_outcome_t::relocated ? "relocated"
                                                                               : "continued")
          << '\n';
        co_return;
    }

    task_t<spot_actor_join_result_t> on_actor_join (std::string_view actor_id,
                                                    const message_t &request_message) override
    {
        auto request = request_message.decode<bingo_room_join_req_t> ();
        const auto joined_actor_id = actor_id.empty () ? request.actor_id ()
                                                       : std::string (actor_id);
        if (request.observe_only ()) {
            if (!_is_observer || request.room_id () != _observed_room_id) {
                throw std::runtime_error ("observe-only actor can join only its observer room");
            }
            _pending_joins[joined_actor_id] = request;
            bingo_room_join_res_t response;
            response.mutable_state ()->set_room_id (request.room_id ());
            response.mutable_state ()->set_status (bingo_room_status_t::running);
            co_return spot_actor_join_result_t::accept (std::move (response));
        }
        if (_is_observer) {
            throw std::runtime_error ("player actor cannot join an observer room");
        }
        auto projected = _game;
        projected.set_room_id_if_empty (request.room_id ());
        projected.join (joined_actor_id, request.display_name ());
        _pending_joins[joined_actor_id] = request;
        bingo_room_join_res_t response;
        write_message (projected.snapshot (), *response.mutable_state ());
        co_return spot_actor_join_result_t::accept (std::move (response));
    }

    observe_bingo_events_res_t observe_events (const player_actor_t &actor,
                                               const message_context_t &context,
                                               const observe_bingo_events_req_t &request);

    task_t<stop_observing_bingo_events_res_t>
    stop_observing_events (const player_actor_t &actor,
                           const message_context_t &context,
                           const stop_observing_bingo_events_req_t &request);

    task_t<submit_bingo_card_res_t> submit_card (const player_actor_t &actor,
                                                 const message_context_t &context,
                                                 const submit_bingo_card_req_t &request);

    task_t<void> on_actor_joined (player_actor_t &actor) override
    {
        const auto pending = _pending_joins.find (actor.actor_id);
        if (pending == _pending_joins.end ()) {
            throw std::runtime_error ("accepted bingo actor admission is missing");
        }
        const auto request = pending->second;
        _game.set_room_id_if_empty (request.room_id ());
        if (request.observe_only ()) {
            _pending_joins.erase (pending);
            observers[actor.actor_id] = &actor;
            _announced_reward_draw_seq.reset ();
            // Observation receives results only while the game room is alive.
            get_bingo_observation_res_t snapshot;
            try {
                snapshot = co_await _context
                             ->request_to_spot (spot_id_t (request.room_id ()),
                                                get_bingo_observation_req_t{})
                             .async<get_bingo_observation_res_t> ();
            }
            catch (const framework_exception_t &error) {
                if (error.kind () == framework_error_kind_t::not_found)
                    co_return;
                throw;
            }
            bingo_observation_state_notify_t notification;
            *notification.mutable_state () = snapshot.state ();
            actor.push (notification);
            if (snapshot.state ().status () != bingo_room_status_t::finished
                && snapshot.has_reward ())
                co_await on_reward_acquired (snapshot.reward ());
            else
                _context->relocation_ready ().defer ();
        } else {
            // --8<-- [start:doc-bingo-room-join]
            get_player_record_res_t record;
            try {
                get_player_record_req_t get_record;
                get_record.set_actor_id (actor.actor_id);
                record = co_await _context->outbound ()
                           .request (sample_names_t::api_channel, std::move (get_record))
                           .yield<get_player_record_res_t> ();
            }
            catch (...) {
                _pending_joins.erase (actor.actor_id);
                throw;
            }
            const auto resumed = _pending_joins.find (actor.actor_id);
            if (resumed == _pending_joins.end () || resumed->second.room_id () != request.room_id ()
                || !_game.can_accept_player ()) {
                _pending_joins.erase (actor.actor_id);
                co_await _context->leave_actor (actor);
                co_return;
            }
            // --8<-- [end:doc-bingo-room-join]
            _pending_joins.erase (resumed);
            const auto display_name = actor.display_name.empty () ? request.display_name ()
                                                                  : actor.display_name;
            actors[actor.actor_id] = &actor;
            const auto joined = _game.join (
              actor.actor_id, display_name, record.wins (), record.losses ());
            co_await send_player_joined_to_players (make_message (joined.player_joined),
                                                    actor.actor_id);
            if (joined.game_started) {
                const auto started = make_game_started_message (joined.player_joined.state);
                send_to_players (started, actor.actor_id);
                actor.push (started);
            }
            std::osyncstream (std::cout)
              << "bingo-record fetched actor=" << record.actor_id () << " wins=" << record.wins ()
              << " losses=" << record.losses () << std::endl;
        }
        co_return;
    }

    task_t<void> on_leave_actor (player_actor_t &actor) override
    {
        const auto player = actors.find (actor.actor_id);
        if (player != actors.end ()) {
            const auto final_state = _game.snapshot ();
            const auto won = std::find (final_state.winners.begin (),
                                        final_state.winners.end (),
                                        actor.actor_id)
                             != final_state.winners.end ();
            report_bingo_result_req_t report;
            report.set_room_id (final_state.room_id);
            report.set_actor_id (actor.actor_id);
            report.set_won (won);
            report.set_final_draw_seq (final_state.draw_seq);
            auto report_pending = _context->outbound ()
                                    .request (sample_names_t::api_channel, std::move (report))
                                    .yield<report_bingo_result_res_t> ();
            const auto record = co_await report_pending;
            std::osyncstream (std::cout)
              << "bingo-record reported actor=" << record.actor_id () << " wins=" << record.wins ()
              << " losses=" << record.losses () << std::endl;
        }
        actors.erase (actor.actor_id);
        observers.erase (actor.actor_id);
        // Membership is tracked above; the game snapshot retains the round's players.
        std::osyncstream (std::cout)
          << "bingo-lifecycle room-leave actor=" << actor.actor_id << std::endl;
        if (actors.empty () && observers.empty () && !_close_timer) {
            _close_timer = _context->add_timer<bingo_room_close_timer_handler_t> (
              "bingo-room-close", std::chrono::milliseconds (1));
        }
        co_return;
    }

    task_t<void> on_disconnect_actor (const player_actor_t &actor)
    {
        actor.mark_disconnected ();
        co_return;
    }

    const bingo_room_state_t &snapshot () const noexcept { return _game.snapshot (); }

    bingo_room_relocation_state_t relocation_state () const
    {
        return {_game.snapshot (), _is_observer, _observed_room_id, cleanup_started};
    }

    void restore_relocation_state (bingo_room_relocation_state_t state)
    {
        _game.restore (std::move (state.game));
        _is_observer = state.is_observer;
        _observed_room_id = std::move (state.observed_room_id);
        cleanup_started = state.cleanup_started;
    }

  private:
    friend class bingo_room_draw_timer_handler_t;

    task_t<void> handle_draw_tick (const timer_tick_t &);

    static std::optional<bingo_reward_acquired_event_t> reward_for (const bingo_room_state_t &state)
    {
        if (state.status != bingo_room_status_t::finished || state.winners.empty ())
            return std::nullopt;
        bingo_reward_acquired_event_t reward;
        reward.set_room_id (state.room_id);
        reward.set_actor_id (state.winners.front ());
        reward.set_draw_seq (state.draw_seq);
        reward.set_item_id (bingo_reward_items_t::golden_dauber_id);
        reward.set_item_name (bingo_reward_items_t::golden_dauber_name);
        reward.set_rarity (bingo_reward_items_t::legendary_rarity);
        return reward;
    }

    void publish_reward (const bingo_number_drawn_t &drawn)
    {
        const auto reward = reward_for (drawn.state);
        if (!reward)
            return;
        // --8<-- [start:doc-bingo-reward-publish]
        _context->publish (sample_names_t::room_spot_mesh, sample_names_t::reward_topic, *reward)
          .async ();
        // --8<-- [end:doc-bingo-reward-publish]
    }

    template <typename TNotify>
    void send_to_players (const TNotify &notify, const std::string &excluded_actor_id = {})
    {
        for (auto &[actor_id, actor] : actors) {
            if (!excluded_actor_id.empty () && actor_id == excluded_actor_id) {
                continue;
            }
            actor->push (notify);
        }
    }

    template <typename TNotify>
    task_t<void> send_player_joined_to_players (TNotify notify,
                                                const std::string &excluded_actor_id)
    {
        for (auto &[actor_id, actor] : actors) {
            if (actor_id == excluded_actor_id)
                continue;
            try {
                co_await actor->push_async (notify);
            }
            catch (const framework_exception_t &error) {
                std::cerr << "bingo-player-joined-notify-failed room=" << _context->spot_id ()
                          << " recipient=" << actor_id << " error=" << error.what () << '\n';
            }
            catch (const std::system_error &error) {
                std::cerr << "bingo-player-joined-notify-failed room=" << _context->spot_id ()
                          << " recipient=" << actor_id << " error=" << error.what () << '\n';
            }
        }
        co_return;
    }

    task_t<void> on_reward_acquired (const bingo_reward_acquired_event_t &event);

    // --8<-- [start:doc-bingo-room-cleanup]
    task_t<void> leave_finished_actors ()
    {
        if (cleanup_started || snapshot ().winners.empty ()) {
            co_return;
        }
        cleanup_started = true;
        std::vector<player_actor_t *> leaving;
        for (auto &[_, actor] : actors) {
            leaving.push_back (actor);
        }
        for (auto *actor : leaving) {
            actor->mark_for_destroy_after_room_leave ();
            co_await _context->leave_actor (*actor);
        }
        co_return;
    }
    // --8<-- [end:doc-bingo-room-cleanup]

    std::optional<spot_context_t> _context;
    bingo_room_game_t _game;
    std::map<std::string, player_actor_t *> actors;
    std::map<std::string, player_actor_t *> observers;
    std::map<std::string, bingo_room_join_req_t> _pending_joins;
    std::optional<int> _announced_reward_draw_seq;
    bool _is_observer = false;
    std::string _observed_room_id;
    bool cleanup_started = false;
    framework::timer_t _draw_timer;
    std::optional<framework::timer_t> _close_timer;
    bool _close_requested = false;
};

} // namespace zlink::samples::bingo

#include "Handlers/bingo_reward_acquired_event_handler.hpp"
#include "Handlers/bingo_room_draw_timer_handler.hpp"
#include "Handlers/bingo_room_close_timer_handler.hpp"
#include "Handlers/observe_bingo_events_handler.hpp"
#include "Handlers/stop_observing_bingo_events_handler.hpp"
#include "Handlers/submit_bingo_card_handler.hpp"
