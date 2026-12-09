#pragma once
#include "server/shared/config.hpp"
#include "server/shared/identity.hpp"
#include "server/shared/match_contracts.hpp"
#include <zlink/framework.hpp>
#include <iostream>

namespace MyGame
{
namespace fx = zlink::framework;
class Session final : public fx::packet_stream_session_t
{
    fx::actor_manager_t &actors_;

    static bool is_client_packet (const std::string &packet_name)
    {
        return packet_name == FindMatch::packet_name || packet_name == CancelMatch::packet_name
               || packet_name == JoinTableRequest::packet_name
               || packet_name == TableViewRequest::packet_name
               || packet_name == StartHandRequest::packet_name
               || packet_name == BetRequest::packet_name
               || packet_name == SessionInfoRequest::packet_name;
    }

  public:
    Session (fx::actor_manager_t &actors) : actors_ (actors) {}
    fx::task_t<void> on_connected (fx::stream_t &) override { co_return; }
    fx::task_t<void> on_disconnected (fx::stream_t &) override { co_return; }
    fx::task_t<void> on_error (fx::stream_t &, const fx::stream_error_t &error) override
    {
        throw std::runtime_error (std::string (error.message ()));
        co_return;
    }
    fx::task_t<void> on_packet (fx::stream_t &stream,
                                const fx::session_message_context_t &dispatch,
                                const zlink::framework::message_t &payload) override
    {
        if (!is_client_packet (dispatch.packet_name)) {
            const auto message = ActionRejected{Rules::packet_not_allowed, 0};
            co_await stream.write_packet (fx::message_t::from (message))
              .packet_name (ActionRejected::packet_name)
              .async ();
            co_return;
        }
        bool unavailable = false;
        std::string unavailable_message;
        try {
            auto bound = stream.actors ().bound ();
            if (bound.empty ()) {
                std::string player;
                if (dispatch.packet_name == JoinTableRequest::packet_name)
                    player = payload.decode<JoinTableRequest> ().playerId;
                else if (dispatch.packet_name == FindMatch::packet_name)
                    player = new_id ("player-");
                else
                    throw std::invalid_argument ("JoinTableRequest or FindMatch must be first");
                const auto ensured =
                  co_await actors_
                    .get_or_create (fx::actor_id_t (std::move (player)), Names::player)
                    .in_mesh (Names::mesh)
                    .async ();
                const auto ref = std::visit (
                  [] (const auto &result) -> fx::actor_ref_t {
                      if constexpr (requires { result.actor; })
                          return result.actor;
                      else
                          throw std::runtime_error ("Actor creation rejected");
                  },
                  ensured);
                co_await stream.actors ().bind_or_get (ref).async ();
                bound = stream.actors ().bound ();
            }
            if (bound.size () != 1)
                throw std::runtime_error ("Exactly one Actor must be bound");
            auto &actor = bound.front ();
            if (dispatch.packet_name == SessionInfoRequest::packet_name) {
                co_await actor.bound_session ()
                  .send (SessionInfo{stream.session_id (), std::string (actor.actor_id ()),
                                     actor.ref ().object_generation ()})
                  .async ();
                co_return;
            }
            co_await actor.relay (std::string (dispatch.packet_name), payload);
        }
        catch (const fx::framework_exception_t &error) {
            if (error.kind () != fx::framework_error_kind_t::unavailable)
                throw;
            unavailable = true;
            unavailable_message = error.what ();
        }
        if (unavailable) {
            std::cerr << "Player Actor is unavailable for " << dispatch.packet_name << ": "
                      << unavailable_message << std::endl;
            const auto rejection = ActionRejected{Rules::actor_unavailable, 0};
            auto response = fx::message_t::from (rejection);
            if (dispatch.can_reply)
                co_await stream.reply_packet (response)
                  .packet_name (ActionRejected::packet_name)
                  .async ();
            else
                co_await stream.write_packet (response)
                  .packet_name (ActionRejected::packet_name)
                  .async ();
        }
    }
};
}
