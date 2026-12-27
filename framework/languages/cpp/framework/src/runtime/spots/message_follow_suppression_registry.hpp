/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"

#include <map>
#include <string>
#include <tuple>
#include <variant>
#include <vector>

namespace zlink::framework::detail
{

struct message_follow_suppression_key_t
{
    runtime::protocol::message_follow_route_t source;
    runtime::protocol::message_follow_route_t target;

    friend bool operator== (const message_follow_suppression_key_t &,
                            const message_follow_suppression_key_t &) = default;

    bool operator< (const message_follow_suppression_key_t &other) const noexcept
    {
        const auto left_source = route_key (source);
        const auto right_source = route_key (other.source);
        if (left_source != right_source)
            return left_source < right_source;
        return route_key (target) < route_key (other.target);
    }

  private:
    static std::tuple<std::size_t,
                      const std::string &,
                      std::uint64_t,
                      const std::vector<std::uint8_t> &,
                      std::uint64_t,
                      std::uint64_t,
                      std::uint64_t>
    route_key (const runtime::protocol::message_follow_route_t &route) noexcept
    {
        if (const auto *actor = std::get_if<runtime::protocol::actor_route_fence_t> (&route)) {
            return {std::size_t{0},
                    actor->actor_id,
                    actor->object_generation,
                    actor->target_node_routing_id,
                    actor->target_node_generation,
                    actor->authority_owner_generation,
                    actor->owner_lease_generation};
        }
        const auto &spot = std::get<runtime::protocol::spot_route_fence_t> (route);
        return {std::size_t{1},
                spot.spot_id,
                spot.object_generation,
                spot.target_node_routing_id,
                spot.target_node_generation,
                spot.authority_owner_generation,
                spot.owner_lease_generation};
    }
};

// Owns only Message Follow notification suppression. Route lookup, payload
// lifetime, reply routing, and completion remain with their existing owners.
class message_follow_suppression_registry_t
{
  public:
    void retain (message_follow_suppression_key_t key)
    {
        _states.try_emplace (std::move (key), state_t::idle);
    }

    bool try_begin (const message_follow_suppression_key_t &key)
    {
        const auto found = _states.find (key);
        if (found == _states.end () || found->second != state_t::idle)
            return false;
        found->second = state_t::in_flight;
        return true;
    }

    bool mark_sent (const message_follow_suppression_key_t &key)
    {
        const auto found = _states.find (key);
        if (found == _states.end () || found->second != state_t::in_flight)
            return false;
        found->second = state_t::sent_until_expiry;
        return true;
    }

    bool abort (const message_follow_suppression_key_t &key)
    {
        const auto found = _states.find (key);
        if (found == _states.end () || found->second != state_t::in_flight)
            return false;
        found->second = state_t::idle;
        return true;
    }

    void erase (const message_follow_suppression_key_t &key) noexcept { _states.erase (key); }

    std::size_t size () const noexcept { return _states.size (); }

  private:
    enum class state_t
    {
        idle,
        in_flight,
        sent_until_expiry
    };

    std::map<message_follow_suppression_key_t, state_t> _states;
};

} // namespace zlink::framework::detail
