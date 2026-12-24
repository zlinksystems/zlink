/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime_failure_fixture.hpp"
#include "telemetry_observation.hpp"

#include <algorithm>
#include <cstddef>
#include <memory>
#include <utility>
#include <vector>

namespace zlink::framework::test
{
inline std::shared_ptr<detail::mesh_node_builder_state_t> make_wire_test_node (const char *rid,
                                                                               object_role_t role)
{
    auto state = runtime_failure_fixture<detail::mesh_node_builder_state_t> ("mesh");
    state->core_context = std::make_shared<zlink::context_t> ();
    state->routing_id = zlink::routing_id_t::from (rid);
    state->listen_endpoint = "tcp://127.0.0.1:0";
    state->listen_port.reset ();
    state->object_role = role;
    state->channels.emplace ("work", detail::mesh_channel_registration_t{100, {}, true, true});
    return state;
}

inline auto observe_bound_session_push (detail::actor_gateway_runtime_t &gateway)
{
    auto observations = std::make_shared<telemetry_observations_t<message_flow_event_t>> ();
    dispatch_options_t dispatch;
    dispatch.message_flow (message_flow_log_mode_t::detailed);
    detail::dispatch_options_access_t::set_observer_for_tests (
      dispatch, [observations] (const auto &event) { observations->record (event); });
    gateway.set_dispatch (std::move (dispatch));
    return observations;
}

inline std::size_t count_dropped_pushes (const std::vector<message_flow_event_t> &events)
{
    return std::count_if (events.begin (), events.end (), [] (const auto &event) {
        return event.outcome == message_flow_outcome_t::dropped;
    });
}
} // namespace zlink::framework::test
