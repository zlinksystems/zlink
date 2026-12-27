/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "actor_maintenance_join_host_fixture.hpp"
#include "actor_maintenance_join_packets.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <gtest/gtest.h>
#include <zlink/framework.hpp>

#include <chrono>
#include <functional>
#include <memory>
#include <string_view>
#include <thread>

namespace zlink::framework::test::actor_maintenance_join
{
struct spot_context_test_access_t final : fw::spot_context_t
{
    using fw::spot_context_t::leave_actor_erased;
};

inline bool contract_wait_until (const std::function<bool ()> &predicate,
                                 std::chrono::milliseconds budget)
{
    const auto deadline = std::chrono::steady_clock::now () + budget;
    bool satisfied = predicate ();
    while (!satisfied && std::chrono::steady_clock::now () < deadline) {
        std::this_thread::sleep_for (std::chrono::milliseconds (2));
        satisfied = predicate ();
    }
    return satisfied;
}

inline std::shared_ptr<fw::detail::spot_node_builder_state_t> spot_state_of (host_t &host)
{
    const auto &registrations =
      fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ());
    EXPECT_FALSE (registrations.empty ());
    return registrations.empty () ? nullptr : registrations.front ()->spot_state;
}

inline void signal_spot_relocation_ready (host_t &host, std::string_view spot_id)
{
    auto services = host.app.advanced ().services ().build_provider ();
    auto client = host.app.advanced ().zlink ().route_client (
      services.get_required<fw::serializer_registry_t> ());
    ASSERT_TRUE (client.send_to_spot (fw::spot_id_t (spot_id), ready_t{}).async ().result ());
}
} // namespace zlink::framework::test::actor_maintenance_join
