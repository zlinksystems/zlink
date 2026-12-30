/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/mesh/route_mesh_runtime_service.hpp"
#include <memory>
#include <string>
#include <utility>

namespace zlink::framework::runtime
{
struct route_mesh_runtime_service_test_access_t
{
    // query_projection and complete_query are the two steps of one status query,
    // so a test can order two queries between them.
    static route_mesh_snapshot_projection_t
    query_projection (const route_mesh_runtime_service_t &runtime, const std::string &mesh_name)
    {
        return runtime.query_projection (mesh_name);
    }

    static std::shared_ptr<const mesh_node_snapshot_t>
    complete_query (const route_mesh_runtime_service_t &runtime,
                    const std::string &mesh_name,
                    route_mesh_snapshot_projection_t projection)
    {
        return runtime.complete_query (mesh_name, std::move (projection));
    }

    template <typename Inspect>
    static void inspect_projection (const route_mesh_runtime_service_t &runtime,
                                    const std::string &mesh_name,
                                    Inspect inspect)
    {
        inspect (runtime.query_projection (mesh_name).value ());
    }

    template <typename Now, typename Refresh, typename Wait>
    static void pump_management (Now now, Refresh refresh, Wait wait)
    {
        route_mesh_runtime_service_t::pump_management (std::move (now), std::move (refresh),
                                                       std::move (wait));
    }

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    static void poll_descriptors (route_mesh_runtime_service_t &runtime,
                                  const std::string &name,
                                  std::chrono::steady_clock::time_point at)
    {
        runtime.test_poll_descriptors (name, at);
    }

    static std::shared_ptr<detail::mesh_node_runtime_t>
    node (const route_mesh_runtime_service_t &runtime, const std::string &mesh_name)
    {
        return runtime.test_node (mesh_name);
    }
#endif
};
} // namespace zlink::framework::runtime
