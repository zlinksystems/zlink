/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/mesh/route_mesh_runtime_service.hpp"
#include <zlink/framework.hpp>

namespace zlink::framework::test
{
// The snapshot service scans descriptors every 100 ms independently of the
// Location polling interval. Join that reader before testing a deadline with
// no incidental Store handoff. The mesh transport and Store remain live.
inline void stop_mesh_observation (app_t &app)
{
    auto services = app.advanced ().services ().build_provider ();
    auto &mesh = services.get_required<route_mesh_runtime_t> ();
    dynamic_cast<runtime::route_mesh_runtime_service_t &> (mesh).stop ();
}
} // namespace zlink::framework::test
