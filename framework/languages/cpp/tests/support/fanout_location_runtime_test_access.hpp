/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/fanout/fanout_location_runtime.hpp"

namespace zlink::framework::runtime::fanout
{
struct fanout_location_runtime_test_access_t
{
    static state_lane_t &lane (fanout_location_runtime_t &runtime) { return runtime._lane; }
    static void pump (fanout_location_runtime_t &runtime) { runtime.pump (); }
    static void run (fanout_location_runtime_t &runtime) { runtime.run (); }
    static void request_stop (fanout_location_runtime_t &runtime) { runtime.request_stop (); }
    static bool stop_requested (const fanout_location_runtime_t &runtime)
    {
        return runtime._stop.stop_requested ();
    }
};
} // namespace zlink::framework::runtime::fanout
