/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/fanout/fanout_location_runtime.hpp"

namespace zlink::framework::runtime::fanout
{
struct fanout_location_runtime_test_access_t
{
    static state_lane_t &lane (fanout_location_runtime_t &runtime) { return runtime._lane; }
    static void pump (fanout_location_runtime_t &runtime) { runtime.pump (); }
    static void pump_at (fanout_location_runtime_t &runtime,
                         std::chrono::steady_clock::time_point now)
    {
        runtime.pump (false, now);
    }
    static void start_subscriber (fanout_location_runtime_t &runtime,
                                  const channel_snapshot_t &channel)
    {
        runtime.start_subscriber (channel);
    }
    static std::shared_ptr<raw_fanout_subscriber_t> subscriber (fanout_location_runtime_t &runtime,
                                                                const std::string &channel_name)
    {
        const auto resources =
          std::atomic_load_explicit (&runtime._resources, std::memory_order_acquire);
        for (const auto &subscriber : resources->subscribers) {
            if (subscriber.channel_name == channel_name)
                return subscriber.owner;
        }
        return nullptr;
    }
    static void run (fanout_location_runtime_t &runtime) { runtime.run (); }
    static void request_stop (fanout_location_runtime_t &runtime) { runtime.request_stop (); }
    static bool stop_requested (const fanout_location_runtime_t &runtime)
    {
        return runtime._stop.stop_requested ();
    }
};
} // namespace zlink::framework::runtime::fanout
