/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/mesh/mesh_node_host_service.hpp"
#include <condition_variable>
#include <mutex>

namespace zlink::framework::runtime
{
struct mesh_node_host_service_t::actor_destroy_callback_gate_t
{
    std::mutex mutex;
    std::condition_variable changed;
    bool stopping = false;
    std::size_t active = 0;

    bool try_enter ()
    {
        std::lock_guard lock (mutex);
        if (stopping)
            return false;
        ++active;
        return true;
    }

    void leave ()
    {
        std::lock_guard lock (mutex);
        --active;
        if (active == 0)
            changed.notify_all ();
    }

    void stop_and_wait () noexcept
    {
        std::unique_lock lock (mutex);
        stopping = true;
        changed.wait (lock, [this] { return active == 0; });
    }
};

} // namespace zlink::framework::runtime
