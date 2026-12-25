/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/execution/serial_execution_queue.hpp"
#include <functional>
#include <mutex>
#include <utility>

namespace zlink::framework::runtime
{
struct serial_execution_queue_test_access_t
{
    // Reaches the producer boundary of an Actor mailbox from a test thread.
    static std::mutex &producer_boundary (serial_execution_queue_t &queue) { return queue._mutex; }

    static void select_then (serial_execution_queue_t &queue, std::function<void ()> close)
    {
        auto selected = [&queue, close = std::move (close)] {
            serial_execution_queue_t::work_item_t item;
            {
                std::lock_guard lock (queue._mutex);
                item = std::move (*queue.take_next_locked ());
                ++queue._active;
                queue._active_lane = item.lane;
                queue._active_bytes = item.byte_cost;
            }
            close ();
            if (item.actor_mailbox)
                queue.execute_actor_head (std::move (item));
            else
                queue.execute_item (std::move (item));
        };
        if (queue.owns_shared_gate ())
            queue.notify_control ("selected-before-pause", std::move (selected));
        else
            selected ();
    }
};
} // namespace zlink::framework::runtime
