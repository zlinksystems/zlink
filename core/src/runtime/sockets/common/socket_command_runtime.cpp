/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "sockets/common/socket_runtime.hpp"

#include "utils/config.hpp"

bool zlink::socket_command_runtime_t::should_skip_throttled_command_poll (uint64_t tsc_)
{
    if (!tsc_)
        return false;

    if (tsc_ >= last_command_tsc && tsc_ - last_command_tsc <= max_command_delay)
        return true;

    last_command_tsc = tsc_;
    return false;
}

void zlink::socket_command_runtime_t::reset_recv_ticks ()
{
    recv_ticks.store (0, std::memory_order_relaxed);
}

bool zlink::socket_command_runtime_t::should_block_on_recv () const
{
    return recv_ticks.load (std::memory_order_relaxed) != 0;
}
