/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <optional>

namespace zlink::framework::runtime
{

// Call this immediately before closing a listener socket. Core sends the output it has already
// accepted until the shutdown deadline and discards the rest (03-client-server-channel.ko.md §6).
template <typename SocketT>
void apply_shutdown_linger (SocketT &socket,
                            std::optional<std::chrono::steady_clock::time_point> deadline)
{
    std::chrono::milliseconds linger{0};
    if (const auto now = std::chrono::steady_clock::now (); deadline && *deadline > now) {
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (*deadline - now);
        linger = std::chrono::milliseconds (
          std::min<std::int64_t> (remaining.count (), std::numeric_limits<int>::max ()));
    }
    socket.options ().linger (linger);
}

} // namespace zlink::framework::runtime
