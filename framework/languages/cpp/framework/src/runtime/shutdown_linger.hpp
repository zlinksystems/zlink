/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <algorithm>
#include <chrono>
#include <limits>
#include <optional>

namespace zlink::framework::runtime
{

// Call this immediately before closing a listener or RouteMesh ROUTER socket. Core sends the
// output it has already accepted until the shutdown deadline, but no longer than the limit, and
// discards the rest. Durations below 1ms are floored to 0
// (03-client-server-channel.ko.md §6, 01-stream-session.ko.md#close-linger,
// 05-transport-liveness.ko.md#mesh-close-linger).
template <typename SocketT>
void apply_shutdown_linger (
  SocketT &socket,
  std::optional<std::chrono::steady_clock::time_point> deadline,
  std::chrono::milliseconds limit = std::chrono::milliseconds (std::numeric_limits<int>::max ()))
{
    std::chrono::milliseconds linger{0};
    if (const auto now = std::chrono::steady_clock::now (); deadline && *deadline > now)
        linger =
          std::min (std::chrono::duration_cast<std::chrono::milliseconds> (*deadline - now), limit);
    socket.options ().linger (linger);
}

} // namespace zlink::framework::runtime
