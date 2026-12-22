/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/Contracts/Sockets/socket_options.hpp>
#include <zlink/framework/contracts/channels/channel.hpp>

#include <algorithm>

namespace zlink::framework::detail
{

inline std::chrono::milliseconds
channel_send_timeout (std::optional<std::chrono::milliseconds> timeout)
{
    return timeout.value_or (default_fanout_send_timeout);
}

template <typename SocketT>
void apply_channel_send_timeout (SocketT &socket, std::optional<std::chrono::milliseconds> timeout)
{
    socket.options ().send_timeout (channel_send_timeout (timeout));
}

template <typename SocketT>
void lower_client_server_send_timeout (SocketT &socket, std::chrono::milliseconds remaining)
{
    const auto normalized = std::max (remaining, std::chrono::milliseconds::zero ());
    const auto current = socket.options ().send_timeout ();
    if (current.count () < 0 || current > normalized)
        socket.options ().send_timeout (normalized);
}

template <typename SocketT>
void apply_common_channel_socket_options (SocketT &socket,
                                          const channel_capability_snapshot_t &capability)
{
    auto options = socket.options ();
    if (capability.max_message_size) {
        options.max_message_size (*capability.max_message_size);
    }
}

// Spec 05-transport-liveness.ko.md §3.1: ClientServer client and server sockets
// delegate TCP liveness detection to Core's five TCP keepalive/maxrt options.
template <typename SocketT> void apply_client_server_tcp_liveness_options (SocketT &socket)
{
    auto options = socket.options ();
    options.tcp_keepalive (zlink::tcp_keepalive_mode_t::on);
    options.tcp_keepalive_idle (std::chrono::seconds (5));
    options.tcp_keepalive_interval (std::chrono::seconds (5));
    options.tcp_keepalive_count (2);
    options.tcp_max_rt (std::chrono::milliseconds (15000));
}

template <typename SocketT>
void apply_weighted_channel_socket_options (SocketT &socket,
                                            const channel_capability_snapshot_t &capability)
{
    apply_common_channel_socket_options (socket, capability);
    if (capability.peer_weight) {
        socket.options ().peer_weight (*capability.peer_weight);
    }
}

template <typename SocketT>
void apply_fanout_publisher_socket_options (SocketT &socket,
                                            bool no_drop,
                                            std::optional<std::chrono::milliseconds> send_timeout)
{
    socket.options ().linger (std::chrono::milliseconds::zero ());
    apply_channel_send_timeout (socket, send_timeout);
    socket.options ().no_drop (no_drop);
}

} // namespace zlink::framework::detail
