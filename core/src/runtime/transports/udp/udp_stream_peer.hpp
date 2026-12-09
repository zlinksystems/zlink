/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_UDP_STREAM_PEER_HPP_INCLUDED
#define ZLINK_UDP_STREAM_PEER_HPP_INCLUDED

#include "server/message.hpp"
#include "sockets/stream/stream_unreliable_outbox.hpp"

namespace zlink
{
//  A UDP connection drains the shared outbox as unreliable connection-layer
//  datagrams, prefix included. It never parks: its engine sends from a timer.
class udp_stream_peer_t : public stream_unreliable_outbox_t
{
  public:
    static constexpr size_t max_unreliable_body = max_body;
    static_assert (max_body
                     == zlink_udp::InlinePayloadBytes
                          - zlink::unreliable::ChannelLayer::PrefixBytes,
                   "the shared unreliable body limit is the UDP inline payload "
                   "minus the unreliable prefix");

    template <typename SendPacket>
    size_t send_from_pending (SendPacket send_)
    {
        std::lock_guard<std::mutex> guard (_mutex);
        const size_t sent = _outgoing.SendFromPending (send_);
        _pending.store (_outgoing.PendingCount (), std::memory_order_release);
        return sent;
    }
};
}

#endif
