/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_UDP_STREAM_PEER_HPP_INCLUDED
#define ZLINK_UDP_STREAM_PEER_HPP_INCLUDED

#include "server/message.hpp"
#include "sockets/stream/unreliable_channel_queue.hpp"

#include <cerrno>
#include <mutex>

namespace zlink
{
class udp_stream_peer_t
{
  public:
    static constexpr size_t max_unreliable_body =
      zlink_udp::InlinePayloadBytes - zlink::unreliable::ChannelLayer::PrefixBytes;

    int submit (uint8_t channel_, uint16_t generation_, uint16_t header_length_,
                const void *body_, size_t size_)
    {
        std::lock_guard<std::mutex> guard (_mutex);
        if (!_connected) {
            errno = ENOTCONN;
            return -1;
        }
        if (size_ > max_unreliable_body) {
            errno = EMSGSIZE;
            return -1;
        }
        if (!body_ || size_ == 0 || header_length_ == 0 || header_length_ > size_) {
            errno = EINVAL;
            return -1;
        }
        _outgoing.QueueUnreliable (channel_, generation_, header_length_,
                                   static_cast<const uint8_t *> (body_), size_);
        return 0;
    }

    template <typename SendPacket>
    size_t send_from_pending (SendPacket send_)
    {
        std::lock_guard<std::mutex> guard (_mutex);
        return _outgoing.SendFromPending (send_);
    }

    void close ()
    {
        std::lock_guard<std::mutex> guard (_mutex);
        _connected = false;
        _outgoing.ClearPending ();
    }

  private:
    std::mutex _mutex;
    bool _connected = true;
    zlink::unreliable::ChannelLayer _outgoing{zlink::unreliable::ChannelClockMilliseconds, 0};
};
}

#endif
