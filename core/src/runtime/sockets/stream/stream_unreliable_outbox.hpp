/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_STREAM_UNRELIABLE_OUTBOX_HPP_INCLUDED
#define ZLINK_STREAM_UNRELIABLE_OUTBOX_HPP_INCLUDED

#include "core/msg.hpp"
#include "protocol/wire.hpp"
#include "sockets/stream/unreliable_channel_queue.hpp"

#include <atomic>
#include <cerrno>
#include <cstring>
#include <mutex>
#include <vector>

namespace zlink
{
//  Per-connection latest-per-channel queue behind zlink_stream_send_unreliable
//  (#6860). The API thread submits under the socket public API turn; the
//  connection's reader takes. A UDP connection drains it as unreliable
//  datagrams. A STREAM-route raw engine (tcp, tls, ws, wss,
//  ipc) or an INPROC peer drains it with take(), which turns one slot into one
//  ordinary STREAM PACKET: the 10-byte ChannelLayer prefix never reaches a byte-stream wire.
class stream_unreliable_outbox_t
{
  public:
    //  Owned by unreliable_channel_queue.hpp: the UDP inline payload minus the
    //  unreliable prefix. Byte-stream routes keep the same limit so a body
    //  that fits one transport fits every transport.
    static constexpr size_t max_body = unreliable::MaxUnreliableBodyBytes;
    static constexpr size_t packet_prefix_bytes = 6;

    virtual ~stream_unreliable_outbox_t () {}

    //  Returns 0 or -1 with errno (ENOTCONN, EMSGSIZE, EINVAL, in that order).
    //  *wake_out_ is true when the reader had parked on an empty queue:
    //  the caller must then wake the reader once (pipe_t::wake_peer_reader).
    int submit (uint8_t channel_, uint16_t generation_, uint16_t header_length_,
                const void *body_, size_t size_, bool *wake_out_ = NULL)
    {
        if (wake_out_)
            *wake_out_ = false;
        std::lock_guard<std::mutex> guard (_mutex);
        if (!_connected) {
            errno = ENOTCONN;
            return -1;
        }
        if (size_ > _max_body) {
            errno = EMSGSIZE;
            return -1;
        }
        if (!body_ || size_ == 0 || header_length_ == 0 || header_length_ > size_) {
            errno = EINVAL;
            return -1;
        }
        _outgoing.QueueUnreliable (channel_, generation_, header_length_,
                                   static_cast<const uint8_t *> (body_), size_);
        _pending.store (_outgoing.PendingCount (), std::memory_order_release);
        if (_reader_parked) {
            _reader_parked = false;
            if (wake_out_)
                *wake_out_ = true;
        }
        return 0;
    }

    //  Moves the next slot (channel round-robin) into msg_ as one STREAM
    //  PACKET: u16 header_size | u32 body_size | header | body, big endian.
    //  Returns false when nothing was taken. With park_if_empty_ an empty queue
    //  marks the reader parked, so the next submit asks for one wake.
    bool take (msg_t *msg_, bool park_if_empty_)
    {
        return take_with (msg_, park_if_empty_, [] (msg_t *m_, size_t size_) {
            return m_->init_size (size_);
        });
    }

    // One reader owns the turn. Both transports offer one unreliable packet
    // after a reliable record; either queue can make progress on its own.
    template <typename ReadReliable>
    bool pull (msg_t *msg_, const ReadReliable &read_reliable_)
    {
        if (_unreliable_turn) {
            _unreliable_turn = false;
            if (take (msg_, false))
                return true;
        }
        if (read_reliable_ ()) {
            _unreliable_turn = true;
            return true;
        }
        return take (msg_, true);
    }

    bool has_pending_or_park ()
    {
        std::lock_guard<std::mutex> guard (_mutex);
        if (_outgoing.PendingCount () != 0)
            return true;
        _reader_parked = _connected;
        return false;
    }

    //  take() with an injectable message allocator (unittest fault injection).
    //  An allocation failure commits nothing: the slot stays queued.
    template <typename InitSize>
    bool take_with (msg_t *msg_, bool park_if_empty_, InitSize init_size_)
    {
        packet_builder_t<InitSize> builder = {this, msg_, &init_size_};
        return take_pending (builder, park_if_empty_);
    }

    void set_datagram_limit (size_t wire_limit_)
    {
        std::lock_guard<std::mutex> guard (_mutex);
        const size_t prefix = unreliable::ChannelLayer::PrefixBytes;
        _max_body = wire_limit_ > prefix ? std::min (max_body, wire_limit_ - prefix) : 0;
    }

    // A consumed slot with an empty result exceeded the current path limit.
    bool take_datagram (std::vector<uint8_t> &wire_)
    {
        return take_pending ([&] (const auto &next_) -> size_t {
            if (!next_ (wire_))
                return 0;
            if (wire_.size () - unreliable::ChannelLayer::PrefixBytes > _max_body) {
                _outgoing.RecordDiscarded ();
                wire_.clear ();
            }
            return 1;
        }, true);
    }

    void record_discard ()
    {
        std::lock_guard<std::mutex> guard (_mutex);
        _outgoing.RecordDiscarded ();
    }

    static int init_unreliable_packet (msg_t *msg_, const unreliable::UnreliableFrame &frame_)
    {
        if (init_packet (msg_, frame_.body.data (), frame_.body.size (), frame_.header_length,
                         [] (msg_t *m_, size_t size_) { return m_->init_size (size_); }) != 0)
            return -1;
        const zlink_stream_udp_message_info_t info = {
          0, frame_.sequence, frame_.binding_generation, frame_.channel, 1};
        msg_->set_stream_udp_message_info (info);
        return 0;
    }

  private:
    template <typename InitSize>
    static int init_packet (msg_t *msg_, const uint8_t *body_, size_t size_,
                            uint16_t header_length_, InitSize init_size_)
    {
        if (init_size_ (msg_, packet_prefix_bytes + size_) != 0)
            return -1;
        auto *data = static_cast<unsigned char *> (msg_->data ());
        put_uint16 (data, header_length_);
        put_uint32 (data + 2, static_cast<uint32_t> (size_ - header_length_));
        if (size_)
            memcpy (data + packet_prefix_bytes, body_, size_);
        return 0;
    }

    template <typename Builder>
    bool take_pending (Builder builder_, bool park_if_empty_)
    {
        //  Hot path: a reliable pull asks on every alternate turn. An empty
        //  queue answers without the lock unless the reader is about to park.
        if (!park_if_empty_ && _pending.load (std::memory_order_acquire) == 0)
            return false;
        std::lock_guard<std::mutex> guard (_mutex);
        const size_t taken = _outgoing.SendFromPending (builder_);
        _pending.store (_outgoing.PendingCount (), std::memory_order_release);
        if (taken == 1) {
            _reader_parked = false;
            return true;
        }
        if (park_if_empty_ && _connected && _outgoing.PendingCount () == 0)
            _reader_parked = true;
        return false;
    }

  public:
    //  The connection is gone: drop queued slots (never replayed on a later
    //  connection) and fail later submits with ENOTCONN.
    void close ()
    {
        std::lock_guard<std::mutex> guard (_mutex);
        _connected = false;
        _reader_parked = false;
        _outgoing.ClearPending ();
        _pending.store (0, std::memory_order_release);
    }

    size_t pending_count () const
    {
        return _pending.load (std::memory_order_acquire);
    }

  private:
    template <typename InitSize> struct packet_builder_t
    {
        stream_unreliable_outbox_t *self;
        msg_t *msg;
        InitSize *init_size;

        template <typename Next> size_t operator() (const Next &next_) const
        {
            std::vector<uint8_t> &wire = self->_scratch;
            if (!next_ (wire))
                return 0;
            const size_t prefix = zlink::unreliable::ChannelLayer::PrefixBytes;
            return init_packet (msg, wire.data () + prefix, wire.size () - prefix,
                                get_uint16 (wire.data () + 8), *init_size) == 0;
        }
    };

  protected:
    size_t _max_body = max_body;
    std::mutex _mutex;
    bool _connected = true;
    bool _reader_parked = false;
    std::atomic<size_t> _pending{0};
    zlink::unreliable::ChannelLayer _outgoing{zlink::unreliable::ChannelClockMilliseconds, 0};
    std::vector<uint8_t> _scratch;

  private:
    // Accessed only by the connection's single reader.
    bool _unreliable_turn = false;
};
}

#endif
