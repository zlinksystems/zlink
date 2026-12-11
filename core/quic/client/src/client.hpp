/* SPDX-License-Identifier: MPL-2.0 */

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "zlink_quic_client.h"
#include "runtime/sockets/stream/unreliable_channel_queue.hpp"

namespace zlink_quic {

// Reliable send budget: bytes accepted by send() and not yet acknowledged by the peer.
static constexpr size_t kSendBudgetBytes = 128 * 1024;
// Largest PACKET frame in either direction. The receive window is the same size, so a frame
// that is polled out always has room to arrive in full.
static constexpr size_t kMaxFrameBytes = zlink::unreliable::MaxPayloadBytes;
// Size of the PACKET frame prefix: header_size:u16 | body_size:u32.
static constexpr size_t kPacketPrefixBytes = 6;
// Pending events before the oldest unreliable event is dropped.
static constexpr size_t kMaxQueuedEvents = 4096;

struct Options {
    std::string host;
    uint16_t port = 0;
    std::string server_name;
    bool skip_server_certificate_validation = false;
};

class Io;

// One QUIC connection. Application threads call the public methods; the connection's I/O thread
// (class Io) is the only one that touches ngtcp2, TLS and the socket.
class Client {
public:
    // Null if the wake-up descriptor cannot be created.
    static std::shared_ptr<Client> Create(Options options);
    ~Client();

    Client(const Client &) = delete;
    Client &operator=(const Client &) = delete;

    int Connect();
    int Send(const uint8_t *data, size_t len);
    zlink_quic_submit_result SendUnreliable(uint8_t channel, uint16_t binding_generation, uint16_t header_length,
                                            const uint8_t *body, size_t body_size);
    size_t Poll(zlink_quic_packet_event *events, size_t max_events);
    zlink_quic_stats GetStats();
    void Close();
    // Stops and joins the I/O thread. No event is queued afterwards. Safe to repeat.
    void Shutdown();

private:
    friend class Io;

    enum State : int { kNew, kConnecting, kConnected, kClosing, kClosed };

    struct Event {
        zlink_quic_packet_event packet;
        size_t stream_bytes;  // reliable bytes the application takes with this event
    };
    struct Chunk {
        std::unique_ptr<uint8_t[]> bytes;
        size_t size;
    };
    struct Requests {
        bool stop;
        bool close;
        uint64_t credit;
    };

    explicit Client(Options options, int wake_fd);

    void Wake();
    // I/O thread side.
    void IoMain();
    Requests TakeRequests();
    bool PushEvent(Event event);
    void SetState(State state);
    void PublishDatagramLimit(size_t limit);
    // Reliable send queue, I/O thread side. Chunk addresses stay valid until acknowledged.
    size_t FillSendVectors(uint8_t **bases, size_t *lengths, size_t max_vectors, size_t max_bytes);
    void ConsumeSent(size_t bytes);
    void Acknowledged(uint64_t acked_end);
    // Takes the next pending unreliable frame, if any, out of the slot queue.
    bool TakeUnreliable(std::vector<uint8_t> &wire);
    void DropPendingSends();

    const Options options_;
    const int wake_fd_;

    std::atomic<int> state_{kNew};
    std::atomic<size_t> datagram_limit_{0};
    std::atomic<uint64_t> credit_{0};

    std::mutex mutex_;
    bool stop_requested_ = false;   // guarded by mutex_
    bool close_requested_ = false;  // guarded by mutex_
    std::thread thread_;            // guarded by mutex_ (assigned once)
    std::deque<Event> events_;      // guarded by mutex_
    size_t queued_unreliable_events_ = 0;
    std::deque<Chunk> chunks_;      // guarded by mutex_
    size_t cursor_chunk_ = 0;       // chunks before this one are fully handed to ngtcp2
    size_t cursor_offset_ = 0;      // bytes of chunks_[cursor_chunk_] already handed to ngtcp2
    uint64_t acked_base_ = 0;       // stream offset of chunks_.front() byte 0
    uint64_t acked_total_ = 0;      // stream bytes acknowledged by the peer, contiguous from 0
    size_t budget_used_ = 0;
    zlink::unreliable::ChannelLayer tx_channels_;

    // Counters written by the I/O thread (and send_unreliable for replaced via tx_channels_).
    std::atomic<uint64_t> stale_sequence_{0};
    std::atomic<uint64_t> invalid_frame_{0};
    std::atomic<uint64_t> oversized_frame_{0};
    std::atomic<uint64_t> unreliable_event_dropped_{0};
    std::atomic<uint64_t> datagram_accepted_{0};
    std::atomic<uint64_t> datagram_not_accepted_{0};
    std::atomic<uint64_t> udp_sent_{0};
    std::atomic<uint64_t> udp_send_eagain_{0};
};

}  // namespace zlink_quic
