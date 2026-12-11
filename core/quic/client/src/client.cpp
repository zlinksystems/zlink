/* SPDX-License-Identifier: MPL-2.0 */

// Application-thread side of a connection: argument checks, send queues, event queue.
// Everything that touches ngtcp2, TLS or the socket lives in io.cpp.

#include "client.hpp"

#include <sys/eventfd.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <new>
#include <utility>

namespace zlink_quic {

std::shared_ptr<Client> Client::Create(Options options) {
    const int wake_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (wake_fd < 0) return nullptr;
    try {
        return std::shared_ptr<Client>(new Client(std::move(options), wake_fd));
    } catch (...) {
        close(wake_fd);
        return nullptr;
    }
}

Client::Client(Options options, int wake_fd) : options_(std::move(options)), wake_fd_(wake_fd) {}

Client::~Client() {
    Shutdown();
    close(wake_fd_);
    for (Event &event : events_) std::free(event.packet.event.data);
}

void Client::Wake() {
    const uint64_t one = 1;
    // A full counter means a wake-up is already pending, so a failed write loses nothing.
    const ssize_t ignored = write(wake_fd_, &one, sizeof one);
    (void)ignored;
}

int Client::Connect() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (stop_requested_ || state_.load() != kNew) {
        errno = EALREADY;
        return -1;
    }
    // The state is set before the thread starts: the thread may already end the connection.
    state_.store(kConnecting);
    try {
        thread_ = std::thread(&Client::IoMain, this);
    } catch (...) {
        state_.store(kNew);
        errno = EAGAIN;
        return -1;
    }
    return 0;
}

int Client::Send(const uint8_t *data, size_t len) {
    if (len && !data) {
        errno = EINVAL;
        return -1;
    }
    if (len > kMaxFrameBytes) {
        errno = EMSGSIZE;
        return -1;
    }
    if (state_.load() != kConnected) {
        errno = ENOTCONN;
        return -1;
    }
    if (len == 0) return 0;
    try {
        Chunk chunk{std::unique_ptr<uint8_t[]>(new uint8_t[len]), len};
        std::memcpy(chunk.bytes.get(), data, len);
        {
            std::lock_guard<std::mutex> lock(mutex_);
            // Re-check under the lock: the I/O thread drops the queue after leaving kConnected.
            if (state_.load() != kConnected) {
                errno = ENOTCONN;
                return -1;
            }
            if (len > kSendBudgetBytes - budget_used_) return ZLINK_QUIC_SEND_BUSY;
            budget_used_ += len;
            chunks_.push_back(std::move(chunk));
        }
    } catch (const std::bad_alloc &) {
        errno = ENOMEM;
        return -1;
    }
    Wake();
    return 0;
}

zlink_quic_submit_result Client::SendUnreliable(uint8_t channel, uint16_t binding_generation,
                                                uint16_t header_length, const uint8_t *body, size_t body_size) {
    if (body_size > zlink::unreliable::MaxUnreliableBodyBytes) {
        errno = EMSGSIZE;
        return ZLINK_QUIC_SUBMIT_MESSAGE_TOO_LARGE;
    }
    if (!body || body_size == 0 || header_length == 0 || header_length > body_size) {
        errno = EINVAL;
        return ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT;
    }
    if (state_.load() != kConnected) {
        errno = ENOTCONN;
        return ZLINK_QUIC_SUBMIT_NOT_CONNECTED;
    }
    if (body_size > datagram_limit_.load()) {
        errno = EMSGSIZE;
        return ZLINK_QUIC_SUBMIT_MESSAGE_TOO_LARGE;
    }
    try {
        std::lock_guard<std::mutex> lock(mutex_);
        if (state_.load() != kConnected) {
            errno = ENOTCONN;
            return ZLINK_QUIC_SUBMIT_NOT_CONNECTED;
        }
        tx_channels_.QueueUnreliable(channel, binding_generation, header_length, body, body_size);
    } catch (const std::bad_alloc &) {
        errno = ENOMEM;
        return ZLINK_QUIC_SUBMIT_OUT_OF_MEMORY;
    }
    Wake();
    return ZLINK_QUIC_SUBMIT_OK;
}

size_t Client::Poll(zlink_quic_packet_event *events, size_t max_events) {
    if (!events || max_events == 0) return 0;
    size_t count = 0;
    uint64_t reliable_bytes = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        while (count < max_events && !events_.empty()) {
            Event &front = events_.front();
            if (front.packet.info.unreliable) --queued_unreliable_events_;
            reliable_bytes += front.stream_bytes;
            events[count++] = front.packet;
            events_.pop_front();
        }
    }
    if (reliable_bytes) {
        // The receive window opens only for bytes the application has taken out.
        credit_.fetch_add(reliable_bytes);
        Wake();
    }
    return count;
}

zlink_quic_stats Client::GetStats() {
    zlink_quic_stats stats{};
    stats.stale_sequence = stale_sequence_.load();
    stats.invalid_frame = invalid_frame_.load();
    stats.oversized_frame = oversized_frame_.load();
    stats.unreliable_event_dropped = unreliable_event_dropped_.load();
    stats.datagram_accepted = datagram_accepted_.load();
    stats.datagram_not_accepted = datagram_not_accepted_.load();
    stats.udp_sent = udp_sent_.load();
    stats.udp_send_eagain = udp_send_eagain_.load();
    std::lock_guard<std::mutex> lock(mutex_);
    stats.unreliable_replaced = tx_channels_.Metrics().replaced;
    return stats;
}

void Client::Close() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (state_.load() == kNew) return;
        close_requested_ = true;
    }
    Wake();
}

void Client::Shutdown() {
    std::thread thread;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_requested_ = true;
        thread = std::move(thread_);
    }
    Wake();
    if (thread.joinable()) thread.join();
    state_.store(kClosed);
}

// ---- I/O thread entry points ----

Client::Requests Client::TakeRequests() {
    std::lock_guard<std::mutex> lock(mutex_);
    return Requests{stop_requested_, std::exchange(close_requested_, false), credit_.exchange(0)};
}

void Client::SetState(State state) {
    state_.store(state);
    if (state == kClosing || state == kClosed) DropPendingSends();
}

void Client::PublishDatagramLimit(size_t limit) { datagram_limit_.store(limit); }

bool Client::PushEvent(Event event) {
    std::lock_guard<std::mutex> lock(mutex_);
    const bool unreliable = event.packet.info.unreliable != 0;
    if (unreliable && events_.size() >= kMaxQueuedEvents) {
        // Only unreliable events are dropped, oldest first.
        auto oldest = std::find_if(events_.begin(), events_.end(),
                                   [](const Event &queued) { return queued.packet.info.unreliable != 0; });
        if (oldest == events_.end()) {
            std::free(event.packet.event.data);
            unreliable_event_dropped_.fetch_add(1);
            return true;
        }
        std::free(oldest->packet.event.data);
        events_.erase(oldest);
        --queued_unreliable_events_;
        unreliable_event_dropped_.fetch_add(1);
    }
    if (unreliable) ++queued_unreliable_events_;
    try {
        events_.push_back(event);
    } catch (...) {
        if (unreliable) --queued_unreliable_events_;
        std::free(event.packet.event.data);
        return false;
    }
    return true;
}

size_t Client::FillSendVectors(uint8_t **bases, size_t *lengths, size_t max_vectors, size_t max_bytes) {
    std::lock_guard<std::mutex> lock(mutex_);
    size_t count = 0;
    size_t bytes = 0;
    size_t index = cursor_chunk_;
    size_t offset = cursor_offset_;
    while (index < chunks_.size() && count < max_vectors && bytes < max_bytes) {
        const Chunk &chunk = chunks_[index];
        bases[count] = chunk.bytes.get() + offset;
        lengths[count] = chunk.size - offset;
        bytes += chunk.size - offset;
        ++count;
        ++index;
        offset = 0;
    }
    return count;
}

void Client::ConsumeSent(size_t bytes) {
    std::lock_guard<std::mutex> lock(mutex_);
    while (bytes && cursor_chunk_ < chunks_.size()) {
        const size_t left = chunks_[cursor_chunk_].size - cursor_offset_;
        if (bytes < left) {
            cursor_offset_ += bytes;
            return;
        }
        bytes -= left;
        ++cursor_chunk_;
        cursor_offset_ = 0;
    }
}

void Client::Acknowledged(uint64_t acked_end) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (acked_end <= acked_total_) return;
    budget_used_ -= static_cast<size_t>(std::min<uint64_t>(acked_end - acked_total_, budget_used_));
    acked_total_ = acked_end;
    // ngtcp2 reads stream data in place until it is acknowledged, so only whole acknowledged chunks go.
    while (cursor_chunk_ > 0 && !chunks_.empty() && acked_base_ + chunks_.front().size <= acked_total_) {
        acked_base_ += chunks_.front().size;
        chunks_.pop_front();
        --cursor_chunk_;
    }
}

bool Client::TakeUnreliable(std::vector<uint8_t> &wire) {
    std::lock_guard<std::mutex> lock(mutex_);
    return tx_channels_.SendFromPending([&](auto &&next) -> size_t { return next(wire) ? 1 : 0; }) == 1;
}

void Client::DropPendingSends() {
    std::lock_guard<std::mutex> lock(mutex_);
    tx_channels_.ClearPending();
}

}  // namespace zlink_quic
