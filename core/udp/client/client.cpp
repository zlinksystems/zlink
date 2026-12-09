#include "zlink_udp_client.h"
#include "../server/message.hpp"
#include "../../src/runtime/sockets/stream/unreliable_channel_queue.hpp"
#include <boost/asio.hpp>
#include <array>
#include <cerrno>
#include <deque>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <new>
#include <mutex>
#ifdef ZLINK_UDP_TEST_HOOKS
#include <fstream>
#include <string>
#include <utility>
#endif

using boost::asio::ip::udp;
namespace {
constexpr int ReliableChannel = 0;
constexpr size_t PacketPrefixBytes = sizeof(uint16_t) + sizeof(uint32_t);
constexpr size_t MaxUnreliableBody = zlink_udp::InlinePayloadBytes - zlink::unreliable::ChannelLayer::PrefixBytes;
#ifdef ZLINK_UDP_TEST_HOOKS
thread_local uint16_t next_bind_port = 0;
#endif
#ifdef ZLINK_UDP_TEST_CORE_RUNTIME
// The static fault-test executable binds Core before creating any clients.
bool acquire_yojimbo() { return true; }
void release_yojimbo() {}
#else
std::mutex yojimbo_mutex;
size_t yojimbo_clients = 0;
bool acquire_yojimbo() {
    std::lock_guard<std::mutex> lock(yojimbo_mutex);
    if (yojimbo_clients == 0 && !InitializeYojimbo()) return false;
    ++yojimbo_clients;
    return true;
}
void release_yojimbo() {
    std::lock_guard<std::mutex> lock(yojimbo_mutex);
    if (--yojimbo_clients == 0) ShutdownYojimbo();
}
#endif
}
struct zlink_udp_client {
    boost::asio::io_context io;
    udp::socket socket{io};
    udp::endpoint from;
    std::array<uint8_t, yojimbo::MaxAdapterPacketBytes> rx{};
    std::deque<zlink_udp_packet_event> events;
    zlink_udp::Adapter adapter;
    zlink_udp::ReliableSendBudget reliable_send;
    std::unique_ptr<yojimbo::Client> client;
    bool was_connected = false, was_disconnected = false;
    bool send_failed = false;
    size_t max_events = 4096;
    uint64_t client_id;
    zlink::unreliable::ChannelLayer channels;
    uint64_t oversized_unreliable = 0;
    uint64_t discarded_by_legacy_poll = 0;
#ifdef ZLINK_UDP_TEST_HOOKS
    std::string capture_path;
    bool captured = false;
    bool drop_packets = false;
#endif

    zlink_udp_client(uint64_t protocol, uint64_t id)
        : adapter([this](const yojimbo::Address &to, const uint8_t *data, int size) {
              try {
#ifdef ZLINK_UDP_TEST_HOOKS
              Capture(data, static_cast<size_t>(size));
              if (drop_packets) return;
#endif
              auto ip = boost::asio::ip::address_v4::bytes_type{
                  to.GetAddress4()[0], to.GetAddress4()[1], to.GetAddress4()[2], to.GetAddress4()[3]};
              auto packet = std::make_shared<std::vector<uint8_t>>(data, data + size);
              socket.async_send_to(boost::asio::buffer(*packet), udp::endpoint(boost::asio::ip::address_v4(ip), to.GetPort()),
                  [packet](boost::system::error_code, size_t) {});
              } catch (...) { send_failed = true; }
          }), client_id(id) {
#ifdef ZLINK_UDP_TEST_HOOKS
        if (const char *path = std::getenv("ZLINK_UDP_CAPTURE_REQUEST")) capture_path = path;
        if (const char *drop = std::getenv("ZLINK_UDP_DROP_PACKETS")) drop_packets = std::strcmp(drop, "1") == 0;
        if (const char *cap = std::getenv("ZLINK_UDP_MAX_EVENTS")) max_events = std::strtoull(cap, nullptr, 10);
#endif
        socket.open(udp::v4());
        uint16_t bind_port = 0;
#ifdef ZLINK_UDP_TEST_HOOKS
        bind_port = std::exchange(next_bind_port, 0);
#endif
        socket.bind(udp::endpoint(udp::v4(), bind_port));
        client.reset(new yojimbo::Client(yojimbo::GetDefaultAllocator(), yojimbo::Address("0.0.0.0", 0),
                                         zlink_udp::Config(protocol), adapter, zlink_udp::Now()));
        Receive();
    }
    void Receive() {
        socket.async_receive_from(boost::asio::buffer(rx), from, [this](boost::system::error_code ec, size_t n) {
            if (!ec) {
                auto b = from.address().to_v4().to_bytes();
                char ip[32]; std::snprintf(ip, sizeof ip, "%u.%u.%u.%u", b[0], b[1], b[2], b[3]);
                adapter.Push(yojimbo::Address(ip, from.port()), rx.data(), n);
            }
            Receive();
        });
    }
    void ClearEvents() {
        for (const auto &entry : events) std::free(entry.event.data);
        events.clear();
    }
#ifdef ZLINK_UDP_TEST_HOOKS
    void Capture(const uint8_t *data, size_t size) {
        if (captured || capture_path.empty()) return;
        std::ofstream out(capture_path, std::ios::binary); out.write(reinterpret_cast<const char *>(data), size); captured = out.good();
    }
#endif
};

extern "C" {
#ifdef ZLINK_UDP_TEST_HOOKS
void zlink_udp_client_test_bind_next(uint16_t port) {
    next_bind_port = port;
}
#endif
zlink_udp_client *zlink_udp_client_create(uint64_t protocol, uint64_t id) {
    if (!acquire_yojimbo()) return nullptr;
    try { return new zlink_udp_client(protocol, id); }
    catch (...) { release_yojimbo(); return nullptr; }
}
void zlink_udp_client_destroy(zlink_udp_client *c) {
    if (!c) return;
    try { if (c->client) { c->client->Disconnect(); c->io.poll(); } } catch (...) {}
    c->ClearEvents();
    delete c; release_yojimbo();
}
int zlink_udp_client_connect(zlink_udp_client *c, const uint8_t *token, size_t len) {
    if (!c || !token || len != ZLINK_UDP_CONNECT_TOKEN_BYTES) return -1;
    try {
        std::vector<uint8_t> copy(token, token + len);
        if (!c->client->Connect(c->client_id, copy.data())) return -1;
        c->channels = {};
        c->oversized_unreliable = 0;
        c->discarded_by_legacy_poll = 0;
        c->ClearEvents();
        c->was_connected = false; c->was_disconnected = false;
        return 0;
    }
    catch (...) { return -1; }
}
int zlink_udp_client_send(zlink_udp_client *c, const uint8_t *data, size_t len) {
    if (!c || (len && !data) || len > zlink::unreliable::MaxPayloadBytes) return -1;
    try {
        if (!c->client || !c->client->IsConnected()) return -1;
        using Result = zlink_udp::ReliableSendBudget::Result;
        const auto result = c->reliable_send.Submit(len,
            [&]() -> yojimbo::Message * {
                if (!c->client->CanSendMessage(ReliableChannel)) return nullptr;
                return zlink_udp::CreatePayload(*c->client, ReliableChannel, data, len);
            },
            [&](auto *message) { c->client->SendMessage(ReliableChannel, message); });
        if (result == Result::Busy) return ZLINK_UDP_SEND_BUSY;
        return result == Result::Sent ? 0 : -1;
    } catch (...) { return -1; }
}
zlink_udp_submit_result zlink_udp_client_send_unreliable(
    zlink_udp_client *c, uint8_t channel, uint16_t binding_generation,
    uint16_t header_length, const uint8_t *body, size_t body_size) {
    if (!c) {
        errno = EFAULT;
        return ZLINK_UDP_SUBMIT_INVALID_HANDLE;
    }
    if (body_size > MaxUnreliableBody) {
        errno = EMSGSIZE;
        return ZLINK_UDP_SUBMIT_MESSAGE_TOO_LARGE;
    }
    if (!body || !header_length || header_length > body_size) {
        errno = EINVAL;
        return ZLINK_UDP_SUBMIT_INVALID_ARGUMENT;
    }
    if (!c->client->IsConnected()) {
        errno = ENOTCONN;
        return ZLINK_UDP_SUBMIT_NOT_CONNECTED;
    }
    try {
        c->channels.QueueUnreliable(channel, binding_generation, header_length, body, body_size);
        return ZLINK_UDP_SUBMIT_OK;
    } catch (const std::bad_alloc &) {
        errno = ENOMEM;
        return ZLINK_UDP_SUBMIT_OUT_OF_MEMORY;
    }
}
int zlink_udp_client_update(zlink_udp_client *c, double time) {
    if (!c) return -1;
    try {
        c->io.restart(); c->io.poll();
        c->client->AdvanceTime(time);
        c->client->ReceivePackets();
        bool send_failed = false;
        // A timeout in AdvanceTime calls Client::Disconnect (yojimbo_client.cpp:220), which runs
        // DestroyInternal (yojimbo_client.cpp:169) and deletes the message factory
        // (yojimbo_base_client.cpp:278, :286). CreatePayload is only valid while connected.
        // Queued unreliable frames of a lost connection are dropped, not sent.
        if (c->client->IsConnected()) {
            c->channels.SendPending([&](const std::vector<uint8_t> &wire) {
                auto *message = zlink_udp::CreatePayload(*c->client, 1, wire.data(), wire.size());
                if (!message) { send_failed = true; return; }
                c->client->SendMessage(1, message);
            }, [&] { return !send_failed && c->client->CanSendMessage(1); });
        } else {
            c->channels.ClearPending();
        }
        if (send_failed) return -1;
        bool connected = c->client->IsConnected();
        // Status events bypass the cap: at most one CONNECTED and one DISCONNECTED per connect.
        if (connected && !c->was_connected)
            c->events.push_back({{ZLINK_UDP_CONNECTED, 0, 0, 0, nullptr, 0}, {}});
        if (!connected && !c->was_disconnected && (c->client->ConnectionFailed() || c->client->IsDisconnected())) {
            const auto reason = c->client->GetDisconnectReason();
            const auto denied = uint8_t(reason == yojimbo::YOJIMBO_CLIENT_DISCONNECT_REASON_CONNECTION_DENIED);
            c->events.push_back({{ZLINK_UDP_DISCONNECTED, reason, 0, denied, nullptr, 0}, {}});
            c->was_disconnected = true;
        }
        c->was_connected = connected;
        // A full queue leaves messages in yojimbo (reliable ones are kept and stay in order);
        // they are taken on a later update once the application has polled.
        for (int channel = 0; c->client->IsConnected() && channel != 2; ++channel)
            while (c->events.size() < c->max_events) {
            auto *base = c->client->ReceiveMessage(channel);
            if (!base) break;
            auto release = [&](yojimbo::Message *message) { c->client->ReleaseMessage(message); };
            const std::unique_ptr<yojimbo::Message, decltype(release)> message(base, release);
            if (!zlink_udp::IsPayloadMessage(base)) return -1;
            auto [source, length] = zlink_udp::PayloadBytes(base);
            zlink::unreliable::UnreliableFrame frame;
            zlink_udp_packet_info info{};
            size_t prefix_length = 0;
            if (channel == 1) {
                if (length > zlink_udp::InlinePayloadBytes) {
                    ++c->oversized_unreliable;
                    continue;
                }
                if (!c->channels.ReceiveUnreliable(source, length, frame))
                    continue;
                source = frame.body.data(); length = frame.body.size();
                info = {frame.sequence, frame.binding_generation, frame.channel, 1};
                prefix_length = PacketPrefixBytes;
            }
            const size_t size = prefix_length + length;
            std::unique_ptr<uint8_t, decltype(&std::free)> data(nullptr, std::free);
            if (size) {
                data.reset(static_cast<uint8_t *>(std::malloc(size)));
                if (!data) return -1;
                if (prefix_length) {
                    const auto payload_length = static_cast<uint32_t>(length - frame.header_length);
                    const uint8_t prefix[] = {
                        uint8_t(frame.header_length >> 8), uint8_t(frame.header_length),
                        uint8_t(payload_length >> 24), uint8_t(payload_length >> 16),
                        uint8_t(payload_length >> 8), uint8_t(payload_length)
                    };
                    std::memcpy(data.get(), prefix, sizeof prefix);
                }
                if (length) std::memcpy(data.get() + prefix_length, source, length);
            }
            c->events.push_back({{ZLINK_UDP_MESSAGE, 0, channel, 0, data.get(), size}, info});
            data.release();
        }
        c->send_failed = false;
        zlink_udp::SendPacketsForTick([&] { c->client->SendPackets(); });
        return c->send_failed ? -1 : 0;
    } catch (...) { return -1; }
}
double zlink_udp_client_now(void) {
    return zlink_udp::Now();
}
int zlink_udp_client_update_now(zlink_udp_client *c) {
    return zlink_udp_client_update(c, zlink_udp_client_now());
}
size_t zlink_udp_client_poll(zlink_udp_client *c, zlink_udp_event *events, size_t max) {
    if (!c || (!events && max)) return 0;
    size_t count = 0;
    zlink_udp_packet_event packet{};
    while (count < max && zlink_udp_client_poll_packet(c, &packet, 1)) {
        if (packet.info.unreliable) {
            ++c->discarded_by_legacy_poll;
            zlink_udp_event_release(&packet.event);
        } else {
            events[count++] = packet.event;
        }
    }
    return count;
}
size_t zlink_udp_client_poll_packet(zlink_udp_client *c, zlink_udp_packet_event *events, size_t max) {
    if (!c || (!events && max)) return 0;
    size_t count = 0;
    while (count < max && !c->events.empty()) {
        events[count++] = c->events.front();
        c->events.pop_front();
    }
    return count;
}
zlink_udp_receive_drops zlink_udp_client_get_receive_drops(const zlink_udp_client *c) {
    if (!c) return {};
    const auto &metrics = c->channels.Metrics();
    return {metrics.stale_sequence, metrics.invalid_frame, c->oversized_unreliable,
            c->discarded_by_legacy_poll};
}
const char *zlink_udp_client_disconnect_reason_string(int reason) {
    return yojimbo::GetClientDisconnectReasonString(reason);
}
void zlink_udp_event_release(zlink_udp_event *event) {
    if (!event) return; std::free(event->data); std::memset(event, 0, sizeof *event);
}
}
