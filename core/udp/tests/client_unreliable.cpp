#include "zlink_udp_client.h"
#include "zlink_udp_issuer.h"
#include "message.hpp"

#include <boost/asio.hpp>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>

namespace {
constexpr uint64_t Protocol = 1234567;
constexpr uint64_t Client = 2345678;
constexpr int Unreliable = 1;

void Check(bool valid, const char *expression, int line) {
    if (valid) return;
    std::fprintf(stderr, "client_unreliable:%d: %s\n", line, expression);
    std::exit(1);
}
#define CHECK(expression) Check((expression), #expression, __LINE__)

using boost::asio::ip::udp;

class LoopbackServerSocket {
public:
    LoopbackServerSocket() { socket.non_blocking(true); }

    void Receive() {
        for (;;) {
            uint8_t data[yojimbo::MaxAdapterPacketBytes];
            udp::endpoint from;
            boost::system::error_code error;
            const auto size = socket.receive_from(boost::asio::buffer(data), from, 0, error);
            if (error == boost::asio::error::would_block || error == boost::asio::error::try_again)
                return;
            CHECK(!error);
            adapter.Push(yojimbo::Address("127.0.0.1", from.port()), data, size);
        }
    }

    uint16_t Port() const { return socket.local_endpoint().port(); }

    zlink_udp::Adapter adapter{[this](const yojimbo::Address &to, const uint8_t *data, int size) {
        socket.send_to(boost::asio::buffer(data, size),
                       udp::endpoint(boost::asio::ip::address_v4::loopback(), to.GetPort()));
    }};

private:
    boost::asio::io_context io;
    udp::socket socket{io, udp::endpoint(boost::asio::ip::address_v4::loopback(), 0)};
};

class Fixture {
public:
    Fixture() : server(yojimbo::GetDefaultAllocator(), key,
                       yojimbo::Address("127.0.0.1", transport.Port()),
                       zlink_udp::Config(Protocol), transport.adapter, zlink_udp::Now()) {
        CHECK(client != nullptr);
        CHECK(server.Start(1));
    }

    void Connect() {
        uint8_t token[ZLINK_UDP_CONNECT_TOKEN_BYTES];
        size_t token_size = 0;
        const auto address = "127.0.0.1:" + std::to_string(transport.Port());
        const char *addresses[] = {address.c_str()};
        CHECK(zlink_udp_issue_connect_token(Protocol, Client, addresses, 1, nullptr, 0, 60,
                                            key, sizeof key, token, sizeof token, &token_size)
              == ZLINK_UDP_ISSUE_OK);
        CHECK(zlink_udp_client_connect(client.get(), token, token_size) == 0);
        CHECK(Until([&] {
            zlink_udp_packet_event event{};
            if (!zlink_udp_client_poll_packet(client.get(), &event, 1)) return false;
            const auto type = event.event.type;
            CHECK(event.info.unreliable == 0);
            zlink_udp_event_release(&event.event);
            return type == ZLINK_UDP_CONNECTED;
        }));
        CHECK(Until([&] { return server.IsClientConnected(0); }));
    }

    template<class Predicate>
    bool Until(Predicate predicate, int ticks = 1500) {
        for (int i = 0; i < ticks; ++i) {
            const double now = zlink_udp::Now();
            transport.Receive();
            server.AdvanceTime(now);
            server.ReceivePackets();
            server.SendPackets();
            CHECK(zlink_udp_client_update(client.get(), now) == 0);
            if (predicate()) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        return false;
    }

    void Send(uint8_t channel, uint32_t seq, uint16_t generation, uint8_t payload) {
        const uint8_t wire[] = {1, channel, uint8_t(seq >> 24), uint8_t(seq >> 16),
                               uint8_t(seq >> 8), uint8_t(seq), uint8_t(generation >> 8),
                               uint8_t(generation), 0, 1, 'H', payload};
        auto *message = zlink_udp::CreatePayload(server, 0, Unreliable, wire, sizeof wire);
        CHECK(message != nullptr);
        server.SendMessage(0, Unreliable, message);
    }

    void ExpectPacket(uint8_t channel, uint32_t seq, uint16_t generation, uint8_t payload) {
        zlink_udp_packet_event packet{};
        CHECK(Until([&] { return zlink_udp_client_poll_packet(client.get(), &packet, 1) == 1; }));
        CHECK(packet.event.type == ZLINK_UDP_MESSAGE && packet.event.channel == Unreliable);
        CHECK(packet.info.unreliable == 1 && packet.info.channel == channel);
        CHECK(packet.info.sequence == seq && packet.info.binding_generation == generation);
        const uint8_t frame[] = {0, 1, 0, 0, 0, 1, 'H', payload};
        CHECK(packet.event.len == sizeof frame);
        CHECK(std::memcmp(frame, packet.event.data, sizeof frame) == 0);
        zlink_udp_event_release(&packet.event);
    }

    std::unique_ptr<zlink_udp_client, decltype(&zlink_udp_client_destroy)> client{
        zlink_udp_client_create(Protocol, Client), zlink_udp_client_destroy};
    uint8_t key[yojimbo::KeyBytes]{};
    LoopbackServerSocket transport;
    yojimbo::Server server;
};
}

int main() {
    Fixture f;
    uint8_t body[891] = {'H', '1'};
    CHECK(zlink_udp_client_send_unreliable(nullptr, 0, 0, 1, body, 2)
          == ZLINK_UDP_SUBMIT_INVALID_HANDLE && errno == EFAULT);
    CHECK(zlink_udp_client_send_unreliable(f.client.get(), 0, 0, 1, body, 2)
          == ZLINK_UDP_SUBMIT_NOT_CONNECTED && errno == ENOTCONN);
    f.Connect();

    CHECK(zlink_udp_client_send_unreliable(f.client.get(), 255, 42, 1, body, sizeof body)
          == ZLINK_UDP_SUBMIT_MESSAGE_TOO_LARGE && errno == EMSGSIZE);
    CHECK(zlink_udp_client_send_unreliable(f.client.get(), 255, 42, 3, body, 2)
          == ZLINK_UDP_SUBMIT_INVALID_ARGUMENT && errno == EINVAL);
    CHECK(zlink_udp_client_send_unreliable(f.client.get(), 255, 42, 1, body, 2)
          == ZLINK_UDP_SUBMIT_OK);
    body[1] = '2';
    CHECK(zlink_udp_client_send_unreliable(f.client.get(), 255, 42, 1, body, 890)
          == ZLINK_UDP_SUBMIT_OK);
    body[1] = '3';
    CHECK(zlink_udp_client_send_unreliable(f.client.get(), 7, 0, 1, body, 2)
          == ZLINK_UDP_SUBMIT_OK);
    body[1] = '4';
    std::this_thread::sleep_for(std::chrono::milliseconds(120));

    bool latest = false, other = false;
    CHECK(f.Until([&] {
        while (auto *message = f.server.ReceiveMessage(0, Unreliable)) {
            const auto [data, size] = zlink_udp::PayloadBytes(message);
            CHECK(size >= 12 && data[0] == 1 && data[10] == 'H');
            if (data[1] == 255) {
                const uint8_t expected[] = {1, 255, 0, 0, 0, 1, 0, 42, 0, 1, 'H', '2'};
                CHECK(!latest && size == 900 && std::memcmp(data, expected, sizeof expected) == 0);
                latest = true;
            } else {
                const uint8_t expected[] = {1, 7, 0, 0, 0, 0, 0, 0, 0, 1, 'H', '3'};
                CHECK(!other && size == sizeof expected && std::memcmp(data, expected, size) == 0);
                other = true;
            }
            f.server.ReleaseMessage(0, message);
        }
        return latest && other;
    }));

    f.Send(255, UINT32_MAX, 42, 'a');
    f.ExpectPacket(255, UINT32_MAX, 42, 'a');
    f.Send(255, 0, 42, 'b');
    f.ExpectPacket(255, 0, 42, 'b');
    f.Send(255, UINT32_MAX, 42, 'c');
    f.Send(255, 0, 42, 'd');
    f.Send(255, 0x80000000u, 42, 'e');
    CHECK(!f.Until([&] {
        zlink_udp_packet_event unexpected{};
        if (!zlink_udp_client_poll_packet(f.client.get(), &unexpected, 1)) return false;
        zlink_udp_event_release(&unexpected.event);
        return true;
    }, 40));
    f.Send(255, 1, 43, 'f');
    f.ExpectPacket(255, 1, 43, 'f');
    f.Send(7, 0, 0, 'g');
    f.ExpectPacket(7, 0, 0, 'g');

    f.server.DisconnectClient(0);
    CHECK(f.Until([&] {
        zlink_udp_event event{};
        if (!zlink_udp_client_poll(f.client.get(), &event, 1)) return false;
        const auto type = event.type;
        zlink_udp_event_release(&event);
        return type == ZLINK_UDP_DISCONNECTED;
    }));
    f.Connect();
    f.Send(255, 0, 0, 'h');
    f.ExpectPacket(255, 0, 0, 'h');

    CHECK(zlink_udp_client_send_unreliable(f.client.get(), 255, 0, 1, body, 2)
          == ZLINK_UDP_SUBMIT_OK);
    CHECK(f.Until([&] {
        auto *message = f.server.ReceiveMessage(0, Unreliable);
        if (!message) return false;
        const auto [data, size] = zlink_udp::PayloadBytes(message);
        const uint8_t expected[] = {1, 255, 0, 0, 0, 0, 0, 0, 0, 1, 'H', '4'};
        CHECK(size == sizeof expected && std::memcmp(data, expected, size) == 0);
        f.server.ReleaseMessage(0, message);
        return true;
    }));

    f.Send(255, 1, 0, 'i');
    zlink_udp_event legacy{};
    CHECK(f.Until([&] { return zlink_udp_client_poll(f.client.get(), &legacy, 1) == 1; }));
    const uint8_t legacy_body[] = {'H', 'i'};
    CHECK(legacy.type == ZLINK_UDP_MESSAGE && legacy.channel == Unreliable);
    CHECK(legacy.len == sizeof legacy_body
          && std::memcmp(legacy.data, legacy_body, sizeof legacy_body) == 0);
    zlink_udp_event_release(&legacy);
    return 0;
}
