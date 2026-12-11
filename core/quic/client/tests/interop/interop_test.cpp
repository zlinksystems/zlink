/* SPDX-License-Identifier: MPL-2.0 */

#include "test_support.hpp"

#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <deque>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

extern char **environ;

namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Bytes = std::vector<uint8_t>;

void Require(bool ok, std::string_view message) {
    if (!ok) throw std::runtime_error(std::string(message));
}

class EchoServer {
public:
    EchoServer(char **args, const char *mode) {
        int sockets[2];
        Require(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sockets) == 0, "server control socketpair");
        posix_spawn_file_actions_t actions;
        int status = posix_spawn_file_actions_init(&actions);
        if (status == 0) {
            status = posix_spawn_file_actions_adddup2(&actions, sockets[1], STDIN_FILENO);
            if (status == 0) status = posix_spawn_file_actions_adddup2(&actions, sockets[1], STDOUT_FILENO);
            char *argv[] = {args[1], const_cast<char *>(mode), args[2], args[3], nullptr};
            if (status == 0) status = posix_spawn(&pid_, args[1], &actions, nullptr, argv, environ);
            posix_spawn_file_actions_destroy(&actions);
        }
        close(sockets[1]);
        if (status != 0) {
            close(sockets[0]);
            throw std::runtime_error("could not spawn msquic echo server: " + std::to_string(status));
        }
        fd_ = sockets[0];
    }

    ~EchoServer() {
        close(fd_);
        if (pid_ > 0) {
            kill(pid_, SIGKILL);
            while (waitpid(pid_, nullptr, 0) < 0 && errno == EINTR) {}
        }
    }

    EchoServer(const EchoServer &) = delete;
    EchoServer &operator=(const EchoServer &) = delete;

    uint16_t Port() {
        unsigned port = 0;
        const auto line = ReadLine(Clock::now() + 5s);
        Require(std::sscanf(line.c_str(), "READY %u", &port) == 1 && port != 0 && port <= 65535,
                "expected server READY, got " + line);
        return static_cast<uint16_t>(port);
    }

    void CloseConnections() {
        Command("close\n");
    }

    // Fixes the boundary between pressure and recovery datagrams. The server count must settle (UDP loopback may
    // drop an accepted datagram, which QUIC never retransmits) and can never exceed what the client got accepted.
    void MarkRecovery(uint64_t accepted) {
        const auto deadline = Clock::now() + 3s;
        size_t last = Count("count\n", deadline), stable = 0;
        while (stable < 100) {
            Require(last <= accepted, "server received more DATAGRAMs than the client had accepted: " +
                                          std::to_string(last) + " > " + std::to_string(accepted));
            std::this_thread::sleep_for(1ms);
            const auto now = Count("count\n", deadline);
            stable = now == last ? stable + 1 : 0;
            last = now;
        }
        Require(Count("mark\n", deadline) == last, "extra pressure sequence at recovery boundary");
        std::cout << "pressure server_received=" << last << " client_accepted=" << accepted << std::endl;
    }

    template <typename Observe>
    void Finish(Observe observe) {
        Require(shutdown(fd_, SHUT_WR) == 0, "could not request server shutdown");
        const auto deadline = Clock::now() + 5s;
        for (;;) {
            const auto line = ReadLine(deadline);
            if (line == "DONE") break;
            unsigned channel = 0, sequence = 0;
            int recovery = 0;
            Require(std::sscanf(line.c_str(), "RX %u %u %d", &channel, &sequence, &recovery) == 3,
                    "unexpected server output: " + line);
            observe(channel, sequence, recovery != 0);
        }
        int status = 0;
        pid_t reaped = 0;
        while (Clock::now() < deadline) {
            reaped = waitpid(pid_, &status, WNOHANG);
            if (reaped == pid_ || (reaped < 0 && errno != EINTR)) break;
            std::this_thread::sleep_for(1ms);
        }
        Require(reaped == pid_, "msquic echo server did not exit");
        pid_ = -1;
        Require(WIFEXITED(status) && WEXITSTATUS(status) == 0, "msquic echo server failed");
    }

    void Finish() {
        Finish([](unsigned, unsigned, bool) { Require(false, "unexpected server DATAGRAM observations"); });
    }

private:
    void Command(std::string_view command) {
        Require(send(fd_, command.data(), command.size(), MSG_NOSIGNAL) == static_cast<ssize_t>(command.size()),
                "could not send server command");
    }

    size_t Count(std::string_view command, Clock::time_point deadline) {
        Command(command);
        size_t count = 0;
        const auto line = ReadLine(deadline);
        Require(std::sscanf(line.c_str(), "COUNT %zu", &count) == 1, "unexpected server output: " + line);
        return count;
    }

    std::string ReadLine(Clock::time_point deadline) {
        for (;;) {
            const auto end = input_.find('\n');
            if (end != std::string::npos) {
                std::string line = input_.substr(0, end);
                input_.erase(0, end + 1);
                return line;
            }
            const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
            Require(remaining > 0ms, "timed out reading msquic echo server");
            pollfd descriptor{fd_, POLLIN, 0};
            const auto ready = poll(&descriptor, 1, static_cast<int>(remaining.count()));
            if (ready < 0 && errno == EINTR) continue;
            Require(ready > 0, "timed out polling msquic echo server");
            char buffer[4096];
            const auto size = recv(fd_, buffer, sizeof(buffer), 0);
            if (size < 0 && errno == EINTR) continue;
            Require(size > 0, "msquic echo server exited before sending its next response");
            input_.append(buffer, static_cast<size_t>(size));
        }
    }

    pid_t pid_ = -1;
    int fd_ = -1;
    std::string input_;
};

struct Event {
    zlink_quic_packet_event packet{};
    Event() = default;
    Event(const Event &) = delete;
    Event &operator=(const Event &) = delete;
    ~Event() { zlink_quic_event_release(&packet.event); }
};

class Client {
public:
    Client(uint16_t port, bool skip_validation = true) {
        auto options = test::Options(port);
        options.skip_server_certificate_validation = skip_validation;
        handle = zlink_quic_client_create(&options);
        Require(handle != 0, "create returned invalid client handle");
    }

    ~Client() { zlink_quic_client_destroy(handle); }

    Client(const Client &) = delete;
    Client &operator=(const Client &) = delete;

    void Connect() { Require(zlink_quic_client_connect(handle) == 0, "connect submission"); }

    void Wait(Event &event, std::string_view stage) const {
        const auto deadline = Clock::now() + 5s;
        while (Clock::now() < deadline) {
            if (zlink_quic_client_poll(handle, &event.packet, 1) == 1) return;
            std::this_thread::sleep_for(1ms);
        }
        throw std::runtime_error("missing client event at " + std::string(stage));
    }

    zlink_quic_client_t handle = 0;
};

const char *ReasonName(zlink_quic_reason reason) {
    switch (reason) {
    case ZLINK_QUIC_REASON_NONE: return "NONE";
    case ZLINK_QUIC_CERT_VERIFY_FAILED: return "CERT_VERIFY_FAILED";
    case ZLINK_QUIC_ALPN_MISMATCH: return "ALPN_MISMATCH";
    case ZLINK_QUIC_NO_DATAGRAM: return "NO_DATAGRAM";
    case ZLINK_QUIC_PEER_REFUSED: return "PEER_REFUSED";
    case ZLINK_QUIC_PEER_CLOSED: return "PEER_CLOSED";
    case ZLINK_QUIC_LOCAL_CLOSE: return "LOCAL_CLOSE";
    case ZLINK_QUIC_PROTOCOL_ERROR: return "PROTOCOL_ERROR";
    case ZLINK_QUIC_HANDSHAKE_TIMEOUT: return "HANDSHAKE_TIMEOUT";
    default: return "OTHER";
    }
}

void ExpectConnected(const Client &client) {
    Event received;
    client.Wait(received, "CONNECTED");
    const auto &event = received.packet.event;
    Require(event.type == ZLINK_QUIC_CONNECTED,
            "expected CONNECTED, got reason=" + std::string(ReasonName(event.reason)));
}

void ExpectDisconnected(const Client &client, std::string_view scenario, zlink_quic_reason reason) {
    Event received;
    client.Wait(received, scenario);
    const auto &event = received.packet.event;
    std::cout << scenario << " type=" << event.type << " reason=" << ReasonName(event.reason)
              << '(' << event.reason << ") fallback=" << int(event.fallback_allowed) << std::endl;
    Require(event.type == ZLINK_QUIC_DISCONNECTED, "expected DISCONNECTED");
    Require(event.reason == reason, "expected disconnect reason " + std::string(ReasonName(reason)));
    Require(event.fallback_allowed == 0, "fallback must be disabled");
    Event extra;
    Require(zlink_quic_client_poll(client.handle, &extra.packet, 1) == 0, "event after DISCONNECTED");
}

Bytes Packet(uint16_t header_size, const Bytes &body) {
    const auto payload = static_cast<uint32_t>(body.size() - header_size);
    Bytes packet{uint8_t(header_size >> 8), uint8_t(header_size), uint8_t(payload >> 24),
                 uint8_t(payload >> 16), uint8_t(payload >> 8), uint8_t(payload)};
    packet.insert(packet.end(), body.begin(), body.end());
    return packet;
}

Bytes Pattern(size_t size, unsigned seed) {
    Bytes bytes(size);
    for (size_t i = 0; i < size; ++i) bytes[i] = static_cast<uint8_t>(seed + 31 * i + (i >> 8));
    return bytes;
}

void SendReliable(const Client &client, const Bytes &packet) {
    Require(zlink_quic_client_send(client.handle, packet.data(), packet.size()) == 0, "reliable send rejected");
}

void ExpectBytes(const zlink_quic_event &event, const Bytes &packet, int channel) {
    Require(event.type == ZLINK_QUIC_MESSAGE && event.channel == channel, "unexpected echo event type or channel");
    Require(event.len == packet.size() && event.data != nullptr &&
                std::equal(packet.begin(), packet.end(), event.data),
            "echo PACKET bytes differ");
}

void SendDatagram(const Client &client, uint8_t channel, uint16_t binding, uint16_t header, const Bytes &body) {
    Require(zlink_quic_client_send_unreliable(client.handle, channel, binding, header, body.data(), body.size()) ==
                ZLINK_QUIC_SUBMIT_OK,
            "DATAGRAM submission rejected");
}

void RoundTrip(char **args, unsigned repetitions, bool small_first = false) {
    EchoServer server(args, "echo");
    const auto port = server.Port();
    for (unsigned run = 1; run <= repetitions; ++run) {
        Client client(port);
        client.Connect();
        ExpectConnected(client);

        std::vector<Bytes> packets{
            Packet(13, Pattern(65530, run + 1)), Packet(3, Pattern(27, run)),
            Packet(1, Pattern(2, run + 2)), Packet(4, Pattern(513, run + 3)),
            Packet(7, Pattern(1015, run + 4)), Packet(2, Pattern(20, run + 5))};
        if (small_first) std::swap(packets[0], packets[1]);
        const auto receive = [&](size_t index) {
            Event echoed;
            client.Wait(echoed, "reliable echo " + std::to_string(index + 1) +
                                   " bytes=" + std::to_string(packets[index].size()));
            ExpectBytes(echoed.packet.event, packets[index], 0);
            const auto &info = echoed.packet.info;
            Require(!info.unreliable && info.channel == 0 && info.sequence == 0 && info.binding_generation == 0,
                    "reliable echo has DATAGRAM metadata");
        };
        for (size_t i = 0; i < 2; ++i) {
            SendReliable(client, packets[i]);
            receive(i);
        }
        for (size_t i = 2; i < packets.size(); ++i) SendReliable(client, packets[i]);
        for (size_t i = 2; i < packets.size(); ++i) receive(i);

        constexpr uint8_t channel = 37;
        for (uint32_t sequence = 0; sequence < 2; ++sequence) {
            const uint16_t generation = static_cast<uint16_t>(0x2194 + sequence);
            const auto body = Pattern(29, run + sequence);
            const auto before = zlink_quic_client_get_stats(client.handle);
            // Wait for the connection's pacing deadline after the stream exchange.
            std::this_thread::sleep_for(15ms);
            SendDatagram(client, channel, generation, 5, body);
            Event echoed;
            client.Wait(echoed, "DATAGRAM echo");
            ExpectBytes(echoed.packet.event, Packet(5, body), 1);
            const auto &info = echoed.packet.info;
            Require(info.unreliable == 1, "DATAGRAM unreliable differs");
            Require(info.channel == channel, "DATAGRAM channel differs");
            Require(info.sequence == sequence, "DATAGRAM sequence differs");
            Require(info.binding_generation == generation, "DATAGRAM binding_generation differs");
            Require(zlink_quic_client_get_stats(client.handle).datagram_accepted == before.datagram_accepted + 1,
                    "DATAGRAM echo without one transport acceptance");
        }

        zlink_quic_client_close(client.handle);
        ExpectDisconnected(client, "local-close", ZLINK_QUIC_LOCAL_CLOSE);
        std::cout << "V2 " << run << '/' << repetitions << " PASS" << std::endl;
    }
    server.Finish();
}

void Negative(char **args, std::string_view scenario) {
    const char *mode = "echo";
    zlink_quic_reason reason = ZLINK_QUIC_REASON_NONE;
    if (scenario == "alpn") {
        mode = "alpn";
        reason = ZLINK_QUIC_ALPN_MISMATCH;
    } else if (scenario == "no-datagram") {
        mode = "no-datagram";
        reason = ZLINK_QUIC_NO_DATAGRAM;
    } else if (scenario == "untrusted-cert") {
        reason = ZLINK_QUIC_CERT_VERIFY_FAILED;
    } else if (scenario == "refuse") {
        mode = "refuse";
        reason = ZLINK_QUIC_PEER_REFUSED;
    } else if (scenario == "peer-close" || scenario == "peer-close-early") {
        reason = ZLINK_QUIC_PEER_CLOSED;
    }
    Require(reason != ZLINK_QUIC_REASON_NONE, "unknown scenario");
    EchoServer server(args, mode);
    {
        Client client(server.Port(), scenario != "untrusted-cert");
        client.Connect();
        if (scenario == "peer-close" || scenario == "peer-close-early") {
            ExpectConnected(client);
            if (scenario == "peer-close") {
                // One reliable echo proves the server's HANDSHAKE_DONE arrived before the server closes.
                const auto packet = Packet(3, Pattern(27, 1));
                SendReliable(client, packet);
                Event echoed;
                client.Wait(echoed, "peer-close echo");
                ExpectBytes(echoed.packet.event, packet, 0);
            }
            server.CloseConnections();
        }
        ExpectDisconnected(client, scenario, reason);
    }
    server.Finish();
}

constexpr unsigned kChannels = 128;
// Spec 08-stream.ko.md:170 keeps one unsent DATAGRAM per channel, so at most kChannels slots are occupied. The test
// can only observe submissions minus settled counters, and a frame that the I/O turn has already taken out of its slot
// stays unsettled until ngtcp2 accepts or refuses it (spec :175; io.cpp DatagramTurn holds it in the single
// datagram_wire_). That one in-hand frame is the +1; it is not a general margin. Slot occupancy and the in-hand frame
// cannot be told apart from the public stats, so the bound is the sum.
constexpr unsigned kMaxUnsettled = kChannels + 1;

uint64_t Pending(const Client &client, uint64_t submissions) {
    const auto stats = zlink_quic_client_get_stats(client.handle);
    const auto settled = stats.datagram_accepted + stats.datagram_not_accepted + stats.unreliable_replaced;
    Require(settled <= submissions, "DATAGRAM counted as settled more than once");
    // An offer in flight can only increase this upper bound on occupied slots.
    return submissions - settled;
}

void Pressure(char **args, unsigned hz) {
    EchoServer server(args, "pressure");
    unsigned ticks = 0;
    uint64_t submissions = 0, max_pending = 0, dropped = 0, accepted = 0, replaced = 0;
    size_t echoes = 0;
    {
        Client client(server.Port());
        client.Connect();
        ExpectConnected(client);
        const auto body = Pattern(880, 11);
        std::deque<Bytes> expected;
        auto last_echo = Clock::now();
        const auto drain = [&] {
            for (;;) {
                Event received;
                if (!zlink_quic_client_poll(client.handle, &received.packet, 1)) break;
                Require(!expected.empty(), "unexpected reliable echo");
                ExpectBytes(received.packet.event, expected.front(), 0);
                expected.pop_front();
                ++echoes;
                last_echo = Clock::now();
            }
        };
        const auto start = Clock::now();
        const auto period = std::chrono::nanoseconds(1000000000 / hz);
        for (; ticks < 2 * hz; ++ticks) {
            expected.push_back(Packet(3, Pattern(128, ticks)));
            SendReliable(client, expected.back());
            for (unsigned channel = 0; channel < kChannels; ++channel) {
                SendDatagram(client, static_cast<uint8_t>(channel), 1, 3, body);
                ++submissions;
            }
            max_pending = std::max(max_pending, Pending(client, submissions));
            Require(max_pending <= kMaxUnsettled, "occupied DATAGRAM slots plus the frame in hand exceed channels + 1");
            const auto next = start + (ticks + 1) * period;
            while (Clock::now() < next) {
                drain();
                std::this_thread::sleep_for(1ms);
            }
            max_pending = std::max(max_pending, Pending(client, submissions));
            Require(max_pending <= kMaxUnsettled, "occupied DATAGRAM slots plus the frame in hand exceed channels + 1");
            Require(Clock::now() - last_echo < 300ms, "reliable echo stalled during DATAGRAM pressure");
        }
        const auto deadline = Clock::now() + 2s;
        while (Clock::now() < deadline) {
            drain();
            if (expected.empty() && Pending(client, submissions) == 0) break;
            std::this_thread::sleep_for(1ms);
        }
        Require(expected.empty() && echoes == ticks, "reliable echoes missing during DATAGRAM pressure");
        const auto pressured = zlink_quic_client_get_stats(client.handle);
        dropped = pressured.datagram_not_accepted;
        accepted = pressured.datagram_accepted;
        replaced = pressured.unreliable_replaced;
        Require(dropped > 0, "no DATAGRAM transport refusal during pressure");
        Require(Pending(client, submissions) == 0, "DATAGRAM slots did not drain");
        server.MarkRecovery(accepted);
        // Send one fresh sequence per channel after pressure, with time for pacing and ACKs.
        for (unsigned channel = 0; channel < kChannels; ++channel) {
            std::this_thread::sleep_for(4ms);
            SendDatagram(client, static_cast<uint8_t>(channel), 2, 3, Pattern(20, channel));
            const auto recover_by = Clock::now() + 1s;
            while (Pending(client, submissions + channel + 1) && Clock::now() < recover_by)
                std::this_thread::sleep_for(1ms);
        }
        const auto recovered = zlink_quic_client_get_stats(client.handle);
        Require(recovered.datagram_accepted == accepted + kChannels &&
                    recovered.datagram_not_accepted == dropped &&
                    recovered.unreliable_replaced == replaced,
                "pressure backlog replayed or fresh sequence refused");
        zlink_quic_client_close(client.handle);
        ExpectDisconnected(client, "pressure-local-close", ZLINK_QUIC_LOCAL_CLOSE);
    }

    // Spec :177 lets the receiver see packets out of order, so a lower sequence after a higher one is only counted
    // and printed. Duplicates (one wire sequence delivered twice) and old sequences after pressure lifted fail.
    std::array<int64_t, kChannels> last;
    last.fill(-1);
    std::array<std::vector<bool>, kChannels> seen;
    for (auto &row : seen) row.assign(ticks + 1, false);
    uint64_t decreases = 0;
    std::array<bool, kChannels> fresh{};
    uint64_t old_received = 0;
    server.Finish([&](unsigned channel, unsigned sequence, bool recovery) {
        Require(channel < kChannels && sequence <= ticks, "unexpected raw server channel or sequence");
        Require(!recovery || sequence == ticks, "server received an old DATAGRAM after pressure lifted");
        Require(!seen[channel][sequence], "server saw the same DATAGRAM sequence twice on a channel");
        seen[channel][sequence] = true;
        if (int64_t(sequence) < last[channel]) {
            ++decreases;
            std::cerr << "v5 receive-order decrease: channel=" << channel << " previous=" << last[channel]
                      << " new=" << sequence << " recovery=" << recovery << std::endl;
        }
        last[channel] = std::max<int64_t>(last[channel], sequence);
        if (sequence == ticks) fresh[channel] = true;
        else ++old_received;
    });
    Require(std::all_of(fresh.begin(), fresh.end(), [](bool ok) { return ok; }),
            "server missing fresh post-pressure sequence");
    Require(old_received <= accepted, "server received a rejected pressure DATAGRAM");
    std::cout << "V5 hz=" << hz << " submissions=" << submissions << " refused=" << dropped
              << " accepted=" << accepted << " replaced=" << replaced << " drop_ratio="
              << static_cast<double>(dropped) / submissions << " sampled_max_slots=" << max_pending
              << " channels=" << kChannels << " pressure_received=" << old_received
              << " recovered=" << kChannels << " receive_decreases=" << decreases << " duplicates=0 reliable_echoes=" << echoes << '/' << ticks
              << std::endl;
}

}  // namespace

int main(int argc, char **argv) {
    if (argc != 5) {
        std::cerr << "usage: interop_test <server> <cert> <key> <scenario>\n";
        return 2;
    }
    const std::string_view scenario = argv[4];
    try {
        if (scenario == "v2") RoundTrip(argv, 10);
        else if (scenario == "v2-once") RoundTrip(argv, 1);
        else if (scenario == "v2-window") RoundTrip(argv, 1, true);
        else if (scenario == "v5-20") Pressure(argv, 20);
        else if (scenario == "v5-60") Pressure(argv, 60);
        else Negative(argv, scenario);
    } catch (const std::exception &error) {
        std::cerr << scenario << ": " << error.what() << '\n';
        return 1;
    }
}
