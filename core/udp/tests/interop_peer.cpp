/* SPDX-License-Identifier: MPL-2.0 */
#include "yojimbo.h"
#include "netcode.h"
#include "reliable.h"
#include "../client/include/zlink_udp_client.h"
#include "../server/message.hpp"
#include "../server/fast_tick.hpp"
#include "../channel/channel.hpp"
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <ctime>
#include <cstring>
#include <cstdlib>
#include <thread>
#include <deque>
#include <random>
#include <array>
#include <cerrno>
#include <memory>
#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace yojimbo;
namespace {
const uint64_t ProtocolId = 0x11223344556677ULL;
uint32_t ReliableCount = 10000;
uint32_t UnreliableCount = 10000;
const size_t MaxFrameSize = 65536;
const size_t SmallFrameSize = 32;
const size_t StreamPrefixSize = 6;
const size_t StreamHeaderSize = 8;
const int ReliableChannel = 0;
const int UnreliableChannel = 1;
const uint8_t PrivateKey[KeyBytes] = {};
int port = 49381;
uint64_t bandwidth_bps = 0;
bool unlimited_shaper = false;
bool legacy_packets = false;
bool test_send_budget = false;
bool test_throughput = false;
bool receipt_only = false;
bool product_server = false;
int timeout_seconds = 8;
// Tick experiments (#6533). Defaults keep the harness behaviour: send -> receive -> advance,
// 16 ms with a bandwidth cap (else 2 ms), and a 1 ms polling wait.
int tick_ms = 0;                  // --tick-ms: override the tick period of this peer
bool server_product_order = false; // --server-product-order: advance -> receive -> app -> send (server.cpp Tick)
int server_fast_tick_ms = 0;      // --server-fast-tick-ms: adaptive fast tick to busy clients (needs product order)
bool server_timer_wait = false;   // --server-timer-wait: sleep until the next tick like the asio timer
int idle_ms = 0;                  // --idle-ms: client waits after connecting; server reports idle CPU
int idle_probe_ms = 0;
int outage_ms = 0;
uint32_t reliable_window = 0;
constexpr int LinkDelayMs = 40;
constexpr int DefaultLossPermille = 50;
int BandwidthLossPermille = 10;
uint32_t ThroughputSeed = 1;
bool fixed_loss_positions = false;
std::chrono::steady_clock::time_point transfer_started;
std::vector<double> unreliable_ages_ms;

double Now() {
    using Clock = std::chrono::steady_clock;
    static const auto origin = Clock::now();
    return 100.0 + std::chrono::duration<double>(Clock::now() - origin).count();
}

// Test-only IPv4 UDP link: loss and propagation delay precede a byte-rate
// serializer, matching NetworkSimulator's impairment-before-adapter-send path.
class PacketLink {
public:
    explicit PacketLink(bool server, bool open_socket = true) : loss_stream_base_(server ? 0 : 2) {
        if (test_send_budget || test_throughput) rng_.seed(ThroughputSeed + (server ? 0 : 1));
        if (!open_socket) return;
        fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        sockaddr_in local{}; local.sin_family=AF_INET; local.sin_addr.s_addr=htonl(INADDR_LOOPBACK);
        local.sin_port=htons(server ? uint16_t(port) : 0);
        if (fd_ < 0 || bind(fd_, reinterpret_cast<sockaddr*>(&local), sizeof local) != 0) std::abort();
        fcntl(fd_, F_SETFL, fcntl(fd_, F_GETFL, 0) | O_NONBLOCK);
    }
    ~PacketLink() { if (fd_ >= 0) close(fd_); }
    template <typename Peer>
    void SendPacedTick(Peer &peer, bool has_reliable) {
        for (int round = 0; round < zlink_udp::MaxSendRoundsPerTick; ++round) {
            if (round > 0 && !has_reliable) break;
            RefillBudget();
            // Reserve room for an encrypted datagram and transport control.
            if (credit_ < MaxAdapterPacketBytes + 512) break;
            const auto before = wire_bytes_;
            peer.SendPackets();
            if (wire_bytes_ == before) break;
            if (round > 0) ++additional_rounds_;
        }
    }
    bool ReportBudget(const char *label) const {
        std::printf("%s burst wire_bytes=%llu extra_rounds=%llu budget_excess=%llu\n",
                    label, (unsigned long long)wire_bytes_, (unsigned long long)additional_rounds_,
                    (unsigned long long)budget_excess_);
        return budget_excess_ == 0 && drops_ == 0;
    }
    void Send(const Address &to, const uint8_t *data, int bytes) {
        // Include loss, control traffic and retransmission in the sender's byte budget.
        if (test_throughput) {
            RefillBudget();
            credit_ -= bytes;
            wire_bytes_ += bytes;
            if (credit_ < 0) ++budget_excess_;
        }
        // Block fragments are at least the remaining fragment payload size; control frames stay below 256 bytes.
        const int remainder = static_cast<int>(MaxFrameSize % zlink_udp::BlockFragmentBytes);
        const bool block_datagram = (test_throughput || fixed_loss_positions) &&
            bytes >= remainder && zlink_udp::FastTickPolicy::IsLargeDatagram(data, bytes);
        if (test_throughput && block_datagram) ++block_datagrams_;
        const auto now = Clock::now();
        const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now - transfer_started).count();
        if (outage_ms && elapsed_ms >= 2000 && elapsed_ms < 2000 + outage_ms) {
            ++outage_drops_;
            return;
        }
        const int loss_per_mille = bandwidth_bps ? BandwidthLossPermille : DefaultLossPermille;
        const int loss_sample = fixed_loss_positions
            ? FixedLossSample(block_datagram)
            : std::uniform_int_distribution<int>(0, 999)(rng_);
        if (loss_sample < loss_per_mille) {
            ++loss_;
            return;
        }
        const bool rate_limited = bandwidth_bps && !unlimited_shaper;
        if (rate_limited) {
            // The byte cap includes packets retained during 40 ms propagation.
            // The serialization queue is therefore about 210 ms, not 250 ms.
            const size_t cap = std::max<size_t>(1200, bandwidth_bps / 8 / 4);
            if (queued_bytes_ + size_t(bytes) > cap) {
                ++drops_;
                if (drops_ < 4) std::fprintf(stderr, "drop bytes=%d queued=%zu cap=%zu\n", bytes, queued_bytes_, cap);
                return;
            }
        }
        const auto start = rate_limited ? std::max(now, next_send_) : now;
        const auto serialization = rate_limited
            ? std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(double(bytes) * 8.0 / bandwidth_bps))
            : Clock::duration::zero();
        Packet p; p.to = to; p.size = bytes; std::copy(data, data + bytes, p.data.begin());
        p.enqueued = now;
        p.due = start + std::chrono::milliseconds(LinkDelayMs) + serialization;
        queue_.push_back(std::move(p));
        queued_bytes_ += bytes;
        if (rate_limited) next_send_ = start + serialization;
    }
    int Receive(Address &from, uint8_t *data, int max, PacketLink *inbound = nullptr) {
        Drain();
        if (!inbound) return ReadSocket(from, data, max);

        while (const int bytes = ReadSocket(from, data, max))
            inbound->Send(from, data, bytes);
        if (!inbound->Ready()) return 0;
        const auto &packet = inbound->queue_.front();
        from = packet.to;
        const int size = packet.size;
        std::copy_n(packet.data.begin(), size, data);
        inbound->Pop();
        return size;
    }
    Address LocalAddress() const {
        sockaddr_in local{};
        socklen_t size = sizeof local;
        if (getsockname(fd_, reinterpret_cast<sockaddr *>(&local), &size) != 0) std::abort();
        return Address(127, 0, 0, 1, ntohs(local.sin_port));
    }
    void Forward(const Address &to, const uint8_t *data, int size) {
        const auto address = Native(to);
        sendto(fd_, data, size, 0, reinterpret_cast<const sockaddr *>(&address), sizeof address);
    }
    bool Pending() const { return !queue_.empty(); }
    void Flush() {
        while (Pending()) {
            std::this_thread::sleep_until(queue_.front().due);
            Drain();
        }
    }
    void Report(const char *label) { std::sort(delays_.begin(),delays_.end()); double p=delays_.empty()?0:delays_[(delays_.size()-1)*99/100]; std::printf("%s shaper_drop=%llu loss_drop=%llu outage_drop=%llu queue_delay_p99_ms=%.3f\n",label,(unsigned long long)drops_,(unsigned long long)loss_,(unsigned long long)outage_drops_,p); }
    bool ReportBlockRetries(const char *label, uint32_t blocks) const {
        const uint64_t remainder = MaxFrameSize % zlink_udp::BlockFragmentBytes;
        const uint64_t fragments_per_block =
            (MaxFrameSize + zlink_udp::BlockFragmentBytes - 1) / zlink_udp::BlockFragmentBytes;
        const uint64_t unique = blocks * fragments_per_block;
        if (block_datagrams_ < unique) {
            std::fprintf(stderr, "%s block datagrams=%llu expected at least %llu\n", label,
                         (unsigned long long)block_datagrams_, (unsigned long long)unique);
            return false;
        }
        const uint64_t retries = block_datagrams_ - unique;
        const uint64_t minimum_retry_payload_bytes = retries * (remainder ? remainder : zlink_udp::BlockFragmentBytes);
        const uint64_t maximum_retry_payload_bytes = retries * zlink_udp::BlockFragmentBytes;
        std::printf("%s block datagrams=%llu retransmit_packets=%llu retransmit_payload_bytes=%llu\n",
                    label, (unsigned long long)block_datagrams_, (unsigned long long)retries,
                    (unsigned long long)maximum_retry_payload_bytes);
        std::printf("%s retransmit_payload_bytes_range=%llu..%llu\n", label,
                    (unsigned long long)minimum_retry_payload_bytes,
                    (unsigned long long)maximum_retry_payload_bytes);
        return true;
    }
private:
    int FixedLossSample(bool block_datagram) {
        // Sequence block-sized datagrams separately so changes in control traffic
        // do not shift their loss positions.
        const uint64_t stream = loss_stream_base_ + block_datagram;
        const uint64_t sequence = loss_sequence_[block_datagram]++;
        uint64_t key = (uint64_t(ThroughputSeed) << 32) + 4 * sequence + stream;
        key = (key ^ (key >> 30)) * 0xbf58476d1ce4e5b9ULL;
        key = (key ^ (key >> 27)) * 0x94d049bb133111ebULL;
        return static_cast<int>((key ^ (key >> 31)) % 1000);
    }

    using Clock=std::chrono::steady_clock;
    struct Packet { Address to; std::array<uint8_t,MaxAdapterPacketBytes> data{}; int size=0; Clock::time_point due{},enqueued{}; };
    sockaddr_in Native(const Address &a) const { sockaddr_in x{}; x.sin_family=AF_INET; std::memcpy(&x.sin_addr.s_addr,a.GetAddress4(),4); x.sin_port=htons(a.GetPort()); return x; }
    int ReadSocket(Address &from, uint8_t *data, int max) {
        sockaddr_in peer{}; socklen_t n=sizeof peer;
        int bytes=recvfrom(fd_,data,max,0,reinterpret_cast<sockaddr*>(&peer),&n);
        if (bytes <= 0) return 0;
        uint8_t ip[4]; std::memcpy(ip,&peer.sin_addr.s_addr,4); from=Address(ip,ntohs(peer.sin_port));
        return bytes;
    }
    bool Ready() const { return Pending() && queue_.front().due <= Clock::now(); }
    void Pop() {
        const auto &packet = queue_.front();
        const double delay = std::chrono::duration<double, std::milli>(Clock::now() - packet.enqueued).count();
        delays_.push_back(std::max(0.0, delay - LinkDelayMs));
        queued_bytes_ -= packet.size;
        queue_.pop_front();
    }
    void Drain() {
        while (Ready()) {
            const auto &packet = queue_.front();
            Forward(packet.to, packet.data.data(), packet.size);
            Pop();
        }
    }
    int fd_=-1; std::deque<Packet> queue_; size_t queued_bytes_=0;
    Clock::time_point next_send_{}; uint64_t drops_=0,loss_=0,outage_drops_=0; std::vector<double> delays_; std::mt19937 rng_{std::random_device{}()};
    const uint64_t loss_stream_base_;
    std::array<uint64_t, 2> loss_sequence_{};
    uint64_t block_datagrams_ = 0;
    static constexpr double BurstCredit = 3 * MaxAdapterPacketBytes;
    double credit_ = BurstCredit;
    Clock::time_point budget_time_ = Clock::now();
    uint64_t wire_bytes_ = 0, additional_rounds_ = 0, budget_excess_ = 0;
    void RefillBudget() {
        const auto now = Clock::now();
        credit_ = std::min(BurstCredit, credit_ +
            std::chrono::duration<double>(now - budget_time_).count() * bandwidth_bps / 8);
        budget_time_ = now;
    }
};

class StressAdapter final : public Adapter {
public:
    explicit StressAdapter(bool server) : link(server) {
        if (!server && product_server) inbound = std::make_unique<PacketLink>(true, false);
    }
    MessageFactory *CreateMessageFactory(Allocator &allocator) override {
        return YOJIMBO_NEW(allocator, zlink_udp::PayloadFactory, allocator);
    }
    bool UseCustomPacketIO() const override { return true; }
    void SendPacket(const Address &to,const uint8_t *data,int bytes) override { ++sent_packets; link.Send(to,data,bytes); }
    int ReceivePacket(Address &from,uint8_t *data,int max) override {
        const int bytes = link.Receive(from, data, max, inbound.get());
        if (idle_probe_ms && bytes > 0 && (data[0] & 0x0f) == 5) {
            const auto at = std::chrono::steady_clock::now().time_since_epoch();
            std::printf("idle payload at=%.6f\n", std::chrono::duration<double>(at).count());
        }
        // The harness has one client, slot 0; a multi-client server maps the address to its slot.
        if (fast_tick && zlink_udp::FastTickPolicy::IsLargeDatagram(data, bytes))
            fast_tick->NoteLargeDatagram(0, Now());
        return bytes;
    }
    void OnServerClientDisconnected(int client) override {
        if (fast_tick) fast_tick->Reset(client);
    }
    PacketLink link;
    std::unique_ptr<PacketLink> inbound;
    uint64_t sent_packets = 0;
    zlink_udp::FastTickPolicy *fast_tick = nullptr;
};
class TestServer final : public zlink_udp::FastTickServer {
public:
    using FastTickServer::FastTickServer;
};
double ProcessCpuSeconds() {
    timespec t{};
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &t);
    return double(t.tv_sec) + double(t.tv_nsec) / 1e9;
}
class TestClient final : public Client {
public:
    using Client::Client;
    uint64_t FragmentDatagramsSent() {
        return reliable_endpoint_counters(GetEndpoint())[RELIABLE_ENDPOINT_COUNTER_NUM_FRAGMENTS_SENT];
    }
};

ClientServerConfig MakeConfig() {
    ClientServerConfig config = zlink_udp::Config(ProtocolId);
    config.networkSimulator = false;
    config.timeout = timeout_seconds;
    if (legacy_packets) { config.maxPacketSize = 70 * 1024; config.maxPacketFragments = 70; }
    return config;
}
std::vector<uint8_t> Payload(uint32_t sequence, size_t size) {
    const size_t frame_header = StreamPrefixSize + StreamHeaderSize;
    if (size < frame_header + 4) return {};
    std::vector<uint8_t> bytes(size);
    const uint16_t header_size = StreamHeaderSize;
    const uint32_t payload_size = static_cast<uint32_t>(size - frame_header);
    bytes[0] = uint8_t(header_size >> 8); bytes[1] = uint8_t(header_size);
    bytes[2] = uint8_t(payload_size >> 24); bytes[3] = uint8_t(payload_size >> 16);
    bytes[4] = uint8_t(payload_size >> 8); bytes[5] = uint8_t(payload_size);
    for (size_t i = StreamPrefixSize; i < frame_header; ++i) bytes[i] = uint8_t(i * 13u);
    bytes[frame_header] = uint8_t(sequence >> 24); bytes[frame_header + 1] = uint8_t(sequence >> 16);
    bytes[frame_header + 2] = uint8_t(sequence >> 8); bytes[frame_header + 3] = uint8_t(sequence);
    for (size_t i = frame_header + 4; i < size; ++i) bytes[i] = uint8_t(sequence * 29u + i * 17u);
    return bytes;
}
uint32_t Sequence(const std::vector<uint8_t> &bytes) {
    if (bytes.size() < StreamPrefixSize + StreamHeaderSize + 4) return 0;
    return uint32_t(bytes[14]) << 24 | uint32_t(bytes[15]) << 16 | uint32_t(bytes[16]) << 8 | bytes[17];
}
uint32_t GameSequence(const std::vector<uint8_t> &body) {
    if (body.size() < StreamHeaderSize + 4) return 0;
    return uint32_t(body[8]) << 24 | uint32_t(body[9]) << 16 | uint32_t(body[10]) << 8 | body[11];
}
bool IsExpectedPayload(const std::vector<uint8_t> &actual, uint32_t sequence) {
    const size_t size = bandwidth_bps || sequence == ReliableCount ? MaxFrameSize : SmallFrameSize;
    return actual == Payload(sequence, size);
}
bool CheckBudgetPayload(const uint8_t *data, size_t size, uint32_t &received) {
    const auto expected = Payload(received + 1, MaxFrameSize);
    if (received == ReliableCount || size != expected.size() ||
        std::memcmp(data, expected.data(), size) != 0) return false;
    ++received;
    return true;
}

struct SendWindow {
    uint32_t sent = 0;
    uint32_t retried = 0;
    uint64_t busy = 0;
    bool retry = false;

    template <typename Send>
    bool Submit(uint32_t completed, Send send, uint32_t available = ReliableCount,
                size_t payload_size = MaxFrameSize) {
        while (sent < available && sent - completed < reliable_window) {
            const auto bytes = Payload(sent + 1, payload_size);
            const int result = send(bytes);
            if (result == ZLINK_UDP_SEND_BUSY) {
                ++busy;
                retry = true;
                return true;
            }
            if (result != 0) {
                std::fprintf(stderr, "reliable submit failed sequence=%u result=%d\n", sent + 1, result);
                return false;
            }
            ++sent;
            if (retry) {
                ++retried;
                retry = false;
            }
        }
        return true;
    }

    int Report(const char *peer, uint32_t received) const {
        std::printf("%s send budget window=%u bandwidth=%llu rtt=%dms loss=%g%% sent=%u received=%u busy=%llu retried=%u disconnects=0\n",
                    peer, reliable_window, static_cast<unsigned long long>(bandwidth_bps),
                    2 * LinkDelayMs, BandwidthLossPermille / 10.0, sent, received,
                    static_cast<unsigned long long>(busy), retried);
        return sent == ReliableCount && received == ReliableCount && busy > 0 && retried > 0 ? 0 : 16;
    }
};
template <typename Create, typename Send>
int SubmitBudgeted(zlink_udp::ReliableSendBudget &budget, size_t size, Create create, Send send) {
    using Result = zlink_udp::ReliableSendBudget::Result;
    const auto result = budget.Submit(size, create, send);
    if (result == Result::Busy) return ZLINK_UDP_SEND_BUSY;
    return result == Result::Sent ? 0 : -1;
}

#if defined(ZLINK_UDP_PEER_SERVER)
int BudgetServer(Server &server, zlink_udp::ReliableSendBudget &budget) {
    SendWindow window;
    uint32_t received = 0;
    bool connected = false;
    auto tick = std::chrono::steady_clock::now();
    while (true) {
        server.ReceivePackets();
        server.AdvanceTime(Now());
        if (server.IsClientConnected(0)) {
            connected = true;
            while (auto *message = server.ReceiveMessage(0, ReliableChannel)) {
                const bool valid = zlink_udp::IsPayloadMessage(message) && [&] {
                    auto [data, size] = zlink_udp::PayloadBytes(message);
                    return CheckBudgetPayload(data, size, received);
                }();
                server.ReleaseMessage(0, message);
                if (!valid) return 12;
            }
            // Start a burst after receiving the full request stream.
            if (received == ReliableCount && !window.Submit(0, [&](const auto &bytes) {
                if (!server.CanSendMessage(0, ReliableChannel)) return -1;
                return SubmitBudgeted(budget, bytes.size(),
                    [&] { return zlink_udp::CreatePayload(server, 0, ReliableChannel, bytes.data(), bytes.size()); },
                    [&](auto *message) { server.SendMessage(0, ReliableChannel, message); });
            })) return 9;
        } else if (connected) {
            const int reason = server.GetClientDisconnectReason(0);
            if (reason == YOJIMBO_SERVER_CLIENT_DISCONNECT_REASON_DISCONNECTED &&
                received == ReliableCount && window.sent == ReliableCount)
                return window.Report("server", received);
            std::fprintf(stderr, "server disconnected received=%u sent=%u reason=%d\n", received, window.sent, reason);
            return 14;
        }
        server.SendPackets();
        tick += std::chrono::milliseconds(16);
        std::this_thread::sleep_until(tick);
    }
}
#else
int BudgetClient() {
    std::unique_ptr<zlink_udp_client, decltype(&zlink_udp_client_destroy)> client(
        zlink_udp_client_create(ProtocolId, 1), zlink_udp_client_destroy);
    if (!client) return 8;
    PacketLink link(false);
    const Address server(127, 0, 0, 1, port);
    char public_text[MaxAddressLength], internal_text[MaxAddressLength];
    const char *public_address = link.LocalAddress().ToString(public_text, sizeof public_text);
    const char *internal_address = server.ToString(internal_text, sizeof internal_text);
    uint8_t token[ZLINK_UDP_CONNECT_TOKEN_BYTES], user_data[NETCODE_USER_DATA_BYTES]{};
    if (netcode_generate_connect_token(1, &public_address, &internal_address, 60, timeout_seconds,
            1, ProtocolId, PrivateKey, user_data, token) != NETCODE_OK ||
        zlink_udp_client_connect(client.get(), token, sizeof token) != 0) return 8;

    // Shape the ABI client's outbound link. The interop server already shapes replies.
    Address client_address;
    auto relay = [&] {
        uint8_t data[MaxAdapterPacketBytes];
        Address from;
        while (const int bytes = link.Receive(from, data, sizeof data)) {
            if (from == server) {
                if (client_address.IsValid()) link.Forward(client_address, data, bytes);
            } else {
                client_address = from;
                link.Send(server, data, bytes);
            }
        }
    };
    SendWindow window;
    uint32_t received = 0;
    bool connected = false;
    auto tick = std::chrono::steady_clock::now();
    while (received < ReliableCount) {
        relay();
        if (zlink_udp_client_update(client.get(), Now()) != 0) return 11;
        zlink_udp_event event{};
        while (zlink_udp_client_poll(client.get(), &event, 1)) {
            if (event.type == ZLINK_UDP_CONNECTED) connected = true;
            if (event.type == ZLINK_UDP_DISCONNECTED) {
                std::fprintf(stderr, "client disconnected received=%u sent=%u reason=%d(%s)\n",
                    received, window.sent, event.reason, zlink_udp_client_disconnect_reason_string(event.reason));
                zlink_udp_event_release(&event);
                return 14;
            }
            const bool valid = event.type != ZLINK_UDP_MESSAGE ||
                (event.channel == ReliableChannel && CheckBudgetPayload(event.data, event.len, received));
            zlink_udp_event_release(&event);
            if (!valid) return 12;
        }
        if (connected && !window.Submit(received, [&](const auto &bytes) {
            return zlink_udp_client_send(client.get(), ReliableChannel, bytes.data(), bytes.size());
        })) return 9;
        tick += std::chrono::milliseconds(16);
        std::this_thread::sleep_until(tick);
    }
    client.reset();
    do {
        relay();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    } while (link.Pending());
    return window.Report("client", received);
}
#endif

bool Send(Client &client, int channel, const std::vector<uint8_t> &bytes) {
    auto *message = legacy_packets ? client.CreateMessage(zlink_udp::PayloadMessageType)
                                   : zlink_udp::CreatePayload(client, channel, bytes.data(), bytes.size());
    if (!message) return false;
    if (legacy_packets) static_cast<zlink_udp::PayloadMessage *>(message)->bytes = bytes;
    client.SendMessage(channel, message);
    return true;
}
bool Send(Server &server, int client, int channel, const std::vector<uint8_t> &bytes) {
    auto *message = legacy_packets ? server.CreateMessage(client, zlink_udp::PayloadMessageType)
                                   : zlink_udp::CreatePayload(server, client, channel, bytes.data(), bytes.size());
    if (!message) return false;
    if (legacy_packets) static_cast<zlink_udp::PayloadMessage *>(message)->bytes = bytes;
    server.SendMessage(client, channel, message);
    return true;
}

int server_main() {
    auto config = MakeConfig();
    zlink_udp::FastTickPolicy fast_tick;
    StressAdapter adapter(true);
    zlink_udp::ReliableSendBudget budget;
    TestServer server(GetDefaultAllocator(), PrivateKey, Address("127.0.0.1", port), config, adapter, Now());
    if (!server.Start(1)) return 2;
#if defined(ZLINK_UDP_PEER_SERVER)
    if (test_send_budget) {
        const int result = BudgetServer(server, budget);
        server.Stop();
        return result;
    }
#endif
    SendWindow echoes;
    uint32_t reliable_received = 0;
    double reliable_completion_s = 0.0;
    uint32_t unreliable_received = 0;
    uint32_t last_unreliable = 0;
    std::chrono::steady_clock::time_point last_unreliable_at;
    double unreliable_gap_max_ms = 0.0;
    zlink_udp::ChannelLayer unreliable_receiver([] { return uint64_t(Now() * 1000.0); });
    std::chrono::steady_clock::time_point completion_started;
    using SteadyClock = std::chrono::steady_clock;
    const auto base_period = std::chrono::milliseconds(tick_ms ? tick_ms : (bandwidth_bps ? 16 : 2));
    const auto fast_period = std::chrono::milliseconds(server_fast_tick_ms);
    if (server_fast_tick_ms) adapter.fast_tick = &fast_tick;
    struct OneClient {
        TestServer &server;
        zlink_udp::FastTickPolicy &policy;
        void SendPackets() { policy.SendFast(server, 0); }
    } fast_peer{server, fast_tick};
    uint64_t ticks = 0, fast_ticks = 0, fast_sends = 0;
    auto send_all = [&] {
        if (test_throughput && server.IsClientConnected(0))
            adapter.link.SendPacedTick(server, server.HasMessagesToSend(0, ReliableChannel));
        else
            server.SendPackets();
        if (server_fast_tick_ms && server.IsClientConnected(0)) fast_tick.NoteSent(server, 0);
    };
    auto send_fast = [&] {
        if (!server.IsClientConnected(0) || !fast_tick.Busy(server, 0, Now())) return;
        const auto before = adapter.sent_packets;
        if (test_throughput) adapter.link.SendPacedTick(fast_peer, server.HasMessagesToSend(0, ReliableChannel));
        else fast_peer.SendPackets();
        if (adapter.sent_packets != before) ++fast_sends;
    };
    // CPU phases: idle = connect+300 ms .. connect+idle_ms, busy = end of idle .. last reliable frame.
    struct Phase { double cpu = 0; SteadyClock::time_point at{}; uint64_t tx = 0, ticks = 0; bool set = false; };
    Phase connected_phase, idle_start, idle_end, busy_end;
    auto mark = [&](Phase &phase) {
        if (phase.set) return;
        phase = Phase{ProcessCpuSeconds(), SteadyClock::now(), adapter.sent_packets, ticks, true};
    };
    auto next_base = SteadyClock::now();
    auto next_tick = next_base;
    while (true) {
        const auto now = SteadyClock::now();
        if (now < next_tick) {
            if (server_timer_wait) std::this_thread::sleep_until(next_tick);
            else std::this_thread::sleep_for(std::chrono::milliseconds(1));
            continue;
        }
        const bool base_tick = now >= next_base;
        if (base_tick) next_base += base_period;
        ++ticks;
        if (!base_tick) ++fast_ticks;
        if (server_product_order) {
            server.AdvanceTime(Now()); server.ReceivePackets();
        } else {
            send_all();
            server.ReceivePackets(); server.AdvanceTime(Now());
        }
        if (server.IsClientConnected(0)) {
            mark(connected_phase);
            const auto since = SteadyClock::now() - connected_phase.at;
            if (idle_ms && since >= std::chrono::milliseconds(300)) mark(idle_start);
            if (since >= std::chrono::milliseconds(idle_ms)) mark(idle_end);
        }
        for (int channel : {ReliableChannel, UnreliableChannel}) {
            while (Message *base = server.ReceiveMessage(0, channel)) {
                if (!zlink_udp::IsPayloadMessage(base)) { server.ReleaseMessage(0, base); server.Stop(); return 3; }
                auto [data, size] = zlink_udp::PayloadBytes(base);
                const std::vector<uint8_t> bytes(data, data + size);
                if (channel == ReliableChannel) {
                    const uint32_t sequence = Sequence(bytes);
                    if (sequence != reliable_received + 1 || !IsExpectedPayload(bytes, sequence) ||
                        (!test_throughput && !Send(server, 0, channel, bytes))) {
                        std::fprintf(stderr, "server reliable error expected=%u got=%u bytes=%zu\n", reliable_received + 1, sequence, bytes.size());
                        server.ReleaseMessage(0, base); server.Stop(); return 4;
                    }
                    ++reliable_received;
                    if (reliable_received == ReliableCount) {
                        reliable_completion_s = std::chrono::duration<double>(std::chrono::steady_clock::now()-transfer_started).count();
                        if (bandwidth_bps && last_unreliable_at != std::chrono::steady_clock::time_point())
                            unreliable_gap_max_ms = std::max(unreliable_gap_max_ms, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now()-last_unreliable_at).count());
                    }
                } else {
                    zlink_udp::UnreliableFrame frame;
                    if (unreliable_receiver.ReceiveUnreliable(bytes.data(), bytes.size(), 0, frame)) {
                        const uint32_t sequence = GameSequence(frame.body);
                        if (sequence < last_unreliable || !Send(server, 0, channel, bytes)) {
                            std::fprintf(stderr, "server unreliable error last=%u got=%u\n", last_unreliable, sequence);
                            server.ReleaseMessage(0, base); server.Stop(); return 5;
                        }
                        const auto received_at = std::chrono::steady_clock::now();
                        if (bandwidth_bps && reliable_received < ReliableCount && last_unreliable_at != std::chrono::steady_clock::time_point())
                            unreliable_gap_max_ms = std::max(unreliable_gap_max_ms, std::chrono::duration<double, std::milli>(received_at-last_unreliable_at).count());
                        last_unreliable_at = received_at;
                        if (sequence > last_unreliable) {
                            last_unreliable = sequence;
                            ++unreliable_received;
                        }
                        if (frame.body.size() >= 20) {
                            uint64_t sent = 0;
                            for (int i=12;i<20;++i) sent=(sent<<8)|frame.body[i];
                            const uint64_t received = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(received_at.time_since_epoch()).count());
                            if (!bandwidth_bps || reliable_received < ReliableCount)
                                unreliable_ages_ms.push_back(double(received-sent));
                        }
                    }
                }
                server.ReleaseMessage(0, base);
            }
        }
        if (test_throughput && !echoes.Submit(echoes.sent, [&](const auto &bytes) {
            return SubmitBudgeted(budget, bytes.size(),
                [&] { return zlink_udp::CreatePayload(server, 0, ReliableChannel, bytes.data(), bytes.size()); },
                [&](auto *message) { server.SendMessage(0, ReliableChannel, message); });
        }, reliable_received, receipt_only ? SmallFrameSize : MaxFrameSize)) {
            server.Stop();
            return 9;
        }
        if (server_product_order) {
            if (base_tick) send_all();
            else send_fast();
        }
        // The server keeps running (and retransmitting echoes) until the client has received
        // everything and disconnects; a fixed grace period raced the last echoes under 5% loss.
        if (reliable_received == ReliableCount && last_unreliable == UnreliableCount) {
            if (completion_started == std::chrono::steady_clock::time_point()) completion_started = std::chrono::steady_clock::now();
            if (!server.IsClientConnected(0) || !server.HasMessagesToSend(0, ReliableChannel)) mark(busy_end);
            if (!server.IsClientConnected(0)) break;
            if (std::chrono::steady_clock::now() - completion_started > std::chrono::seconds(15)) {
                std::fprintf(stderr, "server: client did not finish within 15 s of server completion\n");
                server.Stop(); return 6;
            }
        }
        if (server_fast_tick_ms && fast_tick.AnyBusy(server, 1, Now()))
            next_tick = std::min(next_tick + fast_period, next_base);
        else
            next_tick = next_base;
    }
    if (idle_end.set && busy_end.set) {
        const auto wall = [](const Phase &a, const Phase &b) { return std::chrono::duration<double>(b.at - a.at).count(); };
        const Phase &busy_start = idle_end;
        std::printf("server cpu order=%s tick_ms=%lld fast_tick_ms=%d timer_wait=%d idle_cpu_s=%.6f idle_wall_s=%.3f idle_tx=%llu idle_ticks=%llu "
                    "busy_cpu_s=%.6f busy_wall_s=%.3f busy_tx=%llu busy_ticks=%llu total_cpu_s=%.6f ticks=%llu fast_ticks=%llu fast_sends=%llu\n",
                    server_product_order ? "product" : "harness", (long long)base_period.count(), server_fast_tick_ms, server_timer_wait ? 1 : 0,
                    idle_start.set ? busy_start.cpu - idle_start.cpu : 0.0, idle_start.set ? wall(idle_start, busy_start) : 0.0,
                    (unsigned long long)(idle_start.set ? busy_start.tx - idle_start.tx : 0),
                    (unsigned long long)(idle_start.set ? busy_start.ticks - idle_start.ticks : 0),
                    busy_end.cpu - busy_start.cpu, wall(busy_start, busy_end),
                    (unsigned long long)(busy_end.tx - busy_start.tx), (unsigned long long)(busy_end.ticks - busy_start.ticks),
                    ProcessCpuSeconds(), (unsigned long long)ticks, (unsigned long long)fast_ticks, (unsigned long long)fast_sends);
    }
    server.Stop();
    adapter.link.Report("server link");
    if (test_throughput && !adapter.link.ReportBudget("server")) return 7;
    if (reliable_received != ReliableCount || unreliable_received == 0 || last_unreliable != UnreliableCount) return 7;
    if (test_throughput && !adapter.link.ReportBlockRetries("server", receipt_only ? 0 : echoes.sent)) return 7;
    std::sort(unreliable_ages_ms.begin(), unreliable_ages_ms.end());
    const double p50 = unreliable_ages_ms.empty() ? 0.0 : unreliable_ages_ms[(unreliable_ages_ms.size()-1)*50/100];
    const double p99 = unreliable_ages_ms.empty() ? 0.0 : unreliable_ages_ms[(unreliable_ages_ms.size()-1)*99/100];
    std::printf("server verified reliable=%u unreliable=%u unreliable_last=%u max_frame=%zu simulator_loss=%g%% rtt=%dms bandwidth=%llu duration_s=%.3f reliable_completion_s=%.3f unreliable_age_p50_ms=%.3f unreliable_age_p99_ms=%.3f unreliable_gap_max_ms=%.3f unreliable_during_reliable=%zu disconnect_reason=none\n",
                reliable_received, unreliable_received, last_unreliable, MaxFrameSize, (bandwidth_bps ? BandwidthLossPermille : DefaultLossPermille) / 10.0,
                2 * LinkDelayMs, (unsigned long long) bandwidth_bps,
                std::chrono::duration<double>(std::chrono::steady_clock::now()-transfer_started).count(), reliable_completion_s, p50, p99, unreliable_gap_max_ms, unreliable_ages_ms.size());
    return 0;
}

int client_main() {
    auto config = MakeConfig();
    StressAdapter adapter(false);
    zlink_udp::ReliableSendBudget budget;
    SendWindow requests;
    TestClient client(GetDefaultAllocator(), Address("0.0.0.0", 0), config, adapter, Now());
    const uint64_t client_id = idle_probe_ms ? ProtocolId + 1 : ProtocolId;
    if (!client.InsecureConnect(PrivateKey, client_id, Address("127.0.0.1", port))) return 8;
    zlink_udp::ChannelLayer unreliable_sender([] { return uint64_t(Now() * 1000.0); });
    zlink_udp::ChannelLayer unreliable_receiver([] { return uint64_t(Now() * 1000.0); });
    uint32_t next_reliable = 1, reliable_received = 0, next_unreliable = 1;
    double reliable_completion_s = 0.0;
    auto reliable_started = transfer_started;
    auto reliable_finished = transfer_started;
    uint32_t last_unreliable = 0;
    std::chrono::steady_clock::time_point last_unreliable_at;
    double unreliable_gap_max_ms = 0.0;
    auto next_state = std::chrono::steady_clock::now();
    auto next_tick = next_state;
    std::chrono::steady_clock::time_point connected_at;
    auto next_legacy_report = next_state + std::chrono::seconds(5);
    while (true) {
        if (std::chrono::steady_clock::now() < next_tick) { std::this_thread::sleep_for(std::chrono::milliseconds(1)); continue; }
        next_tick += std::chrono::milliseconds(tick_ms ? tick_ms : (bandwidth_bps ? 16 : 2));
        if (test_throughput && client.IsConnected())
            adapter.link.SendPacedTick(client, client.HasMessagesToSend(ReliableChannel));
        else
            client.SendPackets();
        client.ReceivePackets(); client.AdvanceTime(Now());
        if (client.ConnectionFailed() || client.IsDisconnected()) {
            std::fprintf(stderr, "client disconnected reliable=%u next=%u unreliable=%u last=%u reason=%d(%s)\n",
                         reliable_received, next_reliable, next_unreliable, last_unreliable,
                         client.GetDisconnectReason(), GetClientDisconnectReasonString(client.GetDisconnectReason()));
            break;
        }
        if (client.IsConnected()) {
            if (connected_at == std::chrono::steady_clock::time_point()) {
                connected_at = std::chrono::steady_clock::now();
                if (idle_probe_ms) std::puts("idle probe connected");
            }
            if (idle_probe_ms) {
                if (std::chrono::steady_clock::now() - connected_at < std::chrono::milliseconds(idle_probe_ms))
                    continue;
                client.Disconnect();
                adapter.link.Flush();
                return 0;
            }
            const bool idle = std::chrono::steady_clock::now() - connected_at < std::chrono::milliseconds(idle_ms);
            if (test_throughput && !idle && !requests.Submit(reliable_received, [&](const auto &bytes) {
                if (requests.sent == 0) reliable_started = std::chrono::steady_clock::now();
                return SubmitBudgeted(budget, bytes.size(),
                    [&] { return zlink_udp::CreatePayload(client, ReliableChannel, bytes.data(), bytes.size()); },
                    [&](auto *message) { client.SendMessage(ReliableChannel, message); });
            })) {
                client.Disconnect();
                return 9;
            }
            if (test_throughput) next_reliable = requests.sent + 1;
            while (!test_throughput && next_reliable <= ReliableCount && next_reliable - reliable_received <= reliable_window) {
                const size_t size = (bandwidth_bps || next_reliable == ReliableCount) ? MaxFrameSize : SmallFrameSize;
                if (!Send(client, ReliableChannel, Payload(next_reliable, size))) return 9;
                ++next_reliable;
            }
            if (std::chrono::steady_clock::now() >= next_state &&
                (next_unreliable <= UnreliableCount || reliable_received != ReliableCount || last_unreliable != UnreliableCount)) {
                next_state += bandwidth_bps ? std::chrono::milliseconds(1000/60) : std::chrono::milliseconds(0);
                const uint32_t sequence = std::min(next_unreliable, UnreliableCount);
                uint8_t frame_body[20] = {0, 0, 0, 0, 0, 0, 0, 0,
                                              uint8_t(sequence >> 24), uint8_t(sequence >> 16),
                                              uint8_t(sequence >> 8), uint8_t(sequence)};
                const uint64_t sent = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());
                for (int i=0;i<8;++i) frame_body[12+i]=uint8_t(sent>>(56-8*i));
                if (!unreliable_sender.QueueUnreliable(1, 0, StreamHeaderSize, frame_body, sizeof frame_body)) return 10;
                unreliable_sender.SendPending([&](const auto &wire) {
                    if (!Send(client, UnreliableChannel, wire)) next_unreliable = UnreliableCount + 1;
                });
                if (next_unreliable <= UnreliableCount) ++next_unreliable;
            }
        }
        for (int channel : {ReliableChannel, UnreliableChannel}) {
            while (Message *base = client.ReceiveMessage(channel)) {
                if (!zlink_udp::IsPayloadMessage(base)) { client.ReleaseMessage(base); return 11; }
                auto [data, size] = zlink_udp::PayloadBytes(base);
                const std::vector<uint8_t> bytes(data, data + size);
                if (channel == ReliableChannel) {
                    const uint32_t sequence = Sequence(bytes);
                    const bool valid = receipt_only ? bytes == Payload(sequence, SmallFrameSize)
                                                    : IsExpectedPayload(bytes, sequence);
                    if (sequence != reliable_received + 1 || !valid) { client.ReleaseMessage(base); return 12; }
                    ++reliable_received;
                    if (reliable_received == ReliableCount) {
                        reliable_finished = std::chrono::steady_clock::now();
                        reliable_completion_s = std::chrono::duration<double>(reliable_finished - reliable_started).count();
                        if (bandwidth_bps && last_unreliable_at != std::chrono::steady_clock::time_point())
                            unreliable_gap_max_ms = std::max(unreliable_gap_max_ms, std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now()-last_unreliable_at).count());
                    }
                } else {
                    zlink_udp::UnreliableFrame frame;
                    if (unreliable_receiver.ReceiveUnreliable(bytes.data(), bytes.size(), 0, frame)) {
                        const uint32_t sequence = GameSequence(frame.body);
                        if (sequence < last_unreliable || sequence > UnreliableCount) { client.ReleaseMessage(base); return 13; }
                        const auto received_at = std::chrono::steady_clock::now();
                        if (bandwidth_bps && reliable_received < ReliableCount && last_unreliable_at != std::chrono::steady_clock::time_point())
                            unreliable_gap_max_ms = std::max(unreliable_gap_max_ms, std::chrono::duration<double, std::milli>(received_at-last_unreliable_at).count());
                        last_unreliable_at = received_at;
                        if (sequence > last_unreliable) last_unreliable = sequence;
                        if (frame.body.size() >= 20) {
                            uint64_t sent = 0;
                            for (int i=12;i<20;++i) sent=(sent<<8)|frame.body[i];
                            const uint64_t received = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(received_at.time_since_epoch()).count());
                            if (!bandwidth_bps || reliable_received < ReliableCount)
                                unreliable_ages_ms.push_back(double(received-sent));
                        }
                    }
                }
                client.ReleaseMessage(base);
            }
        }
        if (reliable_received == ReliableCount && last_unreliable == UnreliableCount) break;
        if (legacy_packets && std::chrono::steady_clock::now() >= next_legacy_report) {
            std::fprintf(stderr, "legacy progress reliable=%u next=%u unreliable_last=%u\n",
                         reliable_received, next_reliable, last_unreliable);
            next_legacy_report += std::chrono::seconds(5);
        }
    }
    if (test_throughput && client.IsConnected())
        std::printf("client throughput submitted=%u busy=%llu retried=%u fragment_datagrams=%llu\n",
                    requests.sent, static_cast<unsigned long long>(requests.busy), requests.retried,
                    static_cast<unsigned long long>(client.FragmentDatagramsSent()));
    client.Disconnect();
    if (test_throughput) adapter.link.Flush();
    adapter.link.Report("client link");
    if (adapter.inbound) adapter.inbound->Report("server link");
    if (test_throughput && !adapter.link.ReportBudget("client")) return 14;
    if (reliable_received != ReliableCount || last_unreliable != UnreliableCount) {
        std::fprintf(stderr, "client incomplete reliable=%u next=%u unreliable=%u last=%u\n",
                     reliable_received, next_reliable, next_unreliable, last_unreliable);
        return 14;
    }
    if (test_throughput && !adapter.link.ReportBlockRetries("client", requests.sent)) return 14;
    if (product_server) {
        const auto seconds = [](auto time) { return std::chrono::duration<double>(time.time_since_epoch()).count(); };
        std::printf("product client phases connected=%.6f reliable_started=%.6f reliable_finished=%.6f\n",
                    seconds(connected_at), seconds(reliable_started), seconds(reliable_finished));
    }
    std::sort(unreliable_ages_ms.begin(), unreliable_ages_ms.end());
    const double p50 = unreliable_ages_ms.empty() ? 0.0 : unreliable_ages_ms[(unreliable_ages_ms.size()-1)*50/100];
    const double p99 = unreliable_ages_ms.empty() ? 0.0 : unreliable_ages_ms[(unreliable_ages_ms.size()-1)*99/100];
    std::printf("client verified reliable=%u unreliable_last=%u max_frame=%zu simulator_loss=%g%% rtt=%dms bandwidth=%llu duration_s=%.3f reliable_completion_s=%.3f unreliable_age_p50_ms=%.3f unreliable_age_p99_ms=%.3f unreliable_gap_max_ms=%.3f unreliable_during_reliable=%zu disconnect_reason=none\n",
                reliable_received, last_unreliable, MaxFrameSize, (bandwidth_bps ? BandwidthLossPermille : DefaultLossPermille) / 10.0,
                2 * LinkDelayMs, (unsigned long long) bandwidth_bps,
                std::chrono::duration<double>(std::chrono::steady_clock::now()-transfer_started).count(), reliable_completion_s, p50, p99, unreliable_gap_max_ms, unreliable_ages_ms.size());
    return 0;
}
}

#if defined(ZLINK_UDP_PEER_SERVER)
namespace {
class LoopbackAdapter final : public Adapter {
public:
    MessageFactory *CreateMessageFactory(Allocator &allocator) override {
        return YOJIMBO_NEW(allocator, zlink_udp::PayloadFactory, allocator);
    }
    bool UseCustomPacketIO() const override { return true; }
    void ServerSendLoopbackPacket(int index, const uint8_t *packet, int bytes,
                                  uint64_t sequence) override {
        ++opportunities[index];
        clients[index]->ProcessLoopbackPacket(packet, bytes, sequence);
    }
    std::array<Client *, 2> clients{};
    std::array<int, 2> opportunities{};
};

bool VerifyEqualRounds(int busy_slot) {
    const auto config = MakeConfig();
    const Address address("127.0.0.1", port);
    LoopbackAdapter adapter;
    Server server(GetDefaultAllocator(), PrivateKey, address, config, adapter, Now());
    Client first(GetDefaultAllocator(), address, config, adapter, Now());
    Client second(GetDefaultAllocator(), address, config, adapter, Now());
    if (!server.Start(2)) return false;
    adapter.clients = {&first, &second};
    for (int i = 0; i < 2; ++i) {
        adapter.clients[i]->ConnectLoopback(i, i + 1, 2);
        server.ConnectLoopbackClient(i, i + 1, nullptr);
    }
    const auto block = Payload(1, MaxFrameSize);
    const auto state = Payload(1, SmallFrameSize);
    zlink_udp::ReliableSendBudget budget;
    const auto result = SubmitBudgeted(budget, block.size(),
        [&] { return zlink_udp::CreatePayload(server, busy_slot, ReliableChannel,
                                             block.data(), block.size()); },
        [&](auto *message) { server.SendMessage(busy_slot, ReliableChannel, message); });
    const auto other = 1 - busy_slot;
    bool ok = result == 0 && Send(server, other, UnreliableChannel, state);
    zlink_udp::SendPacketsForTick(server);
    adapter.clients[other]->ReceivePackets();
    auto *message = adapter.clients[other]->ReceiveMessage(UnreliableChannel);
    if (message) {
        const auto [data, size] = zlink_udp::PayloadBytes(message);
        ok = ok && size == state.size() && std::memcmp(data, state.data(), size) == 0;
        adapter.clients[other]->ReleaseMessage(message);
    } else {
        ok = false;
    }
    std::printf("fairness busy_slot=%d rounds=%d slots=%d,%d received=%d\n",
                busy_slot, zlink_udp::MaxSendRoundsPerTick, adapter.opportunities[0], adapter.opportunities[1], ok);
    first.DisconnectLoopback();
    second.DisconnectLoopback();
    server.Stop();
    return ok && adapter.opportunities[0] == zlink_udp::MaxSendRoundsPerTick &&
           adapter.opportunities[1] == zlink_udp::MaxSendRoundsPerTick;
}
}
#endif

int main(int argc, char **argv) {
#if defined(ZLINK_UDP_PEER_SERVER)
    if (argc == 2 && std::strcmp(argv[1], "--send-fairness") == 0) {
        if (!InitializeYojimbo()) return 1;
        const bool first = VerifyEqualRounds(0);
        const bool second = VerifyEqualRounds(1);
        ShutdownYojimbo();
        return first && second ? 0 : 1;
    }
#endif
    for (int i=1; i<argc; ++i) {
        if (!std::strcmp(argv[i], "--bandwidth") && i+1<argc) bandwidth_bps=std::strtoull(argv[++i], nullptr, 10);
        else if (!std::strcmp(argv[i], "--count") && i+1<argc) ReliableCount=static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        else if (!std::strcmp(argv[i], "--unreliable-count") && i+1<argc) UnreliableCount=static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        else if (!std::strcmp(argv[i], "--timeout") && i+1<argc) timeout_seconds=std::atoi(argv[++i]);
        else if (!std::strcmp(argv[i], "--outage-ms") && i+1<argc) outage_ms=std::atoi(argv[++i]);
        else if (!std::strcmp(argv[i], "--reliable-window") && i+1<argc) reliable_window=static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 10));
        else if (!std::strcmp(argv[i], "--unlimited")) unlimited_shaper=true;
        else if (!std::strcmp(argv[i], "--legacy-packets")) legacy_packets=true;
        else if (!std::strcmp(argv[i], "--send-budget")) test_send_budget=true;
        else if (!std::strcmp(argv[i], "--throughput")) { test_throughput=true; BandwidthLossPermille=0; }
        else if (!std::strcmp(argv[i], "--throughput-loss") && i+1<argc) {
            test_throughput=true;
            BandwidthLossPermille=std::atoi(argv[++i]);
            if (BandwidthLossPermille < 0 || BandwidthLossPermille > 1000) return 64;
        }
        else if (!std::strcmp(argv[i], "--throughput-seed") && i+1<argc) {
            const unsigned long seed=std::strtoul(argv[++i], nullptr, 10);
            if (seed > 0xffffffffUL) return 64;
            ThroughputSeed=static_cast<uint32_t>(seed);
        }
        else if (!std::strcmp(argv[i], "--fixed-loss-positions")) fixed_loss_positions=true;
        else if (!std::strcmp(argv[i], "--product-server")) product_server=true;
        else if (!std::strcmp(argv[i], "--receipt-only")) receipt_only=true;
        else if (!std::strcmp(argv[i], "--tick-ms") && i+1<argc) tick_ms=std::atoi(argv[++i]);
        else if (!std::strcmp(argv[i], "--server-product-order")) server_product_order=true;
        else if (!std::strcmp(argv[i], "--server-fast-tick-ms") && i+1<argc) server_fast_tick_ms=std::atoi(argv[++i]);
        else if (!std::strcmp(argv[i], "--server-timer-wait")) server_timer_wait=true;
        else if (!std::strcmp(argv[i], "--idle-ms") && i+1<argc) idle_ms=std::atoi(argv[++i]);
        else if (!std::strcmp(argv[i], "--idle-probe-ms") && i+1<argc) idle_probe_ms=std::atoi(argv[++i]);
        else if (argv[i][0]!='-' && port==49381) port=std::atoi(argv[i]);
        else return 64;
    }
    if (port <= 0 || port > 65535 || ReliableCount == 0 || timeout_seconds <= 0 || outage_ms < 0) return 64;
    if (tick_ms < 0 || idle_ms < 0 || idle_probe_ms < 0 || server_fast_tick_ms < 0 ||
        (server_fast_tick_ms && !server_product_order)) return 64;
    if (idle_probe_ms) std::setvbuf(stdout, nullptr, _IOLBF, 0);
    // A low-bandwidth run limits in-flight block messages so the unreliable state
    // channel continues to transmit while reliable fragments occupy the link.
    if (!reliable_window) reliable_window = bandwidth_bps ? 1 : 256;
    transfer_started=std::chrono::steady_clock::now();
    if (bandwidth_bps) UnreliableCount=test_throughput ? 1 : 1000;
#if !defined(ZLINK_UDP_PEER_SERVER)
    if (test_send_budget) return BudgetClient();
#endif
    if (!InitializeYojimbo()) return 1;
#if defined(ZLINK_UDP_PEER_SERVER)
    const int result = server_main();
#else
    const int result = client_main();
#endif
    ShutdownYojimbo();
    return result;
}
