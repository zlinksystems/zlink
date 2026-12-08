// SPDX-License-Identifier: MPL-2.0
#include "message.hpp"
#include "netcode.h"
#include "yojimbo.h"
#include <boost/asio.hpp>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {
using Clock = std::chrono::steady_clock;
using boost::asio::ip::udp;
constexpr uint64_t Protocol = 0x11223344556677ULL;
constexpr uint8_t PrivateKey[yojimbo::KeyBytes] = {};
constexpr int ReliableChannel = 0;
constexpr int UnreliableChannel = 1;

double Now() { return 100.0 + std::chrono::duration<double>(Clock::now().time_since_epoch()).count(); }
uint64_t Micros(Clock::time_point t) {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(t.time_since_epoch()).count());
}

struct Options {
    std::string ports, csv, age_raw_csv;
    size_t clients = 0, unreliable_bytes = 64, reliable_bytes = 256;
    uint64_t client_id_base = 100000;
    unsigned duration = 60, ramp_seconds = 20, idle_percent = 70, hz20_percent = 20, hz60_percent = 10;
    unsigned reliable_ms = 1000;
    unsigned simulator_rtt_ms = 0, simulator_loss_percent = 0;
};

bool Number(const char *s, unsigned long long &v) {
    char *end = nullptr; v = std::strtoull(s, &end, 10); return end && *end == '\0';
}
bool Parse(int argc, char **argv, Options &o) {
    for (int i = 1; i < argc; ++i) {
        if (i + 1 >= argc) return false;
        const std::string key(argv[i++]); const char *value = argv[i]; unsigned long long n = 0;
        if (key == "--ports") o.ports = value;
        else if (key == "--csv") o.csv = value;
        else if (key == "--age-raw-csv") o.age_raw_csv = value;
        else if (!Number(value, n)) return false;
        else if (key == "--clients") o.clients = static_cast<size_t>(n);
        else if (key == "--client-id-base") o.client_id_base = n;
        else if (key == "--duration") o.duration = static_cast<unsigned>(n);
        else if (key == "--ramp-seconds") o.ramp_seconds = static_cast<unsigned>(n);
        else if (key == "--idle-percent") o.idle_percent = static_cast<unsigned>(n);
        else if (key == "--hz20-percent") o.hz20_percent = static_cast<unsigned>(n);
        else if (key == "--hz60-percent") o.hz60_percent = static_cast<unsigned>(n);
        else if (key == "--unreliable-bytes") o.unreliable_bytes = static_cast<size_t>(n);
        else if (key == "--reliable-bytes") o.reliable_bytes = static_cast<size_t>(n);
        else if (key == "--reliable-ms") o.reliable_ms = static_cast<unsigned>(n);
        else if (key == "--sim-rtt-ms") o.simulator_rtt_ms = static_cast<unsigned>(n);
        else if (key == "--sim-loss-percent") o.simulator_loss_percent = static_cast<unsigned>(n);
        else return false;
    }
    return !o.ports.empty() && o.clients && !o.csv.empty() && o.duration &&
           o.idle_percent + o.hz20_percent + o.hz60_percent == 100 && o.reliable_ms &&
           o.unreliable_bytes >= 8 && o.reliable_bytes >= 8;
}

class LoadClient {
public:
    LoadClient(boost::asio::io_context &io, const std::string &server, uint64_t id, const Options &options)
        : io_(io), adapter_([this](const yojimbo::Address &to, const uint8_t *data, int size) { Send(to, data, size); }),
          socket_(io), server_address_(server), client_id_(id), simulator_rtt_ms_(options.simulator_rtt_ms),
          simulator_loss_percent_(options.simulator_loss_percent) {
        socket_.open(udp::v4()); socket_.bind(udp::endpoint(udp::v4(), 0)); Receive();
        auto config = zlink_udp::Config(Protocol);
        config.networkSimulator = options.simulator_rtt_ms != 0 || options.simulator_loss_percent != 0;
        if (config.networkSimulator) { config.clientMemory = 4 * 1024 * 1024; config.maxSimulatorPackets = 1024; }
        client_.reset(new yojimbo::Client(yojimbo::GetDefaultAllocator(), yojimbo::Address("0.0.0.0", 0), config, adapter_, Now()));
    }
    void Poll() {
        if (!start_attempted_) {
            // Clients are constructed before the ramp, so their netcode clock may be stale
            // when Start reaches them. Refresh it before Connect records the request timeout.
            client_->AdvanceTime(Now());
            if (!Start()) return;
        }
        client_->ReceivePackets(); client_->AdvanceTime(Now());
        if (client_->IsConnected() && !was_connected_) { was_connected_ = true; ++connected_now; ++connected_events; }
        if (!client_->IsConnected() && (client_->ConnectionFailed() || client_->IsDisconnected()) && !was_disconnected_) {
            if (was_connected_) { ++disconnects; if (connected_now) --connected_now; }
            else { ++failures; failure_reason = client_->GetDisconnectReason(); }
            was_disconnected_ = true;
        }
        if (!client_->IsConnected()) return;
        for (int channel : {ReliableChannel, UnreliableChannel}) while (auto *base = client_->ReceiveMessage(channel)) {
            const auto &bytes = static_cast<zlink_udp::PayloadMessage *>(base)->bytes;
            if (channel == UnreliableChannel) {
                zlink_udp::UnreliableFrame frame;
                if (receiver_.ReceiveUnreliable(bytes.data(), bytes.size(), 0, frame) && frame.body.size() >= 8) {
                    uint64_t sent = 0; std::memcpy(&sent, frame.body.data(), sizeof sent);
                    if (sent > latest_state_us_) latest_state_us_ = sent;
                }
            }
            client_->ReleaseMessage(base); ++rx_messages_;
        }
        client_->SendPackets();
    }
    void SendLoad(unsigned workload, size_t unreliable_size, size_t reliable_size,
                  unsigned reliable_ms, Clock::time_point now) {
        if (!client_->IsConnected()) return;
        const auto elapsed_ms = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(now - started_).count());
        const uint64_t period = workload == 1 ? 50 : 16;
        if (workload && elapsed_ms >= next_unreliable_ms_) {
            std::vector<uint8_t> body(std::max<size_t>(unreliable_size, 8));
            const auto sent = Micros(now); std::memcpy(body.data(), &sent, sizeof sent);
            if (sender_.QueueUnreliable(0, 0, 0, body.data(), body.size()))
                sender_.SendPending([this](const std::vector<uint8_t> &wire) {
                    if (SendMessageBytes(UnreliableChannel, wire))
                        last_state_submit_us_ = Micros(Clock::now());
                });
            next_unreliable_ms_ = elapsed_ms + period;
        }
        if (workload && elapsed_ms >= next_reliable_ms_) {
            std::vector<uint8_t> body(std::max<size_t>(reliable_size, 8));
            const auto sent = Micros(now); std::memcpy(body.data(), &sent, sizeof sent);
            SendMessageBytes(ReliableChannel, body); next_reliable_ms_ = elapsed_ms + reliable_ms;
        }
    }
    void MarkStart(Clock::time_point t) { started_ = t; }
    void Disconnect() { if (client_) client_->Disconnect(); }
    bool CurrentAge(uint64_t now_us, uint64_t &age) const {
        if (!latest_state_us_ || now_us < latest_state_us_) return false;
        age = now_us - latest_state_us_; return true;
    }
    uint64_t rx_messages_ = 0, tx_messages_ = 0, failures = 0, disconnects = 0, connected_now = 0;
    uint64_t request_submit=0, request_tx=0, challenge_rx=0, response_submit=0, response_tx=0, connected_events=0, send_errors=0, adapter_drops=0;
    bool request_client_sent=false, challenge_client_received=false, challenge_client_on_time=false, response_client_sent=false;
    int failure_reason = 0;
private:
    bool Start() {
        start_attempted_ = true;
        connect_started_ = Clock::now();
        const auto separator = server_address_.rfind(':');
        if (separator == std::string::npos) { ++failures; failure_reason = 0; was_disconnected_ = true; return false; }
        const char *public_addresses[NETCODE_MAX_SERVERS_PER_CONNECT] = {server_address_.c_str()};
        const char *internal_addresses[NETCODE_MAX_SERVERS_PER_CONNECT] = {server_address_.c_str()};
        uint8_t token[NETCODE_CONNECT_TOKEN_BYTES]{}; uint8_t user[NETCODE_USER_DATA_BYTES]{};
        if (netcode_generate_connect_token(1, public_addresses, internal_addresses, 120, 10, client_id_, Protocol,
                                           PrivateKey, user, token) != NETCODE_OK || !client_->Connect(client_id_, token)) {
            ++failures; failure_reason = client_->GetDisconnectReason(); was_disconnected_ = true; return false;
        }
        if (simulator_rtt_ms_ || simulator_loss_percent_) {
            client_->SetLatency(static_cast<float>(simulator_rtt_ms_) / 2.0f);
            client_->SetPacketLoss(static_cast<float>(simulator_loss_percent_));
        }
        return true;
    }
    bool SendMessageBytes(int channel, const std::vector<uint8_t> &bytes) {
        if (!client_->CanSendMessage(channel)) { ++send_errors; return false; }
        auto *m = static_cast<zlink_udp::PayloadMessage *>(client_->CreateMessage(zlink_udp::PayloadMessageType));
        if (!m) { ++send_errors; return false; } m->bytes = bytes; client_->SendMessage(channel, m); ++tx_messages_; return true;
    }
    void Send(const yojimbo::Address &to, const uint8_t *data, int size) {
        auto ip = boost::asio::ip::address_v4::bytes_type{to.GetAddress4()[0], to.GetAddress4()[1], to.GetAddress4()[2], to.GetAddress4()[3]};
        auto packet = std::make_shared<std::vector<uint8_t>>(data, data + size); const uint8_t packet_type = size > 0 ? data[0] & 0x0f : 255;
        socket_.async_send_to(boost::asio::buffer(*packet), udp::endpoint(boost::asio::ip::address_v4(ip), to.GetPort()),
            [this, packet, packet_type](boost::system::error_code ec, size_t) { if (!ec) { ++tx_packets_; if(packet_type==0){++request_tx;request_client_sent=true;} if(packet_type==3){++response_tx;response_client_sent=true;} } else { ++send_errors; } });
        if(packet_type==0)++request_submit; if(packet_type==3)++response_submit;
    }
    void Receive() {
        socket_.async_receive_from(boost::asio::buffer(rx_), from_, [this](boost::system::error_code ec, size_t n) {
            if (!ec) { const auto ip = from_.address().to_string(); if(n && (rx_[0]&0x0f)==2){++challenge_rx;challenge_client_received=true;if(client_&&client_->IsConnecting()&&Clock::now()-connect_started_<=std::chrono::seconds(10))challenge_client_on_time=true;} adapter_.Push(yojimbo::Address(ip.c_str(), from_.port()), rx_.data(), n); ++rx_packets_; } else if(ec!=boost::asio::error::operation_aborted) { ++receive_errors_; }
            if (socket_.is_open()) Receive();
        });
    }
public:
    uint64_t TakeRxPackets() { const auto n = rx_packets_; rx_packets_ = 0; return n; }
    uint64_t TakeTxPackets() { const auto n = tx_packets_; tx_packets_ = 0; return n; }
    uint64_t LastStateSubmitUs() const { return last_state_submit_us_; }
    uint64_t AdapterDrops() const { return adapter_.DroppedPackets(); }
    uint64_t ReceiveErrors() const { return receive_errors_; }
private:
    boost::asio::io_context &io_;
    zlink_udp::Adapter adapter_;
    udp::socket socket_; udp::endpoint from_; std::array<uint8_t, yojimbo::MaxAdapterPacketBytes> rx_{};
    std::unique_ptr<yojimbo::Client> client_;
    std::string server_address_; uint64_t client_id_; unsigned simulator_rtt_ms_, simulator_loss_percent_;
    zlink_udp::ChannelLayer sender_{[] { return static_cast<uint64_t>(Now() * 1000.0); }};
    zlink_udp::ChannelLayer receiver_{[] { return static_cast<uint64_t>(Now() * 1000.0); }};
    Clock::time_point started_ = Clock::now(); uint64_t next_reliable_ms_ = 0, next_unreliable_ms_ = 0, rx_packets_ = 0, tx_packets_ = 0;
    bool start_attempted_ = false, was_connected_ = false, was_disconnected_ = false;
    uint64_t latest_state_us_ = 0, receive_errors_ = 0;
    uint64_t last_state_submit_us_ = 0;
    Clock::time_point connect_started_ = Clock::now();
};

}

int main(int argc, char **argv) {
    Options o; if (!Parse(argc, argv, o)) {
        std::fprintf(stderr, "usage: udp_load_client --ports host:port[,host:port...] --clients N --duration S --ramp-seconds S --csv PATH [--age-raw-csv PATH --idle-percent 70 --hz20-percent 20 --hz60-percent 10 --unreliable-bytes 64 --reliable-bytes 256 --reliable-ms 1000 --sim-rtt-ms N --sim-loss-percent N]\n"); return 64;
    }
    if (!InitializeYojimbo()) return 2;
    std::vector<std::string> servers; for (size_t i = 0, j; i < o.ports.size(); i = j + 1) { j = o.ports.find(',', i); if (j == std::string::npos) j = o.ports.size(); servers.push_back(o.ports.substr(i, j - i)); if (j == o.ports.size()) break; }
    boost::asio::io_context io; std::vector<std::unique_ptr<LoadClient>> clients; clients.reserve(o.clients);
    try { for (size_t i = 0; i < o.clients; ++i) clients.emplace_back(new LoadClient(io, servers[(o.client_id_base + i) % servers.size()], o.client_id_base + i, o)); }
    catch (const std::exception &e) { std::fprintf(stderr, "client creation failed after %zu: %s\n", clients.size(), e.what()); clients.clear(); ShutdownYojimbo(); return 3; }
    std::ofstream csv(o.csv); if (!csv) { std::fprintf(stderr, "cannot open csv %s\n", o.csv.c_str()); clients.clear(); ShutdownYojimbo(); return 4; }
    std::ofstream loop_timing(o.csv + ".loop_timing.csv");
    if (!loop_timing) { std::fprintf(stderr, "cannot open loop timing csv %s\n", (o.csv + ".loop_timing.csv").c_str()); clients.clear(); ShutdownYojimbo(); return 4; }
    loop_timing << "iteration,scheduled_monotonic_us,actual_monotonic_us,loop_start_delay_us,state_submit_monotonic_us\n";
    csv << "elapsed_s,monotonic_s,clients,connected,connect_failures,disconnects,rx_packets,tx_packets,rx_messages,tx_messages,request_submit,request_tx,challenge_rx,response_submit,response_tx,connected_events,request_timeout,response_timeout,send_errors,receive_errors,adapter_drops,request_clients_sent,challenge_clients_received,challenge_clients_on_time,response_clients_sent,loop_start_delay_us,state_submit_monotonic_us\n";
    std::ofstream raw_age;
    if (!o.age_raw_csv.empty()) { raw_age.open(o.age_raw_csv); if (!raw_age) { std::fprintf(stderr, "cannot open raw age csv %s\n", o.age_raw_csv.c_str()); clients.clear(); ShutdownYojimbo(); return 4; } raw_age << "elapsed_s,client_index,state_age_us\n"; }
    const auto origin = Clock::now(); for (size_t i = 0; i < clients.size(); ++i) clients[i]->MarkStart(origin);
    uint64_t rx_messages = 0, tx_messages = 0;
    auto last_sample = origin; auto next = origin; auto next_age_sample = origin; unsigned second = 0;
    uint64_t max_loop_start_delay_us = 0, delayed_iterations = 0, last_state_submit_us = 0;
    uint64_t iteration = 0;
    while (second < o.duration) {
        const auto now = Clock::now();
        const auto loop_delay = now > next ? Micros(now) - Micros(next) : 0;
        max_loop_start_delay_us = std::max(max_loop_start_delay_us, loop_delay);
        if (loop_delay > 16700) ++delayed_iterations;
        const auto ramped = o.ramp_seconds ? std::min(o.clients, (o.clients * static_cast<size_t>(std::chrono::duration_cast<std::chrono::seconds>(now-origin).count()+1)) / o.ramp_seconds) : o.clients;
        io.restart(); io.poll();
        for (size_t i = 0; i < ramped; ++i) {
            clients[i]->Poll();
            const size_t bucket = i % 100;
            const unsigned workload = bucket < o.idle_percent ? 0 : (bucket < o.idle_percent + o.hz20_percent ? 1 : 2);
            clients[i]->SendLoad(workload, o.unreliable_bytes, o.reliable_bytes, o.reliable_ms, now);
            last_state_submit_us = std::max(last_state_submit_us, clients[i]->LastStateSubmitUs());
        }
        loop_timing << ++iteration << ',' << Micros(next) << ',' << Micros(now) << ',' << loop_delay << ','
                    << last_state_submit_us << '\n';
        if ((o.simulator_rtt_ms || o.simulator_loss_percent) && now >= next_age_sample) {
            const auto age_time = Micros(now);
            for (size_t i = 0; i < ramped; ++i) {
                uint64_t age=0;
                if (raw_age && clients[i]->CurrentAge(age_time, age))
                    raw_age << std::chrono::duration<double>(now-origin).count() << ',' << i << ',' << age << '\n';
            }
            next_age_sample = now + std::chrono::microseconds(16667);
        }
        if (now - last_sample >= std::chrono::seconds(1)) {
            uint64_t rx = 0, tx = 0, connected = 0, failures = 0, disconnects = 0;
            for (auto &c : clients) { rx += c->TakeRxPackets(); tx += c->TakeTxPackets(); connected += c->connected_now; failures += c->failures; disconnects += c->disconnects; rx_messages += c->rx_messages_; tx_messages += c->tx_messages_; c->rx_messages_ = c->tx_messages_ = 0; }
            uint64_t req_submit=0, req_tx=0, challenges=0, resp_submit=0, resp_tx=0, connected_events=0, req_timeout=0, resp_timeout=0, send_errors=0, receive_errors=0, adapter_drops=0, req_clients=0, challenge_clients=0, challenge_ontime=0, response_clients=0;
            for (auto &c : clients) { req_submit+=c->request_submit; req_tx+=c->request_tx; challenges+=c->challenge_rx; resp_submit+=c->response_submit; resp_tx+=c->response_tx; connected_events+=c->connected_events; send_errors+=c->send_errors; receive_errors+=c->ReceiveErrors(); adapter_drops+=c->AdapterDrops(); req_clients+=c->request_client_sent; challenge_clients+=c->challenge_client_received; challenge_ontime+=c->challenge_client_on_time; response_clients+=c->response_client_sent; if(c->failure_reason==yojimbo::YOJIMBO_CLIENT_DISCONNECT_REASON_CONNECTION_REQUEST_TIMED_OUT)++req_timeout; if(c->failure_reason==yojimbo::YOJIMBO_CLIENT_DISCONNECT_REASON_CONNECTION_RESPONSE_TIMED_OUT)++resp_timeout; }
            csv << std::setprecision(12) << ++second << ',' << std::chrono::duration<double>(now.time_since_epoch()).count() << ',' << ramped << ',' << connected << ',' << failures << ',' << disconnects << ',' << rx << ',' << tx << ',' << rx_messages << ',' << tx_messages << ',' << req_submit << ',' << req_tx << ',' << challenges << ',' << resp_submit << ',' << resp_tx << ',' << connected_events << ',' << req_timeout << ',' << resp_timeout << ',' << send_errors << ',' << receive_errors << ',' << adapter_drops << ',' << req_clients << ',' << challenge_clients << ',' << challenge_ontime << ',' << response_clients << ',' << max_loop_start_delay_us << ',' << last_state_submit_us << '\n';
            csv.flush(); rx_messages = tx_messages = 0; last_sample = now;
            max_loop_start_delay_us = 0;
        }
        next += std::chrono::microseconds(16667); std::this_thread::sleep_until(next);
    }
    std::map<int,uint64_t> failure_reasons;
    std::fprintf(stderr, "LOOP_DELAY_OVER_16700_US iterations=%llu\n",
        static_cast<unsigned long long>(delayed_iterations));
    for (auto &c : clients) { if (c->failure_reason) ++failure_reasons[c->failure_reason]; c->Disconnect(); }
    for (const auto &entry : failure_reasons) std::fprintf(stderr, "CONNECT_FAILURE reason=%s count=%llu\n",
        yojimbo::GetClientDisconnectReasonString(entry.first), static_cast<unsigned long long>(entry.second));
    io.restart(); io.poll();
    csv.close(); clients.clear(); ShutdownYojimbo(); return 0;
}
