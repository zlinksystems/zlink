#include "fast_tick.hpp"
#include "message.hpp"
#include "../channel/channel.hpp"
#include "receive_buffer_warning.hpp"
#include "netcode.h"
#include <boost/asio.hpp>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <limits>
#include <vector>
#include <cstring>
#include <csignal>
#include <chrono>
#include <fstream>
#include <iomanip>
#include <boost/asio/signal_set.hpp>
#ifdef ZLINK_UDP_SLOT_QUERY
#include <cerrno>
#include <dirent.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

using boost::asio::ip::udp;
namespace {
constexpr size_t MaxReceiveBatchPackets = 64;
constexpr int RequestedReceiveBufferBytes = 4 * 1024 * 1024;
constexpr size_t MaxTrafficSources = 4096;
struct TrafficKey {
    uint32_t address;
    uint16_t port;
    bool operator==(const TrafficKey &other) const { return address == other.address && port == other.port; }
};
struct TrafficKeyHash {
    size_t operator()(const TrafficKey &key) const {
        return (static_cast<size_t>(key.address) << 16) ^ key.port;
    }
};
TrafficKey MakeTrafficKey(const uint8_t address[4], uint16_t port) {
    return {(uint32_t(address[0]) << 24) | (uint32_t(address[1]) << 16) |
            (uint32_t(address[2]) << 8) | address[3], port};
}
std::string FormatTrafficKey(const TrafficKey &key) {
    return std::to_string((key.address >> 24) & 255) + "." + std::to_string((key.address >> 16) & 255) + "." +
           std::to_string((key.address >> 8) & 255) + "." + std::to_string(key.address & 255) + ":" + std::to_string(key.port);
}
std::ofstream metrics_file;
std::ofstream age_metrics_file;
std::chrono::steady_clock::time_point metrics_origin;
double SimulatorLatencyMs() { const char *v=std::getenv("ZLINK_UDP_SIMULATOR_LATENCY_MS"); return v?std::strtod(v,nullptr):0.0; }
double SimulatorLossPercent() { const char *v=std::getenv("ZLINK_UDP_SIMULATOR_LOSS_PERCENT"); return v?std::strtod(v,nullptr):0.0; }
yojimbo::ClientServerConfig ServerConfig(uint64_t protocol) {
    auto config=zlink_udp::Config(protocol);
    config.networkSimulator=SimulatorLatencyMs()>0.0 || SimulatorLossPercent()>0.0;
    return config;
}
class UdpServer {
public:
    UdpServer(boost::asio::io_context &io, uint16_t port, const std::string &public_host, const std::string &bind_host, uint64_t protocol, const uint8_t *key, unsigned hz, bool amplification_probe)
        : io_(io), socket_(io_, udp::endpoint(boost::asio::ip::make_address_v4(bind_host), port)), timer_(io_), interval_(1000 / hz),
          adapter_([this](const yojimbo::Address &to, const uint8_t *data, int size){ Send(to,data,size); },
                   [this](int client) { OnDisconnect(client); }),
          server_(yojimbo::GetDefaultAllocator(), key, yojimbo::Address(public_host.c_str(), port), ServerConfig(protocol), adapter_, zlink_udp::Now()),
          port_(port), amplification_probe_(amplification_probe) {
        boost::system::error_code buffer_error;
        socket_.set_option(boost::asio::socket_base::receive_buffer_size(RequestedReceiveBufferBytes), buffer_error);
        boost::asio::socket_base::receive_buffer_size actual_option;
        boost::system::error_code query_error;
        socket_.get_option(actual_option, query_error);
        const int actual = query_error ? -1 : actual_option.value();
        std::fprintf(stderr, "SO_RCVBUF port=%u requested=%d actual=%d set_error=%d get_error=%d\n",
                     port_, RequestedReceiveBufferBytes, actual, buffer_error.value(), query_error.value());
        const std::string warning = zlink_udp::ReceiveBufferWarning(RequestedReceiveBufferBytes, actual);
        if (!warning.empty())
            std::fprintf(stderr, "%s", warning.c_str());
        started_ = server_.Start(yojimbo::MaxClients); if(started_){
            std::fprintf(stderr, "SERVER_OBJECT port=%u slots=%d reliable_bytes=%zu incoming_bytes=%zu outgoing_bytes=%zu latest_state_bytes=%zu\n",
                         port_, yojimbo::MaxClients, sizeof(reliable_), sizeof(incoming_), sizeof(outgoing_), sizeof(latest_state_sent_us_));
            if(SimulatorLatencyMs()>0.0 || SimulatorLossPercent()>0.0){server_.SetLatency(static_cast<float>(SimulatorLatencyMs())); server_.SetPacketLoss(static_cast<float>(SimulatorLossPercent()));}
            Receive();
            next_base_tick_ = Clock::now() + interval_;
            Tick(next_base_tick_);
        }
#ifdef ZLINK_UDP_AUTH_MUTATION_INFLATE
        if(amplification_probe){ traffic_[MakeTrafficKey(std::array<uint8_t,4>{127,0,0,1}.data(),9)].first=1; const uint8_t byte=0; Send(yojimbo::Address(127,0,0,1,9),&byte,1); }
#endif
    }
    ~UdpServer() { Stop(); }
    void Stop() {
        if (stopped_) return;
        stopped_ = true;
        if (started_) { server_.Stop(); started_ = false; }
        boost::system::error_code ignored;
        timer_.cancel(ignored);
        socket_.close(ignored);
        if (amplification_probe_) for(const auto &entry:traffic_) std::fprintf(stderr,"TRAFFIC %s server=%u request=%llu response=%llu\n",FormatTrafficKey(entry.first).c_str(),port_,(unsigned long long)entry.second.first,(unsigned long long)entry.second.second);
        std::fflush(stderr);
    }
    bool Started() const { return started_; }
#ifdef ZLINK_UDP_SLOT_QUERY
    void AppendSlotUsage(std::string &snapshot) const {
        char address[yojimbo::MaxAddressLength];
        snapshot += server_.GetAddress().ToString(address, sizeof(address));
        snapshot += ' ';
        snapshot += std::to_string(server_.GetNumConnectedClients());
        snapshot += ' ';
        snapshot += std::to_string(server_.GetMaxClients());
        snapshot += '\n';
    }
#endif
private:
    using Clock = std::chrono::steady_clock;

    void ProcessReceived(boost::system::error_code ec, size_t n) {
        if (!ec || ec == boost::asio::error::message_size) {
            ++rx_packets_;
            if(n && (buffer_[0]&0x0f)==0) ++request_packets_rx_;
            if(n && (buffer_[0]&0x0f)==3) ++response_packets_rx_;
            const auto bytes = from_.address().to_v4().to_bytes();
            const auto key = MakeTrafficKey(bytes.data(), from_.port());
            // Capped like the send side: spoofed sources must not grow the map without bound.
            if (amplification_probe_ && (traffic_.count(key) || traffic_.size() < MaxTrafficSources)) { auto &counts=traffic_[key]; counts.first=std::min<uint64_t>(std::numeric_limits<uint64_t>::max()-n,counts.first)+n; }
            if (interval_ > zlink_udp::FastTickPolicy::Interval &&
                zlink_udp::FastTickPolicy::IsLargeDatagram(buffer_.data(), n) &&
                server_.GetNumConnectedClients() != 0 && large_datagrams_.size() < zlink_udp::Adapter::MaxQueuedPackets)
                large_datagrams_.insert(key);
            adapter_.Push(yojimbo::Address(bytes.data(),from_.port()),buffer_.data(),n);
        } else if(ec!=boost::asio::error::operation_aborted &&
                  ec!=boost::asio::error::would_block && ec!=boost::asio::error::try_again) {
            ++receive_errors_;
        }
    }
    void Receive() {
        socket_.async_receive_from(boost::asio::buffer(buffer_), from_, [this](boost::system::error_code ec,size_t n){
            ProcessReceived(ec,n);
            for (size_t drained=1; drained<MaxReceiveBatchPackets; ++drained) {
                boost::system::error_code drain_ec;
                if (socket_.available(drain_ec)==0 || drain_ec) break;
                const auto received=socket_.receive_from(boost::asio::buffer(buffer_),from_,0,drain_ec);
                ProcessReceived(drain_ec,received);
                if (drain_ec) break;
            }
            Receive();
        });
    }
    void Send(const yojimbo::Address &to,const uint8_t *data,int size) {
        try {
        auto endpoint=udp::endpoint(boost::asio::ip::address_v4(boost::asio::ip::address_v4::bytes_type{to.GetAddress4()[0],to.GetAddress4()[1],to.GetAddress4()[2],to.GetAddress4()[3]}),to.GetPort());
        const auto bytes = endpoint.address().to_v4().to_bytes();
        const auto key = MakeTrafficKey(bytes.data(), endpoint.port());
        const uint8_t packet_type=size>0?data[0]&0x0f:255;
#ifdef ZLINK_UDP_AUTH_MUTATION_INFLATE
        auto packet=std::make_shared<std::vector<uint8_t>>(data,data+size); packet->push_back(0); const auto response_size=size+1;
#else
        auto packet=std::make_shared<std::vector<uint8_t>>(data,data+size); const auto response_size=size;
#endif
        socket_.async_send_to(boost::asio::buffer(*packet),endpoint,[this,packet,key,response_size,packet_type](boost::system::error_code ec,size_t){
            if(ec){ ++send_errors_; return; } ++tx_packets_; if(packet_type==2) ++challenge_packets_tx_; if (!amplification_probe_) return; auto it=traffic_.find(key); if(it==traffic_.end()&&traffic_.size()>=MaxTrafficSources)return; auto &counts=traffic_[key]; counts.second=std::min<uint64_t>(std::numeric_limits<uint64_t>::max()-response_size,counts.second)+response_size;
            if(counts.second>counts.first){const auto address=FormatTrafficKey(key); std::fprintf(stderr,"AMPLIFICATION_FAIL %s request=%llu response=%llu\n",address.c_str(),(unsigned long long)counts.first,(unsigned long long)counts.second); std::fflush(stderr);}
        });
        } catch (...) { io_failed_ = true; }
    }
    void OnDisconnect(int client) {
        fast_tick_.Reset(client);
        auto &pending = reliable_[client].pending_echo;
        if (pending) server_.ReleaseMessage(client, std::exchange(pending, nullptr));
        incoming_[client].reset();
        outgoing_[client].reset();
        latest_state_sent_us_[client] = 0;
    }

    void EchoReliable(int client) {
        auto &peer = reliable_[client];
        while (server_.CanSendMessage(client, 0)) {
            if (!peer.pending_echo) peer.pending_echo = server_.ReceiveMessage(client, 0);
            auto *message = peer.pending_echo;
            if (!message) return;
            if (!zlink_udp::IsPayloadMessage(message)) {
                server_.ReleaseMessage(client, std::exchange(peer.pending_echo, nullptr));
                continue;
            }
            const auto result = peer.send.Submit(zlink_udp::PayloadBytes(message).second,
                [&] { return message; },
                [&](auto *reply) { server_.SendMessage(client, 0, reply); });
            // Retry the same echo after an ACK frees budget, before receiving another.
            if (result != zlink_udp::ReliableSendBudget::Result::Sent) return;
            peer.pending_echo = nullptr;
        }
    }

    void UpdateClient(int i) {
        if(!incoming_[i]) incoming_[i].reset(new zlink_udp::ChannelLayer([] { return zlink_udp::ChannelClockMilliseconds(); }));
        if(!outgoing_[i]) outgoing_[i].reset(new zlink_udp::ChannelLayer([] { return zlink_udp::ChannelClockMilliseconds(); }));
        EchoReliable(i);
        while(auto *base=server_.ReceiveMessage(i,1)) {
            if (!zlink_udp::IsPayloadMessage(base)) { server_.ReleaseMessage(i,base); continue; }
            auto [payload, payload_size] = zlink_udp::PayloadBytes(base);
            zlink_udp::UnreliableFrame frame;
            if(incoming_[i]->ReceiveUnreliable(payload,payload_size,0,frame)) {
                if (frame.body.size() >= sizeof(uint64_t)) {
                    uint64_t sent_us=0; std::memcpy(&sent_us,frame.body.data(),sizeof sent_us);
                    if (sent_us > latest_state_sent_us_[i]) latest_state_sent_us_[i]=sent_us;
                }
                outgoing_[i]->QueueUnreliable(frame.channel,frame.binding_generation,frame.header_length,frame.body.data(),frame.body.size());
            }
            server_.ReleaseMessage(i,base);
        }
        outgoing_[i]->SendPending([this,i](const std::vector<uint8_t> &wire){
            yojimbo::Message *reply=nullptr;
            try { reply=zlink_udp::CreatePayload(server_,i,1,wire.data(),wire.size());
                if(reply){if(server_.CanSendMessage(i,1)) server_.SendMessage(i,1,reply); else server_.ReleaseMessage(i,reply);}
            } catch (...) { if(reply) server_.ReleaseMessage(i,reply); }
        });
    }

    void Tick(Clock::time_point deadline) {
        timer_.expires_at(deadline);
        timer_.async_wait([this](boost::system::error_code ec) {
            if (ec) return;
            const auto tick_start = Clock::now();
            const bool base_tick = tick_start >= next_base_tick_;
            if (base_tick) {
                // Skip missed deadlines without permitting a burst of catch-up base ticks.
                next_base_tick_ += interval_ * ((tick_start - next_base_tick_) / interval_ + 1);
            }

            const double now = zlink_udp::Now();
            server_.AdvanceTime(now);
            server_.ReceivePackets();
            const bool adaptive = interval_ > zlink_udp::FastTickPolicy::Interval;
            bool recent_upload = false;
            int fast_sends = 0;
            int fast_data_sends = 0;
            if (base_tick || server_.GetNumConnectedClients() != 0) {
                for (int i = 0; i < yojimbo::MaxClients; ++i) {
                    if (!server_.IsClientConnected(i)) continue;
                    // Match datagram size to a connected slot and require reliable receive progress.
                    if (!large_datagrams_.empty() && fast_tick_.HasNewPackets(server_, i)) {
                        const auto *address = server_.GetClientAddress(i);
                        if (large_datagrams_.count(MakeTrafficKey(address->data.ipv4, address->port)))
                            fast_tick_.NoteLargeDatagram(i, now);
                    }
                    if (adaptive) recent_upload |= fast_tick_.RecentUpload(i, now);
                    if (base_tick) {
                        UpdateClient(i);
                        if (adaptive) fast_tick_.NoteSent(server_, i);
                    } else if (const int bytes = fast_tick_.SendFast(server_, i, now)) {
                        ++fast_sends;
                        // An empty connection packet serializes to a one-byte channel count.
                        fast_data_sends += bytes > 1;
                    }
                }
            }
            large_datagrams_.clear();
            if (base_tick && age_metrics_file) {
                const auto now_us=static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now().time_since_epoch()).count());
                const auto elapsed=std::chrono::duration<double>(std::chrono::steady_clock::now()-metrics_origin).count();
                for (int i=0;i<yojimbo::MaxClients;i++) if (latest_state_sent_us_[i] && now_us>=latest_state_sent_us_[i])
                age_metrics_file << std::setprecision(12) << elapsed << ',' << now_us / 1000000.0 << ',' << port_ << ',' << i << ',' << (now_us-latest_state_sent_us_[i]) << '\n';
            }
            if (base_tick) zlink_udp::SendPacketsForTick(server_);
            if (metrics_file) {
                const auto now = std::chrono::steady_clock::now();
                const auto elapsed = std::chrono::duration<double>(now - metrics_origin).count();
                const auto tick_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(now - tick_start).count();
                const auto monotonic_s = std::chrono::duration<double>(now.time_since_epoch()).count();
                metrics_file << std::setprecision(12) << elapsed << ',' << monotonic_s << ',' << port_ << ',' << tick_ns << ',' << rx_packets_ << ',' << tx_packets_ << ',' << server_.GetNumConnectedClients() << ',' << request_packets_rx_ << ',' << challenge_packets_tx_ << ',' << response_packets_rx_ << ',' << adapter_.ConnectedEvents() << ',' << adapter_.DroppedPackets() << ',' << adapter_.PeakQueueDepth() << ',' << receive_errors_ << ',' << send_errors_ << ',' << (base_tick ? "base" : "fast") << ',' << fast_sends << ',' << fast_data_sends << '\n';
                rx_packets_ = tx_packets_ = 0;
            }
            if(io_failed_){std::fprintf(stderr,"server send adapter failed on port %u\n",port_); Stop(); io_.stop(); return;}
            Tick(recent_upload ? std::min(next_base_tick_, tick_start + zlink_udp::FastTickPolicy::Interval)
                               : next_base_tick_);
        });
    }
    struct ReliablePeer {
        zlink_udp::ReliableSendBudget send;
        yojimbo::Message *pending_echo = nullptr;
    };
    boost::asio::io_context &io_; udp::socket socket_; boost::asio::steady_timer timer_; std::chrono::milliseconds interval_;
    Clock::time_point next_base_tick_;
    zlink_udp::FastTickPolicy fast_tick_;
    std::unordered_set<TrafficKey, TrafficKeyHash> large_datagrams_;
    std::array<uint8_t,yojimbo::MaxAdapterPacketBytes + 1> buffer_{}; udp::endpoint from_;
    std::array<ReliablePeer,yojimbo::MaxClients> reliable_{};
    std::array<std::unique_ptr<zlink_udp::ChannelLayer>,yojimbo::MaxClients> incoming_{}, outgoing_{};
    std::array<uint64_t,yojimbo::MaxClients> latest_state_sent_us_{};
    zlink_udp::Adapter adapter_; zlink_udp::FastTickServer server_; uint16_t port_; bool started_=false, stopped_=false, io_failed_=false;
    bool amplification_probe_=false;
    std::unordered_map<TrafficKey,std::pair<uint64_t,uint64_t>,TrafficKeyHash> traffic_; uint64_t rx_packets_=0,tx_packets_=0,request_packets_rx_=0,response_packets_rx_=0,challenge_packets_tx_=0,receive_errors_=0,send_errors_=0;
};

#ifdef ZLINK_UDP_SLOT_QUERY
// A connection receives one snapshot through the same io_context that drives netcode.
class SlotQuery {
public:
    using Local = boost::asio::local::stream_protocol;

    SlotQuery(boost::asio::io_context &io, const std::string &path,
              const std::vector<std::unique_ptr<UdpServer>> &servers)
        : acceptor_(io), path_(path), servers_(servers) {}

    ~SlotQuery() {
        if (bound_) ::unlink(path_.c_str());
    }

    void Listen() {
        const Local::endpoint endpoint(path_);
        // Serialize probe, unlink, bind and listen across servers starting in this directory.
        const auto slash = path_.rfind('/');
        const auto parent = slash == std::string::npos ? "." : path_.substr(0, slash + 1);
        const auto close_directory = [](DIR *dir) { ::closedir(dir); };
        const std::unique_ptr<DIR, decltype(close_directory)> directory(::opendir(parent.c_str()), close_directory);
        if (!directory || ::flock(::dirfd(directory.get()), LOCK_EX) == -1)
            ThrowSocketError(errno, "lock slot socket directory");

        RemoveStaleSocket(endpoint);
        acceptor_.open(endpoint.protocol());
        acceptor_.bind(endpoint);
        bound_ = true;
        acceptor_.listen();
        Accept();
    }

private:
    [[noreturn]] static void ThrowSocketError(int code, const char *operation) {
        throw boost::system::system_error(code, boost::system::system_category(), operation);
    }

    void RemoveStaleSocket(const Local::endpoint &endpoint) {
        Local::socket probe(acceptor_.get_executor(), endpoint.protocol());
        probe.non_blocking(true);
        if (::connect(probe.native_handle(), endpoint.data(), static_cast<socklen_t>(endpoint.size())) == 0)
            ThrowSocketError(EADDRINUSE, "slot socket already in use by a running server");

        const int error = errno;
        if (error == ENOENT) return;
        if (error == EAGAIN)
            ThrowSocketError(EADDRINUSE, "slot socket already in use; listen queue is full");
        if (error != ECONNREFUSED) ThrowSocketError(error, "probe slot socket");

        struct stat entry {};
        if (::lstat(path_.c_str(), &entry) == -1) {
            if (errno == ENOENT) return;
            ThrowSocketError(errno, "inspect slot socket path");
        }
        if (!S_ISSOCK(entry.st_mode))
            ThrowSocketError(EADDRINUSE, "slot socket path exists and is not a socket");
        if (::unlink(path_.c_str()) == -1 && errno != ENOENT)
            ThrowSocketError(errno, "remove stale slot socket");
    }

    void Accept() {
        acceptor_.async_accept([this](boost::system::error_code ec, Local::socket socket) {
            if (ec) {
                if (ec == boost::asio::error::operation_aborted) return;
                if (ec != boost::asio::error::try_again && ec != boost::asio::error::would_block &&
                    ec != boost::asio::error::interrupted && ec != boost::asio::error::connection_aborted)
                    throw boost::system::system_error(ec, "UDP slot query accept failed");
            }
            Accept();
            if (ec) return;

            auto client = std::make_shared<Local::socket>(std::move(socket));
            auto snapshot = std::make_shared<std::string>();
            for (const auto &server : servers_) server->AppendSlotUsage(*snapshot);
            snapshot->append(".\n");
            boost::asio::async_write(*client, boost::asio::buffer(*snapshot),
                [client, snapshot](boost::system::error_code, std::size_t) {});
        });
    }

    Local::acceptor acceptor_;
    const std::string &path_;
    const std::vector<std::unique_ptr<UdpServer>> &servers_;
    bool bound_ = false;
};
#endif
}
int main(int argc,char **argv) {
    // Optional `--public-host <ipv4>` (anywhere after the key): the address netcode checks connect
    // tokens against. Default 127.0.0.1. Tokens must be issued for <public-host>:<port>.
    // Optional `--bind-host <ipv4>`: local interface for the UDP socket (default 0.0.0.0). Needed only
    // when replies must leave from the public address itself, e.g. a loopback alias in tests.
    std::string public_host="127.0.0.1", bind_host="0.0.0.0";
#ifdef ZLINK_UDP_SLOT_QUERY
    std::string slots_path;
#endif
    std::vector<char *> args;
    for(int i=0;i<argc;i++) {
        if(i>=4 && std::strcmp(argv[i],"--public-host")==0) { if(i+1>=argc)return 64; public_host=argv[++i]; }
        else if(i>=4 && std::strcmp(argv[i],"--bind-host")==0) { if(i+1>=argc)return 64; bind_host=argv[++i]; }
#ifdef ZLINK_UDP_SLOT_QUERY
        // The filesystem socket belongs in a directory accessible only to the server and issuers.
        else if (i >= 4 && std::strcmp(argv[i], "--slots-socket") == 0) {
            if (i + 1 >= argc || !argv[i + 1][0]) return 64;
            slots_path = argv[++i];
        }
#endif
        else args.push_back(argv[i]);
    }
    if(!yojimbo::Address(public_host.c_str(),1).IsValid() || yojimbo::Address(public_host.c_str(),1).GetType()!=yojimbo::ADDRESS_IPV4) {
        std::fprintf(stderr,"--public-host must be an IPv4 address\n"); return 64;
    }
    boost::system::error_code bind_error; boost::asio::ip::make_address_v4(bind_host,bind_error);
    if(bind_error) { std::fprintf(stderr,"--bind-host must be an IPv4 address\n"); return 64; }
    argc=static_cast<int>(args.size()); argv=args.data();
    if(argc<4||argc>5)return 64;
    uint64_t protocol=std::strtoull(argv[2],nullptr,0); uint8_t key[yojimbo::KeyBytes]{};
    if(std::strlen(argv[3])!=yojimbo::KeyBytes*2)return 64;
    for(size_t i=0;i<sizeof key;i++){ unsigned x=0; std::sscanf(argv[3]+2*i,"%2x",&x); key[i]=static_cast<uint8_t>(x); }
    bool amplification_probe=std::getenv("ZLINK_UDP_AUTH_TRAFFIC") && std::strcmp(std::getenv("ZLINK_UDP_AUTH_TRAFFIC"),"1")==0;
    bool mutation_probe=false;
#ifdef ZLINK_UDP_AUTH_MUTATION_INFLATE
    mutation_probe=argc==5&&std::strcmp(argv[4],"--amplification-mutation-test")==0;
    amplification_probe=mutation_probe;
#endif
    unsigned hz=argc==5&&!mutation_probe?static_cast<unsigned>(std::atoi(argv[4])):60; if(!hz||hz>1000)return 64;
    if(std::getenv("ZLINK_UDP_AUTH_TRACE")) netcode_log_level(NETCODE_LOG_LEVEL_DEBUG);
    if(!InitializeYojimbo())return 2;
    metrics_origin = std::chrono::steady_clock::now();
    if (const char *path=std::getenv("ZLINK_UDP_SERVER_METRICS")) { metrics_file.open(path, std::ios::out | std::ios::trunc); metrics_file << "elapsed_s,monotonic_s,port,tick_ns,rx_packets,tx_packets,connections,request_rx,challenge_tx,response_rx,connected_events,adapter_drops,adapter_peak_queue,receive_errors,send_errors,tick_kind,fast_sends,fast_data_sends\n"; }
    if (const char *path=std::getenv("ZLINK_UDP_SERVER_AGE_CSV")) { age_metrics_file.open(path, std::ios::out | std::ios::trunc); age_metrics_file << "elapsed_s,monotonic_s,port,client_index,state_age_us\n"; }
    boost::asio::io_context io;
    boost::asio::signal_set signals(io, SIGINT, SIGTERM);
    std::vector<uint16_t> ports;
    const std::string port_list(argv[1]);
    for (size_t begin = 0; begin <= port_list.size();) {
        const size_t end = port_list.find(',', begin);
        const auto part = port_list.substr(begin, end == std::string::npos ? end : end - begin);
        const unsigned port = static_cast<unsigned>(std::strtoul(part.c_str(), nullptr, 10));
        if (!port || port > 65535) return 64;
        for (const auto existing : ports) if (existing == port) return 64;
        ports.push_back(static_cast<uint16_t>(port));
        if (end == std::string::npos) break;
        begin = end + 1;
    }
    if (ports.empty()) return 64;
    std::vector<std::unique_ptr<UdpServer>> servers;
#ifdef ZLINK_UDP_SLOT_QUERY
    SlotQuery slots(io, slots_path, servers);
    if (!slots_path.empty()) {
        try {
            slots.Listen();
        } catch (const boost::system::system_error &error) {
            std::fprintf(stderr, "UDP slot query listen failed: %s\n", error.what());
            ShutdownYojimbo();
            return 2;
        }
    }
#endif
    int status = 0;
    try {
        for (const auto port : ports) {
            servers.emplace_back(new UdpServer(io, port, public_host, bind_host, protocol, key, hz, amplification_probe));
            if (!servers.back()->Started())
                throw std::runtime_error("server object failed to start on port " + std::to_string(port));
        }
        signals.async_wait([&](const boost::system::error_code &, int) { io.stop(); });
        io.run();
    } catch (const std::exception &error) {
        std::fprintf(stderr, "%s\n", error.what());
        status = 2;
    }
    servers.clear();
    ShutdownYojimbo();
    return status;
}
