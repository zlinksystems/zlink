// SPDX-License-Identifier: MPL-2.0
#include "coordinator.hpp"
#include "message.hpp"
#include "netcode.h"
#include "zlink_udp_issuer.h"
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/endian/conversion.hpp>
#include <openssl/x509v3.h>
#include <openssl/rand.h>
#include <openssl/sha.h>
#include <algorithm>
#include <atomic>
#include <ctime>
#include <iostream>
#include <map>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

extern "C" void zlink_udp_client_test_bind_next(uint16_t port);

namespace {
namespace asio = boost::asio;
namespace ssl = asio::ssl;
using asio::ip::tcp;
using asio::ip::udp;
using Error = boost::system::error_code;
using namespace std::chrono_literals;
using namespace zlink_udp::fallback;

constexpr uint64_t protocol = 0x11223344556677;
constexpr uint64_t client_id = 42;
constexpr uint8_t challenge_packet = 2;
constexpr uint8_t keepalive_packet = 4;
constexpr uint8_t disconnect_packet = 6;

void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}

void make_certificate(ssl::context &server, ssl::context &client) {
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(
        EVP_PKEY_Q_keygen(nullptr, nullptr, "EC", "prime256v1"), EVP_PKEY_free);
    std::unique_ptr<X509, decltype(&X509_free)> cert(X509_new(), X509_free);
    require(key && cert, "fixture certificate allocation failed");
    auto *name = X509_get_subject_name(cert.get());
    const unsigned char cn[] = "udp-fallback-test";
    std::unique_ptr<X509_EXTENSION, decltype(&X509_EXTENSION_free)> san(
        X509V3_EXT_conf_nid(nullptr, nullptr, NID_subject_alt_name, "IP:127.0.0.1"), X509_EXTENSION_free);
    require(X509_set_version(cert.get(), 2) == 1 &&
            ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1) == 1 &&
            X509_gmtime_adj(X509_getm_notBefore(cert.get()), -60) &&
            X509_gmtime_adj(X509_getm_notAfter(cert.get()), 3600) &&
            X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, cn, -1, -1, 0) == 1 &&
            X509_set_issuer_name(cert.get(), name) == 1 &&
            X509_set_pubkey(cert.get(), key.get()) == 1 && san &&
            X509_add_ext(cert.get(), san.get(), -1) == 1 &&
            X509_sign(cert.get(), key.get(), EVP_sha256()) > 0,
            "fixture certificate creation failed");
    require(SSL_CTX_use_certificate(server.native_handle(), cert.get()) == 1 &&
            SSL_CTX_use_PrivateKey(server.native_handle(), key.get()) == 1 &&
            X509_STORE_add_cert(SSL_CTX_get_cert_store(client.native_handle()), cert.get()) == 1,
            "fixture certificate setup failed");
}

enum class UdpMode { normal, blocked, stalled, full, race, reject_auth };
enum class TlsMode { normal, mute, race, plaintext, different_client_on_second_auth };
enum class AuthDecision { accepted, invalid_or_expired, wrong_client, spent };

uint64_t token_expiry(const Token &token) {
    // netcode_write_connect_token writes version, protocol ID, then creation and expiry times.
    constexpr size_t expiry_offset = 13 + 8 + 8;
    return boost::endian::load_little_u64(token.data() + expiry_offset);
}

class Fixture {
    using Client = std::unique_ptr<zlink_udp_client, decltype(&zlink_udp_client_destroy)>;
    using TokenHash = std::array<uint8_t, SHA256_DIGEST_LENGTH>;
    struct Issued {
        TokenHash hash;
        uint64_t client;
        bool spent = false;
    };

    struct TlsSession : std::enable_shared_from_this<TlsSession> {
        Fixture &fixture;
        ssl::stream<tcp::socket> stream;
        asio::steady_timer handshake_delay;
        Token token{};
        uint8_t receipt = 0;

        explicit TlsSession(Fixture &f)
            : fixture(f), stream(f.io_, f.server_context_), handshake_delay(f.io_) {}

        void accepted() {
            const auto self = shared_from_this();
            if (fixture.tls_mode_ == TlsMode::mute) {
                // Hold the accepted socket open without answering ClientHello.
                handshake_delay.expires_at(Clock::time_point::max());
                handshake_delay.async_wait([self](Error) {});
            } else if (fixture.tls_mode_ == TlsMode::plaintext) {
                read_auth(stream.next_layer());
            } else if (fixture.tls_mode_ == TlsMode::race) {
                // Release the pending UDP completion as the TLS handshake is about to run.
                fixture.release_udp();
                handshake_delay.expires_after(30ms);
                handshake_delay.async_wait([self](Error ec) { if (!ec) self->handshake(); });
            } else {
                handshake();
            }
        }

        void handshake() {
            stream.async_handshake(ssl::stream_base::server, [self = shared_from_this()](Error ec) {
                if (ec) {
                    ++self->fixture.tls_handshake_aborted;
                    return;
                }
                ++self->fixture.tls_handshakes;
                self->read_auth(self->stream);
            });
        }

        template<class Stream>
        void read_auth(Stream &transport) {
            asio::async_read(transport, asio::buffer(token),
                [self = shared_from_this(), &transport](Error ec, size_t) {
                    if (ec) return;
                    auto &f = self->fixture;
                    f.udp_disconnected_before_tls_auth = f.udp_disconnect_seen_.load();
                    const int attempts = ++f.tls_auth;
                    const auto client = f.tls_mode_ == TlsMode::different_client_on_second_auth && attempts == 2
                        ? client_id + 1 : client_id;
                    const auto decision = f.authenticate(self->token.data(), self->token.size(), client);
                    f.last_tls_auth = decision;
                    self->receipt = decision == AuthDecision::accepted;
                    asio::async_write(transport, asio::buffer(&self->receipt, 1),
                        [self](Error, size_t) {});
                });
        }
    };

public:
    explicit Fixture(UdpMode udp_mode = UdpMode::normal, TlsMode tls_mode = TlsMode::normal,
                     std::function<uint64_t()> now = [] { return std::time(nullptr); })
        : udp_mode_(udp_mode), tls_mode_(tls_mode), now_(std::move(now)),
          runtime_(zlink_udp_client_create(protocol, 1), zlink_udp_client_destroy),
          udp_(io_, {asio::ip::address_v4::loopback(), 0}),
          acceptor_(io_, {asio::ip::address_v4::loopback(), 0}),
          tick_(io_),
          adapter_([this](const yojimbo::Address &to, const uint8_t *data, int size) { send_udp(to, data, size); }) {
        require(runtime_ != nullptr, "fixture UDP runtime initialization failed");
        require(RAND_bytes(key_.data(), static_cast<int>(key_.size())) == 1, "fixture key generation failed");
        make_certificate(server_context_, client_context);
        const auto endpoint = udp_.local_endpoint();
        udp_address_ = endpoint.address().to_string() + ":" + std::to_string(endpoint.port());
        tls_endpoint_ = acceptor_.local_endpoint();
        server_ = std::make_unique<yojimbo::Server>(yojimbo::GetDefaultAllocator(), key_.data(),
            yojimbo::Address(udp_address_.c_str()), zlink_udp::Config(protocol), adapter_, zlink_udp::Now());
        require(server_->Start(udp_mode == UdpMode::full ? 1 : 2), "fixture UDP server start failed");
        receive_udp();
        tick();
        accept_tls();
        worker_ = std::thread([this] { io_.run(); });
    }

    ~Fixture() {
        io_.stop();
        worker_.join();
        server_->Stop();
    }

    Target target(std::string scheme = "tls") const {
        return {protocol, client_id, "loopback", std::move(scheme), tls_endpoint_};
    }

    Token issue(uint32_t lifetime = 30, uint64_t client = client_id) {
        Token token;
        const auto *address = udp_address_.c_str();
        auto issuer_key = key_;
        size_t length;
        const auto result = zlink_udp_issue_connect_token(protocol, client, &address, 1,
            nullptr, 0, lifetime, issuer_key.data(), issuer_key.size(), token.data(),
            token.size(), &length);
        OPENSSL_cleanse(issuer_key.data(), issuer_key.size());
        require(result == ZLINK_UDP_ISSUE_OK && length == token.size(), "fixture token issuance failed");
        TokenHash hash;
        require(SHA256(token.data(), token.size(), hash.data()) != nullptr, "fixture token hash failed");
        std::lock_guard<std::mutex> lock(issued_mutex_);
        prune_expired_locked();
        issued_.emplace(token_expiry(token), Issued{hash, client});
        return token;
    }

    size_t recorded_tokens() {
        std::lock_guard<std::mutex> lock(issued_mutex_);
        return std::count_if(issued_.begin(), issued_.end(),
            [](const auto &entry) { return entry.second.spent; });
    }

    void occupy_udp_slot() {
        const auto token = issue(30, 1);
        require(zlink_udp_client_connect(runtime_.get(), token.data(), token.size()) == 0, "fixture slot token failed");
        const auto end = Clock::now() + 1s;
        while (Clock::now() < end) {
            require(zlink_udp_client_update(runtime_.get(), zlink_udp::Now()) == 0, "fixture slot update failed");
            zlink_udp_event event;
            if (zlink_udp_client_poll(runtime_.get(), &event, 1)) {
                const bool connected = event.type == ZLINK_UDP_CONNECTED;
                zlink_udp_event_release(&event);
                require(connected, "fixture occupant was refused");
                return;
            }
            std::this_thread::sleep_for(2ms);
        }
        throw std::runtime_error("fixture occupant did not fill UDP server");
    }

    ssl::context client_context{ssl::context::tls_client};
    std::atomic<int> udp_auth{0}, tls_auth{0}, binds{0}, tls_accepts{0}, tls_handshakes{0};
    std::atomic<int> tls_handshake_aborted{0}, challenges{0}, dropped_responses{0}, udp_dropped{0};
    std::atomic<int> race_releases{0};
    std::atomic<AuthDecision> last_tls_auth{AuthDecision::invalid_or_expired};
    std::atomic<bool> udp_disconnected_before_tls_auth{false};

private:
    void prune_expired_locked() {
        issued_.erase(issued_.begin(), issued_.upper_bound(now_()));
    }

    // UDP and TLS share one consumption record per server instance (02-udp-transport.md:87,115):
    // a successful authentication on either path spends the token for both.
    AuthDecision authenticate(const uint8_t *bytes, size_t size, uint64_t client) {
        TokenHash hash;
        if (size != Token{}.size() || SHA256(bytes, size, hash.data()) == nullptr)
            return AuthDecision::invalid_or_expired;
        std::lock_guard<std::mutex> lock(issued_mutex_);
        prune_expired_locked();
        for (auto &entry : issued_) {
            auto &record = entry.second;
            if (record.hash != hash) continue;
            if (record.client != client) return AuthDecision::wrong_client;
            if (record.spent) return AuthDecision::spent;
            record.spent = true;
            ++binds;
            return AuthDecision::accepted;
        }
        return AuthDecision::invalid_or_expired;
    }

    void accept_tls() {
        auto session = std::make_shared<TlsSession>(*this);
        acceptor_.async_accept(session->stream.next_layer(), [this, session](Error ec) {
            if (ec) return;
            ++tls_accepts;
            session->accepted();
            accept_tls();
        });
    }

    void receive_udp() {
        udp_.async_receive_from(asio::buffer(incoming_), from_, [this](Error ec, size_t size) {
            if (ec) return;
            if (udp_mode_ == UdpMode::blocked) {
                if (size && (incoming_[0] & 0x0f) == disconnect_packet) udp_disconnect_seen_ = true;
                ++udp_dropped;
            } else if (udp_mode_ == UdpMode::stalled && challenges > 0) {
                ++dropped_responses;
            } else {
                const auto bytes = from_.address().to_v4().to_bytes();
                adapter_.Push(yojimbo::Address(bytes.data(), from_.port()), incoming_.data(), size);
            }
            receive_udp();
        });
    }

    void send_udp(const yojimbo::Address &to, const uint8_t *data, int size) {
        const auto *bytes = to.GetAddress4();
        const udp::endpoint address(asio::ip::address_v4({bytes[0], bytes[1], bytes[2], bytes[3]}), to.GetPort());
        const auto type = data[0] & 0x0f;
        if (type == challenge_packet) {
            if (udp_mode_ == UdpMode::stalled && challenges > 0) return;
            ++challenges;
        }
        if (udp_mode_ == UdpMode::race && !udp_released_ && type == keepalive_packet) {
            held_address_ = address;
            held_packet_.assign(data, data + size);
            return;
        }
        udp_.send_to(asio::buffer(data, size), address);
    }

    void release_udp() {
        udp_released_ = true;
        if (held_packet_.empty()) return;
        udp_.send_to(asio::buffer(held_packet_), held_address_);
        ++race_releases;
    }

    void send_udp_receipt(int slot, uint8_t receipt) {
        if (!server_->IsClientConnected(slot)) return;
        auto *message = zlink_udp::CreatePayload(*server_, slot, 0, &receipt, 1);
        require(message != nullptr, "fixture UDP receipt allocation failed");
        server_->SendMessage(slot, 0, message);
    }

    void tick() {
        tick_.expires_after(2ms);
        tick_.async_wait([this](Error ec) {
            if (ec) return;
            {
                std::lock_guard<std::mutex> lock(issued_mutex_);
                prune_expired_locked();
            }
            server_->ReceivePackets();
            server_->AdvanceTime(zlink_udp::Now());
            for (int slot = 0; slot < server_->GetMaxClients(); ++slot) {
                if (!server_->IsClientConnected(slot)) continue;
                while (auto *message = server_->ReceiveMessage(slot, 0)) {
                    ++udp_auth;
                    const auto [bytes, size] = zlink_udp::PayloadBytes(message);
                    const uint8_t receipt = udp_mode_ != UdpMode::reject_auth &&
                        authenticate(bytes, size, server_->GetClientId(slot)) == AuthDecision::accepted;
                    server_->ReleaseMessage(slot, message);
                    if (udp_mode_ == UdpMode::race) {
                        auto timer = std::make_shared<asio::steady_timer>(io_, 120ms);
                        timer->async_wait([this, timer, slot, receipt](Error error) {
                            if (!error) send_udp_receipt(slot, receipt);
                        });
                    } else {
                        send_udp_receipt(slot, receipt);
                    }
                }
            }
            server_->SendPackets();
            tick();
        });
    }

    const UdpMode udp_mode_;
    const TlsMode tls_mode_;
    const std::function<uint64_t()> now_;
    Client runtime_;
    asio::io_context io_;
    ssl::context server_context_{ssl::context::tls_server};
    udp::socket udp_;
    tcp::acceptor acceptor_;
    asio::steady_timer tick_;
    std::array<uint8_t, NETCODE_KEY_BYTES> key_{};
    std::array<uint8_t, zlink_udp::Adapter::MaxDatagramBytes> incoming_{};
    udp::endpoint from_, held_address_;
    std::vector<uint8_t> held_packet_;
    bool udp_released_ = false;
    std::atomic<bool> udp_disconnect_seen_{false};
    zlink_udp::Adapter adapter_;
    std::unique_ptr<yojimbo::Server> server_;
    std::string udp_address_;
    tcp::endpoint tls_endpoint_;
    std::mutex issued_mutex_;
    // The fixture uses the issuance table in place of validating sealed match claims.
    std::multimap<uint64_t, Issued> issued_;
    std::thread worker_;
};

void check_tls_trigger(const Result &result) {
    require(result.udp.started && result.tls.started, "both attempts must start");
    const auto delay = *result.tls.started - *result.udp.started;
    std::cout << "TLS start after " << std::chrono::duration<double, std::milli>(delay).count() << " ms\n";
    require(delay >= 1450ms && delay <= 1550ms, "TLS start must be 1500 ms +/- 50 ms after UDP");
}

void check_tls_win(const Result &result) {
    require(result.winner == Path::tls && result.outcome == Outcome::connected, "TLS must authenticate and win");
    require(result.udp.closed && result.auth_started && *result.udp.closed <= *result.auth_started,
        "UDP loser must close before TLS auth");
    require(result.finished < result.deadline, "TLS must finish inside the connect deadline");
}

void run(const std::string &name) {
    if (name == "udp") {
        // Fails if the fast UDP transport loses, TLS starts, or authentication/bind is duplicated.
        Fixture f;
        Coordinator coordinator(f.client_context);
        auto result = coordinator.connect(f.target(), [&] { return f.issue(); });
        require(result.winner == Path::udp && result.outcome == Outcome::connected, "normal UDP must win");
        require(!result.tls.started && f.tls_accepts == 0, "normal UDP must not start TLS");
        require(f.udp_auth == 1 && f.tls_auth == 0 && f.binds == 1 && !result.memory_updated &&
            f.recorded_tokens() == 1, "normal UDP auth/bind count and token consumed once");
    } else if (name == "local_failure") {
        Fixture f;
        asio::io_context io;
        udp::socket occupied(io, {udp::v4(), 0});
        Coordinator coordinator(f.client_context);
        auto result = coordinator.connect(f.target(), [&] {
            auto token = f.issue();
            zlink_udp_client_test_bind_next(occupied.local_endpoint().port());
            return token;
        });
        require(result.udp.started && result.udp.closed && result.tls.started &&
            !result.udp.connected && *result.udp.closed <= *result.tls.started &&
            *result.udp.closed - *result.udp.started < 100ms,
            "UDP creation must fail locally on the occupied port before TLS starts");
        check_tls_win(result);
        require(f.udp_auth == 0 && f.tls_auth == 1 && f.binds == 1, "local failure auth/bind count");
        const auto delay = *result.tls.started - *result.udp.closed;
        std::cout << "TLS start after local UDP failure: "
                  << std::chrono::duration<double, std::milli>(delay).count() << " ms\n";
        require(delay < 100ms, "TLS must start within 100 ms of local UDP failure");
    } else if (name == "blocked" || name == "stalled") {
        // Fails if loss or a single challenge prevents timely TLS, auth/bind or network-scoped memory.
        Fixture f(name == "blocked" ? UdpMode::blocked : UdpMode::stalled);
        Config config;
        require(config.memory_ttl == 24h, "default UDP failure memory TTL must be 24 hours");
        if (name == "stalled") config.memory_ttl = 25ms;
        Coordinator coordinator(f.client_context, config);
        Token first{};
        auto result = coordinator.connect(f.target(), [&] { return first = f.issue(); });
        check_tls_trigger(result);
        check_tls_win(result);
        require(f.udp_auth == 0 && f.tls_auth == 1 && f.binds == 1 && result.memory_updated, "fallback auth/bind and memory");
        if (name == "blocked") {
            require(f.recorded_tokens() == 1, "TLS fallback must consume the token once");
            require(f.udp_dropped > 0 && f.challenges == 0, "server adapter must drop incoming UDP");
            require(f.udp_disconnected_before_tls_auth, "server must observe UDP disconnect before TLS authentication");
            auto next = coordinator.connect(f.target(), [&] {
                auto token = f.issue();
                require(token != first, "the next attempt must use a fresh token");
                return token;
            });
            require(next.outcome == Outcome::connected && next.winner == Path::tls &&
                !next.udp.started && next.tls.started && *next.tls.started - next.started < 50ms &&
                !next.memory_updated && f.tls_auth == 2 && f.binds == 2, "remembered network must start TLS immediately");
            auto other = f.target();
            other.network = "other-network";
            auto isolated = coordinator.connect(other, [&] { return f.issue(); });
            check_tls_trigger(isolated);
            check_tls_win(isolated);
        } else {
            require(f.challenges == 1 && f.dropped_responses > 0, "server must deliver exactly the first UDP challenge");
            std::this_thread::sleep_until(result.finished + 30ms);
            auto expired_memory = coordinator.connect(f.target(), [&] { return f.issue(); });
            check_tls_trigger(expired_memory);
            check_tls_win(expired_memory);
        }
    } else if (name == "denied") {
        // Fails if a real netcode CONNECTION_DENIED starts TLS or is recorded as UDP failure.
        Fixture f(UdpMode::full);
        f.occupy_udp_slot();
        Coordinator coordinator(f.client_context);
        auto result = coordinator.connect(f.target(), [&] { return f.issue(); });
        require(result.outcome == Outcome::udp_denied && !result.winner && !result.tls.started &&
            !result.memory_updated && f.tls_accepts == 0 && f.udp_auth == 0 && f.binds == 0, "explicit UDP denial must terminate");
    } else if (name == "expired") {
        // Fails if an expired token authenticates or a rejected TLS attempt creates UDP failure memory.
        Fixture f;
        Coordinator coordinator(f.client_context);
        auto expired_token = f.issue(1);
        std::this_thread::sleep_for(1100ms);
        auto result = coordinator.connect(f.target(), [&] { return expired_token; });
        check_tls_trigger(result);
        require(result.winner == Path::tls && result.outcome == Outcome::auth_denied &&
            !result.udp.connected && !result.memory_updated && f.udp_auth == 0 && f.tls_auth == 1 && f.binds == 0,
            "TLS token rejection must not update UDP memory");
        auto fresh = coordinator.connect(f.target(), [&] { return f.issue(); });
        require(fresh.outcome == Outcome::connected && fresh.winner == Path::udp && !fresh.tls.started,
            "token rejection must leave the next attempt on UDP");
    } else if (name == "race") {
        // Fails if the racing TLS socket survives UDP transport selection or if both servers authenticate.
        Fixture f(UdpMode::race, TlsMode::race);
        Coordinator coordinator(f.client_context);
        auto result = coordinator.connect(f.target(), [&] { return f.issue(); });
        check_tls_trigger(result);
        require(result.winner == Path::udp && result.outcome == Outcome::connected &&
            result.udp.connected && *result.udp.connected - *result.tls.started < 30ms,
            "UDP completion must race the already-started TLS handshake");
        require(f.race_releases == 1 && f.tls_accepts == 1 &&
            f.tls_handshake_aborted == 1 && f.tls_handshakes == 0, "TLS server must observe the losing socket close during UDP auth");
        require(result.tls.closed && result.auth_started && *result.tls.closed <= *result.auth_started,
            "TLS loser must close before UDP auth");
        require(f.udp_auth == 1 && f.tls_auth == 0 && f.binds == 1 && !result.memory_updated &&
            f.recorded_tokens() == 1, "race must authenticate, bind and consume the token once on UDP");
    } else if (name == "token_reuse" || name == "token_auth_failure") {
        const bool reject_first = name == "token_auth_failure";
        Fixture f(UdpMode::blocked, reject_first ? TlsMode::different_client_on_second_auth : TlsMode::normal);
        Coordinator coordinator(f.client_context);
        const auto token = f.issue(30, reject_first ? client_id + 1 : client_id);
        auto first = coordinator.connect(f.target(), [&] { return token; });
        check_tls_trigger(first);
        if (reject_first) {
            require(first.winner == Path::tls && first.outcome == Outcome::auth_denied &&
                f.last_tls_auth == AuthDecision::wrong_client && f.tls_auth == 1 && f.binds == 0 &&
                f.recorded_tokens() == 0, "client authorization failure must leave the token unused");
        } else {
            check_tls_win(first);
            require(f.tls_auth == 1 && f.binds == 1 && f.recorded_tokens() == 1,
                "successful TLS auth must consume the token once");
        }
        auto second = coordinator.connect(f.target(), [&] { return token; });
        if (reject_first) {
            check_tls_win(second);
            require(f.tls_auth == 2 && f.binds == 1 && f.recorded_tokens() == 1,
                "the same token must authenticate after the failed attempt");
            std::cout << "TLS auth: wrong client, then accepted; binds=1\n";
        } else {
            require(second.winner == Path::tls && second.outcome == Outcome::auth_denied &&
                f.last_tls_auth == AuthDecision::spent && f.tls_auth == 2 && f.binds == 1 &&
                f.recorded_tokens() == 1, "second TLS authentication must deny the used token");
            std::cout << "TLS auth: accepted, then spent token denied; binds=1\n";
        }
    } else if (name == "token_expiry") {
        std::atomic<uint64_t> now{static_cast<uint64_t>(std::time(nullptr))};
        Fixture f(UdpMode::blocked, TlsMode::normal, [&] { return now.load(); });
        Coordinator coordinator(f.client_context);
        const auto token = f.issue();
        auto result = coordinator.connect(f.target(), [&] { return token; });
        check_tls_win(result);
        require(f.recorded_tokens() == 1, "successful TLS auth must create one token record");
        now = token_expiry(token);
        const auto end = Clock::now() + 100ms;
        while (Clock::now() < end && f.recorded_tokens() != 0)
            std::this_thread::sleep_for(1ms);
        const auto remaining = f.recorded_tokens();
        std::cout << "Used token records after expiry: " << remaining << '\n';
        require(remaining == 0, "expired token record must be removed without new auth");
        const auto expired = coordinator.connect(f.target(), [&] { return token; });
        require(expired.winner == Path::tls && expired.outcome == Outcome::auth_denied &&
            f.last_tls_auth == AuthDecision::invalid_or_expired && f.tls_auth == 2 && f.binds == 1 &&
            f.recorded_tokens() == 0, "an evicted token must still be denied");
    } else if (name == "timeout") {
        // Fails if a silent TLS peer resets the first attempt's five-second deadline or either path authenticates.
        Fixture f(UdpMode::blocked, TlsMode::mute);
        Coordinator coordinator(f.client_context);
        const auto before = Clock::now();
        auto result = coordinator.connect(f.target(), [&] { return f.issue(); });
        const auto wall = Clock::now() - before;
        check_tls_trigger(result);
        std::cout << "Timeout after " << std::chrono::duration<double, std::milli>(wall).count() << " ms\n";
        require(result.outcome == Outcome::timeout && !result.winner && !result.auth_started &&
            result.deadline - result.started == 5s && result.finished >= result.deadline &&
            result.finished - result.deadline < 50ms && wall < 5050ms &&
            f.udp_dropped > 0 && f.tls_accepts == 1 && f.tls_auth == 0 && !result.memory_updated,
            "both silent paths must time out at the shared 5 s deadline");
    } else if (name == "plaintext") {
        // Fails if tcp or ws is accepted as fallback configuration or a socket reaches the plaintext peer.
        Fixture f(UdpMode::blocked, TlsMode::plaintext);
        Coordinator coordinator(f.client_context);
        for (const auto *scheme : {"tcp", "ws"}) {
            auto result = coordinator.connect(f.target(scheme), [&] { return f.issue(); });
            require(result.outcome == Outcome::invalid_endpoint && !result.udp.started && !result.tls.started &&
                f.tls_accepts == 0 && f.binds == 0, "plaintext fallback must be rejected without dialing");
        }
    } else if (name == "auth_denied") {
        // Fails if a UDP winner's application authentication denial starts TLS or records UDP failure.
        Fixture f(UdpMode::reject_auth);
        Coordinator coordinator(f.client_context);
        auto result = coordinator.connect(f.target(), [&] { return f.issue(); });
        require(result.winner == Path::udp && result.outcome == Outcome::auth_denied &&
            !result.tls.started && f.udp_auth == 1 && f.tls_accepts == 0 && !result.memory_updated &&
            f.recorded_tokens() == 0, "UDP application auth denial must terminate without fallback or consumption");
    } else {
        throw std::runtime_error("unknown test scenario");
    }
}
} // namespace

int main(int argc, char **argv) {
    if (argc != 2) return 2;
    try {
        run(argv[1]);
        return 0;
    } catch (const std::exception &error) {
        std::cerr << argv[1] << " failed: " << error.what() << '\n';
        return 1;
    }
}
