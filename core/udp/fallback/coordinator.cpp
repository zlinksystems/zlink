// SPDX-License-Identifier: MPL-2.0
#include "coordinator.hpp"
#include "message.hpp"
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <memory>
#include <stdexcept>

namespace zlink_udp::fallback {
namespace {
namespace asio = boost::asio;
namespace ssl = asio::ssl;
using asio::ip::tcp;
using Error = boost::system::error_code;
using namespace std::chrono_literals;

class Attempt {
public:
    Attempt(const Target &target, const Token &token, ssl::context &context, const Config &config)
        : target_(target), token_(token), tls_context_(context), config_(config) {}

    Result run(bool skip_udp) {
        result_.started = Clock::now();
        result_.deadline = result_.started + config_.connect_timeout;
        deadline_timer_.expires_at(result_.deadline);
        deadline_timer_.async_wait([this](Error ec) {
            if (!ec) finish(Outcome::timeout);
        });

        if (skip_udp || !start_udp()) {
            start_tls();
        } else {
            fallback_timer_.expires_at(*result_.udp.started + config_.fallback_delay);
            fallback_timer_.async_wait([this](Error ec) {
                if (!ec && !result_.winner) start_tls();
            });
        }

        io_.run();
        return result_;
    }

private:
    bool start_udp() {
        result_.udp.started = Clock::now();
        udp_.reset(zlink_udp_client_create(target_.protocol, target_.client));
        if (!udp_ || zlink_udp_client_connect(udp_.get(), token_.data(), token_.size()) != 0) {
            close_udp();
            return false;
        }
        tick_udp();
        return true;
    }

    void tick_udp() {
        // A ready timer handler can still run after cancellation closes this path.
        if (!udp_ || deadline_reached()) return;
        if (zlink_udp_client_update(udp_.get(), zlink_udp::Now()) != 0) {
            udp_failed();
            return;
        }

        zlink_udp_event event{};
        while (udp_ && zlink_udp_client_poll(udp_.get(), &event, 1)) {
            switch (event.type) {
            case ZLINK_UDP_CONNECTED:
                transport_ready(Path::udp);
                break;
            case ZLINK_UDP_DISCONNECTED:
                if (!result_.winner &&
                    event.reason == yojimbo::YOJIMBO_CLIENT_DISCONNECT_REASON_CONNECTION_DENIED) {
                    finish(Outcome::udp_denied);
                } else {
                    udp_failed();
                }
                break;
            case ZLINK_UDP_MESSAGE:
                if (result_.winner == Path::udp && event.channel == 0) {
                    finish_auth(event.len == 1 ? event.data[0] : invalid_receipt);
                }
                break;
            }
            zlink_udp_event_release(&event);
        }

        if (udp_) {
            udp_tick_.expires_after(2ms);
            udp_tick_.async_wait([this](Error ec) {
                if (!ec) tick_udp();
            });
        }
    }

    void start_tls() {
        if (deadline_reached()) return;
        result_.tls.started = Clock::now();
        tls_.emplace(io_, tls_context_);
        tls_->set_verify_mode(ssl::verify_peer);
        tls_->set_verify_callback(ssl::host_name_verification(target_.fallback_endpoint.address().to_string()));
        tls_->next_layer().async_connect(target_.fallback_endpoint, [this](Error ec) {
            if (result_.winner || deadline_reached()) return;
            if (ec) {
                tls_failed();
                return;
            }
            tls_->async_handshake(ssl::stream_base::client, [this](Error error) {
                if (result_.winner) return;
                if (error) tls_failed();
                else transport_ready(Path::tls);
            });
        });
    }

    void transport_ready(Path path) {
        if (result_.winner || deadline_reached()) return;
        const auto now = Clock::now();
        result_.winner = path;
        fallback_timer_.cancel();
        if (path == Path::udp) {
            result_.udp.connected = now;
            close_tls();
        } else {
            result_.tls.connected = now;
            close_udp();
        }

        if (deadline_reached()) return;
        result_.auth_started = Clock::now();
        if (path == Path::udp) {
            if (zlink_udp_client_send(udp_.get(), 0, token_.data(), token_.size()) != 0)
                finish(Outcome::transport_error);
        } else {
            start_tls_auth();
        }
    }

    void start_tls_auth() {
        asio::async_write(*tls_, asio::buffer(token_), [this](Error ec, size_t) {
            if (deadline_reached()) return;
            if (ec) {
                finish(Outcome::transport_error);
                return;
            }
            asio::async_read(*tls_, asio::buffer(&receipt_, 1), [this](Error error, size_t) {
                if (error) finish(Outcome::transport_error);
                else finish_auth(receipt_);
            });
        });
    }

    void finish_auth(uint8_t receipt) {
        switch (receipt) {
        case 1: finish(Outcome::connected); break;
        case 0: finish(Outcome::auth_denied); break;
        default: finish(Outcome::transport_error); break;
        }
    }

    void udp_failed() {
        close_udp();
        if (result_.winner || result_.tls.closed) finish(Outcome::transport_error);
    }

    void tls_failed() {
        close_tls();
        if (!udp_) finish(Outcome::transport_error);
    }

    bool deadline_reached() {
        if (Clock::now() < result_.deadline) return false;
        finish(Outcome::timeout);
        return true;
    }

    void finish(Outcome outcome) {
        result_.finished = Clock::now();
        result_.outcome = result_.finished >= result_.deadline ? Outcome::timeout : outcome;
        close_udp();
        close_tls();
        io_.stop();
    }

    void close_udp() {
        if (!result_.udp.started || result_.udp.closed) return;
        udp_tick_.cancel();
        udp_.reset();
        result_.udp.closed = Clock::now();
    }

    void close_tls() {
        if (!result_.tls.started || result_.tls.closed) return;
        Error ignored;
        tls_->next_layer().close(ignored);
        result_.tls.closed = Clock::now();
    }

    static constexpr uint8_t invalid_receipt = 2;
    const Target &target_;
    const Token &token_;
    ssl::context &tls_context_;
    const Config &config_;
    Result result_;
    asio::io_context io_;
    asio::steady_timer deadline_timer_{io_}, fallback_timer_{io_}, udp_tick_{io_};
    std::unique_ptr<zlink_udp_client, decltype(&zlink_udp_client_destroy)> udp_{nullptr, zlink_udp_client_destroy};
    std::optional<ssl::stream<tcp::socket>> tls_;
    uint8_t receipt_ = invalid_receipt;
};
} // namespace

Coordinator::Coordinator(ssl::context &context, Config config)
    : tls_context_(context), config_(config) {
    if (config_.fallback_delay < 0ms || config_.connect_timeout <= 0ms || config_.memory_ttl < 0ms)
        throw std::invalid_argument("invalid fallback timing");
}

Result Coordinator::connect(const Target &target, const std::function<Token()> &issue_token) {
    if (target.fallback_scheme != "tls") {
        Result result;
        result.outcome = Outcome::invalid_endpoint;
        result.started = result.deadline = result.finished = Clock::now();
        return result;
    }

    const auto token = issue_token();
    auto remembered = udp_failure_until_.find(target.network);
    if (remembered != udp_failure_until_.end() && remembered->second <= Clock::now()) {
        udp_failure_until_.erase(remembered);
        remembered = udp_failure_until_.end();
    }

    auto result = Attempt(target, token, tls_context_, config_).run(remembered != udp_failure_until_.end());
    if (result.outcome == Outcome::connected && result.winner == Path::tls && result.udp.started) {
        udp_failure_until_.insert_or_assign(target.network, result.finished + config_.memory_ttl);
        result.memory_updated = true;
    }
    return result;
}
} // namespace zlink_udp::fallback
