/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include "runtime/transport/quic_connection.hpp"

#include <boost/asio/dispatch.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <zlink_quic_client.h>

#include <algorithm>
#include <chrono>
#include <map>
#include <tuple>

namespace zlink::stream_connector::detail
{

class udp_fallback_t final : public std::enable_shared_from_this<udp_fallback_t>
{
  public:
    using time_point = std::chrono::steady_clock::time_point;
    using now_t = std::function<time_point ()>;
    using connection_t = std::unique_ptr<stream_connection_t>;
    using completion_t = std::function<void (boost::system::error_code, connection_t)>;
    using dial_t = std::function<void (std::shared_ptr<transport_connect_control_t>, completion_t)>;
    using log_t =
      std::function<void (const std::string &, const std::string &, std::chrono::milliseconds)>;

    struct candidate_t
    {
        std::string endpoint;
        dial_t dial;
    };

    struct key_t
    {
        std::string host;
        std::uint16_t port;
        std::string endpoint;

        bool operator< (const key_t &other) const
        {
            return std::tie (host, port, endpoint)
                   < std::tie (other.host, other.port, other.endpoint);
        }
    };

    static constexpr auto head_start = std::chrono::milliseconds (1500);
    static constexpr auto initial_backoff = std::chrono::minutes (5);
    static constexpr auto maximum_backoff = std::chrono::hours (24);
    static constexpr int backoff_factor = 2;

    class memory_t
    {
      public:
        explicit memory_t (now_t now = std::chrono::steady_clock::now) : _now (std::move (now)) {}

        bool should_skip (const key_t &key)
        {
            std::lock_guard lock (_mutex);
            const auto entry = _entries.find (key);
            return entry != _entries.end () && _now () < entry->second.until;
        }

        void record (const key_t &key)
        {
            std::lock_guard lock (_mutex);
            auto &entry = _entries[key];
            entry.backoff =
              entry.backoff == std::chrono::minutes::zero ()
                ? initial_backoff
                : std::min (entry.backoff * backoff_factor,
                            std::chrono::duration_cast<std::chrono::minutes> (maximum_backoff));
            entry.until = _now () + entry.backoff;
        }

        void clear (const key_t &key)
        {
            std::lock_guard lock (_mutex);
            _entries.erase (key);
        }

      private:
        struct entry_t
        {
            time_point until{};
            std::chrono::minutes backoff{};
        };

        now_t _now;
        std::mutex _mutex;
        std::map<key_t, entry_t> _entries;
    };

    // Whether a UDP attempt that ended before CONNECTED leaves the connection to TLS or WSS.
    // Only the listed reasons end the whole attempt; a reason this version does not know does not.
    static bool permits_fallback (int reason) noexcept
    {
        switch (reason) {
            case ZLINK_QUIC_CERT_VERIFY_FAILED:
            case ZLINK_QUIC_ALPN_MISMATCH:
            case ZLINK_QUIC_NO_DATAGRAM:
            case ZLINK_QUIC_REFUSED:
            case ZLINK_QUIC_CLOSED_BY_APP: // This connector cancelled the attempt.
                return false;
            default:
                return true;
        }
    }

    static void start (boost::asio::io_context &io,
                       quic_endpoint_t endpoint,
                       dial_t udp,
                       std::vector<candidate_t> candidates,
                       const std::shared_ptr<transport_connect_control_t> &control,
                       completion_t completion,
                       log_t log,
                       std::shared_ptr<memory_t> memory = process_memory (),
                       std::chrono::milliseconds delay = head_start)
    {
        if (candidates.empty ()) {
            udp (control, std::move (completion));
            return;
        }
        auto self = std::shared_ptr<udp_fallback_t> (
          new udp_fallback_t (io, std::move (endpoint), std::move (candidates),
                              std::move (completion), std::move (log), std::move (memory)));
        control->set_cancel_handler ([weak = self->weak_from_this ()] {
            if (auto attempt = weak.lock ()) {
                boost::asio::dispatch (attempt->_strand, [attempt] {
                    attempt->finish (boost::asio::error::operation_aborted, {}, nullptr);
                });
            }
        });
        boost::asio::dispatch (self->_strand, [self, control, udp = std::move (udp), delay] {
            if (control->cancelled ()) {
                self->finish (boost::asio::error::operation_aborted, {}, nullptr);
                return;
            }
            self->_started = std::chrono::steady_clock::now ();
            auto remembered = self->_candidates;
            remembered.erase (std::remove_if (remembered.begin (), remembered.end (),
                                              [&self] (const candidate_t &candidate) {
                                                  return !self->_memory->should_skip (
                                                    self->key (candidate));
                                              }),
                              remembered.end ());
            if (!remembered.empty ()) {
                self->_candidates = std::move (remembered);
                self->_skipped = true;
                self->start_secure ("remembered UDP failure");
                return;
            }
            self->_timer.expires_after (delay);
            self->_timer.async_wait ([self] (boost::system::error_code error) {
                if (!error && self->_completion && self->_secure_controls.empty ())
                    self->start_secure ("UDP head start elapsed");
            });
            self->launch (udp, self->_udp_control, nullptr);
        });
    }

  private:
    udp_fallback_t (boost::asio::io_context &io,
                    quic_endpoint_t endpoint,
                    std::vector<candidate_t> candidates,
                    completion_t completion,
                    log_t log,
                    std::shared_ptr<memory_t> memory) :
        _strand (boost::asio::make_strand (io)),
        _timer (_strand),
        _endpoint (std::move (endpoint)),
        _candidates (std::move (candidates)),
        _completion (std::move (completion)),
        _log (std::move (log)),
        _memory (std::move (memory))
    {
    }

    static std::shared_ptr<memory_t> process_memory ()
    {
        static const auto memory = std::make_shared<memory_t> ();
        return memory;
    }

    key_t key (const candidate_t &candidate) const
    {
        auto host = _endpoint.host;
        for (auto &character : host) {
            if (character >= 'A' && character <= 'Z')
                character = static_cast<char> (character - 'A' + 'a');
        }
        return {std::move (host), _endpoint.port, candidate.endpoint};
    }

    void start_secure (std::string reason)
    {
        _fallback_reason = std::move (reason);
        _secure_pending = _candidates.size ();
        _secure_controls.resize (_secure_pending);
        for (std::size_t i = 0; i < _candidates.size (); ++i)
            launch (_candidates[i].dial, _secure_controls[i], &_candidates[i]);
    }

    void launch (const dial_t &dial,
                 std::shared_ptr<transport_connect_control_t> &control,
                 const candidate_t *candidate)
    {
        control = std::make_shared<transport_connect_control_t> ();
        auto complete = [self = shared_from_this (), candidate] (boost::system::error_code error,
                                                                 connection_t connection) {
            // Enqueue even synchronous completions so all secure dials start before selection.
            boost::asio::post (self->_strand, [self, candidate, error,
                                               connection = std::move (connection)] () mutable {
                self->dial_complete (candidate, error, std::move (connection));
            });
        };
        try {
            dial (control, complete);
        }
        catch (const boost::system::system_error &failure) {
            complete (failure.code (), {});
        }
    }

    void dial_complete (const candidate_t *candidate,
                        boost::system::error_code error,
                        connection_t connection)
    {
        if (!_completion) {
            if (connection) {
                auto loser = std::shared_ptr<stream_connection_t> (std::move (connection));
                loser->shutdown_and_close_async ([loser] (boost::system::error_code) {});
            }
            return;
        }

        if (!error && connection) {
            if (candidate) {
                if (!_skipped) {
                    connection->fallback_authenticated = [memory = _memory,
                                                          record_key = key (*candidate)] {
                        memory->record (record_key);
                    };
                }
                if (_log)
                    _log (candidate->endpoint, _fallback_reason,
                          std::chrono::duration_cast<std::chrono::milliseconds> (
                            std::chrono::steady_clock::now () - _started));
            } else {
                for (const auto &configured : _candidates)
                    _memory->clear (key (configured));
            }
            finish ({}, std::move (connection), candidate);
            return;
        }

        if (candidate) {
            _secure_error = error;
            if (--_secure_pending == 0 && (_udp_failed || _skipped))
                finish (error, {}, nullptr);
            return;
        }

        const auto reason = quic_disconnect_reason (error);
        if (!reason || !permits_fallback (*reason)) {
            finish (error, {}, nullptr);
            return;
        }

        _udp_failed = true;
        if (_secure_error && _secure_pending == 0)
            finish (*_secure_error, {}, nullptr);
        else if (_secure_controls.empty ())
            start_secure (error.message ());
        else
            _fallback_reason = error.message ();
    }

    void
    finish (boost::system::error_code error, connection_t connection, const candidate_t *winner)
    {
        auto completion = std::exchange (_completion, {});
        if (!completion)
            return;
        _timer.cancel ();
        if (_udp_control && (winner || !connection))
            _udp_control->cancel ();
        for (std::size_t i = 0; i < _secure_controls.size (); ++i) {
            if (winner != &_candidates[i])
                _secure_controls[i]->cancel ();
        }
        completion (error, std::move (connection));
    }

    boost::asio::strand<boost::asio::io_context::executor_type> _strand;
    boost::asio::steady_timer _timer;
    quic_endpoint_t _endpoint;
    std::vector<candidate_t> _candidates;
    completion_t _completion;
    log_t _log;
    std::shared_ptr<memory_t> _memory;
    time_point _started{};
    std::shared_ptr<transport_connect_control_t> _udp_control;
    std::vector<std::shared_ptr<transport_connect_control_t>> _secure_controls;
    std::size_t _secure_pending = 0;
    std::optional<boost::system::error_code> _secure_error;
    std::string _fallback_reason;
    bool _udp_failed = false;
    bool _skipped = false;
};

} // namespace zlink::stream_connector::detail
