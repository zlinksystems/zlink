/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/stream_connector/contracts/zlink_stream_connector_factory.hpp>

#include "runtime/connector_runtime.hpp"
#include "runtime/protocol/framing/frame_codec.hpp"
#include "runtime/protocol/header_codec.hpp"
#include "runtime/udp_fallback.hpp"

#include <future>
#include <iostream>
#include <span>
#include <stdexcept>
#include <string_view>

namespace
{
namespace sc = zlink::stream_connector;
using namespace std::chrono_literals;

void require (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}

void check_public_options ()
{
    for (bool tls : {true, false}) {
        for (const char *address :
             {"relative", tls ? "wss://localhost:443/" : "tls://localhost:443",
              tls ? "tls://localhost:abc" : "wss://localhost:abc/echo"}) {
            sc::connector_options_t options;
            options.endpoint = "udp://127.0.0.1:1";
            options.ca_certificate_path = "fixture.pem";
            options.connect_timeout = 100ms;
            options.reconnect.enabled = false;
            (tls ? options.fallback_tls_endpoint : options.fallback_wss_endpoint) = address;

            auto connector = sc::connector_factory_t::create (std::move (options));
            auto result = connector.connect ();
            require (!result && result.error_code () == sc::error_code_t::configuration_error
                       && result.error ()->message.find (tls ? "fallback_tls_endpoint"
                                                             : "fallback_wss_endpoint")
                            != std::string::npos,
                     "UDP connect did not reject the invalid secure fallback setting");
        }
    }
}

namespace detail = sc::detail;
using fallback = detail::udp_fallback_t;
using error_code = boost::system::error_code;

class connection_t final : public detail::stream_connection_t
{
  public:
    explicit connection_t (int &closed, bool fail = false) : _closed (closed), _fail (fail) {}

    void async_read_packet (std::size_t, packet_read_completion_t) override {}
    void async_write (std::vector<std::uint8_t>,
                      std::function<void (error_code)> completion) override
    {
        completion ({});
    }
    error_code shutdown_and_close () override
    {
        ++_closed;
        return _fail ? error_code (boost::asio::error::fault) : error_code{};
    }

  private:
    int &_closed;
    bool _fail;
};

// Keep scripted completions outside the transport so a pending read cannot own itself.
struct wire_t
{
    struct write_t
    {
        std::vector<std::uint8_t> frame;
        std::function<void (error_code)> complete;
    };

    std::mutex mutex;
    std::condition_variable changed;
    std::deque<write_t> writes;
    detail::stream_connection_t::packet_read_completion_t read;

    detail::stream_header_t next_write (bool hold = false)
    {
        std::unique_lock lock (mutex);
        require (changed.wait_for (lock, 5s, [this] { return !writes.empty (); }),
                 "connector did not write a frame");
        const auto &frame = writes.front ().frame;
        constexpr auto prefix_size = detail::frame_codec_t::prefix_size;
        require (frame.size () >= prefix_size, "missing outbound frame prefix");
        const auto header_size = (std::size_t (frame[0]) << 8) | frame[1];
        require (header_size <= frame.size () - prefix_size, "invalid outbound frame length");
        const auto header_start = frame.begin () + prefix_size;
        auto header = detail::header_codec_t{}.decode ({header_start, header_start + header_size});
        require (static_cast<bool> (header), "invalid outbound frame header");
        lock.unlock ();
        if (!hold)
            release_write ();
        return std::move (header.value ());
    }

    void release_write ()
    {
        std::unique_lock lock (mutex);
        auto complete = std::move (writes.front ().complete);
        writes.pop_front ();
        lock.unlock ();
        complete ({});
    }

    void reply (std::uint64_t seq,
                sc::message_kind_t kind = sc::message_kind_t::response,
                std::string_view payload = {},
                sc::metadata_t metadata = {})
    {
        const detail::stream_header_t header{kind,
                                             kind == sc::message_kind_t::error ? sc::codec_t::json
                                                                               : sc::codec_t::raw,
                                             sc::header_flags_t::none,
                                             seq,
                                             {},
                                             std::move (metadata)};
        auto encoded = detail::header_codec_t{}.encode (header);
        require (static_cast<bool> (encoded), "could not encode scripted Reply header");
        auto frame =
          detail::frame_codec_t::encode (encoded.value (), {payload.begin (), payload.end ()});
        require (static_cast<bool> (frame), "could not encode scripted Reply");
        std::unique_lock lock (mutex);
        require (changed.wait_for (lock, 5s, [this] { return static_cast<bool> (read); }),
                 "connector did not start a read");
        auto complete = std::exchange (read, {});
        lock.unlock ();
        complete ({}, std::move (frame.value ()), {});
    }
};

class request_connection_t final : public detail::stream_connection_t
{
  public:
    explicit request_connection_t (const std::shared_ptr<wire_t> &wire) : _wire (wire) {}

    void async_read_packet (std::size_t, packet_read_completion_t complete) override
    {
        if (auto wire = _wire.lock ()) {
            std::lock_guard lock (wire->mutex);
            wire->read = std::move (complete);
            wire->changed.notify_one ();
        }
    }

    void async_write (std::vector<std::uint8_t> frame,
                      std::function<void (error_code)> complete) override
    {
        if (auto wire = _wire.lock ()) {
            std::lock_guard lock (wire->mutex);
            wire->writes.push_back ({std::move (frame), std::move (complete)});
            wire->changed.notify_one ();
        }
    }

    error_code shutdown_and_close () override { return {}; }

  private:
    std::weak_ptr<wire_t> _wire;
};

using request_result_t = sc::result_t<detail::request_reply_t>;

struct requests_t
{
    std::shared_ptr<wire_t> wire = std::make_shared<wire_t> ();
    std::shared_ptr<detail::connector_state_t> state =
      std::make_shared<detail::connector_state_t> (sc::connector_options_t{});

    std::future<request_result_t> submit (std::string name)
    {
        auto result = std::make_shared<std::promise<request_result_t>> ();
        detail::submit_request_async (
          state, sc::packet_t{std::move (name)}, 10s,
          [result] (auto reply) { result->set_value (std::move (reply)); }, true);
        return result->get_future ();
    }

    std::uint64_t next_request (std::string_view name)
    {
        const auto header = wire->next_write ();
        require (header.kind == sc::message_kind_t::request && header.name == name
                   && header.request_seq.has_value (),
                 "unexpected Request on the wire");
        return *header.request_seq;
    }
};

request_result_t receive (std::future<request_result_t> &pending)
{
    require (pending.wait_for (5s) == std::future_status::ready, "Request did not complete");
    return pending.get ();
}

struct fixture_t
{
    boost::asio::io_context io;
    fallback::completion_t udp;
    fallback::completion_t secure;
    fallback::connection_t selected;
    error_code failure;
    int udp_starts = 0;
    int secure_starts = 0;
    int udp_closed = 0;
    int secure_closed = 0;
    int completed = 0;

    void drain ()
    {
        io.restart ();
        io.poll ();
    }

    void
    start (std::shared_ptr<fallback::memory_t> memory = std::make_shared<fallback::memory_t> (),
           std::chrono::milliseconds delay = fallback::head_start,
           detail::quic_endpoint_t endpoint = {"localhost", 8080},
           std::string secure_endpoint = "tls://localhost:8081")
    {
        fallback::start (
          io, std::move (endpoint),
          [this] (auto, auto ready) {
              ++udp_starts;
              udp = std::move (ready);
          },
          {{std::move (secure_endpoint),
            [this] (auto, auto ready) {
                ++secure_starts;
                secure = std::move (ready);
            }}},
          std::make_shared<detail::transport_connect_control_t> (),
          [this] (auto error, auto winner) {
              ++completed;
              failure = error;
              selected = std::move (winner);
          },
          {}, std::move (memory), delay);
        drain ();
        if (delay == 0ms && secure_starts == 0) {
            io.restart ();
            io.run_one ();
            drain ();
        }
    }

    void fail_udp (error_code error)
    {
        std::exchange (udp, {}) (error, {});
        drain ();
    }

    void fail_udp (int reason) { fail_udp (detail::quic_disconnect_error (reason)); }

    void fail_secure (error_code error)
    {
        std::exchange (secure, {}) (error, {});
        drain ();
    }

    void finish_udp (bool fail_close = false)
    {
        std::exchange (udp, {}) ({}, std::make_unique<connection_t> (udp_closed, fail_close));
        drain ();
    }

    void finish_secure ()
    {
        std::exchange (secure, {}) ({}, std::make_unique<connection_t> (secure_closed));
        drain ();
    }

    void finish_secure (requests_t &requests)
    {
        std::exchange (secure, {}) ({}, std::make_unique<request_connection_t> (requests.wire));
        drain ();
        require (static_cast<bool> (selected), "secure connection was not selected");
        requests.state->state = sc::connection_state_t::connected;
        requests.state->connection = std::move (selected);
    }
};

constexpr int forbidden[] = {ZLINK_QUIC_CERT_VERIFY_FAILED, ZLINK_QUIC_ALPN_MISMATCH,
                             ZLINK_QUIC_REFUSED, ZLINK_QUIC_NO_DATAGRAM, ZLINK_QUIC_CLOSED_BY_APP};
// 42 stands for a reason that this connector does not know.
constexpr int allowed[] = {ZLINK_QUIC_TIMEOUT,        ZLINK_QUIC_NETWORK_ERROR,
                           ZLINK_QUIC_CLOSED_BY_PEER, ZLINK_QUIC_IDLE_TIMEOUT,
                           ZLINK_QUIC_PROTOCOL_ERROR, 42};

void check_forbidden ()
{
    const auto check = [] (error_code error) {
        fixture_t before;
        before.start (std::make_shared<fallback::memory_t> (), 1h);
        before.fail_udp (error);
        require (before.secure_starts == 0 && before.completed == 1 && before.failure == error
                   && !before.selected,
                 "forbidden UDP failure dialed secure or did not fail");

        fixture_t during;
        during.start (std::make_shared<fallback::memory_t> (), 0ms);
        require (during.secure_starts == 1, "secure dial did not start");
        during.fail_udp (error);
        require (during.completed == 1 && during.failure == error && !during.selected,
                 "forbidden error before selection did not fail the attempt");
        during.finish_secure ();
        require (during.secure_closed == 1 && during.completed == 1,
                 "late secure connection remained open");
    };
    for (const auto reason : forbidden)
        check (detail::quic_disconnect_error (reason));

    const error_code other = boost::asio::error::timed_out;
    require (!detail::quic_disconnect_reason (other), "expected a non-QUIC error category");
    check (other);
}

void check_immediate ()
{
    for (const auto reason : allowed) {
        fixture_t attempt;
        attempt.start (std::make_shared<fallback::memory_t> (), 1h);
        require (attempt.secure_starts == 0, "secure started before failure");
        attempt.fail_udp (reason);
        require (attempt.secure_starts == 1, "allowed error did not start secure immediately");
        attempt.finish_secure ();
        require (attempt.completed == 1 && attempt.selected, "secure did not succeed");
        require (static_cast<bool> (attempt.selected->fallback_authenticated),
                 "allowed error was left out of the failure memory");

        fixture_t during;
        during.start (std::make_shared<fallback::memory_t> (), 0ms);
        during.fail_udp (reason);
        require (during.completed == 0 && during.secure_starts == 1,
                 "allowed error ended or restarted the secure dial that was already running");
        during.finish_secure ();
        require (during.completed == 1 && during.selected && !during.failure
                   && during.secure_closed == 0,
                 "secure did not succeed after an allowed error");

        fixture_t both;
        both.start (std::make_shared<fallback::memory_t> (), 0ms);
        both.fail_udp (reason);
        both.fail_secure (boost::asio::error::connection_refused);
        require (both.completed == 1 && !both.selected
                   && both.failure == boost::asio::error::connection_refused,
                 "the last secure failure did not end the attempt");
    }
}

void check_secure_race ()
{
    for (const bool tls_wins : {true, false}) {
        fixture_t attempt;
        fallback::completion_t tls;
        fallback::completion_t wss;
        int tls_closed = 0;
        int wss_closed = 0;
        std::string selected_endpoint;
        fallback::start (
          attempt.io, {"localhost", 8080},
          [&attempt] (auto, auto ready) { attempt.udp = std::move (ready); },
          {{"tls://localhost:8081", [&tls] (auto, auto ready) { tls = std::move (ready); }},
           {"wss://localhost:8082/echo", [&wss] (auto, auto ready) { wss = std::move (ready); }}},
          std::make_shared<detail::transport_connect_control_t> (),
          [&attempt] (auto error, auto selected) {
              ++attempt.completed;
              attempt.failure = error;
              attempt.selected = std::move (selected);
          },
          [&selected_endpoint] (const auto &endpoint, const auto &, auto) {
              selected_endpoint = endpoint;
          },
          std::make_shared<fallback::memory_t> (), 1h);
        attempt.drain ();
        require (!tls && !wss, "secure paths started before UDP failed");
        attempt.fail_udp (ZLINK_QUIC_NETWORK_ERROR);
        require (tls && wss, "both secure paths must start before either completes");

        auto &winner_closed = tls_wins ? tls_closed : wss_closed;
        auto &loser_closed = tls_wins ? wss_closed : tls_closed;
        std::exchange (tls_wins ? tls : wss, {}) ({},
                                                  std::make_unique<connection_t> (winner_closed));
        attempt.drain ();
        require (attempt.selected && !attempt.failure && attempt.completed == 1
                   && selected_endpoint
                        == (tls_wins ? "tls://localhost:8081" : "wss://localhost:8082/echo"),
                 "the first secure path did not win");

        std::exchange (tls_wins ? wss : tls,
                       {}) ({}, std::make_unique<connection_t> (loser_closed, true));
        attempt.drain ();
        require (loser_closed == 1 && winner_closed == 0 && attempt.completed == 1,
                 "the late secure loser did not close independently of the winner");
    }
}

void check_late ()
{
    for (const std::span<const int> reasons :
         {std::span<const int> (forbidden), std::span<const int> (allowed)}) {
        for (const auto reason : reasons) {
            fixture_t attempt;
            attempt.start (std::make_shared<fallback::memory_t> (), 0ms);
            attempt.finish_secure ();
            auto *winner = attempt.selected.get ();
            require (winner != nullptr, "secure did not win while UDP was pending");
            attempt.fail_udp (reason);
            require (attempt.selected.get () == winner && attempt.completed == 1
                       && attempt.secure_closed == 0 && !attempt.failure,
                     "late UDP failure replaced winner");
        }
    }
}

void check_close_failure ()
{
    fixture_t attempt;
    attempt.start (std::make_shared<fallback::memory_t> (), 0ms);
    attempt.finish_secure ();
    auto *winner = attempt.selected.get ();
    attempt.finish_udp (true);
    require (winner && attempt.completed == 1 && attempt.selected.get () == winner
               && attempt.udp_closed == 1 && attempt.secure_closed == 0,
             "UDP loser close failure affected secure winner");
    bool written = false;
    winner->async_write ({}, [&written] (auto error) { written = !error; });
    require (written, "secure winner could not write");
}

void authenticate (fixture_t &attempt)
{
    requests_t requests;
    attempt.finish_secure (requests);
    auto pending = requests.submit ("authenticate");
    requests.wire->reply (requests.next_request ("authenticate"));
    require (static_cast<bool> (receive (pending)), "authentication did not succeed");
}

void check_memory ()
{
    auto now = fallback::time_point{};
    auto memory = std::make_shared<fallback::memory_t> ([&now] { return now; });
    const fallback::key_t key{"localhost", 8080, "tls://localhost:8081"};
    auto backoff = fallback::initial_backoff;
    constexpr auto maximum_backoff =
      std::chrono::duration_cast<std::chrono::minutes> (fallback::maximum_backoff);
    bool at_maximum = false;
    for (;;) {
        fixture_t failing;
        failing.start (memory);
        require (failing.udp_starts == 1, "UDP skipped at expiration");
        failing.fail_udp (ZLINK_QUIC_NETWORK_ERROR);
        authenticate (failing);

        now += backoff - fallback::time_point::duration (1);
        fixture_t skip;
        skip.start (memory);
        require (skip.udp_starts == 0 && skip.secure_starts == 1, "remembered key retried UDP");
        skip.finish_secure ();
        require (!skip.selected->fallback_authenticated,
                 "skipped UDP could record another failure");

        fixture_t other_host;
        other_host.start (memory, fallback::head_start, {"other", 8080});
        require (other_host.udp_starts == 1, "different UDP host skipped");
        other_host.finish_udp ();
        fixture_t other_port;
        other_port.start (memory, fallback::head_start, {"localhost", 8082});
        require (other_port.udp_starts == 1, "different UDP port skipped");
        other_port.finish_udp ();
        fixture_t other_secure;
        other_secure.start (memory, fallback::head_start, {"localhost", 8080},
                            "wss://localhost:8081");
        require (other_secure.udp_starts == 1, "different secure endpoint skipped");
        other_secure.finish_udp ();

        now += fallback::time_point::duration (1);
        require (!memory->should_skip (key), "wrong failure memory lifetime");
        if (at_maximum)
            break;
        at_maximum = backoff == maximum_backoff;
        backoff = std::min (backoff * 2, maximum_backoff);
    }
    fixture_t recovered;
    recovered.start (memory);
    require (recovered.udp_starts == 1, "expired key did not retry UDP");
    recovered.finish_udp ();

    fixture_t failing;
    failing.start (memory);
    failing.fail_udp (ZLINK_QUIC_TIMEOUT);
    authenticate (failing);
    now += fallback::initial_backoff - fallback::time_point::duration (1);
    require (memory->should_skip (key), "new failure after UDP recovery was not remembered");
    now += fallback::time_point::duration (1);
    require (!memory->should_skip (key), "UDP success did not reset the failure count");
}

void check_authentication ()
{
    const fallback::key_t key{"localhost", 8080, "tls://localhost:8081"};
    for (const bool accepted : {true, false}) {
        auto now = fallback::time_point{};
        auto memory = std::make_shared<fallback::memory_t> ([&now] { return now; });
        fixture_t attempt;
        attempt.start (memory);
        attempt.fail_udp (ZLINK_QUIC_TIMEOUT);
        requests_t requests;
        attempt.finish_secure (requests);

        auto pending = requests.submit ("authenticate");
        const auto seq = requests.next_request ("authenticate");
        require (!memory->should_skip (key), "recorded before authentication Reply");
        if (accepted)
            requests.wire->reply (seq);
        else
            requests.wire->reply (seq, sc::message_kind_t::error,
                                  R"({"code":"denied","message":"authentication failed"})");
        auto result = receive (pending);
        require (accepted ? static_cast<bool> (result)
                          : !result && result.error ()->code == sc::error_code_t::remote_error,
                 "authentication returned the wrong result");

        auto later = requests.submit ("later");
        requests.wire->reply (requests.next_request ("later"));
        require (static_cast<bool> (receive (later)), "later Request failed");
        require (memory->should_skip (key) == accepted, "record did not match first Reply");
        now += fallback::initial_backoff;
        require (!memory->should_skip (key), "recorded more than once");
    }

    {
        auto memory = std::make_shared<fallback::memory_t> ();
        fixture_t attempt;
        attempt.start (memory);
        attempt.fail_udp (ZLINK_QUIC_TIMEOUT);
        requests_t requests;
        attempt.finish_secure (requests);
        detail::submit_send_async (requests.state, sc::packet_t{"hold-write"}, {});
        require (requests.wire->next_write (true).name == "hold-write",
                 "Send did not hold the writer");
        std::function<void ()> cancel;
        auto delivered = std::make_shared<std::atomic_bool> (false);
        detail::submit_request_async (
          requests.state, sc::packet_t{"cancelled"}, 10s,
          [delivered] (auto) { delivered->store (true); }, true, {}, {}, &cancel);
        require (static_cast<bool> (cancel), "queued Request had no cancellation operation");
        cancel ();
        require (!memory->should_skip (key), "cancellation recorded a failure");
        auto pending = requests.submit ("authenticate");
        requests.wire->release_write ();
        const auto seq = requests.next_request ("authenticate");
        requests.wire->reply (seq);
        require (static_cast<bool> (receive (pending)), "first written Request failed");
        require (memory->should_skip (key), "cancelled Request took the right to record");
        require (!delivered->load (), "cancelled Request delivered a completion");
    }

    {
        auto memory = std::make_shared<fallback::memory_t> ();
        fixture_t attempt;
        attempt.start (memory);
        attempt.fail_udp (ZLINK_QUIC_TIMEOUT);
        requests_t requests;
        attempt.finish_secure (requests);
        auto pending = requests.submit ("authenticate");
        const auto first = requests.next_request ("authenticate");
        requests.wire->reply (first, sc::message_kind_t::error,
                              R"({"code":"unavailable","message":"retry"})",
                              sc::metadata_t{}.with ("$zlink.admission.retryAfterMs", "0"));
        const auto retry = requests.next_request ("authenticate");
        require (retry != first, "retry reused the authentication sequence");

        requests.wire->reply (first);
        require (pending.wait_for (0ms) != std::future_status::ready && !memory->should_skip (key),
                 "stale Reply completed authentication or recorded a failure");

        requests.wire->reply (retry);
        require (static_cast<bool> (receive (pending)), "matched retry Reply did not complete");
        require (!memory->should_skip (key),
                 "retry Reply recorded for a different authentication sequence");
    }
}
} // namespace

int main (int argc, char **argv)
{
    if (argc != 2)
        return 2;
    try {
        const std::string_view scenario (argv[1]);
        if (scenario == "public_options")
            check_public_options ();
        else if (scenario == "forbidden")
            check_forbidden ();
        else if (scenario == "immediate")
            check_immediate ();
        else if (scenario == "secure_race")
            check_secure_race ();
        else if (scenario == "late")
            check_late ();
        else if (scenario == "close_failure")
            check_close_failure ();
        else if (scenario == "memory")
            check_memory ();
        else if (scenario == "authentication")
            check_authentication ();
        else
            return 2;
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
}
