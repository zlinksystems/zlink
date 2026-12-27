/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/streams/session_liveness.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/disconnect_rid.hpp"
#include <zlink/Contracts/Errors/errors.hpp>
#include "runtime/dispatch/application_job_queue.hpp"
#include <zlink/framework/contracts/streams/stream.hpp>
#include <boost/asio.hpp>
#include <array>
#include <deque>
#include <iostream>
#include <thread>
using namespace std::chrono_literals;
using zlink::framework::runtime::session_liveness_t;
namespace
{
using session = session_liveness_t;
using point = session::clock_t::time_point;
using reason = zlink::framework::stream_close_reason_t;
using decision = session::decision_t;
using peer = std::shared_ptr<session>;

struct reader_fixture_t
{
    peer a = std::make_shared<session> (point ());
    peer b = std::make_shared<session> (point ());
    std::deque<peer> input;
    session::reader_t reader;
    zlink::framework::runtime::session_expiry_queue_t<session> expiry;
    std::size_t active = 2;
    int closes = 0;
    int visits = 0;

    decision notify (const peer &target, point now, std::optional<point> released = {})
    {
        const auto action =
          expiry.evaluate (target, *target, reader, now, [this] { return active; }, released);
        if (action == decision::heartbeat_timeout || action == decision::idle_timeout) {
            const auto why = action == decision::heartbeat_timeout ? reason::heartbeat_timeout
                                                                   : reason::idle_timeout;
            if (target->try_terminate (why))
                ++closes;
        }
        return action;
    }

    static constexpr auto budget =
      zlink::framework::runtime::dispatch_limits::receive_batch_messages;
    std::size_t
    receive (point start, std::size_t capacity = budget, std::chrono::milliseconds step = 0ms)
    {
        expiry.begin_turn ();
        std::size_t read = 0;
        auto now = start;
        auto cut = point::min ();
        const auto visit = [&] (auto weak, point due) {
            ++visits;
            if (auto target = weak.lock ())
                notify (target, now, due);
        };
        while (read < capacity) {
            if (input.empty ()) {
                cut = now;
                break;
            }
            expiry.advance (now, visit);
            input.front ()->record_inbound (now);
            input.pop_front ();
            ++read;
            if (expiry.record_frame (now))
                break;
            now += step;
        }
        expiry.finish_turn (cut, visit);
        expiry.advance (now, visit);
        return read;
    }

    void busy (point start, std::size_t frames = budget)
    {
        input.insert (input.end (), frames, b);
        receive (start, frames);
    }
};

bool check_reader_turns ()
{
    const auto due = point () + 5s;
    bool ok = true;
    const auto check = [&] (bool passed, const char *name) {
        std::cout << (passed ? "PASS " : "FAIL ") << name << '\n';
        ok &= passed;
    };
    {
        reader_fixture_t f;
        f.receive (due - 1ms);
        f.input.push_back (f.a);
        f.notify (f.a, due + 1ms);
        const bool open = !f.closes;
        f.receive (due + 2ms);
        check (open && !f.closes && f.a->last_inbound == due + 2ms && f.expiry.empty (),
               "reader notification after empty observation");
    }
    {
        reader_fixture_t f;
        f.receive (due - 1ms);
        f.b->record_inbound (due - 1ms);
        const std::array pending{f.b, f.a};
        auto now = due - 1ms;
        for (const auto &target : pending) {
            f.notify (target, now);
            if (target == f.b) {
                now = due;
                f.input.push_back (f.a);
                now += 1ms;
            }
        }
        const bool open = !f.closes;
        f.receive (due + 2ms);
        check (open && !f.closes && f.a->last_inbound == due + 2ms,
               "reader deadline during pending work");
    }
    {
        reader_fixture_t f;
        f.input.insert (f.input.end (), 64, f.b);
        f.input.push_back (f.a);
        const auto first = f.receive (due);
        f.notify (f.a, due);
        const bool open = !f.closes;
        const auto second = f.receive (due + 1ms);
        check (first == 64 && open && second == 1 && !f.closes && f.a->last_inbound == due + 1ms
                 && f.expiry.empty (),
               "reader pong across batches");
    }
    {
        reader_fixture_t f;
        f.active = 2;
        f.busy (due);
        f.notify (f.a, due);
        f.active = 8;
        f.notify (f.a, due);
        f.busy (due + 1ms, 1);
        f.busy (due + 2ms, 62);
        const bool open = !f.closes && !f.visits;
        f.input.insert (f.input.end (), 64, f.b);
        const auto last = f.receive (due + 3ms);
        const bool closed =
          last == 1 && f.closes == 1 && f.a->forced () == reason::heartbeat_timeout;
        f.busy (due + 3ms);
        f.notify (f.a, due + 3ms);
        check (open && closed && f.closes == 1 && f.visits == 1 && f.expiry.empty (),
               "reader complete frame limit");
    }
    {
        reader_fixture_t f;
        f.active = 4;
        f.a = std::make_shared<session> (
          point (), zlink::framework::detail::stream_liveness_options_t{.idle_timeout = 5s});
        f.busy (due);
        f.notify (f.a, due);
        const bool open = !f.closes;
        f.receive (due + 1ms);
        f.notify (f.a, due + 1ms);
        check (open && f.closes == 1 && f.a->forced () == reason::heartbeat_timeout
                 && f.expiry.empty (),
               "reader empty before frame limit");
        reader_fixture_t quiet;
        quiet.receive (due - 1ms);
        quiet.notify (quiet.a, due);
        const bool immediate = !quiet.closes && quiet.expiry.poll_timeout (true, due) == 0ms;
        if (immediate)
            quiet.receive (due);
        check (immediate && quiet.closes == 1 && quiet.a->forced () == reason::heartbeat_timeout
                 && quiet.expiry.poll_timeout (true, due) == -1ms,
               "reader probes quiet socket immediately");
        reader_fixture_t silent;
        silent.receive (due);
        silent.notify (silent.a, due);
        silent.notify (silent.a, due);
        check (silent.closes == 1 && silent.a->forced () == reason::heartbeat_timeout,
               "reader silent at first empty observation");
    }
    {
        reader_fixture_t f;
        f.reader.observe_permit (false);
        f.receive (due);
        const auto ping = f.notify (f.a, due + 250ms);
        f.reader.observe_permit (true, due + 500ms);
        f.receive (due + 1s);
        const auto next = f.notify (f.a, due + 1s);
        f.receive (due + 5499ms);
        f.notify (f.a, due + 5499ms);
        const bool open = !f.closes;
        f.receive (due + 5500ms);
        f.notify (f.a, due + 5500ms);
        check (ping == decision::send_heartbeat && next == decision::send_heartbeat && open
                 && f.closes == 1 && f.a->forced () == reason::heartbeat_timeout,
               "reader permit resume and ping phase");
    }
    {
        reader_fixture_t f;
        f.active = 2;
        f.busy (due - 1ms);
        f.notify (f.a, due);
        f.busy (due + 1ms);
        const bool open = !f.closes && !f.visits;
        f.busy (due + 2ms);
        check (open && f.closes == 1 && f.visits == 1,
               "reader excludes frames before the deadline");
    }
    {
        reader_fixture_t f;
        f.active = 4;
        f.busy (due);
        f.notify (f.a, due);
        f.active = 2;
        auto c = std::make_shared<session> (point () + 1ms);
        f.busy (due + 1ms);
        f.notify (c, due + 1ms);
        f.busy (due + 2ms);
        const bool earlier =
          !f.a->forced () && c->forced () == reason::heartbeat_timeout && f.visits == 1;
        f.input.push_back (f.a);
        f.receive (due + 3ms);
        check (earlier && !f.a->forced () && f.closes == 1 && f.visits == 2 && f.expiry.empty (),
               "reader earliest frame limit and refreshed deadline");
    }
    {
        reader_fixture_t f;
        f.input.insert (f.input.end (), 12, f.b);
        f.receive (due - 5ms, 12, 1ms);
        f.notify (f.a, due + 7ms);
        f.busy (due + 8ms);
        f.busy (due + 9ms, 56);
        const bool open = !f.closes && !f.visits;
        f.busy (due + 10ms, 1);
        check (open && f.closes == 1 && f.visits == 1, "reader deadline inside a batch");
    }
    {
        reader_fixture_t f;
        f.busy (due);
        f.notify (f.a, due);
        f.reader.observe_permit (false);
        const bool waiting = f.expiry.poll_timeout (false, due) == -1ms;
        f.reader.observe_permit (true, due + 1s);
        f.busy (due + 1s);
        check (waiting && !f.closes && f.visits == 1 && f.expiry.empty ()
                 && f.a->expiry_due (f.reader) == due + 6s,
               "reader discards a paused deadline");
    }
    {
        reader_fixture_t f;
        f.busy (due);
        f.notify (f.a, due);
        f.input.insert (f.input.end (), 63, f.b);
        f.input.push_back (f.a);
        f.receive (due + 1ms);
        check (!f.closes && f.visits == 1 && f.expiry.empty () && f.a->last_inbound == due + 1ms,
               "reader refresh on the final allowed frame");
    }
    {
        reader_fixture_t f;
        f.notify (f.a, point ());
        f.busy (due, 40);
        f.active = 4;
        f.busy (due + 1ms, 40);
        f.notify (f.a, due + 2ms);
        f.busy (due + 3ms, 47);
        const bool open = !f.closes;
        f.busy (due + 4ms, 1);
        check (open && f.closes == 1 && f.a->forced () == reason::heartbeat_timeout,
               "reader counts from the deadline across delayed notifications");
    }
    return ok;
}
}
int main (int, char **)
{
    if (!check_reader_turns ())
        return 1;
    int disconnect_attempts = 0;
    zlink::framework::runtime::disconnect_rid_if_present ([&] {
        ++disconnect_attempts;
        throw zlink::connect_error_t (zlink::connect_result_t::not_found);
    });
    zlink::framework::runtime::disconnect_rid_if_present ([&] { ++disconnect_attempts; });
    if (disconnect_attempts != 2) {
        std::cerr << "FAIL absent peer must not stop the next disconnect\n";
        return 1;
    }
    auto other_failure = zlink::connect_error_t (zlink::connect_result_t::busy);
    try {
        zlink::framework::runtime::disconnect_rid_if_present ([&] { throw other_failure; });
        std::cerr << "FAIL non-NOT_FOUND disconnect error must propagate\n";
        return 1;
    }
    catch (const zlink::connect_error_t &error) {
        if (error.result () != zlink::connect_result_t::busy)
            return 1;
    }

    using decision = session_liveness_t::decision_t;
    const auto established = session_liveness_t::clock_t::time_point{};
    session_liveness_t default_idle (established);
    for (int second = 1; second <= 35; ++second) {
        default_idle.record_inbound (established + second * 1s);
        if (default_idle.evaluate (established + second * 1s) != decision::send_heartbeat) {
            std::cerr << "FAIL: default idle must remain disabled beyond 30 seconds\n";
            return 1;
        }
    }
    zlink::framework::detail::stream_liveness_options_t settings;
    for (const auto pair :
         {std::pair{0ms, 5000ms}, std::pair{-1ms, 5000ms}, std::pair{1000ms, 0ms},
          std::pair{1000ms, -1ms}, std::pair{1000ms, 1000ms}, std::pair{1000ms, 999ms}}) {
        const auto message =
          pair.first.count () <= 0    ? "STREAM heartbeat interval must be positive."
          : pair.second.count () <= 0 ? "STREAM heartbeat timeout must be positive."
                                      : "STREAM heartbeat timeout must be greater than interval.";
        try {
            settings.set_heartbeat (pair.first, pair.second);
            return 1;
        }
        catch (const zlink::framework::framework_exception_t &error) {
            if (error.kind () != zlink::framework::framework_error_kind_t::protocol_error
                || std::string{error.what ()} != message)
                return 1;
        }
    }
    try {
        settings.set_idle_timeout (-1ms);
        return 1;
    }
    catch (const zlink::framework::framework_exception_t &error) {
        if (error.kind () != zlink::framework::framework_error_kind_t::protocol_error
            || std::string{error.what ()} != "STREAM idle timeout must not be negative.")
            return 1;
    }
    settings.set_heartbeat (2s, 6s);
    settings.set_idle_timeout (0ms);
    if (settings.heartbeat_interval != 2s || settings.heartbeat_timeout != 6s
        || settings.idle_timeout != 0ms)
        return 1;
    std::cout << "PASS settings reject invalid heartbeat/idle before host start\n";
    session_liveness_t silent (established);
    session_liveness_t configured (
      established, {.heartbeat_interval = 2s, .heartbeat_timeout = 6s, .idle_timeout = 3s});
    if (configured.evaluate (established + 1s) != decision::none
        || configured.evaluate (established + 2s) != decision::send_heartbeat)
        return 1;
    configured.record_inbound (established + 2999ms);
    if (configured.evaluate (established + 2999ms) == decision::idle_timeout
        || configured.evaluate (established + 3s) != decision::idle_timeout)
        return 1;
    session_liveness_t custom_heartbeat (established,
                                         {.heartbeat_interval = 2s, .heartbeat_timeout = 6s});
    if (custom_heartbeat.evaluate (established + 5999ms) == decision::heartbeat_timeout
        || custom_heartbeat.evaluate (established + 6s) != decision::heartbeat_timeout)
        return 1;
    session_liveness_t idle_due (
      established, {.heartbeat_interval = 2s, .heartbeat_timeout = 6s, .idle_timeout = 500ms});
    if (idle_due.next_due () != established + 500ms)
        return 1;
    session_liveness_t maximum_duration (
      established, {.heartbeat_interval = std::chrono::milliseconds::max () - 1ms,
                    .heartbeat_timeout = std::chrono::milliseconds::max ()});
    if (maximum_duration.next_due () != session_liveness_t::clock_t::time_point::max ()
        || maximum_duration.evaluate (established + 35s) != decision::none)
        return 1;
    silent.record_inbound (established - 1s);
    if (silent.evaluate (established + 4999ms) == decision::heartbeat_timeout)
        return 1;
    if (silent.evaluate (established + 5s) != decision::heartbeat_timeout) {
        std::cerr << "FAIL a: first inbound absent at 5s must heartbeat_timeout\n";
        return 1;
    }
    std::cout << "PASS a: first inbound absent heartbeat_timeout\n";
    for (const bool application_data : {false, true}) {
        session_liveness_t active (established);
        for (int cycle = 1; cycle <= 5; ++cycle) {
            const auto received = established + cycle * 4999ms;
            active.record_inbound (received, application_data);
            if (active.evaluate (received + 1ms) == decision::heartbeat_timeout) {
                std::cerr << "FAIL b: inbound must refresh heartbeat\n";
                return 1;
            }
            if (application_data && active.last_application_inbound != received)
                return 1;
        }
        std::cout << "PASS b: " << (application_data ? "data" : "pong")
                  << " inbound refreshes heartbeat\n";
    }
    session_liveness_t delayed_factory (established, established + 10s);
    delayed_factory.record_inbound (established + 1s);
    if (delayed_factory.evaluate (established + 6s) != decision::heartbeat_timeout)
        return 1;
    session_liveness_t data_idle (established);
    data_idle.record_inbound (established + 30s, true);
    if (data_idle.evaluate (established + 30s) == decision::idle_timeout
        || data_idle.last_application_inbound != established + 30s)
        return 1;
    session_liveness_t early (established);
    session_liveness_t late (established + 400ms);
    if (early.next_due () != established + 1s || late.next_due () != established + 1400ms
        || early.evaluate (established + 999ms) != decision::none
        || early.evaluate (established + 1s) != decision::send_heartbeat
        || late.evaluate (established + 1s) != decision::none
        || late.evaluate (established + 1400ms) != decision::send_heartbeat
        || early.evaluate (established + 3250ms) != decision::send_heartbeat
        || early.evaluate (established + 3250ms) != decision::none
        || early.next_due () != established + 4s
        || early.evaluate (established + 4s) != decision::send_heartbeat) {
        std::cerr << "FAIL: delayed heartbeat must retain the connection phase\n";
        return 1;
    }
    session_liveness_t::reader_t waiting_reader;
    waiting_reader.observe_permit (false);
    session_liveness_t waiting (
      established,
      {.heartbeat_interval = 200ms, .heartbeat_timeout = 1000ms, .idle_timeout = 450ms});
    if (waiting.next_due (waiting_reader) != established + 200ms
        || waiting.evaluate (established + 199ms, waiting_reader) != decision::none
        || waiting.evaluate (established + 1050ms, waiting_reader) != decision::send_heartbeat
        || waiting.evaluate (established + 1050ms, waiting_reader) != decision::none
        || waiting.next_due (waiting_reader) != established + 1200ms
        || waiting.evaluate (established + 1199ms, waiting_reader) != decision::none
        || waiting.evaluate (established + 1200ms, waiting_reader) != decision::send_heartbeat) {
        std::cerr
          << "FAIL: permit wait must preserve the connection phase and coalesce late pings\n";
        return 1;
    }
    session_liveness_t periodic (established);
    for (int tick = 1; tick < 5; ++tick) {
        if (periodic.evaluate (established + tick * 1s) != decision::send_heartbeat) {
            std::cerr << "FAIL: periodic ping must not wait for pong\n";
            return 1;
        }
    }
    if (periodic.evaluate (established + 5s) != decision::heartbeat_timeout)
        return 1;
    session_liveness_t controls (established, {.idle_timeout = 30s});
    controls.record_inbound (established + 30s);
    if (controls.evaluate (established + 30s) != decision::idle_timeout)
        return 1;
    session_liveness_t both_expired (established, {.idle_timeout = 5s});
    if (both_expired.evaluate (established + 4999ms) == decision::heartbeat_timeout
        || both_expired.evaluate (established + 5s) != decision::heartbeat_timeout)
        return 1;
    // Producers submit timestamps; the connection execution owner alone
    // mutates and evaluates the policy, including reordered handler entries.
    boost::asio::io_context io;
    session_liveness_t owned (established);
    std::thread handler ([&] {
        boost::asio::post (io, [&] { owned.record_application_inbound (established + 20s); });
        boost::asio::post (io, [&] { owned.record_application_inbound (established + 10s); });
        boost::asio::post (io, [&] { owned.record_inbound (established + 30s); });
    });
    handler.join ();
    if (owned.next_due () != established + 1s)
        return 1;
    io.poll ();
    if (owned.evaluate (established + 30s) == decision::idle_timeout
        || owned.last_application_inbound != established + 20s)
        return 1;
    owned.record_inbound (established + 30s, true);
    owned.record_inbound (established + 29s, true);
    if (owned.last_application_inbound != established + 30s)
        return 1;
    io.restart ();
    bool owner_valid = true;
    boost::asio::post (io, [&] {
        if (!owned.try_terminate (zlink::framework::stream_close_reason_t::server_drain))
            owner_valid = false;
    });
    boost::asio::post (io, [&] {
        owned.record_inbound (established + 60s);
        if (owned.evaluate (established + 90s) != decision::none
            || owned.next_due () != session_liveness_t::clock_t::time_point::max ())
            owner_valid = false;
    });
    io.poll ();
    if (!owner_valid)
        return 1;

    // Capacity shutdown publishes a wake; blocking run_one needs no polling.
    using jobs_t = zlink::framework::runtime::application_job_queue_t;
    jobs_t jobs (zlink::framework::runtime::application_job_queue_configuration_t{});
    jobs_t::supply_request_t held_supply;
    auto held = held_supply.take (
      jobs, 0ms, {}, zlink::framework::runtime::application_job_queue_t::origin_t::remote,
      zlink::framework::runtime::application_job_queue_t::source_kind_t::unpausable);
    if (!held || !*held)
        return 1;
    jobs_t::supply_request_t pending_supply;
    io.restart ();
    bool woke = false;
    if (pending_supply.take (
          jobs, 0ms, [&] { boost::asio::post (io, [&] { woke = true; }); },
          zlink::framework::runtime::application_job_queue_t::origin_t::remote,
          zlink::framework::runtime::application_job_queue_t::source_kind_t::unpausable))
        return 1;
    const auto keep_alive = boost::asio::make_work_guard (io);
    std::thread stopper ([&] { jobs.stop (); });
    stopper.join ();
    boost::asio::steady_timer missing_wake_bound (io, 2s);
    missing_wake_bound.async_wait ([] (const boost::system::error_code &) {});
    io.run_one ();
    missing_wake_bound.cancel ();
    if (!woke) {
        std::cerr << "FAIL: supply stop did not wake the blocking io owner\n";
        return 1;
    }
    const auto stopped = pending_supply.take (
      jobs, 0ms, {}, zlink::framework::runtime::application_job_queue_t::origin_t::remote,
      zlink::framework::runtime::application_job_queue_t::source_kind_t::unpausable);
    if (!stopped || *stopped)
        return 1;
    std::cout << "PASS owner submission, monotonic handler-entry and force/stop wake\n";
    std::cout << "PASS periodic ping and unchanged idle precedence\n";
    return 0;
}
