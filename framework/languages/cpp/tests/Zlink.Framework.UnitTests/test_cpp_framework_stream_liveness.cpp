/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/streams/session_liveness.hpp"
#include "runtime/disconnect_rid.hpp"
#include <zlink/Contracts/Errors/errors.hpp>
#include "runtime/dispatch/application_job_queue.hpp"
#include <zlink/framework/contracts/streams/stream.hpp>
#include <boost/asio.hpp>
#include <iostream>
#include <thread>
using namespace std::chrono_literals;
using zlink::framework::runtime::session_liveness_t;
int main ()
{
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
    for (const bool core_transport : {false, true}) {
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
            std::cout << "PASS b: " << (core_transport ? "Core " : "raw ")
                      << (application_data ? "data" : "pong") << " inbound refreshes heartbeat\n";
        }
    }
    session_liveness_t delayed_factory (established, established + 10s);
    delayed_factory.record_inbound (established + 1s);
    if (delayed_factory.evaluate (established + 6s) != decision::heartbeat_timeout)
        return 1;
    session_liveness_t core_data_idle (established);
    core_data_idle.record_inbound (established + 30s, true);
    if (core_data_idle.evaluate (established + 30s) == decision::idle_timeout)
        return 1;
    session_liveness_t raw_data_idle (established);
    raw_data_idle.record_inbound (established + 30s, true);
    if (raw_data_idle.evaluate (established + 30s) == decision::idle_timeout
        || raw_data_idle.last_application_inbound != established + 30s)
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
      jobs, 0ms, {}, zlink::framework::runtime::application_job_queue_t::origin_t::remote);
    if (!held || !*held)
        return 1;
    jobs_t::supply_request_t pending_supply;
    io.restart ();
    bool woke = false;
    if (pending_supply.take (
          jobs, 0ms, [&] { boost::asio::post (io, [&] { woke = true; }); },
          zlink::framework::runtime::application_job_queue_t::origin_t::remote))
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
      jobs, 0ms, {}, zlink::framework::runtime::application_job_queue_t::origin_t::remote);
    if (!stopped || *stopped)
        return 1;
    std::cout << "PASS owner submission, monotonic handler-entry and force/stop wake\n";
    std::cout << "PASS periodic ping and unchanged idle precedence\n";
}
