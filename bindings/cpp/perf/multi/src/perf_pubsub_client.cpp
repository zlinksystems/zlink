// PUBSUB multi client benchmark: one-way subscriber receive workload.
// Topology: server PUB(bind, 1) -> client SUB(connect, N)
// Measurement: active-phase receive throughput + header-based latency sample.

#include "../common/perf_common.hpp"
#include "../common/perf_common_multi.hpp"
#include "../common/perf_entry.hpp"
#include "../common/perf_client_helpers.hpp"
#include "../common/perf_metric_header.hpp"

#include "../common/perf_multi_measurement.hpp"

#include <algorithm>
#include <any>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <future>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

namespace
{

static const char *k_pattern_env = "PUBSUB";
static const char *k_pattern_result = "PUBSUB";
static const char *k_topic = "bench";
static const uint32_t k_run_id = 1U;
static constexpr auto k_receive_poll = std::chrono::milliseconds (100);
static constexpr auto k_drain_quiet = std::chrono::milliseconds (50);
using steady_clock = std::chrono::steady_clock;
struct phase_config_t
{
    int active_seconds;
};

struct bench_result_t
{
    unsigned long long active_count;
    perf::multi::bench_latency_stats_t latency;

    bench_result_t () : active_count (0), latency () {}
};

enum pubsub_recv_result_t
{
    pubsub_recv_error = -1,
    pubsub_recv_empty = 0,
    pubsub_recv_payload = 1,
    pubsub_recv_stop = 2
};

pubsub_recv_result_t recv_one_pubsub_message (zlink::sub_socket_t &sock,
                                              zlink::topic_message_t &message,
                                              size_t expected_msg_size,
                                              perf_metric::header_t *header_out)
{
    const int rc = sock.subscribe (message, zlink::recv_flags_t::dontwait);
    if (rc != 0) {
        const int err = errno;
        if (rc == static_cast<int> (zlink::recv_result_t::no_data) || err == EAGAIN || err == EINTR)
            return pubsub_recv_empty;
        return pubsub_recv_error;
    }

    const perf::multi::close_receive_record_t close_record{message};
    if (message.routing_id () || message.topic ().size () != std::strlen (k_topic))
        return pubsub_recv_payload;

    const bool single_part = message.is_single_part ();
    const auto &part = single_part ? message.first_part () : message.parts ().front ();
    const size_t recv_size = part.size ();
    const void *recv_data = part.data ();
    if (perf::multi::is_stop_token (recv_data, recv_size))
        return single_part ? pubsub_recv_stop : pubsub_recv_error;
    const bool valid_parts = perf::multi::measurement_part_count () == 1
                               ? single_part
                               : perf::multi::measurement_parts_valid (message.parts ());
    if (!valid_parts)
        return pubsub_recv_error;

    perf_metric::header_t header;
    const bool decoded = perf_metric::decode_payload_header (recv_data, recv_size, &header);
    if (!decoded || header.magic != perf_metric::k_magic || header.run_id != k_run_id
        || header.msg_size != static_cast<uint32_t> (expected_msg_size)) {
        return pubsub_recv_payload;
    }

    if (recv_size != std::max<size_t> (expected_msg_size, perf_metric::header_size ()))
        return pubsub_recv_payload;
    if (header_out)
        *header_out = header;
    return pubsub_recv_payload;
}

class pubsub_client_bench_t
{
  public:
    pubsub_client_bench_t (const std::string &transport,
                           const std::string &lib_name,
                           size_t msg_size,
                           const std::string &endpoint,
                           const perf::multi::multi_bench_settings_t &settings) :
        _transport (transport),
        _lib_name (lib_name),
        _msg_size (msg_size),
        _endpoint (endpoint),
        _settings (settings),
        _ctx (),
        _holders (),
        _monitors (),
        _sockets (),
        _poller (),
        _poll_events (settings.clients),
        _phase_cfg (),
        _result (),
        _failure_stage ("setup_sockets")
    {
        _holders.reserve (_settings.clients);
        _monitors.reserve (_settings.clients);
        _sockets.reserve (_settings.clients);

        _phase_cfg.active_seconds = std::max (1, _settings.duration_seconds);
    }

    bool run ()
    {
        if (!setup_sockets ())
            return false;

        std::cout << "CLIENT_READY," << _msg_size << std::endl;
        if (!perf::multi::wait_for_start_from_stdin (_msg_size)) {
            _failure_stage = "start_signal";
            return false;
        }

        std::vector<uint64_t> active_received (_sockets.size (), 0);
        auto publisher_done = watch_phase (perf_metric::phase_active);
        _failure_stage = "active_receive";
        if (!receive_active (active_received, publisher_done))
            return false;

        if (_result.active_count == 0) {
            _failure_stage = "no_active_data";
            return false;
        }

        const uint64_t minimum =
          *std::min_element (active_received.begin (), active_received.end ());
        if (minimum == 0) {
            _failure_stage = "no_active_data_on_subscriber";
            return false;
        }
        std::cout << "PHASE_DRAINED," << _msg_size << ',' << minimum << std::endl;
        const char *invalid_latency = nullptr;
        uint64_t paced_received = 0;
        _failure_stage = "paced_receive";
        if (!run_paced (&invalid_latency, &paced_received))
            return false;
        perf::multi::print_client_result_lines (_lib_name, k_pattern_result, _transport, _msg_size,
                                                _result.active_count, _phase_cfg.active_seconds,
                                                1.0, _result.latency, invalid_latency);
        if (!invalid_latency && _result.latency.sample_count > 0) {
            std::cout << "PUBSUB_LATENCY_DIAG," << _msg_size << ",latency_p50_ms," << std::fixed
                      << std::setprecision (6) << _result.latency.p50_ns / 1000000.0 << std::endl;
        }
        std::cout << "PHASE_COMPLETE," << _msg_size << ',' << paced_received << std::endl;
        std::cout << "CLIENT_DONE," << _msg_size << std::endl;
        return true;
    }

    const char *failure_stage () const { return _failure_stage; }

    unsigned long long active_count () const { return _result.active_count; }

  private:
    void close_monitors ()
    {
        for (size_t i = 0; i < _monitors.size (); ++i)
            perf::multi::close_connect_monitor (_monitors[i]);
    }

    bool setup_sockets ()
    {
        for (size_t i = 0; i < _settings.clients; ++i) {
            _holders.emplace_back (new zlink::sub_socket_t (_ctx.ctx ()));
            zlink::sub_socket_t &sock = *_holders.back ();

            (void) sock.set_subscription (std::string ());
            perf::multi::apply_benchmark_socket_options (sock, _settings, _transport);
            if (!perf::multi::setup_tls_client (sock, _transport))
                return false;
            _monitors.push_back (perf::multi::connect_monitor_t ());
            if (!perf::multi::open_connect_monitor (
                  sock, _settings.monitor_hwm, _monitors.back ())) {
                close_monitors ();
                return false;
            }
            try {
                sock.connect (_endpoint);
            }
            catch (const zlink::binding_error_t &) {
                close_monitors ();
                return false;
            }

            _sockets.push_back (&sock);
            _poller.add (sock, zlink::poll_event_flag_t::pollin, _sockets.size () - 1);
        }
        if (!perf::multi::recalculate_auto_hwm (_ctx))
            return false;
        const bool ready =
          perf::multi::wait_connect_ready_all (_monitors, _settings.connect_ready_timeout_ms);
        close_monitors ();
        if (!ready) {
            _failure_stage = "connect_ready";
            return false;
        }
        if (!_holders.empty () && _holders[0].get () && _holders[0]->valid ()) {
            perf::multi::emit_auto_hwm_detail (*_holders[0], "client", "endpoint", _transport,
                                               _msg_size, "sub");
        }
        return !_sockets.empty ();
    }

    auto watch_phase (perf_metric::phase_t phase) -> std::future<steady_clock::time_point>
    {
        std::packaged_task<steady_clock::time_point ()> wait ([size = _msg_size, phase] {
            return perf::multi::wait_for_phase_done_from_stdin (size, static_cast<int> (phase))
                     ? steady_clock::now () : steady_clock::time_point ();
        });
        auto done = wait.get_future ();
        std::thread (std::move (wait)).detach ();
        return done;
    }

    static bool observe_done (std::future<steady_clock::time_point> &done,
                              steady_clock::time_point &at)
    {
        if (!done.valid () || done.wait_for (std::chrono::milliseconds (0)) != std::future_status::ready)
            return true;
        at = done.get ();
        if (at != steady_clock::time_point ())
            return true;
        errno = ECANCELED;
        return false;
    }

    static bool drained (const std::vector<bool> &seen, steady_clock::time_point now,
                         steady_clock::time_point deadline, steady_clock::time_point last,
                         steady_clock::time_point done, bool paced = false)
    {
        const auto limit = deadline + perf_multi_measurement::phase_drain_limit;
        return done != steady_clock::time_point () && done < limit
               && (std::all_of (seen.begin (), seen.end (), [] (bool stopped) { return stopped; })
                   || ((paced || now >= deadline) && std::min (now, limit) - std::max (last, done) >= k_drain_quiet));
    }

    bool receive_active (std::vector<uint64_t> &received_by_subscriber,
                         std::future<steady_clock::time_point> &publisher_done)
    {
        std::vector<bool> stop_seen (_sockets.size (), false);
        auto last_payload = steady_clock::now ();
        const auto active_deadline =
          last_payload + std::chrono::seconds (_phase_cfg.active_seconds);
        const auto drain_deadline = active_deadline + perf_multi_measurement::phase_drain_limit;
        steady_clock::time_point done_at;
        while (true) {
            if (!observe_done (publisher_done, done_at))
                return false;
            const auto now = steady_clock::now ();
            if (drained (stop_seen, now, active_deadline, last_payload, done_at))
                return true;

            if (now >= drain_deadline) {
                _failure_stage = "active_drain";
                errno = ETIMEDOUT;
                return false;
            }

            const auto deadline = now < active_deadline ? active_deadline : drain_deadline;
            const auto poll_wait =
              std::min (perf::multi::remaining_bounded_timeout (deadline), k_receive_poll);
            const size_t ready =
              _poller.wait (_poll_events.data (), _poll_events.size (), poll_wait);
            for (size_t i = 0; i < ready; ++i) {
                const size_t slot = _poll_events[i].slot;
                if (slot >= _sockets.size () || stop_seen[slot])
                    continue;
                for (size_t n = 0; n < perf_multi_measurement::max_burst_per_sender; ++n) {
                    perf_metric::header_t header = {};
                    const pubsub_recv_result_t rc = recv_one_pubsub_message (
                      *_sockets[slot], _receive_record, _msg_size, &header);
                    if (rc == pubsub_recv_error)
                        return false;
                    if (rc == pubsub_recv_empty)
                        break;
                    const auto received_at = steady_clock::now ();
                    if (received_at >= drain_deadline)
                        break;
                    last_payload = received_at;
                    if (rc == pubsub_recv_stop) {
                        stop_seen[slot] = true;
                        break;
                    }
                    if (header.phase == perf_metric::phase_active
                        && last_payload < active_deadline) {
                        ++_result.active_count;
                        ++received_by_subscriber[slot];
                    }
                }
            }
        }
    }

    bool run_paced (const char **invalid_reason_out, uint64_t *received_out)
    {
        perf::multi::bench_latency_sampler_t latency;
        std::vector<uint64_t> latency_received (_sockets.size (), 0);
        std::vector<bool> stop_seen (_sockets.size (), false);
        auto publisher_done = watch_phase (perf_metric::phase_latency);
        steady_clock::time_point done_at;
        auto last_payload = steady_clock::now ();
        const auto deadline = last_payload + perf_multi_measurement::settle_duration
                              + std::chrono::seconds (_settings.latency_duration_seconds);
        const auto drain_deadline = deadline + perf_multi_measurement::phase_drain_limit;
        *invalid_reason_out = "paced_drain_timeout";
        while (true) {
            if (!observe_done (publisher_done, done_at))
                return false;
            const auto poll_start = steady_clock::now ();
            if (drained (stop_seen, poll_start, deadline, last_payload, done_at, true)) {
                *invalid_reason_out = nullptr;
                break;
            }
            if (poll_start >= drain_deadline)
                break;
            const auto end = poll_start < deadline ? deadline : drain_deadline;
            const auto wait = std::min (perf::multi::remaining_bounded_timeout (end), k_receive_poll);
            const size_t ready = _poller.wait (_poll_events.data (), _poll_events.size (), wait);
            for (size_t i = 0; i < ready; ++i) {
                const size_t slot = _poll_events[i].slot;
                if (slot >= _sockets.size () || stop_seen[slot])
                    continue;
                for (size_t n = 0; n < perf_multi_measurement::max_burst_per_sender; ++n) {
                    perf_metric::header_t header = {};
                    const pubsub_recv_result_t rc = recv_one_pubsub_message (
                      *_sockets[slot], _receive_record, _msg_size, &header);
                    if (rc == pubsub_recv_error)
                        return false;
                    if (rc == pubsub_recv_empty)
                        break;
                    const auto received_at = steady_clock::now ();
                    if (received_at >= drain_deadline)
                        break;
                    last_payload = received_at;
                    if (rc == pubsub_recv_stop) {
                        stop_seen[slot] = true;
                        break;
                    }

                    if (header.phase != perf_metric::phase_latency)
                        continue;
                    const auto sample_at = perf_metric::now_ns ();
                    if (header.sent_ts_ns <= 0 || header.sent_ts_ns > sample_at)
                        continue;
                    ++latency_received[slot];
                    latency.add (static_cast<double> (sample_at - header.sent_ts_ns));
                }
            }
        }
        *received_out = *std::min_element (latency_received.begin (), latency_received.end ());
        _result.latency = latency.snapshot ();
        return true;
    }

  private:
    const std::string _transport;
    const std::string _lib_name;
    const size_t _msg_size;
    const std::string _endpoint;
    const perf::multi::multi_bench_settings_t _settings;

    perf::multi::ctx_guard_t _ctx;
    std::vector<std::unique_ptr<zlink::sub_socket_t>> _holders;
    std::vector<perf::multi::connect_monitor_t> _monitors;
    std::vector<zlink::sub_socket_t *> _sockets;
    zlink::poller_t _poller;
    std::vector<zlink::poll_event_t> _poll_events;

    phase_config_t _phase_cfg;
    bench_result_t _result;
    zlink::topic_message_t _receive_record;
    const char *_failure_stage;
};

} // namespace

bool perf_pubsub_client (const std::string &lib_name,
                         const std::string &transport,
                         size_t msg_size,
                         const std::string &endpoint)
{
    perf::multi::set_perf_pattern_env (k_pattern_env);

    if (!perf::multi::is_supported_transport (transport)) {
        std::cout << "UNSUPPORTED," << lib_name << "," << k_pattern_result << "," << transport
                  << std::endl;
        return true;
    }

    const perf::multi::multi_bench_settings_t settings =
      perf::multi::resolve_multi_bench_settings ();

    pubsub_client_bench_t bench (transport, lib_name, msg_size, endpoint, settings);
    try {
        if (bench.run ())
            return true;
    }
    catch (const zlink::binding_error_t &err) {
        std::cerr << "PUBSUB_CLIENT_ERROR," << err.what () << std::endl;
    }
        std::cerr << "PUBSUB_CLIENT_FAIL,stage=" << bench.failure_stage ()
                  << ",transport=" << transport << ",size=" << msg_size
                  << ",active=" << bench.active_count () << std::endl;
        return false;
}

int main (int argc, char **argv)
{
    if (argc < 4) {
        std::cerr << "usage: <lib_name> <transport> <size> --endpoint <endpoint>" << std::endl;
        return 1;
    }

    const std::string lib_name = argv[1];
    const std::string transport = argv[2];
    const size_t size = static_cast<size_t> (std::strtoull (argv[3], NULL, 10));
    if (size == 0)
        return 1;

    const std::string endpoint = perf::multi::parse_endpoint_arg (argc, argv);
    if (endpoint.empty ()) {
        std::cerr << "missing --endpoint" << std::endl;
        return 1;
    }

    if (perf_pubsub_client (lib_name, transport, size, endpoint))
        return 0;

    // The benchmark has released its sockets. The runner can still hold stdin
    // open, so terminate the blocked reader with the process before C++ teardown.
    std::cout.flush ();
    std::cerr.flush ();
    std::_Exit (1);
}
