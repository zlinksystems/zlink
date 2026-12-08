#include "perf_single_common.hpp"
#include "perf_single_report.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cctype>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <limits>
#include <string_view>
#include <thread>

namespace perf::single
{
namespace
{

template <typename Int>
Int env_number (const char *name, Int fallback)
{
    const char *value = std::getenv (name);
    if (!value || !*value)
        return fallback;
    std::string_view input (value);
    Int parsed;
    const auto result = std::from_chars (input.data (), input.data () + input.size (), parsed);
    if (result.ec != std::errc () || result.ptr != input.data () + input.size ()
        || input.front () == '-')
        throw std::invalid_argument (name);
    return parsed;
}

int socket_buffer (const char *name)
{
    const char *value = std::getenv (name);
    if (!value || !*value)
        return -1;

    std::string_view input (value);
    if (input == "-1")
        return -1;
    unsigned int bytes;
    const auto result = std::from_chars (input.data (), input.data () + input.size (), bytes);
    if (result.ec != std::errc ())
        throw std::invalid_argument (name);
    std::string suffix (result.ptr, input.data () + input.size ());
    for (char &ch : suffix)
        ch = static_cast<char> (std::tolower (static_cast<unsigned char> (ch)));
    size_t multiplier = 1;
    if (suffix == "k" || suffix == "kb")
        multiplier = 1024;
    else if (suffix == "m" || suffix == "mb")
        multiplier = 1024 * 1024;
    else if (suffix == "g" || suffix == "gb")
        multiplier = 1024 * 1024 * 1024;
    else if (!suffix.empty () && suffix != "b")
        throw std::invalid_argument (name);
    if (bytes > static_cast<size_t> (std::numeric_limits<int>::max ()) / multiplier)
        throw std::invalid_argument (name);
    return static_cast<int> (bytes * multiplier);
}

bool manual_socket_overrides_enabled ()
{
    const char *value = std::getenv ("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES");
    return value && std::string_view (value) == "1";
}

// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3.
constexpr size_t SINGLE_BATCH_BYTE_BUDGET = 4194304;

// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3.
constexpr size_t SINGLE_BATCH_MAX = 1024;

// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3, as amended by #6743.
constexpr std::array<std::pair<size_t, size_t>, 6> SINGLE_REQREP_BATCH{{
  {64, 1024}, {256, 1024}, {1024, 1024}, {4096, 466}, {16384, 7}, {65536, 1}
}};

size_t default_batch_size (size_t size, measurement_kind kind)
{
    if (kind == measurement_kind::one_way)
        return std::clamp<size_t> (SINGLE_BATCH_BYTE_BUDGET / size, 1, SINGLE_BATCH_MAX);

    for (const auto &[payload_size, batch] : SINGLE_REQREP_BATCH) {
        if (size == payload_size)
            return batch;
    }
    throw std::invalid_argument ("no REQREP batch size for payload " + std::to_string (size));
}

// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.2: SNDTIMEO and RCVTIMEO must be at
// least 1 ms. Zero is a usage error.
constexpr int SINGLE_SOCKET_TIMEOUT_MS = 200;

int socket_timeout_ms (const char *name, int fallback = SINGLE_SOCKET_TIMEOUT_MS)
{
    const int timeout = env_number (name, fallback);
    if (timeout == 0)
        throw std::invalid_argument (std::string (name) + " must be at least 1 ms");
    return timeout;
}

struct socket_options_t
{
    zlink::byte_count_t send_hwm = zlink::byte_count_t::bytes (0);
    zlink::byte_count_t recv_hwm = zlink::byte_count_t::bytes (0);
    int send_buffer = -1;
    int recv_buffer = -1;
    std::chrono::milliseconds send_timeout = single_send_timeout ();

    socket_options_t ()
    {
        if (manual_socket_overrides_enabled ()) {
            const auto hwm = env_number<uint64_t> ("PERF_SINGLE_HWM", 0);
            send_hwm = zlink::byte_count_t::bytes (
              env_number ("PERF_SINGLE_SNDHWM", hwm));
            recv_hwm = zlink::byte_count_t::bytes (
              env_number ("PERF_SINGLE_RCVHWM", hwm));
            send_buffer = socket_buffer ("PERF_SINGLE_SNDBUF");
            recv_buffer = socket_buffer ("PERF_SINGLE_RCVBUF");
        }
    }

    void apply (zlink::socket_t &socket) const
    {
        auto options = socket.options ();
        options.send_hwm (send_hwm);
        options.recv_hwm (recv_hwm);
        options.linger (0ms);
        options.send_timeout (send_timeout);
        if (send_buffer >= 0)
            options.send_buffer (send_buffer);
        if (recv_buffer >= 0)
            options.recv_buffer (recv_buffer);
    }
};

void wait_ready (zlink::socket_monitor_t &monitor, zlink::socket_t *router)
{
    zlink::poller_t poller;
    poller.add (monitor, zlink::poll_event_flag_t::pollin, 0);
    // ROUTER command processing may need socket activity to publish READY.
    if (router)
        poller.add (*router, zlink::poll_event_flag_t::pollin, 1);

    const auto timeout = std::chrono::milliseconds (
      env_number ("PERF_CONNECT_READY_TIMEOUT_MS", 1000));
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        zlink::poll_event_t event;
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
          deadline - std::chrono::steady_clock::now ());
        if (poller.wait (&event, 1, std::max (0ms, remaining)) && event.slot == 0) {
            const auto ready = monitor.recv (zlink::recv_flags_t::dontwait);
            if (ready && ready->event == zlink::monitor_event::connection_ready)
                return;
        }
    }
    throw std::runtime_error ("CONNECTION_READY timed out");
}

std::string bind_endpoint (zlink::socket_t &socket, const std::string &transport, const char *id)
{
    if (transport == "inproc") {
        std::string endpoint = std::string ("inproc://") + id;
        socket.bind (endpoint);
        return endpoint;
    }
    socket.bind (transport == "ipc" ? "ipc://*" : transport + "://127.0.0.1:*");
    return socket.options ().last_endpoint ();
}

} // namespace

void configure_context (zlink::context_t &context)
{
    auto options = context.options ();
    options.io_threads (zlink::io_thread_count_t::value (
      std::max (1, env_number ("PERF_IO_THREADS", 1))));
    const int max_sockets = env_number ("PERF_MAX_SOCKETS", 0);
    if (max_sockets > 0)
        options.max_sockets (zlink::socket_count_t::value (max_sockets));
    options.blocky (false);
    options.auto_hwm_enabled (false);
}

std::chrono::milliseconds single_send_timeout ()
{
    return std::chrono::milliseconds (socket_timeout_ms ("PERF_SINGLE_SNDTIMEO_MS"));
}

std::chrono::milliseconds batch_receive_timeout (bool pubsub)
{
    const int timeout = socket_timeout_ms ("PERF_SINGLE_RCVTIMEO_MS");
    return std::chrono::milliseconds (
      pubsub ? socket_timeout_ms ("PERF_SINGLE_PUBSUB_RCVTIMEO_MS", timeout) : timeout);
}

void setup_connected_pair (zlink::socket_t &binder, zlink::socket_t &connector,
                           const std::string &transport, const char *id,
                           bool binder_is_router, bool connector_is_router)
{
    require (setup_tls_server (binder, transport) && setup_tls_client (connector, transport),
             "TLS configuration failed");
    const socket_options_t options;
    options.apply (binder);
    options.apply (connector);
    auto bind_monitor = binder.monitor_open (zlink::monitor_event::connection_ready);
    auto connect_monitor = connector.monitor_open (zlink::monitor_event::connection_ready);
    connector.connect (bind_endpoint (binder, transport, id));
    wait_ready (bind_monitor, binder_is_router ? &binder : nullptr);
    wait_ready (connect_monitor, connector_is_router ? &connector : nullptr);
}

zlink::routing_id_t configure_router (zlink::router_socket_t &socket, const char *id)
{
    const auto rid = zlink::routing_id_t::from (std::string (id));
    socket.set_routing_id (rid);
    socket.options ().mandatory (true);
    return rid;
}

bool pubsub_no_drop ()
{
    return env_number ("PERF_SINGLE_PUBSUB_XPUB_NODROP", 1) != 0;
}

void settle_pubsub ()
{
    std::this_thread::sleep_for (std::chrono::milliseconds (
      env_number ("PERF_SINGLE_PUBSUB_READY_SETTLE_MS", 1000)));
}

measurement_t::measurement_t (size_t size, measurement_kind kind) :
    batch_size (env_number ("PERF_SINGLE_BATCH", default_batch_size (size, kind))),
    multipart ([] {
        const int count = env_number ("PERF_PART_COUNT", 2);
        require (count == 1 || count == 2, "PERF_PART_COUNT must be 1 or 2");
        return count == 2;
    } ()),
    message_size (size),
    duration (env_number ("PERF_SINGLE_DURATION_SECONDS", 5)),
    latency (env_number<size_t> ("PERF_SINGLE_LATENCY_SAMPLE_CAP", 1000000))
{
    require (batch_size > 0, "PERF_SINGLE_BATCH must be positive");
    require (duration > 0, "PERF_SINGLE_DURATION_SECONDS must be positive");
}

zlink::message_t measurement_t::make_payload ()
{
    zlink::message_t payload (message_size);
    require (payload.valid (), "payload allocation failed");
    auto *data = payload.data ();
    std::memset (data, 'a', message_size);
    metric::stamp_payload (data, message_size, run_id, current_phase, message_size,
                           ++sequence, metric::now_ns ());
    return payload;
}

void measurement_t::record (const std::vector<zlink::message_t> &parts, int64_t received_at)
{
    if (current_phase != metric::phase_active || received_at >= deadline)
        return;
    metric::header_t header;
    if (parts.size () != (multipart ? 2u : 1u) || (multipart && parts[1].size () != 0)
        || parts.front ().size () != message_size
        || !metric::decode_header (parts.front ().data (), message_size, &header)
        || !metric::is_expected (header, run_id, metric::phase_active, message_size))
        return;
    latency.add (metric::elapsed_latency_ns (received_at, header.sent_ts_ns));
}

bool measurement_t::wait_for_batch_input (zlink::poller_t &poller,
                                         std::chrono::milliseconds timeout) const
{
    zlink::poll_event_t event;
    if (current_phase != metric::phase_active)
        return poller.wait (&event, 1, -1ms) != 0;

    // Reaching the active deadline switches an outstanding wait to batch finish.
    const auto remaining = std::chrono::nanoseconds (deadline - metric::now_ns ());
    if (remaining > 0ns
        && poller.wait (&event, 1, std::chrono::ceil<std::chrono::milliseconds> (remaining)))
        return true;

    const auto finish_remaining = std::chrono::ceil<std::chrono::milliseconds> (
      timeout + std::chrono::nanoseconds (deadline - metric::now_ns ()));
    return finish_remaining > 0ms && poller.wait (&event, 1, finish_remaining) != 0;
}

void measurement_t::report_socket (const char *role, zlink::socket_t &socket) const
{
    auto options = socket.options ();
    const auto send_hwm = options.send_hwm ().bytes ();
    const auto recv_hwm = options.recv_hwm ().bytes ();
    std::cerr << "SOCKET_OPTIONS," << role << ',' << send_hwm << ',' << recv_hwm << ','
              << batch_size << '\n';
    require ((send_hwm == 0 && recv_hwm == 0) || manual_socket_overrides_enabled (),
             "socket HWM readback must be (0,0)");
}

bool measurement_t::report (const char *pattern, const std::string &transport,
                            const std::string &lib)
{
    require (latency.count () > 0, "no valid messages in active window");
    const auto stats = latency.snapshot ();
    print_result (lib, pattern, transport, message_size, static_cast<double> (latency.count ()) / duration,
                  stats.mean_ns, stats.p95_ns, stats.p99_ns);
    return true;
}

} // namespace perf::single
