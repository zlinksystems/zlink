#include "perf_common.hpp"
#include "perf_common_multi.hpp"
#include "bench_multi_resource.hpp"
#include "../../../../perf/multi/common/perf_multi_handshake.hpp"
#include "perf_stream_frame_reassembly.hpp"

#include <csignal>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace
{

static const char *k_pattern = "MULTI_STREAM";

inline void on_signal (int)
{
    perf_stop_requested ().store (true, std::memory_order_release);
}

inline void install_signal_handlers ()
{
    std::signal (SIGINT, on_signal);
#if defined(SIGTERM)
    std::signal (SIGTERM, on_signal);
#endif
}

inline bool parse_queue_probe_command (const std::string &line, size_t *msg_size_out)
{
    if (!msg_size_out)
        return false;

    static const char k_prefix[] = "QUEUE,";
    if (line.compare (0, sizeof (k_prefix) - 1, k_prefix) != 0)
        return false;

    const char *value = line.c_str () + (sizeof (k_prefix) - 1);
    if (!value || *value == '\0')
        return false;

    errno = 0;
    char *end = NULL;
    const unsigned long parsed = std::strtoul (value, &end, 10);
    if (errno != 0 || end == value || !end || *end != '\0' || parsed == 0)
        return false;

    *msg_size_out = static_cast<size_t> (parsed);
    return true;
}

inline void start_control_stdin_watcher ()
{
    std::thread stdin_watcher ([] () {
        std::string line;
        while (std::getline (std::cin, line)) {
            size_t queue_size = 0;
            if (parse_queue_probe_command (line, &queue_size))
                continue;
            if (line == "STOP" || line == "QUIT") {
                perf_stop_requested ().store (true, std::memory_order_release);
                return;
            }
        }
        perf_stop_requested ().store (true, std::memory_order_release);
    });
    stdin_watcher.detach ();
}

bool echo_packets (void *server,
                   const zlink_routing_id_t &source,
                   perf_stream_frame::buffer_t &buffer)
{
    perf_stream_frame::frame_view_t frame;
    while (perf_stream_frame::try_peek (&buffer, &frame)) {
        zmq_msg_t packet;
        if (zmq_msg_init_size (&packet, frame.size) != 0)
            return false;
        std::memcpy (zmq_msg_data (&packet), frame.data, frame.size);
        const int result = zlink_std_compat_send_rid (server, &source, &packet, 1, 0);
        const int error = zmq_errno ();
        zmq_msg_close (&packet);
        if (result != 0)
            return error == EHOSTUNREACH;
        perf_stream_frame::consume (&buffer, frame);
    }
    perf_stream_frame::compact (&buffer);
    return !perf_stream_frame::has_invalid_declared_size (&buffer);
}

int run_server_event_loop (void *server)
{
    // libzmq exposes TCP chunks. The benchmark echoes whole packets on both servers.
    std::unordered_map<std::string, perf_stream_frame::buffer_t> buffers;
    zmq_pollitem_t item = {server, 0, ZMQ_POLLIN, 0};
    while (!perf_stop_requested ().load (std::memory_order_acquire)) {
        const int ready = zmq_poll (&item, 1, perf_aux_poll_wait_ms ());
        if (ready < 0 && zmq_errno () != EINTR)
            return 1;
        if (ready <= 0)
            continue;

        zlink_routing_id_t source = {};
        zlink_msg_t *parts = NULL;
        size_t count = 0;
        if (zlink_std_compat_recv (server, &source, &parts, &count, ZMQ_DONTWAIT) != 0) {
            if (zmq_errno () == EAGAIN || zmq_errno () == EINTR)
                continue;
            return 1;
        }

        bool ok = source.size != 0 && count == 1;
        if (ok) {
            const std::string route (reinterpret_cast<const char *> (source.data), source.size);
            const size_t size = zmq_msg_size (&parts[0]);
            if (size == 0) {
                // Connect and disconnect notifications contain no wire data.
                buffers.erase (route);
            } else {
                perf_stream_frame::buffer_t &buffer = buffers[route];
                perf_stream_frame::append (
                  &buffer, static_cast<const unsigned char *> (zmq_msg_data (&parts[0])), size);
                ok = echo_packets (server, source, buffer);
            }
        }
        zlink_multipart_close (parts, count);
        if (!ok)
            return 1;
    }
    return 0;
}

inline void print_server_metrics (const std::string &lib_name,
                                  const std::string &transport,
                                  const std::vector<size_t> &sizes,
                                  const bench_multi_resource_metrics_t &metrics)
{
    for (size_t i = 0; i < sizes.size (); ++i) {
        if (metrics.has_cpu_pct) {
            std::cout << "RESULT," << lib_name << "," << k_pattern << "," << transport << ","
                      << sizes[i] << ",server_cpu_pct," << std::fixed << std::setprecision (2)
                      << metrics.cpu_pct << std::endl;
        }
        if (metrics.has_mem_mb) {
            std::cout << "RESULT," << lib_name << "," << k_pattern << "," << transport << ","
                      << sizes[i] << ",server_mem_mb," << std::fixed << std::setprecision (2)
                      << metrics.mem_mb << std::endl;
        }
    }
}

} // namespace

int main (int argc, char **argv)
{
    if (argc < 3)
        return 1;
    if (!multi_perf_validate_recv_mode_for_pattern (k_pattern))
        return 1;

    const std::string lib_name = argv[1];
    const std::string transport = argv[2];
    set_perf_multi_pattern_env (k_pattern);

    if (!is_supported_transport (transport)) {
        std::cout << "UNSUPPORTED," << lib_name << "," << k_pattern << "," << transport
                  << std::endl;
        return 0;
    }

    if (!transport_available (transport)) {
        std::cerr << "transport unavailable: " << transport << std::endl;
        return 1;
    }

    ctx_guard_t ctx;
    if (!ctx.valid ()) {
        if (bench_debug_enabled ())
            std::cerr << "[multi-stream-server] ctx invalid" << std::endl;
        return 1;
    }

    void *server = zlink_socket (ctx.get (), ZLINK_SOCKET_STREAM);
    if (!server) {
        if (bench_debug_enabled ()) {
            std::cerr << "[multi-stream-server] socket create failed errno=" << zlink_errno ()
                      << std::endl;
        }
        return 1;
    }

    const bench_multi_cpu_sample_t cpu_start = bench_multi_capture_cpu_sample ();
    const bench_settings_t settings = resolve_bench_settings ();
    const std::vector<size_t> sizes = resolve_bench_msg_sizes (64);

    // Match the zlink STREAM listener's backlog for the same connection bursts.
    if (argc < 6) {
        zlink_close (server);
        return 1;
    }
    const int backlog = std::atoi (argv[5]);
    if (backlog <= 0 || zmq_setsockopt (server, ZMQ_BACKLOG, &backlog, sizeof (backlog)) != 0) {
        std::cerr << "ZMQ_BACKLOG: " << zmq_strerror (zmq_errno ()) << std::endl;
        zlink_close (server);
        return 1;
    }
    set_sockopt_int (server, ZLINK_OPT_LINGER, 0, "ZLINK_OPT_LINGER");
    apply_benchmark_hwm (server, settings.hwm);

    const int io_timeout_ms = resolve_bench_count ("PERF_STREAM_TIMEOUT_MS", 5000);
    set_sockopt_int (server, ZLINK_OPT_SNDTIMEO, io_timeout_ms, "ZLINK_OPT_SNDTIMEO");
    set_sockopt_int (server, ZLINK_OPT_RCVTIMEO, io_timeout_ms, "ZLINK_OPT_RCVTIMEO");

    if (!setup_tls_server (server, transport)) {
        if (bench_debug_enabled ()) {
            std::cerr << "[multi-stream-server] tls setup failed transport=" << transport
                      << " errno=" << zlink_errno () << std::endl;
        }
        zlink_close (server);
        return 1;
    }

    const std::string endpoint =
      bind_server_endpoint (server, transport, lib_name + "_stream_server");
    if (endpoint.empty ()) {
        if (bench_debug_enabled ()) {
            std::cerr << "[multi-stream-server] bind endpoint failed errno=" << zlink_errno ()
                      << std::endl;
        }
        zlink_close (server);
        return 1;
    }

    perf_stop_requested ().store (false, std::memory_order_release);
    install_signal_handlers ();
    std::cout << "READY," << endpoint << std::endl;
    const size_t msg_size = sizes.front ();
    if (!perf_multi_handshake::wait_for_start_from_stdin (msg_size)) {
        zlink_close (server);
        return 1;
    }
    start_control_stdin_watcher ();
    std::cout << "SERVER_START_READY," << msg_size << std::endl;

    const int rc = run_server_event_loop (server);

    const bench_multi_resource_metrics_t metrics = bench_multi_finish_resource_probe (cpu_start);
    print_server_metrics (lib_name, transport, sizes, metrics);
    zlink_close (server);
    return rc;
}
