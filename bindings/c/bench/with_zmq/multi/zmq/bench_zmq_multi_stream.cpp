#include "bench_zmq_setup.hpp"
#include "bench_multi_resource.hpp"
#include "../../../../perf/multi/common/perf_multi_handshake.hpp"
#include "bench_zmq_message.hpp"
#include "perf_stream_common.hpp"

#include <chrono>
#include <csignal>
#include <array>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace bench_zmq;

namespace
{

static const char *k_pattern = "MULTI_STREAM";

inline void start_control_stdin_watcher ()
{
    std::thread stdin_watcher ([] () {
        std::string line;
        while (std::getline (std::cin, line)) {
            if (line == "STOP" || line == "QUIT") {
                perf_stop_requested ().store (true, std::memory_order_release);
                return;
            }
        }
        perf_stop_requested ().store (true, std::memory_order_release);
    });
    stdin_watcher.detach ();
}

using bench_zmq::message_t;
using clock_t = std::chrono::steady_clock;

// STREAM assigns a five-byte routing ID to each inbound connection.
using route_t = uint64_t;
constexpr size_t route_size = 5;
constexpr size_t prefix_size = perf_stream_common::k_stream_packet_prefix_size;

struct packet_t
{
    std::array<unsigned char, prefix_size> prefix;
    message_t frame;
    size_t filled = 0;
    size_t expected = 0;
};

using stream_connections_t = std::unordered_map<route_t, packet_t>;

int receive_chunk (void *server, message_t &route, message_t &chunk, route_t &id)
{
    if (route.receive (server) < 0)
        return -1;
    if (route.size () != route_size || !route.more () || chunk.receive (server) < 0
        || chunk.more ()) {
        errno = EPROTO;
        return -1;
    }
    id = 0;
    std::memcpy (&id, route.data (), route_size);
    return 0;
}

bool wait_for_connections (void *server,
                           const bench_settings_t &settings,
                           stream_connections_t &connections)
{
    const auto deadline =
      clock_t::now () + std::chrono::milliseconds (settings.connect_ready_timeout_ms);
    connections.reserve (settings.clients);
    message_t route, chunk;
    while (connections.size () < settings.clients) {
        const auto left =
          std::chrono::duration_cast<std::chrono::milliseconds> (deadline - clock_t::now ());
        if (left.count () <= 0
            || !bench_zmq::wait_for_event (server, ZMQ_POLLIN, static_cast<long> (left.count ())))
            return false;
        route_t id;
        if (receive_chunk (server, route, chunk, id) != 0) {
            if (zmq_errno () == EAGAIN || zmq_errno () == EINTR)
                continue;
            return false;
        }
        if (chunk.size () != 0)
            return false;
        if (!connections.try_emplace (id).second)
            connections.erase (id);
    }
    return true;
}

size_t packet_size (const unsigned char *prefix)
{
    const size_t header = perf_stream_common::perf_stream_load_u16_be (prefix);
    const size_t payload = perf_stream_common::perf_stream_load_u32_be (prefix + 2);
    const size_t limit = perf_stream_common::k_stream_max_chunk_size;
    return header <= limit && payload <= limit - header ? prefix_size + header + payload : 0;
}

uint64_t blocked_sends = 0;

bool echo_packet (void *server, route_t route, message_t &frame, clock_t::time_point &stop_deadline)
{
    // A rejected routing frame leaves the packet in hand for the next POLLOUT.
    while (zmq_send (server, &route, route_size, ZMQ_SNDMORE | ZMQ_DONTWAIT) < 0) {
        const int error = zmq_errno ();
        if (error == EHOSTUNREACH)
            return true;
        if (error != EAGAIN && error != EINTR)
            return false;
        ++blocked_sends;
        if (perf_stop_requested ().load (std::memory_order_acquire)) {
            if (stop_deadline == clock_t::time_point::max ())
                stop_deadline = clock_t::now () + std::chrono::seconds (10);
            if (clock_t::now () >= stop_deadline) {
                errno = ETIMEDOUT;
                return false;
            }
        }
        if (!bench_zmq::wait_for_event (server, ZMQ_POLLOUT, perf_aux_poll_wait_ms ()))
            return false;
    }
    return frame.send (server, ZMQ_DONTWAIT) >= 0;
}

bool echo_chunk (void *server,
                 route_t route,
                 message_t &chunk,
                 packet_t &packet,
                 clock_t::time_point &stop_deadline)
{
    const size_t size = chunk.size ();
    const unsigned char *data = chunk.data ();
    if (packet.filled == 0 && size >= prefix_size && packet_size (data) == size)
        return echo_packet (server, route, chunk, stop_deadline);

    // Copy fragments straight into the final message. Keep a scratch prefix
    // only when the length field spans chunks.
    size_t offset = 0;
    while (offset < size) {
        if (packet.expected == 0) {
            if (packet.filled == 0 && size - offset >= prefix_size) {
                packet.expected = packet_size (data + offset);
                if (!packet.expected || !packet.frame.resize (packet.expected))
                    return false;
            } else {
                const size_t take = std::min (prefix_size - packet.filled, size - offset);
                std::memcpy (packet.prefix.data () + packet.filled, data + offset, take);
                packet.filled += take;
                offset += take;
                if (packet.filled < prefix_size)
                    return true;
                packet.expected = packet_size (packet.prefix.data ());
                if (!packet.expected || !packet.frame.resize (packet.expected))
                    return false;
                std::memcpy (packet.frame.data (), packet.prefix.data (), prefix_size);
            }
        }
        const size_t take = std::min (packet.expected - packet.filled, size - offset);
        if (take != 0)
            std::memcpy (packet.frame.data () + packet.filled, data + offset, take);
        packet.filled += take;
        offset += take;
        if (packet.filled == packet.expected) {
            if (!echo_packet (server, route, packet.frame, stop_deadline))
                return false;
            packet.filled = 0;
            packet.expected = 0;
        }
    }
    return true;
}

int run_server_event_loop (void *server, stream_connections_t &connections)
{
    auto stop_deadline = clock_t::time_point::max ();
    message_t route, chunk;
    while (!perf_stop_requested ().load (std::memory_order_acquire)) {
        route_t id;
        if (receive_chunk (server, route, chunk, id) != 0) {
            if (zmq_errno () != EAGAIN && zmq_errno () != EINTR)
                return 1;
            if (!bench_zmq::wait_for_event (server, ZMQ_POLLIN, perf_aux_poll_wait_ms ()))
                return 1;
            continue;
        }
        if (chunk.size () == 0) {
            if (!connections.try_emplace (id).second)
                connections.erase (id);
        } else {
            auto connection = connections.find (id);
            if (connection == connections.end ()
                || !echo_chunk (server, id, chunk, connection->second, stop_deadline))
                return 1;
        }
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

    if (transport != "tcp") {
        std::cout << "UNSUPPORTED," << lib_name << "," << k_pattern << "," << transport
                  << std::endl;
        return 0;
    }

    ctx_guard_t ctx;
    if (!ctx.valid ())
        return 1;
    socket_guard_t socket (ctx.get (), ZMQ_STREAM);
    if (!socket.valid ())
        return 1;
    void *server = socket.get ();
    const bench_multi_cpu_sample_t cpu_start = bench_multi_capture_cpu_sample ();
    const auto settings = resolve_bench_settings ();
    const auto sizes = resolve_bench_msg_sizes (64);

    // Match the zlink STREAM listener's backlog for the same connection bursts.
    const int backlog = argc >= 6 ? std::atoi (argv[5]) : 0;
    if (backlog <= 0 || !set_option (server, ZMQ_BACKLOG, backlog)
        || !set_option (server, ZMQ_STREAM_NOTIFY, 1)
        || !configure_socket (server, settings, false, true))
        return 1;
    int applied_backlog = 0;
    if (!get_option (server, ZMQ_BACKLOG, applied_backlog) || applied_backlog != backlog)
        return 1;
    std::cout << "LIBZMQ_BACKLOG," << applied_backlog << std::endl;

    const auto endpoint = bind_server_endpoint (server, transport, lib_name + "_stream_server");
    if (endpoint.empty ())
        return 1;

    perf_stop_requested ().store (false, std::memory_order_release);
    install_perf_signal_handlers ();
    std::cout << "READY," << endpoint << std::endl;
    const size_t msg_size = sizes.front ();
    stream_connections_t connections;
    if (!perf_multi_handshake::wait_for_start_from_stdin (msg_size)
        || !wait_for_connections (server, settings, connections))
        return 1;
    start_control_stdin_watcher ();
    std::cout << "SERVER_START_READY," << msg_size << std::endl;

    const int rc = run_server_event_loop (server, connections);
    std::cout << "LIBZMQ_STREAM_BLOCKED," << blocked_sends << std::endl;

    const bench_multi_resource_metrics_t metrics = bench_multi_finish_resource_probe (cpu_start);
    print_server_metrics (lib_name, transport, sizes, metrics);
    return rc;
}
