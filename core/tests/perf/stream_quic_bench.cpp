/* SPDX-License-Identifier: MPL-2.0 */

#include "stream_quic_build_info.hpp"
#include "testutil.hpp"

#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
#include "../windows_handle_diagnostics.hpp"
#endif

#include <zlink.h>
#include <msquic.h>

#ifndef _WIN32
#include <openssl/err.h>
#include <openssl/ssl.h>

#include <arpa/inet.h>
#include <dirent.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace
{
#ifdef _WIN32
using bench_socket_t = SOCKET;
using bench_socklen_t = int;
constexpr bench_socket_t invalid_socket = INVALID_SOCKET;
constexpr int control_send_flags = 0;
#else
using bench_socket_t = int;
using bench_socklen_t = socklen_t;
constexpr bench_socket_t invalid_socket = -1;
constexpr int control_send_flags = MSG_NOSIGNAL;
#endif

bool valid_socket (bench_socket_t socket_)
{
    return socket_ != invalid_socket;
}

using clock_type = std::chrono::steady_clock;
using namespace std::chrono_literals;

// Phase deadline = base + per connection: home loopback opened 10,000 QUIC
// connections in 137 s (about 14 ms each, #162 d1), so 10,000 get 270 s and
// small runs keep the old 120 s floor.
constexpr int phase_timeout_base_ms = 120000;
constexpr int phase_timeout_ms_per_connection = 15;
// The control timeout must also allow the other role's fill deadline.
constexpr auto fill_timeout = 90s;
// Allow over 2 KiB of charge per event for 3 events on 10,000 routes.
constexpr uint64_t monitor_hwm_bytes = 64 * 1024 * 1024;
// Core does not expose its listener's MsQuic configuration handle.
constexpr uint64_t server_receive_window_copy = 128 * 1024;
// On resize, MsQuic can retire the externally referenced previous chunk.
// Budget half the receive window for it (msquic/src/core/recv_buffer.c:485-563).
constexpr uint64_t server_retired_receive_chunk_bytes = server_receive_window_copy / 2;
constexpr uint64_t quic_fixed_bytes = 21 * 1024;
// Draft 02-udp-transport.md:172 defines REFUSED as explicit CONNECTION_REFUSED.
// Its V8 row (:268 at e0ad771, :282 in the PM brief) covers live close/send and rejection.
constexpr uint64_t quic_connection_refused = 0x2;

#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
struct shutdown_clock
{
    long long anchor;
    long long frequency;
};

long long qpc ()
{
    LARGE_INTEGER value = {};
    QueryPerformanceCounter (&value);
    return value.QuadPart;
}

void v8_event (int cycle, const char *event, uint64_t value = 0, long long timestamp = qpc ())
{
    std::printf ("v8_event,%lu,%d,%lld,%s,%llu\n", GetCurrentProcessId (), cycle, timestamp, event,
                 static_cast<unsigned long long> (value));
}
#else
using shutdown_clock = clock_type::time_point;
#endif

[[noreturn]] void fail (const char *what)
{
    std::fprintf (stderr, "%s (errno=%d, zlink_errno=%d)\n", what, errno, zlink_errno ());
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    v8_event (0, what);
#endif
    std::exit (1);
}

void check (bool ok, const char *what)
{
    if (!ok)
        fail (what);
}

void quic_check (QUIC_STATUS status, const char *what)
{
    if (QUIC_FAILED (status)) {
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        v8_event (0, what, static_cast<uint32_t> (status));
#endif
        std::fprintf (stderr, "%s (QUIC_STATUS=0x%x)\n", what, unsigned (status));
        std::exit (1);
    }
}

struct options
{
    bool server;
    std::string scenario;
    std::string host = "127.0.0.1";
    std::string cert, key;
    std::string tls_name = "localhost";
    bool tls = false;
    int port = 0x3508;
    int control_port = 0;
    int connections = 10000;
    int server_cap = 0;
    int cycles = 1;
    int seed = 85;
    int timeout_ms = 0;
    int tls_socket_buffer = 0;
    int frame = 16384;
    int sndhwm = 65536;
    int rcvhwm = 65536;
    int batch = 128;
    int io_threads = 1;

    bool pressure () const
    {
        return scenario == "pause-client" || scenario == "pause-server" || scenario == "pause-both";
    }

    bool accepts_refused () const
    {
        return scenario == "term" || scenario == "churn";
    }

    std::string endpoint () const
    {
        return (tls ? "tls://" : "udp://") + host + ":" + std::to_string (port);
    }
};

int positive (const char *s)
{
    char *end = nullptr;
    const long value = std::strtol (s, &end, 10);
    check (end != s && !*end && value > 0 && value <= std::numeric_limits<int>::max (),
           "expected positive integer");
    return static_cast<int> (value);
}

options parse (int argc, char **argv)
{
    check (argc >= 3, "usage: stream_quic_bench server|client churn|handshake|term|limit|cycles|pause-client|pause-server|pause-both [options]");
    options o;
    const std::string role = argv[1];
    o.server = role == "server";
    o.scenario = argv[2];
    check (o.server || role == "client", "invalid role");
    check (o.pressure () || o.scenario == "churn" || o.scenario == "handshake"
             || o.scenario == "term" || o.scenario == "limit" || o.scenario == "cycles",
           "invalid scenario");
    for (int i = 3; i < argc; i += 2) {
        check (i + 1 < argc, "missing option value");
        const std::string name = argv[i];
        const char *value = argv[i + 1];
        if (name == "--host") o.host = value;
        else if (name == "--cert") o.cert = value;
        else if (name == "--key") o.key = value;
        else if (name == "--tls-name") o.tls_name = value;
        else if (name == "--transport") {
            o.tls = std::strcmp (value, "tls") == 0;
            check (o.tls || std::strcmp (value, "quic") == 0, "invalid transport");
        } else if (name == "--port") o.port = positive (value);
        else if (name == "--control-port") o.control_port = positive (value);
        else if (name == "--connections") o.connections = positive (value);
        else if (name == "--server-cap") o.server_cap = positive (value);
        else if (name == "--cycles") o.cycles = positive (value);
        else if (name == "--seed") o.seed = positive (value);
        else if (name == "--timeout-ms") o.timeout_ms = positive (value);
        else if (name == "--tls-socket-buffer") o.tls_socket_buffer = positive (value);
        else if (name == "--frame") o.frame = positive (value);
        else if (name == "--sndhwm") o.sndhwm = positive (value);
        else if (name == "--rcvhwm") o.rcvhwm = positive (value);
        else if (name == "--batch") o.batch = positive (value);
        else if (name == "--io-threads") o.io_threads = positive (value);
        else fail ("unknown option");
    }
    if (!o.control_port)
        o.control_port = o.port + 1;
    check (o.port < 65536 && o.control_port < 65536 && o.port != o.control_port, "invalid ports");
    check (o.connections <= 10000 && ((o.scenario != "churn" && o.scenario != "handshake") || o.connections >= 2)
             && o.frame >= 10 && o.frame <= 65536 && o.frame <= o.sndhwm
             && o.frame <= o.rcvhwm && (o.scenario == "cycles" || o.cycles == 1),
           "invalid connection count, cycle count, or frame/HWM");
    check (!o.server_cap || (o.server && !o.tls && o.accepts_refused ()
                             && o.server_cap < o.connections),
           "--server-cap requires a QUIC term/churn server and a cap below --connections");
    if (!o.server_cap)
        o.server_cap = o.connections;
    if (!o.timeout_ms)
        o.timeout_ms = phase_timeout_base_ms + o.connections * phase_timeout_ms_per_connection;
    check (!o.tls || o.pressure (), "TLS is available for V9");
    check (o.tls || !o.tls_socket_buffer, "--tls-socket-buffer requires TLS");
    check ((!o.server && !o.tls) || !o.cert.empty (), "missing --cert");
    check (!o.server || !o.key.empty (), "missing --key");
#ifdef _WIN32
    if (o.tls) {
        std::fputs ("TLS scenarios are not supported on this platform\n", stderr);
        std::exit (2);
    }
#endif
    return o;
}

sockaddr_in address (const std::string &host, int port)
{
    sockaddr_in addr = {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons (static_cast<uint16_t> (port));
    check (inet_pton (AF_INET, host.c_str (), &addr.sin_addr) == 1, "expected numeric IPv4 address");
    return addr;
}

bench_socket_t socket_at (const sockaddr_in &addr, int type, bool bind_socket)
{
    const bench_socket_t fd = socket (AF_INET, type, 0);
    check (valid_socket (fd), "socket");
    if (bind_socket) {
        const int yes = 1;
        check (setsockopt (fd, SOL_SOCKET, SO_REUSEADDR, as_setsockopt_opt_t (&yes), sizeof yes) == 0, "SO_REUSEADDR");
        check (bind (fd, reinterpret_cast<const sockaddr *> (&addr), sizeof addr) == 0, "bind");
    } else {
        check (connect (fd, reinterpret_cast<const sockaddr *> (&addr), sizeof addr) == 0, "connect");
    }
    return fd;
}

bool readable (bench_socket_t fd, int timeout_ms)
{
    return test_socket_poll_events (fd, timeout_ms) != 0;
}

struct control
{
    bench_socket_t fd;
    explicit control (bench_socket_t fd_) : fd (fd_) {}
    ~control () { close (fd); }

    void write (const std::string &line) const
    {
        const std::string buffer = line + "\n";
        size_t offset = 0;
        while (offset < buffer.size ()) {
            // Fixed control tokens and settings with seven int fields fit in
            // the 512-byte control line limit, so the remaining length fits in int.
            const auto n = send (fd, buffer.data () + offset,
                                 static_cast<int> (buffer.size () - offset), control_send_flags);
            check (n > 0, "write control");
            offset += static_cast<size_t> (n);
        }
    }

    std::string read () const
    {
        std::string line;
        char c;
        while (recv (fd, &c, 1, 0) == 1) {
            if (c == '\n')
                return line;
            check (line.size () < 512, "control line too long");
            line += c;
        }
        fail ("read control");
    }

    void expect (const char *phase) const { check (read () == phase, phase); }

    uint64_t read_count () const
    {
        const auto line = read ();
        char *end = nullptr;
        const auto value = std::strtoull (line.c_str (), &end, 10);
        check (end != line.c_str () && !*end, "expected control count");
        return value;
    }

    uint64_t exchange_bytes (uint64_t sent) const
    {
        write (std::to_string (sent));
        return read_count ();
    }
};

template <typename Step>
bool wait_until (const options &o, Step step)
{
    const auto deadline = clock_type::now () + std::chrono::milliseconds (o.timeout_ms);
    while (!step ()) {
        if (clock_type::now () >= deadline)
            return false;
        std::this_thread::sleep_for (1ms);
    }
    return true;
}

template <typename Step>
void until (const options &o, const char *label, Step step)
{
    check (wait_until (o, step), label);
}

#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
template <typename Step, typename OnFailure>
void until (const options &o, const char *label, Step step, OnFailure on_failure)
{
    if (!wait_until (o, step)) {
        on_failure ();
        fail (label);
    }
}
#endif

unsigned long long ull (uint64_t value) { return static_cast<unsigned long long> (value); }

struct totals
{
    uint64_t sent = 0;
    uint64_t received = 0;
    uint64_t eagain = 0;
    uint64_t writable = 0;
    uint64_t cap_stalls = 0;
    uint64_t blocked_us = 0;
    uint64_t blocked_routes = 0;
    uint64_t send_errors = 0;
};

struct route
{
    zlink_routing_id_t rid = {};
    bool live = true;
    zlink_completion_id_t waiting = 0;
};

std::string key_for (const zlink_routing_id_t &rid)
{
    return std::string (reinterpret_cast<const char *> (rid.data), rid.size);
}

struct core_socket
{
    void *socket;
    void *monitor;
    totals stats;
    uint64_t accepted = 0, ready = 0, disconnected = 0, unmatched = 0;
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    int churn_cycle = 0;
#endif
    std::vector<route> routes;
    std::unordered_map<uint64_t, size_t> pending;
    std::unordered_map<std::string, size_t> by_rid;
    std::unordered_map<std::string, uint32_t> bootstrap;

    core_socket (void *context, const options &o)
    {
        socket = zlink_socket (context, ZLINK_SOCKET_STREAM);
        check (socket != nullptr, "zlink_socket");
        const auto mode = ZLINK_STREAM_RECV_MODE_PACKET;
        check (zlink_set_stream_option (socket, ZLINK_STREAM_OPT_RECV_MODE, &mode, sizeof mode)
                 == ZLINK_CONFIG_OK, "PACKET mode");
        const uint64_t shwm = o.sndhwm, rhwm = o.rcvhwm;
        const int linger = 100;
        set (ZLINK_OPT_LINGER, &linger, sizeof linger);
        set (ZLINK_OPT_SNDHWM, &shwm, sizeof shwm);
        set (ZLINK_OPT_RCVHWM, &rhwm, sizeof rhwm);
        if (o.tls_socket_buffer) {
            set (ZLINK_OPT_SNDBUF, &o.tls_socket_buffer, sizeof o.tls_socket_buffer);
            set (ZLINK_OPT_RCVBUF, &o.tls_socket_buffer, sizeof o.tls_socket_buffer);
        }
        set (ZLINK_OPT_TLS_CERT, o.cert.data (), o.cert.size ());
        set (ZLINK_OPT_TLS_KEY, o.key.data (), o.key.size ());
        if (!o.tls)
            check (zlink_set_stream_option (socket, ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS,
                                            &o.server_cap, sizeof o.server_cap)
                     == ZLINK_CONFIG_OK, "UDP_MAX_CONNECTIONS");
        zlink_socket_monitor_open_options_t m = {};
        m.monitor_hwm_bytes = monitor_hwm_bytes;
        m.events = ZLINK_EVENT_ACCEPTED | ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
        monitor = zlink_socket_monitor_open (socket, &m);
        check (monitor != nullptr, "zlink_socket_monitor_open");
    }

    ~core_socket ()
    {
        close_socket ();
        close_monitor ();
    }

    void close_monitor ()
    {
        if (monitor)
            check (zlink_monitor_close (&monitor) == ZLINK_CLOSE_OK, "zlink_monitor_close");
    }

    void set (zlink_option_t option, const void *value, size_t size)
    {
        check (zlink_set_option (socket, option, value, size) == ZLINK_CONFIG_OK, "zlink_set_option");
    }

    void close_socket ()
    {
        if (socket) {
            check (zlink_close (socket) == ZLINK_CLOSE_OK, "zlink_close");
            socket = nullptr;
        }
    }

    void events ()
    {
        zlink_monitor_event_t event = {};
        for (;;) {
            const auto rc = zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
            if (rc == ZLINK_RECV_NO_DATA || rc == ZLINK_RECV_TERMINATED)
                return;
            check (rc == ZLINK_RECV_OK, "zlink_socket_monitor_recv");
            if (event.event == ZLINK_EVENT_ACCEPTED) {
                ++accepted;
                if (!event.connection_id || !pending.emplace (event.connection_id, SIZE_MAX).second)
                    ++unmatched;
            } else if (event.event == ZLINK_EVENT_CONNECTION_READY
                       && (event.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE)) {
                ++ready;
                auto found = pending.find (event.connection_id);
                if (found == pending.end () || found->second != SIZE_MAX)
                    ++unmatched;
                else
                    found->second = routes.size ();
                const auto key = key_for (event.routing_id);
                if (!by_rid.emplace (key, routes.size ()).second)
                    ++unmatched;
                routes.emplace_back ();
                routes.back ().rid = event.routing_id;
            } else if (event.event == ZLINK_EVENT_DISCONNECTED && event.routing_id.size) {
                ++disconnected;
                const auto found = by_rid.find (key_for (event.routing_id));
                const auto id = pending.find (event.connection_id);
                if (found == by_rid.end () || id == pending.end () || id->second != found->second) {
                    ++unmatched;
                    continue;
                }
                routes[found->second].live = false;
                by_rid.erase (found);
                if (id != pending.end ())
                    pending.erase (id);
            }
        }
    }

    void print_monitor_counts (int cycle, size_t expected_ready, size_t expected_disconnected) const
    {
        std::printf ("monitor_counts,%d,%llu,%zu,%zu,%llu,%llu,%llu,%llu\n", cycle,
                     ull (monitor_hwm_bytes), expected_ready,
                     expected_disconnected, ull (accepted),
                     ull (ready),
                     ull (disconnected),
                     ull (unmatched));
    }

    void drain (bool opening = false)
    {
        // Bound one pass so a busy receiver cannot starve completions.
        for (size_t i = 0; i < 4096; ++i) {
            const zlink_routing_id_t *rid = nullptr;
            zlink_msg_t header, body;
            check (zlink_msg_init (&header) == 0 && zlink_msg_init (&body) == 0, "zlink_msg_init");
            const auto rc = zlink_stream_recv_packet (socket, &rid, &header, &body,
                                                     ZLINK_RECV_FLAGS_DONTWAIT);
            if (rc == ZLINK_RECV_NO_DATA) {
                zlink_msg_close (&header);
                zlink_msg_close (&body);
                return;
            }
            check (rc == ZLINK_RECV_OK, "zlink_stream_recv_packet");
            const auto bytes = 6 + zlink_msg_size (&header) + zlink_msg_size (&body);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            if (churn_cycle && !opening && !stats.received)
                v8_event (churn_cycle, "first_rx", bytes);
#endif
            stats.received += bytes;
            if (opening) {
                uint32_t index;
                check (zlink_msg_size (&header) == 0 && zlink_msg_size (&body) == sizeof index,
                       "invalid bootstrap packet");
                std::memcpy (&index, zlink_msg_data (&body), sizeof index);
                check (bootstrap.emplace (key_for (*rid), ntohl (index)).second,
                       "duplicate bootstrap packet");
            }
            zlink_msg_close (&header);
            zlink_msg_close (&body);
        }
    }

    void completions ()
    {
        for (;;) {
            zlink_completion_t c = {};
            c.struct_size = sizeof c;
            const auto rc = zlink_completion_recv (socket, &c, ZLINK_RECV_FLAGS_DONTWAIT);
            if (rc == ZLINK_RECV_NO_DATA)
                return;
            check (rc == ZLINK_RECV_OK && c.kind == ZLINK_COMPLETION_WRITABLE,
                   "zlink_completion_recv");
            const auto it = by_rid.find (key_for (c.peer_rid));
            if (it != by_rid.end ()) {
                auto &r = routes[it->second];
                check (r.waiting == c.completion_id, "WRITABLE token mismatch");
                r.waiting = 0;
            }
            if (c.send_result == ZLINK_SEND_ADMITTED)
                ++stats.writable;
            zlink_completion_close (&c);
        }
    }

    void send_frame (route &r, const std::vector<uint8_t> &frame)
    {
        if (!r.live || r.waiting)
            return;
        zlink_msg_t msg;
        check (zlink_msg_init_size (&msg, frame.size ()) == 0, "zlink_msg_init_size");
        std::memcpy (zlink_msg_data (&msg), frame.data (), frame.size ());
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        const auto first_submit = churn_cycle && !stats.sent ? qpc () : 0;
#endif
        const auto rc = zlink_send_rid (socket, &r.rid, &msg, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                        nullptr, &r.waiting);
        const int err = zlink_errno ();
        zlink_msg_close (&msg);
        if (rc == ZLINK_SUBMIT_OK) {
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            if (first_submit)
                v8_event (churn_cycle, "first_tx_submit", frame.size (), first_submit);
#endif
            stats.sent += frame.size ();
        } else if (rc == ZLINK_SUBMIT_BACKPRESSURED && err == EAGAIN) {
            check (r.waiting != 0, "missing WRITABLE token");
            ++stats.eagain;
        } else if (rc != ZLINK_SUBMIT_NOT_CONNECTED && rc != ZLINK_SUBMIT_NOT_FOUND) {
            ++stats.send_errors;
        }
    }
};

void *context_for (const options &o)
{
    void *ctx = zlink_ctx_new ();
    check (ctx != nullptr, "zlink_ctx_new");
    check (zlink_ctx_set (ctx, ZLINK_IO_THREADS, o.io_threads) == ZLINK_CONFIG_OK, "ZLINK_IO_THREADS");
    return ctx;
}

std::vector<uint8_t> packet (int size, uint32_t index = 0)
{
    std::vector<uint8_t> data (size, 0x85);
    data[0] = data[1] = 0;
    const uint32_t body_size = htonl (static_cast<uint32_t> (size - 6));
    std::memcpy (data.data () + 2, &body_size, sizeof body_size);
    const uint32_t index_be = htonl (index);
    std::memcpy (data.data () + 6, &index_be, sizeof index_be);
    return data;
}

struct quic_shutdown_trace
{
    int cycle;
    shutdown_clock start;
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    const QUIC_API_TABLE *api;
    size_t normal_count;
    size_t batch;
    mutable std::atomic<bool> first_connected_transport_failure{false};
#endif
};

struct quic_peer
{
    HQUIC connection = nullptr, stream = nullptr;
    std::atomic<bool> connected{false}, stopped{false}, closing{false};
    bool refused = false; // Written by MsQuic and read after stopped is published.
    std::atomic<QUIC_STATUS> stream_status{QUIC_STATUS_PENDING};
    std::atomic<unsigned> outstanding{0};
    std::atomic<uint64_t> received{0}, canceled{0};
    bool blocked = false;
    uint64_t flow_blocked_us = 0;
    const quic_shutdown_trace *shutdown_trace = nullptr;
    size_t peer_index = 0;
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    std::atomic<long long> *first_rx = nullptr;
    int churn_cycle = 0;

    void print_failure_peer (const quic_shutdown_trace &trace,
                             long long timestamp,
                             const char *reason,
                             const char *local = "",
                             const char *remote = "") const
    {
        const auto first =
          peer_index < trace.normal_count ? peer_index / trace.batch * trace.batch : peer_index;
        const auto end = peer_index < trace.normal_count
                           ? std::min (first + trace.batch, trace.normal_count)
                           : peer_index + 1;
        std::printf ("v8_failure_peer,%lu,%d,%lld,%zu,%zu,%zu,%s,%s,%s\n", GetCurrentProcessId (),
                     trace.cycle, timestamp, peer_index, first, end, local, remote, reason);
    }

    void record_failure_tuple (const quic_shutdown_trace &trace,
                               long long timestamp,
                               const char *reason) const
    {
        const auto get_address = [&] (uint32_t param) {
            QUIC_ADDR address = {};
            QUIC_ADDR_STR formatted = {};
            uint32_t size = sizeof address;
            if (QUIC_SUCCEEDED (trace.api->GetParam (connection, param, &size, &address)))
                QuicAddrToString (&address, &formatted);
            return formatted;
        };
        const auto local = get_address (QUIC_PARAM_CONN_LOCAL_ADDRESS);
        const auto remote = get_address (QUIC_PARAM_CONN_REMOTE_ADDRESS);
        print_failure_peer (trace, timestamp, reason, local.Address, remote.Address);
    }
#endif

    void record_shutdown (const QUIC_CONNECTION_EVENT &event)
    {
        if (!shutdown_trace)
            return;

#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        const auto timestamp = qpc ();
        const auto elapsed = timestamp - shutdown_trace->start.anchor;
        const auto frequency = shutdown_trace->start.frequency;
        const auto us = elapsed / frequency * 1000000 + elapsed % frequency * 1000000 / frequency;
#else
        const auto us = std::chrono::duration_cast<std::chrono::microseconds> (
          clock_type::now () - shutdown_trace->start).count ();
#endif
        const char *reason = "complete";
        char status[11] = {}, error_code[19] = {};
        if (event.Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_TRANSPORT) {
            reason = "transport";
            std::snprintf (status, sizeof status, "0x%08x",
                           unsigned (event.SHUTDOWN_INITIATED_BY_TRANSPORT.Status));
            std::snprintf (error_code, sizeof error_code, "0x%llx",
                           ull (event.SHUTDOWN_INITIATED_BY_TRANSPORT.ErrorCode));
        } else if (event.Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_PEER) {
            reason = "peer";
            std::snprintf (error_code, sizeof error_code, "0x%llx",
                           ull (event.SHUTDOWN_INITIATED_BY_PEER.ErrorCode));
        }

        std::printf ("quic_shutdown,%d,%zu,%llu,%d,%s,%s,%s\n",
                     shutdown_trace->cycle, peer_index, ull (us), int (connected.load ()),
                     reason, status, error_code);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        if (!connected
            || (event.Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_TRANSPORT && !closing
                && !shutdown_trace->first_connected_transport_failure.exchange (true)))
            record_failure_tuple (*shutdown_trace, timestamp, reason);
#endif
        // Subsequent callbacks on this connection must preserve its first reason.
        shutdown_trace = nullptr;
    }

    static QUIC_STATUS QUIC_API on_connection (HQUIC, void *context, QUIC_CONNECTION_EVENT *e)
    {
        auto &p = *static_cast<quic_peer *> (context);
        if (e->Type == QUIC_CONNECTION_EVENT_CONNECTED)
            p.connected = true;
        else if (e->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE) {
            p.record_shutdown (*e);
            p.stopped = true;
        } else if (e->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_TRANSPORT) {
            const auto &shutdown = e->SHUTDOWN_INITIATED_BY_TRANSPORT;
            p.refused = !p.connected && shutdown.Status == QUIC_STATUS_CONNECTION_REFUSED
                        && shutdown.ErrorCode == quic_connection_refused;
            p.record_shutdown (*e);
        } else if (e->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_PEER) {
            p.record_shutdown (*e);
        }
        return QUIC_STATUS_SUCCESS;
    }

    static QUIC_STATUS QUIC_API on_stream (HQUIC, void *context, QUIC_STREAM_EVENT *e)
    {
        auto &p = *static_cast<quic_peer *> (context);
        switch (e->Type) {
            case QUIC_STREAM_EVENT_START_COMPLETE:
                p.stream_status = e->START_COMPLETE.Status;
                break;
            case QUIC_STREAM_EVENT_RECEIVE:
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
                if (p.first_rx && !p.first_rx->load (std::memory_order_relaxed)
                    && e->RECEIVE.TotalBufferLength) {
                    long long unset = 0;
                    const auto timestamp = qpc ();
                    if (p.first_rx->compare_exchange_strong (unset, timestamp))
                        std::printf ("v8_event,%lu,%d,%lld,first_rx,%llu\n", GetCurrentProcessId (),
                                     p.churn_cycle, timestamp, ull (e->RECEIVE.TotalBufferLength));
                }
#endif
                p.received += e->RECEIVE.TotalBufferLength;
                break;
            case QUIC_STREAM_EVENT_SEND_COMPLETE:
                if (e->SEND_COMPLETE.Canceled)
                    ++p.canceled;
                --p.outstanding;
                break;
            default:
                break;
        }
        return QUIC_STATUS_SUCCESS;
    }
};

struct quic_client
{
    const QUIC_API_TABLE *api = nullptr;
    HQUIC registration = nullptr, config = nullptr;

    explicit quic_client (const options &o)
    {
        quic_check (MsQuicOpen2 (&api), "MsQuicOpen2");
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        print_windows_handle_types ("api_open", test_process_handle_count ());
#endif
        const QUIC_REGISTRATION_CONFIG name = {"stream-quic-bench", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
        quic_check (api->RegistrationOpen (&name, &registration), "RegistrationOpen");
        QUIC_SETTINGS settings = {};
        uint32_t settings_size = sizeof settings;
        quic_check (api->GetParam (nullptr, QUIC_PARAM_GLOBAL_SETTINGS, &settings_size, &settings),
                    "get QUIC default settings");
        settings.IsSetFlags = 0;
        // Keep early batches alive while later batches open.
        settings.IsSet.KeepAliveIntervalMs = TRUE;
        settings.KeepAliveIntervalMs = static_cast<uint32_t> (settings.IdleTimeoutMs / 3);
        settings.IsSet.DatagramReceiveEnabled = TRUE;
        settings.DatagramReceiveEnabled = TRUE;
        settings.IsSet.SendBufferingEnabled = TRUE;
        settings.SendBufferingEnabled = FALSE;
        settings.IsSet.StreamRecvWindowDefault = TRUE;
        settings.StreamRecvWindowDefault = o.rcvhwm;
        settings.IsSet.ConnFlowControlWindow = TRUE;
        settings.ConnFlowControlWindow = o.rcvhwm;
        uint8_t name_bytes[] = "zlink-stream/1";
        // Additional ALPNs make the handshake ClientHello span datagrams.
        // Only zlink-stream/1 is shared with the listener.
        std::array<std::array<uint8_t, QUIC_MAX_ALPN_LENGTH>, 6> padding = {};
        std::vector<QUIC_BUFFER> alpns{{sizeof name_bytes - 1, name_bytes}};
        if (o.scenario == "handshake") {
            for (size_t i = 0; i < padding.size (); ++i) {
                padding[i].fill (static_cast<uint8_t> ('a' + i));
                alpns.push_back ({static_cast<uint32_t> (padding[i].size ()), padding[i].data ()});
            }
        }
        // The primary ALPN and at most six padding ALPNs fit in uint32_t.
        quic_check (api->ConfigurationOpen (registration, alpns.data (),
                                            static_cast<uint32_t> (alpns.size ()),
                                            &settings, sizeof settings,
                                            nullptr, &config), "ConfigurationOpen");
        QUIC_CREDENTIAL_CONFIG credentials = {};
        credentials.Flags = QUIC_CREDENTIAL_FLAG_CLIENT | QUIC_CREDENTIAL_FLAG_NO_CERTIFICATE_VALIDATION;
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        print_windows_handle_types ("client_before_credentials", test_process_handle_count ());
#endif
        quic_check (api->ConfigurationLoadCredential (config, &credentials), "ConfigurationLoadCredential");
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        print_windows_handle_types ("client_credentials_loaded", test_process_handle_count ());
#endif
    }

    ~quic_client ()
    {
        api->ConfigurationClose (config);
        api->RegistrationClose (registration);
        MsQuicClose (api);
    }

    void open (quic_peer &p, const std::string &host, int port,
               const quic_shutdown_trace *trace, size_t index)
    {
        p.shutdown_trace = trace;
        p.peer_index = index;
        quic_check (api->ConnectionOpen (registration, quic_peer::on_connection, &p, &p.connection),
                    "ConnectionOpen");
        quic_check (api->ConnectionStart (p.connection, config, QUIC_ADDRESS_FAMILY_INET,
                                          host.c_str (), static_cast<uint16_t> (port)),
                    "ConnectionStart");
    }

    void open_stream (quic_peer &p)
    {
        quic_check (api->StreamOpen (p.connection, QUIC_STREAM_OPEN_FLAG_NONE, quic_peer::on_stream,
                                     &p, &p.stream), "StreamOpen");
        quic_check (api->StreamStart (p.stream, QUIC_STREAM_START_FLAG_IMMEDIATE), "StreamStart");
    }

    void shutdown (quic_peer &p)
    {
        if (!p.closing.exchange (true))
            api->ConnectionShutdown (p.connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
    }

    void close_peer (quic_peer &p)
    {
        if (p.stream)
            api->StreamClose (p.stream);
        api->ConnectionClose (p.connection);
        check (p.outstanding == 0, "send buffers still owned by MsQuic");
    }

    void send_frame (quic_peer &p, QUIC_BUFFER &buffer, unsigned depth, totals &stats)
    {
        if (p.stopped || p.closing)
            return;
        if (p.outstanding.load () >= depth) {
            if (!p.blocked) {
                p.blocked = true;
                ++stats.cap_stalls;
            }
            return;
        }
        p.blocked = false;
        ++p.outstanding;
        const auto rc = api->StreamSend (p.stream, &buffer, 1, QUIC_SEND_FLAG_NONE, nullptr);
        if (QUIC_SUCCEEDED (rc)) {
            stats.sent += buffer.Length;
        } else {
            --p.outstanding;
            if (rc != QUIC_STATUS_INVALID_STATE && rc != QUIC_STATUS_ABORTED)
                ++stats.send_errors;
        }
    }

    uint64_t blocked_us (quic_peer &p)
    {
        QUIC_STREAM_STATISTICS stats = {};
        uint32_t size = sizeof stats;
        quic_check (api->GetParam (p.stream, QUIC_PARAM_STREAM_STATISTICS, &size, &stats),
                    "QUIC_PARAM_STREAM_STATISTICS");
        return stats.StreamBlockedByFlowControlUs + stats.ConnBlockedByFlowControlUs;
    }
};

using counters = std::array<uint64_t, QUIC_PERF_COUNTER_MAX>;

counters quic_counters (const QUIC_API_TABLE *api)
{
    counters values = {};
    if (api) {
        uint32_t size = static_cast<uint32_t> (values.size () * sizeof (uint64_t));
        quic_check (api->GetParam (nullptr, QUIC_PARAM_GLOBAL_PERF_COUNTERS, &size, values.data ()),
                    "QUIC_PARAM_GLOBAL_PERF_COUNTERS");
    }
    return values;
}

uint64_t elapsed_ms (clock_type::time_point from)
{
    return std::chrono::duration_cast<std::chrono::milliseconds> (clock_type::now () - from).count ();
}

struct sampler
{
    const QUIC_API_TABLE *api;
    const options &o;
    const clock_type::time_point start = clock_type::now ();
    clock_type::time_point next = start;

    void sample (const char *phase, int cycle, size_t in_use, uint64_t opening_ready = 0)
    {
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        const auto sample_qpc = qpc ();
#endif
        const auto c = quic_counters (api);
        const uint64_t proposed = uint64_t (o.connections) * (65536 + 65536 + 21 * 1024);
        const uint64_t configured = uint64_t (o.connections)
          * (server_receive_window_copy + server_retired_receive_chunk_bytes
             + o.rcvhwm + o.sndhwm + quic_fixed_bytes);
        std::printf ("sample,%d,%s,%llu,%zu,%zu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu\n",
                     cycle, phase, ull (elapsed_ms (start)), in_use, test_process_handle_count (),
                     ull (test_process_resident_kib ()),
                     ull (test_process_peak_resident_kib ()),
                     ull (c[QUIC_PERF_COUNTER_CONN_ACTIVE]), ull (c[QUIC_PERF_COUNTER_CONN_CONNECTED]),
                     ull (c[QUIC_PERF_COUNTER_STRM_ACTIVE]), ull (c[QUIC_PERF_COUNTER_CONN_APP_REJECT]),
                     ull (c[QUIC_PERF_COUNTER_CONN_HANDSHAKE_FAIL]),
                     ull (o.pressure () && !o.tls ? proposed : 0),
                     ull (o.server && o.pressure () && !o.tls ? configured : 0), ull (opening_ready));
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        std::printf (
          "v8_counters,%lu,%d,%lld,%s,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu\n",
          GetCurrentProcessId (), cycle, sample_qpc, phase,
          ull (c[QUIC_PERF_COUNTER_CONN_LOAD_REJECT]), ull (c[QUIC_PERF_COUNTER_UDP_RECV]),
          ull (c[QUIC_PERF_COUNTER_UDP_SEND]), ull (c[QUIC_PERF_COUNTER_UDP_RECV_BYTES]),
          ull (c[QUIC_PERF_COUNTER_UDP_SEND_BYTES]), ull (c[QUIC_PERF_COUNTER_PKTS_DROPPED]),
          ull (c[QUIC_PERF_COUNTER_SEND_STATELESS_RESET]),
          ull (c[QUIC_PERF_COUNTER_SEND_STATELESS_RETRY]),
          ull (c[QUIC_PERF_COUNTER_APP_SEND_BYTES]), ull (c[QUIC_PERF_COUNTER_APP_RECV_BYTES]));
#endif
        next = clock_type::now () + 1s;
    }

    void tick (const char *phase, int cycle, size_t in_use, uint64_t opening_ready = 0)
    {
        if (clock_type::now () >= next)
            sample (phase, cycle, in_use, opening_ready);
    }

};

void print_totals (int cycle, const char *direction, const totals &t, uint64_t resumed,
                   uint64_t canceled = 0)
{
    std::printf ("traffic,%d,%s,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu\n",
                 cycle, direction, ull (t.sent), ull (t.received - resumed), ull (resumed),
                 ull (t.eagain), ull (t.writable), ull (t.cap_stalls), ull (t.blocked_us),
                 ull (t.blocked_routes), ull (t.send_errors), ull (canceled));
}

template <typename IsOpen>
std::vector<int> close_order (const options &o, IsOpen is_open)
{
    std::vector<int> order (o.connections);
    std::iota (order.begin (), order.end (), 0);
    std::mt19937 random (o.seed);
    // Apply the same shuffle on both hosts even if their standard libraries differ.
    for (size_t remaining = order.size (); remaining > 1; --remaining)
        std::swap (order[remaining - 1], order[random () % remaining]);
    order.erase (std::remove_if (order.begin (), order.end (),
                                 [&] (int i) { return !is_open (i); }), order.end ());
    return order;
}

size_t shared_closes (size_t count)
{
    return std::max (size_t (1), count / 10);
}

template <typename Fill, typename BeforeResume, typename Drain, typename InUse>
void phase_fill (const options &o, const control &ctl, const char *role, int cycle, sampler &samples,
                 totals &t, bool sends, const Fill &fill, const BeforeResume &before_resume,
                 const Drain &drain, const InUse &in_use)
{
    samples.sample ("fill_start", cycle, in_use ());
    const size_t expected = sends ? o.connections : 0;
    const auto deadline = clock_type::now () + fill_timeout;
    for (;;) {
        fill ();
        samples.tick ("fill", cycle, in_use ());
        if (t.blocked_routes == expected || clock_type::now () >= deadline)
            break;
        std::this_thread::sleep_for (1ms);
    }
    const bool complete = t.blocked_routes == expected;
    std::printf ("fill,%d,%s,%llu,%zu,%s\n", cycle, role, ull (t.blocked_routes),
                 expected, complete ? "complete" : "timeout");
    ctl.write (complete ? "fill-complete" : "fill-timeout");
    const auto peer = ctl.read ();
    before_resume ();
    samples.sample ("fill_end", cycle, in_use ());
    // Keep both peers connected and paused until both fill_end observations finish.
    const auto wanted = ctl.exchange_bytes (t.sent);
    if (!complete || peer != "fill-complete") {
        print_totals (cycle, role, t, 0);
        std::fputs ("V9 fill did not block every sending route\n", stderr);
        std::exit (1);
    }
    const auto before = t.received;
    until (o, "V9 drain did not match admitted bytes", [&] {
        drain ();
        check (t.received <= wanted, "received more bytes than admitted");
        samples.tick ("drain", cycle, in_use ());
        return t.received == wanted;
    });
    print_totals (cycle, role, t, t.received - before);
    check (t.send_errors == 0, "V9 send errors");
}

void print_server_tls_buffers (const options &o);

uint64_t shutdown_context (const options &o, core_socket &server, void *ctx, bool live)
{
    const auto start = clock_type::now ();
    if (!live) {
        server.close_socket ();
        server.close_monitor ();
    }
    std::atomic<bool> done{false};
    std::thread termination ([&] {
        check (zlink_ctx_term (ctx) == ZLINK_CLOSE_OK, "zlink_ctx_term");
        done = true;
    });
    if (live) {
        until (o, "context did not interrupt live socket", [&] {
            const zlink_routing_id_t *rid = nullptr;
            zlink_msg_t header, body;
            check (zlink_msg_init (&header) == 0 && zlink_msg_init (&body) == 0, "zlink_msg_init");
            const auto rc = zlink_stream_recv_packet (server.socket, &rid, &header, &body,
                                                      ZLINK_RECV_FLAGS_DONTWAIT);
            zlink_msg_close (&header);
            zlink_msg_close (&body);
            check (rc == ZLINK_RECV_TERMINATED || rc == ZLINK_RECV_NO_DATA,
                   "unexpected receive while terminating");
            return rc == ZLINK_RECV_TERMINATED;
        });
        server.close_monitor ();
        server.close_socket ();
    }
    until (o, "context did not finish terminating", [&] { return done.load (); });
    termination.join ();
    return elapsed_ms (start);
}

void run_server (const options &o, const control &ctl, sampler &samples)
{
    void *ctx = context_for (o);
    core_socket server (ctx, o);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    print_windows_handle_types ("server_before_bind", test_process_handle_count ());
#endif
    check (zlink_bind (server.socket, o.endpoint ().c_str ()) == ZLINK_BIND_OK, "zlink_bind");
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    v8_event (0, "bind_complete", o.port);
    print_windows_handle_types ("listener_open", test_process_handle_count ());
#endif
    const auto frame = packet (o.frame);
    const bool handshake = o.scenario == "handshake";
    const bool churn = o.scenario == "churn";
    const auto target = static_cast<size_t> (o.connections - handshake);
    uint64_t close_ms = 0;
    for (int cycle = 1; cycle <= o.cycles; ++cycle) {
        samples.sample ("idle", cycle, server.by_rid.size ());
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        const auto go_qpc = qpc ();
#endif
        ctl.write ("go");
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        v8_event (cycle, "go_sent", 0, go_qpc);
#endif
        size_t count = target;
        bool have_count = !o.accepts_refused ();
        const bool opened = wait_until (o, [&] {
            server.events ();
            server.drain (true);
            samples.tick ("opening", cycle, server.by_rid.size (), server.ready);
            if (!have_count && readable (ctl.fd, 0)) {
                const auto connected = ctl.read_count ();
                check (connected > 0 && connected <= target, "invalid live connection count");
                count = static_cast<size_t> (connected);
                have_count = true;
            }
            return have_count && server.bootstrap.size () == count && server.by_rid.size () == count;
        });
        server.events ();
        if (!opened || server.accepted != count || server.ready != count
            || server.unmatched != 0) {
            samples.sample ("open_failed", cycle, server.by_rid.size (), server.ready);
            server.print_monitor_counts (cycle, count, 0);
            std::fprintf (stderr, "opening evidence incomplete: bootstrap=%zu expected=%zu\n",
                          server.bootstrap.size (), count);
            fail ("could not verify opening connections and monitor events");
        }
        std::vector<size_t> by_index (target, SIZE_MAX);
        for (size_t i = 0; i < server.routes.size (); ++i) {
            const auto it = server.bootstrap.find (key_for (server.routes[i].rid));
            check (it != server.bootstrap.end () && it->second < target
                     && by_index[it->second] == SIZE_MAX, "invalid bootstrap index");
            by_index[it->second] = i;
        }
        const auto order = churn ? close_order (o, [&] (int i) { return by_index[i] != SIZE_MAX; })
                                 : std::vector<int> ();
        server.stats = {};
        samples.sample ("open", cycle, count, server.ready);
        const auto rejects = quic_counters (samples.api)[QUIC_PERF_COUNTER_CONN_APP_REJECT];
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        const auto open_qpc = qpc ();
#endif
        ctl.write ("open");
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        v8_event (cycle, "open_sent", server.ready, open_qpc);
        server.churn_cycle = churn ? cycle : 0;
        const auto churn_progress = [&] (const char *phase) {
            std::printf ("v8_churn,%lu,%d,%lld,%s,%llu,%llu,%llu,%llu,%llu\n",
                         GetCurrentProcessId (), cycle, qpc (), phase, ull (server.stats.sent),
                         ull (server.stats.received), ull (server.stats.writable),
                         ull (server.stats.eagain), ull (server.stats.send_errors));
        };
#endif
        auto close_start = clock_type::now ();
        const auto churn_transfer = [&] {
            server.events ();
            server.drain ();
            server.completions ();
            for (auto &r : server.routes)
                server.send_frame (r, frame);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            if (clock_type::now () >= samples.next)
                churn_progress ("traffic");
#endif
            samples.tick ("churn", cycle, server.by_rid.size ());
        };
        if (handshake) {
            ctl.expect ("server-flight-held");
            until (o, "held connection not visible at server", [&] {
                server.events ();
                return quic_counters (samples.api)[QUIC_PERF_COUNTER_CONN_ACTIVE]
                       == size_t (o.connections);
            });
            samples.sample ("handshake_held", cycle, server.by_rid.size ());
            check (server.ready == count && server.by_rid.size () == count,
                   "READY changed while server flight was held");
            close_ms = shutdown_context (o, server, ctx, false);
            ctx = nullptr;
            ctl.write ("listener-stopped");
        } else if (o.scenario == "limit") {
            ctl.expect ("overflow-closed");
            server.events ();
            check (server.ready == count && server.accepted == count
                     && quic_counters (samples.api)[QUIC_PERF_COUNTER_CONN_APP_REJECT] == rejects + 1,
                   "cap did not reject exactly one excess connection");
            ctl.write ("close");
        } else if (churn) {
            until (
              o, "no client traffic before churn",
              [&] {
                  churn_transfer ();
                  return server.stats.received > 0;
              }
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
              ,
              [&] {
                  churn_progress ("receive_deadline");
                  samples.sample ("churn_failed", cycle, server.by_rid.size ());
              }
#endif
            );
            ctl.write ("churn-close");
            ctl.expect ("churn-close");
            close_start = clock_type::now ();
            const size_t shared = shared_closes (count);
            size_t shared_already_closed = 0;
            const auto disconnect = [&](route &r, bool overlap) {
                const auto rc = zlink_disconnect_rid (server.socket, &r.rid);
                check (rc == ZLINK_CONNECT_OK || (overlap && rc == ZLINK_CONNECT_NOT_FOUND),
                       "server RID disconnect");
                shared_already_closed += rc == ZLINK_CONNECT_NOT_FOUND;
                r.live = false;
            };
            for (size_t i = 0; i < shared; ++i)
                disconnect (server.routes[by_index[order[i]]], true);
            const size_t end = (count + shared) / 2;
            size_t next = shared;
            until (o, "server churn incomplete", [&] {
                churn_transfer ();
                const size_t due = std::min (end, shared + size_t (elapsed_ms (close_start) / 5 + 1) * o.batch);
                for (; next < due; ++next) {
                    auto &r = server.routes[by_index[order[next]]];
                    check (r.live, "server-owned churn connection closed early");
                    disconnect (r, false);
                }
                return next == end;
            });
            std::printf ("churn_shared,%d,%zu,%zu\n", cycle, shared, shared_already_closed);
        } else if (o.scenario == "term") {
            close_ms = shutdown_context (o, server, ctx, true);
            ctx = nullptr;
        } else if (o.pressure ()) {
            const bool sends = o.scenario != "pause-server";
            const auto fill = [&] {
                server.completions ();
                if (sends) {
                    server.stats.blocked_routes = 0;
                    for (auto &r : server.routes) {
                        server.stats.blocked_routes += r.waiting != 0;
                        server.send_frame (r, frame);
                    }
                }
            };
            const auto observe_receive_queue = [&] {
                if (o.scenario != "pause-client") {
                    zlink_monitor_status_t status = {};
                    check (zlink_monitor_status (server.monitor, &status) == ZLINK_CONFIG_OK,
                           "Core STREAM monitor status");
                    std::printf ("server_receive_queue,%d,%llu,%llu,per_route_unavailable\n",
                                 cycle, ull (status.rcv_bytes_in_flight),
                                 ull (status.auto_hwm_applied_rcvhwm_bytes));
                }
                if (o.tls)
                    print_server_tls_buffers (o);
            };
            const auto drain = [&] {
                server.events ();
                server.drain ();
                server.completions ();
            };
            ctl.expect ("fill-ready");
            ctl.write ("fill");
            phase_fill (o, ctl, "server", cycle, samples, server.stats, sends, fill, observe_receive_queue, drain,
                        [&] { return server.by_rid.size (); });
            // In the outbound-only case the byte drain is empty. Wait for
            // the paused peer to receive its admitted bytes before closing.
            ctl.expect ("drained");
            until (o, "outbound WRITABLE not delivered after resume", [&] {
                server.completions ();
                return server.stats.writable == server.stats.eagain;
            });
            std::printf ("resume,%d,server,%llu\n", cycle, ull (server.stats.writable));
            check (!sends || (server.stats.sent > 0 && server.stats.eagain > 0),
                   "outbound fill needs both accepted data and EAGAIN");
            ctl.write ("close");
        }
        if (ctx) {
            if (!churn)
                close_start = clock_type::now ();
            bool client_closed = false;
            const bool closed = wait_until (o, [&] {
                if (!client_closed && readable (ctl.fd, 0)) {
                    ctl.expect ("closed");
                    client_closed = true;
                }
                if (churn && !server.by_rid.empty ())
                    churn_transfer ();
                else
                    server.events ();
                samples.tick ("closing", cycle, server.by_rid.size ());
                const auto c = quic_counters (samples.api);
                return client_closed && c[QUIC_PERF_COUNTER_CONN_ACTIVE] == 0
                       && c[QUIC_PERF_COUNTER_STRM_ACTIVE] == 0 && server.by_rid.empty ();
            });
            if (!closed) {
                samples.sample ("close_failed", cycle, server.by_rid.size ());
                server.print_monitor_counts (cycle, count, count);
                std::fprintf (stderr, "closing evidence incomplete: client_closed=%d remaining_rids=%zu\n",
                              client_closed, server.by_rid.size ());
                fail ("could not verify closed connections and monitor events");
            }
            close_ms = elapsed_ms (close_start);
            if (churn) {
                print_totals (cycle, "server", server.stats, 0);
                check (server.stats.sent > 0 && server.stats.received > 0
                         && server.stats.send_errors == 0, "server churn traffic failed");
                for (size_t i = 0; i < shared_closes (count); ++i)
                    check (zlink_disconnect_rid (server.socket, &server.routes[by_index[order[i]]].rid)
                             == ZLINK_CONNECT_NOT_FOUND, "shared churn RID still present");
            }
        } else {
            ctl.expect ("closed");
        }
        const bool events_closed = o.scenario != "term" && !handshake;
        const uint64_t expected = count;
        const auto unpaired = std::count_if (server.pending.begin (), server.pending.end (),
                                             [](const auto &entry) { return entry.second == SIZE_MAX; });
        const uint64_t failures = (server.accepted != expected) + (server.ready != expected)
          + (server.unmatched != 0) + (unpaired != 0)
          + (events_closed && server.disconnected != expected)
          + (events_closed && (!server.by_rid.empty () || !server.pending.empty ()));
        server.print_monitor_counts (cycle, expected, events_closed ? expected : 0);
        const size_t observed_routes = events_closed ? server.by_rid.size () : 0;
        const auto c = quic_counters (samples.api);
        samples.sample ("closed", cycle, observed_routes);
        std::printf ("lifetime,%d,%llu,%llu,%llu,%llu,%llu,%llu,%zu,%llu,%llu\n", cycle,
                     ull (std::min (expected, server.ready)),
                     ull (failures), ull (server.accepted),
                     ull (server.ready), ull (server.disconnected),
                     ull (server.unmatched), observed_routes,
                     ull (close_ms), ull (unpaired));
        check (failures == 0 && c[QUIC_PERF_COUNTER_CONN_ACTIVE] == 0
                 && c[QUIC_PERF_COUNTER_STRM_ACTIVE] == 0,
               "lifetime evidence incomplete or inconsistent; inspect monitor_counts and QUIC counters");
        server.routes.clear ();
        server.by_rid.clear ();
        server.pending.clear ();
        server.bootstrap.clear ();
        server.stats = {};
        server.accepted = server.ready = server.disconnected = server.unmatched = 0;
    }
    if (ctx)
        std::printf ("shutdown,server,%llu\n", ull (shutdown_context (o, server, ctx, false)));
    samples.sample ("terminated", o.cycles, 0);
    ctl.write ("done");
}

void handshake_client (const options &o, const control &ctl, quic_client &client,
                       const quic_shutdown_trace *trace, size_t peer_index)
{
    // Forward client datagrams and hold all server replies. A ClientHello
    // split across Initial datagrams has to reach the listener in full.
    const bench_socket_t local = socket_at (address ("127.0.0.1", 0), SOCK_DGRAM, true);
    const bench_socket_t remote = socket_at (address (o.host, o.port), SOCK_DGRAM, false);
    sockaddr_in local_addr = {};
    bench_socklen_t size = sizeof local_addr;
    check (getsockname (local, reinterpret_cast<sockaddr *> (&local_addr), &size) == 0, "getsockname relay");
    quic_peer peer;
    client.open (peer, "127.0.0.1", ntohs (local_addr.sin_port), trace, peer_index);
    char buffer[65536];
    size_t forwarded = 0, held = 0;
    std::array<std::ptrdiff_t, 2> initial_sizes = {};
    until (o, "relay timed out waiting for split Initial and server flight", [&] {
        while (readable (local, 0)) {
            const auto n = recv (local, buffer, sizeof buffer, 0);
            check (n > 0 && send (remote, buffer, n, 0) == n, "forward client datagram");
            if (forwarded < initial_sizes.size ())
                initial_sizes[forwarded] = n;
            ++forwarded;
        }
        while (readable (remote, 0)) {
            check (recv (remote, buffer, sizeof buffer, 0) > 0, "hold server datagram");
            ++held;
        }
        return forwarded >= 2 && held > 0;
    });
    std::printf ("handshake_relay,%zu,%zu,%lld,%lld\n", forwarded, held,
                 static_cast<long long> (initial_sizes[0]), static_cast<long long> (initial_sizes[1]));
    ctl.write ("server-flight-held");
    ctl.expect ("listener-stopped");
    check (!peer.connected, "handshake unexpectedly completed");
    // The listener is stopped and the relay still holds all replies.
    client.api->ConnectionShutdown (peer.connection, QUIC_CONNECTION_SHUTDOWN_FLAG_SILENT, 0);
    until (o, "relay connection did not stop", [&] { return peer.stopped.load (); });
    client.close_peer (peer);
    close (local);
    close (remote);
}

void run_quic_client (const options &o, const control &ctl, shutdown_clock start_clock)
{
    quic_client client (o);
    sampler samples{client.api, o};
    const bool trace_shutdown = std::getenv ("ZLINK_QUIC_BENCH_SHUTDOWN_TRACE") != nullptr;
    if (trace_shutdown)
        std::puts ("quic_shutdown,cycle,peer_index,elapsed_us,connected,reason,status,error_code");
    const bool handshake = o.scenario == "handshake";
    const bool allow_refused = o.accepts_refused ();
    auto data = packet (o.frame);
    QUIC_BUFFER buffer = {static_cast<uint32_t> (data.size ()), data.data ()};
    const size_t count = o.connections - handshake;
    for (int cycle = 1; cycle <= o.cycles; ++cycle) {
        ctl.expect ("go");
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        v8_event (cycle, "go_received");
        std::atomic<long long> first_churn_rx{0};
        const quic_shutdown_trace trace{cycle, start_clock, client.api, count,
                                        static_cast<size_t> (o.batch)};
#else
        const quic_shutdown_trace trace{cycle, start_clock};
#endif
        const auto *shutdown_trace = trace_shutdown ? &trace : nullptr;
        std::unique_ptr<quic_peer[]> peers (new quic_peer[count]);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        if (o.scenario == "churn") {
            for (size_t i = 0; i < count; ++i) {
                peers[i].first_rx = &first_churn_rx;
                peers[i].churn_cycle = cycle;
            }
        }
#endif
        // Bootstrap buffers stay alive until the stream releases them.
        std::vector<std::vector<uint8_t>> packets;
        std::vector<QUIC_BUFFER> boot (count);
        packets.reserve (count);
        for (size_t i = 0; i < count; ++i) {
            packets.emplace_back (packet (10, static_cast<uint32_t> (i)));
            boot[i] = {10, packets.back ().data ()};
        }
        totals stats;
        std::vector<size_t> connected;
        connected.reserve (count);
        for (size_t first = 0; first < count; first += o.batch) {
            const size_t end = std::min (first + o.batch, count);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            std::printf ("v8_batch,%lu,%d,%lld,%zu,%zu\n", GetCurrentProcessId (), cycle, qpc (),
                         first, end);
#endif
            for (size_t i = first; i < end; ++i)
                client.open (peers[i], o.host, o.port, shutdown_trace, i);
            until (o, "QUIC connect batch timed out", [&] {
                for (size_t i = first; i < end; ++i) {
                    const auto &peer = peers[i];
                    if (peer.stopped)
                        check (allow_refused && peer.refused, "QUIC connection stopped during open");
                    else if (!peer.connected)
                        return false;
                }
                return true;
            });
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            v8_event (cycle, "batch_connected", end);
            if (first == 0)
                print_windows_handle_types ("first_batch_connected", test_process_handle_count ());
#endif
            const auto batch_begin = connected.size ();
            for (size_t i = first; i < end; ++i) {
                if (peers[i].connected) {
                    client.open_stream (peers[i]);
                    connected.push_back (i);
                }
            }
            until (o, "QUIC stream start timed out", [&] {
                for (size_t j = batch_begin; j < connected.size (); ++j) {
                    const auto i = connected[j];
                    const auto rc = peers[i].stream_status.load ();
                    if (rc == QUIC_STATUS_PENDING)
                        return false;
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
                    if (QUIC_FAILED (rc))
                        peers[i].print_failure_peer (trace, qpc (), "stream_start_failed");
#endif
                    quic_check (rc, "stream start");
                }
                return true;
            });
            for (size_t j = batch_begin; j < connected.size (); ++j) {
                const auto i = connected[j];
                client.send_frame (peers[i], boot[i], 1, stats);
            }
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            v8_event (cycle, "batch_bootstrap_submitted", end);
#endif
            samples.tick ("opening", cycle, end);
        }
        if (allow_refused) {
            std::printf ("opening_outcomes,%d,%zu,%zu\n", cycle, connected.size (),
                         count - connected.size ());
            ctl.write (std::to_string (connected.size ()));
        }
        ctl.expect ("open");
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        v8_event (cycle, "open_received");
        const bool trace_keepalive = o.scenario == "churn";
        auto next_progress = clock_type::now () + 1s;
        size_t previous_completed = 0;
        long long previous_qpc = qpc (), max_setparam_ticks = 0;
        const auto pid = GetCurrentProcessId ();
        const auto tid = GetCurrentThreadId ();
        const auto report_keepalive = [&] (const char *phase, size_t completed, long long now) {
            std::printf ("v8_keepalive,%lu,%d,%lld,%s,%zu,%zu,%lld,%lld\n", GetCurrentProcessId (),
                         cycle, now, phase, completed, completed - previous_completed,
                         now - previous_qpc, max_setparam_ticks);
            previous_completed = completed;
            previous_qpc = now;
        };
        if (trace_keepalive)
            report_keepalive ("start", 0, previous_qpc);
#endif
        // Stop keep-alive traffic before exercising the scenario.
        QUIC_SETTINGS settings = {};
        settings.IsSet.KeepAliveIntervalMs = TRUE;
        for (size_t j = 0; j < connected.size (); ++j) {
            const auto i = connected[j];
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            const auto connection = static_cast<void *> (peers[i].connection);
            std::printf ("v8_setparam_begin,%lu,%lu,%d,%zu,%p,%lld\n", pid, tid, cycle, i,
                         connection, qpc ());
            if (j == 0)
                std::fflush (stdout);
            const auto before = qpc ();
#endif
            quic_check (client.api->SetParam (peers[i].connection, QUIC_PARAM_CONN_SETTINGS,
                                              sizeof settings, &settings), "stop opening keep-alive");
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            const auto after = qpc ();
            std::printf ("v8_setparam,%lu,%lu,%d,%zu,%p,%lld,%lld\n", pid, tid, cycle, i,
                         connection, before, after);
            if (trace_keepalive)
                max_setparam_ticks = std::max (max_setparam_ticks, after - before);
            if (clock_type::now () >= next_progress) {
                if (trace_keepalive) {
                    report_keepalive ("progress", j + 1, after);
                    samples.sample ("keepalive", cycle, connected.size ());
                }
                std::fflush (stdout);
                next_progress = clock_type::now () + 1s;
            }
#endif
        }
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        if (trace_keepalive)
            report_keepalive ("end", connected.size (), qpc ());
        std::fflush (stdout);
#endif
        stats = {};
        samples.sample ("open", cycle, connected.size ());
        const auto start = clock_type::now ();
        if (handshake) {
            handshake_client (o, ctl, client, shutdown_trace, count);
        } else if (o.scenario == "limit") {
            quic_peer rejected;
            client.open (rejected, o.host, o.port, shutdown_trace, count);
            until (o, "expected cap rejection", [&] {
                check (!rejected.connected, "overflow connection became connected");
                return rejected.stopped.load ();
            });
            client.close_peer (rejected);
            std::printf ("overflow,%d,1,0\n", cycle);
            ctl.write ("overflow-closed");
            ctl.expect ("close");
        } else if (o.scenario == "churn") {
            const auto order = close_order (o, [&] (int i) { return peers[i].stream != nullptr; });
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            const auto churn_progress = [&] (const char *phase) {
                uint64_t received = 0, outstanding = 0, canceled = 0;
                for (size_t i = 0; i < count; ++i) {
                    received += peers[i].received.load ();
                    outstanding += peers[i].outstanding.load ();
                    canceled += peers[i].canceled.load ();
                }
                std::printf ("v8_client_churn,%lu,%d,%lld,%s,%llu,%llu,%llu,%llu,%llu\n",
                             GetCurrentProcessId (), cycle, qpc (), phase, ull (stats.sent),
                             ull (received), ull (outstanding), ull (canceled),
                             ull (stats.send_errors));
            };
#endif
            const auto transfer = [&] {
                size_t live = 0;
                for (const auto i : connected) {
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
                    const auto first_submit = !stats.sent ? qpc () : 0;
#endif
                    client.send_frame (peers[i], buffer, 2, stats);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
                    if (first_submit && stats.sent)
                        v8_event (cycle, "first_tx_submit", stats.sent, first_submit);
#endif
                    live += !peers[i].stopped;
                }
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
                if (clock_type::now () >= samples.next)
                    churn_progress ("traffic");
#endif
                samples.tick ("churn", cycle, live);
            };
            until (
              o, "no server traffic before churn",
              [&] {
                  transfer ();
                  return readable (ctl.fd, 0)
                         && std::any_of (peers.get (), peers.get () + count,
                                         [] (const quic_peer &p) { return p.received > 0; });
              }
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
              ,
              [&] {
                  churn_progress ("receive_deadline");
                  samples.sample ("churn_failed", cycle, 0);
              }
#endif
            );
            ctl.expect ("churn-close");
            ctl.write ("churn-close");
            const size_t shared = shared_closes (order.size ());
            for (size_t i = 0; i < shared; ++i)
                client.shutdown (peers[order[i]]);
            std::printf ("churn_shared,%d,%zu\n", cycle, shared);
            const auto race_start = clock_type::now ();
            const size_t first = (order.size () + shared) / 2;
            size_t next = first;
            until (o, "client churn incomplete", [&] {
                transfer ();
                const size_t due = std::min (order.size (), first + size_t (elapsed_ms (race_start) / 5 + 1) * o.batch);
                for (; next < due; ++next) {
                    auto &p = peers[order[next]];
                    check (!p.stopped, "client-owned churn connection closed early");
                    client.shutdown (p);
                }
                return next == order.size ();
            });
        } else if (o.pressure ()) {
            const bool sends = o.scenario != "pause-client";
            const bool paused = o.scenario != "pause-server";
            const unsigned depth = static_cast<unsigned> (o.sndhwm / o.frame);
            if (paused)
                for (size_t i = 0; i < count; ++i)
                    quic_check (client.api->StreamReceiveSetEnabled (peers[i].stream, FALSE), "pause QUIC receive");
            const auto read_bytes = [&] {
                stats.received = 0;
                for (size_t i = 0; i < count; ++i)
                    stats.received += peers[i].received.load ();
            };
            const auto fill = [&] {
                if (sends) {
                    stats.blocked_us = stats.blocked_routes = 0;
                    for (size_t i = 0; i < count; ++i) {
                        auto &peer = peers[i];
                        client.send_frame (peer, buffer, depth, stats);
                        const auto blocked = client.blocked_us (peer);
                        stats.blocked_routes += blocked > peer.flow_blocked_us && peer.outstanding > 0;
                        stats.blocked_us += blocked;
                        peer.flow_blocked_us = blocked;
                    }
                }
                read_bytes ();
            };
            bool resumed = false;
            const auto drain = [&] {
                if (paused && !resumed) {
                    for (size_t i = 0; i < count; ++i)
                        quic_check (client.api->StreamReceiveSetEnabled (peers[i].stream, TRUE), "resume QUIC receive");
                    resumed = true;
                }
                read_bytes ();
            };
            ctl.write ("fill-ready");
            ctl.expect ("fill");
            phase_fill (o, ctl, "client", cycle, samples, stats, sends, fill, [] {}, drain,
                        [&] { return count; });
            ctl.write ("drained");
            ctl.expect ("close");
        }
        if (o.scenario == "limit" || o.scenario == "cycles" || o.pressure ())
            for (size_t i = 0; i < count; ++i)
                client.shutdown (peers[i]);
        until (o, "client shutdown incomplete", [&] {
            for (size_t i = 0; i < count; ++i) {
                if (!peers[i].stopped)
                    return false;
            }
            return true;
        });
        // The application thread no longer submits to these handles. Release
        // them from a different thread after all shutdown callbacks arrive.
        std::thread release ([&] {
            for (size_t i = 0; i < count; ++i)
                client.close_peer (peers[i]);
        });
        release.join ();
        if (o.scenario == "churn") {
            uint64_t canceled = 0;
            for (size_t i = 0; i < count; ++i) {
                canceled += peers[i].canceled.load ();
                stats.received += peers[i].received.load ();
            }
            print_totals (cycle, "client", stats, 0, canceled);
            check (stats.sent > 0 && stats.received > 0 && stats.send_errors == 0,
                   "client churn traffic failed");
        }
        until (o, "client QUIC handles still active", [&] {
            const auto c = quic_counters (client.api);
            return c[QUIC_PERF_COUNTER_CONN_ACTIVE] == 0 && c[QUIC_PERF_COUNTER_STRM_ACTIVE] == 0;
        });
        samples.sample ("closed", cycle, 0);
        std::printf ("shutdown,client,%llu\n", ull (elapsed_ms (start)));
        ctl.write ("closed");
    }
}

#ifndef _WIN32
void print_tls_buffers (const char *role, size_t index, int fd)
{
    int send_bytes = 0, receive_bytes = 0;
    socklen_t size = sizeof send_bytes;
    check (getsockopt (fd, SOL_SOCKET, SO_SNDBUF, &send_bytes, &size) == 0, "SO_SNDBUF query");
    size = sizeof receive_bytes;
    check (getsockopt (fd, SOL_SOCKET, SO_RCVBUF, &receive_bytes, &size) == 0, "SO_RCVBUF query");
    std::printf ("tls_buffers,%s,%zu,%d,%d\n", role, index, send_bytes, receive_bytes);
}

void print_server_tls_buffers (const options &o)
{
    // Core owns the TLS sockets. Inspect this process's connected TCP sockets
    // on the data port using Linux descriptors and getsockopt.
    DIR *dir = opendir ("/proc/self/fd");
    check (dir != nullptr, "/proc/self/fd");
    size_t count = 0;
    while (const auto *entry = readdir (dir)) {
        char *end = nullptr;
        const long fd = std::strtol (entry->d_name, &end, 10);
        if (*end)
            continue;
        sockaddr_in local = {}, remote = {};
        socklen_t size = sizeof local;
        if (getsockname (fd, reinterpret_cast<sockaddr *> (&local), &size) != 0
            || local.sin_family != AF_INET || ntohs (local.sin_port) != o.port)
            continue;
        size = sizeof remote;
        if (getpeername (fd, reinterpret_cast<sockaddr *> (&remote), &size) == 0)
            print_tls_buffers ("server", count++, fd);
    }
    closedir (dir);
    if (count != size_t (o.connections)) {
        std::fprintf (stderr, "could not observe all server TLS socket buffers (observed=%zu, expected=%d)\n",
                      count, o.connections);
        std::exit (1);
    }
}

struct tls_peer
{
    int fd = -1;
    SSL *ssl = nullptr;
    bool connected = false;
    bool bootstrap_sent = false;
    bool blocked = false;
    short write_interest = POLLOUT;

    ~tls_peer ()
    {
        if (ssl)
            SSL_free (ssl);
        if (fd >= 0)
            close (fd);
    }

    void open (SSL_CTX *ctx, const options &o)
    {
        fd = socket (AF_INET, SOCK_STREAM, 0);
        check (fd >= 0, "socket TLS client");
        if (o.tls_socket_buffer) {
            check (setsockopt (fd, SOL_SOCKET, SO_SNDBUF, &o.tls_socket_buffer,
                               sizeof o.tls_socket_buffer) == 0, "set SO_SNDBUF");
            check (setsockopt (fd, SOL_SOCKET, SO_RCVBUF, &o.tls_socket_buffer,
                               sizeof o.tls_socket_buffer) == 0, "set SO_RCVBUF");
        }
        const auto addr = address (o.host, o.port);
        check (connect (fd, reinterpret_cast<const sockaddr *> (&addr), sizeof addr) == 0,
               "connect TLS client");
        const auto flags = fcntl (fd, F_GETFL);
        check (flags >= 0 && fcntl (fd, F_SETFL, flags | O_NONBLOCK) == 0, "nonblocking TLS socket");
        ssl = SSL_new (ctx);
        check (ssl && SSL_set_fd (ssl, fd) == 1
                 && SSL_set1_host (ssl, o.tls_name.c_str ()) == 1
                 && SSL_set_tlsext_host_name (ssl, o.tls_name.c_str ()) == 1, "TLS peer options");
    }

    int wait_error (int rc, const char *operation)
    {
        const int error = SSL_get_error (ssl, rc);
        if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE) {
            ERR_print_errors_fp (stderr);
            fail (operation);
        }
        return error;
    }

    void handshake ()
    {
        ERR_clear_error ();
        const int rc = SSL_connect (ssl);
        connected = rc == 1;
        if (!connected)
            wait_error (rc, "SSL_connect");
    }

    bool observe_credit (totals &stats)
    {
        if (!blocked)
            return true;
        pollfd p = {fd, write_interest, 0};
        const int rc = poll (&p, 1, 0);
        check (rc >= 0 || errno == EINTR, "poll TLS client credit");
        if (rc <= 0 || !(p.revents & write_interest))
            return false;
        blocked = false;
        ++stats.writable;
        return true;
    }

    bool send_frame (const std::vector<uint8_t> &frame, totals &stats)
    {
        if (!observe_credit (stats))
            return false;
        size_t sent = 0;
        ERR_clear_error ();
        const int rc = SSL_write_ex (ssl, frame.data (), frame.size (), &sent);
        if (rc == 1) {
            check (sent == frame.size (), "partial SSL_write_ex");
            stats.sent += sent;
            return true;
        }
        write_interest = wait_error (rc, "SSL_write_ex") == SSL_ERROR_WANT_WRITE ? POLLOUT : POLLIN;
        ++stats.eagain;
        blocked = true;
        return false;
    }

    void drain (totals &stats)
    {
        uint8_t data[16384];
        for (unsigned i = 0; i < 16; ++i) {
            size_t received = 0;
            ERR_clear_error ();
            const int rc = SSL_read_ex (ssl, data, sizeof data, &received);
            if (rc != 1) {
                wait_error (rc, "SSL_read_ex");
                return;
            }
            stats.received += received;
        }
    }
};

void run_tls_client (const options &o, const control &ctl)
{
    std::unique_ptr<SSL_CTX, decltype (&SSL_CTX_free)> ctx (SSL_CTX_new (TLS_client_method ()), SSL_CTX_free);
    check (ctx && SSL_CTX_load_verify_locations (ctx.get (), o.cert.c_str (), nullptr) == 1,
           "load TLS test CA");
    SSL_CTX_set_verify (ctx.get (), SSL_VERIFY_PEER, nullptr);
    const size_t count = o.connections;
    std::unique_ptr<tls_peer[]> peers (new tls_peer[count]);
    sampler samples{nullptr, o};
    totals stats;
    ctl.expect ("go");
    for (size_t first = 0; first < count; first += o.batch) {
        const size_t end = std::min (first + o.batch, count);
        std::vector<std::vector<uint8_t>> boot;
        for (size_t i = first; i < end; ++i) {
            peers[i].open (ctx.get (), o);
            boot.emplace_back (packet (10, static_cast<uint32_t> (i)));
        }
        until (o, "TLS connect batch timed out", [&] {
            size_t ready = 0;
            for (size_t i = first; i < end; ++i) {
                auto &peer = peers[i];
                if (!peer.connected)
                    peer.handshake ();
                if (peer.connected && !peer.bootstrap_sent)
                    peer.bootstrap_sent = peer.send_frame (boot[i - first], stats);
                ready += peer.bootstrap_sent;
            }
            return ready == end - first;
        });
        samples.tick ("opening", 1, end);
    }
    ctl.expect ("open");
    const bool sends = o.scenario != "pause-client";
    const bool paused = o.scenario != "pause-server";
    const auto frame = packet (o.frame);
    stats = {};
    const auto drain = [&] {
        for (size_t i = 0; i < count; ++i)
            peers[i].drain (stats);
    };
    const auto fill = [&] {
        if (sends) {
            stats.blocked_routes = 0;
            for (size_t i = 0; i < count; ++i) {
                peers[i].send_frame (frame, stats);
                stats.blocked_routes += peers[i].blocked;
            }
        }
        if (!paused)
            drain ();
    };
    ctl.write ("fill-ready");
    ctl.expect ("fill");
    const auto buffers = [&] {
        for (size_t i = 0; i < count; ++i)
            print_tls_buffers ("client", i, peers[i].fd);
    };
    phase_fill (o, ctl, "client", 1, samples, stats, sends, fill, buffers, drain, [&] { return count; });
    ctl.write ("drained");
    ctl.expect ("close");
    for (size_t i = 0; i < count; ++i)
        peers[i].observe_credit (stats);
    std::printf ("resume,1,client,%llu\n", ull (stats.writable));
    peers.reset ();
    samples.sample ("closed", 1, 0);
    ctl.write ("closed");
}
#else
void print_server_tls_buffers (const options &) {}
void run_tls_client (const options &, const control &) {}
#endif
}

int main (int argc, char **argv)
{
#ifdef _WIN32
    WSADATA winsock_data = {};
    if (WSAStartup (MAKEWORD (2, 2), &winsock_data) != 0) {
        std::fputs ("Winsock initialization failed\n", stderr);
        return 1;
    }
#endif
    if (argc == 2 && std::strcmp (argv[1], "--build-info") == 0) {
        std::printf ("build_sha=%s\nbuild_dirty=%s\n", STREAM_QUIC_BUILD_SHA,
                     STREAM_QUIC_BUILD_DIRTY);
        return 0;
    }
#ifdef _WIN32
    // The Windows CRT treats _IOLBF as full buffering and rejects size 0.
    constexpr int stdout_buffering = _IONBF;
#else
    constexpr int stdout_buffering = _IOLBF;
#endif
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    const bool buffered_client = argc > 1 && std::strcmp (argv[1], "client") == 0
      && std::setvbuf (stdout, nullptr, _IOFBF, 4096) == 0;
    if (!buffered_client)
#endif
    {
        check (std::setvbuf (stdout, nullptr, stdout_buffering, 0) == 0,
               "setvbuf stdout");
    }
    std::puts (STREAM_QUIC_BUILD_SHA);
#ifndef _WIN32
    std::signal (SIGPIPE, SIG_IGN);
#endif
    const auto o = parse (argc, argv);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    LARGE_INTEGER frequency = {};
    FILETIME utc = {};
    QueryPerformanceFrequency (&frequency);
    const shutdown_clock shutdown_start{qpc (), frequency.QuadPart};
    GetSystemTimePreciseAsFileTime (&utc);
    ULARGE_INTEGER filetime = {};
    filetime.LowPart = utc.dwLowDateTime;
    filetime.HighPart = utc.dwHighDateTime;
    std::printf ("v8_clock,%s,%lu,%lld,%lld,%llu,%s,%d,%d\n", o.server ? "server" : "client",
                 GetCurrentProcessId (), shutdown_start.anchor, shutdown_start.frequency, ull (filetime.QuadPart),
                 o.host.c_str (), o.port, o.control_port);
    std::puts ("v8_event,pid,cycle,qpc,event,value");
    std::puts ("v8_batch,pid,cycle,qpc,batch_first,batch_end_exclusive");
    std::puts ("v8_setparam_begin,pid,tid,cycle,peer_index,connection,marker_qpc");
    std::puts ("v8_setparam,pid,tid,cycle,peer_index,connection,start_qpc,end_qpc");
    std::puts ("v8_failure_peer,pid,cycle,qpc,peer_index,batch_first,batch_end_exclusive,local,"
               "remote,reason");
    std::puts (
      "v8_counters,pid,cycle,qpc,phase,load_reject,udp_rx,udp_tx,udp_rx_bytes,udp_tx_bytes,msquic_"
      "drop,stateless_reset,stateless_retry,quic_app_tx_bytes,quic_app_rx_bytes");
    std::puts (
      "v8_churn,pid,cycle,qpc,phase,tx_submitted_bytes,rx_bytes,writable,eagain,send_errors");
    std::puts ("v8_client_churn,pid,cycle,qpc,phase,tx_submitted_bytes,rx_bytes,outstanding,"
               "canceled,send_errors");
    std::puts ("v8_keepalive,pid,cycle,qpc,phase,completed,interval_completed,interval_ticks,max_"
               "setparam_ticks");
    std::fflush (stdout);
#else
    const auto shutdown_start = clock_type::now ();
#endif
    const auto addr = address (o.host, o.control_port);
    const bench_socket_t listener =
      o.server ? socket_at (addr, SOCK_STREAM, true) : invalid_socket;
    if (o.server) {
        check (listen (listener, 1) == 0, "listen control");
        std::fprintf (stderr, "waiting for client on %s:%d\n", o.host.c_str (), o.control_port);
        check (readable (listener, o.timeout_ms), "waiting for control client");
    }
    const control ctl (o.server ? accept (listener, nullptr, nullptr) : socket_at (addr, SOCK_STREAM, false));
    check (valid_socket (ctl.fd), "accept control");
    if (o.server)
        close (listener);
    const auto control_ms = o.timeout_ms
      + std::chrono::milliseconds (o.pressure () ? fill_timeout : 0s).count ();
#ifdef _WIN32
    const DWORD timeout = static_cast<DWORD> (control_ms);
#else
    const timeval timeout = {control_ms / 1000, control_ms % 1000 * 1000};
#endif
    check (setsockopt (ctl.fd, SOL_SOCKET, SO_RCVTIMEO, as_setsockopt_opt_t (&timeout), sizeof timeout) == 0,
           "SO_RCVTIMEO control");
    check (setsockopt (ctl.fd, SOL_SOCKET, SO_SNDTIMEO, as_setsockopt_opt_t (&timeout), sizeof timeout) == 0,
           "SO_SNDTIMEO control");
    const std::string settings = o.scenario + (o.tls ? ",tls," : ",quic,")
      + std::to_string (o.connections) + "," + std::to_string (o.cycles) + ","
      + std::to_string (o.sndhwm) + "," + std::to_string (o.rcvhwm) + ","
      + std::to_string (o.frame) + "," + std::to_string (o.tls_socket_buffer) + "," + std::to_string (o.seed);
    ctl.write (settings);
    check (ctl.read () == settings, "server and client options differ");
    std::printf ("config,%s,%s,%d,%d\n", o.server ? "server" : "client", settings.c_str (),
                 o.batch, o.io_threads);
    if (o.server && o.pressure () && !o.tls)
        std::printf ("quic_receive_window,%llu,constant_copy,core/src/runtime/transports/udp/quic_listener.cpp:28\n",
                     ull (server_receive_window_copy));
    std::puts ("fill,cycle,role,blocked_routes,expected_blocked_routes,result");
    std::puts ("server_receive_queue,cycle,aggregate_pending_bytes,applied_rcvhwm,route_observation");
    std::puts ("tls_buffers,role,socket_index,kernel_sndbuf_bytes,kernel_rcvbuf_bytes");
    std::puts ("monitor_counts,cycle,hwm_bytes,expected_accepted_ready,expected_disconnected,accepted,ready,disconnected,mismatches");
    std::printf ("sample,cycle,phase,elapsed_ms,ready_routes,%s,%s,%s,quic_conn_active,quic_conn_connected,quic_stream_active,quic_app_reject,quic_handshake_fail,proposed_budget_bytes,configured_budget_bytes,opening_ready_events\n",
                 test_process_handle_metric (), test_process_resident_metric (),
                 test_process_peak_resident_metric ());
    std::puts ("traffic,cycle,sender,accepted_tx_bytes,rx_before_resume,rx_after_resume,eagain,writable,client_cap_stalls,flow_blocked_us,blocked_routes,send_errors,canceled_sends");
    std::puts ("lifetime,cycle,ready_success,failed_checks,accepted,ready,disconnected,event_mismatches,remaining_ready_routes,close_ms,unpaired_accepted");
    sampler process{nullptr, o};
    process.sample ("process_start", 0, 0);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    std::printf ("v8_image_base,%lu,zlinkquic.dll,%p\n", GetCurrentProcessId (),
                 static_cast<void *> (GetModuleHandleW (L"zlinkquic.dll")));
    print_windows_handle_types ("process_start", test_process_handle_count ());
#endif
    if (o.server) {
        const QUIC_API_TABLE *api = nullptr;
        if (!o.tls)
            quic_check (MsQuicOpen2 (&api), "MsQuicOpen2 counters");
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        if (api)
            print_windows_handle_types ("api_open", test_process_handle_count ());
#endif
        sampler samples{api, o};
        run_server (o, ctl, samples);
        if (api)
            MsQuicClose (api);
    } else {
        if (o.tls)
            run_tls_client (o, ctl);
        else
            run_quic_client (o, ctl, shutdown_start);
        ctl.expect ("done");
    }
    process.sample ("api_closed", o.cycles, 0);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    print_windows_handle_types ("api_closed", test_process_handle_count ());
#endif
    return 0;
}
