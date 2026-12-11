/* SPDX-License-Identifier: MPL-2.0 */

#include <zlink.h>
#include <msquic.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include <arpa/inet.h>
#include <dirent.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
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
using clock_type = std::chrono::steady_clock;
using namespace std::chrono_literals;

[[noreturn]] void fail (const char *what)
{
    std::fprintf (stderr, "%s (errno=%d, zlink_errno=%d)\n", what, errno, zlink_errno ());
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
    int cycles = 1;
    int seed = 85;
    int timeout_ms = 120000;
    int fill_ms = 3000;
    int frame = 16384;
    int sndhwm = 65536;
    int rcvhwm = 65536;
    int batch = 128;
    int io_threads = 1;

    bool pressure () const
    {
        return scenario == "pause-client" || scenario == "pause-server" || scenario == "pause-both";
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
        else if (name == "--cycles") o.cycles = positive (value);
        else if (name == "--seed") o.seed = positive (value);
        else if (name == "--timeout-ms") o.timeout_ms = positive (value);
        else if (name == "--fill-ms") o.fill_ms = positive (value);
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
    check (o.connections <= 10000 && (o.scenario != "churn" || o.connections >= 2)
             && o.frame >= 10 && o.frame <= 65536 && o.frame <= o.sndhwm
             && o.frame <= o.rcvhwm && (o.scenario == "cycles" || o.cycles == 1),
           "invalid connection count, cycle count, or frame/HWM");
    check (!o.tls || o.pressure (), "TLS is available for V9");
    check ((!o.server && !o.tls) || !o.cert.empty (), "missing --cert");
    check (!o.server || !o.key.empty (), "missing --key");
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

int socket_at (const sockaddr_in &addr, int type, bool bind_socket)
{
    const int fd = socket (AF_INET, type, 0);
    check (fd >= 0, "socket");
    if (bind_socket) {
        const int yes = 1;
        check (setsockopt (fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes) == 0, "SO_REUSEADDR");
        check (bind (fd, reinterpret_cast<const sockaddr *> (&addr), sizeof addr) == 0, "bind");
    } else {
        check (connect (fd, reinterpret_cast<const sockaddr *> (&addr), sizeof addr) == 0, "connect");
    }
    return fd;
}

bool readable (int fd, int timeout_ms)
{
    pollfd p = {fd, POLLIN, 0};
    const int rc = poll (&p, 1, timeout_ms);
    check (rc >= 0 || errno == EINTR, "poll");
    return rc > 0;
}

struct control
{
    int fd;
    explicit control (int fd_) : fd (fd_) {}
    ~control () { close (fd); }

    void write (const std::string &line) const
    {
        const std::string buffer = line + "\n";
        size_t offset = 0;
        while (offset < buffer.size ()) {
            const auto n = send (fd, buffer.data () + offset, buffer.size () - offset, MSG_NOSIGNAL);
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

    uint64_t exchange_bytes (uint64_t sent) const
    {
        write (std::to_string (sent));
        const auto line = read ();
        char *end = nullptr;
        const auto value = std::strtoull (line.c_str (), &end, 10);
        check (end != line.c_str () && !*end, "expected byte count");
        return value;
    }
};

template <typename Step>
void until (const options &o, const char *label, Step step)
{
    const auto deadline = clock_type::now () + std::chrono::milliseconds (o.timeout_ms);
    while (!step ()) {
        check (clock_type::now () < deadline, label);
        std::this_thread::sleep_for (1ms);
    }
}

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
    uint64_t submitted = 0;

    bool blocked = false;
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
        set (ZLINK_OPT_TLS_CERT, o.cert.data (), o.cert.size ());
        set (ZLINK_OPT_TLS_KEY, o.key.data (), o.key.size ());
        if (!o.tls)
            check (zlink_set_stream_option (socket, ZLINK_STREAM_OPT_UDP_MAX_CONNECTIONS,
                                            &o.connections, sizeof o.connections)
                     == ZLINK_CONFIG_OK, "UDP_MAX_CONNECTIONS");
        zlink_socket_monitor_open_options_t m = {};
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
        const auto rc = zlink_send_rid (socket, &r.rid, &msg, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                                        nullptr, &r.waiting);
        const int err = zlink_errno ();
        zlink_msg_close (&msg);
        if (rc == ZLINK_SUBMIT_OK) {
            stats.sent += frame.size ();
        } else if (rc == ZLINK_SUBMIT_BACKPRESSURED && err == EAGAIN) {
            check (r.waiting != 0, "missing WRITABLE token");
            ++stats.eagain;
            if (!r.blocked) {
                r.blocked = true;
                ++stats.blocked_routes;
            }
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

struct quic_peer
{
    HQUIC connection = nullptr, stream = nullptr;
    std::atomic<bool> connected{false}, stopped{false}, closing{false};
    std::atomic<QUIC_STATUS> stream_status{QUIC_STATUS_PENDING};
    std::atomic<unsigned> outstanding{0};
    std::atomic<uint64_t> received{0}, canceled{0};
    bool blocked = false;

    static QUIC_STATUS QUIC_API on_connection (HQUIC, void *context, QUIC_CONNECTION_EVENT *e)
    {
        auto &p = *static_cast<quic_peer *> (context);
        if (e->Type == QUIC_CONNECTION_EVENT_CONNECTED)
            p.connected = true;
        else if (e->Type == QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE)
            p.stopped = true;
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
        const QUIC_REGISTRATION_CONFIG name = {"stream-quic-bench", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
        quic_check (api->RegistrationOpen (&name, &registration), "RegistrationOpen");
        QUIC_SETTINGS settings = {};
        settings.IsSet.DatagramReceiveEnabled = TRUE;
        settings.DatagramReceiveEnabled = TRUE;
        settings.IsSet.SendBufferingEnabled = TRUE;
        settings.SendBufferingEnabled = FALSE;
        settings.IsSet.StreamRecvWindowDefault = TRUE;
        settings.StreamRecvWindowDefault = o.rcvhwm;
        settings.IsSet.ConnFlowControlWindow = TRUE;
        settings.ConnFlowControlWindow = o.rcvhwm;
        uint8_t name_bytes[] = "zlink-stream/1";
        const QUIC_BUFFER alpn = {sizeof name_bytes - 1, name_bytes};
        quic_check (api->ConfigurationOpen (registration, &alpn, 1, &settings, sizeof settings,
                                            nullptr, &config), "ConfigurationOpen");
        QUIC_CREDENTIAL_CONFIG credentials = {};
        credentials.Flags = QUIC_CREDENTIAL_FLAG_CLIENT | QUIC_CREDENTIAL_FLAG_NO_CERTIFICATE_VALIDATION;
        quic_check (api->ConfigurationLoadCredential (config, &credentials), "ConfigurationLoadCredential");
    }

    ~quic_client ()
    {
        api->ConfigurationClose (config);
        api->RegistrationClose (registration);
        MsQuicClose (api);
    }

    void open (quic_peer &p, const std::string &host, int port)
    {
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
        if (!p.stopped && !p.closing.exchange (true))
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
        return stats.StreamBlockedByFlowControlUs;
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

size_t fd_count ()
{
    DIR *dir = opendir ("/proc/self/fd");
    check (dir != nullptr, "/proc/self/fd");
    size_t count = 0;
    while (const auto *entry = readdir (dir)) {
        if (entry->d_name[0] != '.')
            ++count;
    }
    closedir (dir);
    return count - 1;
}

uint64_t rss_kib ()
{
    std::ifstream in ("/proc/self/smaps_rollup");
    for (std::string name, rest; in >> name; std::getline (in, rest)) {
        if (name == "Rss:") {
            uint64_t value;
            check (static_cast<bool> (in >> value), "Rss value");
            return value;
        }
    }
    fail ("Rss in /proc/self/smaps_rollup");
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

    void sample (const char *phase, int cycle, size_t in_use)
    {
        const auto c = quic_counters (api);
        const uint64_t proposed = uint64_t (o.connections) * (65536 + 65536 + 21 * 1024);
        const uint64_t configured = uint64_t (o.connections) * (128 * 1024 + uint64_t (o.sndhwm) + 21 * 1024);
        std::printf ("sample,%d,%s,%llu,%zu,%zu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu\n",
                     cycle, phase, ull (elapsed_ms (start)), in_use, fd_count (), ull (rss_kib ()),
                     ull (c[QUIC_PERF_COUNTER_CONN_ACTIVE]), ull (c[QUIC_PERF_COUNTER_CONN_CONNECTED]),
                     ull (c[QUIC_PERF_COUNTER_STRM_ACTIVE]), ull (c[QUIC_PERF_COUNTER_CONN_APP_REJECT]),
                     ull (c[QUIC_PERF_COUNTER_CONN_HANDSHAKE_FAIL]),
                     ull (o.pressure () && !o.tls ? proposed : 0),
                     ull (o.pressure () && !o.tls ? configured : 0));
        next = clock_type::now () + 1s;
    }

    void tick (const char *phase, int cycle, size_t in_use)
    {
        if (clock_type::now () >= next)
            sample (phase, cycle, in_use);
    }

    static unsigned long long ull (uint64_t value) { return static_cast<unsigned long long> (value); }
};

void print_totals (int cycle, const char *direction, const totals &t, uint64_t resumed,
                   uint64_t canceled = 0)
{
    const auto ull = sampler::ull;
    std::printf ("traffic,%d,%s,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu,%llu\n",
                 cycle, direction, ull (t.sent), ull (t.received - resumed), ull (resumed),
                 ull (t.eagain), ull (t.writable), ull (t.cap_stalls), ull (t.blocked_us),
                 ull (t.blocked_routes), ull (t.send_errors), ull (canceled));
}

std::vector<int> close_order (const options &o)
{
    std::vector<int> order (o.connections);
    std::iota (order.begin (), order.end (), 0);
    std::mt19937 random (o.seed);
    // Apply the same shuffle on both hosts even if their standard libraries differ.
    for (size_t remaining = order.size (); remaining > 1; --remaining)
        std::swap (order[remaining - 1], order[random () % remaining]);
    return order;
}

template <typename Fill, typename BeforeResume, typename Drain, typename InUse>
void phase_fill (const options &o, const control &ctl, const char *role, int cycle, sampler &samples,
                 totals &t, const Fill &fill, const BeforeResume &before_resume,
                 const Drain &drain, const InUse &in_use)
{
    samples.sample ("fill_start", cycle, in_use ());
    const auto start = clock_type::now ();
    do {
        fill ();
        samples.tick ("fill", cycle, in_use ());
        std::this_thread::sleep_for (1ms);
    } while (elapsed_ms (start) < uint64_t (o.fill_ms));
    before_resume ();
    samples.sample ("fill_end", cycle, in_use ());
    const auto wanted = ctl.exchange_bytes (t.sent);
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
    check (zlink_bind (server.socket, o.endpoint ().c_str ()) == ZLINK_BIND_OK, "zlink_bind");
    const auto frame = packet (o.frame);
    const auto count = static_cast<size_t> (o.connections);
    uint64_t close_ms = 0;
    for (int cycle = 1; cycle <= o.cycles; ++cycle) {
        samples.sample ("idle", cycle, server.by_rid.size ());
        ctl.write ("go");
        if (o.scenario == "handshake") {
            ctl.expect ("server-flight-held");
            server.events ();
            samples.sample ("handshake_held", cycle, server.by_rid.size ());
            check (quic_counters (samples.api)[QUIC_PERF_COUNTER_CONN_ACTIVE] > 0
                     && server.ready == 0, "handshake was not in flight");
            close_ms = shutdown_context (o, server, ctx, false);
            ctx = nullptr;
            ctl.write ("listener-stopped");
            ctl.expect ("closed");
        } else {
            until (o, "server bootstrap incomplete", [&] {
                server.events ();
                server.drain (true);
                samples.tick ("opening", cycle, server.by_rid.size ());
                return server.bootstrap.size () == count && server.by_rid.size () == count;
            });
            std::vector<route *> by_index (count);
            for (auto &r : server.routes) {
                const auto it = server.bootstrap.find (key_for (r.rid));
                check (it != server.bootstrap.end () && it->second < count
                         && !by_index[it->second], "invalid bootstrap index");
                by_index[it->second] = &r;
            }
            server.stats = {};
            samples.sample ("open", cycle, count);
            const auto rejects = quic_counters (samples.api)[QUIC_PERF_COUNTER_CONN_APP_REJECT];
            ctl.write ("open");
            if (o.scenario == "limit") {
                ctl.expect ("overflow-closed");
                server.events ();
                check (server.ready == count && server.accepted == count
                         && quic_counters (samples.api)[QUIC_PERF_COUNTER_CONN_APP_REJECT] == rejects + 1,
                       "cap did not reject exactly one excess connection");
                ctl.write ("close");
            } else if (o.scenario == "churn") {
                const auto order = close_order (o);
                const auto transfer = [&] {
                    server.events ();
                    server.drain ();
                    server.completions ();
                    for (auto &r : server.routes)
                        server.send_frame (r, frame);
                    samples.tick ("churn", cycle, server.by_rid.size ());
                };
                until (o, "no client traffic before churn", [&] {
                    transfer ();
                    return server.stats.received > 0;
                });
                ctl.write ("churn-close");
                ctl.expect ("churn-close");
                size_t next = 0;
                const auto start = clock_type::now ();
                until (o, "server churn incomplete", [&] {
                    transfer ();
                    const size_t due = std::min (count / 2, size_t (elapsed_ms (start) / 5 + 1) * o.batch);
                    for (; next < due; ++next) {
                        auto &r = *by_index[order[next]];
                        check (r.live && zlink_disconnect_rid (server.socket, &r.rid) == ZLINK_CONNECT_OK,
                               "server RID disconnect");
                        r.live = false;
                    }
                    return next == count / 2 && server.by_rid.empty ();
                });
                close_ms = elapsed_ms (start);
                print_totals (cycle, "server", server.stats, 0);
                check (server.stats.sent > 0 && server.stats.received > 0
                         && server.stats.send_errors == 0, "server churn traffic failed");
            } else if (o.scenario == "term") {
                close_ms = shutdown_context (o, server, ctx, true);
                ctx = nullptr;
            } else if (o.pressure ()) {
                const bool sends = o.scenario != "pause-server";
                const auto fill = [&] {
                    server.completions ();
                    if (sends)
                        for (auto &r : server.routes)
                            server.send_frame (r, frame);
                };
                const auto drain = [&] {
                    server.events ();
                    server.drain ();
                    server.completions ();
                };
                ctl.expect ("fill-ready");
                ctl.write ("fill");
                phase_fill (o, ctl, "server", cycle, samples, server.stats, fill, [] {}, drain,
                            [&] { return server.by_rid.size (); });
                // In the outbound-only case the byte drain is empty. Wait for
                // the paused peer to receive its admitted bytes before closing.
                ctl.expect ("drained");
                until (o, "outbound WRITABLE not delivered after resume", [&] {
                    server.completions ();
                    return server.stats.writable == server.stats.eagain;
                });
                std::printf ("resume,%d,server,%llu\n", cycle, sampler::ull (server.stats.writable));
                check (!sends || (server.stats.sent > 0 && server.stats.eagain > 0),
                       "outbound fill needs both accepted data and EAGAIN");
                ctl.write ("close");
            }
            if (ctx) {
                const auto start = clock_type::now ();
                bool client_closed = false;
                until (o, "server or client connections still active", [&] {
                    if (!client_closed && readable (ctl.fd, 0)) {
                        ctl.expect ("closed");
                        client_closed = true;
                    }
                    server.events ();
                    samples.tick ("closing", cycle, server.by_rid.size ());
                    const auto c = quic_counters (samples.api);
                    return client_closed && server.by_rid.empty ()
                           && c[QUIC_PERF_COUNTER_CONN_ACTIVE] == 0
                           && c[QUIC_PERF_COUNTER_STRM_ACTIVE] == 0;
                });
                if (o.scenario != "churn")
                    close_ms = elapsed_ms (start);
            } else {
                ctl.expect ("closed");
            }
        }
        const bool events_closed = o.scenario != "term";
        const uint64_t expected = o.scenario == "handshake" ? 0 : count;
        const auto unpaired = std::count_if (server.pending.begin (), server.pending.end (),
                                             [](const auto &entry) { return entry.second == SIZE_MAX; });
        const uint64_t failures = (server.ready != expected) + (server.unmatched != 0)
          + (events_closed && server.disconnected != expected)
          + (events_closed && !server.by_rid.empty ()) + (unpaired != 0);
        const size_t observed_routes = events_closed ? server.by_rid.size () : 0;
        const auto c = quic_counters (samples.api);
        samples.sample ("closed", cycle, observed_routes);
        std::printf ("lifetime,%d,%llu,%llu,%llu,%llu,%llu,%llu,%zu,%llu,%llu\n", cycle,
                     sampler::ull (std::min (expected, server.ready)),
                     sampler::ull (failures), sampler::ull (server.accepted),
                     sampler::ull (server.ready), sampler::ull (server.disconnected),
                     sampler::ull (server.unmatched), observed_routes,
                     sampler::ull (close_ms), sampler::ull (unpaired));
        check (failures == 0 && c[QUIC_PERF_COUNTER_CONN_ACTIVE] == 0
                 && c[QUIC_PERF_COUNTER_STRM_ACTIVE] == 0, "V8 lifetime mismatch");
        server.routes.clear ();
        server.by_rid.clear ();
        server.pending.clear ();
        server.bootstrap.clear ();
        server.stats = {};
        server.accepted = server.ready = server.disconnected = server.unmatched = 0;
    }
    if (ctx)
        std::printf ("shutdown,server,%llu\n", sampler::ull (shutdown_context (o, server, ctx, false)));
    samples.sample ("terminated", o.cycles, 0);
    ctl.write ("done");
}

void handshake_client (const options &o, const control &ctl, quic_client &client)
{
    // The relay forwards one Initial and holds the first server flight. Its
    // two sockets let the same procedure run on separate hosts.
    const int local = socket_at (address ("127.0.0.1", 0), SOCK_DGRAM, true);
    const int remote = socket_at (address (o.host, o.port), SOCK_DGRAM, false);
    sockaddr_in local_addr = {};
    socklen_t size = sizeof local_addr;
    check (getsockname (local, reinterpret_cast<sockaddr *> (&local_addr), &size) == 0, "getsockname relay");
    quic_peer peer;
    client.open (peer, "127.0.0.1", ntohs (local_addr.sin_port));
    char buffer[65536];
    check (readable (local, o.timeout_ms), "relay Initial timeout");
    const auto initial = recv (local, buffer, sizeof buffer, 0);
    check (initial > 0 && send (remote, buffer, initial, 0) == initial, "forward Initial");
    check (readable (remote, o.timeout_ms) && recv (remote, buffer, sizeof buffer, 0) > 0,
           "relay server flight timeout");
    ctl.write ("server-flight-held");
    ctl.expect ("listener-stopped");
    check (!peer.connected, "handshake unexpectedly completed");
    client.shutdown (peer);
    until (o, "relay connection did not stop", [&] { return peer.stopped.load (); });
    client.close_peer (peer);
    close (local);
    close (remote);
    ctl.write ("closed");
}

void run_quic_client (const options &o, const control &ctl)
{
    quic_client client (o);
    sampler samples{client.api, o};
    if (o.scenario == "handshake") {
        ctl.expect ("go");
        handshake_client (o, ctl, client);
        samples.sample ("closed", 1, 0);
        return;
    }
    auto data = packet (o.frame);
    QUIC_BUFFER buffer = {static_cast<uint32_t> (data.size ()), data.data ()};
    const size_t count = o.connections;
    for (int cycle = 1; cycle <= o.cycles; ++cycle) {
        ctl.expect ("go");
        std::unique_ptr<quic_peer[]> peers (new quic_peer[count]);
        // Bootstrap buffers stay alive until the stream releases them.
        std::vector<std::vector<uint8_t>> packets;
        std::vector<QUIC_BUFFER> boot (count);
        packets.reserve (count);
        for (size_t i = 0; i < count; ++i) {
            packets.emplace_back (packet (10, static_cast<uint32_t> (i)));
            boot[i] = {10, packets.back ().data ()};
        }
        totals stats;
        for (size_t first = 0; first < count; first += o.batch) {
            const size_t end = std::min (first + o.batch, count);
            for (size_t i = first; i < end; ++i)
                client.open (peers[i], o.host, o.port);
            until (o, "QUIC connect batch timed out", [&] {
                for (size_t i = first; i < end; ++i) {
                    check (!peers[i].stopped, "QUIC connection stopped during open");
                    if (!peers[i].connected)
                        return false;
                }
                return true;
            });
            for (size_t i = first; i < end; ++i)
                client.open_stream (peers[i]);
            until (o, "QUIC stream start timed out", [&] {
                for (size_t i = first; i < end; ++i) {
                    const auto rc = peers[i].stream_status.load ();
                    if (rc == QUIC_STATUS_PENDING)
                        return false;
                    quic_check (rc, "stream start");
                }
                return true;
            });
            for (size_t i = first; i < end; ++i)
                client.send_frame (peers[i], boot[i], 1, stats);
            samples.tick ("opening", cycle, end);
        }
        ctl.expect ("open");
        stats = {};
        samples.sample ("open", cycle, count);
        const auto start = clock_type::now ();
        if (o.scenario == "limit") {
            quic_peer rejected;
            client.open (rejected, o.host, o.port);
            until (o, "expected cap rejection", [&] {
                check (!rejected.connected, "overflow connection became connected");
                return rejected.stopped.load ();
            });
            client.close_peer (rejected);
            std::printf ("overflow,%d,1,0\n", cycle);
            ctl.write ("overflow-closed");
            ctl.expect ("close");
        } else if (o.scenario == "churn") {
            const auto order = close_order (o);
            const auto transfer = [&] {
                size_t live = 0;
                for (size_t i = 0; i < count; ++i) {
                    client.send_frame (peers[i], buffer, 2, stats);
                    live += !peers[i].stopped;
                }
                samples.tick ("churn", cycle, live);
            };
            until (o, "no server traffic before churn", [&] {
                transfer ();
                return readable (ctl.fd, 0) && std::any_of (peers.get (), peers.get () + count,
                  [](const quic_peer &p) { return p.received > 0; });
            });
            ctl.expect ("churn-close");
            ctl.write ("churn-close");
            const auto race_start = clock_type::now ();
            size_t next = count / 2;
            until (o, "client churn incomplete", [&] {
                transfer ();
                const size_t due = std::min (count, count / 2 + size_t (elapsed_ms (race_start) / 5 + 1) * o.batch);
                for (; next < due; ++next) {
                    auto &p = peers[order[next]];
                    check (!p.stopped, "client-owned churn connection closed early");
                    client.shutdown (p);
                }
                return next == count;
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
                if (sends)
                    for (size_t i = 0; i < count; ++i)
                        client.send_frame (peers[i], buffer, depth, stats);
                read_bytes ();
            };
            const auto before_resume = [&] {
                if (sends)
                    for (size_t i = 0; i < count; ++i) {
                        const auto blocked = client.blocked_us (peers[i]);
                        stats.blocked_us += blocked;
                        stats.blocked_routes += blocked > 0;
                    }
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
            phase_fill (o, ctl, "client", cycle, samples, stats, fill, before_resume, drain,
                        [&] { return count; });
            check (!sends || stats.blocked_routes > 0, "inbound fill never reached flow control");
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
        std::printf ("shutdown,client,%llu\n", sampler::ull (elapsed_ms (start)));
        ctl.write ("closed");
    }
}

struct tls_peer
{
    int fd = -1;
    SSL *ssl = nullptr;
    bool connected = false;
    bool bootstrap_sent = false;
    bool blocked = false;
    bool counted_block = false;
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
        fd = socket_at (address (o.host, o.port), SOCK_STREAM, false);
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
        if (!counted_block) {
            counted_block = true;
            ++stats.blocked_routes;
        }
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
    for (size_t i = 0; i < count; ++i)
        peers[i].counted_block = false;
    const auto drain = [&] {
        for (size_t i = 0; i < count; ++i)
            peers[i].drain (stats);
    };
    const auto fill = [&] {
        if (sends)
            for (size_t i = 0; i < count; ++i)
                peers[i].send_frame (frame, stats);
        if (!paused)
            drain ();
    };
    ctl.write ("fill-ready");
    ctl.expect ("fill");
    phase_fill (o, ctl, "client", 1, samples, stats, fill, [] {}, drain, [&] { return count; });
    ctl.write ("drained");
    ctl.expect ("close");
    for (size_t i = 0; i < count; ++i)
        peers[i].observe_credit (stats);
    std::printf ("resume,1,client,%llu\n", sampler::ull (stats.writable));
    peers.reset ();
    samples.sample ("closed", 1, 0);
    ctl.write ("closed");
}
}

int main (int argc, char **argv)
{
    std::setvbuf (stdout, nullptr, _IOLBF, 0);
    std::signal (SIGPIPE, SIG_IGN);
    const auto o = parse (argc, argv);
    const auto addr = address (o.host, o.control_port);
    const int listener = o.server ? socket_at (addr, SOCK_STREAM, true) : -1;
    if (o.server) {
        check (listen (listener, 1) == 0, "listen control");
        std::fprintf (stderr, "waiting for client on %s:%d\n", o.host.c_str (), o.control_port);
        check (readable (listener, o.timeout_ms), "waiting for control client");
    }
    const control ctl (o.server ? accept (listener, nullptr, nullptr) : socket_at (addr, SOCK_STREAM, false));
    check (ctl.fd >= 0, "accept control");
    if (o.server)
        close (listener);
    const timeval timeout = {o.timeout_ms / 1000, o.timeout_ms % 1000 * 1000};
    check (setsockopt (ctl.fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout) == 0,
           "SO_RCVTIMEO control");
    check (setsockopt (ctl.fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout) == 0,
           "SO_SNDTIMEO control");
    const std::string settings = o.scenario + (o.tls ? ",tls," : ",quic,")
      + std::to_string (o.connections) + "," + std::to_string (o.cycles) + ","
      + std::to_string (o.sndhwm) + "," + std::to_string (o.rcvhwm) + ","
      + std::to_string (o.frame) + "," + std::to_string (o.fill_ms) + "," + std::to_string (o.seed);
    ctl.write (settings);
    check (ctl.read () == settings, "server and client options differ");
    std::printf ("config,%s,%s,%d,%d\n", o.server ? "server" : "client", settings.c_str (),
                 o.batch, o.io_threads);
    std::puts ("sample,cycle,phase,elapsed_ms,ready_routes,fd_count,rss_kib,quic_conn_active,quic_conn_connected,quic_stream_active,quic_app_reject,quic_handshake_fail,proposed_budget_bytes,configured_budget_bytes");
    std::puts ("traffic,cycle,sender,accepted_tx_bytes,rx_before_resume,rx_after_resume,eagain,writable,client_cap_stalls,flow_blocked_us,blocked_routes,send_errors,canceled_sends");
    std::puts ("lifetime,cycle,ready_success,failed_checks,accepted,ready,disconnected,event_mismatches,remaining_ready_routes,close_ms,unpaired_accepted");
    if (o.server) {
        const QUIC_API_TABLE *api = nullptr;
        sampler process{nullptr, o};
        process.sample ("process_start", 0, 0);
        if (!o.tls)
            quic_check (MsQuicOpen2 (&api), "MsQuicOpen2 counters");
        sampler samples{api, o};
        run_server (o, ctl, samples);
        if (api)
            MsQuicClose (api);
        process.sample ("api_closed", o.cycles, 0);
    } else {
        if (o.tls)
            run_tls_client (o, ctl);
        else
            run_quic_client (o, ctl);
        ctl.expect ("done");
    }
    return 0;
}
