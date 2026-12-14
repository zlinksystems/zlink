// The binding is the client role: it sends on a bound STREAM socket to a
// separate raw TCP server process. STREAM exposes bind, not connect.
#include "../multi/common/perf_common.hpp"
#include "../multi/common/perf_stream_frame.hpp"

#include <nlohmann/json.hpp>

#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

extern char **environ;

namespace
{
using clock_t = std::chrono::steady_clock;
using json = nlohmann::json;

int64_t ticks ()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds> (
             clock_t::now ().time_since_epoch ())
      .count ();
}

std::string payload_pattern (int size)
{
    static constexpr char alphabet[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve (static_cast<size_t> ((size + 2) / 3 * 4));
    for (int i = 0; i < size; i += 3) {
        const auto byte = [] (int n) {
            return static_cast<unsigned> ((31 * n + 17 * (n / 251) + 29) % 256);
        };
        const unsigned value = (byte (i) << 16) | (i + 1 < size ? byte (i + 1) << 8 : 0)
                               | (i + 2 < size ? byte (i + 2) : 0);
        out += alphabet[(value >> 18) & 63];
        out += alphabet[(value >> 12) & 63];
        out += i + 1 < size ? alphabet[(value >> 6) & 63] : '=';
        out += i + 2 < size ? alphabet[value & 63] : '=';
    }
    return out;
}

int positive_int (const char *value, bool allow_zero)
{
    const std::string text (value);
    if (text.empty () || text.find_first_not_of ("0123456789") != std::string::npos)
        throw std::runtime_error ("invalid numeric argument");
    const int number = std::stoi (text);
    if (number < (allow_zero ? 0 : 1))
        throw std::runtime_error ("invalid numeric argument");
    return number;
}

// The peer validates frames in both modes and echoes typed requests in request mode.
int raw_peer (int port, bool request_mode, int payload_size, int lifetime_ms)
{
    const auto settings = perf::multi::resolve_multi_bench_settings ();
    const auto connect_deadline =
      clock_t::now () + std::chrono::milliseconds (settings.connect_ready_timeout_ms);
    int fd = ::socket (AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return 1;
    const int one = 1;
    ::setsockopt (fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    address.sin_port = htons (static_cast<uint16_t> (port));
    while (::connect (fd, reinterpret_cast<sockaddr *> (&address), sizeof address) != 0) {
        if (errno != ECONNREFUSED || clock_t::now () >= connect_deadline) {
            ::close (fd);
            return 1;
        }
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    char ready_frame[] = {'\0', '\0', '\0', '\0', '\0', '\0', 'R', 'E', 'A', 'D', 'Y'};
    perf::multi::write_stream_frame_header (reinterpret_cast<unsigned char *> (ready_frame), 0, 5);
    if (::send (fd, ready_frame, sizeof ready_frame, MSG_NOSIGNAL) != sizeof ready_frame) {
        ::close (fd);
        return 1;
    }
    const auto deadline = clock_t::now () + std::chrono::milliseconds (lifetime_ms);
    std::string received;
    std::string outbound;
    size_t offset = 0;
    bool failed = false;
    const std::string expected_payload = payload_pattern (payload_size);
    while (clock_t::now () < deadline) {
        pollfd item{fd, static_cast<short> (POLLIN | (!outbound.empty () ? POLLOUT : 0)), 0};
        const int ready = ::poll (&item, 1, perf::multi::stream_poll_interval.count ());
        if (ready < 0 || (item.revents & (POLLERR | POLLNVAL))) {
            failed = true;
            break;
        }
        if (item.revents & POLLIN) {
            char buffer[65536]; // Raw read buffer; frame size is validated below.
            const ssize_t size = ::recv (fd, buffer, sizeof buffer, MSG_DONTWAIT);
            if (size == 0)
                break;
            if (size < 0) {
                if (errno != EAGAIN && errno != EWOULDBLOCK) {
                    failed = true;
                    break;
                }
            } else {
                received.append (buffer, static_cast<size_t> (size));
                while (received.size () >= 6) {
                    if (received[0] || received[1])
                        return 2;
                    uint32_t network_length;
                    std::memcpy (&network_length, received.data () + 2, 4);
                    const uint32_t length = ntohl (network_length);
                    // The request's canonical 4096-byte payload encodes to 5464 bytes.
                    if (length == 0 || length > perf::multi::stream_max_frame_body_size)
                        return 2;
                    if (received.size () < 6 + length)
                        break;
                    const json request = json::parse (received.substr (6, length));
                    received.erase (0, 6 + length);
                    if (request == json{{"stop", true}}) {
                        ::close (fd);
                        return received.empty () ? 0 : 2;
                    }
                    if (request.at ("runId") != "binding-cpp"
                        || request.at ("payload") != expected_payload
                        || request.at ("clockDomainId") != "binding-cpp-steady"
                        || request.at ("clientId").get<int> () < 0
                        || request.at ("sequence").get<std::string> ().empty ()
                        || request.at ("correlationId").get<std::string> ().empty ())
                        return 2;
                    if (!request_mode)
                        continue;
                    const json reply = {{"runId", request.at ("runId")},
                                        {"cellId", request.at ("cellId")},
                                        {"resetSeq", request.at ("resetSeq")},
                                        {"phase", request.at ("phase")},
                                        {"clientId", request.at ("clientId")},
                                        {"sequence", request.at ("sequence")},
                                        {"correlationId", request.at ("correlationId")},
                                        {"receivedTicks", std::to_string (ticks ())},
                                        {"clockDomainId", "binding-cpp-steady"},
                                        {"payload", request.at ("payload")}};
                    const std::string body = reply.dump ();
                    std::string frame (6 + body.size (), '\0');
                    perf::multi::write_stream_frame_header (
                      reinterpret_cast<unsigned char *> (frame.data ()), 0, body.size ());
                    std::memcpy (frame.data () + 6, body.data (), body.size ());
                    outbound += frame;
                }
            }
        }
        if ((item.revents & POLLOUT) && !outbound.empty ()) {
            const ssize_t sent = ::send (fd, outbound.data () + offset, outbound.size () - offset,
                                         MSG_NOSIGNAL | MSG_DONTWAIT);
            if (sent > 0) {
                offset += static_cast<size_t> (sent);
                if (offset == outbound.size ()) {
                    outbound.clear ();
                    offset = 0;
                }
            } else if (sent < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
                failed = true;
                break;
            }
        }
    }
    ::close (fd);
    return !failed && received.empty () && clock_t::now () < deadline ? 0 : 2;
}

void stop_and_reap_peer (pid_t peer_pid)
{
    (void) ::kill (peer_pid, SIGTERM);
    int status = 0;
    (void) ::waitpid (peer_pid, &status, 0);
}

struct run_state_t
{
    explicit run_state_t (zlink::stream_socket_t &client_) : client (client_) {}

    zlink::stream_socket_t &client;
    perf::application_ready_queue_t ready_queue;
    std::optional<zlink::routing_id_t> route;
    std::string mode;
    std::string payload;
    std::vector<uint64_t> sequences;
    std::unordered_map<std::string, json> outstanding;
    int64_t measure_start = 0;
    int64_t measure_end = 0;
    uint64_t send_count = 0;
    uint64_t request_count = 0;
    uint64_t warmup_count = 0;
    uint64_t errors = 0;
    int active = 0;
    std::string first_error;
};

perf::detached_async_task_t submit (run_state_t *state, int stream)
{
    ++state->active;
    do {
        co_await state->ready_queue.schedule ();
        const int64_t started = ticks ();
        if (started >= state->measure_end || state->errors)
            break;
        const std::string seq = std::to_string (++state->sequences[static_cast<size_t> (stream)]);
        const json request = {
          {"runId", "binding-cpp"},
          {"cellId", state->mode + "-" + std::to_string (state->payload.size ())},
          {"resetSeq", "1"},
          {"phase", started >= state->measure_start ? "measure" : "warmup"},
          {"clientId", stream},
          {"sequence", seq},
          {"correlationId", std::to_string (stream) + ":" + seq},
          {"sentTicks", std::to_string (started)},
          {"clockDomainId", "binding-cpp-steady"},
          {"returnSpotId", nullptr},
          {"returnChannel", nullptr},
          {"payload", state->payload}};
        auto frame = perf::multi::stream_frame (request.dump ());
        if (!frame.valid ()) {
            state->first_error = "frame allocation failed";
            ++state->errors;
            break;
        }
        if (state->mode == "request")
            state->outstanding.emplace (request.at ("correlationId").get<std::string> (), request);
        try {
            auto submission = state->client.send (*state->route).message (frame).async ();
            co_await std::move (submission.admitted);
            const int64_t completed = ticks ();
            if (state->mode == "send") {
                if (started >= state->measure_start && completed < state->measure_end)
                    ++state->send_count;
                else if (started < state->measure_start)
                    ++state->warmup_count;
            }
        }
        catch (const std::exception &error) {
            state->first_error = error.what ();
            ++state->errors;
            break;
        }
        if (state->mode == "request")
            break; // The reply restarts this stream without limiting other streams.
    } while (true);
    --state->active;
}

void receive_reply (run_state_t &state, zlink::stream_packet_t &packet)
{
    const std::string body (reinterpret_cast<const char *> (packet.body ().data ()),
                            packet.body ().size ());
    const json reply = json::parse (body);
    const std::string correlation = reply.at ("correlationId").get<std::string> ();
    auto pending = state.outstanding.find (correlation);
    if (pending == state.outstanding.end ())
        throw std::runtime_error ("unknown echo correlation");
    const json &request = pending->second;
    for (const char *key :
         {"runId", "cellId", "resetSeq", "phase", "clientId", "sequence", "correlationId"}) {
        if (reply.at (key) != request.at (key))
            throw std::runtime_error ("echo identity mismatch");
    }
    if (reply.at ("payload") != state.payload
        || reply.at ("clockDomainId").get<std::string> ().empty ())
        throw std::runtime_error ("echo payload mismatch");
    (void) std::stoll (reply.at ("receivedTicks").get<std::string> ());
    const int stream = request.at ("clientId").get<int> ();
    if (request.at ("phase") == "measure" && ticks () < state.measure_end)
        ++state.request_count;
    else if (request.at ("phase") == "warmup")
        ++state.warmup_count;
    state.outstanding.erase (pending);
    if (ticks () < state.measure_end)
        submit (&state, stream);
}

int run (const char *self,
         const std::string &mode,
         int payload_size,
         int concurrency,
         int warmup,
         int duration)
{
    const auto settings = perf::multi::resolve_multi_bench_settings ();
    perf::multi::ctx_guard_t context;
    zlink::stream_socket_t client (context.ctx ());
    auto options = client.options ();
    options.recv_mode (zlink::stream_recv_mode_t::packet);
    options.tcp_no_delay (true);
    options.linger (std::chrono::milliseconds (0));
    if (!perf::multi::recalculate_auto_hwm (context))
        throw std::runtime_error ("STREAM auto HWM setup failed");
    perf::multi::connect_monitor_t monitor;
    if (!perf::multi::open_connect_monitor (client, settings.monitor_hwm, monitor))
        throw std::runtime_error ("STREAM monitor failed");
    client.bind ("tcp://127.0.0.1:0");
    const std::string endpoint = options.last_endpoint ();
    const std::string port = endpoint.substr (endpoint.rfind (':') + 1);
    const std::string lifetime =
      std::to_string ((warmup + duration) * 1000 + settings.connect_ready_timeout_ms
                      + settings.send_drain_timeout_ms);
    const std::string peer_mode = mode == "request" ? "request" : "send";
    const std::string peer_payload_size = std::to_string (payload_size);
    char *const peer_args[] = {const_cast<char *> (self),
                               const_cast<char *> ("--peer"),
                               const_cast<char *> (port.c_str ()),
                               const_cast<char *> (peer_mode.c_str ()),
                               const_cast<char *> (peer_payload_size.c_str ()),
                               const_cast<char *> (lifetime.c_str ()),
                               nullptr};
    pid_t peer_pid = 0;
    if (posix_spawn (&peer_pid, self, nullptr, nullptr, peer_args, environ) != 0)
        throw std::runtime_error ("raw peer spawn failed");
    bool peer_reaped = false;
    try {
        if (!perf::multi::wait_connect_ready_count (monitor, 1, settings.connect_ready_timeout_ms))
            throw std::runtime_error ("raw peer connection not ready");
        perf::multi::close_connect_monitor (monitor);
        if (!perf::multi::recalculate_auto_hwm (context))
            throw std::runtime_error ("STREAM auto HWM refresh failed");
        const uint64_t send_hwm_bytes = options.send_hwm ().bytes ();
        run_state_t state (client);
        const auto route_deadline =
          clock_t::now () + std::chrono::milliseconds (settings.connect_ready_timeout_ms);
        while (clock_t::now () < route_deadline && !state.route) {
            zlink::stream_packet_t packet;
            if (client.recv_packet (packet, zlink::recv_flags_t::dontwait) && packet.routing_id ()
                && packet.routing_id ()->size () > 0 && packet.body ().size () == 5
                && std::memcmp (packet.body ().data (), "READY", 5) == 0)
                state.route = *packet.routing_id ();
            else
                std::this_thread::sleep_for (std::chrono::milliseconds (1));
        }
        if (!state.route)
            throw std::runtime_error ("STREAM route not ready");
        state.mode = mode;
        state.payload = payload_pattern (payload_size);
        state.sequences.resize (static_cast<size_t> (concurrency));
        zlink::poller_t poller;
        poller.add (client,
                    zlink::poll_event_flag_t::pollin | zlink::poll_event_flag_t::pollcompletion, 0);
        const auto start = ticks ();
        state.measure_start = start + static_cast<int64_t> (warmup) * 1000000000LL;
        state.measure_end = state.measure_start + static_cast<int64_t> (duration) * 1000000000LL;
        const int64_t drain_deadline =
          state.measure_end + static_cast<int64_t> (settings.send_drain_timeout_ms) * 1000000LL;
        for (int stream = 0; stream < concurrency; ++stream)
            submit (&state, stream);
        while (ticks () < drain_deadline) {
            const auto completed =
              state.ready_queue.run_ready_round (static_cast<size_t> (concurrency));
            if (ticks () >= state.measure_end && state.active == 0
                && (mode == "send" || state.outstanding.empty ()))
                break;
            if (completed != 0)
                continue;
            zlink::poll_event_t event;
            try {
                if (poller.wait (&event, 1, perf::multi::stream_poll_interval) == 0)
                    continue;
                if (!state.errors && mode == "request"
                    && (static_cast<short> (event.revents)
                        & static_cast<short> (zlink::poll_event_flag_t::pollin))) {
                    for (;;) {
                        zlink::stream_packet_t packet;
                        if (!client.recv_packet (packet, zlink::recv_flags_t::dontwait))
                            break;
                        if (packet.routing_id () && packet.routing_id ()->size () > 0)
                            receive_reply (state, packet);
                    }
                }
            }
            catch (const std::exception &error) {
                state.first_error = error.what ();
                ++state.errors;
            }
            if (state.errors && state.active == 0)
                break;
        }
        if (!state.errors && (state.active || (mode == "request" && !state.outstanding.empty ()))) {
            state.first_error = "send drain timeout";
            ++state.errors;
        }
        poller.close ();
        // Never destroy a socket while a suspended admission still owns it.
        if (state.active) {
            stop_and_reap_peer (peer_pid);
            std::_Exit (1);
        }
        options.send_timeout (std::chrono::milliseconds (settings.send_drain_timeout_ms));
        auto stop_frame = perf::multi::stream_frame (json{{"stop", true}}.dump ());
        if (!stop_frame.valid ())
            throw std::runtime_error ("stop frame allocation failed");
        client.send (*state.route).message (stop_frame).submit ();
        int peer_exit_status = 0;
        const bool peer_ok = ::waitpid (peer_pid, &peer_exit_status, 0) == peer_pid
                             && WIFEXITED (peer_exit_status) && WEXITSTATUS (peer_exit_status) == 0;
        peer_reaped = true;
        if (!peer_ok) {
            state.first_error = "raw peer failed";
            ++state.errors;
        }
        const uint64_t count = mode == "send" ? state.send_count : state.request_count;
        const json artifact = {
          {"mode", mode},
          {"payloadSize", payload_size},
          {"concurrency", concurrency},
          {"warmupSeconds", warmup},
          {"durationSeconds", duration},
          {"completed", count},
          {"warmupCompleted", state.warmup_count},
          {"errors", state.errors},
          {"firstError", state.first_error},
          {"sendHwmBytes", send_hwm_bytes},
          {"completionBoundary", mode == "send" ? "send-admission" : "typed-echo"}};
        std::cout << artifact.dump (2) << std::endl;
        return state.errors || !count ? 1 : 0;
    }
    catch (...) {
        if (!peer_reaped)
            stop_and_reap_peer (peer_pid);
        throw;
    }
}
} // namespace

int main (int argc, char **argv)
{
    try {
        if (argc == 6 && std::string (argv[1]) == "--peer")
            return raw_peer (positive_int (argv[2], false), std::string (argv[3]) == "request",
                             positive_int (argv[4], false), positive_int (argv[5], false));
        if (argc != 6)
            throw std::runtime_error (
              "usage: MODE PAYLOAD_SIZE CONCURRENCY WARMUP_SECONDS DURATION_SECONDS");
        const std::string mode (argv[1]);
        const int payload_size = positive_int (argv[2], false);
        const int concurrency = positive_int (argv[3], false);
        const int warmup = positive_int (argv[4], true);
        const int duration = positive_int (argv[5], false);
        if ((mode != "send" && mode != "request") || (payload_size != 1024 && payload_size != 4096))
            throw std::runtime_error ("unsupported comparison cell");
        return run (argv[0], mode, payload_size, concurrency, warmup, duration);
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << std::endl;
        return 1;
    }
}
