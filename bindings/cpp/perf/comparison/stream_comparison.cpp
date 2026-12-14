// Binding STREAM comparison: the binding owns the echo send; raw TCP peers
// provide the same framed peer used by the existing multi STREAM benchmark.
#include "../multi/common/perf_common.hpp"

#include <nlohmann/json.hpp>

#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <deque>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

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

std::string encoded_frame (const std::string &body)
{
    std::string frame (6, '\0');
    const uint32_t length = htonl (static_cast<uint32_t> (body.size ()));
    std::memcpy (frame.data () + 2, &length, 4);
    frame += body;
    return frame;
}

zlink::message_t message_frame (const std::string &body)
{
    zlink::message_t packet (6 + body.size ());
    if (!packet.valid ())
        return packet;
    auto *data = reinterpret_cast<unsigned char *> (packet.data ());
    data[0] = data[1] = 0;
    const uint32_t length = htonl (static_cast<uint32_t> (body.size ()));
    std::memcpy (data + 2, &length, 4);
    std::memcpy (data + 6, body.data (), body.size ());
    return packet;
}

struct run_state_t
{
    run_state_t (zlink::stream_socket_t &server_,
                 std::string mode_,
                 int concurrency_,
                 int warmup_,
                 int duration_,
                 std::string payload_) :
        server (server_),
        mode (std::move (mode_)),
        concurrency (concurrency_),
        warmup_seconds (warmup_),
        duration_seconds (duration_),
        payload (std::move (payload_))
    {
    }

    zlink::stream_socket_t &server;
    std::atomic<uint64_t> send_count{0};
    std::atomic<uint64_t> request_count{0};
    std::atomic<uint64_t> warmup_count{0};
    std::atomic<uint64_t> errors{0};
    std::atomic<uint64_t> admission_errors{0};
    std::string first_admission_error;
    std::string first_client_error;
    std::string first_server_error;
    std::atomic<bool> connected{false};
    std::atomic<bool> finished{false};
    std::atomic<int> in_flight{0};
    std::atomic<int64_t> measure_start{0};
    std::atomic<int64_t> measure_end{0};
    std::string mode;
    int concurrency;
    int warmup_seconds;
    int duration_seconds;
    std::string payload;
};

perf::detached_async_task_t admit_echo (std::shared_ptr<run_state_t> state,
                                        zlink::routing_id_t route,
                                        zlink::message_t frame,
                                        bool measured)
{
    try {
        auto submission = state->server.send (route).message (frame).async ();
        co_await std::move (submission.admitted);
        const int64_t now = ticks ();
        if (measured && now >= state->measure_start.load () && now < state->measure_end.load ()
            && state->mode == "send")
            ++state->send_count; // send-admission completion boundary
        else if (!measured)
            ++state->warmup_count;
    }
    catch (const std::exception &error) {
        if (state->admission_errors++ == 0)
            state->first_admission_error = error.what ();
        ++state->errors;
    }
    --state->in_flight;
}

void peer (std::shared_ptr<run_state_t> state, int port)
{
    int fd = ::socket (AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        state->first_client_error = std::strerror (errno);
        ++state->errors;
        state->finished = true;
        return;
    }
    const int one = 1;
    ::setsockopt (fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    address.sin_port = htons (static_cast<uint16_t> (port));
    if (::connect (fd, reinterpret_cast<sockaddr *> (&address), sizeof address) != 0) {
        state->first_client_error = std::strerror (errno);
        ++state->errors;
        ::close (fd);
        state->finished = true;
        return;
    }
    std::vector<uint64_t> sequences (static_cast<size_t> (state->concurrency), 0);
    std::unordered_map<std::string, json> outstanding;
    std::deque<std::string> outbound;
    std::deque<int> ready_streams;
    std::string transmit;
    size_t transmitted = 0;
    std::string receive;
    auto enqueue = [&] (int client_id) {
        const int64_t started = ticks ();
        if (started >= state->measure_end.load ())
            return;
        const std::string seq = std::to_string (++sequences[static_cast<size_t> (client_id)]);
        const json request = {
          {"runId", "binding-cpp"},
          {"cellId", state->mode + "-" + std::to_string (state->payload.size ())},
          {"resetSeq", "1"},
          {"phase", started >= state->measure_start.load () ? "measure" : "warmup"},
          {"clientId", client_id},
          {"sequence", seq},
          {"correlationId", std::to_string (client_id) + ":" + seq},
          {"sentTicks", std::to_string (started)},
          {"clockDomainId", "binding-cpp-steady"},
          {"returnSpotId", nullptr},
          {"returnChannel", nullptr},
          {"payload", state->payload}};
        outstanding.emplace (request.at ("correlationId").get<std::string> (), request);
        outbound.push_back (encoded_frame (request.dump ()));
    };
    for (int i = 0; i < state->concurrency; ++i)
        ready_streams.push_back (i);
    state->connected = true;
    while (state->measure_end.load () == 0 && state->errors.load () == 0)
        std::this_thread::yield ();
    // All logical streams are ready; the existing multi STREAM HWM bounds
    // simultaneous raw packets on this one physical route.
    const size_t route_capacity =
      std::min<size_t> (static_cast<size_t> (state->concurrency),
                        perf::multi::resolve_multi_default_hwm ("STREAM", 1));
    for (size_t i = 0; i < route_capacity; ++i) {
        const int client_id = ready_streams.front ();
        ready_streams.pop_front ();
        enqueue (client_id);
    }
    while (state->errors.load () == 0
           && (!outstanding.empty () || ticks () < state->measure_end.load ())) {
        if (transmit.empty () && !outbound.empty ()) {
            transmit = std::move (outbound.front ());
            outbound.pop_front ();
            transmitted = 0;
        }
        pollfd item{fd, static_cast<short> (POLLIN | (!transmit.empty () ? POLLOUT : 0)), 0};
        const int ready = ::poll (&item, 1, 100);
        if (ready < 0 || (item.revents & (POLLERR | POLLHUP | POLLNVAL))) {
            state->first_client_error = "peer poll failed";
            ++state->errors;
            break;
        }
        if (ready == 0)
            continue;
        if ((item.revents & POLLOUT) && !transmit.empty ()) {
            const ssize_t sent =
              ::send (fd, transmit.data () + transmitted, transmit.size () - transmitted,
                      MSG_NOSIGNAL | MSG_DONTWAIT);
            if (sent > 0) {
                transmitted += static_cast<size_t> (sent);
                if (transmitted == transmit.size ())
                    transmit.clear ();
            } else if (sent != -1 || (errno != EAGAIN && errno != EWOULDBLOCK)) {
                state->first_client_error = std::strerror (errno);
                ++state->errors;
                break;
            }
        }
        if (item.revents & POLLIN) {
            char buffer[65536];
            const ssize_t size = ::recv (fd, buffer, sizeof buffer, MSG_DONTWAIT);
            if (size <= 0) {
                if (size == 0 || (errno != EAGAIN && errno != EWOULDBLOCK)) {
                    state->first_client_error = size == 0 ? "peer closed" : std::strerror (errno);
                    ++state->errors;
                    break;
                }
            } else
                receive.append (buffer, static_cast<size_t> (size));
            try {
                while (receive.size () >= 6) {
                    if (receive[0] || receive[1])
                        throw std::runtime_error ("invalid echo frame header");
                    uint32_t network_length;
                    std::memcpy (&network_length, receive.data () + 2, 4);
                    const uint32_t length = ntohl (network_length);
                    if (length == 0 || length > 65536)
                        throw std::runtime_error ("invalid echo frame length");
                    if (receive.size () < 6 + length)
                        break;
                    const json reply = json::parse (receive.substr (6, length));
                    receive.erase (0, 6 + length);
                    const std::string correlation = reply.at ("correlationId").get<std::string> ();
                    auto pending = outstanding.find (correlation);
                    if (pending == outstanding.end ())
                        throw std::runtime_error ("unknown echo correlation");
                    const json &request = pending->second;
                    for (const char *key : {"runId", "cellId", "resetSeq", "phase", "clientId",
                                            "sequence", "correlationId"}) {
                        if (reply.at (key) != request.at (key))
                            throw std::runtime_error ("echo identity mismatch");
                    }
                    if (reply.at ("payload") != state->payload
                        || reply.at ("clockDomainId").get<std::string> ().empty ())
                        throw std::runtime_error ("echo payload mismatch");
                    (void) std::stoll (reply.at ("receivedTicks").get<std::string> ());
                    const int64_t completed = ticks ();
                    if (request.at ("phase") == "measure" && completed < state->measure_end.load ()
                        && state->mode == "request")
                        ++state->request_count; // typed-echo validation boundary
                    const int client_id = request.at ("clientId").get<int> ();
                    outstanding.erase (pending);
                    ready_streams.push_back (client_id);
                    if (ticks () < state->measure_end.load ()) {
                        const int next_id = ready_streams.front ();
                        ready_streams.pop_front ();
                        enqueue (next_id);
                    }
                }
            }
            catch (const std::exception &error) {
                state->first_client_error = error.what ();
                ++state->errors;
                break;
            }
        }
    }
    ::close (fd);
    state->finished = true;
}

void run_server (std::shared_ptr<run_state_t> state)
{
    zlink::poller_t poller;
    poller.add (state->server,
                zlink::poll_event_flag_t::pollin | zlink::poll_event_flag_t::pollcompletion, 0);
    while (!state->finished.load () || state->in_flight.load () != 0) {
        zlink::poll_event_t event;
        try {
            if (poller.wait (&event, 1, std::chrono::milliseconds (10)) == 0)
                continue;
            if ((static_cast<short> (event.revents)
                 & static_cast<short> (zlink::poll_event_flag_t::pollin))
                == 0)
                continue;
            for (;;) {
                zlink::stream_packet_t packet;
                if (!state->server.recv_packet (packet, zlink::recv_flags_t::dontwait))
                    break;
                if (!packet.routing_id () || packet.routing_id ()->size () == 0)
                    continue; // STREAM connect/disconnect notification
                const std::string body (reinterpret_cast<const char *> (packet.body ().data ()),
                                        packet.body ().size ());
                const json request = json::parse (body);
                json reply = {{"runId", request.at ("runId")},
                              {"cellId", request.at ("cellId")},
                              {"resetSeq", request.at ("resetSeq")},
                              {"phase", request.at ("phase")},
                              {"clientId", request.at ("clientId")},
                              {"sequence", request.at ("sequence")},
                              {"correlationId", request.at ("correlationId")},
                              {"receivedTicks", std::to_string (ticks ())},
                              {"clockDomainId", "binding-cpp-steady"},
                              {"payload", request.at ("payload")}};
                auto frame = message_frame (reply.dump ());
                if (!frame.valid ())
                    throw std::runtime_error ("echo frame allocation failed");
                ++state->in_flight;
                admit_echo (state, *packet.routing_id (), std::move (frame),
                            request.at ("phase") == "measure");
            }
        }
        catch (const std::exception &error) {
            state->first_server_error = error.what ();
            ++state->errors;
            break;
        }
    }
}

int positive_int (const char *value, bool allow_zero)
{
    const std::string text (value);
    const size_t digits = text.find_first_not_of ("0123456789");
    if (text.empty () || digits != std::string::npos)
        throw std::runtime_error ("invalid numeric argument");
    const int number = std::stoi (text);
    if (number < (allow_zero ? 0 : 1))
        throw std::runtime_error ("invalid numeric argument");
    return number;
}
} // namespace

int main (int argc, char **argv)
{
    try {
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
        perf::multi::ctx_guard_t context;
        zlink::stream_socket_t server (context.ctx ());
        auto options = server.options ();
        options.recv_mode (zlink::stream_recv_mode_t::packet);
        options.tcp_no_delay (true);
        options.linger (std::chrono::milliseconds (0));
        if (!perf::multi::recalculate_auto_hwm (context))
            throw std::runtime_error ("STREAM auto HWM setup failed");
        server.bind ("tcp://127.0.0.1:0");
        const std::string endpoint = options.last_endpoint ();
        const int port = std::stoi (endpoint.substr (endpoint.rfind (':') + 1));
        auto state = std::make_shared<run_state_t> (server, mode, concurrency, warmup, duration,
                                                    payload_pattern (payload_size));
        std::thread server_thread ([state] { run_server (state); });
        std::thread client_thread ([state, port] { peer (state, port); });
        const int64_t ready_deadline = ticks () + 10000000000LL;
        while (!state->connected.load () && state->errors.load () == 0 && ticks () < ready_deadline)
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
        if (!state->connected.load ())
            ++state->errors;
        if (!perf::multi::recalculate_auto_hwm (context))
            ++state->errors;
        const int64_t start = ticks () + static_cast<int64_t> (warmup) * 1000000000LL;
        state->measure_start.store (start);
        state->measure_end.store (start + static_cast<int64_t> (duration) * 1000000000LL);
        client_thread.join ();
        server_thread.join ();
        const uint64_t count =
          mode == "send" ? state->send_count.load () : state->request_count.load ();
        const json artifact = {
          {"mode", mode},
          {"payloadSize", payload_size},
          {"concurrency", concurrency},
          {"warmupSeconds", warmup},
          {"durationSeconds", duration},
          {"completed", count},
          {"warmupCompleted", state->warmup_count.load ()},
          {"errors", state->errors.load ()},
          {"admissionErrors", state->admission_errors.load ()},
          {"firstAdmissionError", state->first_admission_error},
          {"firstClientError", state->first_client_error},
          {"firstServerError", state->first_server_error},
          {"completionBoundary", mode == "send" ? "send-admission" : "typed-echo"}};
        std::cout << artifact.dump (2) << std::endl;
        return state->errors.load () == 0 && count > 0 ? 0 : 1;
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << std::endl;
        return 1;
    }
}
