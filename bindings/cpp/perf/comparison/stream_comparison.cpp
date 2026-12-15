// The binding is the client role: it sends on a bound STREAM socket to a
// separate raw TCP server process. STREAM exposes bind, not connect.
#include "../multi/common/perf_common.hpp"
#include "../multi/common/perf_stream_frame.hpp"

#include <nlohmann/json.hpp>


#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>


namespace
{
using clock_t = std::chrono::steady_clock;
using json = nlohmann::json;

std::string loaded_core_file ()
{
    std::ifstream maps ("/proc/self/maps");
    std::string line;
    std::string loaded;
    while (std::getline (maps, line)) {
        const auto offset = line.find ('/');
        if (offset == std::string::npos || line.find ("libzlink.so", offset) == std::string::npos)
            continue;
        const std::string path = line.substr (offset);
        if (!loaded.empty () && loaded != path)
            throw std::runtime_error ("multiple loaded Core libraries");
        loaded = path;
    }
    if (loaded.empty ())
        throw std::runtime_error ("loaded Core library not found");
    return loaded;
}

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

struct run_state_t
{
    explicit run_state_t (zlink::stream_socket_t &client_) : client (client_) {}

    zlink::stream_socket_t &client;
    perf::application_ready_queue_t ready_queue;
    std::optional<zlink::routing_id_t> route;
    std::string mode;
    std::string cell_id;
    std::string payload;
    std::vector<uint64_t> sequences;
    std::unordered_map<std::string, json> outstanding;
    int64_t measure_start = 0;
    int64_t measure_end = 0;
    uint64_t send_count = 0;
    uint64_t request_count = 0;
    uint64_t warmup_count = 0;
    uint64_t submitted = 0;
    uint64_t errors = 0;
    int active = 0;
    int started_streams = 0;
    int in_flight = 0;
    int measured_peak = 0;
    double measured_area = 0;

    void change_in_flight (int delta, int64_t now)
    {
        if (now >= measure_start && now < measure_end)
            measured_peak = std::max ({measured_peak, in_flight, in_flight + delta});
        if (now >= measure_end && measured_peak < in_flight)
            measured_peak = in_flight;
        measured_area += delta * static_cast<double> (measure_end - std::clamp (now, measure_start, measure_end));
        in_flight += delta;
    }
    std::string first_error;
};

perf::detached_async_task_t submit (run_state_t *state, int stream)
{
    ++state->active;
    if (state->sequences[static_cast<size_t> (stream)] == 0)
        ++state->started_streams;
    do {
        co_await state->ready_queue.schedule ();
        const int64_t started = ticks ();
        if (started >= state->measure_end || state->errors)
            break;
        const std::string seq = std::to_string (++state->sequences[static_cast<size_t> (stream)]);
        const std::string phase = started >= state->measure_start ? "measured" : "warmup";
        const std::string &cell_id = state->cell_id;
        const json request = {
          {"runId", "binding-comparison"},
          {"cellId", cell_id},
          {"resetSeq", phase == "warmup" ? "0" : "1"},
          {"phase", phase},
          {"clientId", stream},
          {"sequence", seq},
          {"correlationId", cell_id + "/" + phase + "/" + std::to_string (stream) + "/" + seq},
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
            state->change_in_flight (1, ticks ());
            auto submission = state->client.send (*state->route).message (frame).async ();
            ++state->submitted;
            co_await std::move (submission.admitted);
            const int64_t completed = ticks ();
            if (state->mode == "send") {
                state->change_in_flight (-1, completed);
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
    if (request.at ("phase") == "measured" && ticks () < state.measure_end)
        ++state.request_count;
    else if (request.at ("phase") == "warmup")
        ++state.warmup_count;
    state.change_in_flight (-1, ticks ());
    state.outstanding.erase (pending);
    if (ticks () < state.measure_end)
        submit (&state, stream);
}

int run (const std::string &mode,
         int payload_size,
         int concurrency,
         int warmup,
         int duration,
         int drain_timeout_ms)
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
    std::cout << endpoint << std::endl;
    std::cout.flush ();
    if (!perf::multi::wait_connect_ready_count (monitor, 1, settings.connect_ready_timeout_ms))
        throw std::runtime_error ("raw peer connection not ready");
    perf::multi::close_connect_monitor (monitor);
    if (!perf::multi::recalculate_auto_hwm (context))
        throw std::runtime_error ("STREAM auto HWM refresh failed");
    const uint64_t send_hwm_bytes = options.send_hwm ().bytes ();
    run_state_t state (client);
    zlink::poller_t poller;
    poller.add (client, zlink::poll_event_flag_t::pollin | zlink::poll_event_flag_t::pollcompletion,
                0);
    const auto route_deadline =
      clock_t::now () + std::chrono::milliseconds (settings.connect_ready_timeout_ms);
    while (clock_t::now () < route_deadline && !state.route) {
        zlink::stream_packet_t packet;
        if (client.recv_packet (packet, zlink::recv_flags_t::dontwait) && packet.routing_id ()
            && packet.routing_id ()->size () > 0 && packet.body ().size () == 5
            && std::memcmp (packet.body ().data (), "READY", 5) == 0)
            state.route = *packet.routing_id ();
        else {
            zlink::poll_event_t event;
            poller.wait (&event, 1, perf::multi::stream_poll_interval);
        }
    }
    if (!state.route)
        throw std::runtime_error ("STREAM route not ready");
    state.mode = mode;
    state.cell_id = mode + "-" + std::to_string (payload_size);
    state.payload = payload_pattern (payload_size);
    state.sequences.resize (static_cast<size_t> (concurrency));
    const auto start = ticks ();
    state.measure_start = start + static_cast<int64_t> (warmup) * 1000000000LL;
    state.measure_end = state.measure_start + static_cast<int64_t> (duration) * 1000000000LL;
    const int64_t drain_deadline =
      state.measure_end + static_cast<int64_t> (drain_timeout_ms) * 1000000LL;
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
    if (state.active)
        std::_Exit (1);
    options.send_timeout (std::chrono::milliseconds (drain_timeout_ms));
    auto stop_frame = perf::multi::stream_frame (json{{"stop", true}}.dump ());
    if (!stop_frame.valid ())
        throw std::runtime_error ("stop frame allocation failed");
    client.send (*state.route).message (stop_frame).submit ();
    const uint64_t count = mode == "send" ? state.send_count : state.request_count;
    json artifact = {{"mode", mode},
                     {"payloadSize", payload_size},
                     {"concurrency", concurrency},
                     {"peakInFlight", state.started_streams},
                     {"warmupSeconds", warmup},
                     {"durationSeconds", duration},
                     {"drainTimeoutMs", drain_timeout_ms},
                     {"completed", count},
                     {"submitted", state.submitted},
                     {"warmupCompleted", state.warmup_count},
                     {"errors", state.errors},
                     {"firstError", state.first_error},
                     {"sendHwmBytes", send_hwm_bytes},
                     {"completionBoundary", mode == "send" ? "send-admission" : "typed-echo"}};
    artifact["metrics"] = {{"load.inflight.max", std::to_string (state.measured_peak)},
                           {"load.inflight.mean", state.measured_area / (state.measure_end - state.measure_start)}};
    artifact["loadedCoreFile"] = loaded_core_file ();
    std::cout << artifact.dump (2) << std::endl;
    return state.errors || !count ? 1 : 0;
}
} // namespace

int main (int argc, char **argv)
{
    try {
        if (argc != 7)
            throw std::runtime_error ("usage: MODE PAYLOAD_SIZE CONCURRENCY WARMUP_SECONDS "
                                      "DURATION_SECONDS DRAIN_TIMEOUT_MS");
        const std::string mode (argv[1]);
        const int payload_size = positive_int (argv[2], false);
        const int concurrency = positive_int (argv[3], false);
        const int warmup = positive_int (argv[4], true);
        const int duration = positive_int (argv[5], false);
        const int drain_timeout_ms = positive_int (argv[6], false);
        if ((mode != "send" && mode != "request") || (payload_size != 1024 && payload_size != 4096))
            throw std::runtime_error ("unsupported comparison cell");
        return run (mode, payload_size, concurrency, warmup, duration, drain_timeout_ms);
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << std::endl;
        return 1;
    }
}
