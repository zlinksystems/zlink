// The binding is the client role: it sends on a bound STREAM socket to a
// separate raw TCP server process. STREAM exposes bind, not connect.
#include "../multi/common/perf_common.hpp"
#include "../multi/common/perf_stream_frame.hpp"
#include "comparison_wire.hpp"

#include <nlohmann/json.hpp>
#include <yyjson.h>


#include <algorithm>
#include <charconv>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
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

// Identity of one outstanding request. The echo must return exactly these values;
// the remaining identity fields (runId, cellId, resetSeq) are fixed per run or follow
// from the phase.
struct pending_request_t
{
    bool warmup = false;
    int stream = 0;
    std::string sequence;
};

constexpr std::string_view run_id = "binding-comparison";

const char *phase_name (bool warmup)
{
    return warmup ? "warmup" : "measured";
}

// Request body on the wire. yyjson is the JSON engine the C++ Framework codec uses,
// so the binding baseline and the Framework cell pay the same class of JSON cost
// (nlohmann's char-by-char lexer cost more than the binding send path itself).
std::string encode_request (const std::string &cell_id,
                            const std::string &payload,
                            const pending_request_t &request,
                            const std::string &correlation,
                            int64_t sent_ticks)
{
    yyjson_mut_doc *doc = yyjson_mut_doc_new (nullptr);
    if (!doc)
        throw std::bad_alloc ();
    yyjson_mut_val *root = yyjson_mut_obj (doc);
    yyjson_mut_doc_set_root (doc, root);
    const std::string ticks_text = std::to_string (sent_ticks);
    yyjson_mut_obj_add_strn (doc, root, "runId", run_id.data (), run_id.size ());
    yyjson_mut_obj_add_strn (doc, root, "cellId", cell_id.data (), cell_id.size ());
    yyjson_mut_obj_add_str (doc, root, "resetSeq", request.warmup ? "0" : "1");
    yyjson_mut_obj_add_str (doc, root, "phase", phase_name (request.warmup));
    yyjson_mut_obj_add_int (doc, root, "clientId", request.stream);
    yyjson_mut_obj_add_strn (doc, root, "sequence", request.sequence.data (),
                             request.sequence.size ());
    yyjson_mut_obj_add_strn (doc, root, "correlationId", correlation.data (), correlation.size ());
    yyjson_mut_obj_add_strn (doc, root, "sentTicks", ticks_text.data (), ticks_text.size ());
    yyjson_mut_obj_add_str (doc, root, "clockDomainId", "binding-cpp-steady");
    yyjson_mut_obj_add_null (doc, root, "returnSpotId");
    yyjson_mut_obj_add_null (doc, root, "returnChannel");
    yyjson_mut_obj_add_strn (doc, root, "payload", payload.data (), payload.size ());
    size_t length = 0;
    char *text = yyjson_mut_write (doc, 0, &length);
    yyjson_mut_doc_free (doc);
    if (!text)
        throw std::bad_alloc ();
    std::string body (text, length);
    std::free (text);
    return body;
}

std::string_view string_field (yyjson_val *object, const char *key)
{
    yyjson_val *value = yyjson_obj_get (object, key);
    if (!yyjson_is_str (value))
        throw std::runtime_error (std::string ("echo field is not a string: ") + key);
    return {yyjson_get_str (value), yyjson_get_len (value)};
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
    std::unordered_map<std::string, pending_request_t> outstanding;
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
        pending_request_t request;
        request.warmup = started < state->measure_start;
        request.stream = stream;
        request.sequence = std::to_string (++state->sequences[static_cast<size_t> (stream)]);
        std::string correlation = state->cell_id + "/" + phase_name (request.warmup) + "/"
                                  + std::to_string (stream) + "/" + request.sequence;
        auto frame = perf::multi::stream_frame (
          encode_request (state->cell_id, state->payload, request, correlation, started));
        if (!frame.valid ()) {
            state->first_error = "frame allocation failed";
            ++state->errors;
            break;
        }
        if (state->mode == "request")
            state->outstanding.emplace (std::move (correlation), std::move (request));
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
    const auto body = packet.body ();
    std::unique_ptr<yyjson_doc, decltype (&yyjson_doc_free)> doc (
      yyjson_read (reinterpret_cast<const char *> (body.data ()), body.size (), 0), &yyjson_doc_free);
    yyjson_val *reply = doc ? yyjson_doc_get_root (doc.get ()) : nullptr;
    if (!yyjson_is_obj (reply))
        throw std::runtime_error ("echo is not a JSON object");
    const std::string_view correlation = string_field (reply, "correlationId");
    auto pending = state.outstanding.find (std::string (correlation));
    if (pending == state.outstanding.end ())
        throw std::runtime_error ("unknown echo correlation");
    const pending_request_t &request = pending->second;
    yyjson_val *client_id = yyjson_obj_get (reply, "clientId");
    if (string_field (reply, "runId") != run_id || string_field (reply, "cellId") != state.cell_id
        || string_field (reply, "resetSeq") != (request.warmup ? "0" : "1")
        || string_field (reply, "phase") != phase_name (request.warmup)
        || !yyjson_is_int (client_id) || yyjson_get_int (client_id) != request.stream
        || string_field (reply, "sequence") != request.sequence)
        throw std::runtime_error ("echo identity mismatch");
    if (string_field (reply, "payload") != state.payload
        || string_field (reply, "clockDomainId").empty ())
        throw std::runtime_error ("echo payload mismatch");
    const std::string_view received = string_field (reply, "receivedTicks");
    long long received_ticks = 0;
    const auto parsed =
      std::from_chars (received.data (), received.data () + received.size (), received_ticks);
    if (parsed.ec != std::errc () || parsed.ptr != received.data () + received.size ())
        throw std::runtime_error ("echo receivedTicks is not an integer");
    const int stream = request.stream;
    if (!request.warmup && ticks () < state.measure_end)
        ++state.request_count;
    else if (request.warmup)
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
    state.payload = perf::comparison::payload_pattern (payload_size);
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
