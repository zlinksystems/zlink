/* SPDX-License-Identifier: MPL-2.0 */
#include "comparison_wire.hpp"

#include <ctime>
#include <optional>

namespace perf::comparison
{
namespace
{
constexpr std::chrono::milliseconds receive_forever{-1};

struct barrier_t
{
    zlink::routing_id_t route;
    zlink::reply_token_t token;
    uint64_t total;
};

double cpu_seconds ()
{
    timespec cpu{};
    if (clock_gettime (CLOCK_PROCESS_CPUTIME_ID, &cpu) != 0)
        throw std::runtime_error ("cannot read target CPU clock");
    return cpu.tv_sec + cpu.tv_nsec / 1e9;
}
} // namespace

void run_peer (const std::string &mode, int size)
{
    zlink::context_t context;
    configure_hwm (context);
    zlink::router_socket_t socket (context);
    socket.options ().recv_timeout (receive_forever);
    socket.bind ("tcp://127.0.0.1:*");
    ready (socket.options ().last_endpoint ());
    const auto payload = payload_pattern (size);
    const auto cell = mode + "-" + std::to_string (size);
    std::string run;
    int streams = 0;
    std::string_view phase = "warmup";
    uint64_t total = 0, measured = 0;
    int64_t measure_start = 0;
    double cpu_start = 0;
    uint64_t applied_hwm = 0;
    std::optional<barrier_t> barrier;
    zlink::received_t envelope;
    while (socket.recv (envelope) == 0) {
        const auto received = ticks ();
        if (!envelope.is_single_part () || !envelope.routing_id ())
            throw std::runtime_error ("expected one routed part");
        const auto bytes = body (envelope.first_part ());
        const auto &token = envelope.reply_token ();
        if (bytes.starts_with ('!')) {
            if (!token || barrier)
                throw std::runtime_error ("invalid comparison barrier");
            if (run.empty () && bytes.starts_with ("!start ")) {
                const auto split = bytes.rfind (' ');
                if (split <= 7)
                    throw std::runtime_error ("invalid comparison start");
                run = bytes.substr (7, split - 7);
                streams = decimal<int> (bytes.substr (split + 1));
                if (streams <= 0)
                    throw std::runtime_error ("invalid stream count");
                auto ack = zlink::message_t::from ("OK");
                envelope.reply ().message (ack).submit ();
            } else {
                const std::string_view prefix = phase == "warmup" ? "!reset " : "!stop ";
                if (run.empty () || !bytes.starts_with (prefix))
                    throw std::runtime_error ("unexpected comparison barrier");
                barrier.emplace (*envelope.routing_id (), *token,
                                 decimal<uint64_t> (bytes.substr (prefix.size ())));
            }
        } else {
            if (run.empty () || token.has_value () != (mode == "request"))
                throw std::runtime_error ("unexpected workload operation kind");
            const parsed_t request (bytes);
            auto *client = yyjson_obj_get (request.root, "clientId");
            const auto stream = yyjson_get_sint (client);
            const auto sequence = decimal<uint64_t> (request.text ("sequence"));
            if (!yyjson_is_int (client) || stream < 0 || stream >= streams || sequence == 0)
                throw std::runtime_error ("invalid stream identity");
            const identity_t id{run, cell, phase, static_cast<int> (stream), sequence};
            id.validate (request, payload);
            decimal<int64_t> (request.text ("sentTicks"));
            if (!yyjson_is_null (yyjson_obj_get (request.root, "returnSpotId"))
                || !yyjson_is_null (yyjson_obj_get (request.root, "returnChannel")))
                throw std::runtime_error ("invalid return address");
            ++total;
            if (phase == "measured")
                ++measured;
            if (token) {
                json_t reply;
                id.encode (reply);
                reply.payload (request.text ("payload"));
                reply.text ("receivedTicks", std::to_string (received));
                reply.text ("clockDomainId", clock_domain);
                auto echo = zlink::message_t::from (reply.serialize ());
                envelope.reply ().message (echo).submit ();
            }
        }
        if (!barrier)
            continue;
        if (total > barrier->total)
            throw std::runtime_error ("target validated more operations than source submitted");
        if (total != barrier->total)
            continue;
        auto ack = zlink::message_t::from ("OK");
        socket.reply (barrier->route, barrier->token).message (ack).submit ();
        if (phase == "measured") {
            const double elapsed = (ticks () - measure_start) / 1e9;
            const uint64_t bytes_received = measured * size;
            json_t result;
            result.real ("peerMeasurementSeconds", elapsed);
            result.real ("peerCpuCores", (cpu_seconds () - cpu_start) / elapsed);
            result.number ("peerFramesReceived", measured);
            result.number ("peerFramesTotal", total);
            result.number ("peerBytesReceived", bytes_received);
            result.real ("peerFramesPerSecond", measured / elapsed);
            result.real ("peerBytesPerSecond", bytes_received / elapsed);
            result.number ("sendHwmBytes", socket.options ().send_hwm ().bytes ());
            result.number ("appliedHwmBytes", applied_hwm);
            print (result);
            return;
        }
        phase = "measured";
        cpu_start = cpu_seconds ();
        measure_start = ticks ();
        applied_hwm = context.core_hwm_budget_snapshot ().total_applied_hwm_bytes ();
        barrier.reset ();
    }
    throw std::runtime_error ("target receive ended before stop");
}
} // namespace perf::comparison
