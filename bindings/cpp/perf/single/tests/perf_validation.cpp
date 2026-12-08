#include "perf_single_reqrep.hpp"

#include <iostream>
#include <sstream>
#include <string_view>
#include <thread>

namespace
{

using namespace perf::single;

void run_measurement (bool include_valid)
{
    measurement_t measurement (64);
    bool recorded_active = false;
    measurement.run ("PAIR", "inproc", "current", [&] {
        auto payload = measurement.make_payload ();
        metric::header_t header{};
        require (metric::decode_header (payload.data (), payload.size (), &header),
                 "failed to decode test payload");
        if (header.phase == metric::phase_active && !recorded_active) {
            recorded_active = true;
            const auto received_at = metric::now_ns ();
            std::vector<zlink::message_t> parts;
            parts.push_back (std::move (payload));
            measurement.record (parts, received_at); // Missing empty tail.
            parts.emplace_back (1);
            measurement.record (parts, received_at); // Nonempty tail.
            parts.back () = zlink::message_t (0);
            parts.front () = zlink::message_t (63);
            measurement.record (parts, received_at); // Wrong payload length.
            parts.front () = measurement.make_payload ();
            parts.front ().data ()[0] ^= std::byte{0xff};
            measurement.record (parts, received_at); // Wrong header magic.
            if (include_valid) {
                parts.front () = measurement.make_payload ();
                measurement.record (parts, metric::now_ns ());
            }
        }
        std::this_thread::sleep_for (10ms);
    });
}

struct request_with_extra_part_t
{
    zlink::request_operation_t request;

    auto message (zlink::message_t payload) &&
    {
        auto submit = std::move (request).message (std::move (payload));
        std::move (submit).message (zlink::message_t (0));
        return submit;
    }
};

void run_malformed_reqrep ()
{
    zlink::context_t context;
    configure_context (context);
    zlink::dealer_socket_t requester (context);
    zlink::router_socket_t replier (context);
    configure_router (replier, "replier");
    setup_connected_pair (replier, requester, "inproc", "perf-validation", true);
    measurement_t measurement (64, measurement_kind::request_reply);
    run_reqrep (measurement, "DEALER_ROUTER_REQREP", "inproc", "current",
                requester, replier, [&] {
                    return request_with_extra_part_t{requester.request ()};
                });
}

template <typename Operation>
void expect_failure (Operation operation, std::string_view reason)
{
    try {
        operation ();
    }
    catch (const std::runtime_error &error) {
        require (error.what () == reason, error.what ());
        return;
    }
    throw std::runtime_error ("expected failure: " + std::string (reason));
}

} // namespace

int main ()
{
    try {
        std::ostringstream output;
        auto *original = std::cout.rdbuf (output.rdbuf ());
        try {
            run_measurement (true);
        }
        catch (...) {
            std::cout.rdbuf (original);
            throw;
        }
        std::cout.rdbuf (original);
        require (output.str ().starts_with ("RESULT,current,PAIR,inproc,64,throughput,1.000\n"),
                 "expected exactly one valid message after malformed messages");
        expect_failure ([] { run_measurement (false); }, "no valid messages in active window");
        expect_failure (run_malformed_reqrep, "no valid messages in active window");

        zlink::context_t context;
        zlink::pair_socket_t socket (context);
        socket.options ().send_hwm (zlink::byte_count_t::bytes (1));
        socket.options ().recv_hwm (zlink::byte_count_t::bytes (0));
        measurement_t measurement (64);
        expect_failure ([&] { measurement.report_socket ("sender", socket); },
                        "socket HWM readback must be (0,0)");
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
    return 0;
}
