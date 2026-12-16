#include "perf_single_reqrep.hpp"

#include <algorithm>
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
            parts.front () = measurement.make_payload ();
            const auto received = metric::now_ns ();
            for (int64_t sent : {int64_t (0), int64_t (1), received + 1}) {
                require (metric::stamp_payload (parts.front ().data (), parts.front ().size (),
                                                header.run_id, metric::phase_active,
                                                header.msg_size, 0, sent),
                         "failed to stamp test payload");
                measurement.record (parts, received);
            }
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

void run_reqrep_without_reply_token ()
{
    zlink::context_t context;
    configure_context (context);
    zlink::dealer_socket_t requester (context);
    zlink::router_socket_t replier (context);
    configure_router (replier, "replier");
    setup_connected_pair (replier, requester, "inproc", "perf-missing-token", true);
    requester.send ().message (zlink::message_t::from ("one-way")).submit ();

    measurement_t measurement (64, measurement_kind::request_reply);
    run_reqrep (measurement, "DEALER_ROUTER_REQREP", "inproc", "current",
                requester, replier, [&] { return requester.request (); });
}

void check_batch_receive_timeout (std::chrono::milliseconds first_delay)
{
    zlink::context_t context;
    configure_context (context);
    zlink::pair_socket_t sender (context);
    zlink::pair_socket_t receiver (context);
    setup_connected_pair (receiver, sender, "inproc", "perf-batch-receive");
    zlink::poller_t poller;
    poller.add (receiver, zlink::poll_event_flag_t::pollin, 0);
    zlink::received_t message;
    auto receive = [&receiver] (zlink::received_t &received, zlink::recv_flags_t flags) {
        return receiver.recv (received, flags);
    };

    const auto finish_timeout = first_delay == 0ms ? 20ms : 200ms;
    bool received_first = false;
    auto active_started = std::chrono::steady_clock::time_point{};
    measurement_t measurement (64);
    try {
        measurement.run ("PAIR", "inproc", "current", [&] {
            auto payload = measurement.make_payload ();
            metric::header_t header{};
            require (metric::decode_header (payload.data (), payload.size (), &header),
                     "failed to decode test payload");
            if (header.phase != metric::phase_active) {
                std::this_thread::sleep_for (1ms);
                return;
            }

            active_started = std::chrono::steady_clock::now ();
            std::this_thread::sleep_until (active_started + first_delay);
            sender.send ().message (zlink::message_t::from ("first")).submit ();
            receive_batch_message (message, receive, measurement, poller, finish_timeout, true);
            require (message.parts ().size () == 1
                       && message.parts ().front ().to_string () == "first",
                     "missing first batch part");
            received_first = true;
            message.close ();
            receive_batch_message (message, receive, measurement, poller, finish_timeout, false);
        });
    }
    catch (const zlink::recv_error_t &error) {
        require (error.result () == zlink::recv_result_t::no_data, "unexpected receive error");
        require (received_first, "expected the first receive to complete");
        const auto elapsed = std::chrono::steady_clock::now () - active_started;
        require (elapsed >= 950ms + finish_timeout, "RCVTIMEO expired before batch finish");
        require (elapsed < std::max (1000ms + finish_timeout, first_delay) + 75ms,
                 "receive exceeded the batch finish deadline");
        std::cout << "first receive after " << first_delay.count ()
                  << " ms with missing remainder"
                  << " failed after "
                  << std::chrono::duration_cast<std::chrono::milliseconds> (elapsed).count ()
                  << " ms\n";
        return;
    }
    throw std::runtime_error ("expected batch receive timeout");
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
        expect_failure (run_reqrep_without_reply_token, "REQREP message has no reply token");
        check_batch_receive_timeout (0ms);
        check_batch_receive_timeout (1120ms);
        check_batch_receive_timeout (1250ms);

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
