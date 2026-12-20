/* SPDX-License-Identifier: MPL-2.0 */

#include "../common/perf_multi_routed_relay.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
#include <memory>
#include <optional>
#include <string>

int main ()
{
    zlink::context_t ctx;
    ctx.options ().auto_hwm_enabled (false);

    zlink::router_socket_t server (ctx);
    zlink::dealer_socket_t blocked (ctx);
    zlink::dealer_socket_t burst (ctx);

    const std::string endpoint = "inproc://perf-cpp-routed-relay-burst";
    server.options ().linger (std::chrono::milliseconds (0));
    server.options ().send_hwm (zlink::byte_count_t::bytes (1));
    server.options ().recv_hwm (zlink::byte_count_t::bytes (65536));
    server.options ().recv_timeout (std::chrono::milliseconds (2000));
    server.options ().mandatory (true);

    blocked.options ().linger (std::chrono::milliseconds (0));
    blocked.options ().recv_hwm (zlink::byte_count_t::bytes (1));
    blocked.options ().send_hwm (zlink::byte_count_t::bytes (65536));
    blocked.options ().recv_timeout (std::chrono::milliseconds (2000));
    blocked.set_routing_id (zlink::routing_id_t::from (std::string ("blocked-peer")));

    burst.options ().linger (std::chrono::milliseconds (0));
    burst.options ().recv_hwm (zlink::byte_count_t::bytes (65536));
    burst.options ().send_hwm (zlink::byte_count_t::bytes (65536));
    burst.options ().recv_timeout (std::chrono::milliseconds (2000));
    burst.set_routing_id (zlink::routing_id_t::from (std::string ("burst-peer")));

    server.bind (endpoint);
    blocked.connect (endpoint);
    burst.connect (endpoint);

    auto replies = std::make_shared<perf::multi::detail::routed_reply_state_t> ();
    std::optional<zlink::received_t> reserved;
    zlink::received_t received;
    std::atomic<bool> stop_requested (false);

    zlink::poller_t poller;
    poller.add (server, zlink::poll_event_flag_t::pollin | zlink::poll_event_flag_t::pollcompletion,
                0);
    zlink::poll_event_t event;

    for (int i = 0; i < 4; ++i) {
        auto payload = zlink::message_t::from (std::string ("b" + std::to_string (i)));
        zlink::message_t tail (0);
        blocked.send ().message (payload).message (tail).submit ();
    }
    assert (poller.wait (&event, 1, std::chrono::milliseconds (1000)) == 1);

    bool recv_drained = false;
    assert (perf::multi::drain_recv_burst (server, replies, reserved, received, stop_requested,
                                           &recv_drained));
    assert (recv_drained);
    assert (replies->pending > 0);
    assert (!reserved.has_value ());

    const size_t burst_total = perf_multi_measurement::max_burst_per_sender + 5;
    for (size_t i = 0; i < burst_total; ++i) {
        auto payload = zlink::message_t::from (std::string ("q" + std::to_string (i)));
        zlink::message_t tail (0);
        burst.send ().message (payload).message (tail).submit ();
    }
    assert (poller.wait (&event, 1, std::chrono::milliseconds (1000)) == 1);

    // Must yield after max_burst_per_sender so pending WRITABLE completions run first.
    recv_drained = true;
    assert (perf::multi::drain_recv_burst (server, replies, reserved, received, stop_requested,
                                           &recv_drained));
    assert (!recv_drained);
    assert (!reserved.has_value ());
    assert (replies->pending > 0);

    int received_blocked = 0;
    zlink::received_t echoed;
    for (int turn = 0; turn < 16 && received_blocked < 4; ++turn) {
        while (blocked.recv (echoed, zlink::recv_flags_t::dontwait) == 0) {
            const perf::multi::close_receive_record_t close_echo{echoed};
            ++received_blocked;
        }
        if (received_blocked == 4)
            break;
        poller.wait (&event, 1, std::chrono::milliseconds (1000));
    }
    assert (received_blocked == 4);
    assert (replies->pending == 0);
    assert (replies->error == 0);

    recv_drained = false;
    assert (perf::multi::drain_recv_burst (server, replies, reserved, received, stop_requested,
                                           &recv_drained));
    assert (recv_drained);
    assert (replies->error == 0);
    return 0;
}
