/* SPDX-License-Identifier: MPL-2.0 */

#include "perf_multi_client_helpers.hpp"

#ifdef NDEBUG
#undef NDEBUG
#endif
#include <cassert>

namespace
{
const char client_id[] = "drain-client";
std::atomic<uint64_t> first_active{0};
std::atomic<uint64_t> first_paced{0};
bool inject_delay;
bool check_timeouts;
bool delayed_active;
bool delayed_paced;
bool delayed;
size_t late_active;

zlink_submit_result_t observe_request (void *socket,
                                       zlink_msg_t *part,
                                       zlink_send_flags_t flags,
                                       uint32_t timeout_ms,
                                       void *context,
                                       zlink_completion_id_t *id)
{
    perf_multi_metric::header_t header{};
    assert (perf_multi_metric::decode_payload_header (zlink_msg_data (part), zlink_msg_size (part),
                                                      &header));
    const auto result =
      perf_zlink_dealer_request_measurement_part (socket, part, flags, timeout_ms, context, id);
    if (result == ZLINK_SUBMIT_OK) {
        if (header.phase == perf_multi_metric::phase_active) {
            if (first_active.load () == 0)
                first_active.store (perf_multi_metric::now_ns ());
            // Keep the fixture below HWM so admission remains possible during the stall.
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
        } else if (header.phase == perf_multi_metric::phase_latency && first_paced.load () == 0)
            first_paced.store (perf_multi_metric::now_ns ());
    }
    return result;
}

int observe_receive (void *server,
                     const zlink_routing_id_t **rid,
                     zlink_reply_token_t *token,
                     zlink_msg_t *parts,
                     size_t capacity,
                     size_t *count,
                     zlink_recv_flags_t flags)
{
    const uint64_t start = first_active.load ();
    if (check_timeouts && start != 0 && !delayed_active) {
        delayed_active = true;
        std::this_thread::sleep_for (std::chrono::milliseconds (300));
    }
    if (inject_delay && !delayed && start != 0
        && perf_multi_metric::now_ns () >= start + 800000000ULL) {
        delayed = true;
        std::this_thread::sleep_for (std::chrono::milliseconds (900));
    }
    const int rc = zlink_router_recv (server, rid, token, parts, capacity, count, flags);
    if (rc == 0) {
        assert ((*rid)->size == sizeof (client_id) - 1);
        assert (std::memcmp ((*rid)->data, client_id, (*rid)->size) == 0);
        perf_multi_metric::header_t header{};
        assert (perf_multi_metric::decode_payload_header (zlink_msg_data (&parts[0]),
                                                          zlink_msg_size (&parts[0]), &header));
        if (check_timeouts && header.phase == perf_multi_metric::phase_latency
            && !delayed_paced) {
            delayed_paced = true;
            std::this_thread::sleep_for (std::chrono::milliseconds (300));
        }
        if (header.phase == perf_multi_metric::phase_active && first_paced.load () != 0)
            ++late_active;
    }
    return rc;
}
}

#define perf_zlink_dealer_request_measurement_part observe_request
#define zlink_router_recv observe_receive
#include "perf_multi_socket_reqrep.hpp"
#undef zlink_router_recv
#undef perf_zlink_dealer_request_measurement_part

int main (int argc, char **argv)
{
    using namespace perf_multi_socket_reqrep;
    inject_delay = argc > 1 && std::strcmp (argv[1], "delayed") == 0;
    check_timeouts = argc > 1 && std::strcmp (argv[1], "timeouts") == 0;
    ctx_guard_t context;
    socket_guard_t server (context.get (), ZLINK_SOCKET_ROUTER);
    socket_guard_t client (context.get (), ZLINK_SOCKET_DEALER);
    assert (context.valid () && server.valid () && client.valid ());
    assert (zlink_set_routing_id (client.get (), client_id, sizeof (client_id) - 1)
            == ZLINK_CONFIG_OK);
    const char *endpoint = "inproc://perf-reqrep-drain";
    assert (zlink_bind (server.get (), endpoint) == ZLINK_BIND_OK);
    assert (zlink_connect (client.get (), endpoint) == ZLINK_CONNECT_OK);

    endpoint_config_t config;
    config.pattern_name = "DEALER_ROUTER_REQREP";
    client_state_t state;
    state.slots.resize (1);
    state.slots[0].owner = &state;
    state.slots[0].socket = client.get ();
    state.events.resize (1);
    state.poller = zlink_poller_new ();
    assert (state.poller);
    assert (zlink_poller_add (state.poller, client.get (), &state.slots[0], ZLINK_POLLCOMPLETION)
            == ZLINK_CONFIG_OK);

    bool server_ok = false;
    std::thread receiver ([&] {
        server_ok =
          run_server_loop (server.get (), context.get (), 0, "inproc", ZLINK_SOCKET_ROUTER);
    });
    multi_bench_settings_t settings{};
    settings.duration_seconds = 1;
    settings.latency_duration_seconds = 1;
    unsigned long long replies = 0;
    bench_latency_stats_t latency{};
    bool ok;
    if (check_timeouts) {
        ok = run_measurement_window (config, &state, settings, 1, 64, 1.0, &replies, &latency);
        const auto active_failures = state.failed_completion_count;
        const auto active_received = replies;
        perf_multi_measurement::schedule_t schedule (10, perf_multi_metric::now_ns ());
        ok = run_measurement_window (config, &state, settings, 1, 64, 1.5, &replies, &latency,
                                     &schedule)
             && ok;
        state.schedule = NULL;
        perf_stop_requested ().store (true);
        receiver.join ();
        zlink_poller_destroy (&state.poller);
        std::cout << "300 ms delay: active successes=" << active_received
                  << ", active failures=" << active_failures
                  << ", paced failures=" << state.failed_completion_count
                  << ", first paced failure=" << state.first_failed_result << std::endl;
        assert (ok && server_ok && delayed_active && delayed_paced);
        assert (state.failed_completion_count > 0
                && state.first_failed_result == ZLINK_REQUEST_TIMED_OUT);
        assert (active_received > 0 && active_failures == 0);
        return 0;
    }
    ok = run_active_window (config, &state, settings, 1, 64, &replies, &latency);
    perf_stop_requested ().store (true);
    receiver.join ();
    zlink_poller_destroy (&state.poller);
    std::cout << (inject_delay ? "900 ms delay" : "control")
              << ": paced admission=" << (first_paced.load () != 0)
              << ", late active requests on the same RID=" << late_active << std::endl;
    assert (ok && server_ok && first_paced.load () != 0);
    assert (delayed == inject_delay);
    assert (late_active == 0);
}
