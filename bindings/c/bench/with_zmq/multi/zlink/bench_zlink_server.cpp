// Runs a C perf server and reports the queue limit of its connected pipes before
// and after the measurement. The server's own AUTO_HWM_DETAIL line can be read
// before its clients are attached; Core then returns the unused socket default.
// This reader waits for every CONNECTION_READY event instead, and then exits.
//
// SENDSEND servers recalculate the plan once at that point, as the perf policy
// requires when the plan depends on the connection count
// (doc/perf/PERF_MULTI_TEST_POLICY.md:377-379). Without it a ROUTER pipe whose
// completion lane attaches last keeps the socket default until Core's delayed
// pass, about 3 seconds into the measurement. Core allows this call on any
// thread (core/doc/spec/core/systems/06-auto-hwm.en.md:166-181).

#include "bench_zlink_limits.hpp"

namespace bench_zlink
{
void *create_context ();
zlink_bind_result_t bind_and_report (void *socket, const char *endpoint);
zlink_close_result_t report_and_close (void *socket);
}

#define zlink_ctx_new bench_zlink::create_context
#define zlink_bind bench_zlink::bind_and_report
#define zlink_close bench_zlink::report_and_close
#include BENCH_ZLINK_SOURCE
#undef zlink_ctx_new
#undef zlink_bind
#undef zlink_close

namespace
{

void *context = nullptr;
void *reported_socket = nullptr;
uint64_t clients = 0;
std::thread reporter;
std::atomic<bool> stopped (false);

void report_when_connected (void *monitor)
{
    uint64_t ready = 0;
    while (ready < clients && !stopped.load (std::memory_order_acquire)) {
        zlink_pollitem_t item = {monitor, 0, ZLINK_POLLIN, 0};
        (void) perf_socket_poll (&item, 1, 20);
        zlink_socket_monitor_event_t event = {};
        while (zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT)
               == ZLINK_RECV_OK)
            ready = static_cast<uint64_t> (event.value);
    }
    if (ready >= clients) {
        if (BENCH_RECALCULATE && zlink_ctx_auto_hwm_recalculate (context) != ZLINK_CONFIG_OK)
            std::fprintf (stderr, "ZLINK_HWM_ERROR,%s\n", zlink_strerror (zlink_errno ()));
        bench_zlink::report_start_limit (monitor, context, clients);
        bench_zlink::print_time ("ZLINK_LIMIT_READY");
    }
    zlink_monitor_close (&monitor);
}

} // namespace

namespace bench_zlink
{

void *create_context ()
{
    context = zlink_ctx_new ();
    return context;
}

zlink_bind_result_t bind_and_report (void *socket, const char *endpoint)
{
    const auto result = zlink_bind (socket, endpoint);
    if (result != ZLINK_BIND_OK || reporter.joinable ())
        return result;
    // Open the monitor before any client knows the endpoint.
    zlink_socket_monitor_open_options_t options = {};
    options.events = ZLINK_SOCKET_MONITOR_EVENT_CONNECTION_READY;
    void *monitor = zlink_socket_monitor_open (socket, &options);
    if (monitor) {
        reported_socket = socket;
        clients = resolve_multi_bench_settings ().clients;
        reporter = std::thread (report_when_connected, monitor);
    }
    return result;
}

zlink_close_result_t report_and_close (void *socket)
{
    if (socket == reported_socket && reporter.joinable ()) {
        stopped.store (true, std::memory_order_release);
        reporter.join ();
        report_end_limit (context, clients);
    }
    return zlink_close (socket);
}

} // namespace bench_zlink
