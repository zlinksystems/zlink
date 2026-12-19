// Runs a C perf client and reports the queue limit of its connected pipes before
// and after the measurement. The client reads one monitor status just before its
// first window and closes its first socket after its last window.

#include "bench_multi_start_delay.hpp"
#include "bench_zlink_limits.hpp"

#include <thread>

namespace bench_zlink
{
void *create_context ();
zlink_config_result_t read_status_and_report (void *monitor, zlink_monitor_status_t *status);
zlink_close_result_t report_and_close (void *socket);
}

#define zlink_ctx_new bench_zlink::create_context
#define zlink_monitor_status bench_zlink::read_status_and_report
#define zlink_close bench_zlink::report_and_close
#include BENCH_ZLINK_SOURCE
#undef zlink_ctx_new
#undef zlink_monitor_status
#undef zlink_close

namespace
{
void *context = nullptr;
uint64_t measured_clients = 0;
}

namespace bench_zlink
{

void *create_context ()
{
    context = zlink_ctx_new ();
    return context;
}

zlink_config_result_t read_status_and_report (void *monitor, zlink_monitor_status_t *status)
{
    if (BENCH_SENDSEND)
        std::this_thread::sleep_for (sendsend_start_delay);
    // The first window opens only after this read, so this time is a lower bound.
    print_time ("ZLINK_WINDOW_AFTER");
    measured_clients = resolve_multi_bench_settings ().clients;
    report_start_limit (monitor, context, measured_clients);
    return zlink_monitor_status (monitor, status);
}

zlink_close_result_t report_and_close (void *socket)
{
    if (measured_clients != 0)
        report_end_limit (context, measured_clients);
    measured_clients = 0;
    return zlink_close (socket);
}

} // namespace bench_zlink
