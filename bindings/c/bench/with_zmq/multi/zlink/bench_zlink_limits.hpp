#ifndef BENCH_ZLINK_LIMITS_HPP
#define BENCH_ZLINK_LIMITS_HPP

#include <zlink.h>

#include <chrono>
#include <cstdint>
#include <cstdio>

namespace bench_zlink
{

inline void print_limit (const char *name, bool uniform, uint64_t sndhwm, uint64_t rcvhwm)
{
    // One unbuffered write cannot split a line that the program itself prints.
    std::fprintf (stderr, "%s,%llu,%llu\n", uniform ? name : "ZLINK_MIXED_HWM",
                  static_cast<unsigned long long> (sndhwm),
                  static_cast<unsigned long long> (rcvhwm));
}

// Both programs run on one machine and steady_clock is shared between them.
inline void print_time (const char *name)
{
    const auto now = std::chrono::steady_clock::now ().time_since_epoch ();
    std::fprintf (
      stderr, "%s,%lld\n", name,
      static_cast<long long> (std::chrono::duration_cast<std::chrono::nanoseconds> (now).count ()));
}

inline zlink_auto_hwm_budget_snapshot_t read_plan (void *context)
{
    zlink_auto_hwm_budget_snapshot_t plan = {};
    plan.abi_version = ZLINK_AUTO_HWM_BUDGET_SNAPSHOT_ABI_V1;
    plan.struct_size = sizeof (plan);
    if (zlink_ctx_get_auto_hwm_budget_snapshot (context, &plan) != ZLINK_CONFIG_OK)
        std::fprintf (stderr, "ZLINK_HWM_ERROR,%s\n", zlink_strerror (zlink_errno ()));
    return plan;
}

// Call after every pipe is connected and before the first measured window.
inline void report_start_limit (void *monitor, void *context, uint64_t pipes)
{
    zlink_monitor_status_t status = {};
    if (zlink_monitor_status (monitor, &status) != ZLINK_CONFIG_OK) {
        std::fprintf (stderr, "ZLINK_HWM_ERROR,%s\n", zlink_strerror (zlink_errno ()));
        return;
    }
    const uint64_t sndhwm = status.auto_hwm_applied_sndhwm_bytes;
    const uint64_t rcvhwm = status.auto_hwm_applied_rcvhwm_bytes;
    // The status holds the largest limit of any pipe. Every pipe shares it when
    // the plan covers no pipe yet, or covers all of them with this limit.
    const uint64_t planned = read_plan (context).total_planned_hwm_bytes;
    print_limit ("ZLINK_START_HWM", planned == 0 || planned == pipes * (sndhwm + rcvhwm), sndhwm,
                 rcvhwm);
}

// Call after the last measured window. Core changes a pipe limit only in a pass
// that records a new context plan, and a closed pipe alone does not start one.
// The recorded plan therefore still holds the last limit of the measured pipes.
inline void report_end_limit (void *context, uint64_t pipes)
{
    const auto plan = read_plan (context);
    const uint64_t directions = 2 * pipes;
    const uint64_t planned = plan.total_planned_hwm_bytes;
    const uint64_t limit = planned / directions;
    print_limit ("ZLINK_END_HWM",
                 planned % directions == 0 && planned == plan.total_applied_hwm_bytes, limit,
                 limit);
}

} // namespace bench_zlink

#endif
