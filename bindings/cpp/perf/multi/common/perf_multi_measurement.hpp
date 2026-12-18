#ifndef PERF_MULTI_MEASUREMENT_HPP
#define PERF_MULTI_MEASUREMENT_HPP

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <iomanip>
#include <sstream>
#include <vector>
#include "perf_metric_header.hpp"

namespace perf_multi_measurement
{
static const uint64_t settle_ns = 500000000ULL;
static constexpr std::chrono::nanoseconds settle_duration (settle_ns);
static constexpr std::chrono::milliseconds phase_drain_limit (60000);
static const uint64_t recheck_below_ms = 1;
static const uint64_t max_wait_ms = 50;
static const uint64_t ns_per_ms = 1000000ULL;

static constexpr size_t max_burst_per_sender = 64;

class message_burst_t
{
  public:
    bool complete ()
    {
        if (++_count < max_burst_per_sender)
            return false;
        _count = 0;
        return true;
    }

    void reset () { _count = 0; }

  private:
    size_t _count = 0;
};

// Throughput remains the saturated receive window. Latency uses the same
// received records/active second at 80%, shared across all senders.
// After bounded drain, schedule at epoch + k/rate and sample after settling.
inline double target_rate (uint64_t active_received, double active_seconds)
{
    return active_seconds > 0.0 ? active_received / active_seconds * 0.8 : 0.0;
}

inline bool latency_sample (uint64_t sent_ns, uint64_t epoch_ns, double duration_seconds)
{
    return sent_ns >= epoch_ns + settle_ns
           && sent_ns
                < epoch_ns + settle_ns + static_cast<uint64_t> (duration_seconds * 1000000000.0);
}

struct schedule_t
{
    schedule_t (double rate_, uint64_t epoch_ns_) :
        accepted_count (0), late_count (0), rate (rate_), epoch_ns (epoch_ns_)
    {
    }

    uint64_t next_ns () const
    {
        return epoch_ns
               + (rate > 0.0 ? static_cast<uint64_t> (static_cast<long double> (accepted_count)
                                                      * 1000000000.0L / rate)
                             : 0);
    }

    bool due (uint64_t now_ns) const { return rate > 0.0 && now_ns >= next_ns (); }

    // Paced poll wait (PERF_MULTI_TEST_POLICY.md 5.1, C schedule_t::wait_ms): floor to ms,
    // cap at max_wait_ms, and 0 (recheck now) when less than recheck_below_ms remains so the
    // runner never sleeps past the next send.
    static std::chrono::milliseconds wait_ms (uint64_t now_ns, uint64_t end_ns)
    {
        if (now_ns >= end_ns)
            return std::chrono::milliseconds::zero ();
        const uint64_t ms = (end_ns - now_ns) / ns_per_ms;
        if (ms < recheck_below_ms)
            return std::chrono::milliseconds::zero ();
        return std::chrono::milliseconds (std::min (ms, max_wait_ms));
    }

    std::chrono::milliseconds wait_until_due_ms (uint64_t now_ns, uint64_t end_ns) const
    {
        return wait_ms (now_ns, std::min (end_ns, next_ns ()));
    }

    void accepted (uint64_t now_ns)
    {
        const uint64_t due_ns = next_ns ();
        if (now_ns > due_ns && now_ns - due_ns > 1000000ULL)
            ++late_count;
        ++accepted_count;
    }

    uint64_t accepted_count;
    uint64_t late_count;
    double rate;
    uint64_t epoch_ns;
};

inline void print_diagnostic (const char *pattern,
                              size_t msg_size,
                              uint64_t active_sends,
                              double active_seconds,
                              const schedule_t &schedule,
                              uint64_t active_received,
                              double paced_received_rate)
{
    std::ostringstream line;
    line << std::setprecision (12) << "BENCH_DIAG," << pattern << ',' << msg_size
         << ",active_sender_rate," << (active_seconds > 0 ? active_sends / active_seconds : 0)
         << ",target_sender_rate," << schedule.rate << ",latency_sends," << schedule.accepted_count
         << ",late_sends_gt_1ms," << schedule.late_count << ",received_rate,"
         << (active_seconds > 0 ? active_received / active_seconds : 0) << ",paced_received_rate,"
         << paced_received_rate;
    std::cout << line.str () << std::endl;
}
}
#endif
