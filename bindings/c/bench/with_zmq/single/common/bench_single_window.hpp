#ifndef BENCH_SINGLE_WINDOW_HPP
#define BENCH_SINGLE_WINDOW_HPP

#include "../../../../perf/single/common/perf_single_metric_header.hpp"

#include <algorithm>
#include <chrono>
#include <vector>

inline size_t single_batch_size (size_t payload_size, int sndhwm, int rcvhwm)
{
    // The C perf single policy limits a batch to 1024 messages and 4 MiB.
    constexpr size_t max_messages = 1024;
    constexpr size_t byte_budget = 4 * 1024 * 1024;
    size_t batch_size = std::max<size_t> (1, std::min (max_messages, byte_budget / payload_size));
    if (sndhwm > 0)
        batch_size = std::min (batch_size, static_cast<size_t> (sndhwm));
    if (rcvhwm > 0)
        batch_size = std::min (batch_size, static_cast<size_t> (rcvhwm));
    return batch_size;
}

template <typename LatencyBuilder, typename Send, typename Receive, typename Latency>
bool run_bench_oneway_window (std::vector<char> &payload,
                              size_t msg_size,
                              uint32_t run_id,
                              uint64_t &seq,
                              perf_single_metric::phase_t phase,
                              int seconds,
                              size_t batch_size,
                              Send send,
                              Receive receive,
                              unsigned long long &received,
                              Latency *latency)
{
    using clock = std::chrono::steady_clock;
    const bool active = phase == perf_single_metric::phase_active;
    const auto deadline = clock::now () + std::chrono::seconds (seconds);
    received = 0;
    LatencyBuilder samples;

    while (clock::now () < deadline) {
        size_t sent = 0;
        while (sent < batch_size && clock::now () < deadline) {
            if (!perf_single_metric::stamp_payload (
                  payload.data (), payload.size (), run_id, phase, msg_size, seq++,
                  perf_single_metric::now_ns ())
                || !send ())
                return false;
            ++sent;
        }

        for (size_t i = 0; i < sent; ++i) {
            perf_single_metric::header_t header;
            bool valid = false;
            if (receive (&header, &valid) <= 0)
                return false;
            if (!valid || !perf_single_metric::is_expected (header, run_id, phase, msg_size)
                || (active && clock::now () >= deadline))
                continue;

            ++received;
            if (active) {
                const int64_t now = static_cast<int64_t> (perf_single_metric::now_ns ());
                samples.add (now >= header.sent_ts_ns ? static_cast<double> (now - header.sent_ts_ns) / 1000.0
                                                      : 0.0);
            }
        }
    }

    if (received == 0)
        return false;
    if (active) {
        if (!latency)
            return false;
        *latency = samples.snapshot ();
    }
    return true;
}

#endif
