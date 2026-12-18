#ifndef PERF_MULTI_CLIENT_HELPERS_HPP
#define PERF_MULTI_CLIENT_HELPERS_HPP

#include "perf_common.hpp"
#include "perf_multi_measurement.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <string>
#include <vector>

namespace perf
{
namespace multi
{

// Echo clients keep their sockets open until every admitted record has been
// received. This counts teardown work only; it never gates active sends.
class echo_reply_drain_t
{
  public:
    explicit echo_reply_drain_t (size_t sockets) : _pending (sockets) {}

    // Admission can precede delivery of the sender continuation.
    void submitted (size_t slot) { ++_pending[slot]; }

    bool finished (size_t slot)
    {
        if (_pending[slot] == 0) {
            errno = EPROTO;
            return false;
        }
        --_pending[slot];
        return true;
    }

    bool empty () const
    {
        return std::all_of (_pending.begin (), _pending.end (), [] (size_t n) { return n == 0; });
    }

    // The diagnostic uses receipt time. The latency sample uses send time
    // and can therefore arrive during drain.
    bool record_echo (size_t slot, const perf_metric::header_t &header,
                      std::chrono::steady_clock::time_point deadline,
                      const perf_multi_measurement::schedule_t *schedule, int duration,
                      unsigned long long &received, bench_latency_sampler_t &latency)
    {
        if (!finished (slot))
            return false;
        if (header.phase == perf_metric::phase_drain_fence)
            return true;
        const auto now = perf_metric::now_ns ();
        if (!schedule) {
            if (now < std::chrono::duration_cast<std::chrono::nanoseconds> (
                        deadline.time_since_epoch ()).count ())
                ++received;
            return true;
        }
        if (perf_multi_measurement::latency_sample (now, schedule->epoch_ns, duration))
            ++received;
        if (header.sent_ts_ns > 0 && header.sent_ts_ns <= now
            && perf_multi_measurement::latency_sample (header.sent_ts_ns, schedule->epoch_ns, duration))
            latency.add (static_cast<double> (now - header.sent_ts_ns) * 0.5);
        return true;
    }

    void begin_dispatch () { _receive_burst.reset (); }

    template <typename TSubmit>
    void service_paced_reply (const perf_multi_measurement::schedule_t *schedule,
                              int receive_result,
                              TSubmit submit_due)
    {
        if (schedule && receive_result >= 0 && _receive_burst.complete ())
            submit_due ();
    }

  private:
    std::vector<size_t> _pending;
    perf_multi_measurement::message_burst_t _receive_burst;
};

// Both echo topologies use the same application poller and outstanding-echo
// accounting for active traffic and the one fence on each connection.
template <typename TLaunch, typename TDispatch>
async_task_t<bool> run_echo_senders (
  application_poller_coordinator_t &coordinator,
  size_t sockets,
  perf_metric::phase_t phase,
  std::chrono::steady_clock::time_point deadline,
  std::chrono::milliseconds paced_drain_timeout,
  perf_multi_measurement::schedule_t *schedule,
  echo_reply_drain_t &replies,
  TLaunch launch,
  TDispatch dispatch)
{
    using clock = std::chrono::steady_clock;
    const auto limit = phase == perf_metric::phase_active
      ? deadline + perf_multi_measurement::phase_drain_limit
      : clock::time_point::max ();
    const auto drain_timeout = schedule ? paced_drain_timeout
                                        : perf_multi_measurement::phase_drain_limit;
    std::vector<async_task_t<bool>> senders;
    senders.reserve (sockets);
    for (;;) {
        if (clock::now () >= limit)
            co_return false;
        const auto send_deadline = phase == perf_metric::phase_drain_fence ? limit : deadline;
        for (size_t slot = 0; slot < sockets; ++slot)
            senders.emplace_back (launch (slot, phase, send_deadline));

        if (!coordinator.run_until_senders_drained (
              deadline, drain_timeout, senders,
              [&] (const zlink::poll_event_t *events, size_t count) {
                  return dispatch (phase, events, count);
              },
              schedule, [&] { return replies.empty (); }, limit))
            co_return false;
        for (auto &sender : senders) {
            if (!co_await std::move (sender))
                co_return false;
        }
        if (phase != perf_metric::phase_active)
            co_return true;
        senders.clear ();
        phase = perf_metric::phase_drain_fence;
    }
}

inline std::string parse_endpoint_arg (int argc, char **argv)
{
    for (int i = 3; i + 1 < argc; ++i) {
        if (std::strcmp (argv[i], "--endpoint") == 0)
            return argv[i + 1];
    }
    return std::string ();
}

} // namespace multi
} // namespace perf

#endif
