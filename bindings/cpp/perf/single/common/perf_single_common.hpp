#ifndef PERF_SINGLE_COMMON_HPP
#define PERF_SINGLE_COMMON_HPP

#include "../../common/perf_tls.hpp"
#include "perf_single_latency.hpp"
#include "perf_single_metric_header.hpp"
#include "perf_single_runner.hpp"

#include <chrono>
#include <stdexcept>
#include <string>
#include <type_traits>

namespace perf::single
{

using namespace std::chrono_literals;
namespace metric = perf_single_metric;

inline void require (bool ok, const char *operation)
{
    if (!ok)
        throw std::runtime_error (operation);
}
void configure_context (zlink::context_t &ctx);

// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3.
inline constexpr std::chrono::milliseconds SINGLE_WARMUP_MS{1000};

enum class measurement_kind { one_way, request_reply };

class measurement_t
{
  public:
    explicit measurement_t (size_t size, measurement_kind kind = measurement_kind::one_way);

    template <typename Batch>
    bool run (const char *pattern, const std::string &transport, const std::string &lib,
              Batch batch)
    {
        run_phase (SINGLE_WARMUP_MS, metric::phase_warmup, batch);
        run_phase (std::chrono::seconds (duration), metric::phase_active, batch);
        return report (pattern, transport, lib);
    }

    zlink::message_t make_payload ();
    void record (const std::vector<zlink::message_t> &parts, int64_t received_at);
    std::chrono::milliseconds active_wait_timeout () const;
    bool wait_for_batch_finish_input (zlink::poller_t &poller,
                                      std::chrono::milliseconds timeout) const;
    void report_socket (const char *role, zlink::socket_t &socket) const;

    const size_t batch_size;
    const bool multipart;

  private:
    template <typename Batch>
    void run_phase (std::chrono::milliseconds window, metric::phase_t phase, Batch &batch)
    {
        current_phase = phase;
        start = metric::now_ns ();
        deadline = start +
                   std::chrono::duration_cast<std::chrono::nanoseconds> (window).count ();
        while (metric::now_ns () < deadline)
            batch ();
    }

    bool report (const char *pattern, const std::string &transport, const std::string &lib);

    const size_t message_size;
    const int duration;
    const uint32_t run_id = 1;
    uint64_t sequence = 0;
    std::vector<uint8_t> send_buffer;
    int64_t start = 0;
    int64_t deadline = 0;
    metric::phase_t current_phase = metric::phase_warmup;
    latency_stats_builder_t latency;
};

void setup_connected_pair (zlink::socket_t &binder, zlink::socket_t &connector,
                           const std::string &transport, const char *id,
                           bool binder_is_router = false, bool connector_is_router = false);
zlink::routing_id_t configure_router (zlink::router_socket_t &socket, const char *id);
void settle_pubsub ();
bool pubsub_no_drop ();
std::chrono::milliseconds single_send_timeout ();
std::chrono::milliseconds batch_receive_timeout (bool pubsub = false);

template <typename Operation>
auto with_payload (Operation operation, zlink::message_t payload, bool multipart)
{
    auto submit = std::move (operation).message (std::move (payload));
    if (multipart)
        std::move (submit).message (zlink::message_t (0));
    return submit;
}

inline void check_receive (int rc)
{
    if (rc != 0)
        throw zlink::recv_error_t (static_cast<zlink::recv_result_t> (rc));
}

template <typename Envelope, typename Receive>
int64_t receive_batch_message (Envelope &message, Receive &receive,
                               const measurement_t &measurement, zlink::poller_t &poller,
                               std::chrono::milliseconds timeout, bool first)
{
    using flags = zlink::recv_flags_t;
    const int no_data = static_cast<int> (zlink::recv_result_t::no_data);
    int rc = first ? no_data : receive (message, flags::dontwait);
    while (rc == no_data) {
        const auto active_wait = measurement.active_wait_timeout ();
        if (active_wait != 0ms) {
            zlink::poll_event_t event;
            poller.wait (&event, 1, active_wait);
        }
        // After the deadline, probe even the first receive before waiting.
        else if (!first && !measurement.wait_for_batch_finish_input (poller, timeout))
            break;
        rc = receive (message, flags::dontwait);
        first = false;
    }
    check_receive (rc);
    return metric::now_ns ();
}

template <typename Envelope, typename Socket, typename Send, typename Receive>
bool run_one_way (measurement_t &measurement, const char *pattern,
                  const std::string &transport, const std::string &lib,
                  Socket &receiver, Send send, Receive receive)
{
    Envelope message;
    zlink::poller_t poller;
    poller.add (receiver, zlink::poll_event_flag_t::pollin, 0);
    const auto timeout = batch_receive_timeout (std::is_same_v<Envelope, zlink::topic_message_t>);
    return measurement.run (pattern, transport, lib, [&] {
        for (size_t i = 0; i < measurement.batch_size; ++i)
            send (measurement.make_payload (), measurement.multipart);
        for (size_t i = 0; i < measurement.batch_size; ++i) {
            const auto received_at =
              receive_batch_message (message, receive, measurement, poller, timeout, i == 0);
            measurement.record (message.parts (), received_at);
            message.close ();
        }
    });
}

} // namespace perf::single

#endif
