#ifndef PERF_CPP_MULTI_REQREP_HPP
#define PERF_CPP_MULTI_REQREP_HPP

#include "perf_common.hpp"
#include "perf_common_multi.hpp"
#include "perf_client_helpers.hpp"
#include "perf_entry.hpp"
#include "perf_metric_header.hpp"
#include "perf_multi_measurement.hpp"

#include <atomic>
#include <csignal>
#include <deque>
#include <exception>
#include <unordered_map>
#include <memory>
#include <type_traits>

namespace perf
{
namespace multi
{
namespace reqrep
{

struct config_t
{
    const char *env_pattern;
    const char *result_pattern;
    bool routed_client;
    bool server_has_routing_id;
};

// PERF_MULTI_TEST_POLICY.md:386-388 / PERF_POLICY.md:483-486: the
// request/reply client prints CLIENT_DONE, keeps its request completion
// target sockets open, and closes them only after the runner has stopped the
// server and sent STOP.  Mirrors the C reference
// (bindings/c/perf/multi/common/perf_multi_socket_reqrep.hpp:722-731).
// PERF_POLICY.md:169-172 - the request timeout knob name and meaning are the
// C ones: PERF_MULTI_REQREP_TIMEOUT_MS (default 200), not the socket
// PERF_MULTI_RCVTIMEO_MS. C reference:
// bindings/c/perf/multi/common/perf_multi_socket_reqrep.hpp:573-574.
inline int request_timeout_ms ()
{
    // Read once per process: launch-time knob, and launch_request() calls this
    // for every submitted request, so a per-call getenv would put harness
    // instrumentation inside the measured path.
    static const int value =
      std::max (1, parse_positive_env ("PERF_MULTI_REQREP_TIMEOUT_MS", 200));
    return value;
}

inline bool wait_for_runner_stop_after_done ()
{
    std::string line;
    while (std::getline (std::cin, line)) {
        if (!line.empty () && line[line.size () - 1] == '\r')
            line.erase (line.size () - 1);
        if (line == "STOP" || line == "QUIT")
            return true;
    }
    return false;
}

struct client_completion_state_t
{
    explicit client_completion_state_t (size_t msg_size_) :
        run_id (1U),
        msg_size (msg_size_),
        deadline_ns (0),
        sample_start_ns (0),
        outstanding (0),
        completed (0),
        active_sends (0),
        fatal (false),
        latency ()
    {
    }

    const uint32_t run_id;
    const size_t msg_size;
    std::atomic<uint64_t> deadline_ns;
    std::atomic<uint64_t> sample_start_ns;
    std::atomic<unsigned long long> outstanding;
    std::atomic<unsigned long long> completed;
    uint64_t active_sends;
    std::atomic<bool> fatal;
    // Reply continuations and the sampler run on the application ready queue.
    bench_latency_sampler_t latency;
};

enum class logical_launch_t
{
    ready,
    launching,
    waiting_admission,
    fatal
};

struct logical_request_t
{
    logical_request_t () :
        payload (),
        launch (logical_launch_t::ready)
    {
    }

    std::vector<char> payload;
    std::atomic<logical_launch_t> launch;
};

struct bind_application_ready_queue_t
{
    perf::application_ready_queue_t &ready_queue;

    bool await_ready () const noexcept { return false; }

    template <typename TPromise>
    bool await_suspend (std::coroutine_handle<TPromise> continuation_) const noexcept
    {
        continuation_.promise ().zlink_bind_continuation_scheduler (ready_queue);
        return false;
    }

    void await_resume () const noexcept {}
};

template <typename SocketT> struct client_slot_t
{
    client_slot_t () :
        socket (),
        logical (),
        next_seq (1)
    {
    }

    std::unique_ptr<SocketT> socket;
    logical_request_t logical;
    uint64_t next_seq;
};

// This is an exceptional teardown path only.  A successfully accepted Core
// close resolves every admitted request through its terminal reply callback;
// keep the application queue alive until those callbacks have resumed and
// destroyed the detached request coroutines.  Returning after a bounded wait
// would leave the continuations with no queue owner.
template <typename SocketT>
inline void close_requesters_and_drain (
  std::vector<std::unique_ptr<client_slot_t<SocketT>>> &slots_,
  perf::application_ready_queue_t &ready_queue_,
  const std::shared_ptr<client_completion_state_t> &completion_)
{
    for (const std::unique_ptr<client_slot_t<SocketT>> &slot : slots_) {
        if (!slot || !slot->socket)
            continue;

        while (slot->socket->valid ()) {
            try {
                slot->socket->close ();
            }
            catch (const zlink::close_error_t &err) {
                if (err.result () == zlink::close_result_t::shutdown
                    && !slot->socket->valid ())
                    break;
                if (err.result () != zlink::close_result_t::busy)
                    // Core did not accept close, so it has not promised a
                    // terminal callback for each live detached coroutine.
                    // Destroying the queue in that state is unsafe.
                    std::terminate ();

                // A callback/API that entered before close admission is still
                // active.  Service the application handoff and retry; there
                // is deliberately no global teardown deadline.
                (void) ready_queue_.wait_and_run_ready_round_until (
                  std::chrono::steady_clock::now () + std::chrono::milliseconds (1));
            }
            catch (...) {
                // Same fail-closed policy as a non-busy close result.
                std::terminate ();
            }
        }
    }

    // Close has synchronously handed every accepted request its terminal
    // result.  This loop is quiescence, not a reply-timeout wait: it drains
    // only the finite continuation handoffs already owned by this queue.
    while (completion_->outstanding.load (std::memory_order_acquire) != 0) {
        (void) ready_queue_.run_ready_round ();
    }
}

template <typename SocketT> class client_bench_t
{
  public:
    client_bench_t (const config_t &config_,
                    const std::string &lib_name_,
                    const std::string &transport_,
                    size_t msg_size_,
                    const std::string &endpoint_,
                    const multi_bench_settings_t &settings_) :
        _config (config_),
        _lib_name (lib_name_),
        _transport (transport_),
        _msg_size (msg_size_),
        _endpoint (endpoint_),
        _target_rid (zlink::routing_id_t::from (std::string ("SERVER"))),
        _settings (settings_),
        _ctx (),
        _slots (),
        _monitors (),
        _ready_queue (),
        _completion_poller (),
        _completion_events (),
        _completion (std::make_shared<client_completion_state_t> (msg_size_))
    {
    }

    bool run ()
    {
        if (!setup ())
            return false;

        const int duration_s = std::max (1, _settings.duration_seconds);
        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (duration_s);
        _completion->deadline_ns.store (
          static_cast<uint64_t> (
            std::chrono::duration_cast<std::chrono::nanoseconds> (
              deadline.time_since_epoch ())
              .count ()),
          std::memory_order_release);

        size_t submit_cursor = 0;
        const size_t submit_count = _slots.size ();
        while (std::chrono::steady_clock::now () < deadline
               && !_completion->fatal.load (std::memory_order_acquire)) {
            const auto [ok, submitted] = submit_round (submit_cursor, submit_count);
            if (!ok || !progress_once (deadline, !submitted))
                break;
        }

        const int drain_timeout_ms = std::max (1, _settings.send_drain_timeout_ms);
        const auto drain_deadline =
          std::chrono::steady_clock::now () + std::chrono::milliseconds (drain_timeout_ms);
        while (_completion->outstanding.load (std::memory_order_acquire) != 0
               && std::chrono::steady_clock::now () < drain_deadline) {
            if (!progress_once (drain_deadline, true))
                break;
        }

        if (_completion->outstanding.load (std::memory_order_acquire) != 0) {
            std::cerr << "[perf-cpp-multi-reqrep] drain timeout size=" << _msg_size
                      << " outstanding="
                      << _completion->outstanding.load (std::memory_order_acquire)
                      << " drain_timeout_ms=" << drain_timeout_ms << std::endl;
            // Do not let a bounded benchmark drain tear down the queue below
            // suspended detached request coroutines.  The normal successful
            // measurement path above remains unchanged.
            close_requesters_and_drain (_slots, _ready_queue, _completion);
            return false;
        }

        const unsigned long long completed =
          _completion->completed.load (std::memory_order_acquire);
        if (_completion->fatal.load (std::memory_order_acquire)
            || _completion->outstanding.load (std::memory_order_acquire) != 0
            || completed == 0)
            return false;
        const unsigned long long active_completed = completed;
        const uint64_t epoch = static_cast<uint64_t> (perf_metric::now_ns ());
        perf_multi_measurement::schedule_t schedule (
          perf_multi_measurement::target_rate (active_completed, duration_s), epoch);
        const uint64_t paced_deadline_ns =
          epoch + perf_multi_measurement::settle_ns
          + static_cast<uint64_t> (_settings.latency_duration_seconds) * 1000000000ULL;
        const auto paced_deadline =
          std::chrono::steady_clock::time_point (std::chrono::nanoseconds (paced_deadline_ns));
        _completion->completed.store (0, std::memory_order_release);
        _completion->latency.reset ();
        _completion->sample_start_ns.store (epoch + perf_multi_measurement::settle_ns,
                                            std::memory_order_release);
        _completion->deadline_ns.store (paced_deadline_ns, std::memory_order_release);
        while (std::chrono::steady_clock::now () < paced_deadline
               && !_completion->fatal.load (std::memory_order_acquire)) {
            const auto [ok, submitted] = submit_round (submit_cursor, submit_count, &schedule);
            if (!ok)
                break;
            const auto now = static_cast<uint64_t> (perf_metric::now_ns ());
            const auto wake_ns = schedule.due (now)
                                   ? paced_deadline_ns
                                   : std::min (paced_deadline_ns, schedule.next_ns ());
            const auto wake_deadline =
              std::chrono::steady_clock::time_point (std::chrono::nanoseconds (wake_ns));
            if (!progress_once (wake_deadline, !submitted))
                break;
        }
        const auto paced_drain_deadline =
          std::chrono::steady_clock::now () + std::chrono::milliseconds (drain_timeout_ms);
        while (_completion->outstanding.load (std::memory_order_acquire) != 0
               && std::chrono::steady_clock::now () < paced_drain_deadline) {
            if (!progress_once (paced_drain_deadline, true))
                break;
        }
        if (_completion->outstanding.load (std::memory_order_acquire) != 0) {
            close_requesters_and_drain (_slots, _ready_queue, _completion);
            return false;
        }
        if (_completion->fatal.load (std::memory_order_acquire)
            || _completion->latency.count () == 0)
            return false;
        const bench_latency_stats_t latency = _completion->latency.snapshot ();
        print_client_result_lines (_lib_name, _config.result_pattern, _transport, _msg_size,
                                   active_completed, duration_s, 2.0, latency);
        perf_multi_measurement::print_diagnostic (
          _config.result_pattern, _msg_size, _completion->active_sends, duration_s, schedule,
          active_completed,
          _completion->completed.load ()
            / static_cast<double> (_settings.latency_duration_seconds));
        std::cout << "CLIENT_DONE," << _msg_size << std::endl;
        // Keep the request completion target sockets alive until the runner
        // has stopped the server and sent STOP
        // (PERF_MULTI_TEST_POLICY.md:386-388, PERF_POLICY.md:483-486).
        return wait_for_runner_stop_after_done ();
    }

  private:
    bool setup ()
    {
        try {
            const size_t payload_size = std::max<size_t> (_msg_size, perf_metric::header_size ());
            _slots.reserve (_settings.clients);
            _monitors.reserve (_settings.clients);
            for (size_t i = 0; i < _settings.clients; ++i) {
                std::unique_ptr<client_slot_t<SocketT>> slot (new client_slot_t<SocketT> ());
                slot->socket.reset (new SocketT (_ctx.ctx ()));
                if (!slot->socket || !slot->socket->valid ())
                    return false;
                const std::string rid = std::string ("client_") + std::to_string (i);
                slot->socket->set_routing_id (zlink::routing_id_t::from (
                  reinterpret_cast<const uint8_t *> (rid.data ()), rid.size ()));
                if constexpr (std::is_same<SocketT, zlink::router_socket_t>::value) {
                    slot->socket->options ().connect_routing_id (_target_rid);
                }
                apply_benchmark_socket_options (*slot->socket, _settings, _transport);
                if (!setup_tls_client (*slot->socket, _transport))
                    return false;
                _monitors.push_back (connect_monitor_t ());
                if (!open_connect_monitor (*slot->socket, _settings.monitor_hwm,
                                           _monitors.back ()))
                    return false;
                slot->socket->connect (_endpoint);
                slot->logical.payload.assign (payload_size, 'q');
                _slots.push_back (std::move (slot));
            }
            const bool ready = wait_connect_ready_all (_monitors, _settings.connect_ready_timeout_ms);
            for (size_t i = 0; i < _monitors.size (); ++i)
                close_connect_monitor (_monitors[i]);
            if (!ready || !recalculate_auto_hwm (_ctx))
                return false;
            _completion_events.resize (_slots.size ());
            for (size_t i = 0; i < _slots.size (); ++i) {
                _completion_poller.add (
                  *_slots[i]->socket,
                  zlink::poll_event_flag_t::pollcompletion, i);
            }
            return !_slots.empty ();
        }
        catch (const zlink::binding_error_t &) {
            return false;
        }
    }

    std::pair<bool, bool> submit_round (size_t &cursor_,
                                        size_t count_,
                                        perf_multi_measurement::schedule_t *schedule_ = NULL)
    {
        bool submitted = false;
        for (size_t offset = 0; offset < count_; ++offset) {
            const auto now = perf_metric::now_ns ();
            auto phase = perf_metric::phase_active;
            if (schedule_) {
                if (!schedule_->due (now))
                    break;
                phase = perf_multi_measurement::latency_sample (now, schedule_->epoch_ns,
                                                                _settings.latency_duration_seconds)
                          ? perf_metric::phase_latency
                          : perf_metric::phase_warmup;
            }
            // As in C REQREP, submit one request per sender visit.
            auto &slot = *_slots[cursor_];
            cursor_ = (cursor_ + 1) % _slots.size ();
            const auto previous_seq = slot.next_seq;
            if (!launch_request (slot, phase, schedule_)) {
                _completion->fatal.store (true, std::memory_order_release);
                return {false, submitted};
            }
            submitted |= slot.next_seq != previous_seq;
        }
        return {true, submitted};
    }

    bool progress_once (const std::chrono::steady_clock::time_point &deadline_,
                        bool wait_)
    {
        try {
            const auto end_ns =
              std::chrono::duration_cast<std::chrono::nanoseconds> (deadline_.time_since_epoch ())
                .count ();
            const auto wait =
              wait_ ? perf_multi_measurement::schedule_t::wait_ms (perf_metric::now_ns (), end_ns)
                    : std::chrono::milliseconds::zero ();
            (void) _completion_poller.wait (
              _completion_events.data (), _completion_events.size (),
              wait);
        }
        catch (const zlink::binding_error_t &) {
            _completion->fatal.store (true, std::memory_order_release);
            return false;
        }
        (void) _ready_queue.run_ready_round ();
        return true;
    }

    bool launch_request (client_slot_t<SocketT> &slot_,
                         perf_metric::phase_t phase_,
                         perf_multi_measurement::schedule_t *schedule_ = NULL)
    {
        const logical_launch_t launch =
          slot_.logical.launch.load (std::memory_order_acquire);
        if (launch == logical_launch_t::waiting_admission)
            return true;
        if (launch != logical_launch_t::ready)
            return false;

        const uint64_t sent_ns = perf_metric::now_ns ();
        if (!perf_metric::stamp_payload (slot_.logical.payload.data (),
                                         slot_.logical.payload.size (), _completion->run_id, phase_,
                                         _msg_size, slot_.next_seq, sent_ns))
            return false;

        slot_.logical.launch.store (logical_launch_t::launching,
                                    std::memory_order_release);
        submit_async_request (_ready_queue, *slot_.socket, _target_rid, &slot_.logical,
                              std::chrono::milliseconds (std::max (1, request_timeout_ms ())),
                              _completion, schedule_);
        switch (slot_.logical.launch.load (std::memory_order_acquire)) {
            case logical_launch_t::ready:
            case logical_launch_t::waiting_admission:
                ++slot_.next_seq;
                return true;
            case logical_launch_t::fatal:
                return false;
            case logical_launch_t::launching:
                return false;
        }
        return false;
    }

    static zlink::request_submission_t begin_request (
      SocketT &socket_, const zlink::routing_id_t &target_rid_,
      zlink::message_t request_, std::chrono::milliseconds timeout_)
    {
        if constexpr (std::is_same<SocketT, zlink::router_socket_t>::value) {
            if (measurement_part_count () == 2) {
                zlink::message_t tail = measurement_empty_part ();
                return std::move (socket_.request (target_rid_).message (request_))
                  .message (tail)
                  .timeout (timeout_)
                  .async ();
            }
            return std::move (socket_.request (target_rid_))
              .message (request_)
              .timeout (timeout_)
              .async ();
        } else {
            if (measurement_part_count () == 2) {
                zlink::message_t tail = measurement_empty_part ();
                return std::move (socket_.request ().message (request_))
                  .message (tail)
                  .timeout (timeout_)
                  .async ();
            }
            return std::move (socket_.request ())
              .message (request_)
              .timeout (timeout_)
              .async ();
        }
    }

    static void observe_reply (
      const std::shared_ptr<client_completion_state_t> &completion_,
      const std::vector<zlink::message_t> &parts_)
    {
        if (!measurement_parts_valid (parts_))
            return;
        perf_metric::header_t header;
        const uint64_t sample_start = completion_->sample_start_ns.load (std::memory_order_acquire);
        const perf_metric::phase_t phase =
          sample_start == 0 ? perf_metric::phase_active : perf_metric::phase_latency;
        if (perf_metric::decode_payload_header (parts_.front ().data (), parts_.front ().size (),
                                                &header)
            && perf_metric::is_expected (header, completion_->run_id, phase,
                                         completion_->msg_size)) {
            const uint64_t completion_ns = static_cast<uint64_t> (perf_metric::now_ns ());
            const bool in_window =
              phase == perf_metric::phase_active
                ? completion_ns < completion_->deadline_ns.load (std::memory_order_acquire)
                : header.sent_ts_ns > 0 && static_cast<uint64_t> (header.sent_ts_ns) >= sample_start
                    && static_cast<uint64_t> (header.sent_ts_ns)
                         < completion_->deadline_ns.load (std::memory_order_acquire);
            if (in_window) {
                if (phase == perf_metric::phase_latency) {
                    completion_->latency.add (
                      perf_metric::elapsed_latency_ns (completion_ns, header.sent_ts_ns) * 0.5);
                }
                completion_->completed.fetch_add (1, std::memory_order_relaxed);
            }
        }
    }

    static perf::detached_async_task_t
    submit_async_request (perf::application_ready_queue_t &ready_queue_,
                          SocketT &socket_,
                          const zlink::routing_id_t &target_rid_,
                          logical_request_t *logical_,
                          std::chrono::milliseconds timeout_,
                          std::shared_ptr<client_completion_state_t> completion_,
                          perf_multi_measurement::schedule_t *schedule_)
    {
        co_await bind_application_ready_queue_t{ready_queue_};
        try {
            zlink::message_t request = zlink::message_t::from (
              std::as_bytes (std::span<const char> (
                logical_->payload.data (), logical_->payload.size ())));
            if (!request.valid ()) {
                logical_->launch.store (logical_launch_t::fatal,
                                         std::memory_order_release);
                completion_->fatal.store (true, std::memory_order_release);
                co_return;
            }
            zlink::request_submission_t submission =
              begin_request (socket_, target_rid_, std::move (request), timeout_);
            completion_->outstanding.fetch_add (1, std::memory_order_release);
            const bool backpressured =
              submission.result == ZLINK_SUBMIT_BACKPRESSURED;
            if (submission.result != ZLINK_SUBMIT_OK && !backpressured)
                throw std::logic_error ("unexpected request submit result");
            const uint64_t due_ns = schedule_ ? schedule_->submitted () : 0;
            logical_->launch.store (
              backpressured ? logical_launch_t::waiting_admission
                            : logical_launch_t::ready,
              std::memory_order_release);
            try {
                if (backpressured) {
                    co_await std::move (submission.admitted);
                    logical_->launch.store (logical_launch_t::ready,
                                             std::memory_order_release);
                }
                const uint64_t admitted_ns = static_cast<uint64_t> (perf_metric::now_ns ());
                if (schedule_)
                    schedule_->accepted (admitted_ns, due_ns);
                else if (admitted_ns < completion_->deadline_ns.load (std::memory_order_acquire))
                    ++completion_->active_sends;
                std::vector<zlink::message_t> reply =
                  co_await std::move (submission.reply);
                observe_reply (completion_, reply);
            }
            catch (const zlink::request_error_t &err) {
                if (err.result () != zlink::request_result_t::timed_out)
                    completion_->fatal.store (true, std::memory_order_release);
            }
            catch (...) {
                completion_->fatal.store (true, std::memory_order_release);
                logical_->launch.store (logical_launch_t::fatal,
                                         std::memory_order_release);
            }
            completion_->outstanding.fetch_sub (1, std::memory_order_release);
            co_return;
        }
        catch (...) {
            logical_->launch.store (logical_launch_t::fatal,
                                     std::memory_order_release);
            completion_->fatal.store (true, std::memory_order_release);
        }
    }

    const config_t _config;
    const std::string _lib_name;
    const std::string _transport;
    const size_t _msg_size;
    const std::string _endpoint;
    const zlink::routing_id_t _target_rid;
    const multi_bench_settings_t _settings;
    ctx_guard_t _ctx;
    std::vector<std::unique_ptr<client_slot_t<SocketT>>> _slots;
    std::vector<connect_monitor_t> _monitors;
    perf::application_ready_queue_t _ready_queue;
    zlink::poller_t _completion_poller;
    std::vector<zlink::poll_event_t> _completion_events;
    std::shared_ptr<client_completion_state_t> _completion;
};

inline std::atomic<bool> &server_stop_flag ()
{
    static std::atomic<bool> flag (false);
    return flag;
}

inline void server_signal_handler (int)
{
    server_stop_flag ().store (true, std::memory_order_release);
}

inline bool submit_router_reply (zlink::received_t &received_)
{
    auto &parts = received_.parts ();
    try {
        if (parts.size () == 2)
            received_.reply ().message (parts.front ()).message (parts.back ()).submit ();
        else
            received_.reply ().message (parts.front ()).submit ();
        return true;
    }
    catch (const zlink::submit_error_t &err) {
        const int code = err.internal_errno ();
        if (err.result () == zlink::submit_result_t::backpressured
            && (code == EAGAIN || code == EWOULDBLOCK))
            return false;
        if (server_stop_flag ().load (std::memory_order_acquire) && (code == ENOTCONN || !code))
            return true;
        throw;
    }
}

inline std::string reply_key (const zlink::received_t &received_)
{
    const auto &rid = *received_.routing_id ();
    return std::string (reinterpret_cast<const char *> (rid.data ()), rid.size ());
}

inline bool run_server (const config_t &config_,
                        const std::string &lib_name_,
                        const std::string &transport_,
                        size_t msg_size_)
try {
    static_cast<void> (msg_size_);
    set_perf_pattern_env (config_.env_pattern);
    if (!is_supported_transport (transport_)) {
        std::cout << "UNSUPPORTED," << lib_name_ << "," << config_.result_pattern << ","
                  << transport_ << std::endl;
        return true;
    }
    const multi_bench_settings_t settings = resolve_multi_bench_settings ();
    ctx_guard_t ctx;
    zlink::router_socket_t server (ctx.ctx ());
    if (config_.server_has_routing_id)
        server.set_routing_id (zlink::routing_id_t::from (std::string ("SERVER")));
    apply_benchmark_socket_options (server, settings, transport_);
    if (!setup_tls_server (server, transport_))
        return false;
    const std::string endpoint = bind_and_resolve_endpoint (
      server, transport_, std::string ("cpp_") + config_.env_pattern, settings.server_bind_port);
    if (endpoint.empty () || !recalculate_auto_hwm (ctx))
        return false;

    server_stop_flag ().store (false, std::memory_order_release);
    std::signal (SIGINT, server_signal_handler);
#if defined(SIGTERM)
    std::signal (SIGTERM, server_signal_handler);
#endif
    std::thread ([] () {
        std::string line;
        while (std::getline (std::cin, line)) {
            if (line == "STOP" || line == "QUIT")
                break;
        }
        server_stop_flag ().store (true, std::memory_order_release);
    }).detach ();
    print_ready (endpoint);

    zlink::poller_t poller;
    poller.add (server, zlink::poll_event_flag_t::pollin, 0);
    zlink::poll_event_t event;
    std::deque<zlink::received_t> pending;
    std::unordered_map<std::string, size_t> pending_by_rid;
    using flags = zlink::poll_event_flag_t;
    while (!server_stop_flag ().load (std::memory_order_acquire)) {
        try {
            if (poller.wait (&event, 1, std::chrono::milliseconds (100)) == 0)
                continue;
        }
        catch (const zlink::binding_error_t &err) {
            if (err.internal_errno () == EINTR)
                continue;
            return false;
        }
        if (server_stop_flag ().load (std::memory_order_acquire))
            break;
        const bool was_empty = pending.empty ();
        if (static_cast<short> (event.revents) & ZLINK_POLLIN) {
            for (;;) {
                zlink::received_t received;
                const int rc = server.recv (received, zlink::recv_flags_t::dontwait);
                if (rc != 0) {
                    if (rc == static_cast<int> (zlink::recv_result_t::no_data) || errno == EAGAIN
                        || errno == EWOULDBLOCK || errno == EINTR)
                        break;
                    return false;
                }
                if (!measurement_parts_valid (received.parts ()) || !received.reply_token ()
                    || !received.routing_id ())
                    continue;
                // Keep later replies for the same route behind its blocked reply.
                if (!pending.empty ()) {
                    auto it = pending_by_rid.find (reply_key (received));
                    if (it != pending_by_rid.end ()) {
                        ++it->second;
                        pending.push_back (std::move (received));
                        continue;
                    }
                }
                if (!submit_router_reply (received)) {
                    pending_by_rid.emplace (reply_key (received), 1);
                    pending.push_back (std::move (received));
                }
            }
        }
        if ((static_cast<short> (event.revents) & ZLINK_POLLOUT) && !pending.empty ()) {
            auto &reply = pending.front ();
            if (submit_router_reply (reply)) {
                auto it = pending_by_rid.find (reply_key (reply));
                if (--it->second == 0)
                    pending_by_rid.erase (it);
            } else {
                pending.push_back (std::move (reply));
            }
            pending.pop_front ();
        }
        if (was_empty != pending.empty ())
            poller.modify (server, pending.empty () ? flags::pollin : flags::pollin | flags::pollout);
    }
    return true;
}
catch (const zlink::binding_error_t &err) {
    errno = err.internal_errno ();
    return false;
}

template <typename SocketT>
inline bool run_client (const config_t &config_,
                        const std::string &lib_name_,
                        const std::string &transport_,
                        size_t msg_size_,
                        const std::string &endpoint_)
{
    set_perf_pattern_env (config_.env_pattern);
    if (!is_supported_transport (transport_)) {
        std::cout << "UNSUPPORTED," << lib_name_ << "," << config_.result_pattern << ","
                  << transport_ << std::endl;
        return true;
    }
    client_bench_t<SocketT> bench (config_, lib_name_, transport_, msg_size_, endpoint_,
                                   resolve_multi_bench_settings ());
    return bench.run ();
}

} // namespace reqrep
} // namespace multi
} // namespace perf

#endif
