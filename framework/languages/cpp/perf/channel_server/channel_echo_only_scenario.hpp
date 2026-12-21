/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

// §11.2 channel-echo-only. Question: what the same request costs over RouteMesh and over ClientServer. Roles: HTTP
// Client x1, Channel source x1 (this scenario), Channel target x1 (channel_echo_handler_t). Two Channel processes, manual
// RouteMesh or ClientServer, no Store and no objects. One operation = the source `route_client_t.request_to_channel(name,dto)
// .async<PerfEchoReply>()` through the typed identity and full-byte validation. 1024/4096 bytes JSON, request/ordinary.
// Physical connectors, Actor, Spot, worker and fanout metrics do not apply.

#include <application_ready_queue.hpp>
#include <perf/server/stream_loops.hpp>

namespace perf
{
// The typed Channel request handler of the target (§11.2, §10.5): the return value is the reply.
class channel_echo_handler_t
{
  public:
    using request_type = echo_request_t;
    using reply_type = echo_reply_t;
    explicit channel_echo_handler_t (role_t &role) : _role (role) {}

    echo_reply_t handle (const echo_request_t &request)
    {
        const auto received = now_ticks ();
        auto &measurement = _role.measurement;
        const handler_scope_t scope (measurement);
        try {
            scope.validate_echo (request);
            const auto reply = payload_pattern_t::reply (request, received);
            measurement.record_reply (request, received);
            if (measurement.in_setup ())
                measurement.set_setup_evidence (json::array (
                  {{{"kind", "typedProbeReply"},
                    {"source", "channel_echo_handler_t (echo_request_t -> echo_reply_t)"},
                    {"observedValue", request.correlation_id}}}));
            return reply;
        }
        catch (...) {
            measurement.record_diagnostic (std::current_exception ());
            throw;
        }
    }

  private:
    role_t &_role;
};

class channel_send_handler_t
{
  public:
    using message_type = echo_request_t;
    explicit channel_send_handler_t (role_t &role) : _role (role) {}

    void handle (const echo_request_t &request)
    {
        const handler_scope_t scope (_role.measurement);
        try {
            scope.validate_echo (request);
            _role.measurement.record_first_send_probe (request.correlation_id);
        }
        catch (...) {
            _role.measurement.record_diagnostic (std::current_exception ());
            throw;
        }
    }

  private:
    role_t &_role;
};

inline std::string comparison_correlation_id (const echo_request_t &request,
                                              const std::string &sequence)
{
    return request.cell_id + "/" + request.phase + "/" + std::to_string (request.client_id) + "/"
           + sequence;
}

inline void
update_comparison_operation (echo_request_t &request, std::uint64_t sequence, std::int64_t started)
{
    request.sequence = dec (sequence);
    request.correlation_id = comparison_correlation_id (request, request.sequence);
    request.sent_ticks = dec (started);
}

// Single-thread turn scheduler for comparison streams. Shares application_ready_queue_t with the
// binding comparison runner. next_turn() always runs on the app thread and enqueues locally;
// return_to_app() is the single boundary that hands Framework completions back to the app queue
// before validation, accounting, and stream completion.
class comparison_turn_scheduler_t
{
  public:
    comparison_turn_scheduler_t () : _app_thread_id (std::this_thread::get_id ()) {}

    comparison_turn_scheduler_t (const comparison_turn_scheduler_t &) = delete;
    comparison_turn_scheduler_t &operator= (const comparison_turn_scheduler_t &) = delete;

    class turn_awaiter_t
    {
      public:
        explicit turn_awaiter_t (comparison_turn_scheduler_t &scheduler) noexcept :
            _scheduler (scheduler)
        {
        }

        bool await_ready () const noexcept { return false; }

        template <typename TPromise>
        void await_suspend (std::coroutine_handle<TPromise> continuation) const
        {
            _scheduler._queue.schedule ().await_suspend (continuation);
        }

        void await_resume () const noexcept {}

      private:
        comparison_turn_scheduler_t &_scheduler;
    };

    class app_thread_awaiter_t
    {
      public:
        explicit app_thread_awaiter_t (comparison_turn_scheduler_t &scheduler) noexcept :
            _scheduler (scheduler)
        {
        }

        bool await_ready () const noexcept
        {
            return std::this_thread::get_id () == _scheduler._app_thread_id;
        }

        void await_suspend (std::coroutine_handle<> continuation) const
        {
            // The app thread may resume and end the last stream, and with it this scheduler, before the
            // enqueue returns. The local function keeps the queue's shared state alive until then.
            const auto enqueue = _scheduler._queue.continuation_scheduler ();
            enqueue ([continuation] { continuation.resume (); });
        }

        void await_resume () const noexcept {}

      private:
        comparison_turn_scheduler_t &_scheduler;
    };

    turn_awaiter_t next_turn () noexcept { return turn_awaiter_t (*this); }
    app_thread_awaiter_t return_to_app () noexcept { return app_thread_awaiter_t (*this); }
    void stream_started () noexcept { ++_remaining_streams; }
    void stream_finished () noexcept { --_remaining_streams; }
    void drive ()
    {
        while (_remaining_streams > 0)
            _queue.wait_and_run_ready_round ();
    }

  private:
    application_ready_queue_t _queue;
    std::thread::id _app_thread_id;
    std::size_t _remaining_streams = 0;
};

template <typename TPending>
fw::task_t<void> observe_comparison_reply (comparison_turn_scheduler_t &scheduler,
                                           measurement_t &measurement,
                                           const echo_request_t &request,
                                           std::uint64_t sequence,
                                           std::int64_t started,
                                           TPending pending)
{
    scheduler.stream_started ();
    std::exception_ptr error;
    std::optional<echo_reply_t> reply;
    try {
        reply = co_await pending;
    }
    catch (...) {
        error = std::current_exception ();
    }
    co_await scheduler.return_to_app ();
    if (!error) {
        try {
            const auto expected_sequence = dec (sequence);
            payload_pattern_t::validate_identity (
              request, *reply, expected_sequence,
              comparison_correlation_id (request, expected_sequence));
            measurement.pattern ().validate (reply->payload);
        }
        catch (...) {
            error = std::current_exception ();
        }
    }
    // The measurement drains every started operation before changing the stream's phase identity.
    measurement.complete_operation (started, error);
    scheduler.stream_finished ();
}

template <typename TSubmit>
fw::task_t<void> run_comparison_stream (comparison_turn_scheduler_t &scheduler,
                                        measurement_t &measurement,
                                        echo_request_t &request,
                                        std::uint64_t &sequence,
                                        direction_t direction,
                                        TSubmit &submit)
{
    scheduler.stream_started ();
    std::exception_ptr fatal;
    try {
        while (true) {
            co_await scheduler.next_turn ();
            std::int64_t started;
            if (!measurement.begin_operation (started, direction))
                break;
            std::exception_ptr error;
            bool submitted = false;
            bool observing_reply = false;
            try {
                update_comparison_operation (request, ++sequence, started);
                auto pending = [&] {
                    if constexpr (std::is_invocable_v<TSubmit &, const echo_request_t &,
                                                      std::int64_t>)
                        return submit (request, started);
                    else
                        return submit (request);
                }();
                submitted = true;
                if constexpr (requires { pending.admitted (); }) {
                    auto admitted = pending.admitted ();
                    (void) observe_comparison_reply (scheduler, measurement, request, sequence,
                                                     started, std::move (pending));
                    observing_reply = true;
                    co_await admitted;
                } else {
                    co_await pending;
                }
            }
            catch (...) {
                error = std::current_exception ();
            }
            co_await scheduler.return_to_app ();
            if (!observing_reply)
                measurement.complete_operation (started, error);
            if (!submitted && direction == direction_t::request)
                break;
        }
    }
    catch (...) {
        fatal = std::current_exception ();
    }
    struct finish_guard_t
    {
        comparison_turn_scheduler_t &scheduler;
        ~finish_guard_t () noexcept { scheduler.stream_finished (); }
    } finish{scheduler};
    if (fatal)
        measurement.record_diagnostic (std::move (fatal));
}

template <typename TSubmit>
void start_comparison_streams (const loops_t &loops,
                               measurement_t &measurement,
                               std::vector<echo_request_t> &requests,
                               std::vector<std::uint64_t> &sequences,
                               direction_t direction,
                               TSubmit submit)
{
    const auto phase = measurement.phase ();
    const auto reset_seq = measurement.reset_seq ();
    for (auto &request : requests) {
        request.phase = phase;
        request.reset_seq = reset_seq;
    }
    loops->enter ();
    try {
        measurement.run_workload_thread ([loops, &measurement, &requests, &sequences, direction,
                                          submit = std::move (submit)] () mutable {
            {
                comparison_turn_scheduler_t scheduler;
                auto submit_fn = std::move (submit);
                try {
                    for (auto &request : requests) {
                        auto &sequence = sequences[static_cast<std::size_t> (request.client_id)];
                        (void) run_comparison_stream (scheduler, measurement, request, sequence,
                                                      direction, submit_fn);
                    }
                }
                catch (...) {
                    measurement.record_diagnostic (std::current_exception ());
                }
                try {
                    scheduler.drive ();
                }
                catch (...) {
                    measurement.record_diagnostic (std::current_exception ());
                }
            }
            loops->leave ();
        });
    }
    catch (...) {
        loops->leave ();
        throw;
    }
}

class channel_echo_only_scenario_t
{
  public:
    explicit channel_echo_only_scenario_t (role_t &role) :
        _role (role),
        _comparison (role.config.scenario == "stream-clientserver-comparison"),
        _sequences (_comparison ? 0 : *role.config.workload.logical_streams),
        _comparison_sequences (_comparison ? *role.config.workload.logical_streams : 0)
    {
    }

    // The public status shows when the topology has a selectable target; the probe call itself is never retried.
    void prepare (const std::atomic<bool> &stopping)
    {
        auto &measurement = _role.measurement;
        const auto &config = _role.config;
        json channel_target_status;
        wait_for_public (
          _role, stopping,
          [&] {
              if (config.topology == "routemesh") {
                  const auto status = _role.mesh.load ()->snapshot (*config.mesh_name);
                  const auto channel = std::find_if (
                    status->channels.begin (), status->channels.end (),
                    [&] (const auto &item) { return item.channel_name == config.channel_name; });
                  if (!status->is_ready || channel == status->channels.end () || !channel->is_ready
                      || channel->ready_target_count == 0)
                      return false;
                  channel_target_status = {{"channelName", channel->channel_name},
                                           {"isReady", channel->is_ready},
                                           {"readyTargetCount", channel->ready_target_count}};
                  return true;
              }
              const auto status = _role.client_server.load ()->snapshot (*config.channel_name);
              if (!status.is_ready || status.ready_target_count == 0)
                  return false;
              channel_target_status = {{"channelName", status.channel_name},
                                       {"isReady", status.is_ready},
                                       {"readyTargetCount", status.ready_target_count}};
              return true;
          },
          "a ready Channel target");
        if (_comparison) {
            const auto streams = *config.workload.logical_streams;
            _comparison_requests.reserve (streams);
            for (int stream = 0; stream < streams; ++stream)
                _comparison_requests.push_back (measurement.request (stream, 0));
        }
        auto &route = _role.service<fw::route_client_t> ();
        const auto probe_sequence = _comparison ? ++_comparison_sequences[0] : _sequences.next (0);
        const auto request = measurement.request (0, probe_sequence, true);
        if (config.mode == "send") {
            route.send_to_channel (*config.channel_name, request).async ().result ().value ();
            measurement.set_setup_evidence (
              json::array ({{{"kind", "sendAdmission"},
                             {"source", "route_client_t.send_to_channel.async"},
                             {"observedValue", request.correlation_id}}}));
        } else {
            const auto reply = route.request_to_channel (*config.channel_name, request)
                                 .timeout (measurement.call_timeout ())
                                 .async<echo_reply_t> ()
                                 .result ()
                                 .value ();
            payload_pattern_t::validate_identity (request, reply);
            measurement.pattern ().validate (reply.payload);
            measurement.set_setup_evidence (
              json::array ({{{"kind", "typedProbeEcho"},
                             {"source", "route_client_t.request_to_channel.async<PerfEchoReply>"},
                             {"observedValue",
                              {{"correlationId", request.correlation_id},
                               {"receivedTicks", reply.received_ticks},
                               {"clockDomainId", reply.clock_domain_id}}}}}));
        }
        _role.objects->set (true, "",
                            json::array ({{{"kind", "channelTarget"},
                                           {"source", config.topology == "routemesh"
                                                        ? "route_mesh_runtime_t.snapshot"
                                                        : "client_server_runtime_t.snapshot"},
                                           {"observedValue", channel_target_status}}}));
    }

    void run (const loops_t &loops)
    {
        if (_comparison) {
            auto &measurement = _role.measurement;
            const auto deadline = measurement.call_deadline_ticks ();
            const bool send_only = _role.config.mode == "send";
            auto &route = _role.service<fw::route_client_t> ();
            const auto &channel = *_role.config.channel_name;
            if (send_only)
                start_comparison_streams (
                  loops, measurement, _comparison_requests, _comparison_sequences,
                  direction_t::send, [&route, &channel] (const echo_request_t &dto) {
                      return route.send_to_channel (channel, dto).async ();
                  });
            else
                start_comparison_streams (
                  loops, measurement, _comparison_requests, _comparison_sequences,
                  direction_t::request,
                  [&route, &channel, deadline] (const echo_request_t &dto, std::int64_t issued) {
                      return route.request_to_channel (channel, dto)
                        .timeout (measurement_t::remaining_timeout_from (deadline, issued))
                        .async<echo_reply_t> ();
                  });
            return;
        }
        if (_role.config.mode == "send")
            spawn_stream_loops (loops, _role, [this] (int stream) { return send (stream); });
        else
            spawn_request_streams (loops, _role, [this] (int stream) { return request (stream); });
    }

  private:
    std::optional<request_iteration_t> request (int stream)
    {
        auto &measurement = _role.measurement;
        auto &route = _role.service<fw::route_client_t> ();
        const auto &config = _role.config;
        const auto sequence = _sequences.next (stream);
        std::int64_t started = 0;
        if (!measurement.begin_operation (started, direction_t::request))
            return std::nullopt;
        auto request = measurement.request (stream, sequence);
        request.sent_ticks = dec (started);
        try {
            auto pending = route.request_to_channel (*config.channel_name, request)
                             .timeout (measurement.call_timeout ())
                             .async<echo_reply_t> ();
            auto admitted = pending.admitted ();
            return request_iteration_t{
              std::move (admitted),
              observe_reply (std::move (pending), std::move (request), started)};
        }
        catch (...) {
            measurement.complete_operation (started, std::current_exception ());
            return std::nullopt;
        }
    }

    fw::task_t<void> observe_reply (fw::request_task_t<echo_reply_t> pending,
                                    echo_request_t request,
                                    std::int64_t started)
    {
        std::exception_ptr error;
        try {
            const auto reply = co_await pending;
            payload_pattern_t::validate_identity (request, reply);
            _role.measurement.pattern ().validate (reply.payload);
        }
        catch (...) {
            error = std::current_exception ();
        }
        _role.measurement.complete_operation (started, error);
    }

    fw::task_t<void> send (int stream)
    {
        auto &measurement = _role.measurement;
        auto &route = _role.service<fw::route_client_t> ();
        const auto sequence = _sequences.next (stream);
        std::int64_t started = 0;
        if (!measurement.begin_operation (started, direction_t::send))
            co_return;
        std::exception_ptr error;
        try {
            auto request = measurement.request (stream, sequence);
            request.sent_ticks = dec (started);
            co_await route.send_to_channel (*_role.config.channel_name, request).async ();
        }
        catch (...) {
            error = std::current_exception ();
        }
        measurement.complete_operation (started, error);
    }

    role_t &_role;
    const bool _comparison;
    stream_sequences_t _sequences;
    std::vector<std::uint64_t> _comparison_sequences;
    std::vector<echo_request_t> _comparison_requests;
};
} // namespace perf
