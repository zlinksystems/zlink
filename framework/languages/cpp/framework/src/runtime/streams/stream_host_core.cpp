/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/streams/stream_host_service_internal.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/disconnect_rid.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/dispatch/receive_batch_budget.hpp"
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
#include "runtime/host/app_test_access.hpp"
#endif
#include "runtime/shutdown_linger.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/streams/stream_startup_test_probe.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/streams/stream_host_ingress.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <array>
#include <cerrno>
#include <limits>
#include <span>
#include <stdexcept>

namespace zlink::framework::runtime
{

using detail::stream_error_payload;
using stream_host_detail::session_creation_failed_diagnostic;

namespace
{

// How long a closed connection may still deliver what Core accepted before the close
// (01-stream-session.ko.md#close-linger). A shutdown only shortens it.
constexpr auto stream_linger = std::chrono::milliseconds (1000);
constexpr std::uint64_t k_stream_monitor_hwm_bytes = 128ULL * 1024ULL * 1024ULL;

disconnect_reason_t normalize_disconnect_reason (std::uint64_t raw_value) noexcept
{
    if (raw_value > std::numeric_limits<std::uint32_t>::max ())
        return disconnect_reason_t::unknown;
    const auto candidate = static_cast<disconnect_reason_t> (raw_value);
    switch (candidate) {
        case disconnect_reason_t::unknown:
        case disconnect_reason_t::handshake_failed:
        case disconnect_reason_t::transport_error:
        case disconnect_reason_t::context_terminated:
            return candidate;
    }
    return disconnect_reason_t::unknown;
}

detail::backend::binding_completion_observer_t
observe_core_reply_admission (zlink::async_result_t<void> pending,
                              std::shared_ptr<detail::stream_reply_submission_t> reply,
                              task_completion_source_t<void> completion)
{
    try {
        co_await std::move (pending);
        reply->complete ();
        completion.complete (result_t<void>::success ());
    }
    catch (...) {
        completion.complete (detail::current_exception_result<void> ());
    }
}

} // namespace

stream_host_core_test_faults_t &stream_host_core_test_faults () noexcept
{
    static stream_host_core_test_faults_t faults;
    return faults;
}

struct stream_host_service_t::listener_t::core_session_t
{
    detail::service_scope_t scope;
    packet_stream_session_t *session = nullptr;
    session_actor_manager_t *actors = nullptr;
    stream_t stream;
    std::shared_ptr<session_mesh_bindings_t> mesh_bindings;
    std::shared_ptr<replacement_session_state_t> replacement;
    std::shared_ptr<session_liveness_t> liveness;
    std::optional<asio::steady_timer> liveness_timer;
    std::mutex gate;
    bool connected = false;
    bool closing = false;
    bool finalized = false;
    std::optional<std::stop_callback<std::function<void ()>>> close_request;

    core_session_t (detail::service_scope_t scope_, stream_t stream_) :
        scope (std::move (scope_)), stream (std::move (stream_))
    {
    }

    core_session_t (detail::service_scope_t scope_,
                    packet_stream_session_t &session_,
                    session_actor_manager_t &actors_,
                    stream_t stream_,
                    session_liveness_t::clock_t::time_point established,
                    detail::stream_liveness_options_t liveness_options,
                    asio::io_context &liveness_io) :
        scope (std::move (scope_)),
        session (&session_),
        actors (&actors_),
        stream (std::move (stream_)),
        liveness (std::make_shared<session_liveness_t> (
          established, session_liveness_t::clock_t::now (), liveness_options)),
        liveness_timer (std::in_place, liveness_io)
    {
    }
};

void stream_host_service_t::listener_t::schedule_core_liveness (
  const std::shared_ptr<core_session_t> &session, const session_liveness_t::reader_t &reader)
{
    schedule_liveness (
      *session->liveness_timer, *session->liveness, reader,
      [listener = weak_from_this (), session = std::weak_ptr<core_session_t> (session)] {
          if (const auto owner = listener.lock ())
              owner->post_core_work (session);
      });
}

void stream_host_service_t::listener_t::run_core_liveness (
  const std::weak_ptr<core_session_t> &session,
  std::optional<session_liveness_t::clock_t::time_point> released) noexcept
try {
    const auto current = session.lock ();
    if (!current || current->closing || _stop->load (std::memory_order_acquire))
        return;
    const auto rid = current->stream.routing_id ().value ();
    // A pending route must expire even if its queued packets exhaust the receive permits.
    const session_liveness_t::reader_t unpaused;
    const auto &reader = find_core_transport (rid) ? _core_reader_liveness : unpaused;
    if (_runtime.session_closed (current->stream).stop_requested ()) {
        disconnect_core_peer (rid, "client_close");
        return;
    }
    const auto decision = _core_expiry.evaluate (
      session, *current->liveness, reader, session_liveness_t::clock_t::now (),
      [this] { return active_session_count (); }, released);
    apply_liveness (current->stream, current->liveness, decision,
                    [this, rid] (stream_close_reason_t reason) {
                        request_core_peer_disconnect (rid, liveness_close_label (reason));
                    });
    schedule_core_liveness (current, reader);
}
catch (...) {
    report_control_failure ([] { return std::current_exception (); });
}

/* The one place a Core submit failure becomes a Framework failure. Called from the handler of the
 * failed submit, so the Core result stays attached as the cause (std::rethrow_if_nested yields the
 * zlink::submit_error_t with its result and errno). An unreliable submission can fail on a
 * disconnected session or a body over Core's limit (INVALID_ARGUMENT with EMSGSIZE). */
[[noreturn]] void throw_core_submit_failure (const zlink::submit_error_t &error,
                                             bool unreliable,
                                             bool admitted,
                                             stateful::stream_push_diagnostics_t *push_diagnostics)
{
    if (unreliable && push_diagnostics && error.result () == zlink::submit_result_t::not_supported
        && push_diagnostics->source_node_rid.empty ())
        throw error; // typed refusal for the local Session owner (§5), not a bare rethrow
    if (push_diagnostics && error.result () == zlink::submit_result_t::backpressured)
        push_diagnostics->drop_reason = message_flow_reason_t::backpressure;
    if (unreliable && error.result () == zlink::submit_result_t::not_connected) {
        std::throw_with_nested (detail_make_boundary_exception (
          detail::boundary_error_t::disconnected, "STREAM session is disconnected"));
    }
    if (unreliable && error.result () == zlink::submit_result_t::invalid_argument
        && error.internal_errno () == EMSGSIZE) {
        std::throw_with_nested (detail_make_boundary_exception (
          detail::boundary_error_t::message_size, "STREAM unreliable body exceeds the Core limit"));
    }
    throw runtime::messaging::map_submit_result_exception (
      admitted ? runtime::messaging::map_submit_completion_result (error.result ())
               : error.result (),
      error.what ());
}

const stream_host_service_t::listener_t::core_transport_t *
stream_host_service_t::listener_t::core_transport (std::string_view endpoint) noexcept
{
    using route = core_route_t;
    static constexpr core_transport_t transports[] = {
      {"udp", route::datagram},    {"quic", route::datagram},     {"tcp", route::byte_stream},
      {"tls", route::byte_stream}, {"ws", route::byte_stream},    {"wss", route::byte_stream},
      {"ipc", route::byte_stream}, {"inproc", route::byte_stream}};
    const auto separator = endpoint.find ("://");
    if (separator == std::string_view::npos)
        return nullptr;
    const auto scheme = endpoint.substr (0, separator);
    for (const auto &transport : transports)
        if (transport.scheme == scheme)
            return &transport;
    return nullptr;
}

const stream_host_service_t::listener_t::core_transport_t *
stream_host_service_t::listener_t::find_core_transport (const zlink::routing_id_t &rid)
{
    const auto key = runtime::stateful::stream_session_registry_t::connection_key (rid);
    const std::lock_guard lock (_core_sessions_mutex);
    const auto found = _core_sessions.find (key);
    return found != _core_sessions.end () ? found->second.transport : nullptr;
}

/* Coroutine invariant (session-reconnect-and-coroutine-lifetime doc):
 * parameters are taken by value. Callers pass stack locals and
 * temporaries (send_core_error_frame's error_header/payload) that die
 * while this coroutine may still be suspended at the tail await; the
 * message copy is a cheap handle copy, not a buffer copy. */
task_t<void> stream_host_service_t::listener_t::send_core_frame (
  zlink::routing_id_t rid,
  stream_header_t header,
  zlink::message_t payload,
  std::shared_ptr<detail::stream_reply_submission_t> admission_reply,
  stateful::stream_push_diagnostics_t *push_diagnostics)
{
    if (header.kind () == stream_message_kind_t::error
        && stream_host_core_test_faults ().fail_core_error_frame_send.load (
          std::memory_order_acquire)) {
        /* Test-only: forces the pre-suspension throw shape (same as an
         * encode failure or a stopped Core socket below) so tests can pin
         * the error-observation path without a wire-level race. */
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "test fault: Core STREAM error frame send");
    }
    bool byte_stream_unreliable = false;
    if (header.unreliable) {
        const auto *transport = find_core_transport (rid);
        if (!transport)
            throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                         "STREAM connection transport route is unknown");
        byte_stream_unreliable = transport->route == core_route_t::byte_stream;
    }

    auto encoded = _runtime.encode_frame (header, payload, byte_stream_unreliable);
    if (!encoded) {
        throw framework_exception_t (detail::failure_kind (encoded),
                                     encoded.error () ? encoded.error ()->what ()
                                                      : "STREAM frame encode failed");
    }
    auto &encoded_frame = encoded.value ();
    const auto frame_bytes = encoded_frame.size ();

    std::optional<zlink::async_result_t<void>> pending;
    try {
        {
            std::lock_guard socket_lock (_core_socket_mutex);
            if (!_core_socket) {
                throw framework_exception_t (framework_error_kind_t::shutting_down,
                                             "Core STREAM socket is stopped");
            }
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            if (header.kind () == stream_message_kind_t::send && header.actor_slot ()) {
                const auto target = _test_actor_push_backpressure.lock ();
                if (target && *target == rid) {
                    _test_actor_push_backpressure.reset ();
                    throw zlink::submit_error_t (zlink::submit_result_t::backpressured, EAGAIN);
                }
            }
#endif
            if (header.unreliable) {
                using codec = detail::stream_runtime_t;
                if (!_core_socket->send_unreliable (rid, header.unreliable->channel,
                                                    header.unreliable->binding_generation,
                                                    codec::frame_header_length (encoded_frame),
                                                    std::span<const std::uint8_t> (encoded_frame)
                                                      .subspan (codec::frame_prefix_size)))
                    throw zlink::submit_error_t (zlink::submit_result_t::not_supported, ENOTSUP);
                co_return;
            }
            auto frame = zlink::message_t::from (std::move (encoded_frame));
            auto submission = _core_socket->send (rid).message (std::move (frame)).async ();
            pending = detail::backend::take_submission_admission (submission);
        }
        if (!pending) {
            if (admission_reply)
                admission_reply->complete ();
        } else if (admission_reply) {
            // The binding reports acceptance without waiting for the
            // application's execution turn to resume.
            task_completion_source_t<void> completion;
            auto accepted = completion.task ();
            observe_core_reply_admission (std::move (*pending), std::move (admission_reply),
                                          std::move (completion));
            co_await accepted;
        } else if (header.kind () == stream_message_kind_t::control
                   && header.packet_name () == "session-closing") {
            // Core did not accept session-closing because the peer's send queue is full.
            // Do not wait separately for queue space before closing
            // (01-stream-session.ko.md#close-linger): linger only bounds delivery of frames Core
            // already accepted.
            trace_stream_host ("core-write", _stream, header,
                               "rid=" + rid.to_hex () + " bytes=" + std::to_string (frame_bytes)
                                 + " result=dropped_backpressured",
                               &_runtime.dispatch_options_ref ());
            co_return;
        } else {
            co_await std::move (*pending);
        }
    }
    catch (const zlink::submit_error_t &error) {
        throw_core_submit_failure (error, header.unreliable.has_value (), pending.has_value (),
                                   push_diagnostics);
    }
    trace_stream_host ("core-write", _stream, header,
                       "rid=" + rid.to_hex () + " bytes=" + std::to_string (frame_bytes)
                         + " result=admitted",
                       &_runtime.dispatch_options_ref ());
    co_return;
}

/* Writes the error reply for a rejected request. The optional
 * `completed` continuation runs at the error-frame task terminal (or
 * immediately when no error frame applies); callers use it to sequence
 * a follow-up close behind the error write so the peer observes
 * error -> close order. The continuation may run inline in the
 * submitting context (pre-suspension throw), so it must only record
 * intent (request_core_peer_disconnect), never enter a close. */
void stream_host_service_t::listener_t::send_core_error_frame (
  const zlink::routing_id_t &rid,
  const stream_t &stream,
  const stream_header_t &request_header,
  const result_t<void> &error,
  std::function<void (bool)> completed,
  detail::stream_metadata_t admission_metadata) noexcept
{
    if (request_header.kind () != stream_message_kind_t::request
        || !request_header.request_seq ()) {
        if (completed) {
            completed (true);
        }
        return;
    }

    auto error_header = detail::stream_runtime_t::make_terminal_header (
      stream_message_kind_t::error, request_header, std::move (admission_metadata));
    auto send = detail::session_actor_manager_access_t::submit_terminal (
      stream, error_header, stream_error_payload (error),
      [&] (const stream_header_t &header, const zlink::message_t &payload) {
          return send_core_frame (rid, header, payload);
      });
    detail::observe_task_completion (
      send, [this, rid, completed = std::move (completed)] (const result_t<void> &result) {
          if (completed) {
              completed (static_cast<bool> (result));
          } else if (!result) {
              /* This observer runs inline in the submitting context when
               * send_core_frame throws before its first suspension (the
               * task completes eagerly). That context may hold a session
               * gate, and cpp-internals forbids completing work under a
               * session mutex, so only the close intent is recorded here.
               * The Core loop drains it with no session lock held. */
              request_core_peer_disconnect (rid, "transport_error");
          }
      });
}

void stream_host_service_t::listener_t::reject_core_session (const zlink::routing_id_t &rid,
                                                             const stream_header_t *first_packet)
{
    stream_t transport;
    _runtime.attach_transport_writer (
      transport, [this, rid] (const stream_header_t &header, const zlink::message_t &payload) {
          return send_core_frame (rid, header, payload);
      });
    auto notify = [self = shared_from_this (), rid, transport] (bool) mutable {
        self->_runtime.send_session_closing (
          transport, stream_close_reason_t::transport_error, session_creation_failed_diagnostic,
          [self, rid] { self->request_core_peer_disconnect (rid, "transport_error"); });
    };
    if (first_packet) {
        send_core_error_frame (rid, transport, *first_packet,
                               result_t<void>::failure (framework_error_kind_t::internal_failure,
                                                        session_creation_failed_diagnostic),
                               std::move (notify));
    } else {
        notify (true);
    }
}

// graceful-drain-handoff §5: a draining node answers a brand-new connection with
// session-closing(server_drain) and closes it, as the Asio listener does.
void stream_host_service_t::listener_t::reject_core_session_for_drain (
  const zlink::routing_id_t &rid)
{
    stream_t transport;
    _runtime.attach_transport_writer (
      transport, [this, rid] (const stream_header_t &header, const zlink::message_t &payload) {
          return send_core_frame (rid, header, payload);
      });
    _runtime.send_session_closing (transport, stream_close_reason_t::server_drain,
                                   "node is draining", [self = shared_from_this (), rid] {
                                       self->request_core_peer_disconnect (rid, "server_drain");
                                   });
}

void stream_host_service_t::listener_t::run_core_stream ()
{
    try {
        {
            auto socket = std::make_unique<zlink::stream_socket_t> (
              _core_context ? *_core_context : _mesh_nodes.begin ()->second->native_context ());
            socket->options ().linger (stream_linger);
            // A shutdown can already look for the socket to change its linger.
            const std::lock_guard lock (_core_socket_mutex);
            _core_socket = std::move (socket);
        }
        _core_socket->options ().max_message_size (
          zlink::byte_size_t::bytes (_stream.max_message_size > 0 ? _stream.max_message_size : -1));
        _core_socket->options ().recv_mode (zlink::stream_recv_mode_t::packet);
        if (stream_host_detail::stream_uses_tls (_endpoint)) {
            if (_stream.tls_certificate_file.empty () || _stream.tls_private_key_file.empty ())
                throw framework_exception_t (
                  framework_error_kind_t::protocol_error,
                  "STREAM TLS endpoint requires certificate and private key");
            _core_socket->set_tls_server (_stream.tls_certificate_file,
                                          _stream.tls_private_key_file,
                                          _stream.tls_require_client_certificate);
        }
        if (stream_host_detail::stream_uses_udp (_endpoint)) {
            const auto &options = _stream.authentication.connect_token_verification;
            _core_socket->options ().udp_server_settings (
              std::span<const std::uint8_t, 32> (options.key.data (), options.key.size ()),
              options.previous_key ? std::span<const std::uint8_t> (*options.previous_key)
                                   : std::span<const std::uint8_t>{},
              *options.protocol_id, options.spot_address);
        }
        _core_monitor = std::make_unique<zlink::socket_monitor_t> (_core_socket->monitor_open (
          zlink::monitor_event::disconnected | zlink::monitor_event::connection_ready,
          zlink::byte_count_t::bytes (k_stream_monitor_hwm_bytes)));
        _core_socket->bind (_endpoint);
        _bound_endpoint = _core_socket->options ().last_endpoint ();
        const bool started = start_ingress ();
        mark_started ();
        if (!started)
            return;
        _core_poller = std::make_unique<zlink::poller_t> ();
        auto &poller = *_core_poller;
        poller.add (*_core_socket,
                    zlink::poll_event_flag_t::pollin | zlink::poll_event_flag_t::pollout
                      | zlink::poll_event_flag_t::pollcompletion,
                    1);
        poller.add (*_core_monitor, zlink::poll_event_flag_t::pollin, 2);
        _core_wake_timer.attach (poller);
        _core_application_supply = std::make_unique<application_supply_slot_t> (
          _application_jobs, [this] { _core_wake_timer.signal (); },
          application_job_queue_t::source_kind_t::unpausable);
        const short pollin = static_cast<short> (zlink::poll_event_flag_t::pollin);
        const short pollerr = static_cast<short> (zlink::poll_event_flag_t::pollerr);
        const auto base_events =
          zlink::poll_event_flag_t::pollout | zlink::poll_event_flag_t::pollcompletion;
        bool pollin_armed = true;
        const auto set_pollin_armed = [&] (bool armed) {
            if (pollin_armed == armed)
                return;
            poller.modify (*_core_socket,
                           armed ? (zlink::poll_event_flag_t::pollin | base_events) : base_events);
            pollin_armed = armed;
        };
        const auto poll_stream = [&] (std::chrono::milliseconds timeout) {
            std::array<zlink::poll_event_t, 3> events;
            const auto count = poller.wait (events.data (), events.size (), timeout);
            short stream_events = 0;
            for (const auto &event : std::span (events).first (count)) {
                if (_core_wake_timer.is_event (event)) {
                    _core_wake_timer.consume ();
                } else if (event.slot == 2) {
                    drain_core_monitor_events ();
                } else if (event.slot == 1) {
                    stream_events = static_cast<short> (event.revents);
                }
            }
            return stream_events;
        };
        const auto settle = [this] (const auto &session, auto due) {
            run_core_liveness (session, due);
        };
        try {
            while (!_stop->load (std::memory_order_acquire)) {
                using clock = session_liveness_t::clock_t;
                // A full batch need not leave another readiness event.
                _core_expiry.begin_turn ();
                const auto started = clock::now ();
                auto timeout = _core_expiry.poll_timeout (pollin_armed, started);
                if (_monitor_more)
                    timeout = std::chrono::milliseconds::zero ();
                else if (!_core_waiting.empty () || !_core_confirming.empty ()) {
                    const auto now = admission_now ();
                    auto due = _core_waiting.empty () ? clock::time_point::max ()
                                                      : _core_waiting.front ().due;
                    if (!_core_confirming.empty ()) {
                        // A failed monitor read leaves decisions open. Wait for activity
                        // or a bounded retry without passing either admission deadline.
                        due = std::min ({due, _core_confirming.front ().due,
                                         now + dispatch_limits::management_retry_interval});
                    }
                    const auto delay =
                      std::chrono::ceil<std::chrono::milliseconds> (std::max (due, now) - now);
                    if (timeout.count () < 0 || delay < timeout)
                        timeout = delay;
                }
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
                if (!_core_confirming.empty () && _shutdown_test_hooks.admission_poll)
                    _shutdown_test_hooks.admission_poll (timeout);
#endif
                const bool probe = timeout == std::chrono::milliseconds::zero ();
                auto cut = probe ? started : clock::time_point::min ();
                auto revents = poll_stream (timeout);
                if (_stop->load (std::memory_order_acquire))
                    break;
                if (!probe && pollin_armed && (revents & (pollin | pollerr)) == 0) {
                    cut = clock::now ();
                    revents = poll_stream (std::chrono::milliseconds::zero ());
                }
                if ((revents & (pollin | pollerr)) != 0)
                    cut = clock::time_point::min ();

                receive_batch_budget_t batch;
                // Defer worker notifications from this poller until the batch ends.
                // Keep the executor alive through the scope's final dispatch.
                const auto wake_executor =
                  ::zlink::framework::detail::stream_dispatch_executor_for_batch ();
                std::optional<offload_executor_t::deferred_wake_scope_t> wake_scope;
                if (wake_executor)
                    wake_scope.emplace (*wake_executor);
                std::optional<application_job_queue_t::permit_batch_t> permits;
                if (!pollin_armed && _core_application_supply->has_supply ()) {
                    set_pollin_armed (true);
                    permits = _core_application_supply->take_budget ();
                    _core_reader_liveness.observe_permit (permits.has_value ());
                } else if ((revents & pollin) != 0) {
                    // Request supply only after observing readability. Once the grant
                    // is spent, return to the poller before requesting more.
                    _core_application_supply->ensure_waiter (
                      static_cast<std::uint32_t> (batch.max_messages));
                    permits = _core_application_supply->take_budget ();
                    _core_reader_liveness.observe_permit (permits.has_value ());
                    if (!permits)
                        set_pollin_armed (false);
                }
                while (permits && *permits && !_stop->load (std::memory_order_acquire)) {
                    auto reserved = permits->take ();
                    zlink::stream_packet_t packet;
                    try {
                        if (!_core_socket->recv_packet (packet, zlink::recv_flags_t::dontwait)) {
                            // A packet pump can yield on partial input. Only complete
                            // packets are visible through the existing poller.
                            const auto checked = clock::now ();
                            revents = poll_stream (std::chrono::milliseconds::zero ());
                            if (!(revents & pollin))
                                cut = checked;
                            break;
                        }
                    }
                    catch (const zlink::recv_error_t &error) {
                        if (_stop->load (std::memory_order_acquire)
                            || error.result () == zlink::recv_result_t::terminated) {
                            revents = pollerr;
                            break;
                        }
                        if (error.internal_errno () == EMSGSIZE) {
                            trace_stream_host ("core-recv-size-rejected", _stream, std::nullopt,
                                               "errno=EMSGSIZE limit="
                                                 + std::to_string (_stream.max_message_size),
                                               &_runtime.dispatch_options_ref ());
                            break;
                        }
                        throw;
                    }
                    const auto received_at = clock::now ();
                    _core_expiry.advance (received_at, settle);
                    drain_core_monitor_events ();
                    const auto routing_id = packet.routing_id ();
                    const auto header_bytes = packet.header ().size ();
                    const auto payload_bytes = packet.body ().size ();
                    batch.account (6u + header_bytes + payload_bytes);
                    process_core_packet (packet, std::move (reserved), received_at);
                    if (routing_id) {
                        trace_stream_host ("core-recv", _stream, std::nullopt,
                                           "rid=" + routing_id->to_hex ()
                                             + " header_bytes=" + std::to_string (header_bytes)
                                             + " payload_bytes=" + std::to_string (payload_bytes),
                                           &_runtime.dispatch_options_ref ());
                    }
                    if (_core_expiry.record_frame (received_at) || batch.exhausted ())
                        break;
                }
                permits.reset ();    // unused permits return to the queue
                wake_scope.reset (); // dispatch pending work once for the batch
                if ((revents & pollerr) != 0 && (revents & pollin) == 0)
                    break;

                _core_expiry.finish_turn (cut, settle);
                _core_expiry.advance (clock::now (), settle);
                drain_pending_core_work ();
                if (_monitor_more || !_core_confirming.empty ()
                    || (!_core_waiting.empty ()
                        && (draining () || _core_waiting.front ().due <= admission_now ())))
                    drain_core_monitor_events ();
            }
        }
        catch (...) {
            if (_core_application_supply) {
                _core_application_supply->close ();
                _core_application_supply.reset ();
            }
            _core_wake_timer.detach ();
            throw;
        }
        if (_core_application_supply) {
            _core_application_supply->close ();
            _core_application_supply.reset ();
        }
        _core_wake_timer.detach ();
    }
    catch (const std::exception &error) {
        mark_start_failed (error.what ());
        _runtime_failures->report (std::current_exception ());
    }
    catch (...) {
        _runtime_failures->report (std::current_exception ());
    }
}

void stream_host_service_t::listener_t::apply_linger (
  std::optional<std::chrono::steady_clock::time_point> deadline)
{
    const std::lock_guard lock (_core_socket_mutex);
    if (_core_socket)
        apply_shutdown_linger (*_core_socket, deadline, stream_linger);
}

void stream_host_service_t::listener_t::close_core_resources (
  std::optional<std::chrono::steady_clock::time_point> deadline)
{
    drain_pending_core_work ();
    close_core_sessions ();
    if (_core_poller) {
        _core_poller->close ();
        _core_poller.reset ();
    }
    if (_core_monitor) {
        _core_monitor->close ();
        _core_monitor.reset ();
    }
    (void) _runtime_failures->capture ([&] { apply_linger (deadline); });
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    probe_stream_startup (stream_startup_event_t::before_socket_close, shared_from_this ());
#endif
    {
        std::lock_guard lock (_core_socket_mutex);
        if (_core_socket) {
            (void) _core_socket->close ();
            _core_socket.reset ();
        }
    }
}

std::vector<stream_host_service_t::listener_t::pending_packet_t>
stream_host_service_t::listener_t::take_pending_locked (core_admission_t &admission)
{
    if (!admission.waiting)
        return {};
    auto waiting = *admission.waiting;
    auto packets = std::move (waiting->packets);
    (waiting->confirming ? _core_confirming : _core_waiting).erase (waiting);
    admission.waiting.reset ();
    return packets;
}

std::chrono::steady_clock::time_point stream_host_service_t::listener_t::admission_now () const
{
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (_shutdown_test_hooks.admission_now)
        return _shutdown_test_hooks.admission_now ();
#endif
    return session_liveness_t::clock_t::now ();
}

void stream_host_service_t::listener_t::expire_pending_connections (
  session_liveness_t::clock_t::time_point cut)
{
    while (!_core_confirming.empty () && (draining () || _core_confirming.front ().due <= cut)) {
        const bool sealed = draining ();
        const auto rid = _core_confirming.front ().rid;
        if (!sealed && _monitoring)
            detail::monitoring_runtime_t (_monitoring)
              .publish_socket ({_stream.name, detail::socket_event_kind_t::handshake_failed});
        disconnect_core_peer (rid, sealed ? "server_drain" : "heartbeat_timeout");
    }
}

void stream_host_service_t::listener_t::drain_core_monitor_events ()
{
    _monitor_more = false;
    for (std::size_t count = 0; count < dispatch_limits::receive_batch_messages; ++count) {
        // Each connection starts its second interval when this reader observes it due.
        // Splicing preserves the admission iterator across monitor turns.
        if (!_core_waiting.empty () || !_core_confirming.empty ()) {
            const auto now = admission_now ();
            while (!_core_waiting.empty () && (draining () || _core_waiting.front ().due <= now)) {
                auto &entry = _core_waiting.front ();
                entry.confirming = true;
                entry.due = session_liveness_t::due_at (now, _stream.liveness.heartbeat_timeout);
                _core_confirming.splice (_core_confirming.end (), _core_waiting,
                                         _core_waiting.begin ());
            }
            expire_pending_connections (now);
        }
        std::optional<zlink::monitor_event_t> monitor_event;
        try {
            monitor_event = _core_monitor->recv (zlink::recv_flags_t::dontwait);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            if (!monitor_event && _shutdown_test_hooks.admission_monitor)
                monitor_event = _shutdown_test_hooks.admission_monitor ();
#endif
        }
        catch (const std::exception &) {
            // A failed read leaves the outstanding decisions for the next turn.
            break;
        }
        if (_stop->load (std::memory_order_acquire))
            return;
        if (!monitor_event) {
            if (!_core_confirming.empty ())
                expire_pending_connections (session_liveness_t::clock_t::time_point::max ());
            break;
        }
        _monitor_more = count + 1 == dispatch_limits::receive_batch_messages;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (stream_host_connection_ready (*monitor_event)
            && _shutdown_test_hooks.defer_connection_ready
            && _shutdown_test_hooks.defer_connection_ready (*monitor_event))
            continue;
#endif
        handle_core_monitor_event (*monitor_event);
    }
    if (!_core_creation_failures.empty ())
        finish_creation_failures ();
}

void stream_host_service_t::listener_t::handle_core_monitor_event (
  const zlink::monitor_event_t &monitor_event)
{
    if (stream_host_connection_ready (monitor_event)) {
        const auto rid = *monitor_event.routing_id;
        const auto key = runtime::stateful::stream_session_registry_t::connection_key (rid);
        const auto transport = core_transport (monitor_event.local_addr);
        std::vector<pending_packet_t> pending;
        bool valid = false;
        {
            const std::lock_guard lock (_core_sessions_mutex);
            auto &admission = _core_sessions[key];
            if (admission.rejection_retirement)
                return;
            valid = transport && (!admission.transport || admission.transport == transport);
            if (valid && admission.transport)
                return;
            if (valid) {
                admission.transport = transport;
                pending = take_pending_locked (admission);
            }
        }
        if (!valid) {
            disconnect_core_peer (rid, "transport_error");
            return;
        }
        try {
            const auto session = create_core_session (
              rid, &monitor_event, pending.empty () ? nullptr : &pending.front ().header);
            if (!session)
                return;
            // Only this reader submits frames, so the detached batch cannot be overtaken.
            for (auto &packet : pending) {
                if (!submit_core_packet (rid, session, std::move (packet.header),
                                         std::move (packet.payload), std::move (packet.permit),
                                         packet.received_at, packet.unreliable_kind))
                    break;
            }
        }
        catch (const std::exception &) {
            report_control_failure ([] { return std::current_exception (); });
            disconnect_core_peer (rid, "transport_error");
        }
    }
    if (monitor_event.event == zlink::monitor_event::disconnected && monitor_event.routing_id) {
        close_core_session (*monitor_event.routing_id, "client_close",
                            normalize_disconnect_reason (monitor_event.value));
    }
}

std::shared_ptr<stream_host_service_t::listener_t::core_session_t>
stream_host_service_t::listener_t::create_core_session (const zlink::routing_id_t &rid,
                                                        const zlink::monitor_event_t *ready,
                                                        const stream_header_t *first_packet)
{
    const auto key = runtime::stateful::stream_session_registry_t::connection_key (rid);
    {
        const std::lock_guard lock (_core_sessions_mutex);
        if (const auto found = _core_sessions.find (key);
            found != _core_sessions.end ()
            && (found->second.session || found->second.rejection_retirement))
            return found->second.session;
    }

    if (draining ()) {
        {
            const std::lock_guard lock (_core_sessions_mutex);
            retire_core_rejection_locked (_core_sessions[key]);
        }
        reject_core_session_for_drain (rid);
        return {};
    }

    const auto established = session_liveness_t::clock_t::now ();
    auto scope =
      detail::service_scope_t::create (*_services, detail::service_scope_kind_t::stream_session);
    auto *session = create_session (scope.provider (), rid, first_packet);
    if (!session)
        return {};
    auto &actors = scope.provider ().get_required<session_actor_manager_t> ();
    auto stream =
      _runtime.open_session (_stream.name, _shutdown_cancellation, _connect_token_verification);
    _runtime.attach_unreliable_receive (stream, [listener = weak_from_this ()] {
        if (const auto owner = listener.lock ())
            owner->record_unreliable_drop ("stale_binding");
    });
    _runtime.mark_connection_open (stream);
    _runtime.set_session_identity (stream, rid);
    if (ready)
        _runtime.set_session_addresses (
          stream, ready->local_addr.empty () ? std::nullopt : std::optional (ready->local_addr),
          ready->remote_addr.empty () ? std::nullopt : std::optional (ready->remote_addr));
    detail::session_actor_manager_access_t::attach (actors, stream);
    _runtime.attach_transport_writer (
      stream, [this, rid] (const stream_header_t &header, const zlink::message_t &payload,
                           const auto &admission_reply, auto *push_diagnostics) {
          return send_core_frame (rid, header, payload, admission_reply, push_diagnostics);
      });
    auto created =
      std::make_shared<core_session_t> (std::move (scope), *session, actors, std::move (stream),
                                        established, _stream.liveness, _liveness_io);
    {
        const std::lock_guard lock (_core_sessions_mutex);
        if (draining ())
            throw framework_exception_t (framework_error_kind_t::rejected,
                                         "STREAM node is draining and rejects a new session");
        // Publish the accepted stream before drain can take its snapshot.
        // Its close intent will run on this ingress after setup finishes.
        _core_sessions[key].session = created;
        register_active_stream (
          created->stream, [this, rid] (stream_close_reason_t reason, std::string diagnostic) {
              request_core_peer_disconnect (rid, liveness_close_label (reason), reason,
                                            std::move (diagnostic));
          });
    }

    record_connection_opened ();
    // The ingress close path owns cleanup if setup or Connected submission fails.
    if (!_mesh_nodes.empty ()) {
        created->mesh_bindings = std::make_shared<session_mesh_bindings_t> ();
        auto replacement = register_replacement_session (
          rid, created->stream,
          [this, rid, bindings = created->mesh_bindings] {
              if (!bindings->physical_close_requested.exchange (true, std::memory_order_acq_rel))
                  request_core_peer_disconnect (rid, "transport_error");
          },
          [weak = std::weak_ptr<core_session_t> (created)] (stream_t &dispatch_stream,
                                                            std::string actor_id) {
              const auto owner = weak.lock ();
              if (!owner || owner->session == nullptr) {
                  return task_t<void> (result_t<void>::success ());
              }
              return owner->session->on_actor_binding_replaced (dispatch_stream,
                                                                std::move (actor_id));
          });
        created->replacement = replacement;
        detail::session_actor_manager_access_t::bind_native (
          actors,
          [this, bindings = created->mesh_bindings, rid,
           replacement] (actor_ref_t actor, std::uint64_t binding_generation, std::uint16_t,
                         std::function<void ()> publish) -> request_task_t<void> {
              return bind_actor_session (bindings, rid, actor, replacement, binding_generation,
                                         std::move (publish));
          });
        configure_disconnect (actors, created->mesh_bindings);
    }
    // Wake ingress even when a packet is still running. A weak reference prevents
    // a late close from disconnecting a new session with the same routing id.
    created->close_request.emplace (
      _runtime.session_closed (created->stream),
      [owner = weak_from_this (), session = std::weak_ptr<core_session_t> (created)] {
          if (const auto listener = owner.lock ())
              listener->post_core_work (session);
      });
    // The first job in the session lane gates Connected and every packet behind it.
    auto connected = _runtime.dispatch_infrastructure_async (
      created->stream,
      [created, dispatch_stream = created->stream] () mutable -> task_t<void> {
          // CP.51: the coroutine owns copies of its inputs; the capturing
          // lambda may be destroyed while the coroutine is suspended.
          return [] (std::shared_ptr<core_session_t> session, stream_t stream) -> task_t<void> {
              {
                  const std::lock_guard lock (session->gate);
                  if (session->closing)
                      co_return;
                  session->connected = true;
              }
              co_await session->session->on_connected (stream);
          }(std::move (created), std::move (dispatch_stream));
      },
      [self = shared_from_this (), rid] (const result_t<void> &result) {
          if (!result)
              self->request_core_peer_disconnect (rid, "transport_error");
      });
    if (!connected) {
        throw framework_exception_t (detail::failure_kind (connected),
                                     connected.error () ? connected.error ()->what ()
                                                        : "STREAM connected dispatch failed");
    }
    // Register both the deadline and ping timer on the reader.
    post_core_work (std::weak_ptr<core_session_t> (created));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (_shutdown_test_hooks.registered)
        _shutdown_test_hooks.registered (
          shared_from_this (), {created, created->liveness_timer->get_executor (), established});
#endif
    return created;
}

void stream_host_service_t::listener_t::retire_core_rejection_locked (core_admission_t &admission)
{
    if (admission.rejection_retirement)
        return;
    const auto retired_at = ++_core_rejection_retirement;
    admission.rejection_retirement = retired_at;
    // Core can still yield queued packets after DISCONNECTED. Keep the
    // latest rejected admissions in the session index, including on a
    // continuously busy listener where a no-data boundary may never occur.
    constexpr std::uint64_t retirement_batch = 2048;
    if (retired_at % retirement_batch == 0) {
        std::erase_if (_core_sessions, [retired_at] (const auto &entry) {
            return entry.second.rejection_retirement
                   && retired_at - *entry.second.rejection_retirement >= retirement_batch;
        });
    }
}

void stream_host_service_t::listener_t::close_core_session (
  const zlink::routing_id_t &rid,
  const char *close_reason,
  disconnect_reason_t disconnect_reason) noexcept
{
    const auto key = runtime::stateful::stream_session_registry_t::connection_key (rid);
    std::shared_ptr<core_session_t> current;
    std::string retirement_id;
    std::vector<pending_packet_t> pending;
    {
        std::lock_guard lock (_core_sessions_mutex);
        auto &admission = _core_sessions[key];
        _core_creation_failures.erase (key);
        pending = take_pending_locked (admission);
        current = std::move (admission.session);
        retire_core_rejection_locked (admission);
        if (!current)
            return;
        retirement_id = current->stream.session_id ();
        ++_core_sessions_revision;
    }
    _core_sessions_changed.notify_all ();
    begin_core_session_close (std::move (retirement_id), std::move (current), close_reason,
                              std::nullopt, {}, disconnect_reason);
}

void stream_host_service_t::listener_t::finalize_core_session (
  const std::string &retirement_id,
  const std::shared_ptr<core_session_t> &current,
  detail::bound_session_stop_reason_t reason) noexcept
{
    std::unique_lock lock (current->gate);
    if (current->finalized)
        return;
    current->finalized = true;
    lock.unlock ();
    auto finalize = [this, current, retirement_id, reason] {
        auto scope = std::move (current->scope);
        detail::session_actor_manager_access_t::disconnect (*current->actors, reason);
        scope.close ();
        forget_retiring_session (retirement_id, current.get ());
    };
    // A discarded final turn can complete before the suspended callback
    // resumes. Only the retirement drain may release its scope in that case.
    if (_shutdown_cancellation.stop_requested ()) {
        std::lock_guard guard (_core_sessions_mutex);
        auto found = _retiring_sessions.find (retirement_id);
        if (found != _retiring_sessions.end () && found->second.owner.get () == current.get ()) {
            found->second.after_callbacks = std::move (finalize);
            ++_core_sessions_revision;
            _core_sessions_changed.notify_all ();
            return;
        }
    }
    finalize ();
}

void stream_host_service_t::listener_t::begin_core_session_close (
  std::string retirement_id,
  std::shared_ptr<core_session_t> current,
  const char *close_reason,
  std::optional<stream_close_reason_t> notify_reason,
  std::string_view diagnostic,
  std::optional<disconnect_reason_t> disconnect_reason) noexcept
{
    {
        const std::lock_guard session_lock (current->gate);
        if (current->closing) {
            return;
        }
        current->closing = true;
        if (current->mesh_bindings) {
            {
                const std::lock_guard bindings_lock (current->mesh_bindings->mutex);
                current->mesh_bindings->closing = true;
            }
            current->mesh_bindings->cv.notify_all ();
        }
        record_connection_closed (close_reason);
        if (current->replacement) {
            current->replacement->deactivate ();
        }
    }
    _runtime.mark_connection_closed (current->stream);
    current->liveness_timer.reset ();
    track_retiring_session (retirement_id, current, current->stream);
    unregister_active_stream (current->stream);
    // These local close labels include server_shutdown, which has no
    // stream_close_reason_t wire value.
    const std::string_view label = close_reason;
    const auto stop_reason = label == "server_shutdown" || label == "server_drain"
                               ? detail::bound_session_stop_reason_t::shutdown
                               : detail::bound_session_stop_reason_t::binding_lost;
    auto complete_close = [this, retirement_id, current, disconnect_reason, stop_reason] {
        bool dispatch_disconnected = false;
        {
            const std::lock_guard session_lock (current->gate);
            if (current->connected) {
                current->connected = false;
                dispatch_disconnected = true;
            }
        }
        if (dispatch_disconnected)
            _runtime.mark_disconnected (current->stream, stop_reason);

        auto after_retirement = [this, retirement_id, current, dispatch_disconnected,
                                 disconnect_reason, stop_reason] {
            auto finalize = [this, retirement_id, current, stop_reason] (const result_t<void> &) {
                finalize_core_session (retirement_id, current, stop_reason);
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
                if (auto *probe = detail::app_test_access_t::stream_retirement.exchange (nullptr))
                    probe->set_value ();
#endif
            };
            if (dispatch_disconnected) {
                auto disconnected = [this, current, finalize] (const result_t<void> &) {
                    auto submitted = _runtime.dispatch_disconnected_async (
                      *current->session, current->stream, finalize);
                    if (!submitted)
                        finalize (submitted);
                };
                if (disconnect_reason) {
                    stream_error_t error (stream_session_error_t::transport_error,
                                          "STREAM disconnected");
                    error._disconnect_reason = disconnect_reason;
                    auto submitted = _runtime.dispatch_error_async (
                      *current->session, current->stream, error, disconnected);
                    if (!submitted)
                        disconnected (submitted);
                } else {
                    disconnected (result_t<void>::success ());
                }
            } else {
                finalize (result_t<void>::success ());
            }
        };
        if (!current->mesh_bindings) {
            after_retirement ();
        } else {
            auto retire = [self = shared_from_this (), current, stop_reason,
                           after_retirement = std::move (after_retirement)] () mutable {
                self->retire_actor_session_bindings_async (current->mesh_bindings, *current->actors,
                                                           stop_reason,
                                                           std::move (after_retirement));
            };
            const auto now = std::chrono::steady_clock::now ();
            auto due = now + _runtime.disconnect_timeout ();
            const auto shutdown =
              _host.with_listeners ([this] (const auto &) { return _host._shutdown_deadline; });
            if (shutdown)
                due = std::min (due, *shutdown);
            if (!detail::session_actor_manager_access_t::close_egress (*current->actors,
                                                                       stop_reason, due)) {
                retire ();
            } else {
                // The packet FIFO includes suspended turns. Its completion and host
                // cancellation race to cancel one timer, whose handler alone retires.
                auto timer = std::make_shared<asio::steady_timer> (asio::system_executor{}, due);
                auto cancel = [weak = std::weak_ptr (timer),
                               won = std::make_shared<std::atomic_flag> ()] {
                    if (won->test_and_set ())
                        return;
                    if (auto pending = weak.lock ())
                        pending->cancel ();
                };
                auto forced =
                  std::make_shared<std::optional<std::stop_callback<decltype (cancel)>>> ();
                timer->async_wait (
                  [timer, current, forced, stop = _shutdown_cancellation,
                   retire = std::move (retire)] (const boost::system::error_code &error) mutable {
                      if (!error || stop.stop_requested ())
                          detail::session_actor_manager_access_t::expire_relays (*current->actors);
                      retire ();
                  });
                forced->emplace (_shutdown_cancellation, cancel);
                const auto drained = [cancel, current] (const result_t<void> &outcome) {
                    if (!outcome)
                        detail::session_actor_manager_access_t::expire_relays (*current->actors);
                    cancel ();
                };
                const auto posted = _runtime.dispatch_infrastructure_async (
                  current->stream, [] { return task_t<void> (result_t<void>::success ()); },
                  drained);
                if (!posted)
                    drained (posted);
            }
        }
        {
            const std::lock_guard lock (_core_sessions_mutex);
            ++_core_sessions_revision;
        }
        _core_sessions_changed.notify_all ();
    };
    if (notify_reason && !current->liveness->forced ()) {
        _runtime.send_session_closing (current->stream, *notify_reason, diagnostic,
                                       std::move (complete_close));
    } else {
        complete_close ();
    }
}

void stream_host_service_t::listener_t::disconnect_core_peer (const zlink::routing_id_t &rid,
                                                              const char *close_reason) noexcept
{
    try {
        std::shared_ptr<core_session_t> current;
        std::vector<pending_packet_t> pending;
        const auto key = runtime::stateful::stream_session_registry_t::connection_key (rid);
        {
            const std::lock_guard lock (_core_sessions_mutex);
            auto &admission = _core_sessions[key];
            pending = take_pending_locked (admission);
            current = admission.session;
            if (!current)
                retire_core_rejection_locked (admission);
        }
        try {
            if (_core_socket)
                disconnect_rid_if_present ([this, &rid] { _core_socket->disconnect_rid (rid); });
        }
        catch (...) {
            if (current)
                begin_core_session_close (current->stream.session_id (), current, close_reason);
            throw;
        }
        if (current)
            begin_core_session_close (current->stream.session_id (), current, close_reason);
    }
    catch (...) {
        detail::dispatch_error_reporter_t (_runtime.dispatch_options_ref ()).report_lazy ([] {
            message_dispatch_error_event_t error{};
            error.surface = dispatch_error_surface_t::stream_session;
            error.message_kind = dispatch_message_kind_t::control;
            error.reason = dispatch_error_reason_t::handler_exception;
            error.action = dispatch_error_action_t::drop;
            error.exception = std::current_exception ();
            return error;
        });
    }
}

// Completion observers may hold a session gate. The Core loop executes
// deferred work without that gate, in the same owner as receive.
void stream_host_service_t::listener_t::request_core_peer_disconnect (
  const zlink::routing_id_t &rid,
  const char *close_reason,
  std::optional<stream_close_reason_t> notify_reason,
  std::string diagnostic) noexcept
{
    post_core_work (core_close_intent_t{rid, close_reason, notify_reason, std::move (diagnostic)});
}

void stream_host_service_t::listener_t::post_core_work (core_work_t work) noexcept
{
    try {
        {
            const std::lock_guard lock (_core_pending_work_mutex);
            _core_pending_work.push_back (std::move (work));
        }
        _core_wake_timer.signal ();
    }
    catch (...) {
        report_control_failure ([] { return std::current_exception (); });
    }
}

void stream_host_service_t::listener_t::drain_pending_core_work () noexcept
{
    std::vector<core_work_t> pending;
    {
        const std::lock_guard lock (_core_pending_work_mutex);
        pending.swap (_core_pending_work);
    }
    for (auto &work : pending) {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (const auto *event = std::get_if<zlink::monitor_event_t> (&work)) {
            try {
                handle_core_monitor_event (*event);
                if (!_core_creation_failures.empty ())
                    drain_core_monitor_events ();
            }
            catch (const std::exception &) {
                report_control_failure ([] { return std::current_exception (); });
            }
            continue;
        }
#endif
        if (const auto *session = std::get_if<std::weak_ptr<core_session_t>> (&work)) {
            run_core_liveness (*session);
            continue;
        }
        auto &intent = std::get<core_close_intent_t> (work);
        if (intent.notify_reason) {
            std::shared_ptr<core_session_t> current;
            {
                const std::lock_guard lock (_core_sessions_mutex);
                const auto found = _core_sessions.find (
                  runtime::stateful::stream_session_registry_t::connection_key (intent.rid));
                if (found != _core_sessions.end ())
                    current = found->second.session;
            }
            if (current)
                terminate_session (
                  current->stream, current->liveness,
                  [this, rid = intent.rid] (stream_close_reason_t reason) {
                      request_core_peer_disconnect (rid, liveness_close_label (reason));
                  },
                  *intent.notify_reason, intent.diagnostic);
        } else {
            disconnect_core_peer (intent.rid, intent.close_reason);
        }
    }
}

void stream_host_service_t::listener_t::dispatch_core_packet (
  const zlink::routing_id_t &rid,
  const std::shared_ptr<core_session_t> &current,
  zlink::message_t payload,
  stream_header_t header,
  std::shared_ptr<accepted_stream_packet_t> accepted_packet)
{
    std::optional<result_t<void>> rejected;
    std::optional<detail::stream_metadata_t> admission_metadata;
    try {
        if (current->replacement
            && current->replacement->closing.load (std::memory_order_acquire)) {
            return;
        }

        std::lock_guard session_lock (current->gate);
        if (current->connected && !current->closing) {
            trace_stream_host ("core-dispatch-submit", _stream, header, "rid=" + rid.to_hex (),
                               &_runtime.dispatch_options_ref ());
            auto dispatched = _ingress.publish (
              _runtime, *current->session, current->stream, _stream.name, header, payload,
              std::move (accepted_packet->permit),
              [this, self = shared_from_this (), current, rid, flow = flow_context_t::current (),
               header, accepted_packet] (const result_t<void> &result,
                                         detail::stream_metadata_t metadata = {}) {
                  (void) accepted_packet;
                  trace_stream_host (
                    "core-dispatch-complete", _stream, header,
                    std::string ("result=") + (result ? "success" : "failure")
                      + (result
                           ? std::string ()
                           : " kind="
                               + std::to_string (static_cast<int> (detail::failure_kind (result)))
                               + " error="
                               + (result.error () ? result.error ()->what () : "unknown")),
                    &_runtime.dispatch_options_ref ());
                  if (!result) {
                      {
                          const flow_context_t::scope_t flow_scope (flow);
                          report_packet_dispatch_error (header, result);
                      }
                      send_core_error_frame (rid, current->stream, header, result, {},
                                             std::move (metadata));
                  }
              },
              [this] { return _stop->load (std::memory_order_acquire); },
              [&] (const result_t<void> &error, detail::stream_metadata_t metadata) {
                  rejected.emplace (error);
                  admission_metadata = std::move (metadata);
              },
              [this] (auto work) { schedule_admission (std::move (work)); });
            if (!dispatched) {
                /* Session-gate invariant (cpp-internals): no task may be
                 * completed and no close may be entered while
                 * current->gate is held. Only the rejection is recorded
                 * here; the report, the error-frame write, and the close
                 * all run below, after the gate is released. */
                rejected.emplace (dispatched);
            }
        }
    }
    catch (...) {
        request_core_peer_disconnect (rid, "protocol_error");
        return;
    }
    if (rejected) {
        trace_stream_host (
          "core-dispatch-rejected", _stream, header,
          "rid=" + rid.to_hex ()
            + " kind=" + std::to_string (static_cast<int> (detail::failure_kind (*rejected)))
            + " error=" + (rejected->error () ? rejected->error ()->what () : "unknown"),
          &_runtime.dispatch_options_ref ());
        report_packet_dispatch_error (header, *rejected);
        /* error -> close order: the protocol close is sequenced behind
         * the error-frame task terminal (disconnect_rid tears the
         * connection down immediately, so submission order alone would
         * let the close overtake the pending error write). The
         * continuation only records the close intent; the Core loop
         * executes it outside every session lock, and
         * begin_core_session_close keeps the duplicate a no-op. */
        if (detail::failure_kind (*rejected) == framework_error_kind_t::protocol_error) {
            send_core_error_frame (
              rid, current->stream, header, *rejected, [this, rid] (bool sent) {
                  request_core_peer_disconnect (rid, sent ? "protocol_error" : "transport_error");
              });
            return;
        }
        send_core_error_frame (
          rid, current->stream, header, *rejected, {},
          std::move (admission_metadata).value_or (detail::stream_metadata_t{}));
    }
}

bool stream_host_service_t::listener_t::process_core_packet (
  zlink::stream_packet_t &packet,
  application_job_queue_t::permit_t permit,
  session_liveness_t::clock_t::time_point received_at)
{
    if (!packet.routing_id ())
        return false;
    const auto rid = *packet.routing_id ();
    const auto key = runtime::stateful::stream_session_registry_t::connection_key (rid);
    std::shared_ptr<core_session_t> current;
    {
        const std::lock_guard lock (_core_sessions_mutex);
        if (const auto found = _core_sessions.find (key); found != _core_sessions.end ()) {
            if (found->second.rejection_retirement)
                return false;
            current = found->second.session;
        }
    }

    const auto udp = packet.udp_message_info ();
    bool forbidden_datagram_kind = false;
    auto decoded = _runtime.decode_header (packet.header ().to_bytes (),
                                           udp ? &forbidden_datagram_kind : nullptr);
    if (!decoded) {
        if (!udp || forbidden_datagram_kind)
            disconnect_core_peer (rid, "protocol_error");
        return false;
    }
    auto &header = decoded.value ();
    const bool unreliable_kind = header.unreliable.has_value ();
    if (udp) {
        if (header.kind () != stream_message_kind_t::send
            || _ingress.reserved_packet_name (header.packet_name ())) {
            record_unreliable_drop ("invalid_kind");
            return false;
        }
        header.unreliable = detail::stream_unreliable_t{udp->channel, udp->binding_generation};
    }

    trace_stream_host ("core-frame", _stream, header,
                       "rid=" + rid.to_hex ()
                         + " payload_bytes=" + std::to_string (packet.body ().size ()),
                       &_runtime.dispatch_options_ref ());
    if (header.kind () == stream_message_kind_t::control) {
        if (current)
            current->liveness->record_inbound (received_at, false);
        stream_t stream;
        _runtime.set_session_identity (stream, rid);
        _runtime.attach_transport_writer (
          stream,
          [this, rid] (const stream_header_t &control, const zlink::message_t &body, const auto &,
                       auto *) { return send_core_frame (rid, control, body); });
        try {
            _runtime.dispatch_control_frame (stream, header, packet.body ());
            return true;
        }
        catch (...) {
            disconnect_core_peer (rid, "protocol_error");
            return false;
        }
    }

    try {
        if (!current && draining ())
            return false;
        permit.mark_queued (packet.header ().size () + packet.body ().size ());
        if (_application_jobs)
            _application_jobs->publish_pressure ();
        if (current)
            return submit_core_packet (rid, current, std::move (header), std::move (packet.body ()),
                                       std::move (permit), received_at, unreliable_kind);

        const std::lock_guard lock (_core_sessions_mutex);
        auto &admission = _core_sessions[key];
        if (admission.rejection_retirement || draining ())
            return false;
        if (!admission.waiting) {
            auto first_read = received_at;
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            if (_shutdown_test_hooks.admission_now)
                first_read = admission_now ();
#endif
            const auto due =
              session_liveness_t::due_at (first_read, _stream.liveness.heartbeat_timeout);
            admission.waiting = _core_waiting.insert (_core_waiting.end (), {rid, due, {}});
        }
        (*admission.waiting)
          ->packets.push_back ({std::move (header), std::move (packet.body ()), std::move (permit),
                                received_at, unreliable_kind});
        return true;
    }
    catch (const std::exception &) {
        report_control_failure ([] { return std::current_exception (); });
        disconnect_core_peer (rid, "protocol_error");
    }
    return false;
}

bool stream_host_service_t::listener_t::submit_core_packet (
  const zlink::routing_id_t &rid,
  const std::shared_ptr<core_session_t> &current,
  stream_header_t &&header,
  zlink::message_t &&payload,
  application_job_queue_t::permit_t &&permit,
  session_liveness_t::clock_t::time_point received_at,
  bool unreliable_kind)
{
    const auto flow_scope = _runtime.receive_packet (header, rid);
    const bool application = header.kind () == stream_message_kind_t::send
                             || header.kind () == stream_message_kind_t::request;
    if (application && draining ())
        return false;

    // The count and host seal share the sequentially consistent order.
    // If the seal races reservation, either drain sees the reservation
    // or we reject it before dispatch. Pending replies retain their route.
    auto accepted_packet =
      std::make_shared<accepted_stream_packet_t> (shared_from_this (), std::move (permit));
    if (application && draining ())
        return false;
    current->liveness->record_inbound (received_at, true);
    auto submitted = _runtime.dispatch_infrastructure_async (
      current->stream,
      [self = shared_from_this (), current, rid, header = std::move (header),
       payload = std::move (payload), accepted_packet = std::move (accepted_packet),
       unreliable_kind, flow = flow_context_t::current ()] () mutable {
          if (unreliable_kind) {
              const auto *transport = self->find_core_transport (rid);
              if (transport && transport->route == core_route_t::datagram) {
                  self->request_core_peer_disconnect (rid, "protocol_error");
                  return task_t<void> (result_t<void>::success ());
              }
              if (self->_ingress.reserved_packet_name (header.packet_name ())) {
                  self->record_unreliable_drop ("invalid_kind");
                  return task_t<void> (result_t<void>::success ());
              }
          }
          const flow_context_t::scope_t flow_scope (std::move (flow));
          self->dispatch_core_packet (rid, current, std::move (payload), std::move (header),
                                      std::move (accepted_packet));
          return task_t<void> (result_t<void>::success ());
      },
      {});
    if (submitted)
        return true;
    disconnect_core_peer (rid, "transport_error");
    return false;
}

void stream_host_service_t::listener_t::close_core_sessions (
  const char *close_reason,
  std::optional<stream_close_reason_t> notify_reason,
  std::string_view diagnostic) noexcept
{
    struct retiring_core_session_t
    {
        std::string retirement_id;
        std::shared_ptr<core_session_t> session;
    };
    std::vector<retiring_core_session_t> sessions;
    {
        std::lock_guard lock (_core_sessions_mutex);
        sessions.reserve (_core_sessions.size ());
        for (auto &[key, admission] : _core_sessions) {
            auto &current = admission.session;
            if (!current) {
                continue;
            }
            auto retirement_id = current->stream.session_id ();
            sessions.push_back (retiring_core_session_t{std::move (retirement_id), current});
        }
        _core_sessions.clear ();
        ++_core_sessions_revision;
    }
    _core_waiting.clear ();
    _core_confirming.clear ();
    _core_sessions_changed.notify_all ();
    for (auto &retiring : sessions) {
        begin_core_session_close (std::move (retiring.retirement_id), std::move (retiring.session),
                                  close_reason, notify_reason, diagnostic);
    }
    wait_for_retiring_sessions ();
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
std::function<bool ()>
stream_host_service_test_access_t::probe_core_session_gate (stream_host_service_t &service,
                                                            const zlink::routing_id_t &rid)
{
    const auto listener = service.listener_snapshot ().at (0);
    const std::lock_guard lock (listener->_core_sessions_mutex);
    auto session =
      listener->_core_sessions.at (stateful::stream_session_registry_t::connection_key (rid))
        .session;
    return [session = std::move (session)] {
        const std::unique_lock lock (session->gate, std::try_to_lock);
        return lock.owns_lock ();
    };
}
#endif

void stream_host_service_test_access_t::create_core_sessions (
  stream_host_service_t &service, const std::vector<zlink::routing_id_t> &rids)
{
    for (const auto &listener : service.listener_snapshot ()) {
        if (!listener->_core_socket)
            continue;
        for (const auto &rid : rids)
            (void) listener->create_core_session (rid);
        return;
    }
    throw std::logic_error ("test access could not find the Core STREAM listener");
}

void stream_host_service_test_access_t::deliver_core_monitor_event (
  stream_host_service_t &service, const zlink::monitor_event_t &event)
{
    for (const auto &listener : service.listener_snapshot ()) {
        if (listener->_core_socket) {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            if (stream_host_connection_ready (event)) {
                listener->post_core_work (event);
                return;
            }
#endif
            listener->handle_core_monitor_event (event);
            return;
        }
    }
    throw std::logic_error ("test access could not find the Core STREAM listener");
}

void stream_host_service_test_access_t::expire_core_sessions (
  stream_host_service_t &service, const std::vector<zlink::routing_id_t> &rids)
{
    for (const auto &listener : service.listener_snapshot ()) {
        if (!listener->_core_socket)
            continue;
        for (const auto &rid : rids) {
            // These test-created sessions have no live Core route. Exercise
            // Core's typed NOT_FOUND result before normal queued expiration cleanup.
            disconnect_rid_if_present (
              [&listener, &rid] { listener->_core_socket->disconnect_rid (rid); });
            listener->request_core_peer_disconnect (rid, "server_shutdown");
        }
        return;
    }
    throw std::logic_error ("test access could not find the Core STREAM listener");
}

std::shared_ptr<void> stream_host_service_test_access_t::retain_connection (
  service_provider_t &services, stream_t stream, host::public_host_runtime_t &node)
{
    auto connection = node.sessions ().open (stream.session_id ());
    auto state = std::make_shared<stream_host_service_t::listener_t::core_session_t> (
      detail::service_scope_t::create (services, detail::service_scope_kind_t::stream_session),
      std::move (stream));
    state->mesh_bindings =
      std::make_shared<stream_host_service_t::listener_t::session_mesh_bindings_t> ();
    state->mesh_bindings->by_mesh.emplace (
      std::string{}, stream_host_service_t::listener_t::session_mesh_bindings_t::mesh_slot_t{
                       nullptr, connection, false});
    (void) node.sessions ().close (connection);
    return state;
}

std::optional<stateful::stream_connection_t>
stream_host_service_test_access_t::open_mesh_connection (stream_host_service_t &service,
                                                         const zlink::routing_id_t &rid,
                                                         std::string_view mesh_name)
{
    for (const auto &listener : service._listeners) {
        if (!listener || !listener->_core_socket)
            continue;
        std::shared_ptr<stream_host_service_t::listener_t::core_session_t> current;
        {
            const auto key = runtime::stateful::stream_session_registry_t::connection_key (rid);
            const std::lock_guard lock (listener->_core_sessions_mutex);
            const auto found = listener->_core_sessions.find (key);
            if (found != listener->_core_sessions.end ())
                current = found->second.session;
        }
        if (!current || !current->mesh_bindings)
            return std::nullopt;
        const auto mesh_node = listener->find_mesh_node (mesh_name);
        if (!mesh_node)
            return std::nullopt;
        return listener->get_or_open_mesh_connection (current->mesh_bindings, mesh_node, rid);
    }
    return std::nullopt;
}

} // namespace zlink::framework::runtime
