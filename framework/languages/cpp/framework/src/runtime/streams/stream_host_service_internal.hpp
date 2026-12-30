/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/eventing/runtime_wake_timer.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "runtime/streams/session_liveness.hpp"
#include "runtime/streams/admission_queue_messages.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/stream_packet.hpp>
#include <zlink/Contracts/Sockets/stream_socket.hpp>
#include <opentelemetry/metrics/meter.h>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <list>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <variant>

namespace zlink
{
class submit_error_t;
}

namespace zlink::framework::runtime
{

namespace asio = boost::asio;
using detail::stream_header_flags_t;
using detail::stream_header_t;
using detail::stream_message_kind_t;

[[noreturn]] void throw_core_submit_failure (const zlink::submit_error_t &error,
                                             bool unreliable,
                                             bool admitted,
                                             stateful::stream_push_diagnostics_t *push_diagnostics);

namespace stream_host_detail
{

bool stream_uses_udp (std::string_view endpoint);
bool stream_uses_websocket (std::string_view endpoint);
bool stream_uses_wss (std::string_view endpoint);
bool stream_uses_tls (std::string_view endpoint);
bool stream_trace_enabled ();
void trace_stream_host_enabled (std::string_view stage,
                                const stream_snapshot_t &stream,
                                std::optional<stream_header_t> header = std::nullopt,
                                std::string_view detail = {},
                                const dispatch_options_t *options = nullptr);

extern const char session_creation_failed_diagnostic[];
} // namespace stream_host_detail

// Avoid building detail strings or copying an optional header unless the
// explicitly requested low-level diagnostic trace is enabled.
#define trace_stream_host(...)                                                                     \
    do {                                                                                           \
        if (stream_host_detail::stream_trace_enabled ())                                           \
            stream_host_detail::trace_stream_host_enabled (__VA_ARGS__);                           \
    } while (false)

class stream_host_service_t::listener_t : public std::enable_shared_from_this<listener_t>
{
    friend struct stream_host_service_test_access_t;

  public:
    listener_t (
      detail::stream_runtime_t runtime,
      std::shared_ptr<const stream_snapshot_t> stream,
      bool fallback,
      std::shared_ptr<detail::connect_token_verification_t> connect_token_verification,
      std::optional<std::string> advertise_host,
      detail::stream_session_factory_t session_factory,
      service_provider_t &services,
      stream_host_service_t &host,
      std::shared_ptr<std::atomic_bool> drain_flag,
      std::stop_token shutdown_cancellation,
      std::shared_ptr<framework::detail::monitoring_runtime_state_t> monitoring,
      std::shared_ptr<runtime_failure_collector_t> runtime_failures,
      std::map<std::string, std::shared_ptr<detail::mesh_node_runtime_t>, std::less<>> mesh_nodes,
      std::shared_ptr<zlink::context_t> core_context,
      std::shared_ptr<application_job_queue_t> application_jobs,
      stream_host_ingress_t &ingress,
      std::chrono::milliseconds session_replacement_callback_timeout,
      asio::io_context &liveness_io);

    using session_liveness_t = runtime::session_liveness_t;

    struct active_session_t
    {
        stream_t stream;
        std::function<void (stream_close_reason_t, std::string)> request_terminate;
    };

    // A lookup borrows the routing id bytes instead of building a key string.
    struct transparent_rid_hash_t
    {
        using is_transparent = void;

        std::size_t operator() (std::string_view rid) const noexcept
        {
            return std::hash<std::string_view>{}(rid);
        }
    };

    struct session_mesh_bindings_t
    {
        struct entry_t
        {
            std::shared_ptr<detail::mesh_node_runtime_t> mesh_node;
            runtime::stateful::stream_connection_t connection;
        };

        struct mesh_slot_t
        {
            std::shared_ptr<detail::mesh_node_runtime_t> mesh_node;
            std::optional<runtime::stateful::stream_connection_t> connection;
            bool opening = false;
        };

        std::mutex mutex;
        std::condition_variable cv;
        bool closing = false;
        std::size_t in_flight_opens = 0;
        std::atomic_bool physical_close_requested{false};
        std::map<std::string, mesh_slot_t, std::less<>> by_mesh;
        std::map<std::pair<std::string, std::uint64_t>, entry_t> by_binding;
    };

    struct replacement_session_state_t
    {
        struct actor_binding_t
        {
            std::uint64_t object_generation = 0;
            std::uint64_t binding_generation = 0;
            std::weak_ptr<detail::mesh_node_runtime_t> mesh_node;
        };

        std::mutex gate;
        zlink::routing_id_t session_rid;
        stream_t stream;
        std::map<std::string, actor_binding_t> actor_bindings;
        std::atomic_bool closing{false};
        bool accepting_replacements = true;
        std::function<void ()> close_connection;
        detail::stream_runtime_t::actor_binding_replaced_dispatch_t dispatch_replacement;
        detail::actor_gateway_runtime_t actor_gateway;
        std::shared_ptr<runtime_failure_collector_t> failures;
        std::shared_ptr<detail::bound_session_replacement_handler_t> handler;

        replacement_session_state_t (
          zlink::routing_id_t session_rid_,
          stream_t stream_,
          std::function<void ()> close_connection_,
          detail::stream_runtime_t::actor_binding_replaced_dispatch_t dispatch_replacement_,
          detail::actor_gateway_runtime_t actor_gateway_,
          std::shared_ptr<runtime_failure_collector_t> failures_);

        ~replacement_session_state_t ();

        void deactivate () noexcept;

        task_t<void> dispatch_if_active (stream_t &dispatch_stream, std::string actor_id);

        bool exact (const runtime::protocol::bound_session_replaced_t &replacement);
    };

    void register_active_stream (
      const stream_t &stream,
      std::function<void (stream_close_reason_t, std::string)> request_terminate);

    void unregister_active_stream (const stream_t &stream);

    template <typename Work> void schedule_admission (Work work)
    {
        asio::post (_liveness_io, [self = shared_from_this (), work = std::move (work),
                                   flow = flow_context_t::current ()] () mutable {
            const flow_context_t::scope_t flow_scope (std::move (flow));
            work (std::move (self));
        });
    }

    void
    push_admission (std::shared_ptr<const std::vector<admission_queue::delivery_t>> deliveries);

    void report_admission_error (std::exception_ptr error);

    std::size_t active_session_count ();
    bool
    wait_for_accepted_callbacks_until (std::chrono::steady_clock::time_point deadline) noexcept;

    void begin_drain_sessions ();
    void wait_for_application_return ();
    std::vector<stream_t> callback_streams ();
    std::string running_application ();

    void notify_sessions_closing (stream_close_reason_t reason, std::string_view diagnostic);

    void force_close_sessions (stream_close_reason_t reason, std::string_view diagnostic);

    template <typename Close>
    void terminate_session (stream_t &stream,
                            const std::shared_ptr<session_liveness_t> &liveness,
                            const Close &close,
                            stream_close_reason_t reason,
                            std::string_view diagnostic)
    {
        if (!liveness->try_terminate (reason))
            return;
        _runtime.send_session_closing (stream, reason, diagnostic,
                                       [close, reason] { close (reason); });
    }

    template <typename Close>
    void apply_liveness (stream_t &stream,
                         const std::shared_ptr<session_liveness_t> &liveness,
                         session_liveness_t::decision_t decision,
                         const Close &close)
    {
        switch (decision) {
            case session_liveness_t::decision_t::none:
                break;
            case session_liveness_t::decision_t::send_heartbeat:
                _runtime.send_heartbeat_ping (stream);
                break;
            case session_liveness_t::decision_t::idle_timeout:
                terminate_session (stream, liveness, close, stream_close_reason_t::idle_timeout,
                                   "application idle timeout");
                return;
            case session_liveness_t::decision_t::heartbeat_timeout:
                terminate_session (stream, liveness, close,
                                   stream_close_reason_t::heartbeat_timeout,
                                   "heartbeat inbound timeout");
                return;
        }
    }

    template <typename OnDue>
    static void schedule_liveness (asio::steady_timer &timer,
                                   const session_liveness_t &liveness,
                                   const session_liveness_t::reader_t &reader,
                                   OnDue on_due)
    {
        const auto due = liveness.next_due (reader);
        timer.expires_at (due);
        if (due == session_liveness_t::clock_t::time_point::max ())
            return;
        timer.async_wait ([on_due = std::move (on_due)] (const boost::system::error_code &error) {
            if (!error)
                on_due ();
        });
    }

    static const char *liveness_close_label (stream_close_reason_t reason) noexcept;

    void record_connection_opened () const;

    void record_connection_closed (const char *close_reason) const;

    bool draining () const noexcept;

    template <typename FailureFactory>
    void report_packet_failure (const stream_header_t &header,
                                const FailureFactory &failure_factory) const;

    void report_packet_dispatch_error (const stream_header_t &header,
                                       const result_t<void> &dispatched) const;

    packet_stream_session_t *create_session (service_provider_t &services,
                                             const zlink::routing_id_t &rid,
                                             const stream_header_t *first_packet);
    void finish_creation_failures ();

    template <typename ExceptionFactory>
    void report_control_failure (const ExceptionFactory &exception_factory) const
    {
        detail::dispatch_error_reporter_t (_runtime.dispatch_options_ref ()).report_lazy ([&] {
            message_dispatch_error_event_t error{};
            error.surface = dispatch_error_surface_t::stream_session;
            error.message_kind = dispatch_message_kind_t::control;
            error.reason = dispatch_error_reason_t::handler_exception;
            error.action = dispatch_error_action_t::drop;
            error.exception = exception_factory ();
            return error;
        });
    }

    void run_guarded () noexcept;

    void wait_started ();

    std::string listener_endpoint () const;

    const std::string &name () const noexcept;

    void wake_reader () noexcept;

  private:
    struct core_session_t;

    enum class core_route_t
    {
        datagram,
        byte_stream
    };

    struct core_transport_t
    {
        std::string_view scheme;
        core_route_t route;
    };

    static const core_transport_t *core_transport (std::string_view endpoint) noexcept;

    const core_transport_t *find_core_transport (const zlink::routing_id_t &rid);

    struct pending_packet_t
    {
        stream_header_t header;
        zlink::message_t payload;
        application_job_queue_t::permit_t permit;
        session_liveness_t::clock_t::time_point received_at;
        bool unreliable_kind;
    };

    struct pending_connection_t
    {
        zlink::routing_id_t rid;
        session_liveness_t::clock_t::time_point due;
        std::vector<pending_packet_t> packets;
        bool confirming = false;
    };

    using waiting_t = std::list<pending_connection_t>;

    struct core_admission_t
    {
        std::shared_ptr<core_session_t> session;
        std::optional<std::uint64_t> rejection_retirement;
        const core_transport_t *transport = nullptr;
        std::optional<waiting_t::iterator> waiting;
    };

    struct core_close_intent_t
    {
        zlink::routing_id_t rid;
        const char *close_reason;
        std::optional<stream_close_reason_t> notify_reason;
        std::string diagnostic;
    };
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    using core_work_t =
      std::variant<core_close_intent_t, std::weak_ptr<core_session_t>, zlink::monitor_event_t>;
#else
    using core_work_t = std::variant<core_close_intent_t, std::weak_ptr<core_session_t>>;
#endif

    void schedule_core_liveness (const std::shared_ptr<core_session_t> &session,
                                 const session_liveness_t::reader_t &reader);

    void run_core_liveness (
      const std::weak_ptr<core_session_t> &session,
      std::optional<session_liveness_t::clock_t::time_point> released = {}) noexcept;

    task_t<void>
    send_core_frame (zlink::routing_id_t rid,
                     stream_header_t header,
                     zlink::message_t payload,
                     std::shared_ptr<detail::stream_reply_submission_t> admission_reply = {},
                     runtime::stateful::stream_push_diagnostics_t *push_diagnostics = nullptr);

    void send_core_error_frame (const zlink::routing_id_t &rid,
                                const stream_t &stream,
                                const stream_header_t &request_header,
                                const result_t<void> &error,
                                std::function<void (bool)> completed = {},
                                detail::stream_metadata_t admission_metadata = {}) noexcept;

    void reject_core_session (const zlink::routing_id_t &rid, const stream_header_t *first_packet);
    void reject_core_session_for_drain (const zlink::routing_id_t &rid);

    void run_core_stream ();

  public:
    // Gives the peers the time left until the deadline, or none without a deadline.
    void apply_linger (std::optional<std::chrono::steady_clock::time_point> deadline);
    void close_core_resources (std::optional<std::chrono::steady_clock::time_point> deadline);

  private:
    bool
    begin_actor_binding_replacement (const std::shared_ptr<replacement_session_state_t> &state,
                                     const runtime::protocol::bound_session_replaced_t &replacement,
                                     std::string_view receiving_mesh_name);

    std::shared_ptr<replacement_session_state_t> register_replacement_session (
      const zlink::routing_id_t &session_rid,
      const stream_t &stream,
      std::function<void ()> close_connection,
      detail::stream_runtime_t::actor_binding_replaced_dispatch_t dispatch_replacement);

    std::shared_ptr<detail::mesh_node_runtime_t>
    find_mesh_node (std::string_view mesh_name) const noexcept;

    std::optional<runtime::stateful::stream_connection_t>
    get_or_open_mesh_connection (const std::shared_ptr<session_mesh_bindings_t> &bindings,
                                 const std::shared_ptr<detail::mesh_node_runtime_t> &mesh_node,
                                 const zlink::routing_id_t &session_rid);

    void configure_disconnect (session_actor_manager_t &actors,
                               std::shared_ptr<session_mesh_bindings_t> bindings);

    request_task_t<void>
    bind_actor_session (std::shared_ptr<session_mesh_bindings_t> bindings,
                        zlink::routing_id_t session_rid,
                        actor_ref_t actor,
                        std::shared_ptr<replacement_session_state_t> replacement,
                        std::uint64_t binding_generation,
                        std::function<void ()> publish_client_binding);

    task_t<void> retire_actor_session_bindings (std::shared_ptr<session_mesh_bindings_t> bindings,
                                                session_actor_manager_t &actors,
                                                detail::bound_session_stop_reason_t reason);

    void retire_actor_session_bindings_async (std::shared_ptr<session_mesh_bindings_t> bindings,
                                              session_actor_manager_t &actors,
                                              detail::bound_session_stop_reason_t reason,
                                              std::function<void ()> completed);

    session_liveness_t::clock_t::time_point admission_now () const;
    void expire_pending_connections (session_liveness_t::clock_t::time_point cut);
    void drain_core_monitor_events ();

    void handle_core_monitor_event (const zlink::monitor_event_t &monitor_event);

    std::vector<pending_packet_t> take_pending_locked (core_admission_t &admission);
    std::shared_ptr<core_session_t>
    create_core_session (const zlink::routing_id_t &rid,
                         const zlink::monitor_event_t *ready = nullptr,
                         const stream_header_t *first_packet = nullptr);
    bool submit_core_packet (const zlink::routing_id_t &rid,
                             const std::shared_ptr<core_session_t> &current,
                             stream_header_t &&header,
                             zlink::message_t &&payload,
                             application_job_queue_t::permit_t &&permit,
                             session_liveness_t::clock_t::time_point received_at,
                             bool unreliable_kind);

    void retire_core_rejection_locked (core_admission_t &admission);

    void close_core_session (const zlink::routing_id_t &rid,
                             const char *close_reason,
                             disconnect_reason_t disconnect_reason) noexcept;

    void finalize_core_session (const std::string &retirement_id,
                                const std::shared_ptr<core_session_t> &current,
                                detail::bound_session_stop_reason_t reason) noexcept;

    void track_retiring_session (std::string retirement_id,
                                 std::shared_ptr<const void> owner,
                                 stream_t stream);

    void forget_retiring_session (const std::string &retirement_id, const void *owner) noexcept;

    void begin_core_session_close (
      std::string retirement_id,
      std::shared_ptr<core_session_t> current,
      const char *close_reason,
      std::optional<stream_close_reason_t> notify_reason = std::nullopt,
      std::string_view diagnostic = {},
      std::optional<disconnect_reason_t> disconnect_reason = std::nullopt) noexcept;

    void wait_for_retiring_sessions () noexcept;

    void disconnect_core_peer (const zlink::routing_id_t &rid, const char *close_reason) noexcept;

    void
    request_core_peer_disconnect (const zlink::routing_id_t &rid,
                                  const char *close_reason,
                                  std::optional<stream_close_reason_t> notify_reason = std::nullopt,
                                  std::string diagnostic = {}) noexcept;

    void post_core_work (core_work_t work) noexcept;

    void drain_pending_core_work () noexcept;

    struct accepted_stream_packet_t
    {
        accepted_stream_packet_t (std::shared_ptr<listener_t> listener,
                                  application_job_queue_t::permit_t permit);
        ~accepted_stream_packet_t ();
        accepted_stream_packet_t (const accepted_stream_packet_t &) = delete;
        accepted_stream_packet_t &operator= (const accepted_stream_packet_t &) = delete;

        std::shared_ptr<listener_t> listener;
        application_job_queue_t::permit_t permit;
    };

    void dispatch_core_packet (const zlink::routing_id_t &rid,
                               const std::shared_ptr<core_session_t> &current,
                               zlink::message_t payload,
                               stream_header_t header,
                               std::shared_ptr<accepted_stream_packet_t> accepted_packet);

    bool process_core_packet (zlink::stream_packet_t &packet,
                              application_job_queue_t::permit_t permit,
                              session_liveness_t::clock_t::time_point received_at);

    void close_core_sessions (const char *close_reason = "server_shutdown",
                              std::optional<stream_close_reason_t> notify_reason = std::nullopt,
                              std::string_view diagnostic = {}) noexcept;

    void mark_started ();
    void mark_start_failed (std::string message);
    bool start_ingress ();

    detail::stream_runtime_t _runtime;
    std::shared_ptr<const stream_snapshot_t> _registration;
    const stream_snapshot_t &_stream;
    const std::string &_endpoint;
    std::shared_ptr<detail::connect_token_verification_t> _connect_token_verification;
    const char *_metric_transport;
    opentelemetry::nostd::unique_ptr<opentelemetry::metrics::Counter<double>> _opened_metric,
      _closed_metric;
    opentelemetry::nostd::unique_ptr<opentelemetry::metrics::Counter<double>>
      _unreliable_drop_metric;
    void record_unreliable_drop (const char *reason);
    opentelemetry::nostd::unique_ptr<opentelemetry::metrics::UpDownCounter<double>> _active_metric;
    std::optional<std::string> _advertise_host;
    detail::stream_session_factory_t _session_factory;
    service_provider_t *_services;
    stream_host_service_t &_host;
    std::atomic_bool *_stop;
    std::shared_ptr<std::atomic_bool> _drain_flag;
    std::stop_token _shutdown_cancellation;
    std::shared_ptr<framework::detail::monitoring_runtime_state_t> _monitoring;
    std::shared_ptr<runtime_failure_collector_t> _runtime_failures;
    std::map<std::string, std::shared_ptr<detail::mesh_node_runtime_t>, std::less<>> _mesh_nodes;
    std::shared_ptr<zlink::context_t> _core_context;
    std::shared_ptr<application_job_queue_t> _application_jobs;
    stream_host_ingress_t &_ingress;
    std::chrono::milliseconds _session_replacement_callback_timeout;

    runtime::state_lane_t _active_streams_lane;
    // Keyed by the routing id bytes; a listener has at most one active session per routing id.
    std::unordered_map<std::string, active_session_t, transparent_rid_hash_t, std::equal_to<>>
      _active_streams;
    asio::io_context &_liveness_io;
    std::mutex _core_socket_mutex;
    std::unique_ptr<zlink::stream_socket_t> _core_socket;
    std::unique_ptr<zlink::socket_monitor_t> _core_monitor;
    std::unique_ptr<zlink::poller_t> _core_poller;
    eventing::runtime_wake_timer_t _core_wake_timer;
    std::unique_ptr<application_supply_slot_t> _core_application_supply;
    // Core exposes the peer identity after recv_packet. The permit gates this
    // listener's reader, so its receive clock is shared by all Core sessions.
    session_liveness_t::reader_t _core_reader_liveness;
    session_expiry_queue_t<core_session_t> _core_expiry;
    std::mutex _core_pending_work_mutex;
    std::vector<core_work_t> _core_pending_work;
    std::mutex _core_sessions_mutex;
    std::map<std::string, core_admission_t> _core_sessions;
    // One reader and one node timeout keep arrival order equal to deadline order.
    waiting_t _core_waiting;
    waiting_t _core_confirming;
    bool _monitor_more = false;
    struct creation_failure_t
    {
        zlink::routing_id_t rid;
        std::optional<stream_header_t> first;
        std::exception_ptr exception;
    };
    // Only until the reader has observed disconnects that arrived during the factory call.
    std::map<std::string, creation_failure_t> _core_creation_failures;
    std::uint64_t _core_rejection_retirement = 0;
    /* stop () waits until Session retirement and callbacks complete. */
    struct retiring_session_t
    {
        std::shared_ptr<const void> owner;
        stream_t stream;
        std::function<void ()> after_callbacks{};
    };
    std::map<std::string, retiring_session_t> _retiring_sessions;
    std::condition_variable _core_sessions_changed;
    std::uint64_t _core_sessions_revision = 0;
    std::mutex _accepted_packet_callbacks_mutex;
    std::condition_variable _accepted_packet_callbacks_changed;
    std::atomic_size_t _accepted_packet_callbacks{0};
    std::atomic_bool _waiting_for_packet_callbacks{false};
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    stream_host_shutdown_test_hooks_t _shutdown_test_hooks;
    std::weak_ptr<const zlink::routing_id_t> _test_actor_push_backpressure; // _core_socket_mutex
#endif
    mutable std::mutex _ready_mutex;
    std::condition_variable _ready_cv;
    std::string _bound_endpoint;
    bool _started = false;
    bool _start_failed = false;
    std::string _start_error;
};

} // namespace zlink::framework::runtime
