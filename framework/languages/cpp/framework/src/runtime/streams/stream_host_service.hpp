/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/configuration/detail/framework_options_state.hpp>
#include <zlink/framework/contracts/configuration/module.hpp>
#include <zlink/framework/contracts/streams/stream.hpp>

#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/stateful/stream_session_registry.hpp"
#include "runtime/streams/stream_runtime.hpp"

#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Eventing/events.hpp>

#include <boost/asio/io_context.hpp>

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/ip/tcp.hpp>
#endif

#include <atomic>
#include <chrono>
#include <concepts>
#include <functional>
#include <type_traits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <thread>
#include <unordered_set>
#include <vector>

namespace zlink::framework::detail
{
struct app_test_access_t;
class monitoring_runtime_state_t;
class mesh_node_runtime_t;
class delay_owner_t;
} // namespace zlink::framework::detail

namespace zlink::framework::runtime
{

struct stream_host_service_test_access_t;
class stream_host_ingress_t;
namespace admission_queue
{
class queue_node_t;
}
class host_capacity_runtime_t;
namespace host
{
class public_host_runtime_t;
}

inline bool stream_host_connection_ready (const zlink::monitor_event_t &event) noexcept
{
    return event.event == zlink::monitor_event::connection_ready
           && zlink::has_flag (event.flags, zlink::monitor_event_flag_t::connection_ready_edge)
           && event.routing_id.has_value ();
}

/* Test-only fault injection for the Core STREAM host. Production code never
 * sets these flags; unit tests use them to force the rare failure shapes
 * (for example a pre-suspension throw in the Core error-frame write) that
 * cannot be produced deterministically from the wire. */
struct stream_host_core_test_faults_t
{
    std::atomic_bool fail_core_error_frame_send{false};
};
stream_host_core_test_faults_t &stream_host_core_test_faults () noexcept;

class stream_host_service_t final : public hosted_service_t, public hosted_service_lifecycle_t
{
  public:
    stream_host_service_t (
      std::shared_ptr<runtime_failure_collector_t> failures,
      detail::stream_runtime_t runtime,
      std::vector<stream_snapshot_t> streams,
      std::map<std::string, detail::stream_session_factory_t> session_factories,
      std::chrono::milliseconds session_replacement_callback_timeout,
      std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> mesh_nodes = {},
      std::map<std::string, std::optional<std::string>> advertise_hosts = {},
      std::shared_ptr<listener_status_registry_t> listener_statuses = {},
      std::shared_ptr<application_job_queue_t> application_jobs = {},
      std::shared_ptr<host_capacity_runtime_t> host_capacity = {},
      std::shared_ptr<zlink::context_t> core_context = {});
    template <typename MeshNodePtr>
        requires (std::same_as<std::remove_cvref_t<MeshNodePtr>,
                               std::shared_ptr<detail::mesh_node_runtime_t>>
                  || std::same_as<std::remove_cvref_t<MeshNodePtr>, std::nullptr_t>)
    stream_host_service_t (
      std::shared_ptr<runtime_failure_collector_t> failures,
      detail::stream_runtime_t runtime,
      std::vector<stream_snapshot_t> streams,
      std::map<std::string, detail::stream_session_factory_t> session_factories,
      std::chrono::milliseconds session_replacement_callback_timeout,
      MeshNodePtr &&mesh_node,
      std::map<std::string, std::optional<std::string>> advertise_hosts = {},
      std::shared_ptr<listener_status_registry_t> listener_statuses = {},
      std::shared_ptr<application_job_queue_t> application_jobs = {},
      std::shared_ptr<host_capacity_runtime_t> host_capacity = {},
      std::shared_ptr<zlink::context_t> core_context = {}) :
        stream_host_service_t (
          std::move (failures),
          std::move (runtime),
          std::move (streams),
          std::move (session_factories),
          session_replacement_callback_timeout,
          [&] {
              std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> nodes;
              std::shared_ptr<detail::mesh_node_runtime_t> node (
                std::forward<MeshNodePtr> (mesh_node));
              if (node)
                  nodes.push_back (std::move (node));
              return nodes;
          }(),
          std::move (advertise_hosts),
          std::move (listener_statuses),
          std::move (application_jobs),
          std::move (host_capacity),
          std::move (core_context))
    {
    }
    ~stream_host_service_t () override;

    task_t<void> start (service_provider_t &services) override;
    void begin_drain (std::chrono::steady_clock::time_point deadline) noexcept override;
    void seal_application_dispatch () noexcept override;
    void request_stop () noexcept override;
    void stop () noexcept override;
    int shutdown_request_priority () const noexcept override { return 100; }

    /* graceful-drain-handoff §5: a draining node closes brand-new STREAM
     * connections with session-closing(server_drain); existing sessions
     * continue until handoff/deadline. */
    void bind_drain_flag (std::shared_ptr<std::atomic_bool> flag) noexcept
    {
        _drain_flag = std::move (flag);
    }

    void bind_shutdown_cancellation (std::stop_token cancellation) noexcept
    {
        _shutdown_cancellation = std::move (cancellation);
    }

    void bind_monitoring (
      std::shared_ptr<framework::detail::monitoring_runtime_state_t> monitoring) noexcept
    {
        _monitoring = std::move (monitoring);
    }
    void bind_admission_queue (std::shared_ptr<admission_queue::queue_node_t> queue);
    void bind_delay_owner (detail::delay_owner_t &owner) noexcept { _delay_owner = &owner; }

    /* graceful-drain-handoff §7: sends session-closing(reason) to every
     * active session (bounded, best effort). The caller decides whether to
     * close connections afterwards; heartbeat/idle policies own their own
     * reasons. */
    void notify_sessions_closing (stream_close_reason_t reason,
                                  std::string_view diagnostic) noexcept;

    /* graceful-drain-handoff §7 forced teardown: notifies and closes every
     * active session so the client-visible reason stays the forced one. */
    void force_close_sessions (stream_close_reason_t reason, std::string_view diagnostic) noexcept;

    int shutdown_stop_priority () const noexcept override { return 90; }
    void wait_for_application_return () noexcept override;
    std::string running_application () override;
    bool wait_for_accepted_callbacks_until (
      std::chrono::steady_clock::time_point deadline) noexcept override;
    bool drain_sessions_until (std::chrono::steady_clock::time_point deadline) noexcept override;
    void force_close_sessions () noexcept override;

  private:
    friend struct detail::app_test_access_t;
    friend struct stream_host_service_test_access_t;
    class listener_t;
    using listeners_t = std::vector<std::shared_ptr<listener_t>>;

    static task_t<void> report_admission (std::weak_ptr<stream_host_ingress_t> ingress,
                                          std::shared_ptr<std::atomic_bool> stop,
                                          detail::delay_owner_t &delays,
                                          std::stop_token cancellation,
                                          std::vector<std::weak_ptr<listener_t>> listeners);

    enum class admission_t
    {
        inactive,
        accepting,
        sealed
    };

    template <typename Operation> auto with_listeners (Operation operation)
    {
        const std::lock_guard lock (_listeners_mutex);
        return operation (_listeners);
    }

    void set_admission_locked (admission_t next) noexcept;
    listeners_t listener_snapshot ();
    listeners_t request_listener_stop (admission_t next);
    void stop_listeners (admission_t next,
                         std::optional<std::chrono::steady_clock::time_point> deadline) noexcept;

    std::shared_ptr<std::atomic_bool> _drain_flag;
    std::stop_token _shutdown_cancellation;
    std::shared_ptr<framework::detail::monitoring_runtime_state_t> _monitoring;
    detail::stream_runtime_t _runtime;
    std::shared_ptr<const std::vector<stream_snapshot_t>> _streams;
    std::map<std::string, detail::stream_session_factory_t> _session_factories;
    std::chrono::milliseconds _session_replacement_callback_timeout;
    std::map<std::string, std::optional<std::string>> _advertise_hosts;
    std::shared_ptr<listener_status_registry_t> _listener_statuses;
    std::map<std::string, std::shared_ptr<detail::mesh_node_runtime_t>, std::less<>> _mesh_nodes;
    // The Core context of the STREAM socket: the mesh node's when present, else this one.
    std::shared_ptr<zlink::context_t> _core_context;
    std::shared_ptr<application_job_queue_t> _application_jobs;
    std::shared_ptr<stream_host_ingress_t> _ingress;
    detail::delay_owner_t *_delay_owner = nullptr;
    std::atomic<admission_t> _admission{admission_t::inactive};
    // Existing sessions keep using the transport during graceful drain.
    std::atomic_bool _transport_stop{false};
    // Outlives the host for the detached admission report loop (#4546).
    std::shared_ptr<std::atomic_bool> _admission_report_stop =
      std::make_shared<std::atomic_bool> (false);
    boost::asio::io_context _liveness_io;
    std::mutex _listeners_mutex;
    listeners_t _listeners;
    // Guarded by _listeners_mutex. Unset until a shutdown fixes the deadline, and again once the
    // stop is forced.
    std::optional<std::chrono::steady_clock::time_point> _shutdown_deadline;
    std::vector<std::thread> _threads;
    std::thread _liveness_thread;
};

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
struct stream_host_test_connection_t
{
    stream_host_test_connection_t (const std::shared_ptr<void> &connection,
                                   boost::asio::any_io_executor executor = {},
                                   std::chrono::steady_clock::time_point established_ = {}) :
        owner (connection), liveness_executor (std::move (executor)), established (established_)
    {
    }

    std::weak_ptr<void> owner;
    boost::asio::any_io_executor liveness_executor;
    std::chrono::steady_clock::time_point established;
};

struct stream_host_shutdown_test_hooks_t
{
    std::function<void (std::weak_ptr<void>, stream_host_test_connection_t)> registered;
    std::function<void (bool)> before_terminate;
    std::function<bool (const zlink::monitor_event_t &)> defer_connection_ready = {};
    std::function<std::chrono::steady_clock::time_point ()> admission_now = {};
    std::function<std::optional<zlink::monitor_event_t> ()> admission_monitor = {};
    std::function<void (std::chrono::milliseconds)> admission_poll = {};
};
#endif

struct stream_host_service_test_access_t
{
    static std::string fallback_endpoint (stream_host_service_t &service);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    // The listener is the one a stream_startup_event_t reports.
    static std::chrono::milliseconds core_linger (const std::weak_ptr<void> &listener);
    static std::size_t active_session_count (stream_host_service_t &service);
    static std::function<bool ()> probe_core_session_gate (stream_host_service_t &service,
                                                           const zlink::routing_id_t &rid);
    // The probe is armed only while the returned handle is alive.
    static std::shared_ptr<const zlink::routing_id_t>
    backpressure_next_actor_push (stream_host_service_t &service, zlink::routing_id_t rid);
    static std::function<void ()> observe_shutdown (stream_host_service_t &service,
                                                    stream_host_shutdown_test_hooks_t hooks);
#endif
    static std::shared_ptr<void> retain_connection (service_provider_t &services,
                                                    stream_t stream,
                                                    host::public_host_runtime_t &node);
    static std::optional<stateful::stream_connection_t> open_mesh_connection (
      stream_host_service_t &service, const zlink::routing_id_t &rid, std::string_view mesh_name);
    static void create_core_sessions (stream_host_service_t &service,
                                      const std::vector<zlink::routing_id_t> &rids);
    static void deliver_core_monitor_event (stream_host_service_t &service,
                                            const zlink::monitor_event_t &event);
    static void expire_core_sessions (stream_host_service_t &service,
                                      const std::vector<zlink::routing_id_t> &rids);
};

} // namespace zlink::framework::runtime
