/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/streams/connect_token_verification.hpp"
#include "runtime/streams/stream_host_service_internal.hpp"

#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/dispatch/host_capacity_runtime.hpp"
#include "runtime/streams/stream_host_ingress.hpp"
#include "runtime/streams/stream_startup_test_probe.hpp"
#include "runtime/timers/async_delay.hpp"
#include "runtime/transport/listener_identity.hpp"
#include "runtime/utils/listener_socket_options.hpp"
#include "runtime/utils/poll_interval_wait.hpp"
#include <boost/asio/post.hpp>
#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <stdexcept>

namespace zlink::framework::runtime::stream_host_detail
{

const char session_creation_failed_diagnostic[] = "STREAM session creation failed";

bool stream_uses_udp (std::string_view endpoint)
{
    return endpoint.starts_with ("udp://");
}

// Endpoints reach these predicates already normalized by the stream builder, so the scheme is
// lowercase and one comparison per scheme is enough.
bool stream_uses_wss (std::string_view endpoint)
{
    return endpoint.starts_with ("wss://");
}

bool stream_uses_websocket (std::string_view endpoint)
{
    return endpoint.starts_with ("ws://") || stream_uses_wss (endpoint);
}

bool stream_uses_tls (std::string_view endpoint)
{
    return endpoint.starts_with ("tls://") || stream_uses_wss (endpoint);
}

std::optional<std::string> socket_endpoint_text (const tcp::endpoint &endpoint)
{
    try {
        return endpoint.address ().to_string () + ":" + std::to_string (endpoint.port ());
    }
    catch (const boost::system::system_error &) {
        return std::nullopt;
    }
}

bool stream_trace_enabled ()
{
    // The trace is opt-in for the whole process: read the environment once, as the
    // connector runtime does, instead of on every received packet.
    static const bool enabled = [] {
        const char *value = std::getenv ("ZLINK_CPP_STREAM_TRACE");
        return value != nullptr && std::string_view (value) != "0" && std::string_view (value) != "";
    }();
    return enabled;
}

namespace
{

const char *stream_kind_name (stream_message_kind_t kind)
{
    switch (kind) {
        case stream_message_kind_t::send:
            return "send";
        case stream_message_kind_t::request:
            return "request";
        case stream_message_kind_t::response:
            return "response";
        case stream_message_kind_t::error:
            return "error";
        case stream_message_kind_t::control:
            return "control";
    }
    return "unknown";
}

} // namespace

void trace_stream_host_enabled (std::string_view stage,
                                const stream_snapshot_t &stream,
                                std::optional<stream_header_t> header,
                                std::string_view detail)
{
    std::cerr << "zlink-cpp-stream-trace side=server stage=" << stage << " stream=" << stream.name
              << " endpoint=" << stream.bind_endpoint;
    if (header) {
        std::cerr << " seq="
                  << (header->request_seq () ? std::to_string (*header->request_seq ()) : "-")
                  << " name=" << header->packet_name ()
                  << " kind=" << stream_kind_name (header->kind ());
    }
    if (!detail.empty ()) {
        std::cerr << " " << detail;
    }
    std::cerr << std::endl;
}

} // namespace zlink::framework::runtime::stream_host_detail

namespace zlink::framework::runtime
{

using stream_host_detail::socket_endpoint_text;
using stream_host_detail::stream_uses_tls;
using stream_host_detail::stream_uses_udp;
using stream_host_detail::stream_uses_wss;
using stream_host_detail::stream_uses_websocket;

namespace
{

struct parsed_tcp_endpoint_t
{
    std::string host;
    std::string port;
};

parsed_tcp_endpoint_t parse_host_port (const std::string &endpoint, std::string_view prefix)
{
    if (endpoint.rfind (prefix, 0) != 0) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "Invalid STREAM bind endpoint scheme");
    }
    const auto host_start = prefix.size ();
    std::size_t separator = endpoint.rfind (':');
    std::size_t host_end = separator;
    if (endpoint.size () > host_start && endpoint[host_start] == '[') {
        const auto closing = endpoint.find (']', host_start + 1);
        if (closing == std::string::npos || closing + 1 >= endpoint.size ()
            || endpoint[closing + 1] != ':') {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "STREAM bind endpoint requires a host and port");
        }
        separator = closing + 1;
        host_end = closing;
    }
    if (separator == std::string::npos || separator <= host_start
        || separator + 1 >= endpoint.size () || host_end <= host_start) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM bind endpoint requires a host and port");
    }
    const auto bracketed = endpoint[host_start] == '[';
    return {endpoint.substr (host_start + (bracketed ? 1 : 0),
                             host_end - host_start - (bracketed ? 1 : 0)),
            endpoint.substr (separator + 1)};
}

parsed_tcp_endpoint_t parse_websocket_endpoint (const std::string &endpoint)
{
    const std::string_view prefix = stream_uses_wss (endpoint) ? "wss://" : "ws://";
    if (!endpoint.starts_with (prefix)) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM WebSocket host requires ws://host:port endpoint");
    }
    const auto path = endpoint.find ('/', prefix.size ());
    return parse_host_port (endpoint.substr (0, path), prefix);
}

// The bind endpoint was validated with its scheme (tcp://, ws:// or tls://). Listener status
// keeps that scheme with the acceptor's actual address and port.
std::string stream_endpoint_scheme (const std::string &endpoint)
{
    return endpoint.substr (0, endpoint.find ("://") + 3);
}

parsed_tcp_endpoint_t parse_stream_endpoint (const std::string &endpoint)
{
    if (stream_uses_websocket (endpoint))
        return parse_websocket_endpoint (endpoint);
    if (stream_uses_udp (endpoint))
        return parse_host_port (endpoint, "udp://");
    if (stream_uses_tls (endpoint))
        return parse_host_port (endpoint, "tls://");
    return parse_host_port (endpoint, "tcp://");
}

void validate_stream_listener_identity (const stream_snapshot_t &stream,
                                        const std::optional<std::string> &advertise_host)
{
    const auto udp = stream_uses_udp (stream.bind_endpoint);
    if (udp) {
        (void) parse_stream_endpoint (stream.bind_endpoint);
        if (!stream.authentication.connect_token_verification.enabled)
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "STREAM UDP requires connect token verification");
        if (!stream_uses_tls (stream.fallback_endpoint))
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "STREAM UDP requires a TLS or WSS fallback endpoint");
    }
    else if (!stream.fallback_endpoint.empty ())
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM fallback requires a UDP bind");

    const auto &bind_endpoint = udp ? stream.fallback_endpoint : stream.bind_endpoint;
    const auto endpoint = parse_stream_endpoint (bind_endpoint);
    if (!stream_uses_tls (bind_endpoint)
        && (!stream.tls_certificate_file.empty () || !stream.tls_private_key_file.empty ())) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM TLS configuration requires a TLS or WSS endpoint");
    }
    try {
        (void) transport::advertised_host (endpoint.host, advertise_host, "STREAM");
    }
    catch (const std::invalid_argument &error) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     std::string (error.what ()) + ": " + stream.name);
    }
}

std::string stream_listener_advertised_endpoint (std::string bound_endpoint,
                                                 const std::optional<std::string> &advertise_host)
{
    std::string scheme = "tcp://";
    if (const auto separator = bound_endpoint.find ("://"); separator != std::string::npos) {
        scheme = bound_endpoint.substr (0, separator + 3);
        bound_endpoint.erase (0, separator + 3);
    }
    const auto port_separator = bound_endpoint.rfind (':');
    if (port_separator == std::string::npos || port_separator + 1 >= bound_endpoint.size ())
        return {};
    const auto port = bound_endpoint.substr (port_separator + 1);
    if (port == "0")
        return {};
    auto bound_host = bound_endpoint.substr (0, port_separator);
    if (bound_host.size () >= 2 && bound_host.front () == '[' && bound_host.back () == ']')
        bound_host = bound_host.substr (1, bound_host.size () - 2);
    const auto host = transport::advertised_host (bound_host, advertise_host, "STREAM");
    const auto formatted_host = transport::bracket_ipv6_host (host);
    return transport::normalize_endpoint (scheme + formatted_host + ":" + port);
}

} // namespace

stream_host_service_t::listener_t::listener_t (
  detail::stream_runtime_t runtime,
  std::shared_ptr<const stream_snapshot_t> stream,
  bool fallback,
  std::shared_ptr<detail::connect_token_verification_t> connect_token_verification,
  std::optional<std::string> advertise_host,
  detail::stream_session_factory_t session_factory,
  service_provider_t &services,
  detail::delay_owner_t *delay_owner,
  stream_host_service_t &host,
  std::shared_ptr<std::atomic_bool> drain_flag,
  std::stop_token shutdown_cancellation,
  std::shared_ptr<framework::detail::monitoring_runtime_state_t> monitoring,
  std::shared_ptr<runtime_failure_collector_t> runtime_failures,
  std::shared_ptr<detail::mesh_node_runtime_t> mesh_node,
  std::shared_ptr<zlink::context_t> core_context,
  std::shared_ptr<application_job_queue_t> application_jobs,
  stream_host_ingress_t &ingress,
  std::chrono::milliseconds session_replacement_callback_timeout,
  asio::io_context &liveness_io) :
    _runtime (std::move (runtime)),
    _registration (std::move (stream)),
    _stream (*_registration),
    _endpoint (fallback ? _stream.fallback_endpoint : _stream.bind_endpoint),
    _connect_token_verification (std::move (connect_token_verification)),
    _metric_transport (stream_uses_udp (_endpoint)             ? "udp"
                       : stream_uses_wss (_endpoint)           ? "wss"
                       : stream_uses_websocket (_endpoint)     ? "ws"
                       : stream_uses_tls (_endpoint)           ? "tls"
                                                             : "tcp"),
    _advertise_host (std::move (advertise_host)),
    _session_factory (std::move (session_factory)),
    _services (&services),
    _delay_owner (delay_owner),
    _host (host),
    _stop (&host._transport_stop),
    _drain_flag (std::move (drain_flag)),
    _shutdown_cancellation (std::move (shutdown_cancellation)),
    _monitoring (std::move (monitoring)),
    _runtime_failures (std::move (runtime_failures)),
    _mesh_node (std::move (mesh_node)),
    _core_context (std::move (core_context)),
    _application_jobs (std::move (application_jobs)),
    _ingress (ingress),
    _session_replacement_callback_timeout (session_replacement_callback_timeout),
    _liveness_io (liveness_io),
    _acceptor (_io),
    _accept_retry_timer (_io)
{
    if (_monitoring && _monitoring->metric_meter) {
        auto &meter = *_monitoring->metric_meter;
        _opened_metric =
          meter.CreateDoubleCounter ("zlink.stream.connections.opened", "", "{connection}");
        _active_metric =
          meter.CreateDoubleUpDownCounter ("zlink.stream.connections.active", "", "{connection}");
        _closed_metric =
          meter.CreateDoubleCounter ("zlink.stream.connections.closed", "", "{connection}");
        if (stream_uses_udp (_endpoint))
            _unreliable_drop_metric =
              meter.CreateDoubleCounter ("zlink.stream.unreliable.dropped", "", "{packet}");
        if (_active_metric)
            _active_metric->Add (0, {{"transport", _metric_transport}});
    }
}

void stream_host_service_t::listener_t::record_unreliable_drop (const char *reason)
{
    if (_unreliable_drop_metric)
        _unreliable_drop_metric->Add (1, {{"reason", reason}});
}

bool stream_host_service_t::listener_t::start_ingress ()
{
    // Serialize the initial transport ingress launch with the admission seal.
    const bool started = _host.with_listeners ([&] (const listeners_t &) {
        if (_host._admission.load (std::memory_order_relaxed) != admission_t::accepting)
            return false;
        if (!_core_socket)
            start_boost_accept ();
        return true;
    });
    if (!started)
        _bound_endpoint.clear ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (started)
        probe_stream_startup (stream_startup_event_t::accept_started);
#endif
    return started;
}

void stream_host_service_t::listener_t::run ()
{
    _receive_scheduler.start ();
    if (stream_uses_udp (_endpoint)
        || (!stream_uses_tls (_endpoint) && !stream_uses_websocket (_endpoint))) {
        run_core_stream ();
        return;
    }
    if (stream_uses_tls (_endpoint)) {
        configure_tls_context ();
    }
    auto endpoint = parse_stream_endpoint (_endpoint);
    tcp::resolver resolver (_io);
    boost::system::error_code error;
    const auto wildcard = endpoint.host == "*";
    const auto resolve_host = wildcard ? std::string () : endpoint.host;
    const auto resolve_flags = wildcard ? tcp::resolver::flags::passive : tcp::resolver::flags ();
    // Port `*` selects a free port as on the Core STREAM path; resolvers take only `0` for it.
    const auto resolve_port = endpoint.port == "*" ? std::string ("0") : endpoint.port;
    const auto endpoints = resolver.resolve (resolve_host, resolve_port, resolve_flags, error);
    if (error || endpoints.begin () == endpoints.end ()) {
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "STREAM endpoint address resolution failed: "
                                       + (error ? error.message () : "no addresses"));
    }
    for (const auto &candidate : endpoints) {
        _acceptor.open (candidate.endpoint ().protocol (), error);
        if (!error) {
            apply_listener_address_reuse (_acceptor, error);
        }
        if (!error) {
            _acceptor.bind (candidate.endpoint (), error);
        }
        if (!error) {
            _acceptor.listen (asio::socket_base::max_listen_connections, error);
        }
        if (!error) {
            break;
        }
        boost::system::error_code ignored;
        _acceptor.close (ignored);
    }
    if (error) {
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "STREAM endpoint bind/listen failed: " + error.message ());
    }
    if (const auto endpoint = socket_endpoint_text (_acceptor.local_endpoint ()))
        _bound_endpoint = stream_endpoint_scheme (_endpoint) + *endpoint;
    if (!start_ingress ()) {
        boost::system::error_code ignored;
        _acceptor.close (ignored);
    }
    mark_started ();
    _io.run ();
}

void stream_host_service_t::listener_t::run_guarded () noexcept
{
    try {
        run ();
    }
    catch (const std::exception &error) {
        mark_start_failed (error.what ());
        _runtime_failures->report (std::current_exception ());
    }
    catch (...) {
        mark_start_failed ("STREAM listener failed with an unknown exception: " + _stream.name);
        _runtime_failures->report (std::current_exception ());
    }
}

void stream_host_service_t::listener_t::wait_started ()
{
    std::unique_lock<std::mutex> lock (_ready_mutex);
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (30);
    if (!_ready_cv.wait_until (lock, deadline, [&] { return _started || _start_failed; })) {
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "STREAM listener did not become ready: " + _stream.name);
    }
    if (_start_failed) {
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     _start_error.empty ()
                                       ? "STREAM listener failed to start: " + _stream.name
                                       : _start_error);
    }
}

std::string stream_host_service_t::listener_t::listener_endpoint () const
{
    std::lock_guard lock (_ready_mutex);
    if (stream_uses_udp (_endpoint))
        return _bound_endpoint;
    return stream_listener_advertised_endpoint (_bound_endpoint, _advertise_host);
}

const std::string &stream_host_service_t::listener_t::name () const noexcept
{
    return _stream.name;
}

void stream_host_service_t::listener_t::request_stop () noexcept
{
    _core_wake_timer.signal ();
    _receive_scheduler.request_stop ();
    asio::post (_io, [this] {
        boost::system::error_code ignored;
        _acceptor.close (ignored);
        try {
            _accept_retry_timer.cancel ();
        }
        catch (const boost::system::system_error &) {
        }
    });
}

void stream_host_service_t::listener_t::stop_connections () noexcept
{
    trace_stream_host ("stop-connections-begin", _stream);
    std::vector<std::function<void ()>> cancellers;
    {
        const std::lock_guard<std::mutex> lock (_sockets_mutex);
        cancellers.reserve (_sockets.size ());
        for (const auto &entry : _sockets) {
            cancellers.push_back (entry.second);
        }
    }
    for (auto &cancel : cancellers) {
        cancel ();
    }
    _receive_scheduler.stop ();
    std::vector<std::thread> workers;
    {
        const std::lock_guard<std::mutex> lock (_workers_mutex);
        workers.swap (_workers);
    }
    trace_stream_host ("stop-connections-join-workers", _stream);
    for (auto &worker : workers) {
        if (worker.joinable ())
            worker.join ();
    }
    trace_stream_host ("stop-connections-end", _stream);
}

void stream_host_service_t::listener_t::mark_started ()
{
    {
        const std::lock_guard<std::mutex> lock (_ready_mutex);
        _started = true;
    }
    _ready_cv.notify_all ();
}

void stream_host_service_t::listener_t::mark_start_failed (std::string message)
{
    {
        const std::lock_guard<std::mutex> lock (_ready_mutex);
        // Readiness completes startup; later worker errors belong to the runtime collector.
        if (_started)
            return;
        _start_failed = true;
        _start_error = std::move (message);
    }
    _ready_cv.notify_all ();
}

std::string
stream_host_service_test_access_t::fallback_endpoint (stream_host_service_t &service)
{
    return service.listener_snapshot ().at (1)->listener_endpoint ();
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
std::size_t stream_host_service_test_access_t::active_session_count (stream_host_service_t &service)
{
    return service.listener_snapshot ().at (0)->active_session_count ();
}

std::function<void ()>
stream_host_service_test_access_t::observe_shutdown (stream_host_service_t &service,
                                                     stream_host_shutdown_test_hooks_t hooks)
{
    auto listener = service.listener_snapshot ().at (0);
    listener->_active_streams_lane
      .run ([listener, hooks = std::move (hooks)] () mutable {
          listener->_shutdown_test_hooks = std::move (hooks);
      })
      .get ();
    return [listener] {
        listener->force_close_sessions (stream_close_reason_t::server_drain, "shutdown race test");
    };
}
#endif

stream_host_service_t::stream_host_service_t (
  std::shared_ptr<runtime_failure_collector_t> failures,
  detail::stream_runtime_t runtime,
  std::vector<stream_snapshot_t> streams,
  std::map<std::string, detail::stream_session_factory_t> session_factories,
  std::chrono::milliseconds session_replacement_callback_timeout,
  std::shared_ptr<detail::mesh_node_runtime_t> mesh_node,
  std::map<std::string, std::optional<std::string>> advertise_hosts,
  std::shared_ptr<listener_status_registry_t> listener_statuses,
  std::shared_ptr<application_job_queue_t> application_jobs,
  std::shared_ptr<host_capacity_runtime_t> host_capacity,
  std::shared_ptr<zlink::context_t> core_context) :
    hosted_service_lifecycle_t (std::move (failures)),
    _runtime (std::move (runtime)),
    _streams (std::make_shared<const std::vector<stream_snapshot_t>> (std::move (streams))),
    _session_factories (std::move (session_factories)),
    _session_replacement_callback_timeout (session_replacement_callback_timeout),
    _advertise_hosts (std::move (advertise_hosts)),
    _listener_statuses (std::move (listener_statuses)),
    _mesh_node (std::move (mesh_node)),
    _core_context (core_context || _mesh_node ? std::move (core_context)
                                              : std::make_shared<zlink::context_t> ()),
    _application_jobs (
      application_jobs
        ? std::move (application_jobs)
        : std::make_shared<application_job_queue_t> (application_job_queue_configuration_t{
            application_job_queue_profile_t::balanced,
            static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ()), 1,
            static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ())})),
    _ingress (std::make_shared<stream_host_ingress_t> (*_streams))
{
    if (host_capacity) {
        host_capacity->bind_authentication_admission_reset ([ingress = std::weak_ptr (_ingress)] {
            if (auto owner = ingress.lock ())
                owner->reset_metrics ();
        });
    }
}

stream_host_service_t::~stream_host_service_t ()
{
    stop ();
}

void stream_host_service_t::bind_admission_queue (
  std::shared_ptr<admission_queue::queue_node_t> queue)
{
    _ingress->bind_queue (std::move (queue));
}

task_t<void>
stream_host_service_t::report_admission (std::weak_ptr<stream_host_ingress_t> weak_ingress,
                                         std::shared_ptr<std::atomic_bool> stop,
                                         detail::delay_owner_t &delays,
                                         std::stop_token cancellation,
                                         std::vector<std::weak_ptr<listener_t>> listeners)
{
    using clock = std::chrono::steady_clock;
    constexpr auto period = std::chrono::seconds (1);
    auto next = clock::now ();
    while (!stop->load (std::memory_order_acquire)) {
        const auto ingress = weak_ingress.lock ();
        if (!ingress)
            break;
        try {
            auto deliveries =
              co_await ingress->queue ()->report (ingress->limit (), ingress->in_flight ());
            if (!deliveries.empty ()) {
                auto batch = std::make_shared<const std::vector<admission_queue::delivery_t>> (
                  std::move (deliveries));
                for (const auto &weak_listener : listeners) {
                    if (const auto listener = weak_listener.lock ())
                        listener->push_admission (batch);
                }
            }
        }
        catch (const std::exception &) {
            for (const auto &weak_listener : listeners) {
                if (const auto listener = weak_listener.lock ()) {
                    listener->report_admission_error (std::current_exception ());
                    break;
                }
            }
        }
        const auto now = clock::now ();
        next += period;
        if (next <= now)
            next = now + period;
        co_await delays.start (std::chrono::ceil<std::chrono::milliseconds> (next - now),
                               cancellation);
    }
    co_return;
}

task_t<void> stream_host_service_t::start (service_provider_t &services)
{
    try {
        with_listeners ([this] (listeners_t &) {
            set_admission_locked (admission_t::accepting);
            if (_admission.load (std::memory_order_relaxed) == admission_t::accepting)
                _transport_stop.store (false, std::memory_order_release);
            _admission_report_stop->store (_transport_stop.load (std::memory_order_relaxed),
                                           std::memory_order_release);
        });
        if (_monitoring)
            _ingress->connect_metrics (_monitoring->metric_provider);
        std::vector<std::shared_ptr<detail::connect_token_verification_t>> connect_token_verifications;
        for (const auto &stream : *_streams) {
            auto factory = _session_factories.find (stream.packet_session_name);
            if (factory == _session_factories.end ()) {
                continue;
            }
            const auto advertise = _advertise_hosts.find (stream.name);
            const auto advertise_host = advertise == _advertise_hosts.end ()
                                          ? std::optional<std::string>{}
                                          : advertise->second;
            validate_stream_listener_identity (stream, advertise_host);
            auto verification = detail::connect_token_verification_t::start (
              stream, _runtime.dispatch_options_ref (), _monitoring, connect_token_verifications);
            if (verification)
                connect_token_verifications.push_back (verification);
            const auto registration = std::shared_ptr<const stream_snapshot_t> (_streams, &stream);
            const auto start_listener = [&] (bool fallback) {
                auto listener = std::make_shared<listener_t> (
                  _runtime, registration, fallback, verification, advertise_host,
                  factory->second, services, _delay_owner,
                  *this, _drain_flag, _shutdown_cancellation, _monitoring, _runtime_failures,
                  _mesh_node, _core_context, _application_jobs, *_ingress,
                  _session_replacement_callback_timeout, _liveness_io);
                with_listeners ([&] (listeners_t &listeners) { listeners.push_back (listener); });
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
                probe_stream_startup (stream_startup_event_t::before_bind);
#endif
                _threads.emplace_back ([listener] { listener->run_guarded (); });
                listener->wait_started ();
                return listener;
            };
            auto listener = start_listener (false);
            if (!stream.fallback_endpoint.empty ())
                start_listener (true);
            if (_listener_statuses)
                _listener_statuses->update (listener_kind_t::stream, stream.name,
                                            listener->listener_endpoint ());
        }
        const bool start_liveness = with_listeners ([&] (const listeners_t &listeners) {
            if (listeners.empty () || _transport_stop.load (std::memory_order_relaxed))
                return false;
            _liveness_io.restart ();
            return true;
        });
        if (start_liveness) {
            _liveness_thread = std::thread ([this] {
                const auto keep_alive = asio::make_work_guard (_liveness_io);
                try {
                    _liveness_io.run ();
                }
                catch (...) {
                    detail::dispatch_error_reporter_t (_runtime.dispatch_options_ref ())
                      .report_lazy ([] {
                          message_dispatch_error_event_t error{};
                          error.surface = dispatch_error_surface_t::stream_session;
                          error.message_kind = dispatch_message_kind_t::control;
                          error.reason = dispatch_error_reason_t::handler_exception;
                          error.action = dispatch_error_action_t::drop;
                          error.exception = std::current_exception ();
                          return error;
                      });
                    _runtime_failures->report (std::current_exception ());
                    request_stop ();
                }
            });
            if (_ingress->queue () && _delay_owner) {
                const auto owned = listener_snapshot ();
                std::vector<std::weak_ptr<listener_t>> listeners (owned.begin (), owned.end ());
                auto reporter = report_admission (_ingress, _admission_report_stop, *_delay_owner,
                                                  _shutdown_cancellation, std::move (listeners));
                (void) reporter;
            }
        }
    }
    catch (...) {
        stop_listeners (admission_t::inactive);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        probe_stream_startup (stream_startup_event_t::rollback_complete);
#endif
        throw;
    }
    return task_t<void> (result_t<void>::success ());
}

void stream_host_service_t::set_admission_locked (admission_t next) noexcept
{
    if (_admission.load (std::memory_order_relaxed) != admission_t::sealed)
        _admission.store (next, std::memory_order_release);
}

stream_host_service_t::listeners_t stream_host_service_t::listener_snapshot ()
{
    return with_listeners ([] (const listeners_t &listeners) { return listeners; });
}

void stream_host_service_t::seal_application_dispatch () noexcept
{
    with_listeners ([this] (const listeners_t &) { set_admission_locked (admission_t::sealed); });
}

void stream_host_service_t::notify_sessions_closing (stream_close_reason_t reason,
                                                     std::string_view diagnostic) noexcept
{
    for (const auto &listener : listener_snapshot ()) {
        if (listener) {
            try {
                listener->notify_sessions_closing (reason, diagnostic);
            }
            catch (...) {
                _runtime_failures->report (std::current_exception ());
            }
        }
    }
}

void stream_host_service_t::force_close_sessions (stream_close_reason_t reason,
                                                  std::string_view diagnostic) noexcept
{
    for (const auto &listener : listener_snapshot ()) {
        if (listener) {
            try {
                listener->force_close_sessions (reason, diagnostic);
            }
            catch (...) {
                _runtime_failures->report (std::current_exception ());
            }
        }
    }
}

bool stream_host_service_t::drain_sessions_until (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    const auto listeners = listener_snapshot ();
    for (const auto &listener : listeners) {
        if (!listener)
            continue;
        try {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            probe_stream_startup (stream_startup_event_t::before_drain_listener, listener);
#endif
            listener->begin_drain_sessions ();
        }
        catch (...) {
            _runtime_failures->report (std::current_exception ());
            return false;
        }
    }
    while (std::chrono::steady_clock::now () < deadline) {
        bool drained = true;
        for (const auto &listener : listeners) {
            if (listener && listener->active_session_count () != 0) {
                drained = false;
                break;
            }
        }
        if (drained)
            return true;
        zlink::framework::runtime::wait_poll_interval (std::chrono::milliseconds (10));
    }
    return std::all_of (listeners.begin (), listeners.end (), [] (const auto &listener) {
        return !listener || listener->active_session_count () == 0;
    });
}

stream_host_service_t::listeners_t stream_host_service_t::request_listener_stop (admission_t next)
{
    auto listeners = with_listeners ([&] (const listeners_t &owned) {
        set_admission_locked (next);
        _transport_stop.store (true, std::memory_order_release);
        _admission_report_stop->store (true, std::memory_order_release);
        return owned;
    });
    _liveness_io.stop ();
    if (_application_jobs)
        _application_jobs->stop ();
    for (const auto &listener : listeners)
        listener->request_stop ();
    return listeners;
}

void stream_host_service_t::request_stop () noexcept
{
    (void) request_listener_stop (admission_t::sealed);
}

void stream_host_service_t::stop () noexcept
{
    stop_listeners (admission_t::sealed);
}

void stream_host_service_t::stop_listeners (admission_t next) noexcept
{
    auto listeners = request_listener_stop (next);
    if (_liveness_thread.joinable ())
        _runtime_failures->capture ([&] { _liveness_thread.join (); });
    for (const auto &listener : listeners)
        _runtime_failures->capture ([&] { listener->stop_connections (); });
    for (auto &thread : _threads)
        if (thread.joinable ())
            _runtime_failures->capture ([&] { thread.join (); });
    std::erase_if (_threads, [] (auto &thread) { return !thread.joinable (); });
    std::erase_if (listeners, [&] (const auto &listener) {
        const bool connections_closed =
          _runtime_failures->capture ([&] { listener->stop_connections (); });
        const bool resources_closed =
          _runtime_failures->capture ([&] { listener->close_core_resources (); });
        if (_listener_statuses)
            _runtime_failures->capture (
              [&] { _listener_statuses->remove (listener_kind_t::stream, listener->name ()); });
        return connections_closed && resources_closed;
    });
    with_listeners ([&] (listeners_t &owned) { owned.swap (listeners); });
}

} // namespace zlink::framework::runtime
