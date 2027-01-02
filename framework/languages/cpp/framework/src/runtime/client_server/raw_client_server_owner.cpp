/* SPDX-License-Identifier: Elastic-2.0 */

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include "runtime/fanout/publish_test_probe.hpp"
#endif
#include "runtime/protocol/record_envelope.hpp"
#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/client_server/client_server_failure_mapper.hpp"
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/dispatch/application_job_receive_flow.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/channel_socket_options.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/shutdown_linger.hpp"
#include "runtime/transport/endpoint_notation.hpp"
#include "runtime/transport/listener_identity.hpp"

#include <zlink/Contracts/Core/byte_count.hpp>
#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/results.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>

#include <algorithm>
#include <cstdlib>
#include <limits>
#include <random>
#include <stdexcept>
#include <string_view>
#include <tuple>
#include <utility>

namespace zlink::framework::runtime::client_server
{
namespace
{

using protocol::record_kind_t;

bool client_server_trace_enabled () noexcept
{
    static const bool enabled = [] {
        const char *value = std::getenv ("ZLINK_CPP_CLIENT_SERVER_TRACE");
        return value != nullptr && std::string_view (value) != "0"
               && std::string_view (value) != "";
    }();
    return enabled;
}

void trace_client_server (std::string_view stage, std::string details = {})
{
    if (!client_server_trace_enabled ())
        return;
    detail::format_diagnostic_stderr ([&] (std::ostream &line) {
        line << "zlink-cpp-client-server-trace stage=" << stage;
        if (!details.empty ())
            line << ' ' << details;
    });
}

template <typename DetailBuilder>
void trace_client_server_lazy (std::string_view stage, DetailBuilder &&builder)
{
    if (!client_server_trace_enabled ())
        return;
    trace_client_server (stage, std::forward<DetailBuilder> (builder) ());
}

std::string routing_id_label (const std::vector<std::uint8_t> &routing_id)
{
    return zlink::routing_id_t::from (routing_id).to_string ();
}

template <typename Parts> std::size_t raw_message_bytes (const Parts &parts) noexcept
{
    std::size_t result = 0;
    for (const auto &part : parts)
        result += part.size ();
    return result;
}

// A request that ends before Core admission is a failure, not a completion
// record: request_task_t then ends `admitted` and the reply with this cause.
result_t<client_server_request_completion_t>
request_failed_before_admission (foundation::operation_terminal_t terminal)
{
    return detail::result_access_t::failure<client_server_request_completion_t> (
      client_server_operation_exception (terminal, "ClientServer request"));
}

template <class Port, class Socket>
void close_client_server_resources (Port &port,
                                    zlink::poller_t *&monitor_poller,
                                    std::unique_ptr<zlink::socket_monitor_t> &monitor,
                                    Socket &socket)
{
    runtime_failure_collector_t failures;
    failures.capture ([&] { runtime_failure_collector_t::close_resources (port); });
    // The monitor leaves the transport poller before it closes.
    if (monitor_poller) {
        failures.capture ([&] {
            (void) monitor_poller->remove (*monitor);
            monitor_poller = nullptr;
        });
    }
    if (!monitor_poller)
        failures.capture ([&] { runtime_failure_collector_t::close_resources (monitor); });
    if (!port && !monitor)
        failures.capture ([&] { runtime_failure_collector_t::close_resources (socket); });
    failures.rethrow_if_failed ();
}

} // namespace

std::uint64_t make_lifecycle_generation ()
{
    static std::atomic_uint64_t counter{1};
    const auto random = (static_cast<std::uint64_t> (std::random_device{}()) << 32u)
                        ^ static_cast<std::uint64_t> (std::random_device{}());
    const auto time =
      static_cast<std::uint64_t> (std::chrono::steady_clock::now ().time_since_epoch ().count ());
    auto value = (random ^ time ^ counter.fetch_add (1))
                 & static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ());
    return value == 0 ? 1 : value;
}

raw_client_server_server_t::raw_client_server_server_t (
  raw_client_server_server_options_t options,
  std::shared_ptr<zlink::context_t> context,
  runtime::offload_executor_t *infrastructure_executor) :
    _options (std::move (options)),
    _lane ([infrastructure_executor] () -> runtime::state_lane_t {
        if (infrastructure_executor)
            return runtime::state_lane_t (*infrastructure_executor);
        return runtime::state_lane_t ();
    }()),
    _context (context ? std::move (context) : std::make_shared<zlink::context_t> ()),
    _replies (reply_hooks ()),
    _mailbox (_options.descriptor.channel_name),
    _fenced (_options.initial_fenced)
{
    if (!_options.runtime_failures)
        throw std::invalid_argument ("A host runtime failure collector is required");
    if (_options.descriptor.channel_name.empty ()) {
        throw std::invalid_argument ("ClientServer server channel is required");
    }
}

raw_client_server_server_t::~raw_client_server_server_t () noexcept
{
    if (!_options.runtime_failures->capture ([&] { close (); })) {
        _options.runtime_failures->retain (
          [context = std::move (_context), socket_mutex = std::move (_socket_mutex),
           socket = std::move (_router), poller = _monitor_poller, monitor = std::move (_monitor),
           port = std::move (_port)] () mutable {
              // Keep the native context and the port's borrowed mutex alive.
              (void) context;
              (void) socket_mutex;
              close_client_server_resources (port, poller, monitor, socket);
          });
    }
}

void raw_client_server_server_t::start (const channel_capability_snapshot_t *manual_options)
{
    _lane.run_sync_result ([this, manual_options] {
        if (_closed)
            throw std::logic_error ("ClientServer server cannot restart after close");
        if (_port)
            return;

        _router = std::make_unique<zlink::router_socket_t> (*_context);
        detail::apply_client_server_tcp_liveness_options (*_router);
        if (manual_options) {
            detail::apply_weighted_channel_socket_options (*_router, *manual_options);
            if (!manual_options->peer_weight) {
                const std::uint32_t initial_weight =
                  _fenced.load (std::memory_order_acquire) ? 0u : _options.descriptor.weight;
                _router->options ().peer_weight (zlink::peer_weight_t::value (initial_weight));
            }
        } else {
            _router->options ().handover (true);
            _router->options ().mandatory (true);
            _router->options ().linger (std::chrono::milliseconds (0));
            const std::int64_t effective_max_bytes =
              _options.max_message_bytes.has_value ()
                ? *_options.max_message_bytes
                : static_cast<std::int64_t> (_options.descriptor.effective_max_message_bytes);
            if (effective_max_bytes > 0) {
                _router->options ().max_message_size (
                  zlink::byte_size_t::bytes (effective_max_bytes));
            }
            const std::uint32_t initial_weight =
              _fenced.load (std::memory_order_acquire) ? 0u : _options.descriptor.weight;
            _router->options ().peer_weight (zlink::peer_weight_t::value (initial_weight));
            trace_client_server_lazy ("server-socket-options", [&] {
                return "endpoint=" + _options.descriptor.advertised_endpoint + " max_message_bytes="
                       + std::to_string (_router->options ().max_message_size ().bytes ())
                       + " peer_weight=" + std::to_string (initial_weight);
            });
        }
        // 03-client-server-channel.ko.md §5.4: a reply without room waits in _replies.
        _router->options ().send_timeout (std::chrono::milliseconds::zero ());
        if (!_options.descriptor.server_routing_id.empty ())
            _router->set_routing_id (
              zlink::routing_id_t::from (_options.descriptor.server_routing_id));
        else if (!manual_options)
            throw std::invalid_argument ("ClientServer server routing id is required");
        if (_options.application_jobs) {
            _receive_flow_registration = _options.application_jobs->register_receive_flow_socket (
              [socket = _router.get ()] (application_job_queue_pressure_state_t state) {
                  return apply_application_job_receive_flow_state (*socket, state);
              });
        }
        auto events = zlink::monitor_event::connection_ready | zlink::monitor_event::disconnected;
        if (manual_options) {
            events = events | zlink::monitor_event::connected | zlink::monitor_event::accepted
                     | zlink::monitor_event::closed
                     | zlink::monitor_event::handshake_failed_no_detail
                     | zlink::monitor_event::handshake_failed_protocol
                     | zlink::monitor_event::handshake_failed_auth;
        }
        _monitor = std::make_unique<zlink::socket_monitor_t> (_router->monitor_open (events));
        _router->bind (_options.descriptor.advertised_endpoint);
        if (manual_options) {
            auto rid = zlink::routing_id_t::from ("server");
            _router->get_routing_id (rid);
            _options.descriptor.server_routing_id = rid.to_bytes ();
        }
        const auto last_ep = _router->options ().last_endpoint ();
        _bound_endpoint = transport::normalize_endpoint (last_ep);
        _options.descriptor.advertised_endpoint =
          transport::advertised_tcp_endpoint (last_ep, _options.advertise_host, "ClientServer");
        if (_options.descriptor.descriptor_revision == std::numeric_limits<std::uint64_t>::max ())
            throw std::overflow_error ("ClientServer descriptor revision is exhausted");
        ++_options.descriptor.descriptor_revision;
        _options.descriptor.state = mesh::service_node_state_t::serving;
        _draining.store (false, std::memory_order_release);
        if (_options.transport_poller) {
            _options.transport_poller->add (*_monitor, zlink::poll_event_flag_t::pollin,
                                            _options.transport_monitor_slot);
            _monitor_poller = _options.transport_poller;
        }
        _port = std::make_shared<detail::backend::raw_route_port_t> (
          *_router, _socket_mutex, zlink::poll_event_flag_t::pollin, _options.transport_poller,
          _options.transport_poller_slot);
    });
}

std::optional<zlink::poll_event_flag_t>
raw_client_server_server_t::poll (std::chrono::milliseconds timeout,
                                  bool accept_application_receive)
{
    return _port->poll (timeout, accept_application_receive);
}

bool raw_client_server_server_t::receive_pollin_differs (bool enabled)
{
    return _port && _port->pollin_differs (enabled);
}

void raw_client_server_server_t::set_receive_pollin_enabled (bool enabled)
{
    if (_port)
        _port->set_pollin_enabled (enabled);
}

void raw_client_server_server_t::signal_activity () noexcept
{
    if (_port)
        _port->signal_activity ();
}

void raw_client_server_server_t::close (
  std::optional<std::chrono::steady_clock::time_point> deadline)
{
    finish_replies ();
    auto resources = _lane
                       .run_checked ([this, deadline] {
                           _receive_flow_registration.close ();
                           _mailbox.close ();
                           if (_router && _router->valid ()) {
                               try {
                                   std::lock_guard lock (*_socket_mutex);
                                   if (_router && _router->valid ())
                                       apply_shutdown_linger (*_router, deadline);
                               }
                               catch (...) {
                               }
                           }
                           // _port stays published: off-lane readers (reply, receive) read it, and
                           // the port itself rejects work once closed.
                           return std::tuple{_port, std::exchange (_monitor_poller, nullptr),
                                             std::move (_monitor), std::move (_router)};
                       })
                       .get ();
    std::exception_ptr failure;
    try {
        std::apply (close_client_server_resources<decltype (_port), decltype (_router)>, resources);
    }
    catch (const std::exception &) {
        failure = std::current_exception ();
    }
    _lane
      .run_checked ([this, &resources, &failure] {
          std::tie (std::ignore, _monitor_poller, _monitor, _router) = std::move (resources);
          _closed = !failure;
      })
      .get ();
    if (failure)
        std::rethrow_exception (failure);
}

std::string raw_client_server_server_t::endpoint () const
{
    return _lane.run_checked ([this] { return _options.descriptor.advertised_endpoint; }).get ();
}

std::string raw_client_server_server_t::bound_endpoint () const
{
    return _lane.run_checked ([this] { return _bound_endpoint; }).get ();
}

protocol::client_server_server_admission_t raw_client_server_server_t::descriptor () const
{
    return _lane.run_checked ([this] { return _options.descriptor; }).get ();
}

void raw_client_server_server_t::apply_effective_router_weight_owned ()
{
    if (!_router || !_router->valid ())
        return;
    const std::uint32_t effective_weight =
      (_fenced.load (std::memory_order_acquire)
       || _options.descriptor.state != mesh::service_node_state_t::serving)
        ? 0u
        : _options.descriptor.weight;
    std::lock_guard lock (*_socket_mutex);
    if (_router && _router->valid ())
        _router->options ().peer_weight (zlink::peer_weight_t::value (effective_weight));
}

protocol::client_server_server_admission_t raw_client_server_server_t::revise_descriptor_owned (
  std::optional<mesh::service_node_state_t> state, std::optional<std::uint32_t> weight)
{
    auto &descriptor = _options.descriptor;
    const auto next_state = state.value_or (descriptor.state);
    const auto next_weight = weight.value_or (descriptor.weight);
    if (next_state != descriptor.state || next_weight != descriptor.weight) {
        if (descriptor.descriptor_revision == std::numeric_limits<std::uint64_t>::max ())
            throw std::overflow_error ("ClientServer descriptor revision is exhausted");
        ++descriptor.descriptor_revision;
        descriptor.state = next_state;
        descriptor.weight = next_weight;
        _draining.store (descriptor.state == mesh::service_node_state_t::draining,
                         std::memory_order_release);
        apply_effective_router_weight_owned ();
        if (_options.publish_descriptor)
            _options.publish_descriptor (descriptor);
    }
    return descriptor;
}

void raw_client_server_server_t::set_descriptor_weight (std::uint32_t weight)
{
    _lane.run_sync_result (
      [this, weight] { (void) revise_descriptor_owned (std::nullopt, weight); });
}

void raw_client_server_server_t::publish_draining ()
{
    _lane.run_sync_result ([this] {
        (void) revise_descriptor_owned (mesh::service_node_state_t::draining, std::nullopt);
    });
}

void raw_client_server_server_t::set_fenced (bool fenced)
{
    set_fenced_task (fenced).result ().value ();
}

task_t<void> raw_client_server_server_t::set_fenced_task (bool fenced)
{
    return _lane.run_task ([this, fenced] {
        const bool previous = _fenced.exchange (fenced, std::memory_order_acq_rel);
        if (previous != fenced)
            apply_effective_router_weight_owned ();
    });
}

task_t<protocol::client_server_server_admission_t>
raw_client_server_server_t::revise_descriptor_task (mesh::service_node_state_t state,
                                                    std::uint32_t weight)
{
    return _lane.run_task (
      [this, state, weight] { return revise_descriptor_owned (state, weight); });
}

mesh::service_mailbox_t &raw_client_server_server_t::mailbox () noexcept
{
    return _mailbox;
}

std::size_t raw_client_server_server_t::drain_monitor_events ()
{
    return drain_monitor_events_task ().result ().value ();
}

task_t<std::size_t> raw_client_server_server_t::drain_monitor_events_task ()
{
    return _lane.run_task ([this] { return drain_monitor_events_owned (); });
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
void raw_client_server_server_t::fail_next_monitor_drain_for_tests ()
{
    _fail_next_monitor_drain.store (true, std::memory_order_release);
}
#endif

std::size_t raw_client_server_server_t::drain_monitor_events_owned ()
{
    std::size_t count = 0;
    try {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (_fail_next_monitor_drain.exchange (false, std::memory_order_acq_rel))
            throw std::runtime_error ("injected monitor drain failure");
#endif
        for (;;) {
            if (!_monitor || !_monitor->valid ())
                return count;
            const auto event = _monitor->recv (zlink::recv_flags_t::dontwait);
            if (!event) {
                return count;
            }
            ++count;
            trace_client_server_lazy ("server-monitor-event", [&] {
                return "event=" + std::to_string (static_cast<int> (event->event)) + " routing_id="
                       + (event->routing_id ? event->routing_id->to_string () : std::string ("-"))
                       + " value=" + std::to_string (event->value) + " local=" + event->local_addr
                       + " remote=" + event->remote_addr;
            });
            observe_monitor_event (*event);
        }
    }
    catch (...) {
        if (_options.runtime_failures)
            _options.runtime_failures->report_diagnostic (std::current_exception ());
    }
    return count;
}

void raw_client_server_server_t::observe_monitor_event (const zlink::monitor_event_t &event)
{
    if (!event.routing_id)
        return;
    const auto client = event.routing_id->to_bytes ();
    if (event.event == zlink::monitor_event::connection_ready) {
        if (!zlink::has_flag (event.flags, zlink::monitor_event_flag_t::connection_ready_edge))
            return;
        if (!event.remote_addr.empty ()) {
            std::lock_guard lock (_peer_addrs_mutex);
            _peer_remote_addrs.insert_or_assign (
              client, peer_addr_entry_t{event.connection_id, event.remote_addr});
        }
    } else if (event.event == zlink::monitor_event::disconnected) {
        std::lock_guard lock (_peer_addrs_mutex);
        if (const auto found = _peer_remote_addrs.find (client);
            found != _peer_remote_addrs.end ()) {
            if (found->second.connection_id == 0 || event.connection_id == 0
                || found->second.connection_id == event.connection_id) {
                _peer_remote_addrs.erase (found);
            }
        }
    }
}

std::string raw_client_server_server_t::lookup_peer_remote_addr (
  const std::optional<zlink::routing_id_t> &sender_rid) const
{
    if (!sender_rid)
        return "(unknown)";
    const auto key = sender_rid->to_bytes ();
    std::lock_guard lock (_peer_addrs_mutex);
    if (const auto found = _peer_remote_addrs.find (key); found != _peer_remote_addrs.end ())
        return found->second.remote_addr;
    return "(unknown)";
}

void raw_client_server_server_t::log_wrong_channel_message (
  std::string_view message_channel, const std::optional<zlink::routing_id_t> &sender_rid) noexcept
{
    // Spec 03-client-server-channel.ko.md §3.4 & 01-runtime-monitoring.ko.md:423:
    // Emit a log_level_t::error event "zlink.runtime.client_server.wrong_channel" for EVERY
    // wrong-channel message with server_channel, message_channel, sender_rid, sender_address.
    // Never throttle, suppress, or batch.
    try {
        const auto sender_address = lookup_peer_remote_addr (sender_rid);
        std::vector<log_field_t> fields;
        fields.reserve (4);
        detail::diagnostic_event_sink_t::append_field (fields, "server_channel",
                                                       _options.descriptor.channel_name);
        detail::diagnostic_event_sink_t::append_field (fields, "message_channel",
                                                       std::string (message_channel));
        detail::diagnostic_event_sink_t::append_field (
          fields, "sender_rid", sender_rid ? sender_rid->to_string () : std::string ("(unknown)"));
        detail::diagnostic_event_sink_t::append_field (fields, "sender_address", sender_address);
        detail::diagnostic_event_sink_t::log_if_configured (
          _options.diagnostics_logger, log_level_t::error,
          "zlink.runtime.client_server.wrong_channel", std::move (fields));
    }
    catch (...) {
    }
}

void raw_client_server_server_t::report_protocol_error (
  const dispatch_options_t *dispatch_options,
  bool is_request,
  bool replied,
  const std::optional<messaging::envelope_header_t> &context,
  std::exception_ptr failure) const noexcept
{
    if (!dispatch_options)
        return;
    detail::dispatch_error_reporter_t (*dispatch_options).report_lazy ([&] {
        std::optional<std::string> packet_name;
        std::optional<std::string> correlation_id;
        if (context) {
            if (!context->message_name.empty ())
                packet_name = std::string (context->message_name);
            if (!context->correlation_id.empty ())
                correlation_id = std::string (context->correlation_id);
        }
        return message_dispatch_error_event_t{
          dispatch_error_surface_t::channel,
          is_request ? dispatch_message_kind_t::request : dispatch_message_kind_t::send,
          dispatch_error_reason_t::invalid_frame,
          replied ? dispatch_error_action_t::reply_error : dispatch_error_action_t::drop,
          std::move (packet_name),
          _options.descriptor.channel_name,
          std::nullopt,
          std::nullopt,
          std::nullopt,
          std::nullopt,
          std::move (correlation_id),
          std::move (failure)};
    });
}

void raw_client_server_server_t::report_rejected_send_drop (
  const dispatch_options_t *dispatch_options,
  const messaging::envelope_header_t &context,
  const framework_exception_t &failure) const noexcept
{
    if (!dispatch_options)
        return;
    detail::dispatch_error_reporter_t (*dispatch_options).report_lazy ([&] {
        std::optional<std::string> packet_name;
        std::optional<std::string> correlation_id;
        if (!context.message_name.empty ())
            packet_name = std::string (context.message_name);
        if (!context.correlation_id.empty ())
            correlation_id = std::string (context.correlation_id);
        return message_dispatch_error_event_t{dispatch_error_surface_t::channel,
                                              dispatch_message_kind_t::send,
                                              detail::dispatch_reason_from_error (&failure),
                                              dispatch_error_action_t::drop,
                                              std::move (packet_name),
                                              _options.descriptor.channel_name,
                                              std::nullopt,
                                              std::nullopt,
                                              std::nullopt,
                                              std::nullopt,
                                              std::move (correlation_id),
                                              std::make_exception_ptr (failure)};
    });
}

raw_client_server_server_t::validated_inbound_t
raw_client_server_server_t::validate_inbound_record (zlink::received_t &received,
                                                     bool capture_flow,
                                                     const dispatch_options_t *dispatch_options)
{
    validated_inbound_t result;
    const auto &channel_name = _options.descriptor.channel_name;
    const bool has_reply_token = received.reply_token ().has_value ();
    try {
        if (!received.is_single_part ()) {
            report_protocol_error (dispatch_options, has_reply_token, false, std::nullopt,
                                   std::make_exception_ptr (framework_exception_t (
                                     framework_error_kind_t::protocol_error,
                                     "ClientServer record must be a single part")));
            return result;
        }
        result.wire = protocol::decode_record (received.first_part ());
    }
    catch (const framework_exception_t &) {
        report_protocol_error (dispatch_options, has_reply_token, false, std::nullopt,
                               std::current_exception ());
        return result;
    }
    catch (...) {
        report_protocol_error (dispatch_options, has_reply_token, false, std::nullopt,
                               std::current_exception ());
        return result;
    }
    if (result.wire.kind != record_kind_t::channel) {
        report_protocol_error (dispatch_options, has_reply_token, false, std::nullopt,
                               std::make_exception_ptr (framework_exception_t (
                                 framework_error_kind_t::protocol_error,
                                 "ClientServer does not accept non-channel records")));
        return result;
    }
    std::optional<messaging::envelope_header_t> rejection_context;
    auto decoded = messaging::envelope_codec_t{}.decode_header (result.wire.head, capture_flow,
                                                                &rejection_context);
    if (!decoded) {
        const bool can_reply = has_reply_token && received.routing_id () && rejection_context
                               && rejection_context->can_correlate_reply ();
        report_protocol_error (dispatch_options, has_reply_token, can_reply, rejection_context,
                               decoded.exception ());
        if (can_reply) {
            result.reply_context = std::move (rejection_context);
            result.error_reply = *decoded.error ();
        }
        return result;
    }
    auto envelope = std::move (decoded.value ());
    if (envelope.channel_name != channel_name) {
        log_wrong_channel_message (envelope.channel_name, received.routing_id ());
        if (has_reply_token && received.routing_id ()) {
            result.reply_context = std::move (envelope);
            result.error_reply.emplace (framework_error_kind_t::protocol_error,
                                        "ClientServer received message for another channel");
        }
        return result;
    }
    // Spec 02-channel-messaging.ko.md:591-595:
    // Reject invalid inbound message kinds (only request with reply_token or command without
    // reply_token are valid ClientServer server inputs), recording ProtocolError once and replying
    // ProtocolError when reply_token and valid correlation_id exist.
    const bool valid_kind =
      (envelope.kind == messaging::message_kind_t::request && has_reply_token)
      || (envelope.kind == messaging::message_kind_t::command && !has_reply_token);
    if (!valid_kind) {
        const framework_exception_t invalid_kind (framework_error_kind_t::protocol_error,
                                                  "ClientServer inbound message kind is invalid");
        const bool can_reply =
          has_reply_token && received.routing_id () && envelope.can_correlate_reply ();
        report_protocol_error (dispatch_options, has_reply_token, can_reply, envelope,
                               std::make_exception_ptr (invalid_kind));
        if (can_reply) {
            result.reply_context = std::move (envelope);
            result.error_reply = invalid_kind;
        }
        return result;
    }
    // Spec 03-client-server-channel.ko.md:521-522:
    // While fenced, arriving requests end with Rejected and one-way sends are dropped & recorded.
    if (_fenced.load (std::memory_order_acquire)) {
        const framework_exception_t fenced_error (
          framework_error_kind_t::rejected, "ClientServer server is fenced after lease deadline");
        if (has_reply_token && received.routing_id ()) {
            result.reply_context = std::move (envelope);
            result.error_reply = fenced_error;
        } else {
            report_rejected_send_drop (dispatch_options, envelope, fenced_error);
        }
        return result;
    }
    // Spec 03-client-server-channel.ko.md §6:
    // Drain rejects newly arriving requests with Rejected and drops & records one-way sends,
    // while already-accepted requests finish and reply. Once the host closes the application
    // queue (_mailbox.is_closed()), newly arriving requests end with ShuttingDown instead.
    if (_draining.load (std::memory_order_acquire) && !_mailbox.is_closed ()) {
        const framework_exception_t draining_error (framework_error_kind_t::rejected,
                                                    "ClientServer server is draining");
        if (has_reply_token && received.routing_id ()) {
            result.reply_context = std::move (envelope);
            result.error_reply = draining_error;
        } else {
            report_rejected_send_drop (dispatch_options, envelope, draining_error);
        }
        return result;
    }
    result.accepted = true;
    result.header = std::move (envelope);
    return result;
}

bool raw_client_server_server_t::accept_manual_inbound (
  zlink::received_t &received,
  const dispatch_options_t *dispatch_options,
  messaging::envelope_header_t *decoded_header_out)
{
    const auto &channel_name = _options.descriptor.channel_name;
    const bool capture_flow =
      dispatch_options && detail::message_flow_tracer_t (*dispatch_options).flow_tracing ();
    auto validated = validate_inbound_record (received, capture_flow, dispatch_options);
    if (validated.accepted) {
        if (decoded_header_out && validated.header)
            *decoded_header_out = std::move (*validated.header);
        return true;
    }
    if (validated.error_reply && validated.reply_context && received.reply_token ()
        && received.routing_id ()) {
        try {
            zlink::framework::detail::channel_reply_writer_t writer;
            auto parts = writer.reply_error_record (channel_name, *validated.reply_context,
                                                    *validated.error_reply);
            (void) issue_reply (
              {*received.routing_id (), received.route_generation ()}, *received.reply_token (),
              std::move (std::move (parts).take_items ().front ()),
              [&header = *validated.reply_context] { return header; }, request_receipt_t::now ());
        }
        catch (...) {
            _options.runtime_failures->report_diagnostic (std::current_exception ());
        }
    }
    return false;
}

task_t<client_server_pump_result_t> raw_client_server_server_t::pump_one (
  std::shared_ptr<application_job_queue_t::permit_t> application_permit,
  receive_batch_budget_t *budget,
  std::vector<received_application_record_t> *application_records,
  const dispatch_options_t *dispatch_options)
{
    // start() publishes these before receive; updates preserve channel_name,
    // and close() retains _port while in-flight receives finish.
    auto port = _port;
    const auto &channel_name = _options.descriptor.channel_name;
    if (!port) {
        co_return client_server_pump_result_t::no_data;
    }
    auto received = port->receive_if_ready (zlink::poll_event_flag_t::pollin);
    if (!received) {
        co_return client_server_pump_result_t::no_data;
    }
    const auto bytes = received->is_single_part () ? received->first_part ().size ()
                                                   : sum_part_bytes (received->parts ());
    if (budget != nullptr)
        budget->account (bytes);
    const bool capture_flow =
      dispatch_options && detail::message_flow_tracer_t (*dispatch_options).flow_tracing ();
    auto validated = validate_inbound_record (*received, capture_flow, dispatch_options);
    if (validated.accepted) {
        protocol::retain_record_fields (received->parts (), validated.wire, true);
        co_return co_await enqueue_application_record (
          std::move (*received), std::move (*validated.header), bytes,
          std::move (application_permit), application_records, dispatch_options);
    }
    if (application_records && !application_records->empty ())
        (void) co_await enqueue_application_records (*application_records, dispatch_options);
    if (validated.error_reply && validated.reply_context && received->reply_token ()) {
        auto rejected = mesh::service_mailbox_record_t::from_received (
          channel_name, mesh::service_mailbox_domain_t::application, std::move (*received));
        rejected.envelope_header = std::move (*validated.reply_context);
        rejected.receipt = request_receipt_t::now ();
        (void) co_await reply (rejected, *validated.error_reply);
    }
    co_return client_server_pump_result_t::protocol_error;
}

task_t<client_server_pump_result_t> raw_client_server_server_t::enqueue_application_record (
  detail::backend::raw_received_t received,
  messaging::envelope_header_t envelope,
  std::size_t payload_bytes,
  std::shared_ptr<application_job_queue_t::permit_t> application_permit,
  std::vector<received_application_record_t> *application_records,
  const dispatch_options_t *dispatch_options)
{
    trace_client_server_lazy ("server-received", [&] {
        return "channel=" + envelope.channel_name
               + " kind=" + std::to_string (static_cast<int> (envelope.kind))
               + " packet=" + envelope.message_name + " client="
               + routing_id_label (received.routing_id ()->to_bytes ()) + " reply_token="
               + (received.reply_token () ? std::string ("present") : std::string ("-"));
    });
    auto node = std::make_unique<mesh::service_mailbox_record_node_t> ();
    auto &record = node->value;
    record.owner = envelope.channel_name;
    record.domain = mesh::service_mailbox_domain_t::application;
    record.receive_target () = std::move (received);
    if (record.routing_id ())
        record.source_routing_id = record.routing_id ()->to_bytes ();
    record.before_application_handler = [permit = application_permit] () mutable {
        if (!permit)
            return;
        permit->release_for_handler_entry ();
        permit.reset ();
    };
    record.envelope_header = std::move (envelope);
    received_application_record_t received_record{std::move (node), std::move (application_permit),
                                                  payload_bytes};
    if (application_records) {
        application_records->push_back (std::move (received_record));
        co_return client_server_pump_result_t::application;
    }
    std::vector<received_application_record_t> one;
    one.push_back (std::move (received_record));
    co_return co_await enqueue_application_records (one, dispatch_options);
}

task_t<client_server_pump_result_t> raw_client_server_server_t::enqueue_application_records (
  std::vector<received_application_record_t> &records, const dispatch_options_t *dispatch_options)
{
    if (records.empty ())
        co_return client_server_pump_result_t::no_data;
    // One reading for the batch: the deadline of a request does not depend on when it is read.
    const auto receipt = request_receipt_t::now ();
    for (auto &received : records)
        received.node->value.receipt = receipt;
    auto results = co_await _lane.run_task ([this, &records, dispatch_options] {
        std::vector<client_server_pump_result_t> results;
        results.reserve (records.size ());
        for (auto &received : records) {
            if (_mailbox.try_enqueue (received.node, [&received, dispatch_options] {
                    // From here the admitted record alone owns its permit.
                    if (received.permit)
                        received.permit->mark_queued (received.payload_bytes);
                    if (dispatch_options) {
                        detail::message_flow_tracer_t flow (*dispatch_options);
                        auto &record = received.node->value;
                        auto &header = record.envelope_header;
                        auto scope =
                          flow_context_t::enter (header.flow_id, header.flow_origin, flow.mode (),
                                                 flow_origin_t::inbound, std::nullopt);
                        if (!header.flow_id && flow_context_t::current ()) {
                            header.flow_id = flow_context_t::current ()->flow_id;
                            header.flow_origin = flow_context_t::current ()->origin;
                        }
                        if (flow.enabled_for (message_flow_outcome_t::received)) {
                            flow.trace (message_flow_outcome_t::received,
                                        header.flow_id ? std::string_view (*header.flow_id)
                                                       : std::string_view{},
                                        [&] {
                                            message_flow_event_t event{
                                              message_flow_outcome_t::received,
                                              dispatch_error_surface_t::channel,
                                              header.kind == messaging::message_kind_t::request
                                                ? dispatch_message_kind_t::request
                                                : dispatch_message_kind_t::send,
                                              header.message_name,
                                              record.owner,
                                              std::nullopt,
                                              header.correlation_id,
                                              std::nullopt,
                                              std::nullopt,
                                              std::nullopt,
                                              std::nullopt};
                                            event.flow_id = header.flow_id;
                                            event.flow_origin = header.flow_origin;
                                            return event;
                                        });
                        }
                        if (flow.enabled_for (message_flow_outcome_t::admitted)) {
                            flow.trace (message_flow_outcome_t::admitted,
                                        header.flow_id ? std::string_view (*header.flow_id)
                                                       : std::string_view{},
                                        [&] {
                                            message_flow_event_t event{
                                              message_flow_outcome_t::admitted,
                                              dispatch_error_surface_t::channel,
                                              header.kind == messaging::message_kind_t::request
                                                ? dispatch_message_kind_t::request
                                                : dispatch_message_kind_t::send,
                                              header.message_name,
                                              received.node->value.owner,
                                              std::nullopt,
                                              header.correlation_id,
                                              std::nullopt,
                                              std::nullopt,
                                              std::nullopt,
                                              std::nullopt};
                                            event.flow_id = header.flow_id;
                                            event.flow_origin = header.flow_origin;
                                            return event;
                                        });
                        }
                    }
                    received.permit.reset ();
                })) {
                results.push_back (client_server_pump_result_t::application);
            } else {
                results.push_back (client_server_pump_result_t::backpressured);
            }
        }
        return results;
    });
    if (_options.application_jobs)
        _options.application_jobs->publish_pressure ();
    auto result = client_server_pump_result_t::application;
    for (std::size_t index = 0; index < results.size (); ++index) {
        if (results[index] == client_server_pump_result_t::backpressured) {
            result = client_server_pump_result_t::backpressured;
            if (records[index].node && records[index].node->value.reply_token ()) {
                const framework_exception_t error (
                  framework_error_kind_t::shutting_down,
                  "ClientServer is shutting down and rejects application work");
                (void) co_await reply (records[index].node->value, error);
            }
        }
    }
    records.clear ();
    co_return result;
}

task_t<bool> raw_client_server_server_t::reply (const mesh::service_mailbox_record_t &request,
                                                const protocol::application_payload_t &payload)
{
    return reply (request, zlink::message_t::from (payload.payload_bytes ()),
                  payload.content_type ());
}

task_t<bool> raw_client_server_server_t::reply (const mesh::service_mailbox_record_t &request,
                                                zlink::message_t body,
                                                std::string content_type)
{
    if (request.source_routing_id.empty () || !request.reply_token ())
        co_return false;
    if (request.parts ().empty ()) {
        throw std::invalid_argument ("ClientServer reply requires request context");
    }
    const auto &request_header = request.envelope_header;
    zlink::framework::detail::channel_reply_writer_t writer;
    auto header = writer.create_reply_header (messaging::message_kind_t::response,
                                              request_header.channel_name, request_header);
    header.content_type = std::move (content_type);
    const bool issued = issue_reply (
      {request.source_rid (), request.route_generation ()}, *request.reply_token (),
      messaging::envelope_codec_t{}.encode_channel_record (header, body.bytes ()),
      [&request_header] { return request_header; }, request.receipt);
    trace_client_server_lazy ("server-reply", [&] {
        return "channel=" + request_header.channel_name + " packet=" + request_header.message_name
               + " client=" + routing_id_label (request.source_routing_id) + " reply_token="
               + (request.reply_token () ? std::string ("present") : std::string ("-"))
               + " issued=" + (issued ? "true" : "false");
    });
    co_return issued;
}

task_t<bool> raw_client_server_server_t::reply (const mesh::service_mailbox_record_t &request,
                                                const framework_exception_t &error)
{
    if (request.source_routing_id.empty () || !request.reply_token ())
        co_return false;
    if (request.parts ().empty ()) {
        throw std::invalid_argument ("ClientServer reply requires request context");
    }
    const auto &decoded_header = request.envelope_header;
    zlink::framework::detail::channel_reply_writer_t writer;
    auto parts = writer.reply_error_record (decoded_header.channel_name, decoded_header, error);
    co_return issue_reply (
      {request.source_rid (), request.route_generation ()}, *request.reply_token (),
      std::move (std::move (parts).take_items ().front ()),
      [&decoded_header] { return decoded_header; }, request.receipt);
}

bool raw_client_server_server_t::issue_reply (const reply_connection_t &connection,
                                              const zlink::reply_token_t &token,
                                              zlink::message_t message,
                                              const request_header_t &request,
                                              const request_receipt_t &receipt)
{
    return _replies.issue (connection, token, std::move (message), request, receipt)
           != reply_issue_t::dropped;
}

std::optional<std::chrono::steady_clock::time_point>
raw_client_server_server_t::send_waiting_replies () noexcept
{
    client_server_reply_queue_t::retry_t retry;
    if (_replies.waiting () != 0) {
        try {
            _replies.flush (std::chrono::steady_clock::now ());
            retry = _replies.retry (std::chrono::steady_clock::now ());
        }
        catch (...) {
            _options.runtime_failures->report_diagnostic (std::current_exception ());
            retry.at =
              std::chrono::steady_clock::now () + client_server_reply_queue_t::retry_interval;
        }
    }
    // A change that failed is tried again in the next turn; until then retry.at paces the replies.
    if (_port && _watching_pollout != retry.watch_pollout
        && _port->set_pollout_enabled (retry.watch_pollout))
        _watching_pollout = retry.watch_pollout;
    return retry.at;
}

bool raw_client_server_server_t::wait_for_replies_until (
  std::chrono::steady_clock::time_point deadline)
{
    return _replies.wait_empty_until (deadline);
}

void raw_client_server_server_t::finish_replies ()
{
    _replies.finish ();
}

client_server_reply_queue_t::hooks_t raw_client_server_server_t::reply_hooks ()
{
    const auto jobs = _options.reply_jobs ? _options.reply_jobs : _options.application_jobs;
    return {
      .submit = [this] (const auto &connection, const auto &token, auto &message,
                        auto &error) { return submit_reply (connection, token, message, error); },
      .now = [] { return std::chrono::steady_clock::now (); },
      .wake =
        [this] {
            if (_options.wake_receiver)
                _options.wake_receiver ();
            else
                signal_activity ();
        },
      .charge_memory =
        [jobs] (std::uint64_t bytes) {
            if (jobs)
                jobs->charge_waiting_reply (bytes);
        },
      .release_memory =
        [jobs] (std::uint64_t bytes) {
            if (jobs)
                jobs->release_waiting_reply (bytes);
        },
      .disconnect =
        [this] (const auto &connection) { return disconnect_stalled_client (connection); },
      .report = [this] (const auto &request, auto event,
                        const auto &error) { report_reply (request, event, error); }};
}

reply_submit_t raw_client_server_server_t::submit_reply (const reply_connection_t &connection,
                                                         const zlink::reply_token_t &token,
                                                         zlink::message_t &message,
                                                         std::exception_ptr &error)
{
    using detail::backend::raw_reply_outcome_t;
    if (!_port)
        return reply_submit_t::terminated;
    switch (_port->reply_with_outcome (connection.client, token, message, error)) {
        case raw_reply_outcome_t::delivered:
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            if (detail::after_server_reply_submission)
                detail::after_server_reply_submission ();
#endif
            return reply_submit_t::sent;
        case raw_reply_outcome_t::no_room:
            return reply_submit_t::no_room;
        case raw_reply_outcome_t::target_gone:
            return reply_submit_t::target_gone;
        case raw_reply_outcome_t::terminated:
            return reply_submit_t::terminated;
        case raw_reply_outcome_t::message_too_large:
            return reply_submit_t::too_large;
        case raw_reply_outcome_t::failed:
            break;
    }
    return reply_submit_t::failed;
}

// 03-client-server-channel.ko.md#reply-wait-stall
bool raw_client_server_server_t::disconnect_stalled_client (
  const reply_connection_t &connection) noexcept
{
    bool ended = false;
    try {
        const auto address = lookup_peer_remote_addr (connection.client);
        const bool disconnected =
          _port->disconnect_route (connection.client, connection.route_generation);
        ended = true;
        if (!disconnected)
            return true;
        std::vector<log_field_t> fields;
        fields.reserve (3);
        detail::diagnostic_event_sink_t::append_field (fields, "server_channel",
                                                       _options.descriptor.channel_name);
        detail::diagnostic_event_sink_t::append_field (fields, "client_rid",
                                                       connection.client.to_string ());
        detail::diagnostic_event_sink_t::append_field (fields, "client_address", address);
        detail::diagnostic_event_sink_t::log_if_configured (
          _options.diagnostics_logger, log_level_t::error,
          "zlink.runtime.client_server.reply_wait_stalled", std::move (fields));
    }
    catch (...) {
        _options.runtime_failures->report_diagnostic (std::current_exception ());
    }
    return ended;
}

void raw_client_server_server_t::report_reply (const messaging::envelope_header_t &request,
                                               reply_event_t event,
                                               const std::exception_ptr &error) const noexcept
{
    if (!_options.dispatch_options)
        return;
    detail::dispatch_error_reporter_t (*_options.dispatch_options).report_lazy ([&] {
        const auto reason = [event] {
            switch (event) {
                case reply_event_t::target_gone:
                    return dispatch_error_reason_t::stale_target;
                case reply_event_t::shutdown:
                    return dispatch_error_reason_t::shutdown;
                case reply_event_t::expired:
                    return dispatch_error_reason_t::backpressure;
                default:
                    return dispatch_error_reason_t::reply_path_missing;
            }
        }();
        const bool dropped =
          event == reply_event_t::target_gone || event == reply_event_t::shutdown;
        message_dispatch_error_event_t record{dispatch_error_surface_t::channel,
                                              dispatch_message_kind_t::response,
                                              reason,
                                              dropped ? dispatch_error_action_t::drop
                                                      : dispatch_error_action_t::reply_error,
                                              std::string (request.message_name),
                                              _options.descriptor.channel_name,
                                              std::nullopt,
                                              std::nullopt,
                                              std::nullopt,
                                              std::nullopt,
                                              std::string (request.correlation_id),
                                              error};
        if (request.flow_id)
            record.flow_id = std::string (*request.flow_id);
        record.flow_origin = request.flow_origin;
        return record;
    });
}

bool raw_client_server_server_t::byte_vector_less_t::operator() (
  std::span<const std::uint8_t> left, std::span<const std::uint8_t> right) const noexcept
{
    return std::lexicographical_compare (left.begin (), left.end (), right.begin (), right.end ());
}

// ---------------------------------------------------------------------------
// raw_client_server_client_t — one Core DEALER per ChannelName
// ---------------------------------------------------------------------------

raw_client_server_client_t::raw_client_server_client_t (raw_client_server_client_options_t options,
                                                        std::shared_ptr<zlink::context_t> context) :
    _options (std::move (options)),
    _context (context ? std::move (context) : std::make_shared<zlink::context_t> ())
{
    if (!_options.runtime_failures)
        throw std::invalid_argument ("A host runtime failure collector is required");
    if (_options.channel_name.empty ())
        throw std::invalid_argument ("ClientServer client channel is required");
}

raw_client_server_client_t::~raw_client_server_client_t () noexcept
{
    if (!_options.runtime_failures->capture ([&] { close (); })) {
        _options.runtime_failures->retain (
          [context = std::move (_context), socket_mutex = std::move (_socket_mutex),
           socket = std::move (_dealer), poller = _monitor_poller, monitor = std::move (_monitor),
           port = std::atomic_exchange_explicit (
             &_port, std::shared_ptr<detail::backend::raw_dealer_port_t>{},
             std::memory_order_acq_rel)] () mutable {
              // Keep the native context and the port's borrowed mutex alive.
              (void) context;
              (void) socket_mutex;
              close_client_server_resources (port, poller, monitor, socket);
          });
    }
}

void raw_client_server_client_t::start ()
{
    start_task ().result ().value ();
}

task_t<void> raw_client_server_client_t::start_task (transport_turn_t transport_turn)
{
    std::shared_ptr<zlink::dealer_socket_t> dealer;
    std::unique_ptr<zlink::socket_monitor_t> monitor;
    std::shared_ptr<detail::backend::raw_dealer_port_t> port;
    zlink::poller_t *monitor_poller = nullptr;
    const bool starting = co_await _lane.run_task ([&] {
        if (std::atomic_load_explicit (&_port, std::memory_order_acquire))
            return false;
        if (_closed)
            throw std::logic_error ("ClientServer client cannot restart after close");
        dealer = std::make_shared<zlink::dealer_socket_t> (*_context);
        dealer->options ().linger (std::chrono::milliseconds (0));
        dealer->options ().immediate (true);
        detail::apply_client_server_tcp_liveness_options (*dealer);
        if (_options.max_message_bytes && *_options.max_message_bytes > 0) {
            dealer->options ().max_message_size (
              zlink::byte_size_t::bytes (*_options.max_message_bytes));
        }
        if (_options.client_routing_id && !_options.client_routing_id->empty ())
            dealer->set_routing_id (zlink::routing_id_t::from (*_options.client_routing_id));
        monitor = std::make_unique<zlink::socket_monitor_t> (dealer->monitor_open (
          zlink::monitor_event::connection_ready | zlink::monitor_event::disconnected
          | zlink::monitor_event::peer_weight_changed));
        return true;
    });
    if (!starting)
        co_return;
    const auto register_transport = [&] {
        if (_options.transport_poller) {
            _options.transport_poller->add (*monitor, zlink::poll_event_flag_t::pollin,
                                            _options.transport_monitor_slot);
            monitor_poller = _options.transport_poller;
        }
        try {
            port = std::make_shared<detail::backend::raw_dealer_port_t> (
              dealer, _socket_mutex, _options.transport_poller, _options.transport_poller_slot);
        }
        catch (...) {
            if (monitor_poller && monitor && monitor->valid ()) {
                try {
                    monitor_poller->remove (*monitor);
                }
                catch (...) {
                }
            }
            monitor_poller = nullptr;
            throw;
        }
    };
    if (transport_turn)
        co_await transport_turn (register_transport);
    else
        register_transport ();
    co_await _lane.run_task ([&] {
        _monitor = std::move (monitor);
        _monitor_poller = monitor_poller;
        _dealer = std::move (dealer);
        std::atomic_store_explicit (&_port, std::move (port), std::memory_order_release);
        return true;
    });
}

void raw_client_server_client_t::close ()
{
    close_task ().result ().value ();
}

task_t<void> raw_client_server_client_t::close_task (transport_turn_t transport_turn)
{
    std::tuple<std::shared_ptr<detail::backend::raw_dealer_port_t>, zlink::poller_t *,
               decltype (_monitor), decltype (_dealer)>
      resources;
    co_await _lane.run_task ([this, &resources] {
        auto port = std::atomic_exchange_explicit (
          &_port, std::shared_ptr<detail::backend::raw_dealer_port_t>{}, std::memory_order_acq_rel);
        resources = std::tuple{std::move (port), std::exchange (_monitor_poller, nullptr),
                               std::move (_monitor), std::move (_dealer)};
        return true;
    });
    std::exception_ptr failure;
    try {
        const auto close_transport = [&] {
            std::apply (close_client_server_resources<decltype (_port), decltype (_dealer)>,
                        resources);
        };
        if (transport_turn)
            co_await transport_turn (close_transport);
        else
            close_transport ();
    }
    catch (const std::exception &) {
        failure = std::current_exception ();
    }
    co_await _lane.run_task ([this, &resources, &failure] {
        std::shared_ptr<detail::backend::raw_dealer_port_t> port;
        std::tie (port, _monitor_poller, _monitor, _dealer) = std::move (resources);
        std::atomic_store_explicit (&_port, std::move (port), std::memory_order_release);
        if (!failure) {
            _connected_endpoints.clear ();
            _peer_observations.clear ();
            _closed = true;
        }
        return true;
    });
    if (failure)
        std::rethrow_exception (failure);
}

bool raw_client_server_client_t::connect_endpoint (std::string endpoint)
{
    return connect_endpoint_task (std::move (endpoint)).result ().value ();
}

task_t<bool> raw_client_server_client_t::connect_endpoint_task (std::string endpoint)
{
    const auto normalized = transport::normalize_endpoint (endpoint);
    if (normalized.empty ())
        co_return false;
    co_return co_await _lane.run_task ([this, normalized] {
        if (_closed || !_dealer || !_dealer->valid ())
            return false;
        if (!_connected_endpoints.insert (normalized).second)
            return false;
        try {
            std::lock_guard lock (*_socket_mutex);
            if (!_dealer || !_dealer->valid ()) {
                _connected_endpoints.erase (normalized);
                return false;
            }
            _dealer->connect (normalized);
        }
        catch (...) {
            _connected_endpoints.erase (normalized);
            throw;
        }
        return true;
    });
}

bool raw_client_server_client_t::disconnect_endpoint (std::string endpoint)
{
    return disconnect_endpoint_task (std::move (endpoint)).result ().value ();
}

task_t<bool> raw_client_server_client_t::disconnect_endpoint_task (std::string endpoint,
                                                                   bool automatic_removal)
{
    const auto normalized = transport::normalize_endpoint (endpoint);
    if (normalized.empty ())
        co_return false;
    co_return co_await _lane.run_task ([this, normalized, automatic_removal] {
        if (automatic_removal) {
            const auto observed = _peer_observations.find (normalized);
            if (observed != _peer_observations.end () && observed->second.weight == 0)
                return false;
        }
        if (_connected_endpoints.erase (normalized) == 0)
            return false;
        _peer_observations.erase (normalized);
        if (_dealer && _dealer->valid ()) {
            std::lock_guard lock (*_socket_mutex);
            if (_dealer && _dealer->valid ())
                _dealer->disconnect (normalized);
        }
        return true;
    });
}

task_t<std::set<std::string>> raw_client_server_client_t::connected_endpoints_task () const
{
    return _lane.run_task ([this] { return _connected_endpoints; });
}

std::size_t raw_client_server_client_t::drain_monitor_events_owned ()
{
    std::size_t count = 0;
    try {
        for (;;) {
            if (!_monitor || !_monitor->valid ())
                return count;
            const auto event = _monitor->recv (zlink::recv_flags_t::dontwait);
            if (!event)
                return count;
            ++count;
            trace_client_server_lazy ("client-monitor-event", [&] {
                return "event=" + std::to_string (static_cast<int> (event->event)) + " value="
                       + std::to_string (event->value) + " flags=" + std::to_string (event->flags)
                       + " conn=" + std::to_string (event->connection_id)
                       + " remote=" + event->remote_addr;
            });
            const auto ep = resolve_connected_monitor_endpoint (
              _connected_endpoints, transport::normalize_endpoint (event->remote_addr));
            if (ep.empty ())
                continue;
            if (event->event == zlink::monitor_event::connection_ready) {
                // Core emits an edge-less CONNECTION_READY on disconnect carrying the
                // remaining ready count (socket_base_monitor.cpp:489-504). Only the
                // edge flag marks a peer becoming ready.
                if (!zlink::has_flag (event->flags,
                                      zlink::monitor_event_flag_t::connection_ready_edge))
                    continue;
                auto &obs = _peer_observations[ep];
                if (event->connection_id != 0
                    && ((obs.connection_id != 0 && event->connection_id < obs.connection_id)
                        || (obs.closed_connection_id != 0
                            && event->connection_id <= obs.closed_connection_id))) {
                    continue;
                }
                if (obs.connection_id != 0 && event->connection_id != 0
                    && obs.connection_id != event->connection_id) {
                    obs.weight.reset ();
                    obs.server_rid.reset ();
                }
                if (event->connection_id != 0)
                    obs.connection_id = event->connection_id;
                if (event->routing_id)
                    obs.server_rid = *event->routing_id;
            } else if (event->event == zlink::monitor_event::disconnected) {
                const auto found = _peer_observations.find (ep);
                if (found != _peer_observations.end ()) {
                    auto &obs = found->second;
                    if (event->connection_id != 0
                        && event->connection_id > obs.closed_connection_id) {
                        obs.closed_connection_id = event->connection_id;
                    }
                    if (obs.connection_id == 0 || event->connection_id == 0
                        || event->connection_id >= obs.connection_id) {
                        obs.connection_id = 0;
                        obs.weight.reset ();
                        obs.server_rid.reset ();
                    }
                }
            } else if (event->event == zlink::monitor_event::peer_weight_changed) {
                auto &obs = _peer_observations[ep];
                if (event->connection_id != 0
                    && ((obs.connection_id != 0 && event->connection_id < obs.connection_id)
                        || (obs.closed_connection_id != 0
                            && event->connection_id <= obs.closed_connection_id))) {
                    continue;
                }
                if (obs.connection_id != 0 && event->connection_id != 0
                    && event->connection_id > obs.connection_id) {
                    obs.server_rid.reset ();
                }
                if (event->connection_id != 0)
                    obs.connection_id = event->connection_id;
                obs.weight = static_cast<int> (event->value);
                if (event->routing_id)
                    obs.server_rid = *event->routing_id;
            }
        }
    }
    catch (...) {
        if (_options.runtime_failures)
            _options.runtime_failures->report_diagnostic (std::current_exception ());
    }
    return count;
}

task_t<std::size_t> raw_client_server_client_t::drain_monitor_events ()
{
    return _lane.run_task ([this] { return drain_monitor_events_owned (); });
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
void raw_client_server_client_t::drop_monitor_events_for_tests ()
{
    _lane
      .run_checked ([this] {
          if (!_monitor || !_monitor->valid ())
              return;
          while (_monitor->recv (zlink::recv_flags_t::dontwait).has_value ()) {
          }
      })
      .get ();
}
#endif

// Core 31723f7418이 배포되면 지운다.
// Core 1.32.0 reports the resolved numeric loopback address
// (e.g. tcp://127.0.0.1:<port> or tcp://[::1]:<port>) in reconnect monitor
// events for a connect intent registered as <scheme>://localhost:<port>.
// Map that numeric loopback event back to the active localhost intent without
// allowing removed endpoints through.
std::string resolve_connected_monitor_endpoint (const std::set<std::string> &connected_endpoints,
                                                const std::string &normalized_endpoint)
{
    if (normalized_endpoint.empty ())
        return {};
    if (connected_endpoints.contains (normalized_endpoint))
        return normalized_endpoint;
    const auto parsed = transport::detail::parse_host_port_endpoint (normalized_endpoint);
    if (!parsed || parsed->host == "localhost")
        return {};
    if (!transport::detail::is_ipv4_loopback (parsed->host)
        && !transport::detail::is_ipv6_loopback (parsed->host))
        return {};
    std::string localhost_alias;
    localhost_alias.reserve (parsed->scheme.size () + 13 + parsed->port.size ()
                             + parsed->path.size ());
    localhost_alias.append (parsed->scheme);
    localhost_alias.append ("://localhost:");
    localhost_alias.append (parsed->port);
    localhost_alias.append (parsed->path);
    return connected_endpoints.contains (localhost_alias) ? localhost_alias : std::string{};
}

task_t<std::vector<raw_client_server_client_t::target_observation_t>>
raw_client_server_client_t::snapshot_targets_task ()
{
    return _lane.run_task ([this] {
        (void) drain_monitor_events_owned ();
        std::map<std::string, zlink::connection_attempt_state_t> attempts;
        if (!_closed && _dealer && _dealer->valid ()) {
            try {
                std::lock_guard lock (*_socket_mutex);
                if (_dealer && _dealer->valid ()) {
                    for (const auto &attempt : _dealer->connection_attempts_snapshot ()) {
                        const auto ep = transport::normalize_endpoint (attempt.endpoint);
                        if (!ep.empty ())
                            attempts.insert_or_assign (ep, attempt.state);
                    }
                }
            }
            catch (...) {
            }
        }
        std::vector<target_observation_t> result;
        result.reserve (_connected_endpoints.size ());
        const bool active_socket = !_closed && _dealer && _dealer->valid ();
        for (const auto &ep : _connected_endpoints) {
            target_observation_t item;
            item.endpoint = ep;
            if (const auto found = _peer_observations.find (ep);
                found != _peer_observations.end ()) {
                item.server_rid = found->second.server_rid;
                item.weight = found->second.weight;
            }
            // Spec 05-transport-liveness.ko.md:277, 01-runtime-monitoring.ko.md:254-255:
            // Derive ready from Core's connection_attempts_snapshot() (CONNECTED) rather than
            // monitor events, which can be dropped under queue overflow.
            const auto attempt = attempts.find (ep);
            item.ready = active_socket && attempt != attempts.end ()
                         && attempt->second == zlink::connection_attempt_state_t::connected;
            if (!item.ready) {
                item.connecting =
                  active_socket
                  && (attempt == attempts.end ()
                      || attempt->second == zlink::connection_attempt_state_t::connecting
                      || attempt->second == zlink::connection_attempt_state_t::attempt_failed);
            }
            result.push_back (std::move (item));
        }
        return result;
    });
}

task_t<client_server_pump_result_t>
raw_client_server_client_t::pump_one (const dispatch_options_t *dispatch_options)
{
    const auto port = std::atomic_load_explicit (&_port, std::memory_order_acquire);
    if (!port)
        co_return client_server_pump_result_t::no_data;
    const auto received = port->try_receive ();
    if (!received)
        co_return client_server_pump_result_t::no_data;
    const auto bytes = raw_message_bytes (*received);
    co_await _lane.run_task ([this, bytes] {
        _last_pump_bytes = bytes;
        return true;
    });
    // Spec 03-client-server-channel.ko.md §2 & 02-channel-messaging.ko.md:605-606:
    // ClientServer servers may only send request replies; any non-reply message reaching
    // DEALER recv is dropped and recorded as ProtocolError.
    if (dispatch_options) {
        detail::dispatch_error_reporter_t (*dispatch_options).report_lazy ([&] {
            return message_dispatch_error_event_t{
              dispatch_error_surface_t::channel,
              dispatch_message_kind_t::send,
              dispatch_error_reason_t::invalid_frame,
              dispatch_error_action_t::drop,
              std::nullopt,
              _options.channel_name,
              std::nullopt,
              std::nullopt,
              std::nullopt,
              std::nullopt,
              std::nullopt,
              std::make_exception_ptr (framework_exception_t (
                framework_error_kind_t::protocol_error,
                "ClientServer client received unexpected non-reply message"))};
        });
    }
    co_return client_server_pump_result_t::protocol_error;
}

task_t<zlink::submit_result_t>
raw_client_server_client_t::send (const protocol::application_payload_t &payload,
                                  std::map<std::string, std::string> metadata)
{
    const auto port = std::atomic_load_explicit (&_port, std::memory_order_acquire);
    if (!port)
        co_return zlink::submit_result_t::not_connected;
    const auto &channel = _options.channel_name;
    messaging::envelope_header_t header;
    header.kind = messaging::message_kind_t::command;
    header.channel_name = channel;
    header.message_name = payload.packet_name ();
    header.content_type = payload.content_type ();
    header.metadata = std::move (metadata);
    auto body = zlink::message_t::from (payload.payload_bytes ());
    std::vector<zlink::message_t> wire;
    wire.push_back (messaging::envelope_codec_t{}.encode_channel_record (header, body.bytes ()));
    co_return co_await port->send_result (std::move (wire));
}

task_t<void>
raw_client_server_client_t::send_mapped (std::string_view packet_name,
                                         std::string_view content_type,
                                         detail::wire_body_t body,
                                         const std::map<std::string, std::string> &metadata)
{
    const auto port = std::atomic_load_explicit (&_port, std::memory_order_acquire);
    if (!port) {
        return task_t<void> (
          detail::result_access_t::failure<void> (client_server_operation_exception (
            foundation::operation_terminal_t::transport_failed, "ClientServer send")));
    }
    const auto &channel = _options.channel_name;
    messaging::envelope_header_t header{
      .kind = messaging::message_kind_t::command,
      .channel_name = messaging::header_text_t::view (channel),
      .message_name = messaging::header_text_t::view (packet_name),
      .content_type = messaging::header_text_t::view (content_type)};
    if (!metadata.empty ())
        header.metadata = metadata;
    const auto body_bytes = body.is_borrowed ? body.borrowed : body.message.bytes ();
    auto wire = messaging::envelope_codec_t{}.encode_channel_record (header, body_bytes);
    return port->send_message_mapped (std::move (wire), "ClientServer send failed");
}

void raw_client_server_client_t::request_with_receiver (
  std::string_view packet_name,
  std::string_view content_type,
  detail::wire_body_t body,
  std::chrono::steady_clock::time_point deadline,
  const std::map<std::string, std::string> &metadata,
  detail::request_receiver_t<encoded_payload_t> receiver)
{
    const auto port = std::atomic_load_explicit (&_port, std::memory_order_acquire);
    if (!port) {
        const auto error = client_server_operation_exception (
          foundation::operation_terminal_t::transport_failed, "ClientServer request");
        receiver.admitted->complete (detail::result_access_t::failure<void> (error));
        receiver.complete (detail::result_access_t::failure<encoded_payload_t> (error));
        return;
    }
    const auto timeout =
      std::chrono::ceil<std::chrono::milliseconds> (deadline - std::chrono::steady_clock::now ());
    if (timeout <= std::chrono::milliseconds::zero ()) {
        const auto error = client_server_operation_exception (
          foundation::operation_terminal_t::timed_out, "ClientServer request");
        receiver.admitted->complete (detail::result_access_t::failure<void> (error));
        receiver.complete (detail::result_access_t::failure<encoded_payload_t> (error));
        return;
    }
    const auto &channel = _options.channel_name;
    messaging::client_call_codec_t codec;
    auto header = codec.create_envelope_view (messaging::message_kind_t::request, channel,
                                              packet_name, timeout, content_type);
    if (!metadata.empty ())
        header.metadata = metadata;
    const auto body_bytes = body.is_borrowed ? body.borrowed : body.message.bytes ();
    auto wire = messaging::envelope_codec_t{}.encode_channel_record (header, body_bytes);
    struct reply_decoder_t
    {
        detail::request_callback_t<const result_t<encoded_payload_t> &> deliver;

        void operator() (const result_t<detail::backend::raw_request_completion_t> &raw)
        {
            if (!raw) {
                deliver (detail::result_access_t::failure<encoded_payload_t> (raw.exception ()));
                return;
            }
            const auto &completion = raw.value ();
            if (completion.terminal != zlink::request_result_t::ok) {
                if (const auto terminal = client_server_transport_terminal (completion.terminal)) {
                    deliver (detail::result_access_t::failure<encoded_payload_t> (
                      client_server_operation_exception (*terminal, "ClientServer request")));
                    return;
                }
                deliver (detail::result_access_t::failure<encoded_payload_t> (
                  messaging::map_request_result_exception (completion.terminal,
                                                           "ClientServer request")));
                return;
            }
            protocol::record_view_t record;
            try {
                record = protocol::decode_record (completion.parts, record_kind_t::channel);
            }
            catch (const framework_exception_t &) {
                deliver (
                  detail::result_access_t::failure<encoded_payload_t> (std::current_exception ()));
                return;
            }
            const auto reply_header =
              messaging::envelope_codec_t{}.decode_header_view (record.head, false);
            if (!reply_header) {
                deliver (detail::result_access_t::failure<encoded_payload_t> (
                  messaging::request_failure_mapper_t{}.error_header_exception (
                    "protocol_error",
                    reply_header.error () != nullptr ? reply_header.error ()->what ()
                                                     : "ClientServer reply envelope is malformed",
                    "ClientServer request")));
                return;
            }
            const auto &reply = reply_header.value ();
            if (reply.kind == messaging::message_kind_t::error) {
                deliver (detail::result_access_t::failure<encoded_payload_t> (
                  messaging::request_failure_mapper_t{}.error_header_exception (
                    reply.error_code.value_or ("request_failed"),
                    reply.error_message.value_or ("ClientServer request failed"),
                    "ClientServer request")));
                return;
            }
            // Spec 03-client-server-channel.ko.md §5: Core matches request and reply;
            // Framework does not re-check correlation_id on the reply.
            if (reply.kind != messaging::message_kind_t::response) {
                deliver (detail::result_access_t::failure<encoded_payload_t> (
                  messaging::request_failure_mapper_t{}.error_header_exception (
                    "protocol_error", "ClientServer reply kind is invalid",
                    "ClientServer request")));
                return;
            }
            deliver (result_t<encoded_payload_t>::success (
              detail::encoded_payload_from_raw (record.payload)));
        }
    };
    auto on_complete =
      receiver.complete
        .template capture<const result_t<detail::backend::raw_request_completion_t> &> (
          reply_decoder_t{receiver.complete.borrow ()});
    // P1 + S10: Increment outbound_pending inside raw_dealer_port before Core submit,
    // keep zero extra allocations on immediate OK, and release while parked unadmitted.
    port->request_message (std::move (wire), timeout, {}, std::move (receiver.admitted), deadline,
                           std::move (on_complete), _options.outbound_pending, true);
}

request_task_t<client_server_request_completion_t>
raw_client_server_client_t::request (const protocol::application_payload_t &payload,
                                     std::chrono::milliseconds timeout,
                                     std::map<std::string, std::string> metadata)
{
    if (timeout <= std::chrono::milliseconds::zero ())
        throw std::invalid_argument ("ClientServer request timeout must be positive");
    const auto port = std::atomic_load_explicit (&_port, std::memory_order_acquire);
    if (!port)
        co_return request_failed_before_admission (
          foundation::operation_terminal_t::transport_failed);
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    const auto &channel = _options.channel_name;
    messaging::client_call_codec_t codec;
    auto header = codec.create_envelope (messaging::message_kind_t::request, channel,
                                         payload.packet_name (), timeout);
    header.content_type = payload.content_type ();
    header.metadata = std::move (metadata);
    auto body = zlink::message_t::from (payload.payload_bytes ());
    std::vector<zlink::message_t> wire;
    wire.push_back (messaging::envelope_codec_t{}.encode_channel_record (header, body.bytes ()));
    auto admitted = co_await detail::request_admission_source_t{};
    auto completion = co_await port->request (std::move (wire), timeout, {}, admitted, deadline,
                                              _options.outbound_pending, true);
    if (completion.terminal != zlink::request_result_t::ok) {
        if (const auto terminal = client_server_transport_terminal (completion.terminal)) {
            co_return client_server_request_completion_t{*terminal};
        }
        throw messaging::map_request_result_exception (completion.terminal, "ClientServer request");
    }
    const auto protocol_failure = [] (std::string message) {
        client_server_request_completion_t failure{foundation::operation_terminal_t::completed};
        failure.error_code = "protocol_error";
        failure.error_message = std::move (message);
        return failure;
    };
    auto &parts = completion.parts;
    protocol::record_view_t record;
    try {
        record = protocol::decode_record (parts, record_kind_t::channel);
    }
    catch (const framework_exception_t &error) {
        co_return protocol_failure (error.what ());
    }
    const auto reply_header = messaging::envelope_codec_t{}.decode_header_view (record.head, false);
    if (!reply_header) {
        co_return protocol_failure (reply_header.error () != nullptr
                                      ? reply_header.error ()->what ()
                                      : "ClientServer reply envelope is malformed");
    }
    const auto &reply = reply_header.value ();
    if (reply.kind == messaging::message_kind_t::error) {
        client_server_request_completion_t failure{foundation::operation_terminal_t::completed};
        failure.error_code = reply.error_code.value_or ("request_failed");
        failure.error_message = reply.error_message.value_or ("ClientServer request failed");
        co_return failure;
    }
    if (reply.kind != messaging::message_kind_t::response) {
        co_return protocol_failure ("ClientServer reply kind is invalid");
    }
    client_server_request_completion_t success{foundation::operation_terminal_t::completed};
    success.content_type = reply.content_type;
    success.payload = protocol::take_record_payload (std::move (parts.front ()), record);
    co_return success;
}

task_t<std::size_t> raw_client_server_client_t::last_pump_bytes_task () const
{
    return _lane.run_task ([this] { return _last_pump_bytes; });
}

} // namespace zlink::framework::runtime::client_server
