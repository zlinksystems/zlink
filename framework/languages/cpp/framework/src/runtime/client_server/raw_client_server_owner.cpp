/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/client_server/client_server_failure_mapper.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/dispatch/application_job_receive_flow.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/channel_socket_options.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/transport/listener_identity.hpp"

#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Core/byte_count.hpp>
#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/results.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>

#include <algorithm>
#include <cstdlib>
#include <iostream>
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

// The socket HWM counts frame metadata in addition to application bytes.
// Leave a protocol margin so one message at the advertised limit remains
// admissible when Auto HWM selected a smaller default.
constexpr std::uint64_t client_server_wire_hwm_margin = 64u * 1024u;

// Spec 51 §4 (ClientServer direction): the client starts hello and
// livenessProbe as Core dealer requests; admit/reject and the probe ACK
// travel back only as the matching request reply. These bounds cap how long
// one control request may stay outstanding before the client retries (hello)
// or lets the liveness deadline decide (probe).
constexpr std::chrono::milliseconds client_server_admission_timeout{5000};
constexpr std::chrono::milliseconds client_server_probe_request_timeout{5000};

// Spec 51 §2/§4: only infrastructure control records (hello/admit/reject/
// update/liveness) use the binary service-wire framing on a ClientServer
// connection. Application records ride the cross-language JSON channel
// envelope, whose first frame is a JSON object — never the 'ZM' magic.
bool is_service_control_frame (std::span<const std::uint8_t> frame) noexcept
{
    return frame.size () >= protocol::prefix_size && frame[0] == protocol::magic[0]
           && frame[1] == protocol::magic[1];
}

detail::backend::raw_message_t envelope_wire_parts (runtime::messaging::message_parts_t parts)
{
    detail::backend::raw_message_t wire;
    auto items = std::move (parts).take_items ();
    wire.reserve (items.size ());
    for (auto &item : items)
        wire.push_back (item.to_bytes ());
    return wire;
}

// Owns the control record and port for the lifetime of one asynchronous
// dealer control request so the caller does not need to keep them alive.
task_t<detail::backend::raw_request_completion_t>
request_control_record (std::shared_ptr<detail::backend::raw_dealer_port_t> port,
                        detail::backend::raw_message_t parts,
                        std::chrono::milliseconds timeout,
                        mesh::service_liveness_registry_t::connection_t admission = {})
{
    co_return co_await port->request (parts, timeout, std::move (admission));
}

bool client_server_trace_enabled ()
{
    const char *value = std::getenv ("ZLINK_CPP_CLIENT_SERVER_TRACE");
    return value != nullptr && std::string_view (value) != "0" && std::string_view (value) != "";
}

void trace_client_server (std::string_view stage, std::string details = {})
{
    if (!client_server_trace_enabled ())
        return;
    std::clog << "zlink-cpp-client-server-trace stage=" << stage;
    if (!details.empty ())
        std::clog << ' ' << details;
    std::clog << '\n';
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

std::vector<std::uint8_t>
liveness_connection_identity (const protocol::client_server_server_admission_t &server)
{
    if (!server.server_routing_id.empty ())
        return server.server_routing_id;
    return {server.advertised_endpoint.begin (), server.advertised_endpoint.end ()};
}

class pending_request_guard_t
{
  public:
    explicit pending_request_guard_t (std::atomic_size_t &pending) : _pending (&pending)
    {
        _pending->fetch_add (1, std::memory_order_relaxed);
    }

    ~pending_request_guard_t () { _pending->fetch_sub (1, std::memory_order_relaxed); }

    pending_request_guard_t (const pending_request_guard_t &) = delete;
    pending_request_guard_t &operator= (const pending_request_guard_t &) = delete;

  private:
    std::atomic_size_t *_pending;
};

// A request that ends before Core admission is a failure, not a completion
// record: request_task_t then ends `admitted` and the reply with this cause.
result_t<client_server_request_completion_t>
request_failed_before_admission (foundation::operation_terminal_t terminal)
{
    return detail::result_access_t::failure<client_server_request_completion_t> (
      client_server_operation_exception (terminal, "ClientServer request"));
}

} // namespace

namespace
{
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
}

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
    _mailbox (_options.descriptor.channel_name),
    _liveness (_lane)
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
        if (manual_options) {
            detail::apply_weighted_channel_socket_options (*_router, *manual_options);
        } else {
            _router->options ().handover (true);
            _router->options ().mandatory (true);
            _router->options ().linger (std::chrono::milliseconds (0));
            _router->options ().max_message_size (
              zlink::byte_size_t::bytes (_options.descriptor.effective_max_message_bytes));
            trace_client_server_lazy ("server-socket-options", [&] {
                return "endpoint=" + _options.descriptor.advertised_endpoint + " max_message_bytes="
                       + std::to_string (_router->options ().max_message_size ().bytes ());
            });
        }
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
        _options.descriptor.advertised_endpoint = transport::advertised_tcp_endpoint (
          _router->options ().last_endpoint (), _options.advertise_host, "ClientServer");
        if (_options.descriptor.descriptor_revision == std::numeric_limits<std::uint64_t>::max ())
            throw std::overflow_error ("ClientServer descriptor revision is exhausted");
        ++_options.descriptor.descriptor_revision;
        _options.descriptor.state = mesh::service_node_state_t::serving;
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

void raw_client_server_server_t::signal_activity () noexcept
{
    if (_port)
        _port->signal_activity ();
}

void raw_client_server_server_t::close ()
{
    auto resources = _lane
                       .run_checked ([this] {
                           _receive_flow_registration.close ();
                           _mailbox.close ();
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

protocol::client_server_server_admission_t raw_client_server_server_t::descriptor () const
{
    return _lane.run_checked ([this] { return _options.descriptor; }).get ();
}

task_t<protocol::client_server_server_admission_t>
raw_client_server_server_t::descriptor_task () const
{
    return _lane.run_task ([this] { return descriptor_owned (); });
}

protocol::client_server_server_admission_t raw_client_server_server_t::descriptor_owned () const
{
    return _options.descriptor;
}

task_t<void> raw_client_server_server_t::update_descriptor_task (
  protocol::client_server_server_admission_t descriptor)
{
    return _lane.run_task ([this, descriptor = std::move (descriptor)] () mutable {
        update_descriptor_owned (std::move (descriptor));
    });
}

void raw_client_server_server_t::update_descriptor_owned (
  protocol::client_server_server_admission_t descriptor)
{
    if (descriptor.channel_name != _options.descriptor.channel_name
        || descriptor.server_routing_id != _options.descriptor.server_routing_id
        || descriptor.lifecycle_generation != _options.descriptor.lifecycle_generation
        || descriptor.security_identity != _options.descriptor.security_identity
        || descriptor.advertised_endpoint != _options.descriptor.advertised_endpoint
        || descriptor.descriptor_revision <= _options.descriptor.descriptor_revision) {
        throw std::invalid_argument ("ClientServer descriptor update violates its immutable fence");
    }
    // Keep channel_name's storage immutable for the receive path off the lane.
    _options.descriptor.descriptor_revision = descriptor.descriptor_revision;
    _options.descriptor.weight = descriptor.weight;
    _options.descriptor.state = descriptor.state;
    _options.descriptor.effective_max_message_bytes = descriptor.effective_max_message_bytes;
    _descriptor_update_pending = true;
    if (_options.publish_descriptor)
        _options.publish_descriptor (_options.descriptor);
}

protocol::client_server_server_admission_t raw_client_server_server_t::revise_descriptor_owned (
  std::optional<mesh::service_node_state_t> state, std::optional<std::uint32_t> weight)
{
    auto descriptor = descriptor_owned ();
    const auto next_state = state.value_or (descriptor.state);
    const auto next_weight = weight.value_or (descriptor.weight);
    if (next_state != descriptor.state || next_weight != descriptor.weight) {
        if (descriptor.descriptor_revision == std::numeric_limits<std::uint64_t>::max ())
            throw std::overflow_error ("ClientServer descriptor revision is exhausted");
        ++descriptor.descriptor_revision;
        descriptor.state = next_state;
        descriptor.weight = next_weight;
        update_descriptor_owned (descriptor);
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
        send_descriptor_update_owned ();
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

std::size_t raw_client_server_server_t::drain_monitor_events (
  mesh::service_liveness_registry_t::clock_t::time_point now)
{
    return drain_monitor_events_task (now).result ().value ();
}

task_t<std::size_t> raw_client_server_server_t::drain_monitor_events_task (
  mesh::service_liveness_registry_t::clock_t::time_point now)
{
    return _lane.run_task ([this, now] { return drain_monitor_events_owned (now); });
}

std::size_t raw_client_server_server_t::drain_monitor_events_owned (
  mesh::service_liveness_registry_t::clock_t::time_point now)
{
    static_cast<void> (now);
    std::size_t count = 0;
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
        observe_monitor_event_owned (*event);
    }
}

void raw_client_server_server_t::observe_monitor_event (const zlink::monitor_event_t &event)
{
    _lane.run_sync_result ([this, &event] { observe_monitor_event_owned (event); });
}

void raw_client_server_server_t::observe_monitor_event_owned (const zlink::monitor_event_t &event)
{
    if (!event.routing_id) {
        return;
    }
    const auto client = event.routing_id->to_bytes ();
    if (event.event == zlink::monitor_event::connection_ready) {
        trace_client_server_lazy ("server-connection-ready", [&] {
            return "channel=" + _options.descriptor.channel_name
                   + " client=" + routing_id_label (client);
        });

        // The monitor value is a ready-count, not a physical connection
        // identity.  The route id is the stable identity available at
        // this framework boundary.
        _connections.try_emplace (client, nullptr);

    } else if (event.event == zlink::monitor_event::disconnected) {
        trace_client_server_lazy ("server-disconnected", [&] {
            return "channel=" + _options.descriptor.channel_name
                   + " client=" + routing_id_label (client);
        });

        const auto found = _connections.find (client);
        if (found == _connections.end ())
            return;
        const auto connection = std::move (found->second);
        _connections.erase (found);
        if (connection)
            (void) _liveness.disconnect_owned (client, connection->connection_id);
    }
}

task_t<client_server_pump_result_t> raw_client_server_server_t::pump_one (
  mesh::service_liveness_registry_t::clock_t::time_point now,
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
    if (budget != nullptr) {
        std::size_t bytes = 0;
        for (const auto &part : received->parts ())
            bytes += part.size ();
        budget->account (bytes);
    }
    const bool is_control =
      !received->parts ().empty ()
      && is_service_control_frame (protocol::message_bytes (received->parts ().front ()));
    std::optional<result_t<messaging::envelope_header_t>> application_header;
    std::optional<messaging::envelope_header_t> rejection_context;
    if (!is_control && received->parts ().size () == 2) {
        application_header.emplace (messaging::envelope_codec_t{}.decode_header (
          received->parts ().front (),
          dispatch_options && detail::message_flow_tracer_t (*dispatch_options).flow_tracing (),
          &rejection_context));
        if (*application_header) {
            const auto &envelope = application_header->value ();
            if (envelope.channel_name == channel_name
                && ((envelope.kind == messaging::message_kind_t::request
                     && received->reply_token ())
                    || envelope.kind == messaging::message_kind_t::command)) {
                co_return co_await enqueue_application_record (
                  std::move (*received), std::move (application_header->value ()),
                  std::move (application_permit), application_records, now, dispatch_options);
            }
        }
    }
    if (application_records && !application_records->empty ())
        (void) co_await enqueue_application_records (*application_records, dispatch_options);
    if (!is_control) {
        if (application_header && !*application_header) {
            auto rejected = mesh::service_mailbox_record_t::from_received (
              channel_name, mesh::service_mailbox_domain_t::application, std::move (*received));
            const bool admitted = co_await _lane.run_task ([this, &rejected, now] {
                const auto peer = _connections.find (rejected.source_routing_id);
                if (peer == _connections.end () || !peer->second)
                    return false;
                if (detail::backend::is_route_connection (peer->second->connection_id,
                                                          rejected.route_generation ()))
                    peer->second->record_received (now);
                return true;
            });
            if (admitted && rejected.reply_token ()) {
                if (rejection_context)
                    rejected.envelope_header = std::move (*rejection_context);
                else {
                    rejected.envelope_header.channel_name = channel_name;
                    rejected.envelope_header.content_type =
                      messaging::envelope_codec_t::default_content_type;
                }
                (void) co_await reply (rejected, *application_header->error ());
            }
        }
        co_return client_server_pump_result_t::protocol_error;
    }
    co_return co_await _lane.run_task ([this, received = std::move (*received), now] () mutable {
        return process_control_received (std::move (received), now);
    });
}

std::optional<client_server_pump_result_t>
raw_client_server_server_t::consume_control (const zlink::received_t &received)
{
    if (received.parts ().empty ()
        || !is_service_control_frame (protocol::message_bytes (received.parts ().front ())))
        return std::nullopt;
    return _lane.run_sync_result ([this, &received] {
        zlink::received_t control = received;
        return process_control_received (std::move (control),
                                         mesh::service_liveness_registry_t::clock_t::now ());
    });
}

client_server_pump_result_t raw_client_server_server_t::process_control_received (
  detail::backend::raw_received_t received,
  mesh::service_liveness_registry_t::clock_t::time_point now)
{
    const auto source =
      received.routing_id () ? received.routing_id ()->to_bytes () : std::vector<std::uint8_t>{};
    try {
        const auto header =
          protocol::decode_header (protocol::message_bytes (received.parts ().front ()));
        if (header.kind == protocol::command::hello) {
            //  Spec 51 §4 (ClientServer direction): the server sends only
            //  reply, liveness, update, and reject. Admission therefore
            //  travels as the reply of the client's hello request — a hello
            //  without a request sequence cannot be answered and is a
            //  protocol error.
            if (received.parts ().size () != 1 || !received.reply_token ()) {
                return client_server_pump_result_t::protocol_error;
            }
            const auto client = protocol::decode_client_server_client_admission (
              protocol::message_bytes (received.parts ().front ()), protocol::command::hello);
            trace_client_server_lazy ("server-hello", [&] {
                return "channel=" + client.channel_name + " client=" + routing_id_label (source)
                       + " endpoint=" + _options.descriptor.advertised_endpoint;
            });
            if (client.channel_name != _options.descriptor.channel_name
                || client.security_identity != _options.descriptor.security_identity) {
                const detail::backend::raw_message_t reject_message{protocol::encode_reject (3)};
                (void) _port->reply (received, reject_message);
                return client_server_pump_result_t::infrastructure;
            }

            _connections.insert_or_assign (
              source,
              _liveness.admit_owned (
                source, detail::backend::route_connection_id (received.route_generation ()), now));

            const detail::backend::raw_message_t admit_message{
              protocol::encode_client_server_server_admission (protocol::command::admit,
                                                               _options.descriptor)};
            const auto admitted = _port->reply (received, admit_message);
            if (!admitted) {
                return client_server_pump_result_t::protocol_error;
            }
            trace_client_server_lazy ("server-admit-sent", [&] {
                return "channel=" + _options.descriptor.channel_name
                       + " client=" + routing_id_label (source)
                       + " endpoint=" + _options.descriptor.advertised_endpoint;
            });
            return client_server_pump_result_t::infrastructure;
        }
        const auto found = _connections.find (source);
        if (found == _connections.end () || !found->second)
            return client_server_pump_result_t::protocol_error;
        if (detail::backend::is_route_connection (found->second->connection_id,
                                                  received.route_generation ()))
            found->second->record_received (now);
        const auto connection = detail::backend::route_connection_id (received.route_generation ());
        if (header.kind == protocol::command::livenessProbe
            || header.kind == protocol::command::livenessAck) {
            if (received.parts ().size () != 1) {
                return client_server_pump_result_t::protocol_error;
            }
            const auto liveness =
              protocol::decode_liveness (protocol::message_bytes (received.parts ().front ()));
            if (liveness.kind == protocol::command::livenessProbe) {
                const auto acknowledged =
                  _liveness.acknowledge_probe_owned (source, connection, liveness.probe_id);
                const detail::backend::raw_message_t ack_message{
                  protocol::encode_liveness (protocol::command::livenessAck, liveness.probe_id)};
                if (!acknowledged)
                    return client_server_pump_result_t::protocol_error;
                //  A request-framed probe is acknowledged on its reply leg;
                //  a raw probe keeps the raw routed ACK.
                if (received.reply_token ()) {
                    if (!_port->reply (received, ack_message))
                        return client_server_pump_result_t::protocol_error;
                } else {
                    observe_control_submission (_port->submit_send (source, ack_message),
                                                _options.runtime_failures);
                }
            } else {
                (void) _liveness.acknowledge_owned (source, connection, liveness.probe_id, now);
            }
            return client_server_pump_result_t::infrastructure;
        }
        //  Any other service-wire command is not valid on a ClientServer
        //  connection (application records ride the channel envelope).
        return client_server_pump_result_t::protocol_error;
    }
    catch (const protocol::service_wire_error_t &) {
        return client_server_pump_result_t::protocol_error;
    }
}

task_t<client_server_pump_result_t> raw_client_server_server_t::enqueue_application_record (
  detail::backend::raw_received_t received,
  messaging::envelope_header_t envelope,
  std::shared_ptr<application_job_queue_t::permit_t> application_permit,
  std::vector<received_application_record_t> *application_records,
  mesh::service_liveness_registry_t::clock_t::time_point received_at,
  const dispatch_options_t *dispatch_options)
{
    trace_client_server_lazy ("server-received", [&] {
        return "channel=" + envelope.channel_name
               + " kind=" + std::to_string (static_cast<int> (envelope.kind))
               + " packet=" + envelope.message_name + " client="
               + routing_id_label (received.routing_id ()->to_bytes ()) + " reply_token="
               + (received.reply_token () ? std::string ("present") : std::string ("-"));
    });
    const auto route_generation = received.route_generation ();
    auto record = mesh::service_mailbox_record_t::from_received (
      envelope.channel_name, mesh::service_mailbox_domain_t::application, std::move (received));
    record.before_application_handler = [permit = application_permit] () mutable {
        if (!permit)
            return;
        permit->release_for_handler_entry ();
        permit.reset ();
    };
    record.envelope_header = std::move (envelope);
    received_application_record_t received_record{
      std::move (record), std::move (application_permit), received_at, route_generation};
    if (application_records) {
        application_records->push_back (std::move (received_record));
        co_return client_server_pump_result_t::application;
    }
    std::vector<received_application_record_t> one;
    one.push_back (std::move (received_record));
    co_return co_await enqueue_application_records (one, dispatch_options);
}

bool raw_client_server_server_t::record_application_activity_in_owner (
  const received_application_record_t &received)
{
    const auto peer = _connections.find (received.record.source_routing_id);
    if (peer == _connections.end () || !peer->second)
        return false;
    if (detail::backend::is_route_connection (peer->second->connection_id,
                                              received.route_generation))
        peer->second->record_received (received.received_at);
    return true;
}

void raw_client_server_server_t::record_application_activity (
  const std::vector<received_application_record_t> &records)
{
    _lane.run_sync_result ([this, &records] {
        for (const auto &received : records)
            (void) record_application_activity_in_owner (received);
    });
}

task_t<client_server_pump_result_t> raw_client_server_server_t::enqueue_application_records (
  std::vector<received_application_record_t> &records, const dispatch_options_t *dispatch_options)
{
    if (records.empty ())
        co_return client_server_pump_result_t::no_data;
    // Connection admission and enqueue execute in the same owner turn.
    auto results = co_await _lane.run_task ([this, &records, dispatch_options] {
        std::vector<client_server_pump_result_t> results;
        results.reserve (records.size ());
        for (auto &received : records) {
            if (!record_application_activity_in_owner (received)) {
                results.push_back (client_server_pump_result_t::protocol_error);
            } else if (_mailbox.try_enqueue (
                         std::move (received.record), [&received, dispatch_options] {
                             // From here the admitted record alone owns its permit.
                             if (received.permit)
                                 received.permit->mark_queued ();
                             if (dispatch_options) {
                                 detail::message_flow_tracer_t flow (*dispatch_options);
                                 auto &header = received.record.envelope_header;
                                 auto scope = flow_context_t::enter (
                                   header.flow_id, header.flow_origin, flow.mode (),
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
                                                       header.kind
                                                           == messaging::message_kind_t::request
                                                         ? dispatch_message_kind_t::request
                                                         : dispatch_message_kind_t::send,
                                                       header.message_name,
                                                       received.record.owner,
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
                                                       header.kind
                                                           == messaging::message_kind_t::request
                                                         ? dispatch_message_kind_t::request
                                                         : dispatch_message_kind_t::send,
                                                       header.message_name,
                                                       received.record.owner,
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
    auto result = client_server_pump_result_t::application;
    for (std::size_t index = 0; index < results.size (); ++index) {
        if (results[index] == client_server_pump_result_t::protocol_error) {
            result = client_server_pump_result_t::protocol_error;
        } else if (results[index] == client_server_pump_result_t::backpressured) {
            result = client_server_pump_result_t::backpressured;
            if (records[index].record.reply_token ()) {
                const framework_exception_t error (
                  framework_error_kind_t::shutting_down,
                  "ClientServer is shutting down and rejects application work");
                (void) co_await reply (records[index].record, error);
            }
        }
    }
    records.clear ();
    co_return result;
}

task_t<mesh::service_liveness_tick_t> raw_client_server_server_t::tick_liveness (
  mesh::service_liveness_registry_t::clock_t::time_point now)
{
    return _lane.run_task ([this, now] { return tick_liveness_owned (now); });
}

mesh::service_liveness_tick_t raw_client_server_server_t::tick_liveness_owned (
  mesh::service_liveness_registry_t::clock_t::time_point now)
{
    auto tick = _liveness.tick_owned (now);
    send_descriptor_update_owned ();
    if (_port) {
        for (const auto &probe : tick.probes) {
            const detail::backend::raw_message_t message{
              protocol::encode_liveness (protocol::command::livenessProbe, probe.probe_id)};
            observe_control_submission (_port->submit_send (probe.node_routing_id, message),
                                        _options.runtime_failures);
        }
    }
    return tick;
}

void raw_client_server_server_t::send_descriptor_update_owned ()
{
    if (_descriptor_update_pending) {
        _descriptor_update_pending = false;
        if (_port) {
            const detail::backend::raw_message_t update{
              protocol::encode_client_server_server_admission (protocol::command::update,
                                                               _options.descriptor)};
            for (const auto &[client, connection] : _connections)
                if (connection)
                    observe_control_submission (_port->submit_send (client, update),
                                                _options.runtime_failures);
        }
    }
}

std::optional<mesh::service_liveness_registry_t::clock_t::time_point>
raw_client_server_server_t::advance_liveness (
  mesh::service_liveness_registry_t::clock_t::time_point now)
{
    return _lane.run_sync_result ([this, now] {
        (void) tick_liveness_owned (now);
        return next_liveness_activity_owned ();
    });
}

std::optional<mesh::service_liveness_registry_t::clock_t::time_point>
raw_client_server_server_t::next_liveness_activity ()
{
    return _lane.run_sync_result ([this] { return next_liveness_activity_owned (); });
}

task_t<std::optional<mesh::service_liveness_registry_t::clock_t::time_point>>
raw_client_server_server_t::next_liveness_activity_task () const
{
    return _lane.run_task ([this] { return next_liveness_activity_owned (); });
}

std::optional<mesh::service_liveness_registry_t::clock_t::time_point>
raw_client_server_server_t::next_liveness_activity_owned () const
{
    return _liveness.next_activity_owned ();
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
    const auto port = _port;
    if (!port)
        co_return false;
    zlink::framework::detail::channel_reply_writer_t writer;
    auto header = writer.create_reply_header (messaging::message_kind_t::response,
                                              request_header.channel_name, request_header);
    header.content_type = std::move (content_type);
    auto parts = std::move (writer.reply_raw_envelope (header, std::move (body))).take_items ();
    const auto delivered =
      port->reply (request.source_rid (), *request.reply_token (), std::move (parts));
    trace_client_server_lazy ("server-reply", [&] {
        return "channel=" + request_header.channel_name + " packet=" + request_header.message_name
               + " client=" + routing_id_label (request.source_routing_id) + " reply_token="
               + (request.reply_token () ? std::string ("present") : std::string ("-"))
               + " delivered=" + (delivered ? "true" : "false");
    });
    co_return delivered;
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
    const auto port = _port;
    if (!port)
        co_return false;
    zlink::framework::detail::channel_reply_writer_t writer;
    auto header = writer.create_error_header (decoded_header.channel_name, decoded_header, error);
    //  The error reply body is the JSON literal `null`, matching the other
    //  language runtimes' error envelope emission.
    auto parts = envelope_wire_parts (writer.reply_raw_envelope (
      header, zlink::message_t::from (std::vector<std::uint8_t>{'n', 'u', 'l', 'l'})));
    co_return port->reply (request.source_rid (), *request.reply_token (), parts);
}

bool raw_client_server_server_t::byte_vector_less_t::operator() (
  const std::vector<std::uint8_t> &left, const std::vector<std::uint8_t> &right) const noexcept
{
    return std::lexicographical_compare (left.begin (), left.end (), right.begin (), right.end ());
}

// Completed admission/probe request replies parked by the asynchronous
// completion callbacks until the pump loop applies them. The callbacks
// capture only this shared state (never the owning client). Client close seals
// and drains its lane before releasing ownership; late posts are rejected.
struct raw_client_server_client_t::control_reply_state_t
{
    /* Spec 51 §4 physical-connection replacement: a late event from a
     * previous pair must not alter the new connection's admission or
     * liveness. Each parked completion therefore carries the connection
     * identity its request was started on; apply discards a mismatch. */
    struct parked_reply_t
    {
        std::vector<std::uint8_t> connection;
        std::uint64_t connection_generation = 0;
        detail::backend::raw_request_completion_t completion;
    };

    runtime::state_lane_t lane;
    bool admission_in_flight = false;
    std::optional<parked_reply_t> admission;
    std::vector<std::pair<std::uint64_t, parked_reply_t>> probes;
};

raw_client_server_client_t::raw_client_server_client_t (raw_client_server_client_options_t options,
                                                        std::shared_ptr<zlink::context_t> context) :
    _options (std::move (options)),
    _context (context ? std::move (context) : std::make_shared<zlink::context_t> ()),
    _liveness (_lane),
    _control_replies (std::make_shared<control_reply_state_t> ())
{
    if (!_options.runtime_failures)
        throw std::invalid_argument ("A host runtime failure collector is required");
    if (_options.client_routing_id.empty () || _options.admission.channel_name.empty ()
        || _options.expected_server.advertised_endpoint.empty ()) {
        throw std::invalid_argument (
          "ClientServer client identity, channel and endpoint are required");
    }
}

raw_client_server_client_t::~raw_client_server_client_t () noexcept
{
    if (!_options.runtime_failures->capture ([&] { close (); })) {
        _options.runtime_failures->retain (
          [context = std::move (_context), socket_mutex = std::move (_socket_mutex),
           socket = std::move (_dealer), poller = _monitor_poller, monitor = std::move (_monitor),
           port = std::move (_port)] () mutable {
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
    std::unique_ptr<zlink::dealer_socket_t> dealer;
    std::unique_ptr<zlink::socket_monitor_t> monitor;
    decltype (_port) port;
    zlink::poller_t *monitor_poller = nullptr;
    const bool starting = co_await _lane.run_task ([&] {
        if (_port) {
            return false;
        }
        if (_closed) {
            throw std::logic_error ("ClientServer client cannot restart after close");
        }
        dealer = std::make_unique<zlink::dealer_socket_t> (*_context);
        dealer->options ().linger (std::chrono::milliseconds (0));
        dealer->options ().max_message_size (
          zlink::byte_size_t::bytes (_options.admission.effective_max_message_bytes));
        trace_client_server_lazy ("client-socket-options", [&] {
            return "endpoint=" + _options.expected_server.advertised_endpoint
                   + " max_message_bytes="
                   + std::to_string (dealer->options ().max_message_size ().bytes ());
        });
        dealer->set_routing_id (zlink::routing_id_t::from (_options.client_routing_id));
        monitor = std::make_unique<zlink::socket_monitor_t> (dealer->monitor_open (
          zlink::monitor_event::connection_ready | zlink::monitor_event::disconnected));
        dealer->connect (_options.expected_server.advertised_endpoint);
        return true;
    });
    if (!starting)
        co_return;
    const auto register_transport = [&] {
        // Monitor events wake the transport poller's owner; drains read them without waiting.
        if (_options.transport_poller) {
            _options.transport_poller->add (*monitor, zlink::poll_event_flag_t::pollin,
                                            _options.transport_monitor_slot);
            monitor_poller = _options.transport_poller;
        }
        port = std::make_shared<detail::backend::raw_dealer_port_t> (
          *dealer, _socket_mutex, _options.transport_poller, _options.transport_poller_slot, &_lane,
          _options.control_reply_parked);
    };
    if (transport_turn)
        co_await transport_turn (register_transport);
    else
        register_transport ();
    co_await _lane.run_task ([&] {
        _port = std::move (port);
        _monitor = std::move (monitor);
        _monitor_poller = monitor_poller;
        _dealer = std::move (dealer);
        return true;
    });
}

void raw_client_server_client_t::close ()
{
    close_task ().result ().value ();
}

task_t<void> raw_client_server_client_t::close_task (transport_turn_t transport_turn)
{
    std::tuple<decltype (_port), zlink::poller_t *, decltype (_monitor), decltype (_dealer)>
      resources;
    co_await _lane.run_task ([this, &resources] {
        resources = std::tuple{std::move (_port), std::exchange (_monitor_poller, nullptr),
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
        std::tie (_port, _monitor_poller, _monitor, _dealer) = std::move (resources);
        if (!failure) {
            _ready = false;
            _closed = true;
        }
        return true;
    });
    co_await _control_replies->lane.close_async ();
    if (failure)
        std::rethrow_exception (failure);
}
bool raw_client_server_client_t::ready () const
{
    return _lane.run_checked ([this] { return _ready; }).get ();
}

task_t<bool> raw_client_server_client_t::ready_task () const
{
    return _lane.run_task ([this] { return _ready; });
}

bool raw_client_server_client_t::selectable_owned () const noexcept
{
    return _ready && _options.expected_server.state == mesh::service_node_state_t::serving;
}

task_t<raw_client_server_client_t::pump_status_t>
raw_client_server_client_t::pump_status_task () const
{
    return _lane.run_task ([this] {
        auto next = _liveness.next_activity_owned ();
        const auto request_visit = _port ? _port->next_request_deadline () : std::nullopt;
        if (request_visit && (!next || *request_visit < *next))
            next = request_visit;
        return pump_status_t{selectable_owned (), next};
    });
}

task_t<raw_client_server_client_t::snapshot_status_t>
raw_client_server_client_t::snapshot_status_task () const
{
    return _lane.run_task ([this] {
        snapshot_status_t status{_ready, !_closed && static_cast<bool> (_dealer), std::nullopt,
                                 _options.expected_server.state};
        // A manual connection learns its Server RID on the first accepted admission.
        const auto &rid = _options.expected_server.server_routing_id;
        if (!rid.empty ())
            status.server_rid = zlink::routing_id_t::from (rid);
        return status;
    });
}

task_t<std::size_t> raw_client_server_client_t::drain_monitor_events (
  mesh::service_liveness_registry_t::clock_t::time_point now)
{
    static_cast<void> (now);
    std::size_t count = 0;
    for (;;) {
        const auto event_and_port = co_await _lane.run_task ([this] {
            std::pair<std::optional<zlink::monitor_event_t>,
                      std::shared_ptr<detail::backend::raw_dealer_port_t>>
              value;
            if (_monitor && _monitor->valid ()) {
                value.first = _monitor->recv (zlink::recv_flags_t::dontwait);
                value.second = _port;
            }
            return value;
        });
        const auto &event = event_and_port.first;
        const auto &port = event_and_port.second;
        if (!event) {
            co_return count;
        }
        ++count;
        trace_client_server_lazy ("client-monitor-event", [&] {
            return "event=" + std::to_string (static_cast<int> (event->event))
                   + " value=" + std::to_string (event->value) + " local=" + event->local_addr
                   + " remote=" + event->remote_addr;
        });
        if (event->event == zlink::monitor_event::connection_ready) {
            trace_client_server_lazy ("client-connection-ready", [&] {
                return "endpoint=" + _options.expected_server.advertised_endpoint
                       + " channel=" + _options.admission.channel_name + " client="
                       + routing_id_label (_options.admission.channel_name.empty ()
                                             ? std::vector<std::uint8_t>{}
                                             : _options.client_routing_id);
            });
            co_await _lane.run_task ([this] {
                _connection_id = liveness_connection_identity (_options.expected_server);
                ++_connection_generation;
                _ready = false;
                return true;
            });
            if (port) {
                //  Spec 51 §4 (ClientServer direction): hello starts as a
                //  Core dealer request; the admit/reject decision arrives
                //  only as that request's reply.
                co_await begin_admission_request (port);
            }
        } else if (event->event == zlink::monitor_event::disconnected) {
            trace_client_server_lazy ("client-disconnected", [&] {
                return "endpoint=" + _options.expected_server.advertised_endpoint
                       + " channel=" + _options.admission.channel_name
                       + " client=" + routing_id_label (_options.client_routing_id);
            });
            bool current = false;
            std::vector<std::uint8_t> connection;
            current = co_await _lane.run_task ([this, &connection] {
                connection = liveness_connection_identity (_options.expected_server);
                const auto current = _connection_id == connection;
                if (current) {
                    _ready = false;
                    _connection_id.clear ();
                    _liveness_connection.reset ();
                    ++_connection_generation;
                }
                return current;
            });
            if (current) {
                (void) co_await _lane.run_task ([this, &connection] {
                    return _liveness.disconnect_owned (_options.expected_server.server_routing_id,
                                                       connection);
                });
            }
        }
    }
}

task_t<client_server_pump_result_t>
raw_client_server_client_t::pump_one (mesh::service_liveness_registry_t::clock_t::time_point now)
{
    const auto port = co_await _lane.run_task ([this] {
        _last_pump_bytes = 0;
        return _port;
    });
    if (!port) {
        co_return client_server_pump_result_t::no_data;
    }
    if (co_await apply_pending_control_replies (now)) {
        co_return client_server_pump_result_t::infrastructure;
    }
    const auto received = port->try_receive ();
    if (!received) {
        co_return client_server_pump_result_t::no_data;
    }
    co_await _lane.run_task ([this, &received, now] {
        if (_liveness_connection)
            _liveness_connection->record_received (now);
        for (const auto &part : *received)
            _last_pump_bytes += part.size ();
        return true;
    });
    if (received->empty ()) {
        co_return client_server_pump_result_t::protocol_error;
    }
    try {
        const auto header = protocol::decode_header (received->front ());
        if (header.kind == protocol::command::admit || header.kind == protocol::command::update) {
            if (received->size () != 1) {
                co_return client_server_pump_result_t::protocol_error;
            }
            co_return co_await accept_server_admission (received->front (), header.kind, now);
        }
        if (header.kind == protocol::command::reject) {
            (void) protocol::decode_reject (received->front ());
            co_await _lane.run_task ([this] {
                _ready = false;
                return true;
            });
            co_return client_server_pump_result_t::infrastructure;
        }
        if (header.kind == protocol::command::livenessProbe
            || header.kind == protocol::command::livenessAck) {
            if (received->size () != 1) {
                co_return client_server_pump_result_t::protocol_error;
            }
            const auto connection = co_await _lane.run_task ([this] { return _connection_id; });
            const auto liveness = protocol::decode_liveness (received->front ());
            if (liveness.kind == protocol::command::livenessProbe) {
                const auto acknowledged = co_await _lane.run_task ([this, &connection, &liveness] {
                    return _liveness.acknowledge_probe_owned (
                      _options.expected_server.server_routing_id, connection, liveness.probe_id);
                });
                const detail::backend::raw_message_t ack_message{
                  protocol::encode_liveness (protocol::command::livenessAck, liveness.probe_id)};
                if (!acknowledged)
                    co_return client_server_pump_result_t::protocol_error;
                const auto ack_sent = co_await port->send (ack_message);
                if (!ack_sent) {
                    co_return client_server_pump_result_t::protocol_error;
                }
            } else {
                (void) co_await _lane.run_task ([this, &connection, &liveness, now] {
                    return _liveness.acknowledge_owned (_options.expected_server.server_routing_id,
                                                        connection, liveness.probe_id, now);
                });
            }
            co_return client_server_pump_result_t::infrastructure;
        }
        co_return client_server_pump_result_t::protocol_error;
    }
    catch (const protocol::service_wire_error_t &) {
        co_return client_server_pump_result_t::protocol_error;
    }
}

task_t<mesh::service_liveness_tick_t> raw_client_server_client_t::tick_liveness (
  mesh::service_liveness_registry_t::clock_t::time_point now)
{
    const auto result = co_await _lane.run_task ([this, now] {
        if (_port) {
            const auto visit = _port->next_request_deadline ();
            if (visit && *visit <= now)
                (void) _port->expire_requests (now);
        }
        return _liveness.tick_owned (now);
    });
    const auto port = co_await _lane.run_task ([this] { return _port; });
    if (port) {
        for (const auto &probe : result.probes) {
            //  Spec 51 §4 (ClientServer direction): the client-initiated
            //  probe rides the Core dealer request envelope; its ACK is the
            //  matching reply.
            co_await begin_probe_request (port, probe.probe_id);
        }
    }
    if (!result.timed_out_nodes.empty ()) {
        co_await _lane.run_task ([this] {
            _ready = false;
            return true;
        });
    }
    co_return result;
}

task_t<client_server_pump_result_t> raw_client_server_client_t::accept_server_admission (
  const detail::backend::raw_bytes_t &frame,
  protocol::command kind,
  mesh::service_liveness_registry_t::clock_t::time_point now)
{
    const auto server = protocol::decode_client_server_server_admission (frame, kind);
    const auto state = co_await _lane.run_task ([this, &server] {
        struct state_t
        {
            std::vector<std::uint8_t> connection;
            bool invalid = false;
            bool ready = false;
        } value;
        const auto identity_is_not_pinned = _options.expected_server.server_routing_id.empty ()
                                            && _options.expected_server.lifecycle_generation == 0;
        value.invalid =
          server.channel_name != _options.expected_server.channel_name
          || (!identity_is_not_pinned
              && (server.server_routing_id != _options.expected_server.server_routing_id
                  || server.lifecycle_generation != _options.expected_server.lifecycle_generation))
          || server.security_identity != _options.expected_server.security_identity
          || server.advertised_endpoint != _options.expected_server.advertised_endpoint
          || server.descriptor_revision < _options.expected_server.descriptor_revision
          || server.server_routing_id.empty () || server.lifecycle_generation == 0
          || _connection_id.empty ();
        if (!value.invalid) {
            _options.expected_server = server;
            _ready = true;
            value.ready = _ready;
            value.connection = _connection_id;
        }
        return value;
    });
    if (state.invalid)
        co_return client_server_pump_result_t::protocol_error;
    trace_client_server_lazy ("client-admitted", [&] {
        return "endpoint=" + server.advertised_endpoint + " channel=" + server.channel_name
               + " client=" + routing_id_label (_options.client_routing_id)
               + " ready=" + (state.ready ? "true" : "false");
    });
    co_await _lane.run_task ([this, &server, &state, now] {
        _liveness_connection =
          _liveness.admit_owned (server.server_routing_id, state.connection, now);
        _liveness_connection->record_received (now);
        return true;
    });
    co_return client_server_pump_result_t::infrastructure;
}

task_t<void> raw_client_server_client_t::begin_admission_request (
  const std::shared_ptr<detail::backend::raw_dealer_port_t> &port)
{
    const auto replies = _control_replies;
    const auto admitted = co_await replies->lane.run_task ([replies] {
        if (replies->admission_in_flight)
            return false;
        replies->admission_in_flight = true;
        return true;
    });
    if (!admitted)
        co_return;
    const auto state = co_await _lane.run_task ([this] {
        struct state_t
        {
            protocol::client_server_client_admission_t admission;
            std::vector<std::uint8_t> connection;
            std::uint64_t connection_generation = 0;
        } value;
        value.admission = _options.admission;
        value.connection = _connection_id;
        value.connection_generation = _connection_generation;
        return value;
    });
    auto admission = state.admission;
    auto connection = state.connection;
    const auto connection_generation = state.connection_generation;
    if (connection.empty ()) {
        co_await replies->lane.run_task ([replies] {
            replies->admission_in_flight = false;
            return true;
        });
        co_return;
    }
    trace_client_server_lazy ("client-admission-request",
                              [&] { return "channel=" + admission.channel_name; });
    detail::backend::raw_message_t hello_message{
      protocol::encode_client_server_client_admission (protocol::command::hello, admission)};
    auto running = std::make_shared<task_t<detail::backend::raw_request_completion_t>> (
      request_control_record (port, std::move (hello_message), client_server_admission_timeout));
    detail::observe_task_completion (
      *running, [state = replies, running, connection, connection_generation,
                 parked = _options.control_reply_parked] (
                  const result_t<detail::backend::raw_request_completion_t> &settled) {
          trace_client_server_lazy ("client-admission-complete", [&] {
              return std::string ("settled=") + (settled ? "true" : "false")
                     + (settled ? " result="
                                    + std::to_string (static_cast<int> (settled.value ().terminal))
                                    + " parts=" + std::to_string (settled.value ().parts.size ())
                                : std::string ());
          });
          (void) state->lane.try_post ([state, connection, connection_generation, settled, parked] {
              state->admission_in_flight = false;
              if (settled) {
                  state->admission.emplace (control_reply_state_t::parked_reply_t{
                    connection, connection_generation, settled.value ()});
              } else {
                  state->admission.emplace (control_reply_state_t::parked_reply_t{
                    connection, connection_generation,
                    detail::backend::raw_request_completion_t{
                      zlink::request_result_t::internal_error, {}}});
              }
              if (parked)
                  parked ();
          });
      });
}

task_t<void> raw_client_server_client_t::begin_probe_request (
  const std::shared_ptr<detail::backend::raw_dealer_port_t> &port, std::uint64_t probe_id)
{
    const auto state = co_await _lane.run_task (
      [this] { return std::tuple{_connection_id, _connection_generation, _liveness_connection}; });
    const auto &connection = std::get<0> (state);
    const auto connection_generation = std::get<1> (state);
    if (connection.empty ())
        co_return;
    detail::backend::raw_message_t probe_message{
      protocol::encode_liveness (protocol::command::livenessProbe, probe_id)};
    auto running =
      std::make_shared<task_t<detail::backend::raw_request_completion_t>> (request_control_record (
        port, std::move (probe_message), client_server_probe_request_timeout, std::get<2> (state)));
    detail::observe_task_completion (
      *running, [state = _control_replies, running, probe_id, connection, connection_generation,
                 parked = _options.control_reply_parked] (
                  const result_t<detail::backend::raw_request_completion_t> &settled) {
          if (!settled)
              return;
          (void) state->lane.try_post (
            [state, probe_id, connection, connection_generation, settled, parked] {
                state->probes.emplace_back (
                  probe_id, control_reply_state_t::parked_reply_t{connection, connection_generation,
                                                                  settled.value ()});
                if (parked)
                    parked ();
            });
      });
}

task_t<bool> raw_client_server_client_t::apply_pending_control_replies (
  mesh::service_liveness_registry_t::clock_t::time_point now)
{
    const auto replies = _control_replies;
    auto pending = co_await replies->lane.run_task ([replies] {
        std::pair<std::optional<control_reply_state_t::parked_reply_t>,
                  std::vector<std::pair<std::uint64_t, control_reply_state_t::parked_reply_t>>>
          value;
        value.first.swap (replies->admission);
        value.second.swap (replies->probes);
        return value;
    });
    auto admission = std::move (pending.first);
    auto probes = std::move (pending.second);
    const auto current = co_await _lane.run_task (
      [this] { return std::pair{_connection_id, _connection_generation}; });
    const auto &current_connection = current.first;
    const auto current_generation = current.second;
    bool progressed = false;
    if (admission) {
        progressed = true;
        const bool stale = admission->connection != current_connection
                           || admission->connection_generation != current_generation;
        const auto &completion = admission->completion;
        if (stale) {
            //  Spec 51 §4: a late admission reply from a previous physical
            //  pair cannot admit or reject the current connection.
            trace_client_server_lazy ("client-admission-stale-discard", [&] {
                return "channel=" + _options.admission.channel_name
                       + " result=" + std::to_string (static_cast<int> (completion.terminal));
            });
            //  The current (new) connection still needs its own admission.
            const auto retry_state = co_await _lane.run_task ([this] {
                std::pair<bool, std::shared_ptr<detail::backend::raw_dealer_port_t>> value;
                value.first = !_closed && !_ready && !_connection_id.empty ();
                if (value.first)
                    value.second = _port;
                return value;
            });
            const auto request = retry_state.first;
            const auto &port = retry_state.second;
            if (request && port)
                co_await begin_admission_request (port);
        } else if (completion.terminal == zlink::request_result_t::ok
                   && completion.parts.size () == 1) {
            try {
                const auto header =
                  protocol::decode_header (protocol::message_bytes (completion.parts.front ()));
                if (header.kind == protocol::command::admit) {
                    (void) co_await accept_server_admission (completion.parts.front ().to_bytes (),
                                                             header.kind, now);
                } else if (header.kind == protocol::command::reject) {
                    (void) protocol::decode_reject (
                      protocol::message_bytes (completion.parts.front ()));
                    co_await _lane.run_task ([this] {
                        _ready = false;
                        return true;
                    });
                } else {
                    trace_client_server ("client-admission-invalid-reply");
                }
            }
            catch (const protocol::service_wire_error_t &) {
                trace_client_server ("client-admission-malformed-reply");
            }
        } else {
            //  The request failed or timed out. Retry while the physical
            //  connection is still current and admission has not happened.
            const auto retry_state = co_await _lane.run_task ([this] {
                std::pair<bool, std::shared_ptr<detail::backend::raw_dealer_port_t>> value;
                value.first = !_closed && !_ready && !_connection_id.empty ();
                if (value.first)
                    value.second = _port;
                return value;
            });
            const auto retry = retry_state.first;
            const auto &port = retry_state.second;
            if (retry && port)
                co_await begin_admission_request (port);
        }
    }
    for (const auto &probe : probes) {
        progressed = true;
        if (probe.second.connection != current_connection
            || probe.second.connection_generation != current_generation) {
            //  Spec 51 §4/§5: a probe ACK from a previous physical pair
            //  cannot extend the new connection's liveness deadline.
            trace_client_server_lazy ("client-probe-stale-discard",
                                      [&] { return "probe=" + std::to_string (probe.first); });
            continue;
        }
        const auto &completion = probe.second.completion;
        if (completion.terminal != zlink::request_result_t::ok || completion.parts.size () != 1) {
            continue;
        }
        try {
            const auto liveness =
              protocol::decode_liveness (protocol::message_bytes (completion.parts.front ()));
            if (liveness.kind != protocol::command::livenessAck
                || liveness.probe_id != probe.first) {
                continue;
            }
            (void) co_await _lane.run_task ([this, &current_connection, &liveness, now] {
                return _liveness.acknowledge_owned (_options.expected_server.server_routing_id,
                                                    current_connection, liveness.probe_id, now);
            });
        }
        catch (const protocol::service_wire_error_t &) {
            trace_client_server ("client-probe-malformed-reply");
        }
    }
    co_return progressed;
}

task_t<zlink::submit_result_t>
raw_client_server_client_t::send (const protocol::application_payload_t &payload,
                                  std::map<std::string, std::string> metadata)
{
    return send (payload.packet_name (), payload.content_type (),
                 zlink::message_t::from (payload.payload_bytes ()), std::move (metadata));
}

task_t<zlink::submit_result_t>
raw_client_server_client_t::send (std::string packet_name,
                                  std::string content_type,
                                  zlink::message_t body,
                                  std::map<std::string, std::string> metadata)
{
    const auto state = co_await _lane.run_task ([this] {
        struct state_t
        {
            std::shared_ptr<detail::backend::raw_dealer_port_t> port;
            std::string channel;
            bool ready = false;
        } value;
        value.ready = selectable_owned ();
        if (value.ready) {
            value.port = _port;
            value.channel = _options.admission.channel_name;
        }
        return value;
    });
    const auto &port = state.port;
    const auto &channel = state.channel;
    const auto ready = state.ready;
    if (!ready)
        co_return zlink::submit_result_t::not_connected;
    //  A ClientServer one-way rides the channel envelope as a Command
    //  record; per the shared dialect a Command carries no correlation id.
    messaging::envelope_header_t header;
    header.kind = messaging::message_kind_t::command;
    header.channel_name = channel;
    header.message_name = packet_name;
    header.content_type = content_type;
    header.metadata = std::move (metadata);
    auto wire =
      std::move (messaging::envelope_codec_t{}.encode_raw_body_parts (header, std::move (body)))
        .take_items ();
    trace_client_server_lazy ("client-send-wire", [&] {
        return "channel=" + channel + " packet=" + packet_name
               + " payload_bytes=" + std::to_string (wire[1].size ())
               + " wire_bytes=" + std::to_string (raw_message_bytes (wire));
    });
    if (!port)
        co_return zlink::submit_result_t::terminated;
    const auto submitted = co_await port->send_result (std::move (wire));
    trace_client_server_lazy ("client-send-result", [&] {
        return "channel=" + channel + " packet=" + packet_name
               + " submitted=" + std::to_string (static_cast<int> (submitted));
    });
    co_return submitted;
}

request_task_t<client_server_request_completion_t>
raw_client_server_client_t::request (const protocol::application_payload_t &payload,
                                     std::chrono::milliseconds timeout,
                                     std::map<std::string, std::string> metadata)
{
    return request (payload.packet_name (), payload.content_type (),
                    zlink::message_t::from (payload.payload_bytes ()), timeout,
                    std::move (metadata));
}

request_task_t<client_server_request_completion_t>
raw_client_server_client_t::request (std::string packet_name,
                                     std::string content_type,
                                     zlink::message_t body,
                                     std::chrono::milliseconds timeout,
                                     std::map<std::string, std::string> metadata)
{
    if (timeout <= std::chrono::milliseconds::zero ()) {
        throw std::invalid_argument ("ClientServer request timeout must be positive");
    }
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    const auto state = co_await _lane.run_task ([this] {
        struct state_t
        {
            std::shared_ptr<detail::backend::raw_dealer_port_t> port;
            std::string channel;
            bool ready = false;
            mesh::service_liveness_registry_t::connection_t admission;
        } value;
        value.ready = selectable_owned () && static_cast<bool> (_port);
        if (value.ready) {
            value.port = _port;
            value.channel = _options.admission.channel_name;
            value.admission = _liveness_connection;
        }
        return value;
    });
    const auto &port = state.port;
    const auto &channel = state.channel;
    const auto ready = state.ready;
    if (!ready)
        co_return request_failed_before_admission (
          foundation::operation_terminal_t::transport_failed);
    //  A ClientServer request rides the channel envelope as a Request
    //  record with a required correlation id; the deadline mirrors the
    //  caller timeout like the other language runtimes.
    messaging::client_call_codec_t codec;
    auto header =
      codec.create_envelope (messaging::message_kind_t::request, channel, packet_name, timeout);
    header.content_type = content_type;
    header.metadata = std::move (metadata);
    const auto correlation_id = header.correlation_id;
    trace_client_server_lazy ("client-request-submit", [&] {
        return "channel=" + channel + " correlation=" + correlation_id;
    });
    auto wire =
      std::move (messaging::envelope_codec_t{}.encode_raw_body_parts (header, std::move (body)))
        .take_items ();
    trace_client_server_lazy ("client-request-wire", [&] {
        return "channel=" + channel + " correlation=" + correlation_id + " packet=" + packet_name
               + " payload_bytes=" + std::to_string (wire[1].size ())
               + " wire_bytes=" + std::to_string (raw_message_bytes (wire));
    });
    pending_request_guard_t pending_request (_pending_requests);
    const auto remaining =
      std::chrono::ceil<std::chrono::milliseconds> (deadline - std::chrono::steady_clock::now ());
    if (remaining <= std::chrono::milliseconds::zero ())
        co_return request_failed_before_admission (foundation::operation_terminal_t::timed_out);
    auto admitted = co_await detail::request_admission_source_t{};
    auto completion =
      co_await port->request (std::move (wire), remaining, state.admission, admitted, deadline);
    trace_client_server_lazy ("client-request-complete", [&] {
        return "channel=" + channel + " correlation=" + correlation_id
               + " result=" + std::to_string (static_cast<int> (completion.terminal))
               + " parts=" + std::to_string (completion.parts.size ());
    });
    if (completion.terminal != zlink::request_result_t::ok) {
        if (const auto terminal =
              messaging::request_failure_mapper_t{}.transport_terminal (completion.terminal)) {
            co_return client_server_request_completion_t{*terminal};
        }
        throw messaging::map_request_result_exception (completion.terminal, "ClientServer request");
    }
    //  Spec 32-framework-error-model:91-92 — a malformed ClientServer reply
    //  is ProtocolError, not a transport failure; report it as a completed
    //  terminal carrying the protocol_error code for the consumer's mapper.
    const auto protocol_failure = [] (std::string message) {
        client_server_request_completion_t failure{foundation::operation_terminal_t::completed};
        failure.error_code = "protocol_error";
        failure.error_message = std::move (message);
        return failure;
    };
    auto &parts = completion.parts;
    if (parts.size () != 2) {
        co_return protocol_failure ("ClientServer reply has an invalid part count");
    }
    const auto reply_header = messaging::envelope_codec_t{}.decode_header (parts.front (), false);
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
    if (reply.kind != messaging::message_kind_t::response
        || reply.correlation_id != correlation_id) {
        co_return protocol_failure ("ClientServer reply kind or correlation does not match");
    }
    client_server_request_completion_t success{foundation::operation_terminal_t::completed};
    success.content_type = reply.content_type;
    success.payload = std::move (parts[1]);
    co_return success;
}

std::size_t raw_client_server_client_t::pending_request_count () const noexcept
{
    return _pending_requests.load (std::memory_order_relaxed);
}

task_t<std::size_t> raw_client_server_client_t::last_pump_bytes_task () const
{
    return _lane.run_task ([this] { return _last_pump_bytes; });
}

} // namespace zlink::framework::runtime::client_server
