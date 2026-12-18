/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/channels/channel_outbound_exchange.hpp"
#include "runtime/backend/raw_dealer_port.hpp"
#include "runtime/eventing/runtime_wake_timer.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"

#include "runtime/channels/channel_runtime_manager.hpp"
#include "runtime/channels/channel_socket_options.hpp"
#include "runtime/channels/socket_monitor_event.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include "runtime/transport/listener_identity.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/protocol/record_envelope.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"

#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Messaging/request_result.hpp>
#include <zlink/Contracts/Messaging/subscription_event.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/pubsub_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/results.hpp>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <thread>
#include <utility>

namespace zlink::framework::detail
{

namespace
{

const channel_capability_snapshot_t *client_capability (const channel_runtime_state_t &state,
                                                        const std::string &channel_name)
{
    const auto found = state.channels.find (channel_name);
    if (found == state.channels.end ()) {
        return nullptr;
    }
    return &found->second.client;
}

const channel_capability_snapshot_t *publisher_capability (const channel_runtime_state_t &state,
                                                           const std::string &channel_name)
{
    const auto found = state.channels.find (channel_name);
    if (found == state.channels.end ()) {
        return nullptr;
    }
    return &found->second.publisher;
}

bool has_connection (const channel_capability_snapshot_t *capability)
{
    return capability != nullptr && capability->enabled
           && (capability->discovery || !capability->bind_endpoints.empty ()
               || !capability->connect_endpoints.empty ());
}

bool exceeds_configured_max_message_size (const runtime::messaging::message_parts_t &parts,
                                          const channel_capability_snapshot_t &capability) noexcept
{
    if (!capability.max_message_size) {
        return false;
    }
    const auto limit = capability.max_message_size->bytes ();
    if (limit <= 0) {
        return false;
    }
    const auto &items = parts.items ();
    return std::any_of (items.begin (), items.end (), [limit] (const zlink::message_t &part) {
        return static_cast<std::int64_t> (part.size ()) > limit;
    });
}

bool can_wait_for_client_endpoint (const std::shared_ptr<channel_runtime_state_t> &state,
                                   const channel_capability_snapshot_t *capability)
{
    if (capability == nullptr || !capability->enabled) {
        return false;
    }
    if (!capability->bind_endpoints.empty () || !capability->connect_endpoints.empty ()) {
        return true;
    }
    if (!capability->discovery) {
        return false;
    }
    return state->lane.run_sync ([&] { return state->auto_connect_active; });
}

std::optional<channel_runtime_state_t::client_server_send_t>
client_server_sender (const std::shared_ptr<channel_runtime_state_t> &state,
                      const std::string &channel_name)
{
    const auto index =
      std::atomic_load_explicit (&state->channel_transports, std::memory_order_acquire);
    const auto found = index->client_server_senders.find (channel_name);
    return found == index->client_server_senders.end ()
             ? std::nullopt
             : std::optional<channel_runtime_state_t::client_server_send_t> (found->second);
}

std::optional<channel_runtime_state_t::client_server_request_t>
client_server_requester (const std::shared_ptr<channel_runtime_state_t> &state,
                         const std::string &channel_name)
{
    const auto index =
      std::atomic_load_explicit (&state->channel_transports, std::memory_order_acquire);
    const auto found = index->client_server_requesters.find (channel_name);
    return found == index->client_server_requesters.end ()
             ? std::nullopt
             : std::optional<channel_runtime_state_t::client_server_request_t> (found->second);
}

std::optional<channel_runtime_state_t::fanout_publish_t>
fanout_publisher (const std::shared_ptr<channel_runtime_state_t> &state,
                  const std::string &channel_name)
{
    return state->lane.run_sync ([&] {
        const auto found = state->fanout_publishers.find (channel_name);
        return found == state->fanout_publishers.end ()
                 ? std::nullopt
                 : std::optional<channel_runtime_state_t::fanout_publish_t> (found->second);
    });
}

runtime::messaging::message_parts_t
encode_channel_payload_parts (runtime::messaging::envelope_header_t header,
                              std::type_index,
                              const message_bus_t::payload_encoder_t &encode_payload,
                              serializer_registry_t &serializers)
{
    auto serialized = encode_payload (serializers);
    header.content_type = std::move (serialized.content_type);
    runtime::messaging::envelope_codec_t envelope;
    return envelope.encode_raw_body_parts (header,
                                           detail::encoded_payload_to_raw (serialized.payload));
}

// The binding typed result owns the classification; errno only details the
// same failure (Core errors §Result와 errno 대응), so it is never consulted here.
// Callers retain the active exception until the nested fallback captures it.
std::exception_ptr map_native_exception (bool classic_publish = false)
{
    const char *message = "channel operation failed";
    try {
        throw;
    }
    catch (const std::exception &error) {
        if (detail::is_cancellation_exception (error))
            return std::current_exception ();
        if (dynamic_cast<const framework_exception_t *> (&error) != nullptr) {
            return std::current_exception ();
        }
        if (const auto *request_error = dynamic_cast<const zlink::request_error_t *> (&error);
            request_error != nullptr) {
            return std::make_exception_ptr (runtime::messaging::map_request_result_exception (
              request_error->result (), request_error->what ()));
        }
        if (const auto *recv_error = dynamic_cast<const zlink::recv_error_t *> (&error);
            recv_error != nullptr) {
            if (recv_error->result () == zlink::recv_result_t::no_data) {
                return std::make_exception_ptr (detail::make_boundary_exception (
                  detail::boundary_error_t::timed_out, "channel request timed out"));
            }
            return std::make_exception_ptr (framework_exception_t (
              framework_error_kind_t::internal_failure, recv_error->what ()));
        }
        if (const auto *submit_error = dynamic_cast<const zlink::submit_error_t *> (&error);
            submit_error != nullptr) {
            if (classic_publish && submit_error->result () == zlink::submit_result_t::backpressured)
                return std::make_exception_ptr (detail::make_boundary_exception (
                  detail::boundary_error_t::timed_out, submit_error->what ()));
            return std::make_exception_ptr (
              runtime::messaging::map_channel_submit_result_exception (submit_error->result (),
                                                                       submit_error->what ()));
        }
        message = error.what ();
    }
    catch (...) {
        // The active non-std exception is retained by the common nested fallback.
    }
    try {
        std::throw_with_nested (
          framework_exception_t (framework_error_kind_t::internal_failure, message));
    }
    catch (...) {
        return std::current_exception ();
    }
}

void trace_channel_backpressure (const dispatch_options_t &dispatch,
                                 const std::string &channel_name,
                                 const std::string &packet_name,
                                 const std::optional<std::string> &correlation_id = std::nullopt)
{
    message_flow_tracer_t (dispatch).trace (message_flow_outcome_t::backpressured, [&] {
        return message_flow_event_t{.outcome = message_flow_outcome_t::backpressured,
                                    .surface = dispatch_error_surface_t::channel,
                                    .message_kind = dispatch_message_kind_t::send,
                                    .packet_name = packet_name,
                                    .channel_name = channel_name,
                                    .correlation_id = correlation_id,
                                    .channel_route_kind = std::string ("client_server"),
                                    .result = message_flow_result_t::backpressured,
                                    .reason = message_flow_reason_t::backpressure};
    });
}

std::chrono::milliseconds
resolve_channel_wait_timeout (const std::shared_ptr<channel_runtime_state_t> &state,
                              const std::string &channel_name,
                              std::chrono::milliseconds timeout)
{
    if (timeout > std::chrono::milliseconds::zero ()) {
        return timeout;
    }
    return state->lane.run_sync ([&] {
        const auto found = state->channels.find (channel_name);
        if (found != state->channels.end () && found->second.default_request_timeout) {
            return *found->second.default_request_timeout;
        }
        return state->default_request_timeout;
    });
}

} // namespace

class channel_native_client_t
{
  public:
    channel_native_client_t (std::string channel_name,
                             const channel_capability_snapshot_t &client,
                             channel_runtime_t runtime,
                             std::shared_ptr<zlink::context_t> core_context,
                             detail::channel_runtime_bundle_t &connections,
                             runtime::state_lane_t &owner) :
        _channel_name (std::move (channel_name)),
        _runtime (std::move (runtime)),
        _connections (connections),
        _transport (std::make_shared<transport_t> (client, std::move (core_context), owner))
    {
        const std::weak_ptr<transport_t> transport = _transport;
        _connections.attach_manual_connections (
          [transport] (const std::string &endpoint) {
              if (auto current = transport.lock ()) {
                  std::lock_guard lock (*current->mutex);
                  if (current->socket)
                      current->socket->connect (endpoint);
              }
          },
          [transport] (const std::string &endpoint) {
              if (auto current = transport.lock ()) {
                  std::lock_guard lock (*current->mutex);
                  if (current->socket)
                      current->socket->disconnect (endpoint);
              }
          });
        _transport->start_monitoring (_runtime, _channel_name, owner);
    }

    ~channel_native_client_t () { close (); }

    request_task_t<runtime::messaging::message_parts_t> request (zlink::message_t record,
                                                                 std::chrono::milliseconds timeout)
    {
        const auto deadline = std::chrono::steady_clock::now () + timeout;
        if (_closed.load (std::memory_order_acquire)) {
            co_return detail::boundary_failure<runtime::messaging::message_parts_t> (
              detail::boundary_error_t::shutdown, "channel native client is closed");
        }
        if (timeout <= std::chrono::milliseconds::zero ()) {
            co_return detail::boundary_failure<runtime::messaging::message_parts_t> (
              detail::boundary_error_t::timed_out, "channel request deadline expired");
        }
        try {
            if (!_connections.has_manual_connections ()) {
                co_return detail::boundary_failure<runtime::messaging::message_parts_t> (
                  detail::boundary_error_t::disconnected,
                  "channel client has no connected server endpoint");
            }
            std::shared_ptr<transport_t> transport;
            {
                std::lock_guard lock (_mutex);
                if (_closed.load (std::memory_order_acquire)) {
                    co_return detail::boundary_failure<runtime::messaging::message_parts_t> (
                      detail::boundary_error_t::shutdown, "channel native client is closed");
                }
                transport = _transport;
            }
            auto admitted = co_await detail::request_admission_source_t{};
            std::vector<zlink::message_t> messages;
            messages.push_back (std::move (record));
            auto reply = co_await transport->port->request (std::move (messages), timeout, {},
                                                            admitted, deadline);
            if (reply.terminal != zlink::request_result_t::ok)
                throw runtime::messaging::map_request_result_exception (reply.terminal,
                                                                        "channel request");
            const auto record = runtime::protocol::decode_record (
              reply.parts, runtime::protocol::record_kind_t::channel);
            runtime::protocol::retain_record_fields (reply.parts, record, true);
            co_return runtime::messaging::message_parts_t (std::move (reply.parts));
        }
        catch (const std::exception &) {
            const auto mapped = map_native_exception ();
            co_return detail::result_access_t::failure<runtime::messaging::message_parts_t> (
              mapped);
        }
    }

    task_t<void> send (zlink::message_t record,
                       const std::string &packet_name,
                       std::optional<std::string> correlation_id)
    {
        if (_closed.load (std::memory_order_acquire)) {
            throw detail::make_boundary_exception (detail::boundary_error_t::shutdown,
                                                   "channel native client is closed");
        }
        if (!_connections.has_manual_connections ()) {
            throw detail::make_boundary_exception (
              detail::boundary_error_t::disconnected,
              "channel client has no connected server endpoint");
        }
        /* Coroutine reference parameters must not cross a suspension point:
         * copy the frames (and the trace identifiers used by the catch
         * blocks) into the coroutine frame before the first co_await
         * (session-reconnect-and-coroutine-lifetime doc). */
        const std::string trace_packet_name = packet_name;
        try {
            std::shared_ptr<transport_t> transport;
            {
                std::lock_guard lock (_mutex);
                transport = _transport;
            }
            // Core owns peer readiness and weight admission for this DEALER:
            // submit now and map its typed result.
            std::optional<zlink::async_result_t<void>> pending;
            {
                std::lock_guard client_lock (_mutex);
                if (_closed.load (std::memory_order_acquire) || _transport != transport) {
                    throw detail::make_boundary_exception (detail::boundary_error_t::shutdown,
                                                           "channel native client is closed");
                }
                std::lock_guard transport_lock (*transport->mutex);
                if (!transport->socket) {
                    throw detail::make_boundary_exception (detail::boundary_error_t::shutdown,
                                                           "channel native client is closed");
                }
                pending.emplace (transport->socket->send ().message (record).async ().admitted);
            }
            co_await std::move (*pending);
            co_return;
        }
        catch (const framework_exception_t &) {
            throw;
        }
        catch (const zlink::submit_error_t &error) {
            if (error.result () == zlink::submit_result_t::backpressured) {
                trace_channel_backpressure (_runtime.dispatch_options_ref (), _channel_name,
                                            trace_packet_name, correlation_id);
            }
            const auto mapped = map_native_exception ();
            std::rethrow_exception (mapped);
        }
        catch (const std::exception &) {
            std::rethrow_exception (map_native_exception ());
        }
    }

    void close ()
    {
        const std::lock_guard lock (_mutex);
        const bool was_closed = _closed.load (std::memory_order_acquire);
        if (was_closed) {
            return;
        }
        if (_transport) {
            _transport->close ();
            _transport.reset ();
        }
        _closed.store (true, std::memory_order_release);
    }

  private:
    struct transport_t
    {
        transport_t (const channel_capability_snapshot_t &client,
                     std::shared_ptr<zlink::context_t> context,
                     runtime::state_lane_t &owner) :
            context (std::move (context)),
            socket (std::make_unique<zlink::dealer_socket_t> (*this->context))
        {
            apply_weighted_channel_socket_options (*socket, client);
            if (client.routing_id) {
                socket->set_routing_id (*client.routing_id);
            }
            socket->options ().immediate (true);
            monitor = socket->monitor_open (zlink::monitor_event::connected
                                            | zlink::monitor_event::connection_ready
                                            | zlink::monitor_event::disconnected);
            monitor_poller.add (monitor, zlink::poll_event_flag_t::pollin, 1);
            wake.attach (monitor_poller);
            port = std::make_shared<detail::backend::raw_dealer_port_t> (
              *socket, mutex, &monitor_poller, 2, &owner, [this] { wake.signal (); });
            monitor_poller.modify (*socket, zlink::poll_event_flag_t::pollout
                                              | zlink::poll_event_flag_t::pollcompletion);
        }

        ~transport_t () { close (); }

        // The one poller of this DEALER: waiting on it drains the binding
        // completions; monitor events are diagnostics only (server 05 §5).
        void start_monitoring (channel_runtime_t runtime,
                               std::string channel_name,
                               runtime::state_lane_t &owner)
        {
            monitor_thread = std::thread ([this, &owner, runtime = std::move (runtime),
                                           channel_name = std::move (channel_name)] () mutable {
                while (!monitor_stop.load (std::memory_order_acquire)) {
                    try {
                        const auto now = std::chrono::steady_clock::now ();
                        if (const auto visit = port->next_request_deadline ();
                            visit && *visit <= now) {
                            if (!owner.try_post (
                                  [port = port, now] { (void) port->expire_requests (now); }))
                                break;
                        }
                        auto wait = std::chrono::milliseconds (50);
                        if (const auto visit = port->next_request_deadline ())
                            wait = std::min (
                              wait, std::max (std::chrono::milliseconds::zero (),
                                              std::chrono::ceil<std::chrono::milliseconds> (
                                                *visit - std::chrono::steady_clock::now ())));
                        zlink::poll_event_t poll_event;
                        const auto count = monitor_poller.wait (&poll_event, 1, wait);
                        if (count == 1 && wake.is_event (poll_event)) {
                            wake.consume ();
                            continue;
                        }
                        if (count != 1 || poll_event.slot != 1
                            || (static_cast<short> (poll_event.revents)
                                & static_cast<short> (zlink::poll_event_flag_t::pollin))
                                 == 0) {
                            continue;
                        }
                        for (;;) {
                            auto event = monitor.recv (zlink::recv_flags_t::dontwait);
                            if (!event)
                                break;
                            if (const auto kind = map_socket_monitor_event (event->event)) {
                                runtime.publish_socket_event (
                                  channel_name, *kind, event->local_addr, event->remote_addr);
                            }
                        }
                    }
                    catch (const zlink::recv_error_t &) {
                        break;
                    }
                }
            });
        }

        void close ()
        {
            monitor_stop.store (true, std::memory_order_release);
            wake.signal ();
            if (monitor_thread.joinable ()) {
                monitor_thread.join ();
            }
            port->close ();
            const std::lock_guard lock (*mutex);
            if (socket) {
                wake.detach ();
                monitor_poller.close ();
                monitor.close ();
                socket->close ();
                socket.reset ();
            }
        }

        std::shared_ptr<zlink::context_t> context;
        std::unique_ptr<zlink::dealer_socket_t> socket;
        zlink::socket_monitor_t monitor;
        zlink::poller_t monitor_poller;
        runtime::eventing::runtime_wake_timer_t wake;
        std::shared_ptr<std::mutex> mutex = std::make_shared<std::mutex> ();
        std::shared_ptr<detail::backend::raw_dealer_port_t> port;
        std::atomic_bool monitor_stop{false};
        std::thread monitor_thread;
    };

    std::string _channel_name;
    channel_runtime_t _runtime;
    detail::channel_runtime_bundle_t &_connections;
    std::shared_ptr<transport_t> _transport;
    std::mutex _mutex;
    std::atomic_bool _closed{false};
};

class channel_native_publisher_t
{
  public:
    channel_native_publisher_t (std::string channel_name,
                                const channel_capability_snapshot_t &publisher,
                                std::shared_ptr<zlink::context_t> context,
                                std::optional<std::string> advertise_host) :
        _channel_name (std::move (channel_name)),
        _context (context ? std::move (context) : std::make_shared<zlink::context_t> ()),
        _advertise_host (std::move (advertise_host)),
        _socket (*_context)
    {
        apply_common_channel_socket_options (_socket, publisher);
        apply_fanout_publisher_socket_options (_socket, publisher.no_drop, publisher.send_timeout);
        std::string listener_endpoint;
        for (const auto &endpoint : publisher.bind_endpoints) {
            _socket.bind (endpoint);
            listener_endpoint = _socket.options ().last_endpoint ();
        }
        for (const auto &endpoint : publisher.connect_endpoints) {
            _socket.connect (endpoint);
        }
        _poller.add (_socket, zlink::poll_event_flag_t::pollin, 1);
        if (!listener_endpoint.empty ())
            _listener_endpoint = runtime::transport::advertised_tcp_endpoint (
              std::move (listener_endpoint), _advertise_host, "Fanout");
    }

    // Advertised endpoint of the bound listener, empty for a connect-only publisher.
    const std::string &listener_endpoint () const noexcept { return _listener_endpoint; }

    ~channel_native_publisher_t () { close (); }

    task_t<void> publish (const std::string &topic,
                          const runtime::messaging::message_parts_t &parts)
    {
        if (_closed.load (std::memory_order_acquire)) {
            throw detail::make_boundary_exception (detail::boundary_error_t::shutdown,
                                                   "channel native publisher is closed");
        }
        {
            std::lock_guard lock (_mutex);
            if (_closed.load (std::memory_order_acquire)) {
                throw detail::make_boundary_exception (detail::boundary_error_t::shutdown,
                                                       "channel native publisher is closed");
            }
            drain_subscription_events ();
            zlink::message_t header = parts[0];
            zlink::message_t body = parts[1];
            try {
                (void) _socket.publish (topic).message (header).message (body).submit ();
            }
            catch (const std::exception &) {
                std::rethrow_exception (map_native_exception ());
            }
        }
        co_return;
    }

    void close ()
    {
        const std::lock_guard lock (_mutex);
        if (_closed.load (std::memory_order_acquire))
            return;
        _poller.close ();
        _socket.close ();
        _closed.store (true, std::memory_order_release);
    }

  private:
    void drain_subscription_events ()
    {
        constexpr std::size_t max_events_per_publish = 32;
        for (std::size_t event_count = 0; event_count < max_events_per_publish; ++event_count) {
            zlink::poll_event_t readiness;
            try {
                if (_poller.wait (&readiness, 1, std::chrono::milliseconds (0)) != 1
                    || readiness.slot != 1
                    || (static_cast<short> (readiness.revents)
                        & static_cast<short> (zlink::poll_event_flag_t::pollin))
                         == 0) {
                    return;
                }
            }
            catch (...) {
                return;
            }
            zlink::subscription_event_t subscription;
            (void) _socket.receive_subscription_event (subscription, zlink::recv_flags_t::dontwait);
        }
    }

    std::string _channel_name;
    std::shared_ptr<zlink::context_t> _context;
    std::optional<std::string> _advertise_host;
    std::string _listener_endpoint;
    zlink::xpub_socket_t _socket;
    zlink::poller_t _poller;
    std::mutex _mutex;
    std::atomic_bool _closed{false};
};

// Admits a publisher built outside the channel lane. The lane turn only decides admission; the
// listener record is written after the turn, so no turn waits on the registry lane.
std::shared_ptr<channel_native_publisher_t>
admit_native_publisher (const std::shared_ptr<channel_runtime_state_t> &state,
                        const std::string &channel_name,
                        std::shared_ptr<channel_native_publisher_t> native)
{
    std::shared_ptr<runtime::listener_status_registry_t> listener_statuses;
    auto admitted = state->lane
                      .run ([&] () -> std::shared_ptr<channel_native_publisher_t> {
                          if (state->closed || state->shutdown)
                              return nullptr;
                          auto &stored = state->native_publishers[channel_name];
                          if (!stored) {
                              stored = native;
                              listener_statuses = state->listener_statuses;
                          }
                          return stored;
                      })
                      .get ();
    if (admitted != native)
        native->close ();
    if (listener_statuses && !native->listener_endpoint ().empty ())
        listener_statuses->update (listener_kind_t::fanout, channel_name,
                                   native->listener_endpoint ());
    return admitted;
}

void initialize_manual_channel_publishers (const std::shared_ptr<channel_runtime_state_t> &state)
{
    if (!state)
        return;
    std::vector<std::pair<std::string, channel_capability_snapshot_t>> configurations;
    std::map<std::string, std::string> advertise_hosts;
    std::shared_ptr<zlink::context_t> core_context;
    state->lane
      .run ([&] {
          if (state->closed || state->shutdown)
              return;
          advertise_hosts = state->fanout_publisher_advertise_hosts;
          core_context = state->core_context;
          for (const auto &[channel_name, channel] : state->channels) {
              const auto &publisher = channel.publisher;
              if (!publisher.enabled || publisher.discovery
                  || (publisher.bind_endpoints.empty () && publisher.connect_endpoints.empty ())
                  || state->native_publishers.contains (channel_name)) {
                  continue;
              }
              configurations.emplace_back (channel_name, publisher);
          }
      })
      .get ();
    for (auto &[channel_name, publisher] : configurations) {
        std::optional<std::string> advertise_host;
        if (const auto found = advertise_hosts.find (channel_name);
            found != advertise_hosts.end ()) {
            advertise_host = found->second;
        }
        auto native = std::make_shared<channel_native_publisher_t> (
          channel_name, publisher, core_context, std::move (advertise_host));
        if (!admit_native_publisher (state, channel_name, std::move (native)))
            return;
    }
}

void close_manual_channel_publishers (const std::shared_ptr<channel_runtime_state_t> &state)
{
    if (!state)
        return;
    std::vector<std::shared_ptr<channel_native_publisher_t>> publishers;
    state->lane
      .run ([&] {
          for (auto &[_, publisher] : state->native_publishers) {
              if (publisher)
                  publishers.push_back (publisher);
          }
      })
      .get ();
    for (auto &publisher : publishers)
        publisher->close ();
    state->lane.run ([&] { state->native_publishers.clear (); }).get ();
}

void close_native_channel_transports (const std::shared_ptr<channel_runtime_state_t> &state)
{
    std::vector<std::shared_ptr<channel_native_client_t>> clients;
    std::vector<std::shared_ptr<channel_native_publisher_t>> publishers;
    std::set<channel_native_client_t *> seen_clients;
    state->lane
      .run ([&] {
          for (auto &[_, client] : state->native_clients) {
              if (client && seen_clients.insert (client.get ()).second) {
                  clients.push_back (client);
              }
          }
          for (auto &[_, publisher] : state->native_publishers) {
              if (publisher) {
                  publishers.push_back (publisher);
              }
          }
      })
      .get ();
    runtime::runtime_failure_collector_t failures;
    for (auto &client : clients)
        failures.capture ([&] { client->close (); });
    for (auto &publisher : publishers)
        failures.capture ([&] { publisher->close (); });
    failures.rethrow_if_failed ();
    state->lane
      .run ([&] {
          state->native_clients.clear ();
          state->native_publishers.clear ();
      })
      .get ();
}

channel_outbound_exchange_t::channel_outbound_exchange_t (
  std::shared_ptr<channel_runtime_state_t> state) :
    _state (std::move (state))
{
}

namespace
{

struct channel_request_reservation_guard_t
{
    channel_runtime_t &runtime;
    std::uint64_t sequence;

    ~channel_request_reservation_guard_t () { (void) runtime.cancel_outbound_request (sequence); }
};

message_flow_result_t request_terminal_result (const std::exception &error) noexcept
{
    if (detail::is_cancellation_exception (error))
        return message_flow_result_t::cancelled;
    const auto *framework = dynamic_cast<const framework_exception_t *> (&error);
    if (framework && framework->kind () == framework_error_kind_t::shutting_down)
        return message_flow_result_t::shutdown;
    return message_flow_result_t::failed;
}

struct channel_request_terminal_trace_t
{
    channel_request_terminal_trace_t (const dispatch_options_t &dispatch_options,
                                      const std::string &channel,
                                      const std::string &packet) :
        dispatch (&dispatch_options), channel_name (channel), packet_name (packet)
    {
        const auto mode = message_flow_tracer_t (*dispatch).mode ();
        if (mode == message_flow_log_mode_t::detailed) {
            duration_started = true;
            started = std::chrono::steady_clock::now ();
        }
    }

    channel_request_terminal_trace_t (const channel_request_terminal_trace_t &) = delete;
    channel_request_terminal_trace_t &operator= (const channel_request_terminal_trace_t &) = delete;

    ~channel_request_terminal_trace_t () noexcept
    {
        if (message_flow_tracer_t (*dispatch).enabled_for (message_flow_outcome_t::reply_received,
                                                           result)) {
            message_flow_tracer_t (*dispatch).trace (
              message_flow_outcome_t::reply_received, result, [&] {
                  message_flow_event_t event{.outcome = message_flow_outcome_t::reply_received,
                                             .surface = dispatch_error_surface_t::channel,
                                             .message_kind = dispatch_message_kind_t::request,
                                             .packet_name = packet_name,
                                             .channel_name = channel_name,
                                             .correlation_id = correlation_id,
                                             .channel_route_kind = std::string ("client_server"),
                                             .result = result};
                  if (duration_started) {
                      event.duration_seconds =
                        std::chrono::duration<double> (std::chrono::steady_clock::now () - started)
                          .count ();
                  }
                  return event;
              });
        }
    }

    void succeeded () noexcept { result = message_flow_result_t::succeeded; }
    void backpressured () noexcept { result = message_flow_result_t::backpressured; }
    void failed_as (const std::exception &error) noexcept
    {
        if (result == message_flow_result_t::backpressured) {
            return;
        }
        result = request_terminal_result (error);
    }

    void failed_as (const std::exception_ptr &error) noexcept
    {
        try {
            std::rethrow_exception (error);
        }
        catch (const std::exception &failure) {
            failed_as (failure);
        }
    }

    const dispatch_options_t *dispatch;
    const std::string &channel_name;
    const std::string &packet_name;
    std::optional<std::string> correlation_id;
    message_flow_result_t result = message_flow_result_t::failed;
    bool duration_started = false;
    std::chrono::steady_clock::time_point started{};
};

} // namespace

request_task_t<zlink::message_t>
channel_outbound_exchange_t::submit_request (std::string channel_name,
                                             std::string packet_name,
                                             std::type_index request_type,
                                             message_bus_t::payload_encoder_t encode_payload,
                                             std::chrono::milliseconds timeout,
                                             const channel_request_call_t::metadata_map_t &metadata)
{
    /* Coroutine on a caller-owned object: copy the shared state into the
     * frame so resumes after the owner unwinds never touch `this`. */
    const auto state = _state;
    const auto deadline = std::chrono::steady_clock::now ()
                          + resolve_channel_wait_timeout (state, channel_name, timeout);
    auto submit_flow = runtime::flow_context_t::enter_current_or_create (
      flow_origin_t::application, detail::message_flow_tracer_t (state->dispatch).mode ());
    channel_runtime_t runtime (state);
    const auto *client = client_capability (*state, channel_name);
    const auto call_packet_name = std::move (packet_name);
    channel_request_terminal_trace_t terminal_trace (state->dispatch, channel_name,
                                                     call_packet_name);
    auto reservation = runtime.reserve_outbound_request (channel_name);
    if (!reservation) {
        if (reservation.error () != nullptr) {
            terminal_trace.failed_as (*reservation.error ());
        } else {
            terminal_trace.failed_as (framework_exception_t (reservation.error_kind (),
                                                             "channel request reservation failed"));
        }
        co_return reservation.error () != nullptr
          ? detail::result_access_t::failure<zlink::message_t> (*reservation.error ())
          : result_t<zlink::message_t>::failure (framework_error_kind_t::internal_failure,
                                                 "channel request failed");
    }
    channel_request_reservation_guard_t request_reservation{runtime, reservation.value ()};
    if (!can_wait_for_client_endpoint (state, client)) {
        const auto error = detail::make_boundary_exception (detail::boundary_error_t::disconnected,
                                                            "channel client is not connected");
        terminal_trace.failed_as (error);
        co_return detail::result_access_t::failure<zlink::message_t> (error);
    }
    if (state->serializers != nullptr && client != nullptr) {
        if (const auto requester = client_server_requester (state, channel_name)) {
            try {
                auto serialized = encode_payload (*state->serializers);
                auto payload = std::move (serialized.payload);
                if (client->max_message_size && client->max_message_size->bytes () > 0
                    && static_cast<std::int64_t> (payload.size ())
                         > client->max_message_size->bytes ()) {
                    co_return result_t<zlink::message_t>::failure (
                      framework_error_kind_t::internal_failure,
                      "channel message exceeds configured max message size");
                }
                const auto effective_timeout = std::chrono::ceil<std::chrono::milliseconds> (
                  deadline - std::chrono::steady_clock::now ());
                auto submission = detail::request_submission (
                  (*requester) (call_packet_name, std::move (serialized.content_type),
                                std::move (payload), effective_timeout, metadata));
                // Classify admission before publishing it, while retaining the
                // request frame until the physical reply finishes cleanup.
                detail::observe_task_terminal (
                  submission.admitted, [admitted = co_await detail::request_admission_source_t{}] (
                                         const result_t<void> &result) {
                      if (result) {
                          admitted->complete (result);
                          return;
                      }
                      try {
                          std::rethrow_exception (result.exception ());
                      }
                      catch (...) {
                          admitted->complete (
                            detail::result_access_t::failure<void> (map_native_exception ()));
                      }
                  });
                auto reply = co_await std::move (submission.reply);
                auto completion = runtime.complete_outbound_reply (reservation.value ());
                if (!completion) {
                    co_return completion.error () != nullptr
                      ? detail::result_access_t::failure<zlink::message_t> (*completion.error ())
                      : result_t<zlink::message_t>::failure (
                          framework_error_kind_t::internal_failure, "channel request failed");
                }
                terminal_trace.succeeded ();
                co_return reply;
            }
            catch (const framework_exception_t &error) {
                terminal_trace.failed_as (error);
                co_return detail::result_access_t::failure<zlink::message_t> (error);
            }
            catch (const std::exception &error) {
                if (const auto *submit_error = dynamic_cast<const zlink::submit_error_t *> (&error);
                    submit_error != nullptr
                    && submit_error->result () == zlink::submit_result_t::backpressured) {
                    terminal_trace.backpressured ();
                }
                const auto mapped = map_native_exception ();
                terminal_trace.failed_as (mapped);
                auto failure = detail::result_access_t::failure<zlink::message_t> (mapped);
                co_return failure;
            }
        }
        try {
            runtime::messaging::client_call_codec_t codec;
            const auto effective_timeout = std::chrono::ceil<std::chrono::milliseconds> (
              deadline - std::chrono::steady_clock::now ());
            auto header = codec.create_envelope (runtime::messaging::message_kind_t::request,
                                                 channel_name, call_packet_name, effective_timeout);
            header.metadata = metadata;
            if (detail::message_flow_tracer_t (state->dispatch).capture_enabled ()) {
                terminal_trace.correlation_id = header.correlation_id;
            }
            if (detail::message_flow_tracer_t (state->dispatch)
                  .enabled_for (message_flow_outcome_t::sent)) {
                detail::message_flow_tracer_t (state->dispatch)
                  .trace (message_flow_outcome_t::sent, [&] {
                      return message_flow_event_t{message_flow_outcome_t::sent,
                                                  dispatch_error_surface_t::channel,
                                                  dispatch_message_kind_t::request,
                                                  call_packet_name,
                                                  channel_name,
                                                  std::nullopt,
                                                  header.correlation_id,
                                                  std::nullopt,
                                                  std::nullopt,
                                                  std::nullopt,
                                                  std::nullopt};
                  });
            }
            runtime::messaging::envelope_codec_t envelope;
            auto serialized = encode_payload (*state->serializers);
            header.content_type = std::move (serialized.content_type);
            auto record = runtime::messaging::envelope_codec_t{}.encode_channel_record (
              header, std::move (serialized.payload));
            if (client->max_message_size && client->max_message_size->bytes () > 0
                && record.size () > static_cast<std::size_t> (client->max_message_size->bytes ())) {
                co_return result_t<zlink::message_t>::failure (
                  framework_error_kind_t::internal_failure,
                  "channel message exceeds configured max message size");
            }
            auto native_selection = state->lane.run_sync ([&] {
                state->ensure_transport_open ();
                auto &slot = state->native_clients[channel_name];
                if (!slot) {
                    slot = std::make_shared<channel_native_client_t> (
                      channel_name, *client, runtime, state->core_context,
                      detail::channel_runtime_manager_t (state).get_or_create_client_bundle (
                        channel_name),
                      state->lane);
                }
                return result_t<std::shared_ptr<channel_native_client_t>>::success (slot);
            });
            if (!native_selection) {
                co_return native_selection.error () != nullptr
                  ? detail::result_access_t::failure<zlink::message_t> (*native_selection.error ())
                  : result_t<zlink::message_t>::failure (framework_error_kind_t::internal_failure,
                                                         "channel native client selection failed");
            }
            auto native_client = native_selection.value ();
            auto native_reply = co_await detail::request_submission (native_client->request (
              std::move (record), std::chrono::ceil<std::chrono::milliseconds> (
                                    deadline - std::chrono::steady_clock::now ())));
            auto validation = validate_channel_native_reply (native_reply);
            if (!validation) {
                co_return validation.error () != nullptr
                  ? detail::result_access_t::failure<zlink::message_t> (*validation.error ())
                  : result_t<zlink::message_t>::failure (framework_error_kind_t::internal_failure,
                                                         "channel reply decode failed");
            }
            auto completion = runtime.complete_outbound_reply (reservation.value ());
            if (!completion) {
                co_return completion.error () != nullptr
                  ? detail::result_access_t::failure<zlink::message_t> (*completion.error ())
                  : result_t<zlink::message_t>::failure (framework_error_kind_t::internal_failure,
                                                         "channel request failed");
            }

            auto reply_header = envelope.decode_header_view (native_reply, false);
            if (!reply_header) {
                co_return result_t<zlink::message_t>::failure (
                  reply_header.error_kind (), reply_header.error ()
                                                ? reply_header.error ()->what ()
                                                : "channel reply header decode failed");
            }
            if (reply_header.value ().kind == runtime::messaging::message_kind_t::error) {
                runtime::messaging::request_failure_mapper_t failure_mapper;
                co_return detail::result_access_t::failure<zlink::message_t> (
                  failure_mapper.error_header_exception (
                    reply_header.value ().error_code.value_or ("request_failed"),
                    reply_header.value ().error_message.value_or ("channel request failed"),
                    "channel request"));
            }
            auto body = envelope.decode_body (native_reply);
            if (!body) {
                co_return body.error () != nullptr
                  ? detail::result_access_t::failure<zlink::message_t> (*body.error ())
                  : result_t<zlink::message_t>::failure (framework_error_kind_t::internal_failure,
                                                         "channel reply body decode failed");
            }
            terminal_trace.succeeded ();
            co_return body.value ();
        }
        catch (const framework_exception_t &error) {
            terminal_trace.failed_as (error);
            co_return detail::result_access_t::failure<zlink::message_t> (error);
        }
        catch (const std::exception &error) {
            if (const auto *submit_error = dynamic_cast<const zlink::submit_error_t *> (&error);
                submit_error != nullptr
                && submit_error->result () == zlink::submit_result_t::backpressured) {
                terminal_trace.backpressured ();
            }
            const auto mapped = map_native_exception ();
            terminal_trace.failed_as (mapped);
            auto failure = detail::result_access_t::failure<zlink::message_t> (mapped);
            co_return failure;
        }
    }
    co_return detail::result_access_t::failure<zlink::message_t> (detail::make_boundary_exception (
      detail::boundary_error_t::timed_out, "channel request reply was not completed by a backend"));
}

task_t<void>
channel_outbound_exchange_t::submit_send (std::string channel_name,
                                          std::string packet_name,
                                          std::type_index message_type,
                                          message_bus_t::payload_encoder_t encode_payload,
                                          const send_call_t::metadata_map_t &metadata)
{
    /* Coroutine on a caller-owned object: copy the shared state into the
     * frame so resumes after the owner unwinds never touch `this`. */
    const auto state = _state;
    auto submit_flow = runtime::flow_context_t::enter_current_or_create (
      flow_origin_t::application, detail::message_flow_tracer_t (state->dispatch).mode ());
    const auto call_packet_name = std::move (packet_name);
    state->lane.run_sync ([&] { state->ensure_transport_open (); });
    const auto *client = client_capability (*state, channel_name);
    if (client == nullptr || !client->enabled) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "ClientServer Client role is not registered for this channel");
    }
    if (!can_wait_for_client_endpoint (state, client)) {
        throw detail::make_boundary_exception (detail::boundary_error_t::disconnected,
                                               "channel client is not connected");
    }
    if (state->serializers != nullptr && client != nullptr) {
        if (const auto sender = client_server_sender (state, channel_name)) {
            try {
                auto serialized = encode_payload (*state->serializers);
                auto payload = std::move (serialized.payload);
                if (client->max_message_size && client->max_message_size->bytes () > 0
                    && static_cast<std::int64_t> (payload.size ())
                         > client->max_message_size->bytes ()) {
                    throw framework_exception_t (
                      framework_error_kind_t::internal_failure,
                      "channel message exceeds configured max message size");
                }
                co_await (*sender) (call_packet_name, std::move (serialized.content_type),
                                    std::move (payload), metadata);
                if (detail::message_flow_tracer_t (state->dispatch)
                      .enabled_for (message_flow_outcome_t::sent)) {
                    detail::message_flow_tracer_t (state->dispatch)
                      .trace (message_flow_outcome_t::sent, [&] {
                          return message_flow_event_t{.outcome = message_flow_outcome_t::sent,
                                                      .surface = dispatch_error_surface_t::channel,
                                                      .message_kind = dispatch_message_kind_t::send,
                                                      .packet_name = call_packet_name,
                                                      .channel_name = channel_name,
                                                      .channel_route_kind =
                                                        std::string ("client_server")};
                      });
                }
                co_return;
            }
            catch (const framework_exception_t &) {
                throw;
            }
            catch (const std::exception &error) {
                if (const auto *submit_error = dynamic_cast<const zlink::submit_error_t *> (&error);
                    submit_error != nullptr
                    && submit_error->result () == zlink::submit_result_t::backpressured) {
                    trace_channel_backpressure (state->dispatch, channel_name, call_packet_name);
                }
                std::rethrow_exception (map_native_exception ());
            }
        }
        try {
            runtime::messaging::client_call_codec_t codec;
            auto header =
              codec.create_envelope (runtime::messaging::message_kind_t::command, channel_name,
                                     call_packet_name, std::chrono::milliseconds::zero ());
            header.metadata = metadata;
            auto serialized = encode_payload (*state->serializers);
            header.content_type = std::move (serialized.content_type);
            auto record = runtime::messaging::envelope_codec_t{}.encode_channel_record (
              header, std::move (serialized.payload));
            if (client->max_message_size && client->max_message_size->bytes () > 0
                && record.size () > static_cast<std::size_t> (client->max_message_size->bytes ())) {
                throw framework_exception_t (framework_error_kind_t::internal_failure,
                                             "channel message exceeds configured max message size");
            }
            auto native_client = state->lane.run_sync ([&] {
                state->ensure_transport_open ();
                auto &slot = state->native_clients[channel_name];
                if (!slot) {
                    slot = std::make_shared<channel_native_client_t> (
                      channel_name, *client, channel_runtime_t (state), state->core_context,
                      detail::channel_runtime_manager_t (state).get_or_create_client_bundle (
                        channel_name),
                      state->lane);
                }
                return slot;
            });
            co_await native_client->send (std::move (record), call_packet_name,
                                          header.correlation_id.empty ()
                                            ? std::nullopt
                                            : std::make_optional (header.correlation_id));
            if (detail::message_flow_tracer_t (state->dispatch)
                  .enabled_for (message_flow_outcome_t::sent)) {
                detail::message_flow_tracer_t (state->dispatch)
                  .trace (message_flow_outcome_t::sent, [&] {
                      return message_flow_event_t{.outcome = message_flow_outcome_t::sent,
                                                  .surface = dispatch_error_surface_t::channel,
                                                  .message_kind = dispatch_message_kind_t::send,
                                                  .packet_name = call_packet_name,
                                                  .channel_name = channel_name,
                                                  .correlation_id = header.correlation_id,
                                                  .channel_route_kind =
                                                    std::string ("client_server")};
                  });
            }
            co_return;
        }
        catch (const framework_exception_t &) {
            throw;
        }
        catch (const std::exception &) {
            std::rethrow_exception (map_native_exception ());
        }
    }
    co_return;
}

task_t<void>
channel_outbound_exchange_t::submit_publish (std::string channel_name,
                                             std::string topic,
                                             std::string packet_name,
                                             std::type_index event_type,
                                             message_bus_t::payload_encoder_t encode_payload,
                                             std::chrono::milliseconds timeout,
                                             const send_call_t::metadata_map_t &metadata)
{
    /* Coroutine on a caller-owned object: copy the shared state into the
     * frame so resumes after the owner unwinds never touch `this`. */
    const auto state = _state;
    auto submit_flow = runtime::flow_context_t::enter_current_or_create (
      flow_origin_t::application, detail::message_flow_tracer_t (state->dispatch).mode ());
    const auto call_packet_name = std::move (packet_name);
    state->lane.run_sync ([&] { state->ensure_transport_open (); });
    const auto *publisher = publisher_capability (*state, channel_name);
    if (!has_connection (publisher)) {
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "channel publisher is not connected");
    }
    if (state->serializers != nullptr && publisher != nullptr
        && (!publisher->bind_endpoints.empty () || !publisher->connect_endpoints.empty ())) {
        if (const auto publish = fanout_publisher (state, channel_name)) {
            try {
                auto serialized = encode_payload (*state->serializers);
                auto payload = detail::encoded_payload_to_raw (serialized.payload);
                if (publisher->max_message_size && publisher->max_message_size->bytes () > 0
                    && static_cast<std::int64_t> (payload.size ())
                         > publisher->max_message_size->bytes ()) {
                    throw framework_exception_t (
                      framework_error_kind_t::internal_failure,
                      "channel message exceeds configured max message size");
                }
                co_await (*publish) (topic, call_packet_name, std::move (serialized.content_type),
                                     std::move (payload),
                                     channel_send_timeout (publisher->send_timeout));
                co_return;
            }
            catch (const framework_exception_t &) {
                throw;
            }
            catch (const std::exception &) {
                std::rethrow_exception (map_native_exception (true));
            }
        }
        try {
            runtime::messaging::client_call_codec_t codec;
            auto header = codec.create_envelope (runtime::messaging::message_kind_t::publish,
                                                 channel_name, call_packet_name, timeout, topic);
            header.metadata = metadata;
            auto parts = encode_channel_payload_parts (header, event_type, encode_payload,
                                                       *state->serializers);
            if (exceeds_configured_max_message_size (parts, *publisher)) {
                throw framework_exception_t (framework_error_kind_t::internal_failure,
                                             "channel message exceeds configured max message size");
            }
            auto native_publisher = state->lane.run_sync ([&] {
                state->ensure_transport_open ();
                const auto found = state->native_publishers.find (channel_name);
                if (found == state->native_publishers.end ()) {
                    throw framework_exception_t (framework_error_kind_t::unavailable,
                                                 "channel publisher has not started");
                }
                return found->second;
            });
            co_await native_publisher->publish (topic, parts);
        }
        catch (const framework_exception_t &) {
            throw;
        }
        catch (const std::exception &) {
            std::rethrow_exception (map_native_exception (true));
        }
    }
    co_return;
}

} // namespace zlink::framework::detail
