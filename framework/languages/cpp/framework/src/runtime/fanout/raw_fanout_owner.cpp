/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/fanout/raw_fanout_owner.hpp"
#include "runtime/fanout/publish_test_probe.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/channels/channel_socket_options.hpp"
#include "runtime/fanout/fanout_subscription.hpp"
#include "runtime/messaging/envelope_codec.hpp"

#include <zlink/framework/contracts/channels/detail/fanout_topic.hpp>
#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Messaging/topic_message.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/pubsub_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/results.hpp>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <exception>
#include <set>
#include <stdexcept>
#include <utility>

namespace zlink::framework::runtime::fanout
{
namespace
{

std::atomic<std::uintptr_t> next_fanout_poller_slot{1};

} // namespace

raw_fanout_publisher_t::raw_fanout_publisher_t (
  std::string endpoint,
  std::shared_ptr<zlink::context_t> context,
  bool no_drop,
  std::optional<std::chrono::milliseconds> send_timeout,
  std::shared_ptr<runtime_failure_collector_t> failures) :
    _configured_endpoint (std::move (endpoint)),
    _runtime_failures (std::move (failures)),
    _context (context ? std::move (context) : std::make_shared<zlink::context_t> ()),
    _no_drop (no_drop),
    _send_timeout (send_timeout)
{
    if (_configured_endpoint.empty ()) {
        throw std::invalid_argument ("fanout publisher endpoint is required");
    }
}

raw_fanout_publisher_t::~raw_fanout_publisher_t () noexcept
{
    if (!_runtime_failures->capture ([&] { close (); }))
        _runtime_failures->retain (
          [context = std::move (_context), socket = std::move (_socket)] () mutable {
              (void) context;
              runtime_failure_collector_t::close_resources (socket);
          });
}

void raw_fanout_publisher_t::start ()
{
    std::lock_guard lock (_mutex);
    if (_socket) {
        return;
    }
    if (_closed) {
        throw std::logic_error ("fanout publisher cannot restart after close");
    }
    auto socket = std::make_unique<zlink::pub_socket_t> (*_context);
    detail::apply_fanout_publisher_socket_options (*socket, _no_drop, _send_timeout);
    socket->bind (_configured_endpoint);
    _endpoint = socket->options ().last_endpoint ();
    _next_beacon = std::chrono::steady_clock::now () + fanout_beacon_interval;
    _socket = std::move (socket);
}

void raw_fanout_publisher_t::close ()
{
    std::lock_guard lock (_mutex);
    runtime_failure_collector_t::close_resources (_socket);
    _closed = true;
}
std::string raw_fanout_publisher_t::endpoint () const
{
    std::lock_guard lock (_mutex);
    return _endpoint;
}

std::chrono::steady_clock::time_point raw_fanout_publisher_t::next_activity () const
{
    // A no-drop publication may be waiting for Core. The loop must still
    // observe stop so its subscriber sockets can close before context shutdown.
    std::unique_lock lock (_mutex, std::try_to_lock);
    // Contention can hide a beacon that is already due.
    if (!lock)
        return std::chrono::steady_clock::now () + std::chrono::milliseconds (10);
    return _socket ? _next_beacon : std::chrono::steady_clock::now () + fanout_beacon_interval;
}

task_t<void> raw_fanout_publisher_t::publish (std::string channel_name,
                                              std::string topic,
                                              protocol::application_payload_t payload)
{
    if (topic.empty ()) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "fanout application topic is empty");
    }
    detail::require_public_fanout_topic (topic);
    /* The record is the cross-language channel envelope. A Publish record
     * carries no correlation id in the shared dialect. */
    messaging::envelope_header_t header;
    header.kind = messaging::message_kind_t::publish;
    header.channel_name = std::move (channel_name);
    header.message_name = payload.packet_name ();
    header.content_type = payload.content_type ();
    header.topic = topic;
    auto parts = messaging::envelope_codec_t{}.encode_raw_body_parts (
      header, zlink::message_t::from (std::move (payload.payload_bytes ())));
    auto items = std::move (parts).take_items ();
    {
        std::lock_guard lock (_mutex);
        if (!_socket) {
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "fanout publisher is stopped");
        }
        auto operation = std::move (_socket->publish (topic)).message (items[0]).message (items[1]);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (detail::before_native_publish)
            detail::before_native_publish ();
#endif
        (void) std::move (operation).submit ();
    }
    co_return;
}

bool raw_fanout_publisher_t::tick (std::chrono::steady_clock::time_point now)
{
    {
        std::unique_lock lock (_mutex, std::try_to_lock);
        if (!lock || !_socket || now < _next_beacon) {
            return false;
        }
    }
    auto message = zlink::message_t::from (std::vector<std::uint8_t> (beacon_payload ()));
    std::unique_lock lock (_mutex, std::try_to_lock);
    if (!lock || !_socket || now < _next_beacon) {
        return false;
    }
    const auto submitted = std::move (_socket->publish (reserved_topic ()))
                             .message (std::move (message))
                             .flags (static_cast<int> (zlink::send_flags_t::dontwait))
                             .submit ();
    do {
        _next_beacon += fanout_beacon_interval;
    } while (_next_beacon <= now);
    return submitted;
}

const std::string &raw_fanout_publisher_t::reserved_topic ()
{
    static const std::string value (detail::fanout_liveness_topic);
    return value;
}

const std::vector<std::uint8_t> &raw_fanout_publisher_t::beacon_payload ()
{
    static const std::vector<std::uint8_t> value{0x5a, 0x46, 0x01, 0x01};
    return value;
}

raw_fanout_subscriber_t::raw_fanout_subscriber_t (
  zlink::poller_t *poller,
  std::vector<std::string> application_topics,
  std::shared_ptr<runtime_failure_collector_t> failures) :
    raw_fanout_subscriber_t (std::make_shared<zlink::context_t> (),
                             poller,
                             std::move (application_topics),
                             std::move (failures))
{
}

raw_fanout_subscriber_t::raw_fanout_subscriber_t (
  std::shared_ptr<zlink::context_t> context,
  zlink::poller_t *poller,
  std::vector<std::string> application_topics,
  std::shared_ptr<runtime_failure_collector_t> failures) :
    _runtime_failures (std::move (failures)),
    _context (context ? std::move (context) : std::make_shared<zlink::context_t> ()),
    _application_topics (std::move (application_topics)),
    _owned_poller (poller == nullptr ? std::make_unique<zlink::poller_t> () : nullptr),
    _poller (poller != nullptr ? poller : _owned_poller.get ())
{
}

raw_fanout_subscriber_t::~raw_fanout_subscriber_t () noexcept
{
    if (!_runtime_failures->capture ([&] { close (); }))
        _runtime_failures->retain (
          [context = std::move (_context), owned_poller = std::move (_owned_poller),
           connections = std::move (_connections), poller = _poller] () mutable {
              (void) context;
              runtime_failure_collector_t failures;
              for (auto &[_, connection] : connections)
                  failures.capture ([&] { close_connection_locked (connection, poller); });
              failures.rethrow_if_failed ();
              runtime_failure_collector_t::close_resources (owned_poller);
              connections.clear ();
          });
}

bool raw_fanout_subscriber_t::connect_manual (std::vector<std::uint8_t> publisher_routing_id,
                                              std::string endpoint)
{
    std::lock_guard lock (_mutex);
    return connect_locked (std::move (publisher_routing_id), 0, std::move (endpoint), false);
}

void raw_fanout_subscriber_t::reconcile_automatic (
  const std::vector<fanout_publisher_intent_t> &publishers)
{
    std::lock_guard lock (_mutex);
    if (_automatic_mode && !*_automatic_mode) {
        throw std::logic_error ("manual and automatic fanout subscriber modes cannot be combined");
    }
    _automatic_mode = true;
    std::set<publisher_intent_key_t> desired;
    for (const auto &publisher : publishers) {
        if (publisher.state != mesh::service_node_state_t::serving) {
            continue;
        }
        const publisher_intent_key_t intent{publisher.publisher_routing_id,
                                            publisher.lifecycle_generation};
        desired.insert (intent);
        const auto found = _connections.find (intent);
        if (found == _connections.end ()) {
            (void) connect_locked (publisher.publisher_routing_id, publisher.lifecycle_generation,
                                   publisher.endpoint, true);
        } else if (found->second.automatic && found->second.endpoint != publisher.endpoint) {
            found->second.endpoint = publisher.endpoint;
            reopen_locked (found->second);
        }
    }
    for (auto entry = _connections.begin (); entry != _connections.end ();) {
        if (entry->second.automatic && !desired.contains (entry->first)) {
            close_connection_locked (entry->second, _poller);
            entry = _connections.erase (entry);
        } else {
            ++entry;
        }
    }
}

bool raw_fanout_subscriber_t::disconnect (const std::vector<std::uint8_t> &publisher_routing_id)
{
    std::lock_guard lock (_mutex);
    const auto found = std::find_if (_connections.begin (), _connections.end (),
                                     [&publisher_routing_id] (const auto &entry) {
                                         return entry.first.routing_id == publisher_routing_id;
                                     });
    if (found == _connections.end ()) {
        return false;
    }
    close_connection_locked (found->second, _poller);
    _connections.erase (found);
    return true;
}

void raw_fanout_subscriber_t::close ()
{
    std::lock_guard lock (_mutex);
    if (_closed)
        return;
    runtime_failure_collector_t failures;
    for (auto entry = _connections.begin (); entry != _connections.end ();) {
        if (failures.capture ([&] { close_connection_locked (entry->second, _poller); }))
            entry = _connections.erase (entry);
        else
            ++entry;
    }
    if (_owned_poller && _connections.empty ())
        failures.capture ([&] { _owned_poller->close (); });
    failures.rethrow_if_failed ();
    _closed = true;
}

std::pair<fanout_receive_status_t, std::optional<fanout_received_t>>
raw_fanout_subscriber_t::try_receive (std::chrono::steady_clock::time_point now)
{
    std::lock_guard lock (_mutex);
    if (_connections.empty ())
        return {fanout_receive_status_t::no_data, std::nullopt};

    const auto count = _connections.size ();
    const auto start = _receive_cursor % count;
    auto current = _connections.begin ();
    for (std::size_t index = 0; index < start; ++index)
        ++current;
    for (std::size_t checked = 0; checked < count; ++checked) {
        auto selected = current;
        ++current;
        if (current == _connections.end ())
            current = _connections.begin ();
        _receive_cursor = (start + checked + 1) % count;
        auto &intent = selected->first;
        auto &connection = selected->second;
        if (!connection.socket)
            continue;
        // Ask the socket itself. The poller reports its first ready socket, so
        // a busy publisher would hide every later one, and an empty socket is
        // the answer that ends a pause.
        const auto result = connection.socket->subscribe (_received, zlink::recv_flags_t::dontwait);
        if (result == static_cast<int> (zlink::recv_result_t::no_data)
            || (result == -1 && (errno == EAGAIN || errno == EWOULDBLOCK))) {
            resume_locked (connection, now);
            continue;
        }
        if (result != 0) {
            reopen_locked (connection);
            return {fanout_receive_status_t::protocol_error, std::nullopt};
        }
        detail::backend::binding_received_release_t received_release (_received);
        const auto &parts = _received.parts ();
        if (_received.topic () == raw_fanout_publisher_t::reserved_topic ()) {
            const auto payload =
              parts.empty () ? std::span<const std::byte>{} : parts.front ().bytes ();
            const auto &expected = raw_fanout_publisher_t::beacon_payload ();
            if (parts.size () != 1 || payload.size () != expected.size ()
                || !std::equal (payload.begin (), payload.end (), expected.begin (),
                                [] (std::byte left, std::uint8_t right) {
                                    return static_cast<std::uint8_t> (left) == right;
                                })) {
                reopen_locked (connection);
                return {fanout_receive_status_t::protocol_error, std::nullopt};
            }
            received_locked (connection, now);
            return {fanout_receive_status_t::beacon, std::nullopt};
        }
        if (parts.size () != 2) {
            reopen_locked (connection);
            return {fanout_receive_status_t::protocol_error, std::nullopt};
        }
        {
            /* Application publish records ride the cross-language channel
             * envelope: [JSON header, payload]. The classic-fanout consumer
             * never reads the flow pair — structural skip keeps Off nodes
             * from failing on it. */
            const auto header_bytes = parts.front ().bytes ();
            const auto header = messaging::envelope_codec_t{}.decode_header (
              zlink::message_t::from (std::vector<std::uint8_t> (
                reinterpret_cast<const std::uint8_t *> (header_bytes.data ()),
                reinterpret_cast<const std::uint8_t *> (header_bytes.data ())
                  + header_bytes.size ())),
              false);
            if (!header || header.value ().kind != messaging::message_kind_t::publish) {
                reopen_locked (connection);
                return {fanout_receive_status_t::protocol_error, std::nullopt};
            }
            const auto &envelope = header.value ();
            const auto body_bytes = parts[1].bytes ();
            protocol::application_payload_t payload{
              envelope.message_name, envelope.content_type,
              std::vector<std::uint8_t> (
                reinterpret_cast<const std::uint8_t *> (body_bytes.data ()),
                reinterpret_cast<const std::uint8_t *> (body_bytes.data ()) + body_bytes.size ()),
              envelope.flow_id, envelope.flow_origin};
            received_locked (connection, now);
            auto topic = _received.topic ();
            auto retained = std::make_shared<zlink::topic_message_t> (_received);
            const auto wire_bytes = header_bytes.size () + body_bytes.size ();
            return {fanout_receive_status_t::application,
                    fanout_received_t{intent.routing_id, std::move (topic), std::move (payload),
                                      std::move (retained), wire_bytes}};
        }
    }
    _first_read_pending.store (false, std::memory_order_release);
    return {fanout_receive_status_t::no_data, std::nullopt};
}

void raw_fanout_subscriber_t::received_locked (connection_t &connection,
                                               std::chrono::steady_clock::time_point now) noexcept
{
    connection.ready = true;
    connection.reconnecting = false;
    connection.deadline = now + fanout_receive_deadline;
    connection.paused_at.reset ();
}

void raw_fanout_subscriber_t::resume_locked (connection_t &connection,
                                             std::chrono::steady_clock::time_point now) noexcept
{
    const auto paused_at = std::exchange (connection.paused_at, std::nullopt);
    if (paused_at && now > *paused_at)
        connection.deadline += now - *paused_at;
}

std::vector<std::vector<std::uint8_t>>
raw_fanout_subscriber_t::tick (std::chrono::steady_clock::time_point now)
{
    std::lock_guard lock (_mutex);
    std::vector<std::vector<std::uint8_t>> timed_out;
    for (auto &[intent, connection] : _connections) {
        if (connection.interest_lost
            || (connection.ready && !connection.paused_at && now >= connection.deadline)) {
            timed_out.push_back (intent.routing_id);
            reopen_locked (connection);
        }
    }
    return timed_out;
}

bool raw_fanout_subscriber_t::ready (const std::vector<std::uint8_t> &publisher_routing_id) const
{
    std::lock_guard lock (_mutex);
    return std::any_of (
      _connections.begin (), _connections.end (), [&publisher_routing_id] (const auto &entry) {
          return entry.first.routing_id == publisher_routing_id && entry.second.ready;
      });
}

void raw_fanout_subscriber_t::set_pollin_enabled (
  bool enabled, std::chrono::steady_clock::time_point now) noexcept
{
    std::exception_ptr failure;
    std::unique_lock lock (_mutex);
    if (_pollin_enabled == enabled)
        return;
    _pollin_enabled = enabled;
    _first_read_pending.store (enabled, std::memory_order_release);
    const auto events = enabled ? zlink::poll_event_flag_t::pollin : zlink::poll_event_flag_t::none;
    for (auto &[_, connection] : _connections) {
        // A deadline that already passed is an expiry, not a pause.
        if (!enabled && connection.ready && !connection.paused_at && now < connection.deadline)
            connection.paused_at = now;
        if (!connection.socket)
            continue;
        try {
            _poller->modify (*connection.socket, events);
        }
        catch (...) {
            // The poller kept the old interest: this socket would stay silent or
            // spin. The next tick replaces it and registers the current one.
            connection.interest_lost = true;
            failure = std::current_exception ();
        }
    }
    lock.unlock ();
    if (failure)
        _runtime_failures->report (std::move (failure));
}

std::size_t raw_fanout_subscriber_t::publisher_count () const
{
    std::lock_guard lock (_mutex);
    return _connections.size ();
}

std::vector<raw_fanout_connection_snapshot_t> raw_fanout_subscriber_t::connection_snapshots () const
{
    std::lock_guard lock (_mutex);
    std::vector<raw_fanout_connection_snapshot_t> snapshots;
    snapshots.reserve (_connections.size ());
    for (const auto &[intent, connection] : _connections) {
        auto state = raw_fanout_connection_state_t::disconnected;
        if (connection.ready)
            state = raw_fanout_connection_state_t::ready;
        else if (connection.reconnecting)
            state = raw_fanout_connection_state_t::reconnecting;
        else if (connection.socket)
            state = raw_fanout_connection_state_t::connecting;
        snapshots.push_back (
          raw_fanout_connection_snapshot_t{intent.routing_id, intent.lifecycle_generation, true,
                                           connection.ready, state, std::nullopt});
    }
    return snapshots;
}

bool raw_fanout_subscriber_t::connect_locked (std::vector<std::uint8_t> publisher_routing_id,
                                              std::uint64_t lifecycle_generation,
                                              std::string endpoint,
                                              bool automatic)
{
    if (_closed || !_context || publisher_routing_id.empty () || endpoint.empty ()) {
        return false;
    }
    if (_automatic_mode && *_automatic_mode != automatic) {
        return false;
    }
    _automatic_mode = automatic;
    publisher_intent_key_t intent{std::move (publisher_routing_id), lifecycle_generation};
    if (_connections.contains (intent)) {
        return false;
    }
    connection_t connection;
    connection.endpoint = std::move (endpoint);
    connection.automatic = automatic;
    const auto [inserted, was_inserted] =
      _connections.emplace (std::move (intent), std::move (connection));
    if (!was_inserted) {
        return false;
    }
    try {
        reopen_locked (inserted->second);
        inserted->second.reconnecting = false;
    }
    catch (...) {
        close_connection_locked (inserted->second, _poller);
        _connections.erase (inserted);
        return false;
    }
    return true;
}

void raw_fanout_subscriber_t::close_connection_locked (connection_t &connection,
                                                       zlink::poller_t *poller)
{
    if (!connection.socket)
        return;
    if (connection.poller_slot != 0) {
        poller->remove (*connection.socket);
        connection.poller_slot = 0;
    }
    runtime_failure_collector_t::close_resources (connection.socket);
}
void raw_fanout_subscriber_t::reopen_locked (connection_t &connection)
{
    close_connection_locked (connection, _poller);
    auto socket = std::make_unique<zlink::sub_socket_t> (*_context);
    socket->options ().linger (std::chrono::milliseconds (0));
    apply_fanout_subscriptions (*socket, _application_topics);
    socket->connect (connection.endpoint);
    const auto events =
      _pollin_enabled ? zlink::poll_event_flag_t::pollin : zlink::poll_event_flag_t::none;
    // Zero means not registered, so every reopened socket needs its own slot.
    auto slot = next_fanout_poller_slot.fetch_add (1, std::memory_order_relaxed);
    if (slot == 0)
        slot = next_fanout_poller_slot.fetch_add (1, std::memory_order_relaxed);
    _poller->add (*socket, events, slot);
    connection.poller_slot = slot;
    connection.socket = std::move (socket);
    connection.interest_lost = false;
    connection.ready = false;
    connection.reconnecting = true;
    connection.deadline = {};
    connection.paused_at.reset ();
}

} // namespace zlink::framework::runtime::fanout
