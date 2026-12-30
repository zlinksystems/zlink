/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/streams/stream_host_service_internal.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/diagnostics/session_binding_diagnostics.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/streams/stream_host_ingress.hpp"
#include <service_wire_validator.generated.hpp>
#include "runtime/timers/async_delay.hpp"
#include <boost/asio/post.hpp>
#include <exception>
#include <span>
#include <tuple>

namespace zlink::framework::runtime
{

using stream_host_detail::session_creation_failed_diagnostic;

namespace
{

constexpr auto session_replacement_close_delay = std::chrono::milliseconds (
  protocol::service_wire::CONSTANTS.actor_binding_replacement_close_delay_ms);

constexpr auto session_binding_retirement_timeout = std::chrono::seconds (5);

std::string_view rid_lookup_key (std::span<const std::byte> rid) noexcept
{
    return {reinterpret_cast<const char *> (rid.data ()), rid.size ()};
}

std::string_view rid_lookup_key (const zlink::routing_id_t &rid) noexcept
{
    return rid_lookup_key (std::as_bytes (std::span (rid.data (), rid.size ())));
}

} // namespace

stream_host_service_t::listener_t::replacement_session_state_t::replacement_session_state_t (
  zlink::routing_id_t session_rid_,
  stream_t stream_,
  std::function<void ()> close_connection_,
  detail::stream_runtime_t::actor_binding_replaced_dispatch_t dispatch_replacement_,
  detail::actor_gateway_runtime_t actor_gateway_,
  std::shared_ptr<runtime_failure_collector_t> failures_) :
    session_rid (std::move (session_rid_)),
    stream (std::move (stream_)),
    close_connection (std::move (close_connection_)),
    dispatch_replacement (std::move (dispatch_replacement_)),
    actor_gateway (std::move (actor_gateway_)),
    failures (std::move (failures_))
{
}

stream_host_service_t::listener_t::replacement_session_state_t::~replacement_session_state_t ()
{
    deactivate ();
}

void stream_host_service_t::listener_t::replacement_session_state_t::deactivate () noexcept
{
    std::shared_ptr<detail::bound_session_replacement_handler_t> registered;
    {
        const std::lock_guard lock (gate);
        accepting_replacements = false;
        registered = std::move (handler);
    }
    if (!registered)
        return;
    try {
        actor_gateway.unregister_bound_session_replacement_handler (session_rid, registered);
    }
    catch (...) {
        failures->report (std::current_exception ());
    }
}

task_t<void> stream_host_service_t::listener_t::replacement_session_state_t::dispatch_if_active (
  stream_t &dispatch_stream, std::string actor_id)
{
    detail::stream_runtime_t::actor_binding_replaced_dispatch_t dispatch;
    {
        const std::lock_guard lock (gate);
        if (!accepting_replacements || !dispatch_replacement) {
            return task_t<void> (result_t<void>::success ());
        }
        dispatch = dispatch_replacement;
    }
    return dispatch (dispatch_stream, std::move (actor_id));
}

bool stream_host_service_t::listener_t::replacement_session_state_t::exact (
  const runtime::protocol::bound_session_replaced_t &replacement)
{
    const auto &retired = replacement.retired_session;
    const auto found = actor_bindings.find (replacement.actor_authority.actor_id);
    return found != actor_bindings.end ()
           && found->second.object_generation == replacement.actor_authority.object_generation
           && found->second.binding_generation == retired.retired_binding_generation;
}

/* zlink.stream.connections.* (runtime-metrics §4.1): session accept and
 * close on the server edge; reconnect attempts belong to the connector. */
void stream_host_service_t::listener_t::register_active_stream (
  const stream_t &stream,
  std::function<void (stream_close_reason_t, std::string)> request_terminate)
{
    // The session identity is set before registration.
    std::string key (rid_lookup_key (stream.routing_id ().value ()));
    _active_streams_lane
      .run ([this, key = std::move (key), stream,
             request_terminate = std::move (request_terminate)] () mutable {
          _active_streams.insert_or_assign (
            std::move (key), active_session_t{stream, std::move (request_terminate)});
      })
      .get ();
}

void stream_host_service_t::listener_t::unregister_active_stream (const stream_t &stream)
{
    const auto rid = stream.routing_id ().value ();
    if (const auto queue = _ingress.queue ()) {
        if (const auto identity = queue->connection (_stream.name, rid))
            queue->ended (*identity);
    }
    _active_streams_lane
      .run ([this, &stream, &rid] {
          const auto found = _active_streams.find (rid_lookup_key (rid));
          if (found != _active_streams.end ()
              && found->second.stream.session_id () == stream.session_id ())
              _active_streams.erase (found);
      })
      .get ();
}

void stream_host_service_t::listener_t::push_admission (
  std::shared_ptr<const std::vector<admission_queue::delivery_t>> deliveries)
{
    using namespace admission_queue;
    const auto report_failure = [weak = weak_from_this ()] (const result_t<void> &result) {
        if (!result) {
            if (const auto owner = weak.lock ())
                owner->report_admission_error (result.exception ());
        }
    };
    auto posted = _active_streams_lane.run_task (
      [self = shared_from_this (), deliveries = std::move (deliveries), report_failure] {
          for (const auto &delivery : *deliveries) {
              if (delivery.session.stream != self->_stream.name)
                  continue;
              const auto target =
                self->_active_streams.find (rid_lookup_key (delivery.session.rid));
              if (target == self->_active_streams.end ()
                  || self->_runtime.session_closed (target->second.stream).stop_requested ())
                  continue;
              const auto *name = std::holds_alternative<position_t> (delivery.value)
                                   ? client_position_packet
                                   : client_ticket_packet;
              try {
                  auto sent = self->_runtime.write_admission_packet (
                    target->second.stream, name, client_payload (delivery.value));
                  detail::observe_task_completion (sent, report_failure);
              }
              catch (const std::exception &) {
                  self->report_admission_error (std::current_exception ());
              }
          }
      });
    detail::observe_task_completion (posted, report_failure);
}

void stream_host_service_t::listener_t::report_admission_error (std::exception_ptr error)
{
    report_control_failure ([&] { return error; });
}

std::size_t stream_host_service_t::listener_t::active_session_count ()
{
    const auto active =
      _active_streams_lane.run ([this] { return _active_streams.size (); }).get ();
    const std::lock_guard lock (_core_sessions_mutex);
    return active + _retiring_sessions.size ();
}

stream_host_service_t::listener_t::accepted_stream_packet_t::accepted_stream_packet_t (
  std::shared_ptr<listener_t> owner, application_job_queue_t::permit_t reserved) :
    listener (std::move (owner)), permit (std::move (reserved))
{
    ++listener->_accepted_packet_callbacks;
}

stream_host_service_t::listener_t::accepted_stream_packet_t::~accepted_stream_packet_t ()
{
    if (--listener->_accepted_packet_callbacks == 0 && listener->_waiting_for_packet_callbacks) {
        const std::lock_guard lock (listener->_accepted_packet_callbacks_mutex);
        listener->_accepted_packet_callbacks_changed.notify_all ();
    }
}

bool stream_host_service_t::listener_t::wait_for_accepted_callbacks_until (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    std::unique_lock lock (_accepted_packet_callbacks_mutex);
    // Publish the waiter before sampling the count. The last completion either
    // sees the waiter and synchronizes with wait_until or precedes the sample.
    _waiting_for_packet_callbacks = true;
    const bool settled = _accepted_packet_callbacks_changed.wait_until (
      lock, deadline, [this] { return _accepted_packet_callbacks == 0; });
    _waiting_for_packet_callbacks = false;
    return settled;
}

void stream_host_service_t::listener_t::wait_for_application_return ()
{
    wait_for_accepted_callbacks_until (std::chrono::steady_clock::time_point::max ());
    for (auto &stream : callback_streams ())
        _runtime.drain_async_dispatch (stream);
}

std::string stream_host_service_t::listener_t::running_application ()
{
    std::string record;
    for (auto &stream : callback_streams ())
        record += _runtime.running_application (stream);
    return record;
}

std::vector<stream_t> stream_host_service_t::listener_t::callback_streams ()
{
    auto streams = _active_streams_lane
                     .run ([this] {
                         std::vector<stream_t> streams;
                         for (const auto &[_, session] : _active_streams)
                             streams.push_back (session.stream);
                         return streams;
                     })
                     .get ();
    {
        std::lock_guard lock (_core_sessions_mutex);
        for (const auto &[_, session] : _retiring_sessions)
            streams.push_back (session.stream);
    }
    return streams;
}

void stream_host_service_t::listener_t::begin_drain_sessions ()
{
    // The host has sealed new admission. An ingress that accepted a
    // session before the seal must publish it before the drain sweep.
    const std::lock_guard lock (_core_sessions_mutex);
    force_close_sessions (stream_close_reason_t::server_drain, "server drain");
}

void stream_host_service_t::listener_t::notify_sessions_closing (stream_close_reason_t reason,
                                                                 std::string_view diagnostic)
{
    auto streams = _active_streams_lane
                     .run ([this] {
                         std::vector<stream_t> active;
                         active.reserve (_active_streams.size ());
                         for (const auto &[_, entry] : _active_streams)
                             active.push_back (entry.stream);
                         return active;
                     })
                     .get ();
    for (auto &stream : streams) {
        _runtime.send_session_closing (stream, reason, diagnostic);
    }
}

/* Forced teardown (graceful-drain-handoff §7): the notified sessions are
 * closed so the reason the client keeps is the forced one — a lingering
 * connection would later be re-labeled by the liveness loop. */
void stream_host_service_t::listener_t::force_close_sessions (stream_close_reason_t reason,
                                                              std::string_view diagnostic)
{
    _active_streams_lane
      .run ([this, reason, diagnostic = std::string (diagnostic)] {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
          if (_shutdown_test_hooks.before_terminate)
              _shutdown_test_hooks.before_terminate (state_lane_t::current ()
                                                     == &_active_streams_lane);
#endif
          for (auto &[_, entry] : _active_streams)
              entry.request_terminate (reason, diagnostic);
      })
      .get ();
}

const char *
stream_host_service_t::listener_t::liveness_close_label (stream_close_reason_t reason) noexcept
{
    switch (reason) {
        case stream_close_reason_t::idle_timeout:
            return "idle_timeout";
        case stream_close_reason_t::heartbeat_timeout:
            return "heartbeat_timeout";
        case stream_close_reason_t::server_drain:
            return "server_shutdown";
        case stream_close_reason_t::protocol_error:
            return "protocol_error";
        default:
            return "transport_error";
    }
}

void stream_host_service_t::listener_t::record_connection_opened () const
{
    if (_opened_metric)
        _opened_metric->Add (1, {{"transport", _metric_transport}});
    if (_active_metric)
        _active_metric->Add (1, {{"transport", _metric_transport}});
}

void stream_host_service_t::listener_t::record_connection_closed (const char *close_reason) const
{
    if (_closed_metric)
        _closed_metric->Add (1, {{"transport", _metric_transport}, {"close_reason", close_reason}});
    if (_active_metric)
        _active_metric->Add (-1, {{"transport", _metric_transport}});
}

bool stream_host_service_t::listener_t::draining () const noexcept
{
    return _host._admission.load () == admission_t::sealed
           || (_drain_flag && _drain_flag->load (std::memory_order_acquire));
}

/* flow-correlation §4.3: session dispatch failures surface as error
 * events carrying the inbound flow pair, so one grep catches the
 * healthy and failing lines of the same flow. */
template <typename FailureFactory>
void stream_host_service_t::listener_t::report_packet_failure (
  const stream_header_t &header, const FailureFactory &failure_factory) const
{
    detail::dispatch_error_reporter_t (_runtime.dispatch_options_ref ()).report_lazy ([&] {
        auto [reason, exception] = failure_factory ();
        message_dispatch_error_event_t event{
          dispatch_error_surface_t::stream_session,
          header.kind () == stream_message_kind_t::request ? dispatch_message_kind_t::request
                                                           : dispatch_message_kind_t::send,
          reason,
          header.kind () == stream_message_kind_t::request ? dispatch_error_action_t::reply_error
                                                           : dispatch_error_action_t::drop,
          std::string (header.packet_name ()),
          std::nullopt,
          std::nullopt,
          std::nullopt,
          std::nullopt,
          std::nullopt,
          header.correlation_id () ? std::make_optional (std::string (*header.correlation_id ()))
                                   : std::nullopt,
          std::move (exception)};
        if (auto flow = header.flow_id ()) {
            event.flow_id = std::string (*flow);
            event.flow_origin = header.flow_origin ();
        }
        return event;
    });
}

void stream_host_service_t::listener_t::report_packet_dispatch_error (
  const stream_header_t &header, const result_t<void> &dispatched) const
{
    report_packet_failure (header, [&] {
        return std::pair{detail::dispatch_reason_from_error (dispatched.error ()),
                         dispatched.exception ()};
    });
}

packet_stream_session_t *stream_host_service_t::listener_t::create_session (
  service_provider_t &services, const zlink::routing_id_t &rid, const stream_header_t *first_packet)
{
    try {
        return &_session_factory (services);
    }
    catch (...) {
        auto exception = std::current_exception ();
        if (_monitoring && _monitoring->diagnostics_logger.is_enabled (log_level_t::error)) {
            auto summary = detail::diagnostic_event_sink_t::exception_summary (exception);
            detail::diagnostic_event_sink_t::log_if_configured (
              _monitoring->diagnostics_logger, log_level_t::error,
              session_creation_failed_diagnostic,
              {{"stream_node", _stream.name},
               {"session_type", _stream.packet_session_name},
               {"error_type", std::move (summary.type)},
               {"error_message", std::move (summary.message)}});
        }
        const auto key = stateful::stream_session_registry_t::connection_key (rid);
        const std::lock_guard lock (_core_sessions_mutex);
        auto &admission = _core_sessions[key];
        if (!admission.rejection_retirement) {
            retire_core_rejection_locked (admission);
            _core_creation_failures.emplace (
              key, creation_failure_t{
                     rid, first_packet ? std::optional (*first_packet) : std::nullopt, exception});
        }
        return nullptr;
    }
}

void stream_host_service_t::listener_t::finish_creation_failures ()
{
    // A disconnect in this monitor turn cancels any pending reply and closing frame.
    decltype (_core_creation_failures) failures;
    {
        const std::lock_guard lock (_core_sessions_mutex);
        failures.swap (_core_creation_failures);
    }
    for (auto &[_, failed] : failures) {
        try {
            if (failed.first) {
                const auto flow = _runtime.receive_packet (*failed.first, failed.rid);
                report_packet_failure (*failed.first, [&] {
                    return std::pair{dispatch_error_reason_t::session_creation_failed,
                                     failed.exception};
                });
            }
            reject_core_session (failed.rid, failed.first ? &*failed.first : nullptr);
        }
        catch (const std::exception &) {
            report_control_failure ([] { return std::current_exception (); });
            disconnect_core_peer (failed.rid, "transport_error");
        }
    }
}

bool stream_host_service_t::listener_t::begin_actor_binding_replacement (
  const std::shared_ptr<replacement_session_state_t> &state,
  const runtime::protocol::bound_session_replaced_t &replacement,
  std::string_view receiving_mesh_name)
{
    std::unique_lock admission_lock (state->gate);
    if (!state->accepting_replacements || state->closing.load (std::memory_order_acquire)) {
        return false;
    }
    std::shared_ptr<detail::mesh_node_runtime_t> mesh_node;
    if (!receiving_mesh_name.empty ()) {
        mesh_node = find_mesh_node (receiving_mesh_name);
    } else if (const auto found = state->actor_bindings.find (replacement.actor_authority.actor_id);
               found != state->actor_bindings.end ()) {
        mesh_node = found->second.mesh_node.lock ();
    }
    if (!mesh_node) {
        trace_stream_host ("actor-binding-replacement-rejected", _stream, std::nullopt,
                           "reason=mesh-mismatch", &_runtime.dispatch_options_ref ());
        return false;
    }
    const auto local = mesh_node->native_node ().status ();
    const auto owner = mesh_node->session_route_owner ();
    const auto &retired = replacement.retired_session;
    if (!owner) {
        detail::trace_session_binding_control_drop (
          _runtime.dispatch_options_ref (), replacement.actor_authority.target_node_routing_id,
          replacement.actor_authority.actor_id, "boundSessionReplaced",
          message_flow_reason_t::location_unavailable);
        return false;
    }
    // Session-Actor binding §4: compare with this host's current descriptor identity.
    if (owner->lease_generation <= 0
        || !runtime::protocol::same_session_owner_identity (
          retired, {local.routing_id ().to_bytes (),
                    local.lifecycle_generation (),
                    owner->owner_id,
                    static_cast<std::uint64_t> (owner->lease_generation),
                    {},
                    0})
        || retired.session_routing_id != state->session_rid.to_bytes ()) {
        trace_stream_host ("actor-binding-replacement-rejected", _stream, std::nullopt,
                           "reason=session-fence-mismatch", &_runtime.dispatch_options_ref ());
        detail::trace_session_binding_control_drop (
          _runtime.dispatch_options_ref (), replacement.actor_authority.target_node_routing_id,
          replacement.actor_authority.actor_id, "boundSessionReplaced",
          owner->lease_generation <= 0 ? message_flow_reason_t::location_unavailable
                                       : message_flow_reason_t::stale_target);
        return false;
    }
    const auto found_binding = state->actor_bindings.find (replacement.actor_authority.actor_id);
    if (found_binding == state->actor_bindings.end ()
        || found_binding->second.mesh_node.lock ().get () != mesh_node.get ()
        || !state->exact (replacement)) {
        trace_stream_host ("actor-binding-replacement-rejected", _stream, std::nullopt,
                           "reason=binding-fence-mismatch", &_runtime.dispatch_options_ref ());
        return false;
    }
    state->closing.store (true, std::memory_order_release);
    trace_stream_host ("actor-binding-replacement-admitted", _stream, std::nullopt,
                       "actor=" + replacement.actor_authority.actor_id,
                       &_runtime.dispatch_options_ref ());

    const auto replacement_copy = replacement;
    const auto weak = std::weak_ptr<replacement_session_state_t> (state);
    auto deadline = std::make_shared<asio::steady_timer> (asio::system_executor{});
    deadline->expires_after (_session_replacement_callback_timeout);
    deadline->async_wait (
      [weak, replacement_copy, deadline] (const boost::system::error_code &error) {
          if (error)
              return;
          const auto current = weak.lock ();
          if (!current)
              return;
          std::function<void ()> close;
          {
              const std::lock_guard lock (current->gate);
              if (!current->closing.load (std::memory_order_acquire)
                  || !current->exact (replacement_copy))
                  return;
              close = current->close_connection;
          }
          if (close)
              close ();
      });

    const auto completed = [weak, replacement_copy, deadline] (const result_t<void> &) {
        try {
            deadline->cancel ();
        }
        catch (const boost::system::system_error &) {
        }
        auto delay = std::make_shared<asio::steady_timer> (asio::system_executor{});
        delay->expires_after (session_replacement_close_delay);
        delay->async_wait (
          [weak, replacement_copy, delay] (const boost::system::error_code &error) {
              if (error)
                  return;
              const auto current = weak.lock ();
              if (!current)
                  return;
              std::function<void ()> close;
              {
                  const std::lock_guard lock (current->gate);
                  if (!current->closing.load (std::memory_order_acquire)
                      || !current->exact (replacement_copy))
                      return;
                  close = current->close_connection;
              }
              if (close)
                  close ();
          });
    };
    const auto submitted = _runtime.dispatch_actor_binding_replaced_async (
      state->stream, replacement_copy.actor_authority.actor_id,
      [weak] (stream_t &dispatch_stream, std::string actor_id) {
          const auto current = weak.lock ();
          if (!current) {
              return task_t<void> (result_t<void>::success ());
          }
          return current->dispatch_if_active (dispatch_stream, std::move (actor_id));
      },
      completed);
    admission_lock.unlock ();
    if (!submitted)
        completed (submitted);
    return true;
}

std::shared_ptr<stream_host_service_t::listener_t::replacement_session_state_t>
stream_host_service_t::listener_t::register_replacement_session (
  const zlink::routing_id_t &session_rid,
  const stream_t &stream,
  std::function<void ()> close_connection,
  detail::stream_runtime_t::actor_binding_replaced_dispatch_t dispatch_replacement)
{
    auto actor_gateway = _services->get_required<detail::actor_gateway_runtime_t> ();
    auto state = std::make_shared<replacement_session_state_t> (
      session_rid, stream, std::move (close_connection), std::move (dispatch_replacement),
      actor_gateway, _runtime_failures);
    auto registered = actor_gateway.register_bound_session_replacement_handler (
      session_rid, [this, weak = std::weak_ptr<replacement_session_state_t> (state)] (
                     const runtime::protocol::bound_session_replaced_t &replacement,
                     std::string_view receiving_mesh_name) {
          if (const auto current = weak.lock ())
              return begin_actor_binding_replacement (current, replacement, receiving_mesh_name);
          return false;
      });
    {
        const std::lock_guard lock (state->gate);
        state->handler = std::move (registered);
    }
    return state;
}

std::shared_ptr<detail::mesh_node_runtime_t>
stream_host_service_t::listener_t::find_mesh_node (std::string_view mesh_name) const noexcept
{
    const auto found = _mesh_nodes.find (mesh_name);
    return found != _mesh_nodes.end () ? found->second : nullptr;
}

std::optional<runtime::stateful::stream_connection_t>
stream_host_service_t::listener_t::get_or_open_mesh_connection (
  const std::shared_ptr<session_mesh_bindings_t> &bindings,
  const std::shared_ptr<detail::mesh_node_runtime_t> &mesh_node,
  const zlink::routing_id_t &session_rid)
{
    const auto mesh_name = mesh_node->mesh_name ();
    {
        std::unique_lock lock (bindings->mutex);
        for (;;) {
            if (bindings->closing)
                return std::nullopt;
            const auto found = bindings->by_mesh.find (mesh_name);
            if (found != bindings->by_mesh.end ()) {
                if (!found->second.opening && found->second.connection.has_value ())
                    return *found->second.connection;
                bindings->cv.wait (lock);
                continue;
            }
            bindings->by_mesh.emplace (
              mesh_name, session_mesh_bindings_t::mesh_slot_t{mesh_node, std::nullopt, true});
            ++bindings->in_flight_opens;
            break;
        }
    }

    // Call sessions().open() outside bindings->mutex so bindings->mutex stays a leaf lock
    // and never inverts lock order with stream_session_registry_t's state lane.
    std::optional<runtime::stateful::stream_connection_t> opened;
    try {
        const auto key = runtime::stateful::stream_session_registry_t::connection_key (session_rid);
        opened = mesh_node->native_node ().sessions ().open (
          key,
          [this, session_rid, bindings] {
              if (!bindings->physical_close_requested.exchange (true, std::memory_order_acq_rel))
                  request_core_peer_disconnect (session_rid, "transport_error");
          },
          mesh_node->routing_id (), mesh_node->native_node ().status ().lifecycle_generation (),
          [this, session_rid, bindings] () -> task_t<void> {
              if (!bindings->physical_close_requested.exchange (true, std::memory_order_acq_rel))
                  _core_socket->disconnect_rid (session_rid);
              co_return;
          });
    }
    catch (...) {
        {
            const std::lock_guard lock (bindings->mutex);
            if (const auto found = bindings->by_mesh.find (mesh_name);
                found != bindings->by_mesh.end () && found->second.opening)
                bindings->by_mesh.erase (found);
            --bindings->in_flight_opens;
        }
        bindings->cv.notify_all ();
        throw;
    }

    bool close_aborted = false;
    {
        const std::lock_guard lock (bindings->mutex);
        if (bindings->closing) {
            if (const auto found = bindings->by_mesh.find (mesh_name);
                found != bindings->by_mesh.end () && found->second.opening)
                bindings->by_mesh.erase (found);
            close_aborted = true;
        } else {
            auto &slot = bindings->by_mesh[mesh_name];
            slot.mesh_node = mesh_node;
            slot.connection = *opened;
            slot.opening = false;
            --bindings->in_flight_opens;
        }
    }
    if (close_aborted) {
        (void) mesh_node->native_node ().sessions ().close (*opened);
        {
            const std::lock_guard lock (bindings->mutex);
            --bindings->in_flight_opens;
        }
        bindings->cv.notify_all ();
        return std::nullopt;
    }
    bindings->cv.notify_all ();
    return *opened;
}

void stream_host_service_t::listener_t::configure_disconnect (
  session_actor_manager_t &actors, std::shared_ptr<session_mesh_bindings_t> bindings)
{
    detail::session_actor_manager_access_t::bind_disconnect (
      actors,
      [bindings] (const actor_ref_t &actor,
                  std::uint64_t token) -> std::optional<runtime::stateful::stream_binding_t> {
          std::optional<session_mesh_bindings_t::entry_t> entry;
          {
              const std::lock_guard lock (bindings->mutex);
              const auto found =
                bindings->by_binding.find ({std::string (actor.actor_id ().value ()), token});
              if (found != bindings->by_binding.end ())
                  entry = found->second;
          }
          if (!entry || !entry->mesh_node)
              return std::nullopt;
          auto binding = entry->mesh_node->native_node ().sessions ().current_binding (
            std::string (actor.actor_id ().value ()));
          if (!binding || binding->connection != entry->connection
              || binding->binding_generation != token)
              binding.reset ();
          return binding;
      },
      [bindings] (runtime::stateful::stream_binding_t binding) -> task_t<void> {
          std::shared_ptr<detail::mesh_node_runtime_t> mesh_node;
          {
              const std::lock_guard lock (bindings->mutex);
              const auto found =
                bindings->by_binding.find ({binding.actor.key, binding.binding_generation});
              if (found != bindings->by_binding.end ()) {
                  mesh_node = found->second.mesh_node;
                  bindings->by_binding.erase (found);
              } else if (const auto by_mesh = bindings->by_mesh.find (binding.actor.mesh_name);
                         by_mesh != bindings->by_mesh.end ()) {
                  mesh_node = by_mesh->second.mesh_node;
              }
          }
          if (mesh_node)
              (void) mesh_node->native_node ().sessions ().unbind (binding);
          co_return;
      });
}

request_task_t<void> stream_host_service_t::listener_t::bind_actor_session (
  std::shared_ptr<session_mesh_bindings_t> bindings,
  zlink::routing_id_t session_rid,
  actor_ref_t actor,
  std::shared_ptr<replacement_session_state_t> replacement,
  std::uint64_t binding_generation,
  std::function<void ()> publish_client_binding)
{
    auto *const services = _services;
    const auto binding_deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    if (_mesh_nodes.empty ()) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "STREAM Actor dispatch MeshNode is not started");
    }
    auto actor_route = co_await services->get_required<actor_address_resolver_t> ()
                         .resolve_actor_session_binding_address (actor);
    if (!actor_route) {
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "Actor session binding route is unavailable");
    }
    // Session-Actor binding §3 & §4: select the MeshNode for this binding by MeshName.
    const auto mesh_node = find_mesh_node (actor_route->mesh_name);
    if (!mesh_node) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "Actor MeshNode is not configured on this host");
    }
    const auto local_node = co_await mesh_node->routing_id_async ();
    if (!local_node) {
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "STREAM Actor dispatch MeshNode is not ready");
    }
    const auto opened_connection = get_or_open_mesh_connection (bindings, mesh_node, session_rid);
    if (!opened_connection) {
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "STREAM session is closing");
    }
    const auto transport_connection = *opened_connection;
    runtime::stateful::stream_binding_t binding;
    runtime::stateful::stateful_error_t error;
    if (local_node->to_hex () == actor_route->node_rid.to_hex ()) {
        const auto native_actor = runtime::host::public_host_runtime_t::remote_actor_ref (
          actor_route->node_rid, std::string (actor.actor_id ().value ()),
          actor.object_generation ());
        const auto resolved = co_await mesh_node->native_node ().resolve_actor_async (native_actor);
        if (!resolved) {
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "Framework STREAM Actor is not ready for session binding");
        }
        const auto verified_actor =
          detail::make_local_application_actor_session_ref (*resolved, actor, *actor_route);
        if (!verified_actor) {
            throw verified_actor.error ()
              ? *verified_actor.error ()
              : framework_exception_t (framework_error_kind_t::internal_failure,
                                       "Local Actor session binding failed");
        }
        binding = {transport_connection, binding_generation, verified_actor.value (),
                   actor_route->node_generation,
                   static_cast<std::uint64_t> (actor_route->owner.lease_generation)};
    } else {
        binding = {transport_connection, binding_generation,
                   runtime::stateful::object_ref_t{
                     runtime::stateful::object_kind_t::actor,
                     std::string (actor.actor_id ().value ()), actor.object_generation (),
                     actor_route->authority_owner_generation, actor_route->mesh_name,
                     actor_route->node_rid.to_string ()},
                   actor_route->node_generation,
                   static_cast<std::uint64_t> (actor_route->owner.lease_generation)};
    }

    result_t<void> recorded = result_t<void>::success ();
    decltype (replacement->actor_bindings)::node_type prepared_replacement;
    if (replacement) {
        decltype (replacement->actor_bindings) prepared;
        prepared.emplace (std::string (actor.actor_id ().value ()),
                          replacement_session_state_t::actor_binding_t{
                            actor.object_generation (), binding_generation, mesh_node});
        prepared_replacement = prepared.extract (prepared.begin ());
    }
    auto &native_owner = mesh_node->native_node ();
    const auto mesh_session_registry =
      std::shared_ptr<runtime::stateful::stream_session_registry_t> (
        native_owner.shared_from_this (), &native_owner.sessions ());
    const auto publish_session_route = [&] {
        const auto local_status = mesh_node->native_node ().status ();
        // Session-Actor binding §4: this host is the Session owner; its
        // identity is its own descriptor value. Without one there is no binding.
        const auto local_owner = mesh_node->session_route_owner ();
        if (!local_owner || local_owner->lease_generation <= 0)
            return result_t<void>::failure (framework_error_kind_t::unavailable,
                                            "Session owner has no live descriptor");
        auto actor_gateway = services->get_required<detail::actor_gateway_runtime_t> ();
        auto transition = actor_gateway.record_bound_session_route_transition (
          actor,
          detail::actor_bound_session_route_t{
            *local_node, session_rid, actor.object_generation (),
            local_status.lifecycle_generation (), binding.actor.authority_owner_generation,
            static_cast<std::uint64_t> (actor_route->owner.lease_generation),
            binding.binding_generation, 0, 0, false, local_owner->owner_id,
            static_cast<std::uint64_t> (local_owner->lease_generation), actor_route->mesh_name,
            mesh_node, mesh_session_registry},
          [&] {
              if (publish_client_binding)
                  publish_client_binding ();
              if (replacement) {
                  const std::lock_guard lock (replacement->gate);
                  prepared_replacement.mapped ().binding_generation = binding.binding_generation;
                  const auto previous =
                    replacement->actor_bindings.find (prepared_replacement.key ());
                  if (previous != replacement->actor_bindings.end ())
                      previous->second = prepared_replacement.mapped ();
                  else
                      replacement->actor_bindings.insert (std::move (prepared_replacement));
              }
              {
                  const std::lock_guard lock (bindings->mutex);
                  if (!bindings->closing) {
                      bindings->by_binding.insert_or_assign (
                        {std::string (actor.actor_id ().value ()), binding.binding_generation},
                        session_mesh_bindings_t::entry_t{mesh_node, transport_connection});
                  }
              }
          });
        if (!transition) {
            return result_t<void>::failure (detail::failure_kind (transition),
                                            transition.error ()
                                              ? transition.error ()->what ()
                                              : "bound Session route registration failed");
        }
        if (actor_gateway.trace_bound_session_send_stage_enabled ()) {
            actor_gateway.trace_bound_session_send_stage (
              actor.actor_id ().value (), "session_owner_route_publish",
              [&] {
                  return "session_rid=" + session_rid.to_hex ()
                         + " binding_generation=" + std::to_string (binding.binding_generation)
                         + " replaced=" + (transition.value ().changed ? "true" : "false");
              },
              &session_rid);
        }
        return result_t<void>::success ();
    };
    auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
      binding_deadline - std::chrono::steady_clock::now ());
    auto &sessions = mesh_node->native_node ().sessions ();
    const auto reserved_actor_key = binding.actor.key;
    const auto reserved_generation = binding_generation;
    const auto reserved =
      sessions.begin_bind (transport_connection, reserved_actor_key,
                           binding.actor.object_generation, reserved_generation);
    if (reserved != runtime::stateful::stateful_error_t::none)
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "Framework could not reserve STREAM actor binding");
    std::optional<runtime::stateful::stream_binding_t> unpublished;
    std::exception_ptr failure;
    try {
        if (remaining <= std::chrono::milliseconds::zero ()) {
            recorded = result_t<void>::failure (framework_error_kind_t::deadline_exceeded,
                                                "Actor session binding deadline elapsed");
        } else {
            const auto accepted_binding =
              co_await detail::request_submission (mesh_node->bind_application_actor_session (
                actor, session_rid, binding.binding_generation, *actor_route, remaining));
            binding.binding_generation = accepted_binding.binding_generation;
            binding.actor.authority_owner_generation = accepted_binding.authority_owner_generation;
            // An idempotent bind can return an already published generation.
            if (binding.binding_generation == reserved_generation)
                unpublished = binding;
        }
        if (recorded) {
            std::tie (error, binding) = sessions.bind_remote (
              transport_connection, binding.actor, binding.target_node_generation,
              binding.owner_lease_generation,
              [&] (const runtime::stateful::stream_binding_t &committed) {
                  binding = committed;
                  recorded = publish_session_route ();
                  return recorded ? runtime::stateful::stateful_error_t::none
                                  : runtime::stateful::stateful_error_t::conflict;
              },
              binding.binding_generation);
            if (error != runtime::stateful::stateful_error_t::none)
                recorded =
                  result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                           "Framework rejected STREAM actor binding publication");
        }
        if (recorded) {
            co_return;
        }
        throw recorded.error () ? *recorded.error ()
                                : framework_exception_t (framework_error_kind_t::internal_failure,
                                                         "Framework STREAM actor binding failed");
    }
    catch (...) {
        failure = std::current_exception ();
    }
    sessions.cancel_bind (transport_connection, reserved_actor_key, reserved_generation);
    if (unpublished) {
        // No Session turn can notify this binding (§7). Compensate only the
        // accepted generation, preserving the original publication failure.
        if (local_node->to_hex () == actor_route->node_rid.to_hex ()) {
            const auto local = mesh_node->native_node ().status ();
            (void) services->get_required<detail::actor_gateway_runtime_t> ()
              .retire_bound_session_route (actor, *local_node, local.lifecycle_generation (),
                                           session_rid, unpublished->binding_generation);
        } else {
            (void) co_await runtime::await_result (mesh_node->retire_application_actor_session (
              *unpublished, session_rid, session_binding_retirement_timeout));
        }
    }
    std::rethrow_exception (failure);
}

/* Coroutine: parameters are taken by value because the detached async
 * wrapper's frame unwinds before the first resume. */
task_t<void> stream_host_service_t::listener_t::retire_actor_session_bindings (
  std::shared_ptr<session_mesh_bindings_t> bindings,
  session_actor_manager_t &actors,
  detail::bound_session_stop_reason_t reason)
{
    if (!bindings)
        co_return;
    std::vector<session_mesh_bindings_t::entry_t> opened;
    {
        std::unique_lock lock (bindings->mutex);
        bindings->closing = true;
        bindings->cv.notify_all ();
        bindings->cv.wait (lock, [&] { return bindings->in_flight_opens == 0; });
        opened.reserve (bindings->by_mesh.size ());
        for (auto &[mesh_name, slot] : bindings->by_mesh) {
            (void) mesh_name;
            if (slot.mesh_node && slot.connection.has_value ())
                opened.push_back (
                  session_mesh_bindings_t::entry_t{std::move (slot.mesh_node), *slot.connection});
        }
        bindings->by_mesh.clear ();
        bindings->by_binding.clear ();
    }
    co_await detail::session_actor_manager_access_t::disconnect_async (actors, reason, [&] {
        std::vector<runtime::stateful::stream_binding_t> closed_bindings;
        for (const auto &entry : opened) {
            if (!entry.mesh_node)
                continue;
            auto closed = entry.mesh_node->native_node ().sessions ().close (entry.connection);
            closed_bindings.insert (closed_bindings.end (),
                                    std::make_move_iterator (closed.bindings.begin ()),
                                    std::make_move_iterator (closed.bindings.end ()));
        }
        return closed_bindings;
    });
}

void stream_host_service_t::listener_t::retire_actor_session_bindings_async (
  std::shared_ptr<session_mesh_bindings_t> bindings,
  session_actor_manager_t &actors,
  detail::bound_session_stop_reason_t reason,
  std::function<void ()> completed)
{
    auto pending = std::make_shared<task_t<void>> (
      retire_actor_session_bindings (std::move (bindings), actors, reason));
    detail::observe_task_completion (
      *pending, [pending, completed = std::move (completed)] (const result_t<void> &) mutable {
          if (completed)
              completed ();
      });
}

void stream_host_service_t::listener_t::track_retiring_session (std::string retirement_id,
                                                                std::shared_ptr<const void> owner,
                                                                stream_t stream)
{
    {
        const std::lock_guard lock (_core_sessions_mutex);
        _retiring_sessions.emplace (std::move (retirement_id),
                                    retiring_session_t{std::move (owner), std::move (stream)});
        ++_core_sessions_revision;
    }
    _core_sessions_changed.notify_all ();
}

void stream_host_service_t::listener_t::forget_retiring_session (const std::string &retirement_id,
                                                                 const void *owner) noexcept
{
    {
        const std::lock_guard lock (_core_sessions_mutex);
        const auto found = _retiring_sessions.find (retirement_id);
        if (found != _retiring_sessions.end () && found->second.owner.get () == owner) {
            _retiring_sessions.erase (found);
            ++_core_sessions_revision;
        }
    }
    _core_sessions_changed.notify_all ();
}

void stream_host_service_t::listener_t::wait_for_retiring_sessions () noexcept
{
    for (;;) {
        std::vector<stream_t> retiring;
        std::uint64_t observed_revision = 0;
        {
            std::lock_guard lock (_core_sessions_mutex);
            if (_retiring_sessions.empty ()) {
                return;
            }
            observed_revision = _core_sessions_revision;
            retiring.reserve (_retiring_sessions.size ());
            for (const auto &[_, session] : _retiring_sessions)
                retiring.push_back (session.stream);
        }
        for (auto &stream : retiring) {
            _runtime.drain_async_dispatch (stream);
            std::function<void ()> finalize;
            {
                std::lock_guard lock (_core_sessions_mutex);
                auto found = _retiring_sessions.find (stream.session_id ());
                if (found != _retiring_sessions.end ())
                    finalize = std::move (found->second.after_callbacks);
            }
            if (finalize)
                finalize ();
        }
        std::unique_lock lock (_core_sessions_mutex);
        if (_retiring_sessions.empty ()) {
            return;
        }
        _core_sessions_changed.wait (lock, [this, observed_revision] {
            return _retiring_sessions.empty () || _core_sessions_revision != observed_revision;
        });
    }
}

} // namespace zlink::framework::runtime
