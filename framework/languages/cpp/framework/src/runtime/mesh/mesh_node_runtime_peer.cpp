/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_runtime_internal.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/timers/async_delay.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <exception>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <utility>

namespace zlink::framework::detail
{
using mesh_node_runtime_internal::configuration_error;

struct mesh_node_runtime_t::message_follow_subscription_state_t
{
    struct dispatch_frame_t
    {
        message_follow_subscription_state_t *state = nullptr;
        dispatch_frame_t *previous = nullptr;
    };

    explicit message_follow_subscription_state_t (
      std::function<void (const runtime::protocol::message_follow_notice_t &)> callback) :
        handler (std::move (callback))
    {
    }

    bool begin_dispatch () noexcept
    {
        std::lock_guard lock (mutex);
        if (!active)
            return false;
        ++in_flight;
        return true;
    }

    void finish_dispatch () noexcept
    {
        std::function<void (const runtime::protocol::message_follow_notice_t &)> retired_handler;
        {
            std::lock_guard lock (mutex);
            assert (in_flight != 0);
            if (!active && in_flight == 1) {
                retired_handler = std::move (handler);
            } else {
                --in_flight;
                terminal.notify_all ();
                return;
            }
        }
        retired_handler = nullptr;
        std::lock_guard lock (mutex);
        --in_flight;
        terminal.notify_all ();
    }

    void deactivate_and_wait () noexcept
    {
        std::size_t current_thread_dispatches = 0;
        for (auto *frame = current_dispatch; frame != nullptr; frame = frame->previous) {
            if (frame->state == this)
                ++current_thread_dispatches;
        }
        std::function<void (const runtime::protocol::message_follow_notice_t &)> retired_handler;
        {
            std::unique_lock lock (mutex);
            active = false;
            terminal.wait (lock, [this, current_thread_dispatches] {
                return in_flight <= current_thread_dispatches;
            });
            if (in_flight == 0)
                retired_handler = std::move (handler);
        }
    }

    std::mutex mutex;
    std::condition_variable terminal;
    bool active = true;
    std::size_t in_flight = 0;
    std::function<void (const runtime::protocol::message_follow_notice_t &)> handler;
    static thread_local dispatch_frame_t *current_dispatch;
};

thread_local mesh_node_runtime_t::message_follow_subscription_state_t::dispatch_frame_t
  *mesh_node_runtime_t::message_follow_subscription_state_t::current_dispatch = nullptr;

void mesh_node_runtime_t::configure_session_route_owner (
  std::function<std::optional<location_owner_token_t> ()> owner_resolver)
{
    if (!owner_resolver)
        throw configuration_error ("Session route owner resolver is required");
    _session_route_owner_resolver = std::move (owner_resolver);
    if (_node)
        _node->configure_session_route_owner (_session_route_owner_resolver);
}

std::optional<location_owner_token_t> mesh_node_runtime_t::session_route_owner () const
{
    return _session_route_owner_resolver ? _session_route_owner_resolver () : std::nullopt;
}

void mesh_node_runtime_t::configure_operation_owner_resolver (
  runtime::mesh::raw_mesh_node_owner_t::operation_owner_resolver_t resolver)
{
    if (_node)
        throw configuration_error (
          "Request operation owners must be configured before MeshNode start");
    _operation_owner_resolver = std::move (resolver);
}

std::optional<runtime::mesh::raw_mesh_node_owner_t::operation_owner_t>
mesh_node_runtime_t::local_operation_owner (runtime::foundation::call_id_t operation,
                                            std::uint64_t reply_route_id) const
{
    std::lock_guard lock (_peer_callback_gate->mutex);
    return _node ? _node->transport ().local_operation_owner (operation, reply_route_id)
                 : std::nullopt;
}

void mesh_node_runtime_t::configure_stateful_dispatch (
  stateful_dispatch_configuration_t configuration, runtime::live_location_reader_t *sources)
{
    if (!std::visit ([] (const auto &value) { return static_cast<bool> (value); }, configuration))
        throw configuration_error ("Stateful dispatch authority resolver is required");
    if (_node)
        throw configuration_error ("Stateful dispatch must be configured before MeshNode start");
    _stateful_dispatch_configuration = std::move (configuration);
    _request_sources = sources;
}

void mesh_node_runtime_t::configure_bound_session_operations (
  host::bound_session_operations_t operations)
{
    if (!operations.bind || !operations.send || !operations.replaced)
        throw configuration_error ("Bound Session operations must all be configured");
    if (_node)
        throw configuration_error (
          "Bound Session operations must be configured before MeshNode start");
    _bound_session_operations = std::move (operations);
}

void mesh_node_runtime_t::configure_late_session_route_update (
  std::function<void (const runtime::protocol::session_relocation_route_t &)> reporter)
{
    if (!reporter)
        throw configuration_error ("late Session route reporter is required");
    if (_node)
        throw configuration_error (
          "late Session route reporter must be configured before MeshNode start");
    _late_session_route_update_reporter = std::move (reporter);
}

mesh_node_runtime_t::message_follow_subscription_id_t
mesh_node_runtime_t::subscribe_message_follow_invalidation (
  std::function<void (const runtime::protocol::message_follow_notice_t &)> handler)
{
    if (!handler)
        throw std::invalid_argument ("Message Follow invalidation handler is required");
    auto state = std::make_shared<message_follow_subscription_state_t> (std::move (handler));
    return _message_follow_subscription_lane
      .run ([&] {
          auto subscription_id = _next_message_follow_subscription_id++;
          while (subscription_id == 0 || _message_follow_subscriptions.contains (subscription_id)) {
              subscription_id = _next_message_follow_subscription_id++;
          }
          _message_follow_subscriptions.emplace (subscription_id, std::move (state));
          return subscription_id;
      })
      .get ();
}

void mesh_node_runtime_t::unsubscribe_message_follow_invalidation (
  message_follow_subscription_id_t subscription_id) noexcept
{
    std::shared_ptr<message_follow_subscription_state_t> state;
    _message_follow_subscription_lane
      .run ([&] {
          const auto found = _message_follow_subscriptions.find (subscription_id);
          if (found == _message_follow_subscriptions.end ())
              return;
          state = std::move (found->second);
          _message_follow_subscriptions.erase (found);
      })
      .get ();
    if (!state)
        return;
    state->deactivate_and_wait ();
}

void mesh_node_runtime_t::dispatch_message_follow (
  const runtime::protocol::message_follow_notice_t &notice)
{
    spot_node_runtime_t spot (_state->spot_state);
    spot.invalidate_message_follow_route (notice);
    std::vector<std::shared_ptr<message_follow_subscription_state_t>> subscriptions;
    std::function<void (const runtime::protocol::actor_route_fence_t &)> actor_invalidator;
    _message_follow_subscription_lane
      .run ([&] {
          subscriptions.reserve (_message_follow_subscriptions.size ());
          for (const auto &[_, subscription] : _message_follow_subscriptions)
              subscriptions.push_back (subscription);
          actor_invalidator = _actor_route_invalidator;
      })
      .get ();
    if (actor_invalidator) {
        if (const auto *source =
              std::get_if<runtime::protocol::actor_route_fence_t> (&notice.source)) {
            try {
                actor_invalidator (*source);
            }
            catch (...) {
            }
        }
    }
    for (const auto &subscription : subscriptions) {
        if (!subscription->begin_dispatch ())
            continue;
        struct dispatch_guard_t
        {
            message_follow_subscription_state_t *state;
            message_follow_subscription_state_t::dispatch_frame_t frame;

            explicit dispatch_guard_t (message_follow_subscription_state_t *value) :
                state (value), frame{value, message_follow_subscription_state_t::current_dispatch}
            {
                message_follow_subscription_state_t::current_dispatch = &frame;
            }

            ~dispatch_guard_t ()
            {
                state->finish_dispatch ();
                message_follow_subscription_state_t::current_dispatch = frame.previous;
            }
        } dispatch_guard (subscription.get ());
        try {
            subscription->handler (notice);
        }
        catch (...) {
        }
    }
}

task_t<bool> mesh_node_runtime_t::activate_instance_spot_remote (
  const zlink::routing_id_t &target_node,
  runtime::protocol::instance_spot_activation_header_t request,
  std::optional<std::map<std::string, std::string>> metadata,
  runtime::protocol::application_payload_t application_payload,
  std::chrono::milliseconds timeout,
  host::instance_spot_activation_completion_t completion)
{
    if (!_node)
        co_return false;
    co_return co_await _node->activate_instance_spot_remote (
      target_node, std::move (request), std::move (metadata), std::move (application_payload),
      timeout, std::move (completion));
}

task_t<bool> mesh_node_runtime_t::send_instance_spot_activation_remote (
  const zlink::routing_id_t &target_node,
  runtime::protocol::instance_spot_activation_header_t request,
  std::optional<std::map<std::string, std::string>> metadata,
  runtime::protocol::application_payload_t application_payload)
{
    if (!_node)
        co_return false;
    co_return co_await _node->send_instance_spot_activation_remote (
      target_node, std::move (request), std::move (metadata), std::move (application_payload));
}

void mesh_node_runtime_t::request_stop (const std::shared_ptr<mesh_node_runtime_t> &node)
{
    if (!node->_node)
        return;
    // Target terminals can still own parked application requests.
    const auto failures = node->_state->spot_state->runtime_failures ();
    node->_active_application_callbacks.fetch_add (1, std::memory_order_relaxed);
    try {
        auto sealed = node->_node->seal_relocation_targets ();
        detail::observe_task_terminal (sealed, [node, failures] (const result_t<void> &result) {
            if (!result)
                failures->report (result.exception ());
            node->application_work_finished ();
        });
    }
    catch (...) {
        node->application_work_finished ();
        throw;
    }
}

void mesh_node_runtime_t::cancel_unsent_operations (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    if (!_node)
        return;
    try {
        (void) _node->transport ().cancel_unsent_operations (deadline);
    }
    catch (...) {
        if (_state && _state->spot_state && _state->spot_state->runtime_failures ())
            _state->spot_state->runtime_failures ()->report (std::current_exception ());
    }
}

void mesh_node_runtime_t::cancel_pending_dispatch_waits () noexcept
{
    spot_node_runtime_t (_state->spot_state).cancel_dispatch_waits ();
}

void mesh_node_runtime_t::disable_shutdown_linger () noexcept
{
    std::shared_ptr<host::public_host_runtime_t> node;
    {
        std::lock_guard lock (_peer_callback_gate->mutex);
        node = _node;
    }
    if (node)
        node->disable_shutdown_linger ();
}

void mesh_node_runtime_t::stop (
  std::optional<std::chrono::steady_clock::time_point> shutdown_deadline)
{
    // Stop timer producers before draining their serial/worker consumers, and
    // keep application instances alive until every admitted callback settles.
    spot_node_runtime_t spot_runtime (_state->spot_state);
    spot_runtime.request_stop ();
    spot_runtime.cancel_timers ();
    spot_runtime.cancel_pending_dispatch ();
    /* Seal new submissions first, then let every synchronous operation that
     * is already waiting on a completion settle at its original deadline.
     * The hosted-service drain also waits for callback-owned reservations.
     * Publishing the stopping terminal before this barrier would turn an
     * admitted Message Follow reply into shutdown and clear its slot. */
    {
        std::unique_lock completion_lock (_completion_mutex);
        _completion_ready.wait (completion_lock, [this] {
            return _active_completion_waiters.load (std::memory_order_acquire) == 0;
        });
    }
    _completion_ready.notify_all ();
    _state->lane.run_sync ([&] {
        _state->runtime_peer_connect = {};
        _state->runtime_peer_disconnect = {};
    });
    {
        std::unique_lock callback_lock (_peer_callback_gate->mutex);
        _peer_callback_gate->stopping = true;
        _peer_callback_gate->changed.wait (callback_lock,
                                           [this] { return _peer_callback_gate->active == 0; });
    }
    spot_runtime.cancel_pending_work (
      _delay_owner ? _delay_owner->stop_deadline ().value_or (std::chrono::steady_clock::now ())
                   : std::chrono::steady_clock::now ());
    if (!_node) {
        spot_runtime.release_native_handles ();
        return;
    }
    _node->transport ().mailbox ().bind_application_dispatch ({}, {});
    _node->transport ().clear_peer_connection_intents ();
    for (auto &[_, spot] : _spots)
        (void) spot.close ();
    _spots.clear ();
    _node->close (shutdown_deadline);
    spot_runtime.detach_native_node ();
    spot_runtime.release_native_handles ();
    std::shared_ptr<host::public_host_runtime_t> retired_node;
    {
        std::lock_guard lock (_peer_callback_gate->mutex);
        retired_node = std::move (_node);
    }
}

void mesh_node_runtime_t::configure_peer_reconcile (
  std::function<void (const std::vector<std::uint8_t> &)> request)
{
    if (_node)
        _node->configure_peer_reconcile (std::move (request));
}

void mesh_node_runtime_t::connect_peer (const zlink::routing_id_t &expected_routing_id,
                                        const std::string &endpoint,
                                        std::uint64_t expected_lifecycle_generation,
                                        std::string security_identity,
                                        bool automatic)
{
    if (!_node || endpoint.empty ())
        return;
    const auto node = _node;
    node->transport ().connect_peer_intent (endpoint, expected_routing_id,
                                            expected_lifecycle_generation,
                                            std::move (security_identity), automatic);
}

task_t<void> mesh_node_runtime_t::connect_peer_async (zlink::routing_id_t expected_routing_id,
                                                      std::string endpoint,
                                                      std::uint64_t expected_lifecycle_generation,
                                                      std::string security_identity,
                                                      bool automatic)
{
    if (!_node || endpoint.empty ())
        co_return;
    const auto node = _node;
    co_await node->transport ().connect_peer_intent_async (
      endpoint, expected_routing_id, expected_lifecycle_generation, std::move (security_identity),
      automatic);
}

void mesh_node_runtime_t::connect_peer (const std::string &endpoint, std::string security_identity)
{
    if (!_node || endpoint.empty ())
        return;
    const auto node = _node;
    node->transport ().connect_peer_intent (endpoint, std::nullopt, 0, "default", false);
    static_cast<void> (security_identity);
}

void mesh_node_runtime_t::expect_peer (const zlink::routing_id_t &expected_routing_id,
                                       const std::string &endpoint,
                                       std::uint64_t expected_lifecycle_generation,
                                       std::string security_identity)
{
    if (!_node || endpoint.empty ())
        return;
    _node->expect_peer (endpoint, expected_routing_id, expected_lifecycle_generation,
                        std::move (security_identity));
}

void mesh_node_runtime_t::forget_peer (const zlink::routing_id_t &expected_routing_id,
                                       const std::string &endpoint)
{
    if (!_node || endpoint.empty ())
        return;
    _node->forget_peer (endpoint, expected_routing_id);
}

task_t<void> mesh_node_runtime_t::expect_peer_async (zlink::routing_id_t expected_routing_id,
                                                     std::string endpoint,
                                                     std::uint64_t expected_lifecycle_generation,
                                                     std::string security_identity)
{
    if (!_node || endpoint.empty ())
        co_return;
    const auto node = _node;
    co_await node->expect_peer_async (endpoint, expected_routing_id, expected_lifecycle_generation,
                                      std::move (security_identity));
}

task_t<void> mesh_node_runtime_t::forget_peer_async (zlink::routing_id_t expected_routing_id,
                                                     std::string endpoint)
{
    if (!_node || endpoint.empty ())
        co_return;
    const auto node = _node;
    co_await node->forget_peer_async (endpoint, expected_routing_id);
}

void mesh_node_runtime_t::disconnect_peer (const std::string &endpoint) noexcept
{
    if (!_node || endpoint.empty ())
        return;
    const auto node = _node;
    try {
        node->transport ().disconnect_peer_intent (endpoint);
    }
    catch (...) {
    }
}

void mesh_node_runtime_t::disconnect_peer (const zlink::routing_id_t &expected_routing_id,
                                           const std::string &endpoint,
                                           bool automatic) noexcept
{
    if (!_node || endpoint.empty ())
        return;
    const auto node = _node;
    (void) _state->spot_state->runtime_failures ()->capture ([&] {
        const bool manual = automatic && _state->lane.run_sync ([&] {
            return retains_manual_peer_owned (*_state, expected_routing_id, endpoint);
        });
        if (!manual)
            node->transport ().disconnect_peer_intent (expected_routing_id, endpoint, automatic);
    });
}

bool mesh_node_runtime_t::retains_manual_peer_owned (const mesh_node_builder_state_t &state,
                                                     const zlink::routing_id_t &expected_routing_id,
                                                     const std::string &endpoint)
{
    return std::any_of (state.peer_connections.begin (), state.peer_connections.end (),
                        [&] (const auto &configured) {
                            return configured.endpoint == endpoint
                                   || (configured.expected_routing_id
                                       && *configured.expected_routing_id == expected_routing_id);
                        });
}

task_t<void> mesh_node_runtime_t::disconnect_peer_async (zlink::routing_id_t expected_routing_id,
                                                         std::string endpoint,
                                                         bool automatic)
{
    if (!_node || endpoint.empty ())
        co_return;
    const auto node = _node;
    try {
        bool manual = false;
        if (automatic) {
            manual =
              co_await _state->lane.run_task ([state = _state, endpoint, expected_routing_id] {
                  return retains_manual_peer_owned (*state, expected_routing_id, endpoint);
              });
        }
        if (!manual)
            co_await node->transport ().disconnect_peer_intent_async (expected_routing_id, endpoint,
                                                                      automatic);
    }
    catch (...) {
        (void) _state->spot_state->runtime_failures ()->capture ([] { throw; });
    }
}

task_t<host::spot_handle_t> mesh_node_runtime_t::get_or_create_spot_async (std::string spot_id)
{
    if (!_node) {
        throw configuration_error ("MeshNode has not started");
    }
    const auto &key = spot_id;
    if (const auto found = _spots.find (key); found != _spots.end ())
        co_return found->second;
    auto spot = co_await _node->get_or_create_spot_async (spot_id);
    _spots.emplace (key, spot);
    co_return spot;
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::send_to_spot (const std::string &source_spot_id,
                                   const zlink::routing_id_t &target_node_rid,
                                   const std::string &target_spot_id,
                                   std::uint64_t target_spot_generation,
                                   const std::vector<zlink::message_t> &parts,
                                   std::vector<std::uint8_t> metadata)
{
    if (!_node)
        throw configuration_error ("MeshNode has not started");
    co_return co_await _node->send_to_spot_from (source_spot_id, target_node_rid, target_spot_id,
                                                 target_spot_generation, parts,
                                                 zlink::send_flags_t::dontwait, metadata);
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::request_to_spot (const std::string &source_spot_id,
                                      const zlink::routing_id_t &target_node_rid,
                                      const std::string &target_spot_id,
                                      std::uint64_t target_spot_generation,
                                      const std::vector<zlink::message_t> &parts,
                                      host::pending_operation_t &operation_id,
                                      std::chrono::milliseconds timeout,
                                      std::vector<std::uint8_t> metadata)
{
    if (!_node)
        throw configuration_error ("MeshNode has not started");
    co_return co_await _node->request_to_spot_from (source_spot_id, target_node_rid, target_spot_id,
                                                    target_spot_generation, parts, operation_id,
                                                    zlink::send_flags_t::none, timeout, metadata);
}

host::actor_handle_t
mesh_node_runtime_t::create_actor (std::string actor_type,
                                   std::string actor_id,
                                   const std::vector<zlink::message_t> &creation_parts,
                                   std::chrono::milliseconds timeout)
{
    if (!_node) {
        throw configuration_error ("MeshNode has not started");
    }
    if (actor_id.empty ()) {
        throw configuration_error ("actor id is required");
    }
    (void) creation_parts;
    (void) timeout;
    return _node->create_actor (std::move (actor_type), std::move (actor_id));
}

task_t<zlink::submit_result_t> mesh_node_runtime_t::send_to_actor (
  const actor_ref_t &target,
  const std::vector<zlink::message_t> &parts,
  std::vector<std::uint8_t> metadata,
  std::uint64_t authority_owner_generation,
  std::uint64_t owner_lease_generation,
  std::optional<runtime::protocol::actor_message_header_t::bound_session_source_t>
    bound_session_source,
  std::uint64_t node_generation)
{
    if (!_node) {
        throw configuration_error ("MeshNode has not started");
    }
    co_return co_await _node->send_to_actor (target, parts, metadata, authority_owner_generation,
                                             owner_lease_generation,
                                             std::move (bound_session_source), node_generation);
}

task_t<zlink::submit_result_t> mesh_node_runtime_t::request_to_actor (
  const actor_ref_t &target,
  const std::vector<zlink::message_t> &parts,
  host::pending_operation_t &operation_id,
  std::chrono::milliseconds timeout,
  std::vector<std::uint8_t> metadata,
  std::uint64_t authority_owner_generation,
  std::uint64_t owner_lease_generation,
  std::optional<runtime::protocol::actor_message_header_t::bound_session_source_t>
    bound_session_source,
  std::uint64_t node_generation,
  runtime::foundation::operation_scope_t scope)
{
    if (!_node) {
        throw configuration_error ("MeshNode has not started");
    }
    co_return co_await _node->request_to_actor (
      target, parts, operation_id, timeout, metadata, authority_owner_generation,
      owner_lease_generation, std::move (bound_session_source), node_generation, scope);
}

zlink::context_t &mesh_node_runtime_t::native_context ()
{
    if (!_node) {
        throw configuration_error ("MeshNode has not started");
    }
    return _node->transport ().context ();
}

std::size_t mesh_node_runtime_t::admitted_peer_count () const
{
    if (!_node) {
        return 0;
    }
    const auto peers = _node->transport ().topology ().peers ();
    return std::count_if (peers.begin (), peers.end (),
                          [] (const auto &peer) { return peer.ready; });
}

bool mesh_node_runtime_t::has_admitted_peer (const zlink::routing_id_t &peer_rid,
                                             std::uint64_t lifecycle_generation) const
{
    return admitted_peer_epoch (peer_rid, lifecycle_generation).has_value ();
}

bool mesh_node_runtime_t::has_admitted_peer (const zlink::routing_id_t &peer_rid) const
{
    if (!_node)
        return false;
    const auto peer = _node->transport ().topology ().peer (peer_rid.to_bytes ());
    return peer && peer->ready
           && peer->descriptor.state == runtime::mesh::service_node_state_t::serving;
}

std::optional<std::uint64_t>
mesh_node_runtime_t::admitted_peer_epoch (const zlink::routing_id_t &peer_rid,
                                          std::uint64_t lifecycle_generation) const
{
    const auto native = pin_creation_node ();
    return native ? admitted_peer_epoch (*native, peer_rid, lifecycle_generation) : std::nullopt;
}

std::optional<std::uint64_t>
mesh_node_runtime_t::admitted_peer_epoch (host::public_host_runtime_t &native,
                                          const zlink::routing_id_t &peer_rid,
                                          std::uint64_t lifecycle_generation)
{
    if (lifecycle_generation == 0)
        return std::nullopt;
    const auto peer = native.transport ().topology ().peer (peer_rid.to_bytes ());
    if (!peer || !peer->ready || peer->descriptor.lifecycle_generation != lifecycle_generation
        || peer->descriptor.state != runtime::mesh::service_node_state_t::serving)
        return std::nullopt;
    return peer->admission_epoch;
}

void mesh_node_runtime_t::signal_dispatch_activity ()
{
    if (_node)
        _node->signal_dispatch_activity ();
}

std::shared_ptr<host::public_host_runtime_t> mesh_node_runtime_t::pin_creation_node () const
{
    std::lock_guard lock (_peer_callback_gate->mutex);
    return _peer_callback_gate->stopping ? nullptr : _node;
}

host::public_host_runtime_t &mesh_node_runtime_t::native_node ()
{
    if (!_node) {
        throw configuration_error ("MeshNode has not started");
    }
    return *_node;
}


result_t<actor_ref_t>
mesh_node_runtime_t::create_application_actor (std::string actor_type,
                                               std::string actor_id,
                                               const std::optional<zlink::message_t> &,
                                               std::chrono::milliseconds timeout)
{
    _state->spot_state->lane
      .run ([&] {
          _state->spot_state->actor_types_by_id[actor_id] = actor_type;
          _state->spot_state->mesh_runtime_owned_native_actor_ids.insert (actor_id);
      })
      .get ();
    try {
        auto native = create_actor (actor_type, actor_id, {}, timeout);
        _state->spot_state->lane
          .run ([&] { _state->spot_state->core_actor_membership_epochs.try_emplace (actor_id, 1); })
          .get ();
        return result_t<actor_ref_t>::success (native.ref ());
    }
    catch (const std::exception &error) {
        _state->spot_state->lane
          .run ([&] {
              _state->spot_state->actor_types_by_id.erase (actor_id);
              _state->spot_state->mesh_runtime_owned_native_actor_ids.erase (actor_id);
          })
          .get ();
        return result_t<actor_ref_t>::failure (framework_error_kind_t::internal_failure,
                                               error.what ());
    }
}

task_t<actor_ref_t> mesh_node_runtime_t::create_application_actor_async (
  std::string actor_type,
  std::string actor_id,
  std::uint64_t object_generation,
  std::uint64_t authority_owner_generation,
  std::shared_ptr<host::public_host_runtime_t> owner)
{
    if (!owner)
        owner = pin_creation_node ();
    // State lanes §blocking boundary (06:211-226): this internal coroutine awaits its lane turns.
    std::optional<std::uint64_t> discarded_generation;
    co_await _state->spot_state->lane.run_task ([&] {
        const auto cleanup_key = actor_type + ":" + actor_id;
        if (const auto cleanup = _state->spot_state->actor_cleanups.find (cleanup_key);
            cleanup != _state->spot_state->actor_cleanups.end ()
            && cleanup->second.generation < object_generation)
            discarded_generation = cleanup->second.generation;
        _state->spot_state->actor_types_by_id[actor_id] = actor_type;
        _state->spot_state->mesh_runtime_owned_native_actor_ids.insert (actor_id);
    });
    std::exception_ptr failure;
    try {
        if (!owner || _state->spot_state->stopping.load ())
            throw framework_exception_t (framework_error_kind_t::shutting_down,
                                         "Actor creation is stopping");
        // Finish native cleanup for a discarded older incarnation before reserving the new one.
        if (discarded_generation)
            (void) co_await owner->destroy_application_actor_async (actor_id,
                                                                    *discarded_generation);
        if (_state->spot_state->stopping.load ())
            throw framework_exception_t (framework_error_kind_t::shutting_down,
                                         "Actor creation is stopping");
        const auto &descriptor = owner->transport ().startup_descriptor ();
        auto native = co_await owner->create_reserved_actor_async (
          actor_type, runtime::stateful::object_ref_t{
                        runtime::stateful::object_kind_t::actor, actor_id, object_generation,
                        authority_owner_generation, descriptor.mesh_name,
                        zlink::routing_id_t::from (descriptor.node_routing_id).to_string ()});
        co_await spot_node_runtime_t (_state->spot_state).track_reserved_actor (native.ref ());
        co_return native.ref ();
    }
    catch (...) {
        failure = std::current_exception ();
    }
    // A handler cannot co_await; the registration is withdrawn after it.
    co_await _state->spot_state->lane.run_task ([&] {
        _state->spot_state->actor_types_by_id.erase (actor_id);
        _state->spot_state->mesh_runtime_owned_native_actor_ids.erase (actor_id);
    });
    co_return detail::result_access_t::failure<actor_ref_t> (failure);
}
} // namespace zlink::framework::detail
