/* SPDX-License-Identifier: Elastic-2.0 */

#include "spot_runtime_internal.hpp"

#include <zlink/framework/contracts/configuration/zlink_builder.hpp>

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/channels/channel_runtime_manager.hpp"
#include "runtime/channels/route_channel_runtime.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/actor_execution_context.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/configuration/request_defaults.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/spots/spot_route_internal_dispatcher.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include "runtime/timers/core_timer_drain_loop.hpp"
#include "runtime/utils/uuid.hpp"

#include <zlink/framework/contracts/channels/call.hpp>

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/timers.hpp>
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/Contracts/Messaging/topic_message.hpp>
#include <zlink/Contracts/Sockets/results.hpp>

#include <algorithm>
#include <charconv>
#include <cassert>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <sstream>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

namespace zlink::framework
{

namespace service = runtime::host;

namespace
{
using detail::is_blank;
zlink::message_t encode_spot_publish_frame (std::string channel_name,
                                            std::string packet_name,
                                            const std::string &topic,
                                            std::string content_type,
                                            const zlink::message_t &payload)
{
    runtime::messaging::envelope_header_t header;
    header.kind = runtime::messaging::message_kind_t::publish;
    header.channel_name = std::move (channel_name);
    header.message_name = std::move (packet_name);
    header.content_type = std::move (content_type);
    header.topic = topic;
    header.source = header.channel_name;

    const auto header_bytes =
      runtime::messaging::envelope_codec_t{}.encode_header (header).to_bytes ();
    const auto body_bytes = payload.to_bytes ();
    std::vector<std::uint8_t> frame;
    frame.reserve (8 + header_bytes.size () + body_bytes.size ());
    frame.push_back (static_cast<std::uint8_t> ('Z'));
    frame.push_back (static_cast<std::uint8_t> ('L'));
    frame.push_back (static_cast<std::uint8_t> ('F'));
    frame.push_back (static_cast<std::uint8_t> ('E'));
    const auto header_size = static_cast<std::uint32_t> (header_bytes.size ());
    frame.push_back (static_cast<std::uint8_t> (header_size >> 24));
    frame.push_back (static_cast<std::uint8_t> (header_size >> 16));
    frame.push_back (static_cast<std::uint8_t> (header_size >> 8));
    frame.push_back (static_cast<std::uint8_t> (header_size));
    frame.insert (frame.end (), header_bytes.begin (), header_bytes.end ());
    frame.insert (frame.end (), body_bytes.begin (), body_bytes.end ());
    return zlink::message_t::from (frame);
}

} // namespace

namespace detail
{

void report_logical_multicast_failure (const std::shared_ptr<spot_node_builder_state_t> &state,
                                       std::string_view channel_name,
                                       std::string_view mesh_name,
                                       std::string_view topic,
                                       std::string_view target_rid,
                                       dispatch_error_reason_t reason) noexcept
{
    if (!state)
        return;
    try {
        dispatch_error_reporter_t (state->dispatch).report_lazy ([&] {
            return message_dispatch_error_event_t{
              .surface = dispatch_error_surface_t::spot_route,
              .message_kind = dispatch_message_kind_t::send,
              .reason = reason,
              .action = dispatch_error_action_t::drop,
              .channel_name =
                channel_name.empty () ? std::nullopt : std::optional<std::string> (channel_name),
              .topic = std::string (topic),
              .mesh_name =
                mesh_name.empty () ? std::nullopt : std::optional<std::string> (mesh_name),
              .target_rid =
                target_rid.empty () ? std::nullopt : std::optional<std::string> (target_rid)};
        });
    }
    catch (...) {
        // Diagnostics cannot change the already-completed publish result.
    }
}

} // namespace detail

spot_node_builder_t::spot_node_builder_t () :
    _state (std::make_shared<detail::spot_node_builder_state_t> (""))
{
}

spot_node_builder_t::spot_node_builder_t (
  std::shared_ptr<detail::spot_node_builder_state_t> state) :
    _state (std::move (state))
{
}

spot_node_builder_t::~spot_node_builder_t () = default;
spot_node_builder_t::spot_node_builder_t (spot_node_builder_t &&) noexcept = default;
spot_node_builder_t &spot_node_builder_t::operator= (spot_node_builder_t &&) noexcept = default;

spot_node_builder_t &
spot_node_builder_t::set_message_follow_duration (std::chrono::milliseconds duration)
{
    _state->lane.run ([this, duration] { _state->message_follow_duration = duration; }).get ();
    return *this;
}

spot_node_builder_t &
spot_node_builder_t::accept_implicit_route_mesh (std::string route_channel_name,
                                                 std::vector<std::string> manual_connections)
{
    if (route_channel_name.empty () || is_blank (route_channel_name)) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "accepted SPOT route channel name is required");
    }
    for (const auto &endpoint : manual_connections) {
        if (endpoint.empty () || is_blank (endpoint)) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "accepted SPOT route manual endpoint is required");
        }
    }
    _state->lane
      .run ([this, route_channel_name = std::move (route_channel_name),
             manual_connections = std::move (manual_connections)] () mutable {
          const auto duplicate = std::any_of (
            _state->snapshot.accepted_route_channels.begin (),
            _state->snapshot.accepted_route_channels.end (),
            [&] (const auto &accepted) { return accepted.channel_name == route_channel_name; });
          if (duplicate) {
              throw framework_exception_t (framework_error_kind_t::protocol_error,
                                           "duplicate accepted SPOT route channel");
          }
          _state->snapshot.accepted_route_channels.push_back (accepted_spot_route_channel_t{
            std::move (route_channel_name), std::move (manual_connections)});
      })
      .get ();
    return *this;
}

spot_node_builder_t &spot_node_builder_t::add_spot_factory_erased (
  std::string spot_name,
  std::type_index spot_type,
  detail::spot_runtime_kind_t kind,
  user_spot_execution_mode_t execution_mode,
  std::int32_t stable_type_limit,
  spot_relocation_coordination_mode_t relocation_coordination_mode,
  detail::factory_relocation_configuration_t relocation)
{
    const bool entry_spot = kind == detail::spot_runtime_kind_t::entry;
    const bool instance_spot = kind == detail::spot_runtime_kind_t::instance;
    if (entry_spot && execution_mode != user_spot_execution_mode_t::spot_wide) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "Entry Spot execution mode is fixed by the Framework");
    }
    if (relocation.kind == detail::factory_relocation_kind_t::preserve_state
        && (!relocation.capture || !relocation.restore)) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "Spot preserve-state relocation callbacks must not be empty");
    }
    _state->lane
      .run ([this, spot_name = std::move (spot_name), spot_type, kind, execution_mode,
             stable_type_limit, relocation_coordination_mode,
             relocation = std::move (relocation)] () mutable {
          const bool entry_spot = kind == detail::spot_runtime_kind_t::entry;
          const bool instance_spot = kind == detail::spot_runtime_kind_t::instance;
          const auto [_, inserted] = _state->spot_factories.emplace (spot_name, spot_type);
          if (!inserted) {
              throw framework_exception_t (framework_error_kind_t::protocol_error,
                                           "duplicate spot factory registration");
          }
          if (entry_spot) {
              if (_state->snapshot.entry_spot_name) {
                  throw framework_exception_t (framework_error_kind_t::protocol_error,
                                               "entry spot is already registered");
              }
              _state->snapshot.entry_spot_name = spot_name;
          }
          if (instance_spot) {
              _state->snapshot.instance_spot_names.push_back (spot_name);
          }
          if (!entry_spot) {
              _state->spot_factory_relocations.emplace (spot_name, relocation);
              _state->spot_stable_type_limits.emplace (spot_name, stable_type_limit);
              _state->spot_relocation_coordination_modes.emplace (spot_name,
                                                                  relocation_coordination_mode);
          }
          _state->snapshot.spot_execution_modes.emplace (spot_name, execution_mode);
          _state->snapshot.spot_names.push_back (std::move (spot_name));
      })
      .get ();
    return *this;
}

spot_node_builder_t &spot_node_builder_t::add_actor_factory_erased (
  std::string actor_type,
  std::type_index actor_instance_type,
  std::function<std::shared_ptr<void> (std::string)> create_instance,
  std::function<void (void *, const actor_ref_t &, void *)> configure_instance,
  std::function<std::optional<zlink::message_t> (void *, serializer_registry_t &)>
    serialize_instance,
  std::function<void (void *, const zlink::message_t &, serializer_registry_t &)>
    deserialize_instance,
  std::function<std::shared_ptr<void> (actor_context_t)> create_context_instance,
  std::function<actor_t *(void *)> as_actor,
  detail::actor_join_completion_callback_t on_join_completed,
  detail::factory_relocation_configuration_t relocation,
  std::function<task_t<std::vector<std::byte>> (void *, std::stop_token)> capture,
  std::function<task_t<void> (void *, std::vector<std::byte>, std::stop_token)> restore,
  bool duplicate_bind_is_default,
  bool session_bound_is_default)
{
    if ((!create_instance && !create_context_instance) || !configure_instance || !serialize_instance
        || !deserialize_instance || !as_actor) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "actor factory callback must not be empty");
    }
    if (relocation.kind == detail::factory_relocation_kind_t::preserve_state
        && (!capture || !restore)) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "Actor preserve-state relocation callbacks must not be empty");
    }
    _state->lane
      .run ([this, actor_type = std::move (actor_type), actor_instance_type,
             create_instance = std::move (create_instance),
             configure_instance = std::move (configure_instance),
             serialize_instance = std::move (serialize_instance),
             deserialize_instance = std::move (deserialize_instance),
             create_context_instance = std::move (create_context_instance),
             as_actor = std::move (as_actor), on_join_completed = std::move (on_join_completed),
             relocation = std::move (relocation), capture = std::move (capture),
             restore = std::move (restore), duplicate_bind_is_default,
             session_bound_is_default] () mutable {
          const auto [_, inserted] = _state->actor_factories.emplace (
            actor_type,
            detail::spot_node_builder_state_t::actor_factory_registration_t{
              actor_instance_type, relocation, std::move (create_instance),
              std::move (configure_instance), std::move (serialize_instance),
              std::move (deserialize_instance), std::move (create_context_instance),
              std::move (as_actor), std::move (on_join_completed), std::move (capture),
              std::move (restore), duplicate_bind_is_default, session_bound_is_default});
          if (!inserted) {
              throw framework_exception_t (framework_error_kind_t::already_exists,
                                           "duplicate actor factory registration");
          }
          _state->snapshot.actor_types.push_back (std::move (actor_type));
      })
      .get ();
    return *this;
}

void spot_node_builder_t::register_lifecycle_erased (std::string spot_name,
                                                     detail::spot_lifecycle_callbacks_t callbacks)
{
    _state->lane
      .run (
        [this, spot_name = std::move (spot_name), callbacks = std::move (callbacks)] () mutable {
            _state->spot_lifecycles[std::move (spot_name)] = std::move (callbacks);
        })
      .get ();
}

spot_node_builder_t &spot_node_builder_t::add_spot_resolver (
  std::string name, std::function<std::optional<spot_route_t> (spot_id_t)> resolver)
{
    if (name.empty () || !resolver) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "spot resolver requires a name and callback");
    }
    _state->lane
      .run ([this, name = std::move (name), resolver = std::move (resolver)] () mutable {
          const auto [_, inserted] =
            _state->resolvers.emplace (std::move (name), std::move (resolver));
          if (!inserted) {
              throw framework_exception_t (framework_error_kind_t::protocol_error,
                                           "duplicate spot resolver registration");
          }
      })
      .get ();
    return *this;
}

spot_node_snapshot_t spot_node_builder_t::snapshot () const
{
    return _state->lane.run ([this] { return _state->snapshot; }).get ();
}

detail::local_spot_create_result_t spot_node_builder_t::create_spot (std::string spot_name)
{
    return detail::spot_node_runtime_t (_state).create_spot (std::move (spot_name));
}

detail::local_spot_create_result_t spot_node_builder_t::create_spot_raw (std::string spot_name,
                                                                         zlink::message_t request)
{
    return detail::spot_node_runtime_t (_state).create_spot (std::move (spot_name),
                                                             std::move (request));
}

detail::local_spot_create_result_t spot_node_builder_t::create_spot (std::string spot_name,
                                                                     const message_t &request)
{
    const auto channel_runtime =
      _state ? _state->lane.run ([this] { return _state->channel_runtime; }).get ()
             : std::shared_ptr<detail::channel_runtime_state_t>{};
    if (!channel_runtime || !channel_runtime->serializers) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "spot create requires a serializer registry");
    }
    return create_spot_raw (std::move (spot_name),
                            detail::message_to_raw (request, *channel_runtime->serializers));
}

detail::local_spot_create_result_t spot_node_builder_t::get_or_create_spot (std::string spot_name,
                                                                            spot_id_t spot_id)
{
    return detail::spot_node_runtime_t (_state).get_or_create_spot (std::move (spot_name),
                                                                    std::move (spot_id));
}

detail::local_spot_create_result_t spot_node_builder_t::get_or_create_spot_raw (
  std::string spot_name, spot_id_t spot_id, zlink::message_t request)
{
    return detail::spot_node_runtime_t (_state).get_or_create_spot (
      std::move (spot_name), std::move (spot_id), std::move (request));
}

detail::local_spot_create_result_t spot_node_builder_t::get_or_create_spot (
  std::string spot_name, spot_id_t spot_id, const message_t &request)
{
    const auto channel_runtime =
      _state ? _state->lane.run ([this] { return _state->channel_runtime; }).get ()
             : std::shared_ptr<detail::channel_runtime_state_t>{};
    if (!channel_runtime || !channel_runtime->serializers) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "spot get or create requires a serializer registry");
    }
    return get_or_create_spot_raw (std::move (spot_name), std::move (spot_id),
                                   detail::message_to_raw (request, *channel_runtime->serializers));
}

task_t<std::optional<spot_info_t>> spot_node_builder_t::find_spot (spot_id_t spot_id) const
{
    return task_t<std::optional<spot_info_t>> (result_t<std::optional<spot_info_t>>::success (
      detail::spot_node_runtime_t (_state).find_spot (std::move (spot_id))));
}

task_t<std::vector<spot_info_t>> spot_node_builder_t::list_spots () const
{
    return task_t<std::vector<spot_info_t>> (result_t<std::vector<spot_info_t>>::success (
      detail::spot_node_runtime_t (_state).list_spots ()));
}

task_t<bool> spot_node_builder_t::close_spot (spot_id_t spot_id)
{
    return detail::spot_node_runtime_t (_state).close_spot (std::move (spot_id));
}

void spot_node_builder_t::retain_factory_builder (std::shared_ptr<void> builder)
{
    _state->lane
      .run ([this, builder = std::move (builder)] () mutable {
          _state->factory_builder_lifetimes.push_back (std::move (builder));
      })
      .get ();
}

std::optional<std::string> spot_node_builder_t::spot_name_for (spot_id_t spot_id) const
{
    return detail::spot_node_runtime_t (_state).spot_name_for (std::move (spot_id));
}

std::optional<spot_route_t> spot_node_builder_t::resolve_spot (spot_id_t spot_id) const
{
    return detail::spot_node_runtime_t (_state).resolve_spot (std::move (spot_id));
}

spot_manager_t::spot_manager_t () :
    _state (std::make_shared<detail::spot_node_builder_state_t> (""))
{
}

spot_manager_t::spot_manager_t (std::shared_ptr<detail::spot_node_builder_state_t> state) :
    _state (std::move (state))
{
}

spot_manager_t::spot_manager_t (std::shared_ptr<detail::spot_node_builder_state_t> state,
                                std::weak_ptr<detail::spot_context_state_t> source) :
    _state (std::move (state)), _source (std::move (source))
{
}

spot_manager_t::~spot_manager_t () = default;
spot_manager_t::spot_manager_t (spot_manager_t &&) noexcept = default;
spot_manager_t &spot_manager_t::operator= (spot_manager_t &&) noexcept = default;

spot_create_call_t::spot_create_call_t (std::shared_ptr<detail::spot_create_call_state_t> state) :
    _state (std::move (state))
{
}

spot_create_call_t::~spot_create_call_t () = default;
spot_create_call_t::spot_create_call_t (spot_create_call_t &&) noexcept = default;
spot_create_call_t &spot_create_call_t::operator= (spot_create_call_t &&) noexcept = default;

spot_create_call_t &spot_create_call_t::in_mesh (std::string mesh_name)
{
    if (!_state || _state->mesh_name)
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "Spot create Mesh can be set only once");
    _state->mesh_name = std::move (mesh_name);
    return *this;
}

spot_create_call_t &spot_create_call_t::creation_request (message_t request)
{
    if (!_state || _state->request)
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "Spot creation request can be set only once");
    _state->request = std::move (request);
    return *this;
}

spot_create_call_t &spot_create_call_t::timeout (std::chrono::milliseconds timeout)
{
    if (!_state || _state->timeout || timeout <= std::chrono::milliseconds::zero ())
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "Spot create timeout must be positive and set only once");
    _state->timeout = timeout;
    return *this;
}

task_t<spot_create_result_t> spot_create_call_t::async ()
{
    if (!_state || _state->submitted)
        return task_t<spot_create_result_t> (result_t<spot_create_result_t>::failure (
          framework_error_kind_t::invalid_operation, "Spot create call was already submitted"));
    _state->submitted = true;
    if (const auto source = _state->source.lock ()) {
        try {
            source->ensure_relocation_turn_open ();
        }
        catch (const framework_exception_t &error) {
            return task_t<spot_create_result_t> (
              detail::result_access_t::failure<spot_create_result_t> (error));
        }
    }
    if (!_state->node)
        return task_t<spot_create_result_t> (result_t<spot_create_result_t>::failure (
          framework_error_kind_t::not_configured,
          "Spot manager is not connected to a Location runtime"));
    const auto create_user_spot =
      _state->node->lane.run ([&] { return _state->node->create_user_spot; }).get ();
    if (!create_user_spot)
        return task_t<spot_create_result_t> (result_t<spot_create_result_t>::failure (
          framework_error_kind_t::not_configured,
          "Spot manager is not connected to a Location runtime"));
    return create_user_spot (_state->exclusive, _state->spot_id, std::move (_state->stable_type),
                             std::move (_state->mesh_name), std::move (_state->request),
                             _state->timeout.value_or (std::chrono::seconds (30)));
}

spot_create_result_t spot_create_call_t::submit ()
{
    detail::ensure_blocking_submit_allowed ();
    return std::move (async ()).result ().value ();
}

task_t<spot_create_result_t> spot_create_call_t::yield ()
{
    return detail::yield_call<spot_create_result_t> ([this] { return async (); });
}

spot_create_call_t spot_manager_t::create (std::string stable_type)
{
    auto state = std::make_shared<detail::spot_create_call_state_t> ();
    state->node = _state;
    state->source = _source;
    state->exclusive = true;
    state->stable_type = std::move (stable_type);
    return spot_create_call_t (std::move (state));
}

spot_create_call_t spot_manager_t::get_or_create (spot_id_t spot_id, std::string stable_type)
{
    auto state = std::make_shared<detail::spot_create_call_state_t> ();
    state->node = _state;
    state->source = _source;
    state->spot_id = std::move (spot_id);
    state->stable_type = std::move (stable_type);
    return spot_create_call_t (std::move (state));
}

task_t<std::optional<spot_ref_t>> spot_manager_t::find (spot_id_t spot_id) const
{
    if (const auto source = _source.lock ()) {
        try {
            source->ensure_relocation_turn_open ();
        }
        catch (const framework_exception_t &error) {
            return task_t<std::optional<spot_ref_t>> (
              detail::result_access_t::failure<std::optional<spot_ref_t>> (error));
        }
    }
    if (!_state)
        return task_t<std::optional<spot_ref_t>> (result_t<std::optional<spot_ref_t>>::failure (
          framework_error_kind_t::not_configured,
          "Spot manager is not connected to a Location runtime"));
    const auto find_user_spot = _state->lane.run ([&] { return _state->find_user_spot; }).get ();
    if (!find_user_spot)
        return task_t<std::optional<spot_ref_t>> (result_t<std::optional<spot_ref_t>>::failure (
          framework_error_kind_t::not_configured,
          "Spot manager is not connected to a Location runtime"));
    return find_user_spot (std::move (spot_id));
}

task_t<bool> spot_manager_t::close (spot_ref_t spot)
{
    const auto entered = std::chrono::steady_clock::now ();
    if (const auto source = _source.lock ()) {
        try {
            source->ensure_relocation_turn_open ();
        }
        catch (const framework_exception_t &error) {
            return task_t<bool> (detail::result_access_t::failure<bool> (error));
        }
    }
    if (!_state)
        return task_t<bool> (
          result_t<bool>::failure (framework_error_kind_t::not_configured,
                                   "Spot manager is not connected to a Location runtime"));
    const auto deadline = entered + runtime::configuration::default_request_timeout;
    const auto wire_deadline = runtime::messaging::request_deadline_unix_ms (deadline);
    const auto close_user_spot = _state->lane.run ([&] { return _state->close_user_spot; }).get ();
    if (!close_user_spot)
        return task_t<bool> (
          result_t<bool>::failure (framework_error_kind_t::not_configured,
                                   "Spot manager is not connected to a Location runtime"));
    return close_user_spot (std::move (spot), deadline, wire_deadline);
}

spot_publisher_client_t::spot_publisher_client_t (spot_manager_t manager,
                                                  serializer_registry_t &serializers) :
    _manager (std::move (manager)),
    _channel_runtime (_manager._state->channel_runtime),
    _serializers (&serializers)
{
}

publish_call_t spot_publisher_client_t::publish_raw (std::string channel_name,
                                                     std::string topic,
                                                     std::string packet_name,
                                                     std::string content_type,
                                                     zlink::message_t payload) const
{
    if (channel_name.empty () || is_blank (channel_name)) {
        return publish_call_t (
          result_t<void>::failure (framework_error_kind_t::protocol_error,
                                   "logical multicast channel name must not be empty"));
    }
    if (topic.empty ()) {
        return publish_call_t (result_t<void>::failure (
          framework_error_kind_t::protocol_error, "logical multicast topic must not be empty"));
    }

    const auto diagnostics_mode = detail::message_flow_tracer_t (_manager._state->dispatch).mode ();
    auto frame = encode_spot_publish_frame (channel_name, packet_name, topic,
                                            std::move (content_type), payload);
    auto call =
      publish_call_t ([state = _manager._state, channel_name = std::move (channel_name),
                       topic = std::move (topic), frame = std::move (frame), diagnostics_mode] (
                        const publish_call_t::metadata_map_t &metadata) -> task_t<void> {
          auto native_node = state->lane.run_sync ([&] { return state->native_node.lock (); });
          if (!native_node)
              throw framework_exception_t (framework_error_kind_t::unavailable,
                                           "logical multicast route mesh is not connected");
          const auto capture = detail::dispatch_error_reporter_t (state->dispatch).enabled ();
          auto flow_scope = runtime::flow_context_t::enter_current_or_create (
            flow_origin_t::application, diagnostics_mode);
          std::vector<zlink::message_t> parts{frame};
          auto publisher = native_node->entry_spot ();
          auto encoded_metadata = detail::mesh_metadata_codec_t::encode (metadata);
          if (capture) {
              const auto mesh_name = state->lane.run_sync ([&] { return state->snapshot.name; });
              co_await publisher.publish (
                channel_name, topic, std::move (parts), std::move (encoded_metadata),
                [state, channel_name, mesh_name, topic] (const zlink::routing_id_t &target,
                                                         zlink::submit_result_t submitted) {
                    detail::report_logical_multicast_failure (
                      state, channel_name, mesh_name, topic, target.to_string (),
                      detail::dispatch_reason_from_submit_result (submitted));
                });
          } else {
              co_await publisher.publish (channel_name, topic, std::move (parts),
                                          std::move (encoded_metadata));
          }
          co_return;
      });
    call._preflight = [admission = _channel_runtime] {
        try {
            if (admission)
                detail::channel_runtime_t (admission).admit_outbound ();
            return result_t<void>::success ();
        }
        catch (...) {
            return detail::current_exception_result<void> ();
        }
    };
    return call;
}

} // namespace zlink::framework
