/* SPDX-License-Identifier: Elastic-2.0 */

#include "spot_runtime_internal.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include "runtime/channels/channel_runtime_manager.hpp"
#include <zlink/framework/contracts/configuration/zlink_builder.hpp>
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
using detail::callback_context_scope_t;
using detail::is_blank;
using detail::report_actor_dispatch_stage_trace;
using detail::report_actor_dispatch_stage_trace_lazy;
using detail::report_spot_dispatch_error;
using detail::resolve_target_spot_generation;

std::string spot_mesh_channel_name (const std::shared_ptr<detail::spot_context_state_t> &state)
{
    if (state && !state->spot_name.empty ()) {
        return state->spot_name;
    }
    return "spot-mesh";
}

std::optional<std::string>
optional_spot_route_channel_name (const std::shared_ptr<detail::spot_context_state_t> &state)
{
    if (!state || !state->node || !state->channel_runtime) {
        return std::nullopt;
    }
    struct route_channel_projection_t
    {
        std::shared_ptr<detail::channel_runtime_state_t> channel_runtime;
        std::optional<std::string> configured;
        std::optional<std::string> accepted;
    };
    const auto projection =
      state->node->lane
        .run ([&] {
            route_channel_projection_t result{.channel_runtime = state->channel_runtime,
                                              .configured =
                                                state->node->snapshot.spot_route_channel_name};
            if (state->node->snapshot.accepted_route_channels.size () == 1) {
                result.accepted =
                  state->node->snapshot.accepted_route_channels.front ().channel_name;
            }
            return result;
        })
        .get ();
    if (!projection.channel_runtime)
        return std::nullopt;
    return projection.channel_runtime->lane
      .run ([&] () -> std::optional<std::string> {
          if (projection.configured) {
              if (projection.channel_runtime->route_channels.find (*projection.configured)
                  != projection.channel_runtime->route_channels.end ()) {
                  return projection.configured;
              }
          }
          if (projection.channel_runtime->route_channels.size () == 1) {
              return projection.channel_runtime->route_channels.begin ()->first;
          }
          if (projection.accepted) {
              if (projection.channel_runtime->route_channels.find (*projection.accepted)
                  != projection.channel_runtime->route_channels.end ()) {
                  return projection.accepted;
              }
          }
          return std::nullopt;
      })
      .get ();
}

runtime::messaging::message_parts_t
encode_spot_route_parts (runtime::messaging::message_kind_t kind,
                         const std::string &route_channel_name,
                         const std::string &packet_name,
                         zlink::message_t payload,
                         std::chrono::milliseconds timeout,
                         std::map<std::string, std::string> metadata)
{
    runtime::messaging::client_call_codec_t codec;
    auto header = codec.create_envelope (kind, route_channel_name, packet_name, timeout);
    header.metadata = std::move (metadata);
    runtime::messaging::envelope_codec_t envelope;
    return envelope.encode_raw_body_parts (header, std::move (payload));
}

std::exception_ptr
spot_request_terminal_exception (runtime::foundation::operation_terminal_t terminal)
{
    switch (terminal) {
        case runtime::foundation::operation_terminal_t::timed_out:
            return std::make_exception_ptr (detail::make_boundary_exception (
              detail::boundary_error_t::timed_out, "SPOT mesh request timed out"));
        case runtime::foundation::operation_terminal_t::cancelled:
            return detail::make_cancellation_exception ("SPOT mesh request was cancelled");
        case runtime::foundation::operation_terminal_t::transport_failed:
        case runtime::foundation::operation_terminal_t::route_unavailable:
            return std::make_exception_ptr (detail::make_boundary_exception (
              detail::boundary_error_t::disconnected, "SPOT mesh request lost its connection"));
        case runtime::foundation::operation_terminal_t::shutdown:
            return std::make_exception_ptr (detail::make_boundary_exception (
              detail::boundary_error_t::shutdown,
              "SPOT mesh request stopped because the runtime is shutting down"));
        case runtime::foundation::operation_terminal_t::completed:
            break;
    }
    return std::make_exception_ptr (
      framework_exception_t (framework_error_kind_t::internal_failure,
                             "SPOT mesh request completed without a terminal result"));
}

request_task_t<runtime::messaging::message_parts_t>
request_spot_parts_async (service::spot_handle_t egress,
                          const zlink::routing_id_t &target_node_rid,
                          const spot_id_t &target_spot_id,
                          std::uint64_t target_generation,
                          runtime::messaging::message_parts_t parts,
                          std::chrono::milliseconds timeout)
{
    auto source =
      std::make_shared<task_completion_source_t<runtime::messaging::message_parts_t>> ();
    auto output = source->task ();
    auto admitted = co_await detail::request_admission_source_t{};
    detail::observe_request_failure (output, admitted);
    try {
        const auto &native_parts = parts.items ();
        if (native_parts.empty ()) {
            source->complete (result_t<runtime::messaging::message_parts_t>::failure (
              framework_error_kind_t::protocol_error,
              "SPOT mesh request requires at least one message part"));
            co_return co_await output;
        }
        service::pending_operation_t operation_id;
        const auto submitted = co_await egress.request_to_spot (
          target_node_rid, target_spot_id, target_generation, native_parts, operation_id,
          zlink::send_flags_t::none, timeout, {},
          [source] (runtime::foundation::operation_terminal_t terminal,
                    result_t<std::vector<zlink::message_t>> decoded) mutable {
              if (terminal != runtime::foundation::operation_terminal_t::completed) {
                  source->complete (
                    detail::result_access_t::failure<runtime::messaging::message_parts_t> (
                      spot_request_terminal_exception (terminal)));
                  return;
              }
              if (!decoded) {
                  source->complete (detail::propagate_failure<runtime::messaging::message_parts_t> (
                    decoded, "SPOT mesh request reply decode failed"));
                  return;
              }
              source->complete (result_t<runtime::messaging::message_parts_t>::success (
                runtime::messaging::message_parts_t (std::move (decoded.value ()))));
          });
        if (submitted != zlink::submit_result_t::ok) {
            source->complete (
              detail::result_access_t::failure<runtime::messaging::message_parts_t> (
                runtime::messaging::map_submit_result_exception (
                  submitted, "SPOT mesh request was not submitted")));
            co_return co_await output;
        }
        co_await detail::request_admitted_t{};
    }
    catch (const framework_exception_t &error) {
        source->complete (
          detail::result_access_t::failure<runtime::messaging::message_parts_t> (error));
    }
    catch (const zlink::request_error_t &error) {
        source->complete (detail::result_access_t::failure<runtime::messaging::message_parts_t> (
          runtime::messaging::map_request_result_exception (error.result (), error.what ())));
    }
    catch (const zlink::submit_error_t &error) {
        source->complete (detail::result_access_t::failure<runtime::messaging::message_parts_t> (
          runtime::messaging::map_submit_result_exception (error.result (), error.what ())));
    }
    catch (const std::exception &error) {
        source->complete (
          detail::is_cancellation_exception (error)
            ? detail::result_access_t::failure<runtime::messaging::message_parts_t> (
                std::current_exception ())
            : result_t<runtime::messaging::message_parts_t>::failure (
                framework_error_kind_t::internal_failure, error.what ()));
    }
    co_return co_await output;
}

request_task_t<runtime::messaging::message_parts_t>
request_spot_mesh_parts (std::shared_ptr<detail::spot_context_state_t> state,
                         node_rid_t node_rid,
                         spot_id_t spot_id,
                         runtime::messaging::message_parts_t parts,
                         std::chrono::milliseconds timeout)
{
    if (!state) {
        co_return result_t<runtime::messaging::message_parts_t>::failure (
          framework_error_kind_t::protocol_error, "SPOT context is not configured");
    }
    auto native = state->native_spot.lock ();
    if (!native) {
        co_return result_t<runtime::messaging::message_parts_t>::failure (
          framework_error_kind_t::not_found, "SPOT mesh route requires a running native Spot");
    }
    try {
        const auto target_node_rid = zlink::routing_id_t::from (std::string (node_rid.value ()));
        const auto target_generation =
          co_await resolve_target_spot_generation (state->node, target_node_rid, spot_id);
        if (!target_generation) {
            co_return result_t<runtime::messaging::message_parts_t>::failure (
              framework_error_kind_t::not_found,
              "SPOT mesh request target generation is unavailable");
        }
        co_return co_await detail::request_submission (request_spot_parts_async (
          *native, target_node_rid, spot_id, *target_generation, std::move (parts), timeout));
    }
    catch (const framework_exception_t &error) {
        co_return detail::result_access_t::failure<runtime::messaging::message_parts_t> (error);
    }
    catch (const std::exception &error) {
        co_return result_t<runtime::messaging::message_parts_t>::failure (
          framework_error_kind_t::internal_failure, error.what ());
    }
}

request_task_t<zlink::message_t>
request_spot_mesh_message (const std::shared_ptr<detail::spot_context_state_t> &state,
                           node_rid_t node_rid,
                           spot_id_t spot_id,
                           runtime::messaging::message_parts_t parts,
                           std::chrono::milliseconds timeout)
{
    auto source = std::make_shared<task_completion_source_t<zlink::message_t>> ();
    auto output = source->task ();
    auto reply = request_spot_mesh_parts (state, std::move (node_rid), std::move (spot_id),
                                          std::move (parts), timeout);
    auto admitted = detail::request_task_access_t::admission_source (reply);
    auto physical_reply = detail::request_task_access_t::physical_reply (reply);
    detail::observe_task_completion (
      physical_reply,
      [source] (const result_t<runtime::messaging::message_parts_t> &reply_result) mutable {
          try {
              if (!reply_result) {
                  source->complete (detail::propagate_failure<zlink::message_t> (
                    reply_result, "SPOT mesh request failed"));
                  return;
              }
              runtime::messaging::envelope_codec_t envelope;
              auto reply_header = envelope.decode_header (reply_result.value (), false);
              if (!reply_header) {
                  source->complete (result_t<zlink::message_t>::failure (
                    reply_header.error_kind (), reply_header.error ()
                                                  ? reply_header.error ()->what ()
                                                  : "SPOT route reply header decode failed"));
                  return;
              }
              if (reply_header.value ().kind == runtime::messaging::message_kind_t::error) {
                  runtime::messaging::request_failure_mapper_t failure_mapper;
                  source->complete (detail::result_access_t::failure<zlink::message_t> (
                    failure_mapper.error_header_exception (
                      reply_header.value ().error_code.value_or ("request_failed"),
                      reply_header.value ().error_message.value_or ("SPOT route request failed"),
                      "SPOT route request")));
                  return;
              }
              auto body = envelope.decode_body (reply_result.value ());
              if (!body) {
                  source->complete (detail::propagate_failure<zlink::message_t> (
                    body, "SPOT route reply body decode failed"));
                  return;
              }
              source->complete (result_t<zlink::message_t>::success (body.value ()));
          }
          catch (const framework_exception_t &error) {
              source->complete (detail::result_access_t::failure<zlink::message_t> (error));
          }
          catch (const std::exception &error) {
              source->complete (result_t<zlink::message_t>::failure (
                framework_error_kind_t::internal_failure, error.what ()));
          }
          catch (...) {
              source->complete (result_t<zlink::message_t>::failure (
                framework_error_kind_t::internal_failure, "SPOT route reply processing failed"));
          }
      });
    return request_task_t<zlink::message_t> (std::move (output), std::move (admitted));
}
} // namespace

node_rid_t::node_rid_t (std::string value) : _value (std::move (value))
{
}

node_rid_t node_rid_t::from_string (std::string value)
{
    return node_rid_t (std::move (value));
}

std::string_view node_rid_t::value () const noexcept
{
    return _value;
}

bool node_rid_t::empty () const noexcept
{
    return _value.empty ();
}

spot_context_t::erased_request_call_t::erased_request_call_t (framework_exception_t error) :
    _error (std::move (error))
{
}

spot_context_t::erased_request_call_t::erased_request_call_t (
  std::string packet_name,
  serializer_registry_t *serializers,
  std::function<request_task_t<zlink::message_t> (
    const std::string &,
    std::chrono::milliseconds,
    const request_call_t<zlink::message_t>::metadata_map_t &)> submit,
  request_call_t<zlink::message_t>::preflight_fn_t preflight) :
    _packet_name (std::move (packet_name)),
    _serializers (serializers),
    _submit (std::move (submit)),
    _preflight (std::move (preflight))
{
}

spot_context_t::spot_context_t () : _state (std::make_shared<detail::spot_context_state_t> ())
{
}

spot_context_t::spot_context_t (std::shared_ptr<detail::spot_context_state_t> state) :
    _state (std::move (state))
{
    if (_state) {
        _worker_scheduler = _state->worker_scheduler;
    }
}

spot_context_t::~spot_context_t () = default;
spot_context_t::spot_context_t (spot_context_t &&) noexcept = default;

spot_relocation_ready_call_t::spot_relocation_ready_call_t (
  std::shared_ptr<detail::spot_context_state_t> state) :
    _state (std::move (state))
{
}

spot_relocation_ready_call_t::~spot_relocation_ready_call_t () = default;
spot_relocation_ready_call_t::spot_relocation_ready_call_t (
  spot_relocation_ready_call_t &&) noexcept = default;

void spot_relocation_ready_call_t::defer ()
{
    if (!_state) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "relocation readiness call is not bound to a Spot");
    }
    _state->defer_relocation_ready ();
}

entry_spot_context_t::entry_spot_context_t () = default;

entry_spot_context_t::entry_spot_context_t (const spot_context_t &context) :
    spot_context_t (context._state)
{
}

entry_spot_context_t::entry_spot_context_t (std::shared_ptr<detail::spot_context_state_t> state) :
    spot_context_t (std::move (state))
{
}

entry_spot_context_t::~entry_spot_context_t () = default;
entry_spot_context_t::entry_spot_context_t (entry_spot_context_t &&) noexcept = default;

instance_spot_context_t::instance_spot_context_t () = default;

instance_spot_context_t::instance_spot_context_t (const spot_context_t &context) :
    spot_context_t (context._state)
{
}

instance_spot_context_t::instance_spot_context_t (
  std::shared_ptr<detail::spot_context_state_t> state) :
    spot_context_t (std::move (state))
{
}

instance_spot_context_t::~instance_spot_context_t () = default;
instance_spot_context_t::instance_spot_context_t (instance_spot_context_t &&) noexcept = default;

node_rid_t spot_context_t::node_rid () const
{
    return _state->node_rid;
}

std::string_view spot_context_t::mesh_name () const
{
    return _state->mesh_name;
}

spot_id_t spot_context_t::spot_id () const
{
    return _state->spot_id;
}

std::uint64_t spot_context_t::object_generation () const noexcept
{
    return _state ? _state->object_generation : 0;
}

bool spot_context_t::has_same_source_fence (const spot_context_t &other) const noexcept
{
    return _state && _state == other._state;
}

std::string spot_context_t::spot_name () const
{
    return _state->spot_name;
}

spot_handler_registry_t spot_context_t::handlers ()
{
    return spot_handler_registry_t (_state);
}

spot_relocation_ready_call_t spot_context_t::relocation_ready ()
{
    return spot_relocation_ready_call_t (_state);
}

spot_manager_t spot_context_t::manager () const
{
    return spot_manager_t (_state->node, _state);
}

route_client_t spot_context_t::spot_route_client () const
{
    if (!_state || !_state->node) {
        return route_client_t ();
    }
    const auto route_client =
      std::atomic_load_explicit (&_state->node->route_client, std::memory_order_acquire);
    return route_client ? *route_client : route_client_t ();
}

channel_client_t spot_context_t::outbound () const
{
    if (!_state->channel_runtime) {
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "SPOT channel outbound runtime is not configured");
    }
    auto state = std::weak_ptr<detail::spot_context_state_t> (_state);
    return channel_client_t (message_bus_t (_state->channel_runtime, [state] {
        const auto locked = state.lock ();
        if (!locked)
            return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                            "Spot execution context is no longer available");
        try {
            locked->ensure_relocation_turn_open ();
            return result_t<void>::success ();
        }
        catch (const framework_exception_t &error) {
            return detail::result_access_t::failure<void> (error);
        }
    }));
}

void spot_context_t::ensure_submission_open () const
{
    if (!_state) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "Spot execution context is not configured");
    }
    _state->ensure_relocation_turn_open ();
}

std::function<result_t<void> ()> spot_context_t::submission_preflight () const
{
    auto state = std::weak_ptr<detail::spot_context_state_t> (_state);
    return [state] {
        const auto locked = state.lock ();
        if (!locked) {
            return result_t<void>::failure (framework_error_kind_t::not_configured,
                                            "Spot execution context is no longer available");
        }
        try {
            locked->ensure_relocation_turn_open ();
            return result_t<void>::success ();
        }
        catch (const framework_exception_t &error) {
            return detail::result_access_t::failure<void> (error);
        }
    };
}

task_t<bool> spot_context_t::close ()
{
    return close_erased ();
}

task_t<bool> spot_context_t::close_erased ()
{
    const auto state = _state;
    if (!state)
        return task_t<bool> (result_t<bool>::success (false));
    if (state->is_instance_spot () && state->state_sync ([state] {
            return state->closed == spot_close_reason_t::relocation_out;
        })) {
        return task_t<bool> (detail::result_access_t::failure<bool> (detail::with_failure_code (
          detail::make_framework_origin_exception (framework_error_kind_t::unavailable,
                                                   "Instance Spot owner is moving"),
          static_cast<std::uint32_t> (runtime::protocol::framework_error_code::spotMoving))));
    }
    state->ensure_relocation_turn_open ();
    if (state->serial_queue && state->serial_queue->is_current_lifecycle_turn ())
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "A Spot cannot close itself from its lifecycle callback.");
    auto completion = std::make_shared<task_completion_source_t<bool>> ();
    auto closed = completion->task ();
    state->request_close (
      {}, [completion] (result_t<bool> result) { completion->complete (std::move (result)); });
    return closed;
}

void detail::spot_context_state_t::cancel_timers () noexcept
{
    detail::timer_runtime_t::cancel_all (*this);
}

serializer_registry_t *spot_context_t::serializer_registry () const noexcept
{
    if (!_state || !_state->channel_runtime) {
        return nullptr;
    }
    return _state->channel_runtime->serializers;
}

send_call_t spot_context_t::send_to_erased (node_rid_t node_rid,
                                            spot_id_t spot_id,
                                            std::string packet_name,
                                            zlink::message_t payload)
{
    if (node_rid.empty () || spot_id.empty ()) {
        return send_call_t (result_t<void>::failure (framework_error_kind_t::not_found,
                                                     "target spot route is empty"));
    }
    auto state = _state;
    return send_call_t (
      std::move (packet_name),
      [state, node_rid = std::move (node_rid), spot_id = std::move (spot_id),
       payload = std::move (payload)] (
        const std::string &submitted_packet_name,
        const send_call_t::metadata_map_t &metadata) mutable -> task_t<void> {
          if (!state) {
              throw framework_exception_t (framework_error_kind_t::protocol_error,
                                           "SPOT context is not configured");
          }
          try {
              state->ensure_relocation_turn_open ();
          }
          catch (const framework_exception_t &error) {
              throw error;
          }
          if (auto route_channel_name = optional_spot_route_channel_name (state)) {
              detail::channel_runtime_manager_t manager (state->channel_runtime);
              auto &runtime = manager.get_route_channel (*route_channel_name);
              auto parts = encode_spot_route_parts (
                runtime::messaging::message_kind_t::command, *route_channel_name,
                submitted_packet_name, payload, std::chrono::milliseconds::zero (), metadata);
              co_await runtime.submit_spot_send_parts (
                zlink::routing_id_t::from (std::string (node_rid.value ())), spot_id,
                std::move (parts));
              co_return;
          }
          auto native = state->native_spot.lock ();
          if (!native) {
              throw framework_exception_t (framework_error_kind_t::not_found,
                                           "SPOT mesh route requires a running native Spot");
          }
          try {
              const auto channel_name = spot_mesh_channel_name (state);
              auto parts = encode_spot_route_parts (runtime::messaging::message_kind_t::command,
                                                    channel_name, submitted_packet_name, payload,
                                                    std::chrono::milliseconds::zero (), metadata);
              auto native_parts = parts.items ();
              if (native_parts.empty ()) {
                  throw framework_exception_t (framework_error_kind_t::protocol_error,
                                               "SPOT mesh send requires at least one message part");
              }
              const auto target_node_rid =
                zlink::routing_id_t::from (std::string (node_rid.value ()));
              const auto target_spot_id = spot_id;
              const auto target_generation = co_await resolve_target_spot_generation (
                state->node, target_node_rid, target_spot_id);
              if (!target_generation) {
                  throw framework_exception_t (framework_error_kind_t::not_found,
                                               "SPOT mesh send target generation is unavailable");
              }
              const auto submitted = co_await native->send_to_spot (
                target_node_rid, target_spot_id, *target_generation, native_parts);
              if (submitted != zlink::submit_result_t::ok) {
                  throw framework_exception_t (
                    runtime::messaging::map_submit_result_error_kind (submitted),
                    "SPOT mesh send was not submitted");
              }
              co_return;
          }
          catch (const framework_exception_t &error) {
              throw error;
          }
          catch (const std::exception &error) {
              throw framework_exception_t (framework_error_kind_t::internal_failure, error.what ());
          }
      });
}

spot_context_t::erased_request_call_t spot_context_t::request_to_erased (node_rid_t node_rid,
                                                                         spot_id_t spot_id,
                                                                         std::string packet_name,
                                                                         zlink::message_t payload)
{
    if (node_rid.empty () || spot_id.empty ()) {
        return erased_request_call_t (
          framework_exception_t (framework_error_kind_t::not_found, "target spot route is empty"));
    }
    auto state = _state;
    const auto target_spot_id = spot_id;
    return erased_request_call_t (
      std::move (packet_name), serializer_registry (),
      [state, node_rid = std::move (node_rid), spot_id = std::move (spot_id),
       payload = std::move (payload)] (
        const std::string &submitted_packet_name, std::chrono::milliseconds timeout,
        const request_call_t<zlink::message_t>::metadata_map_t &metadata) mutable
      -> request_task_t<zlink::message_t> {
          if (!state) {
              return request_task_t<zlink::message_t> (result_t<zlink::message_t>::failure (
                framework_error_kind_t::protocol_error, "SPOT context is not configured"));
          }
          const auto request_started = std::chrono::steady_clock::now ();
          try {
              if (auto route_channel_name = optional_spot_route_channel_name (state)) {
                  detail::channel_runtime_manager_t manager (state->channel_runtime);
                  auto &runtime = manager.get_route_channel (*route_channel_name);
                  const auto effective_timeout = timeout > std::chrono::milliseconds::zero ()
                                                   ? timeout
                                                   : runtime.default_request_timeout ();
                  auto parts = encode_spot_route_parts (runtime::messaging::message_kind_t::request,
                                                        *route_channel_name, submitted_packet_name,
                                                        payload, effective_timeout, metadata);
                  auto pending = runtime.request_reply_spot_parts (
                    zlink::routing_id_t::from (std::string (node_rid.value ())), spot_id,
                    std::move (parts), request_started + effective_timeout);
                  return detail::project_request_reply<zlink::message_t> (
                    pending,
                    [state, submitted_packet_name, route_channel_name = *route_channel_name,
                     spot_id] (const result_t<runtime::messaging::message_parts_t> &reply)
                      -> result_t<zlink::message_t> {
                        if (!reply) {
                            if (reply.error_kind () == framework_error_kind_t::not_found) {
                                report_spot_dispatch_error (
                                  state->node, dispatch_error_surface_t::spot_route,
                                  dispatch_message_kind_t::request,
                                  dispatch_error_reason_t::handler_missing,
                                  dispatch_error_action_t::reply_error, submitted_packet_name,
                                  route_channel_name, std::string (spot_id), std::nullopt,
                                  reply.error () ? std::make_exception_ptr (*reply.error ())
                                                 : std::exception_ptr{});
                            }
                            return detail::propagate_failure<zlink::message_t> (
                              reply, "SPOT route request failed");
                        }
                        runtime::messaging::envelope_codec_t envelope;
                        auto body = envelope.decode_body (reply.value ());
                        if (!body) {
                            return result_t<zlink::message_t>::failure (
                              body.error_kind (), body.error ()
                                                    ? body.error ()->what ()
                                                    : "SPOT route reply body decode failed");
                        }
                        return result_t<zlink::message_t>::success (body.value ());
                    });
              }
              auto native = state->native_spot.lock ();
              if (!native) {
                  return request_task_t<zlink::message_t> (result_t<zlink::message_t>::failure (
                    framework_error_kind_t::not_found,
                    "SPOT mesh route requires a running native Spot"));
              }
              const auto effective_timeout =
                timeout > std::chrono::milliseconds::zero () ? timeout : std::chrono::seconds (30);
              const auto channel_name = spot_mesh_channel_name (state);
              auto parts = encode_spot_route_parts (runtime::messaging::message_kind_t::request,
                                                    channel_name, submitted_packet_name, payload,
                                                    effective_timeout, metadata);
              return request_spot_mesh_message (state, std::move (node_rid), std::move (spot_id),
                                                std::move (parts), effective_timeout);
          }
          catch (const framework_exception_t &error) {
              return request_task_t<zlink::message_t> (
                detail::result_access_t::failure<zlink::message_t> (error));
          }
      },
      [state, target_spot_id] (bool release_turn) {
          if (state) {
              try {
                  state->ensure_relocation_turn_open ();
              }
              catch (const framework_exception_t &error) {
                  return detail::result_access_t::failure<void> (error);
              }
          }
          if (!release_turn && state && state->spot_id == target_spot_id
              && state->owns_current_serial_turn ()) {
              return result_t<void>::failure (
                framework_error_kind_t::invalid_operation,
                "awaited request requires the current Spot execution gate");
          }
          return result_t<void>::success ();
      });
}

spot_context_t &spot_context_t::register_packet_erased (std::string packet_name,
                                                        std::type_index payload_type)
{
    const auto duplicate = std::any_of (_state->packets.begin (), _state->packets.end (),
                                        [&] (const spot_packet_descriptor_t &descriptor) {
                                            return descriptor.packet_name == packet_name;
                                        });
    if (duplicate) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "duplicate spot packet registration");
    }
    _state->packets.push_back (spot_packet_descriptor_t{std::move (packet_name), payload_type});
    return *this;
}

std::vector<spot_packet_descriptor_t> spot_context_t::packet_registry () const
{
    return _state->packets;
}

} // namespace zlink::framework
