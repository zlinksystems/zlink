/* SPDX-License-Identifier: Elastic-2.0 */

#include "spot_runtime_internal.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/execution/actor_execution_context.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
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

namespace
{
using detail::callback_context_scope_t;
using detail::is_blank;
using detail::report_actor_dispatch_stage_trace;
using detail::report_actor_dispatch_stage_trace_lazy;
using detail::report_spot_dispatch_error;
using detail::resolve_target_spot_generation;

struct spot_handler_terminal_t : task_completion_source_t<zlink::message_t>
{
    std::function<void ()> release_admission;
    runtime::handler_entry_t before_application_handler;
    std::optional<std::pair<zlink::message_t, spot_inbound_message_t>> carrier;
};

void settle_handler_admission_once (spot_handler_terminal_t &terminal) noexcept
{
    terminal.before_application_handler = {};
    auto owned = std::move (terminal.release_admission);
    if (!owned)
        return;
    try {
        owned ();
    }
    catch (...) {
    }
}

void settle_handler_admission_once (
  const std::shared_ptr<spot_handler_terminal_t> &terminal) noexcept
{
    if (terminal)
        settle_handler_admission_once (*terminal);
}

// A publish that waits in its Spot's queue. Its accepted record exists only from the moment it
// leaves with a relocation.
struct spot_publish_terminal_t final : spot_handler_terminal_t, runtime::relocatable_work_t
{
    explicit spot_publish_terminal_t (detail::spot_publish_t &&accepted) :
        publish (std::move (accepted))
    {
    }

    std::shared_ptr<runtime::serial_application_record_t> leave () const override
    {
        const auto &metadata = carrier->second;
        auto record = std::make_shared<runtime::serial_application_record_t> ();
        record->payload () = runtime::stateful::accepted_publish_turn (
          metadata.channel_name.value_or (std::string{}), publish.topic, metadata.values,
          runtime::protocol::application_payload_t::from_parts (publish.parts));
        return record;
    }

    void finish_leave () override
    {
        std::exception_ptr failure;
        try {
            if (auto enter = std::exchange (before_application_handler, {}))
                enter ();
        }
        catch (...) {
            failure = std::current_exception ();
        }
        settle_handler_admission_once (*this);
        complete (result_t<zlink::message_t>::success (zlink::message_t{}));
        if (failure)
            std::rethrow_exception (failure);
    }

    detail::spot_publish_t publish;
};

} // namespace

spot_handler_registry_t::spot_handler_registry_t () :
    _state (std::make_shared<detail::spot_context_state_t> ())
{
}

spot_handler_registry_t::spot_handler_registry_t (
  std::shared_ptr<detail::spot_context_state_t> state) :
    _state (std::move (state))
{
}

spot_handler_registry_t::~spot_handler_registry_t () = default;
spot_handler_registry_t::spot_handler_registry_t (spot_handler_registry_t &&) noexcept = default;
spot_handler_registry_t &
spot_handler_registry_t::operator= (spot_handler_registry_t &&) noexcept = default;

spot_handler_registry_t &spot_handler_registry_t::add_handler_erased (spot_handler_kind_t kind,
                                                                      std::string packet_name,
                                                                      std::string topic,
                                                                      std::type_index handler_type,
                                                                      std::type_index payload_type,
                                                                      std::type_index actor_type,
                                                                      std::type_index reply_type,
                                                                      invoker_t invoker,
                                                                      std::string channel_name)
{
    if (kind == spot_handler_kind_t::subscription
        && (channel_name.empty () || is_blank (channel_name))) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "SPOT subscription channel name is required");
    }
    if (kind == spot_handler_kind_t::subscription && topic.empty ()) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "SPOT subscription handler topic is required for '"
                                       + std::string (handler_type.name ()) + "' (packet '"
                                       + packet_name + "')");
    }
    const auto duplicate = find_handler (kind, packet_name, topic, actor_type, channel_name);
    if (duplicate) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "duplicate spot handler registration");
    }

    if (kind == spot_handler_kind_t::subscription) {
        const auto native =
          _state->node ? _state->node->lane.run ([&] { return _state->native_spot.lock (); }).get ()
                       : std::shared_ptr<runtime::host::spot_t>{};
        if (native) {
            native->set_subscription (channel_name, topic);
        }
    }
    _state->handlers.push_back (
      spot_handler_descriptor_t{kind, std::move (packet_name), std::move (topic), handler_type,
                                payload_type, actor_type, reply_type, std::move (channel_name)});
    _state->handler_invokers.push_back (std::move (invoker));
    return *this;
}

void spot_handler_registry_t::register_actor_admission_erased (
  std::type_index actor_type, detail::spot_actor_admission_callbacks_t callbacks)
{
    const bool registered = _state->actor_admissions.contains (actor_type);
    _state->actor_admissions[actor_type] = std::move (callbacks);
    if (!registered) {
        const auto owner = std::weak_ptr<detail::spot_node_builder_state_t> (_state->node);
        for (const auto kind :
             {spot_handler_kind_t::actor_request, spot_handler_kind_t::actor_send})
            add_handler_erased (
              kind, runtime::protocol::session_disconnected_packet_name, {},
              std::type_index (typeid (void)), std::type_index (typeid (zlink::message_t)),
              actor_type, std::type_index (typeid (zlink::message_t)),
              [owner, actor_type] (void *, void *actor, service_provider_t &services,
                                   serializer_registry_t &, const zlink::message_t &body,
                                   const spot_inbound_message_t &) {
                  return detail::spot_node_runtime_t (owner.lock ())
                    .notify_actor_disconnected_erased (
                      actor, actor_type, services.get_required<detail::actor_gateway_runtime_t> (),
                      body);
              });
    }
}

std::vector<spot_handler_descriptor_t> spot_handler_registry_t::descriptors () const
{
    return _state->handlers;
}

spot_handler_kind_t
spot_handler_registry_t::resolve_actor_packet_kind (std::string_view packet_name,
                                                    std::type_index actor_type) const
{
    for (const auto &descriptor : _state->handlers) {
        if (descriptor.kind == spot_handler_kind_t::actor_request
            && descriptor.packet_name == packet_name && descriptor.actor_type == actor_type) {
            return spot_handler_kind_t::actor_request;
        }
    }
    for (const auto &descriptor : _state->handlers) {
        if (descriptor.kind == spot_handler_kind_t::actor_send
            && descriptor.packet_name == packet_name && descriptor.actor_type == actor_type) {
            return spot_handler_kind_t::actor_send;
        }
    }
    return spot_handler_kind_t::actor_request;
}

std::optional<std::size_t>
spot_handler_registry_t::find_handler (spot_handler_kind_t kind,
                                       std::string_view packet_name,
                                       std::string_view topic,
                                       std::type_index actor_type,
                                       std::string_view channel_name) const
{
    for (std::size_t index = 0; index < _state->handlers.size (); ++index) {
        const auto &descriptor = _state->handlers[index];
        if (descriptor.kind == kind && descriptor.packet_name == packet_name
            && descriptor.topic == topic && descriptor.actor_type == actor_type
            && descriptor.channel_name == channel_name)
            return index;
    }
    return std::nullopt;
}

task_t<zlink::message_t>
spot_handler_registry_t::invoke_erased (spot_handler_kind_t kind,
                                        std::string_view packet_name,
                                        std::string_view topic,
                                        std::type_index actor_type,
                                        void *spot,
                                        void *actor,
                                        service_provider_t &services,
                                        serializer_registry_t &serializers,
                                        zlink::message_t message,
                                        spot_inbound_message_t metadata) const
{
    return invoke_erased ({}, kind, packet_name, topic, actor_type, spot, actor, services,
                          serializers, std::move (message), std::move (metadata));
}

task_t<zlink::message_t> spot_handler_registry_t::invoke_erased (
  runtime::handler_entry_t before_application_handler,
  spot_handler_kind_t kind,
  std::string_view packet_name,
  std::string_view topic,
  std::type_index actor_type,
  void *spot,
  void *actor,
  service_provider_t &services,
  serializer_registry_t &serializers,
  zlink::message_t message,
  spot_inbound_message_t metadata,
  bool serial_dispatch,
  std::string actor_execution_key,
  std::string actor_execution_spot_id,
  std::function<std::optional<result_t<zlink::message_t>> (
    const zlink::message_t &, const spot_inbound_message_t &)> before_invoke,
  actor_queue_dispatch_t actor_queue_dispatch,
  std::function<void ()> after_application_admission,
  std::function<void ()> transfer_owner_reservation,
  std::size_t transferred_owner_byte_cost,
  std::function<void ()> application_admission_terminal,
  std::function<std::optional<bool> (std::function<bool ()>)> admit_actor_queue,
  std::shared_ptr<const void> retained_message,
  std::shared_ptr<runtime::serial_application_record_t> application_record,
  std::function<void ()> on_application_export,
  std::string_view actor_execution_id,
  detail::spot_publish_t *publish) const
{
    const auto selected = find_handler (
      kind, packet_name, topic, actor_type,
      metadata.channel_name ? std::string_view (*metadata.channel_name) : std::string_view{});
    const auto retained_trace_owner = _state->node
                                        ? std::shared_ptr<detail::spot_node_builder_state_t>{}
                                        : _state->state_lane_owner ();
    const auto &trace_owner = _state->node ? _state->node : retained_trace_owner;
    if (selected) {
        const auto handler_index = *selected;
        const auto trace_message_kind = kind == spot_handler_kind_t::actor_send
                                          ? dispatch_message_kind_t::actor_send
                                          : dispatch_message_kind_t::actor_request;
        std::string trace_packet_name;
        std::string trace_actor_id;
        std::string trace_spot_id;
        if (trace_owner) {
            if (detail::message_flow_tracer_t (trace_owner->dispatch)
                  .enabled (message_flow_log_mode_t::detailed)) {
                detail::message_flow_tracer_t (trace_owner->dispatch)
                  .trace (message_flow_log_mode_t::detailed, message_flow_outcome_t::received, [&] {
                      trace_packet_name = packet_name;
                      trace_actor_id = actor_execution_id;
                      trace_spot_id = actor_execution_spot_id;
                      return message_flow_event_t{
                        .outcome = message_flow_outcome_t::received,
                        .surface = dispatch_error_surface_t::spot_actor,
                        .message_kind = trace_message_kind,
                        .packet_name = trace_packet_name,
                        .spot_id = trace_spot_id.empty () ? std::nullopt
                                                          : std::make_optional (trace_spot_id),
                        .actor_id = trace_actor_id.empty () ? std::nullopt
                                                            : std::make_optional (trace_actor_id),
                        .detail_stage = "invoke_erased.enter",
                        .detail_result =
                          std::string ("serial_dispatch=") + (serial_dispatch ? "true" : "false")};
                  });
            }
        }
        std::string callback_spot_id;
        if (trace_owner && trace_owner->handler_invocation_for_tests) {
            callback_spot_id = actor_execution_spot_id;
            trace_owner->handler_invocation_for_tests (
              detail::handler_invocation_phase_t::before_admission, packet_name,
              actor_execution_spot_id, actor_execution_id);
        }
        std::shared_ptr<spot_publish_terminal_t> relocatable;
        std::shared_ptr<spot_handler_terminal_t> completion;
        if (publish)
            completion = relocatable =
              std::make_shared<spot_publish_terminal_t> (std::move (*publish));
        else
            completion = std::make_shared<spot_handler_terminal_t> ();
        if (application_record && before_application_handler)
            application_record->admission.retain_initial (std::move (before_application_handler));
        auto task = completion->task ();
        if (retained_message) {
            const auto original =
              std::static_pointer_cast<const detail::instance_spot_retained_message_t> (
                retained_message);
            original->completion = completion;
        }
        auto state = _state;
        const auto coordinator = state->ensure_spot_serial_executor ();
        const bool requires_spot_serial = coordinator && coordinator->uses_spot_execution_gate ();
        if (actor_queue_dispatch == actor_queue_dispatch_t::acquire && !actor_execution_key.empty ()
            && coordinator) {
            serial_dispatch = true;
        }
        if (trace_owner
            && detail::message_flow_tracer_t (trace_owner->dispatch)
                 .enabled (message_flow_log_mode_t::detailed)) {
            report_actor_dispatch_stage_trace_lazy (
              trace_owner, message_flow_outcome_t::received, trace_message_kind, trace_packet_name,
              trace_spot_id, trace_actor_id, "invoke_erased.queue_select", [&] {
                  return std::string ("actor_queue=coordinator")
                         + " spot_serial=" + (requires_spot_serial ? "true" : "false");
              });
        }
        if (!serial_dispatch) {
            const bool admission_preclaimed = static_cast<bool> (application_admission_terminal);
            if (!admission_preclaimed
                && !state->admit (true,
                                  static_cast<const detail::instance_spot_retained_message_t *> (
                                    retained_message.get ()))) {
                return task_t<zlink::message_t> (
                  detail::result_access_t::failure<zlink::message_t> (state->admission_error ()));
            }
            completion->release_admission =
              admission_preclaimed ? std::move (application_admission_terminal)
                                   : std::function<void ()>{[state] { state->leave_callback (); }};
            const auto admission_terminal = completion;
            try {
                detail::callback_context_scope_t callback_scope (state.get ());
                std::shared_ptr<std::pair<zlink::message_t, spot_inbound_message_t>> carrier;
                if (application_record) {
                    application_record->set_invocation (std::move (message), std::move (metadata));
                    carrier = {application_record, &*application_record->invocation ()};
                } else {
                    completion->carrier.emplace (std::move (message), std::move (metadata));
                    carrier = {completion, &*completion->carrier};
                }
                runtime::actor_execution_scope_t actor_execution (
                  std::move (actor_execution_key), std::move (actor_execution_spot_id));
                if (after_application_admission)
                    after_application_admission ();
                if (application_record)
                    application_record->retire_invocation = {};
                if (application_record)
                    application_record->admission.enter_handler ();
                else if (before_application_handler)
                    before_application_handler ();
                auto handler_task = state->handler_invokers[handler_index](
                  spot, actor, services, serializers, carrier->first, carrier->second);
                detail::observe_task_completion (
                  handler_task, [state, completion, carrier, admission_terminal, trace_message_kind,
                                 trace_packet_name, trace_spot_id, trace_actor_id] (
                                  const result_t<zlink::message_t> &result) mutable {
                      if (state->node
                          && detail::message_flow_tracer_t (state->node->dispatch)
                               .enabled (message_flow_log_mode_t::detailed)) {
                          report_actor_dispatch_stage_trace_lazy (
                            state->node, message_flow_outcome_t::dispatched, trace_message_kind,
                            trace_packet_name, trace_spot_id, trace_actor_id,
                            "invoke_erased.application_handler", [&] {
                                return std::string ("result=finished success=")
                                       + (result ? "true" : "false");
                            });
                      }
                      settle_handler_admission_once (admission_terminal);
                      if (result) {
                          completion->complete (
                            result_t<zlink::message_t>::success (result.value ()));
                          return;
                      }
                      completion->complete (result_t<zlink::message_t>::failure (
                        result.error_kind (), result.error () != nullptr ? result.error ()->what ()
                                                                         : "spot handler failed"));
                  });
            }
            catch (const framework_exception_t &error) {
                report_actor_dispatch_stage_trace (
                  state->node, message_flow_outcome_t::dispatched, trace_message_kind,
                  trace_packet_name, trace_spot_id, trace_actor_id,
                  "invoke_erased.application_handler", "result=finished success=false");
                settle_handler_admission_once (admission_terminal);
                completion->complete (detail::result_access_t::failure<zlink::message_t> (error));
            }
            catch (const std::exception &error) {
                report_actor_dispatch_stage_trace (
                  state->node, message_flow_outcome_t::dispatched, trace_message_kind,
                  trace_packet_name, trace_spot_id, trace_actor_id,
                  "invoke_erased.application_handler", "result=finished success=false");
                settle_handler_admission_once (admission_terminal);
                completion->complete (result_t<zlink::message_t>::failure (
                  framework_error_kind_t::internal_failure, error.what ()));
            }
            catch (...) {
                report_actor_dispatch_stage_trace (
                  state->node, message_flow_outcome_t::dispatched, trace_message_kind,
                  trace_packet_name, trace_spot_id, trace_actor_id,
                  "invoke_erased.application_handler", "result=finished success=false");
                settle_handler_admission_once (admission_terminal);
                completion->complete (result_t<zlink::message_t>::failure (
                  framework_error_kind_t::internal_failure, "spot handler threw an exception"));
            }
            return task;
        }
        const bool has_transferred_owner_reservation =
          static_cast<bool> (transfer_owner_reservation);
        runtime::serial_work_options_t work_options{
          runtime::serial_work_lane_t::application, transferred_owner_byte_cost,
          admit_actor_queue ? std::function<void ()>{} : transfer_owner_reservation};
        work_options.retained_message = retained_message;
        std::shared_ptr<std::pair<zlink::message_t, spot_inbound_message_t>> carrier;
        if (application_record) {
            application_record->set_invocation (std::move (message), std::move (metadata));
            carrier = {application_record, &*application_record->invocation ()};
        } else {
            completion->carrier.emplace (std::move (message), std::move (metadata));
            carrier = {completion, &*completion->carrier};
        }
        if (application_record)
            work_options.application_record = application_record;
        work_options.relocatable = relocatable;
        auto dispatch_flow = runtime::flow_context_t::current ();
        auto trace_serial_queue = coordinator ? coordinator->spot_queue () : state->serial_queue;
        std::function<bool (std::string, runtime::serial_execution_queue_t::async_work_t,
                            runtime::serial_work_options_t)>
          post_serial;
        if (coordinator && !actor_execution_key.empty ()) {
            const auto current_turn = actor_queue_dispatch == actor_queue_dispatch_t::current_turn;
            // Retain the Actor queue before the transfer coordinator decides
            // whether to retain or post the packet.
            const auto executor = current_turn
                                    ? detail::spot_serial_executor_t::actor_executor_ptr_t{}
                                    : coordinator->find_actor_executor (actor_execution_key);
            post_serial = [coordinator, executor, completion, current_turn] (
                            std::string name, runtime::serial_execution_queue_t::async_work_t work,
                            runtime::serial_work_options_t options) {
                auto rejected = [completion] {
                    completion->complete (result_t<zlink::message_t>::failure (
                      framework_error_kind_t::shutting_down,
                      "spot serial queue is closed or stopping"));
                };
                return coordinator->execute_actor (executor, std::move (name), std::move (work),
                                                   std::move (options), current_turn,
                                                   std::move (rejected));
            };
        } else {
            post_serial = [state] (std::string name,
                                   runtime::serial_execution_queue_t::async_work_t work,
                                   runtime::serial_work_options_t options) {
                return state->try_post_serial_async (std::move (name), std::move (work),
                                                     std::move (options));
            };
        }
        const bool admission_preclaimed = static_cast<bool> (application_admission_terminal);
        // The work is admitted here, before its queue: a turn that starts
        // after the seal still runs it (Spot address messaging §7 step 2).
        if (!admission_preclaimed
            && !state->admit (true, static_cast<const detail::instance_spot_retained_message_t *> (
                                      retained_message.get ()))) {
            // Relocation ingress is held before this admission is asked (Host relocation §14).
            if (relocatable && state->serial_queue && state->serial_queue->relocation_sealed ()) {
                publish->refused = relocatable->leave ();
                relocatable->before_application_handler = std::move (before_application_handler);
                relocatable->finish_leave ();
                return task;
            }
            return task_t<zlink::message_t> (
              detail::result_access_t::failure<zlink::message_t> (state->admission_error ()));
        }
        completion->release_admission =
          admission_preclaimed ? std::move (application_admission_terminal)
                               : std::function<void ()>{[state] { state->leave_callback (); }};
        const auto admission_terminal = completion;
        if (application_record) {
            application_record->retire_invocation =
              [completion, admission_terminal,
               on_application_export =
                 std::move (on_application_export)] (result_t<void> terminal) {
                  if (terminal && on_application_export)
                      on_application_export ();
                  settle_handler_admission_once (admission_terminal);
                  completion->complete (terminal
                                          ? result_t<zlink::message_t>::success (zlink::message_t{})
                                          : detail::propagate_failure<zlink::message_t> (
                                              terminal, "Actor application queue stopped"));
              };
        }
        completion->before_application_handler = std::move (before_application_handler);
        runtime::serial_execution_queue_t::async_work_t work =
          [state, handler_index, spot, actor, &services, &serializers,
           carrier = std::move (carrier), completion, dispatch_flow = std::move (dispatch_flow),
           actor_execution_key = std::move (actor_execution_key),
           actor_execution_spot_id = std::move (actor_execution_spot_id),
           before_invoke = std::move (before_invoke), trace_message_kind, trace_packet_name,
           trace_actor_id, trace_spot_id, admission_terminal, retained_message, application_record,
           actor_queue_dispatch, kind] (auto complete) mutable {
              runtime::flow_context_t::scope_t callback_flow (std::move (dispatch_flow));
              // incarnation을 넘길 때는 원본 activation record를 그대로 사용한다.
              if (state->closed) {
                  if (retained_message) {
                      const auto original =
                        std::static_pointer_cast<const detail::instance_spot_retained_message_t> (
                          retained_message);
                      if (original->completion) {
                          auto pending = original->completion->task ();
                          if (pending.await_ready ()) {
                              const auto terminal = detail::task_result_access_t::read (pending);
                              complete ([state, completion, admission_terminal, terminal] {
                                  settle_handler_admission_once (admission_terminal);
                                  completion->complete (terminal);
                              });
                              return;
                          }
                      }
                  }
                  const auto owner = state->state_lane_owner ();
                  const auto current = owner ? owner->lane.run_sync ([&] {
                      const auto found =
                        owner->spot_contexts_by_id.find (std::string (state->spot_id));
                      return found == owner->spot_contexts_by_id.end ()
                               ? std::shared_ptr<detail::spot_context_state_t>{}
                               : detail::spot_context_access_t::state (found->second);
                  })
                                             : std::shared_ptr<detail::spot_context_state_t>{};
                  if (retained_message && !current) {
                      const auto original =
                        std::static_pointer_cast<const detail::instance_spot_retained_message_t> (
                          retained_message);
                      if (original->resume_missing) {
                          auto running = std::make_shared<task_t<zlink::message_t>> (
                            original->resume_missing ());
                          detail::observe_task_terminal (
                            *running, [state, running, completion, admission_terminal,
                                       complete] (const result_t<zlink::message_t> &result) {
                                complete ([state, completion, admission_terminal, result] {
                                    settle_handler_admission_once (admission_terminal);
                                    completion->complete (result);
                                });
                            });
                          return;
                      }
                  }
                  if (!retained_message || !current || current == state
                      || !current->spot_instance) {
                      complete ([state, completion, admission_terminal, retained_message] {
                          settle_handler_admission_once (admission_terminal);
                          completion->complete (
                            retained_message
                              ? result_t<zlink::message_t>::failure (
                                  framework_error_kind_t::internal_failure, "SPOT is closed.")
                              : detail::result_access_t::failure<zlink::message_t> (
                                  state->admission_error ()));
                      });
                      return;
                  }
                  const auto original =
                    std::static_pointer_cast<const detail::instance_spot_retained_message_t> (
                      retained_message);
                  const auto now = std::chrono::duration_cast<std::chrono::milliseconds> (
                                     std::chrono::system_clock::now ().time_since_epoch ())
                                     .count ();
                  if (original->original_activation->activation.request
                      && original->original_activation->activation.target.authority_owner_generation
                           == 0
                      && original->original_activation->activation.target.deadline_unix_ms <= now) {
                      complete ([state, completion, admission_terminal] {
                          settle_handler_admission_once (admission_terminal);
                          completion->complete (result_t<zlink::message_t>::failure (
                            framework_error_kind_t::deadline_exceeded,
                            "Instance Spot activation deadline expired"));
                      });
                      return;
                  }
                  auto empty_services = current->activation_scope
                                          ? std::shared_ptr<service_provider_t>{}
                                          : std::make_shared<service_provider_t> ();
                  auto &provider = current->activation_scope
                                     ? current->activation_scope->provider ()
                                     : *empty_services;
                  auto replay = spot_handler_registry_t (current).invoke_erased (
                    {}, spot_handler_kind_t::packet, state->handlers[handler_index].packet_name, {},
                    std::type_index (typeid (void)), current->spot_instance.get (), nullptr,
                    provider, *current->channel_runtime->serializers, carrier->first,
                    carrier->second, false);
                  detail::observe_task_completion (
                    replay, [state, current, carrier, completion, admission_terminal, complete,
                             empty_services] (const result_t<zlink::message_t> &result) mutable {
                        complete ([state, completion, admission_terminal, result] {
                            settle_handler_admission_once (admission_terminal);
                            completion->complete (result);
                        });
                    });
                  return;
              }

              runtime::actor_execution_scope_t actor_execution (
                std::move (actor_execution_key), std::move (actor_execution_spot_id));
              report_actor_dispatch_stage_trace (
                state->node, message_flow_outcome_t::dispatched, trace_message_kind,
                trace_packet_name, trace_spot_id, trace_actor_id,
                "invoke_erased.serial_queue_execute", "started=true");
              // This adapter delivers the task result in both execution modes.
              // A current-turn replay belongs to its enclosing handler task;
              // only a newly acquired queued handler reports a gate terminal.
              auto finish_handler = [completion, admission_terminal, complete,
                                     turn =
                                       actor_queue_dispatch == actor_queue_dispatch_t::acquire
                                         ? detail::capture_current_serial_turn ()
                                         : nullptr] (result_t<zlink::message_t> result) mutable {
                  complete (
                    [completion, admission_terminal, turn, result = std::move (result)] () mutable {
                        const auto terminal =
                          result ? result_t<void>::success ()
                                 : detail::propagate_failure<void> (result, "spot handler failed");
                        settle_handler_admission_once (admission_terminal);
                        completion->complete (std::move (result));
                        if (turn)
                            terminal.value ();
                    });
              };
              try {
                  if (before_invoke) {
                      auto redirected = before_invoke (carrier->first, carrier->second);
                      if (redirected) {
                          complete ([completion, admission_terminal,
                                     result = std::move (*redirected)] () mutable {
                              settle_handler_admission_once (admission_terminal);
                              completion->complete (std::move (result));
                          });
                          return;
                      }
                  }
                  detail::callback_context_scope_t callback_scope (state.get ());
                  if (application_record)
                      application_record->retire_invocation = {};
                  if (application_record)
                      application_record->admission.enter_handler ();
                  else if (completion->before_application_handler)
                      completion->before_application_handler ();
                  auto handler_task = state->handler_invokers[handler_index](
                    spot, actor, services, serializers, carrier->first, carrier->second);
                  detail::observe_task_completion (
                    handler_task, [state, finish_handler, carrier, trace_message_kind,
                                   trace_packet_name, trace_spot_id, trace_actor_id,
                                   kind] (const result_t<zlink::message_t> &result) mutable {
                        if (state->node
                            && detail::message_flow_tracer_t (state->node->dispatch)
                                 .enabled (message_flow_log_mode_t::detailed)) {
                            report_actor_dispatch_stage_trace_lazy (
                              state->node, message_flow_outcome_t::dispatched, trace_message_kind,
                              trace_packet_name, trace_spot_id, trace_actor_id,
                              "invoke_erased.application_handler", [&] {
                                  return std::string ("result=finished success=")
                                         + (result ? "true" : "false");
                              });
                        }
                        if (result) {
                            finish_handler (result);
                        } else if (kind == spot_handler_kind_t::packet) {
                            finish_handler (detail::result_access_t::failure<zlink::message_t> (
                              detail::spot_application_failure (result)));
                        } else {
                            finish_handler (result_t<zlink::message_t>::failure (
                              result.error_kind (),
                              result.error () ? result.error ()->what () : "spot handler failed"));
                        }
                    });
              }
              catch (const framework_exception_t &error) {
                  report_actor_dispatch_stage_trace (
                    state->node, message_flow_outcome_t::dispatched, trace_message_kind,
                    trace_packet_name, trace_spot_id, trace_actor_id,
                    "invoke_erased.application_handler", "result=finished success=false");
                  finish_handler (detail::result_access_t::failure<zlink::message_t> (error));
              }
              catch (const std::exception &error) {
                  report_actor_dispatch_stage_trace (
                    state->node, message_flow_outcome_t::dispatched, trace_message_kind,
                    trace_packet_name, trace_spot_id, trace_actor_id,
                    "invoke_erased.application_handler", "result=finished success=false");
                  finish_handler (result_t<zlink::message_t>::failure (
                    framework_error_kind_t::internal_failure, error.what ()));
              }
              catch (...) {
                  report_actor_dispatch_stage_trace (
                    state->node, message_flow_outcome_t::dispatched, trace_message_kind,
                    trace_packet_name, trace_spot_id, trace_actor_id,
                    "invoke_erased.application_handler", "result=finished success=false");
                  finish_handler (result_t<zlink::message_t>::failure (
                    framework_error_kind_t::internal_failure, "spot handler threw an exception"));
              }
          };
        work_options.completion = [admission_terminal] (result_t<void> terminal) {
            if (!terminal) {
                settle_handler_admission_once (admission_terminal);
                admission_terminal->complete (detail::propagate_failure<zlink::message_t> (
                  terminal, "Spot handler queue stopped"));
            }
        };
        const auto submit = [&] {
            return post_serial ("spot-handler", std::move (work), std::move (work_options));
        };
        const auto admission =
          admit_actor_queue ? admit_actor_queue (submit) : std::make_optional (submit ());
        if (!admission) {
            settle_handler_admission_once (admission_terminal);
            if (after_application_admission)
                after_application_admission ();
            return task_t<zlink::message_t> (
              result_t<zlink::message_t>::success (zlink::message_t{}));
        }
        const bool posted = *admission;
        if (posted && admit_actor_queue && transfer_owner_reservation)
            transfer_owner_reservation ();
        if (trace_owner
            && detail::message_flow_tracer_t (trace_owner->dispatch)
                 .enabled (message_flow_log_mode_t::detailed)) {
            report_actor_dispatch_stage_trace_lazy (
              trace_owner,
              posted && (kind == spot_handler_kind_t::packet || !application_record)
                ? message_flow_outcome_t::admitted
                : message_flow_outcome_t::received,
              trace_message_kind, trace_packet_name, trace_spot_id, trace_actor_id,
              "invoke_erased.post_serial", [&] {
                  return std::string ("posted=") + (posted ? "true" : "false")
                         + (trace_serial_queue
                              ? " closed="
                                  + std::string (trace_serial_queue->closed () ? "true" : "false")
                                  + " pending="
                                  + std::to_string (trace_serial_queue->pending_count ())
                              : " queue=inline");
              });
        }
        if (trace_owner && trace_owner->handler_invocation_for_tests)
            trace_owner->handler_invocation_for_tests (
              detail::handler_invocation_phase_t::after_queue_submission, packet_name,
              callback_spot_id, actor_execution_id);
        if (!posted) {
            if (relocatable && !state->serial_queue->closed ()) {
                publish->refused = relocatable->leave ();
                relocatable->finish_leave ();
                return task;
            }
            // The queue did not take the work: its admission ends here.
            if (!admission_preclaimed)
                settle_handler_admission_once (admission_terminal);
            /* Spot address messaging §7 step 3: the Close that releases this
                 * incarnation closed its queue in the same decision, so a retained
                 * Instance intent message is refused before admission with the
                 * owner fence. */
            if (retained_message && state->state_sync ([&state] { return state->closed; }))
                return task_t<zlink::message_t> (
                  detail::result_access_t::failure<zlink::message_t> (detail::with_failure_code (
                    detail::make_framework_origin_exception (
                      framework_error_kind_t::unavailable,
                      "The Instance Spot incarnation released its authority."),
                    static_cast<std::uint32_t> (
                      runtime::protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING))));
            /* Dispatch rejection is framework-generated (zlink.origin
             * marker on the resulting error reply). */
            return task_t<zlink::message_t> (detail::result_access_t::failure<zlink::message_t> (
              detail::make_framework_origin_exception (framework_error_kind_t::shutting_down,
                                                       "spot serial queue is closed or stopping")));
        }
        if (after_application_admission)
            after_application_admission ();
        return task;
    }
    if (kind == spot_handler_kind_t::actor_send && trace_owner) {
        detail::dispatch_error_reporter_t (trace_owner->dispatch).report_lazy ([&] {
            return message_dispatch_error_event_t{
              .surface = dispatch_error_surface_t::spot_actor,
              .message_kind = dispatch_message_kind_t::actor_send,
              .reason = dispatch_error_reason_t::handler_missing,
              .action = dispatch_error_action_t::drop,
              .packet_name = std::string (packet_name),
              .spot_id = actor_execution_spot_id,
              .actor_id = actor_execution_id.empty ()
                            ? std::nullopt
                            : std::make_optional (std::string (actor_execution_id)),
              .correlation_id = metadata.correlation_id,
              .mesh_name = trace_owner->snapshot.name};
        });
        runtime::runtime_metrics_t metrics (trace_owner->monitoring);
        if (metrics.enabled ())
            metrics.counter ("zlink.mesh_node.messages.dropped", "{message}", 1,
                             {{"mesh_name", trace_owner->snapshot.name},
                              {"surface", "actor"},
                              {"message_kind", "send"},
                              {"reason", "no_handler"}});
    }
    std::ostringstream error_message;
    error_message << "spot handler is not registered: packet='" << packet_name << "', topic='"
                  << topic << "', kind=" << static_cast<int> (kind) << ", actor_type='"
                  << actor_type.name () << "', registered=[";
    for (std::size_t index = 0; index < _state->handlers.size (); ++index) {
        if (index > 0) {
            error_message << "; ";
        }
        const auto &descriptor = _state->handlers[index];
        error_message << "packet='" << descriptor.packet_name << "', topic='" << descriptor.topic
                      << "', kind=" << static_cast<int> (descriptor.kind) << ", actor_type='"
                      << descriptor.actor_type.name () << "'";
    }
    error_message << "]";
    /* Route resolution failure is framework-generated (zlink.origin marker on
     * the resulting error reply); it must stay distinguishable from an
     * application handler's own not_found. */
    return task_t<zlink::message_t> (
      detail::result_access_t::failure<zlink::message_t> (detail::make_framework_origin_exception (
        framework_error_kind_t::not_found, error_message.str ())));
}

} // namespace zlink::framework
