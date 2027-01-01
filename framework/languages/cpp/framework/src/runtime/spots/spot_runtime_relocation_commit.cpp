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
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/locations/location_runtime.hpp"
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

namespace
{
using detail::actor_request_dedup_prefix;
using detail::deactivate_actor_location;
using detail::decrement_actor_count_unlocked;
using detail::erase_actor_route_unlocked;
using detail::release_actor_location_async;
using detail::report_spot_dispatch_trace;
using detail::spot_generation;

using detail::owner_node_generation;
} // namespace

namespace detail
{

bool spot_node_runtime_t::commit_relocation_materialization (
  const std::vector<runtime::stateful::object_ref_t> &targets,
  const std::function<void (bool)> &before_actor_join_completion,
  const std::function<void ()> &actor_join_dispatch_open)
{
    end_relocation_activation_admissions (targets);
    std::vector<std::shared_ptr<spot_context_state_t>> ready;
    std::vector<std::pair<std::string, runtime::stateful::object_ref_t>> owner_fences;
    struct actor_join_completion_record_t
    {
        std::string handoff_id;
        actor_ref_t source_actor;
        actor_ref_t actor;
        spot_id_t source_spot_id;
        std::uint64_t source_spot_generation;
        spot_id_t target_spot_id;
        std::uint64_t target_node_generation = 0;
        std::uint64_t target_authority_owner_generation = 0;
        std::uint64_t target_owner_lease_generation = 0;
        std::uint64_t operation_high = 0;
        std::uint64_t operation_low = 0;
        bool completion_requested = false;
        std::optional<std::vector<std::uint8_t>> reply;
        std::chrono::steady_clock::time_point deadline;
        std::shared_ptr<spot_context_state_t> target_context;
        std::shared_ptr<void> actor_instance;
        detail::spot_actor_admission_callbacks_t admission;
    };
    std::vector<actor_join_completion_record_t> actor_join_completions;
    std::shared_ptr<runtime::stateful::authority_relocation_port_t> authority_store;
    const auto prepared =
      _state->lane
        .run ([&] {
            authority_store = _state->relocation_authority;
            for (const auto &target : targets) {
                if (target.kind == runtime::stateful::object_kind_t::actor) {
                    const auto type = _state->actor_types_by_id.find (target.key);
                    if (type == _state->actor_types_by_id.end ())
                        continue;
                    const auto key = type->second + ":" + target.key;
                    const auto fence = _state->actor_authority_fences.find (key);
                    if (fence == _state->actor_authority_fences.end ())
                        return false;
                    owner_fences.emplace_back (key, target);
                    const auto recovery = _state->actor_join_relocation_recoveries.find (key);
                    if (recovery != _state->actor_join_relocation_recoveries.end ()) {
                        const auto context = _state->spot_contexts_by_id.find (
                          std::string (recovery->second.target_spot_id));
                        const auto instance = _state->actor_instances.find (key);
                        const auto factory = _state->actor_factories.find (type->second);
                        if (context == _state->spot_contexts_by_id.end () || !context->second._state
                            || instance == _state->actor_instances.end ()
                            || factory == _state->actor_factories.end ())
                            return false;
                        const auto admission = context->second._state->actor_admissions.find (
                          factory->second.actor_type);
                        if (admission == context->second._state->actor_admissions.end ())
                            return false;
                        actor_join_completions.push_back (
                          {recovery->second.handoff_id, recovery->second.source_actor,
                           ::zlink::framework::detail::actor_ref_access_t::make (
                             node_rid_t::from_string (target.node_id), type->second, target.key,
                             target.object_generation, target.mesh_name),
                           recovery->second.source_spot_id, recovery->second.source_spot_generation,
                           recovery->second.target_spot_id, recovery->second.target_node_generation,
                           target.authority_owner_generation, 0,
                           recovery->second.completion_operation_id_high,
                           recovery->second.completion_operation_id_low,
                           recovery->second.completion_requested, recovery->second.admission_reply,
                           recovery->second.deadline, context->second._state, instance->second,
                           admission->second});
                    }
                    continue;
                }
                const auto context = _state->spot_contexts_by_id.find (target.key);
                if (context != _state->spot_contexts_by_id.end () && context->second._state) {
                    ready.push_back (context->second._state);
                    owner_fences.emplace_back (target.key, target);
                }
            }
            return true;
        })
        .get ();
    if (!prepared || (actor_join_dispatch_open && actor_join_completions.empty ()))
        return false;
    if (!owner_fences.empty () && !authority_store)
        return false;
    bool skip_before_join_normalization = false;
    for (const auto &[key, target] : owner_fences) {
        std::optional<runtime::stateful::authority_relocation_reference_t> authority;
        std::exception_ptr read_failure;
        try {
            authority = authority_store->read (target.kind, target.key);
        }
        catch (const framework_exception_t &error) {
            if (target.kind != runtime::stateful::object_kind_t::actor
                || detail::is_transient_error (error.kind ()))
                throw;
            read_failure = std::current_exception ();
        }
        if (read_failure) {
            // The host already adopted the committed authority fence before
            // entering materialization commit (membership §4.2). While the
            // owner lease remains live, finish local restore completion and
            // report the permanent read failure instead of leaving the object
            // recovering.
            const auto adopted =
              _state->lane
                .run ([&] () -> std::optional<std::pair<std::uint64_t, std::uint64_t>> {
                    const auto fence = _state->actor_authority_fences.find (key);
                    if (fence == _state->actor_authority_fences.end ()
                        || fence->second.authority_owner_generation
                             < target.authority_owner_generation
                        || fence->second.owner_lease_generation == 0)
                        return std::nullopt;
                    return std::pair{fence->second.authority_owner_generation,
                                     fence->second.owner_lease_generation};
                })
                .get ();
            if (!adopted)
                std::rethrow_exception (read_failure);
            const auto live = _state->location_lifecycle
                                ? authority_store->owner_lease_live (
                                    {_state->location_lifecycle->execution_runtime ().owner_id (),
                                     static_cast<std::int64_t> (adopted->second)})
                                : std::optional<bool>{};
            if (live && !*live)
                std::rethrow_exception (read_failure);
            _state->lane
              .run ([&] {
                  for (auto &completion : actor_join_completions) {
                      if (completion.actor.actor_id ().value () == target.key
                          && completion.actor.object_generation () == target.object_generation) {
                          completion.target_authority_owner_generation = adopted->first;
                          completion.target_owner_lease_generation = adopted->second;
                          break;
                      }
                  }
              })
              .get ();
            _state->runtime_failures ()->report (read_failure);
            skip_before_join_normalization = true;
            continue;
        }
        if (!authority || authority->target.kind != target.kind
            || authority->target.key != target.key
            || authority->target.object_generation != target.object_generation
            || authority->target.mesh_name != target.mesh_name
            || authority->target.node_id != target.node_id
            || authority->target.authority_owner_generation < target.authority_owner_generation
            || authority->target_owner.owner_id.empty ()
            || authority->target_owner.lease_generation <= 0)
            return false;
        const auto updated =
          _state->lane
            .run ([&] {
                if (target.kind != runtime::stateful::object_kind_t::actor) {
                    const auto context = _state->spot_contexts_by_id.find (key);
                    if (context == _state->spot_contexts_by_id.end () || !context->second._state)
                        return false;
                    if (const auto node = _state->native_node.lock ()) {
                        auto native = std::make_shared<runtime::host::spot_t> (
                          node->bind_relocation_spot (authority->target));
                        _state->native_spots_by_id.insert_or_assign (key, native);
                        context->second._state->native_spot = native;
                    }
                    context->second._state->authority_owner_generation =
                      authority->target.authority_owner_generation;
                    return true;
                }
                const auto fence = _state->actor_authority_fences.find (key);
                if (fence == _state->actor_authority_fences.end ())
                    return false;
                fence->second.authority_owner_generation =
                  authority->target.authority_owner_generation;
                fence->second.owner_lease_generation = authority->target_owner.lease_generation;
                for (auto &completion : actor_join_completions) {
                    if (completion.actor.actor_id ().value () == target.key
                        && completion.actor.object_generation () == target.object_generation) {
                        completion.target_authority_owner_generation =
                          authority->target.authority_owner_generation;
                        completion.target_owner_lease_generation =
                          authority->target_owner.lease_generation;
                        break;
                    }
                }
                return true;
            })
            .get ();
        if (!updated)
            return false;
    }
    // The coordinator owns the prefix until dispatch opens. Once committed, only
    // tail appends are allowed, including Session traffic during lifecycle.
    for (const auto &completion : actor_join_completions) {
        if (!_state->actor_transfer_coordinator->mark_target_committed (
              completion.handoff_id, completion.source_actor, completion.target_spot_id))
            return false;
    }
    if (before_actor_join_completion)
        before_actor_join_completion (skip_before_join_normalization);
    for (const auto &state : ready) {
        if (const auto preparation = state->spot_serial_executor->preparation_lifecycle ()) {
            const auto initialized =
              preparation
                ->run ([state] () -> task_t<void> {
                    if (state->lifecycle.on_initialize && state->spot_instance)
                        co_await state->lifecycle.on_initialize (state->spot_instance.get ());
                    co_return;
                })
                .result ();
            if (!initialized)
                report_spot_close_diagnostic (_state, std::string (state->spot_id),
                                              "on_initialize_failed", initialized.exception ());
            state->complete_preparation (true);
        }
        _state->lane
          .run ([this, state] {
              state->relocation_boundary_active = false;
              if (_state->location_lifecycle) {
                  const runtime::stateful::object_ref_t object{
                    state->is_instance_spot () ? runtime::stateful::object_kind_t::instance_spot
                                               : runtime::stateful::object_kind_t::user_spot,
                    std::string (state->spot_id),
                    state->object_generation,
                    state->authority_owner_generation,
                    state->mesh_name,
                    std::string (state->node_rid.value ())};
                  if (auto gate = execution_queue_on_lane (object))
                      gate->confirm_execution_ready (
                        _state->location_lifecycle->execution_runtime ().execution_clock () ());
              }
          })
          .get ();
        state->complete_relocation_ready (spot_relocation_ready_outcome_t::relocated);
    }
    for (auto &completion : actor_join_completions) {
        if (actor_transfer_marker_enabled ()) {
            emit_actor_transfer_marker ("location_committed", completion.actor,
                                        completion.handoff_id, completion.target_spot_id);
        }
        auto completion_record =
          std::make_shared<actor_join_completion_record_t> (std::move (completion));
        auto report_join_failure = [node = _state,
                                    completion_record] (const result_t<void> &failed) {
            report_actor_join_failure (node, completion_record->actor,
                                       completion_record->target_spot_id,
                                       completion_record->handoff_id, failed);
        };
        auto fail_commit = [node = _state, completion_record, actor_join_dispatch_open,
                            report_join_failure] (result_t<void> failed) noexcept {
            try {
                fail_handoff_backlog (node,
                                      node->actor_transfer_coordinator->fail_commit (
                                        completion_record->handoff_id, true),
                                      &completion_record->actor);
            }
            catch (...) {
                failed = detail::current_exception_result<void> ();
            }
            if (actor_join_dispatch_open)
                actor_join_dispatch_open ();
            report_join_failure (failed);
        };
        auto complete_join = [node = _state, completion_record, fail_commit, report_join_failure,
                              actor_join_dispatch_open] () mutable {
            auto &completion = *completion_record;
            std::shared_ptr<join_completion_delivery_fence_scope_t> delivery_scope;
            std::optional<service_provider_t> root_services;
            try {
                root_services = node->lane.run ([&] { return node->root_services; }).get ();
                if (!root_services) {
                    fail_commit (result_t<void>::failure (
                      framework_error_kind_t::internal_failure,
                      "Actor Join completion root services are unavailable"));
                    return;
                }
                delivery_scope = join_completion_delivery_fence_scope_t::begin (
                  root_services->get_required<actor_gateway_runtime_t> (), completion.actor,
                  [fail_commit] {
                      fail_commit (result_t<void>::failure (
                        framework_error_kind_t::internal_failure, "Actor Join commit failed"));
                  });
            }
            catch (...) {
                fail_commit (detail::current_exception_result<void> ());
                return;
            }
            auto fail_join = [delivery_scope, fail_commit] (result_t<void> failed) mutable {
                delivery_scope->settle (std::move (failed), fail_commit);
            };
            auto finish_join = [node, completion_record, delivery_scope, fail_commit, root_services,
                                actor_join_dispatch_open] (result_t<void> joined,
                                                           std::optional<message_t> reply) mutable {
                auto &completion = *completion_record;
                auto runtime = spot_node_runtime_t (node);
                const auto actor = completion.actor;
                actor_join_completion_t outcome =
                  joined
                    ? actor_join_completion_t (actor_join_accepted_t{completion.operation_high,
                                                                     completion.operation_low,
                                                                     actor, std::move (reply)})
                    : actor_join_completion_t (actor_join_failed_t{completion.operation_high,
                                                                   completion.operation_low,
                                                                   detail::failure_kind (joined)});
                runtime.deliver_actor_join_completion_async (
                  actor, std::move (outcome),
                  [node, completion_record, joined = std::move (joined), fail_commit, root_services,
                   actor_join_dispatch_open] (result_t<void> delivered) mutable noexcept {
                      if (!joined) {
                          fail_commit (!delivered ? std::move (delivered) : std::move (joined));
                          return;
                      }
                      try {
                          const auto commit = [] (auto node, auto completion_record,
                                                  result_t<void> delivered, auto dispatch_open,
                                                  service_provider_t services) -> task_t<void> {
                              const auto &completion = *completion_record;
                              const auto key = actor_key (completion.actor);
                              auto &coordinator = *node->actor_transfer_coordinator;
                              std::optional<std::vector<handoff_packet_t>> replay;
                              bool prefix_refused = false;
                              if (delivered) {
                                  spot_node_runtime_t owner (node);
                                  auto queue = co_await owner.actor_application_queue (
                                    completion.actor.actor_id ().value ());
                                  if (queue) {
                                      const auto accepted =
                                        co_await queue->adopt_application_prefix ([&] {
                                            replay = coordinator.complete_commit_and_take_backlog (
                                              completion.handoff_id, completion.source_actor,
                                              completion.target_spot_id);
                                            if (!replay)
                                                return std::vector<runtime::serial_prefix_work_t>{};
                                            return owner.actor_handoff_prefix (
                                              completion.actor, std::move (*replay), services,
                                              completion.handoff_id);
                                        });
                                      if (!accepted) {
                                          prefix_refused = true;
                                          if (!replay) {
                                              replay =
                                                coordinator.complete_commit_and_take_backlog (
                                                  completion.handoff_id, completion.source_actor,
                                                  completion.target_spot_id);
                                              if (replay)
                                                  fail_handoff_backlog (node, std::move (*replay),
                                                                        &completion.actor);
                                          }
                                      }
                                  } else {
                                      replay = coordinator.complete_commit_and_take_backlog (
                                        completion.handoff_id, completion.source_actor,
                                        completion.target_spot_id);
                                      if (replay && !replay->empty ()) {
                                          prefix_refused = true;
                                          fail_handoff_backlog (node, std::move (*replay),
                                                                &completion.actor);
                                      }
                                  }
                              } else {
                                  auto sealed = co_await coordinator.seal_failed_join_completion (
                                    key, completion.handoff_id);
                                  if (sealed)
                                      replay.emplace (std::move (*sealed));
                              }
                              const bool sealed =
                                !replay
                                && coordinator.phase (key)
                                     == actor_move_phase_t::remote_join_completion_sealed;
                              co_await node->lane.run_task ([&] {
                                  if (replay) {
                                      const auto context = node->spot_contexts_by_id.find (
                                        std::string (completion.target_spot_id));
                                      if (context != node->spot_contexts_by_id.end ()
                                          && node->location_lifecycle) {
                                          if (const auto state =
                                                spot_context_access_t::state (context->second)) {
                                              if (const auto spot_exec =
                                                    state->spot_serial_executor) {
                                                  if (const auto actor_exec =
                                                        spot_exec->actor_executor (key);
                                                      actor_exec && actor_exec->queue ()) {
                                                      actor_exec->queue ()
                                                        ->confirm_execution_ready (
                                                          node->location_lifecycle
                                                            ->execution_runtime ()
                                                            .execution_clock () ());
                                                  }
                                              }
                                          }
                                      }
                                  }
                                  if (replay || sealed) {
                                      const auto found =
                                        node->actor_join_relocation_recoveries.find (key);
                                      if (found != node->actor_join_relocation_recoveries.end ()
                                          && found->second.handoff_id == completion.handoff_id)
                                          node->actor_join_relocation_recoveries.erase (found);
                                  }
                              });
                              if (!replay) {
                                  if (sealed) {
                                      if (dispatch_open)
                                          dispatch_open ();
                                      co_return;
                                  }
                                  throw framework_exception_t (
                                    framework_error_kind_t::internal_failure,
                                    "Actor Join completion commit failed");
                              }
                              if (prefix_refused)
                                  throw framework_exception_t (
                                    framework_error_kind_t::shutting_down,
                                    "remote Actor handoff prefix was refused");
                              if (dispatch_open)
                                  dispatch_open ();
                              if (!delivered) {
                                  fail_handoff_backlog (node, std::move (*replay),
                                                        &completion.actor);
                                  report_spot_dispatch_error (
                                    node, dispatch_error_surface_t::actor_relocation,
                                    dispatch_message_kind_t::control,
                                    dispatch_error_reason_t::handler_exception,
                                    dispatch_error_action_t::drop, "OnJoinCompleted", {}, {},
                                    std::string (completion.actor.actor_id ().value ()),
                                    delivered.exception (), {});
                                  co_return;
                              }
                              co_return;
                          };
                          auto committed = commit (node, completion_record, std::move (delivered),
                                                   actor_join_dispatch_open, *root_services);
                          detail::observe_task_completion (
                            committed, [fail_commit] (const result_t<void> &result) {
                                if (!result)
                                    fail_commit (result);
                            });
                      }
                      catch (...) {
                          fail_commit (detail::current_exception_result<void> ());
                      }
                  },
                  [delivery_scope] (result_t<void> result,
                                    std::function<void (result_t<void>)> settled) mutable {
                      delivery_scope->settle (std::move (result), std::move (settled));
                  },
                  nullptr, completion.completion_requested);
            };
            // The location is committed: a callback failure is only reported.
            auto finish_join_callback = [node, completion_record, finish_join, fail_join,
                                         report_join_failure] (
                                          result_t<void> callback_result) mutable {
                if (!callback_result)
                    report_join_failure (callback_result);
                auto pending = [] (auto node, auto completion_record,
                                   auto finish_join) -> task_t<void> {
                    const auto &completion = *completion_record;
                    std::optional<message_t> reply;
                    auto joined = result_t<void>::success ();
                    try {
                        auto *serializers = co_await node->lane.run_task ([&] {
                            return node->channel_runtime ? node->channel_runtime->serializers
                                                         : nullptr;
                        });
                        if (!serializers)
                            throw framework_exception_t (
                              framework_error_kind_t::protocol_error,
                              "Actor Join completion serializer registry is unavailable");
                        if (completion.reply)
                            reply = message_t::from_raw (zlink::message_t::from (*completion.reply),
                                                         serializers);
                    }
                    catch (...) {
                        joined = detail::current_exception_result<void> ();
                    }
                    if (joined && completion.source_spot_generation != 0) {
                        try {
                            auto leave_parts = std::vector<zlink::message_t>{
                              zlink::message_t::from (runtime::protocol::encode_actor_left (
                                {std::string (completion.source_actor.actor_id ().value ()),
                                 completion.source_actor.object_generation (),
                                 std::string (completion.source_spot_id),
                                 completion.source_spot_generation,
                                 completion.target_authority_owner_generation}))};
                            auto submission =
                              spot_node_runtime_t (node).send_actor_leave_notification (
                                zlink::routing_id_t::from (
                                  std::string (completion.source_actor.node_rid ().value ())),
                                runtime::messaging::message_parts_t (std::move (leave_parts)));
                            zlink::submit_result_t status;
                            if (submission.await_ready ())
                                status = detail::task_result_access_t::read (submission).value ();
                            else {
                                const auto submitted = co_await runtime::observe_until (
                                  std::move (submission), completion.deadline);
                                status = submitted.value ();
                            }
                            if (status != zlink::submit_result_t::ok)
                                throw framework_exception_t (
                                  runtime::messaging::map_submit_result_error_kind (status),
                                  "source Actor leave submission failed");
                        }
                        catch (...) {
                            report_spot_dispatch_trace (
                              node, message_flow_outcome_t::completed,
                              dispatch_error_surface_t::spot_actor,
                              dispatch_message_kind_t::control, "spot_actor_leave", {},
                              completion.source_spot_id,
                              completion.source_actor.actor_id ().value (), completion.handoff_id,
                              message_flow_result_t::failed, std::nullopt, {},
                              std::current_exception ());
                        }
                    }
                    finish_join (std::move (joined), std::move (reply));
                }(node, completion_record, finish_join);
                detail::observe_task_completion (
                  pending, [fail_join] (const result_t<void> &result) mutable {
                      if (!result)
                          fail_join (result);
                  });
            };
            if (completion.admission.on_actor_joined) {
                auto context = completion.target_context;
                auto callback = completion.admission.on_actor_joined;
                auto actor = completion.actor_instance;
                try {
                    context->run_serial_task_async (
                      "spot-relocation-actor-joined",
                      [context, callback, actor] {
                          return callback (context->spot_instance.get (), actor.get ());
                      },
                      [finish_join_callback] (result_t<void> value) mutable {
                          finish_join_callback (std::move (value));
                      });
                }
                catch (...) {
                    finish_join_callback (detail::current_exception_result<void> ());
                }
                return;
            }
            finish_join_callback (result_t<void>::success ());
        };
        try {
            complete_join ();
        }
        catch (...) {
            fail_commit (detail::current_exception_result<void> ());
        }
    }
    return true;
}

} // namespace detail

} // namespace zlink::framework
