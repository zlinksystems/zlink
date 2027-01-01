/* SPDX-License-Identifier: Elastic-2.0 */

#include "spot_runtime_internal.hpp"
#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/locations/location_runtime.hpp"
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
const char *metric_spot_kind (const detail::spot_context_state_t &context) noexcept
{
    return context.is_entry_spot () ? "entry" : context.is_instance_spot () ? "instance" : "user";
}

} // namespace

namespace detail
{
namespace
{

/* Runs a Close Store step (step 1 or 4). A Close that holds its own
 * lifecycle item (`resume`) runs the step on the Framework blocking-call
 * executor, so the item returns its turn while the Location Store works and
 * resumes through the gate (handler turn and execution gate §7); a step that
 * cannot start there ends with ShuttingDown. A Close without its own item
 * runs in its caller's turn, and the step runs there. */
template <typename T>
task_t<T> run_close_step (std::function<task_t<T> ()> step, const detail::task_scheduler_t &resume)
{
    if (!resume)
        return step ();
    return runtime::run_blocking_step<T> (std::move (step));
}

} // namespace

framework_exception_t spot_context_state_t::make_relocation_out_close_failure () const
{
    return detail::with_failure_code (
      detail::make_framework_origin_exception (framework_error_kind_t::unavailable,
                                               is_instance_spot () ? "Instance Spot owner is moving"
                                                                   : "Spot owner is moving"),
      static_cast<std::uint32_t> (runtime::protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING));
}

task_t<void> spot_context_state_t::invoke_spot_closing (
  std::function<task_t<void> (void *, const spot_closing_context_t &, std::stop_token)> callback,
  void *instance,
  spot_closing_context_t context,
  std::stop_token cleanup_cancellation)
{
    while (worker_scheduler && worker_scheduler->has_running ())
        co_await worker_scheduler->drain ();
    std::optional<spot_shutdown_deadline_t> shutdown;
    if (auto owner = state_lane_owner ()) {
        if (owner->shutdown_closing_active.load (std::memory_order_acquire)) {
            std::lock_guard lock (owner->shutdown_closing_mutex);
            shutdown = owner->shutdown_closing_deadline;
        } else if (owner->host_lifecycle) {
            const auto host = owner->host_lifecycle ();
            if (host.shutdown_deadline && host.shutdown_at)
                shutdown = spot_shutdown_deadline_t{*host.shutdown_deadline, *host.shutdown_at,
                                                    host.cleanup_cancellation};
        }
    }
    if (shutdown)
        context.deadline = shutdown->wall_time;
    const bool host_shutdown_active =
      shutdown.has_value () || context.reason == spot_close_reason_t::host_shutdown;
    if (!host_shutdown_active && context.deadline == std::chrono::system_clock::time_point{}) {
        const auto timeout = channel_runtime ? channel_runtime->default_request_timeout
                                             : runtime::configuration::default_request_timeout;
        context.deadline = std::chrono::system_clock::now () + timeout;
    }
    if (!callback || !instance)
        co_return;
    if (cleanup_cancellation.stop_requested () && !host_shutdown_active)
        std::rethrow_exception (make_cancellation_exception (
          "The SPOT closing cleanup was cancelled before the lifecycle callback started."));
    auto closing_context = std::make_shared<const spot_closing_context_t> (std::move (context));
    // Normal Close already holds the lifecycle turn. Teardown after drain
    // cannot post a new item or skip HostShutdown when its deadline expires.
    auto invoke = [this, callback = std::move (callback), instance, closing_context, shutdown,
                   cleanup_cancellation] {
        const auto now = std::chrono::steady_clock::now ();
        closing_started.store (now);
        return callback (instance, *closing_context,
                         shutdown ? shutdown->signal_at (now) : cleanup_cancellation);
    };
    try {
        auto closing = is_entry_spot () && serial_queue && !owns_current_serial_turn ()
                         ? serial_queue->run_drained_lifecycle (std::move (invoke))
                         : invoke ();
        co_await closing;
        closing_started.store ({});
    }
    catch (...) {
        closing_started.store ({});
        throw;
    }
}

void spot_context_state_t::close_now (
  runtime::host::spot_close_begin_t begin,
  runtime::host::spot_close_done_t done,
  detail::task_scheduler_t resume,
  spot_close_reason_t reason,
  std::shared_ptr<spot_serial_executor_t::preparation_t> operation,
  std::chrono::system_clock::time_point deadline,
  std::stop_token cleanup_cancellation,
  framework_error_kind_t member_disposal)
{
    auto owner = state_lane_owner ();
    if (!owner) {
        done (result_t<bool>::success (false));
        return;
    }
    const auto start =
      owner->lane
        .run ([this, &owner, reason, &begin] {
            close_start_t result;
            if (is_relocation_out_close_conflict_core (reason)) {
                result.path = close_path_t::moving;
                return result;
            }
            // Idle cleanup sealed the activation first.
            if (close_reservation != 0)
                return result;
            if (node.get () != owner.get ())
                return result;
            const auto current = owner->spot_contexts_by_id.find (std::string (spot_id));
            // A failed local Close leaves the Spot registered, and only that Close can run again.
            const bool retry = reason == spot_close_reason_t::host_shutdown && closed == reason
                               && current != owner->spot_contexts_by_id.end ()
                               && spot_context_access_t::state (current->second).get () == this;
            if (closed && !retry) {
                result.path = close_path_t::failed;
                return result;
            }
            // Actor membership keeps admission and authority. A Join or leave
            // accepted earlier on this lane has decided its membership.
            if (reason != spot_close_reason_t::host_shutdown && actor_count != 0)
                return result;
            result.path = close_path_t::start;
            result.kind = metric_spot_kind (*this);
            result.token =
              reserve_close_core (*owner, reason == spot_close_reason_t::relocation_out
                                            ? close_reservation_kind_t::relocation_out
                                            : close_reservation_kind_t::explicit_close);
            if (begin) {
                result.authority_begin = std::move (begin);
            } else if (reason == spot_close_reason_t::host_shutdown) {
                result.authority_begin = local_close_step ();
            } else if (is_instance_spot () && owner->begin_instance_spot_close) {
                result.authority_begin = [begin = owner->begin_instance_spot_close, id = spot_id,
                                          name = spot_name, generation = object_generation,
                                          owner_generation = authority_owner_generation] {
                    return begin (id, name, generation, owner_generation);
                };
            } else if (!is_instance_spot () && !is_entry_spot () && owner->begin_user_spot_close) {
                result.authority_begin = [begin = owner->begin_user_spot_close, id = spot_id,
                                          generation = object_generation,
                                          owner_generation = authority_owner_generation] {
                    return begin (id, generation, owner_generation);
                };
            } else {
                result.authority_begin = local_close_step ();
                return result;
            }
            if (reason == spot_close_reason_t::explicit_close)
                result.decision = begin_closing_decision_core ();
            return result;
        })
        .get ();
    if (start.path == close_path_t::not_executed) {
        done (result_t<bool>::success (false));
        return;
    }
    if (start.path == close_path_t::moving) {
        done (detail::result_access_t::failure<bool> (make_relocation_out_close_failure ()));
        return;
    }
    if (start.path == close_path_t::failed) {
        done (result_t<bool>::failure (framework_error_kind_t::unavailable,
                                       "Spot Close failed after admission was sealed"));
        return;
    }

    // The Close ends its reservation in the same lane turn that takes the
    // merged requests, so every merged request receives this result.
    const auto token = start.token;
    auto settle = [self = shared_from_this (), owner, done, token, reason,
                   kind = start.kind] (result_t<bool> result, bool closing_failed = false) {
        auto merged = owner->lane
                        .run ([&] {
                            self->clear_close_reservation_core (token);
                            return std::exchange (self->merged_close_results, {});
                        })
                        .get ();
        if (result && result.value ()) {
            runtime::runtime_metrics_t metrics (owner->monitoring);
            if (metrics.enabled ())
                metrics.updown ("zlink.spot.count", "{spot}", -1,
                                {{"mesh_name", owner->snapshot.name}, {"spot_kind", kind}});
        }
        // A failed OnClosing does not change the Close result (Spot address
        // messaging §7 step 2), but Host shutdown ends with TeardownFailed
        // (Spot-Actor membership §5), so only its own request receives false.
        const bool shutdown_failed =
          closing_failed && result && reason == spot_close_reason_t::host_shutdown;
        done (shutdown_failed ? result_t<bool>::success (false) : result);
        for (auto &waiter : merged)
            waiter (result);
    };
    runtime::host::after_close_step (
      run_close_step<runtime::host::spot_close_commit_t> (start.authority_begin, resume), resume,
      [self = shared_from_this (), decision = start.decision, owner, token, settle, reason, resume,
       operation, deadline, cleanup_cancellation,
       member_disposal] (result_t<runtime::host::spot_close_commit_t> commit) mutable {
          if (decision)
              decision->complete (result_t<bool>::success (commit && commit.value ().release));
          if (!commit) {
              settle (detail::propagate_failure<bool> (commit, "Spot Close step 1 failed"));
              return;
          }
          if (!commit.value ().release) {
              // Step 1 ended the Close and left the authority unchanged.
              settle (std::move (commit.value ().result));
              return;
          }
          self->run_local_close_steps (owner, token, std::move (commit.value ().release),
                                       std::move (commit.value ().reincarnate),
                                       std::move (commit.value ().discard_reincarnation),
                                       std::move (settle), std::move (resume), reason, operation,
                                       deadline, cleanup_cancellation, member_disposal);
      });
}

task_t<bool> spot_context_state_t::discarded_membership_t::retire (
  std::function<task_t<result_t<void>> (const member_t &)> cleanup)
{
    std::exception_ptr first;
    for (const auto &member : members) {
        try {
            // Discard closed all queues before OnClosing (Host relocation §14).
            const auto cleaned = co_await cleanup (member);
            if (!cleaned && !first)
                first = cleaned.exception ();
        }
        catch (const std::exception &) {
            if (!first)
                first = std::current_exception ();
        }
    }
    members.clear ();
    if (first)
        std::rethrow_exception (first);
    co_return true;
}

void spot_context_state_t::run_local_close_steps (
  const std::shared_ptr<spot_node_builder_state_t> &owner,
  std::uint64_t token,
  std::function<task_t<bool> ()> release,
  std::function<task_t<authority_snapshot_t> ()> reincarnate,
  std::function<task_t<bool> (const authority_snapshot_t &)> discard_reincarnation,
  local_close_done_t done,
  detail::task_scheduler_t resume,
  spot_close_reason_t reason,
  std::shared_ptr<spot_serial_executor_t::preparation_t> operation,
  std::chrono::system_clock::time_point deadline,
  std::stop_token cleanup_cancellation,
  framework_error_kind_t member_disposal)
{
    struct initialize_reincarnation_t
    {
        static task_t<bool> run (std::shared_ptr<spot_context_state_t> self,
                                 std::shared_ptr<spot_node_builder_state_t> owner,
                                 authority_snapshot_t next,
                                 std::shared_ptr<const void> original,
                                 std::shared_ptr<spot_serial_executor_t::preparation_t> operation)
        {
            spot_node_runtime_t node (owner);
            auto creating = [&] {
                const auto command =
                  std::static_pointer_cast<const instance_spot_retained_message_t> (original);
                // The retained activation carries the v1 multipart envelope; the
                // initial message is its body and the flow fields live in its header.
                auto decoded = runtime::messaging::decode_instance_spot_application (
                  command->original_activation->application_payload,
                  command->original_activation->activation.request
                    ? runtime::messaging::message_kind_t::request
                    : runtime::messaging::message_kind_t::command,
                  message_flow_tracer_t (owner->dispatch).flow_tracing ());
                auto &decoded_header = decoded.value ().header;
                auto flow = runtime::flow_context_t::enter (
                  decoded_header.flow_id
                    ? std::make_optional (std::string (*decoded_header.flow_id))
                    : std::nullopt,
                  decoded_header.flow_origin, message_flow_tracer_t (owner->dispatch).mode (),
                  flow_origin_t::inbound, std::nullopt);
                return node.create_spot_context (
                  command->original_activation->activation.target.stable_type, self->spot_id,
                  std::move (decoded.value ().body), next.object_generation,
                  next.allocation.target.mesh_name, {}, next.authority_owner_generation,
                  self->serial_queue, nullptr, operation);
            }();
            try {
                const auto created = co_await creating;
                co_return created->state == spot_create_state_t::created;
            }
            catch (const framework_exception_t &) {
                throw;
            }
            catch (const std::exception &error) {
                // The target records activation failures marked as application errors.
                throw detail::with_cause (detail::with_error_origin (
                  framework_exception_t (framework_error_kind_t::internal_failure, error.what ()),
                  detail::error_origin_t::application));
            }
            catch (...) {
                throw detail::with_cause (detail::with_error_origin (
                  framework_exception_t (framework_error_kind_t::internal_failure,
                                         "Spot creation failed"),
                  detail::error_origin_t::application));
            }
        }
    };
    // Steps 3 and 4: OnClosing once, local cleanup, then the fenced release.
    auto finish = [self = shared_from_this (), owner, token, release = std::move (release),
                   reincarnate = std::move (reincarnate),
                   discard_reincarnation = std::move (discard_reincarnation), resume, reason,
                   operation, deadline,
                   cleanup_cancellation] (runtime::host::spot_close_done_t done) mutable {
        const bool sealed =
          owner->lane.run ([&] { return self->close_reservation == token && self->closed; }).get ();
        if (!sealed) {
            done (result_t<bool>::failure (framework_error_kind_t::internal_failure,
                                           "Spot Close lost its sealed activation"));
            return;
        }
        try {
            self->close_application_then_release_location (owner, reason, token, deadline,
                                                           cleanup_cancellation);
        }
        catch (...) {
            // Closing stays committed after local release failure.
            done (::zlink::framework::detail::result_access_t::failure<bool> (
              std::current_exception ()));
            return;
        }
        auto pending = self->serial_queue ? self->serial_queue->first_pending_message_or_close ()
                                          : task_t<std::shared_ptr<const void>> (
                                              result_t<std::shared_ptr<const void>>::success ({}));
        runtime::host::after_close_step (
          std::move (pending), resume,
          [self, owner, done, release, reincarnate, discard_reincarnation, resume,
           operation] (result_t<std::shared_ptr<const void>> probed) mutable {
              if (!probed) {
                  done (detail::propagate_failure<bool> (probed, "Spot probe failed"));
                  return;
              }
              const auto original = probed.value ();
              const auto fail_pending = [self, owner, resume, done] (const result_t<bool> &failure,
                                                                     result_t<bool> terminal) {
                  auto pending =
                    self->serial_queue
                      ? self->serial_queue->pending_messages ()
                      : task_t<std::vector<std::shared_ptr<const void>>> (
                          result_t<std::vector<std::shared_ptr<const void>>>::success ({}));
                  runtime::host::after_close_step (
                    std::move (pending), resume,
                    [self, owner, failure, done, terminal] (
                      result_t<std::vector<std::shared_ptr<const void>>> messages) mutable {
                        if (!messages) {
                            report_spot_close_diagnostic (owner, std::string (self->spot_id),
                                                          "pending_query_failed",
                                                          messages.exception ());
                            done (detail::propagate_failure<bool> (messages,
                                                                   "Spot pending query failed"));
                            return;
                        }

                        for (const auto &retained : messages.value ()) {
                            const auto command =
                              std::static_pointer_cast<const instance_spot_retained_message_t> (
                                retained);
                            if (command->completion)
                                command->completion->complete (
                                  failure ? result_t<zlink::message_t>::failure (
                                              framework_error_kind_t::internal_failure,
                                              "Spot initialization did not create an incarnation")
                                          : detail::propagate_failure<zlink::message_t> (
                                              failure,
                                              "Spot initialization did not create an incarnation"));
                        }
                        owner->lane
                          .run ([&] {
                              const auto found =
                                owner->spot_contexts_by_id.find (std::string (self->spot_id));
                              if (found != owner->spot_contexts_by_id.end ()
                                  && spot_context_access_t::state (found->second) == self)
                                  owner->spot_contexts_by_id.erase (found);
                          })
                          .get ();
                        done (terminal);
                    });
              };
              // Spot address messaging §7 step 3: drain or relocation forbids
              // Reincarnate, and its kind ends the Instance intent messages left after
              // the release. Accepted messages are never placed again.
              const auto boundary =
                owner->lane
                  .run ([&] {
                      const auto phase = owner->host_lifecycle
                                           ? std::optional{owner->host_lifecycle ().phase}
                                           : std::nullopt;
                      return phase == framework_runtime_state_t::draining
                               ? std::optional{framework_error_kind_t::shutting_down}
                             : phase == framework_runtime_state_t::relocating
                                 || phase == framework_runtime_state_t::relocated
                               ? std::optional{framework_error_kind_t::unavailable}
                               : std::optional<framework_error_kind_t>{};
                  })
                  .get ();
              if (original && !boundary && reincarnate) {
                  runtime::host::after_close_step (
                    run_close_step<authority_snapshot_t> (reincarnate, resume), resume,
                    [self, owner, done, resume, original, discard_reincarnation, fail_pending,
                     operation] (result_t<authority_snapshot_t> snapshot) {
                        if (!snapshot) {
                            const auto failure =
                              detail::propagate_failure<bool> (snapshot, "Spot Reincarnate failed");
                            fail_pending (failure, failure);
                            return;
                        }
                        const auto next = snapshot.value ();
                        runtime::host::after_close_step (
                          run_close_step<bool> (
                            [self, owner, next, original, operation] () -> task_t<bool> {
                                return initialize_reincarnation_t::run (self, owner, next, original,
                                                                        operation);
                            },
                            resume),
                          resume,
                          [done, next, discard_reincarnation, resume,
                           fail_pending] (result_t<bool> initialized) {
                              if (initialized && initialized.value ()) {
                                  done (initialized);
                                  return;
                              }
                              runtime::host::after_close_step (
                                run_close_step<bool> (
                                  [discard_reincarnation, next] {
                                      return discard_reincarnation (next);
                                  },
                                  resume),
                                resume, [done, initialized, fail_pending] (result_t<bool> deleted) {
                                    const auto failure =
                                      !deleted ? deleted
                                      : !initialized
                                        ? initialized
                                        : result_t<bool>::failure (
                                            framework_error_kind_t::internal_failure,
                                            "Spot initialization did not create an incarnation");
                                    fail_pending (failure, failure);
                                });
                          });
                    });
                  return;
              }
              runtime::host::after_close_step (
                run_close_step<bool> (release, resume), resume,
                [done, owner, self, original, boundary,
                 fail_pending] (result_t<bool> result) mutable {
                    if (original && boundary) {
                        fail_pending (
                          result_t<bool>::failure (
                            *boundary, *boundary == framework_error_kind_t::shutting_down
                                         ? "Spot Close released its authority during host drain"
                                         : "Spot Close released its authority during relocation"),
                          result);
                        return;
                    }
                    owner->lane
                      .run ([&] {
                          const auto found =
                            owner->spot_contexts_by_id.find (std::string (self->spot_id));
                          if (found != owner->spot_contexts_by_id.end ()
                              && spot_context_access_t::state (found->second) == self)
                              owner->spot_contexts_by_id.erase (found);
                      })
                      .get ();
                    done (result);
                });
          });
    };
    auto after_closing = [self = shared_from_this (), owner, reason, finish, done, resume,
                          member_disposal] (bool closing_failed) mutable {
        runtime::host::spot_close_done_t report = [done, closing_failed] (result_t<bool> result) {
            done (std::move (result), closing_failed);
        };
        if (reason != spot_close_reason_t::host_shutdown) {
            finish (std::move (report));
            return;
        }
        // Host relocation §14: keep membership through OnClosing, then use
        // the Actor owner to retire each member before releasing the Spot.
        runtime::host::after_close_step (
          run_close_step<bool> (
            [self, owner, member_disposal] () -> task_t<bool> {
                const auto node = owner;
                const auto context = self;
                const auto disposal = member_disposal;
                if (context->discarded_membership)
                    co_return co_await context->discarded_membership->retire (
                      [&] (const auto &member) {
                          return cleanup_local_actor_resources (node->native_node.lock (),
                                                                node->root_services, member.actor,
                                                                member.owner_generation);
                      });
                auto members = co_await node->lane.run_task ([node, context] {
                    std::vector<actor_ref_t> result;
                    for (const auto &[id, type] : node->actor_types_by_id) {
                        const auto key = type + ":" + id;
                        const auto membership = node->actor_spot_ids.find (key);
                        if (membership != node->actor_spot_ids.end ()
                            && membership->second == context->spot_id) {
                            result.push_back (::zlink::framework::detail::actor_ref_access_t::make (
                              context->node_rid, type, id, node->actor_generations.at (key),
                              context->mesh_name));
                        }
                    }
                    return result;
                });
                spot_node_runtime_t spots (node);
                for (const auto &member : members) {
                    const auto removed = co_await spots.discard_local_actor_async (
                      member, runtime::serial_execution_queue_t::execution_status_t::stopped,
                      disposal);
                    if (!removed)
                        co_return removed;
                }
                co_return true;
            },
            resume),
          resume, [finish, report] (result_t<bool> result) mutable {
              if (!result) {
                  report (std::move (result));
                  return;
              }
              finish (std::move (report));
          });
    };
    const auto readiness = owner->lane
                             .run ([&] {
                                 closed = reason;
                                 return take_relocation_ready_core ();
                             })
                             .get ();
    if (readiness)
        readiness->cancel ();
    cancel_timers ();
    bool closing_failed = false;
    try {
        const auto instance = spot_instance;
        auto on_closing =
          owner->lane.run ([&] { return std::exchange (lifecycle.on_closing, {}); }).get ();
        if ((on_closing && instance) || worker_scheduler) {
            runtime::host::after_close_step (
              invoke_spot_closing (std::move (on_closing), instance.get (),
                                   spot_closing_context_t{reason, deadline}, cleanup_cancellation),
              resume,
              [self = shared_from_this (), owner, instance,
               after_closing] (result_t<void> result) mutable {
                  if (!result)
                      report_spot_close_diagnostic (owner, std::string (self->spot_id),
                                                    "on_closing_failed", result.exception ());
                  after_closing (!result);
              });
            return;
        }
    }
    catch (...) {
        closing_failed = true;
        report_spot_close_diagnostic (owner, std::string (spot_id), "on_closing_failed",
                                      std::current_exception ());
    }
    after_closing (closing_failed);
}

void report_spot_close_diagnostic (const std::shared_ptr<spot_node_builder_state_t> &owner,
                                   std::string_view spot_id,
                                   std::string_view result,
                                   std::exception_ptr error) noexcept
{
    try {
        report_spot_dispatch_trace (owner, message_flow_outcome_t::completed,
                                    dispatch_error_surface_t::spot_actor,
                                    dispatch_message_kind_t::control, "spot_close", {}, spot_id, {},
                                    {}, message_flow_result_t::failed, std::nullopt, result, error);
    }
    catch (...) {
    }
}

bool spot_context_state_t::is_current_callback_thread () const
{
    return current_callback_context == this;
}

bool spot_context_state_t::try_post_serial (std::string name,
                                            std::function<void ()> work,
                                            runtime::serial_work_options_t options)
{
    if (!admit ())
        return false;
    const auto queue = serial_queue;
    if (!queue) {
        work ();
        return true;
    }
    return queue->try_post (std::move (name), std::move (work), std::move (options));
}

bool spot_context_state_t::try_post_serial_async (
  std::string name,
  runtime::serial_execution_queue_t::async_work_t work,
  runtime::serial_work_options_t options)
{
    // The caller admitted this work and holds its claim (admit).
    const auto queue = serial_queue;
    if (!queue) {
        work ([] (std::function<void ()> completion) {
            if (completion) {
                completion ();
            }
        });
        return true;
    }
    return queue->try_post_async (std::move (name), std::move (work), std::move (options));
}

void spot_context_state_t::run_serial_task_async (
  std::string name,
  std::function<task_t<void> ()> work,
  std::function<void (result_t<void>)> completion,
  std::function<void (const std::shared_ptr<runtime::serial_execution_queue_t> &,
                      runtime::serial_submission_id_t)> submission_callback,
  std::function<void ()> activation_callback,
  std::function<void (bool)> cancellation_observed,
  std::function<void ()> transfer_owner_reservation,
  std::size_t transferred_owner_byte_cost,
  std::shared_ptr<serial_turn_t> accepted_turn)
{
    transferred_owner_reservation_guard_t owner_reservation (
      std::move (transfer_owner_reservation));
    if (!completion)
        return;
    if (!work) {
        owner_reservation.settle ();
        completion (result_t<void>::success ());
        return;
    }

    if (!accepted_turn && !admit ()) {
        completion (detail::result_access_t::failure<void> (admission_error ()));
        return;
    }
    const auto queue = serial_queue;
    const auto current_turn = detail::capture_current_serial_turn ();
    const bool released_current_turn =
      queue && current_turn && current_turn->released () && current_turn->belongs_to (queue.get ());
    const bool run_inline = !queue || (!released_current_turn && owns_current_serial_turn ());
    if (run_inline) {
        owner_reservation.settle ();
        try {
            if (activation_callback)
                activation_callback ();
            callback_context_scope_t callback_scope (this);
            // The work object owns the Spot and Actor the callback references
            // until the callback terminal.
            runtime::start_owned_task_continuation<void> (
              std::make_shared<std::function<task_t<void> ()>> (std::move (work)),
              [completion, node = node] (const result_t<void> &value) {
                  try {
                      completion (value);
                  }
                  catch (...) {
                      // This callback is noexcept, and the lane that the completion uses can be
                      // closed by a forced Shutdown.
                      if (node)
                          node->runtime_failures ()->report_diagnostic (std::current_exception ());
                  }
              });
        }
        catch (const framework_exception_t &) {
            completion (detail::result_access_t::failure<void> (std::current_exception ()));
        }
        catch (const std::exception &error) {
            completion (detail::result_access_t::failure<void> (detail::with_cause (
              framework_exception_t (framework_error_kind_t::internal_failure, error.what ()))));
        }
        catch (...) {
            completion (
              detail::result_access_t::failure<void> (detail::with_cause (framework_exception_t (
                framework_error_kind_t::internal_failure, "spot lifecycle callback failed"))));
        }
        return;
    }

    struct async_state_t
    {
        std::mutex mutex;
        bool started = false;
        bool cancellation_requested = false;
        bool settled = false;
        std::function<void (result_t<void>)> completion;
    };
    auto state = std::make_shared<async_state_t> ();
    state->completion = std::move (completion);
    auto settle = [state] (result_t<void> value) mutable {
        std::function<void (result_t<void>)> callback;
        {
            std::lock_guard lock (state->mutex);
            if (state->settled)
                return;
            state->settled = true;
            if (state->cancellation_requested) {
                value = result_t<void>::failure (
                  framework_error_kind_t::shutting_down,
                  "spot serial lifecycle task was cancelled during shutdown");
            }
            callback = std::move (state->completion);
        }
        if (callback)
            callback (std::move (value));
    };
    auto request_cancel = [state, settle,
                           cancellation_observed = std::move (cancellation_observed)] () mutable {
        bool settle_queued = false;
        {
            std::lock_guard lock (state->mutex);
            if (state->settled)
                return;
            state->cancellation_requested = true;
            settle_queued = !state->started;
            if (cancellation_observed)
                cancellation_observed (state->started);
        }
        if (settle_queued) {
            settle (result_t<void>::failure (
              framework_error_kind_t::shutting_down,
              "spot serial lifecycle task was cancelled before activation"));
        }
    };
    const std::weak_ptr<spot_context_state_t> weak_owner = weak_from_this ();
    runtime::serial_execution_queue_t::async_work_t execute =
      [weak_owner, accepted_turn,
       work = std::make_shared<std::function<task_t<void> ()>> (std::move (work)), state, settle,
       activation_callback = std::move (activation_callback)] (auto complete) mutable {
          bool cancelled_before_start = false;
          {
              std::lock_guard lock (state->mutex);
              cancelled_before_start = state->settled || state->cancellation_requested;
              if (!cancelled_before_start)
                  state->started = true;
          }
          if (cancelled_before_start) {
              complete ([] {});
              return;
          }
          if (activation_callback)
              activation_callback ();
          auto owner = weak_owner.lock ();
          if (!owner) {
              complete ([settle] () mutable {
                  settle (result_t<void>::failure (
                    framework_error_kind_t::shutting_down,
                    "spot lifecycle owner was released before activation"));
              });
              return;
          }
          owner->enter_callback ();
          try {
              callback_context_scope_t callback_scope (owner.get ());
              runtime::start_owned_task_continuation<void> (
                std::move (work),
                [owner, accepted_turn, settle, complete] (const result_t<void> &value) mutable {
                    const auto final_result =
                      value
                        ? result_t<void>::success ()
                        : detail::propagate_failure<void> (value, "spot lifecycle callback failed");
                    auto finish = [owner, settle, final_result] () mutable {
                        owner->leave_callback ();
                        settle (final_result);
                        final_result.value ();
                    };
                    complete (std::move (finish));
                });
          }
          catch (const framework_exception_t &) {
              complete ([owner, settle, failure = std::current_exception ()] () mutable {
                  owner->leave_callback ();
                  settle (detail::result_access_t::failure<void> (failure));
                  std::rethrow_exception (failure);
              });
          }
          catch (const std::exception &error) {
              const auto message = std::string (error.what ());
              complete ([owner, settle, message] () mutable {
                  owner->leave_callback ();
                  settle (
                    result_t<void>::failure (framework_error_kind_t::internal_failure, message));
                  throw framework_exception_t (framework_error_kind_t::internal_failure, message);
              });
          }
          catch (...) {
              const auto error = std::current_exception ();
              complete ([owner, settle, error] () mutable {
                  owner->leave_callback ();
                  settle (result_t<void>::failure (framework_error_kind_t::internal_failure,
                                                   "spot lifecycle callback failed"));
                  std::rethrow_exception (error);
              });
          }
      };
    if (accepted_turn) {
        owner_reservation.settle ();
        if (!queue->try_post_continuation (std::move (name), std::move (execute), accepted_turn,
                                           true))
            settle (result_t<void>::failure (framework_error_kind_t::shutting_down,
                                             "Spot continuation executor is stopping"));
        return;
    }
    const auto submitted = queue->try_post_cancellable_async (
      std::move (name), std::move (execute), std::move (request_cancel),
      runtime::serial_work_options_t{.lane = runtime::serial_work_lane_t::lifecycle,
                                     .byte_cost = transferred_owner_byte_cost,
                                     .transfer_owner_reservation = owner_reservation.callback (),
                                     .holds_application_while_waiting = true});
    if (submitted)
        owner_reservation.dismiss ();
    if (submitted && submission_callback)
        submission_callback (queue, submitted.value ());
    if (!submitted) {
        owner_reservation.settle ();
        settle (result_t<void>::failure (detail::failure_kind (submitted),
                                         submitted.error () != nullptr
                                           ? submitted.error ()->what ()
                                           : "spot serial queue is closed"));
    }
}

void spot_context_state_t::continue_serial_task_async (
  std::string name,
  std::function<task_t<void> ()> work,
  std::function<void (result_t<void>)> completion,
  std::shared_ptr<serial_turn_t> accepted_turn)
{
    run_serial_task_async (std::move (name), std::move (work), std::move (completion), {}, {}, {},
                           {}, 0, std::move (accepted_turn));
}

task_t<void> spot_context_state_t::run_serial_task (std::string name,
                                                    std::function<task_t<void> ()> work)
{
    auto completion = std::make_shared<task_completion_source_t<void>> ();
    auto result = completion->task ();
    run_serial_task_async (
      std::move (name), std::move (work),
      [completion] (result_t<void> value) mutable { completion->complete (std::move (value)); });
    return result;
}

bool spot_context_state_t::run_serial_sync (std::string name, std::function<void ()> work)
{
    if (!work) {
        return true;
    }
    if (!admit ()) {
        return false;
    }
    if (is_current_callback_thread () || owns_current_serial_turn ()) {
        callback_context_scope_t callback_scope (this);
        work ();
        return true;
    }

    /* The caller waits for its own lifecycle item, not for the whole queue:
     * an earlier accepted lifecycle operation can keep its FIFO position while
     * it waits for infrastructure, and this item still runs after it. The
     * guard completes the wait when the queue runs or discards the item. */
    struct item_released_t
    {
        std::promise<void> released;
        ~item_released_t () { released.set_value (); }
    };
    auto item_guard = std::make_shared<item_released_t> ();
    auto item_released = item_guard->released.get_future ();
    std::exception_ptr error;
    bool ran = false;
    std::function<void ()> item = [&, item_guard] {
        ran = true;
        enter_callback ();
        try {
            callback_context_scope_t callback_scope (this);
            work ();
        }
        catch (...) {
            error = std::current_exception ();
        }
        leave_callback ();
    };
    const auto queue = serial_queue;
    bool posted = true;
    if (queue)
        posted =
          queue->try_post (std::move (name), std::move (item),
                           runtime::serial_work_options_t{runtime::serial_work_lane_t::lifecycle});
    else
        item ();
    item = {};
    item_guard.reset ();
    item_released.wait ();
    if (!posted) {
        return false;
    }
    if (error) {
        std::rethrow_exception (error);
    }
    return ran;
}

bool spot_context_state_t::owns_current_serial_turn () const
{
    const auto turn = detail::capture_current_serial_turn ();
    const auto queue = serial_queue;
    return turn && queue && turn->belongs_to (queue.get ());
}

void spot_context_state_t::defer_relocation_ready ()
{
    if (execution_mode != user_spot_execution_mode_t::spot_wide
        || relocation_coordination_mode != spot_relocation_coordination_mode_t::application_signaled
        || is_entry_spot () || is_instance_spot () || !owns_current_serial_turn ()) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "relocation readiness can be deferred only from an "
                                     "application-signaled SpotWide User Spot turn");
    }
    if (state_sync (
          [this] { return relocation_ready.phase != relocation_ready_phase_t::unregistered; })) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "relocation readiness is already deferred");
    }
    // Collect membership when this lifecycle item reaches its FIFO position:
    // earlier Join callbacks have settled and later ones remain behind it.
    auto reserved =
      serial_queue->reserve_barrier_next ("relocation-ready", true, [self = shared_from_this ()] {
          using queues_t = std::vector<std::shared_ptr<runtime::serial_execution_queue_t>>;
          const auto owner = self->state_lane_owner ();
          if (!owner) {
              // Without its state owner the Spot has no member and no relocation.
              self->end_relocation_ready ();
              return task_t<queues_t> (result_t<queues_t>::success ({}));
          }
          return owner->lane.run_task ([self, owner] {
              queues_t queues;
              const auto coordinator = self->ensure_spot_serial_executor ();
              if (!coordinator)
                  return queues;
              for (const auto &[key, membership] : owner->actor_spot_ids) {
                  if (membership == self->spot_id)
                      queues.push_back (coordinator->actor_executor (key)->queue ());
              }
              return queues;
          });
      });
    if (!reserved) {
        throw framework_exception_t (detail::failure_kind (reserved),
                                     "relocation readiness barrier queue is closed");
    }
    const auto registering_turn = detail::capture_current_serial_turn ();
    // One lane turn decides the registration: an active boundary keeps the barrier for the
    // capture, a closed boundary takes the completion at once and never reads as ready.
    const auto completion_barrier =
      state_sync ([this, barrier = reserved.value (), registering_turn] {
          if (closed)
              return std::pair{false, barrier};
          relocation_ready.turn = registering_turn;
          if (relocation_boundary_active) {
              relocation_ready.phase = relocation_ready_phase_t::source_registered;
              relocation_ready.barrier = barrier;
              return std::pair{false, std::shared_ptr<deferred_barrier_t>{}};
          }
          relocation_ready.phase = relocation_ready_phase_t::completing;
          return std::pair{true, barrier};
      });
    if (completion_barrier.first) {
        run_relocation_ready_completion (completion_barrier.second,
                                         spot_relocation_ready_outcome_t::continued);
    } else if (completion_barrier.second) {
        completion_barrier.second->cancel ();
    }
}

void spot_context_state_t::ensure_relocation_turn_open () const
{
    const auto current_turn = detail::capture_current_serial_turn ();
    if (!owns_current_serial_turn () || !current_turn || current_turn->is_after_active_phase ())
        return;
    const auto deferring_turn = state_sync ([this] { return relocation_ready.turn.lock (); });
    if (deferring_turn == current_turn) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "Framework operations are not allowed after relocation "
                                     "readiness is deferred in the current Spot turn");
    }
}

void spot_context_state_t::complete_relocation_ready (spot_relocation_ready_outcome_t outcome)
{
    // The one lane turn that leaves source_registered or target_pending owns the completion;
    // a repeated call finds completing or unregistered and does nothing.
    const auto owned = state_sync ([this] {
        auto barrier = std::shared_ptr<deferred_barrier_t>{};
        if (relocation_ready.phase != relocation_ready_phase_t::source_registered
            && relocation_ready.phase != relocation_ready_phase_t::target_pending)
            return std::pair{false, std::move (barrier)};
        barrier = std::exchange (relocation_ready.barrier, {});
        relocation_ready.phase = relocation_ready_phase_t::completing;
        return std::pair{true, std::move (barrier)};
    });
    if (owned.first)
        run_relocation_ready_completion (owned.second, outcome);
}

std::shared_ptr<deferred_barrier_t> spot_context_state_t::take_relocation_ready_core ()
{
    relocation_boundary_active = false;
    // A target_pending phase holds no barrier, and its commit still owes the Relocated callback.
    if (relocation_ready.phase != relocation_ready_phase_t::source_registered)
        return {};
    return std::exchange (relocation_ready, {}).barrier;
}

void spot_context_state_t::end_relocation_ready ()
{
    if (const auto barrier = state_sync ([this] { return take_relocation_ready_core (); }))
        barrier->cancel ();
}

void spot_context_state_t::run_relocation_ready_completion (
  std::shared_ptr<deferred_barrier_t> barrier, spot_relocation_ready_outcome_t outcome)
{
    const auto complete = [self = shared_from_this (), outcome] {
        std::shared_ptr<void> instance;
        std::function<void (void *, const spot_relocation_ready_completion_t &)> callback;
        std::tie (instance, callback) = self->state_sync ([self] {
            self->relocation_ready = {};
            return std::make_pair (self->spot_instance,
                                   self->lifecycle.on_relocation_ready_completed);
        });
        if (instance && callback)
            callback (instance.get (), spot_relocation_ready_completion_t{outcome});
    };
    if (barrier) {
        const auto activated = barrier->activate_async (
          [complete] (deferred_barrier_t::async_completion_t release) mutable {
              try {
                  complete ();
                  release (result_t<void>::success ());
              }
              catch (const framework_exception_t &) {
                  release (detail::result_access_t::failure<void> (std::current_exception ()));
              }
              catch (const std::exception &error) {
                  release (detail::result_access_t::failure<void> (
                    detail::with_cause (framework_exception_t (
                      framework_error_kind_t::internal_failure, error.what ()))));
              }
              catch (...) {
                  release (detail::result_access_t::failure<void> (detail::with_cause (
                    framework_exception_t (framework_error_kind_t::internal_failure,
                                           "relocation readiness completion callback failed"))));
              }
          });
        if (!activated) {
            throw framework_exception_t (detail::failure_kind (activated),
                                         "relocation readiness barrier is already terminal");
        }
        return;
    }
    (void) run_serial_sync ("relocation-ready-completed", complete);
}

void spot_context_state_t::drain_serial ()
{
    if (const auto queue = serial_queue) {
        queue->drain ();
    }
}

task_t<std::shared_ptr<runtime::serial_execution_queue_t>>
spot_node_runtime_t::spot_execution_queue (std::string spot_key) const
{
    return _state->lane.run_task ([state = _state, key = std::move (spot_key)] {
        const auto found = state->spot_contexts_by_id.find (key);
        const auto context = found == state->spot_contexts_by_id.end ()
                               ? nullptr
                               : spot_context_access_t::state (found->second);
        return context ? context->serial_queue
                       : std::shared_ptr<runtime::serial_execution_queue_t>{};
    });
}

task_t<std::shared_ptr<runtime::serial_application_target_t>>
spot_node_runtime_t::prepare_spot_dispatch (
  std::string key, std::optional<runtime::protocol::spot_route_fence_t> route) const
{
    auto state = _state;
    co_return co_await state->lane.run_task ([state, key = std::move (key),
                                              route = std::move (route)] {
        const auto found = state->spot_contexts_by_id.find (key);
        const auto context = found == state->spot_contexts_by_id.end ()
                               ? nullptr
                               : spot_context_access_t::state (found->second);
        if (!context)
            throw detail::make_framework_origin_exception (
              framework_error_kind_t::unavailable, "Spot route owner is no longer registered");
        if (route) {
            const auto lifecycle = context->node ? context->node->location_lifecycle : nullptr;
            const auto lease = lifecycle ? lifecycle->execution_runtime ().current_owner_token ()
                                         : std::optional<location_owner_token_t>{};
            // §5.1: a host that is closed for the moment takes no new operation.
            if (lifecycle && !lease)
                throw detail::make_framework_origin_exception (
                  framework_error_kind_t::shutting_down, "Location admission is closed");
            if (!context->accepts_route_fence (*route, lease))
                throw detail::make_framework_origin_exception (framework_error_kind_t::unavailable,
                                                               "Spot route fence is stale");
        }
        (void) context->ensure_spot_serial_executor ();
        auto target = std::make_shared<runtime::serial_application_target_t> ();
        if (!context->admit (true))
            throw context->admission_error ();
        target->queue = context->serial_queue;
        target->context = context;
        target->instance = context->spot_instance;
        target->terminal = [state, context] {
            if (state->lane.is_on_lane ()) {
                context->leave_callback ();
            } else if (!state->lane.try_post ([context] { context->leave_callback (); })) {
                state->runtime_failures ()->report (std::make_exception_ptr (
                  std::runtime_error ("Spot admission owner lane is closed")));
            }
        };
        return target;
    });
}

} // namespace detail

} // namespace zlink::framework
