/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/host/app_internal.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/host/app_actor_gateway_bind.hpp"
#include "runtime/host/bound_session_send_stage_trace.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/utils/weak_runtime_owner.hpp"
#include <algorithm>
#include <cstdint>
#include <exception>
#include <type_traits>
#include <typeindex>
#include <variant>

namespace zlink::framework::detail
{

std::vector<zlink::message_t> encode_bound_session_frame (const stream_runtime_t &runtime,
                                                          const stream_header_t &header,
                                                          const zlink::message_t &payload)
{
    auto encoded_frame = runtime.encode_frame (header, payload);
    if (!encoded_frame)
        throw framework_exception_t (encoded_frame.error_kind (),
                                     encoded_frame.error () ? encoded_frame.error ()->what ()
                                                            : "bound Session frame encode failed");
    return {zlink::message_t::from (std::move (encoded_frame.value ()))};
}

zlink::framework::task_t<zlink::framework::runtime::host::bound_session_bind_operation_result_t>
apply_bound_session_bind_async (
  std::weak_ptr<zlink::framework::detail::actor_gateway_state_t> weak_actor_gateway_runtime,
  std::weak_ptr<zlink::framework::detail::mesh_node_runtime_t> weak_application_mesh,
  std::shared_ptr<zlink::framework::detail::spot_node_builder_state_t> spot_state,
  zlink::framework::detail::stream_runtime_t stream_runtime,
  zlink::framework::actor_ref_t actor,
  zlink::framework::runtime::protocol::bound_session_bind_t bind,
  zlink::routing_id_t session_owner,
  std::uint64_t session_owner_generation,
  zlink::framework::location_owner_token_t session_owner_token,
  std::function<bool (std::uint32_t,
                      std::uint32_t,
                      std::optional<zlink::framework::runtime::protocol::stream_bind_reply_tail_t>)>
    submit_terminal_reply,
  zlink::framework::detail::delay_owner_t &delays,
  std::chrono::milliseconds callback_timeout)
{
    using namespace zlink::framework;
    using namespace zlink::framework::detail;
    using bind_result_t = runtime::host::bound_session_bind_operation_result_t;
    actor_gateway_runtime_t actor_gateway_runtime (lock_runtime_owner (weak_actor_gateway_runtime));
    const auto session_rid = zlink::routing_id_t::from (bind.session_routing_id);
    if (actor_gateway_runtime.trace_bound_session_send_stage_enabled ()) {
        actor_gateway_runtime.trace_bound_session_send_stage (
          bind.actor.actor_id, "bound_session_bind_receive",
          [&] {
              return "new_session_rid=" + session_rid.to_hex ()
                     + " new_binding_generation=" + std::to_string (bind.binding.generation);
          },
          &session_rid);
    }
    if (bind.binding.state == runtime::protocol::bound_session_binding_state_t::tombstone) {
        const auto retired = actor_gateway_runtime.retire_bound_session_route (
          actor, session_owner, session_rid, bind.binding.generation);
        co_return bind_result_t{retired ? runtime::stateful::stateful_error_t::none
                                        : runtime::stateful::stateful_error_t::conflict,
                                std::nullopt};
    }

    auto sink = [weak_application_mesh, weak_actor_gateway_runtime, stream_runtime, actor,
                 session_owner, session_rid, binding_generation = bind.binding.generation,
                 authority_owner_generation = bind.actor.authority_owner_generation,
                 owner_lease_generation = bind.actor.owner_lease_generation] (
                  std::string packet_name, stream_codec_t codec,
                  const zlink::message_t &payload) mutable -> task_t<void> {
        const auto application_mesh = lock_runtime_owner (weak_application_mesh);
        actor_gateway_runtime_t actor_gateway_runtime (
          lock_runtime_owner (weak_actor_gateway_runtime));
        const stream_header_t header (stream_message_kind_t::send, codec,
                                      stream_header_flags_t::none, std::nullopt,
                                      std::move (packet_name));
        const actor_bound_session_route_t staged_route{session_owner,
                                                       session_rid,
                                                       actor.object_generation (),
                                                       0,
                                                       authority_owner_generation,
                                                       owner_lease_generation,
                                                       binding_generation,
                                                       0,
                                                       0};
        const auto current_route =
          actor_gateway_runtime.resolve_bound_session_push_route (actor, staged_route);
        if (!current_route || !current_route->session_rid)
            throw framework_exception_t (framework_error_kind_t::not_configured,
                                         "Framework Actor bound Session route is unavailable");
        bound_session_send_stage_trace_context_t trace_context{
          &actor_gateway_runtime, actor.actor_id ().value (), &*current_route->session_rid};
        auto stage_trace = make_bound_session_send_stage_trace (trace_context);
        const auto submitted = co_await application_mesh->native_node ().send_bound_session (
          actor, current_route->node_rid, current_route->binding_generation,
          current_route->authority_owner_generation, current_route->owner_lease_generation,
          encode_bound_session_frame (stream_runtime, header, payload), std::move (stage_trace));
        const auto result =
          one_way_native_submit_result (submitted, "Framework Actor bound Session send");
        if (!result)
            throw result.error ()
              ? *result.error ()
              : framework_exception_t (framework_error_kind_t::internal_failure,
                                       "Framework Actor bound Session send failed");
        co_return;
    };

    actor_bound_session_route_t incoming_route{
      session_owner,
      session_rid,
      bind.actor.object_generation,
      session_owner_generation,
      bind.actor.authority_owner_generation,
      bind.actor.owner_lease_generation,
      bind.binding.generation,
      0,
      0,
      false,
      session_owner_token.owner_id,
      static_cast<std::uint64_t> (session_owner_token.lease_generation)};
    auto replace_binding =
      [actor_gateway_runtime, actor, bind, incoming_route, sink = std::move (sink),
       submit_terminal_reply] () mutable -> ::zlink::framework::result_t<bind_result_t> {
        const auto transition = actor_gateway_runtime.replace_session_route (
          actor, std::move (sink), incoming_route, stream_codec_t::message_pack,
          [submit_terminal_reply] (const actor_bound_session_route_t &accepted) {
              return submit_terminal_reply (
                static_cast<std::uint32_t> (runtime::protocol::pb::REQUEST_TERMINAL_RESULT_OK),
                static_cast<std::uint32_t> (
                  runtime::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED),
                runtime::protocol::stream_bind_reply_tail_t{accepted.binding_generation,
                                                            accepted.authority_owner_generation});
          });
        if (!transition)
            return ::zlink::framework::result_t<bind_result_t>::failure (
              transition.error_kind (), transition.error ()
                                          ? transition.error ()->what ()
                                          : "Actor bound Session route replacement failed");

        std::optional<runtime::protocol::bound_session_replaced_t> replacement;
        const auto &change = transition.value ();
        if (actor_gateway_runtime.trace_bound_session_send_stage_enabled ()) {
            actor_gateway_runtime.trace_bound_session_send_stage (
              std::string (actor.actor_id ().value ()), "actor_owner_route_publish",
              [&] {
                  return "session_rid=" + incoming_route.session_rid->to_hex ()
                         + " binding_generation="
                         + std::to_string (incoming_route.binding_generation)
                         + " replaced=" + (change.changed ? "true" : "false");
              },
              &*incoming_route.session_rid);
        }
        if (change.changed && change.previous && change.previous->session_rid
            && change.previous->node_generation != 0 && change.previous->binding_generation != 0
            && !change.previous->session_owner_id.empty ()
            && change.previous->session_owner_lease_generation != 0) {
            replacement = runtime::protocol::bound_session_replaced_t{
              bind.actor,
              runtime::protocol::retired_bound_session_route_fence_t{
                change.previous->node_rid.to_bytes (), change.previous->node_generation,
                change.previous->session_owner_id, change.previous->session_owner_lease_generation,
                change.previous->session_rid->to_bytes (), change.previous->binding_generation}};
        }
        return ::zlink::framework::result_t<bind_result_t>::success (
          bind_result_t{runtime::stateful::stateful_error_t::none, std::move (replacement)});
    };
    auto is_duplicate = [incoming_route = std::move (incoming_route)] (
                          const std::optional<actor_bound_session_route_t> &current) {
        return current && current->session_rid && current->node_generation != 0
               && current->binding_generation != 0
               && !current->is_same_physical_session (incoming_route);
    };
    const auto callbacks = co_await spot_state->lane.run_task ([spot_state, actor] {
        auto actor_type = std::string (actor_ref_access_t::actor_type (actor));
        if (actor_type.empty ()) {
            const auto type =
              spot_state->actor_types_by_id.find (std::string (actor.actor_id ().value ()));
            if (type == spot_state->actor_types_by_id.end ())
                return std::pair{false, false};
            actor_type = type->second;
        }
        const auto factory = spot_state->actor_factories.find (actor_type);
        const auto instance = spot_state->actor_instances.find (
          actor_type + ":" + std::string (actor.actor_id ().value ()));
        if (factory == spot_state->actor_factories.end () || !factory->second.as_actor
            || instance == spot_state->actor_instances.end () || !instance->second)
            return std::pair{false, false};
        const auto *actor_instance = factory->second.as_actor (instance->second.get ());
        // A factory may return a subtype with overrides absent from its registered type.
        const bool exact_type =
          actor_instance
          && std::type_index (typeid (*actor_instance)) == factory->second.actor_type;
        return std::pair{exact_type && factory->second.duplicate_bind_is_default,
                         exact_type && factory->second.session_bound_is_default};
    });
    const bool has_duplicate_callback = !callbacks.first;
    const bool has_session_bound_callback = !callbacks.second;
    bool requires_actor_turn = has_session_bound_callback;
    if (!requires_actor_turn && has_duplicate_callback) {
        const auto current = co_await actor_gateway_runtime.bound_session_route_async (actor);
        requires_actor_turn = is_duplicate (current);
    }
    if (!requires_actor_turn)
        co_return replace_binding ();
    const auto failures = spot_state->runtime_failures ();
    const auto shutdown = spot_state->worker_cancellation.get_token ();
    struct callback_race_t
    {
        std::stop_source cancellation;
        bool try_finish (std::uint8_t terminal)
        {
            std::uint8_t pending = 0;
            return decision.compare_exchange_strong (pending, terminal);
        }

      private:
        std::atomic<std::uint8_t> decision{0};
    };
    auto race = std::make_shared<callback_race_t> ();
    auto completion = std::make_shared<task_completion_source_t<bind_result_t>> ();
    auto start_callback_timeout = [&delays, callback_timeout, completion, failures] (
                                    const std::shared_ptr<callback_race_t> &race, bool committed) {
        auto timeout = delay (delays, callback_timeout, race->cancellation.get_token ());
        observe_task_completion (
          timeout, [race, completion, failures, committed] (const result_t<void> &elapsed) {
              if (!race->try_finish (2))
                  return;
              if (committed) {
                  if (elapsed)
                      failures->report (std::make_exception_ptr (
                        framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                               "Actor session-bound callback timed out")));
                  race->cancellation.request_stop ();
                  return;
              }
              race->cancellation.request_stop ();
              if (!elapsed) {
                  completion->complete (::zlink::framework::result_t<bind_result_t>::failure (
                    elapsed.error_kind (),
                    elapsed.error () ? elapsed.error ()->what () : "Actor callback timer failed"));
                  return;
              }
              completion->complete (::zlink::framework::result_t<bind_result_t>::success (
                bind_result_t{runtime::stateful::stateful_error_t::unavailable, std::nullopt,
                              static_cast<std::uint32_t> (
                                runtime::protocol::pb::REQUEST_TERMINAL_RESULT_TIMED_OUT),
                              static_cast<std::uint32_t> (
                                runtime::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED),
                              std::nullopt}));
          });
    };
    auto spot_runtime = spot_node_runtime_t (spot_state);
    struct accept_session_binding_t
    {
        static task_t<::zlink::framework::result_t<bool>>
        run (actor_session_binding_identity_t incoming_identity,
             std::decay_t<decltype (replace_binding)> replace_binding,
             std::decay_t<decltype (race)> race,
             std::decay_t<decltype (completion)> completion,
             std::decay_t<decltype (start_callback_timeout)> start_callback_timeout,
             actor_t *actor_instance,
             std::stop_token cancellation,
             bool has_duplicate_callback,
             bool has_session_bound_callback,
             std::shared_ptr<runtime::runtime_failure_collector_t> failures,
             std::stop_token shutdown,
             std::shared_ptr<spot_node_builder_state_t> owner,
             actor_gateway_runtime_t gateway,
             actor_ref_t actor,
             std::decay_t<decltype (is_duplicate)> is_duplicate)
        {
            std::optional<actor_bound_session_route_t> current;
            if (has_duplicate_callback)
                current = co_await gateway.bound_session_route_async (actor);
            if (is_duplicate (current)) {
                const actor_session_binding_identity_t current_identity{
                  node_rid_t::from_string (current->node_rid.to_string ()),
                  current->node_generation, current->binding_generation};
                start_callback_timeout (race, false);
                const auto rejection = co_await actor_instance->on_duplicate_bind (
                  current_identity, incoming_identity, cancellation);
                if (!race->try_finish (1))
                    co_return ::zlink::framework::result_t<bool>::success (false);
                if (rejection && !rejection->empty ()) {
                    completion->complete (
                      ::zlink::framework::result_t<bind_result_t>::success (bind_result_t{
                        runtime::stateful::stateful_error_t::conflict, std::nullopt,
                        static_cast<std::uint32_t> (
                          runtime::protocol::pb::REQUEST_TERMINAL_RESULT_REJECTED),
                        static_cast<std::uint32_t> (
                          runtime::protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED),
                        runtime::protocol::stream_bind_reply_tail_t{0, 0, *rejection}}));
                    co_return ::zlink::framework::result_t<bool>::success (false);
                }
                if (cancellation.stop_requested ())
                    co_return ::zlink::framework::result_t<bool>::success (false);

                race->cancellation.request_stop ();
            }
            auto transition = replace_binding ();
            if (!transition)
                co_return ::zlink::framework::result_t<bool>::failure (
                  transition.error_kind (), transition.error ()
                                              ? transition.error ()->what ()
                                              : "Actor bound Session route replacement failed");
            completion->complete (std::move (transition));
            if (has_session_bound_callback) {
                auto notification = std::make_shared<callback_race_t> ();
                std::stop_callback stop (shutdown, [notification] {
                    (void) notification->try_finish (2);
                    notification->cancellation.request_stop ();
                });
                start_callback_timeout (notification, true);
                auto outcome = result_t<void>::success ();
                bool cancelled = false;
                try {
                    co_await actor_instance->on_session_bound (
                      incoming_identity, notification->cancellation.get_token ());
                }
                catch (const std::exception &error) {
                    cancelled = detail::is_cancellation_exception (error);
                    outcome = detail::current_exception_result<void> ();
                }
                catch (...) {
                    outcome = detail::current_exception_result<void> ();
                }
                const bool terminal = notification->try_finish (1);
                notification->cancellation.request_stop ();
                if (terminal && !outcome) {
                    bool actor_ending = false;
                    if (cancelled)
                        actor_ending = co_await owner->lane.run_task ([owner, actor_instance] {
                            const auto &ref = actor_instance->context ().actor_ref ();
                            const auto key = std::string (actor_ref_access_t::actor_type (ref))
                                             + ":" + std::string (ref.actor_id ().value ());
                            return owner->destroying_actors.contains (key)
                                   || !owner->actor_instances.contains (key);
                        });
                    if (!cancelled || (!shutdown.stop_requested () && !actor_ending))
                        failures->report (outcome.exception ());
                }
            }
            co_return ::zlink::framework::result_t<bool>::success (true);
        }
    };
    auto turn = spot_runtime.run_actor_turn (
      actor,
      [replace_binding = std::move (replace_binding),
       incoming_identity =
         actor_session_binding_identity_t{node_rid_t::from_string (session_owner.to_string ()),
                                          session_owner_generation, bind.binding.generation},
       race, completion, start_callback_timeout, has_duplicate_callback, has_session_bound_callback,
       failures, shutdown, spot_state, actor_gateway_runtime, actor,
       is_duplicate = std::move (is_duplicate)] (
        actor_t &actor_instance,
        std::stop_token cancellation) mutable -> task_t<::zlink::framework::result_t<bool>> {
          // run_actor_turn owns the Actor instance until this task completes.
          return accept_session_binding_t::run (
            incoming_identity, std::move (replace_binding), race, completion,
            start_callback_timeout, &actor_instance, cancellation, has_duplicate_callback,
            has_session_bound_callback, failures, shutdown, spot_state, actor_gateway_runtime,
            actor, std::move (is_duplicate));
      },
      race->cancellation.get_token ());
    observe_task_completion (
      turn, [race, completion] (
              const ::zlink::framework::result_t<::zlink::framework::result_t<bool>> &finished) {
          (void) race->try_finish (1);
          race->cancellation.request_stop ();
          if (!finished) {
              completion->complete (::zlink::framework::result_t<bind_result_t>::failure (
                finished.error_kind (), finished.error () ? finished.error ()->what ()
                                                          : "Actor duplicate-bind turn failed"));
              return;
          }
          const auto &turn_result = finished.value ();
          if (!turn_result) {
              completion->complete (::zlink::framework::result_t<bind_result_t>::failure (
                turn_result.error_kind (), turn_result.error ()
                                             ? turn_result.error ()->what ()
                                             : "Actor duplicate-bind turn failed"));
              return;
          }
      });
    co_return co_await completion->task ();
}

} // namespace zlink::framework::detail
