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

zlink::framework::result_t<void> one_way_native_submit_result (zlink::submit_result_t result,
                                                               std::string_view operation)
{
    using namespace zlink::framework;
    switch (result) {
        case zlink::submit_result_t::ok:
            return result_t<void>::success ();
        case zlink::submit_result_t::backpressured:
            // Backpressure is never a public terminal: it completes at the send
            // deadline as DeadlineExceeded (spec 05-async-execution-policy;
            // 32-framework-error-model:70), represented as a timeout boundary
            // like a request timeout — matching submit_result_mapper.
            return detail::boundary_failure<void> (detail::boundary_error_t::timed_out,
                                                   std::string (operation) + " is backpressured");
        case zlink::submit_result_t::not_found:
            return result_t<void>::failure (framework_error_kind_t::not_found,
                                            std::string (operation) + " target was not found");
        case zlink::submit_result_t::not_admitted:
            return result_t<void>::failure (framework_error_kind_t::rejected,
                                            std::string (operation) + " admission was rejected");
        case zlink::submit_result_t::not_connected:
            return result_t<void>::failure (framework_error_kind_t::unavailable,
                                            std::string (operation) + " route is not connected");
        case zlink::submit_result_t::terminated:
            return detail::boundary_failure<void> (detail::boundary_error_t::shutdown,
                                                   std::string (operation) + " runtime is stopped");
        case zlink::submit_result_t::invalid_argument:
        case zlink::submit_result_t::invalid_handle:
        case zlink::submit_result_t::invalid_state:
        case zlink::submit_result_t::thread_violation:
            return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                            std::string (operation) + " rejected an invalid call");
        case zlink::submit_result_t::not_supported:
        case zlink::submit_result_t::out_of_memory:
        case zlink::submit_result_t::seq_exhausted:
        case zlink::submit_result_t::internal_error:
            return result_t<void>::failure (
              runtime::messaging::map_submit_result_error_kind (result),
              std::string (operation) + " was not submitted");
        default:
            return result_t<void>::failure (framework_error_kind_t::internal_failure,
                                            std::string (operation) + " was not submitted");
    }
}

namespace
{


class session_ingress_completion_t final
{
  public:
    session_ingress_completion_t () = default;
    ~session_ingress_completion_t () noexcept
    {
        if (_registry && _dispatch)
            (void) _registry->complete_inbound (*_dispatch);
    }

    session_ingress_completion_t (const session_ingress_completion_t &) = delete;
    session_ingress_completion_t &operator= (const session_ingress_completion_t &) = delete;

    void arm (runtime::stateful::stream_session_registry_t &registry,
              runtime::stateful::stream_dispatch_t dispatch)
    {
        _registry = &registry;
        _dispatch = std::move (dispatch);
    }

    runtime::stateful::stateful_error_t complete () noexcept
    {
        if (!_registry || !_dispatch)
            return runtime::stateful::stateful_error_t::none;
        auto dispatch = std::exchange (_dispatch, std::nullopt);
        return _registry->complete_inbound (*dispatch);
    }

  private:
    runtime::stateful::stream_session_registry_t *_registry = nullptr;
    std::optional<runtime::stateful::stream_dispatch_t> _dispatch;
};

zlink::framework::task_t<zlink::framework::result_t<void>> send_bound_session_from_app_task (
  std::shared_ptr<zlink::framework::detail::mesh_node_runtime_t> application_mesh,
  zlink::framework::detail::actor_gateway_runtime_t actor_gateway_runtime,
  zlink::framework::detail::stream_runtime_t stream_runtime,
  zlink::framework::actor_ref_t actor,
  std::uint64_t expected_binding_generation,
  zlink::framework::detail::stream_header_t header,
  zlink::message_t payload)
{
    using namespace zlink::framework;
    try {
        const auto route = co_await actor_gateway_runtime.bound_session_route_async (actor);
        if (!route || !route->session_rid || route->binding_generation == 0
            || (expected_binding_generation != 0
                && expected_binding_generation != route->binding_generation)) {
            co_return result_t<void>::failure (framework_error_kind_t::not_configured,
                                               "Actor bound Session route is not ready");
        }
        const auto local = application_mesh->native_node ().status ();
        if (actor_gateway_runtime.trace_bound_session_send_stage_enabled ()) {
            actor_gateway_runtime.trace_bound_session_send_stage (
              actor.actor_id ().value (), "actor_owner_push_target",
              [&] {
                  return "session_rid=" + route->session_rid->to_hex ()
                         + " binding_generation=" + std::to_string (route->binding_generation);
              },
              &*route->session_rid);
        }
        const auto local_actor = detail::actor_ref_access_t::make (
          node_rid_t::from_string (local.routing_id ().to_string ()),
          std::string (detail::actor_ref_access_t::actor_type (actor)),
          std::string (actor.actor_id ().value ()), actor.object_generation ());
        /* The deferred raw-send completion can outlive this frame, so the
         * trace factory must own every value it needs. */
        detail::bound_session_send_stage_trace_context_t stage_trace_context{
          &actor_gateway_runtime, local_actor.actor_id ().value (), &*route->session_rid};
        auto stage_trace = detail::make_bound_session_send_stage_trace (stage_trace_context);
        const auto submitted = co_await application_mesh->native_node ().send_bound_session (
          local_actor, route->node_rid, route->binding_generation,
          route->authority_owner_generation, route->owner_lease_generation,
          detail::encode_bound_session_frame (stream_runtime, header, payload),
          std::move (stage_trace));
        co_return one_way_native_submit_result (submitted, "Framework Actor bound Session send");
    }
    catch (const framework_exception_t &error) {
        co_return detail::result_access_t::failure<void> (error);
    }
    catch (const std::exception &error) {
        co_return result_t<void>::failure (framework_error_kind_t::internal_failure, error.what ());
    }
}

} // namespace

void configure_app_actor_gateway (
  app_state_t *_state,
  zlink_framework_options_t &options,
  actor_gateway_runtime_t &actor_gateway_runtime,
  runtime::mesh_node_host_service_t *mesh_node_service,
  const std::shared_ptr<mesh_node_runtime_t> &application_mesh,
  std::vector<std::weak_ptr<mesh_node_runtime_t>> &weak_mesh_nodes,
  const stream_runtime_t &stream_runtime,
  const std::chrono::seconds request_timeout,
  const std::vector<std::shared_ptr<mesh_node_builder_state_t>>::iterator
    &application_mesh_registration)
{
    actor_gateway_runtime.on_join_entry_spot (
      [weak_application_mesh = std::weak_ptr (application_mesh),
       weak_actor_gateway_runtime = actor_gateway_runtime.weak_state (), mesh_node_service] (
        actor_ref_t actor, zlink::message_t request,
        std::chrono::milliseconds timeout, bool completion_requested)
        -> task_t<detail::actor_join_reply_t> {
          const auto application_mesh = detail::lock_runtime_owner (weak_application_mesh);
          const auto gateway = detail::actor_gateway_runtime_t (
            detail::lock_runtime_owner (weak_actor_gateway_runtime));
          const auto deadline = std::chrono::steady_clock::now () + timeout;
          const auto target = co_await runtime::await_result (
            mesh_node_service->select_actor_entry_spot (actor, deadline));
          if (!target)
              co_return detail::propagate_failure<detail::actor_join_reply_t> (
                target, "Entry Spot target selection failed");
          const auto bound_session = co_await gateway.bound_session_route_async (actor);
          const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
            deadline - std::chrono::steady_clock::now ());
          if (remaining <= std::chrono::milliseconds::zero ())
              co_return result_t<detail::actor_join_reply_t>::failure (
                framework_error_kind_t::deadline_exceeded,
                "Entry Spot join deadline elapsed during selection");
          co_return co_await application_mesh->join_application_actor_to_entry_spot (
            actor, target.value (), request, remaining, completion_requested,
            bound_session ? std::make_optional (bound_session->node_rid) : std::nullopt,
            bound_session ? bound_session->session_rid : std::nullopt);
      });
    actor_gateway_runtime.on_join_spot (
      [weak_application_mesh = std::weak_ptr (application_mesh),
       weak_actor_gateway_runtime = actor_gateway_runtime.weak_state (),
       spot_locations =
         [&] {
             auto provider = _state->services.build_provider ();
             return detail::service_scope_access_t::get_required_shared<
               runtime::spot_address_resolver_t> (provider);
         }()] (const actor_ref_t &actor, spot_id_t target_spot, const zlink::message_t &request,
               std::string packet_name, std::string content_type,
               std::chrono::milliseconds timeout) -> task_t<detail::actor_join_reply_t> {
          const auto resolver = spot_locations;
          const auto mesh = detail::lock_runtime_owner (weak_application_mesh);
          const auto gateway = detail::actor_gateway_runtime_t (
            detail::lock_runtime_owner (weak_actor_gateway_runtime));
          const auto bound_session = co_await gateway.bound_session_route_async (actor);
          co_return co_await mesh->join_application_actor_to_spot (
            actor, std::move (target_spot), resolver, request, timeout,
            bound_session ? std::make_optional (bound_session->node_rid) : std::nullopt,
            bound_session ? bound_session->session_rid : std::nullopt, std::move (packet_name),
            std::move (content_type));
      });
    actor_gateway_runtime.on_join_barrier (
      [weak_application_mesh = std::weak_ptr (application_mesh)] (const actor_ref_t &actor) {
          const auto application_mesh = detail::lock_runtime_owner (weak_application_mesh);
          return application_mesh->reserve_application_actor_join_barrier (actor);
      });
    actor_gateway_runtime.on_bound_session ([] (const actor_ref_t &) {
        // The STREAM native binder owns the exact physical Session RID
        // and binding generation, so it performs the remote bind.
        return result_t<void>::success ();
    });
    actor_gateway_runtime.on_bound_session_close (
      [weak_application_mesh = std::weak_ptr (application_mesh)] (
        actor_ref_t actor, detail::actor_bound_session_route_t route,
        detail::actor_gateway_state_t::bound_session_close_submit_t submit) -> task_t<void> {
          const auto application_mesh = detail::lock_runtime_owner (weak_application_mesh);
          // Session-Actor binding §4: command 54 carries the stored identity unchanged.
          if (route.session_owner_id.empty () || route.session_owner_lease_generation == 0)
              throw framework_exception_t (framework_error_kind_t::unavailable,
                                           "Bound Session route has no Session owner identity");
          co_return co_await application_mesh->native_node ()
            .transport ()
            .request_bound_session_close (
              runtime::protocol::bound_session_close_t{
                0,
                std::string (actor.actor_id ().value ()),
                actor.object_generation (),
                {route.node_rid.to_bytes (), route.node_generation, route.session_owner_id,
                 route.session_owner_lease_generation, route.session_rid->to_bytes (),
                 route.binding_generation}},
              application_mesh->default_request_timeout (),
              [application_mesh, submit = std::move (submit)] (
                std::function<task_t<bool> ()> work,
                std::function<void (result_t<void>)> complete) mutable {
                  return submit (
                    [application_mesh, work = std::move (work)] () mutable -> task_t<bool> {
                        co_return co_await work ();
                    },
                    std::move (complete));
              });
      });
    actor_gateway_runtime.on_bound_session_send (
      [weak_application_mesh = std::weak_ptr (application_mesh),
       weak_actor_gateway_runtime = actor_gateway_runtime.weak_state (),
       stream_runtime] (const actor_ref_t &actor, std::uint64_t expected_binding_generation,
                        const detail::stream_header_t &header, const zlink::message_t &payload) {
          const auto application_mesh = detail::lock_runtime_owner (weak_application_mesh);
          auto actor_gateway_runtime = detail::actor_gateway_runtime_t (
            detail::lock_runtime_owner (weak_actor_gateway_runtime));
          return send_bound_session_from_app_task (
            application_mesh, actor_gateway_runtime, stream_runtime, actor,
            expected_binding_generation, header, payload.copy ());
      });
    auto deliver_relay =
      [weak_application_mesh = std::weak_ptr (application_mesh)] (
        actor_ref_t actor, detail::stream_header_t header, zlink::message_t payload,
        std::optional<detail::bound_session_relay_source_t> bound_session_source,
        std::optional<runtime::stateful::stream_dispatch_t> dispatch,
        std::chrono::milliseconds request_timeout,
        std::shared_ptr<runtime::host::public_host_runtime_t> session_owner_runtime) mutable
      -> request_task_t<std::optional<zlink::message_t>> {
        const auto application_mesh = detail::lock_runtime_owner (weak_application_mesh);
        auto ingress = std::make_shared<detail::session_ingress_completion_t> ();
        auto routed_actor = actor;
        runtime::protocol::actor_route_fence_t stale_route;
        const auto reply_submission =
          bound_session_source ? bound_session_source->reply_submission : nullptr;
        if (bound_session_source) {
            auto &sessions = session_owner_runtime->sessions ();
            ingress->arm (sessions, *dispatch);
            routed_actor = detail::actor_ref_access_t::make (
              node_rid_t::from_string (dispatch->binding.actor.node_id),
              std::string (detail::actor_ref_access_t::actor_type (actor)),
              dispatch->binding.actor.key, dispatch->binding.actor.object_generation);
            stale_route = runtime::protocol::actor_route_fence_t{
              dispatch->binding.actor.key,
              dispatch->binding.actor.object_generation,
              zlink::routing_id_t::from (dispatch->binding.actor.node_id).to_bytes (),
              dispatch->binding.target_node_generation,
              dispatch->binding.actor.authority_owner_generation,
              dispatch->binding.owner_lease_generation};
            bound_session_source->session_sequence = dispatch->inbound_sequence;
        }
        // The native Session registry owns ingress completion and drain.
        // Receiver admission alone advances the Actor's relay ordinal.
        std::exception_ptr relay_failure;
        std::optional<zlink::message_t> relayed;
        try {
            if (header.kind () == detail::stream_message_kind_t::request
                && request_timeout <= std::chrono::milliseconds::zero ())
                throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                             "bound Session request original deadline elapsed");
            relayed =
              co_await detail::request_submission (application_mesh->relay_application_actor (
                routed_actor, header, payload, request_timeout, true,
                std::move (bound_session_source), std::move (stale_route)));
        }
        catch (...) {
            relay_failure = std::current_exception ();
        }
        if (relay_failure) {
            (void) ingress->complete ();
            std::rethrow_exception (relay_failure);
        }
        if (header.kind () == detail::stream_message_kind_t::request && relayed
            && reply_submission) {
            auto terminal = std::make_shared<task_t<void>> (reply_submission->terminal ());
            detail::observe_task_completion (
              *terminal, [ingress, terminal, session_owner_runtime] (const result_t<void> &) {
                  (void) terminal;
                  (void) session_owner_runtime;
                  (void) ingress->complete ();
              });
        } else if (ingress->complete () != runtime::stateful::stateful_error_t::none) {
            co_return result_t<std::optional<zlink::message_t>>::failure (
              framework_error_kind_t::internal_failure,
              "bound Session ingress completion lost its exact fence");
        }
        co_return relayed;
    };
    struct relay_bound_session_t
    {
        static request_task_t<std::optional<zlink::message_t>>
        run (std::decay_t<decltype (std::weak_ptr (application_mesh))> weak_application_mesh,
             std::decay_t<decltype (deliver_relay)> deliver_relay,
             std::decay_t<decltype (options.configure_dispatch ())> dispatch_options,
             std::decay_t<decltype (request_timeout)> request_timeout,
             actor_ref_t actor,
             detail::stream_header_t header,
             zlink::message_t payload,
             std::optional<detail::bound_session_relay_source_t> source,
             std::chrono::milliseconds timeout)
        {
            const auto application_mesh = detail::lock_runtime_owner (weak_application_mesh);
            using reply_t = std::optional<zlink::message_t>;
            const auto budget =
              timeout.count () > 0
                ? timeout
                : std::chrono::duration_cast<std::chrono::milliseconds> (request_timeout);
            const auto deadline = std::chrono::steady_clock::now () + budget;
            if (!source)
                co_return co_await detail::request_submission (
                  deliver_relay (actor, header, std::move (payload), source, {}, budget, {}));
            std::shared_ptr<task_completion_source_t<reply_t>> completion;
            std::optional<runtime::foundation::call_id_t> operation;
            auto session_owner_runtime = application_mesh->native_node ().shared_from_this ();
            auto &native = *session_owner_runtime;
            const bool request = header.kind () == detail::stream_message_kind_t::request;
            std::optional<runtime::mesh::raw_mesh_node_owner_t::local_operation_reservation_t>
              prepared_operation;
            if (request)
                prepared_operation = co_await native.transport ().prepare_local_operation_async ();
            auto retain = [&, prepared_operation = std::move (prepared_operation)] ()
              -> runtime::stateful::stream_relay_delivery_t {
                completion = std::make_shared<task_completion_source_t<reply_t>> ();
                operation =
                  request && prepared_operation
                      && native.transport ().register_prepared_local_operation (
                        *prepared_operation, deadline,
                        [completion] (runtime::foundation::operation_terminal_t terminal,
                                      result_t<zlink::message_t>) {
                            completion->complete (result_t<reply_t>::failure (
                              terminal == runtime::foundation::operation_terminal_t::timed_out
                                ? framework_error_kind_t::deadline_exceeded
                                : framework_error_kind_t::unavailable,
                              "bound Session relay request did not complete within its "
                              "original "
                              "operation"));
                        })
                    ? std::make_optional (prepared_operation->first)
                    : std::nullopt;

                if (request && !operation)
                    completion->complete (result_t<reply_t>::failure (
                      framework_error_kind_t::unavailable,
                      "bound Session request operation is unavailable"));
                auto drop = [header, source, actor,
                             dispatch_options] (message_flow_reason_t reason) {
                    detail::message_flow_tracer_t (dispatch_options)
                      .trace (message_flow_outcome_t::dropped, message_flow_result_t::dropped, [&] {
                          message_flow_event_t event{};
                          event.outcome = message_flow_outcome_t::dropped;
                          event.surface = dispatch_error_surface_t::stream_session;
                          event.message_kind = dispatch_message_kind_t::send;
                          event.packet_name = std::string (header.packet_name ());
                          event.actor_id = std::string (actor.actor_id ().value ());
                          event.stream_session_id = source->session_rid.to_hex ();
                          event.reason = reason;
                          if (header.correlation_id ())
                              event.correlation_id = std::string (*header.correlation_id ());
                          if (header.flow_id ())
                              event.flow_id = std::string (*header.flow_id ());
                          event.flow_origin = header.flow_origin ();
                          return event;
                      });
                };
                return [application_mesh, session_owner_runtime, deliver_relay, actor, header,
                        payload, source, deadline, budget, request, operation, completion, drop,
                        dispatch_options] (
                         std::optional<runtime::stateful::stream_dispatch_t> dispatch,
                         message_flow_reason_t reason,
                         std::optional<result_t<void>> failure) mutable -> task_t<void> {
                    if (failure) {
                        detail::dispatch_error_reporter_t (dispatch_options).report_lazy ([&] {
                            message_dispatch_error_event_t event{};
                            event.surface = dispatch_error_surface_t::stream_session;
                            event.message_kind = request ? dispatch_message_kind_t::request
                                                         : dispatch_message_kind_t::send;
                            event.reason = detail::dispatch_reason_from_error (failure->error ());
                            event.action = dispatch_error_action_t::drop;
                            event.packet_name = std::string (header.packet_name ());
                            event.actor_id = std::string (actor.actor_id ().value ());
                            event.source_rid = source->session_rid.to_hex ();
                            if (header.correlation_id ())
                                event.correlation_id = std::string (*header.correlation_id ());
                            if (header.flow_id ())
                                event.flow_id = std::string (*header.flow_id ());
                            event.flow_origin = header.flow_origin ();
                            if (failure->error ())
                                event.exception = std::make_exception_ptr (*failure->error ());
                            return event;
                        });
                        co_return;
                    }
                    auto &owner = *session_owner_runtime;
                    if (!dispatch) {
                        if (request && operation)
                            (void) owner.transport ().fail_local_operation (
                              *operation,
                              runtime::foundation::operation_terminal_t::route_unavailable);
                        else if (!request)
                            drop (reason);
                        else
                            completion->complete (result_t<reply_t>::failure (
                              framework_error_kind_t::unavailable,
                              "bound Session request operation is unavailable"));
                        co_return;
                    }
                    const auto remaining =
                      request
                          && (!operation
                              || !owner.transport ().unregister_local_operation (*operation))
                        ? std::chrono::milliseconds::zero ()
                        : std::chrono::duration_cast<std::chrono::milliseconds> (
                            deadline - std::chrono::steady_clock::now ());
                    auto execute = std::make_shared<std::remove_cvref_t<decltype (deliver_relay)>> (
                      deliver_relay);
                    auto delivery = std::make_shared<task_t<reply_t>> (
                      (*execute) (actor, header, payload, source, dispatch,
                                  request ? remaining : budget, session_owner_runtime));
                    detail::observe_task_completion (
                      *delivery, [execute, delivery, completion, request,
                                  drop] (const result_t<reply_t> &result) {
                          if (request)
                              completion->complete (result);
                          else {
                              if (!result)
                                  drop (detail::message_flow_reason_from_error (result.error ()));
                              completion->complete (result_t<reply_t>::success (std::nullopt));
                          }
                      });
                    if (!request)
                        (void) co_await completion->task ();
                    co_return;
                };
            };
            auto [admission, dispatch] = native.sessions ().admit_inbound (
              source->session_rid.to_hex (), source->binding_generation,
              std::string (actor.actor_id ().value ()), source->session_sequence,
              std::chrono::milliseconds{0}, std::move (retain));
            if (admission != runtime::stateful::stateful_error_t::none) {
                if (operation)
                    (void) native.transport ().unregister_local_operation (*operation);
                co_return result_t<reply_t>::failure (framework_error_kind_t::invalid_operation,
                                                      "bound Session ingress was not admitted");
            }
            co_await detail::request_admitted_t{};
            if (!dispatch) {
                if (request)
                    co_return co_await completion->task ();
                co_return std::nullopt;
            }
            co_return co_await detail::request_submission (
              deliver_relay (actor, header, std::move (payload), source, dispatch,
                             std::chrono::duration_cast<std::chrono::milliseconds> (
                               deadline - std::chrono::steady_clock::now ()),
                             session_owner_runtime));
        }
    };
    actor_gateway_runtime.on_relay (
      [weak_application_mesh = std::weak_ptr (application_mesh), deliver_relay,
       dispatch_options = options.configure_dispatch (), request_timeout] (
        const actor_ref_t &actor, actor_context_t, const detail::stream_header_t &header,
        const zlink::message_t &payload, std::optional<detail::bound_session_relay_source_t> source,
        std::chrono::milliseconds timeout) mutable
      -> request_task_t<std::optional<zlink::message_t>> {
          return relay_bound_session_t::run (weak_application_mesh, deliver_relay, dispatch_options,
                                             request_timeout, actor, header, payload,
                                             std::move (source), timeout);
      });
    actor_gateway_runtime.offload_session_relay ();
    actor_gateway_runtime.on_disconnect (
      [weak_mesh_nodes, request_timeout] (
        const actor_ref_t &actor,
        const std::optional<runtime::stateful::stream_binding_t> &binding) -> task_t<void> {
          if (!binding)
              co_return;
          const auto mesh = std::find_if (
            weak_mesh_nodes.begin (), weak_mesh_nodes.end (), [&] (const auto &candidate) {
                return detail::lock_runtime_owner (candidate)->mesh_name ()
                       == binding->actor.mesh_name;
            });
          if (mesh == weak_mesh_nodes.end ())
              throw framework_exception_t (framework_error_kind_t::not_found,
                                           "Actor disconnect RouteMesh was not found");
          const auto owner = detail::lock_runtime_owner (*mesh);
          co_await owner->notify_application_actor_disconnected (actor, *binding, request_timeout);
          co_return;
      });
    application_mesh->configure_bound_session_operations (runtime::host::bound_session_operations_t{
      [descriptors = _state->services.build_provider ().get<runtime::store_location_resolvers_t> (),
       mesh_name = application_mesh->mesh_name ()] (
        const zlink::routing_id_t &node_rid,
        std::uint64_t node_generation) -> task_t<std::optional<location_owner_token_t>> {
          // Session-Actor binding §4: the admitted peer descriptor of this
          // lifecycle that passed the Location runtime §4.1 owner lease check.
          if (!descriptors)
              co_return std::nullopt;
          auto live =
            co_await runtime::await_result (descriptors->get ().list_live_mesh_nodes (mesh_name));
          if (!live.has_value ())
              co_return std::nullopt;
          for (const auto &descriptor : live.value ()) {
              if (descriptor.rid == node_rid && descriptor.lifecycle_generation == node_generation)
                  co_return location_owner_token_t{descriptor.owner_id,
                                                   descriptor.lease_generation};
          }
          co_return std::nullopt;
      },
      [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state (),
       weak_application_mesh = std::weak_ptr (application_mesh),
       spot_state = (*application_mesh_registration)->spot_state, stream_runtime,
       delays = &_state->delays,
       callback_timeout = options.session_replacement_callback_timeout ()] (
        const runtime::protocol::bound_session_bind_t &bind,
        const zlink::routing_id_t &session_owner, std::uint64_t session_owner_generation,
        const location_owner_token_t &session_owner_token,
        std::function<bool (std::uint32_t, std::uint32_t,
                            std::optional<runtime::protocol::stream_bind_reply_tail_t>)>
          submit_terminal_reply) mutable {
          const auto actor = detail::actor_ref_access_t::make (
            node_rid_t::from_string (
              zlink::routing_id_t::from (bind.actor.target_node_routing_id).to_string ()),
            {}, bind.actor.actor_id, bind.actor.object_generation);
          return detail::apply_bound_session_bind_async (
            weak_actor_gateway_runtime, weak_application_mesh, spot_state, stream_runtime, actor,
            bind, session_owner, session_owner_generation, session_owner_token,
            std::move (submit_terminal_reply), *delays, callback_timeout);
      },
      [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state (),
       stream_runtime] (const runtime::protocol::bound_session_send_t &send,
                        std::vector<zlink::message_t> parts) mutable {
          auto actor_gateway_runtime = detail::actor_gateway_runtime_t (
            detail::lock_runtime_owner (weak_actor_gateway_runtime));
          try {
              if (actor_gateway_runtime.trace_bound_session_send_stage_enabled ()) {
                  actor_gateway_runtime.trace_bound_session_send_stage (
                    send.actor.actor_id, "session_node_receive",
                    [&] {
                        return "binding_generation="
                               + std::to_string (send.expected_binding_generation);
                    },
                    nullptr);
              }
              const auto actor = detail::actor_ref_access_t::make (
                node_rid_t::from_string (
                  zlink::routing_id_t::from (send.actor.target_node_routing_id).to_string ()),
                {}, send.actor.actor_id, send.actor.object_generation);
              auto [header, payload] = stream_runtime.decode_frame (parts);
              const auto dispatched = actor_gateway_runtime.dispatch_bound_session_send (
                actor, std::string (header.packet_name ()), header.codec (), payload, send.channel);
              return dispatched ? runtime::stateful::stateful_error_t::none
                                : runtime::stateful::stateful_error_t::conflict;
          }
          catch (...) {
              return runtime::stateful::stateful_error_t::invalid;
          }
      },
      [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state ()] (
        const runtime::protocol::bound_session_replaced_t &replacement) mutable {
          auto actor_gateway_runtime = detail::actor_gateway_runtime_t (
            detail::lock_runtime_owner (weak_actor_gateway_runtime));
          (void) actor_gateway_runtime.dispatch_bound_session_replaced (replacement);
      },
      [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state ()] (
        const runtime::protocol::session_relocation_route_t &route,
        const runtime::stateful::stream_binding_t &previous,
        const runtime::stateful::stream_binding_t &target) mutable {
          auto actor_gateway_runtime = detail::actor_gateway_runtime_t (
            detail::lock_runtime_owner (weak_actor_gateway_runtime));
          return actor_gateway_runtime.commit_session_relocation_route (route, previous, target);
      },
      [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state ()] (
        const runtime::protocol::session_relocation_route_t &route,
        std::uint64_t target_owner_lease_generation) mutable {
          auto actor_gateway_runtime = detail::actor_gateway_runtime_t (
            detail::lock_runtime_owner (weak_actor_gateway_runtime));
          return actor_gateway_runtime.prepare_session_relocation_target_route (
            route, target_owner_lease_generation);
      },
      [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state (),
       stream_runtime] (const runtime::protocol::bound_session_send_t &send) mutable
      -> std::optional<runtime::host::bound_session_operations_t::delivery_capability_t> {
          auto actor_gateway_runtime = detail::actor_gateway_runtime_t (
            detail::lock_runtime_owner (weak_actor_gateway_runtime));
          if (actor_gateway_runtime.trace_bound_session_send_stage_enabled ()) {
              actor_gateway_runtime.trace_bound_session_send_stage (
                send.actor.actor_id, "session_node_receive",
                [&] {
                    return "binding_generation="
                           + std::to_string (send.expected_binding_generation);
                },
                nullptr);
          }
          const auto actor = detail::actor_ref_access_t::make (
            node_rid_t::from_string (
              zlink::routing_id_t::from (send.actor.target_node_routing_id).to_string ()),
            {}, send.actor.actor_id, send.actor.object_generation);
          auto admitted = actor_gateway_runtime.admit_bound_session_delivery (
            actor, send.expected_binding_generation, send.channel);
          if (!admitted)
              return std::nullopt;
          return [admitted = std::move (*admitted),
                  stream_runtime] (std::vector<zlink::message_t> parts) mutable {
              try {
                  auto [header, payload] = stream_runtime.decode_frame (parts);
                  auto dispatched =
                    admitted (std::string (header.packet_name ()), header.codec (), payload);
                  return detail::project_task_terminal<runtime::stateful::stateful_error_t> (
                    dispatched, [] (const result_t<void> &terminal) {
                        return result_t<runtime::stateful::stateful_error_t>::success (
                          terminal ? runtime::stateful::stateful_error_t::none
                                   : runtime::stateful::stateful_error_t::conflict);
                    });
              }
              catch (...) {
                  return task_t<runtime::stateful::stateful_error_t> (
                    result_t<runtime::stateful::stateful_error_t>::success (
                      runtime::stateful::stateful_error_t::invalid));
              }
          };
      }});
    application_mesh->configure_late_session_route_update (
      [dispatch = options.dispatch_options ()] (
        const runtime::protocol::session_relocation_route_t &route) mutable {
          const framework_exception_t warning (framework_error_kind_t::invalid_operation,
                                               "late_session_route_update");
          detail::dispatch_error_reporter_t (dispatch).report_lazy ([&] {
              return message_dispatch_error_event_t{
                .surface = dispatch_error_surface_t::stream_session,
                .message_kind = dispatch_message_kind_t::actor_send,
                .reason = dispatch_error_reason_t::invalid_frame,
                .action = dispatch_error_action_t::drop,
                .packet_name = "sessionRelocationRoute",
                .actor_id = route.actor.actor_id,
                .exception = std::make_exception_ptr (warning)};
          });
      });
}

} // namespace zlink::framework::detail
