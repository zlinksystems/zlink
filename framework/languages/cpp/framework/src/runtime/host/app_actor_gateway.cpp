/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/host/app_internal.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/host/app_actor_gateway_bind.hpp"
#include "runtime/host/bound_session_send_stage_trace.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/peer_owner_tracker.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/spots/spot_runtime.hpp"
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
  std::shared_ptr<zlink::framework::runtime::host::public_host_runtime_t> owner,
  zlink::framework::detail::actor_gateway_runtime_t actor_gateway_runtime,
  zlink::framework::actor_ref_t actor,
  zlink::framework::detail::actor_bound_session_route_t expected_route,
  zlink::framework::detail::stream_header_t header,
  zlink::message_t payload,
  std::optional<std::uint8_t> channel)
{
    using namespace zlink::framework;
    try {
        if (!owner) {
            co_return result_t<void>::failure (framework_error_kind_t::unavailable,
                                               "Actor bound Session route MeshNode is unavailable");
        }
        const auto route = co_await actor_gateway_runtime.bound_session_route_async (actor);
        if (!route || !route->session_rid || route->binding_generation == 0
            || !route->is_same_session_binding (expected_route)) {
            co_return result_t<void>::failure (framework_error_kind_t::unavailable,
                                               "Actor bound Session route is not ready");
        }
        if (actor_gateway_runtime.trace_bound_session_send_stage_enabled ()) {
            actor_gateway_runtime.trace_bound_session_send_stage (
              actor.actor_id ().value (), "actor_owner_push_target",
              [&] {
                  return "session_rid=" + route->session_rid->to_hex ()
                         + " binding_generation=" + std::to_string (route->binding_generation);
              },
              &*route->session_rid);
        }
        /* The deferred raw-send completion can outlive this frame, so the
         * trace factory must own every value it needs. */
        detail::bound_session_send_stage_trace_context_t stage_trace_context{
          &actor_gateway_runtime, actor.actor_id ().value (), &*route->session_rid};
        auto stage_trace = detail::make_bound_session_send_stage_trace (stage_trace_context);
        const auto submitted = co_await owner->send_bound_session (
          actor, route->node_rid, route->binding_generation, route->authority_owner_generation,
          route->owner_lease_generation, detail::encode_bound_session_frame (header, payload),
          std::move (stage_trace), channel);
        co_return one_way_native_submit_result (submitted, "Framework Actor bound Session send");
    }
    catch (const framework_exception_t &) {
        co_return detail::result_access_t::failure<void> (std::current_exception ());
    }
    catch (const std::exception &error) {
        co_return result_t<void>::failure (framework_error_kind_t::internal_failure, error.what ());
    }
}

} // namespace

static void wire_bound_session_sender (actor_gateway_runtime_t gateway)
{
    gateway.on_bound_session_send ([weak_gateway = gateway.weak_state ()] (
                                     const actor_ref_t &actor,
                                     const actor_bound_session_route_t &expected_route,
                                     const stream_header_t &header, const zlink::message_t &payload,
                                     std::optional<std::uint8_t> channel) {
        std::shared_ptr<runtime::host::public_host_runtime_t> owner;
        if (const auto route_mesh = expected_route.mesh_node.lock ())
            owner = route_mesh->native_node ().shared_from_this ();
        return send_bound_session_from_app_task (
          std::move (owner), actor_gateway_runtime_t (lock_runtime_owner (weak_gateway)), actor,
          expected_route, header, payload.copy (), channel);
    });
}

task_t<void>
submit_bound_session_frame (const actor_gateway_runtime_t &gateway,
                            const runtime::protocol::bound_session_send_t &send,
                            const runtime::stateful::stream_binding_t &binding,
                            std::pair<stream_header_t, zlink::message_t> frame,
                            runtime::stateful::stream_push_diagnostics_t *push_diagnostics)
{
    auto &[header, payload] = frame;
    return gateway.submit_session_owner_push (binding, std::move (header).take_packet_name (),
                                              header.codec (), payload, send.channel,
                                              push_diagnostics);
}

void configure_app_actor_gateway (
  app_state_t *_state,
  zlink_framework_options_t &options,
  actor_gateway_runtime_t &actor_gateway_runtime,
  runtime::mesh_node_host_service_t *mesh_node_service,
  const std::vector<std::shared_ptr<mesh_node_runtime_t>> &mesh_nodes,
  const std::vector<std::shared_ptr<mesh_node_builder_state_t>> &mesh_node_registrations,
  const std::chrono::seconds request_timeout)
{
    const auto weak_mesh_lookup =
      mesh_node_service ? mesh_node_service->weak_lookup ()
                        : std::weak_ptr<const runtime::mesh_node_host_service_t::mesh_lookup_t>{};
    const auto live_locations = [&] () -> std::shared_ptr<runtime::live_location_reader_t> {
        if (!_state->services.contains (std::type_index (typeid (runtime::live_location_reader_t))))
            return {};
        auto provider = _state->services.build_provider ();
        return detail::service_scope_access_t::get_required_shared<
          runtime::live_location_reader_t> (provider);
    }();
    actor_gateway_runtime.on_join_entry_spot (
      [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state (), weak_mesh_lookup,
       live_locations] (actor_ref_t actor, zlink::message_t request, std::string content_type,
                        std::chrono::steady_clock::time_point deadline,
                        bool completion_requested) -> task_t<detail::actor_join_reply_t> {
          const auto lookup = weak_mesh_lookup.lock ();
          const auto locations = live_locations;
          const auto mesh = lookup ? lookup->find_mesh_node (actor.mesh_name ()) : nullptr;
          if (!mesh)
              throw framework_exception_t (framework_error_kind_t::not_found,
                                           "Actor MeshNode was not found");
          const auto gateway = detail::actor_gateway_runtime_t (
            detail::lock_runtime_owner (weak_actor_gateway_runtime));
          if (std::chrono::steady_clock::now () >= deadline)
              co_return co_await mesh->fail_actor_join_start (actor, deadline, {});
          const auto target = co_await runtime::await_result (
            runtime::mesh_node_host_service_t::select_actor_entry_spot (mesh, locations, actor,
                                                                        deadline));
          if (!target)
              co_return co_await mesh->fail_actor_join_start (actor, deadline, target.exception ());
          const auto route =
            co_await runtime::await_result (gateway.bound_session_route_async (actor));
          if (!route)
              co_return co_await mesh->fail_actor_join_start (actor, deadline, route.exception ());
          const auto &bound_session = route.value ();
          co_return co_await mesh->join_application_actor_to_entry_spot (
            actor, target.value (), request, std::move (content_type), deadline,
            completion_requested,
            bound_session ? std::make_optional (bound_session->node_rid) : std::nullopt,
            bound_session ? bound_session->session_rid : std::nullopt);
      });
    actor_gateway_runtime.on_join_spot (
      [weak_mesh_lookup, weak_actor_gateway_runtime = actor_gateway_runtime.weak_state (),
       spot_locations =
         [&] {
             auto provider = _state->services.build_provider ();
             return detail::service_scope_access_t::get_required_shared<
               runtime::spot_address_resolver_t> (provider);
         }()] (
        const actor_ref_t &actor, spot_id_t target_spot, const zlink::message_t &request,
        std::string content_type,
        std::chrono::steady_clock::time_point deadline) -> task_t<detail::actor_join_reply_t> {
          const auto resolver = spot_locations;
          const auto lookup = weak_mesh_lookup.lock ();
          const auto mesh = lookup ? lookup->find_mesh_node (actor.mesh_name ()) : nullptr;
          if (!mesh)
              throw framework_exception_t (framework_error_kind_t::not_found,
                                           "Actor MeshNode was not found");
          const auto gateway = detail::actor_gateway_runtime_t (
            detail::lock_runtime_owner (weak_actor_gateway_runtime));
          const auto route =
            co_await runtime::await_result (gateway.bound_session_route_async (actor));
          if (!route)
              co_return co_await mesh->fail_actor_join_start (actor, deadline, route.exception ());
          const auto &bound_session = route.value ();
          co_return co_await mesh->join_application_actor_to_spot (
            actor, std::move (target_spot), resolver, request, deadline,
            bound_session ? std::make_optional (bound_session->node_rid) : std::nullopt,
            bound_session ? bound_session->session_rid : std::nullopt, std::move (content_type));
      });
    actor_gateway_runtime.on_join_barrier ([weak_mesh_lookup] (const actor_ref_t &actor) {
        const auto lookup = weak_mesh_lookup.lock ();
        const auto mesh = lookup ? lookup->find_mesh_node (actor.mesh_name ()) : nullptr;
        if (!mesh)
            throw framework_exception_t (framework_error_kind_t::not_found,
                                         "Actor MeshNode was not found");
        return mesh->reserve_application_actor_join_barrier (actor);
    });
    actor_gateway_runtime.on_bound_session ([] (const actor_ref_t &) {
        // The STREAM native binder owns the exact physical Session RID
        // and binding generation, so it performs the remote bind.
        return result_t<void>::success ();
    });
    actor_gateway_runtime.on_bound_session_close (
      [] (actor_ref_t actor, detail::actor_bound_session_route_t route,
          detail::actor_gateway_state_t::bound_session_close_submit_t submit) -> task_t<void> {
          const auto close_mesh = route.mesh_node.lock ();
          if (!close_mesh)
              throw framework_exception_t (framework_error_kind_t::unavailable,
                                           "Bound Session route MeshNode is unavailable");
          // Session-Actor binding §4: command 54 carries the stored identity unchanged.
          if (route.session_owner_id.empty () || route.session_owner_lease_generation == 0)
              throw framework_exception_t (framework_error_kind_t::unavailable,
                                           "Bound Session route has no Session owner identity");
          co_return co_await close_mesh->native_node ().transport ().request_bound_session_close (
            runtime::protocol::bound_session_close_t{
              0,
              std::string (actor.actor_id ().value ()),
              actor.object_generation (),
              {route.node_rid.to_bytes (), route.node_generation, route.session_owner_id,
               route.session_owner_lease_generation, route.session_rid->to_bytes (),
               route.binding_generation}},
            close_mesh->default_request_timeout (),
            [close_mesh,
             submit = std::move (submit)] (std::function<task_t<bool> ()> work,
                                           std::function<void (result_t<void>)> complete) mutable {
                return submit (
                  [close_mesh, work = std::move (work)] () mutable -> task_t<bool> {
                      co_return co_await work ();
                  },
                  std::move (complete));
            });
      });
    actor_gateway_runtime.on_bound_session_unbound (
      [] (actor_ref_t actor, detail::actor_bound_session_route_t route) -> task_t<bool> {
          const auto route_mesh = route.mesh_node.lock ();
          if (!route_mesh || !route.session_rid || route.session_owner_id.empty ()
              || route.session_owner_lease_generation == 0)
              co_return false;
          co_return co_await route_mesh->native_node ().transport ().send_bound_session_unbound (
            runtime::protocol::bound_session_unbound_t{
              std::string (actor.actor_id ().value ()),
              actor.object_generation (),
              {route.node_rid.to_bytes (), route.node_generation, route.session_owner_id,
               route.session_owner_lease_generation, route.session_rid->to_bytes (),
               route.binding_generation}});
      });
    wire_bound_session_sender (actor_gateway_runtime);
    auto deliver_relay =
      [weak_mesh_lookup] (
        actor_ref_t actor, detail::stream_header_t header, zlink::message_t payload,
        std::optional<detail::bound_session_relay_source_t> bound_session_source,
        std::optional<runtime::stateful::stream_dispatch_t> dispatch,
        std::chrono::milliseconds request_timeout,
        std::shared_ptr<runtime::host::public_host_runtime_t> session_owner_runtime) mutable
      -> request_task_t<std::optional<zlink::message_t>> {
        const auto lookup = weak_mesh_lookup.lock ();
        const auto relay_mesh =
          bound_session_source ? bound_session_source->mesh_node
                               : (lookup ? lookup->find_mesh_node (actor.mesh_name ()) : nullptr);
        if (!relay_mesh) {
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "Bound Session relay MeshNode is unavailable");
        }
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
              dispatch->binding.actor.key, dispatch->binding.actor.object_generation,
              dispatch->binding.actor.mesh_name);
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
            relayed = co_await detail::request_submission (relay_mesh->relay_application_actor (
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
        run (std::weak_ptr<const runtime::mesh_node_host_service_t::mesh_lookup_t> weak_mesh_lookup,
             std::decay_t<decltype (deliver_relay)> deliver_relay,
             std::decay_t<decltype (options.configure_dispatch ())> dispatch_options,
             std::decay_t<decltype (request_timeout)> request_timeout,
             actor_ref_t actor,
             detail::stream_header_t header,
             zlink::message_t payload,
             std::optional<detail::bound_session_relay_source_t> source,
             std::chrono::milliseconds timeout)
        {
            const auto lookup = weak_mesh_lookup.lock ();
            const auto relay_mesh =
              source ? source->mesh_node
                     : (lookup ? lookup->find_mesh_node (actor.mesh_name ()) : nullptr);
            if (!relay_mesh) {
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "Bound Session relay MeshNode is unavailable");
            }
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
            auto session_owner_runtime = relay_mesh->native_node ().shared_from_this ();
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
                        },
                        runtime::mesh_request_surface_t::none, true)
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
                return [relay_mesh, session_owner_runtime, deliver_relay, actor, header, payload,
                        source, deadline, budget, request, operation, completion, drop,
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
      [weak_mesh_lookup, deliver_relay, dispatch_options = options.configure_dispatch (),
       request_timeout] (const actor_ref_t &actor, actor_context_t,
                         const detail::stream_header_t &header, const zlink::message_t &payload,
                         std::optional<detail::bound_session_relay_source_t> source,
                         std::chrono::milliseconds timeout) mutable
      -> request_task_t<std::optional<zlink::message_t>> {
          return relay_bound_session_t::run (weak_mesh_lookup, deliver_relay, dispatch_options,
                                             request_timeout, actor, header, payload,
                                             std::move (source), timeout);
      });
    actor_gateway_runtime.offload_session_relay ();
    actor_gateway_runtime.on_disconnect (
      [weak_mesh_lookup,
       disconnect_timeout = detail::stream_runtime_t::from (_state->zlink).disconnect_timeout (),
       draining = _state->draining] (
        const actor_ref_t &actor,
        const std::optional<runtime::stateful::stream_binding_t> &binding) -> task_t<void> {
          if (!binding)
              co_return;
          const auto timeout = disconnect_timeout;
          const bool is_draining = draining && draining->load (std::memory_order_acquire);
          const auto lookup = weak_mesh_lookup.lock ();
          const auto owner = lookup ? lookup->find_mesh_node (binding->actor.mesh_name) : nullptr;
          if (!owner)
              throw framework_exception_t (framework_error_kind_t::not_found,
                                           "Actor disconnect RouteMesh was not found");
          bool accept_only = false;
          if (is_draining) {
              const auto local_rid = co_await owner->routing_id_async ();
              accept_only = !local_rid || binding->actor.node_id != local_rid->to_string ()
                            || binding->target_node_generation
                                 != owner->native_node ().status ().lifecycle_generation ();
          }
          co_await owner->notify_application_actor_disconnected (actor, *binding, timeout,
                                                                 accept_only);
          co_return;
      });
    auto session_owner_provider = _state->services.build_provider ();
    const auto session_owner_tracker =
      _state->services.contains (std::type_index (typeid (runtime::peer_owner_tracker_t)))
        ? detail::service_scope_access_t::get_required_shared<runtime::peer_owner_tracker_t> (
            session_owner_provider)
        : std::shared_ptr<runtime::peer_owner_tracker_t>{};
    struct resolve_session_owner_t
    {
        static task_t<std::optional<location_owner_token_t>>
        run (std::shared_ptr<runtime::peer_owner_tracker_t> tracker,
             std::weak_ptr<detail::mesh_node_runtime_t> weak_mesh,
             std::string mesh_name,
             zlink::routing_id_t node_rid,
             std::uint64_t node_generation)
        {
            if (!tracker)
                co_return std::nullopt;
            const auto rid_bytes = node_rid.to_bytes ();
            if (const auto mesh = weak_mesh.lock ()) {
                const auto local_rid = mesh->routing_id ();
                if (local_rid && *local_rid == node_rid
                    && mesh->status ().lifecycle_generation () == node_generation) {
                    co_return tracker->resolve_self (rid_bytes, node_generation);
                }
            }
            const auto resolved = co_await runtime::await_result (
              tracker->resolve (mesh_name, rid_bytes, node_generation));
            if (!resolved.has_value () || !resolved.value ())
                co_return std::nullopt;
            co_return location_owner_token_t{resolved.value ()->owner_id,
                                             resolved.value ()->lease_generation};
        }
    };
    for (const auto &mesh : mesh_nodes) {
        if (!mesh)
            continue;
        const auto reg_it = std::find_if (
          mesh_node_registrations.begin (), mesh_node_registrations.end (),
          [&] (const auto &reg) { return reg && reg->mesh_name == mesh->mesh_name (); });
        if (reg_it == mesh_node_registrations.end ())
            continue;
        const auto spot_state = (*reg_it)->spot_state;
        const auto mesh_native_owner = [weak_mesh = std::weak_ptr (mesh)] {
            return detail::lock_runtime_owner (weak_mesh)->native_node ().shared_from_this ();
        };
        const auto mesh_name = mesh->mesh_name ();
        mesh->configure_bound_session_operations (runtime::host::bound_session_operations_t{
          [tracker = session_owner_tracker, weak_mesh = std::weak_ptr (mesh), mesh_name] (
            const zlink::routing_id_t &node_rid,
            std::uint64_t node_generation) -> task_t<std::optional<location_owner_token_t>> {
              // Session-Actor binding §4: self uses the held local owner lease without querying the
              // Store; remote peers reuse the remembered verified descriptor via
              // peer_owner_tracker_t.
              return resolve_session_owner_t::run (tracker, weak_mesh, mesh_name, node_rid,
                                                   node_generation);
          },
          [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state (), mesh_native_owner,
           spot_state, delays = &_state->delays,
           callback_timeout = options.session_replacement_callback_timeout (), mesh_name,
           weak_mesh = std::weak_ptr (mesh)] (
            const runtime::protocol::bound_session_bind_t &bind,
            const zlink::routing_id_t &session_owner, std::uint64_t session_owner_generation,
            const location_owner_token_t &session_owner_token,
            std::function<bool (std::uint32_t, std::uint32_t,
                                std::optional<runtime::protocol::stream_bind_reply_tail_t>)>
              submit_terminal_reply) mutable {
              const auto actor = detail::actor_ref_access_t::make (
                node_rid_t::from_string (
                  zlink::routing_id_t::from (bind.actor.target_node_routing_id).to_string ()),
                {}, bind.actor.actor_id, bind.actor.object_generation, mesh_name);
              return detail::apply_bound_session_bind_async (
                weak_actor_gateway_runtime, mesh_native_owner, spot_state, actor, bind,
                session_owner, session_owner_generation, session_owner_token,
                std::move (submit_terminal_reply), *delays, callback_timeout, mesh_name, weak_mesh);
          },
          [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state ()] (
            const runtime::protocol::bound_session_send_t &send,
            const runtime::stateful::stream_binding_t &binding,
            std::pair<stream_header_t, zlink::message_t> frame,
            runtime::stateful::stream_push_diagnostics_t *push_diagnostics) {
              auto actor_gateway = detail::actor_gateway_runtime_t (
                detail::lock_runtime_owner (weak_actor_gateway_runtime));
              return submit_bound_session_frame (actor_gateway, send, binding, std::move (frame),
                                                 push_diagnostics);
          },
          [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state (),
           mesh_name] (const runtime::protocol::bound_session_replaced_t &replacement) mutable {
              auto actor_gateway_runtime = detail::actor_gateway_runtime_t (
                detail::lock_runtime_owner (weak_actor_gateway_runtime));
              (void) actor_gateway_runtime.dispatch_bound_session_replaced (replacement, mesh_name);
          },
          [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state ()] (
            const runtime::stateful::stream_binding_t &binding) -> task_t<void> {
              auto state = weak_actor_gateway_runtime.lock ();
              if (!state)
                  co_return;
              auto actor_gateway_runtime = detail::actor_gateway_runtime_t (std::move (state));
              co_await actor_gateway_runtime.submit_session_owner_unbound (binding);
          },
          [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state ()] (
            const runtime::protocol::session_relocation_route_t &route,
            const runtime::stateful::stream_binding_t &previous,
            const runtime::stateful::stream_binding_t &target) mutable {
              auto actor_gateway_runtime = detail::actor_gateway_runtime_t (
                detail::lock_runtime_owner (weak_actor_gateway_runtime));
              return actor_gateway_runtime.commit_session_relocation_route (route, previous,
                                                                            target);
          },
          [weak_actor_gateway_runtime = actor_gateway_runtime.weak_state (), mesh_name,
           weak_mesh =
             std::weak_ptr (mesh)] (const runtime::protocol::session_relocation_route_t &route,
                                    std::uint64_t target_owner_lease_generation) mutable {
              auto actor_gateway_runtime = detail::actor_gateway_runtime_t (
                detail::lock_runtime_owner (weak_actor_gateway_runtime));
              return actor_gateway_runtime.prepare_session_relocation_target_route (
                route, target_owner_lease_generation, mesh_name, weak_mesh);
          },
          [weak = actor_gateway_runtime.weak_state ()] (
            const std::string &actor_id, std::uint64_t generation, const std::string &session,
            std::uint64_t binding_generation, std::function<void ()> on_admission) {
              return detail::actor_gateway_runtime_t (detail::lock_runtime_owner (weak))
                .reserve_relocation_reply (actor_id, generation,
                                           zlink::routing_id_t::from (std::vector<std::uint8_t> (
                                             session.begin (), session.end ())),
                                           binding_generation, std::move (on_admission));
          },
          [weak = actor_gateway_runtime.weak_state ()] (
            const std::string &actor_id, const std::vector<std::uint8_t> &session_owner_rid,
            const zlink::routing_id_t &session_rid, std::uint64_t binding_generation,
            std::uint64_t binding_token,
            std::function<task_t<result_t<void>> (std::vector<std::uint8_t>)> send_reply,
            std::function<void (result_t<void>)> on_complete) {
              auto state = weak.lock ();
              if (!state) {
                  if (on_complete)
                      on_complete (result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                            "Actor gateway runtime is closed"));
                  return false;
              }
              return detail::actor_gateway_runtime_t (std::move (state))
                .enqueue_bound_session_reply (actor_id, session_owner_rid, session_rid,
                                              binding_generation, binding_token,
                                              std::move (send_reply), std::move (on_complete));
          },
          [weak = actor_gateway_runtime.weak_state ()] (
            const std::string &actor_id, std::uint64_t actor_object_generation,
            const std::vector<std::uint8_t> &source_node_routing_id,
            std::uint64_t source_node_generation,
            const std::vector<std::uint8_t> &source_session_routing_id,
            std::uint64_t source_binding_generation)
            -> std::optional<runtime::protocol::request_source_fence_t> {
              auto state = weak.lock ();
              if (!state)
                  return std::nullopt;
              return detail::actor_gateway_runtime_t (std::move (state))
                .match_bound_session_send_source (
                  actor_id, actor_object_generation, source_node_routing_id, source_node_generation,
                  source_session_routing_id, source_binding_generation);
          }});
        mesh->configure_late_session_route_update (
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
}

} // namespace zlink::framework::detail
