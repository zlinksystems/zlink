/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/placement_refusal.hpp"
#include "runtime/host/app_internal.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/protocol/operation_id_sequence.hpp"
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/streams/admission_queue_messages.hpp"
#include "runtime/timers/async_delay.hpp"
#include "runtime/utils/weak_runtime_owner.hpp"
#include <algorithm>
#include <cstdint>
#include <exception>
#include <map>
#include <type_traits>
#include <typeindex>
#include <variant>

namespace wire_pb = ::zlink::framework::service::v1;

namespace zlink::framework::detail
{

namespace
{

struct instance_spot_location_keepalive_t
{
    std::shared_ptr<runtime::store_location_resolvers_t> resolvers;
    std::shared_ptr<runtime::live_location_reader_t> reader;
    std::shared_ptr<location_repository_t> repository;
    std::shared_ptr<location_store_t> store;
};

task_t<void> await_instance_creation_authority (
  runtime::spot_address_resolver_t &resolver,
  detail::delay_owner_t &delays,
  const spot_id_t &spot_id,
  std::optional<runtime::spot_address_t> &route,
  std::optional<std::chrono::steady_clock::time_point> deadline,
  std::shared_ptr<instance_spot_location_keepalive_t> keepalive = {})
{
    while (route && route->authority_state == runtime::user_spot_authority_state_t::creating) {
        const auto now = std::chrono::steady_clock::now ();
        if (deadline && now >= *deadline)
            throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                         "Instance Spot authority creation deadline expired");
        std::optional<runtime::spot_address_t> refreshed;
        if (deadline) {
            auto bounded = co_await runtime::await_within_deadline (
              resolver.resolve_spot_address ({}, std::string (spot_id), true), *deadline,
              "Instance Spot authority creation deadline expired", keepalive);
            if (!bounded)
                std::rethrow_exception (bounded.exception ());
            refreshed = std::move (bounded.value ());
        } else {
            refreshed = co_await resolver.resolve_spot_address ({}, std::string (spot_id), true);
        }
        if (deadline && std::chrono::steady_clock::now () >= *deadline)
            throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                         "Instance Spot authority creation deadline expired");
        if (!refreshed) {
            route.reset ();
            break;
        }
        const auto version_changed = refreshed->store_version != route->store_version;
        route = std::move (refreshed);
        if (route->authority_state != runtime::user_spot_authority_state_t::creating)
            break;
        if (version_changed)
            continue;
        const auto remaining =
          deadline ? std::chrono::duration_cast<std::chrono::milliseconds> (*deadline - now)
                   : runtime::creation_authority_poll_interval;
        co_await detail::delay (delays,
                                std::min (runtime::creation_authority_poll_interval, remaining));
    }
}

struct instance_spot_activation_trace_context_t
{
    std::string packet_name;
    std::string mesh_name;
    zlink::routing_id_t target_node;
    zlink::framework::spot_id_t spot_id;
    std::string instance_spot_type;
    std::string correlation_id;
    std::uint64_t source_node_generation = 0;
};

std::optional<instance_spot_activation_trace_context_t>
make_instance_spot_activation_trace_context (
  bool may_emit,
  std::string_view packet_name,
  std::string_view mesh_name,
  const zlink::routing_id_t &target_node,
  const zlink::framework::spot_id_t &spot_id,
  const zlink::framework::runtime::protocol::instance_spot_activation_header_t &header)
{
    if (!may_emit)
        return std::nullopt;
    return instance_spot_activation_trace_context_t{std::string (packet_name),
                                                    std::string (mesh_name),
                                                    target_node,
                                                    spot_id,
                                                    header.target.stable_type,
                                                    std::to_string (header.operation.high) + ":"
                                                      + std::to_string (header.operation.low),
                                                    header.source_node_generation};
}

void trace_instance_spot_activation (
  const zlink::framework::dispatch_options_t &dispatch,
  const std::optional<zlink::framework::runtime::flow_value_t> &flow,
  zlink::framework::message_flow_outcome_t outcome,
  zlink::framework::dispatch_message_kind_t message_kind,
  const instance_spot_activation_trace_context_t &context,
  std::optional<zlink::framework::message_flow_result_t> result = std::nullopt,
  std::optional<zlink::framework::message_flow_reason_t> reason = std::nullopt,
  std::exception_ptr failure = {})
{
    if (zlink::framework::detail::message_flow_tracer_t (dispatch).enabled_for (outcome, result)) {
        zlink::framework::detail::message_flow_tracer_t (dispatch).trace (outcome, result, [&] {
            zlink::framework::message_flow_event_t event{
              outcome,
              zlink::framework::dispatch_error_surface_t::instance_spot,
              message_kind,
              context.packet_name,
              std::nullopt,
              std::nullopt,
              context.correlation_id,
              std::nullopt,
              std::string (context.spot_id),
              std::nullopt,
              std::nullopt,
              std::nullopt,
              std::nullopt,
              std::exception_ptr{},
              std::nullopt,
              std::nullopt};
            if (flow && !flow->flow_id.empty ()) {
                event.flow_id = flow->flow_id;
                event.flow_origin = flow->origin;
            }
            event.mesh_name = context.mesh_name;
            event.target_rid = context.target_node.to_string ();
            event.instance_spot_type = context.instance_spot_type;
            event.activation_state =
              outcome == zlink::framework::message_flow_outcome_t::reply_received
                  && (!result || *result == zlink::framework::message_flow_result_t::succeeded)
                ? "ready"
                : "activating";
            event.source_mesh_generation = context.source_node_generation;
            if (result)
                event.result = *result;
            if (reason)
                event.reason = *reason;
            event.exception = failure;
            return event;
        });
    }
}

} // namespace

instance_spot_request_context_t::instance_spot_request_context_t (
  std::chrono::steady_clock::time_point deadline,
  runtime::protocol::wire_operation_id_t &operation) :
    deadline (deadline),
    activation_deadline (std::chrono::system_clock::now ()
                         + std::chrono::duration_cast<std::chrono::system_clock::duration> (
                           deadline - std::chrono::steady_clock::now ())),
    operation (operation)
{
}

std::chrono::milliseconds instance_spot_request_context_t::remaining () const
{
    const auto timeout = std::chrono::duration_cast<std::chrono::milliseconds> (
      deadline - std::chrono::steady_clock::now ());
    if (timeout <= std::chrono::milliseconds::zero ())
        throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                     "Instance Spot request deadline elapsed");
    return timeout;
}

task_t<void> request_instance_activation_t::run (
  const std::shared_ptr<channel_runtime_state_t> &state,
  const std::shared_ptr<runtime::spot_address_resolver_t> &resolver,
  channel_runtime_state_t::instance_spot_request_t activate,
  const spot_id_t &target,
  const spot_activation_intent_t &intent,
  std::optional<runtime::spot_address_t> address,
  const std::string &packet_name,
  const std::function<serialized_payload_t (serializer_registry_t &)> &encode_payload,
  std::chrono::steady_clock::time_point deadline,
  const std::map<std::string, std::string> &metadata,
  const request_receiver_t<encoded_payload_t> &receiver)
{
    runtime::protocol::wire_operation_id_t operation{};
    instance_spot_request_context_t request (deadline, operation);
    const auto admission = receiver.admitted->task ();
    auto flow_scope = runtime::flow_context_t::enter_current_or_create (
      flow_origin_t::application, detail::message_flow_tracer_t (state->dispatch).mode ());

    for (;;) {
        (void) request.remaining ();
        request.selected_run.reset ();
        try {
            auto pending =
              activate (target, intent, address, packet_name, encode_payload, request, metadata);
            auto accepted = pending.admitted ();
            detail::observe_task_terminal (
              accepted,
              [source = receiver.admitted] (const auto &terminal) { source->complete (terminal); });
            receiver.complete (
              result_t<encoded_payload_t>::success (detail::encoded_payload_from_raw (
                co_await detail::request_task_access_t::physical_reply (pending))));
            co_return;
        }
        catch (const framework_exception_t &error) {
            if (!admission.await_ready () || !detail::task_result_access_t::read (admission))
                throw;
            const auto decision = runtime::placement_refusal (detail::failure_code (error));
            if (decision == runtime::placement_refusal_t::terminal)
                throw;
            if (decision == runtime::placement_refusal_t::exclude_run) {
                if (!intent.instance || !request.selected_run
                    || (address && address->authority_owner_generation != 0))
                    throw;
                request.last_refusal = std::current_exception ();
                request.excluded_runs.emplace (request.selected_run->first.to_hex (),
                                               request.selected_run->second);
            } else if (request.selected_run) {
                request.moving_version = address ? address->store_version : std::string{};
                request.moving_run.emplace (request.selected_run->first.to_hex (),
                                            request.selected_run->second);
            }
        }
        resolver->invalidate_spot_address (target);
        (void) request.remaining ();
        address = co_await resolve_request_spot_address (state, resolver, target, true, deadline);
    }
}

void configure_app_instance_spot (
  app_state_t *_state,
  zlink_framework_options_t &options,
  channel_runtime_t &channel_runtime,
  std::vector<std::shared_ptr<mesh_node_builder_state_t>> &mesh_node_registrations,
  runtime::mesh_node_host_service_t &mesh_node_service,
  std::vector<std::weak_ptr<mesh_node_runtime_t>> &weak_mesh_nodes)
{
    auto provider = _state->services.build_provider ();
    auto &location_resolvers = provider.get_required<runtime::store_location_resolvers_t> ();
    auto location_keepalive =
      std::make_shared<instance_spot_location_keepalive_t> (instance_spot_location_keepalive_t{
        detail::service_scope_access_t::get_required_shared<runtime::store_location_resolvers_t> (
          provider),
        detail::service_scope_access_t::get_required_shared<runtime::live_location_reader_t> (
          provider),
        detail::service_scope_access_t::get_required_shared<location_repository_t> (provider),
        provider.get<location_store_t> ()
          ? detail::service_scope_access_t::resolve_shared<location_store_t> (provider)
          : nullptr});
    struct selected_instance_target_t
    {
        std::shared_ptr<detail::mesh_node_runtime_t> source;
        mesh_node_descriptor_t target;
        std::string stable_type;
    };
    auto select_instance_target =
      [weak_mesh_nodes, &mesh_node_service, &location_resolvers,
       location_keepalive] (spot_id_t spot_id, detail::spot_activation_intent_t intent,
                            std::optional<runtime::spot_address_t> cached_route = {},
                            const instance_spot_request_context_t *request = nullptr,
                            const runtime::protocol::instance_spot_activation_header_t *receiving =
                              nullptr) -> task_t<result_t<selected_instance_target_t>> {
        const bool ready = cached_route && cached_route->authority_owner_generation != 0;
        // A Ready route without an owner fence is the stored record of an owner that ended.
        const bool has_ended_record =
          cached_route && !cached_route->stable_type.empty ()
          && cached_route->authority_state == runtime::user_spot_authority_state_t::ready;
        std::shared_ptr<detail::mesh_node_runtime_t> source;
        if (ready || (cached_route && !cached_route->stable_type.empty ())) {
            if (!ready && intent.stable_type && *intent.stable_type != cached_route->stable_type)
                co_return result_t<selected_instance_target_t>::failure (
                  framework_error_kind_t::type_mismatch, "Instance Spot type does not match");
            const auto stored = std::find_if (
              weak_mesh_nodes.begin (), weak_mesh_nodes.end (), [&] (const auto &mesh) {
                  return detail::lock_runtime_owner (mesh)->mesh_name () == cached_route->mesh_name;
              });
            if (stored == weak_mesh_nodes.end ())
                co_return result_t<selected_instance_target_t>::failure (
                  ready ? framework_error_kind_t::not_configured
                        : framework_error_kind_t::not_found,
                  "Stored Instance Spot source Mesh is not configured");
            source = detail::lock_runtime_owner (*stored);
            if (ready) {
                mesh_node_descriptor_t target;
                target.rid = cached_route->node_rid;
                target.lifecycle_generation = cached_route->node_generation;
                target.mesh_name = cached_route->mesh_name;
                co_return result_t<selected_instance_target_t>::success (
                  {source, std::move (target), {}});
            }
            intent.stable_type = cached_route->stable_type;
        } else {
            auto selected = mesh_node_service.select_object_mesh (intent.mesh_name);
            if (!selected)
                co_return detail::propagate_failure<selected_instance_target_t> (
                  selected, "Instance Spot source Mesh selection failed");
            source = std::move (selected.value ());
        }
        std::vector<const mesh_node_descriptor_t *> candidates;
        std::vector<mesh_node_descriptor_t> visible_targets;
        auto listed = request ? co_await runtime::await_within_deadline (
                                  location_resolvers.list_live_mesh_nodes (source->mesh_name ()),
                                  request->deadline, "Instance Spot request deadline elapsed",
                                  location_keepalive)
                              : co_await runtime::await_result (
                                  location_resolvers.list_live_mesh_nodes (source->mesh_name ()));
        if (!listed.has_value ())
            co_return detail::propagate_failure<selected_instance_target_t> (
              listed, "Instance Spot target lookup failed");
        for (auto &descriptor : listed.value ()) {
            if (descriptor.state != framework_runtime_state_t::serving
                || descriptor.object_role != object_role_t::server)
                continue;
            visible_targets.push_back (std::move (descriptor));
        }
        std::set<std::string> stable_types;
        for (const auto &candidate : visible_targets)
            for (const auto &capability : candidate.object_capabilities)
                if (capability.object_kind == placement_object_kind_t::instance_spot
                    && (!intent.stable_type || capability.stable_type == *intent.stable_type))
                    stable_types.insert (capability.stable_type);
        if (stable_types.empty () && request && request->last_refusal)
            std::rethrow_exception (request->last_refusal);
        if (stable_types.empty ())
            co_return result_t<selected_instance_target_t>::failure (
              has_ended_record ? framework_error_kind_t::unavailable
                               : framework_error_kind_t::not_found,
              "No Instance Spot target provides the type");
        if (!intent.stable_type && stable_types.size () != 1)
            co_return result_t<selected_instance_target_t>::failure (
              framework_error_kind_t::invalid_operation,
              "Instance Spot stable type is required when the Mesh publishes multiple types");
        const auto stable_type = intent.stable_type ? *intent.stable_type : *stable_types.begin ();
        for (const auto &candidate : visible_targets) {
            if (receiving
                && (candidate.rid.to_bytes () != receiving->target.target_node_routing_id
                    || candidate.lifecycle_generation != receiving->target.target_node_generation))
                continue;
            if (candidate.placement_weight <= 0)
                continue;
            const auto capable = std::any_of (
              candidate.object_capabilities.begin (), candidate.object_capabilities.end (),
              [&] (const auto &capability) {
                  return capability.object_kind == placement_object_kind_t::instance_spot
                         && capability.stable_type == stable_type;
              });
            const auto typed = std::find_if (
              candidate.capacity.spot_types.begin (), candidate.capacity.spot_types.end (),
              [&] (const auto &capacity) {
                  return capacity.object_kind == placement_object_kind_t::instance_spot
                         && capacity.stable_type == stable_type;
              });
            // Location runtime §6.1: the target releases the ended record of this ID before it
            // reserves, so the slot that record holds on this candidate is counted as free.
            const std::uint64_t releasing =
              has_ended_record && cached_route->node_rid == candidate.rid ? 1 : 0;
            const auto full = [releasing] (const auto &usage) {
                return usage.limit > 0
                       && usage.active + usage.reserved
                            >= static_cast<std::uint64_t> (usage.limit) + releasing;
            };
            const auto spots_full = full (candidate.capacity.spots);
            const auto type_full =
              typed != candidate.capacity.spot_types.end () && full (typed->usage);
            if (request && !request->excluded_runs.empty ()
                && request->excluded_runs.contains (
                  {candidate.rid.to_hex (), candidate.lifecycle_generation}))
                continue;
            if (capable && !spots_full && !type_full)
                candidates.push_back (&candidate);
        }
        if (candidates.empty () && request && request->last_refusal)
            std::rethrow_exception (request->last_refusal);
        if (candidates.empty ())
            co_return result_t<selected_instance_target_t>::failure (
              framework_error_kind_t::unavailable, "No eligible Instance Spot target has capacity");
        const auto index = std::hash<std::string>{}(std::string (spot_id)) % candidates.size ();
        co_return result_t<selected_instance_target_t>::success (
          {source, *candidates[index], stable_type});
    };
    for (const auto &registration : mesh_node_registrations) {
        if (!registration->spot_state)
            continue;
        registration->spot_state->select_instance_spot_target =
          [select_instance_target] (runtime::protocol::instance_spot_activation_header_t original)
          -> task_t<result_t<runtime::protocol::instance_spot_activation_header_t>> {
            const detail::spot_activation_intent_t intent{.instance = true,
                                                          .stable_type =
                                                            original.target.stable_type,
                                                          .mesh_name = original.target.mesh_name};
            const auto selected = co_await select_instance_target (
              spot_id_t (original.target.spot_id), intent, {}, nullptr,
              original.target.authority_owner_generation == 0 ? &original : nullptr);
            if (!selected)
                co_return detail::propagate_failure<
                  runtime::protocol::instance_spot_activation_header_t> (
                  selected, "Instance Spot target selection failed");
            auto header = original;
            header.target.target_node_routing_id = selected.value ().target.rid.to_bytes ();
            header.target.target_node_generation = selected.value ().target.lifecycle_generation;
            header.target.mesh_name = selected.value ().target.mesh_name;
            header.target.stable_type = selected.value ().stable_type;
            header.target.descriptor_version =
              std::to_string (selected.value ().target.descriptor_revision);
            co_return result_t<runtime::protocol::instance_spot_activation_header_t>::success (
              std::move (header));
        };
    }
    auto make_activation = [] (const selected_instance_target_t &selected, const spot_id_t &spot_id,
                               bool request, bool has_metadata,
                               std::chrono::system_clock::time_point activation_deadline,
                               const detail::spot_activation_intent_t &intent,
                               const std::optional<runtime::spot_address_t> &cached_route,
                               runtime::protocol::wire_operation_id_t operation = {}) {
        const auto source_status = selected.source->status ();
        auto header = runtime::protocol::instance_spot_activation_header_t{
          {selected.target.rid.to_bytes (), selected.target.lifecycle_generation,
           std::string (spot_id), selected.target.mesh_name, selected.stable_type,
           std::to_string (selected.target.descriptor_revision),
           static_cast<std::uint64_t> (std::chrono::duration_cast<std::chrono::milliseconds> (
                                         activation_deadline.time_since_epoch ())
                                         .count ())},
          source_status.lifecycle_generation (),
          source_status.routing_id ().to_bytes (),
          std::nullopt,
          request,
          operation,
          0,
          has_metadata};
        if (cached_route && cached_route->authority_owner_generation != 0) {
            header.target.object_generation = cached_route->object_generation;
            header.target.authority_owner_generation = cached_route->authority_owner_generation;
            header.target.owner_id = cached_route->owner.owner_id;
            header.target.owner_lease_generation = cached_route->owner.lease_generation;
            header.target.store_version = cached_route->store_version;
            header.target.instance_intent = intent.instance;
            header.target.deadline_unix_ms = 0;
        }
        if (header.operation == runtime::protocol::wire_operation_id_t{}
            && (request || header.target.authority_owner_generation == 0)) {
            auto scope = static_cast<std::uint64_t> (
                           std::hash<std::string>{}(source_status.routing_id ().to_string ()))
                         ^ source_status.lifecycle_generation ();
            if (scope == 0)
                scope = source_status.lifecycle_generation () != 0
                          ? source_status.lifecycle_generation ()
                          : 1;
            header.operation = {scope, runtime::protocol::next_operation_sequence ()};
        }
        return header;
    };
    struct submit_instance_activation_t
    {
        static request_task_t<zlink::message_t>
        run (std::decay_t<decltype (select_instance_target)> select_instance_target,
             std::decay_t<decltype (make_activation)> make_activation,
             std::decay_t<decltype (&_state->serializers)> serializers,
             std::decay_t<decltype (options.dispatch_options ())> dispatch,
             detail::delay_owner_t &delays,
             runtime::spot_address_resolver_t &resolver,
             spot_id_t spot_id,
             detail::spot_activation_intent_t intent,
             std::optional<runtime::spot_address_t> cached_route,
             std::string packet_name,

             std::function<serialized_payload_t (serializer_registry_t &)> encode_payload,
             instance_spot_request_context_t &request,
             std::map<std::string, std::string> metadata,
             std::shared_ptr<instance_spot_location_keepalive_t> location_keepalive)
        {
            co_await await_instance_creation_authority (resolver, delays, spot_id, cached_route,
                                                        request.deadline, location_keepalive);
            const auto flow = runtime::flow_context_t::current ();
            auto selected =
              co_await select_instance_target (spot_id, intent, cached_route, &request);
            if (!selected)
                co_return detail::propagate_failure<zlink::message_t> (
                  selected, "Instance Spot target selection failed");
            if (request.moving_run
                && request.moving_run->first == selected.value ().target.rid.to_hex ()
                && request.moving_run->second == selected.value ().target.lifecycle_generation
                && request.moving_version == (cached_route ? cached_route->store_version : "")) {
                co_await detail::delay (delays, std::min (runtime::creation_authority_poll_interval,
                                                          request.remaining ()));
                (void) request.remaining ();
                resolver.invalidate_spot_address (spot_id);
                auto refreshed = co_await runtime::await_within_deadline (
                  resolver.resolve_spot_address ({}, std::string (spot_id), true), request.deadline,
                  "Instance Spot request deadline elapsed", location_keepalive);
                if (!refreshed)
                    co_return detail::propagate_failure<zlink::message_t> (
                      refreshed, "Instance Spot authority refresh failed");
                cached_route = std::move (refreshed.value ());
                co_await await_instance_creation_authority (resolver, delays, spot_id, cached_route,
                                                            request.deadline, location_keepalive);
                selected =
                  co_await select_instance_target (spot_id, intent, cached_route, &request);
                if (!selected)
                    co_return detail::propagate_failure<zlink::message_t> (
                      selected, "Instance Spot target selection after authority refresh failed");
            }
            request.moving_run.reset ();
            const auto &destination = selected.value ().target;
            request.selected_run.emplace (destination.rid, destination.lifecycle_generation);
            auto header = make_activation (selected.value (), spot_id, true, !metadata.empty (),
                                           request.activation_deadline, intent, cached_route,
                                           request.operation);
            request.operation = header.operation;
            auto serialized = encode_payload (*serializers);
            auto application_payload = runtime::messaging::encode_instance_spot_application (
              {.kind = runtime::messaging::message_kind_t::request,
               .message_name = packet_name,
               .content_type = serialized.content_type,
               .deadline = runtime::messaging::format_utc_deadline (request.activation_deadline)},
              detail::encoded_payload_to_raw (std::move (serialized.payload)));
            const auto trace_context = make_instance_spot_activation_trace_context (
              detail::message_flow_tracer_t (dispatch).enabled_for (
                message_flow_outcome_t::reply_received, message_flow_result_t::failed),
              packet_name, selected.value ().target.mesh_name, selected.value ().target.rid,
              spot_id, header);
            if (trace_context) {
                trace_instance_spot_activation (dispatch, flow, message_flow_outcome_t::sent,
                                                dispatch_message_kind_t::request, *trace_context);
            }
            auto completion = std::make_shared<task_completion_source_t<zlink::message_t>> ();
            auto output = completion->task ();
            // Submission owns source admission, including when a reply arrives first.
            const auto submitted =
              co_await selected.value ().source->activate_instance_spot_remote (
                selected.value ().target.rid, std::move (header),
                metadata.empty () ? std::optional<std::map<std::string, std::string>>{}
                                  : std::make_optional (std::move (metadata)),
                std::move (application_payload), request.remaining (),
                [completion, dispatch, flow, trace_context,
                 expected_reply = runtime::admission_queue::reply_packet_name (packet_name)] (
                  runtime::foundation::operation_terminal_t terminal,
                  runtime::protocol::reply_header_t reply,
                  std::optional<runtime::protocol::application_payload_t> application_reply) {
                    if (terminal != runtime::foundation::operation_terminal_t::completed) {
                        auto failure = result_t<zlink::message_t>::failure (
                          runtime::user_spot_terminal::map_user_spot_operation_failure (terminal,
                                                                                        {}, true),
                          "Instance Spot activation transport did not complete");
                        const auto error = failure.exception ();
                        if (completion->complete (std::move (failure)) && trace_context) {
                            trace_instance_spot_activation (
                              dispatch, flow, message_flow_outcome_t::reply_received,
                              dispatch_message_kind_t::request, *trace_context,
                              message_flow_result_t::failed, message_flow_reason_t::stale_target,
                              error);
                        }
                        return;
                    }
                    if (reply.terminal_result != wire_pb::REQUEST_TERMINAL_RESULT_OK) {
                        auto failure = detail::result_access_t::failure<zlink::message_t> (
                          runtime::messaging::request_failure_mapper_t{}.reply_header_exception (
                            reply.terminal_result, reply.failure_code,
                            "Instance Spot activation request"));
                        const auto error = failure.exception ();
                        if (completion->complete (std::move (failure)) && trace_context) {
                            trace_instance_spot_activation (
                              dispatch, flow, message_flow_outcome_t::reply_received,
                              dispatch_message_kind_t::request, *trace_context,
                              message_flow_result_t::failed,
                              message_flow_reason_t::activation_rejected, error);
                        }
                        return;
                    }
                    auto decoded =
                      application_reply
                        ? runtime::messaging::decode_instance_spot_application (
                            *application_reply, runtime::messaging::message_kind_t::response)
                        : result_t<runtime::messaging::instance_spot_application_t>::failure (
                            framework_error_kind_t::protocol_error,
                            "Instance Spot activation reply is missing");
                    if (!decoded
                        || (expected_reply
                            && decoded.value ().header.message_name != *expected_reply)) {
                        auto failure = decoded
                                         ? result_t<zlink::message_t>::failure (
                                             framework_error_kind_t::protocol_error,
                                             "Invalid Instance Spot activation reply envelope")
                                         : detail::result_access_t::failure<zlink::message_t> (
                                             decoded.exception ());
                        const auto error = failure.exception ();
                        if (completion->complete (std::move (failure)) && trace_context) {
                            trace_instance_spot_activation (
                              dispatch, flow, message_flow_outcome_t::reply_received,
                              dispatch_message_kind_t::request, *trace_context,
                              message_flow_result_t::failed,
                              message_flow_reason_t::activation_rejected, error);
                        }
                        return;
                    }
                    if (trace_context) {
                        trace_instance_spot_activation (
                          dispatch, flow, message_flow_outcome_t::reply_received,
                          dispatch_message_kind_t::response, *trace_context);
                    }
                    completion->complete (
                      result_t<zlink::message_t>::success (std::move (decoded.value ().body)));
                });
            if (!submitted) {
                auto failure = result_t<zlink::message_t>::failure (
                  framework_error_kind_t::unavailable, "Instance Spot activation was not admitted");
                const auto error = failure.exception ();
                if (completion->complete (std::move (failure)) && trace_context) {
                    trace_instance_spot_activation (
                      dispatch, flow, message_flow_outcome_t::reply_received,
                      dispatch_message_kind_t::request, *trace_context,
                      message_flow_result_t::failed, message_flow_reason_t::stale_target, error);
                }
            }
            if (submitted)
                co_await detail::request_admitted_t{};
            co_return co_await output;
        }
    };
    struct send_instance_activation_t
    {
        static task_t<result_t<void>>
        run (std::decay_t<decltype (select_instance_target)> select_instance_target,
             std::decay_t<decltype (make_activation)> make_activation,
             std::decay_t<decltype (&_state->serializers)> serializers,
             std::decay_t<decltype (options.dispatch_options ())> dispatch,
             detail::delay_owner_t &delays,
             runtime::spot_address_resolver_t &resolver,
             spot_id_t spot_id,
             detail::spot_activation_intent_t intent,
             std::optional<runtime::spot_address_t> cached_route,
             std::string packet_name,
             std::function<serialized_payload_t (serializer_registry_t &)> encode_payload,
             std::map<std::string, std::string> metadata,
             std::chrono::system_clock::time_point started_at)
        {
            auto selected = co_await select_instance_target (spot_id, intent, cached_route);
            if (!selected)
                co_return detail::propagate_failure<void> (selected,
                                                           "Instance Spot target selection failed");
            const auto activation_deadline =
              started_at + selected.value ().source->default_request_timeout ();
            const auto original_route = cached_route;
            co_await await_instance_creation_authority (resolver, delays, spot_id, cached_route,
                                                        std::nullopt);
            const auto route_changed =
              original_route.has_value () != cached_route.has_value ()
              || (original_route && cached_route
                  && (original_route->store_version != cached_route->store_version
                      || original_route->authority_state != cached_route->authority_state
                      || original_route->node_rid != cached_route->node_rid
                      || original_route->node_generation != cached_route->node_generation));
            if (route_changed) {
                selected = co_await select_instance_target (spot_id, intent, cached_route);
                if (!selected)
                    co_return detail::propagate_failure<void> (
                      selected, "Instance Spot target selection failed");
            }
            auto flow_scope = runtime::flow_context_t::enter_current_or_create (
              flow_origin_t::application, detail::message_flow_tracer_t (dispatch).mode ());
            const auto flow = runtime::flow_context_t::current ();
            auto header = make_activation (selected.value (), spot_id, false, !metadata.empty (),
                                           activation_deadline, intent, cached_route);
            auto serialized = encode_payload (*serializers);
            auto application_payload = runtime::messaging::encode_instance_spot_application (
              {.kind = runtime::messaging::message_kind_t::command,
               .message_name = packet_name,
               .content_type = serialized.content_type},
              detail::encoded_payload_to_raw (std::move (serialized.payload)));
            const auto trace_context = make_instance_spot_activation_trace_context (
              detail::message_flow_tracer_t (dispatch).enabled_for (
                message_flow_outcome_t::dropped),
              packet_name, selected.value ().target.mesh_name, selected.value ().target.rid,
              spot_id, header);
            if (trace_context) {
                trace_instance_spot_activation (dispatch, flow, message_flow_outcome_t::sent,
                                                dispatch_message_kind_t::send, *trace_context);
            }
            const auto submitted =
              co_await selected.value ().source->send_instance_spot_activation_remote (
                selected.value ().target.rid, std::move (header),
                metadata.empty () ? std::optional<std::map<std::string, std::string>>{}
                                  : std::make_optional (std::move (metadata)),
                std::move (application_payload));
            if (submitted)
                co_return result_t<void>::success ();
            auto failure = result_t<void>::failure (framework_error_kind_t::unavailable,
                                                    "Instance Spot activation was not admitted");
            if (trace_context) {
                trace_instance_spot_activation (
                  dispatch, flow, message_flow_outcome_t::dropped, dispatch_message_kind_t::send,
                  *trace_context, message_flow_result_t::failed,
                  message_flow_reason_t::stale_target, failure.exception ());
            }
            co_return failure;
        }
    };
    channel_runtime.bind_instance_spot_activator (
      [select_instance_target, make_activation, serializers = &_state->serializers,
       dispatch = options.dispatch_options (),
       delays = &provider.get_required<detail::delay_owner_t> (), resolver = &location_resolvers] (
        const spot_id_t &spot_id, const detail::spot_activation_intent_t &intent,
        const std::optional<runtime::spot_address_t> &cached_route, const std::string &packet_name,
        std::type_index,
        std::function<serialized_payload_t (serializer_registry_t &)> encode_payload,
        const std::map<std::string, std::string> &metadata,
        std::chrono::system_clock::time_point started_at) -> task_t<result_t<void>> {
          return send_instance_activation_t::run (select_instance_target, make_activation,
                                                  serializers, dispatch, *delays, *resolver,
                                                  spot_id, intent, cached_route, packet_name,
                                                  std::move (encode_payload), metadata, started_at);
      },
      [select_instance_target, make_activation, serializers = &_state->serializers,
       dispatch = options.dispatch_options (),
       delays = &provider.get_required<detail::delay_owner_t> (), resolver = &location_resolvers,
       location_keepalive] (
        const spot_id_t &spot_id, const detail::spot_activation_intent_t &intent,
        const std::optional<runtime::spot_address_t> &cached_route, std::string packet_name,
        std::function<serialized_payload_t (serializer_registry_t &)> encode_payload,
        instance_spot_request_context_t &request,
        std::map<std::string, std::string> metadata) -> request_task_t<zlink::message_t> {
          return submit_instance_activation_t::run (
            select_instance_target, make_activation, serializers, dispatch, *delays, *resolver,
            spot_id, intent, cached_route, std::move (packet_name), std::move (encode_payload),
            request, std::move (metadata), location_keepalive);
      });
}

} // namespace zlink::framework::detail
