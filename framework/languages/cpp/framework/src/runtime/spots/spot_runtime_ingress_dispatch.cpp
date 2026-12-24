/* SPDX-License-Identifier: Elastic-2.0 */

#include "spot_runtime_ingress_internal.hpp"

namespace zlink::framework::detail
{

task_t<zlink::message_t>
spot_node_runtime_t::notify_actor_disconnected_erased (void *instance,
                                                       std::type_index actor_type,
                                                       actor_gateway_runtime_t gateway,
                                                       zlink::message_t body) const
{
    const auto state_owner = _state;
    struct disconnect_plan_t
    {
        actor_ref_t actor;
        std::shared_ptr<spot_context_state_t> context_state;
        std::shared_ptr<void> spot_instance;
        std::shared_ptr<void> actor_instance;
        std::function<task_t<void> (void *, void *)> disconnect_callback;
    };
    // Resolve the invoked instance through the existing node index. Ordinary
    // ingress, saved-work replay and direct handler invocation share this owner.
    auto planned =
      co_await state_owner->lane.run_task ([&] () -> result_t<std::optional<disconnect_plan_t>> {
          const auto indexed = state_owner->actor_instance_index.find (instance);
          if (indexed == state_owner->actor_instance_index.end ())
              return result_t<std::optional<disconnect_plan_t>>::failure (
                framework_error_kind_t::not_found, "actor instance is not registered");
          const auto key = indexed->second.first + ":" + indexed->second.second;
          const auto actor = state_owner->actor_instances.find (key);
          const auto generation = state_owner->actor_generations.find (key);
          if (actor == state_owner->actor_instances.end () || actor->second.get () != instance
              || generation == state_owner->actor_generations.end ())
              return result_t<std::optional<disconnect_plan_t>>::failure (
                framework_error_kind_t::not_found, "actor instance is not registered");
          const auto location = state_owner->actor_spot_ids.find (key);
          if (location == state_owner->actor_spot_ids.end ())
              return result_t<std::optional<disconnect_plan_t>>::success (std::nullopt);
          const auto context =
            state_owner->spot_contexts_by_id.find (std::string (location->second));
          if (context == state_owner->spot_contexts_by_id.end () || !context->second._state
              || !context->second._state->spot_instance)
              return result_t<std::optional<disconnect_plan_t>>::success (std::nullopt);
          const auto context_state = context->second._state;
          const auto admission = context_state->actor_admissions.find (actor_type);
          if (admission == context_state->actor_admissions.end ()
              || !admission->second.on_disconnect_actor)
              return result_t<std::optional<disconnect_plan_t>>::success (std::nullopt);
          return result_t<std::optional<disconnect_plan_t>>::success (disconnect_plan_t{
            actor_ref_access_t::make (context_state->node_rid, indexed->second.first,
                                      indexed->second.second, generation->second),
            context_state, context_state->spot_instance, actor->second,
            admission->second.on_disconnect_actor});
      });
    if (!planned)
        co_return detail::propagate_failure<zlink::message_t> (
          planned, "actor disconnect state admission failed");
    if (!planned.value ())
        co_return zlink::message_t{};
    auto plan = std::move (*planned.value ());
    runtime::protocol::session_disconnected_identity_t identity;
    try {
        identity = runtime::protocol::decode_session_disconnected (body.to_bytes ());
    }
    catch (const runtime::protocol::service_wire_error_t &error) {
        detail::dispatch_error_reporter_t (state_owner->dispatch).report_lazy ([&] {
            return message_dispatch_error_event_t{
              .surface = dispatch_error_surface_t::spot_actor,
              // This notification is dropped with a successful reply (binding §7).
              .message_kind = dispatch_message_kind_t::actor_send,
              .reason = dispatch_error_reason_t::invalid_frame,
              .action = dispatch_error_action_t::drop,
              .packet_name = runtime::protocol::session_disconnected_packet_name,
              .actor_id = std::string (plan.actor.actor_id ().value ()),
              .exception = std::make_exception_ptr (
                framework_exception_t (framework_error_kind_t::protocol_error, error.what ()))};
        });
        co_return zlink::message_t{};
    }
    const auto current = co_await gateway.bound_session_route_async (plan.actor);
    if (current
        && (current->node_rid.to_bytes () != identity.session_owner_node_rid
            || current->node_generation != identity.session_owner_node_generation
            || current->binding_generation != identity.binding_generation))
        co_return zlink::message_t{};
    const auto key = actor_key (plan.actor);
    co_await plan.context_state->run_serial_task (
      "spot-lifecycle-disconnect",
      [key, context_state = plan.context_state, spot_instance = plan.spot_instance,
       actor_instance = plan.actor_instance, disconnect_callback = plan.disconnect_callback] {
          runtime::actor_execution_scope_t actor_execution (key,
                                                            std::string (context_state->spot_id));
          return disconnect_callback (spot_instance.get (), actor_instance.get ());
      });
    co_return zlink::message_t{};
}

namespace
{

template <typename TTarget>
task_t<void> run_actor_handler_turn_task (
  TTarget target,
  std::function<task_t<result_t<bool>> (actor_t &, std::stop_token)> work,
  std::stop_token cancellation,
  std::shared_ptr<std::optional<result_t<bool>>> outcome,
  std::string actor_key)
{
    runtime::actor_execution_scope_t actor_scope (std::move (actor_key), target.context->spot_id);
    target.context->enter_callback ();
    try {
        outcome->emplace (co_await work (*target.actor, cancellation));
    }
    catch (...) {
        outcome->emplace (detail::current_exception_result<bool> ());
    }
    target.context->leave_callback ();
    co_return;
}

} // namespace

task_t<result_t<bool>> spot_node_runtime_t::run_actor_turn (
  actor_ref_t actor_ref,
  std::function<task_t<result_t<bool>> (actor_t &, std::stop_token)> work,
  std::stop_token cancellation)
{
    if (!work)
        co_return result_t<bool>::failure (framework_error_kind_t::protocol_error,
                                           "Actor handler-turn work must not be empty");
    const auto state = _state;
    struct actor_turn_target_t
    {
        std::shared_ptr<void> instance;
        actor_t *actor = nullptr;
        std::shared_ptr<spot_context_state_t> context;
        actor_ref_t actor_ref;
        spot_serial_executor_t::actor_executor_ptr_t actor_executor;
    };
    auto target = co_await state->lane.run_task (
      [state, actor_ref = std::move (actor_ref)] () mutable -> std::optional<actor_turn_target_t> {
          auto actor_type =
            std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor_ref));
          if (actor_type.empty ()) {
              const auto type =
                state->actor_types_by_id.find (std::string (actor_ref.actor_id ().value ()));
              if (type == state->actor_types_by_id.end ())
                  return std::nullopt;
              actor_type = type->second;
              actor_ref = ::zlink::framework::detail::actor_ref_access_t::with_actor_type (
                actor_ref, actor_type);
          }
          const auto key = actor_key (actor_ref);
          if (state->destroying_actors.contains (key))
              return std::nullopt;
          const auto factory = state->actor_factories.find (actor_type);
          const auto instance = state->actor_instances.find (key);
          const auto membership = state->actor_spot_ids.find (key);
          if (factory == state->actor_factories.end () || !factory->second.as_actor
              || instance == state->actor_instances.end () || !instance->second
              || membership == state->actor_spot_ids.end ())
              return std::nullopt;
          const auto context = state->spot_contexts_by_id.find (std::string (membership->second));
          if (context == state->spot_contexts_by_id.end () || !context->second._state)
              return std::nullopt;
          const auto coordinator = context->second._state->spot_serial_executor;
          return actor_turn_target_t{instance->second,
                                     factory->second.as_actor (instance->second.get ()),
                                     context->second._state, std::move (actor_ref),
                                     coordinator ? coordinator->actor_executor (key) : nullptr};
      });
    if (!target || !target->actor || !target->context)
        co_return result_t<bool>::failure (framework_error_kind_t::not_found,
                                           "Actor handler-turn target is not registered");

    const auto actor_context = target->context;
    if (!actor_context->admit ())
        co_return detail::result_access_t::failure<bool> (actor_context->admission_error ());
    const auto executor = actor_context->spot_serial_executor;
    if (!executor)
        co_return result_t<bool>::failure (framework_error_kind_t::not_found,
                                           "Actor handler-turn executor is unavailable");
    const auto key = actor_key (target->actor_ref);
    const auto actor_executor = std::move (target->actor_executor);
    auto outcome = std::make_shared<std::optional<result_t<bool>>> ();
    auto completion = std::make_shared<task_completion_source_t<void>> ();
    const auto submitted = executor->execute_actor_lifecycle (
      actor_executor, "actor-handler-turn",
      [target = std::move (*target), work = std::move (work), cancellation, outcome, completion,
       key] (auto complete) mutable {
          callback_context_scope_t callback_scope (target.context.get ());
          auto running = std::make_shared<task_t<void>> (run_actor_handler_turn_task (
            std::move (target), std::move (work), cancellation, outcome, std::move (key)));
          detail::observe_task_completion (
            *running, [running, complete, completion] (const result_t<void> &result) mutable {
                complete ([result, completion] {
                    completion->complete (result);
                    result.value ();
                });
            });
      },
      [completion] {
          completion->complete (result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                         "Actor handler-turn gate is closed"));
      });
    if (!submitted)
        co_return result_t<bool>::failure (framework_error_kind_t::shutting_down,
                                           "Actor handler-turn queue is closed");
    try {
        co_await completion->task ();
    }
    catch (...) {
        co_return detail::current_exception_result<bool> ();
    }
    if (!*outcome)
        co_return result_t<bool>::failure (framework_error_kind_t::internal_failure,
                                           "Actor handler turn completed without a result");
    co_return std::move (**outcome);
}

bool spot_node_runtime_t::matches_actor_message_follow_source (
  const actor_ref_t &actor_ref, const runtime::protocol::actor_route_fence_t &source_fence) const
{
    return _state->actor_transfer_coordinator->matches_message_follow_source (actor_key (actor_ref),
                                                                              source_fence);
}

result_t<std::optional<actor_message_follow_target_t>>
spot_node_runtime_t::try_acquire_actor_message_follow (
  const actor_ref_t &actor_ref,
  std::size_t payload_bytes,
  std::size_t hop_count,
  const runtime::protocol::actor_route_fence_t &source_fence)
{
    return _state->actor_transfer_coordinator->try_acquire_message_follow (
      actor_key (actor_ref), actor_ref.object_generation (), payload_bytes, hop_count,
      source_fence);
}

void spot_node_runtime_t::release_actor_message_follow (
  const actor_ref_t &actor_ref,
  const runtime::protocol::actor_route_fence_t &source_fence,
  std::size_t payload_bytes) noexcept
{
    _state->actor_transfer_coordinator->release_message_follow (actor_key (actor_ref), source_fence,
                                                                payload_bytes);
}

bool spot_node_runtime_t::try_begin_actor_message_follow_notification (
  const actor_ref_t &actor_ref,
  const runtime::protocol::actor_route_fence_t &source_fence,
  const runtime::protocol::actor_route_fence_t &target_fence)
{
    return _state->actor_transfer_coordinator->try_begin_message_follow_notification (
      actor_key (actor_ref), source_fence, target_fence);
}

bool spot_node_runtime_t::complete_actor_message_follow_notification (
  const actor_ref_t &actor_ref,
  const runtime::protocol::actor_route_fence_t &source_fence,
  const runtime::protocol::actor_route_fence_t &target_fence,
  bool transport_accepted)
{
    return _state->actor_transfer_coordinator->complete_message_follow_notification (
      actor_key (actor_ref), source_fence, target_fence, transport_accepted);
}

std::optional<std::string> spot_node_runtime_t::actor_route_transport_name () const
{
    return _state->lane
      .run ([&] () -> std::optional<std::string> {
          if (_state->snapshot.spot_route_channel_name
              && !_state->snapshot.spot_route_channel_name->empty ()) {
              return _state->snapshot.spot_route_channel_name;
          }
          if (_state->snapshot.accepted_route_channels.size () == 1) {
              return _state->snapshot.accepted_route_channels.front ().channel_name;
          }
          if (_state->snapshot.discovery_channel_name
              && !_state->snapshot.discovery_channel_name->empty ()) {
              return _state->snapshot.discovery_channel_name;
          }
          return std::nullopt;
      })
      .get ();
}

result_t<std::optional<task_t<zlink::message_t>>> spot_node_runtime_t::dispatch_subscription (
  const spot_context_t &context,
  std::string topic,
  std::vector<zlink::message_t> parts,
  service_provider_t &services,
  serializer_registry_t &serializers,
  runtime::handler_entry_t before_application_handler,
  std::function<void ()> transfer_owner_reservation,
  std::size_t transferred_owner_byte_cost,
  const runtime::host::receive_record_t *multicast,
  std::function<void ()> on_application_export,
  bool returned,
  std::shared_ptr<runtime::serial_application_record_t> *refused) const
{
    using submission_t = std::optional<task_t<zlink::message_t>>;
    if (!context._state || !context._state->spot_instance) {
        return result_t<submission_t>::failure (framework_error_kind_t::not_found,
                                                "spot context is not registered");
    }
    if (parts.empty ()) {
        return result_t<submission_t>::failure (framework_error_kind_t::protocol_error,
                                                "spot subscription frame is empty");
    }
    /* Fan-out wire envelope (flow-correlation §4.1): the decoded header
     * carries the publisher's flow pair, so every subscriber line — including
     * skip/drop lines — shares the tree's flow id. The frame is either the
     * framework's self-delimited single part (['Z''L''F''E'][u32 BE
     * header_len][header JSON][body]), a true two-part envelope from a
     * parts-preserving wire, or a bare payload from a non-framework publisher
     * (dispatched without a flow pair). */
    const runtime::messaging::envelope_codec_t codec;
    /* flow-correlation §4: at Off the publisher's flow pair is neither
     * validated nor materialized from the fan-out envelope. */
    const bool capture_flow = detail::message_flow_tracer_t (_state->dispatch).flow_tracing ();
    zlink::message_t body = parts.front ();
    std::optional<std::string> flow_id;
    std::optional<flow_origin_t> flow_origin;
    std::optional<std::string> packet_name;
    std::string channel_name;
    std::string content_type = runtime::messaging::envelope_codec_t::default_content_type;
    bool report_decode_failure = false;
    if (parts.size () >= 2) {
        const runtime::messaging::message_parts_t envelope_parts{std::vector (parts)};
        auto header = codec.decode_header (envelope_parts, capture_flow);
        auto decoded_body = codec.decode_body (envelope_parts);
        if (header && decoded_body) {
            body = decoded_body.value ();
            flow_id = header.value ().flow_id;
            flow_origin = header.value ().flow_origin;
            content_type = header.value ().content_type;
            channel_name = std::move (header.value ().channel_name);
            if (!header.value ().message_name.empty ()) {
                packet_name = header.value ().message_name;
            }
        } else {
            report_decode_failure = true;
        }
    } else {
        const auto &frame = parts.front ();
        const auto bytes = frame.to_bytes ();
        const bool framed = bytes.size () >= 8 && bytes[0] == static_cast<std::uint8_t> ('Z')
                            && bytes[1] == static_cast<std::uint8_t> ('L')
                            && bytes[2] == static_cast<std::uint8_t> ('F')
                            && bytes[3] == static_cast<std::uint8_t> ('E');
        if (framed) {
            /* The 'ZLFE' prefix is reserved by the fanout wire contract for
             * framework frames — a raw publisher whose payload begins with
             * it is out of contract (CPP-FANOUT-WIRE-001 tracks the final
             * cross-language wire). On a magic match any failure past this
             * point drops the message instead of handing a corrupted body
             * to the application handler. header_size is compared against
             * the remainder (never added to the prefix width) so an
             * adversarial length cannot wrap std::size_t. */
            const std::size_t header_size = (static_cast<std::size_t> (bytes[4]) << 24)
                                            | (static_cast<std::size_t> (bytes[5]) << 16)
                                            | (static_cast<std::size_t> (bytes[6]) << 8)
                                            | static_cast<std::size_t> (bytes[7]);
            report_decode_failure = true;
            if (header_size > 0 && header_size <= bytes.size () - 8) {
                auto header = codec.decode_header (
                  zlink::message_t::from (std::vector<std::uint8_t> (
                    bytes.begin () + 8,
                    bytes.begin () + 8 + static_cast<std::ptrdiff_t> (header_size))),
                  capture_flow);
                if (header) {
                    body = zlink::message_t::from (std::vector<std::uint8_t> (
                      bytes.begin () + 8 + static_cast<std::ptrdiff_t> (header_size),
                      bytes.end ()));
                    flow_id = header.value ().flow_id;
                    flow_origin = header.value ().flow_origin;
                    content_type = header.value ().content_type;
                    channel_name = std::move (header.value ().channel_name);
                    if (!header.value ().message_name.empty ()) {
                        packet_name = header.value ().message_name;
                    }
                    report_decode_failure = false;
                }
            }
        }
    }
    if (report_decode_failure) {
        return result_t<submission_t>::success (std::nullopt);
    }
    if (multicast)
        channel_name = multicast->channel_name;
    const auto diagnostics_mode = detail::message_flow_tracer_t (_state->dispatch).mode ();
    auto flow_scope = runtime::flow_context_t::enter (
      std::move (flow_id), flow_origin, diagnostics_mode, flow_origin_t::inbound, std::nullopt);
    const auto &message = body;
    const auto registry = spot_handler_registry_t (context._state);
    const auto handler_found =
      packet_name
      && registry.find_handler (spot_handler_kind_t::subscription, *packet_name, topic,
                                std::type_index (typeid (void)), channel_name);
    if (!handler_found) {
        report_spot_dispatch_error (
          _state, dispatch_error_surface_t::spot_route, dispatch_message_kind_t::send,
          dispatch_error_reason_t::handler_missing, dispatch_error_action_t::drop, packet_name,
          topic, std::string (context._state->spot_id));
        return result_t<submission_t>::success (std::nullopt);
    }
    spot_inbound_message_t inbound{.received_at = multicast != nullptr
                                                    ? multicast->received_at
                                                    : std::chrono::system_clock::now ()};
    inbound.content_type = std::move (content_type);
    inbound.channel_name = std::move (channel_name);
    if (multicast && multicast->metadata)
        inbound.values = *multicast->metadata;
    auto record = multicast ? multicast->application_record
                            : std::shared_ptr<runtime::serial_application_record_t>{};
    // A publish that a relocation returned keeps its first admission (Host relocation §14).
    std::function<void ()> admission_terminal;
    if (returned) {
        if (!context._state->admit (true, nullptr, {}, true))
            return detail::result_access_t::failure<submission_t> (
              context._state->admission_error ());
        // The claim also ends when no queue takes the publish.
        admission_terminal = [claim =
                                std::shared_ptr<void> (nullptr, [state = context._state] (void *) {
                                    state->leave_callback ();
                                })] () mutable { claim.reset (); };
    }
    spot_publish_t publish{std::move (topic), std::move (parts), {}};
    const bool relocatable = refused && !record;
    auto submission = registry.invoke_erased (
      std::move (before_application_handler), spot_handler_kind_t::subscription, *packet_name,
      publish.topic, std::type_index (typeid (void)), context._state->spot_instance.get (), nullptr,
      services, serializers, message, std::move (inbound), true, {}, {}, {},
      spot_handler_registry_t::actor_queue_dispatch_t::acquire, {},
      std::move (transfer_owner_reservation), transferred_owner_byte_cost,
      std::move (admission_terminal), {}, {}, std::move (record), std::move (on_application_export),
      {}, relocatable ? &publish : nullptr);
    if (relocatable)
        *refused = std::move (publish.refused);
    return result_t<submission_t>::success (std::move (submission));
}

} // namespace zlink::framework::detail
