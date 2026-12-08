/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/relocation_envelope_codec.hpp"

#include "service_wire_pilot_codec.hpp"

#include <algorithm>
#include <set>
#include <string_view>
#include <tuple>
#include <utility>

namespace zlink::framework::runtime::protocol
{
namespace
{

using generated_envelope_t = service_wire_pilot_relocation_envelope_v1;
using generated_object_t = service_wire_pilot_relocation_object_identity;
using generated_object_kind_t = service_wire_pilot_relocation_object_kind;

generated_object_t to_generated (const relocation_object_t &object)
{
    generated_object_t result;
    result.object_generation = object.object_generation;
    result.expected_authority_owner_generation = object.expected_authority_owner_generation;
    switch (object.kind) {
        case relocation_object_kind_t::actor:
            result.kind = generated_object_kind_t::actor;
            result.primary_id = object.object_id;
            break;
        case relocation_object_kind_t::user_spot:
            result.kind = generated_object_kind_t::user_spot;
            result.spot_id = object.object_id;
            break;
        case relocation_object_kind_t::instance_spot:
            result.kind = generated_object_kind_t::instance_spot;
            result.primary_id = object.stable_type;
            result.spot_id = object.object_id;
            break;
        default:
            throw service_wire_error_t ("relocation envelope object kind is invalid");
    }
    return result;
}

relocation_object_t from_generated (const generated_object_t &object)
{
    relocation_object_t result;
    result.object_generation = object.object_generation;
    result.expected_authority_owner_generation = object.expected_authority_owner_generation;
    switch (object.kind) {
        case generated_object_kind_t::actor:
            result.kind = relocation_object_kind_t::actor;
            result.object_id = object.primary_id;
            break;
        case generated_object_kind_t::user_spot:
            result.kind = relocation_object_kind_t::user_spot;
            result.object_id = object.spot_id;
            break;
        case generated_object_kind_t::instance_spot:
            result.kind = relocation_object_kind_t::instance_spot;
            result.stable_type = object.primary_id;
            result.object_id = object.spot_id;
            break;
        default:
            throw service_wire_error_t ("relocation envelope object kind is invalid");
    }
    return result;
}

generated_envelope_t to_generated (const relocation_envelope_t &envelope)
{
    generated_envelope_t result;
    result.relocation_high = envelope.relocation.high;
    result.relocation_low = envelope.relocation.low;
    result.object = to_generated (envelope.object);
    result.application_version = envelope.application_version;
    result.application_states.reserve (envelope.application_states.size ());
    for (const auto &state : envelope.application_states) {
        result.application_states.push_back ({state.participant_id, state.has_state, state.state});
    }
    result.saved_work.reserve (envelope.saved_work.size ());
    for (const auto &work : envelope.saved_work) {
        result.saved_work.push_back (
          {work.participant_id, work.order, encode_frozen_record (work.record)});
    }
    result.timer_registrations.reserve (envelope.timer_registrations.size ());
    for (const auto &timer : envelope.timer_registrations) {
        result.timer_registrations.push_back (
          {timer.participant_id, timer.name, timer.handler_type, timer.period_milliseconds,
           timer.overrun_policy, timer.max_catch_up_ticks, timer.stop_on_unhandled_exception,
           timer.last_completed_delivery_index, timer.last_completed_scheduled_index,
           timer.next_scheduled_at_unix_milliseconds});
    }
    result.pending_timer_ticks.reserve (envelope.pending_timer_ticks.size ());
    for (const auto &tick : envelope.pending_timer_ticks) {
        result.pending_timer_ticks.push_back (
          {tick.participant_id, tick.order, tick.timer_name, tick.delivery_index,
           tick.scheduled_index, tick.scheduled_at_unix_milliseconds, tick.skipped_ticks});
    }
    for (const auto &binding : envelope.session_bindings)
        result.session_bindings.push_back ({binding.participant_id, binding.session_owner_node_rid,
                                            binding.session_owner_node_generation,
                                            binding.session_owner_id,
                                            binding.session_owner_lease_generation,
                                            binding.session_rid, binding.binding_generation});
    return result;
}

relocation_envelope_t from_generated (const generated_envelope_t &envelope)
{
    relocation_envelope_t result;
    result.relocation = {envelope.relocation_high, envelope.relocation_low};
    result.object = from_generated (envelope.object);
    result.application_version = envelope.application_version;
    result.application_states.reserve (envelope.application_states.size ());
    for (const auto &state : envelope.application_states) {
        result.application_states.push_back (
          {state.participant_id, state.has_state, state.payload});
    }
    result.saved_work.reserve (envelope.saved_work.size ());
    for (const auto &work : envelope.saved_work) {
        result.saved_work.push_back (
          {work.participant_id, work.order, decode_frozen_record (work.frozen_record)});
    }
    result.timer_registrations.reserve (envelope.timer_registrations.size ());
    for (const auto &timer : envelope.timer_registrations) {
        result.timer_registrations.push_back (
          {timer.participant_id, timer.name, timer.handler_type, timer.period_milliseconds,
           timer.overrun_policy, timer.max_catch_up_ticks, timer.stop_on_unhandled_exception,
           timer.last_completed_delivery_index, timer.last_completed_scheduled_index,
           timer.next_scheduled_at_unix_milliseconds});
    }
    result.pending_timer_ticks.reserve (envelope.pending_timer_ticks.size ());
    for (const auto &tick : envelope.pending_timer_ticks) {
        result.pending_timer_ticks.push_back (
          {tick.participant_id, tick.order, tick.timer_name, tick.delivery_index,
           tick.scheduled_index, tick.scheduled_at_unix_milliseconds, tick.skipped_ticks});
    }
    for (const auto &binding : envelope.session_bindings)
        result.session_bindings.push_back ({binding.participant_id, binding.session_owner_node_rid,
                                            binding.session_owner_node_generation,
                                            binding.session_owner_id,
                                            binding.session_owner_lease_generation,
                                            binding.session_rid, binding.binding_generation});
    return result;
}

template <class operation_t> auto generated (operation_t &&operation)
{
    try {
        return std::forward<operation_t> (operation) ();
    }
    catch (const std::invalid_argument &error) {
        throw service_wire_error_t (error.what ());
    }
}

void validate_saved_work_order (const relocation_envelope_t &envelope)
{
    const auto unordered =
      std::ranges::adjacent_find (envelope.saved_work, [] (const auto &left, const auto &right) {
          return std::tie (left.participant_id, left.order)
                 >= std::tie (right.participant_id, right.order);
      });
    if (unordered != envelope.saved_work.end ())
        throw service_wire_error_t ("Relocation saved work must be ordered and unique");
}

void validate_references (const relocation_envelope_t &envelope)
{
    const auto has_participant = [&] (std::uint64_t id) {
        return std::ranges::binary_search (
          envelope.application_states, id, {},
          &relocation_envelope_application_state_t::participant_id);
    };
    std::set<std::pair<std::uint64_t, std::string_view>> timers;
    for (const auto &registration : envelope.timer_registrations) {
        if (!has_participant (registration.participant_id))
            throw service_wire_error_t ("Relocation timer refers to an unknown participant");
        timers.emplace (registration.participant_id, registration.name);
    }
    for (const auto &tick : envelope.pending_timer_ticks)
        if (!timers.contains ({tick.participant_id, tick.timer_name}))
            throw service_wire_error_t ("Relocation tick refers to an unknown timer");
    for (const auto &work : envelope.saved_work)
        if (!has_participant (work.participant_id))
            throw service_wire_error_t ("Relocation saved work refers to an unknown participant");
}

} // namespace

std::vector<std::uint8_t> encode_relocation_envelope (const relocation_envelope_t &envelope)
{
    validate_saved_work_order (envelope);
    return generated ([&] { return encode_relocation_envelope_v1 (to_generated (envelope)); });
}

relocation_envelope_t decode_relocation_envelope (std::span<const std::uint8_t> bytes)
{
    auto result = generated ([&] {
        return from_generated (decode_relocation_envelope_v1 ({{bytes.begin (), bytes.end ()}}));
    });
    validate_saved_work_order (result);
    validate_references (result);
    return result;
}

} // namespace zlink::framework::runtime::protocol
