/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"

#include <service_wire_codec.hpp>
#include <service_wire_pilot_codec.hpp>
#include <type_traits>

namespace zlink::framework::runtime::protocol::relocation_wire_object
{

template <typename Record = service_wire_pilot_relocation_object_identity>
Record to_generated (const relocation_object_t &value)
{
    constexpr bool pilot = std::is_same_v<Record, service_wire_pilot_relocation_object_identity>;
    Record result;
    if constexpr (pilot) {
        result.kind = static_cast<service_wire_pilot_relocation_object_kind> (value.kind);
        result.object_generation = value.object_generation;
        result.expected_authority_owner_generation = value.expected_authority_owner_generation;
    } else {
        result.objectKind = static_cast<generated::detail::stateful_object_kind_t> (value.kind);
    }
    switch (value.kind) {
        case relocation_object_kind_t::actor:
            if constexpr (pilot) {
                result.primary_id = value.object_id;
            } else {
                result.tag = Record::tag_t::case_0;
                result.value =
                  typename Record::case_0_t{{{value.object_id}, {value.object_generation}},
                                            {value.expected_authority_owner_generation}};
            }
            break;
        case relocation_object_kind_t::user_spot:
            if constexpr (pilot) {
                result.spot_id = value.object_id;
            } else {
                result.tag = Record::tag_t::case_1;
                result.value =
                  typename Record::case_1_t{{{value.object_id}, {value.object_generation}},
                                            {value.expected_authority_owner_generation}};
            }
            break;
        case relocation_object_kind_t::instance_spot:
            if constexpr (pilot) {
                result.primary_id = value.stable_type;
                result.spot_id = value.object_id;
            } else {
                result.tag = Record::tag_t::case_2;
                result.value = typename Record::case_2_t{
                  {value.stable_type}, {value.object_id}, {value.object_generation}};
            }
            break;
        default:
            break;
    }
    return result;
}

template <typename Record> relocation_object_t from_generated (const Record &value)
{
    constexpr bool pilot = std::is_same_v<Record, service_wire_pilot_relocation_object_identity>;
    relocation_object_t result;
    if constexpr (pilot) {
        result.kind = static_cast<relocation_object_kind_t> (value.kind);
        result.object_generation = value.object_generation;
        result.expected_authority_owner_generation = value.expected_authority_owner_generation;
    } else {
        result.kind = static_cast<relocation_object_kind_t> (value.objectKind);
    }
    switch (result.kind) {
        case relocation_object_kind_t::actor:
            if constexpr (pilot) {
                result.object_id = value.primary_id;
            } else {
                const auto &part = std::get<typename Record::case_0_t> (value.value);
                result.object_id = part.actor.actorId.value;
                result.object_generation = part.actor.objectGeneration.value;
                result.expected_authority_owner_generation =
                  part.expectedAuthorityOwnerGeneration.value;
            }
            break;
        case relocation_object_kind_t::user_spot:
            if constexpr (pilot) {
                result.object_id = value.spot_id;
            } else {
                const auto &part = std::get<typename Record::case_1_t> (value.value);
                result.object_id = part.spot.spotId.value;
                result.object_generation = part.spot.objectGeneration.value;
                result.expected_authority_owner_generation =
                  part.expectedAuthorityOwnerGeneration.value;
            }
            break;
        case relocation_object_kind_t::instance_spot:
            if constexpr (pilot) {
                result.stable_type = value.primary_id;
                result.object_id = value.spot_id;
            } else {
                const auto &part = std::get<typename Record::case_2_t> (value.value);
                result.stable_type = part.instanceType.value;
                result.object_id = part.spotId.value;
                result.object_generation = part.objectGeneration.value;
            }
            break;
        default:
            throw service_wire_error_t ("generated relocation object kind is invalid");
    }
    return result;
}


} // namespace zlink::framework::runtime::protocol::relocation_wire_object
