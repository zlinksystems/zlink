/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"
#include "service-wire-v1.pb.h"

#include <algorithm>
#include <array>
#include <utility>

namespace zlink::framework::runtime::protocol::wire_enum
{
template <class Native, class Wire, std::size_t Size>
Wire encode (Native value, const std::pair<Native, Wire> (&table)[Size])
{
    const auto found = std::ranges::find (table, value, &std::pair<Native, Wire>::first);
    if (found == std::end (table))
        throw service_wire_error_t ("Value has no ServiceRecord enum mapping");
    return found->second;
}

template <class Native, class Wire, std::size_t Size>
Native decode (Wire value, const std::pair<Native, Wire> (&table)[Size])
{
    const auto found = std::ranges::find (table, value, &std::pair<Native, Wire>::second);
    if (found == std::end (table))
        throw service_wire_error_t ("Unknown ServiceRecord enum value");
    return found->first;
}

inline constexpr std::pair<mesh::service_node_state_t, service::v1::RuntimeState> node_states[]{
  {mesh::service_node_state_t::preparing, service::v1::RUNTIME_STATE_PREPARING},
  {mesh::service_node_state_t::serving, service::v1::RUNTIME_STATE_SERVING},
  {mesh::service_node_state_t::draining, service::v1::RUNTIME_STATE_DRAINING},
  {mesh::service_node_state_t::stopped, service::v1::RUNTIME_STATE_STOPPED},
  {mesh::service_node_state_t::error, service::v1::RUNTIME_STATE_ERROR},
};

inline constexpr std::pair<mesh::service_object_role_t, service::v1::ObjectRole> object_roles[]{
  {mesh::service_object_role_t::none, service::v1::OBJECT_ROLE_NONE},
  {mesh::service_object_role_t::client, service::v1::OBJECT_ROLE_CLIENT},
  {mesh::service_object_role_t::server, service::v1::OBJECT_ROLE_SERVER},
};

}
