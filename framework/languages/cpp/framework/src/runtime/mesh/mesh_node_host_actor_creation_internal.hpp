/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/location_repository.hpp"
#include "runtime/actors/actor_ref_access.hpp"

#include <zlink/framework/contracts/messaging/message.hpp>

#include <functional>

namespace zlink::framework::runtime::mesh_node_host_service_detail
{

bool actor_abort_allows_refusal (const object_abort_result_t *outcome);

actor_create_result_t
actor_result_from_terminal (const creation_terminal_record_t &terminal,
                            const node_rid_t &target_node_rid,
                            const std::string &mesh_name,
                            const std::string &stable_type,
                            const std::function<message_t (zlink::message_t)> &wrap_message);

} // namespace zlink::framework::runtime::mesh_node_host_service_detail
