/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "../../framework/src/runtime/mesh/raw_mesh_node_owner.hpp"
#include "../../framework/src/runtime/stateful/raw_stateful_dispatch.hpp"

#include <cassert>

namespace zlink::framework::runtime::mesh
{
struct raw_mesh_node_owner_test_access_t
{
    static std::string owner_key (const std::vector<std::uint8_t> &routing_id)
    {
        return raw_mesh_node_owner_t::owner_key (routing_id);
    }
};
} // namespace zlink::framework::runtime::mesh

namespace zlink::framework::tests
{
namespace mesh = runtime::mesh;

// Matches raw_stateful_dispatch.cpp's removed mailbox_claim_byte_limit value.
inline constexpr std::size_t replay_claim_byte_limit = 16u * 1024u * 1024u;

inline task_t<runtime::stateful::raw_relocation_replay_result_t>
process_one_relocation_replay (runtime::mesh::raw_mesh_node_owner_t &node,
                               runtime::stateful::raw_relocation_replay_coordinator_t &coordinator)
{
    const auto local = node.topology ().local_descriptor ();
    auto claim = node.mailbox ().try_claim_owner (
      runtime::mesh::service_mailbox_domain_t::infrastructure,
      mesh::raw_mesh_node_owner_test_access_t::owner_key (local.node_routing_id), 1,
      replay_claim_byte_limit);
    if (!claim)
        co_return runtime::stateful::raw_relocation_replay_result_t::no_data;

    auto record = node.mailbox ().take ({claim, 0});
    auto result = runtime::stateful::raw_relocation_replay_result_t::no_data;
    if (record)
        result = co_await coordinator.process (*record);
    const bool released = node.mailbox ().release (*claim);
    assert (released && "the replay mailbox claim must be released");
    (void) released;
    co_return result;
}
} // namespace zlink::framework::tests
