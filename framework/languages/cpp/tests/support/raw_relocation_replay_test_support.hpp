/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "../../framework/src/runtime/mesh/raw_mesh_node_owner.hpp"
#include "../../framework/src/runtime/stateful/raw_stateful_dispatch.hpp"

#include <cassert>
#include <iomanip>
#include <sstream>

namespace zlink::framework::tests
{
inline task_t<runtime::stateful::raw_relocation_replay_result_t>
process_one_relocation_replay (runtime::mesh::raw_mesh_node_owner_t &node,
                               runtime::stateful::raw_relocation_replay_coordinator_t &coordinator)
{
    const auto local = node.topology ().local_descriptor ();
    std::ostringstream owner_stream;
    owner_stream << std::hex << std::setfill ('0');
    for (const auto byte : local.node_routing_id)
        owner_stream << std::setw (2) << static_cast<unsigned int> (byte);

    auto claim =
      node.mailbox ().try_claim_owner (runtime::mesh::service_mailbox_domain_t::infrastructure,
                                       owner_stream.str (), 1, 16u * 1024u * 1024u);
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
