/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/locations/location_repository.hpp"
#include "actor_authority_fixture.hpp"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <stdexcept>

namespace zlink::framework::test
{
inline aggregate_fence_t aggregate_inventory_golden_fence (const nlohmann::json &vector)
{
    const bool direct = !vector.contains ("aggregate");
    const auto &record = direct ? vector : vector.at ("aggregate").at ("decoded");
    auto uuid = record.at (direct ? "relocationId" : "aggregateId").get<std::string> ();
    std::erase (uuid, '-');
    const auto id = zlink::framework::tests::from_hex (uuid);
    aggregate_fence_t fence;
    if (id.size () != fence.aggregate_id.value.size ())
        throw std::invalid_argument ("Unexpected golden UUID width");
    std::ranges::copy (id, fence.aggregate_id.value.begin ());
    fence.aggregate_generation =
      std::stoull (record.at ("aggregateGeneration").get<std::string> ());
    return fence;
}

inline std::vector<aggregate_participant_t>
aggregate_inventory_golden_participants (const nlohmann::json &vector)
{
    const auto &inputs = vector.at ("participantHashInputs");
    const auto payload =
      zlink::framework::tests::from_hex (inputs.at ("authorityPayloadHex").get<std::string> ());
    const auto membership =
      zlink::framework::tests::from_hex (inputs.at ("membershipMutationHex").get<std::string> ());
    std::vector<aggregate_participant_t> participants;
    for (const auto &page : vector.at ("pages")) {
        for (const auto &entry : page.at ("decoded").at ("entries")) {
            participants.push_back ({{entry.at ("authorityKey").get<std::string> ()},
                                     entry.at ("expectedStoreVersion").get<std::string> (),
                                     entry.at ("ownerTransition") == "preserve"
                                       ? authority_generation_transition_t::preserve
                                       : authority_generation_transition_t::new_owner,
                                     payload,
                                     membership});
        }
    }
    return participants;
}
}
