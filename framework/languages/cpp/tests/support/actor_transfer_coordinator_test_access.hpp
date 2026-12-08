/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/spots/actor_transfer_coordinator.hpp"

namespace zlink::framework::detail
{
struct actor_transfer_coordinator_test_access_t
{
    static runtime::state_lane_t &lane (actor_transfer_coordinator_t &owner) { return owner._lane; }

    // Inject the preparation clock boundary without rearming the scheduled sweep.
    static bool set_only_preparation_deadline (actor_transfer_coordinator_t &owner,
                                               std::chrono::steady_clock::time_point deadline)
    {
        return owner._lane.run_sync ([&] {
            if (owner._admissions.size () != 1)
                return false;
            owner._admissions.begin ()->second.admission.deadline = deadline;
            return true;
        });
    }
};
} // namespace zlink::framework::detail
