/* SPDX-License-Identifier: Elastic-2.0 */

#include <gtest/gtest.h>

#include "runtime/mesh/mesh_node_host_actor_creation_internal.hpp"

namespace
{
namespace fw = zlink::framework;
namespace target = fw::runtime::mesh_node_host_service_detail;

TEST (ActorCreateAbort, ReselectionRequiresCompletedRollbackWithoutCurrentAuthority)
{
    EXPECT_FALSE (target::actor_abort_allows_refusal (nullptr));

    const fw::object_abort_result_t aborted{fw::object_aborted_t{}};
    const fw::object_abort_result_t already_aborted{fw::object_already_aborted_t{}};
    const fw::object_abort_result_t stale{fw::object_abort_stale_t{}};
    const fw::object_abort_result_t missing_conflict{
      fw::object_abort_conflict_t{fw::authority_missing_t{}}};
    const fw::object_abort_result_t current_conflict{
      fw::object_abort_conflict_t{fw::authority_snapshot_t{}}};
    const fw::object_abort_result_t exhausted{fw::authority_generation_exhausted_t{}};

    EXPECT_TRUE (target::actor_abort_allows_refusal (&aborted));
    EXPECT_TRUE (target::actor_abort_allows_refusal (&already_aborted));
    EXPECT_TRUE (target::actor_abort_allows_refusal (&stale));
    EXPECT_TRUE (target::actor_abort_allows_refusal (&missing_conflict));
    EXPECT_FALSE (target::actor_abort_allows_refusal (&current_conflict));
    EXPECT_FALSE (target::actor_abort_allows_refusal (&exhausted));
}
} // namespace
