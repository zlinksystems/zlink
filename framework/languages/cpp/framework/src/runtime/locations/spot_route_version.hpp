/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <cstdint>
#include <optional>

namespace zlink::framework::runtime::host
{
struct route_fence_t
{
    std::uint64_t authority_owner_generation = 0;
    std::uint64_t owner_lease_generation = 0;
    std::uint64_t target_node_generation = 0;
};
} // namespace zlink::framework::runtime::host

namespace zlink::framework::detail
{
// Native callers can supply a generation alone. A resolved route always carries
// the owner and node generations observed with that Spot, even across suspension.
struct spot_route_version_t
{
    spot_route_version_t (std::uint64_t generation) : object_generation (generation) {}
    spot_route_version_t (std::uint64_t generation, runtime::host::route_fence_t owner) :
        object_generation (generation), fence (owner)
    {
    }

    std::uint64_t object_generation;
    std::optional<runtime::host::route_fence_t> fence;
};
} // namespace zlink::framework::detail
