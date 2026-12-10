/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/provider_spi_boundaries.hpp"

#include "runtime/locations/in_memory_store_providers.hpp"

namespace zlink::framework::test
{
namespace
{
std::chrono::system_clock::time_point fixed_store_now ()
{
    return retention_boundary_now;
}

TEST (InMemoryLocationSpi, RetentionUpperBound)
{
    runtime::in_memory_location_store_t store (fixed_store_now);
    expect_location_retention_upper_bound (store);
}

TEST (InMemoryRelocationSpi, RetentionUpperBound)
{
    runtime::in_memory_relocation_store_t store (fixed_store_now);
    expect_relocation_retention_upper_bound (store);
}

TEST (InMemoryRelocationSpi, ReferenceBounds)
{
    runtime::in_memory_relocation_store_t store;
    expect_relocation_reference_bounds (store);
}
} // namespace
} // namespace zlink::framework::test
