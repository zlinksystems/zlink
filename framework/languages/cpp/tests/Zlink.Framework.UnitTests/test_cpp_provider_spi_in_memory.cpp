/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/provider_spi_contract.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"

namespace zlink::framework::test
{
namespace
{
location_spi_fixture_t in_memory_location ()
{
    return {[] (auto target) { std::this_thread::sleep_until (target); },
            [] { return std::make_unique<runtime::in_memory_location_store_t> (); },
            {}};
}
}

INSTANTIATE_TEST_SUITE_P (InMemory, LocationSpiContract, testing::Values (&in_memory_location));
INSTANTIATE_TEST_SUITE_P (InMemory,
                          LocationCursorPageBoundsContract,
                          testing::Values (&in_memory_location));
INSTANTIATE_TEST_SUITE_P (InMemory,
                          LocationSnapshotClockContract,
                          testing::Values (&in_memory_location));
// #28 spi.unknown-commit-reconstruction: an in-process store has no transport response.
GTEST_ALLOW_UNINSTANTIATED_PARAMETERIZED_TEST (LocationUnknownCommitContract);
// #28 relocation.*: this adapter covers the Location Store SPI only.
GTEST_ALLOW_UNINSTANTIATED_PARAMETERIZED_TEST (RelocationSpiContract);
} // namespace zlink::framework::test
