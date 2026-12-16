/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/provider_location_repository.hpp"

namespace zlink::framework::runtime
{
struct provider_location_repository_test_access_t
{
    static task_t<std::pair<store_condition_t, std::vector<store_scan_item_t>>>
    scan_isolation (provider_location_repository_t &repository)
    {
        auto scan = co_await repository.scan_isolation ();
        co_return std::pair{std::move (scan.revision), std::move (scan.markers)};
    }

    static void wait_isolation_cleanup (provider_location_repository_t &repository)
    {
        repository.wait_isolation_cleanup ();
    }
};
} // namespace zlink::framework::runtime
