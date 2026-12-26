/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/provider_location_repository.hpp"
#include <string_view>
#include <utility>
#include <vector>

namespace zlink::framework::runtime
{
struct provider_location_repository_test_access_t
{
    static store_key_t key_authority (std::string_view value)
    {
        return provider_location_repository_t::key_authority (value);
    }

    static store_key_t key_aggregate (std::string_view suffix)
    {
        return provider_location_repository_t::key_aggregate (suffix);
    }

    static store_key_t isolation_key (const store_key_t &authority)
    {
        return provider_location_repository_t::isolation_key (authority);
    }

    static authority_snapshot_t decode_authority (provider_location_repository_t &repository,
                                                  const store_key_t &key,
                                                  const store_found_t &row)
    {
        return repository.decode_authority_row (key, row).second;
    }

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
