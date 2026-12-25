/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/stateful/public_host_runtime_internal.hpp"

#include "runtime/locations/location_repository.hpp"

#include <optional>
#include <variant>

namespace zlink::framework::runtime::host
{

task_t<std::size_t> public_host_runtime_t::release_ended_instance_spots ()
{
    const auto store =
      co_await _lifecycle_configuration_lane.run_task ([&] { return _user_spot_store; });
    if (!store)
        co_return 0;
    const auto local = _transport->topology ().local_descriptor ();
    const auto local_rid = zlink::routing_id_t::from (local.node_routing_id).to_string ();
    std::size_t released = 0;
    std::optional<authority_scan_cursor_t> cursor;
    do {
        const auto scanned = co_await store->list_authorities ("zla1:s:", cursor, 256);
        const auto *page = std::get_if<authority_page_t> (&scanned);
        if (!page)
            break;
        for (const auto &entry : page->items) {
            const auto &snapshot = entry.snapshot;
            const auto &allocation = snapshot.allocation;
            if (allocation.object_kind != placement_object_kind_t::instance_spot)
                continue;
            const bool local_lifecycle =
              allocation.target.node_rid.value () == local_rid
              && allocation.target.node_lifecycle_generation == local.lifecycle_generation;
            // The repository decides whether the reservation's owner has ended.
            if (snapshot.pending_creation) {
                if (!local_lifecycle) {
                    if (co_await store->release_ended_reservation (entry.key,
                                                                   snapshot.store_version))
                        ++released;
                }
                continue;
            }
            const auto closing = decode_instance_closing_state (snapshot);
            if (closing && local_lifecycle
                && allocation.state == placement_allocation_state_t::active
                && allocation.stable_type == closing->stable_type
                && snapshot.object_generation == closing->object_generation
                && snapshot.authority_owner_generation == closing->authority_owner_generation) {
                const auto deleted = co_await store->compare_exchange_authority (
                  entry.key, snapshot.store_version, authority_delete_t{});
                if (std::holds_alternative<authority_deleted_t> (deleted))
                    ++released;
            }
        }
        cursor = page->next_cursor;
    } while (cursor);
    co_return released;
}

} // namespace zlink::framework::runtime::host
