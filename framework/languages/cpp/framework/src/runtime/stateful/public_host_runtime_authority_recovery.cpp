/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/stateful/public_host_runtime_internal.hpp"
#include "runtime/stateful/public_host_runtime_authority_shared.hpp"

#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/session_binding_diagnostics.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/dispatch/receive_batch_budget.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"

#include <algorithm>
#include <exception>
#include <functional>
#include <iomanip>
#include <iostream>
#include <limits>
#include <runtime/locations/location_repository.hpp>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <syncstream>
#include <type_traits>
#include <utility>
#include <zlink/framework/contracts/detail/handler_invocation.hpp>

namespace zlink::framework::runtime::host
{

using public_host_runtime_detail::session_relocation_key;
using public_host_runtime_detail::stateful_failure_pair;
using public_host_runtime_detail::trace_mesh_host_enabled;
using ::zlink::framework::detail::mesh_trace_enabled;

protocol::instance_activation_recovery_t
read_stored_instance_activation (const std::optional<std::vector<std::uint8_t>> &payload,
                                 std::size_t expected_size,
                                 const std::array<std::byte, 32> &expected_hash,
                                 std::string_view spot_id,
                                 const authority_key_t &key)
{
    const auto unreadable = [&] (const char *reason) {
        std::osyncstream (std::clog) << "DataLost: Instance Spot activation recovery id=" << spot_id
                                     << " store_key=" << key.value << " reason=" << reason << '\n';
        return framework_exception_t (framework_error_kind_t::data_lost, reason);
    };
    if (!payload || payload->size () != expected_size
        || runtime::sha256 (std::as_bytes (std::span (*payload))) != expected_hash)
        throw unreadable ("Missing or damaged activation recovery payload");
    try {
        return protocol::decode_instance_activation_recovery (*payload);
    }
    catch (const protocol::service_wire_error_t &error) {
        throw unreadable (error.what ());
    }
}

task_t<std::size_t> public_host_runtime_t::recover_instance_spot_activations ()
{
    std::shared_ptr<zlink::framework::location_repository_t> store;
    std::shared_ptr<stateful::relocation_store_port_t> relocations;
    std::shared_ptr<const instance_spot_activation_materializer_t> materializer;
    co_await _lifecycle_configuration_lane.run_task ([&] {
        store = _user_spot_store;
        relocations = _instance_spot_relocations;
        materializer = _instance_spot_materializer;
    });
    if (!store || !relocations || !materializer)
        co_return 0;
    const auto local = _transport->topology ().local_descriptor ();
    std::size_t recovered = 0;
    std::optional<authority_scan_cursor_t> cursor;
    do {
        const auto scanned = co_await store->list_authorities ("zla1:s:", cursor, 256);
        const auto *page = std::get_if<authority_page_t> (&scanned);
        if (!page)
            break;
        for (const auto &entry : page->items) {
            if (entry.snapshot.allocation.object_kind == placement_object_kind_t::instance_spot
                && entry.snapshot.allocation.state == placement_allocation_state_t::reserved
                && entry.snapshot.pending_creation
                && (entry.snapshot.allocation.target.node_rid.value ()
                      != zlink::routing_id_t::from (local.node_routing_id).to_string ()
                    || entry.snapshot.allocation.target.node_lifecycle_generation
                         != local.lifecycle_generation)) {
                if (co_await store->release_ended_reservation (entry.key,
                                                               entry.snapshot.store_version))
                    (void) relocations->start_removal (
                      entry.snapshot.pending_creation->request_content_reference);
                continue;
            }
            if (const auto closing = decode_instance_closing_state (entry.snapshot);
                closing
                && entry.snapshot.allocation.object_kind == placement_object_kind_t::instance_spot
                && entry.snapshot.allocation.state == placement_allocation_state_t::active
                && entry.snapshot.allocation.stable_type == closing->stable_type
                && entry.snapshot.allocation.target.node_rid.value ()
                     == node_rid_t::from_string (
                          zlink::routing_id_t::from (local.node_routing_id).to_string ())
                          .value ()
                && entry.snapshot.allocation.target.node_lifecycle_generation
                     == local.lifecycle_generation
                && entry.snapshot.object_generation == closing->object_generation
                && entry.snapshot.authority_owner_generation
                     == closing->authority_owner_generation) {
                const auto deleted = co_await store->compare_exchange_authority (
                  entry.key, entry.snapshot.store_version, authority_delete_t{});
                if (std::holds_alternative<authority_deleted_t> (deleted))
                    ++recovered;
                continue;
            }
            const auto state = decode_instance_spot_authority_payload (entry.snapshot.payload);
            if (!state || state->state != instance_spot_authority_state_t::ready
                || !state->activation_recovery
                || entry.snapshot.allocation.object_kind != placement_object_kind_t::instance_spot
                || entry.snapshot.allocation.state != placement_allocation_state_t::active
                || entry.snapshot.allocation.stable_type != state->stable_type
                || entry.snapshot.allocation.target.node_rid.value ()
                     != node_rid_t::from_string (
                          zlink::routing_id_t::from (local.node_routing_id).to_string ())
                          .value ()
                || entry.snapshot.allocation.target.node_lifecycle_generation
                     != local.lifecycle_generation
                || entry.snapshot.allocation.target.mesh_name != state->mesh_name
                || entry.snapshot.allocation.target.owner.owner_id != state->owner_id
                || entry.snapshot.allocation.target.owner.lease_generation <= 0
                || static_cast<std::uint64_t> (
                     entry.snapshot.allocation.target.owner.lease_generation)
                     != state->owner_lease_generation
                || entry.snapshot.allocation.target.node_rid.value () != state->node_rid.value ()
                || entry.snapshot.allocation.target.node_lifecycle_generation
                     != state->node_generation)
                continue;
            const auto recovery_pointer = *state->activation_recovery;
            protocol::instance_activation_recovery_t recovery;
            try {
                recovery = read_stored_instance_activation (
                  relocations->get (recovery_pointer.reference), recovery_pointer.encoded_size,
                  recovery_pointer.sha256, state->spot_id, entry.key);
            }
            catch (const framework_exception_t &error) {
                if (error.kind () != framework_error_kind_t::data_lost)
                    throw;
                continue;
            }
            auto completed = entry.snapshot;
            activation_terminal_t activation_terminal;
            if (recovery_pointer.replay_cursor < recovery_pointer.inbox_sequence) {
                bool prepared = false;
                try {
                    prepared = co_await materializer->prepare (recovery.activation, entry.snapshot,
                                                               activation_terminal.preparation);
                }
                catch (...) {
                    prepared = false;
                }
                if (!prepared) {
                    co_await activation_terminal.finish (false);
                    continue;
                }
                auto dispatched = co_await materializer->dispatch (
                  std::make_shared<const protocol::instance_activation_recovery_t> (recovery), {},
                  [] {});
                activation_terminal.accepted = std::move (dispatched.accepted_turn_terminal);
                auto updated = *state;
                updated.activation_recovery->replay_cursor =
                  updated.activation_recovery->inbox_sequence;
                const auto terminal = co_await store->compare_exchange_authority (
                  entry.key, entry.snapshot.store_version,
                  authority_restore_t{encode_instance_spot_authority_payload (updated),
                                      entry.snapshot.owner});
                const auto *stored = std::get_if<authority_stored_t> (&terminal);
                if (!stored) {
                    co_await activation_terminal.finish (false);
                    continue;
                }
                completed = stored->snapshot;
            }
            const auto completed_state = decode_instance_spot_authority_payload (completed.payload);
            if (!completed_state || !completed_state->activation_recovery
                || completed_state->activation_recovery->replay_cursor
                     != completed_state->activation_recovery->inbox_sequence) {
                co_await activation_terminal.finish (false);
                continue;
            }
            auto released = *completed_state;
            released.activation_recovery.reset ();
            auto confirm = co_await prepare_store_ready (
              {stateful::object_kind_t::instance_spot, state->spot_id, completed.object_generation,
               completed.authority_owner_generation, completed.allocation.target.mesh_name,
               std::string (completed.allocation.target.node_rid.value ())});
            const auto cleared = co_await store->compare_exchange_authority (
              entry.key, completed.store_version,
              authority_restore_t{encode_instance_spot_authority_payload (released),
                                  completed.owner});
            if (!std::holds_alternative<authority_stored_t> (cleared)) {
                co_await activation_terminal.finish (false);
                continue;
            }
            if (confirm)
                co_await confirm (std::get<authority_stored_t> (cleared).snapshot);
            (void) relocations->start_removal (recovery_pointer.reference);
            co_await activation_terminal.finish ();
            ++recovered;
        }
        cursor = page->next_cursor;
    } while (cursor);
    co_return recovered;
}

} // namespace zlink::framework::runtime::host
