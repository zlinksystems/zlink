/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/spots/spot_runtime.hpp"
#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <typeinfo>
#include <utility>
#include <vector>

namespace zlink::framework::detail
{
struct spot_node_runtime_test_access_t
{
    static std::shared_ptr<spot_context_state_t>
    find_spot_context (const spot_node_runtime_t &runtime, std::string_view spot_id)
    {
        return runtime._state->lane
          .run ([&] () -> std::shared_ptr<spot_context_state_t> {
              const auto found = runtime._state->spot_contexts_by_id.find (std::string (spot_id));
              return found == runtime._state->spot_contexts_by_id.end ()
                       ? std::shared_ptr<spot_context_state_t>{}
                       : spot_context_access_t::state (found->second);
          })
          .get ();
    }

    static void filter (const spot_node_builder_state_t &state,
                        std::vector<runtime::stateful::object_inventory_t> &inventory)
    {
        spot_node_runtime_t::filter_local_actor_inventory_on_lane (state, inventory);
    }

    static task_t<void> replay (spot_node_runtime_t &runtime,
                                actor_ref_t actor,
                                std::vector<handoff_packet_t> packets,
                                service_provider_t services)
    {
        return runtime.replay_actor_handoff_batch (std::move (actor), std::move (packets),
                                                   std::move (services), "canonical-replay", false,
                                                   {});
    }

    // Completes with whether the Actor authority was committed.
    static task_t<bool>
    commit_membership (spot_node_runtime_t &runtime,
                       std::string key,
                       spot_context_t &context,
                       const actor_ref_t &actor,
                       std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt)
    {
        bool committed = false;
        spot_actor_admission_callbacks_t callbacks;
        co_await runtime.commit_accepted_actor_join (key, context, actor, typeid (int), nullptr,
                                                     callbacks, false, {}, {}, committed, deadline);
        co_return committed;
    }

    static task_t<void> create (spot_node_runtime_t &node,
                                std::shared_ptr<spot_serial_executor_t::preparation_t> preparation,
                                std::shared_ptr<runtime::serial_execution_queue_t> queue)
    {
        (void) co_await node.create_spot_context ("preparing", spot_id_t ("cancelled"), {}, 1, {},
                                                  {}, 1, queue, nullptr, preparation);
        co_return;
    }

    static task_t<std::shared_ptr<local_spot_create_result_t>>
    create_spot_context (spot_node_runtime_t &node,
                         std::string spot_name,
                         spot_id_t spot_id,
                         zlink::message_t request,
                         std::uint64_t object_generation = 1,
                         std::string mesh_name = {},
                         std::function<task_t<void> (void *)> staged_restore = {},
                         std::uint64_t authority_owner_generation = 1,
                         std::shared_ptr<runtime::serial_execution_queue_t> retained_queue = {},
                         std::function<task_t<void> (bool)> *preparation_terminal = nullptr,
                         std::shared_ptr<spot_serial_executor_t::preparation_t> inherited = {},
                         spot_node_runtime_t::spot_creation_reservation_t reservation = {})
    {
        return node.create_spot_context (
          std::move (spot_name), std::move (spot_id), std::move (request), object_generation,
          std::move (mesh_name), std::move (staged_restore), authority_owner_generation,
          std::move (retained_queue), preparation_terminal, std::move (inherited), {}, reservation);
    }
};
} // namespace zlink::framework::detail
