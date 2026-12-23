/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace zlink::framework::runtime::stateful
{
struct raw_stateful_dispatch_test_access_t
{
    // Pending bodies, pending summaries and accepted turns of one Actor, or of every Spot.
    static std::array<std::size_t, 3> accepted_records (raw_stateful_dispatch_t &raw,
                                                        std::optional<std::string_view> actor)
    {
        const auto selected = [&] (object_kind_t kind, std::string_view key) {
            return actor ? kind == object_kind_t::actor && key == *actor
                         : kind != object_kind_t::actor;
        };
        std::lock_guard lock (raw._mutex);
        std::array<std::size_t, 3> counts{};
        for (const auto &[key, pending] : raw._pending) {
            if (!selected (key.kind, key.key))
                continue;
            ++counts[0]; // A committed pending entry has an accepted frozen body.
            ++counts[1]; // The same entry stores its frozen summary.
        }
        for (const auto &[key, next] : raw._next_sequence)
            if (selected (key.first, key.second))
                counts[2] += next - 1;
        return counts;
    }
};
} // namespace zlink::framework::runtime::stateful

namespace zlink::framework::runtime::host
{
// Reproduce a superseded assembly at the activation boundary without timing races.
struct public_host_runtime_test_access_t
{
    static task_t<stateful::stateful_error_t> advance_authority (public_host_runtime_t &host,
                                                                 stateful::object_ref_t committed);

    static std::pair<std::shared_ptr<task_completion_source_t<void>>,
                     std::shared_ptr<task_completion_source_t<void>>>
    track_previous_target (public_host_runtime_t &host,
                           const stateful::object_ref_t &object,
                           bool pending_request);

    enum class authority_interleaving_t
    {
        unchanged,
        superseded,
        erased,
        duplicate
    };

    static std::future<std::optional<stateful::object_ref_t>>
    probe_actor_index (public_host_runtime_t &host,
                       stateful::object_ref_t replacement,
                       authority_interleaving_t change);

    static std::promise<void> hold_objects (public_host_runtime_t &host);

    static std::promise<void> hold_actor_index (public_host_runtime_t &host);

    static std::string entry_id (public_host_runtime_t &host);

    static std::promise<void> hold_dispatch (public_host_runtime_t &host);

    static void lifecycle_turn (public_host_runtime_t &host, std::function<void ()> work);

    static void
    observe_remote_join (public_host_runtime_t &host,
                         std::string actor_id,
                         bool entry,
                         std::function<void ()> dispatched,
                         std::function<void (const actor_join_operation_result_t &)> replied,
                         std::function<void ()> prepared,
                         std::function<void ()> restoring,
                         std::function<void ()> recovery_observed = {});

    enum class join_prepare_stage_t
    {
        received,
        accepted
    };
    static void observe_actor_join_prepare (
      public_host_runtime_t &host,
      std::string actor_id,
      join_prepare_stage_t stage,
      std::function<task_t<void> (std::chrono::steady_clock::time_point)> pause,
      std::shared_ptr<task_completion_source_t<std::optional<result_t<void>>>> verdict = {});

    static task_t<void>
    expire_actor_join_source_deadline_during_assembly (public_host_runtime_t &host,
                                                       std::string actor_id);

    static task_t<zlink::submit_result_t> join (actor_handle_t &actor,
                                                const zlink::routing_id_t &rid,
                                                const std::string &spot,
                                                std::uint64_t generation,
                                                pending_operation_t &operation,
                                                std::chrono::milliseconds timeout);

    static task_t<std::size_t>
    dispatch_claim (public_host_runtime_t &host,
                    std::shared_ptr<mesh::service_mailbox_claim_t> claim,
                    const mesh::service_mailbox_t::application_dispatch_t &dispatch);

    static task_t<void> ingest_cut (public_host_runtime_t &host,
                                    stateful::object_ref_t owner,
                                    mesh::service_mailbox_record_t original);

    static std::array<std::size_t, 3> accepted_records (public_host_runtime_t &host,
                                                        std::optional<std::string_view> actor = {})
    {
        return stateful::raw_stateful_dispatch_test_access_t::accepted_records (
          *host._stateful_dispatch, actor);
    }
    static task_t<bool> restore_accepted_spot (public_host_runtime_t &host,
                                               std::shared_ptr<location_repository_t> store,
                                               const protocol::request_source_fence_t &source,
                                               std::shared_ptr<std::atomic<int>> materialized);
    static task_t<bool> activate_stale_actor_attempt (public_host_runtime_t &host,
                                                      bool replaced,
                                                      bool activation_started,
                                                      const stateful::object_ref_t &target,
                                                      std::string stable_type);
};
} // namespace zlink::framework::runtime::host
