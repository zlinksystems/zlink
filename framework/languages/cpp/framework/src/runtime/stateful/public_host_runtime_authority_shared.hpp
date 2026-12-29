/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/stateful/public_host_runtime_internal.hpp"
#include "runtime/execution/task_result.hpp"

namespace zlink::framework::runtime::host
{
using public_host_runtime_detail::trace_mesh_host_enabled;
using ::zlink::framework::detail::mesh_trace_enabled;

// Both checks run in the lifecycle lane. A relocation is not a shutdown.
inline void
require_instance_activation_open (bool started, bool closing, const std::atomic_bool &shutdown_seal)
{
    if (!started || closing || shutdown_seal.load (std::memory_order_acquire))
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "Instance Spot activation target stopped");
}

struct activation_terminal_t
{
    std::function<task_t<void> (bool)> preparation;
    std::function<void ()> accepted;
    task_t<void> finish (bool ready = true)
    {
        auto prepared = std::exchange (preparation, {});
        auto terminal = std::exchange (accepted, {});
        try {
            if (terminal)
                terminal ();
        }
        catch (...) {
            if (prepared)
                prepared (false);
            throw;
        }
        if (prepared)
            return prepared (ready);
        return task_t<void> (result_t<void>::success ());
    }
    ~activation_terminal_t () noexcept
    {
        if (!preparation && !accepted)
            return;
        try {
            auto cleanup = finish (false);
            detail::observe_task_terminal (cleanup, [] (const result_t<void> &result) {
                if (!result)
                    trace_mesh_host ("instance-activation-terminal", result.error ()->what ());
            });
        }
        catch (const std::exception &error) {
            trace_mesh_host ("instance-activation-terminal", error.what ());
        }
        catch (...) {
            trace_mesh_host ("instance-activation-terminal", "accepted terminal cleanup failed");
        }
    }
};

// Ends a preparation that does not become an object. What a discarded creation prepared ends on
// its own: its application callbacks hold up nothing.
inline task_t<void> end_preparation (activation_terminal_t &terminal,
                                     const object_creation_t &attempt)
{
    if (!attempt.discarded ())
        return terminal.finish (false);
    const activation_terminal_t ending{std::exchange (terminal.preparation, {}),
                                       std::exchange (terminal.accepted, {})};
    return task_t<void> (result_t<void>::success ());
}

// Identity of one operation of one source process.
std::string wire_operation_key (const std::vector<std::uint8_t> &source,
                                std::uint64_t source_generation,
                                const protocol::wire_operation_id_t &operation);

std::vector<std::byte> ready_user_spot_authority_payload (const stateful::object_ref_t &object,
                                                          const std::string &stable_type,
                                                          const object_creation_target_t &target);

task_t<bool>
release_authority_async (std::shared_ptr<zlink::framework::location_repository_t> store,
                         authority_key_t authority_key,
                         std::string expected_store_version,
                         std::function<task_t<bool> ()> before_delete);
} // namespace zlink::framework::runtime::host
