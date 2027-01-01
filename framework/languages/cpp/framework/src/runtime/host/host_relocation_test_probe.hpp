/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include "runtime/stateful/maintenance_runtime.hpp"
#include <functional>
#include <stop_token>

namespace zlink::framework::runtime
{
// Tests install these before starting a host and clear them after shutdown.
inline std::function<void (stateful::relocation_result_t &)> actor_settlement_probe;
inline std::function<void ()> before_destroy_transfer_recheck;
inline std::function<void (const actor_ref_t &)> before_initial_entry_handoff;
inline std::function<void ()> source_retirement_probe;
inline std::function<bool ()> reject_boundary_probe;
inline std::function<bool ()> source_authority_lost_probe;
inline std::function<std::stop_token ()> settlement_wait_owner_source;
inline std::function<void (std::stop_token)> settlement_wait_owner_observer;
inline std::function<task_t<void> ()> after_cutover_submission;
inline std::function<task_t<void> ()> before_target_authority_commit;
inline void (*before_shutdown_worker_start) () = nullptr;
inline std::function<void ()> during_relocation_complete_cleanup;
inline std::function<void ()> before_relocation_post_finish;
} // namespace zlink::framework::runtime
#endif
