/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include "runtime/stateful/maintenance_runtime.hpp"
#include <functional>

namespace zlink::framework::runtime
{
// Tests install these before starting a host and clear them after shutdown.
inline std::function<void (stateful::relocation_result_t &)> actor_settlement_probe;
inline std::function<void ()> source_retirement_probe;
inline std::function<bool ()> reject_boundary_probe;
inline std::function<bool ()> source_authority_lost_probe;
inline void (*before_shutdown_worker_start) () = nullptr;
} // namespace zlink::framework::runtime
#endif
