/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
#include <zlink/framework/contracts/dispatch/task.hpp>
#include <chrono>
#include <functional>
#include <optional>

namespace zlink::framework::runtime::mesh
{
struct receive_management_test_probe_t
{
    using deadline_t = std::optional<std::chrono::steady_clock::time_point>;
    std::function<void ()> started;
    std::function<task_t<void> (deadline_t)> calculated;
    std::function<void (deadline_t)> waiting;
};

// The test installs this before starting the host and clears it after shutdown.
inline const receive_management_test_probe_t *receive_management_test_probe = nullptr;
}
#endif
