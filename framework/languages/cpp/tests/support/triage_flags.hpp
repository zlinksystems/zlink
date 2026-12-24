/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

// Diagnosis only: one binary runs a test as it is, or with one named change, chosen by ZLINK_TRIAGE.

#include <cstdlib>
#include <future>
#include <string_view>

namespace triage
{
inline bool flag (std::string_view name)
{
    const char *value = std::getenv ("ZLINK_TRIAGE");
    return value && std::string_view (value).find (name) != std::string_view::npos;
}

// Keeps the shared state alive while the handler waits on it.
inline std::shared_future<void> hold (const std::shared_future<void> &gate)
{
    return flag ("hold-gate") ? gate : std::shared_future<void> ();
}
}
