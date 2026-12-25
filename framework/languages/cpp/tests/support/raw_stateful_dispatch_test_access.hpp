/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include <array>
#include <cstddef>
#include <mutex>
#include <optional>
#include <string_view>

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

    // Replaces the sender authority resolver with wrap (current resolver) before any ingress.
    template <typename Wrap>
    static void wrap_authority_resolver (raw_stateful_dispatch_t &dispatch, Wrap wrap)
    {
        dispatch._authority_resolver = wrap (std::move (dispatch._authority_resolver));
    }

    static bool mutex_available (raw_stateful_dispatch_t &dispatch)
    {
        const std::unique_lock lock (dispatch._mutex, std::try_to_lock);
        return lock.owns_lock ();
    }
};
} // namespace zlink::framework::runtime::stateful
