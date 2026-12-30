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

    static bool mutex_available (raw_stateful_dispatch_t &dispatch)
    {
        const std::unique_lock lock (dispatch._mutex, std::try_to_lock);
        return lock.owns_lock ();
    }

    // A synthetic mailbox claim has no transport token. Attach its caller at
    // the same completion boundary as a relocated request.
    static void set_reply_sink (
      raw_stateful_dispatch_t &dispatch,
      const stateful_delivery_t &delivery,
      std::function<bool (const std::optional<protocol::application_payload_t> &)> reply)
    {
        std::lock_guard lock (dispatch._mutex);
        dispatch._pending
          .at (raw_stateful_dispatch_t::delivery_key (delivery.owner, delivery.turn.sequence))
          .relocated_terminal = std::move (reply);
    }

    static bool intercept_actor_reply (raw_stateful_dispatch_t &dispatch,
                                       std::string_view actor,
                                       std::function<bool ()> accept)
    {
        std::lock_guard lock (dispatch._mutex);
        for (auto &[key, pending] : dispatch._pending) {
            if (key.kind != object_kind_t::actor || key.key != actor || !pending.request
                || !pending.relocated_terminal)
                continue;
            pending.relocated_terminal = [send = std::move (pending.relocated_terminal),
                                          accept = std::move (accept)] (const auto &reply) {
                if (reply && !accept ())
                    return false;
                return send (reply);
            };
            return true;
        }
        return false;
    }

    static std::optional<object_ref_t> pending_owner (raw_stateful_dispatch_t &dispatch,
                                                      const object_ref_t &owner,
                                                      std::uint64_t sequence)
    {
        std::lock_guard lock (dispatch._mutex);
        const auto found =
          dispatch._pending.find (raw_stateful_dispatch_t::delivery_key (owner, sequence));
        if (found == dispatch._pending.end ())
            return std::nullopt;
        return found->second.owner;
    }

    static bool set_pending_claim (raw_stateful_dispatch_t &dispatch,
                                   const object_ref_t &owner,
                                   std::uint64_t sequence,
                                   accepted_mailbox_reservation_t claim)
    {
        std::lock_guard lock (dispatch._mutex);
        const auto found =
          dispatch._pending.find (raw_stateful_dispatch_t::delivery_key (owner, sequence));
        if (found == dispatch._pending.end ())
            return false;
        found->second.mailbox_claim = std::move (claim);
        return true;
    }
};
} // namespace zlink::framework::runtime::stateful
