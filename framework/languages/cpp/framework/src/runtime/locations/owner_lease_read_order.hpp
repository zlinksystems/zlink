/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <atomic>
#include <cstdint>

namespace zlink::framework::runtime
{

// Single read identity and start-order rule shared across store observation and peer owner
// tracking: a read answer is applied only when it belongs to the current Store epoch and started
// after the last applied answer of the same kind.
class owner_lease_read_order_t final
{
  public:
    struct read_identity_t
    {
        std::uint64_t store_epoch = 0;
        std::uint64_t sequence = 0;

        bool operator== (const read_identity_t &) const = default;
    };

    static read_identity_t begin (std::uint64_t store_epoch) noexcept
    {
        static std::atomic<std::uint64_t> next_sequence{0};
        return {store_epoch, next_sequence.fetch_add (1, std::memory_order_acq_rel) + 1};
    }

    static bool should_apply (std::uint64_t applied_sequence,
                              std::uint64_t candidate_sequence) noexcept
    {
        return candidate_sequence > applied_sequence;
    }
};

} // namespace zlink::framework::runtime
