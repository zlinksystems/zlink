/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/operation_id_sequence.hpp"

#include <atomic>
#include <limits>
#include <stdexcept>

namespace zlink::framework::runtime::protocol
{
std::uint64_t next_operation_sequence ()
{
    static std::atomic<std::uint64_t> next{1};
    auto sequence = next.load (std::memory_order_relaxed);
    while (sequence != 0) {
        const auto successor =
          sequence == std::numeric_limits<std::uint64_t>::max () ? 0 : sequence + 1;
        if (next.compare_exchange_weak (sequence, successor, std::memory_order_relaxed,
                                        std::memory_order_relaxed))
            return sequence;
    }
    throw std::overflow_error ("framework operation id sequence is exhausted");
}
} // namespace zlink::framework::runtime::protocol
