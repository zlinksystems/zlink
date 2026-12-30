/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <string>
#include <utility>

namespace zlink::framework::runtime
{
// Diagnostics only. The caller holds its existing execution-count mutex.
// Registration names outlive the executor. Slot addresses stay stable while
// the owning turn publishes the name after its mailbox claim.
class running_calls_t
{
  public:
    struct ticket_t
    {
        std::size_t index = 0;
        std::uint64_t generation = 0;
    };
    using name_t = std::atomic<const std::string *>;
    ticket_t start (const std::string *name = nullptr, name_t **publication = nullptr) noexcept
    {
        if (!_free) {
            try {
                _slots.emplace_back ();
            }
            catch (...) {
                return {};
            }
            _free = _slots.size ();
        }
        auto index = _free;
        auto &slot = _slots[index - 1];
        _free = slot.next;
        slot.next = 0;
        slot.started = std::chrono::steady_clock::now ();
        slot.name.store (name, std::memory_order_relaxed);
        if (publication)
            *publication = &slot.name;
        return {index, ++slot.generation};
    }
    void finish (ticket_t ticket) noexcept
    {
        if (!ticket.index)
            return;
        auto &slot = _slots[ticket.index - 1];
        if (slot.generation != ticket.generation || slot.started == clock_t::time_point{})
            return;
        slot.started = {};
        slot.name.store (nullptr, std::memory_order_relaxed);
        slot.next = std::exchange (_free, ticket.index);
    }
    std::string collect (const std::string &kind) const
    {
        std::string record;
        auto now = clock_t::now ();
        for (const auto &slot : _slots) {
            if (slot.started == clock_t::time_point{})
                continue;
            auto *name = slot.name.load (std::memory_order_acquire);
            auto ms = std::chrono::duration_cast<std::chrono::milliseconds> (now - slot.started);
            record += " [host " + kind + " " + (name ? *name : "handler") + " "
                      + std::to_string (ms.count ()) + "ms]";
        }
        return record;
    }

  private:
    using clock_t = std::chrono::steady_clock;
    struct slot_t
    {
        name_t name{nullptr};
        clock_t::time_point started{};
        std::size_t next = 0;
        std::uint64_t generation = 0;
    };
    std::deque<slot_t> _slots;
    std::size_t _free = 0;
};
}
