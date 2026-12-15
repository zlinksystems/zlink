/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include <cstddef>
#include <array>
#include <atomic>
#include <optional>
#include <span>
#include <string>
#include <utility>
namespace zlink::framework::tests
{
extern std::atomic_bool tracking_process_allocations;
extern std::atomic<std::size_t> process_allocation_count;
extern std::atomic<std::size_t> process_allocation_failure_size;
extern std::atomic<std::size_t> process_allocation_failure_count;
struct allocation_event_t
{
    const void *memory;
    std::size_t size;
    std::array<void *, 16> stack{};
    std::size_t stack_depth = 0;
};

// Records the first sizes.size() process-wide requests and counts all requests.
// With events, it also keeps each recorded request's call stack for diagnostics.
class process_allocation_scope_t
{
  public:
    explicit process_allocation_scope_t (std::span<std::size_t> sizes,
                                         std::span<allocation_event_t> events = {});
    ~process_allocation_scope_t ();
    process_allocation_scope_t (const process_allocation_scope_t &) = delete;
    process_allocation_scope_t &operator= (const process_allocation_scope_t &) = delete;
};

extern thread_local bool tracking_allocations;
extern thread_local std::optional<std::size_t> allocations_before_failure;
extern thread_local std::size_t tracked_allocation_count;
extern thread_local std::size_t tracked_allocation_size;
extern thread_local std::size_t tracked_allocation_bytes;
extern thread_local std::size_t largest_allocation;

struct allocation_event_log_t
{
    allocation_event_t *events;
    std::size_t capacity;
    std::size_t count = 0;
    bool overflow = false;
};

extern thread_local allocation_event_log_t *allocation_event_log;

class allocation_event_scope_t
{
  public:
    explicit allocation_event_scope_t (allocation_event_log_t &log) noexcept :
        _previous (std::exchange (allocation_event_log, &log))
    {
    }
    ~allocation_event_scope_t () { allocation_event_log = _previous; }
    allocation_event_scope_t (const allocation_event_scope_t &) = delete;
    allocation_event_scope_t &operator= (const allocation_event_scope_t &) = delete;

  private:
    allocation_event_log_t *_previous;
};

// Format only after measurement: diagnostics must not count their own storage.
std::string describe_allocations (const allocation_event_log_t &log);
template <typename TAction>
std::size_t count_allocations (TAction &&action, std::size_t allocation_size = 0)
{
    const bool previous_tracking = tracking_allocations;
    const auto previous_size = tracked_allocation_size;
    tracked_allocation_size = allocation_size;
    const std::size_t previous_count = tracked_allocation_count;
    tracked_allocation_count = 0;
    tracking_allocations = true;
    try {
        std::forward<TAction> (action) ();
    }
    catch (...) {
        tracking_allocations = previous_tracking;
        tracked_allocation_size = previous_size;
        tracked_allocation_count = previous_count;
        throw;
    }
    tracking_allocations = previous_tracking;
    tracked_allocation_size = previous_size;
    const std::size_t measured = tracked_allocation_count;
    tracked_allocation_count = previous_count;
    return measured;
}

struct allocation_measurement_t
{
    std::size_t count;
    std::size_t bytes;
    std::size_t largest;
};

template <typename TAction> allocation_measurement_t measure_allocations (TAction &&action)
{
    const auto previous_bytes = tracked_allocation_bytes;
    const auto previous_largest = largest_allocation;
    tracked_allocation_bytes = 0;
    largest_allocation = 0;
    try {
        const auto count = count_allocations (std::forward<TAction> (action));
        const allocation_measurement_t result{count, tracked_allocation_bytes, largest_allocation};
        tracked_allocation_bytes = previous_bytes;
        largest_allocation = previous_largest;
        return result;
    }
    catch (...) {
        tracked_allocation_bytes = previous_bytes;
        largest_allocation = previous_largest;
        throw;
    }
}
} // namespace zlink::framework::tests
