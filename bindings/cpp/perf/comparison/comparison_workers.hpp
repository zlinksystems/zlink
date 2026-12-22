/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include <sched.h>

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace perf::comparison
{
// std::thread::hardware_concurrency() counts online CPUs and ignores the affinity mask.
inline size_t usable_cpus ()
{
    cpu_set_t cpus;
    if (sched_getaffinity (0, sizeof cpus, &cpus) != 0)
        throw std::runtime_error ("cannot read the CPU affinity of this process");
    return static_cast<size_t> (CPU_COUNT (&cpus));
}

// Zero workers means that the thread which receives a message handles it itself.
inline size_t worker_count (std::string_view handling)
{
    if (handling == "receive-thread")
        return 0;
    if (handling == "workers")
        return usable_cpus ();
    throw std::runtime_error ("unknown handling: " + std::string (handling));
}

template <typename T> class blocking_queue_t
{
  public:
    void push (T item)
    {
        {
            std::lock_guard<std::mutex> lock (_mutex);
            _items.push_back (std::move (item));
        }
        _changed.notify_one ();
    }

    T pop ()
    {
        std::unique_lock<std::mutex> lock (_mutex);
        _changed.wait (lock, [this] { return !_items.empty (); });
        T item = std::move (_items.front ());
        _items.pop_front ();
        return item;
    }

    // Only for a queue with one waiting thread.
    void wait_for_size (size_t size)
    {
        std::unique_lock<std::mutex> lock (_mutex);
        _changed.wait (lock, [this, size] { return _items.size () == size; });
    }

  private:
    std::mutex _mutex;
    std::condition_variable _changed;
    std::deque<T> _items;
};
} // namespace perf::comparison
