/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <algorithm>
#include <bit>
#include <cstddef>
#include <chrono>
#include <thread>

#if defined(__linux__)
#include <sched.h>
#include <unistd.h>
#elif defined(_WIN32)
#include <winsock2.h>
#include <windows.h>
#endif

namespace zlink::framework::runtime
{

inline constexpr std::chrono::seconds default_worker_idle_timeout{30};

inline unsigned available_processor_count () noexcept
{
#if defined(__linux__)
    cpu_set_t set;
    CPU_ZERO (&set);
    // pid 0 would read the calling thread's mask; pools must follow the process.
    if (sched_getaffinity (getpid (), sizeof (set), &set) == 0)
        return (std::max) (1u, static_cast<unsigned> (CPU_COUNT (&set)));
#elif defined(_WIN32)
    DWORD_PTR process_mask = 0;
    DWORD_PTR system_mask = 0;
    if (GetProcessAffinityMask (GetCurrentProcess (), &process_mask, &system_mask))
        return (std::max) (1u, static_cast<unsigned> (std::popcount (process_mask)));
#endif
    return (std::max) (1u, std::thread::hardware_concurrency ());
}

inline constexpr std::size_t default_core_io_thread_count () noexcept
{
    return 4; // ZLINK_IO_THREADS_DFLT
}

inline std::size_t default_framework_worker_budget (
  std::size_t available_cpus = available_processor_count (),
  std::size_t core_io_threads = default_core_io_thread_count ()) noexcept
{
    return (std::max) (std::size_t{2},
                       available_cpus > core_io_threads ? available_cpus - core_io_threads : 0);
}

inline std::size_t default_completion_worker_count (
  std::size_t available_cpus = available_processor_count (),
  std::size_t core_io_threads = default_core_io_thread_count ()) noexcept
{
    const auto budget = default_framework_worker_budget (available_cpus, core_io_threads);
    return (std::max) (std::size_t{2}, budget / 2);
}

inline std::size_t default_channel_handler_worker_count (
  std::size_t available_cpus = available_processor_count (),
  std::size_t core_io_threads = default_core_io_thread_count ()) noexcept
{
    const auto budget = default_framework_worker_budget (available_cpus, core_io_threads);
    const auto completion = default_completion_worker_count (available_cpus, core_io_threads);
    return (std::max) (std::size_t{2}, budget > completion ? budget - completion : std::size_t{0});
}

} // namespace zlink::framework::runtime
