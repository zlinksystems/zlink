/* SPDX-License-Identifier: Elastic-2.0 */
#include "allocation_counter.hpp"
#include <cstdlib>
#include <mutex>
#include <new>
#include <sstream>
#include <cstdint>
#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <dbghelp.h>
#if defined(_MSC_VER)
// Every test target that compiles this file needs the symbol API it calls.
#pragma comment(lib, "dbghelp.lib")
#endif
#elif defined(__linux__) || defined(__APPLE__)
#include <execinfo.h>
#endif
#if defined(_MSC_VER)
#include <malloc.h>
#endif
namespace zlink::framework::tests
{
std::atomic_bool tracking_process_allocations{false};
std::atomic<std::size_t> process_allocation_count{0};
std::atomic<std::size_t> process_allocation_failure_size{0};
std::atomic<std::size_t> process_allocation_failure_count{0};
thread_local bool tracking_allocations = false;
thread_local std::optional<std::size_t> allocations_before_failure;
thread_local std::size_t tracked_allocation_count = 0;
thread_local std::size_t tracked_allocation_size = 0;
thread_local std::size_t tracked_allocation_bytes = 0;
thread_local std::size_t largest_allocation = 0;
thread_local allocation_event_log_t *allocation_event_log = nullptr;

namespace
{
std::mutex process_allocation_mutex;
std::span<std::size_t> process_allocation_sizes;
std::span<allocation_event_t> process_allocation_events;

void capture_stack (allocation_event_t &event) noexcept
{
#if defined(_WIN32)
    event.stack_depth = CaptureStackBackTrace (0, static_cast<DWORD> (event.stack.size ()),
                                               event.stack.data (), nullptr);
#elif defined(__linux__) || defined(__APPLE__)
    event.stack_depth = static_cast<std::size_t> (
      backtrace (event.stack.data (), static_cast<int> (event.stack.size ())));
#endif
}
}

process_allocation_scope_t::process_allocation_scope_t (std::span<std::size_t> sizes,
                                                        std::span<allocation_event_t> events)
{
    const std::lock_guard lock (process_allocation_mutex);
    process_allocation_count.store (0, std::memory_order_relaxed);
    process_allocation_sizes = sizes;
    process_allocation_events = events;
    tracking_process_allocations.store (true, std::memory_order_relaxed);
}

process_allocation_scope_t::~process_allocation_scope_t ()
{
    const std::lock_guard lock (process_allocation_mutex);
    tracking_process_allocations.store (false, std::memory_order_relaxed);
    process_allocation_sizes = {};
    process_allocation_events = {};
}

void record_allocation (const void *memory, std::size_t size) noexcept
{
    if (tracking_process_allocations.load (std::memory_order_relaxed)) {
        const std::lock_guard lock (process_allocation_mutex);
        if (tracking_process_allocations.load (std::memory_order_relaxed)) {
            const auto index = process_allocation_count.fetch_add (1, std::memory_order_relaxed);
            if (index < process_allocation_sizes.size ())
                process_allocation_sizes[index] = size;
            if (index < process_allocation_events.size ()) {
                auto &event = process_allocation_events[index];
                event.memory = memory;
                event.size = size;
                capture_stack (event);
            }
        }
    }
    if (tracking_allocations && (tracked_allocation_size == 0 || tracked_allocation_size == size)) {
        if (allocation_event_log != nullptr) {
            if (allocation_event_log->count < allocation_event_log->capacity) {
                auto &event = allocation_event_log->events[allocation_event_log->count++];
                event = {memory, size};
#if defined(_WIN32)
                event.stack_depth = CaptureStackBackTrace (
                  0, static_cast<DWORD> (event.stack.size ()), event.stack.data (), nullptr);
#elif defined(__linux__) || defined(__APPLE__)
                event.stack_depth = static_cast<std::size_t> (
                  backtrace (event.stack.data (), static_cast<int> (event.stack.size ())));
#endif
            } else
                allocation_event_log->overflow = true;
        }
        ++tracked_allocation_count;
        tracked_allocation_bytes += size;
        if (size > largest_allocation)
            largest_allocation = size;
    }
}

std::string describe_allocations (const allocation_event_log_t &log)
{
    std::ostringstream output;
    output << "allocation events=" << log.count << " overflow=" << log.overflow << '\n';
#if defined(_WIN32)
    // Function names come from the test's PDB (public symbols for library code).
    static const bool symbols_ready = SymInitialize (GetCurrentProcess (), nullptr, TRUE) != FALSE;
#endif
    for (std::size_t index = 0; index != log.count; ++index) {
        const auto &event = log.events[index];
        output << '#' << index << " size=" << event.size << " memory=" << event.memory << '\n';
#if defined(__linux__) || defined(__APPLE__)
        const auto symbols =
          backtrace_symbols (event.stack.data (), static_cast<int> (event.stack_depth));
#endif
        for (std::size_t frame = 0; frame != event.stack_depth; ++frame) {
            const auto address = event.stack[frame];
            output << "  " << address;
#if defined(_WIN32)
            HMODULE module = nullptr;
            if (GetModuleHandleExA (GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS
                                      | GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
                                    reinterpret_cast<LPCSTR> (address), &module)) {
                char name[MAX_PATH]{};
                GetModuleFileNameA (module, name, MAX_PATH);
                output << ' ' << name << "+0x" << std::hex
                       << reinterpret_cast<std::uintptr_t> (address)
                            - reinterpret_cast<std::uintptr_t> (module)
                       << std::dec;
            }
            alignas (SYMBOL_INFO) char storage[sizeof (SYMBOL_INFO) + 256]{};
            auto *symbol = reinterpret_cast<SYMBOL_INFO *> (storage);
            symbol->SizeOfStruct = sizeof (SYMBOL_INFO);
            symbol->MaxNameLen = 255;
            DWORD64 displacement = 0;
            if (symbols_ready
                && SymFromAddr (GetCurrentProcess (), reinterpret_cast<DWORD64> (address),
                                &displacement, symbol))
                output << ' ' << symbol->Name << "+0x" << std::hex << displacement << std::dec;
#elif defined(__linux__) || defined(__APPLE__)
            if (symbols)
                output << ' ' << symbols[frame];
#endif
            output << '\n';
        }
#if defined(__linux__) || defined(__APPLE__)
        std::free (symbols);
#endif
    }
    return output.str ();
}

bool should_fail_allocation () noexcept
{
    if (!allocations_before_failure)
        return false;
    if ((*allocations_before_failure)-- == 0) {
        allocations_before_failure.reset ();
        return true;
    }
    return false;
}

bool should_fail_process_allocation (std::size_t size) noexcept
{
    auto expected = process_allocation_failure_size.load (std::memory_order_relaxed);
    if (expected == 0 || size < expected
        || !process_allocation_failure_size.compare_exchange_strong (expected, 0,
                                                                     std::memory_order_relaxed))
        return false;
    process_allocation_failure_count.fetch_add (1, std::memory_order_relaxed);
    return true;
}

void *allocate_bytes (std::size_t size) noexcept
{
    if (should_fail_process_allocation (size) || should_fail_allocation ())
        return nullptr;
    if (void *memory = std::malloc (size == 0 ? 1 : size)) {
        record_allocation (memory, size);
        return memory;
    }
    return nullptr;
}

void *allocate_aligned_bytes (std::size_t size, std::size_t alignment) noexcept
{
    if (should_fail_process_allocation (size) || should_fail_allocation ())
        return nullptr;
#if defined(_MSC_VER)
    void *memory = _aligned_malloc (size == 0 ? 1 : size, alignment);
#else
    void *memory = nullptr;
    const int status = posix_memalign (&memory, alignment, size == 0 ? 1 : size);
    if (status != 0)
        memory = nullptr;
#endif
    if (memory != nullptr) {
        record_allocation (memory, size);
        return memory;
    }
    return nullptr;
}

void *require_allocation (void *memory)
{
    if (memory == nullptr)
        throw std::bad_alloc ();
    return memory;
}

void free_aligned_bytes (void *memory) noexcept
{
#if defined(_MSC_VER)
    _aligned_free (memory);
#else
    std::free (memory);
#endif
}


} // namespace zlink::framework::tests

using namespace zlink::framework::tests;

void *operator new (std::size_t size)
{
    return require_allocation (allocate_bytes (size));
}
void *operator new[] (std::size_t size)
{
    return require_allocation (allocate_bytes (size));
}
void *operator new (std::size_t size, std::align_val_t alignment)
{
    return require_allocation (allocate_aligned_bytes (size, static_cast<std::size_t> (alignment)));
}
void *operator new[] (std::size_t size, std::align_val_t alignment)
{
    return require_allocation (allocate_aligned_bytes (size, static_cast<std::size_t> (alignment)));
}
void *operator new (std::size_t size, const std::nothrow_t &) noexcept
{
    return allocate_bytes (size);
}
void *operator new[] (std::size_t size, const std::nothrow_t &) noexcept
{
    return allocate_bytes (size);
}
void *operator new (std::size_t size, std::align_val_t alignment, const std::nothrow_t &) noexcept
{
    return allocate_aligned_bytes (size, static_cast<std::size_t> (alignment));
}
void *operator new[] (std::size_t size, std::align_val_t alignment, const std::nothrow_t &) noexcept
{
    return allocate_aligned_bytes (size, static_cast<std::size_t> (alignment));
}
void operator delete (void *memory) noexcept
{
    std::free (memory);
}
void operator delete[] (void *memory) noexcept
{
    std::free (memory);
}
void operator delete (void *memory, std::size_t) noexcept
{
    std::free (memory);
}
void operator delete[] (void *memory, std::size_t) noexcept
{
    std::free (memory);
}
void operator delete (void *memory, std::align_val_t) noexcept
{
    free_aligned_bytes (memory);
}
void operator delete[] (void *memory, std::align_val_t) noexcept
{
    free_aligned_bytes (memory);
}
void operator delete (void *memory, std::size_t, std::align_val_t) noexcept
{
    free_aligned_bytes (memory);
}
void operator delete[] (void *memory, std::size_t, std::align_val_t) noexcept
{
    free_aligned_bytes (memory);
}
void operator delete (void *memory, const std::nothrow_t &) noexcept
{
    std::free (memory);
}
void operator delete[] (void *memory, const std::nothrow_t &) noexcept
{
    std::free (memory);
}
void operator delete (void *memory, std::align_val_t, const std::nothrow_t &) noexcept
{
    free_aligned_bytes (memory);
}
void operator delete[] (void *memory, std::align_val_t, const std::nothrow_t &) noexcept
{
    free_aligned_bytes (memory);
}
