/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include <atomic>
#include <cstdlib>
#include <new>

namespace
{
thread_local void (*on_allocation) (std::size_t) = nullptr;
std::atomic_bool count_allocations{false};
std::atomic_size_t allocation_count{0};
}

void *operator new (std::size_t size_)
{
    if (on_allocation)
        on_allocation (size_);
    if (count_allocations.load (std::memory_order_relaxed))
        allocation_count.fetch_add (1, std::memory_order_relaxed);
    if (void *memory = std::malloc (size_ ? size_ : 1))
        return memory;
    throw std::bad_alloc ();
}

void *operator new[] (std::size_t size_)
{
    return ::operator new (size_);
}

void operator delete (void *memory_) noexcept
{
    std::free (memory_);
}
void operator delete[] (void *memory_) noexcept
{
    std::free (memory_);
}
void operator delete (void *memory_, std::size_t) noexcept
{
    std::free (memory_);
}
void operator delete[] (void *memory_, std::size_t) noexcept
{
    std::free (memory_);
}
