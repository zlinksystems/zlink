/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_ASIO_HANDLER_ALLOCATOR_HPP_INCLUDED__
#define __ZLINK_ASIO_HANDLER_ALLOCATOR_HPP_INCLUDED__

//  Zero-allocation handlers.
//
//  This header provides a custom allocator for ASIO async handlers that
//  avoids heap allocations for common read/write/handshake completion ops.
//  Each asio_engine_t owns three handler_allocator slots (read, write,
//  handshake) wired directly into Boost.Asio via associated_allocator.
//
//  Based on the ASIO "Custom Memory Allocation" example:
//  https://www.boost.org/doc/libs/release/doc/html/boost_asio/example/cpp11/allocation/server.cpp

#include <cstddef>
#include <memory>

namespace zlink
{

//  Recycling allocator for async handlers.
//  Provides an inline buffer to avoid heap allocations for common read/write
//  completion ops.
//
//  Thread-safety: Each handler_allocator should be used by a single
//  engine's async operation slot. No synchronization is needed
//  since ASIO poll/run is single-threaded within an io_context.
class handler_allocator
{
  public:
    handler_allocator () : _in_use (false) {}

    //  Non-copyable and non-movable (owns inline storage)
    handler_allocator (const handler_allocator &) = delete;
    handler_allocator &operator= (const handler_allocator &) = delete;

    void *allocate (std::size_t size)
    {
        if (!_in_use && size <= sizeof (_storage)) {
            _in_use = true;
            return &_storage;
        }
        //  Fall back to heap for larger allocations
        return ::operator new (size);
    }

    void deallocate (void *pointer)
    {
        if (pointer == &_storage) {
            _in_use = false;
        } else {
            ::operator delete (pointer);
        }
    }

  private:
    //  The size holds one Boost.Asio op node of a TCP async_read_some or
    //  async_write. A larger composed operation (TLS, WebSocket) falls back to
    //  the heap instead of making every connection carry its size.
    alignas (std::max_align_t) unsigned char _storage[256];
    bool _in_use;
};

template <typename T> class handler_alloc_std_allocator;

template <> class handler_alloc_std_allocator<void>
{
  public:
    typedef void value_type;
    typedef void *pointer;
    typedef const void *const_pointer;

    template <typename U> struct rebind
    {
        typedef handler_alloc_std_allocator<U> other;
    };

    explicit handler_alloc_std_allocator (handler_allocator *alloc = nullptr) noexcept :
        _allocator (alloc)
    {
    }

    explicit handler_alloc_std_allocator (handler_allocator &alloc) noexcept : _allocator (&alloc)
    {
    }

    template <typename U>
    handler_alloc_std_allocator (const handler_alloc_std_allocator<U> &other) noexcept :
        _allocator (other._allocator)
    {
    }

    bool operator== (const handler_alloc_std_allocator<void> &other) const noexcept
    {
        return _allocator == other._allocator;
    }

    bool operator!= (const handler_alloc_std_allocator<void> &other) const noexcept
    {
        return !(*this == other);
    }

  private:
    template <typename U> friend class handler_alloc_std_allocator;

    handler_allocator *_allocator;
};

template <typename T> class handler_alloc_std_allocator
{
  public:
    typedef T value_type;
    typedef T *pointer;
    typedef const T *const_pointer;
    typedef std::size_t size_type;
    typedef std::ptrdiff_t difference_type;

    template <typename U> struct rebind
    {
        typedef handler_alloc_std_allocator<U> other;
    };

    explicit handler_alloc_std_allocator (handler_allocator *alloc = nullptr) noexcept :
        _allocator (alloc)
    {
    }

    explicit handler_alloc_std_allocator (handler_allocator &alloc) noexcept : _allocator (&alloc)
    {
    }

    template <typename U>
    handler_alloc_std_allocator (const handler_alloc_std_allocator<U> &other) noexcept :
        _allocator (other._allocator)
    {
    }

    pointer allocate (size_type n)
    {
        //  Both the inline storage and ::operator new guarantee only this
        //  alignment.
        static_assert (alignof (T) <= alignof (std::max_align_t),
                       "over-aligned handler allocation is not supported");
        const std::size_t bytes = n * sizeof (T);
        if (_allocator)
            return static_cast<pointer> (_allocator->allocate (bytes));
        return static_cast<pointer> (::operator new (bytes));
    }

    void deallocate (pointer p, size_type)
    {
        if (_allocator)
            _allocator->deallocate (p);
        else
            ::operator delete (p);
    }

    bool operator== (const handler_alloc_std_allocator<T> &other) const noexcept
    {
        return _allocator == other._allocator;
    }

    bool operator!= (const handler_alloc_std_allocator<T> &other) const noexcept
    {
        return !(*this == other);
    }

  private:
    template <typename U> friend class handler_alloc_std_allocator;

    handler_allocator *_allocator;
};

} // namespace zlink

#endif // __ZLINK_ASIO_HANDLER_ALLOCATOR_HPP_INCLUDED__
