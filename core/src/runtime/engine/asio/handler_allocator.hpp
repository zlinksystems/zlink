/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_ASIO_HANDLER_ALLOCATOR_HPP_INCLUDED__
#define __ZLINK_ASIO_HANDLER_ALLOCATOR_HPP_INCLUDED__

//  Reused memory for async read/write operations.
//
//  Each asio_engine_t owns one handler_allocator per direction and wires it
//  into Boost.Asio via associated_allocator, so a started operation does not
//  allocate from the heap once the connection has settled.
//
//  Based on the ASIO "Custom Memory Allocation" example:
//  https://www.boost.org/doc/libs/release/doc/html/boost_asio/example/cpp11/allocation/server.cpp

#include <cstddef>
#include <memory>

namespace zlink
{

//  One reusable block, grown to the largest operation its transport starts.
//  A TCP operation node takes about 200 bytes and a composed WebSocket or TLS
//  one several times that, so each connection carries only what it needs.
//
//  One block per direction is enough: Asio frees the memory of a finished step
//  before it calls the handler or allocates the next step. Memory requested
//  while the block is taken comes from the heap.
//
//  Thread-safety: Each handler_allocator should be used by a single
//  engine's async operation slot. No synchronization is needed
//  since ASIO poll/run is single-threaded within an io_context.
class handler_allocator
{
  public:
    handler_allocator () : _block (nullptr), _capacity (0), _in_use (false) {}
    ~handler_allocator () { ::operator delete (_block); }

    //  Non-copyable and non-movable (owns the block)
    handler_allocator (const handler_allocator &) = delete;
    handler_allocator &operator= (const handler_allocator &) = delete;

    void *allocate (std::size_t size)
    {
        if (_in_use)
            return ::operator new (size);
        if (size > _capacity) {
            void *const grown = ::operator new (size);
            ::operator delete (_block);
            _block = grown;
            _capacity = size;
        }
        _in_use = true;
        return _block;
    }

    void deallocate (void *pointer)
    {
        if (pointer == _block)
            _in_use = false;
        else
            ::operator delete (pointer);
    }

  private:
    void *_block;
    std::size_t _capacity;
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
        //  ::operator new guarantees only this alignment.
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
