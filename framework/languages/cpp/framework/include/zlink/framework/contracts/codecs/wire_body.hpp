/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

// EXPERIMENT (#56, plan B): a payload that was serialized into a Core buffer with headroom in
// front of it. The channel header is written backwards into that headroom so the wire record
// [marker][header length][header][body] is one contiguous range of the same buffer (no body
// copy). The buffer is shared by reference count between the payload message, this holder and
// the joined record, and is freed with the last reference.

#include <zlink/Contracts/Messaging/message.hpp>

#include <atomic>
#include <cstddef>
#include <span>
#include <utility>

namespace zlink::framework::detail
{
inline constexpr std::size_t wire_headroom = 512;

struct buffer_holder_t
{
    explicit buffer_holder_t (zlink::message_t &&message) : whole (std::move (message)) {}
    zlink::message_t whole;
    std::atomic<int> references{1};
};

inline void release_buffer_holder (void *, void *hint) noexcept
{
    auto *holder = static_cast<buffer_holder_t *> (hint);
    if (holder->references.fetch_sub (1, std::memory_order_acq_rel) == 1)
        delete holder;
}

// Owns one reference.
class buffer_ref_t
{
  public:
    buffer_ref_t () = default;
    explicit buffer_ref_t (buffer_holder_t *adopted) noexcept : _holder (adopted) {}
    buffer_ref_t (buffer_ref_t &&other) noexcept : _holder (std::exchange (other._holder, nullptr))
    {
    }
    buffer_ref_t &operator= (buffer_ref_t &&other) noexcept
    {
        if (this != &other) {
            reset ();
            _holder = std::exchange (other._holder, nullptr);
        }
        return *this;
    }
    buffer_ref_t (const buffer_ref_t &) = delete;
    buffer_ref_t &operator= (const buffer_ref_t &) = delete;
    ~buffer_ref_t () { reset (); }
    void reset () noexcept
    {
        if (_holder)
            release_buffer_holder (nullptr, std::exchange (_holder, nullptr));
    }
    buffer_holder_t *get () const noexcept { return _holder; }
    explicit operator bool () const noexcept { return _holder != nullptr; }

  private:
    buffer_holder_t *_holder = nullptr;
};

// A message that references [offset, offset + size) of the holder's buffer (takes a reference).
inline zlink::message_t
slice_message (buffer_holder_t &holder, std::size_t offset, std::size_t size)
{
    holder.references.fetch_add (1, std::memory_order_relaxed);
    try {
        return zlink::advanced::external_message_t::from (
          std::span<std::byte> (holder.whole.data () + offset, size), &release_buffer_holder,
          &holder);
    }
    catch (...) {
        holder.references.fetch_sub (1, std::memory_order_relaxed);
        throw;
    }
}

// The payload handed to a ClientServer send. A default-JSON payload may be a borrowed view of the
// serializing thread's scratch buffer: it is valid only until that thread serializes again, so the
// sender must consume it (join it into the wire record) before it returns, and any path that keeps
// the body longer calls own() first.
struct wire_body_t
{
    wire_body_t () = default;
    wire_body_t (zlink::message_t payload) : message (std::move (payload)) {}
    zlink::message_t message;
    std::span<const std::byte> borrowed;
    bool is_borrowed = false;
    std::size_t size () const noexcept { return is_borrowed ? borrowed.size () : message.size (); }
    void own ()
    {
        if (!is_borrowed)
            return;
        message = zlink::message_t::from (borrowed);
        borrowed = {};
        is_borrowed = false;
    }
};

// While alive on a thread, default-JSON encoding on that thread returns a borrowed payload.
class borrow_payload_scope_t
{
  public:
    explicit borrow_payload_scope_t (bool enable = true) noexcept : _previous (active ())
    {
        active () = enable;
    }
    ~borrow_payload_scope_t () { active () = _previous; }
    borrow_payload_scope_t (const borrow_payload_scope_t &) = delete;
    borrow_payload_scope_t &operator= (const borrow_payload_scope_t &) = delete;
    static bool &active () noexcept
    {
        static thread_local bool value = false;
        return value;
    }

  private:
    bool _previous;
};
} // namespace zlink::framework::detail
