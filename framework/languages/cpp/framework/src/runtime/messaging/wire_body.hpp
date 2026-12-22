/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/codecs/serializer.hpp>

namespace zlink::framework::detail
{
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
    explicit borrow_payload_scope_t (bool enable = true) noexcept :
        _previous (borrow_payload_active ())
    {
        borrow_payload_active () = enable;
    }
    ~borrow_payload_scope_t () { borrow_payload_active () = _previous; }
    borrow_payload_scope_t (const borrow_payload_scope_t &) = delete;
    borrow_payload_scope_t &operator= (const borrow_payload_scope_t &) = delete;

  private:
    bool _previous;
};
inline wire_body_t encoded_payload_to_wire_body (encoded_payload_t &&payload)
{
    wire_body_t body;
    if (const auto *view = std::get_if<std::span<const std::byte>> (&payload._storage)) {
        body.borrowed = *view;
        body.is_borrowed = true;
        return body;
    }
    body.message = encoded_payload_to_raw (std::move (payload));
    return body;
}

} // namespace zlink::framework::detail
