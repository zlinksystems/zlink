/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/errors/error.hpp>

#include <atomic>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <vector>

namespace zlink::framework::runtime::protocol
{
enum class record_kind_t : std::uint8_t
{
    service = 0x01,
    channel = 0x02,
};

inline constexpr std::size_t record_prefix_size = 5;

struct record_view_t
{
    record_kind_t kind;
    std::span<const std::byte> head;
    std::span<const std::byte> payload;
};

inline std::span<const std::byte> record_part_bytes (const zlink::message_t &part)
{
    return part.bytes ();
}

inline std::span<const std::byte> record_part_bytes (const std::vector<std::uint8_t> &part)
{
    return std::as_bytes (std::span (part));
}

inline record_view_t decode_record_bytes (std::span<const std::byte> bytes,
                                          std::optional<record_kind_t> expected)
{
    const auto malformed = [] {
        return framework_exception_t (framework_error_kind_t::protocol_error,
                                      "Malformed Framework record envelope");
    };
    if (bytes.size () < record_prefix_size)
        throw malformed ();
    const auto kind = static_cast<record_kind_t> (std::to_integer<std::uint8_t> (bytes.front ()));
    if ((kind != record_kind_t::service && kind != record_kind_t::channel)
        || (expected && kind != *expected))
        throw malformed ();
    std::uint32_t length = 0;
    for (const auto octet : bytes.subspan (1, 4))
        length = (length << 8) | std::to_integer<std::uint32_t> (octet);
    const auto body = bytes.subspan (record_prefix_size);
    if (length > body.size ())
        throw malformed ();
    return {kind, body.first (length), body.subspan (length)};
}

inline record_view_t decode_record (const zlink::message_t &part,
                                    std::optional<record_kind_t> expected = {})
{
    return decode_record_bytes (record_part_bytes (part), expected);
}

template <class Parts>
record_view_t decode_record (const Parts &parts, std::optional<record_kind_t> expected = {})
{
    if (parts.size () != 1)
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "Malformed Framework record envelope");
    return decode_record_bytes (record_part_bytes (parts.front ()), expected);
}

inline void
write_record_prefix (std::span<std::byte> bytes, record_kind_t kind, std::size_t head_size)
{
    if (head_size > std::numeric_limits<std::uint32_t>::max ())
        throw std::length_error ("Framework record head exceeds uint32");
    bytes[0] = static_cast<std::byte> (kind);
    for (std::size_t i = 1; i < record_prefix_size; ++i)
        bytes[i] = static_cast<std::byte> ((head_size >> ((4 - i) * 8)) & 0xff);
}

inline zlink::message_t
allocate_record (record_kind_t kind, std::size_t head_size, std::size_t payload_size)
{
    constexpr auto max = std::numeric_limits<std::size_t>::max ();
    if (head_size > std::numeric_limits<std::uint32_t>::max ()
        || head_size > max - record_prefix_size
        || payload_size > max - record_prefix_size - head_size)
        throw std::length_error ("Framework record exceeds addressable size");
    auto record = zlink::message_t::allocate (record_prefix_size + head_size + payload_size);
    if (!record.valid ())
        throw std::bad_alloc ();
    write_record_prefix (record.bytes (), kind, head_size);
    return record;
}

inline zlink::message_t encode_record (record_kind_t kind,
                                       std::span<const std::byte> head,
                                       std::span<const std::byte> payload = {})
{
    auto record = allocate_record (kind, head.size (), payload.size ());
    auto body = record.bytes ().subspan (record_prefix_size);
    if (!head.empty ())
        std::memcpy (body.data (), head.data (), head.size ());
    if (!payload.empty ())
        std::memcpy (body.data () + head.size (), payload.data (), payload.size ());
    return record;
}

inline std::span<const std::uint8_t> record_octets (std::span<const std::byte> bytes)
{
    return {reinterpret_cast<const std::uint8_t *> (bytes.data ()), bytes.size ()};
}

inline std::vector<std::uint8_t> encode_control_record (std::vector<std::uint8_t> head)
{
    const auto size = head.size ();
    head.insert (head.begin (), record_prefix_size, 0);
    write_record_prefix (std::as_writable_bytes (std::span (head)), record_kind_t::service, size);
    return head;
}

// A Core message may store its bytes inline. Take ownership before creating any slices
// and keep the owner alive until the last slice has been released.
class retained_message_t
{
  public:
    static auto take (zlink::message_t &&message)
    {
        return std::unique_ptr<retained_message_t, decltype (&release)> (
          new retained_message_t (std::move (message)), release);
    }

    std::span<const std::byte> bytes () const noexcept { return _message.bytes (); }

    zlink::message_t slice (std::size_t offset, std::size_t length)
    {
        if (length == 0)
            return {};
        _references.fetch_add (1, std::memory_order_relaxed);
        auto part = zlink::advanced::external_message_t::from (
          _message.bytes ().subspan (offset, length),
          [] (void *, void *hint) { release (static_cast<retained_message_t *> (hint)); }, this);
        if (!part.valid ()) {
            release (this);
            throw std::bad_alloc ();
        }
        return part;
    }

  private:
    explicit retained_message_t (zlink::message_t &&message) : _message (std::move (message)) {}

    static void release (retained_message_t *owner) noexcept
    {
        if (owner->_references.fetch_sub (1, std::memory_order_acq_rel) == 1)
            delete owner;
    }

    zlink::message_t _message;
    std::atomic_size_t _references{1};
};

inline zlink::message_t take_record_payload (zlink::message_t &&record, const record_view_t &view)
{
    if (view.payload.empty ())
        return {};
    return retained_message_t::take (std::move (record))
      ->slice (record_prefix_size + view.head.size (), view.payload.size ());
}

template <class Parts> zlink::message_t encode_record_parts (record_kind_t kind, const Parts &parts)
{
    if (parts.size () != 1 && parts.size () != 2)
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "Invalid logical record part count");
    return encode_record (kind, record_part_bytes (parts.front ()),
                          parts.size () == 2 ? record_part_bytes (parts[1])
                                             : std::span<const std::byte>{});
}

// Existing dispatch accepts separate logical header and body messages. Each view retains
// the original Core buffer, including when its small-message storage is inline.
inline void retain_record_fields (std::vector<zlink::message_t> &parts,
                                  const record_view_t &view,
                                  bool has_payload)
{
    const auto head_size = view.head.size ();
    const auto payload_size = view.payload.size ();
    auto owner = retained_message_t::take (std::move (parts.front ()));
    parts.front () = owner->slice (record_prefix_size, head_size);
    if (has_payload)
        parts.push_back (owner->slice (record_prefix_size + head_size, payload_size));
}

} // namespace zlink::framework::runtime::protocol
