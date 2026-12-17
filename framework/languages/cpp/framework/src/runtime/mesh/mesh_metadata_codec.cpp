/* SPDX-License-Identifier: Elastic-2.0 */

#include "service_wire_validator.generated.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include <google/protobuf/wire_format_lite.h>
#include <zlink/framework/detail/utf8.hpp>

#include <zlink/framework/contracts/errors/error.hpp>

#include <limits>
#include <string_view>

namespace zlink::framework::detail
{

namespace
{

constexpr std::uint8_t version = 1;

[[noreturn]] void invalid_metadata (std::string message)
{
    throw framework_exception_t (framework_error_kind_t::protocol_error, std::move (message));
}

} // namespace

bool mesh_metadata_codec_t::add_field13 (std::size_t &size,
                                         std::string_view key,
                                         std::string_view value)
{
    using wire_t = google::protobuf::internal::WireFormatLite;
    const auto field_size = [] (std::string_view field) -> std::size_t {
        return field.empty () ? 0 : 1 + wire_t::LengthDelimitedSize (field.size ());
    };
    const auto entry_size = 1 + wire_t::LengthDelimitedSize (field_size (key) + field_size (value));
    if (entry_size > runtime::protocol::service_wire::BOUNDS.metadataBytes - size)
        return false;
    size += entry_size;
    return true;
}

std::vector<std::uint8_t>
mesh_metadata_codec_t::encode (const std::map<std::string, std::string> &metadata)
{
    if (metadata.empty ())
        return {};
    if (metadata.size () > std::numeric_limits<std::uint8_t>::max ())
        invalid_metadata ("application metadata may contain at most 255 entries");

    std::size_t size = 2;
    std::size_t field13_bytes = 0;
    for (const auto &[key, value] : metadata) {
        if (key.empty () || key.size () > std::numeric_limits<std::uint8_t>::max ()
            || !zlink::framework::detail::is_valid_non_nul_utf8 (key)) {
            invalid_metadata ("application metadata keys must contain 1..255 non-NUL UTF-8 bytes");
        }
        if (value.size () > std::numeric_limits<std::uint16_t>::max ()
            || !zlink::framework::detail::is_valid_non_nul_utf8 (value)) {
            invalid_metadata (
              "application metadata values must contain at most 65535 non-NUL UTF-8 bytes");
        }
        size += 1 + key.size () + 2 + value.size ();
        if (!add_field13 (field13_bytes, key, value))
            invalid_metadata ("encoded application metadata exceeds 1024 bytes");
    }

    std::vector<std::uint8_t> encoded;
    encoded.reserve (size);
    encoded.push_back (version);
    encoded.push_back (static_cast<std::uint8_t> (metadata.size ()));
    for (const auto &[key, value] : metadata) {
        encoded.push_back (static_cast<std::uint8_t> (key.size ()));
        encoded.insert (encoded.end (), key.begin (), key.end ());
        encoded.push_back (static_cast<std::uint8_t> ((value.size () >> 8u) & 0xffu));
        encoded.push_back (static_cast<std::uint8_t> (value.size () & 0xffu));
        encoded.insert (encoded.end (), value.begin (), value.end ());
    }
    return encoded;
}

bool mesh_metadata_codec_t::decode (const std::vector<std::uint8_t> &encoded,
                                    std::map<std::string, std::string> &metadata)
{
    metadata.clear ();
    if (encoded.empty ())
        return true;
    if (encoded.size () < 2
        || encoded.size () > runtime::protocol::service_wire::BOUNDS.metadataBytes
        || encoded[0] != version)
        return false;

    const std::size_t count = encoded[1];
    std::size_t offset = 2;
    std::size_t field13_bytes = 0;
    for (std::size_t entry = 0; entry < count; ++entry) {
        if (offset >= encoded.size ())
            return false;
        const std::size_t key_size = encoded[offset++];
        if (key_size == 0 || offset + key_size > encoded.size ())
            return false;
        std::string key (encoded.begin () + static_cast<std::ptrdiff_t> (offset),
                         encoded.begin () + static_cast<std::ptrdiff_t> (offset + key_size));
        offset += key_size;
        if (!zlink::framework::detail::is_valid_non_nul_utf8 (key) || offset + 2 > encoded.size ())
            return false;
        const std::size_t value_size =
          (static_cast<std::size_t> (encoded[offset]) << 8u) | encoded[offset + 1];
        offset += 2;
        if (offset + value_size > encoded.size ())
            return false;
        std::string value (encoded.begin () + static_cast<std::ptrdiff_t> (offset),
                           encoded.begin () + static_cast<std::ptrdiff_t> (offset + value_size));
        offset += value_size;
        if (!add_field13 (field13_bytes, key, value)
            || !zlink::framework::detail::is_valid_non_nul_utf8 (value)
            || !metadata.emplace (std::move (key), std::move (value)).second)
            return false;
    }
    return offset == encoded.size ();
}

} // namespace zlink::framework::detail
