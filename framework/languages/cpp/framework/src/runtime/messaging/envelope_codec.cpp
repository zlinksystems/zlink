/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/messaging/envelope_codec.hpp"

#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/protocol/record_envelope.hpp"

#include <channel-header-v1.pb.h>
#include <google/protobuf/wire_format_lite.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace zlink::framework::runtime::protocol
{

struct application_envelope_encoder_t::state_t
{
    channel::v1::ChannelHeader header;
    zlink::message_t body;
    std::shared_ptr<const detail::request_type_plan_t> type;
    std::shared_ptr<const std::string> channel_fields;
    std::array<std::string_view, 2> fixed_fields;
};

} // namespace zlink::framework::runtime::protocol

namespace zlink::framework::runtime::messaging
{

message_parts_t message_parts_t::single (zlink::message_t part)
{
    message_parts_t result;
    result._parts = std::move (part);
    return result;
}

message_parts_t::message_parts_t (zlink::message_t header, zlink::message_t body)
{
    auto &parts = std::get<std::vector<zlink::message_t>> (_parts);
    parts.reserve (2);
    parts.push_back (std::move (header));
    parts.push_back (std::move (body));
}

message_parts_t::message_parts_t (std::vector<zlink::message_t> parts) : _parts (std::move (parts))
{
}

message_parts_t
message_parts_t::from_envelope_encoder (protocol::application_envelope_encoder_t encode)
{
    message_parts_t result;
    result._parts = std::move (encode);
    return result;
}

protocol::application_payload_t message_parts_t::take_application_payload () &&
{
    if (auto *encode = std::get_if<protocol::application_envelope_encoder_t> (&_parts))
        return protocol::application_payload_t::from_envelope_encoder (std::move (*encode));
    return protocol::application_payload_t::from_parts (std::move (*this).take_items ());
}

message_parts_t::message_parts_t (const message_parts_t &other)
{
    if (const auto *encode =
          std::get_if<protocol::application_envelope_encoder_t> (&other._parts)) {
        _parts = *encode;
        return;
    }
    if (const auto *single = std::get_if<zlink::message_t> (&other._parts)) {
        _parts = single->copy ();
        return;
    }
    if (!std::holds_alternative<std::span<const std::span<const std::byte>>> (other._parts)) {
        _parts = other.items ();
        return;
    }
    auto &parts = std::get<std::vector<zlink::message_t>> (_parts);
    parts.reserve (other.size ());
    for (std::size_t index = 0; index < other.size (); ++index)
        parts.push_back (zlink::message_t::from (other.part_bytes (index)));
}

message_parts_t &message_parts_t::operator= (const message_parts_t &other)
{
    if (this != &other)
        *this = message_parts_t (other);
    return *this;
}

message_parts_t message_parts_t::borrow (const std::vector<zlink::message_t> &parts)
{
    message_parts_t result;
    result._parts = &parts;
    return result;
}

message_parts_t message_parts_t::borrow (std::span<const std::span<const std::byte>> parts)
{
    message_parts_t result;
    result._parts = parts;
    return result;
}

std::size_t message_parts_t::size () const noexcept
{
    return std::visit (
      [] (const auto &parts) {
          if constexpr (std::is_same_v<std::decay_t<decltype (parts)>,
                                       protocol::application_envelope_encoder_t>)
              return std::size_t{2};
          else if constexpr (std::is_same_v<std::decay_t<decltype (parts)>, zlink::message_t>)
              return std::size_t{1};
          else if constexpr (std::is_pointer_v<std::decay_t<decltype (parts)>>)
              return parts->size ();
          else
              return parts.size ();
      },
      _parts);
}

const std::vector<zlink::message_t> &message_parts_t::items () const
{
    if (auto *encode = std::get_if<protocol::application_envelope_encoder_t> (&_parts))
        _parts = protocol::decode_service_multipart (encode->encode_service_payload ());
    if (auto *single = std::get_if<zlink::message_t> (&_parts)) {
        std::vector<zlink::message_t> vec;
        vec.reserve (1);
        vec.push_back (std::move (*single));
        _parts = std::move (vec);
    }
    if (const auto *parts = std::get_if<const std::vector<zlink::message_t> *> (&_parts))
        return **parts;
    return std::get<std::vector<zlink::message_t>> (_parts);
}

std::vector<zlink::message_t> message_parts_t::take_items () &&
{
    if (auto *encode = std::get_if<protocol::application_envelope_encoder_t> (&_parts))
        return protocol::decode_service_multipart (encode->encode_service_payload ());
    if (auto *single = std::get_if<zlink::message_t> (&_parts)) {
        std::vector<zlink::message_t> vec;
        vec.reserve (1);
        vec.push_back (std::move (*single));
        return vec;
    }
    if (auto *parts = std::get_if<std::vector<zlink::message_t>> (&_parts))
        return std::move (*parts);
    return std::move (message_parts_t (*this)).take_items ();
}

std::span<const std::byte> message_parts_t::part_bytes (std::size_t index) const
{
    if (index >= size ())
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "ZLink envelope part is missing");
    if (const auto *single = std::get_if<zlink::message_t> (&_parts))
        return single->bytes ();
    if (const auto *parts = std::get_if<std::span<const std::span<const std::byte>>> (&_parts))
        return (*parts)[index];
    return items ()[index].bytes ();
}

const zlink::message_t &message_parts_t::operator[] (std::size_t index) const
{
    if (index >= size ())
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "ZLink envelope part is missing");
    if (const auto *single = std::get_if<zlink::message_t> (&_parts))
        return *single;
    return items ()[index];
}

message_parts_t envelope_codec_t::encode_raw_body_parts (const envelope_header_t &header,
                                                         zlink::message_t body) const
{
    return message_parts_t (encode_header (header), std::move (body));
}

message_parts_t envelope_codec_t::encode_parts (const envelope_header_t &header,
                                                std::type_index body_type,
                                                const void *body,
                                                const serializer_registry_t &serializers) const
{
    if (body == nullptr) {
        return encode_raw_body_parts (header, zlink::message_t::from (""));
    }
    const auto content_type = serializers.content_type (body_type);
    auto encoded = detail::encoded_payload_to_raw (serializers.serialize (body_type, body));
    return message_parts_t (encode_header (header, content_type), std::move (encoded));
}

const envelope_metadata_t::map_t &envelope_metadata_t::values () const
{
    if (_values)
        return *_values;
    static const map_t empty;
    return empty;
}

namespace
{

bool valid_utf8_impl (std::string_view text, bool reject_nul) noexcept
{
    const char *const data = text.data ();
    const std::size_t size = text.size ();
    std::size_t index = 0;
    constexpr std::uint64_t high = 0x8080808080808080ULL;
    constexpr std::uint64_t ones = 0x0101010101010101ULL;
    while (size - index >= 8) {
        std::uint64_t word;
        std::memcpy (&word, data + index, sizeof word);
        std::uint64_t bad = word & high;
        if (reject_nul)
            bad |= (word - ones) & ~word & high;
        if (bad != 0)
            break;
        index += 8;
    }
    while (index < size) {
        const auto lead = static_cast<unsigned char> (data[index++]);
        if (lead < 0x80) {
            if (reject_nul && lead == 0)
                return false;
            continue;
        }
        const std::size_t remaining = lead >= 0xc2 && lead <= 0xdf   ? 1
                                      : lead >= 0xe0 && lead <= 0xef ? 2
                                      : lead >= 0xf0 && lead <= 0xf4 ? 3
                                                                     : 0;
        if (remaining == 0 || size - index < remaining)
            return false;
        const auto second = static_cast<unsigned char> (data[index]);
        if ((lead == 0xe0 && second < 0xa0) || (lead == 0xed && second >= 0xa0)
            || (lead == 0xf0 && second < 0x90) || (lead == 0xf4 && second >= 0x90))
            return false;
        for (std::size_t part = 0; part < remaining; ++part) {
            const auto byte = static_cast<unsigned char> (data[index++]);
            if (byte < 0x80 || byte > 0xbf)
                return false;
        }
    }
    return true;
}

bool valid_utf8 (std::string_view text) noexcept
{
    return valid_utf8_impl (text, false);
}

bool valid_string (std::string_view value) noexcept
{
    return valid_utf8_impl (value, true);
}

// Wire parsing checks UTF-8; rejection context also excludes strings containing NUL.
bool valid_nul_free_string (std::string_view value) noexcept
{
    return value.find ('\0') == std::string_view::npos;
}

bool valid_correlation_id (std::string_view value) noexcept
{
    const std::size_t size = value.size ();
    if (size == 0 || size > 64)
        return false;
    const char *const data = value.data ();
    std::size_t index = 0;
    constexpr std::uint64_t high = 0x8080808080808080ULL;
    while (size - index >= 8) {
        std::uint64_t word;
        std::memcpy (&word, data + index, sizeof word);
        if ((word & high) != 0)
            return false;
        index += 8;
    }
    for (; index < size; ++index) {
        if (static_cast<unsigned char> (data[index]) > 0x7f)
            return false;
    }
    return true;
}

using channel_header_proto_t = zlink::framework::channel::v1::ChannelHeader;

struct header_presence_t
{
    bool correlation_id = false;
    bool metadata_duplicate = false;
    bool has_nul = false;
};

result_t<void> validate_protocol_header (const envelope_header_t &header,
                                         bool capture_flow,
                                         std::string_view content_type,
                                         std::optional<std::string_view> flow_id_override = {},
                                         std::optional<flow_origin_t> flow_origin_override = {},
                                         bool *metadata_invalid = nullptr,
                                         const header_presence_t *presence = nullptr)
{
    if (metadata_invalid)
        *metadata_invalid = false;
    if (header.kind < message_kind_t::request || header.kind > message_kind_t::error)
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "ZLink envelope header kind is invalid");
    if (!presence || presence->has_nul) {
        const auto valid_text = [presence] (std::string_view value) {
            return presence ? valid_nul_free_string (value) : valid_string (value);
        };
        const auto valid_optional = [&valid_text] (const std::optional<header_text_t> &value) {
            return !value || valid_text (*value);
        };
        if (!valid_text (header.channel_name) || !valid_text (header.message_name)
            || !valid_text (content_type) || !valid_optional (header.deadline)
            || !valid_optional (header.error_code) || !valid_optional (header.error_message)
            || !valid_optional (header.source) || !valid_optional (header.topic))
            return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                            "ZLink envelope header string is invalid");
    }
    if (!header.metadata.empty () || (presence && presence->metadata_duplicate)) {
        const auto valid_text = [presence] (std::string_view value) {
            return presence ? valid_nul_free_string (value) : valid_string (value);
        };
        std::size_t encoded_metadata_size = 0;
        const auto validate_metadata_entry = [&] (std::string_view key,
                                                  std::string_view value) -> result_t<void> {
            if (key.empty () || !valid_text (key) || !valid_text (value)) {
                if (metadata_invalid)
                    *metadata_invalid = true;
                return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                                "ZLink envelope metadata key/value is invalid");
            }
            if (!zlink::framework::detail::mesh_metadata_codec_t::add_field13 (
                  encoded_metadata_size, key, value)) {
                if (metadata_invalid)
                    *metadata_invalid = true;
                return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                                "ZLink envelope metadata exceeds 1024 bytes");
            }
            return result_t<void>::success ();
        };
        if (presence && presence->metadata_duplicate) {
            if (metadata_invalid)
                *metadata_invalid = true;
            return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                            "ZLink envelope metadata key is duplicated");
        }
        for (const auto &[key, value] : header.metadata) {
            auto valid = validate_metadata_entry (key, value);
            if (!valid)
                return valid;
        }
    }
    if (capture_flow) {
        const bool has_flow_id = flow_id_override || header.flow_id;
        const bool has_flow_origin = flow_origin_override || header.flow_origin;
        const auto flow_id = flow_id_override ? std::string_view (*flow_id_override)
                             : header.flow_id ? std::string_view (*header.flow_id)
                                              : std::string_view{};
        const auto flow_origin = static_cast<std::uint8_t> (flow_origin_override.value_or (
          header.flow_origin.value_or (static_cast<flow_origin_t> (0))));
        if (has_flow_id != has_flow_origin)
            return result_t<void>::failure (
              framework_error_kind_t::protocol_error,
              "ZLink envelope flow id and origin must be present together");
        if (has_flow_id && !flow_id_t::is_valid (flow_id))
            return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                            "ZLink envelope flow id must be UUIDv7");
        if (has_flow_origin && (flow_origin < 1 || flow_origin > 4))
            return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                            "ZLink envelope flow origin is invalid");
    }
    const bool has_correlation_id =
      presence ? presence->correlation_id : !header.correlation_id.empty ();
    if (has_correlation_id && !valid_correlation_id (header.correlation_id))
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "ZLink envelope correlationId must be 1..64 byte ASCII");
    return result_t<void>::success ();
}

using metadata_entry_proto_t = zlink::framework::channel::v1::MetadataEntry;

static_assert (channel_header_proto_t::kKindFieldNumber == 1);
static_assert (channel_header_proto_t::kChannelNameFieldNumber == 2);
static_assert (channel_header_proto_t::kMessageNameFieldNumber == 3);
static_assert (channel_header_proto_t::kContentTypeFieldNumber == 4);
static_assert (channel_header_proto_t::kCorrelationIdFieldNumber == 5);
static_assert (channel_header_proto_t::kDeadlineFieldNumber == 6);
static_assert (channel_header_proto_t::kErrorCodeFieldNumber == 7);
static_assert (channel_header_proto_t::kErrorMessageFieldNumber == 8);
static_assert (channel_header_proto_t::kFlowIdFieldNumber == 9);
static_assert (channel_header_proto_t::kFlowOriginFieldNumber == 10);
static_assert (channel_header_proto_t::kSourceFieldNumber == 11);
static_assert (channel_header_proto_t::kTopicFieldNumber == 12);
static_assert (channel_header_proto_t::kMetadataFieldNumber == 13);
static_assert (metadata_entry_proto_t::kKeyFieldNumber == 1);
static_assert (metadata_entry_proto_t::kValueFieldNumber == 2);

inline bool read_varint32_fast (const std::uint8_t *&cursor,
                                const std::uint8_t *end,
                                std::uint32_t &out) noexcept
{
    if (cursor >= end)
        return false;
    std::uint32_t b = *cursor++;
    if (b < 0x80u) {
        out = b;
        return true;
    }
    std::uint32_t result = b & 0x7fu;
    for (int shift = 7; shift < 35; shift += 7) {
        if (cursor >= end)
            return false;
        b = *cursor++;
        result |= (b & 0x7fu) << shift;
        if (b < 0x80u) {
            out = result;
            return true;
        }
    }
    // Consume sign-extended upper bytes (5..9) of negative 32-bit varints.
    for (int i = 0; i < 5; ++i) {
        if (cursor >= end)
            return false;
        if (*cursor++ < 0x80u) {
            out = result;
            return true;
        }
    }
    return false;
}

inline bool skip_varint64_fast (const std::uint8_t *&cursor, const std::uint8_t *end) noexcept
{
    for (int i = 0; i < 10; ++i) {
        if (cursor >= end)
            return false;
        if (*cursor++ < 0x80u)
            return true;
    }
    return false;
}

inline bool read_length_delimited_fast (const std::uint8_t *&cursor,
                                        const std::uint8_t *end,
                                        std::string_view &out) noexcept
{
    std::uint32_t length = 0;
    if (!read_varint32_fast (cursor, end, length)
        || length > static_cast<std::size_t> (end - cursor))
        return false;
    out = std::string_view (reinterpret_cast<const char *> (cursor), length);
    cursor += length;
    return true;
}

bool read_wire_string_view (google::protobuf::io::CodedInputStream &input, std::string_view &value)
{
    std::uint32_t length = 0;
    if (!input.ReadVarint32 (&length))
        return false;
    if (length == 0) {
        value = {};
        return true;
    }
    const void *data = nullptr;
    int available = 0;
    if (!input.GetDirectBufferPointer (&data, &available)
        || length > static_cast<std::uint32_t> (available))
        return false;
    value = std::string_view (static_cast<const char *> (data), length);
    return input.Skip (static_cast<int> (length));
}

bool parse_metadata_entry_view (std::string_view bytes,
                                std::string &key,
                                std::string &value,
                                bool &has_nul)
{
    const auto *cursor = reinterpret_cast<const std::uint8_t *> (bytes.data ());
    const auto *end = cursor + bytes.size ();
    while (cursor < end) {
        std::uint32_t tag = 0;
        if (!read_varint32_fast (cursor, end, tag) || tag == 0)
            return false;
        const auto field = tag >> 3u;
        const auto wire = tag & 7u;
        if ((field == 1u || field == 2u) && wire == 2u) {
            std::string_view text;
            if (!read_length_delimited_fast (cursor, end, text))
                return false;
            if (!valid_utf8_impl (text, true)) {
                if (!valid_utf8_impl (text, false))
                    return false;
                has_nul = true;
            }
            auto &destination = field == 1u ? key : value;
            destination.assign (text.data (), text.size ());
        } else if (wire == 0u) {
            if (!skip_varint64_fast (cursor, end))
                return false;
        } else if (wire == 1u) {
            if (static_cast<std::size_t> (end - cursor) < 8)
                return false;
            cursor += 8;
        } else if (wire == 2u) {
            std::string_view skipped;
            if (!read_length_delimited_fast (cursor, end, skipped))
                return false;
        } else if (wire == 5u) {
            if (static_cast<std::size_t> (end - cursor) < 4)
                return false;
            cursor += 4;
        } else {
            return false;
        }
    }
    return cursor == end;
}

bool parse_channel_header_coded_fallback (std::span<const std::byte> bytes,
                                          bool capture_flow,
                                          bool view_text,
                                          envelope_header_t &header,
                                          header_presence_t &presence)
{
    header = envelope_header_t{.content_type = {}};
    header.kind = static_cast<message_kind_t> (0);
    presence = {};
    using wire_t = google::protobuf::internal::WireFormatLite;
    google::protobuf::io::ArrayInputStream stream (bytes.data (), static_cast<int> (bytes.size ()),
                                                   std::max (1, static_cast<int> (bytes.size ())));
    google::protobuf::io::CodedInputStream input (&stream);
    const auto decoded_text = [view_text] (std::string_view text) {
        return view_text ? header_text_t::view (text) : header_text_t (text);
    };
    for (std::uint32_t tag = input.ReadTag (); tag != 0; tag = input.ReadTag ()) {
        const auto field = wire_t::GetTagFieldNumber (tag);
        const auto wire = wire_t::GetTagWireType (tag);
        if (field == channel_header_proto_t::kKindFieldNumber && wire == wire_t::WIRETYPE_VARINT) {
            std::uint32_t value = 0;
            if (!input.ReadVarint32 (&value))
                return false;
            header.kind = static_cast<message_kind_t> (static_cast<std::int32_t> (value));
        } else if (wire == wire_t::WIRETYPE_LENGTH_DELIMITED
                   && ((field >= channel_header_proto_t::kChannelNameFieldNumber
                        && field <= channel_header_proto_t::kFlowIdFieldNumber)
                       || field == channel_header_proto_t::kSourceFieldNumber
                       || field == channel_header_proto_t::kTopicFieldNumber)) {
            std::string_view text;
            if (!read_wire_string_view (input, text))
                return false;
            if (!valid_utf8_impl (text, true)) {
                if (!valid_utf8_impl (text, false))
                    return false;
                presence.has_nul = true;
            }
            switch (field) {
                case channel_header_proto_t::kChannelNameFieldNumber:
                    header.channel_name = decoded_text (text);
                    break;
                case channel_header_proto_t::kMessageNameFieldNumber:
                    header.message_name = decoded_text (text);
                    break;
                case channel_header_proto_t::kContentTypeFieldNumber:
                    header.content_type = decoded_text (text);
                    break;
                case channel_header_proto_t::kCorrelationIdFieldNumber:
                    header.correlation_id = decoded_text (text);
                    presence.correlation_id = true;
                    break;
                case channel_header_proto_t::kDeadlineFieldNumber:
                    header.deadline = decoded_text (text);
                    break;
                case channel_header_proto_t::kErrorCodeFieldNumber:
                    header.error_code = decoded_text (text);
                    break;
                case channel_header_proto_t::kErrorMessageFieldNumber:
                    header.error_message = decoded_text (text);
                    break;
                case channel_header_proto_t::kFlowIdFieldNumber:
                    if (capture_flow)
                        header.flow_id = decoded_text (text);
                    break;
                case channel_header_proto_t::kSourceFieldNumber:
                    header.source = decoded_text (text);
                    break;
                case channel_header_proto_t::kTopicFieldNumber:
                    header.topic = decoded_text (text);
                    break;
                default:
                    break;
            }
        } else if (field == channel_header_proto_t::kFlowOriginFieldNumber
                   && wire == wire_t::WIRETYPE_VARINT) {
            std::uint32_t value = 0;
            if (!input.ReadVarint32 (&value))
                return false;
            if (capture_flow)
                header.flow_origin = static_cast<flow_origin_t> (static_cast<std::int32_t> (value));
        } else if (field == channel_header_proto_t::kMetadataFieldNumber
                   && wire == wire_t::WIRETYPE_LENGTH_DELIMITED) {
            std::string_view entry_bytes;
            if (!read_wire_string_view (input, entry_bytes))
                return false;
            std::string key;
            std::string value;
            if (!parse_metadata_entry_view (entry_bytes, key, value, presence.has_nul))
                return false;
            if (!header.metadata.emplace (std::move (key), std::move (value)).second)
                presence.metadata_duplicate = true;
        } else if (!wire_t::SkipField (&input, tag)) {
            return false;
        }
    }
    return input.ConsumedEntireMessage ();
}

bool parse_channel_header_view (std::span<const std::byte> bytes,
                                bool capture_flow,
                                bool view_text,
                                envelope_header_t &header,
                                header_presence_t &presence)
{
    const auto *cursor = reinterpret_cast<const std::uint8_t *> (bytes.data ());
    const auto *end = cursor + bytes.size ();
    const auto decoded_text = [view_text] (std::string_view text) {
        return view_text ? header_text_t::view (text) : header_text_t (text);
    };
    while (cursor < end) {
        std::uint32_t tag = 0;
        if (!read_varint32_fast (cursor, end, tag) || tag == 0)
            return false;
        const auto field = tag >> 3u;
        const auto wire = tag & 7u;
        if (field == 1u && wire == 0u) {
            std::uint32_t value = 0;
            if (!read_varint32_fast (cursor, end, value))
                return false;
            header.kind = static_cast<message_kind_t> (static_cast<std::int32_t> (value));
        } else if (wire == 2u && ((field >= 2u && field <= 9u) || field == 11u || field == 12u)) {
            std::string_view text;
            if (!read_length_delimited_fast (cursor, end, text))
                return false;
            if (!valid_utf8_impl (text, true)) {
                if (!valid_utf8_impl (text, false))
                    return false;
                presence.has_nul = true;
            }
            switch (field) {
                case 2u:
                    header.channel_name = decoded_text (text);
                    break;
                case 3u:
                    header.message_name = decoded_text (text);
                    break;
                case 4u:
                    header.content_type = decoded_text (text);
                    break;
                case 5u:
                    header.correlation_id = decoded_text (text);
                    presence.correlation_id = true;
                    break;
                case 6u:
                    header.deadline = decoded_text (text);
                    break;
                case 7u:
                    header.error_code = decoded_text (text);
                    break;
                case 8u:
                    header.error_message = decoded_text (text);
                    break;
                case 9u:
                    if (capture_flow)
                        header.flow_id = decoded_text (text);
                    break;
                case 11u:
                    header.source = decoded_text (text);
                    break;
                case 12u:
                    header.topic = decoded_text (text);
                    break;
                default:
                    break;
            }
        } else if (field == 10u && wire == 0u) {
            std::uint32_t value = 0;
            if (!read_varint32_fast (cursor, end, value))
                return false;
            if (capture_flow)
                header.flow_origin = static_cast<flow_origin_t> (static_cast<std::int32_t> (value));
        } else if (field == 13u && wire == 2u) {
            std::string_view entry_bytes;
            if (!read_length_delimited_fast (cursor, end, entry_bytes))
                return false;
            std::string key;
            std::string value;
            if (!parse_metadata_entry_view (entry_bytes, key, value, presence.has_nul))
                return false;
            if (!header.metadata.emplace (std::move (key), std::move (value)).second)
                presence.metadata_duplicate = true;
        } else if (wire == 0u) {
            if (!skip_varint64_fast (cursor, end))
                return false;
        } else if (wire == 1u) {
            if (static_cast<std::size_t> (end - cursor) < 8)
                return false;
            cursor += 8;
        } else if (wire == 2u) {
            std::string_view skipped;
            if (!read_length_delimited_fast (cursor, end, skipped))
                return false;
        } else if (wire == 5u) {
            if (static_cast<std::size_t> (end - cursor) < 4)
                return false;
            cursor += 4;
        } else {
            return parse_channel_header_coded_fallback (bytes, capture_flow, view_text, header,
                                                        presence);
        }
    }
    return cursor == end;
}

inline std::size_t varint32_size (std::uint32_t value) noexcept
{
    std::size_t n = 1;
    while (value >= 0x80u) {
        value >>= 7u;
        ++n;
    }
    return n;
}

inline std::uint8_t *write_varint32 (std::uint8_t *dst, std::uint32_t value) noexcept
{
    while (value >= 0x80u) {
        *dst++ = static_cast<std::uint8_t> ((value & 0x7fu) | 0x80u);
        value >>= 7u;
    }
    *dst++ = static_cast<std::uint8_t> (value);
    return dst;
}

inline std::size_t string_field_size (std::string_view value) noexcept
{
    const auto len = static_cast<std::uint32_t> (value.size ());
    return 1u + varint32_size (len) + value.size ();
}

inline std::uint8_t *
write_string_field (std::uint8_t *dst, std::uint8_t tag, std::string_view value) noexcept
{
    *dst++ = tag;
    dst = write_varint32 (dst, static_cast<std::uint32_t> (value.size ()));
    if (!value.empty ()) {
        std::memcpy (dst, value.data (), value.size ());
        dst += value.size ();
    }
    return dst;
}

zlink::message_t encode_header_direct (const envelope_header_t &header,
                                       std::string_view content_type,
                                       std::array<std::string_view, 2> fixed_fields,
                                       std::optional<protocol::record_kind_t> record_kind = {},
                                       std::span<const std::byte> payload = {})
{
    const auto &flow = flow_context_t::current ();
    const bool stamp = !header.flow_id && flow && !flow->flow_id.empty ();
    const auto flow_id = stamp ? std::optional<std::string_view> (flow->flow_id)
                               : std::optional<std::string_view> (header.flow_id);
    const auto flow_origin =
      stamp ? std::optional<flow_origin_t> (flow->origin) : header.flow_origin;
    auto valid = validate_protocol_header (header, true, content_type, flow_id, flow_origin);
    if (!valid)
        throw framework_exception_t (valid.error_kind (), valid.error ()->what ());

    const std::string_view channel_name = header.channel_name;
    const std::string_view message_name = header.message_name;
    const std::string_view correlation_id = header.correlation_id;
    const bool use_fixed = !fixed_fields.front ().empty ();

    std::size_t total = 0;
    if (use_fixed) {
        total += fixed_fields[0].size () + fixed_fields[1].size ();
    } else {
        const auto kind_val = static_cast<std::uint32_t> (header.kind);
        if (kind_val != 0)
            total += 1u + varint32_size (kind_val);
        if (!channel_name.empty ())
            total += string_field_size (channel_name);
        if (!message_name.empty ())
            total += string_field_size (message_name);
        if (!content_type.empty ())
            total += string_field_size (content_type);
    }
    if (!correlation_id.empty ())
        total += string_field_size (correlation_id);
    if (header.deadline)
        total += string_field_size (*header.deadline);
    if (header.error_code)
        total += string_field_size (*header.error_code);
    if (header.error_message)
        total += string_field_size (*header.error_message);
    if (flow_id)
        total += string_field_size (*flow_id);
    if (flow_origin)
        total += 1u + varint32_size (static_cast<std::uint32_t> (*flow_origin));
    if (header.source)
        total += string_field_size (*header.source);
    if (header.topic)
        total += string_field_size (*header.topic);
    if (!header.metadata.empty ()) {
        for (const auto &[key, value] : header.metadata) {
            std::size_t entry_size = 0;
            if (!key.empty ())
                entry_size += string_field_size (key);
            if (!value.empty ())
                entry_size += string_field_size (value);
            total += 1u + varint32_size (static_cast<std::uint32_t> (entry_size)) + entry_size;
        }
    }
    if (total > static_cast<std::size_t> (std::numeric_limits<int>::max ()))
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "ZLink envelope header is too large");

    zlink::message_t message;
    std::uint8_t *dst = nullptr;
    if (record_kind) {
        message = protocol::allocate_record (*record_kind, total, payload.size ());
        dst = reinterpret_cast<std::uint8_t *> (message.data ()) + protocol::record_prefix_size;
    } else {
        message = zlink::message_t::allocate (total);
        if (!message.valid ())
            throw std::bad_alloc ();
        dst = reinterpret_cast<std::uint8_t *> (message.data ());
    }
    if (use_fixed) {
        for (const auto fields : fixed_fields) {
            if (!fields.empty ()) {
                std::memcpy (dst, fields.data (), fields.size ());
                dst += fields.size ();
            }
        }
    } else {
        const auto kind_val = static_cast<std::uint32_t> (header.kind);
        if (kind_val != 0) {
            *dst++ = 0x08u;
            dst = write_varint32 (dst, kind_val);
        }
        if (!channel_name.empty ())
            dst = write_string_field (dst, 0x12u, channel_name);
        if (!message_name.empty ())
            dst = write_string_field (dst, 0x1au, message_name);
        if (!content_type.empty ())
            dst = write_string_field (dst, 0x22u, content_type);
    }
    if (!correlation_id.empty ())
        dst = write_string_field (dst, 0x2au, correlation_id);
    if (header.deadline)
        dst = write_string_field (dst, 0x32u, *header.deadline);
    if (header.error_code)
        dst = write_string_field (dst, 0x3au, *header.error_code);
    if (header.error_message)
        dst = write_string_field (dst, 0x42u, *header.error_message);
    if (flow_id)
        dst = write_string_field (dst, 0x4au, *flow_id);
    if (flow_origin) {
        *dst++ = 0x50u;
        dst = write_varint32 (dst, static_cast<std::uint32_t> (*flow_origin));
    }
    if (header.source)
        dst = write_string_field (dst, 0x5au, *header.source);
    if (header.topic)
        dst = write_string_field (dst, 0x62u, *header.topic);
    if (!header.metadata.empty ()) {
        for (const auto &[key, value] : header.metadata) {
            std::size_t entry_size = 0;
            if (!key.empty ())
                entry_size += string_field_size (key);
            if (!value.empty ())
                entry_size += string_field_size (value);
            *dst++ = 0x6au;
            dst = write_varint32 (dst, static_cast<std::uint32_t> (entry_size));
            if (!key.empty ())
                dst = write_string_field (dst, 0x0au, key);
            if (!value.empty ())
                dst = write_string_field (dst, 0x12u, value);
        }
    }
    if (record_kind && !payload.empty ())
        std::memcpy (dst, payload.data (), payload.size ());
    return message;
}

template <typename Setter>
void copy_optional (const std::optional<header_text_t> &source, Setter &&set)
{
    if (source)
        std::forward<Setter> (set) (source->data (), source->size ());
}

void set_channel_header_fields (channel_header_proto_t &proto,
                                message_kind_t kind,
                                std::string_view channel_name)
{
    proto.set_kind (static_cast<zlink::framework::channel::v1::ChannelKind> (kind));
    proto.set_channel_name (channel_name.data (), channel_name.size ());
}

void set_type_header_fields (channel_header_proto_t &proto,
                             std::string_view message_name,
                             std::string_view content_type)
{
    proto.set_message_name (message_name.data (), message_name.size ());
    proto.set_content_type (content_type.data (), content_type.size ());
}

using header_fields_t = std::array<std::string_view, 2>;

header_fields_t selected_header_fields (const envelope_header_t &header,
                                        const detail::request_type_plan_t &type,
                                        std::string_view channel_fields)
{
    if (channel_fields.empty () || type.header_fields.empty ()
        || header.kind != message_kind_t::request || header.message_name != type.message_name)
        return {};
    return {channel_fields, type.header_fields};
}

void populate_outgoing_proto (channel_header_proto_t &proto,
                              const envelope_header_t &header,
                              std::string_view content_type,
                              header_fields_t fixed_fields)
{
    const auto &flow = flow_context_t::current ();
    const bool stamp = !header.flow_id && flow && !flow->flow_id.empty ();
    const auto flow_id = stamp ? std::optional<std::string_view> (flow->flow_id)
                               : std::optional<std::string_view> (header.flow_id);
    const auto flow_origin =
      stamp ? std::optional<flow_origin_t> (flow->origin) : header.flow_origin;
    auto valid = validate_protocol_header (header, true, content_type, flow_id, flow_origin);
    if (!valid)
        throw framework_exception_t (valid.error_kind (), valid.error ()->what ());

    if (fixed_fields.front ().empty ()) {
        set_channel_header_fields (proto, header.kind, header.channel_name);
        set_type_header_fields (proto, header.message_name, content_type);
    }
    if (!header.correlation_id.empty ())
        proto.set_correlation_id (header.correlation_id.data (), header.correlation_id.size ());
    copy_optional (header.deadline,
                   [&] (auto data, auto size) { proto.set_deadline (data, size); });
    copy_optional (header.error_code,
                   [&] (auto data, auto size) { proto.set_error_code (data, size); });
    copy_optional (header.error_message,
                   [&] (auto data, auto size) { proto.set_error_message (data, size); });
    if (flow_id)
        proto.set_flow_id (flow_id->data (), flow_id->size ());
    if (flow_origin)
        proto.set_flow_origin (
          static_cast<zlink::framework::channel::v1::FlowOrigin> (*flow_origin));
    copy_optional (header.source, [&] (auto data, auto size) { proto.set_source (data, size); });
    copy_optional (header.topic, [&] (auto data, auto size) { proto.set_topic (data, size); });
    for (const auto &[key, value] : header.metadata) {
        auto *entry = proto.add_metadata ();
        entry->set_key (key);
        entry->set_value (value);
    }
}

std::size_t serialized_header_size (const channel_header_proto_t &proto,
                                    header_fields_t fixed_fields)
{
    const auto size = proto.ByteSizeLong () + fixed_fields[0].size () + fixed_fields[1].size ();
    if (size > static_cast<std::size_t> (std::numeric_limits<int>::max ()))
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "ZLink envelope header is too large");
    return size;
}

void serialize_header_into (const channel_header_proto_t &proto,
                            std::span<std::byte> destination,
                            header_fields_t fixed_fields)
{
    const auto tail_size = static_cast<std::size_t> (proto.GetCachedSize ());
    if (destination.size () != tail_size + fixed_fields[0].size () + fixed_fields[1].size ())
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "ZLink envelope header cannot be encoded");
    for (const auto fields : fixed_fields) {
        if (!fields.empty ()) {
            std::memcpy (destination.data (), fields.data (), fields.size ());
            destination = destination.subspan (fields.size ());
        }
    }
    if (proto.SerializeWithCachedSizesToArray (
          reinterpret_cast<std::uint8_t *> (destination.data ()))
        != reinterpret_cast<std::uint8_t *> (destination.data ()) + destination.size ())
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "ZLink envelope header cannot be encoded");
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
std::atomic<std::size_t> envelope_header_decode_counter{0};
#endif

result_t<envelope_header_t>
decode_header_bytes (std::span<const std::byte> bytes,
                     bool capture_flow,
                     std::optional<envelope_header_t> *rejection_context,
                     bool view_text = false)
{
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    envelope_header_decode_counter.fetch_add (1, std::memory_order_relaxed);
#endif
    if (rejection_context)
        rejection_context->reset ();
    if (bytes.size () > static_cast<std::size_t> (std::numeric_limits<int>::max ()))
        return result_t<envelope_header_t>::failure (framework_error_kind_t::protocol_error,
                                                     "ZLink envelope header is too large");
    envelope_header_t header{.content_type = {}};
    header.kind = static_cast<message_kind_t> (0);
    header_presence_t presence;
    if (!parse_channel_header_view (bytes, capture_flow, view_text, header, presence))
        return result_t<envelope_header_t>::failure (framework_error_kind_t::protocol_error,
                                                     "ZLink envelope header protobuf is invalid");
    bool metadata_invalid = false;
    auto valid = validate_protocol_header (header, capture_flow, header.content_type, {}, {},
                                           &metadata_invalid, &presence);
    if (!valid) {
        if (rejection_context) {
            if (!valid_nul_free_string (header.channel_name))
                header.channel_name.clear ();
            if (!valid_nul_free_string (header.message_name))
                header.message_name.clear ();
            if (!valid_nul_free_string (header.content_type))
                header.content_type.clear ();
            if (!valid_correlation_id (header.correlation_id))
                header.correlation_id.clear ();
            if (!header.deadline || !valid_nul_free_string (*header.deadline))
                header.deadline.reset ();
            if (header.error_code && !valid_nul_free_string (*header.error_code))
                header.error_code.reset ();
            if (header.error_message && !valid_nul_free_string (*header.error_message))
                header.error_message.reset ();
            if (header.source && !valid_nul_free_string (*header.source))
                header.source.reset ();
            if (header.topic && !valid_nul_free_string (*header.topic))
                header.topic.reset ();
            if (!metadata_invalid) {
                header.flow_id.reset ();
                header.flow_origin.reset ();
            }
            *rejection_context = std::move (header);
        }
        return result_t<envelope_header_t>::failure (valid.error_kind (), valid.error ()->what ());
    }
    return result_t<envelope_header_t>::success (std::move (header));
}

result_t<envelope_header_t>
decode_header_bytes_result (std::span<const std::byte> bytes,
                            bool capture_flow,
                            std::optional<envelope_header_t> *rejection_context,
                            bool view_text)
{
    try {
        return decode_header_bytes (bytes, capture_flow, rejection_context, view_text);
    }
    catch (const framework_exception_t &error) {
        return result_t<envelope_header_t>::failure (error.kind (), error.what ());
    }
    catch (const std::exception &error) {
        return result_t<envelope_header_t>::failure (framework_error_kind_t::protocol_error,
                                                     error.what ());
    }
}

} // namespace

std::string encode_request_channel_header_fields (std::string_view channel_name)
{
    if (!valid_string (channel_name))
        return {};
    channel_header_proto_t proto;
    set_channel_header_fields (proto, message_kind_t::request, channel_name);
    return proto.SerializeAsString ();
}

bool envelope_header_t::can_correlate_reply () const noexcept
{
    return valid_correlation_id (correlation_id);
}

zlink::message_t envelope_codec_t::encode_channel_record (const envelope_header_t &header,
                                                          std::span<const std::byte> payload) const
{
    return encode_header_direct (header, header.content_type, {}, protocol::record_kind_t::channel,
                                 payload);
}

zlink::message_t envelope_codec_t::encode_header (const envelope_header_t &header) const
{
    return encode_header (header, header.content_type);
}

zlink::message_t envelope_codec_t::encode_header (const envelope_header_t &header,
                                                  std::string_view content_type,
                                                  header_fields_t fixed_fields) const
{
    return encode_header_direct (header, content_type, fixed_fields);
}

zlink::message_t envelope_codec_t::encode_header (const envelope_header_t &header,
                                                  const detail::request_type_plan_t &type,
                                                  std::string_view channel_fields) const
{
    return encode_header (header, type.content_type,
                          selected_header_fields (header, type, channel_fields));
}

protocol::application_envelope_encoder_t
envelope_codec_t::prepare_service_payload (envelope_header_t &&header,
                                           zlink::message_t body,
                                           std::shared_ptr<const detail::request_type_plan_t> type,
                                           std::shared_ptr<const std::string> channel_fields) const
{
    const auto fixed_fields =
      selected_header_fields (header, *type, channel_fields ? *channel_fields : std::string_view{});
    channel_header_proto_t proto;
    populate_outgoing_proto (proto, header, type->content_type, fixed_fields);
    using encoder_t = protocol::application_envelope_encoder_t;
    return encoder_t (std::make_shared<const encoder_t::state_t> (
      std::move (proto), std::move (body), std::move (type), std::move (channel_fields),
      fixed_fields));
}

result_t<envelope_header_t>
envelope_codec_t::decode_header (const zlink::message_t &message,
                                 bool capture_flow,
                                 std::optional<envelope_header_t> *rejection_context) const
{
    return decode_header (message.bytes (), capture_flow, rejection_context);
}

result_t<envelope_header_t>
envelope_codec_t::decode_header_view (std::span<const std::byte> bytes,
                                      bool capture_flow,
                                      std::optional<envelope_header_t> *rejection_context) const
{
    return decode_header_bytes_result (bytes, capture_flow, rejection_context, true);
}

result_t<envelope_header_t>
envelope_codec_t::decode_header_view (const zlink::message_t &message,
                                      bool capture_flow,
                                      std::optional<envelope_header_t> *rejection_context) const
{
    return decode_header_bytes_result (message.bytes (), capture_flow, rejection_context, true);
}

result_t<envelope_header_t>
envelope_codec_t::decode_header_view (const message_parts_t &parts,
                                      bool capture_flow,
                                      std::optional<envelope_header_t> *rejection_context) const
{
    if (parts.size () == 0) {
        if (rejection_context)
            rejection_context->reset ();
        return result_t<envelope_header_t>::failure (framework_error_kind_t::protocol_error,
                                                     "ZLink envelope header part is missing");
    }
    return decode_header_bytes_result (parts.part_bytes (0), capture_flow, rejection_context, true);
}

result_t<envelope_header_t>
envelope_codec_t::decode_header (std::span<const std::byte> bytes,
                                 bool capture_flow,
                                 std::optional<envelope_header_t> *rejection_context) const
{
    return decode_header_bytes_result (bytes, capture_flow, rejection_context, false);
}

result_t<envelope_header_t>
envelope_codec_t::decode_header (const message_parts_t &parts,
                                 bool capture_flow,
                                 std::optional<envelope_header_t> *rejection_context) const
{
    if (parts.size () == 0) {
        if (rejection_context)
            rejection_context->reset ();
        return result_t<envelope_header_t>::failure (framework_error_kind_t::protocol_error,
                                                     "ZLink envelope header part is missing");
    }
    return decode_header (parts.part_bytes (0), capture_flow, rejection_context);
}

result_t<encoded_payload_t> envelope_codec_t::decode_body_view (const message_parts_t &parts) const
{
    if (parts.size () < 2)
        return result_t<encoded_payload_t>::failure (framework_error_kind_t::protocol_error,
                                                     "ZLink envelope body part is missing");
    return result_t<encoded_payload_t>::success (
      detail::encoded_payload_from_raw (parts.part_bytes (1)));
}

result_t<zlink::message_t> envelope_codec_t::decode_body (const message_parts_t &parts) const
{
    const auto view = decode_body_view (parts);
    if (!view)
        return detail::result_access_t::failure<zlink::message_t> (view.exception ());
    if (std::holds_alternative<std::span<const std::span<const std::byte>>> (parts._parts))
        return result_t<zlink::message_t>::success (detail::encoded_payload_to_raw (view.value ()));
    return result_t<zlink::message_t>::success (parts[1].copy ());
}

result_t<zlink::message_t> envelope_codec_t::take_body (message_parts_t &parts) const
{
    if (auto *owned = std::get_if<std::vector<zlink::message_t>> (&parts._parts)) {
        if (owned->size () < 2)
            return result_t<zlink::message_t>::failure (framework_error_kind_t::protocol_error,
                                                        "ZLink envelope body part is missing");
        return result_t<zlink::message_t>::success (std::move ((*owned)[1]));
    }
    return decode_body (parts);
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
std::size_t envelope_header_decode_count_for_tests () noexcept
{
    return envelope_header_decode_counter.load (std::memory_order_acquire);
}
#endif

} // namespace zlink::framework::runtime::messaging

namespace zlink::framework::runtime::protocol
{

zlink::message_t application_envelope_encoder_t::encode_service_payload (
  const service_head_writer_t &write_head) const
{
    using namespace messaging;
    return encode_application_envelope_message (
      serialized_header_size (_state->header, _state->fixed_fields),
      [plan = _state.get ()] (std::span<std::byte> destination) {
          serialize_header_into (plan->header, destination, plan->fixed_fields);
      },
      _state->body.bytes (), write_head);
}

} // namespace zlink::framework::runtime::protocol

namespace zlink::framework::detail
{

request_type_plan_t make_request_type_plan (std::string message_name, std::string content_type)
{
    using namespace runtime::messaging;
    std::string fields;
    if (valid_string (message_name) && valid_string (content_type)) {
        channel_header_proto_t proto;
        set_type_header_fields (proto, message_name, content_type);
        fields = proto.SerializeAsString ();
    }
    return {std::move (content_type), std::move (message_name), std::move (fields)};
}

} // namespace zlink::framework::detail
