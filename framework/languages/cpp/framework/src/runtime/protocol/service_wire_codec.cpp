/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/protocol/instance_spot_service_record.hpp"
#include "runtime/protocol/relocation_wire_object.hpp"
#include "runtime/protocol/relocation_stream_record.hpp"

#include "runtime/transport/endpoint_notation.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"

#include "service_wire_validator.generated.hpp"

#include <service_wire_pilot_codec.hpp>
#include <service_wire_codec.hpp>
#include <zlink/framework/detail/crc32c.hpp>
#include <zlink/framework/detail/utf8.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <limits>
#include <string_view>
#include <type_traits>

namespace zlink::framework::runtime::protocol
{
using relocation_wire_object::from_generated;
using relocation_wire_object::to_generated;

namespace
{

constexpr std::uint8_t application_payload_version = 1;
constexpr std::uint8_t application_payload_flow_version = 2;

template <typename Buffer>
void append_nonzero_u64 (Buffer &bytes, std::uint64_t value, const char *field);
std::uint64_t
read_nonzero_u64 (std::span<const std::uint8_t> bytes, std::size_t &offset, const char *field);

bool valid_flow_origin (std::uint8_t value) noexcept
{
    return value >= static_cast<std::uint8_t> (flow_origin_t::inbound)
           && value <= static_cast<std::uint8_t> (flow_origin_t::lifecycle);
}

// Sized by the codec before the first write; the binding message owns the bytes.
class native_wire_writer_t
{
  public:
    explicit native_wire_writer_t (std::size_t size) : _message (zlink::message_t::allocate (size))
    {
        if (!_message.valid ())
            throw std::bad_alloc ();
        _remaining = {reinterpret_cast<std::uint8_t *> (_message.data ()), size};
    }
    native_wire_writer_t (native_wire_writer_t &&other) noexcept :
        _message (std::move (other._message)),
        _remaining (reinterpret_cast<std::uint8_t *> (_message.data ())
                      + (_message.size () - other._remaining.size ()),
                    other._remaining.size ())
    {
    }
    void push_back (std::uint8_t value)
    {
        if (_remaining.empty ())
            throw service_wire_error_t ("native wire writer exceeded allocated size");
        _remaining.front () = value;
        _remaining = _remaining.subspan (1);
    }
    std::uint8_t *end () { return _remaining.data (); }
    template <typename Iterator> void insert (std::uint8_t *, Iterator first, Iterator last)
    {
        const auto count = static_cast<std::size_t> (std::distance (first, last));
        if (count > _remaining.size ())
            throw service_wire_error_t ("native wire writer exceeded allocated size");
        std::copy (first, last, end ());
        _remaining = _remaining.subspan (count);
    }
    void insert (std::uint8_t *position, std::initializer_list<std::uint8_t> bytes)
    {
        insert (position, bytes.begin (), bytes.end ());
    }
    void generate (std::size_t size, const std::function<void (std::span<std::byte>)> &write)
    {
        if (size > _remaining.size ())
            throw service_wire_error_t ("native wire writer exceeded allocated size");
        write ({reinterpret_cast<std::byte *> (end ()), size});
        _remaining = _remaining.subspan (size);
    }
    zlink::message_t take () &&
    {
        if (!_remaining.empty ())
            throw service_wire_error_t ("native wire writer size mismatch");
        return std::move (_message);
    }

  private:
    zlink::message_t _message;
    std::span<std::uint8_t> _remaining;
};

template <typename Buffer> Buffer allocate_wire_buffer (std::size_t size)
{
    if constexpr (std::is_same_v<Buffer, native_wire_writer_t>) {
        return Buffer (size);
    } else {
        Buffer result;
        result.reserve (size);
        return result;
    }
}

template <typename Buffer> void append_u32 (Buffer &bytes, std::uint32_t value)
{
    bytes.push_back (static_cast<std::uint8_t> ((value >> 24u) & 0xffu));
    bytes.push_back (static_cast<std::uint8_t> ((value >> 16u) & 0xffu));
    bytes.push_back (static_cast<std::uint8_t> ((value >> 8u) & 0xffu));
    bytes.push_back (static_cast<std::uint8_t> (value & 0xffu));
}

template <typename Buffer> void append_u16 (Buffer &bytes, std::uint16_t value)
{
    bytes.push_back (static_cast<std::uint8_t> ((value >> 8u) & 0xffu));
    bytes.push_back (static_cast<std::uint8_t> (value & 0xffu));
}

template <typename Buffer> void append_u64 (Buffer &bytes, std::uint64_t value)
{
    for (std::size_t index = 0; index < 8; ++index) {
        bytes.push_back (static_cast<std::uint8_t> ((value >> ((7 - index) * 8)) & 0xffu));
    }
}

std::uint16_t read_u16 (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    if (bytes.size () - offset < 2) {
        throw service_wire_error_t ("truncated u16 field");
    }
    const auto value = static_cast<std::uint16_t> (
      (static_cast<std::uint16_t> (bytes[offset]) << 8u) | bytes[offset + 1]);
    offset += 2;
    return value;
}

std::uint32_t read_u32 (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    if (bytes.size () - offset < 4) {
        throw service_wire_error_t ("truncated u32 field");
    }
    std::uint32_t value = 0;
    for (std::size_t index = 0; index < 4; ++index) {
        value = (value << 8u) | bytes[offset++];
    }
    return value;
}

std::uint64_t read_u64 (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    if (bytes.size () - offset < 8) {
        throw service_wire_error_t ("truncated u64 field");
    }
    std::uint64_t value = 0;
    for (std::size_t index = 0; index < 8; ++index) {
        value = (value << 8u) | bytes[offset++];
    }
    return value;
}

template <typename Buffer>
void append_text8 (Buffer &bytes, const std::string &value, const char *field)
{
    if (value.empty () || value.size () > std::numeric_limits<std::uint8_t>::max ()
        || !zlink::framework::detail::is_valid_non_nul_utf8 (value)) {
        throw service_wire_error_t (std::string (field)
                                    + " must be nonempty bounded UTF-8 without NUL");
    }
    bytes.push_back (static_cast<std::uint8_t> (value.size ()));
    bytes.insert (bytes.end (), value.begin (), value.end ());
}

std::string_view
read_text8_view (std::span<const std::uint8_t> bytes, std::size_t &offset, const char *field)
{
    if (offset >= bytes.size ()) {
        throw service_wire_error_t (std::string ("truncated ") + field);
    }
    const auto length = bytes[offset++];
    if (length == 0 || bytes.size () - offset < length) {
        throw service_wire_error_t (std::string ("invalid ") + field);
    }
    const auto value_bytes = bytes.subspan (offset, length);
    if (!zlink::framework::detail::is_valid_non_nul_utf8 (std::string_view (
          reinterpret_cast<const char *> (value_bytes.data ()), value_bytes.size ()))) {
        throw service_wire_error_t (std::string ("invalid UTF-8 in ") + field);
    }
    offset += length;
    return std::string_view (reinterpret_cast<const char *> (value_bytes.data ()),
                             value_bytes.size ());
}

std::string read_text8 (std::span<const std::uint8_t> bytes, std::size_t &offset, const char *field)
{
    return std::string (read_text8_view (bytes, offset, field));
}

template <typename Buffer>
void append_bytes8 (Buffer &bytes, const std::vector<std::uint8_t> &value, const char *field)
{
    if (value.empty () || value.size () > std::numeric_limits<std::uint8_t>::max ()) {
        throw service_wire_error_t (std::string (field) + " must contain 1..255 bytes");
    }
    bytes.push_back (static_cast<std::uint8_t> (value.size ()));
    bytes.insert (bytes.end (), value.begin (), value.end ());
}

std::vector<std::uint8_t>
read_bytes8 (std::span<const std::uint8_t> bytes, std::size_t &offset, const char *field)
{
    if (offset >= bytes.size ()) {
        throw service_wire_error_t (std::string ("truncated ") + field);
    }
    const auto length = bytes[offset++];
    if (length == 0 || bytes.size () - offset < length) {
        throw service_wire_error_t (std::string ("invalid ") + field);
    }
    std::vector<std::uint8_t> value (bytes.begin () + static_cast<std::ptrdiff_t> (offset),
                                     bytes.begin ()
                                       + static_cast<std::ptrdiff_t> (offset + length));
    offset += length;
    return value;
}

void append_text16 (std::vector<std::uint8_t> &bytes,
                    const std::string &value,
                    const char *field,
                    std::uint64_t maximum_bytes = blobBytes)
{
    if (value.empty () || value.size () > maximum_bytes
        || !zlink::framework::detail::is_valid_non_nul_utf8 (value)) {
        throw service_wire_error_t (std::string (field)
                                    + " must be nonempty bounded UTF-8 without NUL");
    }
    append_u16 (bytes, static_cast<std::uint16_t> (value.size ()));
    bytes.insert (bytes.end (), value.begin (), value.end ());
}

std::string read_text16 (std::span<const std::uint8_t> bytes,
                         std::size_t &offset,
                         const char *field,
                         std::uint64_t maximum_bytes = blobBytes)
{
    const auto length = read_u16 (bytes, offset);
    if (length == 0 || length > maximum_bytes || bytes.size () - offset < length) {
        throw service_wire_error_t (std::string ("invalid ") + field);
    }
    const auto value_bytes = bytes.subspan (offset, length);
    if (!zlink::framework::detail::is_valid_non_nul_utf8 (std::string_view (
          reinterpret_cast<const char *> (value_bytes.data ()), value_bytes.size ()))) {
        throw service_wire_error_t (std::string ("invalid UTF-8 in ") + field);
    }
    offset += length;
    return std::string (reinterpret_cast<const char *> (value_bytes.data ()), value_bytes.size ());
}

constexpr std::array descriptor_runtime_states{
  mesh::service_node_state_t::preparing, mesh::service_node_state_t::serving,
  mesh::service_node_state_t::draining, mesh::service_node_state_t::stopped,
  mesh::service_node_state_t::error};

std::uint8_t runtime_state_wire (mesh::service_node_state_t state)
{
    const auto found =
      std::find (descriptor_runtime_states.begin (), descriptor_runtime_states.end (), state);
    if (found == descriptor_runtime_states.end ())
        throw service_wire_error_t (
          "retiring is a host state and cannot be encoded as a service descriptor");
    return static_cast<std::uint8_t> (found - descriptor_runtime_states.begin ());
}

mesh::service_node_state_t runtime_state_from_wire (std::uint8_t value)
{
    if (value >= descriptor_runtime_states.size ())
        throw service_wire_error_t ("invalid runtime state");
    return descriptor_runtime_states[value];
}

void validate_admission_kind (command kind)
{
    if (kind != command::hello && kind != command::admit && kind != command::update) {
        throw service_wire_error_t ("command is not a RouteMesh admission record");
    }
}

void validate_kind (command kind)
{
    if (kind != command::livenessProbe && kind != command::livenessAck) {
        throw service_wire_error_t ("command is not a liveness record");
    }
}

template <typename Buffer>
void append_actor_route_fence (Buffer &bytes, const actor_route_fence_t &actor, const char *context)
{
    append_text8 (bytes, actor.actor_id, context);
    append_nonzero_u64 (bytes, actor.object_generation, "Actor generation");
    append_bytes8 (bytes, actor.target_node_routing_id, "Actor owner node RID");
    append_nonzero_u64 (bytes, actor.target_node_generation, "Actor owner node generation");
    append_nonzero_u64 (bytes, actor.authority_owner_generation,
                        "Actor authority owner generation");
    append_nonzero_u64 (bytes, actor.owner_lease_generation, "Actor owner lease generation");
}

actor_route_fence_t read_actor_route_fence (std::span<const std::uint8_t> bytes,
                                            std::size_t &offset,
                                            const char *context)
{
    actor_route_fence_t actor;
    actor.actor_id = read_text8 (bytes, offset, context);
    actor.object_generation = read_nonzero_u64 (bytes, offset, "Actor generation");
    actor.target_node_routing_id = read_bytes8 (bytes, offset, "Actor owner node RID");
    actor.target_node_generation = read_nonzero_u64 (bytes, offset, "Actor owner node generation");
    actor.authority_owner_generation =
      read_nonzero_u64 (bytes, offset, "Actor authority owner generation");
    actor.owner_lease_generation = read_nonzero_u64 (bytes, offset, "Actor owner lease generation");
    return actor;
}

} // namespace

bool native_wire_writer_bounds_test_access ()
{
    const auto rejects = [] (auto &&operation, std::string_view expected) {
        try {
            operation ();
        }
        catch (const service_wire_error_t &error) {
            return std::string_view (error.what ()) == expected;
        }
        return false;
    };

    const bool push_back_rejected = rejects (
      [] {
          native_wire_writer_t writer (0);
          writer.push_back (0);
      },
      "native wire writer exceeded allocated size");
    const bool insert_rejected = rejects (
      [] {
          native_wire_writer_t writer (1);
          writer.insert (writer.end (), {0, 1});
      },
      "native wire writer exceeded allocated size");
    const bool take_rejected = rejects (
      [] {
          native_wire_writer_t writer (1);
          (void) std::move (writer).take ();
      },
      "native wire writer size mismatch");
    return push_back_rejected && insert_rejected && take_rejected;
}

std::vector<std::uint8_t>
encode_session_disconnected (const session_disconnected_identity_t &identity)
{
    std::vector<std::uint8_t> bytes;
    append_bytes8 (bytes, identity.session_owner_node_rid, "Session owner node RID");
    append_nonzero_u64 (bytes, identity.session_owner_node_generation,
                        "Session owner node generation");
    append_nonzero_u64 (bytes, identity.binding_generation, "binding generation");
    return bytes;
}

session_disconnected_identity_t decode_session_disconnected (std::span<const std::uint8_t> bytes)
{
    std::size_t offset = 0;
    session_disconnected_identity_t identity;
    identity.session_owner_node_rid = read_bytes8 (bytes, offset, "Session owner node RID");
    identity.session_owner_node_generation =
      read_nonzero_u64 (bytes, offset, "Session owner node generation");
    identity.binding_generation = read_nonzero_u64 (bytes, offset, "binding generation");
    if (offset != bytes.size ())
        throw service_wire_error_t ("Session disconnect identity has trailing bytes");
    return identity;
}

std::vector<std::uint8_t>
pack_infrastructure_reply (const std::vector<std::vector<std::uint8_t>> &parts)
{
    std::size_t size = 1;
    for (const auto &part : parts) {
        if (part.size () > std::numeric_limits<std::uint32_t>::max ())
            throw service_wire_error_t ("infrastructure reply part is too large");
        size += 4 + part.size ();
    }
    std::vector<std::uint8_t> packed;
    packed.reserve (size);
    packed.push_back (static_cast<std::uint8_t> (parts.size ()));
    for (const auto &part : parts) {
        const auto length = static_cast<std::uint32_t> (part.size ());
        packed.push_back (static_cast<std::uint8_t> ((length >> 24u) & 0xffu));
        packed.push_back (static_cast<std::uint8_t> ((length >> 16u) & 0xffu));
        packed.push_back (static_cast<std::uint8_t> ((length >> 8u) & 0xffu));
        packed.push_back (static_cast<std::uint8_t> (length & 0xffu));
        packed.insert (packed.end (), part.begin (), part.end ());
    }
    return packed;
}

std::vector<std::vector<std::uint8_t>>
unpack_infrastructure_reply (std::span<const std::uint8_t> packed)
{
    if (packed.empty () || packed.front () == 0 || packed.front () > 2) {
        throw service_wire_error_t ("invalid packed infrastructure reply");
    }
    std::size_t offset = 1;
    std::vector<std::vector<std::uint8_t>> parts;
    parts.reserve (packed.front ());
    for (std::uint8_t index = 0; index < packed.front (); ++index) {
        const auto length = read_u32 (packed, offset);
        if (packed.size () - offset < length) {
            throw service_wire_error_t ("truncated packed infrastructure reply");
        }
        parts.emplace_back (packed.begin () + static_cast<std::ptrdiff_t> (offset),
                            packed.begin () + static_cast<std::ptrdiff_t> (offset + length));
        offset += length;
    }
    if (offset != packed.size ()) {
        throw service_wire_error_t ("packed infrastructure reply has trailing bytes");
    }
    return parts;
}


template <typename Buffer> Buffer encode_node_send_header_into ()
{
    auto result = allocate_wire_buffer<Buffer> (prefix_size);
    result.insert (result.end (), {magic[0], magic[1], wire_major,
                                   static_cast<std::uint8_t> (command::nodeSend), 0});
    return result;
}

std::vector<std::uint8_t> encode_node_send_header ()
{
    return encode_node_send_header_into<std::vector<std::uint8_t>> ();
}

zlink::message_t encode_node_send_header_message ()
{
    return encode_node_send_header_into<native_wire_writer_t> ().take ();
}

template <typename Buffer> Buffer encode_node_request_header_into (std::uint64_t correlation)
{
    if (correlation == 0) {
        throw service_wire_error_t ("request correlation must be nonzero");
    }
    auto result = allocate_wire_buffer<Buffer> (prefix_size + 8);
    result.insert (result.end (), {magic[0], magic[1], wire_major,
                                   static_cast<std::uint8_t> (command::nodeRequest), 0});
    append_u64 (result, correlation);
    return result;
}

std::vector<std::uint8_t> encode_node_request_header (std::uint64_t correlation)
{
    return encode_node_request_header_into<std::vector<std::uint8_t>> (correlation);
}

zlink::message_t encode_node_request_header_message (std::uint64_t correlation)
{
    return encode_node_request_header_into<native_wire_writer_t> (correlation).take ();
}

std::uint64_t decode_node_request_header (std::span<const std::uint8_t> bytes)
{
    const auto header = decode_header (bytes);
    if (header.kind != command::nodeRequest || header.flags != 0
        || bytes.size () != prefix_size + 8) {
        throw service_wire_error_t ("invalid nodeRequest header");
    }
    std::size_t offset = prefix_size;
    const auto correlation = read_u64 (bytes, offset);
    if (correlation == 0) {
        throw service_wire_error_t ("request correlation must be nonzero");
    }
    return correlation;
}

template <typename Buffer>
Buffer encode_channel_request_header_into (std::uint64_t correlation,
                                           const std::string &channel_name)
{
    if (correlation == 0) {
        throw service_wire_error_t ("request correlation must be nonzero");
    }
    auto result = allocate_wire_buffer<Buffer> (prefix_size + 8 + 1 + channel_name.size ());
    result.insert (result.end (), {magic[0], magic[1], wire_major,
                                   static_cast<std::uint8_t> (command::channelRequest), 0});
    append_u64 (result, correlation);
    append_text8 (result, channel_name, "channel name");
    return result;
}

std::vector<std::uint8_t> encode_channel_request_header (std::uint64_t correlation,
                                                         const std::string &channel_name)
{
    return encode_channel_request_header_into<std::vector<std::uint8_t>> (correlation,
                                                                          channel_name);
}

zlink::message_t encode_channel_request_header_message (std::uint64_t correlation,
                                                        const std::string &channel_name)
{
    return encode_channel_request_header_into<native_wire_writer_t> (correlation, channel_name)
      .take ();
}

channel_request_header_t decode_channel_request_header (std::span<const std::uint8_t> bytes)
{
    const auto header = decode_header (bytes);
    if (header.kind != command::channelRequest || header.flags != 0) {
        throw service_wire_error_t ("invalid channelRequest header");
    }
    std::size_t offset = prefix_size;
    const auto correlation = read_u64 (bytes, offset);
    if (correlation == 0) {
        throw service_wire_error_t ("request correlation must be nonzero");
    }
    auto channel_name = read_text8 (bytes, offset, "channel name");
    if (offset != bytes.size ()) {
        throw service_wire_error_t ("channelRequest header has trailing bytes");
    }
    return {correlation, std::move (channel_name)};
}

template <typename Buffer> Buffer encode_channel_send_header_into (const std::string &channel_name)
{
    auto result = allocate_wire_buffer<Buffer> (prefix_size + 1 + channel_name.size ());
    result.insert (result.end (), {magic[0], magic[1], wire_major,
                                   static_cast<std::uint8_t> (command::channelSend), 0});
    append_text8 (result, channel_name, "channel name");
    return result;
}

std::vector<std::uint8_t> encode_channel_send_header (const std::string &channel_name)
{
    return encode_channel_send_header_into<std::vector<std::uint8_t>> (channel_name);
}

zlink::message_t encode_channel_send_header_message (const std::string &channel_name)
{
    return encode_channel_send_header_into<native_wire_writer_t> (channel_name).take ();
}

template <typename Buffer>
Buffer encode_spot_message_header_into (command kind,
                                        const std::string &source_spot_id,
                                        const spot_route_fence_t &target,
                                        wire_operation_id_t operation,
                                        std::optional<std::uint64_t> correlation,
                                        std::uint8_t message_follow_hop_count)
{
    if (kind != command::spotSend && kind != command::spotRequest) {
        throw service_wire_error_t ("command is not a Spot message");
    }
    if ((operation.high == 0 && operation.low == 0)
        || (kind == command::spotRequest) != correlation.has_value ()
        || (correlation && *correlation == 0) || message_follow_hop_count > messageFollowHopCount
        || target.object_generation == 0 || target.target_node_generation == 0
        || target.authority_owner_generation == 0 || target.owner_lease_generation == 0) {
        throw service_wire_error_t ("invalid Spot route fence");
    }
    auto result = allocate_wire_buffer<Buffer> (
      prefix_size + (correlation ? 8 : 0) + 16 + 1 + 1 + source_spot_id.size () + 1
      + target.spot_id.size () + 8 + 1 + target.target_node_routing_id.size () + 24);
    result.insert (result.end (),
                   {magic[0], magic[1], wire_major, static_cast<std::uint8_t> (kind), 0});
    if (correlation)
        append_u64 (result, *correlation);
    append_u64 (result, operation.high);
    append_u64 (result, operation.low);
    result.push_back (message_follow_hop_count);
    append_text8 (result, source_spot_id, "source SpotId");
    append_text8 (result, target.spot_id, "target SpotId");
    append_u64 (result, target.object_generation);
    append_bytes8 (result, target.target_node_routing_id, "target node RID");
    append_u64 (result, target.target_node_generation);
    append_u64 (result, target.authority_owner_generation);
    append_u64 (result, target.owner_lease_generation);
    return result;
}

std::vector<std::uint8_t> encode_spot_message_header (command kind,
                                                      const std::string &source_spot_id,
                                                      const spot_route_fence_t &target,
                                                      wire_operation_id_t operation,
                                                      std::optional<std::uint64_t> correlation,
                                                      std::uint8_t message_follow_hop_count)
{
    return encode_spot_message_header_into<std::vector<std::uint8_t>> (
      kind, source_spot_id, target, operation, correlation, message_follow_hop_count);
}

zlink::message_t encode_spot_message_header_message (command kind,
                                                     const std::string &source_spot_id,
                                                     const spot_route_fence_t &target,
                                                     wire_operation_id_t operation,
                                                     std::optional<std::uint64_t> correlation,
                                                     std::uint8_t message_follow_hop_count)
{
    return encode_spot_message_header_into<native_wire_writer_t> (
             kind, source_spot_id, target, operation, correlation, message_follow_hop_count)
      .take ();
}

spot_message_header_t decode_spot_message_header (std::span<const std::uint8_t> bytes,
                                                  command expected_kind)
{
    const auto header = decode_header (bytes);
    if ((expected_kind != command::spotSend && expected_kind != command::spotRequest)
        || header.kind != expected_kind || header.flags != 0) {
        throw service_wire_error_t ("invalid Spot message header");
    }
    std::size_t offset = prefix_size;
    std::optional<std::uint64_t> correlation;
    if (expected_kind == command::spotRequest) {
        correlation = read_u64 (bytes, offset);
        if (*correlation == 0) {
            throw service_wire_error_t ("Spot request correlation must be nonzero");
        }
    }
    const wire_operation_id_t operation{read_u64 (bytes, offset), read_u64 (bytes, offset)};
    if (offset >= bytes.size ())
        throw service_wire_error_t ("missing Spot Message Follow hop count");
    const auto message_follow_hop_count = bytes[offset++];
    spot_message_header_t result;
    result.operation = operation;
    result.message_follow_hop_count = message_follow_hop_count;
    result.correlation = correlation;
    result.source_spot_id = read_text8 (bytes, offset, "source SpotId");
    result.target.spot_id = read_text8 (bytes, offset, "target SpotId");
    result.target.object_generation = read_u64 (bytes, offset);
    result.target.target_node_routing_id = read_bytes8 (bytes, offset, "target node RID");
    result.target.target_node_generation = read_u64 (bytes, offset);
    result.target.authority_owner_generation = read_u64 (bytes, offset);
    result.target.owner_lease_generation = read_u64 (bytes, offset);
    if ((result.operation.high == 0 && result.operation.low == 0)
        || result.message_follow_hop_count > messageFollowHopCount
        || result.target.object_generation == 0 || result.target.target_node_generation == 0
        || result.target.authority_owner_generation == 0
        || result.target.owner_lease_generation == 0 || offset != bytes.size ()) {
        throw service_wire_error_t ("invalid or trailing Spot route fence");
    }
    return result;
}

template <typename Buffer>
Buffer encode_actor_message_header_into (
  command kind,
  const std::optional<std::pair<std::string, std::uint64_t>> &source_actor,
  const actor_route_fence_t &target,
  wire_operation_id_t operation,
  std::optional<std::uint64_t> correlation,
  std::uint8_t message_follow_hop_count,
  std::optional<actor_message_header_t::bound_session_source_t> bound_session_source)
{
    if (kind != command::actorSend && kind != command::actorRequest) {
        throw service_wire_error_t ("command is not an Actor message");
    }
    if ((operation.high == 0 && operation.low == 0)
        || (kind == command::actorRequest) != correlation.has_value ()
        || (correlation && *correlation == 0) || message_follow_hop_count > messageFollowHopCount
        || target.object_generation == 0 || target.target_node_generation == 0
        || target.authority_owner_generation == 0 || target.owner_lease_generation == 0
        || (bound_session_source
            && (bound_session_source->session_routing_id.empty ()
                || bound_session_source->session_routing_id.size () > ridBytes
                || bound_session_source->binding_generation == 0
                || bound_session_source->session_sequence == 0))) {
        throw service_wire_error_t ("invalid Actor route fence");
    }
    const auto flags = static_cast<std::uint8_t> (
      bound_session_source ? static_cast<std::uint8_t> (flag::boundSession)
                               | static_cast<std::uint8_t> (flag::sourceSpotId)
                           : 0);
    auto result = allocate_wire_buffer<Buffer> (
      prefix_size + (correlation ? 8 : 0) + 16 + 1 + 1
      + (source_actor ? source_actor->first.size () + 8 : 0) + 1 + target.actor_id.size () + 8 + 1
      + target.target_node_routing_id.size () + 24
      + (bound_session_source ? 1 + bound_session_source->session_routing_id.size () + 16 : 0));
    result.insert (result.end (),
                   {magic[0], magic[1], wire_major, static_cast<std::uint8_t> (kind), flags});
    if (correlation)
        append_u64 (result, *correlation);
    append_u64 (result, operation.high);
    append_u64 (result, operation.low);
    result.push_back (message_follow_hop_count);
    if (source_actor) {
        append_text8 (result, source_actor->first, "source Actor ID");
        if (source_actor->second == 0) {
            throw service_wire_error_t ("source Actor generation must be nonzero");
        }
        append_u64 (result, source_actor->second);
    } else {
        result.push_back (0);
    }
    append_text8 (result, target.actor_id, "target Actor ID");
    append_u64 (result, target.object_generation);
    append_bytes8 (result, target.target_node_routing_id, "target node RID");
    append_u64 (result, target.target_node_generation);
    append_u64 (result, target.authority_owner_generation);
    append_u64 (result, target.owner_lease_generation);
    if (bound_session_source) {
        append_bytes8 (result, bound_session_source->session_routing_id, "source Session RID");
        append_u64 (result, bound_session_source->binding_generation);
        append_u64 (result, bound_session_source->session_sequence);
    }
    return result;
}

std::vector<std::uint8_t> encode_actor_message_header (
  command kind,
  const std::optional<std::pair<std::string, std::uint64_t>> &source_actor,
  const actor_route_fence_t &target,
  wire_operation_id_t operation,
  std::optional<std::uint64_t> correlation,
  std::uint8_t message_follow_hop_count,
  std::optional<actor_message_header_t::bound_session_source_t> bound_session_source)
{
    return encode_actor_message_header_into<std::vector<std::uint8_t>> (
      kind, source_actor, target, operation, correlation, message_follow_hop_count,
      bound_session_source);
}

zlink::message_t encode_actor_message_header_message (
  command kind,
  const std::optional<std::pair<std::string, std::uint64_t>> &source_actor,
  const actor_route_fence_t &target,
  wire_operation_id_t operation,
  std::optional<std::uint64_t> correlation,
  std::uint8_t message_follow_hop_count,
  std::optional<actor_message_header_t::bound_session_source_t> bound_session_source)
{
    return encode_actor_message_header_into<native_wire_writer_t> (
             kind, source_actor, target, operation, correlation, message_follow_hop_count,
             bound_session_source)
      .take ();
}

actor_message_header_t decode_actor_message_header (std::span<const std::uint8_t> bytes,
                                                    command expected_kind)
{
    const auto header = decode_header (bytes);
    const auto metadata_flag = static_cast<std::uint8_t> (flag::metadata);
    const auto bound_session_flag = static_cast<std::uint8_t> (flag::boundSession);
    const auto source_spot_flag = static_cast<std::uint8_t> (flag::sourceSpotId);
    const auto allowed_flags =
      static_cast<std::uint8_t> (metadata_flag | bound_session_flag | source_spot_flag);
    const bool has_bound_session = (header.flags & bound_session_flag) != 0;
    const bool has_source_spot = (header.flags & source_spot_flag) != 0;
    if ((expected_kind != command::actorSend && expected_kind != command::actorRequest)
        || header.kind != expected_kind || (header.flags & ~allowed_flags) != 0
        || has_bound_session != has_source_spot) {
        throw service_wire_error_t ("invalid Actor message header");
    }
    std::size_t offset = prefix_size;
    std::optional<std::uint64_t> correlation;
    if (expected_kind == command::actorRequest) {
        correlation = read_u64 (bytes, offset);
        if (*correlation == 0) {
            throw service_wire_error_t ("Actor request correlation must be nonzero");
        }
    }
    const wire_operation_id_t operation{read_u64 (bytes, offset), read_u64 (bytes, offset)};
    if (offset >= bytes.size ())
        throw service_wire_error_t ("missing Actor Message Follow hop count");
    const auto message_follow_hop_count = bytes[offset++];
    actor_message_header_t result;
    result.operation = operation;
    result.message_follow_hop_count = message_follow_hop_count;
    result.correlation = correlation;
    if (offset >= bytes.size ()) {
        throw service_wire_error_t ("truncated source Actor");
    }
    if (bytes[offset] == 0) {
        ++offset;
    } else {
        auto actor_id = read_text8 (bytes, offset, "source Actor ID");
        const auto generation = read_u64 (bytes, offset);
        if (generation == 0) {
            throw service_wire_error_t ("source Actor generation must be nonzero");
        }
        result.source_actor = std::pair{std::move (actor_id), generation};
    }
    result.target.actor_id = read_text8 (bytes, offset, "target Actor ID");
    result.target.object_generation = read_u64 (bytes, offset);
    result.target.target_node_routing_id = read_bytes8 (bytes, offset, "target node RID");
    result.target.target_node_generation = read_u64 (bytes, offset);
    result.target.authority_owner_generation = read_u64 (bytes, offset);
    result.target.owner_lease_generation = read_u64 (bytes, offset);
    if (has_bound_session) {
        result.bound_session_source = actor_message_header_t::bound_session_source_t{
          read_bytes8 (bytes, offset, "source Session RID"),
          read_nonzero_u64 (bytes, offset, "source binding generation"),
          read_nonzero_u64 (bytes, offset, "source Session sequence")};
    }
    if ((result.operation.high == 0 && result.operation.low == 0)
        || result.message_follow_hop_count > messageFollowHopCount
        || result.target.object_generation == 0 || result.target.target_node_generation == 0
        || result.target.authority_owner_generation == 0
        || result.target.owner_lease_generation == 0 || offset != bytes.size ()) {
        throw service_wire_error_t ("invalid or trailing Actor route fence");
    }
    return result;
}

template <typename Buffer>
Buffer encode_bound_session_send_into (const bound_session_send_t &record)
{
    auto result =
      allocate_wire_buffer<Buffer> (prefix_size + 1 + record.actor.actor_id.size () + 8 + 1
                                    + record.actor.target_node_routing_id.size () + 24 + 8);
    result.insert (result.end (), {magic[0], magic[1], wire_major,
                                   static_cast<std::uint8_t> (command::boundSessionSend), 0});
    append_actor_route_fence (result, record.actor, "bound session Actor ID");
    append_nonzero_u64 (result, record.expected_binding_generation, "expected binding generation");
    return result;
}

std::vector<std::uint8_t> encode_bound_session_send (const bound_session_send_t &record)
{
    return encode_bound_session_send_into<std::vector<std::uint8_t>> (record);
}

zlink::message_t encode_bound_session_send_message (const bound_session_send_t &record)
{
    return encode_bound_session_send_into<native_wire_writer_t> (record).take ();
}

bound_session_send_t decode_bound_session_send (std::span<const std::uint8_t> bytes)
{
    const auto header = decode_header (bytes);
    if (header.kind != command::boundSessionSend || header.flags != 0)
        throw service_wire_error_t ("record is not a bound Session send command");
    std::size_t offset = prefix_size;
    bound_session_send_t result;
    result.actor = read_actor_route_fence (bytes, offset, "bound session Actor ID");
    result.expected_binding_generation =
      read_nonzero_u64 (bytes, offset, "expected binding generation");
    if (offset != bytes.size ())
        throw service_wire_error_t ("bound Session send command has trailing bytes");
    return result;
}

namespace
{
template <typename Action> auto generated_codec_call (Action &&action)
{
    try {
        auto result = std::forward<Action> (action) ();
        if constexpr (requires {
                          result.error;
                          result.value;
                      }) {
            if (!result)
                throw std::invalid_argument (
                  "error " + std::to_string (static_cast<unsigned> (result.error)));
            return std::move (result.value);
        } else {
            return result;
        }
    }
    catch (const std::invalid_argument &error) {
        throw service_wire_error_t (std::string ("generated service-wire codec rejected record: ")
                                    + error.what ());
    }
}

std::vector<std::uint8_t> wire_bytes (std::span<const std::uint8_t> bytes);
template <typename Record = service_wire_pilot_relocation_id>
Record to_generated (const relocation_id_t &value);
template <typename Record = service_wire_pilot_coordinator_fence>
Record to_generated (const relocation_coordinator_fence_t &value);
service_wire_pilot_relocation_role to_generated (relocation_role_t value);
relocation_role_t from_generated (service_wire_pilot_relocation_role value);
template <typename Record = service_wire_pilot_fence>
Record to_generated (const actor_route_fence_t &value);
actor_route_fence_t from_generated (const service_wire_pilot_fence &value);
relocation_id_t from_generated (const service_wire_pilot_relocation_id &value);
relocation_coordinator_fence_t from_generated (const service_wire_pilot_coordinator_fence &value);
service_wire_pilot_session_route_update
to_generated (const session_relocation_route_update_t &value);
session_relocation_route_update_t
from_generated (const service_wire_pilot_session_route_update &value);
template <typename Record>
service_wire_pilot_session_identity to_generated_session (const Record &value);
template <typename Record>
void from_generated_session (Record &record, const service_wire_pilot_session_identity &value);
void validate_session_relocation_route (const session_relocation_route_t &record);
}

namespace
{
template <typename Buffer>
void append_nonzero_u64 (Buffer &bytes, std::uint64_t value, const char *field)
{
    if (value == 0)
        throw service_wire_error_t (std::string (field) + " must be nonzero");
    append_u64 (bytes, value);
}

std::uint64_t
read_nonzero_u64 (std::span<const std::uint8_t> bytes, std::size_t &offset, const char *field)
{
    const auto value = read_u64 (bytes, offset);
    if (value == 0)
        throw service_wire_error_t (std::string (field) + " must be nonzero");
    return value;
}

relocation_id_t read_relocation_id (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    relocation_id_t result{read_u64 (bytes, offset), read_u64 (bytes, offset)};
    if (result.high == 0 && result.low == 0)
        throw service_wire_error_t ("relocation ID must not be zero");
    return result;
}

relocation_role_t read_role (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    if (offset >= bytes.size ())
        throw service_wire_error_t ("relocation role is truncated");
    const auto role = static_cast<relocation_role_t> (bytes[offset++]);
    if (role != relocation_role_t::source && role != relocation_role_t::target
        && role != relocation_role_t::coordinator)
        throw service_wire_error_t ("invalid relocation role");
    return role;
}

relocation_object_t read_object (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    if (offset >= bytes.size ())
        throw service_wire_error_t ("relocation object kind is truncated");
    relocation_object_t result;
    result.kind = static_cast<relocation_object_kind_t> (bytes[offset++]);
    const auto length = read_u16 (bytes, offset);
    if (bytes.size () - offset < length)
        throw service_wire_error_t ("relocation object body is truncated");
    const auto body = bytes.subspan (offset, length);
    offset += length;
    std::size_t body_offset = 0;
    switch (result.kind) {
        case relocation_object_kind_t::actor:
        case relocation_object_kind_t::user_spot:
            result.object_id = read_text8 (body, body_offset, "relocation object ID");
            result.object_generation =
              read_nonzero_u64 (body, body_offset, "relocation object generation");
            result.expected_authority_owner_generation =
              read_nonzero_u64 (body, body_offset, "expected authority owner generation");
            break;
        case relocation_object_kind_t::instance_spot:
            result.stable_type = read_text8 (body, body_offset, "Instance Spot type");
            result.object_id = read_text8 (body, body_offset, "Instance Spot ID");
            result.object_generation =
              read_nonzero_u64 (body, body_offset, "Instance Spot generation");
            break;
        default:
            throw service_wire_error_t ("invalid relocation object kind");
    }
    if (body_offset != body.size ())
        throw service_wire_error_t ("relocation object has trailing bytes");
    return result;
}

std::vector<std::uint8_t> wire_bytes (std::span<const std::uint8_t> bytes)
{
    return {bytes.begin (), bytes.end ()};
}

service_wire_pilot_operation_id to_generated (const wire_operation_id_t &value)
{
    return {value.high, value.low};
}

wire_operation_id_t from_generated (const service_wire_pilot_operation_id &value)
{
    return {value.high, value.low};
}

template <typename Record> Record to_generated (const relocation_id_t &value)
{
    return {value.high, value.low};
}

relocation_id_t from_generated (const service_wire_pilot_relocation_id &value)
{
    return {value.high, value.low};
}

template <typename Record> Record to_generated (const relocation_coordinator_fence_t &value)
{
    return {value.owner_id, value.lease_generation, value.node_routing_id, value.node_generation,
            value.expected_authority_store_version};
}

relocation_coordinator_fence_t from_generated (const service_wire_pilot_coordinator_fence &value)
{
    return {value.coordinator_owner_id, value.coordinator_lease_generation,
            value.coordinator_node_rid, value.coordinator_node_generation,
            value.expected_authority_store_version};
}

template <typename Record = service_wire_pilot_target_fence>
Record to_generated (const relocation_target_fence_t &value)
{
    return {value.target_node_routing_id, value.target_node_generation, value.target_owner_id,
            value.target_owner_lease_generation};
}

relocation_target_fence_t from_generated (const service_wire_pilot_target_fence &value)
{
    return {value.target_node_rid, value.target_node_generation, value.target_owner_id,
            value.target_owner_lease_generation};
}

service_wire_pilot_request_source_fence to_generated (const request_source_fence_t &value)
{
    return {value.owner_id, value.lease_generation, value.node_routing_id, value.node_generation};
}

request_source_fence_t from_generated (const service_wire_pilot_request_source_fence &value)
{
    return {value.source_owner_id, value.source_owner_lease_generation, value.source_node_rid,
            value.source_node_generation};
}

service_wire_pilot_relocation_role to_generated (relocation_role_t value)
{
    return static_cast<service_wire_pilot_relocation_role> (value);
}

relocation_role_t from_generated (service_wire_pilot_relocation_role value)
{
    return static_cast<relocation_role_t> (value);
}


template <typename Record> Record to_generated (const actor_route_fence_t &value)
{
    return {value.actor_id,
            value.object_generation,
            value.target_node_routing_id,
            value.target_node_generation,
            value.authority_owner_generation,
            value.owner_lease_generation};
}

actor_route_fence_t from_generated (const service_wire_pilot_fence &value)
{
    return {value.id,
            value.generation,
            value.target_node_rid,
            value.target_node_generation,
            value.expected_authority_owner_generation,
            value.expected_owner_lease_generation};
}

service_wire_pilot_session_identity
to_generated_session (const std::vector<std::uint8_t> &owner_node_routing_id,
                      std::uint64_t owner_node_generation,
                      const std::string &owner_id,
                      std::uint64_t owner_lease_generation,
                      const std::vector<std::uint8_t> &session_routing_id,
                      std::uint64_t binding_generation)
{
    return {owner_node_routing_id,  owner_node_generation, owner_id,
            owner_lease_generation, session_routing_id,    binding_generation};
}

template <typename Record>
service_wire_pilot_session_identity to_generated_session (const Record &value)
{
    return to_generated_session (value.session_owner_node_routing_id,
                                 value.session_owner_node_generation, value.session_owner_id,
                                 value.session_owner_lease_generation, value.session_routing_id,
                                 value.binding_generation);
}

template <typename Record>
void from_generated_session (Record &record, const service_wire_pilot_session_identity &value)
{
    record.session_owner_node_routing_id = value.session_owner_node_rid;
    record.session_owner_node_generation = value.session_owner_node_generation;
    record.session_owner_id = value.session_owner_id;
    record.session_owner_lease_generation = value.session_owner_lease_generation;
    record.session_routing_id = value.session_rid;
    record.binding_generation = value.binding_generation;
}

service_wire_pilot_session_route_update
to_generated (const session_relocation_route_update_t &value)
{
    return {static_cast<service_wire_pilot_session_route_action> (value.action),
            value.previous_authority_owner_generation,
            value.target_authority_owner_generation,
            value.target_node_routing_id,
            value.target_node_generation,
            value.target_owner_lease_generation,
            value.current_authority_owner_generation};
}

session_relocation_route_update_t
from_generated (const service_wire_pilot_session_route_update &value)
{
    return {static_cast<session_relocation_route_action_t> (value.action),
            value.previous_authority_owner_generation,
            value.target_authority_owner_generation,
            value.target_node_rid,
            value.target_node_generation,
            value.current_authority_owner_generation,
            value.target_owner_lease_generation};
}

void validate_session_relocation_route (const session_relocation_route_t &record)
{
    if (record.route.action == session_relocation_route_action_t::commit) {
        if (record.sender_role != relocation_role_t::target
            || record.route.previous_authority_owner_generation == 0
            || record.route.target_authority_owner_generation
                 <= record.route.previous_authority_owner_generation
            || record.route.target_node_generation == 0
            || record.route.target_owner_lease_generation == 0
            || record.route.current_authority_owner_generation != 0)
            throw service_wire_error_t (
              "Session relocation commit route has an invalid authority fence");
        return;
    }
    if (record.route.action != session_relocation_route_action_t::abort
        || record.sender_role != relocation_role_t::source
        || record.route.current_authority_owner_generation == 0
        || record.route.previous_authority_owner_generation != 0
        || record.route.target_authority_owner_generation != 0
        || !record.route.target_node_routing_id.empty () || record.route.target_node_generation != 0
        || record.route.target_owner_lease_generation != 0)
        throw service_wire_error_t (
          "Session relocation abort route has an invalid authority fence");
}

service_wire_pilot_object_reservation_fence to_generated (const object_reservation_fence_t &value)
{
    return {value.reservation_id,         value.expected_store_version,
            value.object_generation,      value.authority_owner_generation,
            value.target_node_routing_id, value.target_node_generation,
            value.target_owner_id,        value.target_owner_lease_generation,
            value.pending_capacity_delta};
}

object_reservation_fence_t from_generated (const service_wire_pilot_object_reservation_fence &value)
{
    return {value.reservation_id,        value.expected_store_version,
            value.object_generation,     value.authority_owner_generation,
            value.target_node_rid,       value.target_node_generation,
            value.target_owner_id,       value.target_owner_lease_generation,
            value.pending_capacity_delta};
}
}

std::vector<std::uint8_t> encode_reply_relay (const reply_relay_t &record)
{
    auto encoded = generated_codec_call ([&] {
        service_wire_pilot_reply_context context;
        context.kind = service_wire_pilot_reply_context_kind::maintenance_relocation;
        context.relocation = to_generated (record.relocation);
        context.target_attempt_generation = record.target_attempt_generation;
        context.coordinator = to_generated (record.coordinator);
        context.participant_id = record.participant_id;
        context.sequence = record.sequence;
        return encode_reply_relay_33 (
          {to_generated (record.operation), record.reply_route_id, std::move (context),
           record.terminal_result, static_cast<std::uint32_t> (record.failure_code), std::nullopt});
    });
    if (encoded.size () != 1)
        throw service_wire_error_t (
          "generated maintenance reply relay unexpectedly has a payload frame");
    return std::move (encoded.front ());
}

reply_relay_t decode_reply_relay (std::span<const std::uint8_t> bytes)
{
    const auto generated =
      generated_codec_call ([&] { return decode_reply_relay_33 ({wire_bytes (bytes)}); });
    if (generated.context.kind != service_wire_pilot_reply_context_kind::maintenance_relocation
        || generated.payload)
        throw service_wire_error_t (
          "reply relay context is not payload-free maintenance relocation");
    return {from_generated (generated.operation),
            generated.reply_route_id,
            from_generated (generated.context.relocation),
            generated.context.target_attempt_generation,
            from_generated (generated.context.coordinator),
            generated.context.participant_id,
            generated.context.sequence,
            generated.terminal_result,
            static_cast<framework_error_code> (generated.failure_code)};
}

std::vector<std::byte>
encode_relocation_completion_reply (const reply_relay_t &relay,
                                    const std::optional<application_payload_t> &reply)
{
    std::vector<std::uint8_t> result;
    append_u32 (result, reply ? 2 : 1);
    const auto append_part = [&] (const std::vector<std::uint8_t> &part) {
        if (part.size () > std::numeric_limits<std::uint32_t>::max ())
            throw service_wire_error_t ("Relocation completion reply part exceeds u32");
        append_u32 (result, static_cast<std::uint32_t> (part.size ()));
        result.insert (result.end (), part.begin (), part.end ());
    };
    append_part (encode_reply_relay (relay));
    if (reply)
        append_part (encode_application_payload (*reply));
    const auto bytes = std::as_bytes (std::span (result));
    return {bytes.begin (), bytes.end ()};
}

std::pair<reply_relay_t, std::optional<application_payload_t>>
decode_relocation_completion_reply (std::span<const std::byte> bytes, bool capture_flow)
{
    const std::span<const std::uint8_t> input{
      reinterpret_cast<const std::uint8_t *> (bytes.data ()), bytes.size ()};
    std::size_t offset = 0;
    const auto parts = read_u32 (input, offset);
    if (parts != 1 && parts != 2)
        throw service_wire_error_t ("Invalid relocation completion reply part count");
    const auto read_part = [&] {
        const auto length = read_u32 (input, offset);
        if (length > input.size () - offset)
            throw service_wire_error_t ("Truncated relocation completion reply");
        const auto part = input.subspan (offset, length);
        offset += length;
        return part;
    };
    auto relay = decode_reply_relay (read_part ());
    std::optional<application_payload_t> reply;
    if (parts == 2)
        reply = decode_application_payload (read_part (), capture_flow);
    if (offset != input.size () || (relay.terminal_result != 0 && reply))
        throw service_wire_error_t ("Invalid relocation completion reply");
    return {std::move (relay), std::move (reply)};
}

std::vector<std::uint8_t> encode_relocation_control (const relocation_control_t &record)
{
    return std::visit (
      [] (const auto &value) {
          using record_t = std::decay_t<decltype (value)>;
          if constexpr (std::is_same_v<record_t, relocation_prepare_t>) {
              if (value.application_version
                  > static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ()))
                  throw service_wire_error_t (
                    "application version exceeds the signed ordinal range");
              namespace codec = generated::detail;
              auto frames = generated_codec_call ([&] {
                  return codec::encode_relocationPrepare_40_frames (
                    {0,
                     to_generated<codec::relocation_id_t> (value.relocation),
                     {value.target_attempt_generation},
                     to_generated<codec::relocation_coordinator_fence_t> (value.coordinator),
                     to_generated<codec::relocation_target_fence_t> (value.target),
                     static_cast<codec::relocation_role_t> (value.initiator_role),
                     to_generated<codec::relocation_object_identity_t> (value.object),
                     {value.source_node_routing_id},
                     {value.source_node_generation},
                     {value.payload_total_length},
                     {value.payload_chunk_count},
                     {value.payload_checksum_crc32c},
                     {static_cast<std::int64_t> (value.application_version)},
                     {value.deadline_unix_ms}});
              });
              return std::move (frames.front ());
          } else if constexpr (std::is_same_v<record_t, relocation_ready_t>) {
              return generated_codec_call ([&] {
                  return encode_relocation_ready_30 (
                    {to_generated (value.relocation), value.target_attempt_generation,
                     to_generated (value.coordinator), to_generated (value.target),
                     to_generated (value.object), to_generated (value.sender_role)});
              });
          } else if constexpr (std::is_same_v<record_t, relocation_failed_t>) {
              return generated_codec_call ([&] {
                  return encode_relocation_failed_53 (
                    {to_generated (value.relocation), value.target_attempt_generation,
                     to_generated (value.coordinator), to_generated (value.target),
                     to_generated (value.object), to_generated (value.sender_role),
                     value.failure_code});
              });
          } else if constexpr (std::is_same_v<record_t, relocation_data_t>) {
              return generated_codec_call ([&] {
                  auto bytes = b3_header (31);
                  b3_source_base (bytes, to_generated (value.relocation),
                                  value.target_attempt_generation, to_generated (value.coordinator),
                                  to_generated (value.sender_role), to_generated (value.object));
                  const auto frozen = encode_frozen_record (value.record);
                  bytes.insert (bytes.end (), frozen.begin (), frozen.end ());
                  return bytes;
              });
          } else if constexpr (std::is_same_v<record_t, relocation_state_t>) {
              return generated_codec_call ([&] {
                  return encode_relocation_state_52 (
                    {to_generated (value.relocation), value.target_attempt_generation,
                     to_generated (value.coordinator), to_generated (value.sender_role),
                     to_generated (value.object), value.chunk_ordinal, value.chunk_data});
              });
          } else {
              return generated_codec_call ([&] {
                  return encode_relocation_cutover_34 (
                    {to_generated (value.relocation), value.target_attempt_generation,
                     to_generated (value.coordinator), to_generated (value.sender_role),
                     to_generated (value.object), value.boundary_record_count,
                     value.boundary_checksum_crc32c});
              });
          }
      },
      record);
}

relocation_control_t decode_relocation_control (std::span<const std::uint8_t> bytes)
{
    const auto header = decode_header (bytes);
    if (header.flags != 0)
        throw service_wire_error_t ("invalid relocation control flags");
    switch (header.kind) {
        case command::relocationPrepare: {
            namespace codec = generated::detail;
            const auto value = generated_codec_call (
              [&] { return codec::decode_relocationPrepare_40_frames ({wire_bytes (bytes)}); });
            return relocation_prepare_t{
              {value.relocation.high.value, value.relocation.low.value},
              value.targetAttemptGeneration.value,
              {value.coordinator.coordinatorOwnerId.value,
               value.coordinator.coordinatorLeaseGeneration.value,
               value.coordinator.coordinatorNodeRid.value,
               value.coordinator.coordinatorNodeGeneration.value,
               value.coordinator.expectedAuthorityStoreVersion.value},
              {value.target.targetNodeRid.value, value.target.targetNodeGeneration.value,
               value.target.targetOwnerId.value, value.target.targetOwnerLeaseGeneration.value},
              static_cast<relocation_role_t> (value.initiatorRole),
              from_generated (value.object),
              value.sourceNodeRid.value,
              value.sourceNodeGeneration.value,
              value.payloadTotalLength.value,
              value.payloadChunkCount.value,
              value.payloadChecksumCrc32c.value,
              static_cast<std::uint64_t> (value.applicationVersion.value),
              value.deadlineUnixMs.value};
        }

        case command::relocationReady: {
            const auto generated = generated_codec_call (
              [&] { return decode_relocation_ready_30 (wire_bytes (bytes)); });
            return relocation_ready_t{
              from_generated (generated.relocation),  generated.target_attempt_generation,
              from_generated (generated.coordinator), from_generated (generated.target),
              from_generated (generated.object),      from_generated (generated.sender_role)};
        }
        case command::relocationFailed: {
            const auto generated = generated_codec_call (
              [&] { return decode_relocation_failed_53 (wire_bytes (bytes)); });
            return relocation_failed_t{from_generated (generated.relocation),
                                       generated.target_attempt_generation,
                                       from_generated (generated.coordinator),
                                       from_generated (generated.target),
                                       from_generated (generated.object),
                                       from_generated (generated.sender_role),
                                       generated.failure_code};
        }
        case command::relocationData: {
            return generated_codec_call ([&] {
                const auto frame = wire_bytes (bytes);
                auto offset = b3_header (frame, 31, "relocationData header");
                const auto relocation = b3_id (frame, offset, "relocation");
                const auto attempt = batch_nz (frame, offset, "target attempt");
                const auto coordinator = b3_coordinator (frame, offset);
                const auto role = b3_role (frame, offset);
                const auto object = batch_read_object (frame, offset);
                return relocation_data_t{
                  from_generated (relocation),  attempt,
                  from_generated (coordinator), from_generated (role),
                  from_generated (object),      decode_frozen_record (bytes.subspan (offset))};
            });
        }
        case command::relocationCutover: {
            const auto generated = generated_codec_call (
              [&] { return decode_relocation_cutover_34 (wire_bytes (bytes)); });
            return relocation_cutover_t{
              from_generated (generated.relocation),  generated.target_attempt_generation,
              from_generated (generated.coordinator), from_generated (generated.sender_role),
              from_generated (generated.object),      generated.boundary_record_count,
              generated.boundary_checksum_crc32c};
        }
        case command::relocationState: {
            const auto generated = generated_codec_call (
              [&] { return decode_relocation_state_52 (wire_bytes (bytes)); });
            return relocation_state_t{from_generated (generated.relocation),
                                      generated.target_attempt_generation,
                                      from_generated (generated.coordinator),
                                      from_generated (generated.sender_role),
                                      from_generated (generated.object),
                                      generated.chunk_ordinal,
                                      generated.chunk_data};
        }
        default:
            throw service_wire_error_t ("record is not a maintenance relocation control command");
    }
}

std::uint32_t relocation_checksum_crc32c (std::span<const std::uint8_t> payload) noexcept
{
    return zlink::framework::detail::crc32c (payload);
}

namespace
{
bool read_bool8 (std::span<const std::uint8_t> bytes, std::size_t &offset, const char *field)
{
    if (offset >= bytes.size () || bytes[offset] > 1)
        throw service_wire_error_t (std::string ("invalid or truncated ") + field);
    return bytes[offset++] != 0;
}

std::span<const std::uint8_t>
read_body16 (std::span<const std::uint8_t> bytes, std::size_t &offset, const char *field)
{
    const auto length = read_u16 (bytes, offset);
    if (bytes.size () - offset < length)
        throw service_wire_error_t (std::string (field) + " is truncated");
    const auto result = bytes.subspan (offset, length);
    offset += length;
    return result;
}

void require_end (std::span<const std::uint8_t> bytes, std::size_t offset, const char *field)
{
    if (offset != bytes.size ())
        throw service_wire_error_t (std::string (field) + " has trailing bytes");
}

void read_actor_identity (std::span<const std::uint8_t> bytes,
                          std::size_t &offset,
                          const char *field)
{
    (void) read_text8 (bytes, offset, field);
    (void) read_nonzero_u64 (bytes, offset, "Actor generation");
}

void read_spot_identity (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    (void) read_text8 (bytes, offset, "Spot ID");
    (void) read_nonzero_u64 (bytes, offset, "Spot generation");
}

frozen_target_identity_t read_spot_route (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    frozen_target_identity_t result;
    result.kind = relocation_object_kind_t::user_spot;
    result.object_id = read_text8 (bytes, offset, "Spot ID");
    result.object_generation = read_nonzero_u64 (bytes, offset, "Spot generation");
    result.target_node_routing_id = read_bytes8 (bytes, offset, "target node RID");
    result.target_node_generation = read_nonzero_u64 (bytes, offset, "target node generation");
    result.authority_owner_generation =
      read_nonzero_u64 (bytes, offset, "expected authority owner generation");
    result.owner_lease_generation =
      read_nonzero_u64 (bytes, offset, "expected owner lease generation");
    return result;
}

frozen_target_identity_t read_actor_route (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    frozen_target_identity_t result;
    result.kind = relocation_object_kind_t::actor;
    result.object_id = read_text8 (bytes, offset, "Actor ID");
    result.object_generation = read_nonzero_u64 (bytes, offset, "Actor generation");
    result.target_node_routing_id = read_bytes8 (bytes, offset, "target node RID");
    result.target_node_generation = read_nonzero_u64 (bytes, offset, "target node generation");
    result.authority_owner_generation =
      read_nonzero_u64 (bytes, offset, "expected authority owner generation");
    result.owner_lease_generation =
      read_nonzero_u64 (bytes, offset, "expected owner lease generation");
    return result;
}

application_payload_t read_application_payload_envelope (std::span<const std::uint8_t> bytes,
                                                         std::size_t &offset,
                                                         bool capture_flow = true)
{
    const auto start = offset;
    if (offset >= bytes.size () || bytes[offset++] != 1)
        throw service_wire_error_t ("application payload envelope version must be one");
    const auto length = read_u32 (bytes, offset);
    if (bytes.size () - offset < length)
        throw service_wire_error_t ("application payload envelope is truncated");
    const auto body = bytes.subspan (offset, length);
    offset += length;
    std::size_t body_offset = 0;
    (void) read_text8 (body, body_offset, "packet name");
    (void) read_text8 (body, body_offset, "content type");
    const auto payload_length = read_u32 (body, body_offset);
    if (body.size () - body_offset != payload_length)
        throw service_wire_error_t ("application payload length does not match its body");
    /* flow-correlation §4: forward the capture gate so an Off caller does
     * not materialize the observation-only flow pair here. */
    return decode_application_payload (bytes.subspan (start, offset - start), capture_flow);
}

std::uint8_t decode_follow_hop_metadata (std::string_view value)
{
    if (value.size () != 1 || value.front () < '0' || value.front () > '0' + messageFollowHopCount)
        throw service_wire_error_t ("invalid Message Follow hop metadata");
    return static_cast<std::uint8_t> (value.front () - '0');
}

std::uint8_t read_metadata_frame (std::span<const std::uint8_t> bytes,
                                  std::size_t &offset,
                                  std::vector<frozen_metadata_entry_t> *entries)
{
    std::uint8_t hop = 0;
    const auto start = offset;
    if (offset >= bytes.size () || bytes[offset++] != 1)
        throw service_wire_error_t ("metadata frame version must be one");
    if (offset >= bytes.size ())
        throw service_wire_error_t ("metadata entry count is truncated");
    const auto count = bytes[offset++];
    std::vector<std::string> keys;
    keys.reserve (count);
    for (std::uint16_t index = 0; index < count; ++index) {
        auto key = read_text8 (bytes, offset, "metadata key");
        if (std::find (keys.begin (), keys.end (), key) != keys.end ())
            throw service_wire_error_t ("metadata keys must be unique");
        const auto value = read_text16 (bytes, offset, "metadata value");
        if (key == message_follow_hop_count_metadata_key)
            hop = decode_follow_hop_metadata (value);
        else if (entries)
            entries->push_back ({key, value});
        keys.push_back (std::move (key));
        if (offset - start > metadataBytes)
            throw service_wire_error_t ("metadata frame exceeds 1024 encoded bytes");
    }
    return hop;
}

void read_membership_snapshot (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    read_actor_identity (bytes, offset, "membership Actor ID");
    read_spot_identity (bytes, offset);
}

void read_optional_membership_snapshot (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    const auto present = read_bool8 (bytes, offset, "membership presence");
    const auto body = read_body16 (bytes, offset, "optional membership");
    if (!present) {
        if (!body.empty ())
            throw service_wire_error_t ("absent membership snapshot has a body");
        return;
    }
    std::size_t body_offset = 0;
    read_membership_snapshot (body, body_offset);
    require_end (body, body_offset, "optional membership snapshot");
}

void read_actor_control (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    if (offset >= bytes.size ())
        throw service_wire_error_t ("Actor lifecycle kind is truncated");
    const auto lifecycle = bytes[offset++];
    if (lifecycle < 1 || lifecycle > 5)
        throw service_wire_error_t ("invalid Actor lifecycle kind");
    const auto body = read_body16 (bytes, offset, "Actor control body");
    std::size_t body_offset = 0;
    if (lifecycle == 1 || lifecycle == 4)
        read_membership_snapshot (body, body_offset);
    else if (lifecycle == 2) {
        read_optional_membership_snapshot (body, body_offset);
        read_membership_snapshot (body, body_offset);
    } else if (lifecycle == 3) {
        read_membership_snapshot (body, body_offset);
        read_membership_snapshot (body, body_offset);
    } else
        read_membership_snapshot (body, body_offset);
    require_end (body, body_offset, "Actor control body");
}

void read_send_ready_destination (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    if (offset >= bytes.size ())
        throw service_wire_error_t ("send-ready destination is truncated");
    const auto kind = bytes[offset++];
    if (kind < 1 || kind > 5)
        throw service_wire_error_t ("invalid send-ready destination kind");
    const auto body = read_body16 (bytes, offset, "send-ready destination");
    std::size_t body_offset = 0;
    if (kind == 1)
        (void) read_bytes8 (body, body_offset, "target node RID");
    else if (kind == 2)
        (void) read_text8 (body, body_offset, "channel name");
    else if (kind == 3)
        read_spot_route (body, body_offset);
    else {
        read_actor_route (body, body_offset);
        if (kind == 5)
            (void) read_nonzero_u64 (body, body_offset, "binding generation");
    }
    require_end (body, body_offset, "send-ready destination");
}

instance_spot_activation_target_t read_instance_route (std::span<const std::uint8_t> bytes,
                                                       std::size_t &offset)
{
    if (offset >= bytes.size () || (bytes[offset] != 1 && bytes[offset] != 2))
        throw service_wire_error_t ("invalid Instance route kind");
    const bool ready = bytes[offset++] == 1;
    const auto route = read_body16 (bytes, offset, "Instance route");
    std::size_t route_offset = 0;
    instance_spot_activation_target_t target;
    target.target_node_routing_id = read_bytes8 (route, route_offset, "target node RID");
    target.target_node_generation =
      read_nonzero_u64 (route, route_offset, "target node generation");
    target.spot_id = read_text8 (route, route_offset, "target SpotId");
    if (ready) {
        target.object_generation = read_nonzero_u64 (route, route_offset, "object generation");
        target.owner_id = read_text8 (route, route_offset, "owner ID");
        target.authority_owner_generation =
          read_nonzero_u64 (route, route_offset, "authority owner generation");
        target.owner_lease_generation = read_nonzero_u64 (route, route_offset, "lease generation");
        target.store_version =
          read_text16 (route, route_offset, "StoreVersion", authorityStoreVersionBytes);
        target.instance_intent = read_bool8 (route, route_offset, "Instance intent");
    } else {
        target.mesh_name = read_text8 (route, route_offset, "target MeshName");
        target.stable_type = read_text8 (route, route_offset, "stable type");
        target.descriptor_version = read_text8 (route, route_offset, "target descriptor version");
        target.deadline_unix_ms = read_nonzero_u64 (route, route_offset, "deadline Unix ms");
    }
    if (route_offset != route.size ()) {
        throw service_wire_error_t ("Instance Spot activation route has trailing bytes");
    }
    return target;
}

void append_instance_route (std::vector<std::uint8_t> &bytes,
                            const instance_spot_activation_target_t &target)
{
    const bool ready = target.authority_owner_generation != 0;
    if (target.target_node_generation == 0
        || (ready && (target.object_generation == 0 || target.owner_lease_generation == 0))
        || (!ready && target.deadline_unix_ms == 0))
        throw service_wire_error_t ("Instance route contains a zero required field");
    if (ready && target.store_version.empty ())
        throw service_wire_error_t ("ready Instance route has an empty StoreVersion");
    std::vector<std::uint8_t> route;
    append_bytes8 (route, target.target_node_routing_id, "target node RID");
    append_u64 (route, target.target_node_generation);
    append_text8 (route, target.spot_id, "target SpotId");
    if (ready) {
        append_u64 (route, target.object_generation);
        append_text8 (route, target.owner_id, "owner ID");
        append_u64 (route, target.authority_owner_generation);
        append_u64 (route, target.owner_lease_generation);
        append_text16 (route, target.store_version, "StoreVersion", authorityStoreVersionBytes);
        route.push_back (target.instance_intent ? 1 : 0);
    } else {
        append_text8 (route, target.mesh_name, "target MeshName");
        append_text8 (route, target.stable_type, "stable type");
        append_text8 (route, target.descriptor_version, "target descriptor version");
        append_u64 (route, target.deadline_unix_ms);
    }
    if (route.size () > std::numeric_limits<std::uint16_t>::max ()) {
        throw service_wire_error_t ("Instance Spot activation route exceeds u16 bound");
    }

    bytes.push_back (ready ? 1 : 2);
    append_u16 (bytes, static_cast<std::uint16_t> (route.size ()));
    bytes.insert (bytes.end (), route.begin (), route.end ());
}

std::optional<frozen_target_identity_t>
project_instance_target (const instance_spot_activation_target_t &target)
{
    if (target.authority_owner_generation == 0)
        return std::nullopt; // A cold activation route has no existing incarnation.
    return frozen_target_identity_t{relocation_object_kind_t::instance_spot,
                                    target.spot_id,
                                    target.object_generation,
                                    target.target_node_routing_id,
                                    target.target_node_generation,
                                    target.authority_owner_generation,
                                    target.owner_lease_generation};
}

struct frozen_body_validation_t
{
    std::optional<bool> instance_request;
    std::optional<frozen_instance_spot_route_t> instance_route;
    std::optional<frozen_target_identity_t> target;
    std::optional<application_payload_t> application;
};

frozen_body_validation_t read_frozen_body (std::span<const std::uint8_t> bytes,
                                           std::size_t &offset,
                                           frozen_record_kind_t kind,
                                           bool capture_flow = true)
{
    frozen_body_validation_t validation;
    const auto wire_kind = static_cast<std::uint8_t> (kind);
    if (wire_kind == 1 || wire_kind == 2) {
        validation.application = read_application_payload_envelope (bytes, offset, capture_flow);
    } else if (wire_kind == 3 || wire_kind == 4) {
        (void) read_text8 (bytes, offset, "channel name");
        validation.application = read_application_payload_envelope (bytes, offset, capture_flow);
    } else if (wire_kind == 5 || wire_kind == 6) {
        validation.target = read_spot_route (bytes, offset);
        validation.application = read_application_payload_envelope (bytes, offset, capture_flow);
    } else if (wire_kind == 7) {
        (void) read_text8 (bytes, offset, "channel name");
        (void) read_text8 (bytes, offset, "topic");
        validation.application = read_application_payload_envelope (bytes, offset, capture_flow);
    } else if (wire_kind == 8) {
        read_actor_control (bytes, offset);
    } else if (wire_kind == 9 || wire_kind == 10) {
        validation.target = read_actor_route (bytes, offset);
        validation.application = read_application_payload_envelope (bytes, offset, capture_flow);
    } else if (wire_kind == 11) {
        const auto terminal = read_u32 (bytes, offset);
        const auto failure = static_cast<framework_error_code> (read_u32 (bytes, offset));
        const auto has_payload = read_bool8 (bytes, offset, "completion payload presence");
        if (!valid_terminal_failure (terminal, failure) || (terminal != 0 && has_payload))
            throw service_wire_error_t ("completion terminal, failure, and payload do not match");
        if (has_payload)
            read_application_payload_envelope (bytes, offset, capture_flow);
    } else if (wire_kind == 12) {
        read_send_ready_destination (bytes, offset);
    } else if (wire_kind == 13) {
        if (offset >= bytes.size () || bytes[offset] > 9)
            throw service_wire_error_t ("invalid relocation control phase");
        ++offset;
        (void) read_role (bytes, offset);
        (void) read_relocation_id (bytes, offset);
        (void) read_object (bytes, offset);
        const auto terminal = read_u32 (bytes, offset);
        const auto failure = static_cast<framework_error_code> (read_u32 (bytes, offset));
        if (!valid_terminal_failure (terminal, failure))
            throw service_wire_error_t ("relocation control terminal and failure do not match");
    } else if (wire_kind == 14) {
        validation.instance_route = frozen_instance_spot_route_t{
          read_instance_route (bytes, offset),
          read_nonzero_u64 (bytes, offset, "Instance source node generation")};
        validation.target = project_instance_target (validation.instance_route->target);
        if (offset >= bytes.size () || bytes[offset] < 1 || bytes[offset] > 2)
            throw service_wire_error_t ("invalid Instance activation operation kind");
        validation.instance_request = bytes[offset++] == 2;
        validation.application = read_application_payload_envelope (bytes, offset, capture_flow);
    }
    return validation;
}

bool operation_is_zero (const wire_operation_id_t &value) noexcept
{
    return value.high == 0 && value.low == 0;
}

bool metadata_allowed (frozen_record_kind_t kind) noexcept
{
    const auto value = static_cast<std::uint8_t> (kind);
    return (value >= 1 && value <= 7) || value == 9 || value == 10 || value == 14;
}

void validate_operation_matrix (const frozen_record_t &record, std::optional<bool> instance_request)
{
    const auto kind = static_cast<std::uint8_t> (record.kind);
    const auto zero = operation_is_zero (record.operation);
    const auto operation = record.operation_kind;
    bool valid = false;
    if (kind == 1 || kind == 3 || kind == 7 || kind == 12)
        valid = operation == 0 && zero;
    else if (kind == 2)
        valid = operation == 1 && !zero;
    else if (kind == 4)
        valid = operation == 2 && !zero;
    else if (kind == 5 || kind == 9)
        valid = operation == 0 && !zero;
    else if (kind == 6)
        valid = operation == 3 && !zero;
    else if (kind == 10)
        valid = operation == 4 && !zero;
    else if (kind == 8)
        valid = (operation == 0 && zero)
                || ((operation == 6 || operation == 7 || operation == 8) && !zero);
    else if (kind == 11)
        valid = operation >= 1 && operation <= 15 && !zero;
    else if (kind == 13)
        valid = operation == 0 && zero;
    else if (kind == 14 && instance_request) {
        valid = *instance_request ? operation == 12 && !zero : operation == 0 && zero;
    }
    if (!valid)
        throw service_wire_error_t (
          "frozen record kind, operation kind, and operation ID do not match");
    const auto requires_reply =
      operation == 1 || operation == 2 || operation == 3 || operation == 4 || operation == 12;
    if (requires_reply != record.reply_route_id.has_value ())
        throw service_wire_error_t ("frozen reply route does not match the operation kind");
}

void append_frozen_source (std::vector<std::uint8_t> &output,
                           const frozen_application_record_t &record)
{
    std::vector<std::uint8_t> body;
    append_bytes8 (body, record.source.node_routing_id, "source node RID");
    if (record.source.node_generation == 0 || record.source.owner_id.empty ()
        || record.source.lease_generation == 0) {
        throw service_wire_error_t ("frozen source fence contains a zero required field");
    }
    append_u64 (body, record.source.node_generation);
    append_text8 (body, record.source.owner_id, "source owner ID");
    append_u64 (body, record.source.lease_generation);
    if (record.source_kind == frozen_source_kind_t::spot) {
        if (!record.source_spot_id)
            throw service_wire_error_t ("frozen Spot source is missing");
        append_text8 (body, *record.source_spot_id, "source Spot ID");
    } else if (record.source_kind == frozen_source_kind_t::actor
               || record.source_kind == frozen_source_kind_t::bound_session) {
        if (!record.source_actor || record.source_actor->second == 0)
            throw service_wire_error_t ("frozen Actor source is missing");
        append_text8 (body, record.source_actor->first, "source Actor ID");
        append_u64 (body, record.source_actor->second);
        if (record.source_kind == frozen_source_kind_t::bound_session) {
            if (!record.source_session_routing_id || record.source_binding_generation == 0
                || record.source_session_sequence == 0) {
                throw service_wire_error_t ("frozen bound Session source is incomplete");
            }
            append_bytes8 (body, *record.source_session_routing_id, "source Session RID");
            append_u64 (body, record.source_binding_generation);
            append_u64 (body, record.source_session_sequence);
        }
    }
    if (body.size () > std::numeric_limits<std::uint16_t>::max ())
        throw service_wire_error_t ("frozen source exceeds u16 bound");
    append_u16 (output, static_cast<std::uint16_t> (body.size ()));
    output.insert (output.end (), body.begin (), body.end ());
}

void append_frozen_metadata (std::vector<std::uint8_t> &output,
                             const std::vector<frozen_metadata_entry_t> &metadata,
                             std::uint8_t hop)
{
    const auto count = metadata.size () + (hop != 0 ? 1 : 0);
    if (count == 0) {
        output.push_back (0);
        return;
    }
    if (count > std::numeric_limits<std::uint8_t>::max ())
        throw service_wire_error_t ("too many frozen metadata entries");
    output.push_back (1);
    const auto start = output.size ();
    output.push_back (1);
    output.push_back (static_cast<std::uint8_t> (count));
    const auto append_entry = [&] (const std::string &key, const std::string &value) {
        const auto encoded_size =
          sizeof (std::uint8_t) + key.size () + sizeof (std::uint16_t) + value.size ();
        if (encoded_size > metadataBytes || output.size () - start > metadataBytes - encoded_size)
            throw service_wire_error_t ("frozen metadata frame exceeds 1024 encoded bytes");
        append_text8 (output, key, "metadata key");
        append_text16 (output, value, "metadata value");
    };
    for (auto entry = metadata.begin (); entry != metadata.end (); ++entry) {
        if (entry->key == message_follow_hop_count_metadata_key
            || std::any_of (metadata.begin (), entry,
                            [&] (const auto &prior) { return prior.key == entry->key; }))
            throw service_wire_error_t ("frozen metadata key is reserved or duplicated");
        append_entry (entry->key, entry->value);
    }
    if (hop != 0) {
        append_entry (message_follow_hop_count_metadata_key,
                      std::string (1, static_cast<char> ('0' + hop)));
    }
}

void append_frozen_spot_route (std::vector<std::uint8_t> &output,
                               const frozen_spot_application_body_t &body)
{
    append_text8 (output, body.target.spot_id, "target Spot ID");
    if (body.target.object_generation == 0 || body.target.target_node_generation == 0
        || body.target.authority_owner_generation == 0
        || body.expected_owner_lease_generation == 0) {
        throw service_wire_error_t ("frozen Spot route contains a zero required field");
    }
    append_u64 (output, body.target.object_generation);
    append_bytes8 (output, body.target.target_node_routing_id, "target node RID");
    append_u64 (output, body.target.target_node_generation);
    append_u64 (output, body.target.authority_owner_generation);
    append_u64 (output, body.expected_owner_lease_generation);
}

void append_frozen_actor_route (std::vector<std::uint8_t> &output,
                                const frozen_actor_application_body_t &body)
{
    append_text8 (output, body.target.actor_id, "target Actor ID");
    if (body.target.object_generation == 0 || body.target.target_node_generation == 0
        || body.target.authority_owner_generation == 0 || body.target.owner_lease_generation == 0) {
        throw service_wire_error_t ("frozen Actor route contains a zero required field");
    }
    append_u64 (output, body.target.object_generation);
    append_bytes8 (output, body.target.target_node_routing_id, "target node RID");
    append_u64 (output, body.target.target_node_generation);
    append_u64 (output, body.target.authority_owner_generation);
    append_u64 (output, body.target.owner_lease_generation);
}
}

frozen_record_t decode_frozen_record_prefix (std::span<const std::uint8_t> bytes,
                                             std::size_t &consumed,
                                             bool capture_flow)
{
    std::size_t offset = 0;
    if (offset >= bytes.size ())
        throw service_wire_error_t ("frozen record kind is truncated");
    frozen_record_t result;
    result.kind = static_cast<frozen_record_kind_t> (bytes[offset++]);
    if (result.kind < frozen_record_kind_t::node_send
        || result.kind > frozen_record_kind_t::instance_spot_activation)
        throw service_wire_error_t ("invalid frozen record kind");
    if (offset >= bytes.size ())
        throw service_wire_error_t ("frozen source kind is truncated");
    result.source_kind = static_cast<frozen_source_kind_t> (bytes[offset++]);
    if (result.source_kind < frozen_source_kind_t::node
        || result.source_kind > frozen_source_kind_t::bound_session)
        throw service_wire_error_t ("invalid frozen source kind");
    const auto source = read_body16 (bytes, offset, "frozen source");
    std::size_t source_offset = 0;
    result.source.node_routing_id = read_bytes8 (source, source_offset, "source node RID");
    result.source.node_generation =
      read_nonzero_u64 (source, source_offset, "source node generation");
    result.source.owner_id = read_text8 (source, source_offset, "source owner ID");
    result.source.lease_generation =
      read_nonzero_u64 (source, source_offset, "source owner lease generation");
    if (result.source_kind == frozen_source_kind_t::spot) {
        result.source_spot_id = read_text8 (source, source_offset, "source Spot ID");
    } else if (result.source_kind == frozen_source_kind_t::actor
               || result.source_kind == frozen_source_kind_t::bound_session) {
        auto actor_id = read_text8 (source, source_offset, "source Actor ID");
        const auto generation = read_nonzero_u64 (source, source_offset, "source Actor generation");
        result.source_actor = std::pair{std::move (actor_id), generation};
        if (result.source_kind == frozen_source_kind_t::bound_session) {
            result.source_session_routing_id =
              read_bytes8 (source, source_offset, "source Session RID");
            result.source_binding_generation =
              read_nonzero_u64 (source, source_offset, "source binding generation");
            result.source_session_sequence =
              read_nonzero_u64 (source, source_offset, "source Session sequence");
        }
    }
    require_end (source, source_offset, "frozen source");
    const auto infrastructure = result.kind == frozen_record_kind_t::spot_control
                                || result.kind == frozen_record_kind_t::send_ready
                                || result.kind == frozen_record_kind_t::relocation_control;
    if (infrastructure && result.source_kind != frozen_source_kind_t::node)
        throw service_wire_error_t ("infrastructure frozen record requires a node source");
    result.has_metadata = read_bool8 (bytes, offset, "metadata presence");
    if (result.has_metadata) {
        if (!metadata_allowed (result.kind))
            throw service_wire_error_t ("metadata is forbidden for this frozen record kind");
        result.message_follow_hop_count = read_metadata_frame (
          bytes, offset,
          result.kind == frozen_record_kind_t::instance_spot_activation ? &result.instance_metadata
                                                                        : nullptr);
    }
    result.operation.high = read_u64 (bytes, offset);
    result.operation.low = read_u64 (bytes, offset);
    result.operation_kind = read_u32 (bytes, offset);
    if (result.operation_kind > 15)
        throw service_wire_error_t ("invalid frozen operation kind");
    const auto reply = read_body16 (bytes, offset, "frozen reply route");
    std::size_t reply_offset = 0;
    if (!reply.empty ())
        result.reply_route_id = read_nonzero_u64 (reply, reply_offset, "reply route ID");
    require_end (reply, reply_offset, "frozen reply route");
    auto body = read_frozen_body (bytes, offset, result.kind, capture_flow);
    validate_operation_matrix (result, body.instance_request);
    result.target = std::move (body.target);
    result.instance_route = std::move (body.instance_route);
    result.application = std::move (body.application);
    result.canonical_bytes.assign (bytes.begin (),
                                   bytes.begin () + static_cast<std::ptrdiff_t> (offset));
    consumed = offset;
    return result;
}

frozen_record_t decode_frozen_record (std::span<const std::uint8_t> bytes, bool capture_flow)
{
    std::size_t consumed = 0;
    auto result = decode_frozen_record_prefix (bytes, consumed, capture_flow);
    require_end (bytes, consumed, "frozen record");
    return result;
}

std::vector<std::uint8_t> encode_frozen_record (const frozen_record_t &record)
{
    if (record.canonical_bytes.empty ())
        throw service_wire_error_t ("canonical frozen record bytes must not be empty");
    const auto decoded = decode_frozen_record (record.canonical_bytes);
    auto expected = record;
    expected.canonical_bytes = decoded.canonical_bytes;
    if (decoded != expected)
        throw service_wire_error_t ("frozen record summary does not match its canonical bytes");
    return record.canonical_bytes;
}

frozen_record_t build_frozen_application_record (frozen_application_record_t record,
                                                 bool include_canonical)
{
    const auto kind = static_cast<std::uint8_t> (record.kind);
    const auto spot = kind == 5 || kind == 6;
    const auto actor = kind == 9 || kind == 10;
    const auto instance = record.kind == frozen_record_kind_t::instance_spot_activation;
    const auto *activation = std::get_if<frozen_instance_spot_application_body_t> (&record.body);
    if (!(spot && std::holds_alternative<frozen_spot_application_body_t> (record.body))
        && !(actor && std::holds_alternative<frozen_actor_application_body_t> (record.body))
        && !(instance && activation)) {
        throw service_wire_error_t ("typed frozen application body does not match its record kind");
    }
    const auto source_kind = static_cast<std::uint8_t> (record.source_kind);
    if (source_kind < 1 || source_kind > 4)
        throw service_wire_error_t ("invalid frozen source kind");
    if (record.message_follow_hop_count > messageFollowHopCount)
        throw service_wire_error_t ("invalid Message Follow hop count");
    if ((!record.metadata.empty () || record.message_follow_hop_count != 0)
        && !metadata_allowed (record.kind))
        throw service_wire_error_t ("metadata is forbidden for this frozen record kind");

    std::vector<std::uint8_t> bytes;
    if (include_canonical) {
        bytes = {static_cast<std::uint8_t> (record.kind),
                 static_cast<std::uint8_t> (record.source_kind)};
        append_frozen_source (bytes, record);
        append_frozen_metadata (bytes, record.metadata, record.message_follow_hop_count);
        append_u64 (bytes, record.operation.high);
        append_u64 (bytes, record.operation.low);
        append_u32 (bytes, record.operation_kind);
        if (record.reply_route_id) {
            if (*record.reply_route_id == 0)
                throw service_wire_error_t ("frozen reply route ID is zero");
            append_u16 (bytes, 8);
            append_u64 (bytes, *record.reply_route_id);
        } else {
            append_u16 (bytes, 0);
        }
        if (spot) {
            append_frozen_spot_route (bytes,
                                      std::get<frozen_spot_application_body_t> (record.body));
        } else if (actor) {
            append_frozen_actor_route (bytes,
                                       std::get<frozen_actor_application_body_t> (record.body));
        } else {
            append_instance_route (bytes, activation->route.target);
            if (activation->route.source_node_generation == 0)
                throw service_wire_error_t ("Instance source node generation is zero");
            append_u64 (bytes, activation->route.source_node_generation);
            bytes.push_back (activation->request ? 2 : 1);
        }
        const auto application = std::visit (
          [] (const auto &body) { return encode_application_payload (body.application); },
          record.body);
        bytes.insert (bytes.end (), application.begin (), application.end ());
    }
    /* The typed input has already passed the route and payload checks above.
     * Build the decoded summary directly instead of parsing the canonical
     * bytes that this function just produced. This keeps the wire codec's
     * canonical bytes as the relocation representation while avoiding an
     * encode/decode round trip on every accepted application message. */
    frozen_record_t result;
    result.kind = record.kind;
    result.source_kind = record.source_kind;
    result.source = record.source;
    result.source_spot_id = record.source_spot_id;
    result.source_actor = record.source_actor;
    result.source_session_routing_id = record.source_session_routing_id;
    result.source_binding_generation = record.source_binding_generation;
    result.source_session_sequence = record.source_session_sequence;
    result.has_metadata = !record.metadata.empty () || record.message_follow_hop_count != 0;
    result.message_follow_hop_count = record.message_follow_hop_count;
    result.operation = record.operation;
    result.operation_kind = record.operation_kind;
    result.reply_route_id = record.reply_route_id;
    if (spot) {
        auto &body = std::get<frozen_spot_application_body_t> (record.body);
        result.target = frozen_target_identity_t{
          relocation_object_kind_t::user_spot, body.target.spot_id,
          body.target.object_generation,       body.target.target_node_routing_id,
          body.target.target_node_generation,  body.target.authority_owner_generation,
          body.expected_owner_lease_generation};
    } else if (actor) {
        auto &body = std::get<frozen_actor_application_body_t> (record.body);
        result.target = frozen_target_identity_t{
          relocation_object_kind_t::actor,    body.target.actor_id,
          body.target.object_generation,      body.target.target_node_routing_id,
          body.target.target_node_generation, body.target.authority_owner_generation,
          body.target.owner_lease_generation};
    } else {
        result.target = project_instance_target (activation->route.target);
        result.instance_route = activation->route;
        result.instance_metadata = std::move (record.metadata);
    }
    validate_operation_matrix (result,
                               activation ? std::optional{activation->request} : std::nullopt);
    result.application =
      std::visit ([] (auto &body) { return std::move (body.application); }, record.body);
    if (include_canonical)
        result.canonical_bytes = std::move (bytes);
    return result;
}

frozen_record_t encode_frozen_application_record (frozen_application_record_t record)
{
    return build_frozen_application_record (std::move (record), true);
}

frozen_record_t summarize_frozen_application_record (frozen_application_record_t record)
{
    return build_frozen_application_record (std::move (record), false);
}

namespace
{
bool valid_instance_spot_operation (const instance_spot_activation_header_t &record)
{
    const bool ready_one_way = record.target.authority_owner_generation != 0 && !record.request;
    return (record.operation == wire_operation_id_t{}) == ready_one_way
           && record.request == (record.reply_route_id != 0);
}
}

std::vector<std::uint8_t>
encode_instance_spot_activation_header (const instance_spot_activation_header_t &record)
{
    const bool ready = record.target.authority_owner_generation != 0;
    if (record.target.target_node_generation == 0
        || (!ready
            && (record.target.deadline_unix_ms == 0
                || record.target.deadline_unix_ms
                     > static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ())))
        || (ready
            && (record.target.object_generation == 0 || record.target.owner_id.empty ()
                || record.target.owner_lease_generation == 0
                || record.target.store_version.empty ()))
        || record.source_node_generation == 0 || !valid_instance_spot_operation (record)) {
        throw service_wire_error_t (
          "Instance Spot activation contains a zero or inconsistent required field");
    }
    std::vector<std::uint8_t> bytes{
      magic[0], magic[1], wire_major, static_cast<std::uint8_t> (command::instanceSpot),
      static_cast<std::uint8_t> (record.has_metadata ? static_cast<std::uint8_t> (flag::metadata)
                                                     : 0)};
    append_instance_route (bytes, record.target);
    append_u64 (bytes, record.source_node_generation);
    append_bytes8 (bytes, record.source_node_routing_id, "source node RID");
    if (record.source_spot_id) {
        append_text8 (bytes, *record.source_spot_id, "source SpotId");
    } else {
        bytes.push_back (0);
    }
    bytes.push_back (record.request ? 2 : 1);
    append_u64 (bytes, record.operation.high);
    append_u64 (bytes, record.operation.low);
    if (record.request) {
        append_u64 (bytes, record.reply_route_id);
    }
    return bytes;
}

instance_spot_activation_header_t
decode_instance_spot_activation_header (std::span<const std::uint8_t> bytes)
{
    const auto header = decode_header (bytes);
    const auto metadata_flag = static_cast<std::uint8_t> (flag::metadata);
    if (header.kind != command::instanceSpot || (header.flags & ~metadata_flag) != 0) {
        throw service_wire_error_t ("record is not an Instance Spot activation command");
    }
    std::size_t offset = prefix_size;
    instance_spot_activation_header_t record;
    record.target = read_instance_route (bytes, offset);
    const bool ready = record.target.authority_owner_generation != 0;
    record.source_node_generation = read_u64 (bytes, offset);
    record.source_node_routing_id = read_bytes8 (bytes, offset, "source node RID");
    if (offset >= bytes.size ()) {
        throw service_wire_error_t ("Instance Spot activation source SpotId is truncated");
    }
    if (bytes[offset] == 0) {
        ++offset;
    } else {
        record.source_spot_id = read_text8 (bytes, offset, "source SpotId");
    }
    if (offset >= bytes.size ()) {
        throw service_wire_error_t ("Instance Spot activation operation kind is truncated");
    }
    const auto operation_kind = bytes[offset++];
    if (operation_kind != 1 && operation_kind != 2) {
        throw service_wire_error_t ("Instance Spot activation operation kind is invalid");
    }
    record.request = operation_kind == 2;
    record.operation.high = read_u64 (bytes, offset);
    record.operation.low = read_u64 (bytes, offset);
    if (record.request) {
        record.reply_route_id = read_u64 (bytes, offset);
    }
    record.has_metadata = (header.flags & metadata_flag) != 0;
    if (offset != bytes.size ()
        || (!ready
            && (record.target.deadline_unix_ms == 0
                || record.target.deadline_unix_ms
                     > static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ())))
        || record.source_node_generation == 0 || !valid_instance_spot_operation (record)) {
        throw service_wire_error_t ("Instance Spot activation contains invalid or trailing fields");
    }
    return record;
}

std::vector<std::uint8_t>
encode_instance_spot_follow_header (const instance_spot_activation_header_t &source,
                                    const spot_route_fence_t &target,
                                    std::uint8_t hop)
{
    namespace wire = generated::detail;
    wire::instanceSpotFollow_55_t follow{
      .flags = source.has_metadata ? static_cast<std::uint8_t> (flag::metadata) : std::uint8_t{0},
      .sourceNodeGeneration = {source.source_node_generation},
      .sourceNodeRid = {source.source_node_routing_id},
      .sourceSpotId = {source.source_spot_id},
      .messageFollowHopCount = {hop},
      .targetSpot = {{{target.spot_id}, {target.object_generation}},
                     {target.target_node_routing_id},
                     {target.target_node_generation},
                     {target.authority_owner_generation},
                     {target.owner_lease_generation}}};
    wire::writer_t writer;
    if (wire::encode_head_instanceSpotFollow_55 (writer, follow) != wire::error_code::ok)
        throw service_wire_error_t ("invalid Instance Spot Follow header");
    return std::move (writer.data);
}

instance_spot_activation_header_t
decode_instance_spot_follow_header (std::span<const std::uint8_t> bytes)
{
    namespace wire = generated::detail;
    wire::reader_t reader (bytes);
    wire::instanceSpotFollow_55_t follow;
    if (wire::decode_head_instanceSpotFollow_55 (reader, follow) != wire::error_code::ok)
        throw service_wire_error_t ("invalid Instance Spot Follow header");
    const auto &target = follow.targetSpot;
    return {.target = {.target_node_routing_id = target.targetNodeRid.value,
                       .target_node_generation = target.targetNodeGeneration.value,
                       .spot_id = target.spot.spotId.value,
                       .object_generation = target.spot.objectGeneration.value,
                       .authority_owner_generation = target.expectedAuthorityOwnerGeneration.value,
                       .owner_lease_generation = target.expectedOwnerLeaseGeneration.value},
            .source_node_generation = follow.sourceNodeGeneration.value,
            .source_node_routing_id = std::move (follow.sourceNodeRid.value),
            .source_spot_id = std::move (follow.sourceSpotId.value),
            .has_metadata = (follow.flags & static_cast<std::uint8_t> (flag::metadata)) != 0,
            .message_follow_hop_count = follow.messageFollowHopCount.value};
}

namespace
{
template <class Payload> std::uint64_t application_body_size (const Payload &payload)
{
    const auto *parts = payload.parts ();
    std::uint64_t payload_size = 0;
    if (parts) {
        if (parts->size () > std::numeric_limits<std::uint32_t>::max ())
            throw std::length_error ("framework multipart part count is too large");
        payload_size = 4;
        for (const auto &part : *parts) {
            if (part.size () > std::numeric_limits<std::uint32_t>::max ())
                throw std::length_error ("framework multipart part is too large");
            payload_size += 4 + part.size ();
            if (payload_size > std::numeric_limits<std::uint32_t>::max ())
                throw service_wire_error_t ("application payload exceeds u32");
        }
    } else {
        payload_size = payload.payload_view ().size ();
    }
    return payload_size;
}

template <class Buffer, class Payload>
void append_application_body (Buffer &result, const Payload &payload)
{
    const auto *parts = payload.parts ();
    if (parts) {
        append_u32 (result, static_cast<std::uint32_t> (parts->size ()));
        for (const auto &part : *parts) {
            append_u32 (result, static_cast<std::uint32_t> (part.size ()));
            if constexpr (requires { part.append_to (result); }) {
                part.append_to (result);
            } else {
                const auto bytes = part.bytes ();
                if (!bytes.empty ()) {
                    const auto *begin = reinterpret_cast<const std::uint8_t *> (bytes.data ());
                    result.insert (result.end (), begin, begin + bytes.size ());
                }
            }
        }
    } else {
        const auto &bytes = payload.payload_view ();
        result.insert (result.end (), bytes.begin (), bytes.end ());
    }
}

[[noreturn]] void throw_recovery_validation_error (const service_wire::ValidationError &error)
{
    throw service_wire_error_t (std::string (error.rule) + " " + std::string (error.field.view ()));
}
} // namespace

std::vector<std::uint8_t>
encode_instance_activation_recovery (const instance_activation_recovery_t &record)
{
    namespace wire = service_wire;
    const auto &activation = record.activation;
    const auto &target = activation.target;
    wire::pb::InstanceActivationRecoveryV2 recovery;
    recovery.set_target_spot_id (target.spot_id);
    recovery.set_stable_type (target.stable_type);
    recovery.set_target_mesh_name (target.mesh_name);
    recovery.set_target_node_rid (target.target_node_routing_id.data (),
                                  target.target_node_routing_id.size ());
    recovery.set_target_node_generation (target.target_node_generation);
    recovery.set_target_descriptor_version (target.descriptor_version);
    recovery.set_source_node_rid (activation.source_node_routing_id.data (),
                                  activation.source_node_routing_id.size ());
    recovery.set_source_node_generation (activation.source_node_generation);
    if (activation.source_spot_id)
        recovery.set_source_spot_id (*activation.source_spot_id);
    recovery.set_operation_kind (activation.request ? wire::pb::INSTANCE_OPERATION_KIND_REQUEST
                                                    : wire::pb::INSTANCE_OPERATION_KIND_SEND);
    recovery.mutable_operation ()->set_high (activation.operation.high);
    recovery.mutable_operation ()->set_low (activation.operation.low);
    if (activation.request)
        recovery.mutable_reply_route ()->set_reply_route_id (activation.reply_route_id);
    recovery.set_deadline_unix_ms (target.deadline_unix_ms);

    instance_spot_wire::write_metadata (record.metadata, recovery);

    constexpr auto format = wire::DURABLE::InstanceActivationRecoveryV2;
    constexpr auto max_body = format.maxEnvelopeBytes - wire::DURABLE_OVERHEAD;
    const auto payload_size = application_body_size (record.application_payload);
    if (payload_size > max_body)
        throw service_wire_error_t ("Instance activation payload exceeds durable envelope bound");
    auto &descriptor = *recovery.mutable_payload_descriptor ();
    descriptor.set_packet_name (record.application_payload.packet_name ());
    descriptor.set_content_type (record.application_payload.content_type ());
    auto &payload = *recovery.mutable_payload ();
    payload.reserve (payload_size);
    append_application_body (payload, record.application_payload);

    if (const auto error = wire::validate (recovery))
        throw_recovery_validation_error (*error);
    const auto body_size = recovery.ByteSizeLong ();
    std::vector<std::uint8_t> bytes (body_size + wire::DURABLE_OVERHEAD);
    // Write directly into the envelope's body region.
    auto output = std::as_writable_bytes (std::span (bytes));
    auto body = output.subspan (wire::DURABLE_OVERHEAD - sizeof (std::uint32_t), body_size);
    if (!recovery.SerializeToArray (body.data (), static_cast<int> (body.size ())))
        throw service_wire_error_t ("Instance activation protobuf serialization failed");
    if (const auto sealed = wire::seal_durable (format, body, output);
        std::holds_alternative<wire::ValidationError> (sealed))
        throw_recovery_validation_error (std::get<wire::ValidationError> (sealed));
    return bytes;
}

instance_activation_recovery_t decode_instance_activation_recovery (
  std::span<const std::uint8_t> bytes)
{
    namespace wire = service_wire;
    const auto opened =
      wire::open_durable (wire::DURABLE::InstanceActivationRecoveryV2, std::as_bytes (bytes));
    if (const auto *error = std::get_if<wire::ValidationError> (&opened))
        throw_recovery_validation_error (*error);
    const auto body = std::get<wire::ByteView> (opened);
    wire::pb::InstanceActivationRecoveryV2 recovery;
    if (!recovery.ParseFromArray (body.data (), static_cast<int> (body.size ())))
        throw service_wire_error_t ("Instance activation protobuf parsing failed");
    if (const auto error = wire::validate (recovery))
        throw_recovery_validation_error (*error);

    const auto copy_bytes = [] (const std::string &value) -> std::vector<std::uint8_t> {
        return {value.begin (), value.end ()};
    };
    instance_activation_recovery_t result;
    auto &activation = result.activation;
    auto &target = activation.target;
    target.target_node_routing_id = copy_bytes (recovery.target_node_rid ());
    target.target_node_generation = recovery.target_node_generation ();
    target.spot_id = recovery.target_spot_id ();
    target.mesh_name = recovery.target_mesh_name ();
    target.stable_type = recovery.stable_type ();
    target.descriptor_version = recovery.target_descriptor_version ();
    target.deadline_unix_ms = recovery.deadline_unix_ms ();
    activation.source_node_generation = recovery.source_node_generation ();
    activation.source_node_routing_id = copy_bytes (recovery.source_node_rid ());
    if (recovery.has_source_spot_id ())
        activation.source_spot_id = recovery.source_spot_id ();
    activation.request = recovery.operation_kind () == wire::pb::INSTANCE_OPERATION_KIND_REQUEST;
    activation.operation = {recovery.operation ().high (), recovery.operation ().low ()};
    activation.reply_route_id = recovery.reply_route ().reply_route_id ();
    result.metadata = instance_spot_wire::read_metadata (recovery.metadata ());
    activation.has_metadata = result.metadata.has_value ();
    if (recovery.has_payload ())
        result.application_payload = application_payload_t{
          recovery.payload_descriptor ().packet_name (),
          recovery.payload_descriptor ().content_type (), copy_bytes (recovery.payload ())};
    return result;
}

service_wire_header_t decode_header (std::span<const std::uint8_t> bytes)
{
    if (bytes.size () < prefix_size) {
        throw service_wire_error_t ("truncated service wire prefix");
    }
    if (bytes[0] != magic[0] || bytes[1] != magic[1]) {
        throw service_wire_error_t ("invalid service wire magic");
    }
    if (bytes[2] != wire_major) {
        throw service_wire_error_t ("unsupported service wire major");
    }
    return service_wire_header_t{static_cast<command> (bytes[3]), bytes[4]};
}

std::string decode_channel_send_header (std::span<const std::uint8_t> bytes)
{
    const auto header = decode_header (bytes);
    if (header.kind != command::channelSend || header.flags != 0) {
        throw service_wire_error_t ("frame is not a channelSend header");
    }
    std::size_t offset = prefix_size;
    auto channel_name = read_text8 (bytes, offset, "channel name");
    if (offset != bytes.size ()) {
        throw service_wire_error_t ("channelSend header has trailing bytes");
    }
    return channel_name;
}

namespace
{
bool framework_multipart_profile (std::string_view packet, std::string_view content) noexcept
{
    return packet == framework_multipart_packet_name && content == framework_multipart_content_type;
}

application_payload_t::multipart_t
retain_application_messages (std::span<const zlink::message_t> parts)
{
    application_payload_t::multipart_t retained;
    retained.reserve (parts.size ());
    for (const auto &part : parts)
        retained.push_back (part.copy ());
    return retained;
}
} // namespace

namespace
{
const std::string &multipart_packet_name_text ()
{
    static const std::string value (framework_multipart_packet_name);
    return value;
}
const std::string &multipart_content_type_text ()
{
    static const std::string value (framework_multipart_content_type);
    return value;
}
} // namespace

const std::string &application_payload_t::packet_name () const noexcept
{
    return parts () || envelope_encoder () ? multipart_packet_name_text ()
                                           : std::get<byte_payload_t> (_body).packet_name;
}

const std::string &application_payload_t::content_type () const noexcept
{
    return parts () || envelope_encoder () ? multipart_content_type_text ()
                                           : std::get<byte_payload_t> (_body).content_type;
}

application_payload_t::application_payload_t (const application_payload_t &other) :
    flow_id (other.flow_id), flow_origin (other.flow_origin)
{
    if (const auto *encode = other.envelope_encoder ()) {
        _body = *encode;
    } else if (const auto *parts = other.parts ()) {
        _body = retain_application_messages (*parts);
    } else {
        const auto &body = std::get<byte_payload_t> (other._body);
        if (const auto *frame = other.service_frame ())
            _body = byte_payload_t{body.packet_name, body.content_type, frame->copy ()};
        else
            _body = byte_payload_t{body.packet_name, body.content_type,
                                   std::get<std::vector<std::uint8_t>> (body.bytes)};
    }
}

application_payload_t &application_payload_t::operator= (const application_payload_t &other)
{
    if (this != &other)
        *this = application_payload_t (other);
    return *this;
}

application_payload_t
application_payload_t::from_envelope_encoder (application_envelope_encoder_t encode)
{
    application_payload_t result;
    result._body = std::move (encode);
    return result;
}

void application_payload_t::materialize_envelope () const
{
    if (const auto *encode = envelope_encoder ()) {
        auto frame = (*encode) (flow_id, flow_origin);
        auto decoded = decode_application_payload (message_bytes (frame));
        _body = std::move (decoded._body);
    }
}

application_payload_t application_payload_t::from_service_frame (
  std::string packet, std::string content, zlink::message_t frame)
{
    application_payload_t result;
    result._body = byte_payload_t{std::move (packet), std::move (content), std::move (frame)};
    return result;
}

const zlink::message_t *application_payload_t::service_frame () const noexcept
{
    const auto *body = std::get_if<byte_payload_t> (&_body);
    return body ? std::get_if<zlink::message_t> (&body->bytes) : nullptr;
}

std::span<const std::uint8_t> application_payload_t::payload_view () const
{
    materialize_envelope ();
    if (const auto *frame = service_frame ())
        return message_bytes (*frame);
    return std::get<std::vector<std::uint8_t>> (std::get<byte_payload_t> (_body).bytes);
}

const std::vector<std::uint8_t> &application_payload_t::payload_bytes () const
{
    materialize_envelope ();
    auto &bytes = std::get<byte_payload_t> (_body).bytes;
    if (const auto *frame = service_frame ())
        bytes = frame->to_bytes ();
    return std::get<std::vector<std::uint8_t>> (bytes);
}

std::vector<std::uint8_t> &application_payload_t::payload_bytes ()
{
    (void) std::as_const (*this).payload_bytes ();
    return std::get<std::vector<std::uint8_t>> (std::get<byte_payload_t> (_body).bytes);
}

application_payload_t application_payload_t::from_parts (const multipart_t &parts)
{
    if (parts.empty ())
        throw std::invalid_argument ("framework multipart requires at least one part");
    auto retained = retain_application_messages (parts);
    application_payload_t result;
    result._body = std::move (retained);
    return result;
}

application_payload_t application_payload_t::from_parts (multipart_t &&parts)
{
    if (parts.empty ())
        throw std::invalid_argument ("framework multipart requires at least one part");
    application_payload_t result;
    result._body = std::move (parts);
    return result;
}

namespace
{
template <typename Prepare, typename Consume>
void read_application_parts_bytes (std::span<const std::uint8_t> encoded,
                                   Prepare prepare,
                                   Consume consume)
{
    if (encoded.size () < 4)
        throw service_wire_error_t ("framework multipart payload is truncated");
    std::size_t offset = 0;
    const auto count = read_u32 (encoded, offset);
    if (count == 0 || count > (encoded.size () - offset) / sizeof (std::uint32_t))
        throw service_wire_error_t ("framework multipart part count is invalid");
    prepare (count);
    for (std::uint32_t index = 0; index < count; ++index) {
        if (encoded.size () - offset < 4)
            throw service_wire_error_t ("framework multipart payload is truncated");
        const auto size = read_u32 (encoded, offset);
        if (size > encoded.size () - offset)
            throw service_wire_error_t ("framework multipart part is truncated");
        consume (encoded.subspan (offset, size));
        offset += size;
    }
    if (offset != encoded.size ())
        throw service_wire_error_t ("framework multipart payload has trailing bytes");
}

template <typename CreatePart,
          typename Allocator =
            std::allocator<std::invoke_result_t<CreatePart, std::span<const std::uint8_t>>>>
auto decode_application_parts_bytes (std::span<const std::uint8_t> encoded,
                                     CreatePart create_part,
                                     Allocator allocator = {})
{
    std::vector<std::invoke_result_t<CreatePart, std::span<const std::uint8_t>>, Allocator> parts (
      allocator);
    read_application_parts_bytes (
      encoded, [&] (auto count) { parts.reserve (count); },
      [&] (auto bytes) { parts.push_back (create_part (bytes)); });
    return parts;
}
} // namespace

namespace
{
application_payload_t::multipart_t retained_application_parts (const application_payload_t &payload,
                                                               bool header_only)
{
    if (!framework_multipart_profile (payload.packet_name (), payload.content_type ()))
        throw service_wire_error_t ("framework application payload profile is unsupported");
    if (const auto *parts = payload.parts ()) {
        const auto count = header_only ? std::min (parts->size (), std::size_t{1}) : parts->size ();
        return retain_application_messages (
          std::span<const zlink::message_t> (*parts).first (count));
    }
    if (const auto *frame = payload.service_frame (); frame && !header_only)
        return decode_service_multipart (frame->copy ());
    std::size_t index = 0;
    return decode_application_parts_bytes (payload.payload_view (), [&] (auto bytes) {
        // Validate the whole frame stream, retaining only the requested header bytes.
        return !header_only || index++ == 0 ? zlink::message_t::from (bytes) : zlink::message_t{};
    });
}
} // namespace

application_payload_t::multipart_t decode_application_parts (const application_payload_t &payload)
{
    return retained_application_parts (payload, false);
}

std::size_t decode_application_part_views (const application_payload_t &payload,
                                           std::span<std::span<const std::byte>> descriptors)
{
    if (!framework_multipart_profile (payload.packet_name (), payload.content_type ()))
        throw service_wire_error_t ("framework application payload profile is unsupported");
    std::size_t written = 0;
    const auto append = [&] (std::span<const std::byte> bytes) {
        if (written < descriptors.size ())
            descriptors[written++] = bytes;
    };
    if (const auto *parts = payload.parts ()) {
        for (const auto &part : *parts)
            append (part.bytes ());
    } else {
        read_application_parts_bytes (
          payload.payload_view (), [] (auto) {},
          [&] (auto bytes) { append (std::as_bytes (bytes)); });
    }
    return written;
}

zlink::message_t decode_application_header (const application_payload_t &payload)
{
    auto parts = retained_application_parts (payload, true);
    if (parts.empty ())
        throw service_wire_error_t ("framework application payload has no header");
    return std::move (parts.front ());
}

bool same_application_body (const application_payload_t &left, const application_payload_t &right)
{
    if (left.packet_name () != right.packet_name () || left.content_type () != right.content_type ())
        return false;
    const auto *left_parts = left.parts ();
    const auto *right_parts = right.parts ();
    if (!left_parts && !right_parts)
        return std::ranges::equal (left.payload_view (), right.payload_view ());
    if (left_parts && right_parts) {
        if (left_parts == right_parts)
            return true;
        if (left_parts->size () != right_parts->size ())
            return false;
        for (std::size_t index = 0; index < left_parts->size (); ++index) {
            const auto left_bytes = (*left_parts)[index].bytes ();
            const auto right_bytes = (*right_parts)[index].bytes ();
            if (left_bytes.size () != right_bytes.size ()
                || !std::equal (left_bytes.begin (), left_bytes.end (), right_bytes.begin ()))
                return false;
        }
        return true;
    }
    const auto &parts = left_parts ? *left_parts : *right_parts;
    const auto &bytes = left_parts ? right.payload_view () : left.payload_view ();
    std::size_t offset = 0;
    if (bytes.size () < 4 || read_u32 (bytes, offset) != parts.size ())
        return false;
    for (const auto &part : parts) {
        if (bytes.size () - offset < 4 || read_u32 (bytes, offset) != part.size ()
            || bytes.size () - offset < part.size ())
            return false;
        const auto stored =
          std::as_bytes (std::span<const std::uint8_t> (bytes).subspan (offset, part.size ()));
        const auto source = part.bytes ();
        if (!std::equal (source.begin (), source.end (), stored.begin ()))
            return false;
        offset += part.size ();
    }
    return offset == bytes.size ();
}

bool operator== (const application_payload_t &left, const application_payload_t &right)
{
    return left.flow_id == right.flow_id && left.flow_origin == right.flow_origin
           && same_application_body (left, right);
}

template <typename Buffer, typename Payload>
Buffer encode_application_payload_into (const Payload &payload)
{
    if (payload.flow_id.has_value () != payload.flow_origin.has_value ()) {
        throw service_wire_error_t (
          "application payload flow id and origin must be present together");
    }
    if (payload.flow_id && !flow_id_t::is_valid (*payload.flow_id)) {
        throw service_wire_error_t ("application payload flow id is invalid");
    }
    const auto payload_size = application_body_size (payload);
    const auto body_size = std::uint64_t{6} + payload.packet_name ().size ()
                           + payload.content_type ().size () + payload_size
                           + (payload.flow_id ? 2 + payload.flow_id->size () : 0);
    if (body_size > std::numeric_limits<std::uint32_t>::max ()) {
        throw service_wire_error_t ("application payload envelope exceeds u32");
    }
    auto result = allocate_wire_buffer<Buffer> (5 + body_size);
    result.push_back (payload.flow_id ? application_payload_flow_version
                                      : application_payload_version);
    append_u32 (result, static_cast<std::uint32_t> (body_size));
    append_text8 (result, payload.packet_name (), "packet name");
    append_text8 (result, payload.content_type (), "content type");
    append_u32 (result, static_cast<std::uint32_t> (payload_size));
    append_application_body (result, payload);
    if (payload.flow_id) {
        append_text8 (result, *payload.flow_id, "flow id");
        result.push_back (static_cast<std::uint8_t> (*payload.flow_origin));
    }
    return result;
}

std::vector<std::uint8_t> encode_raw_application_payload (const application_payload_t &payload)
{
    auto result = allocate_wire_buffer<std::vector<std::uint8_t>> (application_body_size (payload));
    append_application_body (result, payload);
    return result;
}

zlink::message_t encode_service_payload_frame (const application_payload_t &application)
{
    if (const auto *encode = application.envelope_encoder ())
        return encode->encode_service_payload ();
    if (const auto *frame = application.service_frame ())
        return frame->copy ();
    auto result = native_wire_writer_t (application_body_size (application));
    append_application_body (result, application);
    return std::move (result).take ();
}

std::vector<std::uint8_t> encode_application_payload (const application_payload_t &payload)
{
    if (const auto *encode = payload.envelope_encoder ())
        return (*encode) (payload.flow_id, payload.flow_origin).to_bytes ();
    return encode_application_payload_into<std::vector<std::uint8_t>> (payload);
}

zlink::message_t encode_application_payload_message (const application_payload_t &payload)
{
    if (const auto *encode = payload.envelope_encoder ())
        return (*encode) (payload.flow_id, payload.flow_origin);
    return encode_application_payload_into<native_wire_writer_t> (payload).take ();
}

namespace
{
struct envelope_part_t
{
    std::size_t length;
    const std::function<void (std::span<std::byte>)> *write;
    std::span<const std::byte> body;
    std::size_t size () const noexcept { return length; }
    void append_to (native_wire_writer_t &output) const
    {
        if (write)
            output.generate (length, *write);
        else if (!body.empty ()) {
            const auto *begin = reinterpret_cast<const std::uint8_t *> (body.data ());
            output.insert (output.end (), begin, begin + body.size ());
        }
    }
};
struct envelope_parts_t
{
    std::array<envelope_part_t, 2> messages;
    std::optional<std::string> flow_id;
    std::optional<flow_origin_t> flow_origin;
    const auto *parts () const noexcept { return &messages; }
    const std::string &packet_name () const noexcept { return multipart_packet_name_text (); }
    const std::string &content_type () const noexcept { return multipart_content_type_text (); }
    std::span<const std::uint8_t> payload_view () const noexcept { return {}; }
};
} // namespace

zlink::message_t
encode_application_envelope_message (std::size_t header_size,
                                     const std::function<void (std::span<std::byte>)> &write_header,
                                     std::span<const std::byte> body,
                                     const std::optional<std::string> &flow_id,
                                     std::optional<flow_origin_t> flow_origin,
                                     bool wrapped)
{
    envelope_parts_t payload{{envelope_part_t{header_size, &write_header, {}},
                              envelope_part_t{body.size (), nullptr, body}},
                             flow_id,
                             flow_origin};
    if (!wrapped) {
        auto frame = native_wire_writer_t (application_body_size (payload));
        append_application_body (frame, payload);
        return std::move (frame).take ();
    }
    return encode_application_payload_into<native_wire_writer_t> (payload).take ();
}

namespace
{
template <typename RetainBody>
auto decode_application_payload_bytes (std::span<const std::uint8_t> bytes,
                                       bool capture_flow,
                                       RetainBody retain_body)
{
    if (bytes.size () < 5
        || (bytes[0] != application_payload_version
            && bytes[0] != application_payload_flow_version)) {
        throw service_wire_error_t ("invalid application payload version");
    }
    const auto has_flow = bytes[0] == application_payload_flow_version;
    std::size_t offset = 1;
    const auto body_length = read_u32 (bytes, offset);
    if (body_length != bytes.size () - offset) {
        throw service_wire_error_t ("application payload body length does not match frame");
    }
    const auto packet_name = read_text8_view (bytes, offset, "packet name");
    const auto content_type = read_text8_view (bytes, offset, "content type");
    std::optional<std::string_view> flow_id;
    std::optional<flow_origin_t> flow_origin;
    const auto payload_length = read_u32 (bytes, offset);
    if (payload_length > bytes.size () - offset) {
        throw service_wire_error_t ("application payload length does not match frame");
    }
    const auto body = bytes.subspan (offset, payload_length);
    offset += payload_length;
    if (has_flow) {
        if (capture_flow) {
            flow_id = read_text8_view (bytes, offset, "flow id");
            if (!flow_id_t::is_valid (*flow_id) || offset >= bytes.size ()
                || !valid_flow_origin (bytes[offset])) {
                throw service_wire_error_t ("application payload flow context is invalid");
            }
            flow_origin = static_cast<flow_origin_t> (bytes[offset++]);
        } else {
            /* flow-correlation §4: the pair is observation-only — skip it
             * structurally without semantic validation or materialization. */
            if (offset >= bytes.size ())
                throw service_wire_error_t ("truncated flow id");
            const std::size_t flow_length = bytes[offset++];
            if (flow_length == 0 || bytes.size () - offset < flow_length + 1)
                throw service_wire_error_t ("invalid flow id");
            offset += flow_length + 1;
        }
    }
    if (offset != bytes.size ()) {
        throw service_wire_error_t ("application payload has trailing fields");
    }
    return retain_body (packet_name, content_type, body, flow_id, flow_origin);
}
} // namespace

application_payload_t decode_application_payload (std::span<const std::uint8_t> bytes,
                                                  bool capture_flow)
{
    return decode_application_payload_bytes (
      bytes, capture_flow,
      [] (auto packet_name, auto content_type, auto body, auto flow_id, auto flow_origin) {
          application_payload_t result{std::string (packet_name), std::string (content_type),
                                       std::vector<std::uint8_t> (body.begin (), body.end ())};
          if (flow_id)
              result.flow_id.emplace (*flow_id);
          result.flow_origin = flow_origin;
          return result;
      });
}

namespace
{
template <typename CreatePart,
          typename Allocator =
            std::allocator<std::invoke_result_t<CreatePart, std::span<const std::uint8_t>>>>
auto decode_application_parts_with (std::span<const std::uint8_t> bytes,
                                    bool capture_flow,
                                    CreatePart create_part,
                                    Allocator allocator = {})
{
    return decode_application_payload_bytes (
      bytes, capture_flow,
      [create_part, allocator] (auto packet_name, auto content_type, auto body, auto, auto) {
          if (!framework_multipart_profile (packet_name, content_type))
              throw service_wire_error_t ("framework application payload profile is unsupported");
          return decode_application_parts_bytes (body, create_part, allocator);
      });
}
} // namespace

std::vector<std::span<const std::byte>>
decode_application_part_views (std::span<const std::uint8_t> bytes, bool capture_flow)
{
    return decode_application_parts_with (bytes, capture_flow,
                                          [] (auto part) { return std::as_bytes (part); });
}

std::pmr::vector<std::span<const std::byte>> decode_application_part_views (
  std::span<const std::uint8_t> bytes, bool capture_flow, std::pmr::memory_resource *storage)
{
    return decode_application_parts_with (
      bytes, capture_flow, [] (auto part) { return std::as_bytes (part); },
      std::pmr::polymorphic_allocator<std::span<const std::byte>> (storage));
}

std::pmr::vector<std::span<const std::byte>> decode_service_multipart_views (
  std::span<const std::uint8_t> bytes, std::pmr::memory_resource *resource)
{
    return decode_application_parts_bytes (
      bytes, [] (auto part) { return std::as_bytes (part); },
      std::pmr::polymorphic_allocator<std::span<const std::byte>>{resource});
}

namespace
{
// One received message backs every part decoded from it. Each part holds one
// reference; the message is released with the last part.
struct retained_application_message_t
{
    explicit retained_application_message_t (zlink::message_t &&value) : bytes (std::move (value))
    {
    }

    void release () noexcept
    {
        if (references.fetch_sub (1, std::memory_order_acq_rel) == 1)
            delete this;
    }

    zlink::message_t bytes;
    std::atomic<std::size_t> references{1};
};
}

namespace
{
template <typename Decode>
application_payload_t::multipart_t retain_application_parts (zlink::message_t &&bytes,
                                                             Decode decode)
{
    auto *owner = new retained_application_message_t (std::move (bytes));
    application_payload_t::multipart_t parts;
    try {
        parts = decode (
          message_bytes (owner->bytes), [owner] (auto part) {
              owner->references.fetch_add (1, std::memory_order_relaxed);
              auto message = zlink::advanced::external_message_t::from (
                std::span<std::uint8_t> (const_cast<std::uint8_t *> (part.data ()), part.size ()),
                [] (void *, void *hint) {
                    static_cast<retained_application_message_t *> (hint)->release ();
                },
                owner);
              if (!message.valid ()) {
                  owner->release ();
                  throw std::bad_alloc ();
              }
              return message;
          });
    }
    catch (...) {
        parts.clear ();
        owner->release ();
        throw;
    }
    owner->release ();
    return parts;
}

} // namespace

application_payload_t::multipart_t decode_application_parts (zlink::message_t &&bytes,
                                                             bool capture_flow)
{
    return retain_application_parts (std::move (bytes), [capture_flow] (auto data, auto retain) {
        return decode_application_parts_with (data, capture_flow, retain);
    });
}

application_payload_t::multipart_t decode_service_multipart (zlink::message_t &&bytes)
{
    return retain_application_parts (std::move (bytes), [] (auto data, auto retain) {
        return decode_application_parts_bytes (data, retain);
    });
}

std::size_t service_multipart_hwm_bytes (std::span<const std::uint8_t> bytes)
{
    std::size_t application_bytes = 0;
    read_application_parts_bytes (
      bytes, [] (auto) {}, [&] (auto part) { application_bytes = part.size (); });
    return application_bytes;
}

std::size_t application_payload_hwm_bytes (const application_payload_t &payload)
{
    if (!framework_multipart_profile (payload.packet_name (), payload.content_type ()))
        return payload.payload_view ().size ();
    if (const auto *parts = payload.parts ())
        return parts->back ().size ();
    return service_multipart_hwm_bytes (payload.payload_view ());
}

std::size_t application_payload_hwm_bytes (std::span<const std::uint8_t> bytes)
{
    if (bytes.size () < 5
        || (bytes[0] != application_payload_version
            && bytes[0] != application_payload_flow_version)) {
        throw service_wire_error_t ("invalid application payload version");
    }
    const auto has_flow = bytes[0] == application_payload_flow_version;
    std::size_t offset = 1;
    const auto body_length = read_u32 (bytes, offset);
    if (body_length != bytes.size () - offset) {
        throw service_wire_error_t ("application payload body length does not match frame");
    }
    const auto body = bytes.subspan (offset, body_length);
    std::size_t body_offset = 0;
    const auto packet_name = read_text8_view (body, body_offset, "packet name");
    const auto content_type = read_text8_view (body, body_offset, "content type");
    const auto payload_length = read_u32 (body, body_offset);
    if (payload_length > body.size () - body_offset) {
        throw service_wire_error_t ("application payload length does not match frame");
    }
    const auto application = body.subspan (body_offset, payload_length);
    body_offset += payload_length;
    if (has_flow) {
        /* HWM accounting is mode-independent: skip the observation-only flow
         * fields structurally, never validating their semantics here. */
        if (body_offset >= body.size ())
            throw service_wire_error_t ("truncated flow id");
        const std::size_t flow_length = body[body_offset++];
        if (flow_length == 0 || body.size () - body_offset < flow_length + 1)
            throw service_wire_error_t ("invalid flow id");
        body_offset += flow_length + 1;
    }
    if (body_offset != body.size ()) {
        throw service_wire_error_t ("application payload has trailing fields");
    }
    if (packet_name != framework_multipart_packet_name
        || content_type != framework_multipart_content_type) {
        return payload_length;
    }

    return service_multipart_hwm_bytes (application);
}

bool parse_service_record_head (std::span<const std::uint8_t> head,
                                service::v1::ServiceRecord &record)
{
    return head.size () <= std::numeric_limits<int>::max ()
           && record.ParseFromArray (head.data (), static_cast<int> (head.size ()))
           && record.command_case () != service::v1::ServiceRecord::COMMAND_NOT_SET;
}

void validate_service_record (const service::v1::ServiceRecord &record, std::size_t frame_count,
                              std::optional<std::size_t> payload_bytes)
{
    service_wire::ValidatorContext context;
    context.frameCount = frame_count;
    context.payloadBytes = payload_bytes;
    if (const auto error = service_wire::validate (record, context))
        throw service_wire_validation_error_t (error->rule, error->field.view ());
}

namespace
{
namespace pb = service::v1;

} // namespace

void read_route_mesh_ingress (std::span<const std::uint8_t> head,
                              std::size_t frames,
                              std::optional<std::size_t> payload_bytes,
                              bool has_reply_token,
                              route_mesh_ingress_t &ingress)
{
    auto &record = ingress.record;
    ingress.reply.reset ();
    if (!parse_service_record_head (head, record))
        throw service_wire_error_t ("expected RouteMesh ServiceRecord");
    switch (record.command_case ()) {
        case pb::ServiceRecord::kNodeRequest:
            ingress.reply.emplace (command::nodeRequest, record.node_request ().correlation ());
            break;
        case pb::ServiceRecord::kChannelRequest:
            ingress.reply.emplace (command::channelRequest, record.channel_request ().correlation ());
            break;
        case pb::ServiceRecord::kSpotRequest:
            ingress.reply.emplace (command::spotRequest, record.spot_request ().correlation ());
            break;
        case pb::ServiceRecord::kActorRequest:
            ingress.reply.emplace (command::actorRequest, record.actor_request ().correlation ());
            break;
        case pb::ServiceRecord::kActorJoin:
            ingress.reply.emplace (command::actorJoin, record.actor_join ().correlation ());
            break;
        case pb::ServiceRecord::kBoundSessionBind:
            ingress.reply.emplace (command::boundSessionBind, record.bound_session_bind ().correlation ());
            break;
        case pb::ServiceRecord::kBoundSessionClose:
            ingress.reply.emplace (command::boundSessionClose, record.bound_session_close ().correlation ());
            break;
        case pb::ServiceRecord::kUserSpotCreate:
            ingress.reply.emplace (command::userSpotCreate, record.user_spot_create ().correlation ());
            break;
        case pb::ServiceRecord::kUserSpotClose:
            ingress.reply.emplace (command::userSpotClose, record.user_spot_close ().correlation ());
            break;
        case pb::ServiceRecord::kActorCreate:
            ingress.reply.emplace (command::actorCreate, record.actor_create ().correlation ());
            break;
        case pb::ServiceRecord::kInstanceSpot:
            if (record.instance_spot ().operation_kind () == pb::INSTANCE_OPERATION_KIND_REQUEST)
                ingress.reply.emplace (command::instanceSpot,
                                       record.instance_spot ().reply_route ().reply_route_id ());
            break;
        default:
            break;
    }
    validate_service_record (record, frames, payload_bytes);
    if (has_reply_token != (ingress.reply.has_value () || record.has_relocation_prepare ()))
        throw service_wire_error_t ("RouteMesh command does not match the binding receive category");
}

namespace
{
constexpr std::array protobuf_runtime_states{
  pb::RUNTIME_STATE_PREPARING, pb::RUNTIME_STATE_SERVING, pb::RUNTIME_STATE_DRAINING,
  pb::RUNTIME_STATE_STOPPED, pb::RUNTIME_STATE_ERROR};

std::vector<std::uint8_t> serialize_service_record (const pb::ServiceRecord &record)
{
    validate_service_record (record, 1);
    std::vector<std::uint8_t> head (record.ByteSizeLong ());
    if (!record.SerializeToArray (head.data (), static_cast<int> (head.size ())))
        throw service_wire_error_t ("cannot serialize ServiceRecord");
    return head;
}

pb::ServiceRecord read_service_control (std::span<const std::uint8_t> head, command expected)
{
    pb::ServiceRecord record;
    if (!parse_service_record_head (head, record)
        || static_cast<int> (record.command_case ()) != static_cast<int> (expected))
        throw service_wire_error_t ("unexpected service control command");
    validate_service_record (record, 1);
    return record;
}

const pb::ClientServerAdmission &client_server_admission (const pb::ServiceAdmission &value)
{
    if (!value.has_case_2 ())
        throw service_wire_error_t ("expected ClientServer admission");
    return value.case_2 ().client_server ();
}
} // namespace

zlink::message_t encode_service_record_frame (const pb::ServiceRecord &record,
                                               std::optional<std::size_t> payload_bytes)
{
    validate_service_record (record, payload_bytes ? 2 : 1, payload_bytes);
    auto frame = zlink::message_t::allocate (record.ByteSizeLong ());
    if (!frame.valid ())
        throw std::bad_alloc ();
    if (!record.SerializeToArray (frame.data (), static_cast<int> (frame.size ())))
        throw service_wire_error_t ("cannot serialize RouteMesh ServiceRecord");
    return frame;
}

namespace
{
template <class WireFence, class Fence>
void write_route_mesh_fence (WireFence &wire, const Fence &fence)
{
    if constexpr (std::is_same_v<Fence, spot_route_fence_t>) {
        wire.set_spot_id (fence.spot_id);
        wire.set_spot_object_generation (fence.object_generation);
    } else {
        wire.set_actor_id (fence.actor_id);
        wire.set_actor_object_generation (fence.object_generation);
    }
    wire.set_target_node_rid (fence.target_node_routing_id.data (),
                              fence.target_node_routing_id.size ());
    wire.set_target_node_generation (fence.target_node_generation);
    wire.set_expected_authority_owner_generation (fence.authority_owner_generation);
    wire.set_expected_owner_lease_generation (fence.owner_lease_generation);
}

template <class Fence, class WireFence>
Fence read_route_mesh_fence (const WireFence &wire)
{
    Fence fence;
    if constexpr (std::is_same_v<Fence, spot_route_fence_t>) {
        fence.spot_id = wire.spot_id ();
        fence.object_generation = wire.spot_object_generation ();
    } else {
        fence.actor_id = wire.actor_id ();
        fence.object_generation = wire.actor_object_generation ();
    }
    fence.target_node_routing_id.assign (wire.target_node_rid ().begin (),
                                        wire.target_node_rid ().end ());
    fence.target_node_generation = wire.target_node_generation ();
    fence.authority_owner_generation = wire.expected_authority_owner_generation ();
    fence.owner_lease_generation = wire.expected_owner_lease_generation ();
    return fence;
}

void write_message_follow_route (pb::MessageFollowRoute &wire, const message_follow_route_t &route)
{
    if (const auto *actor = std::get_if<actor_route_fence_t> (&route))
        write_route_mesh_fence (*wire.mutable_case_1 ()->mutable_actor (), *actor);
    else
        write_route_mesh_fence (*wire.mutable_case_2 ()->mutable_spot (),
                                std::get<spot_route_fence_t> (route));
}

message_follow_route_t read_message_follow_route (const pb::MessageFollowRoute &wire)
{
    if (wire.has_case_1 ())
        return read_route_mesh_fence<actor_route_fence_t> (wire.case_1 ().actor ());
    return read_route_mesh_fence<spot_route_fence_t> (wire.case_2 ().spot ());
}

template <class Wire, class Route>
void write_application_route (Wire &wire, const Route &route,
                              const application_payload_t &application)
{
    wire.mutable_operation ()->set_high (route.operation.high);
    wire.mutable_operation ()->set_low (route.operation.low);
    wire.set_message_follow_hop_count (route.message_follow_hop_count);
    auto &descriptor = *wire.mutable_payload_descriptor ();
    descriptor.set_packet_name (application.packet_name ());
    descriptor.set_content_type (application.content_type ());
}
} // namespace

zlink::message_t encode_bound_session_service_send (
  const bound_session_send_t &send, const application_payload_t &application,
  std::size_t payload_bytes)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_bound_session_send ();
    write_route_mesh_fence (*wire.mutable_actor (), send.actor);
    wire.set_expected_binding_generation (send.expected_binding_generation);
    auto &descriptor = *wire.mutable_payload_descriptor ();
    descriptor.set_packet_name (application.packet_name ());
    descriptor.set_content_type (application.content_type ());
    return encode_service_record_frame (record, payload_bytes);
}

bound_session_send_t read_bound_session_send (const pb::BoundSessionSend &record)
{
    if (record.has_channel ())
        throw service_wire_error_t ("Bound Session send uses an unsupported channel");
    return {read_route_mesh_fence<actor_route_fence_t> (record.actor ()),
            record.expected_binding_generation ()};
}

namespace
{
void write_retired_session (pb::RetiredBoundSessionRouteFence &wire,
                            const retired_bound_session_route_fence_t &session)
{
    wire.set_session_owner_node_rid (session.session_owner_node_routing_id.data (),
                                     session.session_owner_node_routing_id.size ());
    wire.set_session_owner_node_generation (session.session_owner_node_generation);
    wire.set_session_owner_id (session.session_owner_id);
    wire.set_session_owner_lease_generation (session.session_owner_lease_generation);
    wire.set_session_rid (session.session_routing_id.data (), session.session_routing_id.size ());
    wire.set_retired_binding_generation (session.retired_binding_generation);
}

retired_bound_session_route_fence_t read_retired_session (
  const pb::RetiredBoundSessionRouteFence &wire)
{
    return {{wire.session_owner_node_rid ().begin (), wire.session_owner_node_rid ().end ()},
            wire.session_owner_node_generation (), wire.session_owner_id (),
            wire.session_owner_lease_generation (),
            {wire.session_rid ().begin (), wire.session_rid ().end ()},
            wire.retired_binding_generation ()};
}
} // namespace

std::vector<std::uint8_t> encode_bound_session_bind (const bound_session_bind_t &value)
{
    pb::ServiceRecord record;
    auto &bind = *record.mutable_bound_session_bind ();
    bind.set_correlation (value.correlation);
    write_route_mesh_fence (*bind.mutable_actor (), value.actor);
    bind.set_session_rid (value.session_routing_id.data (), value.session_routing_id.size ());
    auto &transition = *bind.mutable_binding ();
    if (value.binding.state == bound_session_binding_state_t::active)
        transition.mutable_case_1 ()->set_binding_generation (value.binding.generation);
    else if (value.binding.state == bound_session_binding_state_t::tombstone)
        transition.mutable_case_2 ()->set_retired_binding_generation (value.binding.generation);
    return serialize_service_record (record);
}

bound_session_bind_t read_bound_session_bind (const pb::BoundSessionBind &bind)
{
    return {bind.correlation (), read_route_mesh_fence<actor_route_fence_t> (bind.actor ()),
            {bind.session_rid ().begin (), bind.session_rid ().end ()},
            bind.binding ().has_case_1 ()
              ? bound_session_binding_transition_t{bound_session_binding_state_t::active,
                                                   bind.binding ().case_1 ().binding_generation ()}
              : bound_session_binding_transition_t{
                  bound_session_binding_state_t::tombstone,
                  bind.binding ().case_2 ().retired_binding_generation ()}};
}

bound_session_bind_t decode_bound_session_bind (std::span<const std::uint8_t> bytes)
{
    return read_bound_session_bind (
      read_service_control (bytes, command::boundSessionBind).bound_session_bind ());
}

std::vector<std::uint8_t> encode_bound_session_close (const bound_session_close_t &value)
{
    pb::ServiceRecord record;
    auto &close = *record.mutable_bound_session_close ();
    close.set_correlation (value.correlation);
    close.set_actor_id (value.actor_id);
    close.set_actor_object_generation (value.object_generation);
    write_retired_session (*close.mutable_session (), value.session);
    return serialize_service_record (record);
}

bound_session_close_t read_bound_session_close (const pb::BoundSessionClose &close)
{
    return {close.correlation (), close.actor_id (), close.actor_object_generation (),
            read_retired_session (close.session ())};
}

bound_session_close_t decode_bound_session_close (std::span<const std::uint8_t> bytes)
{
    return read_bound_session_close (
      read_service_control (bytes, command::boundSessionClose).bound_session_close ());
}

namespace
{
template <class Value, class Wire>
void write_durable_request (const Value &value, Wire &wire)
{
    wire.set_correlation (value.correlation);
    wire.mutable_operation ()->set_high (value.operation.high);
    wire.mutable_operation ()->set_low (value.operation.low);
    wire.set_source_node_rid (value.source_node_routing_id.data (), value.source_node_routing_id.size ());
    wire.set_source_node_generation (value.source_node_generation);
    wire.set_deadline_unix_ms (value.deadline_unix_ms);
}

template <class Value, class Wire>
Value read_durable_request (const Wire &wire)
{
    Value value;
    value.correlation = wire.correlation ();
    value.operation = {wire.operation ().high (), wire.operation ().low ()};
    value.source_node_routing_id.assign (wire.source_node_rid ().begin (), wire.source_node_rid ().end ());
    value.source_node_generation = wire.source_node_generation ();
    value.deadline_unix_ms = wire.deadline_unix_ms ();
    return value;
}

void write_reservation (const object_reservation_fence_t &value, pb::ObjectReservationFence &wire)
{
    wire.set_reservation_id (value.reservation_id);
    wire.set_expected_store_version (value.expected_store_version);
    wire.set_object_generation (value.object_generation);
    wire.set_authority_owner_generation (value.authority_owner_generation);
    wire.set_target_node_rid (value.target_node_routing_id.data (), value.target_node_routing_id.size ());
    wire.set_target_node_generation (value.target_node_generation);
    wire.set_target_owner_id (value.target_owner_id);
    wire.set_target_owner_lease_generation (value.target_owner_lease_generation);
    wire.set_pending_capacity_delta (value.pending_capacity_delta);
}

object_reservation_fence_t read_reservation (const pb::ObjectReservationFence &wire)
{
    return {wire.reservation_id (), wire.expected_store_version (), wire.object_generation (),
            wire.authority_owner_generation (),
            {wire.target_node_rid ().begin (), wire.target_node_rid ().end ()},
            wire.target_node_generation (), wire.target_owner_id (),
            wire.target_owner_lease_generation (), wire.pending_capacity_delta ()};
}
} // namespace

std::vector<std::uint8_t> encode_actor_create_header (const actor_create_header_t &value)
{
    pb::ServiceRecord record;
    auto &create = *record.mutable_actor_create ();
    write_durable_request (value, create);
    create.set_actor_id (value.actor_id);
    create.set_stable_type (value.stable_type);
    write_reservation (value.reservation, *create.mutable_reservation ());
    return serialize_service_record (record);
}

actor_create_header_t read_actor_create (const pb::ActorCreate &create)
{
    auto value = read_durable_request<actor_create_header_t> (create);
    value.actor_id = create.actor_id ();
    value.stable_type = create.stable_type ();
    value.reservation = read_reservation (create.reservation ());
    return value;
}

actor_create_header_t decode_actor_create_header (std::span<const std::uint8_t> bytes)
{
    return read_actor_create (read_service_control (bytes, command::actorCreate).actor_create ());
}

std::vector<std::uint8_t> encode_user_spot_create_header (const user_spot_create_header_t &value)
{
    pb::ServiceRecord record;
    auto &create = *record.mutable_user_spot_create ();
    write_durable_request (value, create);
    create.set_spot_id (value.spot_id);
    create.set_stable_type (value.stable_type);
    write_reservation (value.reservation, *create.mutable_reservation ());
    return serialize_service_record (record);
}

user_spot_create_header_t read_user_spot_create (const pb::UserSpotCreate &create)
{
    auto value = read_durable_request<user_spot_create_header_t> (create);
    value.spot_id = create.spot_id ();
    value.stable_type = create.stable_type ();
    value.reservation = read_reservation (create.reservation ());
    return value;
}

user_spot_create_header_t decode_user_spot_create_header (std::span<const std::uint8_t> bytes)
{
    return read_user_spot_create (
      read_service_control (bytes, command::userSpotCreate).user_spot_create ());
}

std::vector<std::uint8_t> encode_user_spot_close_header (const user_spot_close_header_t &value)
{
    pb::ServiceRecord record;
    auto &close = *record.mutable_user_spot_close ();
    write_durable_request (value, close);
    auto &spot = *close.mutable_target ();
    spot.set_spot_id (value.target.spot_id);
    spot.set_spot_object_generation (value.target.object_generation);
    spot.set_target_node_rid (value.target.target_node_routing_id.data (),
                              value.target.target_node_routing_id.size ());
    spot.set_target_node_generation (value.target.target_node_generation);
    spot.set_expected_authority_owner_generation (value.target.authority_owner_generation);
    spot.set_expected_store_version (value.target.expected_store_version);
    return serialize_service_record (record);
}

user_spot_close_header_t read_user_spot_close (const pb::UserSpotClose &close)
{
    auto value = read_durable_request<user_spot_close_header_t> (close);
    const auto &target = close.target ();
    value.target = {target.spot_id (), target.spot_object_generation (),
                    {target.target_node_rid ().begin (), target.target_node_rid ().end ()},
                    target.target_node_generation (), target.expected_authority_owner_generation (),
                    target.expected_store_version ()};
    return value;
}

user_spot_close_header_t decode_user_spot_close_header (std::span<const std::uint8_t> bytes)
{
    return read_user_spot_close (
      read_service_control (bytes, command::userSpotClose).user_spot_close ());
}

std::vector<std::uint8_t> encode_bound_session_replaced (const bound_session_replaced_t &record)
{
    pb::ServiceRecord head;
    auto &wire = *head.mutable_bound_session_replaced ();
    write_route_mesh_fence (*wire.mutable_actor_authority (), record.actor_authority);
    write_retired_session (*wire.mutable_retired_session (), record.retired_session);
    return serialize_service_record (head);
}

bound_session_replaced_t read_bound_session_replaced (const pb::BoundSessionReplaced &record)
{
    return {read_route_mesh_fence<actor_route_fence_t> (record.actor_authority ()),
            read_retired_session (record.retired_session ())};
}

bound_session_replaced_t decode_bound_session_replaced (std::span<const std::uint8_t> bytes)
{
    return read_bound_session_replaced (
      read_service_control (bytes, command::boundSessionReplaced).bound_session_replaced ());
}

std::vector<std::uint8_t> encode_actor_left (const actor_left_command_t &command)
{
    pb::ServiceRecord record;
    auto &actor = *record.mutable_actor_left ();
    actor.set_actor_id (command.actor_id);
    actor.set_actor_object_generation (command.object_generation);
    actor.set_previous_membership_spot_id (command.previous_spot_id);
    actor.set_previous_membership_spot_object_generation (command.previous_spot_generation);
    actor.set_current_authority_owner_generation (command.current_authority_owner_generation);
    return serialize_service_record (record);
}

actor_left_command_t read_actor_left (const pb::ActorLeft &record)
{
    return {record.actor_id (), record.actor_object_generation (),
            record.previous_membership_spot_id (),
            record.previous_membership_spot_object_generation (),
            record.current_authority_owner_generation ()};
}

actor_left_command_t decode_actor_left (std::span<const std::uint8_t> bytes)
{
    return read_actor_left (read_service_control (bytes, command::actorLeft).actor_left ());
}

std::vector<std::uint8_t> encode_actor_destroy (const actor_destroy_command_t &command)
{
    pb::ServiceRecord record;
    auto &destroy = *record.mutable_actor_destroy ();
    destroy.set_correlation (command.correlation);
    write_route_mesh_fence (*destroy.mutable_actor (), command.actor);
    return serialize_service_record (record);
}

actor_destroy_command_t read_actor_destroy (const pb::ActorDestroy &record)
{
    return {record.correlation (), read_route_mesh_fence<actor_route_fence_t> (record.actor ())};
}

actor_destroy_command_t decode_actor_destroy (std::span<const std::uint8_t> bytes)
{
    return read_actor_destroy (read_service_control (bytes, command::actorDestroy).actor_destroy ());
}

std::vector<std::uint8_t> encode_message_follow (const message_follow_notice_t &notice)
{
    pb::ServiceRecord record;
    auto &route = *record.mutable_message_follow ()->mutable_route ();
    write_message_follow_route (*route.mutable_source (), notice.source);
    write_message_follow_route (*route.mutable_target (), notice.target);
    route.set_hop_count (notice.hop_count);
    route.set_queued_messages (notice.queued_messages);
    route.set_queued_bytes (notice.queued_bytes);
    route.mutable_original_operation ()->set_high (notice.original_operation.high);
    route.mutable_original_operation ()->set_low (notice.original_operation.low);
    route.set_original_reply_route_id (notice.original_reply_route_id);
    return serialize_service_record (record);
}

message_follow_notice_t read_message_follow (const pb::MessageFollow &record)
{
    const auto &route = record.route ();
    return {read_message_follow_route (route.source ()), read_message_follow_route (route.target ()),
            static_cast<std::uint8_t> (route.hop_count ()), route.queued_messages (),
            route.queued_bytes (), {route.original_operation ().high (), route.original_operation ().low ()},
            route.original_reply_route_id ()};
}

message_follow_notice_t decode_message_follow (std::span<const std::uint8_t> bytes)
{
    return read_message_follow (read_service_control (bytes, command::messageFollow).message_follow ());
}

zlink::message_t encode_route_mesh_spot (const spot_message_header_t &route,
                                         const application_payload_t &application,
                                         std::size_t payload_bytes)
{
    pb::ServiceRecord record;
    const auto write = [&] (auto &wire) {
        write_application_route (wire, route, application);
        wire.set_source_spot_id (route.source_spot_id);
        write_route_mesh_fence (*wire.mutable_target_spot (), route.target);
    };
    if (route.correlation) {
        auto &request = *record.mutable_spot_request ();
        request.set_correlation (*route.correlation);
        write (request);
    } else {
        write (*record.mutable_spot_send ());
    }
    return encode_service_record_frame (record, payload_bytes);
}

zlink::message_t encode_route_mesh_actor (const actor_message_header_t &route,
                                          const application_payload_t &application,
                                          std::size_t payload_bytes)
{
    pb::ServiceRecord record;
    const auto write = [&] (auto &wire) {
        write_application_route (wire, route, application);
        write_route_mesh_fence (*wire.mutable_target_actor (), route.target);
        if (route.source_actor) {
            auto &source = *wire.mutable_source_actor ();
            source.set_actor_id (route.source_actor->first);
            source.set_generation (route.source_actor->second);
        }
        if (route.bound_session_source) {
            const auto &source = *route.bound_session_source;
            auto &session = *wire.mutable_bound_session_tail ();
            session.set_source_session_rid (source.session_routing_id.data (),
                                            source.session_routing_id.size ());
            session.set_source_binding_generation (source.binding_generation);
            session.set_source_session_sequence (source.session_sequence);
        }
    };
    if (route.correlation) {
        auto &request = *record.mutable_actor_request ();
        request.set_correlation (*route.correlation);
        write (request);
    } else {
        write (*record.mutable_actor_send ());
    }
    return encode_service_record_frame (record, payload_bytes);
}

spot_message_header_t read_route_mesh_spot (const pb::ServiceRecord &record)
{
    const auto read = [] (const auto &wire, std::optional<std::uint64_t> correlation) {
        return spot_message_header_t{
          {wire.operation ().high (), wire.operation ().low ()},
          static_cast<std::uint8_t> (wire.message_follow_hop_count ()),
          correlation, wire.source_spot_id (),
          read_route_mesh_fence<spot_route_fence_t> (wire.target_spot ())};
    };
    if (record.has_spot_request ())
        return read (record.spot_request (), record.spot_request ().correlation ());
    return read (record.spot_send (), std::nullopt);
}

actor_message_header_t read_route_mesh_actor (const pb::ServiceRecord &record)
{
    const auto read = [] (const auto &wire, std::optional<std::uint64_t> correlation) {
        actor_message_header_t route{
          {wire.operation ().high (), wire.operation ().low ()},
          static_cast<std::uint8_t> (wire.message_follow_hop_count ()),
          correlation, {}, read_route_mesh_fence<actor_route_fence_t> (wire.target_actor ()), {}};
        if (wire.has_source_actor ())
            route.source_actor.emplace (wire.source_actor ().actor_id (),
                                        wire.source_actor ().generation ());
        if (wire.has_bound_session_tail ()) {
            const auto &session = wire.bound_session_tail ();
            route.bound_session_source = actor_message_header_t::bound_session_source_t{
              {session.source_session_rid ().begin (), session.source_session_rid ().end ()},
              session.source_binding_generation (), session.source_session_sequence ()};
        }
        return route;
    };
    if (record.has_actor_request ())
        return read (record.actor_request (), record.actor_request ().correlation ());
    return read (record.actor_send (), std::nullopt);
}

zlink::message_t encode_actor_join_service_record (
  const actor_join_request_t &request, const application_payload_t *application,
  std::optional<std::size_t> payload_bytes)
{
    pb::ServiceRecord record;
    auto &join = *record.mutable_actor_join ();
    join.set_correlation (request.correlation);
    join.set_entry (request.entry);
    write_route_mesh_fence (*join.mutable_actor (), request.actor);
    write_route_mesh_fence (*join.mutable_target_spot (), request.target_spot);
    if (application) {
        auto &descriptor = *join.mutable_payload_descriptor ();
        descriptor.set_packet_name (application->packet_name ());
        descriptor.set_content_type (application->content_type ());
    }
    return encode_service_record_frame (record, payload_bytes);
}

actor_join_service_record_t read_actor_join_service_record (
  const pb::ActorJoin &record, const zlink::message_t *payload)
{
    actor_join_service_record_t result{
      {record.correlation (), read_route_mesh_fence<actor_route_fence_t> (record.actor ()),
       record.entry (), read_route_mesh_fence<spot_route_fence_t> (record.target_spot ())},
      std::nullopt};
    if (payload) {
        const auto &descriptor = record.payload_descriptor ();
        result.payload = application_payload_t::from_service_frame (
          descriptor.packet_name (), descriptor.content_type (), payload->copy ());
    }
    return result;
}

zlink::message_t encode_route_mesh_send (std::optional<std::string_view> channel_name,
                                         const application_payload_t &application,
                                         std::size_t payload_size,
                                         std::optional<std::uint64_t> correlation)
{
    pb::ServiceRecord record;
    pb::PayloadDescriptor *descriptor;
    if (correlation && channel_name) {
        auto &request = *record.mutable_channel_request ();
        request.set_channel_name (*channel_name);
        request.set_correlation (*correlation);
        descriptor = request.mutable_payload_descriptor ();
    } else if (correlation) {
        auto &request = *record.mutable_node_request ();
        request.set_correlation (*correlation);
        descriptor = request.mutable_payload_descriptor ();
    } else if (channel_name) {
        auto &send = *record.mutable_channel_send ();
        send.set_channel_name (*channel_name);
        descriptor = send.mutable_payload_descriptor ();
    } else {
        descriptor = record.mutable_node_send ()->mutable_payload_descriptor ();
    }
    descriptor->set_packet_name (application.packet_name ());
    descriptor->set_content_type (application.content_type ());
    return encode_service_record_frame (record, payload_size);
}
namespace
{
void validate_application_reply (const pb::ServiceRecord &record, command request,
                                 std::size_t frames, std::optional<std::size_t> payload_size,
                                 bool active_binding = true)
{
    service_wire::ValidatorContext context;
    context.frameCount = frames;
    context.payloadBytes = payload_size;
    switch (request) {
        case command::nodeRequest:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_NODE_REQUEST;
            break;
        case command::channelRequest:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_CHANNEL_REQUEST;
            break;
        case command::spotRequest:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_SPOT_REQUEST;
            break;
        case command::actorRequest:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_ACTOR_REQUEST;
            break;
        case command::actorJoin:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_ACTOR_JOIN;
            break;
        case command::boundSessionBind:
            context.originalOperationKind = active_binding ? pb::MESH_OPERATION_KIND_STREAM_BIND
                                                           : pb::MESH_OPERATION_KIND_STREAM_UNBIND;
            break;
        case command::boundSessionClose:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_STREAM_CLOSE;
            break;
        case command::userSpotCreate:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_USER_SPOT_CREATE;
            break;
        case command::userSpotClose:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_USER_SPOT_CLOSE;
            break;
        case command::actorCreate:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_ACTOR_CREATE;
            break;
        case command::instanceSpot:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST;
            break;
        default:
            throw service_wire_error_t ("unsupported RouteMesh reply command");
    }
    if (const auto error = service_wire::validate (record, context))
        throw service_wire_validation_error_t (error->rule, error->field.view ());
}
}

std::vector<std::uint8_t> encode_route_mesh_reply (
  command request, const reply_header_t &header, const application_payload_t *application,
  std::optional<std::size_t> payload_size)
{
    pb::ServiceRecord record;
    auto &reply = *record.mutable_reply ();
    reply.set_correlation (header.correlation);
    reply.set_terminal_result (static_cast<pb::RequestTerminalResult> (header.terminal_result + 1));
    if (header.failure_code)
        reply.set_failure_code (static_cast<pb::FrameworkErrorCode> (header.failure_code + 1));
    (void) reply.mutable_tail ()->mutable_otherwise_case ();
    if (application) {
        auto &descriptor = *reply.mutable_payload_descriptor ();
        descriptor.set_packet_name (application->packet_name ());
        descriptor.set_content_type (application->content_type ());
    }
    validate_application_reply (record, request, application ? 2 : 1, payload_size);
    std::vector<std::uint8_t> head (record.ByteSizeLong ());
    if (!record.SerializeToArray (head.data (), static_cast<int> (head.size ())))
        throw service_wire_error_t ("cannot serialize RouteMesh reply");
    return head;
}

namespace
{
void write_reply_status (pb::Reply &wire, const reply_header_t &reply)
{
    wire.set_correlation (reply.correlation);
    wire.set_terminal_result (static_cast<pb::RequestTerminalResult> (reply.terminal_result + 1));
    if (reply.failure_code)
        wire.set_failure_code (static_cast<pb::FrameworkErrorCode> (reply.failure_code + 1));
    (void) wire.mutable_tail ()->mutable_otherwise_case ();
}

reply_header_t read_reply_status (const pb::Reply &wire)
{
    return {wire.correlation (), static_cast<std::uint32_t> (wire.terminal_result ()) - 1,
            wire.has_failure_code () ? static_cast<std::uint32_t> (wire.failure_code ()) - 1 : 0u};
}

std::vector<std::vector<std::uint8_t>> write_infrastructure_reply_frames (
  pb::ServiceRecord &record, command request, const application_payload_t *payload)
{
    std::vector<std::vector<std::uint8_t>> frames (1);
    if (payload) {
        auto &descriptor = *record.mutable_reply ()->mutable_payload_descriptor ();
        descriptor.set_packet_name (payload->packet_name ());
        descriptor.set_content_type (payload->content_type ());
        frames.push_back (encode_raw_application_payload (*payload));
    }
    validate_application_reply (record, request, frames.size (),
                                payload ? std::optional{frames[1].size ()} : std::nullopt);
    const auto head = record.SerializeAsString ();
    frames.front ().assign (head.begin (), head.end ());
    return frames;
}
} // namespace

std::vector<std::vector<std::uint8_t>> encode_service_infrastructure_reply (
  const user_spot_create_reply_t &reply, const application_payload_t *payload)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_reply ();
    write_reply_status (wire, reply.header);
    if (reply.header.terminal_result == 0) {
        auto &tail = *wire.mutable_tail ()->mutable_case_5 ();
        tail.set_create_result (static_cast<pb::UserSpotCreateResult> (
          static_cast<int> (reply.result) + 1));
        tail.set_spot_id (reply.spot_id);
        tail.set_spot_object_generation (reply.object_generation);
    }
    return write_infrastructure_reply_frames (record, command::userSpotCreate, payload);
}

std::vector<std::vector<std::uint8_t>> encode_service_infrastructure_reply (
  const actor_create_reply_t &reply, const application_payload_t *payload)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_reply ();
    write_reply_status (wire, reply.header);
    if (reply.header.terminal_result == 0) {
        auto &creation = *wire.mutable_tail ()->mutable_case_7 ()->mutable_creation ();
        switch (reply.result) {
            case actor_create_result_t::existing:
                creation.mutable_case_1 ()->set_actor_id (reply.actor_id);
                creation.mutable_case_1 ()->set_actor_object_generation (reply.object_generation);
                break;
            case actor_create_result_t::created:
                creation.mutable_case_2 ()->set_actor_id (reply.actor_id);
                creation.mutable_case_2 ()->set_actor_object_generation (reply.object_generation);
                break;
            case actor_create_result_t::rejected:
                (void) creation.mutable_case_3 ();
                break;
        }
    }
    return write_infrastructure_reply_frames (record, command::actorCreate, payload);
}

std::vector<std::uint8_t> encode_service_infrastructure_reply (const user_spot_close_reply_t &reply)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_reply ();
    write_reply_status (wire, reply.header);
    if (reply.header.terminal_result == 0)
        wire.mutable_tail ()->mutable_case_6 ()->set_closed (reply.closed);
    return std::move (write_infrastructure_reply_frames (record, command::userSpotClose, nullptr).front ());
}

std::vector<std::uint8_t> encode_service_binding_reply (
  const reply_header_t &reply, const std::optional<stream_bind_reply_tail_t> &binding, bool active)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_reply ();
    write_reply_status (wire, reply);
    if (active && binding) {
        if (reply.terminal_result == 0) {
            auto &tail = *wire.mutable_tail ()->mutable_case_3 ();
            tail.set_binding_generation (binding->binding_generation);
            tail.set_authority_owner_generation (binding->authority_owner_generation);
        } else if (binding->rejection_message) {
            wire.mutable_tail ()->mutable_case_4 ()->set_rejection_message (*binding->rejection_message);
        }
    }
    validate_application_reply (record, command::boundSessionBind, 1, std::nullopt, active);
    const auto bytes = record.SerializeAsString ();
    return {bytes.begin (), bytes.end ()};
}

std::vector<std::uint8_t> complete_service_infrastructure_reply (
  command request, std::uint64_t correlation,
  const std::vector<std::vector<std::uint8_t>> &frames,
  std::span<const std::uint8_t> actor_create_node, bool active_binding)
{
    pb::ServiceRecord record;
    if (frames.empty () || !parse_service_record_head (frames.front (), record) || !record.has_reply ())
        throw service_wire_error_t ("expected RouteMesh infrastructure reply");
    validate_application_reply (
      record, request, frames.size (),
      frames.size () == 2 ? std::optional{frames[1].size ()} : std::nullopt, active_binding);
    const auto &wire = record.reply ();
    const auto reply = read_reply_status (wire);
    if (reply.correlation != correlation)
        throw service_wire_error_t ("infrastructure reply correlation does not match");
    std::vector<std::vector<std::uint8_t>> local;
    switch (request) {
        case command::boundSessionBind: {
            if (!active_binding)
                return encode_reply_header (correlation, reply.terminal_result, reply.failure_code);
            std::optional<stream_bind_reply_tail_t> binding;
            if (wire.tail ().has_case_3 ()) {
                const auto &tail = wire.tail ().case_3 ();
                binding = stream_bind_reply_tail_t{tail.binding_generation (),
                                                   tail.authority_owner_generation ()};
            } else if (wire.tail ().has_case_4 ()) {
                binding = stream_bind_reply_tail_t{0, 0, wire.tail ().case_4 ().rejection_message ()};
            }
            return encode_stream_bind_reply (correlation, reply.terminal_result, reply.failure_code,
                                             std::move (binding));
        }
        case command::boundSessionClose:
            local.push_back (encode_reply_header (correlation, reply.terminal_result, reply.failure_code));
            break;
        case command::userSpotCreate: {
            const auto &tail = wire.tail ().case_5 ();
            const auto result = reply.terminal_result == 0
              ? static_cast<user_spot_create_result_t> (static_cast<int> (tail.create_result ()) - 1)
              : user_spot_create_result_t::rejected;
            local.push_back (encode_user_spot_create_reply (
              correlation, reply.terminal_result, reply.failure_code,
              result, tail.spot_id (), tail.spot_object_generation ()));
            break;
        }
        case command::userSpotClose:
            local.push_back (encode_user_spot_close_reply (
              correlation, reply.terminal_result, reply.failure_code, wire.tail ().case_6 ().closed ()));
            break;
        case command::actorCreate: {
            const auto &tail = wire.tail ().case_7 ().creation ();
            auto result = actor_create_result_t::rejected;
            std::string actor_id;
            std::uint64_t generation = 0;
            if (tail.has_case_1 ()) {
                result = actor_create_result_t::existing;
                actor_id = tail.case_1 ().actor_id ();
                generation = tail.case_1 ().actor_object_generation ();
            } else if (tail.has_case_2 ()) {
                result = actor_create_result_t::created;
                actor_id = tail.case_2 ().actor_id ();
                generation = tail.case_2 ().actor_object_generation ();
            }
            local.push_back (encode_actor_create_reply (
              correlation, reply.terminal_result, reply.failure_code, result,
              result == actor_create_result_t::rejected
                ? std::vector<std::uint8_t>{}
                : std::vector<std::uint8_t>{actor_create_node.begin (), actor_create_node.end ()},
              actor_id, generation));
            break;
        }
        default:
            throw service_wire_error_t ("unsupported RouteMesh infrastructure terminal");
    }
    if (wire.has_payload_descriptor ()) {
        const auto &descriptor = wire.payload_descriptor ();
        local.push_back (encode_application_payload (
          {descriptor.packet_name (), descriptor.content_type (), frames[1]}));
    }
    return pack_infrastructure_reply (local);
}

zlink::message_t encode_actor_join_service_reply (
  const actor_join_reply_tail_t &result, const application_payload_t *application,
  std::optional<std::size_t> payload_bytes)
{
    pb::ServiceRecord record;
    auto &reply = *record.mutable_reply ();
    reply.set_correlation (result.header.correlation);
    reply.set_terminal_result (static_cast<pb::RequestTerminalResult> (
      result.header.terminal_result + 1));
    if (result.header.failure_code)
        reply.set_failure_code (static_cast<pb::FrameworkErrorCode> (result.header.failure_code + 1));
    auto &tail = *reply.mutable_tail ();
    if (result.header.terminal_result != 0) {
        (void) tail.mutable_otherwise_case ();
    } else {
        auto &join = *tail.mutable_case_2 ()->mutable_join ();
        if (result.join_result == actor_join_result_t::accepted && result.spot) {
            auto &accepted = *join.mutable_case_1 ();
            accepted.set_spot_id (result.spot->spot_id);
            accepted.set_spot_object_generation (result.spot->object_generation);
            accepted.set_membership_epoch (result.membership_epoch);
            accepted.set_receive_chunk_limit_bytes (result.receive_chunk_limit_bytes);
        } else {
            auto &rejected = *join.mutable_case_2 ();
            if (result.spot) {
                rejected.mutable_spot ()->set_spot_id (result.spot->spot_id);
                rejected.mutable_spot ()->set_spot_object_generation (result.spot->object_generation);
            }
        }
    }
    if (application) {
        auto &descriptor = *reply.mutable_payload_descriptor ();
        descriptor.set_packet_name (application->packet_name ());
        descriptor.set_content_type (application->content_type ());
    }
    validate_application_reply (record, command::actorJoin, payload_bytes ? 2 : 1, payload_bytes);
    auto frame = zlink::message_t::allocate (record.ByteSizeLong ());
    if (!frame.valid ())
        throw std::bad_alloc ();
    if (!record.SerializeToArray (frame.data (), static_cast<int> (frame.size ())))
        throw service_wire_error_t ("cannot serialize Actor Join reply");
    return frame;
}

std::pair<actor_join_reply_tail_t, std::optional<application_payload_t>>
decode_actor_join_service_reply (std::uint64_t correlation,
                                 std::vector<zlink::message_t> frames)
{
    pb::ServiceRecord record;
    if (frames.empty () || !parse_service_record_head (message_bytes (frames.front ()), record) || !record.has_reply ())
        throw service_wire_error_t ("expected Actor Join reply");
    validate_application_reply (record, command::actorJoin, frames.size (),
                                frames.size () == 2 ? std::optional{frames[1].size ()} : std::nullopt);
    const auto &reply = record.reply ();
    if (reply.correlation () != correlation)
        throw service_wire_error_t ("Actor Join reply correlation does not match");
    actor_join_reply_tail_t result;
    result.header = {reply.correlation (),
                     static_cast<std::uint32_t> (reply.terminal_result ()) - 1,
                     reply.has_failure_code ()
                       ? static_cast<std::uint32_t> (reply.failure_code ()) - 1 : 0u};
    const auto &tail = reply.tail ().case_2 ().join ();
    if (tail.has_case_1 ()) {
        const auto &accepted = tail.case_1 ();
        result.join_result = actor_join_result_t::accepted;
        result.spot.emplace (actor_join_reply_spot_ref_t{
          accepted.spot_id (), accepted.spot_object_generation ()});
        result.membership_epoch = accepted.membership_epoch ();
        result.receive_chunk_limit_bytes = accepted.receive_chunk_limit_bytes ();
    } else if (tail.case_2 ().has_spot ()) {
        const auto &spot = tail.case_2 ().spot ();
        result.spot.emplace (actor_join_reply_spot_ref_t{spot.spot_id (), spot.spot_object_generation ()});
    }
    std::optional<application_payload_t> payload;
    if (reply.has_payload_descriptor ()) {
        const auto &descriptor = reply.payload_descriptor ();
        payload = application_payload_t::from_service_frame (
          descriptor.packet_name (), descriptor.content_type (), std::move (frames[1]));
    }
    return {std::move (result), std::move (payload)};
}

static reply_header_t decode_application_service_reply (command request, std::uint64_t correlation,
                                        std::span<const std::uint8_t> head,
                                        std::size_t frames, std::optional<std::size_t> payload_size,
                                        std::pair<std::string, std::string> *descriptor)
{
    pb::ServiceRecord record;
    if (!parse_service_record_head (head, record) || !record.has_reply ())
        throw service_wire_error_t ("expected RouteMesh reply");
    validate_application_reply (record, request, frames, payload_size);
    const auto &reply = record.reply ();
    if (reply.correlation () != correlation)
        throw service_wire_error_t ("request reply correlation does not match");
    if (reply.terminal_result () == pb::REQUEST_TERMINAL_RESULT_OK
        && !reply.has_payload_descriptor () && request != command::instanceSpot)
        throw service_wire_error_t ("successful request reply requires a payload");
    if (descriptor && reply.has_payload_descriptor ())
        *descriptor = {reply.payload_descriptor ().packet_name (), reply.payload_descriptor ().content_type ()};
    return {reply.correlation (), static_cast<std::uint32_t> (reply.terminal_result ()) - 1,
            reply.has_failure_code () ? static_cast<std::uint32_t> (reply.failure_code ()) - 1 : 0u};
}

reply_header_t decode_route_mesh_reply (command request, std::uint64_t correlation,
                                        std::span<const std::uint8_t> head,
                                        std::size_t frames, std::optional<std::size_t> payload_size,
                                        std::pair<std::string, std::string> *descriptor)
{
    return decode_application_service_reply (
      request, correlation, head, frames, payload_size, descriptor);
}

reply_header_t decode_instance_spot_service_reply (
  std::uint64_t correlation, std::span<const std::uint8_t> head, std::size_t frames,
  std::optional<std::size_t> payload_size, std::pair<std::string, std::string> &descriptor)
{
    return decode_application_service_reply (
      command::instanceSpot, correlation, head, frames, payload_size, &descriptor);
}

namespace
{
std::vector<std::uint8_t> bytes_from_record (std::string_view value)
{
    return {value.begin (), value.end ()};
}

void write_coordinator (const relocation_coordinator_fence_t &value,
                        pb::RelocationCoordinatorFence &coordinator)
{
    coordinator.set_coordinator_owner_id (value.owner_id);
    coordinator.set_coordinator_lease_generation (value.lease_generation);
    coordinator.set_coordinator_node_rid (value.node_routing_id.data (), value.node_routing_id.size ());
    coordinator.set_coordinator_node_generation (value.node_generation);
    coordinator.set_expected_authority_store_version (value.expected_authority_store_version);
}

relocation_coordinator_fence_t read_coordinator (const pb::RelocationCoordinatorFence &coordinator)
{
    return {coordinator.coordinator_owner_id (), coordinator.coordinator_lease_generation (),
            bytes_from_record (coordinator.coordinator_node_rid ()),
            coordinator.coordinator_node_generation (), coordinator.expected_authority_store_version ()};
}

template <class Value, class Wire>
void write_session_barrier (const Value &value, Wire &wire)
{
    wire.mutable_relocation ()->set_high (value.relocation.high);
    wire.mutable_relocation ()->set_low (value.relocation.low);
    write_coordinator (value.coordinator, *wire.mutable_coordinator ());
    wire.set_session_owner_node_rid (value.session_owner_node_routing_id.data (),
                                     value.session_owner_node_routing_id.size ());
    wire.set_session_owner_node_generation (value.session_owner_node_generation);
    wire.set_session_owner_id (value.session_owner_id);
    wire.set_session_owner_lease_generation (value.session_owner_lease_generation);
    wire.set_session_rid (value.session_routing_id.data (), value.session_routing_id.size ());
    wire.set_binding_generation (value.binding_generation);
    if constexpr (requires { value.sender_role; })
        wire.set_sender_role (static_cast<pb::RelocationRole> (static_cast<int> (value.sender_role) + 1));
}

template <class Value, class Wire>
Value read_session_barrier (const Wire &wire)
{
    Value value;
    value.relocation = {wire.relocation ().high (), wire.relocation ().low ()};
    value.coordinator = read_coordinator (wire.coordinator ());
    value.session_owner_node_routing_id = bytes_from_record (wire.session_owner_node_rid ());
    value.session_owner_node_generation = wire.session_owner_node_generation ();
    value.session_owner_id = wire.session_owner_id ();
    value.session_owner_lease_generation = wire.session_owner_lease_generation ();
    value.session_routing_id = bytes_from_record (wire.session_rid ());
    value.binding_generation = wire.binding_generation ();
    if constexpr (requires { wire.sender_role (); })
        value.sender_role = static_cast<relocation_role_t> (static_cast<int> (wire.sender_role ()) - 1);
    return value;
}

template <typename Value, typename Record>
void write_relocation_identity (const Value &value, Record &record)
{
    auto &id = *record.mutable_relocation ();
    id.set_high (value.relocation.high);
    id.set_low (value.relocation.low);
    record.set_target_attempt_generation (value.target_attempt_generation);
    write_coordinator (value.coordinator, *record.mutable_coordinator ());
    write_relocation_object (value.object, *record.mutable_object ());
    if constexpr (requires { value.target; }) {
        auto &target = *record.mutable_target ();
        target.set_target_node_rid (value.target.target_node_routing_id.data (),
                                    value.target.target_node_routing_id.size ());
        target.set_target_node_generation (value.target.target_node_generation);
        target.set_target_owner_id (value.target.target_owner_id);
        target.set_target_owner_lease_generation (value.target.target_owner_lease_generation);
    }
    if constexpr (requires { value.sender_role; })
        record.set_sender_role (static_cast<pb::RelocationRole> (static_cast<int> (value.sender_role) + 1));
}

template <typename Value, typename Record>
Value read_relocation_identity (const Record &record)
{
    Value value;
    value.relocation = {record.relocation ().high (), record.relocation ().low ()};
    value.target_attempt_generation = record.target_attempt_generation ();
    value.coordinator = read_coordinator (record.coordinator ());
    value.object = read_relocation_object (record.object ());
    if constexpr (requires { record.target (); }) {
        const auto &target = record.target ();
        value.target = {bytes_from_record (target.target_node_rid ()),
                        target.target_node_generation (), target.target_owner_id (),
                        target.target_owner_lease_generation ()};
    }
    if constexpr (requires { record.sender_role (); })
        value.sender_role = static_cast<relocation_role_t> (static_cast<int> (record.sender_role ()) - 1);
    return value;
}
} // namespace

std::vector<std::uint8_t> encode_session_relocation_seal (const session_relocation_seal_t &value)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_session_relocation_seal ();
    write_session_barrier (value, wire);
    write_route_mesh_fence (*wire.mutable_actor (), value.actor);
    wire.set_target_node_rid (value.target_node_routing_id.data (),
                              value.target_node_routing_id.size ());
    wire.set_target_node_generation (value.target_node_generation);
    return serialize_service_record (record);
}

session_relocation_seal_t read_session_relocation_seal (const pb::SessionRelocationSeal &wire)
{
    auto value = read_session_barrier<session_relocation_seal_t> (wire);
    value.actor = read_route_mesh_fence<actor_route_fence_t> (wire.actor ());
    value.target_node_routing_id = bytes_from_record (wire.target_node_rid ());
    value.target_node_generation = wire.target_node_generation ();
    return value;
}

session_relocation_seal_t decode_session_relocation_seal (std::span<const std::uint8_t> bytes)
{
    return read_session_relocation_seal (
      read_service_control (bytes, command::sessionRelocationSeal).session_relocation_seal ());
}

std::vector<std::uint8_t> encode_session_relocation_sealed (const session_relocation_sealed_t &value)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_session_relocation_sealed ();
    write_session_barrier (value, wire);
    write_route_mesh_fence (*wire.mutable_actor (), value.actor);
    wire.set_seal_result (static_cast<pb::SessionSealResult> (static_cast<int> (value.seal_result) + 1));
    return serialize_service_record (record);
}

session_relocation_sealed_t read_session_relocation_sealed (const pb::SessionRelocationSealed &wire)
{
    auto value = read_session_barrier<session_relocation_sealed_t> (wire);
    value.actor = read_route_mesh_fence<actor_route_fence_t> (wire.actor ());
    value.seal_result =
      static_cast<session_relocation_seal_result_t> (static_cast<int> (wire.seal_result ()) - 1);
    return value;
}

session_relocation_sealed_t decode_session_relocation_sealed (std::span<const std::uint8_t> bytes)
{
    return read_session_relocation_sealed (
      read_service_control (bytes, command::sessionRelocationSealed).session_relocation_sealed ());
}

std::vector<std::uint8_t> encode_session_relocation_route (const session_relocation_route_t &value)
{
    validate_session_relocation_route (value);
    pb::ServiceRecord record;
    auto &wire = *record.mutable_session_relocation_route ();
    write_session_barrier (value, wire);
    wire.set_actor_id (value.actor.actor_id);
    wire.set_actor_object_generation (value.actor.object_generation);
    auto &route = *wire.mutable_route ();
    if (value.route.action == session_relocation_route_action_t::commit) {
        auto &commit = *route.mutable_case_1 ();
        commit.set_previous_authority_owner_generation (value.route.previous_authority_owner_generation);
        commit.set_target_authority_owner_generation (value.route.target_authority_owner_generation);
        commit.set_target_node_rid (value.route.target_node_routing_id.data (),
                                    value.route.target_node_routing_id.size ());
        commit.set_target_node_generation (value.route.target_node_generation);
        commit.set_target_owner_lease_generation (value.route.target_owner_lease_generation);
    } else {
        route.mutable_case_2 ()->set_current_authority_owner_generation (
          value.route.current_authority_owner_generation);
    }
    return serialize_service_record (record);
}

session_relocation_route_t read_session_relocation_route (const pb::SessionRelocationRoute &wire)
{
    auto value = read_session_barrier<session_relocation_route_t> (wire);
    value.actor = {wire.actor_id (), wire.actor_object_generation ()};
    const auto &route = wire.route ();
    if (route.has_case_1 ()) {
        const auto &commit = route.case_1 ();
        value.route = {session_relocation_route_action_t::commit,
                       commit.previous_authority_owner_generation (),
                       commit.target_authority_owner_generation (),
                       bytes_from_record (commit.target_node_rid ()),
                       commit.target_node_generation (), 0, commit.target_owner_lease_generation ()};
    } else {
        value.route.action = session_relocation_route_action_t::abort;
        value.route.current_authority_owner_generation = route.case_2 ().current_authority_owner_generation ();
    }
    validate_session_relocation_route (value);
    return value;
}

session_relocation_route_t decode_session_relocation_route (std::span<const std::uint8_t> bytes)
{
    return read_session_relocation_route (
      read_service_control (bytes, command::sessionRelocationRoute).session_relocation_route ());
}

std::vector<std::vector<std::uint8_t>> encode_reply_relay_service_record (
  const reply_relay_t &value, const application_payload_t *payload)
{
    pb::ServiceRecord record;
    auto &relay = *record.mutable_reply_relay ();
    relay.mutable_operation ()->set_high (value.operation.high);
    relay.mutable_operation ()->set_low (value.operation.low);
    relay.set_reply_route_id (value.reply_route_id);
    auto &context = *relay.mutable_context ()->mutable_case_2 ();
    context.mutable_relocation ()->set_high (value.relocation.high);
    context.mutable_relocation ()->set_low (value.relocation.low);
    context.set_target_attempt_generation (value.target_attempt_generation);
    write_coordinator (value.coordinator, *context.mutable_coordinator ());
    context.set_participant_id (value.participant_id);
    context.set_sequence (value.sequence);
    relay.set_terminal_result (static_cast<pb::RequestTerminalResult> (value.terminal_result + 1));
    if (value.failure_code != framework_error_code::none)
        relay.set_failure_code (static_cast<pb::FrameworkErrorCode> (
          static_cast<std::uint32_t> (value.failure_code) + 1));
    if (!payload)
        return {serialize_service_record (record)};
    auto &descriptor = *relay.mutable_payload_descriptor ();
    descriptor.set_packet_name (payload->packet_name ());
    descriptor.set_content_type (payload->content_type ());
    auto body = encode_raw_application_payload (*payload);
    validate_service_record (record, 2, body.size ());
    auto head = record.SerializeAsString ();
    return {{head.begin (), head.end ()}, std::move (body)};
}

reply_relay_t read_reply_relay (const pb::ReplyRelay &record)
{
    if (!record.context ().has_case_2 ())
        throw service_wire_error_t ("expected maintenance relocation reply relay");
    const auto &context = record.context ().case_2 ();
    return {{record.operation ().high (), record.operation ().low ()}, record.reply_route_id (),
            {context.relocation ().high (), context.relocation ().low ()},
            context.target_attempt_generation (), read_coordinator (context.coordinator ()),
            context.participant_id (), context.sequence (),
            static_cast<std::uint32_t> (record.terminal_result ()) - 1,
            record.has_failure_code ()
              ? static_cast<framework_error_code> (static_cast<int> (record.failure_code ()) - 1)
              : framework_error_code::none};
}

std::vector<std::uint8_t> encode_reply_relay_ack (const reply_relay_ack_t &value)
{
    pb::ServiceRecord record;
    auto &ack = *record.mutable_reply_relay_ack ();
    ack.mutable_relocation ()->set_high (value.relocation.high);
    ack.mutable_relocation ()->set_low (value.relocation.low);
    write_coordinator (value.coordinator, *ack.mutable_coordinator ());
    ack.mutable_operation ()->set_high (value.operation.high);
    ack.mutable_operation ()->set_low (value.operation.low);
    ack.set_reply_route_id (value.reply_route_id);
    auto &source = *ack.mutable_request_source ();
    source.set_source_owner_id (value.request_source.owner_id);
    source.set_source_owner_lease_generation (value.request_source.lease_generation);
    source.set_source_node_rid (value.request_source.node_routing_id.data (),
                                value.request_source.node_routing_id.size ());
    source.set_source_node_generation (value.request_source.node_generation);
    ack.set_status (static_cast<pb::ReplyRelayAckStatus> (static_cast<int> (value.status) + 1));
    return serialize_service_record (record);
}

reply_relay_ack_t read_reply_relay_ack (const pb::ReplyRelayAck &record)
{
    const auto &source = record.request_source ();
    return {{record.relocation ().high (), record.relocation ().low ()},
            read_coordinator (record.coordinator ()),
            {record.operation ().high (), record.operation ().low ()}, record.reply_route_id (),
            {source.source_owner_id (), source.source_owner_lease_generation (),
             bytes_from_record (source.source_node_rid ()), source.source_node_generation ()},
            static_cast<reply_relay_ack_status_t> (static_cast<int> (record.status ()) - 1)};
}

reply_relay_ack_t decode_reply_relay_ack (std::span<const std::uint8_t> bytes)
{
    return read_reply_relay_ack (
      read_service_control (bytes, command::replyRelayAck).reply_relay_ack ());
}

std::vector<std::uint8_t> encode_relocation_service_record (const relocation_control_t &control)
{
    pb::ServiceRecord record;
    std::visit (
      [&record] (const auto &source) {
          using source_t = std::decay_t<decltype (source)>;
          if constexpr (std::is_same_v<source_t, relocation_prepare_t>) {
              auto &target = *record.mutable_relocation_prepare ();
              write_relocation_identity (source, target);
              target.set_initiator_role (static_cast<pb::RelocationRole> (
                static_cast<int> (source.initiator_role) + 1));
              target.set_source_node_rid (source.source_node_routing_id.data (),
                                          source.source_node_routing_id.size ());
              target.set_source_node_generation (source.source_node_generation);
              target.set_payload_total_length (source.payload_total_length);
              target.set_payload_chunk_count (source.payload_chunk_count);
              target.set_payload_checksum_crc32c (source.payload_checksum_crc32c);
              target.set_application_version (static_cast<std::int64_t> (source.application_version));
              target.set_deadline_unix_ms (source.deadline_unix_ms);
          } else if constexpr (std::is_same_v<source_t, relocation_ready_t>) {
              write_relocation_identity (source, *record.mutable_relocation_ready ());
          } else if constexpr (std::is_same_v<source_t, relocation_failed_t>) {
              auto &target = *record.mutable_relocation_failed ();
              write_relocation_identity (source, target);
              target.set_failure_code (static_cast<pb::FrameworkErrorCode> (source.failure_code + 1));
          } else if constexpr (std::is_same_v<source_t, relocation_state_t>) {
              auto &target = *record.mutable_relocation_state ();
              write_relocation_identity (source, target);
              target.set_chunk_ordinal (source.chunk_ordinal);
              target.set_chunk_data (source.chunk_data.data (), source.chunk_data.size ());
          } else if constexpr (std::is_same_v<source_t, relocation_cutover_t>) {
              auto &target = *record.mutable_relocation_cutover ();
              write_relocation_identity (source, target);
              target.set_boundary_record_count (source.boundary_record_count);
              target.set_boundary_checksum_crc32c (source.boundary_checksum_crc32c);
          } else {
              throw service_wire_error_t ("relocation data requires a multipart encoder");
          }
      },
      control);
    return serialize_service_record (record);
}

std::vector<std::vector<std::uint8_t>>
encode_relocation_service_frames (const relocation_control_t &control)
{
    const auto *source = std::get_if<relocation_data_t> (&control);
    if (!source)
        return {encode_relocation_service_record (control)};
    pb::ServiceRecord record;
    auto &target = *record.mutable_relocation_data ();
    write_relocation_identity (*source, target);
    auto payload = write_frozen_service_record (source->record, *target.mutable_record ());
    const bool has_payload = source->record.application.has_value ();
    validate_service_record (record, has_payload ? 2 : 1,
                              has_payload ? std::optional{payload.size ()} : std::nullopt);
    std::vector<std::vector<std::uint8_t>> frames;
    frames.reserve (has_payload ? 2 : 1);
    frames.emplace_back (record.ByteSizeLong ());
    if (!record.SerializeToArray (frames.front ().data (), static_cast<int> (frames.front ().size ())))
        throw service_wire_error_t ("cannot serialize relocation data");
    if (has_payload)
        frames.push_back (std::move (payload));
    return frames;
}

relocation_control_t relocation_service_record (const pb::ServiceRecord &record,
                                                 const zlink::message_t *payload)
{
    switch (record.command_case ()) {
        case pb::ServiceRecord::kRelocationPrepare: {
            const auto &source = record.relocation_prepare ();
            auto value = read_relocation_identity<relocation_prepare_t> (source);
            value.initiator_role = static_cast<relocation_role_t> (
              static_cast<int> (source.initiator_role ()) - 1);
            value.source_node_routing_id = bytes_from_record (source.source_node_rid ());
            value.source_node_generation = source.source_node_generation ();
            value.payload_total_length = source.payload_total_length ();
            value.payload_chunk_count = source.payload_chunk_count ();
            value.payload_checksum_crc32c = source.payload_checksum_crc32c ();
            value.application_version = static_cast<std::uint64_t> (source.application_version ());
            value.deadline_unix_ms = source.deadline_unix_ms ();
            return value;
        }
        case pb::ServiceRecord::kRelocationReady:
            return read_relocation_identity<relocation_ready_t> (record.relocation_ready ());
        case pb::ServiceRecord::kRelocationFailed: {
            const auto &source = record.relocation_failed ();
            auto value = read_relocation_identity<relocation_failed_t> (source);
            value.failure_code = static_cast<std::uint32_t> (source.failure_code ()) - 1;
            return value;
        }
        case pb::ServiceRecord::kRelocationCutover: {
            const auto &source = record.relocation_cutover ();
            auto value = read_relocation_identity<relocation_cutover_t> (source);
            value.boundary_record_count = source.boundary_record_count ();
            value.boundary_checksum_crc32c = source.boundary_checksum_crc32c ();
            return value;
        }
        case pb::ServiceRecord::kRelocationData: {
            const auto &source = record.relocation_data ();
            auto value = read_relocation_identity<relocation_data_t> (source);
            value.record = read_frozen_service_record (source.record (), {}, nullptr, payload);
            return value;
        }
        case pb::ServiceRecord::kRelocationState: {
            const auto &source = record.relocation_state ();
            auto value = read_relocation_identity<relocation_state_t> (source);
            value.chunk_ordinal = source.chunk_ordinal ();
            value.chunk_data = bytes_from_record (source.chunk_data ());
            return value;
        }
        default:
            throw service_wire_error_t ("expected relocation control");
    }
}

relocation_control_t decode_relocation_service_reply (std::span<const std::uint8_t> head,
                                                       std::size_t frame_count)
{
    pb::ServiceRecord record;
    if (!parse_service_record_head (head, record)
        || (!record.has_relocation_ready () && !record.has_relocation_failed ()))
        throw service_wire_error_t ("expected relocation prepare reply");
    validate_service_record (record, frame_count);
    return relocation_service_record (record);
}

std::vector<std::uint8_t>
encode_route_mesh_admission (command kind, const mesh::service_node_descriptor_t &descriptor)
{
    validate_admission_kind (kind);
    pb::ServiceRecord record;
    pb::ServiceAdmission *admission;
    if (kind == command::hello) {
        auto &hello = *record.mutable_hello ();
        hello.set_wire_major (service_wire::CONSTANTS.wireMajor);
        admission = hello.mutable_admission ();
    } else if (kind == command::admit) {
        admission = record.mutable_admit ()->mutable_admission ();
    } else {
        admission = record.mutable_update ()->mutable_admission ();
    }
    auto &route = *admission->mutable_case_1 ()->mutable_route_mesh ();
    route.set_mesh_name (descriptor.mesh_name);
    route.set_security_identity (descriptor.security_identity);
    route.set_lifecycle_generation (descriptor.lifecycle_generation);
    route.set_descriptor_revision (descriptor.descriptor_revision);
    route.set_advertised_endpoint (descriptor.advertised_endpoint);
    auto &channels = *route.mutable_channels ();
    for (const auto &channel : descriptor.channels) {
        auto &entry = *channels.add_items ();
        entry.set_channel_name (channel.name);
        entry.set_weight (channel.weight);
    }

    auto &extension = *route.mutable_extension ();
    extension.set_runtime_state (protobuf_runtime_states[runtime_state_wire (descriptor.state)]);
    extension.set_application_version (descriptor.application_version);
    auto &spot_types = *extension.mutable_spot_types ();
    for (const auto &type : descriptor.spot_types)
        spot_types.add_items (type);
    auto &capabilities = *extension.mutable_stateful_capabilities ();
    for (const auto &capability : descriptor.stateful_capabilities) {
        auto &entry = *capabilities.add_items ();
        entry.set_object_kind (static_cast<pb::StatefulObjectKind> (capability.kind));
        entry.set_type (capability.type);
        entry.set_relocation_policy (static_cast<pb::RelocationPolicyKind> (capability.policy));
    }
    if (descriptor.maintenance_wave)
        extension.set_maintenance_wave (*descriptor.maintenance_wave);
    auto &protocol_capabilities = *extension.mutable_protocol_capabilities ();
    for (const auto &capability : descriptor.protocol_capabilities)
        protocol_capabilities.add_items (capability);
    extension.set_object_role (
      static_cast<pb::ObjectRole> (static_cast<int> (descriptor.object_role) + pb::OBJECT_ROLE_NONE));
    extension.set_placement_weight (descriptor.placement_weight);
    extension.set_active_capacity_limit (descriptor.active_capacity_limit);
    extension.set_pending_capacity_limit (descriptor.pending_capacity_limit);
    extension.set_active_capacity_used (descriptor.active_capacity_used);
    extension.set_pending_capacity_used (descriptor.pending_capacity_used);
    return serialize_service_record (record);
}

mesh::service_node_descriptor_t
route_mesh_descriptor (const pb::ServiceRecord &record, std::vector<std::uint8_t> source_routing_id)
{
    const auto &admission = record.has_hello () ? record.hello ().admission ()
                            : record.has_admit () ? record.admit ().admission ()
                                                  : record.update ().admission ();
    if (!admission.has_case_1 ())
        throw service_wire_error_t ("admission is not RouteMesh topology");
    const auto &route = admission.case_1 ().route_mesh ();
    const auto &extension = route.extension ();
    mesh::service_node_descriptor_t result;
    result.node_routing_id = std::move (source_routing_id);
    result.mesh_name = route.mesh_name ();
    result.security_identity = route.security_identity ();
    result.lifecycle_generation = route.lifecycle_generation ();
    result.descriptor_revision = route.descriptor_revision ();
    result.advertised_endpoint = transport::normalize_endpoint (route.advertised_endpoint ());
    result.channels.reserve (route.channels ().items_size ());
    for (const auto &channel : route.channels ().items ())
        result.channels.push_back ({channel.channel_name (), static_cast<int> (channel.weight ())});
    result.state = runtime_state_from_wire (
      static_cast<std::uint8_t> (extension.runtime_state () - pb::RUNTIME_STATE_PREPARING));
    result.application_version = extension.application_version ();
    result.spot_types.assign (extension.spot_types ().items ().begin (),
                              extension.spot_types ().items ().end ());
    for (const auto &capability : extension.stateful_capabilities ().items ()) {
        result.stateful_capabilities.push_back ({
          static_cast<mesh::service_stateful_kind_t> (capability.object_kind ()), capability.type (),
          static_cast<maintenance_policy_kind_t> (capability.relocation_policy ())});
    }
    if (extension.has_maintenance_wave ())
        result.maintenance_wave = extension.maintenance_wave ();
    result.protocol_capabilities.assign (extension.protocol_capabilities ().items ().begin (),
                                          extension.protocol_capabilities ().items ().end ());
    result.object_role = static_cast<mesh::service_object_role_t> (
      extension.object_role () - pb::OBJECT_ROLE_NONE);
    result.placement_weight = static_cast<int> (extension.placement_weight ());
    result.active_capacity_limit = extension.active_capacity_limit ();
    result.pending_capacity_limit = extension.pending_capacity_limit ();
    result.active_capacity_used = extension.active_capacity_used ();
    result.pending_capacity_used = extension.pending_capacity_used ();
    return result;
}

mesh::service_node_descriptor_t
decode_route_mesh_admission (std::span<const std::uint8_t> bytes,
                             command expected_kind,
                             std::vector<std::uint8_t> source_routing_id)
{
    validate_admission_kind (expected_kind);
    pb::ServiceRecord record;
    if (!parse_service_record_head (bytes, record)
        || static_cast<command> (record.command_case ()) != expected_kind)
        throw service_wire_error_t ("unexpected RouteMesh admission command");
    validate_service_record (record, 1);
    return route_mesh_descriptor (record, std::move (source_routing_id));
}

std::vector<std::uint8_t>
encode_client_server_client_admission (command kind,
                                       const client_server_client_admission_t &admission)
{
    if (kind != command::hello)
        throw service_wire_error_t ("expected ClientServer HELLO");
    pb::ServiceRecord record;
    auto &hello = *record.mutable_hello ();
    hello.set_wire_major (service_wire::CONSTANTS.wireMajor);
    auto &client = *hello.mutable_admission ()->mutable_case_2 ()->mutable_client_server ()
                      ->mutable_case_1 ();
    client.set_channel_name (admission.channel_name);
    client.set_direction (pb::CLIENT_SERVER_DIRECTION_CLIENT_TO_SERVER);
    client.set_security_identity (admission.security_identity);
    client.set_normalized_effective_max_message_bytes (admission.effective_max_message_bytes);
    return serialize_service_record (record);
}

client_server_client_admission_t client_server_hello (const pb::ServiceRecord &record)
{
    const auto &admission = client_server_admission (record.hello ().admission ());
    if (!admission.has_case_1 ())
        throw service_wire_error_t ("expected ClientServer client descriptor");
    const auto &client = admission.case_1 ();
    return {client.channel_name (), client.security_identity (),
            client.normalized_effective_max_message_bytes ()};
}

client_server_client_admission_t
decode_client_server_client_admission (std::span<const std::uint8_t> bytes, command expected_kind)
{
    return client_server_hello (read_service_control (bytes, expected_kind));
}

std::vector<std::uint8_t>
encode_client_server_server_admission (command kind,
                                       const client_server_server_admission_t &admission)
{
    pb::ServiceRecord record;
    pb::ServiceAdmission *body;
    if (kind == command::admit)
        body = record.mutable_admit ()->mutable_admission ();
    else if (kind == command::update)
        body = record.mutable_update ()->mutable_admission ();
    else
        throw service_wire_error_t ("expected ClientServer ADMIT or UPDATE");
    auto &server = *body->mutable_case_2 ()->mutable_client_server ()->mutable_case_2 ();
    server.set_channel_name (admission.channel_name);
    server.set_direction (pb::CLIENT_SERVER_DIRECTION_CLIENT_TO_SERVER);
    server.set_server_rid (admission.server_routing_id.data (), admission.server_routing_id.size ());
    server.set_lifecycle_generation (admission.lifecycle_generation);
    server.set_descriptor_revision (admission.descriptor_revision);
    server.set_weight (admission.weight);
    server.set_runtime_state (protobuf_runtime_states[runtime_state_wire (admission.state)]);
    server.set_security_identity (admission.security_identity);
    server.set_normalized_effective_max_message_bytes (admission.effective_max_message_bytes);
    server.set_advertised_endpoint (admission.advertised_endpoint);
    return serialize_service_record (record);
}

client_server_server_admission_t client_server_descriptor (const pb::ServiceRecord &record)
{
    const auto &body = record.has_admit () ? record.admit ().admission ()
                                          : record.update ().admission ();
    const auto &admission = client_server_admission (body);
    if (!admission.has_case_2 ())
        throw service_wire_error_t ("expected ClientServer server descriptor");
    const auto &server = admission.case_2 ();
    return {server.channel_name (),
            {server.server_rid ().begin (), server.server_rid ().end ()},
            server.lifecycle_generation (),
            server.descriptor_revision (),
            server.weight (),
            descriptor_runtime_states[std::ranges::find (protobuf_runtime_states, server.runtime_state ())
                                      - protobuf_runtime_states.begin ()],
            server.security_identity (),
            server.normalized_effective_max_message_bytes (),
            transport::normalize_endpoint (server.advertised_endpoint ())};
}

client_server_server_admission_t
decode_client_server_server_admission (std::span<const std::uint8_t> bytes, command expected_kind)
{
    return client_server_descriptor (read_service_control (bytes, expected_kind));
}

std::vector<std::uint8_t> encode_service_reject (pb::RejectReason reason)
{
    pb::ServiceRecord record;
    record.mutable_reject ()->set_reason (reason);
    return serialize_service_record (record);
}

std::vector<std::uint8_t> encode_liveness (command kind, std::uint64_t probe_id)
{
    pb::ServiceRecord record;
    if (kind == command::livenessProbe)
        record.mutable_liveness_probe ()->set_probe_id (probe_id);
    else if (kind == command::livenessAck)
        record.mutable_liveness_ack ()->set_probe_id (probe_id);
    else
        throw service_wire_error_t ("expected service liveness command");
    return serialize_service_record (record);
}

liveness_record_t service_liveness (const pb::ServiceRecord &record)
{
    if (record.has_liveness_probe ())
        return {command::livenessProbe, record.liveness_probe ().probe_id ()};
    if (record.has_liveness_ack ())
        return {command::livenessAck, record.liveness_ack ().probe_id ()};
    throw service_wire_error_t ("expected service liveness command");
}

liveness_record_t decode_liveness (std::span<const std::uint8_t> head)
{
    pb::ServiceRecord record;
    if (!parse_service_record_head (head, record))
        throw service_wire_error_t ("invalid service liveness command");
    validate_service_record (record, 1);
    return service_liveness (record);
}

std::vector<std::uint8_t> encode_reject (std::uint32_t reason)
{
    return encode_service_reject (static_cast<pb::RejectReason> (reason + 1));
}

std::uint32_t decode_reject (std::span<const std::uint8_t> bytes)
{
    const auto record = read_service_control (bytes, command::reject);
    return static_cast<std::uint32_t> (record.reject ().reason ()) - 1;
}

template <typename Buffer>
Buffer encode_reply_header_into (std::uint64_t correlation,
                                 std::uint32_t terminal_result,
                                 std::uint32_t failure_code)
{
    if (correlation == 0) {
        throw service_wire_error_t ("reply correlation must be nonzero");
    }
    if (!valid_terminal_failure (terminal_result,
                                 static_cast<framework_error_code> (failure_code))) {
        throw service_wire_error_t ("invalid reply terminal fields: terminal="
                                    + std::to_string (terminal_result)
                                    + ", failure=" + std::to_string (failure_code));
    }
    auto result = allocate_wire_buffer<Buffer> (reply_header_t::encoded_size);
    result.insert (result.end (),
                   {magic[0], magic[1], wire_major, static_cast<std::uint8_t> (command::reply), 0});
    append_u64 (result, correlation);
    append_u32 (result, terminal_result);
    append_u32 (result, failure_code);
    return result;
}

std::vector<std::uint8_t> encode_reply_header (std::uint64_t correlation,
                                               std::uint32_t terminal_result,
                                               std::uint32_t failure_code)
{
    return encode_reply_header_into<std::vector<std::uint8_t>> (correlation, terminal_result,
                                                                failure_code);
}

zlink::message_t encode_reply_header_message (std::uint64_t correlation,
                                              std::uint32_t terminal_result,
                                              std::uint32_t failure_code)
{
    return encode_reply_header_into<native_wire_writer_t> (correlation, terminal_result,
                                                           failure_code)
      .take ();
}

reply_header_t decode_reply_header (std::span<const std::uint8_t> bytes)
{
    const auto header = decode_header (bytes);
    if (header.kind != command::reply || header.flags != 0
        || bytes.size () < reply_header_t::encoded_size) {
        throw service_wire_error_t ("invalid reply header");
    }
    //  service-wire-v1.schema.json: reply(20).tail -> `request-specific-tail`,
    //  a conditional-union with NO `bodyLengthType`, so any inline tail bytes
    //  for the selected case (keyed on the original operation kind, which is
    //  not recoverable from this generic header) follow immediately after
    //  failureCode. This generic decoder therefore only requires AT LEAST
    //  the fixed 16-byte body; trailing bytes belong to the tail and are
    //  validated by the operation-specific reply decoder, matching
    //  Node/.NET's decodeReplyHeader semantics.
    std::size_t offset = prefix_size;
    const auto correlation = read_u64 (bytes, offset);
    const auto terminal = read_u32 (bytes, offset);
    const auto failure = read_u32 (bytes, offset);
    if (correlation == 0
        || !valid_terminal_failure (terminal, static_cast<framework_error_code> (failure))) {
        throw service_wire_error_t (
          "invalid reply terminal fields: correlation=" + std::to_string (correlation)
          + ", terminal=" + std::to_string (terminal) + ", failure=" + std::to_string (failure));
    }
    return {correlation, terminal, failure};
}

std::vector<std::uint8_t> encode_stream_bind_reply (std::uint64_t correlation,
                                                    std::uint32_t terminal_result,
                                                    std::uint32_t failure_code,
                                                    std::optional<stream_bind_reply_tail_t> binding)
{
    auto bytes = encode_reply_header (correlation, terminal_result, failure_code);
    if (terminal_result == 0) {
        if (!binding || binding->rejection_message || binding->binding_generation == 0
            || binding->authority_owner_generation == 0)
            throw service_wire_error_t ("stream bind success requires accepted binding fence");
        append_u64 (bytes, binding->binding_generation);
        append_u64 (bytes, binding->authority_owner_generation);
    } else if (terminal_result == static_cast<std::uint32_t> (request_terminal_result::rejected)) {
        if (!binding || !binding->rejection_message || binding->binding_generation != 0
            || binding->authority_owner_generation != 0)
            throw service_wire_error_t ("stream bind rejection requires a content message");
        append_text16 (bytes, *binding->rejection_message, "stream bind rejection message",
                       0xffffu);
    } else if (binding) {
        throw service_wire_error_t ("stream bind failure cannot contain a success tail");
    }
    return bytes;
}

stream_bind_reply_t decode_stream_bind_reply (std::span<const std::uint8_t> bytes)
{
    stream_bind_reply_t reply{decode_reply_header (bytes), std::nullopt};
    std::size_t offset = reply_header_t::encoded_size;
    if (reply.header.terminal_result == 0) {
        const auto generation = read_u64 (bytes, offset);
        const auto authority = read_u64 (bytes, offset);
        if (generation == 0 || authority == 0)
            throw service_wire_error_t ("stream bind success fence must be nonzero");
        reply.binding = stream_bind_reply_tail_t{generation, authority};
    } else if (reply.header.terminal_result
               == static_cast<std::uint32_t> (request_terminal_result::rejected)) {
        reply.binding = stream_bind_reply_tail_t{
          0, 0, read_text16 (bytes, offset, "stream bind rejection message", 0xffffu)};
    }
    if (offset != bytes.size ())
        throw service_wire_error_t ("stream bind reply has unexpected tail bytes");
    return reply;
}

std::vector<std::uint8_t> encode_user_spot_create_reply (std::uint64_t correlation,
                                                         std::uint32_t terminal_result,
                                                         std::uint32_t failure_code,
                                                         user_spot_create_result_t result,
                                                         const std::string &spot_id,
                                                         std::uint64_t object_generation)
{
    auto bytes = encode_reply_header (correlation, terminal_result, failure_code);
    if (terminal_result != 0) {
        return bytes;
    }
    const auto result_value = static_cast<std::uint8_t> (result);
    if (result_value < static_cast<std::uint8_t> (user_spot_create_result_t::existing)
        || result_value > static_cast<std::uint8_t> (user_spot_create_result_t::rejected)
        || object_generation == 0) {
        throw service_wire_error_t ("invalid User Spot create success reply");
    }
    bytes.push_back (result_value);
    append_text8 (bytes, spot_id, "spot ID");
    append_u64 (bytes, object_generation);
    return bytes;
}

user_spot_create_reply_t decode_user_spot_create_reply (std::span<const std::uint8_t> bytes)
{
    if (bytes.size () < prefix_size + 16) {
        throw service_wire_error_t ("truncated User Spot create reply");
    }
    const auto header = decode_reply_header (bytes.first (prefix_size + 16));
    user_spot_create_reply_t reply;
    reply.header = header;
    if (header.terminal_result != 0) {
        if (bytes.size () != prefix_size + 16) {
            throw service_wire_error_t ("failed User Spot create reply has a tail");
        }
        return reply;
    }
    std::size_t offset = prefix_size + 16;
    if (offset >= bytes.size ()
        || bytes[offset] < static_cast<std::uint8_t> (user_spot_create_result_t::existing)
        || bytes[offset] > static_cast<std::uint8_t> (user_spot_create_result_t::rejected)) {
        throw service_wire_error_t ("invalid User Spot create result");
    }
    reply.result = static_cast<user_spot_create_result_t> (bytes[offset++]);
    reply.spot_id = read_text8 (bytes, offset, "spot ID");
    reply.object_generation = read_u64 (bytes, offset);
    if (reply.object_generation == 0 || offset != bytes.size ()) {
        throw service_wire_error_t ("invalid User Spot create success reply");
    }
    return reply;
}

std::vector<std::uint8_t>
encode_actor_create_reply (std::uint64_t correlation,
                           std::uint32_t terminal_result,
                           std::uint32_t failure_code,
                           actor_create_result_t result,
                           const std::vector<std::uint8_t> &node_routing_id,
                           const std::string &actor_id,
                           std::uint64_t object_generation)
{
    auto bytes = encode_reply_header (correlation, terminal_result, failure_code);
    if (terminal_result != 0)
        return bytes;
    const auto encoded = static_cast<std::uint8_t> (result);
    if (encoded < static_cast<std::uint8_t> (actor_create_result_t::existing)
        || encoded > static_cast<std::uint8_t> (actor_create_result_t::rejected))
        throw service_wire_error_t ("invalid Actor create result");
    std::vector<std::uint8_t> selected;
    if (result != actor_create_result_t::rejected) {
        if (node_routing_id.empty () || actor_id.empty () || object_generation == 0)
            throw service_wire_error_t ("invalid Actor create success reply");
        append_bytes8 (selected, node_routing_id, "Actor node RID");
        append_text8 (selected, actor_id, "actor ID");
        append_u64 (selected, object_generation);
    }
    bytes.push_back (encoded);
    append_u16 (bytes, static_cast<std::uint16_t> (selected.size ()));
    bytes.insert (bytes.end (), selected.begin (), selected.end ());
    return bytes;
}

actor_create_reply_t decode_actor_create_reply (std::span<const std::uint8_t> bytes)
{
    if (bytes.size () < prefix_size + 16)
        throw service_wire_error_t ("truncated Actor create reply");
    actor_create_reply_t reply;
    reply.header = decode_reply_header (bytes.first (prefix_size + 16));
    if (reply.header.terminal_result != 0) {
        if (bytes.size () != prefix_size + 16)
            throw service_wire_error_t ("failed Actor create reply has a tail");
        return reply;
    }
    std::size_t offset = prefix_size + 16;
    if (offset >= bytes.size ()
        || bytes[offset] < static_cast<std::uint8_t> (actor_create_result_t::existing)
        || bytes[offset] > static_cast<std::uint8_t> (actor_create_result_t::rejected))
        throw service_wire_error_t ("invalid Actor create result");
    reply.result = static_cast<actor_create_result_t> (bytes[offset++]);
    const auto selected_length = read_u16 (bytes, offset);
    if (bytes.size () - offset < selected_length)
        throw service_wire_error_t ("truncated Actor create selected body");
    const auto selected = bytes.subspan (offset, selected_length);
    offset += selected_length;
    if (offset != bytes.size ())
        throw service_wire_error_t ("Actor create reply has trailing bytes");
    std::size_t selected_offset = 0;
    if (reply.result != actor_create_result_t::rejected) {
        reply.node_routing_id = read_bytes8 (selected, selected_offset, "Actor node RID");
        reply.actor_id = read_text8 (selected, selected_offset, "actor ID");
        reply.object_generation = read_u64 (selected, selected_offset);
        if (reply.node_routing_id.empty () || reply.actor_id.empty ()
            || reply.object_generation == 0)
            throw service_wire_error_t ("invalid Actor create success reply");
    }
    if (selected_offset != selected.size ())
        throw service_wire_error_t ("Actor create selected body has trailing bytes");
    return reply;
}

std::vector<std::uint8_t> encode_user_spot_close_reply (std::uint64_t correlation,
                                                        std::uint32_t terminal_result,
                                                        std::uint32_t failure_code,
                                                        bool closed)
{
    auto bytes = encode_reply_header (correlation, terminal_result, failure_code);
    if (terminal_result == 0) {
        bytes.push_back (closed ? 1 : 0);
    }
    return bytes;
}

user_spot_close_reply_t decode_user_spot_close_reply (std::span<const std::uint8_t> bytes)
{
    if (bytes.size () < prefix_size + 16) {
        throw service_wire_error_t ("truncated User Spot close reply");
    }
    const auto header = decode_reply_header (bytes.first (prefix_size + 16));
    user_spot_close_reply_t reply;
    reply.header = header;
    if (header.terminal_result != 0) {
        if (bytes.size () != prefix_size + 16) {
            throw service_wire_error_t ("failed User Spot close reply has a tail");
        }
        return reply;
    }
    if (bytes.size () != prefix_size + 17 || (bytes.back () != 0 && bytes.back () != 1)) {
        throw service_wire_error_t ("invalid User Spot close success reply");
    }
    reply.closed = bytes.back () == 1;
    return reply;
}

std::vector<std::uint8_t>
encode_actor_join_reply (std::uint64_t correlation,
                         std::uint32_t terminal_result,
                         std::uint32_t failure_code,
                         actor_join_result_t join_result,
                         const std::optional<actor_join_reply_spot_ref_t> &spot,
                         std::uint64_t membership_epoch,
                         std::uint32_t receive_chunk_limit_bytes)
{
    auto bytes = encode_reply_header (correlation, terminal_result, failure_code);
    if (terminal_result != 0) {
        return bytes;
    }
    if (join_result == actor_join_result_t::accepted) {
        if (!spot || spot->object_generation == 0) {
            throw service_wire_error_t ("accepted Actor join reply requires a Spot ref");
        }
        if (membership_epoch == 0) {
            throw service_wire_error_t ("accepted Actor join reply requires a nonzero membership "
                                        "epoch");
        }
        if (receive_chunk_limit_bytes > relocationChunkBytes) {
            throw service_wire_error_t ("Actor join receiveChunkLimitBytes exceeds the relocation "
                                        "chunk bound");
        }
        std::vector<std::uint8_t> body;
        append_text8 (body, spot->spot_id, "Actor join Spot ID");
        append_u64 (body, spot->object_generation);
        append_u64 (body, membership_epoch);
        append_u32 (body, receive_chunk_limit_bytes);
        append_u32 (bytes, 0);
        append_u16 (bytes, static_cast<std::uint16_t> (body.size ()));
        bytes.insert (bytes.end (), body.begin (), body.end ());
    } else if (join_result == actor_join_result_t::rejected) {
        std::vector<std::uint8_t> optional_body;
        if (spot) {
            if (spot->object_generation == 0) {
                throw service_wire_error_t ("Actor join Spot ref requires a nonzero generation");
            }
            std::vector<std::uint8_t> spot_body;
            append_text8 (spot_body, spot->spot_id, "Actor join Spot ID");
            append_u64 (spot_body, spot->object_generation);
            optional_body.push_back (1);
            append_u16 (optional_body, static_cast<std::uint16_t> (spot_body.size ()));
            optional_body.insert (optional_body.end (), spot_body.begin (), spot_body.end ());
        } else {
            optional_body.push_back (0);
            append_u16 (optional_body, 0);
        }
        append_u32 (bytes, 1);
        append_u16 (bytes, static_cast<std::uint16_t> (optional_body.size ()));
        bytes.insert (bytes.end (), optional_body.begin (), optional_body.end ());
    } else {
        throw service_wire_error_t ("invalid Actor join result");
    }
    return bytes;
}

actor_join_reply_tail_t decode_actor_join_reply (std::span<const std::uint8_t> bytes)
{
    if (bytes.size () < prefix_size + 16) {
        throw service_wire_error_t ("truncated Actor join reply");
    }
    actor_join_reply_tail_t reply;
    reply.header = decode_reply_header (bytes.first (prefix_size + 16));
    if (reply.header.terminal_result != 0) {
        if (bytes.size () != prefix_size + 16) {
            throw service_wire_error_t ("failed Actor join reply has a tail");
        }
        return reply;
    }
    std::size_t offset = prefix_size + 16;
    if (bytes.size () - offset < 6) {
        throw service_wire_error_t ("truncated Actor join reply tail");
    }
    const auto join_result_value = read_u32 (bytes, offset);
    const auto body_length = read_u16 (bytes, offset);
    if (bytes.size () - offset < body_length) {
        throw service_wire_error_t ("truncated Actor join reply body");
    }
    const auto body_end = offset + body_length;
    if (join_result_value == 0) {
        reply.join_result = actor_join_result_t::accepted;
        actor_join_reply_spot_ref_t spot;
        spot.spot_id = read_text8 (bytes, offset, "Actor join Spot ID");
        spot.object_generation = read_u64 (bytes, offset);
        if (spot.object_generation == 0) {
            throw service_wire_error_t ("invalid Actor join Spot generation");
        }
        if (offset > body_end || body_end - offset < 8) {
            throw service_wire_error_t ("truncated Actor join membership epoch");
        }
        reply.membership_epoch = read_u64 (bytes, offset);
        if (reply.membership_epoch == 0) {
            throw service_wire_error_t ("invalid Actor join membership epoch");
        }
        if (body_end - offset != 4) {
            throw service_wire_error_t ("invalid Actor join reply body length");
        }
        reply.receive_chunk_limit_bytes = read_u32 (bytes, offset);
        if (reply.receive_chunk_limit_bytes > relocationChunkBytes) {
            throw service_wire_error_t ("Actor join receiveChunkLimitBytes exceeds the relocation "
                                        "chunk bound");
        }
        reply.spot = spot;
    } else if (join_result_value == 1) {
        reply.join_result = actor_join_result_t::rejected;
        if (body_end - offset < 1) {
            throw service_wire_error_t ("truncated Actor join optional Spot discriminant");
        }
        const auto has_spot = bytes[offset++];
        if (has_spot != 0 && has_spot != 1) {
            throw service_wire_error_t ("invalid Actor join optional Spot discriminant");
        }
        if (body_end - offset < 2) {
            throw service_wire_error_t ("truncated Actor join optional Spot length");
        }
        const auto optional_length = read_u16 (bytes, offset);
        const auto optional_end = offset + optional_length;
        if (optional_end > body_end) {
            throw service_wire_error_t ("truncated Actor join optional Spot body");
        }
        if (has_spot == 1) {
            actor_join_reply_spot_ref_t spot;
            spot.spot_id = read_text8 (bytes, offset, "Actor join Spot ID");
            spot.object_generation = read_u64 (bytes, offset);
            if (spot.object_generation == 0) {
                throw service_wire_error_t ("invalid Actor join Spot generation");
            }
            reply.spot = spot;
        }
        if (offset != optional_end) {
            throw service_wire_error_t ("invalid Actor join optional Spot body length");
        }
        if (optional_end != body_end) {
            throw service_wire_error_t ("invalid Actor join reply body length");
        }
    } else {
        throw service_wire_error_t ("invalid Actor join result discriminant");
    }
    if (offset != bytes.size ()) {
        throw service_wire_error_t ("Actor join reply has trailing bytes");
    }
    return reply;
}


} // namespace zlink::framework::runtime::protocol

namespace zlink::framework::runtime::mesh
{
std::string_view route_mesh_required_capability () noexcept
{
    return protocol::service_wire::CONSTANTS.requiredCapability;
}
} // namespace zlink::framework::runtime::mesh
