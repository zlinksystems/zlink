/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/protocol/instance_spot_service_record.hpp"
#include "runtime/protocol/relocation_stream_record.hpp"

#include "runtime/transport/endpoint_notation.hpp"
#include "runtime/diagnostics/flow_context.hpp"

#include "service_wire_validator.generated.hpp"
#include "runtime/protocol/service_enum_mapping.hpp"

#include <zlink/framework/detail/utf8.hpp>

#include <google/protobuf/arena.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/wire_format_lite.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <limits>
#include <string_view>
#include <type_traits>

// windows.h defines GetMessage as a macro, which renames protobuf's Reflection::GetMessage.
#ifdef GetMessage
#undef GetMessage
#endif

namespace zlink::framework::runtime::protocol
{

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
    native_wire_writer_t (std::size_t size, const zlink::message_t &head) :
        _message (allocate_record (record_kind_t::service, head.size (), size))
    {
        const auto fields = _message.bytes ().subspan (record_prefix_size);
        if (head.size () != 0)
            std::memcpy (fields.data (), head.data (), head.size ());
        _remaining = {reinterpret_cast<std::uint8_t *> (fields.data () + head.size ()), size};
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

template <typename Buffer> void append_u64 (Buffer &bytes, std::uint64_t value)
{
    for (std::size_t index = 0; index < 8; ++index) {
        bytes.push_back (static_cast<std::uint8_t> ((value >> ((7 - index) * 8)) & 0xffu));
    }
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
    if (value.empty () || value.size () > service_wire::BOUNDS.shortTextBytes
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
    if (value.empty () || value.size () > service_wire::BOUNDS.ridBytes) {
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

void validate_admission_kind (service_command_t kind)
{
    if (kind != service_command_t::kHello && kind != service_command_t::kAdmit
        && kind != service_command_t::kUpdate) {
        throw service_wire_error_t ("command is not a RouteMesh admission record");
    }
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

void validate_session_relocation_sender (const session_relocation_route_t &record)
{
    switch (record.route.action) {
        case session_relocation_route_action_t::commit:
            if (record.sender_role == pb::RELOCATION_ROLE_TARGET)
                return;
            break;
        case session_relocation_route_action_t::abort:
            if (record.sender_role == pb::RELOCATION_ROLE_SOURCE)
                return;
            break;
    }
    throw service_wire_error_t ("Session relocation route action does not match its sender role");
}
} // namespace

std::vector<std::byte>
encode_relocation_completion_reply (const reply_relay_t &relay,
                                    const std::optional<application_payload_t> &reply)
{
    return encode_relocation_completion_frames (
      encode_reply_relay_service_record (relay, reply ? &*reply : nullptr));
}

std::vector<std::byte>
encode_relocation_completion_frames (const std::vector<std::vector<std::uint8_t>> &frames)
{
    std::vector<std::uint8_t> result;
    append_u32 (result, static_cast<std::uint32_t> (frames.size ()));
    const auto append_part = [&] (const std::vector<std::uint8_t> &part) {
        if (part.size () > std::numeric_limits<std::uint32_t>::max ())
            throw service_wire_error_t ("Relocation completion reply part exceeds u32");
        append_u32 (result, static_cast<std::uint32_t> (part.size ()));
        result.insert (result.end (), part.begin (), part.end ());
    };
    for (const auto &part : frames)
        append_part (part);
    const auto bytes = std::as_bytes (std::span (result));
    return {bytes.begin (), bytes.end ()};
}

namespace
{
std::vector<std::span<const std::uint8_t>>
read_completion_parts (std::span<const std::byte> bytes, service::v1::ServiceRecord &record)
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
    std::vector<std::span<const std::uint8_t>> frames;
    frames.reserve (parts);
    for (std::uint32_t i = 0; i < parts; ++i)
        frames.push_back (read_part ());
    if (offset != input.size ())
        throw service_wire_error_t ("Relocation completion reply has trailing bytes");
    if (!parse_service_record_head (frames.front (), record) || !record.has_reply_relay ()
        || !record.reply_relay ().context ().has_case_2 ())
        throw service_wire_error_t ("Expected a relocation completion ReplyRelay record");
    validate_service_record (record,
                             parts == 2 ? std::optional{frames.back ().size ()} : std::nullopt);
    return frames;
}
}

std::vector<std::vector<std::uint8_t>>
read_relocation_completion_frames (std::span<const std::byte> bytes)
{
    service::v1::ServiceRecord record;
    const auto parts = read_completion_parts (bytes, record);
    std::vector<std::vector<std::uint8_t>> frames;
    frames.reserve (parts.size ());
    for (const auto part : parts)
        frames.emplace_back (part.begin (), part.end ());
    return frames;
}

std::pair<reply_relay_t, std::optional<application_payload_t>>
decode_relocation_completion_reply (std::span<const std::byte> bytes)
{
    service::v1::ServiceRecord record;
    const auto frames = read_completion_parts (bytes, record);
    const auto &wire = record.reply_relay ();
    auto relay = read_reply_relay (wire);
    std::optional<application_payload_t> reply;
    if (frames.size () == 2) {
        const auto &descriptor = wire.payload_descriptor ();
        reply.emplace (descriptor.packet_name (), descriptor.content_type (),
                       std::vector<std::uint8_t> (frames.back ().begin (), frames.back ().end ()));
    }
    return {std::move (relay), std::move (reply)};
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

void validate_frozen_application_capture (const frozen_application_record_t &record)
{
    using kind = frozen_record_kind_t;
    switch (record.kind) {
        case kind::spot_send:
        case kind::spot_request:
            if (std::holds_alternative<frozen_spot_application_body_t> (record.body))
                return;
            break;
        case kind::actor_send:
        case kind::actor_request:
            if (std::holds_alternative<frozen_actor_application_body_t> (record.body))
                return;
            break;
        case kind::instance_spot_activation:
            if (const auto *body =
                  std::get_if<frozen_instance_spot_application_body_t> (&record.body)) {
                if (body->request
                    != (record.operation_kind != service::v1::MESH_OPERATION_KIND_UNSPECIFIED))
                    throw service_wire_error_t (
                      "typed Instance activation does not match its operation");
                return;
            }
            break;
        case kind::spot_multicast:
            if (std::holds_alternative<frozen_spot_multicast_body_t> (record.body))
                return;
            break;
        default:
            break;
    }
    throw service_wire_error_t ("typed frozen application body does not match its record kind");
}

frozen_record_t summarize_frozen_application_record (frozen_application_record_t record)
{
    validate_frozen_application_capture (record);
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
    if (const auto *body = std::get_if<frozen_spot_application_body_t> (&record.body)) {
        result.target = frozen_target_identity_t{
          relocation_object_kind_t::user_spot,  body->target.spot_id,
          body->target.object_generation,       body->target.target_node_routing_id,
          body->target.target_node_generation,  body->target.authority_owner_generation,
          body->expected_owner_lease_generation};
    } else if (const auto *body = std::get_if<frozen_actor_application_body_t> (&record.body)) {
        result.target = frozen_target_identity_t{
          relocation_object_kind_t::actor,     body->target.actor_id,
          body->target.object_generation,      body->target.target_node_routing_id,
          body->target.target_node_generation, body->target.authority_owner_generation,
          body->target.owner_lease_generation};
    } else if (auto *body = std::get_if<frozen_spot_multicast_body_t> (&record.body)) {
        result.channel_name = std::move (body->channel_name);
        result.topic = std::move (body->topic);
    } else {
        const auto &activation = std::get<frozen_instance_spot_application_body_t> (record.body);
        result.target = project_instance_target (activation.route.target);
        result.instance_route = activation.route;
    }
    result.instance_metadata = std::move (record.metadata);
    result.application =
      std::visit ([] (auto &body) { return std::move (body.application); }, record.body);
    return result;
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

instance_activation_recovery_t
decode_instance_activation_recovery (std::span<const std::uint8_t> bytes)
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

namespace
{
bool framework_multipart_profile (std::string_view packet, std::string_view content) noexcept
{
    return packet == service_wire::CONSTANTS.frameworkMultipartPacketName
           && content == service_wire::CONSTANTS.frameworkMultipartContentType;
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

const std::string &framework_multipart_packet_name_text ()
{
    static const std::string value (service_wire::CONSTANTS.frameworkMultipartPacketName);
    return value;
}

const std::string &framework_multipart_content_type_text ()
{
    static const std::string value (service_wire::CONSTANTS.frameworkMultipartContentType);
    return value;
}

const std::string &application_payload_t::packet_name () const noexcept
{
    return parts () || envelope_encoder () ? framework_multipart_packet_name_text ()
                                           : std::get<byte_payload_t> (_body).packet_name;
}

const std::string &application_payload_t::content_type () const noexcept
{
    return parts () || envelope_encoder () ? framework_multipart_content_type_text ()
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
        _body = byte_payload_t{framework_multipart_packet_name_text (),
                               framework_multipart_content_type_text (),
                               encode->encode_service_payload ()};
    }
}

application_payload_t application_payload_t::from_service_frame (std::string packet,
                                                                 std::string content,
                                                                 zlink::message_t frame)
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
template <typename Prepare, typename Consume, typename Accept = std::true_type>
bool read_application_parts_bytes (std::span<const std::uint8_t> encoded,
                                   Prepare prepare,
                                   Consume consume,
                                   Accept accept = {})
{
    if (encoded.size () < 4)
        throw service_wire_error_t ("framework multipart payload is truncated");
    std::size_t offset = 0;
    const auto count = read_u32 (encoded, offset);
    if constexpr (!std::is_same_v<Accept, std::true_type>) {
        if (!accept (count))
            return false;
    }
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
    return true;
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

std::optional<std::span<const std::uint8_t>> decode_application_frame (
  std::string_view packet, std::string_view content, std::span<const std::uint8_t> body)
{
    if (!framework_multipart_profile (packet, content))
        throw service_wire_error_t ("framework application payload profile is unsupported");
    std::span<const std::uint8_t> frame;
    const bool accepted = read_application_parts_bytes (
      body, [] (auto) {}, [&] (auto part) { frame = part; },
      [] (auto count) { return count == 1; });
    if (!accepted)
        return std::nullopt;
    return frame;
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
    if (left.packet_name () != right.packet_name ()
        || left.content_type () != right.content_type ())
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

std::vector<std::uint8_t> encode_application_payload (const application_payload_t &payload)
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
    if (body_size > service_wire::BOUNDS.uint32Max) {
        throw service_wire_error_t ("application payload envelope exceeds u32");
    }
    auto result = allocate_wire_buffer<std::vector<std::uint8_t>> (5 + body_size);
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

zlink::message_t encode_service_application_record (const application_payload_t &application,
                                                    const service_head_writer_t &write_head)
{
    if (const auto *encode = application.envelope_encoder ())
        return encode->encode_service_payload (write_head);
    const auto size = application_body_size (application);
    auto result = native_wire_writer_t (size, write_head (size));
    append_application_body (result, application);
    return std::move (result).take ();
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
    const auto *parts () const noexcept { return &messages; }
    const std::string &packet_name () const noexcept
    {
        return framework_multipart_packet_name_text ();
    }
    const std::string &content_type () const noexcept
    {
        return framework_multipart_content_type_text ();
    }
    std::span<const std::uint8_t> payload_view () const noexcept { return {}; }
};
} // namespace

zlink::message_t
encode_application_envelope_message (std::size_t header_size,
                                     const std::function<void (std::span<std::byte>)> &write_header,
                                     std::span<const std::byte> body,
                                     const service_head_writer_t &write_head)
{
    envelope_parts_t payload{{envelope_part_t{header_size, &write_header, {}},
                              envelope_part_t{body.size (), nullptr, body}}};
    const auto size = application_body_size (payload);
    auto frame =
      write_head ? native_wire_writer_t (size, write_head (size)) : native_wire_writer_t (size);
    append_application_body (frame, payload);
    return std::move (frame).take ();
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

std::pmr::vector<std::span<const std::byte>>
decode_service_multipart_views (std::span<const std::uint8_t> bytes,
                                std::pmr::memory_resource *resource)
{
    return decode_application_parts_bytes (
      bytes, [] (auto part) { return std::as_bytes (part); },
      std::pmr::polymorphic_allocator<std::span<const std::byte>>{resource});
}

namespace
{
template <typename Decode>
application_payload_t::multipart_t retain_application_parts (zlink::message_t &&bytes,
                                                             Decode decode)
{
    auto owner = retained_message_t::take (std::move (bytes));
    const auto source = record_octets (owner->bytes ());
    return decode (source, [&] (auto part) {
        return owner->slice (static_cast<std::size_t> (part.data () - source.data ()),
                             part.size ());
    });
}

} // namespace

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

std::size_t application_payload_hwm_bytes (std::string_view packet,
                                           std::string_view content,
                                           std::span<const std::uint8_t> bytes)
{
    return framework_multipart_profile (packet, content) ? service_multipart_hwm_bytes (bytes)
                                                         : bytes.size ();
}

std::size_t application_payload_hwm_bytes (const application_payload_t &payload)
{
    if (const auto *parts = payload.parts ())
        return parts->back ().size ();
    return application_payload_hwm_bytes (payload.packet_name (), payload.content_type (),
                                          payload.payload_view ());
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
    if (packet_name != framework_multipart_packet_name_text ()
        || content_type != framework_multipart_content_type_text ()) {
        return payload_length;
    }

    return service_multipart_hwm_bytes (application);
}

bool unsupported_service_hello_version (const service::v1::ServiceRecord &record) noexcept
{
    return record.has_hello ()
           && record.hello ().wire_major () != service_wire::CONSTANTS.wireMajor;
}

bool parse_service_record_head (std::span<const std::uint8_t> head,
                                service::v1::ServiceRecord &record)
{
    return head.size () <= std::numeric_limits<int>::max ()
           && record.ParseFromArray (head.data (), static_cast<int> (head.size ()))
           && record.command_case () != service::v1::ServiceRecord::COMMAND_NOT_SET;
}

bool service_record_has_payload (const service::v1::ServiceRecord &record)
{
    const auto &policy = service_record_command (record).payload_frame;
    if (policy != "optional")
        return policy == "required";
    switch (record.command_case ()) {
        case service_command_t::kReply:
            return record.reply ().has_payload_descriptor ();
        case service_command_t::kActorJoin:
            return record.actor_join ().has_payload_descriptor ();
        case service_command_t::kRelocationData:
            return saved_application_descriptor (record.relocation_data ().record ()) != nullptr;
        case service_command_t::kReplyRelay:
            return record.reply_relay ().has_payload_descriptor ();
        default:
            throw service_wire_error_t ("Unknown optional ServiceRecord payload policy");
    }
}

void retain_service_reply_fields (std::vector<zlink::message_t> &parts)
{
    record_view_t view;
    try {
        view = decode_record (parts, record_kind_t::service);
    }
    catch (const framework_exception_t &error) {
        throw service_wire_error_t (error.what ());
    }
    bool has_payload = !view.payload.empty ();
    if (!has_payload) {
        service::v1::ServiceRecord head;
        if (!parse_service_record_head (record_octets (view.head), head))
            throw service_wire_error_t ("Invalid ServiceRecord reply head");
        has_payload = service_record_has_payload (head);
    }
    retain_record_fields (parts, view, has_payload);
}

void validate_service_record (const service::v1::ServiceRecord &record,
                              std::optional<std::size_t> payload_bytes)
{
    service_wire::ValidatorContext context;
    context.payloadBytes = payload_bytes.value_or (0);
    if (const auto error = service_wire::validate (record, context))
        throw service_wire_validation_error_t (error->rule, error->field.view ());
}

namespace
{
namespace pb = service::v1;

} // namespace

const service_wire::command_info_t &service_record_command (const pb::ServiceRecord &record)
{
    static const auto by_case = [] {
        // Resolve the oneof fields by schema name; their discriminants are
        // protobuf implementation details.
        std::array<const service_wire::command_info_t *,
                   std::numeric_limits<std::uint8_t>::max () + 1>
          table{};
        const auto *descriptor = pb::ServiceRecord::descriptor ();
        for (const auto &info : service_wire::COMMANDS) {
            const auto *field = descriptor->FindFieldByName (std::string (info.field));
            if (!field || field->number () >= static_cast<int> (table.size ()))
                throw std::logic_error ("ServiceRecord command catalog is out of sync");
            table[field->number ()] = &info;
        }
        return table;
    }();
    const auto index = static_cast<std::size_t> (record.command_case ());
    if (index >= by_case.size () || !by_case[index])
        throw service_wire_error_t ("missing ServiceRecord command");
    return *by_case[index];
}

service_wire::command_transfer service_record_transfer (const pb::ServiceRecord &record,
                                                        const service_wire::command_info_t &info)
{
    using transfer = service_wire::command_transfer;
    if (info.transfer != transfer::operation_kind)
        return info.transfer;
    return record.instance_spot ().operation_kind () == pb::INSTANCE_OPERATION_KIND_REQUEST
             ? transfer::request
             : transfer::send;
}

void read_route_mesh_ingress (std::span<const std::uint8_t> head,
                              std::optional<std::size_t> payload_bytes,
                              bool has_reply_token,
                              route_mesh_ingress_t &ingress)
{
    auto &record = ingress.record;
    ingress.reply.reset ();
    if (!parse_service_record_head (head, record))
        throw service_wire_error_t ("expected RouteMesh ServiceRecord");
    const auto &info = service_record_command (record);
    const auto transfer = service_record_transfer (record, info);
    if (transfer == service_wire::command_transfer::request) {
        std::optional<std::uint64_t> correlation;
        if (info.transfer == service_wire::command_transfer::operation_kind) {
            correlation = record.instance_spot ().reply_route ().reply_route_id ();
        } else {
            const auto *reflection = record.GetReflection ();
            const auto *oneof = record.GetDescriptor ()->FindOneofByName ("command");
            const auto &request =
              reflection->GetMessage (record, reflection->GetOneofFieldDescriptor (record, oneof));
            if (const auto *field = request.GetDescriptor ()->FindFieldByName ("correlation"))
                correlation = request.GetReflection ()->GetUInt64 (request, field);
        }
        if (correlation)
            ingress.reply.emplace (record.command_case (), *correlation);
    }
    validate_service_record (record, payload_bytes);
    if (has_reply_token != (transfer == service_wire::command_transfer::request))
        throw service_wire_error_t (
          "RouteMesh command does not match the binding receive category");
}

namespace
{
std::vector<std::uint8_t> serialize_service_record (const pb::ServiceRecord &record)
{
    validate_service_record (record);
    std::vector<std::uint8_t> head (record.ByteSizeLong ());
    if (!record.SerializeToArray (head.data (), static_cast<int> (head.size ())))
        throw service_wire_error_t ("cannot serialize ServiceRecord");
    return head;
}

pb::ServiceRecord read_service_control (std::span<const std::uint8_t> head,
                                        service_command_t expected)
{
    pb::ServiceRecord record;
    if (!parse_service_record_head (head, record) || record.command_case () != expected)
        throw service_wire_error_t ("unexpected service control command");
    validate_service_record (record);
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
    validate_service_record (record, payload_bytes);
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

template <class Fence, class WireFence> Fence read_route_mesh_fence (const WireFence &wire)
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
void write_application_route (Wire &wire,
                              const Route &route,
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

zlink::message_t encode_bound_session_service_send (const bound_session_send_t &send,
                                                    const application_payload_t &application,
                                                    std::size_t payload_bytes)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_bound_session_send ();
    write_route_mesh_fence (*wire.mutable_actor (), send.actor);
    wire.set_expected_binding_generation (send.expected_binding_generation);
    if (send.channel)
        wire.set_channel (*send.channel);
    auto &descriptor = *wire.mutable_payload_descriptor ();
    descriptor.set_packet_name (application.packet_name ());
    descriptor.set_content_type (application.content_type ());
    return encode_service_record_frame (record, payload_bytes);
}

bound_session_send_t read_bound_session_send (const pb::BoundSessionSend &record)
{
    return {read_route_mesh_fence<actor_route_fence_t> (record.actor ()),
            record.expected_binding_generation (),
            record.has_channel () ? std::optional{static_cast<std::uint8_t> (record.channel ())}
                                  : std::nullopt};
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

retired_bound_session_route_fence_t
read_retired_session (const pb::RetiredBoundSessionRouteFence &wire)
{
    return {{wire.session_owner_node_rid ().begin (), wire.session_owner_node_rid ().end ()},
            wire.session_owner_node_generation (),
            wire.session_owner_id (),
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
    return {bind.correlation (),
            read_route_mesh_fence<actor_route_fence_t> (bind.actor ()),
            {bind.session_rid ().begin (), bind.session_rid ().end ()},
            bind.binding ().has_case_1 ()
              ? bound_session_binding_transition_t{bound_session_binding_state_t::active,
                                                   bind.binding ().case_1 ().binding_generation ()}
              : bound_session_binding_transition_t{
                  bound_session_binding_state_t::tombstone,
                  bind.binding ().case_2 ().retired_binding_generation ()}};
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

namespace
{
template <class Value, class Wire> void write_durable_request (const Value &value, Wire &wire)
{
    wire.set_correlation (value.correlation);
    wire.mutable_operation ()->set_high (value.operation.high);
    wire.mutable_operation ()->set_low (value.operation.low);
    wire.set_source_node_rid (value.source_node_routing_id.data (),
                              value.source_node_routing_id.size ());
    wire.set_source_node_generation (value.source_node_generation);
    wire.set_deadline_unix_ms (value.deadline_unix_ms);
}

template <class Value, class Wire> Value read_durable_request (const Wire &wire)
{
    Value value;
    value.correlation = wire.correlation ();
    value.operation = {wire.operation ().high (), wire.operation ().low ()};
    value.source_node_routing_id.assign (wire.source_node_rid ().begin (),
                                         wire.source_node_rid ().end ());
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
    wire.set_target_node_rid (value.target_node_routing_id.data (),
                              value.target_node_routing_id.size ());
    wire.set_target_node_generation (value.target_node_generation);
    wire.set_target_owner_id (value.target_owner_id);
    wire.set_target_owner_lease_generation (value.target_owner_lease_generation);
    wire.set_pending_capacity_delta (value.pending_capacity_delta);
}

object_reservation_fence_t read_reservation (const pb::ObjectReservationFence &wire)
{
    return {wire.reservation_id (),
            wire.expected_store_version (),
            wire.object_generation (),
            wire.authority_owner_generation (),
            {wire.target_node_rid ().begin (), wire.target_node_rid ().end ()},
            wire.target_node_generation (),
            wire.target_owner_id (),
            wire.target_owner_lease_generation (),
            wire.pending_capacity_delta ()};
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
    value.target = {target.spot_id (),
                    target.spot_object_generation (),
                    {target.target_node_rid ().begin (), target.target_node_rid ().end ()},
                    target.target_node_generation (),
                    target.expected_authority_owner_generation (),
                    target.expected_store_version ()};
    return value;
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
    return read_actor_left (
      read_service_control (bytes, service_command_t::kActorLeft).actor_left ());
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
    return {read_message_follow_route (route.source ()),
            read_message_follow_route (route.target ()),
            static_cast<std::uint8_t> (route.hop_count ()),
            route.queued_messages (),
            route.queued_bytes (),
            {route.original_operation ().high (), route.original_operation ().low ()},
            route.original_reply_route_id ()};
}

message_follow_notice_t decode_message_follow (std::span<const std::uint8_t> bytes)
{
    return read_message_follow (
      read_service_control (bytes, service_command_t::kMessageFollow).message_follow ());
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
          correlation,
          wire.source_spot_id (),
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
          correlation,
          {},
          read_route_mesh_fence<actor_route_fence_t> (wire.target_actor ()),
          {}};
        if (wire.has_source_actor ())
            route.source_actor.emplace (wire.source_actor ().actor_id (),
                                        wire.source_actor ().generation ());
        if (wire.has_bound_session_tail ()) {
            const auto &session = wire.bound_session_tail ();
            route.bound_session_source = actor_message_header_t::bound_session_source_t{
              {session.source_session_rid ().begin (), session.source_session_rid ().end ()},
              session.source_binding_generation (),
              session.source_session_sequence ()};
        }
        return route;
    };
    if (record.has_actor_request ())
        return read (record.actor_request (), record.actor_request ().correlation ());
    return read (record.actor_send (), std::nullopt);
}

zlink::message_t encode_actor_join_service_record (const actor_join_request_t &request,
                                                   const application_payload_t *application,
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

actor_join_service_record_t read_actor_join_service_record (const pb::ActorJoin &record,
                                                            const zlink::message_t *payload)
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
void write_reply_status (pb::Reply &wire, const reply_header_t &reply)
{
    wire.set_correlation (reply.correlation);
    wire.set_terminal_result (static_cast<pb::RequestTerminalResult> (reply.terminal_result));
    if (reply.failure_code != pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED)
        wire.set_failure_code (static_cast<pb::FrameworkErrorCode> (reply.failure_code));
    (void) wire.mutable_tail ()->mutable_otherwise_case ();
}

reply_header_t read_reply_status (const pb::Reply &wire)
{
    return {wire.correlation (), static_cast<std::uint32_t> (wire.terminal_result ()),
            static_cast<std::uint32_t> (wire.has_failure_code ()
                                          ? wire.failure_code ()
                                          : pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED)};
}

void validate_application_reply (const pb::ServiceRecord &record,
                                 service_command_t request,
                                 std::optional<std::size_t> payload_size,
                                 bool active_binding = true)
{
    service_wire::ValidatorContext context;
    context.payloadBytes = payload_size.value_or (0);
    switch (request) {
        case service_command_t::kNodeRequest:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_NODE_REQUEST;
            break;
        case service_command_t::kChannelRequest:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_CHANNEL_REQUEST;
            break;
        case service_command_t::kSpotRequest:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_SPOT_REQUEST;
            break;
        case service_command_t::kActorRequest:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_ACTOR_REQUEST;
            break;
        case service_command_t::kActorJoin:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_ACTOR_JOIN;
            break;
        case service_command_t::kBoundSessionBind:
            context.originalOperationKind = active_binding ? pb::MESH_OPERATION_KIND_STREAM_BIND
                                                           : pb::MESH_OPERATION_KIND_STREAM_UNBIND;
            break;
        case service_command_t::kBoundSessionClose:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_STREAM_CLOSE;
            break;
        case service_command_t::kUserSpotCreate:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_USER_SPOT_CREATE;
            break;
        case service_command_t::kUserSpotClose:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_USER_SPOT_CLOSE;
            break;
        case service_command_t::kActorCreate:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_ACTOR_CREATE;
            break;
        case service_command_t::kInstanceSpot:
            context.originalOperationKind = pb::MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST;
            break;
        default:
            throw service_wire_error_t ("unsupported RouteMesh reply command");
    }
    if (const auto error = service_wire::validate (record, context))
        throw service_wire_validation_error_t (error->rule, error->field.view ());
}
}

std::vector<std::uint8_t> encode_route_mesh_reply (service_command_t request,
                                                   const reply_header_t &header,
                                                   const application_payload_t *application,
                                                   std::optional<std::size_t> payload_size)
{
    // Initial scratch for the ServiceRecord, reply status and optional descriptor.
    // Protobuf can allocate more space for larger replies.
    constexpr std::size_t reply_arena_initial_block_bytes = 512;
    alignas (std::max_align_t) std::array<char, reply_arena_initial_block_bytes> arena_buffer;
    google::protobuf::Arena arena (arena_buffer.data (), arena_buffer.size ());
    auto &record = *google::protobuf::Arena::Create<pb::ServiceRecord> (&arena);
    auto &reply = *record.mutable_reply ();
    write_reply_status (reply, header);
    if (application) {
        auto &descriptor = *reply.mutable_payload_descriptor ();
        descriptor.set_packet_name (application->packet_name ());
        descriptor.set_content_type (application->content_type ());
    }
    validate_application_reply (record, request, payload_size);
    std::vector<std::uint8_t> head (record.ByteSizeLong ());
    if (!record.SerializeToArray (head.data (), static_cast<int> (head.size ())))
        throw service_wire_error_t ("cannot serialize RouteMesh reply");
    return head;
}

namespace
{
std::vector<std::vector<std::uint8_t>> write_infrastructure_reply_frames (
  pb::ServiceRecord &record, service_command_t request, const application_payload_t *payload)
{
    std::vector<std::vector<std::uint8_t>> frames (1);
    if (payload) {
        auto &descriptor = *record.mutable_reply ()->mutable_payload_descriptor ();
        descriptor.set_packet_name (payload->packet_name ());
        descriptor.set_content_type (payload->content_type ());
        frames.push_back (encode_raw_application_payload (*payload));
    }
    validate_application_reply (record, request,
                                payload ? std::optional{frames[1].size ()} : std::nullopt);
    const auto head = record.SerializeAsString ();
    frames.front ().assign (head.begin (), head.end ());
    return frames;
}
} // namespace

std::vector<std::vector<std::uint8_t>>
encode_service_infrastructure_reply (const user_spot_create_reply_t &reply,
                                     const application_payload_t *payload)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_reply ();
    write_reply_status (wire, reply.header);
    if (reply.header.terminal_result == pb::REQUEST_TERMINAL_RESULT_OK) {
        auto &tail = *wire.mutable_tail ()->mutable_case_5 ();
        tail.set_create_result (reply.result);
        tail.set_spot_id (reply.spot_id);
        tail.set_spot_object_generation (reply.object_generation);
    }
    return write_infrastructure_reply_frames (record, service_command_t::kUserSpotCreate, payload);
}

std::vector<std::vector<std::uint8_t>>
encode_service_infrastructure_reply (const actor_create_reply_t &reply,
                                     const application_payload_t *payload)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_reply ();
    write_reply_status (wire, reply.header);
    if (reply.header.terminal_result == pb::REQUEST_TERMINAL_RESULT_OK) {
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
    return write_infrastructure_reply_frames (record, service_command_t::kActorCreate, payload);
}

std::vector<std::uint8_t> encode_service_infrastructure_reply (const user_spot_close_reply_t &reply)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_reply ();
    write_reply_status (wire, reply.header);
    if (reply.header.terminal_result == pb::REQUEST_TERMINAL_RESULT_OK)
        wire.mutable_tail ()->mutable_case_6 ()->set_closed (reply.closed);
    return std::move (
      write_infrastructure_reply_frames (record, service_command_t::kUserSpotClose, nullptr)
        .front ());
}

std::vector<std::uint8_t> encode_service_binding_reply (
  const reply_header_t &reply, const std::optional<stream_bind_reply_tail_t> &binding, bool active)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_reply ();
    write_reply_status (wire, reply);
    if (active && binding) {
        if (reply.terminal_result == pb::REQUEST_TERMINAL_RESULT_OK) {
            auto &tail = *wire.mutable_tail ()->mutable_case_3 ();
            tail.set_binding_generation (binding->binding_generation);
            tail.set_authority_owner_generation (binding->authority_owner_generation);
        } else if (binding->rejection_message) {
            wire.mutable_tail ()->mutable_case_4 ()->set_rejection_message (
              *binding->rejection_message);
        }
    }
    validate_application_reply (record, service_command_t::kBoundSessionBind, std::nullopt, active);
    const auto bytes = record.SerializeAsString ();
    return {bytes.begin (), bytes.end ()};
}

operation_reply_t
complete_service_infrastructure_reply (service_command_t request,
                                       std::uint64_t correlation,
                                       std::vector<zlink::message_t> frames,
                                       std::span<const std::uint8_t> actor_create_node,
                                       bool active_binding)
{
    pb::ServiceRecord record;
    if (frames.empty () || !parse_service_record_head (message_bytes (frames.front ()), record)
        || !record.has_reply ())
        throw service_wire_error_t ("expected RouteMesh infrastructure reply");
    validate_application_reply (
      record, request, frames.size () == 2 ? std::optional{frames[1].size ()} : std::nullopt,
      active_binding);
    const auto &wire = record.reply ();
    const auto reply = read_reply_status (wire);
    if (reply.correlation != correlation)
        throw service_wire_error_t ("infrastructure reply correlation does not match");
    operation_reply_value_t projected = reply;
    switch (request) {
        case service_command_t::kBoundSessionBind: {
            if (!active_binding)
                break;
            std::optional<stream_bind_reply_tail_t> binding;
            if (wire.tail ().has_case_3 ()) {
                const auto &tail = wire.tail ().case_3 ();
                binding = stream_bind_reply_tail_t{tail.binding_generation (),
                                                   tail.authority_owner_generation ()};
            } else if (wire.tail ().has_case_4 ()) {
                binding =
                  stream_bind_reply_tail_t{0, 0, wire.tail ().case_4 ().rejection_message ()};
            }
            projected = stream_bind_reply_t{reply, std::move (binding)};
            break;
        }
        case service_command_t::kBoundSessionClose:
            if (wire.has_payload_descriptor ())
                throw service_wire_error_t (
                  "Bound Session close reply carries an application payload");
            break;
        case service_command_t::kUserSpotCreate: {
            const auto &tail = wire.tail ().case_5 ();
            const auto result = reply.terminal_result == pb::REQUEST_TERMINAL_RESULT_OK
                                  ? tail.create_result ()
                                  : pb::USER_SPOT_CREATE_RESULT_REJECTED;
            projected = user_spot_create_reply_t{reply, result, tail.spot_id (),
                                                 tail.spot_object_generation ()};
            break;
        }
        case service_command_t::kUserSpotClose:
            projected = user_spot_close_reply_t{reply, wire.tail ().case_6 ().closed ()};
            break;
        case service_command_t::kActorCreate: {
            const auto &tail = wire.tail ().case_7 ().creation ();
            actor_create_reply_t created{};
            created.header = reply;
            if (tail.has_case_1 ()) {
                created.result = actor_create_result_t::existing;
                created.actor_id = tail.case_1 ().actor_id ();
                created.object_generation = tail.case_1 ().actor_object_generation ();
            } else if (tail.has_case_2 ()) {
                created.result = actor_create_result_t::created;
                created.actor_id = tail.case_2 ().actor_id ();
                created.object_generation = tail.case_2 ().actor_object_generation ();
            }
            if (created.result != actor_create_result_t::rejected)
                created.node_routing_id.assign (actor_create_node.begin (),
                                                actor_create_node.end ());
            projected = std::move (created);
            break;
        }
        default:
            throw service_wire_error_t ("unsupported RouteMesh infrastructure terminal");
    }
    std::optional<application_payload_t> application;
    if (wire.has_payload_descriptor ()) {
        const auto &descriptor = wire.payload_descriptor ();
        application = application_payload_t::from_service_frame (
          descriptor.packet_name (), descriptor.content_type (), std::move (frames[1]));
    }
    return {std::move (projected), std::move (application)};
}

zlink::message_t encode_actor_join_service_reply (const actor_join_reply_tail_t &result,
                                                  const application_payload_t *application,
                                                  std::optional<std::size_t> payload_bytes)
{
    pb::ServiceRecord record;
    auto &reply = *record.mutable_reply ();
    write_reply_status (reply, result.header);
    if (result.header.terminal_result == pb::REQUEST_TERMINAL_RESULT_OK) {
        auto &join = *reply.mutable_tail ()->mutable_case_2 ()->mutable_join ();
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
                rejected.mutable_spot ()->set_spot_object_generation (
                  result.spot->object_generation);
            }
        }
    }
    if (application) {
        auto &descriptor = *reply.mutable_payload_descriptor ();
        descriptor.set_packet_name (application->packet_name ());
        descriptor.set_content_type (application->content_type ());
    }
    validate_application_reply (record, service_command_t::kActorJoin, payload_bytes);
    auto frame = zlink::message_t::allocate (record.ByteSizeLong ());
    if (!frame.valid ())
        throw std::bad_alloc ();
    if (!record.SerializeToArray (frame.data (), static_cast<int> (frame.size ())))
        throw service_wire_error_t ("cannot serialize Actor Join reply");
    return frame;
}

std::pair<actor_join_reply_tail_t, std::optional<application_payload_t>>
decode_actor_join_service_reply (std::uint64_t correlation, std::vector<zlink::message_t> frames)
{
    pb::ServiceRecord record;
    if (frames.empty () || !parse_service_record_head (message_bytes (frames.front ()), record)
        || !record.has_reply ())
        throw service_wire_error_t ("expected Actor Join reply");
    validate_application_reply (record, service_command_t::kActorJoin,
                                frames.size () == 2 ? std::optional{frames[1].size ()}
                                                    : std::nullopt);
    const auto &reply = record.reply ();
    if (reply.correlation () != correlation)
        throw service_wire_error_t ("Actor Join reply correlation does not match");
    actor_join_reply_tail_t result;
    result.header = read_reply_status (reply);
    const auto &tail = reply.tail ().case_2 ().join ();
    if (tail.has_case_1 ()) {
        const auto &accepted = tail.case_1 ();
        result.join_result = actor_join_result_t::accepted;
        result.spot.emplace (
          actor_join_reply_spot_ref_t{accepted.spot_id (), accepted.spot_object_generation ()});
        result.membership_epoch = accepted.membership_epoch ();
        result.receive_chunk_limit_bytes = accepted.receive_chunk_limit_bytes ();
    } else if (tail.case_2 ().has_spot ()) {
        const auto &spot = tail.case_2 ().spot ();
        result.spot.emplace (
          actor_join_reply_spot_ref_t{spot.spot_id (), spot.spot_object_generation ()});
    }
    std::optional<application_payload_t> payload;
    if (reply.has_payload_descriptor ()) {
        const auto &descriptor = reply.payload_descriptor ();
        payload = application_payload_t::from_service_frame (
          descriptor.packet_name (), descriptor.content_type (), std::move (frames[1]));
    }
    return {std::move (result), std::move (payload)};
}

static reply_header_t
decode_application_service_reply (service_command_t request,
                                  std::uint64_t correlation,
                                  std::span<const std::uint8_t> head,
                                  std::optional<std::size_t> payload_size,
                                  std::pair<std::string, std::string> *descriptor)
{
    pb::ServiceRecord record;
    if (!parse_service_record_head (head, record) || !record.has_reply ())
        throw service_wire_error_t ("expected RouteMesh reply");
    validate_application_reply (record, request, payload_size);
    const auto &reply = record.reply ();
    if (reply.correlation () != correlation)
        throw service_wire_error_t ("request reply correlation does not match");
    if (descriptor && reply.has_payload_descriptor ())
        *descriptor = {reply.payload_descriptor ().packet_name (),
                       reply.payload_descriptor ().content_type ()};
    return read_reply_status (reply);
}

reply_header_t decode_route_mesh_reply (service_command_t request,
                                        std::uint64_t correlation,
                                        std::span<const std::uint8_t> head,
                                        std::optional<std::size_t> payload_size,
                                        std::pair<std::string, std::string> *descriptor)
{
    return decode_application_service_reply (request, correlation, head, payload_size, descriptor);
}

reply_header_t decode_instance_spot_service_reply (std::uint64_t correlation,
                                                   std::span<const std::uint8_t> head,
                                                   std::optional<std::size_t> payload_size,
                                                   std::pair<std::string, std::string> &descriptor)
{
    return decode_application_service_reply (service_command_t::kInstanceSpot, correlation, head,
                                             payload_size, &descriptor);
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
    coordinator.set_coordinator_node_rid (value.node_routing_id.data (),
                                          value.node_routing_id.size ());
    coordinator.set_coordinator_node_generation (value.node_generation);
    coordinator.set_expected_authority_store_version (value.expected_authority_store_version);
}

relocation_coordinator_fence_t read_coordinator (const pb::RelocationCoordinatorFence &coordinator)
{
    return {coordinator.coordinator_owner_id (), coordinator.coordinator_lease_generation (),
            bytes_from_record (coordinator.coordinator_node_rid ()),
            coordinator.coordinator_node_generation (),
            coordinator.expected_authority_store_version ()};
}

template <class Value, class Wire> void write_session_barrier (const Value &value, Wire &wire)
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
        wire.set_sender_role (value.sender_role);
}

template <class Value, class Wire> Value read_session_barrier (const Wire &wire)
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
        value.sender_role = wire.sender_role ();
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
        record.set_sender_role (value.sender_role);
}

template <typename Value, typename Record> Value read_relocation_identity (const Record &record)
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
        value.sender_role = record.sender_role ();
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

std::vector<std::uint8_t>
encode_session_relocation_sealed (const session_relocation_sealed_t &value)
{
    pb::ServiceRecord record;
    auto &wire = *record.mutable_session_relocation_sealed ();
    write_session_barrier (value, wire);
    write_route_mesh_fence (*wire.mutable_actor (), value.actor);
    wire.set_seal_result (value.seal_result);
    return serialize_service_record (record);
}

session_relocation_sealed_t read_session_relocation_sealed (const pb::SessionRelocationSealed &wire)
{
    auto value = read_session_barrier<session_relocation_sealed_t> (wire);
    value.actor = read_route_mesh_fence<actor_route_fence_t> (wire.actor ());
    value.seal_result = wire.seal_result ();
    return value;
}

std::vector<std::uint8_t> encode_session_relocation_route (const session_relocation_route_t &value)
{
    validate_session_relocation_sender (value);
    pb::ServiceRecord record;
    auto &wire = *record.mutable_session_relocation_route ();
    write_session_barrier (value, wire);
    wire.set_actor_id (value.actor.actor_id);
    wire.set_actor_object_generation (value.actor.object_generation);
    auto &route = *wire.mutable_route ();
    if (value.route.action == session_relocation_route_action_t::commit) {
        auto &commit = *route.mutable_case_1 ();
        commit.set_previous_authority_owner_generation (
          value.route.previous_authority_owner_generation);
        commit.set_target_authority_owner_generation (
          value.route.target_authority_owner_generation);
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
                       commit.target_node_generation (),
                       0,
                       commit.target_owner_lease_generation ()};
    } else {
        value.route.action = session_relocation_route_action_t::abort;
        value.route.current_authority_owner_generation =
          route.case_2 ().current_authority_owner_generation ();
    }
    validate_session_relocation_sender (value);
    return value;
}

session_relocation_route_t decode_session_relocation_route (std::span<const std::uint8_t> bytes)
{
    return read_session_relocation_route (
      read_service_control (bytes, service_command_t::kSessionRelocationRoute)
        .session_relocation_route ());
}

namespace
{
std::size_t write_reply_relay_record (const reply_relay_t &value,
                                      const application_payload_t *payload,
                                      pb::ServiceRecord &record)
{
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
    relay.set_terminal_result (static_cast<pb::RequestTerminalResult> (value.terminal_result));
    if (value.failure_code != pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED)
        relay.set_failure_code (value.failure_code);
    if (!payload)
        return 0;
    auto &descriptor = *relay.mutable_payload_descriptor ();
    descriptor.set_packet_name (payload->packet_name ());
    descriptor.set_content_type (payload->content_type ());
    return application_body_size (*payload);
}
} // namespace

std::size_t reply_relay_wire_size (const reply_relay_t &value, const application_payload_t *payload)
{
    pb::ServiceRecord record;
    const auto body_size = write_reply_relay_record (value, payload, record);
    return record.ByteSizeLong () + body_size;
}

std::vector<std::vector<std::uint8_t>>
encode_reply_relay_service_record (const reply_relay_t &value, const application_payload_t *payload)
{
    pb::ServiceRecord record;
    const auto body_size = write_reply_relay_record (value, payload, record);
    validate_service_record (record, payload ? std::optional{body_size} : std::nullopt);
    std::vector<std::vector<std::uint8_t>> frames;
    frames.reserve (payload ? 2 : 1);
    frames.emplace_back (record.ByteSizeLong ());
    if (!record.SerializeToArray (frames.front ().data (),
                                  static_cast<int> (frames.front ().size ())))
        throw service_wire_error_t ("cannot serialize ReplyRelay");
    if (payload) {
        auto body = allocate_wire_buffer<std::vector<std::uint8_t>> (body_size);
        append_application_body (body, *payload);
        frames.push_back (std::move (body));
    }
    return frames;
}

reply_relay_t read_reply_relay (const pb::ReplyRelay &record)
{
    if (!record.context ().has_case_2 ())
        throw service_wire_error_t ("expected maintenance relocation reply relay");
    const auto &context = record.context ().case_2 ();
    return {{record.operation ().high (), record.operation ().low ()},
            record.reply_route_id (),
            {context.relocation ().high (), context.relocation ().low ()},
            context.target_attempt_generation (),
            read_coordinator (context.coordinator ()),
            context.participant_id (),
            context.sequence (),
            static_cast<std::uint32_t> (record.terminal_result ()),
            record.has_failure_code () ? record.failure_code ()
                                       : pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED};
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
    ack.set_status (value.status);
    return serialize_service_record (record);
}

reply_relay_ack_t read_reply_relay_ack (const pb::ReplyRelayAck &record)
{
    const auto &source = record.request_source ();
    return {{record.relocation ().high (), record.relocation ().low ()},
            read_coordinator (record.coordinator ()),
            {record.operation ().high (), record.operation ().low ()},
            record.reply_route_id (),
            {source.source_owner_id (), source.source_owner_lease_generation (),
             bytes_from_record (source.source_node_rid ()), source.source_node_generation ()},
            record.status ()};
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
              target.set_initiator_role (source.initiator_role);
              target.set_source_node_rid (source.source_node_routing_id.data (),
                                          source.source_node_routing_id.size ());
              target.set_source_node_generation (source.source_node_generation);
              target.set_payload_total_length (source.payload_total_length);
              target.set_payload_chunk_count (source.payload_chunk_count);
              target.set_payload_checksum_crc32c (source.payload_checksum_crc32c);
              target.set_application_version (
                static_cast<std::int64_t> (source.application_version));
              target.set_deadline_unix_ms (source.deadline_unix_ms);
          } else if constexpr (std::is_same_v<source_t, relocation_ready_t>) {
              write_relocation_identity (source, *record.mutable_relocation_ready ());
          } else if constexpr (std::is_same_v<source_t, relocation_failed_t>) {
              auto &target = *record.mutable_relocation_failed ();
              write_relocation_identity (source, target);
              target.set_failure_code (static_cast<pb::FrameworkErrorCode> (source.failure_code));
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

std::vector<zlink::message_t> encode_relocation_data_parts (const relocation_data_t &source)
{
    pb::ServiceRecord record;
    auto &target = *record.mutable_relocation_data ();
    write_relocation_identity (source, target);
    *target.mutable_record () = source.record.record;
    const bool has_payload = saved_application_descriptor (source.record.record) != nullptr;
    validate_service_record (record, has_payload ? std::optional{source.record.payload.size ()}
                                                 : std::nullopt);
    std::vector<zlink::message_t> parts;
    parts.reserve (has_payload ? 2 : 1);
    auto &head = parts.emplace_back (record.ByteSizeLong ());
    if (!record.SerializeToArray (head.data (), static_cast<int> (head.size ())))
        throw service_wire_error_t ("cannot serialize relocation data");
    if (has_payload)
        parts.push_back (source.record.payload.copy ());
    return parts;
}

namespace
{
template <class Visit>
void visit_relocation_wire_field (std::span<const std::uint8_t> bytes, int field, Visit visit)
{
    using google::protobuf::internal::WireFormatLite;
    google::protobuf::io::CodedInputStream input (bytes.data (), static_cast<int> (bytes.size ()));
    const auto wanted = WireFormatLite::MakeTag (field, WireFormatLite::WIRETYPE_LENGTH_DELIMITED);
    while (static_cast<std::size_t> (input.CurrentPosition ()) < bytes.size ()) {
        const auto tag = input.ReadTag ();
        if (tag != wanted) {
            if (tag == 0 || !WireFormatLite::SkipField (&input, tag))
                throw service_wire_error_t ("invalid relocation wire field");
            continue;
        }
        int size = 0;
        if (!input.ReadVarintSizeAsInt (&size))
            throw service_wire_error_t ("invalid relocation wire field length");
        const auto offset = static_cast<std::size_t> (input.CurrentPosition ());
        if (static_cast<std::size_t> (size) > bytes.size () - offset || !input.Skip (size))
            throw service_wire_error_t ("truncated relocation wire field");
        visit (bytes.subspan (offset, static_cast<std::size_t> (size)));
    }
}
} // namespace

namespace
{
std::vector<std::uint8_t> relocation_data_frozen_bytes (std::span<const std::uint8_t> head)
{
    std::vector<std::uint8_t> result;
    visit_relocation_wire_field (
      head, pb::ServiceRecord::kRelocationDataFieldNumber, [&] (auto data) {
          visit_relocation_wire_field (
            data, pb::RelocationData::kRecordFieldNumber,
            [&] (auto frozen) { result.insert (result.end (), frozen.begin (), frozen.end ()); });
      });
    if (result.empty ())
        throw service_wire_error_t ("relocation data is missing its wire FrozenRecord");
    return result;
}
}

void prepare_relocation_data (relocation_data_t &record)
{
    auto parts = encode_relocation_data_parts (record);
    record.frozen_wire_bytes = relocation_data_frozen_bytes (message_bytes (parts.front ()));
    record.outbound_frames =
      std::make_shared<const std::vector<zlink::message_t>> (std::move (parts));
}

relocation_control_t relocation_service_record (pb::ServiceRecord record,
                                                std::span<const std::uint8_t> received_head,
                                                const zlink::message_t *payload)
{
    switch (record.command_case ()) {
        case pb::ServiceRecord::kRelocationPrepare: {
            const auto &source = record.relocation_prepare ();
            auto value = read_relocation_identity<relocation_prepare_t> (source);
            value.initiator_role = source.initiator_role ();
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
            value.failure_code = static_cast<std::uint32_t> (source.failure_code ());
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
            auto &source = *record.mutable_relocation_data ();
            auto value = read_relocation_identity<relocation_data_t> (source);
            value.record.record.Swap (source.mutable_record ());
            if (payload)
                value.record.payload = payload->copy ();
            value.frozen_wire_bytes = relocation_data_frozen_bytes (received_head);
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

relocation_control_t decode_relocation_service_reply (std::span<const std::uint8_t> head)
{
    pb::ServiceRecord record;
    if (!parse_service_record_head (head, record)
        || (record.command_case () != pb::ServiceRecord::kRelocationReady
            && record.command_case () != pb::ServiceRecord::kRelocationFailed))
        throw service_wire_error_t ("expected relocation prepare reply");
    validate_service_record (record);
    return relocation_service_record (std::move (record), head);
}

std::vector<std::uint8_t>
encode_route_mesh_admission (service_command_t kind,
                             const mesh::service_node_descriptor_t &descriptor)
{
    validate_admission_kind (kind);
    pb::ServiceRecord record;
    pb::ServiceAdmission *admission;
    if (kind == service_command_t::kHello) {
        auto &hello = *record.mutable_hello ();
        hello.set_wire_major (service_wire::CONSTANTS.wireMajor);
        admission = hello.mutable_admission ();
    } else if (kind == service_command_t::kAdmit) {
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
    extension.set_runtime_state (wire_enum::encode (descriptor.state, wire_enum::node_states));
    extension.set_application_version (descriptor.application_version);
    auto &spot_types = *extension.mutable_spot_types ();
    for (const auto &type : descriptor.spot_types)
        spot_types.add_items (type);
    auto &capabilities = *extension.mutable_stateful_capabilities ();
    for (const auto &capability : descriptor.stateful_capabilities) {
        auto &entry = *capabilities.add_items ();
        entry.set_object_kind (capability.kind);
        entry.set_type (capability.type);
        entry.set_relocation_policy (static_cast<pb::RelocationPolicyKind> (capability.policy));
    }
    if (descriptor.maintenance_wave)
        extension.set_maintenance_wave (*descriptor.maintenance_wave);
    auto &protocol_capabilities = *extension.mutable_protocol_capabilities ();
    for (const auto &capability : descriptor.protocol_capabilities)
        protocol_capabilities.add_items (capability);
    extension.set_object_role (wire_enum::encode (descriptor.object_role, wire_enum::object_roles));
    extension.set_placement_weight (descriptor.placement_weight);
    extension.set_active_capacity_limit (descriptor.active_capacity_limit);
    extension.set_pending_capacity_limit (descriptor.pending_capacity_limit);
    extension.set_active_capacity_used (descriptor.active_capacity_used);
    extension.set_pending_capacity_used (descriptor.pending_capacity_used);
    return serialize_service_record (record);
}

mesh::service_node_descriptor_t route_mesh_descriptor (const pb::ServiceRecord &record,
                                                       std::vector<std::uint8_t> source_routing_id)
{
    const auto &admission = record.has_hello ()   ? record.hello ().admission ()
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
    result.state = wire_enum::decode (extension.runtime_state (), wire_enum::node_states);
    result.application_version = extension.application_version ();
    result.spot_types.assign (extension.spot_types ().items ().begin (),
                              extension.spot_types ().items ().end ());
    for (const auto &capability : extension.stateful_capabilities ().items ()) {
        result.stateful_capabilities.push_back (
          {capability.object_kind (), capability.type (),
           static_cast<maintenance_policy_kind_t> (capability.relocation_policy ())});
    }
    if (extension.has_maintenance_wave ())
        result.maintenance_wave = extension.maintenance_wave ();
    result.protocol_capabilities.assign (extension.protocol_capabilities ().items ().begin (),
                                         extension.protocol_capabilities ().items ().end ());
    result.object_role = wire_enum::decode (extension.object_role (), wire_enum::object_roles);
    result.placement_weight = static_cast<int> (extension.placement_weight ());
    result.active_capacity_limit = extension.active_capacity_limit ();
    result.pending_capacity_limit = extension.pending_capacity_limit ();
    result.active_capacity_used = extension.active_capacity_used ();
    result.pending_capacity_used = extension.pending_capacity_used ();
    return result;
}

mesh::service_node_descriptor_t
decode_route_mesh_admission (std::span<const std::uint8_t> bytes,
                             service_command_t expected_kind,
                             std::vector<std::uint8_t> source_routing_id)
{
    validate_admission_kind (expected_kind);
    pb::ServiceRecord record;
    if (!parse_service_record_head (bytes, record) || record.command_case () != expected_kind)
        throw service_wire_error_t ("unexpected RouteMesh admission command");
    validate_service_record (record);
    return route_mesh_descriptor (record, std::move (source_routing_id));
}

std::vector<std::uint8_t>
encode_client_server_client_admission (service_command_t kind,
                                       const client_server_client_admission_t &admission)
{
    if (kind != service_command_t::kHello)
        throw service_wire_error_t ("expected ClientServer HELLO");
    pb::ServiceRecord record;
    auto &hello = *record.mutable_hello ();
    hello.set_wire_major (service_wire::CONSTANTS.wireMajor);
    auto &client =
      *hello.mutable_admission ()->mutable_case_2 ()->mutable_client_server ()->mutable_case_1 ();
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
decode_client_server_client_admission (std::span<const std::uint8_t> bytes,
                                       service_command_t expected_kind)
{
    return client_server_hello (read_service_control (bytes, expected_kind));
}

std::vector<std::uint8_t>
encode_client_server_server_admission (service_command_t kind,
                                       const client_server_server_admission_t &admission)
{
    pb::ServiceRecord record;
    pb::ServiceAdmission *body;
    if (kind == service_command_t::kAdmit)
        body = record.mutable_admit ()->mutable_admission ();
    else if (kind == service_command_t::kUpdate)
        body = record.mutable_update ()->mutable_admission ();
    else
        throw service_wire_error_t ("expected ClientServer ADMIT or UPDATE");
    auto &server = *body->mutable_case_2 ()->mutable_client_server ()->mutable_case_2 ();
    server.set_channel_name (admission.channel_name);
    server.set_direction (pb::CLIENT_SERVER_DIRECTION_CLIENT_TO_SERVER);
    server.set_server_rid (admission.server_routing_id.data (),
                           admission.server_routing_id.size ());
    server.set_lifecycle_generation (admission.lifecycle_generation);
    server.set_descriptor_revision (admission.descriptor_revision);
    server.set_weight (admission.weight);
    server.set_runtime_state (wire_enum::encode (admission.state, wire_enum::node_states));
    server.set_security_identity (admission.security_identity);
    server.set_normalized_effective_max_message_bytes (admission.effective_max_message_bytes);
    server.set_advertised_endpoint (admission.advertised_endpoint);
    return serialize_service_record (record);
}

client_server_server_admission_t client_server_descriptor (const pb::ServiceRecord &record)
{
    const auto &body =
      record.has_admit () ? record.admit ().admission () : record.update ().admission ();
    const auto &admission = client_server_admission (body);
    if (!admission.has_case_2 ())
        throw service_wire_error_t ("expected ClientServer server descriptor");
    const auto &server = admission.case_2 ();
    return {server.channel_name (),
            {server.server_rid ().begin (), server.server_rid ().end ()},
            server.lifecycle_generation (),
            server.descriptor_revision (),
            server.weight (),
            wire_enum::decode (server.runtime_state (), wire_enum::node_states),
            server.security_identity (),
            server.normalized_effective_max_message_bytes (),
            transport::normalize_endpoint (server.advertised_endpoint ())};
}

client_server_server_admission_t
decode_client_server_server_admission (std::span<const std::uint8_t> bytes,
                                       service_command_t expected_kind)
{
    return client_server_descriptor (read_service_control (bytes, expected_kind));
}

std::vector<std::uint8_t> encode_service_reject (pb::RejectReason reason)
{
    pb::ServiceRecord record;
    record.mutable_reject ()->set_reason (reason);
    return serialize_service_record (record);
}

std::vector<std::uint8_t> encode_liveness (service_command_t kind, std::uint64_t probe_id)
{
    if (kind == service_command_t::kLivenessAck)
        return encode_liveness_ack (probe_id, std::nullopt);
    if (kind != service_command_t::kLivenessProbe)
        throw service_wire_error_t ("expected service liveness command");
    pb::ServiceRecord record;
    record.mutable_liveness_probe ()->set_probe_id (probe_id);
    return serialize_service_record (record);
}

std::vector<std::uint8_t> encode_liveness_ack (std::uint64_t probe_id,
                                               const std::optional<store_time_t> &store_time)
{
    pb::ServiceRecord record;
    auto &ack = *record.mutable_liveness_ack ();
    ack.set_probe_id (probe_id);
    if (store_time) {
        // Rounding down never reports a Store time that has not been reached. The wire has no
        // time at or before the epoch, so such a time is left out.
        const auto milliseconds =
          std::chrono::floor<std::chrono::milliseconds> (store_time->store_now.time_since_epoch ())
            .count ();
        if (milliseconds > 0) {
            const auto &id = store_time->store_id.bytes;
            auto &wire = *ack.mutable_store_time ();
            wire.set_store_id (id.data (), id.size ());
            wire.set_store_time_ms (static_cast<std::uint64_t> (milliseconds));
        }
    }
    return serialize_service_record (record);
}

namespace
{

// The generated validator has checked the length of the ID and that the time is not zero.
store_time_t read_store_time (const pb::StoreTime &wire)
{
    constexpr auto latest = std::chrono::floor<std::chrono::milliseconds> (
      std::chrono::system_clock::time_point::max ().time_since_epoch ());
    if (wire.store_time_ms () > static_cast<std::uint64_t> (latest.count ()))
        throw service_wire_error_t ("Store time is out of range");
    store_time_t result{{},
                        std::chrono::system_clock::time_point (std::chrono::milliseconds (
                          static_cast<std::int64_t> (wire.store_time_ms ())))};
    std::ranges::transform (wire.store_id (), result.store_id.bytes.begin (),
                            [] (char value) { return static_cast<std::byte> (value); });
    return result;
}

} // namespace

liveness_record_t service_liveness (const pb::ServiceRecord &record)
{
    if (record.has_liveness_probe ())
        return {service_command_t::kLivenessProbe, record.liveness_probe ().probe_id ()};
    if (record.has_liveness_ack ()) {
        const auto &ack = record.liveness_ack ();
        return {service_command_t::kLivenessAck, ack.probe_id (),
                ack.has_store_time () ? std::optional{read_store_time (ack.store_time ())}
                                      : std::nullopt};
    }
    throw service_wire_error_t ("expected service liveness command");
}

} // namespace zlink::framework::runtime::protocol

namespace zlink::framework::runtime::mesh
{
std::string_view route_mesh_required_capability () noexcept
{
    return protocol::service_wire::CONSTANTS.requiredCapability;
}
} // namespace zlink::framework::runtime::mesh
