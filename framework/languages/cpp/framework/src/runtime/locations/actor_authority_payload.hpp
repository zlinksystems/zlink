/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/detail/utf8.hpp>

#include <zlink/framework/contracts/actors/actor.hpp>
#include <zlink/framework/detail/crc32c.hpp>

#include "runtime/actors/actor_ref_access.hpp"
#include "../../../../../../runtime/wire/generated/cpp/service_wire_constants.hpp"
#include <zlink/framework/contracts/spots/spot.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace zlink::framework::runtime
{

inline constexpr char default_mesh_name[] = "default";

enum class actor_authority_state_t : std::uint8_t
{
    creating = 0,
    ready = 1,
    closing = 2
};

enum class actor_authority_spot_kind_t : std::uint8_t
{
    entry = 1,
    user = 2
};

struct actor_authority_payload_t
{
    actor_authority_state_t state = actor_authority_state_t::ready;
    std::string stable_type;
    std::string actor_id;
    std::string current_spot_id;
    std::uint64_t current_spot_generation = 0;
    actor_authority_spot_kind_t current_spot_kind = actor_authority_spot_kind_t::user;
    std::string owner_id;
    std::uint64_t owner_lease_generation = 0;
    std::string mesh_name;
    node_rid_t node_rid;
    std::uint64_t node_generation = 0;
    bool has_relocation_state = false;
    std::uint8_t relocation_phase = 0;
    std::string relocation_expected_store_version;
};

struct actor_authority_projection_t
{
    actor_ref_t actor;
    spot_id_t spot_id;
    std::uint64_t spot_generation = 0;
    actor_authority_state_t state = actor_authority_state_t::ready;
    actor_authority_spot_kind_t spot_kind = actor_authority_spot_kind_t::user;
    std::string owner_id;
    std::uint64_t owner_lease_generation = 0;
    std::uint64_t node_generation = 0;
};

enum class user_spot_authority_state_t : std::uint8_t
{
    creating = 0,
    ready = 1,
    closing = 2
};

struct user_spot_authority_payload_t
{
    user_spot_authority_state_t state = user_spot_authority_state_t::ready;
    std::string stable_type;
    std::string spot_id;
    std::string owner_id;
    std::uint64_t owner_lease_generation = 0;
    std::string mesh_name;
    node_rid_t node_rid;
    std::uint64_t node_generation = 0;
};

enum class instance_spot_authority_state_t : std::uint8_t
{
    cold_activating = 0,
    ready = 1,
    closing = 2
};

struct activation_recovery_pointer_t
{
    std::string reference;
    std::array<std::byte, 32> sha256{};
    std::uint32_t encoded_size = 0;
    std::uint64_t inbox_sequence = 0;
    std::uint64_t replay_cursor = 0;

    bool operator== (const activation_recovery_pointer_t &) const = default;
};

struct instance_spot_authority_payload_t
{
    instance_spot_authority_state_t state = instance_spot_authority_state_t::ready;
    std::string stable_type;
    std::string spot_id;
    std::string owner_id;
    std::uint64_t owner_lease_generation = 0;
    std::string mesh_name;
    node_rid_t node_rid;
    std::uint64_t node_generation = 0;
    std::optional<activation_recovery_pointer_t> activation_recovery;
};

namespace actor_authority_detail
{

inline constexpr std::size_t actor_authority_maximum_bytes = protocol::authorityEnvelopeBytes;


inline bool valid_text8 (std::string_view value) noexcept
{
    return !value.empty () && value.size () <= std::numeric_limits<std::uint8_t>::max ()
           && value.find ('\0') == std::string_view::npos
           && zlink::framework::detail::is_valid_utf8 (value);
}

inline constexpr std::string_view canonical_envelope_magic = "ZLAU";
inline constexpr std::uint8_t captured_relocation_phase = 2;
inline constexpr std::uint8_t committed_relocation_phase = 4;
inline constexpr std::uint8_t completed_relocation_phase = 8;

struct relocation_capture_identity_t
{
    std::uint64_t high = 0;
    std::uint64_t low = 0;
    std::string source_owner_id;
    std::uint64_t source_owner_lease_generation = 0;
    std::string coordinator_owner_id;
    std::uint64_t coordinator_lease_generation = 0;
    std::string source_node_rid;
    std::uint64_t source_node_generation = 0;
    std::string coordinator_node_rid;
    std::uint64_t coordinator_node_generation = 0;
    std::uint64_t target_attempt_generation = 0;
};
inline constexpr std::size_t canonical_envelope_header_bytes =
  canonical_envelope_magic.size () + sizeof (std::uint8_t) + sizeof (std::uint16_t)
  + sizeof (std::uint32_t);
inline constexpr std::size_t canonical_envelope_checksum_bytes = sizeof (std::uint32_t);
inline constexpr std::size_t canonical_envelope_overhead =
  canonical_envelope_header_bytes + canonical_envelope_checksum_bytes;
inline constexpr std::string_view instance_closing_prefix = "zlink:instance-spot:closing:v1\n";

inline void append_u8 (std::vector<std::byte> &bytes, std::uint8_t value)
{
    bytes.push_back (static_cast<std::byte> (value));
}

inline void append_u16be (std::vector<std::byte> &bytes, std::uint16_t value)
{
    append_u8 (bytes, static_cast<std::uint8_t> (value >> 8));
    append_u8 (bytes, static_cast<std::uint8_t> (value));
}

inline void append_u32be (std::vector<std::byte> &bytes, std::uint32_t value)
{
    for (int shift = 24; shift >= 0; shift -= 8)
        append_u8 (bytes, static_cast<std::uint8_t> (value >> shift));
}

inline void append_u64be (std::vector<std::byte> &bytes, std::uint64_t value)
{
    for (int shift = 56; shift >= 0; shift -= 8)
        append_u8 (bytes, static_cast<std::uint8_t> (value >> shift));
}

inline void append_bytes (std::vector<std::byte> &bytes, std::span<const std::byte> value)
{
    bytes.insert (bytes.end (), value.begin (), value.end ());
}

inline void append_text8 (std::vector<std::byte> &bytes, std::string_view value)
{
    if (!valid_text8 (value))
        throw std::invalid_argument ("actor authority text8 is invalid");
    append_u8 (bytes, static_cast<std::uint8_t> (value.size ()));
    for (const auto character : value)
        append_u8 (bytes, static_cast<std::uint8_t> (static_cast<unsigned char> (character)));
}

inline void append_text16be (std::vector<std::byte> &bytes, std::string_view value)
{
    if (value.empty () || value.size () > std::numeric_limits<std::uint16_t>::max ()
        || value.find ('\0') != std::string_view::npos
        || !zlink::framework::detail::is_valid_utf8 (value))
        throw std::invalid_argument ("actor authority text16 is invalid");
    append_u16be (bytes, static_cast<std::uint16_t> (value.size ()));
    for (const auto character : value)
        append_u8 (bytes, static_cast<std::uint8_t> (static_cast<unsigned char> (character)));
}

class reader_t
{
  public:
    explicit reader_t (std::span<const std::byte> bytes) : _bytes (bytes) {}

    bool done () const noexcept { return _offset == _bytes.size (); }
    std::size_t offset () const noexcept { return _offset; }
    std::span<const std::byte> remaining () const noexcept { return _bytes.subspan (_offset); }

    std::uint8_t u8 ()
    {
        const auto value = take (1);
        return std::to_integer<std::uint8_t> (value[0]);
    }

    std::uint16_t u16be ()
    {
        const auto value = take (2);
        return static_cast<std::uint16_t> ((std::to_integer<std::uint8_t> (value[0]) << 8)
                                           | std::to_integer<std::uint8_t> (value[1]));
    }

    std::uint32_t u32be ()
    {
        const auto value = take (4);
        std::uint32_t result = 0;
        for (const auto byte : value)
            result = (result << 8) | std::to_integer<std::uint8_t> (byte);
        return result;
    }

    std::uint64_t u64be ()
    {
        const auto value = take (8);
        std::uint64_t result = 0;
        for (const auto byte : value)
            result = (result << 8) | std::to_integer<std::uint8_t> (byte);
        return result;
    }

    std::span<const std::byte> take (std::size_t count)
    {
        if (count > _bytes.size () - _offset)
            throw std::invalid_argument ("actor authority payload is truncated");
        const auto value = _bytes.subspan (_offset, count);
        _offset += count;
        return value;
    }

    std::string text8 ()
    {
        const auto value = take (u8 ());
        std::string text;
        text.reserve (value.size ());
        for (const auto byte : value)
            text.push_back (static_cast<char> (std::to_integer<std::uint8_t> (byte)));
        if (!valid_text8 (text))
            throw std::invalid_argument ("actor authority text8 is invalid");
        return text;
    }

    std::string text16be ()
    {
        const auto value = take (u16be ());
        std::string text;
        text.reserve (value.size ());
        for (const auto byte : value)
            text.push_back (static_cast<char> (std::to_integer<std::uint8_t> (byte)));
        if (text.empty () || text.find ('\0') != std::string::npos
            || !zlink::framework::detail::is_valid_utf8 (text))
            throw std::invalid_argument ("actor relocation text is invalid");
        return text;
    }

  private:
    std::span<const std::byte> _bytes;
    std::size_t _offset = 0;
};

inline bool
read_optional_text8 (reader_t &reader, bool *present = nullptr, std::string *text = nullptr)
{
    const auto bytes = reader.take (reader.u8 ());
    if (present)
        *present = !bytes.empty ();
    if (bytes.empty ()) {
        if (text)
            text->clear ();
        return true;
    }
    std::string value;
    value.reserve (bytes.size ());
    for (const auto byte : bytes)
        value.push_back (static_cast<char> (std::to_integer<std::uint8_t> (byte)));
    if (!valid_text8 (value))
        return false;
    if (text)
        *text = std::move (value);
    return true;
}

/* The durable authority's relocation slot is independent of the steady
 * application authority.  Read and validate it before projecting the latter;
 * in particular, a source-only Preparing/Captured slot has no target fence. */
inline bool read_actor_authority_relocation_state (
  reader_t &body_reader,
  std::optional<std::uint64_t> root_aggregate_generation = std::nullopt,
  bool *has_relocation_state = nullptr,
  std::uint8_t *relocation_phase = nullptr,
  std::string *relocation_expected_store_version = nullptr,
  relocation_capture_identity_t *capture_identity = nullptr)
{
    const auto has_relocation = body_reader.u8 ();
    if (has_relocation > 1)
        return false;
    if (has_relocation_state)
        *has_relocation_state = has_relocation != 0;
    const auto state = body_reader.take (body_reader.u32be ());
    if (has_relocation == 0)
        return state.empty ();

    reader_t relocation_reader (state);
    const auto relocation_high = relocation_reader.u64be ();
    const auto relocation_low = relocation_reader.u64be ();
    const auto aggregate_generation = relocation_reader.u64be ();
    const auto target_attempt_generation = relocation_reader.u64be ();
    if (relocation_high == 0 && relocation_low == 0)
        return false;
    (void) relocation_reader.text16be ();
    (void) relocation_reader.u32be ();
    const auto source_node_rid = relocation_reader.take (relocation_reader.u8 ());
    const auto source_node_generation = relocation_reader.u64be ();
    if (source_node_rid.empty () || source_node_generation == 0)
        return false;
    const auto source_owner_id = relocation_reader.text8 ();
    const auto source_owner_lease_generation = relocation_reader.u64be ();
    if (source_owner_lease_generation == 0)
        return false;
    const auto target_node_rid = relocation_reader.take (relocation_reader.u8 ());
    const auto target_node_generation = relocation_reader.u64be ();
    bool target_owner_present = false;
    if (!read_optional_text8 (relocation_reader, &target_owner_present))
        return false;
    const auto target_owner_lease_generation = relocation_reader.u64be ();
    const auto coordinator_owner_id = relocation_reader.text8 ();
    const auto coordinator_lease_generation = relocation_reader.u64be ();
    const auto coordinator_node_rid = relocation_reader.take (relocation_reader.u8 ());
    const auto coordinator_node_generation = relocation_reader.u64be ();
    if (coordinator_lease_generation == 0 || coordinator_node_rid.empty ()
        || coordinator_node_generation == 0)
        return false;
    std::string expected_version;
    if (!read_optional_text8 (relocation_reader, nullptr, &expected_version))
        return false;
    const auto phase = relocation_reader.u8 ();
    if (phase == 0 || phase > 9 || (relocation_reader.u64be () & (std::uint64_t{1} << 63)) != 0
        || relocation_reader.u8 () > 2)
        return false;
    if (!relocation_reader.done ())
        return false;

    constexpr auto aggregate_generation_exhausted = std::numeric_limits<std::int64_t>::max ();
    if (aggregate_generation > aggregate_generation_exhausted
        || target_attempt_generation > aggregate_generation_exhausted)
        return false;
    if (phase == 1) {
        if (aggregate_generation != 0 || root_aggregate_generation.has_value ())
            return false;
    } else if (aggregate_generation == 0 || aggregate_generation == aggregate_generation_exhausted
               || (root_aggregate_generation && aggregate_generation != *root_aggregate_generation))
        return false;

    const auto source_only = phase == 1 || phase == 2;
    const auto has_target = target_attempt_generation != 0 && !target_node_rid.empty ()
                            && target_node_generation != 0 && target_owner_present
                            && target_owner_lease_generation != 0;
    const bool valid = source_only
                         ? !has_target && target_attempt_generation == 0 && target_node_rid.empty ()
                             && target_node_generation == 0 && !target_owner_present
                             && target_owner_lease_generation == 0
                         : has_target;
    if (valid) {
        if (relocation_phase)
            *relocation_phase = phase;
        if (relocation_expected_store_version)
            *relocation_expected_store_version = expected_version;
        if (capture_identity)
            *capture_identity = {
              relocation_high,
              relocation_low,
              source_owner_id,
              source_owner_lease_generation,
              coordinator_owner_id,
              coordinator_lease_generation,
              {reinterpret_cast<const char *> (source_node_rid.data ()), source_node_rid.size ()},
              source_node_generation,
              {reinterpret_cast<const char *> (coordinator_node_rid.data ()),
               coordinator_node_rid.size ()},
              coordinator_node_generation,
              target_attempt_generation};
    }
    return valid;
}

} // namespace actor_authority_detail

struct canonical_authority_payload_t
{
    std::vector<std::byte> body;
};

inline node_rid_t actor_authority_node_rid (const zlink::routing_id_t &rid)
{
    const auto bytes = rid.to_bytes ();
    return node_rid_t::from_string (
      std::string (reinterpret_cast<const char *> (bytes.data ()), bytes.size ()));
}

inline std::vector<std::byte>
encode_canonical_authority_payload (const canonical_authority_payload_t &value)
{
    if (value.body.size () > actor_authority_detail::actor_authority_maximum_bytes
                               - actor_authority_detail::canonical_envelope_overhead)
        throw std::invalid_argument ("canonical authority payload is too large");
    std::vector<std::byte> result;
    result.reserve (actor_authority_detail::canonical_envelope_overhead + value.body.size ());
    for (const char byte : actor_authority_detail::canonical_envelope_magic)
        actor_authority_detail::append_u8 (result, static_cast<std::uint8_t> (byte));
    actor_authority_detail::append_u8 (result, 1);
    actor_authority_detail::append_u16be (result, 0);
    actor_authority_detail::append_u32be (result, static_cast<std::uint32_t> (value.body.size ()));
    actor_authority_detail::append_bytes (result, value.body);
    actor_authority_detail::append_u32be (
      result, zlink::framework::detail::crc32c (std::span<const std::byte> (result)));
    return result;
}

inline std::optional<canonical_authority_payload_t>
decode_canonical_authority_payload (std::span<const std::byte> encoded)
{
    try {
        if (encoded.size () < actor_authority_detail::canonical_envelope_overhead
            || encoded.size () > actor_authority_detail::actor_authority_maximum_bytes)
            return std::nullopt;
        actor_authority_detail::reader_t reader (encoded);
        const auto actual_magic =
          reader.take (actor_authority_detail::canonical_envelope_magic.size ());
        if (!std::equal (actual_magic.begin (), actual_magic.end (),
                         actor_authority_detail::canonical_envelope_magic.begin (),
                         [] (std::byte actual, char expected) {
                             return std::to_integer<unsigned char> (actual)
                                    == static_cast<unsigned char> (expected);
                         })
            || reader.u8 () != 1 || reader.u16be () != 0)
            return std::nullopt;
        const auto body = reader.take (reader.u32be ());
        const auto checksum_offset = reader.offset ();
        if (reader.u32be () != zlink::framework::detail::crc32c (encoded.first (checksum_offset))
            || !reader.done ())
            return std::nullopt;
        return canonical_authority_payload_t{std::vector<std::byte> (body.begin (), body.end ())};
    }
    catch (const std::invalid_argument &) {
        return std::nullopt;
    }
}

inline std::optional<actor_authority_detail::relocation_capture_identity_t>
decode_finishing_relocation (std::span<const std::byte> encoded)
{
    using namespace actor_authority_detail;
    const auto canonical = decode_canonical_authority_payload (encoded);
    if (!canonical)
        return std::nullopt;
    try {
        reader_t body (canonical->body);
        (void) body.u8 ();
        (void) body.u8 ();
        (void) body.take (body.u16be ());
        (void) body.text8 ();
        (void) body.u64be ();
        (void) body.text8 ();
        (void) body.take (body.u8 ());
        (void) body.u64be ();
        std::uint8_t phase = 0;
        relocation_capture_identity_t identity;
        if (read_actor_authority_relocation_state (body, std::nullopt, nullptr, &phase, nullptr,
                                                   &identity)
            && phase >= committed_relocation_phase && phase <= completed_relocation_phase)
            return identity;
    }
    catch (const std::exception &) {
        return std::nullopt;
    }
    return std::nullopt;
}

inline std::vector<std::byte>
encode_user_spot_authority_payload (const user_spot_authority_payload_t &value)
{
    if (value.state != user_spot_authority_state_t::creating
        && value.state != user_spot_authority_state_t::ready
        && value.state != user_spot_authority_state_t::closing)
        throw std::invalid_argument ("user Spot authority state is invalid");
    if (value.owner_lease_generation == 0 || value.node_generation == 0)
        throw std::invalid_argument ("user Spot authority generation is zero");
    const auto node_rid =
      zlink::routing_id_t::from (std::string (value.node_rid.value ())).to_bytes ();
    if (node_rid.empty () || node_rid.size () > std::numeric_limits<std::uint8_t>::max ())
        throw std::invalid_argument ("user Spot authority node RID is invalid");

    std::vector<std::byte> spot;
    actor_authority_detail::append_text8 (spot, value.spot_id);
    actor_authority_detail::append_text8 (spot, value.stable_type);
    actor_authority_detail::append_u8 (spot, static_cast<std::uint8_t> (value.state));
    if (spot.size () > std::numeric_limits<std::uint16_t>::max ())
        throw std::invalid_argument ("user Spot authority Spot slice is too large");

    std::vector<std::byte> object;
    actor_authority_detail::append_u8 (object, 2); // user Spot
    actor_authority_detail::append_u16be (object, static_cast<std::uint16_t> (spot.size ()));
    actor_authority_detail::append_bytes (object, spot);
    if (object.size () > std::numeric_limits<std::uint16_t>::max ())
        throw std::invalid_argument ("user Spot authority object slice is too large");

    std::vector<std::byte> body;
    actor_authority_detail::append_u8 (body,
                                       value.state == user_spot_authority_state_t::creating  ? 1
                                       : value.state == user_spot_authority_state_t::closing ? 3
                                                                                             : 0);
    actor_authority_detail::append_u8 (body, 2); // Spot
    actor_authority_detail::append_u16be (body, static_cast<std::uint16_t> (object.size ()));
    actor_authority_detail::append_bytes (body, object);
    actor_authority_detail::append_text8 (body, value.owner_id);
    actor_authority_detail::append_u64be (body, value.owner_lease_generation);
    actor_authority_detail::append_text8 (body, value.mesh_name);
    actor_authority_detail::append_u8 (body, static_cast<std::uint8_t> (node_rid.size ()));
    for (const auto byte : node_rid)
        actor_authority_detail::append_u8 (body, byte);
    actor_authority_detail::append_u64be (body, value.node_generation);
    actor_authority_detail::append_u8 (body, 0); // relocation absent
    actor_authority_detail::append_u32be (body, 0);
    actor_authority_detail::append_u8 (body, 0); // activation recovery absent
    actor_authority_detail::append_u32be (body, 0);

    return encode_canonical_authority_payload ({std::move (body)});
}

inline std::optional<user_spot_authority_payload_t>
decode_direct_user_spot_authority_payload (std::span<const std::byte> encoded)
{
    try {
        const auto canonical = decode_canonical_authority_payload (encoded);
        if (!canonical)
            return std::nullopt;
        actor_authority_detail::reader_t body_reader (canonical->body);
        const auto operation = body_reader.u8 ();
        if (body_reader.u8 () != 2)
            return std::nullopt;
        actor_authority_detail::reader_t object_reader (body_reader.take (body_reader.u16be ()));
        if (object_reader.u8 () != 2)
            return std::nullopt;
        actor_authority_detail::reader_t spot_reader (object_reader.take (object_reader.u16be ()));
        if (!object_reader.done ())
            return std::nullopt;
        const auto spot_id = spot_reader.text8 ();
        const auto stable_type = spot_reader.text8 ();
        const auto state = static_cast<user_spot_authority_state_t> (spot_reader.u8 ());
        if (!spot_reader.done ()
            || (state != user_spot_authority_state_t::creating
                && state != user_spot_authority_state_t::ready
                && state != user_spot_authority_state_t::closing)
            || (state == user_spot_authority_state_t::creating && operation != 1)
            || (state == user_spot_authority_state_t::ready && operation != 0)
            || (state == user_spot_authority_state_t::closing && operation != 3))
            return std::nullopt;
        const auto owner_id = body_reader.text8 ();
        const auto owner_lease_generation = body_reader.u64be ();
        const auto mesh_name = body_reader.text8 ();
        const auto node_rid_size = body_reader.u8 ();
        if (node_rid_size == 0)
            return std::nullopt;
        const auto node_rid_bytes = body_reader.take (node_rid_size);
        const auto node_generation = body_reader.u64be ();
        if (owner_lease_generation == 0 || node_generation == 0 || body_reader.u8 () != 0
            || body_reader.u32be () != 0 || body_reader.u8 () != 0 || body_reader.u32be () != 0
            || !body_reader.done ())
            return std::nullopt;
        std::string node_rid;
        node_rid.reserve (node_rid_bytes.size ());
        for (const auto byte : node_rid_bytes)
            node_rid.push_back (static_cast<char> (std::to_integer<std::uint8_t> (byte)));
        return user_spot_authority_payload_t{state,
                                             stable_type,
                                             spot_id,
                                             owner_id,
                                             owner_lease_generation,
                                             mesh_name,
                                             node_rid_t::from_string (std::move (node_rid)),
                                             node_generation};
    }
    catch (...) {
        return std::nullopt;
    }
}

inline std::optional<user_spot_authority_payload_t>
decode_ready_user_spot_authority_payload (std::span<const std::byte> encoded)
{
    const auto value = decode_direct_user_spot_authority_payload (encoded);
    if (!value || value->state != user_spot_authority_state_t::ready)
        return std::nullopt;
    return value;
}

inline std::vector<std::byte>
encode_instance_spot_authority_payload (const instance_spot_authority_payload_t &value)
{
    if (value.state != instance_spot_authority_state_t::cold_activating
        && value.state != instance_spot_authority_state_t::ready
        && value.state != instance_spot_authority_state_t::closing)
        throw std::invalid_argument ("Instance Spot authority state is invalid");
    if (value.owner_lease_generation == 0 || value.node_generation == 0)
        throw std::invalid_argument ("Instance Spot authority generation is zero");
    if (value.activation_recovery && value.state != instance_spot_authority_state_t::ready)
        throw std::invalid_argument (
          "activation recovery requires a Ready Instance Spot authority");
    const auto node_rid =
      zlink::routing_id_t::from (std::string (value.node_rid.value ())).to_bytes ();
    if (node_rid.empty () || node_rid.size () > std::numeric_limits<std::uint8_t>::max ())
        throw std::invalid_argument ("Instance Spot authority node RID is invalid");

    std::vector<std::byte> instance;
    actor_authority_detail::append_text8 (instance, value.stable_type);
    actor_authority_detail::append_text8 (instance, value.spot_id);
    if (instance.size () > std::numeric_limits<std::uint16_t>::max ())
        throw std::invalid_argument ("Instance Spot authority instance slice is too large");

    std::vector<std::byte> spot;
    actor_authority_detail::append_u8 (
      spot, value.state == instance_spot_authority_state_t::cold_activating ? 1
            : value.state == instance_spot_authority_state_t::closing       ? 3
                                                                            : 2);
    actor_authority_detail::append_u16be (spot, static_cast<std::uint16_t> (instance.size ()));
    actor_authority_detail::append_bytes (spot, instance);

    std::vector<std::byte> object;
    actor_authority_detail::append_u8 (object, 3); // Instance Spot
    actor_authority_detail::append_u16be (object, static_cast<std::uint16_t> (spot.size ()));
    actor_authority_detail::append_bytes (object, spot);

    std::vector<std::byte> body;
    actor_authority_detail::append_u8 (
      body, value.state == instance_spot_authority_state_t::cold_activating ? 1
            : value.state == instance_spot_authority_state_t::closing       ? 3
                                                                            : 0);
    actor_authority_detail::append_u8 (body, 2); // Spot
    actor_authority_detail::append_u16be (body, static_cast<std::uint16_t> (object.size ()));
    actor_authority_detail::append_bytes (body, object);
    actor_authority_detail::append_text8 (body, value.owner_id);
    actor_authority_detail::append_u64be (body, value.owner_lease_generation);
    actor_authority_detail::append_text8 (body, value.mesh_name);
    actor_authority_detail::append_u8 (body, static_cast<std::uint8_t> (node_rid.size ()));
    for (const auto byte : node_rid)
        actor_authority_detail::append_u8 (body, byte);
    actor_authority_detail::append_u64be (body, value.node_generation);
    actor_authority_detail::append_u8 (body, 0); // relocation absent
    actor_authority_detail::append_u32be (body, 0);

    if (!value.activation_recovery) {
        actor_authority_detail::append_u8 (body, 0);
        actor_authority_detail::append_u32be (body, 0);
    } else {
        const auto &recovery = *value.activation_recovery;
        if (recovery.encoded_size > actor_authority_detail::actor_authority_maximum_bytes
            || recovery.inbox_sequence == 0 || recovery.replay_cursor > recovery.inbox_sequence)
            throw std::invalid_argument ("activation recovery pointer is invalid");
        std::vector<std::byte> recovery_body;
        actor_authority_detail::append_text16be (recovery_body, recovery.reference);
        actor_authority_detail::append_u8 (recovery_body, 32);
        actor_authority_detail::append_bytes (recovery_body, recovery.sha256);
        actor_authority_detail::append_u32be (recovery_body, recovery.encoded_size);
        actor_authority_detail::append_u64be (recovery_body, recovery.inbox_sequence);
        actor_authority_detail::append_u64be (recovery_body, recovery.replay_cursor);
        actor_authority_detail::append_u8 (body, 1);
        actor_authority_detail::append_u32be (body,
                                              static_cast<std::uint32_t> (recovery_body.size ()));
        actor_authority_detail::append_bytes (body, recovery_body);
    }

    return encode_canonical_authority_payload ({std::move (body)});
}

inline std::optional<instance_spot_authority_payload_t>
decode_instance_spot_authority_payload (std::span<const std::byte> encoded)
{
    try {
        const auto canonical = decode_canonical_authority_payload (encoded);
        if (!canonical)
            return std::nullopt;
        actor_authority_detail::reader_t body_reader (canonical->body);
        const auto operation = body_reader.u8 ();
        if (body_reader.u8 () != 2)
            return std::nullopt;
        actor_authority_detail::reader_t object_reader (body_reader.take (body_reader.u16be ()));
        if (object_reader.u8 () != 3)
            return std::nullopt;
        actor_authority_detail::reader_t spot_reader (object_reader.take (object_reader.u16be ()));
        if (!object_reader.done ())
            return std::nullopt;
        const auto state_value = spot_reader.u8 ();
        actor_authority_detail::reader_t instance_reader (spot_reader.take (spot_reader.u16be ()));
        if (!spot_reader.done ())
            return std::nullopt;
        const auto stable_type = instance_reader.text8 ();
        const auto spot_id = instance_reader.text8 ();
        if (!instance_reader.done ())
            return std::nullopt;
        if (state_value < 1 || state_value > 3)
            return std::nullopt;
        const auto state = state_value == 1   ? instance_spot_authority_state_t::cold_activating
                           : state_value == 2 ? instance_spot_authority_state_t::ready
                                              : instance_spot_authority_state_t::closing;
        if ((state == instance_spot_authority_state_t::cold_activating && operation != 1)
            || (state == instance_spot_authority_state_t::ready && operation != 0)
            || (state == instance_spot_authority_state_t::closing && operation != 3))
            return std::nullopt;

        const auto owner_id = body_reader.text8 ();
        const auto owner_lease_generation = body_reader.u64be ();
        const auto mesh_name = body_reader.text8 ();
        const auto node_rid_size = body_reader.u8 ();
        if (node_rid_size == 0)
            return std::nullopt;
        const auto node_rid_bytes = body_reader.take (node_rid_size);
        const auto node_generation = body_reader.u64be ();
        if (owner_lease_generation == 0 || node_generation == 0 || body_reader.u8 () != 0
            || body_reader.u32be () != 0)
            return std::nullopt;

        const auto has_recovery = body_reader.u8 ();
        if (has_recovery > 1)
            return std::nullopt;
        actor_authority_detail::reader_t recovery_reader (body_reader.take (body_reader.u32be ()));
        std::optional<activation_recovery_pointer_t> activation_recovery;
        if (has_recovery != 0) {
            if (state != instance_spot_authority_state_t::ready)
                return std::nullopt;
            activation_recovery_pointer_t recovery;
            recovery.reference = recovery_reader.text16be ();
            if (recovery_reader.u8 () != recovery.sha256.size ())
                return std::nullopt;
            const auto digest = recovery_reader.take (recovery.sha256.size ());
            std::copy (digest.begin (), digest.end (), recovery.sha256.begin ());
            recovery.encoded_size = recovery_reader.u32be ();
            recovery.inbox_sequence = recovery_reader.u64be ();
            recovery.replay_cursor = recovery_reader.u64be ();
            if (recovery.encoded_size > actor_authority_detail::actor_authority_maximum_bytes
                || recovery.inbox_sequence == 0 || recovery.replay_cursor > recovery.inbox_sequence)
                return std::nullopt;
            activation_recovery = std::move (recovery);
        }
        if (!recovery_reader.done () || !body_reader.done ())
            return std::nullopt;

        std::string node_rid;
        node_rid.reserve (node_rid_bytes.size ());
        for (const auto byte : node_rid_bytes)
            node_rid.push_back (static_cast<char> (std::to_integer<std::uint8_t> (byte)));
        return instance_spot_authority_payload_t{state,
                                                 stable_type,
                                                 spot_id,
                                                 owner_id,
                                                 owner_lease_generation,
                                                 mesh_name,
                                                 node_rid_t::from_string (std::move (node_rid)),
                                                 node_generation,
                                                 std::move (activation_recovery)};
    }
    catch (const std::invalid_argument &) {
        return std::nullopt;
    }
}

inline std::optional<std::uint8_t> actor_authority_operation (actor_authority_state_t state)
{
    switch (state) {
        case actor_authority_state_t::creating:
            return 1;
        case actor_authority_state_t::ready:
            return 0;
        case actor_authority_state_t::closing:
            return 3;
    }
    return std::nullopt;
}

inline std::vector<std::byte>
encode_actor_authority_payload (const actor_authority_payload_t &value)
{
    const auto operation = actor_authority_operation (value.state);
    if (!operation)
        throw std::invalid_argument ("actor authority state is invalid");
    if (value.current_spot_kind != actor_authority_spot_kind_t::entry
        && value.current_spot_kind != actor_authority_spot_kind_t::user)
        throw std::invalid_argument ("actor authority Spot kind is invalid");
    if (value.current_spot_generation == 0 || value.owner_lease_generation == 0
        || value.node_generation == 0)
        throw std::invalid_argument ("actor authority generation is zero");
    const auto node_rid =
      zlink::routing_id_t::from (std::string (value.node_rid.value ())).to_bytes ();
    if (node_rid.empty () || node_rid.size () > std::numeric_limits<std::uint8_t>::max ())
        throw std::invalid_argument ("actor authority node RID is invalid");

    std::vector<std::byte> actor;
    actor_authority_detail::append_text8 (actor, value.stable_type);
    actor_authority_detail::append_text8 (actor, value.actor_id);
    actor_authority_detail::append_u8 (actor, static_cast<std::uint8_t> (value.state));
    actor_authority_detail::append_text8 (actor, value.current_spot_id);
    actor_authority_detail::append_u64be (actor, value.current_spot_generation);
    actor_authority_detail::append_u8 (actor, static_cast<std::uint8_t> (value.current_spot_kind));
    if (actor.size () > std::numeric_limits<std::uint16_t>::max ())
        throw std::invalid_argument ("actor authority actor slice is too large");

    std::vector<std::byte> body;
    actor_authority_detail::append_u8 (body, *operation);
    actor_authority_detail::append_u8 (body, 1); // actor
    actor_authority_detail::append_u16be (body, static_cast<std::uint16_t> (actor.size ()));
    actor_authority_detail::append_bytes (body, actor);
    actor_authority_detail::append_text8 (body, value.owner_id);
    actor_authority_detail::append_u64be (body, value.owner_lease_generation);
    actor_authority_detail::append_text8 (body, value.mesh_name);
    actor_authority_detail::append_u8 (body, static_cast<std::uint8_t> (node_rid.size ()));
    for (const auto byte : node_rid)
        actor_authority_detail::append_u8 (body, byte);
    actor_authority_detail::append_u64be (body, value.node_generation);
    actor_authority_detail::append_u8 (body, 0); // relocation absent
    actor_authority_detail::append_u32be (body, 0);
    actor_authority_detail::append_u8 (body, 0); // activation recovery absent
    actor_authority_detail::append_u32be (body, 0);

    return encode_canonical_authority_payload ({std::move (body)});
}

/* Compatibility entry point for the existing C++ authority publication call
 * sites.  The Location Store owns the object generation, so it is deliberately
 * absent from the durable ZLAU body. */
inline std::vector<std::byte> encode_actor_authority_payload (const actor_ref_t &actor,
                                                              std::string_view spot_id,
                                                              std::uint64_t spot_generation)
{
    const auto node = actor.node_rid ().value ();
    return encode_actor_authority_payload (actor_authority_payload_t{
      .state = actor_authority_state_t::ready,
      .stable_type =
        std::string (::zlink::framework::detail::actor_ref_access_t::actor_type (actor)),
      .actor_id = std::string (actor.actor_id ().value ()),
      .current_spot_id = std::string (spot_id),
      .current_spot_generation = spot_generation,
      .current_spot_kind = actor_authority_spot_kind_t::user,
      .owner_id = std::string (node),
      .owner_lease_generation = 1,
      .mesh_name =
        actor.mesh_name ().empty () ? default_mesh_name : std::string (actor.mesh_name ()),
      .node_rid = actor.node_rid (),
      .node_generation = spot_generation});
}

inline std::optional<actor_authority_payload_t> decode_direct_actor_authority_payload (
  std::span<const std::byte> encoded,
  actor_authority_detail::relocation_capture_identity_t *capture_identity = nullptr)
{
    try {
        const auto canonical = decode_canonical_authority_payload (encoded);
        if (!canonical)
            return std::nullopt;
        actor_authority_detail::reader_t body_reader (canonical->body);
        const auto operation = body_reader.u8 ();
        if (body_reader.u8 () != 1)
            return std::nullopt;
        actor_authority_detail::reader_t actor_reader (body_reader.take (body_reader.u16be ()));
        const auto stable_type = actor_reader.text8 ();
        const auto actor_id = actor_reader.text8 ();
        const auto state = static_cast<actor_authority_state_t> (actor_reader.u8 ());
        const auto spot_id = actor_reader.text8 ();
        const auto spot_generation = actor_reader.u64be ();
        const auto spot_kind = static_cast<actor_authority_spot_kind_t> (actor_reader.u8 ());
        if (!actor_reader.done () || spot_generation == 0
            || actor_authority_operation (state) != operation
            || (spot_kind != actor_authority_spot_kind_t::entry
                && spot_kind != actor_authority_spot_kind_t::user))
            return std::nullopt;
        const auto owner_id = body_reader.text8 ();
        const auto owner_lease_generation = body_reader.u64be ();
        const auto mesh_name = body_reader.text8 ();
        const auto node_rid_size = body_reader.u8 ();
        if (node_rid_size == 0)
            return std::nullopt;
        const auto node_rid_bytes = body_reader.take (node_rid_size);
        const auto node_generation = body_reader.u64be ();
        bool has_relocation_state = false;
        std::uint8_t relocation_phase = 0;
        std::string relocation_expected_store_version;
        if (owner_lease_generation == 0 || node_generation == 0
            || !actor_authority_detail::read_actor_authority_relocation_state (
              body_reader, std::nullopt, &has_relocation_state, &relocation_phase,
              &relocation_expected_store_version, capture_identity)
            || (state == actor_authority_state_t::closing && has_relocation_state)
            || body_reader.u8 () != 0 || body_reader.u32be () != 0 || !body_reader.done ())
            return std::nullopt;
        std::string node_rid;
        node_rid.reserve (node_rid_bytes.size ());
        for (const auto byte : node_rid_bytes)
            node_rid.push_back (static_cast<char> (std::to_integer<std::uint8_t> (byte)));
        return actor_authority_payload_t{state,
                                         stable_type,
                                         actor_id,
                                         spot_id,
                                         spot_generation,
                                         spot_kind,
                                         owner_id,
                                         owner_lease_generation,
                                         mesh_name,
                                         node_rid_t::from_string (std::move (node_rid)),
                                         node_generation,
                                         has_relocation_state,
                                         relocation_phase,
                                         std::move (relocation_expected_store_version)};
    }
    catch (const std::invalid_argument &) {
        return std::nullopt;
    }
}

[[noreturn]] void unreadable_actor_authority (std::string_view actor_id);

inline actor_authority_payload_t
read_actor_authority_payload (std::span<const std::byte> bytes, std::string_view actor_id)
{
    auto payload = decode_direct_actor_authority_payload (bytes);
    if (!payload || payload->actor_id != actor_id)
        unreadable_actor_authority (actor_id);
    return std::move (*payload);
}

inline std::optional<actor_authority_projection_t>
project_actor_authority_payload (const actor_authority_payload_t &payload,
                                 std::uint64_t object_generation)
{
    if (payload.state == actor_authority_state_t::closing)
        return std::nullopt;
    return actor_authority_projection_t{::zlink::framework::detail::actor_ref_access_t::make (
                                          payload.node_rid, payload.stable_type, payload.actor_id,
                                          object_generation, payload.mesh_name),
                                        spot_id_t{payload.current_spot_id},
                                        payload.current_spot_generation,
                                        payload.state,
                                        payload.current_spot_kind,
                                        payload.owner_id,
                                        payload.owner_lease_generation,
                                        payload.node_generation};
}

inline std::optional<actor_authority_projection_t>
decode_actor_authority_payload (std::span<const std::byte> bytes, std::uint64_t object_generation)
{
    if (object_generation == 0)
        return std::nullopt;
    const auto payload = decode_direct_actor_authority_payload (bytes);
    return payload ? project_actor_authority_payload (*payload, object_generation) : std::nullopt;
}

inline std::optional<actor_authority_projection_t>
decode_actor_authority_payload (std::span<const std::byte> bytes,
                                std::uint64_t object_generation,
                                std::string_view expected_actor)
{
    if (object_generation == 0
        || object_generation > std::uint64_t{std::numeric_limits<std::int64_t>::max ()})
        unreadable_actor_authority (expected_actor);
    return project_actor_authority_payload (read_actor_authority_payload (bytes, expected_actor),
                                            object_generation);
}

// Payload of an Instance Spot authority whose Close committed Closing (§7 step 1).
struct instance_closing_state_t
{
    std::string stable_type;
    std::string spot_id;
    std::uint64_t object_generation = 0;
    std::uint64_t authority_owner_generation = 0;
};

inline std::vector<std::byte> encode_instance_closing_state (const instance_closing_state_t &state)
{
    const std::string value = std::string (actor_authority_detail::instance_closing_prefix)
                              + state.stable_type + "\n" + state.spot_id + "\n"
                              + std::to_string (state.object_generation) + "\n"
                              + std::to_string (state.authority_owner_generation);
    std::vector<std::byte> result;
    result.reserve (value.size ());
    for (const auto character : value)
        result.push_back (static_cast<std::byte> (static_cast<unsigned char> (character)));
    return result;
}

inline std::optional<instance_closing_state_t>
decode_instance_closing_state (const std::vector<std::byte> &payload)
{
    std::string value;
    value.reserve (payload.size ());
    for (const auto character : payload)
        value.push_back (static_cast<char> (std::to_integer<unsigned char> (character)));
    constexpr auto prefix = actor_authority_detail::instance_closing_prefix;
    if (value.rfind (prefix, 0) != 0)
        return std::nullopt;
    std::vector<std::string> fields;
    std::size_t begin = prefix.size ();
    while (begin <= value.size ()) {
        const auto end = value.find ('\n', begin);
        fields.push_back (
          value.substr (begin, end == std::string::npos ? std::string::npos : end - begin));
        if (end == std::string::npos)
            break;
        begin = end + 1;
    }
    if (fields.size () != 4 || fields[0].empty () || fields[1].empty ())
        return std::nullopt;
    const auto generation = [] (const std::string &field) -> std::optional<std::uint64_t> {
        std::uint64_t result = 0;
        const auto *end = field.data () + field.size ();
        const auto parsed = std::from_chars (field.data (), end, result);
        if (parsed.ec != std::errc{} || parsed.ptr != end || field.front () == '0'
            || result > std::uint64_t{std::numeric_limits<std::int64_t>::max ()})
            return std::nullopt;
        return result;
    };
    const auto object_generation = generation (fields[2]);
    const auto owner_generation = generation (fields[3]);
    if (!object_generation || !owner_generation)
        return std::nullopt;
    return instance_closing_state_t{std::move (fields[0]), std::move (fields[1]),
                                    *object_generation, *owner_generation};
}

} // namespace zlink::framework::runtime
