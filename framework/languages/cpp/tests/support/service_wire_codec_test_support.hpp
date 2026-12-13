/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "frozen_record_fixture.hpp"
#include "runtime/protocol/service_record_codec.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <nlohmann/json.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#ifdef NDEBUG
#error "Service wire characterization requires active assertions"
#endif

namespace service_wire_codec_tests
{
namespace protocol = zlink::framework::runtime::protocol;

void verify_service_control_goldens (std::optional<protocol::service_command_t> only = std::nullopt);
void verify_actor_create_reply_canonical_union ();
void verify_session_owner_identity_contract ();

void test_application_payload_wire_bytes ();
void test_native_service_headers ();
void test_native_service_wire_length_boundaries_and_goldens ();
void test_instance_spot_application_envelope ();
void test_moved_multipart_ownership ();
void test_retained_multipart_wire_bytes ();

inline std::vector<std::uint8_t> from_hex (std::string_view value)
{
    assert (value.size () % 2 == 0);
    const auto digit = [] (char value) -> std::uint8_t {
        if (value >= '0' && value <= '9')
            return static_cast<std::uint8_t> (value - '0');
        if (value >= 'a' && value <= 'f')
            return static_cast<std::uint8_t> (value - 'a' + 10);
        assert (false);
        return 0;
    };
    std::vector<std::uint8_t> result;
    result.reserve (value.size () / 2);
    for (std::size_t index = 0; index < value.size (); index += 2) {
        result.push_back (
          static_cast<std::uint8_t> ((digit (value[index]) << 4) | digit (value[index + 1])));
    }
    return result;
}

inline void put_u16 (std::vector<std::uint8_t> &out, std::uint16_t value)
{
    out.push_back (static_cast<std::uint8_t> (value >> 8));
    out.push_back (static_cast<std::uint8_t> (value));
}

inline void put_u32 (std::vector<std::uint8_t> &out, std::uint32_t value)
{
    for (int shift = 24; shift >= 0; shift -= 8)
        out.push_back (static_cast<std::uint8_t> (value >> shift));
}

inline void put_u64 (std::vector<std::uint8_t> &out, std::uint64_t value)
{
    for (int shift = 56; shift >= 0; shift -= 8)
        out.push_back (static_cast<std::uint8_t> (value >> shift));
}

inline void put_text8 (std::vector<std::uint8_t> &out, std::string_view value)
{
    out.push_back (static_cast<std::uint8_t> (value.size ()));
    out.insert (out.end (), value.begin (), value.end ());
}

inline void put_text16 (std::vector<std::uint8_t> &out, std::string_view value)
{
    put_u16 (out, static_cast<std::uint16_t> (value.size ()));
    out.insert (out.end (), value.begin (), value.end ());
}

namespace fixture = zlink::framework::tests;
namespace frozen_pb = fixture::frozen_pb;

inline constexpr std::array<std::uint8_t, 2> frozen_payload{1, 2};

inline frozen_pb::PayloadDescriptor frozen_descriptor ()
{
    frozen_pb::PayloadDescriptor value;
    value.set_packet_name ("Packet");
    value.set_content_type ("application/json");
    return value;
}

inline frozen_pb::FrozenRecord frozen_source (unsigned kind)
{
    frozen_pb::FrozenRecord record;
    auto &source = *record.mutable_source ();
    const auto fill = [] (auto &node) {
        node.set_source_node_rid ("node-s");
        node.set_source_node_generation (8);
        node.set_source_owner_id ("owner-s");
        node.set_source_owner_lease_generation (9);
    };
    switch (kind) {
        case 1:
            fill (*source.mutable_case_1 ());
            break;
        case 2:
            fill (*source.mutable_case_2 ());
            source.mutable_case_2 ()->set_source_spot_id ("spot-s");
            break;
        case 3:
            fill (*source.mutable_case_3 ());
            source.mutable_case_3 ()->set_source_actor_id ("actor-s");
            source.mutable_case_3 ()->set_source_actor_object_generation (3);
            break;
        case 4:
            fill (*source.mutable_case_4 ());
            source.mutable_case_4 ()->set_source_actor_id ("actor-s");
            source.mutable_case_4 ()->set_source_actor_object_generation (3);
            source.mutable_case_4 ()->set_source_session_rid ("session-s");
            source.mutable_case_4 ()->set_source_binding_generation (10);
            source.mutable_case_4 ()->set_source_session_sequence (11);
            break;
    }
    return record;
}

inline void set_frozen_operation (frozen_pb::FrozenRecord &record,
                                  frozen_pb::MeshOperationKind operation,
                                  std::uint64_t id)
{
    if (operation != frozen_pb::MESH_OPERATION_KIND_UNSPECIFIED)
        record.set_operation_kind (operation);
    if (id != 0) {
        record.mutable_operation_id ()->set_high (0);
        record.mutable_operation_id ()->set_low (id);
    }
}

inline void add_frozen_metadata (frozen_pb::FrozenRecord &record)
{
    auto &item = *record.mutable_metadata ()->add_items ();
    item.set_key ("trace");
    item.set_value ("abc");
}

inline void fill_frozen_target (auto &target)
{
    target.set_target_node_rid ("node-t");
    target.set_target_node_generation (5);
    target.set_expected_authority_owner_generation (6);
    target.set_expected_owner_lease_generation (7);
}

inline frozen_pb::SpotRouteFence frozen_spot ()
{
    frozen_pb::SpotRouteFence target;
    fill_frozen_target (target);
    target.set_spot_id ("spot");
    target.set_spot_object_generation (4);
    return target;
}

inline frozen_pb::ActorRouteFence frozen_actor ()
{
    frozen_pb::ActorRouteFence target;
    fill_frozen_target (target);
    target.set_actor_id ("actor");
    target.set_actor_object_generation (3);
    return target;
}

inline frozen_pb::ActorMembershipSnapshot frozen_membership ()
{
    frozen_pb::ActorMembershipSnapshot value;
    value.set_actor_id ("actor");
    value.set_actor_object_generation (3);
    value.set_membership_spot_id ("spot");
    value.set_membership_spot_object_generation (4);
    return value;
}

inline nlohmann::json load_fixture (const char *path)
{
    std::ifstream input (path);
    assert (input.good ());
    return nlohmann::json::parse (input);
}

inline nlohmann::json load_service_golden (std::string_view name)
{
    return load_fixture (
      (std::string (ZLINK_SERVICE_CONTROL_V2_GOLDEN_DIR) + '/' + std::string (name)).c_str ());
}

inline std::vector<std::vector<std::uint8_t>> golden_frames (const nlohmann::json &row)
{
    std::vector<std::vector<std::uint8_t>> frames;
    for (const auto &frame : row.at ("framesHex"))
        frames.push_back (from_hex (frame.get<std::string> ()));
    return frames;
}

inline std::vector<std::uint8_t> canonical_head (std::string_view file, std::string_view name)
{
    const auto fixture = load_service_golden (file);
    const auto &rows = fixture.at ("canonical");
    const auto row =
      std::ranges::find_if (rows, [name] (const auto &value) { return value.at ("name") == name; });
    assert (row != rows.end ());
    return golden_frames (*row).front ();
}

template <class Function>
inline void expect_wire_rejection (Function &&decode, std::string_view expected = {})
{
    try {
        (void) decode ();
    }
    catch (const protocol::service_wire_error_t &error) {
        assert (std::string_view (error.what ()).find (expected) != std::string_view::npos);
        return;
    }
    assert (false && "expected service wire rejection");
}

inline frozen_pb::ServiceRecord read_ingress_head (std::span<const std::uint8_t> head,
                                                   std::size_t frames,
                                                   bool has_reply_token,
                                                   std::optional<std::size_t> payload_bytes = std::nullopt)
{
    protocol::route_mesh_ingress_t ingress;
    protocol::read_route_mesh_ingress (head, frames, payload_bytes, has_reply_token, ingress);
    return std::move (ingress.record);
}

inline bool control_has_reply_token (frozen_pb::ServiceRecord::CommandCase kind)
{
    using record_t = frozen_pb::ServiceRecord;
    return kind == record_t::kRelocationPrepare || kind == record_t::kBoundSessionClose
           || kind == record_t::kActorCreate || kind == record_t::kUserSpotCreate
           || kind == record_t::kUserSpotClose;
}

inline protocol::operation_reply_t project_reply (protocol::service_command_t request,
                                                  std::uint64_t correlation,
                                                  const std::vector<std::uint8_t> &head,
                                                  std::span<const std::uint8_t> actor_node = {})
{
    std::vector<zlink::message_t> frames;
    frames.push_back (zlink::message_t::from (head));
    return protocol::complete_service_infrastructure_reply (request, correlation,
                                                            std::move (frames), actor_node);
}
} // namespace service_wire_codec_tests
