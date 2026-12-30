/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/spots/actor_handoff_identity.hpp"

#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/actors/actor.hpp>

#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include <zlink/framework/contracts/codecs/serializer.hpp>

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace zlink::framework::runtime::messaging
{
struct envelope_header_t;
class message_parts_t;
} // namespace zlink::framework::runtime::messaging

namespace zlink::framework::detail
{

void stamp_handoff_actor_route (handoff_metadata_t &metadata,
                                const runtime::protocol::actor_route_fence_t &route,
                                std::optional<std::uint64_t> hop_count = std::nullopt);

runtime::messaging::message_parts_t
encode_legacy_handoff_terminal (runtime::messaging::envelope_header_t header,
                                const handoff_identity_t &identity,
                                const runtime::protocol::actor_route_fence_t &source_fence,
                                const result_t<zlink::message_t> &terminal);

struct spot_actor_admission_route_request_t
{
    static constexpr const char *packet_name = "__zlink.spot.actor.join.admission";

    std::string transfer_id;
    std::string actor_node_rid;
    std::string actor_type;
    std::string actor_id;
    std::uint64_t actor_generation = 0;
    std::uint64_t actor_node_generation = 0;
    std::uint64_t actor_authority_owner_generation = 0;
    std::uint64_t expected_owner_lease_generation = 0;
    std::uint64_t completion_operation_id_high = 0;
    std::uint64_t completion_operation_id_low = 0;
    std::string source_spot_id;
    std::string target_spot_id;
    std::vector<std::uint8_t> payload;
    std::uint64_t target_spot_generation = 0;
    std::uint64_t target_spot_authority_owner_generation = 0;
};

struct spot_actor_admission_route_reply_t
{
    bool accepted = false;
    std::vector<std::uint8_t> payload;
    std::optional<bool> has_reply = std::nullopt;
};

// One preserved in-flight packet carried with the commit (spot-actor §10.2-2).
// The target enqueues these in order before it publishes the committed
// location, so direct packets cannot overtake them (§10.2-3).
struct spot_actor_handoff_packet_t
{
    std::string packet_name_value;
    std::vector<std::uint8_t> payload;
    std::string content_type;
    std::map<std::string, std::string> metadata;
    bool is_request = false;
    handoff_identity_t identity;
};

struct spot_actor_commit_route_request_t
{
    static constexpr const char *packet_name = "__zlink.spot.actor.join.commit";

    std::string transfer_id;
    std::string actor_node_rid;
    std::string actor_type;
    std::string actor_id;
    std::uint64_t actor_generation = 0;
    std::uint64_t actor_authority_owner_generation = 0;
    std::string expected_actor_store_version;
    std::string target_spot_id;
    std::uint64_t target_spot_generation = 0;
    std::string source_mesh_name;
    std::string target_mesh_name;
    std::uint64_t target_node_lifecycle_generation = 0;
    std::string target_owner_id;
    std::uint64_t target_owner_lease_generation = 0;
    std::string source_spot_id;
    std::uint64_t source_spot_generation = 0;
    std::string bound_session_node_rid;
    std::string bound_session_rid;
    std::vector<std::uint8_t> session_relocation_route;
    std::vector<spot_actor_handoff_packet_t> handoff_backlog;
    bool core_transfer = false;
    std::uint64_t core_transfer_id_high = 0;
    std::uint64_t core_transfer_id_low = 0;
    std::uint64_t core_membership_epoch = 0;
    std::uint64_t core_final_sequence = 0;
    std::uint64_t finalize_timeout_ms = 0;
    bool prepare = false;
    bool finalize = false;
};

/* Advertised inbound chunk-size cap (bytes) this node offers for
 * direct-transfer relocation payloads bound for actors admitted through
 * spot_actor_join_route_reply_t. */
inline constexpr std::uint64_t spot_actor_join_advertised_receive_chunk_limit_bytes = 32768;

struct spot_actor_join_route_reply_t
{
    int result_code = 0;
    std::string actor_node_rid;
    std::string actor_type;
    std::string actor_id;
    std::uint64_t actor_generation = 0;
    std::vector<std::uint8_t> payload;
    /* Advertised inbound chunk-size cap for direct-transfer relocation
     * payloads bound for this target (0 = not advertised, tolerant
     * decode). */
    std::uint64_t receive_chunk_limit_bytes = 0;
};

struct spot_actor_packet_route_request_t
{
    static constexpr const char *packet_name = "__zlink.spot.actor.packet";

    std::string actor_node_rid;
    std::string actor_type;
    std::string actor_id;
    std::uint64_t actor_generation = 0;
    std::uint64_t actor_node_generation = 0;
    std::uint64_t actor_authority_owner_generation = 0;
    std::uint64_t actor_owner_lease_generation = 0;
    std::string spot_id;
    std::string packet_name_value;
    std::string content_type = zlink::detail::json_profile::content_type;
    std::uint8_t message_follow_hop_count = 0;
    std::map<std::string, std::string> metadata;
    std::vector<std::uint8_t> payload;
};

struct spot_actor_packet_route_reply_t
{
    bool actor_ref_present = false;
    std::string actor_node_rid;
    std::string actor_type;
    std::string actor_id;
    std::uint64_t actor_generation = 0;
    bool has_reply = false;
    std::vector<std::uint8_t> payload;
};

struct actor_bound_session_route_request_t
{
    static constexpr const char *packet_name = "__zlink.actor.boundSession.send";

    std::string actor_node_rid;
    std::string actor_type;
    std::string actor_id;
    std::uint64_t actor_generation = 0;
    std::string packet_name_value;
    stream_codec_t codec = stream_codec_t::raw;
    std::vector<std::uint8_t> payload;
};

struct actor_bound_session_bind_route_request_t
{
    static constexpr const char *packet_name = "__zlink.actor.boundSession.bind";

    std::string actor_node_rid;
    std::string actor_type;
    std::string actor_id;
    std::uint64_t actor_generation = 0;
    std::string session_node_rid;
};

struct actor_bound_session_route_reply_t
{
    bool accepted = true;
};

// Internal service packets retain their service-wire codec. Definitions stay in the
// implementation file with the wire-field validation.
void to_json (nlohmann::json &json, const spot_actor_admission_route_request_t &value);
void from_json (const nlohmann::json &json, spot_actor_admission_route_request_t &value);
void to_json (nlohmann::json &json, const spot_actor_admission_route_reply_t &value);
void from_json (const nlohmann::json &json, spot_actor_admission_route_reply_t &value);
void to_json (nlohmann::json &json, const spot_actor_handoff_packet_t &value);
void from_json (const nlohmann::json &json, spot_actor_handoff_packet_t &value);
void to_json (nlohmann::json &json, const spot_actor_commit_route_request_t &value);
void from_json (const nlohmann::json &json, spot_actor_commit_route_request_t &value);
void to_json (nlohmann::json &json, const spot_actor_join_route_reply_t &value);
void from_json (const nlohmann::json &json, spot_actor_join_route_reply_t &value);
void to_json (nlohmann::json &json, const spot_actor_packet_route_request_t &value);
void from_json (const nlohmann::json &json, spot_actor_packet_route_request_t &value);
void to_json (nlohmann::json &json, const spot_actor_packet_route_reply_t &value);
void from_json (const nlohmann::json &json, spot_actor_packet_route_reply_t &value);
void to_json (nlohmann::json &json, const actor_bound_session_route_request_t &value);
void from_json (const nlohmann::json &json, actor_bound_session_route_request_t &value);
void to_json (nlohmann::json &json, const actor_bound_session_bind_route_request_t &value);
void from_json (const nlohmann::json &json, actor_bound_session_bind_route_request_t &value);
void to_json (nlohmann::json &json, const actor_bound_session_route_reply_t &value);
void from_json (const nlohmann::json &json, actor_bound_session_route_reply_t &value);

result_t<zlink::message_t> encode_actor_bound_session_frame (stream_codec_t codec,
                                                             std::string packet_name,
                                                             const zlink::message_t &payload);

actor_ref_t actor_ref_from_spot_route (const spot_actor_admission_route_request_t &request,
                                       std::string mesh_name = {});
actor_ref_t actor_ref_from_spot_route (const spot_actor_commit_route_request_t &request,
                                       std::string mesh_name = {});

spot_actor_join_route_reply_t make_spot_actor_join_route_reply (const actor_join_reply_t &reply);

actor_join_reply_t actor_join_reply_from_spot_route (const spot_actor_join_route_reply_t &reply,
                                                     std::string mesh_name = {});

spot_actor_packet_route_request_t make_spot_actor_packet_route_request (
  const actor_ref_t &actor_ref,
  spot_id_t spot_id,
  std::string_view packet_name,
  const zlink::message_t &payload,
  const spot_inbound_message_t &metadata,
  std::optional<runtime::protocol::actor_route_fence_t> target_fence = std::nullopt,
  const handoff_identity_t *identity = nullptr);

actor_ref_t actor_ref_from_spot_route (const spot_actor_packet_route_request_t &request,
                                       std::string mesh_name = {});

actor_bound_session_route_request_t
make_actor_bound_session_route_request (const actor_ref_t &actor_ref,
                                        std::string_view packet_name,
                                        stream_codec_t codec,
                                        const zlink::message_t &payload);

actor_ref_t actor_ref_from_bound_session_route (const actor_bound_session_route_request_t &request,
                                                std::string mesh_name = {});
actor_ref_t
actor_ref_from_bound_session_route (const actor_bound_session_bind_route_request_t &request,
                                    std::string mesh_name = {});

} // namespace zlink::framework::detail

namespace zlink::framework::detail
{
// Service-wire bodies are independent of the application typed JSON profile.
template <typename T> struct spot_service_packet_codec_t
{
    static serializer_t<T> make_serializer ()
    {
        return serializer_t<T> (
          [] (const T &value) {
              return encoded_payload_t::from_string (
                zlink::detail::json_profile::dump (nlohmann::json (value)));
          },
          [] (const encoded_payload_t &payload) {
              const auto bytes = payload.bytes ();
              const auto *begin = reinterpret_cast<const char *> (bytes.data ());
              const auto *end = begin ? begin + bytes.size () : begin;
              return zlink::detail::json_profile::parse (begin, end).template get<T> ();
          },
          zlink::detail::json_profile::content_type);
    }
};
template <>
struct service_packet_codec_t<spot_actor_admission_route_request_t>
    : spot_service_packet_codec_t<spot_actor_admission_route_request_t>
{
};
template <>
struct service_packet_codec_t<spot_actor_admission_route_reply_t>
    : spot_service_packet_codec_t<spot_actor_admission_route_reply_t>
{
};
template <>
struct service_packet_codec_t<spot_actor_handoff_packet_t>
    : spot_service_packet_codec_t<spot_actor_handoff_packet_t>
{
};
template <>
struct service_packet_codec_t<spot_actor_commit_route_request_t>
    : spot_service_packet_codec_t<spot_actor_commit_route_request_t>
{
};
template <>
struct service_packet_codec_t<spot_actor_join_route_reply_t>
    : spot_service_packet_codec_t<spot_actor_join_route_reply_t>
{
};
template <>
struct service_packet_codec_t<spot_actor_packet_route_request_t>
    : spot_service_packet_codec_t<spot_actor_packet_route_request_t>
{
};
template <>
struct service_packet_codec_t<spot_actor_packet_route_reply_t>
    : spot_service_packet_codec_t<spot_actor_packet_route_reply_t>
{
};
template <>
struct service_packet_codec_t<actor_bound_session_route_request_t>
    : spot_service_packet_codec_t<actor_bound_session_route_request_t>
{
};
template <>
struct service_packet_codec_t<actor_bound_session_bind_route_request_t>
    : spot_service_packet_codec_t<actor_bound_session_bind_route_request_t>
{
};
template <>
struct service_packet_codec_t<actor_bound_session_route_reply_t>
    : spot_service_packet_codec_t<actor_bound_session_route_reply_t>
{
};
} // namespace zlink::framework::detail
