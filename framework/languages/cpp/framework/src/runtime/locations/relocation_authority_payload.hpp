/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/location_repository.hpp"
#include "runtime/stateful/object_ref.hpp"

#include <array>
#include <charconv>
#include <optional>
#include <stdexcept>
#include <string_view>

namespace zlink::framework::runtime::stateful
{
using inventory_digest_t = std::array<std::uint8_t, 32>;

struct authority_relocation_reference_t
{
    object_ref_t source;
    object_ref_t target;
    std::string relocation_reference;
    std::uint32_t checksum_crc32c = 0;
    // Actor Join uses this digest.
    inventory_digest_t inventory_digest{};
    location_owner_token_t target_owner;
    std::vector<std::byte> application_payload;
    // Store result evidence; excluded from the relocation payload encoding.
    std::optional<authority_snapshot_t> ready;
    std::string committed_relocation_id;
    std::uint64_t committed_target_attempt = 0;
    std::uint64_t committed_target_node_generation = 0;
};

class authority_relocation_payload_codec_t
{
  public:
    static std::string
    make_restore_identity_reference (std::uint64_t high, std::uint64_t low, std::uint64_t attempt)
    {
        return "direct:" + std::to_string (high) + ":" + std::to_string (low) + ":"
               + std::to_string (attempt);
    }

    static std::optional<std::array<std::uint64_t, 3>>
    parse_restore_identity_reference (std::string_view reference)
    {
        constexpr std::string_view prefix{"direct:"};
        if (!reference.starts_with (prefix))
            return std::nullopt;
        const auto first = reference.find (':', prefix.size ());
        const auto second =
          first == std::string_view::npos ? first : reference.find (':', first + 1);
        if (first == std::string_view::npos || second == std::string_view::npos)
            return std::nullopt;
        std::array<std::uint64_t, 3> values{};
        const auto parse = [] (std::string_view text, std::uint64_t &value) {
            const auto result = std::from_chars (text.data (), text.data () + text.size (), value);
            return result.ec == std::errc{} && result.ptr == text.data () + text.size ();
        };
        if (!parse (reference.substr (prefix.size (), first - prefix.size ()), values[0])
            || !parse (reference.substr (first + 1, second - first - 1), values[1])
            || !parse (reference.substr (second + 1), values[2]))
            return std::nullopt;
        return values;
    }

    static bool matches_restore_identity (
      const authority_relocation_reference_t &current,
      const object_ref_t &source,
      const object_ref_t &target,
      std::uint64_t target_node_generation,
      const location_owner_token_t &target_owner,
      std::string_view reference,
      std::uint32_t checksum,
      std::optional<std::uint64_t> expected_authority_owner_generation = std::nullopt)
    {
        if (current.target.kind != target.kind || current.target.key != target.key
            || current.target.object_generation != target.object_generation
            || current.target.mesh_name != target.mesh_name
            || current.target.node_id != target.node_id
            || current.target.authority_owner_generation <= source.authority_owner_generation
            || current.target_owner.owner_id != target_owner.owner_id
            || current.target_owner.lease_generation != target_owner.lease_generation)
            return false;
        if (current.committed_relocation_id.empty ()) {
            if (current.relocation_reference.empty () && current.ready
                && (!current.ready->aggregate || !current.ready->aggregate->relocation)) {
                const bool owner_generation_matches =
                  expected_authority_owner_generation
                    ? current.target.authority_owner_generation
                        == *expected_authority_owner_generation
                    : current.target.authority_owner_generation > source.authority_owner_generation;
                return owner_generation_matches
                       && current.ready->allocation.target.node_lifecycle_generation
                            == target_node_generation;
            }
            return current.source == source && current.relocation_reference == reference
                   && current.checksum_crc32c == checksum;
        }
        if (current.source.kind != source.kind || current.source.key != source.key
            || current.source.object_generation != source.object_generation
            || current.source.mesh_name != source.mesh_name
            || current.source.node_id != source.node_id
            || current.committed_target_node_generation != target_node_generation)
            return false;
        const auto identity = parse_restore_identity_reference (reference);
        if (!identity)
            return false;
        return current.committed_relocation_id
                 == zlink::framework::runtime::authority_aggregate_codec::wire_uuid ((*identity)[0],
                                                                                     (*identity)[1])
               && current.committed_target_attempt == (*identity)[2];
    }

    static bool same_settlement_identity (const authority_relocation_reference_t &left,
                                          const authority_relocation_reference_t &right)
    {
        if (left.target.node_id != right.target.node_id
            || left.target.mesh_name != right.target.mesh_name
            || left.target_owner.owner_id != right.target_owner.owner_id
            || left.target_owner.lease_generation != right.target_owner.lease_generation)
            return false;
        if (!left.committed_relocation_id.empty () || !right.committed_relocation_id.empty ())
            return !left.committed_relocation_id.empty ()
                   && left.committed_relocation_id == right.committed_relocation_id
                   && left.committed_target_attempt == right.committed_target_attempt
                   && left.committed_target_node_generation
                        == right.committed_target_node_generation
                   && left.ready->aggregate->encoded.at ("relocation").at ("sourceInventorySha256")
                        == right.ready->aggregate->encoded.at ("relocation")
                             .at ("sourceInventorySha256");
        return left.relocation_reference == right.relocation_reference
               && left.checksum_crc32c == right.checksum_crc32c
               && left.inventory_digest == right.inventory_digest;
    }

    static std::optional<authority_relocation_reference_t> decode_committed (
      const authority_snapshot_t &snapshot, object_kind_t kind, const std::string &key)
    {
        try {
            if (!snapshot.aggregate || !snapshot.aggregate->relocation)
                return std::nullopt;
            const auto &aggregate = snapshot.aggregate->encoded.at ("relocation");
            authority_aggregate_codec::validate_sha256 (aggregate, "sourceInventorySha256");
            const auto &target = aggregate.at ("target");
            if (target.is_null ())
                return std::nullopt;
            const auto &target_owner = target.at ("ownerId").get_ref<const std::string &> ();
            const auto target_lease =
              std::stoull (target.at ("ownerLeaseGeneration").get_ref<const std::string &> ());
            const auto target_node = target.at ("nodeRid").get_ref<const std::string &> ();
            const auto target_generation =
              std::stoull (target.at ("nodeGeneration").get_ref<const std::string &> ());
            std::string mesh_name;
            std::string node_id;
            std::uint64_t node_generation = 0;
            if (kind == object_kind_t::actor) {
                const auto payload =
                  runtime::decode_direct_actor_authority_payload (snapshot.payload);
                if (!payload || payload->state != runtime::actor_authority_state_t::ready
                    || payload->actor_id != key)
                    return std::nullopt;
                mesh_name = payload->mesh_name;
                node_id = payload->node_rid.value ();
                node_generation = payload->node_generation;
            } else if (kind == object_kind_t::user_spot) {
                const auto payload =
                  runtime::decode_direct_user_spot_authority_payload (snapshot.payload);
                if (!payload || payload->state != runtime::user_spot_authority_state_t::ready
                    || payload->spot_id != key)
                    return std::nullopt;
                mesh_name = payload->mesh_name;
                node_id = payload->node_rid.value ();
                node_generation = payload->node_generation;
            } else {
                const auto payload =
                  runtime::decode_instance_spot_authority_payload (snapshot.payload);
                if (!payload || payload->state != runtime::instance_spot_authority_state_t::ready
                    || payload->spot_id != key)
                    return std::nullopt;
                mesh_name = payload->mesh_name;
                node_id = payload->node_rid.value ();
                node_generation = payload->node_generation;
            }
            if (snapshot.owner.owner_id != target_owner
                || static_cast<std::uint64_t> (snapshot.owner.lease_generation) != target_lease
                || zlink::routing_id_t::from (node_id).to_hex () != target_node
                || node_generation != target_generation)
                return std::nullopt;
            const auto relocation_id = aggregate.at ("relocationId").get<std::string> ();
            const auto attempt =
              std::stoull (target.at ("attemptGeneration").get_ref<const std::string &> ());
            const auto &source_fence = aggregate.at ("source");
            const auto source_owner_generation = std::stoull (
              source_fence.at ("ownerLeaseGeneration").get_ref<const std::string &> ());
            object_ref_t source{
              kind,
              key,
              snapshot.object_generation,
              source_owner_generation,
              mesh_name,
              zlink::routing_id_t::from_hex (source_fence.at ("nodeRid").get<std::string> ())
                .to_string ()};
            object_ref_t current{
              kind,      key,    snapshot.object_generation, snapshot.authority_owner_generation,
              mesh_name, node_id};
            auto reference = authority_relocation_reference_t{
              source, current, {}, 0, {}, snapshot.owner, snapshot.payload, snapshot};
            reference.committed_relocation_id = relocation_id;
            reference.committed_target_attempt = attempt;
            reference.committed_target_node_generation = target_generation;
            return reference;
        }
        catch (const std::exception &) {
            return std::nullopt;
        }
    }

    // Read a canonical Actor authority without a committed relocation marker.
    static std::optional<authority_relocation_reference_t>
    decode (const authority_snapshot_t &snapshot)
    {
        if (const auto projection = runtime::decode_actor_authority_payload (
              snapshot.payload, snapshot.object_generation)) {
            object_ref_t target{object_kind_t::actor,
                                std::string (projection->actor.actor_id ().value ()),
                                snapshot.object_generation,
                                snapshot.authority_owner_generation,
                                std::string (projection->actor.mesh_name ()),
                                std::string (projection->actor.node_rid ().value ())};
            auto source = target;
            if (source.authority_owner_generation != 0)
                --source.authority_owner_generation;
            return authority_relocation_reference_t{
              std::move (source), std::move (target), {},      0, {},
              snapshot.owner,     snapshot.payload,   snapshot};
        }
        return std::nullopt;
    }
};
} // namespace zlink::framework::runtime::stateful
