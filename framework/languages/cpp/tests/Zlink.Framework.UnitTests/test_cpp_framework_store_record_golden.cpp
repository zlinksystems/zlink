/* SPDX-License-Identifier: Elastic-2.0 */

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iostream>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "../support/cpp_source_root.hpp"
#include "../support/provider_location_repository_test_access.hpp"
#include "runtime/locations/base64.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/sha256.hpp"

#include <chrono>

namespace
{

std::vector<std::byte> bytes (std::string_view value)
{
    const auto *first = reinterpret_cast<const std::byte *> (value.data ());
    return {first, first + value.size ()};
}

std::vector<std::uint8_t> from_hex (const std::string &value)
{
    const auto digit = [] (char ch) -> unsigned char {
        if (ch >= '0' && ch <= '9')
            return static_cast<unsigned char> (ch - '0');
        if (ch >= 'a' && ch <= 'f')
            return static_cast<unsigned char> (ch - 'a' + 10);
        assert (false);
        return 0;
    };
    assert (value.size () % 2 == 0);
    std::vector<std::uint8_t> result;
    result.reserve (value.size () / 2);
    for (std::size_t index = 0; index < value.size (); index += 2)
        result.push_back (
          static_cast<std::uint8_t> ((digit (value[index]) << 4) | digit (value[index + 1])));
    return result;
}

std::string unescape_nul (std::string value)
{
    const std::string marker = "\\u0000";
    std::size_t position = 0;
    while ((position = value.find (marker, position)) != std::string::npos) {
        value.replace (position, marker.size (), std::string (1, '\0'));
        position += 1;
    }
    return value;
}

}

int main (int, char **)
{
    std::ifstream fixture (zlink::framework::test::wire_golden ("store-record-v1.json"));
    assert (fixture.good ());
    const auto root = nlohmann::json::parse (fixture);
    const auto &key_derivations = root.at ("keyDerivation");
    const auto request_key_vector =
      std::find_if (key_derivations.begin (), key_derivations.end (),
                    [] (const auto &vector) { return vector.at ("record") == "creation-request"; });
    if (request_key_vector == key_derivations.end ()) {
        std::cerr << "creation-request golden key vector is missing\n";
        return 1;
    }

    // Round-trip authority payloads through the production base64 codec, and confirm it's the standard ('+'/'/')
    // alphabet, not URL-safe -- both authority vectors' payloads contain
    // '+', which a URL-safe decoder would reject.
    bool checked_base64_payload = false;
    for (const auto &vector : root.at ("valueVectors").at ("genericOpaqueRecord")) {
        if (vector.at ("tombstone").get<bool> () || !vector.at ("decoded").contains ("payload"))
            continue;
        const auto payload_b64 = vector.at ("decoded").at ("payload").get<std::string> ();
        const auto decoded_payload = zlink::framework::runtime::base64_decode (payload_b64);
        const auto reencoded = zlink::framework::runtime::base64_encode (decoded_payload);
        assert (reencoded == payload_b64);
        checked_base64_payload = true;
    }
    assert (checked_base64_payload);

    for (const auto &key : root.at ("keyDerivation")) {
        const auto preimage_hex = key.at ("preimageHex").get<std::string> ();
        const auto raw = from_hex (preimage_hex);
        std::vector<std::byte> preimage_bytes;
        preimage_bytes.reserve (raw.size ());
        for (const auto byte : raw)
            preimage_bytes.push_back (static_cast<std::byte> (byte));
        const auto digest = zlink::framework::runtime::sha256 (preimage_bytes);
        std::string digest_hex;
        static const char digits[] = "0123456789abcdef";
        for (const auto byte : digest) {
            const auto value = std::to_integer<unsigned char> (byte);
            digest_hex.push_back (digits[value >> 4]);
            digest_hex.push_back (digits[value & 0x0f]);
        }
        assert (digest_hex == key.at ("sha256Hex").get<std::string> ());
    }

    // Drive the owner-lease record through the production writer
    // (provider_location_repository_t::claim_owner_lease) and byte-compare it
    // with the golden's jsonBytesHex. Records that no Value condition reads
    // are field-compared in the block below.
    {
        using namespace zlink::framework;
        using namespace zlink::framework::runtime;

        auto empty = zlink::framework::detail::in_memory_location_store_access_t::create_empty ();
        auto &store = *empty;
        provider_location_repository_t repository (store);
        repository.configure_release_wait (std::chrono::milliseconds::zero ());

        // provider_location_repository_t's private owner-generation counter
        // key (framework/src/runtime/locations/provider_location_repository
        // .hpp, `counter_key`: "zlink:v11:owner-counter"). It is
        // provider-private, not part of the cross-language contract --
        // pre-seeding it here is test setup (to reach the golden vector's
        // leaseGeneration "5" deterministically), not a protocol
        // assumption.
        const store_key_t counter_key{"zlink:v11:owner-counter"};
        const std::string five = "5";
        std::vector<std::byte> counter_bytes (five.size ());
        for (std::size_t index = 0; index < five.size (); ++index)
            counter_bytes[index] = static_cast<std::byte> (five[index]);
        const auto seeded =
          store
            .write ({.conditions = {store_missing_condition_t{counter_key}},
                     .mutations = {store_put_t{counter_key, counter_bytes, std::nullopt}}})
            .result ()
            .value ();
        assert (std::holds_alternative<store_write_applied_t> (seeded));

        const auto claimed =
          repository.claim_owner_lease ("owner-a", std::chrono::seconds (30)).result ().value ();
        const auto *claim = std::get_if<owner_lease_claimed_t> (&claimed);
        assert (claim != nullptr);
        assert (claim->token.owner_id == "owner-a");
        assert (claim->token.lease_generation == 5);

        // key_owner(owner_id) == preimage({"owner-lease", owner_id}) ==
        // "owner-lease\0" + owner_id -- exactly the golden's own "owner-lease"
        // keyDerivation preimage, so this is not a guess at the provider's
        // private key scheme.
        const std::string owner_key_value = std::string ("owner-lease") + '\0' + "owner-a";
        const auto stored = store.read ({owner_key_value}).result ().value ();
        const auto *found = std::get_if<store_found_t> (&stored);
        assert (found != nullptr);

        const auto &owner_lease_vector = root.at ("valueVectors").at ("genericOpaqueRecord").at (4);
        assert (owner_lease_vector.at ("name").get<std::string> () == "ownerLease-expired");

        // Byte-compare against the golden's jsonBytesHex. The owner lease is
        // checked with a Value condition (01-location-runtime §3.1), so a
        // host's lease bytes must equal the bytes every other language writes
        // for the same (OwnerId, LeaseGeneration).
        const auto expected = from_hex (owner_lease_vector.at ("jsonBytesHex").get<std::string> ());
        assert (found->value.bytes.size () == expected.size ());
        assert (std::equal (expected.begin (), expected.end (), found->value.bytes.begin (),
                            [] (std::uint8_t left, std::byte right) {
                                return left == std::to_integer<std::uint8_t> (right);
                            }));
    }

    // Drive both marker variants through the production ACK path. The marker
    // and revision bytes come from the shared wire golden; the resulting key
    // and ACK bytes must match the same fixture after a real lease renewal.
    {
        using namespace zlink::framework;
        using namespace zlink::framework::runtime;
        const auto &vectors = root.at ("valueVectors").at ("genericOpaqueRecord");
        const auto value_vector = [&] (std::string_view name) -> const nlohmann::json & {
            const auto found = std::find_if (vectors.begin (), vectors.end (), [&] (const auto &v) {
                return v.at ("name").template get<std::string> () == name;
            });
            assert (found != vectors.end ());
            return *found;
        };
        const auto key_preimage = [&] (std::string_view record) {
            const auto found = std::find_if (
              key_derivations.begin (), key_derivations.end (), [&] (const auto &key) {
                  return key.at ("record").template get<std::string> () == record;
              });
            assert (found != key_derivations.end ());
            const auto raw = from_hex (found->at ("preimageHex").get<std::string> ());
            return std::string (reinterpret_cast<const char *> (raw.data ()), raw.size ());
        };
        const auto fixture_bytes = [] (const nlohmann::json &vector) {
            const auto raw = from_hex (vector.at ("jsonBytesHex").get<std::string> ());
            std::vector<std::byte> bytes;
            bytes.reserve (raw.size ());
            for (const auto byte : raw)
                bytes.push_back (static_cast<std::byte> (byte));
            return bytes;
        };
        const auto &revision_vector = value_vector ("authorityIsolationRevision");
        const auto &ack_vector = value_vector ("authorityIsolationAck");
        for (const auto marker_name :
             {"authorityIsolationMarker-pending", "authorityIsolationMarker-confirmed"}) {
            auto empty =
              zlink::framework::detail::in_memory_location_store_access_t::create_empty ();
            auto &store = *empty;
            provider_location_repository_t repository (store);
            const store_key_t owner_counter{"zlink:v11:owner-counter"};
            const auto counter_write =
              store
                .write ({{store_missing_condition_t{owner_counter}},
                         {store_put_t{owner_counter, bytes ("5"), std::nullopt}}})
                .result ()
                .value ();
            assert (std::holds_alternative<store_write_applied_t> (counter_write));
            const auto claimed = repository.claim_owner_lease ("owner-a", std::chrono::seconds (30))
                                   .result ()
                                   .value ();
            const auto *token = std::get_if<owner_lease_claimed_t> (&claimed);
            assert (token != nullptr && token->token.lease_generation == 5);

            const store_key_t revision_key{key_preimage ("authority-isolation-revision")};
            const store_key_t marker_key{key_preimage ("authority-isolation")};
            const auto marker_write =
              store
                .write (
                  {{store_missing_condition_t{revision_key}, store_missing_condition_t{marker_key}},
                   {store_put_t{revision_key, fixture_bytes (revision_vector), std::nullopt},
                    store_put_t{marker_key, fixture_bytes (value_vector (marker_name)),
                                std::nullopt}}})
                .result ()
                .value ();
            assert (std::holds_alternative<store_write_applied_t> (marker_write));

            const auto isolation_scan =
              provider_location_repository_test_access_t::scan_isolation (repository)
                .result ()
                .value ();
            const auto *revision_condition =
              std::get_if<store_version_condition_t> (&isolation_scan.first);
            assert (revision_condition != nullptr
                    && revision_condition->key.value == revision_key.value);
            assert (isolation_scan.second.size () == 1
                    && isolation_scan.second.front ().key.value == marker_key.value
                    && isolation_scan.second.front ().value.bytes
                         == fixture_bytes (value_vector (marker_name)));

            const auto renewed =
              repository.renew_owner_lease (token->token, std::chrono::seconds (30))
                .result ()
                .value ();
            assert (std::holds_alternative<owner_lease_renewed_t> (renewed));
            provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
            const store_key_t ack_key{key_preimage ("authority-isolation-ack")};
            const auto ack = store.read (ack_key).result ().value ();
            const auto *found = std::get_if<store_found_t> (&ack);
            assert (found != nullptr);
            assert (found->value.bytes == fixture_bytes (ack_vector));
        }
    }

    // Checklist C-4d: extend the finding-3 pattern above to the mesh
    // descriptor and authority real writers now that provider_location_
    // repository.hpp's encode_mesh_record/encode(mesh_node_descriptor_t)/
    // encode_authority/encode_allocation/encode_bundle have been aligned to
    // §2.4's canonical field names (camelCase, generation-typed strings,
    // objectKind/policy/objectRole/state spelled out, no rid/nodeGeneration/
    // role/storeVersion/generation provider-internal aliases).
    {
        using namespace zlink::framework;
        using namespace zlink::framework::runtime;

        auto empty = zlink::framework::detail::in_memory_location_store_access_t::create_empty ();
        auto &store = *empty;
        provider_location_repository_t repository (store);
        repository.configure_release_wait (std::chrono::milliseconds::zero ());

        // Pre-seed the owner-lease counter (provider-private, same as the
        // owner-lease block above) to reach the golden's leaseGeneration "5"
        // deterministically.
        const store_key_t owner_counter_key{"zlink:v11:owner-counter"};
        const std::string five = "5";
        std::vector<std::byte> five_bytes (five.size ());
        for (std::size_t index = 0; index < five.size (); ++index)
            five_bytes[index] = static_cast<std::byte> (five[index]);
        assert (std::holds_alternative<store_write_applied_t> (
          store
            .write ({.conditions = {store_missing_condition_t{owner_counter_key}},
                     .mutations = {store_put_t{owner_counter_key, five_bytes, std::nullopt}}})
            .result ()
            .value ()));

        const auto claimed =
          repository.claim_owner_lease ("owner-a", std::chrono::seconds (30)).result ().value ();
        const auto *claim = std::get_if<owner_lease_claimed_t> (&claimed);
        assert (claim != nullptr);
        assert (claim->token.owner_id == "owner-a");
        assert (claim->token.lease_generation == 5);

        // The golden's meshNodeDescriptor/authority-actor/authority-spot
        // vectors all reference the same mesh node (mesh "main", routing id
        // hex "01020304"), so build it once. object_creation_target_t's
        // node_rid_t is a raw-bytes opaque string (read_target_descriptor
        // reconstructs it via zlink::routing_id_t::from(std::string(...)),
        // NOT from_hex/to_string's printable/numeric special-casing), so the
        // target below is built from the identical 4 raw bytes as the
        // descriptor's routing id -- not routing_id_t::to_string(), which
        // would round-trip a 4-byte id through a decimal string instead and
        // silently point reservations at the wrong store key.
        const std::array<std::uint8_t, 4> rid_bytes{0x01, 0x02, 0x03, 0x04};
        const auto mesh_rid = zlink::routing_id_t::from (rid_bytes.data (), rid_bytes.size ());
        assert (mesh_rid.to_hex () == "01020304");
        const std::string rid_raw (reinterpret_cast<const char *> (rid_bytes.data ()),
                                   rid_bytes.size ());

        mesh_node_descriptor_t descriptor;
        descriptor.mesh_name = "main";
        descriptor.rid = mesh_rid;
        descriptor.lifecycle_generation = 1;
        descriptor.descriptor_revision = 3;
        descriptor.endpoint = "tcp://node-a:5000";
        descriptor.entry_spot_id = "entry-1";
        descriptor.channel_weights = {{"billing", 100}};
        descriptor.application_version = 2;
        descriptor.object_capabilities = {{placement_object_kind_t::actor, "chat",
                                           maintenance_policy_kind_t::disabled, false, 0, true},
                                          {placement_object_kind_t::user_spot, "game",
                                           maintenance_policy_kind_t::snapshot, true, 500}};
        descriptor.object_role = object_role_t::server;
        descriptor.placement_weight = 100;
        descriptor.capacity.actors = {3, 1, 0};
        descriptor.capacity.spots = {2, 0, 100};
        descriptor.capacity.spot_types = {
          {placement_object_kind_t::user_spot, "game", {2, 0, 100}}};
        descriptor.activation_concurrency = {0, 128};
        descriptor.state = framework_runtime_state_t::serving;
        descriptor.security_identity = "node-a-identity";
        descriptor.owner_id = claim->token.owner_id;
        descriptor.lease_generation = claim->token.lease_generation;
        descriptor.updated_at =
          std::chrono::system_clock::time_point (std::chrono::milliseconds (1700000000000));

        const auto stored_descriptor =
          repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
            .result ()
            .value ();
        assert (stored_descriptor.status == location_write_status_t::stored);

        // key_mesh(mesh_name, rid) ==
        // preimage({"mesh-node", mesh_name, rid.to_hex()}) -- exactly the
        // golden's own "mesh-node" keyDerivation preimage.
        const std::string mesh_key_value =
          std::string ("mesh-node") + '\0' + "main" + '\0' + "01020304";
        const auto mesh_stored = store.read ({mesh_key_value}).result ().value ();
        const auto *mesh_found = std::get_if<store_found_t> (&mesh_stored);
        assert (mesh_found != nullptr);

        const auto &mesh_vector = root.at ("valueVectors").at ("genericOpaqueRecord").at (0);
        assert (mesh_vector.at ("name").get<std::string> () == "meshNodeDescriptor-normal");
        const auto mesh_produced = nlohmann::json::parse (
          std::string (reinterpret_cast<const char *> (mesh_found->value.bytes.data ()),
                       mesh_found->value.bytes.size ()));
        assert (mesh_produced == mesh_vector.at ("decoded"));

        // authority-actor-normal (index 5): reserve then commit an actor
        // against the mesh node above, reaching state=active with
        // pendingCreation reset to null -- exactly what reserve()+commit()
        // legitimately produce. Spec 22 §7's golden counter vectors seed
        // the next values 7 and 3, then require bare-decimal rows 8 and 4.
        const auto seed_counter = [&] (std::string_view key, std::string_view value) {
            assert (std::holds_alternative<store_write_applied_t> (
              store
                .write ({.conditions = {store_missing_condition_t{store_key_t{std::string (key)}}},
                         .mutations = {store_put_t{store_key_t{std::string (key)}, bytes (value),
                                                   std::nullopt}}})
                .result ()
                .value ()));
        };
        seed_counter (std::string ("zlink:v12:object-counter") + '\0' + "actor" + '\0' + "user:42",
                      "7");
        seed_counter (std::string ("zlink:v12:authority-owner-counter") + '\0' + "actor" + '\0'
                        + "user:42",
                      "3");

        object_creation_target_t target{"main", node_rid_t::from_string (rid_raw), 1, claim->token};
        object_reserve_request_t actor_request;
        actor_request.key = {placement_object_kind_t::actor, "user:42"};
        actor_request.intent.stable_type = "chat";
        actor_request.target = target;
        actor_request.creating_payload = {std::byte{0}};
        actor_request.creation_request = bytes (std::string_view ("\x00\x01\x7f\x80\xff", 5));
        actor_request.capacity_bundle.actor_slots = 1;
        const auto reserved = repository.reserve (actor_request).result ().value ();
        const auto *reservation = std::get_if<object_reserved_t> (&reserved);
        assert (reservation != nullptr);
        assert (reservation->fence.object_generation == 7);
        assert (reservation->fence.authority_owner_generation == 3);
        assert (reservation->creating.pending_creation);
        auto pending = *reservation->creating.pending_creation;
        // Target-owned creation (§7): Reserve no longer persists creation-request records
        // or populates legacy request metadata on pendingCreation.
        assert (!pending.reservation_id.empty ());
        assert (pending.request_content_reference.empty ());
        assert (pending.request_encoded_size == 0);
        assert (!repository.read_creation_request (pending).result ().value ());

        // Verify the shared request key vector derivation stays exact.
        const auto request_key_raw =
          from_hex (request_key_vector->at ("preimageHex").get<std::string> ());
        const auto request_key_value = std::string (
          reinterpret_cast<const char *> (request_key_raw.data ()), request_key_raw.size ());
        assert (request_key_value
                == unescape_nul (request_key_vector->at ("preimagePrintable").get<std::string> ()));
        pending.reservation_id = "r1";
        assert (!repository.read_creation_request (pending).result ().value ());

        const auto object_counter = std::get<store_found_t> (
          store
            .read ({std::string ("zlink:v12:object-counter") + '\0' + "actor" + '\0' + "user:42"})
            .result ()
            .value ());
        const auto authority_owner_counter =
          std::get<store_found_t> (store
                                     .read ({std::string ("zlink:v12:authority-owner-counter")
                                             + '\0' + "actor" + '\0' + "user:42"})
                                     .result ()
                                     .value ());
        assert (object_counter.value.bytes == bytes ("8"));
        assert (authority_owner_counter.value.bytes == bytes ("4"));

        const auto ready_payload = base64_decode ("3q2+78r+8A0=");
        const auto committed =
          repository.commit ({actor_request.key, reservation->fence, ready_payload})
            .result ()
            .value ();
        const auto *created = std::get_if<object_committed_t> (&committed);
        assert (created != nullptr);
        assert (created->ready.payload == ready_payload);

        const std::string actor_authority_key_value =
          std::string ("authority") + '\0' + "actor" + '\0' + "user:42";
        const auto actor_stored = store.read ({actor_authority_key_value}).result ().value ();
        const auto *actor_found = std::get_if<store_found_t> (&actor_stored);
        assert (actor_found != nullptr);

        const auto &authority_vector = root.at ("valueVectors").at ("genericOpaqueRecord").at (5);
        assert (authority_vector.at ("name").get<std::string> () == "authority-actor-normal");
        const auto authority_produced = nlohmann::json::parse (
          std::string (reinterpret_cast<const char *> (actor_found->value.bytes.data ()),
                       actor_found->value.bytes.size ()));
        assert (authority_produced == authority_vector.at ("decoded"));

        // The creation terminal key uses the same NUL-delimited preimage builder
        // as the records above. Its value is the terminal envelope itself.
        object_reserve_request_t terminal_request = actor_request;
        terminal_request.key.global_id = "user:43";
        const auto terminal_reserve = repository.reserve (terminal_request).result ().value ();
        const auto *terminal_fence = std::get_if<object_reserved_t> (&terminal_reserve);
        if (terminal_fence == nullptr) {
            std::cerr << "creation terminal golden reservation failed\n";
            return 1;
        }
        const auto node_terminal_raw =
          from_hex ("01000000250000000000000000010200180f6163746f722d63616e6f6e6963616c"
                    "000000000000000100");
        std::vector<std::byte> node_terminal;
        node_terminal.reserve (node_terminal_raw.size ());
        for (const auto byte : node_terminal_raw)
            node_terminal.push_back (static_cast<std::byte> (byte));
        const creation_operation_identity_t terminal_operation{
          node_rid_t::from_string (rid_raw), 7, {0x2a, 1}};
        const creation_terminal_publication_t terminal_publication{
          terminal_operation, node_terminal,
          std::chrono::system_clock::now () + std::chrono::minutes (1)};
        const auto terminal_result =
          repository
            .complete_creation ({terminal_request.key, terminal_fence->fence,
                                 object_creation_completed_t{ready_payload, terminal_publication}})
            .result ()
            .value ();
        if (!std::holds_alternative<object_creation_completed_result_t> (terminal_result)) {
            std::cerr << "creation terminal golden publication failed\n";
            return 1;
        }
        const auto terminal_key_vector =
          std::find_if (key_derivations.begin (), key_derivations.end (), [] (const auto &vector) {
              return vector.at ("record").template get<std::string> () == "creation-terminal";
          });
        if (terminal_key_vector == key_derivations.end ()) {
            std::cerr << "creation terminal golden key vector is missing\n";
            return 1;
        }
        const auto terminal_key_raw =
          from_hex (terminal_key_vector->at ("preimageHex").template get<std::string> ());
        const std::string terminal_key_value (
          reinterpret_cast<const char *> (terminal_key_raw.data ()), terminal_key_raw.size ());
        const auto terminal_stored = store.read ({terminal_key_value}).result ().value ();
        const auto *terminal_found = std::get_if<store_found_t> (&terminal_stored);
        if (terminal_found == nullptr) {
            std::cerr << "creation terminal golden key does not match production\n";
            return 1;
        }
        if (terminal_found->value.bytes != node_terminal) {
            std::cerr << "creation terminal golden value is not the envelope bytes\n";
            return 1;
        }

        // authority-spot-normal (index 6) is NOT driven through the real
        // writer here: its reservationId "reservation-1" has no "-<owner
        // generation>" suffix, but reserve_once always mints
        // "reservation-<objectGeneration>-<authorityOwnerGeneration>", and
        // its state:"active" coexists with a populated pendingCreation,
        // which reserve()+commit() never produce together (commit() clears
        // pendingCreation exactly when it sets state to active). Both are
        // therefore unreachable through the legitimate reserve/commit state
        // machine -- this vector looks hand-authored rather than sampled
        // from a real writer, so per the checklist C-4d handoff notes this
        // is reported, not forced: encode_allocation/encode_bundle/
        // encode_pending's *shapes* are exercised and golden-matched above
        // via the actor vector (which shares every field golden fixture's
        // shape with the spot vector except objectKind/spotType), but the
        // spot vector's exact byte content is not independently verified by
        // a real-writer round trip.
    }

    return 0;
}
