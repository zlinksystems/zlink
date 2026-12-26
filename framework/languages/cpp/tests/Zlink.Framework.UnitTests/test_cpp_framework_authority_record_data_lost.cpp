/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/base64.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "../support/scope_exit.hpp"
#include "../support/provider_location_repository_test_access.hpp"
#include <chrono>
#include <algorithm>
#include <condition_variable>
#include <iostream>
#include <mutex>
#include <nlohmann/json.hpp>
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/diagnostics/process_telemetry_delivery.hpp"
#include <zlink/framework/contracts/dispatch/task.hpp>

int main (int, char **)
{
    zlink::framework::completion_owner_t completion_owner;
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    using nlohmann::json;
    const auto payload = encode_user_spot_authority_payload ({user_spot_authority_state_t::ready,
                                                              "room", "spot", "owner", 2, "mesh",
                                                              node_rid_t::from_string ("node"), 3});
    const json capacity = {
      {"actors", 0},
      {"spots", 1},
      {"spotType", {{"objectKind", "userSpot"}, {"stableType", "room"}, {"count", 1}}}};
    const json allocation = {{"state", "active"},
                             {"objectKind", "userSpot"},
                             {"stableType", "room"},
                             {"descriptorLifecycleGeneration", "3"},
                             {"descriptor", {{"meshName", "mesh"}, {"routingIdHex", "6e6f6465"}}},
                             {"capacity", capacity}};
    const json valid = {{"recordVersion", 1},
                        {"ownerId", "owner"},
                        {"ownerLeaseGeneration", "2"},
                        {"objectGeneration", "1"},
                        {"authorityOwnerGeneration", "2"},
                        {"payload", base64_encode (payload)},
                        {"pendingCreation", nullptr},
                        {"allocation", allocation}};
    const auto read = [] (const json &value) {
        const auto text = value.dump ();
        const auto bytes = std::as_bytes (std::span (text));
        const store_found_t row{{{bytes.begin (), bytes.end ()}, {"version"}, {}, {}}};
        const store_key_t key{std::string ("authority") + '\0' + "spot" + '\0' + "spot"};
        in_memory_location_store_t store;
        provider_location_repository_t repository (store);
        return provider_location_repository_test_access_t::decode_authority (repository, key, row);
    };
    if (read (valid).payload != payload)
        return 2;
    const auto reject = [&] (const json &value, std::string_view name) {
        try {
            (void) read (value);
            std::cerr << "FAIL: accepted " << name << '\n';
            return false;
        }
        catch (const framework_exception_t &error) {
            std::cerr << "rejected " << name << '\n';
            return error.kind () == framework_error_kind_t::data_lost;
        }
    };
    auto invalid = valid;
    invalid["objectGeneration"] = 1;
    bool rejected = reject (invalid, "JSON numeric generation");
    invalid = valid;
    invalid["authorityOwnerGeneration"] = "2tail";
    rejected &= reject (invalid, "generation with trailing text");
    invalid = valid;
    invalid["allocation"]["descriptorLifecycleGeneration"] = "03";
    rejected &= reject (invalid, "generation with leading zero");
    invalid = valid;
    invalid["ownerLeaseGeneration"] = "-1";
    rejected &= reject (invalid, "negative owner lease generation");
    invalid = valid;
    invalid["ownerId"] = "";
    rejected &= reject (invalid, "empty owner ID");
    invalid = valid;
    invalid["allocation"]["descriptor"]["routingIdHex"] = "6E6f6465";
    rejected &= reject (invalid, "non-canonical routing ID hex");
    for (const auto *kind : {"userSpot", "instanceSpot"}) {
        const auto instance = std::string_view (kind) == "instanceSpot";
        for (const bool reserved : {false, true}) {
            const auto description = std::string (kind) + (reserved ? " reserved" : " active");
            auto spot_row = valid;
            spot_row["allocation"]["objectKind"] = kind;
            spot_row["allocation"]["capacity"]["spotType"]["objectKind"] = kind;
            if (reserved) {
                spot_row["allocation"]["state"] = "reserved";
                // Only an Actor or a User Spot stores its creation request (§3.4).
                spot_row["pendingCreation"] = {{"reservationId", "r"}};
                if (!instance)
                    spot_row["pendingCreation"].update (
                      {{"requestContentReference", "inline-v1:AQ"},
                       {"requestSha256", std::string (64, '0')},
                       {"requestEncodedSize", 1}});
            }
            auto spot_payload =
              instance
                ? encode_instance_spot_authority_payload (
                    {reserved ? instance_spot_authority_state_t::cold_activating
                              : instance_spot_authority_state_t::ready,
                     "room", "spot", "owner", 2, "mesh", node_rid_t::from_string ("node"), 3})
                : encode_user_spot_authority_payload (
                    {reserved ? user_spot_authority_state_t::creating
                              : user_spot_authority_state_t::ready,
                     "room", "spot", "owner", 2, "mesh", node_rid_t::from_string ("node"), 3});
            spot_row["payload"] = base64_encode (spot_payload);
            if (read (spot_row).payload != spot_payload)
                return 2;
            spot_payload.back () ^= std::byte{1};
            spot_row["payload"] = base64_encode (spot_payload);
            rejected &= reject (spot_row, description + " ZLAU checksum");
        }
    }
    auto closing_row = valid;
    closing_row["allocation"]["objectKind"] = "instanceSpot";
    closing_row["allocation"]["capacity"]["spotType"]["objectKind"] = "instanceSpot";
    auto canonical_closing = encode_instance_spot_authority_payload (
      {instance_spot_authority_state_t::closing, "room", "spot", "owner", 2, "mesh",
       node_rid_t::from_string ("node"), 3});
    closing_row["payload"] = base64_encode (canonical_closing);
    if (read (closing_row).payload != canonical_closing)
        return 2;
    canonical_closing.back () ^= std::byte{1};
    closing_row["payload"] = base64_encode (canonical_closing);
    rejected &= reject (closing_row, "Instance Spot Closing ZLAU checksum");
    const auto reject_stored = [&] (json row, std::vector<std::byte> old_payload,
                                    std::string_view name) {
        row["payload"] = base64_encode (old_payload);
        const bool row_rejected = reject (row, name);

        in_memory_location_store_t store;
        provider_location_repository_t repository (store);
        const store_key_t key{std::string ("authority") + '\0' + "spot" + '\0' + "spot"};
        const auto authority_key = spot_authority_key ("spot");
        const auto text = row.dump ();
        const auto bytes = std::as_bytes (std::span (text));
        store_write_request_t seed;
        seed.mutations.push_back (store_put_t{key, {bytes.begin (), bytes.end ()}, std::nullopt});
        const auto seeded = store.write (std::move (seed)).result ().value ();
        const auto &version =
          std::get<store_write_applied_t> (seeded).put_versions.front ().version;
        const auto lookup = repository.read_authority (authority_key).result ();
        const auto deletion =
          repository.compare_exchange_authority (authority_key, version.value, authority_delete_t{})
            .result ();
        const auto after = store.read (key).result ().value ();
        const auto *stored = std::get_if<store_found_t> (&after);
        const bool store_rejected =
          !lookup && lookup.error_kind () == framework_error_kind_t::data_lost && !deletion
          && deletion.error_kind () == framework_error_kind_t::data_lost && stored
          && stored->value.version.value == version.value
          && std::ranges::equal (stored->value.bytes, bytes);
        if (!store_rejected)
            std::cerr << "FAIL: expected DataLost and an unchanged authority row for " << name
                      << '\n';
        return row_rejected && store_rejected;
    };

    constexpr std::string_view closing_text = "zlink:instance-spot:closing:v1\nroom\nspot\n1\n2";
    const auto closing_bytes = std::as_bytes (std::span (closing_text));
    rejected &= reject_stored (closing_row, {closing_bytes.begin (), closing_bytes.end ()},
                               "legacy Instance Spot Closing");

    // ZLRA3 reference for the matching User Spot, followed by its canonical application payload.
    constexpr char reference[] = "ZLRA3\1"
                                 "\0\0\0\4"
                                 "spot"
                                 "\0\0\0\4"
                                 "mesh"
                                 "\0\0\0\4"
                                 "node"
                                 "\0\0\0\0\0\0\0\1"
                                 "\0\0\0\0\0\0\0\1"
                                 "\0\0\0\4"
                                 "mesh"
                                 "\0\0\0\4"
                                 "node"
                                 "\0\0\0\0"
                                 "\0\0\0\0"
                                 "\0\0\0\0\0\0\0\0"
                                 "\0\0\0\0\0\0\0\0"
                                 "\0\0\0\0\0\0\0\0"
                                 "\0\0\0\0\0\0\0\0";
    const auto reference_bytes =
      std::as_bytes (std::span (reference).first (sizeof (reference) - 1));
    std::vector<std::byte> wrapped{reference_bytes.begin (), reference_bytes.end ()};
    const auto size = static_cast<std::uint32_t> (payload.size ());
    for (int shift = 24; shift >= 0; shift -= 8)
        wrapped.push_back (static_cast<std::byte> ((size >> shift) & 0xff));
    wrapped.insert (wrapped.end (), payload.begin (), payload.end ());
    rejected &= reject_stored (valid, std::move (wrapped), "legacy User Spot relocation wrapper");
    {
        in_memory_location_store_t store;
        provider_location_repository_t repository (store);
        const auto key = [] (std::string_view kind, std::string_view id) {
            return store_key_t{std::string ("authority") + '\0' + std::string (kind) + '\0'
                               + std::string (id)};
        };
        const auto good = key ("spot", "spot");
        const auto corrupt = key ("spot", "first");
        const auto actor = key ("actor", "broken");
        auto invalid_actor = valid;
        invalid_actor["allocation"]["objectKind"] = "actor";
        invalid_actor["allocation"]["capacity"] = {
          {"actors", 1}, {"spots", 0}, {"spotType", nullptr}};
        store_write_request_t seed;
        for (const auto &[id, row] : {std::pair{good, valid}, std::pair{corrupt, invalid},
                                      std::pair{actor, invalid_actor}}) {
            const auto text = row.dump ();
            const auto bytes = std::as_bytes (std::span (text));
            seed.mutations.push_back (
              store_put_t{id, {bytes.begin (), bytes.end ()}, std::nullopt});
        }
        (void) store.write (std::move (seed)).result ().value ();
        const auto listing = repository.list_authorities ("zla1:s:", std::nullopt, 8).result ();
        const auto *page = listing ? std::get_if<authority_page_t> (&listing.value ()) : nullptr;
        const bool continued =
          page && page->items.size () == 1
          && page->items.front ().key.value == spot_authority_key ("spot").value;
        if (!continued)
            std::cerr << "FAIL: authority scan did not return the valid row after DataLost\n";
        rejected &= continued;

        using namespace std::chrono_literals;
        namespace stateful = zlink::framework::runtime::stateful;
        const auto source = std::get<owner_lease_claimed_t> (
                              repository.claim_owner_lease ("source-owner", 15s).result ().value ())
                              .token;
        const auto source_rid = zlink::routing_id_t::from ("source");
        const auto publication = repository
                                   .update_mesh_node ({.mesh_name = "mesh",
                                                       .rid = source_rid,
                                                       .lifecycle_generation = 1,
                                                       .descriptor_revision = 1,
                                                       .endpoint = "tcp://127.0.0.1:1",
                                                       .state = framework_runtime_state_t::serving,
                                                       .security_identity = "test",
                                                       .owner_id = source.owner_id,
                                                       .lease_generation = source.lease_generation},
                                                      location_write_intent_t::new_claim)
                                   .result ()
                                   .value ();
        if (publication.status != location_write_status_t::stored)
            return 2;

        const auto resolver = stateful::make_location_store_authority_resolver (repository);
        auto query = stateful::accepted_record_authority_query_t{
          .target = {stateful::object_kind_t::user_spot, "first", 1, 2, "mesh", "node"},
          .source_node_routing_id = source_rid.to_bytes (),
          .source_node_generation = 1,
          .target_node_routing_id = zlink::routing_id_t::from ("node").to_bytes (),
          .target_node_generation = 3,
          .requested_authority_owner_generation = 2,
          .requested_object_generation = 1};
        const auto unreadable = resolver (query).result ();
        const bool data_lost =
          !unreadable && unreadable.error_kind () == framework_error_kind_t::data_lost;
        if (!data_lost)
            std::cerr << "FAIL: ingress resolver must report DataLost for the unreadable row\n";
        rejected &= data_lost;

        query.target.key = "spot";
        const auto resolved = resolver (query).result ();
        const bool admitted =
          resolved && resolved.value () && resolved.value ()->target_owner_lease_generation == 2;
        if (!admitted)
            std::cerr
              << "FAIL: ingress resolver did not resolve the normal row from the same scan\n";
        rejected &= admitted;

        const auto before = std::get<store_found_t> (store.read (actor).result ().value ());
        const auto deletion =
          repository
            .compare_exchange_authority (actor_authority_key ("broken"), before.value.version.value,
                                         authority_delete_t{})
            .result ();
        const auto after = store.read (actor).result ().value ();
        const auto *unchanged = std::get_if<store_found_t> (&after);
        const bool safe = !deletion && deletion.error_kind () == framework_error_kind_t::data_lost
                          && unchanged
                          && unchanged->value.version.value == before.value.version.value
                          && unchanged->value.bytes == before.value.bytes;
        if (!safe)
            std::cerr << "FAIL: Actor delete must preserve an unreadable active authority row\n";
        rejected &= safe;
    }
    {
        in_memory_location_store_t store;
        std::mutex log_mutex;
        std::condition_variable log_ready;
        std::vector<log_record_t> logs;
        logging_builder_t logging;
        logging.use_callback_sink ([&] (const log_record_t &record) {
            {
                const std::lock_guard lock (log_mutex);
                logs.push_back (record);
            }
            log_ready.notify_one ();
        });
        auto monitoring = std::make_shared<detail::monitoring_runtime_state_t> ();
        monitoring->diagnostics_logger = logging.create_logger ("authority-data-lost-test");
        const auto registration = detail::register_process_telemetry ();
        detail::diagnostic_event_sink_t::bind_log_registration (monitoring->diagnostics_logger,
                                                                registration->id);
        provider_location_repository_t repository (store, monitoring);
        const std::string prefix = std::string ("authority") + '\0' + "spot" + '\0';
        const store_key_t malformed{prefix};
        const store_key_t normal{prefix + "spot"};
        const auto text = valid.dump ();
        const auto bytes = std::as_bytes (std::span (text));
        store_write_request_t seed;
        for (const auto &key : {malformed, normal})
            seed.mutations.push_back (
              store_put_t{key, {bytes.begin (), bytes.end ()}, std::nullopt});
        (void) store.write (std::move (seed)).result ().value ();

        const auto first = repository.list_authorities ("zla1:s:", std::nullopt, 1).result ();
        const auto *first_page = first ? std::get_if<authority_page_t> (&first.value ()) : nullptr;
        const auto contains_normal = [&] (const auto &result) {
            const auto *page = result ? std::get_if<authority_page_t> (&result.value ()) : nullptr;
            return page && !page->next_cursor && page->items.size () == 1
                   && page->items.front ().key.value == spot_authority_key ("spot").value
                   && page->items.front ().snapshot.payload == payload;
        };
        const bool continued =
          first_page && first_page->next_cursor
          && contains_normal (
            repository.list_authorities ("zla1:s:", first_page->next_cursor, 1).result ());
        const bool same_page =
          contains_normal (repository.list_authorities ("zla1:s:", std::nullopt, 2).result ());
        std::size_t malformed_logs = 0;
        {
            std::unique_lock lock (log_mutex);
            log_ready.wait_for (lock, std::chrono::seconds (5), [&] { return logs.size () >= 2; });
            malformed_logs = static_cast<std::size_t> (
              std::count_if (logs.begin (), logs.end (), [] (const auto &record) {
                  return record.level == log_level_t::error
                         && record.message.find (
                              "DataLost kind=spot id= store_key_hex=617574686f726974790073706f7400")
                              != std::string::npos;
              }));
        }
        const bool observed = malformed_logs == 2;
        if (!continued || !same_page || !observed)
            std::cerr << "FAIL: expected DataLost for an empty Spot ID and a continued scan\n";
        rejected &= continued && same_page && observed;
    }
    {
        in_memory_location_store_t store;
        provider_location_repository_t repository (store);
        using namespace std::chrono_literals;
        const auto owner = std::get<owner_lease_claimed_t> (
                             repository.claim_owner_lease ("owner", 30s).result ().value ())
                             .token;
        mesh_node_descriptor_t descriptor;
        descriptor.mesh_name = "mesh";
        descriptor.rid = zlink::routing_id_t::from ("node");
        descriptor.lifecycle_generation = 3;
        descriptor.descriptor_revision = 1;
        descriptor.endpoint = "tcp://127.0.0.1:1";
        descriptor.state = framework_runtime_state_t::serving;
        descriptor.security_identity = "test";
        descriptor.owner_id = owner.owner_id;
        descriptor.lease_generation = owner.lease_generation;
        descriptor.capacity.spots.limit = 1;
        descriptor.capacity.spot_types.push_back (
          {placement_object_kind_t::user_spot, "room", {0, 0, 1}});
        descriptor.object_capabilities = {{placement_object_kind_t::user_spot, "room",
                                           maintenance_policy_kind_t::snapshot, true, 1}};
        if (repository.update_mesh_node (std::move (descriptor), location_write_intent_t::new_claim)
              .result ()
              .value ()
              .status
            != location_write_status_t::stored)
            return 2;
        const auto owned_payload = encode_user_spot_authority_payload (
          {user_spot_authority_state_t::ready, "room", "spot", owner.owner_id,
           static_cast<std::uint64_t> (owner.lease_generation), "mesh",
           node_rid_t::from_string ("node"), 3});
        object_reserve_request_t reserve;
        reserve.key = {placement_object_kind_t::user_spot, "spot"};
        reserve.intent.stable_type = "room";
        reserve.creating_payload = encode_user_spot_authority_payload (
          {user_spot_authority_state_t::creating, "room", "spot", owner.owner_id,
           static_cast<std::uint64_t> (owner.lease_generation), "mesh",
           node_rid_t::from_string ("node"), 3});
        reserve.target = {"mesh", node_rid_t::from_string ("node"), 3, owner};
        reserve.capacity_bundle = {
          0, 1, spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1}};
        const auto reservation = repository.reserve (std::move (reserve)).result ().value ();
        if (!std::holds_alternative<object_reserved_t> (reservation))
            return 2;
        const auto object_fence = std::get<object_reserved_t> (reservation).fence;
        const auto committed = repository
                                 .commit ({
                                   {placement_object_kind_t::user_spot, "spot"},
                                   object_fence,
                                   owned_payload,
                                 })
                                 .result ()
                                 .value ();
        if (!std::holds_alternative<object_committed_t> (committed))
            return 2;
        const std::string prefix = std::string ("authority") + '\0' + "spot" + '\0';
        const store_key_t malformed{prefix};
        const store_key_t normal{prefix + "spot"};
        const auto normal_row =
          std::get<store_found_t> (store.read (normal).result ().value ()).value.bytes;
        store_write_request_t seed;
        seed.mutations.push_back (store_put_t{malformed, normal_row, std::nullopt});
        (void) store.write (std::move (seed)).result ().value ();

        const auto before = std::get<store_found_t> (store.read (malformed).result ().value ());
        const auto removed = repository.remove_all_by_owner (owner).result ().value ();
        const auto malformed_after = store.read (malformed).result ().value ();
        const auto normal_after = store.read (normal).result ().value ();
        const auto *preserved = std::get_if<store_found_t> (&malformed_after);
        const bool safe = removed == 1 && preserved
                          && preserved->value.version.value == before.value.version.value
                          && preserved->value.bytes == before.value.bytes
                          && std::holds_alternative<store_missing_t> (normal_after);
        if (!safe)
            std::cerr
              << "FAIL: owner cleanup must skip a malformed key and remove its owner's valid row\n";
        rejected &= safe;
    }
    return rejected ? 0 : 1;
}
