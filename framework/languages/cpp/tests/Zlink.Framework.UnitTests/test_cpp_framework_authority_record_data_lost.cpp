/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/base64.hpp"
#include <iostream>
#include <nlohmann/json.hpp>

namespace zlink::framework::runtime
{
struct provider_location_repository_test_access_t
{
    static authority_snapshot_t read (const store_key_t &key, const store_found_t &row)
    {
        return provider_location_repository_t::decode_authority_row (key, row).second;
    }
};
} // namespace zlink::framework::runtime

int main ()
{
    using namespace zlink::framework;
    using namespace zlink::framework::runtime;
    using nlohmann::json;
    const auto payload = encode_user_spot_authority_payload (
      {user_spot_authority_state_t::ready, "room", "spot", "owner", 2, "mesh",
       node_rid_t::from_string ("node"), 3});
    const json capacity = {
      {"actors", 0}, {"spots", 1},
      {"spotType", {{"objectKind", "userSpot"}, {"stableType", "room"}, {"count", 1}}}};
    const json allocation = {
      {"state", "active"}, {"objectKind", "userSpot"}, {"stableType", "room"},
      {"descriptorLifecycleGeneration", "3"},
      {"descriptor", {{"meshName", "mesh"}, {"routingIdHex", "6e6f6465"}}},
      {"capacity", capacity}};
    const json valid = {
      {"recordVersion", 1}, {"ownerId", "owner"}, {"ownerLeaseGeneration", "2"},
      {"objectGeneration", "1"}, {"authorityOwnerGeneration", "2"},
      {"payload", base64_encode (payload)}, {"pendingCreation", nullptr},
      {"allocation", allocation}};
    const auto read = [] (const json &value) {
        const auto text = value.dump ();
        const auto bytes = std::as_bytes (std::span (text));
        const store_found_t row{{{bytes.begin (), bytes.end ()}, {"version"}, {}, {}}};
        const store_key_t key{std::string ("authority") + '\0' + "spot" + '\0' + "spot"};
        return provider_location_repository_test_access_t::read (key, row);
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
                spot_row["pendingCreation"] = {
                  {"reservationId", "r"},
                  {"requestContentReference", "inline-v1:AQ"},
                  {"requestSha256", std::string (64, '0')},
                  {"requestEncodedSize", 1}};
            }
            auto spot_payload = instance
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
    auto legacy_closing = encode_instance_closing_state ({"room", "spot", 1, 2});
    closing_row["payload"] = base64_encode (legacy_closing);
    if (read (closing_row).payload != legacy_closing)
        return 2;
    legacy_closing.push_back (std::byte{'x'});
    closing_row["payload"] = base64_encode (legacy_closing);
    rejected &= reject (closing_row, "legacy Instance Spot Closing with a malformed generation");
    return rejected ? 0 : 1;
}
