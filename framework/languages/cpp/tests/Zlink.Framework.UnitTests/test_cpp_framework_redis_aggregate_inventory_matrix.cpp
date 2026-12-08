/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/aggregate_inventory.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "../support/aggregate_inventory_golden_fixture.hpp"
#include "../support/redis_location_options.hpp"

#include <gtest/gtest.h>

#include <fstream>

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::redis;

std::string provider_key (const nlohmann::json &key)
{
    return "zlink:v11:" + key.get<std::string> ().substr (std::string_view ("golden:").size ());
}

class redis_aggregate_inventory_matrix_t : public testing::TestWithParam<const char *>
{
};

TEST_P (redis_aggregate_inventory_matrix_t, shared_inventory)
{
    const auto *mode = std::getenv ("ZLINK_INVENTORY_MATRIX_MODE");
    if (mode == nullptr)
        GTEST_SKIP () << "Set the inventory matrix mode and Redis namespace";
    ASSERT_TRUE (std::string_view (mode) == "write" || std::string_view (mode) == "read");
    const auto *prefix = std::getenv ("ZLINK_INVENTORY_MATRIX_PREFIX");
    const auto *golden_path = std::getenv ("ZLINK_INVENTORY_MATRIX_GOLDEN");
    ASSERT_TRUE (prefix && *prefix && golden_path && *golden_path);
    const auto *endpoint = std::getenv ("ZLINK_REDIS_TEST_ENDPOINT");
    ASSERT_TRUE (endpoint && *endpoint);
    auto options = zlink::framework::test::find_redis_options ();
    ASSERT_TRUE (options);

    auto name = std::string (GetParam ());
    std::replace (name.begin (), name.end (), '_', '-');
    options->key_prefix = std::string (prefix) + ":" + name;
    std::ifstream file (golden_path);
    ASSERT_TRUE (file);
    const auto golden = nlohmann::json::parse (file);
    const auto named = [&golden] (const char *group, const std::string &name) {
        const auto &vectors = golden.at (group);
        return std::find_if (vectors.begin (), vectors.end (),
                             [&name] (const auto &item) { return item.at ("name") == name; });
    };
    const auto rejection = named ("rejected", name);
    const bool negative = rejection != golden.at ("rejected").end ();
    const auto base = negative ? rejection->at ("base").get<std::string> () : name;
    const auto accepted = named ("cases", base);
    ASSERT_TRUE (base == "direct-join-1" || accepted != golden.at ("cases").end ());
    const auto &vector = base == "direct-join-1" ? golden.at ("directJoin") : *accepted;
    const auto fence = zlink::framework::test::aggregate_inventory_golden_fence (vector);
    auto participants = zlink::framework::test::aggregate_inventory_golden_participants (vector);
    // The C++ repository represents stored [] as an empty mutation at its boundary.
    for (auto &participant : participants) {
        if (std::ranges::equal (participant.membership_mutation,
                                runtime::aggregate_inventory::membership_bytes ({})))
            participant.membership_mutation.clear ();
    }
    const auto &root = vector.at ("root");
    const auto digest = root.at ("decoded").at ("digestSha256").get<std::string> ();
    redis_location_store_t store (*options);
    location_store_t &provider = store;
    runtime::provider_location_repository_t repository (provider);

    if (std::string_view (mode) == "write") {
        ASSERT_TRUE (
          repository.seal_relocation_inventory (fence, digest, participants).result ().value ());
        const auto assert_record = [&provider] (const nlohmann::json &record) {
            const auto key = provider_key (record.at ("key"));
            const auto row = provider.read ({key}).result ().value ();
            const auto *found = std::get_if<store_found_t> (&row);
            ASSERT_NE (found, nullptr) << key;
            EXPECT_EQ (zlink::framework::tests::from_hex (record.at ("jcsHex").get<std::string> ()),
                       found->value.bytes)
              << key;
        };
        assert_record (root);
        for (const auto &page : vector.at ("pages"))
            assert_record (page);
        return;
    }

    const auto expected_digest = negative && rejection->contains ("rootDigestSha256")
                                   ? rejection->at ("rootDigestSha256").get<std::string> ()
                                   : digest;
    if (negative) {
        runtime::provider_location_repository_t::inventory_rejection_t failure;
        EXPECT_FALSE (repository.read_relocation_inventory (fence, expected_digest, failure)
                        .result ()
                        .value ());
        using reason_t = decltype (failure.reason);
        if (rejection->contains ("removeKeys")) {
            EXPECT_EQ (failure.reason, reason_t::missing_record);
            EXPECT_EQ (failure.key.value, provider_key (rejection->at ("removeKeys").at (0)));
        } else if (name == "reordered-page-index") {
            EXPECT_EQ (failure.reason, reason_t::page_order);
        } else {
            const auto reason = name == "reordered-leaf-entries" ? reason_t::entry_order
                                : name == "damaged-participant"  ? reason_t::participant_checksum
                                                                 : reason_t::page_checksum;
            EXPECT_EQ (failure.reason, reason);
            EXPECT_EQ (failure.key.value,
                       provider_key (rejection->at ("replaceRecords").back ().at ("key")));
        }
        return;
    }
    const auto restored =
      repository.read_relocation_inventory (fence, expected_digest).result ().value ();
    ASSERT_TRUE (restored);
    ASSERT_EQ (participants.size (), restored->size ());
    for (std::size_t index = 0; index < restored->size (); ++index) {
        const auto &expected = participants[index];
        const auto &actual = (*restored)[index];
        EXPECT_EQ (expected.key.value, actual.key.value);
        EXPECT_EQ (expected.expected_store_version, actual.expected_store_version);
        EXPECT_EQ (expected.owner_transition, actual.owner_transition);
        EXPECT_EQ (expected.authority_payload, actual.authority_payload);
        EXPECT_EQ (expected.membership_mutation, actual.membership_mutation);
    }
}

INSTANTIATE_TEST_SUITE_P (redis,
                          redis_aggregate_inventory_matrix_t,
                          testing::Values ("small_3",
                                           "two_level_1025",
                                           "direct_join_1",
                                           "byte_limited_256",
                                           "no_membership_change_1",
                                           "missing_page",
                                           "missing_participant",
                                           "damaged_participant",
                                           "damaged_page",
                                           "reordered_leaf_entries",
                                           "reordered_page_index"),
                          [] (const testing::TestParamInfo<const char *> &info) {
                              return std::string (info.param);
                          });
}
