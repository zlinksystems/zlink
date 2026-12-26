/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/location_store_id.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "../support/cpp_source_root.hpp"
#include "../support/opaque_store_creation_fixture.hpp"
#include "../support/provider_location_repository_test_access.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <fstream>
#include <functional>
#include <future>
#include <map>

namespace
{
using namespace zlink::framework::test::opaque_store;
using zlink::framework::runtime::location_runtime_t;
using json_t = nlohmann::json;

const store_key_t format_key{"zlink:v12:format"};
const store_key_t floor_key{"zlink:v12:generation-floor"};
const store_key_t store_id_key{"store-id"};

json_t fixture ()
{
    std::ifstream input (
      zlink::framework::test::runtime_fixture ("conformance/location-contention-v1.json"));
    return json_t::parse (input);
}

// The marker that every current host writes, and the refusal of a Store that 0.36 or earlier used.
std::string store_format (const char *field)
{
    return fixture ().at ("storeFormatCases").at (field).get<std::string> ();
}

json_t store_format_case (const char *name)
{
    return fixture ().at ("storeFormatCases").at ("cases").at (name);
}

class startup_store_t final : public location_store_t
{
  public:
    task_t<store_read_result_t> read (store_key_t key) override
    {
        if (on_read)
            on_read (key);
        if (unreachable)
            throw framework_exception_t (framework_error_kind_t::unavailable, "no Store");
        const bool first_marker_read =
          key.value == format_key.value
          && marker_reads.fetch_add (1) < static_cast<unsigned> (startup_count)
          && first_marker_reads;
        auto result = co_await store.read (std::move (key));
        if (first_marker_read)
            first_marker_reads->arrive_and_wait ();
        co_return result;
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return store.scan (std::move (request));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        write_calls.fetch_add (1, std::memory_order_relaxed);
        // A hook may replace itself, so the running copy belongs to this call.
        if (const auto hook = before_write)
            co_await hook (request);
        if (on_write) {
            if (auto intercepted = co_await on_write (request))
                co_return std::move (*intercepted);
        }
        if (on_capacity_write
            && std::any_of (request.mutations.begin (), request.mutations.end (),
                            [] (const auto &mutation) {
                                const auto *row = std::get_if<store_delete_t> (&mutation);
                                return row && row->key.value.starts_with ("zlink:v11:capacity:");
                            })) {
            auto hook = std::move (on_capacity_write);
            co_return co_await hook (request);
        }
        for (const auto &mutation : request.mutations) {
            if (const auto *put = std::get_if<store_put_t> (&mutation);
                put && put->key.value.starts_with (std::string ("owner-lease") + '\0')) {
                const auto marker = co_await store.read (format_key);
                if (std::holds_alternative<store_missing_t> (marker))
                    ++writes_before_conversion;
            }
        }
        const bool creates_store_id = puts (request, store_id_key);
        auto result = co_await store.write (std::move (request));
        if (creates_store_id && lose_store_id_reply)
            throw framework_exception_t (framework_error_kind_t::unavailable, "lost response");
        co_return result;
    }

    static bool puts (const store_write_request_t &request, const store_key_t &key)
    {
        return std::ranges::any_of (request.mutations, [&] (const auto &mutation) {
            const auto *put = std::get_if<store_put_t> (&mutation);
            return put && put->key.value == key.value;
        });
    }

    std::map<std::string, std::vector<std::byte>> rows ()
    {
        std::map<std::string, std::vector<std::byte>> result;
        const auto scanned = store.scan ({"", std::nullopt}).result ().value ();
        const auto &page = std::get<store_scan_page_t> (scanned);
        EXPECT_FALSE (page.next_cursor);
        for (const auto &item : page.items)
            result.emplace (item.key.value, item.value.bytes);
        return result;
    }

    // The Store came back empty, as after a loss of its data.
    void empty ()
    {
        store_write_request_t remove;
        for (const auto &[key, value] : rows ())
            remove.mutations.push_back (store_delete_t{{key}});
        (void) store.write (std::move (remove)).result ().value ();
    }

    void seed (std::string key, std::string_view value)
    {
        EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (
          store.write ({{}, {store_put_t{{std::move (key)}, bytes (value), std::nullopt}}})
            .result ()
            .value ()));
    }

    // The rows of one shared store format case.
    void seed_case (const char *name)
    {
        const auto settings = store_format_case (name);
        for (const auto &row : settings.at ("rows"))
            seed (row.at ("key"), row.at ("value").get<std::string> ());
    }

    std::optional<std::string> value (store_key_t key)
    {
        const auto result = store.read (std::move (key)).result ().value ();
        if (const auto *found = std::get_if<store_found_t> (&result))
            return std::string (reinterpret_cast<const char *> (found->value.bytes.data ()),
                                found->value.bytes.size ());
        return std::nullopt;
    }

    void seed_descriptor (const std::string &mesh, const std::string &rid)
    {
        seed (std::string ("mesh-node") + '\0' + mesh + '\0' + rid,
              json_t{{"descriptor", {{"routingIdHex", rid}}}}.dump ());
    }

    std::function<task_t<store_write_result_t> (const store_write_request_t &)> on_capacity_write;
    std::function<task_t<void> (const store_write_request_t &)> before_write;
    bool lose_store_id_reply = false;
    std::function<task_t<std::optional<store_write_result_t>> (const store_write_request_t &)>
      on_write;
    std::function<void (const store_key_t &)> on_read;
    std::atomic<bool> unreachable{false};
    in_memory_location_store_t store;
    std::barrier<> *first_marker_reads = nullptr;
    int startup_count = 0;
    std::atomic<unsigned> marker_reads{0};
    std::atomic<unsigned> write_calls{0};
    std::atomic<unsigned> writes_before_conversion{0};
};

TEST (LocationStoreFormat, SharedV11ConversionCases)
{
    const auto contract = fixture ().at ("v11ConversionCases");
    const auto mesh = contract.at ("mesh").get<std::string> ();
    for (const auto &[name, settings] : contract.at ("cases").items ()) {
        SCOPED_TRACE (name);
        startup_store_t store;
        for (const auto &rid : settings.at ("descriptorRoutingIdHexes"))
            store.seed_descriptor (mesh, rid.get<std::string> ());
        for (const auto &row : settings.at ("rows"))
            store.seed (row.at ("key"), row.at ("value").get<std::string> ());

        provider_location_repository_t repository (store);
        location_runtime_t runtime (repository, {}, "conversion-owner");
        const auto &expected = settings.at ("expected");
        if (expected.at ("startup") == "configurationError") {
            try {
                runtime.start (zlink::routing_id_t::from ("startup"));
                ADD_FAILURE () << "An invalid v11 namespace allowed startup";
            }
            catch (const framework_exception_t &error) {
                EXPECT_EQ (error.kind (), framework_error_kind_t::protocol_error);
            }
            EXPECT_EQ (store.value (format_key), std::nullopt);
            if (name == "pendingV11Aggregate")
                EXPECT_EQ (store.value (floor_key), std::nullopt);
            for (const auto &row : settings.at ("rows"))
                EXPECT_EQ (store.value ({row.at ("key")}), row.at ("value").get<std::string> ());
        } else {
            // The case names the outcome: the v11 rows were converted and the host started.
            ASSERT_EQ (expected.at ("startup"), "converted");
            runtime.start (zlink::routing_id_t::from ("startup"));
            EXPECT_EQ (store.value (format_key), store_format ("value"));
            for (const auto &row : settings.at ("rows"))
                EXPECT_EQ (store.value ({row.at ("key")}), std::nullopt);
            for (const auto &[key, value] : expected.at ("counters").items ())
                EXPECT_EQ (store.value ({key}), value.get<std::string> ());
            for (const auto &key : expected.at ("absentCounters"))
                EXPECT_EQ (store.value ({key}), std::nullopt);
        }
        EXPECT_EQ (store.writes_before_conversion.load (), 0u);
    }
}

TEST (LocationStoreFormat, SharedConcurrentStartupConversion)
{
    const auto contract = fixture ().at ("concurrentStartupConversion");
    const auto mesh = contract.at ("mesh").get<std::string> ();
    const auto expected = contract.at ("expected");
    startup_store_t store;
    store.seed ("zlink:v11:object-counter", contract.at ("legacyNextObjectGeneration").dump ());
    store.seed ("zlink:v11:authority-owner-counter",
                contract.at ("legacyNextAuthorityOwnerGeneration").dump ());
    for (const auto &row : contract.at ("records")) {
        const auto &descriptor = row.at ("descriptorRoutingIdHex");
        if (!descriptor.is_null ())
            store.seed_descriptor (mesh, descriptor.get<std::string> ());
        auto rid = row.at ("legacyRid").get<std::string> ();
        if (const auto separator = rid.find (':'); separator != std::string::npos)
            rid.replace (separator, 1, "%3A");
        const json_t value{{"active",
                            {{"actors", row.at ("activeActorSlots")},
                             {"spots", 0},
                             {"spotTypes", json_t::object ()}}},
                           {"pending",
                            {{"actors", row.at ("pendingActorSlots")},
                             {"spots", 0},
                             {"spotTypes", json_t::object ()}}}};
        store.seed ("zlink:v11:capacity:" + mesh + ":" + rid, value.dump ());
    }

    const int startups = contract.at ("startupCount");
    std::barrier start (startups);
    std::barrier marker_reads (startups);
    store.first_marker_reads = &marker_reads;
    store.startup_count = startups;
    std::vector<std::future<void>> jobs;
    for (int i = 0; i < startups; ++i) {
        jobs.push_back (std::async (std::launch::async, [&, i] {
            provider_location_repository_t repository (store);
            location_runtime_t runtime (repository, {}, "owner-" + std::to_string (i));
            start.arrive_and_wait ();
            runtime.start (zlink::routing_id_t::from ("startup-" + std::to_string (i)));
            EXPECT_TRUE (runtime.owner_lease_healthy ());
        }));
    }
    for (auto &job : jobs)
        ASSERT_NO_THROW (job.get ());
    EXPECT_EQ (store.value (format_key), store_format ("value"));
    EXPECT_EQ (store.value (floor_key), expected.at ("generationFloor").dump ());
    const auto remaining = store.scan ({"zlink:v11:capacity:", {}, 100}).result ().value ();
    EXPECT_EQ (std::get<store_scan_page_t> (remaining).items.size (),
               expected.at ("remainingLegacyRecords").get<std::size_t> ());
    EXPECT_EQ (store.writes_before_conversion.load (),
               expected.at ("writesBeforeConversion").get<unsigned> ());
    for (const auto &row : contract.at ("records")) {
        const auto prefix = std::string ("zlink:v12:capacity") + '\0' + mesh + '\0'
                            + row.at ("expectedRoutingIdHex").get<std::string> () + '\0' + "actors"
                            + '\0';
        EXPECT_EQ (store.value ({prefix + "active"}), row.at ("activeActorSlots").dump ());
        const auto pending = row.at ("pendingActorSlots");
        EXPECT_EQ (store.value ({prefix + "pending"}),
                   pending == 0 ? std::nullopt : std::optional{pending.dump ()});
    }
}

TEST (LocationStoreFormat, LeaseRenewalKeepsCompletedFormat)
{
    startup_store_t store;
    provider_location_repository_t repository (store);
    location_runtime_t runtime (repository, {}, "conversion-owner");
    runtime.start (zlink::routing_id_t::from ("startup"));
    EXPECT_EQ (store.value (format_key), store_format ("value"));
    const auto marker_reads_after_startup = store.marker_reads.load ();
    EXPECT_GT (marker_reads_after_startup, 0u);
    EXPECT_TRUE (std::holds_alternative<owner_lease_renewed_t> (runtime.renew_owner_lease_once ()));
    EXPECT_EQ (store.marker_reads.load (), marker_reads_after_startup);
}

TEST (LocationStoreFormat, CapacityConflictAndLostResponse)
{
    const std::string old_key = "zlink:v11:capacity:mesh:node";
    const std::string counter = std::string ("zlink:v12:capacity") + '\0' + "mesh" + '\0'
                                + "6e6f6465" + '\0' + "actors" + '\0' + "active";
    const auto record = [] (int active) {
        return std::string (R"({"active":{"actors":)") + std::to_string (active)
               + R"(,"spots":0,"spotTypes":{}},"pending":{"actors":0,"spots":0,"spotTypes":{}}})";
    };
    for (const auto scenario :
         {"existing", "existing_zero", "zero_lost", "removed", "changed", "lost_before"}) {
        SCOPED_TRACE (scenario);
        startup_store_t store;
        const auto original = record (std::string_view (scenario) == "zero_lost"
                                          || std::string_view (scenario) == "existing_zero"
                                        ? 0
                                        : 1);
        store.seed (old_key, original);
        if (std::string_view (scenario) == "existing"
            || std::string_view (scenario) == "existing_zero")
            store.seed (counter, "7");
        store.on_capacity_write =
          [&] (const store_write_request_t &request) -> task_t<store_write_result_t> {
            const std::string_view mode = scenario;
            if (mode == "existing_zero") {
                EXPECT_EQ (request.mutations.size (), 1u);
                EXPECT_EQ (request.conditions.size (), 2u); // the capacity row and the Store ID
            }
            if (mode == "zero_lost") {
                (void) co_await store.store.write (request);
                throw framework_exception_t (framework_error_kind_t::unavailable, "lost response");
            }
            if (mode == "removed") {
                store_write_request_t update;
                update.mutations.push_back (store_delete_t{{old_key}});
                (void) co_await store.store.write (std::move (update));
                co_return store_write_conflict_t{};
            }
            if (mode == "changed") {
                store_write_request_t update;
                update.mutations.push_back (
                  store_put_t{{old_key}, bytes (record (2)), std::nullopt});
                (void) co_await store.store.write (std::move (update));
                co_return store_write_conflict_t{};
            }
            if (mode == "lost_before")
                throw framework_exception_t (framework_error_kind_t::unavailable, "lost response");
            co_return co_await store.store.write (request);
        };
        provider_location_repository_t repository (store);
        location_runtime_t runtime (repository, {}, "conversion-owner");
        if (std::string_view (scenario) == "existing") {
            try {
                runtime.start (zlink::routing_id_t::from ("startup"));
                ADD_FAILURE () << "Expected configuration error";
            }
            catch (const framework_exception_t &error) {
                EXPECT_EQ (error.kind (), framework_error_kind_t::protocol_error);
            }
            EXPECT_EQ (store.value ({old_key}), original);
            EXPECT_EQ (store.value ({counter}), "7");
            EXPECT_EQ (store.value (format_key), std::nullopt);
        } else {
            ASSERT_NO_THROW (runtime.start (zlink::routing_id_t::from ("startup")));
            EXPECT_EQ (store.value ({old_key}), std::nullopt);
            EXPECT_EQ (store.value (format_key), store_format ("value"));
            if (std::string_view (scenario) == "existing_zero")
                EXPECT_EQ (store.value ({counter}), "7");
            if (std::string_view (scenario) == "changed")
                EXPECT_EQ (store.value ({counter}), "2");
            if (std::string_view (scenario) == "lost_before")
                EXPECT_EQ (store.value ({counter}), "1");
            if (std::string_view (scenario) == "zero_lost"
                || std::string_view (scenario) == "removed")
                EXPECT_EQ (store.value ({counter}), std::nullopt);
        }
    }
}

std::string other_store_id ()
{
    return std::string (16, 'n');
}

location_owner_token_t claim (location_repository_t &repository, std::string owner)
{
    return std::get<owner_lease_claimed_t> (
             repository.claim_owner_lease (std::move (owner), std::chrono::seconds (30))
               .result ()
               .value ())
      .token;
}

bool claim_finds_changed_store (location_repository_t &repository, std::string owner)
{
    return std::holds_alternative<owner_lease_store_changed_t> (
      repository.claim_owner_lease (std::move (owner), std::chrono::seconds (30))
        .result ()
        .value ());
}

TEST (LocationStoreId, TwoHostsCreatingTogetherKeepOneId)
{
    startup_store_t store;
    std::optional<store_id_t> winner;
    // The second host reads Missing and creates the ID while the first host's batch is on its way.
    store.before_write = [&] (const store_write_request_t &request) -> task_t<void> {
        EXPECT_TRUE (startup_store_t::puts (request, store_id_key));
        store.before_write = {};
        winner = co_await zlink::framework::runtime::read_or_create_store_id (store);
    };
    const auto first =
      zlink::framework::runtime::read_or_create_store_id (store).result ().value ();
    ASSERT_TRUE (winner);
    EXPECT_EQ (first, *winner);
    EXPECT_EQ (zlink::framework::runtime::read_store_id (store).result ().value (), winner);
    EXPECT_EQ (store.rows ().size (), 1u);
}

TEST (LocationStoreId, LostCreationReplyKeepsTheStoredId)
{
    startup_store_t store;
    store.lose_store_id_reply = true;
    const auto created =
      zlink::framework::runtime::read_or_create_store_id (store).result ().value ();
    EXPECT_EQ (zlink::framework::runtime::read_store_id (store).result ().value (), created);
    ASSERT_EQ (store.rows ().size (), 1u);
    EXPECT_EQ (store.rows ().at (store_id_key.value).size (), 16u);
}

TEST (LocationStoreId, FailedCreationReportsTheProviderError)
{
    startup_store_t store;
    store.before_write = [] (const store_write_request_t &) -> task_t<void> {
        throw framework_exception_t (framework_error_kind_t::unavailable, "write refused");
        co_return;
    };
    const auto created = zlink::framework::runtime::read_or_create_store_id (store).result ();
    ASSERT_FALSE (created);
    EXPECT_EQ (created.error_kind (), framework_error_kind_t::unavailable);
    EXPECT_TRUE (store.rows ().empty ());
}

TEST (LocationStoreId, ReadingNeverCreates)
{
    startup_store_t store;
    provider_location_repository_t repository (store);
    EXPECT_EQ (zlink::framework::runtime::read_store_id (store).result ().value (), std::nullopt);
    EXPECT_EQ (repository.read_store_id ().result ().value (), std::nullopt);
    EXPECT_EQ (repository.remembered_store_id (), std::nullopt);
    EXPECT_TRUE (store.rows ().empty ());
}

TEST (LocationStoreId, WrongLengthIsStoreDamage)
{
    for (const std::size_t length : {std::size_t{0}, std::size_t{15}, std::size_t{17}}) {
        SCOPED_TRACE (length);
        startup_store_t store;
        store.seed (store_id_key.value, std::string (length, 'x'));
        provider_location_repository_t repository (store);
        const auto expect_damage = [] (const auto &result) {
            ASSERT_FALSE (result);
            EXPECT_EQ (result.error_kind (), framework_error_kind_t::data_lost);
        };
        expect_damage (zlink::framework::runtime::read_store_id (store).result ());
        expect_damage (zlink::framework::runtime::read_or_create_store_id (store).result ());
        expect_damage (repository.ensure_store_format ({}).result ());
        expect_damage (repository.claim_owner_lease ("host", std::chrono::seconds (30)).result ());
        EXPECT_EQ (store.rows ().size (), 1u);
        EXPECT_EQ (store.value (store_id_key), std::string (length, 'x'));
    }
}

TEST (LocationStoreId, ClaimInAnEmptiedStoreReportsTheChangeWithoutCreatingAnId)
{
    startup_store_t store;
    provider_location_repository_t repository (store);
    (void) claim (repository, "host");
    const auto remembered = repository.remembered_store_id ();
    ASSERT_TRUE (remembered);
    EXPECT_EQ (repository.read_store_id ().result ().value (), remembered);

    store.empty ();
    EXPECT_TRUE (claim_finds_changed_store (repository, "host"));
    EXPECT_TRUE (store.rows ().empty ());
    EXPECT_EQ (repository.remembered_store_id (), remembered);
    EXPECT_EQ (repository.read_store_id ().result ().value (), std::nullopt);

    // Another host joins the emptied Store first; the remembered ID still does not match.
    provider_location_repository_t other (store);
    (void) claim (other, "other");
    const auto rebuilt = store.rows ();
    EXPECT_TRUE (claim_finds_changed_store (repository, "host"));
    EXPECT_EQ (store.rows (), rebuilt);

    repository.forget_store ();
    EXPECT_EQ (repository.remembered_store_id (), std::nullopt);
    (void) claim (repository, "host");
    EXPECT_EQ (repository.remembered_store_id (), other.remembered_store_id ());
    EXPECT_NE (repository.remembered_store_id (), remembered);
}

TEST (LocationStoreId, ClaimConflictInTheSameStoreIsNotAChange)
{
    startup_store_t store;
    provider_location_repository_t repository (store);
    provider_location_repository_t other (store);
    (void) claim (repository, "host");
    bool contended = false;
    store.before_write = [&] (const store_write_request_t &) -> task_t<void> {
        store.before_write = {};
        contended = true;
        (void) co_await other.claim_owner_lease ("other", std::chrono::seconds (30));
    };
    EXPECT_EQ (claim (repository, "second").lease_generation, 3);
    EXPECT_TRUE (contended);
}

TEST (LocationStoreId, RenewalAndReleaseDoNotReadTheStoreId)
{
    startup_store_t store;
    provider_location_repository_t repository (store);
    const auto owner = claim (repository, "host");
    std::size_t writes = 0;
    store.before_write = [&] (const store_write_request_t &request) -> task_t<void> {
        ++writes;
        EXPECT_TRUE (std::ranges::none_of (request.conditions, [] (const auto &condition) {
            const auto *value = std::get_if<store_value_condition_t> (&condition);
            return value && value->key.value == store_id_key.value;
        }));
        co_return;
    };
    EXPECT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      repository.renew_owner_lease (owner, std::chrono::seconds (30)).result ().value ()));
    EXPECT_TRUE (std::holds_alternative<owner_lease_released_t> (
      repository.release_owner_lease (owner).result ().value ()));
    EXPECT_EQ (writes, 2u);
}

// Every batch that prepares the format carries the Store ID: the Store is replaced just before the
// named batch arrives, and that batch must leave the new Store as it is.
TEST (LocationStoreId, EveryFormatBatchStopsInAChangedStore)
{
    constexpr auto aggregate = "zlink:v11:aggregate:000000000000400080000000000000a1";
    constexpr auto capacity = "zlink:v11:capacity:mesh:target";
    for (const std::string key :
         {std::string (aggregate), floor_key.value, std::string (capacity), format_key.value}) {
        for (const bool rebuilt : {false, true}) {
            SCOPED_TRACE (key);
            SCOPED_TRACE (rebuilt);
            startup_store_t store;
            store.seed (aggregate, json_t{{"aggregateId", "000000000000400080000000000000a1"},
                                          {"aggregateGeneration", 1},
                                          {"status", "preparing"},
                                          {"targetMeshName", "mesh"},
                                          {"targetNodeRid", "target"},
                                          {"targetLifecycleGeneration", 1},
                                          {"targetOwner",
                                           {{"ownerId", "target-owner"}, {"leaseGeneration", 1}}},
                                          {"capacityBundle", {{"actors", 1}, {"spots", 0}}}}
                                     .dump ());
            store.seed (
              capacity,
              R"({"active":{"actors":4,"spots":0,"spotTypes":{}},"pending":{"actors":0,"spots":0,"spotTypes":{}}})");
            std::optional<std::map<std::string, std::vector<std::byte>>> replaced;
            store.before_write = [&] (const store_write_request_t &request) -> task_t<void> {
                if (replaced
                    || std::ranges::none_of (request.mutations, [&] (const auto &mutation) {
                           return std::visit ([] (const auto &item) { return item.key.value; },
                                              mutation)
                                  == key;
                       }))
                    co_return;
                store_write_request_t change;
                if (rebuilt)
                    change.mutations.push_back (
                      store_put_t{store_id_key, bytes (other_store_id ()), std::nullopt});
                else
                    change.mutations.push_back (store_delete_t{store_id_key});
                (void) co_await store.store.write (std::move (change));
                replaced = store.rows ();
            };
            provider_location_repository_t repository (store);
            const auto prepared = repository.ensure_store_format ({}).result ();
            ASSERT_TRUE (prepared);
            EXPECT_EQ (prepared.value (), store_format_result_t::store_changed);
            ASSERT_TRUE (replaced);
            EXPECT_EQ (store.rows (), *replaced);
            // The change stays visible until the process forgets the old Store.
            EXPECT_EQ (repository.ensure_store_format ({}).result ().value (),
                       store_format_result_t::store_changed);
            EXPECT_EQ (store.rows (), *replaced);
        }
    }
}

TEST (LocationStoreId, StartupInAChangedStoreIsRejectedByName)
{
    for (const bool prepared : {false, true}) {
        SCOPED_TRACE (prepared ? "format" : "claim");
        startup_store_t store;
        provider_location_repository_t repository (store);
        if (prepared)
            ASSERT_EQ (repository.ensure_store_format ({}).result ().value (),
                       store_format_result_t::ready);
        else
            (void) claim (repository, "earlier");
        store.empty ();
        location_runtime_t runtime (repository, {}, "changed-store-owner");
        try {
            runtime.start (zlink::routing_id_t::from ("startup"));
            ADD_FAILURE () << "A changed Store allowed startup";
        }
        catch (const zlink::framework::runtime::owner_lease_claim_rejected_error_t &error) {
            EXPECT_EQ (error.rejection (),
                       zlink::framework::runtime::owner_lease_claim_rejection_t::store_changed);
        }
        EXPECT_TRUE (store.rows ().empty ());
    }
}

TEST (LocationStoreId, ClaimStopsAtCounterReadWhenStoreWentBack)
{
    for (const bool forget_on_read : {false, true}) {
        SCOPED_TRACE (forget_on_read ? "forget-on-read" : "counter-missing");
        startup_store_t store;
        provider_location_repository_t repository (store);
        (void) claim (repository, "earlier");
        store.empty ();
        bool isolation_read = false;
        const auto writes_before = store.write_calls.load (std::memory_order_relaxed);
        store.on_read = [&] (const store_key_t &key) {
            if (forget_on_read && key.value == "zlink:v11:owner-counter")
                repository.forget_store ();
            if (key.value == "authority-isolation-revision")
                isolation_read = true;
        };
        EXPECT_TRUE (claim_finds_changed_store (repository, "host"));
        EXPECT_FALSE (isolation_read);
        EXPECT_EQ (store.write_calls.load (std::memory_order_relaxed), writes_before);
        EXPECT_TRUE (store.rows ().empty ());
        if (forget_on_read)
            EXPECT_EQ (repository.remembered_store_id (), std::nullopt);
    }
}

TEST (LocationStoreId, BoundWriteDoesNotRecreateStoreIdAfterForgetStore)
{
    startup_store_t store;
    provider_location_repository_t repository (store);
    (void) claim (repository, "earlier");
    const auto remembered = repository.remembered_store_id ();
    ASSERT_TRUE (remembered);
    store.empty ();

    auto attempt = zlink::framework::runtime::provider_location_repository_test_access_t::
      begin_isolation_attempt (repository, *remembered);
    repository.forget_store ();

    const auto writes_before = store.write_calls.load (std::memory_order_relaxed);
    const store_key_t owner_key{std::string ("owner-lease") + '\0' + "stale"};
    store_write_request_t request{
      {store_missing_condition_t{owner_key},
       store_value_condition_t{store_id_key,
                               {remembered->bytes.begin (), remembered->bytes.end ()}}},
      {store_put_t{owner_key, bytes ("{}"), std::chrono::seconds (30)}}};
    const auto written =
      zlink::framework::runtime::provider_location_repository_test_access_t::write_as (
        repository, std::move (request), std::move (attempt))
        .result ();
    ASSERT_FALSE (written);
    EXPECT_EQ (written.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_EQ (store.write_calls.load (std::memory_order_relaxed), writes_before);
    EXPECT_EQ (repository.remembered_store_id (), std::nullopt);
    EXPECT_TRUE (store.rows ().empty ());
}

void expect_startup_refused (startup_store_t &store, const std::string &message)
{
    provider_location_repository_t repository (store);
    location_runtime_t runtime (repository, {}, "refused-owner");
    try {
        runtime.start (zlink::routing_id_t::from ("startup"));
        ADD_FAILURE () << "Expected configuration error";
    }
    catch (const framework_exception_t &error) {
        EXPECT_EQ (error.kind (), framework_error_kind_t::protocol_error);
        EXPECT_EQ (std::string (error.what ()), message);
    }
}

// Another host writes the row right before this host's write of the key.
void write_before (startup_store_t &store, const json_t &row, const store_key_t &key)
{
    store.before_write = [&store, row, key] (const store_write_request_t &request) -> task_t<void> {
        if (!startup_store_t::puts (request, key))
            co_return;
        store_write_request_t other_host;
        other_host.mutations.push_back (store_put_t{{row.at ("key").get<std::string> ()},
                                                    bytes (row.at ("value").get<std::string> ()),
                                                    std::nullopt});
        (void) co_await store.store.write (std::move (other_host));
    };
}

TEST (LocationStoreFormat, SharedStoreFormatCases)
{
    const auto contract = fixture ().at ("storeFormatCases");
    const store_key_t marker{contract.at ("key").get<std::string> ()};
    ASSERT_FALSE (contract.at ("cases").empty ());
    for (const auto &[name, settings] : contract.at ("cases").items ()) {
        SCOPED_TRACE (name);
        startup_store_t store;
        for (const auto &row : settings.at ("rows"))
            store.seed (row.at ("key"), row.at ("value").get<std::string> ());
        if (const auto row = settings.find ("writtenBeforeMarker"); row != settings.end ())
            write_before (store, *row, marker);
        const auto before = store.rows ();

        provider_location_repository_t repository (store);
        location_runtime_t runtime (repository, {}, "format-owner");
        const auto &expected = settings.at ("expected");
        if (expected.at ("startup") == "started") {
            ASSERT_NO_THROW (runtime.start (zlink::routing_id_t::from ("startup")));
            EXPECT_TRUE (runtime.owner_lease_healthy ());
        } else {
            ASSERT_EQ (expected.at ("startup"), "configurationError");
            try {
                runtime.start (zlink::routing_id_t::from ("startup"));
                ADD_FAILURE () << "Expected configuration error";
            }
            catch (const framework_exception_t &error) {
                EXPECT_EQ (error.kind (), framework_error_kind_t::protocol_error);
                if (name.starts_with ("earlierVersion"))
                    EXPECT_EQ (std::string (error.what ()), store_format ("earlierVersionError"));
            }
            // The marker was there from the beginning: this host wrote no key at all.
            if (before.contains (marker.value))
                EXPECT_EQ (store.rows (), before);
        }
        EXPECT_EQ (store.value (marker), expected.at ("format").get<std::string> ());
    }
}

// The refusal comes before every write also when the Store holds other rows.
TEST (LocationStoreFormat, OldOrUnknownStoreStopsStartupUnchanged)
{
    for (const auto &[name, message] :
         {std::pair{"earlierVersion", store_format ("earlierVersionError")},
          std::pair{"unknownFormat", std::string ("The Location Store format is unrecognized")}}) {
        SCOPED_TRACE (name);
        startup_store_t store;
        store.seed_case (name);
        store.seed (floor_key.value, "17");
        store.seed ("zlink:v11:capacity:mesh:target", "left as it is");
        const auto before = store.rows ();
        expect_startup_refused (store, message);
        EXPECT_EQ (store.rows (), before);
    }
}

// A 0.36 host prepares the same empty Store at the same time and leaves its marker first.
TEST (LocationStoreFormat, OldMarkerWrittenDuringPreparationStopsStartup)
{
    const auto old_marker =
      store_format_case ("earlierVersionStartsMeanwhile").at ("writtenBeforeMarker");
    for (const auto &key : {floor_key, format_key}) {
        SCOPED_TRACE (key.value);
        startup_store_t store;
        write_before (store, old_marker, key);
        expect_startup_refused (store, store_format ("earlierVersionError"));
        EXPECT_EQ (store.value (format_key), old_marker.at ("value").get<std::string> ());
        // The refused host claims no lease.
        EXPECT_FALSE (std::ranges::any_of (store.rows (), [] (const auto &row) {
            return row.first.starts_with (std::string ("owner-lease") + '\0');
        }));
    }
}

// A host that started without the Store reads a damaged row before it has judged the format. The
// mark that isolates the row is a write like any other.
TEST (LocationStoreFormat, HostStartedWithoutTheStoreWritesOnlyAfterTheFormatIsJudged)
{
    const auto suffix = std::string (1, '\0') + "actor" + '\0' + "damaged";
    for (const char *name : {"earlierVersion", "unknownFormat", "currentFormat"}) {
        SCOPED_TRACE (name);
        const bool current = std::string_view (name) == "currentFormat";
        startup_store_t store;
        store.unreachable = true;
        provider_location_repository_t repository (store);
        location_runtime_t runtime (repository, {}, "late-owner");
        ASSERT_NO_THROW (runtime.start (zlink::routing_id_t::from ("startup")));
        store.seed_case (name);
        store.seed ("authority" + suffix, "{");
        const auto before = store.rows ();
        store.unreachable = false;

        const auto damaged =
          repository
            .read_authority_core (zlink::framework::runtime::actor_authority_key ("damaged"))
            .result ();
        ASSERT_FALSE (damaged);
        EXPECT_EQ (damaged.error_kind (), framework_error_kind_t::data_lost);
        EXPECT_EQ (store.value ({"authority-isolation" + suffix}).has_value (), current);
        (void) runtime.renew_owner_lease_once ();
        EXPECT_EQ (runtime.owner_lease_healthy (), current);
        if (!current)
            EXPECT_EQ (store.rows (), before);
    }
}

// The claim itself is held back too, also when nobody prepared the format before it.
TEST (LocationStoreFormat, ClaimInAnOldStoreWritesNothing)
{
    startup_store_t store;
    store.seed_case ("earlierVersion");
    const auto before = store.rows ();
    provider_location_repository_t repository (store);
    const auto claimed = repository.claim_owner_lease ("host", std::chrono::seconds (30)).result ();
    ASSERT_FALSE (claimed);
    EXPECT_EQ (claimed.error_kind (), framework_error_kind_t::protocol_error);
    EXPECT_EQ (store.rows (), before);
}

// A fresh repository renewing in an old or unknown Store validates the marker before creating a
// Store ID (Location runtime §5.1).
TEST (LocationStoreFormat, RenewInAnOldOrUnknownStoreWritesNothing)
{
    for (const char *name : {"earlierVersion", "unknownFormat"}) {
        SCOPED_TRACE (name);
        startup_store_t store;
        store.seed_case (name);
        const auto before = store.rows ();
        std::size_t writes = 0;
        store.before_write = [&] (const store_write_request_t &) -> task_t<void> {
            ++writes;
            co_return;
        };
        provider_location_repository_t repository (store);
        const auto renewed =
          repository.renew_owner_lease ({"host", 1}, std::chrono::seconds (30)).result ();
        ASSERT_FALSE (renewed);
        EXPECT_EQ (renewed.error_kind (), framework_error_kind_t::protocol_error);
        EXPECT_EQ (writes, 0u);
        EXPECT_EQ (store.value (store_id_key), std::nullopt);
        EXPECT_EQ (store.rows (), before);
    }
}

// put_missing propagates unavailable without retrying when the key is still missing, reconciles a
// lost reply by reading the stored value once, and adopts a peer's floor on Conflict.
TEST (LocationStoreFormat, FormatAndFloorWriteFailuresDoNotRetryAndReconcileLostReply)
{
    for (const auto &key : {floor_key, format_key}) {
        // Pre-write failure: key stays missing, unavailable propagates, no second write.
        {
            SCOPED_TRACE ("pre-write-failure:" + key.value);
            startup_store_t store;
            int attempts = 0;
            int reads_after_failure = 0;
            store.on_read = [&] (const store_key_t &read_key) {
                if (attempts > 0 && read_key.value == key.value)
                    ++reads_after_failure;
            };
            store.on_write = [&] (const store_write_request_t &request)
              -> task_t<std::optional<store_write_result_t>> {
                if (!startup_store_t::puts (request, key))
                    co_return std::nullopt;
                if (++attempts > 1) {
                    ADD_FAILURE () << "Unexpected second write for " << key.value;
                    throw std::logic_error ("unexpected second write");
                }
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "injected pre-write failure");
            };
            provider_location_repository_t repository (store);
            const auto prepared = repository.ensure_store_format ({}).result ();
            ASSERT_FALSE (prepared);
            EXPECT_EQ (prepared.error_kind (), framework_error_kind_t::unavailable);
            EXPECT_EQ (attempts, 1);
            EXPECT_GE (reads_after_failure, 1);
            EXPECT_EQ (store.value (key), std::nullopt);
        }

        // Lost reply after commit: key was written before failing, re-read completes with no retry.
        {
            SCOPED_TRACE ("lost-reply:" + key.value);
            startup_store_t store;
            int attempts = 0;
            int reads_after_failure = 0;
            store.on_read = [&] (const store_key_t &read_key) {
                if (attempts > 0 && read_key.value == key.value)
                    ++reads_after_failure;
            };
            store.on_write = [&] (const store_write_request_t &request)
              -> task_t<std::optional<store_write_result_t>> {
                if (!startup_store_t::puts (request, key))
                    co_return std::nullopt;
                if (++attempts > 1) {
                    ADD_FAILURE () << "Unexpected second write for " << key.value;
                    throw std::logic_error ("unexpected second write");
                }
                const auto applied = co_await store.store.write (request);
                EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (applied));
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "injected lost reply");
            };
            provider_location_repository_t repository (store);
            ASSERT_TRUE (repository.ensure_store_format ({}).result ());
            EXPECT_EQ (attempts, 1);
            EXPECT_GE (reads_after_failure, 1);
            EXPECT_EQ (store.value (format_key), store_format ("value"));
            EXPECT_EQ (store.value (floor_key), "1");
        }
    }

    // Floor conflict with another host's valid floor adopts that floor without retrying.
    {
        startup_store_t store;
        int floor_attempts = 0;
        store.on_write =
          [&] (
            const store_write_request_t &request) -> task_t<std::optional<store_write_result_t>> {
            if (!startup_store_t::puts (request, floor_key))
                co_return std::nullopt;
            if (++floor_attempts > 1) {
                ADD_FAILURE () << "Unexpected second floor write";
                throw std::logic_error ("unexpected second floor write");
            }
            store.seed (floor_key.value, "42");
            co_return std::nullopt;
        };
        provider_location_repository_t repository (store);
        ASSERT_TRUE (repository.ensure_store_format ({}).result ());
        EXPECT_EQ (floor_attempts, 1);
        EXPECT_EQ (store.value (floor_key), "42");
        EXPECT_EQ (store.value (format_key), store_format ("value"));
        const auto claimed =
          repository.claim_owner_lease ("floor-owner", std::chrono::seconds (30)).result ();
        ASSERT_TRUE (claimed);
        ASSERT_TRUE (std::holds_alternative<owner_lease_claimed_t> (claimed.value ()));
        EXPECT_EQ (std::get<owner_lease_claimed_t> (claimed.value ()).token.lease_generation, 1);
    }
}

// Location Store §8, §8.2, §9: single-store without generation-floor starts at generation 1 without
// writing generation-floor.
TEST (LocationStoreFormat, SingleStoreWithoutGenerationFloorStartsAtOne)
{
    startup_store_t store;
    store.seed (format_key.value, store_format ("value"));

    provider_location_repository_t repository (store);
    repository.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    location_runtime_t runtime (repository, {}, "no-floor-owner");
    ASSERT_NO_THROW (runtime.start (zlink::routing_id_t::from ("startup")));
    EXPECT_TRUE (runtime.owner_lease_healthy ());
    EXPECT_EQ (store.value (format_key), store_format ("value"));
    EXPECT_EQ (store.value (floor_key), std::nullopt);

    const auto claim =
      repository.claim_owner_lease ("no-floor-object-owner", std::chrono::seconds (30))
        .result ()
        .value ();
    const auto *claimed = std::get_if<owner_lease_claimed_t> (&claim);
    ASSERT_NE (claimed, nullptr);

    mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "no-floor";
    descriptor.rid = zlink::routing_id_t::from (std::string{"node-no-floor"});
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7001";
    descriptor.owner_id = claimed->token.owner_id;
    descriptor.lease_generation = claimed->token.lease_generation;
    descriptor.object_role = object_role_t::server;
    descriptor.state = framework_runtime_state_t::serving;
    descriptor.object_capabilities.push_back (
      {placement_object_kind_t::actor, "player", maintenance_policy_kind_t::recreate, false, 0});
    descriptor.capacity.actors.limit = 1;
    ASSERT_EQ (repository.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status,
               location_write_status_t::stored);

    object_reserve_request_t request;
    request.key = {placement_object_kind_t::actor, "actor-no-floor"};
    request.intent.stable_type = "player";
    request.target = {"no-floor", node_rid_t::from_string ("node-no-floor"), 1, claimed->token};
    request.creating_payload = bytes ("creating");
    request.capacity_bundle.actor_slots = 1;

    const auto reserved = repository.reserve (request).result ().value ();
    const auto *reservation = std::get_if<object_reserved_t> (&reserved);
    ASSERT_NE (reservation, nullptr);
    EXPECT_EQ (reservation->fence.object_generation, 1u);
    EXPECT_EQ (reservation->fence.authority_owner_generation, 1u);
    EXPECT_EQ (store.value (floor_key), std::nullopt);
}

TEST (LocationStoreFormat, InvalidGenerationFloorStopsStartup)
{
    for (const auto *invalid : {"0", "-1", "abc", "", "01", "9223372036854775808"}) {
        SCOPED_TRACE (invalid);
        startup_store_t store;
        store.seed (format_key.value, store_format ("value"));
        store.seed (floor_key.value, invalid);
        const auto before = store.rows ();
        expect_startup_refused (store, "Invalid Location Store generation floor input");
        EXPECT_EQ (store.rows (), before);
    }
}

}
