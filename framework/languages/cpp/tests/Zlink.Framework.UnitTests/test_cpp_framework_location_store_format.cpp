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
        auto result = co_await store->read (std::move (key));
        if (first_marker_read)
            first_marker_reads->arrive_and_wait ();
        co_return result;
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        ++scan_calls;
        return store->scan (std::move (request));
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
        for (const auto &mutation : request.mutations) {
            if (const auto *put = std::get_if<store_put_t> (&mutation);
                put && put->key.value.starts_with (std::string ("owner-lease") + '\0')) {
                const auto marker = co_await store->read (format_key);
                if (std::holds_alternative<store_missing_t> (marker))
                    ++writes_before_marker;
            }
        }
        const bool creates_store_id = puts (request, store_id_key);
        auto result = co_await store->write (std::move (request));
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
        const auto scanned = store->scan ({"", std::nullopt}).result ().value ();
        const auto &page = std::get<store_scan_page_t> (scanned);
        EXPECT_FALSE (page.next_cursor);
        for (const auto &item : page.items)
            result.emplace (item.key.value, item.value.bytes);
        return result;
    }

    // Simulate losing the entire store, including its immutable generation floor.
    void empty () { store = new_empty_store (); }

    void seed (std::string key, std::string_view value)
    {
        EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (
          store->write ({{}, {store_put_t{{std::move (key)}, bytes (value), std::nullopt}}})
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
        const auto result = store->read (std::move (key)).result ().value ();
        if (const auto *found = std::get_if<store_found_t> (&result))
            return std::string (reinterpret_cast<const char *> (found->value.bytes.data ()),
                                found->value.bytes.size ());
        return std::nullopt;
    }

    std::function<task_t<void> (const store_write_request_t &)> before_write;
    bool lose_store_id_reply = false;
    std::function<task_t<std::optional<store_write_result_t>> (const store_write_request_t &)>
      on_write;
    std::function<void (const store_key_t &)> on_read;
    std::atomic<bool> unreachable{false};
    // The shared startup vectors describe a store before provider initialization.
    static std::unique_ptr<in_memory_location_store_t> new_empty_store ()
    {
        return zlink::framework::detail::in_memory_location_store_access_t::create_empty ();
    }
    std::unique_ptr<in_memory_location_store_t> store = new_empty_store ();
    std::barrier<> *first_marker_reads = nullptr;
    int startup_count = 0;
    std::atomic<unsigned> marker_reads{0};
    std::atomic<unsigned> scan_calls{0};
    std::atomic<unsigned> write_calls{0};
    std::atomic<unsigned> writes_before_marker{0};
};

TEST (LocationStoreFormat, InitializesOnlyTheFormatAndStoreId)
{
    startup_store_t store;
    provider_location_repository_t repository (store);
    ASSERT_EQ (repository.ensure_store_format ({}).result ().value (),
               store_format_result_t::ready);
    EXPECT_EQ (store.scan_calls.load (), 0u);
    EXPECT_EQ (store.rows ().size (), 2u);
    EXPECT_EQ (store.value (format_key), store_format ("value"));
    EXPECT_TRUE (store.value (store_id_key));
}

TEST (LocationStoreFormat, ConcurrentStartupInitializesOnlyTheMarker)
{
    startup_store_t store;
    constexpr int startups = 2;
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
    EXPECT_FALSE (store.value (floor_key));
    EXPECT_EQ (store.writes_before_marker.load (), 0u);
}

TEST (LocationStoreFormat, LeaseRenewalKeepsCompletedFormat)
{
    startup_store_t store;
    provider_location_repository_t repository (store);
    location_runtime_t runtime (repository, {}, "format-owner");
    runtime.start (zlink::routing_id_t::from ("startup"));
    EXPECT_EQ (store.value (format_key), store_format ("value"));
    const auto marker_reads_after_startup = store.marker_reads.load ();
    EXPECT_GT (marker_reads_after_startup, 0u);
    EXPECT_TRUE (std::holds_alternative<owner_lease_renewed_t> (runtime.renew_owner_lease_once ()));
    EXPECT_EQ (store.marker_reads.load (), marker_reads_after_startup);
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

TEST (LocationStoreId, FormatInitializationStopsInAChangedStore)
{
    for (const bool rebuilt : {false, true}) {
        SCOPED_TRACE (rebuilt);
        startup_store_t store;
        std::optional<std::map<std::string, std::vector<std::byte>>> replaced;
        store.before_write = [&] (const store_write_request_t &request) -> task_t<void> {
            if (replaced || !startup_store_t::puts (request, format_key))
                co_return;
            store_write_request_t change;
            if (rebuilt)
                change.mutations.push_back (
                  store_put_t{store_id_key, bytes (other_store_id ()), std::nullopt});
            else
                change.mutations.push_back (store_delete_t{store_id_key});
            (void) co_await store.store->write (std::move (change));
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
        (void) co_await store.store->write (std::move (other_host));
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
        const auto rows =
          fixture ().at ("v11ConversionCases").at ("cases").at ("pendingV11Aggregate").at ("rows");
        ASSERT_FALSE (rows.empty ());
        for (const auto &row : rows)
            store.seed (row.at ("key"), row.at ("value").get<std::string> ());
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
    startup_store_t store;
    write_before (store, old_marker, format_key);
    expect_startup_refused (store, store_format ("earlierVersionError"));
    EXPECT_EQ (store.value (format_key), old_marker.at ("value").get<std::string> ());
    // The refused host claims no lease.
    EXPECT_FALSE (std::ranges::any_of (store.rows (), [] (const auto &row) {
        return row.first.starts_with (std::string ("owner-lease") + '\0');
    }));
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

TEST (LocationStoreFormat, FormatWriteReconcilesLostReply)
{
    for (const bool applied : {false, true}) {
        SCOPED_TRACE (applied);
        startup_store_t store;
        int attempts = 0;
        std::vector<std::string> reads;
        store.on_read = [&] (const store_key_t &key) {
            if (attempts)
                reads.push_back (key.value);
        };
        store.on_write =
          [&] (
            const store_write_request_t &request) -> task_t<std::optional<store_write_result_t>> {
            if (!startup_store_t::puts (request, format_key))
                co_return std::nullopt;
            if (++attempts > 1)
                throw std::logic_error ("unexpected second write");
            if (applied) {
                const auto result = co_await store.store->write (request);
                EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (result));
            }
            throw framework_exception_t (framework_error_kind_t::unavailable, "lost reply");
        };
        provider_location_repository_t repository (store);
        const auto prepared = repository.ensure_store_format ({}).result ();
        if (applied) {
            ASSERT_TRUE (prepared);
            EXPECT_EQ (prepared.value (), store_format_result_t::ready);
            EXPECT_EQ (store.value (format_key), store_format ("value"));
        } else {
            ASSERT_FALSE (prepared);
            EXPECT_EQ (prepared.error_kind (), framework_error_kind_t::unavailable);
            EXPECT_FALSE (store.value (format_key));
        }
        EXPECT_EQ (attempts, 1);
        ASSERT_GE (reads.size (), 2u);
        EXPECT_EQ (reads[0], store_id_key.value);
        EXPECT_EQ (reads[1], format_key.value);
        EXPECT_FALSE (store.value (floor_key));
    }
}

// Location Store §8, §8.2, §9: single-store without generation-floor starts at generation 1 without
// writing generation-floor.
TEST (LocationStoreFormat, SingleStoreWithoutGenerationFloorStartsAtOne)
{
    startup_store_t store;
    store.seed (format_key.value, store_format ("value"));

    provider_location_repository_t repository (store);
    repository.configure_release_wait (std::chrono::milliseconds::zero ());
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
