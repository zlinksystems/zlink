/* SPDX-License-Identifier: Elastic-2.0 */
#include "../../../tests/support/provider_spi_contract.hpp"
#include "client.hpp"
#include "location_test.hpp"
#include "postgresql_test_database.hpp"
#include <zlink/locations/postgresql.hpp>

#include <libpq-fe.h>

#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <future>

namespace zlink::framework::test
{
namespace
{
using namespace postgresql;

using namespace postgresql_test;

constexpr std::string_view locked_key = "locked";

TEST (PostgreSqlLockNumber, CrossLanguageVectors)
{
    EXPECT_EQ (postgresql::detail::lock_number ("suite", "locked"), 7973678376895488228LL);
    EXPECT_EQ (postgresql::detail::lock_number ("suite", "key"), -4903933695557809067LL);
    EXPECT_EQ (postgresql::detail::lock_number ("alpha", std::string_view ("\0\xff", 2)),
               5597525102446641567LL);
}

void lock_key (database_t &db)
{
    const auto number = postgresql::detail::lock_number (db.options.key_namespace, locked_key);
    db.query ("SELECT pg_advisory_lock(" + std::to_string (number) + ")");
}

template <typename Store>
held_response_store_t<Store> hold_commit (database_t &db, response_loss_t loss)
{
    auto *connection = db.connection.get ();
    using namespace std::string_view_literals;
    // CommandComplete for COMMIT, including the PostgreSQL protocol type and length.
    constexpr auto committed = "C\0\0\0\x0b"
                               "COMMIT\0"sv;
    auto proxy = std::make_shared<provider_response_proxy_t> (PQhostaddr (connection),
                                                              PQport (connection), loss, committed);
    auto options = db.options;
    options.connection_string = proxy_conninfo (connection, proxy->port ());
    options.operation_timeout = response_deadline;
    if constexpr (std::is_same_v<Store, location_store_t>)
        return {std::move (proxy), std::make_unique<postgresql_location_store_t> (options)};
    else
        return {std::move (proxy), std::make_unique<postgresql_relocation_store_t> (options)};
}

std::shared_ptr<database_t> database ()
{
    const auto *connection = test_connection_string ();
    return connection ? std::make_shared<database_t> (connection) : nullptr;
}

location_spi_fixture_t pg_location ()
{
    const auto db = database ();
    if (!db)
        return {};
    return {[db] (auto time) { db->advance (time); },
            [db] { return std::make_unique<postgresql_location_store_t> (db->options); },
            [db] (auto loss) { return hold_commit<location_store_t> (*db, loss); }};
}
relocation_spi_fixture_t pg_relocation ()
{
    const auto db = database ();
    if (!db)
        return {};
    return {[db] (auto time) { db->advance (time); },
            [db] { return std::make_unique<postgresql_relocation_store_t> (db->options); },
            [db] (auto loss) { return hold_commit<relocation_store_t> (*db, loss); }};
}

class PostgreSqlProvider : public testing::Test
{
  protected:
    void SetUp () override
    {
        db = database ();
        if (!db)
            GTEST_SKIP () << "Set ZLINK_POSTGRESQL_CONNECTION_STRING";
    }

    std::shared_ptr<database_t> db;
};

store_write_request_t put (std::string key,
                           std::string_view value,
                           std::optional<std::chrono::milliseconds> retention = {})
{
    return {{}, {store_put_t{{std::move (key)}, spi_bytes (value), retention}}};
}

TEST (PostgreSqlOptions, RejectInvalidOptionsBeforeConnecting)
{
    postgresql_location_options_t options;
    EXPECT_THROW (postgresql_location_store_t{options}, std::invalid_argument);
    EXPECT_THROW (postgresql_relocation_store_t{options}, std::invalid_argument);
    options.connection_string = "host=127.0.0.1 port=1";
    options.key_namespace = "suite";
    EXPECT_NO_THROW (postgresql_location_store_t{options});
    options.connection_string = "postgresql://postgres@127.0.0.1:1/postgres?sslmode=disable";
    EXPECT_NO_THROW (postgresql_relocation_store_t{options});
    auto invalid = options;
    invalid.schema.clear ();
    EXPECT_THROW (postgresql_location_store_t{invalid}, std::invalid_argument);
    invalid = options;
    invalid.schema = std::string ("bad\0schema", 10);
    EXPECT_THROW (postgresql_relocation_store_t{invalid}, std::invalid_argument);
    invalid = options;
    invalid.operation_timeout = 0ms;
    EXPECT_THROW (postgresql_relocation_store_t{invalid}, std::invalid_argument);
    invalid = options;
    invalid.key_namespace.assign (65, 'n');
    EXPECT_THROW (postgresql_location_store_t{invalid}, std::invalid_argument);
    invalid = options;
    invalid.connection_string = "arbitrary_invalid_keyword=1";
    EXPECT_THROW (postgresql_relocation_store_t{invalid}, std::invalid_argument);
}

// 08 §3.2: a batch containing an out-of-range Put writes no key.
TEST_F (PostgreSqlProvider, PutExpiryUpperBoundRejectsWholeBatch)
{
    constexpr std::int64_t max_time = 9223372036854LL;
    db->advance (
      std::chrono::system_clock::time_point (std::chrono::milliseconds (max_time - 30'000)));
    postgresql_location_store_t store (db->options);
    EXPECT_THROW ((void) store
                    .write ({{},
                             {store_put_t{{"other"}, spi_bytes ("value"), {}},
                              store_put_t{{"too-late"}, spi_bytes ("value"), 30'001ms}}})
                    .result ()
                    .value (),
                  std::invalid_argument);
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (store.read ({"other"}).result ().value ()));
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (store.read ({"too-late"}).result ().value ()));
}

// 08 §3.2: Relocation Put and Renew reject expiry beyond the stored-time bound.
TEST_F (PostgreSqlProvider, RelocationExpiryUpperBoundRejectsPutAndRenew)
{
    constexpr std::int64_t max_time = 9223372036854LL;
    db->advance (
      std::chrono::system_clock::time_point (std::chrono::milliseconds (max_time - 30'000)));
    postgresql_relocation_store_t store (db->options);
    const auto value = spi_bytes ("value");
    EXPECT_THROW ((void) store.put ({"too-late"}, value, 30'001ms).result ().value (),
                  std::invalid_argument);
    EXPECT_TRUE (
      std::holds_alternative<blob_missing_t> (store.read ({"too-late"}).result ().value ()));
    const auto stored =
      std::get<blob_stored_t> (store.put ({"existing"}, value, 1s).result ().value ());
    EXPECT_THROW ((void) store.renew ({"existing"}, 30'001ms).result ().value (),
                  std::invalid_argument);
    const auto unchanged = std::get<blob_found_t> (store.read ({"existing"}).result ().value ());
    EXPECT_EQ (unchanged.expires_at, stored.expires_at);
    EXPECT_EQ (unchanged.bytes, value);
}

// 08 §9: AlreadyStored changes the expiry using this Put's retention.
TEST_F (PostgreSqlProvider, AlreadyStoredUpdatesExpiry)
{
    postgresql_relocation_store_t store (db->options);
    const auto value = spi_bytes ("value");
    ASSERT_TRUE (std::holds_alternative<blob_stored_t> (
      store.put ({"reference"}, value, 1s).result ().value ()));
    const auto duplicate = store.put ({"reference"}, value, 5s).result ().value ();
    ASSERT_TRUE (std::holds_alternative<blob_already_stored_t> (duplicate));
    const auto renewed = std::get<blob_already_stored_t> (duplicate);
    EXPECT_EQ (renewed.expires_at, renewed.store_now + 5s);
    EXPECT_EQ (std::get<blob_found_t> (store.read ({"reference"}).result ().value ()).expires_at,
               renewed.expires_at);
}

TEST_F (PostgreSqlProvider, ExpiryBetweenConditionAndCommitRechecksVersion)
{
    postgresql_location_store_t store (db->options);
    const auto first =
      std::get<store_write_applied_t> (store.write (put ("guard", "guard", 1s)).result ().value ());
    db->query ("CREATE FUNCTION " + db->options.schema
               + ".pause() RETURNS trigger LANGUAGE plpgsql AS "
                 "$$ BEGIN PERFORM pg_advisory_xact_lock(42); RETURN NEW; END $$; "
                 "CREATE TRIGGER pause BEFORE INSERT ON "
               + db->records + " FOR EACH ROW EXECUTE FUNCTION " + db->options.schema + ".pause()");
    db->query ("SELECT pg_advisory_lock(42)");
    auto request = put ("output", "mutation");
    request.conditions.push_back (
      store_version_condition_t{{"guard"}, first.put_versions.at (0).version});
    auto pending = store.write (std::move (request));
    const bool entered = db->waiting ("advisory");
    db->advance (std::chrono::system_clock::time_point (2000ms));
    db->query ("SELECT pg_advisory_unlock(42)");
    ASSERT_TRUE (entered);
    const auto outcome = pending.result ().value ();
    EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (outcome));
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (store.read ({"output"}).result ().value ()));
}

TEST_F (PostgreSqlProvider, ReadOnlySessionRejectsEveryOperation)
{
    auto options = db->options;
    if (options.connection_string.starts_with ("postgresql://")
        || options.connection_string.starts_with ("postgres://")) {
        options.connection_string +=
          options.connection_string.find ('?') == std::string::npos ? '?' : '&';
        options.connection_string += "options=-c%20default_transaction_read_only%3Don";
    } else {
        options.connection_string += " options='-c default_transaction_read_only=on'";
    }
    postgresql_location_store_t store (options);
    postgresql_relocation_store_t blobs (options);
    expect_store_failure (store.read ({"key"}).result ());
    expect_store_failure (store.write (put ("key", "data")).result ());
    expect_store_failure (store.scan ({}).result ());
    expect_store_failure (blobs.read ({"blob"}).result ());
    expect_store_failure (blobs.put ({"blob"}, spi_bytes ("data"), 1s).result ());
    expect_store_failure (blobs.renew ({"blob"}, 1s).result ());
    expect_store_failure (blobs.erase ({"blob"}).result ());
}

TEST_F (PostgreSqlProvider, FifthSnapshotFails)
{
    postgresql_location_store_t store (db->options);
    ASSERT_TRUE (store.write (put ("a", "a")).result ());
    ASSERT_TRUE (store.write (put ("b", "b")).result ());
    std::optional<store_scan_cursor_t> cursor;
    for (int i = 0; i < 4; ++i) {
        cursor =
          std::get<store_scan_page_t> (store.scan ({.limit = 1}).result ().value ()).next_cursor;
        ASSERT_TRUE (cursor);
    }
    expect_store_failure (store.scan ({.limit = 1}).result ());
    visit_scan_pages (store, {.cursor = cursor, .limit = 1}, [] (const store_scan_page_t &) {});
    EXPECT_TRUE (store.scan ({.limit = 1}).result ());
}

TEST_F (PostgreSqlProvider, CursorFromAnotherInstanceExpires)
{
    postgresql_location_store_t owner (db->options);
    postgresql_location_store_t other (db->options);
    ASSERT_TRUE (owner.write (put ("a", "a")).result ());
    ASSERT_TRUE (owner.write (put ("b", "b")).result ());
    const auto first = std::get<store_scan_page_t> (owner.scan ({.limit = 1}).result ().value ());
    ASSERT_TRUE (first.next_cursor);
    EXPECT_TRUE (std::holds_alternative<store_scan_expired_t> (
      other.scan ({.cursor = first.next_cursor, .limit = 1}).result ().value ()));
}

TEST_F (PostgreSqlProvider, DisconnectedSnapshotExpires)
{
    postgresql_location_store_t store (db->options);
    ASSERT_TRUE (store.write (put ("a", "a")).result ());
    ASSERT_TRUE (store.write (put ("b", "b")).result ());
    const auto cursor =
      std::get<store_scan_page_t> (store.scan ({.limit = 1}).result ().value ()).next_cursor;
    ASSERT_TRUE (cursor);
    auto killed = db->query (
      "SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity WHERE pid<>pg_backend_pid() "
      "AND state='idle in transaction' AND query LIKE '%"
      + db->provider_records () + "%'");
    ASSERT_EQ (PQntuples (killed.get ()), 1);
    ASSERT_STREQ (PQgetvalue (killed.get (), 0, 0), "t");
    EXPECT_TRUE (std::holds_alternative<store_scan_expired_t> (
      store.scan ({.cursor = cursor, .limit = 1}).result ().value ()));
}

TEST_F (PostgreSqlProvider, MissingAndCorruptClockFail)
{
    postgresql_location_store_t store (db->options);
    db->query ("UPDATE " + db->clock + " SET now_ms=9223372036855");
    expect_store_failure (store.read ({"key"}).result ());
    db->query ("DELETE FROM " + db->clock);
    expect_store_failure (store.read ({"key"}).result ());
    expect_store_failure (store.write (put ("key", "data")).result ());
}

TEST_F (PostgreSqlProvider, ReusesConnectionAndClosesConflictTransaction)
{
    postgresql_location_store_t store (db->options);
    ASSERT_TRUE (store.write (put ("key", "first")).result ());
    const auto backend = [&] {
        const auto rows =
          db->query ("SELECT pid,state FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND "
                     "query LIKE '%"
                     + db->provider_records () + "%' ORDER BY pid");
        EXPECT_EQ (PQntuples (rows.get ()), 1);
        if (PQntuples (rows.get ()) != 1)
            return std::string{};
        EXPECT_STREQ (PQgetvalue (rows.get (), 0, 1), "idle");
        return std::string (PQgetvalue (rows.get (), 0, 0));
    };
    ASSERT_TRUE (store.read ({"key"}).result ());
    const auto first_pid = backend ();
    ASSERT_FALSE (first_pid.empty ());
    ASSERT_TRUE (store.read ({"key"}).result ());
    EXPECT_EQ (backend (), first_pid);

    auto conflict = put ("key", "second");
    conflict.conditions.emplace_back (store_version_condition_t{{"key"}, {"p1:0"}});
    ASSERT_TRUE (
      std::holds_alternative<store_write_conflict_t> (store.write (conflict).result ().value ()));
    ASSERT_TRUE (store.read ({"key"}).result ());
    EXPECT_EQ (backend (), first_pid);
    EXPECT_EQ (std::get<store_found_t> (store.read ({"key"}).result ().value ()).value.bytes,
               spi_bytes ("first"));

    ASSERT_TRUE (store.write (put ("counter", "invalid")).result ());
    store_write_request_t add{{}, {store_add_t{{"counter"}, 1}}};
    ASSERT_TRUE (
      std::holds_alternative<store_write_corrupt_t> (store.write (add).result ().value ()));
    ASSERT_TRUE (store.read ({"key"}).result ());
    EXPECT_EQ (backend (), first_pid);
}

TEST_F (PostgreSqlProvider, RelocationNonAppliedResultsCloseTransactions)
{
    postgresql_relocation_store_t blobs (db->options);
    ASSERT_TRUE (std::holds_alternative<blob_stored_t> (
      blobs.put ({"blob"}, spi_bytes ("first"), 1min).result ().value ()));
    ASSERT_TRUE (std::holds_alternative<blob_conflict_t> (
      blobs.put ({"blob"}, spi_bytes ("second"), 1min).result ().value ()));
    ASSERT_TRUE (
      std::holds_alternative<blob_missing_t> (blobs.renew ({"missing"}, 1min).result ().value ()));
    const auto open =
      db->query ("SELECT pid FROM pg_stat_activity WHERE state='idle in transaction' "
                 "AND pid<>pg_backend_pid() AND query LIKE '%"
                 + db->blobs + "%'");
    EXPECT_EQ (PQntuples (open.get ()), 0);
    EXPECT_EQ (std::get<blob_found_t> (blobs.read ({"blob"}).result ().value ()).bytes,
               spi_bytes ("first"));
}

TEST_F (PostgreSqlProvider, ReconnectsAfterBrokenConnection)
{
    postgresql_location_store_t store (db->options);
    ASSERT_TRUE (store.read ({"key"}).result ());
    const auto killed = db->query (
      "SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity WHERE pid<>pg_backend_pid() "
      "AND state='idle' AND query LIKE '%"
      + db->provider_records () + "%'");
    ASSERT_EQ (PQntuples (killed.get ()), 1);
    expect_store_failure (store.read ({"key"}).result ());
    EXPECT_TRUE (store.read ({"key"}).result ());
}

TEST_F (PostgreSqlProvider, ConcurrentCounterEnforcesOneLimit)
{
    postgresql_location_store_t first (db->options);
    postgresql_location_store_t second (db->options);
    store_write_request_t acquire{{store_sum_at_most_condition_t{{store_key_t{"counter"}}, 1, 1}},
                                  {store_add_t{{"counter"}, 1}}};
    auto one = first.write (acquire);
    auto two = second.write (acquire);
    const auto a = one.result ().value ();
    const auto b = two.result ().value ();
    EXPECT_NE (std::holds_alternative<store_write_applied_t> (a),
               std::holds_alternative<store_write_applied_t> (b));
    EXPECT_NE (std::holds_alternative<store_write_conflict_t> (a),
               std::holds_alternative<store_write_conflict_t> (b));
    EXPECT_EQ (std::get<store_found_t> (first.read ({"counter"}).result ().value ()).value.bytes,
               spi_bytes ("1"));
}
#ifdef ZLINK_FRAMEWORK_CPP_TEST_PROBES
TEST_F (PostgreSqlProvider, LiveSnapshotExpiresAfterFiveMinutes)
{
    constexpr auto backend_close_timeout = 2s;
    constexpr auto backend_poll_interval = 5ms;
    struct reset_clock_t
    {
        ~reset_clock_t () { postgresql::detail::set_snapshot_clock_offset_for_test ({}); }
    } reset_clock;
    postgresql_location_store_t store (db->options);
    ASSERT_TRUE (store.write (put ("a", "a")).result ());
    ASSERT_TRUE (store.write (put ("b", "b")).result ());
    const auto snapshot =
      std::get<store_scan_page_t> (store.scan ({.limit = 1}).result ().value ());
    ASSERT_TRUE (snapshot.next_cursor);
    auto remaining = db->query ("SELECT pid FROM pg_stat_activity WHERE pid<>pg_backend_pid() "
                                "AND state='idle in transaction' AND query LIKE '%"
                                + db->provider_records () + "%'");
    ASSERT_EQ (PQntuples (remaining.get ()), 1);
    postgresql::detail::set_snapshot_clock_offset_for_test (5min);
    // 08 §7: the provider closes an expired snapshot transaction without another use of its
    // cursor. The worker closes expired snapshots before it takes each operation, so the
    // second unrelated read finishes only after the close.
    ASSERT_TRUE (store.read ({"a"}).result ());
    ASSERT_TRUE (store.read ({"a"}).result ());
    const auto close_deadline = std::chrono::steady_clock::now () + backend_close_timeout;
    do {
        remaining = db->query ("SELECT pid FROM pg_stat_activity WHERE pid<>pg_backend_pid() "
                               "AND state='idle in transaction' AND query LIKE '%"
                               + db->provider_records () + "%'");
        if (PQntuples (remaining.get ()) == 0)
            break;
        std::this_thread::sleep_for (backend_poll_interval);
    } while (std::chrono::steady_clock::now () < close_deadline);
    EXPECT_EQ (PQntuples (remaining.get ()), 0);
    EXPECT_TRUE (std::holds_alternative<store_scan_expired_t> (
      store.scan ({.cursor = snapshot.next_cursor, .limit = 1}).result ().value ()));
}
#endif

TEST_F (PostgreSqlProvider, CorruptExpiryIsStoreFailure)
{
    postgresql_location_store_t store (db->options);
    ASSERT_TRUE (store.write (put ("key", "value")).result ());
    db->query ("UPDATE " + db->records + " SET expires_ms=-1");
    expect_store_failure (store.read ({"key"}).result ());
    expect_store_failure (store.scan ({}).result ());
}

TEST_F (PostgreSqlProvider, ScanPassesMoreThanOneThousandExpiredRecords)
{
    postgresql_location_store_t store (db->options);
    auto batch = maximum_location_batch ();
    for (auto &mutation : batch.mutations)
        std::get<store_put_t> (mutation).retention = 1ms;
    ASSERT_TRUE (store.write (std::move (batch)).result ());
    ASSERT_TRUE (store.write (put ("batch/z", "live")).result ());
    db->advance (std::chrono::system_clock::time_point (1001ms));
    scan_contents_t actual;
    visit_scan_pages (store, {.prefix = "batch/", .limit = scan_page_items},
                      [&] (const auto &page) { append_items (actual, page); });
    const scan_contents_t expected{{"batch/z", spi_bytes ("live")}};
    EXPECT_EQ (actual, expected);
}

TEST_F (PostgreSqlProvider, RecordAndBlobUseCrossLanguageStorageFormat)
{
    postgresql_location_store_t store (db->options);
    postgresql_relocation_store_t relocation (db->options);
    db->query ("INSERT INTO " + db->records
               + " VALUES ('suite','key',decode('00ff','hex'),7,2000)");
    db->query ("INSERT INTO " + db->blobs + " VALUES ('suite','blob',decode('00ff','hex'),2000)");
    const auto record = std::get<store_found_t> (store.read ({"key"}).result ().value ()).value;
    const auto blob = std::get<blob_found_t> (relocation.read ({"blob"}).result ().value ());
    const auto expected_version = postgresql::detail::version_text (7);
    EXPECT_EQ (record.version.value, expected_version);
    EXPECT_EQ (record.bytes, (std::vector<std::byte>{std::byte{0}, std::byte{255}}));
    EXPECT_EQ (blob.bytes, record.bytes);
    EXPECT_EQ (record.expires_at, std::chrono::system_clock::time_point (2000ms));
    EXPECT_EQ (blob.expires_at, record.expires_at);
    auto change = put ("key", "new");
    change.conditions.emplace_back (store_version_condition_t{{"key"}, {expected_version}});
    EXPECT_TRUE (
      std::holds_alternative<store_write_applied_t> (store.write (change).result ().value ()));
    EXPECT_TRUE (
      std::holds_alternative<store_write_conflict_t> (store.write (change).result ().value ()));
}

#ifdef ZLINK_FRAMEWORK_CPP_TEST_PROBES
TEST_F (PostgreSqlProvider, InjectedAdvisoryLockCollisionCompletesOppositeOrderBatches)
{
    postgresql_location_store_t first (db->options), second (db->options);
    struct reset_t
    {
        ~reset_t () { postgresql::detail::set_lock_number_override_for_test (nullptr); }
    } reset;
    postgresql::detail::set_lock_number_override_for_test (
      [] (std::string_view key) -> std::int64_t { return key == "second" ? -1 : 42; });
    auto forward = put ("first", "f");
    forward.mutations.emplace_back (store_put_t{{"second"}, spi_bytes ("f"), {}});
    forward.mutations.emplace_back (store_put_t{{"collision"}, spi_bytes ("f"), {}});
    auto reverse = put ("collision", "r");
    reverse.mutations.emplace_back (store_put_t{{"second"}, spi_bytes ("r"), {}});
    reverse.mutations.emplace_back (store_put_t{{"first"}, spi_bytes ("r"), {}});
    auto a = first.write (std::move (forward));
    auto b = second.write (std::move (reverse));
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (a.result ().value ()));
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (b.result ().value ()));
    const auto latest =
      std::get<store_found_t> (first.read ({"first"}).result ().value ()).value.bytes;
    EXPECT_EQ (std::get<store_found_t> (first.read ({"second"}).result ().value ()).value.bytes,
               latest);
    EXPECT_EQ (std::get<store_found_t> (first.read ({"collision"}).result ().value ()).value.bytes,
               latest);
}

#endif

TEST_F (PostgreSqlProvider, DeadlineIncludesAdvisoryLockWait)
{
    auto options = db->options;
    options.operation_timeout = 400ms;
    postgresql_location_store_t store (options);
    // SHA-256 of the namespace, NUL separator and "locked", decoded as in .NET.
    lock_key (*db);
    const auto start = std::chrono::steady_clock::now ();
    const auto blocked = store.write (put (std::string (locked_key), "late")).result ();
    expect_store_failure (blocked);
    EXPECT_LT (std::chrono::steady_clock::now () - start, 2s);
    db->query ("SELECT pg_advisory_unlock_all()");
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (
      store.read ({std::string (locked_key)}).result ().value ()));
}

TEST_F (PostgreSqlProvider, MaximumBatchAllowsClockAndOwnerRenewalDuringMutation)
{
    postgresql_location_store_t batch_store (db->options), owner (db->options);
    const auto lease = std::get<store_write_applied_t> (
      owner.write (put ("owner", "before", 1min)).result ().value ());
    auto request = maximum_location_batch ();
    const auto &first_key = std::get<store_put_t> (request.mutations.front ()).key.value;
    db->query ("CREATE FUNCTION " + db->options.schema
               + ".pause() RETURNS trigger LANGUAGE plpgsql AS "
                 "$$ BEGIN PERFORM pg_advisory_xact_lock(42); RETURN NEW; END $$;"
                 "CREATE TRIGGER pause BEFORE INSERT ON "
               + db->records + " FOR EACH ROW WHEN (NEW.key=convert_to('" + first_key
               + "','UTF8')) EXECUTE FUNCTION " + db->options.schema + ".pause()");
    db->query ("SET statement_timeout = 3000; SELECT pg_advisory_lock(42)");
    auto batch = batch_store.write (std::move (request));
    const bool entered = db->waiting ("advisory");
    if (entered) {
        db->advance (std::chrono::system_clock::time_point (2000ms));
        auto renewal = put ("owner", "after", 1min);
        renewal.conditions.emplace_back (
          store_version_condition_t{{"owner"}, lease.put_versions.at (0).version});
        const auto start = std::chrono::steady_clock::now ();
        const auto renewed = owner.write (std::move (renewal)).result ();
        EXPECT_LT (std::chrono::steady_clock::now () - start, 3s);
        EXPECT_TRUE (renewed && std::holds_alternative<store_write_applied_t> (renewed.value ()));
    }
    db->query ("SELECT pg_advisory_unlock_all()");
    ASSERT_TRUE (entered);
    const auto result = std::get<store_write_applied_t> (batch.result ().value ());
    EXPECT_EQ (result.put_versions.size (), write_keys);
    EXPECT_EQ (result.store_now, lease.store_now);
}

TEST_F (PostgreSqlProvider, QuotedSchemaName)
{
    auto options = db->options;
    options.schema += "\"quoted";
    const auto quoted = "\"" + db->options.schema + "\"\"quoted\"";
    const auto restore_sql = "ALTER SCHEMA " + quoted + " RENAME TO " + db->options.schema;
    db->query ("ALTER SCHEMA " + db->options.schema + " RENAME TO " + quoted);
    struct schema_restore_t
    {
        PGconn *connection;
        const std::string &sql;

        ~schema_restore_t ()
        {
            const sql_result_t result (PQexec (connection, sql.c_str ()), PQclear);
            EXPECT_EQ (PQresultStatus (result.get ()), PGRES_COMMAND_OK);
        }
    } restore{db->connection.get (), restore_sql};
    postgresql_location_store_t store (options);
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (
      store.write (put ("key", "data")).result ().value ()));
}

}

INSTANTIATE_TEST_SUITE_P (PostgreSQL, LocationSpiContract, testing::Values (&pg_location));
INSTANTIATE_TEST_SUITE_P (PostgreSQL,
                          LocationCursorPageBoundsContract,
                          testing::Values (&pg_location));
INSTANTIATE_TEST_SUITE_P (PostgreSQL,
                          LocationSnapshotClockContract,
                          testing::Values (&pg_location));
INSTANTIATE_TEST_SUITE_P (PostgreSQL,
                          LocationUnknownCommitContract,
                          testing::Values (&pg_location));
INSTANTIATE_TEST_SUITE_P (PostgreSQL, RelocationSpiContract, testing::Values (&pg_relocation));
} // namespace zlink::framework::test
