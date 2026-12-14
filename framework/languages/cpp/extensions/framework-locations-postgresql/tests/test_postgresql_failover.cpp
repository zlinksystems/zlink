/* SPDX-License-Identifier: Elastic-2.0 */
#include "client.hpp"
#include "postgresql_test_database.hpp"
#include "../../../tests/support/provider_spi_boundaries.hpp"

#include <cstdlib>
#include <filesystem>
#include <fstream>

namespace zlink::framework::test
{
namespace
{
using namespace std::chrono_literals;
using namespace postgresql;
using namespace postgresql_test;

constexpr auto phase_timeout = 15s;
constexpr auto disconnected_deadline = 800ms;
constexpr auto payload = std::byte{'x'};

store_write_request_t put (std::string key)
{
    return {{}, {store_put_t{{std::move (key)}, {payload}, {}}}};
}

void request_phase (const std::filesystem::path &control, const char *phase)
{
    std::ofstream signal (control / phase);
    if (!signal)
        throw std::runtime_error ("Could not signal the test cluster");
}

bool wait_for_phase (const std::filesystem::path &control, const char *phase)
{
    const auto until = std::chrono::steady_clock::now () + phase_timeout;
    do {
        if (std::filesystem::exists (control / phase))
            return true;
        std::this_thread::sleep_for (20ms);
    } while (std::chrono::steady_clock::now () < until);
    return false;
}

bool configured (const char *value)
{
    return value && *value;
}

TEST (PostgreSqlFailover, SynchronousCommitAndPromotion)
{
    const auto *enabled = std::getenv ("ZLINK_POSTGRESQL_FAILOVER_TEST");
    const auto *primary = std::getenv ("ZLINK_POSTGRESQL_PRIMARY_CONNECTION_STRING");
    const auto *standby = std::getenv ("ZLINK_POSTGRESQL_STANDBY_CONNECTION_STRING");
    const auto *control = std::getenv ("ZLINK_POSTGRESQL_FAILOVER_CONTROL_DIR");
    if (!configured (enabled) || std::string_view (enabled) != "1" || !configured (primary)
        || !configured (standby) || !configured (control))
        GTEST_SKIP () << "Run the repository failover script with a synchronous cluster";

    database_t db (primary);
    auto replica_options = db.options;
    replica_options.connection_string = standby;
    postgresql_location_store_t replica (replica_options);
    postgresql_relocation_store_t replica_blobs (replica_options);
    expect_store_failure (replica.read ({"key"}).result ());
    expect_store_failure (replica.write (put ("key")).result ());
    expect_store_failure (replica.scan ({}).result ());
    expect_store_failure (replica_blobs.read ({"blob"}).result ());
    expect_store_failure (replica_blobs.put ({"blob"}, {&payload, 1}, 1s).result ());
    expect_store_failure (replica_blobs.renew ({"blob"}, 1s).result ());
    expect_store_failure (replica_blobs.erase ({"blob"}).result ());

    postgresql_location_store_t leader (db.options);
    const auto write =
      std::get<store_write_applied_t> (leader.write (put ("acknowledged")).result ().value ());
    const auto acknowledged = write.put_versions.at (0).version.value;
    const auto original =
      std::get<store_found_t> (leader.read ({"acknowledged"}).result ().value ());
    EXPECT_EQ (original.value.version.value, acknowledged);

    request_phase (control, "stop-standby");
    ASSERT_TRUE (wait_for_phase (control, "standby-stopped"));
    {
        auto options = db.options;
        options.operation_timeout = disconnected_deadline;
        postgresql_location_store_t deadline_store (options);
        expect_store_failure (deadline_store.write (put ("timeout")).result ());
    }
    // A write that ended at its deadline has an unknown outcome (08 section 11, 328):
    // PostgreSQL may keep the local commit after the cancel. Found with that write's
    // bytes or Missing are the only acceptable observations.
    const auto timed_out = leader.read ({"timeout"}).result ().value ();
    if (const auto *found = std::get_if<store_found_t> (&timed_out)) {
        EXPECT_EQ (found->value.bytes, (std::vector<std::byte>{payload}));
        EXPECT_TRUE (found->value.version.value.starts_with (postgresql::detail::version_prefix));
    } else {
        EXPECT_TRUE (std::holds_alternative<store_missing_t> (timed_out));
    }

    auto pending = leader.write (put ("unknown"));
    request_phase (control, "await-commit");
    expect_store_failure (pending.result ());
    ASSERT_TRUE (wait_for_phase (control, "standby-promoted"));
    db.connection.reset (PQconnectdb (standby));
    ASSERT_EQ (PQstatus (db.connection.get ()), CONNECTION_OK);

    const auto reconstructed = replica.read ({"unknown"}).result ().value ();
    if (const auto *found = std::get_if<store_found_t> (&reconstructed)) {
        EXPECT_EQ (found->value.bytes, (std::vector<std::byte>{payload}));
        EXPECT_TRUE (found->value.version.value.starts_with (postgresql::detail::version_prefix));
    } else {
        EXPECT_TRUE (std::holds_alternative<store_missing_t> (reconstructed));
    }

    const auto retained =
      std::get<store_found_t> (replica.read ({"acknowledged"}).result ().value ());
    EXPECT_EQ (retained.value.version.value, acknowledged);
    EXPECT_EQ (retained.value.bytes, original.value.bytes);
    const auto after_promotion =
      std::get<store_write_applied_t> (replica.write (put ("after-promotion")).result ().value ());
    const auto version_number = [] (const std::string &version) {
        return std::stoll (version.substr (postgresql::detail::version_prefix.size ()));
    };
    EXPECT_GT (version_number (after_promotion.put_versions.at (0).version.value),
               version_number (acknowledged));
}
}
} // namespace zlink::framework::test
