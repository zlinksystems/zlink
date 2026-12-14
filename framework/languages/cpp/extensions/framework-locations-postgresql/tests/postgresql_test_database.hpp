/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/locations/postgresql.hpp>

#include <gtest/gtest.h>
#include <libpq-fe.h>

#include <cstdlib>
#include <stdexcept>
#include <string_view>
#include <thread>

namespace zlink::framework::test::postgresql_test
{
using namespace std::chrono_literals;
using postgresql::postgresql_location_options_t;

using sql_result_t = std::unique_ptr<PGresult, decltype (&PQclear)>;
using sql_connection_t = std::unique_ptr<PGconn, decltype (&PQfinish)>;

// The connection string of the test server, or nullptr when none is configured.
// CI sets ZLINK_REQUIRE_PG=1 with its server; then a missing connection throws, so the
// calling test fails instead of skipping and a green job proves the tests ran.
inline const char *test_connection_string ()
{
    const auto *connection = std::getenv ("ZLINK_POSTGRESQL_CONNECTION_STRING");
    if (connection && *connection)
        return connection;
    const auto *required = std::getenv ("ZLINK_REQUIRE_PG");
    if (required && std::string_view (required) == "1")
        throw std::runtime_error (
          "ZLINK_REQUIRE_PG=1 but ZLINK_POSTGRESQL_CONNECTION_STRING is not set");
    return nullptr;
}

class database_t
{
  public:
    explicit database_t (const char *conninfo) :
        options{.connection_string = conninfo,
                .schema =
                  "pgc_"
                  + std::to_string (std::chrono::steady_clock::now ().time_since_epoch ().count ()),
                .key_namespace = "suite"},
        connection (PQconnectdb (conninfo), PQfinish),
        clock (options.schema + ".zlink_store_clock"),
        records (options.schema + ".zlink_location_record"),
        blobs (options.schema + ".zlink_relocation_blob")
    {
        if (PQstatus (connection.get ()) != CONNECTION_OK)
            throw std::runtime_error ("PostgreSQL test connection failed");
        query ("SET client_min_messages = warning");
        query (
          "CREATE SCHEMA " + options.schema + "; CREATE TABLE " + clock
          + " (namespace text PRIMARY KEY,now_ms bigint NOT NULL,clock_revision bigint NOT NULL)"
          + "; CREATE TABLE " + records
          + " (namespace text NOT NULL,key bytea NOT NULL,value bytea NOT NULL,version bigint NOT "
            "NULL,expires_ms bigint NULL,PRIMARY KEY(namespace,key))"
          + "; CREATE INDEX ON " + records + " (namespace,expires_ms) WHERE expires_ms IS NOT NULL"
          + "; CREATE TABLE " + blobs
          + " (namespace text NOT NULL,reference bytea NOT NULL,payload bytea NOT NULL,expires_ms "
            "bigint NOT NULL,PRIMARY KEY(namespace,reference))"
          + "; CREATE INDEX ON " + blobs + " (namespace,expires_ms)" + "; CREATE SEQUENCE "
          + options.schema + ".zlink_location_version AS bigint MINVALUE 1 NO CYCLE"
          + "; INSERT INTO " + clock + " VALUES ('suite',1000,1)");
    }

    ~database_t ()
    {
        sql_result_t result (
          PQexec (connection.get (), ("DROP SCHEMA " + options.schema + " CASCADE").c_str ()),
          PQclear);
        EXPECT_EQ (PQresultStatus (result.get ()), PGRES_COMMAND_OK);
    }

    sql_result_t query (const std::string &sql)
    {
        sql_result_t result (PQexec (connection.get (), sql.c_str ()), PQclear);
        const auto status = PQresultStatus (result.get ());
        if (status != PGRES_TUPLES_OK && status != PGRES_COMMAND_OK)
            throw std::runtime_error (PQresultErrorMessage (result.get ()));
        return result;
    }

    void advance (std::chrono::system_clock::time_point time)
    {
        const auto value =
          std::chrono::duration_cast<std::chrono::milliseconds> (time.time_since_epoch ()).count ();
        query ("UPDATE " + clock + " SET now_ms=GREATEST(now_ms," + std::to_string (value)
               + "),clock_revision=clock_revision+1 WHERE namespace='suite'");
    }

    bool waiting (std::string_view event)
    {
        const auto until = std::chrono::steady_clock::now () + 3s;
        do {
            auto result =
              query ("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE query LIKE '%"
                     + provider_records () + "%' AND pid<>pg_backend_pid() AND wait_event='"
                     + std::string (event) + "')");
            if (*PQgetvalue (result.get (), 0, 0) == 't')
                return true;
            std::this_thread::sleep_for (5ms);
        } while (std::chrono::steady_clock::now () < until);
        return false;
    }

    // True while a backend other than this connection waits in pg_advisory_xact_lock.
    // The lock statement does not name a provider table, so waiting() cannot see it.
    bool waiting_for_advisory_lock ()
    {
        const auto until = std::chrono::steady_clock::now () + 3s;
        do {
            auto result = query (
              "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE query LIKE "
              "'%pg_advisory_xact_lock%' AND pid<>pg_backend_pid() AND wait_event='advisory')");
            if (*PQgetvalue (result.get (), 0, 0) == 't')
                return true;
            std::this_thread::sleep_for (5ms);
        } while (std::chrono::steady_clock::now () < until);
        return false;
    }

    std::string provider_records () const
    {
        return "\"" + options.schema + "\".zlink_location_record";
    }

    postgresql_location_options_t options;
    sql_connection_t connection;
    std::string clock;
    std::string records;
    std::string blobs;
};

inline std::string proxy_conninfo (PGconn *connection, unsigned short port)
{
    const std::unique_ptr<PQconninfoOption, decltype (&PQconninfoFree)> options (
      PQconninfo (connection), PQconninfoFree);
    if (!options)
        throw std::runtime_error ("Reading PostgreSQL test connection options failed");
    std::string conninfo;
    for (auto option = options.get (); option->keyword; ++option) {
        const std::string_view key (option->keyword);
        if (!option->val || key == "host" || key == "hostaddr" || key == "port" || key == "sslmode"
            || key == "gssencmode")
            continue;
        conninfo += key;
        conninfo += "='";
        for (const char c : std::string_view (option->val)) {
            if (c == '\\' || c == '\'')
                conninfo += '\\';
            conninfo += c;
        }
        conninfo += "' ";
    }
    return conninfo + "host=127.0.0.1 port=" + std::to_string (port)
           + " sslmode=disable gssencmode=disable";
}
} // namespace zlink::framework::test::postgresql_test
