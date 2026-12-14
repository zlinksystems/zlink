/* SPDX-License-Identifier: Elastic-2.0 */
#include "client.hpp"

#include <zlink/framework/detail/utf8.hpp>

#include <openssl/sha.h>

#include <algorithm>
#include <bit>
#include <climits>
#include <cerrno>
#include <stdexcept>

#ifdef _WIN32
#include <winsock2.h>
#else
#include <poll.h>
#endif

namespace zlink::framework::postgresql::detail
{
namespace
{
using namespace std::chrono;

std::string quoted_schema (const std::string &schema)
{
    if (schema.empty () || schema.find ('\0') != std::string::npos)
        throw std::invalid_argument ("Invalid PostgreSQL schema.");
    std::string quoted = "\"";
    for (const char c : schema) {
        quoted += c;
        if (c == '"')
            quoted += c;
    }
    return quoted + '"';
}

std::string checked_conninfo (std::string input)
{
    if (input.find_first_not_of (" \r\t\n\v\f") == std::string::npos
        || input.find ('\0') != std::string::npos)
        throw std::invalid_argument ("Invalid PostgreSQL connection string.");
    char *error = nullptr;
    const std::unique_ptr<PQconninfoOption, decltype (&PQconninfoFree)> parsed (
      PQconninfoParse (input.c_str (), &error), PQconninfoFree);
    PQfreemem (error);
    if (!parsed)
        throw std::invalid_argument ("Invalid PostgreSQL connection string.");
    return input;
}

template <typename T> void append_big_endian (std::string &output, T value)
{
    for (std::size_t i = sizeof (T); i != 0; --i)
        output += static_cast<char> (value >> (CHAR_BIT * (i - 1)));
}

std::int64_t read_int64 (std::string_view input)
{
    if (input.size () != sizeof (std::uint64_t))
        throw database_error_t ();
    std::uint64_t bits = 0;
    for (const unsigned char byte : input)
        bits = (bits << CHAR_BIT) | byte;
    return std::bit_cast<std::int64_t> (bits);
}

std::string array_header (std::uint32_t type, std::size_t count)
{
    std::string out;
    append_big_endian (out, std::uint32_t{1});
    append_big_endian (out, std::uint32_t{0});
    append_big_endian (out, type);
    append_big_endian (out, static_cast<std::uint32_t> (count));
    append_big_endian (out, std::uint32_t{1});
    return out;
}

void wait_socket (int socket, short event, deadline_t deadline)
{
    if (socket < 0)
        throw database_error_t (true);
    for (;;) {
        const int timeout =
          static_cast<int> (std::min<std::int64_t> (remaining (deadline).count (), INT_MAX));
#ifdef _WIN32
        WSAPOLLFD descriptor{static_cast<SOCKET> (socket), event, 0};
        const int ready = WSAPoll (&descriptor, 1, timeout);
        const bool interrupted = ready < 0 && WSAGetLastError () == WSAEINTR;
#else
        pollfd descriptor{socket, event, 0};
        const int ready = poll (&descriptor, 1, timeout);
        const bool interrupted = ready < 0 && errno == EINTR;
#endif
        if (ready > 0)
            return;
        if (ready < 0 && !interrupted)
            throw database_error_t (true);
    }
}

bool connection_error (PGconn *connection, PGresult *result)
{
    const char *state = PQresultErrorField (result, PG_DIAG_SQLSTATE);
    const std::string_view code = state ? state : "";
    return PQstatus (connection) == CONNECTION_BAD || code.starts_with ("08") || code == "57P01"
           || code == "57P02" || code == "57P03";
}
}

deadline_t deadline_after (deadline_t start, std::chrono::milliseconds duration)
{
    if (duration
        >= std::chrono::duration_cast<std::chrono::milliseconds> (deadline_t::max () - start))
        return deadline_t::max ();
    return start + duration;
}

std::chrono::milliseconds remaining (deadline_t deadline)
{
    const auto now = monotonic_t::now ();
    if (now >= deadline)
        throw deadline_error_t ();
    return std::chrono::ceil<std::chrono::milliseconds> (deadline - now);
}

store_time_t store_time (std::int64_t value)
{
    if (value < 0 || value > pg_limits::max_time)
        throw database_error_t ();
    return store_time_t (std::chrono::milliseconds (value));
}

std::string version_text (std::int64_t value)
{
    if (value < 1)
        throw database_error_t ();
    return std::string (version_prefix) + std::to_string (value);
}

void validate_retention (std::chrono::milliseconds retention)
{
    if (retention.count () <= 0)
        throw std::invalid_argument ("PostgreSQL Store retention must be positive.");
}

std::string hex (std::string_view input)
{
    constexpr std::string_view digits = "0123456789abcdef";
    std::string result;
    result.reserve (2 * input.size ());
    for (const unsigned char byte : input) {
        result += digits[byte >> 4];
        result += digits[byte & 15];
    }
    return result;
}

std::optional<std::string> unhex (std::string_view input)
{
    if (input.size () % 2)
        return {};
    std::string result;
    result.reserve (input.size () / 2);
    constexpr std::string_view digits = "0123456789abcdef";
    for (std::size_t i = 0; i < input.size (); i += 2) {
        const auto high = digits.find (input[i]);
        const auto low = digits.find (input[i + 1]);
        if (high == digits.npos || low == digits.npos)
            return {};
        result += static_cast<char> (high * 16 + low);
    }
    return result;
}

std::int64_t lock_number (std::string_view ns, std::string_view key)
{
    std::string bytes (ns);
    bytes += '\0';
    bytes += key;
    unsigned char digest[SHA256_DIGEST_LENGTH];
    if (!SHA256 (reinterpret_cast<const unsigned char *> (bytes.data ()), bytes.size (), digest))
        throw database_error_t ();
    return read_int64 ({reinterpret_cast<const char *> (digest), sizeof (std::int64_t)});
}

std::string byte_array (std::span<const std::string_view> values)
{
    constexpr std::uint32_t bytea_oid = 17;
    auto result = array_header (bytea_oid, values.size ());
    std::size_t size = result.size () + sizeof (std::uint32_t) * values.size ();
    for (const auto value : values)
        size += value.size ();
    result.reserve (size);
    for (const auto value : values) {
        append_big_endian (result, static_cast<std::uint32_t> (value.size ()));
        result += value;
    }
    return result;
}

std::string int_array (std::span<const std::int64_t> values)
{
    constexpr std::uint32_t int8_oid = 20;
    auto result = array_header (int8_oid, values.size ());
    result.reserve (result.size ()
                    + (sizeof (std::uint32_t) + sizeof (std::int64_t)) * values.size ());
    for (const auto value : values) {
        append_big_endian (result, static_cast<std::uint32_t> (sizeof (value)));
        append_big_endian (result, static_cast<std::uint64_t> (value));
    }
    return result;
}

std::string_view query_result_t::bytes (int row, int col) const
{
    return {PQgetvalue (_result.get (), row, col),
            static_cast<std::size_t> (PQgetlength (_result.get (), row, col))};
}

std::int64_t query_result_t::integer (int row, int col) const
{
    return read_int64 (bytes (row, col));
}

std::optional<std::int64_t> query_result_t::expiry (int row, int col) const
{
    if (null (row, col))
        return {};
    const auto time = integer (row, col);
    (void) store_time (time);
    return time;
}

connection_t::connection_t (const std::string &conninfo, deadline_t deadline) :
    _connection (PQconnectStart (conninfo.c_str ()), PQfinish)
{
    auto *const connection = _connection.get ();
    if (!connection || PQstatus (connection) == CONNECTION_BAD)
        throw database_error_t (true);
    auto status = PGRES_POLLING_WRITING;
    while (status != PGRES_POLLING_OK) {
        if (status == PGRES_POLLING_FAILED)
            throw database_error_t (true);
        wait_socket (PQsocket (connection), status == PGRES_POLLING_READING ? POLLIN : POLLOUT,
                     deadline);
        status = PQconnectPoll (connection);
    }
    if (PQsetnonblocking (connection, 1) != 0)
        throw database_error_t (true);
}

// The operation deadline has one owner: the client. Every connect, flush and poll
// waits at most until `deadline`, and an expired statement throws
// query_deadline_error_t, whose cancel_query sends PQcancel (08 section 11,
// 339-340: all statements of an operation use its remaining time). No server-side
// statement_timeout is sent, so a statement costs one round trip.
query_result_t connection_t::query (deadline_t deadline,
                                    const std::string &sql,
                                    std::span<const sql_parameter_t> parameters)
{
    return execute (deadline, sql, parameters, {});
}

void connection_t::each_row (deadline_t deadline,
                             const std::string &sql,
                             std::span<const sql_parameter_t> parameters,
                             const row_reader_t &read_row)
{
    execute (deadline, sql, parameters, read_row);
}

query_result_t connection_t::execute (deadline_t deadline,
                                      const std::string &sql,
                                      std::span<const sql_parameter_t> parameters,
                                      const row_reader_t &read_row)
{
    auto *const connection = _connection.get ();
    std::vector<const char *> values;
    std::vector<int> lengths, formats;
    values.reserve (parameters.size ());
    lengths.reserve (parameters.size ());
    formats.reserve (parameters.size ());
    for (const auto &parameter : parameters) {
        values.push_back (parameter.data ());
        lengths.push_back (parameter.length ());
        formats.push_back (parameter.format ());
    }
    (void) remaining (deadline);
    if (PQsendQueryParams (connection, sql.c_str (), static_cast<int> (parameters.size ()), nullptr,
                           values.data (), lengths.data (), formats.data (), 1)
        != 1)
        throw database_error_t (PQstatus (connection) == CONNECTION_BAD);
    try {
        if (read_row && PQsetSingleRowMode (connection) != 1)
            throw database_error_t ();
        for (int flushed; (flushed = PQflush (connection)) != 0;) {
            if (flushed < 0)
                throw database_error_t (true);
            wait_socket (PQsocket (connection), POLLOUT, deadline);
        }
        query_result_t last (nullptr);
        bool completed = false;
        for (;;) {
            (void) remaining (deadline);
            if (PQconsumeInput (connection) != 1)
                throw database_error_t (true);
            while (PQisBusy (connection)) {
                wait_socket (PQsocket (connection), POLLIN, deadline);
                if (PQconsumeInput (connection) != 1)
                    throw database_error_t (true);
            }
            auto *raw = PQgetResult (connection);
            if (!raw)
                break;
            query_result_t current (raw);
            switch (PQresultStatus (raw)) {
                case PGRES_SINGLE_TUPLE:
                    read_row (current);
                    break;
                case PGRES_TUPLES_OK:
                case PGRES_COMMAND_OK:
                    completed = true;
                    last = std::move (current);
                    break;
                default:
                    throw database_error_t (connection_error (connection, raw));
            }
        }
        if (!completed)
            throw database_error_t (true);
        return last;
    }
    catch (const deadline_error_t &) {
        throw query_deadline_error_t (connection);
    }
}

void cancel_query (const cancel_connection_t &cancellation) noexcept
{
    if (PQcancelStart (cancellation.get ()) != 1)
        return;

    // The operation has already completed. Bound disposal of the cancellation
    // connection independently of the expired operation's result.
    constexpr auto cancellation_drain = std::chrono::seconds (2);
    const auto deadline = monotonic_t::now () + cancellation_drain;
    try {
        auto state = PGRES_POLLING_WRITING;
        while (state == PGRES_POLLING_WRITING || state == PGRES_POLLING_READING) {
            wait_socket (PQcancelSocket (cancellation.get ()),
                         state == PGRES_POLLING_READING ? POLLIN : POLLOUT, deadline);
            state = PQcancelPoll (cancellation.get ());
        }
    }
    catch (const database_error_t &) {
        // The original connection has closed and its outcome remains unknown.
    }
}

database_t::database_t (postgresql_location_options_t options) :
    ns (std::move (options.key_namespace)),
    timeout (options.operation_timeout),
    clock (quoted_schema (options.schema) + ".zlink_store_clock"),
    records (quoted_schema (options.schema) + ".zlink_location_record"),
    blobs (quoted_schema (options.schema) + ".zlink_relocation_blob"),
    sequence (quoted_schema (options.schema) + ".zlink_location_version"),
    _conninfo (checked_conninfo (std::move (options.connection_string)))
{
    if (ns.empty () || ns.size () > 64 || !zlink::framework::detail::is_valid_utf8 (ns)
        || ns.find ('\0') != std::string::npos || timeout.count () <= 0)
        throw std::invalid_argument ("Invalid PostgreSQL Store options.");
}

connection_t database_t::connect (deadline_t deadline) const
{
    return connection_t (_conninfo, deadline);
}

connection_t &database_t::operation_connection (deadline_t deadline) const
{
    if (!_operation_connection) {
        auto connection = std::make_unique<connection_t> (_conninfo, deadline);
        check_primary (*connection, deadline);
        _operation_connection = std::move (connection);
    }
    return *_operation_connection;
}

void database_t::check_primary (connection_t &connection, deadline_t deadline) const
{
    const auto result = connection.query (deadline, std::string ("SELECT ") + primary_predicate);
    if (result.rows () != 1 || result.bytes (0, 0) != std::string_view ("\1", 1))
        throw database_error_t ();
}

std::int64_t
database_t::now (connection_t &connection, deadline_t deadline, clock_read_t mode) const
{
    auto sql = "SELECT now_ms FROM " + clock + " WHERE namespace=$1";
    if (mode == clock_read_t::share)
        sql += " FOR SHARE";
    const auto result = connection.query (deadline, sql, {ns});
    if (result.rows () != 1)
        throw database_error_t ();
    const auto now = result.integer (0, 0);
    (void) store_time (now);
    return now;
}

void store_worker_t::start (std::shared_ptr<void> lifetime)
{
    _worker = std::thread ([this, lifetime = std::move (lifetime)] { drain (); });
}

void store_worker_t::close ()
{
    {
        std::lock_guard lock (_mutex);
        _closing = true;
    }
    _ready.notify_one ();
    if (_worker.get_id () == std::this_thread::get_id ()
        || zlink::framework::detail::current_completion_owner () != nullptr)
        _worker.detach ();
    else
        _worker.join ();
}

bool store_worker_t::enqueue (std::function<void ()> work)
{
    {
        std::lock_guard lock (_mutex);
        if (_closing)
            return false;
        _pending.push_back (std::move (work));
    }
    _ready.notify_one ();
    return true;
}

void store_worker_t::drain ()
{
    for (;;) {
        const auto expiry = close_expired_snapshots ();
        std::function<void ()> next;
        {
            std::unique_lock lock (_mutex);
            if (!_ready.wait_until (lock, expiry, [&] { return _closing || !_pending.empty (); }))
                continue;
            if (_pending.empty ())
                break;
            next = std::move (_pending.front ());
            _pending.pop_front ();
        }
        next ();
    }
    close_snapshots ();
}
} // namespace zlink::framework::postgresql::detail
