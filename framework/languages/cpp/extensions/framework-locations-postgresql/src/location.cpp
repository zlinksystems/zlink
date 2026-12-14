/* SPDX-License-Identifier: Elastic-2.0 */
#include "client.hpp"

#include "location_test.hpp"

#include "runtime/locations/location_store_write.hpp"

#include <zlink/framework/detail/utf8.hpp>

#include <openssl/rand.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <map>
#include <ranges>
#include <set>

namespace zlink::framework::postgresql
{
namespace
{
using namespace detail;
using namespace detail::pg_limits;

#ifdef ZLINK_FRAMEWORK_CPP_TEST_PROBES
thread_local lock_number_override_t lock_override = nullptr;
std::atomic<monotonic_t::duration::rep> snapshot_clock_offset{0};
#else
constexpr lock_number_override_t lock_override = nullptr;
#endif

deadline_t snapshot_now ()
{
#ifdef ZLINK_FRAMEWORK_CPP_TEST_PROBES
    return monotonic_t::now ()
           + monotonic_t::duration (snapshot_clock_offset.load (std::memory_order_relaxed));
#else
    return monotonic_t::now ();
#endif
}

constexpr auto snapshot_lifetime = std::chrono::minutes (5);
constexpr std::size_t max_snapshots = 4;
constexpr char acquire_locks[] =
  "SELECT pg_advisory_xact_lock(number) FROM unnest($1::bigint[]) AS locks(number) ORDER BY number";

struct row_t
{
    std::vector<std::byte> value;
    std::int64_t version;
    std::optional<std::int64_t> expiry;
};

std::optional<store_time_t> time_of (std::optional<std::int64_t> expiry)
{
    return expiry ? std::optional (store_time (*expiry)) : std::nullopt;
}

store_value_t store_value (const query_result_t &reply,
                           int row,
                           int col,
                           std::int64_t now,
                           std::optional<std::int64_t> expiry)
{
    const auto payload = reply.bytes (row, col);
    if (payload.size () > value_bytes)
        throw database_error_t ();
    return {copy_bytes (payload),
            {version_text (reply.integer (row, col + 1))},
            time_of (expiry),
            store_time (now)};
}

std::string snapshot_id ()
{
    unsigned char bytes[16];
    if (RAND_bytes (bytes, sizeof (bytes)) != 1)
        throw database_error_t ();
    return hex ({reinterpret_cast<const char *> (bytes), sizeof (bytes)});
}

std::string prefix_end (std::string prefix)
{
    while (!prefix.empty () && static_cast<unsigned char> (prefix.back ()) == 255)
        prefix.pop_back ();
    if (!prefix.empty ())
        prefix.back () = static_cast<char> (static_cast<unsigned char> (prefix.back ()) + 1);
    return prefix;
}

using key_set_t = std::set<std::string_view, std::less<>>;
using decision_rows_t = std::map<std::string, row_t, std::less<>>;

key_set_t batch_keys (const store_write_request_t &request)
{
    key_set_t keys;
    for (const auto &condition : request.conditions)
        runtime::for_each_condition_key (condition,
                                         [&] (const auto &key) { keys.insert (key.value); });
    for (const auto &mutation : request.mutations)
        std::visit ([&] (const auto &item) { keys.insert (item.key.value); }, mutation);
    return keys;
}

key_set_t decision_keys (const store_write_request_t &request)
{
    key_set_t keys;
    for (const auto &condition : request.conditions)
        runtime::for_each_condition_key (condition,
                                         [&] (const auto &key) { keys.insert (key.value); });
    for (const auto &mutation : request.mutations)
        if (const auto *add = std::get_if<store_add_t> (&mutation))
            keys.insert (add->key.value);
    return keys;
}

struct decision_t
{
    std::int64_t now;
    decision_rows_t rows;

    const row_t *live (const store_key_t &key) const
    {
        const auto it = rows.find (key.value);
        if (it == rows.end () || (it->second.expiry && *it->second.expiry <= now))
            return nullptr;
        return &it->second;
    }

    std::optional<std::int64_t> counter (const store_key_t &key) const
    {
        const auto *row = live (key);
        return row ? runtime::parse_location_counter (byte_view (row->value))
                   : std::optional<std::int64_t> (0);
    }
};

runtime::location_sum_result_t evaluate (const store_write_request_t &request,
                                         const decision_t &decision)
{
    using outcome_t = runtime::location_sum_result_t;
    for (const auto &condition : request.conditions) {
        const auto outcome = std::visit (
          [&] (const auto &item) {
              using condition_t = std::decay_t<decltype (item)>;
              if constexpr (std::is_same_v<condition_t, store_sum_at_most_condition_t>) {
                  return runtime::evaluate_location_sum (
                    item, [&] (const auto &key) { return decision.counter (key); });
              } else {
                  const auto *row = decision.live (item.key);
                  bool matches;
                  if constexpr (std::is_same_v<condition_t, store_missing_condition_t>)
                      matches = !row;
                  else if constexpr (std::is_same_v<condition_t, store_version_condition_t>)
                      matches = row && version_text (row->version) == item.expected.value;
                  else
                      matches = row && row->value == item.expected;
                  return matches ? outcome_t::matches : outcome_t::exceeds;
              }
          },
          condition);
        if (outcome != outcome_t::matches)
            return outcome;
    }
    return outcome_t::matches;
}

bool expired_at_commit (const store_condition_t &condition,
                        const decision_t &read,
                        std::int64_t apply_time)
{
    return std::visit (
      [&] (const auto &item) {
          using condition_t = std::decay_t<decltype (item)>;
          if constexpr (std::is_same_v<condition_t, store_version_condition_t>
                        || std::is_same_v<condition_t, store_value_condition_t>) {
              const auto *row = read.live (item.key);
              return row && row->expiry && *row->expiry <= apply_time;
          }
          return false;
      },
      condition);
}
}

#ifdef ZLINK_FRAMEWORK_CPP_TEST_PROBES
void detail::set_lock_number_override_for_test (lock_number_override_t mapping)
{
    lock_override = mapping;
}

void detail::set_snapshot_clock_offset_for_test (monotonic_t::duration offset)
{
    snapshot_clock_offset.store (offset.count (), std::memory_order_relaxed);
}
#endif

struct postgresql_location_store_t::impl_t final : store_worker_t
{
    explicit impl_t (postgresql_location_options_t options) : db (std::move (options)) {}
    void discard_operation_connection () override { db.discard_operation_connection (); }

    store_read_result_t read (const store_key_t &key, deadline_t deadline) const
    {
        auto &connection = db.operation_connection (deadline);
        const auto result = connection.query (
          deadline,
          "SELECT c.now_ms,r.value,r.version,r.expires_ms FROM " + db.clock + " c LEFT JOIN "
            + db.records + " r ON r.namespace=c.namespace AND r.key=$1 WHERE c.namespace=$2",
          {sql_parameter_t::binary (key.value), db.ns});
        if (result.rows () != 1)
            throw database_error_t ();
        const auto now = result.integer (0, 0);
        const auto expiry = result.expiry (0, 3);
        if (result.null (0, 1) || (expiry && *expiry <= now))
            return store_missing_t{store_time (now)};
        return store_found_t{store_value (result, 0, 1, now, expiry)};
    }

    decision_t
    read_decision (connection_t &connection, deadline_t deadline, const key_set_t &keys) const
    {
        if (keys.empty ())
            return {db.now (connection, deadline), {}};
        const std::vector<std::string_view> input (keys.begin (), keys.end ());
        const auto payload = byte_array (input);
        const std::array parameters{sql_parameter_t::binary (payload), sql_parameter_t (db.ns)};
        const auto sql = "SELECT c.now_ms,k.key,r.value,r.version,r.expires_ms FROM " + db.clock
                         + " c CROSS JOIN unnest($1::bytea[]) AS k(key) LEFT JOIN " + db.records
                         + " r ON r.namespace=c.namespace AND r.key=k.key WHERE c.namespace=$2";
        std::optional<std::int64_t> now;
        decision_rows_t rows;
        connection.each_row (deadline, sql, parameters, [&] (const auto &reply) {
            now = reply.integer (0, 0);
            if (!reply.null (0, 2)) {
                const auto version = reply.integer (0, 3);
                if (version < 1)
                    throw database_error_t ();
                rows.emplace (reply.bytes (0, 1),
                              row_t{copy_bytes (reply.bytes (0, 2)), version, reply.expiry (0, 4)});
            }
        });
        if (!now)
            throw database_error_t ();
        (void) store_time (*now);
        return {*now, std::move (rows)};
    }

    bool apply (connection_t &connection,
                deadline_t deadline,
                const store_write_request_t &request,
                const decision_t &decision,
                store_write_applied_t &result) const
    {
        std::vector<std::string_view> keys, values, deletes;
        std::vector<std::int64_t> expiries;
        std::vector<store_put_t> adds;
        adds.reserve (request.mutations.size ());
        for (const auto &mutation : request.mutations) {
            const auto *put = std::get_if<store_put_t> (&mutation);
            if (const auto *add = std::get_if<store_add_t> (&mutation)) {
                auto computed = runtime::prepare_location_add (*add, decision.counter (add->key));
                if (!computed)
                    return false;
                adds.push_back (std::move (*computed));
                put = &adds.back ();
            }
            if (put) {
                keys.push_back (put->key.value);
                values.push_back (byte_view (put->bytes));
                expiries.push_back (put->retention ? decision.now + put->retention->count () : -1);
            } else {
                deletes.push_back (std::get<store_delete_t> (mutation).key.value);
            }
        }
        if (!keys.empty ()) {
            const auto key_payload = byte_array (keys);
            const auto value_payload = byte_array (values);
            const auto expiry_payload = int_array (expiries);
            const auto applied = connection.query (
              deadline,
              "INSERT INTO " + db.records
                + "(namespace,key,value,version,expires_ms) "
                  "SELECT $1,key,value,nextval($2::regclass),NULLIF(expiry,-1) "
                  "FROM unnest($3::bytea[],$4::bytea[],$5::bigint[]) AS input(key,value,expiry) "
                  "ON CONFLICT(namespace,key) DO UPDATE SET "
                  "value=EXCLUDED.value,version=EXCLUDED.version,expires_ms=EXCLUDED.expires_ms "
                  "RETURNING key,version",
              {db.ns, db.sequence, sql_parameter_t::binary (key_payload),
               sql_parameter_t::binary (value_payload), sql_parameter_t::binary (expiry_payload)});
            if (static_cast<std::size_t> (applied.rows ()) != keys.size ())
                throw database_error_t ();
            result.put_versions.reserve (keys.size ());
            for (int i = 0; i < applied.rows (); ++i)
                result.put_versions.push_back (
                  {{std::string (applied.bytes (i, 0))}, {version_text (applied.integer (i, 1))}});
        }
        if (!deletes.empty ()) {
            const auto payload = byte_array (deletes);
            connection.query (deadline,
                              "DELETE FROM " + db.records
                                + " WHERE namespace=$1 AND key=ANY($2::bytea[])",
                              {db.ns, sql_parameter_t::binary (payload)});
        }
        return true;
    }

    store_write_result_t write (const store_write_request_t &request,
                                std::chrono::milliseconds longest_retention,
                                deadline_t deadline,
                                lock_number_override_t override) const
    {
        auto &connection = db.operation_connection (deadline);
        const auto keys = batch_keys (request);
        std::vector<std::int64_t> numbers;
        numbers.reserve (keys.size ());
        for (const auto key : keys)
            numbers.push_back (override ? override (key) : lock_number (db.ns, key));
        std::ranges::sort (numbers);
        numbers.erase (std::ranges::unique (numbers).begin (), numbers.end ());
        const auto locks = int_array (numbers);
        for (;;) {
            connection.query (deadline, "BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED");
            if (!numbers.empty ())
                connection.query (deadline, acquire_locks, {sql_parameter_t::binary (locks)});
            const auto decision = read_decision (connection, deadline, decision_keys (request));
            const auto clock = store_time (decision.now);
            (void) retention_expiry (decision.now, longest_retention);
            switch (evaluate (request, decision)) {
                case runtime::location_sum_result_t::exceeds:
                    connection.query (deadline, "ROLLBACK");
                    return store_write_conflict_t{clock};
                case runtime::location_sum_result_t::corrupt:
                    connection.query (deadline, "ROLLBACK");
                    return store_write_corrupt_t{clock};
                case runtime::location_sum_result_t::matches:
                    break;
            }
            store_write_applied_t applied{.store_now = clock};
            if (!apply (connection, deadline, request, decision, applied)) {
                connection.query (deadline, "ROLLBACK");
                return store_write_corrupt_t{clock};
            }
            const auto apply_time = db.now (connection, deadline, database_t::clock_read_t::share);
            if (std::ranges::any_of (request.conditions, [&] (const auto &condition) {
                    return expired_at_commit (condition, decision, apply_time);
                })) {
                connection.query (deadline, "ROLLBACK");
                continue;
            }
            connection.query (deadline, "COMMIT");
            return applied;
        }
    }

    struct snapshot_t
    {
        connection_t connection;
        std::string prefix;
        std::int64_t now;
        deadline_t expires;
    };

    store_scan_page_t read_page (snapshot_t &snapshot,
                                 const std::string &id,
                                 std::string position,
                                 std::uint32_t limit,
                                 deadline_t deadline) const
    {
        const auto upper = prefix_end (snapshot.prefix);
        const auto sql =
          "SELECT key,value,version,expires_ms FROM " + db.records
          + " WHERE namespace=$1 AND key>=$2 AND key>$3"
          + (upper.empty () ? " ORDER BY key LIMIT $4" : " AND key<$4 ORDER BY key LIMIT $5");
        store_scan_page_t page{.store_now = store_time (snapshot.now)};
        std::size_t bytes = 0;
        bool more = false;
        for (;;) {
            std::vector<sql_parameter_t> parameters{
              db.ns, sql_parameter_t::binary (snapshot.prefix), sql_parameter_t::binary (position)};
            if (!upper.empty ())
                parameters.push_back (sql_parameter_t::binary (upper));
            parameters.emplace_back (limit + 1);

            std::string next_position = position;
            std::size_t rows = 0;
            snapshot.connection.each_row (deadline, sql, parameters, [&] (const auto &row) {
                ++rows;
                if (more)
                    return;
                const auto key = row.bytes (0, 0);
                if (key.empty () || key.size () > key_bytes
                    || !zlink::framework::detail::is_valid_utf8 (key))
                    throw database_error_t ();
                const auto expiry = row.expiry (0, 3);
                const auto version = version_text (row.integer (0, 2));
                const auto value = row.bytes (0, 1);
                if (value.size () > value_bytes)
                    throw database_error_t ();
                if (expiry && *expiry <= snapshot.now) {
                    next_position = key;
                    return;
                }
                const auto size = encoded_scan_item_bytes (key.size (), value.size ());
                if (page.items.size () == limit || bytes + size > scan_page_bytes) {
                    more = true;
                    return;
                }
                page.items.push_back (
                  {{std::string (key)},
                   {copy_bytes (value), {version}, time_of (expiry), page.store_now}});
                bytes += size;
                next_position = key;
            });
            position = std::move (next_position);
            if (more || rows < static_cast<std::size_t> (limit) + 1)
                break;
        }
        if (more)
            page.next_cursor = store_scan_cursor_t{id + ':' + hex (position)};
        return page;
    }

    store_scan_result_t
    scan (const store_scan_request_t &request, deadline_t start, deadline_t deadline)
    {
        std::string position;
        auto found = snapshots.end ();
        if (request.cursor) {
            const auto &cursor = request.cursor->value;
            const auto separator = cursor.find (':');
            if (separator == std::string::npos)
                return store_scan_expired_t{};
            found = snapshots.find (cursor.substr (0, separator));
            const auto decoded = unhex (std::string_view (cursor).substr (separator + 1));
            if (found == snapshots.end () || found->second.prefix != request.prefix || !decoded
                || decoded->empty () || decoded->size () > key_bytes
                || !std::string_view (*decoded).starts_with (request.prefix))
                return store_scan_expired_t{};
            position = *decoded;
        } else {
            if (snapshots.size () == max_snapshots)
                throw database_error_t ();
            auto connection = db.connect (deadline);
            db.check_primary (connection, deadline);
            connection.query (deadline,
                              "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY");
            const auto now = db.now (connection, deadline);
            auto inserted =
              snapshots.emplace (snapshot_id (), snapshot_t{std::move (connection), request.prefix,
                                                            now, start + snapshot_lifetime});
            if (!inserted.second)
                throw database_error_t ();
            found = inserted.first;
        }

        const auto expires = found->second.expires;
        try {
            auto page = read_page (found->second, found->first, std::move (position), request.limit,
                                   std::min (deadline, expires));
            if (snapshot_now () >= expires)
                throw deadline_error_t ();
            if (!page.next_cursor)
                snapshots.erase (found);
            return page;
        }
        catch (const database_error_t &error) {
            snapshots.erase (found);
            if ((request.cursor && error.disconnected) || snapshot_now () >= expires)
                return store_scan_expired_t{};
            throw;
        }
        catch (const std::exception &) {
            snapshots.erase (found);
            throw;
        }
    }

    deadline_t close_expired_snapshots () override
    {
        const auto now = snapshot_now ();
        auto next = deadline_t::max ();
        for (auto it = snapshots.begin (); it != snapshots.end ();) {
            if (it->second.expires <= now)
                it = snapshots.erase (it);
            else {
                next = std::min (next, it->second.expires);
                ++it;
            }
        }
        return next;
    }

    void close_snapshots () override { snapshots.clear (); }

    const database_t db;
    std::map<std::string, snapshot_t> snapshots;
};

postgresql_location_store_t::postgresql_location_store_t (postgresql_location_options_t options) :
    _impl (std::make_shared<impl_t> (std::move (options)))
{
    _impl->start (_impl);
}

postgresql_location_store_t::~postgresql_location_store_t ()
{
    _impl->close ();
}

task_t<store_read_result_t> postgresql_location_store_t::read (store_key_t key)
{
    validate_key (key.value);
    const auto deadline = deadline_after (monotonic_t::now (), _impl->db.timeout);
    return _impl->submit<store_read_result_t> (
      deadline, [self = _impl.get (), deadline, key = std::move (key)] {
          return self->read (key, deadline);
      });
}

task_t<store_write_result_t> postgresql_location_store_t::write (store_write_request_t request)
{
    runtime::validate_location_write (request, validate_key, nullptr, max_time);
    std::chrono::milliseconds longest_retention{};
    for (const auto &mutation : request.mutations)
        if (const auto *put = std::get_if<store_put_t> (&mutation); put && put->retention)
            longest_retention = std::max (longest_retention, *put->retention);
    const auto deadline = deadline_after (monotonic_t::now (), _impl->db.timeout);
    return _impl->submit<store_write_result_t> (
      deadline, [self = _impl.get (), deadline, request = std::move (request), longest_retention,
                 override = lock_override] {
          return self->write (request, longest_retention, deadline, override);
      });
}

task_t<store_scan_result_t> postgresql_location_store_t::scan (store_scan_request_t request)
{
    validate_scan_request (request);
    const auto start = snapshot_now ();
    const auto deadline = deadline_after (monotonic_t::now (), _impl->db.timeout);
    return _impl->submit<store_scan_result_t> (
      deadline, [self = _impl.get (), start, deadline, request = std::move (request)] {
          return self->scan (request, start, deadline);
      });
}
} // namespace zlink::framework::postgresql
