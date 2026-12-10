/* SPDX-License-Identifier: Elastic-2.0 */
#include "client.hpp"
#include "runtime/locations/location_store_limits.hpp"

namespace zlink::framework::postgresql
{
using namespace detail;
using runtime::location_store_limits::retention_expiry;
using runtime::location_store_limits::validate_relocation_reference;

struct postgresql_relocation_store_t::impl_t final : store_worker_t
{
    explicit impl_t (postgresql_location_options_t options) : db (std::move (options)) {}

    blob_put_result_t put (const blob_reference_t &reference,
                           std::span<const std::byte> payload,
                           std::chrono::milliseconds retention,
                           deadline_t deadline) const
    {
        auto connection = db.connect (deadline);
        const auto key = sql_parameter_t::binary (reference.value);
        const auto incoming = byte_view (payload);
        const auto bytes = sql_parameter_t::binary (incoming);
        for (;;) {
            connection.query (deadline, "BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED");
            const auto now = db.now (connection, deadline, database_t::clock_read_t::check_primary);
            const auto expiry = retention_expiry (now, retention);
            const auto insert = connection.query (deadline,
                                                  "INSERT INTO " + db.blobs
                                                    + "(namespace,reference,payload,expires_ms) "
                                                      "VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
                                                  {db.ns, key, bytes, expiry});
            if (insert.inserted ()) {
                connection.query (deadline, "COMMIT");
                return blob_stored_t{store_time (expiry), store_time (now)};
            }
            const auto existing =
              connection.query (deadline,
                                "SELECT payload,expires_ms FROM " + db.blobs
                                  + " WHERE namespace=$1 AND reference=$2 FOR UPDATE",
                                {db.ns, key});
            if (existing.rows () == 0) {
                connection.query (deadline, "ROLLBACK");
                continue;
            }
            const auto original = existing.integer (0, 1);
            (void) store_time (original);
            if (original > now && existing.bytes (0, 0) != incoming)
                return blob_conflict_t{store_time (now)};
            if (original <= now) {
                connection.query (
                  deadline,
                  "UPDATE " + db.blobs
                    + " SET payload=$1,expires_ms=$2 WHERE namespace=$3 AND reference=$4",
                  {bytes, expiry, db.ns, key});
            } else {
                connection.query (deadline,
                                  "UPDATE " + db.blobs
                                    + " SET expires_ms=$1 WHERE namespace=$2 AND reference=$3",
                                  {expiry, db.ns, key});
            }
            if (original > now
                && db.now (connection, deadline, database_t::clock_read_t::share) >= original) {
                connection.query (deadline, "ROLLBACK");
                continue;
            }
            connection.query (deadline, "COMMIT");
            if (original <= now)
                return blob_stored_t{store_time (expiry), store_time (now)};
            return blob_already_stored_t{store_time (expiry), store_time (now)};
        }
    }

    blob_read_result_t read (const blob_reference_t &reference, deadline_t deadline) const
    {
        auto connection = db.connect (deadline);
        connection.query (deadline, "BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED");
        const auto result = connection.query (
          deadline,
          "SELECT c.now_ms,b.payload,b.expires_ms FROM " + db.clock + " c LEFT JOIN " + db.blobs
            + " b ON b.namespace=c.namespace AND b.reference=$1 WHERE c.namespace=$2 AND "
            + primary_predicate,
          {sql_parameter_t::binary (reference.value), db.ns});
        if (result.rows () != 1)
            throw database_error_t ();
        const auto now = result.integer (0, 0);
        const auto expiry = result.expiry (0, 2);
        const auto observed = store_time (now);
        if (result.null (0, 1) || !expiry || *expiry <= now)
            return blob_missing_t{observed};
        const auto bytes = result.bytes (0, 1);
        if (bytes.size () > runtime::location_store_limits::relocation_blob_bytes)
            throw database_error_t ();
        return blob_found_t{copy_bytes (bytes), store_time (*expiry), observed};
    }

    blob_renew_result_t renew (const blob_reference_t &reference,
                               std::chrono::milliseconds retention,
                               deadline_t deadline) const
    {
        auto connection = db.connect (deadline);
        const auto key = sql_parameter_t::binary (reference.value);
        for (;;) {
            connection.query (deadline, "BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED");
            const auto now = db.now (connection, deadline, database_t::clock_read_t::check_primary);
            const auto renewed = retention_expiry (now, retention);
            const auto original =
              connection.query (deadline,
                                "SELECT expires_ms FROM " + db.blobs
                                  + " WHERE namespace=$1 AND reference=$2 FOR UPDATE",
                                {db.ns, key});
            const auto expiry = original.rows () == 1 ? original.expiry (0, 0) : std::nullopt;
            if (!expiry || *expiry <= now)
                return blob_missing_t{store_time (now)};
            connection.query (
              deadline,
              "UPDATE " + db.blobs
                + " SET expires_ms=$1 WHERE namespace=$2 AND reference=$3 AND expires_ms>$4",
              {renewed, db.ns, key, now});
            if (db.now (connection, deadline, database_t::clock_read_t::share) >= *expiry) {
                connection.query (deadline, "ROLLBACK");
                continue;
            }
            connection.query (deadline, "COMMIT");
            return blob_renewed_t{store_time (renewed), store_time (now)};
        }
    }

    void erase (const blob_reference_t &reference, deadline_t deadline) const
    {
        auto connection = db.connect (deadline);
        connection.query (deadline, "BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED");
        (void) db.now (connection, deadline, database_t::clock_read_t::check_primary);
        connection.query (deadline,
                          "DELETE FROM " + db.blobs + " WHERE namespace=$1 AND reference=$2",
                          {db.ns, sql_parameter_t::binary (reference.value)});
        connection.query (deadline, "COMMIT");
    }

    const database_t db;
};

postgresql_relocation_store_t::postgresql_relocation_store_t (
  postgresql_location_options_t options) :
    _impl (std::make_shared<impl_t> (std::move (options)))
{
    _impl->start (_impl);
}

postgresql_relocation_store_t::~postgresql_relocation_store_t ()
{
    _impl->close ();
}

task_t<blob_put_result_t> postgresql_relocation_store_t::put (blob_reference_t reference,
                                                              std::span<const std::byte> payload,
                                                              std::chrono::milliseconds retention)
{
    validate_relocation_reference (reference.value);
    validate_retention (retention);
    if (payload.size () > runtime::location_store_limits::relocation_blob_bytes)
        throw std::invalid_argument ("PostgreSQL Store blob exceeds its bound.");
    const auto deadline = deadline_after (monotonic_t::now (), _impl->db.timeout);
    return _impl->submit<blob_put_result_t> (
      deadline, [self = _impl.get (), deadline, reference = std::move (reference), retention,
                 bytes = std::vector<std::byte> (payload.begin (), payload.end ())] {
          return self->put (reference, bytes, retention, deadline);
      });
}

task_t<blob_read_result_t> postgresql_relocation_store_t::read (blob_reference_t reference)
{
    validate_relocation_reference (reference.value);
    const auto deadline = deadline_after (monotonic_t::now (), _impl->db.timeout);
    return _impl->submit<blob_read_result_t> (
      deadline, [self = _impl.get (), deadline, reference = std::move (reference)] {
          return self->read (reference, deadline);
      });
}

task_t<blob_renew_result_t>
postgresql_relocation_store_t::renew (blob_reference_t reference,
                                      std::chrono::milliseconds retention)
{
    validate_relocation_reference (reference.value);
    validate_retention (retention);
    const auto deadline = deadline_after (monotonic_t::now (), _impl->db.timeout);
    return _impl->submit<blob_renew_result_t> (
      deadline, [self = _impl.get (), deadline, reference = std::move (reference), retention] {
          return self->renew (reference, retention, deadline);
      });
}

task_t<void> postgresql_relocation_store_t::erase (blob_reference_t reference)
{
    validate_relocation_reference (reference.value);
    const auto deadline = deadline_after (monotonic_t::now (), _impl->db.timeout);
    return _impl->submit<void> (deadline,
                                [self = _impl.get (), deadline, reference = std::move (reference)] {
                                    self->erase (reference, deadline);
                                });
}
} // namespace zlink::framework::postgresql
