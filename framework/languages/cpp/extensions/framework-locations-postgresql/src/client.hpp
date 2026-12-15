/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/locations/postgresql.hpp>
#include "limits.hpp"
#include <libpq-fe.h>

#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>

namespace zlink::framework::postgresql::detail
{
using monotonic_t = std::chrono::steady_clock;
using deadline_t = monotonic_t::time_point;
using store_time_t = std::chrono::system_clock::time_point;
inline constexpr std::string_view version_prefix = "p1:";
inline constexpr char failure_message[] = "PostgreSQL Store operation failed.";
inline constexpr char primary_predicate[] =
  "NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off'";

class database_error_t : public std::exception
{
  public:
    explicit database_error_t (bool disconnected = false) : disconnected (disconnected) {}
    const char *what () const noexcept override { return failure_message; }
    bool disconnected;
};

class deadline_error_t : public database_error_t
{
};

using cancel_connection_t = std::shared_ptr<PGcancelConn>;

class query_deadline_error_t : public deadline_error_t
{
  public:
    explicit query_deadline_error_t (PGconn *connection) :
        cancellation (PQcancelCreate (connection), PQcancelFinish)
    {
    }

    cancel_connection_t cancellation;
};

void cancel_query (const cancel_connection_t &cancellation) noexcept;

deadline_t deadline_after (deadline_t start, std::chrono::milliseconds duration);
std::chrono::milliseconds remaining (deadline_t deadline);
store_time_t store_time (std::int64_t value);
std::string version_text (std::int64_t value);
void validate_retention (std::chrono::milliseconds retention);
std::string hex (std::string_view input);
std::optional<std::string> unhex (std::string_view input);
std::int64_t lock_number (std::string_view ns, std::string_view key);

inline std::string_view byte_view (std::span<const std::byte> input)
{
    if (input.empty ())
        return {};
    return {reinterpret_cast<const char *> (input.data ()), input.size ()};
}

inline std::vector<std::byte> copy_bytes (std::string_view input)
{
    const auto bytes = std::as_bytes (std::span (input));
    return {bytes.begin (), bytes.end ()};
}

class sql_parameter_t
{
  public:
    static sql_parameter_t binary (std::string_view bytes) { return sql_parameter_t (bytes); }
    sql_parameter_t (const std::string &text) : _text (text) {}
    sql_parameter_t (std::int64_t value) : _text (std::to_string (value)) {}

    const char *data () const
    {
        return _binary ? (_binary->empty () ? "" : _binary->data ()) : _text.c_str ();
    }
    int length () const { return _binary ? static_cast<int> (_binary->size ()) : 0; }
    int format () const { return _binary.has_value (); }

  private:
    explicit sql_parameter_t (std::string_view bytes) : _binary (bytes) {}
    std::string _text;
    std::optional<std::string_view> _binary;
};

std::string byte_array (std::span<const std::string_view> values);
std::string int_array (std::span<const std::int64_t> values);

class query_result_t
{
  public:
    explicit query_result_t (PGresult *result) : _result (result, PQclear) {}
    int rows () const { return PQntuples (_result.get ()); }
    bool inserted () const { return std::string_view (PQcmdTuples (_result.get ())) == "1"; }
    bool null (int row, int col) const { return PQgetisnull (_result.get (), row, col); }
    std::string_view bytes (int row, int col) const;
    std::int64_t integer (int row, int col) const;
    std::optional<std::int64_t> expiry (int row, int col) const;

  private:
    std::unique_ptr<PGresult, decltype (&PQclear)> _result;
};

class connection_t
{
  public:
    connection_t (const std::string &conninfo, deadline_t deadline);

    query_result_t query (deadline_t deadline,
                          const std::string &sql,
                          std::span<const sql_parameter_t> parameters);
    query_result_t query (deadline_t deadline,
                          const std::string &sql,
                          std::initializer_list<sql_parameter_t> parameters = {})
    {
        return query (deadline, sql, std::span (parameters.begin (), parameters.size ()));
    }

  private:
    using row_reader_t = std::function<void (const query_result_t &)>;
    query_result_t execute (deadline_t deadline,
                            const std::string &sql,
                            std::span<const sql_parameter_t> parameters,
                            const row_reader_t &read_row);

  public:
    void each_row (deadline_t deadline,
                   const std::string &sql,
                   std::span<const sql_parameter_t> parameters,
                   const row_reader_t &read_row);

  private:
    std::unique_ptr<PGconn, decltype (&PQfinish)> _connection;
};

class database_t
{
  public:
    explicit database_t (postgresql_location_options_t options);
    connection_t connect (deadline_t deadline) const;
    connection_t &operation_connection (deadline_t deadline) const;
    void discard_operation_connection () const { _operation_connection.reset (); }
    void check_primary (connection_t &connection, deadline_t deadline) const;
    enum class clock_read_t
    {
        ordinary,
        share
    };
    std::int64_t now (connection_t &connection,
                      deadline_t deadline,
                      clock_read_t mode = clock_read_t::ordinary) const;

    const std::string ns;
    const std::chrono::milliseconds timeout;
    const std::string clock;
    const std::string records;
    const std::string blobs;
    const std::string sequence;

  private:
    const std::string _conninfo;
    // All operations of one provider instance run on its single worker thread.
    mutable std::unique_ptr<connection_t> _operation_connection;
};

class store_worker_t
{
  public:
    void start (std::shared_ptr<void> lifetime);
    void close ();

    template <typename T, typename Work> task_t<T> submit (deadline_t deadline, Work work)
    {
        auto completion = zlink::framework::detail::make_task_completion_source<T> ();
        auto task = completion->task ();
        if (!enqueue ([this, completion, deadline, work = std::move (work)] () mutable {
                cancel_connection_t cancellation;
                auto result = [&] () -> result_t<T> {
                    try {
                        (void) remaining (deadline);
                        if constexpr (std::is_void_v<T>) {
                            work ();
                            return result_t<void>::success ();
                        } else {
                            auto value = work ();
                            return result_t<T>::success (std::move (value));
                        }
                    }
                    catch (const query_deadline_error_t &error) {
                        discard_operation_connection ();
                        cancellation = error.cancellation;
                        return result_t<T>::failure (framework_error_kind_t::internal_failure,
                                                     failure_message);
                    }
                    catch (const database_error_t &) {
                        discard_operation_connection ();
                        return result_t<T>::failure (framework_error_kind_t::internal_failure,
                                                     failure_message);
                    }
                    catch (const std::exception &) {
                        discard_operation_connection ();
                        return zlink::framework::detail::current_exception_result<T> ();
                    }
                }();
                completion->complete (std::move (result));
                if (cancellation)
                    cancel_query (cancellation);
            })) {
            completion->complete (
              result_t<T>::failure (framework_error_kind_t::internal_failure, failure_message));
        }
        return task;
    }

  protected:
    virtual void discard_operation_connection () {}
    virtual deadline_t close_expired_snapshots () { return deadline_t::max (); }
    virtual void close_snapshots () {}
    ~store_worker_t () = default;

  private:
    bool enqueue (std::function<void ()> work);
    void drain ();
    std::mutex _mutex;
    std::condition_variable _ready;
    std::deque<std::function<void ()>> _pending;
    bool _closing = false;
    std::thread _worker;
};
} // namespace zlink::framework::postgresql::detail
