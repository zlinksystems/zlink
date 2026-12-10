/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/locations/redis.hpp>
#include <zlink/framework/detail/utf8.hpp>
#include "runtime/locations/location_store_write.hpp"

#include <array>
#include <atomic>
#include <functional>
#include <random>

#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
#include <boost/beast/core/detail/sha1.hpp>
#include <sw/redis++/redis++.h>
#include <sw/redis++/async_redis.h>
#endif

namespace zlink::framework::redis
{
using namespace runtime::location_store_limits;

namespace detail
{
namespace
{

std::uint64_t next_scan_epoch ()
{
    static std::atomic<std::uint64_t> next = [] {
        std::random_device source;
        const auto high = static_cast<std::uint64_t> (source ()) << 32;
        return high ^ static_cast<std::uint64_t> (source ());
    }();
    return next.fetch_add (1, std::memory_order_relaxed);
}

} // namespace
} // namespace detail

#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
namespace detail
{
namespace
{

template <typename TClient = sw::redis::Redis>
inline std::unique_ptr<TClient> make_redis (const std::string &connection_string,
                                            std::chrono::milliseconds operation_timeout)
{
    const sw::redis::Uri uri (normalize_connection_string (connection_string));
    auto options = uri.connection_options ();
    options.connect_timeout = operation_timeout;
    options.socket_timeout = operation_timeout;
    return std::make_unique<TClient> (options, uri.connection_pool_options ());
}

struct redis_script_t
{
    explicit redis_script_t (std::string_view source) :
        body (source), sha1 (2 * boost::beast::detail::sha1_context::digest_size, '\0')
    {
        boost::beast::detail::sha1_context hash;
        std::array<unsigned char, boost::beast::detail::sha1_context::digest_size> digest;
        boost::beast::detail::init (hash);
        boost::beast::detail::update (hash, body.data (), body.size ());
        boost::beast::detail::finish (hash, digest.data ());
        constexpr auto hex = "0123456789abcdef";
        for (std::size_t i = 0; i < digest.size (); ++i) {
            sha1[2 * i] = hex[digest[i] >> 4];
            sha1[2 * i + 1] = hex[digest[i] & 0xf];
        }
    }

    std::string_view body;
    std::string sha1;
};

using script_reply_t = std::vector<std::string>;

template <typename TRead, typename TSuccess, typename TFallback>
auto evalsha_reply (TRead read, TSuccess success, TFallback fallback)
{
    script_reply_t reply;
    try {
        reply = read ();
    }
    catch (const sw::redis::ReplyError &error) {
        const std::string_view message (error.what ());
        if (message != "NOSCRIPT" && !message.starts_with ("NOSCRIPT "))
            throw;
        return fallback ();
    }
    return success (std::move (reply));
}

script_reply_t eval_script (sw::redis::Redis &redis,
                            const redis_script_t &script,
                            const std::vector<std::string> &keys,
                            const std::vector<std::string> &args)
{
    return evalsha_reply (
      [&] {
          return redis.evalsha<script_reply_t> (script.sha1, keys.begin (), keys.end (),
                                                args.begin (), args.end ());
      },
      std::identity{},
      [&] {
          return redis.eval<script_reply_t> (std::string (script.body), keys.begin (), keys.end (),
                                             args.begin (), args.end ());
      });
}

class retention_bound_error_t final : public std::invalid_argument
{
  public:
    retention_bound_error_t () : std::invalid_argument ("Store retention exceeds the expiry bound.")
    {
    }
};

template <typename T> result_t<T> redis_failure (const std::exception &error)
{
    if (dynamic_cast<const retention_bound_error_t *> (&error))
        return zlink::framework::detail::current_exception_result<T> ();
    const auto *framework_error = dynamic_cast<const framework_exception_t *> (&error);
    return result_t<T>::failure (framework_error ? framework_error->kind ()
                                                 : framework_error_kind_t::internal_failure,
                                 error.what ());
}

class redis_location_worker_t
{
  public:
    void start (std::shared_ptr<void> lifetime)
    {
        // Keep the backend alive until queued work and Redis callbacks have finished.
        _thread = std::thread ([this, lifetime = std::move (lifetime)] { run (); });
    }

    void close ()
    {
        {
            std::lock_guard lock (_gate);
            _stopping = true;
        }
        _ready.notify_all ();
        // Redis callbacks and task continuations may destroy the Store.
        if (_thread.get_id () == std::this_thread::get_id () || _callback_worker == this
            || zlink::framework::detail::current_completion_owner () != nullptr)
            _thread.detach ();
        else
            _thread.join ();
    }

    class rpc_t
    {
      public:
        explicit rpc_t (redis_location_worker_t &worker) : _worker (&worker)
        {
            std::lock_guard lock (worker._gate);
            ++worker._active_rpcs;
        }
        rpc_t (const rpc_t &) = delete;
        rpc_t &operator= (const rpc_t &) = delete;
        ~rpc_t () { finish (); }

        template <typename T>
        void complete (task_completion_source_t<T> &source, result_t<T> result)
        {
            const auto *previous = std::exchange (_callback_worker, _worker);
            source.complete (std::move (result));
            _callback_worker = previous;
            // The client may retain an invoked callback after the RPC completes.
            finish ();
        }

      private:
        void finish ()
        {
            if (auto *worker = std::exchange (_worker, nullptr)) {
                std::lock_guard lock (worker->_gate);
                if (--worker->_active_rpcs == 0)
                    worker->_ready.notify_one ();
            }
        }

        redis_location_worker_t *_worker;
    };

    template <typename T, typename TFunc> task_t<T> submit (TFunc &&func)
    {
        auto completion = std::make_shared<zlink::framework::task_completion_source_t<T>> ();
        auto task = completion->task ();
        {
            std::lock_guard lock (_gate);
            _queue.emplace_back ([completion, func = std::forward<TFunc> (func)] () mutable {
                try {
                    if constexpr (std::is_void_v<T>) {
                        func ();
                        completion->complete (result_t<void>::success ());
                    } else {
                        completion->complete (result_t<T>::success (func ()));
                    }
                }
                catch (const std::exception &error) {
                    completion->complete (redis_failure<T> (error));
                }
                catch (...) {
                    completion->complete (result_t<T>::failure (
                      framework_error_kind_t::internal_failure, "redis worker failure"));
                }
            });
        }
        _ready.notify_one ();
        return task;
    }

  private:
    void run ()
    {
        for (;;) {
            std::function<void ()> work;
            {
                std::unique_lock lock (_gate);
                _ready.wait (lock,
                             [&] { return !_queue.empty () || (_stopping && _active_rpcs == 0); });
                if (_queue.empty ())
                    return;
                work = std::move (_queue.front ());
                _queue.pop_front ();
            }
            work ();
        }
    }

    inline static thread_local const redis_location_worker_t *_callback_worker = nullptr;
    std::mutex _gate;
    std::condition_variable _ready;
    std::deque<std::function<void ()>> _queue;
    bool _stopping = false;
    std::size_t _active_rpcs = 0;
    std::thread _thread;
};

class redis_location_client_t
{
  public:
    redis_location_client_t (redis_location_worker_t &worker,
                             const std::string &connection_string,
                             std::chrono::milliseconds operation_timeout) :
        _worker (worker),
        _redis (make_redis<sw::redis::AsyncRedis> (connection_string, operation_timeout))
    {
    }

    template <typename T, typename TDecode>
    task_t<T> eval_script (const redis_script_t &script,
                           std::vector<std::string> keys,
                           std::vector<std::string> args,
                           TDecode decode)
    {
        struct request_t
        {
            request_t (redis_location_worker_t &worker,
                       std::vector<std::string> keys,
                       std::vector<std::string> args,
                       TDecode decode) :
                rpc (worker),
                keys (std::move (keys)),
                args (std::move (args)),
                decode (std::move (decode))
            {
            }

            void succeed (script_reply_t reply)
            {
                rpc.complete (completion, result_t<T>::success (decode (std::move (reply))));
            }

            void fail (const std::exception &error)
            {
                rpc.complete (completion, redis_failure<T> (error));
            }

            redis_location_worker_t::rpc_t rpc;
            std::vector<std::string> keys;
            std::vector<std::string> args;
            TDecode decode;
            task_completion_source_t<T> completion;
        };
        auto request = std::make_shared<request_t> (_worker, std::move (keys), std::move (args),
                                                    std::move (decode));
        auto task = request->completion.task ();
        try {
            _redis->evalsha<script_reply_t> (
              script.sha1, request->keys.begin (), request->keys.end (), request->args.begin (),
              request->args.end (),
              [this, body = script.body, request] (sw::redis::Future<script_reply_t> result) {
                  try {
                      evalsha_reply (
                        [&] { return result.get (); },
                        [&] (script_reply_t reply) { request->succeed (std::move (reply)); },
                        [&] {
                            _redis->eval<script_reply_t> (
                              std::string (body), request->keys.begin (), request->keys.end (),
                              request->args.begin (), request->args.end (),
                              [request] (sw::redis::Future<script_reply_t> fallback) {
                                  try {
                                      request->succeed (fallback.get ());
                                  }
                                  catch (const std::exception &error) {
                                      request->fail (error);
                                  }
                              });
                        });
                  }
                  catch (const std::exception &error) {
                      request->fail (error);
                  }
              });
        }
        catch (const std::exception &error) {
            request->fail (error);
        }
        return task;
    }

  private:
    redis_location_worker_t &_worker;
    std::unique_ptr<sw::redis::AsyncRedis> _redis;
};

} // namespace
} // namespace detail
#endif

namespace
{

#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
const std::string &retention_script ()
{
    static const auto source = "local maxStoreTime = " + std::to_string (max_time) + R"(
local function retentionExpiry(nowMs, retentionMs)
  if retentionMs > maxStoreTime - nowMs then return nil end
  return nowMs + retentionMs
end
)";
    return source;
}

void check_retention_reply (const detail::script_reply_t &reply)
{
    if (!reply.empty () && reply.front () == "invalid-retention")
        throw detail::retention_bound_error_t ();
}
#endif

class location_store_backend_t final
{
  public:
    using options_type = redis_location_options_t;
    using options_builder_type = redis_location_options_builder_t;

    explicit location_store_backend_t (redis_location_options_t options) :
        _options (std::move (options))
    {
        if (_options.connection_string.empty () || _options.key_prefix.empty ())
            throw std::invalid_argument ("Redis location connection and key prefix are required");
        if (_options.key_prefix.find ('{') != std::string::npos
            || _options.key_prefix.find ('}') != std::string::npos)
            throw std::invalid_argument ("Redis location key prefix must not contain '{' or '}'");
        if (_options.operation_timeout <= std::chrono::milliseconds::zero ())
            throw std::invalid_argument ("Redis location operation timeout must be positive");
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
        _redis.emplace (_worker, _options.connection_string, _options.operation_timeout);
#endif
    }

#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
    detail::redis_location_worker_t &worker () { return _worker; }
#endif

    task_t<store_read_result_t> read (store_key_t key)
    {
        validate_key (key.value);
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
        static const detail::redis_script_t script (read_script);
        return _redis->eval_script<store_read_result_t> (
          script, {record_key (key.value)}, {}, [] (const std::vector<std::string> &result) {
              if (result.size () < 2)
                  throw sw::redis::Error ("invalid opaque location read result");
              const auto now = from_unix_ms (std::stoll (result[1]));
              if (result[0] == "missing")
                  return store_read_result_t{store_missing_t{now}};
              if (result[0] != "found" || result.size () != 5)
                  throw sw::redis::Error ("unknown opaque location read result");
              const auto expires_at_ms = std::stoll (result[4]);
              return store_read_result_t{store_found_t{store_value_t{
                string_to_bytes (result[2]), store_version_t{result[3]},
                expires_at_ms > 0 ? std::optional{from_unix_ms (expires_at_ms)} : std::nullopt,
                now}}};
          });
#else
        (void) key;
        return unavailable<store_read_result_t> ();
#endif
    }

    task_t<store_write_result_t> write (store_write_request_t request)
    {
        const auto longest_retention = runtime::validate_location_write (request);
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)

        std::vector<std::string> logical_keys;
        std::map<std::string, std::size_t> key_indexes;
        const auto add_key = [&] (const std::string &key) {
            if (key_indexes.contains (key))
                return;
            key_indexes.emplace (key, logical_keys.size () + 1);
            logical_keys.push_back (key);
        };
        for (const auto &condition : request.conditions)
            runtime::for_each_condition_key (condition,
                                             [&] (const auto &key) { add_key (key.value); });
        for (const auto &mutation : request.mutations)
            std::visit ([&] (const auto &value) { add_key (value.key.value); }, mutation);

        std::vector<std::string> keys;
        keys.reserve (logical_keys.size () + 3);
        for (const auto &key : logical_keys)
            keys.push_back (record_key (key));
        keys.push_back (index_key ());
        keys.push_back (map_key ());
        keys.push_back (sequence_key ());

        std::vector<std::string> args;
        args.push_back (std::to_string (longest_retention.count ()));
        args.push_back (std::to_string (request.conditions.size ()));
        for (const auto &condition : request.conditions) {
            if (const auto *sum = std::get_if<store_sum_at_most_condition_t> (&condition)) {
                args.push_back ("sum");
                args.push_back (std::to_string (sum->delta));
                args.push_back (std::to_string (sum->limit));
                args.push_back (std::to_string (sum->keys.size ()));
                for (const auto &key : sum->keys)
                    args.push_back (std::to_string (key_indexes.at (key.value)));
                continue;
            }
            if (const auto *version = std::get_if<store_version_condition_t> (&condition)) {
                args.push_back ("version");
                args.push_back (std::to_string (key_indexes.at (version->key.value)));
                args.push_back (version->expected.value);
            } else if (const auto *value = std::get_if<store_value_condition_t> (&condition)) {
                args.push_back ("value");
                args.push_back (std::to_string (key_indexes.at (value->key.value)));
                args.push_back (bytes_to_string (value->expected));
            } else {
                const auto &key = std::get<store_missing_condition_t> (condition).key;
                args.push_back ("missing");
                args.push_back (std::to_string (key_indexes.at (key.value)));
                args.push_back ({});
            }
        }
        const auto add_count_index = args.size ();
        args.emplace_back ();
        std::size_t add_count = 0;
        for (const auto &mutation : request.mutations) {
            if (const auto *add = std::get_if<store_add_t> (&mutation)) {
                args.push_back (std::to_string (key_indexes.at (add->key.value)));
                args.push_back (std::to_string (add->delta));
                ++add_count;
            }
        }
        args[add_count_index] = std::to_string (add_count);
        args.push_back (std::to_string (request.mutations.size ()));
        for (const auto &mutation : request.mutations) {
            std::visit (
              [&] (const auto &value) {
                  args.push_back (std::to_string (key_indexes.at (value.key.value)));
                  using value_t = std::decay_t<decltype (value)>;
                  args.push_back (value.key.value);
                  if constexpr (std::is_same_v<value_t, store_put_t>) {
                      args.push_back ("put");
                      args.push_back (bytes_to_string (value.bytes));
                      args.push_back (value.retention ? std::to_string (value.retention->count ())
                                                      : std::string{"-1"});
                  } else {
                      args.push_back (std::is_same_v<value_t, store_add_t> ? "put" : "delete");
                      args.push_back ({});
                      args.push_back ({"-1"});
                  }
              },
              mutation);
        }

        static const auto source = retention_script () + std::string (write_script);
        static const detail::redis_script_t script (source);
        return _redis->eval_script<store_write_result_t> (
          script, std::move (keys), std::move (args),
          [logical_keys = std::move (logical_keys)] (const std::vector<std::string> &result) {
              check_retention_reply (result);
              if (result.size () < 2)
                  throw sw::redis::Error ("invalid opaque location write result");
              const auto now = from_unix_ms (std::stoll (result[1]));
              if (result[0] == "conflict")
                  return store_write_result_t{store_write_conflict_t{now}};
              if (result[0] == "corrupt")
                  return store_write_result_t{store_write_corrupt_t{now}};
              if (result[0] != "applied" || (result.size () - 2) % 2 != 0)
                  throw sw::redis::Error ("unknown opaque location write result");
              store_write_applied_t applied;
              applied.store_now = now;
              for (std::size_t index = 2; index < result.size (); index += 2) {
                  const auto logical_index = static_cast<std::size_t> (std::stoull (result[index]));
                  if (logical_index == 0 || logical_index > logical_keys.size ())
                      throw sw::redis::Error ("invalid opaque location key index");
                  applied.put_versions.push_back (
                    {{logical_keys[logical_index - 1]}, store_version_t{result[index + 1]}});
              }
              return store_write_result_t{std::move (applied)};
          });
#else
        (void) longest_retention;
        return unavailable<store_write_result_t> ();
#endif
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request)
    {
        validate_scan_request (request);
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
        return _worker.submit<store_scan_result_t> ([this, request = std::move (request)] {
            const auto steady_now = std::chrono::steady_clock::now ();
            for (auto item = _scan_snapshots.begin (); item != _scan_snapshots.end ();) {
                if (item->second.expires_at <= steady_now)
                    item = _scan_snapshots.erase (item);
                else
                    ++item;
            }
            std::uint64_t snapshot_id = 0;
            std::size_t offset = 0;
            if (request.cursor) {
                const auto first_separator = request.cursor->value.find (':');
                const auto second_separator =
                  first_separator == std::string::npos
                    ? std::string::npos
                    : request.cursor->value.find (':', first_separator + 1);
                if (first_separator == std::string::npos || second_separator == std::string::npos)
                    return store_scan_result_t{store_scan_expired_t{}};
                try {
                    const auto epoch =
                      std::stoull (request.cursor->value.substr (0, first_separator));
                    if (epoch != _scan_epoch)
                        return store_scan_result_t{store_scan_expired_t{}};
                    snapshot_id = std::stoull (request.cursor->value.substr (
                      first_separator + 1, second_separator - first_separator - 1));
                    offset = static_cast<std::size_t> (
                      std::stoull (request.cursor->value.substr (second_separator + 1)));
                }
                catch (...) {
                    return store_scan_result_t{store_scan_expired_t{}};
                }
            } else {
                if (_scan_snapshots.size () >= max_scan_snapshots)
                    _scan_snapshots.erase (_scan_snapshots.begin ());
                snapshot_id = ++_next_snapshot;
                auto &snapshot = _scan_snapshots[snapshot_id];
                snapshot.expires_at = steady_now + scan_snapshot_retention;
                // Hashed record keys have a separate logical-key index.
                // The lexicographic query fixes one snapshot in Redis.
                // This worker alone owns the snapshot map.
                static const detail::redis_script_t script (scan_script);
                const auto scan = _redis->eval_script<detail::script_reply_t> (
                  script, {index_key (), map_key ()}, {request.prefix}, std::identity{});
                const auto &scanned = scan.result ().value ();
                if (scanned.empty () || (scanned.size () - 1) % 2 != 0)
                    throw sw::redis::Error ("invalid opaque location scan result");
                snapshot.store_now = from_unix_ms (std::stoll (scanned[0]));
                for (std::size_t index = 1; index + 1 < scanned.size (); index += 2) {
                    const auto &original_key = scanned[index];
                    const auto decoded = detail::decode_opaque_value (scanned[index + 1]);
                    if (decoded.original_key != original_key)
                        continue;
                    if (decoded.tombstone
                        || (decoded.expires_at_ms > 0
                            && decoded.expires_at_ms
                                 <= static_cast<std::uint64_t> (unix_ms (snapshot.store_now))))
                        continue;
                    snapshot.items.push_back (
                      {{decoded.original_key},
                       {string_to_bytes (decoded.raw_bytes), store_version_t{decoded.version},
                        decoded.expires_at_ms > 0
                          ? std::optional{from_unix_ms (
                              static_cast<std::int64_t> (decoded.expires_at_ms))}
                          : std::nullopt}});
                }
            }

            const auto snapshot = _scan_snapshots.find (snapshot_id);
            if (snapshot == _scan_snapshots.end () || offset > snapshot->second.items.size ())
                return store_scan_result_t{store_scan_expired_t{}};
            store_scan_page_t page;
            page.store_now = snapshot->second.store_now;
            auto end = offset;
            std::size_t encoded_size = 0;
            while (end < snapshot->second.items.size () && end - offset < request.limit) {
                const auto &item = snapshot->second.items[end];
                const auto item_size =
                  encoded_scan_item_bytes (item.key.value.size (), item.value.bytes.size ());
                if (encoded_size + item_size > scan_page_bytes)
                    break;
                encoded_size += item_size;
                ++end;
            }
            page.items.insert (page.items.end (),
                               snapshot->second.items.begin ()
                                 + static_cast<std::ptrdiff_t> (offset),
                               snapshot->second.items.begin () + static_cast<std::ptrdiff_t> (end));
            for (auto &item : page.items)
                item.value.store_now = snapshot->second.store_now;
            if (end < snapshot->second.items.size ())
                page.next_cursor =
                  store_scan_cursor_t{std::to_string (_scan_epoch) + ":"
                                      + std::to_string (snapshot_id) + ":" + std::to_string (end)};
            else
                _scan_snapshots.erase (snapshot);
            return store_scan_result_t{std::move (page)};
        });
#else
        (void) request;
        return unavailable<store_scan_result_t> ();
#endif
    }

  private:
    // KEYS = { index_key, map_key } ; ARGV = { prefix }
    // Returns a flat { original_key, newest_member }* array. Filtering by
    // prefix and resolving each logical key to its opaque record happens on
    // the server so a snapshot costs one round trip instead of 2N. Tombstone
    // and expiry filtering stay in the caller, which already owns the opaque
    // value format.
    static constexpr std::string_view scan_script = R"(
-- Valid UTF-8 suffixes sort below 0xff, including an empty suffix.
local utf8PrefixUpperBoundByte = 255
local time = redis.call('TIME')
local nowMs = tonumber(time[1]) * 1000
  + math.floor(tonumber(time[2]) / 1000)
local originals = redis.call('ZRANGEBYLEX', KEYS[1],
  '[' .. ARGV[1], '[' .. ARGV[1] .. string.char(utf8PrefixUpperBoundByte))
local out = {tostring(nowMs)}
for index = 1, #originals do
  local originalKey = originals[index]
  local mapped = redis.call('HGET', KEYS[2], originalKey)
  if mapped then
    local members = redis.call('ZREVRANGE', mapped, 0, 0)
    if #members > 0 then
      out[#out + 1] = originalKey
      out[#out + 1] = members[1]
    end
  end
end
return out
)";

    // KEYS = { record_key } ; ARGV = {} (none needed: the record key alone
    // identifies the ZSET append-log).
    static constexpr std::string_view read_script = R"(
if redis.replicate_commands then redis.replicate_commands() end
local time = redis.call('TIME')
local nowMs = tonumber(time[1]) * 1000
  + math.floor(tonumber(time[2]) / 1000)
local members = redis.call('ZREVRANGE', KEYS[1], 0, 0)
if #members == 0 then return {'missing', tostring(nowMs)} end
if string.byte(members[1], 1) ~= 1 then
  error('unrecognized opaque record format tag')
end
local record = cmsgpack.unpack(string.sub(members[1], 2))
local expiresAt = tonumber(record[4])
if record[5] == true or (expiresAt > 0 and expiresAt <= nowMs) then
  return {'missing', tostring(nowMs)}
end
return {'found', tostring(nowMs), record[2], record[3], tostring(expiresAt)}
)";

    // KEYS = { record_key_1..N, index_key, map_key, sequence_key }
    // ARGV = longestRetentionMs, conditionCount,
    //        {kind, keyIndex, expected | sum, delta, limit, keyCount, keyIndexes}*,
    //        addCount, {keyIndex, delta}*, mutationCount,
    //        {keyIndex, originalKey, kind, bytes, retentionMs}*.
    static constexpr std::string_view write_script = R"(
if redis.replicate_commands then redis.replicate_commands() end
local time = redis.call('TIME')
local nowMs = tonumber(time[1]) * 1000
  + math.floor(tonumber(time[2]) / 1000)

local function currentRecord(keyIndex)
  local members = redis.call('ZREVRANGE', KEYS[keyIndex], 0, 0)
  if #members == 0 then return nil end
  if string.byte(members[1], 1) ~= 1 then
    error('unrecognized opaque record format tag')
  end
  local record = cmsgpack.unpack(string.sub(members[1], 2))
  local expiresAt = tonumber(record[4])
  if record[5] == true or (expiresAt > 0 and expiresAt <= nowMs) then
    return nil
  end
  return record
end

-- Redis Lua numbers cannot represent all int64 values. Operate on decimal digits
-- and keep the exact sum even when it exceeds the size of a single counter.
local counterMax = '9223372036854775807'
local function less(a, b)
  return #a < #b or (#a == #b and a < b)
end

local function counter(keyIndex)
  local record = currentRecord(keyIndex)
  if not record then return '0' end
  local value = record[2]
  if type(value) ~= 'string' or #value == 0 or less(counterMax, value) or value:find('[^0-9]')
    or (#value > 1 and value:sub(1, 1) == '0') then
    return nil
  end
  return value
end

local function combine(a, b, sign)
  local digits = {}
  local carry = 0
  local j = #b
  for i = #a, 1, -1 do
    local digit = a:byte(i) - 48 + carry
    if j > 0 then digit = digit + sign * (b:byte(j) - 48) end
    digits[#digits + 1] = string.char(48 + digit % 10)
    carry = math.floor(digit / 10)
    j = j - 1
  end
  if carry > 0 then digits[#digits + 1] = '1' end
  local text = table.concat(digits):reverse():gsub('^0+', '')
  return text == '' and '0' or text
end

local function addSigned(a, b)
  local aNegative = a:sub(1, 1) == '-'
  local bNegative = b:sub(1, 1) == '-'
  if aNegative then a = a:sub(2) end
  if bNegative then b = b:sub(2) end
  if less(a, b) then
    a, b = b, a
    aNegative, bNegative = bNegative, aNegative
  end
  local result = combine(a, b, aNegative == bNegative and 1 or -1)
  return aNegative and result ~= '0' and '-' .. result or result
end

local longestRetentionMs = tonumber(ARGV[1])
if longestRetentionMs > 0 and not retentionExpiry(nowMs, longestRetentionMs) then
  return {'invalid-retention'}
end

local offset = 2
local conditionCount = tonumber(ARGV[offset])
offset = offset + 1
for i = 1, conditionCount do
  local kind = ARGV[offset]
  if kind == 'sum' then
    local delta = ARGV[offset + 1]
    local limit = ARGV[offset + 2]
    local count = tonumber(ARGV[offset + 3])
    offset = offset + 4
    local total = delta
    for j = 1, count do
      local value = counter(tonumber(ARGV[offset]))
      if not value then return {'corrupt', tostring(nowMs)} end
      total = addSigned(total, value)
      offset = offset + 1
    end
    local negatedLimit = limit:sub(1, 1) == '-' and limit:sub(2) or '-' .. limit
    local difference = addSigned(total, negatedLimit)
    if difference ~= '0' and difference:sub(1, 1) ~= '-' then
      return {'conflict', tostring(nowMs)}
    end
  else
    local keyIndex = tonumber(ARGV[offset + 1])
    local expected = ARGV[offset + 2]
    offset = offset + 3
    local current = currentRecord(keyIndex)
    if kind == 'missing' then
      if current ~= nil then return {'conflict', tostring(nowMs)} end
    elseif current == nil
      or (kind == 'version' and current[3] ~= expected)
      or (kind == 'value' and current[2] ~= expected) then
      return {'conflict', tostring(nowMs)}
    end
  end
end

local addCount = tonumber(ARGV[offset])
offset = offset + 1
local added = {}
for i = 1, addCount do
  local keyIndex = tonumber(ARGV[offset])
  local value = counter(keyIndex)
  if not value then return {'corrupt', tostring(nowMs)} end
  local updated = addSigned(value, ARGV[offset + 1])
  if updated:sub(1, 1) == '-' or less(counterMax, updated) then
    return {'corrupt', tostring(nowMs)}
  end
  added[keyIndex] = updated
  offset = offset + 2
end

local mutationCount = tonumber(ARGV[offset])
offset = offset + 1
local indexKey = KEYS[#KEYS - 2]
local mapKey = KEYS[#KEYS - 1]
local sequenceKey = KEYS[#KEYS]
local result = {'applied', tostring(nowMs)}
for i = 1, mutationCount do
  local keyIndex = tonumber(ARGV[offset])
  local originalKey = ARGV[offset + 1]
  local kind = ARGV[offset + 2]
  local bytes = added[keyIndex] or ARGV[offset + 3]
  local retentionMs = tonumber(ARGV[offset + 4])
  offset = offset + 5
  local recordKey = KEYS[keyIndex]
  local tombstone = kind ~= 'put'
  local version = tostring(redis.call('INCR', sequenceKey))
  local expiresAt = 0
  if retentionMs >= 0 then expiresAt = nowMs + retentionMs end
  local member = '\1' .. cmsgpack.pack({
    originalKey, tombstone and '' or bytes, version, expiresAt, tombstone
  })
  redis.call('ZADD', recordKey, tonumber(version), member)
  redis.call('ZREMRANGEBYRANK', recordKey, 0, -2)
  redis.call('ZADD', indexKey, 0, originalKey)
  redis.call('HSET', mapKey, originalKey, recordKey)
  table.insert(result, tostring(keyIndex))
  table.insert(result, version)
end
return result
)";

    template <typename T> static task_t<T> unavailable ()
    {
        return task_t<T> (
          result_t<T>::failure (framework_error_kind_t::internal_failure,
                                "redis-plus-plus client is not available in this build"));
    }

    static std::string bytes_to_string (const std::vector<std::byte> &bytes)
    {
        return {reinterpret_cast<const char *> (bytes.data ()), bytes.size ()};
    }

    static std::vector<std::byte> string_to_bytes (const std::string &value)
    {
        const auto *first = reinterpret_cast<const std::byte *> (value.data ());
        return {first, first + value.size ()};
    }

    // 22-location-store-redis.md#7: the public opaque-record key. The
    // `{zlink-location-v3}` segment is a Redis Cluster hashtag: everything
    // inside the braces (and only that) is hashed to a slot, so the record
    // key, the secondary-index key, the original-key map, and the sequence
    // counter below all land on the same slot -- required for the write
    // script's multi-key EVAL to be valid under Cluster.
    std::string hash_base () const { return _options.key_prefix + ":{zlink-location-v3}"; }

    std::string record_key (std::string_view logical_key) const
    {
        return hash_base () + ":opaque:" + detail::sha256_hex (logical_key);
    }

    std::string index_key () const { return hash_base () + ":opaque:index"; }
    std::string map_key () const { return hash_base () + ":opaque:map"; }
    std::string sequence_key () const { return hash_base () + ":opaque:sequence"; }

    static std::chrono::system_clock::time_point from_unix_ms (std::int64_t value)
    {
        return std::chrono::system_clock::time_point{std::chrono::milliseconds (value)};
    }

    static std::int64_t unix_ms (std::chrono::system_clock::time_point value)
    {
        return std::chrono::duration_cast<std::chrono::milliseconds> (value.time_since_epoch ())
          .count ();
    }

    redis_location_options_t _options;
    struct scan_snapshot_t
    {
        std::vector<store_scan_item_t> items;
        std::chrono::system_clock::time_point store_now{};
        std::chrono::steady_clock::time_point expires_at;
    };
    static constexpr std::size_t max_scan_snapshots = 128;
    static constexpr auto scan_snapshot_retention = std::chrono::minutes (5);

    std::map<std::uint64_t, scan_snapshot_t> _scan_snapshots;
    std::uint64_t _scan_epoch = detail::next_scan_epoch ();
    std::uint64_t _next_snapshot = 0;
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
    detail::redis_location_worker_t _worker;
    std::optional<detail::redis_location_client_t> _redis;
#endif
};


class relocation_store_backend_t final
{
  public:
    using options_type = redis_relocation_options_t;
    using options_builder_type = redis_relocation_options_builder_t;

    explicit relocation_store_backend_t (redis_relocation_options_t options) :
        _options (std::move (options))
    {
        if (_options.connection_string.empty () || _options.key_prefix.empty ())
            throw std::invalid_argument ("Redis relocation connection and key prefix are required");
        if (_options.key_prefix.find ('{') != std::string::npos
            || _options.key_prefix.find ('}') != std::string::npos)
            throw std::invalid_argument ("Redis relocation key prefix must not contain '{' or '}'");
        if (_options.operation_timeout <= std::chrono::milliseconds::zero ())
            throw std::invalid_argument ("Redis relocation operation timeout must be positive");
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
        _redis = detail::make_redis (_options.connection_string, _options.operation_timeout);
#endif
    }

#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
    detail::redis_location_worker_t &worker () { return _worker; }
#endif

    task_t<blob_put_result_t> put (blob_reference_t reference,
                                   std::span<const std::byte> payload,
                                   std::chrono::milliseconds retention)
    {
        validate (reference, retention);
        // Provider input includes the data chunk's 23-byte immutable envelope.
        if (payload.size () > relocation_blob_bytes)
            throw std::invalid_argument ("relocation encoded blob exceeds 64 MiB + 23 bytes");
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
        std::vector<std::byte> owned (payload.begin (), payload.end ());
        return _worker.submit<blob_put_result_t> (
          [this, reference = std::move (reference), payload = std::move (owned), retention] {
              auto &redis = *_redis;
              const auto keys = std::vector<std::string>{payload_key (reference.value)};
              const auto args = std::vector<std::string>{
                std::string{reinterpret_cast<const char *> (payload.data ()), payload.size ()},
                std::to_string (retention.count ())};
              static const auto source =
                retention_script () + std::string (expiry_script) + std::string (put_script);
              static const detail::redis_script_t script (source);
              const auto result = detail::eval_script (redis, script, keys, args);
              check_retention_reply (result);
              if (result.size () != 3)
                  throw sw::redis::Error ("invalid opaque relocation put result");
              const auto now = from_unix_ms (std::stoll (result[1]));
              const auto expires_at = from_unix_ms (std::stoll (result[2]));
              if (result[0] == "stored")
                  return blob_put_result_t{blob_stored_t{expires_at, now}};
              if (result[0] == "same")
                  return blob_put_result_t{blob_already_stored_t{expires_at, now}};
              if (result[0] == "conflict")
                  return blob_put_result_t{blob_conflict_t{now}};
              throw sw::redis::Error ("unknown opaque relocation put result");
          });
#else
        (void) reference;
        (void) payload;
        (void) retention;
        return unavailable<blob_put_result_t> ();
#endif
    }

    task_t<blob_read_result_t> read (blob_reference_t reference)
    {
        validate_relocation_reference (reference.value);
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
        return _worker.submit<blob_read_result_t> ([this, reference = std::move (reference)] {
            static const auto source = std::string (expiry_script) + std::string (read_script);
            static const detail::redis_script_t script (source);
            const auto reply =
              detail::eval_script (*_redis, script, {payload_key (reference.value)}, {});
            if (reply.size () == 2 && reply[0] == "missing")
                return blob_read_result_t{blob_missing_t{from_unix_ms (std::stoll (reply[1]))}};
            if (reply.size () != 4 || reply[0] != "found")
                throw sw::redis::Error ("invalid opaque relocation read result");
            const auto now = from_unix_ms (std::stoll (reply[1]));
            const auto expires_at = from_unix_ms (std::stoll (reply[2]));
            const auto &payload = reply[3];
            const auto *first = reinterpret_cast<const std::byte *> (payload.data ());
            return blob_read_result_t{
              blob_found_t{{first, first + payload.size ()}, expires_at, now}};
        });
#else
        (void) reference;
        return unavailable<blob_read_result_t> ();
#endif
    }

    task_t<blob_renew_result_t> renew (blob_reference_t reference,
                                       std::chrono::milliseconds retention)
    {
        validate (reference, retention);
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
        return _worker.submit<blob_renew_result_t> (
          [this, reference = std::move (reference), retention] {
              static const auto source =
                retention_script () + std::string (expiry_script) + std::string (renew_script);
              static const detail::redis_script_t script (source);
              const auto reply =
                detail::eval_script (*_redis, script, {payload_key (reference.value)},
                                     {std::to_string (retention.count ())});
              check_retention_reply (reply);
              if (reply.size () == 2 && reply[0] == "missing")
                  return blob_renew_result_t{blob_missing_t{from_unix_ms (std::stoll (reply[1]))}};
              if (reply.size () != 3 || reply[0] != "renewed")
                  throw sw::redis::Error ("invalid opaque relocation renew result");
              const auto now = from_unix_ms (std::stoll (reply[1]));
              const auto expires_at = from_unix_ms (std::stoll (reply[2]));
              return blob_renew_result_t{blob_renewed_t{expires_at, now}};
          });
#else
        (void) reference;
        (void) retention;
        return unavailable<blob_renew_result_t> ();
#endif
    }

    task_t<void> erase (blob_reference_t reference)
    {
        validate_relocation_reference (reference.value);
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
        return _worker.submit<void> ([this, reference = std::move (reference)] {
            auto &redis = *_redis;
            (void) redis.del (payload_key (reference.value));
        });
#else
        (void) reference;
        return task_t<void> (
          result_t<void>::failure (framework_error_kind_t::internal_failure,
                                   "redis-plus-plus client is not available in this build"));
#endif
    }

  private:
    static constexpr std::string_view expiry_script = R"(
local time = redis.call('TIME')
local nowMs = tonumber(time[1]) * 1000
  + math.floor(tonumber(time[2]) / 1000)
local expiresAt = redis.call('PEXPIRETIME', KEYS[1])
if expiresAt <= nowMs then expiresAt = nil end
)";

    static constexpr std::string_view put_script = R"(
local newExpiresAt = retentionExpiry(nowMs, tonumber(ARGV[2]))
if not newExpiresAt then return {'invalid-retention'} end
if expiresAt then
  local existing = redis.call('GET', KEYS[1])
  if existing == ARGV[1] then
    redis.call('PEXPIREAT', KEYS[1], newExpiresAt)
    return {'same', tostring(nowMs), tostring(newExpiresAt)}
  end
  return {'conflict', tostring(nowMs), tostring(expiresAt)}
end
redis.call('SET', KEYS[1], ARGV[1], 'PXAT', newExpiresAt)
return {'stored', tostring(nowMs), tostring(newExpiresAt)}
)";

    static constexpr std::string_view read_script = R"(
if not expiresAt then
  return {'missing', tostring(nowMs)}
end
return {'found', tostring(nowMs), tostring(expiresAt),
        redis.call('GET', KEYS[1])}
)";

    static constexpr std::string_view renew_script = R"(
local newExpiresAt = retentionExpiry(nowMs, tonumber(ARGV[1]))
if not newExpiresAt then return {'invalid-retention'} end
if not expiresAt then
  return {'missing', tostring(nowMs)}
end
redis.call('PEXPIREAT', KEYS[1], newExpiresAt)
return {'renewed', tostring(nowMs), tostring(newExpiresAt)}
)";

    template <typename T> static task_t<T> unavailable ()
    {
        return task_t<T> (
          result_t<T>::failure (framework_error_kind_t::internal_failure,
                                "redis-plus-plus client is not available in this build"));
    }

    static void validate (const blob_reference_t &reference, std::chrono::milliseconds retention)
    {
        validate_relocation_reference (reference.value);
        if (retention <= std::chrono::milliseconds::zero ())
            throw std::invalid_argument ("relocation retention must be positive");
    }

    // 23-relocation-store-redis.md#8: `{prefix}:{zlink-relocation-v1}:blob:
    // {reference}`, a separately versioned domain tag independent of the
    // Location Store's `{zlink-location-v3}` opaque record namespace, even
    // when both Stores share one Redis deployment.
    std::string payload_key (std::string_view reference) const
    {
        return _options.key_prefix + ":{zlink-relocation-v1}:blob:" + std::string (reference);
    }

    static std::chrono::system_clock::time_point from_unix_ms (std::int64_t value)
    {
        return std::chrono::system_clock::time_point{std::chrono::milliseconds (value)};
    }

    redis_relocation_options_t _options;
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
    std::unique_ptr<sw::redis::Redis> _redis;
    detail::redis_location_worker_t _worker;
#endif
};

template <typename Backend> struct redis_store_lifetime_t
{
    template <typename Options>
    explicit redis_store_lifetime_t (Options options) :
        backend (std::make_shared<Backend> (std::move (options)))
    {
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
        backend->worker ().start (backend);
#endif
    }

    ~redis_store_lifetime_t ()
    {
#if defined(ZLINK_FRAMEWORK_LOCATIONS_REDIS_HAS_ASYNC_CLIENT)
        backend->worker ().close ();
#endif
    }

    std::shared_ptr<Backend> backend;
};

} // namespace

struct redis_location_store_t::impl_t : redis_store_lifetime_t<location_store_backend_t>
{
    using redis_store_lifetime_t::redis_store_lifetime_t;
};

redis_location_store_t::redis_location_store_t (redis_location_options_t options) :
    _store (std::make_unique<impl_t> (std::move (options)))
{
}

redis_location_store_t::~redis_location_store_t () = default;

task_t<store_read_result_t> redis_location_store_t::read (store_key_t key)
{
    return _store->backend->read (std::move (key));
}

task_t<store_write_result_t> redis_location_store_t::write (store_write_request_t request)
{
    return _store->backend->write (std::move (request));
}

task_t<store_scan_result_t> redis_location_store_t::scan (store_scan_request_t request)
{
    return _store->backend->scan (std::move (request));
}

struct redis_relocation_store_t::impl_t : redis_store_lifetime_t<relocation_store_backend_t>
{
    using redis_store_lifetime_t::redis_store_lifetime_t;
};

redis_relocation_store_t::redis_relocation_store_t (redis_relocation_options_t options) :
    _store (std::make_unique<impl_t> (std::move (options)))
{
}

redis_relocation_store_t::~redis_relocation_store_t () = default;

task_t<blob_put_result_t> redis_relocation_store_t::put (blob_reference_t reference,
                                                         std::span<const std::byte> payload,
                                                         std::chrono::milliseconds retention)
{
    return _store->backend->put (std::move (reference), payload, retention);
}

task_t<blob_read_result_t> redis_relocation_store_t::read (blob_reference_t reference)
{
    return _store->backend->read (std::move (reference));
}

task_t<blob_renew_result_t> redis_relocation_store_t::renew (blob_reference_t reference,
                                                             std::chrono::milliseconds retention)
{
    return _store->backend->renew (std::move (reference), retention);
}

task_t<void> redis_relocation_store_t::erase (blob_reference_t reference)
{
    return _store->backend->erase (std::move (reference));
}

} // namespace zlink::framework::redis
