/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/provider_spi_contract.hpp"
#include "../support/redis_location_options.hpp"
#include "../support/redis_test_namespace.hpp"

#include <zlink/locations/redis.hpp>

#include <hiredis/hiredis.h>
#include <stdexcept>
namespace zlink::framework::test
{
namespace
{
std::shared_ptr<redis_test_namespace_t> redis_server ()
{
    const auto options = find_redis_options ();
    return options ? std::make_shared<redis_test_namespace_t> (*options) : nullptr;
}

constexpr auto store_clock_grace = 5s;

void wait_for_store_clock (const redis_test_namespace_t &server,
                           std::chrono::system_clock::time_point target)
{
    const sw::redis::Uri uri (
      redis::detail::normalize_connection_string (server.options.connection_string));
    auto connection = uri.connection_options ();
    connection.connect_timeout = store_clock_grace;
    connection.socket_timeout = store_clock_grace;
    sw::redis::Redis redis (connection, uri.connection_pool_options ());
    const auto redis_time = [&] {
        const auto time = redis.command<std::vector<std::string>> ("TIME");
        return std::chrono::system_clock::time_point (
          std::chrono::seconds (std::stoll (time.at (0)))
          + std::chrono::microseconds (std::stoll (time.at (1))));
    };
    auto now = redis_time ();
    const auto remaining = std::max (target - now, std::chrono::system_clock::duration::zero ());
    const auto deadline = std::chrono::steady_clock::now () + remaining + store_clock_grace;
    while (now < target && std::chrono::steady_clock::now () < deadline) {
        std::this_thread::sleep_for (1ms);
        now = redis_time ();
    }
    if (now < target)
        throw std::runtime_error (
          "Redis Store clock did not reach the target before the deadline.");
}

std::shared_ptr<provider_response_proxy_t>
hold (const redis_test_namespace_t &server, response_loss_t loss, std::string_view marker)
{
    const sw::redis::Uri uri (
      redis::detail::normalize_connection_string (server.options.connection_string));
    const auto target = uri.connection_options ();
    return std::make_shared<provider_response_proxy_t> (target.host, std::to_string (target.port),
                                                        loss, marker);
}

std::string proxy_uri (const provider_response_proxy_t &proxy)
{
    return "tcp://127.0.0.1:" + std::to_string (proxy.port ());
}

provider_response_proxy_t::request_transform_t replace_script_time (std::chrono::milliseconds now)
{
    auto reader = std::shared_ptr<redisReader> (redisReaderCreate (), redisReaderFree);
    const auto seconds = std::chrono::duration_cast<std::chrono::seconds> (now);
    const auto microseconds = std::chrono::duration_cast<std::chrono::microseconds> (now - seconds);
    const auto time =
      "{" + std::to_string (seconds.count ()) + ", " + std::to_string (microseconds.count ()) + "}";
    return [reader = std::move (reader), time] (std::string_view input) {
        std::string output;
        if (redisReaderFeed (reader.get (), input.data (), input.size ()) != REDIS_OK) {
            ADD_FAILURE () << reader->errstr;
            return output;
        }
        while (true) {
            void *reply = nullptr;
            if (redisReaderGetReply (reader.get (), &reply) != REDIS_OK) {
                ADD_FAILURE () << reader->errstr;
                return output;
            }
            if (!reply)
                return output;
            const std::unique_ptr<redisReply, decltype (&freeReplyObject)> request (
              static_cast<redisReply *> (reply), freeReplyObject);
            std::vector<std::string> args;
            for (std::size_t i = 0; i < request->elements; ++i) {
                const auto &arg = *request->element[i];
                args.emplace_back (arg.str, arg.len);
            }
            if (!args.empty () && args.front () == "EVALSHA") {
                // Force the regular EVAL fallback even when Redis has cached the original script.
                args.at (1).clear ();
            } else if (!args.empty () && args.front () == "EVAL") {
                constexpr std::string_view call = "redis.call('TIME')";
                auto &script = args.at (1);
                const auto index = script.find (call);
                EXPECT_NE (index, std::string::npos);
                if (index != std::string::npos) {
                    EXPECT_EQ (script.find (call, index + call.size ()), std::string::npos);
                    script.replace (index, call.size (), time);
                }
            }
            output += "*" + std::to_string (args.size ()) + "\r\n";
            for (const auto &arg : args)
                output += "$" + std::to_string (arg.size ()) + "\r\n" + arg + "\r\n";
        }
    };
}

template <typename Store, typename Options>
std::shared_ptr<Store> open_redis_store_at (Options options,
                                            std::chrono::system_clock::time_point time)
{
    const sw::redis::Uri uri (
      redis::detail::normalize_connection_string (options.connection_string));
    const auto &target = uri.connection_options ();
    const auto now =
      std::chrono::duration_cast<std::chrono::milliseconds> (time.time_since_epoch ());
    auto proxy = std::make_shared<provider_response_proxy_t> (
      target.host, std::to_string (target.port), response_loss_t::disconnect, "", false,
      [now] { return replace_script_time (now); });
    options.connection_string = proxy_uri (*proxy);

    auto connection = std::make_shared<held_response_store_t<Store>> (
      std::move (proxy), std::make_unique<Store> (options));
    auto *store = connection->store.get ();
    return {std::move (connection), store};
}

TEST (RedisRelocationSpi, StoresRawBlobWithAbsoluteExpiry)
{
    const auto server = redis_server ();
    if (!server)
        GTEST_SKIP () << "Redis test endpoint is unavailable.";

    const redis::redis_relocation_options_t options{.connection_string =
                                                      server->options.connection_string,
                                                    .key_prefix = server->options.key_prefix};
    redis::redis_relocation_store_t provider (options);
    relocation_store_t &store = provider;
    sw::redis::Redis redis (redis::detail::normalize_connection_string (options.connection_string));

    const blob_reference_t reference{"expiry"};
    const std::string_view data ("data\x00\xff", 6);
    const auto payload = spi_bytes (data);
    const auto key = options.key_prefix + ":{zlink-relocation-v1}:blob:" + reference.value;
    const auto expiry = [&] {
        return std::chrono::system_clock::time_point{
          std::chrono::milliseconds (redis.command<long long> ("PEXPIRETIME", key))};
    };

    const auto stored =
      std::get<blob_stored_t> (store.put (reference, payload, 30s).result ().value ());
    const auto stored_expiry = expiry ();
    const auto raw = redis.get (key);
    ASSERT_TRUE (raw);
    EXPECT_EQ (*raw, data);
    EXPECT_EQ (stored_expiry, stored.store_now + 30s);
    EXPECT_EQ (stored.expires_at, stored_expiry);
    ASSERT_GT (redis.command<long long> ("PTTL", key), 0);
    const auto found = std::get<blob_found_t> (store.read (reference).result ().value ());
    EXPECT_EQ (found.bytes, payload);
    EXPECT_EQ (found.expires_at, stored_expiry);

    const std::shared_ptr<relocation_store_t> frozen =
      open_redis_store_at<redis::redis_relocation_store_t> (options, stored_expiry);
    frozen->renew (reference, 30s).result ().value ();
    EXPECT_EQ (expiry (), stored_expiry);

    const auto replaced =
      std::get<blob_stored_t> (frozen->put (reference, payload, 2s).result ().value ());
    EXPECT_EQ (replaced.expires_at, stored_expiry + 2s);
    EXPECT_EQ (expiry (), replaced.expires_at);

    const auto renewed =
      std::get<blob_renewed_t> (frozen->renew (reference, 30s).result ().value ());
    EXPECT_EQ (renewed.expires_at, stored_expiry + 30s);
    EXPECT_EQ (expiry (), renewed.expires_at);
}

location_spi_fixture_t redis_location ()
{
    const auto server = redis_server ();
    if (!server)
        return {};
    return {[server] (auto target) { wait_for_store_clock (*server, target); },
            [server] { return std::make_unique<redis::redis_location_store_t> (server->options); },
            [server] (response_loss_t loss) -> held_response_store_t<location_store_t> {
                auto proxy = hold (*server, loss, "$7\r\napplied\r\n");
                auto options = server->options;
                options.connection_string = proxy_uri (*proxy);
                options.operation_timeout = response_deadline;
                return {std::move (proxy),
                        std::make_unique<redis::redis_location_store_t> (options)};
            },
            [server] (auto time) {
                return open_redis_store_at<redis::redis_location_store_t> (server->options, time);
            }};
}

relocation_spi_fixture_t redis_relocation ()
{
    const auto server = redis_server ();
    if (!server)
        return {};
    const redis::redis_relocation_options_t options{.connection_string =
                                                      server->options.connection_string,
                                                    .key_prefix = server->options.key_prefix};
    return {
      [server] (auto target) { wait_for_store_clock (*server, target); },
      [server, options] { return std::make_unique<redis::redis_relocation_store_t> (options); },
      [server, options] (response_loss_t loss) -> held_response_store_t<relocation_store_t> {
          auto proxy = hold (*server, loss, "$6\r\nstored\r\n");
          auto proxied = options;
          proxied.connection_string = proxy_uri (*proxy);
          proxied.operation_timeout = response_deadline;
          return {std::move (proxy), std::make_unique<redis::redis_relocation_store_t> (proxied)};
      },
      [options] (auto time) {
          return open_redis_store_at<redis::redis_relocation_store_t> (options, time);
      }};
}
}

INSTANTIATE_TEST_SUITE_P (Redis, LocationSpiContract, testing::Values (&redis_location));
INSTANTIATE_TEST_SUITE_P (Redis, RelocationSpiContract, testing::Values (&redis_relocation));
} // namespace zlink::framework::test
