/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/provider_spi_contract.hpp"
#include "../support/redis_location_options.hpp"
#include "../support/redis_test_namespace.hpp"

#include <zlink/locations/redis.hpp>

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
      }};
}
}

INSTANTIATE_TEST_SUITE_P (Redis, LocationSpiContract, testing::Values (&redis_location));
INSTANTIATE_TEST_SUITE_P (Redis,
                          LocationCursorPageBoundsContract,
                          testing::Values (&redis_location));
INSTANTIATE_TEST_SUITE_P (Redis, LocationSnapshotClockContract, testing::Values (&redis_location));
INSTANTIATE_TEST_SUITE_P (Redis, LocationUnknownCommitContract, testing::Values (&redis_location));
INSTANTIATE_TEST_SUITE_P (Redis, RelocationSpiContract, testing::Values (&redis_relocation));
} // namespace zlink::framework::test
