/* SPDX-License-Identifier: Elastic-2.0 */
#include "fake_etcd.hpp"
#include "../../../tests/support/provider_spi_contract.hpp"

namespace zlink::framework::test
{
namespace
{
struct etcd_fixture_t
{
    etcd_fixture_t () : options (backend.options ())
    {
        options.key_namespace.assign (64, 'n');
        backend.clock (1000, options.key_namespace);
        backend.txn_fault = [this] (auto *, const auto &request, auto *response) {
            const auto status = backend.transact (request, response);
            if (status.ok () && response->succeeded () && etcd_test::applying (request)) {
                std::lock_guard lock (gate);
                if (const auto proxy = hold_next_apply.lock ()) {
                    proxy->arm ();
                    hold_next_apply.reset ();
                }
            }
            return status;
        };
    }

    held_response_store_t<location_store_t> hold (response_loss_t loss)
    {
        const auto endpoint = backend.endpoint (false, false);
        auto proxy = std::make_shared<provider_response_proxy_t> (
          "127.0.0.1", endpoint.substr (endpoint.rfind (':') + 1), loss, "", false);
        auto proxied = options;
        proxied.endpoints = {"http://127.0.0.1:" + std::to_string (proxy->port ())};
        proxied.operation_timeout = response_deadline;
        {
            std::lock_guard lock (gate);
            hold_next_apply = proxy;
        }
        return {std::move (proxy), std::make_unique<etcd::etcd_location_store_t> (proxied)};
    }

    std::mutex gate;
    std::weak_ptr<provider_response_proxy_t> hold_next_apply;
    etcd_test::fake_etcd_t backend;
    etcd::etcd_location_options_t options;
};

location_spi_fixture_t etcd_location ()
{
    auto fixture = std::make_shared<etcd_fixture_t> ();
    const auto advance = [fixture] (auto target) {
        fixture->backend.clock (
          std::chrono::duration_cast<std::chrono::milliseconds> (target.time_since_epoch ())
            .count (),
          fixture->options.key_namespace);
    };
    return {advance,
            [fixture] { return std::make_unique<etcd::etcd_location_store_t> (fixture->options); },
            [fixture] (auto loss) { return fixture->hold (loss); }};
}
}

INSTANTIATE_TEST_SUITE_P (Etcd, LocationSpiContract, testing::Values (&etcd_location));
// #28 spi.cursor-page-bounds: the base etcd provider throws for malformed cursors (test-etcd-spi.log).
GTEST_ALLOW_UNINSTANTIATED_PARAMETERIZED_TEST (LocationCursorPageBoundsContract);
INSTANTIATE_TEST_SUITE_P (Etcd, LocationSnapshotClockContract, testing::Values (&etcd_location));
INSTANTIATE_TEST_SUITE_P (Etcd, LocationUnknownCommitContract, testing::Values (&etcd_location));
GTEST_ALLOW_UNINSTANTIATED_PARAMETERIZED_TEST (RelocationSpiContract);
} // namespace zlink::framework::test
