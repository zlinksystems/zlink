/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/aggregate_inventory.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "../support/redis_location_options.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::runtime;
using namespace std::chrono_literals;

class counting_location_store_t final : public location_store_t
{
  public:
    explicit counting_location_store_t (location_store_t &inner) : _inner (inner) {}

    task_t<store_read_result_t> read (store_key_t key) override
    {
        return _inner.read (std::move (key));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        ++write_count;
        return _inner.write (std::move (request));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        return _inner.scan (std::move (request));
    }

    std::size_t write_count = 0;

  private:
    location_store_t &_inner;
};

TEST (RedisAggregateInventoryLoad, Stores10100ParticipantsUnderLoadAndPause)
{
    if (std::getenv ("C26B_INVENTORY_LOAD") == nullptr)
        GTEST_SKIP () << "Set C26B_INVENTORY_LOAD=1 to run the Redis inventory load trial";
    const auto options = test::find_redis_options ();
    ASSERT_TRUE (options);
    redis::redis_location_store_t store (*options);
    counting_location_store_t counting_store (store);
    provider_location_repository_t repository (counting_store);

    std::vector<aggregate_participant_t> participants;
    participants.reserve (10'100);
    for (std::size_t index = 0; index < 10'100; ++index) {
        char name[32];
        std::snprintf (name, sizeof (name), "actor-%05zu", index);
        participants.push_back ({actor_authority_key (name), "1",
                                 authority_generation_transition_t::preserve,
                                 {std::byte{1}},
                                 {}});
    }

    std::atomic<bool> stop{};
    std::vector<std::thread> workers;
    for (int index = 0; index < 12; ++index) {
        workers.emplace_back ([&stop] {
            std::uint32_t value = 1;
            while (!stop.load (std::memory_order_relaxed))
                value = value * 1664525u + 1013904223u;
            if (value == 0)
                std::cerr << "unreachable busy worker state\n";
        });
    }

    int failures = 0;
    const auto save = [&] (int trial, const char *label) {
        aggregate_fence_t fence;
        const auto ticks = static_cast<std::uint64_t> (
          std::chrono::steady_clock::now ().time_since_epoch ().count ());
        std::memcpy (fence.aggregate_id.value.data (), &ticks,
                     std::min (sizeof (ticks), fence.aggregate_id.value.size ()));
        fence.aggregate_id.value[15] = static_cast<std::byte> (trial + 1);
        fence.aggregate_generation = 1;
        const auto tree = aggregate_inventory::build_tree (participants);
        const auto digest = tree.root.at ("digestSha256").get<std::string> ();
        const auto started = std::chrono::steady_clock::now ();
        const auto writes_before = counting_store.write_count;
        try {
            const bool stored = repository.seal_relocation_inventory (
                                  fence, digest, participants)
                                  .result ()
                                  .value ();
            const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
                                   std::chrono::steady_clock::now () - started)
                                   .count ();
            std::cout << "C26B_TRIAL kind=" << label << " attempt=" << trial
                      << " elapsed_ms=" << elapsed
                      << " writes=" << counting_store.write_count - writes_before << " result="
                      << (stored ? "PASS" : "FAIL") << '\n';
            if (!stored) {
                ++failures;
            }
            else {
                EXPECT_EQ (counting_store.write_count - writes_before, 22u);
            }
        }
        catch (const std::exception &error) {
            const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
                                   std::chrono::steady_clock::now () - started)
                                   .count ();
            std::cout << "C26B_TRIAL kind=" << label << " attempt=" << trial
                      << " elapsed_ms=" << elapsed
                      << " writes=" << counting_store.write_count - writes_before
                      << " result=FAIL error="
                      << error.what () << '\n';
            ++failures;
        }
    };

    for (int attempt = 1; attempt <= 30; ++attempt)
        save (attempt, "busy");
    EXPECT_EQ (counting_store.write_count, 30u * 22u);
    std::cout << "C26B_BUSY_SUMMARY attempts=30 failures=" << failures << '\n';

    const auto *ready_path = std::getenv ("C26B_PAUSE_READY_FILE");
    const auto *release_path = std::getenv ("C26B_PAUSE_RELEASE_FILE");
    if (ready_path == nullptr && release_path == nullptr) {
        std::cout << "C26B_PAUSE_TRIAL skipped=no-handshake\n";
    }
    else if (ready_path == nullptr || release_path == nullptr) {
        ++failures;
        std::cout << "C26B_PAUSE_HANDSHAKE requires both ready and release paths\n";
    }
    else {
        { std::ofstream ready (ready_path); ready << "ready\n"; }
        while (!std::filesystem::exists (release_path))
            std::this_thread::sleep_for (5ms);
        save (1, "pause");
    }
    std::cout << "C26B_TOTAL_SUMMARY failures=" << failures << '\n';

    stop.store (true, std::memory_order_relaxed);
    for (auto &worker : workers)
        worker.join ();
    EXPECT_EQ (failures, 0);
}

} // namespace
