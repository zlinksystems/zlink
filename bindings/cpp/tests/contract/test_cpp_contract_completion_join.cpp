/* SPDX-License-Identifier: MPL-2.0 */
#include <Runtime/Messaging/completion_owner.hpp>
#include <Runtime/Messaging/operation_state.hpp>
#include <Runtime/Sockets/socket_access.hpp>
#include <Runtime/Sockets/socket_runtime_state.hpp>
#include <zlink.hpp>

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <future>
#include <memory>
#include <thread>
#include <vector>

namespace
{
using owner_t = zlink::detail::completion_owner_t;
using entry_t = zlink::detail::completion_entry_t;

std::shared_ptr<entry_t> idle_entry ()
{
    return std::make_shared<entry_t> (nullptr, nullptr);
}

void test_two_joiners_wait_for_publish (bool publish_entry_)
{
    zlink::context_t context;
    zlink::router_socket_t socket (context);
    auto &owner = *zlink::detail::runtime_state (socket)->completion;

    owner_t::registration_t registration (owner);
    void *const ctx = registration.context ();

    std::promise<void> j1_entered;
    std::promise<void> j1_done;
    auto j1_entered_future = j1_entered.get_future ();
    auto j1_done_future = j1_done.get_future ();
    std::atomic<bool> j1_found{false};

    std::thread j1 ([&] {
        j1_entered.set_value ();
        auto slot = owner.find (ctx);
        j1_found.store (static_cast<bool> (slot), std::memory_order_release);
        j1_done.set_value ();
    });

    assert (j1_entered_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready);
    const bool j1_early_before_j2 =
      j1_done_future.wait_for (std::chrono::milliseconds (20)) == std::future_status::ready;

    std::promise<void> j2_entered;
    std::promise<void> j2_done;
    auto j2_entered_future = j2_entered.get_future ();
    auto j2_done_future = j2_done.get_future ();
    std::atomic<bool> j2_found{false};

    std::thread j2 ([&] {
        j2_entered.set_value ();
        auto slot = owner.find (ctx);
        j2_found.store (static_cast<bool> (slot), std::memory_order_release);
        j2_done.set_value ();
    });

    assert (j2_entered_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready);
    const bool j2_early =
      j2_done_future.wait_for (std::chrono::milliseconds (50)) == std::future_status::ready;
    const bool j1_early =
      j1_early_before_j2
      || j1_done_future.wait_for (std::chrono::milliseconds (0)) == std::future_status::ready;

    auto entry = publish_entry_ ? idle_entry () : std::shared_ptr<entry_t>{};
    registration.publish (entry);

    const bool j1_woke =
      j1_done_future.wait_for (std::chrono::seconds (2)) == std::future_status::ready;
    const bool j2_woke =
      j2_done_future.wait_for (std::chrono::seconds (2)) == std::future_status::ready;

    if (j1_woke)
        j1.join ();
    if (j2_woke)
        j2.join ();

    if (j1_early || j2_early || !j1_woke || !j2_woke
        || j1_found.load (std::memory_order_acquire) != publish_entry_
        || j2_found.load (std::memory_order_acquire) != publish_entry_) {
        std::fprintf (stderr,
                      "two_joiners(publish_entry=%d): j1_early=%d j2_early=%d "
                      "j1_woke=%d j2_woke=%d j1_found=%d j2_found=%d\n",
                      publish_entry_ ? 1 : 0, j1_early ? 1 : 0, j2_early ? 1 : 0, j1_woke ? 1 : 0,
                      j2_woke ? 1 : 0, j1_found.load () ? 1 : 0, j2_found.load () ? 1 : 0);
        std::fflush (stderr);
    }

    assert (!j1_early && "first joiner returned before publish");
    assert (!j2_early && "second joiner returned before publish");
    assert (j1_woke && "first joiner did not wake after publish");
    assert (j2_woke && "second joiner did not wake after publish");
    assert (j1_found.load (std::memory_order_acquire) == publish_entry_);
    assert (j2_found.load (std::memory_order_acquire) == publish_entry_);

    assert (static_cast<bool> (owner.find (ctx)) == publish_entry_);
}

void test_concurrent_joiners_wake_all_across_rounds ()
{
    zlink::context_t context;
    zlink::router_socket_t socket (context);
    auto &owner = *zlink::detail::runtime_state (socket)->completion;

    constexpr size_t rounds = 64;
    constexpr size_t joiner_count = 4;

    for (size_t round = 0; round < rounds; ++round) {
        owner_t::registration_t registration (owner);
        void *const ctx = registration.context ();

        std::atomic<size_t> ready{0};
        std::atomic<bool> go{false};
        std::atomic<size_t> completed{0};
        std::atomic<size_t> found_count{0};

        std::vector<std::thread> joiners;
        joiners.reserve (joiner_count);
        for (size_t i = 0; i < joiner_count; ++i) {
            joiners.emplace_back ([&] {
                ready.fetch_add (1, std::memory_order_release);
                while (!go.load (std::memory_order_acquire))
                    std::this_thread::yield ();
                auto slot = owner.find (ctx);
                if (slot)
                    found_count.fetch_add (1, std::memory_order_relaxed);
                completed.fetch_add (1, std::memory_order_release);
            });
        }

        while (ready.load (std::memory_order_acquire) < joiner_count)
            std::this_thread::yield ();
        go.store (true, std::memory_order_release);

        std::this_thread::sleep_for (std::chrono::milliseconds (2));
        const size_t early_completed = completed.load (std::memory_order_acquire);

        auto entry = idle_entry ();
        registration.publish (entry);

        const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (2);
        while (completed.load (std::memory_order_acquire) < joiner_count
               && std::chrono::steady_clock::now () < deadline) {
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
        }
        const size_t final_completed = completed.load (std::memory_order_acquire);
        const size_t final_found = found_count.load (std::memory_order_acquire);

        if (final_completed == joiner_count) {
            for (auto &t : joiners)
                t.join ();
        }

        if (early_completed != 0 || final_completed != joiner_count
            || final_found != joiner_count) {
            std::fprintf (stderr,
                          "concurrent_joiners(round=%zu): early=%zu completed=%zu/%zu "
                          "found=%zu/%zu\n",
                          round, early_completed, final_completed, joiner_count, final_found,
                          joiner_count);
            std::fflush (stderr);
        }

        assert (early_completed == 0 && "joiner returned before publish");
        assert (final_completed == joiner_count && "not all joiners woke after publish");
        assert (final_found == joiner_count && "not all joiners observed published entry");
    }
}
} // namespace

int main ()
{
    test_two_joiners_wait_for_publish (true);
    test_two_joiners_wait_for_publish (false);
    test_concurrent_joiners_wake_all_across_rounds ();
    return 0;
}
