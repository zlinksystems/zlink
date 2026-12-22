/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/framework/contracts/dispatch/task.hpp>

#include <atomic>
#include <barrier>
#include <future>
#include <memory>
#include <optional>
#include <random>
#include <stop_token>
#include <thread>
#include <type_traits>
#include <vector>

using namespace zlink::framework;
using namespace std::chrono_literals;

struct copy_constructible_t
{
    int value;
    explicit copy_constructible_t (int value) : value (value) {}
    copy_constructible_t (const copy_constructible_t &) = default;
    copy_constructible_t (copy_constructible_t &&) = delete;
    copy_constructible_t &operator= (const copy_constructible_t &) = delete;
};

static_assert (std::is_copy_constructible_v<copy_constructible_t>);
static_assert (!std::is_copy_assignable_v<copy_constructible_t>);

static_assert (!std::is_copy_constructible_v<task_completion_source_t<int>>);
static_assert (!std::is_copy_assignable_v<task_completion_source_t<void>>);
static_assert (std::is_nothrow_move_constructible_v<task_completion_source_t<int>>);
static_assert (
  std::is_same_v<decltype (std::declval<const task_completion_source_t<int> &> ().task ()),
                 task_t<int>>);
static_assert (std::is_same_v<decltype (std::declval<task_completion_source_t<void> &> ().complete (
                                result_t<void>::success ())),
                              bool>);

task_t<int> observe_value (task_t<int> task)
{
    co_return co_await task;
}

task_t<void> observe_void (task_t<void> task)
{
    co_await task;
}

task_t<copy_constructible_t> observe_copy_constructible (task_t<copy_constructible_t> task)
{
    co_return co_await task;
}

using completion_slot_t = std::atomic<task_completion_source_t<void> *>;

// Every other wait belongs to a wait owner that ends with it, as the wait owner
// of a serial turn does.
task_t<void> await_repeatedly (completion_slot_t &slot, int waits)
{
    for (int wait = 0; wait != waits; ++wait) {
        auto source = std::make_shared<task_completion_source_t<void>> ();
        auto task = source->task ();
        std::optional<std::stop_source> owner;
        if (wait % 2 == 0)
            owner.emplace ();
        detail::exchange_wait_owner (owner ? owner->get_token () : std::stop_token{});
        slot.store (source.get (), std::memory_order_release);
        co_await task;
        while (slot.load (std::memory_order_acquire) != nullptr)
            std::this_thread::yield ();
        detail::exchange_wait_owner ({});
    }
}

// Coroutines wait again as soon as they resume, while the thread that registered
// the previous wait may still be inside that registration.
bool verify_repeated_waits ()
{
    constexpr int chains = 8;
    constexpr int waits = 2000;
    std::vector<std::unique_ptr<completion_slot_t>> slots;
    std::atomic_bool done{false};
    std::vector<std::thread> completers;
    std::vector<task_t<void>> tasks;
    for (int chain = 0; chain != chains; ++chain) {
        slots.push_back (std::make_unique<completion_slot_t> (nullptr));
        completers.emplace_back ([&done, &slot = *slots.back (), chain] {
            std::minstd_rand random (chain + 1);
            while (!done.load ()) {
                auto *source = slot.load (std::memory_order_acquire);
                if (source == nullptr) {
                    std::this_thread::yield ();
                    continue;
                }
                for (auto spin = random () % 400; spin != 0; --spin)
                    std::atomic_signal_fence (std::memory_order_seq_cst);
                source->complete (result_t<void>::success ());
                slot.store (nullptr, std::memory_order_release);
            }
        });
    }
    for (int chain = 0; chain != chains; ++chain) {
        tasks.push_back (await_repeatedly (*slots[chain], waits));
        detail::exchange_wait_owner ({});
    }
    bool succeeded = true;
    for (auto &task : tasks)
        succeeded = task.result ().has_value () && succeeded;
    done = true;
    for (auto &completer : completers)
        completer.join ();
    return succeeded;
}

int main ()
{
    zlink::framework::completion_owner_t completion_owner;
    task_completion_source_t<copy_constructible_t> copy_source;
    auto copy_waiter = observe_copy_constructible (copy_source.task ());
    if (copy_waiter.result_for (0ms))
        return 8;
    bool copy_first = false;
    std::thread copy_producer ([&] {
        copy_first = copy_source.complete (
          result_t<copy_constructible_t>::success (copy_constructible_t (23)));
    });
    copy_producer.join ();
    const auto copy_result = copy_waiter.result ();
    if (!copy_first || !copy_result || copy_result.value ().value != 23
        || copy_source.complete (
          result_t<copy_constructible_t>::success (copy_constructible_t (99))))
        return 9;
    task_completion_source_t<copy_constructible_t> copy_failure;
    if (!copy_failure.complete (
          result_t<copy_constructible_t>::failure (framework_error_kind_t::unavailable, "failed")))
        return 10;
    const auto failed_copy = copy_failure.task ().result_for (0ms);
    if (!failed_copy || *failed_copy
        || failed_copy->error_kind () != framework_error_kind_t::unavailable)
        return 11;

    task_completion_source_t<int> source;
    const auto &const_source = source;
    auto first = observe_value (const_source.task ());
    auto second = const_source.task ();
    if (first.result_for (0ms) || second.result_for (1ms))
        return 1;
    std::thread producer ([&] {
        if (!source.complete (result_t<int>::success (42)))
            std::terminate ();
    });
    producer.join ();
    if (first.result_for (1s)->value () != 42 || second.result ().value () != 42
        || source.complete (result_t<int>::success (99)))
        return 2;
    auto ready_waiter = observe_value (source.task ());
    if (ready_waiter.result ().value () != 42)
        return 3;

    task_completion_source_t<void> failure;
    auto failed = observe_void (failure.task ());
    std::thread failing_producer ([&] {
        failure.complete (
          result_t<void>::failure (framework_error_kind_t::unavailable, "external event failed"));
    });
    failing_producer.join ();
    const auto failure_result = failed.result_for (1s);
    if (!failure_result || *failure_result
        || failure_result->error_kind () != framework_error_kind_t::unavailable)
        return 4;

    for (int iteration = 0; iteration != 100; ++iteration) {
        task_completion_source_t<int> racing;
        std::barrier registration (2);
        std::thread completer ([&] {
            registration.arrive_and_wait ();
            racing.complete (result_t<int>::success (iteration));
        });
        registration.arrive_and_wait ();
        auto waiter = observe_value (racing.task ());
        completer.join ();
        if (waiter.result_for (1s)->value () != iteration)
            return 5;
    }

    task_t<int> orphan (result_t<int>::success (0));
    {
        task_completion_source_t<int> owner;
        orphan = owner.task ();
    }
    if (orphan.result_for (0ms))
        return 6;
    task_completion_source_t<int> survivor;
    {
        auto discarded = survivor.task ();
    }
    auto retained = survivor.task ();
    if (!survivor.complete (result_t<int>::success (7)) || retained.result ().value () != 7)
        return 7;
    if (!verify_repeated_waits ())
        return 12;
    return 0;
}
