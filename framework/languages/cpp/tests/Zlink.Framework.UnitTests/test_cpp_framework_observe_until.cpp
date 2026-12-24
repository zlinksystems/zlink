/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/execution/task_result.hpp"
#include "manual_deadlines.hpp"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <stop_token>
#include <vector>

namespace
{

namespace fw = zlink::framework;
using fw::runtime::observe_until;
using clock_t = std::chrono::steady_clock;
using namespace std::chrono_literals;

bool failed_with (fw::task_t<fw::result_t<int>> &task, fw::framework_error_kind_t kind)
{
    const auto terminal = task.result_for (5s);
    return terminal && *terminal && !terminal->value () && terminal->value ().error_kind () == kind;
}

bool already_completed ()
{
    const auto deadline = clock_t::now ();
    std::vector<int> abandoned;
    auto observed = observe_until (
      fw::task_t<int> (fw::result_t<int>::success (17)), deadline, {},
      [deadline] { return deadline; }, [&] (int value) { abandoned.push_back (value); });
    return failed_with (observed, fw::framework_error_kind_t::deadline_exceeded)
           && abandoned == std::vector{17};
}

bool completed_after_observation_deadline ()
{
    const auto deadline = clock_t::now () + 1h;
    fw::task_completion_source_t<int> pending;
    std::vector<int> abandoned;
    // The injected clock expires the observation before the scheduler's timer fires.
    auto observed = observe_until (
      pending.task (), deadline, {}, [deadline] { return deadline; },
      [&] (int value) { abandoned.push_back (value); });
    pending.complete (fw::result_t<int>::success (23));
    return failed_with (observed, fw::framework_error_kind_t::deadline_exceeded)
           && abandoned == std::vector{23};
}

bool timer_wins ()
{
    fw::task_completion_source_t<int> pending;
    std::vector<int> abandoned;
    {
        const auto deadline = clock_t::now () + 1h;
        auto observed = observe_until (pending.task (), deadline, {}, clock_t::now,
                                       [&] (int value) { abandoned.push_back (value); });
        fw::detail::deadline_scheduler_test_access_t::advance_to (deadline);
        if (!failed_with (observed, fw::framework_error_kind_t::deadline_exceeded)
            || !abandoned.empty ())
            return false;
    }
    pending.complete (fw::result_t<int>::success (31));
    return abandoned == std::vector{31};
}

bool cancellation_wins ()
{
    std::stop_source stopped;
    stopped.request_stop ();
    fw::task_completion_source_t<int> pending;
    std::vector<int> abandoned;
    auto observed = observe_until (pending.task (), clock_t::now () + 1h, stopped.get_token (),
                                   clock_t::now, [&] (int value) { abandoned.push_back (value); });
    const bool cancelled = failed_with (observed, fw::framework_error_kind_t::shutting_down);
    const bool callback_waited = abandoned.empty ();
    pending.complete (fw::result_t<int>::success (37));
    return cancelled && callback_waited && abandoned == std::vector{37};
}

bool success_is_observed ()
{
    fw::task_completion_source_t<int> pending;
    std::vector<int> abandoned;
    auto observed = observe_until (pending.task (), clock_t::now () + 1h, {}, clock_t::now,
                                   [&] (int value) { abandoned.push_back (value); });
    pending.complete (fw::result_t<int>::success (41));
    const auto terminal = observed.result_for (5s);
    return terminal && *terminal && terminal->value () && terminal->value ().value () == 41
           && abandoned.empty ();
}

} // namespace

int main (int, char **)
{
    fw::completion_owner_t completion_owner;
    const bool ready = already_completed ();
    const bool late = completed_after_observation_deadline ();
    const bool expired = timer_wins ();
    const bool stopped = cancellation_wins ();
    const bool success = success_is_observed ();
    std::cout << "ready=" << ready << " late completion=" << late << " timer won=" << expired
              << " cancellation won=" << stopped << " success=" << success << '\n';
    return ready && late && expired && stopped && success ? EXIT_SUCCESS : EXIT_FAILURE;
}
