/* SPDX-License-Identifier: MPL-2.0 */
// How the source checks and counts replies, on the submitting thread and on its reply workers.
#include "comparison_source.hpp"

#include <sys/wait.h>
#include <unistd.h>

#include <cstdio>
#include <future>
#include <map>
#include <mutex>
#include <random>

namespace
{
using namespace perf::comparison;
using namespace std::chrono_literals;

constexpr int payload_size = 64;
constexpr size_t test_workers = 4;
constexpr int64_t far_end = 600'000'000'000;
constexpr int64_t drain_limit = 20'000'000'000;
constexpr auto phase = "measured";

void require (bool condition, const std::string &message)
{
    if (!condition)
        throw std::runtime_error (message);
}

std::vector<zlink::message_t> echo (const identity_t &id, std::string_view payload)
{
    json_t reply;
    id.encode (reply);
    reply.payload (payload);
    reply.text ("receivedTicks", std::to_string (ticks ()));
    reply.text ("clockDomainId", clock_domain);
    std::vector<zlink::message_t> parts;
    parts.push_back (zlink::message_t::from (reply.serialize ()));
    return parts;
}

// Requests whose replies complete when the test's poller says so, through the scheduler the
// source names, as the binding completes them. `take` runs right before the source's check.
struct requests_t
{
    using parts_t = std::vector<zlink::message_t>;

    struct reply_t
    {
        requests_t &requests;
        identity_t id;

        bool await_ready () const noexcept { return false; }
        template <typename TPromise> void await_suspend (std::coroutine_handle<TPromise> waiter)
        {
            requests.held.push_back ([schedule = waiter.promise ().zlink_continuation_scheduler (),
                                      waiter] { schedule ([waiter] { waiter.resume (); }); });
        }
        parts_t await_resume () { return requests.take (id); }
    };

    source_state_t source;
    std::function<parts_t (const identity_t &)> take;
    std::vector<std::function<void ()>> held{};
    double area_at_submission = 0;

    requests_t (size_t workers, std::function<parts_t (const identity_t &)> take_) :
        source{"request", "run", "cell", payload_pattern (payload_size), {0}, workers},
        take (std::move (take_))
    {
    }

    void submit (uint64_t count)
    {
        while (count--) {
            const identity_t id{source.run, source.cell, phase, 0, ++source.submitted};
            const auto sent = ticks ();
            area_at_submission += static_cast<double> (source.end - std::min (sent, source.end));
            source.begin_operation (sent);
            observe_reply (source, reply_t{*this, id}, id);
        }
    }

    // Completes the held replies in a random order, a part of them at each call.
    void complete (size_t at_once)
    {
        static std::minstd_rand random (56);
        std::shuffle (held.begin (), held.end (), random);
        for (size_t i = 0; i < at_once && !held.empty (); ++i) {
            held.back () ();
            held.pop_back ();
        }
    }
};

std::string name (size_t workers)
{
    return workers ? "workers" : "receive-thread";
}

void check_every_reply_once (size_t workers)
{
    constexpr uint64_t replies = 20'000;
    std::vector<std::atomic<int>> taken (replies + 1);
    std::mutex mutex;
    std::map<std::thread::id, uint64_t> threads;
    requests_t requests (workers, [&] (const identity_t &id) {
        ++taken[id.sequence];
        std::lock_guard<std::mutex> lock (mutex);
        ++threads[std::this_thread::get_id ()];
        return echo (id, requests.source.payload);
    });
    requests.source.open_window (far_end);
    requests.submit (replies);
    drive (
      requests.source, [&] (std::chrono::milliseconds) { requests.complete (5'000); },
      ticks () + drain_limit);

    const auto &source = requests.source;
    for (uint64_t sequence = 1; sequence <= replies; ++sequence)
        require (taken[sequence] == 1, "a reply was not taken exactly once");
    require (source.total.completed == replies && source.total.failures == 0,
             "completed " + std::to_string (source.total.completed) + " of "
               + std::to_string (replies) + " replies");
    require (source.peak == static_cast<int> (replies)
               && source.window_peak == static_cast<int> (replies),
             "the peak differs from the requests in flight");
    require (source.total.depth_area > 0
               && source.total.depth_area
                    < static_cast<double> (ticks () - source.start) * static_cast<double> (replies),
             "the area in flight is outside the time that passed");
    if (workers)
        require (!threads.contains (std::this_thread::get_id ()) && threads.size () > 1
                   && threads.size () <= workers,
                 "the submitting thread checked a reply or the workers did not share them");
    else
        require (threads.size () == 1 && threads.contains (std::this_thread::get_id ()),
                 "another thread checked a reply");
}

// Tiny replies, so that the workers spend a large part of their time counting.
void check_count_under_contention ()
{
    constexpr uint64_t replies = 200'000;
    source_state_t source{"request", "run", "cell", "", {0}, test_workers};
    source.open_window (far_end);
    const auto schedule = source.reply_scheduler ();
    for (uint64_t i = 0; i < replies; ++i) {
        source.begin_operation (source.end);
        schedule ([&source] {
            const auto now = ticks () / 1000;
            while (ticks () / 1000 == now) {
            }
            source.finish_operation ();
        });
    }
    drive (
      source, [] (std::chrono::milliseconds wait) { std::this_thread::sleep_for (wait); },
      ticks () + drain_limit);
    require (source.total.completed == replies, "the workers counted "
                                                  + std::to_string (source.total.completed) + " of "
                                                  + std::to_string (replies) + " replies");
}

void check_late_replies (size_t workers)
{
    constexpr uint64_t early = 300, late = 200;
    requests_t requests (workers,
                         [&] (const identity_t &id) { return echo (id, requests.source.payload); });
    auto &source = requests.source;

    // All after the end: none completed, and the area stops at the end of the window.
    source.open_window (30'000'000);
    requests.submit (late);
    drive (
      source,
      [&] (std::chrono::milliseconds) {
          if (ticks () > source.end + 20'000'000)
              requests.complete (late);
      },
      source.end + drain_limit);
    require (source.total.completed == 0, "a reply after the window counted as completed");
    require (source.total.depth_area == requests.area_at_submission,
             "the area in flight does not stop at the end of the window: "
               + std::to_string (source.total.depth_area) + " instead of "
               + std::to_string (requests.area_at_submission));

    // Some before it, on the same source as the next window.
    source.open_window (3'000'000'000);
    requests.submit (early);
    bool submitted_late = false;
    drive (
      source,
      [&] (std::chrono::milliseconds) {
          if (!submitted_late) {
              requests.complete (early);
              requests.submit (late);
              submitted_late = true;
          } else if (ticks () >= source.end) {
              requests.complete (late);
          }
      },
      source.end + drain_limit);
    require (source.total.completed == early, "completed " + std::to_string (source.total.completed)
                                                + " instead of the " + std::to_string (early)
                                                + " replies in the window");
}

void check_wrong_reply_fails (size_t workers)
{
    constexpr uint64_t replies = 100;
    requests_t requests (workers, [&] (const identity_t &id) {
        return echo (id, id.sequence == 50 ? "wrong" : requests.source.payload);
    });
    requests.source.open_window (far_end);
    requests.submit (replies);
    std::string reason;
    try {
        drive (
          requests.source, [&] (std::chrono::milliseconds) { requests.complete (replies); },
          ticks () + drain_limit);
    }
    catch (const std::exception &error) {
        reason = error.what ();
    }
    const auto &total = requests.source.total;
    require (reason == "invalid echo identity or payload" && total.failures == 1
               && total.completed == replies - 1,
             "a wrong reply ended with \"" + reason + "\", " + std::to_string (total.failures)
               + " failures and " + std::to_string (total.completed) + " completed");
}

// drive() ends the process at the drain limit, so it runs in a child.
void check_unfinished_reply_times_out (size_t workers)
{
    int output[2];
    require (pipe (output) == 0, "could not open a pipe");
    const auto child = fork ();
    require (child >= 0, "could not fork");
    if (child == 0) {
        alarm (20);
        dup2 (output[1], STDERR_FILENO);
        requests_t requests (workers, [&] (const identity_t &id) {
            while (workers && id.sequence == 1)
                std::this_thread::sleep_for (1ms);
            return echo (id, requests.source.payload);
        });
        requests.source.open_window (10'000'000);
        requests.submit (10);
        drive (
          requests.source,
          [&] (std::chrono::milliseconds) {
              // The submitting thread cannot be held up and look at the time: keep one reply back.
              if (workers || requests.held.size () > 1)
                  requests.complete (1);
          },
          requests.source.end + 200'000'000);
        std::_Exit (0);
    }
    close (output[1]);
    char buffer[256];
    std::string errors;
    for (ssize_t size; (size = read (output[0], buffer, sizeof buffer)) > 0;)
        errors.append (buffer, static_cast<size_t> (size));
    close (output[0]);
    int status = 0;
    waitpid (child, &status, 0);
    require (WIFEXITED (status) && WEXITSTATUS (status) == 1
               && errors == "comparison drain timed out\n",
             "an unfinished reply ended with status " + std::to_string (status) + ": " + errors);
}

// The runner itself as the source of a target whose every reply is wrong.
void check_process_fails (const std::string &runner, const std::string &handling)
{
    zlink::context_t context;
    zlink::router_socket_t router (context);
    router.options ().recv_timeout (50ms);
    router.bind ("tcp://127.0.0.1:*");
    const auto command = "echo START | timeout 20 '" + runner + "' request 64 4 1 1 5000 "
                         + router.options ().last_endpoint () + " run cell " + handling + " 2>&1";
    auto finished = std::async (std::launch::async, [&command] {
        auto *process = popen (command.c_str (), "r");
        std::string text;
        char buffer[4096];
        while (process && std::fgets (buffer, sizeof buffer, process))
            text += buffer;
        const int status = process ? pclose (process) : -1;
        return std::pair{text, WIFEXITED (status) ? WEXITSTATUS (status) : -1};
    });
    while (finished.wait_for (0ms) != std::future_status::ready) {
        zlink::received_t received;
        if (router.recv (received) != 0)
            continue;
        const bool barrier = body (received.first_part ()).starts_with ('!');
        auto reply = zlink::message_t::from (barrier ? "OK" : "{}");
        received.reply ().message (reply).submit ();
    }
    const auto [text, status] = finished.get ();
    require (status == 1 && text.find ("invalid field runId") != std::string::npos
               && text.find ("comparison request failures=") != std::string::npos,
             handling + " source exited with " + std::to_string (status) + ": " + text);
}
} // namespace

int main (int argc, char **argv)
{
    if (argc != 2) {
        std::cerr << "expected the comparison runner\n";
        return 2;
    }
    try {
        for (const size_t workers : {size_t{0}, test_workers}) {
            const auto check = [&] (const char *rule, const auto &body) {
                std::cout << name (workers) << ": " << rule << std::endl;
                body ();
            };
            check ("every reply once, on the right thread",
                   [&] { check_every_reply_once (workers); });
            check ("an unfinished reply reaches the drain limit",
                   [&] { check_unfinished_reply_times_out (workers); });
            check ("replies after the window", [&] { check_late_replies (workers); });
            check ("a wrong reply fails the measurement",
                   [&] { check_wrong_reply_fails (workers); });
            check ("a wrong reply ends the process",
                   [&] { check_process_fails (argv[1], name (workers)); });
        }
        std::cout << "count under contention" << std::endl;
        check_count_under_contention ();
        std::cout << "binding cpp comparison source tests passed\n";
        return 0;
    }
    catch (const std::exception &error) {
        std::cerr << "binding cpp comparison source tests failed: " << error.what () << '\n';
        return 1;
    }
}
