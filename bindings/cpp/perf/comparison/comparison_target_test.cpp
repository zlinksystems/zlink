/* SPDX-License-Identifier: MPL-2.0 */
// The rules the target keeps in both of its structures, observed over real sockets.
#include "comparison_target.hpp"

#include <sys/wait.h>

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <functional>
#include <future>
#include <iterator>
#include <map>

namespace
{
using namespace perf::comparison;
using namespace std::chrono_literals;
using handle_t = std::function<void (zlink::received_t &)>;

constexpr int payload_size = 64;
constexpr int streams = 8;
constexpr size_t test_workers = 4;
constexpr auto must_happen = 5s;        // the limit on something that has to happen
constexpr auto must_not_happen = 150ms; // how long to look for something that must not happen
constexpr auto run = "test-run";
constexpr auto cell = "binding-cpp-target";
const std::string payload = payload_pattern (payload_size);

// Every check is noexcept: a failure ends the process at once instead of joining threads that wait
// for a message or an answer that will not come.
void require (bool condition, const std::string &message)
{
    if (!condition)
        throw std::runtime_error (message);
}

zlink::message_t workload (std::string_view phase, int stream, uint64_t sequence)
{
    const identity_t id{run, cell, phase, stream, sequence};
    return zlink::message_t::from (stream_request_t (id, payload).serialize (id, 1));
}

// Counts the messages the receiving thread took from the socket.
template <typename TStructure> struct counted_t : TStructure
{
    std::atomic<size_t> &received;

    void hand_over ()
    {
        ++received;
        TStructure::hand_over ();
    }
};

struct client_t
{
    zlink::dealer_socket_t socket;

    client_t (zlink::context_t &context, const std::string &endpoint) : socket (context)
    {
        socket.connect (endpoint);
    }

    void send (std::string_view phase, int stream, uint64_t sequence)
    {
        auto message = workload (phase, stream, sequence);
        socket.send ().message (message).submit ();
    }

    void request (std::string_view phase, int stream, uint64_t sequence)
    {
        auto message = workload (phase, stream, sequence);
        const auto parts = socket.request ().message (message).timeout (must_happen).submit ();
        require (parts.size () == 1, "expected one reply part");
        identity_t{run, cell, phase, stream, sequence}.validate (parsed_t (body (parts.front ())),
                                                                 payload);
    }

    std::future<void> barrier (const std::string &command)
    {
        return std::async (std::launch::async, [this, command] {
            auto message = zlink::message_t::from (command);
            const auto parts =
              socket.request ().message (message).timeout (2 * must_happen).submit ();
            require (parts.size () == 1 && body (parts.front ()) == "OK", "barrier was rejected");
        });
    }

    void start ()
    {
        answered (barrier ("!start " + std::string (run) + " " + std::to_string (streams)));
    }

    static void answered (std::future<void> barrier)
    {
        require (barrier.wait_for (must_happen) == std::future_status::ready,
                 "the target did not answer a barrier whose messages were all finished");
        barrier.get ();
    }
};

// A target served on its own thread. `before` runs on the handling thread before each message.
struct running_target_t
{
    zlink::context_t context;
    zlink::router_socket_t router{context};
    target_t target;
    std::atomic<size_t> received{0};
    std::optional<client_t> client;
    std::future<json_t> result;

    running_target_t (const std::string &mode, size_t workers, handle_t before) :
        target (context, router, mode, payload_size, run, cell)
    {
        configure_hwm (context);
        router.bind ("tcp://127.0.0.1:*");
        client.emplace (context, router.options ().last_endpoint ());
        result = std::async (std::launch::async, [this, workers, before = std::move (before)] {
            const handle_t handle = [&] (zlink::received_t &envelope) {
                before (envelope);
                target.handle (envelope);
            };
            if (workers) {
                counted_t<workers_t<handle_t>> structure{{workers, handle}, received};
                return serve (target, router, structure);
            }
            counted_t<receive_thread_t<handle_t>> structure{receive_thread_t<handle_t> (handle),
                                                            received};
            return serve (target, router, structure);
        });
        client->start ();
    }
};

uint64_t field (const json_t &json, const char *key)
{
    return yyjson_mut_get_uint (yyjson_mut_obj_get (json.root, key));
}

// Workers finish at different speeds, so messages finish out of order.
void check_every_message_once (const std::string &mode, size_t workers) noexcept
{
    const uint64_t warmup = mode == "send" ? 4000 : 100;
    const uint64_t measured = warmup / 2;
    std::mutex mutex;
    std::map<std::thread::id, int> threads;
    std::map<std::string, int> handled;
    running_target_t running (mode, workers, [&] (zlink::received_t &envelope) {
        const parsed_t message (body (envelope.first_part ()));
        int thread;
        {
            std::lock_guard<std::mutex> lock (mutex);
            thread =
              threads.try_emplace (std::this_thread::get_id (), threads.size ()).first->second;
            ++handled[std::string (message.text ("correlationId"))];
        }
        if (thread)
            std::this_thread::sleep_for (thread * 20us);
    });
    const auto submit = [&] (std::string_view phase, uint64_t first, uint64_t count) {
        std::vector<std::future<void>> submitters;
        for (int stream = 0; stream < streams; ++stream)
            submitters.push_back (std::async (std::launch::async, [&, stream] {
                for (uint64_t sequence = first; sequence < first + count; ++sequence)
                    if (mode == "send")
                        running.client->send (phase, stream, sequence);
                    else
                        running.client->request (phase, stream, sequence);
            }));
        for (auto &submitter : submitters)
            submitter.get ();
    };
    const auto total = (warmup + measured) * streams;
    submit ("warmup", 1, warmup);
    client_t::answered (running.client->barrier ("!reset " + std::to_string (warmup * streams)));
    submit ("measured", warmup + 1, measured);
    client_t::answered (running.client->barrier ("!stop " + std::to_string (total)));

    const auto result = running.result.get ();
    require (field (result, "peerFramesTotal") == total, "the target total differs");
    require (field (result, "peerFramesReceived") == measured * streams,
             "the target measured count differs");
    require (handled.size () == total, "messages were lost");
    for (const auto &[identity, count] : handled)
        require (count == 1, identity + " was handled more than once");
    require (threads.size () == std::max<size_t> (workers, 1), "not every worker handled messages");
}

// Every worker finishes its message at the start of a microsecond, so they count at the same time.
void check_count_under_contention () noexcept
{
    constexpr uint64_t messages = 500'000;
    workers_t structure (test_workers, [] (zlink::received_t &) {
        const auto now = ticks () / 1000;
        while (ticks () / 1000 == now) {
        }
    });
    for (uint64_t i = 0; i < messages; ++i)
        structure.hand_over ();
    const auto finished = structure.finish ();
    require (finished == messages, "the workers counted " + std::to_string (finished) + " of "
                                     + std::to_string (messages) + " messages");
}

void check_barrier_waits_for_unfinished (size_t workers) noexcept
{
    std::promise<void> gate;
    const auto opened = gate.get_future ().share ();
    running_target_t running ("send", workers, [&] (zlink::received_t &envelope) {
        if (parsed_t (body (envelope.first_part ())).text ("sequence") == "1")
            opened.wait ();
    });
    for (uint64_t sequence = 1; sequence <= 3; ++sequence)
        running.client->send ("warmup", 0, sequence);
    auto reset = running.client->barrier ("!reset 3");
    require (reset.wait_for (must_not_happen) == std::future_status::timeout,
             "the target answered a barrier with an unfinished message");
    gate.set_value ();
    client_t::answered (std::move (reset));
    client_t::answered (running.client->barrier ("!stop 3"));
}

// A barrier can overtake the last messages: it stays open and they are still handled.
void check_missing_messages_hold_the_barrier (size_t workers) noexcept
{
    running_target_t running ("send", workers, [] (zlink::received_t &) {});
    running.client->send ("warmup", 0, 1);
    auto reset = running.client->barrier ("!reset 3");
    for (uint64_t sequence = 2; sequence <= 3; ++sequence) {
        require (reset.wait_for (must_not_happen) == std::future_status::timeout,
                 "the target answered a barrier with fewer messages than submitted");
        running.client->send ("warmup", 0, sequence);
    }
    client_t::answered (std::move (reset));
    client_t::answered (running.client->barrier ("!stop 3"));
}

void check_limit (size_t workers) noexcept
{
    const size_t limit = std::max<size_t> (workers * queue_limit_per_worker, 1);
    const size_t submitted = limit + 64;
    std::promise<void> gate;
    const auto opened = gate.get_future ().share ();
    running_target_t running ("send", workers, [&] (zlink::received_t &) { opened.wait (); });
    for (uint64_t sequence = 1; sequence <= submitted; ++sequence)
        running.client->send ("warmup", 0, sequence);
    const auto deadline = std::chrono::steady_clock::now () + must_happen;
    while (running.received < limit && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    std::this_thread::sleep_for (must_not_happen);
    const size_t received = running.received;
    require (received == limit, "received " + std::to_string (received)
                                  + " messages with an unfinished limit of "
                                  + std::to_string (limit));
    gate.set_value ();
    const auto total = std::to_string (submitted);
    client_t::answered (running.client->barrier ("!reset " + total));
    client_t::answered (running.client->barrier ("!stop " + total));
}

// The runner itself as a target, with its standard error in the same pipe as its output.
struct process_t
{
    FILE *output;

    process_t (const std::string &runner, const std::string &arguments) :
        output (popen (("exec timeout 10 '" + runner + "' " + arguments + " 2>&1").c_str (), "r"))
    {
        require (output, "could not start the runner");
    }

    std::string line ()
    {
        char buffer[4096];
        return std::fgets (buffer, sizeof buffer, output) ? buffer : "";
    }

    // The rest of the output and the exit code.
    std::pair<std::string, int> wait ()
    {
        std::string rest;
        for (auto next = line (); !next.empty (); next = line ())
            rest += next;
        const int status = pclose (output);
        return {rest, WIFEXITED (status) ? WEXITSTATUS (status) : -1};
    }
};

std::string target_arguments (const std::string &handling)
{
    return "send " + std::to_string (payload_size) + " " + run + " " + cell + " " + handling;
}

void check_process (const std::string &runner, const std::string &handling, size_t workers) noexcept
{
    const auto connect = [] (zlink::context_t &context, process_t &process) {
        const auto line = process.line ();
        return client_t (context, std::string (parsed_t (line).text ("endpoint")));
    };
    zlink::context_t context;
    {
        process_t process (runner, target_arguments (handling));
        auto client = connect (context, process);
        client.start ();
        client.send ("warmup", 0, 1);
        client_t::answered (client.barrier ("!reset 1"));
        client_t::answered (client.barrier ("!stop 1"));
        const auto [output, status] = process.wait ();
        require (status == 0, handling + " target failed: " + output);
        const parsed_t result (output);
        auto *limit = yyjson_obj_get (result.root, "targetQueueLimit");
        require (result.text ("targetHandling") == handling
                   && yyjson_get_uint (yyjson_obj_get (result.root, "targetWorkers")) == workers
                   && (workers ? yyjson_get_uint (limit) == workers * queue_limit_per_worker
                               : yyjson_is_null (limit)),
                 handling + " target reported another structure: " + output);
    }
    const auto check_failure = [&] (const char *reason, const auto &submit) {
        process_t process (runner, target_arguments (handling));
        auto client = connect (context, process);
        client.start ();
        [[maybe_unused]] const auto pending = submit (client);
        const auto [output, status] = process.wait ();
        require (status == 1 && output.find (reason) != std::string::npos,
                 handling + " target exited with " + std::to_string (status) + " instead of \""
                   + reason + "\": " + output);
    };
    check_failure ("invalid echo identity or payload", [] (client_t &client) {
        client.send ("another-phase", 0, 1);
        return 0;
    });
    check_failure ("target validated more operations than source submitted", [] (client_t &client) {
        client.send ("warmup", 0, 1);
        client.send ("warmup", 0, 2);
        return client.barrier ("!reset 1");
    });
}

void check_rejected_arguments (const std::string &runner) noexcept
{
    for (const auto &[handling, reason] : std::map<std::string, std::string>{
           {"", "and the handling"}, {"unknown", "unknown handling: unknown"}}) {
        const auto source = "send 64 1 1 1 5000 tcp://127.0.0.1:1 run cell " + handling;
        for (const auto &arguments : {target_arguments (handling), source}) {
            const auto [output, status] = process_t (runner, arguments).wait ();
            require (status == 1 && output.find (reason) != std::string::npos
                       && output.find ("loadedCoreFile") == std::string::npos,
                     "the runner accepted " + arguments + ": " + output);
        }
    }
}

void check_workers_follow_affinity () noexcept
{
    cpu_set_t before, one;
    require (sched_getaffinity (0, sizeof before, &before) == 0, "could not read the affinity");
    CPU_ZERO (&one);
    CPU_SET (sched_getcpu (), &one);
    require (sched_setaffinity (0, sizeof one, &one) == 0, "could not narrow the affinity");
    require (worker_count ("workers") == 1, "the worker count ignores the CPU affinity");
    require (sched_setaffinity (0, sizeof before, &before) == 0, "could not restore the affinity");
    require (worker_count ("receive-thread") == 0, "receive-thread has workers");
}
} // namespace

int main (int argc, char **argv)
{
    if (argc != 2) {
        std::cerr << "expected the comparison runner\n";
        return 2;
    }
    for (const size_t workers : {size_t{0}, test_workers}) {
        const std::string handling = workers ? "workers" : "receive-thread";
        const auto check = [&] (const char *name, const auto &body) {
            std::cout << handling << ": " << name << std::endl;
            body ();
        };
        check ("barrier waits for unfinished messages",
               [&] { check_barrier_waits_for_unfinished (workers); });
        check ("every sent message once", [&] { check_every_message_once ("send", workers); });
        check ("every request once", [&] { check_every_message_once ("request", workers); });
        check ("missing messages hold the barrier",
               [&] { check_missing_messages_hold_the_barrier (workers); });
        check ("limit on unfinished messages", [&] { check_limit (workers); });
        check ("process result and failures",
               [&] { check_process (argv[1], handling, worker_count (handling)); });
    }
    std::cout << "count under contention" << std::endl;
    check_count_under_contention ();
    std::cout << "arguments and worker count" << std::endl;
    check_rejected_arguments (argv[1]);
    check_workers_follow_affinity ();
    std::cout << "binding cpp comparison target tests passed\n";
}
