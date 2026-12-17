#include <cassert>
#include <cstdio>
#include <regex>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

namespace
{
std::string read_file (const std::filesystem::path &path)
{
    std::ifstream in (path);
    assert (in.good ());
    std::ostringstream out;
    out << in.rdbuf ();
    return out.str ();
}

void collect_files (const std::filesystem::path &dir, std::vector<std::filesystem::path> &out)
{
    for (const auto &entry : std::filesystem::recursive_directory_iterator (dir)) {
        if (!entry.is_regular_file ())
            continue;
        const auto ext = entry.path ().extension ().string ();
        if (ext == ".cpp" || ext == ".hpp" || ext == ".h")
            out.push_back (entry.path ());
    }
}

bool contains_aggregate_call (const std::string &body, const std::string &symbol)
{
    const std::string needle = symbol + " (";
    std::size_t pos = 0;
    while ((pos = body.find (needle, pos)) != std::string::npos) {
        if (body.compare (pos, symbol.size () + 6, symbol + "_part") != 0)
            return true;
        pos += needle.size ();
    }

    const std::string compact_needle = symbol + "(";
    pos = 0;
    while ((pos = body.find (compact_needle, pos)) != std::string::npos) {
        if (body.compare (pos, symbol.size () + 5, symbol + "_part") != 0)
            return true;
        pos += compact_needle.size ();
    }
    return false;
}

void assert_public_contract_includes_only (const std::filesystem::path &root)
{
    const std::vector<std::string> forbidden_include_fragments = {
      "<zlink.h>",  "\"zlink.h\"",       "Runtime/",
      "Native/",    "native_",           "_access.hpp",
      "detail.hpp", "socket_handle.hpp", "request_progress.hpp",
    };

    std::vector<std::filesystem::path> files;
    collect_files (root, files);
    for (const auto &file : files) {
        std::istringstream lines (read_file (file));
        std::string line;
        while (std::getline (lines, line)) {
            const auto first = line.find_first_not_of (" \t");
            if (first == std::string::npos || line.compare (first, 8, "#include") != 0)
                continue;
            for (const auto &fragment : forbidden_include_fragments)
                assert (line.find (fragment) == std::string::npos);
        }
    }
}
}

int main ()
{
    const std::filesystem::path this_file = __FILE__;
    const std::filesystem::path cpp_root = this_file.parent_path ().parent_path ().parent_path ();

    std::vector<std::filesystem::path> files;
    collect_files (cpp_root / "src" / "Runtime", files);

    // Only the blocking caller, an early record and a racing native close
    // may wait for their result. A coroutine promise selects the scheduler.
    collect_files (cpp_root / "include" / "zlink" / "Contracts" / "Messaging", files);
    const std::regex forbidden (
      R"(mutex|lock_guard|unique_lock|scoped_lock|condition_variable|(future|promise|latch|barrier|semaphore)\b|atomic_wait|atomic\s*<\s*std::shared_ptr)"
      R"(|(\.|->)(wait(_for|_until)?|join|park)\s*\(|this_thread::(sleep|yield)|pthread_(spin|rwlock|cond)|atomic_flag_wait|WaitForSingleObject)"
      R"(|LockSupport|awaitTurn|AwaitStateLane|GetAwaiter\(\).GetResult\(\)|\.Result\b|WaitOne|ResetEvent|Thread.Sleep|ConcurrentBag|Monitor.Wait|SemaphoreSlim|Task.Wait|Lazy<|(future|result)\w*\.get\s*\()");
    for (auto sample : {"std::mutex",
                        "std::unique_lock",
                        "std::lock_guard",
                        "std::scoped_lock",
                        "std::condition_variable",
                        "std::future<int>",
                        "std::promise<void>",
                        "std::latch",
                        "std::barrier",
                        "std::binary_semaphore",
                        "turn.wait (0)",
                        "turn->wait(0)",
                        "turn->wait_for (limit)",
                        "turn->wait_until (deadline)",
                        "std::atomic_wait (&turn, 0)",
                        "std::atomic<std::shared_ptr<int>>",
                        "std::this_thread::yield ()",
                        "this_thread::sleep_for (delay)",
                        "worker->join()",
                        "LockSupport.park",
                        "future.get ()",
                        "Task.Wait",
                        "AwaitStateLane",
                        "Lazy<",
                        "Thread.Sleep",
                        "WaitOne",
                        "ResetEvent",
                        "ConcurrentBag"})
        assert (std::regex_search (sample, forbidden));

    const auto poller_file = cpp_root / "src" / "Runtime" / "Eventing" / "poller.cpp";
    // Permit the one yield in poller_t::impl::yield_for_close. Only close and callers
    // awaiting that close's native destroy result may call it (busy-decision 12-17 01:45).
    const std::string close_signature = "    static void yield_for_close ()";
    const std::string close_yield = "std::this_thread::yield ()";
    for (const auto &file : files) {
        const auto path = file.generic_string ();
        if (path.find ("/Messaging/") == std::string::npos
            && path.find ("/Native/") == std::string::npos
            && path.find ("/Sockets/") == std::string::npos
            && path.find ("/poller") == std::string::npos)
            continue;
        std::istringstream lines (read_file (file));
        bool in_poller_impl = false;
        bool in_poller_close = false;
        bool allowed_close_yield = false;
        std::size_t line_number = 0;
        std::string line;
        while (std::getline (lines, line)) {
            ++line_number;
            if (file == poller_file && line == "struct poller_t::impl")
                in_poller_impl = true;
            if (line == "};")
                in_poller_impl = false;
            if (in_poller_impl && line == close_signature)
                in_poller_close = true;
            if (in_poller_close && line == "    }")
                in_poller_close = false;
            line = line.substr (0, line.find ("//"));
            const auto allow = [&] (const char *name, const std::string &expression) {
                const auto pos = line.find (expression);
                if (file.filename () == name && pos != std::string::npos)
                    line.erase (pos, expression.size ());
            };
            allow ("operation_contracts.hpp", "continuation_.promise ()");
            allow ("socket_handle.hpp", "_state.wait (state, std::memory_order_acquire)");
            allow ("completion_owner.cpp", "_phase.wait (joining)");
            allow ("completion_owner.cpp", "_result.wait (sleeping)");
            allow ("completion_owner.cpp", "slot->join ()");
            allow ("poller.cpp",
                   "_impl->wait (events_, capacity_, detail::native_poll_timeout_ms (timeout_))");
            const auto yield = line.find (close_yield);
            if (in_poller_close && !allowed_close_yield && yield != std::string::npos) {
                line.erase (yield, close_yield.size ());
                allowed_close_yield = true;
            }
            if (std::regex_search (line, forbidden)) {
                std::fprintf (stderr, "%s:%zu: %s\n", path.c_str (), line_number, line.c_str ());
                return 1;
            }
        }
    }
    std::string all;
    for (const auto &file : files)
        all += read_file (file) + "\n";

    const std::vector<std::string> removed_part_symbols = {
      "zlink_send_part",      "zlink_recv_part",        "zlink_publish_part",
      "zlink_subscribe_part", "zlink_router_recv_part", "zlink_request_part",
      "zlink_reply_part",     "zlink_xpub_recv_part",   "ZLINK_PART_",
      "zlink_part_flag_t",
    };
    for (const auto &symbol : removed_part_symbols)
        assert (all.find (symbol) == std::string::npos);

    const std::vector<std::string> required_whole_message_symbols = {
      "zlink_send",
      "zlink_send_rid",
      "zlink_request",
      "zlink_reply",
      "zlink_publish",
      "zlink_recv",
      "zlink_router_recv",
      "zlink_subscribe",
      "zlink_xpub_recv",
      "zlink_completion_recv",
      "zlink_completion_close",
      "zlink_stream_recv_packet",
      "submit_borrowed_message_array",
    };
    for (const auto &symbol : required_whole_message_symbols)
        assert (all.find (symbol) != std::string::npos);

    assert (contains_aggregate_call (all, "zlink_recv"));
    assert (contains_aggregate_call (all, "zlink_router_recv"));

    // Awaitable SEND treats WRITABLE as retry readiness. A normal admitted
    // SEND has no synthetic or native SEND completion in the binding path.
    assert (all.find ("ZLINK_COMPLETION_WRITABLE") != std::string::npos);
    assert (all.find ("ZLINK_COMPLETION_SEND") == std::string::npos);

    const std::string request_reply =
      read_file (cpp_root / "src" / "Runtime" / "Messaging" / "request_reply.cpp");
    const std::size_t blocking_terminal =
      request_reply.find ("request_submit_operation_t::submit ()");
    const std::size_t provisional =
      request_reply.find ("registration (*runtime->completion)", blocking_terminal);
    const std::size_t native_submit =
      request_reply.find ("submit_raw_request_state (", provisional);
    assert (blocking_terminal != std::string::npos && provisional != std::string::npos
            && native_submit != std::string::npos && provisional < native_submit);

    assert (all.find ("std::this_thread::sleep_for") == std::string::npos);

    const std::string completion_owner =
      read_file (cpp_root / "src" / "Runtime" / "Messaging" / "completion_owner.cpp");
    const std::string completion_owner_header =
      read_file (cpp_root / "src" / "Runtime" / "Messaging" / "completion_owner.hpp");
    assert (completion_owner.find ("ZLINK_RECV_NO_DATA") != std::string::npos);
    assert (completion_owner.find ("completion_guard_t guard") != std::string::npos);
    assert (completion_owner.find ("slot->join ()") != std::string::npos);
    assert (completion_owner.find ("registration_t::publish") != std::string::npos);
    assert (completion_owner.find ("std::thread") == std::string::npos);
    assert (completion_owner.find ("runtime_loop") == std::string::npos);
    assert (completion_owner.find ("zlink_poller_new") == std::string::npos);
    assert (completion_owner_header.find ("<thread>") == std::string::npos);
    assert (completion_owner_header.find ("_runtime_thread") == std::string::npos);
    assert (completion_owner.find ("ZLINK_RECV_FLAGS_NONE") != std::string::npos);
    assert (request_reply.find ("drain_inline (entry)", blocking_terminal) != std::string::npos);
    const std::size_t request_attempt =
      completion_owner.find ("submit_request_attempt (bool initial_)");
    const std::size_t request_refused = completion_owner.find ("if (!admitted)", request_attempt);
    const std::size_t request_snapshot =
      completion_owner.find ("own_async_send_parts", request_refused);
    assert (request_attempt != std::string::npos && request_refused != std::string::npos
            && request_snapshot != std::string::npos && request_refused < request_snapshot);

    // S1 reserves a reusable slot before submit. After warmup, each
    // immediate success allocates nothing (send_without_wait_token counts
    // allocations across two full passes over the registration buckets).
    const std::string send_operations =
      read_file (cpp_root / "src" / "Runtime" / "Messaging" / "send_operations.cpp");
    const std::size_t reserve_slot =
      send_operations.find ("registration.emplace (*runtime->completion)");
    const std::size_t send_submit =
      send_operations.find ("detail::submit_raw_send_state (*state_, submit_context,");
    const std::size_t send_bundle =
      send_operations.find ("std::make_shared<send_completion_bundle_t> (", send_submit);
    const std::size_t send_registration =
      send_operations.find ("registration->publish (entry)", send_bundle);
    const std::size_t send_admitted_result = send_operations.find (
      "static const auto ready = std::make_shared<detail::immediate_send_result_t> ()");
    assert (reserve_slot != std::string::npos && reserve_slot < send_submit
            && send_submit != std::string::npos && send_bundle != std::string::npos
            && send_registration != std::string::npos && send_admitted_result != std::string::npos
            && send_submit < send_admitted_result && send_admitted_result < send_bundle
            && send_bundle < send_registration);

    assert_public_contract_includes_only (cpp_root / "samples");
    return 0;
}
