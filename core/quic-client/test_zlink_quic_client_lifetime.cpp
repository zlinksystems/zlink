/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_quic_client.h"
#include "stream_quic_listener_fixture.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <climits>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <set>
#include <string>
#include <thread>

#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
#include "../tests/windows_handle_diagnostics.hpp"
#endif

#ifdef _WIN32
#include <tlhelp32.h>
#else
#include <dirent.h>
#include <poll.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace
{
constexpr unsigned workers = 6;
constexpr int wait_ms = 3000;
// The module reports the outcome of a connect attempt within its handshake
// deadline (zlink_quic_client.c HANDSHAKE_SECONDS = 30). Wait for that outcome,
// not for an arbitrary shorter time, so a slow sanitizer run is not a failure.
constexpr int connect_outcome_wait_ms = 35000;
constexpr std::array<uint8_t, 7> packet = {{0, 0, 0, 0, 0, 1, 42}};
using clock_type = std::chrono::steady_clock;

#ifndef _WIN32
unsigned directory_entries (const char *path_)
{
    DIR *directory = opendir (path_);
    TEST_ASSERT_NOT_NULL (directory);
    unsigned entries = 0;
    while (const auto *entry = readdir (directory))
        entries += strcmp (entry->d_name, ".") && strcmp (entry->d_name, "..");
    TEST_ASSERT_EQUAL_INT (0, closedir (directory));
    return entries;
}
#endif

void require (bool condition_, const char *operation_, int result_ = 0, int error_ = 0)
{
    if (!condition_) {
        fprintf (stderr, "%s: result=%d errno=%d\n", operation_, result_, error_);
        std::abort ();
    }
}

// Which rejections a live-handle call may return depends on the phase it
// overlapped. Both flags are read after the call returns: EFAULT is valid
// only once destroy has started (the handle may leave the registry before
// this call acquires it), ENOTCONN only once close is allowed or destroy has
// started (destroy closes an open connection).
struct phase_t
{
    const std::atomic<bool> *may_close = nullptr;
    const std::atomic<bool> *destroy_started = nullptr;
};

bool rejected (int result_, int error_, int invalid_, int disconnected_, const phase_t &phase_)
{
    const bool destroying = phase_.destroy_started && phase_.destroy_started->load ();
    const bool closing = destroying || (phase_.may_close && phase_.may_close->load ());
    return (destroying && result_ == invalid_ && error_ == EFAULT)
           || (closing && result_ == disconnected_ && error_ == ENOTCONN);
}

enum operation
{
    reliable,
    datagram,
    poll_packet,
    stats,
    close_client,
    operation_count
};

bool call (zlink_quic_client *handle_,
           operation op_,
           uint8_t channel_,
           std::atomic<unsigned> &disconnects_,
           bool stale_ = false,
           const phase_t &phase_ = {})
{
    errno = 0;
    switch (op_) {
        case reliable: {
            const int rc = zlink_quic_client_send (handle_, packet.data (), packet.size ());
            const int error = errno;
            require (stale_ ? rc == -1 && error == EFAULT
                            : rc == 0 || rc == ZLINK_QUIC_SEND_BUSY || rejected (rc, error, -1, -1, phase_),
                     "send", rc, error);
            return rc == 0;
        }
        case datagram: {
            const int rc =
              zlink_quic_client_send_unreliable (handle_, channel_, 1, 1, &packet.back (), 1);
            const int error = errno;
            require (stale_ ? rc == ZLINK_QUIC_SUBMIT_INVALID_HANDLE && error == EFAULT
                            : rc == ZLINK_QUIC_SUBMIT_OK
                                || rejected (rc, error, ZLINK_QUIC_SUBMIT_INVALID_HANDLE,
                                             ZLINK_QUIC_SUBMIT_NOT_CONNECTED, phase_),
                     "send_unreliable", rc, error);
            return rc == ZLINK_QUIC_SUBMIT_OK;
        }
        case poll_packet: {
            zlink_quic_packet_event events[8];
            const size_t n = zlink_quic_client_poll_packet (handle_, events, 8);
            const int error = errno;
            require (stale_ ? n == size_t (-1) && error == EFAULT
                            : n <= 8 || (n == size_t (-1) && rejected (-1, error, -1, 0, phase_)),
                     "poll_packet", static_cast<int> (n), error);
            for (size_t i = 0; i < n && n <= 8; ++i) {
                if (events[i].event.type == ZLINK_QUIC_DISCONNECTED) {
                    require (events[i].event.reason == ZLINK_QUIC_CLOSED_BY_APP,
                             "disconnect reason", events[i].event.reason);
                    require (disconnects_.fetch_add (1) == 0, "second DISCONNECTED");
                } else {
                    require (events[i].event.type == ZLINK_QUIC_MESSAGE, "unexpected event",
                             events[i].event.type);
                }
                zlink_quic_event_release (&events[i].event);
            }
            return false;
        }
        case stats: {
            zlink_quic_client_stats snapshot = {};
            snapshot.size = sizeof snapshot;
            const int rc = zlink_quic_client_get_stats (handle_, &snapshot);
            const int error = errno;
            require (stale_ ? rc == -1 && error == EFAULT
                            : rc == 0 || (rc == -1 && rejected (rc, error, -1, 0, phase_)),
                     "get_stats", rc, error);
            return false;
        }
        case close_client: {
            const int rc = zlink_quic_client_close (handle_);
            const int error = errno;
            require (stale_ ? rc == -1 && error == EFAULT
                            : rc == 0 || (rc == -1 && rejected (rc, error, -1, 0, phase_)),
                     "close", rc, error);
            return false;
        }
        case operation_count:
            std::abort ();
    }
    std::abort ();
}

void check_stale (zlink_quic_client *handle_)
{
    std::atomic<unsigned> disconnects{0};
    for (unsigned op = 0; op < operation_count; ++op)
        call (handle_, static_cast<operation> (op), 0, disconnects, true);
    zlink_quic_event event = {};
    errno = 0;
    const auto count = zlink_quic_client_poll (handle_, &event, 1);
    require (count == size_t (-1) && errno == EFAULT, "stale poll", count, errno);
    errno = 0;
    const int rc = zlink_quic_client_connect (handle_);
    require (rc == -1 && errno == EFAULT, "stale connect", rc, errno);
    zlink_quic_client_destroy (&handle_);
    require (!handle_, "stale destroy");
}

bool race (zlink_quic_client *handle_, std::mt19937 &schedule_)
{
    std::atomic<unsigned> ready{0}, warmed{0}, disconnects{0};
    std::atomic<bool> go{false}, may_close{false}, stop{false}, destroy_started{false};
    const phase_t phase{&may_close, &destroy_started};
    std::array<std::thread, workers> threads;
    std::array<bool, workers> sent_reliable{}, sent_datagram{};
    // Close-first trials keep the handle observable through DISCONNECTED.
    const bool close_first = schedule_ () % 2 == 0;
    const unsigned delay_us = schedule_ () % 200;
    for (unsigned i = 0; i < workers; ++i) {
        const auto seed = schedule_ ();
        threads[i] = std::thread ([&, i, seed] {
            std::mt19937 random (seed);
            ++ready;
            while (!go)
                std::this_thread::yield ();
            // Exercise all API families on a live connection before permitting close.
            const bool datagram_first = random () % 2 == 0;
            const auto first = datagram_first ? datagram : reliable;
            const auto second = datagram_first ? reliable : datagram;
            auto submit = [&] (operation op) {
                const bool ok = call (handle_, op, i, disconnects, false, phase);
                (op == reliable ? sent_reliable : sent_datagram)[i] = ok;
            };
            submit (first);
            submit (second);
            ++warmed;
            while (!stop) {
                const auto op = static_cast<operation> (random () % operation_count);
                if (op != close_client || may_close)
                    call (handle_, op, static_cast<uint8_t> (random ()), disconnects, false, phase);
                if (random () % 4 == 0)
                    std::this_thread::sleep_for (std::chrono::microseconds (20));
            }
        });
    }
    while (ready != workers)
        std::this_thread::yield ();
    go = true;
    while (warmed != workers)
        std::this_thread::yield ();
    require (
      std::any_of (sent_reliable.begin (), sent_reliable.end (), [] (bool ok) { return ok; }),
      "no live reliable send");
    require (
      std::any_of (sent_datagram.begin (), sent_datagram.end (), [] (bool ok) { return ok; }),
      "no live unreliable send");
    may_close = true;
    if (close_first) {
        const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
        while (!disconnects && clock_type::now () < deadline)
            std::this_thread::sleep_for (std::chrono::microseconds (100));
        require (disconnects == 1, "missing DISCONNECTED after close");
    } else if (delay_us != 0) {
        std::this_thread::sleep_for (std::chrono::microseconds (delay_us));
    }
    auto *owner = handle_;
    destroy_started = true;
    zlink_quic_client_destroy (&owner);
    require (!owner, "destroy did not clear owner");
    stop = true;
    for (auto &thread : threads)
        thread.join ();
    check_stale (handle_);
    return close_first;
}

void wait_connected (zlink_quic_client *handle_)
{
    const auto deadline = clock_type::now () + std::chrono::milliseconds (connect_outcome_wait_ms);
    do {
        zlink_quic_event event = {};
        const auto n = zlink_quic_client_poll (handle_, &event, 1);
        if (n == 1) {
            require (event.type == ZLINK_QUIC_CONNECTED, "connection failed", event.reason);
            zlink_quic_event_release (&event);
            return;
        }
        require (n == 0, "connect poll", n, errno);
        msleep (1);
    } while (clock_type::now () < deadline);
    require (false, "connect timed out");
}

struct core_listener_t
{
    tls_test_files_t certificates;
    void *context = nullptr, *server = nullptr, *monitor = nullptr;
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    bool handle_diagnostics = false;
#endif

    uint16_t open ()
    {
        certificates = make_tls_test_files ();
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        if (handle_diagnostics)
            print_windows_handle_types ("cert_created", test_process_handle_count ());
#endif
        open_stream_quic_test_listener (context, server, monitor, certificates, wait_ms);
        char endpoint[MAX_SOCKET_STRING];
        test_bind (server, "udp://127.0.0.1:*", endpoint, sizeof endpoint);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        if (handle_diagnostics)
            print_windows_handle_types ("listener_open", test_process_handle_count ());
#endif
        return static_cast<uint16_t> (atoi (strrchr (endpoint, ':') + 1));
    }

    void drain () const
    {
        zlink_monitor_event_t event = {};
        while (zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT)
               == ZLINK_RECV_OK) {
        }
        for (;;) {
            zlink_msg_t header, body;
            TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&header));
            TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init (&body));
            const zlink_routing_id_t *rid = nullptr;
            const auto result =
              zlink_stream_recv_packet (server, &rid, &header, &body, ZLINK_RECV_FLAGS_DONTWAIT);
            TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&header));
            TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_close (&body));
            if (result == ZLINK_RECV_NO_DATA)
                break;
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, result);
        }
    }

    void shutdown ()
    {
        TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (server));
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        if (handle_diagnostics)
            print_windows_handle_types ("listener_closed", test_process_handle_count ());
#endif
        cleanup_tls_test_files (certificates);
    }
};

#ifndef _WIN32
void run_core_listener ()
{
    core_listener_t listener;
    const auto port = listener.open ();
    printf ("S1 %u %s\n", port, listener.certificates.ca_cert.c_str ());
    fflush (stdout);
    // The driver closes stdin after its instrumented client process exits.
    pollfd parent = {STDIN_FILENO, POLLIN, 0};
    for (;;) {
        const int result = ::poll (&parent, 1, 2);
        if (result > 0)
            break;
        require (result == 0 || errno == EINTR, "listener poll", result, errno);
        listener.drain ();
    }
    listener.shutdown ();
}
#endif

uint32_t seed = 0x852e;
unsigned rounds = 1;
uint16_t external_port = 0;
const char *external_ca = nullptr;

#ifdef _WIN32
struct process_snapshot
{
    unsigned threads = 0;
    std::set<std::wstring> modules;
    DWORD thread_error = ERROR_SUCCESS;
    DWORD module_error = ERROR_SUCCESS;
};

process_snapshot snapshot_process ()
{
    process_snapshot result;
    const DWORD pid = GetCurrentProcessId ();
    const HANDLE snapshot = CreateToolhelp32Snapshot (TH32CS_SNAPTHREAD | TH32CS_SNAPMODULE, pid);
    if (snapshot == INVALID_HANDLE_VALUE) {
        result.thread_error = result.module_error = GetLastError ();
        return result;
    }

    THREADENTRY32 thread = {};
    thread.dwSize = sizeof thread;
    for (BOOL more = Thread32First (snapshot, &thread); more; more = Thread32Next (snapshot, &thread))
        result.threads += thread.th32OwnerProcessID == pid;
    const DWORD thread_end = GetLastError ();
    if (thread_end != ERROR_NO_MORE_FILES)
        result.thread_error = thread_end;

    MODULEENTRY32W module = {};
    module.dwSize = sizeof module;
    for (BOOL more = Module32FirstW (snapshot, &module); more; more = Module32NextW (snapshot, &module))
        result.modules.emplace (module.szExePath);
    const DWORD module_end = GetLastError ();
    if (module_end != ERROR_NO_MORE_FILES)
        result.module_error = module_end;

    CloseHandle (snapshot);
    return result;
}

void print_process_changes (const process_snapshot &before, const process_snapshot &after)
{
    if (before.thread_error || after.thread_error)
        printf ("thread snapshot errors before=%lu after=%lu\n", before.thread_error, after.thread_error);
    else
        printf ("threads=%u->%u\n", before.threads, after.threads);

    if (before.module_error || after.module_error) {
        printf ("module snapshot errors before=%lu after=%lu\n", before.module_error, after.module_error);
        return;
    }
    printf ("modules=%zu->%zu\n", before.modules.size (), after.modules.size ());
    for (const auto &module : after.modules)
        if (before.modules.count (module) == 0)
            printf ("module added: %ls\n", module.c_str ());
    for (const auto &module : before.modules)
        if (after.modules.count (module) == 0)
            printf ("module removed: %ls\n", module.c_str ());
}
#endif

void warm_thread_runtime ()
{
#ifdef _WIN32
    std::thread ([] {}).join ();
#else
    // TSan starts a process-wide helper on first pthread creation.
    long tid = 0;
    std::thread ([&] { tid = syscall (SYS_gettid); }).join ();
    const auto worker = "/proc/self/task/" + std::to_string (tid);
    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
    while (access (worker.c_str (), F_OK) == 0 && clock_type::now () < deadline)
        msleep (1);
    require (access (worker.c_str (), F_OK) == -1 && errno == ENOENT,
             "warmup thread still present");
#endif
}

#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
void print_handle_negative_control (const windows_handle_snapshot &baseline)
{
    const auto retained = CreateEventW (nullptr, FALSE, FALSE, nullptr);
    if (!retained) {
        printf ("handle_negative_control,CreateEventW_failed,%lu\n", GetLastError ());
        return;
    }
    const auto control =
      print_windows_handle_types ("negative_control_event_open", test_process_handle_count ());
    const auto closed = CloseHandle (retained);
    const auto after =
      print_windows_handle_types ("negative_control_event_closed", test_process_handle_count ());
    const bool detected = baseline.complete && control.complete && after.complete && closed
                          && control.total == baseline.total + 1
                          && control.events == baseline.events + 1 && after.total == baseline.total
                          && after.events == baseline.events;
    printf ("handle_negative_control,%s\n", detected ? "event_plus_one_detected" : "inconclusive");
}
#endif

void test_connected_lifetime ()
{
    warm_thread_runtime ();
#ifdef _WIN32
    const auto initial_process = snapshot_process ();
#endif
    const auto initial_handles = test_process_handle_count ();
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    const bool handle_diagnostics =
      !external_port && std::getenv ("ZLINK_QUIC_LIFETIME_HANDLE_DIAGNOSTICS");
    if (handle_diagnostics)
        print_windows_handle_types ("cold", initial_handles, windows_handle_detail::baseline);
#endif
#ifndef _WIN32
    const auto initial_tasks = directory_entries ("/proc/self/task");
#endif
    core_listener_t listener;
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    listener.handle_diagnostics = handle_diagnostics;
#endif
    const auto port = external_port ? external_port : listener.open ();
    const auto *ca = external_ca ? external_ca : listener.certificates.ca_cert.c_str ();
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    zlink_quic_client_config config = {sizeof config, "127.0.0.1", port, nullptr, ca};
    windows_handle_snapshot previous_fixture = {};
    if (handle_diagnostics) {
        auto *warmup = zlink_quic_client_create (&config);
        require (warmup, "warmup client create");
        print_windows_handle_types ("client_created", test_process_handle_count ());
        const int connected = zlink_quic_client_connect (warmup);
        require (connected == 0, "warmup client connect", connected);
        wait_connected (warmup);
        print_windows_handle_types ("client_connected", test_process_handle_count ());
        std::mt19937 warmup_schedule (seed);
        race (warmup, warmup_schedule);
        print_windows_handle_types ("client_destroyed", test_process_handle_count ());
        listener.shutdown ();
        previous_fixture = print_windows_handle_types (
          "first_fixture_closed", test_process_handle_count (), windows_handle_detail::retained);
    }
#else
    const zlink_quic_client_config config = {sizeof config, "127.0.0.1", port, nullptr, ca};
#endif
    std::set<zlink_quic_client *> retired;
    std::mt19937 schedule (seed);
    unsigned close_first = 0;
    zlink_quic_client *previous = nullptr;
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    for (unsigned round = 0; round < (handle_diagnostics ? 2 : rounds); ++round) {
        if (handle_diagnostics) {
            const auto measured_port = listener.open ();
            config = {sizeof config, "127.0.0.1", measured_port, nullptr,
                      listener.certificates.ca_cert.c_str ()};
        }
#else
    for (unsigned round = 0; round < rounds; ++round) {
#endif
        for (unsigned trial = 0; trial < 100; ++trial) {
            fprintf (stderr, "seed=%#x round=%u connection=%u\n", seed, round, trial);
            auto *handle = zlink_quic_client_create (&config);
            require (handle && retired.insert (handle).second, "reused handle");
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            if (handle_diagnostics && trial == 0)
                print_windows_handle_types ("client_created", test_process_handle_count ());
#endif
            if (previous)
                check_stale (previous);
            TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_connect (handle));
            wait_connected (handle);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            if (handle_diagnostics && trial == 0)
                print_windows_handle_types ("client_connected", test_process_handle_count ());
#endif
            uint8_t auth[6 + 2048] = {0, 0, 0, 0, 8, 0};
            const uint64_t attempt = static_cast<uint64_t> (round) * 100 + trial;
            memcpy (auth + 6, &attempt, sizeof attempt);
            TEST_ASSERT_EQUAL_INT (0, zlink_quic_client_send (handle, auth, sizeof auth));
            if (previous)
                check_stale (previous);
            close_first += race (handle, schedule);
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
            if (handle_diagnostics && trial == 0)
                print_windows_handle_types ("client_destroyed", test_process_handle_count ());
#endif
            previous = handle;

            if (!external_port)
                listener.drain ();
        }
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
        if (handle_diagnostics) {
            listener.shutdown ();
            const auto current = print_windows_handle_types (
              round == 0 ? "round_1_closed" : "round_2_closed", test_process_handle_count ());
            printf ("handle_round_delta,round=%u,delta=%lld\n", round + 1,
                    static_cast<long long> (current.total)
                      - static_cast<long long> (previous_fixture.total));
            previous_fixture = current;
        }
#endif
    }
#ifdef ZLINK_QUIC_V8_WINDOWS_DIAGNOSTICS
    if (handle_diagnostics) {
        if (std::getenv ("ZLINK_QUIC_LIFETIME_HANDLE_NEGATIVE_CONTROL"))
            print_handle_negative_control (previous_fixture);
        return;
    }
#endif
    if (!external_port)
        listener.shutdown ();

    printf ("seed=%#x connections=%zu close-first=%u destroy-overlap=%zu",
            seed, retired.size (), close_first, retired.size () - close_first);
    const auto deadline = clock_type::now () + std::chrono::milliseconds (wait_ms);
#ifdef _WIN32
    while (test_process_handle_count () > initial_handles && clock_type::now () < deadline)
        msleep (1);
#else
    while (directory_entries ("/proc/self/task") > initial_tasks && clock_type::now () < deadline)
        msleep (1);
    const auto final_tasks = directory_entries ("/proc/self/task");
#endif
    const auto final_handles = test_process_handle_count ();
    printf (" %s=%zu->%zu", test_process_handle_metric (), initial_handles, final_handles);
#ifndef _WIN32
    printf (" tasks=%u->%u", initial_tasks, final_tasks);
#endif
    puts ("");
#ifdef _WIN32
    if (final_handles != initial_handles)
        print_process_changes (initial_process, snapshot_process ());
#endif
    TEST_ASSERT_EQUAL_UINT64 (initial_handles, final_handles);
#ifndef _WIN32
    TEST_ASSERT_EQUAL_UINT (initial_tasks, final_tasks);
#endif
}
}

void setUp ()
{
}
void tearDown ()
{
}

int main (int argc, char **argv)
{
#ifndef _WIN32
    if (argc == 2 && strcmp (argv[1], "--listener") == 0) {
        setup_test_environment (30 * 60);
        UNITY_BEGIN ();
        RUN_TEST (run_core_listener);
        return UNITY_END ();
    }
#endif
    if (argc > 1)
        seed = static_cast<uint32_t> (strtoul (argv[1], nullptr, 0));
    if (argc > 2)
        rounds = static_cast<unsigned> (strtoul (argv[2], nullptr, 0));
    if (rounds == 0 || rounds > INT_MAX / 20 || (argc > 3 && argc != 5))
        return 2;
    if (argc == 5) {
        const auto port = strtoul (argv[3], nullptr, 10);
        if (port == 0 || port > UINT16_MAX)
            return 2;
        external_port = static_cast<uint16_t> (port);
        external_ca = argv[4];
    }
    setup_test_environment (std::max (60, static_cast<int> (rounds) * 20));
    UNITY_BEGIN ();
    RUN_TEST (test_connected_lifetime);
    return UNITY_END ();
}
