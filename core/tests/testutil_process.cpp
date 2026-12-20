/* SPDX-License-Identifier: MPL-2.0 */
#include "testutil.hpp"

#ifdef ZLINK_WITH_QUIC_SERVER
#ifdef _WIN32
#include <psapi.h>
#else
#include <dirent.h>
#include <fstream>
#include <poll.h>
#endif

namespace
{
void require_test_operation (bool condition_, const char *reason_)
{
    if (!condition_) {
        fprintf (stderr, "%s\n", reason_);
        exit (EXIT_FAILURE);
    }
}

#ifndef _WIN32
size_t proc_kib (const char *path_, const char *field_)
{
    std::ifstream in (path_);
    require_test_operation (in.is_open (), path_);
    for (std::string name, rest; in >> name; std::getline (in, rest)) {
        if (name == field_) {
            size_t value;
            require_test_operation (static_cast<bool> (in >> value), field_);
            return value;
        }
    }
    require_test_operation (false, field_);
    return 0;
}
#endif
}

size_t test_process_handle_count ()
{
#ifdef _WIN32
    DWORD count = 0;
    require_test_operation (GetProcessHandleCount (GetCurrentProcess (), &count) != 0,
                            "GetProcessHandleCount");
    return count;
#else
    DIR *directory = opendir ("/proc/self/fd");
    require_test_operation (directory != nullptr, "opendir /proc/self/fd");
    size_t count = 0;
    while (const auto *entry = readdir (directory)) {
        if (entry->d_name[0] != '.')
            ++count;
    }
    require_test_operation (closedir (directory) == 0, "closedir /proc/self/fd");
    return count - 1;
#endif
}

const char *test_process_handle_metric ()
{
#ifdef _WIN32
    return "Handles";
#else
    return "FDs";
#endif
}

size_t test_process_resident_kib ()
{
#ifdef _WIN32
    PROCESS_MEMORY_COUNTERS memory = {};
    memory.cb = sizeof memory;
    require_test_operation (GetProcessMemoryInfo (GetCurrentProcess (), &memory, sizeof memory) != 0,
                            "GetProcessMemoryInfo");
    return memory.WorkingSetSize / 1024;
#else
    return proc_kib ("/proc/self/smaps_rollup", "Rss:");
#endif
}

const char *test_process_resident_metric ()
{
#ifdef _WIN32
    return "WorkingSet_KiB";
#else
    return "RSS_KiB";
#endif
}

size_t test_process_peak_resident_kib ()
{
#ifdef _WIN32
    PROCESS_MEMORY_COUNTERS memory = {};
    memory.cb = sizeof memory;
    require_test_operation (GetProcessMemoryInfo (GetCurrentProcess (), &memory, sizeof memory) != 0,
                            "GetProcessMemoryInfo");
    return memory.PeakWorkingSetSize / 1024;
#else
    return proc_kib ("/proc/self/status", "VmHWM:");
#endif
}

const char *test_process_peak_resident_metric ()
{
#ifdef _WIN32
    return "PeakWorkingSet_KiB";
#else
    return "VmHWM_KiB";
#endif
}

size_t test_process_private_bytes ()
{
#ifdef _WIN32
    PROCESS_MEMORY_COUNTERS_EX memory = {};
    memory.cb = sizeof memory;
    require_test_operation (
      GetProcessMemoryInfo (
        GetCurrentProcess (),
        reinterpret_cast<PROCESS_MEMORY_COUNTERS *> (&memory),
        sizeof memory) != 0,
      "GetProcessMemoryInfo");
    return memory.PrivateUsage;
#else
    return proc_kib ("/proc/self/smaps_rollup", "Private_Dirty:") * 1024;
#endif
}

short test_socket_poll_events (fd_t fd_, int timeout_ms_)
{
    pollfd ready = {fd_, POLLIN, 0};
#ifdef _WIN32
    const int result = WSAPoll (&ready, 1, timeout_ms_);
    require_test_operation (result >= 0 || WSAGetLastError () == WSAEINTR, "WSAPoll");
#else
    const int result = poll (&ready, 1, timeout_ms_);
    require_test_operation (result >= 0 || errno == EINTR, "poll");
#endif
    // Callers decide which events matter: the bench continues on any event,
    // including hangup, and the Unity helper requires POLLIN.
    return result > 0 ? ready.revents : 0;
}
#endif
