/* SPDX-License-Identifier: MPL-2.0 */
#include "testutil.hpp"

#ifdef ZLINK_WITH_QUIC_SERVER
#ifndef _WIN32
#include <dirent.h>
#include <poll.h>
#endif
#ifdef _WIN32
#include <psapi.h>
#endif

namespace
{
void require_process_metric (bool condition_)
{
    if (!condition_)
        abort ();
}
}

std::vector<std::pair<int, int>> test_process_tcp_socket_buffers (uint16_t port_)
{
    std::vector<std::pair<int, int>> buffers;
#ifndef _WIN32
    DIR *directory = opendir ("/proc/self/fd");
    require_process_metric (directory != nullptr);
    while (const auto *entry = readdir (directory)) {
        char *end = nullptr;
        const long fd = strtol (entry->d_name, &end, 10);
        if (*end)
            continue;
        sockaddr_in local = {}, remote = {};
        socklen_t size = sizeof local;
        if (getsockname (fd, reinterpret_cast<sockaddr *> (&local), &size) != 0
            || local.sin_family != AF_INET || ntohs (local.sin_port) != port_)
            continue;
        size = sizeof remote;
        if (getpeername (fd, reinterpret_cast<sockaddr *> (&remote), &size) != 0)
            continue;
        int send_bytes = 0, receive_bytes = 0;
        size = sizeof send_bytes;
        require_process_metric (getsockopt (fd, SOL_SOCKET, SO_SNDBUF, &send_bytes, &size) == 0);
        size = sizeof receive_bytes;
        require_process_metric (getsockopt (fd, SOL_SOCKET, SO_RCVBUF, &receive_bytes, &size) == 0);
        buffers.emplace_back (send_bytes, receive_bytes);
    }
    require_process_metric (closedir (directory) == 0);
#else
    (void) port_;
#endif
    return buffers;
}

size_t test_process_handle_count ()
{
#ifdef _WIN32
    DWORD count = 0;
    require_process_metric (GetProcessHandleCount (GetCurrentProcess (), &count) != 0);
    return count;
#else
    DIR *directory = opendir ("/proc/self/fd");
    require_process_metric (directory != nullptr);
    size_t count = 0;
    while (const auto *entry = readdir (directory)) {
        if (entry->d_name[0] != '.')
            ++count;
    }
    require_process_metric (closedir (directory) == 0);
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
    require_process_metric (GetProcessMemoryInfo (GetCurrentProcess (), &memory, sizeof memory) != 0);
    return memory.WorkingSetSize / 1024;
#else
    FILE *file = fopen ("/proc/self/smaps_rollup", "r");
    if (!file)
        return 0;
    char line[128];
    size_t kib = 0;
    while (fgets (line, sizeof line, file)) {
        if (sscanf (line, "Rss: %zu kB", &kib) == 1)
            break;
    }
    fclose (file);
    return kib;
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
    require_process_metric (GetProcessMemoryInfo (GetCurrentProcess (), &memory, sizeof memory) != 0);
    return memory.PeakWorkingSetSize / 1024;
#else
    FILE *file = fopen ("/proc/self/status", "r");
    if (!file)
        return 0;
    char line[128];
    size_t kib = 0;
    while (fgets (line, sizeof line, file)) {
        if (sscanf (line, "VmHWM: %zu kB", &kib) == 1)
            break;
    }
    fclose (file);
    return kib;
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

// Unity-free: the QUIC bench links testutil-process without Unity.
bool test_socket_readable (fd_t fd_, int timeout_ms_)
{
    pollfd ready = {fd_, POLLIN, 0};
#ifdef _WIN32
    const int result = WSAPoll (&ready, 1, timeout_ms_);
#else
    const int result = poll (&ready, 1, timeout_ms_);
#endif
    return result > 0 && (ready.revents & POLLIN) != 0;
}
#endif
