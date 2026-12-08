#ifndef PERF_COMMON_HPP
#define PERF_COMMON_HPP

#ifdef PERF_SINGLE_CORE_MISSING_COMPLETION_API
#error "C single perf requires the zlink Core completion record API (zlink_completion_recv and zlink_completion_close)."
#endif

#include "../../common/perf_infra.hpp"
#include "../../common/perf_tls_setup.hpp"

#include <chrono>
#include <vector>
#include <string>
#include <algorithm>
#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <cerrno>
#include <cstring>
#include <iostream>
#include <iomanip>
#include <new>
#include <fstream>
#include <climits>
#include <zlink.h>

#if !defined(_WIN32)
#include <arpa/inet.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <dlfcn.h>
#include <poll.h>
#else
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#endif

#ifndef ZLINK_POLLIN
#define ZLINK_POLLIN 1
#endif
#ifndef ZLINK_POLLOUT
#define ZLINK_POLLOUT 2
#endif
#ifndef ZLINK_POLLERR
#define ZLINK_POLLERR 4
#endif
#ifndef ZLINK_POLLPRI
#define ZLINK_POLLPRI 8
#endif

inline int perf_idle_wait_ms (long timeout_)
{
    if (timeout_ <= 0)
        return 0;

#if defined(_WIN32)
    // A positive Windows long always fits in DWORD. Casting DWORD(-1) to
    // long first would turn it into -1 on LLP64 and cause Sleep(INFINITE).
    const DWORD wait_ms = static_cast<DWORD> (timeout_);
    ::Sleep (wait_ms);
    return 0;
#else
    const int wait_ms =
      timeout_ > static_cast<long> (INT_MAX) ? INT_MAX : static_cast<int> (timeout_);
    int rc = 0;
    do {
        rc = ::poll (NULL, 0, wait_ms);
    } while (rc < 0 && errno == EINTR);
    return rc < 0 ? -1 : 0;
#endif
}

#include "bench_common_runtime.hpp"

#endif
