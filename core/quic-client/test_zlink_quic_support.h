/* SPDX-License-Identifier: MPL-2.0 */
#ifndef TEST_ZLINK_QUIC_SUPPORT_H
#define TEST_ZLINK_QUIC_SUPPORT_H

#include "zlink_quic_platform.h"

#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

/* Iterations of each --race test, shared so the reported count stays one value. */
#define TEST_RACE_TRIALS 1000u

#ifndef ZLINK_QUIC_TEST_CA_FILE
#define ZLINK_QUIC_TEST_CA_FILE NULL
#endif

/* An invalid socket value distinct from the no-UDP sentinel. */
#ifdef _WIN32
#define TEST_BROKEN_SOCKET ((SOCKET)(UINTPTR_MAX - 1))
#else
#define TEST_BROKEN_SOCKET INT_MAX
#endif

#ifdef _WIN32
static inline quic_platform_wake test_invalid_wake(void)
{
    static struct quic_win_wake invalid = { .reader = TEST_BROKEN_SOCKET };
    return &invalid;
}

/* Make posting fail while keeping the reader valid and waitable. */
static inline void test_fail_wake_post(quic_platform_wake wake)
{
    if (shutdown(wake->writer, SD_SEND) != 0)
        abort();
    quic_platform_wake_post(wake);
}
#elif defined(ZLINK_QUIC_PLATFORM_IOS)
static inline quic_platform_wake test_invalid_wake(void)
{
    static struct quic_ios_wake invalid = {.reader = TEST_BROKEN_SOCKET};
    return &invalid;
}
#endif

/* Separates a late process start from a stall inside the case (#250). */
static inline void test_log_case_start(void)
{
    fprintf(stderr, "case start monotonic_ms=%llu\n",
            (unsigned long long)(quic_platform_monotonic_ns() / 1000000u));
    fflush(stderr);
}

static inline uint64_t test_deadline_ms(unsigned ms)
{
    return quic_platform_monotonic_ns() + ms * UINT64_C(1000000);
}

static inline bool test_wait_until(quic_platform_cond *cond, quic_platform_mutex *mutex,
                                   uint64_t deadline)
{
    const uint64_t now = quic_platform_monotonic_ns();
    if (now >= deadline)
        return false;
    const uint64_t remaining = deadline - now;
#ifdef _WIN32
    const DWORD ms = (DWORD)((remaining + 999999) / 1000000);
    if (SleepConditionVariableSRW(cond, mutex, ms, 0))
        return true;
    if (GetLastError() != ERROR_TIMEOUT)
        abort();
#else
    struct timespec time;
    clock_gettime(CLOCK_REALTIME, &time);
    const uint64_t ns = (uint64_t)time.tv_nsec + remaining;
    time.tv_sec += ns / UINT64_C(1000000000);
    time.tv_nsec = ns % UINT64_C(1000000000);
    const int result = pthread_cond_timedwait(cond, mutex, &time);
    if (result == 0)
        return true;
    if (result != ETIMEDOUT)
        abort();
#endif
    return false;
}

static inline void test_delay_us(unsigned us)
{
#ifdef _WIN32
    const uint64_t deadline = quic_platform_monotonic_ns() + us * UINT64_C(1000);
    while (quic_platform_monotonic_ns() < deadline)
        SwitchToThread();
#else
    const struct timespec delay = {.tv_nsec = us * 1000L};
    nanosleep(&delay, NULL);
#endif
}

static inline quic_platform_socket test_udp_peer(int family)
{
#ifdef _WIN32
    return quic_win_socket(family, SOCK_DGRAM, IPPROTO_UDP);
#elif defined(ZLINK_QUIC_PLATFORM_IOS)
    return socket(family, SOCK_DGRAM, IPPROTO_UDP);
#else
    return socket(family, SOCK_DGRAM | SOCK_CLOEXEC, IPPROTO_UDP);
#endif
}

static inline bool test_udp_peer_ready(quic_platform_socket peer, int timeout_ms)
{
#ifdef _WIN32
    WSAPOLLFD endpoint = {.fd = peer, .events = POLLRDNORM};
    return WSAPoll(&endpoint, 1, timeout_ms) == 1 && (endpoint.revents & POLLRDNORM);
#else
    struct pollfd endpoint = {.fd = peer, .events = POLLIN};
    return poll(&endpoint, 1, timeout_ms) == 1 && (endpoint.revents & POLLIN);
#endif
}

static inline int test_udp_peer_close(quic_platform_socket peer)
{
#ifdef _WIN32
    return closesocket(peer);
#else
    return close(peer);
#endif
}

#endif
