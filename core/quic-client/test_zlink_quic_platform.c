/* SPDX-License-Identifier: MPL-2.0 */
#include "test_zlink_quic_support.h"

#ifndef _WIN32
#include <fcntl.h>
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "%s:%d: %s (errno=%d)\n", __FILE__, __LINE__, #expr, errno); \
    abort(); \
} } while (0)

enum { TIMEOUT_MS = 20, WAKE_WAIT_MS = 5000, PRODUCERS = 8 };

static quic_platform_wake create_wake(void)
{
    quic_platform_wake wake = quic_platform_wake_create();
    CHECK(wake != QUIC_PLATFORM_INVALID_WAKE);
    return wake;
}

static void expect_wait(quic_platform_wake wake, int timeout_ms, quic_platform_result expected)
{
    quic_platform_udp_wait udp = {.socket = QUIC_PLATFORM_INVALID_SOCKET};
    bool ready;
    CHECK(quic_platform_wait(wake, &udp, timeout_ms, &ready) == expected);
    CHECK(ready == (expected == QUIC_PLATFORM_OK));
    CHECK(!udp.read_ready);
}

typedef struct waiter {
    quic_platform_wake wake;
    quic_platform_wake entered;
    quic_platform_wake done;
} waiter;

static void *wait_for_post(void *arg)
{
    const waiter *test = arg;
    quic_platform_wake_post(test->entered);
    expect_wait(test->wake, WAKE_WAIT_MS, QUIC_PLATFORM_OK);
    quic_platform_wake_clear(test->wake);
    quic_platform_wake_post(test->done);
    return NULL;
}

static void test_wait_then_post(quic_platform_wake wake)
{
    waiter test = {.wake = wake, .entered = create_wake(), .done = create_wake()};
    quic_platform_thread thread;
    CHECK(quic_platform_thread_create(&thread, wait_for_post, &test));
    expect_wait(test.entered, WAKE_WAIT_MS, QUIC_PLATFORM_OK);
    expect_wait(test.done, TIMEOUT_MS, QUIC_PLATFORM_TIMEOUT);
    quic_platform_wake_post(wake);
    expect_wait(test.done, WAKE_WAIT_MS, QUIC_PLATFORM_OK);
    quic_platform_thread_join(thread);
    expect_wait(wake, 0, QUIC_PLATFORM_TIMEOUT);
    quic_platform_wake_destroy(test.done);
    quic_platform_wake_destroy(test.entered);
}

#ifdef _WIN32
static void *wait_for_fault(void *arg)
{
    const waiter *test = arg;
    quic_platform_wake_post(test->entered);
    expect_wait(test->wake, WAKE_WAIT_MS, QUIC_PLATFORM_FATAL);
    quic_platform_wake_post(test->done);
    return NULL;
}

static void test_failed_post(quic_platform_wake wake)
{
    waiter test = {.wake = wake, .entered = create_wake(), .done = create_wake()};
    quic_platform_thread thread;
    CHECK(quic_platform_thread_create(&thread, wait_for_fault, &test));
    expect_wait(test.entered, WAKE_WAIT_MS, QUIC_PLATFORM_OK);
    expect_wait(test.done, TIMEOUT_MS, QUIC_PLATFORM_TIMEOUT);
    test_fail_wake_post(wake);
    expect_wait(test.done, WAKE_WAIT_MS, QUIC_PLATFORM_OK);
    quic_platform_thread_join(thread);
    expect_wait(wake, 0, QUIC_PLATFORM_FATAL);
    quic_platform_wake_destroy(test.done);
    quic_platform_wake_destroy(test.entered);
}
#endif

static quic_platform_mutex gate_mutex = QUIC_PLATFORM_MUTEX_INITIALIZER;
static quic_platform_cond gate_changed = QUIC_PLATFORM_COND_INITIALIZER;
static unsigned arrived;
static bool released;
/* Set once the racing clear has returned; a post that starts after it must survive. */
static bool clear_done;
static bool late_post;

static void *post_together(void *arg)
{
    const quic_platform_wake *wake = arg;
    quic_platform_mutex_lock(&gate_mutex);
    if (++arrived == PRODUCERS)
        quic_platform_cond_broadcast(&gate_changed);
    while (!released)
        quic_platform_cond_wait(&gate_changed, &gate_mutex);
    const bool after_clear = clear_done;
    late_post |= after_clear;
    quic_platform_mutex_unlock(&gate_mutex);
    quic_platform_wake_post(*wake);
    return NULL;
}

static void test_coalescing(quic_platform_wake wake, bool clear_during_posts)
{
    quic_platform_thread threads[PRODUCERS];
    arrived = 0;
    released = false;
    clear_done = false;
    late_post = false;
    for (unsigned i = 0; i < PRODUCERS; ++i)
        CHECK(quic_platform_thread_create(&threads[i], post_together, &wake));

    quic_platform_mutex_lock(&gate_mutex);
    while (arrived != PRODUCERS)
        quic_platform_cond_wait(&gate_changed, &gate_mutex);
    released = true;
    quic_platform_cond_broadcast(&gate_changed);
    quic_platform_mutex_unlock(&gate_mutex);

    if (clear_during_posts) {
        expect_wait(wake, WAKE_WAIT_MS, QUIC_PLATFORM_OK);
        quic_platform_wake_clear(wake);
        quic_platform_mutex_lock(&gate_mutex);
        clear_done = true;
        quic_platform_mutex_unlock(&gate_mutex);
    }
    for (unsigned i = 0; i < PRODUCERS; ++i)
        quic_platform_thread_join(threads[i]);

    quic_platform_udp_wait udp = {.socket = QUIC_PLATFORM_INVALID_SOCKET};
    bool ready;
    const quic_platform_result result = quic_platform_wait(wake, &udp, 0, &ready);
    /* Posts that all landed before the clear may be consumed by it; a later one may not. */
    CHECK(result == QUIC_PLATFORM_OK ||
          (clear_during_posts && result == QUIC_PLATFORM_TIMEOUT && !late_post));
    CHECK(ready == (result == QUIC_PLATFORM_OK) && !udp.read_ready);
    if (ready)
        quic_platform_wake_clear(wake);
    expect_wait(wake, 0, QUIC_PLATFORM_TIMEOUT);
}

static void test_saturated_wake(quic_platform_wake wake)
{
#ifdef _WIN32
    char bytes[4096] = {0};
    int sent = 0;
    for (unsigned i = 0; i < 4096 && sent >= 0; ++i)
        sent = (int)send(wake->writer, bytes, sizeof(bytes), 0);
    CHECK(sent == SOCKET_ERROR && WSAGetLastError() == WSAEWOULDBLOCK);
#elif defined(ZLINK_QUIC_PLATFORM_IOS)
    char bytes[4096] = {0};
    ssize_t written;
    do {
        written = write(wake->writer, bytes, sizeof(bytes));
    } while (written > 0);
    CHECK(written == -1 && errno == EAGAIN);
    /* A PIPE_BUF-sized write can fail with space still available. */
    do {
        written = write(wake->writer, bytes, 1);
    } while (written == 1);
    CHECK(written == -1 && errno == EAGAIN);
#else
    const uint64_t capacity = UINT64_MAX - 1;
    const uint64_t signal = 1;
    CHECK(write(wake, &capacity, sizeof(capacity)) == (ssize_t)sizeof(capacity));
    CHECK(write(wake, &signal, sizeof(signal)) == -1 && errno == EAGAIN);
#endif
    quic_platform_wake_post(wake);
    expect_wait(wake, WAKE_WAIT_MS, QUIC_PLATFORM_OK);
    const uint64_t deadline = test_deadline_ms(WAKE_WAIT_MS);
    quic_platform_udp_wait udp = {.socket = QUIC_PLATFORM_INVALID_SOCKET};
    bool ready;
    quic_platform_result result;
    while ((result = quic_platform_wait(wake, &udp, TIMEOUT_MS, &ready)) == QUIC_PLATFORM_OK) {
        CHECK(ready && quic_platform_monotonic_ns() < deadline);
        quic_platform_wake_clear(wake);
    }
    CHECK(result == QUIC_PLATFORM_TIMEOUT && !ready);
}

static void test_udp_and_wake(quic_platform_wake wake)
{
    quic_platform_socket peer = test_udp_peer(AF_INET);
    CHECK(peer != QUIC_PLATFORM_INVALID_SOCKET);
    struct sockaddr_in remote = {.sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    quic_platform_socklen remote_len = sizeof(remote);
    CHECK(bind(peer, (struct sockaddr *)&remote, remote_len) == 0);
    CHECK(getsockname(peer, (struct sockaddr *)&remote, &remote_len) == 0);

    struct sockaddr_storage local;
    quic_platform_socklen local_len = sizeof(local);
    quic_platform_socket client = quic_platform_udp_open(
        AF_INET, (struct sockaddr *)&remote, remote_len, &local, &local_len);
    CHECK(client != QUIC_PLATFORM_INVALID_SOCKET);
    quic_platform_udp_wait udp = {.socket = client, .want_read = true};

    bool ready;
    CHECK(quic_platform_wait(wake, &udp, TIMEOUT_MS, &ready) == QUIC_PLATFORM_TIMEOUT);
    CHECK(!ready && !udp.read_ready);
    uint8_t data;
    size_t size;
    CHECK(quic_platform_udp_receive(client, &data, 1, &size) == QUIC_PLATFORM_WOULD_BLOCK);

    const uint8_t packet = 0x45;
    CHECK(sendto(peer, (const char *)&packet, 1, 0, (struct sockaddr *)&local, local_len) == 1);
    quic_platform_wake_post(wake);
    /* A posted wake makes wait return at once; loopback delivery of the packet
     * sent just before can still be in flight (iOS simulator run 49125913395).
     * Both must become ready within the same deadline. */
    const uint64_t both_deadline = test_deadline_ms(WAKE_WAIT_MS);
    bool saw_wake = false;
    do {
        CHECK(quic_platform_wait(wake, &udp, WAKE_WAIT_MS, &ready) == QUIC_PLATFORM_OK);
        if (ready) {
            saw_wake = true;
            quic_platform_wake_clear(wake);
        }
    } while (!udp.read_ready && quic_platform_monotonic_ns() < both_deadline);
    CHECK(saw_wake && udp.read_ready);
    CHECK(quic_platform_udp_receive(client, &data, 1, &size) == QUIC_PLATFORM_OK);
    CHECK(size == 1 && data == packet);

    /* Sending to the closed loopback port triggers ICMP Port Unreachable. */
    CHECK(test_udp_peer_close(peer) == 0);
    CHECK(quic_platform_udp_send(client, &packet, 1) == QUIC_PLATFORM_OK);
    const quic_platform_result result = quic_platform_wait(wake, &udp, WAKE_WAIT_MS, &ready);
    CHECK(!ready);
#if defined(_WIN32) || defined(ZLINK_QUIC_PLATFORM_IOS)
    /* Winsock and Darwin report the error as readability; receive returns it
     * (iOS simulator run 49115070148). */
    CHECK(result == QUIC_PLATFORM_OK && udp.read_ready);
    CHECK(quic_platform_udp_receive(client, &data, 1, &size) == QUIC_PLATFORM_FATAL);
    puts("PASS ICMP Port Unreachable: wait OK, read_ready, receive FATAL");
#else
    CHECK(result == QUIC_PLATFORM_FATAL && !udp.read_ready);
    puts("PASS ICMP Port Unreachable: wait FATAL, no readiness");
#endif
    quic_platform_udp_close(client);
}

/* A TIMEOUT result means the requested time has passed on the monotonic clock.
 * Short timeouts expose waits that end early because of timer resolution. */
static void test_timeout_not_early(quic_platform_wake wake)
{
    quic_platform_udp_wait udp = {.socket = QUIC_PLATFORM_INVALID_SOCKET};
    unsigned early = 0;
    for (unsigned trial = 0; trial < TEST_RACE_TRIALS; ++trial) {
        const int timeout_ms = 1 + (int)(trial % 16);
        bool ready;
        const uint64_t started = quic_platform_monotonic_ns();
        CHECK(quic_platform_wait(wake, &udp, timeout_ms, &ready) == QUIC_PLATFORM_TIMEOUT && !ready);
        if (quic_platform_monotonic_ns() - started < (uint64_t)timeout_ms * UINT64_C(1000000))
            ++early;
    }
    printf("timeout waits ending early: %u of %u\n", early, TEST_RACE_TRIALS);
    CHECK(early == 0);
}

int main(int argc, char **argv)
{
    test_log_case_start();
    quic_platform_wake wake = create_wake();
    if (argc == 2 && strcmp(argv[1], "--timeout") == 0) {
        test_timeout_not_early(wake);
        quic_platform_wake_destroy(wake);
        printf("PASS timeout waits last at least their timeout (%u trials)\n", TEST_RACE_TRIALS);
        return 0;
    }
    if (argc == 2 && strcmp(argv[1], "--race") == 0) {
        for (unsigned trial = 0; trial < TEST_RACE_TRIALS; ++trial)
            test_coalescing(wake, true);
        quic_platform_wake_destroy(wake);
        printf("PASS concurrent wake producers (%u trials)\n", TEST_RACE_TRIALS);
        return 0;
    }
    if (argc == 2 && strcmp(argv[1], "--fault") == 0) {
        quic_platform_udp_wait udp = {.socket = QUIC_PLATFORM_INVALID_SOCKET};
        bool ready;
#if defined(_WIN32) || defined(ZLINK_QUIC_PLATFORM_IOS)
        const quic_platform_wake invalid = test_invalid_wake();
#else
        const int invalid = dup(wake);
        CHECK(invalid >= 0 && close(invalid) == 0);
#endif
        const quic_platform_result result = quic_platform_wait(invalid, &udp, 0, &ready);
        printf("invalid wake wait result=%d (expected FATAL=%d)\n", result, QUIC_PLATFORM_FATAL);
        fflush(stdout);
        CHECK(result == QUIC_PLATFORM_FATAL && !ready && !udp.read_ready);
        udp.socket = TEST_BROKEN_SOCKET;
        udp.want_read = true;
        CHECK(quic_platform_wait(wake, &udp, 0, &ready) == QUIC_PLATFORM_FATAL);
        CHECK(!ready && !udp.read_ready);
#ifdef _WIN32
        test_failed_post(wake);
        puts("PASS invalid UDP wait and failed wake post with a pending waiter");
#elif defined(ZLINK_QUIC_PLATFORM_IOS)
        puts("PASS invalid pipe reader and invalid UDP wait");
#else
        puts("PASS closed eventfd duplicate and invalid UDP wait");
#endif
        quic_platform_wake_destroy(wake);
        return 0;
    }
    CHECK(argc == 1);
    expect_wait(wake, 0, QUIC_PLATFORM_TIMEOUT);
    test_wait_then_post(wake);

    quic_platform_wake_post(wake);
    expect_wait(wake, 0, QUIC_PLATFORM_OK);
    /* Readiness remains level-triggered until the consumer clears it. */
    expect_wait(wake, 0, QUIC_PLATFORM_OK);
    quic_platform_wake_clear(wake);

    test_coalescing(wake, false);
    test_saturated_wake(wake);
    test_udp_and_wake(wake);
    uint64_t started = quic_platform_monotonic_ns();
    expect_wait(wake, TIMEOUT_MS, QUIC_PLATFORM_TIMEOUT);
    CHECK(quic_platform_monotonic_ns() - started >= TIMEOUT_MS * UINT64_C(1000000));

#ifdef _WIN32
    SOCKET ends[] = {wake->reader, wake->writer};
    for (size_t i = 0; i < sizeof(ends) / sizeof(*ends); ++i) {
        DWORD flags;
        CHECK(GetHandleInformation((HANDLE)ends[i], &flags) && !(flags & HANDLE_FLAG_INHERIT));
    }
    CHECK(quic_platform_network_acquire());
    quic_platform_wake_destroy(wake);
    for (size_t i = 0; i < sizeof(ends) / sizeof(*ends); ++i) {
        int error, len = sizeof(error);
        CHECK(getsockopt(ends[i], SOL_SOCKET, SO_ERROR, (char *)&error, &len) == SOCKET_ERROR);
        CHECK(WSAGetLastError() == WSAENOTSOCK);
    }
    quic_platform_network_release();
#elif defined(ZLINK_QUIC_PLATFORM_IOS)
    const int ends[] = {wake->reader, wake->writer};
    for (size_t i = 0; i < sizeof(ends) / sizeof(*ends); ++i) {
        CHECK(fcntl(ends[i], F_GETFD) == FD_CLOEXEC);
        CHECK((fcntl(ends[i], F_GETFL) & O_NONBLOCK) != 0);
    }
    quic_platform_wake_destroy(wake);
    for (size_t i = 0; i < sizeof(ends) / sizeof(*ends); ++i)
        CHECK(fcntl(ends[i], F_GETFD) == -1 && errno == EBADF);
#else
    CHECK(fcntl(wake, F_GETFD) == FD_CLOEXEC);
    CHECK((fcntl(wake, F_GETFL) & O_NONBLOCK) != 0);
    quic_platform_wake_destroy(wake);
    CHECK(fcntl(wake, F_GETFD) == -1 && errno == EBADF);
#endif
    return 0;
}
