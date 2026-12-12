/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_quic_platform.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>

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

static quic_platform_mutex gate_mutex = QUIC_PLATFORM_MUTEX_INITIALIZER;
static quic_platform_cond gate_changed = QUIC_PLATFORM_COND_INITIALIZER;
static unsigned arrived;
static bool released;

static void *post_together(void *arg)
{
    const quic_platform_wake *wake = arg;
    quic_platform_mutex_lock(&gate_mutex);
    if (++arrived == PRODUCERS)
        quic_platform_cond_broadcast(&gate_changed);
    while (!released)
        quic_platform_cond_wait(&gate_changed, &gate_mutex);
    quic_platform_mutex_unlock(&gate_mutex);
    quic_platform_wake_post(*wake);
    return NULL;
}

static void test_coalescing(quic_platform_wake wake)
{
    quic_platform_thread threads[PRODUCERS];
    for (unsigned i = 0; i < PRODUCERS; ++i)
        CHECK(quic_platform_thread_create(&threads[i], post_together, &wake));

    quic_platform_mutex_lock(&gate_mutex);
    while (arrived != PRODUCERS)
        quic_platform_cond_wait(&gate_changed, &gate_mutex);
    released = true;
    quic_platform_cond_broadcast(&gate_changed);
    quic_platform_mutex_unlock(&gate_mutex);

    for (unsigned i = 0; i < PRODUCERS; ++i)
        quic_platform_thread_join(threads[i]);
    expect_wait(wake, 0, QUIC_PLATFORM_OK);
    quic_platform_wake_clear(wake);
    expect_wait(wake, 0, QUIC_PLATFORM_TIMEOUT);
}

static void test_saturated_wake(quic_platform_wake wake)
{
    /* Linux eventfd rejects further increments at this value. */
    uint64_t full = UINT64_MAX - 1;
    CHECK(write(wake, &full, sizeof(full)) == (ssize_t)sizeof(full));
    quic_platform_wake_post(wake);
    expect_wait(wake, 0, QUIC_PLATFORM_OK);
    quic_platform_wake_clear(wake);
    expect_wait(wake, 0, QUIC_PLATFORM_TIMEOUT);
}

static void test_udp_and_wake(quic_platform_wake wake)
{
    int peer = socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, IPPROTO_UDP);
    CHECK(peer >= 0);
    struct sockaddr_in remote = {.sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    socklen_t remote_len = sizeof(remote);
    CHECK(bind(peer, (struct sockaddr *)&remote, remote_len) == 0);
    CHECK(getsockname(peer, (struct sockaddr *)&remote, &remote_len) == 0);

    struct sockaddr_storage local;
    socklen_t local_len = sizeof(local);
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
    CHECK(sendto(peer, &packet, 1, 0, (struct sockaddr *)&local, local_len) == 1);
    quic_platform_wake_post(wake);
    CHECK(quic_platform_wait(wake, &udp, WAKE_WAIT_MS, &ready) == QUIC_PLATFORM_OK);
    CHECK(ready && udp.read_ready);
    quic_platform_wake_clear(wake);
    CHECK(quic_platform_udp_receive(client, &data, 1, &size) == QUIC_PLATFORM_OK);
    CHECK(size == 1 && data == packet);
    quic_platform_udp_close(client);
    CHECK(close(peer) == 0);
}

int main(void)
{
    quic_platform_wake wake = create_wake();
    expect_wait(wake, 0, QUIC_PLATFORM_TIMEOUT);
    test_wait_then_post(wake);

    quic_platform_wake_post(wake);
    expect_wait(wake, 0, QUIC_PLATFORM_OK);
    /* Readiness remains level-triggered until the consumer clears it. */
    expect_wait(wake, 0, QUIC_PLATFORM_OK);
    quic_platform_wake_clear(wake);

    test_coalescing(wake);
    test_saturated_wake(wake);
    test_udp_and_wake(wake);
    uint64_t started = quic_platform_monotonic_ns();
    expect_wait(wake, TIMEOUT_MS, QUIC_PLATFORM_TIMEOUT);
    CHECK(quic_platform_monotonic_ns() - started >= TIMEOUT_MS * UINT64_C(1000000));

    quic_platform_wake_destroy(wake);
    CHECK(fcntl(wake, F_GETFD) == -1 && errno == EBADF);
    return 0;
}
