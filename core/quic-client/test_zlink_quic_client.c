/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_quic_client.h"
#include "test_zlink_quic_support.h"

#include <errno.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "%s:%d: %s (errno=%d)\n", __FILE__, __LINE__, #expr, errno); \
    abort(); \
} } while (0)

static const zlink_quic_client_config valid = {
    .size = sizeof(valid), .host = "127.0.0.1", .port = 1,
    .ca_file = ZLINK_QUIC_TEST_CA_FILE
};
/* A valid PACKET with an empty header and body, so a state check is not
 * mixed with an argument error whose precedence the contract leaves open. */
static const uint8_t empty_packet[6];

void zlink_quic_test_mark_connected(zlink_quic_client *client);
void zlink_quic_test_ack(zlink_quic_client *client, uint64_t offset, uint64_t len);
int zlink_quic_test_split_receive(zlink_quic_client *client, const uint8_t *wire, size_t len);

void zlink_quic_test_set_path(zlink_quic_client *client, size_t mtu, size_t dcid_size);
size_t zlink_quic_test_take_datagrams(zlink_quic_client *client, uint8_t *first, size_t max_size);
void zlink_quic_test_receive_datagrams(zlink_quic_client *client, const uint8_t *const *wire,
                                     const size_t *sizes, size_t count);

static _Thread_local bool fail_datagram_alloc;

void *zlink_quic_test_alloc_datagram(size_t size)
{
    return fail_datagram_alloc ? NULL : malloc(size);
}

static void expect_bad_config(const zlink_quic_client_config *config)
{
    errno = 0;
    CHECK(zlink_quic_client_create(config) == NULL);
    CHECK(errno == EINVAL);
}

static void test_input(void)
{
    zlink_quic_client_config config = valid;
    expect_bad_config(NULL);
    config.size--;
    expect_bad_config(&config);
    config = valid;
    config.host = NULL;
    expect_bad_config(&config);
    config.host = "";
    expect_bad_config(&config);
    config = valid;
    config.port = 0;
    expect_bad_config(&config);
    config = valid;
    config.server_name = "";
    expect_bad_config(&config);
    config = valid;
    config.ca_file = "";
    expect_bad_config(&config);
    if (QUIC_PLATFORM_REQUIRES_CA) {
        config.ca_file = NULL;
        expect_bad_config(&config);
    }

    struct {
        zlink_quic_client_config config;
        unsigned future_member;
    } extended = {valid, 0};
    extended.config.size = sizeof(extended);
    zlink_quic_client *client = zlink_quic_client_create(&extended.config);
    CHECK(client);
    errno = 0;
    CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == -1 && errno == ENOTCONN);
    CHECK(zlink_quic_client_poll_packet(client, NULL, 1) == (size_t)-1 && errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_connect(NULL) == -1 && errno == EFAULT);
    CHECK(zlink_quic_client_connect(client) == 0);
    zlink_quic_client_destroy(&client);
    CHECK(!client);
    zlink_quic_client_destroy(&client);
    zlink_quic_client_destroy(NULL);
}

static void check_invalid_handle(zlink_quic_client *stale)
{
    errno = 0;
    CHECK(zlink_quic_client_connect(stale) == -1 && errno == EFAULT);
    errno = 0;
    CHECK(zlink_quic_client_close(stale) == -1 && errno == EFAULT);
    errno = 0;
    CHECK(zlink_quic_client_poll(stale, NULL, 0) == (size_t)-1 && errno == EFAULT);
    errno = 0;
    CHECK(zlink_quic_client_poll_packet(stale, NULL, 0) == (size_t)-1 && errno == EFAULT);
    errno = 0;
    CHECK(zlink_quic_client_send(stale, empty_packet, sizeof(empty_packet)) == -1 && errno == EFAULT);
}

static void test_aba(void)
{
    zlink_quic_client *old = zlink_quic_client_create(&valid);
    CHECK(old);
    zlink_quic_client *stale = old;
    zlink_quic_client_destroy(&old);
    check_invalid_handle(stale);

    zlink_quic_client *next = zlink_quic_client_create(&valid);
    CHECK(next && next != stale);
    check_invalid_handle(stale);
    errno = 0;
    zlink_quic_client_destroy(&stale);
    CHECK(!stale && errno == EFAULT);
    CHECK(zlink_quic_client_poll(next, NULL, 0) == 0);
    zlink_quic_client_destroy(&next);
}

typedef struct test_barrier {
    quic_platform_mutex mutex;
    quic_platform_cond changed;
    bool arrived;
    bool generation;
} test_barrier;

#define TEST_BARRIER_INITIALIZER {QUIC_PLATFORM_MUTEX_INITIALIZER, QUIC_PLATFORM_COND_INITIALIZER}

static test_barrier call_acquired = TEST_BARRIER_INITIALIZER;
static test_barrier release_call = TEST_BARRIER_INITIALIZER;
static test_barrier destroy_waiting = TEST_BARRIER_INITIALIZER;
static test_barrier event_waiting = TEST_BARRIER_INITIALIZER;
static _Thread_local bool pause_event_wait;
/* Wakes whose predicate held. Waits run on other threads, so not thread-local. */
static atomic_uint event_wait_ready_wakes;
/* Set on a waiter thread: run one overlapping wait in the first ready wake. */
static _Thread_local zlink_quic_client *overlap_on_wake;
static _Thread_local int overlap_result;
static _Thread_local int overlap_errno;
static _Thread_local int pause_call;
static atomic_bool destroy_returned;
static quic_platform_mutex event_mutex = QUIC_PLATFORM_MUTEX_INITIALIZER;
static quic_platform_cond event_changed = QUIC_PLATFORM_COND_INITIALIZER;
static unsigned event_count;
static quic_platform_wake started_wake = QUIC_PLATFORM_INVALID_WAKE;
static bool observe_worker_wake;
static atomic_uint idle_waits;
static enum { WAKE_HEALTHY, WAKE_FAIL_IDLE, WAKE_FAIL_CONNECTING } wake_fault;
enum { WORKER_START_TIMEOUT_MS = 3000, IDLE_OBSERVATION_MS = 150 };

static quic_platform_wake fault_wait_handle(quic_platform_wake wake)
{
#ifdef _WIN32
    test_fail_wake_post(wake);
    return wake;
#elif defined(ZLINK_QUIC_PLATFORM_IOS)
    (void)wake;
    return test_invalid_wake();
#else
    /* Close a duplicate to inject POLLNVAL while keeping posts and teardown valid. */
    const int invalid = dup(wake);
    CHECK(invalid >= 0 && close(invalid) == 0);
    return invalid;
#endif
}

void zlink_quic_test_worker_started(quic_platform_wake wake)
{
    if (wake_fault == WAKE_FAIL_IDLE) {
        quic_platform_udp_wait udp = {.socket = QUIC_PLATFORM_INVALID_SOCKET};
        bool ready;
        CHECK(quic_platform_wait(fault_wait_handle(wake), &udp, 0, &ready) == QUIC_PLATFORM_FATAL);
    } else if (!observe_worker_wake) {
        return;
    }

    quic_platform_mutex_lock(&event_mutex);
    started_wake = wake;
    quic_platform_cond_broadcast(&event_changed);
    quic_platform_mutex_unlock(&event_mutex);
}

static quic_platform_wake wait_for_worker_wake(void)
{
    const uint64_t deadline = test_deadline_ms(WORKER_START_TIMEOUT_MS);
    quic_platform_mutex_lock(&event_mutex);
    while (started_wake == QUIC_PLATFORM_INVALID_WAKE)
        CHECK(test_wait_until(&event_changed, &event_mutex, deadline));
    const quic_platform_wake wake = started_wake;
    quic_platform_mutex_unlock(&event_mutex);
    return wake;
}

quic_platform_wake zlink_quic_test_before_wait(quic_platform_wake wake, bool has_udp)
{
    if (wake_fault == WAKE_FAIL_IDLE) {
        atomic_fetch_add(&idle_waits, 1);
#ifndef _WIN32
        return fault_wait_handle(wake);
#endif
    }
    if (wake_fault == WAKE_FAIL_CONNECTING && has_udp)
        return fault_wait_handle(wake);
    return wake;
}

static void test_idle_wake_fault(void)
{
    wake_fault = WAKE_FAIL_IDLE;
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    wait_for_worker_wake();

    const uint64_t started = quic_platform_monotonic_ns();
#ifdef _WIN32
    Sleep(IDLE_OBSERVATION_MS);
#else
    test_delay_us(IDLE_OBSERVATION_MS * 1000);
#endif
    const uint64_t elapsed = (quic_platform_monotonic_ns() - started) / 1000;
    const unsigned waits = atomic_load(&idle_waits);
    printf("idle wait calls=%u wall_us=%llu\n", waits, (unsigned long long)elapsed);
    fflush(stdout);
    zlink_quic_event event;
    CHECK(zlink_quic_client_poll(client, &event, 1) == 0);
    zlink_quic_client_destroy(&client);
    CHECK(!client && waits == 0);
}

void zlink_quic_test_event_published(void)
{
    quic_platform_mutex_lock(&event_mutex);
    ++event_count;
    quic_platform_cond_broadcast(&event_changed);
    quic_platform_mutex_unlock(&event_mutex);
}

static void wait_barrier(test_barrier *barrier)
{
    quic_platform_mutex_lock(&barrier->mutex);
    const bool generation = barrier->generation;
    if (barrier->arrived) {
        barrier->arrived = false;
        barrier->generation = !generation;
        quic_platform_cond_broadcast(&barrier->changed);
    } else {
        barrier->arrived = true;
        while (barrier->generation == generation)
            quic_platform_cond_wait(&barrier->changed, &barrier->mutex);
    }
    quic_platform_mutex_unlock(&barrier->mutex);
}

void zlink_quic_test_call_acquired(void)
{
    if (pause_call) {
        wait_barrier(&call_acquired);
        wait_barrier(&release_call);
    }
}

void zlink_quic_test_destroy_waiting(void)
{
    wait_barrier(&destroy_waiting);
}

void zlink_quic_test_event_wait(bool woke, bool ready)
{
    if (woke) {
        if (!ready)
            return;
        atomic_fetch_add(&event_wait_ready_wakes, 1);
        if (overlap_on_wake) {
            zlink_quic_client *client = overlap_on_wake;
            overlap_on_wake = NULL;
            errno = 0;
            overlap_result = zlink_quic_client_wait(client, 0);
            overlap_errno = errno;
        }
    } else if (pause_event_wait) {
        pause_event_wait = false;
        wait_barrier(&event_waiting);
    }
}

typedef struct event_wait_result {
    zlink_quic_client *client;
    uint32_t timeout_ms;
    bool overlap_on_wake;
    int result;
    int error;
    int overlap_result;
    int overlap_errno;
    uint64_t started;
    uint64_t elapsed;
} event_wait_result;

static void *wait_for_event(void *data)
{
    event_wait_result *wait = data;
    pause_event_wait = true;
    overlap_on_wake = wait->overlap_on_wake ? wait->client : NULL;
    overlap_result = 0;
    overlap_errno = 0;
    wait->started = quic_platform_monotonic_ns();
    wait->result = zlink_quic_client_wait(wait->client, wait->timeout_ms);
    wait->error = errno;
    wait->elapsed = quic_platform_monotonic_ns() - wait->started;
    wait->overlap_result = overlap_result;
    wait->overlap_errno = overlap_errno;
    return NULL;
}

static void *inflight_poll(void *client)
{
    pause_call = 1;
    CHECK(zlink_quic_client_poll(client, NULL, 0) == 0);
    return NULL;
}

static void *inflight_send(void *client)
{
    pause_call = 1;
    errno = 0;
    CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == -1 && errno == ENOTCONN);
    return NULL;
}

static void *inflight_send_unreliable(void *client)
{
    static const uint8_t header = 1;
    pause_call = 1;
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(client, 1, 0, 1, &header, 1)
          == ZLINK_QUIC_SUBMIT_NOT_CONNECTED && errno == ENOTCONN);
    return NULL;
}

static void *inflight_close(void *client)
{
    zlink_quic_test_mark_connected(client);
    pause_call = 1;
    CHECK(zlink_quic_client_close(client) == 0);
    return NULL;
}

static void *destroy_client(void *handle)
{
    zlink_quic_client_destroy(handle);
    atomic_store(&destroy_returned, 1);
    return NULL;
}

static void test_inflight_destroy(void *(*call)(void *))
{
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    zlink_quic_client *copy = client;
    quic_platform_thread caller, destroyer;
    atomic_store(&destroy_returned, 0);

    CHECK(quic_platform_thread_create(&caller, call, client));
    wait_barrier(&call_acquired);
    CHECK(quic_platform_thread_create(&destroyer, destroy_client, &client));
    wait_barrier(&destroy_waiting);
    check_invalid_handle(copy);
    CHECK(!atomic_load(&destroy_returned));
    wait_barrier(&release_call);

    quic_platform_thread_join(caller);
    quic_platform_thread_join(destroyer);
    CHECK(!client);
}

static void *advance_ack(void *client)
{
    wait_barrier(&call_acquired);
    zlink_quic_test_ack(client, 1024 * 1024 + 5, 1);
    wait_barrier(&release_call);
    return NULL;
}

static void test_send_budget(void)
{
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    zlink_quic_test_mark_connected(client);
    const size_t size = 1024 * 1024 + 6;
    uint8_t *wire = calloc(1, size);
    CHECK(wire);
    uint32_t body = htonl((uint32_t)(size - 6));
    memcpy(wire + 2, &body, sizeof(body));
    errno = 0;
    CHECK(zlink_quic_client_send(client, NULL, size) == -1 && errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_send(client, wire, 5) == -1 && errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_send(client, wire, size - 1) == -1 && errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_send(client, wire, size + 1) == -1 && errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_send(client, wire, SIZE_MAX) == -1 && errno == EINVAL);
    for (unsigned i = 0; i < 3; ++i)
        CHECK(zlink_quic_client_send(client, wire, size) == 0);
    errno = 0;
    CHECK(zlink_quic_client_send(client, wire, size) == ZLINK_QUIC_SEND_BUSY && errno == 0);
    zlink_quic_test_ack(client, 0, size - 1);
    CHECK(zlink_quic_client_send(client, wire, size) == ZLINK_QUIC_SEND_BUSY);

    quic_platform_thread acknowledger;
    CHECK(quic_platform_thread_create(&acknowledger, advance_ack, client));
    wait_barrier(&call_acquired);
    wait_barrier(&release_call);
    CHECK(zlink_quic_client_send(client, wire, size) == 0);
    quic_platform_thread_join(acknowledger);
    zlink_quic_test_ack(client, size, 3 * size);
    zlink_quic_client_destroy(&client);
    free(wire);
}

static void test_send_exact_budget(void)
{
    /* Pending bytes plus len equal to the 4,096,000-byte budget still fit. */
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    zlink_quic_test_mark_connected(client);
    const size_t first = 4096000 - 1000;
    const size_t second = 1000;
    uint8_t *wire = calloc(1, first);
    CHECK(wire);
    uint32_t body = htonl((uint32_t)(first - 6));
    memcpy(wire + 2, &body, sizeof(body));
    CHECK(zlink_quic_client_send(client, wire, first) == 0);
    body = htonl((uint32_t)(second - 6));
    memcpy(wire + 2, &body, sizeof(body));
    CHECK(zlink_quic_client_send(client, wire, second) == 0);
    errno = 0;
    CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == ZLINK_QUIC_SEND_BUSY && errno == 0);
    free(wire);
    zlink_quic_client_destroy(&client);
}

static void test_send_oversized_frame(void)
{
    /* No client frame size limit: a PACKET above the 4,096,000-byte budget is
     * accepted when nothing is pending, and the next send waits for room. */
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    zlink_quic_test_mark_connected(client);
    const size_t size = 5 * 1024 * 1024 + 6;
    uint8_t *wire = calloc(1, size);
    CHECK(wire);
    uint32_t body = htonl((uint32_t)(size - 6));
    memcpy(wire + 2, &body, sizeof(body));
    CHECK(zlink_quic_client_send(client, wire, size) == 0);
    errno = 0;
    CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == ZLINK_QUIC_SEND_BUSY && errno == 0);
    free(wire);
    zlink_quic_client_destroy(&client);
}

static void test_split_receive(void)
{
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    zlink_quic_test_mark_connected(client);
    const size_t sizes[] = {64 * 1024, 1024 * 1024};
    for (unsigned i = 0; i < sizeof(sizes) / sizeof(*sizes); ++i) {
        size_t size = sizes[i];
        uint8_t *wire = malloc(size + 6);
        CHECK(wire);
        const uint32_t body = htonl((uint32_t)size);
        memset(wire, 0, 2);
        memcpy(wire + 2, &body, sizeof(body));
        for (size_t j = 0; j < size; ++j)
            wire[j + 6] = (uint8_t)(j * 13 + j / 256);
        CHECK(zlink_quic_test_split_receive(client, wire, size + 6) == 0);
        zlink_quic_packet_event packet;
        memset(&packet, 0xff, sizeof(packet));
        CHECK(zlink_quic_client_poll_packet(client, &packet, 1) == 1);
        CHECK(packet.event.type == ZLINK_QUIC_MESSAGE && packet.event.len == size + 6);
        CHECK(packet.event.channel == 0 && packet.event.reason == 0 && !packet.event.denied);
        CHECK(!packet.info.sequence && !packet.info.binding_generation &&
              !packet.info.channel && !packet.info.unreliable);
        CHECK(memcmp(wire, packet.event.data, size + 6) == 0);
        zlink_quic_event_release(&packet.event);
        CHECK(!packet.event.data && !packet.event.len);
        CHECK(zlink_quic_client_poll(client, &packet.event, 1) == 0);
        free(wire);
    }
    zlink_quic_client_destroy(&client);
}

static void *release_event(void *event)
{
    zlink_quic_event_release(event);
    return NULL;
}

static void test_event_release_lifetime(void)
{
    observe_worker_wake = true;
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    const quic_platform_wake wake = wait_for_worker_wake();
    zlink_quic_test_mark_connected(client);
    CHECK(zlink_quic_test_split_receive(client, empty_packet, sizeof(empty_packet)) == 0);
    CHECK(zlink_quic_test_split_receive(client, empty_packet, sizeof(empty_packet)) == 0);

    zlink_quic_event event;
    zlink_quic_packet_event retained;
    CHECK(zlink_quic_client_poll(client, &event, 1) == 1);
    CHECK(zlink_quic_client_poll_packet(client, &retained, 1) == 1);
    CHECK(zlink_quic_client_wait(client, 0) == 0);
    CHECK(event.type == ZLINK_QUIC_MESSAGE && event.len == sizeof(empty_packet));

    /* The simulated connection leaves the worker idle, so it cannot drain the wake. */
    quic_platform_udp_wait udp = {.socket = QUIC_PLATFORM_INVALID_SOCKET};
    bool wake_ready;
    CHECK(quic_platform_wait(wake, &udp, 0, &wake_ready) == QUIC_PLATFORM_TIMEOUT);

    quic_platform_thread releaser;
    CHECK(quic_platform_thread_create(&releaser, release_event, &event));
    quic_platform_thread_join(releaser);
    CHECK(!event.data && !event.len);
    CHECK(quic_platform_wait(wake, &udp, 0, &wake_ready) == QUIC_PLATFORM_OK && wake_ready);
    zlink_quic_event_release(&event);
    CHECK(zlink_quic_client_wait(client, 0) == 0);

    zlink_quic_client_destroy(&client);
    observe_worker_wake = false;
    CHECK(!client);
    CHECK(retained.event.type == ZLINK_QUIC_MESSAGE && retained.event.len == sizeof(empty_packet));
    CHECK(memcmp(retained.event.data, empty_packet, sizeof(empty_packet)) == 0);
    zlink_quic_event_release(&retained.event);
    zlink_quic_event_release(&retained.event);
    CHECK(!retained.event.data && !retained.event.len);
}

static void test_event_wait(void)
{
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    CHECK(zlink_quic_client_wait(client, 0) == 0);

    atomic_store(&event_wait_ready_wakes, 0);
    const uint64_t deadline = test_deadline_ms(150);
    CHECK(zlink_quic_client_wait(client, 150) == 0);
    CHECK(quic_platform_monotonic_ns() >= deadline);
    CHECK(atomic_load(&event_wait_ready_wakes) == 0);

    zlink_quic_test_mark_connected(client);
    event_wait_result wait = {.client = client, .timeout_ms = UINT32_MAX};
    quic_platform_thread waiter;
    CHECK(quic_platform_thread_create(&waiter, wait_for_event, &wait));
    wait_barrier(&event_waiting);

    errno = 0;
    CHECK(zlink_quic_client_wait(client, 0) == -1 && errno == EBUSY);
    CHECK(zlink_quic_test_split_receive(client, empty_packet, sizeof(empty_packet)) == 0);
    quic_platform_thread_join(waiter);
    CHECK(wait.result == 1);

    /* Waiting leaves the event queued for another wait and for poll_packet. */
    CHECK(zlink_quic_client_wait(client, 0) == 1);
    CHECK(zlink_quic_client_wait(client, UINT32_MAX) == 1);
    zlink_quic_packet_event packet;
    CHECK(zlink_quic_client_poll_packet(client, &packet, 1) == 1);
    CHECK(packet.event.type == ZLINK_QUIC_MESSAGE);
    zlink_quic_event_release(&packet.event);
    CHECK(zlink_quic_client_wait(client, 0) == 0);
    zlink_quic_client_destroy(&client);
}

static void test_send_budget_wait(bool expect_wake)
{
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    zlink_quic_test_mark_connected(client);

    /* Fill the budget exactly so the next PACKET would be BUSY. */
    const size_t size = 4096000;
    uint8_t *wire = calloc(1, size);
    CHECK(wire);
    const uint32_t body = htonl((uint32_t)(size - sizeof(empty_packet)));
    memcpy(wire + 2, &body, sizeof(body));
    CHECK(zlink_quic_client_send(client, wire, size) == 0);
    free(wire);
    if (expect_wake)
        CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == ZLINK_QUIC_SEND_BUSY);

    atomic_store(&event_wait_ready_wakes, 0);
    event_wait_result wait = {.client = client, .timeout_ms = 1000};
    const uint64_t timeout_ns = (uint64_t)wait.timeout_ms * UINT64_C(1000000);
    quic_platform_thread waiter;
    CHECK(quic_platform_thread_create(&waiter, wait_for_event, &wait));
    wait_barrier(&event_waiting);
    zlink_quic_test_ack(client, 0, size);
    CHECK(quic_platform_monotonic_ns() - wait.started < timeout_ns);
    quic_platform_thread_join(waiter);

    CHECK(wait.result == 0);
    if (expect_wake) {
        CHECK(wait.elapsed < timeout_ns);
        CHECK(atomic_load(&event_wait_ready_wakes) == 1);
    } else {
        CHECK(wait.elapsed >= timeout_ns);
        CHECK(atomic_load(&event_wait_ready_wakes) == 0);
    }
    zlink_quic_event event;
    CHECK(zlink_quic_client_poll(client, &event, 1) == 0);
    CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == 0);
    zlink_quic_client_destroy(&client);
}

/* An ACK that restores the budget between BUSY and wait is not lost: the
 * next wait reports it at once, and only once. */
static void test_send_budget_before_wait(void)
{
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    zlink_quic_test_mark_connected(client);
    const size_t size = 4096000;
    uint8_t *wire = calloc(1, size);
    CHECK(wire);
    const uint32_t body = htonl((uint32_t)(size - sizeof(empty_packet)));
    memcpy(wire + 2, &body, sizeof(body));
    CHECK(zlink_quic_client_send(client, wire, size) == 0);
    free(wire);
    CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == ZLINK_QUIC_SEND_BUSY);
    zlink_quic_test_ack(client, 0, size);

    const uint64_t timeout_ns = UINT64_C(1000) * UINT64_C(1000000);
    const uint64_t started = quic_platform_monotonic_ns();
    CHECK(zlink_quic_client_wait(client, 1000) == 0);
    CHECK(quic_platform_monotonic_ns() - started < timeout_ns);
    /* Consumed: a second wait without a new BUSY times out. */
    const uint64_t again = quic_platform_monotonic_ns();
    CHECK(zlink_quic_client_wait(client, 20) == 0);
    CHECK(quic_platform_monotonic_ns() - again >= UINT64_C(20) * UINT64_C(1000000));
    zlink_quic_client_destroy(&client);
}

/* An overlapping wait that fails with EBUSY between the ACK's wake and the
 * waiter's predicate check must not consume the restored budget; otherwise
 * the waiter sleeps to its deadline (PM review #278). */
static void test_overlapped_wait_keeps_send_budget(void)
{
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    zlink_quic_test_mark_connected(client);
    const size_t size = 4096000;
    uint8_t *wire = calloc(1, size);
    CHECK(wire);
    const uint32_t body = htonl((uint32_t)(size - sizeof(empty_packet)));
    memcpy(wire + 2, &body, sizeof(body));
    CHECK(zlink_quic_client_send(client, wire, size) == 0);
    free(wire);
    CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == ZLINK_QUIC_SEND_BUSY);

    event_wait_result wait = {.client = client, .timeout_ms = 1000, .overlap_on_wake = true};
    const uint64_t timeout_ns = (uint64_t)wait.timeout_ms * UINT64_C(1000000);
    quic_platform_thread waiter;
    CHECK(quic_platform_thread_create(&waiter, wait_for_event, &wait));
    wait_barrier(&event_waiting);
    zlink_quic_test_ack(client, 0, size);
    quic_platform_thread_join(waiter);

    CHECK(wait.overlap_result == -1 && wait.overlap_errno == EBUSY);
    CHECK(wait.result == 0);
    CHECK(wait.elapsed < timeout_ns);
    CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == 0);
    zlink_quic_client_destroy(&client);
}

static void test_destroy_wakes_event_wait(void)
{
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    event_wait_result wait = {.client = client, .timeout_ms = UINT32_MAX};
    quic_platform_thread waiter, destroyer;
    atomic_store(&destroy_returned, 0);
    CHECK(quic_platform_thread_create(&waiter, wait_for_event, &wait));
    wait_barrier(&event_waiting);
    CHECK(quic_platform_thread_create(&destroyer, destroy_client, &client));
    wait_barrier(&destroy_waiting);

    quic_platform_thread_join(waiter);
    quic_platform_thread_join(destroyer);
    CHECK(wait.result == -1 && wait.error == EFAULT);
    CHECK(atomic_load(&destroy_returned));
    CHECK(!client);
    errno = 0;
    CHECK(zlink_quic_client_wait(wait.client, 0) == -1 && errno == EFAULT);
    errno = 0;
    CHECK(zlink_quic_client_wait(NULL, 0) == -1 && errno == EFAULT);
}

/* The peer socket receives the client's packets and never answers them. */
static zlink_quic_client *create_unanswered_client(quic_platform_socket *peer)
{
    CHECK(quic_platform_network_acquire());
    const quic_platform_socket fd = test_udp_peer(AF_INET);
    CHECK(fd != QUIC_PLATFORM_INVALID_SOCKET);
    struct sockaddr_in address = {.sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    CHECK(bind(fd, (struct sockaddr *)&address, sizeof(address)) == 0);
    quic_platform_socklen length = sizeof(address);
    CHECK(getsockname(fd, (struct sockaddr *)&address, &length) == 0);

    zlink_quic_client_config config = valid;
    config.port = ntohs(address.sin_port);
    zlink_quic_client *client = zlink_quic_client_create(&config);
    CHECK(client);
    *peer = fd;
    return client;
}

static void test_disconnect_once(bool break_wake, bool wait_for_close)
{
    quic_platform_socket fd;
    zlink_quic_client *client = create_unanswered_client(&fd);
    quic_platform_mutex_lock(&event_mutex);
    unsigned previous = event_count;
    quic_platform_mutex_unlock(&event_mutex);
    CHECK(zlink_quic_client_connect(client) == 0);
    /* Hold a silent endpoint open until the worker has sent a QUIC Initial. */
    CHECK(test_udp_peer_ready(fd, 3000));
    event_wait_result wait = {.client = client, .timeout_ms = UINT32_MAX};
    quic_platform_thread waiter;
    if (wait_for_close) {
        CHECK(quic_platform_thread_create(&waiter, wait_for_event, &wait));
        wait_barrier(&event_waiting);
    }
    if (!break_wake) {
        errno = 0;
        CHECK(zlink_quic_client_connect(client) == -1 && errno == EALREADY);
        errno = 0;
        CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == -1 && errno == ENOTCONN);
        CHECK(zlink_quic_client_close(client) == 0);
        CHECK(zlink_quic_client_close(client) == 0);
    }

    if (wait_for_close) {
        quic_platform_thread_join(waiter);
        CHECK(wait.result == 1);
    }
    const uint64_t deadline = test_deadline_ms(5000);
    quic_platform_mutex_lock(&event_mutex);
    while (previous == event_count)
        CHECK(test_wait_until(&event_changed, &event_mutex, deadline));
    quic_platform_mutex_unlock(&event_mutex);
    zlink_quic_event event;
    CHECK(zlink_quic_client_poll(client, &event, 1) == 1);
    CHECK(event.type == ZLINK_QUIC_DISCONNECTED);
    CHECK(event.reason == (break_wake ? ZLINK_QUIC_NETWORK_ERROR : ZLINK_QUIC_CLOSED_BY_APP));
    zlink_quic_event_release(&event);
    errno = 0;
    CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == -1 && errno == ENOTCONN);
    CHECK(zlink_quic_client_close(client) == 0);
    CHECK(zlink_quic_client_poll(client, &event, 1) == 0);
    zlink_quic_client_destroy(&client);
    CHECK(test_udp_peer_close(fd) == 0);
    quic_platform_network_release();
}

/* Returns the number of datagrams received before the peer stays quiet. */
static unsigned drain_peer(quic_platform_socket peer, int quiet_ms)
{
    unsigned count = 0;
    char packet[2048];
    for (; test_udp_peer_ready(peer, quiet_ms); ++count)
        CHECK(recv(peer, packet, sizeof(packet), 0) > 0);
    return count;
}

/* An attempt without a reply has a PTO of about 1 s (RFC 9002 initial RTT of 333 ms),
 * so its closing period is about 3 s. Half of that separates waiting for the period
 * from not waiting, and leaves 1.5 s for scheduling. */
enum { UNANSWERED_SHUTDOWN_LIMIT_MS = 1500 };

static void test_unanswered_shutdown(bool close_first, bool destroy)
{
    quic_platform_socket fd;
    zlink_quic_client *client = create_unanswered_client(&fd);
    CHECK(zlink_quic_client_connect(client) == 0);
    CHECK(test_udp_peer_ready(fd, 3000));
    CHECK(drain_peer(fd, 100) > 0);

    const uint64_t started = quic_platform_monotonic_ns();
    if (close_first)
        CHECK(zlink_quic_client_close(client) == 0);
    if (destroy)
        zlink_quic_client_destroy(&client);
    else
        CHECK(zlink_quic_client_wait(client, 5000) == 1);
    const unsigned elapsed_ms =
        (unsigned)((quic_platform_monotonic_ns() - started) / UINT64_C(1000000));
    printf("unanswered close=%d destroy=%d elapsed_ms=%u\n", close_first, destroy, elapsed_ms);
    CHECK(elapsed_ms < UNANSWERED_SHUTDOWN_LIMIT_MS);
    /* The first probe is due only after 1 s, so this is CONNECTION_CLOSE. */
    CHECK(drain_peer(fd, 100) > 0);

    if (!destroy) {
        zlink_quic_event event;
        CHECK(zlink_quic_client_poll(client, &event, 1) == 1);
        CHECK(event.type == ZLINK_QUIC_DISCONNECTED && event.reason == ZLINK_QUIC_CLOSED_BY_APP);
        zlink_quic_event_release(&event);
        CHECK(zlink_quic_client_wait(client, 0) == 0);
        zlink_quic_client_destroy(&client);
    }
    CHECK(test_udp_peer_close(fd) == 0);
    quic_platform_network_release();
}

static zlink_quic_client_stats get_stats(zlink_quic_client *client)
{
    zlink_quic_client_stats stats = {.size = sizeof(stats)};
    CHECK(zlink_quic_client_get_stats(client, &stats) == 0);
    CHECK(stats.size == sizeof(stats));
    return stats;
}

static void test_unreliable_submit(void)
{
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    uint8_t body[891];
    memset(body, 0xab, sizeof(body));

    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(NULL, 255, 9, 1, body, 1)
          == ZLINK_QUIC_SUBMIT_INVALID_HANDLE && errno == EFAULT);
    CHECK(zlink_quic_client_send_unreliable(client, 255, 9, 1, body, 1)
          == ZLINK_QUIC_SUBMIT_NOT_CONNECTED && errno == ENOTCONN);

    zlink_quic_test_mark_connected(client);
    zlink_quic_test_set_path(client, 1200, 16);
    CHECK(zlink_quic_client_send_unreliable(client, 255, 9, 1, NULL, 1)
          == ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT && errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(client, 255, 9, 0, body, 1)
          == ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT && errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(client, 255, 9, 2, body, 1)
          == ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT && errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(client, 255, 9, 1, body, 0)
          == ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT && errno == EINVAL);
    CHECK(zlink_quic_client_send_unreliable(client, 255, 9, 1, body, 891)
          == ZLINK_QUIC_SUBMIT_MESSAGE_TOO_LARGE && errno == EMSGSIZE);

    errno = EDOM;
    CHECK(zlink_quic_client_send_unreliable(client, 255, 9, 1, body, 890)
          == ZLINK_QUIC_SUBMIT_OK && errno == EDOM);
    body[0] = 0xcd;
    CHECK(zlink_quic_client_send_unreliable(client, 255, 0x1234, 1, body, 1)
          == ZLINK_QUIC_SUBMIT_OK && errno == EDOM);
    fail_datagram_alloc = true;
    CHECK(zlink_quic_client_send_unreliable(client, 255, 9, 1, body, 1)
          == ZLINK_QUIC_SUBMIT_OUT_OF_MEMORY && errno == ENOMEM);
    fail_datagram_alloc = false;

    const uint8_t newest[] = {1, 255, 0, 0, 0, 1, 0x12, 0x34, 0, 1, 0xcd};
    uint8_t wire[sizeof(newest)] = {0};
    CHECK(zlink_quic_test_take_datagrams(client, wire, sizeof(wire)) == 1);
    CHECK(memcmp(wire, newest, sizeof(wire)) == 0);
    CHECK(zlink_quic_test_take_datagrams(client, wire, sizeof(wire)) == 0);

    /* This path leaves 74 DATAGRAM bytes including the 10-byte wire prefix. */
    zlink_quic_test_set_path(client, 114, 16);
    CHECK(zlink_quic_client_send_unreliable(client, 0, 9, 1, body, 64)
          == ZLINK_QUIC_SUBMIT_OK);
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(client, 0, 9, 1, body, 65)
          == ZLINK_QUIC_SUBMIT_MESSAGE_TOO_LARGE && errno == EMSGSIZE);
    zlink_quic_test_set_path(client, 20, 16);
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(client, 20, 9, 1, body, 1)
          == ZLINK_QUIC_SUBMIT_MESSAGE_TOO_LARGE && errno == EMSGSIZE);

    zlink_quic_client_stats stats = get_stats(client);
    CHECK(stats.unreliable_queued == 3 && stats.datagram_accepted == 0
          && stats.unreliable_dropped == 0 && stats.udp_sent == 0);
    struct {
        zlink_quic_client_stats stats;
        size_t extension;
    } extended = {.stats.size = sizeof(extended), .extension = 123};
    errno = EDOM;
    CHECK(zlink_quic_client_get_stats(client, &extended.stats) == 0 && errno == EDOM);
    CHECK(extended.stats.size == sizeof(stats) && extended.extension == 123);
    stats.size = sizeof(stats.size);
    CHECK(zlink_quic_client_get_stats(client, &stats) == -1 && errno == EINVAL);
    errno = 0;
    CHECK(zlink_quic_client_get_stats(client, NULL) == -1 && errno == EINVAL);
    zlink_quic_client *retired = client;
    zlink_quic_client_destroy(&client);
    stats.size = sizeof(stats);
    errno = 0;
    CHECK(zlink_quic_client_get_stats(retired, &stats) == -1 && errno == EFAULT);
    errno = 0;
    CHECK(zlink_quic_client_send_unreliable(retired, 0, 9, 1, body, 1)
          == ZLINK_QUIC_SUBMIT_INVALID_HANDLE && errno == EFAULT);
}

static void test_unreliable_receive(void)
{
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    zlink_quic_test_mark_connected(client);
    const uint8_t first[] = {1, 255, 0xff, 0xff, 0xff, 0xff, 0xab, 0xcd, 0, 1, 7, 8};
    const uint8_t old[] = {1, 255, 0xff, 0xff, 0xff, 0xfe, 0, 0, 0, 1, 7, 8};
    const uint8_t wrapped[] = {1, 255, 0, 0, 0, 0, 0xab, 0xcd, 0, 1, 7, 8};
    const uint8_t ambiguous[] = {1, 255, 0x80, 0, 0, 0, 0, 0, 0, 1, 7, 8};
    const uint8_t other[] = {1, 23, 0xff, 0xff, 0xff, 0xfe, 0, 0, 0, 1, 7, 8};
    const uint8_t invalid_version[] = {2, 255, 0, 0, 0, 1, 0, 0, 0, 1, 7, 8};
    const uint8_t invalid_length[] = {1, 255, 0, 0, 0, 1, 0, 0, 0, 3, 7, 8};
    const uint8_t no_header[] = {1, 255, 0, 0, 0, 1, 0, 0, 0, 0, 7, 8};
    const uint8_t oversize[901] = {1, 255, 0, 0, 0, 1, 0, 0, 0, 1, 7, 8};
    const uint8_t *wire[] = {first, first, old, wrapped, ambiguous, other, first, invalid_version,
                             invalid_length, no_header, oversize};
    const size_t sizes[] = {sizeof(first), sizeof(first), sizeof(old), sizeof(wrapped),
                            sizeof(ambiguous), sizeof(other), 9, sizeof(invalid_version),
                            sizeof(invalid_length), sizeof(no_header), sizeof(oversize)};
    zlink_quic_test_receive_datagrams(client, wire, sizes, sizeof(sizes) / sizeof(*sizes));
    zlink_quic_packet_event packets[2];
    CHECK(zlink_quic_client_poll_packet(client, packets, 2) == 2);
    const uint32_t sequences[] = {UINT32_MAX, 0};
    const uint8_t expected[] = {0, 1, 0, 0, 0, 1, 7, 8};
    for (size_t i = 0; i < 2; ++i) {
        CHECK(packets[i].event.type == ZLINK_QUIC_MESSAGE && packets[i].event.channel == 1);
        CHECK(packets[i].event.len == sizeof(expected));
        CHECK(memcmp(packets[i].event.data, expected, sizeof(expected)) == 0);
        CHECK(packets[i].info.sequence == sequences[i] && packets[i].info.binding_generation == 0xabcd);
        CHECK(packets[i].info.channel == 255 && packets[i].info.unreliable == 1);
        zlink_quic_event_release(&packets[i].event);
    }
    CHECK(zlink_quic_test_split_receive(client, empty_packet, sizeof(empty_packet)) == 0);
    zlink_quic_event event;
    CHECK(zlink_quic_client_poll(client, &event, 1) == 1);
    CHECK(event.type == ZLINK_QUIC_MESSAGE && event.channel == 0);
    CHECK(event.len == sizeof(empty_packet));
    zlink_quic_event_release(&event);
    CHECK(zlink_quic_client_poll_packet(client, packets, 2) == 0);
    const zlink_quic_receive_drops drops = get_stats(client).receive_drops;
    CHECK(drops.stale_sequence == 3 && drops.invalid_frame == 4 && drops.oversized_frame == 1
          && drops.discarded_by_legacy_poll == 1);
    zlink_quic_client_destroy(&client);
}

static void test_unreliable_receive_queue_full(void)
{
    /* §5.1 (8): the 4,096-slot unreliable event queue drops and counts the
     * next DATAGRAM while the app has not polled. */
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    zlink_quic_test_mark_connected(client);
    enum { SLOTS = 4096, TOTAL = SLOTS + 1 };
    static uint8_t frames[TOTAL][12];
    static const uint8_t *wire[TOTAL];
    static size_t sizes[TOTAL];
    for (uint32_t i = 0; i < TOTAL; ++i) {
        const uint8_t frame[12] = {1, 7, (uint8_t)(i >> 24), (uint8_t)(i >> 16), (uint8_t)(i >> 8),
                                   (uint8_t)i, 0, 0, 0, 1, 7, 8};
        memcpy(frames[i], frame, sizeof(frame));
        wire[i] = frames[i];
        sizes[i] = sizeof(frame);
    }
    zlink_quic_test_receive_datagrams(client, wire, sizes, SLOTS);
    zlink_quic_test_receive_datagrams(client, wire + SLOTS, sizes + SLOTS, 1);
    zlink_quic_receive_drops drops = get_stats(client).receive_drops;
    CHECK(drops.receive_queue_full == 1 && drops.stale_sequence == 0);
    zlink_quic_packet_event packet;
    size_t received = 0;
    while (zlink_quic_client_poll_packet(client, &packet, 1) == 1) {
        zlink_quic_event_release(&packet.event);
        ++received;
    }
    CHECK(received == SLOTS);
    zlink_quic_client_destroy(&client);
}

int main(int argc, char **argv)
{
    test_log_case_start();
#ifdef ZLINK_QUIC_BUNDLED_TEST
    /* The preceding case has destroyed its clients and joined their workers. */
    wake_fault = WAKE_HEALTHY;
    started_wake = QUIC_PLATFORM_INVALID_WAKE;
    event_count = 0;
    atomic_store(&idle_waits, 0);
#endif
    if (argc == 2 && strcmp(argv[1], "--event-wait") == 0) {
        test_event_wait();
        test_disconnect_once(false, true);
        test_destroy_wakes_event_wait();
        puts("PASS event wait readiness, timeout, close, destroy and contention");
        test_send_budget_wait(true);
        test_send_budget_wait(false);
        test_send_budget_before_wait();
        test_overlapped_wait_keeps_send_budget();
        puts("PASS send budget recovery wakes wait after BUSY");
        return 0;
    }
    if (argc == 2 && strcmp(argv[1], "--unanswered-shutdown") == 0) {
        test_unanswered_shutdown(false, true);
        test_unanswered_shutdown(true, true);
        test_unanswered_shutdown(true, false);
        puts("PASS destroy and close of an unanswered attempt skip the closing period");
        return 0;
    }
    if (argc == 2 && strcmp(argv[1], "--race") == 0) {
        for (unsigned trial = 0; trial < TEST_RACE_TRIALS; ++trial)
            test_inflight_destroy(inflight_close);
        printf("PASS in-flight close/destroy with wake (%u trials)\n", TEST_RACE_TRIALS);
        return 0;
    }
    if (argc == 2 && strcmp(argv[1], "--idle-wake-fault") == 0) {
        test_idle_wake_fault();
        return 0;
    }
    if (argc == 2 && strcmp(argv[1], "--connecting-wake-fault") == 0) {
        wake_fault = WAKE_FAIL_CONNECTING;
        test_disconnect_once(true, false);
        puts("PASS connecting wake failure: one DISCONNECTED(NETWORK_ERROR)");
        return 0;
    }
    CHECK(argc == 1);
    test_input();
    puts("PASS config and token validation");
    test_aba();
    puts("PASS retired handle and ABA");
    test_inflight_destroy(inflight_poll);
    puts("PASS poll/destroy barrier");
    test_inflight_destroy(inflight_send);
    test_inflight_destroy(inflight_send_unreliable);
    puts("PASS reliable and unreliable send/destroy barriers");
    test_send_budget();
    test_send_exact_budget();
    test_send_oversized_frame();
    puts("PASS full budget, partial ACK and retry after full ACK");
    test_split_receive();
    puts("PASS split reliable PACKETs at 64 KiB and 1 MiB");
    test_event_release_lifetime();
    puts("PASS reliable event release on another thread, twice and after destroy");
    test_unreliable_submit();
    puts("PASS six DATAGRAM submit results, current path limits and latest-per-channel");
    test_unreliable_receive();
    test_unreliable_receive_queue_full();
    puts("PASS DATAGRAM receive format, serial arithmetic, drop stats and legacy poll");
    test_disconnect_once(false, false);
    puts("PASS single DISCONNECTED");
    return 0;
}
