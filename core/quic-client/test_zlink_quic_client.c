/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_quic_client.h"

#include <arpa/inet.h>
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define CHECK(expr) do { if (!(expr)) { \
    fprintf(stderr, "%s:%d: %s (errno=%d)\n", __FILE__, __LINE__, #expr, errno); \
    abort(); \
} } while (0)

static const zlink_quic_client_config valid = {
    .size = sizeof(valid), .host = "127.0.0.1", .port = 1
};
static const uint8_t token[ZLINK_QUIC_CONNECT_TOKEN_BYTES + 1];
/* A valid PACKET with an empty header and body, so a state check is not
 * mixed with an argument error whose precedence the contract leaves open. */
static const uint8_t empty_packet[6];

void zlink_quic_test_mark_connected(zlink_quic_client *client);
void zlink_quic_test_ack(zlink_quic_client *client, uint64_t offset, uint64_t len);
int zlink_quic_test_split_receive(zlink_quic_client *client, const uint8_t *wire, size_t len);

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
    CHECK(zlink_quic_client_connect(client, token, sizeof(token)) == -1 && errno == EINVAL);
    CHECK(zlink_quic_client_connect(client, token, sizeof(token) - 2) == -1 && errno == EINVAL);
    CHECK(zlink_quic_client_connect(client, NULL, sizeof(token) - 1) == -1 && errno == EINVAL);
    zlink_quic_client_destroy(&client);
    CHECK(!client);
    zlink_quic_client_destroy(&client);
    zlink_quic_client_destroy(NULL);
}

static void check_invalid_handle(zlink_quic_client *stale)
{
    errno = 0;
    CHECK(zlink_quic_client_connect(stale, token, sizeof(token) - 1) == -1 && errno == EFAULT);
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

static pthread_barrier_t call_acquired;
static pthread_barrier_t release_call;
static pthread_barrier_t destroy_waiting;
static _Thread_local int pause_call;
static atomic_bool destroy_returned;
static pthread_mutex_t event_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t event_changed = PTHREAD_COND_INITIALIZER;
static unsigned event_count;

void zlink_quic_test_event_published(void)
{
    pthread_mutex_lock(&event_mutex);
    ++event_count;
    pthread_cond_signal(&event_changed);
    pthread_mutex_unlock(&event_mutex);
}

static void wait_barrier(pthread_barrier_t *barrier)
{
    int result = pthread_barrier_wait(barrier);
    CHECK(result == 0 || result == PTHREAD_BARRIER_SERIAL_THREAD);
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
    pthread_t caller, destroyer;
    atomic_store(&destroy_returned, 0);
    CHECK(pthread_barrier_init(&call_acquired, NULL, 2) == 0);
    CHECK(pthread_barrier_init(&release_call, NULL, 2) == 0);
    CHECK(pthread_barrier_init(&destroy_waiting, NULL, 2) == 0);

    CHECK(pthread_create(&caller, NULL, call, client) == 0);
    wait_barrier(&call_acquired);
    CHECK(pthread_create(&destroyer, NULL, destroy_client, &client) == 0);
    wait_barrier(&destroy_waiting);
    check_invalid_handle(copy);
    CHECK(!atomic_load(&destroy_returned));
    wait_barrier(&release_call);

    CHECK(pthread_join(caller, NULL) == 0);
    CHECK(pthread_join(destroyer, NULL) == 0);
    CHECK(!client);
    CHECK(pthread_barrier_destroy(&destroy_waiting) == 0);
    CHECK(pthread_barrier_destroy(&release_call) == 0);
    CHECK(pthread_barrier_destroy(&call_acquired) == 0);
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

    pthread_t acknowledger;
    CHECK(pthread_barrier_init(&call_acquired, NULL, 2) == 0);
    CHECK(pthread_barrier_init(&release_call, NULL, 2) == 0);
    CHECK(pthread_create(&acknowledger, NULL, advance_ack, client) == 0);
    wait_barrier(&call_acquired);
    wait_barrier(&release_call);
    CHECK(zlink_quic_client_send(client, wire, size) == 0);
    CHECK(pthread_join(acknowledger, NULL) == 0);
    CHECK(pthread_barrier_destroy(&release_call) == 0);
    CHECK(pthread_barrier_destroy(&call_acquired) == 0);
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

static void test_close_once(void)
{
    int fd = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    CHECK(fd >= 0);
    struct sockaddr_in address = {.sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    CHECK(bind(fd, (struct sockaddr *)&address, sizeof(address)) == 0);
    socklen_t length = sizeof(address);
    CHECK(getsockname(fd, (struct sockaddr *)&address, &length) == 0);

    zlink_quic_client_config config = valid;
    config.port = ntohs(address.sin_port);
    zlink_quic_client *client = zlink_quic_client_create(&config);
    CHECK(client);
    CHECK(zlink_quic_client_connect(client, token, sizeof(token) - 1) == 0);
    /* Hold a silent endpoint open until the worker has sent a QUIC Initial. */
    struct pollfd endpoint = {.fd = fd, .events = POLLIN};
    CHECK(poll(&endpoint, 1, 3000) == 1 && (endpoint.revents & POLLIN));
    pthread_mutex_lock(&event_mutex);
    unsigned previous = event_count;
    pthread_mutex_unlock(&event_mutex);
    errno = 0;
    CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == -1 && errno == ENOTCONN);
    CHECK(zlink_quic_client_close(client) == 0);
    CHECK(zlink_quic_client_close(client) == 0);

    struct timespec deadline;
    CHECK(clock_gettime(CLOCK_REALTIME, &deadline) == 0);
    deadline.tv_sec += 5;
    pthread_mutex_lock(&event_mutex);
    while (previous == event_count)
        CHECK(pthread_cond_timedwait(&event_changed, &event_mutex, &deadline) == 0);
    pthread_mutex_unlock(&event_mutex);
    zlink_quic_event event;
    CHECK(zlink_quic_client_poll(client, &event, 1) == 1);
    CHECK(event.type == ZLINK_QUIC_DISCONNECTED && event.reason == ZLINK_QUIC_CLOSED_BY_APP);
    zlink_quic_event_release(&event);
    errno = 0;
    CHECK(zlink_quic_client_send(client, empty_packet, sizeof(empty_packet)) == -1 && errno == ENOTCONN);
    CHECK(zlink_quic_client_close(client) == 0);
    CHECK(zlink_quic_client_poll(client, &event, 1) == 0);
    zlink_quic_client_destroy(&client);
    close(fd);
}

int main(void)
{
    test_input();
    puts("PASS config and token validation");
    test_aba();
    puts("PASS retired handle and ABA");
    test_inflight_destroy(inflight_poll);
    puts("PASS poll/destroy barrier");
    test_inflight_destroy(inflight_send);
    puts("PASS send/destroy barrier");
    test_send_budget();
    test_send_exact_budget();
    test_send_oversized_frame();
    puts("PASS full budget, partial ACK and retry after full ACK");
    test_split_receive();
    puts("PASS split reliable PACKETs at 64 KiB and 1 MiB");
    test_close_once();
    puts("PASS single DISCONNECTED");
    return 0;
}
