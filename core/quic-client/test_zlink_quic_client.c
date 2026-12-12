/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_quic_client.h"

#include <arpa/inet.h>
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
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

static pthread_barrier_t poll_acquired;
static pthread_barrier_t release_poll;
static pthread_barrier_t destroy_waiting;
static _Thread_local int pause_poll;
static atomic_bool destroy_returned;

static void wait_barrier(pthread_barrier_t *barrier)
{
    int result = pthread_barrier_wait(barrier);
    CHECK(result == 0 || result == PTHREAD_BARRIER_SERIAL_THREAD);
}

void zlink_quic_test_poll_acquired(void)
{
    if (pause_poll) {
        wait_barrier(&poll_acquired);
        wait_barrier(&release_poll);
    }
}

void zlink_quic_test_destroy_waiting(void)
{
    wait_barrier(&destroy_waiting);
}

static void *inflight_poll(void *client)
{
    pause_poll = 1;
    CHECK(zlink_quic_client_poll(client, NULL, 0) == 0);
    return NULL;
}

static void *destroy_client(void *handle)
{
    zlink_quic_client_destroy(handle);
    atomic_store(&destroy_returned, 1);
    return NULL;
}

static void test_poll_destroy(void)
{
    zlink_quic_client *client = zlink_quic_client_create(&valid);
    CHECK(client);
    zlink_quic_client *copy = client;
    pthread_t poller, destroyer;
    CHECK(pthread_barrier_init(&poll_acquired, NULL, 2) == 0);
    CHECK(pthread_barrier_init(&release_poll, NULL, 2) == 0);
    CHECK(pthread_barrier_init(&destroy_waiting, NULL, 2) == 0);

    CHECK(pthread_create(&poller, NULL, inflight_poll, client) == 0);
    wait_barrier(&poll_acquired);
    CHECK(pthread_create(&destroyer, NULL, destroy_client, &client) == 0);
    wait_barrier(&destroy_waiting);
    check_invalid_handle(copy);
    CHECK(!atomic_load(&destroy_returned));
    wait_barrier(&release_poll);

    CHECK(pthread_join(poller, NULL) == 0);
    CHECK(pthread_join(destroyer, NULL) == 0);
    CHECK(!client);
    CHECK(pthread_barrier_destroy(&destroy_waiting) == 0);
    CHECK(pthread_barrier_destroy(&release_poll) == 0);
    CHECK(pthread_barrier_destroy(&poll_acquired) == 0);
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
    CHECK(zlink_quic_client_close(client) == 0);
    CHECK(zlink_quic_client_close(client) == 0);

    const struct timespec pause = {.tv_nsec = 1000000};
    zlink_quic_event event;
    size_t count = 0;
    for (unsigned i = 0; i < 5000 && !count; ++i) {
        count = zlink_quic_client_poll(client, &event, 1);
        if (!count)
            nanosleep(&pause, NULL);
    }
    CHECK(count == 1);
    CHECK(event.type == ZLINK_QUIC_DISCONNECTED && event.reason == ZLINK_QUIC_CLOSED_BY_APP);
    zlink_quic_event_release(&event);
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
    test_poll_destroy();
    puts("PASS poll/destroy barrier");
    test_close_once();
    puts("PASS single DISCONNECTED");
    return 0;
}
