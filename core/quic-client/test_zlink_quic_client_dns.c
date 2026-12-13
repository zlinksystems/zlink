/* SPDX-License-Identifier: MPL-2.0 */
#define _POSIX_C_SOURCE 200809L
#include "zlink_quic_client.h"

#include <errno.h>
#include <netdb.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define CHECK(condition) do { \
    if (!(condition)) { \
        fprintf(stderr, "%s:%d: %s\n", __func__, __LINE__, #condition); \
        abort(); \
    } \
} while (0)

enum { PROMPT_MS = 200, WAIT_MS = 3000 };
static const char blocked_host[] = "blocked.invalid";
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
typedef struct lookup_gate {
    bool entered;
    bool released;
    bool succeeds;
} lookup_gate;

static lookup_gate lookups[2];
static unsigned next_lookup;
static unsigned lookup_threads_started, lookup_threads_finished;
static bool destroyed;
static unsigned timeout_ms = 30000;
static atomic_uint address_lists, udp_opens;

uint64_t zlink_quic_test_dns_timeout_ns(void)
{
    return (uint64_t)timeout_ms * 1000000;
}

int __real_getaddrinfo(const char *, const char *, const struct addrinfo *, struct addrinfo **);
void __real_freeaddrinfo(struct addrinfo *);
int __real_pthread_create(pthread_t *, const pthread_attr_t *, void *(*)(void *), void *);
int __real_socket(int, int, int);

int __wrap_getaddrinfo(const char *host, const char *service, const struct addrinfo *hints,
                       struct addrinfo **result)
{
    struct addrinfo numeric = *hints;
    if (!(hints->ai_flags & AI_NUMERICHOST)) {
        CHECK(strcmp(host, blocked_host) == 0 && strcmp(service, "4433") == 0);
        pthread_mutex_lock(&lock);
        CHECK(next_lookup < sizeof(lookups) / sizeof(lookups[0]));
        lookup_gate *gate = &lookups[next_lookup++];
        gate->entered = true;
        pthread_cond_broadcast(&changed);
        while (!gate->released)
            pthread_cond_wait(&changed, &lock);
        const bool succeeds = gate->succeeds;
        pthread_mutex_unlock(&lock);
        if (!succeeds)
            return EAI_NONAME;
        host = "127.0.0.1";
        numeric.ai_flags |= AI_NUMERICHOST;
    }
    const int rc = __real_getaddrinfo(host, service, &numeric, result);
    if (rc == 0)
        atomic_fetch_add(&address_lists, 1);
    return rc;
}

void __wrap_freeaddrinfo(struct addrinfo *addresses)
{
    CHECK(atomic_fetch_sub(&address_lists, 1) > 0);
    __real_freeaddrinfo(addresses);
}

int __wrap_socket(int family, int type, int protocol)
{
    if (protocol == IPPROTO_UDP)
        atomic_fetch_add(&udp_opens, 1);
    return __real_socket(family, type, protocol);
}

typedef struct thread_start {
    void *(*entry)(void *);
    void *arg;
} thread_start;

static void *track_lookup_thread(void *data)
{
    const thread_start start = *(thread_start *)data;
    free(data);
    void *result = start.entry(start.arg);
    pthread_mutex_lock(&lock);
    ++lookup_threads_finished;
    pthread_cond_broadcast(&changed);
    pthread_mutex_unlock(&lock);
    return result;
}

int __wrap_pthread_create(pthread_t *thread, const pthread_attr_t *attr,
                          void *(*entry)(void *), void *arg)
{
    int state = PTHREAD_CREATE_JOINABLE;
    if (attr)
        CHECK(pthread_attr_getdetachstate(attr, &state) == 0);
    if (state != PTHREAD_CREATE_DETACHED)
        return __real_pthread_create(thread, attr, entry, arg);

    thread_start *start = malloc(sizeof(*start));
    CHECK(start);
    *start = (thread_start){entry, arg};
    pthread_mutex_lock(&lock);
    ++lookup_threads_started;
    pthread_mutex_unlock(&lock);
    const int rc = __real_pthread_create(thread, attr, track_lookup_thread, start);
    CHECK(rc == 0);
    return rc;
}

static struct timespec after_ms(clockid_t clock, unsigned ms)
{
    struct timespec deadline;
    CHECK(clock_gettime(clock, &deadline) == 0);
    deadline.tv_sec += ms / 1000;
    deadline.tv_nsec += (ms % 1000) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        ++deadline.tv_sec;
        deadline.tv_nsec -= 1000000000L;
    }
    return deadline;
}

static bool wait_flag(const bool *flag, unsigned ms)
{
    const struct timespec deadline = after_ms(CLOCK_REALTIME, ms);
    pthread_mutex_lock(&lock);
    int rc = 0;
    while (!*flag && rc == 0)
        rc = pthread_cond_timedwait(&changed, &lock, &deadline);
    CHECK(rc == 0 || rc == ETIMEDOUT);
    const bool value = *flag;
    pthread_mutex_unlock(&lock);
    return value;
}

static void release_lookup(unsigned slot, bool succeeds)
{
    pthread_mutex_lock(&lock);
    lookups[slot].released = true;
    lookups[slot].succeeds = succeeds;
    pthread_cond_broadcast(&changed);
    pthread_mutex_unlock(&lock);
}

static void wait_for_lookup_cleanup(unsigned total)
{
    const struct timespec deadline = after_ms(CLOCK_REALTIME, WAIT_MS);
    pthread_mutex_lock(&lock);
    CHECK(lookup_threads_started == total);
    while (lookup_threads_finished < total)
        CHECK(pthread_cond_timedwait(&changed, &lock, &deadline) == 0);
    CHECK(lookup_threads_finished == total);
    CHECK(atomic_load(&address_lists) == 0);
    pthread_mutex_unlock(&lock);
}

static void connect_client(zlink_quic_client *client)
{
    const uint8_t token[ZLINK_QUIC_CONNECT_TOKEN_BYTES] = {0};
    CHECK(zlink_quic_client_connect(client, token, sizeof(token)) == 0);
}

static zlink_quic_client *create_client(const char *host, uint16_t port)
{
    const zlink_quic_client_config config = {.size = sizeof(config), .host = host, .port = port};
    zlink_quic_client *client = zlink_quic_client_create(&config);
    CHECK(client);
    return client;
}

static void *destroy(void *data)
{
    zlink_quic_client_destroy(data);
    pthread_mutex_lock(&lock);
    destroyed = true;
    pthread_cond_broadcast(&changed);
    pthread_mutex_unlock(&lock);
    return NULL;
}

static void destroy_during_lookup(void)
{
    zlink_quic_client *client = create_client(blocked_host, 4433);
    zlink_quic_client *stale = client;
    connect_client(client);
    CHECK(wait_flag(&lookups[0].entered, WAIT_MS));
    pthread_t thread;
    CHECK(pthread_create(&thread, NULL, destroy, &client) == 0);
    const bool prompt = wait_flag(&destroyed, PROMPT_MS);
    if (prompt) {
        CHECK(client == NULL);
        zlink_quic_event event;
        CHECK(zlink_quic_client_poll(stale, &event, 1) == (size_t)-1 && errno == EFAULT);
    }
    release_lookup(0, true);
    CHECK(pthread_join(thread, NULL) == 0);
    fprintf(stderr, "destroy returned within %d ms with DNS held=%d\n", PROMPT_MS, prompt);
    CHECK(prompt);
    wait_for_lookup_cleanup(1);
    CHECK(atomic_load(&udp_opens) == 0);
}

static size_t wait_events(zlink_quic_client *client, zlink_quic_event events[2], unsigned ms)
{
    const struct timespec deadline = after_ms(CLOCK_MONOTONIC, ms);
    for (;;) {
        size_t count = zlink_quic_client_poll(client, events, 2);
        CHECK(count <= 2);
        if (count)
            return count;
        struct timespec now = after_ms(CLOCK_MONOTONIC, 0);
        if (now.tv_sec > deadline.tv_sec ||
            (now.tv_sec == deadline.tv_sec && now.tv_nsec >= deadline.tv_nsec))
            return 0;
        const struct timespec delay = {.tv_nsec = 1000000L};
        nanosleep(&delay, NULL);
    }
}

static void expect_disconnect(zlink_quic_event events[2], size_t count,
                              zlink_quic_disconnect_reason expected)
{
    CHECK(count == 1 && events[0].type == ZLINK_QUIC_DISCONNECTED);
    CHECK(events[0].reason == (int)expected);
    zlink_quic_event_release(&events[0]);
}

static void close_during_lookup(void)
{
    zlink_quic_client *client = create_client(blocked_host, 4433);
    connect_client(client);
    CHECK(wait_flag(&lookups[0].entered, WAIT_MS));
    CHECK(zlink_quic_client_close(client) == 0);
    zlink_quic_event events[2];
    size_t count = wait_events(client, events, PROMPT_MS);
    fprintf(stderr, "events within %d ms with DNS held=%zu\n", PROMPT_MS, count);
    release_lookup(0, false);
    if (count == 0) {
        const size_t late = wait_events(client, events, WAIT_MS);
        fprintf(stderr, "events after releasing DNS as EAI_NONAME=%zu reason=%d\n",
                late, late ? events[0].reason : 0);
    }
    expect_disconnect(events, count, ZLINK_QUIC_CLOSED_BY_APP);
    wait_for_lookup_cleanup(1);
    CHECK(wait_events(client, events, 20) == 0);
    zlink_quic_client_destroy(&client);
    CHECK(atomic_load(&udp_opens) == 0);
}

static void timeout_during_lookup(void)
{
    timeout_ms = 300;
    zlink_quic_client *client = create_client(blocked_host, 4433);
    connect_client(client);
    CHECK(wait_flag(&lookups[0].entered, WAIT_MS));
    zlink_quic_event events[2];
    expect_disconnect(events, wait_events(client, events, WAIT_MS), ZLINK_QUIC_TIMEOUT);
    release_lookup(0, true);
    wait_for_lookup_cleanup(1);
    CHECK(wait_events(client, events, 20) == 0);
    zlink_quic_client_destroy(&client);
    CHECK(atomic_load(&udp_opens) == 0);
}

static void lookup_failure(void)
{
    zlink_quic_client *client = create_client(blocked_host, 4433);
    connect_client(client);
    CHECK(wait_flag(&lookups[0].entered, WAIT_MS));
    release_lookup(0, false);
    zlink_quic_event events[2];
    expect_disconnect(events, wait_events(client, events, WAIT_MS), ZLINK_QUIC_NETWORK_ERROR);
    wait_for_lookup_cleanup(1);
    CHECK(wait_events(client, events, 20) == 0);
    zlink_quic_client_destroy(&client);
    CHECK(atomic_load(&udp_opens) == 0);
}

static void numeric_addresses(void)
{
    timeout_ms = 100;
    const struct addrinfo hints = {.ai_flags = AI_NUMERICHOST | AI_NUMERICSERV,
                                   .ai_family = AF_UNSPEC, .ai_socktype = SOCK_DGRAM};
    const char *const hosts[] = {"127.0.0.1", "::1"};
    for (unsigned i = 0; i < sizeof(hosts) / sizeof(hosts[0]); ++i) {
        struct addrinfo *address;
        CHECK(__real_getaddrinfo(hosts[i], "0", &hints, &address) == 0);
        const int listener = __real_socket(address->ai_family, SOCK_DGRAM, IPPROTO_UDP);
        CHECK(listener >= 0);
        CHECK(bind(listener, address->ai_addr, address->ai_addrlen) == 0);
        CHECK(getsockname(listener, address->ai_addr, &address->ai_addrlen) == 0);
        char service[6];
        CHECK(getnameinfo(address->ai_addr, address->ai_addrlen, NULL, 0, service,
                          sizeof(service), NI_NUMERICSERV) == 0);
        __real_freeaddrinfo(address);

        zlink_quic_client *client = create_client(hosts[i], (uint16_t)atoi(service));
        connect_client(client);
        zlink_quic_event events[2];
        expect_disconnect(events, wait_events(client, events, WAIT_MS), ZLINK_QUIC_TIMEOUT);
        zlink_quic_client_destroy(&client);
        CHECK(close(listener) == 0);
        CHECK(atomic_load(&udp_opens) == i + 1);
        wait_for_lookup_cleanup(0);
    }
    puts("IPv4 and IPv6 used no resolver threads");
}

static void reconnect_with_late_result(void)
{
    zlink_quic_client *client = create_client(blocked_host, 4433);
    connect_client(client);
    CHECK(wait_flag(&lookups[0].entered, WAIT_MS));
    CHECK(zlink_quic_client_close(client) == 0);
    zlink_quic_event events[2];
    expect_disconnect(events, wait_events(client, events, WAIT_MS), ZLINK_QUIC_CLOSED_BY_APP);

    connect_client(client);
    CHECK(wait_flag(&lookups[1].entered, WAIT_MS));
    release_lookup(0, true);
    const struct timespec deadline = after_ms(CLOCK_REALTIME, WAIT_MS);
    pthread_mutex_lock(&lock);
    while (!lookup_threads_finished)
        CHECK(pthread_cond_timedwait(&changed, &lock, &deadline) == 0);
    pthread_mutex_unlock(&lock);
    CHECK(wait_events(client, events, 20) == 0);
    CHECK(atomic_load(&udp_opens) == 0 && atomic_load(&address_lists) == 0);

    release_lookup(1, false);
    expect_disconnect(events, wait_events(client, events, WAIT_MS), ZLINK_QUIC_NETWORK_ERROR);
    wait_for_lookup_cleanup(2);
    CHECK(wait_events(client, events, 20) == 0);
    zlink_quic_client_destroy(&client);
    CHECK(atomic_load(&udp_opens) == 0);
}

static void delay_us(unsigned us)
{
    const struct timespec delay = {.tv_nsec = us * 1000L};
    nanosleep(&delay, NULL);
}

static void *release_in_race(void *data)
{
    delay_us(*(unsigned *)data);
    release_lookup(0, false);
    return NULL;
}

static void close_completion_race(void)
{
    enum { TRIALS = 1000 };
    const uint32_t seed = 0x85f2;
    uint32_t random = seed;
    unsigned cancelled = 0, failed = 0;
    zlink_quic_client *client = create_client(blocked_host, 4433);
    for (unsigned i = 0; i < TRIALS; ++i) {
        pthread_mutex_lock(&lock);
        next_lookup = 0;
        lookups[0] = (lookup_gate){0};
        pthread_mutex_unlock(&lock);
        connect_client(client);
        CHECK(wait_flag(&lookups[0].entered, WAIT_MS));

        random ^= random << 13;
        random ^= random >> 17;
        random ^= random << 5;
        unsigned lookup_delay = random % 500;
        pthread_t releaser;
        CHECK(pthread_create(&releaser, NULL, release_in_race, &lookup_delay) == 0);
        delay_us((random >> 16) % 500);
        CHECK(zlink_quic_client_close(client) == 0);
        CHECK(pthread_join(releaser, NULL) == 0);

        zlink_quic_event events[2];
        const size_t count = wait_events(client, events, WAIT_MS);
        CHECK(count == 1);
        const int reason = events[0].reason;
        CHECK(reason == ZLINK_QUIC_CLOSED_BY_APP || reason == ZLINK_QUIC_NETWORK_ERROR);
        expect_disconnect(events, count, (zlink_quic_disconnect_reason)reason);
        cancelled += reason == ZLINK_QUIC_CLOSED_BY_APP;
        failed += reason == ZLINK_QUIC_NETWORK_ERROR;
        wait_for_lookup_cleanup(i + 1);
        CHECK(zlink_quic_client_poll(client, events, 2) == 0);
    }
    CHECK(cancelled + failed == TRIALS && atomic_load(&udp_opens) == 0);
    zlink_quic_client_destroy(&client);
    printf("seed=%#x trials=%u CLOSED_BY_APP=%u NETWORK_ERROR=%u resolver threads=%u/%u address lists=%u\n",
           seed, TRIALS, cancelled, failed, lookup_threads_started, lookup_threads_finished,
           atomic_load(&address_lists));
}

int main(int argc, char **argv)
{
    CHECK(argc == 2);
    if (strcmp(argv[1], "destroy") == 0)
        destroy_during_lookup();
    else if (strcmp(argv[1], "close") == 0)
        close_during_lookup();
    else if (strcmp(argv[1], "timeout") == 0)
        timeout_during_lookup();
    else if (strcmp(argv[1], "failure") == 0)
        lookup_failure();
    else if (strcmp(argv[1], "numeric") == 0)
        numeric_addresses();
    else if (strcmp(argv[1], "reconnect") == 0)
        reconnect_with_late_result();
    else if (strcmp(argv[1], "race") == 0)
        close_completion_race();
    else
        CHECK(false);
    return 0;
}
