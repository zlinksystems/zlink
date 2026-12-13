/* SPDX-License-Identifier: MPL-2.0 */
#define _POSIX_C_SOURCE 200809L
#include "zlink_quic_client.h"
#include "test_zlink_quic_support.h"

#include <errno.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(condition) do { \
    if (!(condition)) { \
        fprintf(stderr, "%s:%d: %s\n", __func__, __LINE__, #condition); \
        abort(); \
    } \
} while (0)

enum { PROMPT_MS = 200, WAIT_MS = 3000, DEFAULT_TIMEOUT_MS = 30000 };
static const char blocked_host[] = "blocked.invalid";
static quic_platform_mutex lock = QUIC_PLATFORM_MUTEX_INITIALIZER;
static quic_platform_cond changed = QUIC_PLATFORM_COND_INITIALIZER;
typedef struct lookup_gate {
    bool entered;
    bool released;
    bool succeeds;
} lookup_gate;

static lookup_gate lookups[2];
static unsigned next_lookup;
static unsigned lookup_threads_started, lookup_threads_finished;
static bool destroyed;
static unsigned timeout_ms = DEFAULT_TIMEOUT_MS;
static atomic_uint address_lists, udp_opens;

uint64_t zlink_quic_test_dns_timeout_ns(void)
{
    return (uint64_t)timeout_ms * 1000000;
}

int zlink_quic_test_resolve(const char *host, const char *service, const struct addrinfo *hints,
                           struct addrinfo **result)
{
    struct addrinfo numeric = *hints;
    const bool injected = !(hints->ai_flags & AI_NUMERICHOST);
    if (injected) {
        CHECK(strcmp(host, blocked_host) == 0 && strcmp(service, "4433") == 0);
        quic_platform_mutex_lock(&lock);
        CHECK(next_lookup < sizeof(lookups) / sizeof(lookups[0]));
        lookup_gate *gate = &lookups[next_lookup++];
        gate->entered = true;
        quic_platform_cond_broadcast(&changed);
        while (!gate->released)
            quic_platform_cond_wait(&changed, &lock);
        const bool succeeds = gate->succeeds;
        quic_platform_mutex_unlock(&lock);
        if (!succeeds)
            return EAI_NONAME;
        host = "127.0.0.1";
        numeric.ai_flags |= AI_NUMERICHOST;
    }
    const int rc = quic_platform_resolve(host, service, &numeric, result);
    if (injected)
        CHECK(rc == 0);
    if (rc == 0)
        atomic_fetch_add(&address_lists, 1);
    return rc;
}

void zlink_quic_test_free_addresses(struct addrinfo *addresses)
{
    CHECK(atomic_fetch_sub(&address_lists, 1) > 0);
    quic_platform_free_addresses(addresses);
}

quic_platform_socket zlink_quic_test_udp_open(
    int family, const struct sockaddr *remote, quic_platform_socklen remote_len,
    struct sockaddr_storage *local, quic_platform_socklen *local_len)
{
    atomic_fetch_add(&udp_opens, 1);
    return quic_platform_udp_open(family, remote, remote_len, local, local_len);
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
    quic_platform_mutex_lock(&lock);
    ++lookup_threads_finished;
    quic_platform_cond_broadcast(&changed);
    quic_platform_mutex_unlock(&lock);
    return result;
}

bool zlink_quic_test_start_lookup(void *(*entry)(void *), void *arg)
{
    thread_start *start = malloc(sizeof(*start));
    CHECK(start);
    *start = (thread_start){entry, arg};
    quic_platform_mutex_lock(&lock);
    ++lookup_threads_started;
    quic_platform_mutex_unlock(&lock);
    CHECK(quic_platform_thread_create_detached(track_lookup_thread, start));
    return true;
}

static bool wait_flag(const bool *flag, unsigned ms)
{
    const uint64_t deadline = test_deadline_ms(ms);
    quic_platform_mutex_lock(&lock);
    while (!*flag) {
        if (!test_wait_until(&changed, &lock, deadline))
            break;
    }
    const bool value = *flag;
    quic_platform_mutex_unlock(&lock);
    return value;
}

static void release_lookup(unsigned slot, bool succeeds)
{
    quic_platform_mutex_lock(&lock);
    lookups[slot].released = true;
    lookups[slot].succeeds = succeeds;
    quic_platform_cond_broadcast(&changed);
    quic_platform_mutex_unlock(&lock);
}

static void wait_for_lookup_cleanup(unsigned total)
{
    const uint64_t deadline = test_deadline_ms(WAIT_MS);
    quic_platform_mutex_lock(&lock);
    CHECK(lookup_threads_started == total);
    while (lookup_threads_finished < total)
        CHECK(test_wait_until(&changed, &lock, deadline));
    CHECK(lookup_threads_finished == total);
    CHECK(atomic_load(&address_lists) == 0);
    quic_platform_mutex_unlock(&lock);
}

static void connect_client(zlink_quic_client *client)
{
    const uint8_t token[ZLINK_QUIC_CONNECT_TOKEN_BYTES] = {0};
    CHECK(zlink_quic_client_connect(client, token, sizeof(token)) == 0);
}

static zlink_quic_client *create_client(const char *host, uint16_t port)
{
    const zlink_quic_client_config config = {.size = sizeof(config), .host = host, .port = port,
                                            .ca_file = ZLINK_QUIC_TEST_CA_FILE};
    zlink_quic_client *client = zlink_quic_client_create(&config);
    CHECK(client);
    return client;
}

static void *destroy(void *data)
{
    zlink_quic_client_destroy(data);
    quic_platform_mutex_lock(&lock);
    destroyed = true;
    quic_platform_cond_broadcast(&changed);
    quic_platform_mutex_unlock(&lock);
    return NULL;
}

static void destroy_during_lookup(void)
{
    zlink_quic_client *client = create_client(blocked_host, 4433);
    zlink_quic_client *stale = client;
    connect_client(client);
    CHECK(wait_flag(&lookups[0].entered, WAIT_MS));
    quic_platform_thread thread;
    CHECK(quic_platform_thread_create(&thread, destroy, &client));
    const bool prompt = wait_flag(&destroyed, PROMPT_MS);
    if (prompt) {
        CHECK(client == NULL);
        zlink_quic_event event;
        CHECK(zlink_quic_client_poll(stale, &event, 1) == (size_t)-1 && errno == EFAULT);
    }
    release_lookup(0, true);
    quic_platform_thread_join(thread);
    fprintf(stderr, "destroy returned within %d ms with DNS held=%d\n", PROMPT_MS, prompt);
    CHECK(prompt);
    wait_for_lookup_cleanup(1);
    CHECK(atomic_load(&udp_opens) == 0);
#ifdef _WIN32
    /* The abandoned lookup was the last owner of this process's Winsock reference. */
    CHECK(test_udp_peer(AF_INET) == INVALID_SOCKET && WSAGetLastError() == WSANOTINITIALISED);
#endif
}

static size_t wait_events(zlink_quic_client *client, zlink_quic_event events[2], unsigned ms)
{
    const uint64_t deadline = test_deadline_ms(ms);
    for (;;) {
        size_t count = zlink_quic_client_poll(client, events, 2);
        CHECK(count <= 2);
        if (count)
            return count;
        if (quic_platform_monotonic_ns() >= deadline)
            return 0;
        test_delay_us(1000);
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
    CHECK(quic_platform_network_acquire());
    const struct addrinfo hints = {.ai_flags = AI_NUMERICHOST | AI_NUMERICSERV,
                                   .ai_family = AF_UNSPEC, .ai_socktype = SOCK_DGRAM};
    const char *const hosts[] = {"127.0.0.1", "::1"};
    for (unsigned i = 0; i < sizeof(hosts) / sizeof(hosts[0]); ++i) {
        struct addrinfo *address;
        CHECK(quic_platform_resolve(hosts[i], "0", &hints, &address) == 0);
        const quic_platform_socket listener = test_udp_peer(address->ai_family);
        CHECK(listener != QUIC_PLATFORM_INVALID_SOCKET);
        quic_platform_socklen length = (quic_platform_socklen)address->ai_addrlen;
        CHECK(bind(listener, address->ai_addr, length) == 0);
        CHECK(getsockname(listener, address->ai_addr, &length) == 0);
        char service[6];
        CHECK(getnameinfo(address->ai_addr, length, NULL, 0, service,
                          sizeof(service), NI_NUMERICSERV) == 0);
        quic_platform_free_addresses(address);

        zlink_quic_client *client = create_client(hosts[i], (uint16_t)atoi(service));
        connect_client(client);
        zlink_quic_event events[2];
        expect_disconnect(events, wait_events(client, events, WAIT_MS), ZLINK_QUIC_TIMEOUT);
        zlink_quic_client_destroy(&client);
        CHECK(test_udp_peer_close(listener) == 0);
        CHECK(atomic_load(&udp_opens) == i + 1);
        wait_for_lookup_cleanup(0);
    }
    quic_platform_network_release();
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
    const uint64_t deadline = test_deadline_ms(WAIT_MS);
    quic_platform_mutex_lock(&lock);
    while (!lookup_threads_finished)
        CHECK(test_wait_until(&changed, &lock, deadline));
    quic_platform_mutex_unlock(&lock);
    CHECK(wait_events(client, events, 20) == 0);
    CHECK(atomic_load(&udp_opens) == 0 && atomic_load(&address_lists) == 0);

    release_lookup(1, false);
    expect_disconnect(events, wait_events(client, events, WAIT_MS), ZLINK_QUIC_NETWORK_ERROR);
    wait_for_lookup_cleanup(2);
    CHECK(wait_events(client, events, 20) == 0);
    zlink_quic_client_destroy(&client);
    CHECK(atomic_load(&udp_opens) == 0);
}

static void *release_in_race(void *data)
{
    test_delay_us(*(unsigned *)data);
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
        quic_platform_mutex_lock(&lock);
        next_lookup = 0;
        lookups[0] = (lookup_gate){0};
        quic_platform_mutex_unlock(&lock);
        connect_client(client);
        CHECK(wait_flag(&lookups[0].entered, WAIT_MS));

        random ^= random << 13;
        random ^= random >> 17;
        random ^= random << 5;
        unsigned lookup_delay = random % 500;
        quic_platform_thread releaser;
        CHECK(quic_platform_thread_create(&releaser, release_in_race, &lookup_delay));
        test_delay_us((random >> 16) % 500);
        CHECK(zlink_quic_client_close(client) == 0);
        quic_platform_thread_join(releaser);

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
    test_log_case_start();
#ifdef ZLINK_QUIC_BUNDLED_TEST
    quic_platform_mutex_lock(&lock);
    CHECK(lookup_threads_started == lookup_threads_finished && atomic_load(&address_lists) == 0);
    memset(lookups, 0, sizeof(lookups));
    next_lookup = 0;
    lookup_threads_started = 0;
    lookup_threads_finished = 0;
    destroyed = false;
    timeout_ms = DEFAULT_TIMEOUT_MS;
    atomic_store(&udp_opens, 0);
    quic_platform_mutex_unlock(&lock);
#endif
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
