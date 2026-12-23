/* SPDX-License-Identifier: MPL-2.0 */
/* Private to the client translation unit, including in the static archive. */
#ifdef ZLINK_QUIC_CLIENT_DNS_TEST
int zlink_quic_test_resolve(const char *, const char *, const struct addrinfo *, struct addrinfo **);
void zlink_quic_test_free_addresses(struct addrinfo *);
bool zlink_quic_test_start_lookup(void *(*)(void *), void *);
quic_platform_socket zlink_quic_test_udp_open(int, const struct sockaddr *, quic_platform_socklen,
                                              struct sockaddr_storage *, quic_platform_socklen *);
#define resolver_get_addresses zlink_quic_test_resolve
#define resolver_free_addresses zlink_quic_test_free_addresses
#define resolver_start_lookup zlink_quic_test_start_lookup
#define resolver_open_udp zlink_quic_test_udp_open
#else
#define resolver_get_addresses quic_platform_resolve
#define resolver_free_addresses quic_platform_free_addresses
#define resolver_start_lookup quic_platform_thread_create_detached
#define resolver_open_udp quic_platform_udp_open
#endif

typedef struct resolver_request {
    quic_platform_mutex mutex;
    quic_platform_wake wake;
    bool done;
    struct addrinfo *addresses;
    char service[6];
    char host[];
} resolver_request;

static void resolver_free(resolver_request *request)
{
    if (request->addresses)
        resolver_free_addresses(request->addresses);
    quic_platform_mutex_destroy(&request->mutex);
    free(request);
    quic_platform_network_release();
}

static void *resolver_lookup(void *data)
{
    resolver_request *request = data;
    const struct addrinfo hints = {.ai_family = AF_UNSPEC, .ai_socktype = SOCK_DGRAM,
                                   .ai_protocol = IPPROTO_UDP, .ai_flags = AI_NUMERICSERV};
    struct addrinfo *addresses = NULL;
    if (resolver_get_addresses(request->host, request->service, &hints, &addresses) != 0)
        addresses = NULL;

    quic_platform_mutex_lock(&request->mutex);
    request->addresses = addresses;
    const bool abandoned = request->wake == QUIC_PLATFORM_INVALID_WAKE;
    if (!abandoned) {
        request->done = true;
        quic_platform_wake_post(request->wake);
    }
    quic_platform_mutex_unlock(&request->mutex);
    if (abandoned)
        resolver_free(request);
    return NULL;
}

/* A NULL request is an immediate result. A NULL address list on completion
 * means lookup or startup failed. AI_NUMERICHOST also handles scoped literals. */
static resolver_request *resolver_start(const char *host, const char *service,
                                        quic_platform_wake wake,
                                        struct addrinfo **addresses)
{
    const struct addrinfo hints = {.ai_family = AF_UNSPEC, .ai_socktype = SOCK_DGRAM,
                                   .ai_protocol = IPPROTO_UDP,
                                   .ai_flags = AI_NUMERICHOST | AI_NUMERICSERV};
    const int result = resolver_get_addresses(host, service, &hints, addresses);
    if (result != EAI_NONAME) {
        if (result != 0)
            *addresses = NULL;
        return NULL;
    }
    *addresses = NULL;

    const size_t host_size = strlen(host) + 1;
    resolver_request *request = calloc(1, sizeof(*request) + host_size);
    if (!request)
        return NULL;
    if (!quic_platform_mutex_init(&request->mutex)) {
        free(request);
        return NULL;
    }
    if (!quic_platform_network_acquire()) {
        quic_platform_mutex_destroy(&request->mutex);
        free(request);
        return NULL;
    }
    request->wake = wake;
    memcpy(request->host, host, host_size);
    strcpy(request->service, service);
    if (!resolver_start_lookup(resolver_lookup, request)) {
        resolver_free(request);
        return NULL;
    }
    return request;
}

static bool resolver_take(resolver_request *request,
                          struct addrinfo **addresses)
{
    quic_platform_mutex_lock(&request->mutex);
    const bool ready = request->done;
    if (ready) {
        *addresses = request->addresses;
        request->addresses = NULL;
    }
    quic_platform_mutex_unlock(&request->mutex);
    return ready;
}

/* Serialize wake revocation with the last possible post. A pending request
 * becomes the lookup thread's responsibility, even if the client is freed. */
static void resolver_cancel(resolver_request *request)
{
    if (!request)
        return;
    quic_platform_mutex_lock(&request->mutex);
    const bool done = request->done;
    request->wake = QUIC_PLATFORM_INVALID_WAKE;
    quic_platform_mutex_unlock(&request->mutex);
    if (done)
        resolver_free(request);
}
