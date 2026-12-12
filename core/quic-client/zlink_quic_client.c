/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_quic_client.h"

#include <ngtcp2/ngtcp2.h>
#include <ngtcp2/ngtcp2_crypto.h>
#include <ngtcp2/ngtcp2_crypto_ossl.h>
#include <openssl/err.h>
#include <openssl/rand.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <netdb.h>
#include <poll.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

enum {
    PACKET_PREFIX_SIZE = 6,
    TOKEN_FRAME_SIZE = PACKET_PREFIX_SIZE + ZLINK_QUIC_CONNECT_TOKEN_BYTES,
    /* Match ZLINK_HWM_BYTES_DFLT in core/include/zlink/socket/api.h. */
    RELIABLE_SEND_BUDGET = 4096000,
    RECEIVE_WINDOW = 8192000,
    /* Bound one read pass so a busy UDP socket cannot starve expiry or writes. */
    UDP_READ_BATCH = 64,
    /* Match the Core STREAM HANDSHAKE_IVL default (options.cpp). */
    HANDSHAKE_SECONDS = 30,
    /* Match the msquic default used by the Core STREAM server. */
    IDLE_SECONDS = 30,
    HANDLE_RADIX = 16,
    HANDLE_LEVELS = sizeof(uintptr_t) * CHAR_BIT / 4
};

static const unsigned char alpn[] = "\x0e" "zlink-stream/1";

typedef struct event_node {
    zlink_quic_event event;
    struct event_node *next;
} event_node;

typedef struct send_frame {
    struct send_frame *next;
    uint64_t end;
    size_t size;
    uint8_t data[];
} send_frame;

typedef enum client_phase {
    CLIENT_IDLE,
    CLIENT_CONNECTING,
    CLIENT_CONNECTED,
    CLIENT_CLOSING
} client_phase;

typedef struct client_state {
    /* Registry mutex. */
    size_t references;
    bool retired;

    /* Immutable after publication. */
    char *host;
    char *name;
    char *ca_file;
    char service[6];
    int wake;
    pthread_t thread;

    /* Client mutex. The worker owns the frame after taking the connect command. */
    pthread_mutex_t mutex;
    bool connect_pending;
    bool stopping;
    client_phase phase;
    uint8_t frame[TOKEN_FRAME_SIZE];
    send_frame *send_head;
    send_frame *send_tail;
    send_frame *send_next;
    size_t send_bytes;
    uint64_t send_end;
    event_node *connected_event;
    event_node *disconnected_event;
    event_node *events_head;
    event_node *events_tail;
    size_t receive_bytes;
    size_t receive_credit;
} client_state;

typedef struct handle_node {
    void *slots[HANDLE_RADIX];
    unsigned occupied;
} handle_node;

static pthread_mutex_t registry_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t registry_changed = PTHREAD_COND_INITIALIZER;
static handle_node registry[HANDLE_LEVELS];
static uintptr_t next_handle = 1;

#ifdef ZLINK_QUIC_CLIENT_TEST
void zlink_quic_test_call_acquired(void);
void zlink_quic_test_destroy_waiting(void);
void zlink_quic_test_event_published(void);
#endif

static unsigned handle_top_level(uintptr_t id)
{
    unsigned level = 0;
    while ((id >>= 4) != 0)
        ++level;
    return level;
}

static unsigned handle_digit(uintptr_t id, unsigned level)
{
    return (unsigned)((id >> (4 * level)) & (HANDLE_RADIX - 1));
}

static bool insert_handle(handle_node *node, uintptr_t id, unsigned level, client_state *client)
{
    void **slot = &node->slots[handle_digit(id, level)];
    if (level == 0) {
        *slot = client;
        ++node->occupied;
        return true;
    }

    handle_node *child = *slot;
    if (child)
        return insert_handle(child, id, level - 1, client);

    child = calloc(1, sizeof(*child));
    if (!child)
        return false;
    if (!insert_handle(child, id, level - 1, client)) {
        free(child);
        return false;
    }
    *slot = child;
    ++node->occupied;
    return true;
}

/* A lookup or removal visits one branch, bounded by the pointer width. */
static client_state *lookup_handle(handle_node *node, uintptr_t id, unsigned level, bool remove)
{
    void **slot = &node->slots[handle_digit(id, level)];
    if (!*slot)
        return NULL;

    client_state *client;
    if (level == 0) {
        client = *slot;
    } else {
        handle_node *child = *slot;
        client = lookup_handle(child, id, level - 1, remove);
        if (!remove || child->occupied)
            return client;
        free(child);
    }
    if (remove) {
        *slot = NULL;
        --node->occupied;
    }
    return client;
}

static client_state *acquire(zlink_quic_client *handle)
{
    pthread_mutex_lock(&registry_mutex);
    uintptr_t id = (uintptr_t)handle;
    unsigned level = handle_top_level(id);
    client_state *client = lookup_handle(&registry[level], id, level, false);
    if (client)
        ++client->references;
    pthread_mutex_unlock(&registry_mutex);
    if (!client)
        errno = EFAULT;
    return client;
}

static void release(client_state *client)
{
    pthread_mutex_lock(&registry_mutex);
    if (--client->references == 0 && client->retired)
        pthread_cond_broadcast(&registry_changed);
    pthread_mutex_unlock(&registry_mutex);
}

static void wake_worker(client_state *client)
{
    uint64_t signal = 1;
    ssize_t written;
    do {
        written = write(client->wake, &signal, sizeof(signal));
    } while (written < 0 && errno == EINTR);
    /* EAGAIN means the eventfd already has a pending wake. */
}

/* The caller holds client->mutex. */
static void append_events(client_state *client, event_node *first, event_node *last)
{
    if (client->events_tail)
        client->events_tail->next = first;
    else
        client->events_head = first;
    client->events_tail = last;
#ifdef ZLINK_QUIC_CLIENT_TEST
    zlink_quic_test_event_published();
#endif
}

typedef struct packet_reader {
    uint8_t prefix[PACKET_PREFIX_SIZE];
    size_t used;
    event_node *message;
} packet_reader;

typedef struct connection {
    client_state *client;
    int fd;
    ngtcp2_conn *quic;
    SSL_CTX *tls_context;
    SSL *tls;
    ngtcp2_crypto_ossl_ctx *crypto;
    ngtcp2_crypto_conn_ref conn_ref;
    struct sockaddr_storage local;
    struct sockaddr_storage remote;
    ngtcp2_path path;
    int64_t stream;
    uint64_t send_offset;
    packet_reader reader;
    uint64_t receive_frame_offset;
    uint64_t receive_polled;
    uint64_t receive_initially_queued;
    uint64_t receive_limit;
    event_node *received_head;
    event_node *received_tail;
    size_t received_bytes;
    int receive_error;
    uint8_t packet[NGTCP2_MAX_TX_UDP_PAYLOAD_SIZE];
    size_t pending;
} connection;

typedef struct io_commands {
    client_phase phase;
    send_frame *send_next;
} io_commands;

typedef enum completion {
    COMPLETE_APP_CLOSE = 1,
    COMPLETE_UDP_ERROR,
    COMPLETE_TRUST_ERROR,
    COMPLETE_HANDSHAKE,
    COMPLETE_LOCAL_ERROR,
    COMPLETE_PACKET_ERROR,
    COMPLETE_PEER_STREAM_END
} completion;

static uint64_t packet_size(const uint8_t *prefix)
{
    uint16_t header;
    uint32_t body;
    memcpy(&header, prefix, sizeof(header));
    memcpy(&body, prefix + sizeof(header), sizeof(body));
    return PACKET_PREFIX_SIZE + (uint64_t)ntohs(header) + ntohl(body);
}

static void encode_token_packet(uint8_t *frame, const uint8_t *data, size_t len)
{
    uint32_t body_size = htonl((uint32_t)len);
    memset(frame, 0, 2);
    memcpy(frame + 2, &body_size, sizeof(body_size));
    if (len)
        memcpy(frame + PACKET_PREFIX_SIZE, data, len);
}

static void free_event_list(event_node *head)
{
    while (head) {
        event_node *next = head->next;
        zlink_quic_event_release(&head->event);
        free(head);
        head = next;
    }
}

/* The caller holds client->mutex. Acknowledgements advance contiguously. */
static void retire_frames(client_state *client, uint64_t acknowledged)
{
    while (client->send_head && client->send_head->end <= acknowledged) {
        send_frame *frame = client->send_head;
        client->send_head = frame->next;
        client->send_bytes -= frame->size;
        free(frame);
    }
    if (!client->send_head)
        client->send_tail = NULL;
}

static int acked_stream_data(ngtcp2_conn *quic, int64_t stream, uint64_t offset,
                             uint64_t len, void *data, void *stream_data)
{
    (void)quic;
    (void)stream;
    (void)stream_data;
    connection *io = data;
    client_state *client = io->client;
    pthread_mutex_lock(&client->mutex);
    retire_frames(client, offset + len);
    pthread_mutex_unlock(&client->mutex);
    return 0;
}

/* ngtcp2 delivers contiguous bytes for the only bidi stream. One parser owns
 * the PACKET boundary across callbacks, independently of UDP packet boundaries. */
static int read_packets(connection *io, const uint8_t *data, size_t len, bool fin)
{
    packet_reader *reader = &io->reader;
    while (len) {
        if (!reader->message) {
            size_t take = PACKET_PREFIX_SIZE - reader->used;
            if (take > len)
                take = len;
            memcpy(reader->prefix + reader->used, data, take);
            reader->used += take;
            data += take;
            len -= take;
            if (reader->used < PACKET_PREFIX_SIZE)
                break;

            uint64_t size = packet_size(reader->prefix);
            if (size > SIZE_MAX)
                return NGTCP2_ERR_NOMEM;

            reader->message = calloc(1, sizeof(*reader->message));
            if (!reader->message)
                return NGTCP2_ERR_NOMEM;
            zlink_quic_event *event = &reader->message->event;
            event->type = ZLINK_QUIC_MESSAGE;
            event->len = (size_t)size;
            event->data = malloc(event->len);
            if (!event->data)
                return NGTCP2_ERR_NOMEM;
            memcpy(event->data, reader->prefix, PACKET_PREFIX_SIZE);
        }

        event_node *node = reader->message;
        size_t take = node->event.len - reader->used;
        if (take > len)
            take = len;
        if (take)
            memcpy(node->event.data + reader->used, data, take);
        reader->used += take;
        data += take;
        len -= take;
        if (reader->used == node->event.len) {
            if (io->received_tail)
                io->received_tail->next = node;
            else
                io->received_head = node;
            io->received_tail = node;
            io->received_bytes += node->event.len;
            io->receive_frame_offset += node->event.len;
            reader->message = NULL;
            reader->used = 0;
        }
    }
    if (fin)
        return reader->used ? COMPLETE_PACKET_ERROR : COMPLETE_PEER_STREAM_END;
    return 0;
}

/* The absolute limit covers a queue window beyond the last polled byte.
 * One frame larger than that window can borrow credit as bytes arrive once
 * earlier frames have been polled. Cap the advance at the frame boundary
 * and reconcile it with the full frame's poll credit before granting more. */
static int extend_receive_credit(connection *io)
{
    uint64_t limit = RECEIVE_WINDOW + io->receive_polled;
    limit = limit > io->receive_initially_queued ? limit - io->receive_initially_queued : 0;
    if (io->reader.message && io->receive_frame_offset + RECEIVE_WINDOW <= limit) {
        uint64_t end = io->receive_frame_offset + io->reader.message->event.len;
        if (end > limit) {
            limit += io->reader.used;
            if (limit > end)
                limit = end;
        }
    }

    if (limit <= io->receive_limit)
        return 0;
    uint64_t credit = limit - io->receive_limit;
    int result = ngtcp2_conn_extend_max_stream_offset(io->quic, io->stream, credit);
    if (result == 0) {
        ngtcp2_conn_extend_max_offset(io->quic, credit);
        io->receive_limit = limit;
    }
    return result;
}

static int receive_stream_data(ngtcp2_conn *quic, uint32_t flags, int64_t stream,
                               uint64_t offset, const uint8_t *data, size_t len,
                               void *user_data, void *stream_data)
{
    (void)quic;
    (void)offset;
    (void)stream_data;
    connection *io = user_data;
    io->receive_error = stream == io->stream
        ? read_packets(io, data, len, flags & NGTCP2_STREAM_DATA_FLAG_FIN)
        : COMPLETE_PACKET_ERROR;
    if (!io->receive_error)
        io->receive_error = extend_receive_credit(io);
    return io->receive_error ? NGTCP2_ERR_CALLBACK_FAILURE : 0;
}

static int stop_sending(ngtcp2_conn *quic, int64_t stream, uint64_t error,
                        void *data, void *stream_data)
{
    (void)quic;
    (void)stream;
    (void)error;
    (void)stream_data;
    connection *io = data;
    io->receive_error = COMPLETE_PEER_STREAM_END;
    return NGTCP2_ERR_CALLBACK_FAILURE;
}

static int reset_stream(ngtcp2_conn *quic, int64_t stream, uint64_t final_size,
                        uint64_t error, void *data, void *stream_data)
{
    (void)final_size;
    return stop_sending(quic, stream, error, data, stream_data);
}

static void publish_received(connection *io)
{
    client_state *client = io->client;
    pthread_mutex_lock(&client->mutex);
    if (client->phase == CLIENT_CONNECTING && io->send_offset >= TOKEN_FRAME_SIZE && !io->pending) {
        client->phase = CLIENT_CONNECTED;
        event_node *node = client->connected_event;
        client->connected_event = NULL;
        node->event.type = ZLINK_QUIC_CONNECTED;
        append_events(client, node, node);
    }
    if (client->phase == CLIENT_CONNECTED && io->received_head) {
        client->receive_bytes += io->received_bytes;
        append_events(client, io->received_head, io->received_tail);
        io->received_head = io->received_tail = NULL;
        io->received_bytes = 0;
    }
    pthread_mutex_unlock(&client->mutex);
}

static ngtcp2_tstamp timestamp(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (ngtcp2_tstamp)ts.tv_sec * NGTCP2_SECONDS + (ngtcp2_tstamp)ts.tv_nsec;
}

static ngtcp2_conn *get_conn(ngtcp2_crypto_conn_ref *ref)
{
    return ((connection *)ref->user_data)->quic;
}

static void random_bytes(uint8_t *dest, size_t size, const ngtcp2_rand_ctx *ctx)
{
    (void)ctx;
    /* ngtcp2 uses this callback for non-cryptographic choices only. */
    if (RAND_bytes(dest, (int)size) != 1)
        memset(dest, 0, size);
}

static int new_cid(ngtcp2_conn *conn, ngtcp2_cid *cid, ngtcp2_stateless_reset_token *token,
                   size_t length, void *user_data)
{
    (void)conn;
    (void)user_data;
    if (RAND_bytes(cid->data, (int)length) != 1 ||
        RAND_bytes(token->data, sizeof(token->data)) != 1)
        return NGTCP2_ERR_CALLBACK_FAILURE;
    cid->datalen = length;
    return 0;
}

static int open_udp(connection *io, const client_state *client)
{
    const struct addrinfo hints = {.ai_family = AF_UNSPEC, .ai_socktype = SOCK_DGRAM,
                                   .ai_protocol = IPPROTO_UDP};
    struct addrinfo *addresses;
    if (getaddrinfo(client->host, client->service, &hints, &addresses) != 0)
        return COMPLETE_UDP_ERROR;

    for (const struct addrinfo *addr = addresses; addr; addr = addr->ai_next) {
        int fd = socket(addr->ai_family, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, IPPROTO_UDP);
        if (fd < 0)
            continue;
        socklen_t local_len = sizeof(io->local);
        if (connect(fd, addr->ai_addr, addr->ai_addrlen) == 0 &&
            getsockname(fd, (struct sockaddr *)&io->local, &local_len) == 0) {
            io->fd = fd;
            memcpy(&io->remote, addr->ai_addr, addr->ai_addrlen);
            io->path.local.addr = (struct sockaddr *)&io->local;
            io->path.local.addrlen = local_len;
            io->path.remote.addr = (struct sockaddr *)&io->remote;
            io->path.remote.addrlen = addr->ai_addrlen;
            break;
        }
        close(fd);
    }
    freeaddrinfo(addresses);
    return io->fd < 0 ? COMPLETE_UDP_ERROR : 0;
}

static int load_trust(SSL_CTX *context, const char *ca_file)
{
    if (ca_file)
        return SSL_CTX_load_verify_locations(context, ca_file, NULL);
    if (getenv(X509_get_default_cert_file_env()) || getenv(X509_get_default_cert_dir_env()))
        return SSL_CTX_set_default_verify_paths(context);

    /* Static OpenSSL may have been configured with a private OPENSSLDIR. */
    static const char *const system_bundles[] = {
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/cert.pem"
    };
    for (size_t i = 0; i < sizeof(system_bundles) / sizeof(*system_bundles); ++i) {
        if (access(system_bundles[i], R_OK) == 0)
            return SSL_CTX_load_verify_locations(context, system_bundles[i], NULL);
    }
    return SSL_CTX_set_default_verify_paths(context);
}

static int open_tls(connection *io, const client_state *client)
{
    ERR_clear_error();
    io->tls_context = SSL_CTX_new(TLS_client_method());
    if (!io->tls_context ||
        !SSL_CTX_set_min_proto_version(io->tls_context, TLS1_3_VERSION) ||
        !SSL_CTX_set_max_proto_version(io->tls_context, TLS1_3_VERSION))
        return COMPLETE_LOCAL_ERROR;

    SSL_CTX_set_verify(io->tls_context, SSL_VERIFY_PEER, NULL);
    SSL_CTX_set_session_cache_mode(io->tls_context, SSL_SESS_CACHE_OFF);
    if (!load_trust(io->tls_context, client->ca_file))
        return COMPLETE_TRUST_ERROR;

    io->tls = SSL_new(io->tls_context);
    if (!io->tls || ngtcp2_crypto_ossl_ctx_new(&io->crypto, io->tls) != 0 ||
        ngtcp2_crypto_ossl_configure_client_session(io->tls) != 0 ||
        SSL_set_alpn_protos(io->tls, alpn, sizeof(alpn) - 1) != 0)
        return COMPLETE_LOCAL_ERROR;

    unsigned char ip[16];
    X509_VERIFY_PARAM *verify = SSL_get0_param(io->tls);
    if (inet_pton(AF_INET, client->name, ip) == 1 ||
        inet_pton(AF_INET6, client->name, ip) == 1) {
        if (!X509_VERIFY_PARAM_set1_ip_asc(verify, client->name))
            return COMPLETE_TRUST_ERROR;
    } else {
        X509_VERIFY_PARAM_set_hostflags(verify, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
        if (!SSL_set1_host(io->tls, client->name) ||
            !SSL_set_tlsext_host_name(io->tls, client->name))
            return COMPLETE_TRUST_ERROR;
    }

    io->conn_ref.get_conn = get_conn;
    io->conn_ref.user_data = io;
    SSL_set_app_data(io->tls, &io->conn_ref);
    SSL_set_connect_state(io->tls);
    return 0;
}

static int open_quic(connection *io, ngtcp2_tstamp started)
{
    static const ngtcp2_callbacks callbacks = {
        .client_initial = ngtcp2_crypto_client_initial_cb,
        .recv_crypto_data = ngtcp2_crypto_recv_crypto_data_cb,
        .recv_stream_data = receive_stream_data,
        .acked_stream_data_offset = acked_stream_data,
        .stream_reset = reset_stream,
        .recv_stop_sending = stop_sending,
        .encrypt = ngtcp2_crypto_encrypt_cb,
        .decrypt = ngtcp2_crypto_decrypt_cb,
        .hp_mask = ngtcp2_crypto_hp_mask_cb,
        .recv_retry = ngtcp2_crypto_recv_retry_cb,
        .rand = random_bytes,
        .get_new_connection_id2 = new_cid,
        .update_key = ngtcp2_crypto_update_key_cb,
        .delete_crypto_aead_ctx = ngtcp2_crypto_delete_crypto_aead_ctx_cb,
        .delete_crypto_cipher_ctx = ngtcp2_crypto_delete_crypto_cipher_ctx_cb,
        .get_path_challenge_data2 = ngtcp2_crypto_get_path_challenge_data2_cb,
        .version_negotiation = ngtcp2_crypto_version_negotiation_cb
    };

    ngtcp2_cid dcid = {.datalen = NGTCP2_MIN_INITIAL_DCIDLEN};
    ngtcp2_cid scid = {.datalen = 16};
    if (RAND_bytes(dcid.data, (int)dcid.datalen) != 1 ||
        RAND_bytes(scid.data, (int)scid.datalen) != 1)
        return COMPLETE_LOCAL_ERROR;

    ngtcp2_settings settings;
    ngtcp2_settings_default(&settings);
    settings.initial_ts = started;
    settings.handshake_timeout = HANDSHAKE_SECONDS * NGTCP2_SECONDS;

    ngtcp2_transport_params params;
    ngtcp2_transport_params_default(&params);
    params.max_idle_timeout = IDLE_SECONDS * NGTCP2_SECONDS;
    params.max_datagram_frame_size = NGTCP2_MAX_UDP_PAYLOAD_SIZE;
    /* A zero transport window disables ngtcp2's quarter-window batching.
     * Once the stream opens, advertise the queue window with offset updates.
     * This lets the final update reach exactly an oversized frame's end. */
    client_state *client = io->client;
    pthread_mutex_lock(&client->mutex);
    io->receive_initially_queued = client->receive_bytes;
    client->receive_credit = 0;
    pthread_mutex_unlock(&client->mutex);
    int result = ngtcp2_conn_client_new(&io->quic, &dcid, &scid, &io->path,
                                       NGTCP2_PROTO_VER_V1, &callbacks, &settings, &params,
                                       NULL, io);
    if (result != 0)
        return result;
    ngtcp2_conn_set_tls_native_handle(io->quic, io->crypto);
    return 0;
}

static void free_connection(connection *io)
{
    /* Keep both the helper context and ngtcp2_conn alive through SSL_free. */
    SSL_free(io->tls);
    ngtcp2_conn_del(io->quic);
    ngtcp2_crypto_ossl_ctx_del(io->crypto);
    SSL_CTX_free(io->tls_context);
    free_event_list(io->reader.message);
    free_event_list(io->received_head);
    if (io->fd >= 0)
        close(io->fd);
}

static zlink_quic_disconnect_reason disconnect_reason(const connection *io, int result,
                                                     bool was_connected)
{
    switch (result) {
    case COMPLETE_APP_CLOSE:
        return ZLINK_QUIC_CLOSED_BY_APP;
    case COMPLETE_UDP_ERROR:
    case COMPLETE_LOCAL_ERROR:
    case NGTCP2_ERR_NOMEM:
    case NGTCP2_ERR_INTERNAL:
        return ZLINK_QUIC_NETWORK_ERROR;
    case COMPLETE_TRUST_ERROR:
        return ZLINK_QUIC_CERT_VERIFY_FAILED;
    case COMPLETE_PACKET_ERROR:
        return ZLINK_QUIC_PROTOCOL_ERROR;
    case COMPLETE_PEER_STREAM_END:
        return ZLINK_QUIC_CLOSED_BY_PEER;
    case NGTCP2_ERR_HANDSHAKE_TIMEOUT:
        return ZLINK_QUIC_TIMEOUT;
    case NGTCP2_ERR_IDLE_CLOSE:
        return was_connected ? ZLINK_QUIC_IDLE_TIMEOUT : ZLINK_QUIC_TIMEOUT;
    case COMPLETE_HANDSHAKE: {
        const unsigned char *selected;
        unsigned int length;
        SSL_get0_alpn_selected(io->tls, &selected, &length);
        if (length != sizeof(alpn) - 2 || memcmp(selected, alpn + 1, length) != 0)
            return ZLINK_QUIC_ALPN_MISMATCH;
        const ngtcp2_transport_params *params = ngtcp2_conn_get_remote_transport_params2(io->quic);
        return params && params->max_datagram_frame_size ? 0 : ZLINK_QUIC_NO_DATAGRAM;
    }
    default:
        break;
    }

    if (!was_connected) {
        if (io->tls && SSL_get_verify_result(io->tls) != X509_V_OK)
            return ZLINK_QUIC_CERT_VERIFY_FAILED;
        if (io->quic) {
            const ngtcp2_ccerr *peer = ngtcp2_conn_get_ccerr2(io->quic);
            if (result == NGTCP2_ERR_DRAINING && peer->type == NGTCP2_CCERR_TYPE_TRANSPORT &&
                peer->error_code == NGTCP2_CONNECTION_REFUSED)
                return ZLINK_QUIC_REFUSED;
            if ((result == NGTCP2_ERR_DRAINING && peer->type == NGTCP2_CCERR_TYPE_TRANSPORT &&
                 peer->error_code == NGTCP2_CRYPTO_ERROR + SSL_AD_NO_APPLICATION_PROTOCOL) ||
                ngtcp2_conn_get_tls_alert2(io->quic) == SSL_AD_NO_APPLICATION_PROTOCOL)
                return ZLINK_QUIC_ALPN_MISMATCH;
        }
    }
    return ZLINK_QUIC_CLOSED_BY_PEER;
}

static int wait_io(client_state *client, struct pollfd *udp, ngtcp2_tstamp expiry)
{
    const ngtcp2_tstamp now = timestamp();
    int timeout = -1;
    if (expiry != UINT64_MAX) {
        uint64_t remaining = expiry > now ? expiry - now : 0;
        uint64_t ms = remaining / NGTCP2_MILLISECONDS + (remaining % NGTCP2_MILLISECONDS != 0);
        timeout = ms > INT_MAX ? INT_MAX : (int)ms;
    }

    struct pollfd fds[] = {{.fd = client->wake, .events = POLLIN}, *udp};
    int result = poll(fds, sizeof(fds) / sizeof(*fds), timeout);
    if (result == -1) {
        udp->revents = 0;
        return errno == EINTR ? 0 : COMPLETE_UDP_ERROR;
    }
    if (fds[0].revents & POLLIN) {
        uint64_t signal;
        /* On EINTR the eventfd remains readable on the next pass. */
        ssize_t ignored = read(client->wake, &signal, sizeof(signal));
        (void)ignored;
    }
    udp->revents = fds[1].revents;
    return 0;
}

static io_commands take_io_commands(connection *io)
{
    client_state *client = io->client;
    pthread_mutex_lock(&client->mutex);
    io_commands commands = {
        .phase = client->stopping ? CLIENT_CLOSING : client->phase,
        .send_next = client->send_next
    };
    if (io->stream >= 0) {
        io->receive_polled += client->receive_credit;
        client->receive_credit = 0;
    }
    pthread_mutex_unlock(&client->mutex);
    return commands;
}

static int send_pending(connection *io)
{
    ssize_t sent;
    do {
        sent = send(io->fd, io->packet, io->pending, 0);
    } while (sent < 0 && errno == EINTR);
    if (sent == (ssize_t)io->pending) {
        io->pending = 0;
        return 0;
    }
    if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
        return 0;
    return COMPLETE_UDP_ERROR;
}

static int transmit(connection *io, send_frame *next, ngtcp2_tstamp now, bool *progress)
{
    *progress = false;
    if (!io->pending) {
        client_state *client = io->client;
        send_frame *frame = NULL;
        ngtcp2_vec bytes = {0};
        if (io->stream >= 0) {
            if (io->send_offset < TOKEN_FRAME_SIZE) {
                bytes.base = client->frame + io->send_offset;
                bytes.len = TOKEN_FRAME_SIZE - io->send_offset;
            } else if (next) {
                frame = next;
                bytes.len = (size_t)(frame->end - io->send_offset);
                bytes.base = frame->data + (frame->size - bytes.len);
            }
        }
        ngtcp2_ssize consumed = -1;
        ngtcp2_ssize size = ngtcp2_conn_writev_stream(
            io->quic, NULL, NULL, io->packet, sizeof(io->packet), &consumed,
            NGTCP2_WRITE_STREAM_FLAG_NONE, bytes.len ? io->stream : -1,
            bytes.len ? &bytes : NULL, bytes.len ? 1 : 0, now);
        if (size == NGTCP2_ERR_STREAM_DATA_BLOCKED)
            size = ngtcp2_conn_write_pkt(io->quic, NULL, NULL, io->packet,
                                        sizeof(io->packet), now);
        else if (size >= 0 && consumed > 0) {
            io->send_offset += (uint64_t)consumed;
            if (frame && io->send_offset == frame->end) {
                pthread_mutex_lock(&client->mutex);
                client->send_next = frame->next;
                pthread_mutex_unlock(&client->mutex);
            }
        }
        if (size < 0)
            return (int)size;
        if (size == 0) {
            ngtcp2_conn_update_pkt_tx_time(io->quic, now);
            return 0;
        }
        io->pending = (size_t)size;
    }

    int result = send_pending(io);
    if (result == 0 && io->pending == 0) {
        ngtcp2_conn_update_pkt_tx_time(io->quic, timestamp());
        *progress = true;
    }
    return result;
}

static int receive_packets(connection *io, short *revents)
{
    uint8_t packet[NGTCP2_MAX_TX_UDP_PAYLOAD_SIZE];
    for (unsigned i = 0; i < UDP_READ_BATCH; ++i) {
        ssize_t received = recv(io->fd, packet, sizeof(packet), 0);
        if (received < 0) {
            if (errno == EINTR)
                continue;
            *revents = 0;
            return errno == EAGAIN || errno == EWOULDBLOCK ? 0 : COMPLETE_UDP_ERROR;
        }
        if (received == 0)
            continue;
        ngtcp2_pkt_info info = {0};
        int result = ngtcp2_conn_read_pkt(io->quic, &io->path, &info, packet,
                                         (size_t)received, timestamp());
        if (result)
            return result == NGTCP2_ERR_CALLBACK_FAILURE && io->receive_error
                ? io->receive_error : result;
    }
    return 0;
}

static void finish_quic(connection *io, client_state *client, int result,
                        zlink_quic_disconnect_reason reason)
{
    if (!io->quic || result == COMPLETE_UDP_ERROR || result == NGTCP2_ERR_IDLE_CLOSE ||
        result == NGTCP2_ERR_DROP_CONN || result == NGTCP2_ERR_HANDSHAKE_TIMEOUT)
        return;

    ngtcp2_duration period = 3 * ngtcp2_conn_get_pto2(io->quic);
    ngtcp2_tstamp end = timestamp() + period;
    io->pending = 0;
    if (result != NGTCP2_ERR_DRAINING) {
        ngtcp2_ccerr error;
        ngtcp2_ccerr_default(&error);
        if (result == NGTCP2_ERR_CRYPTO)
            ngtcp2_ccerr_set_tls_alert(&error, ngtcp2_conn_get_tls_alert2(io->quic), NULL, 0);
        else if (reason == ZLINK_QUIC_NO_DATAGRAM)
            ngtcp2_ccerr_set_transport_error(&error, NGTCP2_TRANSPORT_PARAMETER_ERROR, NULL, 0);
        else if (result == COMPLETE_PACKET_ERROR) {
            static const uint8_t detail[] = "invalid PACKET frame";
            ngtcp2_ccerr_set_application_error(&error, 0, detail, sizeof(detail) - 1);
        }
        else if (result < 0)
            ngtcp2_ccerr_set_liberr(&error, result, NULL, 0);

        ngtcp2_ssize size = ngtcp2_conn_write_connection_close(
            io->quic, NULL, NULL, io->packet, sizeof(io->packet), &error, timestamp());
        if (size > 0)
            io->pending = (size_t)size;
    }

    /* Ignore inbound traffic in closing and draining. Only the last close
     * packet can still be pending on the nonblocking UDP socket. */
    while (timestamp() < end) {
        if (io->pending) {
            if (send_pending(io) != 0)
                io->pending = 0;
            else if (!io->pending)
                end = timestamp() + period;
        }
        struct pollfd udp = {.fd = io->pending ? io->fd : -1, .events = POLLOUT};
        if (wait_io(client, &udp, end) != 0)
            return;
    }
}

static void run_attempt(client_state *client)
{
    connection io = {.client = client, .fd = -1, .stream = -1};
    const ngtcp2_tstamp started = timestamp();
    client_phase phase = take_io_commands(&io).phase;
    int result = phase == CLIENT_CLOSING ? COMPLETE_APP_CLOSE : open_udp(&io, client);
    if (result == 0)
        result = open_tls(&io, client);
    if (result == 0)
        result = open_quic(&io, started);

    zlink_quic_disconnect_reason reason = 0;
    struct pollfd udp = {.fd = io.fd};
    while (result == 0) {
        const io_commands commands = take_io_commands(&io);
        phase = commands.phase;
        if (phase == CLIENT_CLOSING) {
            result = COMPLETE_APP_CLOSE;
            break;
        }

        if (udp.revents & (POLLIN | POLLERR | POLLHUP)) {
            result = receive_packets(&io, &udp.revents);
            if (io.received_head && phase == CLIENT_CONNECTED)
                publish_received(&io);
            if (result)
                break;
        }

        const ngtcp2_tstamp now = timestamp();
        if (now >= ngtcp2_conn_get_expiry2(io.quic)) {
            result = ngtcp2_conn_handle_expiry(io.quic, now);
            if (result)
                break;
        }

        if (io.stream == -1 && ngtcp2_conn_get_handshake_completed2(io.quic)) {
            reason = disconnect_reason(&io, COMPLETE_HANDSHAKE, false);
            if (reason) {
                result = COMPLETE_HANDSHAKE;
                break;
            }
            result = ngtcp2_conn_open_bidi_stream(io.quic, &io.stream, NULL);
            if (result == NGTCP2_ERR_STREAM_ID_BLOCKED)
                result = 0;
            if (result)
                break;
        }

        if (io.stream >= 0) {
            result = extend_receive_credit(&io);
            if (result)
                break;
        }
        bool progress;
        result = transmit(&io, commands.send_next, timestamp(), &progress);
        if (phase == CLIENT_CONNECTING && progress && io.send_offset >= TOKEN_FRAME_SIZE)
            publish_received(&io);
        if (result)
            break;
        if (!progress && !(udp.revents & (POLLIN | POLLERR | POLLHUP))) {
            udp.events = POLLIN | (io.pending ? POLLOUT : 0);
            result = wait_io(client, &udp, ngtcp2_conn_get_expiry2(io.quic));
        }
    }

    pthread_mutex_lock(&client->mutex);
    client->phase = CLIENT_CLOSING;
    pthread_mutex_unlock(&client->mutex);
    if (!reason)
        reason = disconnect_reason(&io, result, phase == CLIENT_CONNECTED);
    finish_quic(&io, client, result, reason);
    free_connection(&io);
    OPENSSL_cleanse(client->frame, sizeof(client->frame));
    pthread_mutex_lock(&client->mutex);
    retire_frames(client, UINT64_MAX);
    client->send_next = NULL;
    event_node *node = client->disconnected_event;
    client->disconnected_event = NULL;
    free(client->connected_event);
    client->connected_event = NULL;
    node->event.type = ZLINK_QUIC_DISCONNECTED;
    node->event.reason = reason;
    node->event.denied = reason == ZLINK_QUIC_REFUSED;
    client->phase = CLIENT_IDLE;
    append_events(client, node, node);
    pthread_mutex_unlock(&client->mutex);
}

static void *worker(void *data)
{
    client_state *client = data;
    struct pollfd idle = {.fd = -1};
    for (;;) {
        pthread_mutex_lock(&client->mutex);
        bool connect_pending = client->connect_pending;
        bool stopping = client->stopping;
        client->connect_pending = false;
        pthread_mutex_unlock(&client->mutex);

        if (connect_pending)
            run_attempt(client);
        if (stopping)
            return NULL;
        if (!connect_pending)
            wait_io(client, &idle, UINT64_MAX);
    }
}

static void free_client(client_state *client)
{
    /* The client owns frames still queued when no attempt retired them. */
    retire_frames(client, UINT64_MAX);
    free_event_list(client->events_head);
    free(client->host);
    free(client->name);
    free(client->ca_file);
    free(client);
}

zlink_quic_client *zlink_quic_client_create(const zlink_quic_client_config *config)
{
    if (!config || config->size < sizeof(*config) || !config->host || !*config->host ||
        !config->port || (config->server_name && !*config->server_name) ||
        (config->ca_file && !*config->ca_file)) {
        errno = EINVAL;
        return NULL;
    }

    client_state *client = calloc(1, sizeof(*client));
    if (client) {
        client->host = strdup(config->host);
        client->name = strdup(config->server_name ? config->server_name : config->host);
        client->ca_file = config->ca_file ? strdup(config->ca_file) : NULL;
        snprintf(client->service, sizeof(client->service), "%u", (unsigned)config->port);
        if (!client->host || !client->name || (config->ca_file && !client->ca_file))
            goto fail_client;
        if (pthread_mutex_init(&client->mutex, NULL) != 0)
            goto fail_client;

        client->wake = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (client->wake == -1)
            goto fail_mutex;
        if (pthread_create(&client->thread, NULL, worker, client) != 0)
            goto fail_wake;

        pthread_mutex_lock(&registry_mutex);
        uintptr_t id = next_handle;
        unsigned level = handle_top_level(id);
        bool inserted = id && insert_handle(&registry[level], id, level, client);
        if (inserted)
            ++next_handle; /* Wrap to zero permanently exhausts the registry. */
        pthread_mutex_unlock(&registry_mutex);
        if (inserted)
            return (zlink_quic_client *)id;

        pthread_mutex_lock(&client->mutex);
        client->stopping = true;
        pthread_mutex_unlock(&client->mutex);
        wake_worker(client);
        pthread_join(client->thread, NULL);
fail_wake:
        close(client->wake);
fail_mutex:
        pthread_mutex_destroy(&client->mutex);
fail_client:
        free_client(client);
    }
    errno = ENOMEM;
    return NULL;
}

int zlink_quic_client_connect(zlink_quic_client *handle, const uint8_t *token, size_t token_len)
{
    client_state *client = acquire(handle);
    if (!client)
        return -1;
    int error = 0;
    pthread_mutex_lock(&client->mutex);
    if (token_len != ZLINK_QUIC_CONNECT_TOKEN_BYTES || !token) {
        error = EINVAL;
    } else if (client->phase != CLIENT_IDLE) {
        error = EALREADY;
    } else {
        event_node *connected = calloc(1, sizeof(*connected));
        event_node *disconnected = calloc(1, sizeof(*disconnected));
        if (!connected || !disconnected) {
            free(connected);
            free(disconnected);
            error = ENOMEM;
        } else {
            encode_token_packet(client->frame, token, token_len);
            client->connected_event = connected;
            client->disconnected_event = disconnected;
            client->send_end = TOKEN_FRAME_SIZE;
            client->phase = CLIENT_CONNECTING;
            client->connect_pending = true;
            wake_worker(client);
        }
    }
    pthread_mutex_unlock(&client->mutex);
    release(client);

    if (error) {
        errno = error;
        return -1;
    }
    return 0;
}

int zlink_quic_client_send(zlink_quic_client *handle, const uint8_t *data, size_t len)
{
    client_state *client = acquire(handle);
    if (!client)
        return -1;
#ifdef ZLINK_QUIC_CLIENT_TEST
    zlink_quic_test_call_acquired();
#endif

    int result = 0;
    int error = 0;
    pthread_mutex_lock(&client->mutex);
    if (client->phase != CLIENT_CONNECTED) {
        error = ENOTCONN;
    } else if (!data || len < PACKET_PREFIX_SIZE || packet_size(data) != len) {
        error = EINVAL;
    } else if (client->send_bytes &&
               (client->send_bytes >= RELIABLE_SEND_BUDGET ||
                len > RELIABLE_SEND_BUDGET - client->send_bytes)) {
        /* One PACKET larger than the budget is accepted when nothing is
         * pending, so the client adds no frame size limit of its own. */
        result = ZLINK_QUIC_SEND_BUSY;
    } else {
        send_frame *frame = malloc(sizeof(*frame) + len);
        if (!frame) {
            error = ENOMEM;
        } else {
            frame->next = NULL;
            frame->size = len;
            frame->end = client->send_end += len;
            memcpy(frame->data, data, len);
            if (client->send_tail)
                client->send_tail->next = frame;
            else
                client->send_head = frame;
            client->send_tail = frame;
            client->send_bytes += len;
            if (!client->send_next) {
                client->send_next = frame;
                wake_worker(client);
            }
        }
    }
    pthread_mutex_unlock(&client->mutex);
    release(client);
    if (error) {
        errno = error;
        return -1;
    }
    return result;
}

int zlink_quic_client_close(zlink_quic_client *handle)
{
    client_state *client = acquire(handle);
    if (!client)
        return -1;

    pthread_mutex_lock(&client->mutex);
    if (client->phase == CLIENT_CONNECTING || client->phase == CLIENT_CONNECTED) {
        client->phase = CLIENT_CLOSING;
        wake_worker(client);
    }
    pthread_mutex_unlock(&client->mutex);
    release(client);
    return 0;
}

void zlink_quic_client_destroy(zlink_quic_client **handle)
{
    if (!handle || !*handle)
        return;

    pthread_mutex_lock(&registry_mutex);
    uintptr_t id = (uintptr_t)*handle;
    unsigned level = handle_top_level(id);
    client_state *client = lookup_handle(&registry[level], id, level, true);
    if (client) {
        client->retired = true;
#ifdef ZLINK_QUIC_CLIENT_TEST
        if (client->references)
            zlink_quic_test_destroy_waiting();
#endif
        while (client->references)
            pthread_cond_wait(&registry_changed, &registry_mutex);
    }
    pthread_mutex_unlock(&registry_mutex);
    if (!client) {
        *handle = NULL;
        errno = EFAULT;
        return;
    }

    pthread_mutex_lock(&client->mutex);
    client->stopping = true;
    pthread_mutex_unlock(&client->mutex);
    wake_worker(client);
    pthread_join(client->thread, NULL);
    close(client->wake);
    pthread_mutex_destroy(&client->mutex);
    free_client(client);
    *handle = NULL;
}

static size_t poll_events(zlink_quic_client *handle, zlink_quic_event *events,
                          zlink_quic_packet_event *packets, size_t max_events)
{
    client_state *client = acquire(handle);
    if (!client)
        return (size_t)-1;
#ifdef ZLINK_QUIC_CLIENT_TEST
    zlink_quic_test_call_acquired();
#endif
    if (max_events && !events && !packets) {
        release(client);
        errno = EINVAL;
        return (size_t)-1;
    }

    pthread_mutex_lock(&client->mutex);
    size_t count = 0;
    size_t consumed = 0;
    while (count < max_events && client->events_head) {
        event_node *node = client->events_head;
        client->events_head = node->next;
        consumed += node->event.len;
        if (packets)
            packets[count] = (zlink_quic_packet_event){.event = node->event};
        else
            events[count] = node->event;
        ++count;
        free(node);
    }
    if (!client->events_head)
        client->events_tail = NULL;
    client->receive_bytes -= consumed;
    if (consumed && (client->phase == CLIENT_CONNECTED || client->phase == CLIENT_CONNECTING)) {
        if (!client->receive_credit)
            wake_worker(client);
        client->receive_credit += consumed;
    }
    pthread_mutex_unlock(&client->mutex);
    release(client);
    return count;
}

size_t zlink_quic_client_poll(zlink_quic_client *handle, zlink_quic_event *events, size_t max_events)
{
    return poll_events(handle, events, NULL, max_events);
}

size_t zlink_quic_client_poll_packet(zlink_quic_client *handle,
                                     zlink_quic_packet_event *events, size_t max_events)
{
    return poll_events(handle, NULL, events, max_events);
}

void zlink_quic_event_release(zlink_quic_event *event)
{
    if (event) {
        free(event->data);
        memset(event, 0, sizeof(*event));
    }
}

#ifdef ZLINK_QUIC_CLIENT_TEST
/* Drive the production queue callbacks without a socket or a timing race. */
void zlink_quic_test_mark_connected(zlink_quic_client *handle)
{
    client_state *client = acquire(handle);
    pthread_mutex_lock(&client->mutex);
    client->phase = CLIENT_CONNECTED;
    client->send_end = TOKEN_FRAME_SIZE;
    pthread_mutex_unlock(&client->mutex);
    release(client);
}

void zlink_quic_test_ack(zlink_quic_client *handle, uint64_t offset, uint64_t len)
{
    client_state *client = acquire(handle);
    connection io = {.client = client};
    pthread_mutex_lock(&client->mutex);
    client->send_next = NULL; /* Simulate ngtcp2 having accepted the queued frames. */
    pthread_mutex_unlock(&client->mutex);
    acked_stream_data(NULL, 0, TOKEN_FRAME_SIZE + offset, len, &io, NULL);
    release(client);
}

int zlink_quic_test_split_receive(zlink_quic_client *handle, const uint8_t *wire, size_t len)
{
    client_state *client = acquire(handle);
    connection io = {.client = client};
    int result = 0;
    for (size_t offset = 0; offset < len && !result;) {
        size_t take = offset ? 997 : 3;
        if (take > len - offset)
            take = len - offset;
        result = read_packets(&io, wire + offset, take, false);
        offset += take;
        if (!result && offset < len && io.received_head)
            result = -1;
    }
    if (!result)
        publish_received(&io);
    free_event_list(io.reader.message);
    free_event_list(io.received_head);
    release(client);
    return result;
}
#endif
