/* SPDX-License-Identifier: MPL-2.0 */
#include "zlink_quic_client.h"
#include "zlink_quic_platform.h"

#include <ngtcp2/ngtcp2.h>
#include <ngtcp2/ngtcp2_crypto.h>
#include <ngtcp2/ngtcp2_crypto_ossl.h>
#include <openssl/err.h>
#include <openssl/rand.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <errno.h>
#include <limits.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "zlink_quic_resolver.inc"

typedef struct event_node {
    zlink_quic_event event;
    zlink_quic_packet_info info;
    union {
        struct event_node *next;
        zlink_quic_client *owner; /* Registry handle after poll transfers a message. */
    };
    uint8_t payload[];
} event_node;

enum {
    PACKET_PREFIX_SIZE = 6,
    DATAGRAM_SEQUENCE_OFFSET = 2,
    DATAGRAM_BINDING_OFFSET = 6,
    DATAGRAM_HEADER_SIZE_OFFSET = 8,
    DATAGRAM_PREFIX_SIZE = 10,
    DATAGRAM_VERSION = 1,
    UNRELIABLE_BODY_MAX = 890,
    CHANNEL_COUNT = UINT8_MAX + 1,
    /* Match the 0.36.0 UDP event queue's default slot count. */
    UNRELIABLE_RECEIVE_SLOTS = 4096,
    /* Match ZLINK_HWM_BYTES_DFLT in core/include/zlink/socket/api.h. */
    RELIABLE_SEND_BUDGET = 4096000,
    RECEIVE_WINDOW = 8192000,
    /* Keep the existing allowance for allocator headers and size-class
     * padding with the combined node and PACKET allocation. */
    RECEIVE_FRAME_OVERHEAD = sizeof(event_node) + 16 + (32 - PACKET_PREFIX_SIZE),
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

typedef struct send_frame {
    struct send_frame *next;
    uint64_t end;
    size_t size;
    uint8_t data[];
} send_frame;

typedef struct datagram {
    size_t size;
    uint8_t wire[];
} datagram;

typedef enum client_phase {
    CLIENT_IDLE,
    CLIENT_CONNECTING,
    CLIENT_CONNECTED,
    CLIENT_CLOSING
} client_phase;

typedef struct client_state {
    /* Registry mutex. */
    size_t references;
    /* Retirement is written with both mutexes held and read under either. */
    bool retired;

    /* Immutable after publication. */
    char *host;
    char *name;
    char *ca_file;
    char service[6];
    quic_platform_wake wake;
    quic_platform_thread thread;

    quic_platform_mutex mutex;
    quic_platform_cond commands_changed;
    /* Command notifications belong to the worker, not the event waiter. */
    quic_platform_cond events_changed;
    bool event_waiting;
    ngtcp2_tstamp connect_started;
    bool connect_pending;
    bool stopping;
    client_phase phase;
    send_frame *send_head;
    send_frame *send_tail;
    send_frame *send_next;
    size_t send_bytes;
    /* send returned BUSY; the next ACK that frees budget sets send_budget_ready. */
    bool send_was_busy;
    /* Budget came back after BUSY and no wait has reported it yet. Kept until a
     * wait consumes it so an ACK between BUSY and wait is not lost. */
    bool send_budget_ready;
    uint64_t send_end;
    datagram *datagrams[CHANNEL_COUNT];
    uint8_t pending_channels[CHANNEL_COUNT];
    size_t pending_channels_count;
    uint32_t next_sequence[CHANNEL_COUNT];
    size_t unreliable_body_limit;
    zlink_quic_client_stats stats;
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
    bool hold_datagrams;
    bool reject_datagrams;
    bool wait_datagram_pacing;
#endif
    event_node *connected_event;
    event_node *disconnected_event;
    event_node *events_head;
    event_node *events_tail;
    uint64_t receive_cost; /* Published reliable messages, including polled ones. */
    size_t receive_datagrams;
    uint64_t receive_credit;
} client_state;

typedef struct handle_node {
    void *slots[HANDLE_RADIX];
    unsigned occupied;
} handle_node;

static quic_platform_mutex registry_mutex = QUIC_PLATFORM_MUTEX_INITIALIZER;
static quic_platform_cond registry_changed = QUIC_PLATFORM_COND_INITIALIZER;
static handle_node registry[HANDLE_LEVELS];
static uintptr_t next_handle = 1;

#ifdef ZLINK_QUIC_CLIENT_TEST
void zlink_quic_test_call_acquired(void);
void zlink_quic_test_destroy_waiting(void);
void zlink_quic_test_worker_started(quic_platform_wake wake);
quic_platform_wake zlink_quic_test_before_wait(quic_platform_wake wake, bool has_udp);
void zlink_quic_test_event_published(void);
/* woke=false: about to sleep. woke=true: woken, mutex released; ready says
 * whether the wait predicate held at the wake. */
void zlink_quic_test_event_wait(bool woke, bool ready);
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

/* The caller holds registry_mutex. */
static client_state *acquire_locked(zlink_quic_client *handle)
{
    uintptr_t id = (uintptr_t)handle;
    unsigned level = handle_top_level(id);
    client_state *client = lookup_handle(&registry[level], id, level, false);
    if (client)
        ++client->references;
    return client;
}

static client_state *acquire(zlink_quic_client *handle)
{
    quic_platform_mutex_lock(&registry_mutex);
    client_state *client = acquire_locked(handle);
    quic_platform_mutex_unlock(&registry_mutex);
    if (!client)
        errno = EFAULT;
    return client;
}

static void release(client_state *client)
{
    quic_platform_mutex_lock(&registry_mutex);
    if (--client->references == 0 && client->retired)
        quic_platform_cond_broadcast(&registry_changed);
    quic_platform_mutex_unlock(&registry_mutex);
}

/* The caller holds client->mutex. */
static void append_events(client_state *client, event_node *first, event_node *last)
{
    if (client->events_tail)
        client->events_tail->next = first;
    else
        client->events_head = first;
    client->events_tail = last;
    if (client->event_waiting)
        quic_platform_cond_broadcast(&client->events_changed);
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
    quic_platform_socket udp;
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
    uint64_t receive_buffered_cost;
    uint64_t receive_limit;
    event_node *received_head;
    event_node *received_tail;
    uint64_t received_cost;
    size_t received_datagrams;
    size_t datagram_receive_room;
    uint32_t last_sequence[CHANNEL_COUNT];
    bool seen_sequence[CHANNEL_COUNT];
    zlink_quic_receive_drops receive_drops;
    int receive_error;
    uint8_t packet[NGTCP2_MAX_TX_UDP_PAYLOAD_SIZE];
    size_t pending;
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
    ngtcp2_tstamp test_pacing_until;
#endif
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
    COMPLETE_PEER_STREAM_END,
    RESOLUTION_PENDING
} completion;

static uint64_t packet_size(const uint8_t *prefix)
{
    uint16_t header;
    uint32_t body;
    memcpy(&header, prefix, sizeof(header));
    memcpy(&body, prefix + sizeof(header), sizeof(body));
    return PACKET_PREFIX_SIZE + (uint64_t)ntohs(header) + ntohl(body);
}

static void encode_packet(uint8_t *frame, uint16_t header_length, const uint8_t *data, size_t len)
{
    uint16_t header = htons(header_length);
    uint32_t body = htonl((uint32_t)(len - header_length));
    memcpy(frame, &header, sizeof(header));
    memcpy(frame + sizeof(header), &body, sizeof(body));
    if (len)
        memcpy(frame + PACKET_PREFIX_SIZE, data, len);
}

static void free_event_list(event_node *head)
{
    while (head) {
        event_node *next = head->next;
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
    quic_platform_mutex_lock(&client->mutex);
    const size_t previous_bytes = client->send_bytes;
    retire_frames(client, offset + len);
    if (client->send_was_busy && client->send_bytes < previous_bytes &&
        client->send_bytes < RELIABLE_SEND_BUDGET) {
        client->send_was_busy = false;
        client->send_budget_ready = true;
        quic_platform_cond_broadcast(&client->events_changed);
    }
    quic_platform_mutex_unlock(&client->mutex);
    return 0;
}

static void stage_event(connection *io, event_node *node)
{
    if (io->received_tail)
        io->received_tail->next = node;
    else
        io->received_head = node;
    io->received_tail = node;
}

static uint64_t receive_frame_cost(uint64_t wire_size)
{
    return wire_size + RECEIVE_FRAME_OVERHEAD;
}

static event_node *allocate_message(uint64_t wire_size)
{
    if (wire_size > SIZE_MAX - sizeof(event_node))
        return NULL;
    event_node *node = malloc(sizeof(*node) + (size_t)wire_size);
    if (node) {
        *node = (event_node){.event = {
            .type = ZLINK_QUIC_MESSAGE, .data = node->payload, .len = (size_t)wire_size
        }};
    }
    return node;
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

            reader->message = allocate_message(packet_size(reader->prefix));
            if (!reader->message)
                return NGTCP2_ERR_NOMEM;
            memcpy(reader->message->payload, reader->prefix, PACKET_PREFIX_SIZE);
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
            stage_event(io, node);
            const uint64_t cost = receive_frame_cost(node->event.len);
            io->received_cost += cost;
            io->receive_buffered_cost += cost;
            io->receive_frame_offset += node->event.len;
            reader->message = NULL;
            reader->used = 0;
        }
    }
    if (fin)
        return reader->used ? COMPLETE_PACKET_ERROR : COMPLETE_PEER_STREAM_END;
    return 0;
}

static int receive_datagram(ngtcp2_conn *quic, uint32_t flags, const uint8_t *wire,
                            size_t size, void *data)
{
    (void)quic;
    (void)flags;
    connection *io = data;
    if (size > DATAGRAM_PREFIX_SIZE + UNRELIABLE_BODY_MAX) {
        ++io->receive_drops.oversized_frame;
        return 0;
    }
    if (size < DATAGRAM_PREFIX_SIZE || wire[0] != DATAGRAM_VERSION) {
        ++io->receive_drops.invalid_frame;
        return 0;
    }

    uint16_t header;
    uint16_t binding;
    uint32_t sequence;
    memcpy(&header, wire + DATAGRAM_HEADER_SIZE_OFFSET, sizeof(header));
    memcpy(&binding, wire + DATAGRAM_BINDING_OFFSET, sizeof(binding));
    memcpy(&sequence, wire + DATAGRAM_SEQUENCE_OFFSET, sizeof(sequence));
    header = ntohs(header);
    sequence = ntohl(sequence);
    size_t body_size = size - DATAGRAM_PREFIX_SIZE;
    if (!header || header > body_size) {
        ++io->receive_drops.invalid_frame;
        return 0;
    }

    uint8_t channel = wire[1];
    uint32_t distance = sequence - io->last_sequence[channel];
    if (io->seen_sequence[channel] && (distance == 0 || distance >= UINT32_C(0x80000000))) {
        ++io->receive_drops.stale_sequence;
        return 0;
    }
    if (io->received_datagrams >= io->datagram_receive_room) {
        ++io->receive_drops.receive_queue_full;
        return 0;
    }

    event_node *node = allocate_message(PACKET_PREFIX_SIZE + body_size);
    if (!node) {
        ++io->receive_drops.receive_queue_full;
        return 0;
    }
    encode_packet(node->payload, header, wire + DATAGRAM_PREFIX_SIZE, body_size);
    node->event.channel = 1; /* The legacy event's unreliable transport channel. */
    node->info = (zlink_quic_packet_info){sequence, ntohs(binding), channel, 1};
    io->seen_sequence[channel] = true;
    io->last_sequence[channel] = sequence;
    stage_event(io, node);
    ++io->received_datagrams;
    return 0;
}

/* Translate the remaining receive budget to an absolute QUIC wire offset.
 * Until a PACKET prefix gives its length, reserve for the highest possible
 * frame density (empty PACKETs). A known prefix allows us to grant the
 * frame's wire bytes and use the remaining budget for unknown frames. */
static int extend_receive_credit(connection *io)
{
    uint64_t room = io->receive_buffered_cost < RECEIVE_WINDOW
        ? RECEIVE_WINDOW - io->receive_buffered_cost : 0;
    uint64_t limit = io->receive_frame_offset;
    if (io->reader.message) {
        const uint64_t wire_size = io->reader.message->event.len;
        const uint64_t cost = receive_frame_cost(wire_size);
        if (cost <= room) {
            limit += wire_size;
            room -= cost;
        } else {
            uint64_t advance = room > RECEIVE_FRAME_OVERHEAD
                ? room - RECEIVE_FRAME_OVERHEAD : 0;
            /* Once earlier frames have been released, advance as the oversized
             * frame arrives. Credit for the next frame waits for its release. */
            if (io->receive_buffered_cost == 0) {
                advance += io->reader.used;
                if (advance > wire_size)
                    advance = wire_size;
            }
            limit += advance;
            room = 0;
        }
    }
    limit += room / receive_frame_cost(PACKET_PREFIX_SIZE) * PACKET_PREFIX_SIZE;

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

/* The path MTU is a UDP payload limit. Reserve a short header with the
 * current DCID, a full packet number and a 16-byte AEAD tag. DATAGRAM adds
 * its type and a one- or two-byte length for the supported payload range. */
static size_t unreliable_body_limit(size_t udp_payload, size_t dcid_size)
{
    size_t overhead = 1 + dcid_size + 4 + 16 + 1 + 1;
    if (udp_payload <= overhead + DATAGRAM_PREFIX_SIZE)
        return 0;
    size_t payload = udp_payload - overhead;
    if (payload >= 64)
        --payload;
    size_t body_limit = payload - DATAGRAM_PREFIX_SIZE;
    return body_limit < UNRELIABLE_BODY_MAX ? body_limit : UNRELIABLE_BODY_MAX;
}

static client_phase publish_received(connection *io)
{
    client_state *client = io->client;
    quic_platform_mutex_lock(&client->mutex);
    client->stats.receive_drops.stale_sequence += io->receive_drops.stale_sequence;
    client->stats.receive_drops.invalid_frame += io->receive_drops.invalid_frame;
    client->stats.receive_drops.oversized_frame += io->receive_drops.oversized_frame;
    client->stats.receive_drops.receive_queue_full += io->receive_drops.receive_queue_full;
    io->receive_drops = (zlink_quic_receive_drops){0};
    if (io->quic)
        client->unreliable_body_limit = unreliable_body_limit(
            ngtcp2_conn_get_path_max_tx_udp_payload_size2(io->quic),
            ngtcp2_conn_get_dcid2(io->quic)->datalen);
    if (io->stream >= 0 && client->phase == CLIENT_CONNECTING && !client->stopping) {
        client->phase = CLIENT_CONNECTED;
        event_node *node = client->connected_event;
        client->connected_event = NULL;
        node->event.type = ZLINK_QUIC_CONNECTED;
        append_events(client, node, node);
    }
    if (client->phase == CLIENT_CONNECTED && io->received_head) {
        client->receive_cost += io->received_cost;
        client->receive_datagrams += io->received_datagrams;
        append_events(client, io->received_head, io->received_tail);
        io->received_head = io->received_tail = NULL;
        io->received_cost = 0;
        io->received_datagrams = 0;
    }
    const client_phase phase = client->phase;
    quic_platform_mutex_unlock(&client->mutex);
    return phase;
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

static int open_udp(connection *io, const struct addrinfo *addresses)
{
    for (const struct addrinfo *addr = addresses; addr; addr = addr->ai_next) {
        quic_platform_socklen local_len = sizeof(io->local);
        io->udp = resolver_open_udp(addr->ai_family, addr->ai_addr,
                                    (quic_platform_socklen)addr->ai_addrlen, &io->local, &local_len);
        if (io->udp == QUIC_PLATFORM_INVALID_SOCKET)
            continue;
        memcpy(&io->remote, addr->ai_addr, addr->ai_addrlen);
        io->path.local.addr = (struct sockaddr *)&io->local;
        io->path.local.addrlen = local_len;
        io->path.remote.addr = (struct sockaddr *)&io->remote;
        io->path.remote.addrlen = (ngtcp2_socklen)addr->ai_addrlen;
        break;
    }
    return io->udp == QUIC_PLATFORM_INVALID_SOCKET ? COMPLETE_UDP_ERROR : 0;
}

static int load_trust(SSL_CTX *context, const char *ca_file)
{
    if (ca_file)
        return SSL_CTX_load_verify_locations(context, ca_file, NULL);
    if (getenv(X509_get_default_cert_file_env()) || getenv(X509_get_default_cert_dir_env()))
        return SSL_CTX_set_default_verify_paths(context);

    const char *bundle = quic_platform_default_ca_bundle();
    return bundle ? SSL_CTX_load_verify_locations(context, bundle, NULL)
                  : SSL_CTX_set_default_verify_paths(context);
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

    X509_VERIFY_PARAM *verify = SSL_get0_param(io->tls);
    if (quic_platform_is_ip_literal(client->name)) {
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

static int open_quic(connection *io, ngtcp2_tstamp started, ngtcp2_duration timeout)
{
    static const ngtcp2_callbacks callbacks = {
        .client_initial = ngtcp2_crypto_client_initial_cb,
        .recv_crypto_data = ngtcp2_crypto_recv_crypto_data_cb,
        .recv_stream_data = receive_stream_data,
        .recv_datagram = receive_datagram,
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
    settings.handshake_timeout = timeout;

    ngtcp2_transport_params params;
    ngtcp2_transport_params_default(&params);
    params.max_idle_timeout = IDLE_SECONDS * NGTCP2_SECONDS;
    params.max_datagram_frame_size = NGTCP2_MAX_UDP_PAYLOAD_SIZE;
    /* A zero transport window disables ngtcp2's quarter-window batching.
     * Once the stream opens, advertise the receive window with offset updates.
     * This lets the final update reach exactly an oversized frame's end. */
    client_state *client = io->client;
    quic_platform_mutex_lock(&client->mutex);
    io->receive_buffered_cost = client->receive_cost;
    client->receive_credit = 0;
    quic_platform_mutex_unlock(&client->mutex);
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
    if (io->udp != QUIC_PLATFORM_INVALID_SOCKET)
        quic_platform_udp_close(io->udp);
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

static int wait_io(client_state *client, quic_platform_udp_wait *udp, ngtcp2_tstamp expiry)
{
    const ngtcp2_tstamp now = quic_platform_monotonic_ns();
    int timeout = -1;
    if (expiry != UINT64_MAX) {
        uint64_t remaining = expiry > now ? expiry - now : 0;
        uint64_t ms = remaining / NGTCP2_MILLISECONDS + (remaining % NGTCP2_MILLISECONDS != 0);
        timeout = ms > INT_MAX ? INT_MAX : (int)ms;
    }

    bool wake_ready;
    quic_platform_wake wake = client->wake;
#ifdef ZLINK_QUIC_CLIENT_TEST
    wake = zlink_quic_test_before_wait(wake, udp->socket != QUIC_PLATFORM_INVALID_SOCKET);
#endif
    quic_platform_result result = quic_platform_wait(wake, udp, timeout, &wake_ready);
    if (wake_ready)
        quic_platform_wake_clear(wake);
    return result == QUIC_PLATFORM_FATAL ? COMPLETE_UDP_ERROR : 0;
}

/* Sample completion first so the decision checks the clock at or after that
 * sample, with close serialized by the client mutex. */
static int resolution_outcome(client_state *client, ngtcp2_tstamp deadline,
                              bool ready, const struct addrinfo *addresses, int wait_error)
{
    quic_platform_mutex_lock(&client->mutex);
    int result = RESOLUTION_PENDING;
    if (client->phase == CLIENT_CLOSING || client->stopping)
        result = COMPLETE_APP_CLOSE;
    else if (quic_platform_monotonic_ns() >= deadline)
        result = NGTCP2_ERR_HANDSHAKE_TIMEOUT;
    else if (wait_error)
        result = wait_error;
    else if (ready)
        result = addresses ? 0 : COMPLETE_UDP_ERROR;
    quic_platform_mutex_unlock(&client->mutex);
    return result;
}

static int resolve_udp(connection *io, ngtcp2_tstamp deadline)
{
    client_state *client = io->client;
    struct addrinfo *addresses = NULL;
    int result = resolution_outcome(client, deadline, false, NULL, 0);
    if (result != RESOLUTION_PENDING)
        return result;

    resolver_request *request = resolver_start(client->host, client->service,
                                               client->wake, &addresses);
    quic_platform_udp_wait idle = {.socket = QUIC_PLATFORM_INVALID_SOCKET};
    int wait_error = 0;
    for (;;) {
        const bool ready = !request || resolver_take(request, &addresses);
        result = resolution_outcome(client, deadline, ready, addresses, wait_error);
        if (result != RESOLUTION_PENDING)
            break;
        wait_error = wait_io(client, &idle, deadline);
    }
    resolver_cancel(request);
    if (result == 0)
        result = open_udp(io, addresses);
    if (addresses)
        resolver_free_addresses(addresses);
    return result;
}

static io_commands take_io_commands(connection *io)
{
    client_state *client = io->client;
    quic_platform_mutex_lock(&client->mutex);
    io_commands commands = {
        .phase = client->stopping ? CLIENT_CLOSING : client->phase,
        .send_next = client->send_next
    };
    io->datagram_receive_room = UNRELIABLE_RECEIVE_SLOTS - client->receive_datagrams;
    if (io->stream >= 0) {
        io->receive_buffered_cost -= client->receive_credit;
        client->receive_credit = 0;
    }
    quic_platform_mutex_unlock(&client->mutex);
    return commands;
}

static int send_udp(quic_platform_socket socket, const uint8_t *packet, size_t size, bool *sent)
{
    quic_platform_result result = quic_platform_udp_send(socket, packet, size);
    *sent = result == QUIC_PLATFORM_OK;
    return result == QUIC_PLATFORM_FATAL ? COMPLETE_UDP_ERROR : 0;
}

static int send_pending(connection *io)
{
    bool sent;
    int result = send_udp(io->udp, io->packet, io->pending, &sent);
    if (sent)
        io->pending = 0;
    return result;
}

static int transmit_stream(connection *io, send_frame *next, ngtcp2_tstamp now, bool *progress)
{
    *progress = false;
    if (!io->pending) {
        client_state *client = io->client;
        ngtcp2_vec bytes = {0};
        if (next) {
            bytes.len = (size_t)(next->end - io->send_offset);
            bytes.base = next->data + (next->size - bytes.len);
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
            if (next && io->send_offset == next->end) {
                quic_platform_mutex_lock(&client->mutex);
                client->send_next = next->next;
                quic_platform_mutex_unlock(&client->mutex);
            }
        }
        if (size < 0)
            return (int)size;
        if (size == 0)
            return 0;
        io->pending = (size_t)size;
    }

    int result = send_pending(io);
    *progress = result == 0 && io->pending == 0;
    return result;
}

typedef struct datagram_batch {
    datagram *frames[CHANNEL_COUNT];
    size_t count;
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
    bool reject;
#endif
} datagram_batch;

/* The caller holds client->mutex. A detached candidate is never requeued. */
static void take_datagrams(client_state *client, datagram_batch *batch)
{
    batch->count = client->pending_channels_count;
    for (size_t i = 0; i < batch->count; ++i) {
        uint8_t channel = client->pending_channels[i];
        batch->frames[i] = client->datagrams[channel];
        client->datagrams[channel] = NULL;
    }
    client->pending_channels_count = 0;
}

static void free_datagrams(const datagram_batch *batch)
{
    for (size_t i = 0; i < batch->count; ++i)
        free(batch->frames[i]);
}

static int transmit_datagrams(connection *io, const datagram_batch *batch,
                              ngtcp2_tstamp now, bool *progress)
{
    uint8_t packet[NGTCP2_MAX_TX_UDP_PAYLOAD_SIZE];
    uint64_t accepted = 0;
    uint64_t sent = 0;
    int result = 0;
    for (size_t i = 0; i < batch->count; ++i) {
        datagram *frame = batch->frames[i];
        ngtcp2_vec bytes = {.base = frame->wire, .len = frame->size};
        int included = 0;
        ngtcp2_ssize size;
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
        /* Simulate the write result when the congestion window is closed. */
        if (batch->reject)
            size = 0;
        else
#endif
        size = ngtcp2_conn_writev_datagram(
            io->quic, NULL, NULL, packet, sizeof(packet), &included,
            NGTCP2_WRITE_DATAGRAM_FLAG_NONE, 0, &bytes, 1, now);
        if (size == NGTCP2_ERR_INVALID_ARGUMENT)
            continue; /* The peer's DATAGRAM frame limit is smaller. */
        if (size < 0) {
            result = (int)size;
            break;
        }
        accepted += included != 0;
        if (size > 0) {
            /* A rejected DATAGRAM may still have produced a QUIC control packet.
             * QUIC recovers retransmittable frames if this socket write blocks. */
            bool written;
            result = send_udp(io->udp, packet, (size_t)size, &written);
            if (result)
                break;
            sent += written && included;
            *progress |= written;
        }
    }

    client_state *client = io->client;
    quic_platform_mutex_lock(&client->mutex);
    client->stats.datagram_accepted += accepted;
    client->stats.udp_sent += sent;
    client->stats.unreliable_dropped += batch->count - sent;
    quic_platform_mutex_unlock(&client->mutex);
    return result;
}

static int transmit(connection *io, send_frame *next, ngtcp2_tstamp now, bool *progress)
{
    /* Give the reliable stream one write first, then offer each channel's
     * latest candidate once using whatever congestion budget remains. */
    int result = transmit_stream(io, next, now, progress);
    if (result)
        return result;

    client_state *client = io->client;
    datagram_batch batch;
    batch.count = 0;
    quic_platform_mutex_lock(&client->mutex);
    if (client->phase == CLIENT_CONNECTED && !client->stopping
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
        && !client->hold_datagrams
        && (!client->wait_datagram_pacing
            || (!*progress && !io->pending && now >= io->test_pacing_until))
#endif
    ) {
        take_datagrams(client, &batch);
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
        batch.reject = client->reject_datagrams;
#endif
    }
    quic_platform_mutex_unlock(&client->mutex);

    if (batch.count) {
        result = transmit_datagrams(io, &batch, now, progress);
        free_datagrams(&batch);
    }
    if (!io->pending || *progress) {
#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
        const ngtcp2_tstamp expiry_before = ngtcp2_conn_get_expiry2(io->quic);
        ngtcp2_conn_update_pkt_tx_time(io->quic, quic_platform_monotonic_ns());
        const ngtcp2_tstamp expiry_after = ngtcp2_conn_get_expiry2(io->quic);
        if (expiry_after < expiry_before)
            io->test_pacing_until = expiry_after;
#else
        ngtcp2_conn_update_pkt_tx_time(io->quic, quic_platform_monotonic_ns());
#endif
    }
    return result;
}

static int receive_packets(connection *io, bool *read_ready)
{
    uint8_t packet[NGTCP2_MAX_TX_UDP_PAYLOAD_SIZE];
    for (unsigned i = 0; i < UDP_READ_BATCH; ++i) {
        size_t received;
        quic_platform_result status =
            quic_platform_udp_receive(io->udp, packet, sizeof(packet), &received);
        if (status == QUIC_PLATFORM_INTERRUPTED)
            continue;
        if (status != QUIC_PLATFORM_OK) {
            *read_ready = false;
            return status == QUIC_PLATFORM_WOULD_BLOCK ? 0 : COMPLETE_UDP_ERROR;
        }
        if (received == 0)
            continue;
        ngtcp2_pkt_info info = {0};
        int result = ngtcp2_conn_read_pkt(io->quic, &io->path, &info, packet,
                                         received, quic_platform_monotonic_ns());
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

    const bool handshake_completed = ngtcp2_conn_get_handshake_completed2(io->quic);
    ngtcp2_duration period = 3 * ngtcp2_conn_get_pto2(io->quic);
    ngtcp2_tstamp end = quic_platform_monotonic_ns() + period;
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
            io->quic, NULL, NULL, io->packet, sizeof(io->packet), &error,
            quic_platform_monotonic_ns());
        if (size > 0)
            io->pending = (size_t)size;
    }

    /* Ignore inbound traffic in closing and draining. Only the last close
     * packet can still be pending on the nonblocking UDP socket. */
    for (;;) {
        if (io->pending) {
            if (send_pending(io) != 0)
                io->pending = 0;
            else if (!io->pending)
                end = quic_platform_monotonic_ns() + period;
        }
        /* RFC 9000 section 10.2: endpoints "able to close the UDP socket, MAY end these
         * states earlier". The caller closes this attempt's socket on return, so only a
         * live handle whose handshake completed waits for the period. An unsent close packet
         * always waits for the socket, within the same period. */
        quic_platform_mutex_lock(&client->mutex);
        const bool wait = io->pending || (handshake_completed && !client->retired);
        quic_platform_mutex_unlock(&client->mutex);
        if (!wait || quic_platform_monotonic_ns() >= end)
            return;
        quic_platform_udp_wait udp = {
            .socket = io->pending ? io->udp : QUIC_PLATFORM_INVALID_SOCKET,
            .want_write = true
        };
        if (wait_io(client, &udp, end) != 0)
            return;
    }
}

#ifdef ZLINK_QUIC_CLIENT_DNS_TEST
uint64_t zlink_quic_test_dns_timeout_ns(void);
#endif

static void run_attempt(client_state *client, ngtcp2_tstamp started)
{
    connection io = {.client = client, .udp = QUIC_PLATFORM_INVALID_SOCKET, .stream = -1};
#ifdef ZLINK_QUIC_CLIENT_DNS_TEST
    const ngtcp2_duration timeout = zlink_quic_test_dns_timeout_ns();
#else
    const ngtcp2_duration timeout = HANDSHAKE_SECONDS * NGTCP2_SECONDS;
#endif
    client_phase phase = CLIENT_CONNECTING;
    int result = resolve_udp(&io, started + timeout);
    if (result == 0)
        result = open_tls(&io, client);
    if (result == 0)
        result = open_quic(&io, started, timeout);

    zlink_quic_disconnect_reason reason = 0;
    quic_platform_udp_wait udp = {.socket = io.udp, .want_read = true};
    while (result == 0) {
        const io_commands commands = take_io_commands(&io);
        phase = commands.phase;
        if (phase == CLIENT_CLOSING) {
            result = COMPLETE_APP_CLOSE;
            break;
        }

        if (udp.read_ready) {
            result = receive_packets(&io, &udp.read_ready);
            publish_received(&io);
            if (result)
                break;
        }

        const ngtcp2_tstamp now = quic_platform_monotonic_ns();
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
            if (result == 0)
                phase = publish_received(&io);
            else if (result == NGTCP2_ERR_STREAM_ID_BLOCKED)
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
        result = transmit(&io, commands.send_next, quic_platform_monotonic_ns(), &progress);
        if (result)
            break;
        if (!progress && !udp.read_ready) {
            udp.want_write = io.pending != 0;
            result = wait_io(client, &udp, ngtcp2_conn_get_expiry2(io.quic));
        }
    }

    quic_platform_mutex_lock(&client->mutex);
    client->phase = CLIENT_CLOSING;
    datagram_batch discarded;
    take_datagrams(client, &discarded);
    client->stats.unreliable_dropped += discarded.count;
    quic_platform_mutex_unlock(&client->mutex);
    free_datagrams(&discarded);
    if (!reason)
        reason = disconnect_reason(&io, result, phase == CLIENT_CONNECTED);
    finish_quic(&io, client, result, reason);
    free_connection(&io);
    quic_platform_mutex_lock(&client->mutex);
    retire_frames(client, UINT64_MAX);
    client->send_next = NULL;
    client->send_was_busy = false;
    client->send_budget_ready = false;
    event_node *node = client->disconnected_event;
    client->disconnected_event = NULL;
    free(client->connected_event);
    client->connected_event = NULL;
    node->event.type = ZLINK_QUIC_DISCONNECTED;
    node->event.reason = reason;
    node->event.denied = reason == ZLINK_QUIC_REFUSED;
    client->phase = CLIENT_IDLE;
    append_events(client, node, node);
    quic_platform_mutex_unlock(&client->mutex);
}

static void *worker(void *data)
{
    client_state *client = data;
#ifdef ZLINK_QUIC_CLIENT_TEST
    zlink_quic_test_worker_started(client->wake);
#endif
    for (;;) {
        quic_platform_mutex_lock(&client->mutex);
        /* Idle only has command predicates. The transport wake is for an
         * active attempt and can be permanently broken after an I/O failure. */
        while (!client->connect_pending && !client->stopping)
            quic_platform_cond_wait(&client->commands_changed, &client->mutex);
        const bool connect_pending = client->connect_pending;
        const ngtcp2_tstamp started = client->connect_started;
        client->connect_pending = false;
        quic_platform_mutex_unlock(&client->mutex);

        if (!connect_pending)
            return NULL;
        run_attempt(client, started);
    }
}

static void stop_worker(client_state *client)
{
    quic_platform_mutex_lock(&client->mutex);
    client->stopping = true;
    quic_platform_cond_broadcast(&client->commands_changed);
    quic_platform_mutex_unlock(&client->mutex);
    quic_platform_wake_post(client->wake);
    quic_platform_thread_join(client->thread);
}

static char *copy_string(const char *value)
{
    const size_t size = strlen(value) + 1;
    char *copy = malloc(size);
    return copy ? memcpy(copy, value, size) : NULL;
}

static void free_client(client_state *client)
{
    /* The client owns frames still queued when no attempt retired them. */
    retire_frames(client, UINT64_MAX);
    datagram_batch discarded;
    take_datagrams(client, &discarded);
    free_datagrams(&discarded);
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
        (config->ca_file ? !*config->ca_file : QUIC_PLATFORM_REQUIRES_CA)) {
        errno = EINVAL;
        return NULL;
    }

    client_state *client = calloc(1, sizeof(*client));
    if (client) {
        client->host = copy_string(config->host);
        client->name = copy_string(config->server_name ? config->server_name : config->host);
        client->ca_file = config->ca_file ? copy_string(config->ca_file) : NULL;
        snprintf(client->service, sizeof(client->service), "%u", (unsigned)config->port);
        if (!client->host || !client->name || (config->ca_file && !client->ca_file))
            goto fail_client;
        if (!quic_platform_mutex_init(&client->mutex))
            goto fail_client;

        if (!quic_platform_cond_init(&client->commands_changed))
            goto fail_mutex;

        if (!quic_platform_cond_init(&client->events_changed))
            goto fail_commands_cond;

        client->wake = quic_platform_wake_create();
        if (client->wake == QUIC_PLATFORM_INVALID_WAKE)
            goto fail_events_cond;
        if (!quic_platform_thread_create(&client->thread, worker, client))
            goto fail_wake;

        quic_platform_mutex_lock(&registry_mutex);
        uintptr_t id = next_handle;
        unsigned level = handle_top_level(id);
        bool inserted = id && insert_handle(&registry[level], id, level, client);
        if (inserted)
            ++next_handle; /* Wrap to zero permanently exhausts the registry. */
        quic_platform_mutex_unlock(&registry_mutex);
        if (inserted)
            return (zlink_quic_client *)id;

        stop_worker(client);
fail_wake:
        quic_platform_wake_destroy(client->wake);
fail_events_cond:
        quic_platform_cond_destroy(&client->events_changed);
fail_commands_cond:
        quic_platform_cond_destroy(&client->commands_changed);
fail_mutex:
        quic_platform_mutex_destroy(&client->mutex);
fail_client:
        free_client(client);
    }
    errno = ENOMEM;
    return NULL;
}

int zlink_quic_client_connect(zlink_quic_client *handle)
{
    const ngtcp2_tstamp started = quic_platform_monotonic_ns();
    client_state *client = acquire(handle);
    if (!client)
        return -1;
    int error = 0;
    quic_platform_mutex_lock(&client->mutex);
    if (client->phase != CLIENT_IDLE) {
        error = EALREADY;
    } else {
        event_node *connected = calloc(1, sizeof(*connected));
        event_node *disconnected = calloc(1, sizeof(*disconnected));
        if (!connected || !disconnected) {
            free(connected);
            free(disconnected);
            error = ENOMEM;
        } else {
            memset(client->next_sequence, 0, sizeof(client->next_sequence));
            client->connected_event = connected;
            client->disconnected_event = disconnected;
            client->send_end = 0;
            client->phase = CLIENT_CONNECTING;
            client->connect_started = started;
            client->connect_pending = true;
            quic_platform_cond_broadcast(&client->commands_changed);
        }
    }
    quic_platform_mutex_unlock(&client->mutex);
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
    quic_platform_mutex_lock(&client->mutex);
    if (client->phase != CLIENT_CONNECTED) {
        error = ENOTCONN;
    } else if (!data || len < PACKET_PREFIX_SIZE || packet_size(data) != len) {
        error = EINVAL;
    } else if (client->send_bytes &&
               (client->send_bytes >= RELIABLE_SEND_BUDGET ||
                len > RELIABLE_SEND_BUDGET - client->send_bytes)) {
        /* One PACKET larger than the budget is accepted when nothing is
         * pending, so the client adds no frame size limit of its own. */
        client->send_was_busy = true;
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
                quic_platform_wake_post(client->wake);
            }
        }
    }
    quic_platform_mutex_unlock(&client->mutex);
    release(client);
    if (error) {
        errno = error;
        return -1;
    }
    return result;
}

#ifdef ZLINK_QUIC_CLIENT_TEST
void *zlink_quic_test_alloc_datagram(size_t size);
#endif

zlink_quic_submit_result zlink_quic_client_send_unreliable(
    zlink_quic_client *handle, uint8_t channel, uint16_t binding_generation,
    uint16_t header_length, const uint8_t *body, size_t body_size)
{
    client_state *client = acquire(handle);
    if (!client)
        return ZLINK_QUIC_SUBMIT_INVALID_HANDLE;

#ifdef ZLINK_QUIC_CLIENT_TEST
    zlink_quic_test_call_acquired();
#endif
    int saved_errno = errno;
    zlink_quic_submit_result result = ZLINK_QUIC_SUBMIT_OK;
    quic_platform_mutex_lock(&client->mutex);
    if (body_size > (client->phase == CLIENT_CONNECTED
                       ? client->unreliable_body_limit : UNRELIABLE_BODY_MAX)) {
        result = ZLINK_QUIC_SUBMIT_MESSAGE_TOO_LARGE;
        saved_errno = EMSGSIZE;
    } else if (!body || !header_length || header_length > body_size) {
        result = ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT;
        saved_errno = EINVAL;
    } else if (client->phase != CLIENT_CONNECTED) {
        result = ZLINK_QUIC_SUBMIT_NOT_CONNECTED;
        saved_errno = ENOTCONN;
    } else {
        size_t wire_size = DATAGRAM_PREFIX_SIZE + body_size;
#ifdef ZLINK_QUIC_CLIENT_TEST
        datagram *frame = zlink_quic_test_alloc_datagram(sizeof(*frame) + wire_size);
#else
        datagram *frame = malloc(sizeof(*frame) + wire_size);
#endif
        if (!frame) {
            result = ZLINK_QUIC_SUBMIT_OUT_OF_MEMORY;
            saved_errno = ENOMEM;
        } else {
            uint32_t sequence = htonl(client->next_sequence[channel]++);
            uint16_t binding = htons(binding_generation);
            uint16_t header = htons(header_length);
            frame->size = wire_size;
            frame->wire[0] = DATAGRAM_VERSION;
            frame->wire[1] = channel;
            memcpy(frame->wire + DATAGRAM_SEQUENCE_OFFSET, &sequence, sizeof(sequence));
            memcpy(frame->wire + DATAGRAM_BINDING_OFFSET, &binding, sizeof(binding));
            memcpy(frame->wire + DATAGRAM_HEADER_SIZE_OFFSET, &header, sizeof(header));
            memcpy(frame->wire + DATAGRAM_PREFIX_SIZE, body, body_size);
            bool was_empty = client->pending_channels_count == 0;
            if (!client->datagrams[channel])
                client->pending_channels[client->pending_channels_count++] = channel;
            free(client->datagrams[channel]);
            client->datagrams[channel] = frame;
            ++client->stats.unreliable_queued;
            if (was_empty)
                quic_platform_wake_post(client->wake);
        }
    }
    quic_platform_mutex_unlock(&client->mutex);
    release(client);
    errno = saved_errno;
    return result;
}

int zlink_quic_client_get_stats(zlink_quic_client *handle, zlink_quic_client_stats *stats)
{
    client_state *client = acquire(handle);
    if (!client)
        return -1;
    if (!stats || stats->size < sizeof(*stats)) {
        release(client);
        errno = EINVAL;
        return -1;
    }

    quic_platform_mutex_lock(&client->mutex);
    *stats = client->stats;
    stats->size = sizeof(*stats);
    quic_platform_mutex_unlock(&client->mutex);
    release(client);
    return 0;
}

int zlink_quic_client_close(zlink_quic_client *handle)
{
    client_state *client = acquire(handle);
    if (!client)
        return -1;

#ifdef ZLINK_QUIC_CLIENT_TEST
    zlink_quic_test_call_acquired();
#endif
    quic_platform_mutex_lock(&client->mutex);
    if (client->phase == CLIENT_CONNECTING || client->phase == CLIENT_CONNECTED) {
        client->phase = CLIENT_CLOSING;
        quic_platform_wake_post(client->wake);
    }
    quic_platform_mutex_unlock(&client->mutex);
    release(client);
    return 0;
}

void zlink_quic_client_destroy(zlink_quic_client **handle)
{
    if (!handle || !*handle)
        return;

    quic_platform_mutex_lock(&registry_mutex);
    uintptr_t id = (uintptr_t)*handle;
    unsigned level = handle_top_level(id);
    client_state *client = lookup_handle(&registry[level], id, level, true);
    if (client) {
        /* Publish retirement and cancel a pending attempt before draining ABI calls.
         * Registry operations never acquire the registry with client->mutex held. */
        quic_platform_mutex_lock(&client->mutex);
        client->retired = true;
        if (client->event_waiting)
            quic_platform_cond_broadcast(&client->events_changed);
        if (client->phase == CLIENT_CONNECTING) {
            client->phase = CLIENT_CLOSING;
            quic_platform_wake_post(client->wake);
        }
        quic_platform_mutex_unlock(&client->mutex);
#ifdef ZLINK_QUIC_CLIENT_TEST
        if (client->references)
            zlink_quic_test_destroy_waiting();
#endif
        while (client->references)
            quic_platform_cond_wait(&registry_changed, &registry_mutex);
    }
    quic_platform_mutex_unlock(&registry_mutex);
    if (!client) {
        *handle = NULL;
        errno = EFAULT;
        return;
    }

    stop_worker(client);
    quic_platform_wake_destroy(client->wake);
    quic_platform_cond_destroy(&client->events_changed);
    quic_platform_cond_destroy(&client->commands_changed);
    quic_platform_mutex_destroy(&client->mutex);
    free_client(client);
    *handle = NULL;
}

int zlink_quic_client_wait(zlink_quic_client *client, uint32_t timeout_ms)
{
    client_state *state = acquire(client);
    if (!state)
        return -1;

    quic_platform_mutex_lock(&state->mutex);
    int error = 0;
    /* An overlapping call fails with EBUSY and leaves the wait state alone:
     * the restored budget belongs to the waiter. */
    const bool overlapped = state->event_waiting;
    if (overlapped) {
        error = EBUSY;
    } else if (!state->retired && !state->events_head && timeout_ms) {
        const uint64_t deadline =
            quic_platform_monotonic_ns() + (uint64_t)timeout_ms * UINT64_C(1000000);
        state->event_waiting = true;
        while (!state->retired && !state->events_head && !state->send_budget_ready &&
               quic_platform_monotonic_ns() < deadline) {
#ifdef ZLINK_QUIC_CLIENT_TEST
            zlink_quic_test_event_wait(false, false);
#endif
            const int result =
                quic_platform_cond_wait_until(&state->events_changed, &state->mutex, deadline);
#ifdef ZLINK_QUIC_CLIENT_TEST
            if (result == 0) {
                /* Open the gap between a wake and the predicate check so a
                 * test can run an overlapping call in it. */
                const bool ready =
                    state->retired || state->events_head || state->send_budget_ready;
                quic_platform_mutex_unlock(&state->mutex);
                zlink_quic_test_event_wait(true, ready);
                quic_platform_mutex_lock(&state->mutex);
            }
#endif
            if (result != 0 && result != ETIMEDOUT) {
                error = result;
                break;
            }
        }
        state->event_waiting = false;
    }
    if (state->retired)
        error = EFAULT;
    /* Returning reports a restored budget once; the caller retries its send. */
    if (!overlapped)
        state->send_budget_ready = false;
    const int ready = state->events_head != NULL;
    quic_platform_mutex_unlock(&state->mutex);
    release(state);
    if (error) {
        errno = error;
        return -1;
    }
    return ready;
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

    quic_platform_mutex_lock(&client->mutex);
    size_t count = 0;
    while (count < max_events && client->events_head) {
        event_node *node = client->events_head;
        client->events_head = node->next;
        if (node->info.unreliable) {
            --client->receive_datagrams;
            if (!packets) {
                ++client->stats.receive_drops.discarded_by_legacy_poll;
                free(node);
                continue;
            }
        }
        if (packets)
            packets[count] = (zlink_quic_packet_event){.event = node->event, .info = node->info};
        else
            events[count] = node->event;
        ++count;
        if (node->event.data)
            node->owner = node->info.unreliable ? NULL : handle;
        else
            free(node);
    }
    if (!client->events_head)
        client->events_tail = NULL;
    quic_platform_mutex_unlock(&client->mutex);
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
    if (!event)
        return;

    /* Detach the allocation once, even when two calls target the same event.
     * A registry reference keeps the client and its wake alive through release. */
    quic_platform_mutex_lock(&registry_mutex);
    event_node *node = event->data
        ? (event_node *)(event->data - offsetof(event_node, payload)) : NULL;
    client_state *client = node && node->owner ? acquire_locked(node->owner) : NULL;
    memset(event, 0, sizeof(*event));
    quic_platform_mutex_unlock(&registry_mutex);

    const uint64_t cost = client ? receive_frame_cost(node->event.len) : 0;
    free(node);
    if (client) {
        quic_platform_mutex_lock(&client->mutex);
        if (!client->retired) {
            client->receive_cost -= cost;
            if (client->phase == CLIENT_CONNECTED || client->phase == CLIENT_CONNECTING) {
                const bool post_wake = client->receive_credit == 0;
                client->receive_credit += cost;
                if (post_wake)
                    quic_platform_wake_post(client->wake);
            }
        }
        quic_platform_mutex_unlock(&client->mutex);
        release(client);
    }
}

#ifdef ZLINK_QUIC_CLIENT_TEST
/* Drive the production queue callbacks without a socket or a timing race. */
void zlink_quic_test_mark_connected(zlink_quic_client *handle)
{
    client_state *client = acquire(handle);
    quic_platform_mutex_lock(&client->mutex);
    client->phase = CLIENT_CONNECTED;
    quic_platform_mutex_unlock(&client->mutex);
    release(client);
}

void zlink_quic_test_set_path(zlink_quic_client *handle, size_t mtu, size_t dcid_size)
{
    client_state *client = acquire(handle);
    quic_platform_mutex_lock(&client->mutex);
    client->unreliable_body_limit = unreliable_body_limit(mtu, dcid_size);
    quic_platform_mutex_unlock(&client->mutex);
    release(client);
}

size_t zlink_quic_test_take_datagrams(zlink_quic_client *handle, uint8_t *first, size_t max_size)
{
    client_state *client = acquire(handle);
    datagram_batch batch;
    quic_platform_mutex_lock(&client->mutex);
    take_datagrams(client, &batch);
    quic_platform_mutex_unlock(&client->mutex);
    if (batch.count && batch.frames[0]->size <= max_size)
        memcpy(first, batch.frames[0]->wire, batch.frames[0]->size);
    free_datagrams(&batch);
    release(client);
    return batch.count;
}

void zlink_quic_test_receive_datagrams(zlink_quic_client *handle, const uint8_t *const *wire,
                                     const size_t *sizes, size_t count)
{
    client_state *client = acquire(handle);
    connection io = {.client = client, .stream = -1};
    take_io_commands(&io);
    for (size_t i = 0; i < count; ++i)
        receive_datagram(NULL, 0, wire[i], sizes[i], &io);
    publish_received(&io);
    free_event_list(io.received_head);
    release(client);
}

void zlink_quic_test_ack(zlink_quic_client *handle, uint64_t offset, uint64_t len)
{
    client_state *client = acquire(handle);
    connection io = {.client = client};
    quic_platform_mutex_lock(&client->mutex);
    client->send_next = NULL; /* Simulate ngtcp2 having accepted the queued frames. */
    quic_platform_mutex_unlock(&client->mutex);
    acked_stream_data(NULL, 0, offset, len, &io, NULL);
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

#ifdef ZLINK_QUIC_CLIENT_INTEROP_TEST
size_t zlink_quic_test_datagram_mode(zlink_quic_client *handle, int hold, int reject,
                                     int wait_pacing)
{
    client_state *client = acquire(handle);
    quic_platform_mutex_lock(&client->mutex);
    client->hold_datagrams = hold != 0;
    client->reject_datagrams = reject != 0;
    client->wait_datagram_pacing = wait_pacing != 0;
    size_t pending = client->pending_channels_count;
    quic_platform_wake_post(client->wake);
    quic_platform_mutex_unlock(&client->mutex);
    release(client);
    return pending;
}
#endif
