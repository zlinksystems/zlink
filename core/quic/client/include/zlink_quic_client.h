/* SPDX-License-Identifier: MPL-2.0 */

/* zlink_quic_client.h -- client-only QUIC transport (ngtcp2 + OpenSSL 3.5), Linux.
 *
 * One handle is one QUIC connection. The module owns one I/O thread per connection, so
 * every call below returns at once and may come from any thread. */
#ifndef ZLINK_QUIC_CLIENT_H
#define ZLINK_QUIC_CLIENT_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif

/* Opaque handle: generation and slot, never a pointer. 0 is never valid.
 * A stale, freed or forged handle makes every call return an error and touches no memory. */
typedef uint64_t zlink_quic_client_t;

/* send() result when the reliable send budget is full. The connection stays open. */
enum { ZLINK_QUIC_SEND_BUSY = -2 };

typedef enum zlink_quic_event_type {
    ZLINK_QUIC_CONNECTED = 1,    /* Handshake done, ALPN and DATAGRAM confirmed. At most once. */
    ZLINK_QUIC_DISCONNECTED = 2, /* Exactly once per handle after connect() was accepted, unless destroy() ran first. */
    ZLINK_QUIC_MESSAGE = 3       /* One complete PACKET frame (channel 0) or one restored unreliable packet (channel 1). */
} zlink_quic_event_type;

typedef enum zlink_quic_reason {
    ZLINK_QUIC_REASON_NONE = 0,
    /* Before CONNECTED, fallback_allowed = 1: nothing answered. */
    ZLINK_QUIC_RESOLVE_FAILED,
    ZLINK_QUIC_NETWORK_UNREACHABLE,
    ZLINK_QUIC_SOCKET_ERROR,
    ZLINK_QUIC_HANDSHAKE_TIMEOUT,
    /* fallback_allowed = 0: security failure or explicit refusal. */
    ZLINK_QUIC_CERT_VERIFY_FAILED,
    ZLINK_QUIC_ALPN_MISMATCH,
    ZLINK_QUIC_NO_DATAGRAM,
    ZLINK_QUIC_PEER_REFUSED,
    ZLINK_QUIC_PROTOCOL_ERROR,
    ZLINK_QUIC_INTERNAL,
    /* After CONNECTED, fallback_allowed = 0: the caller decides whether to reconnect. */
    ZLINK_QUIC_IDLE_TIMEOUT,
    ZLINK_QUIC_PEER_CLOSED,
    /* The application called close(). */
    ZLINK_QUIC_LOCAL_CLOSE
} zlink_quic_reason;

typedef struct zlink_quic_event {
    zlink_quic_event_type type;
    zlink_quic_reason reason;   /* DISCONNECTED only. */
    uint8_t fallback_allowed;   /* DISCONNECTED only: 1 = nothing answered before CONNECTED. */
    int channel;                /* MESSAGE: 0 reliable, 1 unreliable. */
    uint8_t *data;              /* MESSAGE: owned by the event, release with zlink_quic_event_release. */
    size_t len;
} zlink_quic_event;

typedef struct zlink_quic_packet_info {
    uint32_t sequence;
    uint16_t binding_generation;
    uint8_t channel;
    uint8_t unreliable;
} zlink_quic_packet_info;

typedef struct zlink_quic_packet_event {
    zlink_quic_event event;
    zlink_quic_packet_info info; /* Zeroed for reliable and status events. */
} zlink_quic_packet_event;

typedef enum zlink_quic_submit_result {
    ZLINK_QUIC_SUBMIT_OK = 0,
    ZLINK_QUIC_SUBMIT_NOT_CONNECTED = 2,
    ZLINK_QUIC_SUBMIT_INVALID_HANDLE = 5,
    ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT = 6,
    ZLINK_QUIC_SUBMIT_OUT_OF_MEMORY = 10,
    ZLINK_QUIC_SUBMIT_MESSAGE_TOO_LARGE = 14
} zlink_quic_submit_result;

typedef struct zlink_quic_stats {
    uint64_t stale_sequence;
    uint64_t invalid_frame;
    uint64_t oversized_frame;
    uint64_t unreliable_replaced;       /* Slot overwritten before it was offered to QUIC. */
    uint64_t unreliable_event_dropped;  /* Oldest unreliable event dropped because the event queue was full. */
    uint64_t datagram_accepted;         /* Accepted by ngtcp2_conn_writev_datagram. */
    uint64_t datagram_not_accepted;     /* Offered once, not accepted, dropped. */
    uint64_t udp_sent;                  /* Written to the socket. */
    uint64_t udp_send_eagain;           /* Packet dropped because the socket was full. */
} zlink_quic_stats;

typedef struct zlink_quic_client_options {
    uint32_t struct_size;                    /* Set to sizeof(zlink_quic_client_options). */
    const char *host;                        /* DNS name or IP literal. */
    uint16_t port;
    const char *server_name;                 /* Name to verify and send as SNI; NULL = host. */
    uint8_t skip_server_certificate_validation; /* Same meaning as tls://'s SkipServerCertificateValidation: no chain and name check. */
} zlink_quic_client_options;

/* Creates the handle only: no network I/O, no thread. Returns 0 on failure. */
zlink_quic_client_t zlink_quic_client_create(const zlink_quic_client_options *options);

/* Starts connecting on the module's I/O thread and returns at once. Name resolution, socket and
 * handshake happen there. 0 = accepted, -1 = invalid handle or second call. */
int zlink_quic_client_connect(zlink_quic_client_t client);

/* Copies one PACKET frame into the reliable send queue. 0 = queued, -1 = error or not connected
 * (errno is set), ZLINK_QUIC_SEND_BUSY = send budget full (retry after a later poll). Any thread. */
int zlink_quic_client_send(zlink_quic_client_t client, const uint8_t *data, size_t len);

/* Replaces the pending slot of `channel` with header|body. The slot is offered to QUIC once and
 * never retried. Results and errno: invalid handle EFAULT, body_size above the connection limit
 * EMSGSIZE, NULL body / empty body / header_length 0 / header_length > body_size EINVAL,
 * not connected ENOTCONN. */
zlink_quic_submit_result zlink_quic_client_send_unreliable(
    zlink_quic_client_t client, uint8_t channel, uint16_t binding_generation,
    uint16_t header_length, const uint8_t *body, size_t body_size);

/* Moves up to max_events events out. Never blocks. Release every MESSAGE event.
 * Returns 0 for an invalid handle. */
size_t zlink_quic_client_poll(zlink_quic_client_t client, zlink_quic_packet_event *events, size_t max_events);

/* All zero for an invalid handle. */
zlink_quic_stats zlink_quic_client_get_stats(zlink_quic_client_t client);

/* Starts CONNECTION_CLOSE and the closing period (three PTO). Asynchronous: DISCONNECTED follows
 * once the period is over. Safe to call twice. */
void zlink_quic_client_close(zlink_quic_client_t client);

/* Invalidates the handle, stops and joins the I/O thread, frees everything. Safe from any thread,
 * while other threads are inside any call, and twice. Does not wait for the closing period.
 * No event is delivered after it returns. */
void zlink_quic_client_destroy(zlink_quic_client_t client);

void zlink_quic_event_release(zlink_quic_event *event);

#ifdef __cplusplus
}
#endif
#endif
