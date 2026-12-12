#ifndef ZLINK_QUIC_CLIENT_H
#define ZLINK_QUIC_CLIENT_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define ZLINK_QUIC_CONNECT_TOKEN_BYTES 2048

typedef struct zlink_quic_client zlink_quic_client;

/* §5.1 (1): Set size to the structure size. The verification name defaults
 * to host and the trust store defaults to the system store. */
typedef struct zlink_quic_client_config {
    size_t size;
    const char *host;
    uint16_t port;
    const char *server_name;
    const char *ca_file;
} zlink_quic_client_config;

/* §5.1 (5): Status events use the UDP event layout. */
typedef enum zlink_quic_event_type {
    ZLINK_QUIC_CONNECTED = 1,
    ZLINK_QUIC_DISCONNECTED = 2
} zlink_quic_event_type;

typedef struct zlink_quic_event {
    zlink_quic_event_type type;
    int reason;
    int channel;
    uint8_t denied; /* Nonzero when the server explicitly refuses the connection. */
    uint8_t *data;
    size_t len;
} zlink_quic_event;

/* §5.1 (6): DISCONNECTED occurs once per attempt. Before CONNECTED it
 * reports a connection failure. */
typedef enum zlink_quic_disconnect_reason {
    ZLINK_QUIC_CERT_VERIFY_FAILED = 1, /* Server certificate chain or name verification failed. */
    ZLINK_QUIC_ALPN_MISMATCH = 2,      /* Server did not select zlink-stream/1. */
    ZLINK_QUIC_NO_DATAGRAM = 3,        /* Peer does not support DATAGRAM. */
    ZLINK_QUIC_REFUSED = 4,            /* QUIC CONNECTION_REFUSED, including the server cap. */
    ZLINK_QUIC_TIMEOUT = 5,            /* Handshake missed its deadline, including no response. */
    ZLINK_QUIC_NETWORK_ERROR = 6,      /* UDP send or receive failed. */
    ZLINK_QUIC_CLOSED_BY_PEER = 7,     /* Peer closed the connection. */
    ZLINK_QUIC_CLOSED_BY_APP = 8,      /* App closed or destroyed the connection. */
    ZLINK_QUIC_IDLE_TIMEOUT = 9        /* QUIC idle timeout expired. */
} zlink_quic_disconnect_reason;

/* §5.1 (1): Returns NULL with errno EINVAL for an invalid config or ENOMEM
 * on resource allocation failure. The module sets ALPN, QUIC version and
 * mandatory DATAGRAM support. */
zlink_quic_client *zlink_quic_client_create(const zlink_quic_client_config *config);

/* §5.1 (2): Copies exactly 2,048 bytes and starts the handshake. The module
 * sends the token as the first reliable message after the handshake. Poll
 * reports the connection outcome. Use a new token for every attempt.
 * Returns 0, or -1 with errno EINVAL (token NULL or not 2,048 bytes),
 * EALREADY (an attempt has not reported DISCONNECTED yet), ENOMEM, or
 * EFAULT (§5.1 (7): released or unknown handle). */
int zlink_quic_client_connect(zlink_quic_client *client, const uint8_t *token, size_t token_len);

/* §5.1 (7, 9): The I/O thread sends CONNECTION_CLOSE and reports
 * DISCONNECTED(CLOSED_BY_APP) after the closing period, also when the attempt
 * had not reported CONNECTED yet. Without an attempt it does nothing. Returns
 * 0, or -1 with errno EFAULT for a released or unknown handle. */
int zlink_quic_client_close(zlink_quic_client *client);

/* §5.1 (7, 9): May run on another thread. Waits for in-flight calls, closes
 * an open connection, releases the handle and sets *client to NULL. Handle
 * values are never reused within the process. */
void zlink_quic_client_destroy(zlink_quic_client **client);

/* §5.1 (5, 7, 9): Reads up to max_events queued events and returns the
 * count. Returns (size_t)-1 with errno EFAULT on a released or unknown handle,
 * or EINVAL when events is NULL and max_events is nonzero. Calls are serialized within the module,
 * and the connection's I/O thread drives receive, timers and transmit. */
size_t zlink_quic_client_poll(zlink_quic_client *client, zlink_quic_event *events, size_t max_events);

/* §5.1 (5): Releases the memory of a returned event. */
void zlink_quic_event_release(zlink_quic_event *event);

#ifdef __cplusplus
}
#endif
#endif
