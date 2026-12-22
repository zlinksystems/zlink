#ifndef ZLINK_QUIC_CLIENT_H
#define ZLINK_QUIC_CLIENT_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct zlink_quic_client zlink_quic_client;

/* §5.1 (3): The pending reliable byte budget has no room for this send. */
enum { ZLINK_QUIC_SEND_BUSY = -2 };

/* §5.1 (1): Set size to the structure size. The verification name defaults
 * to host. On Linux a NULL ca_file uses the system trust store.
 * Windows, Android and iOS callers supply a PEM CA file. */
typedef struct zlink_quic_client_config {
    size_t size;
    const char *host;
    uint16_t port;
    const char *server_name;
    const char *ca_file;
} zlink_quic_client_config;

/* §5.1 (5): Events use the UDP event layout. A reliable MESSAGE contains
 * one complete PACKET frame in data, including the six-byte prefix. */
typedef enum zlink_quic_event_type {
    ZLINK_QUIC_CONNECTED = 1,
    ZLINK_QUIC_DISCONNECTED = 2,
    ZLINK_QUIC_MESSAGE = 3
} zlink_quic_event_type;

typedef struct zlink_quic_event {
    zlink_quic_event_type type;
    int reason;
    int channel;
    uint8_t denied; /* Nonzero when the server explicitly refuses the connection. */
    uint8_t *data;
    size_t len;
} zlink_quic_event;

/* §5.1 (4): Values match the UDP client submit results. */
typedef enum zlink_quic_submit_result {
    ZLINK_QUIC_SUBMIT_OK = 0,
    ZLINK_QUIC_SUBMIT_NOT_CONNECTED = 2,
    ZLINK_QUIC_SUBMIT_INVALID_HANDLE = 5,
    ZLINK_QUIC_SUBMIT_INVALID_ARGUMENT = 6,
    ZLINK_QUIC_SUBMIT_OUT_OF_MEMORY = 10,
    ZLINK_QUIC_SUBMIT_MESSAGE_TOO_LARGE = 14
} zlink_quic_submit_result;

/* §5.1 (5): Reliable messages and status events have zeroed packet info. */
typedef struct zlink_quic_packet_info {
    uint32_t sequence;
    uint16_t binding_generation;
    uint8_t channel;
    uint8_t unreliable;
} zlink_quic_packet_info;

typedef struct zlink_quic_packet_event {
    zlink_quic_event event;
    zlink_quic_packet_info info;
} zlink_quic_packet_event;

/* §5.1 (8): Receive drops accumulated over the handle's lifetime. */
typedef struct zlink_quic_receive_drops {
    uint64_t stale_sequence;
    uint64_t invalid_frame;
    uint64_t oversized_frame;
    uint64_t discarded_by_legacy_poll;
    uint64_t receive_queue_full;     /* Queue full because the app did not poll, or no memory for the event. */
} zlink_quic_receive_drops;

typedef struct zlink_quic_client_stats {
    size_t size;
    zlink_quic_receive_drops receive_drops;
    uint64_t unreliable_queued;     /* Successful submissions, including replacements. */
    uint64_t datagram_accepted;     /* DATAGRAMs included by ngtcp2. */
    uint64_t unreliable_dropped;    /* Not included (paccepted=0 or peer DATAGRAM limit), included but the UDP write blocked, or pending at disconnect. */
    uint64_t udp_sent;              /* DATAGRAMs handed to the UDP socket. */
} zlink_quic_client_stats;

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
    ZLINK_QUIC_IDLE_TIMEOUT = 9,       /* QUIC idle timeout expired. */
    ZLINK_QUIC_PROTOCOL_ERROR = 10    /* Reliable PACKET frame format is invalid. */
} zlink_quic_disconnect_reason;

/* §5.1 (1): Returns NULL with errno EINVAL for an invalid config or ENOMEM
 * on resource allocation failure. The module sets ALPN, QUIC version and
 * mandatory DATAGRAM support. */
zlink_quic_client *zlink_quic_client_create(const zlink_quic_client_config *config);

/* §5.1 (2): "Starts the handshake. Once TLS verification, ALPN and DATAGRAM
 * negotiation are complete, it emits CONNECTED once. CONNECTED means the
 * transport is ready and does not perform authentication." The connector
 * sends the authentication request as the first reliable message if QUIC
 * wins the fallback race. Poll reports the connection outcome.
 * Returns 0, or -1 with errno EALREADY while an attempt is active, ENOMEM, or
 * EFAULT (§5.1 (7): released or unknown handle). */
int zlink_quic_client_connect(zlink_quic_client *client);

/* §5.1 (3, 7, 9): Copies one complete reliable PACKET (big-endian u16 header
 * size, u32 body size, header, body) and queues it for the I/O thread. Returns
 * 0 or ZLINK_QUIC_SEND_BUSY (retry after progress, errno unchanged). Returns
 * -1 with EFAULT for an invalid handle, ENOTCONN before connection or during
 * or after close, EINVAL for NULL data or inconsistent PACKET length, or
 * ENOMEM if copying fails. A PACKET larger than the budget is accepted when
 * nothing is pending; the client adds no frame size limit of its own. */
int zlink_quic_client_send(zlink_quic_client *client, const uint8_t *data, size_t len);

/* §5.1 (4, 7, 9): Copies header | payload into the channel's latest slot.
 * OK preserves errno. Errors are INVALID_HANDLE (EFAULT), NOT_CONNECTED
 * (ENOTCONN), INVALID_ARGUMENT (EINVAL, NULL body or invalid header length),
 * MESSAGE_TOO_LARGE (EMSGSIZE, body exceeds the current path limit capped at
 * 890 bytes), and OUT_OF_MEMORY (ENOMEM). Observe asynchronous drops via stats. */
zlink_quic_submit_result zlink_quic_client_send_unreliable(
    zlink_quic_client *client, uint8_t channel, uint16_t binding_generation,
    uint16_t header_length, const uint8_t *body, size_t body_size);

/* §5.1 (7, 9): The I/O thread sends CONNECTION_CLOSE and reports
 * DISCONNECTED(CLOSED_BY_APP), also when the attempt had not reported CONNECTED
 * yet. Only a connection whose handshake completed waits for the closing period
 * first. Without an attempt it does nothing. Returns 0, or -1 with errno EFAULT
 * for a released or unknown handle. */
int zlink_quic_client_close(zlink_quic_client *client);

/* §5.1 (7, 9): May run on another thread. Waits for in-flight calls, closes
 * an open connection without waiting for the closing period (or ends one in
 * progress), releases the handle and sets *client to NULL. Handle values are
 * never reused within the process. */
void zlink_quic_client_destroy(zlink_quic_client **client);

/* §5.1 (5, 7, 9): Reads up to max_events queued events and returns the
 * count. Returns (size_t)-1 with errno EFAULT on a released or unknown handle,
 * or EINVAL when events is NULL and max_events is nonzero. Calls are serialized within the module,
 * and the connection's I/O thread drives receive, timers and transmit.
 * Unreliable messages consumed by poll are discarded and counted.
 * "`poll`로 꺼낸 이벤트는 읽은 이벤트라 `wait`를 깨우지 않지만, release 전까지 client 수신 예산을 차지한다." */
size_t zlink_quic_client_poll(zlink_quic_client *client, zlink_quic_event *events, size_t max_events);

/* §5.1 (5, 7, 9): Consumes the same queue as poll, with the same return and
 * errno rules. Unreliable messages have a complete PACKET in event.data and
 * channel, binding generation and sequence in info with unreliable set to 1.
 * Release each embedded event with zlink_quic_event_release. */
size_t zlink_quic_client_poll_packet(zlink_quic_client *client,
                                     zlink_quic_packet_event *events, size_t max_events);

/* §5.1 (5):
 * "`poll`로 꺼낸 이벤트는 읽은 이벤트라 `wait`를 깨우지 않지만, release 전까지 client 수신 예산을 차지한다."
 * "connector는 고정 간격으로 poll하지 않고 `int
 * zlink_quic_client_wait(zlink_quic_client *client, uint32_t timeout_ms)`로
 * 기다린다. 읽지 않은 이벤트가 있으면 바로 1, `timeout_ms`가 지나면 0, 실패면 -1과 errno를 돌려준다.
 * `close`·`destroy`가 진행되면 기다리던 호출이 깨어난다. 한 client에서 wait는 한 번에 하나이며 겹치면
 * `EBUSY`다. destroy와의 수명 규칙은 `poll`과 같다. 이벤트가 없으면 깨어나지 않는다.
 * 단 `send`가 `ZLINK_QUIC_SEND_BUSY`를 돌려준 뒤 ACK로 송신 예산이 다시 생기면,
 * 이벤트를 만들지 않고 기다리던 wait를 깨운다(0을 돌려준다). 그래서 connector는 BUSY 재시도도
 * 고정 간격 없이 wait 뒤에 한다(#85 S3, PM 판정 2026-12-14 — 0.36 어댑터의 2 ms poll·재시도 간격을 없앤다)."
 * §5.1 (7): Returns -1 with errno EFAULT for a released or unknown handle.
 */
int zlink_quic_client_wait(zlink_quic_client *client, uint32_t timeout_ms);

/* §5.1 (8, 7): Returns a snapshot and preserves errno on success. The
 * caller sets stats->size to its structure size. On success, size reports
 * the bytes written. Returns -1 with EFAULT for an invalid handle or EINVAL
 * for NULL stats or an insufficient size. */
int zlink_quic_client_get_stats(zlink_quic_client *client, zlink_quic_client_stats *stats);

/* §5.1 (5):
 * "받은 이벤트의 메모리는 event release 함수로 돌려준다. 신뢰 수신 credit도 release에서 돌려준다."
 * "release는 어느 스레드에서 불러도 되며, 돌려준 credit은 I/O 스레드가 고정 간격 없이 서버에 알린다(#85 S3, PM 판정 2026-12-14)."
 * Clears the event. Releasing the same event storage again is safe.
 * After client destruction, releases the event memory and discards its credit. */
void zlink_quic_event_release(zlink_quic_event *event);

#ifdef __cplusplus
}
#endif
#endif
