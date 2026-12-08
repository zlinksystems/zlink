#ifndef ZLINK_UDP_CLIENT_H
#define ZLINK_UDP_CLIENT_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
#define ZLINK_UDP_CONNECT_TOKEN_BYTES 2048
typedef struct zlink_udp_client zlink_udp_client;
enum { ZLINK_UDP_SEND_BUSY = -2 };
typedef enum zlink_udp_event_type { ZLINK_UDP_CONNECTED=1, ZLINK_UDP_DISCONNECTED=2, ZLINK_UDP_MESSAGE=3 } zlink_udp_event_type;
typedef struct zlink_udp_event {
    zlink_udp_event_type type;
    int reason;
    int channel;
    uint8_t denied; /* Nonzero on a DISCONNECTED event caused by connection denial. */
    uint8_t *data;
    size_t len;
} zlink_udp_event;
typedef enum zlink_udp_submit_result {
    ZLINK_UDP_SUBMIT_OK = 0,
    ZLINK_UDP_SUBMIT_NOT_CONNECTED = 2,
    ZLINK_UDP_SUBMIT_INVALID_HANDLE = 5,
    ZLINK_UDP_SUBMIT_INVALID_ARGUMENT = 6,
    ZLINK_UDP_SUBMIT_OUT_OF_MEMORY = 10,
    ZLINK_UDP_SUBMIT_MESSAGE_TOO_LARGE = 14
} zlink_udp_submit_result;
typedef struct zlink_udp_packet_info {
    uint32_t sequence;
    uint16_t binding_generation;
    uint8_t channel;
    uint8_t unreliable;
} zlink_udp_packet_info;
typedef struct zlink_udp_packet_event {
    zlink_udp_event event;
    zlink_udp_packet_info info;
} zlink_udp_packet_event;
typedef struct zlink_udp_receive_drops {
    uint64_t stale_sequence;
    uint64_t invalid_frame;             /* Invalid unreliable frame prefix or body. */
    uint64_t oversized_frame;           /* Unreliable frame exceeds the native size limit. */
    uint64_t discarded_by_legacy_poll;  /* Unreliable packet consumed by poll instead of poll_packet. */
} zlink_udp_receive_drops;
/* Calls are single-threaded and not reentrant. */
zlink_udp_client *zlink_udp_client_create(uint64_t protocol_id, uint64_t client_id);
void zlink_udp_client_destroy(zlink_udp_client *client);
/* Copies token bytes immediately; token must be exactly ZLINK_UDP_CONNECT_TOKEN_BYTES. */
int zlink_udp_client_connect(zlink_udp_client *client, const uint8_t *token, size_t token_len);
/* Returns 0 after copying and queuing data, -1 on error, or ZLINK_UDP_SEND_BUSY
 * when the channel 0 pending byte budget is full.
 * The connection stays open and the caller can retry after driving update. */
int zlink_udp_client_send(zlink_udp_client *client, const uint8_t *data, size_t len);
/* Copies header | payload into the latest pending slot for the logical channel (0–255).
 * The header must be nonempty. The body limit is 890 bytes.
 * Invalid header/body returns INVALID_ARGUMENT (EINVAL),
 * oversize returns MESSAGE_TOO_LARGE (EMSGSIZE), a disconnected client returns
 * NOT_CONNECTED (ENOTCONN), and a null client returns INVALID_HANDLE (EFAULT).
 * Failure to copy returns OUT_OF_MEMORY (ENOMEM). */
zlink_udp_submit_result zlink_udp_client_send_unreliable(
    zlink_udp_client *client, uint8_t channel, uint16_t binding_generation,
    uint16_t header_length, const uint8_t *body, size_t body_size);
/* Reads the native monotonic clock used at client creation, in seconds. */
double zlink_udp_client_now(void);
/* Drives socket completions and yojimbo with an explicit simulation time.
 * Anchor simulation time to zlink_udp_client_now() after creating the client,
 * and keep successive times monotonic. */
int zlink_udp_client_update(zlink_udp_client *client, double time_seconds);
/* Drives the client with the same native monotonic clock used at creation.
 * Use this entry point when the caller does not control simulated time. */
int zlink_udp_client_update_now(zlink_udp_client *client);
/* Returns reliable messages and status events, discarding unreliable packets from the queue.
 * Use poll_packet to receive unreliable packets. Release returned events with event_release. */
size_t zlink_udp_client_poll(zlink_udp_client *client, zlink_udp_event *events, size_t max_events);
/* Consumes the same queue as poll. An unreliable message contains a complete PACKET
 * frame and its logical channel, sequence and binding generation in info. Reliable
 * and status events have zeroed info. Release each embedded event with event_release. */
size_t zlink_udp_client_poll_packet(zlink_udp_client *client, zlink_udp_packet_event *events,
                                    size_t max_events);
/* Returns receive drop counters for the current connection. */
zlink_udp_receive_drops zlink_udp_client_get_receive_drops(const zlink_udp_client *client);
/* Returns the static text for event.reason, which is owned by the yojimbo implementation. */
const char *zlink_udp_client_disconnect_reason_string(int reason);
void zlink_udp_event_release(zlink_udp_event *event);
#ifdef __cplusplus
}
#endif
#endif
