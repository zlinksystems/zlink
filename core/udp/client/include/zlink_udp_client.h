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
typedef struct zlink_udp_event { zlink_udp_event_type type; int reason; int channel; uint8_t *data; size_t len; } zlink_udp_event;
/* Calls are single-threaded and not reentrant. */
zlink_udp_client *zlink_udp_client_create(uint64_t protocol_id, uint64_t client_id);
void zlink_udp_client_destroy(zlink_udp_client *client);
/* Copies token bytes immediately; token must be exactly ZLINK_UDP_CONNECT_TOKEN_BYTES. */
int zlink_udp_client_connect(zlink_udp_client *client, const uint8_t *token, size_t token_len);
/* Returns 0 after copying and queuing data, -1 on error, or ZLINK_UDP_SEND_BUSY
 * when the channel 0 pending byte budget is full.
 * The connection stays open and the caller can retry after driving update.
 * Channel 0 is reliable ordered. Channel 1 is unreliable unordered. */
int zlink_udp_client_send(zlink_udp_client *client, int channel, const uint8_t *data, size_t len);
/* update drives socket completions and yojimbo. time_seconds must be monotonic. */
int zlink_udp_client_update(zlink_udp_client *client, double time_seconds);
/* Poll transfers message data ownership to caller; release each event with event_release. */
size_t zlink_udp_client_poll(zlink_udp_client *client, zlink_udp_event *events, size_t max_events);
/* Returns the static text for event.reason, which is owned by the yojimbo implementation. */
const char *zlink_udp_client_disconnect_reason_string(int reason);
void zlink_udp_event_release(zlink_udp_event *event);
#ifdef __cplusplus
}
#endif
#endif
