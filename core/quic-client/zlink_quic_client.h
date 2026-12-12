#ifndef ZLINK_QUIC_CLIENT_H
#define ZLINK_QUIC_CLIENT_H

#ifdef __cplusplus
extern "C" {
#endif

typedef struct zlink_quic_client zlink_quic_client;

/* Allocates an inert client handle, or returns NULL on allocation failure. */
zlink_quic_client *zlink_quic_client_create(void);

/* Destroys *client and sets it to NULL. A NULL pointer or NULL handle is safe;
 * calling this again on the same handle variable is safe. */
void zlink_quic_client_destroy(zlink_quic_client **client);

#ifdef __cplusplus
}
#endif
#endif
