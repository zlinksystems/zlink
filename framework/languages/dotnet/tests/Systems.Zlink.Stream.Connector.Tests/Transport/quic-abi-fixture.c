#include <windows.h>
#include <stdint.h>
#include "zlink_quic_client.h"

#define EXPORT __declspec(dllexport)
static volatile LONG state;
static volatile LONG entered;
static volatile LONG resumed;
static volatile LONG destroyed;
static volatile LONG invalid;
static volatile LONG released;

EXPORT void test_reset(int mode) {
    state = mode;
    entered = resumed = destroyed = invalid = released = 0;
}
EXPORT LONG test_status(int field) {
    switch (field) {
    case 0: return entered;
    case 1: return destroyed;
    case 2: return invalid;
    default: return released;
    }
}
EXPORT void test_resume(void) {
    InterlockedExchange(&resumed, 1);
}
static void call_native(int kind) {
    if (state == kind) {
        InterlockedExchange(&entered, 1);
        for (int i = 0; !resumed && i < 10000; ++i)
            Sleep(1);
    }
    if (destroyed)
        InterlockedIncrement(&invalid);
}

zlink_quic_client *zlink_quic_client_create(const zlink_quic_client_config *config) {
    return config && config->size == sizeof(*config) && config->host && config->port && config->server_name
        ? (void *)1 : NULL;
}
void zlink_quic_client_destroy(zlink_quic_client **client) {
    if (*client)
        InterlockedIncrement(&destroyed);
    *client = NULL;
}
int zlink_quic_client_connect(zlink_quic_client *client) {
    return 0;
}
int zlink_quic_client_send(zlink_quic_client *client, const uint8_t *data, size_t len) {
    call_native(1);
    return 0;
}
size_t zlink_quic_client_poll_packet(zlink_quic_client *client,
                                    zlink_quic_packet_event *packet, size_t max) {
    call_native(2);
    if (state == 3)
        return (size_t)-1;
    if (state == 4) {
        *packet = (zlink_quic_packet_event) {0};
        packet->event.type = ZLINK_QUIC_MESSAGE;
        packet->event.len = (size_t)-1;
        return 1;
    }
    return 0;
}
void zlink_quic_event_release(zlink_quic_event *event) {
    InterlockedIncrement(&released);
}
int zlink_quic_client_get_stats(zlink_quic_client *client, zlink_quic_client_stats *stats) {
    if (stats->size != sizeof(*stats))
        return -1;
    stats->receive_drops.receive_queue_full = 7;
    return 0;
}
