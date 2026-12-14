#include <windows.h>
#include <errno.h>
#include <stdint.h>
#include <string.h>
#include "zlink_quic_client.h"

#define EXPORT __declspec(dllexport)
static volatile LONG state;
static volatile LONG entered;
static volatile LONG resumed;
static volatile LONG destroyed;
static volatile LONG invalid;
static volatile LONG released;
static volatile LONG connections;
static volatile LONG waits;
static volatile LONG polls;
static volatile LONG wait_returns;
enum { receive_during_send = 9, fail_poll_after_receive = 10, reliable_frames = 3 };
static uint8_t receive_frames[reliable_frames][256];
static size_t receive_length;
static volatile LONG receive_credit;
static volatile LONG sends;
static LONG closed;
static SRWLOCK event_lock = SRWLOCK_INIT;
static CONDITION_VARIABLE event_changed = CONDITION_VARIABLE_INIT;

EXPORT void test_reset(int mode) {
    state = mode;
    entered = resumed = destroyed = invalid = released = connections = 0;
    waits = polls = wait_returns = closed = receive_credit = sends = 0;
    receive_length = 0;
}
EXPORT LONG test_status(int field) {
    switch (field) {
    case 0: return entered;
    case 1: return destroyed;
    case 2: return invalid;
    case 3: return released;
    case 5: return waits;
    case 6: return polls;
    case 7: return wait_returns;
    case 8: return receive_credit;
    case 9: return sends;
    default: return connections;
    }
}
EXPORT void test_receive_frame(const uint8_t *data, size_t len) {
    if (len > sizeof(receive_frames[0]))
        return;
    for (int i = 0; i < reliable_frames; ++i)
        memcpy(receive_frames[i], data, len);
    receive_length = len;
}
EXPORT int test_wait_status(int field, LONG expected, DWORD timeout_ms) {
    int ready = 1;
    AcquireSRWLockExclusive(&event_lock);
    while (test_status(field) < expected) {
        if (!SleepConditionVariableSRW(&event_changed, &event_lock, timeout_ms, 0)) {
            ready = 0;
            break;
        }
    }
    ReleaseSRWLockExclusive(&event_lock);
    return ready;
}
EXPORT void test_resume(void) {
    AcquireSRWLockExclusive(&event_lock);
    resumed = 1;
    WakeAllConditionVariable(&event_changed);
    ReleaseSRWLockExclusive(&event_lock);
}
static void call_native(int kind) {
    if (state == kind) {
        AcquireSRWLockExclusive(&event_lock);
        entered = 1;
        WakeAllConditionVariable(&event_changed);
        while (!resumed) {
            if (!SleepConditionVariableSRW(&event_changed, &event_lock, 10000, 0))
                break;
        }
        ReleaseSRWLockExclusive(&event_lock);
    }
    if (destroyed)
        InterlockedIncrement(&invalid);
}

zlink_quic_client *zlink_quic_client_create(const zlink_quic_client_config *config) {
    if (!config || config->size != sizeof(*config) || !config->host || !config->port
        || !config->server_name || (state == 5 && !config->ca_file)) {
        errno = EINVAL;
        return NULL;
    }
    if ((state == 6 || state == 7)
        && (!config->ca_file || strcmp(config->ca_file, "test CA/cert.pem")
            || strcmp(config->server_name, state == 6 ? "quic.example.test" : config->host))) {
        errno = EINVAL;
        return NULL;
    }
    return (void *)1;
}
void zlink_quic_client_destroy(zlink_quic_client **client) {
    AcquireSRWLockExclusive(&event_lock);
    if (*client)
        InterlockedIncrement(&destroyed);
    *client = NULL;
    WakeAllConditionVariable(&event_changed);
    ReleaseSRWLockExclusive(&event_lock);
}
int zlink_quic_client_connect(zlink_quic_client *client) {
    InterlockedIncrement(&connections);
    return 0;
}
int zlink_quic_client_close(zlink_quic_client *client) {
    AcquireSRWLockExclusive(&event_lock);
    closed = 1;
    WakeAllConditionVariable(&event_changed);
    ReleaseSRWLockExclusive(&event_lock);
    return 0;
}
int zlink_quic_client_wait(zlink_quic_client *client, uint32_t timeout_ms) {
    AcquireSRWLockExclusive(&event_lock);
    InterlockedIncrement(&waits);
    WakeAllConditionVariable(&event_changed);
    while (!closed && state != 6 && state != 7 && state != 8
           && state != receive_during_send && state != fail_poll_after_receive) {
        if (!SleepConditionVariableSRW(&event_changed, &event_lock, timeout_ms, 0)) {
            ReleaseSRWLockExclusive(&event_lock);
            return 0;
        }
    }
    InterlockedIncrement(&wait_returns);
    ReleaseSRWLockExclusive(&event_lock);
    return 1;
}
int zlink_quic_client_send(zlink_quic_client *client, const uint8_t *data, size_t len) {
    call_native(1);
    InterlockedIncrement(&sends);
    if ((state == receive_during_send && polls < 1 + reliable_frames)
        || state == fail_poll_after_receive)
        return ZLINK_QUIC_SEND_BUSY;
    return 0;
}
size_t zlink_quic_client_poll_packet(zlink_quic_client *client,
                                    zlink_quic_packet_event *packet, size_t max) {
    call_native(2);
    InterlockedIncrement(&polls);
    if (state == 3)
        return (size_t)-1;
    if (state == 6 || state == 7 || state == 8) {
        state = 0;
        *packet = (zlink_quic_packet_event) {0};
        packet->event.type = ZLINK_QUIC_CONNECTED;
        return 1;
    }
    if (state == receive_during_send || state == fail_poll_after_receive) {
        if (polls > 1 + reliable_frames)
            return (size_t)-1;
        *packet = (zlink_quic_packet_event) {0};
        if (polls == 1) {
            packet->event.type = ZLINK_QUIC_CONNECTED;
        } else {
            packet->event.type = ZLINK_QUIC_MESSAGE;
            packet->event.data = receive_frames[polls - 2];
            packet->event.len = receive_length;
        }
        return 1;
    }
    if (state == 4) {
        *packet = (zlink_quic_packet_event) {0};
        packet->event.type = ZLINK_QUIC_MESSAGE;
        packet->event.len = (size_t)-1;
        return 1;
    }
    return 0;
}
void zlink_quic_event_release(zlink_quic_event *event) {
    for (int i = 0; i < reliable_frames; ++i) {
        if (event->data == receive_frames[i])
            InterlockedOr(&receive_credit, 1L << i);
    }
    InterlockedIncrement(&released);
}
int zlink_quic_client_get_stats(zlink_quic_client *client, zlink_quic_client_stats *stats) {
    if (stats->size != sizeof(*stats))
        return -1;
    stats->receive_drops.receive_queue_full = 7;
    return 0;
}
