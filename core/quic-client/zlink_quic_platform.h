/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_QUIC_PLATFORM_H
#define ZLINK_QUIC_PLATFORM_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include <pthread.h>
#include <sys/socket.h>

typedef pthread_mutex_t quic_platform_mutex;
typedef pthread_cond_t quic_platform_cond;
typedef pthread_t quic_platform_thread;

#define QUIC_PLATFORM_MUTEX_INITIALIZER PTHREAD_MUTEX_INITIALIZER
#define QUIC_PLATFORM_COND_INITIALIZER PTHREAD_COND_INITIALIZER

static inline bool quic_platform_mutex_init(quic_platform_mutex *mutex);
static inline void quic_platform_mutex_destroy(quic_platform_mutex *mutex);
static inline void quic_platform_mutex_lock(quic_platform_mutex *mutex);
static inline void quic_platform_mutex_unlock(quic_platform_mutex *mutex);
static inline void quic_platform_cond_wait(quic_platform_cond *cond, quic_platform_mutex *mutex);
static inline void quic_platform_cond_broadcast(quic_platform_cond *cond);
static inline bool quic_platform_thread_create(quic_platform_thread *thread,
                                               void *(*entry)(void *), void *arg);
static inline bool quic_platform_thread_create_detached(void *(*entry)(void *), void *arg);
static inline void quic_platform_thread_join(quic_platform_thread thread);

/* The wake value is the handle passed to wait. A post leaves it readable even
 * if the I/O thread has yet to enter wait. Multiple producers may post
 * concurrently and their posts may coalesce. The I/O thread alone clears the
 * wake, then rechecks its command predicates. Keep the handle alive through
 * the last producer and join the I/O thread before destroying the wake. */
typedef int quic_platform_wake;
#define QUIC_PLATFORM_INVALID_WAKE (-1)

static inline quic_platform_wake quic_platform_wake_create(void);
static inline void quic_platform_wake_post(quic_platform_wake wake);
static inline void quic_platform_wake_clear(quic_platform_wake wake);
static inline void quic_platform_wake_destroy(quic_platform_wake wake);

static inline uint64_t quic_platform_monotonic_ns(void);

typedef int quic_platform_socket;
#define QUIC_PLATFORM_INVALID_SOCKET (-1)

typedef enum quic_platform_result {
    QUIC_PLATFORM_OK,
    QUIC_PLATFORM_TIMEOUT,
    QUIC_PLATFORM_WOULD_BLOCK,
    QUIC_PLATFORM_INTERRUPTED,
    QUIC_PLATFORM_FATAL
} quic_platform_result;

static inline quic_platform_socket quic_platform_udp_open(
    int family, const struct sockaddr *remote, socklen_t remote_len,
    struct sockaddr_storage *local, socklen_t *local_len);
static inline void quic_platform_udp_close(quic_platform_socket socket);
/* Send retries interruption and requires a whole datagram. Receive reports
 * interruption to the caller and sets size only on success. */
static inline quic_platform_result quic_platform_udp_send(
    quic_platform_socket socket, const uint8_t *data, size_t size);
static inline quic_platform_result quic_platform_udp_receive(
    quic_platform_socket socket, uint8_t *data, size_t capacity, size_t *size);
static inline bool quic_platform_is_ip_literal(const char *name);

typedef struct quic_platform_udp_wait {
    quic_platform_socket socket;
    bool want_read;
    bool want_write;
    bool read_ready;
} quic_platform_udp_wait;

/* Wait once, with -1 for an indefinite wait and INVALID_SOCKET for wake only.
 * Wake readiness leaves the wake pending for the caller to clear. UDP read
 * readiness includes socket error/hangup so receive can observe the error.
 * A writable UDP socket can end the wait when write interest is requested. */
static inline quic_platform_result quic_platform_wait(
    quic_platform_wake wake, quic_platform_udp_wait *udp, int timeout_ms, bool *wake_ready);

/* Internal linkage preserves the export set of the static and shared client. */
#include "zlink_quic_platform_posix.inc"

#endif
