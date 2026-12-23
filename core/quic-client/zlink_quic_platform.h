/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_QUIC_PLATFORM_H
#define ZLINK_QUIC_PLATFORM_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

typedef SRWLOCK quic_platform_mutex;
typedef CONDITION_VARIABLE quic_platform_cond;
typedef HANDLE quic_platform_thread;
typedef struct quic_win_wake *quic_platform_wake;
typedef SOCKET quic_platform_socket;
typedef int quic_platform_socklen;

#define QUIC_PLATFORM_MUTEX_INITIALIZER SRWLOCK_INIT
#define QUIC_PLATFORM_COND_INITIALIZER CONDITION_VARIABLE_INIT
#define QUIC_PLATFORM_INVALID_WAKE NULL
#define QUIC_PLATFORM_INVALID_SOCKET INVALID_SOCKET
#define QUIC_PLATFORM_REQUIRES_CA true
#else
#include <netdb.h>
#include <poll.h>
#include <pthread.h>
#include <sys/socket.h>
#ifdef __APPLE__
#include <TargetConditionals.h>
#if TARGET_OS_IOS
#define ZLINK_QUIC_PLATFORM_IOS 1
#endif
#endif

typedef pthread_mutex_t quic_platform_mutex;
typedef pthread_cond_t quic_platform_cond;
typedef pthread_t quic_platform_thread;
typedef int quic_platform_socket;
typedef socklen_t quic_platform_socklen;

#define QUIC_PLATFORM_MUTEX_INITIALIZER PTHREAD_MUTEX_INITIALIZER
#define QUIC_PLATFORM_COND_INITIALIZER PTHREAD_COND_INITIALIZER
#ifdef ZLINK_QUIC_PLATFORM_IOS
typedef struct quic_ios_wake *quic_platform_wake;
#define QUIC_PLATFORM_INVALID_WAKE NULL
#else
typedef int quic_platform_wake;
#define QUIC_PLATFORM_INVALID_WAKE (-1)
#endif
#define QUIC_PLATFORM_INVALID_SOCKET (-1)
#if defined(__ANDROID__) || defined(ZLINK_QUIC_PLATFORM_IOS)
#define QUIC_PLATFORM_REQUIRES_CA true
#else
#define QUIC_PLATFORM_REQUIRES_CA false
#endif
#endif

static inline bool quic_platform_mutex_init(quic_platform_mutex *mutex);
static inline void quic_platform_mutex_destroy(quic_platform_mutex *mutex);
static inline void quic_platform_mutex_lock(quic_platform_mutex *mutex);
static inline void quic_platform_mutex_unlock(quic_platform_mutex *mutex);
static inline bool quic_platform_cond_init(quic_platform_cond *cond);
static inline void quic_platform_cond_destroy(quic_platform_cond *cond);
static inline void quic_platform_cond_wait(quic_platform_cond *cond, quic_platform_mutex *mutex);
/* For a dynamically initialized condition. Returns 0 or an errno value.
 * Recheck the predicate and monotonic deadline after each return. */
static inline int quic_platform_cond_wait_until(quic_platform_cond *cond,
                                                quic_platform_mutex *mutex,
                                                uint64_t deadline_ns);
static inline void quic_platform_cond_broadcast(quic_platform_cond *cond);
static inline bool quic_platform_thread_create(quic_platform_thread *thread,
                                               void *(*entry)(void *), void *arg);
static inline bool quic_platform_thread_create_detached(void *(*entry)(void *), void *arg);
static inline void quic_platform_thread_join(quic_platform_thread thread);

/* A post leaves the wake readable even before the I/O thread enters wait.
 * Concurrent posts can coalesce. On Windows a permanent post failure makes wait return FATAL.
 * A POSIX wake post fails only on an internal error and stops the process.
 * The I/O thread alone clears the wake, then rechecks the command
 * predicates. Keep the wake alive through the last producer and join the I/O
 * thread before destroying it. */
static inline quic_platform_wake quic_platform_wake_create(void);
static inline void quic_platform_wake_post(quic_platform_wake wake);
static inline void quic_platform_wake_clear(quic_platform_wake wake);
static inline void quic_platform_wake_destroy(quic_platform_wake wake);

static inline uint64_t quic_platform_monotonic_ns(void);

/* Async lookups own a network reference independently of their client wake. */
static inline bool quic_platform_network_acquire(void);
static inline void quic_platform_network_release(void);

typedef enum quic_platform_result {
    QUIC_PLATFORM_OK,
    QUIC_PLATFORM_TIMEOUT,
    QUIC_PLATFORM_WOULD_BLOCK,
    QUIC_PLATFORM_INTERRUPTED,
    QUIC_PLATFORM_FATAL
} quic_platform_result;

static inline quic_platform_socket quic_platform_udp_open(
    int family, const struct sockaddr *remote, quic_platform_socklen remote_len,
    struct sockaddr_storage *local, quic_platform_socklen *local_len);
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
 * TIMEOUT means at least timeout_ms has passed on the monotonic clock.
 * A permanent wake or UDP handle error (ERR, HUP, NVAL) returns FATAL.
 * Interruption (EINTR or its platform equivalent) returns INTERRUPTED.
 * On success a readable wake stays pending until cleared, and requested UDP
 * write readiness may end the wait. Error returns leave both readiness outputs
 * false. */
static inline quic_platform_result quic_platform_wait(
    quic_platform_wake wake, quic_platform_udp_wait *udp, int timeout_ms, bool *wake_ready);

static inline bool quic_platform_wait_has_error(short events)
{
    return (events & (POLLERR | POLLHUP | POLLNVAL)) != 0;
}

/* Internal linkage preserves the export set of the static and shared client. */
#ifdef _WIN32
#include "zlink_quic_platform_win.inc"
#else
#include "zlink_quic_platform_posix.inc"
#endif

static inline int quic_platform_resolve(const char *host, const char *service,
                                       const struct addrinfo *hints, struct addrinfo **addresses)
{
    return getaddrinfo(host, service, hints, addresses);
}

static inline void quic_platform_free_addresses(struct addrinfo *addresses)
{
    freeaddrinfo(addresses);
}

#endif
