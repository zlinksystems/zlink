/* SPDX-License-Identifier: MPL-2.0 */
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

static inline const char *quic_platform_default_ca_bundle(void)
{
    /* Static OpenSSL may have been configured with a private OPENSSLDIR. */
    static const char *const system_bundles[] = {
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/cert.pem"
    };
    for (size_t i = 0; i < sizeof(system_bundles) / sizeof(*system_bundles); ++i) {
        if (access(system_bundles[i], R_OK) == 0)
            return system_bundles[i];
    }
    return NULL;
}

static inline bool quic_platform_network_acquire(void)
{
    return true;
}

static inline void quic_platform_network_release(void)
{
}

static inline bool quic_platform_mutex_init(quic_platform_mutex *mutex)
{
    return pthread_mutex_init(mutex, NULL) == 0;
}

static inline void quic_platform_mutex_destroy(quic_platform_mutex *mutex)
{
    pthread_mutex_destroy(mutex);
}

static inline void quic_platform_mutex_lock(quic_platform_mutex *mutex)
{
    pthread_mutex_lock(mutex);
}

static inline void quic_platform_mutex_unlock(quic_platform_mutex *mutex)
{
    pthread_mutex_unlock(mutex);
}

static inline bool quic_platform_cond_init(quic_platform_cond *cond)
{
    return pthread_cond_init(cond, NULL) == 0;
}

static inline void quic_platform_cond_destroy(quic_platform_cond *cond)
{
    pthread_cond_destroy(cond);
}

static inline void quic_platform_cond_wait(quic_platform_cond *cond, quic_platform_mutex *mutex)
{
    pthread_cond_wait(cond, mutex);
}

static inline void quic_platform_cond_broadcast(quic_platform_cond *cond)
{
    pthread_cond_broadcast(cond);
}

static inline bool quic_platform_thread_create(quic_platform_thread *thread,
                                               void *(*entry)(void *), void *arg)
{
    return pthread_create(thread, NULL, entry, arg) == 0;
}

static inline bool quic_platform_thread_create_detached(void *(*entry)(void *), void *arg)
{
    pthread_attr_t attr;
    if (pthread_attr_init(&attr) != 0)
        return false;
    pthread_t thread;
    bool started = pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED) == 0 &&
                   pthread_create(&thread, &attr, entry, arg) == 0;
    pthread_attr_destroy(&attr);
    return started;
}

static inline void quic_platform_thread_join(quic_platform_thread thread)
{
    pthread_join(thread, NULL);
}

struct quic_posix_wake {
    int reader;
    int writer;
};

static inline quic_platform_wake quic_platform_wake_create(void)
{
    quic_platform_wake wake = malloc(sizeof(*wake));
    if (!wake)
        return QUIC_PLATFORM_INVALID_WAKE;

    int ends[2];
    if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, ends) != 0) {
        free(wake);
        return QUIC_PLATFORM_INVALID_WAKE;
    }
    *wake = (struct quic_posix_wake){ends[0], ends[1]};
    return wake;
}

static inline void quic_platform_wake_post(quic_platform_wake wake)
{
    const char byte = 1;
    ssize_t written;
    do {
        written = send(wake->writer, &byte, sizeof(byte), MSG_NOSIGNAL);
    } while (written < 0 && errno == EINTR);
    /* A full buffer already holds wakes. On failure, hang up the reader even
     * if the writer is unusable. Keep both descriptors owned until teardown. */
    if (written < 0 && errno != EAGAIN && errno != EWOULDBLOCK)
        shutdown(wake->reader, SHUT_RDWR);
}

static inline void quic_platform_wake_clear(quic_platform_wake wake)
{
    char bytes[4096];
    /* Bound the drain so continuous posts cannot starve UDP or expiry. */
    ssize_t ignored = recv(wake->reader, bytes, sizeof(bytes), 0);
    (void)ignored;
}

static inline void quic_platform_wake_destroy(quic_platform_wake wake)
{
    close(wake->reader);
    close(wake->writer);
    free(wake);
}

static inline uint64_t quic_platform_monotonic_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * UINT64_C(1000000000) + (uint64_t)ts.tv_nsec;
}

static inline quic_platform_socket quic_platform_udp_open(
    int family, const struct sockaddr *remote, socklen_t remote_len,
    struct sockaddr_storage *local, socklen_t *local_len)
{
    int fd = socket(family, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, IPPROTO_UDP);
    if (fd < 0)
        return QUIC_PLATFORM_INVALID_SOCKET;
    if (connect(fd, remote, remote_len) == 0 &&
        getsockname(fd, (struct sockaddr *)local, local_len) == 0)
        return fd;
    close(fd);
    return QUIC_PLATFORM_INVALID_SOCKET;
}

static inline void quic_platform_udp_close(quic_platform_socket socket)
{
    close(socket);
}

static inline quic_platform_result quic_platform_io_error(int error)
{
    if (error == EINTR)
        return QUIC_PLATFORM_INTERRUPTED;
    if (error == EAGAIN || error == EWOULDBLOCK)
        return QUIC_PLATFORM_WOULD_BLOCK;
    return QUIC_PLATFORM_FATAL;
}

static inline quic_platform_result quic_platform_udp_send(
    quic_platform_socket socket, const uint8_t *data, size_t size)
{
    ssize_t written;
    quic_platform_result result;
    do {
        written = send(socket, data, size, 0);
        result = written < 0 ? quic_platform_io_error(errno) : QUIC_PLATFORM_OK;
    } while (result == QUIC_PLATFORM_INTERRUPTED);
    if (written == (ssize_t)size)
        return QUIC_PLATFORM_OK;
    return written < 0 ? result : QUIC_PLATFORM_FATAL;
}

static inline quic_platform_result quic_platform_udp_receive(
    quic_platform_socket socket, uint8_t *data, size_t capacity, size_t *size)
{
    ssize_t received = recv(socket, data, capacity, 0);
    if (received < 0)
        return quic_platform_io_error(errno);
    *size = (size_t)received;
    return QUIC_PLATFORM_OK;
}

static inline bool quic_platform_is_ip_literal(const char *name)
{
    uint8_t ip[16];
    return inet_pton(AF_INET, name, ip) == 1 || inet_pton(AF_INET6, name, ip) == 1;
}

static inline quic_platform_result quic_platform_wait(
    quic_platform_wake wake, quic_platform_udp_wait *udp, int timeout_ms, bool *wake_ready)
{
    struct pollfd fds[] = {
        {.fd = wake->reader, .events = POLLIN},
        {.fd = udp->socket,
         .events = (udp->want_read ? POLLIN : 0) | (udp->want_write ? POLLOUT : 0)}
    };
    int ready = poll(fds, sizeof(fds) / sizeof(*fds), timeout_ms);
    *wake_ready = false;
    udp->read_ready = false;
    if (ready < 0)
        return errno == EINTR ? QUIC_PLATFORM_INTERRUPTED : QUIC_PLATFORM_FATAL;
    if (quic_platform_wait_has_error(fds[0].revents | fds[1].revents))
        return QUIC_PLATFORM_FATAL;
    *wake_ready = (fds[0].revents & POLLIN) != 0;
    udp->read_ready = (fds[1].revents & POLLIN) != 0;
    return ready == 0 ? QUIC_PLATFORM_TIMEOUT : QUIC_PLATFORM_OK;
}
