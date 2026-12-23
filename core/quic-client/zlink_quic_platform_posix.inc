/* SPDX-License-Identifier: MPL-2.0 */
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#ifdef ZLINK_QUIC_PLATFORM_IOS
#include <fcntl.h>
#else
#include <sys/eventfd.h>
#endif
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
#ifdef __APPLE__
    return pthread_cond_init(cond, NULL) == 0;
#else
    pthread_condattr_t attr;
    if (pthread_condattr_init(&attr) != 0)
        return false;
    const bool initialized = pthread_condattr_setclock(&attr, CLOCK_MONOTONIC) == 0 &&
                             pthread_cond_init(cond, &attr) == 0;
    pthread_condattr_destroy(&attr);
    return initialized;
#endif
}

static inline void quic_platform_cond_destroy(quic_platform_cond *cond)
{
    pthread_cond_destroy(cond);
}

static inline void quic_platform_cond_wait(quic_platform_cond *cond, quic_platform_mutex *mutex)
{
    pthread_cond_wait(cond, mutex);
}

static inline int quic_platform_cond_wait_until(quic_platform_cond *cond,
                                                quic_platform_mutex *mutex,
                                                uint64_t deadline_ns)
{
#ifdef __APPLE__
    /* Darwin conditions wait on CLOCK_REALTIME. Convert the remaining
     * monotonic time instead of using pthread_cond_timedwait_relative_np,
     * which strict POSIX translation units (_POSIX_C_SOURCE) do not declare.
     * Callers recheck the monotonic deadline after every return. */
    const uint64_t now = quic_platform_monotonic_ns();
    if (now >= deadline_ns)
        return ETIMEDOUT;
    struct timespec real;
    clock_gettime(CLOCK_REALTIME, &real);
    const uint64_t ns = (uint64_t)real.tv_sec * UINT64_C(1000000000) + (uint64_t)real.tv_nsec +
                        (deadline_ns - now);
#else
    const uint64_t ns = deadline_ns;
#endif
    const struct timespec time = {
        .tv_sec = (time_t)(ns / UINT64_C(1000000000)),
        .tv_nsec = (long)(ns % UINT64_C(1000000000))
    };
    return pthread_cond_timedwait(cond, mutex, &time);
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

#ifdef ZLINK_QUIC_PLATFORM_IOS
struct quic_ios_wake {
    int reader;
    int writer;
};

static inline bool quic_ios_configure_fd(int fd)
{
    const int descriptor_flags = fcntl(fd, F_GETFD);
    const int status_flags = fcntl(fd, F_GETFL);
    return descriptor_flags >= 0 && status_flags >= 0 &&
           fcntl(fd, F_SETFD, descriptor_flags | FD_CLOEXEC) == 0 &&
           fcntl(fd, F_SETFL, status_flags | O_NONBLOCK) == 0;
}

static inline quic_platform_wake quic_platform_wake_create(void)
{
    quic_platform_wake wake = malloc(sizeof(*wake));
    if (!wake)
        return QUIC_PLATFORM_INVALID_WAKE;
    int pipe_fds[2];
    if (pipe(pipe_fds) == 0) {
        if (quic_ios_configure_fd(pipe_fds[0]) && quic_ios_configure_fd(pipe_fds[1])) {
            *wake = (struct quic_ios_wake){.reader = pipe_fds[0], .writer = pipe_fds[1]};
            return wake;
        }
        close(pipe_fds[0]);
        close(pipe_fds[1]);
    }
    free(wake);
    return QUIC_PLATFORM_INVALID_WAKE;
}

static inline void quic_platform_wake_post(quic_platform_wake wake)
{
    const uint8_t signal = 1;
    ssize_t written;
    do {
        written = write(wake->writer, &signal, sizeof(signal));
    } while (written < 0 && errno == EINTR);
    if (written < 0 && errno == EAGAIN)
        return;
    if (written != (ssize_t)sizeof(signal))
        abort();
}

static inline void quic_platform_wake_clear(quic_platform_wake wake)
{
    uint8_t pending[256];
    ssize_t count;
    do {
        count = read(wake->reader, pending, sizeof(pending));
    } while (count > 0 || (count < 0 && errno == EINTR));
}

static inline void quic_platform_wake_destroy(quic_platform_wake wake)
{
    close(wake->writer);
    close(wake->reader);
    free(wake);
}

static inline int quic_platform_wake_reader(quic_platform_wake wake)
{
    return wake->reader;
}
#else
static inline quic_platform_wake quic_platform_wake_create(void)
{
    return eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
}

static inline void quic_platform_wake_post(quic_platform_wake wake)
{
    const uint64_t signal = 1;
    ssize_t written;
    do {
        written = write(wake, &signal, sizeof(signal));
    } while (written < 0 && errno == EINTR);
    if (written < 0 && errno == EAGAIN)
        return;
    /* Any other failure violates the owned eventfd's lifetime or write contract. */
    if (written != (ssize_t)sizeof(signal))
        abort();
}

static inline void quic_platform_wake_clear(quic_platform_wake wake)
{
    uint64_t signal;
    /* On EINTR the eventfd remains readable on the next pass. */
    ssize_t ignored = read(wake, &signal, sizeof(signal));
    (void)ignored;
}

static inline void quic_platform_wake_destroy(quic_platform_wake wake)
{
    close(wake);
}

static inline int quic_platform_wake_reader(quic_platform_wake wake)
{
    return wake;
}
#endif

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
#ifdef ZLINK_QUIC_PLATFORM_IOS
    int fd = socket(family, SOCK_DGRAM, IPPROTO_UDP);
    if (fd < 0)
        return QUIC_PLATFORM_INVALID_SOCKET;
    if (!quic_ios_configure_fd(fd)) {
        close(fd);
        return QUIC_PLATFORM_INVALID_SOCKET;
    }
#else
    int fd = socket(family, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, IPPROTO_UDP);
    if (fd < 0)
        return QUIC_PLATFORM_INVALID_SOCKET;
#endif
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
        {.fd = quic_platform_wake_reader(wake), .events = POLLIN},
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
