/* SPDX-License-Identifier: MPL-2.0 */
#include <assert.h>
#include <errno.h>
#include <intrin.h>
#include <limits.h>
#include <process.h>
#include <stdlib.h>

static inline const char *quic_platform_default_ca_bundle(void)
{
    return NULL;
}

static inline bool quic_platform_mutex_init(quic_platform_mutex *mutex)
{
    InitializeSRWLock(mutex);
    return true;
}

static inline void quic_platform_mutex_destroy(quic_platform_mutex *mutex)
{
    (void)mutex;
}

static inline void quic_platform_mutex_lock(quic_platform_mutex *mutex)
{
    AcquireSRWLockExclusive(mutex);
}

static inline void quic_platform_mutex_unlock(quic_platform_mutex *mutex)
{
    ReleaseSRWLockExclusive(mutex);
}

static inline bool quic_platform_cond_init(quic_platform_cond *cond)
{
    InitializeConditionVariable(cond);
    return true;
}

static inline void quic_platform_cond_destroy(quic_platform_cond *cond)
{
    (void)cond;
}

static inline void quic_platform_cond_wait(quic_platform_cond *cond, quic_platform_mutex *mutex)
{
    SleepConditionVariableSRW(cond, mutex, INFINITE, 0);
}

static inline int quic_platform_cond_wait_until(quic_platform_cond *cond,
                                                quic_platform_mutex *mutex,
                                                uint64_t deadline_ns)
{
    const uint64_t now = quic_platform_monotonic_ns();
    if (now >= deadline_ns)
        return ETIMEDOUT;
    const uint64_t ms = (deadline_ns - now + UINT64_C(999999)) / UINT64_C(1000000);
    /* INFINITE is reserved, including when timeout_ms was UINT32_MAX. */
    const DWORD timeout = ms >= INFINITE ? INFINITE - 1 : (DWORD)ms;
    if (SleepConditionVariableSRW(cond, mutex, timeout, 0))
        return 0;
    return GetLastError() == ERROR_TIMEOUT ? ETIMEDOUT : EIO;
}

static inline void quic_platform_cond_broadcast(quic_platform_cond *cond)
{
    WakeAllConditionVariable(cond);
}

typedef struct quic_win_thread_start {
    void *(*entry)(void *);
    void *arg;
} quic_win_thread_start;

static unsigned __stdcall quic_win_thread_entry(void *data)
{
    const quic_win_thread_start start = *(quic_win_thread_start *)data;
    free(data);
    start.entry(start.arg);
    return 0;
}

static inline bool quic_platform_thread_create(quic_platform_thread *thread,
                                               void *(*entry)(void *), void *arg)
{
    quic_win_thread_start *start = malloc(sizeof(*start));
    if (!start)
        return false;
    *start = (quic_win_thread_start){entry, arg};
    uintptr_t handle = _beginthreadex(NULL, 0, quic_win_thread_entry, start, 0, NULL);
    if (!handle) {
        free(start);
        return false;
    }
    *thread = (HANDLE)handle;
    return true;
}

static inline bool quic_platform_thread_create_detached(void *(*entry)(void *), void *arg)
{
    quic_platform_thread thread;
    if (!quic_platform_thread_create(&thread, entry, arg))
        return false;
    CloseHandle(thread);
    return true;
}

static inline void quic_platform_thread_join(quic_platform_thread thread)
{
    if (WaitForSingleObject(thread, INFINITE) != WAIT_OBJECT_0)
        abort();
    CloseHandle(thread);
}

static SRWLOCK quic_win_network_lock = SRWLOCK_INIT;
static size_t quic_win_network_refs;

static inline bool quic_platform_network_acquire(void)
{
    AcquireSRWLockExclusive(&quic_win_network_lock);
    WSADATA data;
    const bool ready = quic_win_network_refs || WSAStartup(MAKEWORD(2, 2), &data) == 0;
    if (ready)
        ++quic_win_network_refs;
    ReleaseSRWLockExclusive(&quic_win_network_lock);
    return ready;
}

static inline void quic_platform_network_release(void)
{
    AcquireSRWLockExclusive(&quic_win_network_lock);
    assert(quic_win_network_refs > 0);
    if (--quic_win_network_refs == 0)
        WSACleanup();
    ReleaseSRWLockExclusive(&quic_win_network_lock);
}

static inline uint64_t quic_platform_monotonic_ns(void)
{
    /* The frequency is fixed at boot; read it once. A racing first call
     * stores the same value. */
    static volatile LONGLONG frequency;
    LONGLONG hz = frequency;
    if (!hz) {
        LARGE_INTEGER value;
        QueryPerformanceFrequency(&value);
        frequency = hz = value.QuadPart;
    }
    LARGE_INTEGER counter;
    QueryPerformanceCounter(&counter);
    uint64_t high, remainder;
    const uint64_t low = _umul128((uint64_t)counter.QuadPart, UINT64_C(1000000000), &high);
    return high < (uint64_t)hz
        ? _udiv128(high, low, (uint64_t)hz, &remainder)
        : UINT64_MAX;
}

static inline SOCKET quic_win_socket(int family, int type, int protocol)
{
    return WSASocketW(family, type, protocol, NULL, 0, WSA_FLAG_NO_HANDLE_INHERIT);
}

static inline bool quic_win_nonblocking(SOCKET socket)
{
    u_long enabled = 1;
    return ioctlsocket(socket, FIONBIO, &enabled) == 0;
}

struct quic_win_wake {
    SOCKET reader;
    SOCKET writer;
};

static inline quic_platform_wake quic_platform_wake_create(void)
{
    if (!quic_platform_network_acquire())
        return QUIC_PLATFORM_INVALID_WAKE;

    SOCKET listener = quic_win_socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    SOCKET writer = INVALID_SOCKET, reader = INVALID_SOCKET;
    quic_platform_wake wake = NULL;
    struct sockaddr_in address = {.sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    int len = sizeof(address);
    if (listener == INVALID_SOCKET ||
        bind(listener, (const struct sockaddr *)&address, len) != 0 ||
        getsockname(listener, (struct sockaddr *)&address, &len) != 0 ||
        listen(listener, SOMAXCONN) != 0)
        goto done;

    writer = quic_win_socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    const BOOL enabled = TRUE;
    if (writer == INVALID_SOCKET ||
        setsockopt(writer, IPPROTO_TCP, TCP_NODELAY, (const char *)&enabled, sizeof(enabled)) != 0 ||
        connect(writer, (const struct sockaddr *)&address, len) != 0)
        goto done;

    struct sockaddr_in source, peer;
    len = sizeof(source);
    if (getsockname(writer, (struct sockaddr *)&source, &len) != 0)
        goto done;
    len = sizeof(peer);
    reader = accept(listener, (struct sockaddr *)&peer, &len);
    if (reader == INVALID_SOCKET ||
        peer.sin_addr.s_addr != source.sin_addr.s_addr || peer.sin_port != source.sin_port ||
        !SetHandleInformation((HANDLE)reader, HANDLE_FLAG_INHERIT, 0) ||
        !quic_win_nonblocking(reader) || !quic_win_nonblocking(writer))
        goto done;

    wake = malloc(sizeof(*wake));
    if (wake)
        *wake = (struct quic_win_wake){reader, writer};

done:
    if (listener != INVALID_SOCKET)
        closesocket(listener);
    if (!wake) {
        if (reader != INVALID_SOCKET)
            closesocket(reader);
        if (writer != INVALID_SOCKET)
            closesocket(writer);
        quic_platform_network_release();
    }
    return wake;
}

static inline void quic_platform_wake_post(quic_platform_wake wake)
{
    const char byte = 1;
    int error;
    do {
        if (send(wake->writer, &byte, sizeof(byte), 0) == sizeof(byte))
            return;
        error = WSAGetLastError();
    } while (error == WSAEINTR);
    /* A full send buffer still holds wake bytes. For a broken pair, let
     * the waiter observe the socket error or EOF. */
    if (error != WSAEWOULDBLOCK)
        shutdown(wake->writer, SD_SEND);
}

static inline void quic_platform_wake_clear(quic_platform_wake wake)
{
    char bytes[4096];
    /* Bound the drain so continuous posts cannot starve UDP or expiry. */
    recv(wake->reader, bytes, sizeof(bytes), 0);
}

static inline void quic_platform_wake_destroy(quic_platform_wake wake)
{
    closesocket(wake->reader);
    closesocket(wake->writer);
    free(wake);
    quic_platform_network_release();
}

static inline quic_platform_socket quic_platform_udp_open(
    int family, const struct sockaddr *remote, quic_platform_socklen remote_len,
    struct sockaddr_storage *local, quic_platform_socklen *local_len)
{
    SOCKET socket = quic_win_socket(family, SOCK_DGRAM, IPPROTO_UDP);
    if (socket == INVALID_SOCKET)
        return INVALID_SOCKET;
    if (quic_win_nonblocking(socket) && connect(socket, remote, remote_len) == 0 &&
        getsockname(socket, (struct sockaddr *)local, local_len) == 0)
        return socket;
    closesocket(socket);
    return INVALID_SOCKET;
}

static inline void quic_platform_udp_close(quic_platform_socket socket)
{
    closesocket(socket);
}

static inline quic_platform_result quic_win_udp_error(int error)
{
    switch (error) {
    case WSAEWOULDBLOCK:
        return QUIC_PLATFORM_WOULD_BLOCK;
    case WSAEINTR:
        return QUIC_PLATFORM_INTERRUPTED;
    default:
        /* Includes connected-UDP ICMP reports: WSAECONNRESET (port
         * unreachable) and WSAENETRESET (TTL expired). */
        return QUIC_PLATFORM_FATAL;
    }
}

static inline quic_platform_result quic_platform_udp_send(
    quic_platform_socket socket, const uint8_t *data, size_t size)
{
    if (size > INT_MAX)
        return QUIC_PLATFORM_FATAL;
    for (;;) {
        int sent = send(socket, (const char *)data, (int)size, 0);
        if (sent != SOCKET_ERROR)
            return sent == (int)size ? QUIC_PLATFORM_OK : QUIC_PLATFORM_FATAL;
        quic_platform_result result = quic_win_udp_error(WSAGetLastError());
        if (result != QUIC_PLATFORM_INTERRUPTED)
            return result;
    }
}

static inline quic_platform_result quic_platform_udp_receive(
    quic_platform_socket socket, uint8_t *data, size_t capacity, size_t *size)
{
    if (capacity > INT_MAX)
        return QUIC_PLATFORM_FATAL;
    int received = recv(socket, (char *)data, (int)capacity, 0);
    if (received == SOCKET_ERROR)
        return quic_win_udp_error(WSAGetLastError());
    *size = (size_t)received;
    return QUIC_PLATFORM_OK;
}

static inline bool quic_platform_is_ip_literal(const char *name)
{
    uint8_t ip[16];
    return InetPtonA(AF_INET, name, ip) == 1 || InetPtonA(AF_INET6, name, ip) == 1;
}

static inline quic_platform_result quic_platform_wait(
    quic_platform_wake wake, quic_platform_udp_wait *udp, int timeout_ms, bool *wake_ready)
{
    WSAPOLLFD fds[] = {
        {.fd = wake->reader, .events = POLLRDNORM},
        {.fd = udp->socket,
         .events = (udp->want_read ? POLLRDNORM : 0) | (udp->want_write ? POLLWRNORM : 0)}
    };
    const ULONG count = udp->socket == INVALID_SOCKET ? 1 : 2;
    /* WSAPoll can report a timeout before timeout_ms has passed on the
     * monotonic clock (timer resolution). The wait contract is "at least
     * timeout_ms", so wait again for the remainder until the deadline. */
    const uint64_t deadline = timeout_ms < 0
        ? 0 : quic_platform_monotonic_ns() + (uint64_t)timeout_ms * UINT64_C(1000000);
    int ready = WSAPoll(fds, count, timeout_ms);
    while (ready == 0 && timeout_ms > 0) {
        const uint64_t now = quic_platform_monotonic_ns();
        if (now >= deadline)
            break;
        const uint64_t remaining_ms = (deadline - now + UINT64_C(999999)) / UINT64_C(1000000);
        ready = WSAPoll(fds, count, (int)remaining_ms);
    }
    *wake_ready = false;
    udp->read_ready = false;
    if (ready == SOCKET_ERROR)
        return WSAGetLastError() == WSAEINTR ? QUIC_PLATFORM_INTERRUPTED : QUIC_PLATFORM_FATAL;
    if (quic_platform_wait_has_error(fds[0].revents | fds[1].revents))
        return QUIC_PLATFORM_FATAL;
    *wake_ready = (fds[0].revents & POLLRDNORM) != 0;
    udp->read_ready = (fds[1].revents & POLLRDNORM) != 0;
    return ready == 0 ? QUIC_PLATFORM_TIMEOUT : QUIC_PLATFORM_OK;
}
