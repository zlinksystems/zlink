#define _GNU_SOURCE
#include <arpa/inet.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

static int trace_fd = -1;
static int peer_port;

static ssize_t (*next_send)(int, const void *, size_t, int);
static ssize_t (*next_sendto)(int, const void *, size_t, int,
                              const struct sockaddr *, socklen_t);
static ssize_t (*next_sendmsg)(int, const struct msghdr *, int);
static ssize_t (*next_write)(int, const void *, size_t);
static ssize_t (*next_writev)(int, const struct iovec *, int);

__attribute__((constructor)) static void setup(void)
{
    next_send = dlsym(RTLD_NEXT, "send");
    next_sendto = dlsym(RTLD_NEXT, "sendto");
    next_sendmsg = dlsym(RTLD_NEXT, "sendmsg");
    next_write = dlsym(RTLD_NEXT, "write");
    next_writev = dlsym(RTLD_NEXT, "writev");
    const char *path = getenv("XLANG_WRITE_TRACE");
    const char *port = getenv("XLANG_TRACE_PEER");
    if (path && port) {
        peer_port = atoi(port);
        trace_fd = open(path, O_WRONLY | O_APPEND | O_CREAT | O_CLOEXEC, 0600);
    }
}

static unsigned long long monotonic_ns(void)
{
    struct timespec stamp;
    clock_gettime(CLOCK_MONOTONIC, &stamp);
    return (unsigned long long) stamp.tv_sec * 1000000000ULL + stamp.tv_nsec;
}

static unsigned long long observe(int fd)
{
    if (trace_fd == -1 || fd == trace_fd)
        return 0;
    struct sockaddr_in peer;
    socklen_t length = sizeof(peer);
    const int saved_errno = errno;
    const int matches = getpeername(fd, (struct sockaddr *) &peer, &length) == 0
                        && peer.sin_family == AF_INET && ntohs(peer.sin_port) == peer_port;
    errno = saved_errno;
    return matches ? monotonic_ns() : 0;
}

static ssize_t record(unsigned long long start, size_t requested, ssize_t result)
{
    if (start) {
        const int saved_errno = errno;
        char line[144];
        int count = snprintf(line, sizeof(line), "%llu %llu %zu %zd %d\n",
                             start, monotonic_ns(), requested, result,
                             result < 0 ? saved_errno : 0);
        syscall(SYS_write, trace_fd, line, count);
        errno = saved_errno;
    }
    return result;
}

static size_t vector_size(const struct iovec *vector, size_t count)
{
    size_t total = 0;
    for (size_t index = 0; index < count; ++index)
        total += vector[index].iov_len;
    return total;
}

ssize_t send(int fd, const void *data, size_t size, int flags)
{
    const unsigned long long start = observe(fd);
    return record(start, size, next_send(fd, data, size, flags));
}

ssize_t sendto(int fd, const void *data, size_t size, int flags,
               const struct sockaddr *address, socklen_t length)
{
    const unsigned long long start = observe(fd);
    return record(start, size, next_sendto(fd, data, size, flags, address, length));
}

ssize_t sendmsg(int fd, const struct msghdr *message, int flags)
{
    const unsigned long long start = observe(fd);
    const size_t size = start ? vector_size(message->msg_iov, message->msg_iovlen) : 0;
    return record(start, size, next_sendmsg(fd, message, flags));
}

ssize_t write(int fd, const void *data, size_t size)
{
    const unsigned long long start = observe(fd);
    return record(start, size, next_write(fd, data, size));
}

ssize_t writev(int fd, const struct iovec *vector, int count)
{
    const unsigned long long start = observe(fd);
    const size_t size = start ? vector_size(vector, count) : 0;
    return record(start, size, next_writev(fd, vector, count));
}
