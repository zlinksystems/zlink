// SPDX-License-Identifier: MPL-2.0

// Linux loader audit for the STREAM contract test. Observe public Core calls
// made by the real .NET runner, forwarding each call with its original arguments.
#define _GNU_SOURCE
#include <link.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <zlink.h>

static int trace_fd;
static void *stream_poller;
static short stream_interest;
static int completion_wait_recorded;
static __typeof__(&zlink_stream_recv_packet) receive_packet;
static __typeof__(&zlink_socket_monitor_recv) receive_monitor;
static __typeof__(&zlink_send_rid) send_packet;
static __typeof__(&zlink_completion_recv) receive_completion;
static __typeof__(&zlink_poller_add) add_socket;
static __typeof__(&zlink_poller_modify) modify_socket;
static __typeof__(&zlink_poller_wait) wait_poller;

static void record(char event)
{
    if (write(trace_fd, &event, 1) != 1)
        _exit(125);
}

static void record_stdout(const char *line)
{
    const size_t length = strlen(line);
    if (write(STDOUT_FILENO, line, length) != (ssize_t)length)
        _exit(125);
}

static zlink_recv_result_t observe_receive(
    void *stream, const zlink_routing_id_t **route, zlink_msg_t *header,
    zlink_msg_t *body, zlink_recv_flags_t flags)
{
    zlink_recv_result_t result = receive_packet(stream, route, header, body, flags);
    if (result == ZLINK_RECV_OK) {
        if (trace_fd == STDOUT_FILENO)
            record_stdout("STREAM_TEST_RECV\n");
        else
            record('r');
    }
    return result;
}

static zlink_recv_result_t observe_monitor(
    void *monitor, zlink_socket_monitor_event_t *event, zlink_recv_flags_t flags)
{
    zlink_recv_result_t result = receive_monitor(monitor, event, flags);
    if (result == ZLINK_RECV_OK && event->event == ZLINK_EVENT_CONNECTION_READY)
        record_stdout("STREAM_TEST_READY\n");
    return result;
}

static zlink_submit_result_t observe_send(
    void *stream, const zlink_routing_id_t *route, zlink_msg_t *parts,
    size_t count, zlink_send_flags_t flags, void *context,
    zlink_completion_id_t *completion_id)
{
    zlink_submit_result_t result = send_packet(
        stream, route, parts, count, flags, context, completion_id);
    if (result == ZLINK_SUBMIT_OK)
        record('a');
    else if (result == ZLINK_SUBMIT_BACKPRESSURED)
        record('b');
    return result;
}

static zlink_recv_result_t observe_completion(
    void *stream, zlink_completion_t *completion, zlink_recv_flags_t flags)
{
    zlink_recv_result_t result = receive_completion(stream, completion, flags);
    if (result == ZLINK_RECV_OK && completion->kind == ZLINK_COMPLETION_WRITABLE
        && completion->send_result == ZLINK_SEND_ADMITTED)
        record('w');
    return result;
}

static zlink_config_result_t observe_add(
    void *poller, void *socket, void *user_data, short events)
{
    zlink_config_result_t result = add_socket(poller, socket, user_data, events);
    if (result == 0 && (events & ZLINK_POLLCOMPLETION) &&
        trace_fd != STDOUT_FILENO) {
        stream_poller = poller;
        stream_interest = events;
        if (events & ZLINK_POLLOUT)
            record('o');
    }
    return result;
}

static zlink_config_result_t observe_modify(
    void *poller, void *socket, short events)
{
    zlink_config_result_t result = modify_socket(poller, socket, events);
    if (result == 0 && poller == stream_poller) {
        stream_interest = events;
        if (events & ZLINK_POLLOUT)
            record('o');
    }
    return result;
}

static int observe_wait(void *poller, zlink_poller_event_t *events,
                        int count, long timeout, zlink_config_result_t *error)
{
    if (poller == stream_poller && stream_interest == ZLINK_POLLCOMPLETION &&
        timeout > 0 &&
        !completion_wait_recorded) {
        completion_wait_recorded = 1;
        record('p');
    }
    return wait_poller(poller, events, count, timeout, error);
}

unsigned int la_version(unsigned int version)
{
    if (version < LAV_CURRENT)
        return 0;
    trace_fd = atoi(getenv("STREAM_TEST_TRACE_FD"));
    return LAV_CURRENT;
}

unsigned int la_objopen(struct link_map *map, Lmid_t namespace_id,
                        uintptr_t *cookie)
{
    (void)namespace_id;
    (void)cookie;
    return LA_FLG_BINDFROM | (strstr(map->l_name, "/libzlink.so") ? LA_FLG_BINDTO : 0);
}

#if __SIZEOF_POINTER__ == 8
#define STREAM_SYMBIND la_symbind64
#else
#define STREAM_SYMBIND la_symbind32
#endif

uintptr_t STREAM_SYMBIND(ElfW(Sym) *symbol, unsigned int index,
                       uintptr_t *caller, uintptr_t *owner, unsigned int *flags,
                       const char *name)
{
    (void)index;
    (void)caller;
    (void)owner;
    (void)flags;
    if (strcmp(name, "zlink_stream_recv_packet") == 0) {
        receive_packet = (__typeof__(receive_packet))symbol->st_value;
        return (uintptr_t)observe_receive;
    }
    if (trace_fd == STDOUT_FILENO) {
        if (strcmp(name, "zlink_socket_monitor_recv") == 0) {
            receive_monitor = (__typeof__(receive_monitor))symbol->st_value;
            return (uintptr_t)observe_monitor;
        }
        return symbol->st_value;
    }
    if (strcmp(name, "zlink_send_rid") == 0) {
        send_packet = (__typeof__(send_packet))symbol->st_value;
        return (uintptr_t)observe_send;
    }
    if (strcmp(name, "zlink_completion_recv") == 0) {
        receive_completion = (__typeof__(receive_completion))symbol->st_value;
        return (uintptr_t)observe_completion;
    }
    if (strcmp(name, "zlink_poller_add") == 0) {
        add_socket = (__typeof__(add_socket))symbol->st_value;
        return (uintptr_t)observe_add;
    }
    if (strcmp(name, "zlink_poller_modify") == 0) {
        modify_socket = (__typeof__(modify_socket))symbol->st_value;
        return (uintptr_t)observe_modify;
    }
    if (strcmp(name, "zlink_poller_wait") == 0) {
        wait_poller = (__typeof__(wait_poller))symbol->st_value;
        return (uintptr_t)observe_wait;
    }
    return symbol->st_value;
}
