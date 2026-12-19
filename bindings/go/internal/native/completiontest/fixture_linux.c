// SPDX-License-Identifier: MPL-2.0

#include "zlink.h"
#include <assert.h>
#include <errno.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <sched.h>

static _Atomic(void *) fixture_socket;
static _Atomic(void *) watched_context;
static _Atomic int override_empty_poller_wait;
static _Atomic int override_missing_poller_modify;
static _Atomic int override_poll_failure;
static _Atomic int override_close_busy;
static _Atomic int early_send_wait;
static _Atomic int pause_at, destroys, poller_calls;
static _Atomic uintptr_t wake_slot;
void fixture_pause(int at) { atomic_store(&pause_at, at); }
int fixture_paused(void) { return atomic_load(&pause_at) == -1; }
void fixture_release(void) { atomic_store(&pause_at, 0); }
int fixture_destroys(void) { return atomic_load(&destroys); }
int fixture_poller_calls(void) { return atomic_load(&poller_calls); }
void fixture_wake(uintptr_t slot) { atomic_store(&wake_slot, slot); }

static void pause_once(int point)
{
    if (atomic_compare_exchange_strong(&pause_at, &point, -1))
        while (fixture_paused())
            sched_yield();
}

zlink_close_result_t __real_zlink_poller_destroy(void **);
zlink_close_result_t __wrap_zlink_poller_destroy(void **handle)
{
    atomic_fetch_add(&destroys, 1);
    pause_once(8);
    zlink_close_result_t rc = __real_zlink_poller_destroy(handle);
    pause_once(11);
    return rc;
}

int __real_zlink_poller_size(void *, zlink_config_result_t *);
int __wrap_zlink_poller_size(void *handle, zlink_config_result_t *error)
{
    atomic_fetch_add(&poller_calls, 1);
    int rc = __real_zlink_poller_size(handle, error);
    pause_once(7);
    return rc;
}

zlink_config_result_t __real_zlink_poller_add(void *, void *, void *, short);
zlink_config_result_t __wrap_zlink_poller_add(void *p, void *s, void *data, short mask)
{
    atomic_fetch_add(&poller_calls, 1);
    zlink_config_result_t rc = __real_zlink_poller_add(p, s, data, mask);
    pause_once(2);
    return rc;
}

zlink_config_result_t __real_zlink_poller_remove(void *, void *);
zlink_config_result_t __wrap_zlink_poller_remove(void *p, void *s)
{
    atomic_fetch_add(&poller_calls, 1);
    zlink_config_result_t rc = __real_zlink_poller_remove(p, s);
    pause_once(3);
    return rc;
}

zlink_config_result_t __real_zlink_poller_add_fd(void *p, zlink_fd_t fd, void *data, short mask);
zlink_config_result_t __wrap_zlink_poller_add_fd(void *p, zlink_fd_t fd, void *data, short mask)
{
    atomic_fetch_add(&poller_calls, 1);
    return __real_zlink_poller_add_fd(p, fd, data, mask);
}

zlink_config_result_t __real_zlink_poller_modify_fd(void *p, zlink_fd_t fd, short mask);
zlink_config_result_t __wrap_zlink_poller_modify_fd(void *p, zlink_fd_t fd, short mask)
{
    atomic_fetch_add(&poller_calls, 1);
    return __real_zlink_poller_modify_fd(p, fd, mask);
}

zlink_config_result_t __real_zlink_poller_remove_fd(void *p, zlink_fd_t fd);
zlink_config_result_t __wrap_zlink_poller_remove_fd(void *p, zlink_fd_t fd)
{
    atomic_fetch_add(&poller_calls, 1);
    return __real_zlink_poller_remove_fd(p, fd);
}

zlink_config_result_t __real_zlink_poller_add_timer(void *p, void *timer, void *data);
zlink_config_result_t __wrap_zlink_poller_add_timer(void *p, void *timer, void *data)
{
    atomic_fetch_add(&poller_calls, 1);
    return __real_zlink_poller_add_timer(p, timer, data);
}

zlink_config_result_t __real_zlink_poller_remove_timer(void *p, void *timer);
zlink_config_result_t __wrap_zlink_poller_remove_timer(void *p, void *timer)
{
    atomic_fetch_add(&poller_calls, 1);
    return __real_zlink_poller_remove_timer(p, timer);
}

static uintptr_t invalid_wait_context;
enum fixture_backpressure { no_backpressure, tokenless_backpressure, writable_backpressure, invalid_writable_backpressure };
static _Atomic enum fixture_backpressure submit_backpressure;
static zlink_completion_t records[16];
static size_t read_index, write_index, trace_size;
static char trace[64];

static int owns_socket(void *socket)
{
    return socket != NULL && socket == atomic_load(&fixture_socket);
}

static void record_call(char call)
{
    assert(trace_size + 1 < sizeof(trace));
    trace[trace_size++] = call;
    trace[trace_size] = '\0';
}

void fixture_start(void *socket)
{
    assert(atomic_load(&fixture_socket) == NULL);
    read_index = write_index = trace_size = 0;
    invalid_wait_context = 0;
    trace[0] = '\0';
    atomic_store(&fixture_socket, socket);
    atomic_store(&override_empty_poller_wait, 0);
    atomic_store(&override_missing_poller_modify, 0);
    atomic_store(&override_poll_failure, 0);
    atomic_store(&override_close_busy, 0);
    atomic_store(&early_send_wait, 0);
    atomic_store(&submit_backpressure, no_backpressure);
}

void fixture_stop(void) {
    atomic_store(&fixture_socket, NULL);
    atomic_store(&watched_context, NULL);
    atomic_store(&override_empty_poller_wait, 0);
    atomic_store(&override_missing_poller_modify, 0);
    atomic_store(&override_poll_failure, 0);
    atomic_store(&override_close_busy, 0);
    atomic_store(&early_send_wait, 0);
    atomic_store(&submit_backpressure, no_backpressure);
}
void fixture_watch_context(void *context) { atomic_store(&watched_context, context); }
void fixture_override_empty_poller_wait_once(void) { atomic_store(&override_empty_poller_wait, 1); }
void fixture_override_missing_poller_modify_once(void) { atomic_store(&override_missing_poller_modify, 1); }
void fixture_override_poll_failure_once(void) { atomic_store(&override_poll_failure, 1); }
void fixture_override_close_busy_once(void) { atomic_store(&override_close_busy, 1); }
void fixture_early_send_wait_once(void) { atomic_store(&early_send_wait, 1); }
int fixture_early_send_waiting(void) { return atomic_load(&early_send_wait) == 2; }
void fixture_release_early_send(void) { atomic_store(&early_send_wait, 3); }
void fixture_backpressure_once(int with_token)
{
    atomic_store(&submit_backpressure, with_token ? writable_backpressure : tokenless_backpressure);
}
void fixture_invalid_wait_token_once(void)
{
    atomic_store(&submit_backpressure, invalid_writable_backpressure);
}
uintptr_t fixture_invalid_wait_context(void) { return invalid_wait_context; }
const char *fixture_trace(void) { return trace; }

int __real_zlink_close(void *);
int __wrap_zlink_close(void *socket)
{
    if (owns_socket(socket) && atomic_exchange(&override_close_busy, 0)) {
        pause_once(9);
        errno = EBUSY;
        return ZLINK_CLOSE_BUSY;
    }
    return __real_zlink_close(socket);
}

int __real_zlink_poll(zlink_pollitem_t *, int, long, zlink_config_result_t *);
int __wrap_zlink_poll(zlink_pollitem_t *items, int count, long timeout, zlink_config_result_t *error_out)
{
    if (atomic_exchange(&override_poll_failure, 0)) {
        if (error_out != NULL)
            *error_out = ZLINK_CONFIG_OK;
        errno = EBUSY;
        return -1;
    }
    return __real_zlink_poll(items, count, timeout, error_out);
}

int __real_zlink_poller_wait(void *, zlink_poller_event_t *, int, long, zlink_config_result_t *);
int __wrap_zlink_poller_wait(void *poller, zlink_poller_event_t *events, int capacity, long timeout,
                             zlink_config_result_t *error_out)
{
    atomic_fetch_add(&poller_calls, 1);
    pause_once(4);
    uintptr_t slot = atomic_exchange(&wake_slot, 0);
    if (slot && capacity > 0) {
        memset(events, 0, sizeof(*events));
        events->source_kind = ZLINK_POLLER_SOURCE_SOCKET;
        events->socket = atomic_load(&fixture_socket);
        events->user_data = (void *)slot;
        events->events = ZLINK_POLLCOMPLETION;
        return 1;
    }
    if (capacity == 0 && atomic_exchange(&override_empty_poller_wait, 0)) {
        if (error_out != NULL)
            *error_out = ZLINK_CONFIG_BUSY;
        errno = EBUSY;
        return -1;
    }
    return __real_zlink_poller_wait(poller, events, capacity, timeout, error_out);
}

zlink_config_result_t __real_zlink_poller_modify(void *, void *, short);
zlink_config_result_t __wrap_zlink_poller_modify(void *poller, void *source, short events)
{
    atomic_fetch_add(&poller_calls, 1);
    if (atomic_exchange(&override_missing_poller_modify, 0)) {
        errno = EBUSY;
        return ZLINK_CONFIG_BUSY;
    }
    zlink_config_result_t rc = __real_zlink_poller_modify(poller, source, events);
    pause_once(6);
    return rc;
}

int __real_zlink_ctx_shutdown(void *);
int __wrap_zlink_ctx_shutdown(void *context)
{
    const int rc = __real_zlink_ctx_shutdown(context);
    if (context != NULL && context == atomic_load(&watched_context) && rc == ZLINK_CLOSE_OK)
        record_call('S');
    return rc;
}

int __real_zlink_ctx_term(void *);
int __wrap_zlink_ctx_term(void *context)
{
    pause_once(10);
    const int rc = __real_zlink_ctx_term(context);
    if (context != NULL && context == atomic_load(&watched_context) && rc == ZLINK_CLOSE_OK)
        record_call('T');
    return rc;
}

static zlink_completion_t *append_record(uint64_t id, uintptr_t context)
{
    assert(write_index < sizeof(records) / sizeof(records[0]));
    zlink_completion_t *record = &records[write_index++];
    memset(record, 0, sizeof(*record));
    record->struct_size = sizeof(*record);
    record->completion_id = id;
    record->user_context = (void *) context;
    return record;
}

void fixture_writable(uint64_t id, uintptr_t context, const char *rid)
{
    zlink_completion_t *record = append_record(id, context);
    record->kind = ZLINK_COMPLETION_WRITABLE;
    record->send_result = ZLINK_SEND_ADMITTED;
    size_t size = strlen(rid);
    assert(size <= sizeof(record->peer_rid.data));
    record->peer_rid.size = (uint8_t) size;
    memcpy(record->peer_rid.data, rid, size);
}

void fixture_writable_result(uint64_t id, uintptr_t context, const char *rid,
                             int result, int terminal_errno)
{
    zlink_completion_t *record = append_record(id, context);
    record->kind = ZLINK_COMPLETION_WRITABLE;
    record->send_result = (zlink_send_complete_result_t) result;
    record->send_terminal_errno = terminal_errno;
    size_t size = strlen(rid);
    assert(size <= sizeof(record->peer_rid.data));
    record->peer_rid.size = (uint8_t) size;
    memcpy(record->peer_rid.data, rid, size);
}

void fixture_request(uint64_t id, uintptr_t context)
{
    zlink_completion_t *record = append_record(id, context);
    record->kind = ZLINK_COMPLETION_REQUEST;
    record->request_result = ZLINK_REQUEST_OK;
}

static _Atomic int reply_releases;

static void release_reply_part(void *data, void *hint)
{
    (void) hint;
    free(data);
    atomic_fetch_add(&reply_releases, 1);
}

void fixture_request_parts(uint64_t id, uintptr_t context, int invalid_second)
{
    fixture_request(id, context);
    zlink_completion_t *record = &records[write_index - 1];
    record->reply_part_count = 3;
    record->reply_parts = calloc(record->reply_part_count, sizeof(zlink_msg_t));
    assert(record->reply_parts != NULL);
    atomic_store(&reply_releases, 0);
    for (size_t i = 0; i < record->reply_part_count; ++i) {
        if (invalid_second && i == 1)
            continue;
        char *data = malloc(64);
        assert(data != NULL);
        memset(data, 'a' + (int) i, 64);
        assert(zlink_msg_init_data(&record->reply_parts[i], data, 64,
                                   release_reply_part, NULL) == ZLINK_CONFIG_OK);
    }
}

int fixture_reply_releases(void) { return atomic_load(&reply_releases); }

zlink_recv_result_t __real_zlink_completion_recv(void *, zlink_completion_t *, zlink_recv_flags_t);
zlink_recv_result_t __wrap_zlink_completion_recv(void *socket, zlink_completion_t *out, zlink_recv_flags_t flags)
{
    if (!owns_socket(socket))
        return __real_zlink_completion_recv(socket, out, flags);
    assert(flags == ZLINK_RECV_FLAGS_DONTWAIT);
    if (read_index == write_index) {
        pause_once(5);
        record_call('N');
        errno = EAGAIN;
        return ZLINK_RECV_NO_DATA;
    }
    *out = records[read_index++];
    record_call(out->kind == ZLINK_COMPLETION_WRITABLE ? 'W' : 'Q');
    return ZLINK_RECV_OK;
}

static int reject_with_backpressure(zlink_msg_t *parts, size_t part_count, void *context,
                                    zlink_completion_id_t *id)
{
    enum fixture_backpressure mode = atomic_exchange(&submit_backpressure, no_backpressure);
    if (mode == no_backpressure)
        return 0;
    zlink_multipart_close(parts, part_count);
    if (id != NULL)
        *id = 0;
    if (mode == writable_backpressure) {
        assert(id != NULL);
        *id = 41;
        fixture_writable(*id, (uintptr_t) context, "submit-target");
    }
    if (mode == invalid_writable_backpressure) {
        assert(id != NULL);
        *id = 41;
        invalid_wait_context = (uintptr_t) context;
    }
    record_call('B');
    errno = mode == invalid_writable_backpressure ? EINVAL : EAGAIN;
    return 1;
}

static zlink_submit_result_t admit(zlink_msg_t *parts, size_t part_count,
                                  zlink_send_flags_t flags, void *context,
                                  zlink_completion_id_t *id, int request)
{
    assert(flags == ZLINK_SEND_FLAGS_DONTWAIT);
    assert(part_count > 0);
    if (reject_with_backpressure(parts, part_count, context, id))
        return ZLINK_SUBMIT_BACKPRESSURED;
    int expected = 1;
    if (!request && atomic_compare_exchange_strong(&early_send_wait, &expected, 4)) {
        *id = 41;
        fixture_writable(*id, (uintptr_t) context, "submit-target");
        expected = 4;
        atomic_compare_exchange_strong(&early_send_wait, &expected, 2);
        while (atomic_load(&early_send_wait) == 2)
            sched_yield();
        errno = EAGAIN;
        return ZLINK_SUBMIT_BACKPRESSURED;
    }
    zlink_multipart_close(parts, part_count);
    if (id)
        *id = 0;
    record_call(request ? 'R' : 'S');
    if (request) {
        assert(id != NULL);
        *id = 900;
        fixture_request(*id, (uintptr_t) context);
    }
    pause_once(1);
    return ZLINK_SUBMIT_OK;
}

zlink_submit_result_t __real_zlink_send(void *, zlink_msg_t *, size_t, zlink_send_flags_t, void *, zlink_completion_id_t *);
zlink_submit_result_t __wrap_zlink_send(void *socket, zlink_msg_t *parts, size_t part_count, zlink_send_flags_t flags, void *context, zlink_completion_id_t *id)
{
    if (!owns_socket(socket))
        return __real_zlink_send(socket, parts, part_count, flags, context, id);
    return admit(parts, part_count, flags, context, id, 0);
}

zlink_submit_result_t __real_zlink_send_rid(void *, const zlink_routing_id_t *, zlink_msg_t *, size_t, zlink_send_flags_t, void *, zlink_completion_id_t *);
zlink_submit_result_t __wrap_zlink_send_rid(void *socket, const zlink_routing_id_t *rid, zlink_msg_t *parts, size_t part_count, zlink_send_flags_t flags, void *context, zlink_completion_id_t *id)
{
    if (!owns_socket(socket))
        return __real_zlink_send_rid(socket, rid, parts, part_count, flags, context, id);
    return admit(parts, part_count, flags, context, id, 0);
}

zlink_submit_result_t __real_zlink_request(void *, const zlink_routing_id_t *, zlink_msg_t *, size_t, zlink_send_flags_t, uint32_t, void *, zlink_completion_id_t *);
zlink_submit_result_t __wrap_zlink_request(void *socket, const zlink_routing_id_t *rid, zlink_msg_t *parts, size_t part_count, zlink_send_flags_t flags, uint32_t timeout, void *context, zlink_completion_id_t *id)
{
    if (!owns_socket(socket))
        return __real_zlink_request(socket, rid, parts, part_count, flags, timeout, context, id);
    return admit(parts, part_count, flags, context, id, 1);
}

zlink_submit_result_t __real_zlink_reply(void *, const zlink_routing_id_t *, zlink_reply_token_t, zlink_msg_t *, size_t);
zlink_submit_result_t __wrap_zlink_reply(void *socket, const zlink_routing_id_t *rid, zlink_reply_token_t token, zlink_msg_t *parts, size_t part_count)
{
    if (owns_socket(socket) && reject_with_backpressure(parts, part_count, NULL, NULL))
        return ZLINK_SUBMIT_BACKPRESSURED;
    return __real_zlink_reply(socket, rid, token, parts, part_count);
}
