#include <errno.h>
#include <stdint.h>
#include <string.h>

#include <zlink.h>

#define CHECK(expr)                                                                                \
    do {                                                                                           \
        if (!(expr))                                                                               \
            return __LINE__;                                                                       \
    } while (0)

enum
{
    PAYLOAD_SIZE = 64,
    MAX_FILL_ATTEMPTS = 512
};

static int init_part (zlink_msg_t *part, const void *data, size_t size)
{
    CHECK (zlink_msg_init_size (part, size) == ZLINK_CONFIG_OK);
    if (size != 0)
        memcpy (zlink_msg_data (part), data, size);
    return 0;
}

static int check_part_consumed (zlink_msg_t *part)
{
    CHECK (zlink_msg_size (part) == 0);
    CHECK (zlink_msg_close (part) == ZLINK_CONFIG_OK);
    return 0;
}

static int configure_small_hwm (void *socket)
{
    const uint64_t hwm = 4u * ((uint64_t) PAYLOAD_SIZE + sizeof (zlink_msg_t));
    CHECK (zlink_set_option (socket, ZLINK_OPT_SNDHWM, &hwm, sizeof (hwm)) == ZLINK_CONFIG_OK);
    CHECK (zlink_set_option (socket, ZLINK_OPT_RCVHWM, &hwm, sizeof (hwm)) == ZLINK_CONFIG_OK);
    return 0;
}

static int wait_socket (void *socket, short events)
{
    zlink_pollitem_t item = {socket, 0, events, 0};
    zlink_config_result_t error = ZLINK_CONFIG_INTERNAL_ERROR;
    CHECK (zlink_poll (&item, 1, 5000, &error) == 1);
    CHECK (error == ZLINK_CONFIG_OK);
    CHECK ((item.revents & events) == events);
    return 0;
}

static int receive_part (void *dealer, const void *expected, size_t expected_size)
{
    CHECK (wait_socket (dealer, ZLINK_POLLIN) == 0);

    zlink_msg_t part;
    size_t part_count = 0;
    CHECK (zlink_recv (dealer, NULL, &part, 1, &part_count, ZLINK_RECV_FLAGS_DONTWAIT)
           == ZLINK_RECV_OK);
    CHECK (part_count == 1);
    CHECK (zlink_msg_size (&part) == expected_size);
    CHECK (memcmp (zlink_msg_data (&part), expected, expected_size) == 0);
    zlink_multipart_close (&part, part_count);
    return 0;
}

static int check_no_completion (void *socket)
{
    zlink_completion_t completion;
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);

    errno = 0;
    CHECK (zlink_completion_recv (socket, &completion, ZLINK_RECV_FLAGS_DONTWAIT)
           == ZLINK_RECV_NO_DATA);
    CHECK (errno == EAGAIN);
    CHECK (zlink_errno () == EAGAIN);
    zlink_completion_close (&completion);
    return 0;
}

static int fill_until_backpressured (void *router,
                                     const zlink_routing_id_t *target,
                                     const void *payload,
                                     size_t payload_size,
                                     void *user_context,
                                     size_t *accepted_out,
                                     zlink_completion_id_t *wait_token_out)
{
    size_t attempt;
    for (attempt = 0; attempt != MAX_FILL_ATTEMPTS; ++attempt) {
        zlink_msg_t part;
        zlink_completion_id_t completion_id = UINT64_MAX;
        CHECK (init_part (&part, payload, payload_size) == 0);

        errno = 0;
        const zlink_submit_result_t result =
          zlink_send_rid (router, target, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                          user_context, &completion_id);
        const int submit_errno = zlink_errno ();
        const int system_errno = errno;
        CHECK (check_part_consumed (&part) == 0);

        if (result == ZLINK_SUBMIT_BACKPRESSURED) {
            CHECK (submit_errno == EAGAIN);
            CHECK (system_errno == EAGAIN);
            CHECK (completion_id != 0);
            CHECK (attempt != 0);
            *accepted_out = attempt;
            *wait_token_out = completion_id;
            return 0;
        }

        CHECK (result == ZLINK_SUBMIT_OK);
        CHECK (completion_id == 0);
    }

    return __LINE__;
}

static int fill_requests_until_backpressured (
  void *dealer,
  const void *payload,
  size_t payload_size,
  void *user_context,
  size_t *accepted_out,
  zlink_completion_id_t *wait_token_out)
{
    size_t attempt;
    for (attempt = 0; attempt != MAX_FILL_ATTEMPTS; ++attempt) {
        zlink_msg_t part;
        zlink_completion_id_t completion_id = 0;
        CHECK (init_part (&part, payload, payload_size) == 0);

        errno = 0;
        const zlink_submit_result_t result = zlink_request (
          dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, 120000,
          user_context, &completion_id);
        const int submit_errno = zlink_errno ();
        CHECK (check_part_consumed (&part) == 0);

        if (result == ZLINK_SUBMIT_BACKPRESSURED) {
            CHECK (submit_errno == EAGAIN);
            CHECK (completion_id != 0);
            CHECK (attempt != 0);
            *accepted_out = attempt;
            *wait_token_out = completion_id;
            return 0;
        }
        CHECK (result == ZLINK_SUBMIT_OK);
        CHECK (completion_id != 0);
    }
    return __LINE__;
}

static int receive_request (void *router,
                            const void *expected,
                            size_t expected_size,
                            zlink_routing_id_t *source_rid_out,
                            zlink_reply_token_t *reply_token_out)
{
    CHECK (wait_socket (router, ZLINK_POLLIN) == 0);
    const zlink_routing_id_t *source_rid = NULL;
    zlink_msg_t part;
    size_t part_count = 0;
    CHECK (zlink_router_recv (router, &source_rid, reply_token_out, &part, 1,
                              &part_count, ZLINK_RECV_FLAGS_DONTWAIT)
           == ZLINK_RECV_OK);
    CHECK (source_rid != NULL);
    CHECK (source_rid->size != 0);
    CHECK (*reply_token_out != 0);
    CHECK (part_count == 1);
    CHECK (zlink_msg_size (&part) == expected_size);
    CHECK (memcmp (zlink_msg_data (&part), expected, expected_size) == 0);
    if (source_rid_out != NULL) {
        memset (source_rid_out, 0, sizeof (*source_rid_out));
        source_rid_out->size = source_rid->size;
        memcpy (source_rid_out->data, source_rid->data, source_rid->size);
    }
    zlink_multipart_close (&part, part_count);
    return 0;
}

static int test_request_wait_token_flow (void *dealer,
                                         void *router,
                                         const void *payload,
                                         size_t payload_size)
{
    int poller_context = 81;
    int wait_context = 82;
    void *poller = zlink_poller_new ();
    CHECK (poller != NULL);
    CHECK (zlink_poller_add (poller, dealer, &poller_context,
                             ZLINK_POLLCOMPLETION) == ZLINK_CONFIG_OK);

    size_t accepted = 0;
    zlink_completion_id_t wait_token = 0;
    CHECK (fill_requests_until_backpressured (
             dealer, payload, payload_size, &wait_context, &accepted,
             &wait_token)
           == 0);
    CHECK (accepted != 0);
    CHECK (wait_token != 0);
    CHECK (check_no_completion (dealer) == 0);

    size_t drained = 0;
    int writable_ready = 0;
    while (drained != accepted && !writable_ready) {
        zlink_reply_token_t ignored_reply_token = 0;
        CHECK (receive_request (router, payload, payload_size, NULL,
                                &ignored_reply_token) == 0);
        ++drained;

        zlink_poller_event_t event;
        zlink_config_result_t poller_error = ZLINK_CONFIG_INTERNAL_ERROR;
        memset (&event, 0, sizeof (event));
        const int count = zlink_poller_wait (poller, &event, 1, 100,
                                             &poller_error);
        CHECK (poller_error == ZLINK_CONFIG_OK);
        CHECK (count == 0 || count == 1);
        if (count == 1) {
            CHECK (event.socket == dealer);
            CHECK (event.user_data == &poller_context);
            CHECK ((event.events & ZLINK_POLLCOMPLETION)
                   == ZLINK_POLLCOMPLETION);
            writable_ready = 1;
        }
    }
    CHECK (writable_ready);

    zlink_completion_t writable;
    memset (&writable, 0, sizeof (writable));
    writable.struct_size = sizeof (writable);
    CHECK (zlink_completion_recv (dealer, &writable,
                                  ZLINK_RECV_FLAGS_DONTWAIT)
           == ZLINK_RECV_OK);
    CHECK (writable.kind == ZLINK_COMPLETION_WRITABLE);
    CHECK (writable.completion_id == wait_token);
    CHECK (writable.user_context == &wait_context);
    CHECK (writable.peer_rid.size == 0);
    CHECK (writable.send_result == ZLINK_SEND_ADMITTED);
    CHECK (writable.send_terminal_errno == 0);
    zlink_completion_close (&writable);

    int request_context = 83;
    zlink_msg_t retry;
    zlink_completion_id_t request_id = 0;
    CHECK (init_part (&retry, payload, payload_size) == 0);
    CHECK (zlink_request (dealer, NULL, &retry, 1,
                          ZLINK_SEND_FLAGS_DONTWAIT, 5000,
                          &request_context, &request_id)
           == ZLINK_SUBMIT_OK);
    CHECK (request_id != 0);
    CHECK (request_id != wait_token);
    CHECK (check_part_consumed (&retry) == 0);

    while (drained != accepted) {
        zlink_reply_token_t ignored_reply_token = 0;
        CHECK (receive_request (router, payload, payload_size, NULL,
                                &ignored_reply_token) == 0);
        ++drained;
    }

    zlink_routing_id_t source_rid;
    zlink_reply_token_t reply_token = 0;
    CHECK (receive_request (router, payload, payload_size, &source_rid,
                            &reply_token) == 0);
    zlink_msg_t reply;
    CHECK (init_part (&reply, payload, payload_size) == 0);
    CHECK (zlink_reply (router, &source_rid, reply_token, &reply, 1)
           == ZLINK_SUBMIT_OK);
    CHECK (check_part_consumed (&reply) == 0);

    zlink_poller_event_t event;
    zlink_config_result_t poller_error = ZLINK_CONFIG_INTERNAL_ERROR;
    memset (&event, 0, sizeof (event));
    CHECK (zlink_poller_wait (poller, &event, 1, 5000, &poller_error) == 1);
    CHECK (poller_error == ZLINK_CONFIG_OK);
    CHECK ((event.events & ZLINK_POLLCOMPLETION) == ZLINK_POLLCOMPLETION);

    zlink_completion_t completion;
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);
    CHECK (zlink_completion_recv (dealer, &completion,
                                  ZLINK_RECV_FLAGS_DONTWAIT)
           == ZLINK_RECV_OK);
    CHECK (completion.kind == ZLINK_COMPLETION_REQUEST);
    CHECK (completion.completion_id == request_id);
    CHECK (completion.user_context == &request_context);
    CHECK (completion.request_result == ZLINK_REQUEST_OK);
    CHECK (completion.reply_part_count == 1);
    CHECK (zlink_msg_size (&completion.reply_parts[0]) == payload_size);
    CHECK (memcmp (zlink_msg_data (&completion.reply_parts[0]), payload,
                   payload_size) == 0);
    zlink_completion_close (&completion);

    CHECK (zlink_poller_remove (poller, dealer) == ZLINK_CONFIG_OK);
    CHECK (zlink_poller_destroy (&poller) == ZLINK_CLOSE_OK);
    return 0;
}

/* Pull the queue to NO_DATA and require exactly one WRITABLE record. */
static int receive_single_writable (void *router, zlink_completion_t *record_out)
{
    int seen = 0;
    for (;;) {
        zlink_completion_t completion;
        memset (&completion, 0, sizeof (completion));
        completion.struct_size = sizeof (completion);
        errno = 0;
        const zlink_recv_result_t result =
          zlink_completion_recv (router, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_NO_DATA) {
            CHECK (errno == EAGAIN);
            zlink_completion_close (&completion);
            break;
        }
        CHECK (result == ZLINK_RECV_OK);
        CHECK (!seen);
        CHECK (completion.kind == ZLINK_COMPLETION_WRITABLE);
        *record_out = completion;
        seen = 1;
        zlink_completion_close (&completion);
    }
    CHECK (seen);
    return 0;
}

int main (void)
{
    static const char dealer_name[] = "c-dontwait-backpressure-peer";
    static const char endpoint[] = "inproc://c-dontwait-backpressure-contract";
    static const char prime_payload[] = "route-prime";
    unsigned char logical_payload[PAYLOAD_SIZE];
    memset (logical_payload, 'r', sizeof (logical_payload));
    memcpy (logical_payload, "c-dontwait-exact-retry", strlen ("c-dontwait-exact-retry"));

    void *ctx = zlink_ctx_new ();
    CHECK (ctx != NULL);
    void *router = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);
    void *dealer = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
    CHECK (router != NULL);
    CHECK (dealer != NULL);

    const int zero = 0;
    const int mandatory = 1;
    const int five_seconds = 5000;
    CHECK (zlink_set_option (router, ZLINK_OPT_LINGER, &zero, sizeof (zero)) == ZLINK_CONFIG_OK);
    CHECK (zlink_set_option (dealer, ZLINK_OPT_LINGER, &zero, sizeof (zero)) == ZLINK_CONFIG_OK);
    CHECK (zlink_set_option (dealer, ZLINK_OPT_SNDTIMEO, &five_seconds,
                             sizeof (five_seconds)) == ZLINK_CONFIG_OK);
    CHECK (zlink_set_router_option (router, ZLINK_ROUTER_OPT_MANDATORY, &mandatory,
                                    sizeof (mandatory)) == ZLINK_CONFIG_OK);
    CHECK (zlink_set_routing_id (dealer, dealer_name, strlen (dealer_name)) == ZLINK_CONFIG_OK);
    CHECK (configure_small_hwm (router) == 0);
    CHECK (configure_small_hwm (dealer) == 0);

    CHECK (zlink_bind (router, endpoint) == ZLINK_BIND_OK);
    CHECK (zlink_connect (dealer, endpoint) == ZLINK_CONNECT_OK);

    /* The bounded blocking prime synchronizes the connection and registers the
       DEALER routing id without a settle delay. */
    zlink_msg_t prime;
    zlink_completion_id_t prime_id = UINT64_MAX;
    CHECK (init_part (&prime, prime_payload, strlen (prime_payload)) == 0);
    CHECK (zlink_send (dealer, &prime, 1, ZLINK_SEND_FLAGS_NONE, NULL,
                       &prime_id) == ZLINK_SUBMIT_OK);
    CHECK (prime_id == 0);
    CHECK (check_part_consumed (&prime) == 0);

    CHECK (wait_socket (router, ZLINK_POLLIN) == 0);
    const zlink_routing_id_t *source_rid = NULL;
    zlink_reply_token_t reply_token = UINT64_MAX;
    zlink_msg_t received_prime;
    size_t prime_count = 0;
    CHECK (zlink_router_recv (router, &source_rid, &reply_token, &received_prime, 1,
                              &prime_count, ZLINK_RECV_FLAGS_DONTWAIT) == ZLINK_RECV_OK);
    CHECK (source_rid != NULL);
    CHECK (source_rid->size == strlen (dealer_name));
    CHECK (memcmp (source_rid->data, dealer_name, strlen (dealer_name)) == 0);
    CHECK (reply_token == 0);
    CHECK (prime_count == 1);
    zlink_multipart_close (&received_prime, prime_count);

    zlink_routing_id_t target;
    memset (&target, 0, sizeof (target));
    CHECK (strlen (dealer_name) <= sizeof (target.data));
    target.size = (uint8_t) strlen (dealer_name);
    memcpy (target.data, dealer_name, target.size);

    CHECK (test_request_wait_token_flow (dealer, router, logical_payload,
                                         sizeof (logical_payload)) == 0);

    int poller_context = 71;
    void *poller = zlink_poller_new ();
    CHECK (poller != NULL);
    const short retry_events = (short) (ZLINK_POLLOUT | ZLINK_POLLCOMPLETION);
    CHECK (zlink_poller_add (poller, router, &poller_context, retry_events) == ZLINK_CONFIG_OK);

    int operation_context = 72;
    size_t accepted = 0;
    zlink_completion_id_t wait_token = 0;
    CHECK (fill_until_backpressured (router, &target, logical_payload,
                                     sizeof (logical_payload), &operation_context, &accepted,
                                     &wait_token) == 0);
    CHECK (accepted != 0);
    CHECK (wait_token != 0);

    /* Neither admitted SENDs nor a newly issued wait token complete here. */
    CHECK (check_no_completion (router) == 0);
    zlink_poller_event_t event;
    zlink_config_result_t poller_error = ZLINK_CONFIG_INTERNAL_ERROR;
    memset (&event, 0, sizeof (event));
    CHECK (zlink_poller_wait (poller, &event, 1, 0, &poller_error) == 0);
    CHECK (poller_error == ZLINK_CONFIG_OK);

    size_t index;
    for (index = 0; index != accepted; ++index)
        CHECK (receive_part (dealer, logical_payload, sizeof (logical_payload)) == 0);

    /* Core retained no payload; restoring credit must not deliver the refused packet. */
    zlink_pollitem_t before_retry = {dealer, 0, ZLINK_POLLIN, 0};
    zlink_config_result_t before_retry_error = ZLINK_CONFIG_INTERNAL_ERROR;
    CHECK (zlink_poll (&before_retry, 1, 20, &before_retry_error) == 0);
    CHECK (before_retry_error == ZLINK_CONFIG_OK);
    CHECK (before_retry.revents == 0);

    memset (&event, 0, sizeof (event));
    poller_error = ZLINK_CONFIG_INTERNAL_ERROR;
    CHECK (zlink_poller_wait (poller, &event, 1, 5000, &poller_error) == 1);
    CHECK (poller_error == ZLINK_CONFIG_OK);
    CHECK (event.source_kind == ZLINK_POLLER_SOURCE_SOCKET);
    CHECK (event.socket == router);
    CHECK (event.user_data == &poller_context);
    CHECK ((event.events & retry_events) == retry_events);

    int matching_writable_seen = 0;
    for (;;) {
        zlink_completion_t completion;
        memset (&completion, 0, sizeof (completion));
        completion.struct_size = sizeof (completion);
        errno = 0;
        const zlink_recv_result_t result =
          zlink_completion_recv (router, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_NO_DATA) {
            CHECK (errno == EAGAIN);
            CHECK (zlink_errno () == EAGAIN);
            zlink_completion_close (&completion);
            break;
        }

        CHECK (result == ZLINK_RECV_OK);
        CHECK (!matching_writable_seen);
        CHECK (completion.kind == ZLINK_COMPLETION_WRITABLE);
        CHECK (completion.completion_id == wait_token);
        CHECK (completion.user_context == &operation_context);
        CHECK (completion.peer_rid.size == target.size);
        CHECK (memcmp (completion.peer_rid.data, target.data, target.size) == 0);
        CHECK (completion.send_result == ZLINK_SEND_ADMITTED);
        CHECK (completion.send_terminal_errno == 0);
        matching_writable_seen = 1;
        zlink_completion_close (&completion);
    }
    CHECK (matching_writable_seen);

    /* Core retained only the wait token and context. Recreate the same packet
       and make one fresh DONTWAIT admission attempt. */
    zlink_msg_t retry;
    zlink_completion_id_t retry_id = UINT64_MAX;
    CHECK (init_part (&retry, logical_payload, sizeof (logical_payload)) == 0);
    CHECK (zlink_send_rid (router, &target, &retry, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                           NULL, &retry_id) == ZLINK_SUBMIT_OK);
    CHECK (retry_id == 0);
    CHECK (check_part_consumed (&retry) == 0);
    CHECK (receive_part (dealer, logical_payload, sizeof (logical_payload)) == 0);

    CHECK (check_no_completion (router) == 0);
    zlink_pollitem_t no_duplicate = {dealer, 0, ZLINK_POLLIN, 0};
    zlink_config_result_t no_duplicate_error = ZLINK_CONFIG_INTERNAL_ERROR;
    CHECK (zlink_poll (&no_duplicate, 1, 20, &no_duplicate_error) == 0);
    CHECK (no_duplicate_error == ZLINK_CONFIG_OK);
    CHECK (no_duplicate.revents == 0);

    /* A call that passes completion_id_out and no context receives its own
       nonzero token, and that token produces one WRITABLE (NULL context, same
       RID). Calls that pass neither handle register no token at all; see the
       Core anonymous DONTWAIT contract test. */
    size_t accepted_without_context = 0;
    zlink_completion_id_t no_context_token = 0;
    CHECK (fill_until_backpressured (router, &target, logical_payload,
                                     sizeof (logical_payload), NULL,
                                     &accepted_without_context,
                                     &no_context_token) == 0);
    CHECK (accepted_without_context != 0);
    CHECK (no_context_token != 0);
    CHECK (check_no_completion (router) == 0);
    for (index = 0; index != accepted_without_context; ++index)
        CHECK (receive_part (dealer, logical_payload, sizeof (logical_payload)) == 0);
    memset (&event, 0, sizeof (event));
    poller_error = ZLINK_CONFIG_INTERNAL_ERROR;
    CHECK (zlink_poller_wait (poller, &event, 1, 5000, &poller_error) == 1);
    CHECK (poller_error == ZLINK_CONFIG_OK);
    CHECK ((event.events & ZLINK_POLLCOMPLETION) == ZLINK_POLLCOMPLETION);
    zlink_completion_t no_context_writable;
    memset (&no_context_writable, 0, sizeof (no_context_writable));
    CHECK (receive_single_writable (router, &no_context_writable) == 0);
    CHECK (no_context_writable.completion_id == no_context_token);
    CHECK (no_context_writable.completion_id != wait_token);
    CHECK (no_context_writable.user_context == NULL);
    CHECK (no_context_writable.peer_rid.size == target.size);
    CHECK (memcmp (no_context_writable.peer_rid.data, target.data, target.size) == 0);
    CHECK (no_context_writable.send_result == ZLINK_SEND_ADMITTED);
    CHECK (no_context_writable.send_terminal_errno == 0);
    CHECK (check_no_completion (router) == 0);

    /* Explicit target removal retires a live token as TERMINAL/ENOENT with the
       same token, context and RID; a waiter must observe it as a failure
       instead of waiting for credit that can no longer arrive. */
    size_t accepted_before_removal = 0;
    zlink_completion_id_t removal_token = 0;
    CHECK (fill_until_backpressured (router, &target, logical_payload,
                                     sizeof (logical_payload), &operation_context,
                                     &accepted_before_removal, &removal_token) == 0);
    CHECK (removal_token != 0);
    CHECK (removal_token != wait_token);
    CHECK (check_no_completion (router) == 0);
    zlink_socket_monitor_open_options_t monitor_options;
    memset (&monitor_options, 0, sizeof (monitor_options));
    monitor_options.events = ZLINK_SOCKET_MONITOR_EVENT_DISCONNECTED;
    void *monitor = zlink_socket_monitor_open (router, &monitor_options);
    CHECK (monitor != NULL);
    zlink_connect_result_t disconnect_result = zlink_disconnect_rid (router, &target);
    CHECK (disconnect_result == ZLINK_CONNECT_OK);
    memset (&event, 0, sizeof (event));
    poller_error = ZLINK_CONFIG_INTERNAL_ERROR;
    CHECK (zlink_poller_wait (poller, &event, 1, 5000, &poller_error) == 1);
    CHECK (poller_error == ZLINK_CONFIG_OK);
    CHECK ((event.events & ZLINK_POLLCOMPLETION) == ZLINK_POLLCOMPLETION);
    zlink_completion_t terminal_writable;
    memset (&terminal_writable, 0, sizeof (terminal_writable));
    CHECK (receive_single_writable (router, &terminal_writable) == 0);
    CHECK (terminal_writable.completion_id == removal_token);
    CHECK (terminal_writable.user_context == &operation_context);
    CHECK (terminal_writable.peer_rid.size == target.size);
    CHECK (memcmp (terminal_writable.peer_rid.data, target.data, target.size) == 0);
    CHECK (terminal_writable.send_result == ZLINK_SEND_NOT_FOUND);
    CHECK (terminal_writable.send_terminal_errno == ENOENT);
    CHECK (wait_socket (monitor, ZLINK_POLLIN) == 0);
    zlink_socket_monitor_event_t disconnected;
    memset (&disconnected, 0, sizeof (disconnected));
    CHECK (zlink_socket_monitor_recv (monitor, &disconnected, ZLINK_RECV_FLAGS_DONTWAIT)
           == ZLINK_RECV_OK);
    CHECK (disconnected.event == ZLINK_EVENT_DISCONNECTED);
    disconnect_result = zlink_disconnect_rid (router, &target);
    CHECK (disconnect_result == ZLINK_CONNECT_NOT_FOUND);
    CHECK (check_no_completion (router) == 0);

    CHECK (zlink_monitor_close (&monitor) == ZLINK_CLOSE_OK);
    CHECK (monitor == NULL);
    CHECK (zlink_poller_remove (poller, router) == ZLINK_CONFIG_OK);
    CHECK (zlink_poller_destroy (&poller) == ZLINK_CLOSE_OK);
    CHECK (poller == NULL);
    CHECK (zlink_close (dealer) == ZLINK_CLOSE_OK);
    CHECK (zlink_close (router) == ZLINK_CLOSE_OK);
    CHECK (zlink_ctx_term (ctx) == ZLINK_CLOSE_OK);
    return 0;
}
