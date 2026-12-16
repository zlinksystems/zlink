/* SPDX-License-Identifier: MPL-2.0 */
#include <zlink.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum
{
    request_timeout_ms = 2000,
    completion_timeout_ms = 3000
};

static void require (int condition, const char *message)
{
    if (!condition) {
        fprintf (stderr, "%s\n", message);
        exit (1);
    }
}

static void submit (void *socket, const char *body, int request)
{
    zlink_msg_t part;
    zlink_completion_id_t id = 0;
    size_t size = strlen (body);
    require (zlink_msg_init_size (&part, size) == 0, "initialize part");
    memcpy (zlink_msg_data (&part), body, size);
    int result = request ? zlink_request (socket, NULL, &part, 1, ZLINK_SEND_FLAGS_NONE,
                                          request_timeout_ms, NULL, &id)
                         : zlink_send (socket, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, &id);
    if (result != 0) {
        fprintf (stderr, "submit %s failed: result=%d, errno=%d\n",
                 body[0] == '!' ? body : "workload", result, zlink_errno ());
        exit (1);
    }
}

static void barrier (void *socket, void *poller, const char *body)
{
    submit (socket, body, 1);
    zlink_poller_event_t event;
    zlink_config_result_t error;
    require (zlink_poller_wait (poller, &event, 1, completion_timeout_ms, &error) == 1,
             "target barrier completion missing");
    zlink_completion_t completion = {0};
    completion.struct_size = sizeof completion;
    require (zlink_completion_recv (socket, &completion, ZLINK_RECV_FLAGS_DONTWAIT) == 0,
             "read barrier completion");
    int acknowledged = completion.kind == ZLINK_COMPLETION_REQUEST && completion.request_result == 0
                       && completion.reply_part_count == 1
                       && zlink_msg_size (completion.reply_parts) == 2
                       && memcmp (zlink_msg_data (completion.reply_parts), "OK", 2) == 0;
    zlink_completion_close (&completion);
    require (acknowledged, "target barrier rejected");
}

int main (int argc, char **argv)
{
    require (argc == 3, "expected endpoint and case");
    const char *test = argv[2];
    char body[4096];
    require (fgets (body, sizeof body, stdin) != NULL, "expected JSON body on stdin");
    void *context = zlink_ctx_new ();
    require (context != NULL, "create test context");
    void *socket = zlink_socket (context, ZLINK_SOCKET_DEALER);
    require (socket != NULL, "create test DEALER");
    void *poller = zlink_poller_new ();
    require (poller != NULL, "create test poller");
    require (zlink_poller_add (poller, socket, NULL, ZLINK_POLLCOMPLETION) == 0,
             "register socket completions");
    zlink_socket_monitor_open_options_t options = {0};
    options.events = ZLINK_EVENT_CONNECTION_READY;
    void *monitor = zlink_socket_monitor_open (socket, &options);
    require (monitor != NULL, "open test connection monitor");
    require (zlink_connect (socket, argv[1]) == 0, "connect test DEALER");
    zlink_socket_monitor_event_t event;
    require (zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_NONE) == 0
               && event.event == ZLINK_EVENT_CONNECTION_READY,
             "connect test route");
    require (zlink_monitor_close (&monitor) == 0, "close test connection monitor");

    barrier (socket, poller, "!start test 1");
    submit (socket, body, strcmp (test, "token") == 0);

    if (strcmp (test, "valid") == 0 || strcmp (test, "count") == 0) {
        barrier (socket, poller, "!reset 1");
        if (strcmp (test, "valid") == 0)
            barrier (socket, poller, "!stop 1");
        else
            submit (socket, "!stop 0", 1);
    }

    require (zlink_poller_destroy (&poller) == 0, "close test poller");
    require (zlink_close (socket) == 0, "close test DEALER");
    require (zlink_ctx_term (context) == 0, "close test context");
    return 0;
}
