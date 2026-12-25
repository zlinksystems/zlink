/* SPDX-License-Identifier: MPL-2.0 */

#include "sockets/common/routed_submit_target.hpp"
#include "../testutil_unity.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/mailbox.hpp"
#include "core/ctx.hpp"
#include "core/io_thread.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/common/socket_runtime.hpp"
#include "utils/config.hpp"

#include <atomic>
#include <chrono>
#include <thread>

class worker_access_t : public zlink::worker_poller_base_t
{
  public:
    static void join (zlink::worker_poller_base_t *worker_)
    {
        const auto stop = &worker_access_t::stop_worker;
        (worker_->*stop) ();
    }
};

namespace zlink
{
class session_termination_test_access_t
{
  public:
    static std::shared_ptr<connection_attempt_result_t> attempt_for (socket_base_t *socket_)
    {
        return socket_->endpoint_runtime ().endpoints.begin ()->second.connection_attempt;
    }

    static bool has_child (socket_base_t *socket_, uint64_t intent_id_)
    {
        for (const auto &entry : socket_->endpoint_runtime ().endpoints)
            if (entry.second.connection_attempt
                && entry.second.connection_attempt->row.intent_id == intent_id_)
                return entry.second.endpoint != NULL;
        return false;
    }

    static std::recursive_mutex &attempts_sync_for (socket_base_t *socket_)
    {
        return socket_->endpoint_runtime ().attempts_sync;
    }

    static pipe_t *first_pipe (socket_base_t *socket_)
    {
        return socket_->endpoint_runtime ().attached_pipe (0);
    }

    static socket_monitor_runtime_t &monitor_for (socket_base_t *socket_)
    {
        return socket_->monitor_runtime ();
    }

    static socket_lifecycle_coordinator_t &lifecycle_for (socket_base_t *socket_)
    {
        return socket_->lifecycle_coordinator ();
    }
};
}

void setUp ()
{
}

namespace
{
struct completion_pull_test_state_t
{
    void *context;
    void *router;
    zlink::socket_base_t *core;
    zlink::io_thread_t *io;
    bool owner_progress_acquired;
    bool hook_installed;
};

completion_pull_test_state_t g_completion_pull_test = {};

void cleanup_completion_pull_test (bool assert_close_)
{
    if (g_completion_pull_test.hook_installed) {
        zlink::test_set_completion_pull_before_wait_hook (NULL, NULL);
        g_completion_pull_test.hook_installed = false;
    }
    if (g_completion_pull_test.owner_progress_acquired) {
        g_completion_pull_test.core->release_transport_pair_owner_progress ();
        g_completion_pull_test.owner_progress_acquired = false;
        while (zlink::session_termination_test_access_t::lifecycle_for (
                 g_completion_pull_test.core)
                 .is_async_mailbox_active ()) {
            g_completion_pull_test.io->get_io_context ().restart ();
            if (g_completion_pull_test.io->get_io_context ().poll () == 0)
                break;
        }
    }
    void *const router = g_completion_pull_test.router;
    g_completion_pull_test.router = NULL;
    g_completion_pull_test.core = NULL;
    g_completion_pull_test.io = NULL;
    if (router) {
        const int close_rc = zlink_close (router);
        if (assert_close_)
            TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_rc);
    }
    void *const context = g_completion_pull_test.context;
    g_completion_pull_test.context = NULL;
    if (context) {
        const int term_rc = zlink_ctx_term (context);
        if (assert_close_)
            TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, term_rc);
    }
}
}

void tearDown ()
{
    cleanup_completion_pull_test (false);
}

namespace
{
void queue_term_endpoint (zlink::socket_base_t *socket_, const char *endpoint_, uint64_t intent_id_)
{
    zlink::command_t command = {};
    command.destination = socket_;
    command.type = zlink::command_t::term_endpoint;
    command.args.term_endpoint.endpoint = new std::string (endpoint_);
    command.args.term_endpoint.intent_id = intent_id_;
    static_cast<zlink::mailbox_t *> (socket_->get_mailbox ())->send (command);
}

zlink_connection_attempt_t only_attempt (zlink::socket_base_t *socket_)
{
    zlink_connection_attempt_t row = {};
    char bytes[256];
    size_t count = 0, required = 0;
    TEST_ASSERT_EQUAL_INT (
      0, socket_->connection_attempts_snapshot (&row, 1, &count, bytes, sizeof bytes, &required));
    TEST_ASSERT_EQUAL_UINT64 (1, count);
    return row;
}

void test_queued_term_endpoint_does_not_retire_new_connect_intent ()
{
    zlink::ctx_t *ctx = new zlink::ctx_t;
    zlink::socket_base_t *server = ctx->create_socket (ZLINK_CORE_SOCKET_ROUTER);
    zlink::socket_base_t *client = ctx->create_socket (ZLINK_CORE_SOCKET_DEALER);
    TEST_ASSERT_EQUAL_INT (0, server->bind ("tcp://127.0.0.1:*"));
    char endpoint[256];
    size_t size = sizeof endpoint;
    TEST_ASSERT_EQUAL_INT (0,
                           server->getsockopt (ZLINK_INTERNAL_OPT_LAST_ENDPOINT, endpoint, &size));
    TEST_ASSERT_EQUAL_INT (0, client->connect (endpoint));
    const auto old = zlink::session_termination_test_access_t::attempt_for (client);
    const uint64_t old_id = old->row.intent_id;

    // Queue the old physical failure before admitting another intent for the same URI.
    queue_term_endpoint (client, endpoint, old_id);
    TEST_ASSERT_TRUE (
      static_cast<zlink::mailbox_t *> (client->get_mailbox ())->has_command_pending_hint ());
    TEST_ASSERT_EQUAL_INT (0, client->connect (endpoint));
    TEST_ASSERT_EQUAL_INT (0, client->test_process_commands_only ());
    zlink_connection_attempt_t rows[2] = {};
    char bytes[512];
    size_t count = 0, required = 0;
    TEST_ASSERT_EQUAL_INT (
      0, client->connection_attempts_snapshot (rows, 2, &count, bytes, sizeof bytes, &required));
    TEST_ASSERT_EQUAL_UINT64 (2, count);
    TEST_ASSERT_FALSE (zlink::session_termination_test_access_t::has_child (client, old_id));
    for (const auto &row : rows)
        if (row.intent_id != old_id)
            TEST_ASSERT_TRUE (
              zlink::session_termination_test_access_t::has_child (client, row.intent_id));

    TEST_ASSERT_EQUAL_INT (0, client->term_endpoint (endpoint, zlink::endpoint_type_connect));
    TEST_ASSERT_EQUAL_INT (zlink::connection_attempt_result_t::removed, old->registration);
    queue_term_endpoint (client, endpoint, old_id);
    TEST_ASSERT_EQUAL_INT (0, client->connect (endpoint));
    TEST_ASSERT_EQUAL_INT (0, client->test_process_commands_only ());
    {
        std::lock_guard<std::recursive_mutex> lock (
          zlink::session_termination_test_access_t::attempts_sync_for (client));
        const auto current = only_attempt (client);
        TEST_ASSERT_NOT_EQUAL (old_id, current.intent_id);
        TEST_ASSERT_TRUE (
          zlink::session_termination_test_access_t::has_child (client, current.intent_id));

        // A late result retains the removed attempt, so it cannot modify the replacement row.
        client->report_connection_attempt ({old, {}, 0, 0, zlink::transport_lane_application},
                                           false, ECONNREFUSED, ZLINK_CONNECTION_STAGE_TRANSPORT);
        const auto after_late_failure = only_attempt (client);
        TEST_ASSERT_EQUAL_UINT64 (current.intent_id, after_late_failure.intent_id);
        TEST_ASSERT_EQUAL_UINT64 (current.revision, after_late_failure.revision);
        TEST_ASSERT_EQUAL_INT (current.state, after_late_failure.state);
    }
    TEST_ASSERT_EQUAL_INT (0, ctx->close_socket_and_wait (client, 1000));
    TEST_ASSERT_EQUAL_INT (0, ctx->close_socket_and_wait (server, 1000));
    ctx->terminate ();
}

void test_queued_inproc_pipe_term_does_not_overwrite_new_connect_intent ()
{
    zlink::ctx_t *ctx = new zlink::ctx_t;
    zlink::socket_base_t *server = ctx->create_socket (ZLINK_CORE_SOCKET_PUB);
    zlink::socket_base_t *client = ctx->create_socket (ZLINK_CORE_SOCKET_SUB);
    const int no_reconnect = 0;
    TEST_ASSERT_EQUAL_INT (
      0, client->setsockopt (ZLINK_INTERNAL_OPT_RECONNECT_IVL, &no_reconnect, sizeof no_reconnect));
    const char *endpoint = "inproc://queued-pipe-term-new-intent";
    TEST_ASSERT_EQUAL_INT (0, server->bind (endpoint));
    TEST_ASSERT_EQUAL_INT (0, client->connect (endpoint));
    TEST_ASSERT_EQUAL_INT (0, server->test_process_commands_only ());
    TEST_ASSERT_EQUAL_INT (0, client->test_process_commands_only ());
    const auto old = only_attempt (client);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECTION_CONNECTED, old.state);

    // Terminate the peer pipe without applying its queued command on the connecting socket.
    zlink::session_termination_test_access_t::first_pipe (server)->terminate (false);
    TEST_ASSERT_TRUE (
      static_cast<zlink::mailbox_t *> (client->get_mailbox ())->has_command_pending_hint ());
    TEST_ASSERT_EQUAL_INT (0, client->connect (endpoint));
    TEST_ASSERT_EQUAL_INT (0, client->test_process_commands_only ());
    TEST_ASSERT_EQUAL_INT (0, server->test_process_commands_only ());
    TEST_ASSERT_EQUAL_INT (0, client->test_process_commands_only ());
    zlink_connection_attempt_t rows[2] = {};
    char bytes[256];
    size_t count = 0, required = 0;
    TEST_ASSERT_EQUAL_INT (
      0, client->connection_attempts_snapshot (rows, 2, &count, bytes, sizeof bytes, &required));
    TEST_ASSERT_EQUAL_UINT64 (2, count);
    TEST_ASSERT_NOT_EQUAL (rows[0].intent_id, rows[1].intent_id);
    bool found_old = false;
    for (const auto &row : rows) {
        if (row.intent_id == old.intent_id) {
            found_old = true;
            TEST_ASSERT_EQUAL_INT (ZLINK_CONNECTION_ATTEMPT_FAILED, row.state);
            TEST_ASSERT_EQUAL_INT (ZLINK_CONNECTION_FAILURE_CONNECTION_LOST, row.last_failure.kind);
        } else
            TEST_ASSERT_EQUAL_INT (ZLINK_CONNECTION_CONNECTED, row.state);
    }
    TEST_ASSERT_TRUE (found_old);
    const int zero = 0;
    TEST_ASSERT_EQUAL_INT (0, client->setsockopt (ZLINK_INTERNAL_OPT_LINGER, &zero, sizeof zero));
    TEST_ASSERT_EQUAL_INT (0, server->setsockopt (ZLINK_INTERNAL_OPT_LINGER, &zero, sizeof zero));
    TEST_ASSERT_EQUAL_INT (0, client->close ());
    TEST_ASSERT_EQUAL_INT (0, server->close ());
    ctx->terminate ();
}

void test_transport_pair_expected_lane_masks ()
{
    zlink::transport_pair_pipes_t pair;
    TEST_ASSERT_EQUAL_UINT32 (0u, pair.expected_lane_mask ());
    TEST_ASSERT_FALSE (pair.accepts_lane_count (
      0u, zlink::transport_lane_application));
    TEST_ASSERT_TRUE (pair.accepts_lane_count (
      1u, zlink::transport_lane_application));
    TEST_ASSERT_FALSE (pair.accepts_lane_count (
      1u, zlink::transport_lane_completion));
    TEST_ASSERT_TRUE (pair.accepts_lane_count (
      2u, zlink::transport_lane_application));
    TEST_ASSERT_TRUE (pair.accepts_lane_count (
      2u, zlink::transport_lane_completion));

    pair.expected_lane_count = 1u;
    TEST_ASSERT_EQUAL_UINT32 (1u, pair.expected_lane_mask ());
    TEST_ASSERT_FALSE (pair.accepts_lane_count (
      2u, zlink::transport_lane_application));

    pair.expected_lane_count = 2u;
    TEST_ASSERT_EQUAL_UINT32 (3u, pair.expected_lane_mask ());
    TEST_ASSERT_FALSE (pair.accepts_lane_count (
      1u, zlink::transport_lane_application));
}

zlink::endpoint_uri_pair_t make_bind_endpoint (const char *local_, const char *remote_)
{
    return zlink::endpoint_uri_pair_t (local_, remote_, zlink::endpoint_type_bind);
}

void test_socket_monitor_runtime_tracks_ready_connections_once ()
{
    zlink::socket_monitor_runtime_t runtime;
    const zlink::endpoint_uri_pair_t endpoint =
      make_bind_endpoint ("inproc://ready-a", "tcp://peer-a");
    const unsigned char routing_id[] = {'r', 'i', 'd', '1'};

    uint32_t ready_count = 0;
    TEST_ASSERT_TRUE (
      runtime.mark_ready_connection (endpoint, routing_id, sizeof (routing_id), &ready_count));
    TEST_ASSERT_EQUAL_UINT32 (1u, ready_count);
    TEST_ASSERT_EQUAL_UINT32 (1u, runtime.ready_count ());

    ready_count = 99;
    TEST_ASSERT_FALSE (
      runtime.mark_ready_connection (endpoint, routing_id, sizeof (routing_id), &ready_count));
    TEST_ASSERT_EQUAL_UINT32 (99u, ready_count);
    TEST_ASSERT_EQUAL_UINT32 (1u, runtime.ready_count ());
}

void test_socket_monitor_runtime_erases_only_matching_ready_connection ()
{
    zlink::socket_monitor_runtime_t runtime;
    const zlink::endpoint_uri_pair_t endpoint_a =
      make_bind_endpoint ("inproc://ready-a", "tcp://peer-a");
    const zlink::endpoint_uri_pair_t endpoint_b =
      make_bind_endpoint ("inproc://ready-b", "tcp://peer-b");
    const unsigned char routing_id_a[] = {'r', 'i', 'd', 'a'};
    const unsigned char routing_id_b[] = {'r', 'i', 'd', 'b'};

    uint32_t ready_count = 0;
    TEST_ASSERT_TRUE (runtime.mark_ready_connection (endpoint_a, routing_id_a,
                                                     sizeof (routing_id_a), &ready_count));
    TEST_ASSERT_TRUE (runtime.mark_ready_connection (endpoint_b, routing_id_b,
                                                     sizeof (routing_id_b), &ready_count));
    TEST_ASSERT_EQUAL_UINT32 (2u, runtime.ready_count ());

    ready_count = 0;
    TEST_ASSERT_TRUE (runtime.erase_ready_connection (endpoint_a, routing_id_a,
                                                      sizeof (routing_id_a), &ready_count));
    TEST_ASSERT_EQUAL_UINT32 (1u, ready_count);
    TEST_ASSERT_EQUAL_UINT32 (1u, runtime.ready_count ());

    ready_count = 77;
    TEST_ASSERT_FALSE (runtime.erase_ready_connection (endpoint_a, routing_id_a,
                                                       sizeof (routing_id_a), &ready_count));
    TEST_ASSERT_EQUAL_UINT32 (77u, ready_count);
    TEST_ASSERT_EQUAL_UINT32 (1u, runtime.ready_count ());

    TEST_ASSERT_TRUE (runtime.erase_ready_connection (endpoint_b, routing_id_b,
                                                      sizeof (routing_id_b), &ready_count));
    TEST_ASSERT_EQUAL_UINT32 (0u, ready_count);
    TEST_ASSERT_EQUAL_UINT32 (0u, runtime.ready_count ());
}

void test_socket_monitor_runtime_erases_transport_pair_by_endpoint_when_rid_differs ()
{
    zlink::socket_monitor_runtime_t runtime;
    const zlink::endpoint_uri_pair_t endpoint =
      make_bind_endpoint ("inproc://ready-pair", "tcp://peer-pair");
    const unsigned char routing_id_a[] = {'r', 'i', 'd', 'a'};
    const unsigned char routing_id_b[] = {'r', 'i', 'd', 'b'};
    const unsigned char stale_routing_id[] = {'s', 't', 'a', 'l', 'e'};

    uint32_t ready_count = 0;
    TEST_ASSERT_TRUE (runtime.mark_ready_connection (
      endpoint, routing_id_a, sizeof (routing_id_a), &ready_count, 11, 1));
    TEST_ASSERT_TRUE (runtime.mark_ready_connection (
      endpoint, routing_id_b, sizeof (routing_id_b), &ready_count, 12, 1));
    TEST_ASSERT_EQUAL_UINT32 (2u, runtime.ready_count ());

    TEST_ASSERT_TRUE (runtime.erase_ready_connection (
      endpoint, stale_routing_id, sizeof (stale_routing_id), &ready_count, 11, 1));
    TEST_ASSERT_FALSE (runtime.erase_ready_connection (
      endpoint, stale_routing_id, sizeof (stale_routing_id), &ready_count, 11, 1));
    TEST_ASSERT_EQUAL_UINT32 (1u, ready_count);
    TEST_ASSERT_EQUAL_UINT32 (1u, runtime.ready_count ());

    TEST_ASSERT_TRUE (runtime.erase_ready_connection (
      endpoint, routing_id_b, sizeof (routing_id_b), &ready_count, 12, 1));
    TEST_ASSERT_EQUAL_UINT32 (0u, runtime.ready_count ());
}

void test_socket_monitor_runtime_unknown_connection_keeps_ready_peers ()
{
    zlink::ctx_t *ctx = new zlink::ctx_t;
    zlink::socket_base_t *socket = ctx->create_socket (ZLINK_CORE_SOCKET_PAIR);
    zlink::socket_monitor_runtime_t &runtime =
      zlink::session_termination_test_access_t::monitor_for (socket);
    const zlink::endpoint_uri_pair_t endpoint =
      make_bind_endpoint ("tcp://127.0.0.1:5555", "tcp://peer");
    const unsigned char ready_id[] = {'r'};
    const unsigned char rejected_id[] = {'x'};
    uint32_t count = 0;
    TEST_ASSERT_TRUE (runtime.mark_ready_connection (
      endpoint, ready_id, sizeof (ready_id), &count));
    socket->event_disconnected (endpoint, 0, rejected_id, sizeof (rejected_id));
    const uint32_t after_unknown = runtime.ready_count ();
    socket->event_disconnected (endpoint, 0, ready_id, sizeof (ready_id));
    const uint32_t after_ready = runtime.ready_count ();
    const int zero = 0;
    socket->setsockopt (ZLINK_INTERNAL_OPT_LINGER, &zero, sizeof (zero));
    ctx->close_socket_and_wait (socket, 1000);
    ctx->terminate ();
    TEST_ASSERT_EQUAL_UINT32 (1, after_unknown);
    TEST_ASSERT_EQUAL_UINT32 (0, after_ready);
}

void test_socket_monitor_runtime_pair_readiness_cleanup_is_generation_scoped ()
{
    zlink::socket_monitor_runtime_t runtime;
    const zlink::endpoint_uri_pair_t old_peer =
      make_bind_endpoint ("tcp://127.0.0.1:5555", "tcp://peer-old");
    const zlink::endpoint_uri_pair_t other_peer =
      make_bind_endpoint ("tcp://127.0.0.1:5555", "tcp://peer-other");
    const zlink::endpoint_uri_pair_t replacement =
      make_bind_endpoint ("tcp://127.0.0.1:5555", "tcp://peer-replacement");

    TEST_ASSERT_FALSE (runtime.mark_transport_pair_lane_ready (
      old_peer, zlink::transport_lane_application, 11, 1));
    TEST_ASSERT_FALSE (runtime.mark_transport_pair_lane_ready (
      other_peer, zlink::transport_lane_application, 12, 1));
    TEST_ASSERT_FALSE (runtime.mark_transport_pair_lane_ready (
      replacement, zlink::transport_lane_application, 11, 2));

    TEST_ASSERT_TRUE (
      runtime.erase_transport_pair_readiness (old_peer, 11, 1));
    TEST_ASSERT_FALSE (
      runtime.erase_transport_pair_readiness (old_peer, 11, 1));

    // A stale generation on one bound listener must not erase either another
    // peer or the replacement generation waiting for its Completion lane.
    TEST_ASSERT_TRUE (runtime.mark_transport_pair_lane_ready (
      other_peer, zlink::transport_lane_completion, 12, 1));
    TEST_ASSERT_TRUE (runtime.mark_transport_pair_lane_ready (
      replacement, zlink::transport_lane_completion, 11, 2));
    TEST_ASSERT_FALSE (runtime.mark_transport_pair_lane_ready (
      old_peer, zlink::transport_lane_completion, 11, 1));
}

void test_socket_monitor_runtime_preserves_front_until_completion ()
{
    zlink::socket_monitor_runtime_t runtime;
    zlink::socket_monitor_event_record_t record;
    record.event = 41;
    runtime.reset_worker_state (1, 1);
    runtime.enqueue_worker_event (record, NULL);

    zlink::socket_monitor_event_record_t dequeued;
    TEST_ASSERT_TRUE (runtime.copy_worker_event (&dequeued));
    TEST_ASSERT_EQUAL_UINT64 (41u, dequeued.event);
    TEST_ASSERT_TRUE (runtime.copy_worker_event (&dequeued));
    TEST_ASSERT_EQUAL_UINT64 (41u, dequeued.event);
    runtime.complete_worker_event ();
    TEST_ASSERT_FALSE (runtime.copy_worker_event (&dequeued));
}

void test_socket_monitor_runtime_hwm_drops_lossy_events ()
{
    zlink::socket_monitor_runtime_t runtime;
    zlink::socket_monitor_event_record_t first;
    zlink::socket_monitor_event_record_t second;
    zlink::socket_monitor_event_record_t dequeued;
    first.event = 57;
    second.event = 58;

    runtime.reset_worker_state (1, 1);
    runtime.enqueue_worker_event (first, NULL);
    runtime.enqueue_worker_event (second, NULL);
    TEST_ASSERT_TRUE (runtime.copy_worker_event (&dequeued));
    TEST_ASSERT_EQUAL_UINT64 (57u, dequeued.event);
    runtime.complete_worker_event ();
    TEST_ASSERT_FALSE (runtime.copy_worker_event (&dequeued));
}

void test_socket_monitor_runtime_hwm_backpressures_reliable_events ()
{
    zlink::socket_monitor_runtime_t runtime;
    runtime.lossy = false;
    zlink::socket_monitor_event_record_t first;
    zlink::socket_monitor_event_record_t second;
    zlink::socket_monitor_event_record_t dequeued;
    first.event = 61;
    second.event = 62;
    runtime.reset_worker_state (1, 1);
    runtime.enqueue_worker_event (first, NULL);

    std::atomic<bool> producer_started (false);
    std::atomic<bool> producer_completed (false);
    std::thread producer ([&] {
        producer_started.store (true, std::memory_order_release);
        runtime.enqueue_worker_event (second, NULL);
        producer_completed.store (true, std::memory_order_release);
    });
    while (!producer_started.load (std::memory_order_acquire))
        std::this_thread::yield ();
    msleep (20);
    const bool producer_was_blocked =
      !producer_completed.load (std::memory_order_acquire);

    const bool dequeued_first = runtime.copy_worker_event (&dequeued);
    const uint64_t first_event = dequeued.event;
    runtime.complete_worker_event ();
    producer.join ();
    TEST_ASSERT_TRUE (producer_was_blocked);
    TEST_ASSERT_TRUE (dequeued_first);
    TEST_ASSERT_EQUAL_UINT64 (61u, first_event);
    TEST_ASSERT_TRUE (producer_completed.load (std::memory_order_acquire));
    TEST_ASSERT_TRUE (runtime.copy_worker_event (&dequeued));
    TEST_ASSERT_EQUAL_UINT64 (62u, dequeued.event);
    runtime.complete_worker_event ();
}

void test_socket_monitor_runtime_reset_clears_stop_state ()
{
    zlink::socket_monitor_runtime_t runtime;
    zlink::socket_monitor_event_record_t record;
    zlink::socket_monitor_event_record_t dequeued;
    record.event = 73;

    runtime.reset_worker_state (1, 1);
    runtime.start_task (11);
    TEST_ASSERT_EQUAL_UINT64 (11u, runtime.retire_task ());
    runtime.enqueue_worker_event (record, NULL);
    runtime.stop_task ();
    TEST_ASSERT_FALSE (runtime.copy_worker_event (&dequeued));
    TEST_ASSERT_EQUAL_UINT64 (0u, runtime.task_id);

    runtime.reset_worker_state (1, 1);
    TEST_ASSERT_FALSE (runtime.queue_stop);
    runtime.enqueue_worker_event (record, NULL);
    TEST_ASSERT_TRUE (runtime.copy_worker_event (&dequeued));
    TEST_ASSERT_EQUAL_UINT64 (73u, dequeued.event);
    runtime.complete_worker_event ();
}

void test_socket_endpoint_runtime_tracks_last_recv_source_rid ()
{
    zlink::socket_endpoint_runtime_t runtime;
    zlink_routing_id_t source_rid;
    memset (&source_rid, 0, sizeof (source_rid));
    source_rid.size = 3;
    source_rid.data[0] = 'a';
    source_rid.data[1] = 'b';
    source_rid.data[2] = 'c';

    zlink_routing_id_t copied;
    memset (&copied, 0xAB, sizeof (copied));
    TEST_ASSERT_FALSE (runtime.copy_last_recv_source_rid (&copied));
    TEST_ASSERT_EQUAL_UINT8 (0u, copied.size);

    runtime.store_last_recv_source_rid (&source_rid);
    TEST_ASSERT_TRUE (runtime.copy_last_recv_source_rid (&copied));
    TEST_ASSERT_EQUAL_UINT8 (source_rid.size, copied.size);
    TEST_ASSERT_EQUAL_UINT8 ('a', copied.data[0]);
    TEST_ASSERT_EQUAL_UINT8 ('b', copied.data[1]);
    TEST_ASSERT_EQUAL_UINT8 ('c', copied.data[2]);

    runtime.clear_last_recv_source_rid ();
    TEST_ASSERT_FALSE (runtime.copy_last_recv_source_rid (&copied));
    TEST_ASSERT_EQUAL_UINT8 (0u, copied.size);
}

void test_socket_endpoint_runtime_tracks_last_endpoint ()
{
    zlink::socket_endpoint_runtime_t runtime;

    TEST_ASSERT_EQUAL_STRING ("", runtime.last_endpoint_uri ().c_str ());

    runtime.set_last_endpoint ("tcp://127.0.0.1:5555");
    TEST_ASSERT_EQUAL_STRING ("tcp://127.0.0.1:5555", runtime.last_endpoint_uri ().c_str ());

    runtime.set_last_endpoint ("inproc://socket-runtime-endpoint");
    TEST_ASSERT_EQUAL_STRING ("inproc://socket-runtime-endpoint",
                              runtime.last_endpoint_uri ().c_str ());
}

void test_socket_lifecycle_coordinator_tracks_destroy_state ()
{
    zlink::socket_lifecycle_coordinator_t coordinator;

    TEST_ASSERT_FALSE (coordinator.is_destroyed ());
    TEST_ASSERT_NULL (coordinator.reaper_poller ());

    coordinator.mark_destroyed ();
    TEST_ASSERT_TRUE (coordinator.is_destroyed ());
}

void test_socket_lifecycle_coordinator_seals_mailbox_refs_at_zero ()
{
    zlink::socket_lifecycle_coordinator_t idle;
    TEST_ASSERT_TRUE (idle.request_destroy ());
    TEST_ASSERT_TRUE (idle.mailbox_refs_sealed ());
    TEST_ASSERT_FALSE (idle.request_destroy ());
    TEST_ASSERT_FALSE (idle.try_inc_mailbox_ref ());

    zlink::socket_lifecycle_coordinator_t coordinator;

    TEST_ASSERT_TRUE (coordinator.try_inc_mailbox_ref ());
    TEST_ASSERT_FALSE (coordinator.release_mailbox_ref ());
    TEST_ASSERT_FALSE (coordinator.mailbox_refs_sealed ());

    TEST_ASSERT_TRUE (coordinator.try_inc_mailbox_ref ());
    TEST_ASSERT_EQUAL_INT (1, coordinator.mailbox_refcount ());
    TEST_ASSERT_FALSE (coordinator.request_destroy ());
    TEST_ASSERT_FALSE (coordinator.mailbox_refs_sealed ());

    //  The release that drops the last pin after the request is the step
    //  that seals the pins, so that caller alone finishes destruction.
    TEST_ASSERT_TRUE (coordinator.release_mailbox_ref ());
    TEST_ASSERT_TRUE (coordinator.mailbox_refs_sealed ());
    TEST_ASSERT_FALSE (coordinator.request_destroy ());
    TEST_ASSERT_FALSE (coordinator.try_inc_mailbox_ref ());
    TEST_ASSERT_EQUAL_INT (0, coordinator.mailbox_refcount ());
}

void test_socket_lifecycle_coordinator_atomically_seals_or_acquires_mailbox_ref ()
{
    for (size_t attempt = 0; attempt < 200; ++attempt) {
        zlink::socket_lifecycle_coordinator_t coordinator;
        std::atomic<bool> start (false);
        bool acquired = false;
        bool sealed = false;

        std::thread acquire_thread ([&] {
            while (!start.load (std::memory_order_acquire))
                std::this_thread::yield ();
            acquired = coordinator.try_inc_mailbox_ref ();
        });
        std::thread seal_thread ([&] {
            while (!start.load (std::memory_order_acquire))
                std::this_thread::yield ();
            sealed = coordinator.request_destroy ();
        });

        start.store (true, std::memory_order_release);
        acquire_thread.join ();
        seal_thread.join ();

        TEST_ASSERT_TRUE (acquired != sealed);
        if (acquired) {
            TEST_ASSERT_TRUE (coordinator.release_mailbox_ref ());
        }
        TEST_ASSERT_TRUE (coordinator.mailbox_refs_sealed ());
        TEST_ASSERT_FALSE (coordinator.try_inc_mailbox_ref ());
    }
}

void test_socket_lifecycle_coordinator_one_caller_claims_destroy ()
{
    //  The last pin release and the destroy request race. Exactly one of them
    //  seals the pins; the other must not reach the socket afterwards.
    for (size_t attempt = 0; attempt < 200; ++attempt) {
        zlink::socket_lifecycle_coordinator_t coordinator;
        TEST_ASSERT_TRUE (coordinator.try_inc_mailbox_ref ());
        std::atomic<bool> start (false);
        bool released_claim = false;
        bool requested_claim = false;

        std::thread release_thread ([&] {
            while (!start.load (std::memory_order_acquire))
                std::this_thread::yield ();
            released_claim = coordinator.release_mailbox_ref ();
        });
        std::thread request_thread ([&] {
            while (!start.load (std::memory_order_acquire))
                std::this_thread::yield ();
            requested_claim = coordinator.request_destroy ();
        });

        start.store (true, std::memory_order_release);
        release_thread.join ();
        request_thread.join ();

        TEST_ASSERT_TRUE (released_claim != requested_claim);
        TEST_ASSERT_TRUE (coordinator.mailbox_refs_sealed ());
        TEST_ASSERT_EQUAL_INT (0, coordinator.mailbox_refcount ());
    }
}

void test_socket_lifecycle_coordinator_completes_close_handoff_without_async_mailbox ()
{
    zlink::socket_lifecycle_coordinator_t coordinator;
    zlink::mailbox_t mailbox;

    TEST_ASSERT_TRUE (coordinator.begin_close_or_fail_busy ());
    TEST_ASSERT_TRUE (coordinator.public_close_requested ());

    coordinator.complete_deferred_close_handoff (&mailbox, NULL, 1);

    TEST_ASSERT_TRUE (coordinator.public_close_requested ());
    TEST_ASSERT_FALSE (coordinator.is_async_mailbox_active ());
    TEST_ASSERT_FALSE (coordinator.is_async_quiesce_pending ());
}

void test_mailbox_pending_hint_distinguishes_commands_from_plain_signals ()
{
    zlink::mailbox_t mailbox;
    zlink::command_t command;
    memset (&command, 0, sizeof (command));
    command.type = zlink::command_t::stop;

    TEST_ASSERT_FALSE (mailbox.take_command_pending_hint ());
    mailbox.signal ();
    TEST_ASSERT_FALSE (mailbox.take_command_pending_hint ());
    errno = 0;
    TEST_ASSERT_EQUAL_INT (-1, mailbox.recv (&command, 0));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_EQUAL_INT (0, mailbox.wait_for_command_signal (0));

    // Leave the receiver active, then append a command while a direct-owner
    // observation is live. The command has no primary wake or pending hint,
    // so the epoch must preserve the edge even after another owner consumes it.
    mailbox.send (command);
    TEST_ASSERT_TRUE (mailbox.take_command_pending_hint ());
    TEST_ASSERT_EQUAL_INT (0, mailbox.recv (&command, 0));
    const uint64_t epoch_before_send =
      mailbox.begin_command_wait_observation ();
    mailbox.send (command);
    TEST_ASSERT_FALSE (mailbox.take_command_pending_hint ());
    TEST_ASSERT_EQUAL_INT (0, mailbox.recv (&command, 0));
    TEST_ASSERT_EQUAL_INT (zlink::command_t::stop, command.type);
    TEST_ASSERT_EQUAL_INT (
      0, mailbox.wait_for_command_signal (0, &epoch_before_send));
    mailbox.end_command_wait_observation ();

    // With no observer or registered waiter, an active-receiver command does
    // not touch slow-path epoch bookkeeping.
    const uint64_t epoch_without_interest =
      mailbox.begin_command_wait_observation ();
    mailbox.end_command_wait_observation ();
    mailbox.send (command);
    TEST_ASSERT_EQUAL_INT (0, mailbox.recv (&command, 0));
    const uint64_t epoch_after_unobserved_send =
      mailbox.begin_command_wait_observation ();
    TEST_ASSERT_EQUAL_UINT64 (epoch_without_interest,
                              epoch_after_unobserved_send);
    mailbox.end_command_wait_observation ();
}

void test_mailbox_command_survives_primary_signaler_drain ()
{
    zlink::mailbox_t mailbox;
    zlink::command_t command;
    memset (&command, 0, sizeof (command));
    command.type = zlink::command_t::stop;

    mailbox.send (command);
    mailbox.drain_primary_signaler ();

    memset (&command, 0, sizeof (command));
    TEST_ASSERT_EQUAL_INT (0, mailbox.recv (&command, 0));
    TEST_ASSERT_EQUAL_INT (zlink::command_t::stop, command.type);
}

void count_completion_pull_wait_hook (void *userdata_)
{
    static_cast<std::atomic<uint64_t> *> (userdata_)->fetch_add (
      1, std::memory_order_relaxed);
}

void test_mailbox_clears_pending_hint_when_empty ()
{
    zlink::mailbox_t mailbox;
    zlink::command_t command;
    memset (&command, 0, sizeof (command));
    command.type = zlink::command_t::stop;

    auto set_pending_hint_on_empty = [&] () {
        mailbox.send (command);
        zlink::command_t drained;
        memset (&drained, 0, sizeof (drained));
        TEST_ASSERT_EQUAL_INT (0, mailbox.recv (&drained, 0, false));
        TEST_ASSERT_EQUAL_INT (zlink::command_t::stop, drained.type);
        errno = 0;
        TEST_ASSERT_EQUAL_INT (-1, mailbox.recv (&drained, 0, false));
        TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
        TEST_ASSERT_TRUE (mailbox.has_command_pending_hint ());
    };

    set_pending_hint_on_empty ();
    TEST_ASSERT_FALSE (mailbox.reschedule_if_needed ());
    TEST_ASSERT_FALSE (mailbox.has_command_pending_hint ());

    mailbox.send (command);
    TEST_ASSERT_TRUE (mailbox.has_command_pending_hint ());
    TEST_ASSERT_TRUE (mailbox.reschedule_if_needed ());
    TEST_ASSERT_TRUE (mailbox.has_command_pending_hint ());
    zlink::command_t drained;
    memset (&drained, 0, sizeof (drained));
    TEST_ASSERT_EQUAL_INT (0, mailbox.recv (&drained, 0, false));
    errno = 0;
    TEST_ASSERT_EQUAL_INT (-1, mailbox.recv (&drained, 0, false));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_TRUE (mailbox.take_command_pending_hint ());

    set_pending_hint_on_empty ();
    TEST_ASSERT_TRUE (mailbox.detach_io_context (true));
    TEST_ASSERT_FALSE (mailbox.has_command_pending_hint ());

    set_pending_hint_on_empty ();
    TEST_ASSERT_TRUE (mailbox.detach_io_context (false));
    TEST_ASSERT_FALSE (mailbox.has_command_pending_hint ());

    mailbox.send (command);
    TEST_ASSERT_TRUE (mailbox.take_command_pending_hint ());
    TEST_ASSERT_FALSE (mailbox.detach_io_context (true));
    TEST_ASSERT_TRUE (mailbox.detach_io_context (false));
    TEST_ASSERT_TRUE (mailbox.has_command_pending_hint ());
    memset (&drained, 0, sizeof (drained));
    TEST_ASSERT_EQUAL_INT (0, mailbox.recv (&drained, 0, false));
}

void test_completion_pull_waits_when_mailbox_empty ()
{
    void *context = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
    g_completion_pull_test.context = context;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set (context, ZLINK_IO_THREADS, 1));
    void *router = zlink_socket (context, ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_NOT_NULL (router);
    g_completion_pull_test.router = router;
    const int zero = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_set_option (router, ZLINK_OPT_LINGER, &zero, sizeof (zero)));

    zlink::socket_base_t *const core = as_socket_handle (router).socket;
    TEST_ASSERT_NOT_NULL (core);
    g_completion_pull_test.core = core;
    zlink::io_thread_t *const io = core->get_ctx ()->choose_io_thread (0);
    TEST_ASSERT_NOT_NULL (io);
    io->stop ();
    worker_access_t::join (io->get_poller ());
    io->get_io_context ().restart ();
    g_completion_pull_test.io = io;

    zlink::mailbox_t *const mailbox =
      static_cast<zlink::mailbox_t *> (core->get_mailbox ());
    TEST_ASSERT_NOT_NULL (mailbox);
    TEST_ASSERT_EQUAL_INT (0, core->acquire_transport_pair_owner_progress ());
    g_completion_pull_test.owner_progress_acquired = true;

    zlink::command_t command;
    memset (&command, 0, sizeof (command));
    command.destination = core;
    command.type = zlink::command_t::request_completion;
    mailbox->send (command);

    zlink::command_t drained;
    memset (&drained, 0, sizeof (drained));
    TEST_ASSERT_EQUAL_INT (0, mailbox->recv (&drained, 0, false));
    errno = 0;
    TEST_ASSERT_EQUAL_INT (-1, mailbox->recv (&drained, 0, false));
    TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
    TEST_ASSERT_TRUE (mailbox->has_command_pending_hint ());
    TEST_ASSERT_FALSE (mailbox->reschedule_if_needed ());

    // Clear the one-shot wake from async start before measuring the idle wait.
    (void) mailbox->wait_for_command_signal (0);

    const uint64_t direct_cv_before = mailbox->test_command_wait_cv_wait_count ();
    const uint64_t observed_epoch = mailbox->begin_command_wait_observation ();
    errno = 0;
    const int wait_rc = mailbox->wait_for_command_signal (100, &observed_epoch);
    const int wait_errno = errno;
    mailbox->end_command_wait_observation ();
    const uint64_t direct_cv_after = mailbox->test_command_wait_cv_wait_count ();

    std::atomic<uint64_t> wait_attempts (0);
    const uint64_t pull_cv_before = mailbox->test_command_wait_cv_wait_count ();
    zlink::test_set_completion_pull_before_wait_hook (
      &count_completion_pull_wait_hook, &wait_attempts);
    g_completion_pull_test.hook_installed = true;

    int pull_rc = 0;
    int pull_errno = 0;
    std::thread pull_thread ([&] () {
        errno = 0;
        pull_rc = core->prepare_completion_pull (5000);
        pull_errno = errno;
    });

    const auto deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (2000);
    while (mailbox->test_command_wait_cv_wait_count () == pull_cv_before
           && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (std::chrono::milliseconds (1));

    const uint64_t pull_cv_after = mailbox->test_command_wait_cv_wait_count ();
    const uint64_t observed_attempts =
      wait_attempts.load (std::memory_order_relaxed);

    zlink::command_t stop_cmd;
    memset (&stop_cmd, 0, sizeof (stop_cmd));
    stop_cmd.destination = core;
    stop_cmd.type = zlink::command_t::stop;
    mailbox->send (stop_cmd);
    pull_thread.join ();

    cleanup_completion_pull_test (true);

    TEST_ASSERT_EQUAL_INT (-1, wait_rc);
    TEST_ASSERT_EQUAL_INT (EAGAIN, wait_errno);
    TEST_ASSERT_EQUAL_UINT64 (1u, direct_cv_after - direct_cv_before);
    TEST_ASSERT_EQUAL_UINT64 (1u, pull_cv_after - pull_cv_before);
    TEST_ASSERT_EQUAL_UINT64 (1u, observed_attempts);
    TEST_ASSERT_EQUAL_INT (-1, pull_rc);
    TEST_ASSERT_EQUAL_INT (ETERM, pull_errno);
}

void test_socket_lifecycle_coordinator_close_handoff_waits_pending_async_quiesce ()
{
    zlink::socket_lifecycle_coordinator_t coordinator;
    zlink::mailbox_t mailbox;

    coordinator.stop_async_mailbox_processing (&mailbox);
    TEST_ASSERT_TRUE (coordinator.begin_close_or_fail_busy ());

    coordinator.complete_deferred_close_handoff (&mailbox, NULL, 1);

    TEST_ASSERT_FALSE (coordinator.is_async_mailbox_active ());
    TEST_ASSERT_TRUE (coordinator.is_async_quiesce_pending ());
    coordinator.mark_async_processing_stopped (&mailbox);
    TEST_ASSERT_FALSE (coordinator.is_async_quiesce_pending ());

    // A later monitor detach must not reopen a handoff that has already
    // published its quiesce acknowledgement.
    coordinator.stop_async_mailbox_processing (&mailbox);
    TEST_ASSERT_FALSE (coordinator.is_async_quiesce_pending ());
}

void test_socket_public_api_scope_releases_inflight_admission ()
{
    zlink::socket_lifecycle_coordinator_t coordinator;

    {
        zlink::socket_public_api_scope_t admission (coordinator);
        TEST_ASSERT_TRUE (admission.acquired ());
        errno = 0;
        TEST_ASSERT_FALSE (coordinator.begin_close_or_fail_busy ());
        TEST_ASSERT_EQUAL_INT (EBUSY, errno);
    }

    errno = 0;
    TEST_ASSERT_TRUE (coordinator.begin_close_or_fail_busy ());
    TEST_ASSERT_TRUE (coordinator.public_close_requested ());
}

void test_socket_public_api_lock_scope_releases_sync_bit_on_exit ()
{
    zlink::socket_lifecycle_coordinator_t coordinator;

    TEST_ASSERT_FALSE (coordinator.public_api_sync_held ());
    {
        zlink::socket_public_api_lock_scope_t lock (coordinator);
        TEST_ASSERT_TRUE (coordinator.public_api_sync_held ());
    }
    TEST_ASSERT_FALSE (coordinator.public_api_sync_held ());
}

void test_socket_command_runtime_throttles_command_polls_by_tsc_window ()
{
    zlink::socket_command_runtime_t runtime;

    TEST_ASSERT_FALSE (runtime.should_skip_throttled_command_poll (0));
    TEST_ASSERT_FALSE (runtime.should_skip_throttled_command_poll (zlink::max_command_delay + 1));
    TEST_ASSERT_TRUE (runtime.should_skip_throttled_command_poll (zlink::max_command_delay + 2));
    TEST_ASSERT_FALSE (
      runtime.should_skip_throttled_command_poll ((2 * zlink::max_command_delay) + 2));
    TEST_ASSERT_FALSE (runtime.should_skip_throttled_command_poll (50));
}

void test_socket_command_runtime_tracks_recv_ticks_until_reset ()
{
    zlink::socket_command_runtime_t runtime;

    for (int i = 1; i < zlink::inbound_poll_rate; ++i)
        TEST_ASSERT_FALSE (runtime.tick_recv_in_turn (zlink::inbound_poll_rate));

    TEST_ASSERT_TRUE (runtime.should_block_on_recv ());
    TEST_ASSERT_TRUE (runtime.tick_recv_in_turn (zlink::inbound_poll_rate));
    // Reaching inbound_poll_rate resets recv_ticks inside the receive turn.
    TEST_ASSERT_FALSE (runtime.should_block_on_recv ());

    TEST_ASSERT_FALSE (runtime.tick_recv_in_turn (zlink::inbound_poll_rate));
    TEST_ASSERT_TRUE (runtime.should_block_on_recv ());
    runtime.reset_recv_ticks ();
    TEST_ASSERT_FALSE (runtime.should_block_on_recv ());
}

void test_socket_dispatch_bridge_tracks_send_recovery_edges ()
{
    zlink::socket_dispatch_bridge_t bridge;

    //  Ready is meaningless until something is actually waiting on recovery,
    //  which is what keeps has_out() from reporting a stale edge.
    TEST_ASSERT_FALSE (bridge.send_recovery_pending ());
    TEST_ASSERT_FALSE (bridge.send_recovery_ready ());
    (void) bridge.mark_send_recovery_ready (zlink::send_recovery_writable);
    TEST_ASSERT_FALSE (bridge.send_recovery_ready ());

    bridge.mark_send_recovery_pending ();
    TEST_ASSERT_TRUE (bridge.send_recovery_pending ());
    TEST_ASSERT_FALSE (bridge.send_recovery_ready ());

    (void) bridge.mark_send_recovery_ready (zlink::send_recovery_writable);
    TEST_ASSERT_TRUE (bridge.send_recovery_ready ());

    bridge.clear_send_recovery_ready ();
    TEST_ASSERT_TRUE (bridge.send_recovery_pending ());
    TEST_ASSERT_FALSE (bridge.send_recovery_ready ());

    (void) bridge.mark_send_recovery_ready (zlink::send_recovery_writable);
    bridge.clear_send_recovery_pending ();
    TEST_ASSERT_FALSE (bridge.send_recovery_pending ());
    TEST_ASSERT_FALSE (bridge.send_recovery_ready ());
}

void test_socket_dispatch_bridge_keeps_write_room_over_pair_end ()
{
    zlink::socket_dispatch_bridge_t bridge;
    bridge.mark_send_recovery_pending ();

    // The end of a pair raises the signal once and takes it back.
    TEST_ASSERT_TRUE (bridge.mark_send_recovery_ready (zlink::send_recovery_pair_ended));
    TEST_ASSERT_FALSE (bridge.mark_send_recovery_ready (zlink::send_recovery_pair_ended));
    bridge.clear_send_recovery_pair_ended ();
    TEST_ASSERT_FALSE (bridge.send_recovery_ready ());
    TEST_ASSERT_TRUE (bridge.send_recovery_pending ());

    // Write room outranks it in either order and needs no second wake.
    TEST_ASSERT_TRUE (bridge.mark_send_recovery_ready (zlink::send_recovery_pair_ended));
    TEST_ASSERT_FALSE (bridge.mark_send_recovery_ready (zlink::send_recovery_writable));
    bridge.clear_send_recovery_pair_ended ();
    TEST_ASSERT_TRUE (bridge.send_recovery_ready ());
    TEST_ASSERT_FALSE (bridge.mark_send_recovery_ready (zlink::send_recovery_pair_ended));
    bridge.clear_send_recovery_pair_ended ();
    TEST_ASSERT_TRUE (bridge.send_recovery_ready ());

    bridge.clear_send_recovery_ready ();
    TEST_ASSERT_FALSE (bridge.send_recovery_ready ());
}

void test_socket_public_send_scope_combines_initial_admission_and_sync ()
{
    zlink::socket_lifecycle_coordinator_t coordinator;

    {
        zlink::socket_public_send_scope_t send_scope (coordinator, true);
        TEST_ASSERT_TRUE (send_scope.acquired ());
        TEST_ASSERT_TRUE (send_scope.sync_locked ());
        TEST_ASSERT_TRUE (coordinator.public_api_sync_held ());

        errno = 0;
        TEST_ASSERT_FALSE (coordinator.begin_close_or_fail_busy ());
        TEST_ASSERT_EQUAL_INT (EBUSY, errno);
    }

    TEST_ASSERT_FALSE (coordinator.public_api_sync_held ());
    errno = 0;
    TEST_ASSERT_TRUE (coordinator.begin_close_or_fail_busy ());
}

void test_socket_public_send_scope_unlocks_sync_but_keeps_inflight_admission ()
{
    zlink::socket_lifecycle_coordinator_t coordinator;

    {
        zlink::socket_public_send_scope_t send_scope (coordinator, true);
        TEST_ASSERT_TRUE (send_scope.acquired ());
        TEST_ASSERT_TRUE (send_scope.sync_locked ());

        send_scope.unlock_sync ();
        TEST_ASSERT_FALSE (send_scope.sync_locked ());
        TEST_ASSERT_FALSE (coordinator.public_api_sync_held ());

        errno = 0;
        TEST_ASSERT_FALSE (coordinator.begin_close_or_fail_busy ());
        TEST_ASSERT_EQUAL_INT (EBUSY, errno);

        send_scope.relock_sync ();
        TEST_ASSERT_TRUE (send_scope.sync_locked ());
        TEST_ASSERT_TRUE (coordinator.public_api_sync_held ());
    }

    TEST_ASSERT_FALSE (coordinator.public_api_sync_held ());
    errno = 0;
    TEST_ASSERT_TRUE (coordinator.begin_close_or_fail_busy ());
}

void test_socket_public_send_scope_without_sync_keeps_inflight_admission ()
{
    zlink::socket_lifecycle_coordinator_t coordinator;

    {
        zlink::socket_public_send_scope_t send_scope (coordinator, false);
        TEST_ASSERT_TRUE (send_scope.acquired ());
        TEST_ASSERT_FALSE (send_scope.sync_locked ());
        TEST_ASSERT_EQUAL_UINT32 (1u,
                                  coordinator.public_api_state.load (std::memory_order_acquire));

        errno = 0;
        TEST_ASSERT_FALSE (coordinator.begin_close_or_fail_busy ());
        TEST_ASSERT_EQUAL_INT (EBUSY, errno);
    }

    TEST_ASSERT_EQUAL_UINT32 (0u, coordinator.public_api_state.load (std::memory_order_acquire));
    errno = 0;
    TEST_ASSERT_TRUE (coordinator.begin_close_or_fail_busy ());
}
}

int main (int, char **)
{
    UNITY_BEGIN ();
    RUN_TEST (test_queued_term_endpoint_does_not_retire_new_connect_intent);
    RUN_TEST (test_queued_inproc_pipe_term_does_not_overwrite_new_connect_intent);
    RUN_TEST (test_transport_pair_expected_lane_masks);
    RUN_TEST (test_socket_monitor_runtime_tracks_ready_connections_once);
    RUN_TEST (test_socket_monitor_runtime_unknown_connection_keeps_ready_peers);
    RUN_TEST (test_socket_monitor_runtime_erases_only_matching_ready_connection);
    RUN_TEST (test_socket_monitor_runtime_erases_transport_pair_by_endpoint_when_rid_differs);
    RUN_TEST (
      test_socket_monitor_runtime_pair_readiness_cleanup_is_generation_scoped);
    RUN_TEST (test_socket_monitor_runtime_preserves_front_until_completion);
    RUN_TEST (test_socket_monitor_runtime_hwm_drops_lossy_events);
    RUN_TEST (test_socket_monitor_runtime_hwm_backpressures_reliable_events);
    RUN_TEST (test_socket_monitor_runtime_reset_clears_stop_state);
    RUN_TEST (test_socket_endpoint_runtime_tracks_last_recv_source_rid);
    RUN_TEST (test_socket_endpoint_runtime_tracks_last_endpoint);
    RUN_TEST (test_socket_lifecycle_coordinator_tracks_destroy_state);
    RUN_TEST (test_socket_lifecycle_coordinator_seals_mailbox_refs_at_zero);
    RUN_TEST (
      test_socket_lifecycle_coordinator_atomically_seals_or_acquires_mailbox_ref);
    RUN_TEST (test_socket_lifecycle_coordinator_one_caller_claims_destroy);
    RUN_TEST (test_socket_lifecycle_coordinator_completes_close_handoff_without_async_mailbox);
    RUN_TEST (test_mailbox_pending_hint_distinguishes_commands_from_plain_signals);
    RUN_TEST (test_mailbox_command_survives_primary_signaler_drain);
    RUN_TEST (test_mailbox_clears_pending_hint_when_empty);
    RUN_TEST (test_completion_pull_waits_when_mailbox_empty);
    RUN_TEST (test_socket_lifecycle_coordinator_close_handoff_waits_pending_async_quiesce);
    RUN_TEST (test_socket_public_api_scope_releases_inflight_admission);
    RUN_TEST (test_socket_public_api_lock_scope_releases_sync_bit_on_exit);
    RUN_TEST (test_socket_command_runtime_throttles_command_polls_by_tsc_window);
    RUN_TEST (test_socket_command_runtime_tracks_recv_ticks_until_reset);
    RUN_TEST (test_socket_dispatch_bridge_tracks_send_recovery_edges);
    RUN_TEST (test_socket_dispatch_bridge_keeps_write_room_over_pair_end);
    RUN_TEST (test_socket_public_send_scope_combines_initial_admission_and_sync);
    RUN_TEST (test_socket_public_send_scope_unlocks_sync_but_keeps_inflight_admission);
    RUN_TEST (test_socket_public_send_scope_without_sync_keeps_inflight_admission);
    return UNITY_END ();
}
