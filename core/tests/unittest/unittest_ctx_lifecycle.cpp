/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "contract_socket_pair_fixture.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/ctx.hpp"
#include "core/io_thread.hpp"
#include "core/mailbox.hpp"
#include "core/msg.hpp"
#include "core/pipe.hpp"
#include "core/session_base.hpp"
#include "sockets/common/socket_base.hpp"

#include <unity.h>

#include <string.h>
#include <stdlib.h>

#include <chrono>
#include <climits>
#include <condition_variable>
#include <future>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

#if defined(HAVE_FORK) && !defined(ZLINK_HAVE_WINDOWS)
#include <errno.h>
#include <fcntl.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace
{
bool should_run_ctx_destroy_test (const char *name_)
{
    const char *const selected = getenv ("ZLINK_TEST_CASE");
    return !selected || !*selected || strcmp (selected, name_) == 0;
}

struct async_owner_transition_gate_t
{
    async_owner_transition_gate_t () :
        idle_stop_entered (false),
        monitor_acquire_entered (false),
        explicit_stop_entered (false),
        transport_acquire_waiting (false),
        release_idle_stop (false),
        release_explicit_stop (false)
    {
    }

    std::mutex sync;
    std::condition_variable changed;
    bool idle_stop_entered;
    bool monitor_acquire_entered;
    bool explicit_stop_entered;
    bool transport_acquire_waiting;
    bool release_idle_stop;
    bool release_explicit_stop;
};

struct command_sync_probe_t
{
    explicit command_sync_probe_t (int expected_command_type_) :
        observed (false),
        expected_command_type (expected_command_type_)
    {
    }

    std::mutex sync;
    std::condition_variable changed;
    bool observed;
    int expected_command_type;
};

void observe_command_sync_probe (void *userdata_, int command_type_,
                                 bool, bool)
{
    command_sync_probe_t *const probe =
      static_cast<command_sync_probe_t *> (userdata_);
    if (!probe || command_type_ != probe->expected_command_type)
        return;

    {
        std::lock_guard<std::mutex> lock (probe->sync);
        probe->observed = true;
    }
    probe->changed.notify_all ();
}

bool wait_for_command_sync_probe (command_sync_probe_t *probe_)
{
    std::unique_lock<std::mutex> lock (probe_->sync);
    return probe_->changed.wait_for (
      lock, std::chrono::seconds (3), [probe_] { return probe_->observed; });
}

void pause_async_owner_transition (
  zlink::async_owner_transition_test_point_t point_, void *userdata_)
{
    async_owner_transition_gate_t *const gate =
      static_cast<async_owner_transition_gate_t *> (userdata_);
    std::unique_lock<std::mutex> lock (gate->sync);
    if (point_ == zlink::async_owner_test_idle_stop_gate_held) {
        gate->idle_stop_entered = true;
        gate->changed.notify_all ();
        gate->changed.wait (lock,
                            [gate] { return gate->release_idle_stop; });
    } else if (point_
               == zlink::async_owner_test_monitor_acquire_before_gate) {
        gate->monitor_acquire_entered = true;
        gate->changed.notify_all ();
    } else if (point_
               == zlink::async_owner_test_explicit_stop_before_detach) {
        gate->explicit_stop_entered = true;
        gate->changed.notify_all ();
        gate->changed.wait (lock,
                            [gate] { return gate->release_explicit_stop; });
    } else if (
      point_
      == zlink::async_owner_test_transport_acquire_waiting_for_quiesce) {
        gate->transport_acquire_waiting = true;
        gate->changed.notify_all ();
    }
}

bool wait_async_owner_transition (async_owner_transition_gate_t *gate_,
                                  bool async_owner_transition_gate_t::*field_)
{
    std::unique_lock<std::mutex> lock (gate_->sync);
    return gate_->changed.wait_for (
      lock, std::chrono::seconds (3),
      [gate_, field_] { return gate_->*field_; });
}

#if defined(HAVE_FORK) && !defined(ZLINK_HAVE_WINDOWS)
struct fd_exhaustion_guard_t
{
    fd_exhaustion_guard_t () : changed (false)
    {
        memset (&original, 0, sizeof (original));
    }

    ~fd_exhaustion_guard_t () { restore (); }

    bool restore ()
    {
        bool ok = true;
        if (changed) {
            if (setrlimit (RLIMIT_NOFILE, &original) == 0)
                changed = false;
            else
                ok = false;
        }
        for (size_t i = 0; i < opened_fds.size (); ++i)
            close (opened_fds[i]);
        opened_fds.clear ();
        return ok;
    }

    struct rlimit original;
    bool changed;
    std::vector<int> opened_fds;
};

int create_socket_with_exhausted_nofile ()
{
    void *const ctx = zlink_ctx_new ();
    if (!ctx)
        return 20;
    void *const seed_socket = zlink_socket (ctx, ZLINK_SOCKET_SUB);
    if (!seed_socket)
        return 21;

    fd_exhaustion_guard_t limit;
    if (getrlimit (RLIMIT_NOFILE, &limit.original) != 0)
        return 22;

    rlim_t scan_limit = limit.original.rlim_cur;
    if (scan_limit > static_cast<rlim_t> (INT_MAX))
        scan_limit = static_cast<rlim_t> (INT_MAX);
    int highest_open_fd = -1;
    for (rlim_t fd = 0; fd < scan_limit; ++fd) {
        errno = 0;
        if (fcntl (static_cast<int> (fd), F_GETFD) != -1)
            highest_open_fd = static_cast<int> (fd);
        else if (errno != EBADF)
            return 23;
    }
    if (highest_open_fd == INT_MAX)
        return 24;

    struct rlimit restricted = limit.original;
    restricted.rlim_cur = static_cast<rlim_t> (highest_open_fd + 1);
    if (setrlimit (RLIMIT_NOFILE, &restricted) != 0)
        return 25;
    limit.changed = true;

    for (;;) {
        const int fd = open ("/dev/null", O_RDONLY);
        if (fd == -1) {
            if (errno != EMFILE && errno != ENFILE)
                return 26;
            break;
        }
        try {
            limit.opened_fds.push_back (fd);
        } catch (...) {
            close (fd);
            return 27;
        }
    }

    for (int attempt = 0; attempt != 3; ++attempt) {
        errno = 0;
        void *const socket = zlink_socket (ctx, ZLINK_SOCKET_SUB);
        const int socket_errno = errno;
        if (socket) {
            if (!limit.restore ())
                return 28;
            (void) zlink_connect (socket, "tcp://127.0.0.1:1");
            return 29;
        }
        if (socket_errno != EMFILE && socket_errno != ENFILE)
            return 30;
    }

    if (!limit.restore ())
        return 31;
    // A rejected creation must leave the context able to terminate.
    if (zlink_close (seed_socket) != 0)
        return 32;
    if (zlink_ctx_term (ctx) != 0)
        return 33;
    return 0;
}
#endif
}

namespace zlink
{
class ctx_termination_test_access_t
{
  public:
    static void set_terminating (ctx_t *ctx_, bool terminating_)
    {
        scoped_lock_t lock (ctx_->_slot_sync);
        ctx_->_terminating = terminating_;
    }

    static bool has_pending_inproc (ctx_t *ctx_)
    {
        ctx_inproc_registry_t &registry = ctx_->_inproc_registry;
        scoped_lock_t lock (registry._sync);
        return !registry._pending_connections.empty ();
    }
};

class session_termination_test_access_t
{
  public:
    static void clear_async_owner_hook (socket_base_t *socket_)
    {
        socket_public_api_lock_scope_t turn (socket_->lifecycle_coordinator ());
        test_set_async_owner_transition_hook (NULL, NULL);
    }

    static bool async_owner_active_after_turn (socket_base_t *socket_)
    {
        socket_public_api_lock_scope_t turn (socket_->lifecycle_coordinator ());
        return socket_->lifecycle_coordinator ().is_async_mailbox_active ();
    }

    struct own_snapshot_t
    {
        uint64_t sent;
        uint64_t processed;
        int term_acks;
        bool terminating;
    };

    static void attach_socket_pipe (socket_base_t *socket_, pipe_t *pipe_)
    {
        socket_->attach_pipe (pipe_);
    }

    static bool waiting_for_delimiter (pipe_t *pipe_)
    {
        scoped_lock_t lock (pipe_->_out_sync);
        return pipe_->_state == pipe_t::waiting_for_delimiter;
    }

    static own_snapshot_t own_snapshot (own_t *object_)
    {
        own_snapshot_t out;
        out.sent = object_->_sent_seqnum.get ();
        out.processed = object_->_processed_seqnum;
        out.term_acks = object_->_term_acks;
        out.terminating = object_->_terminating;
        return out;
    }

    static void begin_socket_term (socket_base_t *socket_)
    {
        socket_->process_term (0);
    }

    static void begin_session_term (session_base_t *session_, int linger_)
    {
        session_->process_term (linger_);
    }

    static void process_socket_commands (socket_base_t *socket_)
    {
        (void) socket_->process_commands (0, false);
    }

    static size_t attached_pipe_count (socket_base_t *socket_)
    {
        std::vector<pipe_t *> pipes;
        socket_->snapshot_attached_pipes (&pipes);
        return pipes.size ();
    }

    //  Attaching a pipe takes this lock, so holding it stops the attach.
    static mutex_t &attach_lock (socket_base_t *socket_)
    {
        return socket_->monitor_runtime ().sync;
    }

    static pipe_t *retain_first_peer (socket_base_t *socket_)
    {
        std::vector<pipe_t *> pipes;
        socket_->snapshot_attached_pipes (&pipes);
        return pipes.empty () ? NULL : pipes[0]->retain_peer_snapshot ();
    }

    static void prepare_reciprocal_pipe_ack (pipe_t *local_, pipe_t *peer_)
    {
        {
            scoped_lock_t lock (local_->_out_sync);
            local_->_state = pipe_t::term_req_sent1;
        }
        {
            scoped_lock_t lock (peer_->_out_sync);
            peer_->_state = pipe_t::term_ack_sent;
            peer_->_out_pipe = NULL;
        }
    }

    static void prepare_concurrent_pipe_acks (pipe_t *first_, pipe_t *second_)
    {
        {
            scoped_lock_t lock (first_->_out_sync);
            first_->_state = pipe_t::term_req_sent2;
            first_->_out_pipe = NULL;
        }
        {
            scoped_lock_t lock (second_->_out_sync);
            second_->_state = pipe_t::term_req_sent2;
            second_->_out_pipe = NULL;
        }
    }

    static void process_pipe_term_ack (pipe_t *pipe_)
    {
        pipe_->process_pipe_term_ack ();
    }

    static int lifetime_refs (pipe_t *pipe_)
    {
        return static_cast<int> (pipe_->_lifetime.refs ());
    }

    static bool lifetime_underflow_rejected ()
    {
        pipe_t::lifetime_state_t state;
        return state.release ()
               == pipe_t::lifetime_state_t::transition_invalid;
    }

    static bool lifetime_overflow_rejected ()
    {
        pipe_t::lifetime_state_t state;
        state._state.store (pipe_t::lifetime_state_t::refs_mask,
                            std::memory_order_release);
        return !state.retain ();
    }

    static bool lifetime_retain_after_terminal_rejected ()
    {
        pipe_t::lifetime_state_t state;
        if (!state.retain ())
            return false;
        if (state.complete_termination ()
            != pipe_t::lifetime_state_t::transition_complete)
            return false;
        const bool rejected = !state.retain ();
        return rejected
               && state.release ()
                    == pipe_t::lifetime_state_t::transition_delete_owner;
    }

    static bool lifetime_concurrent_completion_has_one_delete_owner ()
    {
        for (size_t attempt = 0; attempt < 200; ++attempt) {
            pipe_t::lifetime_state_t state;
            if (!state.retain ())
                return false;
            pipe_t::lifetime_state_t::transition_t release_result =
              pipe_t::lifetime_state_t::transition_invalid;
            pipe_t::lifetime_state_t::transition_t terminal_result =
              pipe_t::lifetime_state_t::transition_invalid;
            std::atomic<bool> start (false);
            std::thread release_thread ([&] {
                while (!start.load (std::memory_order_acquire))
                    std::this_thread::yield ();
                release_result = state.release ();
            });
            std::thread terminal_thread ([&] {
                while (!start.load (std::memory_order_acquire))
                    std::this_thread::yield ();
                terminal_result = state.complete_termination ();
            });
            start.store (true, std::memory_order_release);
            release_thread.join ();
            terminal_thread.join ();
            const int delete_owners =
              (release_result
                 == pipe_t::lifetime_state_t::transition_delete_owner
                 ? 1
                 : 0)
              + (terminal_result
                   == pipe_t::lifetime_state_t::transition_delete_owner
                   ? 1
                   : 0);
            if (delete_owners != 1 || !state.terminal () || state.refs () != 0)
                return false;
        }
        return true;
    }

    static bool socket_destroyed (socket_base_t *socket_)
    {
        return socket_->lifecycle_coordinator ().is_destroyed ();
    }

    static bool async_mailbox_active (socket_base_t *socket_)
    {
        return socket_->lifecycle_coordinator ().is_async_mailbox_active ();
    }

    static bool async_quiesce_pending (socket_base_t *socket_)
    {
        return socket_->lifecycle_coordinator ().is_async_quiesce_pending ();
    }

    static void wait_async_started (socket_base_t *socket_)
    {
        socket_->lifecycle_coordinator ().wait_async_started (1000);
    }
};
}

namespace
{
void test_pipe_lifetime_state_rejects_invalid_transitions ()
{
    TEST_ASSERT_TRUE (
      zlink::session_termination_test_access_t::lifetime_underflow_rejected ());
    TEST_ASSERT_TRUE (
      zlink::session_termination_test_access_t::lifetime_overflow_rejected ());
    TEST_ASSERT_TRUE (zlink::session_termination_test_access_t::
                        lifetime_retain_after_terminal_rejected ());
}

void test_pipe_lifetime_state_assigns_one_delete_owner ()
{
    TEST_ASSERT_TRUE (zlink::session_termination_test_access_t::
                        lifetime_concurrent_completion_has_one_delete_owner ());
}

class pipe_completion_order_sink_t : public zlink::i_pipe_events
{
  public:
    explicit pipe_completion_order_sink_t (zlink::pipe_t *peer_) :
        peer_lifetime_refs_at_completion (-1), _peer (peer_)
    {
    }

    void read_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void write_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void hiccuped (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void pipe_peer_terminated (zlink::pipe_t *, bool) ZLINK_OVERRIDE {}

    void pipe_terminated (zlink::pipe_t *) ZLINK_OVERRIDE
    {
        peer_lifetime_refs_at_completion =
          zlink::session_termination_test_access_t::lifetime_refs (_peer);
    }

    int peer_lifetime_refs_at_completion;

  private:
    zlink::pipe_t *_peer;
};

class passive_pipe_sink_t : public zlink::i_pipe_events
{
  public:
    passive_pipe_sink_t () : completion_count (0) {}

    void read_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void write_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void hiccuped (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void pipe_peer_terminated (zlink::pipe_t *, bool) ZLINK_OVERRIDE {}
    void pipe_terminated (zlink::pipe_t *) ZLINK_OVERRIDE
    {
        ++completion_count;
    }

    int completion_count;
};

class concurrent_pipe_sink_t : public zlink::i_pipe_events
{
  public:
    concurrent_pipe_sink_t () : completion_count (0) {}

    void read_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void write_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void hiccuped (zlink::pipe_t *) ZLINK_OVERRIDE {}
    void pipe_peer_terminated (zlink::pipe_t *, bool) ZLINK_OVERRIDE {}
    void pipe_terminated (zlink::pipe_t *) ZLINK_OVERRIDE
    {
        completion_count.fetch_add (1, std::memory_order_relaxed);
    }

    std::atomic<int> completion_count;
};
}

void setUp ()
{
}

void tearDown ()
{
}

void test_ctx_term_rearms_reaper_when_last_socket_closes_during_restart ()
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);

    void *socket = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (socket);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_shutdown (ctx));

    zlink::ctx_t *internal_ctx = static_cast<zlink::ctx_t *> (ctx);
    zlink::ctx_termination_test_access_t::set_terminating (internal_ctx, false);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket));
    TEST_ASSERT_SUCCESS_ERRNO (internal_ctx->wait_for_socket_count_at_most (0, 5000));

    // Shutdown has started, the registry is empty, but no stop reached the
    // reaper.
    zlink::ctx_termination_test_access_t::set_terminating (internal_ctx, true);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx));
}
void test_pending_inproc_disconnect_releases_socket_before_context_term ()
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);

    void *socket = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (socket);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (socket, "inproc://pending-disconnect"));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_disconnect (socket, "inproc://pending-disconnect"));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket));

    zlink::ctx_t *internal_ctx = static_cast<zlink::ctx_t *> (ctx);
    TEST_ASSERT_SUCCESS_ERRNO (internal_ctx->wait_for_socket_count_at_most (0, 5000));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx));
}
//  A shut-down context creates no socket, and closing a connector that still
//  waits for its bind needs none: the connector ends both pipe halves itself.
void test_pending_inproc_close_after_shutdown_releases_socket ()
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    const zlink_socket_type_t types[] = {ZLINK_SOCKET_PAIR, ZLINK_SOCKET_SUB, ZLINK_SOCKET_DEALER};
    void *sockets[3];
    for (size_t i = 0; i != 3; ++i) {
        sockets[i] = zlink_socket (ctx, types[i]);
        TEST_ASSERT_NOT_NULL (sockets[i]);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (sockets[i], "inproc://pending-shutdown"));
    }
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_shutdown (ctx));
    for (size_t i = 0; i != 3; ++i)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_close (sockets[i]));
    TEST_ASSERT_SUCCESS_ERRNO (
      static_cast<zlink::ctx_t *> (ctx)->wait_for_socket_count_at_most (0, 5000));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx));
}

//  A bind takes both waiting connects at once and is stopped while it attaches
//  the first one. The second connector ends its connection at that point: the
//  bind must neither touch that connector's half nor report it ready.
void check_connector_end_during_bind (bool close_)
{
    const char *const endpoint = "inproc://connector-ends-during-bind";
    void *const ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *const first = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);
    void *const second = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);
    void *const binder = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (first, "FIRST", 5));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (second, "SECOND", 6));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_routing_id (binder, "BINDER", 6));
    const int timeout_ms = 3000;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (binder, ZLINK_OPT_RCVTIMEO, &timeout_ms, sizeof (timeout_ms)));
    void *monitor = NULL;
    if (!close_) {
        zlink_socket_monitor_open_options_t options = {};
        options.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
        monitor = zlink_socket_monitor_open (second, &options);
        TEST_ASSERT_NOT_NULL (monitor);
    }
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (first, endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (second, endpoint));

    typedef zlink::session_termination_test_access_t access_t;
    zlink::socket_base_t *const binder_core = as_socket_handle (binder).socket;
    zlink::pipe_t *const taken_half =
      access_t::retain_first_peer (as_socket_handle (second).socket);
    TEST_ASSERT_NOT_NULL (taken_half);

    //  A thread of its own holds the attach back, so this thread ends the
    //  connection without any internal lock.
    std::promise<void> held;
    std::promise<void> release;
    std::thread attach_gate ([&] {
        zlink::scoped_lock_t lock (access_t::attach_lock (binder_core));
        held.set_value ();
        release.get_future ().wait ();
    });
    held.get_future ().wait ();
    int bind_rc = -1;
    std::thread bind_thread ([&] { bind_rc = zlink_bind (binder, endpoint); });
    bool taken = false;
    for (int i = 0; i != timeout_ms && !taken; ++i) {
        taken = !zlink::ctx_termination_test_access_t::has_pending_inproc (
          static_cast<zlink::ctx_t *> (ctx));
        if (!taken)
            msleep (1);
    }
    const int end_rc = close_ ? static_cast<int> (zlink_close (second))
                              : static_cast<int> (zlink_disconnect (second, endpoint));
    //  The taken half must not end here: its commands belong to the binder.
    //  Give a wrongly routed termination the time to be processed.
    bool ended_by_connector = false;
    for (int i = 0; i != 100 && !ended_by_connector; ++i) {
        ended_by_connector = !taken_half->is_lifecycle_active ();
        msleep (1);
    }
    release.set_value ();
    attach_gate.join ();
    bind_thread.join ();
    taken_half->release_lifetime_ref ();
    TEST_ASSERT_TRUE (taken);
    TEST_ASSERT_EQUAL_INT (0, end_rc);
    TEST_ASSERT_EQUAL_INT (0, bind_rc);
    TEST_ASSERT_FALSE (ended_by_connector);

    send_routed_string_expect_success (first, "BINDER", "alive");
    recv_routed_string_expect_success (binder, "alive", "FIRST");
    if (!close_) {
        zlink_monitor_event_t event;
        do {
            memset (&event, 0, sizeof (event));
            zlink_recv_result_t rc = ZLINK_RECV_NO_DATA;
            for (int i = 0; i != timeout_ms && rc == ZLINK_RECV_NO_DATA; ++i) {
                access_t::process_socket_commands (binder_core);
                rc = zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
                if (rc == ZLINK_RECV_NO_DATA)
                    msleep (1);
            }
            TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, rc);
            TEST_ASSERT_FALSE (event.flags & ZLINK_MONITOR_EVENT_FLAG_CONNECTION_READY_EDGE);
        } while (event.event != ZLINK_EVENT_DISCONNECTED);
        size_t rows = 1, bytes = 0;
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_socket_connection_attempts_snapshot (
                                                  second, NULL, 0, &rows, NULL, 0, &bytes));
        TEST_ASSERT_EQUAL_UINT64 (0, rows);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_monitor_close (&monitor));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_close (second));
    }
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (first));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (binder));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx));
}

void test_disconnect_during_bind_ends_only_the_connector_half ()
{
    check_connector_end_during_bind (false);
}

void test_close_during_bind_ends_only_the_connector_half ()
{
    check_connector_end_during_bind (true);
}

void test_engine_less_session_releases_socket_term_ack_with_pending_message ()
{
    void *ctx_handle = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx_handle);
    void *socket_handle = zlink_socket (ctx_handle, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (socket_handle);

    zlink::ctx_t *ctx = static_cast<zlink::ctx_t *> (ctx_handle);
    socket_handle_t public_handle = as_socket_handle (socket_handle);
    zlink::socket_base_t *socket = public_handle.socket;
    public_handle = socket_handle_t ();
    zlink::io_thread_t *io_thread = ctx->choose_io_thread (0);
    TEST_ASSERT_NOT_NULL (io_thread);

    zlink::options_t options;
    options.type = ZLINK_CORE_SOCKET_PAIR;
    zlink::session_base_t *session =
      zlink::session_base_t::create (io_thread, false, socket, options, NULL);
    TEST_ASSERT_NOT_NULL (session);

    zlink::object_t *parents[2] = {session, socket};
    zlink::pipe_t *pipes[2] = {NULL, NULL};
    const uint64_t hwms[2] = {16, 16};
    const bool conflates[2] = {false, false};
    zlink::pipepair_options_t pipe_options;
    pipe_options.session_pipe = true;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflates, pipe_options));
    session->attach_pipe (pipes[0]);
    zlink::session_termination_test_access_t::attach_socket_pipe (
      socket, pipes[1]);

    //  Leave one complete outbound message ahead of the delimiter. The
    //  engine-less session cannot deliver it, which reproduces the exact
    //  waiting-for-delimiter state that retained the ROUTER owner's final
    //  termination ack during RL-C1 teardown.
    zlink::msg_t message;
    TEST_ASSERT_SUCCESS_ERRNO (message.init_size (1));
    *static_cast<unsigned char *> (message.data ()) = 0x2a;
    TEST_ASSERT_TRUE (pipes[1]->write_and_flush (&message));
    TEST_ASSERT_SUCCESS_ERRNO (message.close ());
    pipes[1]->terminate (false);

    bool waiting = false;
    for (int attempt = 0; attempt < 100 && !waiting; ++attempt) {
        waiting = zlink::session_termination_test_access_t::waiting_for_delimiter (
          pipes[0]);
        if (!waiting)
            msleep (1);
    }
    TEST_ASSERT_TRUE_MESSAGE (
      waiting, "session pipe did not enter waiting-for-delimiter");

    zlink::session_termination_test_access_t::begin_socket_term (socket);
    const zlink::session_termination_test_access_t::own_snapshot_t blocked =
      zlink::session_termination_test_access_t::own_snapshot (socket);
    TEST_ASSERT_TRUE (blocked.terminating);
    TEST_ASSERT_EQUAL_UINT64 (blocked.sent, blocked.processed);
    TEST_ASSERT_EQUAL_INT (1, blocked.term_acks);

    //  Infinite linger cannot retain data after the engine has disappeared.
    //  The session must force the pipe handshake to complete and return the
    //  exact ack observed above to its socket owner.
    zlink::session_termination_test_access_t::begin_session_term (session, -1);
    zlink::session_termination_test_access_t::process_socket_commands (socket);
    const zlink::session_termination_test_access_t::own_snapshot_t completed =
      zlink::session_termination_test_access_t::own_snapshot (socket);
    TEST_ASSERT_EQUAL_UINT64 (completed.sent, completed.processed);
    TEST_ASSERT_EQUAL_INT (0, completed.term_acks);
    TEST_ASSERT_TRUE (
      zlink::session_termination_test_access_t::socket_destroyed (socket));

    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket_handle));
    TEST_ASSERT_SUCCESS_ERRNO (ctx->wait_for_socket_count_at_most (0, 1000));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx_handle));
}
void test_terminating_lane_cannot_complete_delayed_pair_admission ()
{
    void *ctx_handle = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx_handle);
    void *socket_handle = zlink_socket (ctx_handle, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (socket_handle);

    socket_handle_t public_handle = as_socket_handle (socket_handle);
    zlink::socket_base_t *socket = public_handle.socket;
    public_handle = socket_handle_t ();

    zlink::object_t *parents[2] = {socket, socket};
    zlink::pipe_t *application[2] = {NULL, NULL};
    zlink::pipe_t *completion[2] = {NULL, NULL};
    const uint64_t hwms[2] = {1, 1};
    const bool conflates[2] = {false, false};
    zlink::pipepair_options_t pipe_options;
    pipe_options.session_pipe = true;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, application, hwms, conflates, pipe_options));
    zlink::pipepair_options_t pipe_options_2;
    pipe_options_2.session_pipe = true;
    pipe_options_2.lane = zlink::transport_lane_completion;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, completion, hwms, conflates, pipe_options_2));

    const uint64_t pair_id = 1;
    const uint64_t generation = 1;
    application[0]->set_transport_pair (
      zlink::transport_lane_application, pair_id, generation);
    application[1]->set_transport_pair (
      zlink::transport_lane_application, pair_id, generation);
    completion[0]->set_transport_pair (
      zlink::transport_lane_completion, pair_id, generation);
    completion[1]->set_transport_pair (
      zlink::transport_lane_completion, pair_id, generation);
    application[0]->set_transport_lane_count (2);
    application[1]->set_transport_lane_count (2);
    completion[0]->set_transport_lane_count (2);
    completion[1]->set_transport_lane_count (2);
    const unsigned char peer_identity = 0x2a;
    application[0]->set_transport_peer_identity (&peer_identity, 1);
    completion[0]->set_transport_peer_identity (&peer_identity, 1);
    application[0]->hold_writes_until_transport_pair_ready ();

    passive_pipe_sink_t application_peer_sink;
    passive_pipe_sink_t completion_peer_sink;
    application[1]->set_event_sink (&application_peer_sink);
    completion[1]->set_event_sink (&completion_peer_sink);

    zlink::session_termination_test_access_t::attach_socket_pipe (
      socket, application[0]);
    application[0]->terminate (false);
    TEST_ASSERT_FALSE (application[0]->is_lifecycle_active ());
    TEST_ASSERT_FALSE (application[0]->has_completed_termination ());

    // The Completion bind was already queued when Application termination
    // started. Object lifetime alone must not let the delayed bind publish a
    // Ready pair backed by the inactive Application lane.
    zlink::session_termination_test_access_t::attach_socket_pipe (
      socket, completion[0]);
    TEST_ASSERT_FALSE (
      socket->transport_pair_application_ready (application[0]));

    zlink::session_termination_test_access_t::process_socket_commands (socket);
    TEST_ASSERT_EQUAL_INT (1, application_peer_sink.completion_count);
    TEST_ASSERT_EQUAL_INT (1, completion_peer_sink.completion_count);
    TEST_ASSERT_EQUAL_UINT64 (0, zlink::session_termination_test_access_t::
                                  attached_pipe_count (socket));

    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket_handle));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx_handle));
}
void test_reciprocal_pipe_ack_is_queued_before_local_completion ()
{
    void *ctx_handle = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx_handle);
    void *socket_handle = zlink_socket (ctx_handle, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (socket_handle);
    socket_handle_t public_handle = as_socket_handle (socket_handle);
    zlink::socket_base_t *socket = public_handle.socket;
    public_handle = socket_handle_t ();

    zlink::object_t *parents[2] = {socket, socket};
    zlink::pipe_t *pipes[2] = {NULL, NULL};
    const uint64_t hwms[2] = {1, 1};
    const bool conflates[2] = {false, false};
    zlink::pipepair_options_t pipe_options;
    pipe_options.session_pipe = true;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflates, pipe_options));

    pipe_completion_order_sink_t completion_sink (pipes[1]);
    passive_pipe_sink_t passive_sink;
    pipes[0]->set_event_sink (&completion_sink);
    pipes[1]->set_event_sink (&passive_sink);
    zlink::session_termination_test_access_t::prepare_reciprocal_pipe_ack (
      pipes[0], pipes[1]);

    //  This transition owes a final reciprocal acknowledgement. Its command
    //  reference must already protect the peer when local completion is
    //  reported, because that callback may cascade into owner teardown.
    zlink::session_termination_test_access_t::process_pipe_term_ack (pipes[0]);
    const int refs_at_completion =
      completion_sink.peer_lifetime_refs_at_completion;
    zlink::session_termination_test_access_t::process_socket_commands (socket);
    TEST_ASSERT_EQUAL_INT (1, refs_at_completion);
    TEST_ASSERT_EQUAL_INT (1, passive_sink.completion_count);

    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket_handle));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx_handle));
}
void test_concurrent_pipe_acks_detach_pair_once ()
{
    void *ctx_handle = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx_handle);
    void *socket_handle = zlink_socket (ctx_handle, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (socket_handle);
    socket_handle_t public_handle = as_socket_handle (socket_handle);
    zlink::socket_base_t *socket = public_handle.socket;
    public_handle = socket_handle_t ();

    for (size_t attempt = 0; attempt < 64; ++attempt) {
        zlink::object_t *parents[2] = {socket, socket};
        zlink::pipe_t *pipes[2] = {NULL, NULL};
        const uint64_t hwms[2] = {1, 1};
        const bool conflates[2] = {false, false};
        zlink::pipepair_options_t pipe_options;
        pipe_options.session_pipe = true;
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink::pipepair (parents, pipes, hwms, conflates, pipe_options));

        concurrent_pipe_sink_t sinks[2];
        pipes[0]->set_event_sink (&sinks[0]);
        pipes[1]->set_event_sink (&sinks[1]);
        zlink::session_termination_test_access_t::prepare_concurrent_pipe_acks (
          pipes[0], pipes[1]);

        std::atomic<bool> start (false);
        std::thread first ([&] {
            while (!start.load (std::memory_order_acquire))
                std::this_thread::yield ();
            zlink::session_termination_test_access_t::process_pipe_term_ack (
              pipes[0]);
        });
        std::thread second ([&] {
            while (!start.load (std::memory_order_acquire))
                std::this_thread::yield ();
            zlink::session_termination_test_access_t::process_pipe_term_ack (
              pipes[1]);
        });
        start.store (true, std::memory_order_release);
        first.join ();
        second.join ();

        TEST_ASSERT_EQUAL_INT (
          1, sinks[0].completion_count.load (std::memory_order_relaxed));
        TEST_ASSERT_EQUAL_INT (
          1, sinks[1].completion_count.load (std::memory_order_relaxed));
    }

    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket_handle));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx_handle));
}
void test_retained_peer_snapshot_outlives_concurrent_pipe_acks ()
{
    void *ctx_handle = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx_handle);
    void *socket_handle = zlink_socket (ctx_handle, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (socket_handle);
    socket_handle_t public_handle = as_socket_handle (socket_handle);
    zlink::socket_base_t *socket = public_handle.socket;
    public_handle = socket_handle_t ();

    zlink::object_t *parents[2] = {socket, socket};
    zlink::pipe_t *pipes[2] = {NULL, NULL};
    const uint64_t hwms[2] = {1, 1};
    const bool conflates[2] = {false, false};
    zlink::pipepair_options_t pipe_options;
    pipe_options.session_pipe = true;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflates, pipe_options));

    concurrent_pipe_sink_t sinks[2];
    pipes[0]->set_event_sink (&sinks[0]);
    pipes[1]->set_event_sink (&sinks[1]);
    TEST_ASSERT_TRUE (pipes[0]->retain_lifetime_ref ());
    zlink::pipe_t *const retained_peer = pipes[0]->retain_peer_snapshot ();
    TEST_ASSERT_EQUAL_PTR (pipes[1], retained_peer);
    zlink::session_termination_test_access_t::prepare_concurrent_pipe_acks (
      pipes[0], pipes[1]);

    std::atomic<bool> start (false);
    std::thread first ([&] {
        while (!start.load (std::memory_order_acquire))
            std::this_thread::yield ();
        zlink::session_termination_test_access_t::process_pipe_term_ack (
          pipes[0]);
    });
    std::thread second ([&] {
        while (!start.load (std::memory_order_acquire))
            std::this_thread::yield ();
        zlink::session_termination_test_access_t::process_pipe_term_ack (
          pipes[1]);
    });
    start.store (true, std::memory_order_release);
    first.join ();
    second.join ();

    TEST_ASSERT_NULL (pipes[0]->get_peer ());
    TEST_ASSERT_NULL (retained_peer->get_peer ());
    TEST_ASSERT_TRUE (pipes[0]->has_completed_termination ());
    TEST_ASSERT_TRUE (retained_peer->has_completed_termination ());
    TEST_ASSERT_EQUAL_INT (
      1, zlink::session_termination_test_access_t::lifetime_refs (pipes[0]));
    TEST_ASSERT_EQUAL_INT (
      1, zlink::session_termination_test_access_t::lifetime_refs (retained_peer));

    retained_peer->release_lifetime_ref ();
    pipes[0]->release_lifetime_ref ();
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket_handle));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx_handle));
}
void test_routing_id_snapshot_is_consistent_during_publication ()
{
    void *ctx_handle = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx_handle);
    void *socket_handle = zlink_socket (ctx_handle, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (socket_handle);
    socket_handle_t public_handle = as_socket_handle (socket_handle);
    zlink::socket_base_t *socket = public_handle.socket;
    public_handle = socket_handle_t ();

    zlink::object_t *parents[2] = {socket, socket};
    zlink::pipe_t *pipes[2] = {NULL, NULL};
    const uint64_t hwms[2] = {1, 1};
    const bool conflates[2] = {false, false};
    zlink::pipepair_options_t pipe_options;
    pipe_options.session_pipe = true;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflates, pipe_options));

    concurrent_pipe_sink_t sinks[2];
    pipes[0]->set_event_sink (&sinks[0]);
    pipes[1]->set_event_sink (&sinks[1]);

    const size_t routing_id_size = 64;
    unsigned char initial[routing_id_size];
    memset (initial, 1, sizeof (initial));
    zlink::blob_t initial_id (initial, sizeof (initial));
    pipes[0]->set_router_socket_routing_id (initial_id);

    const int iterations = 4000;
    std::atomic<bool> start (false);
    std::atomic<int> failures (0);
    std::thread writer ([&] {
        while (!start.load (std::memory_order_acquire))
            std::this_thread::yield ();
        for (int i = 0; i != iterations; ++i) {
            unsigned char bytes[routing_id_size];
            memset (bytes, (i % 251) + 1, sizeof (bytes));
            zlink::blob_t routing_id (bytes, sizeof (bytes));
            pipes[0]->set_router_socket_routing_id (routing_id);
        }
    });
    std::thread reader ([&] {
        while (!start.load (std::memory_order_acquire))
            std::this_thread::yield ();
        for (int i = 0; i != iterations; ++i) {
            zlink::blob_t routing_id;
            pipes[0]->snapshot_routing_id (&routing_id);
            if (routing_id.size () != routing_id_size) {
                failures.fetch_add (1, std::memory_order_relaxed);
                continue;
            }
            const unsigned char expected = routing_id.data ()[0];
            for (size_t j = 1; j != routing_id.size (); ++j) {
                if (routing_id.data ()[j] != expected) {
                    failures.fetch_add (1, std::memory_order_relaxed);
                    break;
                }
            }
        }
    });
    start.store (true, std::memory_order_release);
    writer.join ();
    reader.join ();

    TEST_ASSERT_EQUAL_INT (0, failures.load (std::memory_order_relaxed));

    zlink::session_termination_test_access_t::prepare_concurrent_pipe_acks (
      pipes[0], pipes[1]);
    std::atomic<bool> ack_start (false);
    std::thread first ([&] {
        while (!ack_start.load (std::memory_order_acquire))
            std::this_thread::yield ();
        zlink::session_termination_test_access_t::process_pipe_term_ack (
          pipes[0]);
    });
    std::thread second ([&] {
        while (!ack_start.load (std::memory_order_acquire))
            std::this_thread::yield ();
        zlink::session_termination_test_access_t::process_pipe_term_ack (
          pipes[1]);
    });
    ack_start.store (true, std::memory_order_release);
    first.join ();
    second.join ();

    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket_handle));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx_handle));
}
void test_session_decoder_queue_accounting_publication ()
{
    void *ctx_handle = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx_handle);
    void *socket_handle = zlink_socket (ctx_handle, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (socket_handle);
    socket_handle_t public_handle = as_socket_handle (socket_handle);
    zlink::socket_base_t *socket = public_handle.socket;
    public_handle = socket_handle_t ();

    zlink::object_t *parents[2] = {socket, socket};
    zlink::pipe_t *pipes[2] = {NULL, NULL};
    const uint64_t hwms[2] = {0, 0};
    const bool conflates[2] = {false, false};
    zlink::pipepair_options_t pipe_options;
    pipe_options.session_pipe = true;
    pipe_options.session_owner_index = 0;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink::pipepair (parents, pipes, hwms, conflates, pipe_options));

    concurrent_pipe_sink_t sinks[2];
    pipes[0]->set_event_sink (&sinks[0]);
    pipes[1]->set_event_sink (&sinks[1]);

    zlink::msg_t frame_template;
    TEST_ASSERT_SUCCESS_ERRNO (frame_template.init_size (1));
    const uint64_t frame_bytes =
      zlink::pipe_t::test_frame_accounted_bytes (&frame_template);
    TEST_ASSERT_SUCCESS_ERRNO (frame_template.close ());

    const int iterations = 2000;
    const uint64_t final_bytes = frame_bytes * iterations;
    std::atomic<bool> start (false);
    std::atomic<bool> writer_done (false);
    std::atomic<int> failures (0);
    std::thread writer ([&] {
        while (!start.load (std::memory_order_acquire))
            std::this_thread::yield ();
        for (int i = 0; i != iterations; ++i) {
            zlink::msg_t msg;
            if (msg.init_size (1) != 0) {
                failures.fetch_add (1, std::memory_order_relaxed);
                break;
            }
            zlink::decoder_frame_reservation_t storage;
            zlink::decoder_frame_reservation_t *reservation = NULL;
            if (pipes[0]->reserve_inbound_decoder_frame (
                  1, 0, true, &storage, &reservation)
                  != 0
                || pipes[0]->write_reserved_decoder_frame (
                     &msg, &reservation)
                     != 0) {
                failures.fetch_add (1, std::memory_order_relaxed);
                (void) msg.close ();
                break;
            }
            if (msg.init () != 0) {
                failures.fetch_add (1, std::memory_order_relaxed);
                break;
            }
        }
        writer_done.store (true, std::memory_order_release);
    });
    std::thread sampler ([&] {
        while (!start.load (std::memory_order_acquire))
            std::this_thread::yield ();
        while (!writer_done.load (std::memory_order_acquire)) {
            const uint64_t current =
              pipes[0]->get_snd_queue_accounted_bytes ();
            if (current > final_bytes || current % frame_bytes != 0)
                failures.fetch_add (1, std::memory_order_relaxed);
        }
    });
    start.store (true, std::memory_order_release);
    writer.join ();
    sampler.join ();

    TEST_ASSERT_EQUAL_INT (0, failures.load (std::memory_order_relaxed));
    TEST_ASSERT_EQUAL_UINT64 (
      final_bytes, pipes[0]->get_snd_queue_accounted_bytes ());
    pipes[0]->flush ();
    for (int i = 0; i != iterations; ++i) {
        zlink::msg_t msg;
        TEST_ASSERT_SUCCESS_ERRNO (msg.init ());
        TEST_ASSERT_TRUE (pipes[1]->read (&msg));
        TEST_ASSERT_SUCCESS_ERRNO (msg.close ());
    }
    TEST_ASSERT_EQUAL_UINT64 (0,
                              pipes[0]->get_snd_queue_accounted_bytes ());

    const size_t multipart_sizes[2] = {3, 5};
    uint64_t multipart_bytes[2] = {0, 0};
    for (size_t i = 0; i != 2; ++i) {
        zlink::msg_t msg;
        TEST_ASSERT_SUCCESS_ERRNO (msg.init_size (multipart_sizes[i]));
        if (i == 0)
            msg.set_flags (zlink::msg_t::more);
        multipart_bytes[i] =
          zlink::pipe_t::test_frame_accounted_bytes (&msg);
        zlink::decoder_frame_reservation_t storage;
        zlink::decoder_frame_reservation_t *reservation = NULL;
        TEST_ASSERT_SUCCESS_ERRNO (pipes[0]->reserve_inbound_decoder_frame (
          multipart_sizes[i], msg.flags (), true, &storage, &reservation));
        TEST_ASSERT_SUCCESS_ERRNO (
          pipes[0]->write_reserved_decoder_frame (&msg, &reservation));
        TEST_ASSERT_SUCCESS_ERRNO (msg.init ());
        const uint64_t expected =
          multipart_bytes[0] + (i == 0 ? 0 : multipart_bytes[1]);
        TEST_ASSERT_EQUAL_UINT64 (
          expected, pipes[0]->get_snd_queue_accounted_bytes ());
    }

    pipes[0]->flush ();
    for (size_t i = 0; i != 2; ++i) {
        zlink::msg_t msg;
        TEST_ASSERT_SUCCESS_ERRNO (msg.init ());
        TEST_ASSERT_TRUE (pipes[1]->read (&msg));
        TEST_ASSERT_EQUAL_UINT64 (
          i == 0 ? multipart_bytes[1] : 0,
          pipes[0]->get_snd_queue_accounted_bytes ());
        TEST_ASSERT_SUCCESS_ERRNO (msg.close ());
    }

    zlink::session_termination_test_access_t::prepare_concurrent_pipe_acks (
      pipes[0], pipes[1]);
    std::atomic<bool> ack_start (false);
    std::thread first ([&] {
        while (!ack_start.load (std::memory_order_acquire))
            std::this_thread::yield ();
        zlink::session_termination_test_access_t::process_pipe_term_ack (
          pipes[0]);
    });
    std::thread second ([&] {
        while (!ack_start.load (std::memory_order_acquire))
            std::this_thread::yield ();
        zlink::session_termination_test_access_t::process_pipe_term_ack (
          pipes[1]);
    });
    ack_start.store (true, std::memory_order_release);
    first.join ();
    second.join ();

    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket_handle));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (ctx_handle));
}
void test_monitor_owner_start_waits_for_idle_detach_linearization ()
{
    void *ctx = zlink_ctx_new ();
    void *source = ctx ? zlink_socket (ctx, ZLINK_SOCKET_PAIR) : NULL;
    void *peer = ctx ? zlink_socket (ctx, ZLINK_SOCKET_PAIR) : NULL;
    socket_handle_t source_handle = source ? as_socket_handle (source)
                                           : socket_handle_t ();
    const int zero = 0;
    if (source)
        (void) zlink_set_option (source, ZLINK_OPT_LINGER, &zero,
                                 sizeof (zero));
    if (peer)
        (void) zlink_set_option (peer, ZLINK_OPT_LINGER, &zero,
                                 sizeof (zero));

    const bool owner_acquired =
      source_handle.socket
      && source_handle.socket->acquire_transport_pair_owner_progress () == 0;
    async_owner_transition_gate_t gate;
    std::atomic<bool> monitor_open_done (false);
    void *monitor = NULL;
    bool idle_stop_entered = false;
    bool monitor_acquire_entered = false;
    bool monitor_was_blocked_at_gate = false;

    std::thread monitor_opener;
    if (owner_acquired) {
        zlink::test_set_async_owner_transition_hook (
          &pause_async_owner_transition, &gate);
        source_handle.socket->release_transport_pair_owner_progress ();
        idle_stop_entered = wait_async_owner_transition (
          &gate, &async_owner_transition_gate_t::idle_stop_entered);
        if (idle_stop_entered) {
            monitor_opener = std::thread ([&] {
                zlink_socket_monitor_open_options_t options;
                memset (&options, 0, sizeof (options));
                options.events = ZLINK_EVENT_CONNECTION_READY;
                monitor = zlink_socket_monitor_open (source, &options);
                monitor_open_done.store (true, std::memory_order_release);
            });
            monitor_acquire_entered = wait_async_owner_transition (
              &gate,
              &async_owner_transition_gate_t::monitor_acquire_entered);
            monitor_was_blocked_at_gate =
              monitor_acquire_entered
              && !monitor_open_done.load (std::memory_order_acquire);
        }
    }

    {
        std::lock_guard<std::mutex> lock (gate.sync);
        gate.release_idle_stop = true;
        gate.changed.notify_all ();
    }
    if (monitor_opener.joinable ())
        monitor_opener.join ();
    zlink::test_set_async_owner_transition_hook (NULL, NULL);

    bool event_progressed_after_handoff = false;
    if (monitor && source && peer) {
        contract_socket_pair_t pair (source, peer);
        source_handle.socket->emit_inproc_connection_ready (pair.application[0]);
        const bool connected = pair.attached;
        const std::chrono::steady_clock::time_point deadline =
          std::chrono::steady_clock::now () + std::chrono::seconds (3);
        while (connected && std::chrono::steady_clock::now () < deadline) {
            zlink_socket_monitor_event_t event;
            memset (&event, 0, sizeof (event));
            const zlink_recv_result_t rc = zlink_socket_monitor_recv (
              monitor, &event, ZLINK_RECV_FLAGS_DONTWAIT);
            if (rc == ZLINK_RECV_OK
                && event.event == ZLINK_EVENT_CONNECTION_READY) {
                event_progressed_after_handoff = true;
                break;
            }
            msleep (1);
        }
    }

    const bool monitor_opened = monitor != NULL;
    int monitor_close_rc = ZLINK_CLOSE_OK;
    if (monitor)
        monitor_close_rc = zlink_monitor_close (&monitor);
    source_handle = socket_handle_t ();
    int peer_close_rc = ZLINK_CLOSE_OK;
    int source_close_rc = ZLINK_CLOSE_OK;
    int ctx_term_rc = 0;
    if (peer)
        peer_close_rc = zlink_close (peer);
    if (source)
        source_close_rc = zlink_close (source);
    if (ctx)
        ctx_term_rc = zlink_ctx_term (ctx);

    TEST_ASSERT_TRUE (owner_acquired);
    TEST_ASSERT_TRUE (idle_stop_entered);
    TEST_ASSERT_TRUE (monitor_acquire_entered);
    TEST_ASSERT_TRUE (monitor_was_blocked_at_gate);
    TEST_ASSERT_TRUE (monitor_opened);
    TEST_ASSERT_TRUE (event_progressed_after_handoff);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, monitor_close_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, peer_close_rc);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, source_close_rc);
    TEST_ASSERT_EQUAL_INT (0, ctx_term_rc);
}
namespace
{
struct pending_command_handoff_t
{
    zlink::socket_base_t *source;
    std::mutex sync;
    std::condition_variable changed;
    bool entered;
    command_sync_probe_t *probe;
};

void refill_mailbox_at_handoff (zlink::async_owner_transition_test_point_t point_, void *userdata_)
{
    if (point_ != zlink::async_owner_test_idle_stop_gate_held)
        return;
    pending_command_handoff_t &handoff = *static_cast<pending_command_handoff_t *> (userdata_);
    std::lock_guard<std::mutex> lock (handoff.sync);
    if (handoff.entered)
        return;
    {
        std::lock_guard<std::mutex> probe_lock (handoff.probe->sync);
        handoff.probe->observed = false;
    }
    // Publish once after the empty drain, while the retiring owner holds
    // its gate. No later public call may be needed to apply this command.
    zlink::command_t command = {};
    command.destination = handoff.source;
    command.type = zlink::command_t::request_completion;
    static_cast<zlink::mailbox_t *> (handoff.source->get_mailbox ())->send (command);
    handoff.entered = true;
    handoff.changed.notify_all ();
}

void check_command_owner_handoff (bool with_completion_poller_, bool unretained_ = false)
{
    void *ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (ctx);
    void *source = zlink_socket (ctx, ZLINK_SOCKET_PAIR);
    TEST_ASSERT_NOT_NULL (source);
    socket_handle_t source_handle = as_socket_handle (source);
    zlink::socket_base_t *const core = source_handle.socket;
    TEST_ASSERT_SUCCESS_ERRNO (unretained_ ? core->ensure_async_command_processing ()
                                           : core->acquire_transport_pair_owner_progress ());
    command_sync_probe_t pending_probe (static_cast<int> (zlink::command_t::request_completion));
    pending_command_handoff_t handoff = {core, {}, {}, false, &pending_probe};
    if (with_completion_poller_) {
        TEST_ASSERT_TRUE (core->acquire_completion_poller (&handoff));
    }
    core->test_set_receive_command_sync_probe_hook (&observe_command_sync_probe, &pending_probe);
    zlink::test_set_async_owner_transition_hook (&refill_mailbox_at_handoff, &handoff);
    if (unretained_)
        core->request_unowned_async_command_processing_stop ();
    else
        core->release_transport_pair_owner_progress ();
    bool entered;
    {
        std::unique_lock<std::mutex> lock (handoff.sync);
        entered = handoff.changed.wait_for (lock, std::chrono::seconds (3),
                                            [&] { return handoff.entered; });
    }
    const bool pending_command_drained = wait_for_command_sync_probe (&pending_probe);
    // Fence callback access before removing either test observer.
    zlink::session_termination_test_access_t::clear_async_owner_hook (core);
    core->test_set_receive_command_sync_probe_hook (NULL, NULL);
    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now () + std::chrono::seconds (3);
    bool still_active;
    do {
        still_active =
          zlink::session_termination_test_access_t::async_owner_active_after_turn (core);
        if (!still_active)
            break;
        std::this_thread::yield ();
    } while (std::chrono::steady_clock::now () < deadline);
    if (with_completion_poller_)
        core->release_completion_poller (&handoff);
    source_handle = socket_handle_t ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (source));
    std::promise<int> terminated;
    std::future<int> termination = terminated.get_future ();
    std::thread terminator ([ctx, signal = std::move (terminated)] () mutable {
        signal.set_value (zlink_ctx_term (ctx));
    });
    const bool ctx_term_completed =
      termination.wait_for (std::chrono::seconds (3)) == std::future_status::ready;
    if (ctx_term_completed)
        terminator.join ();
    else
        terminator.detach ();
    TEST_ASSERT_TRUE_MESSAGE (ctx_term_completed, "context termination did not complete");
    TEST_ASSERT_EQUAL_INT (0, termination.get ());
    TEST_ASSERT_TRUE (entered);
    TEST_ASSERT_FALSE (still_active);
    TEST_ASSERT_TRUE (pending_command_drained);
}
}

void test_unowned_async_owner_drains_command_before_idle_detach ()
{
    check_command_owner_handoff (false, true);
}

void test_unowned_command_handoff_preserves_pending_mailbox ()
{
    check_command_owner_handoff (false);
}

void test_completion_poller_does_not_retain_command_lease ()
{
    check_command_owner_handoff (true);
}

void test_transport_owner_start_waits_for_explicit_async_quiesce ()
{
    void *ctx = zlink_ctx_new ();
    void *source = ctx ? zlink_socket (ctx, ZLINK_SOCKET_PAIR) : NULL;
    socket_handle_t source_handle = source ? as_socket_handle (source)
                                           : socket_handle_t ();
    const int zero = 0;
    if (source)
        (void) zlink_set_option (source, ZLINK_OPT_LINGER, &zero,
                                 sizeof (zero));

    const bool initial_owner_started =
      source_handle.socket
      && source_handle.socket->ensure_async_command_processing (true) == 0;
    async_owner_transition_gate_t gate;
    int completion_owner_token = 0;
    bool completion_poller_acquired = false;
    int transport_acquire_rc = -1;
    int transport_acquire_errno = 0;
    std::atomic<bool> completion_acquire_done (false);
    std::atomic<bool> transport_acquire_done (false);
    bool explicit_stop_entered = false;
    int submit_budget_acquire_rc = -2;
    int submit_budget_acquire_errno = 0;
    std::chrono::milliseconds submit_budget_elapsed (0);
    bool submit_budget_waited_for_quiesce = false;
    bool transport_waiting_for_quiesce = false;
    bool transport_was_blocked_before_detach = false;

    std::thread completion_acquirer;
    std::thread transport_acquirer;
    if (initial_owner_started) {
        zlink::test_set_async_owner_transition_hook (
          &pause_async_owner_transition, &gate);
        completion_acquirer = std::thread ([&] {
            completion_poller_acquired =
              source_handle.socket->acquire_completion_poller (
                &completion_owner_token);
            completion_acquire_done.store (true, std::memory_order_release);
        });
        explicit_stop_entered = wait_async_owner_transition (
          &gate, &async_owner_transition_gate_t::explicit_stop_entered);
        if (explicit_stop_entered) {
            const std::chrono::steady_clock::time_point started =
              std::chrono::steady_clock::now ();
            submit_budget_acquire_rc =
              source_handle.socket
                ->acquire_transport_pair_owner_progress_for_submit (30);
            submit_budget_acquire_errno = errno;
            submit_budget_elapsed =
              std::chrono::duration_cast<std::chrono::milliseconds> (
                std::chrono::steady_clock::now () - started);
            if (submit_budget_acquire_rc == 0)
                source_handle.socket->release_transport_pair_owner_progress ();
            {
                std::lock_guard<std::mutex> lock (gate.sync);
                submit_budget_waited_for_quiesce =
                  gate.transport_acquire_waiting;
                gate.transport_acquire_waiting = false;
            }
            transport_acquirer = std::thread ([&] {
                transport_acquire_rc =
                  source_handle.socket->acquire_transport_pair_owner_progress ();
                transport_acquire_errno = errno;
                transport_acquire_done.store (true,
                                              std::memory_order_release);
            });
            transport_waiting_for_quiesce = wait_async_owner_transition (
              &gate,
              &async_owner_transition_gate_t::transport_acquire_waiting);
            transport_was_blocked_before_detach =
              transport_waiting_for_quiesce
              && !transport_acquire_done.load (std::memory_order_acquire);
        }
    }

    {
        std::lock_guard<std::mutex> lock (gate.sync);
        gate.release_explicit_stop = true;
        gate.changed.notify_all ();
    }
    if (completion_acquirer.joinable ())
        completion_acquirer.join ();
    if (transport_acquirer.joinable ())
        transport_acquirer.join ();
    zlink::test_set_async_owner_transition_hook (NULL, NULL);

    const bool completion_wait_finished =
      completion_acquire_done.load (std::memory_order_acquire);
    const bool transport_wait_finished =
      transport_acquire_done.load (std::memory_order_acquire);
    const bool replacement_owner_active =
      transport_acquire_rc == 0
      && zlink::session_termination_test_access_t::async_mailbox_active (
        source_handle.socket)
      && !zlink::session_termination_test_access_t::async_quiesce_pending (
        source_handle.socket);

    command_sync_probe_t completion_probe (
      static_cast<int> (zlink::command_t::request_completion));
    bool completion_probe_installed = false;
    bool command_progressed_after_handoff = false;
    if (replacement_owner_active) {
        source_handle.socket->test_set_receive_command_sync_probe_hook (
          &observe_command_sync_probe, &completion_probe);
        completion_probe_installed = true;
        zlink::session_termination_test_access_t::wait_async_started (
          source_handle.socket);
        source_handle.socket->acknowledge_request_completion_notification ();
        source_handle.socket->notify_request_completion ();
        command_progressed_after_handoff =
          wait_for_command_sync_probe (&completion_probe);
    }

    if (completion_probe_installed)
        source_handle.socket->test_set_receive_command_sync_probe_hook (NULL,
                                                                         NULL);
    if (transport_acquire_rc == 0)
        source_handle.socket->release_transport_pair_owner_progress ();
    if (completion_poller_acquired)
        source_handle.socket->release_completion_poller (
          &completion_owner_token);
    source_handle = socket_handle_t ();
    int source_close_rc = ZLINK_CLOSE_OK;
    int ctx_term_rc = 0;
    if (source)
        source_close_rc = zlink_close (source);
    if (ctx)
        ctx_term_rc = zlink_ctx_term (ctx);

    TEST_ASSERT_TRUE (initial_owner_started);
    TEST_ASSERT_TRUE (explicit_stop_entered);
    TEST_ASSERT_TRUE (submit_budget_waited_for_quiesce);
    TEST_ASSERT_EQUAL_INT (-1, submit_budget_acquire_rc);
    TEST_ASSERT_EQUAL_INT (EAGAIN, submit_budget_acquire_errno);
    TEST_ASSERT_GREATER_OR_EQUAL_INT64 (15,
                                        submit_budget_elapsed.count ());
    TEST_ASSERT_LESS_OR_EQUAL_INT64 (500,
                                     submit_budget_elapsed.count ());
    TEST_ASSERT_TRUE (transport_waiting_for_quiesce);
    TEST_ASSERT_TRUE (transport_was_blocked_before_detach);
    TEST_ASSERT_TRUE (completion_wait_finished);
    TEST_ASSERT_TRUE (completion_poller_acquired);
    TEST_ASSERT_TRUE (transport_wait_finished);
    TEST_ASSERT_EQUAL_INT_MESSAGE (0, transport_acquire_rc,
                                   strerror (transport_acquire_errno));
    TEST_ASSERT_TRUE (replacement_owner_active);
    TEST_ASSERT_TRUE (command_progressed_after_handoff);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, source_close_rc);
    TEST_ASSERT_EQUAL_INT (0, ctx_term_rc);
}

void test_socket_creation_rejects_invalid_mailbox ()
{
#if defined(ZLINK_TEST_UBSAN_VPTR)
    // With RLIMIT_NOFILE exhausted, UBSan's IsAccessibleMemoryRange fails at
    // pipe2() with EMFILE and reports a valid vptr as invalid while the failed
    // socket is destroyed (#4149). The case runs in non-UBSan builds.
    TEST_IGNORE_MESSAGE ("UBSan vptr check needs free descriptors; see #4149");
#elif defined(HAVE_FORK) && !defined(ZLINK_HAVE_WINDOWS)
    const pid_t child = fork ();
    TEST_ASSERT_TRUE_MESSAGE (child >= 0, "fork failed");
    if (child == 0) {
        alarm (30);
        _exit (create_socket_with_exhausted_nofile ());
    }

    int child_status = 0;
    pid_t waited;
    do {
        waited = waitpid (child, &child_status, 0);
    } while (waited == -1 && errno == EINTR);
    TEST_ASSERT_EQUAL_INT_MESSAGE (child, waited, "waitpid failed");

    char failure[128];
    if (WIFSIGNALED (child_status))
        snprintf (failure, sizeof (failure), "child terminated by signal %d",
                  WTERMSIG (child_status));
    else if (WIFEXITED (child_status))
        snprintf (failure, sizeof (failure), "child returned %d",
                  WEXITSTATUS (child_status));
    else
        snprintf (failure, sizeof (failure), "child status 0x%x", child_status);
    TEST_ASSERT_TRUE_MESSAGE (
      WIFEXITED (child_status) && WEXITSTATUS (child_status) == 0, failure);
#else
    TEST_IGNORE_MESSAGE ("RLIMIT_NOFILE regression test requires POSIX fork");
#endif
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
#define RUN_CTX_DESTROY_TEST(test_) \
    do { if (should_run_ctx_destroy_test (#test_)) RUN_TEST (test_); } while (false)
    RUN_CTX_DESTROY_TEST (test_pipe_lifetime_state_rejects_invalid_transitions);
    RUN_CTX_DESTROY_TEST (test_pipe_lifetime_state_assigns_one_delete_owner);
    RUN_CTX_DESTROY_TEST (test_ctx_term_rearms_reaper_when_last_socket_closes_during_restart);
    RUN_CTX_DESTROY_TEST (test_pending_inproc_disconnect_releases_socket_before_context_term);
    RUN_CTX_DESTROY_TEST (test_pending_inproc_close_after_shutdown_releases_socket);
    RUN_CTX_DESTROY_TEST (test_disconnect_during_bind_ends_only_the_connector_half);
    RUN_CTX_DESTROY_TEST (test_close_during_bind_ends_only_the_connector_half);
    RUN_CTX_DESTROY_TEST (test_engine_less_session_releases_socket_term_ack_with_pending_message);
    RUN_CTX_DESTROY_TEST (test_terminating_lane_cannot_complete_delayed_pair_admission);
    RUN_CTX_DESTROY_TEST (test_reciprocal_pipe_ack_is_queued_before_local_completion);
    RUN_CTX_DESTROY_TEST (test_concurrent_pipe_acks_detach_pair_once);
    RUN_CTX_DESTROY_TEST (test_retained_peer_snapshot_outlives_concurrent_pipe_acks);
    RUN_CTX_DESTROY_TEST (test_routing_id_snapshot_is_consistent_during_publication);
    RUN_CTX_DESTROY_TEST (test_session_decoder_queue_accounting_publication);
    RUN_CTX_DESTROY_TEST (test_monitor_owner_start_waits_for_idle_detach_linearization);
    RUN_CTX_DESTROY_TEST (test_unowned_async_owner_drains_command_before_idle_detach);
    RUN_CTX_DESTROY_TEST (test_unowned_command_handoff_preserves_pending_mailbox);
    RUN_CTX_DESTROY_TEST (test_completion_poller_does_not_retain_command_lease);
    RUN_CTX_DESTROY_TEST (test_transport_owner_start_waits_for_explicit_async_quiesce);
    RUN_CTX_DESTROY_TEST (test_socket_creation_rejects_invalid_mailbox);
#undef RUN_CTX_DESTROY_TEST
    return UNITY_END ();
}
