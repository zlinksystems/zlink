/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil_unity.hpp"
#include "api/socket/socket_api_internal.hpp"
#include "core/control_runtime.hpp"
#include "core/ctx.hpp"
#include "sockets/pair/pair.hpp"

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <new>
#include <thread>
#include <vector>

void setUp ()
{
}
void tearDown ()
{
    zlink::test_set_pair_xsend_gate_hook (NULL, NULL);
    zlink::test_set_monitor_enqueue_hook (NULL, NULL);
}

namespace
{
const std::chrono::seconds observation_timeout (2);

struct control_barrier_t
{
    explicit control_barrier_t (zlink::control_runtime_t *runtime_) :
        runtime (runtime_), done (false), id (0)
    {
        id = runtime->add_periodic_task (arrive, this, 0, true);
    }
    static void arrive (void *arg_)
    {
        control_barrier_t *self = static_cast<control_barrier_t *> (arg_);
        std::lock_guard<std::mutex> lock (self->mutex);
        self->done = true;
        self->changed.notify_all ();
    }
    bool wait ()
    {
        bool observed;
        {
            std::unique_lock<std::mutex> lock (mutex);
            observed = changed.wait_for (lock, observation_timeout, [this] { return done; });
        }
        runtime->remove_task (id);
        return id != 0 && observed;
    }
    zlink::control_runtime_t *runtime;
    std::mutex mutex;
    std::condition_variable changed;
    bool done;
    uint64_t id;
};

struct send_gate_t
{
    explicit send_gate_t (bool throw_first_ = false) :
        calls (0), released (false), throw_first (throw_first_)
    {
        zlink::test_set_pair_xsend_gate_hook (on_send, this);
    }
    static void on_send (void *arg_)
    {
        send_gate_t *self = static_cast<send_gate_t *> (arg_);
        std::unique_lock<std::mutex> lock (self->mutex);
        ++self->calls;
        self->changed.notify_all ();
        if (self->calls != 1)
            return;
        self->changed.wait (lock, [self] { return self->released; });
        if (self->throw_first)
            throw std::bad_alloc ();
    }
    bool wait ()
    {
        std::unique_lock<std::mutex> lock (mutex);
        return changed.wait_for (lock, observation_timeout, [this] { return calls != 0; });
    }
    void release ()
    {
        std::lock_guard<std::mutex> lock (mutex);
        released = true;
        changed.notify_all ();
    }
    unsigned count ()
    {
        std::lock_guard<std::mutex> lock (mutex);
        return calls;
    }
    void uninstall () { zlink::test_set_pair_xsend_gate_hook (NULL, NULL); }
    std::mutex mutex;
    std::condition_variable changed;
    unsigned calls;
    bool released;
    bool throw_first;
};

struct monitor_fixture_t
{
    explicit monitor_fixture_t (uint64_t hwm_ = 0,
                                zlink_socket_monitor_event_mask_t events_ = ZLINK_EVENT_LISTENING) :
        context (zlink_ctx_new ()),
        source (NULL),
        monitor (NULL),
        core (NULL),
        runtime (NULL),
        task_id (0),
        configured (false)
    {
        if (!context)
            return;
        source = zlink_socket (context, ZLINK_SOCKET_DEALER);
        if (!source)
            return;
        core = as_socket_handle (source).socket;
        const int zero = 0;
        if (zlink_set_option (source, ZLINK_OPT_LINGER, &zero, sizeof (zero)) != 0)
            return;
        zlink_socket_monitor_open_options_t options = {};
        options.events = events_;
        options.monitor_hwm_bytes = hwm_;
        monitor = zlink_socket_monitor_open (source, &options);
        if (!monitor)
            return;
        const int receive_timeout = 1000;
        if (zlink_set_option (monitor, ZLINK_OPT_RCVTIMEO, &receive_timeout,
                              sizeof (receive_timeout))
            != 0)
            return;
        runtime = static_cast<zlink::ctx_t *> (context)->control_runtime_if_started ();
        zlink::socket_monitor_runtime_t &worker = core->test_monitor_worker ();
        zlink::scoped_lock_t lock (worker.queue_sync);
        task_id = worker.task_id;
        configured = runtime != NULL && task_id != 0;
    }
    void emit (const char *address_)
    {
        core->event_listening (zlink::make_unconnected_bind_endpoint_pair (address_),
                               zlink::retired_fd);
    }
    bool receive (const char *address_)
    {
        zlink_monitor_event_t event = {};
        return zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_NONE) == ZLINK_RECV_OK
               && event.event == ZLINK_EVENT_LISTENING && strcmp (address_, event.local_addr) == 0;
    }
    bool receive_kind (uint64_t kind_, uint64_t *value_)
    {
        zlink_monitor_event_t event = {};
        if (zlink_socket_monitor_recv (monitor, &event, ZLINK_RECV_FLAGS_NONE) != ZLINK_RECV_OK)
            return false;
        *value_ = event.value;
        return event.event == kind_;
    }
    bool barrier ()
    {
        control_barrier_t barrier (runtime);
        return barrier.wait ();
    }
    bool close ()
    {
        bool result = true;
        if (monitor)
            result = zlink_monitor_close (&monitor) == ZLINK_CLOSE_OK && result;
        if (source) {
            result = zlink_close (source) == ZLINK_CLOSE_OK && result;
            source = NULL;
        }
        if (context) {
            result = zlink_ctx_term (context) == ZLINK_CLOSE_OK && result;
            context = NULL;
        }
        return result;
    }
    void *context;
    void *source;
    void *monitor;
    zlink::socket_base_t *core;
    zlink::control_runtime_t *runtime;
    uint64_t task_id;
    bool configured;
};

bool wait_for_retirement (zlink::control_runtime_t *runtime_, uint64_t task_id_)
{
    const auto deadline = std::chrono::steady_clock::now () + observation_timeout;
    while (runtime_->test_task_exists (task_id_)) {
        if (std::chrono::steady_clock::now () >= deadline)
            return false;
        std::this_thread::yield ();
    }
    return true;
}
}

void test_monitor_idle_task_is_parked ()
{
    monitor_fixture_t fixture;
    TEST_ASSERT_TRUE (fixture.configured);
    const bool barrier = fixture.barrier ();
    const bool exists = fixture.runtime->test_task_exists (fixture.task_id);
    const bool scheduled = fixture.runtime->test_task_scheduled (fixture.task_id);
    const bool closed = fixture.close ();
    TEST_ASSERT_TRUE (barrier);
    TEST_ASSERT_TRUE (exists);
    TEST_ASSERT_FALSE_MESSAGE (scheduled, "idle monitor retained a periodic schedule");
    TEST_ASSERT_TRUE (closed);
}

void test_monitor_enqueue_wakes_and_delivers ()
{
    monitor_fixture_t fixture;
    TEST_ASSERT_TRUE (fixture.configured);
    fixture.emit ("inproc://wake-one");
    const bool received = fixture.receive ("inproc://wake-one");
    const bool barrier = fixture.barrier ();
    const bool scheduled = fixture.runtime->test_task_scheduled (fixture.task_id);
    const bool closed = fixture.close ();
    TEST_ASSERT_TRUE_MESSAGE (received, "admitted event did not wake the idle monitor task");
    TEST_ASSERT_TRUE (barrier);
    TEST_ASSERT_FALSE (scheduled);
    TEST_ASSERT_TRUE (closed);
}

void test_monitor_preserved_event_retries_without_new_enqueue ()
{
    monitor_fixture_t fixture (1);
    TEST_ASSERT_TRUE (fixture.configured);
    fixture.emit ("inproc://full-first");
    zlink_pollitem_t readable = {fixture.monitor, 0, ZLINK_POLLIN, 0};
    const bool first_readable =
      zlink_poll (&readable, 1, 1000, NULL) > 0 && (readable.revents & ZLINK_POLLIN) != 0;
    const bool first_delivered = fixture.barrier ();
    send_gate_t gate;
    fixture.emit ("inproc://full-second");
    const bool attempted = gate.wait ();
    // Queue this barrier before the blocked send can reserve its retry. Its
    // completion observes the failed attempt with the PAIR still full.
    control_barrier_t failed_send (fixture.runtime);
    gate.release ();
    const bool failed_attempt_finished = failed_send.wait ();
    size_t pending;
    {
        zlink::socket_monitor_runtime_t &worker = fixture.core->test_monitor_worker ();
        zlink::scoped_lock_t lock (worker.queue_sync);
        pending = worker.queue.size ();
    }
    const bool first_received = fixture.receive ("inproc://full-first");
    const bool second_received = fixture.receive ("inproc://full-second");
    const bool final_barrier = fixture.barrier ();
    gate.uninstall ();
    const bool closed = fixture.close ();
    TEST_ASSERT_TRUE (first_readable);
    TEST_ASSERT_TRUE (first_delivered);
    TEST_ASSERT_TRUE (attempted);
    TEST_ASSERT_TRUE (failed_attempt_finished);
    TEST_ASSERT_EQUAL_UINT (1, pending);
    TEST_ASSERT_TRUE (first_received);
    TEST_ASSERT_TRUE_MESSAGE (
      second_received, "preserved event stalled after consumer recovered without new enqueue");
    TEST_ASSERT_TRUE (final_barrier);
    TEST_ASSERT_TRUE (closed);
}

void test_monitor_callback_bad_alloc_preserves_event ()
{
    monitor_fixture_t fixture;
    TEST_ASSERT_TRUE (fixture.configured);
    send_gate_t gate (true);
    fixture.emit ("inproc://allocation-retry");
    const bool attempted = gate.wait ();
    gate.release ();
    const bool received = fixture.receive ("inproc://allocation-retry");
    const bool barrier = fixture.barrier ();
    const unsigned attempts = gate.count ();
    gate.uninstall ();
    const bool closed = fixture.close ();
    TEST_ASSERT_TRUE (attempted);
    TEST_ASSERT_TRUE_MESSAGE (received, "callback allocation failure stranded an admitted record");
    TEST_ASSERT_TRUE (barrier);
    TEST_ASSERT_GREATER_OR_EQUAL_UINT (2, attempts);
    TEST_ASSERT_TRUE (closed);
}

void test_monitor_enqueue_during_callback_keeps_reschedule ()
{
    monitor_fixture_t fixture;
    TEST_ASSERT_TRUE (fixture.configured);
    send_gate_t gate;
    fixture.emit ("inproc://active-first");
    const bool attempted = gate.wait ();
    fixture.emit ("inproc://active-second");
    const bool rescheduled = fixture.runtime->test_task_scheduled (fixture.task_id);
    gate.release ();
    const bool first_received = fixture.receive ("inproc://active-first");
    const bool second_received = fixture.receive ("inproc://active-second");
    const bool barrier = fixture.barrier ();
    const bool parked = !fixture.runtime->test_task_scheduled (fixture.task_id);
    gate.uninstall ();
    const bool closed = fixture.close ();
    TEST_ASSERT_TRUE (attempted);
    TEST_ASSERT_TRUE_MESSAGE (rescheduled, "enqueue during callback lost its next execution");
    TEST_ASSERT_TRUE (first_received);
    TEST_ASSERT_TRUE (second_received);
    TEST_ASSERT_TRUE (barrier);
    TEST_ASSERT_TRUE (parked);
    TEST_ASSERT_TRUE (closed);
}

namespace
{
enum close_kind_t
{
    close_monitor,
    close_source,
    shutdown_context,
    terminate_context
};

void run_close_during_callback (close_kind_t kind_)
{
    monitor_fixture_t fixture;
    TEST_ASSERT_TRUE (fixture.configured);
    send_gate_t gate;
    fixture.emit ("inproc://close-active");
    const bool attempted = gate.wait ();
    fixture.emit ("inproc://close-pending");
    zlink_close_result_t result = ZLINK_CLOSE_INVALID_HANDLE;
    std::thread closer ([&] {
        if (kind_ == close_monitor)
            result = zlink_monitor_close (&fixture.monitor);
        else if (kind_ == close_source)
            result = zlink_close (fixture.source);
        else if (kind_ == shutdown_context)
            result = zlink_ctx_shutdown (fixture.context);
        else
            result = zlink_ctx_term (fixture.context);
    });
    const bool retired = wait_for_retirement (fixture.runtime, fixture.task_id);
    bool queue_lock_available = false;
    bool monitor_lock_available = false;
    bool retired_admission_rejected = false;
    if (retired && attempted) {
        zlink::socket_monitor_runtime_t &worker = fixture.core->test_monitor_worker ();
        queue_lock_available = worker.queue_sync.try_lock ();
        if (queue_lock_available)
            worker.queue_sync.unlock ();
        monitor_lock_available = worker.sync.try_lock ();
        if (monitor_lock_available)
            worker.sync.unlock ();
        if (queue_lock_available && monitor_lock_available) {
            size_t before;
            {
                zlink::scoped_lock_t lock (worker.queue_sync);
                before = worker.queue.size ();
            }
            zlink::socket_monitor_event_record_t late;
            worker.enqueue_worker_event (late, fixture.runtime);
            zlink::scoped_lock_t lock (worker.queue_sync);
            retired_admission_rejected =
              worker.queue_stop && worker.task_id == 0 && worker.queue.size () == before;
        }
    }
    gate.release ();
    if (kind_ == terminate_context) {
        // Term owns context destruction but still needs the caller to close
        // both public handles after it has stopped the monitor worker.
        if (fixture.monitor)
            zlink_monitor_close (&fixture.monitor);
        zlink_close (fixture.source);
        fixture.source = NULL;
    }
    closer.join ();
    gate.uninstall ();
    if (kind_ == close_source)
        fixture.source = NULL;
    if (kind_ == terminate_context)
        fixture.context = NULL;
    const bool closed = fixture.close ();
    TEST_ASSERT_TRUE (attempted);
    TEST_ASSERT_TRUE_MESSAGE (retired, "close did not retire the active monitor task");
    TEST_ASSERT_TRUE_MESSAGE (queue_lock_available, "callback join retained queue_sync");
    TEST_ASSERT_TRUE_MESSAGE (monitor_lock_available, "callback join retained monitor.sync");
    TEST_ASSERT_TRUE_MESSAGE (retired_admission_rejected,
                              "admission after retirement posted work to a retired task");
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, result);
    TEST_ASSERT_TRUE (closed);
}
}

void test_monitor_close_joins_active_callback ()
{
    run_close_during_callback (close_monitor);
}
void test_monitor_source_close_joins_active_callback ()
{
    run_close_during_callback (close_source);
}
void test_monitor_context_shutdown_joins_active_callback ()
{
    run_close_during_callback (shutdown_context);
}
void test_monitor_context_term_joins_active_callback ()
{
    run_close_during_callback (terminate_context);
}

namespace
{
// Stops the first producer right before its event enters the queue. Later
// producers pass.
struct enqueue_gate_t
{
    enqueue_gate_t () : arrivals (0), released (false)
    {
        zlink::test_set_monitor_enqueue_hook (on_enqueue, this);
    }
    ~enqueue_gate_t () { zlink::test_set_monitor_enqueue_hook (NULL, NULL); }
    static void on_enqueue (void *arg_)
    {
        enqueue_gate_t *self = static_cast<enqueue_gate_t *> (arg_);
        std::unique_lock<std::mutex> lock (self->mutex);
        if (++self->arrivals != 1)
            return;
        self->changed.notify_all ();
        self->changed.wait (lock, [self] { return self->released; });
    }
    bool wait ()
    {
        std::unique_lock<std::mutex> lock (mutex);
        return changed.wait_for (lock, observation_timeout, [this] { return arrivals != 0; });
    }
    void release ()
    {
        std::lock_guard<std::mutex> lock (mutex);
        released = true;
        changed.notify_all ();
    }
    std::mutex mutex;
    std::condition_variable changed;
    unsigned arrivals;
    bool released;
};

// A holder that keeps the lock fails every attempt; a passing one does not.
bool monitor_lock_is_free (zlink::socket_monitor_runtime_t &worker_)
{
    for (int attempt = 0; attempt != 1000; ++attempt) {
        if (worker_.sync.try_lock ()) {
            worker_.sync.unlock ();
            return true;
        }
        std::this_thread::sleep_for (std::chrono::microseconds (100));
    }
    return false;
}

// Changes the ready state twice. The first change is counted and its event is
// not queued yet when the second change starts. If the second change can be
// counted in that gap, it also gets its event into the queue first.
template <typename First, typename Second>
bool change_twice (monitor_fixture_t &fixture_, First first_, Second second_)
{
    enqueue_gate_t gate;
    std::thread first (first_);
    const bool arrived = gate.wait ();
    const bool gap = arrived && monitor_lock_is_free (fixture_.core->test_monitor_worker ());
    std::thread second (second_);
    if (gap)
        second.join ();
    gate.release ();
    first.join ();
    if (!gap)
        second.join ();
    return arrived;
}

zlink::endpoint_uri_pair_t ready_peer (const char *remote_)
{
    return zlink::endpoint_uri_pair_t ("tcp://local", remote_, zlink::endpoint_type_bind);
}

const zlink_socket_monitor_event_mask_t connection_events =
  ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
}

void test_monitor_simultaneous_disconnects_end_with_ready_count_zero ()
{
    monitor_fixture_t fixture (0, connection_events);
    TEST_ASSERT_TRUE (fixture.configured);
    zlink::socket_base_t *core = fixture.core;
    const zlink::endpoint_uri_pair_t one = ready_peer ("tcp://one");
    const zlink::endpoint_uri_pair_t two = ready_peer ("tcp://two");
    core->event_connection_ready_changed (one, NULL, 0);
    core->event_connection_ready_changed (two, NULL, 0);
    uint64_t up[2] = {0, 0};
    const bool connected = fixture.receive_kind (ZLINK_EVENT_CONNECTION_READY, &up[0])
                           && fixture.receive_kind (ZLINK_EVENT_CONNECTION_READY, &up[1]);
    const bool arrived =
      change_twice (fixture, [&] { core->event_disconnected (one, 0, NULL, 0); },
                    [&] { core->event_disconnected (two, 0, NULL, 0); });
    uint64_t reason = 0;
    uint64_t down[2] = {99, 99};
    bool ordered = true;
    for (int i = 0; i != 2; ++i) {
        ordered = fixture.receive_kind (ZLINK_EVENT_DISCONNECTED, &reason) && ordered;
        ordered = fixture.receive_kind (ZLINK_EVENT_CONNECTION_READY, &down[i]) && ordered;
    }
    const uint32_t remaining = core->test_monitor_ready_count ();
    const bool closed = fixture.close ();
    TEST_ASSERT_TRUE (connected);
    TEST_ASSERT_EQUAL_UINT64 (2, up[1]);
    TEST_ASSERT_TRUE (arrived);
    TEST_ASSERT_TRUE_MESSAGE (ordered, "a disconnect must precede its own ready count");
    TEST_ASSERT_EQUAL_UINT32 (0, remaining);
    TEST_ASSERT_EQUAL_UINT64 (1, down[0]);
    TEST_ASSERT_EQUAL_UINT64_MESSAGE (0, down[1], "the last ready count is stale");
    TEST_ASSERT_TRUE (closed);
}

void test_monitor_disconnect_during_new_connection_keeps_count_order ()
{
    monitor_fixture_t fixture (0, connection_events);
    TEST_ASSERT_TRUE (fixture.configured);
    zlink::socket_base_t *core = fixture.core;
    const zlink::endpoint_uri_pair_t one = ready_peer ("tcp://one");
    const zlink::endpoint_uri_pair_t two = ready_peer ("tcp://two");
    core->event_connection_ready_changed (one, NULL, 0);
    uint64_t up = 0;
    const bool connected = fixture.receive_kind (ZLINK_EVENT_CONNECTION_READY, &up);
    const bool arrived =
      change_twice (fixture, [&] { core->event_connection_ready_changed (two, NULL, 0); },
                    [&] { core->event_disconnected (one, 0, NULL, 0); });
    uint64_t reason = 0;
    uint64_t second_up = 99;
    uint64_t down = 99;
    const bool ordered = fixture.receive_kind (ZLINK_EVENT_CONNECTION_READY, &second_up)
                         && fixture.receive_kind (ZLINK_EVENT_DISCONNECTED, &reason)
                         && fixture.receive_kind (ZLINK_EVENT_CONNECTION_READY, &down);
    const uint32_t remaining = core->test_monitor_ready_count ();
    const bool closed = fixture.close ();
    TEST_ASSERT_TRUE (connected);
    TEST_ASSERT_TRUE (arrived);
    TEST_ASSERT_TRUE_MESSAGE (ordered, "events left the order of the state changes");
    TEST_ASSERT_EQUAL_UINT64 (2, second_up);
    TEST_ASSERT_EQUAL_UINT32 (1, remaining);
    TEST_ASSERT_EQUAL_UINT64_MESSAGE (1, down, "the last ready count is stale");
    TEST_ASSERT_TRUE (closed);
}

// A local disconnect reports the new count when its pipe is released, not
// through a DISCONNECTED event.
void test_monitor_pipe_release_during_new_connection_keeps_count_order ()
{
    monitor_fixture_t fixture (0, ZLINK_EVENT_CONNECTION_READY);
    TEST_ASSERT_TRUE (fixture.configured);
    zlink::socket_base_t *core = fixture.core;
    const char *endpoint = "inproc://ready-count-release";
    void *peer = zlink_socket (fixture.context, ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (peer);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (peer, endpoint));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (fixture.source, endpoint));
    uint64_t up = 0;
    const bool connected = fixture.receive_kind (ZLINK_EVENT_CONNECTION_READY, &up);
    const zlink::endpoint_uri_pair_t other = ready_peer ("tcp://other");
    int disconnected = -1;
    const bool arrived =
      change_twice (fixture, [&] { disconnected = zlink_disconnect (fixture.source, endpoint); },
                    [&] { core->event_connection_ready_changed (other, NULL, 0); });
    uint64_t down = 99;
    uint64_t second_up = 99;
    const bool ordered = fixture.receive_kind (ZLINK_EVENT_CONNECTION_READY, &down)
                         && fixture.receive_kind (ZLINK_EVENT_CONNECTION_READY, &second_up);
    const uint32_t remaining = core->test_monitor_ready_count ();
    const int peer_closed = zlink_close (peer);
    const bool closed = fixture.close ();
    TEST_ASSERT_TRUE (connected);
    TEST_ASSERT_EQUAL_UINT64 (1, up);
    TEST_ASSERT_EQUAL_INT (0, disconnected);
    TEST_ASSERT_TRUE_MESSAGE (arrived, "the released pipe reported no ready count");
    TEST_ASSERT_TRUE (ordered);
    TEST_ASSERT_EQUAL_UINT32 (1, remaining);
    TEST_ASSERT_EQUAL_UINT64 (0, down);
    TEST_ASSERT_EQUAL_UINT64_MESSAGE (1, second_up, "the last ready count is stale");
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, peer_closed);
    TEST_ASSERT_TRUE (closed);
}

namespace
{
// Real connections end while a reliable monitor has no room and no reader, so
// the I/O thread that reports them waits. Closing must still finish.
void run_stop_with_full_reliable_monitor (bool shutdown_first_)
{
    const std::chrono::seconds deadline (10);
    const size_t peer_count = 4;
    monitor_fixture_t fixture (1, ZLINK_EVENT_CONNECTION_READY);
    TEST_ASSERT_TRUE (fixture.configured);
    zlink::socket_monitor_runtime_t &worker = fixture.core->test_monitor_worker ();
    char endpoint[MAX_SOCKET_STRING];
    bind_loopback_ipv4 (fixture.source, endpoint, sizeof (endpoint));

    void *peer_context = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (peer_context);
    std::vector<void *> peers;
    const int zero = 0;
    for (size_t i = 0; i != peer_count; ++i) {
        void *peer = zlink_socket (peer_context, ZLINK_SOCKET_DEALER);
        TEST_ASSERT_NOT_NULL (peer);
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_set_option (peer, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (peer, endpoint));
        uint64_t count = 0;
        TEST_ASSERT_TRUE (fixture.receive_kind (ZLINK_EVENT_CONNECTION_READY, &count));
        TEST_ASSERT_EQUAL_UINT64 (i + 1, count);
        peers.push_back (peer);
    }

    worker.lossy.store (false, std::memory_order_release);
    for (size_t i = 0; i != peers.size (); ++i)
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (peers[i]));
    // The monitor socket takes one event and the queue budget one more. The
    // third report has to wait.
    const auto full_by = std::chrono::steady_clock::now () + deadline;
    while (fixture.core->test_monitor_ready_count () > peer_count - 3
           && std::chrono::steady_clock::now () < full_by)
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    const uint32_t remaining = fixture.core->test_monitor_ready_count ();
    bool full = false;
    {
        zlink::scoped_lock_t lock (worker.queue_sync);
        full = worker.queue_accounted_bytes >= worker.queue_hwm_bytes;
    }
    const bool lock_is_free = monitor_lock_is_free (worker);

    std::mutex mutex;
    std::condition_variable changed;
    bool finished = false;
    bool closed = false;
    int shutdown_result = 0;
    std::thread closer ([&] {
        if (shutdown_first_)
            shutdown_result = zlink_ctx_shutdown (fixture.context);
        zlink_close (fixture.source);
        fixture.source = NULL;
        const bool result = fixture.close ();
        std::lock_guard<std::mutex> lock (mutex);
        closed = result;
        finished = true;
        changed.notify_all ();
    });
    bool finished_in_time;
    {
        std::unique_lock<std::mutex> lock (mutex);
        finished_in_time = changed.wait_for (lock, deadline, [&] { return finished; });
    }
    if (!finished_in_time) {
        // Let the waiting producer go, so that the failure can be reported.
        zlink::scoped_lock_t lock (worker.queue_sync);
        worker.lossy.store (true, std::memory_order_release);
        worker.queue_cv.broadcast ();
    }
    closer.join ();
    const int peer_context_closed = zlink_ctx_term (peer_context);
    TEST_ASSERT_LESS_OR_EQUAL_UINT32 (peer_count - 3, remaining);
    TEST_ASSERT_TRUE (full);
    TEST_ASSERT_TRUE_MESSAGE (lock_is_free, "a waiting producer kept monitor.sync");
    TEST_ASSERT_TRUE_MESSAGE (finished_in_time, "closing waited for a full monitor queue");
    TEST_ASSERT_EQUAL_INT (0, shutdown_result);
    TEST_ASSERT_TRUE (closed);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, peer_context_closed);
}
}

void test_monitor_full_reliable_queue_does_not_block_source_close ()
{
    run_stop_with_full_reliable_monitor (false);
}
void test_monitor_full_reliable_queue_does_not_block_context_shutdown ()
{
    run_stop_with_full_reliable_monitor (true);
}

int main ()
{
    setup_test_environment ();
    const char *selected = getenv ("ZLINK_TEST_CASE");
    unsigned executed = 0;
#define RUN_MONITOR_CASE(FN)                                                                       \
    do {                                                                                           \
        if (!selected || strcmp (selected, #FN) == 0) {                                            \
            ++executed;                                                                            \
            RUN_TEST (FN);                                                                         \
        }                                                                                          \
    } while (false)
    UNITY_BEGIN ();
    RUN_MONITOR_CASE (test_monitor_idle_task_is_parked);
    RUN_MONITOR_CASE (test_monitor_enqueue_wakes_and_delivers);
    RUN_MONITOR_CASE (test_monitor_preserved_event_retries_without_new_enqueue);
    RUN_MONITOR_CASE (test_monitor_callback_bad_alloc_preserves_event);
    RUN_MONITOR_CASE (test_monitor_enqueue_during_callback_keeps_reschedule);
    RUN_MONITOR_CASE (test_monitor_close_joins_active_callback);
    RUN_MONITOR_CASE (test_monitor_source_close_joins_active_callback);
    RUN_MONITOR_CASE (test_monitor_context_shutdown_joins_active_callback);
    RUN_MONITOR_CASE (test_monitor_context_term_joins_active_callback);
    RUN_MONITOR_CASE (test_monitor_simultaneous_disconnects_end_with_ready_count_zero);
    RUN_MONITOR_CASE (test_monitor_disconnect_during_new_connection_keeps_count_order);
    RUN_MONITOR_CASE (test_monitor_pipe_release_during_new_connection_keeps_count_order);
    RUN_MONITOR_CASE (test_monitor_full_reliable_queue_does_not_block_source_close);
    RUN_MONITOR_CASE (test_monitor_full_reliable_queue_does_not_block_context_shutdown);
    const int result = UNITY_END ();
    return executed != 0 ? result : 2;
}
