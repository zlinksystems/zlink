/* SPDX-License-Identifier: MPL-2.0 */
#include "support.hpp"
#include "allocation_counter.hpp"
#include <Runtime/Eventing/poller_socket_cache.hpp>

#include <zlink.h>

#include <atomic>
#include <functional>
#include <future>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>
#include <stdexcept>
#include <algorithm>
#include <utility>
#include <unistd.h>

namespace
{
#define CHECK(condition_)                                                                          \
    do {                                                                                           \
        if (!(condition_)) {                                                                       \
            std::fprintf (stderr, "%s:%d: %s\n", __FILE__, __LINE__, #condition_);                 \
            std::exit (1);                                                                         \
        }                                                                                          \
    } while (false)

// A native hook must fail the test if its peer never reaches the rendezvous.
struct test_signal_t
{
    std::promise<void> promise;
    std::future<void> future = promise.get_future ();

    void signal () { promise.set_value (); }
    void await ()
    {
        CHECK (future.wait_for (std::chrono::seconds (5)) == std::future_status::ready);
    }
};
}

extern "C" zlink_config_result_t __real_zlink_poller_add_fd (void *, zlink_fd_t, void *, short);
extern "C" zlink_close_result_t __real_zlink_poller_destroy (void **);
static std::atomic_int native_adds{}, native_waits{}, native_sizes{};
static std::atomic_int paused_fd{-1}, destroys{};
static test_signal_t added, publish, converted, resume_wait;
static std::atomic_bool pause_wait{};
static std::function<void ()> before_add, after_add, before_destroy, before_wait, after_remove;
static std::function<void ()> after_size, before_socket_close;
static bool skip_receive = false;

// Observe the first yield of a specific caller while its peer is held in a hook.
static thread_local test_signal_t *on_yield;
extern "C" int __real_sched_yield ();
extern "C" int __wrap_sched_yield ()
{
    if (auto *signal = std::exchange (on_yield, nullptr))
        signal->signal ();
    return __real_sched_yield ();
}

static thread_local int transfers, releases;
extern "C" void __real__ZN5zlink6detail18completion_owner_t18transfer_to_publicEPKv (
  zlink::detail::completion_owner_t *, const void *);
extern "C" void __wrap__ZN5zlink6detail18completion_owner_t18transfer_to_publicEPKv (
  zlink::detail::completion_owner_t *owner, const void *key)
{
    ++transfers;
    __real__ZN5zlink6detail18completion_owner_t18transfer_to_publicEPKv (owner, key);
}
extern "C" void __real__ZN5zlink6detail18completion_owner_t14release_publicEPKv (
  zlink::detail::completion_owner_t *, const void *) noexcept;
extern "C" void __wrap__ZN5zlink6detail18completion_owner_t14release_publicEPKv (
  zlink::detail::completion_owner_t *owner, const void *key) noexcept
{
    ++releases;
    __real__ZN5zlink6detail18completion_owner_t14release_publicEPKv (owner, key);
}

extern "C" zlink_config_result_t __real_zlink_poller_remove (void *, void *);
extern "C" zlink_config_result_t __wrap_zlink_poller_remove (void *poller, void *socket)
{
    const auto rc = __real_zlink_poller_remove (poller, socket);
    if (after_remove)
        after_remove ();
    return rc;
}

extern "C" zlink_config_result_t
__wrap_zlink_poller_add_fd (void *poller, zlink_fd_t fd, void *data, short events)
{
    ++native_adds;
    if (before_add)
        before_add ();
    const auto rc = __real_zlink_poller_add_fd (poller, fd, data, events);
    if (after_add)
        after_add ();
    if (fd == paused_fd) {
        added.signal ();
        publish.await ();
    }
    return rc;
}

extern "C" zlink_close_result_t __wrap_zlink_poller_destroy (void **handle)
{
    ++destroys;
    if (before_destroy)
        before_destroy ();
    return __real_zlink_poller_destroy (handle);
}

extern "C" int __real_zlink_poller_size (void *, zlink_config_result_t *);
extern "C" int __wrap_zlink_poller_size (void *poller, zlink_config_result_t *error)
{
    ++native_sizes;
    const int result = __real_zlink_poller_size (poller, error);
    if (after_size)
        after_size ();
    return result;
}

extern "C" void *__real_zlink_ctx_new ();

extern "C" zlink_recv_result_t
__real_zlink_completion_recv (void *, zlink_completion_t *, zlink_recv_flags_t);

extern "C" zlink_config_result_t __real_zlink_socket_connection_attempts_snapshot (
  void *, zlink_connection_attempt_t *, size_t, size_t *, char *, size_t, size_t *);

extern "C" int
__real_zlink_poller_wait (void *, zlink_poller_event_t *, int, long, zlink_config_result_t *);

namespace
{
std::atomic_bool inject_wait_error{false};

template <typename Action> bool has_config_result (Action &&action_, zlink::config_result_t result_)
{
    try {
        action_ ();
    }
    catch (const zlink::config_error_t &error_) {
        return error_.result () == result_;
    }
    return false;
}

void test_close_before_native_call (bool waiting)
{
    zlink::poller_t poller;
    int fd[2];
    CHECK (pipe (fd) == 0);
    const int before = destroys;
    auto &hook = waiting ? before_wait : before_add;
    test_signal_t entered;
    std::atomic_int remaining{waiting ? 1 : 2};
    std::promise<void> proceed;
    const auto proceed_future = proceed.get_future ().share ();
    hook = [&] {
        if (--remaining == 0)
            entered.signal ();
        CHECK (proceed_future.wait_for (std::chrono::seconds (5)) == std::future_status::ready);
        CHECK (destroys == before);
    };
    const auto add = [&] (int index) {
        poller.add_fd (fd[index], zlink::poll_event_flag_t::pollin, index);
    };
    std::thread first ([&] {
        if (waiting) {
            zlink::poll_event_t event;
            CHECK (poller.wait (&event, 1, std::chrono::milliseconds (0)) == 0);
        } else
            add (0);
    });
    std::thread second;
    if (!waiting)
        second = std::thread (add, 1);
    entered.await ();
    // Keep the size observation strictly before wait enters Core. The
    // active-wait test separately requires a real native Busy result.
    test_signal_t probed, finished;
    const auto observer = std::this_thread::get_id ();
    if (waiting)
        after_size = [&] {
            if (std::this_thread::get_id () != observer) {
                probed.signal ();
                finished.await ();
            }
        };
    std::atomic_bool returned{};
    std::thread closer ([&] {
        if (!waiting)
            on_yield = &probed;
        try {
            poller.close ();
        }
        catch (const zlink::close_error_t &failure) {
            std::fprintf (stderr, "close errno=%d native destroys=%d\n", failure.internal_errno (),
                          destroys.load () - before);
            CHECK (false);
        }
        returned = true;
    });
    probed.await ();
    CHECK (!returned && destroys == before);
    const int prior_sizes = native_sizes;
    CHECK (poller.valid () && poller.size () == 0 && native_sizes == prior_sizes + 1);
    proceed.set_value ();
    first.join ();
    if (second.joinable ())
        second.join ();
    finished.signal ();
    closer.join ();
    after_size = {};
    hook = {};
    CHECK (destroys == before + 1 && !poller.valid ());
    const int adds = native_adds, waits = native_waits, sizes = native_sizes;
    zlink::poll_event_t event;
    CHECK (
      has_config_result ([&] { (void) poller.size (); }, zlink::config_result_t::invalid_handle));
    CHECK (has_config_result ([&] { add (0); }, zlink::config_result_t::invalid_handle));
    CHECK (
      has_config_result ([&] { (void) poller.wait (&event, 1, std::chrono::milliseconds (0)); },
                         zlink::config_result_t::invalid_handle));
    CHECK (native_adds == adds && native_waits == waits && native_sizes == sizes);
    std::printf ("pre-entry %s: destroys=1 calls after destroy=0\n", waiting ? "wait" : "two adds");
    close (fd[0]);
    close (fd[1]);
}

void check_overlapping_close (zlink::poller_t &poller, int fd, bool busy)
{
    const int before = destroys;
    test_signal_t entered, resume, adding, sizing, joining;
    before_destroy = [&] {
        CHECK (destroys == before + 1);
        entered.signal ();
        resume.await ();
    };
    const auto close_poller = [&] {
        try {
            poller.close ();
            CHECK (!busy);
        }
        catch (const zlink::close_error_t &error) {
            CHECK (busy && error.result () == zlink::close_result_t::busy
                   && error.internal_errno () == EBUSY);
        }
    };
    std::thread first (close_poller);
    entered.await ();
    const int adds = native_adds, sizes = native_sizes;
    const auto expected =
      busy ? zlink::config_result_t::busy : zlink::config_result_t::invalid_handle;
    std::thread add ([&] {
        on_yield = &adding;
        CHECK (has_config_result ([&] { poller.add_fd (fd, zlink::poll_event_flag_t::pollin, 0); },
                                  expected));
        CHECK (!on_yield);
    });
    std::thread size ([&] {
        on_yield = &sizing;
        CHECK (has_config_result ([&] { (void) poller.size (); }, expected));
        CHECK (!on_yield);
    });
    std::thread second ([&] {
        on_yield = &joining;
        close_poller ();
        CHECK (!on_yield);
    });
    adding.await ();
    sizing.await ();
    joining.await ();
    CHECK (native_adds == adds && native_sizes == sizes && destroys == before + 1);
    resume.signal ();
    first.join ();
    second.join ();
    add.join ();
    size.join ();
    before_destroy = {};
    CHECK (poller.valid () == busy && destroys == before + 1);
    CHECK (native_adds == adds + busy && native_sizes == sizes + busy);
    std::printf ("overlap: close x2=%s destroys=1 native add=%d size=%d\n", busy ? "Busy" : "OK",
                 native_adds - adds, native_sizes - sizes);
}

void test_double_close ()
{
    zlink::poller_t poller;
    int fd[2];
    CHECK (pipe (fd) == 0);
    check_overlapping_close (poller, fd[0], false);
    close (fd[0]);
    close (fd[1]);
}

void test_claim_on_registry_retry (bool modify)
{
    zlink::context_t context;
    zlink::dealer_socket_t socket (context);
    zlink::poller_t poller, other;
    int fd[2];
    CHECK (pipe (fd) == 0);
    if (modify)
        poller.add (socket, zlink::poll_event_flag_t::pollin, 1);

    // update has loaded the expected pointer when it allocates its copy.
    // Publish another registration now to force the first CAS to fail.
    static thread_local std::function<void ()> interfere;
    int copies = 0;
    interfere = [&] {
        if (++copies == 1)
            poller.add_fd (fd[0], zlink::poll_event_flag_t::pollin, 2);
    };
    transfers = releases = 0;
    on_allocation = [] (std::size_t bytes) {
        if (bytes == sizeof (zlink::poller_snapshot_t))
            interfere ();
    };
    const auto completion = zlink::poll_event_flag_t::pollcompletion;
    if (modify)
        poller.modify (socket, completion);
    else
        poller.add (socket, completion, 1);
    std::printf ("%s copies=%d transfers=%d releases=%d\n", modify ? "modify" : "add", copies,
                 transfers, releases);
    CHECK (copies == 3 && poller.size () == 2);
    CHECK (transfers == 1 && releases == 0);
    CHECK (has_config_result ([&] { other.add (socket, completion, 3); },
                              zlink::config_result_t::invalid_state));
    // The rejected claim must not even start a registry update.
    on_allocation = nullptr;
    interfere = {};
    CHECK (copies == 3 && other.size () == 0);
    CHECK (poller.remove (socket));
    other.add (socket, completion, 3);
    CHECK (other.remove (socket));
    CHECK (poller.remove_fd (fd[0]));
    close (fd[0]);
    close (fd[1]);
}

void test_replaced_registration ()
{
    zlink::context_t context;
    zlink::dealer_socket_t socket (context);
    zlink::poller_t poller;
    const auto flags =
      zlink::poll_event_flag_t::pollconnect | zlink::poll_event_flag_t::pollcompletion;
    poller.add (socket, flags, 1);
    after_remove = [&] { poller.add (socket, flags, 2); };
    CHECK (poller.remove (socket));
    after_remove = {};
    CHECK (
      has_config_result ([&] { poller.add (socket, flags, 3); }, zlink::config_result_t::conflict));
    socket.connect (zlink_cpp_contract::unique_inproc ("replacement"));
    zlink::poll_event_t event;
    CHECK (poller.wait (&event, 1, std::chrono::seconds (1)) == 1 && event.slot == 2);
    zlink::poller_t other;
    CHECK (has_config_result ([&] { other.add (socket, flags, 4); },
                              zlink::config_result_t::invalid_state));
    CHECK (poller.remove (socket));
    other.add (socket, flags, 4);
    CHECK (other.remove (socket));
}

void test_add_visibility (bool wait_first)
{
    zlink::poller_t poller;
    int fds[2];
    CHECK (pipe (fds) == 0 && write (fds[1], "a", 1) == 1);
    auto add = [&] { poller.add_fd (fds[0], zlink::poll_event_flag_t::pollin, 9); };
    zlink::poll_event_t event;
    if (wait_first) {
        before_wait = add;
        CHECK (poller.wait (&event, 1, std::chrono::milliseconds (0)) == 1);
        before_wait = {};
    } else {
        test_signal_t entered, finish;
        after_add = [&] {
            entered.signal ();
            finish.await ();
        };
        std::thread adding (add);
        entered.await ();
        CHECK (poller.wait (&event, 1, std::chrono::milliseconds (0)) == 1);
        finish.signal ();
        adding.join ();
        after_add = {};
    }
    CHECK (event.slot == 9);
    CHECK (poller.remove_fd (fds[0]));
    close (fds[0]);
    close (fds[1]);
}

void test_transfer_while_snapshot_pinned (bool modify)
{
    zlink::context_t context;
    zlink::dealer_socket_t socket (context);
    zlink::poller_t poller, other;
    poller.add (socket, zlink::poll_event_flag_t::pollcompletion, 1);
    before_wait = [&] {
        if (modify)
            poller.modify (socket, zlink::poll_event_flag_t::pollin);
        else
            CHECK (poller.remove (socket));
        other.add (socket, zlink::poll_event_flag_t::pollcompletion, 2);
        CHECK (other.size () == 1);
    };
    zlink::poll_event_t event;
    CHECK (poller.wait (&event, 1, std::chrono::milliseconds (0)) == 0);
    before_wait = {};
}

void test_unread_completion ()
{
    zlink::context_t context;
    zlink::dealer_socket_t client (context);
    zlink::router_socket_t server (context);
    const auto endpoint = zlink_cpp_contract::unique_inproc ("unread");
    server.bind (endpoint);
    client.connect (endpoint);
    zlink::poller_t poller;
    poller.add (client, zlink::poll_event_flag_t::pollcompletion, 5);
    auto request = client.request ()
                     .message (zlink::message_t::from ("q"))
                     .timeout (std::chrono::seconds (2))
                     .async ();
    zlink::received_t received;
    CHECK (server.recv (received) == 0);
    auto response = zlink::message_t::from ("r");
    received.reply ().message (response).submit ();
    // Simulate a drain that makes no progress without consuming the record.
    skip_receive = true;
    zlink::poll_event_t event;
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (1);
    size_t count;
    do {
        CHECK (std::chrono::steady_clock::now () < deadline);
        count = poller.wait (&event, 1, std::chrono::milliseconds (0));
    } while (skip_receive);
    CHECK (count == 0 || event.slot != 5);
    CHECK (poller.wait (&event, 1, std::chrono::milliseconds (0)) == 1 && event.slot == 5);
    auto reply = std::move (request.reply).operator co_await ();
    CHECK (reply.await_ready () && reply.await_resume ().at (0).to_string () == "r");
}

void test_duplicate_source_uses_core_conflict ()
{
    zlink::poller_t poller;
    int fds[2];
    CHECK (pipe (fds) == 0);
    poller.add_fd (fds[0], zlink::poll_event_flag_t::pollin, 0);
    CHECK (has_config_result ([&] { poller.add_fd (fds[0], zlink::poll_event_flag_t::pollin, 0); },
                              zlink::config_result_t::conflict));
    CHECK (poller.size () == 1);
    CHECK (poller.remove_fd (fds[0]));
    CHECK (
      has_config_result ([&] { poller.remove_fd (fds[0]); }, zlink::config_result_t::not_found));
    CHECK (has_config_result ([&] { poller.modify_fd (fds[0], zlink::poll_event_flag_t::pollin); },
                              zlink::config_result_t::not_found));
    close (fds[0]);
    close (fds[1]);

    zlink::context_t context;
    zlink::pair_socket_t socket (context);
    poller.add (socket, zlink::poll_event_flag_t::pollin, 1);
    CHECK (has_config_result ([&] { poller.add (socket, zlink::poll_event_flag_t::pollin, 2); },
                              zlink::config_result_t::conflict));
    CHECK (poller.size () == 1);
    CHECK (poller.remove (socket));

    zlink::timer_t timer;
    poller.add (timer, 3);
    CHECK (has_config_result ([&] { poller.add (timer, 4); }, zlink::config_result_t::conflict));
    CHECK (poller.size () == 1);
    CHECK (poller.remove (timer));
}

void test_concurrent_registration ()
{
    zlink::poller_t poller;
    int a[2], b[2];
    CHECK (pipe (a) == 0 && pipe (b) == 0);
    paused_fd = a[0];
    std::thread first ([&] { poller.add_fd (a[0], zlink::poll_event_flag_t::pollin, 1); });
    added.await ();
    auto second = std::async (std::launch::async,
                              [&] { poller.add_fd (b[0], zlink::poll_event_flag_t::pollin, 2); });
    CHECK (second.wait_for (std::chrono::seconds (2)) == std::future_status::ready);
    second.get ();
    publish.signal ();
    first.join ();
    paused_fd = -1;
    CHECK (poller.size () == 2);
    CHECK (write (a[1], "a", 1) == 1 && write (b[1], "b", 1) == 1);
    zlink::poll_event_t events[2];
    CHECK (poller.wait (events, 2, std::chrono::seconds (1)) == 2);
    CHECK ((events[0].slot | events[1].slot) == 3);
    CHECK (poller.remove_fd (a[0]) && poller.remove_fd (b[0]));
    for (int fd : {a[0], a[1], b[0], b[1]})
        close (fd);
}

void test_close_during_conversion ()
{
    zlink::poller_t poller;
    zlink::poll_event_t events[2];
    zlink::context_t context;
    zlink::dealer_socket_t socket (context);
    poller.add (
      socket, zlink::poll_event_flag_t::pollconnect | zlink::poll_event_flag_t::pollcompletion, 4);
    zlink::dealer_socket_t other (context);
    poller.add (
      other, zlink::poll_event_flag_t::pollconnect | zlink::poll_event_flag_t::pollcompletion, 8);
    socket.connect (zlink_cpp_contract::unique_inproc ("conversion"));
    other.connect (zlink_cpp_contract::unique_inproc ("other-conversion"));
    const int releases_before_close = releases;
    int releases_in_wait = 0;
    pause_wait = true;
    std::thread waiter ([&] {
        const int releases_before_wait = releases;
        CHECK (poller.wait (events, 2, std::chrono::seconds (1)) == 2);
        CHECK ((events[0].slot | events[1].slot) == 12);
        for (const auto &event : events)
            CHECK (event.revents == zlink::poll_event_flag_t::pollconnect);
        releases_in_wait = releases - releases_before_wait;
    });
    converted.await ();
    const int before = destroys;
    poller.close ();
    CHECK (!poller.valid () && destroys == before + 1);
    poller.close ();
    const int releases_in_close = releases - releases_before_close;
    resume_wait.signal ();
    waiter.join ();
    std::fprintf (stderr,
                  "conversion cleanup: release_all calls release_public %d times; "
                  "snapshot retirement calls it %d times\n",
                  releases_in_close, releases_in_wait);
    // The pinned snapshot keeps its registrations alive across both close calls.
    // Count release_all separately from the registration destructors.
    CHECK (releases_in_close == 2);
}

void test_drain_during_socket_close ()
{
    zlink::context_t context;
    zlink::dealer_socket_t socket (context);
    zlink::poller_t poller;
    poller.add (
      socket, zlink::poll_event_flag_t::pollconnect | zlink::poll_event_flag_t::pollcompletion, 6);
    socket.connect (zlink_cpp_contract::unique_inproc ("socket-close"));
    test_signal_t closing, proceed;
    before_socket_close = [&] {
        closing.signal ();
        proceed.await ();
    };
    auto close = std::async (std::launch::async, [&] { socket.close (); });
    closing.await ();
    zlink::poll_event_t event;
    // Project a completion bit alongside the real connect event while close is in flight.
    CHECK (poller.wait (&event, 1, std::chrono::seconds (1)) == 1);
    CHECK (event.slot == 6 && event.revents == zlink::poll_event_flag_t::pollconnect);
    proceed.signal ();
    CHECK (close.wait_for (std::chrono::seconds (5)) == std::future_status::ready);
    close.get ();
    before_socket_close = {};
    CHECK (poller.wait (&event, 1, std::chrono::seconds (1)) == 1);
    CHECK (event.slot == 6 && event.revents == zlink::poll_event_flag_t::pollerr);
    CHECK (poller.wait (&event, 1, std::chrono::milliseconds (0)) == 0);
    std::puts ("socket close: drain returned without Busy, POLLERR once");
}

void test_blocking_request_after_detach ()
{
    zlink::context_t context;
    zlink::dealer_socket_t client (context);
    zlink::router_socket_t server (context);
    const auto endpoint = zlink_cpp_contract::unique_inproc ("blocking-detach");
    server.bind (endpoint);
    client.connect (endpoint);
    zlink::poller_t poller;
    poller.add (client, zlink::poll_event_flag_t::pollcompletion, 7);
    auto request = std::async (std::launch::async, [&] {
        return client.request ()
          .message (zlink::message_t::from ("q"))
          .timeout (std::chrono::seconds (5))
          .submit ();
    });
    zlink::received_t received;
    // Wait for the submission without draining the client's completion queue.
    zlink::poller_t incoming;
    incoming.add (server, zlink::poll_event_flag_t::pollin, 1);
    zlink::poll_event_t event;
    CHECK (incoming.wait (&event, 1, std::chrono::seconds (5)) == 1);
    CHECK (server.recv (received) == 0);
    auto response = zlink::message_t::from ("r");
    received.reply ().message (response).submit ();
    before_wait = [&] {
        CHECK (poller.remove (client));
        // The wait still holds the old snapshot and cannot drain this reply.
        CHECK (request.wait_for (std::chrono::seconds (5)) == std::future_status::ready
               && "the blocking request must finish before the old snapshot is released");
        CHECK (request.get ().at (0).to_string () == "r");
    };
    (void) poller.wait (&event, 1, std::chrono::milliseconds (0));
    before_wait = {};
    std::puts ("blocking request: reply consumed before the detached snapshot was released");
}

void test_active_wait_uses_core_busy (bool replace_wait = false)
{
    zlink::poller_t poller;
    int fds[2];
    int other[2];
    CHECK (pipe (fds) == 0 && pipe (other) == 0);
    poller.add_fd (fds[0], zlink::poll_event_flag_t::pollin, 0);
    std::thread waiter ([&] {
        zlink::poll_event_t event;
        CHECK (poller.wait (&event, 1, std::chrono::milliseconds (-1)) == 1);
    });

    // The public size result is the signal that Core has entered the wait.
    bool core_busy = false;
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (2);
    while (!core_busy && std::chrono::steady_clock::now () < deadline) {
        core_busy =
          has_config_result ([&] { (void) poller.size (); }, zlink::config_result_t::busy);
        if (!core_busy)
            std::this_thread::yield ();
    }
    bool add_busy = false;
    bool modify_busy = false;
    bool remove_busy = false;
    bool wait_busy = false;
    if (core_busy && !replace_wait) {
        check_overlapping_close (poller, other[0], true);
        const int before = destroys;
        try {
            poller.close ();
            CHECK (false);
        }
        catch (const zlink::close_error_t &error) {
            CHECK (error.result () == zlink::close_result_t::busy);
        }
        CHECK (destroys == before + 1 && poller.valid ());
        std::puts ("active wait: native destroy returned Busy once, poller valid");
        add_busy =
          has_config_result ([&] { poller.add_fd (other[0], zlink::poll_event_flag_t::pollin, 0); },
                             zlink::config_result_t::busy);
        modify_busy =
          has_config_result ([&] { poller.modify_fd (fds[0], zlink::poll_event_flag_t::pollin); },
                             zlink::config_result_t::busy);
        remove_busy =
          has_config_result ([&] { poller.remove_fd (fds[0]); }, zlink::config_result_t::busy);
        wait_busy = has_config_result (
          [&] {
              zlink::poll_event_t event;
              (void) poller.wait (&event, 1, std::chrono::milliseconds (0));
          },
          zlink::config_result_t::busy);
    }
    // A Busy probe must still refer to the same call when close claims the handle.
    const int before = destroys;
    test_signal_t probed, resume_probe, retired, adding, resume_add;
    std::thread closer;
    if (replace_wait) {
        CHECK (core_busy);
        after_size = [&, first = true] () mutable {
            if (std::exchange (first, false)) {
                probed.signal ();
                resume_probe.await ();
                on_yield = &retired;
            }
        };
        closer = std::thread ([&] { poller.close (); });
        probed.await ();
    }
    const char wake = 1;
    CHECK (write (fds[1], &wake, 1) == 1);
    waiter.join ();
    if (replace_wait) {
        before_add = [&] {
            adding.signal ();
            resume_add.await ();
            CHECK (destroys == before);
        };
        std::thread add ([&] { poller.add_fd (other[0], zlink::poll_event_flag_t::pollin, 1); });
        adding.await ();
        resume_probe.signal ();
        retired.await ();
        CHECK (destroys == before);
        resume_add.signal ();
        add.join ();
        closer.join ();
        before_add = after_size = {};
        CHECK (!poller.valid () && destroys == before + 1);
        std::puts ("replacement: destroy waited for the new add after a stale Busy probe");
    } else {
        CHECK (core_busy && add_busy && modify_busy && remove_busy && wait_busy);
        CHECK (poller.size () == 1);
        CHECK (poller.remove_fd (fds[0]));
    }
    close (fds[0]);
    close (fds[1]);
    close (other[0]);
    close (other[1]);
}

void test_wait_uses_error_out ()
{
    zlink::poller_t poller;
    int fds[2];
    CHECK (pipe (fds) == 0);
    poller.add_fd (fds[0], zlink::poll_event_flag_t::pollin, 0);
    inject_wait_error = true;
    bool preserved = false;
    try {
        zlink::poll_event_t event;
        (void) poller.wait (&event, 1, std::chrono::milliseconds (0));
    }
    catch (const zlink::config_error_t &error_) {
        preserved = error_.result () == zlink::config_result_t::not_found
                    && error_.internal_errno () == EBUSY;
    }
    CHECK (preserved);
    CHECK (poller.remove_fd (fds[0]));
    close (fds[0]);
    close (fds[1]);
}
// Controlled native results exercise the public conversion boundary.
struct snapshot_reply_t
{
    zlink_config_result_t result = ZLINK_CONFIG_OK;
    size_t count = 1;
    size_t bytes = 4;
    zlink_connection_attempt_t row{};
    std::string endpoint = "abc";
    bool terminate = true;
    std::vector<zlink_connection_attempt_t> rows;
};
std::vector<snapshot_reply_t> snapshot_replies;
size_t snapshot_call = 0;
bool inject_snapshot = false;
bool inject_readiness_bits = false;
zlink::socket_t *observed_socket = nullptr;
size_t real_deficits = 0;
size_t empty_completion_drains = 0;
bool inject_later_connect = false;
std::string later_endpoint;
size_t context_creations = 0;

snapshot_reply_t valid_snapshot_reply ()
{
    snapshot_reply_t reply;
    reply.row.endpoint_length = 3;
    reply.row.intent_id = UINT64_MAX;
    reply.row.revision = uint64_t{1} << 63;
    reply.row.last_failure_id = UINT64_MAX;
    reply.row.state = ZLINK_CONNECTION_CONNECTED;
    reply.row.last_failure.kind = ZLINK_CONNECTION_FAILURE_CONNECTION_LOST;
    reply.row.last_failure.stage = ZLINK_CONNECTION_STAGE_ESTABLISHED;
    reply.row.last_failure.normalized_errno = INT32_MIN;
    reply.row.last_failure.disconnect_reason = UINT32_MAX;
    return reply;
}

void replies_for (snapshot_reply_t reply_)
{
    auto size = reply_;
    size.result = ZLINK_CONFIG_BUFFER_TOO_SMALL;
    snapshot_replies = {size, reply_};
    snapshot_call = 0;
    inject_snapshot = true;
}

void expect_protocol_violation (zlink::socket_t &socket_, snapshot_reply_t reply_)
{
    replies_for (reply_);
    bool rejected = false;
    try {
        (void) socket_.connection_attempts_snapshot ();
    }
    catch (const zlink::config_error_t &) {
        CHECK (false);
    }
    catch (const std::runtime_error &error_) {
        rejected =
          std::strstr (error_.what (), "connection snapshot protocol violation") != nullptr;
    }
    CHECK (rejected);
    CHECK (snapshot_call == 2);
    inject_snapshot = false;
}

void test_context_requires_snapshot_capability ()
{
    const auto before = context_creations;
    size_t rejected = 0;
    for (auto result : {ZLINK_CONFIG_OK, ZLINK_CONFIG_NOT_SUPPORTED, ZLINK_CONFIG_BUSY}) {
        for (bool explicit_threads : {false, true}) {
            snapshot_reply_t reply;
            reply.result = result;
            reply.count = 0;
            reply.bytes = 0;
            snapshot_replies = {reply};
            snapshot_call = 0;
            inject_snapshot = true;
            bool violation = false;
            try {
                if (explicit_threads) {
                    zlink::context_t context (zlink::io_thread_count_t::value (1));
                } else {
                    zlink::context_t context;
                }
            }
            catch (const zlink::config_error_t &) {
                CHECK (false);
            }
            catch (const std::runtime_error &error_) {
                violation =
                  std::strstr (error_.what (), "connection snapshot protocol violation") != nullptr;
            }
            CHECK (violation && snapshot_call == 1);
            CHECK (context_creations == before);
            inject_snapshot = false;
            ++rejected;
        }
    }
    std::printf ("context capability: unexpected_native_results_rejected=%zu before_ctx_new=1\n",
                 rejected);
}

void test_snapshot_projection ()
{
    zlink::context_t context;
    zlink::dealer_socket_t socket (context);
    auto reply = valid_snapshot_reply ();
    size_t accepted = 0;
    for (uint32_t state = 0; state < 3; ++state)
        for (uint32_t kind = 0; kind < 10; ++kind)
            for (uint32_t stage = 0; stage < 7; ++stage) {
                reply.row.state = state;
                reply.row.last_failure.kind = kind;
                reply.row.last_failure.stage = stage;
                replies_for (reply);
                const auto rows = socket.connection_attempts_snapshot ();
                CHECK (rows.size () == 1);
                CHECK (static_cast<uint32_t> (rows[0].state) == state);
                CHECK (static_cast<uint32_t> (rows[0].last_failure.kind) == kind);
                CHECK (static_cast<uint32_t> (rows[0].last_failure.stage) == stage);
                CHECK (rows[0].intent_id == UINT64_MAX);
                CHECK (rows[0].revision == (uint64_t{1} << 63));
                CHECK (rows[0].last_failure_id == UINT64_MAX);
                CHECK (rows[0].last_failure.normalized_errno == INT32_MIN);
                CHECK (rows[0].last_failure.disconnect_reason == UINT32_MAX);
                CHECK (snapshot_call == 2);
                ++accepted;
            }
    reply = valid_snapshot_reply ();
    reply.endpoint = "ipc://\xed\x95\x9c\xea\xb8\x80";
    reply.bytes = reply.endpoint.size () + 1;
    reply.row.endpoint_length = reply.endpoint.size ();
    replies_for (reply);
    const auto owned = socket.connection_attempts_snapshot ();
    CHECK (owned[0].endpoint == reply.endpoint);
    reply.row.intent_id = uint64_t{1} << 63;
    reply.row.revision = UINT64_MAX;
    reply.row.last_failure_id = 0;
    reply.row.last_failure.normalized_errno = INT32_MAX;
    reply.row.last_failure.disconnect_reason = uint32_t{1} << 31;
    replies_for (reply);
    auto absent = socket.connection_attempts_snapshot ();
    CHECK (absent[0].intent_id == (uint64_t{1} << 63));
    CHECK (absent[0].revision == UINT64_MAX);
    CHECK (absent[0].last_failure_id == 0);
    CHECK (absent[0].last_failure.normalized_errno == INT32_MAX);
    CHECK (absent[0].last_failure.disconnect_reason == (uint32_t{1} << 31));
    CHECK (owned[0].endpoint == reply.endpoint);
    size_t rejected = 0;
    for (int field = 0; field < 3; ++field)
        for (uint32_t value : {uint32_t{10}, uint32_t{1} << 31, UINT32_MAX}) {
            auto bad = valid_snapshot_reply ();
            if (field == 0)
                bad.row.state = value;
            if (field == 1)
                bad.row.last_failure.kind = value;
            if (field == 2)
                bad.row.last_failure.stage = value;
            expect_protocol_violation (socket, bad);
            ++rejected;
        }
    auto bad_state = valid_snapshot_reply ();
    bad_state.row.state = 3;
    expect_protocol_violation (socket, bad_state);
    ++rejected;
    auto bad_stage = valid_snapshot_reply ();
    bad_stage.row.last_failure.stage = 7;
    expect_protocol_violation (socket, bad_stage);
    ++rejected;
    for (int fault = 0; fault < 8; ++fault) {
        auto bad = valid_snapshot_reply ();
        if (fault == 0)
            bad.row.intent_id = 0;
        if (fault == 1)
            bad.row.revision = 0;
        if (fault == 2)
            bad.row.endpoint_offset = SIZE_MAX;
        if (fault == 3)
            bad.row.endpoint_length = SIZE_MAX;
        if (fault == 4)
            bad.row.endpoint_offset = bad.bytes;
        if (fault == 5)
            bad.row.endpoint_length = bad.bytes;
        if (fault == 6)
            bad.terminate = false;
        if (fault == 7) {
            bad.row.endpoint_offset = 2;
            bad.row.endpoint_length = 2;
        }
        expect_protocol_violation (socket, bad);
        ++rejected;
    }
    // Success counts must fit the buffers allocated by the preceding deficit.
    for (bool rows : {false, true}) {
        auto size = valid_snapshot_reply ();
        size.result = ZLINK_CONFIG_BUFFER_TOO_SMALL;
        auto bad = valid_snapshot_reply ();
        if (rows)
            ++bad.count;
        else
            ++bad.bytes;
        snapshot_replies = {size, bad};
        snapshot_call = 0;
        inject_snapshot = true;
        bool rejected_count = false;
        try {
            (void) socket.connection_attempts_snapshot ();
        }
        catch (const std::runtime_error &) {
            rejected_count = true;
        }
        CHECK (rejected_count);
        ++rejected;
    }
    snapshot_replies = {valid_snapshot_reply ()};
    snapshot_replies[0].result = ZLINK_CONFIG_BUSY;
    snapshot_call = 0;
    inject_snapshot = true;
    bool query_error = false;
    try {
        (void) socket.connection_attempts_snapshot ();
    }
    catch (const zlink::config_error_t &error_) {
        query_error =
          error_.result () == zlink::config_result_t::busy && error_.internal_errno () == EBUSY;
    }
    CHECK (query_error && snapshot_call == 1);
    inject_snapshot = false;
    socket.close ();
    CHECK (owned[0].endpoint == reply.endpoint);
    std::printf (
      "snapshot projection: legal=%zu malformed_rejected=%zu query_errors=1 owned_utf8=1\n",
      accepted, rejected);
}

void test_snapshot_capacity_growth ()
{
    zlink::context_t context;
    zlink::dealer_socket_t socket (context);
    auto deficit = valid_snapshot_reply ();
    deficit.result = ZLINK_CONFIG_BUFFER_TOO_SMALL;
    deficit.count = 1;
    deficit.bytes = 0;
    auto arena = deficit;
    arena.bytes = 4;
    auto rows = arena;
    rows.count = 2;
    auto both = rows;
    both.count = 3;
    both.bytes = 12;
    auto final = valid_snapshot_reply ();
    final.count = 3;
    final.bytes = 12;
    final.endpoint = std::string ("abc\0def\0ghi", 11);
    for (size_t i = 0; i < 3; ++i) {
        auto row = final.row;
        row.endpoint_offset = i * 4;
        row.intent_id = i + 1;
        final.rows.push_back (row);
    }
    snapshot_replies = {deficit, arena, rows, both, final};
    snapshot_call = 0;
    inject_snapshot = true;
    const auto result = socket.connection_attempts_snapshot ();
    CHECK (result.size () == 3);
    CHECK (result[0].endpoint == "abc" && result[0].intent_id == 1);
    CHECK (result[1].endpoint == "def" && result[1].intent_id == 2);
    CHECK (result[2].endpoint == "ghi" && result[2].intent_id == 3);
    CHECK (snapshot_call == 5);
    inject_snapshot = false;
    std::puts (
      "snapshot growth: row_only=1 arena_only=1 alternating=1 both_deficient=1 full_success=1");
}

void test_snapshot_stream_upcast ()
{
    zlink::context_t context;
    zlink::stream_socket_t stream (context);
    CHECK (has_config_result (
      [&] { (void) static_cast<zlink::socket_t &> (stream).connection_attempts_snapshot (); },
      zlink::config_result_t::not_supported));
    std::puts ("snapshot STREAM upcast: native_not_supported=1");
}

void test_pollconnect_existing_event_paths ()
{
    zlink::context_t context;
    zlink::dealer_socket_t socket (context);
    zlink::poller_t poller;
    poller.add (socket, zlink::poll_event_flag_t::pollconnect, 1710);
    socket.connect (zlink_cpp_contract::unique_inproc ("snapshot-readiness"));
    zlink::poll_event_t event;
    CHECK (poller.wait (&event, 1, std::chrono::milliseconds (0)) == 1);
    CHECK (static_cast<short> (event.revents) == ZLINK_POLLCONNECT);
    CHECK (empty_completion_drains == 0);
    observed_socket = &socket;
    CHECK (socket.connection_attempts_snapshot ().size () == 1);
    observed_socket = nullptr;
    CHECK (real_deficits == 1);
    CHECK (poller.wait (&event, 1, std::chrono::milliseconds (0)) == 0);
    observed_socket = &socket;
    later_endpoint = zlink_cpp_contract::unique_inproc ("snapshot-later-change");
    inject_later_connect = true;
    CHECK (socket.connection_attempts_snapshot ().size () == 1);
    observed_socket = nullptr;
    CHECK (!inject_later_connect);
    CHECK (poller.wait (&event, 1, std::chrono::milliseconds (0)) == 1);
    auto item = zlink::poll_item_t::from_socket (socket, zlink::poll_event_flag_t::pollconnect);
    CHECK (zlink::poll (&item, 1, std::chrono::milliseconds (0)) == 1);
    CHECK (static_cast<short> (item.revents) == ZLINK_POLLCONNECT);
    poller.modify (socket, zlink::poll_event_flag_t::pollconnect
                             | zlink::poll_event_flag_t::pollcompletion);
    inject_readiness_bits = true;
    CHECK (poller.wait (&event, 1, std::chrono::milliseconds (0)) == 1);
    inject_readiness_bits = false;
    CHECK (static_cast<short> (event.revents)
           == (ZLINK_POLLCONNECT | ZLINK_POLLIN | ZLINK_POLLROUTE));
    CHECK (empty_completion_drains == 1);
    CHECK (socket.connection_attempts_snapshot ().size () == 2);
    CHECK (poller.wait (&event, 1, std::chrono::milliseconds (0)) == 0);
    poller.close ();
    std::puts ("pollconnect: poller=1 one_shot=1 deficit_keeps_ready=1 racing_change=1 "
               "independent_bits=3 empty_completion_drains=1");
}

} // namespace

extern "C" int __wrap_zlink_poller_wait (void *poller_,
                                         zlink_poller_event_t *events_,
                                         int capacity_,
                                         long timeout_,
                                         zlink_config_result_t *error_)
{
    ++native_waits;
    if (inject_wait_error.exchange (false)) {
        if (error_)
            *error_ = ZLINK_CONFIG_NOT_FOUND;
        errno = EBUSY;
        return -1;
    }
    if (before_wait)
        before_wait ();
    const int rc = __real_zlink_poller_wait (poller_, events_, capacity_, timeout_, error_);
    if (pause_wait || before_socket_close) {
        for (int i = 0; i < rc; ++i)
            if (events_[i].events & ZLINK_POLLCONNECT)
                events_[i].events |= ZLINK_POLLCOMPLETION;
    }
    if (inject_readiness_bits && rc > 0)
        events_[0].events |= ZLINK_POLLIN | ZLINK_POLLROUTE | ZLINK_POLLCOMPLETION;
    return rc;
}

extern "C" int __real_zlink_close (void *);
extern "C" int __wrap_zlink_close (void *socket)
{
    if (before_socket_close)
        before_socket_close ();
    return __real_zlink_close (socket);
}

extern "C" void *__wrap_zlink_ctx_new ()
{
    ++context_creations;
    return __real_zlink_ctx_new ();
}

extern "C" zlink_recv_result_t __wrap_zlink_completion_recv (void *socket_,
                                                             zlink_completion_t *completion_,
                                                             zlink_recv_flags_t flags_)
{
    // Pause in event conversion, after the native wait call has returned.
    if (pause_wait.exchange (false)) {
        converted.signal ();
        resume_wait.await ();
    }
    if (skip_receive) {
        skip_receive = false;
        errno = EAGAIN;
        return ZLINK_RECV_NO_DATA;
    }
    const auto rc = __real_zlink_completion_recv (socket_, completion_, flags_);
    if (inject_readiness_bits) {
        CHECK (rc == ZLINK_RECV_NO_DATA);
        ++empty_completion_drains;
    }
    return rc;
}

extern "C" zlink_config_result_t
__wrap_zlink_socket_connection_attempts_snapshot (void *socket_,
                                                  zlink_connection_attempt_t *rows_,
                                                  size_t capacity_,
                                                  size_t *count_,
                                                  char *arena_,
                                                  size_t arena_capacity_,
                                                  size_t *bytes_)
{
    if (!inject_snapshot) {
        short readiness_before = 0;
        if (observed_socket) {
            auto item = zlink::poll_item_t::from_socket (*observed_socket,
                                                         zlink::poll_event_flag_t::pollconnect);
            CHECK (zlink::poll (&item, 1, std::chrono::milliseconds (0)) >= 0);
            readiness_before = static_cast<short> (item.revents);
        }
        const auto rc = __real_zlink_socket_connection_attempts_snapshot (
          socket_, rows_, capacity_, count_, arena_, arena_capacity_, bytes_);
        if (observed_socket && rc == ZLINK_CONFIG_BUFFER_TOO_SMALL) {
            auto item = zlink::poll_item_t::from_socket (*observed_socket,
                                                         zlink::poll_event_flag_t::pollconnect);
            CHECK (zlink::poll (&item, 1, std::chrono::milliseconds (0)) >= 0);
            CHECK (static_cast<short> (item.revents) == readiness_before);
            ++real_deficits;
        }
        if (observed_socket && inject_later_connect && rc == ZLINK_CONFIG_OK) {
            // A new Core change occurs after the consistent native read and
            // before the binding has returned its owned projection.
            inject_later_connect = false;
            observed_socket->connect (later_endpoint);
        }
        return rc;
    }
    size_t expected_rows = 0, expected_bytes = 0;
    for (size_t i = 0; i < snapshot_call; ++i) {
        expected_rows = std::max (expected_rows, snapshot_replies[i].count);
        expected_bytes = std::max (expected_bytes, snapshot_replies[i].bytes);
    }
    CHECK (capacity_ == expected_rows && arena_capacity_ == expected_bytes);
    CHECK (snapshot_call < snapshot_replies.size ());
    const auto &reply = snapshot_replies[snapshot_call++];
    *count_ = reply.count;
    *bytes_ = reply.bytes;
    if (reply.result == ZLINK_CONFIG_OK) {
        // Deliberately malformed counts never cause the injector to overflow.
        for (size_t i = 0; i < std::min (capacity_, reply.count); ++i)
            rows_[i] = reply.rows.empty () ? reply.row : reply.rows.at (i);
        if (arena_capacity_ != 0) {
            std::memset (arena_, 'x', arena_capacity_);
            const auto length = std::min (arena_capacity_, reply.endpoint.size ());
            std::memcpy (arena_, reply.endpoint.data (), length);
            if (reply.terminate && length < arena_capacity_)
                arena_[length] = '\0';
        }
    }
    errno = EBUSY;
    return reply.result;
}

int main (int argc_, char **argv_)
{
    if (argc_ == 1 || std::strcmp (argv_[1], "add") == 0)
        test_close_before_native_call (false);
    if (argc_ == 1 || std::strcmp (argv_[1], "wait") == 0)
        test_close_before_native_call (true);
    if (argc_ == 1 || std::strcmp (argv_[1], "close") == 0)
        test_double_close ();
    if (argc_ == 1 || std::strcmp (argv_[1], "retry-add") == 0)
        test_claim_on_registry_retry (false);
    if (argc_ == 1 || std::strcmp (argv_[1], "retry-modify") == 0)
        test_claim_on_registry_retry (true);
    if (argc_ == 1 || std::strcmp (argv_[1], "replace") == 0)
        test_replaced_registration ();
    if (argc_ == 1 || std::strcmp (argv_[1], "publish") == 0)
        test_add_visibility (false);
    if (argc_ == 1 || std::strcmp (argv_[1], "refresh") == 0)
        test_add_visibility (true);
    if (argc_ == 1 || std::strcmp (argv_[1], "remove") == 0)
        test_transfer_while_snapshot_pinned (false);
    if (argc_ == 1 || std::strcmp (argv_[1], "modify") == 0)
        test_transfer_while_snapshot_pinned (true);
    if (argc_ == 1 || std::strcmp (argv_[1], "level") == 0)
        test_unread_completion ();
    if (argc_ == 1 || std::strcmp (argv_[1], "snapshot") == 0) {
        test_context_requires_snapshot_capability ();
        test_snapshot_projection ();
        test_snapshot_capacity_growth ();
        test_snapshot_stream_upcast ();
        test_pollconnect_existing_event_paths ();
    }
    if (argc_ == 1 || std::strcmp (argv_[1], "duplicate") == 0)
        test_duplicate_source_uses_core_conflict ();
    if (argc_ == 1 || std::strcmp (argv_[1], "conversion-close") == 0)
        test_close_during_conversion ();
    if (argc_ == 1 || std::strcmp (argv_[1], "socket-close") == 0)
        test_drain_during_socket_close ();
    if (argc_ == 1 || std::strcmp (argv_[1], "blocking-detach") == 0)
        test_blocking_request_after_detach ();
    if (argc_ == 1 || std::strcmp (argv_[1], "concurrency") == 0) {
        test_concurrent_registration ();
        test_active_wait_uses_core_busy ();
    }
    if (argc_ == 1 || std::strcmp (argv_[1], "replace-wait") == 0)
        test_active_wait_uses_core_busy (true);
    if (argc_ == 1 || std::strcmp (argv_[1], "projection") == 0)
        test_wait_uses_error_out ();
}
