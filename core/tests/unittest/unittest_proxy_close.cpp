/* SPDX-License-Identifier: MPL-2.0 */

//  zlink_proxy must release its calling thread when frontend or backend is
//  closed (07-utilities "Returns": a poll, receive or send failure caused by
//  socket termination ends the loop). Every case drives the proxy into a known
//  blocking wait through the test-only wait hook, closes a socket and requires
//  the proxy to return within the deadline.

#include "testutil.hpp"
#include "testutil_unity.hpp"
#include "sockets/proxy/proxy.hpp"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

#if defined __linux__
#include <pthread.h>
#include <time.h>
#endif

namespace
{
const int deadline_ms = 5000;
const int cpu_sample_ms = 1000;

//  Set when a proxy thread failed to return. The thread still owns the
//  context, so the runner cannot tear it down; tearDown ends the process.
bool g_proxy_stuck = false;

const char *wait_kind_name (int kind_)
{
    switch (kind_) {
        case zlink::test_proxy_wait_in:
            return "in";
        case zlink::test_proxy_wait_receive_blocked:
            return "receive_blocked";
        case zlink::test_proxy_wait_send_blocked:
            return "send_blocked";
        case zlink::test_proxy_wait_both_blocked:
            return "both_blocked";
        case zlink::test_proxy_wait_frontend_only:
            return "frontend_only";
        case zlink::test_proxy_wait_backend_only:
            return "backend_only";
        default:
            return "none";
    }
}

struct proxy_run_t
{
    void *ctx;
    void *front;
    void *back;
    void *front_peer;
    void *back_peer;

    std::mutex mutex;
    std::condition_variable changed;
    int last_wait_kind;
    bool done;
    zlink_config_result_t result;
    int error;
    std::thread *thread;
};

void proxy_wait_hook (zlink::test_proxy_wait_kind_t kind_, void *user_data_)
{
    proxy_run_t *const run = static_cast<proxy_run_t *> (user_data_);
    {
        std::lock_guard<std::mutex> lock (run->mutex);
        run->last_wait_kind = kind_;
    }
    run->changed.notify_all ();
}

void set_zero_linger (void *socket_)
{
    const int zero = 0;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (socket_, ZLINK_OPT_LINGER, &zero, sizeof (zero)));
}

void *bound_dealer (void *ctx_, const char *endpoint_)
{
    void *const socket = zlink_socket (ctx_, ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (socket);
    set_zero_linger (socket);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (socket, endpoint_));
    return socket;
}

//  Connects a peer to the endpoint and queues one message on the bound side,
//  which makes that side readable and writable for the proxy.
void *peer_with_pending_message (void *ctx_, const char *endpoint_)
{
    void *const peer = zlink_socket (ctx_, ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (peer);
    set_zero_linger (peer);
    const int timeout = 1000;
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_set_option (peer, ZLINK_OPT_SNDTIMEO, &timeout, sizeof (timeout)));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_connect (peer, endpoint_));
    zlink_msg_t part;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_msg_init_size (&part, 1));
    memcpy (zlink_msg_data (&part), "x", 1);
    zlink_completion_id_t completion = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (peer, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, &completion));
    zlink_msg_close (&part);
    return peer;
}

void start_proxy (proxy_run_t *run_,
                  bool front_peer_,
                  bool back_peer_,
                  const char *case_name_)
{
    char front_endpoint[64];
    char back_endpoint[64];
    snprintf (front_endpoint, sizeof front_endpoint, "inproc://%s-front",
              case_name_);
    snprintf (back_endpoint, sizeof back_endpoint, "inproc://%s-back",
              case_name_);

    run_->ctx = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (run_->ctx);
    run_->front = bound_dealer (run_->ctx, front_endpoint);
    run_->back = bound_dealer (run_->ctx, back_endpoint);
    run_->front_peer =
      front_peer_ ? peer_with_pending_message (run_->ctx, front_endpoint) : NULL;
    run_->back_peer =
      back_peer_ ? peer_with_pending_message (run_->ctx, back_endpoint) : NULL;
    run_->last_wait_kind = -1;
    run_->done = false;
    run_->result = ZLINK_CONFIG_OK;
    run_->error = 0;

    zlink::test_set_proxy_wait_hook (&proxy_wait_hook, run_);
    run_->thread = new std::thread ([run_] {
        const zlink_config_result_t result =
          zlink_proxy (run_->front, run_->back, NULL);
        const int error = zlink_errno ();
        {
            std::lock_guard<std::mutex> lock (run_->mutex);
            run_->result = result;
            run_->error = error;
            run_->done = true;
        }
        run_->changed.notify_all ();
    });
}

//  The hook runs right before the blocking wait, and the poller samples socket
//  state before it sleeps, so a close issued after this returns is observed by
//  that wait.
void wait_for_proxy_wait_kind (proxy_run_t *run_,
                               zlink::test_proxy_wait_kind_t expected_)
{
    std::unique_lock<std::mutex> lock (run_->mutex);
    const bool reached = run_->changed.wait_for (
      lock, std::chrono::milliseconds (deadline_ms), [run_, expected_] {
          return run_->done || run_->last_wait_kind == expected_;
      });
    if (!reached || run_->done) {
        char message[160];
        snprintf (message, sizeof message,
                  "proxy did not block on '%s' (last reported wait '%s', "
                  "returned=%d)",
                  wait_kind_name (expected_),
                  wait_kind_name (run_->last_wait_kind), (int) run_->done);
        const bool returned = run_->done;
        lock.unlock ();
        if (returned) {
            run_->thread->join ();
        } else {
            run_->thread->detach ();
            g_proxy_stuck = true;
        }
        TEST_FAIL_MESSAGE (message);
    }
}

#if defined __linux__
double thread_cpu_ms (clockid_t clock_)
{
    struct timespec ts;
    if (clock_gettime (clock_, &ts) != 0)
        return -1.0;
    return ts.tv_sec * 1000.0 + ts.tv_nsec / 1000000.0;
}
#endif

//  Waits for the proxy to return. While it has not returned, the proxy
//  thread's CPU time is sampled so a stuck proxy shows whether it sleeps or
//  spins.
void expect_proxy_returns (proxy_run_t *run_,
                           zlink_config_result_t expected_result_,
                           int expected_error_,
                           const char *case_name_)
{
#if defined __linux__
    clockid_t cpu_clock;
    const bool have_cpu_clock =
      pthread_getcpuclockid (run_->thread->native_handle (), &cpu_clock) == 0;
    const double cpu_start = have_cpu_clock ? thread_cpu_ms (cpu_clock) : -1.0;
#endif
    bool done = false;
    {
        std::unique_lock<std::mutex> lock (run_->mutex);
        for (int waited = 0; waited < deadline_ms && !done;
             waited += cpu_sample_ms) {
            done = run_->changed.wait_for (
              lock, std::chrono::milliseconds (cpu_sample_ms),
              [run_] { return run_->done; });
#if defined __linux__
            if (!done && have_cpu_clock)
                printf ("%s: not returned after %d ms, proxy thread cpu %.1f "
                        "ms since close\n",
                        case_name_, waited + cpu_sample_ms,
                        thread_cpu_ms (cpu_clock) - cpu_start);
#endif
        }
    }
    fflush (stdout);
    if (!done) {
        run_->thread->detach ();
        g_proxy_stuck = true;
        char message[128];
        snprintf (message, sizeof message,
                  "proxy did not return within %d ms after close", deadline_ms);
        TEST_FAIL_MESSAGE (message);
    }

    run_->thread->join ();
    delete run_->thread;
    run_->thread = NULL;
    TEST_ASSERT_EQUAL_INT (expected_result_, run_->result);
    TEST_ASSERT_EQUAL_INT (expected_error_, run_->error);
}

void close_if_open (void *socket_)
{
    if (socket_)
        TEST_ASSERT_SUCCESS_ERRNO (zlink_close (socket_));
}

void finish (proxy_run_t *run_, bool front_closed_, bool back_closed_)
{
    close_if_open (front_closed_ ? NULL : run_->front);
    close_if_open (back_closed_ ? NULL : run_->back);
    close_if_open (run_->front_peer);
    close_if_open (run_->back_peer);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_term (run_->ctx));
}
}

void setUp ()
{
    zlink::test_reset_proxy_state ();
}

void tearDown ()
{
    zlink::test_reset_proxy_state ();
    if (g_proxy_stuck) {
        //  A stuck proxy keeps its sockets pinned, so ctx_term would block
        //  the runner. The failure is already reported above.
        //  UNITY_END would not count the failure yet, so report it directly.
        printf ("\nproxy thread is stuck; exiting without context teardown\n"
                "FAIL\n");
        fflush (stdout);
        std::_Exit (1);
    }
}

//  P1: idle proxy blocked on POLLIN, frontend closed.
void test_frontend_close_releases_idle_proxy ()
{
    proxy_run_t run;
    start_proxy (&run, false, false, "p1");
    wait_for_proxy_wait_kind (&run, zlink::test_proxy_wait_in);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (run.front));
    expect_proxy_returns (&run, ZLINK_CONFIG_INVALID_STATE, ESHUTDOWN, "P1");
    finish (&run, true, false);
}

//  P2: idle proxy blocked on POLLIN, backend closed.
void test_backend_close_releases_idle_proxy ()
{
    proxy_run_t run;
    start_proxy (&run, false, false, "p2");
    wait_for_proxy_wait_kind (&run, zlink::test_proxy_wait_in);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (run.back));
    expect_proxy_returns (&run, ZLINK_CONFIG_INVALID_STATE, ESHUTDOWN, "P2");
    finish (&run, false, true);
}

//  P3: both sockets closed. Before the fix the proxy's wait set became empty
//  and the loop kept running; it must return instead.
void test_closing_both_sockets_releases_idle_proxy ()
{
    proxy_run_t run;
    start_proxy (&run, false, false, "p3");
    wait_for_proxy_wait_kind (&run, zlink::test_proxy_wait_in);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (run.front));
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (run.back));
    expect_proxy_returns (&run, ZLINK_CONFIG_INVALID_STATE, ESHUTDOWN, "P3");
    finish (&run, true, true);
}

//  P4: frontend readable and writable, backend has no peer, so the proxy waits
//  on the backend only. Closing the frontend must still wake it.
void test_frontend_close_releases_backend_only_wait ()
{
    proxy_run_t run;
    start_proxy (&run, true, false, "p4");
    wait_for_proxy_wait_kind (&run, zlink::test_proxy_wait_backend_only);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (run.front));
    expect_proxy_returns (&run, ZLINK_CONFIG_INVALID_STATE, ESHUTDOWN, "P4");
    finish (&run, true, false);
}

//  P5: mirror of P4, the proxy waits on the frontend only and the backend is
//  closed.
void test_backend_close_releases_frontend_only_wait ()
{
    proxy_run_t run;
    start_proxy (&run, false, true, "p5");
    wait_for_proxy_wait_kind (&run, zlink::test_proxy_wait_frontend_only);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_close (run.back));
    expect_proxy_returns (&run, ZLINK_CONFIG_INVALID_STATE, ESHUTDOWN, "P5");
    finish (&run, false, true);
}

//  P6: context shutdown keeps releasing the proxy with ETERM.
void test_context_shutdown_releases_idle_proxy ()
{
    proxy_run_t run;
    start_proxy (&run, false, false, "p6");
    wait_for_proxy_wait_kind (&run, zlink::test_proxy_wait_in);
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_shutdown (run.ctx));
    expect_proxy_returns (&run, ZLINK_CONFIG_INTERNAL_ERROR, ETERM, "P6");
    finish (&run, false, false);
}

//  An optional argument selects one case by function name, so each case can
//  be run on its own when an earlier case leaves a stuck proxy.
static const char *g_case_filter = NULL;
#define RUN_PROXY_CLOSE_CASE(fn)                                               \
    do {                                                                       \
        if (!g_case_filter || strcmp (g_case_filter, #fn) == 0)                \
            RUN_TEST (fn);                                                     \
    } while (false)

int main (int argc_, char **argv_)
{
    setup_test_environment ();
    if (argc_ > 1)
        g_case_filter = argv_[1];
    UNITY_BEGIN ();
    RUN_PROXY_CLOSE_CASE (test_frontend_close_releases_idle_proxy);
    RUN_PROXY_CLOSE_CASE (test_backend_close_releases_idle_proxy);
    RUN_PROXY_CLOSE_CASE (test_closing_both_sockets_releases_idle_proxy);
    RUN_PROXY_CLOSE_CASE (test_frontend_close_releases_backend_only_wait);
    RUN_PROXY_CLOSE_CASE (test_backend_close_releases_frontend_only_wait);
    RUN_PROXY_CLOSE_CASE (test_context_shutdown_releases_idle_proxy);
    return UNITY_END ();
}
