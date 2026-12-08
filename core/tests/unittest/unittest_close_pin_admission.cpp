/* SPDX-License-Identifier: MPL-2.0 */

#include "sockets/common/socket_public_handle.hpp"
#include "../testutil_unity.hpp"
#include "api/socket/socket_api_internal.hpp"
#include "api/socket/socket_request_reply_internal.hpp"
#include "api/socket/socket_request_reply_pending_internal.hpp"
#include "zlink.h"

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

void setUp () {}
void tearDown () {}

namespace
{
struct barrier_t
{
    std::mutex mutex;
    std::condition_variable cv;
    std::thread::id worker;
    bool pinned = false;
    bool released = false;
};

void after_pin (void *userdata_)
{
    barrier_t &barrier = *static_cast<barrier_t *> (userdata_);
    if (std::this_thread::get_id () != barrier.worker)
        return;
    std::unique_lock<std::mutex> lock (barrier.mutex);
    barrier.pinned = true;
    barrier.cv.notify_all ();
    barrier.cv.wait (lock, [&barrier] { return barrier.released; });
}

enum operation_t { reply_operation, request_operation, send_operation, publish_operation };

void run_close_between_pin_and_scope (operation_t operation_)
{
    void *context = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
    const zlink_socket_type_t type = operation_ == reply_operation ? ZLINK_SOCKET_ROUTER
                     : operation_ == publish_operation ? ZLINK_SOCKET_PUB
                                                       : ZLINK_SOCKET_DEALER;
    void *socket = zlink_socket (context, type);
    TEST_ASSERT_NOT_NULL (socket);
    zlink_msg_t part = {};
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&part, 1));
    zlink_routing_id_t rid = {};
    rid.size = 1;
    rid.data[0] = 'x';
    zlink_completion_id_t completion = 0;
    zlink_submit_result_t result = ZLINK_SUBMIT_OK;
    int submit_errno = 0;
    barrier_t barrier;
    zlink::socket_public_handle_t::set_acquire_hook (after_pin, &barrier);
    std::thread worker ([&] {
        barrier.worker = std::this_thread::get_id ();
        switch (operation_) {
        case reply_operation:
            result = zlink_reply (socket, &rid, 1, &part, 1);
            break;
        case request_operation:
            result = zlink_request (socket, NULL, &part, 1,
                                    ZLINK_SEND_FLAGS_DONTWAIT, 1000,
                                    NULL, &completion);
            break;
        case send_operation:
            result = zlink_send (socket, &part, 1,
                                 ZLINK_SEND_FLAGS_DONTWAIT, NULL, &completion);
            break;
        case publish_operation:
            result = zlink_publish (socket, "topic", &part, 1,
                                    ZLINK_SEND_FLAGS_DONTWAIT);
            break;
        }
        submit_errno = zlink_errno ();
    });
    {
        std::unique_lock<std::mutex> lock (barrier.mutex);
        barrier.cv.wait (lock, [&barrier] { return barrier.pinned; });
    }
    const zlink_close_result_t close_result = zlink_close (socket);
    const int close_errno = zlink_errno ();
    {
        std::lock_guard<std::mutex> lock (barrier.mutex);
        barrier.released = true;
    }
    barrier.cv.notify_all ();
    worker.join ();
    zlink::socket_public_handle_t::set_acquire_hook (NULL, NULL);

    if (close_result == ZLINK_CLOSE_BUSY) {
        TEST_ASSERT_EQUAL_INT (EBUSY, close_errno);
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (socket));
    } else {
        TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_result);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_TERMINATED, result);
        TEST_ASSERT_EQUAL_INT (ESHUTDOWN, submit_errno);
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
}

void test_reply_close_between_pin_and_scope ()
{
    run_close_between_pin_and_scope (reply_operation);
}

void test_request_close_between_pin_and_scope ()
{
    run_close_between_pin_and_scope (request_operation);
}

void test_send_close_between_pin_and_scope ()
{
    run_close_between_pin_and_scope (send_operation);
}

void test_publish_close_between_pin_and_scope ()
{
    run_close_between_pin_and_scope (publish_operation);
}

size_t pending_request_count (void *socket_)
{
    socket_handle_t handle = as_socket_handle (socket_);
    if (!handle.socket)
        return 0;
    const std::shared_ptr<zlink::socket_reqrep_internal::socket_request_reply_state_t>
      state = handle.socket->request_reply_state ();
    if (!state)
        return 0;
    std::lock_guard<std::mutex> lock (state->mutex);
    return state->pending_requests.size ();
}

struct close_gate_t
{
    std::mutex mutex;
    std::condition_variable cv;
    bool close_returned = false;
};

// Holds the failing request's pending erase until close has returned, so
// close's pending discard always precedes the erase.
void wait_close_before_failure_erase (
  const std::shared_ptr<zlink::socket_reqrep_internal::socket_request_reply_state_t> &,
  const zlink::socket_reqrep_internal::pending_request_identity_t &,
  void *userdata_)
{
    close_gate_t &gate = *static_cast<close_gate_t *> (userdata_);
    std::unique_lock<std::mutex> lock (gate.mutex);
    gate.cv.wait_for (lock, std::chrono::seconds (10),
                      [&gate] { return gate.close_returned; });
}

// A blocking DEALER request without a peer parks after its first fast attempt
// and releases its admission. The pending entry is created under admission,
// so a close that succeeds after the entry is visible was accepted while the
// request was parked. Close discards the pending entry without a completion,
// so the call must report TERMINATED/ESHUTDOWN, never OK without an id.
void test_parked_blocking_request_close_reports_shutdown ()
{
    close_gate_t gate;
    void *context = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
    void *socket = zlink_socket (context, ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (socket);
    const int send_timeout_ms = 5000;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (socket, ZLINK_OPT_SNDTIMEO, &send_timeout_ms,
                        sizeof (send_timeout_ms)));
    zlink_msg_t part = {};
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&part, 1));
    zlink_completion_id_t completion = 0;
    zlink_submit_result_t result = ZLINK_SUBMIT_OK;
    int submit_errno = 0;
    zlink::socket_reqrep_internal::test_set_request_submit_failure_before_erase_hook (
      &wait_close_before_failure_erase, &gate);
    std::thread worker ([&] {
        result = zlink_request (socket, NULL, &part, 1,
                                ZLINK_SEND_FLAGS_NONE, 1000, NULL,
                                &completion);
        submit_errno = zlink_errno ();
    });
    while (pending_request_count (socket) == 0)
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    zlink_close_result_t close_result = ZLINK_CLOSE_BUSY;
    while ((close_result = zlink_close (socket)) == ZLINK_CLOSE_BUSY)
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    {
        std::lock_guard<std::mutex> lock (gate.mutex);
        gate.close_returned = true;
    }
    gate.cv.notify_all ();
    worker.join ();
    zlink::socket_reqrep_internal::test_set_request_submit_failure_before_erase_hook (
      NULL, NULL);

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, close_result);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_TERMINATED, result);
    TEST_ASSERT_EQUAL_INT (ESHUTDOWN, submit_errno);
    TEST_ASSERT_EQUAL_UINT64 (0, completion);
    zlink_msg_close (&part);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
}

struct disconnect_remover_t
{
    bool removed = false;
};

// Runs the transport-pair disconnect resolver for the failing request while
// its submit failure is still unwinding: the resolver removes the pending
// entry and publishes the reserved completion.
void disconnect_before_failure_erase (
  const std::shared_ptr<zlink::socket_reqrep_internal::socket_request_reply_state_t>
    &state_,
  const zlink::socket_reqrep_internal::pending_request_identity_t &identity_,
  void *userdata_)
{
    disconnect_remover_t &remover = *static_cast<disconnect_remover_t *> (userdata_);
    const uint64_t pair_id = 101;
    const uint64_t pair_generation = 9;
    if (!zlink::socket_reqrep_internal::record_socket_pending_transport_pair_identity (
          state_, identity_, pair_id, pair_generation))
        return;
    zlink::socket_reqrep_internal::fail_pending_requests_for_transport_pair (
      state_, pair_id, pair_generation);
    remover.removed = true;
}

// When another resolver removed the pending entry first, that resolver
// publishes the reserved completion. The call therefore returns OK with the
// reserved completion id, and the completion arrives with that id.
void test_request_failure_after_disconnect_returns_completion_id ()
{
    void *context = zlink_ctx_new ();
    TEST_ASSERT_NOT_NULL (context);
    void *socket = zlink_socket (context, ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (socket);
    zlink_msg_t part = {};
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init_size (&part, 1));
    disconnect_remover_t remover;
    zlink::socket_reqrep_internal::test_set_request_submit_failure_before_erase_hook (
      &disconnect_before_failure_erase, &remover);
    zlink_completion_id_t completion_id = 0;
    const zlink_submit_result_t result =
      zlink_request (socket, NULL, &part, 1, ZLINK_SEND_FLAGS_DONTWAIT, 1000,
                     NULL, &completion_id);
    zlink::socket_reqrep_internal::test_set_request_submit_failure_before_erase_hook (
      NULL, NULL);

    TEST_ASSERT_TRUE (remover.removed);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, result);
    TEST_ASSERT_NOT_EQUAL (0, completion_id);
    zlink_completion_t completion;
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);
    zlink_recv_result_t recv_result = ZLINK_RECV_NO_DATA;
    for (int i = 0; i != 2000 && recv_result == ZLINK_RECV_NO_DATA; ++i) {
        recv_result = zlink_completion_recv (socket, &completion,
                                             ZLINK_RECV_FLAGS_DONTWAIT);
        if (recv_result == ZLINK_RECV_NO_DATA)
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, recv_result);
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, completion.kind);
    TEST_ASSERT_EQUAL_UINT64 (completion_id, completion.completion_id);
    TEST_ASSERT_NOT_EQUAL (ZLINK_REQUEST_OK, completion.request_result);
    zlink_completion_close (&completion);
    zlink_msg_close (&part);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (socket));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
}
}

int main ()
{
    UNITY_BEGIN ();
    RUN_TEST (test_reply_close_between_pin_and_scope);
    RUN_TEST (test_request_close_between_pin_and_scope);
    RUN_TEST (test_send_close_between_pin_and_scope);
    RUN_TEST (test_publish_close_between_pin_and_scope);
    RUN_TEST (test_parked_blocking_request_close_reports_shutdown);
    RUN_TEST (test_request_failure_after_disconnect_returns_completion_id);
    return UNITY_END ();
}
