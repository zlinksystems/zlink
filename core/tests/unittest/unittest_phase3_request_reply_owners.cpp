/* SPDX-License-Identifier: MPL-2.0 */

#include "contract_socket_pair_fixture.hpp"
#include "sockets/common/blocking_receive_test_hook.hpp"
#include "sockets/common/socket_public_handle.hpp"
#include "api/socket/part_helper_internal.hpp"
#include "api/socket/socket_request_reply_internal.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

namespace
{
const int kWaitMilliseconds = 3000;
const int kBlockedSubmitMilliseconds = 5000;

zlink::socket_base_t *as_socket (void *socket_)
{
    return as_socket_handle (socket_).socket;
}

struct completion_budget_barrier_t
{
    completion_budget_barrier_t () :
        socket (NULL),
        pair_id (0),
        generation (0),
        entered (false),
        released (false)
    {
    }

    bool wait_until_entered (int timeout_ms_)
    {
        std::unique_lock<std::mutex> lock (mutex);
        return changed.wait_for (
          lock, std::chrono::milliseconds (timeout_ms_),
          [this] { return entered; });
    }

    void release ()
    {
        std::lock_guard<std::mutex> lock (mutex);
        released = true;
        changed.notify_all ();
    }

    zlink::socket_base_t *socket;
    uint64_t pair_id;
    uint64_t generation;
    std::mutex mutex;
    std::condition_variable changed;
    bool entered;
    bool released;
};

struct lifecycle_turn_contention_t
{
    lifecycle_turn_contention_t () : contended (false) {}

    bool wait_until_contended (int timeout_ms_)
    {
        std::unique_lock<std::mutex> lock (mutex);
        return changed.wait_for (
          lock, std::chrono::milliseconds (timeout_ms_),
          [this] { return contended; });
    }

    std::mutex mutex;
    std::condition_variable changed;
    bool contended;
};

struct command_sync_probe_t
{
    explicit command_sync_probe_t (int expected_command_type_) :
        observed (false),
        all_commands_owned (true),
        expected_command_type (expected_command_type_)
    {
    }

    std::mutex mutex;
    bool observed;
    bool all_commands_owned;
    int expected_command_type;
};

struct one_shot_barrier_t
{
    one_shot_barrier_t () : entered (false), released (false), calls (0) {}

    bool wait_until_entered (int timeout_ms_)
    {
        std::unique_lock<std::mutex> lock (mutex);
        return changed.wait_for (lock, std::chrono::milliseconds (timeout_ms_),
                                 [this] { return entered; });
    }

    void release ()
    {
        std::lock_guard<std::mutex> lock (mutex);
        released = true;
        changed.notify_all ();
    }

    std::mutex mutex;
    std::condition_variable changed;
    bool entered;
    bool released;
    std::atomic<int> calls;
};

void wait_in_one_shot_barrier (one_shot_barrier_t *barrier_)
{
    barrier_->calls.fetch_add (1, std::memory_order_relaxed);
    std::unique_lock<std::mutex> lock (barrier_->mutex);
    barrier_->entered = true;
    barrier_->changed.notify_all ();
    barrier_->changed.wait (lock, [barrier_] { return barrier_->released; });
}

void completion_pull_before_wait_barrier_hook (void *userdata_)
{
    zlink::test_set_completion_pull_before_wait_hook (NULL, NULL);
    wait_in_one_shot_barrier (
      static_cast<one_shot_barrier_t *> (userdata_));
}

void request_source_consume_barrier_hook (void *userdata_)
{
    zlink::test_set_request_multipart_before_source_consume_hook (NULL, NULL);
    wait_in_one_shot_barrier (
      static_cast<one_shot_barrier_t *> (userdata_));
}

struct receive_source_disconnect_t
{
    zlink::pipe_t *pipe;
    bool invoked;
};

void disconnect_source_after_receive (void *userdata_)
{
    receive_source_disconnect_t *const disconnect =
      static_cast<receive_source_disconnect_t *> (userdata_);
    disconnect->pipe->terminate (false);
    disconnect->invoked = true;
}

struct option_on_free_probe_t
{
    explicit option_on_free_probe_t (void *socket_) :
        socket (socket_), calls (0), result (ZLINK_CONFIG_INTERNAL_ERROR)
    {
    }

    void *socket;
    std::atomic<int> calls;
    std::atomic<int> result;
};

void set_send_hwm_on_free (void *, void *hint_)
{
    option_on_free_probe_t *const probe =
      static_cast<option_on_free_probe_t *> (hint_);
    const uint64_t hwm = 8192;
    probe->result.store (
      zlink_set_option (probe->socket, ZLINK_OPT_SNDHWM, &hwm, sizeof (hwm)),
      std::memory_order_release);
    probe->calls.fetch_add (1, std::memory_order_release);
}

void set_receive_timeout_on_free (void *, void *hint_)
{
    option_on_free_probe_t *const probe =
      static_cast<option_on_free_probe_t *> (hint_);
    const int timeout_ms = 75;
    probe->result.store (
      zlink_set_option (probe->socket, ZLINK_OPT_RCVTIMEO, &timeout_ms,
                        sizeof (timeout_ms)),
      std::memory_order_release);
    probe->calls.fetch_add (1, std::memory_order_release);
}

void completion_budget_barrier_hook (zlink::socket_base_t *socket_,
                                     zlink::pipe_t *pipe_, void *userdata_)
{
    completion_budget_barrier_t *const barrier =
      static_cast<completion_budget_barrier_t *> (userdata_);
    if (!barrier || socket_ != barrier->socket || !pipe_
        || pipe_->get_transport_pair_id () != barrier->pair_id
        || pipe_->get_transport_pair_generation () != barrier->generation)
        return;

    //  One-shot before blocking: no later drain can retain stack userdata if a
    //  test assertion aborts after this exact owner turn is released.
    zlink::socket_reqrep_internal::
      test_set_completion_pipe_budget_exhausted_hook (NULL, NULL);
    std::unique_lock<std::mutex> lock (barrier->mutex);
    barrier->entered = true;
    barrier->changed.notify_all ();
    barrier->changed.wait (lock, [barrier] { return barrier->released; });
}

void observe_lifecycle_turn_contention (void *userdata_)
{
    lifecycle_turn_contention_t *const contention =
      static_cast<lifecycle_turn_contention_t *> (userdata_);
    if (!contention)
        return;

    {
        std::lock_guard<std::mutex> lock (contention->mutex);
        contention->contended = true;
    }
    contention->changed.notify_all ();
}

void observe_command_sync_probe (void *userdata_, int command_type_,
                                 bool,
                                 bool public_api_sync_owned_)
{
    command_sync_probe_t *const probe =
      static_cast<command_sync_probe_t *> (userdata_);
    if (!probe || command_type_ != probe->expected_command_type)
        return;

    std::lock_guard<std::mutex> lock (probe->mutex);
    probe->observed = true;
    probe->all_commands_owned =
      probe->all_commands_owned && public_api_sync_owned_;
}

bool should_run_phase3_request_test (const char *name_)
{
    const char *const selected = getenv ("ZLINK_TEST_CASE");
    return !selected || !*selected || strcmp (selected, name_) == 0;
}

bool try_init_part (zlink_msg_t *part_, const char *payload_)
{
    const size_t size = strlen (payload_);
    if (zlink_msg_init_size (part_, size) != ZLINK_CONFIG_OK)
        return false;
    if (size != 0)
        memcpy (zlink_msg_data (part_), payload_, size);
    return true;
}

void init_part (zlink_msg_t *part_, const char *payload_)
{
    TEST_ASSERT_TRUE (try_init_part (part_, payload_));
}

std::string part_string (zlink_msg_t *part_)
{
    return std::string (static_cast<const char *> (zlink_msg_data (part_)),
                        zlink_msg_size (part_));
}

void assert_part_consumed (zlink_msg_t *part_)
{
    TEST_ASSERT_EQUAL_UINT64 (0, zlink_msg_size (part_));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (part_));
}

void set_routing_id_text (void *socket_, const char *value_)
{
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_routing_id (socket_, value_, strlen (value_)));
}

zlink_completion_id_t send_public_request (void *dealer_, const char *payload_,
                                           uint32_t timeout_ms_ = 120000)
{
    zlink_msg_t request;
    init_part (&request, payload_);
    zlink_completion_id_t completion_id = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_request (dealer_, NULL, &request, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                     timeout_ms_, NULL, &completion_id));
    TEST_ASSERT_NOT_EQUAL (0, completion_id);
    assert_part_consumed (&request);
    return completion_id;
}

zlink_routing_id_t make_rid (const char *value_)
{
    zlink_routing_id_t rid;
    memset (&rid, 0, sizeof (rid));
    const size_t size = strlen (value_);
    TEST_ASSERT_TRUE (size <= sizeof (rid.data));
    rid.size = static_cast<uint8_t> (size);
    if (size != 0)
        memcpy (rid.data, value_, size);
    return rid;
}

void init_empty_completion (zlink_completion_t *completion_)
{
    memset (completion_, 0, sizeof (*completion_));
    completion_->struct_size = sizeof (*completion_);
}

void assert_empty_completion (const zlink_completion_t &completion_)
{
    TEST_ASSERT_EQUAL_UINT32 (sizeof (zlink_completion_t),
                              completion_.struct_size);
    TEST_ASSERT_EQUAL_INT (0, completion_.kind);
    TEST_ASSERT_EQUAL_UINT64 (0, completion_.completion_id);
    TEST_ASSERT_NULL (completion_.user_context);
    TEST_ASSERT_EQUAL_UINT (0, completion_.peer_rid.size);
    TEST_ASSERT_EQUAL_INT (0, completion_.send_result);
    TEST_ASSERT_EQUAL_INT (0, completion_.send_terminal_errno);
    TEST_ASSERT_EQUAL_INT (0, completion_.request_result);
    TEST_ASSERT_NULL (completion_.reply_parts);
    TEST_ASSERT_EQUAL_UINT64 (0, completion_.reply_part_count);
}

zlink_completion_t receive_completion_now (void *socket_)
{
    contract_socket_pair_t::pump_owner (as_socket (socket_));
    zlink::socket_reqrep_internal::completion_discard_t discard;
    {
        zlink::completion_drain_scope_t completion_owner (as_socket (socket_),
                                                           &discard);
        as_socket (socket_)->process_ready_completion_pipes ();
    }
    zlink::socket_reqrep_internal::release_completion_discard (&discard);
    zlink_completion_t completion;
    init_empty_completion (&completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
      zlink_completion_recv (socket_, &completion, ZLINK_RECV_FLAGS_DONTWAIT));
    return completion;
}


struct router_part_t
{
    zlink_routing_id_t source_rid;
    zlink_reply_token_t reply_token;
    std::string payload;
};

router_part_t receive_router_part_now (void *router_)
{
    contract_socket_pair_t::pump_owner (as_socket (router_));
    const zlink_routing_id_t *source_rid = NULL;
    zlink_reply_token_t token = 0;
    zlink_msg_t part;
    size_t part_count = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
      zlink_router_recv (router_, &source_rid, &token, &part, 1,
                         &part_count, ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_NOT_NULL (source_rid);
    TEST_ASSERT_EQUAL_UINT64 (1, part_count);
    router_part_t received;
    received.source_rid = *source_rid;
    received.reply_token = token;
    received.payload = part_string (&part);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
    return received;
}

void assert_ready_pair (void *socket_, void *first_peer_, void *second_peer_,
                        const zlink_routing_id_t &rid_, uint64_t *pair_out_,
                        uint64_t *generation_out_)
{
    contract_socket_pair_t::pump_owner (as_socket (first_peer_));
    contract_socket_pair_t::pump_owner (as_socket (second_peer_));
    contract_socket_pair_t::pump_owner (as_socket (socket_));
    zlink_routed_submit_target_t target;
    memset (&target, 0, sizeof (target));
    TEST_ASSERT_EQUAL_INT (0,
      as_socket (socket_)->select_routed_submit_target (&rid_, &target));
    TEST_ASSERT_NOT_EQUAL (0, target.transport_pair_id);
    TEST_ASSERT_NOT_EQUAL (0, target.transport_pair_generation);
    TEST_ASSERT_NOT_NULL (as_socket (socket_)->test_pair_pipe (
      target.transport_pair_id, target.transport_pair_generation, false));
    TEST_ASSERT_NOT_NULL (as_socket (socket_)->test_pair_pipe (
      target.transport_pair_id, target.transport_pair_generation, true));
    *pair_out_ = target.transport_pair_id;
    *generation_out_ = target.transport_pair_generation;
}

void assert_completion_pair_queued (void *socket_, uint64_t pair_id_,
                                    uint64_t generation_)
{
    contract_socket_pair_t::pump_owner (as_socket (socket_));
    TEST_ASSERT_TRUE (as_socket (socket_)->test_completion_pair_queued (
      pair_id_, generation_));
}



bool completion_lane_detached (void *socket_, uint64_t pair_id_,
                               uint64_t generation_)
{
    contract_socket_pair_t::pump_owner (as_socket (socket_));
    return !as_socket (socket_)->test_pair_pipe (pair_id_, generation_, true);
}

zlink_completion_id_t send_router_request_to (
  void *router_, const zlink_routing_id_t &target_, const char *payload_,
  void *user_context_)
{
    zlink_msg_t request;
    init_part (&request, payload_);
    zlink_completion_id_t completion_id = 0;
    TEST_ASSERT_EQUAL_INT_MESSAGE (
      ZLINK_SUBMIT_OK,
      zlink_request (router_, &target_, &request, 1, ZLINK_SEND_FLAGS_NONE,
                     120000, user_context_, &completion_id), payload_);
    TEST_ASSERT_NOT_EQUAL (0, completion_id);
    assert_part_consumed (&request);
    return completion_id;
}

void receive_dealer_data_now (void *dealer_, const char *expected_)
{
    contract_socket_pair_t::pump_owner (as_socket (dealer_));
    zlink_msg_t part;
    size_t part_count = 0;
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK,
      zlink_recv (dealer_, NULL, &part, 1, &part_count,
                  ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (1, part_count);
    TEST_ASSERT_EQUAL_STRING (expected_, part_string (&part).c_str ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
}

void prime_router_dealer_route (void *dealer_, void *router_)
{
    zlink_msg_t prime;
    init_part (&prime, "prime");
    zlink_completion_id_t completion_id = UINT64_MAX;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer_, &prime, 1, ZLINK_SEND_FLAGS_NONE, NULL,
                  &completion_id));
    TEST_ASSERT_EQUAL_UINT64 (0, completion_id);
    assert_part_consumed (&prime);

    const router_part_t received = receive_router_part_now (router_);
    TEST_ASSERT_EQUAL_UINT64 (0, received.reply_token);
    TEST_ASSERT_EQUAL_STRING ("prime", received.payload.c_str ());
}

struct cyclic_reply_worker_result_t
{
    cyclic_reply_worker_result_t () :
        received (0),
        replied (0),
        recv_result (ZLINK_RECV_OK),
        recv_errno (0),
        reply_result (ZLINK_SUBMIT_OK),
        reply_errno (0)
    {
    }

    size_t received;
    size_t replied;
    zlink_recv_result_t recv_result;
    int recv_errno;
    zlink_submit_result_t reply_result;
    int reply_errno;
};

struct cyclic_reply_worker_sync_t
{
    cyclic_reply_worker_sync_t () : reply_attempts (0) {}

    void note_reply_attempt ()
    {
        std::lock_guard<std::mutex> lock (mutex);
        ++reply_attempts;
        changed.notify_all ();
    }

    bool wait_for_reply_attempt (size_t expected_, int timeout_ms_)
    {
        std::unique_lock<std::mutex> lock (mutex);
        return changed.wait_for (
          lock, std::chrono::milliseconds (timeout_ms_),
          [this, expected_] { return reply_attempts >= expected_; });
    }

    std::mutex mutex;
    std::condition_variable changed;
    size_t reply_attempts;
};

struct cyclic_request_submit_result_t
{
    cyclic_request_submit_result_t () :
        init_result (ZLINK_CONFIG_INTERNAL_ERROR),
        submit_result (ZLINK_SUBMIT_INTERNAL_ERROR),
        submit_errno (0),
        completion_id (0),
        consumed (false),
        close_result (ZLINK_CONFIG_INTERNAL_ERROR)
    {
    }

    zlink_config_result_t init_result;
    zlink_submit_result_t submit_result;
    int submit_errno;
    zlink_completion_id_t completion_id;
    bool consumed;
    zlink_config_result_t close_result;
};

cyclic_request_submit_result_t submit_cyclic_request (
  void *dealer_, size_t payload_size_, uint32_t request_timeout_ms_)
{
    cyclic_request_submit_result_t result;
    zlink_msg_t request;
    result.init_result = zlink_msg_init_size (&request, payload_size_);
    if (result.init_result != ZLINK_CONFIG_OK) {
        result.submit_errno = zlink_errno ();
        return result;
    }
    memset (zlink_msg_data (&request), 'q', payload_size_);
    errno = 0;
    result.submit_result = zlink_request (
      dealer_, NULL, &request, 1, ZLINK_SEND_FLAGS_NONE,
      request_timeout_ms_, NULL, &result.completion_id);
    result.submit_errno = zlink_errno ();
    result.consumed = zlink_msg_size (&request) == 0;
    result.close_result = zlink_msg_close (&request);
    return result;
}

bool wait_for_hwm_credit_waiter (zlink::pipe_t *pipe_, int timeout_ms_,
                                 uint64_t *in_flight_bytes_out_)
{
    if (in_flight_bytes_out_)
        *in_flight_bytes_out_ = 0;
    if (!pipe_)
        return false;

    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (timeout_ms_);
    do {
        bool active = true;
        bool hwm_full = false;
        bool byte_credit_waiter = false;
        uint64_t in_flight_bytes = 0;
        pipe_->test_flow_probe (&active, &hwm_full, NULL,
                                &byte_credit_waiter, &in_flight_bytes);
        if (!active && hwm_full && byte_credit_waiter) {
            if (in_flight_bytes_out_)
                *in_flight_bytes_out_ = in_flight_bytes;
            return true;
        }
        std::this_thread::yield ();
    } while (std::chrono::steady_clock::now () < deadline);
    return false;
}

void run_cyclic_reply_worker (void *router_, size_t request_count_,
                              size_t payload_size_,
                              cyclic_reply_worker_sync_t *sync_,
                              cyclic_reply_worker_result_t *result_)
{
    for (size_t i = 0; i != request_count_; ++i) {
        const zlink_routing_id_t *source_rid = NULL;
        zlink_reply_token_t reply_token = 0;
        zlink_msg_t request;
        if (zlink_msg_init (&request) != ZLINK_CONFIG_OK) {
            result_->recv_result = ZLINK_RECV_INTERNAL_ERROR;
            result_->recv_errno = zlink_errno ();
            return;
        }
        size_t part_count = 0;
        result_->recv_result = zlink_router_recv (
          router_, &source_rid, &reply_token, &request, 1, &part_count,
          ZLINK_RECV_FLAGS_NONE);
        result_->recv_errno = zlink_errno ();
        if (result_->recv_result != ZLINK_RECV_OK || !source_rid
            || reply_token == 0 || part_count != 1) {
            return;
        }
        ++result_->received;
        zlink_msg_close (&request);

        zlink_msg_t reply;
        if (zlink_msg_init_size (&reply, payload_size_) != ZLINK_CONFIG_OK) {
            result_->reply_result = ZLINK_SUBMIT_INTERNAL_ERROR;
            result_->reply_errno = zlink_errno ();
            return;
        }
        memset (zlink_msg_data (&reply), 'r', payload_size_);
        sync_->note_reply_attempt ();
        result_->reply_result = zlink_reply (
          router_, source_rid, reply_token, &reply, 1);
        result_->reply_errno = zlink_errno ();
        zlink_msg_close (&reply);
        if (result_->reply_result != ZLINK_SUBMIT_OK)
            return;
        ++result_->replied;
    }
}

// Ends the pair of dealer_ and lets its router finish the pipe termination.
bool close_and_wait_for_reply_targets (
  void *router_,
  void *dealer_,
  const std::shared_ptr<zlink::socket_reqrep_internal::socket_request_reply_state_t> &state_,
  size_t expected_slots_)
{
    test_context_socket_close_zero_linger (dealer_);
    return zlink_test_wait_until (kWaitMilliseconds, [&] {
        zlink_pollitem_t item = {router_, 0, ZLINK_POLLIN, 0};
        (void) zlink_poll (&item, 1, 0, NULL);
        std::lock_guard<std::mutex> lock (state_->mutex);
        return state_->reply_target_slots == expected_slots_;
    });
}

void test_pair_end_returns_idle_and_checked_out_reply_capacity ()
{
    namespace reqrep = zlink::socket_reqrep_internal;
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    set_routing_id_text (dealer, "reply-pair-end-peer");
    set_routing_id_text (router, "reply-pair-end-router");
    contract_socket_pair_t pair (dealer, router);
    (void) send_public_request (dealer, "checked-out");
    const router_part_t checked_out = receive_router_part_now (router);
    (void) send_public_request (dealer, "idle");
    const router_part_t idle = receive_router_part_now (router);

    const std::shared_ptr<reqrep::socket_request_reply_state_t> state =
      as_socket (router)->request_reply_state ();
    reqrep::router_reply_target_t target;
    {
        std::lock_guard<std::mutex> lock (state->mutex);
        TEST_ASSERT_EQUAL_UINT64 (2, state->reply_target_slots);
        TEST_ASSERT_EQUAL_INT (
          reqrep::router_reply_target_take_ok,
          reqrep::take_router_reply_target_locked (state.get (), checked_out.reply_token,
                                                   &checked_out.source_rid, &target));
    }
    TEST_ASSERT_TRUE (close_and_wait_for_reply_targets (router, dealer, state, 1));
    {
        std::lock_guard<std::mutex> lock (state->mutex);
        TEST_ASSERT_EQUAL_UINT64 (1, state->reply_target_checkouts);
        TEST_ASSERT_TRUE (state->router_reply_targets.find (idle.reply_token)
                          == state->router_reply_targets.end ());
    }

    // A submit that fails for another reason must not bring the token back.
    reqrep::restore_router_reply_target (state, checked_out.reply_token);
    target.pipe->release_lifetime_ref ();
    {
        std::lock_guard<std::mutex> lock (state->mutex);
        TEST_ASSERT_EQUAL_UINT64 (0, state->reply_target_slots);
        TEST_ASSERT_EQUAL_UINT64 (0, state->reply_target_checkouts);
        TEST_ASSERT_TRUE (state->router_reply_targets.empty ());
        for (size_t i = 0;
             i != reqrep::socket_request_reply_state_t::router_reply_alias_bucket_count; ++i)
            TEST_ASSERT_NULL (state->router_reply_alias_buckets[i]);
    }
    test_context_socket_close_zero_linger (router);
}

void test_pair_end_redrives_request_blocked_on_reply_capacity ()
{
    namespace reqrep = zlink::socket_reqrep_internal;
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *holder = test_context_socket (ZLINK_SOCKET_DEALER);
    void *blocked = test_context_socket (ZLINK_SOCKET_DEALER);
    const char *const endpoint = "inproc://reply-pair-end-redrive";
    set_routing_id_text (holder, "reply-capacity-holder");
    set_routing_id_text (blocked, "reply-capacity-blocked");
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (holder, endpoint));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (blocked, endpoint));
    zlink_pollitem_t item = {router, 0, ZLINK_POLLIN, 0};
    (void) send_public_request (holder, "holder");
    TEST_ASSERT_EQUAL_INT (1, zlink_poll (&item, 1, kWaitMilliseconds, NULL));
    TEST_ASSERT_NOT_EQUAL (0, receive_router_part_now (router).reply_token);

    // Fill the registry around the one real token.
    const std::shared_ptr<reqrep::socket_request_reply_state_t> state =
      as_socket (router)->request_reply_state ();
    {
        std::lock_guard<std::mutex> lock (state->mutex);
        TEST_ASSERT_EQUAL_UINT64 (1, state->reply_target_slots);
        state->reply_target_slots = reqrep::max_reply_target_slots;
    }
    (void) send_public_request (blocked, "blocked");
    TEST_ASSERT_EQUAL_INT (0, zlink_poll (&item, 1, 50, NULL));

    test_context_socket_close_zero_linger (holder);
    TEST_ASSERT_EQUAL_INT (1, zlink_poll (&item, 1, kWaitMilliseconds, NULL));
    const router_part_t request = receive_router_part_now (router);
    TEST_ASSERT_EQUAL_STRING ("blocked", request.payload.c_str ());
    TEST_ASSERT_NOT_EQUAL (0, request.reply_token);
    {
        std::lock_guard<std::mutex> lock (state->mutex);
        TEST_ASSERT_EQUAL_UINT64 (reqrep::max_reply_target_slots, state->reply_target_slots);
        TEST_ASSERT_EQUAL_UINT64 (1, state->router_reply_targets.size ());
        state->reply_target_slots = state->router_reply_targets.size ();
    }
    test_context_socket_close_zero_linger (blocked);
    test_context_socket_close_zero_linger (router);
}

void end_pipe_after_prefix (void *pipe_)
{
    static_cast<zlink::pipe_t *> (pipe_)->terminate (false);
}

// The pair ends between the lookup of its pipe and the last write.
void test_pair_end_inside_reply_write_is_not_connected ()
{
    namespace reqrep = zlink::socket_reqrep_internal;
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    set_routing_id_text (dealer, "reply-write-end-peer");
    set_routing_id_text (router, "reply-write-end-router");
    contract_socket_pair_t pair (dealer, router);
    (void) send_public_request (dealer, "ends-inside-write");
    const router_part_t request = receive_router_part_now (router);
    const std::shared_ptr<reqrep::socket_request_reply_state_t> state =
      as_socket (router)->request_reply_state ();
    zlink::pipe_t *pipe = NULL;
    {
        std::lock_guard<std::mutex> lock (state->mutex);
        pipe = state->router_reply_targets.find (request.reply_token)->second.pipe;
    }

    zlink_msg_t reply[2];
    init_part (&reply[0], "prefix");
    init_part (&reply[1], "final");
    reqrep::test_set_request_reply_write_after_prefix_hook (&end_pipe_after_prefix, pipe);
    const zlink_submit_result_t result =
      zlink_reply (router, &request.source_rid, request.reply_token, reply, 2);
    const int error = zlink_errno ();
    reqrep::test_set_request_reply_write_after_prefix_hook (NULL, NULL);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_CONNECTED, result);
    TEST_ASSERT_EQUAL_INT (ENOTCONN, error);
    {
        std::lock_guard<std::mutex> lock (state->mutex);
        TEST_ASSERT_TRUE (state->router_reply_targets.empty ());
        TEST_ASSERT_EQUAL_UINT64 (0, state->reply_target_slots);
    }
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

// The wait of a reply can expire while another turn owner applies the recovery
// of its pair. The reply then succeeds, and on its own pair, not the selected
// one.
void test_expired_reply_finds_recovery_applied_before_its_turn ()
{
    namespace reqrep = zlink::socket_reqrep_internal;
    // Long enough for a busy host to see the reply wait before it times out.
    const int timeout_ms = 1000;
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    const char *const endpoint = "inproc://reply-timeout-recovery";
    const int handover = ZLINK_RID_DUPLICATE_HANDOVER;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_RID_DUPLICATE_POLICY, &handover, sizeof (handover)));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (router, ZLINK_OPT_SNDTIMEO,
                                                              &timeout_ms, sizeof (timeout_ms)));
    TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router, endpoint));
    zlink_pollitem_t input = {router, 0, ZLINK_POLLIN, 0};

    // The second socket takes the RID over, and both of them are paused.
    void *dealers[2];
    zlink::pipe_t *pipes[2];
    router_part_t request;
    std::shared_ptr<reqrep::socket_request_reply_state_t> state;
    for (int i = 1; i >= 0; --i) {
        dealers[i] = test_context_socket (ZLINK_SOCKET_DEALER);
        set_routing_id_text (dealers[i], "reply-timeout-peer");
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealers[i], endpoint));
        (void) send_public_request (dealers[i], "blocked");
        TEST_ASSERT_EQUAL_INT (1, zlink_poll (&input, 1, kWaitMilliseconds, NULL));
        const router_part_t received = receive_router_part_now (router);
        if (i == 1)
            request = received;
        state = as_socket (router)->request_reply_state ();
        std::lock_guard<std::mutex> lock (state->mutex);
        pipes[i] = state->router_reply_targets.find (received.reply_token)->second.pipe;
    }
    for (int i = 0; i != 2; ++i) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (
                                                  dealers[i], ZLINK_RECEIVE_FLOW_PAUSED));
        TEST_ASSERT_TRUE (zlink_test_wait_until (kWaitMilliseconds, [&] {
            (void) zlink_poll (&input, 1, 0, NULL);
            return pipes[i]->remote_flow_paused ();
        }));
    }

    zlink_submit_result_t result = ZLINK_SUBMIT_INTERNAL_ERROR;
    std::thread waiter ([&] {
        zlink_msg_t reply;
        init_part (&reply, "blocked-reply");
        result = zlink_reply (router, &request.source_rid, request.reply_token, &reply, 1);
        zlink_msg_close (&reply);
    });
    // A free turn with the token checked out means that the reply waits.
    std::optional<zlink::socket_public_send_scope_t> turn;
    const bool waiting = zlink_test_wait_until (kWaitMilliseconds, [&] {
        if (!as_socket (router)->begin_complete_send_scope (&turn))
            return false;
        bool checked_out = false;
        {
            std::lock_guard<std::mutex> lock (state->mutex);
            checked_out = state->reply_target_checkouts == 1;
        }
        if (!checked_out)
            turn.reset ();
        return checked_out;
    });
    // Past the deadline of the reply, which needs this turn to return.
    std::this_thread::sleep_for (std::chrono::milliseconds (timeout_ms + 500));
    (void) zlink_socket_set_receive_flow_state (dealers[1], ZLINK_RECEIVE_FLOW_RUNNING);
    const bool resumed = zlink_test_wait_until (kWaitMilliseconds, [&] {
        (void) as_socket (router)->process_submit_commands ();
        return !pipes[1]->remote_flow_paused ();
    });
    turn.reset ();
    waiter.join ();

    TEST_ASSERT_TRUE (waiting);
    TEST_ASSERT_TRUE (resumed);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, result);
    // The command owner of the dealer delivers the completion in its own time.
    zlink_completion_t completion;
    init_empty_completion (&completion);
    TEST_ASSERT_TRUE (zlink_test_wait_until_step (kWaitMilliseconds, 1, [&] {
        return zlink_completion_recv (dealers[1], &completion, ZLINK_RECV_FLAGS_DONTWAIT)
               == ZLINK_RECV_OK;
    }));
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
    zlink_completion_close (&completion);
    for (int i = 0; i != 2; ++i)
        test_context_socket_close_zero_linger (dealers[i]);
    test_context_socket_close_zero_linger (router);
}

void test_logical_rid_revoke_returns_checked_out_reply_capacity_once ()
{
    namespace reqrep = zlink::socket_reqrep_internal;
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    set_routing_id_text (dealer, "reply-revoke-capacity-peer");
    set_routing_id_text (router, "reply-revoke-capacity-router");
    contract_socket_pair_t pair (dealer, router);

    const zlink_completion_id_t request_id =
      send_public_request (dealer, "reply-revoke-capacity-request");
    TEST_ASSERT_NOT_EQUAL (0, request_id);
    const router_part_t request = receive_router_part_now (router);
    TEST_ASSERT_NOT_EQUAL (0, request.reply_token);

    const std::shared_ptr<reqrep::socket_request_reply_state_t> state =
      as_socket (router)->request_reply_state ();
    TEST_ASSERT_NOT_NULL (state.get ());
    reqrep::router_reply_target_t checked_out_target;
    {
        std::lock_guard<std::mutex> lock (state->mutex);
        TEST_ASSERT_EQUAL_UINT64 (1, state->reply_target_slots);
        TEST_ASSERT_EQUAL_UINT64 (0, state->reply_target_checkouts);
        TEST_ASSERT_EQUAL_INT (
          reqrep::router_reply_target_take_ok,
          reqrep::take_router_reply_target_locked (
            state.get (), request.reply_token, &request.source_rid,
            &checked_out_target));
        TEST_ASSERT_EQUAL_UINT64 (1, state->reply_target_slots);
        TEST_ASSERT_EQUAL_UINT64 (1, state->reply_target_checkouts);
    }
    TEST_ASSERT_NOT_NULL (checked_out_target.pipe);

    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK, zlink_disconnect_rid (router, &request.source_rid));
    // Repeating the logical revoke must not return the same public capacity
    // or checkout twice while the late submit owner still holds its pin.
    reqrep::revoke_router_reply_targets_for_rid (state,
                                                  &request.source_rid);
    reqrep::revoke_router_reply_targets_for_rid (state,
                                                  &request.source_rid);
    {
        std::lock_guard<std::mutex> lock (state->mutex);
        TEST_ASSERT_EQUAL_UINT64 (0, state->reply_target_slots);
        TEST_ASSERT_EQUAL_UINT64 (0, state->reply_target_checkouts);
        reqrep::reply_target_store_t<reqrep::router_reply_target_t>::iterator
          target = state->router_reply_targets.find (request.reply_token);
        TEST_ASSERT_TRUE (target != state->router_reply_targets.end ());
        TEST_ASSERT_TRUE (target->second.checked_out);
        TEST_ASSERT_TRUE (target->second.revoked);
    }

    // The owner that checked out the target finishes after revocation. Its
    // late commit erases only the tombstone because capacity was returned by
    // the first revoke.
    reqrep::commit_router_reply_target (state, request.reply_token);
    checked_out_target.pipe->release_lifetime_ref ();
    checked_out_target.pipe = NULL;
    {
        std::lock_guard<std::mutex> lock (state->mutex);
        TEST_ASSERT_EQUAL_UINT64 (0, state->reply_target_slots);
        TEST_ASSERT_EQUAL_UINT64 (0, state->reply_target_checkouts);
        TEST_ASSERT_TRUE (
          state->router_reply_targets.find (request.reply_token)
          == state->router_reply_targets.end ());
    }

    zlink_msg_t stale_reply;
    init_part (&stale_reply, "reply-after-revoke");
    errno = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_NOT_FOUND,
      zlink_reply (router, &request.source_rid, request.reply_token,
                   &stale_reply, 1));
    TEST_ASSERT_EQUAL_INT (ENOENT, zlink_errno ());
    assert_part_consumed (&stale_reply);

    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

void test_router_reply_whole_record_runtime_failure_retains_token ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (router);
    TEST_ASSERT_NOT_NULL (dealer);
    set_routing_id_text (dealer, "reply-final-eio-peer");

    set_routing_id_text (router, "unit-router");
    contract_socket_pair_t pair (dealer, router);
    TEST_ASSERT_TRUE (pair.cores[0]->acquire_completion_poller (&pair));

    const zlink_completion_id_t request_id =
      send_public_request (dealer, "reply-final-eio-request");
    const router_part_t request = receive_router_part_now (router);
    TEST_ASSERT_NOT_EQUAL (0, request.reply_token);

    option_on_free_probe_t free_probe (router);
    char prefix_payload[] = "discarded-eio-prefix";
    zlink_msg_t failed_reply[2];
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_msg_init_data (&failed_reply[0], prefix_payload,
                           sizeof (prefix_payload) - 1,
                           set_send_hwm_on_free, &free_probe));
    init_part (&failed_reply[1], "eio-final");
    zlink::socket_reqrep_internal::
      test_set_request_reply_write_failure_after_prefix (true);
    errno = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_INTERNAL_ERROR,
      zlink_reply (router, &request.source_rid, request.reply_token,
                   failed_reply, 2));
    TEST_ASSERT_EQUAL_INT (EIO, zlink_errno ());
    assert_part_consumed (&failed_reply[0]);
    assert_part_consumed (&failed_reply[1]);
    TEST_ASSERT_EQUAL_INT (1,
                           free_probe.calls.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, free_probe.result.load (std::memory_order_acquire));

    // Rollback emptied the completion pipe; a fresh reply proves that EIO
    // released the checkout while retaining the live token.
    zlink_msg_t retry;
    init_part (&retry, "fresh-reply-after-eio");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_reply (router, &request.source_rid, request.reply_token, &retry,
                   1));
    assert_part_consumed (&retry);

    zlink_completion_t completion = receive_completion_now (dealer);
    TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, completion.kind);
    TEST_ASSERT_EQUAL_UINT64 (request_id, completion.completion_id);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
    TEST_ASSERT_EQUAL_UINT64 (1, completion.reply_part_count);
    TEST_ASSERT_EQUAL_STRING (
      "fresh-reply-after-eio",
      part_string (&completion.reply_parts[0]).c_str ());
    zlink_completion_close (&completion);

    pair.cores[0]->release_completion_poller (&pair);
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

void check_multipart_reply_final_hwm (bool recover_credit_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set (get_test_context (), ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0));
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    const uint64_t hwm = 1024;
    const int sndtimeo = recover_credit_ ? kWaitMilliseconds : 100;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_set_option (router, ZLINK_OPT_SNDTIMEO, &sndtimeo, sizeof (sndtimeo)));
    contract_socket_pair_t pair (dealer, router, 1, 1, true, hwm);
    TEST_ASSERT_TRUE (pair.cores[0]->acquire_completion_poller (&pair));

    const zlink_completion_id_t request_id =
      send_public_request (dealer, "multipart-credit-request");
    const router_part_t request = receive_router_part_now (router);
    TEST_ASSERT_NOT_EQUAL (0, request.reply_token);

    const std::string payload (512, 'b');
    zlink_msg_t filler;
    init_part (&filler, payload.c_str ());
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, zlink_send_rid (router, &request.source_rid, &filler, 1,
                                                            ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    assert_part_consumed (&filler);

    zlink_msg_t reply[2];
    init_part (&reply[0], "prefix");
    init_part (&reply[1], payload.c_str ());
    uint64_t in_flight_bytes = 0;
    pair.application[1]->test_flow_probe (NULL, NULL, NULL, NULL, &in_flight_bytes);
    const uint64_t prefix_bytes = zlink::pipe_t::test_frame_accounted_bytes (
      reinterpret_cast<const zlink::msg_t *> (&reply[0]));
    const uint64_t final_bytes = zlink::pipe_t::test_frame_accounted_bytes (
      reinterpret_cast<const zlink::msg_t *> (&reply[1]));
    TEST_ASSERT_TRUE (in_flight_bytes > 0);
    TEST_ASSERT_TRUE (in_flight_bytes + prefix_bytes <= hwm);
    TEST_ASSERT_TRUE (in_flight_bytes + prefix_bytes + final_bytes > hwm);

    zlink_submit_result_t result = ZLINK_SUBMIT_INTERNAL_ERROR;
    int submit_errno = 0;
    std::chrono::steady_clock::duration elapsed;
    const auto submit = [&] {
        const auto started = std::chrono::steady_clock::now ();
        result = zlink_reply (router, &request.source_rid, request.reply_token, reply, 2);
        submit_errno = zlink_errno ();
        elapsed = std::chrono::steady_clock::now () - started;
    };
    if (recover_credit_) {
        std::atomic<bool> finished (false);
        std::thread sender ([&] {
            submit ();
            finished.store (true, std::memory_order_release);
        });
        bool waiting = false;
        while (!finished.load (std::memory_order_acquire)) {
            pair.application[1]->test_flow_probe (NULL, NULL, NULL, &waiting);
            if (waiting)
                break;
            std::this_thread::yield ();
        }
        zlink_msg_t data;
        size_t count = 0;
        const zlink_recv_result_t received =
          zlink_recv (dealer, NULL, &data, 1, &count, ZLINK_RECV_FLAGS_DONTWAIT);
        const bool filler_received =
          received == ZLINK_RECV_OK && count == 1 && part_string (&data) == payload;
        if (received == ZLINK_RECV_OK)
            zlink_msg_close (&data);
        sender.join ();
        TEST_ASSERT_EQUAL_INT (0, submit_errno);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, result);
        TEST_ASSERT_TRUE (waiting);
        TEST_ASSERT_TRUE (filler_received);
    } else {
        submit ();
        TEST_ASSERT_EQUAL_INT (EAGAIN, submit_errno);
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_BACKPRESSURED, result);
        // The wait takes whole milliseconds and so ends just before the
        // deadline. The reply must not end with it.
        TEST_ASSERT_TRUE (elapsed >= std::chrono::milliseconds (sndtimeo));
        receive_dealer_data_now (dealer, payload.c_str ());
    }
    assert_part_consumed (&reply[0]);
    assert_part_consumed (&reply[1]);

    if (recover_credit_) {
        zlink_completion_t completion = receive_completion_now (dealer);
        TEST_ASSERT_EQUAL_UINT64 (request_id, completion.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
        TEST_ASSERT_EQUAL_UINT64 (2, completion.reply_part_count);
        TEST_ASSERT_EQUAL_STRING ("prefix", part_string (&completion.reply_parts[0]).c_str ());
        TEST_ASSERT_EQUAL_STRING (payload.c_str (),
                                  part_string (&completion.reply_parts[1]).c_str ());
        zlink_completion_close (&completion);
    }
    zlink_completion_t extra;
    init_empty_completion (&extra);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA,
                           zlink_completion_recv (dealer, &extra, ZLINK_RECV_FLAGS_DONTWAIT));
    zlink_completion_close (&extra);

    pair.cores[0]->release_completion_poller (&pair);
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

void test_multipart_reply_waits_for_final_part_credit ()
{
    check_multipart_reply_final_hwm (true);
}

void test_multipart_reply_final_part_credit_times_out ()
{
    check_multipart_reply_final_hwm (false);
}

void test_router_request_receive_survives_source_disconnect ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_NOT_NULL (dealer);
    TEST_ASSERT_NOT_NULL (router);
    set_routing_id_text (dealer, "receive-disconnect-dealer");
    set_routing_id_text (router, "receive-disconnect-router");
    contract_socket_pair_t pair (dealer, router);

    (void) send_public_request (dealer, "request-before-disconnect");
    contract_socket_pair_t::pump_owner (as_socket (router));
    receive_source_disconnect_t disconnect = {pair.application[1], false};
    as_socket (router)->test_set_receive_record_hooks (disconnect_source_after_receive, NULL,
                                                       &disconnect);

    const zlink_routing_id_t *source_rid = NULL;
    zlink_reply_token_t reply_token = 0;
    zlink_msg_t part;
    size_t part_count = 0;
    const zlink_recv_result_t result = zlink_router_recv (
      router, &source_rid, &reply_token, &part, 1, &part_count, ZLINK_RECV_FLAGS_DONTWAIT);
    as_socket (router)->test_set_receive_record_hooks (NULL, NULL, NULL);

    TEST_ASSERT_TRUE (disconnect.invoked);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, result);
    TEST_ASSERT_NOT_NULL (source_rid);
    TEST_ASSERT_NOT_EQUAL (0, reply_token);
    TEST_ASSERT_EQUAL_UINT64 (1, part_count);
    TEST_ASSERT_EQUAL_STRING ("request-before-disconnect", part_string (&part).c_str ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));

    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

void test_blocking_request_success_releases_source_after_physical_scope ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    set_routing_id_text (dealer, "blocking-source-release-dealer");
    set_routing_id_text (router, "blocking-source-release-router");
    contract_socket_pair_t pair (dealer, router);

    option_on_free_probe_t free_probe (dealer);
    one_shot_barrier_t submit_barrier;
    zlink::test_set_request_multipart_before_source_consume_hook (
      request_source_consume_barrier_hook, &submit_barrier);
    char prefix_payload[] = "blocking-source-release-prefix";
    zlink_submit_result_t submit_result = ZLINK_SUBMIT_INTERNAL_ERROR;
    int submit_errno = 0;
    zlink_completion_id_t completion_id = 0;
    std::thread submitter ([&] {
        zlink_msg_t request[2];
        zlink_msg_init_data (&request[0], prefix_payload,
                             sizeof (prefix_payload) - 1,
                             set_send_hwm_on_free, &free_probe);
        init_part (&request[1], "blocking-source-release-final");
        errno = 0;
        submit_result = zlink_request (
          dealer, NULL, request, 2, ZLINK_SEND_FLAGS_NONE, 5000, NULL,
          &completion_id);
        submit_errno = zlink_errno ();
        zlink_multipart_close (request, 2);
    });

    const bool hook_entered =
      submit_barrier.wait_until_entered (kWaitMilliseconds);
    zlink_msg_t received[2];
    size_t received_count = 0;
    const zlink_routing_id_t *source_rid = NULL;
    zlink_reply_token_t reply_token = 0;
    if (hook_entered) {
        contract_socket_pair_t::pump_owner (as_socket (router));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_router_recv (router, &source_rid, &reply_token, received, 2,
                             &received_count, ZLINK_RECV_FLAGS_DONTWAIT));
    }
    submit_barrier.release ();
    submitter.join ();
    zlink::test_set_request_multipart_before_source_consume_hook (NULL, NULL);

    TEST_ASSERT_TRUE (hook_entered);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, submit_result);
    TEST_ASSERT_EQUAL_INT (0, submit_errno);
    TEST_ASSERT_NOT_EQUAL (0, completion_id);
    TEST_ASSERT_NOT_NULL (source_rid);
    TEST_ASSERT_NOT_EQUAL (0, reply_token);
    TEST_ASSERT_EQUAL_UINT64 (2, received_count);
    TEST_ASSERT_EQUAL_STRING ("blocking-source-release-prefix",
                              part_string (&received[0]).c_str ());
    TEST_ASSERT_EQUAL_STRING ("blocking-source-release-final",
                              part_string (&received[1]).c_str ());
    zlink_multipart_close (received, received_count);
    TEST_ASSERT_EQUAL_INT (1,
                           free_probe.calls.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, free_probe.result.load (std::memory_order_acquire));
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

void receive_and_close_timed_out_request_completion (void *dealer_)
{
    const int receive_timeout_ms = 150;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer_, ZLINK_OPT_RCVTIMEO, &receive_timeout_ms,
                        sizeof (receive_timeout_ms)));
    zlink_completion_t completion;
    init_empty_completion (&completion);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (dealer_, &completion, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_TIMED_OUT, completion.request_result);
    zlink_completion_close (&completion);
}

void submit_zero_copy_reply (void *router_, const router_part_t &request_,
                             option_on_free_probe_t *probe_)
{
    static char payload[] = "late-zero-copy-reply";
    zlink_msg_t reply;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_msg_init_data (&reply, payload, sizeof (payload) - 1,
                           &set_receive_timeout_on_free, probe_));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_reply (router_, &request_.source_rid, request_.reply_token, &reply,
                   1));
    assert_part_consumed (&reply);
}

void test_late_zero_copy_reply_release_reenters_unregistered_none_pull ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    set_routing_id_text (dealer, "late-reply-none-dealer");
    set_routing_id_text (router, "late-reply-none-router");
    contract_socket_pair_t pair (dealer, router);

    (void) send_public_request (dealer, "late-reply-none-request", 10);
    const router_part_t request = receive_router_part_now (router);
    receive_and_close_timed_out_request_completion (dealer);
    as_socket (dealer)->request_unowned_async_command_processing_stop (true);

    option_on_free_probe_t probe (dealer);
    submit_zero_copy_reply (router, request, &probe);
    const int receive_timeout_ms = 100;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_RCVTIMEO, &receive_timeout_ms,
                        sizeof (receive_timeout_ms)));
    zlink_completion_t empty;
    init_empty_completion (&empty);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_completion_recv (dealer, &empty, ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    assert_empty_completion (empty);
    TEST_ASSERT_EQUAL_INT (1, probe.calls.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, probe.result.load (std::memory_order_acquire));

    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

void test_late_zero_copy_reply_release_reenters_poller_wait ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    set_routing_id_text (dealer, "late-reply-poller-dealer");
    set_routing_id_text (router, "late-reply-poller-router");
    contract_socket_pair_t pair (dealer, router);

    (void) send_public_request (dealer, "late-reply-poller-request", 10);
    const router_part_t request = receive_router_part_now (router);
    receive_and_close_timed_out_request_completion (dealer);

    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, dealer, dealer, ZLINK_POLLCOMPLETION));
    option_on_free_probe_t probe (dealer);
    submit_zero_copy_reply (router, request, &probe);

    zlink_poller_event_t event;
    memset (&event, 0, sizeof (event));
    zlink_config_result_t poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
    TEST_ASSERT_EQUAL_INT (0, zlink_poller_wait (poller, &event, 1, 100,
                                                 &poll_error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, poll_error);
    TEST_ASSERT_EQUAL_INT (1, probe.calls.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, probe.result.load (std::memory_order_acquire));

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_remove (poller, dealer));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

void test_zero_copy_reply_payload_export_oom_releases_outside_poller_drain ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    set_routing_id_text (dealer, "reply-export-oom-dealer");
    set_routing_id_text (router, "reply-export-oom-router");
    contract_socket_pair_t pair (dealer, router);

    const zlink_completion_id_t request_id =
      send_public_request (dealer, "reply-export-oom-request");
    const router_part_t request = receive_router_part_now (router);
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, dealer, dealer, ZLINK_POLLCOMPLETION));
    zlink::socket_reqrep_internal::test_set_request_reply_allocation_failpoint (
      zlink::socket_reqrep_internal::request_reply_allocation_payload_export);
    option_on_free_probe_t probe (dealer);
    submit_zero_copy_reply (router, request, &probe);

    zlink_poller_event_t event;
    memset (&event, 0, sizeof (event));
    zlink_config_result_t poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
    TEST_ASSERT_EQUAL_INT (
      1, zlink_poller_wait (poller, &event, 1, kWaitMilliseconds,
                            &poll_error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, poll_error);
    TEST_ASSERT_TRUE ((event.events & ZLINK_POLLCOMPLETION) != 0);
    zlink_completion_t completion;
    init_empty_completion (&completion);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (dealer, &completion,
                             ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (request_id, completion.completion_id);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_INTERNAL_ERROR,
                           completion.request_result);
    TEST_ASSERT_EQUAL_UINT64 (0, completion.reply_part_count);
    zlink_completion_close (&completion);
    TEST_ASSERT_EQUAL_INT (1, probe.calls.load (std::memory_order_acquire));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, probe.result.load (std::memory_order_acquire));

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_remove (poller, dealer));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

void test_blocking_completion_pull_observes_command_consumed_before_wait ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    set_routing_id_text (dealer, "completion-epoch-dealer");
    set_routing_id_text (router, "completion-epoch-router");
    contract_socket_pair_t pair (dealer, router);
    TEST_ASSERT_TRUE (as_socket (dealer)->acquire_completion_poller (&pair));
    const int receive_timeout_ms = 150;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_RCVTIMEO, &receive_timeout_ms,
                        sizeof (receive_timeout_ms)));
    const zlink_completion_id_t request_id =
      send_public_request (dealer, "completion-epoch-request");
    const router_part_t request = receive_router_part_now (router);

    one_shot_barrier_t wait_barrier;
    zlink::test_set_completion_pull_before_wait_hook (
      completion_pull_before_wait_barrier_hook, &wait_barrier);
    zlink_completion_t completion;
    init_empty_completion (&completion);
    zlink_recv_result_t receive_result = ZLINK_RECV_INTERNAL_ERROR;
    int receive_errno = 0;
    long long elapsed_ms = 0;
    std::mutex receiver_mutex;
    std::condition_variable receiver_changed;
    bool receiver_done = false;
    std::thread receiver ([&] {
        const std::chrono::steady_clock::time_point started =
          std::chrono::steady_clock::now ();
        errno = 0;
        receive_result = zlink_completion_recv (
          dealer, &completion, ZLINK_RECV_FLAGS_NONE);
        receive_errno = zlink_errno ();
        elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds> (
                       std::chrono::steady_clock::now () - started)
                       .count ();
        std::lock_guard<std::mutex> lock (receiver_mutex);
        receiver_done = true;
        receiver_changed.notify_all ();
    });
    const bool wait_entered =
      wait_barrier.wait_until_entered (kWaitMilliseconds);
    if (wait_entered) {
        zlink_msg_t reply;
        init_part (&reply, "completion-epoch-reply");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_reply (router, &request.source_rid, request.reply_token,
                       &reply, 1));
        assert_part_consumed (&reply);
        // Consume the reply notification from a different command owner
        // after the pull started observing but before it begins to wait.
        TEST_ASSERT_EQUAL_INT (0,
                               as_socket (dealer)->test_process_commands_only ());
    }
    wait_barrier.release ();
    bool watchdog_completed = false;
    {
        std::unique_lock<std::mutex> lock (receiver_mutex);
        watchdog_completed = receiver_changed.wait_for (
          lock, std::chrono::milliseconds (750),
          [&] { return receiver_done; });
    }
    if (!watchdog_completed)
        (void) zlink_ctx_shutdown (get_test_context ());
    receiver.join ();
    zlink::test_set_completion_pull_before_wait_hook (NULL, NULL);

    TEST_ASSERT_TRUE (wait_entered);
    TEST_ASSERT_TRUE (watchdog_completed);
    TEST_ASSERT_LESS_THAN_INT64 (500, elapsed_ms);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, receive_result);
    TEST_ASSERT_EQUAL_INT (0, receive_errno);
    TEST_ASSERT_EQUAL_UINT64 (request_id, completion.completion_id);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
    TEST_ASSERT_EQUAL_UINT64 (1, completion.reply_part_count);
    TEST_ASSERT_EQUAL_STRING (
      "completion-epoch-reply",
      part_string (&completion.reply_parts[0]).c_str ());
    zlink_completion_close (&completion);
    as_socket (dealer)->release_completion_poller (&pair);
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

enum class blocking_receive_schedule_t
{
    after_claim,
    after_drain,
    registered_waiter,
    reply_slot_redrive
};

struct blocking_receive_barrier_t
{
    blocking_receive_barrier_t (blocking_receive_schedule_t schedule_) :
        phase (schedule_ == blocking_receive_schedule_t::after_claim
                 ? zlink::blocking_receive_test_phase_t::after_first_miss
                 : zlink::blocking_receive_test_phase_t::before_mailbox_wait)
    {
    }

    zlink::blocking_receive_test_phase_t phase;
    one_shot_barrier_t barrier;
    std::chrono::steady_clock::time_point entered_at;
};

void blocking_receive_barrier_hook (zlink::blocking_receive_test_phase_t phase_,
                                    void *data_)
{
    blocking_receive_barrier_t &gate =
      *static_cast<blocking_receive_barrier_t *> (data_);
    if (gate.phase != phase_)
        return;
    zlink::test_set_blocking_receive_hook (NULL, NULL);
    gate.entered_at = std::chrono::steady_clock::now ();
    wait_in_one_shot_barrier (&gate.barrier);
}

struct blocking_receive_activation_t
{
    std::thread::id worker;
    bool applied_by_worker = false;
};

void observe_blocking_receive_activation (void *data_, int type_, bool,
                                          bool owns_turn_)
{
    blocking_receive_activation_t &activation =
      *static_cast<blocking_receive_activation_t *> (data_);
    if (type_ == zlink::command_t::activate_read && owns_turn_
        && std::this_thread::get_id () == activation.worker)
        activation.applied_by_worker = true;
}

uint64_t receive_progress_epoch (zlink::socket_base_t *core_)
{
    uint64_t epoch = 0;
    core_->test_receive_owner_snapshot (&epoch, NULL, NULL);
    return epoch;
}

void exercise_blocking_receive (blocking_receive_schedule_t schedule_)
{
    using clock = std::chrono::steady_clock;
    using milliseconds = std::chrono::milliseconds;
    const bool pause = schedule_ == blocking_receive_schedule_t::after_claim
                       || schedule_ == blocking_receive_schedule_t::after_drain;
    const bool redrive =
      schedule_ == blocking_receive_schedule_t::reply_slot_redrive;
    // A missed wake runs the receive to this timeout; every bound below is a
    // fraction of it so the wake is distinguished from a timeout under load.
    const int timeout = kWaitMilliseconds;
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer_a = test_context_socket (ZLINK_SOCKET_DEALER);
    void *dealer_b = test_context_socket (ZLINK_SOCKET_DEALER);
    set_routing_id_text (router, "blocking-router");
    set_routing_id_text (dealer_a, "blocking-a");
    set_routing_id_text (dealer_b, "blocking-b");
    contract_socket_pair_t pair_a (dealer_a, router, 1);
    contract_socket_pair_t pair_b (dealer_b, router, 2);
    zlink::socket_base_t *const core = as_socket (router);
    zlink::mailbox_t *const mailbox =
      static_cast<zlink::mailbox_t *> (core->get_mailbox ());
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_RCVTIMEO, &timeout, sizeof (timeout)));

    // Keep A's completion drain under fixture ownership. B's activation
    // still belongs to the ROUTER command owner on the scheduled thread.
    if (pause || redrive) {
        TEST_ASSERT_TRUE (
          as_socket (dealer_a)->acquire_completion_poller (&pair_a));
    }
    const zlink_completion_id_t a_id = send_public_request (dealer_a, "A");
    const router_part_t a_request = receive_router_part_now (router);
    TEST_ASSERT_NOT_EQUAL (0, a_request.reply_token);

    namespace reqrep = zlink::socket_reqrep_internal;
    const std::shared_ptr<reqrep::socket_request_reply_state_t> state =
      core->request_reply_state ();
    if (redrive) {
        // Keep A's actual reply target. Simulate the other occupied slots
        // using the same capacity setup as the receive transaction test.
        {
            std::lock_guard<std::mutex> lock (state->mutex);
            state->reply_target_slots = reqrep::max_reply_target_slots;
        }
        send_public_request (dealer_b, "B");
        contract_socket_pair_t::pump_owner (core);
    }

    const zlink_routing_id_t *source = NULL;
    zlink_reply_token_t token = 0;
    zlink_msg_t part;
    size_t count = 0;
    // Park an empty B pipe for the activation cases, or park B on reply
    // admission with its request still queued for the redrive case.
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_router_recv (router, &source, &token, &part, 1, &count,
                         ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_FALSE (mailbox->has_command_pending_hint ());
    (void) mailbox->wait_for_command_signal (0);
    TEST_ASSERT_EQUAL_INT (-1, mailbox->wait_for_command_signal (0));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());

    blocking_receive_barrier_t gate (schedule_);
    blocking_receive_activation_t activation;
    if (pause)
        core->test_set_receive_command_sync_probe_hook (
          observe_blocking_receive_activation, &activation);
    zlink_msg_t b_request;
    zlink_msg_t reply;
    if (!redrive)
        init_part (&b_request, "B");
    if (pause || redrive)
        init_part (&reply, "A-reply");

    std::mutex done_mutex;
    std::condition_variable done_changed;
    bool done = false;
    zlink_recv_result_t result = ZLINK_RECV_INTERNAL_ERROR;
    zlink_routing_id_t received_rid = {};
    clock::time_point finished;
    std::thread receiver ([&] {
        if (pause)
            zlink::test_set_blocking_receive_hook (
              blocking_receive_barrier_hook, &gate);
        result = zlink_router_recv (router, &source, &token, &part, 1, &count,
                                    ZLINK_RECV_FLAGS_NONE);
        finished = clock::now ();
        if (result == ZLINK_RECV_OK)
            received_rid = *source;
        std::lock_guard<std::mutex> lock (done_mutex);
        done = true;
        done_changed.notify_one ();
    });

    const bool reached = pause
                           ? gate.barrier.wait_until_entered (kWaitMilliseconds)
                           : zlink_test_wait_until_step (kWaitMilliseconds, 1, [&] {
                                 return core->test_command_waiter_count () != 0;
                             });
    const uint64_t epoch_before = receive_progress_epoch (core);
    clock::time_point released = clock::now ();
    zlink_submit_result_t b_submit = ZLINK_SUBMIT_INTERNAL_ERROR;
    zlink_submit_result_t a_reply = ZLINK_SUBMIT_INTERNAL_ERROR;
    bool pending_after_request = false;
    bool pending_after_reply = false;
    uint64_t epoch_after_reply = epoch_before;
    if (reached && !redrive) {
        zlink_completion_id_t b_id = 0;
        b_submit = zlink_request (dealer_b, NULL, &b_request, 1,
                                  ZLINK_SEND_FLAGS_DONTWAIT, 120000, NULL,
                                  &b_id);
        pending_after_request = mailbox->has_command_pending_hint ();
    }
    if (reached && (pause || redrive)) {
        std::thread worker ([&] {
            activation.worker = std::this_thread::get_id ();
            released = clock::now ();
            a_reply = zlink_reply (router, &a_request.source_rid,
                                   a_request.reply_token, &reply, 1);
        });
        worker.join ();
        pending_after_reply = mailbox->has_command_pending_hint ();
        epoch_after_reply = receive_progress_epoch (core);
    }
    if (pause) {
        released = clock::now ();
        gate.barrier.release ();
    }
    bool completed = false;
    {
        std::unique_lock<std::mutex> lock (done_mutex);
        completed = done_changed.wait_for (lock, milliseconds (2 * kWaitMilliseconds),
                                           [&] { return done; });
    }
    if (!completed)
        (void) zlink_ctx_shutdown (get_test_context ());
    receiver.join ();
    if (pause)
        core->test_set_receive_command_sync_probe_hook (NULL, NULL);

    if (redrive) {
        std::lock_guard<std::mutex> lock (state->mutex);
        state->reply_target_slots = state->router_reply_targets.size ();
    }

    const long long elapsed = std::chrono::duration_cast<milliseconds> (
                                finished - released).count ();
    const long long held_us =
      pause && reached
        ? std::chrono::duration_cast<std::chrono::microseconds> (
            released - gate.entered_at).count ()
        : 0;
    TEST_ASSERT_TRUE_MESSAGE (reached, "receiver did not reach its wait point");
    TEST_ASSERT_TRUE_MESSAGE (completed, "blocking receive missed its wakeup");
    if (!redrive) {
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, b_submit);
        assert_part_consumed (&b_request);
    }
    if (pause) {
        TEST_ASSERT_EQUAL_INT (1, gate.barrier.calls.load ());
        TEST_ASSERT_TRUE (pending_after_request);
        TEST_ASSERT_TRUE (activation.applied_by_worker);
    }
    if (pause || redrive) {
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, a_reply);
        assert_part_consumed (&reply);
        TEST_ASSERT_FALSE (pending_after_reply);
        TEST_ASSERT_GREATER_THAN_UINT64 (epoch_before, epoch_after_reply);
    }
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, result);
    TEST_ASSERT_EQUAL_UINT64 (1, count);
    TEST_ASSERT_NOT_EQUAL (0, token);
    TEST_ASSERT_EQUAL_UINT (pair_b.rids[0].size, received_rid.size);
    TEST_ASSERT_EQUAL_MEMORY (pair_b.rids[0].data, received_rid.data,
                              received_rid.size);
    TEST_ASSERT_EQUAL_STRING ("B", part_string (&part).c_str ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));

    if (pause || redrive) {
        zlink_completion_t completion = receive_completion_now (dealer_a);
        TEST_ASSERT_EQUAL_UINT64 (a_id, completion.completion_id);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
        TEST_ASSERT_EQUAL_UINT64 (1, completion.reply_part_count);
        TEST_ASSERT_EQUAL_STRING (
          "A-reply", part_string (&completion.reply_parts[0]).c_str ());
        zlink_completion_close (&completion);
        as_socket (dealer_a)->release_completion_poller (&pair_a);
    }
    test_context_socket_close_zero_linger (dealer_b);
    test_context_socket_close_zero_linger (dealer_a);
    test_context_socket_close_zero_linger (router);
    // A wake lost to the drain would run the receive to its full timeout.
    if (schedule_ == blocking_receive_schedule_t::after_drain)
        TEST_ASSERT_LESS_THAN_INT64 (timeout * 1000LL / 2, held_us);
    TEST_ASSERT_LESS_THAN_INT64 (timeout / 2, elapsed);
}

void test_blocking_receive_observes_progress_after_claim ()
{
    exercise_blocking_receive (blocking_receive_schedule_t::after_claim);
}

void test_blocking_receive_observes_progress_after_drain ()
{
    exercise_blocking_receive (blocking_receive_schedule_t::after_drain);
}

void test_blocking_receive_wakes_registered_waiter ()
{
    exercise_blocking_receive (blocking_receive_schedule_t::registered_waiter);
}

void test_blocking_receive_wakes_after_reply_slot_redrive ()
{
    exercise_blocking_receive (blocking_receive_schedule_t::reply_slot_redrive);
}

enum class blocked_submit_t
{
    reply,
    send,
    request_without_peer,
    request
};

enum class submit_wake_t
{
    close,
    context_shutdown,
    room,
    room_being_drained
};

struct drain_probe_t
{
    drain_probe_t () : socket (NULL), submitter (NULL) {}

    zlink::socket_base_t *socket;
    one_shot_barrier_t *submitter;
};

// Runs in the turn of the thread that took the command. It lets the submitter
// go to sleep while the command is off the queue but not yet applied.
void release_submitter_inside_drain (void *data_, int, bool, bool)
{
    drain_probe_t &probe = *static_cast<drain_probe_t *> (data_);
    if (!probe.submitter)
        return;
    probe.submitter->release ();
    probe.submitter = NULL;
    // A submitter that saw the command does not sleep; it waits for this turn.
    (void) zlink_test_wait_until_step (
      200, 1, [&] { return probe.socket->test_command_waiter_count () != 0; });
}

// Nobody but the callers drains this socket. The first submitter stops between
// its empty drain and its sleep. Meanwhile something ends the wait, and another
// thread consumes the notification. The first submitter must still see it.
void exercise_blocked_submit_wake (blocked_submit_t kind_, submit_wake_t wake_)
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_ctx_set (get_test_context (), ZLINK_IO_THREADS, 0));
    const char *const endpoint = "inproc://blocked-submit-wake";
    void *const router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *const dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    set_routing_id_text (router, "wake-router");
    set_routing_id_text (dealer, "wake-dealer");
    const bool from_router = kind_ == blocked_submit_t::reply || kind_ == blocked_submit_t::send;
    void *const submitter = from_router ? router : dealer;
    void *const peer = from_router ? dealer : router;
    zlink::socket_base_t *const core = as_socket (submitter);
    int completion_owner = 0;
    TEST_ASSERT_TRUE (as_socket (dealer)->acquire_completion_poller (&completion_owner));
    const auto pump = [&] {
        for (int i = 0; i != 4; ++i) {
            contract_socket_pair_t::pump_owner (as_socket (router));
            contract_socket_pair_t::pump_owner (as_socket (dealer));
        }
    };
    router_part_t requests[2];
    if (kind_ == blocked_submit_t::request_without_peer) {
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint));
    } else {
        TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (router, endpoint));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (dealer, endpoint));
        pump ();
        for (int i = 0; i != 2; ++i) {
            (void) send_public_request (dealer, "request");
            requests[i] = receive_router_part_now (router);
        }
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (peer, ZLINK_RECEIVE_FLOW_PAUSED));
        pump ();
        zlink_msg_t probe;
        init_part (&probe, "probe");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_BACKPRESSURED,
          from_router ? zlink_send_rid (router, &requests[0].source_rid, &probe, 1,
                                        ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL)
                      : zlink_send (dealer, &probe, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL));
        assert_part_consumed (&probe);
    }
    const int infinite = -1;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_set_option (submitter, ZLINK_OPT_SNDTIMEO,
                                                              &infinite, sizeof (infinite)));
    zlink::mailbox_t *const mailbox = static_cast<zlink::mailbox_t *> (core->get_mailbox ());
    (void) mailbox->wait_for_command_signal (0);

    zlink_submit_result_t results[2] = {ZLINK_SUBMIT_INTERNAL_ERROR, ZLINK_SUBMIT_INTERNAL_ERROR};
    int errors[2] = {0, 0};
    std::atomic<bool> done[2];
    done[0] = done[1] = false;
    blocking_receive_barrier_t gate (blocking_receive_schedule_t::after_drain);
    const auto submit = [&] (int index_) {
        if (index_ == 0)
            zlink::test_set_blocking_receive_hook (&blocking_receive_barrier_hook, &gate);
        zlink_msg_t part;
        (void) zlink_msg_init_size (&part, 8);
        memset (zlink_msg_data (&part), 0, 8);
        zlink_completion_id_t id = 0;
        if (kind_ == blocked_submit_t::reply)
            results[index_] = zlink_reply (router, &requests[index_].source_rid,
                                           requests[index_].reply_token, &part, 1);
        else if (kind_ == blocked_submit_t::send)
            results[index_] = zlink_send_rid (router, &requests[index_].source_rid, &part, 1,
                                              ZLINK_SEND_FLAGS_NONE, NULL, NULL);
        else
            results[index_] =
              zlink_request (dealer, NULL, &part, 1, ZLINK_SEND_FLAGS_NONE, 120000, NULL, &id);
        errors[index_] = zlink_errno ();
        zlink_msg_close (&part);
        done[index_].store (true, std::memory_order_release);
    };
    const auto finished = [&] (int index_) {
        return zlink_test_wait_until_step (
          kWaitMilliseconds, 1, [&] { return done[index_].load (std::memory_order_acquire); });
    };

    std::thread first (submit, 0);
    const bool stopped = gate.barrier.wait_until_entered (kWaitMilliseconds);
    // The second submitter sleeps and takes the notification.
    const bool drained_here = wake_ == submit_wake_t::room_being_drained;
    std::thread second;
    bool second_sleeps = true;
    if (!drained_here) {
        second = std::thread (submit, 1);
        second_sleeps = zlink_test_wait_until_step (
          kWaitMilliseconds, 1, [&] { return core->test_command_waiter_count () != 0; });
    }

    int woken = 0;
    drain_probe_t probe;
    if (wake_ == submit_wake_t::close) {
        as_socket (dealer)->release_completion_poller (&completion_owner);
        woken = zlink_close (submitter);
    } else if (wake_ == submit_wake_t::context_shutdown)
        woken = zlink_ctx_shutdown (get_test_context ());
    else {
        woken = zlink_socket_set_receive_flow_state (peer, ZLINK_RECEIVE_FLOW_RUNNING);
        contract_socket_pair_t::pump_owner (as_socket (peer));
    }
    bool second_done = true;
    if (drained_here) {
        probe.socket = core;
        probe.submitter = &gate.barrier;
        core->test_set_receive_command_sync_probe_hook (&release_submitter_inside_drain, &probe);
        (void) core->test_process_commands_only ();
        core->test_set_receive_command_sync_probe_hook (NULL, NULL);
    } else
        second_done = finished (1);
    // Take a signal that is left over, as one more waiter would.
    (void) mailbox->wait_for_command_signal (0);
    gate.barrier.release ();
    const bool first_done = finished (0);

    // End the test if a wake was lost. The callers still pin the socket.
    for (int i = 0; i != 2; ++i)
        if (!(i == 0 ? first_done : second_done)) {
            mailbox->signal ();
            if (!finished (i))
                (void) zlink_ctx_shutdown (get_test_context ());
        }
    first.join ();
    if (second.joinable ())
        second.join ();

    if (wake_ == submit_wake_t::close && woken == ZLINK_CLOSE_OK)
        test_context_socket_mark_closed (submitter);
    TEST_ASSERT_TRUE_MESSAGE (stopped, "the first submitter did not reach its sleep");
    TEST_ASSERT_TRUE_MESSAGE (second_sleeps, "the second submitter did not sleep");
    TEST_ASSERT_EQUAL_INT (0, woken);
    TEST_ASSERT_TRUE_MESSAGE (second_done, "the second submitter missed the wake");
    TEST_ASSERT_TRUE_MESSAGE (first_done, "the first submitter missed the wake");
    const bool room = wake_ == submit_wake_t::room || drained_here;
    for (int i = 0; i != (drained_here ? 1 : 2); ++i) {
        TEST_ASSERT_EQUAL_INT (room ? ZLINK_SUBMIT_OK : ZLINK_SUBMIT_TERMINATED, results[i]);
        if (!room)
            TEST_ASSERT_EQUAL_INT (wake_ == submit_wake_t::close ? ESHUTDOWN : ETERM, errors[i]);
    }

    if (wake_ != submit_wake_t::close)
        as_socket (dealer)->release_completion_poller (&completion_owner);
    test_context_socket_close_zero_linger (peer);
    if (wake_ != submit_wake_t::close)
        test_context_socket_close_zero_linger (submitter);
}

void test_blocked_reply_sees_close_before_its_sleep ()
{
    exercise_blocked_submit_wake (blocked_submit_t::reply, submit_wake_t::close);
}

void test_blocked_reply_sees_context_shutdown_before_its_sleep ()
{
    exercise_blocked_submit_wake (blocked_submit_t::reply, submit_wake_t::context_shutdown);
}

void test_blocked_reply_sees_room_before_its_sleep ()
{
    exercise_blocked_submit_wake (blocked_submit_t::reply, submit_wake_t::room);
}

void test_blocked_reply_sees_room_that_is_being_drained ()
{
    exercise_blocked_submit_wake (blocked_submit_t::reply, submit_wake_t::room_being_drained);
}

void test_blocked_send_sees_close_before_its_sleep ()
{
    exercise_blocked_submit_wake (blocked_submit_t::send, submit_wake_t::close);
}

void test_request_without_peer_sees_context_shutdown_before_its_sleep ()
{
    exercise_blocked_submit_wake (blocked_submit_t::request_without_peer,
                                  submit_wake_t::context_shutdown);
}

void test_blocked_request_sees_close_before_its_sleep ()
{
    exercise_blocked_submit_wake (blocked_submit_t::request, submit_wake_t::close);
}

void test_blocked_request_sees_room_before_its_sleep ()
{
    exercise_blocked_submit_wake (blocked_submit_t::request, submit_wake_t::room);
}

enum class blocked_submitter_t
{
    dealer_request,
    dealer_send,
    pair_send,
    router_request,
    router_send
};

// One blocked submitter and its peer. They use TCP when the context has an I/O
// thread, and inproc when it has none.
struct blocked_submit_pair_t
{
    blocked_submit_pair_t (int io_threads_, blocked_submitter_t kind_, int timeout_ms_) :
        kind (kind_),
        rid (make_rid ("submit-wait-receiver")),
        completion_owner (0),
        has_completion_owner (io_threads_ == 0)
    {
        TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                               zlink_ctx_set (get_test_context (), ZLINK_IO_THREADS, io_threads_));
        if (is_pair ()) {
            TEST_ASSERT_EQUAL_INT (
              ZLINK_CONFIG_OK,
              zlink_ctx_set (get_test_context (), ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0));
            sender = test_context_socket (ZLINK_SOCKET_PAIR);
            receiver = test_context_socket (ZLINK_SOCKET_PAIR);
            set_hwm (1);
        } else {
            sender =
              test_context_socket (from_dealer () ? ZLINK_SOCKET_DEALER : ZLINK_SOCKET_ROUTER);
            receiver = test_context_socket (ZLINK_SOCKET_ROUTER);
        }
        set_routing_id_text (sender, "submit-wait-sender");
        set_routing_id_text (receiver, "submit-wait-receiver");
        if (has_completion_owner)
            TEST_ASSERT_TRUE (as_socket (sender)->acquire_completion_poller (&completion_owner));
        if (io_threads_ == 0) {
            strcpy (endpoint, "inproc://submit-wait");
            TEST_ASSERT_EQUAL_INT (ZLINK_BIND_OK, zlink_bind (receiver, endpoint));
        } else
            bind_loopback_ipv4 (receiver, endpoint, sizeof (endpoint));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (sender, endpoint));
        // Neither an unanswered request nor a DONTWAIT refusal may precede the
        // tested submit: the target's removal ends both, and that wakes the
        // submitter as well.
        set_send_timeout (0);
        wait_until_send_returns (ZLINK_SUBMIT_OK);
        // A PAIR has no flow state. Its unread records fill the send HWM.
        if (!is_pair ())
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (
                                                      receiver, ZLINK_RECEIVE_FLOW_PAUSED));
        wait_until_send_returns (ZLINK_SUBMIT_BACKPRESSURED);
        set_send_timeout (timeout_ms_);
    }

    ~blocked_submit_pair_t ()
    {
        close_sender ();
        test_context_socket_close_zero_linger (receiver);
    }

    void close_sender ()
    {
        if (!sender)
            return;
        if (has_completion_owner)
            as_socket (sender)->release_completion_poller (&completion_owner);
        test_context_socket_close_zero_linger (sender);
        sender = NULL;
    }

    bool try_set_send_timeout (int timeout_ms_)
    {
        return zlink_set_option (sender, ZLINK_OPT_SNDTIMEO, &timeout_ms_, sizeof (timeout_ms_))
               == ZLINK_CONFIG_OK;
    }

    void set_send_timeout (int timeout_ms_)
    {
        TEST_ASSERT_TRUE (try_set_send_timeout (timeout_ms_));
    }

    // In bytes; applies to connections created afterward.
    bool try_set_hwm (uint64_t hwm_)
    {
        return zlink_set_option (sender, ZLINK_OPT_SNDHWM, &hwm_, sizeof (hwm_)) == ZLINK_CONFIG_OK
               && zlink_set_option (receiver, ZLINK_OPT_RCVHWM, &hwm_, sizeof (hwm_))
                    == ZLINK_CONFIG_OK;
    }

    void set_hwm (uint64_t hwm_) { TEST_ASSERT_TRUE (try_set_hwm (hwm_)); }

    bool try_open_room ()
    {
        if (is_pair ()) {
            if (!try_set_hwm (65536))
                return false;
            zlink_msg_t parts[2];
            size_t count = 0;
            while (zlink_recv (receiver, NULL, parts, 2, &count, ZLINK_RECV_FLAGS_DONTWAIT)
                   == ZLINK_RECV_OK)
                zlink_multipart_close (parts, count);
        } else if (zlink_socket_set_receive_flow_state (receiver, ZLINK_RECEIVE_FLOW_RUNNING)
                   != ZLINK_CONFIG_OK) {
            return false;
        }
        pump ();
        return true;
    }

    void open_room () { TEST_ASSERT_TRUE (try_open_room ()); }

    // Reconnects after disconnect and verifies a probe record is accepted.
    // Callable from a worker thread (no Unity assertions).
    bool connect_again ()
    {
        if (!try_open_room ())
            return false;
        if (zlink_connect (sender, endpoint) != ZLINK_CONNECT_OK)
            return false;
        if (!try_set_send_timeout (0))
            return false;
        return zlink_test_wait_until_step (kBlockedSubmitMilliseconds / 2, 1, [&] {
            pump ();
            return send ("probe") == ZLINK_SUBMIT_OK;
        });
    }

    // Reconnects after disconnect and fills the new connection with probe
    // records. Callable from a worker thread (no Unity assertions).
    bool connect_again_backpressured ()
    {
        if (!connect_again ())
            return false;
        if (zlink_socket_set_receive_flow_state (receiver, ZLINK_RECEIVE_FLOW_PAUSED)
            != ZLINK_CONFIG_OK)
            return false;
        return zlink_test_wait_until_step (kBlockedSubmitMilliseconds / 2, 1, [&] {
            pump ();
            return send ("probe") == ZLINK_SUBMIT_BACKPRESSURED;
        });
    }

    // Drains receiver non-blockingly and records whether probe/submitted payloads arrived.
    void drain_receiver_payloads (bool *probe_received_, bool *submitted_received_)
    {
        *probe_received_ = false;
        *submitted_received_ = false;
        if (!is_pair ())
            TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_socket_set_receive_flow_state (
                                                      receiver, ZLINK_RECEIVE_FLOW_RUNNING));
        pump ();
        while (true) {
            zlink_msg_t parts[2];
            size_t count = 0;
            zlink_recv_result_t rc = ZLINK_RECV_NO_DATA;
            if (is_pair ()) {
                rc = zlink_recv (receiver, NULL, parts, 2, &count, ZLINK_RECV_FLAGS_DONTWAIT);
            } else {
                const zlink_routing_id_t *source_rid = NULL;
                zlink_reply_token_t reply_token = 0;
                rc = zlink_router_recv (receiver, &source_rid, &reply_token, parts, 2, &count,
                                        ZLINK_RECV_FLAGS_DONTWAIT);
            }
            if (rc != ZLINK_RECV_OK) {
                TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, rc);
                break;
            }
            for (size_t i = 0; i != count; ++i) {
                const std::string payload = part_string (&parts[i]);
                if (payload == "probe")
                    *probe_received_ = true;
                else if (payload == "blocked submit")
                    *submitted_received_ = true;
            }
            zlink_multipart_close (parts, count);
        }
    }

    void pump ()
    {
        for (int i = 0; i != 4; ++i) {
            contract_socket_pair_t::pump_owner (as_socket (receiver));
            contract_socket_pair_t::pump_owner (as_socket (sender));
        }
    }

    void wait_until_send_returns (zlink_submit_result_t expected_)
    {
        TEST_ASSERT_TRUE (zlink_test_wait_until_step (kBlockedSubmitMilliseconds, 1, [&] {
            pump ();
            return send () == expected_;
        }));
    }

    bool is_pair () const { return kind == blocked_submitter_t::pair_send; }

    bool from_dealer () const
    {
        return kind == blocked_submitter_t::dealer_request
               || kind == blocked_submitter_t::dealer_send;
    }

    zlink_submit_result_t send (const char *payload_ = "probe")
    {
        zlink_msg_t part;
        if (!try_init_part (&part, payload_))
            return ZLINK_SUBMIT_INTERNAL_ERROR;
        return from_dealer () || is_pair ()
                 ? zlink_send (sender, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL)
                 : zlink_send_rid (sender, &rid, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
    }

    zlink_submit_result_t submit ()
    {
        if (kind != blocked_submitter_t::dealer_request
            && kind != blocked_submitter_t::router_request)
            return send ("blocked submit");
        zlink_msg_t part;
        if (!try_init_part (&part, "blocked submit"))
            return ZLINK_SUBMIT_INTERNAL_ERROR;
        zlink_completion_id_t id = 0;
        return zlink_request (sender, from_dealer () ? NULL : &rid, &part, 1,
                              ZLINK_SEND_FLAGS_NONE, 120000, NULL, &id);
    }

    // A submitter sleeps on the submit progress condition when an I/O thread
    // takes the socket's commands, and on the mailbox when it takes them itself.
    bool wait_until_submitter_sleeps ()
    {
        zlink::socket_base_t *const core = as_socket (sender);
        return zlink_test_wait_until_step (kBlockedSubmitMilliseconds, 1, [&] {
            return (has_completion_owner ? core->test_command_waiter_count ()
                                         : core->test_submit_progress_sleeper_count ())
                   != 0;
        });
    }

    blocked_submitter_t kind;
    zlink_routing_id_t rid;
    char endpoint[MAX_SOCKET_STRING];
    void *sender;
    void *receiver;
    int completion_owner;
    bool has_completion_owner;
};

// Runs the pair's submit on another thread. Nothing but the tested event ends
// it, so the limit below only turns a lost wake into a failure.
struct blocked_submit_call_t
{
    explicit blocked_submit_call_t (blocked_submit_pair_t &pair_,
                                    std::function<void ()> before_submit_ = {}) :
        pair (pair_),
        before_submit (std::move (before_submit_)),
        result (ZLINK_SUBMIT_INTERNAL_ERROR),
        error (0),
        done (false),
        thread ([this] {
            if (before_submit)
                before_submit ();
            result = pair.submit ();
            error = zlink_errno ();
            done.store (true, std::memory_order_release);
        })
    {
    }

    bool finish ()
    {
        const bool ended = zlink_test_wait_until_step (
          kBlockedSubmitMilliseconds, 1, [this] { return done.load (std::memory_order_acquire); });
        if (!ended)
            pair.close_sender ();
        thread.join ();
        return ended;
    }

    blocked_submit_pair_t &pair;
    std::function<void ()> before_submit;
    zlink_submit_result_t result;
    int error;
    std::atomic<bool> done;
    std::thread thread;
};

void test_blocked_request_waits_with_async_command_owner ()
{
    blocked_submit_pair_t pair (1, blocked_submitter_t::dealer_request, -1);
    blocked_submit_call_t call (pair);
    const bool sleeping = pair.wait_until_submitter_sleeps ();
    const int resumed =
      zlink_socket_set_receive_flow_state (pair.receiver, ZLINK_RECEIVE_FLOW_RUNNING);
    const bool ended = call.finish ();

    TEST_ASSERT_TRUE_MESSAGE (sleeping, "request did not sleep");
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, resumed);
    TEST_ASSERT_TRUE_MESSAGE (ended, "room did not wake the request");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, call.result);
}

// Holds the request in its wait until its time is over and room has come.
// Returns false when the request did not reach its wait within timeout_ms_.
bool expired_request_finds_room (int timeout_ms_)
{
    blocked_submit_pair_t pair (0, blocked_submitter_t::dealer_request, timeout_ms_);
    blocking_receive_barrier_t gate (blocking_receive_schedule_t::after_drain);
    zlink_submit_result_t result = ZLINK_SUBMIT_INTERNAL_ERROR;
    std::thread requester ([&] {
        zlink::test_set_blocking_receive_hook (&blocking_receive_barrier_hook, &gate);
        result = pair.submit ();
    });
    const bool reached = gate.barrier.wait_until_entered (kBlockedSubmitMilliseconds);
    std::this_thread::sleep_for (std::chrono::milliseconds (timeout_ms_ + 10));
    const int resumed =
      zlink_socket_set_receive_flow_state (pair.receiver, ZLINK_RECEIVE_FLOW_RUNNING);
    pair.pump ();
    gate.barrier.release ();
    requester.join ();
    zlink::test_set_blocking_receive_hook (NULL, NULL);

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, resumed);
    if (reached)
        TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, result);
    return reached;
}

void test_expired_request_finds_room_on_its_final_attempt ()
{
    // A stalled machine can use up the time before the wait. That says nothing
    // about the final attempt, so try again with more time.
    bool reached = false;
    for (int timeout_ms = 1000; !reached && timeout_ms <= 4000; timeout_ms *= 2)
        reached = expired_request_finds_room (timeout_ms);
    TEST_ASSERT_TRUE_MESSAGE (reached, "request did not reach its mailbox wait");
}

// The submit has no time limit and the peer does not act, so only the removal
// of the target can end it.
void exercise_target_removal (int io_threads_, blocked_submitter_t kind_, bool by_endpoint_)
{
    blocked_submit_pair_t pair (io_threads_, kind_, -1);
    blocked_submit_call_t call (pair);
    const bool sleeping = pair.wait_until_submitter_sleeps ();
    const int removed = by_endpoint_ ? zlink_disconnect (pair.sender, pair.endpoint)
                                     : zlink_disconnect_rid (pair.sender, &pair.rid);
    const bool ended = call.finish ();

    TEST_ASSERT_TRUE_MESSAGE (sleeping, "submit did not sleep");
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, removed);
    TEST_ASSERT_TRUE_MESSAGE (ended, "the removal did not end the submit");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_FOUND, call.result);
    TEST_ASSERT_EQUAL_INT (ENOENT, call.error);
}

void test_disconnect_rid_wakes_blocked_send_without_io_threads ()
{
    exercise_target_removal (0, blocked_submitter_t::router_send, false);
}

void test_disconnect_rid_ends_blocked_request ()
{
    exercise_target_removal (1, blocked_submitter_t::router_request, false);
}

void test_disconnect_rid_ends_blocked_request_without_io_threads ()
{
    exercise_target_removal (0, blocked_submitter_t::router_request, false);
}

void test_context_shutdown_ends_blocked_request ()
{
    blocked_submit_pair_t pair (1, blocked_submitter_t::router_request, -1);
    blocked_submit_call_t call (pair);
    const bool sleeping = pair.wait_until_submitter_sleeps ();
    const int shutdown = zlink_ctx_shutdown (get_test_context ());
    const bool ended = call.finish ();

    TEST_ASSERT_TRUE_MESSAGE (sleeping, "request did not sleep");
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, shutdown);
    TEST_ASSERT_TRUE_MESSAGE (ended, "context shutdown did not end the request");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_TERMINATED, call.result);
    TEST_ASSERT_EQUAL_INT (ETERM, call.error);
}

void test_disconnect_ends_blocked_request ()
{
    exercise_target_removal (1, blocked_submitter_t::dealer_request, true);
}

void test_disconnect_ends_blocked_request_without_io_threads ()
{
    exercise_target_removal (0, blocked_submitter_t::dealer_request, true);
}

// Test points of the socket turn that a submit takes.
enum submit_turn_point_t
{
    before_turn = 8,
    after_turn = 7
};

struct submit_turn_step_t
{
    submit_turn_point_t point;
    std::function<void ()> run;
};

// Runs the steps in order on the submitting thread, each when its submit
// reaches the point of the step.
struct submit_turn_steps_t
{
    explicit submit_turn_steps_t (std::vector<submit_turn_step_t> steps_) :
        steps (std::move (steps_)), next (0), armed (false)
    {
        zlink::socket_public_handle_t::set_test_point_hook (&submit_turn_steps_t::at_point, this);
    }

    ~submit_turn_steps_t () { zlink::socket_public_handle_t::set_test_point_hook (NULL, NULL); }

    // Call this on the submitting thread.
    void arm ()
    {
        submitter = std::this_thread::get_id ();
        armed.store (true, std::memory_order_release);
    }

    static void at_point (int point_, void *data_)
    {
        submit_turn_steps_t *const self = static_cast<submit_turn_steps_t *> (data_);
        if (!self->armed.load (std::memory_order_acquire)
            || std::this_thread::get_id () != self->submitter || self->next == self->steps.size ()
            || point_ != self->steps[self->next].point)
            return;
        // A step can send too. The turns of that send are not the submit's.
        self->armed.store (false, std::memory_order_release);
        self->steps[self->next++].run ();
        self->armed.store (true, std::memory_order_release);
    }

    const std::vector<submit_turn_step_t> steps;
    size_t next;
    std::atomic<bool> armed;
    std::thread::id submitter;
};

// Disconnecting the endpoint between submit turns must return NOT_FOUND (ENOENT).
void exercise_disconnect_before_sleep (int io_threads_, blocked_submitter_t kind_)
{
    blocked_submit_pair_t pair (io_threads_, kind_, -1);
    int removed = -1;
    bool ended = false;
    zlink_submit_result_t result = ZLINK_SUBMIT_INTERNAL_ERROR;
    int error = 0;
    {
        submit_turn_steps_t steps (
          {{after_turn, [&] { removed = zlink_disconnect (pair.sender, pair.endpoint); }}});
        blocked_submit_call_t call (pair, [&] { steps.arm (); });
        ended = call.finish ();
        result = call.result;
        error = call.error;
    }

    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, removed);
    TEST_ASSERT_TRUE_MESSAGE (ended, "the submit did not complete after disconnect");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_FOUND, result);
    TEST_ASSERT_EQUAL_INT (ENOENT, error);
}

void test_disconnect_before_sleep_ends_send ()
{
    exercise_disconnect_before_sleep (1, blocked_submitter_t::dealer_send);
}

void test_disconnect_before_sleep_ends_send_without_io_threads ()
{
    exercise_disconnect_before_sleep (0, blocked_submitter_t::dealer_send);
}

void test_disconnect_before_sleep_ends_pair_send ()
{
    exercise_disconnect_before_sleep (0, blocked_submitter_t::pair_send);
}

void test_disconnect_before_sleep_ends_request ()
{
    exercise_disconnect_before_sleep (1, blocked_submitter_t::dealer_request);
}

// A submit that starts without peers and disconnects after a later connection
// is backpressured must return NOT_FOUND (ENOENT).
void test_disconnect_after_late_target_choice_ends_send ()
{
    blocked_submit_pair_t pair (0, blocked_submitter_t::dealer_send, -1);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_disconnect (pair.sender, pair.endpoint));
    pair.open_room ();
    int removed = -1;
    bool ready = false;
    bool ended = false;
    zlink_submit_result_t result = ZLINK_SUBMIT_INTERNAL_ERROR;
    int error = 0;
    {
        submit_turn_steps_t steps (
          {{after_turn, [&] { ready = pair.connect_again_backpressured (); }},
           {after_turn, [&] { removed = zlink_disconnect (pair.sender, pair.endpoint); }}});
        blocked_submit_call_t call (pair, [&] { steps.arm (); });
        ended = call.finish ();
        result = call.result;
        error = call.error;
    }

    TEST_ASSERT_TRUE_MESSAGE (ready, "the peer did not become backpressured");
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, removed);
    TEST_ASSERT_TRUE_MESSAGE (ended, "the submit did not complete after disconnect");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_FOUND, result);
    TEST_ASSERT_EQUAL_INT (ENOENT, error);
}

// Disconnecting and reconnecting the same endpoint before the next turn must
// return NOT_FOUND (ENOENT) and must not deliver the payload to the new peer.
void exercise_reconnect_before_turn (blocked_submitter_t kind_)
{
    blocked_submit_pair_t pair (0, kind_, -1);
    int removed = -1;
    bool ready = false;
    bool ended = false;
    zlink_submit_result_t result = ZLINK_SUBMIT_INTERNAL_ERROR;
    int error = 0;
    {
        const auto replace = [&] {
            removed = zlink_disconnect (pair.sender, pair.endpoint);
            ready = pair.connect_again ();
        };
        submit_turn_steps_t steps ({{after_turn, [] {}}, {before_turn, replace}});
        blocked_submit_call_t call (pair, [&] { steps.arm (); });
        ended = call.finish ();
        result = call.result;
        error = call.error;
    }
    bool probe_received = false;
    bool submitted_received = false;
    pair.drain_receiver_payloads (&probe_received, &submitted_received);

    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, removed);
    TEST_ASSERT_TRUE_MESSAGE (ready, "the new connection did not accept the probe");
    TEST_ASSERT_TRUE_MESSAGE (ended, "the submit did not complete after disconnect");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_NOT_FOUND, result);
    TEST_ASSERT_EQUAL_INT (ENOENT, error);
    TEST_ASSERT_TRUE_MESSAGE (probe_received, "the probe was not received");
    TEST_ASSERT_FALSE_MESSAGE (submitted_received, "submitted payload reached the new connection");
}

void test_send_does_not_reach_a_later_connection ()
{
    exercise_reconnect_before_turn (blocked_submitter_t::dealer_send);
}

void test_pair_send_does_not_reach_a_later_connection ()
{
    exercise_reconnect_before_turn (blocked_submitter_t::pair_send);
}

void test_request_does_not_reach_a_later_connection ()
{
    exercise_reconnect_before_turn (blocked_submitter_t::dealer_request);
}

// Closing the socket or shutting down the context between submit turns must
// return TERMINATED with ESHUTDOWN or ETERM respectively.
void exercise_shutdown_before_turn (blocked_submitter_t kind_, bool close_)
{
    blocked_submit_pair_t pair (0, kind_, -1);
    int shutdown = ZLINK_CLOSE_OK;
    bool ended = false;
    zlink_submit_result_t result = ZLINK_SUBMIT_INTERNAL_ERROR;
    int error = 0;
    {
        const auto end = [&] {
            if (close_)
                pair.close_sender ();
            else
                shutdown = zlink_ctx_shutdown (get_test_context ());
        };
        submit_turn_steps_t steps ({{after_turn, [] {}}, {before_turn, end}});
        blocked_submit_call_t call (pair, [&] { steps.arm (); });
        ended = call.finish ();
        result = call.result;
        error = call.error;
    }

    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, shutdown);
    TEST_ASSERT_TRUE_MESSAGE (ended, "the submit did not complete after shutdown");
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_TERMINATED, result);
    TEST_ASSERT_EQUAL_INT (close_ ? ESHUTDOWN : ETERM, error);
}

void test_close_before_turn_ends_send ()
{
    exercise_shutdown_before_turn (blocked_submitter_t::dealer_send, true);
}

void test_close_before_turn_ends_pair_send ()
{
    exercise_shutdown_before_turn (blocked_submitter_t::pair_send, true);
}

void test_context_shutdown_before_turn_ends_send ()
{
    exercise_shutdown_before_turn (blocked_submitter_t::dealer_send, false);
}

void test_context_shutdown_before_turn_ends_pair_send ()
{
    exercise_shutdown_before_turn (blocked_submitter_t::pair_send, false);
}

enum class simple_receive_kind_t
{
    pair_recv,
    dealer_recv_common
};

struct blocking_receive_counter_t
{
    blocking_receive_counter_t () : waits (0) {}
    std::atomic<int> waits;
};

void count_blocking_receive_waits (zlink::blocking_receive_test_phase_t phase_,
                                   void *data_)
{
    if (phase_ == zlink::blocking_receive_test_phase_t::before_mailbox_wait)
        static_cast<blocking_receive_counter_t *> (data_)->waits.fetch_add (1);
}

// Runs a blocking zlink_recv on a socket whose receive reaches the plain
// recv() (PAIR) or recv_common() (DEALER) wait, parks it just before the
// mailbox wait, applies the sender's activate_read from another thread so the
// command hint is consumed, and expects the receive to still find the data.
// Before the receive epoch reached the mailbox wait it slept to RCVTIMEO.
void exercise_simple_blocking_receive (simple_receive_kind_t kind_,
                                       bool publish_only_)
{
    using clock = std::chrono::steady_clock;
    using milliseconds = std::chrono::milliseconds;
    const bool pair = kind_ == simple_receive_kind_t::pair_recv;
    const int timeout = kWaitMilliseconds;
    void *receiver_socket =
      test_context_socket (pair ? ZLINK_SOCKET_PAIR : ZLINK_SOCKET_DEALER);
    void *sender_socket =
      test_context_socket (pair ? ZLINK_SOCKET_PAIR : ZLINK_SOCKET_DEALER);
    zlink::socket_base_t *const core = as_socket (receiver_socket);
    std::unique_ptr<contract_socket_pair_t> fixture;
    if (pair) {
        TEST_ASSERT_SUCCESS_ERRNO (
          zlink_bind (receiver_socket, "inproc://blocking-receive-simple"));
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONNECT_OK,
          zlink_connect (sender_socket, "inproc://blocking-receive-simple"));
    } else {
        set_routing_id_text (receiver_socket, "simple-receiver");
        set_routing_id_text (sender_socket, "simple-sender");
        fixture.reset (
          new contract_socket_pair_t (sender_socket, receiver_socket, 1));
    }
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (receiver_socket, ZLINK_OPT_RCVTIMEO, &timeout,
                        sizeof (timeout)));
    // Attach and drain every setup command so only the data edge remains.
    for (int i = 0; i < 4; ++i) {
        contract_socket_pair_t::pump_owner (core);
        contract_socket_pair_t::pump_owner (as_socket (sender_socket));
    }
    zlink::mailbox_t *const mailbox =
      static_cast<zlink::mailbox_t *> (core->get_mailbox ());
    (void) mailbox->wait_for_command_signal (0);

    blocking_receive_barrier_t gate (blocking_receive_schedule_t::after_drain);
    blocking_receive_counter_t counter;
    zlink_msg_t sent;
    init_part (&sent, "simple");
    zlink_msg_t part;
    size_t count = 0;
    zlink_recv_result_t result = ZLINK_RECV_INTERNAL_ERROR;
    clock::time_point finished;
    std::mutex done_mutex;
    std::condition_variable done_changed;
    bool done = false;
    std::thread receiver ([&] {
        zlink::test_set_blocking_receive_hook (
          publish_only_ ? count_blocking_receive_waits
                        : blocking_receive_barrier_hook,
          publish_only_ ? static_cast<void *> (&counter)
                        : static_cast<void *> (&gate));
        result = zlink_recv (receiver_socket, NULL, &part, 1, &count,
                             ZLINK_RECV_FLAGS_NONE);
        finished = clock::now ();
        std::lock_guard<std::mutex> lock (done_mutex);
        done = true;
        done_changed.notify_one ();
    });

    bool reached = false;
    bool woken = true;
    uint64_t epoch_before = 0;
    uint64_t epoch_after = 0;
    clock::time_point released = clock::now ();
    if (publish_only_) {
        // Progress without any mailbox command must wake the sleeping
        // receiver: its retry reaches the mailbox wait a second time.
        reached = zlink_test_wait_until_step (kWaitMilliseconds, 1, [&] {
            return core->test_command_waiter_count () != 0;
        });
        const int waits_before = counter.waits.load ();
        epoch_before = receive_progress_epoch (core);
        if (reached) {
            released = clock::now ();
            core->test_publish_receive_progress ();
            woken = zlink_test_wait_until_step (timeout / 2, 1, [&] {
                return counter.waits.load () > waits_before;
            });
        }
        epoch_after = receive_progress_epoch (core);
    } else {
        reached = gate.barrier.wait_until_entered (kWaitMilliseconds);
        epoch_before = receive_progress_epoch (core);
    }
    zlink_completion_id_t send_id = 0;
    if (reached) {
        // The data edge is applied to the receiver's socket from this thread
        // while the receiver is parked; it consumes the mailbox hint.
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_send (sender_socket, &sent, 1, ZLINK_SEND_FLAGS_NONE, NULL,
                      &send_id));
        if (!publish_only_) {
            contract_socket_pair_t::pump_owner (core);
            epoch_after = receive_progress_epoch (core);
            released = clock::now ();
            gate.barrier.release ();
        }
    }
    bool completed = false;
    {
        std::unique_lock<std::mutex> lock (done_mutex);
        completed = done_changed.wait_for (lock, milliseconds (2 * timeout),
                                           [&] { return done; });
    }
    if (!completed)
        (void) zlink_ctx_shutdown (get_test_context ());
    receiver.join ();

    const long long elapsed = std::chrono::duration_cast<milliseconds> (
                                finished - released).count ();
    TEST_ASSERT_TRUE_MESSAGE (reached, "receiver did not reach its wait point");
    TEST_ASSERT_TRUE_MESSAGE (completed, "blocking receive missed its wakeup");
    TEST_ASSERT_TRUE_MESSAGE (woken,
                              "receive progress did not wake the mailbox waiter");
    if (!publish_only_)
        TEST_ASSERT_EQUAL_INT (1, gate.barrier.calls.load ());
    TEST_ASSERT_GREATER_THAN_UINT64 (epoch_before, epoch_after);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, result);
    TEST_ASSERT_EQUAL_UINT64 (1, count);
    TEST_ASSERT_EQUAL_STRING ("simple", part_string (&part).c_str ());
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&part));
    // A lost wake would run the receive to its full timeout.
    TEST_ASSERT_LESS_THAN_INT64 (timeout / 2, elapsed);
    test_context_socket_close_zero_linger (sender_socket);
    test_context_socket_close_zero_linger (receiver_socket);
}

void test_blocking_pair_recv_observes_progress_after_drain ()
{
    exercise_simple_blocking_receive (simple_receive_kind_t::pair_recv, false);
}

void test_blocking_dealer_recv_common_observes_progress_after_drain ()
{
    exercise_simple_blocking_receive (
      simple_receive_kind_t::dealer_recv_common, false);
}

void test_blocking_receive_progress_without_command_wakes_mailbox_waiter ()
{
    exercise_simple_blocking_receive (
      simple_receive_kind_t::dealer_recv_common, true);
}

void test_blocking_completion_pull_overlaps_poller_and_keeps_entry_deadline ()
{
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    set_routing_id_text (dealer, "completion-overlap-dealer");
    set_routing_id_text (router, "completion-overlap-router");
    contract_socket_pair_t pair (dealer, router);
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, dealer, dealer, ZLINK_POLLCOMPLETION));
    const int receive_timeout_ms = 200;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_RCVTIMEO, &receive_timeout_ms,
                        sizeof (receive_timeout_ms)));
    const zlink_completion_id_t request_id =
      send_public_request (dealer, "completion-overlap-request");
    const router_part_t request = receive_router_part_now (router);

    one_shot_barrier_t overlap_barrier;
    zlink::test_set_completion_pull_before_wait_hook (
      completion_pull_before_wait_barrier_hook, &overlap_barrier);
    zlink_completion_t completion;
    init_empty_completion (&completion);
    zlink_recv_result_t receive_result = ZLINK_RECV_INTERNAL_ERROR;
    long long overlap_elapsed_ms = 0;
    std::mutex overlap_receiver_mutex;
    std::condition_variable overlap_receiver_changed;
    bool overlap_receiver_done = false;
    std::thread receiver ([&] {
        const std::chrono::steady_clock::time_point started =
          std::chrono::steady_clock::now ();
        receive_result = zlink_completion_recv (
          dealer, &completion, ZLINK_RECV_FLAGS_NONE);
        overlap_elapsed_ms =
          std::chrono::duration_cast<std::chrono::milliseconds> (
            std::chrono::steady_clock::now () - started)
            .count ();
        std::lock_guard<std::mutex> lock (overlap_receiver_mutex);
        overlap_receiver_done = true;
        overlap_receiver_changed.notify_all ();
    });
    const bool overlap_entered =
      overlap_barrier.wait_until_entered (kWaitMilliseconds);
    zlink_poller_event_t event;
    memset (&event, 0, sizeof (event));
    zlink_config_result_t poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
    int poll_count = -1;
    if (overlap_entered) {
        zlink_msg_t reply;
        init_part (&reply, "completion-overlap-reply");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_reply (router, &request.source_rid, request.reply_token,
                       &reply, 1));
        assert_part_consumed (&reply);
        poll_count = zlink_poller_wait (
          poller, &event, 1, kWaitMilliseconds, &poll_error);
    }
    overlap_barrier.release ();
    bool overlap_watchdog_completed = false;
    {
        std::unique_lock<std::mutex> lock (overlap_receiver_mutex);
        overlap_watchdog_completed = overlap_receiver_changed.wait_for (
          lock, std::chrono::milliseconds (750),
          [&] { return overlap_receiver_done; });
    }
    if (!overlap_watchdog_completed)
        (void) zlink_ctx_shutdown (get_test_context ());
    receiver.join ();
    zlink::test_set_completion_pull_before_wait_hook (NULL, NULL);

    TEST_ASSERT_TRUE (overlap_entered);
    TEST_ASSERT_TRUE (overlap_watchdog_completed);
    TEST_ASSERT_LESS_THAN_INT64 (500, overlap_elapsed_ms);
    TEST_ASSERT_EQUAL_INT (1, poll_count);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, poll_error);
    TEST_ASSERT_TRUE ((event.events & ZLINK_POLLCOMPLETION) != 0);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, receive_result);
    TEST_ASSERT_EQUAL_UINT64 (request_id, completion.completion_id);
    zlink_completion_close (&completion);

    // A monitor retains the async command owner. Observe an actual mailbox-CV
    // sleep after each 1 -> 0 and 0 -> 1 registration transition, while one
    // short entry deadline and an independent watchdog bound the whole call.
    zlink_socket_monitor_open_options_t monitor_options;
    memset (&monitor_options, 0, sizeof (monitor_options));
    monitor_options.events = ZLINK_EVENT_ALL;
    void *monitor = zlink_socket_monitor_open (dealer, &monitor_options);
    TEST_ASSERT_NOT_NULL (monitor);
    const int deadline_timeout_ms = 200;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_RCVTIMEO, &deadline_timeout_ms,
                        sizeof (deadline_timeout_ms)));
    one_shot_barrier_t remove_transition_barrier;
    zlink::test_set_completion_pull_before_wait_hook (
      completion_pull_before_wait_barrier_hook, &remove_transition_barrier);
    zlink_completion_t empty;
    init_empty_completion (&empty);
    zlink_recv_result_t timeout_result = ZLINK_RECV_INTERNAL_ERROR;
    int timeout_errno = 0;
    long long elapsed_ms = 0;
    std::mutex timeout_mutex;
    std::condition_variable timeout_changed;
    bool timeout_done = false;
    std::thread timeout_receiver ([&] {
        const std::chrono::steady_clock::time_point started =
          std::chrono::steady_clock::now ();
        errno = 0;
        timeout_result = zlink_completion_recv (
          dealer, &empty, ZLINK_RECV_FLAGS_NONE);
        timeout_errno = zlink_errno ();
        elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds> (
                       std::chrono::steady_clock::now () - started)
                       .count ();
        std::lock_guard<std::mutex> lock (timeout_mutex);
        timeout_done = true;
        timeout_changed.notify_all ();
    });
    const bool remove_transition_entered =
      remove_transition_barrier.wait_until_entered (kWaitMilliseconds);
    zlink_config_result_t remove_result = ZLINK_CONFIG_INTERNAL_ERROR;
    bool slept_after_remove = false;
    if (remove_transition_entered) {
        remove_result = zlink_poller_remove (poller, dealer);
    }
    remove_transition_barrier.release ();
    if (remove_result == ZLINK_CONFIG_OK) {
        slept_after_remove = zlink_test_wait_until (100, [&] {
            return as_socket (dealer)->test_command_waiter_count () != 0;
        });
    }
    bool watchdog_completed = false;
    {
        std::unique_lock<std::mutex> lock (timeout_mutex);
        watchdog_completed = timeout_changed.wait_for (
          lock, std::chrono::milliseconds (1000),
          [&] { return timeout_done; });
    }
    if (!watchdog_completed)
        (void) zlink_ctx_shutdown (get_test_context ());
    timeout_receiver.join ();
    zlink::test_set_completion_pull_before_wait_hook (NULL, NULL);

    one_shot_barrier_t add_transition_barrier;
    zlink::test_set_completion_pull_before_wait_hook (
      completion_pull_before_wait_barrier_hook, &add_transition_barrier);
    zlink_completion_t second_empty;
    init_empty_completion (&second_empty);
    zlink_recv_result_t second_timeout_result = ZLINK_RECV_INTERNAL_ERROR;
    int second_timeout_errno = 0;
    long long second_elapsed_ms = 0;
    std::mutex second_timeout_mutex;
    std::condition_variable second_timeout_changed;
    bool second_timeout_done = false;
    std::thread second_timeout_receiver ([&] {
        const std::chrono::steady_clock::time_point started =
          std::chrono::steady_clock::now ();
        errno = 0;
        second_timeout_result = zlink_completion_recv (
          dealer, &second_empty, ZLINK_RECV_FLAGS_NONE);
        second_timeout_errno = zlink_errno ();
        second_elapsed_ms =
          std::chrono::duration_cast<std::chrono::milliseconds> (
            std::chrono::steady_clock::now () - started)
            .count ();
        std::lock_guard<std::mutex> lock (second_timeout_mutex);
        second_timeout_done = true;
        second_timeout_changed.notify_all ();
    });
    const bool add_transition_entered =
      add_transition_barrier.wait_until_entered (kWaitMilliseconds);
    zlink_config_result_t add_result = ZLINK_CONFIG_INTERNAL_ERROR;
    if (add_transition_entered)
        add_result = zlink_poller_add (
          poller, dealer, dealer, ZLINK_POLLCOMPLETION);
    add_transition_barrier.release ();
    bool slept_after_add = false;
    if (add_result == ZLINK_CONFIG_OK) {
        slept_after_add = zlink_test_wait_until (100, [&] {
            return as_socket (dealer)->test_command_waiter_count () != 0;
        });
    }
    bool second_watchdog_completed = false;
    {
        std::unique_lock<std::mutex> lock (second_timeout_mutex);
        second_watchdog_completed = second_timeout_changed.wait_for (
          lock, std::chrono::milliseconds (750),
          [&] { return second_timeout_done; });
    }
    if (!second_watchdog_completed)
        (void) zlink_ctx_shutdown (get_test_context ());
    second_timeout_receiver.join ();
    zlink::test_set_completion_pull_before_wait_hook (NULL, NULL);

    TEST_ASSERT_TRUE (remove_transition_entered);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, remove_result);
    TEST_ASSERT_TRUE (slept_after_remove);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, add_result);
    TEST_ASSERT_TRUE (add_transition_entered);
    TEST_ASSERT_TRUE (slept_after_add);
    TEST_ASSERT_TRUE (watchdog_completed);
    TEST_ASSERT_TRUE (second_watchdog_completed);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, timeout_result);
    TEST_ASSERT_EQUAL_INT (EAGAIN, timeout_errno);
    TEST_ASSERT_GREATER_OR_EQUAL_INT64 (150, elapsed_ms);
    TEST_ASSERT_LESS_THAN_INT64 (500, elapsed_ms);
    assert_empty_completion (empty);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_NO_DATA, second_timeout_result);
    TEST_ASSERT_EQUAL_INT (EAGAIN, second_timeout_errno);
    TEST_ASSERT_GREATER_OR_EQUAL_INT64 (150, second_elapsed_ms);
    TEST_ASSERT_LESS_THAN_INT64 (500, second_elapsed_ms);
    assert_empty_completion (second_empty);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&monitor));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_remove (poller, dealer));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

void test_blocking_request_send_drains_owned_completions_to_break_hwm_cycle ()
{
    const char *const dealer_rid_text = "completion-hwm-cycle-dealer";
    const char *const router_rid_text = "completion-hwm-cycle-router";
    const size_t worker_request_count = 3;
    const size_t payload_size = 8192;
    const uint64_t hwm = 4096;
    const int initial_send_timeout_ms = 5000;
    const int dealer_send_timeout_ms = 1000;
    const int router_send_timeout_ms = 4000;
    const int router_receive_timeout_ms = 2000;
    const uint32_t request_timeout_ms = 5000;

    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (router);
    TEST_ASSERT_NOT_NULL (dealer);
    set_routing_id_text (router, router_rid_text);
    set_routing_id_text (dealer, dealer_rid_text);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_SNDHWM, &hwm, sizeof (hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_RCVHWM, &hwm, sizeof (hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_SNDTIMEO,
                        &initial_send_timeout_ms,
                        sizeof (initial_send_timeout_ms)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_SNDHWM, &hwm, sizeof (hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_RCVHWM, &hwm, sizeof (hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_SNDTIMEO,
                        &router_send_timeout_ms,
                        sizeof (router_send_timeout_ms)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (router, ZLINK_OPT_RCVTIMEO,
                        &router_receive_timeout_ms,
                        sizeof (router_receive_timeout_ms)));
    contract_socket_pair_t pair (dealer, router, 1, 1, true, hwm);

    // Complete the pair handshake through blocking public operations. This is
    // a state transition, not a settle delay, and leaves both physical queues
    // empty before completion ownership changes.
    zlink_msg_t prime;
    init_part (&prime, "completion-cycle-prime");
    zlink_completion_id_t prime_completion_id = UINT64_MAX;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send (dealer, &prime, 1, ZLINK_SEND_FLAGS_NONE, NULL,
                  &prime_completion_id));
    TEST_ASSERT_EQUAL_UINT64 (0, prime_completion_id);
    assert_part_consumed (&prime);
    const zlink_routing_id_t *prime_source_rid = NULL;
    zlink_reply_token_t prime_reply_token = UINT64_MAX;
    zlink_msg_t prime_received;
    size_t prime_part_count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &prime_source_rid, &prime_reply_token,
                         &prime_received, 1, &prime_part_count,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_NOT_NULL (prime_source_rid);
    TEST_ASSERT_EQUAL_UINT64 (0, prime_reply_token);
    TEST_ASSERT_EQUAL_UINT64 (1, prime_part_count);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_close (&prime_received));

    // Register the sole completion owner before the first request. The call
    // does not return until the async mailbox owner has quiesced, so no hidden
    // completion consumer can drain the physical reply pipe below.
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, dealer, dealer, ZLINK_POLLCOMPLETION));

    const std::chrono::steady_clock::time_point first_request_started =
      std::chrono::steady_clock::now ();
    const cyclic_request_submit_result_t first =
      submit_cyclic_request (dealer, payload_size, request_timeout_ms);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, first.init_result);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, first.submit_result);
    TEST_ASSERT_EQUAL_INT (0, first.submit_errno);
    TEST_ASSERT_NOT_EQUAL (0, first.completion_id);
    TEST_ASSERT_TRUE (first.consumed);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, first.close_result);

    const zlink_routing_id_t *first_source_rid = NULL;
    zlink_reply_token_t first_reply_token = 0;
    zlink_msg_t first_request;
    size_t first_part_count = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_router_recv (router, &first_source_rid, &first_reply_token,
                         &first_request, 1, &first_part_count,
                         ZLINK_RECV_FLAGS_NONE));
    TEST_ASSERT_NOT_NULL (first_source_rid);
    const zlink_routing_id_t first_source_rid_copy = *first_source_rid;
    TEST_ASSERT_NOT_EQUAL (0, first_reply_token);
    TEST_ASSERT_EQUAL_UINT64 (1, first_part_count);
    TEST_ASSERT_EQUAL_UINT64 (payload_size,
                              zlink_msg_size (&first_request));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_close (&first_request));

    zlink_routed_submit_target_t dealer_target;
    memset (&dealer_target, 0, sizeof (dealer_target));
    TEST_ASSERT_EQUAL_INT (
      0, as_socket (dealer)->select_routed_submit_target (
           NULL, &dealer_target));
    const uint64_t dealer_pair_id = dealer_target.transport_pair_id;
    const uint64_t dealer_pair_generation =
      dealer_target.transport_pair_generation;
    TEST_ASSERT_NOT_EQUAL (0, dealer_pair_id);
    TEST_ASSERT_NOT_EQUAL (0, dealer_pair_generation);

    // Inproc creates both socket-owned pipe halves under one pair fence. D/R
    // is a single-lane topology, so the same id selects the router's reply
    // output and the dealer's request output on their respective halves.
    const uint64_t router_pair_id = dealer_pair_id;
    const uint64_t router_pair_generation = dealer_pair_generation;
    TEST_ASSERT_NOT_NULL (as_socket (router)->test_pair_pipe (
      router_pair_id, router_pair_generation, false));

    zlink_msg_t first_reply;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK, zlink_msg_init_size (&first_reply, payload_size));
    memset (zlink_msg_data (&first_reply), 'r', payload_size);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_reply (router, &first_source_rid_copy, first_reply_token,
                   &first_reply, 1));
    assert_part_consumed (&first_reply);

    // One oversize reply is admitted to an empty byte-HWM pipe. Its retained
    // byte charge deterministically makes the next reply hit physical HWM;
    // this is observed without probing or draining the dealer completion side.
    zlink::pipe_t *router_reply_pipe = as_socket (router)->test_pair_pipe (
      router_pair_id, router_pair_generation, true);
    if (!router_reply_pipe)
        router_reply_pipe = as_socket (router)->test_pair_pipe (
          router_pair_id, router_pair_generation, false);
    TEST_ASSERT_NOT_NULL (router_reply_pipe);
    bool first_reply_hwm_full = false;
    uint64_t first_reply_in_flight_bytes = 0;
    router_reply_pipe->test_flow_probe (
      NULL, &first_reply_hwm_full, NULL, NULL,
      &first_reply_in_flight_bytes);
    TEST_ASSERT_TRUE (first_reply_hwm_full);
    TEST_ASSERT_TRUE (first_reply_in_flight_bytes != 0);

    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (dealer, ZLINK_OPT_SNDTIMEO,
                        &dealer_send_timeout_ms,
                        sizeof (dealer_send_timeout_ms)));

    const cyclic_request_submit_result_t second =
      submit_cyclic_request (dealer, payload_size, request_timeout_ms);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, second.init_result);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, second.submit_result);
    TEST_ASSERT_EQUAL_INT (0, second.submit_errno);
    TEST_ASSERT_NOT_EQUAL (0, second.completion_id);
    TEST_ASSERT_TRUE (second.consumed);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, second.close_result);

    // The worker consumes request 2, then blocks its reply behind reply 1.
    // A condition variable fixes the attempt ordering; the pipe's non-mutating
    // test probe fixes the exact EAGAIN/HWM state before this thread proceeds.
    cyclic_reply_worker_sync_t worker_sync;
    cyclic_reply_worker_result_t worker_result;
    std::thread worker (run_cyclic_reply_worker, router,
                        worker_request_count, payload_size, &worker_sync,
                        &worker_result);
    const bool second_reply_attempted =
      worker_sync.wait_for_reply_attempt (1, kWaitMilliseconds);
    uint64_t blocked_reply_in_flight_bytes = 0;
    const bool second_reply_waiting_for_hwm =
      second_reply_attempted
      && wait_for_hwm_credit_waiter (
        router_reply_pipe, kWaitMilliseconds,
        &blocked_reply_in_flight_bytes);

    const cyclic_request_submit_result_t third =
      submit_cyclic_request (dealer, payload_size, request_timeout_ms);

    // With the worker blocked in reply 2, request 3 is the one oversize record
    // admitted to the empty Application pipe. This cached probe proves that
    // request 4's first physical admission must report HWM backpressure.
    bool application_active = false;
    bool application_hwm_full = false;
    bool application_remote_paused = false;
    bool application_credit_waiter = false;
    uint64_t application_in_flight_bytes = 0;
    const bool application_pipe_probed =
      as_socket (dealer)->test_application_pipe_flow_probe (
        dealer_pair_id, dealer_pair_generation, &application_active,
        &application_hwm_full, &application_remote_paused,
        &application_credit_waiter, &application_in_flight_bytes);

    const std::chrono::steady_clock::time_point blocking_request_started =
      std::chrono::steady_clock::now ();
    const cyclic_request_submit_result_t fourth =
      submit_cyclic_request (dealer, payload_size, request_timeout_ms);

    // Do not call completion_recv first: the public contract under regression
    // is the registered POLLCOMPLETION event. The blocking fourth request must
    // borrow this poller's owner gate, drain already-arrived reply 1, and
    // return before SNDTIMEO; only then do we sample the poller and dequeue.
    zlink_poller_event_t first_event;
    memset (&first_event, 0, sizeof (first_event));
    zlink_config_result_t first_poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
    const int first_poll_count = zlink_poller_wait (
      poller, &first_event, 1, request_timeout_ms, &first_poll_error);
    const std::chrono::steady_clock::time_point first_event_observed =
      std::chrono::steady_clock::now ();
    const int64_t blocking_to_event_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (
        first_event_observed - blocking_request_started)
        .count ();
    const int64_t first_request_to_event_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (
        first_event_observed - first_request_started)
        .count ();

    std::vector<zlink_completion_id_t> completion_ids;
    completion_ids.reserve (4);
    completion_ids.push_back (first.completion_id);
    completion_ids.push_back (second.completion_id);
    if (third.submit_result == ZLINK_SUBMIT_OK && third.completion_id != 0)
        completion_ids.push_back (third.completion_id);
    if (fourth.submit_result == ZLINK_SUBMIT_OK && fourth.completion_id != 0)
        completion_ids.push_back (fourth.completion_id);
    std::vector<bool> completion_seen (completion_ids.size (), false);
    size_t completion_count = 0;
    bool completion_shape_ok = true;
    const std::chrono::steady_clock::time_point completion_deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::milliseconds (request_timeout_ms);
    bool have_completion_event = first_poll_count == 1;
    while (completion_count != completion_ids.size ()
           && std::chrono::steady_clock::now () < completion_deadline) {
        if (!have_completion_event) {
            zlink_poller_event_t event;
            memset (&event, 0, sizeof (event));
            zlink_config_result_t poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
            have_completion_event =
              zlink_poller_wait (poller, &event, 1, kWaitMilliseconds,
                                 &poll_error)
                == 1
              && poll_error == ZLINK_CONFIG_OK
              && event.socket == dealer
              && (event.events & ZLINK_POLLCOMPLETION) != 0;
            if (!have_completion_event)
                break;
        }
        have_completion_event = false;

        zlink_completion_t completion;
        init_empty_completion (&completion);
        const zlink_recv_result_t result = zlink_completion_recv (
          dealer, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result != ZLINK_RECV_OK) {
            completion_shape_ok = false;
            break;
        }
        size_t matched = completion_ids.size ();
        for (size_t i = 0; i != completion_ids.size (); ++i) {
            if (completion_ids[i] == completion.completion_id) {
                matched = i;
                break;
            }
        }
        completion_shape_ok =
          completion_shape_ok && matched != completion_ids.size ()
          && !completion_seen[matched]
          && completion.kind == ZLINK_COMPLETION_REQUEST
          && completion.request_result == ZLINK_REQUEST_OK
          && completion.reply_part_count == 1
          && zlink_msg_size (&completion.reply_parts[0]) == payload_size;
        if (matched != completion_ids.size () && !completion_seen[matched]) {
            completion_seen[matched] = true;
            ++completion_count;
        }
        zlink_completion_close (&completion);
    }

    worker.join ();
    const zlink_config_result_t remove_result =
      zlink_poller_remove (poller, dealer);
    const zlink_close_result_t destroy_result = zlink_poller_destroy (&poller);
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);

    TEST_ASSERT_TRUE (second_reply_attempted);
    TEST_ASSERT_TRUE (second_reply_waiting_for_hwm);
    TEST_ASSERT_TRUE (blocked_reply_in_flight_bytes != 0);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, third.init_result);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, third.submit_result);
    TEST_ASSERT_EQUAL_INT (0, third.submit_errno);
    TEST_ASSERT_NOT_EQUAL (0, third.completion_id);
    TEST_ASSERT_TRUE (third.consumed);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, third.close_result);
    TEST_ASSERT_TRUE (application_pipe_probed);
    TEST_ASSERT_TRUE (application_hwm_full);
    TEST_ASSERT_FALSE (application_remote_paused);
    TEST_ASSERT_TRUE (application_in_flight_bytes != 0);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, fourth.init_result);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, fourth.submit_result);
    TEST_ASSERT_EQUAL_INT (0, fourth.submit_errno);
    TEST_ASSERT_NOT_EQUAL (0, fourth.completion_id);
    TEST_ASSERT_TRUE (fourth.consumed);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, fourth.close_result);
    TEST_ASSERT_EQUAL_INT (1, first_poll_count);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, first_poll_error);
    TEST_ASSERT_EQUAL_PTR (dealer, first_event.socket);
    TEST_ASSERT_EQUAL_PTR (dealer, first_event.user_data);
    TEST_ASSERT_TRUE (
      (first_event.events & ZLINK_POLLCOMPLETION) != 0);
    TEST_ASSERT_TRUE (blocking_to_event_ms >= 0);
    TEST_ASSERT_TRUE (blocking_to_event_ms < dealer_send_timeout_ms);
    TEST_ASSERT_TRUE (first_request_to_event_ms >= 0);
    TEST_ASSERT_TRUE (first_request_to_event_ms < request_timeout_ms);
    TEST_ASSERT_EQUAL_UINT64 (worker_request_count, worker_result.received);
    TEST_ASSERT_EQUAL_UINT64 (worker_request_count, worker_result.replied);
    TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, worker_result.recv_result);
    TEST_ASSERT_EQUAL_INT (ZLINK_SUBMIT_OK, worker_result.reply_result);
    TEST_ASSERT_TRUE (completion_shape_ok);
    TEST_ASSERT_EQUAL_UINT64 (4, completion_ids.size ());
    TEST_ASSERT_EQUAL_UINT64 (completion_ids.size (), completion_count);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, remove_result);
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, destroy_result);
}

void test_handover_resolves_queued_reply_before_pair_failure ()
{
    void *requester = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *old_peer = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *new_peer = test_context_socket (ZLINK_SOCKET_ROUTER);
    set_routing_id_text (requester, "handover-requester");
    set_routing_id_text (old_peer, "handover-peer");
    set_routing_id_text (new_peer, "handover-peer");
    const int handover = ZLINK_RID_DUPLICATE_HANDOVER;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_option (requester, ZLINK_OPT_RID_DUPLICATE_POLICY,
                        &handover, sizeof handover));
    contract_socket_pair_t old_pair (requester, old_peer, 31, 1);
    const zlink_routing_id_t peer_rid = make_rid ("handover-peer");
    int old_context = 1;
    int unanswered_context = 2;
    const zlink_completion_id_t old_id = send_router_request_to (
      requester, peer_rid, "old-request", &old_context);
    const router_part_t old_request = receive_router_part_now (old_peer);
    const zlink_completion_id_t unanswered_id = send_router_request_to (
      requester, peer_rid, "unanswered-request", &unanswered_context);
    (void) receive_router_part_now (old_peer);

    // Register the completion owner before flushing the reply so command
    // progress cannot drain it before the replacement Application is attached.
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, requester, requester, ZLINK_POLLCOMPLETION));
    zlink_msg_t reply;
    init_part (&reply, "old-reply");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_reply (old_peer, &old_request.source_rid, old_request.reply_token,
                   &reply, 1));
    assert_part_consumed (&reply);
    TEST_ASSERT_TRUE (old_pair.completion[0]->check_read ());

    contract_socket_pair_t new_pair (requester, new_peer, 31, 2);
    // Handover changes the old Application RID, while its Completion source
    // retains the submitted RID and original pair identity.
    TEST_ASSERT_TRUE (
      old_pair.application[0]->get_routing_id ().size () != peer_rid.size
      || memcmp (old_pair.application[0]->get_routing_id ().data (),
                  peer_rid.data, peer_rid.size) != 0);
    TEST_ASSERT_EQUAL_UINT64 (peer_rid.size,
      old_pair.completion[0]->get_routing_id ().size ());
    TEST_ASSERT_EQUAL_MEMORY (peer_rid.data,
      old_pair.completion[0]->get_routing_id ().data (), peer_rid.size);
    bool old_seen = false;
    bool unanswered_seen = false;
    int old_result = -1;
    size_t old_reply_count = 0;
    std::string old_payload;
    for (size_t i = 0; i != 2; ++i) {
        zlink_completion_t completion = receive_completion_now (requester);
        if (completion.completion_id == old_id) {
            TEST_ASSERT_FALSE (old_seen);
            old_seen = true;
            old_result = completion.request_result;
            old_reply_count = completion.reply_part_count;
            if (old_reply_count == 1)
                old_payload = part_string (&completion.reply_parts[0]);
            TEST_ASSERT_EQUAL_PTR (&old_context, completion.user_context);
        } else {
            TEST_ASSERT_EQUAL_UINT64 (unanswered_id, completion.completion_id);
            TEST_ASSERT_FALSE (unanswered_seen);
            unanswered_seen = true;
            TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_NOT_CONNECTED,
                                   completion.request_result);
            TEST_ASSERT_EQUAL_PTR (&unanswered_context, completion.user_context);
        }
        zlink_completion_close (&completion);
    }
    TEST_ASSERT_TRUE (old_seen);
    TEST_ASSERT_TRUE (unanswered_seen);

    int new_context = 3;
    const zlink_completion_id_t new_id = send_router_request_to (
      requester, peer_rid, "new-request", &new_context);
    const router_part_t new_request = receive_router_part_now (new_peer);
    init_part (&reply, "new-reply");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_reply (new_peer, &new_request.source_rid, new_request.reply_token,
                   &reply, 1));
    assert_part_consumed (&reply);
    zlink_completion_t completion = receive_completion_now (requester);
    TEST_ASSERT_EQUAL_UINT64 (new_id, completion.completion_id);
    TEST_ASSERT_EQUAL_PTR (&new_context, completion.user_context);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
    TEST_ASSERT_EQUAL_UINT64 (1, completion.reply_part_count);
    TEST_ASSERT_EQUAL_STRING ("new-reply",
      part_string (&completion.reply_parts[0]).c_str ());
    zlink_completion_close (&completion);
    init_empty_completion (&completion);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_completion_recv (requester, &completion, ZLINK_RECV_FLAGS_DONTWAIT));
    assert_empty_completion (completion);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_remove (poller, requester));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    test_context_socket_close_zero_linger (requester);
    test_context_socket_close_zero_linger (old_peer);
    test_context_socket_close_zero_linger (new_peer);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, old_result);
    TEST_ASSERT_EQUAL_UINT64 (1, old_reply_count);
    TEST_ASSERT_EQUAL_STRING ("old-reply", old_payload.c_str ());
}

void test_completion_pipe_budget_is_fair_and_stale_requeue_is_fenced ()
{
    const char *const requester_rid_text = "completion-budget-requester";
    const char *const responder_a_rid_text = "completion-budget-a";
    const char *const responder_b_rid_text = "completion-budget-b";
    const size_t budget =
      zlink::socket_reqrep_internal::completion_pipe_record_budget;
    const size_t a_record_count = budget * 4;

    void *requester = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *responder_a = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *responder_b = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_NOT_NULL (requester);
    TEST_ASSERT_NOT_NULL (responder_a);
    TEST_ASSERT_NOT_NULL (responder_b);
    set_routing_id_text (requester, requester_rid_text);
    set_routing_id_text (responder_a, responder_a_rid_text);
    set_routing_id_text (responder_b, responder_b_rid_text);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (responder_a,
                               ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID,
                               requester_rid_text,
                               strlen (requester_rid_text)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (responder_b,
                               ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID,
                               requester_rid_text,
                               strlen (requester_rid_text)));
    contract_socket_pair_t pair_a (requester, responder_a, 1);
    contract_socket_pair_t pair_b (requester, responder_b, 2);

    const zlink_routing_id_t responder_a_rid =
      make_rid (responder_a_rid_text);
    const zlink_routing_id_t responder_b_rid =
      make_rid (responder_b_rid_text);
    uint64_t pair_a_id = 0;
    uint64_t pair_a_generation = 0;
    uint64_t pair_b_id = 0;
    uint64_t pair_b_generation = 0;

    std::vector<int> contexts_a (a_record_count);
    std::vector<zlink_completion_id_t> completion_ids_a;
    std::vector<router_part_t> requests_a;
    completion_ids_a.reserve (a_record_count);
    requests_a.reserve (a_record_count);
    for (size_t i = 0; i != a_record_count; ++i) {
        contexts_a[i] = static_cast<int> (i);
        completion_ids_a.push_back (send_router_request_to (
          requester, responder_a_rid, "fairness-request-a",
          &contexts_a[i]));
        requests_a.push_back (receive_router_part_now (responder_a));
    }

    int context_b = 0x5b;
    const zlink_completion_id_t completion_id_b = send_router_request_to (
      requester, responder_b_rid, "fairness-request-b", &context_b);
    const router_part_t request_b =
      receive_router_part_now (responder_b);

    //  The first routed request on each connection also proves that both
    //  inproc owners have adopted their Application and Completion halves.
    //  Resolve the exact pair keys only after that owner progress has occurred.
    assert_ready_pair (requester, responder_a, responder_b, responder_a_rid,
                         &pair_a_id, &pair_a_generation);
    assert_ready_pair (requester, responder_a, responder_b, responder_b_rid,
                         &pair_b_id, &pair_b_generation);

    //  Register the sole completion owner before any reply is emitted. This
    //  lets the test establish A then B in the ready-pair deque without an
    //  asynchronous owner consuming either source in between.
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, requester, requester,
                        ZLINK_POLLCOMPLETION));

    //  Every A reply is multipart. The 64-unit budget therefore proves both
    //  that a record is never split and that parts are not counted as records.
    for (size_t i = 0; i != requests_a.size (); ++i) {
        zlink_msg_t reply[2];
        init_part (&reply[0], "fairness-a-prefix");
        init_part (&reply[1], "fairness-a-final");
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_reply (responder_a, &requests_a[i].source_rid,
                       requests_a[i].reply_token, reply, 2));
        assert_part_consumed (&reply[0]);
        assert_part_consumed (&reply[1]);
    }
    assert_completion_pair_queued (requester, pair_a_id,
                                     pair_a_generation);

    zlink_msg_t reply_b;
    init_part (&reply_b, "fairness-b-final");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_reply (responder_b, &request_b.source_rid,
                   request_b.reply_token, &reply_b, 1));
    assert_part_consumed (&reply_b);
    assert_completion_pair_queued (requester, pair_b_id,
                                     pair_b_generation);

    zlink_poller_event_t event;
    memset (&event, 0, sizeof (event));
    zlink_config_result_t poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
    TEST_ASSERT_EQUAL_INT (
      1, zlink_poller_wait (poller, &event, 1, kWaitMilliseconds,
                            &poll_error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, poll_error);
    TEST_ASSERT_EQUAL_PTR (requester, event.socket);
    TEST_ASSERT_TRUE ((event.events & ZLINK_POLLCOMPLETION) != 0);

    for (size_t i = 0; i != budget; ++i) {
        zlink_completion_t completion;
        init_empty_completion (&completion);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_completion_recv (requester, &completion,
                                 ZLINK_RECV_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST, completion.kind);
        TEST_ASSERT_EQUAL_UINT64 (completion_ids_a[i],
                                  completion.completion_id);
        TEST_ASSERT_EQUAL_PTR (&contexts_a[i], completion.user_context);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
        TEST_ASSERT_EQUAL_UINT64 (2, completion.reply_part_count);
        TEST_ASSERT_EQUAL_STRING (
          "fairness-a-prefix",
          part_string (&completion.reply_parts[0]).c_str ());
        TEST_ASSERT_EQUAL_STRING (
          "fairness-a-final",
          part_string (&completion.reply_parts[1]).c_str ());
        zlink_completion_close (&completion);
    }

    //  A consumed exactly one 64-record turn. B must therefore be record 65,
    //  while A's remaining three budgets sit at the ready-queue tail.
    zlink_completion_t completion_b;
    init_empty_completion (&completion_b);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (requester, &completion_b,
                             ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (completion_id_b,
                              completion_b.completion_id);
    TEST_ASSERT_EQUAL_PTR (&context_b, completion_b.user_context);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK,
                           completion_b.request_result);
    TEST_ASSERT_EQUAL_UINT64 (1, completion_b.reply_part_count);
    TEST_ASSERT_EQUAL_STRING (
      "fairness-b-final",
      part_string (&completion_b.reply_parts[0]).c_str ());
    zlink_completion_close (&completion_b);
    TEST_ASSERT_TRUE (as_socket (requester)->test_completion_pair_queued (
      pair_a_id, pair_a_generation));

    //  A poller implementation may observe another mailbox edge before its
    //  first wait returns. Remove every already-published A record before
    //  installing the barrier; DONTWAIT completion pulls do not own physical
    //  draining.
    size_t next_a_completion = budget;
    while (true) {
        zlink_completion_t already_published;
        init_empty_completion (&already_published);
        errno = 0;
        const zlink_recv_result_t result = zlink_completion_recv (
          requester, &already_published, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_NO_DATA) {
            TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
            assert_empty_completion (already_published);
            break;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, result);
        TEST_ASSERT_LESS_THAN_UINT64 (a_record_count, next_a_completion);
        TEST_ASSERT_EQUAL_UINT64 (completion_ids_a[next_a_completion],
                                  already_published.completion_id);
        TEST_ASSERT_EQUAL_PTR (&contexts_a[next_a_completion],
                               already_published.user_context);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK,
                               already_published.request_result);
        TEST_ASSERT_EQUAL_UINT64 (2,
                                  already_published.reply_part_count);
        zlink_completion_close (&already_published);
        ++next_a_completion;
    }
    TEST_ASSERT_TRUE (next_a_completion + budget <= a_record_count);
    TEST_ASSERT_TRUE (as_socket (requester)->test_completion_pair_queued (
      pair_a_id, pair_a_generation));

    //  Pause the next A owner turn after its 64th whole record but before the
    //  budget result can requeue the source. A pipe termination command must
    //  wait for this same lifecycle turn, then retire the old generation after
    //  the bounded owner work completes.
    completion_budget_barrier_t barrier;
    barrier.socket = as_socket (requester);
    barrier.pair_id = pair_a_id;
    barrier.generation = pair_a_generation;
    zlink::socket_reqrep_internal::
      test_set_completion_pipe_budget_exhausted_hook (
        completion_budget_barrier_hook, &barrier);

    zlink_poller_event_t owner_event;
    memset (&owner_event, 0, sizeof (owner_event));
    zlink_config_result_t owner_poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
    int owner_poll_result = -1;
    std::thread owner_turn ([&] {
        owner_poll_result = zlink_poller_wait (
          poller, &owner_event, 1, kWaitMilliseconds, &owner_poll_error);
    });
    const bool barrier_entered =
      barrier.wait_until_entered (kWaitMilliseconds);
    if (!barrier_entered) {
        zlink::socket_reqrep_internal::
          test_set_completion_pipe_budget_exhausted_hook (NULL, NULL);
        barrier.release ();
        owner_turn.join ();
        TEST_FAIL_MESSAGE ("completion owner did not reach the budget barrier");
    }

    lifecycle_turn_contention_t command_contention;
    command_sync_probe_t term_probe (
      static_cast<int> (zlink::command_t::pipe_term));
    barrier.socket->test_set_receive_record_hooks (
      NULL, observe_lifecycle_turn_contention, &command_contention);
    barrier.socket->test_set_receive_command_sync_probe_hook (
      observe_command_sync_probe, &term_probe);

    pair_a.application[1]->terminate (false);
    pair_a.completion[1]->terminate (false);
    int command_process_result = -1;
    std::thread command_turn ([&] {
        command_process_result = barrier.socket->test_process_commands_only ();
    });
    const bool command_contended =
      command_contention.wait_until_contended (kWaitMilliseconds);
    bool command_unapplied_while_barrier = false;
    {
        std::lock_guard<std::mutex> lock (term_probe.mutex);
        command_unapplied_while_barrier = !term_probe.observed;
    }
    barrier.release ();
    owner_turn.join ();
    command_turn.join ();
    barrier.socket->test_set_receive_record_hooks (NULL, NULL, NULL);
    barrier.socket->test_set_receive_command_sync_probe_hook (NULL, NULL);
    pair_a.pump ();
    const bool old_completion_detached = completion_lane_detached (
      requester, pair_a_id, pair_a_generation);

    TEST_ASSERT_TRUE_MESSAGE (
      command_contended,
      "pipe termination command did not contend for the completion owner turn");
    TEST_ASSERT_TRUE_MESSAGE (
      command_unapplied_while_barrier,
      "pipe termination applied before the completion owner released its turn");
    TEST_ASSERT_EQUAL_INT (0, command_process_result);
    TEST_ASSERT_TRUE (term_probe.observed);
    // The draining owner may reuse its turn after releasing the barrier;
    // either owner must apply every command under that same exclusion.
    TEST_ASSERT_TRUE (term_probe.all_commands_owned);
    TEST_ASSERT_TRUE (old_completion_detached);
    TEST_ASSERT_EQUAL_INT (1, owner_poll_result);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, owner_poll_error);
    TEST_ASSERT_EQUAL_PTR (requester, owner_event.socket);
    TEST_ASSERT_TRUE (
      (owner_event.events & ZLINK_POLLCOMPLETION) != 0);

    //  The in-flight owner may publish exactly the 64 records it completed
    //  before the barrier. Pair termination then resolves the remaining
    //  complete replies already in the source FIFO, each exactly once; a stale
    //  tail requeue must not deliver any of them again.
    const size_t after_barrier_completion = next_a_completion + budget;
    for (size_t i = next_a_completion; i != after_barrier_completion; ++i) {
        zlink_completion_t completion;
        init_empty_completion (&completion);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_completion_recv (requester, &completion,
                                 ZLINK_RECV_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT64 (completion_ids_a[i],
                                  completion.completion_id);
        TEST_ASSERT_EQUAL_PTR (&contexts_a[i], completion.user_context);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
        TEST_ASSERT_EQUAL_UINT64 (2, completion.reply_part_count);
        zlink_completion_close (&completion);
    }
    std::vector<bool> detached_request_seen (a_record_count, false);
    while (true) {
        zlink_completion_t detached_completion;
        init_empty_completion (&detached_completion);
        errno = 0;
        const zlink_recv_result_t detached_result = zlink_completion_recv (
          requester, &detached_completion, ZLINK_RECV_FLAGS_DONTWAIT);
        if (detached_result == ZLINK_RECV_NO_DATA) {
            TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
            assert_empty_completion (detached_completion);
            break;
        }
        TEST_ASSERT_EQUAL_INT (ZLINK_RECV_OK, detached_result);
        TEST_ASSERT_EQUAL_INT (ZLINK_COMPLETION_REQUEST,
                               detached_completion.kind);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK,
                               detached_completion.request_result);
        TEST_ASSERT_EQUAL_UINT64 (2, detached_completion.reply_part_count);
        size_t matched = a_record_count;
        for (size_t i = after_barrier_completion; i != a_record_count; ++i) {
            if (completion_ids_a[i] == detached_completion.completion_id) {
                matched = i;
                break;
            }
        }
        TEST_ASSERT_LESS_THAN_UINT64 (a_record_count, matched);
        TEST_ASSERT_FALSE (detached_request_seen[matched]);
        TEST_ASSERT_EQUAL_PTR (&contexts_a[matched],
                               detached_completion.user_context);
        detached_request_seen[matched] = true;
        zlink_completion_close (&detached_completion);
    }
    for (size_t i = after_barrier_completion; i != a_record_count; ++i)
        TEST_ASSERT_TRUE (detached_request_seen[i]);
    TEST_ASSERT_FALSE (as_socket (requester)->test_completion_pair_queued (
      pair_a_id, pair_a_generation));

    void *replacement_a = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_NOT_NULL (replacement_a);
    set_routing_id_text (replacement_a, responder_a_rid_text);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_set_router_option (replacement_a,
                               ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID,
                               requester_rid_text,
                               strlen (requester_rid_text)));
    contract_socket_pair_t replacement_pair (requester, replacement_a, 1, 2);

    uint64_t replacement_pair_id = 0;
    uint64_t replacement_generation = 0;
    int replacement_context = 0x6a;
    const zlink_completion_id_t replacement_completion_id =
      send_router_request_to (requester, responder_a_rid,
                              "replacement-request", &replacement_context);
    const router_part_t replacement_request =
      receive_router_part_now (replacement_a);
    assert_ready_pair (requester, replacement_a, responder_b,
                         responder_a_rid, &replacement_pair_id,
                         &replacement_generation);
    TEST_ASSERT_TRUE (replacement_pair_id != pair_a_id
                      || replacement_generation != pair_a_generation);
    zlink_msg_t replacement_reply;
    init_part (&replacement_reply, "replacement-reply");
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_reply (replacement_a, &replacement_request.source_rid,
                   replacement_request.reply_token, &replacement_reply, 1));
    assert_part_consumed (&replacement_reply);
    assert_completion_pair_queued (requester, replacement_pair_id,
                                     replacement_generation);

    memset (&event, 0, sizeof (event));
    poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
    TEST_ASSERT_EQUAL_INT (
      1, zlink_poller_wait (poller, &event, 1, kWaitMilliseconds,
                            &poll_error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, poll_error);
    TEST_ASSERT_FALSE (as_socket (requester)->test_completion_pair_queued (
      pair_a_id, pair_a_generation));

    zlink_completion_t replacement_completion;
    init_empty_completion (&replacement_completion);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (requester, &replacement_completion,
                             ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (replacement_completion_id,
                              replacement_completion.completion_id);
    TEST_ASSERT_EQUAL_PTR (&replacement_context,
                           replacement_completion.user_context);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK,
                           replacement_completion.request_result);
    TEST_ASSERT_EQUAL_UINT64 (1,
                              replacement_completion.reply_part_count);
    TEST_ASSERT_EQUAL_STRING (
      "replacement-reply",
      part_string (&replacement_completion.reply_parts[0]).c_str ());
    zlink_completion_close (&replacement_completion);

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_remove (poller, requester));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK,
                           zlink_poller_destroy (&poller));
    test_context_socket_close_zero_linger (responder_a);
    test_context_socket_close_zero_linger (replacement_a);
    test_context_socket_close_zero_linger (responder_b);
    test_context_socket_close_zero_linger (requester);
}

void test_count1_completion_ready_queue_preserves_fifo_and_reuses_pipe_node ()
{
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_NOT_NULL (router);
    TEST_ASSERT_NOT_NULL (dealer);
    set_routing_id_text (router, "count1-ready-router");
    set_routing_id_text (dealer, "count1-ready-dealer");
    contract_socket_pair_t pair (dealer, router);

    // A blocking public round trip completes pair admission without a fixed
    // settle interval and leaves the shared Application FIFO empty.
    prime_router_dealer_route (dealer, router);
    zlink_routed_submit_target_t target;
    memset (&target, 0, sizeof (target));
    TEST_ASSERT_EQUAL_INT (
      0, as_socket (dealer)->select_routed_submit_target (NULL, &target));
    TEST_ASSERT_NOT_EQUAL (0, target.transport_pair_id);
    TEST_ASSERT_NOT_EQUAL (0, target.transport_pair_generation);

    // Registration quiesces the asynchronous owner. Until poller_wait below,
    // mailbox progress may classify a private head but cannot consume it.
    void *poller = zlink_poller_new ();
    TEST_ASSERT_NOT_NULL (poller);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_poller_add (poller, dealer, dealer, ZLINK_POLLCOMPLETION));

    int contexts[3] = {0x31, 0x32, 0x33};
    const char *const request_payloads[3] = {
      "count1-request-a", "count1-request-b", "count1-request-c"};
    const char *const reply_payloads[3] = {
      "count1-reply-a", "count1-reply-b", "count1-reply-c"};
    zlink_completion_id_t completion_ids[3] = {0, 0, 0};
    router_part_t requests[3];
    for (size_t i = 0; i != 2; ++i) {
        zlink_msg_t request;
        init_part (&request, request_payloads[i]);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_request (dealer, NULL, &request, 1,
                         ZLINK_SEND_FLAGS_DONTWAIT, 5000, &contexts[i],
                         &completion_ids[i]));
        TEST_ASSERT_NOT_EQUAL (0, completion_ids[i]);
        assert_part_consumed (&request);
        requests[i] = receive_router_part_now (router);
        TEST_ASSERT_NOT_EQUAL (0, requests[i].reply_token);
    }

    // Put one public DATA record ahead of both private replies on the same
    // physical FIFO. Classification must leave that pipe public and must not
    // publish its private-ready node until DATA has been consumed.
    const char public_payload[] = "count1-public-before-replies";
    zlink_msg_t public_part;
    init_part (&public_part, public_payload);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_send_rid (router, &requests[0].source_rid, &public_part, 1,
                      ZLINK_SEND_FLAGS_NONE, NULL, NULL));
    assert_part_consumed (&public_part);
    for (size_t i = 0; i != 2; ++i) {
        zlink_msg_t reply;
        init_part (&reply, reply_payloads[i]);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_SUBMIT_OK,
          zlink_reply (router, &requests[i].source_rid,
                       requests[i].reply_token, &reply, 1));
        assert_part_consumed (&reply);
    }

    (void) as_socket (dealer)->test_process_commands_only ();
    TEST_ASSERT_FALSE (as_socket (dealer)->test_completion_pair_queued (
      target.transport_pair_id, target.transport_pair_generation));
    receive_dealer_data_now (dealer, public_payload);
    assert_completion_pair_queued (
      dealer, target.transport_pair_id, target.transport_pair_generation);

    zlink_poller_event_t event;
    memset (&event, 0, sizeof (event));
    zlink_config_result_t poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
    TEST_ASSERT_EQUAL_INT (
      1, zlink_poller_wait (poller, &event, 1, kWaitMilliseconds,
                            &poll_error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, poll_error);
    TEST_ASSERT_EQUAL_PTR (dealer, event.socket);
    TEST_ASSERT_TRUE ((event.events & ZLINK_POLLCOMPLETION) != 0);
    TEST_ASSERT_FALSE (as_socket (dealer)->test_completion_pair_queued (
      target.transport_pair_id, target.transport_pair_generation));

    for (size_t i = 0; i != 2; ++i) {
        zlink_completion_t completion;
        init_empty_completion (&completion);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_RECV_OK,
          zlink_completion_recv (dealer, &completion,
                                 ZLINK_RECV_FLAGS_DONTWAIT));
        TEST_ASSERT_EQUAL_UINT64 (completion_ids[i], completion.completion_id);
        TEST_ASSERT_EQUAL_PTR (&contexts[i], completion.user_context);
        TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
        TEST_ASSERT_EQUAL_UINT64 (1, completion.reply_part_count);
        TEST_ASSERT_EQUAL_STRING (
          reply_payloads[i],
          part_string (&completion.reply_parts[0]).c_str ());
        zlink_completion_close (&completion);
    }

    // A second idle->queued->draining->idle cycle reuses the same intrusive
    // pipe node and proves that neither the atomic dedupe state nor its link is
    // left stale by the first finite owner batch.
    zlink_msg_t request;
    init_part (&request, request_payloads[2]);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_request (dealer, NULL, &request, 1, ZLINK_SEND_FLAGS_DONTWAIT,
                     5000, &contexts[2], &completion_ids[2]));
    TEST_ASSERT_NOT_EQUAL (0, completion_ids[2]);
    assert_part_consumed (&request);
    requests[2] = receive_router_part_now (router);

    zlink_msg_t reply;
    init_part (&reply, reply_payloads[2]);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_SUBMIT_OK,
      zlink_reply (router, &requests[2].source_rid,
                   requests[2].reply_token, &reply, 1));
    assert_part_consumed (&reply);
    assert_completion_pair_queued (
      dealer, target.transport_pair_id, target.transport_pair_generation);

    memset (&event, 0, sizeof (event));
    poll_error = ZLINK_CONFIG_INTERNAL_ERROR;
    TEST_ASSERT_EQUAL_INT (
      1, zlink_poller_wait (poller, &event, 1, kWaitMilliseconds,
                            &poll_error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, poll_error);
    TEST_ASSERT_TRUE ((event.events & ZLINK_POLLCOMPLETION) != 0);
    TEST_ASSERT_FALSE (as_socket (dealer)->test_completion_pair_queued (
      target.transport_pair_id, target.transport_pair_generation));

    zlink_completion_t completion;
    init_empty_completion (&completion);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_OK,
      zlink_completion_recv (dealer, &completion,
                             ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_UINT64 (completion_ids[2], completion.completion_id);
    TEST_ASSERT_EQUAL_PTR (&contexts[2], completion.user_context);
    TEST_ASSERT_EQUAL_INT (ZLINK_REQUEST_OK, completion.request_result);
    TEST_ASSERT_EQUAL_UINT64 (1, completion.reply_part_count);
    TEST_ASSERT_EQUAL_STRING (
      reply_payloads[2], part_string (&completion.reply_parts[0]).c_str ());
    zlink_completion_close (&completion);

    init_empty_completion (&completion);
    errno = 0;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_RECV_NO_DATA,
      zlink_completion_recv (dealer, &completion,
                             ZLINK_RECV_FLAGS_DONTWAIT));
    TEST_ASSERT_EQUAL_INT (EAGAIN, zlink_errno ());
    assert_empty_completion (completion);

    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_poller_remove (poller, dealer));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_poller_destroy (&poller));
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}
}

int main ()
{
    UNITY_BEGIN ();
    if (should_run_phase3_request_test ("test_handover_resolves_queued_reply_before_pair_failure"))
        RUN_TEST (test_handover_resolves_queued_reply_before_pair_failure);
    if (should_run_phase3_request_test (
          "test_pair_end_returns_idle_and_checked_out_reply_capacity"))
        RUN_TEST (test_pair_end_returns_idle_and_checked_out_reply_capacity);
    if (should_run_phase3_request_test ("test_pair_end_redrives_request_blocked_on_reply_capacity"))
        RUN_TEST (test_pair_end_redrives_request_blocked_on_reply_capacity);
    if (should_run_phase3_request_test ("test_pair_end_inside_reply_write_is_not_connected"))
        RUN_TEST (test_pair_end_inside_reply_write_is_not_connected);
    if (should_run_phase3_request_test (
          "test_expired_reply_finds_recovery_applied_before_its_turn"))
        RUN_TEST (test_expired_reply_finds_recovery_applied_before_its_turn);
    if (should_run_phase3_request_test ("test_logical_rid_revoke_returns_checked_out_reply_capacity_once"))
        RUN_TEST (test_logical_rid_revoke_returns_checked_out_reply_capacity_once);
    if (should_run_phase3_request_test ("test_router_reply_whole_record_runtime_failure_retains_token"))
        RUN_TEST (test_router_reply_whole_record_runtime_failure_retains_token);
    if (should_run_phase3_request_test ("test_multipart_reply_waits_for_final_part_credit"))
        RUN_TEST (test_multipart_reply_waits_for_final_part_credit);
    if (should_run_phase3_request_test ("test_multipart_reply_final_part_credit_times_out"))
        RUN_TEST (test_multipart_reply_final_part_credit_times_out);
    if (should_run_phase3_request_test ("test_router_request_receive_survives_source_disconnect"))
        RUN_TEST (test_router_request_receive_survives_source_disconnect);
    if (should_run_phase3_request_test ("test_blocking_request_success_releases_source_after_physical_scope"))
        RUN_TEST (test_blocking_request_success_releases_source_after_physical_scope);
    if (should_run_phase3_request_test ("test_late_zero_copy_reply_release_reenters_unregistered_none_pull"))
        RUN_TEST (test_late_zero_copy_reply_release_reenters_unregistered_none_pull);
    if (should_run_phase3_request_test ("test_late_zero_copy_reply_release_reenters_poller_wait"))
        RUN_TEST (test_late_zero_copy_reply_release_reenters_poller_wait);
    if (should_run_phase3_request_test ("test_zero_copy_reply_payload_export_oom_releases_outside_poller_drain"))
        RUN_TEST (test_zero_copy_reply_payload_export_oom_releases_outside_poller_drain);
    if (should_run_phase3_request_test ("test_blocking_completion_pull_observes_command_consumed_before_wait"))
        RUN_TEST (test_blocking_completion_pull_observes_command_consumed_before_wait);
    if (should_run_phase3_request_test ("test_blocking_receive_observes_progress_after_claim"))
        RUN_TEST (test_blocking_receive_observes_progress_after_claim);
    if (should_run_phase3_request_test ("test_blocking_receive_observes_progress_after_drain"))
        RUN_TEST (test_blocking_receive_observes_progress_after_drain);
    if (should_run_phase3_request_test ("test_blocking_receive_wakes_registered_waiter"))
        RUN_TEST (test_blocking_receive_wakes_registered_waiter);
    if (should_run_phase3_request_test ("test_blocking_receive_wakes_after_reply_slot_redrive"))
        RUN_TEST (test_blocking_receive_wakes_after_reply_slot_redrive);
    if (should_run_phase3_request_test ("test_blocked_reply_sees_close_before_its_sleep"))
        RUN_TEST (test_blocked_reply_sees_close_before_its_sleep);
    if (should_run_phase3_request_test (
          "test_blocked_reply_sees_context_shutdown_before_its_sleep"))
        RUN_TEST (test_blocked_reply_sees_context_shutdown_before_its_sleep);
    if (should_run_phase3_request_test ("test_blocked_reply_sees_room_before_its_sleep"))
        RUN_TEST (test_blocked_reply_sees_room_before_its_sleep);
    if (should_run_phase3_request_test ("test_blocked_reply_sees_room_that_is_being_drained"))
        RUN_TEST (test_blocked_reply_sees_room_that_is_being_drained);
    if (should_run_phase3_request_test ("test_blocked_send_sees_close_before_its_sleep"))
        RUN_TEST (test_blocked_send_sees_close_before_its_sleep);
    if (should_run_phase3_request_test (
          "test_request_without_peer_sees_context_shutdown_before_its_sleep"))
        RUN_TEST (test_request_without_peer_sees_context_shutdown_before_its_sleep);
    if (should_run_phase3_request_test ("test_blocked_request_sees_close_before_its_sleep"))
        RUN_TEST (test_blocked_request_sees_close_before_its_sleep);
    if (should_run_phase3_request_test ("test_blocked_request_sees_room_before_its_sleep"))
        RUN_TEST (test_blocked_request_sees_room_before_its_sleep);
    if (should_run_phase3_request_test ("test_blocked_request_waits_with_async_command_owner"))
        RUN_TEST (test_blocked_request_waits_with_async_command_owner);
    if (should_run_phase3_request_test ("test_expired_request_finds_room_on_its_final_attempt"))
        RUN_TEST (test_expired_request_finds_room_on_its_final_attempt);
    if (should_run_phase3_request_test ("test_disconnect_rid_wakes_blocked_send_without_io_threads"))
        RUN_TEST (test_disconnect_rid_wakes_blocked_send_without_io_threads);
    if (should_run_phase3_request_test ("test_disconnect_rid_ends_blocked_request"))
        RUN_TEST (test_disconnect_rid_ends_blocked_request);
    if (should_run_phase3_request_test (
          "test_disconnect_rid_ends_blocked_request_without_io_threads"))
        RUN_TEST (test_disconnect_rid_ends_blocked_request_without_io_threads);
    if (should_run_phase3_request_test ("test_context_shutdown_ends_blocked_request"))
        RUN_TEST (test_context_shutdown_ends_blocked_request);
    if (should_run_phase3_request_test ("test_disconnect_ends_blocked_request"))
        RUN_TEST (test_disconnect_ends_blocked_request);
    if (should_run_phase3_request_test ("test_disconnect_ends_blocked_request_without_io_threads"))
        RUN_TEST (test_disconnect_ends_blocked_request_without_io_threads);
    if (should_run_phase3_request_test ("test_disconnect_before_sleep_ends_send"))
        RUN_TEST (test_disconnect_before_sleep_ends_send);
    if (should_run_phase3_request_test (
          "test_disconnect_before_sleep_ends_send_without_io_threads"))
        RUN_TEST (test_disconnect_before_sleep_ends_send_without_io_threads);
    if (should_run_phase3_request_test ("test_disconnect_before_sleep_ends_pair_send"))
        RUN_TEST (test_disconnect_before_sleep_ends_pair_send);
    if (should_run_phase3_request_test ("test_disconnect_before_sleep_ends_request"))
        RUN_TEST (test_disconnect_before_sleep_ends_request);
    if (should_run_phase3_request_test ("test_disconnect_after_late_target_choice_ends_send"))
        RUN_TEST (test_disconnect_after_late_target_choice_ends_send);
    if (should_run_phase3_request_test ("test_send_does_not_reach_a_later_connection"))
        RUN_TEST (test_send_does_not_reach_a_later_connection);
    if (should_run_phase3_request_test ("test_pair_send_does_not_reach_a_later_connection"))
        RUN_TEST (test_pair_send_does_not_reach_a_later_connection);
    if (should_run_phase3_request_test ("test_request_does_not_reach_a_later_connection"))
        RUN_TEST (test_request_does_not_reach_a_later_connection);
    if (should_run_phase3_request_test ("test_close_before_turn_ends_send"))
        RUN_TEST (test_close_before_turn_ends_send);
    if (should_run_phase3_request_test ("test_close_before_turn_ends_pair_send"))
        RUN_TEST (test_close_before_turn_ends_pair_send);
    if (should_run_phase3_request_test ("test_context_shutdown_before_turn_ends_send"))
        RUN_TEST (test_context_shutdown_before_turn_ends_send);
    if (should_run_phase3_request_test ("test_context_shutdown_before_turn_ends_pair_send"))
        RUN_TEST (test_context_shutdown_before_turn_ends_pair_send);
    if (should_run_phase3_request_test ("test_blocking_pair_recv_observes_progress_after_drain"))
        RUN_TEST (test_blocking_pair_recv_observes_progress_after_drain);
    if (should_run_phase3_request_test ("test_blocking_dealer_recv_common_observes_progress_after_drain"))
        RUN_TEST (test_blocking_dealer_recv_common_observes_progress_after_drain);
    if (should_run_phase3_request_test ("test_blocking_receive_progress_without_command_wakes_mailbox_waiter"))
        RUN_TEST (test_blocking_receive_progress_without_command_wakes_mailbox_waiter);
    if (should_run_phase3_request_test ("test_blocking_completion_pull_overlaps_poller_and_keeps_entry_deadline"))
        RUN_TEST (test_blocking_completion_pull_overlaps_poller_and_keeps_entry_deadline);
    if (should_run_phase3_request_test ("test_blocking_request_send_drains_owned_completions_to_break_hwm_cycle"))
        RUN_TEST (test_blocking_request_send_drains_owned_completions_to_break_hwm_cycle);
    if (should_run_phase3_request_test ("test_completion_pipe_budget_is_fair_and_stale_requeue_is_fenced"))
        RUN_TEST (test_completion_pipe_budget_is_fair_and_stale_requeue_is_fenced);
    if (should_run_phase3_request_test ("test_count1_completion_ready_queue_preserves_fifo_and_reuses_pipe_node"))
        RUN_TEST (test_count1_completion_ready_queue_preserves_fifo_and_reuses_pipe_node);
    return UNITY_END ();
}
