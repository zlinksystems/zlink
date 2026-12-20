#ifndef PERF_MULTI_SOCKET_REQREP_HPP
#define PERF_MULTI_SOCKET_REQREP_HPP

#include "perf_common.hpp"
#include "perf_common_multi.hpp"
#include "perf_multi_client_helpers.hpp"
#include "perf_multi_metric_header.hpp"

#include "../../common/perf_tls_setup.hpp"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <iostream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace perf_multi_socket_reqrep
{

using ::setup_tls_server;

struct endpoint_config_t
{
    endpoint_config_t () :
        pattern_name (NULL),
        token (NULL),
        client_socket_type (ZLINK_SOCKET_DEALER),
        server_socket_type (ZLINK_SOCKET_ROUTER),
        client_router_request (false),
        server_has_routing_id (false),
        server_routing_id ("SERVER")
    {
    }

    const char *pattern_name;
    const char *token;
    zlink_socket_type_t client_socket_type;
    zlink_socket_type_t server_socket_type;
    bool client_router_request;
    bool server_has_routing_id;
    const char *server_routing_id;
};

struct client_state_t;

struct client_slot_t
{
    client_slot_t () :
        owner (NULL),
        socket (NULL),
        index (0),
        next_seq (1),
        outstanding (0),
        wait_token (0),
        retained_request (false),
        retry_ready (false),
        routed_request (false),
        target_rid (),
        payload ()
    {
    }

    client_state_t *owner;
    void *socket;
    size_t index;
    uint64_t next_seq;
    size_t outstanding;
    zlink_completion_id_t wait_token;
    bool retained_request;
    bool retry_ready;
    bool routed_request;
    zlink_routing_id_t target_rid;
    std::vector<char> payload;
};

struct client_state_t
{
    client_state_t () :
        poller (NULL),
        active_run_id (0),
        draining_fence (false),
        accepted_count (0),
        schedule (NULL),
        latency_duration_seconds (0),
        active_msg_size (0),
        active_deadline_ns (0),
        active_reply_count (0),
        paced_received_count (0),
        successful_completion_count (0),
        failed_completion_count (0),
        first_failed_result (0),
        fatal (false),
        slots (),
        events (),
        latency ()
    {
    }

    perf_multi_metric::phase_t metric_phase () const
    {
        if (draining_fence)
            return perf_multi_metric::phase_drain_fence;
        return schedule ? perf_multi_metric::phase_latency : perf_multi_metric::phase_active;
    }

    void *poller;
    uint32_t active_run_id;
    bool draining_fence;
    uint64_t accepted_count;
    perf_multi_measurement::schedule_t *schedule;
    double latency_duration_seconds;
    size_t active_msg_size;
    uint64_t active_deadline_ns;
    unsigned long long active_reply_count;
    uint64_t paced_received_count;
    unsigned long long successful_completion_count;
    unsigned long long failed_completion_count;
    int first_failed_result;
    bool fatal;
    // Every socket is registered on one POLLCOMPLETION poller. The benchmark
    // thread therefore owns submission, reply callbacks, and metrics.
    std::vector<client_slot_t> slots;
    std::vector<zlink_poller_event_t> events;
    bench_latency_sampler_t latency;
};

inline bool init_routing_id_text (const char *text, zlink_routing_id_t *rid_out)
{
    if (!text || !*text || !rid_out)
        return false;
    const size_t len = std::strlen (text);
    if (len == 0 || len > sizeof (rid_out->data))
        return false;
    std::memset (rid_out, 0, sizeof (*rid_out));
    std::memcpy (rid_out->data, text, len);
    rid_out->size = static_cast<uint8_t> (len);
    return true;
}

inline int poll_timeout_until (const std::chrono::steady_clock::time_point &deadline,
                               int max_wait_ms)
{
    const std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now ();
    if (now >= deadline)
        return 0;
    const long remaining_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (deadline - now).count ();
    if (remaining_ms <= 0)
        return 1;
    return static_cast<int> (std::min<long> (remaining_ms, std::max (1, max_wait_ms)));
}

#if defined(PERF_ZLINK_LEGACY_REQUEST_CALLBACK_API)
inline bool is_transient_submit (zlink_submit_result_t rc, int err)
{
    return rc == ZLINK_SUBMIT_BACKPRESSURED || err == EAGAIN || err == EWOULDBLOCK
           || err == EINTR || err == ETIMEDOUT;
}
#endif

inline bool request_rid_matches (const client_slot_t &slot,
                                 const zlink_routing_id_t &peer_rid)
{
    return slot.routed_request
             ? perf_multi_client::routing_ids_equal (slot.target_rid, peer_rid)
             : peer_rid.size == 0;
}

inline void clear_retained_request (client_slot_t *slot)
{
    if (!slot)
        return;
    slot->wait_token = 0;
    slot->retained_request = false;
    slot->retry_ready = false;
    slot->routed_request = false;
    std::memset (&slot->target_rid, 0, sizeof (slot->target_rid));
}

inline void record_request_completion (client_slot_t *slot,
                                       zlink_request_result_t result,
                                       zlink_msg_t *parts,
                                       size_t part_count)
{
    if (!slot || !slot->owner)
        return;

    client_state_t *state = slot->owner;
    if (slot->outstanding > 0)
        --slot->outstanding;

    perf_multi_metric::header_t header;
    const bool matched =
      result == ZLINK_REQUEST_OK && parts && perf_zlink_measurement_parts_valid (parts, part_count)
      && perf_multi_metric::decode_payload_header (zlink_msg_data (&parts[0]),
                                                   zlink_msg_size (&parts[0]), &header)
      && perf_multi_metric::is_expected (header, state->active_run_id, state->metric_phase (),
                                         state->active_msg_size);
    if (state->draining_fence) {
        if (!matched)
            state->fatal = true;
        return;
    }

    if (result != ZLINK_REQUEST_OK) {
        if (state->failed_completion_count == 0)
            state->first_failed_result = static_cast<int> (result);
        ++state->failed_completion_count;
        return;
    }
    ++state->successful_completion_count;
    if (!matched)
        return;

    const uint64_t now_ns = perf_multi_metric::now_ns ();
    if (state->schedule
        && perf_multi_measurement::latency_sample (now_ns, state->schedule->epoch_ns,
                                                   state->latency_duration_seconds))
        ++state->paced_received_count;
    if ((!state->schedule && now_ns >= state->active_deadline_ns)
        || (state->schedule
            && !perf_multi_measurement::latency_sample (
              header.sent_ts_ns, state->schedule->epoch_ns, state->latency_duration_seconds))
        || header.sent_ts_ns <= 0 || now_ns < static_cast<uint64_t> (header.sent_ts_ns)) {
        return;
    }

    const double sample_ns =
      static_cast<double> (now_ns - static_cast<uint64_t> (header.sent_ts_ns)) * 0.5;
    ++state->active_reply_count;
    if (state->schedule)
        state->latency.add (sample_ns);
}

#if defined(PERF_ZLINK_LEGACY_REQUEST_CALLBACK_API)
inline void on_request_reply (zlink_request_result_t result,
                              zlink_msg_t *parts,
                              size_t part_count,
                              void *userdata)
{
    record_request_completion (static_cast<client_slot_t *> (userdata), result, parts,
                               part_count);
}
#endif

inline bool submit_request (const endpoint_config_t &config,
                            client_slot_t *slot,
                            const zlink_routing_id_t *target_rid,
                            uint32_t run_id,
                            size_t msg_size,
                            uint32_t timeout_ms,
                            bool *blocked_out)
{
    if (blocked_out)
        *blocked_out = false;
    if (!slot || !slot->socket) {
        errno = EINVAL;
        return false;
    }

    const bool retrying = slot->retained_request;
    if (retrying && (!slot->retry_ready || slot->wait_token != 0)) {
        if (blocked_out)
            *blocked_out = true;
        return true;
    }

    const size_t payload_size = std::max<size_t> (msg_size, perf_multi_metric::header_size ());
    if (!retrying) {
        if (slot->payload.size () != payload_size)
            slot->payload.assign (payload_size, 'c');

        if (!perf_multi_metric::stamp_payload (slot->payload.data (), payload_size, run_id,
                                               slot->owner->metric_phase (), msg_size,
                                               slot->next_seq, perf_multi_metric::now_ns ())) {
            return false;
        }
    } else if (slot->payload.size () != payload_size) {
        errno = EPROTO;
        return false;
    }

    zlink_msg_t part;
    if (zlink_msg_init_size (&part, payload_size) != 0)
        return false;
    if (payload_size > 0)
        std::memcpy (zlink_msg_data (&part), slot->payload.data (), payload_size);

    zlink_submit_result_t rc = ZLINK_SUBMIT_INVALID_ARGUMENT;
#if defined(PERF_ZLINK_LEGACY_REQUEST_CALLBACK_API)
    ++slot->outstanding;
    if (config.client_router_request) {
        if (!target_rid || target_rid->size == 0) {
            zlink_msg_close (&part);
            --slot->outstanding;
            errno = EINVAL;
            return false;
        }
        rc = perf_zlink_router_request_measurement_part (
          slot->socket, target_rid, &part, ZLINK_SEND_FLAGS_DONTWAIT, timeout_ms,
          on_request_reply, slot);
    } else {
        rc = perf_zlink_dealer_request_measurement_part (
          slot->socket, &part, ZLINK_SEND_FLAGS_DONTWAIT, timeout_ms,
          on_request_reply, slot);
    }

    if (rc == ZLINK_SUBMIT_OK) {
        ++slot->next_seq;
        const uint64_t now_ns = perf_multi_metric::now_ns ();
        if (now_ns < slot->owner->active_deadline_ns)
            ++slot->owner->accepted_count;
        if (slot->owner->schedule)
            slot->owner->schedule->accepted (now_ns);
        return true;
    }

    const int err = zlink_errno ();
    zlink_msg_close (&part);
    --slot->outstanding;
#else
    zlink_completion_id_t completion_id = 0;
    slot->retry_ready = false;
    if (config.client_router_request) {
        if (!target_rid || target_rid->size == 0) {
            zlink_msg_close (&part);
            errno = EINVAL;
            return false;
        }
        rc = perf_zlink_router_request_measurement_part (
          slot->socket, target_rid, &part, ZLINK_SEND_FLAGS_DONTWAIT, timeout_ms,
          slot, &completion_id);
    } else {
        rc = perf_zlink_dealer_request_measurement_part (
          slot->socket, &part, ZLINK_SEND_FLAGS_DONTWAIT, timeout_ms,
          slot, &completion_id);
    }

    const int err = rc == ZLINK_SUBMIT_OK ? 0 : zlink_errno ();
    zlink_msg_close (&part);
    if (rc == ZLINK_SUBMIT_OK && completion_id != 0) {
        ++slot->outstanding;
        ++slot->next_seq;
        clear_retained_request (slot);
        const uint64_t now_ns = perf_multi_metric::now_ns ();
        if (now_ns < slot->owner->active_deadline_ns)
            ++slot->owner->accepted_count;
        if (slot->owner->schedule)
            slot->owner->schedule->accepted (now_ns);
        return true;
    }

    if (rc == ZLINK_SUBMIT_OK) {
        errno = EPROTO;
        return false;
    }
    if (rc == ZLINK_SUBMIT_BACKPRESSURED
        && (err == EAGAIN || err == EWOULDBLOCK) && completion_id != 0) {
        slot->retained_request = true;
        slot->retry_ready = false;
        slot->wait_token = completion_id;
        slot->routed_request = config.client_router_request;
        if (config.client_router_request)
            slot->target_rid = *target_rid;
        else
            std::memset (&slot->target_rid, 0, sizeof (slot->target_rid));
        if (blocked_out)
            *blocked_out = true;
        errno = err;
        return true;
    }
    if (rc == ZLINK_SUBMIT_BACKPRESSURED)
        errno = EPROTO;
    else
        errno = err != 0 ? err : EIO;
    return false;
#endif
#if defined(PERF_ZLINK_LEGACY_REQUEST_CALLBACK_API)
    if (is_transient_submit (rc, err)) {
        if (blocked_out)
            *blocked_out = true;
        return true;
    }
    return false;
#endif
}

#if !defined(PERF_ZLINK_LEGACY_REQUEST_CALLBACK_API)
inline bool drain_socket_completions (client_state_t *state,
                                      void *socket,
                                      client_slot_t *socket_slot)
{
    if (!state || !socket || !socket_slot || socket_slot->owner != state
        || socket_slot->socket != socket) {
        errno = EPROTO;
        return false;
    }
    for (;;) {
        zlink_completion_t completion;
        std::memset (&completion, 0, sizeof (completion));
        completion.struct_size = sizeof (completion);
        const zlink_recv_result_t rc = zlink_completion_recv (
          socket, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
        if (rc == ZLINK_RECV_NO_DATA)
            return true;
        if (rc != ZLINK_RECV_OK)
            return false;
        if (completion.kind == ZLINK_COMPLETION_WRITABLE) {
            const bool owned = socket_slot->retained_request
                               && socket_slot->wait_token != 0
                               && completion.completion_id
                                    == socket_slot->wait_token;
            if (!owned) {
                // Setup SENDs can leave an anonymous WRITABLE on this shared
                // queue. REQUEST owns and dispatches only its matching token.
                zlink_completion_close (&completion);
                continue;
            }
            const bool valid = completion.user_context == socket_slot
                               && request_rid_matches (*socket_slot, completion.peer_rid);
            const perf_multi_client::writable_outcome_t outcome =
              valid ? perf_multi_client::classify_writable_outcome (completion.send_result,
                                                                    completion.send_terminal_errno)
                    : perf_multi_client::writable_failed;
            if (outcome == perf_multi_client::writable_retry) {
                socket_slot->wait_token = 0;
                socket_slot->retry_ready = true;
            } else {
                const int terminal_errno = completion.send_terminal_errno;
                clear_retained_request (socket_slot);
                errno = terminal_errno != 0 ? terminal_errno : EPROTO;
            }
            zlink_completion_close (&completion);
            if (!valid || outcome == perf_multi_client::writable_failed
                || outcome == perf_multi_client::writable_not_found)
                return false;
            continue;
        }
        const bool valid = completion.kind == ZLINK_COMPLETION_REQUEST
                           && completion.completion_id != 0
                           && completion.user_context == socket_slot
                           && socket_slot->outstanding != 0;
        if (valid) {
            record_request_completion (socket_slot, completion.request_result,
                                       completion.reply_parts,
                                       completion.reply_part_count);
        }
        zlink_completion_close (&completion);
        if (!valid)
            return false;
    }
}
#endif

inline bool drain_ready_completions (client_state_t *state, int event_count)
{
    if (!state || event_count < 0)
        return false;
#if defined(PERF_ZLINK_LEGACY_REQUEST_CALLBACK_API)
    (void) event_count;
    return true;
#else
    for (int i = 0; i < event_count; ++i) {
        const zlink_poller_event_t &event = state->events[static_cast<size_t> (i)];
        client_slot_t *const slot = static_cast<client_slot_t *> (event.user_data);
        if ((event.events & ZLINK_POLLCOMPLETION) != 0
            && !drain_socket_completions (state, event.socket, slot))
            return false;
    }
    return true;
#endif
}

inline bool any_waiting_reply (const client_state_t &state)
{
    for (size_t i = 0; i < state.slots.size (); ++i) {
        if (state.slots[i].outstanding != 0)
            return true;
    }
    return false;
}

inline bool any_retained_request (const client_state_t &state)
{
    for (size_t i = 0; i < state.slots.size (); ++i) {
        if (state.slots[i].retained_request)
            return true;
    }
    return false;
}

inline bool retry_ready_requests (const endpoint_config_t &config,
                                  client_state_t *state,
                                  const zlink_routing_id_t *target_rid,
                                  uint32_t run_id,
                                  size_t msg_size,
                                  uint32_t request_timeout_ms)
{
    for (size_t i = 0; i < state->slots.size (); ++i) {
        client_slot_t &slot = state->slots[i];
        if (!slot.retained_request || !slot.retry_ready)
            continue;
        bool blocked = false;
        if (!submit_request (config, &slot, target_rid, run_id, msg_size,
                             request_timeout_ms, &blocked))
            return false;
    }
    return true;
}

inline bool drain_pending_replies (const endpoint_config_t &config,
                                   client_state_t *state,
                                   const zlink_routing_id_t *target_rid,
                                   uint32_t run_id,
                                   size_t msg_size,
                                   uint32_t request_timeout_ms,
                                   const std::chrono::steady_clock::time_point &deadline)
{
    if (!state || !state->poller) {
        errno = EINVAL;
        return false;
    }

    while (!state->fatal && (any_waiting_reply (*state) || any_retained_request (*state))
           && std::chrono::steady_clock::now () < deadline) {
        const int wait_ms = poll_timeout_until (deadline, perf_multi_measurement::max_wait_ms);
        const int event_count =
          zlink_poller_wait (state->poller, state->events.empty () ? NULL : &state->events[0],
                             static_cast<int> (state->events.size ()), wait_ms, NULL);
        if (event_count < 0) {
            if (zlink_errno () == EINTR)
                continue;
            return false;
        }
        if (!drain_ready_completions (state, event_count) || state->fatal)
            return false;
        const uint32_t retry_timeout_ms =
          state->draining_fence
            ? poll_timeout_until (deadline, perf_multi_measurement::phase_drain_limit_ms)
            : request_timeout_ms;
        if (retry_timeout_ms == 0)
            return false;
        if (!retry_ready_requests (config, state, target_rid, run_id, msg_size,
                                   retry_timeout_ms))
            return false;
    }
    return !state->fatal && !any_waiting_reply (*state) && !any_retained_request (*state);
}

inline bool drain_active_fences (const endpoint_config_t &config,
                                client_state_t *state,
                                const zlink_routing_id_t *target_rid,
                                uint32_t run_id,
                                size_t msg_size,
                                const std::chrono::steady_clock::time_point &deadline)
{
    state->draining_fence = true;
    for (client_slot_t &slot : state->slots) {
        const uint32_t remaining_ms =
          poll_timeout_until (deadline, perf_multi_measurement::phase_drain_limit_ms);
        bool blocked = false;
        if (remaining_ms == 0
            || !submit_request (config, &slot, target_rid, run_id, msg_size, remaining_ms, &blocked)
            || (blocked && !slot.retained_request))
            return false;
    }
    return drain_pending_replies (config, state, target_rid, run_id, msg_size, 0, deadline)
           && std::chrono::steady_clock::now () < deadline;
}

inline bool run_measurement_window (const endpoint_config_t &config,
                                    client_state_t *state,
                                    const multi_bench_settings_t &settings,
                                    uint32_t run_id,
                                    size_t msg_size,
                                    double duration_seconds,
                                    unsigned long long *reply_count_out,
                                    bench_latency_stats_t *latency_out,
                                    perf_multi_measurement::schedule_t *schedule = NULL)
{
    if (!state || !state->poller || state->slots.empty () || !reply_count_out
        || !latency_out) {
        errno = EINVAL;
        return false;
    }

    zlink_routing_id_t target_rid;
    const zlink_routing_id_t *target_rid_ptr = NULL;
    if (config.client_router_request) {
        if (!init_routing_id_text (config.server_routing_id, &target_rid))
            return false;
        target_rid_ptr = &target_rid;
    }

    state->active_run_id = run_id;
    state->draining_fence = false;
    state->schedule = schedule;
    state->latency_duration_seconds = settings.latency_duration_seconds;
    state->accepted_count = 0;
    state->active_msg_size = msg_size;
    state->active_deadline_ns =
      perf_multi_metric::now_ns ()
      + static_cast<uint64_t> (std::max (1.0, duration_seconds) * 1000000000.0);
    state->active_reply_count = 0;
    state->paced_received_count = 0;
    state->successful_completion_count = 0;
    state->failed_completion_count = 0;
    state->first_failed_result = 0;
    state->latency.reset ();
    for (size_t i = 0; i < state->slots.size (); ++i)
        state->slots[i].outstanding = 0;
    state->fatal = false;
    for (size_t i = 0; i < state->slots.size (); ++i)
        state->slots[i].next_seq = 1;

    perf_multi_measurement::sender_rotation_t senders (state->slots.size ());
    const size_t submit_count = state->slots.size ();

    const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now ()
      + std::chrono::duration_cast<std::chrono::steady_clock::duration> (
        std::chrono::duration<double> (duration_seconds));
    // PERF_MULTI_REQREP_TIMEOUT_MS configures paced requests only.
    const uint32_t request_timeout_ms =
      schedule
        ? static_cast<uint32_t> (bench_timeout_ms_from_env ("PERF_MULTI_REQREP_TIMEOUT_MS", 200))
        : perf_multi_measurement::phase_drain_limit_ms;

    while (std::chrono::steady_clock::now () < deadline && !state->fatal) {
        bool submitted = false;
        for (size_t offset = 0; offset < submit_count; ++offset) {
            if (schedule && !schedule->due (perf_multi_metric::now_ns ()))
                break;
            client_slot_t &slot = state->slots[senders.index ()];
            // REQREP submits one request per visit and moves to the next slot, so its burst
            // is 1 and stays under max_burst_per_sender (PERF_MULTI_TEST_POLICY.md 5.1).
            senders.advance ();
            bool blocked = false;
            if (!submit_request (config, &slot, target_rid_ptr, run_id, msg_size,
                                 request_timeout_ms, &blocked)) {
                state->fatal = true;
                break;
            }
            if (!blocked)
                submitted = true;
        }
        if (state->fatal)
            break;
        // Keep the next send deadline absolute (epoch + k/rate) so poll
        // wakeups do not accumulate scheduling drift. Completions wake early.
        int wait_ms =
          submitted ? 0 : poll_timeout_until (deadline, perf_multi_measurement::max_wait_ms);
        if (!submitted && schedule && !schedule->due (perf_multi_metric::now_ns ()))
            wait_ms = schedule->wait_ms (
              perf_multi_metric::now_ns (),
              static_cast<uint64_t> (
                std::chrono::duration_cast<std::chrono::nanoseconds> (deadline.time_since_epoch ())
                  .count ()));
        const int event_count =
          zlink_poller_wait (state->poller, state->events.empty () ? NULL : &state->events[0],
                             static_cast<int> (state->events.size ()), wait_ms, NULL);
        if (event_count < 0) {
            if (zlink_errno () == EINTR)
                continue;
            return false;
        }
        if (!drain_ready_completions (state, event_count))
            return false;
    }

    if (state->fatal) {
        std::cerr << "[perf-multi-socket-reqrep] fatal during window size=" << msg_size
                  << " errno=" << errno << std::endl;
        return false;
    }
    const auto drain_deadline = schedule
      ? std::chrono::steady_clock::now ()
          + std::chrono::milliseconds (std::max<int> (
            perf_multi_client::send_retry_drain_timeout_ms (),
            static_cast<int> (request_timeout_ms) * 4))
      : deadline + std::chrono::milliseconds (perf_multi_measurement::phase_drain_limit_ms);
    if (!drain_pending_replies (config, state, target_rid_ptr, run_id, msg_size,
                                request_timeout_ms, drain_deadline)
        || (!schedule
            && !drain_active_fences (config, state, target_rid_ptr, run_id, msg_size,
                                     drain_deadline))) {
        size_t waiting_slots = 0;
        unsigned long long waiting_requests = 0;
        for (size_t i = 0; i < state->slots.size (); ++i) {
            if (state->slots[i].outstanding > 0) {
                ++waiting_slots;
                waiting_requests += state->slots[i].outstanding;
            }
        }
        std::cerr << "[perf-multi-socket-reqrep] drain failed phase="
                  << static_cast<unsigned int> (state->metric_phase ()) << " size=" << msg_size
                  << " waiting_slots=" << waiting_slots << "/" << state->slots.size ()
                  << " waiting_requests=" << waiting_requests
                  << " retained_requests=" << any_retained_request (*state)
                  << " request_timeout_ms=" << request_timeout_ms
                  << " replies=" << state->active_reply_count << std::endl;
        return false;
    }

    *reply_count_out = state->active_reply_count;
    *latency_out = state->latency.snapshot ();
    return true;
}

inline bool run_active_window (const endpoint_config_t &config,
                               client_state_t *state,
                               const multi_bench_settings_t &settings,
                               uint32_t run_id,
                               size_t msg_size,
                               unsigned long long *reply_count_out,
                               bench_latency_stats_t *latency_out)
{
    if (!run_measurement_window (config, state, settings, run_id, msg_size,
                                 settings.duration_seconds, reply_count_out, latency_out))
        return false;
    const unsigned long long active_replies = *reply_count_out;
    const uint64_t accepted = state->accepted_count;
    if (accepted == 0 || active_replies == 0)
        return false;
    perf_multi_measurement::schedule_t schedule (
      perf_multi_measurement::target_rate (active_replies, settings.duration_seconds),
      perf_multi_metric::now_ns ());
    unsigned long long paced_replies = 0;
    const bool ok = run_measurement_window (config, state, settings, run_id,
                                            msg_size, 0.5 + settings.latency_duration_seconds,
                                            &paced_replies, latency_out, &schedule);
    state->schedule = NULL;
    perf_multi_measurement::print_diagnostic (
      config.pattern_name, msg_size, accepted, settings.duration_seconds, schedule, active_replies,
      state->paced_received_count / static_cast<double> (settings.latency_duration_seconds));
    *reply_count_out = active_replies;
    return ok;
}

inline bool setup_client_state (const endpoint_config_t &config,
                                ctx_guard_t &ctx,
                                const std::string &transport,
                                const std::string &endpoint,
                                const multi_bench_settings_t &settings,
                                size_t max_msg_size,
                                client_state_t *state)
{
    if (!state)
        return false;

    std::vector<void *> sockets;
    std::vector<ready_monitor_t> monitors;
    if (!perf_multi_client::create_client_sockets (
          ctx, transport, endpoint, settings, config.client_socket_type, max_msg_size, &sockets,
          &monitors, false)) {
        perf_multi_client::close_client_monitors (&monitors);
        perf_multi_client::close_client_sockets (&sockets);
        return false;
    }

    if (!perf_multi_client::wait_client_connect_ready_all (
          monitors, settings.connect_ready_timeout_ms)) {
        perf_multi_client::close_client_monitors (&monitors);
        perf_multi_client::close_client_sockets (&sockets);
        return false;
    }
    perf_multi_client::close_client_monitors (&monitors);
    perf_multi_client::refresh_connected_client_auto_hwm (
      sockets, config.client_socket_type, settings.hwm, transport, max_msg_size);

    state->slots.resize (sockets.size ());
    for (size_t i = 0; i < sockets.size (); ++i) {
        state->slots[i].owner = state;
        state->slots[i].socket = sockets[i];
        state->slots[i].index = i;
    }
    sockets.clear ();

    state->poller = zlink_poller_new ();
    if (!state->poller)
        return false;
    for (size_t i = 0; i < state->slots.size (); ++i) {
        if (zlink_poller_add (state->poller, state->slots[i].socket, &state->slots[i],
                              ZLINK_POLLCOMPLETION)
            != 0) {
            return false;
        }
    }
    state->events.resize (state->slots.size ());
    return true;
}

inline void close_client_state (client_state_t *state)
{
    if (!state)
        return;
    if (state->poller)
        zlink_poller_destroy (&state->poller);
    for (size_t i = 0; i < state->slots.size (); ++i) {
        if (state->slots[i].socket) {
            zlink_close (state->slots[i].socket);
            state->slots[i].socket = NULL;
        }
    }
}

inline bool wait_for_runner_stop_after_done ()
{
    std::string line;
    while (std::getline (std::cin, line)) {
        if (!line.empty () && line[line.size () - 1] == '\r')
            line.erase (line.size () - 1);
        if (line == "STOP" || line == "QUIT")
            return true;
    }
    return false;
}

inline int run_client_benchmark (const endpoint_config_t &config,
                                 const std::string &lib_name,
                                 const std::string &transport,
                                 const std::string &endpoint,
                                 size_t fallback_size)
{
    set_perf_multi_pattern_env (config.pattern_name);

    if (!perf_multi_client::is_supported_transport (transport)) {
        std::cout << "UNSUPPORTED," << lib_name << "," << config.pattern_name << "," << transport
                  << std::endl;
        return 0;
    }
    if (!transport_available (transport)) {
        std::cerr << "transport unavailable: " << transport << std::endl;
        return 1;
    }

    const multi_bench_settings_t settings = resolve_multi_bench_settings ();
    const std::vector<size_t> msg_sizes = perf_multi_client::resolve_case_msg_sizes (fallback_size);
    const size_t max_msg_size =
      perf_multi_client::resolve_case_max_msg_size (fallback_size, msg_sizes);

    ctx_guard_t ctx;
    if (!ctx.valid ())
        return 1;

    client_state_t state;
    if (!setup_client_state (config, ctx, transport, endpoint, settings, max_msg_size, &state)) {
        close_client_state (&state);
        return 1;
    }

    for (size_t si = 0; si < msg_sizes.size (); ++si) {
        const size_t msg_size = msg_sizes[si];
        const uint32_t run_id = perf_multi_client::next_metric_run_id ();
        unsigned long long reply_count = 0;
        bench_latency_stats_t latency;
        if (!run_active_window (config, &state, settings,
                                run_id, msg_size, &reply_count, &latency)) {
            close_client_state (&state);
            return 1;
        }
        if (reply_count == 0) {
            if (bench_debug_enabled ()) {
                std::cerr << "[perf-multi-socket-reqrep] no active replies pattern="
                          << config.pattern_name << " size=" << msg_size << std::endl;
            }
            close_client_state (&state);
            return 1;
        }
        const double throughput = static_cast<double> (reply_count)
                                  / static_cast<double> (std::max (1, settings.duration_seconds));
        perf_multi_client::print_echo_client_result_lines (config.pattern_name, lib_name,
                                                           transport, msg_size, throughput,
                                                           latency);
        std::cout << "CLIENT_DONE," << msg_size << std::endl;
    }
    if (!wait_for_runner_stop_after_done ()) {
        close_client_state (&state);
        return 1;
    }

    close_client_state (&state);
    return 0;
}

struct pending_server_reply_t
{
    pending_server_reply_t () : rid (), token (0), parts () {}
    pending_server_reply_t (pending_server_reply_t &&other) noexcept :
        rid (other.rid), token (other.token), parts (std::move (other.parts))
    {
        other.token = 0;
    }
    pending_server_reply_t &operator= (pending_server_reply_t &&other) noexcept
    {
        if (this != &other) {
            release ();
            rid = other.rid;
            token = other.token;
            parts = std::move (other.parts);
            other.token = 0;
        }
        return *this;
    }
    pending_server_reply_t (const pending_server_reply_t &) = delete;
    pending_server_reply_t &operator= (const pending_server_reply_t &) = delete;
    ~pending_server_reply_t () { release (); }
    void release ()
    {
        if (!parts.empty ())
            zlink_multipart_close (parts.data (), parts.size ());
        parts.clear ();
    }
    zlink_routing_id_t rid;
    uint64_t token;
    std::vector<zlink_msg_t> parts;
};

typedef std::unordered_map<std::string, size_t> pending_reply_rid_counts_t;

enum server_reply_submit_outcome_t
{
    server_reply_submit_admitted,
    server_reply_submit_wait,
    server_reply_submit_teardown,
    server_reply_submit_error
};

inline server_reply_submit_outcome_t
classify_server_reply_submit (zlink_submit_result_t result, int submit_errno, bool stopping)
{
    if (result == ZLINK_SUBMIT_OK)
        return server_reply_submit_admitted;
    if (result == ZLINK_SUBMIT_BACKPRESSURED
        && (submit_errno == EAGAIN || submit_errno == EWOULDBLOCK))
        return server_reply_submit_wait;
    if (stopping && (submit_errno == ENOTCONN || submit_errno == 0))
        return server_reply_submit_teardown;
    return server_reply_submit_error;
}

inline std::string reply_rid_key (const zlink_routing_id_t &rid)
{
    return std::string (reinterpret_cast<const char *> (rid.data), rid.size);
}

inline zlink_submit_result_t submit_pending_server_reply (void *server,
                                                          pending_server_reply_t &reply)
{
    std::vector<zlink_msg_t> attempt (reply.parts.size ());
    size_t initialized = 0;
    for (; initialized < attempt.size (); ++initialized) {
        if (zlink_msg_init (&attempt[initialized]) != 0)
            break;
        if (zlink_msg_copy (&attempt[initialized], &reply.parts[initialized]) != ZLINK_CONFIG_OK) {
            ++initialized;
            break;
        }
    }
    if (initialized != attempt.size ()) {
        zlink_multipart_close (attempt.data (), initialized);
        return ZLINK_SUBMIT_OUT_OF_MEMORY;
    }
    const zlink_submit_result_t result =
      zlink_reply (server, &reply.rid, reply.token, attempt.data (), attempt.size ());
    const int submit_errno = zlink_errno ();
    zlink_multipart_close (attempt.data (), attempt.size ());
    errno = submit_errno;
    return result;
}

inline bool release_front_pending_server_reply (std::deque<pending_server_reply_t> *pending,
                                                pending_reply_rid_counts_t *pending_by_rid)
{
    const std::string key = reply_rid_key (pending->front ().rid);
    pending_reply_rid_counts_t::iterator count = pending_by_rid->find (key);
    if (count == pending_by_rid->end () || count->second == 0) {
        errno = EPROTO;
        return false;
    }
    if (--count->second == 0)
        pending_by_rid->erase (count);
    pending->pop_front ();
    return true;
}

inline bool flush_pending_server_replies (void *server,
                                          std::deque<pending_server_reply_t> *pending,
                                          pending_reply_rid_counts_t *pending_by_rid)
{
    if (pending->empty ())
        return true;
    const zlink_submit_result_t result = submit_pending_server_reply (server, pending->front ());
    const server_reply_submit_outcome_t outcome = classify_server_reply_submit (
      result, errno, perf_stop_requested ().load (std::memory_order_acquire));
    if (outcome == server_reply_submit_admitted || outcome == server_reply_submit_teardown)
        return release_front_pending_server_reply (pending, pending_by_rid);
    if (outcome == server_reply_submit_wait) {
        pending->push_back (std::move (pending->front ()));
        pending->pop_front ();
        return true;
    }
    return false;
}

enum server_recv_step_t
{
    server_recv_step_replied = 0,
    server_recv_step_drained = 1,
    server_recv_step_error = 2
};

inline server_recv_step_t reply_one_request (void *server,
                                             void *ctx,
                                             uint64_t hwm_value,
                                             const std::string &transport,
                                             zlink_socket_type_t socket_type,
                                             size_t *active_msg_size,
                                             std::deque<pending_server_reply_t> *pending,
                                             pending_reply_rid_counts_t *pending_by_rid)
{
    const zlink_routing_id_t *source_rid = NULL;
    uint64_t reply_token = 0;
    zlink_msg_t parts[2];
    size_t part_count = 0;

    const int rc = zlink_router_recv (
      server, &source_rid, &reply_token, parts, 2u, &part_count,
      static_cast<zlink_recv_flags_t> (ZLINK_DONTWAIT));
    if (rc != 0) {
        const int err = zlink_errno ();
        if (err == EAGAIN || err == EWOULDBLOCK || err == EINTR)
            return server_recv_step_drained;
        return server_recv_step_error;
    }

    if (!source_rid || source_rid->size == 0 || reply_token == 0
        || !perf_zlink_measurement_parts_valid (parts, part_count)) {
        zlink_multipart_close (parts, part_count);
        errno = EPROTO;
        return server_recv_step_error;
    }

    const size_t msg_size = zlink_msg_size (&parts[0]);
    if (active_msg_size && msg_size > 0 && *active_msg_size != msg_size) {
        apply_benchmark_hwm (server, hwm_value);
        *active_msg_size = msg_size;
        perf_print_auto_hwm_snapshot (server, false, "server", transport, true, msg_size,
                                      socket_type);
    }

    pending->emplace_back ();
    pending_server_reply_t &reply = pending->back ();
    reply.rid = *source_rid;
    reply.token = reply_token;
    reply.parts.resize (part_count);
    size_t moved = 0;
    for (; moved < part_count; ++moved) {
        if (zlink_msg_init (&reply.parts[moved]) != 0)
            break;
        if (zlink_msg_move (&reply.parts[moved], &parts[moved]) != ZLINK_CONFIG_OK) {
            ++moved;
            break;
        }
    }
    zlink_multipart_close (parts, part_count);
    if (moved != part_count) {
        reply.parts.resize (moved);
        return server_recv_step_error;
    }
    if (!pending_by_rid->empty ()) {
        const std::string key = reply_rid_key (reply.rid);
        pending_reply_rid_counts_t::iterator same_rid = pending_by_rid->find (key);
        if (same_rid != pending_by_rid->end ()) {
            ++same_rid->second;
            return server_recv_step_replied;
        }
    }
    const zlink_submit_result_t result = submit_pending_server_reply (server, reply);
    const server_reply_submit_outcome_t outcome = classify_server_reply_submit (
      result, errno, perf_stop_requested ().load (std::memory_order_acquire));
    if (outcome == server_reply_submit_admitted || outcome == server_reply_submit_teardown) {
        pending->pop_back ();
        return outcome == server_reply_submit_admitted ? server_recv_step_replied
                                                       : server_recv_step_drained;
    }
    if (outcome == server_reply_submit_error) {
        if (bench_debug_enabled ())
            std::cerr << "[perf-multi-socket-reqrep] reply failed err=" << errno << std::endl;
        return server_recv_step_error;
    }
    pending_by_rid->emplace (reply_rid_key (reply.rid), 1);
    return server_recv_step_replied;
}

inline bool run_server_loop (void *server,
                             void *ctx,
                             uint64_t hwm_value,
                             const std::string &transport,
                             zlink_socket_type_t socket_type)
{
    size_t active_msg_size = 0;
    std::deque<pending_server_reply_t> pending;
    pending_reply_rid_counts_t pending_by_rid;
    while (!perf_stop_requested ().load (std::memory_order_acquire)) {
        const short events =
          static_cast<short> (ZLINK_POLLIN | (!pending.empty () ? ZLINK_POLLOUT : 0));
        zlink_pollitem_t item = {server, 0, events, 0};
        // The stdin watcher sets perf_stop_requested(), but a forever poll
        // would not observe that flag after the last request is complete.
        // Use the common auxiliary wait so STOP can finish the server cleanly.
        const int poll_rc = perf_socket_poll (&item, 1, perf_aux_poll_wait_ms ());
        if (poll_rc < 0) {
            if (zlink_errno () == EINTR)
                continue;
            return false;
        }
        if (perf_stop_requested ().load (std::memory_order_acquire))
            break;
        if ((item.revents & ZLINK_POLLIN) != 0) {
            for (;;) {
                const server_recv_step_t step =
                  reply_one_request (server, ctx, hwm_value, transport, socket_type,
                                     &active_msg_size, &pending, &pending_by_rid);
                if (step == server_recv_step_error)
                    return false;
                if (step == server_recv_step_drained)
                    break;
            }
        }
        if ((item.revents & ZLINK_POLLOUT) != 0
            && !flush_pending_server_replies (server, &pending, &pending_by_rid))
            return false;
    }
    return true;
}

inline int run_server_benchmark (const endpoint_config_t &config,
                                 const std::string &lib_name,
                                 const std::string &transport,
                                 size_t initial_msg_size)
{
    set_perf_multi_pattern_env (config.pattern_name);

    if (!perf_multi_client::is_supported_transport (transport)) {
        std::cout << "UNSUPPORTED," << lib_name << "," << config.pattern_name << "," << transport
                  << std::endl;
        return 0;
    }
    if (!transport_available (transport)) {
        std::cerr << "transport unavailable: " << transport << std::endl;
        return 1;
    }

    ctx_guard_t ctx;
    if (!ctx.valid ())
        return 1;

    void *server = zlink_socket (ctx.get (), config.server_socket_type);
    if (!server)
        return 1;

    const multi_bench_settings_t settings = resolve_multi_bench_settings ();
    if (initial_msg_size == 0) {
        zlink_close (server);
        return 1;
    }
    const int linger_ms = 0;
    const int send_timeout_ms =
      bench_timeout_ms_from_env ("PERF_MULTI_SNDTIMEO_MS", bench_timeout_ms_from_env (
                                                            "PERF_SNDTIMEO_MS", 200));
    set_sockopt_int (server, ZLINK_OPT_LINGER, linger_ms, "ZLINK_OPT_LINGER");
    set_sockopt_int (server, ZLINK_OPT_SNDTIMEO, send_timeout_ms, "ZLINK_OPT_SNDTIMEO");
    apply_benchmark_hwm (server, settings.hwm);
    if (config.server_has_routing_id && config.server_routing_id) {
        zlink_set_routing_id (server, config.server_routing_id,
                              std::strlen (config.server_routing_id));
    }
    if (!setup_tls_server (server, transport)) {
        zlink_close (server);
        return 1;
    }

    const std::string endpoint = bind_server_endpoint (
      server, transport, lib_name + std::string ("_") + config.token + "_server");
    if (endpoint.empty ()) {
        zlink_close (server);
        return 1;
    }

    perf_stop_requested ().store (false, std::memory_order_release);
    install_perf_signal_handlers ();
    std::thread stdin_watcher ([] () {
        std::string line;
        while (std::getline (std::cin, line)) {
            if (line == "STOP" || line == "QUIT") {
                perf_stop_requested ().store (true, std::memory_order_release);
                return;
            }
        }
        perf_stop_requested ().store (true, std::memory_order_release);
    });
    stdin_watcher.detach ();

    std::cout << "READY," << endpoint << std::endl;
    const bool ok =
      run_server_loop (server, ctx.get (), settings.hwm, transport, config.server_socket_type);
    zlink_close (server);
    return ok ? 0 : 1;
}

} // namespace perf_multi_socket_reqrep

#endif
