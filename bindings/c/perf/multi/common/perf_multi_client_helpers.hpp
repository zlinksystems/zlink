#ifndef PERF_MULTI_CLIENT_HELPERS_HPP
#define PERF_MULTI_CLIENT_HELPERS_HPP

#include "perf_common.hpp"
#include "perf_common_multi.hpp"
#include "perf_multi_metric_header.hpp"
#include "perf_multi_measurement.hpp"
#include "../../common/perf_tls_setup.hpp"

#include <algorithm>
#include <atomic>
#include <climits>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace perf_multi_client
{

using ::setup_tls_client;

static std::atomic<int> g_debug_one_way_logs (0);
static std::atomic<int> g_debug_header_logs (0);

enum send_status_t
{
    send_ok = 0,
    send_blocked = 1,
    send_error = 2
};

enum writable_outcome_t
{
    writable_retry,
    writable_not_found,
    writable_failed
};

inline writable_outcome_t classify_writable_outcome (zlink_send_complete_result_t result,
                                                     int terminal_errno)
{
    if ((result == ZLINK_SEND_ADMITTED && terminal_errno == 0)
        || (result == ZLINK_SEND_TIMED_OUT && terminal_errno == EAGAIN))
        return writable_retry;
    if (result == ZLINK_SEND_NOT_FOUND && terminal_errno == ENOENT)
        return writable_not_found;
    return writable_failed;
}

inline int send_retry_drain_timeout_ms ()
{
    return resolve_multi_int_env ("PERF_MULTI_SEND_DRAIN_TIMEOUT_MS", 5000, 1);
}

struct send_wait_slot_t
{
    send_wait_slot_t () :
        socket (NULL), wait_token (0), replies (0), retained (false),
        retry_ready (false), pollout_suppressed (false), retained_payload (),
        retained_payload_size (0), router_send (false), target_rid ()
    {
    }

    void *socket;
    zlink_completion_id_t wait_token;
    size_t replies;
    bool retained;
    bool retry_ready;
    bool pollout_suppressed;
    std::vector<char> retained_payload;
    size_t retained_payload_size;
    bool router_send;
    zlink_routing_id_t target_rid;
};

struct send_wait_tracker_t
{
    send_wait_tracker_t () : poller (NULL), base_events (0), slots (), events () {}
    ~send_wait_tracker_t ()
    {
        if (poller)
            zlink_poller_destroy (&poller);
    }

  private:
    send_wait_tracker_t (const send_wait_tracker_t &);
    send_wait_tracker_t &operator= (const send_wait_tracker_t &);

  public:

    void *poller;
    short base_events;
    std::vector<send_wait_slot_t> slots;
    std::vector<zlink_poller_event_t> events;
};

inline bool retry_retained_send (send_wait_tracker_t *tracker,
                                 send_wait_slot_t *slot,
                                 uint64_t *accepted_out = NULL,
                                 uint64_t deadline_ns = 0,
                                 perf_multi_measurement::schedule_t *schedule = NULL,
                                 bool enforce_schedule = true);

inline short tracker_slot_events (const send_wait_tracker_t &tracker,
                                  const send_wait_slot_t &slot)
{
    short events = static_cast<short> (tracker.base_events | ZLINK_POLLCOMPLETION);
    if (slot.wait_token != 0 && !slot.pollout_suppressed)
        events = static_cast<short> (events | ZLINK_POLLOUT);
    return events;
}

inline bool update_tracker_slot_events (send_wait_tracker_t *tracker,
                                        send_wait_slot_t *slot)
{
    return tracker && tracker->poller && slot && slot->socket
           && zlink_poller_modify (tracker->poller, slot->socket,
                                   tracker_slot_events (*tracker, *slot))
                == ZLINK_CONFIG_OK;
}

inline void close_send_wait_tracker (send_wait_tracker_t *tracker)
{
    if (!tracker)
        return;
    if (tracker->poller)
        zlink_poller_destroy (&tracker->poller);
    tracker->slots.clear ();
    tracker->events.clear ();
}

inline bool create_send_wait_tracker (const std::vector<void *> &sockets,
                                      short base_events,
                                      send_wait_tracker_t *tracker)
{
    if (!tracker || sockets.empty ())
        return false;

    close_send_wait_tracker (tracker);
    tracker->poller = zlink_poller_new ();
    if (!tracker->poller)
        return false;
    tracker->base_events = base_events;
    tracker->slots.resize (sockets.size ());
    tracker->events.resize (sockets.size ());

    for (size_t i = 0; i < sockets.size (); ++i) {
        send_wait_slot_t &slot = tracker->slots[i];
        slot.socket = sockets[i];
        if (!slot.socket
            || zlink_poller_add (tracker->poller, slot.socket, &slot,
                                 tracker_slot_events (*tracker, slot))
                 != ZLINK_CONFIG_OK) {
            close_send_wait_tracker (tracker);
            return false;
        }
    }
    return true;
}

inline bool routing_ids_equal (const zlink_routing_id_t &left,
                               const zlink_routing_id_t &right)
{
    return left.size == right.size
           && (left.size == 0
               || std::memcmp (left.data, right.data, left.size) == 0);
}

inline void clear_retained_send (send_wait_slot_t *slot)
{
    if (!slot)
        return;
    slot->wait_token = 0;
    slot->retained = false;
    slot->retry_ready = false;
    slot->pollout_suppressed = false;
    slot->retained_payload.clear ();
    slot->retained_payload_size = 0;
    slot->router_send = false;
    std::memset (&slot->target_rid, 0, sizeof (slot->target_rid));
}

inline bool record_writable_completion (send_wait_slot_t *slot,
                                        const zlink_completion_t &completion)
{
    const bool rid_matches = slot
                             && (slot->router_send
                                   ? routing_ids_equal (completion.peer_rid,
                                                        slot->target_rid)
                                   : completion.peer_rid.size == 0);
    if (!slot || completion.kind != ZLINK_COMPLETION_WRITABLE
        || completion.completion_id == 0
        || completion.user_context != slot->socket
        || !slot->retained || slot->wait_token == 0
        || completion.completion_id != slot->wait_token || !rid_matches) {
        errno = EPROTO;
        return false;
    }

    slot->wait_token = 0;
    slot->pollout_suppressed = false;
    const writable_outcome_t outcome =
      classify_writable_outcome (completion.send_result, completion.send_terminal_errno);
    if (outcome == writable_retry) {
        slot->retry_ready = true;
        return true;
    }
    const int terminal_errno = completion.send_terminal_errno;
    clear_retained_send (slot);
    errno = terminal_errno != 0 ? terminal_errno : EIO;
    return false;
}

inline bool drain_writable_completions (send_wait_slot_t *slot,
                                        bool suppress_pollout_if_empty)
{
    if (!slot || !slot->socket)
        return false;

    for (;;) {
        zlink_completion_t completion;
        std::memset (&completion, 0, sizeof (completion));
        completion.struct_size = sizeof (completion);
        const zlink_recv_result_t rc = zlink_completion_recv (
          slot->socket, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
        if (rc == ZLINK_RECV_NO_DATA) {
            if (suppress_pollout_if_empty && slot->wait_token != 0)
                slot->pollout_suppressed = true;
            return true;
        }
        if (rc != ZLINK_RECV_OK)
            return false;
        const bool valid = record_writable_completion (slot, completion);
        const int completion_errno = valid ? 0 : errno;
        zlink_completion_close (&completion);
        if (!valid) {
            errno = completion_errno;
            return false;
        }
    }
}

inline bool tracker_has_retained_sends (const send_wait_tracker_t &tracker)
{
    for (size_t i = 0; i < tracker.slots.size (); ++i) {
        if (tracker.slots[i].retained)
            return true;
    }
    return false;
}

inline bool tracker_has_pending_replies (const send_wait_tracker_t &tracker)
{
    for (size_t i = 0; i < tracker.slots.size (); ++i) {
        if (tracker.slots[i].replies != 0)
            return true;
    }
    return false;
}

inline send_wait_slot_t *tracker_event_slot (const zlink_poller_event_t &event)
{
    send_wait_slot_t *slot = static_cast<send_wait_slot_t *> (event.user_data);
    return slot && slot->socket == event.socket ? slot : NULL;
}

inline bool service_tracker_writable_events (send_wait_tracker_t *tracker,
                                             int event_count,
                                             uint64_t *accepted_out = NULL,
                                             uint64_t deadline_ns = 0,
                                             perf_multi_measurement::schedule_t *schedule = NULL,
                                             bool enforce_schedule = true)
{
    if (!tracker || event_count < 0)
        return false;
    for (int i = 0; i < event_count; ++i) {
        zlink_poller_event_t &event = tracker->events[static_cast<size_t> (i)];
        send_wait_slot_t *slot = tracker_event_slot (event);
        if (!slot) {
            errno = EPROTO;
            return false;
        }
        if ((event.events & (ZLINK_POLLOUT | ZLINK_POLLCOMPLETION)) != 0) {
            const bool was_pollout_suppressed = slot->pollout_suppressed;
            if (!drain_writable_completions (slot, true))
                return false;
            // Drain to NO_DATA before retrying the exact retained record.
            if (slot->retry_ready
                && !retry_retained_send (tracker, slot, accepted_out, deadline_ns, schedule,
                                         enforce_schedule))
                return false;
            if ((slot->retry_ready || slot->pollout_suppressed != was_pollout_suppressed)
                && !update_tracker_slot_events (tracker, slot))
                return false;
        }
    }
    return true;
}

inline bool is_supported_transport (const std::string &transport)
{
    if (transport == "tcp" || transport == "tls" || transport == "ws" || transport == "wss")
        return true;
#if !defined(_WIN32)
    if (transport == "ipc")
        return true;
#endif
    if (transport == "inproc")
        return true;
    return false;
}

inline bool parse_endpoint_arg (int argc, char **argv, std::string *endpoint_out)
{
    if (!endpoint_out)
        return false;

    endpoint_out->clear ();
    for (int i = 4; i + 1 < argc; ++i) {
        if (std::strcmp (argv[i], "--endpoint") == 0) {
            *endpoint_out = argv[i + 1];
            return !endpoint_out->empty ();
        }
    }

    return false;
}

inline send_status_t classify_send_result (zlink_submit_result_t rc,
                                           int submit_errno,
                                           zlink_completion_id_t wait_token)
{
    if (rc == ZLINK_SUBMIT_OK) {
        if (wait_token == 0)
            return send_ok;
        errno = EPROTO;
        return send_error;
    }
    if (rc == ZLINK_SUBMIT_BACKPRESSURED
        && (submit_errno == EAGAIN || submit_errno == EWOULDBLOCK)
        && wait_token != 0) {
        return send_blocked;
    }
    if (rc == ZLINK_SUBMIT_BACKPRESSURED)
        errno = EPROTO;
    else
        errno = submit_errno != 0 ? submit_errno : EIO;
    return send_error;
}

inline send_status_t send_echo_message_flags (void *socket,
                                              const zlink_routing_id_t *target_rid,
                                              std::vector<char> &payload,
                                              size_t payload_size,
                                              bool router_send,
                                              zlink_send_flags_t base_flags,
                                              bool per_socket_payload,
                                              void *completion_context = NULL,
                                              zlink_completion_id_t *completion_id_out = NULL)
{
    if (completion_id_out)
        *completion_id_out = 0;
    if (payload_size > payload.size ())
        return send_error;

    zlink_msg_t parts[2];
    zlink_msg_t &part = parts[0];
    (void) per_socket_payload;
    if (zlink_msg_init_size (&part, payload_size) != 0)
        return send_error;
    if (payload_size > 0) {
        std::memcpy (zlink_msg_data (&part), payload.data (), payload_size);
    }

    const bool multipart = perf_measurement_part_count () != 1u;
    zlink_msg_t &empty_part = parts[1];
    if (multipart) {
        if (zlink_msg_init (&empty_part) != 0) {
            zlink_msg_close (&part);
            return send_error;
        }
    }

    zlink_submit_result_t rc = ZLINK_SUBMIT_INVALID_ARGUMENT;
    if (router_send && (!target_rid || target_rid->size == 0)) {
        errno = EINVAL;
    } else if (router_send) {
        rc = zlink_send_rid (socket, target_rid, parts, multipart ? 2u : 1u,
                             base_flags, completion_context, completion_id_out);
    } else {
        rc = zlink_send (socket, parts, multipart ? 2u : 1u, base_flags,
                         completion_context, completion_id_out);
    }

    // Whole-record submission consumes every input on success and failure.
    const int send_errno = rc == ZLINK_SUBMIT_OK ? 0 : zlink_errno ();
    const zlink_completion_id_t wait_token = completion_id_out ? *completion_id_out : 0;
    const send_status_t status = classify_send_result (rc, send_errno, wait_token);
    const int result_errno = status == send_ok
                               ? 0
                               : (status == send_blocked ? send_errno : errno);
    zlink_multipart_close (parts, multipart ? 2u : 1u);
    if (result_errno != 0)
        errno = result_errno;
    return status;
}

inline send_status_t send_echo_message (void *socket,
                                        const zlink_routing_id_t *target_rid,
                                        std::vector<char> &payload,
                                        size_t payload_size,
                                        bool router_send,
                                        bool per_socket_payload,
                                        void *completion_context = NULL,
                                        zlink_completion_id_t *completion_id_out = NULL)
{
    return send_echo_message_flags (socket, target_rid, payload, payload_size, router_send,
                                    ZLINK_DONTWAIT, per_socket_payload, completion_context,
                                    completion_id_out);
}

// One DONTWAIT attempt straight from the caller's stamped buffer. Core keeps
// only the wait token under backpressure, so the refused bytes are snapshotted
// at rejection time; the admitted hot path copies nothing beyond the part.
inline send_status_t submit_echo_send (send_wait_slot_t *slot,
                                       const zlink_routing_id_t *target_rid,
                                       std::vector<char> &payload,
                                       size_t payload_size,
                                       bool router_send)
{
    if (!slot || !slot->socket || slot->retained || payload_size > payload.size ()
        || (router_send && (!target_rid || target_rid->size == 0))) {
        errno = EINVAL;
        return send_error;
    }

    zlink_completion_id_t wait_token = 0;
    const send_status_t status = send_echo_message (
      slot->socket, target_rid, payload, payload_size, router_send, true, slot->socket,
      &wait_token);
    if (status == send_ok) {
        ++slot->replies;
        return send_ok;
    }
    if (status == send_blocked) {
        const int blocked_errno = errno;
        slot->retained_payload.assign (payload.begin (), payload.begin () + payload_size);
        slot->retained_payload_size = payload_size;
        slot->router_send = router_send;
        if (router_send)
            slot->target_rid = *target_rid;
        else
            std::memset (&slot->target_rid, 0, sizeof (slot->target_rid));
        slot->retained = true;
        slot->retry_ready = false;
        slot->pollout_suppressed = false;
        slot->wait_token = wait_token;
        errno = blocked_errno;
        return send_blocked;
    }
    return send_error;
}

inline send_status_t submit_retained_send (send_wait_slot_t *slot)
{
    if (!slot || !slot->socket || !slot->retained || slot->wait_token != 0) {
        errno = EBUSY;
        return send_error;
    }

    zlink_completion_id_t wait_token = 0;
    const zlink_routing_id_t *target_rid = slot->router_send ? &slot->target_rid : NULL;
    const send_status_t status = send_echo_message (
      slot->socket, target_rid, slot->retained_payload,
      slot->retained_payload_size, slot->router_send, true, slot->socket,
      &wait_token);
    if (status == send_ok) {
        ++slot->replies;
        clear_retained_send (slot);
        return send_ok;
    }
    if (status == send_blocked) {
        slot->wait_token = wait_token;
        slot->retry_ready = false;
        slot->pollout_suppressed = false;
        return send_blocked;
    }
    return send_error;
}

inline bool retry_retained_send (send_wait_tracker_t *tracker,
                                 send_wait_slot_t *slot,
                                 uint64_t *accepted_out,
                                 uint64_t deadline_ns,
                                 perf_multi_measurement::schedule_t *schedule,
                                 bool enforce_schedule)
{
    if (!tracker || !slot || !slot->retry_ready || slot->wait_token != 0) {
        errno = EINVAL;
        return false;
    }
    if (schedule && enforce_schedule && !schedule->due (perf_multi_metric::now_ns ()))
        return true;
    const send_status_t status = submit_retained_send (slot);
    if (status == send_error)
        return false;
    if (status == send_ok) {
        const uint64_t now_ns = perf_multi_metric::now_ns ();
        if (accepted_out && (deadline_ns == 0 || now_ns < deadline_ns))
            ++*accepted_out;
        if (schedule)
            schedule->accepted (now_ns);
    }
    if (!update_tracker_slot_events (tracker, slot))
        return false;
    if (status == send_blocked)
        errno = EAGAIN;
    return true;
}

inline int recv_one_message (
  void *socket, bool router_surface, std::vector<char> &scratch, int flags, size_t capture_bytes)
{
    if (!socket)
        return -1;

    const zlink_routing_id_t *source_rid = NULL;
    zlink_msg_t parts[2];
    size_t part_count = 0;

    int rc = -1;
    zlink_reply_token_t reply_token = 0;
    if (router_surface) {
        rc = ::zlink_router_recv (socket, &source_rid, &reply_token, parts, 2u,
                                  &part_count, static_cast<zlink_recv_flags_t> (flags));
    } else {
        rc = ::zlink_recv (socket, &source_rid, parts, 2u, &part_count,
                           static_cast<zlink_recv_flags_t> (flags));
    }
    if (rc != 0) {
        const int err = zlink_errno ();
        if (err == EAGAIN || err == EINTR)
            return 0;
        return -1;
    }
    zlink_msg_t &part = parts[0];

    if (router_surface
        && ((source_rid && source_rid->size == 0) || reply_token != 0
            || !::perf_zlink_measurement_parts_valid (parts, part_count))) {
        zlink_multipart_close (parts, part_count);
        errno = EPROTO;
        return -1;
    }

    if (!router_surface
        && (source_rid || !::perf_zlink_measurement_parts_valid (parts, part_count))) {
        zlink_multipart_close (parts, part_count);
        errno = EPROTO;
        return -1;
    }

    if (capture_bytes > 0 && !scratch.empty ()) {
        const size_t copy_size =
          std::min (std::min (capture_bytes, scratch.size ()), zlink_msg_size (&part));
        if (copy_size > 0) {
            std::memcpy (scratch.data (), zlink_msg_data (&part), copy_size);
        }
    }

    zlink_multipart_close (parts, part_count);
    return 1;
}

inline int
recv_one_message (void *socket, bool router_surface, std::vector<char> &scratch, int flags)
{
    return recv_one_message (socket, router_surface, scratch, flags, scratch.size ());
}

inline bool wait_client_connect_ready_all (std::vector<ready_monitor_t> &monitors, int timeout_ms)
{
    if (monitors.empty ())
        return true;

    const int bounded_timeout = timeout_ms > 0 ? timeout_ms : 0;
    const auto deadline =
      std::chrono::steady_clock::now () + std::chrono::milliseconds (bounded_timeout);

    for (size_t i = 0; i < monitors.size (); ++i) {
        const auto now = std::chrono::steady_clock::now ();
        if (now >= deadline)
            return false;

        const int remaining_ms = static_cast<int> (
          std::chrono::duration_cast<std::chrono::milliseconds> (deadline - now).count ());
        if (!wait_for_socket_monitor_event (monitors[i], ZLINK_EVENT_CONNECTION_READY,
                                            remaining_ms))
            return false;
    }

    return true;
}

inline void close_client_sockets (std::vector<void *> *sockets)
{
    if (!sockets)
        return;

    for (size_t i = 0; i < sockets->size (); ++i) {
        if ((*sockets)[i]) {
            zlink_close ((*sockets)[i]);
            (*sockets)[i] = NULL;
        }
    }
}

inline void close_client_monitors (std::vector<ready_monitor_t> *monitors)
{
    if (!monitors)
        return;

    for (size_t i = 0; i < monitors->size (); ++i)
        close_ready_monitor ((*monitors)[i]);
}

inline bool create_client_sockets (ctx_guard_t &ctx,
                                   const std::string &transport,
                                   const std::string &endpoint,
                                   const multi_bench_settings_t &settings,
                                   int client_socket_type,
                                   size_t msg_size,
                                   std::vector<void *> *sockets_out,
                                   std::vector<ready_monitor_t> *monitors_out,
                                   bool print_auto_hwm_snapshot = true)
{
    if (!sockets_out)
        return false;

    sockets_out->assign (settings.clients, NULL);
    if (monitors_out)
        monitors_out->assign (settings.clients, ready_monitor_t ());

    for (size_t i = 0; i < sockets_out->size (); ++i) {
        void *sock =
          zlink_socket (ctx.get (), static_cast<zlink_socket_type_t> (client_socket_type));
        if (!sock)
            return false;

        apply_benchmark_socket_options (sock, settings.hwm, transport,
                                        static_cast<zlink_socket_type_t> (client_socket_type),
                                        msg_size, print_auto_hwm_snapshot);

        if (client_socket_type == ZLINK_SOCKET_ROUTER
            || client_socket_type == ZLINK_SOCKET_DEALER) {
            char id_buf[32];
            const int id_len = std::snprintf (id_buf, sizeof (id_buf), "client_%zu", i);
            if (id_len > 0) {
                zlink_set_routing_id (sock, id_buf, static_cast<size_t> (id_len));
            }
        }

        if (client_socket_type == ZLINK_SOCKET_ROUTER) {
            static const char k_server_connect_id[] = "SERVER";
            if (zlink_set_router_option (sock, ZLINK_ROUTER_OPT_CONNECT_ROUTING_ID,
                                         k_server_connect_id, sizeof (k_server_connect_id) - 1)
                != 0) {
                if (bench_debug_enabled ()) {
                    std::cerr << "set router connect_routing_id failed: "
                              << zlink_strerror (zlink_errno ()) << std::endl;
                }
                zlink_close (sock);
                return false;
            }
        }

        if (client_socket_type == ZLINK_SOCKET_SUB) {
            static const char k_subscribe_all[] = "";
            if (zlink_set_subscription (sock, k_subscribe_all) != ZLINK_CONFIG_OK) {
                if (bench_debug_enabled ()) {
                    std::cerr << "set_subscription failed: " << zlink_strerror (zlink_errno ())
                              << std::endl;
                }
                zlink_close (sock);
                return false;
            }
        }

        if (!setup_tls_client (sock, transport)) {
            zlink_close (sock);
            return false;
        }

        if (monitors_out) {
            const bool monitor_opened = open_configured_socket_monitor (
              sock,
              ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_BIND_FAILED | ZLINK_EVENT_ACCEPT_FAILED
                | ZLINK_EVENT_CLOSE_FAILED | ZLINK_EVENT_HANDSHAKE_FAILED_NO_DETAIL
                | ZLINK_EVENT_HANDSHAKE_FAILED_PROTOCOL | ZLINK_EVENT_HANDSHAKE_FAILED_AUTH,
              &(*monitors_out)[i]);
            if (!monitor_opened) {
                zlink_close (sock);
                return false;
            }
        }

        if (zlink_connect (sock, endpoint.c_str ()) != ZLINK_CONNECT_OK) {
            std::cerr << "connect failed for " << endpoint << ": "
                      << zlink_strerror (zlink_errno ()) << std::endl;
            if (monitors_out)
                close_ready_monitor ((*monitors_out)[i]);
            zlink_close (sock);
            return false;
        }
        (*sockets_out)[i] = sock;
    }

    return true;
}

inline void refresh_connected_client_auto_hwm (const std::vector<void *> &sockets,
                                               zlink_socket_type_t client_socket_type,
                                               uint64_t hwm_value,
                                               const std::string &transport,
                                               size_t msg_size)
{
    for (size_t i = 0; i < sockets.size (); ++i) {
        if (!sockets[i])
            continue;
        apply_benchmark_hwm (sockets[i], hwm_value);
    }

    if (!sockets.empty () && sockets[0]) {
        perf_print_auto_hwm_snapshot (sockets[0], false, "endpoint", transport, false, msg_size,
                                      client_socket_type);
    }
}

inline bool make_routing_id (const char *text, zlink_routing_id_t *routing_id)
{
    if (!text || !routing_id)
        return false;

    const size_t size = std::strlen (text);
    if (size == 0 || size > sizeof (routing_id->data))
        return false;

    std::memset (routing_id, 0, sizeof (*routing_id));
    std::memcpy (routing_id->data, text, size);
    routing_id->size = static_cast<uint8_t> (size);
    return true;
}

inline int remaining_poll_timeout_ms (const std::chrono::steady_clock::time_point &deadline)
{
    const std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now ();
    if (now >= deadline)
        return 0;

    const long remaining_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (deadline - now).count ();
    if (remaining_ms <= 0)
        return 1;
    if (remaining_ms > INT_MAX)
        return INT_MAX;
    return static_cast<int> (remaining_ms);
}

inline uint32_t next_metric_run_id ()
{
    static std::atomic<uint32_t> next_id (1);
    uint32_t run_id = next_id.fetch_add (1, std::memory_order_relaxed);
    if (run_id == 0)
        run_id = next_id.fetch_add (1, std::memory_order_relaxed);
    return run_id;
}

inline void normalize_latency_stats (double lat_sum,
                                     long lat_count,
                                     bench_latency_sampler_t *samples,
                                     bench_latency_stats_t *latency_out)
{
    if (!latency_out)
        return;
    if (lat_count <= 0) {
        *latency_out = bench_latency_stats_t ();
        return;
    }

    bench_latency_stats_t stats = samples ? samples->snapshot () : bench_latency_stats_t ();
    stats.sample_count = static_cast<uint64_t> (lat_count);
    if (stats.mean_ns <= 0.0)
        stats.mean_ns = lat_sum / static_cast<double> (lat_count);
    if (!samples || samples->count () == 0) {
        stats.p95_ns = stats.mean_ns;
        stats.p99_ns = stats.mean_ns;
    }
    *latency_out = stats;
}

inline bool metric_header_matches (const perf_multi_metric::header_t &header,
                                   uint32_t expected_run_id,
                                   perf_multi_metric::phase_t expected_phase,
                                   size_t expected_msg_size)
{
    if (header.magic != perf_multi_metric::k_magic)
        return false;
    if (header.phase != static_cast<uint8_t> (expected_phase))
        return false;
    if (header.msg_size != static_cast<uint32_t> (expected_msg_size))
        return false;
    if (expected_run_id != 0 && header.run_id != expected_run_id)
        return false;
    return true;
}

inline bool stamp_metric_payload (std::vector<char> &payload,
                                  size_t payload_size,
                                  uint32_t run_id,
                                  perf_multi_metric::phase_t phase,
                                  size_t msg_size,
                                  uint64_t seq)
{
    if (payload_size < perf_multi_metric::header_size () || payload_size > payload.size ()) {
        return false;
    }

    return perf_multi_metric::stamp_payload (payload.data (), payload_size, run_id, phase, msg_size,
                                             seq, perf_multi_metric::now_ns ());
}

inline size_t metric_capture_bytes ()
{
    return perf_multi_metric::header_size () + static_cast<size_t> (64);
}

inline bool decode_metric_header_from_capture (const char *data,
                                               size_t size,
                                               perf_multi_metric::header_t *header_out)
{
    if (!header_out || !data || size < perf_multi_metric::header_size ())
        return false;

    for (size_t offset = 0; (offset + perf_multi_metric::header_size ()) <= size; ++offset) {
        perf_multi_metric::header_t candidate;
        if (!perf_multi_metric::decode_header (data + offset, size - offset, &candidate)) {
            continue;
        }
        if (candidate.magic != perf_multi_metric::k_magic)
            continue;
        *header_out = candidate;
        return true;
    }

    return false;
}

inline bool decode_metric_header_from_capture (const std::vector<char> &scratch,
                                               perf_multi_metric::header_t *header_out)
{
    return decode_metric_header_from_capture (scratch.data (), scratch.size (), header_out);
}

inline int recv_one_message_header (void *socket,
                                    bool router_surface,
                                    std::vector<char> &scratch,
                                    int flags,
                                    size_t capture_bytes,
                                    perf_multi_metric::header_t *header_out,
                                    bool *decoded_out)
{
    if (!socket)
        return -1;

    const zlink_routing_id_t *source_rid = NULL;
    zlink_reply_token_t reply_token = 0;
    zlink_msg_t parts[2];
    size_t part_count = 0;
    int rc = -1;
    if (router_surface) {
        rc = ::zlink_router_recv (socket, &source_rid, &reply_token, parts, 2u,
                                  &part_count, static_cast<zlink_recv_flags_t> (flags));
    } else {
        rc = ::zlink_recv (socket, &source_rid, parts, 2u, &part_count,
                           static_cast<zlink_recv_flags_t> (flags));
    }
    if (rc != 0) {
        const int err = zlink_errno ();
        if (err == EAGAIN || err == EINTR)
            return 0;
        return -1;
    }
    zlink_msg_t &part = parts[0];

    if (router_surface
        && (reply_token != 0
            || !::perf_zlink_measurement_parts_valid (parts, part_count))) {
        zlink_multipart_close (parts, part_count);
        errno = EPROTO;
        return -1;
    }

    if (!router_surface
        && (source_rid || !::perf_zlink_measurement_parts_valid (parts, part_count))) {
        zlink_multipart_close (parts, part_count);
        errno = EPROTO;
        return -1;
    }

    bool decoded = false;
    if (header_out) {
        decoded = perf_multi_metric::decode_payload_header (zlink_msg_data (&part),
                                                            zlink_msg_size (&part), header_out);
        if (!decoded && capture_bytes > 0 && !scratch.empty ()) {
            const size_t write_size =
              std::min (std::min (capture_bytes, scratch.size ()), zlink_msg_size (&part));
            if (write_size > 0) {
                std::memcpy (scratch.data (), zlink_msg_data (&part), write_size);
            }
            if (write_size >= perf_multi_metric::header_size ()) {
                decoded =
                  decode_metric_header_from_capture (scratch.data (), write_size, header_out);
            }
        }
    }

    if (decoded_out)
        *decoded_out = decoded;

    zlink_multipart_close (parts, part_count);
    return 1;
}

inline bool run_echo_window_round_robin (
  const std::vector<void *> &sockets,
  const multi_bench_settings_t &settings,
  std::vector<char> &payload,
  size_t payload_size,
  size_t expected_msg_size,
  const std::string &server_id,
  bool client_router_send,
  uint32_t run_id,
  perf_multi_metric::phase_t phase,
  size_t scratch_capacity,
  double duration_seconds,
  bool allow_send,
  bool collect_latency,
  bool per_socket_payload,
  long *recv_total,
  double *lat_sum,
  long *lat_count,
  bench_latency_stats_t *latency_stats,
  bench_latency_sampler_t *latency_histogram_out = NULL,
  uint64_t *accepted_out = NULL,
  perf_multi_measurement::schedule_t *schedule = NULL,
  uint64_t *paced_received_out = NULL)
{
    if (paced_received_out)
        *paced_received_out = 0;
    if (sockets.empty ())
        return false;
    if (duration_seconds <= 0.0) {
        if (recv_total)
            *recv_total = 0;
        if (lat_sum)
            *lat_sum = 0.0;
        if (lat_count)
            *lat_count = 0;
        if (latency_stats)
            *latency_stats = bench_latency_stats_t ();
        return true;
    }

    bool fatal_error = false;
    long local_recv = 0;
    double lat_sum_local = 0.0;
    long lat_count_local = 0;
    bench_latency_sampler_t lat_samples;
    perf_multi_measurement::sender_rotation_t senders (sockets.size ());
    uint64_t sequence = 1;
    uint64_t accepted = 0;
    const uint64_t latency_epoch = schedule ? schedule->epoch_ns : 0;
    const auto deadline = std::chrono::steady_clock::now ()
                          + std::chrono::duration_cast<std::chrono::steady_clock::duration> (
                            std::chrono::duration<double> (std::max (0.0, duration_seconds)));
    const uint64_t acceptance_deadline_ns = static_cast<uint64_t> (
      std::chrono::duration_cast<std::chrono::nanoseconds> (deadline.time_since_epoch ()).count ());

    const size_t scratch_size =
      std::max<size_t> (scratch_capacity, perf_multi_metric::header_size ());

    zlink_routing_id_t target_rid;
    const zlink_routing_id_t *target_rid_ptr = NULL;
    if (client_router_send) {
        // Keep routing-id construction outside the echo hot path. ROUTER_ROUTER
        // measures routed send/recv cost; rebuilding this stable target id on
        // every message hides small-message regressions in benchmark overhead.
        if (!make_routing_id (server_id.c_str (), &target_rid))
            return false;
        target_rid_ptr = &target_rid;
    }

    std::vector<char> scratch (scratch_size, '\0');
    std::vector<std::vector<char>> socket_payloads;
    if (allow_send && per_socket_payload)
        socket_payloads.assign (sockets.size (), payload);

    send_wait_tracker_t tracker;
    if (!create_send_wait_tracker (sockets, ZLINK_POLLIN, &tracker))
        return false;

    const auto submit_due = [&] () -> bool {
        bool submitted = false;
        if (allow_send) {
            for (size_t visited = 0; visited < sockets.size ();) {
                const uint64_t now_ns = perf_multi_metric::now_ns ();
                if (now_ns >= acceptance_deadline_ns || (schedule && !schedule->due (now_ns)))
                    break;

                const size_t idx = senders.index ();
                send_wait_slot_t &slot = tracker.slots[idx];
                if (slot.retained) {
                    // A deferred retry remains ready after WRITABLE is consumed.
                    // Revisit it in the same socket traversal as fresh sends.
                    if (schedule && slot.retry_ready
                        && !retry_retained_send (&tracker, &slot, &accepted, acceptance_deadline_ns,
                                                 schedule)) {
                        fatal_error = true;
                        break;
                    }
                    senders.advance ();
                    ++visited;
                    continue;
                }

                std::vector<char> &send_payload =
                  per_socket_payload ? socket_payloads[idx] : payload;
                if (!stamp_metric_payload (send_payload, payload_size, run_id, phase,
                                           expected_msg_size, sequence)) {
                    fatal_error = true;
                    break;
                }

                const send_status_t send_rc = submit_echo_send (
                  &slot, target_rid_ptr, send_payload, payload_size, client_router_send);
                if (send_rc == send_ok) {
                    const uint64_t accepted_ns = perf_multi_metric::now_ns ();
                    if (accepted_ns < acceptance_deadline_ns)
                        ++accepted;
                    if (schedule)
                        schedule->accepted (accepted_ns);
                    ++sequence;
                    submitted = true;
                    if (senders.accepted ())
                        ++visited;
                    continue;
                }
                if (send_rc == send_blocked) {
                    // Reserve this sequence for the retained logical record.
                    // WRITABLE resubmits these exact bytes without restamping.
                    ++sequence;
                    if (!update_tracker_slot_events (&tracker, &slot)) {
                        fatal_error = true;
                        break;
                    }
                    errno = EAGAIN;
                    if (bench_debug_enabled ()
                        && g_debug_one_way_logs.fetch_add (1, std::memory_order_acq_rel) < 12) {
                        std::cerr << "[perf-multi-echo] send blocked phase="
                                  << static_cast<unsigned int> (phase) << " idx=" << idx
                                  << " errno=" << zlink_errno () << std::endl;
                    }
                    senders.advance ();
                    ++visited;
                    continue;
                }

                if (bench_debug_enabled ()) {
                    std::cerr << "[perf-multi-echo] send error phase="
                              << static_cast<unsigned int> (phase) << " idx=" << idx
                              << " errno=" << zlink_errno () << std::endl;
                }
                fatal_error = true;
                break;
            }
        }

        return submitted;
    };

    const auto drain_socket = [&] (send_wait_slot_t *slot, bool count_metrics,
                                   size_t &received_since_submit) -> bool {
        if (!slot || !slot->socket)
            return false;
        const bool paced = schedule && count_metrics;
        for (;; ++received_since_submit) {
            if (paced && received_since_submit == perf_multi_measurement::max_burst_per_sender) {
                submit_due ();
                if (fatal_error)
                    return false;
                received_since_submit = 0;
            }
            perf_multi_metric::header_t header;
            std::memset (&header, 0, sizeof (header));
            bool decoded = false;
            const int recv_rc = recv_one_message_header (
              slot->socket, client_router_send, scratch, ZLINK_DONTWAIT, scratch.size (), &header,
              &decoded);
            if (recv_rc < 0)
                return false;
            if (recv_rc == 0)
                return true;
            if (!decoded || !metric_header_matches (header, run_id, phase, expected_msg_size)) {
                if (bench_debug_enabled ()
                    && g_debug_header_logs.fetch_add (1, std::memory_order_acq_rel) < 16) {
                    std::cerr << "[perf-multi-echo] header mismatch phase="
                              << static_cast<unsigned int> (phase) << " run_id=" << run_id
                              << " decoded=" << decoded << " header_run_id=" << header.run_id
                              << " expected_size=" << expected_msg_size
                              << " header_size=" << header.msg_size << " header_phase="
                              << static_cast<unsigned int> (header.phase) << std::endl;
                }
                continue;
            }
            if (slot->replies == 0) {
                errno = EPROTO;
                return false;
            }
            --slot->replies;

            const uint64_t received_ns = perf_multi_metric::now_ns ();
            if (schedule && paced_received_out
                && perf_multi_measurement::latency_sample (received_ns, latency_epoch,
                                                           settings.latency_duration_seconds))
                ++*paced_received_out;
            const bool inside_active_deadline = received_ns < acceptance_deadline_ns;
            // Paced samples are selected by actual attempt time; include their
            // echoes during the bounded drain and discard the first 0.5 seconds.
            if (schedule) {
                if (!perf_multi_measurement::latency_sample (header.sent_ts_ns, latency_epoch,
                                                             settings.latency_duration_seconds))
                    continue;
            } else if (!count_metrics || !inside_active_deadline)
                continue;

            ++local_recv;
            if (collect_latency) {
                if (header.sent_ts_ns > 0 && received_ns >= header.sent_ts_ns) {
                    const double sample_ns =
                      static_cast<double> (received_ns - header.sent_ts_ns) * 0.5;
                    lat_sum_local += sample_ns;
                    ++lat_count_local;
                    lat_samples.add (sample_ns);
                }
            }
        }
    };

    const auto service_events = [&] (int event_count, bool count_metrics) -> bool {
        if (!service_tracker_writable_events (&tracker, event_count,
                                              count_metrics ? &accepted : NULL,
                                              acceptance_deadline_ns, schedule, count_metrics))
            return false;
        size_t received_since_submit = 0;
        for (int i = 0; i < event_count; ++i) {
            zlink_poller_event_t &event = tracker.events[static_cast<size_t> (i)];
            if ((event.events & ZLINK_POLLIN) == 0)
                continue;
            send_wait_slot_t *slot = tracker_event_slot (event);
            if (!slot || !drain_socket (slot, count_metrics, received_since_submit))
                return false;
        }
        return true;
    };

    while (std::chrono::steady_clock::now () < deadline && !fatal_error) {
        const bool submitted = submit_due ();
        if (fatal_error)
            break;

        // Wait on the existing poller until the next absolute send deadline;
        // deriving it from epoch + k/rate avoids drift from previous wakeups.
        // Receives and completions can wake this wait before the next send.
        int poll_timeout = submitted ? 0 : remaining_poll_timeout_ms (deadline);
        if (!submitted && schedule && !schedule->due (perf_multi_metric::now_ns ()))
            poll_timeout = schedule->wait_ms (
              perf_multi_metric::now_ns (),
              static_cast<uint64_t> (std::chrono::duration_cast<std::chrono::nanoseconds> (
                                       deadline.time_since_epoch ())
                                       .count ()));
        if (poll_timeout <= 0 && !submitted && std::chrono::steady_clock::now () >= deadline)
            break;
        const int poll_rc = zlink_poller_wait (
          tracker.poller, tracker.events.empty () ? NULL : &tracker.events[0],
          static_cast<int> (tracker.events.size ()), poll_timeout, NULL);
        if (poll_rc < 0) {
            if (bench_debug_enabled ()) {
                std::cerr << "[perf-multi-echo] poll error phase="
                          << static_cast<unsigned int> (phase) << " errno=" << zlink_errno ()
                          << std::endl;
            }
            if (zlink_errno () == EINTR)
                continue;
            fatal_error = true;
            break;
        }
        if (poll_rc == 0)
            continue;
        if (!service_events (poll_rc, true))
            fatal_error = true;
    }

    // Active echoes and fences share the phase deadline. The paced teardown
    // keeps its existing duration-scaled bound for queued sample echoes.
    const long long duration_drain_ms =
      static_cast<long long> (std::max (1, settings.duration_seconds)) * 3000LL;
    const int drain_timeout_ms = static_cast<int> (std::min<long long> (
      INT_MAX, std::max<long long> (send_retry_drain_timeout_ms (), duration_drain_ms)));
    const bool active = phase == perf_multi_metric::phase_active;
    const auto drain_deadline =
      active ? deadline + std::chrono::milliseconds (perf_multi_measurement::phase_drain_limit_ms)
             : std::chrono::steady_clock::now () + std::chrono::milliseconds (drain_timeout_ms);
    const auto drain = [&] () -> bool {
        while (tracker_has_retained_sends (tracker) || tracker_has_pending_replies (tracker)) {
            const int wait_ms = std::min (perf_multi_measurement::max_wait_ms,
                                          remaining_poll_timeout_ms (drain_deadline));
            if (wait_ms <= 0) {
                errno = ETIMEDOUT;
                return false;
            }
            if (schedule) {
                for (send_wait_slot_t &slot : tracker.slots) {
                    if (slot.retry_ready
                        && !retry_retained_send (&tracker, &slot, &accepted, acceptance_deadline_ns,
                                                 schedule, false))
                        return false;
                }
            }
            const int poll_rc =
              zlink_poller_wait (tracker.poller, tracker.events.data (),
                                 static_cast<int> (tracker.events.size ()), wait_ms, NULL);
            if (poll_rc < 0 && zlink_errno () != EINTR)
                return false;
            if (poll_rc > 0 && !service_events (poll_rc, false))
                return false;
        }
        if (active && std::chrono::steady_clock::now () >= drain_deadline) {
            errno = ETIMEDOUT;
            return false;
        }
        return true;
    };

    const auto submit_fences = [&] () -> bool {
        phase = perf_multi_metric::phase_drain_fence;
        for (send_wait_slot_t &slot : tracker.slots) {
            if (std::chrono::steady_clock::now () >= drain_deadline) {
                errno = ETIMEDOUT;
                return false;
            }
            if (!stamp_metric_payload (payload, payload_size, run_id, phase, expected_msg_size,
                                       sequence++))
                return false;
            const send_status_t status =
              submit_echo_send (&slot, target_rid_ptr, payload, payload_size, client_router_send);
            if (status == send_error
                || (status == send_blocked && !update_tracker_slot_events (&tracker, &slot)))
                return false;
        }
        return true;
    };

    if (!fatal_error && (!drain () || (active && (!submit_fences () || !drain ())))) {
        const int drain_errno = errno;
        size_t retained_with_token = 0;
        size_t pending_replies = 0;
        for (size_t i = 0; i < tracker.slots.size (); ++i) {
            const send_wait_slot_t &slot = tracker.slots[i];
            retained_with_token += slot.retained && slot.wait_token != 0;
            pending_replies += slot.replies;
        }
        std::cerr << "[perf-multi-echo] drain failed phase=" << static_cast<unsigned int> (phase)
                  << " size=" << expected_msg_size << " retained_with_token=" << retained_with_token
                  << " pending_replies=" << pending_replies << " errno=" << drain_errno
                  << std::endl;
        errno = drain_errno;
        fatal_error = true;
    }

    if (accepted_out)
        *accepted_out = accepted;
    if (recv_total)
        *recv_total = local_recv;
    if (lat_sum)
        *lat_sum = lat_sum_local;
    if (lat_count)
        *lat_count = lat_count_local;
    if (latency_stats) {
        if (!collect_latency)
            *latency_stats = bench_latency_stats_t ();
        else
            normalize_latency_stats (lat_sum_local, lat_count_local, &lat_samples, latency_stats);
    }
    if (latency_histogram_out) {
        latency_histogram_out->reset ();
        if (collect_latency)
            *latency_histogram_out = lat_samples;
    }

    return !fatal_error;
}

inline bool run_echo_duration (const std::vector<void *> &sockets,
                               const multi_bench_settings_t &settings,
                               std::vector<char> &payload,
                               size_t payload_size,
                               size_t msg_size,
                               size_t scratch_capacity,
                               const std::string &server_id,
                               bool client_router_send,
                               bool per_socket_payload,
                               uint32_t run_id,
                               double *throughput_out,
                               bench_latency_stats_t *latency_out)
{
    if (!throughput_out || !latency_out)
        return false;

    *throughput_out = 0.0;
    *latency_out = bench_latency_stats_t ();
    if (sockets.empty ()) {
        std::cerr << "[perf-multi-echo] no sockets size=" << msg_size << std::endl;
        return false;
    }

    long recv_count = 0;
    uint64_t accepted = 0;
    const double active_seconds = std::max (1, settings.duration_seconds);
    if (!run_echo_window_round_robin (sockets, settings, payload, payload_size, msg_size, server_id,
                                      client_router_send, run_id, perf_multi_metric::phase_active,
                                      scratch_capacity, active_seconds, true, false,
                                      per_socket_payload, &recv_count, NULL, NULL, NULL, NULL,
                                      &accepted))
        return false;
    if (recv_count <= 0 || accepted == 0)
        return false;

    perf_multi_measurement::schedule_t schedule (
      perf_multi_measurement::target_rate (recv_count, active_seconds),
      perf_multi_metric::now_ns ());
    uint64_t paced_received = 0;
    if (!run_echo_window_round_robin (
          sockets, settings, payload, payload_size, msg_size, server_id, client_router_send, run_id,
          perf_multi_metric::phase_latency, scratch_capacity,
          0.5 + settings.latency_duration_seconds, true, true, per_socket_payload, NULL,
          NULL, NULL, latency_out, NULL, NULL, &schedule,
          &paced_received))
        return false;
    perf_multi_measurement::print_diagnostic (
      client_router_send ? "ROUTER_ROUTER_SENDSEND" : "DEALER_ROUTER_SENDSEND", msg_size, accepted,
      active_seconds, schedule, recv_count,
      paced_received / static_cast<double> (settings.latency_duration_seconds));
    *throughput_out = static_cast<double> (recv_count) / active_seconds;

    return true;
}

inline void print_client_result_lines (const char *pattern,
                                       const std::string &lib_name,
                                       const std::string &transport,
                                       size_t msg_size,
                                       double throughput,
                                       const bench_latency_stats_t &latency)
{
    print_result (lib_name, pattern, transport, msg_size, throughput, latency);
}

inline void print_echo_client_result_lines (const char *pattern,
                                            const std::string &lib_name,
                                            const std::string &transport,
                                            size_t msg_size,
                                            double throughput,
                                            const bench_latency_stats_t &latency)
{
    print_client_result_lines (pattern, lib_name, transport, msg_size, throughput, latency);
}

inline std::vector<size_t> resolve_case_msg_sizes (size_t fallback_size)
{
    std::vector<size_t> msg_sizes = resolve_bench_msg_sizes (fallback_size);
    if (msg_sizes.empty ())
        msg_sizes.push_back (fallback_size > 0 ? fallback_size : 64);
    return msg_sizes;
}

inline size_t resolve_case_max_msg_size (size_t fallback_size, const std::vector<size_t> &msg_sizes)
{
    size_t max_msg_size = fallback_size > 0 ? fallback_size : 64;
    for (size_t i = 0; i < msg_sizes.size (); ++i) {
        if (msg_sizes[i] > max_msg_size)
            max_msg_size = msg_sizes[i];
    }
    return max_msg_size;
}

} // namespace perf_multi_client

#endif
