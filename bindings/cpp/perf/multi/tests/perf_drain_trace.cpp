/* SPDX-License-Identifier: MPL-2.0 */
#include "../../../tests/contract/allocation_counter.hpp"
#include "perf_metric_header.hpp"
#include <zlink.h>

#include <array>
#include <cerrno>
#include <cstdlib>
#include <dlfcn.h>
#include <thread>
#include <unistd.h>

namespace
{
using namespace std::chrono_literals;

struct held_reply_t
{
    zlink_reply_token_t token = 0;
    std::array<unsigned char, 64> body{};
    bool another_request_received = false;
    bool replied = false;
    void *writable_poller = nullptr;
    void *socket = nullptr;
    void *poller_cookie = nullptr;
};

held_reply_t held_reply;
constexpr size_t receive_warmup = 16;
constexpr size_t receive_samples = 64;
size_t allocation_samples = 0;

void count_receive_allocation (size_t)
{
    allocation_count.fetch_add (1, std::memory_order_relaxed);
}

bool server ()
{
    static const bool value = std::getenv ("CPP_PERF_DRAIN_SERVER") != nullptr;
    return value;
}

void record (char event)
{
    const int saved_errno = errno;
    static const int fd = std::atoi (std::getenv ("CPP_PERF_DRAIN_FD"));
    if (write (fd, &event, 1) != 1)
        std::abort ();
    errno = saved_errno;
}

unsigned phase (zlink_msg_t *part)
{
    perf_metric::header_t header{};
    if (!perf_metric::decode_payload_header (zlink_msg_data (part), zlink_msg_size (part), &header))
        std::abort ();
    return header.phase;
}

void observe_paced (unsigned value)
{
    static bool paced = false;
    if (value == perf_metric::phase_latency && !paced) {
        paced = true;
        record ('P');
    }
}

void observe_send (unsigned value, zlink_submit_result_t result)
{
    if (result != ZLINK_SUBMIT_OK)
        return;
    if (value == perf_metric::phase_active) {
        // Keep admission possible while the server is stalled.
        std::this_thread::sleep_for (1ms);
    } else if (value == 4) {
        record ('F');
    }
}
}

zlink_submit_result_t zlink_request (void *socket,
                                     const zlink_routing_id_t *target,
                                     zlink_msg_t *parts,
                                     size_t count,
                                     zlink_send_flags_t flags,
                                     uint32_t timeout,
                                     void *context,
                                     zlink_completion_id_t *completion)
{
    static const auto request =
      reinterpret_cast<decltype (&zlink_request)> (dlsym (RTLD_NEXT, "zlink_request"));
    const unsigned value = phase (parts);
    observe_paced (value);
    const auto result = request (socket, target, parts, count, flags, timeout, context, completion);
    observe_send (value, result);
    return result;
}

zlink_submit_result_t zlink_send (void *socket,
                                  zlink_msg_t *parts,
                                  size_t count,
                                  zlink_send_flags_t flags,
                                  void *context,
                                  zlink_completion_id_t *completion)
{
    static const auto send =
      reinterpret_cast<decltype (&zlink_send)> (dlsym (RTLD_NEXT, "zlink_send"));
    const unsigned value = phase (parts);
    observe_paced (value);
    const auto result = send (socket, parts, count, flags, context, completion);
    observe_send (value, result);
    return result;
}

zlink_recv_result_t zlink_router_recv (void *socket,
                                       const zlink_routing_id_t **route,
                                       zlink_reply_token_t *token,
                                       zlink_msg_t *parts,
                                       size_t capacity,
                                       size_t *count,
                                       zlink_recv_flags_t flags)
{
    static const auto recv =
      reinterpret_cast<decltype (&zlink_router_recv)> (dlsym (RTLD_NEXT, "zlink_router_recv"));
    using clock = std::chrono::steady_clock;
    static auto first_active = clock::time_point::max ();
    static bool delayed = false;
    static bool stall_active = false;
    static bool stall_paced = false;
    static bool saw_paced = false;
    if (server () && std::getenv ("CPP_PERF_DRAIN_TIMEOUTS")) {
        if (!stall_active && first_active != clock::time_point::max ()) {
            stall_active = true;
            record ('X');
            std::this_thread::sleep_for (300ms);
        }
        if (!stall_paced && saw_paced) {
            stall_paced = true;
            record ('Y');
            std::this_thread::sleep_for (300ms);
        }
    }
    if (server () && !delayed && std::getenv ("CPP_PERF_DRAIN_DELAY")
        && first_active != clock::time_point::max () && clock::now () - first_active >= 800ms) {
        delayed = true;
        record ('D');
        std::this_thread::sleep_for (900ms);
    }
    on_allocation = nullptr;
    const auto result = recv (socket, route, token, parts, capacity, count, flags);
    if (server () && result == ZLINK_RECV_OK) {
        const char *client = *token == 0 ? "dr_0" : "client_0";
        if ((*route)->size != std::strlen (client)
            || std::memcmp ((*route)->data, client, std::strlen (client)) != 0)
            std::abort ();
        const auto value = phase (parts);
        if (value == perf_metric::phase_active) {
            if (first_active == clock::time_point::max ())
                first_active = clock::now ();
            record ('A');
            if (*token && std::getenv ("CPP_PERF_DRAIN_DELAY")
                && allocation_samples < receive_warmup + receive_samples) {
                allocation_count.store (0, std::memory_order_relaxed);
                on_allocation = count_receive_allocation;
            }
            if (held_reply.token && !held_reply.another_request_received) {
                held_reply.another_request_received = true;
                record ('Q');
            }
        } else if (value == perf_metric::phase_latency) {
            saw_paced = true;
        } else if (value == 4) {
            record ('R');
        }
    }
    return result;
}

zlink_config_result_t zlink_msg_copy (zlink_msg_t *dest, zlink_msg_t *src)
{
    static const auto copy =
      reinterpret_cast<decltype (&zlink_msg_copy)> (dlsym (RTLD_NEXT, "zlink_msg_copy"));
    if (on_allocation) {
        on_allocation = nullptr;
        const auto count = allocation_count.load (std::memory_order_relaxed);
        if (++allocation_samples > receive_warmup)
            record (count < 10 ? static_cast<char> ('0' + count) : '!');
    }
    return copy (dest, src);
}

zlink_submit_result_t zlink_reply (void *router,
                                   const zlink_routing_id_t *route,
                                   zlink_reply_token_t token,
                                   zlink_msg_t *parts,
                                   size_t count)
{
    static const auto reply =
      reinterpret_cast<decltype (&zlink_reply)> (dlsym (RTLD_NEXT, "zlink_reply"));
    if (!std::getenv ("CPP_PERF_DRAIN_BACKPRESSURE") || held_reply.replied)
        return reply (router, route, token, parts, count);

    if (route->size != 8 || std::memcmp (route->data, "client_0", 8) != 0 || count != 2
        || zlink_msg_size (&parts[0]) != held_reply.body.size ()
        || zlink_msg_size (&parts[1]) != 0) {
        record ('H');
        std::abort ();
    }
    if (!held_reply.token) {
        held_reply.token = token;
        held_reply.socket = router;
        std::memcpy (held_reply.body.data (), zlink_msg_data (&parts[0]), held_reply.body.size ());
        record ('B');
    }
    if (token != held_reply.token
        || std::memcmp (held_reply.body.data (), zlink_msg_data (&parts[0]),
                        held_reply.body.size ())
             != 0) {
        record (token == held_reply.token ? 'M' : 'W');
        std::abort ();
    }
    if (!held_reply.another_request_received) {
        errno = EAGAIN;
        return ZLINK_SUBMIT_BACKPRESSURED;
    }
    const auto result = reply (router, route, token, parts, count);
    if (result == ZLINK_SUBMIT_OK) {
        held_reply.replied = true;
        record ('V');
    }
    return result;
}

zlink_config_result_t zlink_poller_add (void *poller, void *socket, void *cookie, short events)
{
    static const auto add =
      reinterpret_cast<decltype (&zlink_poller_add)> (dlsym (RTLD_NEXT, "zlink_poller_add"));
    const auto result = add (poller, socket, cookie, events);
    if (result == ZLINK_CONFIG_OK && std::getenv ("CPP_PERF_DRAIN_BACKPRESSURE"))
        held_reply.poller_cookie = cookie;
    return result;
}

zlink_config_result_t zlink_poller_modify (void *poller, void *socket, short events)
{
    static const auto modify =
      reinterpret_cast<decltype (&zlink_poller_modify)> (dlsym (RTLD_NEXT, "zlink_poller_modify"));
    const auto result = modify (poller, socket, events);
    if (result == ZLINK_CONFIG_OK && held_reply.socket == socket)
        held_reply.writable_poller = (events & ZLINK_POLLOUT) ? poller : nullptr;
    return result;
}

int zlink_poller_wait (
  void *poller, zlink_poller_event_t *events, int count, long timeout, zlink_config_result_t *error)
{
    static const auto wait =
      reinterpret_cast<decltype (&zlink_poller_wait)> (dlsym (RTLD_NEXT, "zlink_poller_wait"));
    // Pair the injected EAGAIN with a writable notification after the next receive.
    if (poller == held_reply.writable_poller && held_reply.another_request_received && count > 0) {
        events[0] = {};
        events[0].source_kind = ZLINK_POLLER_SOURCE_SOCKET;
        events[0].socket = held_reply.socket;
        events[0].user_data = held_reply.poller_cookie;
        events[0].events = ZLINK_POLLOUT;
        *error = ZLINK_CONFIG_OK;
        return 1;
    }
    return wait (poller, events, count, timeout, error);
}

zlink_recv_result_t
zlink_completion_recv (void *socket, zlink_completion_t *completion, zlink_recv_flags_t flags)
{
    static const auto recv = reinterpret_cast<decltype (&zlink_completion_recv)> (
      dlsym (RTLD_NEXT, "zlink_completion_recv"));
    const auto result = recv (socket, completion, flags);
    if (!server () && result == ZLINK_RECV_OK && std::getenv ("CPP_PERF_DRAIN_TIMEOUTS")
        && completion->kind == ZLINK_COMPLETION_REQUEST) {
        if (completion->request_result == ZLINK_REQUEST_TIMED_OUT)
            record ('T');
        else if (completion->request_result == ZLINK_REQUEST_OK)
            record ('S');
    }
    return result;
}
