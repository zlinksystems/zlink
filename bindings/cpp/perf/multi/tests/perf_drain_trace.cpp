/* SPDX-License-Identifier: MPL-2.0 */
#include "perf_metric_header.hpp"
#include <zlink.h>

#include <cerrno>
#include <cstdlib>
#include <dlfcn.h>
#include <thread>
#include <unistd.h>

namespace
{
using namespace std::chrono_literals;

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

void observe_send (unsigned value, zlink_submit_result_t result)
{
    if (result != ZLINK_SUBMIT_OK)
        return;
    if (value == perf_metric::phase_active) {
        // Keep admission possible while the server is stalled.
        std::this_thread::sleep_for (1ms);
    } else if (value == perf_metric::phase_latency) {
        static bool paced = false;
        if (!paced)
            record ('P');
        paced = true;
    } else if (value == 4) {
        record ('F');
    }
}
}

zlink_submit_result_t zlink_request (
  void *socket, const zlink_routing_id_t *target, zlink_msg_t *parts, size_t count,
  zlink_send_flags_t flags, uint32_t timeout, void *context, zlink_completion_id_t *completion)
{
    static const auto request = reinterpret_cast<decltype (&zlink_request)> (
      dlsym (RTLD_NEXT, "zlink_request"));
    const unsigned value = phase (parts);
    const auto result = request (socket, target, parts, count, flags, timeout, context, completion);
    observe_send (value, result);
    return result;
}

zlink_submit_result_t zlink_send (
  void *socket, zlink_msg_t *parts, size_t count, zlink_send_flags_t flags,
  void *context, zlink_completion_id_t *completion)
{
    static const auto send = reinterpret_cast<decltype (&zlink_send)> (
      dlsym (RTLD_NEXT, "zlink_send"));
    const unsigned value = phase (parts);
    const auto result = send (socket, parts, count, flags, context, completion);
    observe_send (value, result);
    return result;
}

zlink_recv_result_t zlink_router_recv (
  void *socket, const zlink_routing_id_t **route, zlink_reply_token_t *token,
  zlink_msg_t *parts, size_t capacity, size_t *count, zlink_recv_flags_t flags)
{
    static const auto recv = reinterpret_cast<decltype (&zlink_router_recv)> (
      dlsym (RTLD_NEXT, "zlink_router_recv"));
    using clock = std::chrono::steady_clock;
    static auto first_active = clock::time_point::max ();
    static bool delayed = false;
    if (server () && !delayed && std::getenv ("CPP_PERF_DRAIN_DELAY")
        && first_active != clock::time_point::max () && clock::now () - first_active >= 800ms) {
        delayed = true;
        record ('D');
        std::this_thread::sleep_for (900ms);
    }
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
        } else if (value == 4) {
            record ('R');
        }
    }
    return result;
}
