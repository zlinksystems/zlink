/* SPDX-License-Identifier: MPL-2.0 */
#include <zlink.h>

#include <cerrno>
#include <cstdlib>
#include <dlfcn.h>
#include <unistd.h>

namespace
{
void record (char event)
{
    const int saved_errno = errno;
    static const int fd = std::atoi (std::getenv ("CPP_PERF_STREAM_TRACE_FD"));
    if (write (fd, &event, 1) != 1)
        std::abort ();
    errno = saved_errno;
}
} // namespace

zlink_recv_result_t zlink_stream_recv_packet (
  void *socket, const zlink_routing_id_t **route, zlink_msg_t *header,
  zlink_msg_t *body, zlink_recv_flags_t flags)
{
    static const auto recv = reinterpret_cast<decltype (&zlink_stream_recv_packet)> (
      dlsym (RTLD_NEXT, "zlink_stream_recv_packet"));
    const auto result = recv (socket, route, header, body, flags);
    if (result == ZLINK_RECV_OK)
        record ('r');
    return result;
}

zlink_submit_result_t zlink_send_rid (
  void *socket, const zlink_routing_id_t *route, zlink_msg_t *parts, size_t count,
  zlink_send_flags_t flags, void *context, zlink_completion_id_t *completion)
{
    static const auto send = reinterpret_cast<decltype (&zlink_send_rid)> (
      dlsym (RTLD_NEXT, "zlink_send_rid"));
    const auto result = send (socket, route, parts, count, flags, context, completion);
    if (result == ZLINK_SUBMIT_OK)
        record ('a');
    if (result == ZLINK_SUBMIT_BACKPRESSURED && completion && *completion != 0)
        record ('b');
    return result;
}

int zlink_poller_wait (void *poller, zlink_poller_event_t *events, int count,
                       long timeout, zlink_config_result_t *error)
{
    if (timeout == 0 && std::getenv ("CPP_PERF_STREAM_INTERRUPT_DEADLINE")) {
        record ('i');
        *error = ZLINK_CONFIG_INTERNAL_ERROR;
        errno = EINTR;
        return -1;
    }
    static const auto wait = reinterpret_cast<decltype (&zlink_poller_wait)> (
      dlsym (RTLD_NEXT, "zlink_poller_wait"));
    return wait (poller, events, count, timeout, error);
}
