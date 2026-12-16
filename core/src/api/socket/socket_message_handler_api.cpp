/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "api/message/recv_result_internal.hpp"
#include "api/socket/socket_completion_queue_internal.hpp"
#include "core/msg.hpp"
#include "sockets/stream/stream.hpp"

#include <atomic>

namespace
{
bool is_zero_initialized_routing_id (const zlink_routing_id_t &rid_)
{
    static const uint8_t zero_data[sizeof (rid_.data)] = {};
    if (rid_.size != 0)
        return false;
    return memcmp (rid_.data, zero_data, sizeof (rid_.data)) == 0;
}

bool is_initialized_empty_completion (const zlink_completion_t &completion_)
{
    return completion_.struct_size == sizeof (zlink_completion_t)
           && completion_.kind == static_cast<zlink_completion_kind_t> (0)
           && completion_.completion_id == 0
           && completion_.user_context == NULL
           && is_zero_initialized_routing_id (completion_.peer_rid)
           && completion_.send_result
                == static_cast<zlink_send_complete_result_t> (0)
           && completion_.send_terminal_errno == 0
           && completion_.request_result
                == static_cast<zlink_request_result_t> (0)
           && completion_.reply_parts == NULL
           && completion_.reply_part_count == 0;
}

bool is_initialized_empty_message (zlink_msg_t *message_)
{
    if (!message_)
        return false;
    const zlink::msg_t *message =
      reinterpret_cast<const zlink::msg_t *> (message_);
    return message->check () && message->size () == 0;
}
}

zlink_recv_result_t zlink_stream_recv_packet (
  void *stream_, const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *header_out_, zlink_msg_t *body_out_, zlink_recv_flags_t flags_)
{
    if (!stream_) {
        errno = EFAULT;
        return ZLINK_RECV_INVALID_HANDLE;
    }

    socket_handle_t handle = as_socket_receive_handle (stream_);
    if (!handle.socket)
        return zlink::recv_result_internal::from_errno (errno);

    // A borrowed RID is invalidated by every data-recv entry on this socket,
    // including calls that fail later validation. Do not, however, overwrite
    // the caller's output variable unless a packet is actually returned.
    handle.socket->clear_last_recv_source_rid ();

    if (!header_out_ || !body_out_) {
        errno = EFAULT;
        return ZLINK_RECV_INVALID_HANDLE;
    }
    if (validate_recv_flags (flags_) != 0)
        return zlink::recv_result_internal::from_errno (errno);
    if (header_out_ == body_out_ || !is_initialized_empty_message (header_out_)
        || !is_initialized_empty_message (body_out_)) {
        errno = EINVAL;
        return ZLINK_RECV_INVALID_STATE;
    }

    if (socket_type (handle) != ZLINK_CORE_SOCKET_STREAM) {
        errno = ENOTSUP;
        return ZLINK_RECV_NOT_SUPPORTED;
    }

    zlink_routing_id_t source_rid;
    memset (&source_rid, 0, sizeof (source_rid));
    if (static_cast<zlink::stream_t *> (handle.socket)
          ->recv_packet (&source_rid,
                         reinterpret_cast<zlink::msg_t *> (header_out_),
                         reinterpret_cast<zlink::msg_t *> (body_out_),
                         static_cast<int> (flags_))
        != 0)
        return zlink::recv_result_internal::from_errno (errno);

    handle.socket->store_last_recv_source_rid (&source_rid);
    if (source_rid_out_)
        *source_rid_out_ = handle.socket->last_recv_source_rid_view ();
    return ZLINK_RECV_OK;
}

zlink_config_result_t zlink_stream_get_udp_message_info (
  const zlink_msg_t *header_, zlink_stream_udp_message_info_t *info_)
{
    const auto *message = reinterpret_cast<const zlink::msg_t *> (header_);
    if (!message || !message->check () || !info_ || info_->size < sizeof (*info_)) {
        errno = EINVAL;
        return ZLINK_CONFIG_INVALID_ARGUMENT;
    }
#if defined(ZLINK_HAVE_UDP) || defined(ZLINK_WITH_QUIC_SERVER)
    auto info = message->stream_udp_message_info ();
#else
    zlink_stream_udp_message_info_t info = {};
#endif
    info.size = info_->size;
    *info_ = info;
    return ZLINK_CONFIG_OK;
}

zlink_recv_result_t zlink_completion_recv (
  void *s_, zlink_completion_t *completion_out_, zlink_recv_flags_t flags_)
{
    if (!s_ || !completion_out_) {
        errno = EFAULT;
        return ZLINK_RECV_INVALID_HANDLE;
    }
    if (!is_initialized_empty_completion (*completion_out_)) {
        errno = EINVAL;
        return ZLINK_RECV_INVALID_STATE;
    }
    if (validate_recv_flags (flags_) != 0)
        return zlink::recv_result_internal::from_errno (errno);

    socket_handle_t handle = as_socket_handle (s_);
    if (!handle.socket)
        return zlink::recv_result_internal::from_errno (errno);
    const int type = socket_type (handle);
    if (type != ZLINK_CORE_SOCKET_PAIR && type != ZLINK_CORE_SOCKET_DEALER
        && type != ZLINK_CORE_SOCKET_ROUTER
        && type != ZLINK_CORE_SOCKET_STREAM) {
        errno = ENOTSUP;
        return ZLINK_RECV_NOT_SUPPORTED;
    }

    // A completion pull is itself a socket progress point. A lifecycle failure
    // (context shutdown) ends the pull with the caller output still empty.
    if (handle.socket->process_submit_commands () != 0)
        return zlink::recv_result_internal::from_errno (errno);

    const int receive_timeout_ms = flags_ == ZLINK_RECV_FLAGS_DONTWAIT
                                     ? 0 : handle.socket->receive_timeout_ms ();
    // A blocking receive that finds the queue empty is the same point as
    // NO_DATA: recheck before it waits, so a caller that took woken records,
    // did not resubmit and now blocks without a deadline is not left waiting
    // while room remains.
    if (flags_ != ZLINK_RECV_FLAGS_DONTWAIT && receive_timeout_ms != 0
        && !zlink::socket_completion::has_ready (
          &handle.socket->completion_runtime ()))
        handle.socket->recheck_send_writable_after_receive ();
    int progress_rc = 0;
    if (flags_ != ZLINK_RECV_FLAGS_DONTWAIT && receive_timeout_ms != 0) {
        progress_rc = handle.socket->prepare_completion_pull (
          receive_timeout_ms);
        if (progress_rc < 0)
            return zlink::recv_result_internal::from_errno (errno);
    }

    // Blocking progress above owns the entry timeout and returns only with a
    // ready head. DONTWAIT and RCVTIMEO=0 remain queue-only.
    const zlink_recv_flags_t queue_flags =
      progress_rc > 0 ? ZLINK_RECV_FLAGS_DONTWAIT : flags_;
    const int queue_timeout_ms = progress_rc > 0 ? 0 : receive_timeout_ms;

    if (zlink::socket_completion::recv (
          &handle.socket->completion_runtime (), completion_out_, queue_flags,
          queue_timeout_ms) != 0) {
        // The caller emptied the queue (NO_DATA): recheck the targets of the
        // woken records it took. Callers resubmit only after NO_DATA, so an
        // earlier recheck would wake the rest of the list within one drain.
        if (errno == EAGAIN)
            handle.socket->recheck_send_writable_after_receive ();
        return zlink::recv_result_internal::from_errno (errno);
    }

    // A direct pull can consume the command associated with the queue's first
    // ready record without passing through a poller's notification
    // acknowledgement. Retire the coalescing bit only at the empty boundary,
    // then recheck so a concurrent enqueue either observes the cleared bit or
    // is explicitly re-notified here.
    if (!zlink::socket_completion::has_ready (
          &handle.socket->completion_runtime ())) {
        handle.socket->acknowledge_request_completion_notification ();
        std::atomic_thread_fence (std::memory_order_seq_cst);
        if (zlink::socket_completion::has_ready (
              &handle.socket->completion_runtime ()))
            handle.socket->notify_request_completion ();
    }

    return ZLINK_RECV_OK;
}

void zlink_completion_close (zlink_completion_t *completion_)
{
    if (!completion_
        || completion_->struct_size != sizeof (zlink_completion_t))
        return;

    zlink::socket_completion::release_payload (completion_);

    memset (completion_, 0, sizeof (*completion_));
    completion_->struct_size = sizeof (zlink_completion_t);
}
