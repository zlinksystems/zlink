/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include <new>
#include <stdexcept>

#include "api/socket/socket_api_internal.hpp"
#include "api/socket/socket_message_api_internal.hpp"
#include "api/socket/part_helper_internal.hpp"
#include "api/message/recv_result_internal.hpp"
#include "api/socket/request_reply_protocol_internal.hpp"
#include "api/socket/socket_request_reply_internal.hpp"
#include "core/recv_internal.hpp"
#include "sockets/router/router.hpp"

namespace
{
int validate_basic_recv_entry (void *s_, const void *parts_out_,
                               const void *count_out_,
                               zlink_recv_flags_t flags_,
                               socket_handle_t *handle_out_, int *type_out_)
{
    if (!s_ || !handle_out_ || !type_out_) {
        errno = EFAULT;
        return -1;
    }

    socket_handle_t handle = as_socket_receive_handle (s_);
    if (!handle.socket)
        return -1;
    handle.socket->clear_last_recv_source_rid ();
    if (socket_type (handle) == ZLINK_CORE_SOCKET_ROUTER)
        static_cast<zlink::router_t *> (handle.socket)
          ->set_last_recv_route_generation (0);
    if (!parts_out_ || !count_out_) {
        errno = EFAULT;
        return -1;
    }
    if (validate_recv_flags (flags_) != 0)
        return -1;

    *type_out_ = socket_type (handle);
    *handle_out_ = std::move (handle);
    return 0;
}

void export_socket_owned_source_rid (
  zlink::socket_base_t *socket_,
  const zlink_routing_id_t *source_rid_,
  const zlink_routing_id_t **source_rid_out_)
{
    if (!source_rid_out_)
        return;
    if (!socket_ || !source_rid_ || source_rid_->size == 0) {
        *source_rid_out_ = NULL;
        return;
    }

    socket_->store_last_recv_source_rid (source_rid_);
    *source_rid_out_ = socket_->last_recv_source_rid_view ();
}

void close_buffered_recv_parts (
  zlink::part_helper_internal::recv_part_buffer_t *parts_)
{
    if (!parts_)
        return;
    for (size_t i = 0; i < parts_->size (); ++i)
        zlink_msg_close (&(*parts_)[i]);
    parts_->clear ();
}

// Closes the topic and reports errno_, which is 0 for a publication that was
// delivered or held.
int end_publication (zlink::msg_t *topic_, int errno_)
{
    const int close_rc = topic_->close ();
    errno_assert (close_rc == 0);
    errno = errno_;
    return errno_ == 0 ? 0 : -1;
}

// Receives one publication inside a single receive turn. When the caller's
// topic buffer and slots can hold it, it goes straight to them and the topic
// length and part count are written. Otherwise those stay untouched, the
// publication goes to held_topic_ and held_parts_ and *held_out_ is set: the
// caller stages it for the retry. A failed receive leaves nothing of the
// publication queued.
int recv_publication (
  zlink::socket_base_t *socket_, int flags_, char *topic_id_buf_,
  size_t topic_id_capacity_, size_t *topic_id_len_out_, zlink_msg_t *parts_out_,
  size_t parts_capacity_, size_t *part_count_out_, std::string *held_topic_,
  zlink::part_helper_internal::recv_part_buffer_t *held_parts_, bool *held_out_)
{
    *held_out_ = false;
    zlink::msg_t topic;
    const int init_rc = topic.init ();
    errno_assert (init_rc == 0);
    // Keeps the turn that received the topic until the last payload part.
    zlink::socket_receive_record_scope_t record_scope;
    if (socket_->recv_pipe (&topic, NULL, flags_, false, &record_scope) != 0)
        return end_publication (&topic, errno);
    // A publication is a topic followed by at least one payload part.
    if ((topic.flags () & zlink::msg_t::more) == 0)
        return end_publication (&topic, EPROTO);

    size_t payload_count = 0;
    if (socket_->inspect_record_tail (&payload_count, record_scope) != 0) {
        const int inspect_errno = errno;
        // Only a malformed publication ends its connection. Otherwise its
        // source is gone and took the payload with it.
        if (inspect_errno == EPROTO)
            socket_->reject_record_tail (payload_count, record_scope);
        return end_publication (&topic, inspect_errno);
    }

    const size_t topic_size = topic.size ();
    if (payload_count <= parts_capacity_ && topic_size <= topic_id_capacity_) {
        socket_->recv_record_tail (reinterpret_cast<zlink::msg_t *> (parts_out_),
                                   payload_count, record_scope);
        if (topic_size != 0)
            memcpy (topic_id_buf_, topic.data (), topic_size);
        *topic_id_len_out_ = topic_size;
        *part_count_out_ = payload_count;
        return end_publication (&topic, 0);
    }

    try {
        held_topic_->assign (static_cast<const char *> (topic.data ()),
                             topic_size);
        held_parts_->resize (payload_count);
        *held_out_ = true;
    }
    catch (const std::bad_alloc &) {
    }
    catch (const std::length_error &) {
    }
    // Nothing above consumed a payload part, so the publication is either held
    // whole or dropped whole.
    socket_->recv_record_tail (
      *held_out_ ? reinterpret_cast<zlink::msg_t *> (held_parts_->data ())
                 : NULL,
      payload_count, record_scope);
    if (!*held_out_)
        return end_publication (&topic, ENOMEM);
    return end_publication (&topic, 0);
}

class public_part_delivery_hold_owner_t
{
  public:
    explicit public_part_delivery_hold_owner_t (
      zlink::socket_base_t *socket_) :
        _socket (socket_),
        _active (false)
    {
    }

    ~public_part_delivery_hold_owner_t ()
    {
        if (_active && _socket)
            _socket->end_public_part_receive_delivery_hold ();
    }

    void activate (bool active_) { _active = active_; }

    int transfer_to (
      const std::shared_ptr<zlink::part_helper_internal::handle_state_t>
        &state_)
    {
        if (!_active)
            return 0;
        if (zlink::part_helper_internal::adopt_recv_public_delivery_hold (
              state_)
            != 0)
            return -1;
        _active = false;
        return 0;
    }

  private:
    zlink::socket_base_t *_socket;
    bool _active;

    ZLINK_NON_COPYABLE_NOR_MOVABLE (public_part_delivery_hold_owner_t)
};

// Keeps a record that did not fit the caller's slots for the retry, together
// with its delivery hold, if it has one. Consumes parts_ either way.
zlink_recv_result_t stage_short_record (
  const socket_handle_t &handle_, const zlink_routing_id_t *source_rid_,
  zlink_msg_t *parts_, size_t part_count_, size_t *part_count_out_,
  public_part_delivery_hold_owner_t *delivery_hold_)
{
    // Staging never waits: admission precedes the part-helper state.
    std::optional<zlink::socket_public_api_scope_t> admission;
    std::shared_ptr<zlink::part_helper_internal::handle_state_t> helper_state;
    if (handle_.socket->begin_public_api_scope (&admission))
        helper_state =
          zlink::part_helper_internal::find_or_create_socket_state (
            handle_.socket);
    if (!helper_state) {
        zlink_multipart_close (parts_, part_count_);
        return zlink::recv_result_internal::from_errno (errno);
    }
    const int stage_rc = zlink::part_helper_internal::stage_recv_sequence (
      helper_state, handle_.socket, source_rid_, 0, parts_, part_count_);
    zlink_multipart_close (parts_, part_count_);
    if (stage_rc != 0
        || (delivery_hold_ && delivery_hold_->transfer_to (helper_state) != 0))
        return zlink::recv_result_internal::from_errno (errno);
    *part_count_out_ = part_count_;
    errno = ENOBUFS;
    return ZLINK_RECV_BUFFER_TOO_SMALL;
}

zlink_recv_result_t recv_dealer_message (
  const socket_handle_t &handle_, const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *parts_out_, size_t parts_capacity_, size_t *part_count_out_,
  zlink_recv_flags_t flags_)
{
    public_part_delivery_hold_owner_t delivery_hold (handle_.socket);
    bool delivery_hold_acquired = false;
    zlink::socket_reqrep_internal::request_reply_frame_buffer_t record;
    size_t part_count = 0;
    if (zlink::socket_reqrep_internal::recv_dealer_record (
          handle_, &record, parts_out_, parts_capacity_, &part_count,
          static_cast<int> (flags_), &delivery_hold_acquired)
        != 0)
        return zlink::recv_result_internal::from_errno (errno);
    delivery_hold.activate (delivery_hold_acquired);
    if (!record.empty ())
        return stage_short_record (handle_, NULL, record.data (), part_count,
                                   part_count_out_, &delivery_hold);
    if (source_rid_out_)
        *source_rid_out_ = NULL;
    *part_count_out_ = part_count;
    errno = 0;
    return ZLINK_RECV_OK;
}

}

zlink_recv_result_t zlink_recv (
  void *s_, const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *parts_out_, size_t parts_capacity_, size_t *part_count_out_,
  zlink_recv_flags_t flags_)
{
    socket_handle_t handle;
    int type = -1;
    if (validate_basic_recv_entry (s_, parts_out_, part_count_out_, flags_,
                                   &handle, &type)
        != 0)
        return zlink::recv_result_internal::from_errno (errno);
    if (type != ZLINK_CORE_SOCKET_PAIR
        && type != ZLINK_CORE_SOCKET_DEALER
        && type != ZLINK_CORE_SOCKET_STREAM) {
        errno = ENOTSUP;
        return zlink::recv_result_internal::from_errno (errno);
    }

    if (type == ZLINK_CORE_SOCKET_STREAM
        && handle.socket->stream_mark_raw_part_receive () != 0)
        return zlink::recv_result_internal::from_errno (errno);

    if (handle.socket->part_helper_recv_ready ()) {
        // Taking a staged record never waits: admission precedes the
        // part-helper state read, so an accepted close reports ESHUTDOWN.
        std::optional<zlink::socket_public_api_scope_t> admission;
        if (!handle.socket->begin_public_api_scope (&admission))
            return zlink::recv_result_internal::from_errno (errno);
        zlink::part_helper_internal::recv_record_metadata_t staged_metadata;
        size_t staged_part_count = 0;
        const zlink::part_helper_internal::staged_recv_record_result_t staged_rc =
          zlink::part_helper_internal::try_take_staged_recv_record (
            handle.socket->part_helper_state (), parts_out_, parts_capacity_,
            &staged_part_count, &staged_metadata);
        if (staged_rc == zlink::part_helper_internal::staged_recv_record_error) {
            if (errno == ENOBUFS)
                *part_count_out_ = staged_part_count;
            return zlink::recv_result_internal::from_errno (errno);
        }
        if (staged_rc == zlink::part_helper_internal::staged_recv_record_taken) {
            export_socket_owned_source_rid (
              handle.socket, staged_metadata.return_source_rid_as_null
                ? NULL : &staged_metadata.source_node_rid, source_rid_out_);
            *part_count_out_ = staged_part_count;
            return ZLINK_RECV_OK;
        }
    }

    if (type == ZLINK_CORE_SOCKET_DEALER)
        return recv_dealer_message (handle, source_rid_out_, parts_out_,
                                    parts_capacity_, part_count_out_, flags_);

    zlink_msg_t *parts = NULL;
    size_t part_count = 0;
    // Only STREAM returns a source RID; PAIR never uses this storage.
    zlink_routing_id_t source_rid;
    if (type == ZLINK_CORE_SOCKET_STREAM)
        memset (&source_rid, 0, sizeof (source_rid));
    const int recv_rc = zlink_socket_recv_handle_internal (
      handle, type == ZLINK_CORE_SOCKET_STREAM ? &source_rid : NULL, &parts,
      &part_count, static_cast<zlink_send_flags_t> (flags_));
    if (recv_rc != 0)
        return zlink::recv_result_internal::from_errno (errno);

    if (!parts || part_count == 0) {
        zlink_multipart_close (parts, part_count);
        errno = EPROTO;
        return zlink::recv_result_internal::from_errno (errno);
    }

    if (parts_capacity_ < part_count)
        return stage_short_record (
          handle, type == ZLINK_CORE_SOCKET_STREAM ? &source_rid : NULL, parts,
          part_count, part_count_out_, NULL);

    // Caller slots are uninitialized (the contract does not require init), so
    // adopt into them rather than move: adopt overwrites without inspecting or
    // closing the destination, avoiding an uninitialized read.
    for (size_t i = 0; i < part_count; ++i) {
        const int adopt_rc = zlink_msg_adopt (&parts_out_[i], &parts[i]);
        errno_assert (adopt_rc == 0);
    }
    zlink_multipart_close (parts, part_count);
    export_socket_owned_source_rid (
      handle.socket, type == ZLINK_CORE_SOCKET_STREAM ? &source_rid : NULL,
      source_rid_out_);
    *part_count_out_ = part_count;
    errno = 0;
    return ZLINK_RECV_OK;
}

static zlink_recv_result_t subscribe_recv (void *subject_,
                                          const zlink_routing_id_t **source_rid_out_,
                                          char *topic_id_buf_,
                                          size_t topic_id_capacity_,
                                          size_t *topic_id_len_out_,
                                          zlink_msg_t *part_out_,
                                          zlink_recv_flags_t flags_,
                                          size_t parts_capacity_,
                                          size_t *part_count_out_)
{
    if (!subject_) {
        errno = EFAULT;
        return zlink::recv_result_internal::from_errno (errno);
    }

    socket_handle_t handle = as_socket_receive_handle (subject_);
    if (!handle.socket)
        return zlink::recv_result_internal::from_errno (errno);
    handle.socket->clear_last_recv_source_rid ();

    if (!topic_id_len_out_ || !part_out_
        || !part_count_out_
        || (topic_id_capacity_ > 0 && !topic_id_buf_)) {
        errno = EFAULT;
        return zlink::recv_result_internal::from_errno (errno);
    }
    if (validate_recv_flags (flags_) != 0)
        return zlink::recv_result_internal::from_errno (errno);

    const int type = socket_type (handle);
    if (type != ZLINK_CORE_SOCKET_SUB && type != ZLINK_CORE_SOCKET_XSUB) {
        errno = ENOTSUP;
        return zlink::recv_result_internal::from_errno (errno);
    }

    // A publication that fits the caller's outputs is delivered inside the
    // receive turn that took its topic. One that does not is staged for the
    // retry. Receiving may wait; staging and taking a staged publication never
    // do, and take admission after the receive and before any part-helper state
    // access, so an accepted close reports ESHUTDOWN.
    std::optional<zlink::socket_public_api_scope_t> admission;
    std::shared_ptr<zlink::part_helper_internal::handle_state_t> helper_state;
    const bool sequence_active = handle.socket->part_helper_recv_ready ();

    if (!sequence_active) {
        std::string topic_id;
        zlink::part_helper_internal::recv_part_buffer_t buffered_parts;
        bool held = false;
        if (recv_publication (handle.socket, static_cast<int> (flags_),
                              topic_id_buf_, topic_id_capacity_,
                              topic_id_len_out_, part_out_, parts_capacity_,
                              part_count_out_, &topic_id, &buffered_parts, &held)
            != 0)
            return zlink::recv_result_internal::from_errno (errno);
        if (!held) {
            if (source_rid_out_)
                *source_rid_out_ = NULL;
            errno = 0;
            return ZLINK_RECV_OK;
        }

        if (handle.socket->begin_public_api_scope (&admission))
            helper_state = zlink::part_helper_internal::find_or_create_socket_state (
              handle.socket);
        if (!helper_state) {
            const int saved_errno = errno;
            close_buffered_recv_parts (&buffered_parts);
            errno = saved_errno;
            return zlink::recv_result_internal::from_errno (errno);
        }

        const int stage_rc = zlink::part_helper_internal::stage_recv_sequence (
          helper_state, handle.socket, NULL, 0, buffered_parts.data (), buffered_parts.size (), 0,
          0, 0, NULL, &topic_id);
        const int stage_errno = errno;
        close_buffered_recv_parts (&buffered_parts);
        if (stage_rc != 0) {
            errno = stage_errno;
            return zlink::recv_result_internal::from_errno (errno);
        }
    } else {
        if (!handle.socket->begin_public_api_scope (&admission))
            return zlink::recv_result_internal::from_errno (errno);
        helper_state = zlink::part_helper_internal::find_socket_state (handle.socket);
    }

    // Under admission the staged record cannot be discarded by close.
    zlink::part_helper_internal::recv_record_metadata_t metadata;
    const zlink::part_helper_internal::staged_recv_record_result_t rc =
      zlink::part_helper_internal::try_take_staged_recv_record (
        helper_state, part_out_, parts_capacity_, part_count_out_, &metadata, topic_id_buf_,
        topic_id_capacity_, topic_id_len_out_);
    zlink_assert (rc != zlink::part_helper_internal::staged_recv_record_none);
    if (rc == zlink::part_helper_internal::staged_recv_record_error)
        return zlink::recv_result_internal::from_errno (errno);
    for (size_t i = 0; i < *part_count_out_; ++i)
        zlink::request_reply::clear_request_reply_metadata (&part_out_[i]);
    if (source_rid_out_)
        *source_rid_out_ = NULL;
    errno = 0;
    return ZLINK_RECV_OK;
}

zlink_recv_result_t zlink_subscribe (
  void *sub_, const zlink_routing_id_t **source_rid_out_,
  char *topic_id_buf_, size_t topic_id_capacity_, size_t *topic_id_len_out_,
  zlink_msg_t *parts_out_, size_t parts_capacity_, size_t *part_count_out_,
  zlink_recv_flags_t flags_)
{
    return subscribe_recv (
      sub_, source_rid_out_, topic_id_buf_, topic_id_capacity_,
      topic_id_len_out_, parts_out_, flags_, parts_capacity_,
      part_count_out_);
}
