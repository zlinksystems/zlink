/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "sockets/stream/stream_unreliable_outbox.hpp"
#include "sockets/stream/stream.hpp"
#include "sockets/stream/stream_batch_policy.hpp"
#include "core/c_api_copy_internal.hpp"
#include "core/mailbox.hpp"
#include "core/pipe.hpp"
#include "protocol/wire.hpp"
#include "utils/err.hpp"
#include "utils/likely.hpp"
#include "utils/routing_id.hpp"
#include <algorithm>
#include <cstring>
#include <limits>

namespace
{
// STREAM echo and proxy traffic is often dominated by small payloads. A large
// mandatory batch floor improves large-frame throughput, but it also adds copy
// and queuing cost on 64B-class traffic. Keep the initial batch modest and let
// the ASIO stream encoder grow dynamically when the socket sustains larger
// bursts.
const int stream_batch_size_min = zlink::stream_batch_policy::minimum_send_batch_size ();

// Keep a small read headroom so framed application protocols are less likely
// to split at the exact payload boundary.
const int stream_batch_read_headroom = zlink::stream_batch_policy::read_headroom_bytes ();

uint32_t claim_next_routing_id (std::atomic<uint32_t> &next_)
{
    while (true) {
        const uint32_t candidate = next_.fetch_add (1, std::memory_order_relaxed);
        if (candidate != 0)
            return candidate;
    }
}

void close_local_msg (zlink::msg_t *msg_)
{
    if (!msg_ || !msg_->check ())
        return;

    // Stack-local packet parts do not return to the decoder for reuse. Close
    // their current ownership state without initializing an object that is
    // about to leave scope.
    const int close_rc = msg_->close ();
    errno_assert (close_rc == 0);
}

int write_stream_message (zlink::pipe_t *pipe_, zlink::msg_t *msg_,
                          zlink::pipe_message_admission_t *admission_out_)
{
    zlink::pipe_message_admission_t admission =
      zlink::pipe_message_admission_invalid;
    const bool written =
      pipe_->write_single_message_and_flush_no_recursive_hwm_check (msg_, &admission);
    if (admission_out_)
        *admission_out_ = admission;
    if (written)
        return 0;
    if (admission != zlink::pipe_message_admission_too_large)
        errno = EAGAIN;
    return -1;
}

int append_packet_fragment (zlink::msg_t &backing_,
                            size_t used_,
                            size_t limit_,
                            const unsigned char *data_,
                            size_t size_,
                            bool coalesced_)
{
    const size_t required = used_ + size_;
    const size_t capacity = backing_.size ();
    if (required > capacity) {
        // Grow by at most half the existing capacity, capped at the validated
        // part size. Completion then transfers the exact size without a copy.
        const size_t growth = std::min (capacity / 2, limit_ - capacity);
        const size_t next_capacity = std::max (required, capacity + growth);
#ifdef ZLINK_BUILD_TESTS
        if (coalesced_ && zlink::test_consume_stream_packet_allocation_failpoint (
                            zlink::stream_packet_allocation_backing)) {
            errno = ENOMEM;
            return -1;
        }
#else
        LIBZLINK_UNUSED (coalesced_);
#endif
        zlink::msg_t expanded;
        if (expanded.init_size (next_capacity) != 0)
            return -1;
        if (used_ != 0)
            memcpy (expanded.data (), backing_.data (), used_);
        const int rc = backing_.move (expanded);
        errno_assert (rc == 0);
    }
    memcpy (static_cast<unsigned char *> (backing_.data ()) + used_, data_, size_);
    return 0;
}

bool stream_exact_target_identity (const zlink::pipe_t *pipe_,
                                   uint64_t *pair_id_out_,
                                   uint64_t *pair_generation_out_)
{
    if (!pipe_ || !pair_id_out_ || !pair_generation_out_)
        return false;

    uint64_t pair_id = pipe_->get_transport_pair_id ();
    uint64_t pair_generation = pipe_->get_transport_pair_generation ();
    // Raw STREAM peers have one application lane rather than the negotiated
    // DEALER/ROUTER pair. A live connection id is their non-reusable exact
    // transport identity; generation one is sufficient because the id itself
    // changes on replacement.
    if (pair_id == 0) {
        pair_id = pipe_->get_transport_connection_id ();
        pair_generation = pair_id == 0 ? 0 : 1;
    }
    if (pair_id == 0 || pair_generation == 0)
        return false;
    *pair_id_out_ = pair_id;
    *pair_generation_out_ = pair_generation;
    return true;
}

}

zlink::stream_t::packet_record_t::packet_record_t () :
    source_rid (0), accounted_bytes (0)
{
    const int header_rc = header.init ();
    errno_assert (header_rc == 0);
    const int body_rc = body.init ();
    errno_assert (body_rc == 0);
}

zlink::stream_t::packet_record_t::~packet_record_t ()
{
    if (header.check ()) {
        const int header_rc = header.close ();
        errno_assert (header_rc == 0);
    }
    if (body.check ()) {
        const int body_rc = body.close ();
        errno_assert (body_rc == 0);
    }
}

zlink::stream_t::stream_t (class ctx_t *parent_, uint32_t tid_, int sid_) :
    routing_socket_base_t (parent_, tid_, sid_),
    _packet_receive_accounted_bytes (0),
    _packet_pending_input_offset (0),
    _packet_pending_input_pipe (NULL),
    _packet_pending_input_rid (0),
    _packet_pending_input_valid (false),
    _packet_recv_rid (0),
    _packet_recv_body_ready (false),
    _current_out (NULL),
    _more_out (false),
    _next_integral_routing_id (1)
{
    options.type = ZLINK_CORE_SOCKET_STREAM;
    options.backlog = 65536;

    const int stream_batch_size = stream_batch_size_min;
    const int stream_read_batch_size = zlink::stream_batch_policy::apply_read_headroom (
      stream_batch_size, stream_batch_read_headroom);
    options.in_batch_size = stream_read_batch_size;
    options.out_batch_size = stream_batch_size;

    _packet_pending_input.init ();
    _packet_recv_body.init ();
}

zlink::stream_t::~stream_t ()
{
    // Route snapshot entries own their pipe lifetime references. Drop any
    // residual snapshots before the socket starts destroying its members.
    std::vector<route_snapshot_t> retired_snapshots;
    {
        std::lock_guard<std::mutex> publication_lock (
          _route_publication_mutex);
        for (size_t i = 0; i < route_shard_count; ++i) {
            route_shard_t &shard = _route_shards[i];
            retired_snapshots.push_back (shard.snapshot);
            shard.snapshot.reset ();
        }
    }
    retired_snapshots.clear ();

    clear_packet_receive_queue ();
    if (_packet_pending_input.check ())
        _packet_pending_input.close ();
    if (_packet_recv_body.check ())
        _packet_recv_body.close ();
}

zlink::stream_t::route_shard_t &zlink::stream_t::route_shard_for (uint32_t routing_id_)
{
    zlink_assert (
      lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());
    return _route_shards[routing_id_ % route_shard_count];
}

void zlink::stream_t::route_pipe_release_t::operator() (pipe_t *pipe_) const
{
    zlink_assert (pipe_);
    pipe_->release_lifetime_ref ();
}

zlink::pipe_t *zlink::stream_t::find_route (const route_shard_t &shard_,
                                            uint32_t routing_id_)
{
    const route_shard_t::routes_t::const_iterator it =
      shard_.snapshot->find (routing_id_);
    if (it == shard_.snapshot->end () || it->second->stream_route_closed ())
        return NULL;
    return it->second.get ();
}

bool zlink::stream_t::publish_route_locked (uint32_t routing_id_,
                                            pipe_t *pipe_)
{
    zlink_assert (routing_id_ != 0);
    zlink_assert (pipe_);
    if (pipe_->stream_route_closed ())
        return false;

    route_shard_t &shard = route_shard_for (routing_id_);
    const route_snapshot_t current_snapshot = shard.snapshot;
    const route_shard_t::routes_t::const_iterator route =
      current_snapshot->find (routing_id_);
    if (route != current_snapshot->end ())
        return route->second.get () == pipe_;
    if (!pipe_->retain_lifetime_ref ())
        return false;

    const route_shard_t::route_ref_t route_ref (
      pipe_, route_pipe_release_t ());
    std::shared_ptr<route_shard_t::routes_t> next_snapshot (
      new route_shard_t::routes_t (*current_snapshot));
    next_snapshot->insert (std::make_pair (routing_id_, route_ref));
    shard.snapshot = next_snapshot;
    return true;
}

void zlink::stream_t::unpublish_routes_for_pipe_locked (
  pipe_t *pipe_, std::vector<route_snapshot_t> *retired_snapshots_)
{
    zlink_assert (pipe_);
    zlink_assert (retired_snapshots_);
    for (size_t shard_index = 0; shard_index < route_shard_count;
         ++shard_index) {
        route_shard_t &shard = _route_shards[shard_index];
        const route_snapshot_t current_snapshot = shard.snapshot;
        bool found = false;
        for (route_shard_t::routes_t::const_iterator route =
               current_snapshot->begin ();
             route != current_snapshot->end (); ++route) {
            if (route->second.get () == pipe_) {
                found = true;
                break;
            }
        }
        if (!found)
            continue;

        std::shared_ptr<route_shard_t::routes_t> next_snapshot (
          new route_shard_t::routes_t (*current_snapshot));
        for (route_shard_t::routes_t::iterator route = next_snapshot->begin ();
             route != next_snapshot->end ();) {
            if (route->second.get () == pipe_)
                route = next_snapshot->erase (route);
            else
                ++route;
        }
        retired_snapshots_->push_back (current_snapshot);
        shard.snapshot = next_snapshot;
    }
}

void zlink::stream_t::xattach_pipe (pipe_t *pipe_, bool subscribe_to_all_, bool locally_initiated_)
{
    LIBZLINK_UNUSED (subscribe_to_all_);
    zlink_assert (pipe_);
    zlink_assert (
      lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());

    if (!identify_peer (pipe_, locally_initiated_))
        return;
    _fq.attach (pipe_);
    maybe_emit_connect_event (pipe_);
    if (options.stream_notify)
        queue_stream_notify (pipe_->get_server_socket_routing_id ());
}

bool zlink::stream_t::xreports_pipe_ready () const
{
    // STREAM publishes its ready edge after registering the route's public RID.
    return false;
}

void zlink::stream_t::xpipe_terminated (pipe_t *pipe_)
{
    zlink_assert (pipe_);
    zlink_assert (
      lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());
    const uint32_t server_routing_id = pipe_->get_server_socket_routing_id ();

    pipe_->close_stream_route ();
    pipe_->stream_packet_state ().reset ();
    //  The engine may still be tearing down on its io thread; no later
    //  submit may queue a slot for this connection.
    if (pipe_->engine_unreliable_outbox)
        pipe_->engine_unreliable_outbox->close ();

    std::vector<route_snapshot_t> retired_snapshots;
    {
        std::lock_guard<std::recursive_mutex> api_lock (_api_mutex);
        if (options.stream_notify)
            queue_stream_notify (server_routing_id);
        if (pipe_ == _current_out)
            _current_out = NULL;
        if (_packet_pending_input_valid
            && _packet_pending_input_pipe == pipe_)
            clear_pending_packet_input ();

        // A connection may briefly have a provisional alias before its attach
        // command publishes the canonical ID. Remove every route owned
        // by this endpoint in the same publication order used by insertion.
        {
            std::lock_guard<std::mutex> publication_lock (
              _route_publication_mutex);
            unpublish_routes_for_pipe_locked (pipe_, &retired_snapshots);
        }

        erase_out_pipe (pipe_);
        _fq.pipe_terminated (pipe_);
    }
    zlink_routing_id_t rid = {};
    rid.size = sizeof (server_routing_id);
    put_uint32 (rid.data, server_routing_id);
    fail_blocking_send_waits_for_logical_target (&rid,
                                                 ZLINK_SEND_NOT_CONNECTED);

}

int zlink::stream_t::xterm_peer_rid (const zlink_routing_id_t *peer_rid_,
                                     pipe_t **target_out_,
                                     bool *delay_out_)
{
    if (!peer_rid_ || peer_rid_->size != sizeof (uint32_t) || !target_out_
        || !delay_out_) {
        errno = EINVAL;
        return -1;
    }
    *target_out_ = NULL;
    *delay_out_ = false;

    const uint32_t routing_id = get_uint32 (peer_rid_->data);
    fail_blocking_send_waits_for_logical_target (peer_rid_,
                                                 ZLINK_SEND_NOT_FOUND);
    route_shard_t &shard = route_shard_for (routing_id);
    bool terminated = false;
    {
        pipe_t *const route_pipe = find_route (shard, routing_id);
        if (route_pipe) {
            // STREAM close must preserve frames that were accepted before
            // the disconnect request. The peer receives the pipe delimiter
            // only after those frames, which enables protocol-level closing
            // notifications without a timing workaround.
            terminated = route_pipe->retain_lifetime_ref ();
            if (terminated) {
                *target_out_ = route_pipe;
                *delay_out_ = true;
            }
        }
    }
    if (terminated)
        return 0;

    return prepare_out_pipe_termination_by_routing_id (peer_rid_,
                                                        target_out_);
}

bool zlink::stream_t::packet_queue_at_limit () const
{
    return options.rcvhwm != 0
           && _packet_receive_accounted_bytes >= options.rcvhwm;
}

int zlink::stream_t::enqueue_packet (uint32_t source_rid_,
                                     msg_t *header_,
                                     msg_t *body_)
{
    if (!header_ || !body_) {
        errno = EFAULT;
        return -1;
    }

    const uint64_t header_charge = pipe_t::frame_accounted_bytes (header_);
    const uint64_t body_charge = pipe_t::frame_accounted_bytes (body_);
    const uint64_t charge =
      header_charge == UINT64_MAX || body_charge == UINT64_MAX
          || UINT64_MAX - header_charge < body_charge
        ? UINT64_MAX
        : header_charge + body_charge;

    try {
        _packet_receive_queue.emplace_back ();
    } catch (const std::bad_alloc &) {
        errno = ENOMEM;
        return -1;
    }

    packet_record_t &record = _packet_receive_queue.back ();
    record.source_rid = source_rid_;
    record.accounted_bytes = charge;
    const int header_move_rc = record.header.move (*header_);
    errno_assert (header_move_rc == 0);
    const int body_move_rc = record.body.move (*body_);
    errno_assert (body_move_rc == 0);
    _packet_receive_accounted_bytes =
      _packet_receive_accounted_bytes == UINT64_MAX || charge == UINT64_MAX
          || UINT64_MAX - _packet_receive_accounted_bytes < charge
        ? UINT64_MAX
        : _packet_receive_accounted_bytes + charge;
    return 0;
}

int zlink::stream_t::decode_packet_bytes (uint32_t source_rid_,
                                          msg_t *raw_,
                                          pipe_t *source_pipe_,
                                          size_t start_offset_,
                                          size_t *next_offset_out_)
{
    if (!raw_ || !source_pipe_ || !next_offset_out_ || start_offset_ > raw_->size ()) {
        errno = EFAULT;
        return -1;
    }

    pipe_t::stream_packet_state_t &state = source_pipe_->stream_packet_state ();
    const unsigned char *payload = static_cast<const unsigned char *> (raw_->data ());
    const size_t payload_size = raw_->size ();
    size_t offset = start_offset_;
    *next_offset_out_ = start_offset_;
#if defined(ZLINK_HAVE_UDP) || defined(ZLINK_WITH_QUIC_SERVER)
    const auto udp_info = raw_->stream_udp_message_info ();
    if (udp_info.unreliable && (state.stage != pipe_t::stream_packet_state_t::prefix_stage
                                || state.prefix_used != 0)) {
        *next_offset_out_ = payload_size;
        return 0;
    }
#endif

    const auto packet_total_size = [&] (size_t header_size_, size_t body_size_,
                                        size_t *total_size_) {
        if (header_size_ > std::numeric_limits<size_t>::max () - body_size_)
            return false;
        const size_t total_size = header_size_ + body_size_;
        const uint64_t limit = options.maxmsgsize > 0
                                 ? static_cast<uint64_t> (options.maxmsgsize)
                                 : 0;
        if (limit != 0
            && (static_cast<uint64_t> (header_size_) > limit
                || static_cast<uint64_t> (body_size_) > limit
                || static_cast<uint64_t> (total_size) > limit))
            return false;
        *total_size_ = total_size;
        return true;
    };
    const auto fail_packet = [&] (int failure_errno_) {
        state.reset ();
        const auto &endpoint = source_pipe_->get_endpoint_pair ();
        if (source_pipe_->try_claim_transport_disconnected_event (endpoint.connection_id)) {
            unsigned char source_rid_bytes[sizeof (source_rid_)];
            put_uint32 (source_rid_bytes, source_rid_);
            event_disconnected (endpoint, ZLINK_DISCONNECT_REASON_TRANSPORT_ERROR,
                                source_rid_bytes, sizeof (source_rid_bytes));
        }
        source_pipe_->terminate (false);
        _fq.deactivate (source_pipe_);
        errno = failure_errno_;
        return -1;
    };
    const auto enqueue_parts = [&] (msg_t *header_, msg_t *body_) {
        if (enqueue_packet (source_rid_, header_, body_) != 0) {
            const int saved_errno = errno;
            close_local_msg (header_);
            close_local_msg (body_);
            return fail_packet (saved_errno);
        }
        close_local_msg (header_);
        close_local_msg (body_);
        return 0;
    };
    const auto enqueue_completed_state = [&] () {
        msg_t header_out;
        msg_t body_out;
        const int header_init_rc = header_out.init ();
        errno_assert (header_init_rc == 0);
        const int body_init_rc = body_out.init ();
        errno_assert (body_init_rc == 0);

        if (state.storage == pipe_t::stream_packet_state_t::coalesced_storage) {
            const int header_view_rc =
              header_out.init_view (state.header, 0, state.header_size);
            int body_view_rc = 0;
            if (header_view_rc == 0) {
#ifdef ZLINK_BUILD_TESTS
                if (test_consume_stream_packet_allocation_failpoint (
                      stream_packet_allocation_body_view)) {
                    errno = ENOMEM;
                    body_view_rc = -1;
                } else
#endif
                    body_view_rc = body_out.init_view (
                      state.header, state.header_size, state.body_size);
            }
            if (header_view_rc != 0 || body_view_rc != 0) {
                const int saved_errno = errno;
                close_local_msg (&header_out);
                close_local_msg (&body_out);
                return fail_packet (saved_errno);
            }
        } else {
            const int header_move_rc = header_out.move (state.header);
            errno_assert (header_move_rc == 0);
            const int body_move_rc = body_out.move (state.body);
            errno_assert (body_move_rc == 0);
        }

        state.reset ();
        return enqueue_parts (&header_out, &body_out);
    };

    while (offset < payload_size) {
        if (state.stage == pipe_t::stream_packet_state_t::prefix_stage
            && state.prefix_used == 0) {
            const size_t available = payload_size - offset;
            if (available >= sizeof (state.prefix)) {
                const size_t header_size =
                  static_cast<size_t> (get_uint16 (payload + offset));
                const size_t body_size =
                  static_cast<size_t> (get_uint32 (payload + offset + 2));
                size_t packet_size = 0;
                if (!packet_total_size (header_size, body_size, &packet_size))
                    return fail_packet (EMSGSIZE);
                LIBZLINK_UNUSED (packet_size);

                const size_t after_prefix = available - sizeof (state.prefix);
                if (header_size <= after_prefix) {
                    const size_t after_header = after_prefix - header_size;
                    if (body_size <= after_header) {
                        msg_t header_out;
                        msg_t body_out;
                        const int body_init_rc = body_out.init ();
                        errno_assert (body_init_rc == 0);
                        const size_t header_offset = offset + sizeof (state.prefix);
                        const size_t body_offset = header_offset + header_size;
                        int header_part_rc = 0;
                        if (header_size <= msg_t::max_vsm_size) {
                            header_part_rc = header_out.init_buffer (
                              payload + header_offset, header_size);
                        } else {
                            const int header_init_rc = header_out.init ();
                            errno_assert (header_init_rc == 0);
                            header_part_rc =
                              header_out.init_view (*raw_, header_offset, header_size);
                        }
                        if (header_part_rc != 0
                            || body_out.init_view (*raw_, body_offset, body_size) != 0) {
                            const int saved_errno = errno;
                            close_local_msg (&header_out);
                            close_local_msg (&body_out);
                            return fail_packet (saved_errno);
                        }

#if defined(ZLINK_HAVE_UDP) || defined(ZLINK_WITH_QUIC_SERVER)
                        if (udp_info.unreliable)
                            header_out.set_stream_udp_message_info (udp_info);
#endif
                        offset = body_offset + body_size;
                        if (enqueue_parts (&header_out, &body_out) != 0)
                            return -1;
                        if (packet_queue_at_limit ())
                            break;
                        continue;
                    }
                }
            }
        }

        if (state.stage == pipe_t::stream_packet_state_t::prefix_stage) {
            const size_t remaining_prefix = sizeof (state.prefix) - state.prefix_used;
            const size_t to_copy =
              payload_size - offset < remaining_prefix ? payload_size - offset
                                                       : remaining_prefix;
            if (to_copy > 0) {
                memcpy (state.prefix + state.prefix_used, payload + offset, to_copy);
                state.prefix_used += to_copy;
                offset += to_copy;
            }
            if (state.prefix_used < sizeof (state.prefix))
                continue;

            state.header_size = static_cast<size_t> (get_uint16 (state.prefix));
            state.body_size = static_cast<size_t> (get_uint32 (state.prefix + 2));
            size_t packet_size = 0;
            if (!packet_total_size (state.header_size, state.body_size, &packet_size))
                return fail_packet (EMSGSIZE);

            if (state.header_size > msg_t::max_vsm_size
                && state.body_size > msg_t::max_vsm_size)
                state.storage = pipe_t::stream_packet_state_t::coalesced_storage;

            state.header_used = 0;
            state.body_used = 0;
            state.stage = pipe_t::stream_packet_state_t::header_stage;
            if (state.header_size == 0)
                state.stage = pipe_t::stream_packet_state_t::body_stage;
            if (state.header_size == 0 && state.body_size == 0) {
                if (enqueue_completed_state () != 0)
                    return -1;
                if (packet_queue_at_limit ())
                    break;
                continue;
            }
        }

        const bool coalesced =
          state.storage == pipe_t::stream_packet_state_t::coalesced_storage;
        const size_t header_backing_limit =
          coalesced ? state.header_size + state.body_size : state.header_size;

        if (state.stage == pipe_t::stream_packet_state_t::header_stage) {
            const size_t remaining_header = state.header_size - state.header_used;
            const size_t to_copy =
              payload_size - offset < remaining_header ? payload_size - offset
                                                       : remaining_header;
            if (to_copy > 0) {
                if (append_packet_fragment (state.header, state.header_used,
                                            header_backing_limit, payload + offset,
                                            to_copy, coalesced) != 0)
                    return fail_packet (errno);
                state.header_used += to_copy;
                offset += to_copy;
            }
            if (state.header_used < state.header_size)
                continue;
            state.stage = pipe_t::stream_packet_state_t::body_stage;
        }

        if (state.stage == pipe_t::stream_packet_state_t::body_stage) {
            const size_t remaining_body = state.body_size - state.body_used;
            const size_t to_copy =
              payload_size - offset < remaining_body ? payload_size - offset
                                                     : remaining_body;
            if (to_copy > 0) {
                msg_t &backing = coalesced ? state.header : state.body;
                const size_t used = state.body_used + (coalesced ? state.header_size : 0);
                const size_t limit = coalesced ? header_backing_limit : state.body_size;
                if (append_packet_fragment (backing, used, limit, payload + offset,
                                            to_copy, coalesced) != 0)
                    return fail_packet (errno);
                state.body_used += to_copy;
                offset += to_copy;
            }
            if (state.body_used < state.body_size)
                continue;
            if (enqueue_completed_state () != 0)
                return -1;
            if (packet_queue_at_limit ())
                break;
        }
    }

    *next_offset_out_ = offset;
    return 0;
}

void zlink::stream_t::clear_pending_packet_input ()
{
    if (_packet_pending_input.check ()) {
        const int close_rc = _packet_pending_input.close ();
        errno_assert (close_rc == 0);
        const int init_rc = _packet_pending_input.init ();
        errno_assert (init_rc == 0);
    }
    _packet_pending_input_offset = 0;
    _packet_pending_input_pipe = NULL;
    _packet_pending_input_valid = false;
    _packet_pending_input_rid = 0;
}

void zlink::stream_t::clear_packet_receive_queue ()
{
    _packet_receive_queue.clear ();
    _packet_receive_accounted_bytes = 0;
}

int zlink::stream_t::pump_packet_receive_queue ()
{
    // Yield partial-packet work to the command owner and the other poller
    // sources. A continuation wakes both public polling and blocking receive;
    // it does not claim POLLIN until decoding produces a complete packet.
    const size_t max_raw_chunks_per_pump = 64;
    size_t raw_chunks = 0;
    while (_packet_receive_queue.empty ()) {
        if (raw_chunks == max_raw_chunks_per_pump) {
            notify_receive_progress ();
            static_cast<mailbox_t *> (get_mailbox ())->signal ();
            return 0;
        }
        ++raw_chunks;
        msg_t raw;
        bool local_raw = false;
        pipe_t *source_pipe = NULL;
        uint32_t source_rid = 0;
        size_t start_offset = 0;

        if (_packet_pending_input_valid) {
            source_pipe = _packet_pending_input_pipe;
            source_rid = _packet_pending_input_rid;
            start_offset = _packet_pending_input_offset;
        } else {
            const int init_rc = raw.init ();
            errno_assert (init_rc == 0);
            local_raw = true;
            if (_fq.recvpipe (&raw, &source_pipe) != 0) {
                const int saved_errno = errno;
                const int close_rc = raw.close ();
                errno_assert (close_rc == 0);
                errno = saved_errno;
                return 0;
            }
            if (!source_pipe) {
                const int close_rc = raw.close ();
                errno_assert (close_rc == 0);
                errno = EAGAIN;
                return 0;
            }
            source_rid = source_pipe->get_server_socket_routing_id ();
            if (source_rid == 0) {
                const int close_rc = raw.close ();
                errno_assert (close_rc == 0);
                source_pipe->terminate (false);
                _fq.deactivate (source_pipe);
                continue;
            }
        }

        msg_t *const input =
          _packet_pending_input_valid ? &_packet_pending_input : &raw;
        size_t next_offset = start_offset;
        const int decode_rc = decode_packet_bytes (
          source_rid, input, source_pipe, start_offset, &next_offset);
        if (decode_rc != 0) {
            if (_packet_pending_input_valid)
                clear_pending_packet_input ();
            if (local_raw) {
                const int saved_errno = errno;
                const int close_rc = raw.close ();
                errno_assert (close_rc == 0);
                errno = saved_errno;
            }
            continue;
        }

        if (next_offset < input->size ()) {
            if (!_packet_pending_input_valid) {
                const int move_rc = _packet_pending_input.move (raw);
                errno_assert (move_rc == 0);
                _packet_pending_input_pipe = source_pipe;
                _packet_pending_input_rid = source_rid;
                _packet_pending_input_valid = true;
            }
            _packet_pending_input_offset = next_offset;
            return 0;
        }

        if (_packet_pending_input_valid)
            clear_pending_packet_input ();
        if (local_raw) {
            const int close_rc = raw.close ();
            errno_assert (close_rc == 0);
        }
    }
    return 0;
}

int zlink::stream_t::xrecv_packet_header (msg_t *header_out_)
{
    if (_packet_recv_body_ready) {
        errno = EBUSY;
        return -1;
    }
    if (_packet_receive_queue.empty ())
        (void) pump_packet_receive_queue ();
    if (_packet_receive_queue.empty ()) {
        errno = EAGAIN;
        return -1;
    }

    packet_record_t &record = _packet_receive_queue.front ();
    const int header_move_rc = header_out_->move (record.header);
    errno_assert (header_move_rc == 0);
    const int body_move_rc = _packet_recv_body.move (record.body);
    errno_assert (body_move_rc == 0);
    _packet_recv_rid = record.source_rid;
    _packet_recv_body_ready = true;
    _packet_receive_accounted_bytes =
      record.accounted_bytes >= _packet_receive_accounted_bytes
        ? 0
        : _packet_receive_accounted_bytes - record.accounted_bytes;
    _packet_receive_queue.pop_front ();

    // Both receive and POLLIN refill an empty queue, including a retained raw
    // chunk. Let those demand points own decoding; refilling after every pop
    // repeats pipe probes while complete packets are still queued.
    return 0;
}

int zlink::stream_t::recv_packet (zlink_routing_id_t *source_rid_out_,
                                  msg_t *header_out_,
                                  msg_t *body_out_,
                                  int flags_)
{
    if (options.stream_recv_mode != ZLINK_STREAM_RECV_MODE_PACKET) {
        errno = ENOTSUP;
        return -1;
    }
    if (!source_rid_out_ || !header_out_ || !body_out_) {
        errno = EFAULT;
        return -1;
    }

    socket_receive_record_scope_t record_scope;
    const int recv_rc = socket_base_t::recv_pipe (
      header_out_, NULL, flags_, false, &record_scope);
    if (recv_rc != 0)
        return -1;
    if (!_packet_recv_body_ready) {
        errno = EIO;
        return -1;
    }

    const int body_move_rc = body_out_->move (_packet_recv_body);
    errno_assert (body_move_rc == 0);
    memset (source_rid_out_, 0, sizeof (*source_rid_out_));
    source_rid_out_->size = sizeof (_packet_recv_rid);
    put_uint32 (source_rid_out_->data, _packet_recv_rid);
    _packet_recv_body_ready = false;
    _packet_recv_rid = 0;
    return 0;
}

void zlink::stream_t::xread_activated (pipe_t *pipe_)
{
    _fq.activated (pipe_);
}

int zlink::stream_t::xsend (
  msg_t *msg_, pipe_message_admission_t *admission_out_,
  pipe_write_mode_t write_mode_)
{
    LIBZLINK_UNUSED (write_mode_);
    if (admission_out_)
        *admission_out_ = pipe_message_admission_invalid;
    if (!_more_out && !(msg_->flags () & msg_t::more) && msg_->get_routing_id () != 0) {
        const uint32_t routing_id = msg_->get_routing_id ();
        route_shard_t &shard = route_shard_for (routing_id);

        pipe_t *const out = find_route (shard, routing_id);
        if (!out) {
            errno = EHOSTUNREACH;
            return -1;
        }

        if (msg_->size () == 0) {
            out->terminate (false);
        } else if (write_stream_message (out, msg_, admission_out_) != 0) {
            return -1;
        }

        const int init_rc = msg_->init ();
        errno_assert (init_rc == 0);
        if (admission_out_)
            *admission_out_ = pipe_message_admission_ready;
        return 0;
    }

    std::lock_guard<std::recursive_mutex> lk (_api_mutex);

    if (!_more_out) {
        zlink_assert (!_current_out);

        if (msg_->flags () & msg_t::more) {
            if (msg_->size () != 4) {
                errno = EINVAL;
                return -1;
            }

            const uint32_t routing_id = get_uint32 (static_cast<unsigned char *> (msg_->data ()));
            route_shard_t &shard = route_shard_for (routing_id);
            pipe_t *const route_pipe = find_route (shard, routing_id);
            if (!route_pipe) {
                errno = EHOSTUNREACH;
                return -1;
            }

            _current_out = route_pipe;
            const pipe_message_admission_t write_admission =
              _current_out->check_write_admission ();
            if (write_admission != pipe_message_admission_ready) {
                if (admission_out_)
                    *admission_out_ = write_admission;
                _current_out = NULL;
                errno = EAGAIN;
                return -1;
            }
        }

        _more_out = true;

        int rc = msg_->close ();
        errno_assert (rc == 0);
        rc = msg_->init ();
        errno_assert (rc == 0);
        if (admission_out_)
            *admission_out_ = pipe_message_admission_ready;
        return 0;
    }

    msg_->reset_flags (msg_t::more);
    _more_out = false;

    if (_current_out) {
        if (msg_->size () == 0) {
            _current_out->terminate (false);
            int rc = msg_->close ();
            errno_assert (rc == 0);
            rc = msg_->init ();
            errno_assert (rc == 0);
            _current_out = NULL;
            if (admission_out_)
                *admission_out_ = pipe_message_admission_ready;
            return 0;
        }

        if (write_stream_message (_current_out, msg_, admission_out_) != 0) {
            const int error = errno;
            _current_out = NULL;
            const int rc = msg_->close ();
            errno_assert (rc == 0);
            errno = error;
            return -1;
        }
        _current_out = NULL;
    } else {
        const int rc = msg_->close ();
        errno_assert (rc == 0);
    }

    const int rc = msg_->init ();
    errno_assert (rc == 0);
    if (admission_out_)
        *admission_out_ = pipe_message_admission_ready;
    return 0;
}

int zlink::stream_t::xsend_routed (
  const zlink_routing_id_t *target_rid_, msg_t *msg_,
  uint64_t *connection_id_out_, uint64_t expected_connection_id_,
  pipe_t **pipe_out_, uint64_t expected_transport_pair_id_,
  uint64_t expected_transport_pair_generation_,
  pipe_message_admission_t *admission_out_,
  pipe_write_observer_fn observer_, void *observer_userdata_,
  routed_send_attempt_identity_t *attempt_identity_out_,
  uint64_t expected_route_incarnation_id_, bool request_only_,
  pipe_write_mode_t write_mode_)
{
    LIBZLINK_UNUSED (write_mode_);
    LIBZLINK_UNUSED (expected_connection_id_);
    LIBZLINK_UNUSED (observer_);
    LIBZLINK_UNUSED (observer_userdata_);
    LIBZLINK_UNUSED (expected_route_incarnation_id_);
    LIBZLINK_UNUSED (request_only_);
    if (connection_id_out_)
        *connection_id_out_ = 0;
    if (pipe_out_)
        *pipe_out_ = NULL;
    if (attempt_identity_out_)
        attempt_identity_out_->reset ();
    if (admission_out_)
        *admission_out_ = pipe_message_admission_invalid;
    if (!target_rid_ || target_rid_->size != sizeof (uint32_t)
        || !msg_ || (msg_->flags () & msg_t::more)) {
        errno = EINVAL;
        return -1;
    }

    const uint32_t routing_id = get_uint32 (target_rid_->data);
    route_shard_t &shard = route_shard_for (routing_id);
    pipe_t *const out = find_route (shard, routing_id);
    if (!out) {
        errno = EHOSTUNREACH;
        return -1;
    }
    uint64_t pair_id = 0;
    uint64_t pair_generation = 0;
    const bool exact_pair_requested = expected_transport_pair_id_ != 0
                                      || expected_transport_pair_generation_ != 0;
    if (!stream_exact_target_identity (out, &pair_id, &pair_generation)
        || (exact_pair_requested
            && (expected_transport_pair_id_ == 0
                || expected_transport_pair_generation_ == 0
                || pair_id != expected_transport_pair_id_
                || pair_generation
                     != expected_transport_pair_generation_))) {
        errno = EHOSTUNREACH;
        return -1;
    }
    if (attempt_identity_out_) {
        attempt_identity_out_->transport_pair_id = pair_id;
        attempt_identity_out_->transport_pair_generation = pair_generation;
        attempt_identity_out_->transport_connection_id =
          out->get_transport_connection_id ();
    }
    if (msg_->size () == 0) {
        out->terminate (false);
    } else if (write_stream_message (out, msg_, admission_out_) != 0) {
        return -1;
    }
    const int init_rc = msg_->init ();
    errno_assert (init_rc == 0);
    if (pipe_out_)
        *pipe_out_ = out;
    if (admission_out_)
        *admission_out_ = pipe_message_admission_ready;
    return 0;
}

int zlink::stream_t::xselect_routed_submit_target (
  const zlink_routing_id_t *router_rid_or_null_,
  zlink_routed_submit_target_t *target_out_)
{
    if (!valid_routing_id (router_rid_or_null_) || !target_out_
        || router_rid_or_null_->size != sizeof (uint32_t)) {
        errno = EINVAL;
        return -1;
    }
    const uint32_t routing_id = get_uint32 (router_rid_or_null_->data);
    route_shard_t &shard = route_shard_for (routing_id);
    pipe_t *const route_pipe = find_route (shard, routing_id);
    if (!route_pipe) {
        errno = EHOSTUNREACH;
        return -1;
    }
    copy_routing_id_from_bytes (router_rid_or_null_->data,
                                router_rid_or_null_->size,
                                &target_out_->peer_rid);
    if (!stream_exact_target_identity (
          route_pipe, &target_out_->transport_pair_id,
          &target_out_->transport_pair_generation)) {
        errno = EHOSTUNREACH;
        return -1;
    }
    return 0;
}

int zlink::stream_t::xrecv (msg_t *msg_)
{
    if (options.stream_recv_mode == ZLINK_STREAM_RECV_MODE_PACKET)
        return xrecv_packet_header (msg_);
    errno = ENOTSUP;
    return -1;
}

int zlink::stream_t::xrecv_routed (
  msg_t *msg_, zlink_routing_id_t *source_rid_out_,
  uint64_t *connection_id_out_, pipe_t **source_pipe_out_,
  pipe_t::read_admission_fn *admission_, void *admission_userdata_,
  uint64_t *route_binding_token_out_)
{
    LIBZLINK_UNUSED (route_binding_token_out_);
    if (options.stream_recv_mode != ZLINK_STREAM_RECV_MODE_RAW) {
        errno = ENOTSUP;
        return -1;
    }

    if (!_stream_notify_routing_ids.empty ()) {
        const uint32_t routing_id = _stream_notify_routing_ids.front ();
        _stream_notify_routing_ids.pop_front ();

        const int close_rc = msg_->close ();
        errno_assert (close_rc == 0);
        const int init_rc = msg_->init ();
        errno_assert (init_rc == 0);
        if (source_rid_out_) {
            source_rid_out_->size = sizeof (routing_id);
            put_uint32 (source_rid_out_->data, routing_id);
        }
        return 0;
    }

    pipe_t *pipe = NULL;
    const int rc = admission_
                     ? _fq.recvpipe_with_record_admission (
                         msg_, &pipe, admission_, admission_userdata_)
                     : _fq.recvpipe (msg_, &pipe);
    if (rc != 0)
        return -1;

    zlink_assert (pipe != NULL);

    // RAW exposes byte chunks, including when an inproc peer uses multipart.
    // FQ has already retained the source's internal continuation state.
    msg_->reset_flags (msg_t::more);
    const blob_t &routing_id = pipe->get_routing_id ();
    copy_routing_id_from_bytes (routing_id.data (), routing_id.size (),
                                source_rid_out_);
    if (connection_id_out_)
        *connection_id_out_ = pipe->get_transport_connection_id ();
    if (source_pipe_out_)
        *source_pipe_out_ = pipe;
    return 0;
}

bool zlink::stream_t::xhas_in ()
{
    if (options.stream_recv_mode == ZLINK_STREAM_RECV_MODE_PACKET) {
        if (_packet_receive_queue.empty ())
            (void) pump_packet_receive_queue ();
        return !_packet_receive_queue.empty ();
    }
    if (options.stream_recv_mode != ZLINK_STREAM_RECV_MODE_RAW)
        return false;
    return !_stream_notify_routing_ids.empty () || _fq.has_in ();
}

bool zlink::stream_t::xhas_out ()
{
    return true;
}

bool zlink::stream_t::xsend_writable_target_ready (
  const zlink_routing_id_t *target_rid_or_null_)
{
    uint32_t routing_id = 0;
    if (!target_rid_or_null_ || target_rid_or_null_->size != 4)
        return false;
    routing_id = get_uint32 (target_rid_or_null_->data);

    route_shard_t &shard = route_shard_for (routing_id);
    pipe_t *const route_pipe = find_route (shard, routing_id);
    if (!route_pipe || !route_pipe->is_lifecycle_active ())
        return false;
    uint64_t pair_id = 0;
    uint64_t pair_generation = 0;
    if (!stream_exact_target_identity (route_pipe, &pair_id,
                                       &pair_generation))
        return false;
    return route_pipe->check_write_admission ()
           == pipe_message_admission_ready;
}

bool zlink::stream_t::xsend_writable_target_known (
  const zlink_routing_id_t *target_rid_or_null_)
{
    if (!target_rid_or_null_ || target_rid_or_null_->size != 4)
        return false;
    const uint32_t routing_id = get_uint32 (target_rid_or_null_->data);

    route_shard_t &shard = route_shard_for (routing_id);
    pipe_t *const route_pipe = find_route (shard, routing_id);
    return route_pipe && route_pipe->is_lifecycle_active ();
}

bool zlink::stream_t::xsend_writable_target_for_pipe (
  pipe_t *pipe_, zlink_routing_id_t *target_rid_out_)
{
    if (!pipe_ || !target_rid_out_)
        return false;
    const uint32_t routing_id = pipe_->get_server_socket_routing_id ();
    if (routing_id == 0)
        return false;

    route_shard_t &shard = route_shard_for (routing_id);
    if (find_route (shard, routing_id) != pipe_)
        return false;

    memset (target_rid_out_, 0, sizeof (*target_rid_out_));
    target_rid_out_->size = 4;
    put_uint32 (target_rid_out_->data, routing_id);
    return true;
}

int zlink::stream_t::send_unreliable (
  const zlink_routing_id_t *target_, uint8_t channel_, uint16_t generation_,
  uint16_t header_length_, const void *body_, size_t size_)
{
    socket_public_api_scope_t admission (lifecycle_coordinator ());
    if (!admission.acquired ()) {
        errno = EFAULT;
        return -1;
    }
    socket_public_api_lock_scope_t guard (lifecycle_coordinator ());
    if (process_submit_commands () != 0)
        return -1;
    if (!target_ || target_->size != sizeof (uint32_t)) {
        errno = ENOTCONN;
        return -1;
    }
    const uint32_t rid = get_uint32 (target_->data);
    pipe_t *const route = find_route (route_shard_for (rid), rid);
    if (!route || !route->is_lifecycle_active ()) {
        errno = ENOTCONN;
        return -1;
    }
    stream_unreliable_outbox_t *const outbox = route->stream_unreliable_outbox ();
    if (!outbox) {
        errno = ENOTSUP;
        return -1;
    }
    //  Submit and wake inside the owner turn: the route pipe stays valid and
    //  the wake follows the same pipe-command rules as a reliable flush.
    bool wake = false;
    const int rc =
      outbox->submit (channel_, generation_, header_length_, body_, size_, &wake);
    if (wake)
        route->wake_peer_reader ();
    return rc;
}

int zlink::stream_t::xsetsockopt (int option_, const void *optval_, size_t optvallen_)
{
    switch (option_) {
    case ZLINK_INTERNAL_OPT_STREAM_UDP_PRIVATE_KEY:
    case ZLINK_INTERNAL_OPT_STREAM_UDP_PREVIOUS_PRIVATE_KEY:
    case ZLINK_INTERNAL_OPT_STREAM_UDP_PROTOCOL_ID:
    case ZLINK_INTERNAL_OPT_STREAM_UDP_PUBLIC_ADDRESS:
        if (socket_has_endpoint_history ()) {
            errno = EBUSY;
            return -1;
        }
        return options.setsockopt (option_, optval_, optvallen_);
    default:
        break;
    }
    if (option_ == ZLINK_INTERNAL_OPT_STREAM_NOTIFY
        || option_ == ZLINK_INTERNAL_OPT_STREAM_RECV_MODE
#ifdef ZLINK_WITH_QUIC_SERVER
        || option_ == ZLINK_INTERNAL_OPT_STREAM_UDP_MAX_CONNECTIONS
#endif
    ) {
        if (socket_has_endpoint_history ()) {
            errno = EBUSY;
            return -1;
        }
#ifdef ZLINK_WITH_QUIC_SERVER
        if (option_ == ZLINK_INTERNAL_OPT_STREAM_UDP_MAX_CONNECTIONS)
            return options.setsockopt (option_, optval_, optvallen_);
#endif

        if (option_ == ZLINK_INTERNAL_OPT_STREAM_NOTIFY) {
            if (!optval_ || optvallen_ != sizeof (int)) {
                errno = EINVAL;
                return -1;
            }
            int value = 0;
            memcpy (&value, optval_, sizeof (value));
            if (value != 0 && value != 1) {
                errno = EINVAL;
                return -1;
            }
            if (value == 1
                && options.stream_recv_mode == ZLINK_STREAM_RECV_MODE_PACKET) {
                errno = ENOTSUP;
                return -1;
            }
        } else {
            if (!optval_ || optvallen_ != sizeof (zlink_stream_recv_mode_t)) {
                errno = EINVAL;
                return -1;
            }
            zlink_stream_recv_mode_t mode = ZLINK_STREAM_RECV_MODE_UNSPECIFIED;
            memcpy (&mode, optval_, sizeof (mode));
            if (mode != ZLINK_STREAM_RECV_MODE_RAW
                && mode != ZLINK_STREAM_RECV_MODE_PACKET) {
                errno = EINVAL;
                return -1;
            }
            if (mode == ZLINK_STREAM_RECV_MODE_PACKET && options.stream_notify) {
                errno = ENOTSUP;
                return -1;
            }
        }

        const int rc = options.setsockopt (option_, optval_, optvallen_);
        if (rc == 0 && option_ == ZLINK_INTERNAL_OPT_STREAM_RECV_MODE) {
            clear_packet_receive_queue ();
            clear_pending_packet_input ();
        }
        return rc;
    }

    if (option_ == ZLINK_INTERNAL_OPT_CONNECT_ROUTING_ID) {
        LIBZLINK_UNUSED (optval_);
        LIBZLINK_UNUSED (optvallen_);
        errno = EOPNOTSUPP;
        return -1;
    }

    return routing_socket_base_t::xsetsockopt (option_, optval_, optvallen_);
}

std::recursive_mutex *zlink::stream_t::api_sync_mutex ()
{
    return &_api_mutex;
}

bool zlink::stream_t::identify_peer (pipe_t *pipe_, bool locally_initiated_)
{
    zlink_assert (
      lifecycle_coordinator ().public_api_sync_owned_by_current_thread ());
    blob_t routing_id;
    pipe_t *peer = NULL;
    uint32_t routing_id_value = 0;
    bool published = false;
    {
        scoped_lock_t transport_gate (pipe_->transport_sync ());
        if (pipe_->stream_route_closed ())
            return false;
        peer = pipe_->retain_peer_snapshot ();
        if (!peer)
            return false;

        {
            // Identity assignment and route installation are one cold-path
            // publication transaction. The shared transport ID becomes visible
            // only after the route owns a lifetime reference.
            std::lock_guard<std::mutex> publication_lock (
              _route_publication_mutex);
            routing_id_value = pipe_->get_server_socket_routing_id ();
            if (routing_id_value == 0)
                routing_id_value = claim_next_routing_id (
                  _next_integral_routing_id);

            unsigned char buf[4];
            put_uint32 (buf, routing_id_value);
            routing_id.set (buf, sizeof buf);

            published = publish_route_locked (routing_id_value, pipe_);
            if (published) {
                pipe_->set_router_socket_routing_id (routing_id);
                peer->set_router_socket_routing_id (routing_id);
                pipe_->set_server_socket_routing_id (routing_id_value);
            }
        }
    }
    if (peer)
        peer->release_lifetime_ref ();
    if (!published)
        return false;

    if (!has_out_pipe (routing_id))
        add_out_pipe (ZLINK_MOVE (routing_id), pipe_, locally_initiated_);
    return true;
}

void zlink::stream_t::maybe_emit_connect_event (pipe_t *pipe_)
{
    zlink_assert (pipe_);

    const uint32_t resolved_routing_id = pipe_->get_server_socket_routing_id ();
    if (resolved_routing_id == 0)
        return;

    if (!pipe_->mark_stream_connect_event_emitted ())
        return;

    unsigned char routing_id_data[4];
    put_uint32 (routing_id_data, resolved_routing_id);
    event_connection_ready_changed (pipe_->get_endpoint_pair (), routing_id_data,
                                    sizeof (routing_id_data));
}

void zlink::stream_t::queue_stream_notify (uint32_t routing_id_)
{
    if (routing_id_ != 0)
        _stream_notify_routing_ids.push_back (routing_id_);
}

int zlink::stream_t::stream_mark_raw_part_receive ()
{
    if (options.stream_recv_mode != ZLINK_STREAM_RECV_MODE_RAW) {
        errno = ENOTSUP;
        return -1;
    }

    return 0;
}
