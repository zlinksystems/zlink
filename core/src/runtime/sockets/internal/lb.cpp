/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "sockets/internal/lb.hpp"
#include "core/options.hpp"
#include "core/pipe.hpp"
#include "utils/err.hpp"
#include "core/msg.hpp"

#include <algorithm>

bool zlink::lb_t::candidate_less (pipes_t::size_type lhs_,
                                  pipes_t::size_type rhs_) const
{
    //  Peer routing ID is the identifier the spec exposes. An empty routing ID
    //  is the empty byte string and therefore sorts before every non-empty one.
    const blob_t &lhs_routing_id = _pipes[lhs_]->get_routing_id ();
    const blob_t &rhs_routing_id = _pipes[rhs_]->get_routing_id ();
    if (lhs_routing_id < rhs_routing_id)
        return true;
    if (rhs_routing_id < lhs_routing_id)
        return false;

    //  Peers that share a routing ID (including peers without one) are ordered
    //  by the endpoint they were established through.
    const std::string &lhs_endpoint =
      _pipes[lhs_]->get_endpoint_pair ().identifier ();
    const std::string &rhs_endpoint =
      _pipes[rhs_]->get_endpoint_pair ().identifier ();
    if (lhs_endpoint != rhs_endpoint)
        return lhs_endpoint < rhs_endpoint;

    //  Last resort so the order stays total. Candidates that reach this point
    //  are indistinguishable to the application.
    return _entries[lhs_].attach_seq < _entries[rhs_].attach_seq;
}

void zlink::lb_t::swap_pipes (pipes_t::size_type index1_,
                              pipes_t::size_type index2_)
{
    _pipes.swap (index1_, index2_);
    std::swap (_entries[index1_], _entries[index2_]);
}

zlink::lb_t::lb_t () :
    _active (0),
    _current (0),
    _more (false),
    _dropping (false),
    _attach_seq (0),
    _order_dirty (true),
    _weighted_multipart_pipe (NULL)
{
}

zlink::lb_t::~lb_t ()
{
    zlink_assert (_pipes.empty ());
    zlink_assert (_entries.empty ());
}

void zlink::lb_t::attach (pipe_t *pipe_, uint32_t initial_weight_)
{
    const pipes_t::size_type attached_count = _pipes.size () + 1;
    _entries.reserve (attached_count);
    _ordered.reserve (attached_count);
    _select_scratch.reserve (attached_count);
    _request_limited_scratch.reserve (attached_count);
    _pipes.push_back (pipe_);
    pipe_entry_t entry;
    entry.weight = std::min (initial_weight_, max_peer_weight);
    entry.running_value = 0;
    entry.attach_seq = _attach_seq++;
    _entries.push_back (entry);
    mark_selection_dirty ();
    activated (pipe_);
}

void zlink::lb_t::pipe_terminated (pipe_t *pipe_)
{
    //  Terminate only removes a pipe this balancer actually holds. Same
    //  membership rule fq_t/dist_t::pipe_terminated apply: a pipe whose
    //  attach was skipped keeps the default array index (-1), so acting on it
    //  would erase at (size_type)-1, an out-of-bounds write.
    if (!_pipes.contains (pipe_))
        return;

    pipes_t::size_type index = _pipes.index (pipe_);

    //  If we are in the middle of multipart message and current pipe
    //  have disconnected, we have to drop the remainder of the message.
    if (index == _current && _more)
        _dropping = true;
    if (pipe_ == _weighted_multipart_pipe && _more) {
        _dropping = true;
        _weighted_multipart_pipe = NULL;
    }

    //  Remove the pipe from the list; adjust number of active pipes
    //  accordingly.
    if (index < _active) {
        _active--;
        swap_pipes (index, _active);
        index = _active;
        if (_current == _active)
            _current = 0;
        mark_selection_dirty ();
    }
    //  A disconnect drops the running value together with the connection. A
    //  pipe that is only deactivated keeps its value and resumes from it. The
    //  pipes that remain keep theirs so the configured ratio survives.
    _pipes.erase (index);
    _entries[index] = _entries.back ();
    _entries.pop_back ();
    mark_selection_dirty ();
}

void zlink::lb_t::activated (pipe_t *pipe_)
{
    if (!_pipes.contains (pipe_))
        return;

    const pipes_t::size_type index = _pipes.index (pipe_);
    if (_entries[index].weight == 0 || index < _active)
        return;

    //  Move the pipe to the list of active pipes.
    swap_pipes (index, _active);
    _active++;
    mark_selection_dirty ();
}

void zlink::lb_t::set_weight (pipe_t *pipe_, uint32_t weight_)
{
    if (!_pipes.contains (pipe_))
        return;

    //  Internal defence only. The public setters reject out-of-range input
    //  before it reaches this point.
    if (weight_ > max_peer_weight)
        weight_ = max_peer_weight;

    const pipes_t::size_type index = _pipes.index (pipe_);
    if (_entries[index].weight == weight_)
        return;

    _entries[index].weight = weight_;
    mark_selection_dirty ();

    if (weight_ == 0) {
        // Weight is a message-selection policy. An already selected multipart
        // stays pinned to its exact pipe through FINAL; only later messages
        // observe the zero-weight deactivation.
        deactivate_at (index);
        return;
    }

    if (index >= _active && pipe_->check_write ()) {
        swap_pipes (index, _active);
        _active++;
        mark_selection_dirty ();
    }
}

uint32_t zlink::lb_t::weight (pipe_t *pipe_) const
{
    return _pipes.contains (pipe_) ? _entries[_pipes.index (pipe_)].weight : 0;
}

bool zlink::lb_t::has_positive_weight_pipe () const
{
    for (size_t i = 0; i != _entries.size (); ++i) {
        if (_entries[i].weight > 0)
            return true;
    }
    return false;
}

bool zlink::lb_t::contains (pipe_t *pipe_) const
{
    return _pipes.contains (pipe_);
}

#ifdef ZLINK_BUILD_TESTS
size_t zlink::lb_t::test_weight_count (uint32_t weight_) const
{
    size_t count = 0;
    for (size_t i = 0; i != _entries.size (); ++i) {
        if (_entries[i].weight == weight_)
            ++count;
    }
    return count;
}
#endif

int zlink::lb_t::select_connected_pipe (pipe_t **pipe_out_,
                                        connected_pipe_filter_fn filter_,
                                        void *filter_userdata_)
{
    if (!pipe_out_) {
        errno = EFAULT;
        return -1;
    }
    *pipe_out_ = NULL;

    //  Single-candidate fast path: adding and subtracting the same weight
    //  leaves running_value unchanged (06-dealer.ko.md:91-92).
    if (_pipes.size () == 1) {
        if (_entries[0].weight == 0) {
            errno = ECONNREFUSED;
            return -1;
        }
        pipe_t *const only = _pipes[0];
        if (filter_ && !filter_ (only, filter_userdata_)) {
            errno = ENOTCONN;
            return -1;
        }
        *pipe_out_ = only;
        return 0;
    }

    std::vector<pipes_t::size_type> &connected = _select_scratch;
    connected.clear ();
    bool has_positive_weight = false;
    for (pipes_t::size_type i = 0; i < _pipes.size (); ++i) {
        if (_entries[i].weight == 0)
            continue;
        has_positive_weight = true;
        if (filter_ && !filter_ (_pipes[i], filter_userdata_))
            continue;
        connected.push_back (i);
    }
    if (connected.empty ()) {
        errno = has_positive_weight || _pipes.empty () ? ENOTCONN
                                                       : ECONNREFUSED;
        return -1;
    }

    pipes_t::size_type selected_index = 0;
    uint32_t total_weight = 0;
    const bool picked = pick_weighted_candidate (
      connected, false, &selected_index, &total_weight);
    zlink_assert (picked);
    LIBZLINK_UNUSED (picked);
    commit_weighted_candidate (connected, selected_index, total_weight);
    *pipe_out_ = _pipes[selected_index];
    return 0;
}

zlink::pipe_t *zlink::lb_t::find_connected_pipe (
  const unsigned char *peer_rid_, size_t peer_rid_size_,
  uint64_t transport_pair_id_, uint64_t transport_pair_generation_) const
{
    if (!peer_rid_ || peer_rid_size_ == 0 || transport_pair_id_ == 0
        || transport_pair_generation_ == 0)
        return NULL;

    for (pipes_t::size_type i = 0; i < _pipes.size (); ++i) {
        pipe_t *pipe = _pipes[i];
        if (!pipe || pipe->get_transport_pair_id () != transport_pair_id_
            || pipe->get_transport_pair_generation ()
                 != transport_pair_generation_)
            continue;
        const blob_t &routing_id = pipe->get_routing_id ();
        if (routing_id.size () == peer_rid_size_
            && memcmp (routing_id.data (), peer_rid_, peer_rid_size_) == 0)
            return pipe;
    }
    return NULL;
}

zlink::pipe_t *zlink::lb_t::find_pipe_by_endpoint (
  const std::string &endpoint_, connected_pipe_filter_fn filter_,
  void *filter_userdata_) const
{
    if (endpoint_.empty ())
        return NULL;
    for (pipes_t::size_type i = 0; i < _pipes.size (); ++i) {
        pipe_t *const pipe = _pipes[i];
        if (pipe && pipe->get_endpoint_pair ().identifier () == endpoint_
            && (!filter_ || filter_ (pipe, filter_userdata_)))
            return pipe;
    }
    return NULL;
}

bool zlink::lb_t::try_send_record_to (pipe_t *pipe_,
                                      msg_t *parts_,
                                      size_t part_count_)
{
    if (!pipe_ || !parts_ || part_count_ < 2 || _more || _dropping
        || !_pipes.contains (pipe_)
        || _entries[_pipes.index (pipe_)].weight == 0
        || !pipe_->try_write_complete_record_and_flush (parts_, part_count_))
        return false;

    for (size_t i = 0; i != part_count_; ++i) {
        const int rc = parts_[i].init ();
        errno_assert (rc == 0);
    }
    return true;
}

int zlink::lb_t::sendpipe_to (
  pipe_t *pipe_, msg_t *msg_, pipe_message_admission_t *admission_out_,
  pipe_write_observer_fn observer_, void *observer_userdata_,
  pipe_write_mode_t write_mode_, int flags_override_)
{
    if (admission_out_)
        *admission_out_ = pipe_message_admission_invalid;
    if (!pipe_ || !msg_ || !msg_->check ()) {
        errno = EFAULT;
        return -1;
    }
    if (flags_override_ >= 0) {
        msg_->reset_flags (msg_t::more);
        if ((flags_override_ & ZLINK_SNDMORE) != 0)
            msg_->set_flags (msg_t::more);
    }
    if (!_pipes.contains (pipe_)) {
        errno = EHOSTUNREACH;
        return -1;
    }
    if (_entries[_pipes.index (pipe_)].weight == 0) {
        errno = ECONNREFUSED;
        return -1;
    }
    if (_more) {
        errno = EFSM;
        return -1;
    }

    const pipe_message_admission_t initial_admission =
      pipe_->check_write_admission ();
    if (initial_admission != pipe_message_admission_ready) {
        if (initial_admission == pipe_message_admission_hwm_full)
            pipe_->record_blocked_credit_wait (
              pipe_t::frame_accounted_bytes (msg_), true);
        deactivate (pipe_);
        if (admission_out_)
            *admission_out_ = initial_admission;
        errno = initial_admission == pipe_message_admission_hwm_full
                    || initial_admission == pipe_message_admission_transport_wait
                  ? EAGAIN
                  : EHOSTUNREACH;
        return -1;
    }

    const bool more = (msg_->flags () & msg_t::more) != 0;
    pipe_message_admission_t write_admission =
      pipe_message_admission_invalid;
    const bool ok =
      observer_
        ? pipe_->write_message_observed (
            msg_, observer_, observer_userdata_, &write_admission, write_mode_)
        : more ? pipe_->write (msg_, &write_admission, write_mode_)
               : pipe_->write_single_message_and_flush_no_recursive_hwm_check (
                   msg_, &write_admission);
    if (!ok) {
        if (admission_out_)
            *admission_out_ = write_admission;
        if (observer_ && errno == ECANCELED
            && write_admission == pipe_message_admission_invalid)
            return -1;
        if (write_admission != pipe_message_admission_too_large
            && write_admission != pipe_message_admission_request_full) {
            deactivate (pipe_);
            errno = write_admission == pipe_message_admission_hwm_full
                        || write_admission
                             == pipe_message_admission_transport_wait
                      ? EAGAIN
                      : EHOSTUNREACH;
        } else if (write_admission == pipe_message_admission_request_full) {
            errno = EAGAIN;
        }
        return -1;
    }

    _more = more;
    _weighted_multipart_pipe = more ? pipe_ : NULL;
    const int rc = msg_->init ();
    errno_assert (rc == 0);
    if (admission_out_)
        *admission_out_ = pipe_message_admission_ready;
    return 0;
}

void zlink::lb_t::deactivate (pipe_t *pipe_)
{
    deactivate_at (_pipes.index (pipe_));
}

void zlink::lb_t::deactivate_at (pipes_t::size_type index_)
{
    if (index_ >= _active)
        return;

    _active--;
    swap_pipes (index_, _active);
    if (_current == _active)
        _current = 0;
    else if (_current > index_ && _current <= _active)
        --_current;
    mark_selection_dirty ();
}

void zlink::lb_t::mark_selection_dirty ()
{
    _order_dirty = true;
}

void zlink::lb_t::rebuild_selection_order ()
{
    //  The size guard keeps a missed dirty mark from selecting a pipe that is
    //  no longer active.
    if (!_order_dirty && _ordered.size () == _active)
        return;

    _ordered.clear ();
    for (pipes_t::size_type i = 0; i < _active; ++i)
        _ordered.push_back (i);
    std::sort (_ordered.begin (), _ordered.end (),
               [this] (pipes_t::size_type lhs_, pipes_t::size_type rhs_) {
                   return candidate_less (lhs_, rhs_);
               });
    _order_dirty = false;
}

void zlink::lb_t::restore_request_limited_pipes ()
{
    for (std::vector<pipe_t *>::const_iterator it =
           _request_limited_scratch.begin ();
         it != _request_limited_scratch.end (); ++it)
        activated (*it);
    _request_limited_scratch.clear ();
}

bool zlink::lb_t::pick_weighted_candidate (
  const std::vector<pipes_t::size_type> &candidates_,
  bool candidates_ordered_,
  pipes_t::size_type *selected_index_out_,
  uint32_t *total_weight_out_) const
{
    if (candidates_.empty ())
        return false;
    if (candidates_.size () == 1) {
        const pipes_t::size_type only = candidates_[0];
        const uint32_t w = _entries[only].weight;
        if (w == 0)
            return false;
        if (selected_index_out_)
            *selected_index_out_ = only;
        if (total_weight_out_)
            *total_weight_out_ = w;
        return true;
    }

    uint32_t total_weight = 0;
    bool has_selected = false;
    pipes_t::size_type selected_index = 0;
    int64_t selected_value = 0;

    //  When candidates_ordered_ is true (_ordered is sorted ascending by
    //  candidate_less), strict > selects the first candidate holding the
    //  maximum value, which is identical to breaking ties with candidate_less
    //  on an unsorted list because candidate_less is a strict total order.
    for (size_t i = 0; i != candidates_.size (); ++i) {
        const pipes_t::size_type idx = candidates_[i];
        const pipe_entry_t &entry = _entries[idx];
        if (entry.weight == 0)
            continue;

        total_weight += entry.weight;
        const int64_t value =
          entry.running_value + static_cast<int64_t> (entry.weight);
        if (!has_selected || value > selected_value
            || (!candidates_ordered_ && value == selected_value
                && candidate_less (idx, selected_index))) {
            has_selected = true;
            selected_index = idx;
            selected_value = value;
        }
    }

    if (!has_selected)
        return false;
    if (selected_index_out_)
        *selected_index_out_ = selected_index;
    if (total_weight_out_)
        *total_weight_out_ = total_weight;
    return true;
}

void zlink::lb_t::commit_weighted_candidate (
  const std::vector<pipes_t::size_type> &candidates_,
  pipes_t::size_type selected_index_,
  uint32_t total_weight_)
{
    if (candidates_.size () <= 1)
        return;

    for (size_t i = 0; i != candidates_.size (); ++i) {
        pipe_entry_t &entry = _entries[candidates_[i]];
        if (entry.weight == 0)
            continue;
        entry.running_value += static_cast<int64_t> (entry.weight);
    }

    _entries[selected_index_].running_value -=
      static_cast<int64_t> (total_weight_);
}

bool zlink::lb_t::try_write_complete_record (pipe_t *pipe_,
                                             msg_t *parts_,
                                             size_t part_count_,
                                             pipe_message_admission_t *admission_out_,
                                             pipe_write_observer_fn observer_,
                                             void *observer_userdata_,
                                             pipe_write_mode_t write_mode_)
{
    // Request complete-record submission always carries an observer to commit correlation on FINAL.
    zlink_assert (observer_ != NULL);

    if (part_count_ == 1) {
        msg_t *const msg = &parts_[0];
        msg->reset_flags (msg_t::more);
        if (!pipe_->write_message_observed (
              msg, observer_, observer_userdata_, admission_out_, write_mode_))
            return false;
        const int rc = msg->init ();
        errno_assert (rc == 0);
        return true;
    }

    // Observed request commits keep per-part copies so caller sources stay intact across bypass retries and post-scope cleanup.
    for (size_t i = 0; i != part_count_; ++i) {
        msg_t attempt;
        if (attempt.init_copy (parts_[i]) != 0) {
            const int saved_errno = errno;
            if (i != 0)
                pipe_->rollback ();
            if (admission_out_)
                *admission_out_ = pipe_message_admission_invalid;
            errno = saved_errno;
            return false;
        }
        const bool more = i + 1 < part_count_;
        attempt.reset_flags (msg_t::more);
        if (more)
            attempt.set_flags (msg_t::more);
        const bool ok = more ? pipe_->write (&attempt, admission_out_, write_mode_)
                             : pipe_->write_message_observed (
                                 &attempt, observer_, observer_userdata_,
                                 admission_out_, write_mode_);
        if (!ok) {
            const int saved_errno = errno;
            if (attempt.check ()) {
                const int close_rc = attempt.close ();
                errno_assert (close_rc == 0);
            }
            if (i != 0)
                pipe_->rollback ();
            errno = saved_errno;
            return false;
        }
        const int rc = attempt.init ();
        errno_assert (rc == 0);
    }
    return true;
}

template <bool Filtered, bool CompleteRecord>
int zlink::lb_t::sendpipe_weighted_impl (msg_t *msg_,
                                         msg_t *parts_,
                                         size_t part_count_,
                                         pipe_t **pipe_,
                                         connected_pipe_filter_fn filter_,
                                         void *filter_userdata_,
                                         pipe_message_admission_t *admission_out_,
                                         pipe_write_observer_fn observer_,
                                         void *observer_userdata_,
                                         pipe_write_mode_t write_mode_)
{
    _request_limited_scratch.clear ();
    while (_active > 0) {
        const std::vector<pipes_t::size_type> *candidates = &_ordered;
        if constexpr (Filtered) {
            _select_scratch.clear ();
            for (size_t i = 0; i != _ordered.size (); ++i) {
                const pipes_t::size_type idx = _ordered[i];
                if (!filter_ || filter_ (_pipes[idx], filter_userdata_))
                    _select_scratch.push_back (idx);
            }
            candidates = &_select_scratch;
        }
        pipes_t::size_type selected_index = 0;
        uint32_t total_weight = 0;
        if (!pick_weighted_candidate (
              *candidates, true, &selected_index, &total_weight))
            break;
        pipe_t *const pipe = _pipes[selected_index];

        pipe_message_admission_t write_admission = pipe_message_admission_invalid;
        bool ok = false;
        bool more = false;
        if constexpr (CompleteRecord) {
            ok = try_write_complete_record (pipe, parts_, part_count_, &write_admission, observer_,
                                            observer_userdata_, write_mode_);
        } else {
            more = (msg_->flags () & msg_t::more) != 0;
            ok = observer_ ? pipe->write_message_observed (msg_, observer_, observer_userdata_,
                                                           &write_admission, write_mode_)
                 : more    ? pipe->write (msg_, &write_admission, write_mode_)
                           : pipe->write_single_message_and_flush_no_recursive_hwm_check (
                            msg_, &write_admission);
        }
        if (ok) {
            //  Running values move only for a write that happened, so a
            //  retried selection never applies the same step twice.
            commit_weighted_candidate (*candidates, selected_index, total_weight);
            restore_request_limited_pipes ();
            if (pipe_)
                *pipe_ = pipe;
            if constexpr (!CompleteRecord) {
                _more = more;
                _weighted_multipart_pipe = more ? pipe : NULL;
                const int rc = msg_->init ();
                errno_assert (rc == 0);
            }
            return 0;
        }

        if (observer_ && errno == ECANCELED && write_admission == pipe_message_admission_invalid) {
            restore_request_limited_pipes ();
            if (admission_out_)
                *admission_out_ = write_admission;
            return -1;
        }

        if constexpr (CompleteRecord) {
            if (errno == ENOMEM && write_admission == pipe_message_admission_invalid) {
                restore_request_limited_pipes ();
                if (admission_out_)
                    *admission_out_ = write_admission;
                return -1;
            }
        }

        //  An oversized message is rejected by every candidate, so trying
        //  the next one would only drop healthy pipes.
        if (write_admission == pipe_message_admission_too_large) {
            restore_request_limited_pipes ();
            if (admission_out_)
                *admission_out_ = pipe_message_admission_too_large;
            return -1;
        }

        if (write_admission == pipe_message_admission_request_full) {
            _request_limited_scratch.push_back (pipe);
            deactivate (pipe);
            rebuild_selection_order ();
            continue;
        }

        if (admission_out_ && write_admission == pipe_message_admission_hwm_full)
            *admission_out_ = pipe_message_admission_hwm_full;

        // A failed write changes current writability, not the peer's
        // advertised routing policy. Preserve the configured weight so
        // write activation can restore this pipe.
        deactivate (pipe);
        rebuild_selection_order ();
    }

    const bool request_limited = !_request_limited_scratch.empty ();
    restore_request_limited_pipes ();
    if (!request_limited && _pipes.size () == 1
        && _entries[0].weight > 0
        && _pipes[0]->is_lifecycle_active ()) {
        uint64_t record_bytes = 0;
        if constexpr (CompleteRecord) {
            for (size_t i = 0; i != part_count_; ++i) {
                const uint64_t frame =
                  pipe_t::frame_accounted_bytes (&parts_[i]);
                record_bytes =
                  frame == UINT64_MAX || UINT64_MAX - record_bytes < frame
                    ? UINT64_MAX
                    : record_bytes + frame;
            }
        } else if (msg_) {
            record_bytes = pipe_t::frame_accounted_bytes (msg_);
        }
        if (record_bytes != 0)
            _pipes[0]->record_blocked_credit_wait (record_bytes, true);
    }
    if (admission_out_) {
        if (request_limited)
            *admission_out_ = pipe_message_admission_request_full;
        else if (any_hwm_blocked_pipe ())
            *admission_out_ = pipe_message_admission_hwm_full;
    }
    if (_pipes.empty ())
        errno = ENOTCONN;
    else if constexpr (Filtered)
        errno =
          has_positive_weight_matching_pipe (filter_, filter_userdata_) ? EAGAIN : ECONNREFUSED;
    else
        errno = has_positive_weight_pipe () ? EAGAIN : ECONNREFUSED;
    return -1;
}

int zlink::lb_t::sendpipe_record (msg_t *parts_,
                                  size_t part_count_,
                                  pipe_t **pipe_,
                                  connected_pipe_filter_fn filter_,
                                  void *filter_userdata_,
                                  pipe_message_admission_t *admission_out_,
                                  pipe_write_observer_fn observer_,
                                  void *observer_userdata_,
                                  pipe_write_mode_t write_mode_)
{
    // Request complete-record submission always carries an observer to commit correlation on FINAL.
    zlink_assert (observer_ != NULL);
    if (admission_out_)
        *admission_out_ = pipe_message_admission_ready;
    if (!parts_ || part_count_ == 0) {
        errno = EFAULT;
        return -1;
    }
    if (_more || _dropping) {
        errno = EFSM;
        return -1;
    }
    rebuild_selection_order ();
    return sendpipe_weighted_impl<true, true> (NULL, parts_, part_count_, pipe_, filter_,
                                               filter_userdata_, admission_out_, observer_,
                                               observer_userdata_, write_mode_);
}

int zlink::lb_t::sendpipe (
  msg_t *msg_, pipe_t **pipe_,
  pipe_message_admission_t *admission_out_,
  pipe_write_observer_fn observer_, void *observer_userdata_,
  pipe_write_mode_t write_mode_)
{
    if (admission_out_)
        *admission_out_ = pipe_message_admission_ready;
    //  Drop the message if required. If we are at the end of the message
    //  switch back to non-dropping mode.
    if (_dropping) {
        _more = (msg_->flags () & msg_t::more) != 0;
        _dropping = _more;

        int rc = msg_->close ();
        errno_assert (rc == 0);
        rc = msg_->init ();
        errno_assert (rc == 0);
        return 0;
    }

    // A complete-record REQUEST publishes correlation on the final physical
    // frame, immediately before that frame flushes the already staged prefix.
    // An observer on an intermediate continuation cannot define such a commit
    // point and is therefore invalid.
    if (observer_ && _more && (msg_->flags () & msg_t::more) != 0) {
        errno = EINVAL;
        return -1;
    }

    if (_more && _weighted_multipart_pipe) {
        const bool more = (msg_->flags () & msg_t::more) != 0;
        pipe_message_admission_t write_admission =
          pipe_message_admission_invalid;
        const bool ok =
          observer_
            ? _weighted_multipart_pipe->write_message_observed (
                msg_, observer_, observer_userdata_, &write_admission, write_mode_)
          : more ? _weighted_multipart_pipe->write (msg_, &write_admission, write_mode_)
                 : _weighted_multipart_pipe
                     ->write_single_message_and_flush_no_recursive_hwm_check (
                       msg_, &write_admission);
        if (!ok) {
            if (admission_out_)
                *admission_out_ = write_admission;
            _weighted_multipart_pipe->rollback ();
            _weighted_multipart_pipe = NULL;
            _dropping = more;
            _more = false;
            if (write_admission != pipe_message_admission_too_large)
                errno = EAGAIN;
            return -2;
        }
        if (pipe_)
            *pipe_ = _weighted_multipart_pipe;
        _more = more;
        if (!_more)
            _weighted_multipart_pipe = NULL;
        const int rc = msg_->init ();
        errno_assert (rc == 0);
        return 0;
    }

    // Hot path: DEALER_DEALER single benchmarks run with one active pipe.
    // Keep the one-pipe steady-state out of the general load-balancing loop.
    if (_active == 1 && _current == 0) {
        pipe_t *pipe = _pipes[0];
        const bool more = (msg_->flags () & msg_t::more) != 0;
        pipe_message_admission_t write_admission =
          pipe_message_admission_invalid;
        const bool ok =
          observer_
            ? pipe->write_message_observed (
                msg_, observer_, observer_userdata_, &write_admission, write_mode_)
            : more ? pipe->write (msg_, &write_admission, write_mode_)
                   : pipe->write_single_message_and_flush_no_recursive_hwm_check (
                       msg_, &write_admission);
        if (!ok) {
            if (admission_out_)
                *admission_out_ = write_admission;
            if (observer_ && errno == ECANCELED
                && write_admission == pipe_message_admission_invalid)
                return -1;
            if (_more) {
                pipe->rollback ();
                _weighted_multipart_pipe = NULL;
                _dropping = more;
                _more = false;
                if (write_admission != pipe_message_admission_too_large)
                    errno = EAGAIN;
                return -2;
            }
            if (write_admission == pipe_message_admission_request_full) {
                errno = EAGAIN;
            } else if (write_admission != pipe_message_admission_too_large) {
                deactivate_at (0);
                errno = EAGAIN;
            }
            return -1;
        }

        if (pipe_)
            *pipe_ = pipe;

        _more = more;
        _weighted_multipart_pipe = more ? pipe : NULL;

        const int rc = msg_->init ();
        errno_assert (rc == 0);
        return 0;
    }

    rebuild_selection_order ();

    //  Every first frame runs the same selection procedure. Equal weights are
    //  not a special case: the procedure alternates on its own.
    if (!_more)
        return sendpipe_weighted_impl<false, false> (msg_, NULL, 0, pipe_, NULL, NULL,
                                                     admission_out_, observer_, observer_userdata_,
                                                     write_mode_);

    while (_active > 0) {
        const bool more = (msg_->flags () & msg_t::more) != 0;
        pipe_message_admission_t write_admission =
          pipe_message_admission_invalid;
        const bool ok = more
                          ? _pipes[_current]->write (msg_, &write_admission, write_mode_)
                          : _pipes[_current]->write_and_flush (
                              msg_, &write_admission);
        if (ok) {
            if (pipe_)
                *pipe_ = _pipes[_current];
            break;
        }

        // If send fails for multi-part msg rollback other
        // parts sent earlier and return EAGAIN.
        // Application should handle this as suitable
        if (_more) {
            if (admission_out_)
                *admission_out_ = write_admission;
            _pipes[_current]->rollback ();
            // At this point the pipe is already being deallocated and the
            // frames written earlier cannot be recovered. Enter dropping mode
            // for the remaining frames so the next logical message starts with
            // a clean multipart boundary. -2/EAGAIN tells socket_base not to
            // retry this frame immediately in blocking mode.
            _dropping = (msg_->flags () & msg_t::more) != 0;
            _more = false;
            if (write_admission != pipe_message_admission_too_large)
                errno = EAGAIN;
            return -2;
        }

        if (write_admission == pipe_message_admission_too_large) {
            if (admission_out_)
                *admission_out_ = pipe_message_admission_too_large;
            return -1;
        }

        if (admission_out_
            && write_admission == pipe_message_admission_hwm_full)
            *admission_out_ = pipe_message_admission_hwm_full;

        deactivate_at (_current);
    }

    //  If there are no pipes we cannot send the message.
    if (_active == 0) {
        if (_pipes.size () == 1 && _entries[0].weight > 0
            && _pipes[0]->is_lifecycle_active () && msg_)
            _pipes[0]->record_blocked_credit_wait (
              pipe_t::frame_accounted_bytes (msg_), true);
        if (admission_out_ && any_hwm_blocked_pipe ())
            *admission_out_ = pipe_message_admission_hwm_full;
        errno = _pipes.empty ()            ? ENOTCONN
                : has_positive_weight_pipe () ? EAGAIN
                                              : ECONNREFUSED;
        return -1;
    }

    //  If it's final part of the message we can flush it downstream and
    //  continue round-robining (load balance).
    _more = (msg_->flags () & msg_t::more) != 0;
    if (!_more) {
        if (++_current >= _active)
            _current = 0;
    }

    //  Detach the message from the data buffer.
    const int rc = msg_->init ();
    errno_assert (rc == 0);

    return 0;
}

bool zlink::lb_t::has_positive_weight_matching_pipe (connected_pipe_filter_fn filter_,
                                                     void *filter_userdata_) const
{
    for (pipes_t::size_type i = 0; i < _pipes.size (); ++i) {
        if (_entries[i].weight > 0
            && (!filter_ || filter_ (_pipes[i], filter_userdata_)))
            return true;
    }
    return false;
}

void zlink::lb_t::visit_active_pipes (active_pipe_visitor_fn visitor_, void *userdata_) const
{
    if (!visitor_)
        return;
    for (pipes_t::size_type i = 0; i != _active; ++i)
        visitor_ (_pipes[i], userdata_);
}

bool zlink::lb_t::any_hwm_blocked_pipe ()
{
    for (pipes_t::size_type i = 0; i < _pipes.size (); ++i) {
        if (_entries[i].weight > 0
            && _pipes[i]->check_write_admission ()
                 == pipe_message_admission_hwm_full)
            return true;
    }
    return false;
}

void zlink::lb_t::rollback ()
{
    if (_weighted_multipart_pipe)
        _weighted_multipart_pipe->rollback ();
    else if (_more && _current < _pipes.size ())
        _pipes[_current]->rollback ();

    _more = false;
    _dropping = false;
    _weighted_multipart_pipe = NULL;
}

uint64_t zlink::lb_t::out_room ()
{
    if (!has_out ())
        return 0;
    if (_more)
        return 1;
    uint64_t room = 0;
    for (pipes_t::size_type i = 0; i != _active; ++i) {
        const uint64_t pipe_room = _pipes[i]->check_write_room ();
        room = UINT64_MAX - room > pipe_room ? room + pipe_room : UINT64_MAX;
    }
    return room != 0 ? room : 1;
}

bool zlink::lb_t::has_out ()
{
    //  If one part of the message was already written we can definitely
    //  write the rest of the message.
    if (_more)
        return true;

    if (_active == 1 && _current == 0) {
        if (_pipes[0]->check_write ())
            return true;

        deactivate_at (0);
        return false;
    }

    while (_active > 0) {
        //  Check whether a pipe has room for another message.
        if (_pipes[_current]->check_write ())
            return true;

        //  Deactivate the pipe.
        deactivate_at (_current);
    }

    return false;
}
