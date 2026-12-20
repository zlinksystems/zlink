/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_LB_HPP_INCLUDED__
#define __ZLINK_LB_HPP_INCLUDED__

#include <vector>

#include "core/pipe.hpp"
#include "utils/array.hpp"

namespace zlink
{
class msg_t;
class pipe_t;
enum pipe_message_admission_t : int;

//  This class manages a set of outbound pipes. On send it load balances
//  messages fairly among the pipes.

class lb_t
{
  public:
    lb_t ();
    ~lb_t ();

    void attach (pipe_t *pipe_, uint32_t initial_weight_ = 100);
    void activated (pipe_t *pipe_);
    void pipe_terminated (pipe_t *pipe_);
    void set_weight (pipe_t *pipe_, uint32_t weight_);
    uint32_t weight (pipe_t *pipe_) const;
    bool has_positive_weight_pipe () const;
    bool contains (pipe_t *pipe_) const;
#ifdef ZLINK_BUILD_TESTS
    size_t test_weight_count (uint32_t weight_) const;
    uint64_t test_complete_record_part_copy_count () const
    {
        return _test_complete_record_part_copy_count;
    }
#endif

    //  Commits one weighted choice across every connected positive-weight
    //  pipe, including pipes that are temporarily inactive because of HWM.
    //  The returned pointer is only an identity snapshot; no lifetime or
    //  credit reservation is retained for the caller.
    typedef bool (*connected_pipe_filter_fn) (pipe_t *pipe_, void *userdata_);
    int select_connected_pipe (pipe_t **pipe_out_,
                               connected_pipe_filter_fn filter_ = NULL,
                               void *filter_userdata_ = NULL);
    pipe_t *find_connected_pipe (const unsigned char *peer_rid_,
                                 size_t peer_rid_size_,
                                 uint64_t transport_pair_id_,
                                 uint64_t transport_pair_generation_) const;
    pipe_t *find_pipe_by_endpoint (
      const std::string &endpoint_,
      connected_pipe_filter_fn filter_ = NULL,
      void *filter_userdata_ = NULL) const;

    //  Attempts to commit a complete multipart record (with msg_t::more
    //  already normalized on parts_[0..part_count_-1]) to an already selected
    //  pipe in one pipe transaction. Checks membership, weight > 0, and no
    //  in-progress record in one place; returns false without modifying parts_
    //  so the caller falls back to the ordinary per-frame path on the same pipe.
    bool try_send_record_to (pipe_t *pipe_,
                             msg_t *parts_,
                             size_t part_count_);

    //  Sends the first frame to an already selected exact pipe. Multipart
    //  continuation then follows the ordinary _weighted_multipart_pipe fence.
    //  When flags_override_ >= 0, msg_t::more is set from (flags_override_ &
    //  ZLINK_SNDMORE) after validating msg_; when -1, msg_'s existing more
    //  flag is preserved.
    int sendpipe_to (pipe_t *pipe_, msg_t *msg_,
                     pipe_message_admission_t *admission_out_ = NULL,
                     pipe_write_observer_fn observer_ = NULL,
                     void *observer_userdata_ = NULL,
                     pipe_write_mode_t write_mode_ = pipe_write_incremental,
                     int flags_override_ = -1);

    //  Sends a message and stores the pipe that was used in pipe_.
    //  It is possible for this function to return success but keep pipe_
    //  unset if the rest of a multipart message to a terminated pipe is
    //  being dropped. For the first frame, this will never happen.
    int sendpipe (msg_t *msg_, pipe_t **pipe_,
                  pipe_message_admission_t *admission_out_ = NULL,
                  pipe_write_observer_fn observer_ = NULL,
                  void *observer_userdata_ = NULL,
                  pipe_write_mode_t write_mode_ = pipe_write_incremental);

    //  Sends one complete record (single-part or multipart) through the same
    //  weighted selection, writability/request-limit bypass and commit-on-write
    //  procedure as sendpipe(), restricted to peers accepted by filter_.
    //  Without an observer, multipart writes share
    //  try_write_unobserved_multipart_record() directly (no per-part copies);
    //  with an observer, parts are copied so caller sources stay intact across
    //  retries and post-scope cleanup.
    int sendpipe_record (msg_t *parts_,
                         size_t part_count_,
                         pipe_t **pipe_,
                         connected_pipe_filter_fn filter_,
                         void *filter_userdata_,
                         pipe_message_admission_t *admission_out_ = NULL,
                         pipe_write_observer_fn observer_ = NULL,
                         void *observer_userdata_ = NULL,
                         pipe_write_mode_t write_mode_ = pipe_write_complete_record);

    //  Removes an unfinished multipart message and resets send sequencing.
    void rollback ();

    bool has_out ();
    // Accounted bytes the active pipes can still admit (0 = has_out() false).
    uint64_t out_room ();
    typedef void (*active_pipe_visitor_fn) (pipe_t *pipe_, void *userdata_);
    void visit_active_pipes (active_pipe_visitor_fn visitor_, void *userdata_) const;

  private:
    //  List of outbound pipes.
    typedef array_t<pipe_t, 2> pipes_t;
    pipes_t _pipes;

    //  Per-pipe routing state, stored 1-to-1 at the same index as _pipes
    //  (indexed in O(1) via array_item_t<2>). The running value implements
    //  the smooth weighted selection procedure defined by the DEALER spec
    //  (06-dealer.ko.md:85-88): every selection adds each candidate's weight
    //  to its running value, picks the largest one (breaking ties by
    //  candidate_less), and subtracts the total candidate weight from the
    //  winner.
    struct pipe_entry_t
    {
        pipe_entry_t () : weight (100), running_value (0), attach_seq (0) {}

        uint32_t weight;
        int64_t running_value;
        uint64_t attach_seq;
    };

    //  Number of active pipes. All the active pipes are located at the
    //  beginning of the pipes array.
    pipes_t::size_type _active;

    //  Points to the last pipe that the most recent message was sent to.
    pipes_t::size_type _current;

    //  True if last we are in the middle of a multipart message.
    bool _more;

    //  True if we are dropping current message.
    bool _dropping;
    std::vector<pipe_entry_t> _entries;
    uint64_t _attach_seq;
    bool _order_dirty;

    //  Active candidate indices in ascending candidate_less order.
    std::vector<pipes_t::size_type> _ordered;
    //  Reused by select_connected_pipe and filtered sendpipe_weighted_impl so
    //  a per-send selection does not allocate. Only valid for one call.
    std::vector<pipes_t::size_type> _select_scratch;
    //  Pipes skipped only because their per-pipe request limit is full. The
    //  first-frame selection restores them before returning.
    std::vector<pipe_t *> _request_limited_scratch;
    pipe_t *_weighted_multipart_pipe;
#ifdef ZLINK_BUILD_TESTS
    uint64_t _test_complete_record_part_copy_count;
#endif

    bool candidate_less (pipes_t::size_type lhs_,
                         pipes_t::size_type rhs_) const;
    void swap_pipes (pipes_t::size_type index1_, pipes_t::size_type index2_);
    void deactivate_at (pipes_t::size_type index_);
    void deactivate (pipe_t *pipe_);
    bool any_hwm_blocked_pipe ();
    bool has_positive_weight_matching_pipe (connected_pipe_filter_fn filter_,
                                            void *filter_userdata_) const;
    void mark_selection_dirty ();
    void rebuild_selection_order ();
    void restore_request_limited_pipes ();
    bool try_write_unobserved_multipart_record (
      pipe_t *pipe_,
      msg_t *parts_,
      size_t part_count_,
      bool set_more_flags_,
      pipe_message_admission_t *admission_out_);
    bool try_write_complete_record (pipe_t *pipe_,
                                    msg_t *parts_,
                                    size_t part_count_,
                                    pipe_message_admission_t *admission_out_,
                                    pipe_write_observer_fn observer_,
                                    void *observer_userdata_,
                                    pipe_write_mode_t write_mode_);

    //  Single implementation of the smooth weighted selection core.
    //  pick_weighted_candidate does not mutate running values; callers supply
    //  the candidate index list (active writable pipes for ordinary send,
    //  filtered active writable pipes for DONTWAIT request bypass, or all
    //  matching connected positive-weight pipes for NONE/routed/request
    //  selection) and call commit_weighted_candidate at the spec-defined point.
    bool pick_weighted_candidate (
      const std::vector<pipes_t::size_type> &candidates_,
      bool candidates_ordered_,
      pipes_t::size_type *selected_index_out_,
      uint32_t *total_weight_out_) const;
    void commit_weighted_candidate (
      const std::vector<pipes_t::size_type> &candidates_,
      pipes_t::size_type selected_index_,
      uint32_t total_weight_);

    template <bool Filtered, bool CompleteRecord>
    int sendpipe_weighted_impl (msg_t *msg_,
                                msg_t *parts_,
                                size_t part_count_,
                                pipe_t **pipe_,
                                connected_pipe_filter_fn filter_,
                                void *filter_userdata_,
                                pipe_message_admission_t *admission_out_,
                                pipe_write_observer_fn observer_,
                                void *observer_userdata_,
                                pipe_write_mode_t write_mode_);

    ZLINK_NON_COPYABLE_NOR_MOVABLE (lb_t)
};
}

#endif
