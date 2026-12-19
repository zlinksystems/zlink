/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_LB_HPP_INCLUDED__
#define __ZLINK_LB_HPP_INCLUDED__

#include <map>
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

    //  Sends the first frame to an already selected exact pipe. Multipart
    //  continuation then follows the ordinary _weighted_multipart_pipe fence.
    int sendpipe_to (pipe_t *pipe_, msg_t *msg_,
                     pipe_message_admission_t *admission_out_ = NULL,
                     pipe_write_observer_fn observer_ = NULL,
                     void *observer_userdata_ = NULL,
                     pipe_write_mode_t write_mode_ = pipe_write_incremental);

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

    //  Per-pipe routing state. The running value implements the smooth
    //  weighted selection procedure defined by the DEALER spec: every
    //  selection adds each candidate's weight to its running value, picks the
    //  largest one and subtracts the total weight from the winner.
    struct pipe_entry_t
    {
        pipe_entry_t () : weight (100), running_value (0), attach_seq (0) {}

        uint32_t weight;
        int64_t running_value;
        uint64_t attach_seq;
    };
    typedef std::map<pipe_t *, pipe_entry_t> entries_t;

    //  One active candidate. The entry pointer keeps the send path off the
    //  map: std::map never invalidates references to elements it did not
    //  erase, and the only erase site marks the order dirty, so the vector is
    //  always rebuilt before a stale pointer could be read.
    struct candidate_t
    {
        candidate_t () : pipe (NULL), entry (NULL) {}
        candidate_t (pipe_t *pipe_, pipe_entry_t *entry_) : pipe (pipe_), entry (entry_) {}

        pipe_t *pipe;
        pipe_entry_t *entry;
    };

    //  Orders candidates by the stable identifier used for tie-breaking:
    //  peer routing ID first, then the endpoint identifier, then the
    //  process-local attach order as a last resort.
    struct candidate_order_t
    {
        bool operator() (const candidate_t &lhs_, const candidate_t &rhs_) const;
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
    entries_t _entries;
    uint64_t _attach_seq;
    bool _order_dirty;

    //  Active candidates in ascending identifier order.
    std::vector<candidate_t> _ordered;
    //  Reused by select_connected_pipe so a per-send selection does not
    //  allocate. Only valid for the duration of one call.
    std::vector<candidate_t> _select_scratch;
    //  Pipes skipped only because their per-pipe request limit is full. The
    //  first-frame selection restores them before returning.
    std::vector<pipe_t *> _request_limited_scratch;
    pipe_t *_weighted_multipart_pipe;

    void deactivate_at (pipes_t::size_type index_);
    void deactivate (pipe_t *pipe_);
    bool any_hwm_blocked_pipe ();
    bool has_positive_weight_matching_pipe (connected_pipe_filter_fn filter_,
                                            void *filter_userdata_) const;
    void mark_selection_dirty ();
    void rebuild_selection_order ();
    void restore_request_limited_pipes ();
    bool try_write_complete_record (pipe_t *pipe_,
                                    msg_t *parts_,
                                    size_t part_count_,
                                    pipe_message_admission_t *admission_out_,
                                    pipe_write_observer_fn observer_,
                                    void *observer_userdata_,
                                    pipe_write_mode_t write_mode_);

    //  Returns the candidate the selection procedure picks next without
    //  mutating any running value, and reports the total candidate weight the
    //  winner has to repay once the write succeeds. The result points into
    //  _ordered and is valid until the order is rebuilt.
    template <bool Filtered>
    const candidate_t *select_weighted_pipe_impl (uint32_t *total_weight_out_,
                                                  connected_pipe_filter_fn filter_,
                                                  void *filter_userdata_);

    //  Applies one selection step for a write that actually happened.
    template <bool Filtered>
    void commit_weighted_selection_impl (pipe_entry_t *selected_,
                                         uint32_t total_weight_,
                                         connected_pipe_filter_fn filter_,
                                         void *filter_userdata_);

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
