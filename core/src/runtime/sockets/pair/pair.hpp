/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_PAIR_HPP_INCLUDED__
#define __ZLINK_PAIR_HPP_INCLUDED__

#include "utils/blob.hpp"
#include "sockets/common/socket_base.hpp"
#include "core/session_base.hpp"

namespace zlink
{
class ctx_t;
class msg_t;
class pipe_t;
class io_thread_t;

class pair_t ZLINK_FINAL : public socket_base_t
{
  public:
    pair_t (zlink::ctx_t *parent_, uint32_t tid_, int sid_);
    ~pair_t ();

    //  Overrides of functions from socket_base_t.
    void xattach_pipe (zlink::pipe_t *pipe_, bool subscribe_to_all_, bool locally_initiated_);
    bool xadmits_pipe (const zlink::pipe_t *pipe_) const ZLINK_OVERRIDE;
    int xsend (zlink::msg_t *msg_,
               pipe_message_admission_t *admission_out_ = NULL,
               pipe_write_mode_t write_mode_ = pipe_write_incremental);
    bool xtry_send_complete_record (const zlink_routing_id_t *target_rid_,
                                    zlink::pipe_t *selected_pipe_,
                                    zlink::msg_t *parts_,
                                    size_t part_count_) ZLINK_OVERRIDE;
    int xrollback () ZLINK_OVERRIDE;
    int xrecv (zlink::msg_t *msg_);
    int xrecv_pipe (zlink::msg_t *msg_,
                    zlink::pipe_t **pipe_out_) ZLINK_OVERRIDE;
    bool xhas_in ();
    bool xhas_out ();
    uint64_t xsend_writable_target_room (
      const zlink_routing_id_t *target_rid_or_null_);
    int xselect_routed_submit_pipe (zlink::pipe_t **pipe_out_,
                                    bool request_only_) ZLINK_OVERRIDE;
    int xsend_selected_pipe (zlink::pipe_t *pipe_, zlink::msg_t *msg_,
                             int flags_, bool request_only_,
                             pipe_message_admission_t *admission_out_,
                             pipe_write_observer_fn observer_,
                             void *observer_userdata_,
                             pipe_write_mode_t write_mode_) ZLINK_OVERRIDE;
    void xread_activated (zlink::pipe_t *pipe_);
    void xwrite_activated (zlink::pipe_t *pipe_);
    void xpipe_terminated (zlink::pipe_t *pipe_);
#ifdef ZLINK_BUILD_TESTS
    uint64_t test_selected_pipe_send_count () const
    {
        return _test_selected_pipe_send_count.load (std::memory_order_acquire);
    }
#endif

  private:
    zlink::pipe_t *_pipe;
    size_t _recv_part_index;
#ifdef ZLINK_BUILD_TESTS
    std::atomic<uint64_t> _test_selected_pipe_send_count;
#endif

    ZLINK_NON_COPYABLE_NOR_MOVABLE (pair_t)
};

#ifdef ZLINK_BUILD_TESTS
typedef void (*pair_xsend_gate_hook_fn) (void *userdata_);
void test_set_pair_xsend_gate_hook (pair_xsend_gate_hook_fn hook_,
                                    void *userdata_);
#endif
}

#endif
