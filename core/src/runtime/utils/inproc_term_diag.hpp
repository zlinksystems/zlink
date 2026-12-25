/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_UTILS_INPROC_TERM_DIAG_HPP_INCLUDED__
#define __ZLINK_UTILS_INPROC_TERM_DIAG_HPP_INCLUDED__

#include <atomic>
#include <stddef.h>
#include <stdint.h>

#include "utils/likely.hpp"

namespace zlink
{
class pipe_t;
class socket_base_t;
class mailbox_t;

namespace inproc_term_diag
{
enum pipe_event_kind_t
{
    pipe_event_term_sent = 0,
    pipe_event_term_rcvd = 1,
    pipe_event_ack_sent = 2,
    pipe_event_ack_rcvd = 3
};

struct pipe_snapshot_t
{
    bool valid;
    bool out_sync_locked;
    bool out_pipe_nonnull;
    bool delay;
    bool peer_nonnull;
    bool sink_nonnull;
    bool lifetime_terminal;
    bool in_pipe_nonnull;
    int state;
    int in_pipe_c_nonnull;
    uint32_t lifetime_refs;
    uint64_t binding_token;
    uint64_t msgs_written;
    uint64_t published_msgs_read;
    uint64_t term_sent;
    uint64_t term_rcvd;
    uint64_t ack_sent;
    uint64_t ack_rcvd;

    pipe_snapshot_t () :
        valid (false),
        out_sync_locked (false),
        out_pipe_nonnull (false),
        delay (false),
        peer_nonnull (false),
        sink_nonnull (false),
        lifetime_terminal (false),
        in_pipe_nonnull (false),
        state (-1),
        in_pipe_c_nonnull (-1),
        lifetime_refs (0),
        binding_token (0),
        msgs_written (0),
        published_msgs_read (0),
        term_sent (0),
        term_rcvd (0),
        ack_sent (0),
        ack_rcvd (0)
    {
    }
};

struct mailbox_snapshot_t
{
    bool valid;
    bool sync_locked;
    bool io_context_nonnull;
    bool handler_nonnull;
    bool scheduled;
    bool active;
    bool command_pending_hint;
    bool primary_signaler_required;
    int c_nonnull;
    int last_cpipe_has_data;
    int last_flush_ok;
    int last_send_cmd;
    int last_recv_cmd;
    size_t signalers_size;
    uint64_t enqueued;
    uint64_t dequeued;
    uint64_t term_enq;
    uint64_t term_deq;
    uint64_t ack_enq;
    uint64_t ack_deq;

    mailbox_snapshot_t () :
        valid (false),
        sync_locked (false),
        io_context_nonnull (false),
        handler_nonnull (false),
        scheduled (false),
        active (false),
        command_pending_hint (false),
        primary_signaler_required (false),
        c_nonnull (-1),
        last_cpipe_has_data (-1),
        last_flush_ok (-1),
        last_send_cmd (-1),
        last_recv_cmd (-1),
        signalers_size (0),
        enqueued (0),
        dequeued (0),
        term_enq (0),
        term_deq (0),
        ack_enq (0),
        ack_deq (0)
    {
    }
};

struct socket_snapshot_t
{
    bool valid;
    bool progress_lock_acquired;
    bool pipes_lock_acquired;
    bool async_mailbox_active;
    bool async_quiesce_pending;
    bool async_quiesce_completed;
    bool stop_requested;
    bool retained;
    bool has_pending_term_acks;
    bool deferred_term_head_nonnull;
    int socket_type;
    uint32_t owner_progress_refs;
    uint32_t completion_poller_refs;
    size_t attached_pipes_count;
    size_t out_pipes_count;
    uint64_t term_sent;
    uint64_t term_rcvd;
    uint64_t ack_sent;
    uint64_t ack_rcvd;

    socket_snapshot_t () :
        valid (false),
        progress_lock_acquired (false),
        pipes_lock_acquired (false),
        async_mailbox_active (false),
        async_quiesce_pending (false),
        async_quiesce_completed (false),
        stop_requested (false),
        retained (false),
        has_pending_term_acks (false),
        deferred_term_head_nonnull (false),
        socket_type (-1),
        owner_progress_refs (0),
        completion_poller_refs (0),
        attached_pipes_count (0),
        out_pipes_count (0),
        term_sent (0),
        term_rcvd (0),
        ack_sent (0),
        ack_rcvd (0)
    {
    }
};

extern std::atomic<int> g_enabled_state;
extern std::atomic<uint32_t> g_watched_count;

bool init_enabled_state ();

inline bool enabled ()
{
    const int state = g_enabled_state.load (std::memory_order_relaxed);
    if (likely (state == 0))
        return false;
    if (state > 0)
        return true;
    return init_enabled_state ();
}

void trace_event (const char *event_,
                  const void *ptr1_,
                  const void *ptr2_,
                  int64_t v1_ = 0,
                  int64_t v2_ = 0,
                  int64_t v3_ = 0);

void trace_mailbox (const void *mailbox_,
                    const char *event_,
                    int64_t v1_ = 0,
                    int64_t v2_ = 0,
                    int64_t v3_ = 0);

void register_watch (pipe_t *router_pipe_,
                     pipe_t *peer_pipe_,
                     socket_base_t *router_socket_,
                     socket_base_t *peer_socket_,
                     const void *router_mailbox_,
                     const void *peer_mailbox_,
                     bool is_router_owner_);

void on_router_pipe_terminated (pipe_t *pipe_,
                                socket_base_t *router_socket_,
                                bool found_in_out_pipes_,
                                bool selected_route_lost_);

void unregister_pipe (pipe_t *pipe_);
void unregister_socket (socket_base_t *socket_);

// Implemented by pipe.cpp, mailbox.cpp, socket_base.cpp.
void fill_pipe_snapshot (const pipe_t *pipe_, pipe_snapshot_t *out_);
void fill_mailbox_snapshot (mailbox_t *mailbox_, mailbox_snapshot_t *out_);
void fill_socket_snapshot (const socket_base_t *socket_, socket_snapshot_t *out_);
}
}

#endif
