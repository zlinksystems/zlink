/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "utils/inproc_term_diag.hpp"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <mutex>
#include <thread>

namespace zlink
{
namespace inproc_term_diag
{
std::atomic<int> g_enabled_state (-1);
std::atomic<uint32_t> g_watched_count (0);

namespace
{
const size_t ring_capacity = 256;
const size_t ring_dump_limit = 128;
const size_t watch_capacity = 64;
const uint64_t watchdog_poll_ms = 200;
const uint64_t dump_threshold_ms = 2000;

struct trace_entry_t
{
    uint64_t seq;
    uint64_t ts_ms;
    uint64_t tid;
    const void *ptr1;
    const void *ptr2;
    const char *event;
    int64_t v1;
    int64_t v2;
    int64_t v3;
};

struct watch_entry_t
{
    bool active;
    bool dumped;
    bool is_router_owner;
    uint64_t start_ms;
    pipe_t *router_pipe;
    pipe_t *peer_pipe;
    socket_base_t *router_socket;
    socket_base_t *peer_socket;
    const void *router_mailbox;
    const void *peer_mailbox;
};

struct dump_bundle_t
{
    uint64_t elapsed_ms;
    uint64_t start_ms;
    uint64_t now_ms;
    bool is_router_owner;
    const void *router_pipe;
    const void *peer_pipe;
    const void *router_socket;
    const void *peer_socket;
    const void *router_mailbox;
    const void *peer_mailbox;
    pipe_snapshot_t r_pipe;
    pipe_snapshot_t d_pipe;
    socket_snapshot_t r_sock;
    socket_snapshot_t d_sock;
    mailbox_snapshot_t r_mb;
    mailbox_snapshot_t d_mb;
};

struct diag_state_t
{
    std::mutex ring_mu;
    trace_entry_t ring[ring_capacity];
    uint64_t ring_seq;

    std::mutex table_mu;
    watch_entry_t watches[watch_capacity];
    std::atomic<const void *> watched_mailboxes[watch_capacity * 2];

    std::atomic<bool> watchdog_started;
    std::atomic<bool> stopping;
    std::atomic<uint64_t> total_watches_registered;
    std::atomic<uint64_t> total_router_terms;

    diag_state_t () :
        ring_seq (0),
        watchdog_started (false),
        stopping (false),
        total_watches_registered (0),
        total_router_terms (0)
    {
        std::memset (ring, 0, sizeof (ring));
        std::memset (watches, 0, sizeof (watches));
        for (size_t i = 0; i < watch_capacity * 2; ++i)
            watched_mailboxes[i].store (NULL, std::memory_order_relaxed);
    }
};

diag_state_t *get_state ()
{
    static diag_state_t *const state = new diag_state_t ();
    return state;
}

uint64_t steady_now_ms ()
{
    const std::chrono::steady_clock::time_point now =
      std::chrono::steady_clock::now ();
    return static_cast<uint64_t> (
      std::chrono::duration_cast<std::chrono::milliseconds> (
        now.time_since_epoch ())
        .count ());
}

uint64_t current_tid ()
{
    return static_cast<uint64_t> (
      std::hash<std::thread::id> () (std::this_thread::get_id ()));
}

FILE *open_diag_stream (bool *should_close_);

void on_process_exit ()
{
    diag_state_t *const state = get_state ();
    state->stopping.store (true, std::memory_order_release);
    bool close_out = false;
    FILE *const out = open_diag_stream (&close_out);
    std::fprintf (
      out,
      "[zlink-diag] exit totals: watches_registered=%llu router_pipe_terms=%llu active_watches=%u\n",
      static_cast<unsigned long long> (
        state->total_watches_registered.load (std::memory_order_acquire)),
      static_cast<unsigned long long> (
        state->total_router_terms.load (std::memory_order_acquire)),
      static_cast<unsigned int> (
        g_watched_count.load (std::memory_order_acquire)));
    std::fflush (out);
    if (close_out)
        std::fclose (out);
}

void rebuild_watched_mailboxes_locked (diag_state_t *state_)
{
    uint32_t count = 0;
    size_t mb_idx = 0;
    for (size_t i = 0; i < watch_capacity; ++i) {
        if (!state_->watches[i].active)
            continue;
        ++count;
        if (state_->watches[i].router_mailbox && mb_idx < watch_capacity * 2)
            state_->watched_mailboxes[mb_idx++].store (
              state_->watches[i].router_mailbox, std::memory_order_release);
        if (state_->watches[i].peer_mailbox && mb_idx < watch_capacity * 2)
            state_->watched_mailboxes[mb_idx++].store (
              state_->watches[i].peer_mailbox, std::memory_order_release);
    }
    for (size_t j = mb_idx; j < watch_capacity * 2; ++j)
        state_->watched_mailboxes[j].store (NULL, std::memory_order_release);
    g_watched_count.store (count, std::memory_order_release);
}

bool is_watched_mailbox (diag_state_t *state_, const void *mailbox_)
{
    if (!mailbox_ || g_watched_count.load (std::memory_order_acquire) == 0)
        return false;
    for (size_t i = 0; i < watch_capacity * 2; ++i) {
        const void *const entry =
          state_->watched_mailboxes[i].load (std::memory_order_acquire);
        if (!entry)
            break;
        if (entry == mailbox_)
            return true;
    }
    return false;
}

const char *size_fmt_or_busy (size_t v_, char *buf_, size_t buf_sz_)
{
    if (v_ == static_cast<size_t> (-1))
        return "busy";
    std::snprintf (buf_, buf_sz_, "%zu", v_);
    return buf_;
}

FILE *open_diag_stream (bool *should_close_)
{
    *should_close_ = false;
    const char *path = std::getenv ("ZLINK_INPROC_TERM_DIAG_FILE");
    if (path && *path) {
        FILE *f = std::fopen (path, "a");
        if (f) {
            *should_close_ = true;
            return f;
        }
    }
    return stderr;
}

void print_pipe_line (FILE *out_,
                      const char *label_,
                      const void *ptr_,
                      const pipe_snapshot_t &p_)
{
    if (!p_.valid) {
        std::fprintf (out_, "[zlink-diag]   pipe[%s] ptr=%p (absent)\n",
                      label_, ptr_);
        return;
    }
    std::fprintf (
      out_,
      "[zlink-diag]   pipe[%s] ptr=%p state=%d delay=%d out_sync_locked=%d "
      "out_pipe=%d peer=%d sink=%d life_refs=%u life_term=%d "
      "in_pipe=%d in_c_nonnull=%d bind_tok=%llu written=%llu peer_read_pub=%llu "
      "cnt(ts=%llu tr=%llu as=%llu ar=%llu)\n",
      label_, ptr_, p_.state, p_.delay ? 1 : 0, p_.out_sync_locked ? 1 : 0,
      p_.out_pipe_nonnull ? 1 : 0, p_.peer_nonnull ? 1 : 0,
      p_.sink_nonnull ? 1 : 0, static_cast<unsigned int> (p_.lifetime_refs),
      p_.lifetime_terminal ? 1 : 0, p_.in_pipe_nonnull ? 1 : 0,
      p_.in_pipe_c_nonnull, static_cast<unsigned long long> (p_.binding_token),
      static_cast<unsigned long long> (p_.msgs_written),
      static_cast<unsigned long long> (p_.published_msgs_read),
      static_cast<unsigned long long> (p_.term_sent),
      static_cast<unsigned long long> (p_.term_rcvd),
      static_cast<unsigned long long> (p_.ack_sent),
      static_cast<unsigned long long> (p_.ack_rcvd));
}

void print_socket_line (FILE *out_,
                        const char *label_,
                        const void *ptr_,
                        const socket_snapshot_t &s_)
{
    if (!s_.valid) {
        std::fprintf (out_, "[zlink-diag]   sock[%s] ptr=%p (absent)\n",
                      label_, ptr_);
        return;
    }
    char att_buf[32];
    char out_buf[32];
    std::fprintf (
      out_,
      "[zlink-diag]   sock[%s] ptr=%p type=%d prog_lk=%d pipes_lk=%d "
      "async_active=%d quiesce_pend=%d quiesce_done=%d stop_req=%d retained=%d "
      "owner_refs=%u comp_refs=%u pending_acks=%d attached=%s out_pipes=%s "
      "deferred_head=%d cnt(ts=%llu tr=%llu as=%llu ar=%llu)\n",
      label_, ptr_, s_.socket_type, s_.progress_lock_acquired ? 1 : 0,
      s_.pipes_lock_acquired ? 1 : 0, s_.async_mailbox_active ? 1 : 0,
      s_.async_quiesce_pending ? 1 : 0, s_.async_quiesce_completed ? 1 : 0,
      s_.stop_requested ? 1 : 0, s_.retained ? 1 : 0,
      static_cast<unsigned int> (s_.owner_progress_refs),
      static_cast<unsigned int> (s_.completion_poller_refs),
      s_.has_pending_term_acks ? 1 : 0,
      size_fmt_or_busy (s_.attached_pipes_count, att_buf, sizeof (att_buf)),
      size_fmt_or_busy (s_.out_pipes_count, out_buf, sizeof (out_buf)),
      s_.deferred_term_head_nonnull ? 1 : 0,
      static_cast<unsigned long long> (s_.term_sent),
      static_cast<unsigned long long> (s_.term_rcvd),
      static_cast<unsigned long long> (s_.ack_sent),
      static_cast<unsigned long long> (s_.ack_rcvd));
}

void print_mailbox_line (FILE *out_,
                         const char *label_,
                         const void *ptr_,
                         const mailbox_snapshot_t &m_)
{
    if (!m_.valid) {
        std::fprintf (out_, "[zlink-diag]   mb[%s] ptr=%p (absent)\n",
                      label_, ptr_);
        return;
    }
    const int64_t unread =
      static_cast<int64_t> (m_.enqueued) - static_cast<int64_t> (m_.dequeued);
    const int64_t term_u =
      static_cast<int64_t> (m_.term_enq) - static_cast<int64_t> (m_.term_deq);
    const int64_t ack_u =
      static_cast<int64_t> (m_.ack_enq) - static_cast<int64_t> (m_.ack_deq);
    std::fprintf (
      out_,
      "[zlink-diag]   mb[%s] ptr=%p sync_lk=%d io_ctx=%d handler=%d sched=%d "
      "active=%d c_nonnull=%d last_cpipe=%d hint=%d prim_req=%d sigs=%zu "
      "enq=%llu deq=%llu unread=%lld term(e=%llu d=%llu u=%lld) "
      "ack(e=%llu d=%llu u=%lld) last_flush_ok=%d last_send=%d last_recv=%d\n",
      label_, ptr_, m_.sync_locked ? 1 : 0, m_.io_context_nonnull ? 1 : 0,
      m_.handler_nonnull ? 1 : 0, m_.scheduled ? 1 : 0, m_.active ? 1 : 0,
      m_.c_nonnull, m_.last_cpipe_has_data, m_.command_pending_hint ? 1 : 0,
      m_.primary_signaler_required ? 1 : 0, m_.signalers_size,
      static_cast<unsigned long long> (m_.enqueued),
      static_cast<unsigned long long> (m_.dequeued),
      static_cast<long long> (unread),
      static_cast<unsigned long long> (m_.term_enq),
      static_cast<unsigned long long> (m_.term_deq),
      static_cast<long long> (term_u),
      static_cast<unsigned long long> (m_.ack_enq),
      static_cast<unsigned long long> (m_.ack_deq),
      static_cast<long long> (ack_u), m_.last_flush_ok, m_.last_send_cmd,
      m_.last_recv_cmd);
}

int unread_flag (const mailbox_snapshot_t &m_)
{
    if (!m_.valid)
        return -1;
    if (m_.enqueued > m_.dequeued)
        return 1;
    if (m_.c_nonnull > 0 || m_.last_cpipe_has_data > 0)
        return 1;
    return 0;
}

void emit_dump (diag_state_t *state_, const dump_bundle_t &b_)
{
    trace_entry_t entries[ring_dump_limit];
    size_t count = 0;
    {
        std::lock_guard<std::mutex> lock (state_->ring_mu);
        const uint64_t total = state_->ring_seq;
        const size_t avail = total < ring_capacity ? static_cast<size_t> (total)
                                                   : ring_capacity;
        count = avail < ring_dump_limit ? avail : ring_dump_limit;
        const uint64_t start_seq = total - count;
        for (size_t i = 0; i < count; ++i)
            entries[i] = state_->ring[(start_seq + i) % ring_capacity];
    }

    const int64_t r_term_u =
      b_.r_mb.valid
        ? static_cast<int64_t> (b_.r_mb.term_enq)
            - static_cast<int64_t> (b_.r_mb.term_deq)
        : -1;
    const int64_t r_ack_u =
      b_.r_mb.valid
        ? static_cast<int64_t> (b_.r_mb.ack_enq)
            - static_cast<int64_t> (b_.r_mb.ack_deq)
        : -1;
    const int64_t d_term_u =
      b_.d_mb.valid
        ? static_cast<int64_t> (b_.d_mb.term_enq)
            - static_cast<int64_t> (b_.d_mb.term_deq)
        : -1;
    const int64_t d_ack_u =
      b_.d_mb.valid
        ? static_cast<int64_t> (b_.d_mb.ack_enq)
            - static_cast<int64_t> (b_.d_mb.ack_deq)
        : -1;

    bool close_out = false;
    FILE *const out = open_diag_stream (&close_out);

    std::fprintf (
      out,
      "[zlink-diag] === SUMMARY elapsed_ms=%llu owner_is_router=%d "
      "mb_unread(L=%d c=%d term_u=%lld ack_u=%lld | P=%d c=%d term_u=%lld ack_u=%lld) "
      "cnt(Lp:ts=%llu/tr=%llu/as=%llu/ar=%llu Pp:ts=%llu/tr=%llu/as=%llu/ar=%llu "
      "Ls:ts=%llu/tr=%llu/as=%llu/ar=%llu Ps:ts=%llu/tr=%llu/as=%llu/ar=%llu) ===\n",
      static_cast<unsigned long long> (b_.elapsed_ms),
      b_.is_router_owner ? 1 : 0, unread_flag (b_.r_mb), b_.r_mb.c_nonnull,
      static_cast<long long> (r_term_u), static_cast<long long> (r_ack_u),
      unread_flag (b_.d_mb), b_.d_mb.c_nonnull,
      static_cast<long long> (d_term_u), static_cast<long long> (d_ack_u),
      static_cast<unsigned long long> (b_.r_pipe.term_sent),
      static_cast<unsigned long long> (b_.r_pipe.term_rcvd),
      static_cast<unsigned long long> (b_.r_pipe.ack_sent),
      static_cast<unsigned long long> (b_.r_pipe.ack_rcvd),
      static_cast<unsigned long long> (b_.d_pipe.term_sent),
      static_cast<unsigned long long> (b_.d_pipe.term_rcvd),
      static_cast<unsigned long long> (b_.d_pipe.ack_sent),
      static_cast<unsigned long long> (b_.d_pipe.ack_rcvd),
      static_cast<unsigned long long> (b_.r_sock.term_sent),
      static_cast<unsigned long long> (b_.r_sock.term_rcvd),
      static_cast<unsigned long long> (b_.r_sock.ack_sent),
      static_cast<unsigned long long> (b_.r_sock.ack_rcvd),
      static_cast<unsigned long long> (b_.d_sock.term_sent),
      static_cast<unsigned long long> (b_.d_sock.term_rcvd),
      static_cast<unsigned long long> (b_.d_sock.ack_sent),
      static_cast<unsigned long long> (b_.d_sock.ack_rcvd));

    print_pipe_line (out, "local", b_.router_pipe, b_.r_pipe);
    print_pipe_line (out, "peer", b_.peer_pipe, b_.d_pipe);
    print_socket_line (out, "local", b_.router_socket, b_.r_sock);
    print_socket_line (out, "peer", b_.peer_socket, b_.d_sock);
    print_mailbox_line (out, "local", b_.router_mailbox, b_.r_mb);
    print_mailbox_line (out, "peer", b_.peer_mailbox, b_.d_mb);

    std::fprintf (out, "[zlink-diag]   trace (last %zu events):\n", count);
    for (size_t i = 0; i < count; ++i) {
        const trace_entry_t &e = entries[i];
        std::fprintf (
          out,
          "[zlink-diag]   #%llu t=%llu tid=%llx ev=%s p1=%p p2=%p v1=%lld v2=%lld v3=%lld\n",
          static_cast<unsigned long long> (e.seq),
          static_cast<unsigned long long> (e.ts_ms),
          static_cast<unsigned long long> (e.tid), e.event ? e.event : "?",
          e.ptr1, e.ptr2, static_cast<long long> (e.v1),
          static_cast<long long> (e.v2), static_cast<long long> (e.v3));
    }
    std::fprintf (out, "[zlink-diag] === END ===\n");
    std::fflush (out);
    if (close_out)
        std::fclose (out);
}

void watchdog_main ()
{
    diag_state_t *const state = get_state ();
    {
        bool close_out = false;
        FILE *const out = open_diag_stream (&close_out);
        std::fprintf (out, "[zlink-diag] watchdog started\n");
        std::fflush (out);
        if (close_out)
            std::fclose (out);
    }
    while (!state->stopping.load (std::memory_order_acquire)) {
        std::this_thread::sleep_for (
          std::chrono::milliseconds (watchdog_poll_ms));
        if (state->stopping.load (std::memory_order_acquire))
            break;

        const uint64_t now = steady_now_ms ();
        dump_bundle_t bundle;
        bool have_dump = false;
        {
            std::lock_guard<std::mutex> lock (state->table_mu);
            for (size_t i = 0; i < watch_capacity; ++i) {
                watch_entry_t &w = state->watches[i];
                if (!w.active || w.dumped)
                    continue;
                if (now < w.start_ms || now - w.start_ms < dump_threshold_ms)
                    continue;
                w.dumped = true;
                bundle.elapsed_ms = now - w.start_ms;
                bundle.start_ms = w.start_ms;
                bundle.now_ms = now;
                bundle.is_router_owner = w.is_router_owner;
                bundle.router_pipe = w.router_pipe;
                bundle.peer_pipe = w.peer_pipe;
                bundle.router_socket = w.router_socket;
                bundle.peer_socket = w.peer_socket;
                bundle.router_mailbox = w.router_mailbox;
                bundle.peer_mailbox = w.peer_mailbox;
                if (w.router_pipe)
                    fill_pipe_snapshot (w.router_pipe, &bundle.r_pipe);
                if (w.peer_pipe)
                    fill_pipe_snapshot (w.peer_pipe, &bundle.d_pipe);
                if (w.router_socket)
                    fill_socket_snapshot (w.router_socket, &bundle.r_sock);
                if (w.peer_socket)
                    fill_socket_snapshot (w.peer_socket, &bundle.d_sock);
                if (w.router_mailbox)
                    fill_mailbox_snapshot (
                      const_cast<mailbox_t *> (
                        static_cast<const mailbox_t *> (w.router_mailbox)),
                      &bundle.r_mb);
                if (w.peer_mailbox)
                    fill_mailbox_snapshot (
                      const_cast<mailbox_t *> (
                        static_cast<const mailbox_t *> (w.peer_mailbox)),
                      &bundle.d_mb);
                have_dump = true;
                break;
            }
        }
        if (have_dump)
            emit_dump (state, bundle);
    }
}

void ensure_watchdog_started (diag_state_t *state_)
{
    if (state_->watchdog_started.load (std::memory_order_acquire))
        return;
    bool expected = false;
    if (!state_->watchdog_started.compare_exchange_strong (
          expected, true, std::memory_order_acq_rel))
        return;
    std::atexit (&on_process_exit);
    std::thread (watchdog_main).detach ();
}
}

bool init_enabled_state ()
{
    const char *env = std::getenv ("ZLINK_INPROC_TERM_DIAG");
    const bool on = env != NULL && std::strcmp (env, "1") == 0;
    g_enabled_state.store (on ? 1 : 0, std::memory_order_release);
    return on;
}

void trace_event (const char *event_,
                  const void *ptr1_,
                  const void *ptr2_,
                  int64_t v1_,
                  int64_t v2_,
                  int64_t v3_)
{
    if (!enabled ())
        return;
    diag_state_t *const state = get_state ();
    const uint64_t ts = steady_now_ms ();
    const uint64_t tid = current_tid ();
    std::lock_guard<std::mutex> lock (state->ring_mu);
    const uint64_t seq = state->ring_seq++;
    trace_entry_t &slot = state->ring[seq % ring_capacity];
    slot.seq = seq;
    slot.ts_ms = ts;
    slot.tid = tid;
    slot.ptr1 = ptr1_;
    slot.ptr2 = ptr2_;
    slot.event = event_;
    slot.v1 = v1_;
    slot.v2 = v2_;
    slot.v3 = v3_;
}

void trace_mailbox (const void *mailbox_,
                    const char *event_,
                    int64_t v1_,
                    int64_t v2_,
                    int64_t v3_)
{
    if (!enabled ())
        return;
    diag_state_t *const state = get_state ();
    if (!is_watched_mailbox (state, mailbox_))
        return;
    trace_event (event_, mailbox_, NULL, v1_, v2_, v3_);
}

void register_watch (pipe_t *router_pipe_,
                     pipe_t *peer_pipe_,
                     socket_base_t *router_socket_,
                     socket_base_t *peer_socket_,
                     const void *router_mailbox_,
                     const void *peer_mailbox_,
                     bool is_router_owner_)
{
    if (!enabled () || !router_pipe_)
        return;
    diag_state_t *const state = get_state ();
    ensure_watchdog_started (state);
    state->total_watches_registered.fetch_add (1, std::memory_order_relaxed);
    const uint64_t now = steady_now_ms ();
    std::lock_guard<std::mutex> lock (state->table_mu);
    size_t target = watch_capacity;
    for (size_t i = 0; i < watch_capacity; ++i) {
        if (state->watches[i].active
            && state->watches[i].router_pipe == router_pipe_) {
            target = i;
            break;
        }
        if (!state->watches[i].active && target == watch_capacity)
            target = i;
    }
    if (target == watch_capacity)
        return;
    watch_entry_t &w = state->watches[target];
    w.active = true;
    w.dumped = false;
    w.is_router_owner = is_router_owner_;
    w.start_ms = now;
    w.router_pipe = router_pipe_;
    w.peer_pipe = peer_pipe_;
    w.router_socket = router_socket_;
    w.peer_socket = peer_socket_;
    w.router_mailbox = router_mailbox_;
    w.peer_mailbox = peer_mailbox_;
    rebuild_watched_mailboxes_locked (state);
}

void on_router_pipe_terminated (pipe_t *pipe_,
                                socket_base_t *router_socket_,
                                bool found_in_out_pipes_,
                                bool selected_route_lost_)
{
    if (!enabled ())
        return;
    trace_event ("router_xsocket_term", pipe_, router_socket_,
                 found_in_out_pipes_ ? 1 : 0, selected_route_lost_ ? 1 : 0, 0);
    diag_state_t *const state = get_state ();
    state->total_router_terms.fetch_add (1, std::memory_order_relaxed);
    std::lock_guard<std::mutex> lock (state->table_mu);
    bool changed = false;
    for (size_t i = 0; i < watch_capacity; ++i) {
        watch_entry_t &w = state->watches[i];
        if (!w.active)
            continue;
        if (w.router_pipe == pipe_
            || (w.peer_pipe == pipe_ && !w.is_router_owner)) {
            std::memset (&w, 0, sizeof (w));
            changed = true;
        }
    }
    if (changed)
        rebuild_watched_mailboxes_locked (state);
}

void unregister_pipe (pipe_t *pipe_)
{
    if (!enabled () || !pipe_)
        return;
    if (g_watched_count.load (std::memory_order_acquire) == 0)
        return;
    diag_state_t *const state = get_state ();
    std::lock_guard<std::mutex> lock (state->table_mu);
    bool changed = false;
    for (size_t i = 0; i < watch_capacity; ++i) {
        watch_entry_t &w = state->watches[i];
        if (!w.active)
            continue;
        if (w.router_pipe == pipe_) {
            std::memset (&w, 0, sizeof (w));
            changed = true;
        } else if (w.peer_pipe == pipe_) {
            w.peer_pipe = NULL;
        }
    }
    if (changed)
        rebuild_watched_mailboxes_locked (state);
}

void unregister_socket (socket_base_t *socket_)
{
    if (!enabled () || !socket_)
        return;
    if (g_watched_count.load (std::memory_order_acquire) == 0)
        return;
    diag_state_t *const state = get_state ();
    std::lock_guard<std::mutex> lock (state->table_mu);
    bool changed = false;
    for (size_t i = 0; i < watch_capacity; ++i) {
        watch_entry_t &w = state->watches[i];
        if (!w.active)
            continue;
        if (w.router_socket == socket_) {
            std::memset (&w, 0, sizeof (w));
            changed = true;
        } else if (w.peer_socket == socket_) {
            w.peer_socket = NULL;
            w.peer_mailbox = NULL;
            changed = true;
        }
    }
    if (changed)
        rebuild_watched_mailboxes_locked (state);
}
}
}
