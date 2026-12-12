/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_WAKE_TRACE_HPP_INCLUDED
#define ZLINK_WAKE_TRACE_HPP_INCLUDED

//  Test-build-only trace of the byte-credit wake chain (app reader ledger ->
//  activate_write -> mailbox -> I/O owner -> pipe -> session -> engine -> TCP
//  read). Used by the wake-invariant failure dump to show, per connection, the
//  time order in which the chain steps ran.
//
//  The whole facility exists only when ZLINK_BUILD_TESTS is defined. In every
//  other build ZLINK_WAKE_TRACE expands to nothing and no symbol is emitted.
//
//  Cost of one record on the pass path: one steady_clock read, one relaxed
//  fetch_add on a global index, seven plain stores into a 64-byte slot and one
//  release store of the slot sequence. No lock, no allocation. The ring has a
//  fixed size; old slots are overwritten. The dump reader only runs after the
//  test has decided it failed.

#ifdef ZLINK_BUILD_TESTS

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>

namespace zlink
{
namespace wake_trace
{
enum event_t
{
    //  1. app reader ledger published, waiter observation, activate_write
    //  sent or not. obj=reader pipe, gen=in_generation,
    //  a=bytes_read, b=_last_credit_bytes_read before, c=flag bits (see
    //  credit_flags_t).
    ev_reader_credit = 1,
    //  2. send_pipe_command for activate_write. obj=destination pipe, gen,
    //  a=bytes_read, b=1 if dispatched inline else 0, c=1 if lifetime ref
    //  taken (command prepared) else 0.
    ev_send_activate_write = 2,
    //  mailbox_t::send of an activate_write. obj=destination pipe,
    //  a=flush() result, b=_scheduled before, c=pending hint
    //  before.
    ev_mailbox_send = 3,
    //  mailbox post of the owner callback (_scheduled false->true).
    //  obj=mailbox.
    ev_mailbox_post = 4,
    //  3. owner callback start. obj=mailbox.
    ev_io_callback_begin = 5,
    //  dispatch of an activate_write on the I/O owner. obj=destination pipe.
    ev_io_dispatch_begin = 6,
    ev_io_dispatch_end = 7,
    //  EAGAIN then reschedule_if_needed. obj=mailbox, a=1 if more data found
    //  (callback continues), 0 if the callback ends.
    ev_io_reschedule = 8,
    //  4. pipe_t::process_activate_write result. obj=writer pipe,
    //  gen=command generation, a=bytes_read from the command, b=local
    //  _out_generation, c=flag bits (see aw_flags_t).
    ev_pipe_activate_write = 9,
    //  5. session_base_t::write_activated. obj=pipe, a=_pipe==pipe,
    //  b=engine present.
    ev_session_restart_input = 10,
    //  engine restart_input_internal: obj=engine, a=stop reason before,
    //  b=stop reason after retry_stopped_message, c=drain_result.
    ev_engine_restart = 11,
    //  decoder admission retry: obj=engine, a=admission rc, b=errno.
    ev_engine_retry_admission = 12,
    //  TCP read submitted / not submitted. obj=engine, a=1 submitted,
    //  b=read size or reason code when not submitted, c=stop reason.
    ev_engine_read_submit = 13,
    //  TCP read completion. obj=engine, a=bytes, b=error value (0 = ok).
    ev_engine_read_complete = 14,
    //  Socket-level handoff after pipe activation, token publication and
    //  completion mailbox signal. obj=socket, publish a=number published.
    ev_socket_write_activated = 15,
    ev_writable_publish = 16,
    ev_writable_signal = 17,
    //  Size-aware HWM refusal after the peer snapshot recheck. obj=writer pipe,
    //  a=required bytes, b=bytes written, c=cached peer bytes read.
    ev_credit_wait_refused = 18,

    //  --- I/O loop, Asio scheduler and kqueue reactor probe (#110 probe 5) ---
    //  ZLink loop (asio_poller.cpp). obj=poller.
    //  loop turn start: a=turn counter.
    ev_loop_turn_begin = 20,
    //  execute_timers returned: a=timeout ms (0 = none).
    ev_loop_timers_return = 21,
    //  io_context.poll() returned: a=handlers processed.
    ev_loop_poll_return = 22,
    //  run_for entered: a=ms passed.  [kept in min level]
    ev_loop_run_for_enter = 23,
    //  run_for returned: a=handlers processed.  [kept in min level]
    ev_loop_run_for_return = 24,
    //  poller start map (once): obj=poller, gen=io_context, a=scheduler,
    //  b=reactor, c=pthread id of the I/O thread.
    ev_loop_map = 25,
    //  Asio scheduler (event numbers shared with zlink_wake_probe.hpp).
    //  Queue insert from a non-owner thread: obj=scheduler,
    //  a=kind (0 immediate, 1 deferred), b=queue was empty before the insert,
    //  c=bit0 stopped_, bit1 task_interrupted_.
    ev_sched_post = 30,
    //  wake_one_thread_and_unlock: obj=scheduler,
    //  a=1 woke an idle thread via wakeup_event, 2 called task_->interrupt(),
    //  3 nothing to do (task already interrupted or no task),
    //  b=task_interrupted_ before (a=2/3 only), c=has task_.
    ev_sched_wake = 31,
    //  Operation popped: obj=scheduler, a=0 task marker, 1 handler,
    //  b=more handlers left, c=caller (0 run_one, 1 wait_one, 2 poll_one).
    ev_sched_pop = 32,
    //  wait_one blocked on wakeup_event: obj=scheduler, a=usec.
    ev_sched_wait_enter = 33,
    //  wait_one resumed: obj=scheduler, a=queue empty.
    ev_sched_wait_return = 34,
    //  reactor task run entered: obj=scheduler, gen=reactor, a=usec argument
    //  (-1 = unbounded), c=caller.
    ev_sched_task_enter = 35,
    //  reactor task run returned: obj=scheduler, gen=reactor, c=caller.
    ev_sched_task_return = 36,
    //  kqueue_reactor::run kevent entered: obj=reactor, a=timeout sec
    //  (-1 = infinite), b=timeout nsec, c=usec argument.  [kept in min level]
    ev_kevent_enter = 37,
    //  kevent returned: obj=reactor, a=return value, b=errno (0 if >=0).
    //  [kept in min level]
    ev_kevent_return = 38,
    //  interrupter event seen (reset called): obj=reactor.
    ev_kevent_interrupt = 39,
    //  get_timeout result: obj=reactor, a=usec argument, b=sec, c=nsec.
    ev_get_timeout = 40,
    //  pipe_select_interrupter::interrupt write: obj=interrupter,
    //  a=write result, b=errno (0 if >=0).
    ev_interrupt_write = 41
};

enum credit_flags_t
{
    cf_delta_positive = 1,
    cf_writer_waiting = 2,
    cf_lwm_reached = 4,
    cf_waiter_lwm_reached = 8,
    cf_blocked_writer_drained = 16,
    cf_credit_boundary = 32,
    cf_sent = 64
};

enum aw_flags_t
{
    af_generation_match = 1,
    af_hold = 2,
    af_state_active = 4,
    af_hwm_ok = 8,
    af_out_active_before = 16,
    af_cas_succeeded = 32,
    af_remote_flow_blocked = 64,
    af_notify = 128,
    af_correlation_pending = 256
};

struct alignas (64) slot_t
{
    std::atomic<uint64_t> seq;  //  1-based record number; written last
    std::atomic<uint64_t> ns;   //  steady_clock ticks (ns) since its epoch
    std::atomic<uint64_t> obj;
    std::atomic<uint64_t> gen;
    std::atomic<uint64_t> a;
    std::atomic<uint64_t> b;
    std::atomic<uint64_t> c;
    std::atomic<uint32_t> event;
    std::atomic<uint32_t> thread;  //  address of a thread_local, a per-thread tag
};

const size_t ring_size = 1u << 16;  //  64 Ki slots * 64 B = 4 MiB, fixed

inline slot_t g_ring[ring_size];
inline std::atomic<uint64_t> g_next (0);

//  Last Asio kqueue write-filter change, indexed by live process fd.
//  Bit 0 = observed, bit 1 = reactor has a write filter, higher bits = errno.
constexpr int kqueue_fd_limit = 65536;
inline std::atomic<uint32_t> g_kqueue_write[kqueue_fd_limit] = {};

//  --- Per-I/O-thread phase slots (#110 probe 6) ---
//  One slot per asio_poller_t (index taken at loop start). Always updated,
//  whatever the ring level, so a dump can tell where each I/O thread is even
//  when the level filter dropped its ring records. All fields are relaxed
//  atomics written only by the owning thread; the dump thread only reads.
//  phase: 0 idle top of loop, 1 execute_timers, 2 io_context.poll(),
//  3 io_context.run_for (before/after kevent, incl. blocked on the wakeup
//  event), 4 inside kevent, 5 after kevent returned (reactor processing),
//  6 running a handler (scheduler completing an op), 7 mailbox callback.
const size_t phase_slots = 64;

struct alignas (64) phase_slot_t
{
    std::atomic<uint32_t> used;  //  1 once registered
    std::atomic<uint32_t> thread;  //  same tag as slot_t::thread
    std::atomic<const void *> poller;
    std::atomic<uint32_t> phase;
    std::atomic<uint64_t> phase_ns;
    std::atomic<int64_t> kevent_timeout_ns;  //  -1 = infinite
    std::atomic<uint64_t> kevent_enter_ns;
    std::atomic<uint64_t> last_ring_seq;
    std::atomic<uint64_t> loop_turns;
    //  complete function of the op run in phase 6 (scheduler_operation::func_)
    std::atomic<const void *> handler_fn;
};

inline phase_slot_t g_phase[phase_slots];
inline std::atomic<uint32_t> g_phase_next (0);

inline uint32_t this_thread_tag ()
{
    static thread_local char thread_tag;
    return static_cast<uint32_t> (reinterpret_cast<uintptr_t> (&thread_tag)
                                  >> 4);
}

inline phase_slot_t *&this_phase_slot ()
{
    static thread_local phase_slot_t *slot = NULL;
    return slot;
}

inline uint64_t now_ns ()
{
    return static_cast<uint64_t> (
      std::chrono::duration_cast<std::chrono::nanoseconds> (
        std::chrono::steady_clock::now ().time_since_epoch ())
        .count ());
}

//  Called once by the I/O thread at loop start (the loop_map spot).
inline void phase_register (const void *poller_)
{
    const uint32_t i = g_phase_next.fetch_add (1, std::memory_order_relaxed);
    if (i >= phase_slots)
        return;
    phase_slot_t &s = g_phase[i];
    s.thread.store (this_thread_tag (), std::memory_order_relaxed);
    s.poller.store (poller_, std::memory_order_relaxed);
    s.phase.store (0, std::memory_order_relaxed);
    s.phase_ns.store (now_ns (), std::memory_order_relaxed);
    s.kevent_timeout_ns.store (-1, std::memory_order_relaxed);
    s.kevent_enter_ns.store (0, std::memory_order_relaxed);
    s.last_ring_seq.store (0, std::memory_order_relaxed);
    s.loop_turns.store (0, std::memory_order_relaxed);
    s.handler_fn.store (NULL, std::memory_order_relaxed);
    s.used.store (1, std::memory_order_release);
    this_phase_slot () = &s;
}

//  Returns the previous phase (0 if this thread has no slot).
inline uint32_t phase_set (uint32_t phase_)
{
    phase_slot_t *s = this_phase_slot ();
    if (!s)
        return 0;
    const uint32_t old = s->phase.load (std::memory_order_relaxed);
    s->phase.store (phase_, std::memory_order_relaxed);
    s->phase_ns.store (now_ns (), std::memory_order_relaxed);
    return old;
}

//  Phase 6 entry: also records the op's complete function. Returns the
//  previous phase.
inline uint32_t phase_set_handler (uint32_t phase_, const void *fn_)
{
    phase_slot_t *s = this_phase_slot ();
    if (!s)
        return 0;
    s->handler_fn.store (fn_, std::memory_order_relaxed);
    const uint32_t old = s->phase.load (std::memory_order_relaxed);
    s->phase.store (phase_, std::memory_order_relaxed);
    s->phase_ns.store (now_ns (), std::memory_order_relaxed);
    return old;
}

inline void phase_kevent_enter (int64_t timeout_ns_)
{
    phase_slot_t *s = this_phase_slot ();
    if (!s)
        return;
    const uint64_t ns = now_ns ();
    s->kevent_timeout_ns.store (timeout_ns_, std::memory_order_relaxed);
    s->kevent_enter_ns.store (ns, std::memory_order_relaxed);
    s->phase.store (4, std::memory_order_relaxed);
    s->phase_ns.store (ns, std::memory_order_relaxed);
}

inline void phase_turn ()
{
    phase_slot_t *s = this_phase_slot ();
    if (s)
        s->loop_turns.store (
          s->loop_turns.load (std::memory_order_relaxed) + 1,
          std::memory_order_relaxed);
}

//  ZLINK_TEST_WAKE_LOOP_LEVEL=min keeps only the four loop/kevent boundary
//  events (run_for enter/return, kevent enter/return) of the loop probe.
//  Read once at process start; later checks are one relaxed load.
inline int read_loop_level ()
{
    const char *v = std::getenv ("ZLINK_TEST_WAKE_LOOP_LEVEL");
    return (v && std::strcmp (v, "min") == 0) ? 1 : 0;
}
inline std::atomic<int> g_loop_level (read_loop_level ());

inline bool loop_event_kept (uint32_t event_)
{
    if (g_loop_level.load (std::memory_order_relaxed) == 0)
        return true;
    return event_ == ev_loop_map || event_ == ev_loop_map || event_ == ev_loop_run_for_enter
           || event_ == ev_loop_run_for_return
           || event_ == ev_kevent_enter || event_ == ev_kevent_return;
}

//  --- Syscall timing (#110 probe 8) ---
//  Separate lock-free ring for calls over the threshold (default 100 ms,
//  ZLINK_TEST_WAKE_SLOW_MS overrides for local runs) and striped counters for
//  every call. Written by I/O threads; read once at process end.
enum syscall_kind_t
{
    sys_recvmsg = 0,
    sys_recv = 1,
    sys_recvfrom = 2,
    sys_sendmsg = 3,
    sys_send = 4,
    sys_sendto = 5,
    sys_kevent = 6,
    sys_epoll_wait = 7,
    sys_kinds = 8
};

struct alignas (64) syscall_slot_t
{
    std::atomic<uint64_t> seq;  //  1-based, written last
    uint64_t start_ns;
    uint64_t dur_ns;
    int64_t result;
    int64_t aux;  //  kevent/epoll timeout ns, -1 infinite, 0 n/a
    uint32_t bytes;
    int32_t fd;
    int32_t err;
    uint32_t kind;
    uint32_t thread;
};

const size_t syscall_ring_size = 1u << 12;
inline syscall_slot_t g_syscall_ring[syscall_ring_size];
inline std::atomic<uint64_t> g_syscall_slow_next (0);

const size_t syscall_stripes = 16;
struct alignas (64) syscall_stripe_t
{
    std::atomic<uint64_t> calls[sys_kinds];
    std::atomic<uint64_t> total_ns[sys_kinds];
    std::atomic<uint64_t> over[sys_kinds];
    std::atomic<uint64_t> max_ns[sys_kinds];
};
inline syscall_stripe_t g_syscall_stripe[syscall_stripes];

inline uint64_t read_slow_threshold_ns ()
{
    const char *v = std::getenv ("ZLINK_TEST_WAKE_SLOW_MS");
    const long ms = (v && *v) ? std::atol (v) : 100;
    return static_cast<uint64_t> (ms > 0 ? ms : 100) * 1000000ull;
}
inline const uint64_t g_slow_threshold_ns = read_slow_threshold_ns ();

inline void syscall_record (uint32_t kind_, int fd_, uint64_t bytes_,
                            int64_t result_, int err_, uint64_t start_ns_,
                            int64_t aux_)
{
    const uint64_t dur = now_ns () - start_ns_;
    const uint32_t tag = this_thread_tag ();
    syscall_stripe_t &st = g_syscall_stripe[tag & (syscall_stripes - 1)];
    st.calls[kind_].fetch_add (1, std::memory_order_relaxed);
    st.total_ns[kind_].fetch_add (dur, std::memory_order_relaxed);
    uint64_t prev = st.max_ns[kind_].load (std::memory_order_relaxed);
    while (dur > prev
           && !st.max_ns[kind_].compare_exchange_weak (
                prev, dur, std::memory_order_relaxed)) {
    }
    const uint64_t allowance = aux_ > 0 ? static_cast<uint64_t> (aux_) : 0;
    if (dur <= g_slow_threshold_ns + allowance)
        return;
    st.over[kind_].fetch_add (1, std::memory_order_relaxed);
    const uint64_t n =
      g_syscall_slow_next.fetch_add (1, std::memory_order_relaxed);
    syscall_slot_t &s = g_syscall_ring[n & (syscall_ring_size - 1)];
    s.seq.store (0, std::memory_order_relaxed);
    s.start_ns = start_ns_;
    s.dur_ns = dur;
    s.result = result_;
    s.aux = aux_;
    s.bytes = static_cast<uint32_t> (bytes_);
    s.fd = fd_;
    s.err = err_;
    s.kind = kind_;
    s.thread = tag;
    s.seq.store (n + 1, std::memory_order_release);
}

inline void record (event_t event_, const void *obj_, uint64_t gen_,
                    uint64_t a_, uint64_t b_, uint64_t c_)
{
    const uint64_t ns = now_ns ();
    const uint64_t n = g_next.fetch_add (1, std::memory_order_relaxed);
    slot_t &s = g_ring[n & (ring_size - 1)];
    s.seq.store (0, std::memory_order_relaxed);
    //  If a reader sees new payload, its acquire fence also sees this slot
    //  invalidation before it rechecks the sequence.
    std::atomic_thread_fence (std::memory_order_release);
    s.ns.store (ns, std::memory_order_relaxed);
    s.obj.store (reinterpret_cast<uintptr_t> (obj_), std::memory_order_relaxed);
    s.gen.store (gen_, std::memory_order_relaxed);
    s.a.store (a_, std::memory_order_relaxed);
    s.b.store (b_, std::memory_order_relaxed);
    s.c.store (c_, std::memory_order_relaxed);
    s.event.store (static_cast<uint32_t> (event_), std::memory_order_relaxed);
    s.thread.store (this_thread_tag (), std::memory_order_relaxed);
    s.seq.store (n + 1, std::memory_order_release);
    if (phase_slot_t *ps = this_phase_slot ())
        ps->last_ring_seq.store (n + 1, std::memory_order_relaxed);
}
}
}

//  Loop-probe records (events 20..41): subject to the level filter.
#define ZLINK_WAKE_LOOP(event_, obj_, gen_, a_, b_, c_)                       \
    do {                                                                      \
        if (::zlink::wake_trace::loop_event_kept (                            \
              ::zlink::wake_trace::event_))                                   \
            ::zlink::wake_trace::record (::zlink::wake_trace::event_, (obj_), \
                                         static_cast<uint64_t> (gen_),        \
                                         static_cast<uint64_t> (a_),          \
                                         static_cast<uint64_t> (b_),          \
                                         static_cast<uint64_t> (c_));         \
    } while (0)

//  Phase slot updates (always on in ZLINK_BUILD_TESTS, independent of level).
#define ZLINK_WAKE_PHASE(phase_) ((void) ::zlink::wake_trace::phase_set (phase_))
#define ZLINK_WAKE_PHASE_TURN() ::zlink::wake_trace::phase_turn ()
#define ZLINK_WAKE_PHASE_SAVE(var_, phase_)                                   \
    const uint32_t var_ = ::zlink::wake_trace::phase_set (phase_)
#define ZLINK_WAKE_PHASE_RESTORE(var_)                                        \
    ((void) ::zlink::wake_trace::phase_set (var_))

#define ZLINK_WAKE_TRACE(event_, obj_, gen_, a_, b_, c_)                      \
    ::zlink::wake_trace::record (::zlink::wake_trace::event_, (obj_),         \
                                 static_cast<uint64_t> (gen_),                \
                                 static_cast<uint64_t> (a_),                  \
                                 static_cast<uint64_t> (b_),                  \
                                 static_cast<uint64_t> (c_))
#else
#define ZLINK_WAKE_PHASE(phase_) ((void) 0)
#define ZLINK_WAKE_PHASE_TURN() ((void) 0)
#define ZLINK_WAKE_PHASE_SAVE(var_, phase_) const unsigned var_ = 0
#define ZLINK_WAKE_PHASE_RESTORE(var_) ((void) var_)
#define ZLINK_WAKE_TRACE(event_, obj_, gen_, a_, b_, c_) ((void) 0)
#define ZLINK_WAKE_LOOP(event_, obj_, gen_, a_, b_, c_) ((void) 0)
#endif

#endif
