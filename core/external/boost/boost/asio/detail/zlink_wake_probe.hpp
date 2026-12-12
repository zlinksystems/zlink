//
// detail/zlink_wake_probe.hpp
//
// ZLink test-build-only probe hook (not part of upstream Asio). With
// ZLINK_BUILD_TESTS defined (only the test-core target and the wake dump
// translation unit define it) ZLINK_ASIO_PROBE records one event into the
// ZLink wake-trace ring through a single C-linkage function defined in
// core/src/runtime/core/wake_trace.cpp. In every other build it is a no-op.
//

#ifndef ZLINK_BOOST_ASIO_DETAIL_WAKE_PROBE_HPP
#define ZLINK_BOOST_ASIO_DETAIL_WAKE_PROBE_HPP

#ifdef ZLINK_BUILD_TESTS

#include <cerrno>

extern "C" void zlink_wake_loop_record (unsigned event_,
                                        const void *obj_,
                                        unsigned long long gen_,
                                        unsigned long long a_,
                                        unsigned long long b_,
                                        unsigned long long c_);

//  Phase slot of the calling I/O thread (no-op on threads without one).
//  Returns the previous phase. kevent_timeout_ns is only used with phase 4
//  (kevent entered; -1 = infinite).
extern "C" unsigned zlink_wake_phase (unsigned phase_,
                                      long long kevent_timeout_ns_);

//  Same as zlink_wake_phase, also stores the op's complete function pointer
//  (phase 6 entry).
extern "C" unsigned zlink_wake_phase_handler (unsigned phase_, const void *fn_);
extern "C" void zlink_wake_kqueue_write (int fd_, bool registered_, int error_);

#define ZLINK_ASIO_KQUEUE_WRITE(fd_, registered_, rc_) \
    ::zlink_wake_kqueue_write ((fd_), (registered_), (rc_) == -1 ? errno : 0)

//  Event numbers mirror zlink::wake_trace::event_t (wake_trace.hpp).
#define ZLINK_ASIO_PROBE_SCHED_POST 30
#define ZLINK_ASIO_PROBE_SCHED_WAKE 31
#define ZLINK_ASIO_PROBE_SCHED_POP 32
#define ZLINK_ASIO_PROBE_SCHED_WAIT_ENTER 33
#define ZLINK_ASIO_PROBE_SCHED_WAIT_RETURN 34
#define ZLINK_ASIO_PROBE_SCHED_TASK_ENTER 35
#define ZLINK_ASIO_PROBE_SCHED_TASK_RETURN 36
#define ZLINK_ASIO_PROBE_KEVENT_ENTER 37
#define ZLINK_ASIO_PROBE_KEVENT_RETURN 38
#define ZLINK_ASIO_PROBE_KEVENT_INTERRUPT 39
#define ZLINK_ASIO_PROBE_GET_TIMEOUT 40
#define ZLINK_ASIO_PROBE_INTERRUPT_WRITE 41

//  Syscall timing (#110 probe 8). begin returns steady_clock ns; end records
//  the call (kind, fd, requested bytes, result, errno, start, duration,
//  aux = kevent/epoll timeout ns or -1 infinite). Only calls longer than
//  100 ms (kevent/epoll: longer than the timeout plus 100 ms) enter the slow
//  ring; every call is counted. errno is preserved across the hook.
extern "C" unsigned long long zlink_wake_syscall_begin ();
extern "C" void zlink_wake_syscall_end (unsigned kind_, int fd_,
                                        unsigned long long bytes_,
                                        long long result_, int err_,
                                        unsigned long long start_ns_,
                                        long long aux_);
//  Kinds mirror zlink::wake_trace::syscall_kind_t.
#define ZLINK_ASIO_SYS_RECVMSG 0
#define ZLINK_ASIO_SYS_RECV 1
#define ZLINK_ASIO_SYS_RECVFROM 2
#define ZLINK_ASIO_SYS_SENDMSG 3
#define ZLINK_ASIO_SYS_SEND 4
#define ZLINK_ASIO_SYS_SENDTO 5
#define ZLINK_ASIO_SYS_KEVENT 6
#define ZLINK_ASIO_SYS_EPOLL_WAIT 7
#define ZLINK_ASIO_SYS_BEGIN(t_)                                              \
    const unsigned long long t_ = ::zlink_wake_syscall_begin ()
#define ZLINK_ASIO_SYS_END(t_, kind_, fd_, bytes_, result_, aux_)             \
    do {                                                                      \
        const int zlink_sys_errno_ = errno;                                   \
        ::zlink_wake_syscall_end ((kind_), static_cast<int> (fd_),            \
                                  static_cast<unsigned long long> (bytes_),   \
                                  static_cast<long long> (result_),           \
                                  zlink_sys_errno_, (t_),                     \
                                  static_cast<long long> (aux_));             \
        errno = zlink_sys_errno_;                                             \
    } while (0)

#define ZLINK_ASIO_PROBE(event_, obj_, gen_, a_, b_, c_)                      \
    ::zlink_wake_loop_record ((event_), (obj_),                               \
                              (unsigned long long) (gen_),         \
                              (unsigned long long) (a_),           \
                              (unsigned long long) (b_),           \
                              (unsigned long long) (c_))
#define ZLINK_ASIO_PHASE(phase_) ((void) ::zlink_wake_phase ((phase_), 0))
#define ZLINK_ASIO_PHASE_KEVENT(timeout_ns_)                                  \
    ((void) ::zlink_wake_phase (4, (timeout_ns_)))
#define ZLINK_ASIO_PHASE_SAVE(var_, phase_)                                   \
    const unsigned var_ = ::zlink_wake_phase ((phase_), 0)
#define ZLINK_ASIO_PHASE_HANDLER_SAVE(var_, fn_)                              \
    const unsigned var_ = ::zlink_wake_phase_handler (                        \
      6, reinterpret_cast<const void *> (fn_))
#define ZLINK_ASIO_PHASE_RESTORE(var_) ((void) ::zlink_wake_phase ((var_), 0))
#else
#define ZLINK_ASIO_KQUEUE_WRITE(fd_, registered_, rc_) ((void) (rc_))
#define ZLINK_ASIO_SYS_BEGIN(t_) ((void) 0)
#define ZLINK_ASIO_SYS_END(t_, kind_, fd_, bytes_, result_, aux_) ((void) 0)
#define ZLINK_ASIO_PHASE(phase_) ((void) 0)
#define ZLINK_ASIO_PHASE_KEVENT(timeout_ns_) ((void) 0)
#define ZLINK_ASIO_PHASE_SAVE(var_, phase_) const unsigned var_ = 0
#define ZLINK_ASIO_PHASE_HANDLER_SAVE(var_, fn_) const unsigned var_ = 0
#define ZLINK_ASIO_PHASE_RESTORE(var_) ((void) var_)
#define ZLINK_ASIO_PROBE(event_, obj_, gen_, a_, b_, c_) ((void) 0)
#endif

#endif
