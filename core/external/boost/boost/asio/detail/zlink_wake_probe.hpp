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

extern "C" void zlink_wake_loop_record (unsigned event_,
                                        const void *obj_,
                                        unsigned long long gen_,
                                        unsigned long long a_,
                                        unsigned long long b_,
                                        unsigned long long c_);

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

#define ZLINK_ASIO_PROBE(event_, obj_, gen_, a_, b_, c_)                      \
    ::zlink_wake_loop_record ((event_), (obj_),                               \
                              (unsigned long long) (gen_),         \
                              (unsigned long long) (a_),           \
                              (unsigned long long) (b_),           \
                              (unsigned long long) (c_))
#else
#define ZLINK_ASIO_PROBE(event_, obj_, gen_, a_, b_, c_) ((void) 0)
#endif

#endif
