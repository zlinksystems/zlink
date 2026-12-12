/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_WAKE_TRACE_HPP_INCLUDED
#define ZLINK_WAKE_TRACE_HPP_INCLUDED

#ifdef ZLINK_WAKE_TRACE_PROBE

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <thread>

#include <netinet/in.h>
#include <sys/socket.h>

namespace zlink
{
namespace wake_trace
{
struct record_t
{
    uint64_t seq;
    uint64_t ns;
    uint64_t thread;
    const char *event;
    uint64_t values[10];
};

struct slot_t
{
    std::atomic_flag busy = ATOMIC_FLAG_INIT;
    record_t record = {};
};

// The 100-peer Linux run uses roughly 400K records before kqueue events.
const uint64_t ring_size = 1u << 20;
struct ring_t
{
    std::atomic<bool> active{false};
    std::atomic<uint64_t> next{0};
    std::atomic<uint64_t> lost{0};
    slot_t slots[ring_size];
};

inline ring_t &ring ()
{
    static ring_t value;
    return value;
}

inline uint64_t now_ns ()
{
    const int saved_errno = errno;
    const uint64_t ns = std::chrono::duration_cast<std::chrono::nanoseconds> (
                          std::chrono::steady_clock::now ().time_since_epoch ())
                          .count ();
    errno = saved_errno;
    return ns;
}

template <typename T> uint64_t value (T v_) { return static_cast<uint64_t> (v_); }
template <typename T> uint64_t value (T *p_) { return reinterpret_cast<uintptr_t> (p_); }
inline uint64_t value (std::nullptr_t) { return 0; }

inline uint64_t thread_id ()
{
    static thread_local const uint64_t id =
      std::hash<std::thread::id> () (std::this_thread::get_id ());
    return id;
}

template <typename... T> void record (const char *event_, T... values_)
{
    static_assert (sizeof... (T) <= 10, "wake record is full");
    ring_t &r = ring ();
    const uint64_t seq = r.next.fetch_add (1, std::memory_order_relaxed) + 1;
    slot_t &slot = r.slots[(seq - 1) % ring_size];
    // Never wait for a sampler or a delayed writer on the measured path.
    if (slot.busy.test_and_set (std::memory_order_acquire)) {
        r.lost.fetch_add (1, std::memory_order_relaxed);
        return;
    }
    if (seq > slot.record.seq)
        slot.record = {seq, now_ns (), thread_id (), event_, {value (values_)...}};
    else
        r.lost.fetch_add (1, std::memory_order_relaxed);
    slot.busy.clear (std::memory_order_release);
}

struct credit_t
{
    const void *pipe;
    uint64_t generation;
    uint64_t bytes;
};

inline credit_t &credit ()
{
    static thread_local credit_t current = {};
    return current;
}

struct credit_scope_t
{
    credit_scope_t (const void *pipe_, uint64_t generation_, uint64_t bytes_) :
        active (ring ().active.load (std::memory_order_relaxed)), saved ()
    {
        if (active) {
            saved = credit ();
            credit () = {pipe_, generation_, bytes_};
        }
    }
    ~credit_scope_t ()
    {
        if (active)
            credit () = saved;
    }
    bool active;
    credit_t saved;
};

inline uint64_t next_operation_id ()
{
    static std::atomic<uint64_t> next{0};
    return ring ().active.load (std::memory_order_relaxed)
             ? next.fetch_add (1, std::memory_order_relaxed) + 1 : 0;
}

inline uint64_t &post_id ()
{
    static thread_local uint64_t id = 0;
    return id;
}

inline uint64_t &read_id ()
{
    static thread_local uint64_t id = 0;
    return id;
}

inline uint64_t &write_id ()
{
    static thread_local uint64_t id = 0;
    return id;
}

inline uint64_t &composed_write_id ()
{
    static thread_local uint64_t id = 0;
    return id;
}

inline uint64_t &write_submit_id ()
{
    static thread_local uint64_t id = 0;
    return id;
}

inline uint64_t &reactor_ready_id ()
{
    static thread_local uint64_t id = 0;
    return id;
}

class io_thread_registration_t
{
  public:
    io_thread_registration_t (const void *poller_, const void *executor_);
    ~io_thread_registration_t ();

    io_thread_registration_t (const io_thread_registration_t &) = delete;
    io_thread_registration_t &operator= (const io_thread_registration_t &) = delete;

    const void *const poller;
    const void *const executor;
    const uint64_t thread;
    uint64_t os_handle = 0;
    uint64_t os_tid = 0;
    char name[64] = {};
    io_thread_registration_t *next = nullptr;
};

struct operation_scope_t
{
    operation_scope_t (uint64_t &(*slot_) (), uint64_t id_) :
        current (id_ != 0 ? &slot_ () : NULL), saved (current ? *current : 0)
    {
        if (current)
            *current = id_;
    }
    ~operation_scope_t () { restore (); }

    void restore ()
    {
        if (current) {
            *current = saved;
            current = nullptr;
        }
    }
    uint64_t *current;
    uint64_t saved;
};

inline int tcp_port (int fd_, bool peer_)
{
    const int saved_errno = errno;
    sockaddr_in address = {};
    socklen_t len = sizeof (address);
    sockaddr *const sa = reinterpret_cast<sockaddr *> (&address);
    const int rc = peer_ ? getpeername (fd_, sa, &len)
                         : getsockname (fd_, sa, &len);
    errno = saved_errno;
    return rc == 0 && address.sin_family == AF_INET ? ntohs (address.sin_port) : 0;
}
}
}

#define ZLINK_WAKE_ONLY(...) __VA_ARGS__
#define ZLINK_WAKE_RECORD(...)                                               \
    do {                                                                     \
        if (::zlink::wake_trace::ring ().active.load (                        \
              std::memory_order_relaxed)) {                                   \
            const int wake_saved_errno = errno;                              \
            ::zlink::wake_trace::record (__VA_ARGS__);                         \
            errno = wake_saved_errno;                                        \
        }                                                                    \
    } while (false)
#define ZLINK_WAKE_CREDIT_SCOPE(pipe_, gen_, bytes_)                          \
    ::zlink::wake_trace::credit_scope_t wake_credit_scope (pipe_, gen_, bytes_)

namespace zlink
{
namespace wake_trace
{
enum reactor_lock_phase_t
{
    reactor_start_op,
    reactor_ready
};

struct reactor_lock_probe_t
{
    reactor_lock_probe_t (const void *descriptor_, int fd_, reactor_lock_phase_t phase_) :
        id (next_operation_id ()), descriptor (descriptor_), fd (fd_), phase (phase_)
    {
        if (id)
            ZLINK_WAKE_RECORD ("reactor_lock_wait lock_id descriptor fd phase submit_id ready_id",
                               id, descriptor, fd, phase, write_submit_id (), reactor_ready_id ());
    }

    void acquired () const
    {
        if (id)
            ZLINK_WAKE_RECORD ("reactor_lock_acquired lock_id descriptor fd phase submit_id ready_id",
                               id, descriptor, fd, phase, write_submit_id (), reactor_ready_id ());
    }

    const uint64_t id;
    const void *const descriptor;
    const int fd;
    const reactor_lock_phase_t phase;
};

struct composed_write_step_t
{
    composed_write_step_t (uint64_t id_, size_t bytes_, int error_, size_t previous_) :
        id (id_), bytes (bytes_), error (error_), previous (previous_)
    {
        if (id)
            ZLINK_WAKE_RECORD ("tcp_composed_step_begin write_id chunk_bytes error previous",
                               id, bytes, error, previous);
    }

    ~composed_write_step_t ()
    {
        if (id)
            ZLINK_WAKE_RECORD ("tcp_composed_step_return write_id chunk_bytes error previous",
                               id, bytes, error, previous);
    }

    const uint64_t id;
    const size_t bytes;
    const int error;
    const size_t previous;
};
}
}

#else

#define ZLINK_WAKE_ONLY(...)
#define ZLINK_WAKE_RECORD(...) ((void) 0)
#define ZLINK_WAKE_CREDIT_SCOPE(...) ((void) 0)

#endif

// These expand only inside a pipe owner turn or during pipe construction.
#define ZLINK_WAKE_PIPE_WRITER()                                             \
    ZLINK_WAKE_RECORD (                                                      \
      "writer_ledger pipe generation written provisional total cached required planned_hwm applied_hwm active", \
      this, _out_generation, _bytes_written.load (std::memory_order_relaxed), \
      _out_incomplete_bytes,                                                 \
      _published_outbound_total_bytes.load (std::memory_order_relaxed),      \
      _peers_bytes_read.load (std::memory_order_relaxed),                    \
      _byte_credit_wait.required.load (std::memory_order_relaxed),           \
      planned_out_hwm (), applied_out_hwm (),                                \
      _out_active.load (std::memory_order_relaxed))

#define ZLINK_WAKE_PIPE_READER()                                             \
    ZLINK_WAKE_RECORD (                                                      \
      "reader_ledger pipe generation published incomplete planned_hwm applied_hwm active", \
      this, _in_generation, _bytes_read, _in_incomplete_bytes,                \
      planned_in_hwm (), applied_in_hwm (),                                  \
      _in_active.load (std::memory_order_relaxed))

#endif
