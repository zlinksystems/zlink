/* SPDX-License-Identifier: MPL-2.0 */

//  Failure-moment state dump for test_wake_invariants. See the header.
//
//  Everything here runs only after the test has decided it failed. It reads
//  Core state through the test-only friend class (session_termination_test_access_t)
//  and the ZLINK_BUILD_TESTS engine snapshot. It writes nothing back.
//
//  Locks: the pipe fields are read with plain/atomic loads and take no lock.
//  The registry-backed values (planned/applied HWM, queue accounted bytes) go
//  through pipe_t's public accessors, which take the context's physical queue
//  registry mutex for one short read. Nothing here runs on the passing path.
//  The session/engine fields are non-atomic and owned by an I/O thread, so
//  they are a racy snapshot from this thread.

#include "wake_state_dump.hpp"

#include "api/socket/socket_api_internal.hpp"
#include "core/io_thread.hpp"
#include "core/mailbox.hpp"
#include "core/own.hpp"
#include "core/pipe.hpp"
#include "core/session_base.hpp"
#include "core/wake_trace.hpp"
#include "engine/asio/asio_engine.hpp"
#include "sockets/common/socket_base.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#ifndef _WIN32
#include <arpa/inet.h>
#include <cxxabi.h>
#include <dlfcn.h>
#if defined __APPLE__
#include <mach-o/dyld.h>
#endif
#include <netinet/in.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <signal.h>
#include <spawn.h>
#include <unistd.h>
#if defined __linux__
#include <linux/sockios.h>
#include <sys/prctl.h>
#endif
#endif
#ifndef _WIN32
extern char **environ;
#endif
#ifdef _WIN32
#include <process.h>
#define getpid _getpid
#endif

namespace zlink
{
class session_termination_test_access_t
{
  public:
    struct pipe_view_t
    {
        pipe_view_t () :
            present (false),
            in_active (false),
            out_active (false),
            waiting_byte_credit (false),
            waiting_flow_resume (false),
            state (0),
            bytes_written (0),
            bytes_read (0),
            peers_bytes_read (0),
            published_bytes_read (0),
            msgs_written (0),
            msgs_read (0),
            hwm (0),
            lwm (0),
            inhwm (0),
            in_generation (0),
            out_generation (0),
            outbound_ledger_seq (0),
            inbound_ledger_seq (0),
            planned_out_hwm (0),
            applied_out_hwm (0),
            planned_in_hwm (0),
            applied_in_hwm (0),
            out_queue_bytes (0),
            in_queue_bytes (0)
        {
        }
        bool present;
        bool in_active;
        bool out_active;
        bool waiting_byte_credit;
        bool waiting_flow_resume;
        int state;
        uint64_t bytes_written;
        uint64_t bytes_read;
        uint64_t peers_bytes_read;
        uint64_t published_bytes_read;
        uint64_t msgs_written;
        uint64_t msgs_read;
        uint64_t hwm;
        uint64_t lwm;
        uint64_t inhwm;
        uint64_t in_generation;
        uint64_t out_generation;
        uint64_t outbound_ledger_seq;
        uint64_t inbound_ledger_seq;
        uint64_t planned_out_hwm;
        uint64_t applied_out_hwm;
        uint64_t planned_in_hwm;
        uint64_t applied_in_hwm;
        uint64_t out_queue_bytes;
        uint64_t in_queue_bytes;
    };

    struct conn_view_t
    {
        conn_view_t () :
            lane (0),
            has_engine (false),
            fionread (-1),
            nwrite (-1),
            local_port (0),
            peer_port (0),
            io_thread (NULL),
            io_pending_hint (false),
            io_load (-1),
            session_pipe_ptr (NULL),
            app_pipe_ptr (NULL),
            engine_ptr (NULL),
            mailbox_ptr (NULL)
        {
            memset (&eng, 0, sizeof (eng));
        }
        int lane;
        pipe_view_t session_pipe;  //  I/O thread endpoint
        pipe_view_t socket_pipe;   //  application endpoint
        bool has_engine;
        asio_engine_t::test_wake_snapshot_t eng;
        int fionread;  //  bytes readable on this connection's fd
        int nwrite;    //  bytes queued to send on this connection's fd
        int local_port;
        int peer_port;
        //  Existing accessors only: mailbox_t::has_command_pending_hint (a
        //  bool, not a length) and io_thread_t::get_load (poller load).
        const void *io_thread;
        bool io_pending_hint;
        int io_load;
        //  Object identities, to match wake-trace ring records to this
        //  connection (the ring stores pointers, not ids).
        const void *session_pipe_ptr;
        const void *app_pipe_ptr;
        const void *engine_ptr;
        const void *mailbox_ptr;
    };

    static pipe_view_t view_pipe (pipe_t *p_)
    {
        pipe_view_t v;
        if (!p_)
            return v;
        v.present = true;
        v.in_active = p_->_in_active.load (std::memory_order_relaxed);
        v.out_active = p_->_out_active.load (std::memory_order_relaxed);
        v.waiting_byte_credit =
          p_->_waiting_for_byte_credit.load (std::memory_order_relaxed);
        v.waiting_flow_resume =
          p_->_waiting_for_flow_resume.load (std::memory_order_relaxed);
        v.state = static_cast<int> (p_->_state.load (std::memory_order_relaxed));
        v.bytes_written = p_->_bytes_written.load (std::memory_order_relaxed);
        v.bytes_read = p_->_bytes_read;
        v.peers_bytes_read =
          p_->_peers_bytes_read.load (std::memory_order_relaxed);
        v.published_bytes_read =
          p_->_published_bytes_read.load (std::memory_order_relaxed);
        v.msgs_written = p_->_msgs_written.load (std::memory_order_relaxed);
        v.msgs_read = p_->_msgs_read;
        v.hwm = p_->_hwm.load (std::memory_order_relaxed);
        v.lwm = p_->_lwm.load (std::memory_order_relaxed);
        v.inhwm = p_->_inhwm.load (std::memory_order_relaxed);
        v.in_generation = p_->_in_generation;
        v.out_generation = p_->_out_generation;
        v.outbound_ledger_seq =
          p_->_outbound_ledger_sequence.load (std::memory_order_relaxed);
        v.inbound_ledger_seq =
          p_->_inbound_ledger_sequence.load (std::memory_order_relaxed);
        if (p_->_out_physical_queue) {
            v.planned_out_hwm = p_->planned_out_hwm ();
            v.applied_out_hwm = p_->applied_out_hwm ();
            v.out_queue_bytes = p_->get_snd_queue_accounted_bytes ();
        }
        if (p_->_in_physical_queue) {
            v.planned_in_hwm = p_->planned_in_hwm ();
            v.applied_in_hwm = p_->applied_in_hwm ();
            v.in_queue_bytes = p_->get_rcv_queue_accounted_bytes ();
        }
        return v;
    }

    static std::string token_state (socket_base_t *socket_, uint64_t token_)
    {
        if (!socket_)
            return "token_state=no_socket";
        socket_completion::queue_state_t &q = socket_->completion_runtime ();
        std::lock_guard<std::mutex> lock (q.mutex);
        const char *state = "absent";
        for (const socket_completion::reservation_t *r = q.outstanding_head;
             token_ != 0 && r; r = r->outstanding_next) {
            if (r->completion.completion_id == token_) {
                state = r->ready ? "ready" : r->writable_wait_linked
                                               ? "waiting" : "reserved";
                break;
            }
        }
        char buf[160];
        snprintf (buf, sizeof (buf),
                  "token_state=%s writable_waiters=%zu ready_writable=%zu",
                  state, q.writable_waiting_count.load (),
                  q.ready_writable_count.load ());
        return buf;
    }

    //  Sessions are children of the socket for connecting sockets and of the
    //  listener for accepted connections, so walk the ownership tree.
    static void collect (socket_base_t *socket_, std::vector<conn_view_t> *out_)
    {
        if (socket_)
            collect_owned (socket_, out_, 0);
    }

    static void collect_owned (own_t *owner_,
                               std::vector<conn_view_t> *out_,
                               int depth_)
    {
        if (depth_ > 4)
            return;
        for (own_t::owned_t::const_iterator it = owner_->_owned.begin ();
             it != owner_->_owned.end (); ++it) {
            session_base_t *const session = dynamic_cast<session_base_t *> (*it);
            if (!session) {
                collect_owned (*it, out_, depth_ + 1);
                continue;
            }
            conn_view_t c;
            c.lane = static_cast<int> (session->_transport_lane);
            if (session->_io_thread) {
                c.io_thread = session->_io_thread;
                c.io_pending_hint = session->_io_thread->get_mailbox ()
                                      ->has_command_pending_hint ();
                c.io_load = session->_io_thread->get_load ();
                c.mailbox_ptr = session->_io_thread->get_mailbox ();
            }
            c.session_pipe_ptr = session->_pipe;
            c.app_pipe_ptr = session->_socket_pipe;
            c.session_pipe = view_pipe (session->_pipe);
            c.socket_pipe = view_pipe (session->_socket_pipe);
            asio_engine_t *const engine =
              dynamic_cast<asio_engine_t *> (session->_engine);
            if (engine) {
                c.engine_ptr = engine;
                c.has_engine = true;
                c.eng = engine->test_wake_snapshot ();
                read_socket (c);
            }
            out_->push_back (c);
        }
    }

    static void read_socket (conn_view_t &c_)
    {
#ifndef _WIN32
        const int fd = static_cast<int> (c_.eng.fd);
        if (fd < 0)
            return;
        int n = 0;
        if (ioctl (fd, FIONREAD, &n) == 0)
            c_.fionread = n;
#if defined __APPLE__
        int nw = 0;
        socklen_t len = sizeof (nw);
        if (getsockopt (fd, SOL_SOCKET, SO_NWRITE, &nw, &len) == 0)
            c_.nwrite = nw;
#elif defined __linux__
        int nw = 0;
        if (ioctl (fd, SIOCOUTQ, &nw) == 0)
            c_.nwrite = nw;
#endif
        sockaddr_in sa;
        socklen_t sl = sizeof (sa);
        memset (&sa, 0, sizeof (sa));
        if (getsockname (fd, reinterpret_cast<sockaddr *> (&sa), &sl) == 0)
            c_.local_port = ntohs (sa.sin_port);
        sl = sizeof (sa);
        memset (&sa, 0, sizeof (sa));
        if (getpeername (fd, reinterpret_cast<sockaddr *> (&sa), &sl) == 0)
            c_.peer_port = ntohs (sa.sin_port);
#else
        (void) c_;
#endif
    }
};
}

namespace
{
typedef zlink::session_termination_test_access_t access_t;

std::atomic<bool> dumped_drain (false);
std::atomic<bool> dumped_timeout (false);

//  Application lane carries the data records. Lane value 0 is application in
//  transport_lane_t; keep every session so a second lane is still visible.
void append (std::string *out_, const char *fmt, ...)
{
    char buf[1024];
    va_list ap;
    va_start (ap, fmt);
    vsnprintf (buf, sizeof (buf), fmt, ap);
    va_end (ap);
    out_->append (buf);
}

void put_pipe (std::string *out_, const char *tag_,
               const access_t::pipe_view_t &p_)
{
    if (!p_.present) {
        append (out_, " %s=none", tag_);
        return;
    }
    append (out_,
            " %s={in_active=%d out_active=%d wait_credit=%d wait_flow=%d "
            "state=%d bytes_written=%llu bytes_read=%llu peers_read=%llu "
            "published_read=%llu msgs_written=%llu msgs_read=%llu "
            "in_flight=%llu hwm=%llu lwm=%llu inhwm=%llu in_gen=%llu "
            "out_gen=%llu out_ledger=%llu in_ledger=%llu "
            "planned_out=%llu applied_out=%llu planned_in=%llu "
            "applied_in=%llu out_queue=%llu in_queue=%llu}",
            tag_, p_.in_active, p_.out_active, p_.waiting_byte_credit,
            p_.waiting_flow_resume, p_.state,
            (unsigned long long) p_.bytes_written,
            (unsigned long long) p_.bytes_read,
            (unsigned long long) p_.peers_bytes_read,
            (unsigned long long) p_.published_bytes_read,
            (unsigned long long) p_.msgs_written,
            (unsigned long long) p_.msgs_read,
            (unsigned long long) (p_.bytes_written > p_.peers_bytes_read
                                    ? p_.bytes_written - p_.peers_bytes_read
                                    : 0),
            (unsigned long long) p_.hwm, (unsigned long long) p_.lwm,
            (unsigned long long) p_.inhwm,
            (unsigned long long) p_.in_generation,
            (unsigned long long) p_.out_generation,
            (unsigned long long) p_.outbound_ledger_seq,
            (unsigned long long) p_.inbound_ledger_seq,
            (unsigned long long) p_.planned_out_hwm,
            (unsigned long long) p_.applied_out_hwm,
            (unsigned long long) p_.planned_in_hwm,
            (unsigned long long) p_.applied_in_hwm,
            (unsigned long long) p_.out_queue_bytes,
            (unsigned long long) p_.in_queue_bytes);
}

void put_conn (std::string *out_, const char *tag_,
               const access_t::conn_view_t &c_)
{
    append (out_, " %s_lane=%d", tag_, c_.lane);
    if (c_.has_engine) {
        append (out_,
                " %s_engine={read_pending=%d write_pending=%d in_read_drain=%d "
                "io_error=%d output_stopped=%d stop_decoded_msg=%d "
                "stop_decoder_alloc=%d handshaking=%d pending_rx_bytes=%llu "
                "last_read=%llu last_read_req=%llu fionread=%d nwrite=%d "
                "local_port=%d peer_port=%d}",
                tag_, c_.eng.read_pending, c_.eng.write_pending,
                c_.eng.in_read_drain, c_.eng.io_error, c_.eng.output_stopped,
                c_.eng.input_decoded_message_backpressure,
                c_.eng.input_decoder_allocation_backpressure,
                c_.eng.handshaking,
                (unsigned long long) c_.eng.total_pending_bytes,
                (unsigned long long) c_.eng.last_read_bytes,
                (unsigned long long) c_.eng.last_read_request_size,
                c_.fionread, c_.nwrite, c_.local_port, c_.peer_port);
    } else {
        append (out_, " %s_engine=none", tag_);
    }
    //  The application endpoint of a session pipe pair is socket_pipe; the
    //  session endpoint is session_pipe.
    char t[64];
    snprintf (t, sizeof (t), "%s_sess_pipe", tag_);
    put_pipe (out_, t, c_.session_pipe);
    snprintf (t, sizeof (t), "%s_app_pipe", tag_);
    put_pipe (out_, t, c_.socket_pipe);
}

//  Application lane connections with an engine, the ones that carry records.
bool is_data_conn (const access_t::conn_view_t &c_)
{
    return c_.has_engine && c_.lane == 0 && c_.local_port != 0;
}
}

namespace
{
typedef std::chrono::steady_clock follow_clock_t;
typedef access_t::conn_view_t cv_t;

void dump_dir_path (char *path_, size_t size_, const char *name_)
{
    const char *dir = getenv ("ZLINK_WAKE_DUMP_DIR");
    snprintf (path_, size_, "%s/%s", dir && *dir ? dir : ".", name_);
}

void emit_text (const std::string &text_)
{
    fputs (text_.c_str (), stdout);
    fflush (stdout);
    char name[64];
    snprintf (name, sizeof (name), "wake-dump-%d.txt", (int) getpid ());
    char path[1024];
    dump_dir_path (path, sizeof (path), name);
    FILE *f = fopen (path, "a");
    if (f) {
        fputs (text_.c_str (), f);
        fclose (f);
    }
}

#ifndef _WIN32
//  Runs "<cmd>" through /bin/sh in a child of this process. Returns its pid
//  or -1.
pid_t spawn_shell (const std::string &cmd_)
{
    char *argv[] = {const_cast<char *> ("/bin/sh"), const_cast<char *> ("-c"),
                    const_cast<char *> (cmd_.c_str ()), NULL};
    pid_t pid = -1;
    if (posix_spawn (&pid, "/bin/sh", NULL, NULL, argv, environ) != 0)
        return -1;
    return pid;
}

//  Waits for our own child up to timeout_ms_, then kills only that pid.
void reap_child (long pid_, int timeout_ms_)
{
    if (pid_ <= 0)
        return;
    for (int waited = 0; waited <= timeout_ms_; waited += 50) {
        int status = 0;
        const pid_t r = waitpid (static_cast<pid_t> (pid_), &status, WNOHANG);
        if (r == static_cast<pid_t> (pid_) || r < 0)
            return;
        std::this_thread::sleep_for (std::chrono::milliseconds (50));
    }
    kill (static_cast<pid_t> (pid_), SIGKILL);
    int status = 0;
    waitpid (static_cast<pid_t> (pid_), &status, 0);
}
#endif

//  Process thread stacks. macOS: sample(1). Linux: gdb when installed.
//  Returns the child pid (or -1). The child's output goes to the dump folder.
long collect_stacks (int index_, const char *tag_ = NULL)
{
    const int pid = (int) getpid ();
    char name[96];
    if (tag_)
        snprintf (name, sizeof (name), "wake-stack-%d-%s.txt", pid, tag_);
    else
        snprintf (name, sizeof (name), "wake-stack-%d-%d.txt", pid, index_);
    char file[1024];
    dump_dir_path (file, sizeof (file), name);
    std::string line;
    long child = -1;
#ifdef _WIN32
    append (&line, "WAKE_STACK idx=%d pid=%d launched=0 reason=windows\n",
            index_, pid);
#else
    std::string cmd;
    char buf[2200];
#if defined __APPLE__
    snprintf (buf, sizeof (buf), "exec sample %d 1 -file '%s' >/dev/null 2>&1",
              pid, file);
    cmd = buf;
#elif defined __linux__
    //  gdb attaches to a non-child process only if ptrace is allowed.
    prctl (PR_SET_PTRACER, PR_SET_PTRACER_ANY, 0, 0, 0);
    if (system ("command -v gdb >/dev/null 2>&1") == 0) {
        snprintf (buf, sizeof (buf),
                  "exec gdb -batch -p %d -ex 'thread apply all bt' >'%s' 2>&1",
                  pid, file);
        cmd = buf;
    }
#endif
    if (cmd.empty ()) {
        append (&line,
                "WAKE_STACK idx=%d pid=%d launched=0 reason=no_stack_tool\n",
                index_, pid);
    } else {
        const pid_t c = spawn_shell (cmd);
        child = static_cast<long> (c);
        append (&line, "WAKE_STACK idx=%d pid=%d launched=%d file=%s\n", index_,
                pid, c > 0 ? 1 : 0, file);
    }
#endif
    emit_text (line);
    return child;
}

//  Per-I/O-thread phase slots (wake_trace.hpp), read without stopping the
//  owners. snap 0 is taken at the failure verdict, 1 and 2 about 1 s and 2 s
//  later. in_phase_ms / in_kevent_ms are relative to the snapshot time.
std::atomic<uint64_t> phase_snap0_ns (0);

void dump_phase_slots (int snap_)
{
    using namespace zlink::wake_trace;
    const uint64_t now = now_ns ();
    uint64_t zero = 0;
    phase_snap0_ns.compare_exchange_strong (zero, now);
    const uint32_t used = g_phase_next.load (std::memory_order_relaxed);
    const size_t n = used < phase_slots ? used : phase_slots;
    std::string out;
    append (&out, "WAKE_PHASE_BEGIN snap=%d pid=%d pollers=%u t_ms=%.3f\n",
            snap_, (int) getpid (), used,
            (double) (now - phase_snap0_ns.load ()) / 1e6);
    for (size_t i = 0; i < n; ++i) {
        const phase_slot_t &s = g_phase[i];
        if (!s.used.load (std::memory_order_acquire))
            continue;
        const uint32_t phase = s.phase.load (std::memory_order_relaxed);
        const uint64_t phase_ns = s.phase_ns.load (std::memory_order_relaxed);
        const uint64_t kenter = s.kevent_enter_ns.load (std::memory_order_relaxed);
        append (&out,
                "WAKE_PHASE snap=%d poller=%p thread=%x phase=%u "
                "in_phase_ms=%.3f kevent_timeout_ns=%lld in_kevent_ms=%.3f "
                "loop_turns=%llu last_ring_seq=%llu handler_fn=%p\n",
                snap_, s.poller.load (std::memory_order_relaxed),
                s.thread.load (std::memory_order_relaxed), phase,
                (double) (int64_t) (now - phase_ns) / 1e6,
                (long long) s.kevent_timeout_ns.load (std::memory_order_relaxed),
                kenter ? (double) (int64_t) (now - kenter) / 1e6 : -1.0,
                (unsigned long long) s.loop_turns.load (
                  std::memory_order_relaxed),
                (unsigned long long) s.last_ring_seq.load (
                  std::memory_order_relaxed),
                s.handler_fn.load (std::memory_order_relaxed));
    }
    out.append ("WAKE_PHASE_END\n");
    emit_text (out);
}

struct prev_t
{
    prev_t () : bytes_read (0), peers (0), published (0), fionread (0)
    {
    }
    uint64_t bytes_read, peers, published;
    int fionread;
};

//  Post-failure follow-up: 2 stack collections (now, and 2 s later) and ten
//  re-samples at 0.5 s of the server-side state. Called once per process.
void wake_followup (const wake_dump_input_t &in_)
{
    const follow_clock_t::time_point t0 = follow_clock_t::now ();
    const int samples = 10, interval_ms = 500, stack2_at = 4;
    long stack_child[2] = {-1, -1};
    //  Snapshot 0 was taken at the verdict (wake_state_dump). 1 s and 2 s later:
    //  k = 2 and k = 4 below (interval 500 ms from t0, taken just after).
    stack_child[0] = collect_stacks (1);

    socket_handle_t server_handle = as_socket_handle (in_.server);
    std::map<int, prev_t> prev;
    long long prev_fion_sum = -1;
    for (int k = 1; k <= samples; ++k) {
        std::this_thread::sleep_until (
          t0 + std::chrono::milliseconds (interval_ms * k));
        if (k == 2 || k == 4)
            dump_phase_slots (k / 2);
        if (k == stack2_at) {
#ifndef _WIN32
            //  One tracer at a time: let the first collection finish.
            reap_child (stack_child[0], 10000);
#endif
            stack_child[1] = collect_stacks (2);
        }

        std::vector<cv_t> conns;
        access_t::collect (server_handle.socket, &conns);
        size_t data = 0, read_pending = 0, fion_pos = 0, progressed = 0;
        size_t credit_wait = 0, aw_pending = 0, rp_with_data = 0, stopped = 0;
        long long fion_sum = 0;
        std::map<const void *, const cv_t *> iot;
        std::string detail;
        size_t detail_lines = 0;
        std::map<int, prev_t> cur;
        for (size_t j = 0; j < conns.size (); ++j) {
            const cv_t &c = conns[j];
            if (!(c.has_engine && c.lane == 0 && c.local_port != 0))
                continue;
            ++data;
            if (c.eng.read_pending)
                ++read_pending;
            const int fion = c.fionread > 0 ? c.fionread : 0;
            if (fion > 0) {
                ++fion_pos;
                fion_sum += fion;
                if (c.eng.read_pending)
                    ++rp_with_data;
            }
            if (c.session_pipe.waiting_byte_credit)
                ++credit_wait;
            //  Credit the app reader (socket_pipe) has published but the
            //  session writer (session_pipe) has not applied yet. The earlier
            //  form compared session_pipe.published_bytes_read, the opposite
            //  direction's ledger, which stays 0 here. This is a byte lag only:
            //  it does not say whether the command is queued or was applied
            //  through a direct refresh.
            const bool aw = c.socket_pipe.published_bytes_read
                            > c.session_pipe.peers_bytes_read;
            if (aw)
                ++aw_pending;
            if (c.eng.input_decoded_message_backpressure
                || c.eng.input_decoder_allocation_backpressure)
                ++stopped;
            if (c.io_thread)
                iot[c.io_thread] = &c;
            prev_t now;
            now.bytes_read = c.session_pipe.bytes_read;
            now.peers = c.session_pipe.peers_bytes_read;
            now.published = c.session_pipe.published_bytes_read;
            now.fionread = fion;
            cur[c.peer_port] = now;
            std::map<int, prev_t>::const_iterator pit = prev.find (c.peer_port);
            if (pit != prev.end ()
                && (pit->second.bytes_read != now.bytes_read
                    || pit->second.peers != now.peers
                    || pit->second.published != now.published
                    || pit->second.fionread != now.fionread))
                ++progressed;
            if ((fion > 0 || aw) && detail_lines < 6) {
                ++detail_lines;
                append (&detail,
                        "WAKE_RESAMPLE_CONN k=%d peer_port=%d read_pending=%d "
                        "fionread=%d last_read=%llu pending_rx=%llu",
                        k, c.peer_port, c.eng.read_pending, c.fionread,
                        (unsigned long long) c.eng.last_read_bytes,
                        (unsigned long long) c.eng.total_pending_bytes);
                put_pipe (&detail, "sess_pipe", c.session_pipe);
                detail.append ("\n");
            }
        }
        std::string out;
        append (&out,
                "WAKE_RESAMPLE k=%d t_ms=%lld server_data_conns=%zu "
                "read_pending=%zu read_pending_with_fionread=%zu "
                "fionread_positive=%zu fionread_sum=%lld "
                "fionread_sum_delta=%lld progressed_vs_prev=%zu "
                "session_wait_credit=%zu activate_write_pending=%zu "
                "input_stopped=%zu io_threads=%zu",
                k,
                (long long) std::chrono::duration_cast<
                  std::chrono::milliseconds> (follow_clock_t::now () - t0)
                  .count (),
                data, read_pending, rp_with_data, fion_pos, fion_sum,
                prev_fion_sum < 0 ? 0 : fion_sum - prev_fion_sum, progressed,
                credit_wait, aw_pending, stopped, iot.size ());
        size_t ti = 0;
        for (std::map<const void *, const cv_t *>::const_iterator it =
               iot.begin ();
             it != iot.end (); ++it, ++ti)
            //  mailbox_pending_hint is a sticky hint (set on the first publish
            //  to an inactive mailbox, cleared only by the socket-side
            //  take_command_pending_hint); it does not mean a command is
            //  queued. Kept for comparison with older dumps only.
            append (&out, " iothread%zu={mailbox_pending_hint_sticky=%d load=%d}", ti,
                    it->second->io_pending_hint, it->second->io_load);
        out.append ("\n");
        out.append (detail);
        emit_text (out);
        prev.swap (cur);
        prev_fion_sum = fion_sum;
    }
#ifndef _WIN32
    reap_child (stack_child[0], 10000);
    reap_child (stack_child[1], 10000);
#endif
}
}

namespace
{
std::atomic<bool> dumped_ring (false);

struct ring_rec_t
{
    uint64_t seq, ns, obj, gen, a, b, c;
    uint32_t event, thread;
};

bool ring_rec_less (const ring_rec_t &x_, const ring_rec_t &y_)
{
    return x_.ns != y_.ns ? x_.ns < y_.ns : x_.seq < y_.seq;
}

bool read_ring_slot (const zlink::wake_trace::slot_t &s_, ring_rec_t *r_)
{
    const uint64_t seq = s_.seq.load (std::memory_order_acquire);
    if (seq == 0)
        return false;
    *r_ = {seq, s_.ns.load (std::memory_order_relaxed),
           s_.obj.load (std::memory_order_relaxed),
           s_.gen.load (std::memory_order_relaxed),
           s_.a.load (std::memory_order_relaxed),
           s_.b.load (std::memory_order_relaxed),
           s_.c.load (std::memory_order_relaxed),
           s_.event.load (std::memory_order_relaxed),
           s_.thread.load (std::memory_order_relaxed)};
    std::atomic_thread_fence (std::memory_order_acquire);
    return s_.seq.load (std::memory_order_relaxed) == seq;
}

const char *ring_event_name (uint32_t e_)
{
    using namespace zlink::wake_trace;
    switch (e_) {
        case ev_reader_credit: return "reader_credit";
        case ev_send_activate_write: return "send_activate_write";
        case ev_mailbox_send: return "mailbox_send";
        case ev_mailbox_post: return "mailbox_post";
        case ev_io_callback_begin: return "io_callback_begin";
        case ev_io_dispatch_begin: return "io_dispatch_begin";
        case ev_io_dispatch_end: return "io_dispatch_end";
        case ev_io_reschedule: return "io_reschedule";
        case ev_pipe_activate_write: return "pipe_activate_write";
        case ev_session_restart_input: return "session_restart_input";
        case ev_engine_restart: return "engine_restart";
        case ev_engine_retry_admission: return "engine_retry_admission";
        case ev_engine_read_submit: return "engine_read_submit";
        case ev_engine_read_complete: return "engine_read_complete";
        case ev_socket_write_activated: return "socket_write_activated";
        case ev_writable_publish: return "writable_publish";
        case ev_writable_signal: return "writable_signal";
        case ev_credit_wait_refused: return "credit_wait_refused";
        case ev_loop_turn_begin: return "loop_turn_begin";
        case ev_loop_timers_return: return "loop_timers_return";
        case ev_loop_poll_return: return "loop_poll_return";
        case ev_loop_run_for_enter: return "loop_run_for_enter";
        case ev_loop_run_for_return: return "loop_run_for_return";
        case ev_loop_map: return "loop_map";
        case ev_sched_post: return "sched_post";
        case ev_sched_wake: return "sched_wake";
        case ev_sched_pop: return "sched_pop";
        case ev_sched_wait_enter: return "sched_wait_enter";
        case ev_sched_wait_return: return "sched_wait_return";
        case ev_sched_task_enter: return "sched_task_enter";
        case ev_sched_task_return: return "sched_task_return";
        case ev_kevent_enter: return "kevent_enter";
        case ev_kevent_return: return "kevent_return";
        case ev_kevent_interrupt: return "kevent_interrupt";
        case ev_get_timeout: return "get_timeout";
        case ev_interrupt_write: return "interrupt_write";
    }
    return "unknown";
}

void put_unrecovered (std::string *out_, const wake_dump_input_t &in_,
                      const std::vector<access_t::conn_view_t> &clients_)
{
    using namespace zlink::wake_trace;
    const uint32_t events[] = {
        ev_credit_wait_refused, ev_reader_credit, ev_send_activate_write, ev_mailbox_send,
        ev_pipe_activate_write, ev_socket_write_activated, ev_writable_publish,
        ev_writable_signal
    };
    constexpr size_t event_count = sizeof (events) / sizeof (events[0]);
    struct row_t
    {
        size_t idx;
        zlink::socket_base_t *socket;
        std::array<ring_rec_t, event_count> latest;
    };
    std::vector<row_t> rows;
    bool have_control = false;
    for (size_t i = 0; i < clients_.size (); ++i) {
        if (in_.pollout_ms[i] >= 0) {
            if (have_control)
                continue;
            have_control = true;
        }
        rows.push_back ({i, as_socket_handle (in_.clients[i]).socket, {}});
    }

    //  Scan the existing ring before its output trimming. An absent event
    //  may have aged out of the ring, so report it explicitly as missing.
    std::map<uint64_t, row_t *> owners;
    for (row_t &row : rows) {
        const access_t::conn_view_t &c = clients_[row.idx];
        owners[reinterpret_cast<uintptr_t> (c.session_pipe_ptr)] = &row;
        owners[reinterpret_cast<uintptr_t> (c.app_pipe_ptr)] = &row;
        owners[reinterpret_cast<uintptr_t> (row.socket)] = &row;
    }
    owners.erase (0);
    for (const slot_t &slot : g_ring) {
        ring_rec_t r;
        if (!read_ring_slot (slot, &r) || r.ns < in_.trace_start_ns)
            continue;
        const auto owner = owners.find (r.obj);
        if (owner == owners.end ())
            continue;
        row_t &row = *owner->second;
        const access_t::conn_view_t &c = clients_[row.idx];
        for (size_t j = 0; j < event_count; ++j) {
            if (r.event != events[j])
                continue;
            const void *const expected =
              r.event == ev_reader_credit ? c.session_pipe_ptr :
              (r.event <= ev_pipe_activate_write || r.event == ev_credit_wait_refused)
                ? c.app_pipe_ptr : row.socket;
            if (r.obj == reinterpret_cast<uintptr_t> (expected)
                && ring_rec_less (row.latest[j], r))
                row.latest[j] = r;
            break;
        }
    }

    for (const row_t &row : rows) {
        const size_t i = row.idx;
        const access_t::conn_view_t &c = clients_[i];
        const access_t::pipe_view_t &p = c.socket_pipe;
        const int64_t fd = c.has_engine ? static_cast<int64_t> (c.eng.fd) : -1;
        const uint32_t kq = fd >= 0 && fd < kqueue_fd_limit
                              ? g_kqueue_write[fd].load (std::memory_order_relaxed)
                              : 0;
        const int registered = (kq & 1u) ? static_cast<int> ((kq >> 1) & 1u) : -1;
        const int enabled = (kq >> 2) == 0 ? registered : -1;
        const uint64_t issued = p.bytes_written;
        const uint64_t cached_read = p.peers_bytes_read;
        const uint64_t published_read = c.session_pipe.published_bytes_read;
        append (out_,
                "WAKE_UNRECOVERED stage=%s role=%s idx=%zu drained=%zu "
                "pollout_ms=%lld fd=%lld local_port=%d pipe_present=%d "
                "out_active=%d wait_credit=%d wait_flow=%d state=%d "
                "hwm=%llu reader_lwm=%llu "
                "cached_in_flight=%llu published_in_flight=%llu "
                "planned_out_hwm=%llu applied_out_hwm=%llu out_queue=%llu "
                "write_pending=%d kq_write_registered=%d kq_write_enabled=%d "
                "kq_write_change_errno=%u token=%llu %s",
                in_.stage, in_.pollout_ms[i] < 0 ? "missing" : "recovered",
                i, in_.drained[i], (long long) in_.pollout_ms[i], (long long) fd,
                c.local_port, (int) p.present, (int) p.out_active,
                (int) p.waiting_byte_credit, (int) p.waiting_flow_resume, p.state,
                (unsigned long long) p.hwm,
                (unsigned long long) c.session_pipe.lwm,
                (unsigned long long) (issued - std::min (issued, cached_read)),
                (unsigned long long) (issued - std::min (issued, published_read)),
                (unsigned long long) p.planned_out_hwm,
                (unsigned long long) p.applied_out_hwm,
                (unsigned long long) p.out_queue_bytes, (int) c.eng.write_pending,
                registered, enabled, kq >> 2,
                (unsigned long long) in_.wait_tokens[i],
                access_t::token_state (row.socket, in_.wait_tokens[i]).c_str ());
        for (size_t j = 0; j < event_count; ++j) {
            const ring_rec_t &r = row.latest[j];
            if (r.seq)
                append (out_, " %s=%llu/%llu/%llu/%llu", ring_event_name (r.event),
                        (unsigned long long) r.ns, (unsigned long long) r.a,
                        (unsigned long long) r.b, (unsigned long long) r.c);
            else
                append (out_, " %s=missing", ring_event_name (events[j]));
        }
        out_->append ("\n");
    }
}

struct owner_t
{
    owner_t () : peer_port (0), role ("") {}
    owner_t (int peer_port_, const char *role_) :
        peer_port (peer_port_), role (role_)
    {
    }
    int peer_port;
    const char *role;
};

//  Writes the wake-trace ring records of the given connections, in time order.
//  Only called after the test decided it failed; passing runs never read it.
//  Field meaning per event: see core/wake_trace.hpp.
void dump_wake_ring (const std::vector<const access_t::conn_view_t *> &conns_)
{
    if (dumped_ring.exchange (true))
        return;
    std::map<uint64_t, owner_t> owners;
    for (size_t i = 0; i < conns_.size (); ++i) {
        const access_t::conn_view_t &c = *conns_[i];
        owners[reinterpret_cast<uintptr_t> (c.session_pipe_ptr)] =
          owner_t (c.peer_port, "sess_pipe");
        owners[reinterpret_cast<uintptr_t> (c.app_pipe_ptr)] =
          owner_t (c.peer_port, "app_pipe");
        owners[reinterpret_cast<uintptr_t> (c.engine_ptr)] =
          owner_t (c.peer_port, "engine");
        //  The I/O thread mailbox is shared by every connection on it.
        if (c.mailbox_ptr)
            owners[reinterpret_cast<uintptr_t> (c.mailbox_ptr)] =
              owner_t (0, "io_mailbox");
    }
    owners.erase (0);

    std::vector<ring_rec_t> recs;
    const size_t size = zlink::wake_trace::ring_size;
    //  Sequence continuity bookkeeping (over every readable ring slot).
    uint64_t seq_min = 0, seq_max = 0, valid_slots = 0, owner_dropped = 0,
             torn_skipped = 0;
    std::map<uint32_t, uint64_t> thread_last_seq;
    for (size_t i = 0; i < size; ++i) {
        const zlink::wake_trace::slot_t &s = zlink::wake_trace::g_ring[i];
        const uint64_t seq1 = s.seq.load (std::memory_order_acquire);
        if (seq1 == 0)
            continue;
        ring_rec_t r;
        if (!read_ring_slot (s, &r) || r.seq != seq1) {
            ++torn_skipped;
            continue;  //  being overwritten
        }
        ++valid_slots;
        if (seq_min == 0 || seq1 < seq_min)
            seq_min = seq1;
        if (seq1 > seq_max)
            seq_max = seq1;
        if (thread_last_seq[r.thread] < seq1)
            thread_last_seq[r.thread] = seq1;
        //  Loop/scheduler/reactor probe events (>= 20) are kept regardless of
        //  the connection owner filter.
        if (r.event < zlink::wake_trace::ev_loop_turn_begin
            && owners.find (r.obj) == owners.end ()) {
            ++owner_dropped;
            continue;
        }
        recs.push_back (r);
    }
    std::sort (recs.begin (), recs.end (), ring_rec_less);

    const size_t max_lines = 30000;
    const size_t first = recs.size () > max_lines ? recs.size () - max_lines : 0;
    std::string out;
    append (&out,
            "WAKE_RING_BEGIN pid=%d records=%zu printed=%zu ring_slots=%zu "
            "total_recorded=%llu connections=%zu (t_us is relative to the "
            "first printed record; ns is steady_clock)\n",
            (int) getpid (), recs.size (), recs.size () - first, size,
            (unsigned long long) zlink::wake_trace::g_next.load (
              std::memory_order_relaxed),
            conns_.size ());
    {
        //  Seq continuity: printed range, g_next, and why seqs are missing.
        //  filtered = owner filter drops (counted over the whole ring),
        //  overwritten = max(0, g_next - ring_size), trimmed = cut by the
        //  max_lines limit above.
        uint64_t pfirst = 0, plast = 0;
        for (size_t i = first; i < recs.size (); ++i) {
            if (pfirst == 0 || recs[i].seq < pfirst)
                pfirst = recs[i].seq;
            if (recs[i].seq > plast)
                plast = recs[i].seq;
        }
        const uint64_t gnext = zlink::wake_trace::g_next.load (
          std::memory_order_relaxed);
        const uint64_t overwritten = gnext > size ? gnext - size : 0;
        const uint64_t span = plast >= pfirst && plast ? plast - pfirst + 1 : 0;
        append (&out,
                "WAKE_RING_SEQ printed_first_seq=%llu printed_last_seq=%llu "
                "g_next=%llu ring_min_seq=%llu ring_max_seq=%llu "
                "valid_slots=%llu filtered_by_owner=%llu overwritten=%llu "
                "trimmed_by_max_lines=%zu torn_skipped=%llu "
                "empty_seq_in_printed_range=%llu\n",
                (unsigned long long) pfirst, (unsigned long long) plast,
                (unsigned long long) gnext, (unsigned long long) seq_min,
                (unsigned long long) seq_max, (unsigned long long) valid_slots,
                (unsigned long long) owner_dropped,
                (unsigned long long) overwritten, first,
                (unsigned long long) torn_skipped,
                (unsigned long long) (span > recs.size () - first
                                        ? span - (recs.size () - first)
                                        : 0));
        for (std::map<uint32_t, uint64_t>::const_iterator t =
               thread_last_seq.begin ();
             t != thread_last_seq.end (); ++t)
            append (&out, "WAKE_RING_THREAD_LAST thread=%x last_seq=%llu\n",
                    t->first, (unsigned long long) t->second);
    }
    const uint64_t base = recs.size () > first ? recs[first].ns : 0;
    for (size_t i = first; i < recs.size (); ++i) {
        const ring_rec_t &r = recs[i];
        if (r.event >= zlink::wake_trace::ev_loop_turn_begin) {
            append (&out,
                    "WAKE_RING t_us=%.3f ns=%llu peer_port=0 obj=loop ev=%s "
                    "thread=%x objx=%llx gen=%llx a=%llu b=%llu c=%llu\n",
                    (double) (r.ns - base) / 1000.0, (unsigned long long) r.ns,
                    ring_event_name (r.event), r.thread,
                    (unsigned long long) r.obj, (unsigned long long) r.gen,
                    (unsigned long long) r.a, (unsigned long long) r.b,
                    (unsigned long long) r.c);
            continue;
        }
        const owner_t o = owners[r.obj];
        append (&out,
                "WAKE_RING t_us=%.3f ns=%llu peer_port=%d obj=%s ev=%s "
                "thread=%x gen=%llu a=%llu b=%llu c=%llu\n",
                (double) (r.ns - base) / 1000.0, (unsigned long long) r.ns,
                o.peer_port, o.role, ring_event_name (r.event), r.thread,
                (unsigned long long) r.gen, (unsigned long long) r.a,
                (unsigned long long) r.b, (unsigned long long) r.c);
    }
    //  Per I/O-loop thread: longest interval with no record at all, with the
    //  records on both sides. A thread blocked in kevent shows up as a gap
    //  starting at kevent_enter.
    {
        std::set<uint32_t> loop_threads;
        for (size_t i = first; i < recs.size (); ++i) {
            const uint32_t e = recs[i].event;
            if (e == zlink::wake_trace::ev_loop_map
                || e == zlink::wake_trace::ev_loop_turn_begin
                || e == zlink::wake_trace::ev_loop_run_for_enter
                || e == zlink::wake_trace::ev_kevent_enter)
                loop_threads.insert (recs[i].thread);
        }
        for (std::set<uint32_t>::const_iterator t = loop_threads.begin ();
             t != loop_threads.end (); ++t) {
            const ring_rec_t *prev = NULL;
            const ring_rec_t *best_before = NULL;
            const ring_rec_t *best_after = NULL;
            uint64_t best_gap = 0;
            size_t count = 0;
            for (size_t i = first; i < recs.size (); ++i) {
                if (recs[i].thread != *t)
                    continue;
                ++count;
                if (prev && recs[i].ns - prev->ns >= best_gap) {
                    best_gap = recs[i].ns - prev->ns;
                    best_before = prev;
                    best_after = &recs[i];
                }
                prev = &recs[i];
            }
            if (!best_before)
                continue;
            append (&out,
                    "WAKE_LOOP_GAP thread=%x records=%zu gap_ms=%.3f "
                    "before=%s(a=%llu,b=%llu,c=%llu)@t_us=%.3f "
                    "after=%s(a=%llu,b=%llu,c=%llu)@t_us=%.3f\n",
                    *t, count, (double) best_gap / 1e6,
                    ring_event_name (best_before->event),
                    (unsigned long long) best_before->a,
                    (unsigned long long) best_before->b,
                    (unsigned long long) best_before->c,
                    (double) (best_before->ns - base) / 1000.0,
                    ring_event_name (best_after->event),
                    (unsigned long long) best_after->a,
                    (unsigned long long) best_after->b,
                    (unsigned long long) best_after->c,
                    (double) (best_after->ns - base) / 1000.0);
        }
    }
    out.append ("WAKE_RING_END\n");
    emit_text (out);
}
}

#ifndef _WIN32
namespace
{
//  Stall watcher: one thread per test process. Every 20 ms it reads the phase
//  slots; the first I/O slot found in phase 6 or 7 for more than 500 ms
//  triggers (once) a stack collection and a dump of all slots with the
//  handler function resolved through dladdr.
std::atomic<bool> stall_stop (false);
std::atomic<bool> stall_fired (false);
std::thread *stall_thread = NULL;

std::string demangle (const char *name_)
{
    int status = 0;
    char *d = abi::__cxa_demangle (name_, NULL, NULL, &status);
    std::string r (status == 0 && d ? d : name_);
    free (d);
    return r;
}

void stall_dump_slots (uint64_t now_)
{
    using namespace zlink::wake_trace;
    unsigned long long load_addr = 0;
#if defined __APPLE__
    load_addr = (unsigned long long) (uintptr_t) _dyld_get_image_header (0);
#endif
    const uint32_t used = g_phase_next.load (std::memory_order_relaxed);
    const size_t n = used < phase_slots ? used : phase_slots;
    std::string out;
    append (&out, "WAKE_STALL_BEGIN pid=%d pollers=%u load_address=0x%llx\n",
            (int) getpid (), used, load_addr);
    for (size_t i = 0; i < n; ++i) {
        const phase_slot_t &s = g_phase[i];
        if (!s.used.load (std::memory_order_acquire))
            continue;
        const void *fn = s.handler_fn.load (std::memory_order_relaxed);
        std::string sym ("?");
        long long off = -1;
        Dl_info info;
        memset (&info, 0, sizeof (info));
        if (fn && dladdr (fn, &info)) {
            off = (long long) ((const char *) fn - (const char *) info.dli_fbase);
            if (info.dli_sname)
                sym = demangle (info.dli_sname);
        }
        append (&out,
                "WAKE_STALL poller=%p thread=%x phase=%u in_phase_ms=%.3f "
                "handler_fn=%p handler_sym=%s offset=0x%llx\n",
                s.poller.load (std::memory_order_relaxed),
                s.thread.load (std::memory_order_relaxed),
                s.phase.load (std::memory_order_relaxed),
                (double) (int64_t) (now_ - s.phase_ns.load (
                                              std::memory_order_relaxed))
                  / 1e6,
                fn, sym.c_str (), off < 0 ? 0ULL : (unsigned long long) off);
    }
    out.append ("WAKE_STALL_END\n");
    emit_text (out);
}

void stall_watch_loop ()
{
    using namespace zlink::wake_trace;
    while (!stall_stop.load (std::memory_order_relaxed)) {
        std::this_thread::sleep_for (std::chrono::milliseconds (20));
        if (stall_fired.load (std::memory_order_relaxed))
            continue;
        const uint64_t now = now_ns ();
        const uint32_t used = g_phase_next.load (std::memory_order_relaxed);
        const size_t n = used < phase_slots ? used : phase_slots;
        bool hit = false;
        for (size_t i = 0; i < n && !hit; ++i) {
            const phase_slot_t &s = g_phase[i];
            if (!s.used.load (std::memory_order_acquire))
                continue;
            const uint32_t phase = s.phase.load (std::memory_order_relaxed);
            if (phase != 6 && phase != 7)
                continue;
            const int64_t d =
              (int64_t) (now - s.phase_ns.load (std::memory_order_relaxed));
            if (d > 500LL * 1000 * 1000)
                hit = true;
        }
        if (!hit)
            continue;
        stall_fired.store (true, std::memory_order_relaxed);
        const long child = collect_stacks (0, "stall");
        stall_dump_slots (now_ns ());
        reap_child (child, 8000);
    }
}
}
#endif

void wake_stall_watch_start ()
{
#ifndef _WIN32
    if (!stall_thread)
        stall_thread = new std::thread (stall_watch_loop);
#endif
}

void wake_stall_watch_stop ()
{
#ifndef _WIN32
    if (!stall_thread)
        return;
    stall_stop.store (true, std::memory_order_relaxed);
    stall_thread->join ();
    delete stall_thread;
    stall_thread = NULL;
#endif
}

static void append_wake_dump_file (const std::string &out_)
{
    const char *dir = getenv ("ZLINK_WAKE_DUMP_DIR");
    char path[1024];
    snprintf (path, sizeof (path), "%s/wake-dump-%d.txt",
              dir && *dir ? dir : ".", (int) getpid ());
    FILE *f = fopen (path, "a");
    if (f) {
        fputs (out_.c_str (), f);
        fclose (f);
    }
}

void wake_state_dump (const wake_dump_input_t &in_)
{
    const bool pollout_sample = strcmp (in_.stage, "pollout_sample") == 0;
    const bool drain_failure = strcmp (in_.stage, "drain_eagain") == 0;
    std::atomic<bool> &once =
      drain_failure ? dumped_drain : dumped_timeout;
    if (once.exchange (true))
        return;

    //  First thing at the failure verdict, before any collection work.
    if (drain_failure)
        dump_phase_slots (0);

    socket_handle_t server_handle = as_socket_handle (in_.server);
    std::vector<access_t::conn_view_t> server_conns;
    if (!pollout_sample)
        access_t::collect (server_handle.socket, &server_conns);

    //  Match each server connection to a client by TCP port pair.
    std::map<int, size_t> server_by_peer_port;
    for (size_t j = 0; j < server_conns.size (); ++j)
        if (is_data_conn (server_conns[j]))
            server_by_peer_port[server_conns[j].peer_port] = j;

    const size_t n = in_.clients.size ();
    std::vector<access_t::conn_view_t> client_view (n);
    std::vector<int> server_of (n, -1);
    size_t client_conns_found = 0;
    for (size_t i = 0; i < n; ++i) {
        socket_handle_t h = as_socket_handle (in_.clients[i]);
        std::vector<access_t::conn_view_t> cs;
        access_t::collect (h.socket, &cs);
        for (size_t k = 0; k < cs.size (); ++k) {
            if (!is_data_conn (cs[k]))
                continue;
            client_view[i] = cs[k];
            ++client_conns_found;
            std::map<int, size_t>::const_iterator it =
              server_by_peer_port.find (cs[k].local_port);
            if (it != server_by_peer_port.end ())
                server_of[i] = static_cast<int> (it->second);
            break;
        }
    }

    std::string out;
    if (!drain_failure)
        put_unrecovered (&out, in_, client_view);
    if (pollout_sample) {
        fputs (out.c_str (), stdout);
        fflush (stdout);
        append_wake_dump_file (out);
        return;
    }

    size_t observed = 0, drained0 = 0, drained_some = 0, matched = 0;
    size_t srv_read_idle_with_data = 0, srv_stopped = 0, srv_no_read = 0;
    size_t cli_wait_credit = 0, cli_write_pending = 0, cli_nwrite_pos = 0;
    size_t srv_wait_credit = 0, abnormal = 0;
    std::vector<unsigned char> is_abnormal (n, 0);
    for (size_t i = 0; i < n; ++i) {
        const bool seen = in_.pollout_ms[i] >= 0;
        if (seen)
            ++observed;
        if (in_.drained[i] == 0)
            ++drained0;
        else
            ++drained_some;
        const access_t::conn_view_t &c = client_view[i];
        if (c.socket_pipe.waiting_byte_credit)
            ++cli_wait_credit;
        if (c.eng.write_pending)
            ++cli_write_pending;
        if (c.nwrite > 0)
            ++cli_nwrite_pos;
        bool server_odd = false;
        if (server_of[i] >= 0) {
            ++matched;
            const access_t::conn_view_t &s = server_conns[server_of[i]];
            const bool stopped = s.eng.input_decoded_message_backpressure
                                 || s.eng.input_decoder_allocation_backpressure;
            if (stopped)
                ++srv_stopped;
            if (!s.eng.read_pending)
                ++srv_no_read;
            if (!s.eng.read_pending && s.fionread > 0)
                ++srv_read_idle_with_data;
            if (s.session_pipe.waiting_byte_credit)
                ++srv_wait_credit;
            server_odd = stopped || !s.eng.read_pending || s.fionread > 0
                         || s.session_pipe.waiting_byte_credit;
        }
        if (!seen || server_odd) {
            is_abnormal[i] = 1;
            ++abnormal;
        }
    }

    append (&out,
            "WAKE_DUMP stage=%s pid=%d elapsed_since_drain_start_ms=%lld "
            "drained_total=%zu drain_errno=%d clients=%zu "
            "client_conns_found=%zu server_conns=%zu matched=%zu "
            "pollout_observed=%zu pollout_missing=%zu drained_zero=%zu "
            "drained_some=%zu srv_input_stopped=%zu srv_no_pending_read=%zu "
            "srv_no_pending_read_with_fionread=%zu srv_session_wait_credit=%zu "
            "cli_app_wait_credit=%zu cli_write_pending=%zu "
            "cli_nwrite_positive=%zu abnormal_clients=%zu\n",
            in_.stage, (int) getpid (),
            (long long) in_.elapsed_since_drain_start_ms, in_.drained_total,
            in_.drain_errno, n, client_conns_found, server_conns.size (),
            matched, observed, n - observed, drained0, drained_some,
            srv_stopped, srv_no_read, srv_read_idle_with_data, srv_wait_credit,
            cli_wait_credit, cli_write_pending, cli_nwrite_pos, abnormal);

    for (size_t i = 0; i < n; ++i) {
        if (!is_abnormal[i])
            continue;
        append (&out,
                "WAKE_DUMP_CLIENT stage=%s idx=%zu drained=%zu pollout_ms=%lld "
                "wait_token=%llu server_conn=%d",
                in_.stage, i, in_.drained[i], (long long) in_.pollout_ms[i],
                (unsigned long long) in_.wait_tokens[i], server_of[i]);
        put_conn (&out, "cli", client_view[i]);
        if (server_of[i] >= 0)
            put_conn (&out, "srv", server_conns[server_of[i]]);
        out.append ("\n");
    }

    fputs (out.c_str (), stdout);
    fflush (stdout);

    //  Wake-trace ring: the server connections of the abnormal clients, once
    //  per process, after the failure verdict.
    {
        std::vector<const access_t::conn_view_t *> ring_conns;
        for (size_t i = 0; i < n; ++i)
            if (is_abnormal[i] && server_of[i] >= 0)
                ring_conns.push_back (&server_conns[server_of[i]]);
        dump_wake_ring (ring_conns);
    }

    append_wake_dump_file (out);

    //  Only the drain failure gets the follow-up; it already runs after the
    //  test decided it failed, so nothing here touches a passing run.
    if (drain_failure)
        wake_followup (in_);
}

//  --- Syscall timing report (#110 probe 8) ---
//  Printed once at process exit, for failing and passing runs alike. The slow
//  ring and the counters live in wake_trace.hpp (inline, trivially
//  destructible), so they are still valid in this static destructor.
namespace
{
const char *const syscall_names[zlink::wake_trace::sys_kinds] = {
  "recvmsg", "recv", "recvfrom", "sendmsg", "send", "sendto", "kevent",
  "epoll_wait"};

struct syscall_report_t
{
    ~syscall_report_t ()
    {
        using namespace zlink::wake_trace;
        std::string out;
        char buf[512];

        //  Totals: one line.
        snprintf (buf, sizeof (buf), "WAKE_SYSCALL_TOTALS pid=%d threshold_ms=%llu",
                  (int) getpid (),
                  (unsigned long long) (g_slow_threshold_ns / 1000000ull));
        out += buf;
        for (int k = 0; k < sys_kinds; ++k) {
            unsigned long long calls = 0, total = 0, over = 0, mx = 0;
            for (size_t i = 0; i < syscall_stripes; ++i) {
                calls += g_syscall_stripe[i].calls[k].load ();
                total += g_syscall_stripe[i].total_ns[k].load ();
                over += g_syscall_stripe[i].over[k].load ();
                mx = std::max<unsigned long long> (
                  mx, g_syscall_stripe[i].max_ns[k].load ());
            }
            if (calls == 0)
                continue;
            snprintf (buf, sizeof (buf),
                      " %s=calls:%llu,total_ms:%.3f,max_ms:%.3f,over:%llu",
                      syscall_names[k], calls, total / 1e6, mx / 1e6, over);
            out += buf;
        }
        out += "\n";

        //  Slow calls, oldest first (the ring keeps the last 4096).
        const uint64_t next = g_syscall_slow_next.load ();
        const uint64_t first =
          next > syscall_ring_size ? next - syscall_ring_size : 0;
        snprintf (buf, sizeof (buf),
                  "WAKE_SLOW_SYSCALL_BEGIN pid=%d slow_total=%llu printed_from=%llu\n",
                  (int) getpid (), (unsigned long long) next,
                  (unsigned long long) first);
        out += buf;
        for (uint64_t n = first; n < next; ++n) {
            const syscall_slot_t &s = g_syscall_ring[n & (syscall_ring_size - 1)];
            if (s.seq.load (std::memory_order_acquire) != n + 1)
                continue;
            snprintf (buf, sizeof (buf),
                      "WAKE_SLOW_SYSCALL n=%llu kind=%s fd=%d bytes=%u "
                      "result=%lld errno=%d start_ns=%llu dur_ms=%.3f "
                      "timeout_ms=%.3f thread=%x\n",
                      (unsigned long long) n, syscall_names[s.kind], s.fd,
                      s.bytes, (long long) s.result, s.err,
                      (unsigned long long) s.start_ns, s.dur_ns / 1e6,
                      s.aux < 0 ? -1.0 : s.aux / 1e6, s.thread);
            out += buf;
        }
        out += "WAKE_SLOW_SYSCALL_END\n";

        fputs (out.c_str (), stdout);
        fflush (stdout);
        const char *dir = getenv ("ZLINK_WAKE_DUMP_DIR");
        snprintf (buf, sizeof (buf), "%s/wake-syscall-%d.txt",
                  dir && *dir ? dir : ".", (int) getpid ());
        if (FILE *f = fopen (buf, "a")) {
            fputs (out.c_str (), f);
            fclose (f);
        }
    }
};
syscall_report_t g_syscall_report;
}
