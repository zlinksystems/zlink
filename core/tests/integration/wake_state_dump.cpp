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
#include "engine/asio/asio_engine.hpp"
#include "sockets/common/socket_base.hpp"

#include <atomic>
#include <chrono>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>
#include <thread>
#include <vector>

#ifndef _WIN32
#include <arpa/inet.h>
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
            io_load (-1)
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
            }
            c.session_pipe = view_pipe (session->_pipe);
            c.socket_pipe = view_pipe (session->_socket_pipe);
            asio_engine_t *const engine =
              dynamic_cast<asio_engine_t *> (session->_engine);
            if (engine) {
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
long collect_stacks (int index_)
{
    const int pid = (int) getpid ();
    char name[96];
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
    stack_child[0] = collect_stacks (1);

    socket_handle_t server_handle = as_socket_handle (in_.server);
    std::map<int, prev_t> prev;
    long long prev_fion_sum = -1;
    for (int k = 1; k <= samples; ++k) {
        std::this_thread::sleep_until (
          t0 + std::chrono::milliseconds (interval_ms * k));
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
            const bool aw = c.session_pipe.published_bytes_read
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
            append (&out, " iothread%zu={mailbox_pending_hint=%d load=%d}", ti,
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

void wake_state_dump (const wake_dump_input_t &in_)
{
    std::atomic<bool> &once =
      strcmp (in_.stage, "drain_eagain") == 0 ? dumped_drain : dumped_timeout;
    if (once.exchange (true))
        return;

    socket_handle_t server_handle = as_socket_handle (in_.server);
    std::vector<access_t::conn_view_t> server_conns;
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

    std::string out;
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

    const char *dir = getenv ("ZLINK_WAKE_DUMP_DIR");
    char path[1024];
    snprintf (path, sizeof (path), "%s/wake-dump-%d.txt",
              dir && *dir ? dir : ".", (int) getpid ());
    FILE *f = fopen (path, "a");
    if (f) {
        fputs (out.c_str (), f);
        fclose (f);
    }

    //  Only the drain failure gets the follow-up; it already runs after the
    //  test decided it failed, so nothing here touches a passing run.
    if (strcmp (in_.stage, "drain_eagain") == 0)
        wake_followup (in_);
}
