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
#include "core/own.hpp"
#include "core/pipe.hpp"
#include "core/session_base.hpp"
#include "engine/asio/asio_engine.hpp"
#include "sockets/common/socket_base.hpp"

#include <atomic>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>
#include <vector>

#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <unistd.h>
#if defined __linux__
#include <linux/sockios.h>
#endif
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
            peer_port (0)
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
}
