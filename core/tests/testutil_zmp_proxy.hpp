/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_TESTUTIL_ZMP_PROXY_HPP
#define ZLINK_TESTUTIL_ZMP_PROXY_HPP

// Loopback TCP proxy that understands ZMP frame boundaries. A test can hold
// one direction of one physical connection after HELLO, stop reading it, or
// cut it, without touching the sockets at either end.

#include "testutil.hpp"
#include "testutil_zmp_wire.hpp"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

class zmp_proxy_t
{
  public:
    enum direction_t
    {
        to_server = 0,
        to_client = 1
    };

    explicit zmp_proxy_t (int server_port_) :
        _server_port (server_port_), _stop (false), _marker_port (-1), _accepted (0)
    {
        _hold_ready_lanes[0] = 0;
        _hold_ready_lanes[1] = 0;
        _listener = socket (AF_INET, SOCK_STREAM, 0);
        sockaddr_in address = loopback (0);
        (void) bind (_listener, reinterpret_cast<sockaddr *> (&address), sizeof address);
        (void) listen (_listener, 64);
        socklen_t size = sizeof address;
        (void) getsockname (_listener, reinterpret_cast<sockaddr *> (&address), &size);
        _endpoint = "tcp://127.0.0.1:" + std::to_string (ntohs (address.sin_port));
        _worker = std::thread (&zmp_proxy_t::run, this);
    }

    ~zmp_proxy_t ()
    {
        _stop = true;
        _worker.join ();
        for (size_t i = 0; i != _links.size (); ++i)
            close_link (*_links[i]);
        ::close (_listener);
    }

    const char *endpoint () const { return _endpoint.c_str (); }

    // READY frames of links whose lane bit is set stay in the proxy.
    void hold_ready (direction_t direction_, unsigned lane_mask_)
    {
        _hold_ready_lanes[direction_] = lane_mask_;
    }

    size_t links ()
    {
        std::lock_guard<std::mutex> lock (_sync);
        return _links.size ();
    }

    // Connections taken from the listener, even if no server answered for them.
    size_t accepted () const { return _accepted; }

    // Waits until every connection that reached the listener before this call
    // counts in accepted (). The listener hands them out in order, so a
    // connection made here, which does not count, comes after all of them.
    bool accept_pending (int timeout_ms_)
    {
        const int marker = socket (AF_INET, SOCK_STREAM, 0);
        sockaddr_in address = loopback (0);
        socklen_t size = sizeof address;
        (void) bind (marker, reinterpret_cast<sockaddr *> (&address), sizeof address);
        (void) getsockname (marker, reinterpret_cast<sockaddr *> (&address), &size);
        _marker_port = ntohs (address.sin_port);
        timeval timeout;
        timeout.tv_sec = timeout_ms_ / 1000;
        timeout.tv_usec = (timeout_ms_ % 1000) * 1000;
        (void) setsockopt (marker, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);
        size = sizeof address;
        (void) getsockname (_listener, reinterpret_cast<sockaddr *> (&address), &size);
        // The proxy closes the marker as soon as it has accepted it.
        char byte;
        const bool done =
          connect (marker, reinterpret_cast<sockaddr *> (&address), sizeof address) == 0
          && recv (marker, &byte, sizeof byte, 0) == 0;
        ::close (marker);
        _marker_port = -1;
        return done;
    }

    // Lane announced by the link's READY, or -1 before one was seen.
    int lane (size_t link_) { return at (link_)->lane; }
    int requests (size_t link_, direction_t direction_)
    {
        return at (link_)->stream[direction_].requests;
    }
    void hold (size_t link_, direction_t direction_, bool held_)
    {
        at (link_)->stream[direction_].held = held_;
    }
    void stall (size_t link_, direction_t direction_, bool stalled_)
    {
        at (link_)->stream[direction_].stalled = stalled_;
    }
    // Stops both directions of the link at the start of the first frame that is
    // larger than size_. stalled () tells when that has happened.
    void stall_at_frame_over (size_t link_, size_t size_) { at (link_)->stall_over = size_; }
    bool stalled (size_t link_, direction_t direction_)
    {
        return at (link_)->stream[direction_].stalled;
    }
    // Whether either end of the link is gone.
    bool closed (size_t link_) { return at (link_)->closed; }
    void cut (size_t link_) { at (link_)->cut = true; }
    void cut_all ()
    {
        std::lock_guard<std::mutex> lock (_sync);
        for (size_t i = 0; i != _links.size (); ++i)
            _links[i]->cut = true;
    }

  private:
    struct stream_t
    {
        stream_t () : requests (0), held (false), stalled (false) {}
        std::vector<unsigned char> in;
        std::vector<unsigned char> out;
        std::atomic<int> requests;
        std::atomic<bool> held;
        std::atomic<bool> stalled;
    };

    struct link_t
    {
        link_t () : lane (-1), stall_over (0), cut (false), closed (false) { fd[0] = fd[1] = -1; }
        // stream[to_server] reads fd[0] (client) and writes fd[1] (server).
        int fd[2];
        stream_t stream[2];
        std::atomic<int> lane;
        std::atomic<size_t> stall_over;
        std::atomic<bool> cut;
        std::atomic<bool> closed;
    };

    static sockaddr_in loopback (int port_)
    {
        sockaddr_in address;
        memset (&address, 0, sizeof address);
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
        address.sin_port = htons (static_cast<uint16_t> (port_));
        return address;
    }

    link_t *at (size_t link_)
    {
        std::lock_guard<std::mutex> lock (_sync);
        return _links.at (link_).get ();
    }

    static void close_link (link_t &link_)
    {
        if (link_.closed)
            return;
        for (int i = 0; i != 2; ++i)
            ::close (link_.fd[i]);
        link_.closed = true;
    }

    void accept_link ()
    {
        std::unique_ptr<link_t> link (new link_t);
        sockaddr_in peer = loopback (0);
        socklen_t peer_size = sizeof peer;
        link->fd[0] = accept (_listener, reinterpret_cast<sockaddr *> (&peer), &peer_size);
        if (link->fd[0] >= 0 && ntohs (peer.sin_port) == _marker_port) {
            ::close (link->fd[0]);
            return;
        }
        ++_accepted;
        link->fd[1] = socket (AF_INET, SOCK_STREAM, 0);
        const sockaddr_in server = loopback (_server_port);
        if (connect (link->fd[1], reinterpret_cast<const sockaddr *> (&server), sizeof server)
            != 0) {
            close_link (*link);
            return;
        }
        const int one = 1;
        for (int i = 0; i != 2; ++i) {
            (void) setsockopt (link->fd[i], IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
#ifdef SO_NOSIGPIPE
            // macOS has no MSG_NOSIGNAL; testutil.hpp defines it as 0 there.
            (void) setsockopt (link->fd[i], SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
            (void) fcntl (link->fd[i], F_SETFL, O_NONBLOCK);
        }
        std::lock_guard<std::mutex> lock (_sync);
        _links.push_back (std::move (link));
    }

    void inspect_ready (link_t &link_, int direction_, const unsigned char *body_, size_t size_)
    {
        static const char name[] = "Zlink-Lane";
        const size_t name_size = sizeof name - 1;
        for (size_t i = 0; i + name_size + 5 <= size_; ++i)
            if (memcmp (body_ + i, name, name_size) == 0 && body_[i + name_size] == 0)
                link_.lane = body_[i + name_size + 4];
        const int lane = link_.lane;
        if (lane >= 0 && (_hold_ready_lanes[direction_] & (1u << lane)) != 0)
            link_.stream[direction_].held = true;
    }

    void forward_frames (link_t &link_, int direction_)
    {
        using namespace test_zmp_wire;
        stream_t &stream = link_.stream[direction_];
        size_t used = 0;
        while (stream.in.size () - used >= zmp_header_size) {
            const unsigned char *const frame = &stream.in[used];
            const bool request_reply = zmp_is_request_reply_kind (frame[3]);
            const size_t header = request_reply ? zmp_request_reply_header_size : zmp_header_size;
            const size_t size = header + get_uint32 (frame + 4);
            if (link_.stall_over != 0 && size > link_.stall_over) {
                link_.stall_over = 0;
                link_.stream[to_server].stalled = true;
                link_.stream[to_client].stalled = true;
            }
            if (stream.in.size () - used < size)
                break;
            if ((frame[2] & zmp_flag_control) != 0 && size > header
                && frame[header] == zmp_control_ready && !stream.held)
                inspect_ready (link_, direction_, frame + header, size - header);
            if (stream.held)
                break;
            if (frame[3] == zmp_kind_request && (frame[2] & zmp_flag_more) == 0)
                ++stream.requests;
            stream.out.insert (stream.out.end (), frame, frame + size);
            used += size;
        }
        stream.in.erase (stream.in.begin (), stream.in.begin () + used);
    }

    // Returns false when either end is gone.
    bool pump (link_t &link_, int direction_, short readable_)
    {
        stream_t &stream = link_.stream[direction_];
        // Unless the direction is held, in has only the start of one frame.
        const size_t waiting = stream.out.size () + (stream.held ? stream.in.size () : 0);
        if (readable_ && !stream.stalled && waiting < 262144) {
            unsigned char buffer[16384];
            const ssize_t size = recv (link_.fd[direction_], buffer, sizeof buffer, 0);
            if (size == 0 || (size < 0 && errno != EAGAIN && errno != EINTR))
                return false;
            if (size > 0)
                stream.in.insert (stream.in.end (), buffer, buffer + size);
        }
        forward_frames (link_, direction_);
        if (!stream.out.empty ()) {
            const ssize_t size =
              send (link_.fd[1 - direction_], &stream.out[0], stream.out.size (), MSG_NOSIGNAL);
            if (size < 0 && errno != EAGAIN && errno != EINTR)
                return false;
            if (size > 0)
                stream.out.erase (stream.out.begin (), stream.out.begin () + size);
        }
        return true;
    }

    void run ()
    {
        while (!_stop) {
            std::vector<pollfd> items (1);
            items[0].fd = _listener;
            items[0].events = POLLIN;
            const size_t count = links ();
            for (size_t i = 0; i != count; ++i)
                for (int side = 0; side != 2; ++side) {
                    pollfd item = {-1, POLLIN, 0};
                    if (!_links[i]->closed && !_links[i]->stream[side].stalled)
                        item.fd = _links[i]->fd[side];
                    items.push_back (item);
                }
            (void) poll (&items[0], items.size (), 1);
            for (size_t i = 0; i != count; ++i) {
                link_t &link = *_links[i];
                if (link.closed)
                    continue;
                const bool alive = !link.cut && pump (link, 0, items[1 + 2 * i].revents)
                                   && pump (link, 1, items[2 + 2 * i].revents);
                if (!alive)
                    close_link (link);
            }
            if ((items[0].revents & POLLIN) != 0)
                accept_link ();
        }
    }

    int _server_port;
    int _listener;
    std::string _endpoint;
    std::atomic<bool> _stop;
    std::atomic<int> _marker_port;
    std::atomic<size_t> _accepted;
    std::atomic<unsigned> _hold_ready_lanes[2];
    std::mutex _sync;
    std::vector<std::unique_ptr<link_t>> _links;
    std::thread _worker;
};

#endif
