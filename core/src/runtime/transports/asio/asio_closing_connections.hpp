/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_ASIO_CLOSING_CONNECTIONS_HPP_INCLUDED
#define ZLINK_ASIO_CLOSING_CONNECTIONS_HPP_INCLUDED

#include "core/connection_close.hpp"

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/buffer.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/execution/context.hpp>
#include <boost/asio/execution_context.hpp>
#include <boost/asio/generic/stream_protocol.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/query.hpp>
#include <boost/asio/steady_timer.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <memory>
#include <utility>

namespace zlink
{
//  Ends the stream connections of one io_context, whatever transport ran on them.
//
//  Closing a socket at once can end the connection with RST instead of FIN, and
//  a peer then loses bytes that were already sent to it. So only the sending
//  side ends at once. The socket stays here, and what still arrives is thrown
//  away until the peer closes too.
//
//  Runs on the thread of the io_context only.
class asio_closing_connections_t : public boost::asio::execution_context::service
{
  public:
    typedef boost::asio::generic::stream_protocol::socket socket_t;

    inline static boost::asio::execution_context::id id;

    explicit asio_closing_connections_t (boost::asio::execution_context &context_) :
        boost::asio::execution_context::service (context_), _count (0)
    {
    }

    //  Takes the socket out of its transport, so an operation of that transport
    //  that is still queued finds its own socket closed and cannot start another.
    static void close (socket_t socket_, const connection_close_t &how_)
    {
        if (!socket_.is_open ())
            return;
        boost::system::error_code ec;
        socket_.cancel (ec);
        const std::chrono::milliseconds limit = peer_close_limit (how_.linger);
        if (limit.count () == 0) {
            socket_.shutdown (socket_t::shutdown_both, ec);
            return;
        }

        boost::asio::execution_context &context =
          boost::asio::query (socket_.get_executor (), boost::asio::execution::context);
        boost::asio::use_service<asio_closing_connections_t> (context).wait_for_peer (
          std::make_shared<connection_t> (std::move (socket_), limit, how_));
    }

    //  The I/O thread must not end before this is true: its end would cut the
    //  remaining connections.
    bool empty () const { return _count == 0; }

    //  How long a closed connection waits for its peer. LINGER 0 does not wait.
    //  Otherwise the wait ends with the linger period, and after one second at
    //  the latest: a peer that never closes, or never stops sending, must not
    //  keep the socket and the context.
    static std::chrono::milliseconds peer_close_limit (int linger_)
    {
        const int longest = 1000;
        return std::chrono::milliseconds (linger_ < 0 ? longest : std::min (linger_, longest));
    }

  private:
    struct connection_t
    {
        connection_t (socket_t &&socket_,
                      std::chrono::milliseconds limit_,
                      const connection_close_t &how_) :
            socket (std::move (socket_)),
            limit (socket.get_executor (), limit_),
            peer_done (false),
            sending_ended (false),
            how (how_)
        {
        }

        //  Open until finish ().
        socket_t socket;
        boost::asio::steady_timer limit;
        //  The peer has ended its sending side, or the limit has passed.
        bool peer_done;
        bool sending_ended;
        connection_close_t how;
        //  Nobody reads these bytes, but the operating system can write to the
        //  buffers of all pending reads at the same time, so connections cannot
        //  share one. One page: a server can close thousands of connections at
        //  once, and each keeps its buffer for up to a second.
        unsigned char discarded[4096];
    };

    void wait_for_peer (const std::shared_ptr<connection_t> &connection_)
    {
        ++_count;
        connection_->limit.async_wait ([this, connection_] (const boost::system::error_code &ec_) {
            if (ec_)
                return;
            connection_->peer_done = true;
            finish_when_done (connection_);
        });
        discard_input (connection_);

        //  The end of the Completion connection comes from its own thread.
        const bool completion_first =
          connection_->how.after_completion
          && connection_->how.after_completion->wait_for_completion ([this, connection_] () {
                 boost::asio::post (connection_->socket.get_executor (),
                                    [this, connection_] () { end_sending (connection_); });
             });
        if (!completion_first)
            end_sending (connection_);
    }

    void end_sending (const std::shared_ptr<connection_t> &connection_)
    {
        boost::system::error_code ec;
        connection_->socket.shutdown (socket_t::shutdown_send, ec);
        connection_->sending_ended = true;
        if (ec)
            finish (connection_);
        else
            finish_when_done (connection_);
    }

    void discard_input (const std::shared_ptr<connection_t> &connection_)
    {
        connection_->socket.async_read_some (
          boost::asio::buffer (connection_->discarded),
          [this, connection_] (const boost::system::error_code &ec_, std::size_t) {
              if (!ec_)
                  discard_input (connection_);
              else if (ec_ == boost::asio::error::eof) {
                  connection_->peer_done = true;
                  finish_when_done (connection_);
              } else
                  finish (connection_);
          });
    }

    //  The end of the peer's sending side only means that no more input comes.
    //  The peer can still read, so this side ends its sending in its own time.
    void finish_when_done (const std::shared_ptr<connection_t> &connection_)
    {
        if (connection_->peer_done && connection_->sending_ended)
            finish (connection_);
    }

    //  The only place where a connection leaves. A handler that was already
    //  queued finds the socket closed.
    void finish (const std::shared_ptr<connection_t> &connection_)
    {
        if (!connection_->socket.is_open ())
            return;
        if (connection_->how.after_completion)
            connection_->how.after_completion->stop_waiting ();
        boost::system::error_code ignored;
        connection_->socket.close (ignored);
        connection_->limit.cancel ();
        //  Another I/O thread may wait for this before it can end.
        connection_->how.completion.reset ();
        --_count;
    }

    void shutdown () override {}

    std::size_t _count;
};
}

#endif
