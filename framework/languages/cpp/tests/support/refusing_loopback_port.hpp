/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <string>

namespace zlink::framework::tests
{
// Holds a loopback port that refuses connections until listen () is called.
//
// The port is the local port of an established connection. No socket listens on it, so a new
// connection is refused at once, and it is in use, so no other process gets it from bind (0).
// A socket that is only bound holds a port too, but macOS leaves a connection to it unanswered.
class refusing_loopback_port_t
{
    using tcp = boost::asio::ip::tcp;

  public:
    refusing_loopback_port_t () :
        _peer (_io, {boost::asio::ip::address_v4::loopback (), 0}), _holder (_io, tcp::v4 ())
    {
        // listen () can share the port only if both sockets set this option.
        _holder.set_option (tcp::socket::reuse_address (true));
        _holder.bind ({boost::asio::ip::address_v4::loopback (), 0});
        _holder.connect (_peer.local_endpoint ());
    }

    std::string endpoint () const
    {
        return "tcp://127.0.0.1:" + std::to_string (_holder.local_endpoint ().port ());
    }

    // The port accepts connections from here on. Throws boost::system::system_error.
    tcp::acceptor listen (boost::asio::io_context &io) const
    {
        return tcp::acceptor (io, _holder.local_endpoint ());
    }

  private:
    boost::asio::io_context _io;
    tcp::acceptor _peer;
    tcp::socket _holder;
};
} // namespace zlink::framework::tests
