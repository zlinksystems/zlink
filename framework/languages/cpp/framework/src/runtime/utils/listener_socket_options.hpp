/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <boost/asio/ip/tcp.hpp>
#include <boost/system/error_code.hpp>

namespace zlink::framework::runtime
{

// Single owner of a listener's address-reuse decision for the Stream and HTTP
// listeners. Windows SO_REUSEADDR lets bind succeed on a port another listener
// already holds, but Core bind reports EADDRINUSE there, so Windows leaves it off.
inline void apply_listener_address_reuse (boost::asio::ip::tcp::acceptor &acceptor,
                                          boost::system::error_code &error)
{
#ifndef _WIN32
    acceptor.set_option (boost::asio::ip::tcp::acceptor::reuse_address (true), error);
#else
    (void) acceptor;
    (void) error;
#endif
}

}
