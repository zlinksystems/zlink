/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_ASIO_SOCKET_LIFECYCLE_HPP_INCLUDED
#define ZLINK_ASIO_SOCKET_LIFECYCLE_HPP_INCLUDED

#include "utils/fd.hpp"
#include "utils/ip.hpp"

#include <boost/asio/io_context.hpp>
#include <boost/system/error_code.hpp>

#include <memory>

#ifdef ZLINK_HAVE_WINDOWS
#include <boost/asio/windows/overlapped_ptr.hpp>
#include <mswsock.h>
#else
#include <cerrno>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace zlink
{
//  Core opens and accepts every Asio socket through the functions below, so
//  this file alone decides whether a child process inherits it. A child that
//  holds a listening socket keeps its pending accepts from being canceled.

#ifdef ZLINK_HAVE_WINDOWS
//  Asio creates inheritable sockets, so create the socket here and assign it.
template <typename protocol_t>
inline fd_t create_asio_socket (const protocol_t &protocol_, boost::system::error_code &ec_)
{
    const fd_t fd = WSASocketW (protocol_.family (), protocol_.type (), protocol_.protocol (), NULL,
                                0, WSA_FLAG_OVERLAPPED | WSA_FLAG_NO_HANDLE_INHERIT);
    if (fd == retired_fd) {
        ec_.assign (WSAGetLastError (), boost::system::system_category ());
        return fd;
    }

    //  Asio's own open also turns IPV6_V6ONLY off and ignores a failure.
    if (protocol_.family () == AF_INET6) {
        const DWORD v6_only = 0;
        setsockopt (fd, IPPROTO_IPV6, IPV6_V6ONLY, reinterpret_cast<const char *> (&v6_only),
                    sizeof v6_only);
    }
    ec_.clear ();
    return fd;
}
#else
//  Asio takes ownership only when assign succeeds.
template <typename socket_t, typename protocol_t>
inline void assign_asio_socket (socket_t &socket_, const protocol_t &protocol_, fd_t fd_,
                                boost::system::error_code &ec_)
{
    if (fd_ == retired_fd) {
        ec_.assign (errno, boost::system::system_category ());
        return;
    }
    socket_.assign (protocol_, fd_, ec_);
    if (ec_)
        ::close (fd_);
}
#endif

template <typename socket_t, typename protocol_t>
inline void
open_asio_socket (socket_t &socket_, const protocol_t &protocol_, boost::system::error_code &ec_)
{
#ifdef ZLINK_HAVE_WINDOWS
    const fd_t fd = create_asio_socket (protocol_, ec_);
    if (ec_)
        return;
    socket_.assign (protocol_, fd, ec_);
    if (ec_)
        closesocket (fd);
#else
    const fd_t fd = open_socket (protocol_.family (), protocol_.type (), protocol_.protocol ());
    assign_asio_socket (socket_, protocol_, fd, ec_);
#endif
}

#ifdef BOOST_ASIO_HAS_WINDOWS_OVERLAPPED_PTR
struct pending_asio_accept_t
{
    //  AcceptEx asks for 16 bytes more than the largest address.
    enum
    {
        address_size = sizeof (sockaddr_storage) + 16
    };

    pending_asio_accept_t () : fd (retired_fd) {}
    ~pending_asio_accept_t ()
    {
        if (fd != retired_fd)
            closesocket (fd);
    }

    fd_t fd;
    char addresses[2 * address_size];
};
#endif

//  Calls accept_fn_ (socket_, ec) once. The acceptor must outlive that call.
template <typename socket_t, typename acceptor_t, typename accept_fn_t>
inline void async_accept_asio_socket (boost::asio::io_context &io_context_,
                                      acceptor_t &acceptor_,
                                      const std::shared_ptr<socket_t> &socket_,
                                      accept_fn_t accept_fn_)
{
#ifdef BOOST_ASIO_HAS_WINDOWS_OVERLAPPED_PTR
    //  Windows creates the accepted socket before the peer arrives, and Asio
    //  does not expose it until then. Every child started meanwhile would
    //  inherit it, so issue the accept here with a socket of our own.
    boost::system::error_code ec;
    const typename acceptor_t::protocol_type protocol = acceptor_.local_endpoint (ec).protocol ();
    const std::shared_ptr<pending_asio_accept_t> pending =
      std::make_shared<pending_asio_accept_t> ();

    boost::asio::windows::overlapped_ptr operation (
      io_context_, [&io_context_, &acceptor_, socket_, accept_fn_, protocol,
                    pending] (boost::system::error_code result_, size_t) {
          if (!result_) {
              //  Without this the accepted socket has no local or peer address.
              const SOCKET listener = acceptor_.native_handle ();
              if (setsockopt (pending->fd, SOL_SOCKET, SO_UPDATE_ACCEPT_CONTEXT,
                              reinterpret_cast<const char *> (&listener), sizeof listener)
                  != 0)
                  result_.assign (WSAGetLastError (), boost::system::system_category ());
          }
          //  The peer left before it was accepted: wait for the next one, as Asio does.
          if ((result_.value () == ERROR_NETNAME_DELETED || result_.value () == WSAECONNABORTED)
              && acceptor_.is_open ()) {
              async_accept_asio_socket (io_context_, acceptor_, socket_, accept_fn_);
              return;
          }
          if (!result_)
              socket_->assign (protocol, pending->fd, result_);
          if (!result_)
              pending->fd = retired_fd;
          accept_fn_ (socket_, result_);
      });

    if (!ec)
        pending->fd = create_asio_socket (protocol, ec);
    if (!ec) {
        DWORD received = 0;
        if (!AcceptEx (acceptor_.native_handle (), pending->fd, pending->addresses, 0,
                       pending_asio_accept_t::address_size, pending_asio_accept_t::address_size,
                       &received, operation.get ()))
            ec.assign (WSAGetLastError (), boost::system::system_category ());
    }
    if (!ec || ec.value () == WSA_IO_PENDING)
        operation.release ();
    else
        operation.complete (ec, 0);
#elif !defined(ZLINK_HAVE_WINDOWS) && defined(HAVE_ACCEPT4) && defined(ZLINK_HAVE_SOCK_CLOEXEC)
    //  Asio makes the listener nonblocking for async_wait. Accept atomically
    //  with close-on-exec before another thread can fork.
    acceptor_.async_wait (
      acceptor_t::wait_read,
      [&io_context_, &acceptor_, socket_, accept_fn_] (boost::system::error_code ec_) {
          if (!ec_ && !acceptor_.is_open ())
              ec_ = boost::asio::error::operation_aborted;
          if (ec_) {
              accept_fn_ (socket_, ec_);
              return;
          }
          const auto protocol = acceptor_.local_endpoint (ec_).protocol ();
          if (!ec_) {
              const fd_t fd = ::accept4 (acceptor_.native_handle (), NULL, NULL, SOCK_CLOEXEC);
              //  Another pending accept may have consumed the ready peer.
              if (fd == retired_fd
                  && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR
                      || errno == ECONNABORTED || errno == EPROTO)) {
                  async_accept_asio_socket (io_context_, acceptor_, socket_, accept_fn_);
                  return;
              }
              assign_asio_socket (*socket_, protocol, fd, ec_);
          }
          accept_fn_ (socket_, ec_);
      });
#else
    (void) io_context_;
    acceptor_.async_accept (*socket_, [socket_, accept_fn_] (const boost::system::error_code &ec_) {
        if (!ec_)
            make_socket_noninheritable (socket_->native_handle ());
        accept_fn_ (socket_, ec_);
    });
#endif
}

template <typename socket_t, typename closed_fn_t>
inline void close_asio_socket_if_open (socket_t &socket_, closed_fn_t closed_fn_)
{
    if (!socket_.is_open ())
        return;

    const auto fd = socket_.native_handle ();
    boost::system::error_code ec;
    socket_.close (ec);
    closed_fn_ (fd);
}
}

#endif
