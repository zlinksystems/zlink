/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#ifdef ZLINK_CASE9_DIAG
#include "case9_diag.hpp"
#include <boost/system/error_code.hpp>
#include <cstddef>
#include <cstring>

namespace zlink
{
namespace case9_diag
{
struct tracked_handler_t
{
    int read_fd = -1;
};

inline void creation (const boost::asio::execution_context &,
                      tracked_handler_t &handler_, const char *,
                      const void *, std::uintmax_t fd_, const char *op_)
{
    if (std::strcmp (op_, "async_receive") == 0
        && record (static_cast<int> (fd_), event_t::tcp_arm))
        handler_.read_fd = static_cast<int> (fd_);
}

struct completion_t
{
    explicit completion_t (const tracked_handler_t &handler_) :
        read_fd (handler_.read_fd)
    {
    }

    void begin () const {}
    template <typename T> void begin (const T &) const {}
    template <typename T> void begin (const boost::system::error_code &, const T &) const {}

    void begin (const boost::system::error_code &ec_, std::size_t bytes_) const
    {
        if (read_fd >= 0)
            record (read_fd, event_t::tcp_done, bytes_, ec_.value ());
    }

    int read_fd;
};

template <typename... Args>
inline void reactor_operation (const tracked_handler_t &, const char *, const Args &...)
{
}

inline void reactor_operation (const tracked_handler_t &handler_, const char *,
                               const boost::system::error_code &ec_, std::size_t bytes_)
{
    if (handler_.read_fd >= 0)
        record (handler_.read_fd, event_t::tcp_recv, bytes_, ec_.value ());
}
}
}

#define BOOST_ASIO_INHERIT_TRACKED_HANDLER : public ::zlink::case9_diag::tracked_handler_t
#define BOOST_ASIO_ALSO_INHERIT_TRACKED_HANDLER , public ::zlink::case9_diag::tracked_handler_t
#define BOOST_ASIO_HANDLER_TRACKING_INIT (void) 0
#define BOOST_ASIO_HANDLER_LOCATION(args) (void) 0
#define BOOST_ASIO_HANDLER_CREATION(args) ::zlink::case9_diag::creation args
#define BOOST_ASIO_HANDLER_COMPLETION(args) ::zlink::case9_diag::completion_t case9_completion args
#define BOOST_ASIO_HANDLER_INVOCATION_BEGIN(args) case9_completion.begin args
#define BOOST_ASIO_HANDLER_INVOCATION_END (void) 0
#define BOOST_ASIO_HANDLER_OPERATION(args) (void) 0
#define BOOST_ASIO_HANDLER_REACTOR_REGISTRATION(args) ZLINK_CASE9_REGISTER args
#define ZLINK_CASE9_REGISTER(ctx, fd, registration) ::zlink::case9_diag::registered (&(ctx), static_cast<int> (fd), registration)
#define BOOST_ASIO_HANDLER_REACTOR_DEREGISTRATION(args) ZLINK_CASE9_DEREGISTER args
#define ZLINK_CASE9_DEREGISTER(ctx, fd, registration) ::zlink::case9_diag::deregistered (static_cast<int> (fd), registration)
#define BOOST_ASIO_HANDLER_REACTOR_READ_EVENT 1
#define BOOST_ASIO_HANDLER_REACTOR_WRITE_EVENT 2
#define BOOST_ASIO_HANDLER_REACTOR_ERROR_EVENT 4
#define BOOST_ASIO_HANDLER_REACTOR_EVENTS(args) ZLINK_CASE9_REACTOR_EVENTS args
#define ZLINK_CASE9_REACTOR_EVENTS(ctx, registration, events) ::zlink::case9_diag::reactor_read (registration, events)
#define BOOST_ASIO_HANDLER_REACTOR_OPERATION(args) ::zlink::case9_diag::reactor_operation args
#endif
