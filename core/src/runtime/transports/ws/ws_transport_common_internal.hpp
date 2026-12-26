/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_WS_TRANSPORT_COMMON_INTERNAL_HPP_INCLUDED__
#define __ZLINK_WS_TRANSPORT_COMMON_INTERNAL_HPP_INCLUDED__

#include "core/poller.hpp"
#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO && defined ZLINK_HAVE_ASIO_WS

#include <boost/asio.hpp>
#include <boost/beast/websocket.hpp>
#if defined ZLINK_HAVE_ASIO_SSL
#include <boost/asio/ssl/error.hpp>
#endif
#include <cerrno>
#include <cstdio>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "core/address.hpp"
#include "engine/asio/i_asio_transport.hpp"
#include "transports/ws/ws_batch_policy.hpp"
#include "utils/env.hpp"

namespace zlink
{
namespace ws_transport_common_internal
{
// open() always assigns the descriptor to its owning io_context. Keep that
// executor type through Beast's composed operations instead of erasing and
// reconstructing the same executor at every continuation.
typedef boost::asio::basic_stream_socket<
  boost::asio::ip::tcp, boost::asio::io_context::executor_type> socket_t;

inline boost::asio::ip::tcp protocol_for_fd (fd_t fd_)
{
    sockaddr_storage ss;
    const zlink_socklen_t sl = get_socket_address (fd_, socket_end_local, &ss);
    if (sl != 0 && ss.ss_family == AF_INET6)
        return boost::asio::ip::tcp::v6 ();
    return boost::asio::ip::tcp::v4 ();
}

inline size_t write_buffer_bytes_for_payload (size_t payload_bytes_)
{
    static const size_t maximum =
      env::positive_size ("ZLINK_WS_WRITE_BUFFER_BYTES",
                          ws_batch_policy::zmp_send_batch_max_size ());
    const size_t initial =
      std::min (maximum, ws_batch_policy::write_buffer_initial_size ());
    return payload_bytes_ > initial ? maximum : initial;
}

inline size_t read_message_max ()
{
    static const size_t value =
      env::positive_size ("ZLINK_WS_READ_MESSAGE_MAX", 64 * 1024 * 1024);
    return value;
}

inline void debug_read_failure (const char *category_,
                                const boost::system::error_code &ec_)
{
#ifdef ZLINK_ASIO_DEBUG
    fprintf (stderr, "[ASIO:%s] read failed: %s\n", category_, ec_.message ().c_str ());
#else
    (void) category_;
    (void) ec_;
#endif
}

inline void debug_write_completion (const char *category_,
                                    const char *operation_,
                                    const boost::system::error_code &ec_,
                                    std::size_t bytes_transferred_)
{
#ifdef ZLINK_ASIO_DEBUG
    fprintf (stderr, "[ASIO:%s] %s complete: ec=%s, bytes=%zu\n", category_, operation_,
             ec_.message ().c_str (), bytes_transferred_);
#else
    (void) category_;
    (void) operation_;
    (void) ec_;
    (void) bytes_transferred_;
#endif
}

inline void debug_write_failure (const char *category_,
                                 bool secure_,
                                 const boost::system::error_code &ec_)
{
#ifdef ZLINK_ASIO_DEBUG
    fprintf (stderr, "[ASIO:%s] write_some%s error: %s\n", category_,
             secure_ ? " SSL" : "", ec_.message ().c_str ());
#else
    (void) category_;
    (void) secure_;
    (void) ec_;
#endif
}

template <typename connection_t>
inline void configure_stream (connection_t *connection_)
{
    connection_->stream.binary (true);
    connection_->stream.auto_fragment (false);
    connection_->stream.read_message_max (read_message_max ());
}

template <typename connection_t>
inline void prepare_write (connection_t *connection_, size_t payload_size_)
{
    connection_->stream.write_buffer_bytes (write_buffer_bytes_for_payload (payload_size_));
}

template <typename connection_t>
inline bool read_message_binary (const std::shared_ptr<connection_t> &connection_)
{
    return !connection_ || connection_->read_message_state.is_binary ();
}

template <typename connection_t>
inline bool last_read_eof (const std::shared_ptr<connection_t> &connection_)
{
    return connection_ && connection_->read_eof;
}

// Bound consecutive WS read deliveries before posting to the owning context
// so queued work can run between groups. The first delivery counts toward it.
// The WS/WSS transport owns this bound. In #29's macOS Intel kqueue trials,
// q=8, 32 and 128 all passed case 9. q=32 yields less often than q=8 and
// delayed the peer read by 63 WS completions compared with 255 at q=128.
// On main with #319, q=32 passed case 9 in 5/5 runs (build.yml 49317373353).
constexpr std::size_t read_completion_quantum = 32;

struct read_result_t
{
    i_asio_transport::completion_handler_t handler;
    boost::system::error_code error;
    std::size_t bytes;
};

struct read_completion_turn_t
{
    static read_completion_turn_t *&current () noexcept
    {
        static thread_local read_completion_turn_t *turn = nullptr;
        return turn;
    }

    explicit read_completion_turn_t (const void *owner_) :
        owner (owner_),
        remaining (read_completion_quantum - 1),
        capturing (false),
        previous (std::exchange (current (), this))
    {
    }

    ~read_completion_turn_t () { current () = previous; }

    const void *const owner;
    std::size_t remaining;
    bool capturing;
    std::optional<read_result_t> next;
    read_completion_turn_t *const previous;
};

template <typename Connection> struct read_handler_t;
template <typename Handler, typename Default> struct associated_read_result;

template <typename Handler, typename Default, typename = void>
struct associated_read_result_impl
{
    using type = std::false_type;
    static type get (const Handler &, const Default & = Default ()) noexcept
    {
        return {};
    }
};

template <typename Handler, typename Default>
struct associated_read_result_impl<
  Handler, Default,
  std::void_t<typename boost::asio::associator<
    associated_read_result, Handler, Default>::type> > :
    boost::asio::associator<associated_read_result, Handler, Default>
{
};

template <typename Handler, typename Default>
struct associated_read_result : associated_read_result_impl<Handler, Default>
{
};

template <typename Connection, typename Default>
struct associated_read_result<read_handler_t<Connection>, Default>
{
    using type = std::true_type;
    static type get (const read_handler_t<Connection> &,
                     const Default & = Default ()) noexcept
    {
        return {};
    }
};

struct read_immediate_executor_t
{
    boost::asio::io_context::executor_type executor;
    const void *owner;

    bool operator== (const read_immediate_executor_t &other_) const noexcept
    {
        return executor == other_.executor && owner == other_.owner;
    }

    bool operator!= (const read_immediate_executor_t &other_) const noexcept
    {
        return !(*this == other_);
    }

    template <typename Function>
    void execute (Function &&function_) const
    {
        // Asio's binders forward the association of the final handler.
        // Beast's read coroutine and lower I/O handlers may also use this
        // executor, but carry no final-result association.
        if constexpr (associated_read_result<std::decay_t<Function>,
                                             std::false_type>::type::value) {
            auto *const turn = read_completion_turn_t::current ();
            if (turn && turn->owner == owner && turn->remaining) {
                --turn->remaining;
                turn->capturing = true;
                std::forward<Function> (function_) ();
                turn->capturing = false;
                return;
            }
        }
        boost::asio::post (executor, std::forward<Function> (function_));
    }

    // Asio disables executor trait deduction in MSVC C++17 and uses the TS
    // executor interface for dispatch.
    boost::asio::io_context &context () const noexcept
    {
        return executor.context ();
    }

    void on_work_started () const noexcept { executor.on_work_started (); }
    void on_work_finished () const noexcept { executor.on_work_finished (); }

    template <typename Function, typename Allocator>
    void dispatch (Function &&function_, const Allocator &) const
    {
        execute (std::forward<Function> (function_));
    }

    template <typename Function, typename Allocator>
    void post (Function &&function_, const Allocator &allocator_) const
    {
        executor.post (std::forward<Function> (function_), allocator_);
    }

    template <typename Function, typename Allocator>
    void defer (Function &&function_, const Allocator &allocator_) const
    {
        executor.defer (std::forward<Function> (function_), allocator_);
    }
};
static_assert (boost::asio::is_executor<read_immediate_executor_t>::value);

template <typename Connection>
struct read_handler_t
{
    using immediate_executor_type = read_immediate_executor_t;

    std::shared_ptr<Connection> connection;
    i_asio_transport::completion_handler_t handler;
    const char *debug_category;

    immediate_executor_type get_immediate_executor () const noexcept
    {
        return {connection->stream.get_executor (), connection.get ()};
    }

    void operator() (const boost::system::error_code &ec_, std::size_t bytes_)
    {
        read_result_t result = {std::move (handler), ec_, bytes_};
        auto *const current = read_completion_turn_t::current ();
        if (current && current->capturing) {
            current->next.emplace (std::move (result));
            return;
        }

        // Only the delivered callback may submit the next read. Capture a
        // ready result in this turn, then deliver it after submission returns.
        // A pending Beast operation owns its handler and no turn reference.
        read_completion_turn_t turn (connection.get ());
        for (;;) {
            connection->read_message_state.finish (
              !result.error ? connection->stream.got_binary () : true);
            if (result.error)
                debug_read_failure (debug_category, result.error);
            if (result.handler)
                result.handler (result.error, result.bytes);
            if (!turn.next)
                return;
            result = std::move (*turn.next);
            turn.next.reset ();
        }
    }
};

template <typename connection_t>
void async_read_some (std::shared_ptr<connection_t> connection_,
                      bool ready_,
                      unsigned char *buffer_,
                      std::size_t buffer_size_,
                      i_asio_transport::completion_handler_t handler_,
                      const char *debug_category_)
{
    if (!connection_ || !ready_) {
        if (handler_)
            handler_ (boost::asio::error::not_connected, 0);
        return;
    }

    connection_->read_message_state.reset ();
    if (buffer_size_ == 0) {
        if (handler_) {
            boost::asio::post (connection_->stream.get_executor (),
                               [handler = std::move (handler_)] () {
                                   handler (boost::system::error_code (), 0);
                               });
        }
        return;
    }

    connection_->stream.async_read_some (
      boost::asio::buffer (buffer_, buffer_size_),
      read_handler_t<connection_t>{std::move (connection_), std::move (handler_),
                                   debug_category_});
}

template <typename connection_t>
std::size_t read_some (connection_t *connection_,
                       bool ready_,
                       const boost::system::error_category *secure_error_category_,
                       std::uint8_t *buffer_,
                       std::size_t len_)
{
    if (connection_) {
        connection_->read_message_state.reset ();
        connection_->read_eof = false;
    }
    if (len_ == 0) {
        errno = 0;
        return 0;
    }

    if (!connection_ || !ready_) {
        errno = ENOTCONN;
        return 0;
    }

    boost::system::error_code ec;
    const std::size_t bytes_read =
      connection_->stream.read_some (boost::asio::buffer (buffer_, len_), ec);
    if (ec) {
        if (ec == boost::asio::error::would_block || ec == boost::asio::error::try_again) {
            errno = EAGAIN;
        } else if (ec == boost::asio::error::eof
                   || ec == boost::beast::websocket::error::closed) {
            connection_->read_eof = true;
            errno = EPIPE;
        } else if (ec == boost::asio::error::connection_reset
                   || ec == boost::asio::error::broken_pipe) {
            errno = EPIPE;
#if defined ZLINK_HAVE_ASIO_SSL
        } else if (ec == boost::asio::ssl::error::stream_truncated) {
            connection_->read_eof = true;
            errno = EIO;
#endif
        } else if (secure_error_category_
                   && ec.category () == *secure_error_category_) {
            errno = EIO;
        } else if (ec == boost::asio::error::not_connected) {
            errno = ENOTCONN;
        } else if (ec == boost::asio::error::bad_descriptor) {
            errno = EBADF;
        } else {
            errno = EIO;
        }
        return 0;
    }

    connection_->read_message_state.finish (connection_->stream.got_binary ());
    errno = 0;
    return bytes_read;
}

template <typename connection_t>
void async_write_some (std::shared_ptr<connection_t> connection_,
                       bool ready_,
                       const unsigned char *buffer_,
                       std::size_t buffer_size_,
                       i_asio_transport::completion_handler_t handler_,
                       const char *debug_category_)
{
    if (!connection_ || !ready_) {
        if (handler_)
            handler_ (boost::asio::error::not_connected, 0);
        return;
    }

    prepare_write (connection_.get (), buffer_size_);
    connection_->stream.async_write (
      boost::asio::buffer (buffer_, buffer_size_),
      [connection = std::move (connection_), handler = std::move (handler_),
       debug_category_] (const boost::system::error_code &ec,
                         std::size_t bytes_transferred) {
          debug_write_completion (debug_category_, "write", ec, bytes_transferred);
          if (handler)
              handler (ec, bytes_transferred);
      });
}

template <typename connection_t>
void async_writev (std::shared_ptr<connection_t> connection_,
                   bool ready_,
                   const boost::asio::const_buffer *buffers_,
                   std::size_t buffer_count_,
                   i_asio_transport::completion_handler_t handler_,
                   const char *debug_category_)
{
    if (!connection_ || !ready_) {
        if (handler_)
            handler_ (boost::asio::error::not_connected, 0);
        return;
    }

    std::vector<boost::asio::const_buffer> buffers (buffers_,
                                                    buffers_ + buffer_count_);
    std::size_t payload_size = 0;
    for (std::size_t i = 0; i != buffer_count_; ++i)
        payload_size += buffers_[i].size ();
    prepare_write (connection_.get (), payload_size);
    connection_->stream.async_write (
      buffers,
      [connection = std::move (connection_), handler = std::move (handler_),
       debug_category_] (const boost::system::error_code &ec,
                         std::size_t bytes_transferred) {
          debug_write_completion (debug_category_, "writev", ec, bytes_transferred);
          if (handler)
              handler (ec, bytes_transferred);
      });
}

template <typename connection_t>
std::size_t write_some (connection_t *connection_,
                        bool ready_,
                        bool stream_open_,
                        const boost::system::error_category *secure_error_category_,
                        const std::uint8_t *data_,
                        std::size_t len_,
                        const char *debug_category_)
{
    if (len_ == 0)
        return 0;
    if (!connection_ || !ready_) {
        errno = ENOTCONN;
        return 0;
    }
    if (!stream_open_) {
        errno = EBADF;
        return 0;
    }

    prepare_write (connection_, len_);
    boost::system::error_code ec;
    const std::size_t bytes_written =
      connection_->stream.write (boost::asio::buffer (data_, len_), ec);
    if (ec) {
        if (ec == boost::asio::error::would_block || ec == boost::asio::error::try_again) {
            errno = EAGAIN;
        } else if (secure_error_category_
                   && ec.category () == *secure_error_category_) {
            errno = EIO;
            debug_write_failure (debug_category_, true, ec);
        } else if (ec == boost::asio::error::broken_pipe
                   || ec == boost::asio::error::connection_reset) {
            errno = EPIPE;
        } else if (ec == boost::asio::error::not_connected) {
            errno = ENOTCONN;
        } else if (ec == boost::asio::error::bad_descriptor) {
            errno = EBADF;
        } else if (ec == boost::asio::error::eof
                   || ec == boost::beast::websocket::error::closed) {
            errno = ECONNRESET;
        } else {
            errno = EIO;
        }
        if (!(secure_error_category_
              && ec.category () == *secure_error_category_)) {
            debug_write_failure (debug_category_, false, ec);
        }
        return 0;
    }

#ifdef ZLINK_ASIO_DEBUG
    fprintf (stderr, "[ASIO:%s] write_some: wrote %zu bytes as frame\n", debug_category_,
             bytes_written);
#else
    (void) debug_category_;
#endif
    errno = 0;
    return bytes_written;
}
}
}

#endif // ZLINK_IOTHREAD_POLLER_USE_ASIO && ZLINK_HAVE_ASIO_WS

#endif // __ZLINK_WS_TRANSPORT_COMMON_INTERNAL_HPP_INCLUDED__
