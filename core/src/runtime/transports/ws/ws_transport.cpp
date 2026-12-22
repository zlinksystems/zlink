/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "transports/ws/ws_transport.hpp"

#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO && defined ZLINK_HAVE_ASIO_WS

#include "engine/asio/asio_debug.hpp"

//  Debug logging for WebSocket transport
#define ASIO_DBG_WS(...) ASIO_DBG_THIS ("WS", __VA_ARGS__)

namespace zlink
{
ws_transport_t::ws_transport_t (const std::string &path, const std::string &host) :
    _path (path),
    _host (host)
{
}

ws_transport_t::~ws_transport_t ()
{
    close ();
}

bool ws_transport_t::open (boost::asio::io_context &io_context, fd_t fd)
{
    //  Close any existing stream
    close ();

    //  Create the underlying TCP socket
    ws_transport_common_internal::socket_t socket (io_context);
    boost::system::error_code ec;

    //  Assign the file descriptor to the socket
    socket.assign (ws_transport_common_internal::protocol_for_fd (fd), fd, ec);
    if (ec) {
        ASIO_GLOBAL_ERROR ("ws_transport assign failed: %s", ec.message ().c_str ());
        return false;
    }

    //  Keep synchronous read_some/write paths non-blocking.
    socket.native_non_blocking (true, ec);
    if (ec) {
        ASIO_GLOBAL_ERROR ("ws_transport non-blocking failed: %s", ec.message ().c_str ());
        return false;
    }

    //  Create one owner for the stream and its authoritative read-boundary
    //  snapshot.
    try {
        _connection =
          std::make_unique<connection_generation_t> (std::move (socket));
    }
    catch (const std::bad_alloc &) {
        ASIO_GLOBAL_ERROR ("ws_transport stream allocation failed");
        return false;
    }

    ws_transport_common_internal::configure_stream (_connection.get ());

    ASIO_DBG_WS ("opened with path=%s, host=%s", _path.c_str (), _host.c_str ());
    return true;
}

bool ws_transport_t::is_open () const
{
    return _connection && _connection->stream.next_layer ().is_open ();
}

void ws_transport_t::close ()
{
    if (_connection) {
        boost::system::error_code ec;

        //  Closing the socket cancels the pending operations. They complete
        //  later, with operation_aborted or with a result that was already
        //  decided, and use _connection until then (see i_asio_transport).
        if (_connection->stream.next_layer ().is_open ()) {
            _connection->stream.next_layer ().shutdown (
              boost::asio::ip::tcp::socket::shutdown_both, ec);
            _connection->stream.next_layer ().close (ec);
        }
        _connection->read_message_state.reset ();
        _connection->handshake_complete = false;
    }
}

void ws_transport_t::async_read_some (unsigned char *buffer,
                                      std::size_t buffer_size,
                                      completion_callback_t handler)
{
    connection_generation_t *const connection = _connection.get ();
    ws_transport_common_internal::async_read_some (
      connection, connection && connection->handshake_complete, buffer, buffer_size,
      handler, "WS");
}

std::size_t ws_transport_t::read_some (std::uint8_t *buffer, std::size_t len)
{
    connection_generation_t *const connection = _connection.get ();
    return ws_transport_common_internal::read_some (
      connection, connection && connection->handshake_complete, NULL, buffer, len);
}

void ws_transport_t::async_write_some (const unsigned char *buffer,
                                       std::size_t buffer_size,
                                       completion_callback_t handler)
{
    connection_generation_t *const connection = _connection.get ();
    ws_transport_common_internal::async_write_some (
      connection, connection && connection->handshake_complete, buffer, buffer_size,
      handler, "WS");
}

void ws_transport_t::async_writev (const boost::asio::const_buffer *buffers,
                                   std::size_t buffer_count,
                                   completion_callback_t handler)
{
    connection_generation_t *const connection = _connection.get ();
    ws_transport_common_internal::async_writev (
      connection, connection && connection->handshake_complete, buffers,
      buffer_count, handler, "WS");
}

std::size_t ws_transport_t::write_some (const std::uint8_t *data, std::size_t len)
{
    connection_generation_t *const connection = _connection.get ();
    return ws_transport_common_internal::write_some (
      connection, connection && connection->handshake_complete,
      connection && connection->stream.next_layer ().is_open (), NULL, data, len, "WS");
}

void ws_transport_t::async_handshake (int handshake_type, completion_callback_t handler)
{
    if (!is_open ()) {
        if (handler) {
            handler (boost::asio::error::not_connected, 0);
        }
        return;
    }
    connection_generation_t *const connection = _connection.get ();

    ASIO_DBG_WS ("starting handshake, type=%s", handshake_type == 0 ? "client" : "server");

    struct handshake_handler_t
    {
        connection_generation_t *connection;
        completion_callback_t cb;
        const char *side;

        using allocator_type = handler_alloc_std_allocator<void>;
        allocator_type get_allocator () const noexcept { return allocator_type (cb.alloc); }

        void operator() (const boost::system::error_code &ec) const
        {
            if (!ec) {
                //  close() may have run after the result was decided.
                connection->handshake_complete =
                  connection->stream.next_layer ().is_open ();
                ASIO_DBG ("WS", "%s handshake complete", side);
            } else {
                ASIO_DBG ("WS", "%s handshake failed: %s", side, ec.message ().c_str ());
            }
            cb (ec, 0);
        }
    };

    if (handshake_type == client) {
        connection->stream.async_handshake (
          _host, _path, handshake_handler_t{connection, handler, "client"});
    } else {
        connection->stream.async_accept (
          handshake_handler_t{connection, handler, "server"});
    }
}

} // namespace zlink

#endif // ZLINK_IOTHREAD_POLLER_USE_ASIO && ZLINK_HAVE_ASIO_WS
