/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "transports/tls/wss_transport.hpp"

#if defined ZLINK_IOTHREAD_POLLER_USE_ASIO && defined ZLINK_HAVE_ASIO_WS                           \
  && defined ZLINK_HAVE_ASIO_SSL

#include "engine/asio/asio_debug.hpp"

#include <openssl/ssl.h>

//  Debug logging for WSS transport
#define ASIO_DBG_WSS(...) ASIO_DBG_THIS ("WSS", __VA_ARGS__)

namespace zlink
{
wss_transport_t::wss_transport_t (boost::asio::ssl::context &ssl_ctx,
                                  const std::string &path,
                                  const std::string &host) :
    _ssl_ctx (ssl_ctx),
    _path (path),
    _host (host)
{
}

wss_transport_t::~wss_transport_t ()
{
    close ();
}

bool wss_transport_t::open (boost::asio::io_context &io_context, fd_t fd)
{
    //  Close any existing stream
    close ();

    //  Create the underlying TCP socket
    ws_transport_common_internal::socket_t socket (io_context);
    boost::system::error_code ec;

    //  Assign the file descriptor to the socket
    socket.assign (ws_transport_common_internal::protocol_for_fd (fd), fd, ec);
    if (ec) {
        ASIO_GLOBAL_ERROR ("wss_transport assign failed: %s", ec.message ().c_str ());
        return false;
    }

    //  Keep synchronous read_some/write paths non-blocking.
    socket.native_non_blocking (true, ec);
    if (ec) {
        ASIO_GLOBAL_ERROR ("wss_transport non-blocking failed: %s", ec.message ().c_str ());
        return false;
    }

    //  Create SSL stream wrapping the socket
    ssl_stream_t ssl_stream (std::move (socket), _ssl_ctx);

    //  Create one owner for the TLS/WebSocket stream and its authoritative
    //  handshake and read-boundary state.
    try {
        _connection = std::make_unique<connection_generation_t> (
          std::move (ssl_stream));
    }
    catch (const std::bad_alloc &) {
        ASIO_GLOBAL_ERROR ("wss_transport stream allocation failed");
        return false;
    }

    ws_transport_common_internal::configure_stream (_connection.get ());

    ASIO_DBG_WSS ("opened with path=%s, host=%s", _path.c_str (), _host.c_str ());
    return true;
}

bool wss_transport_t::is_open () const
{
    return _connection
           && _connection->stream.next_layer ().next_layer ().is_open ();
}

void wss_transport_t::close ()
{
    if (_connection) {
        boost::system::error_code ec;
        _connection->stream.next_layer ().next_layer ().cancel (ec);

        //  Avoid blocking WebSocket/SSL shutdown; just close the TCP layer.
        //  Pending operations complete later, with operation_aborted or with a
        //  result that was already decided, and use _connection until then
        //  (see i_asio_transport).
        _connection->stream.next_layer ().next_layer ().shutdown (
          boost::asio::ip::tcp::socket::shutdown_both, ec);
        _connection->stream.next_layer ().next_layer ().close (ec);
        _connection->read_message_state.reset ();
        _connection->ssl_handshake_complete = false;
        _connection->ws_handshake_complete = false;
    }
}

void wss_transport_t::async_read_some (unsigned char *buffer,
                                       std::size_t buffer_size,
                                       completion_callback_t handler)
{
    connection_generation_t *const connection = _connection.get ();
    ws_transport_common_internal::async_read_some (
      connection, connection && connection->ws_handshake_complete, buffer, buffer_size,
      handler, "WSS");
}

std::size_t wss_transport_t::read_some (std::uint8_t *buffer, std::size_t len)
{
    connection_generation_t *const connection = _connection.get ();
    return ws_transport_common_internal::read_some (
      connection,
      connection && connection->ssl_handshake_complete
        && connection->ws_handshake_complete,
      &boost::asio::error::get_ssl_category (), buffer, len);
}

void wss_transport_t::async_write_some (const unsigned char *buffer,
                                        std::size_t buffer_size,
                                        completion_callback_t handler)
{
    connection_generation_t *const connection = _connection.get ();
    ws_transport_common_internal::async_write_some (
      connection, connection && connection->ws_handshake_complete, buffer, buffer_size,
      handler, "WSS");
}

void wss_transport_t::async_writev (const boost::asio::const_buffer *buffers,
                                    std::size_t buffer_count,
                                    completion_callback_t handler)
{
    connection_generation_t *const connection = _connection.get ();
    ws_transport_common_internal::async_writev (
      connection, connection && connection->ws_handshake_complete, buffers,
      buffer_count, handler, "WSS");
}

std::size_t wss_transport_t::write_some (const std::uint8_t *data, std::size_t len)
{
    connection_generation_t *const connection = _connection.get ();
    return ws_transport_common_internal::write_some (
      connection, connection && connection->ws_handshake_complete,
      connection && connection->stream.next_layer ().next_layer ().is_open (),
      &boost::asio::error::get_ssl_category (), data, len, "WSS");
}

void wss_transport_t::async_handshake (int handshake_type, completion_callback_t handler)
{
    if (!is_open ()) {
        if (handler) {
            handler (boost::asio::error::not_connected, 0);
        }
        return;
    }

    _connection->handshake_type = handshake_type;

    ASIO_DBG_WSS ("starting SSL handshake, type=%s", handshake_type == 0 ? "client" : "server");

    //  First do SSL handshake
    auto ssl_hs_type = (handshake_type == client) ? boost::asio::ssl::stream_base::client
                                                  : boost::asio::ssl::stream_base::server;

    if (handshake_type == client && !_tls_hostname.empty ()) {
        if (!SSL_set_tlsext_host_name (
              _connection->stream.next_layer ().native_handle (),
              _tls_hostname.c_str ())) {
            if (handler) {
                handler (boost::asio::error::invalid_argument, 0);
            }
            return;
        }
    }

    struct ssl_handshake_handler_t
    {
        wss_transport_t *self;
        completion_callback_t cb;

        using allocator_type = handler_alloc_std_allocator<void>;
        allocator_type get_allocator () const noexcept { return allocator_type (cb.alloc); }

        void operator() (const boost::system::error_code &ec) const
        {
            if (ec) {
                ASIO_DBG ("WSS", "SSL handshake failed: %s", ec.message ().c_str ());
                cb (ec, 0);
                return;
            }
            //  close() may have run after the SSL result was decided.
            if (!self->is_open ()) {
                cb (boost::asio::error::operation_aborted, 0);
                return;
            }

            self->_connection->ssl_handshake_complete = true;
            ASIO_DBG ("WSS", "SSL handshake complete, continuing with WebSocket");

            //  Now do WebSocket handshake
            self->continue_ws_handshake (cb);
        }
    };

    _connection->stream.next_layer ().async_handshake (
      ssl_hs_type, ssl_handshake_handler_t{this, handler});
}

void wss_transport_t::continue_ws_handshake (completion_callback_t handler)
{
    connection_generation_t *const connection = _connection.get ();

    struct ws_handshake_handler_t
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
                connection->ws_handshake_complete =
                  connection->stream.next_layer ().next_layer ().is_open ();
                ASIO_DBG ("WSS", "WebSocket %s handshake complete", side);
            } else {
                ASIO_DBG ("WSS", "WebSocket %s handshake failed: %s", side,
                          ec.message ().c_str ());
            }
            cb (ec, 0);
        }
    };

    if (connection->handshake_type == client) {
        connection->stream.async_handshake (
          _host, _path, ws_handshake_handler_t{connection, handler, "client"});
    } else {
        connection->stream.async_accept (
          ws_handshake_handler_t{connection, handler, "server"});
    }
}

} // namespace zlink

#endif // ZLINK_IOTHREAD_POLLER_USE_ASIO && ZLINK_HAVE_ASIO_WS && ZLINK_HAVE_ASIO_SSL
