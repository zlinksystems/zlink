/* SPDX-License-Identifier: Apache-2.0 */

#include "runtime/transport/websocket_connection.hpp"

#include "runtime/protocol/framing/frame_codec.hpp"

#include <boost/asio/bind_executor.hpp>
#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/strand.hpp>
#ifdef ZLINK_STREAM_CONNECTOR_WITH_OPENSSL
#include <boost/asio/ssl/host_name_verification.hpp>
#include <boost/asio/ssl/stream.hpp>
#include <boost/beast/ssl.hpp>
#include <openssl/ssl.h>
#endif
#include <boost/beast/core/buffers_to_string.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/websocket.hpp>

#include <algorithm>
#include <limits>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

namespace zlink::stream_connector::detail
{

namespace
{

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = asio::ip::tcp;
#ifdef ZLINK_STREAM_CONNECTOR_WITH_OPENSSL
namespace ssl = asio::ssl;
#endif

template <typename TStream> class websocket_stream_connection_t final : public stream_connection_t
{
  public:
    explicit websocket_stream_connection_t (websocket::stream<TStream> stream,
                                            asio::io_context &io_context) :
        _io_context (io_context),
#ifdef ZLINK_STREAM_CONNECTOR_WITH_OPENSSL
        _tls_context (),
#endif
        _stream (std::move (stream)),
        _strand (io_context.get_executor ())
    {
        _stream.binary (true);
    }

#ifdef ZLINK_STREAM_CONNECTOR_WITH_OPENSSL
    explicit websocket_stream_connection_t (websocket::stream<TStream> stream,
                                            asio::io_context &io_context,
                                            std::shared_ptr<ssl::context> context) :
        _io_context (io_context),
        _tls_context (std::move (context)),
        _stream (std::move (stream)),
        _strand (io_context.get_executor ())
    {
        _stream.binary (true);
    }
#endif

    void async_read_some (std::size_t max_size,
                          std::function<void (boost::system::error_code, std::vector<std::uint8_t>)>
                            completion) override
    {
        (void) max_size;
        auto buffer = std::make_shared<beast::flat_buffer> ();
        asio::post (_strand, [this, buffer, completion = std::move (completion)] () mutable {
            _stream.read_message_max (_read_message_limit);
            _stream.async_read (*buffer,
                                asio::bind_executor (
                                  _strand, [buffer, completion = std::move (completion)] (
                                             boost::system::error_code error, std::size_t) mutable {
                                      if (error) {
                                          buffer->consume (buffer->size ());
                                          /* A message over the read limit reaches
                                           * the connector as the transport-neutral
                                           * message_size (stream-connector §4.7). */
                                          if (error == websocket::error::message_too_big) {
                                              error = asio::error::message_size;
                                          }
                                          if (completion) {
                                              completion (error, {});
                                          }
                                          return;
                                      }
                                      std::vector<std::uint8_t> bytes (buffer->size ());
                                      asio::buffer_copy (asio::buffer (bytes), buffer->data ());
                                      if (completion) {
                                          completion (error, std::move (bytes));
                                      }
                                  }));
        });
    }

    void async_write (std::vector<std::uint8_t> bytes,
                      std::function<void (boost::system::error_code)> completion) override
    {
        auto buffer = std::make_shared<std::vector<std::uint8_t>> (std::move (bytes));
        asio::post (_strand, [this, buffer, completion = std::move (completion)] () mutable {
            _stream.binary (true);
            _stream.async_write (
              asio::buffer (*buffer),
              asio::bind_executor (_strand,
                                   [buffer, completion = std::move (completion)] (
                                     boost::system::error_code error, std::size_t) mutable {
                                       if (completion) {
                                           completion (error);
                                       }
                                   }));
        });
    }

    boost::system::error_code shutdown_and_close () override
    {
        return run_serialized_sync (_io_context, _strand, [this] {
            boost::system::error_code ignored;
            auto &socket = beast::get_lowest_layer (_stream);
            socket.shutdown (tcp::socket::shutdown_both, ignored);
            boost::system::error_code error;
            socket.close (error);
            return error;
        });
    }

    void
    shutdown_and_close_async (std::function<void (boost::system::error_code)> completion) override
    {
        std::shared_ptr<stream_connection_t> self;
        try {
            self = shared_from_this ();
        }
        catch (const std::bad_weak_ptr &) {
            auto error = shutdown_and_close ();
            completion (error);
            return;
        }
        asio::post (_strand, [this, self, completion = std::move (completion)] {
            auto error = shutdown_and_close ();
            completion (error);
        });
    }

    void set_read_message_limit (std::size_t limit) override { _read_message_limit = limit; }

  private:
    asio::io_context &_io_context;
#ifdef ZLINK_STREAM_CONNECTOR_WITH_OPENSSL
    // The nested SSL stream stores a reference to its context. Retain the
    // context until the WebSocket stream has been destroyed.
    std::shared_ptr<ssl::context> _tls_context;
#endif
    websocket::stream<TStream> _stream;
    asio::strand<asio::io_context::executor_type> _strand;
    std::size_t _read_message_limit = default_max_receive_payload_size
                                      + std::numeric_limits<std::uint16_t>::max ()
                                      + frame_codec_t::prefix_size;
};

std::optional<websocket_endpoint_parts_t>
parse_websocket_endpoint_with_prefix (const std::string &endpoint, std::string_view prefix)
{
    if (endpoint.rfind (std::string (prefix), 0) != 0) {
        return std::nullopt;
    }

    const auto host_start = prefix.size ();
    const auto path_start = endpoint.find ('/', host_start);
    const auto authority = endpoint.substr (
      host_start, path_start == std::string::npos ? std::string::npos : path_start - host_start);
    const auto colon = authority.rfind (':');
    if (colon == std::string::npos || colon == 0 || colon + 1 >= authority.size ()) {
        return std::nullopt;
    }

    auto host = authority.substr (0, colon);
    if (host.size () > 2 && host.front () == '[' && host.back () == ']')
        host = host.substr (1, host.size () - 2);
    return websocket_endpoint_parts_t{
      std::move (host), authority, authority.substr (colon + 1),
      path_start == std::string::npos ? std::string ("/") : endpoint.substr (path_start)};
}

} // namespace

std::optional<websocket_endpoint_parts_t> parse_websocket_endpoint (const std::string &endpoint)
{
    return parse_websocket_endpoint_with_prefix (endpoint, "ws://");
}

std::optional<websocket_endpoint_parts_t>
parse_websocket_secure_endpoint (const std::string &endpoint)
{
    return parse_websocket_endpoint_with_prefix (endpoint, "wss://");
}

void connect_websocket_async (
  boost::asio::io_context &io_context,
  websocket_endpoint_parts_t endpoint,
  std::shared_ptr<transport_connect_control_t> control,
  std::function<void (boost::system::error_code)> close_completion,
  std::function<void (boost::system::error_code, std::unique_ptr<stream_connection_t>)> callback)
{
    const auto connect_strand = boost::asio::make_strand (io_context);
    auto resolver = std::make_shared<tcp::resolver> (connect_strand);
    auto stream = std::make_shared<websocket::stream<tcp::socket>> (connect_strand);
    control->set_cancel_handler (
      [connect_strand, resolver, stream, close_completion = std::move (close_completion)] {
          boost::asio::post (connect_strand, [resolver, stream, close_completion] {
              boost::system::error_code ignored;
              resolver->cancel ();
              stream->next_layer ().cancel (ignored);
              boost::system::error_code close_error;
              stream->next_layer ().close (close_error);
              close_completion (close_error);
          });
      });
    const auto host = endpoint.host;
    const auto port = endpoint.port;
    boost::asio::post (connect_strand, [&io_context, resolver, stream, control, host, port,
                                        callback = std::move (callback),
                                        endpoint = std::move (endpoint)] () mutable {
        resolver->async_resolve (
          host, port,
          [&io_context, resolver, stream, control, endpoint = std::move (endpoint),
           callback = std::move (callback)] (boost::system::error_code error,
                                             tcp::resolver::results_type endpoints) mutable {
              if (control->cancelled ()) {
                  callback (asio::error::operation_aborted, nullptr);
                  return;
              }
              if (error) {
                  callback (error, nullptr);
                  return;
              }
              asio::async_connect (
                stream->next_layer (), endpoints,
                [&io_context, stream, control, endpoint = std::move (endpoint),
                 callback = std::move (callback)] (boost::system::error_code connect_error,
                                                   const tcp::endpoint &) mutable {
                    if (control->cancelled ()) {
                        callback (asio::error::operation_aborted, nullptr);
                        return;
                    }
                    if (connect_error) {
                        callback (connect_error, nullptr);
                        return;
                    }
                    stream->binary (true);
                    stream->async_handshake (
                      endpoint.authority, endpoint.target,
                      [&io_context, stream, control, callback = std::move (callback)] (
                        boost::system::error_code handshake_error) mutable {
                          if (control->cancelled ()) {
                              callback (asio::error::operation_aborted, nullptr);
                              return;
                          }
                          if (handshake_error) {
                              callback (handshake_error, nullptr);
                              return;
                          }
                          callback ({},
                                    std::make_unique<websocket_stream_connection_t<tcp::socket>> (
                                      std::move (*stream), io_context));
                      });
                });
          });
    });
}

#ifdef ZLINK_STREAM_CONNECTOR_WITH_OPENSSL
void connect_websocket_secure_async (
  boost::asio::io_context &io_context,
  websocket_endpoint_parts_t endpoint,
  bool skip_server_certificate_validation,
  std::shared_ptr<transport_connect_control_t> control,
  std::function<void (boost::system::error_code)> close_completion,
  std::function<void (boost::system::error_code, std::unique_ptr<stream_connection_t>)> callback)
{
    const auto connect_strand = boost::asio::make_strand (io_context);
    auto context = std::make_shared<ssl::context> (ssl::context::tls_client);
    context->set_default_verify_paths ();
    auto stream =
      std::make_shared<websocket::stream<ssl::stream<tcp::socket>>> (connect_strand, *context);
    boost::system::error_code address_error;
    (void) asio::ip::make_address (endpoint.host, address_error);
    if (address_error)
        SSL_set_tlsext_host_name (stream->next_layer ().native_handle (), endpoint.host.c_str ());
    if (skip_server_certificate_validation) {
        stream->next_layer ().set_verify_mode (ssl::verify_none);
    } else {
        stream->next_layer ().set_verify_mode (ssl::verify_peer);
        stream->next_layer ().set_verify_callback (ssl::host_name_verification (endpoint.host));
    }

    const auto host = endpoint.host;
    const auto port = endpoint.port;
    auto resolver = std::make_shared<tcp::resolver> (connect_strand);
    control->set_cancel_handler (
      [connect_strand, resolver, stream, close_completion = std::move (close_completion)] {
          boost::asio::post (connect_strand, [resolver, stream, close_completion] {
              boost::system::error_code ignored;
              resolver->cancel ();
              beast::get_lowest_layer (*stream).cancel (ignored);
              boost::system::error_code close_error;
              beast::get_lowest_layer (*stream).close (close_error);
              close_completion (close_error);
          });
      });
    boost::asio::post (connect_strand, [&io_context, resolver, context, stream, control, host, port,
                                        callback = std::move (callback),
                                        endpoint = std::move (endpoint)] () mutable {
        resolver->async_resolve (
          host, port,
          [&io_context, resolver, context, stream, control, endpoint = std::move (endpoint),
           callback = std::move (callback)] (boost::system::error_code error,
                                             tcp::resolver::results_type endpoints) mutable {
              if (control->cancelled ()) {
                  callback (asio::error::operation_aborted, nullptr);
                  return;
              }
              if (error) {
                  callback (error, nullptr);
                  return;
              }
              asio::async_connect (
                beast::get_lowest_layer (*stream), endpoints,
                [&io_context, context, stream, control, endpoint = std::move (endpoint),
                 callback = std::move (callback)] (boost::system::error_code connect_error,
                                                   const tcp::endpoint &) mutable {
                    if (control->cancelled ()) {
                        callback (asio::error::operation_aborted, nullptr);
                        return;
                    }
                    if (connect_error) {
                        callback (connect_error, nullptr);
                        return;
                    }
                    stream->next_layer ().async_handshake (
                      ssl::stream_base::client,
                      [&io_context, context, stream, control, endpoint = std::move (endpoint),
                       callback =
                         std::move (callback)] (boost::system::error_code tls_error) mutable {
                          if (control->cancelled ()) {
                              callback (asio::error::operation_aborted, nullptr);
                              return;
                          }
                          if (tls_error) {
                              callback (tls_error, nullptr);
                              return;
                          }
                          stream->binary (true);
                          stream->async_handshake (
                            endpoint.authority, endpoint.target,
                            [&io_context, context, stream, control,
                             callback = std::move (callback)] (
                              boost::system::error_code websocket_error) mutable {
                                if (control->cancelled ()) {
                                    callback (asio::error::operation_aborted, nullptr);
                                    return;
                                }
                                if (websocket_error) {
                                    callback (websocket_error, nullptr);
                                    return;
                                }
                                callback (
                                  {}, std::make_unique<
                                        websocket_stream_connection_t<ssl::stream<tcp::socket>>> (
                                        std::move (*stream), io_context, std::move (context)));
                            });
                      });
                });
          });
    });
}
#endif

} // namespace zlink::stream_connector::detail
