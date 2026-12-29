/* SPDX-License-Identifier: Apache-2.0 */

#include "runtime/connection_opener.hpp"

#include "runtime/runtime_errors.hpp"

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/http.hpp>

#ifdef ZLINK_HTTP_CLIENT_WITH_OPENSSL
#include <boost/asio/ssl/host_name_verification.hpp>
#include <boost/asio/ssl/stream.hpp>
#include <boost/beast/ssl.hpp>
#endif

#include <condition_variable>
#include <mutex>
#include <thread>
#include <vector>

namespace zlink::http_client::detail
{
namespace
{
namespace asio = boost::asio;
namespace beast = boost::beast;
namespace http = beast::http;
using tcp = asio::ip::tcp;
using clock_t = std::chrono::steady_clock;

class resolve_outcome_t
{
  public:
    bool wait_until (clock_t::time_point deadline)
    {
        std::unique_lock lock (_mutex);
        return _cv.wait_until (lock, deadline, [this] { return _done; });
    }

    void finish (boost::system::error_code error, std::vector<tcp::endpoint> endpoints)
    {
        {
            const std::lock_guard lock (_mutex);
            _error = error;
            _endpoints = std::move (endpoints);
            _done = true;
        }
        _cv.notify_all ();
    }

    boost::system::error_code error () const { return _error; }
    std::vector<tcp::endpoint> endpoints () const { return _endpoints; }

  private:
    std::mutex _mutex;
    std::condition_variable _cv;
    bool _done = false;
    boost::system::error_code _error;
    std::vector<tcp::endpoint> _endpoints;
};

tcp::endpoint parse_ip_endpoint (const asio::ip::address &address, const std::string &port)
{
    std::size_t consumed = 0;
    unsigned long value = 0;
    try {
        value = std::stoul (port, &consumed);
    }
    catch (const std::exception &) {
        throw boost::system::system_error (asio::error::invalid_argument);
    }
    if (consumed != port.size () || value > 65535UL) {
        throw boost::system::system_error (asio::error::invalid_argument);
    }
    return tcp::endpoint (address, static_cast<asio::ip::port_type> (value));
}

//  Name resolution has no deadline of its own: the underlying lookup cannot be cancelled and
//  destroying its io_context joins the resolver thread, which would block the caller (and
//  client teardown) past the deadline. The lookup therefore runs on a detached worker that owns
//  its outcome state and cleans up by itself; the caller only waits until the shared deadline.
std::vector<tcp::endpoint> resolve_with_deadline (const std::string &host,
                                                  const std::string &port,
                                                  clock_t::time_point deadline)
{
    boost::system::error_code address_error;
    const auto address = asio::ip::make_address (host, address_error);
    if (!address_error) {
        return {parse_ip_endpoint (address, port)};
    }
    if (deadline_passed (deadline)) {
        throw_deadline_error ();
    }

    auto outcome = std::make_shared<resolve_outcome_t> ();
    std::thread worker ([outcome, host, port] {
        try {
            asio::io_context io;
            tcp::resolver resolver (io);
            boost::system::error_code error;
            const auto results = resolver.resolve (host, port, error);
            std::vector<tcp::endpoint> endpoints;
            if (!error) {
                for (const auto &entry : results) {
                    endpoints.push_back (entry.endpoint ());
                }
            }
            outcome->finish (error, std::move (endpoints));
        }
        catch (...) {
            outcome->finish (asio::error::operation_aborted, {});
        }
    });
    worker.detach ();

    if (!outcome->wait_until (deadline) || deadline_passed (deadline)) {
        throw_deadline_error ();
    }
    throw_if_system_error (outcome->error ());
    return outcome->endpoints ();
}

template <typename TStream, typename TEndpoints>
void connect_phases (TStream &stream, const TEndpoints &endpoints, clock_t::time_point deadline)
{
    beast::get_lowest_layer (stream).expires_at (deadline);
    throw_if_system_error (run_io_phase (stream, [&stream, &endpoints] (auto handler) {
        return stream.async_connect (endpoints, std::move (handler));
    }));
}

void open_proxy_tunnel (const http_client_options_t &options,
                        beast::tcp_stream &stream,
                        const hop_target_t &hop,
                        clock_t::time_point deadline)
{
    const auto authority = hop.host + ":" + hop.port;
    http::request<http::empty_body> connect_request{http::verb::connect, authority,
                                                    http_11_version};
    connect_request.set (http::field::host, authority);
    if (options.proxy_authorization) {
        connect_request.set (http::field::proxy_authorization, *options.proxy_authorization);
    }
    stream.expires_at (deadline);
    throw_if_system_error (run_io_phase (stream, [&stream, &connect_request] (auto handler) {
        return http::async_write (stream, connect_request, std::move (handler));
    }));

    beast::flat_buffer buffer;
    http::response_parser<http::empty_body> parser;
    parser.skip (true);
    stream.expires_at (deadline);
    throw_if_system_error (run_io_phase (stream, [&stream, &buffer, &parser] (auto handler) {
        return http::async_read (stream, buffer, parser, std::move (handler));
    }));
    if (parser.get ().result () != http::status::ok) {
        throw request_unavailable_error ("HTTP proxy CONNECT failed with status "
                                         + std::to_string (parser.get ().result_int ()));
    }
}

} // namespace

std::unique_ptr<pooled_connection_t> open_connection (const http_client_options_t &options,
                                                      const hop_target_t &hop,
                                                      clock_t::time_point deadline)
{
    auto connection = std::make_unique<pooled_connection_t> ();

    const bool via_proxy = options.proxy.has_value ();
    std::string connect_host = hop.host;
    std::string connect_port = hop.port;
    if (via_proxy) {
        const auto proxy = parse_base_url (*options.proxy);
        connect_host = proxy.host;
        connect_port = proxy.port;
    }
    const auto endpoints = resolve_with_deadline (connect_host, connect_port, deadline);

    if (hop.scheme == http_scheme_t::plain) {
        connection->plain.emplace (connection->io);
        connect_phases (*connection->plain, endpoints, deadline);
        return connection;
    }

#ifdef ZLINK_HTTP_CLIENT_WITH_OPENSSL
    connection->tls_context.emplace (asio::ssl::context::tls_client);
    auto &context = *connection->tls_context;
    context.set_default_verify_paths ();
    if (options.trust_certificate_file) {
        context.load_verify_file (*options.trust_certificate_file);
    }
    if (options.client_certificate) {
        context.use_certificate_chain_file (options.client_certificate->first);
        context.use_private_key_file (options.client_certificate->second, asio::ssl::context::pem);
    }

    connection->secure.emplace (connection->io, context);
    auto &stream = *connection->secure;
    SSL_set_tlsext_host_name (stream.native_handle (), hop.host.c_str ());
    stream.set_verify_mode (asio::ssl::verify_peer);
    stream.set_verify_callback (asio::ssl::host_name_verification (hop.host));
    connect_phases (beast::get_lowest_layer (stream), endpoints, deadline);
    if (via_proxy) {
        open_proxy_tunnel (options, beast::get_lowest_layer (stream), hop, deadline);
    }
    beast::get_lowest_layer (stream).expires_at (deadline);
    throw_if_system_error (run_io_phase (stream, [&stream] (auto handler) {
        return stream.async_handshake (asio::ssl::stream_base::client, std::move (handler));
    }));
    return connection;
#else
    throw request_protocol_error ("HTTPS support requires OpenSSL");
#endif
}

} // namespace zlink::http_client::detail
