/* SPDX-License-Identifier: Apache-2.0 */

#include "runtime/request_performer.hpp"

#include <zlink/http_client/contracts/types.hpp>

#include "runtime/compression.hpp"
#include "runtime/connection_opener.hpp"
#include "runtime/connection_pool.hpp"
#include "runtime/runtime_errors.hpp"
#include "runtime/text.hpp"
#include "runtime/url.hpp"

#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/version.hpp>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>

namespace zlink::http_client::detail
{
namespace
{
namespace beast = boost::beast;
namespace http = beast::http;
using body_provider_t = std::function<std::optional<std::string> ()>;
constexpr std::size_t download_chunk_size = 16384;

template <typename TCallback, typename... TArgs>
decltype (auto) invoke_application_callback (const TCallback &callback, TArgs &&...args)
{
    try {
        return std::invoke (callback, std::forward<TArgs> (args)...);
    }
    catch (const zlink::framework::framework_exception_t &) {
        throw;
    }
    catch (const std::exception &error) {
        throw request_internal_failure_error (error.what ());
    }
}

struct exchange_outcome_t
{
    http::response<http::string_body> response;
    bool reusable = false;
};

raw_http_response_t to_raw_response (const http::response<http::string_body> &response)
{
    raw_http_response_t raw;
    raw.status = static_cast<int> (response.result_int ());
    raw.body = response.body ();
    for (const auto &field : response) {
        //  Names are lower-cased so lookups do not depend on the server's spelling
        //  (cross-language contract: header lookup is case-insensitive).
        std::string name (field.name_string ());
        std::transform (name.begin (), name.end (), name.begin (),
                        [] (unsigned char c) { return static_cast<char> (std::tolower (c)); });
        raw.headers.emplace (std::move (name), std::string (field.value ()));
    }
    return raw;
}

bool is_authorization_header (const std::string &name)
{
    return http::string_to_field (name) == http::field::authorization;
}

bool is_content_type_header (const std::string &name)
{
    return http::string_to_field (name) == http::field::content_type;
}

bool can_retry_reused_connection (http_method_t method)
{
    return method == http_method_t::get || method == http_method_t::head
           || method == http_method_t::options;
}

zlink::framework::result_t<raw_http_response_t>
finish_response (raw_http_response_t response, std::chrono::steady_clock::time_point deadline)
{
    if (deadline_passed (deadline)) {
        return request_timeout_error ("HTTP request exceeded timeout");
    }
    return zlink::framework::result_t<raw_http_response_t>::success (std::move (response));
}

class request_performer_t
{
  public:
    request_performer_t (const http_client_options_t &options,
                         cookie_jar_t &cookie_jar,
                         connection_pool_t &pool,
                         const http_request_t &request,
                         std::chrono::steady_clock::time_point deadline) :
        _options (options),
        _cookie_jar (cookie_jar),
        _pool (pool),
        _request (request),
        _deadline (deadline)
    {
    }

    zlink::framework::result_t<raw_http_response_t> perform ()
    {
        const auto url = parse_base_url (_options.base_url);

        hop_target_t hop{.scheme = url.scheme,
                         .host = url.host,
                         .port = url.port,
                         .target = make_target (url, _request.path)};
        const auto origin = hop;
        auto method = _request.method;
        auto body = _request.body;
        auto body_provider = _request.body_provider;
        int redirects_left = _options.follow_redirects;

        for (;;) {
            auto response = perform_hop (origin, hop, method, body, body_provider);
            if (_options.cookies) {
                for (const auto &field : response) {
                    if (field.name () == http::field::set_cookie) {
                        _cookie_jar.store (hop.host, std::string (field.value ()));
                    }
                }
            }

            const auto status = static_cast<int> (response.result_int ());
            const auto location = std::string (response[http::field::location]);
            if (_options.follow_redirects > 0 && is_redirect_status (status)
                && !location.empty ()) {
                if (redirects_left == 0) {
                    throw request_protocol_error ("HTTP request exceeded the redirect limit");
                }
                --redirects_left;
                if (response.result () == http::status::see_other
                    || ((response.result () == http::status::moved_permanently
                         || response.result () == http::status::found)
                        && method == http_method_t::post)) {
                    method = http_method_t::get;
                    body.reset ();
                }
                body_provider = {};
                hop = resolve_location (hop, location);
                continue;
            }

            auto raw = to_raw_response (response);
            if (_options.compression && !_request.sink) {
                const auto encoding = find_header (raw.headers, content_encoding_header_name);
                if (encoding && iequals (*encoding, gzip_content_encoding)) {
                    raw.body = gunzip (raw.body, _options.max_response_body_size);
                    erase_header (raw.headers, content_encoding_header_name);
                    erase_header (raw.headers, content_length_header_name);
                } else if (encoding && iequals (*encoding, deflate_content_encoding)) {
                    raw.body = inflate_deflate (raw.body, _options.max_response_body_size);
                    erase_header (raw.headers, content_encoding_header_name);
                    erase_header (raw.headers, content_length_header_name);
                }
            }
            return finish_response (std::move (raw), _deadline);
        }
    }

  private:
    template <typename TBody>
    http::request<TBody> build_wire_request (const hop_target_t &origin,
                                             const hop_target_t &hop,
                                             http_method_t method,
                                             bool has_body,
                                             bool absolute_form) const
    {
        const auto wire_target =
          absolute_form ? std::string (http_url_prefix) + hop.host + ":" + hop.port + hop.target
                        : hop.target;
        http::request<TBody> wire{to_beast_method (method), wire_target, http_11_version};

        const bool default_port =
          (hop.scheme == http_scheme_t::plain && hop.port == http_default_port)
          || (hop.scheme == http_scheme_t::secure && hop.port == https_default_port);
        wire.set (http::field::host, default_port ? hop.host : hop.host + ":" + hop.port);
        // Version identity: derived from contracts/types.hpp version constants (single source).
        static const std::string user_agent =
          "zlink-http-client/" + std::to_string (zlink::http_client::version_major) + "."
          + std::to_string (zlink::http_client::version_minor);
        wire.set (http::field::user_agent, user_agent);
        wire.set (http::field::accept, json_media_type);
        if (_options.compression) {
            wire.set (http::field::accept_encoding, "gzip, deflate");
        }
        if (absolute_form && _options.proxy_authorization) {
            wire.set (http::field::proxy_authorization, *_options.proxy_authorization);
        }
        const bool keep_authorization = same_origin (origin, hop);
        for (const auto &[name, value] : _options.headers) {
            if (!keep_authorization && is_authorization_header (name)) {
                continue;
            }
            if (!has_body && is_content_type_header (name)) {
                continue;
            }
            wire.set (name, value);
        }
        for (const auto &[name, value] : _request.headers) {
            if (!keep_authorization && is_authorization_header (name)) {
                continue;
            }
            if (!has_body && is_content_type_header (name)) {
                continue;
            }
            wire.set (name, value);
        }
        if (_options.cookies) {
            const auto path = hop.target.substr (0, hop.target.find ('?'));
            const auto cookie_header =
              _cookie_jar.header_for (hop.host, path, hop.scheme == http_scheme_t::secure);
            if (!cookie_header.empty ()) {
                wire.set (http::field::cookie, cookie_header);
            }
        }
        return wire;
    }

    std::string pool_key (const hop_target_t &hop) const
    {
        auto key = std::string (hop.scheme == http_scheme_t::secure ? "https|" : "http|") + hop.host
                   + ":" + hop.port;
        if (_options.proxy) {
            key += "|proxy=" + *_options.proxy;
        }
        return key;
    }

    http::response<http::string_body> perform_hop (const hop_target_t &origin,
                                                   const hop_target_t &hop,
                                                   http_method_t method,
                                                   const std::optional<std::string> &body,
                                                   const body_provider_t &body_provider)
    {
        const auto key = pool_key (hop);
        const bool can_reuse = !body_provider;

        constexpr int maximum_connection_attempts = 2;
        for (int attempt = 0; attempt < maximum_connection_attempts; ++attempt) {
            std::unique_ptr<pooled_connection_t> connection;
            bool reused = false;
            if (can_reuse && attempt == 0) {
                connection = _pool.acquire (key);
                reused = connection != nullptr;
            }
            if (!connection) {
                connection = open_connection (_options, hop, _deadline);
            }

            try {
                auto outcome = run_exchange (*connection, origin, hop, method, body, body_provider);
                if (outcome.reusable && can_reuse) {
                    _pool.release (key, std::move (connection));
                }
                return std::move (outcome.response);
            }
            catch (const boost::system::system_error &) {
                if (!reused || !can_retry_reused_connection (method)
                    || deadline_passed (_deadline)) {
                    throw;
                }
            }
        }
        throw request_unavailable_error ("HTTP connection retry exhausted");
    }

    exchange_outcome_t run_exchange (pooled_connection_t &connection,
                                     const hop_target_t &origin,
                                     const hop_target_t &hop,
                                     http_method_t method,
                                     const std::optional<std::string> &body,
                                     const body_provider_t &body_provider)
    {
        if (connection.plain) {
            connection.plain->expires_at (_deadline);
            return run_exchange_on (*connection.plain, connection.buffer, origin, hop, method, body,
                                    body_provider);
        }
#ifdef ZLINK_HTTP_CLIENT_WITH_OPENSSL
        if (connection.secure) {
            beast::get_lowest_layer (*connection.secure).expires_at (_deadline);
            return run_exchange_on (*connection.secure, connection.buffer, origin, hop, method,
                                    body, body_provider);
        }
#endif
        throw request_internal_failure_error ("HTTP connection is not open");
    }

    template <typename TStream>
    exchange_outcome_t run_exchange_on (TStream &stream,
                                        beast::flat_buffer &buffer,
                                        const hop_target_t &origin,
                                        const hop_target_t &hop,
                                        http_method_t method,
                                        const std::optional<std::string> &body,
                                        const body_provider_t &body_provider)
    {
        const bool absolute_form =
          _options.proxy.has_value () && hop.scheme == http_scheme_t::plain;
        const bool has_body = body.has_value () || static_cast<bool> (body_provider);

        if (body_provider) {
            auto wire =
              build_wire_request<http::buffer_body> (origin, hop, method, has_body, absolute_form);
            wire.chunked (true);
            send_streamed (stream, wire, body_provider);
        } else {
            auto wire =
              build_wire_request<http::string_body> (origin, hop, method, has_body, absolute_form);
            if (body) {
                wire.body () = *body;
                wire.prepare_payload ();
            }
            beast::get_lowest_layer (stream).expires_at (_deadline);
            throw_if_system_error (run_io_phase (stream, [&stream, &wire] (auto handler) {
                return http::async_write (stream, wire, std::move (handler));
            }));
        }
        return receive (stream, buffer);
    }

    template <typename TStream>
    void send_streamed (TStream &stream,
                        http::request<http::buffer_body> &request,
                        const std::function<std::optional<std::string> ()> &provider)
    {
        http::request_serializer<http::buffer_body> serializer{request};
        beast::get_lowest_layer (stream).expires_at (_deadline);
        throw_if_system_error (run_io_phase (stream, [&stream, &serializer] (auto handler) {
            return http::async_write_header (stream, serializer, std::move (handler));
        }));

        while (!serializer.is_done ()) {
            //  The provider is application code and cannot be interrupted while it runs, so
            //  the shared deadline is only checked after it returns.
            auto chunk = invoke_application_callback (provider);
            if (deadline_passed (_deadline)) {
                throw_deadline_error ();
            }
            if (chunk && chunk->empty ()) {
                continue;
            }
            if (chunk) {
                request.body ().data = chunk->data ();
                request.body ().size = chunk->size ();
                request.body ().more = true;
            } else {
                request.body ().data = nullptr;
                request.body ().size = 0;
                request.body ().more = false;
            }
            beast::get_lowest_layer (stream).expires_at (_deadline);
            const auto ec = run_io_phase (stream, [&stream, &serializer] (auto handler) {
                return http::async_write (stream, serializer, std::move (handler));
            });
            if (ec && ec != http::error::need_buffer) {
                throw boost::system::system_error (ec);
            }
        }
    }

    template <typename TStream>
    exchange_outcome_t receive (TStream &stream, beast::flat_buffer &buffer)
    {
        const bool skip_body = _request.method == http_method_t::head;

        if (!_request.sink) {
            http::response_parser<http::string_body> parser;
            parser.body_limit (_options.max_response_body_size);
            parser.skip (skip_body);
            beast::get_lowest_layer (stream).expires_at (_deadline);
            throw_if_system_error (
              run_io_phase (stream, [&stream, &buffer, &parser] (auto handler) {
                  return http::async_read (stream, buffer, parser, std::move (handler));
              }));
            const bool reusable = parser.get ().keep_alive ();
            return {parser.release (), reusable};
        }

        http::response_parser<http::buffer_body> parser;
        parser.body_limit (_options.max_response_body_size);
        parser.skip (skip_body);
        beast::get_lowest_layer (stream).expires_at (_deadline);
        throw_if_system_error (run_io_phase (stream, [&stream, &buffer, &parser] (auto handler) {
            return http::async_read_header (stream, buffer, parser, std::move (handler));
        }));

        const bool draining = _options.follow_redirects > 0
                              && is_redirect_status (static_cast<int> (parser.get ().result_int ()))
                              && parser.get ().count (http::field::location) > 0;

        char chunk[download_chunk_size];
        while (!parser.is_done ()) {
            parser.get ().body ().data = chunk;
            parser.get ().body ().size = sizeof chunk;
            beast::get_lowest_layer (stream).expires_at (_deadline);
            const auto ec = run_io_phase (stream, [&stream, &buffer, &parser] (auto handler) {
                return http::async_read (stream, buffer, parser, std::move (handler));
            });
            if (ec && ec != http::error::need_buffer) {
                throw boost::system::system_error (ec);
            }
            const auto produced = sizeof chunk - parser.get ().body ().size;
            if (!draining && produced > 0) {
                invoke_application_callback (_request.sink, std::string_view (chunk, produced));
            }
            //  The sink is application code and cannot be interrupted while it runs, so the
            //  shared deadline is only checked after it returns.
            if (deadline_passed (_deadline)) {
                throw_deadline_error ();
            }
        }

        const bool reusable = parser.get ().keep_alive ();
        http::response<http::string_body> response;
        response.base () = parser.get ().base ();
        return {std::move (response), reusable};
    }

    const http_client_options_t &_options;
    cookie_jar_t &_cookie_jar;
    connection_pool_t &_pool;
    const http_request_t &_request;
    std::chrono::steady_clock::time_point _deadline;
};

} // namespace

zlink::framework::result_t<raw_http_response_t>
perform_once (const http_client_options_t &options,
              cookie_jar_t &cookie_jar,
              connection_pool_t &pool,
              const http_request_t &request,
              std::chrono::steady_clock::time_point deadline)
{
    try {
        return request_performer_t (options, cookie_jar, pool, request, deadline).perform ();
    }
    catch (const zlink::framework::framework_exception_t &ex) {
        return zlink::framework::detail::result_access_t::failure<raw_http_response_t> (ex);
    }
    catch (const boost::system::system_error &ex) {
        //  Only the shared absolute deadline decides DeadlineExceeded: a timed_out reported by
        //  the OS while the deadline is still ahead is a transport failure, not our expiry.
        if (deadline_passed (deadline)) {
            return request_timeout_error (ex.what ());
        }
        if (ex.code () == boost::beast::http::error::body_limit) {
            return zlink::framework::detail::result_access_t::failure<raw_http_response_t> (
              response_body_limit_error (ex.what ()));
        }
        return map_transport_exception (ex);
    }
    catch (const std::exception &ex) {
        return map_unexpected_exception (ex);
    }
}

} // namespace zlink::http_client::detail
