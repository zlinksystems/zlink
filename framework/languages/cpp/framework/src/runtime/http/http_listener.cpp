/* SPDX-License-Identifier: Elastic-2.0 */

#include "../utils/available_processor_count.hpp"

#include "runtime/http/http_host_service.hpp"
#include "runtime/http/http_startup_test_probe.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/http/http_request_pipeline.hpp"
#include "runtime/utils/listener_socket_options.hpp"
#include "runtime/utils/poll_interval_wait.hpp"

#include <boost/asio/buffer.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>

#ifdef ZLINK_FRAMEWORK_HTTP_WITH_OPENSSL
#include <boost/asio/ssl/stream.hpp>
#include <boost/beast/ssl.hpp>
#endif

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace zlink::framework::runtime
{
namespace asio = boost::asio;
using tcp = asio::ip::tcp;

namespace
{
constexpr auto active_request_poll_interval = std::chrono::milliseconds (5);
constexpr auto worker_idle_timeout = std::chrono::seconds (30);
constexpr auto accept_error_retry_interval = std::chrono::milliseconds (100);
constexpr std::size_t minimum_connection_worker_count = 2;

result_t<void> listener_failure (std::exception_ptr failure)
{
    std::string message;
    std::error_code code;
    try {
        std::rethrow_exception (failure);
    }
    catch (const boost::system::system_error &error) {
        code = error.code ();
        message = error.what ();
    }
    catch (const std::system_error &error) {
        code = error.code ();
        message = error.what ();
    }
    catch (const framework_exception_t &error) {
        return detail::result_access_t::failure<void> (error);
    }
    catch (const std::exception &error) {
        message = error.what ();
    }
    catch (...) {
        message = "HTTP listener failed with a non-standard exception";
    }
    if (code) {
        message += " [error_code=" + std::string (code.category ().name ()) + ":"
                   + std::to_string (code.value ()) + "]";
    }
    return result_t<void>::failure (code ? framework_error_kind_t::unavailable
                                         : framework_error_kind_t::internal_failure,
                                    std::move (message));
}
} // namespace

class http_host_service_t::listener_t
{
  public:
    listener_t (const http_endpoint_t &endpoint,
                const http_options_snapshot_t &options,
                health_builder_t &health,
                service_provider_t &services,
                std::size_t handler_worker_count,
                const std::atomic<admission_t> &admission) :
        _endpoint (&endpoint),
        _options (&options),
        _health (&health),
        _services (&services),
        _admission (admission),
        _active_connections (0),
        _active_requests (0),
        _handler_executor (
          0,
          std::max<std::size_t> (1,
                                 handler_worker_count == 0
                                   ? ::zlink::framework::runtime::available_processor_count ()
                                   : handler_worker_count),
          worker_idle_timeout,
          "zlink-http-hdl"),
        _connection_workers (std::make_shared<offload_executor_t> (
          0,
          std::max<std::size_t> (minimum_connection_worker_count,
                                 ::zlink::framework::runtime::available_processor_count ()),
          worker_idle_timeout,
          "zlink-http-conn")),
        _acceptor (_io),
        _accept_retry_timer (_io)
    {
    }

    ~listener_t ()
    {
        stop_workers ();
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        probe_http_startup (http_startup_event_t::listener_destroyed);
#endif
    }

    void open ()
    {
        _parsed = parse_http_endpoint (_endpoint->uri);
        open_listener ();
        configure_tls_context ();
        start_accept ();
    }

    http_listener_status_t status () const
    {
        const auto local = _acceptor.local_endpoint ();
        const auto address = local.address ();
        const auto host =
          address.is_v6 () ? "[" + address.to_string () + "]" : address.to_string ();
        return {_endpoint->uri,
                _parsed.scheme + "://" + host + ":" + std::to_string (local.port ())};
    }

    void start ()
    {
        // async captures every exception from the thread in its future;
        // join consumes it after all listeners have been stopped.
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        probe_http_startup (http_startup_event_t::accept_started);
#endif
        _run = std::async (std::launch::async, [this] { _io.run (); });
    }

    void join ()
    {
        if (_run.valid ()) {
            _run.get ();
        }
    }

    void stop () noexcept
    {
        _io.stop ();
        close_open_connections ();
    }

    void stop_after_accept_loop () noexcept
    {
        // The acceptor has a single owner again once its I/O loop has joined.
        // This also closes listeners whose startup never reached thread launch.
        beast::error_code ignored;
        _acceptor.close (ignored);
        if (!_wait_stop.stop_requested ())
            (void) wait_for_active_requests (_options->server.graceful_shutdown_timeout);
        _wait_stop.request_stop ();
        close_open_connections ();
        wait_for_workers ();
    }

    void seal_application_dispatch () noexcept { _io.stop (); }
    void cancel_execution_waits () noexcept { _wait_stop.request_stop (); }
    bool
    wait_for_active_requests_until (std::chrono::steady_clock::time_point deadline) const noexcept
    {
        while (_active_requests.load (std::memory_order_acquire) != 0
               && std::chrono::steady_clock::now () < deadline) {
            zlink::framework::runtime::wait_poll_interval (active_request_poll_interval);
        }
        return _active_requests.load (std::memory_order_acquire) == 0;
    }

  private:
    void open_listener ()
    {
        tcp::resolver resolver (_io);
        beast::error_code error;
        const auto wildcard = _parsed.host == "*";
        const auto resolve_host = wildcard ? std::string () : _parsed.host;
        const auto resolve_flags =
          wildcard ? tcp::resolver::flags::passive : tcp::resolver::flags ();
        const auto endpoints = resolver.resolve (resolve_host, _parsed.port, resolve_flags, error);
        if (error) {
            throw boost::system::system_error (error, "HTTP endpoint address resolution failed: "
                                                        + _endpoint->uri);
        }
        if (endpoints.begin () == endpoints.end ()) {
            throw std::runtime_error ("HTTP endpoint address resolution returned no addresses: "
                                      + _endpoint->uri);
        }
        for (const auto &candidate : endpoints) {
            _acceptor.open (candidate.endpoint ().protocol (), error);
            if (!error) {
                apply_listener_address_reuse (_acceptor, error);
            }
            if (!error) {
                _acceptor.bind (candidate.endpoint (), error);
            }
            if (!error) {
                _acceptor.listen (asio::socket_base::max_listen_connections, error);
            }
            if (!error) {
                return;
            }
            beast::error_code ignored;
            _acceptor.close (ignored);
        }
        throw boost::system::system_error (error,
                                           "HTTP listener bind/listen failed: " + _endpoint->uri);
    }

    struct connection_t
    {
        connection_t () : socket (io) {}

        asio::io_context io;
        tcp::socket socket;
    };

    bool accepting () const noexcept
    {
        return _admission.load (std::memory_order_acquire) == admission_t::accepting;
    }

    void start_accept ()
    {
        if (!accepting ()) {
            return;
        }
        auto connection = std::make_shared<connection_t> ();
        _acceptor.async_accept (connection->socket, [this, connection] (beast::error_code error) {
            if (!error && accepting ()) {
                if (_active_connections.load (std::memory_order_acquire)
                    >= _options->server.max_connections) {
                    reject_overloaded (std::move (connection->socket));
                } else {
                    _active_connections.fetch_add (1, std::memory_order_acq_rel);
                    try {
                        _connection_workers->submit ([this, connection] () mutable {
                            auto guard =
                              std::unique_ptr<void, void (*) (void *)> (this, [] (void *listener) {
                                  static_cast<listener_t *> (listener)
                                    ->_active_connections.fetch_sub (1, std::memory_order_acq_rel);
                              });
                            if (_parsed.scheme == "https") {
                                handle_https (std::move (connection));
                            } else {
                                handle_http (std::move (connection));
                            }
                        });
                    }
                    catch (...) {
                        _active_connections.fetch_sub (1, std::memory_order_acq_rel);
                        beast::error_code ignored;
                        connection->socket.close (ignored);
                    }
                }
            }
            if (accepting () && error != asio::error::operation_aborted) {
                if (error) {
                    _accept_retry_timer.expires_after (accept_error_retry_interval);
                    _accept_retry_timer.async_wait ([this] (beast::error_code retry_error) {
                        if (!retry_error) {
                            start_accept ();
                        }
                    });
                } else {
                    start_accept ();
                }
            }
        });
    }

    void configure_tls_context ()
    {
#ifdef ZLINK_FRAMEWORK_HTTP_WITH_OPENSSL
        if (_parsed.scheme != "https") {
            return;
        }
        _tls_context.emplace (asio::ssl::context::tls_server);
        _tls_context->use_certificate_chain_file (_endpoint->tls->certificate_file);
        _tls_context->use_private_key_file (_endpoint->tls->private_key_file,
                                            asio::ssl::context::pem);
#endif
    }

    void stop_workers () noexcept { stop_and_join_workers (); }

    void wait_for_workers () noexcept { stop_and_join_workers (); }

    void stop_and_join_workers () noexcept
    {
        std::lock_guard lock (_worker_stop_mutex);
        if (_workers_stopped.load (std::memory_order_acquire)) {
            return;
        }
        _workers_stopped.store (true, std::memory_order_release);
        ::zlink::framework::runtime::drain_or_retire (
          _connection_workers,
          std::chrono::steady_clock::now ()
            + ::zlink::framework::runtime::default_offload_executor_drain_grace);
    }

    bool wait_for_active_requests (std::chrono::milliseconds timeout) const noexcept
    {
        if (timeout <= std::chrono::milliseconds::zero ()) {
            return _active_requests.load (std::memory_order_acquire) == 0;
        }
        return wait_for_active_requests_until (std::chrono::steady_clock::now () + timeout);
    }

    // Keep-alive clients hold connections open between requests. Closing is
    // posted to the connection's executor so the stream object is not touched
    // concurrently by the shutdown thread and its I/O coroutine.
    void close_open_connections () noexcept
    {
        std::vector<std::function<void ()>> closers;
        {
            const std::lock_guard<std::mutex> lock (_sockets_mutex);
            closers.reserve (_sockets.size ());
            for (const auto &entry : _sockets) {
                closers.push_back (entry.second);
            }
        }
        for (auto &close : closers) {
            close ();
        }
    }

    class connection_registration_t
    {
      public:
        connection_registration_t (listener_t &listener,
                                   const std::shared_ptr<connection_t> &owner,
                                   beast::tcp_stream &stream,
                                   std::shared_ptr<void> stream_lifetime) :
            _listener (listener), _stream (&stream)
        {
            const std::weak_ptr<connection_t> weak_owner = owner;
            const std::weak_ptr<void> weak_stream_lifetime = stream_lifetime;
            const auto close = [weak_owner, weak_stream_lifetime, stream_ptr = _stream] {
                const auto owner = weak_owner.lock ();
                if (!owner || weak_stream_lifetime.expired ()) {
                    return;
                }
                asio::post (owner->io, [weak_owner, weak_stream_lifetime, stream_ptr] {
                    if (weak_owner.expired () || weak_stream_lifetime.expired ()) {
                        return;
                    }
                    beast::error_code ignored;
                    stream_ptr->socket ().cancel (ignored);
                    stream_ptr->socket ().close (ignored);
                });
            };
            bool close_now = false;
            {
                const std::lock_guard<std::mutex> lock (_listener._sockets_mutex);
                _listener._sockets.emplace (_stream, close);
                close_now = !_listener.accepting ();
            }
            if (close_now) {
                close ();
            }
        }

        ~connection_registration_t ()
        {
            const std::lock_guard<std::mutex> lock (_listener._sockets_mutex);
            _listener._sockets.erase (_stream);
        }

        connection_registration_t (const connection_registration_t &) = delete;
        connection_registration_t &operator= (const connection_registration_t &) = delete;

      private:
        listener_t &_listener;
        beast::tcp_stream *_stream;
    };

    void close_connection (beast::tcp_stream *stream) noexcept
    {
        std::function<void ()> close;
        {
            const std::lock_guard<std::mutex> lock (_sockets_mutex);
            const auto found = _sockets.find (stream);
            if (found != _sockets.end ()) {
                close = found->second;
            }
        }
        if (close) {
            close ();
        }
    }

    void reject_overloaded (tcp::socket socket)
    {
        if (_parsed.scheme != "http") {
            beast::error_code ignored;
            socket.shutdown (tcp::socket::shutdown_both, ignored);
            socket.close (ignored);
            return;
        }
        beast::tcp_stream stream (std::move (socket));
        beast::error_code ec;
        auto response = make_http_status_response (http::status::service_unavailable, 11,
                                                   R"({"error":"server overloaded"})", false);
        http::write (stream, response, ec);
        stream.socket ().shutdown (tcp::socket::shutdown_send, ec);
    }

    void set_request_timeout (beast::tcp_stream &stream, std::chrono::milliseconds timeout)
    {
        stream.expires_after (timeout);
    }

#ifdef ZLINK_FRAMEWORK_HTTP_WITH_OPENSSL
    void set_request_timeout (beast::ssl_stream<beast::tcp_stream> &stream,
                              std::chrono::milliseconds timeout)
    {
        stream.next_layer ().expires_after (timeout);
    }
#endif

    template <typename TStream> asio::awaitable<bool> serve_requests_async (TStream &stream)
    {
        beast::flat_buffer buffer;
        std::size_t served = 0;
        while (accepting () && served < _options->server.max_keep_alive_requests) {
            http::request_parser<http::string_body> parser;
            parser.body_limit (_options->server.max_request_body_size);
            parser.header_limit (_options->server.max_header_size);
            beast::error_code ec;
            set_request_timeout (stream, served == 0 ? _options->server.request_headers_timeout
                                                     : _options->server.keep_alive_timeout);
            (void) co_await http::async_read_header (
              stream, buffer, parser, asio::redirect_error (asio::use_awaitable, ec));
            if (ec == http::error::end_of_stream || ec == asio::error::eof) {
                co_return true;
            }
            if (ec) {
                auto response = make_http_parser_error_response (ec, 11);
                set_request_timeout (stream, _options->server.write_timeout);
                (void) co_await http::async_write (stream, response,
                                                   asio::redirect_error (asio::use_awaitable, ec));
                co_return false;
            }
            if (parser.content_length ()
                && *parser.content_length () > _options->server.max_request_body_size) {
                auto response =
                  make_http_status_response (http::status::payload_too_large, 11,
                                             R"({"error":"request body too large"})", false);
                set_request_timeout (stream, _options->server.write_timeout);
                (void) co_await http::async_write (stream, response,
                                                   asio::redirect_error (asio::use_awaitable, ec));
                co_return false;
            }
            set_request_timeout (stream, _options->server.request_body_timeout);
            (void) co_await http::async_read (stream, buffer, parser,
                                              asio::redirect_error (asio::use_awaitable, ec));
            if (ec) {
                auto response = make_http_parser_error_response (ec, 11);
                set_request_timeout (stream, _options->server.write_timeout);
                (void) co_await http::async_write (stream, response,
                                                   asio::redirect_error (asio::use_awaitable, ec));
                co_return false;
            }
            auto request = parser.release ();
            _active_requests.fetch_add (1, std::memory_order_acq_rel);
            auto request_guard =
              std::unique_ptr<void, void (*) (void *)> (this, [] (void *listener) {
                  static_cast<listener_t *> (listener)->_active_requests.fetch_sub (
                    1, std::memory_order_acq_rel);
              });
            const detail::ambient_context_scope_t invocation (nullptr, this,
                                                              _wait_stop.get_token ());
            auto response =
              handle_http_request (*_options, *_services, *_health, _handler_executor, request);
            request_guard.reset ();
            response.keep_alive (request.keep_alive ()
                                 && served + 1 < _options->server.max_keep_alive_requests
                                 && accepting ());
            set_request_timeout (stream, _options->server.write_timeout);
            (void) co_await http::async_write (stream, response,
                                               asio::redirect_error (asio::use_awaitable, ec));
            if (ec || !response.keep_alive ()) {
                co_return false;
            }
            ++served;
        }
        co_return true;
    }

    asio::awaitable<void> serve_http (std::shared_ptr<connection_t> connection)
    {
        auto stream = std::make_shared<beast::tcp_stream> (std::move (connection->socket));
        connection_registration_t registration (*this, connection, *stream, stream);
        (void) co_await serve_requests_async (*stream);
        beast::error_code ignored;
        stream->socket ().shutdown (tcp::socket::shutdown_send, ignored);
        co_return;
    }

    void handle_http (std::shared_ptr<connection_t> connection)
    {
        asio::co_spawn (connection->io, serve_http (connection), asio::detached);
        connection->io.run ();
    }

#ifdef ZLINK_FRAMEWORK_HTTP_WITH_OPENSSL
    asio::awaitable<void> serve_https (std::shared_ptr<connection_t> connection)
    {
        auto stream = std::make_shared<beast::ssl_stream<beast::tcp_stream>> (
          std::move (connection->socket), *_tls_context);
        connection_registration_t registration (*this, connection, stream->next_layer (), stream);
        beast::error_code ec;
        set_request_timeout (*stream, _options->server.request_headers_timeout);
        co_await stream->async_handshake (asio::ssl::stream_base::server,
                                          asio::redirect_error (asio::use_awaitable, ec));
        if (!ec) {
            (void) co_await serve_requests_async (*stream);
        }
        co_await stream->async_shutdown (asio::redirect_error (asio::use_awaitable, ec));
        co_return;
    }

#endif
    void handle_https (std::shared_ptr<connection_t> connection)
    {
#ifdef ZLINK_FRAMEWORK_HTTP_WITH_OPENSSL
        if (!_tls_context) {
            beast::error_code ignored;
            connection->socket.close (ignored);
            return;
        }
        asio::co_spawn (connection->io, serve_https (connection), asio::detached);
        connection->io.run ();
#else
        beast::error_code ignored;
        connection->socket.close (ignored);
#endif
    }

    const http_endpoint_t *_endpoint;
    const http_options_snapshot_t *_options;
    health_builder_t *_health;
    service_provider_t *_services;
    const std::atomic<admission_t> &_admission;
    std::atomic_size_t _active_connections;
    std::atomic_size_t _active_requests;
    std::stop_source _wait_stop;
    std::atomic_bool _workers_stopped{false};
    std::mutex _worker_stop_mutex;
    std::mutex _sockets_mutex;
    std::unordered_map<beast::tcp_stream *, std::function<void ()>> _sockets;
    parsed_http_endpoint_t _parsed;
    offload_executor_t _handler_executor;
    std::shared_ptr<offload_executor_t> _connection_workers;
    asio::io_context _io;
    tcp::acceptor _acceptor;
    asio::steady_timer _accept_retry_timer;
    std::future<void> _run;
#ifdef ZLINK_FRAMEWORK_HTTP_WITH_OPENSSL
    std::optional<asio::ssl::context> _tls_context;
#endif
};
http_host_service_t::http_host_service_t (
  http_options_snapshot_t options,
  health_builder_t &health,
  std::size_t handler_worker_count,
  std::shared_ptr<listener_status_registry_t> listener_statuses) :
    _options (std::move (options)),
    _health (&health),
    _handler_worker_count (handler_worker_count),
    _listener_statuses (std::move (listener_statuses))
{
}

http_host_service_t::~http_host_service_t ()
{
    stop ();
}

task_t<void> http_host_service_t::start (service_provider_t &services)
{
    try {
        with_listeners ([&] (listeners_t &listeners) {
            _health->add_hosted_service_check ("http.host")
              .set_status ("http.host", health_status_t::unhealthy, "HTTP listeners are starting");
            set_admission_locked (admission_t::accepting);
            listeners.reserve (_options.endpoints.size ());
        });
        for (const auto &endpoint : _options.endpoints) {
            auto listener = std::make_shared<listener_t> (endpoint, _options, *_health, services,
                                                          _handler_worker_count, _admission);
            with_listeners ([&] (listeners_t &listeners) { listeners.push_back (listener); });
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
            probe_http_startup (http_startup_event_t::before_bind);
#endif
            listener->open ();
            _listener_statuses->add_http (listener->status ());
        }
        with_listeners ([&] (const listeners_t &listeners) {
            // Serialize accept loop launch with the admission seal. Join happens after unlocking.
            if (_admission.load (std::memory_order_relaxed) == admission_t::accepting) {
                for (const auto &listener : listeners)
                    listener->start ();
                _health->set_status ("http.host", health_status_t::healthy);
            }
        });
        return task_t<void> (result_t<void>::success ());
    }
    catch (...) {
        const auto failure = std::current_exception ();
        stop_listeners (admission_t::inactive);
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        probe_http_startup (http_startup_event_t::rollback_complete);
#endif
        auto result = listener_failure (failure);
        _health->set_status ("http.host", health_status_t::unhealthy, result.error ()->what ());
        return task_t<void> (std::move (result));
    }
}

http_host_service_t::admission_t
http_host_service_t::set_admission_locked (admission_t next) noexcept
{
    const auto previous = _admission.load (std::memory_order_relaxed);
    if (previous != admission_t::sealed)
        _admission.store (next, std::memory_order_release);
    return previous;
}

http_host_service_t::listeners_t http_host_service_t::listener_snapshot ()
{
    return with_listeners ([] (const listeners_t &listeners) { return listeners; });
}

http_host_service_t::listeners_t http_host_service_t::close_admission (admission_t next)
{
    return with_listeners ([&] (const listeners_t &listeners) {
        if (set_admission_locked (next) == admission_t::accepting)
            _health->set_status ("http.host", health_status_t::unhealthy,
                                 "HTTP listeners are stopped");
        return listeners;
    });
}

void http_host_service_t::seal_application_dispatch () noexcept
{
    for (const auto &listener : close_admission (admission_t::sealed)) {
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        probe_http_startup (http_startup_event_t::before_seal_listener);
#endif
        listener->seal_application_dispatch ();
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        probe_http_startup (http_startup_event_t::after_seal_listener);
#endif
    }
}

bool http_host_service_t::wait_for_accepted_callbacks_until (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    const auto listeners = listener_snapshot ();
    return std::all_of (listeners.begin (), listeners.end (), [deadline] (const auto &listener) {
        return listener->wait_for_active_requests_until (deadline);
    });
}

void http_host_service_t::cancel_execution_waits () noexcept
{
    const auto listeners = listener_snapshot ();
    for (const auto &listener : listeners)
        listener->cancel_execution_waits ();
}

http_host_service_t::listeners_t http_host_service_t::request_listener_stop (admission_t next)
{
    auto listeners = close_admission (next);
    for (const auto &listener : listeners)
        listener->stop ();
    return listeners;
}

void http_host_service_t::request_stop () noexcept
{
    (void) request_listener_stop (admission_t::sealed);
}

void http_host_service_t::stop () noexcept
{
    stop_listeners (admission_t::sealed);
}

void http_host_service_t::stop_listeners (admission_t next) noexcept
{
    auto listeners = request_listener_stop (next);
    for (const auto &listener : listeners) {
        try {
            listener->join ();
        }
        catch (...) {
            const auto failure = listener_failure (std::current_exception ());
            _health->set_status ("http.host", health_status_t::unhealthy,
                                 failure.error ()->what ());
        }
    }
    for (const auto &listener : listeners)
        listener->stop_after_accept_loop ();
    with_listeners ([] (listeners_t &owned) { owned.clear (); });
    listeners.clear ();
    _listener_statuses->clear_http ();
}

} // namespace zlink::framework::runtime
