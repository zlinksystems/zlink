/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/locations/in_memory_store_providers.hpp"
#include <nlohmann/json.hpp>
#include <zlink/json.hpp>

#include <zlink/framework.hpp>
#include <zlink/http_client.hpp>
#include <zlink/Contracts/Core/context.hpp>

#include "../support/cpp_source_root.hpp"
#include "../support/telemetry_observation.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#ifndef _WIN32
#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>
#else
#include <process.h>
#endif

#ifndef ZLINK_FRAMEWORK_HTTP_TEST_HTTP_ENDPOINT
#define ZLINK_FRAMEWORK_HTTP_TEST_HTTP_ENDPOINT "http://127.0.0.1:18080"
#endif

#ifndef ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_INVALID_ENDPOINT
#define ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_INVALID_ENDPOINT "https://127.0.0.1:18443"
#endif

#ifndef ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_ENDPOINT
#define ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_ENDPOINT "https://127.0.0.1:18444"
#endif

#ifndef ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_CLIENT_BASE_URL
#define ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_CLIENT_BASE_URL "https://localhost:18444"
#endif

static_assert (
  std::is_same_v<decltype (zlink::framework::app_t::create ()), zlink::framework::app_t>);

namespace
{

struct observed_logs_t
{
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<zlink::framework::log_record_t> records;
};

struct failure_trace_t
{
    const char *phase = "startup";
    bool success = false;

    ~failure_trace_t ()
    {
        if (!success) {
            std::cerr << "app host test failed during phase: " << phase << '\n';
        }
    }
};

class app_host_test_temp_directory_t
{
  public:
    app_host_test_temp_directory_t ()
    {
#ifdef _WIN32
        const auto process_id = static_cast<std::uint64_t> (::_getpid ());
#else
        const auto process_id = static_cast<std::uint64_t> (::getpid ());
#endif
        const auto root = std::filesystem::temp_directory_path ();
        const auto timestamp = std::chrono::steady_clock::now ().time_since_epoch ().count ();
        for (int attempt = 0; attempt < 32; ++attempt) {
            const auto suffix = std::to_string (process_id) + "_" + std::to_string (timestamp) + "_"
                                + std::to_string (attempt);
            _path = root / ("zlink_cpp_framework_app_host_" + suffix);
            if (std::filesystem::create_directory (_path)) {
                return;
            }
        }
        throw std::filesystem::filesystem_error (
          "cannot create unique app host test temp directory", root,
          std::make_error_code (std::errc::file_exists));
    }

    ~app_host_test_temp_directory_t ()
    {
        std::error_code error;
        std::filesystem::remove_all (_path, error);
    }

    const std::filesystem::path &path () const noexcept { return _path; }

  private:
    std::filesystem::path _path;
};

class blocking_stop_service_t final : public zlink::framework::hosted_service_t
{
  public:
    zlink::framework::task_t<void> start (zlink::framework::service_provider_t &) override
    {
        std::lock_guard lock (_mutex);
        _started = true;
        _changed.notify_all ();
        co_return;
    }

    void stop () noexcept override
    {
        std::unique_lock lock (_mutex);
        _stop_entered = true;
        _changed.notify_all ();
        _changed.wait (lock, [&] { return _release_stop; });
    }

    bool wait_started (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (_mutex);
        return _changed.wait_for (lock, timeout, [&] { return _started; });
    }

    bool wait_stop_entered (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (_mutex);
        return _changed.wait_for (lock, timeout, [&] { return _stop_entered; });
    }

    void release_stop ()
    {
        std::lock_guard lock (_mutex);
        _release_stop = true;
        _changed.notify_all ();
    }

  private:
    std::mutex _mutex;
    std::condition_variable _changed;
    bool _started = false;
    bool _stop_entered = false;
    bool _release_stop = false;
};

std::uint16_t port_from_endpoint (const std::string &endpoint)
{
    const auto scheme = endpoint.find ("://");
    const auto authority_start = scheme == std::string::npos ? 0 : scheme + 3;
    const auto slash = endpoint.find ('/', authority_start);
    const auto authority = endpoint.substr (
      authority_start, slash == std::string::npos ? std::string::npos : slash - authority_start);
    const auto colon = authority.rfind (':');
    if (colon == std::string::npos || colon + 1 >= authority.size ()) {
        return 0;
    }
    return static_cast<std::uint16_t> (std::stoi (authority.substr (colon + 1)));
}

std::string endpoint_with_port (const std::string &endpoint, std::uint16_t port)
{
    const auto scheme = endpoint.find ("://");
    const auto authority_start = scheme == std::string::npos ? 0 : scheme + 3;
    const auto slash = endpoint.find ('/', authority_start);
    const auto colon = endpoint.rfind (':', slash == std::string::npos ? endpoint.size () : slash);
    if (colon == std::string::npos || colon < authority_start) {
        return endpoint;
    }
    const auto port_end = slash == std::string::npos ? endpoint.size () : slash;
    return endpoint.substr (0, colon + 1) + std::to_string (port) + endpoint.substr (port_end);
}

std::optional<zlink::framework::http_listener_status_t>
wait_for_http_listener (zlink::framework::app_t &app, const std::string &configured_endpoint)
{
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<zlink::framework::framework_runtime_t> ();
    for (int attempt = 0; attempt < 100; ++attempt) {
        const auto statuses = runtime.http_listener_statuses ();
        const auto found =
          std::find_if (statuses.begin (), statuses.end (), [&] (const auto &status) {
              return status.configured_endpoint == configured_endpoint;
          });
        if (found != statuses.end ()) {
            auto result = *found;
            provider.close ();
            return result;
        }
        std::this_thread::sleep_for (std::chrono::milliseconds (10));
    }
    provider.close ();
    return std::nullopt;
}

bool verify_moved_app_route_client_factory ()
{
    alignas (zlink::framework::app_t) unsigned char storage[sizeof (zlink::framework::app_t)]{};
    auto *original = new (storage) zlink::framework::app_t ();
    original->add_zlink_framework ();
    auto moved = std::move (*original);
    original->~app_t ();
    // Overwrite the moved-from object so a factory capturing `this` dereferences
    // an invalid _state pointer on every platform.
    std::memset (storage, 0xA5, sizeof (storage));
    auto provider = moved.advanced ().services ().build_provider ();
    auto &route_client = provider.get_required<zlink::framework::route_client_t> ();
    (void) route_client;
    provider.close ();
    return true;
}

bool verify_http_listener_statuses ()
{
    auto app = zlink::framework::app_t::create ();
    const std::string first = "http://127.0.0.1:0";
    const std::string third = "http://0.0.0.0:0";
    app.add_zlink_framework ([&] (zlink::framework::zlink_framework_options_t &options) {
        options.http ().listen (first).listen (first).listen (third);
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto &runtime = provider.get_required<zlink::framework::framework_runtime_t> ();
    if (!runtime.http_listener_statuses ().empty ()) {
        provider.close ();
        return false;
    }
    const char *arguments[] = {"app"};
    int exit_code = -1;
    std::thread thread ([&] { exit_code = app.run (1, const_cast<char **> (arguments)); });
    std::vector<zlink::framework::http_listener_status_t> statuses;
    for (int attempt = 0; attempt < 100; ++attempt) {
        statuses = runtime.http_listener_statuses ();
        if (statuses.size () == 3)
            break;
        std::this_thread::sleep_for (std::chrono::milliseconds (10));
    }
    const bool bound = statuses.size () == 3 && statuses[0].configured_endpoint == first
                       && statuses[1].configured_endpoint == first
                       && statuses[2].configured_endpoint == third
                       && statuses[0].bound_url != statuses[1].bound_url
                       && statuses[0].bound_url.starts_with ("http://127.0.0.1:")
                       && statuses[1].bound_url.starts_with ("http://127.0.0.1:")
                       && statuses[2].bound_url.starts_with ("http://0.0.0.0:")
                       && port_from_endpoint (statuses[0].bound_url) != 0
                       && port_from_endpoint (statuses[1].bound_url) != 0
                       && port_from_endpoint (statuses[2].bound_url) != 0;
    app.stop ();
    thread.join ();
    const bool unbound = runtime.http_listener_statuses ().empty ();
    provider.close ();
    return bound && unbound && exit_code == 0;
}

bool http_keep_alive_round_trip (const std::string &endpoint)
{
#ifdef _WIN32
    (void) endpoint;
    return true;
#else
    const auto port = port_from_endpoint (endpoint);
    const int descriptor = ::socket (AF_INET, SOCK_STREAM, 0);
    if (descriptor < 0) {
        return false;
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons (port);
    address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    if (::connect (descriptor, reinterpret_cast<sockaddr *> (&address), sizeof (address)) != 0) {
        ::close (descriptor);
        return false;
    }
    auto send_all = [descriptor] (const std::string &request) {
        const char *data = request.data ();
        std::size_t remaining = request.size ();
        while (remaining > 0) {
            const auto sent = ::send (descriptor, data, remaining, 0);
            if (sent <= 0) {
                return false;
            }
            data += sent;
            remaining -= static_cast<std::size_t> (sent);
        }
        return true;
    };
    auto recv_until = [descriptor] (std::string &response, const std::string &needle) {
        char buffer[4096];
        while (response.find (needle) == std::string::npos) {
            const auto received = ::recv (descriptor, buffer, sizeof (buffer), 0);
            if (received <= 0) {
                return false;
            }
            response.append (buffer, static_cast<std::size_t> (received));
        }
        return true;
    };
    std::string response;
    if (!send_all (
          "GET /numbers/11?page=1 HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n")
        || !recv_until (response, R"("id":11)")) {
        ::close (descriptor);
        return false;
    }
    if (!send_all (
          "GET /numbers/12?page=2 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        || !recv_until (response, R"("id":12)")) {
        ::close (descriptor);
        return false;
    }
    ::close (descriptor);
    return response.find ("HTTP/1.1 200 OK") != std::string::npos
           && response.find (R"("id":11)") != std::string::npos
           && response.find (R"("id":12)") != std::string::npos;
#endif
}

bool http_raw_request_contains (const std::string &endpoint,
                                const std::string &request,
                                const std::string &needle)
{
#ifdef _WIN32
    (void) endpoint;
    (void) request;
    (void) needle;
    return true;
#else
    const auto port = port_from_endpoint (endpoint);
    const int descriptor = ::socket (AF_INET, SOCK_STREAM, 0);
    if (descriptor < 0) {
        return false;
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons (port);
    address.sin_addr.s_addr = htonl (INADDR_LOOPBACK);
    if (::connect (descriptor, reinterpret_cast<sockaddr *> (&address), sizeof (address)) != 0) {
        ::close (descriptor);
        return false;
    }
    const char *data = request.data ();
    std::size_t remaining = request.size ();
    while (remaining > 0) {
        const auto sent = ::send (descriptor, data, remaining, 0);
        if (sent <= 0) {
            ::close (descriptor);
            return false;
        }
        data += sent;
        remaining -= static_cast<std::size_t> (sent);
    }
    std::string response;
    char buffer[4096];
    while (response.find (needle) == std::string::npos) {
        const auto received = ::recv (descriptor, buffer, sizeof (buffer), 0);
        if (received <= 0) {
            break;
        }
        response.append (buffer, static_cast<std::size_t> (received));
    }
    ::close (descriptor);
    return response.find (needle) != std::string::npos;
#endif
}

struct create_game_http_handler_t
{
    struct request_type
    {
        std::string id;
        std::string name;
        std::string filter;
        std::string correlationId;

        void validate (const zlink::framework::http_context_t &context) const
        {
            if (context.method == zlink::framework::http_method_t::post && name.empty ()) {
                throw zlink::framework::framework_exception_t (
                  zlink::framework::framework_error_kind_t::protocol_error, "name is required");
            }
            if (name == "invalid") {
                throw zlink::framework::framework_exception_t (
                  zlink::framework::framework_error_kind_t::protocol_error, "name is invalid");
            }
        }
    };

    struct reply_type
    {
        std::string id;
        std::string name;
        std::string filter;
        std::string correlationId;
    };

    reply_type handle (const request_type &request, zlink::framework::http_context_t &context)
    {
        if (request.name == "timeout") {
            throw zlink::framework::detail::make_boundary_exception (
              zlink::framework::detail::boundary_error_t::timed_out, "handler timeout");
        }
        if (request.name == "shutdown") {
            throw zlink::framework::detail::make_boundary_exception (
              zlink::framework::detail::boundary_error_t::shutdown, "handler shutdown");
        }
        if (request.name == "protocol") {
            throw zlink::framework::framework_exception_t (
              zlink::framework::framework_error_kind_t::protocol_error, "handler protocol error");
        }
        if (request.name == "failed") {
            throw zlink::framework::framework_exception_t (
              zlink::framework::framework_error_kind_t::internal_failure, "handler failure");
        }
        return {.id = request.id,
                .name = request.name,
                .filter = request.filter,
                .correlationId = context.correlation_id};
    }
};

struct async_game_http_handler_t
{
    using request_type = create_game_http_handler_t::request_type;
    using reply_type = create_game_http_handler_t::reply_type;

    zlink::framework::task_t<reply_type> handle (const request_type &request,
                                                 zlink::framework::http_context_t &context)
    {
        if (request.name == "async-timeout") {
            co_return zlink::framework::detail::boundary_failure<reply_type> (
              zlink::framework::detail::boundary_error_t::timed_out, "async handler timeout");
        }
        co_return reply_type{.id = request.id,
                             .name = request.name,
                             .filter = request.filter,
                             .correlationId = context.correlation_id};
    }
};

struct nested_app_http_handler_t
{
    using request_type = create_game_http_handler_t::request_type;
    using reply_type = create_game_http_handler_t::reply_type;

    reply_type handle (const request_type &request)
    {
        class stop_service_t final : public zlink::framework::hosted_service_t
        {
          public:
            explicit stop_service_t (zlink::framework::app_t &app) : _app (app) {}

            zlink::framework::task_t<void> start (zlink::framework::service_provider_t &) override
            {
                _app.stop ();
                co_return;
            }

            void stop () noexcept override {}

          private:
            zlink::framework::app_t &_app;
        };

        auto nested = zlink::framework::app_t::create ();
        nested.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &) {});
        nested.add_hosted_service (std::make_unique<stop_service_t> (nested));
        const auto exit_code = nested.run (0, nullptr);
        if (exit_code != 0) {
            throw zlink::framework::framework_exception_t (
              zlink::framework::framework_error_kind_t::internal_failure, "nested app failed");
        }
        return {.id = request.id, .name = "nested:" + request.name};
    }
};

struct http_name_prefix_t
{
    std::string value = "di:";
};

struct scoped_http_counter_t
{
    int count = 0;
};

struct auth_policy_t
{
    std::string token = "Bearer test-token";
};

struct app_host_config_options_t
{
    std::string endpoint;
    int queue_limit = 0;
    bool enabled = false;

    static app_host_config_options_t bind (const zlink::framework::configuration_section_t &section)
    {
        return {.endpoint = section.require ("endpoint"),
                .queue_limit = std::stoi (section.require ("queue")),
                .enabled = section.require ("enabled") == "true"};
    }
};

struct injected_game_http_handler_t
{
    using request_type = create_game_http_handler_t::request_type;
    using reply_type = create_game_http_handler_t::reply_type;

    explicit injected_game_http_handler_t (http_name_prefix_t &prefix,
                                           scoped_http_counter_t &counter) :
        _prefix (&prefix), _counter (&counter)
    {
    }

    reply_type handle (const request_type &request, zlink::framework::http_context_t &context)
    {
        return {.id = request.id,
                .name = _prefix->value + request.name + ":" + std::to_string (++_counter->count),
                .filter = request.filter,
                .correlationId = context.correlation_id};
    }

  private:
    http_name_prefix_t *_prefix;
    scoped_http_counter_t *_counter;
};

struct number_http_handler_t
{
    struct request_type
    {
        int id = 0;
        int page = 0;
    };

    struct reply_type
    {
        int id = 0;
        int page = 0;
    };

    reply_type handle (const request_type &request)
    {
        return {.id = request.id, .page = request.page};
    }
};

struct json_http_handler_t
{
    using request_type = nlohmann::json;
    using reply_type = nlohmann::json;

    reply_type handle (const request_type &request) { return request; }
};

struct response_game_http_handler_t
{
    using request_type = create_game_http_handler_t::request_type;
    using reply_type = create_game_http_handler_t::reply_type;

    zlink::framework::http_response_t handle (const request_type &request,
                                              const zlink::framework::http_request_t &http,
                                              zlink::framework::http_context_t &)
    {
        zlink::framework::http_response_t response;
        response.status = 202;
        response.body =
          zlink::message_t::from_json (reply_type{.id = request.id,
                                                  .name = "response:" + request.name,
                                                  .filter = request.filter,
                                                  .correlationId = http.correlation_id})
            .to_string ();
        response.header ("X-Http-Target", http.target);
        return response;
    }
};

struct response_context_http_handler_t
{
    using request_type = create_game_http_handler_t::request_type;
    using reply_type = create_game_http_handler_t::reply_type;

    zlink::framework::http_response_t handle (const request_type &request,
                                              zlink::framework::http_context_t &context)
    {
        context.json_response (
          299, R"({"id":"context","name":"context","filter":"","correlationId":"context"})");
        zlink::framework::http_response_t response;
        response.status = 207;
        response.body =
          zlink::message_t::from_json (reply_type{.id = request.id,
                                                  .name = "response-context:" + request.name,
                                                  .filter = request.filter,
                                                  .correlationId = context.correlation_id})
            .to_string ();
        response.header ("X-Response-Wins", "true");
        return response;
    }
};

struct request_task_http_handler_t
{
    using request_type = create_game_http_handler_t::request_type;
    using reply_type = create_game_http_handler_t::reply_type;

    zlink::framework::task_t<reply_type> handle (const request_type &request,
                                                 const zlink::framework::http_request_t &http)
    {
        co_return reply_type{.id = http.route_values.at ("id"),
                             .name = "request-task:" + request.name,
                             .filter = http.query_values.at ("filter"),
                             .correlationId = http.correlation_id};
    }
};

void require_http_submit_rejected_before_submission ()
{
    using namespace zlink::framework;
    int submissions = 0;
    send_call_t call ("http-handler", [&] (const auto &, const auto &) {
        ++submissions;
        return result_t<void>::success ();
    });
    bool rejected = false;
    try {
        call.submit ();
    }
    catch (const framework_exception_t &error) {
        rejected = error.kind () == framework_error_kind_t::invalid_operation;
    }
    if (!rejected || submissions != 0) {
        throw std::runtime_error ("HTTP submit must reject before submission");
    }
    call.async ().result ().value ();
    if (submissions != 1) {
        throw std::runtime_error ("HTTP rejection must preserve the async submission claim");
    }
}

struct failing_http_handler_t
{
    zlink::framework::http_response_t handle (const zlink::framework::http_request_t &request)
    {
        if (request.path == "/denied")
            throw zlink::framework::framework_exception_t (
              zlink::framework::framework_error_kind_t::rejected, "Join denied");
        throw std::runtime_error ("private HTTP handler detail");
    }
};

struct async_failing_http_handler_t
{
    zlink::framework::task_t<zlink::framework::http_response_t>
    handle (const zlink::framework::http_request_t &)
    {
        co_await zlink::framework::task_t<void> (zlink::framework::result_t<void>::success ());
        throw std::runtime_error ("private HTTP coroutine detail");
    }
};

struct raw_echo_http_handler_t
{
    zlink::framework::http_response_t handle (const zlink::framework::http_request_t &request)
    {
        require_http_submit_rejected_before_submission ();
        zlink::framework::http_response_t response;
        response.status = 206;
        response.content_type = "text/plain";
        response.body = request.route_values.at ("id") + "|" + request.query_values.at ("mode")
                        + "|" + request.content_type + "|" + request.body;
        response.header ("X-Raw-Path", request.path);
        return response;
    }
};

struct raw_async_http_handler_t
{
    zlink::framework::task_t<zlink::framework::http_response_t>
    handle (const zlink::framework::http_request_t &request)
    {
        require_http_submit_rejected_before_submission ();
        zlink::framework::http_response_t response;
        response.status = 208;
        response.content_type = "text/plain";
        response.body =
          "raw-async|" + request.route_values.at ("id") + "|" + request.query_values.at ("mode");
        co_return response;
    }
};

}

template <> struct zlink::json::dto_traits<create_game_http_handler_t::request_type>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("id", &create_game_http_handler_t::request_type::id),
                 zlink::json::field ("name", &create_game_http_handler_t::request_type::name),
                 zlink::json::field ("filter", &create_game_http_handler_t::request_type::filter),
                 zlink::json::field ("correlationId",
                                     &create_game_http_handler_t::request_type::correlationId)};
};

template <> struct zlink::json::dto_traits<create_game_http_handler_t::reply_type>
{
    static constexpr auto fields = std::tuple{
      zlink::json::field ("id", &create_game_http_handler_t::reply_type::id),
      zlink::json::field ("name", &create_game_http_handler_t::reply_type::name),
      zlink::json::field ("filter", &create_game_http_handler_t::reply_type::filter),
      zlink::json::field ("correlationId", &create_game_http_handler_t::reply_type::correlationId)};
};

template <> struct zlink::json::dto_traits<number_http_handler_t::request_type>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("id", &number_http_handler_t::request_type::id),
                 zlink::json::field ("page", &number_http_handler_t::request_type::page)};
};

template <> struct zlink::json::dto_traits<number_http_handler_t::reply_type>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("id", &number_http_handler_t::reply_type::id),
                 zlink::json::field ("page", &number_http_handler_t::reply_type::page)};
};

namespace
{

struct correlation_middleware_t
{
    static inline int before_count = 0;
    static inline int after_count = 0;

    void before (zlink::framework::http_context_t &context)
    {
        ++before_count;
        require_http_submit_rejected_before_submission ();
        if (!context.correlation_id.empty ()) {
            context.response_header ("X-Middleware-Before", "seen");
        }
        if (context.path == "/games/blocked") {
            context.json_response (
              202,
              R"({"id":"blocked","name":"short","filter":"","correlationId":"short-circuit"})");
        }
    }

    void after (zlink::framework::http_context_t &context)
    {
        ++after_count;
        require_http_submit_rejected_before_submission ();
        context.response_header ("X-Middleware-After", "seen");
        context.response_header ("X-Context-Path", context.path);
    }
};

struct request_state_middleware_t
{
    bool before_seen = false;

    void before (zlink::framework::http_context_t &) { before_seen = true; }

    void after (zlink::framework::http_context_t &context)
    {
        if (before_seen) {
            context.response_header ("X-Middleware-State", "preserved");
        }
    }
};

struct auth_middleware_t
{
    explicit auth_middleware_t (auth_policy_t &policy) : _policy (&policy) {}

    void before (zlink::framework::http_context_t &context)
    {
        if (context.path.rfind ("/secure-games/", 0) != 0) {
            return;
        }
        const auto found = context.request_headers.find ("authorization");
        if (found == context.request_headers.end () || found->second != _policy->token) {
            context.json_response (
              401, R"({"error":"unauthorized","message":"missing or invalid token"})");
        }
    }

  private:
    auth_policy_t *_policy;
};

struct health_http_reply_t
{
    std::string status;
    std::string readiness;
    std::string liveness;
};

}

template <> struct zlink::json::dto_traits<health_http_reply_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("status", &health_http_reply_t::status),
                 zlink::json::field ("readiness", &health_http_reply_t::readiness),
                 zlink::json::field ("liveness", &health_http_reply_t::liveness)};
};

namespace
{

zlink::http_client::client_t
make_app_host_test_client (std::string base_url,
                           std::optional<std::string> trust_certificate_file = std::nullopt)
{
    auto builder = zlink::http_client::client_t::create ()
                     .base_url (std::move (base_url))
                     .timeout (std::chrono::milliseconds (500));
    if (trust_certificate_file) {
        builder.timeout (std::chrono::seconds (5))
          .trust_certificate_file (std::move (*trust_certificate_file));
    }
    return builder.build ();
}

bool accepts_readiness (int status, std::string_view readiness)
{
    return status == 200 && (readiness == "healthy" || readiness == "degraded");
}

template <typename TAccept>
bool wait_for_response (const zlink::http_client::client_t &client,
                        const std::string &path,
                        TAccept accept,
                        std::string *last_error = nullptr)
{
    using namespace std::chrono_literals;
    using clock = std::chrono::steady_clock;
    const auto started = clock::now ();
    const auto deadline = started + 5s;
    int attempts = 0;
    std::string first, last;
    for (;;) {
        const auto remaining =
          std::chrono::duration_cast<std::chrono::milliseconds> (deadline - clock::now ());
        if (remaining <= 0ms)
            break;
        ++attempts;
        auto result = client.get (path).timeout (remaining).submit_raw ();
        if (result.has_value ()) {
            const auto &response = result.value ();
            last = "HTTP status=" + std::to_string (response.status);
            if (accept (response, last))
                return true;
        } else {
            last = "transport kind=" + std::to_string (static_cast<int> (result.error_kind ()))
                   + " message=" + (result.error () ? result.error ()->what () : "unknown");
        }
        if (attempts == 1)
            first = last;
        std::this_thread::sleep_until (std::min (deadline, clock::now () + 10ms));
    }
    const auto elapsed =
      std::chrono::duration_cast<std::chrono::milliseconds> (clock::now () - started);
    const auto detail = path + " elapsed_ms=" + std::to_string (elapsed.count ()) + " attempts="
                        + std::to_string (attempts) + " first=[" + first + "] last=[" + last + "]";
    if (last_error)
        *last_error = detail;
    else
        std::cerr << detail << '\n';
    return false;
}

bool wait_for_ready (const zlink::http_client::client_t &client, std::string *last_error = nullptr)
{
    return wait_for_response (
      client, "/ready",
      [] (const auto &response, std::string &last) {
          const nlohmann::json body = nlohmann::json::parse (response.body, nullptr, false);
          const auto readiness =
            body.is_object () && body.contains ("readiness") && body["readiness"].is_string ()
              ? body["readiness"].get<std::string> ()
              : "invalid";
          last += " readiness=" + readiness;
          return accepts_readiness (response.status, readiness);
      },
      last_error);
}

bool wait_for_raw_status (const zlink::http_client::client_t &client,
                          const std::string &path,
                          int status)
{
    return wait_for_response (client, path, [status] (const auto &response, std::string &) {
        return response.status == status;
    });
}

struct source_wait_probe_t
{
    zlink::framework::task_t<void> awaited;
    std::promise<void> entered;
    std::promise<void> finished;
    std::promise<void> started;
    zlink::framework::task_completion_source_t<void> *outside_phase = nullptr;
    std::atomic<bool> blocking_rejected{false};
    std::atomic_int shutting_down_count{0};
    int expected_waiters = 1;
    std::atomic_int entered_count{0};
    std::atomic_int finished_count{0};
    std::atomic_int observer_calls{0};
    std::atomic_int failed_observers{0};
    std::promise<void> *cleanup_entered = nullptr;
    std::shared_future<void> cleanup_release;
    std::atomic_bool cleanup_signalled{false};
};

class source_wait_ready_service_t final : public zlink::framework::hosted_service_t
{
  public:
    explicit source_wait_ready_service_t (source_wait_probe_t &probe) : probe (probe) {}
    zlink::framework::task_t<void> start (zlink::framework::service_provider_t &) override
    {
        probe.started.set_value ();
        co_return;
    }
    void request_stop () noexcept override {}
    void stop () noexcept override {}

  private:
    source_wait_probe_t &probe;
};

struct source_wait_http_handler_t
{
    using request_type = create_game_http_handler_t::request_type;
    using reply_type = int;
    explicit source_wait_http_handler_t (source_wait_probe_t &probe) : probe (probe) {}
    source_wait_probe_t &probe;
    zlink::framework::task_t<reply_type> handle (const request_type &)
    {
        auto pending = wait ();
        if (++probe.entered_count == probe.expected_waiters)
            probe.entered.set_value ();
        return pending;
    }
    static zlink::framework::task_t<void> wait_source (zlink::framework::task_t<void> &source,
                                                       bool &cleanup_finished)
    {
        struct cleanup_t
        {
            bool &finished;
            ~cleanup_t () { finished = true; }
        } cleanup{cleanup_finished};
        co_await source;
    }
    zlink::framework::task_t<reply_type> wait ()
    {
        auto cleanup_finished = std::make_unique<bool> (false);
        try {
            try {
                (void) probe.awaited.result_for (std::chrono::milliseconds (0));
            }
            catch (const zlink::framework::framework_exception_t &error) {
                probe.blocking_rejected =
                  error.kind () == zlink::framework::framework_error_kind_t::invalid_operation;
            }
            if (probe.outside_phase)
                probe.outside_phase->complete (zlink::framework::result_t<void>::success ());
            zlink::framework::detail::observe_task_completion (
              probe.awaited, [this] (const auto &result) {
                  ++probe.observer_calls;
                  if (!result
                      && result.error_kind ()
                           == zlink::framework::framework_error_kind_t::shutting_down)
                      ++probe.failed_observers;
              });
            auto child = wait_source (probe.awaited, *cleanup_finished);
            co_await child;
            if (!*cleanup_finished)
                throw std::logic_error ("source child cleanup did not finish before parent");
            if (++probe.finished_count == probe.expected_waiters)
                probe.finished.set_value ();
            co_return 64;
        }
        catch (const zlink::framework::framework_exception_t &error) {
            if (!*cleanup_finished)
                throw std::logic_error (
                  "cancelled source child cleanup did not finish before parent");
            if (error.kind () == zlink::framework::framework_error_kind_t::shutting_down)
                ++probe.shutting_down_count;
            if (probe.cleanup_entered) {
                if (!probe.cleanup_signalled.exchange (true))
                    probe.cleanup_entered->set_value ();
                probe.cleanup_release.wait ();
            }
            if (++probe.finished_count == probe.expected_waiters)
                probe.finished.set_value ();
            throw;
        }
    }
};

zlink::framework::task_t<void> observe_external_source (zlink::framework::task_t<void> first,
                                                        zlink::framework::task_t<void> second)
{
    co_await first;
    co_await second;
}

bool verify_source_waiter_host_ownership (bool completion_first = false,
                                          bool bounded_cleanup_probe = false)
{
    using namespace zlink::framework;
    using namespace std::chrono_literals;
    completion_owner_t provider_owner;
    task_completion_source_t<void> source;
    task_completion_source_t<void> outside_phase;
    source_wait_probe_t first{.awaited = source.task ()};
    first.outside_phase = &outside_phase;
    first.expected_waiters = 2;
    std::promise<void> cleanup_entered, cleanup_release;
    auto cleanup_started = cleanup_entered.get_future ();
    if (bounded_cleanup_probe) {
        first.cleanup_entered = &cleanup_entered;
        first.cleanup_release = cleanup_release.get_future ().share ();
    }
    source_wait_probe_t second{.awaited = source.task ()};
    auto first_started = first.started.get_future ();
    auto second_started = second.started.get_future ();
    auto first_entered = first.entered.get_future ();
    auto second_entered = second.entered.get_future ();
    auto first_finished = first.finished.get_future ();
    auto second_finished = second.finished.get_future ();
    auto outside = observe_external_source (outside_phase.task (), source.task ());
    auto make_host = [] (source_wait_probe_t &probe) {
        auto app = app_t::create ();
        app.add_zlink_framework ([&] (zlink_framework_options_t &options) {
            options.services ().add_factory<source_wait_probe_t> (
              [&probe] (service_provider_t &) {
                  return std::shared_ptr<source_wait_probe_t> (&probe, [] (auto *) {});
              },
              service_lifetime_t::singleton);
            options.http ()
              .listen ("http://127.0.0.1:0")
              .map_get<source_wait_http_handler_t> ("/wait");
        });
        app.add_hosted_service (std::make_unique<source_wait_ready_service_t> (probe));
        return app;
    };
    auto first_host = make_host (first);
    auto second_host = make_host (second);
    auto drain_entered = std::make_shared<std::promise<void>> ();
    auto drain_started = drain_entered->get_future ();
    auto drain_signalled = std::make_shared<std::atomic_bool> (false);
    second_host.logging ().use_callback_sink (
      [drain_entered, drain_signalled] (const log_record_t &record) {
          if (record.message == "zlink.runtime.host.termination_changed") {
              for (const auto &field : record.fields)
                  if (field.key == "state" && field.value == "draining"
                      && !drain_signalled->exchange (true))
                      drain_entered->set_value ();
          }
      });
    char command[] = "task-source-host";
    char *argv[] = {command};
    int first_exit = -1, second_exit = -1;
    std::atomic_bool first_returned{false};
    std::thread first_thread ([&] {
        first_exit = first_host.run (1, argv);
        first_returned.store (true);
    });
    std::thread second_thread ([&] { second_exit = second_host.run (1, argv); });
    auto bound_endpoint = [] (app_t &app) {
        auto provider = app.advanced ().services ().build_provider ();
        auto &runtime = provider.get_required<framework_runtime_t> ();
        for (const auto &status : runtime.http_listener_statuses ())
            if (!status.bound_url.empty ())
                return status.bound_url;
        return std::string{};
    };
    const bool started = first_started.wait_for (2s) == std::future_status::ready
                         && second_started.wait_for (2s) == std::future_status::ready;
    const auto first_url = started ? bound_endpoint (first_host) : std::string{};
    const auto second_url = bound_endpoint (second_host);
    if (first_url.empty () || second_url.empty ()) {
        source.complete (result_t<void>::success ());
        first_host.stop ();
        second_host.stop ();
        first_thread.join ();
        second_thread.join ();
        return false;
    }
    auto request = [] (const std::string &url) {
        return zlink::http_client::client_t::create (url)
          .timeout (2s)
          .get ("/wait")
          .body (source_wait_http_handler_t::request_type{})
          .submit<source_wait_http_handler_t::reply_type> ();
    };
    auto first_request = std::async (std::launch::async, request, first_url);
    auto another_first_request = std::async (std::launch::async, request, first_url);
    auto second_request = std::async (std::launch::async, request, second_url);
    const bool both_entered = first_entered.wait_for (2s) == std::future_status::ready
                              && second_entered.wait_for (2s) == std::future_status::ready;
    if (completion_first) {
        const bool completed = source.complete (result_t<void>::success ());
        const bool duplicate = source.complete (result_t<void>::success ());
        const bool finished = first_finished.wait_for (1s) == std::future_status::ready
                              && second_finished.wait_for (1s) == std::future_status::ready;
        auto first_shutdown = first_host.shutdown (1s).result ();
        auto second_shutdown = second_host.shutdown (1s).result ();
        first_thread.join ();
        second_thread.join ();
        auto a = first_request.get ();
        auto b = another_first_request.get ();
        auto c = second_request.get ();
        return both_entered && completed && !duplicate && finished && a && b && c
               && a.value ().body == 64 && b.value ().body == 64 && c.value ().body == 64
               && first.shutting_down_count == 0 && second.shutting_down_count == 0
               && first.finished_count == 2 && second.finished_count == 1
               && first.observer_calls == 2 && first.failed_observers == 0
               && second.observer_calls == 1 && second.failed_observers == 0 && first_shutdown
               && second_shutdown && outside.result () && first_exit == 0 && second_exit == 0;
    }
    auto stop_task = first_host.shutdown (1ms);
    bool teardown_waited_for_cleanup = false;
    if (bounded_cleanup_probe) {
        // Host shutdown §14 observes accepted cleanup before returning ForceStopped.
        const bool entered = cleanup_started.wait_for (1s) == std::future_status::ready;
        const auto terminal = entered ? stop_task.result_for (100ms) : std::nullopt;
        teardown_waited_for_cleanup = entered && !terminal && !first_returned.load ();
        cleanup_release.set_value ();
    }
    auto stopped = stop_task.result ();
    const bool expected_terminal =
      stopped
      && (!bounded_cleanup_probe
          || stopped.value ()
               == termination_result_t{termination_outcome_t::force_stopped,
                                       termination_reason_t::deadline_exceeded});
    const bool first_cancelled = first_finished.wait_for (1s) == std::future_status::ready
                                 && first.shutting_down_count == first.expected_waiters
                                 && first.finished_count == first.expected_waiters;
    const bool others_pending = second_finished.wait_for (0ms) == std::future_status::timeout
                                && !source.task ().result_for (0ms) && !outside.result_for (0ms);
    auto normal_shutdown_task = second_host.shutdown (1s);
    const bool normal_waited = drain_started.wait_for (1s) == std::future_status::ready
                               && !normal_shutdown_task.result_for (0ms);
    bool completed = source.complete (result_t<void>::success ());
    bool duplicate = source.complete (result_t<void>::success ());
    auto normal_shutdown = normal_shutdown_task.result ();
    first_thread.join ();
    second_thread.join ();
    auto first_response = first_request.get ();
    auto another_first_response = another_first_request.get ();
    auto second_response = second_request.get ();
    return (!bounded_cleanup_probe || teardown_waited_for_cleanup) && both_entered
           && expected_terminal && first_cancelled && normal_waited && others_pending && completed
           && !duplicate && outside.result () && source.task ().result () && !first_response
           && !another_first_response && first.observer_calls == 2 && first.failed_observers == 2
           && second.observer_calls == 1 && second.failed_observers == 0
           && second.finished_count == 1 && second.shutting_down_count == 0 && second_response
           && second_response.value ().body == 64 && first.blocking_rejected
           && second.blocking_rejected && normal_shutdown
           && normal_shutdown.value ().outcome == termination_outcome_t::stopped && first_exit == 0
           && second_exit == 0;
}

} // namespace

int verify_completion_dispatcher_hosts ()
{
    using namespace zlink::framework;
    class ready_service_t final : public hosted_service_t
    {
      public:
        std::promise<std::weak_ptr<detail::completion_dispatcher_t>> started;
        task_t<void> start (service_provider_t &) override
        {
            started.set_value (detail::observe_completion_dispatcher ());
            co_return;
        }
        void stop () noexcept override {}
    };
    auto run_host = [] (app_t &host) {
        return std::async (std::launch::async, [&host] { return host.run (0, nullptr); });
    };
    auto first = app_t::create ();
    auto second = app_t::create ();
    auto first_service = std::make_unique<ready_service_t> ();
    auto second_service = std::make_unique<ready_service_t> ();
    auto first_ready = first_service->started.get_future ();
    auto second_ready = second_service->started.get_future ();
    first.add_hosted_service (std::move (first_service));
    second.add_hosted_service (std::move (second_service));
    auto first_run = run_host (first);
    auto second_run = run_host (second);
    auto first_dispatcher = first_ready.get ();
    auto second_dispatcher = second_ready.get ();
    const bool same = !first_dispatcher.owner_before (second_dispatcher)
                      && !second_dispatcher.owner_before (first_dispatcher);
    first.shutdown ().result ().value ();
    const auto first_exit = first_run.get ();
    task_completion_source_t<int> source;
    auto pending = source.task ();
    std::promise<int> completed;
    auto completion = completed.get_future ();
    detail::observe_task_completion (
      pending, [&] (const auto &value) { completed.set_value (value.value ()); });
    source.complete (result_t<int>::success (1867));
    const bool independent = completion.get () == 1867 && !second_dispatcher.expired ();
    second.shutdown ().result ().value ();
    const auto second_exit = second_run.get ();
    const bool joined = first_dispatcher.expired () && second_dispatcher.expired ()
                        && detail::completion_dispatcher_worker_count () == 0;

    auto restarted = app_t::create ();
    auto next_service = std::make_unique<ready_service_t> ();
    auto next_ready = next_service->started.get_future ();
    restarted.add_hosted_service (std::move (next_service));
    auto next_run = run_host (restarted);
    auto next_dispatcher = next_ready.get ();
    const bool recreated = !next_dispatcher.expired ()
                           && (next_dispatcher.owner_before (first_dispatcher)
                               || first_dispatcher.owner_before (next_dispatcher));
    restarted.shutdown ().result ().value ();
    const auto next_exit = next_run.get ();
    std::cout << "dispatcher-hosts shared=" << same << " independent=" << independent
              << " joined=" << joined << " recreated=" << recreated << std::endl;
    return same && independent && joined && recreated && next_dispatcher.expired ()
               && first_exit == 0 && second_exit == 0 && next_exit == 0
             ? 0
             : 1;
}

namespace
{
struct telemetry_http_state_t
{
    zlink::framework::task_completion_source_t<void> deadline;
    std::promise<void> ready, deadline_entered;
};
class telemetry_ready_service_t final : public zlink::framework::hosted_service_t
{
  public:
    explicit telemetry_ready_service_t (std::shared_ptr<telemetry_http_state_t> state) :
        state (std::move (state))
    {
    }
    zlink::framework::task_t<void> start (zlink::framework::service_provider_t &) override
    {
        state->ready.set_value ();
        co_return;
    }
    void stop () noexcept override {}

  private:
    std::shared_ptr<telemetry_http_state_t> state;
};
struct telemetry_http_handler_t
{
    zlink::framework::http_response_t handle (const zlink::framework::http_request_t &)
    {
        zlink::framework::http_response_t response;
        response.status = 200;
        response.body = "telemetry-progress";
        return response;
    }
};
struct telemetry_deadline_handler_t
{
    using request_type = int;
    using reply_type = int;
    telemetry_http_state_t &state;
    explicit telemetry_deadline_handler_t (telemetry_http_state_t &state) : state (state) {}
    zlink::framework::task_t<int> handle (const int &)
    {
        state.deadline_entered.set_value ();
        co_await state.deadline.task ();
        co_return 2758;
    }
};

int verify_telemetry_host_progress ()
{
    using namespace zlink::framework;
    using namespace std::chrono_literals;
    struct provider_state_t
    {
        std::mutex mutex;
        std::condition_variable changed;
        bool entered = false, release = false, finished = false, submitted = false;
        std::vector<log_field_t> frozen;
        std::vector<std::string> delivered;
    };
    auto provider = std::make_shared<provider_state_t> ();
    auto first_state = std::make_shared<telemetry_http_state_t> ();
    auto second_state = std::make_shared<telemetry_http_state_t> ();
    auto first_ready = first_state->ready.get_future ();
    auto second_ready = second_state->ready.get_future ();
    auto deadline_entered = first_state->deadline_entered.get_future ();
    dispatch_options_t *first_dispatch = nullptr, *second_dispatch = nullptr;
    auto make_host = [&] (const auto &state, dispatch_options_t *&dispatch, bool server,
                          const std::string &channel_endpoint) {
        auto app = std::make_unique<app_t> (app_t::create ());
        app->logging ().disable_record_capture ().use_provider (
          "telemetry-host-progress", [provider, server] (const log_record_t &record) {
              bool telemetry = false;
              std::string id;
              for (const auto &field : record.fields) {
                  if (field.key == "event_id" && field.value == "zlink.message_flow")
                      telemetry = true;
                  if (field.key == "corr")
                      id = field.value;
              }
              if (!telemetry)
                  return;
              std::unique_lock lock (provider->mutex);
              if (!provider->entered && id == "inflight-host-A") {
                  provider->entered = true;
                  provider->changed.notify_all ();
                  provider->changed.wait (lock, [&] { return provider->release; });
                  provider->frozen = record.fields;
                  provider->finished = true;
              }
              if (provider->entered)
                  provider->delivered.push_back ((server ? "A:" : "B:") + id);
              provider->changed.notify_all ();
          });
        app->add_zlink_framework ([&] (zlink_framework_options_t &options) {
            dispatch = &options.configure_dispatch ();
            dispatch->message_flow (message_flow_log_mode_t::normal);
            options.http ()
              .listen ("http://127.0.0.1:0")
              .map_get<telemetry_http_handler_t> ("/probe");
            if (server) {
                options.services ().add_factory<telemetry_http_state_t> (
                  [state] (service_provider_t &) { return state; }, service_lifetime_t::singleton);
                options.add_client_server_channel ("telemetry-deadline")
                  .server ()
                  .set_bind_host ("127.0.0.1")
                  .listen (0)
                  .add_request_handler<telemetry_deadline_handler_t, int, int> ();
            } else {
                options.add_client_server_channel ("telemetry-deadline")
                  .client ()
                  .connect (channel_endpoint);
            }
        });
        app->add_hosted_service (std::make_unique<telemetry_ready_service_t> (state));
        return app;
    };
    auto first = make_host (first_state, first_dispatch, true, {});
    std::unique_ptr<app_t> second;
    std::future<int> first_run, second_run;
    std::thread emitter;
    struct cleanup_t
    {
        std::unique_ptr<app_t> &first, &second;
        std::thread &emitter;
        std::shared_ptr<provider_state_t> provider;
        std::shared_ptr<telemetry_http_state_t> state;
        ~cleanup_t ()
        {
            {
                std::lock_guard lock (provider->mutex);
                provider->release = true;
                provider->changed.notify_all ();
            }
            if (emitter.joinable ())
                emitter.join ();
            state->deadline.complete (result_t<void>::success ());
            if (first)
                first->stop ();
            if (second)
                second->stop ();
        }
    } cleanup{first, second, emitter, provider, first_state};
    first_run = std::async (std::launch::async, [&] { return first->run (0, nullptr); });
    const bool first_started = first_ready.wait_for (2s) == std::future_status::ready;
    std::string channel_endpoint;
    if (first_started) {
        auto services = first->advanced ().services ().build_provider ();
        channel_endpoint = services.get_required<framework_runtime_t> ()
                             .listener_status (listener_kind_t::client_server, "telemetry-deadline")
                             .endpoint;
    }
    second = make_host (second_state, second_dispatch, false, channel_endpoint);
    second_run = std::async (std::launch::async, [&] { return second->run (0, nullptr); });
    const bool ready = first_started && second_ready.wait_for (2s) == std::future_status::ready;
    auto endpoint = [] (app_t &app) {
        auto services = app.advanced ().services ().build_provider ();
        for (const auto &status :
             services.get_required<framework_runtime_t> ().http_listener_statuses ())
            if (!status.bound_url.empty ())
                return status.bound_url;
        return std::string{};
    };
    const auto first_url = ready ? endpoint (*first) : std::string{};
    const auto second_url = ready ? endpoint (*second) : std::string{};
    auto emit = [] (const dispatch_options_t &options, const char *id) {
        detail::message_flow_tracer_t (options).trace (
          message_flow_event_t{.outcome = message_flow_outcome_t::received,
                               .surface = dispatch_error_surface_t::channel,
                               .message_kind = dispatch_message_kind_t::request,
                               .packet_name = std::string ("owned-before-host-destruction"),
                               .correlation_id = std::string (id)});
    };
    if (ready)
        emitter = std::thread ([&] {
            emit (*first_dispatch, "inflight-host-A");
            std::lock_guard lock (provider->mutex);
            provider->submitted = true;
            provider->changed.notify_all ();
        });
    bool entered, nonblocking;
    {
        std::unique_lock lock (provider->mutex);
        entered = provider->changed.wait_for (lock, 2s, [&] { return provider->entered; });
        nonblocking = provider->changed.wait_for (lock, 2s, [&] { return provider->submitted; });
        if (!entered || !nonblocking) {
            provider->release = true;
            provider->changed.notify_all ();
        }
    }
    if (emitter.joinable ())
        emitter.join ();
    if (ready) {
        emit (*first_dispatch, "queued-host-A");
        emit (*second_dispatch, "queued-host-B");
    }
    auto request = [] (const std::string &url, const char *path) {
        return zlink::http_client::client_t::create (url).timeout (2s).get (path).submit_raw ();
    };
    bool request_ok = false, deadline_ok = false, completion_ok = false, status_ok = false;
    if (ready && !first_url.empty () && !second_url.empty ()) {
        auto result = request (first_url, "/probe");
        request_ok =
          result && result.value ().status == 200 && result.value ().body == "telemetry-progress";
        auto deadline = std::async (std::launch::async, [&] {
            return second->advanced ()
              .zlink ()
              .request_client ("telemetry-deadline")
              .request (1)
              .timeout (1s)
              .async<int> ()
              .result ();
        });
        const bool accepted = deadline_entered.wait_for (2s) == std::future_status::ready;
        const bool terminal = deadline.wait_for (3s) == std::future_status::ready;
        if (terminal) {
            auto result = deadline.get ();
            deadline_ok = accepted && !result
                          && result.error_kind () == framework_error_kind_t::deadline_exceeded;
            std::cout << "telemetry_deadline accepted=" << accepted << " terminal=" << terminal
                      << " success=" << bool (result)
                      << " error_kind=" << (result ? -1 : int (result.error_kind ())) << std::endl;
        }
        first_state->deadline.complete (result_t<void>::success ());
        if (!terminal) {
            {
                std::lock_guard lock (provider->mutex);
                provider->release = true;
                provider->changed.notify_all ();
            }
            deadline.get ();
        }
        task_completion_source_t<int> source;
        auto completion = std::make_shared<std::promise<int>> ();
        auto completed = completion->get_future ();
        auto pending = source.task ();
        detail::observe_task_completion (
          pending, [completion] (const auto &value) { completion->set_value (value.value ()); });
        source.complete (result_t<int>::success (2758));
        completion_ok =
          completed.wait_for (2s) == std::future_status::ready && completed.get () == 2758;
        auto status = std::make_shared<std::promise<framework_runtime_state_t>> ();
        auto status_once = std::make_shared<std::atomic_bool> (false);
        auto observed = status->get_future ();
        auto services = first->advanced ().services ().build_provider ();
        auto observation = services.get_required<framework_runtime_t> ().observe (
          1, [status, status_once] (const observed_status_t<framework_runtime_status_t> &value) {
              if (!status_once->exchange (true))
                  status->set_value (value.status.state);
          });
        status_ok = observed.wait_for (1s) == std::future_status::ready
                    && observed.get () == framework_runtime_state_t::serving
                    && !endpoint (*first).empty () && !endpoint (*second).empty ();
        if (!status_ok) {
            std::lock_guard lock (provider->mutex);
            provider->release = true;
            provider->changed.notify_all ();
        }
        observation->close ();
    }
    auto shutdown = std::async (std::launch::async, [&] { return first->shutdown (1s).result (); });
    const bool stopped_before_release = shutdown.wait_for (2s) == std::future_status::ready;
    bool normal = false, destroyed_before_release = false;
    if (stopped_before_release) {
        auto result = shutdown.get ();
        normal = result && result.value ().outcome == termination_outcome_t::stopped;
        normal = first_run.get () == 0 && normal;
        first.reset ();
        destroyed_before_release = true;
    }
    {
        std::lock_guard lock (provider->mutex);
        provider->release = true;
        provider->changed.notify_all ();
    }
    if (!stopped_before_release) {
        shutdown.get ();
        first_run.get ();
        first.reset ();
    }
    bool frozen_ok, records_ok;
    {
        std::unique_lock lock (provider->mutex);
        const auto &records = provider->delivered;
        const std::array expected{"A:inflight-host-A", "A:queued-host-A", "B:queued-host-B"};
        const auto count = [&] (const char *id) {
            return std::count (records.begin (), records.end (), id);
        };
        const bool delivered = provider->changed.wait_for (lock, 2s, [&] {
            return std::ranges::all_of (expected, [&] (const char *id) { return count (id) > 0; });
        });
        frozen_ok = provider->finished;
        bool packet = false, corr = false;
        for (const auto &field : provider->frozen) {
            packet =
              packet || (field.key == "packet" && field.value == "owned-before-host-destruction");
            corr = corr || (field.key == "corr" && field.value == "inflight-host-A");
        }
        frozen_ok = frozen_ok && packet && corr;
        const auto inflight = std::find (records.begin (), records.end (), expected[0]);
        const auto queued_a = std::find (records.begin (), records.end (), expected[1]);
        const auto queued_b = std::find (records.begin (), records.end (), expected[2]);
        records_ok = delivered && inflight < queued_a && queued_a < queued_b
                     && std::all_of (expected.begin (), expected.end (), [&] (const auto &id) {
                            return std::count (records.begin (), records.end (), id) == 1;
                        });
        if (!records_ok)
            for (const auto &id : provider->delivered)
                std::cout << "delivered=" << id << std::endl;
    }
    auto surviving = request (second_url, "/probe");
    const bool second_ok = surviving && surviving.value ().status == 200;
    second->shutdown (1s).result ();
    const auto second_exit = second_run.get ();
    const bool passed = ready && entered && nonblocking && request_ok && deadline_ok
                        && completion_ok && status_ok && stopped_before_release && normal
                        && destroyed_before_release && frozen_ok && records_ok && second_ok
                        && second_exit == 0;
    std::cout << "telemetry_host_progress ready=" << ready << " entered=" << entered
              << " nonblocking=" << nonblocking << " request=" << request_ok
              << " deadline=" << deadline_ok << " completion=" << completion_ok
              << " status=" << status_ok << " shutdown=" << stopped_before_release
              << " normal=" << normal << " destroyed=" << destroyed_before_release
              << " frozen=" << frozen_ok << " records=" << records_ok
              << " surviving_host=" << second_ok << " passed=" << passed << std::endl;
    return passed ? 0 : 85;
}

int verify_bounded_shutdown_teardown ()
{
    using namespace zlink::framework;
    using namespace std::chrono_literals;
    constexpr auto shutdown_deadline = 100ms;
    auto states = std::make_shared<test::telemetry_observations_t<std::string>> ();
    auto app = app_t::create ();
    app.add_zlink_framework ([] (zlink_framework_options_t &options) {
        options.configure_dispatch ().message_flow (message_flow_log_mode_t::normal);
    });
    app.logging ().use_callback_sink ([states] (const log_record_t &record) {
        if (record.message == "zlink.runtime.host.termination_changed")
            for (const auto &field : record.fields)
                if (field.key == "state")
                    states->record (field.value);
    });
    auto blocking_service = std::make_unique<blocking_stop_service_t> ();
    auto *service = blocking_service.get ();
    app.add_hosted_service (std::move (blocking_service));
    int exit_code = -1;
    std::thread host ([&] { exit_code = app.run (0, nullptr); });
    if (!service->wait_started (1s)) {
        service->release_stop ();
        app.stop ();
        host.join ();
        std::cerr << "bounded shutdown host did not start\n";
        return 70;
    }

    auto shutdown = app.shutdown (shutdown_deadline);
    const bool stop_entered = service->wait_stop_entered (1s);
    const bool pending_until_cleanup = !shutdown.result_for (shutdown_deadline);
    service->release_stop ();
    const auto &terminal = shutdown.result ();
    host.join ();
    test::acknowledge_delivery (std::chrono::steady_clock::now () + 2s);

    const auto recorded_states = states->snapshot ();
    const bool deadline_exceeded =
      terminal && terminal.value ().outcome == termination_outcome_t::force_stopped
      && terminal.value ().reason == termination_reason_t::deadline_exceeded;
    const bool passed =
      stop_entered && pending_until_cleanup && deadline_exceeded && exit_code == 0
      && recorded_states == std::vector<std::string>{"draining", "force_stopping"};
    std::cout << "bounded shutdown teardown: stop_entered=" << stop_entered
              << " pending_until_cleanup=" << pending_until_cleanup
              << " force_stopped/deadline_exceeded=" << deadline_exceeded
              << " host_exit=" << exit_code << " states:";
    for (const auto &state : recorded_states)
        std::cout << ' ' << state;
    std::cout << " passed=" << passed << '\n';
    return passed ? 0 : 71;
}

} // namespace

int verify_no_provider_host (bool empty_setters)
{
    using namespace zlink::framework;
    using namespace std::chrono_literals;
    unsigned builds = 0;
    bool empty_sinks = true;
    dispatch_options_t empty;
    if (empty_setters) {
        detail::dispatch_options_access_t::set_logger (empty, std::nullopt);
        detail::dispatch_options_access_t::set_observer_for_tests (empty, {});
        detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (empty, {});
        empty_sinks = !detail::dispatch_options_access_t::has_observer (empty)
                      && !detail::dispatch_options_access_t::has_dispatch_error_observer (empty);
        empty.message_flow (message_flow_log_mode_t::normal);
        detail::message_flow_tracer_t (empty).trace (message_flow_outcome_t::received, [&] {
            ++builds;
            return message_flow_event_t{};
        });
    }
    auto app = app_t::create ();
    auto state = std::make_shared<telemetry_http_state_t> ();
    auto ready = state->ready.get_future ();
    dispatch_options_t *dispatch = nullptr;
    app.add_zlink_framework ([&] (zlink_framework_options_t &options) {
        dispatch = &options.configure_dispatch ();
        dispatch->message_flow (message_flow_log_mode_t::normal);
        options.http ().listen ("http://127.0.0.1:0").map_get<telemetry_http_handler_t> ("/probe");
    });
    app.add_hosted_service (std::make_unique<telemetry_ready_service_t> (state));
    auto running = std::async (std::launch::async, [&] { return app.run (0, nullptr); });
    const bool started = ready.wait_for (2s) == std::future_status::ready;
    if (started) {
        detail::message_flow_tracer_t (*dispatch).trace (message_flow_outcome_t::received, [&] {
            ++builds;
            return message_flow_event_t{};
        });
    }
    auto shutdown = app.shutdown (1s).result ();
    const auto exit = running.get ();
    const bool passed = started && empty_sinks && builds == 0 && shutdown
                        && shutdown.value ().outcome == termination_outcome_t::stopped && exit == 0;
    std::cout << "no_provider_host empty_setters=" << empty_setters << " started=" << started
              << " empty_sinks=" << empty_sinks << " builders=" << builds
              << " shutdown=" << bool (shutdown) << " exit=" << exit << " passed=" << passed
              << std::endl;
    return passed ? 0 : 86;
}

int main (int test_argc, char **test_argv)
{
    if (test_argc == 2 && std::string (test_argv[1]) == "--bounded-shutdown-teardown")
        return verify_bounded_shutdown_teardown ();
    if (test_argc == 2 && std::string (test_argv[1]) == "--no-provider-host")
        return verify_no_provider_host (false);
    if (test_argc == 2 && std::string (test_argv[1]) == "--empty-provider-owner")
        return verify_no_provider_host (true);
    if (test_argc == 2 && std::string (test_argv[1]) == "--telemetry-host-progress")
        return verify_telemetry_host_progress ();
    if (test_argc == 1)
        if (const auto result = verify_telemetry_host_progress (); result != 0)
            return result;
    if (test_argc == 2 && std::string (test_argv[1]) == "--dispatcher-hosts")
        return verify_completion_dispatcher_hosts ();
#ifdef _WIN32
    if (test_argc == 2 && std::string (test_argv[1]) == "--windows-break-shutdown") {
        auto signal_app = zlink::framework::app_t::create ();
        auto signal_service = std::make_unique<blocking_stop_service_t> ();
        auto *signal_service_ptr = signal_service.get ();
        signal_service_ptr->release_stop ();
        signal_app.add_hosted_service (std::move (signal_service));
        int signal_exit_code = -1;
        std::thread signal_thread ([&] { signal_exit_code = signal_app.run (1, test_argv); });
        if (!signal_service_ptr->wait_started (std::chrono::seconds (1))) {
            signal_app.stop ();
            signal_thread.join ();
            return 79;
        }
        std::raise (SIGBREAK);
        const bool drained = signal_service_ptr->wait_stop_entered (std::chrono::seconds (1));
        if (!drained)
            signal_app.stop ();
        signal_thread.join ();
        return drained && signal_exit_code == 0 ? 0 : 80;
    }
#endif
    if (test_argc == 2 && std::string (test_argv[1]) == "--bounded-source-cleanup-repro")
        return verify_source_waiter_host_ownership (false, true) ? 0 : 78;
    failure_trace_t trace;
    trace.phase = "HTTP listener statuses";
    if (!verify_http_listener_statuses ())
        return 72;
    bool duplicate_route_rejected = false;
    try {
        auto duplicate_app = zlink::framework::app_t::create ();
        duplicate_app.add_zlink_framework (
          [] (zlink::framework::zlink_framework_options_t &options) {
              options.http ()
                .listen ("http://127.0.0.1:18081")
                .map_get<create_game_http_handler_t> ("/duplicate")
                .map_get<create_game_http_handler_t> ("/duplicate");
          });
    }
    catch (const zlink::framework::framework_exception_t &ex) {
        duplicate_route_rejected =
          ex.kind () == zlink::framework::framework_error_kind_t::protocol_error;
    }
    if (!duplicate_route_rejected) {
        return 31;
    }

    bool system_route_conflict_rejected = false;
    try {
        auto conflict_app = zlink::framework::app_t::create ();
        conflict_app.add_zlink_framework (
          [] (zlink::framework::zlink_framework_options_t &options) {
              options.http ()
                .listen ("http://127.0.0.1:18082")
                .map_readiness ("/ready")
                .map_get<create_game_http_handler_t> ("/ready");
          });
    }
    catch (const zlink::framework::framework_exception_t &ex) {
        system_route_conflict_rejected =
          ex.kind () == zlink::framework::framework_error_kind_t::protocol_error;
    }
    if (!system_route_conflict_rejected) {
        return 32;
    }

    bool duplicate_system_route_rejected = false;
    try {
        auto duplicate_system_app = zlink::framework::app_t::create ();
        duplicate_system_app.add_zlink_framework (
          [] (zlink::framework::zlink_framework_options_t &options) {
              options.http ()
                .listen ("http://127.0.0.1:18083")
                .map_health ("/status")
                .map_readiness ("/status");
          });
    }
    catch (const zlink::framework::framework_exception_t &ex) {
        duplicate_system_route_rejected =
          ex.kind () == zlink::framework::framework_error_kind_t::protocol_error;
    }
    if (!duplicate_system_route_rejected) {
        return 37;
    }

    {
        auto diagnostics_app = zlink::framework::app_t::create ();
        auto async_update = diagnostics_app.set_message_flow_mode_async (
          zlink::framework::message_flow_log_mode_t::normal);
        async_update.result ().value ();
        if (diagnostics_app.message_flow_mode ()
            != zlink::framework::message_flow_log_mode_t::normal) {
            return 138;
        }
        diagnostics_app.set_message_flow_mode (zlink::framework::message_flow_log_mode_t::detailed);
        if (diagnostics_app.message_flow_mode ()
            != zlink::framework::message_flow_log_mode_t::detailed) {
            return 139;
        }
    }

    const app_host_test_temp_directory_t app_host_temp_directory;
    auto app = zlink::framework::app_t::create ();
    const auto config_path = app_host_temp_directory.path () / "zlink_cpp_framework_app.json";
    {
        std::ofstream config (config_path);
        config
          << R"({"node":"json-node","server":{"endpoint":"tcp://json:7100","queue":42,"enabled":true}})";
    }
#ifdef _WIN32
    _putenv_s ("ZLINK_REGION", "local");
    _putenv_s ("ZLINK_server__queue", "64");
#else
    setenv ("ZLINK_REGION", "local", 1);
    setenv ("ZLINK_server__queue", "64", 1);
#endif

    app.config ()
      .use_environment ("development")
      .load_json (config_path.string ())
      .load_env ("ZLINK_");
    auto default_environment_config = zlink::framework::config_builder_t{};
    if (default_environment_config.environment () != "production"
        || !default_environment_config.is_environment ("Production")) {
        return 41;
    }
    auto optional_config = zlink::framework::config_builder_t{};
    optional_config.load_json ("missing.optional.appsettings.json",
                               zlink::framework::optional_t::yes);
    bool missing_required_json_rejected = false;
    try {
        auto required_config = zlink::framework::config_builder_t{};
        required_config.load_json ("missing.required.appsettings.json");
    }
    catch (const zlink::framework::framework_exception_t &ex) {
        missing_required_json_rejected =
          ex.kind () == zlink::framework::framework_error_kind_t::protocol_error;
    }
    if (!missing_required_json_rejected) {
        return 40;
    }
    const auto log_path = app_host_temp_directory.path () / "zlink_cpp_framework_app.log";
    const auto rotating_log_path =
      app_host_temp_directory.path () / "zlink_cpp_framework_app_rotating.log";
    std::error_code log_cleanup_error;
    std::filesystem::remove (log_path, log_cleanup_error);
    if (log_cleanup_error) {
        return 63;
    }
    {
        std::ofstream existing_rotating_log (rotating_log_path);
        existing_rotating_log << "old";
    }
    auto observed_logs = std::make_shared<observed_logs_t> ();
    app.logging ()
      .use_console ()
      .use_file (log_path.string ())
      .use_rotating_file (rotating_log_path.string (), {.max_file_size = 1, .max_files = 2})
      .use_callback_sink ([observed_logs] (const zlink::framework::log_record_t &record) {
          if (record.category == "app-host-test" || record.category == "app-default-logger") {
              {
                  const std::lock_guard lock (observed_logs->mutex);
                  observed_logs->records.push_back (record);
              }
              observed_logs->changed.notify_all ();
          }
      })
      .use_async ({.queue_capacity = 128})
      .use_backend (zlink::framework::logging_backend_t::structured)
      .set_min_level (zlink::framework::log_level_t::debug);
    auto logger = app.logging ().factory ().create ("app-host-test");
    logger.debug ("startup", {{"node", "alpha"}});
    logger.trace ("filtered");

    if (!app.logging ().console_enabled () || app.logging ().level () != "debug") {
        return 6;
    }
    std::vector<zlink::framework::log_record_t> observed_log_snapshot;
    {
        std::unique_lock lock (observed_logs->mutex);
        if (!observed_logs->changed.wait_for (lock, std::chrono::seconds (2), [&] {
                return std::any_of (observed_logs->records.begin (), observed_logs->records.end (),
                                    [] (const auto &record) {
                                        return record.category == "app-host-test"
                                               && record.message == "startup";
                                    });
            })) {
            return 7;
        }
        observed_log_snapshot = observed_logs->records;
    }
    const auto app_host_log = std::find_if (
      observed_log_snapshot.begin (), observed_log_snapshot.end (), [] (const auto &record) {
          return record.category == "app-host-test" && record.message == "startup";
      });
    if (!app.logging ().async_enabled ()
        || app.logging ().backend () != zlink::framework::logging_backend_t::structured
        || app.logging ().file_paths ().empty () || app_host_log == observed_log_snapshot.end ()
        || app_host_log->fields.empty () || app_host_log->fields.front ().key != "node"
        || app.logging ().captured_records ().empty ()) {
        return 7;
    }
    {
        std::ifstream log_file (log_path);
        std::string line;
        std::getline (log_file, line);
        if (line.find ("startup") == std::string::npos
            || line.find ("node=alpha") == std::string::npos) {
            return 11;
        }
    }
    if (!std::filesystem::exists (rotating_log_path.string () + ".1")) {
        return 38;
    }
    if (!std::filesystem::exists (rotating_log_path)
        || std::filesystem::file_size (rotating_log_path) == 0) {
        return 40;
    }

    bool zlink_configured = false;
    correlation_middleware_t::before_count = 0;
    correlation_middleware_t::after_count = 0;
    const auto http_endpoint = endpoint_with_port (ZLINK_FRAMEWORK_HTTP_TEST_HTTP_ENDPOINT, 0);
    const auto https_invalid_endpoint =
      endpoint_with_port (ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_INVALID_ENDPOINT, 0);
    const auto https_endpoint = endpoint_with_port (ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_ENDPOINT, 0);
    (void) app.advanced ().zlink ();
    zlink_configured = true;
    app.health ()
      .add_zlink_runtime_check ()
      .add_channel_check ("games.channel")
      .add_hosted_service_check ("http.host");
    app.add_zlink_framework ([&] (zlink::framework::zlink_framework_options_t &options) {
        options.add_location_store (
          std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ());
        options.services ().add_singleton<http_name_prefix_t> ();
        options.services ().add_singleton<auth_policy_t> ();
        options.services ().add_scoped<scoped_http_counter_t> ();
        options.services ().add_scoped<auth_middleware_t, auth_policy_t> ();
        options.http ()
          .configure_server ([] (zlink::framework::http_server_options_builder_t &server) {
              server.set_max_connections (64)
                .set_max_request_body_size (1024 * 1024)
                .set_max_header_size (64 * 1024)
                .set_request_headers_timeout (std::chrono::milliseconds (5000))
                .set_request_body_timeout (std::chrono::milliseconds (5000))
                .set_write_timeout (std::chrono::milliseconds (5000))
                .set_keep_alive_timeout (std::chrono::milliseconds (5000))
                .set_graceful_shutdown_timeout (std::chrono::milliseconds (5000))
                .set_max_keep_alive_requests (100);
          })
          .listen (http_endpoint)
          .map_health ("/health")
          .map_readiness ("/ready")
          .map_liveness ("/live")
          .map_post<create_game_http_handler_t> ("/games")
          .map_post<nested_app_http_handler_t> ("/nested-app")
          .map_get<create_game_http_handler_t> ("/games/{id}")
          .map_put<create_game_http_handler_t> ("/games/{id}")
          .map_delete<create_game_http_handler_t> ("/games/{id}")
          .map_get<number_http_handler_t> ("/numbers/{id}")
          .map_put<json_http_handler_t> ("/json/{id}")
          .map_get<response_game_http_handler_t> ("/response-games/{id}")
          .map_get<response_context_http_handler_t> ("/response-context-games/{id}")
          .map_get<request_task_http_handler_t> ("/request-task-games/{id}")
          .map_get<failing_http_handler_t> ("/failed")
          .map_get<async_failing_http_handler_t> ("/failed-async")
          .map_get<failing_http_handler_t> ("/denied")
          .map_post<raw_echo_http_handler_t> ("/raw/{id}")
          .map_post<raw_async_http_handler_t> ("/raw-async/{id}")
          .map_get<create_game_http_handler_t> ("/secure-games/{id}")
          .map_post<async_game_http_handler_t> ("/async-games")
          .map_post<injected_game_http_handler_t> ("/injected-games")
          .use<correlation_middleware_t> ()
          .use<request_state_middleware_t> ()
          .use<auth_middleware_t> ();
    });

    const char *argv_raw[] = {"app", "--node=alpha", "--server.endpoint=tcp://cli:7100",
                              "--dry-run"};
    auto **argv = const_cast<char **> (argv_raw);
    int exit_code = -1;
    std::thread app_thread ([&] { exit_code = app.run (4, argv); });
    trace.phase = "main app HTTP listener status";
    const auto http_status = wait_for_http_listener (app, http_endpoint);
    if (!http_status) {
        app.stop ();
        app_thread.join ();
        return 13;
    }
    const auto http_bound_url = http_status->bound_url;
    auto http_client = make_app_host_test_client (http_bound_url);
    std::string readiness_error;
    trace.phase = "main app readiness";
    if (!wait_for_ready (http_client, &readiness_error)) {
        std::cerr << "main HTTP app did not become ready at " << http_bound_url << ": "
                  << readiness_error << '\n';
        app.stop ();
        app_thread.join ();
        return 13;
    }

    trace.phase = "main app http requests";
    const auto post_result = http_client.post ("/games")
                               .header ("X-Correlation-Id", "corr-post")
                               .body (create_game_http_handler_t::request_type{.name = "post"})
                               .submit<create_game_http_handler_t::reply_type> ();
    const auto nested_result = http_client.post ("/nested-app")
                                 .body (create_game_http_handler_t::request_type{.name = "app"})
                                 .submit<create_game_http_handler_t::reply_type> ();
    const auto post_after_nested_result =
      http_client.post ("/games")
        .body (create_game_http_handler_t::request_type{.name = "after-nested"})
        .submit<create_game_http_handler_t::reply_type> ();
    const auto get_result = http_client.get ("/games/1?filter=active")
                              .body (create_game_http_handler_t::request_type{})
                              .submit<create_game_http_handler_t::reply_type> ();
    const auto number_get_result =
      http_client.get ("/numbers/41?page=2").submit<number_http_handler_t::reply_type> ();
    const auto number_route_query_collision_result =
      http_client.get ("/numbers/51?id=99&page=3")
        .body (number_http_handler_t::request_type{.id = 12, .page = 4})
        .submit<number_http_handler_t::reply_type> ();
    const auto non_dto_binding_result =
      http_client.put ("/json/route-id?id=query-id&query=query-value")
        .body (nlohmann::json{{"bodyOnly", "body"}, {"id", "body-id"}, {"query", "body-query"}})
        .submit_raw ();
    const auto response_object_result =
      http_client.get ("/response-games/9?filter=direct&name=object")
        .body (create_game_http_handler_t::request_type{})
        .submit<create_game_http_handler_t::reply_type> ();
    const auto response_context_result =
      http_client.get ("/response-context-games/10?filter=context&name=object")
        .body (create_game_http_handler_t::request_type{})
        .submit<create_game_http_handler_t::reply_type> ();
    const auto request_task_result =
      http_client.get ("/request-task-games/13?filter=request&name=task")
        .body (create_game_http_handler_t::request_type{})
        .submit<create_game_http_handler_t::reply_type> ();
    const auto failed_route = http_client.get ("/failed").submit_raw ();
    const auto async_failure = http_client.get ("/failed-async").submit_raw ();
    const auto denied_route = http_client.get ("/denied").submit_raw ();
    if (!failed_route || failed_route.value ().status != 500
        || failed_route.value ().body.find ("private HTTP handler detail") != std::string::npos
        || failed_route.value ().body.find ("The request failed.") == std::string::npos
        || !async_failure || async_failure.value ().status != 500
        || async_failure.value ().body.find ("private HTTP coroutine detail") != std::string::npos
        || async_failure.value ().body.find ("The request failed.") == std::string::npos
        || !denied_route || denied_route.value ().status != 403
        || denied_route.value ().body.find ("Join denied") == std::string::npos) {
        app.stop ();
        app_thread.join ();
        return 128;
    }
    const auto raw_result = http_client.post ("/raw/42?mode=echo")
                              .header ("content-type", "text/plain")
                              .body (std::string ("raw body"))
                              .submit_raw ();
    const auto raw_async_result = http_client.post ("/raw-async/43?mode=echo")
                                    .header ("content-type", "text/plain")
                                    .body (std::string ("raw body"))
                                    .submit_raw ();
    const auto secure_get_result = http_client.get ("/secure-games/7")
                                     .body (create_game_http_handler_t::request_type{})
                                     .header ("authorization", "Bearer test-token")
                                     .submit<create_game_http_handler_t::reply_type> ();
    const auto unauthorized_get_result = http_client.get ("/secure-games/7")
                                           .body (create_game_http_handler_t::request_type{})
                                           .submit_raw ();
    const auto put_result = http_client.put ("/games/1")
                              .body (create_game_http_handler_t::request_type{
                                .id = "body-id", .name = "put", .filter = "body-filter"})
                              .submit<create_game_http_handler_t::reply_type> ();
    const auto query_overrides_body_result =
      http_client.put ("/games/1?filter=query-filter")
        .body (create_game_http_handler_t::request_type{
          .id = "body-id", .name = "put", .filter = "body-filter"})
        .submit<create_game_http_handler_t::reply_type> ();
    const auto delete_result = http_client.delete_ ("/games/1")
                                 .body (create_game_http_handler_t::request_type{})
                                 .submit<create_game_http_handler_t::reply_type> ();
    const auto method_mismatch_result =
      http_client.post ("/games/1")
        .body (create_game_http_handler_t::request_type{.name = "wrong-method"})
        .submit_raw ();
    const auto missing_route_result = http_client.get ("/missing-route").submit_raw ();
    const auto invalid_json_shape_result = http_client.post ("/games")
                                             .header ("X-Correlation-Id", "corr-invalid-json")
                                             .body (std::string ("not-an-object"))
                                             .submit_raw ();
    const auto invalid_json_array_result =
      http_client.post ("/games").body (std::string ("[1,2]")).submit_raw ();
    const auto route_parse_failure_result =
      http_client.get ("/numbers/not-a-number?page=2").submit_raw ();
    const auto query_parse_failure_result = http_client.get ("/numbers/41?page=bad").submit_raw ();
    const auto missing_required_field_result =
      http_client.post ("/games").body (create_game_http_handler_t::request_type{}).submit_raw ();
    const auto dto_validation_result =
      http_client.post ("/games")
        .body (create_game_http_handler_t::request_type{.name = "invalid"})
        .submit_raw ();
    const auto unsupported_content_type_result =
      http_client.post ("/games")
        .body (create_game_http_handler_t::request_type{.name = "plain"})
        .header ("content-type", "text/plain")
        .submit_raw ();
    const auto system_method_mismatch_result =
      http_client.post ("/ready")
        .body (create_game_http_handler_t::request_type{.name = "wrong-method"})
        .submit_raw ();
    const auto timeout_mapping_result =
      http_client.post ("/games")
        .header ("X-Correlation-Id", "corr-timeout")
        .body (create_game_http_handler_t::request_type{.name = "timeout"})
        .submit_raw ();
    const auto shutdown_mapping_result =
      http_client.post ("/games")
        .body (create_game_http_handler_t::request_type{.name = "shutdown"})
        .submit_raw ();
    const auto protocol_mapping_result =
      http_client.post ("/games")
        .body (create_game_http_handler_t::request_type{.name = "protocol"})
        .submit_raw ();
    const auto failed_mapping_result =
      http_client.post ("/games")
        .body (create_game_http_handler_t::request_type{.name = "failed"})
        .submit_raw ();
    const auto async_post_result =
      http_client.post ("/async-games")
        .header ("X-Correlation-Id", "corr-async")
        .body (create_game_http_handler_t::request_type{.name = "async"})
        .submit<create_game_http_handler_t::reply_type> ();
    const auto async_timeout_mapping_result =
      http_client.post ("/async-games")
        .body (create_game_http_handler_t::request_type{.name = "async-timeout"})
        .submit_raw ();
    const auto injected_post_result =
      http_client.post ("/injected-games")
        .body (create_game_http_handler_t::request_type{.name = "handler"})
        .submit<create_game_http_handler_t::reply_type> ();
    const auto injected_second_post_result =
      http_client.post ("/injected-games")
        .body (create_game_http_handler_t::request_type{.name = "handler"})
        .submit<create_game_http_handler_t::reply_type> ();
    const auto short_circuit_result = http_client.get ("/games/blocked")
                                        .body (create_game_http_handler_t::request_type{})
                                        .submit<create_game_http_handler_t::reply_type> ();
    const auto health_result = http_client.get ("/health").submit<health_http_reply_t> ();
    const auto liveness_result = http_client.get ("/live").submit<health_http_reply_t> ();
    const bool keep_alive_ok = http_keep_alive_round_trip (http_bound_url);
    trace.phase = "main app stop";
    app.stop ();
    app_thread.join ();

    trace.phase = "main app assertions";
    if (!post_result || post_result.value ().body.name != "post"
        || post_result.value ().body.correlationId != "corr-post"
        || post_result.value ().headers.at ("x-correlation-id") != "corr-post"
        || post_result.value ().headers.at ("x-middleware-before") != "seen"
        || post_result.value ().headers.at ("x-middleware-after") != "seen"
        || post_result.value ().headers.at ("x-middleware-state") != "preserved") {
        return 14;
    }
    if (!nested_result || nested_result.value ().body.name != "nested:app"
        || !post_after_nested_result
        || post_after_nested_result.value ().body.name != "after-nested") {
        return 62;
    }
    if (!get_result || get_result.value ().status != 200 || get_result.value ().body.id != "1"
        || get_result.value ().body.filter != "active"
        || get_result.value ().headers.at ("x-context-path") != "/games/1") {
        return 18;
    }
    if (!number_get_result || number_get_result.value ().body.id != 41
        || number_get_result.value ().body.page != 2) {
        return 46;
    }
    if (!number_route_query_collision_result
        || number_route_query_collision_result.value ().body.id != 51
        || number_route_query_collision_result.value ().body.page != 3) {
        return 49;
    }
    if (!non_dto_binding_result || non_dto_binding_result.value ().status != 200) {
        return 50;
    }
    const auto non_dto_body = nlohmann::json::parse (non_dto_binding_result.value ().body);
    if (non_dto_body.at ("id") != "route-id" || non_dto_body.at ("query") != "query-value"
        || non_dto_body.at ("bodyOnly") != "body") {
        return 51;
    }
    if (!response_object_result || response_object_result.value ().status != 202
        || response_object_result.value ().body.id != "9"
        || response_object_result.value ().body.name != "response:object"
        || response_object_result.value ().body.filter != "direct"
        || response_object_result.value ().headers.at ("x-http-target")
             != "/response-games/9?filter=direct&name=object") {
        return 57;
    }
    if (!response_context_result || response_context_result.value ().status != 207
        || response_context_result.value ().body.id != "10"
        || response_context_result.value ().body.name != "response-context:object"
        || response_context_result.value ().headers.at ("x-response-wins") != "true") {
        return 61;
    }
    if (!request_task_result || request_task_result.value ().status != 200
        || request_task_result.value ().body.id != "13"
        || request_task_result.value ().body.name != "request-task:task"
        || request_task_result.value ().body.filter != "request") {
        return 62;
    }
    if (!raw_result || raw_result.value ().status != 206
        || raw_result.value ().headers.at ("x-raw-path") != "/raw/42"
        || raw_result.value ().body.find ("42|echo|text/plain|") == std::string::npos) {
        return 58;
    }
    if (!raw_async_result || raw_async_result.value ().status != 208
        || raw_async_result.value ().body.find ("raw-async|43|echo") == std::string::npos) {
        return 63;
    }
    if (!secure_get_result || secure_get_result.value ().status != 200
        || secure_get_result.value ().body.id != "7") {
        return 49;
    }
    if (!unauthorized_get_result || unauthorized_get_result.value ().status != 401
        || unauthorized_get_result.value ().body.find ("unauthorized") == std::string::npos) {
        return 50;
    }
    if (!put_result || put_result.value ().body.name != "put" || put_result.value ().body.id != "1"
        || put_result.value ().body.filter != "body-filter") {
        return 19;
    }
    if (!query_overrides_body_result || query_overrides_body_result.value ().body.name != "put"
        || query_overrides_body_result.value ().body.id != "1"
        || query_overrides_body_result.value ().body.filter != "query-filter") {
        return 36;
    }
    if (!delete_result || delete_result.value ().status != 200) {
        return 20;
    }
    if (!method_mismatch_result || method_mismatch_result.value ().status != 405) {
        return 21;
    }
    if (!missing_route_result || missing_route_result.value ().status != 404) {
        return 26;
    }
    if (!invalid_json_shape_result || invalid_json_shape_result.value ().status != 400
        || invalid_json_shape_result.value ().body.find ("protocol_error") == std::string::npos
        || invalid_json_shape_result.value ().body.find ("corr-invalid-json") == std::string::npos
        || invalid_json_shape_result.value ().headers.at ("x-middleware-after") != "seen") {
        return 22;
    }
    if (!invalid_json_array_result || invalid_json_array_result.value ().status != 400
        || invalid_json_array_result.value ().body.find ("protocol_error") == std::string::npos
        || invalid_json_array_result.value ().body.find ("HTTP JSON body must be an object")
             == std::string::npos) {
        return 52;
    }
    if (!route_parse_failure_result || route_parse_failure_result.value ().status != 400
        || route_parse_failure_result.value ().body.find ("protocol_error") == std::string::npos
        || route_parse_failure_result.value ().body.find ("invalid route id")
             == std::string::npos) {
        return 47;
    }
    if (!query_parse_failure_result || query_parse_failure_result.value ().status != 400
        || query_parse_failure_result.value ().body.find ("protocol_error") == std::string::npos
        || query_parse_failure_result.value ().body.find ("invalid query page")
             == std::string::npos) {
        return 48;
    }
    if (!missing_required_field_result || missing_required_field_result.value ().status != 400
        || missing_required_field_result.value ().body.find ("name is required")
             == std::string::npos) {
        return 43;
    }
    if (!dto_validation_result || dto_validation_result.value ().status != 400
        || dto_validation_result.value ().body.find ("name is invalid") == std::string::npos) {
        return 44;
    }
    if (!unsupported_content_type_result || unsupported_content_type_result.value ().status != 400
        || unsupported_content_type_result.value ().body.find ("unsupported content type")
             == std::string::npos) {
        return 45;
    }
    if (!system_method_mismatch_result || system_method_mismatch_result.value ().status != 405) {
        return 23;
    }
    if (!timeout_mapping_result || timeout_mapping_result.value ().status != 504
        || timeout_mapping_result.value ().body.find ("deadline_exceeded") == std::string::npos
        || timeout_mapping_result.value ().body.find ("corr-timeout") == std::string::npos
        || timeout_mapping_result.value ().headers.at ("x-middleware-after") != "seen") {
        return 27;
    }
    if (!shutdown_mapping_result || shutdown_mapping_result.value ().status != 503
        || shutdown_mapping_result.value ().body.find ("shutting_down") == std::string::npos) {
        return 28;
    }
    if (!protocol_mapping_result || protocol_mapping_result.value ().status != 400
        || protocol_mapping_result.value ().body.find ("protocol_error") == std::string::npos) {
        return 29;
    }
    if (!failed_mapping_result || failed_mapping_result.value ().status != 500
        || failed_mapping_result.value ().body.find ("internal_failure") == std::string::npos) {
        return 30;
    }
    if (!async_post_result || async_post_result.value ().status != 200
        || async_post_result.value ().body.name != "async"
        || async_post_result.value ().body.correlationId != "corr-async") {
        return 33;
    }
    if (!async_timeout_mapping_result || async_timeout_mapping_result.value ().status != 504
        || async_timeout_mapping_result.value ().body.find ("deadline_exceeded")
             == std::string::npos) {
        return 34;
    }
    if (!injected_post_result || injected_post_result.value ().status != 200
        || injected_post_result.value ().body.name != "di:handler:1" || !injected_second_post_result
        || injected_second_post_result.value ().status != 200
        || injected_second_post_result.value ().body.name != "di:handler:1") {
        return 35;
    }
    if (!short_circuit_result || short_circuit_result.value ().status != 202
        || short_circuit_result.value ().body.name != "short") {
        return 24;
    }
    if (!health_result || health_result.value ().body.status != "healthy" || !liveness_result
        || liveness_result.value ().body.liveness != "healthy") {
        return 25;
    }
    if (!keep_alive_ok) {
        return 59;
    }
    if (correlation_middleware_t::before_count < 4 || correlation_middleware_t::after_count < 4) {
        return 17;
    }

    if (exit_code != 0 || !zlink_configured) {
        std::cerr << "main app exit_code=" << exit_code << " zlink_configured=" << zlink_configured
                  << '\n';
        return 1;
    }
    if (app.config ().model ().get ("config.json.path") != config_path.string ()) {
        return 2;
    }
    if (app.config ().model ().get ("config.env.prefix") != "ZLINK_") {
        return 3;
    }
    if (app.config ().environment () != "development"
        || !app.config ().is_environment ("Development")
        || app.config ().is_environment ("production")) {
        return 42;
    }
    if (app.config ().model ().get ("cli.node") != "alpha") {
        return 4;
    }
    if (app.config ().model ().get ("cli.dry-run") != "true") {
        return 5;
    }
    if (app.config ().model ().get ("node") != "alpha"
        || app.config ().model ().get ("server.endpoint") != "tcp://cli:7100"
        || app.config ().model ().get ("server.queue") != "64"
        || app.config ().model ().get ("server.enabled") != "true"
        || app.config ().model ().get ("env.REGION") != "local"
        || app.config ().model ().get ("env.server__queue") != "64"
        || app.config ().model ().get ("host.signal_handlers") != "installed") {
        return 10;
    }
    const auto server_options = app.config ().bind_required<app_host_config_options_t> ("server");
    if (server_options.endpoint != "tcp://cli:7100" || server_options.queue_limit != 64
        || !server_options.enabled) {
        return 38;
    }
    bool missing_required_value_rejected = false;
    app.config ().model ().set ("broken.endpoint", "tcp://broken:7100");
    try {
        (void) app.config ().bind_required<app_host_config_options_t> ("broken");
    }
    catch (const zlink::framework::framework_exception_t &ex) {
        missing_required_value_rejected =
          ex.kind () == zlink::framework::framework_error_kind_t::protocol_error;
    }
    if (!missing_required_value_rejected) {
        return 39;
    }
    struct singleton_service_t
    {
        int value = 7;
    };
    app.advanced ().services ().add_singleton<singleton_service_t> ();
    if (!app.advanced ().services ().contains (
          std::type_index (typeid (zlink::framework::actor_client_t)))) {
        return 52;
    }
    auto provider = app.advanced ().services ().build_provider ();
    (void) provider.get_required<zlink::framework::actor_client_t> ();
    auto &framework_runtime = provider.get_required<zlink::framework::framework_runtime_t> ();
    const auto runtime_status = framework_runtime.status ();
    if (runtime_status.sequence == 0
        || runtime_status.capacity.application_job_queue.effective_processor_count == 0
        || runtime_status.capacity.application_job_queue.effective_max_queued_application_jobs
             == 0) {
        return 61;
    }
    const auto measurement_epoch = runtime_status.capacity.measurement_epoch;
    framework_runtime.reset_capacity_metrics ();
    const auto reset_status = framework_runtime.status ();
    if (reset_status.capacity.measurement_epoch <= measurement_epoch
        || reset_status.capacity.application_job_queue.peak_permits_in_use
             != reset_status.capacity.application_job_queue.permits_in_use
        || reset_status.capacity.application_job_queue.capacity_wait_count != 0
        || reset_status.capacity.application_job_queue.capacity_wait_duration
             != std::chrono::nanoseconds::zero ()) {
        return 66;
    }
    std::promise<zlink::framework::framework_runtime_status_t> observed_runtime_status;
    auto observed_runtime_status_future = observed_runtime_status.get_future ();
    auto runtime_observation =
      provider.get_required<zlink::framework::framework_runtime_t> ().observe (
        1, [&observed_runtime_status] (
             const zlink::framework::observed_status_t<zlink::framework::framework_runtime_status_t>
               &observed) { observed_runtime_status.set_value (observed.status); });
    if (observed_runtime_status_future.wait_for (std::chrono::seconds (1))
        != std::future_status::ready) {
        return 62;
    }
    runtime_observation->close ();
    {
        auto core_hwm_app = zlink::framework::app_t::create ();
        core_hwm_app.add_zlink_framework (
          [] (zlink::framework::zlink_framework_options_t &options) {
              options.configure_core_hwm ()
                .set_core_hwm_memory_limit_bytes (4096)
                .set_core_hwm_budget_bytes (1024)
                .set_core_hwm_profile (zlink::auto_hwm_profile::throughput);
          });
        const auto core_context =
          zlink::framework::detail::zlink_builder_access_t::shared_core_context (
            core_hwm_app.advanced ().zlink ());
        if (!core_context
            || core_context->options ().core_hwm_memory_limit_bytes ().bytes () != 4096
            || core_context->options ().core_hwm_budget_bytes ().bytes () != 1024
            || core_context->options ().core_hwm_profile ()
                 != zlink::auto_hwm_profile::throughput) {
            return 65;
        }
    }
    std::promise<void> allow_self_close;
    auto allow_self_close_future = allow_self_close.get_future ().share ();
    std::promise<void> self_close_completed;
    auto self_close_completed_future = self_close_completed.get_future ();
    zlink::framework::runtime_observation_t *self_closing_raw = nullptr;
    auto self_closing_observation =
      provider.get_required<zlink::framework::framework_runtime_t> ().observe (
        1,
        [&] (const zlink::framework::observed_status_t<zlink::framework::framework_runtime_status_t>
               &) {
            allow_self_close_future.wait ();
            self_closing_raw->close ();
            self_close_completed.set_value ();
        });
    self_closing_raw = self_closing_observation.get ();
    allow_self_close.set_value ();
    if (self_close_completed_future.wait_for (std::chrono::seconds (1))
        != std::future_status::ready) {
        return 63;
    }
    self_closing_observation.reset ();
    zlink::framework::service_provider_t detached_provider;
    std::unique_ptr<zlink::framework::runtime_observation_t> detached_observation;
    {
        auto short_lived_app = zlink::framework::app_t::create ();
        short_lived_app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &) {});
        detached_provider = short_lived_app.advanced ().services ().build_provider ();
        detached_observation =
          detached_provider.get_required<zlink::framework::framework_runtime_t> ().observe (
            1, [] (const zlink::framework::observed_status_t<
                   zlink::framework::framework_runtime_status_t> &) {});
    }
    std::this_thread::sleep_for (std::chrono::milliseconds (30));
    if (detached_provider.get_required<zlink::framework::framework_runtime_t> ().status ().sequence
        == 0) {
        return 64;
    }
    detached_observation->close ();
    detached_provider.close ();
    if (provider.get_required<singleton_service_t> ().value != 7) {
        return 8;
    }
    provider.get_required<zlink::framework::logger_factory_t> ()
      .create ("app-default-logger")
      .info ("resolved");
    bool default_logger_observed = false;
    {
        std::unique_lock lock (observed_logs->mutex);
        default_logger_observed =
          observed_logs->changed.wait_for (lock, std::chrono::seconds (2), [&] {
              return std::any_of (
                observed_logs->records.begin (), observed_logs->records.end (),
                [] (const auto &record) { return record.category == "app-default-logger"; });
          });
    }
    if (!default_logger_observed) {
        return 42;
    }

    auto restartable = zlink::framework::app_t::create ();
    restartable.stop ();
    if (restartable.run (1, argv) != 0) {
        return 9;
    }

    auto unhealthy_app = zlink::framework::app_t::create ();
    const auto unhealthy_endpoint = endpoint_with_port (ZLINK_FRAMEWORK_HTTP_TEST_HTTP_ENDPOINT, 0);
    unhealthy_app.health ()
      .add_channel_check ("games.channel")
      .set_status ("games.channel", zlink::framework::health_status_t::unhealthy,
                   "channel unavailable");
    unhealthy_app.add_zlink_framework ([&] (zlink::framework::zlink_framework_options_t &options) {
        options.http ().listen (unhealthy_endpoint).map_readiness ("/ready").map_liveness ("/live");
    });
    int unhealthy_exit_code = -1;
    std::thread unhealthy_thread ([&] { unhealthy_exit_code = unhealthy_app.run (1, argv); });
    trace.phase = "unhealthy app HTTP listener status";
    const auto unhealthy_status = wait_for_http_listener (unhealthy_app, unhealthy_endpoint);
    if (!unhealthy_status) {
        unhealthy_app.stop ();
        unhealthy_thread.join ();
        return 73;
    }
    auto unhealthy_client = make_app_host_test_client (unhealthy_status->bound_url);
    trace.phase = "unhealthy app readiness";
    if (!wait_for_raw_status (unhealthy_client, "/ready", 503)) {
        unhealthy_app.stop ();
        unhealthy_thread.join ();
        return 51;
    }
    if (!wait_for_raw_status (unhealthy_client, "/live", 200)) {
        unhealthy_app.stop ();
        unhealthy_thread.join ();
        return 52;
    }
    unhealthy_app.stop ();
    unhealthy_thread.join ();
    if (unhealthy_exit_code != 0) {
        return 53;
    }

    auto not_live_app = zlink::framework::app_t::create ();
    const auto not_live_endpoint = endpoint_with_port (ZLINK_FRAMEWORK_HTTP_TEST_HTTP_ENDPOINT, 0);
    not_live_app.health ()
      .add_hosted_service_check ("games.service")
      .set_status ("games.service", zlink::framework::health_status_t::unhealthy,
                   "hosted service unavailable");
    not_live_app.add_zlink_framework ([&] (zlink::framework::zlink_framework_options_t &options) {
        options.http ().listen (not_live_endpoint).map_readiness ("/ready").map_liveness ("/live");
    });
    int not_live_exit_code = -1;
    std::thread not_live_thread ([&] { not_live_exit_code = not_live_app.run (1, argv); });
    trace.phase = "not-live app HTTP listener status";
    const auto not_live_status = wait_for_http_listener (not_live_app, not_live_endpoint);
    if (!not_live_status) {
        not_live_app.stop ();
        not_live_thread.join ();
        return 74;
    }
    auto not_live_client = make_app_host_test_client (not_live_status->bound_url);
    trace.phase = "not-live app readiness";
    if (!wait_for_raw_status (not_live_client, "/ready", 503)) {
        not_live_app.stop ();
        not_live_thread.join ();
        return 54;
    }
    if (!wait_for_raw_status (not_live_client, "/live", 503)) {
        not_live_app.stop ();
        not_live_thread.join ();
        return 55;
    }
    not_live_app.stop ();
    not_live_thread.join ();
    if (not_live_exit_code != 0) {
        return 56;
    }

    auto limited_app = zlink::framework::app_t::create ();
    const auto limited_endpoint = endpoint_with_port (ZLINK_FRAMEWORK_HTTP_TEST_HTTP_ENDPOINT, 0);
    limited_app.add_zlink_framework ([&] (zlink::framework::zlink_framework_options_t &options) {
        options.http ()
          .configure_server ([] (zlink::framework::http_server_options_builder_t &server) {
              server.set_max_request_body_size (4).set_max_header_size (256);
          })
          .listen (limited_endpoint)
          .map_readiness ("/ready")
          .map_post<raw_echo_http_handler_t> ("/raw/{id}");
    });
    int limited_exit_code = -1;
    std::thread limited_thread ([&] { limited_exit_code = limited_app.run (1, argv); });
    trace.phase = "limited app HTTP listener status";
    const auto limited_status = wait_for_http_listener (limited_app, limited_endpoint);
    if (!limited_status) {
        limited_app.stop ();
        limited_thread.join ();
        return 75;
    }
    const auto limited_bound_url = limited_status->bound_url;
    auto limited_client = make_app_host_test_client (limited_bound_url);
    trace.phase = "limited app raw rejection";
    const bool limited_ready = wait_for_ready (limited_client);
    const bool limited_rejected =
      limited_ready
      && http_raw_request_contains (limited_bound_url,
                                    "POST /raw/1?mode=echo HTTP/1.1\r\nHost: "
                                    "localhost\r\nContent-Type: text/plain\r\nContent-Length: "
                                    "9\r\nConnection: close\r\n\r\ntoo-large",
                                    "413 Payload Too Large");
    const std::string large_header_request =
      "POST /raw/1?mode=echo HTTP/1.1\r\nHost: localhost\r\nX-Large: " + std::string (2048, 'x')
      + "\r\nContent-Type: text/plain\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
    const bool large_header_rejected =
      limited_ready
      && http_raw_request_contains (limited_bound_url, large_header_request,
                                    "431 Request Header Fields Too Large");
    limited_app.stop ();
    limited_thread.join ();
    if (!limited_rejected || !large_header_rejected || limited_exit_code != 0) {
        return 60;
    }

    auto expect_https_tls_validation_rejected = [] (auto configure_http) {
        bool rejected = false;
        try {
            auto invalid = zlink::framework::app_t::create ();
            invalid.add_zlink_framework (
              [&] (zlink::framework::zlink_framework_options_t &options) {
                  configure_http (options.http ());
              });
        }
        catch (const zlink::framework::framework_exception_t &error) {
            rejected = error.kind () == zlink::framework::framework_error_kind_t::protocol_error;
        }
        return rejected;
    };

    if (!expect_https_tls_validation_rejected (
          [&] (zlink::framework::http_options_builder_t &http) {
              http.listen (https_invalid_endpoint);
          })) {
        return 12;
    }

    if (!expect_https_tls_validation_rejected (
          [&] (zlink::framework::http_options_builder_t &http) {
              http.listen (https_invalid_endpoint)
                .configure_tls ([] (zlink::framework::http_tls_options_builder_t &tls) {
                    tls.private_key_file ("server.key");
                });
          })) {
        return 41;
    }

    if (!expect_https_tls_validation_rejected (
          [&] (zlink::framework::http_options_builder_t &http) {
              http.listen (https_invalid_endpoint)
                .configure_tls ([] (zlink::framework::http_tls_options_builder_t &tls) {
                    tls.certificate_file ("server.crt");
                });
          })) {
        return 42;
    }

    if (!expect_https_tls_validation_rejected (
          [&] (zlink::framework::http_options_builder_t &http) {
              http.listen (https_invalid_endpoint)
                .configure_tls ([] (zlink::framework::http_tls_options_builder_t &) {});
          })) {
        return 43;
    }

    bool http_with_tls_accepted = true;
    try {
        auto invalid = zlink::framework::app_t::create ();
        invalid.add_zlink_framework ([&] (zlink::framework::zlink_framework_options_t &options) {
            options.http ()
              .listen (http_endpoint)
              .configure_tls ([] (zlink::framework::http_tls_options_builder_t &) {});
        });
    }
    catch (const zlink::framework::framework_exception_t &) {
        http_with_tls_accepted = false;
    }
    if (!http_with_tls_accepted) {
        return 44;
    }

    auto secure = zlink::framework::app_t::create ();
    secure.add_zlink_framework ([&] (zlink::framework::zlink_framework_options_t &options) {
        options.http ()
          .listen (https_invalid_endpoint)
          .configure_tls ([] (zlink::framework::http_tls_options_builder_t &tls) {
              tls.certificate_file ("server.crt").private_key_file ("server.key");
          })
          .map_post<create_game_http_handler_t> ("/games");
    });

#ifdef ZLINK_FRAMEWORK_HTTP_TEST_WITH_OPENSSL
    auto secure_host = zlink::framework::app_t::create ();
    secure_host.add_zlink_framework ([&] (zlink::framework::zlink_framework_options_t &options) {
        options.http ()
          .listen (https_endpoint)
          .configure_tls ([] (zlink::framework::http_tls_options_builder_t &tls) {
              tls.certificate_file (zlink::framework::test::tls_certificate_file ())
                .private_key_file (zlink::framework::test::tls_private_key_file ());
          })
          .map_readiness ("/ready")
          .map_get<create_game_http_handler_t> ("/games/{id}")
          .map_post<create_game_http_handler_t> ("/games");
    });
    secure_host.health ()
      .add_channel_check ("test.readiness")
      .set_status ("test.readiness", zlink::framework::health_status_t::unhealthy, "test");
    int secure_exit_code = -1;
    std::thread secure_thread ([&] { secure_exit_code = secure_host.run (3, argv); });
    trace.phase = "secure app HTTP listener status";
    const auto secure_status = wait_for_http_listener (secure_host, https_endpoint);
    if (!secure_status) {
        secure_host.stop ();
        secure_thread.join ();
        return 76;
    }
    const auto https_client_base_url =
      endpoint_with_port (ZLINK_FRAMEWORK_HTTP_TEST_HTTPS_CLIENT_BASE_URL,
                          port_from_endpoint (secure_status->bound_url));
    auto secure_client = make_app_host_test_client (
      https_client_base_url, zlink::framework::test::tls_certificate_file ());
    trace.phase = "secure app readiness contract";
    if (!wait_for_raw_status (secure_client, "/ready", 503)) {
        secure_host.stop ();
        secure_thread.join ();
        return 77;
    }
    const auto unhealthy_response = secure_client.get ("/ready").submit_raw ();
    const auto unhealthy_json =
      unhealthy_response.has_value ()
        ? nlohmann::json::parse (unhealthy_response.value ().body, nullptr, false)
        : nlohmann::json ();
    const bool unhealthy_observed =
      unhealthy_response.has_value () && unhealthy_response.value ().status == 503
      && unhealthy_json.is_object () && unhealthy_json.value ("readiness", "") == "unhealthy";
    const bool unhealthy_rejected = unhealthy_observed
                                    && !accepts_readiness (unhealthy_response.value ().status,
                                                           unhealthy_json.value ("readiness", ""));
    secure_host.health ().set_status ("test.readiness", zlink::framework::health_status_t::degraded,
                                      "test");
    const auto degraded_response = secure_client.get ("/ready").submit_raw ();
    const auto degraded_json =
      degraded_response.has_value ()
        ? nlohmann::json::parse (degraded_response.value ().body, nullptr, false)
        : nlohmann::json ();
    const bool degraded_observed =
      degraded_response.has_value () && degraded_response.value ().status == 200
      && degraded_json.is_object () && degraded_json.value ("readiness", "") == "degraded";
    const bool degraded_accepted = wait_for_ready (secure_client);
    std::cout << "secure readiness contract unhealthy=" << unhealthy_observed
              << " rejected=" << unhealthy_rejected << " degraded=" << degraded_observed
              << " accepted=" << degraded_accepted << '\n';
    if (!unhealthy_observed || !unhealthy_rejected || !degraded_observed || !degraded_accepted) {
        secure_host.stop ();
        secure_thread.join ();
        return 77;
    }
    secure_host.health ().set_status ("test.readiness", zlink::framework::health_status_t::healthy,
                                      "test");
    trace.phase = "secure app readiness";
    std::string secure_readiness_error;
    if (!wait_for_ready (secure_client, &secure_readiness_error)) {
        std::cerr << "secure HTTPS app did not become ready at " << https_client_base_url << ": "
                  << secure_readiness_error << '\n';
        secure_host.stop ();
        secure_thread.join ();
        return 15;
    }
    const auto secure_post_result =
      secure_client.post ("/games")
        .body (create_game_http_handler_t::request_type{.name = "secure"})
        .submit<create_game_http_handler_t::reply_type> ();
    secure_host.stop ();
    secure_thread.join ();
    if (secure_exit_code != 0 || !secure_post_result
        || secure_post_result.value ().body.name != "secure") {
        return 16;
    }
#endif

    trace.phase = "bounded shutdown teardown";
    if (const auto result = verify_bounded_shutdown_teardown (); result != 0)
        return result;

    trace.phase = "task completion source host ownership";
    if (!verify_source_waiter_host_ownership () || !verify_source_waiter_host_ownership (true)
        || !verify_source_waiter_host_ownership (false, true))
        return 77;
    trace.phase = "moved app route client factory";
    if (!verify_moved_app_route_client_factory ())
        return 78;
    trace.success = true;
    return 0;
}
