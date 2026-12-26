#pragma once
/* SPDX-License-Identifier: Elastic-2.0 */

/*
 * Single-DEALER ClientServer contract tests covering:
 * - Design §5.2 framework test set
 * - Spec 03-client-server-channel.ko.md §3, §3.1, §3.4, §4, §5, §6, §7, §8, §9
 * - Spec 05-transport-liveness.ko.md §3.1, §5, §9
 * - Spec 06-wire-protocol.ko.md §2, §4 ("ClientServer 방향")
 * - Spec 00-foundation/06-framework-api.ko.md §6
 */

#include <zlink/framework.hpp>
#include <zlink/json.hpp>
#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/socket_options.hpp>

#include "channel-header-v1.pb.h"
#include "runtime/backend/raw_dealer_port.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/client_server/client_server_location_runtime.hpp"
#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_auto_connect_host_service.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/protocol/record_envelope.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/transport/endpoint_notation.hpp"
#include "runtime/transport/listener_identity.hpp"
#include <zlink/framework/detail/deadline_scheduler.hpp>
#include "client_server_location_runtime_test_access.hpp"
#include "location_auto_connect_test_access.hpp"
#include "runtime_failure_fixture.hpp"
#include "../Zlink.Framework.UnitTests/test_completion_poller_driver.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace
{

namespace fw = zlink::framework;
namespace cs = fw::runtime::client_server;
namespace messaging = fw::runtime::messaging;
namespace protocol = fw::runtime::protocol;
using namespace std::chrono_literals;

struct cs_echo_request_t
{
    static constexpr const char *packet_name = "cs.single.echo";
    int seq = 0;
    std::string payload;
};

struct cs_echo_reply_t
{
    int seq = 0;
    std::string server_tag;
    std::size_t payload_size = 0;
};

struct cs_oneway_t
{
    static constexpr const char *packet_name = "cs.single.oneway";
    int seq = 0;
    std::string payload;
};

} // namespace

template <> struct zlink::json::dto_traits<cs_echo_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("seq", &cs_echo_request_t::seq),
                 zlink::json::field ("payload", &cs_echo_request_t::payload)};
};

template <> struct zlink::json::dto_traits<cs_echo_reply_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("seq", &cs_echo_reply_t::seq),
                 zlink::json::field ("server_tag", &cs_echo_reply_t::server_tag),
                 zlink::json::field ("payload_size", &cs_echo_reply_t::payload_size)};
};

template <> struct zlink::json::dto_traits<cs_oneway_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("seq", &cs_oneway_t::seq),
                 zlink::json::field ("payload", &cs_oneway_t::payload)};
};

namespace
{

struct tagged_server_state_t
{
    std::string tag;
    std::atomic_int request_count{0};
    std::atomic_int send_count{0};
    std::mutex mutex;
    std::condition_variable changed;
    bool block_requests = false;
    bool block_sends = false;
    bool entered_blocked = false;
    bool release_blocked = false;

    void wait_entered (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        ASSERT_TRUE (changed.wait_for (lock, timeout, [&] { return entered_blocked; }));
    }

    void release ()
    {
        std::lock_guard lock (mutex);
        release_blocked = true;
        changed.notify_all ();
    }
};

struct tagged_request_handler_t
{
    using request_type = cs_echo_request_t;
    using reply_type = cs_echo_reply_t;
    explicit tagged_request_handler_t (tagged_server_state_t &state) : state (state) {}

    cs_echo_reply_t handle (const cs_echo_request_t &req)
    {
        state.request_count.fetch_add (1, std::memory_order_acq_rel);
        {
            std::unique_lock lock (state.mutex);
            if (state.block_requests) {
                state.entered_blocked = true;
                state.changed.notify_all ();
                state.changed.wait (lock, [&] { return state.release_blocked; });
            }
        }
        return cs_echo_reply_t{req.seq, state.tag, req.payload.size ()};
    }

    tagged_server_state_t &state;
};

struct tagged_send_handler_t
{
    using message_type = cs_oneway_t;
    explicit tagged_send_handler_t (tagged_server_state_t &state) : state (state) {}

    void handle (const cs_oneway_t &)
    {
        state.send_count.fetch_add (1, std::memory_order_acq_rel);
        std::unique_lock lock (state.mutex);
        if (state.block_sends) {
            state.entered_blocked = true;
            state.changed.notify_all ();
            state.changed.wait (lock, [&] { return state.release_blocked; });
        }
    }

    tagged_server_state_t &state;
};

inline cs_echo_request_t parse_echo_request (std::span<const std::byte> payload)
{
    const auto j = nlohmann::json::parse (
      std::string_view (reinterpret_cast<const char *> (payload.data ()), payload.size ()));
    return cs_echo_request_t{j.value ("seq", 0), j.value ("payload", std::string{})};
}

struct thread_stop_guard_t
{
    std::atomic_bool &flag;
    std::vector<std::thread *> threads;
    ~thread_stop_guard_t ()
    {
        flag.store (true, std::memory_order_release);
        for (auto *t : threads)
            if (t && t->joinable ())
                t->join ();
    }
};

class running_app_t
{
  public:
    explicit running_app_t (fw::app_t &app) :
        _app (app), _run (std::async (std::launch::async, [&app] {
            char name[] = "cs-single-dealer-test";
            char *args[] = {name, nullptr};
            return app.run (1, args);
        }))
    {
    }

    ~running_app_t ()
    {
        _app.stop ();
        if (_run.valid ())
            (void) _run.get ();
    }

    bool wait_ready (std::chrono::milliseconds timeout = 5s)
    {
        const auto deadline = std::chrono::steady_clock::now () + timeout;
        while (!_app.is_ready () && std::chrono::steady_clock::now () < deadline) {
            if (_run.wait_for (0ms) == std::future_status::ready)
                return false;
            std::this_thread::sleep_for (1ms);
        }
        return _app.is_ready ();
    }

    void join ()
    {
        if (_run.valid ())
            EXPECT_EQ (0, _run.get ());
    }

  private:
    fw::app_t &_app;
    std::future<int> _run;
};

template <typename Predicate>
bool wait_until (Predicate &&predicate, std::chrono::milliseconds timeout = 5s)
{
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (!predicate () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (2ms);
    return predicate ();
}

inline fw::task_t<std::vector<zlink::message_t>>
await_raw_reply (zlink::async_result_t<std::vector<zlink::message_t>> pending)
{
    co_return co_await std::move (pending);
}

inline zlink::message_t make_channel_record (messaging::message_kind_t kind,
                                             std::string channel_name,
                                             std::string packet_name,
                                             std::string body_json,
                                             std::string correlation_id = "")
{
    messaging::envelope_header_t header;
    header.kind = kind;
    header.channel_name = std::move (channel_name);
    header.message_name = std::move (packet_name);
    header.content_type = "application/json";
    header.correlation_id = std::move (correlation_id);
    const auto body = zlink::message_t::from (body_json);
    return messaging::envelope_codec_t{}.encode_channel_record (header, body.bytes ());
}

inline bool wait_for_monitor (zlink::socket_monitor_t &monitor,
                              zlink::monitor_event expected,
                              std::chrono::milliseconds timeout = 5s,
                              std::uint64_t *value_out = nullptr)
{
    zlink::poller_t poller;
    poller.add (monitor, zlink::poll_event_flag_t::pollin, 1);
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          std::max (std::chrono::steady_clock::duration::zero (),
                    deadline - std::chrono::steady_clock::now ()));
        zlink::poll_event_t ev;
        if (poller.wait (&ev, 1, remaining) != 1)
            continue;
        for (;;) {
            const auto event = monitor.recv (zlink::recv_flags_t::dontwait);
            if (!event)
                break;
            if (event->event == expected) {
                if (value_out)
                    *value_out = event->value;
                return true;
            }
        }
    }
    return false;
}

inline bool
wait_for_monitor_connection_ready (zlink::socket_monitor_t &monitor,
                                   std::optional<std::uint64_t> *peer_weight_out = nullptr,
                                   std::chrono::milliseconds timeout = 5s)
{
    zlink::poller_t poller;
    poller.add (monitor, zlink::poll_event_flag_t::pollin, 1);
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    bool connection_ready = false;
    std::optional<std::uint64_t> peer_weight;
    while (!connection_ready && std::chrono::steady_clock::now () < deadline) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          std::max (std::chrono::steady_clock::duration::zero (),
                    deadline - std::chrono::steady_clock::now ()));
        zlink::poll_event_t ev;
        if (poller.wait (&ev, 1, remaining) != 1)
            continue;
        // Drain all events already queued after CONNECTION_READY too; Core may publish the
        // initial fenced weight immediately after the ready event.
        for (;;) {
            const auto event = monitor.recv (zlink::recv_flags_t::dontwait);
            if (!event)
                break;
            if (event->event == zlink::monitor_event::peer_weight_changed)
                peer_weight = event->value;
            else if (event->event == zlink::monitor_event::connection_ready)
                connection_ready = true;
        }
    }
    if (peer_weight_out)
        *peer_weight_out = peer_weight;
    return connection_ready;
}

inline bool wait_for_monitor_weight (zlink::socket_monitor_t &monitor,
                                     std::uint64_t expected,
                                     std::chrono::milliseconds timeout = 5s)
{
    std::uint64_t value = 0;
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          std::max (std::chrono::steady_clock::duration::zero (),
                    deadline - std::chrono::steady_clock::now ()));
        if (wait_for_monitor (monitor, zlink::monitor_event::peer_weight_changed, remaining, &value)
            && value == expected)
            return true;
    }
    return false;
}


inline bool wait_for_monitor_readable (zlink::socket_monitor_t &monitor,
                                       std::chrono::milliseconds timeout = 2s)
{
    zlink::poller_t poller;
    poller.add (monitor, zlink::poll_event_flag_t::pollin, 1);
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          std::max (std::chrono::steady_clock::duration::zero (),
                    deadline - std::chrono::steady_clock::now ()));
        zlink::poll_event_t ev;
        if (poller.wait (&ev, 1, remaining) == 1)
            return true;
    }
    return false;
}

// Records a callback delivers. The predicate names the records a test is about, once: the wait and
// the returned records both use it, so other records can neither end the wait nor be counted.
template <typename Record> class record_capture_t
{
  public:
    // Waits until at least `expected` records match, then returns every match so that the caller
    // can check the exact number.
    template <typename Predicate>
    std::vector<Record> wait_for_matching (std::size_t expected,
                                           Predicate &&predicate,
                                           std::chrono::milliseconds timeout = 2s) const
    {
        std::vector<Record> matching;
        (void) wait_until (
          [&] {
              matching = snapshot ();
              std::erase_if (matching, [&] (const Record &record) { return !predicate (record); });
              return matching.size () >= expected;
          },
          timeout);
        return matching;
    }

    std::vector<Record> snapshot () const
    {
        std::lock_guard lock (_state->mutex);
        return _state->records;
    }

  protected:
    struct state_t
    {
        std::mutex mutex;
        std::vector<Record> records;
    };

    std::shared_ptr<state_t> _state = std::make_shared<state_t> ();
};

class dispatch_error_capture_t : public record_capture_t<fw::message_dispatch_error_event_t>
{
  public:
    void attach (fw::dispatch_options_t &options) const
    {
        auto state = _state;
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          options, [state] (const fw::message_dispatch_error_event_t &ev) {
              std::lock_guard lock (state->mutex);
              state->records.push_back (ev);
          });
    }
};

class log_record_capture_t : public record_capture_t<fw::log_record_t>
{
  public:
    void attach (fw::logging_builder_t &logging,
                 fw::log_level_t level = fw::log_level_t::error) const
    {
        auto state = _state;
        logging.set_min_level (level).use_callback_sink (
          [state, level] (const fw::log_record_t &rec) {
              if (rec.level == level) {
                  std::lock_guard lock (state->mutex);
                  state->records.push_back (rec);
              }
          });
    }
};

// Deterministically stalls the single-threaded "zlink-telemetry" worker inside a prior
// observer callback for `hold` duration and returns once the worker has entered the stall.
inline bool stall_telemetry_worker_once (std::chrono::milliseconds hold)
{
    auto entered = std::make_shared<std::promise<void>> ();
    auto entered_future = entered->get_future ();
    fw::dispatch_options_t gate_opts;
    fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      gate_opts, [entered, hold] (const fw::message_dispatch_error_event_t &) {
          entered->set_value ();
          std::this_thread::sleep_for (hold);
      });
    fw::detail::dispatch_error_reporter_t (gate_opts).report (fw::message_dispatch_error_event_t{});
    return entered_future.wait_for (2s) == std::future_status::ready;
}


class fault_injectable_store_t final : public fw::location_store_t
{
  public:
    std::atomic_bool fail_writes{false};
    std::atomic_bool fail_reads{false};

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        if (fail_reads.load (std::memory_order_acquire))
            throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                             "injected store read outage");
        return _inner.read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        if (fail_writes.load (std::memory_order_acquire))
            throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                             "injected store outage");
        return _inner.write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        if (fail_reads.load (std::memory_order_acquire))
            throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                             "injected store scan outage");
        return _inner.scan (std::move (request));
    }

  private:
    fw::runtime::in_memory_location_store_t _inner;
};

class hanging_location_store_t final : public fw::location_store_t
{
  public:
    std::atomic_bool hang_all{false};

    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        if (hang_all.load (std::memory_order_acquire))
            return hold_never<fw::store_read_result_t> ();
        return _inner.read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        if (hang_all.load (std::memory_order_acquire))
            return hold_never<fw::store_write_result_t> ();
        return _inner.write (std::move (request));
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        if (hang_all.load (std::memory_order_acquire))
            return hold_never<fw::store_scan_result_t> ();
        return _inner.scan (std::move (request));
    }

    void release_all ()
    {
        std::vector<std::function<void ()>> release;
        {
            std::lock_guard lock (_mutex);
            release.swap (_releasers);
        }
        for (auto &fn : release)
            fn ();
    }

  private:
    template <typename T> fw::task_t<T> hold_never ()
    {
        auto src = std::make_shared<fw::task_completion_source_t<T>> ();
        auto task = src->task ();
        std::lock_guard lock (_mutex);
        _releasers.push_back ([src] {
            src->complete (fw::result_t<T>::failure (fw::framework_error_kind_t::unavailable,
                                                     "store released at teardown"));
        });
        return task;
    }

    fw::runtime::in_memory_location_store_t _inner;
    std::mutex _mutex;
    std::vector<std::function<void ()>> _releasers;
};

} // namespace

namespace zlink::framework::runtime::client_server
{
inline void client_server_location_runtime_test_access_t::set_after_claim_hook (
  client_server_location_runtime_t &runtime, std::function<void ()> hook)
{
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    runtime._after_claim_hook_for_tests = std::move (hook);
#else
    (void) runtime;
    (void) hook;
#endif
}

inline std::shared_ptr<raw_client_server_server_t>
client_server_location_runtime_test_access_t::server_owner (
  client_server_location_runtime_t &runtime, const std::string &channel)
{
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    return runtime.server_owner_for_tests (channel);
#else
    (void) runtime;
    (void) channel;
    return nullptr;
#endif
}

inline std::shared_ptr<raw_client_server_client_t>
client_server_location_runtime_test_access_t::client_owner (
  client_server_location_runtime_t &runtime, const std::string &channel)
{
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    return runtime.client_owner_for_tests (channel);
#else
    (void) runtime;
    (void) channel;
    return nullptr;
#endif
}
} // namespace zlink::framework::runtime::client_server
