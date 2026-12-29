/* SPDX-License-Identifier: Elastic-2.0 */

// Spec 03-client-server-channel.ko.md §5.4 and §9 "보낼 자리를 기다리는 reply":
// a reply that has no room waits in the Framework and blocks no thread.
//
// The Client that takes no replies is a raw binding DEALER in the PAUSED receive-flow state, the
// state a Framework Client enters when its own job queue is full. The PAUSED control and the
// requests use one connection in order, so the Server knows the state before the first request.

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include "runtime/fanout/publish_test_probe.hpp"
#include "../support/scope_exit.hpp"
#endif
#include "client_server_single_dealer_test_support.hpp"
#include "runtime/host/app_test_access.hpp"

#include <algorithm>
#include <coroutine>
#include <cstdio>
#include <numeric>

namespace
{

constexpr char reply_wait_channel[] = "reply-wait";

// Other Clients finish their requests in this time although one Client takes no replies. A Server
// thread that waits for that Client loses one second (the default SNDTIMEO) for each reply.
constexpr auto reply_wait_progress_limit = 5s;

// Gives a job memory limit of 1 MiB, 5 percent of this value.
constexpr std::uint64_t small_memory_limit = 20 * 1024 * 1024;

// The least job memory of one waiting reply; the payload adds to it.
constexpr std::uint64_t job_overhead = 4096;

long long elapsed_ms (std::chrono::steady_clock::time_point since)
{
    return std::chrono::duration_cast<std::chrono::milliseconds> (std::chrono::steady_clock::now ()
                                                                  - since)
      .count ();
}

class reply_wait_state_t
{
  public:
    explicit reply_wait_state_t (std::size_t reply_bytes) : reply_bytes (reply_bytes) {}

    void enter ()
    {
        std::unique_lock lock (_mutex);
        ++_entered;
        _changed.notify_all ();
        _changed.wait (lock, [this] { return !_held; });
    }

    // While held, handlers that entered do not return.
    void hold (bool held)
    {
        std::lock_guard lock (_mutex);
        _held = held;
        _changed.notify_all ();
    }

    bool wait_entered (std::size_t count, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (_mutex);
        return _changed.wait_for (lock, timeout, [&] { return _entered >= count; });
    }

    std::size_t entered ()
    {
        std::lock_guard lock (_mutex);
        return _entered;
    }

    const std::size_t reply_bytes;

  private:
    std::mutex _mutex;
    std::condition_variable _changed;
    std::size_t _entered = 0;
    bool _held = false;
};

struct reply_wait_handler_t
{
    using request_type = cs_echo_request_t;
    using reply_type = cs_echo_reply_t;
    explicit reply_wait_handler_t (reply_wait_state_t &state) : state (state) {}

    cs_echo_reply_t handle (const cs_echo_request_t &request)
    {
        state.enter ();
        return cs_echo_reply_t{request.seq, std::string (state.reply_bytes, 'R'),
                               state.reply_bytes};
    }

    reply_wait_state_t &state;
};

void add_reply_wait_server (fw::zlink_framework_options_t &options,
                            bool use_store,
                            const std::shared_ptr<reply_wait_state_t> &state)
{
    if (use_store)
        options.add_location_store (std::make_shared<fw::runtime::in_memory_location_store_t> ());
    options.services ().add_factory<reply_wait_state_t> (
      [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
    options.add_client_server_channel (reply_wait_channel)
      .server ()
      .listen ()
      .add_request_handler<reply_wait_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
}

class reply_wait_server_t
{
  public:
    explicit reply_wait_server_t (bool use_store,
                                  std::size_t reply_bytes = 16,
                                  std::uint64_t memory_limit = 0,
                                  bool no_drop = false) :
        state (std::make_shared<reply_wait_state_t> (reply_bytes)), _app (fw::app_t::create ())
    {
        _logs.attach (_app.logging (), fw::log_level_t::error);
        _app.add_zlink_framework (
          [this, use_store, memory_limit, no_drop] (fw::zlink_framework_options_t &options) {
              _errors.attach (options.configure_dispatch ());
              if (memory_limit != 0)
                  options.configure_core_hwm ().set_core_hwm_memory_limit_bytes (memory_limit);
              add_reply_wait_server (options, use_store, state);
              if (no_drop)
                  options.add_fanout_channel ("events")
                    .set_routing_id (zlink::routing_id_t::from ("events-publisher"))
                    .enable_publisher ("tcp://127.0.0.1:0")
                    .set_no_drop ();
          });
        _services.emplace (_app.advanced ().services ().build_provider ());
        _running.emplace (_app);
    }

    bool wait_ready () { return _running->wait_ready (); }

    std::string endpoint ()
    {
        return _services->get_required<fw::framework_runtime_t> ()
          .listener_status (fw::listener_kind_t::client_server, reply_wait_channel)
          .endpoint;
    }

    // The receiving thread writes one such log just before each ProtocolError reply.
    std::size_t wait_refused (std::size_t count, std::chrono::milliseconds timeout) const
    {
        return _logs
          .wait_for_matching (
            count,
            [] (const fw::log_record_t &log) {
                return log.message == "zlink.runtime.client_server.wrong_channel";
            },
            timeout)
          .size ();
    }

    // Replies that were dropped or replaced, one record for each.
    std::size_t wait_recorded (std::size_t count,
                               fw::dispatch_error_reason_t reason,
                               fw::dispatch_error_action_t action,
                               std::chrono::milliseconds timeout) const
    {
        return _errors
          .wait_for_matching (
            count,
            [&] (const fw::message_dispatch_error_event_t &event) {
                return event.message_kind == fw::dispatch_message_kind_t::response
                       && event.reason == reason && event.action == action;
            },
            timeout)
          .size ();
    }

    bool wait_for_deadline () const
    {
        return !_logs
                  .wait_for_matching (
                    1,
                    [] (const fw::log_record_t &log) {
                        return log.message.starts_with ("shutdown_pending");
                    },
                    5s)
                  .empty ();
    }

    // Job memory in use, which includes the replies that wait.
    std::uint64_t job_memory ()
    {
        return fw::detail::app_test_access_t::application_jobs (_app)->memory_bytes_in_use ();
    }

    fw::termination_result_t shutdown (std::chrono::milliseconds deadline)
    {
        return _app.shutdown (deadline).result ().value ();
    }

    const std::shared_ptr<reply_wait_state_t> state;

  private:
    log_record_capture_t _logs;
    dispatch_error_capture_t _errors;
    fw::app_t _app;
    std::optional<fw::service_provider_t> _services;
    std::optional<running_app_t> _running;
};

class live_client_t
{
  public:
    explicit live_client_t (const std::string &endpoint) : _app (fw::app_t::create ())
    {
        _app.add_zlink_framework ([endpoint] (fw::zlink_framework_options_t &options) {
            options.add_client_server_channel (reply_wait_channel).client ().connect (endpoint);
        });
        _services.emplace (_app.advanced ().services ().build_provider ());
        _running.emplace (_app);
    }

    bool wait_ready ()
    {
        return _running->wait_ready () && wait_until ([&] {
                   return _services->get_required<fw::client_server_runtime_t> ().is_ready (
                     reply_wait_channel);
               });
    }

    // Sends requests one after another. All of them share one deadline, so a Server that is
    // blocked ends one of them with DeadlineExceeded. Returns how many were answered.
    int answered_requests (int count)
    {
        auto &channels = _services->get_required<fw::channel_client_t> ();
        const auto started = std::chrono::steady_clock::now ();
        const auto deadline = started + reply_wait_progress_limit;
        for (int index = 0; index < count; ++index) {
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
              deadline - std::chrono::steady_clock::now ());
            if (remaining <= 0ms)
                return index;
            const auto sent = std::chrono::steady_clock::now ();
            auto pending =
              channels.request_to_channel (reply_wait_channel, cs_echo_request_t{index, "live"})
                .timeout (remaining)
                .async<cs_echo_reply_t> ();
            const auto result = pending.result_for (remaining + 5s);
            const bool answered = result && *result && result->value ().seq == index;
            std::fprintf (stderr, "OUT: live request %d %s in %lld ms (total %lld ms)\n", index,
                          answered ? "answered" : "NOT answered", elapsed_ms (sent),
                          elapsed_ms (started));
            if (!answered)
                return index;
        }
        return count;
    }

    fw::request_task_t<cs_echo_reply_t> request (int index, std::chrono::milliseconds timeout)
    {
        return _services->get_required<fw::channel_client_t> ()
          .request_to_channel (reply_wait_channel, cs_echo_request_t{index, "live"})
          .timeout (timeout)
          .async<cs_echo_reply_t> ();
    }

  private:
    fw::app_t _app;
    std::optional<fw::service_provider_t> _services;
    std::optional<running_app_t> _running;
};

// One of two hosts that are Server of their own channel and Client of the other one.
class mutual_host_t
{
  public:
    mutual_host_t (const std::shared_ptr<fw::runtime::in_memory_location_store_t> &store,
                   const std::string &channel,
                   int port,
                   std::string peer_channel,
                   int peer_port,
                   std::size_t reply_bytes) :
        _peer_channel (std::move (peer_channel)),
        _state (std::make_shared<reply_wait_state_t> (reply_bytes)),
        _app (fw::app_t::create ())
    {
        _app.add_zlink_framework ([=, this] (fw::zlink_framework_options_t &options) {
            options.configure_core_hwm ().set_core_hwm_memory_limit_bytes (small_memory_limit);
            options.configure_network ().set_bind_host ("127.0.0.1");
            options.configure_network ().set_advertise_host (
              std::optional<std::string> ("127.0.0.1"));
            if (store)
                options.add_location_store (store);
            options.services ().add_factory<reply_wait_state_t> (
              [state = _state] (fw::service_provider_t &) { return state; },
              fw::service_lifetime_t::singleton);
            options.add_client_server_channel (channel)
              .server ()
              .listen (static_cast<std::uint16_t> (port))
              .add_request_handler<reply_wait_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
            auto client = options.add_client_server_channel (_peer_channel).client ();
            if (!store)
                client.connect ("tcp://127.0.0.1:" + std::to_string (peer_port));
        });
        _services.emplace (_app.advanced ().services ().build_provider ());
        _running.emplace (_app);
    }

    bool wait_ready ()
    {
        return _running->wait_ready () && wait_until ([&] {
                   return _services->get_required<fw::client_server_runtime_t> ().is_ready (
                     _peer_channel);
               });
    }

    void request (int count)
    {
        auto &channels = _services->get_required<fw::channel_client_t> ();
        for (int index = 0; index < count; ++index)
            _pending.push_back (
              channels.request_to_channel (_peer_channel, cs_echo_request_t{index, "mutual"})
                .timeout (60s)
                .async<cs_echo_reply_t> ());
    }

    int answered ()
    {
        int count = 0;
        for (auto &pending : _pending) {
            const auto result = pending.result_for (65s);
            if (result && *result && result->value ().server_tag.size () == _state->reply_bytes)
                ++count;
        }
        _pending.clear ();
        return count;
    }

  private:
    const std::string _peer_channel;
    const std::shared_ptr<reply_wait_state_t> _state;
    fw::app_t _app;
    std::optional<fw::service_provider_t> _services;
    std::optional<running_app_t> _running;
    std::vector<fw::request_task_t<cs_echo_reply_t>> _pending;
};

int unused_local_port ()
{
    zlink::context_t context;
    zlink::router_socket_t router (context);
    router.options ().linger (0ms);
    router.bind ("tcp://127.0.0.1:0");
    const auto endpoint = router.options ().last_endpoint ();
    const auto port = std::stoi (endpoint.substr (endpoint.rfind (':') + 1));
    router.close ();
    return port;
}

struct arrivals_t
{
    struct reply_t
    {
        int index = 0;
        bool delivered = false;
        messaging::message_kind_t kind = messaging::message_kind_t::error;
        std::string error_code;
    };

    std::size_t count ()
    {
        std::lock_guard lock (mutex);
        return replies.size ();
    }

    std::vector<reply_t> wait_for (std::size_t expected, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        (void) changed.wait_for (lock, timeout, [&] { return replies.size () >= expected; });
        return replies;
    }

    std::mutex mutex;
    std::condition_variable changed;
    std::vector<reply_t> replies;
};

// Without a continuation scheduler the binding resumes this observer on the thread that drains the
// socket's completions, so the arrivals keep the order of the connection.
struct arrival_observer_t
{
    struct promise_type
    {
        arrival_observer_t get_return_object () noexcept { return {}; }
        std::suspend_never initial_suspend () noexcept { return {}; }
        std::suspend_never final_suspend () noexcept { return {}; }
        void return_void () noexcept {}
        void unhandled_exception () noexcept { std::terminate (); }
    };
};

arrival_observer_t observe_arrival (zlink::async_result_t<std::vector<zlink::message_t>> pending,
                                    int index,
                                    std::shared_ptr<arrivals_t> arrivals)
{
    arrivals_t::reply_t reply{.index = index};
    try {
        const auto parts = co_await std::move (pending);
        const auto wire = protocol::decode_record (parts, protocol::record_kind_t::channel);
        const auto header = messaging::envelope_codec_t{}.decode_header (wire.head, false);
        if (header) {
            reply.delivered = true;
            reply.kind = header.value ().kind;
            reply.error_code = std::string (header.value ().error_code.value_or (""));
        }
    }
    catch (const std::exception &) {
    }
    std::lock_guard lock (arrivals->mutex);
    arrivals->replies.push_back (std::move (reply));
    arrivals->changed.notify_all ();
}

class stalled_client_t
{
  public:
    explicit stalled_client_t (const std::string &endpoint, const std::string &rid = {}) :
        _dealer (_context),
        _monitor (_dealer.monitor_open (zlink::monitor_event::connection_ready)),
        _completions (std::in_place, _dealer)
    {
        _dealer.options ().linger (0ms);
        if (!rid.empty ())
            _dealer.set_routing_id (zlink::routing_id_t::from (rid));
        _dealer.connect (endpoint);
        connected = wait_for_monitor (_monitor, zlink::monitor_event::connection_ready);
        _dealer.set_receive_flow_state (zlink::receive_flow_state_t::paused);
    }

    ~stalled_client_t ()
    {
        _completions.reset ();
        _monitor.close ();
        _dealer.close ();
    }

    // Without a deadline no reply to the requests may be given up for its age.
    void request (int count, const std::string &channel, std::optional<std::string> deadline = {})
    {
        for (int index = 0; index < count; ++index)
            request_one (index, channel, deadline);
    }

    void
    request_one (int index, const std::string &channel, std::optional<std::string> deadline = {})
    {
        messaging::envelope_header_t header;
        header.kind = messaging::message_kind_t::request;
        header.channel_name = channel;
        header.message_name = cs_echo_request_t::packet_name;
        header.content_type = "application/json";
        header.correlation_id = "stalled-" + std::to_string (index);
        if (deadline)
            header.deadline = messaging::header_text_t (*deadline);
        const auto body = zlink::message_t::from (R"({"seq":)" + std::to_string (index)
                                                  + R"(,"payload":"stalled"})");
        auto record = messaging::envelope_codec_t{}.encode_channel_record (header, body.bytes ());
        (void) observe_arrival (_dealer.request ().message (record).timeout (60s).async ().reply,
                                index, arrivals);
    }

    void resume () { _dealer.set_receive_flow_state (zlink::receive_flow_state_t::running); }

    bool connected = false;
    const std::shared_ptr<arrivals_t> arrivals = std::make_shared<arrivals_t> ();

  private:
    zlink::context_t _context;
    zlink::dealer_socket_t _dealer;
    zlink::socket_monitor_t _monitor;
    std::optional<fw::test::completion_poller_driver_t> _completions;
};

class ClientServerReplyWait : public ::testing::TestWithParam<bool>
{
};

// §9: large replies requested together all arrive in a process that is both Client and Server.
TEST_P (ClientServerReplyWait, LargeRepliesInOneProcessAllArrive)
{
    constexpr int request_count = 256;
    constexpr std::size_t reply_bytes = 1024 * 1024;
    const bool use_store = GetParam ();
    auto state = std::make_shared<reply_wait_state_t> (reply_bytes);
    auto app = fw::app_t::create ();
    app.add_zlink_framework ([use_store, state] (fw::zlink_framework_options_t &options) {
        add_reply_wait_server (options, use_store, state);
        (void) options.add_client_server_channel (reply_wait_channel).client ();
    });
    auto services = app.advanced ().services ().build_provider ();
    running_app_t running (app);
    ASSERT_TRUE (running.wait_ready ());
    ASSERT_TRUE (wait_until ([&] {
        return services.get_required<fw::client_server_runtime_t> ().is_ready (reply_wait_channel);
    }));

    auto &channels = services.get_required<fw::channel_client_t> ();
    const auto started = std::chrono::steady_clock::now ();
    std::vector<fw::request_task_t<cs_echo_reply_t>> pending;
    pending.reserve (request_count);
    for (int index = 0; index < request_count; ++index)
        pending.push_back (
          channels.request_to_channel (reply_wait_channel, cs_echo_request_t{index, "large"})
            .timeout (60s)
            .async<cs_echo_reply_t> ());

    int answered = 0;
    std::map<int, int> failures;
    for (int index = 0; index < request_count; ++index) {
        const auto result = pending[static_cast<std::size_t> (index)].result_for (65s);
        if (result && *result && result->value ().seq == index
            && result->value ().server_tag.size () == reply_bytes)
            ++answered;
        else
            ++failures[result && !*result ? static_cast<int> (result->error_kind ()) : -1];
    }
    std::fprintf (stderr, "OUT: large replies: %d of %d in %lld ms, handlers %zu\n", answered,
                  request_count, elapsed_ms (started), state->entered ());
    for (const auto &[kind, count] : failures)
        std::fprintf (stderr, "OUT: large replies: %d failed with error kind %d\n", count, kind);
    EXPECT_EQ (request_count, answered);
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
TEST_P (ClientServerReplyWait, LateReplyPrecedesNoDropPublisherContextShutdown)
{
    std::atomic_int submitted{0};
    std::atomic_int submitted_at_shutdown{-1};
    fw::test::scope_exit_t reset ([] {
        fw::detail::after_server_reply_submission = {};
        fw::detail::before_publisher_context_shutdown = {};
    });
    fw::detail::after_server_reply_submission = [&] { ++submitted; };
    fw::detail::before_publisher_context_shutdown = [&] {
        submitted_at_shutdown.store (submitted.load ());
    };
    reply_wait_server_t server (GetParam (), 16, 0, true);
    ASSERT_TRUE (server.wait_ready ());
    live_client_t live (server.endpoint ());
    ASSERT_TRUE (live.wait_ready ());
    server.state->hold (true);
    [[maybe_unused]] auto pending = live.request (42, 10s);
    const bool entered = server.state->wait_entered (1, 5s);
    if (!entered)
        server.state->hold (false);
    ASSERT_TRUE (entered);
    auto stopping = std::async (std::launch::async, [&] { return server.shutdown (100ms); });
    const bool expired = server.wait_for_deadline ();
    server.state->hold (false);
    ASSERT_TRUE (expired);
    EXPECT_EQ (fw::termination_reason_t::deadline_exceeded, stopping.get ().reason);
    EXPECT_EQ (1, submitted_at_shutdown.load ());
    EXPECT_EQ (1, submitted.load ());
}
#endif

// §9: while one Client takes no replies, the handlers keep running and other Clients are answered.
TEST_P (ClientServerReplyWait, HandlerRepliesToStalledClientBlockNobody)
{
    // Many more than the handler threads, so that blocked threads cannot reach the last one.
    constexpr int stalled_requests = 128;
    reply_wait_server_t server (GetParam ());
    ASSERT_TRUE (server.wait_ready ());
    live_client_t live (server.endpoint ());
    ASSERT_TRUE (live.wait_ready ());
    ASSERT_EQ (1, live.answered_requests (1));
    const auto entered_before = server.state->entered ();

    stalled_client_t stalled (server.endpoint ());
    ASSERT_TRUE (stalled.connected);
    const auto started = std::chrono::steady_clock::now ();
    stalled.request (stalled_requests, reply_wait_channel);
    ASSERT_TRUE (server.state->wait_entered (entered_before + 1, 5s));

    EXPECT_EQ (10, live.answered_requests (10)) << "another Client waited for the stalled one";
    const auto expected_entries = entered_before + stalled_requests + 10;
    const bool all_entered =
      server.state->wait_entered (expected_entries, reply_wait_progress_limit);
    std::fprintf (stderr, "OUT: handlers entered %zu of %d in %lld ms\n",
                  server.state->entered () - entered_before, stalled_requests + 10,
                  elapsed_ms (started));
    EXPECT_TRUE (all_entered) << "handler threads waited for the stalled Client";
    EXPECT_EQ (0u, stalled.arrivals->count ()) << "the stalled Client was not stalled";
}

// §9 and §5.4: the receiving thread refuses requests of a stalled Client and keeps receiving.
TEST_P (ClientServerReplyWait, RefusalsToStalledClientDoNotBlockReceive)
{
    constexpr int refused_requests = 20;
    reply_wait_server_t server (GetParam ());
    ASSERT_TRUE (server.wait_ready ());
    live_client_t live (server.endpoint ());
    ASSERT_TRUE (live.wait_ready ());
    ASSERT_EQ (1, live.answered_requests (1));

    stalled_client_t stalled (server.endpoint ());
    ASSERT_TRUE (stalled.connected);
    const auto started = std::chrono::steady_clock::now ();
    stalled.request (refused_requests, "another-channel");
    ASSERT_LE (1u, server.wait_refused (1, 5s));

    EXPECT_EQ (10, live.answered_requests (10)) << "the receiving thread waited for a refusal";
    const auto refused = server.wait_refused (refused_requests, reply_wait_progress_limit);
    std::fprintf (stderr, "OUT: refused %zu of %d in %lld ms\n", refused, refused_requests,
                  elapsed_ms (started));
    EXPECT_EQ (static_cast<std::size_t> (refused_requests), refused)
      << "the receiving thread waited for the stalled Client";
    EXPECT_EQ (0u, stalled.arrivals->count ()) << "the stalled Client was not stalled";
}

// §9: the waiting replies arrive once each and in the order the Server submitted them. One thread
// receives and refuses these requests in turn, so the order of submission is the request order.
TEST_P (ClientServerReplyWait, RefusalsArriveInOrderAfterResume)
{
    constexpr int refused_requests = 8;
    reply_wait_server_t server (GetParam ());
    ASSERT_TRUE (server.wait_ready ());
    stalled_client_t stalled (server.endpoint ());
    ASSERT_TRUE (stalled.connected);
    const auto started = std::chrono::steady_clock::now ();
    stalled.request (refused_requests, "another-channel");
    ASSERT_EQ (static_cast<std::size_t> (refused_requests),
               server.wait_refused (refused_requests, 20s));
    std::fprintf (stderr, "OUT: all %d refusals submitted in %lld ms\n", refused_requests,
                  elapsed_ms (started));
    ASSERT_EQ (0u, stalled.arrivals->count ()) << "the stalled Client was not stalled";

    stalled.resume ();
    const auto replies = stalled.arrivals->wait_for (refused_requests, 5s);
    std::vector<int> order;
    for (const auto &reply : replies) {
        EXPECT_TRUE (reply.delivered);
        EXPECT_EQ ("protocol_error", reply.error_code);
        order.push_back (reply.index);
    }
    std::vector<int> submitted (refused_requests);
    std::iota (submitted.begin (), submitted.end (), 0);
    EXPECT_EQ (submitted, order);
}

// §9: handler replies arrive in the order the Server submitted them. Each request is sent only
// after the reply before it waits, so the order of submission is the request order here too.
TEST_P (ClientServerReplyWait, HandlerRepliesArriveInOrderAfterResume)
{
    constexpr int stalled_requests = 32;
    reply_wait_server_t server (GetParam ());
    ASSERT_TRUE (server.wait_ready ());
    stalled_client_t stalled (server.endpoint ());
    ASSERT_TRUE (stalled.connected);
    std::vector<int> submitted;
    for (int index = 0; index < stalled_requests; ++index) {
        // The job memory of the request itself comes back before its handler starts.
        const auto before = server.job_memory ();
        stalled.request_one (index, reply_wait_channel);
        ASSERT_TRUE (server.state->wait_entered (static_cast<std::size_t> (index) + 1, 5s));
        ASSERT_TRUE (wait_until ([&] { return server.job_memory () >= before + job_overhead; }))
          << "the reply does not wait";
        submitted.push_back (index);
    }
    ASSERT_EQ (0u, stalled.arrivals->count ()) << "the stalled Client was not stalled";

    stalled.resume ();
    std::vector<int> order;
    for (const auto &reply : stalled.arrivals->wait_for (stalled_requests, 5s)) {
        EXPECT_EQ (messaging::message_kind_t::response, reply.kind);
        order.push_back (reply.index);
    }
    EXPECT_EQ (submitted, order);
}

// §9: handler threads and the receiving thread submit replies to one Client at the same time,
// while its queue fills and while it empties. Each request gets its own reply once.
TEST_P (ClientServerReplyWait, HandlerRepliesAndRefusalsTogetherArriveOnceEach)
{
    constexpr int stalled_requests = 256;
    reply_wait_server_t server (GetParam ());
    ASSERT_TRUE (server.wait_ready ());
    stalled_client_t stalled (server.endpoint ());
    ASSERT_TRUE (stalled.connected);
    const auto request = [&] (int from, int to) {
        for (int index = from; index < to; ++index)
            stalled.request_one (index, index % 2 == 0 ? reply_wait_channel : "another-channel");
    };
    request (0, stalled_requests / 2);
    ASSERT_TRUE (server.state->wait_entered (1, 5s));
    ASSERT_LE (1u, server.wait_refused (1, 5s));
    ASSERT_EQ (0u, stalled.arrivals->count ()) << "the stalled Client was not stalled";
    stalled.resume ();
    request (stalled_requests / 2, stalled_requests);

    (void) stalled.arrivals->wait_for (stalled_requests, 20s);
    // A reply that came twice would come within this time.
    const auto replies = stalled.arrivals->wait_for (stalled_requests + 1, 300ms);
    EXPECT_EQ (static_cast<std::size_t> (stalled_requests), replies.size ());
    std::set<int> answered;
    for (const auto &reply : replies) {
        EXPECT_TRUE (reply.delivered) << reply.index;
        EXPECT_TRUE (answered.insert (reply.index).second) << reply.index;
        EXPECT_EQ (reply.index % 2 == 0 ? "" : "protocol_error", reply.error_code) << reply.index;
    }
    EXPECT_EQ (static_cast<std::size_t> (stalled_requests), answered.size ());
}

// §9: handlers run on several threads, so only the arrival of every reply is checked here.
TEST_P (ClientServerReplyWait, HandlerRepliesArriveOnceEachAfterResume)
{
    // When the last handler starts, a Server that gives a blocked reply up has dropped most.
    constexpr int stalled_requests = 64;
    reply_wait_server_t server (GetParam ());
    ASSERT_TRUE (server.wait_ready ());
    stalled_client_t stalled (server.endpoint ());
    ASSERT_TRUE (stalled.connected);
    const auto started = std::chrono::steady_clock::now ();
    stalled.request (stalled_requests, reply_wait_channel);
    ASSERT_TRUE (server.state->wait_entered (stalled_requests, 40s));
    std::fprintf (stderr, "OUT: all %d handlers entered in %lld ms\n", stalled_requests,
                  elapsed_ms (started));
    ASSERT_EQ (0u, stalled.arrivals->count ()) << "the stalled Client was not stalled";
    EXPECT_TRUE (
      wait_until ([&] { return server.job_memory () >= stalled_requests * job_overhead; }))
      << "waiting replies have to count as job memory";

    stalled.resume ();
    const auto replies = stalled.arrivals->wait_for (stalled_requests, 5s);
    EXPECT_TRUE (wait_until ([&] { return server.job_memory () == 0; }))
      << server.job_memory () << " bytes of job memory did not come back";
    std::set<int> answered;
    for (const auto &reply : replies)
        if (reply.delivered && reply.kind == messaging::message_kind_t::response)
            EXPECT_TRUE (answered.insert (reply.index).second);
    std::fprintf (stderr, "OUT: %zu of %d replies arrived after resume\n", answered.size (),
                  stalled_requests);
    EXPECT_EQ (static_cast<std::size_t> (stalled_requests), answered.size ());
}

// §9: the replies of a Client that ended are dropped with one record each.
TEST_P (ClientServerReplyWait, EndedClientDropsEachWaitingReplyOnce)
{
    constexpr int stalled_requests = 32;
    reply_wait_server_t server (GetParam ());
    ASSERT_TRUE (server.wait_ready ());
    {
        stalled_client_t stalled (server.endpoint ());
        ASSERT_TRUE (stalled.connected);
        stalled.request (stalled_requests, reply_wait_channel);
        ASSERT_TRUE (server.state->wait_entered (stalled_requests, 20s));
        EXPECT_EQ (0u, stalled.arrivals->count ()) << "the stalled Client was not stalled";
    }
    const auto dropped = [&] (std::size_t count, std::chrono::milliseconds timeout) {
        return server.wait_recorded (count, fw::dispatch_error_reason_t::stale_target,
                                     fw::dispatch_error_action_t::drop, timeout);
    };
    EXPECT_EQ (static_cast<std::size_t> (stalled_requests), dropped (stalled_requests, 10s));
    EXPECT_EQ (static_cast<std::size_t> (stalled_requests), dropped (stalled_requests + 1, 300ms));
    EXPECT_EQ (0u, server.job_memory ()) << "the job memory of a dropped reply has to come back";
}

// §9: an expired reply becomes a small error at any place of the queue, and the Client gets it.
TEST_P (ClientServerReplyWait, ExpiredRepliesBecomeDeadlineExceeded)
{
    constexpr int stalled_requests = 16;
    reply_wait_server_t server (GetParam ());
    ASSERT_TRUE (server.wait_ready ());
    stalled_client_t stalled (server.endpoint ());
    ASSERT_TRUE (stalled.connected);
    const auto at =
      std::chrono::floor<std::chrono::seconds> (std::chrono::system_clock::now () + 2s);
    const auto day = std::chrono::floor<std::chrono::days> (at);
    const std::chrono::year_month_day date{day};
    const std::chrono::hh_mm_ss time{at - day};
    char text[32];
    std::snprintf (text, sizeof (text), "%04d-%02u-%02uT%02d:%02d:%02dZ",
                   static_cast<int> (date.year ()), static_cast<unsigned> (date.month ()),
                   static_cast<unsigned> (date.day ()), static_cast<int> (time.hours ().count ()),
                   static_cast<int> (time.minutes ().count ()),
                   static_cast<int> (time.seconds ().count ()));
    stalled.request (stalled_requests, reply_wait_channel, std::string (text));
    ASSERT_TRUE (server.state->wait_entered (stalled_requests, 20s));

    EXPECT_EQ (static_cast<std::size_t> (stalled_requests),
               server.wait_recorded (stalled_requests, fw::dispatch_error_reason_t::backpressure,
                                     fw::dispatch_error_action_t::reply_error, 10s));
    ASSERT_EQ (0u, stalled.arrivals->count ()) << "the stalled Client was not stalled";
    stalled.resume ();
    const auto replies = stalled.arrivals->wait_for (stalled_requests, 5s);
    EXPECT_EQ (static_cast<std::size_t> (stalled_requests), replies.size ());
    for (const auto &reply : replies)
        EXPECT_EQ ("deadline_exceeded", reply.error_code);
}

// §9: a new connection of the same RID does not wait for the replies of the old one.
TEST_P (ClientServerReplyWait, NewConnectionOfTheSameRidIsAnsweredAtOnce)
{
    constexpr int stalled_requests = 32;
    reply_wait_server_t server (GetParam ());
    ASSERT_TRUE (server.wait_ready ());
    auto old_client = std::make_unique<stalled_client_t> (server.endpoint (), "same-rid");
    ASSERT_TRUE (old_client->connected);
    old_client->request (stalled_requests, reply_wait_channel);
    ASSERT_TRUE (server.state->wait_entered (stalled_requests, 20s));
    old_client.reset ();

    stalled_client_t new_client (server.endpoint (), "same-rid");
    ASSERT_TRUE (new_client.connected);
    new_client.resume ();
    new_client.request (1, reply_wait_channel);
    const auto replies = new_client.arrivals->wait_for (1, 5s);
    ASSERT_EQ (1u, replies.size ());
    EXPECT_TRUE (replies[0].delivered);
    EXPECT_EQ (messaging::message_kind_t::response, replies[0].kind);
}

// §6 and §9: a graceful stop sends the waiting replies and then does not wait for its deadline.
TEST_P (ClientServerReplyWait, GracefulStopSendsWaitingRepliesAndEndsEarly)
{
    constexpr int stalled_requests = 32;
    reply_wait_server_t server (GetParam ());
    ASSERT_TRUE (server.wait_ready ());
    stalled_client_t stalled (server.endpoint ());
    ASSERT_TRUE (stalled.connected);
    stalled.request (stalled_requests, reply_wait_channel);
    ASSERT_TRUE (server.state->wait_entered (stalled_requests, 20s));

    const auto started = std::chrono::steady_clock::now ();
    auto stopping = std::async (std::launch::async, [&] { return server.shutdown (30s); });
    EXPECT_EQ (std::future_status::timeout, stopping.wait_for (500ms))
      << "the stop did not wait for the replies";
    ASSERT_EQ (0u, stalled.arrivals->count ()) << "the stalled Client was not stalled";
    stalled.resume ();
    const auto replies = stalled.arrivals->wait_for (stalled_requests, 10s);
    const auto delivered = std::count_if (replies.begin (), replies.end (),
                                          [] (const auto &reply) { return reply.delivered; });
    EXPECT_EQ (stalled_requests, delivered);
    EXPECT_EQ (fw::termination_outcome_t::stopped, stopping.get ().outcome);
    std::fprintf (stderr, "OUT: graceful stop in %lld ms\n", elapsed_ms (started));
    EXPECT_LT (elapsed_ms (started), 15000);
}

// §9: replies that still wait at the shutdown deadline are dropped with one record each.
TEST_P (ClientServerReplyWait, ShutdownDeadlineDropsEachWaitingReplyOnce)
{
    constexpr int stalled_requests = 32;
    reply_wait_server_t server (GetParam ());
    ASSERT_TRUE (server.wait_ready ());
    stalled_client_t stalled (server.endpoint ());
    ASSERT_TRUE (stalled.connected);
    stalled.request (stalled_requests, reply_wait_channel);
    ASSERT_TRUE (server.state->wait_entered (stalled_requests, 20s));

    const auto started = std::chrono::steady_clock::now ();
    const auto result = server.shutdown (1s);
    std::fprintf (stderr, "OUT: stop at the deadline in %lld ms\n", elapsed_ms (started));
    EXPECT_EQ (fw::termination_outcome_t::force_stopped, result.outcome);
    EXPECT_GE (elapsed_ms (started), 900);
    EXPECT_LT (elapsed_ms (started), 10000);
    EXPECT_EQ (static_cast<std::size_t> (stalled_requests),
               server.wait_recorded (stalled_requests + 1, fw::dispatch_error_reason_t::shutdown,
                                     fw::dispatch_error_action_t::drop, 500ms));
}

// §9: waiting replies alone fill the job memory, a handler that ends after that still replies, and
// the host receives again once the Client takes the replies.
TEST_P (ClientServerReplyWait, WaitingRepliesFillTheMemoryLimitAndDrainAfterResume)
{
    // One waiting reply is over the limit: 4 KiB + 600 KiB x 2.
    constexpr std::size_t reply_bytes = 600 * 1024;
    constexpr int stalled_requests = 12;
    reply_wait_server_t server (GetParam (), reply_bytes, small_memory_limit);
    ASSERT_TRUE (server.wait_ready ());
    live_client_t live (server.endpoint ());
    ASSERT_TRUE (live.wait_ready ());
    ASSERT_EQ (1, live.answered_requests (1));
    const auto entered_before = server.state->entered ();

    stalled_client_t stalled (server.endpoint ());
    ASSERT_TRUE (stalled.connected);
    server.state->hold (true);
    stalled.request (stalled_requests, reply_wait_channel);
    // Two handlers that run together: the reply of one fills the memory before the other replies.
    const bool two_entered = server.state->wait_entered (entered_before + 2, 10s);
    server.state->hold (false);
    ASSERT_TRUE (two_entered);
    std::this_thread::sleep_for (500ms);

    auto pending = live.request (100, 60s);
    EXPECT_FALSE (pending.result_for (1s).has_value ()) << "the host received above its limit";
    std::fprintf (stderr, "OUT: handlers entered at the limit: %zu\n",
                  server.state->entered () - entered_before);
    ASSERT_EQ (0u, stalled.arrivals->count ()) << "the stalled Client was not stalled";

    stalled.resume ();
    const auto replies = stalled.arrivals->wait_for (stalled_requests, 20s);
    const auto delivered = std::count_if (replies.begin (), replies.end (), [] (const auto &reply) {
        return reply.delivered && reply.kind == messaging::message_kind_t::response;
    });
    EXPECT_EQ (stalled_requests, delivered);
    const auto result = pending.result_for (20s);
    EXPECT_TRUE (result && *result) << "the host did not receive again";
}

// §9: two hosts answer each other with far more than their job memory. Both Clients keep taking
// replies, so every request ends.
TEST_P (ClientServerReplyWait, TwoHostsOverTheirMemoryLimitAnswerEachOther)
{
    constexpr int request_count = 128;
    constexpr std::size_t reply_bytes = 256 * 1024;
    const auto store =
      GetParam () ? std::make_shared<fw::runtime::in_memory_location_store_t> () : nullptr;
    const int left_port = unused_local_port ();
    const int right_port = unused_local_port ();
    ASSERT_NE (left_port, right_port);
    mutual_host_t left (store, "mutual-left", left_port, "mutual-right", right_port, reply_bytes);
    mutual_host_t right (store, "mutual-right", right_port, "mutual-left", left_port, reply_bytes);
    ASSERT_TRUE (left.wait_ready ());
    ASSERT_TRUE (right.wait_ready ());

    const auto started = std::chrono::steady_clock::now ();
    left.request (request_count);
    right.request (request_count);
    EXPECT_EQ (request_count, left.answered ());
    EXPECT_EQ (request_count, right.answered ());
    std::fprintf (stderr, "OUT: two hosts answered each other in %lld ms\n", elapsed_ms (started));
}

INSTANTIATE_TEST_SUITE_P (Servers,
                          ClientServerReplyWait,
                          ::testing::Values (false, true),
                          [] (const auto &info) { return info.param ? "Store" : "Manual"; });

} // namespace
