/* SPDX-License-Identifier: Elastic-2.0 */

// Spec 03-client-server-channel.ko.md §5.4 and §9 "보낼 자리를 기다리는 reply":
// a reply that has no room waits in the Framework and blocks no thread.
//
// The Client that takes no replies is a raw binding DEALER in the PAUSED receive-flow state, the
// state a Framework Client enters when its own job queue is full. The PAUSED control and the
// requests use one connection in order, so the Server knows the state before the first request.

#include "client_server_single_dealer_test_support.hpp"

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
        std::lock_guard lock (_mutex);
        ++_entered;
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
    explicit reply_wait_server_t (bool use_store) :
        state (std::make_shared<reply_wait_state_t> (16)), _app (fw::app_t::create ())
    {
        _logs.attach (_app.logging (), fw::log_level_t::error);
        _app.add_zlink_framework ([use_store, state = state] (auto &options) {
            add_reply_wait_server (options, use_store, state);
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

    const std::shared_ptr<reply_wait_state_t> state;

  private:
    log_record_capture_t _logs;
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
            std::fprintf (stderr, "[reply-wait] live request %d %s in %lld ms (total %lld ms)\n",
                          index, answered ? "answered" : "NOT answered", elapsed_ms (sent),
                          elapsed_ms (started));
            if (!answered)
                return index;
        }
        return count;
    }

  private:
    fw::app_t _app;
    std::optional<fw::service_provider_t> _services;
    std::optional<running_app_t> _running;
};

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
    explicit stalled_client_t (const std::string &endpoint) :
        _dealer (_context),
        _monitor (_dealer.monitor_open (zlink::monitor_event::connection_ready)),
        _completions (std::in_place, _dealer)
    {
        _dealer.options ().linger (0ms);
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

    // The requests carry no deadline, so no reply to them may be given up for its age.
    void request (int count, const std::string &channel)
    {
        for (int index = 0; index < count; ++index) {
            auto record = make_channel_record (
              messaging::message_kind_t::request, channel, cs_echo_request_t::packet_name,
              R"({"seq":)" + std::to_string (index) + R"(,"payload":"stalled"})",
              "stalled-" + std::to_string (index));
            (void) observe_arrival (
              _dealer.request ().message (record).timeout (60s).async ().reply, index, arrivals);
        }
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
    std::fprintf (stderr, "[reply-wait] large replies: %d of %d in %lld ms, handlers %zu\n",
                  answered, request_count, elapsed_ms (started), state->entered ());
    for (const auto &[kind, count] : failures)
        std::fprintf (stderr, "[reply-wait] large replies: %d failed with error kind %d\n", count,
                      kind);
    EXPECT_EQ (request_count, answered);
}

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
    std::fprintf (stderr, "[reply-wait] handlers entered %zu of %d in %lld ms\n",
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
    std::fprintf (stderr, "[reply-wait] refused %zu of %d in %lld ms\n", refused, refused_requests,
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
    std::fprintf (stderr, "[reply-wait] all %d refusals submitted in %lld ms\n", refused_requests,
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
    std::fprintf (stderr, "[reply-wait] all %d handlers entered in %lld ms\n", stalled_requests,
                  elapsed_ms (started));
    ASSERT_EQ (0u, stalled.arrivals->count ()) << "the stalled Client was not stalled";

    stalled.resume ();
    const auto replies = stalled.arrivals->wait_for (stalled_requests, 5s);
    std::set<int> answered;
    for (const auto &reply : replies)
        if (reply.delivered && reply.kind == messaging::message_kind_t::response)
            EXPECT_TRUE (answered.insert (reply.index).second);
    std::fprintf (stderr, "[reply-wait] %zu of %d replies arrived after resume\n", answered.size (),
                  stalled_requests);
    EXPECT_EQ (static_cast<std::size_t> (stalled_requests), answered.size ());
}

INSTANTIATE_TEST_SUITE_P (Servers,
                          ClientServerReplyWait,
                          ::testing::Values (false, true),
                          [] (const auto &info) { return info.param ? "Store" : "Manual"; });

} // namespace
