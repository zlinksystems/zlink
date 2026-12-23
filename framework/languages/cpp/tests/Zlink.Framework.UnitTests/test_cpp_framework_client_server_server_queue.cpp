/* SPDX-License-Identifier: Elastic-2.0 */

#include "client_server_single_dealer_test_support.hpp"
#include "runtime/channels/channel_host_service_test_access.hpp"
#include "scope_exit.hpp"
#include <zlink/socket/api.h>

#include <array>

namespace
{

struct queue_behavior_state_t
{
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<int> executed_requests;
    std::vector<int> executed_sends;
    bool throw_on_negative = false;
    bool block_first_request = false;
    bool first_request_entered = false;
    bool release_blocked = false;
    bool hold_all_requests = false;
    int held_entered_count = 0;

    void wait_first_entered (std::chrono::milliseconds timeout = 5s)
    {
        std::unique_lock lock (mutex);
        ASSERT_TRUE (changed.wait_for (lock, timeout, [&] { return first_request_entered; }));
    }

    void wait_request_count (std::size_t count, std::chrono::milliseconds timeout = 5s)
    {
        std::unique_lock lock (mutex);
        ASSERT_TRUE (
          changed.wait_for (lock, timeout, [&] { return executed_requests.size () >= count; }));
    }

    void wait_send_count (std::size_t count, std::chrono::milliseconds timeout = 5s)
    {
        std::unique_lock lock (mutex);
        ASSERT_TRUE (
          changed.wait_for (lock, timeout, [&] { return executed_sends.size () >= count; }));
    }

    void release ()
    {
        std::lock_guard lock (mutex);
        release_blocked = true;
        changed.notify_all ();
    }
};

struct queue_behavior_request_handler_t
{
    using request_type = cs_echo_request_t;
    using reply_type = cs_echo_reply_t;
    explicit queue_behavior_request_handler_t (queue_behavior_state_t &state) : state (state) {}

    cs_echo_reply_t handle (const cs_echo_request_t &req)
    {
        bool should_throw = false;
        {
            std::unique_lock lock (state.mutex);
            state.executed_requests.push_back (req.seq);
            should_throw = state.throw_on_negative && req.seq < 0;
            const bool should_block = (state.block_first_request && !state.first_request_entered)
                                      || state.hold_all_requests;
            if (should_block) {
                state.first_request_entered = true;
                ++state.held_entered_count;
                state.changed.notify_all ();
                state.changed.wait (lock, [&] { return state.release_blocked; });
            } else {
                state.changed.notify_all ();
            }
        }
        if (should_throw)
            throw std::runtime_error ("injected request handler exception");
        return cs_echo_reply_t{req.seq, "srv", req.payload.size ()};
    }

    queue_behavior_state_t &state;
};

struct queue_behavior_send_handler_t
{
    using message_type = cs_oneway_t;
    explicit queue_behavior_send_handler_t (queue_behavior_state_t &state) : state (state) {}

    void handle (const cs_oneway_t &msg)
    {
        bool should_throw = false;
        {
            std::lock_guard lock (state.mutex);
            state.executed_sends.push_back (msg.seq);
            should_throw = state.throw_on_negative && msg.seq < 0;
        }
        state.changed.notify_all ();
        if (should_throw)
            throw std::runtime_error ("injected send handler exception");
    }

    queue_behavior_state_t &state;
};

// Blocking filter used to hold a permit inside the handler pipeline before first instruction.
struct permit_gate_state_t
{
    std::mutex mutex;
    std::condition_variable changed;
    bool entered = false;
    fw::task_completion_source_t<void> release_gate;

    void wait_entered (std::chrono::milliseconds timeout = 5s)
    {
        std::unique_lock lock (mutex);
        ASSERT_TRUE (changed.wait_for (lock, timeout, [&] { return entered; }));
    }

    void release () { release_gate.complete (fw::result_t<void>::success ()); }
};

struct permit_gate_filter_t
{
    explicit permit_gate_filter_t (permit_gate_state_t &state) : state (state) {}

    fw::task_t<void> invoke (const fw::handler_filter_context_t &, fw::handler_next_t next)
    {
        bool first = false;
        {
            std::lock_guard lock (state.mutex);
            if (!state.entered) {
                state.entered = true;
                first = true;
            }
        }
        if (first) {
            state.changed.notify_all ();
            co_await state.release_gate.task ();
        }
        co_await next ();
    }

    permit_gate_state_t &state;
};

template <typename T> fw::task_t<T> await_native_result (zlink::async_result_t<T> pending)
{
    co_return co_await std::move (pending);
}

#if defined(__linux__)
// Calls `look` on the thread that hands a reply to Core, just before the reply leaves.
class native_reply_observer_t
{
  public:
    explicit native_reply_observer_t (std::function<void ()> look) : _look (std::move (look))
    {
        current.store (this, std::memory_order_release);
    }
    ~native_reply_observer_t () { current.store (nullptr, std::memory_order_release); }
    native_reply_observer_t (const native_reply_observer_t &) = delete;
    native_reply_observer_t &operator= (const native_reply_observer_t &) = delete;

    static void notify ()
    {
        if (auto *observer = current.load (std::memory_order_acquire))
            observer->_look ();
    }

  private:
    static inline std::atomic<native_reply_observer_t *> current{nullptr};
    std::function<void ()> _look;
};
#endif

struct rendezvous_state_t
{
    std::mutex mutex;
    std::condition_variable changed;
    int expected = 0;
    int entered = 0;
};

// Returns 1 only when every expected handler is running at the same time.
struct rendezvous_handler_t
{
    explicit rendezvous_handler_t (rendezvous_state_t &state) : state (state) {}

    int handle (const int &)
    {
        std::unique_lock lock (state.mutex);
        ++state.entered;
        state.changed.notify_all ();
        return state.changed.wait_for (lock, 5s, [&] { return state.entered >= state.expected; })
                 ? 1
                 : 0;
    }

    rendezvous_state_t &state;
};

// 1. FIFO ordering:
// - Single-worker manual server dispatches pipelined requests in exact FIFO order [0..N-1].
// - Full Manual and Store servers deliver all requests and one-way sends without loss.
TEST (ClientServerServerQueue, FifoOrderingOnManualAndStore)
{
    constexpr int kCount = 16;

    // 1a. Strict FIFO order on a single-worker manual server loop.
    {
        fw::completion_owner_t completion_owner;
        auto builder = fw::test::runtime_failure_builder ();
        builder.channel ("fifo-manual").enable_server ().bind ("tcp://127.0.0.1:0");
        auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
        auto context = std::make_shared<zlink::context_t> ();
        runtime.bind_core_context (context);
        fw::serializer_registry_t serializers;
        serializers.add<cs_echo_request_t> (
          [] (const cs_echo_request_t &v) {
              return fw::encoded_payload_t::from_string (
                nlohmann::json ({{"seq", v.seq}, {"payload", v.payload}}).dump ());
          },
          [] (const fw::encoded_payload_t &p) { return parse_echo_request (p.bytes ()); },
          "application/json");
        serializers.add<cs_echo_reply_t> (
          [] (const cs_echo_reply_t &v) {
              return fw::encoded_payload_t::from_string (
                nlohmann::json (
                  {{"seq", v.seq}, {"server_tag", v.server_tag}, {"payload_size", v.payload_size}})
                  .dump ());
          },
          [] (const fw::encoded_payload_t &p) {
              const auto j = nlohmann::json::parse (p.to_string ());
              return cs_echo_reply_t{j.value ("seq", 0), j.value ("server_tag", std::string{}),
                                     j.value ("payload_size", std::size_t{0})};
          },
          "application/json");
        runtime.bind_serializers (serializers);

        auto state = std::make_shared<queue_behavior_state_t> ();
        fw::service_collection_t services;
        services.add_factory<queue_behavior_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        auto provider = services.build_provider ();
        fw::handler_registry_t handlers;
        handlers.on_request<queue_behavior_request_handler_t, cs_echo_request_t, cs_echo_reply_t> (
          "fifo-manual", "", &queue_behavior_request_handler_t::handle,
          {.packet_name = cs_echo_request_t::packet_name});

        auto jobs = std::make_shared<fw::runtime::application_job_queue_t> (
          fw::runtime::application_job_queue_configuration_t{
            fw::application_job_queue_profile_t::balanced, std::nullopt, 1, 64});
        auto listeners = std::make_shared<fw::runtime::listener_status_registry_t> ();
        std::atomic_bool stopping{false};
        fw::runtime::manual_channel_server_test_access_t server (
          builder.message_bus (), runtime.channel_snapshots ().front (), provider, serializers,
          handlers, stopping, jobs, listeners,
          std::make_unique<fw::runtime::offload_executor_t> (1, "fifo-single-worker"));

        const auto ep =
          listeners->find (fw::listener_kind_t::client_server, "fifo-manual")->endpoint;
        zlink::dealer_socket_t dealer (*context);
        dealer.options ().linger (0ms);
        auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
        fw::test::completion_poller_driver_t completions (dealer);
        dealer.connect (ep);
        ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

        // Submit all kCount requests in order before starting the server receive loop so they
        // arrive in one FIFO batch.
        std::vector<fw::task_t<std::vector<zlink::message_t>>> replies;
        replies.reserve (kCount);
        for (int i = 0; i < kCount; ++i) {
            auto rec = make_channel_record (messaging::message_kind_t::request, "fifo-manual",
                                            cs_echo_request_t::packet_name,
                                            nlohmann::json ({{"seq", i}, {"payload", "p"}}).dump (),
                                            "fifo-" + std::to_string (i));
            auto submission = dealer.request ().message (rec).timeout (5s).async ();
            auto admitted = await_native_result (std::move (submission.admitted)).result_for (5s);
            ASSERT_TRUE (admitted && *admitted);
            replies.push_back (await_raw_reply (std::move (submission.reply)));
        }

        std::thread receiver ([&] { server.run (); });
        struct stop_guard_t
        {
            std::atomic_bool &stopping;
            fw::runtime::manual_channel_server_test_access_t &server;
            std::thread &receiver;
            ~stop_guard_t ()
            {
                stopping.store (true, std::memory_order_release);
                server.signal_activity ();
                if (receiver.joinable ())
                    receiver.join ();
            }
        } guard{stopping, server, receiver};

        for (int i = 0; i < kCount; ++i) {
            const auto reply = replies[i].result_for (5s);
            ASSERT_TRUE (reply && *reply) << "missing reply for seq=" << i;
            const auto wire =
              protocol::decode_record (reply->value (), protocol::record_kind_t::channel);
            const auto header = messaging::envelope_codec_t{}.decode_header (wire.head, false);
            ASSERT_TRUE (header);
            EXPECT_EQ ("fifo-" + std::to_string (i),
                       std::string_view (header.value ().correlation_id));
        }

        std::vector<int> expected (kCount);
        for (int i = 0; i < kCount; ++i)
            expected[i] = i;
        {
            std::lock_guard lock (state->mutex);
            EXPECT_EQ (expected, state->executed_requests);
        }
        EXPECT_TRUE (wait_until ([&] { return jobs->snapshot ().permits_in_use == 0u; }, 2s));

        mon.close ();
        dealer.close ();
    }

    // 1b. End-to-end Manual and Store delivery of sequential + pipelined requests and sends.
    for (const bool use_store : {false, true}) {
        SCOPED_TRACE (use_store ? "store" : "manual");
        auto store =
          use_store ? std::make_shared<fw::runtime::in_memory_location_store_t> () : nullptr;
        auto state = std::make_shared<queue_behavior_state_t> ();

        auto app = fw::app_t::create ();
        app.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
            if (store)
                options.add_location_store (store);
            options.services ().add_factory<queue_behavior_state_t> (
              [state] (fw::service_provider_t &) { return state; },
              fw::service_lifetime_t::singleton);
            auto ch = options.add_client_server_channel ("fifo-e2e");
            ch.server ()
              .listen ()
              .add_request_handler<queue_behavior_request_handler_t, cs_echo_request_t,
                                   cs_echo_reply_t> ()
              .add_send_handler<queue_behavior_send_handler_t, cs_oneway_t> ();
            ch.client ();
        });
        auto prov = app.advanced ().services ().build_provider ();
        running_app_t run (app);
        ASSERT_TRUE (run.wait_ready ());
        auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
        ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("fifo-e2e"); }));
        auto &channels = prov.get_required<fw::channel_client_t> ();

        for (int i = 0; i < kCount; ++i) {
            auto sent = channels.send ("fifo-e2e", cs_oneway_t{i, "ow"}).async ().result_for (5s);
            ASSERT_TRUE (sent && *sent);
        }
        for (int i = 0; i < kCount; ++i) {
            const auto res = channels.request ("fifo-e2e", cs_echo_request_t{i, "req"})
                               .timeout (5s)
                               .async<cs_echo_reply_t> ()
                               .result_for (5s);
            ASSERT_TRUE (res && *res);
            EXPECT_EQ (i, res->value ().seq);
        }
        state->wait_send_count (kCount);
        state->wait_request_count (kCount);

        std::vector<int> expected (kCount);
        for (int i = 0; i < kCount; ++i)
            expected[i] = i;
        {
            std::lock_guard lock (state->mutex);
            auto sends = state->executed_sends;
            std::sort (sends.begin (), sends.end ());
            EXPECT_EQ (expected, sends);
            EXPECT_EQ (expected, state->executed_requests);
        }
        auto &fw_runtime = prov.get_required<fw::framework_runtime_t> ();
        ASSERT_TRUE (wait_until (
          [&] { return fw_runtime.status ().capacity.application_job_queue.permits_in_use == 0u; },
          2s));
    }
}

// 2. Concurrent close and enqueue:
// Every request that succeeds MUST have executed its handler before shutdown finishes;
// every request that receives ShuttingDown/Rejected MUST NOT execute its handler;
// no handler executes after shutdown completes.
TEST (ClientServerServerQueue, ConcurrentCloseAndEnqueueExecutesOnlyAccepted)
{
    for (const bool use_store : {false, true}) {
        SCOPED_TRACE (use_store ? "store" : "manual");
        for (int round = 0; round < 5; ++round) {
            SCOPED_TRACE (round);
            auto store =
              use_store ? std::make_shared<fw::runtime::in_memory_location_store_t> () : nullptr;
            auto state = std::make_shared<queue_behavior_state_t> ();

            auto srv = fw::app_t::create ();
            srv.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
                if (store)
                    options.add_location_store (store);
                options.services ().add_factory<queue_behavior_state_t> (
                  [state] (fw::service_provider_t &) { return state; },
                  fw::service_lifetime_t::singleton);
                options.add_client_server_channel ("race-close")
                  .server ()
                  .listen ()
                  .add_request_handler<queue_behavior_request_handler_t, cs_echo_request_t,
                                       cs_echo_reply_t> ()
                  .add_send_handler<queue_behavior_send_handler_t, cs_oneway_t> ();
            });
            auto prov = srv.advanced ().services ().build_provider ();
            running_app_t run_srv (srv);
            ASSERT_TRUE (run_srv.wait_ready ());
            const auto ep = prov.get_required<fw::framework_runtime_t> ()
                              .listener_status (fw::listener_kind_t::client_server, "race-close")
                              .endpoint;

            zlink::context_t ctx;
            zlink::dealer_socket_t dealer (ctx);
            dealer.options ().linger (0ms);
            auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
            fw::test::completion_poller_driver_t completions (dealer);
            dealer.connect (ep);
            ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

            constexpr int kBurst = 24;
            std::vector<fw::task_t<std::vector<zlink::message_t>>> pending;
            pending.reserve (kBurst);

            // Launch shutdown as soon as the first request enters the server handler so shutdown
            // overlaps directly with the remaining burst enqueues.
            std::promise<void> shutdown_started;
            std::future<void> shutdown_ready = shutdown_started.get_future ();
            std::thread closer ([&] {
                state->wait_request_count (1u, 5s);
                shutdown_started.set_value ();
                auto stop_task = srv.shutdown (5s);
                const auto stopped = stop_task.result_for (5s);
                ASSERT_TRUE (stopped && *stopped);
            });

            for (int i = 0; i < kBurst; ++i) {
                auto rec = make_channel_record (
                  messaging::message_kind_t::request, "race-close", cs_echo_request_t::packet_name,
                  nlohmann::json ({{"seq", i}, {"payload", "race"}}).dump (),
                  "race-" + std::to_string (i));
                auto sub = dealer.request ().message (rec).timeout (3s).async ();
                pending.push_back (await_raw_reply (std::move (sub.reply)));
                // Also interleave one-way sends during the close race.
                auto ow = make_channel_record (
                  messaging::message_kind_t::command, "race-close", cs_oneway_t::packet_name,
                  nlohmann::json ({{"seq", i}, {"payload", "ow"}}).dump ());
                (void) dealer.send ().message (ow).async ();
            }

            if (shutdown_ready.wait_for (5s) == std::future_status::ready)
                shutdown_ready.get ();
            closer.join ();

            // Close the raw client socket after server shutdown completes so any pre-accept
            // waiter that never received a reply terminates with a lifecycle error.
            mon.close ();
            dealer.close ();

            // Snapshot executed requests immediately after shutdown finishes.
            std::set<int> executed_at_stop;
            {
                std::lock_guard lock (state->mutex);
                for (int seq : state->executed_requests) {
                    EXPECT_TRUE (executed_at_stop.insert (seq).second)
                      << "duplicate execution of seq=" << seq;
                }
            }

            std::set<int> succeeded;
            std::set<int> explicitly_rejected;
            for (int i = 0; i < kBurst; ++i) {
                const auto reply = pending[i].result_for (5s);
                ASSERT_TRUE (reply.has_value ());
                if (!*reply) {
                    EXPECT_TRUE (static_cast<bool> (reply->exception ()))
                      << "missing exception for terminated waiter seq=" << i;
                    continue; // Terminated with lifecycle/transport error after close.
                }
                const auto wire =
                  protocol::decode_record (reply->value (), protocol::record_kind_t::channel);
                const auto header = messaging::envelope_codec_t{}.decode_header (wire.head, false);
                ASSERT_TRUE (header);
                if (header.value ().kind == messaging::message_kind_t::response) {
                    succeeded.insert (i);
                } else if (header.value ().kind == messaging::message_kind_t::error) {
                    const auto code = std::string (header.value ().error_code.value_or (""));
                    EXPECT_TRUE (code == "rejected" || code == "shutting_down")
                      << "unexpected error code: " << code;
                    explicitly_rejected.insert (i);
                }
            }

            for (int seq : succeeded) {
                EXPECT_TRUE (executed_at_stop.contains (seq))
                  << "succeeded request seq=" << seq << " was not in executed set";
            }
            for (int seq : explicitly_rejected) {
                EXPECT_FALSE (executed_at_stop.contains (seq))
                  << "rejected request seq=" << seq << " must NOT have executed";
            }
            // No handler may execute after shutdown completed.
            {
                std::lock_guard lock (state->mutex);
                EXPECT_EQ (executed_at_stop.size (), state->executed_requests.size ());
            }
        }
    }
}

// 3. Shutdown waits for remaining accepted work within deadline and honors expired deadline.
TEST (ClientServerServerQueue, ShutdownWaitsForRemainingAcceptedWorkWithinDeadline)
{
    for (const bool use_store : {false, true}) {
        SCOPED_TRACE (use_store ? "store" : "manual");

        // 3a. Shutdown waits until the accepted handler finishes and delivers its reply.
        {
            auto store =
              use_store ? std::make_shared<fw::runtime::in_memory_location_store_t> () : nullptr;
            auto state = std::make_shared<queue_behavior_state_t> ();
            state->block_first_request = true;

            auto srv = fw::app_t::create ();
            srv.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
                if (store)
                    options.add_location_store (store);
                options.services ().add_factory<queue_behavior_state_t> (
                  [state] (fw::service_provider_t &) { return state; },
                  fw::service_lifetime_t::singleton);
                options.add_client_server_channel ("shutdown-wait")
                  .server ()
                  .listen ()
                  .add_request_handler<queue_behavior_request_handler_t, cs_echo_request_t,
                                       cs_echo_reply_t> ();
            });
            auto prov = srv.advanced ().services ().build_provider ();
            running_app_t run_srv (srv);
            struct release_guard_t
            {
                std::shared_ptr<queue_behavior_state_t> state;
                ~release_guard_t () { state->release (); }
            } release_guard{state};
            ASSERT_TRUE (run_srv.wait_ready ());
            const auto ep = prov.get_required<fw::framework_runtime_t> ()
                              .listener_status (fw::listener_kind_t::client_server, "shutdown-wait")
                              .endpoint;

            zlink::context_t ctx;
            zlink::dealer_socket_t dealer (ctx);
            dealer.options ().linger (0ms);
            auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready
                                            | zlink::monitor_event::peer_weight_changed);
            fw::test::completion_poller_driver_t completions (dealer);
            dealer.connect (ep);
            ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

            auto req = make_channel_record (messaging::message_kind_t::request, "shutdown-wait",
                                            cs_echo_request_t::packet_name,
                                            R"({"seq":42,"payload":"inflight"})", "sw-42");
            auto pending_reply =
              await_raw_reply (dealer.request ().message (req).timeout (5s).async ().reply);
            state->wait_first_entered (5s);

            auto shutdown_task = srv.shutdown (5s);
            // Condition wait: peer_weight_changed=0 proves shutdown entered draining and is
            // actively waiting for accepted callbacks.
            std::uint64_t weight = 999;
            ASSERT_TRUE (
              wait_for_monitor (mon, zlink::monitor_event::peer_weight_changed, 3s, &weight));
            EXPECT_EQ (0u, weight);
            EXPECT_FALSE (shutdown_task.await_ready ())
              << "shutdown finished while accepted handler was still blocked";

            state->release ();
            const auto reply = pending_reply.result_for (5s);
            ASSERT_TRUE (reply && *reply) << "accepted request did not receive reply before stop";
            const auto wire =
              protocol::decode_record (reply->value (), protocol::record_kind_t::channel);
            const auto header = messaging::envelope_codec_t{}.decode_header (wire.head, false);
            ASSERT_TRUE (header);
            EXPECT_EQ (messaging::message_kind_t::response, header.value ().kind);
            EXPECT_EQ ("sw-42", std::string_view (header.value ().correlation_id));

            const auto stopped = shutdown_task.result_for (5s);
            ASSERT_TRUE (stopped && *stopped);
            mon.close ();
            dealer.close ();
        }
    }
}

// 4. Store path end-to-end: automatic discovery, request/send, weight override, clean drain.
TEST (ClientServerServerQueue, StorePathHandlesRequestsSendsAndShutdown)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto state = std::make_shared<queue_behavior_state_t> ();

    auto srv = fw::app_t::create ();
    srv.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.services ().add_factory<queue_behavior_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("store-path")
          .server ()
          .listen ()
          .set_weight (100)
          .add_request_handler<queue_behavior_request_handler_t, cs_echo_request_t,
                               cs_echo_reply_t> ()
          .add_send_handler<queue_behavior_send_handler_t, cs_oneway_t> ();
    });
    auto prov_s = srv.advanced ().services ().build_provider ();
    running_app_t run_s (srv);
    ASSERT_TRUE (run_s.wait_ready ());

    auto cli = fw::app_t::create ();
    cli.add_zlink_framework ([store] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.add_client_server_channel ("store-path").client ();
    });
    auto prov_c = cli.advanced ().services ().build_provider ();
    running_app_t run_c (cli);
    ASSERT_TRUE (run_c.wait_ready ());
    auto &cs_runtime = prov_c.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("store-path"); }));

    auto &channels = prov_c.get_required<fw::channel_client_t> ();
    for (int i = 0; i < 8; ++i) {
        const auto send_res =
          channels.send ("store-path", cs_oneway_t{i, "s"}).async ().result_for (5s);
        ASSERT_TRUE (send_res && *send_res);
        const auto req_res = channels.request ("store-path", cs_echo_request_t{i, "r"})
                               .timeout (5s)
                               .async<cs_echo_reply_t> ()
                               .result_for (5s);
        ASSERT_TRUE (req_res && *req_res);
        EXPECT_EQ (i, req_res->value ().seq);
    }
    state->wait_send_count (8u);
    state->wait_request_count (8u);

    auto &srv_fw = prov_s.get_required<fw::framework_runtime_t> ();
    ASSERT_TRUE (wait_until (
      [&] { return srv_fw.status ().capacity.application_job_queue.permits_in_use == 0u; }, 2s));

    const auto stopped = srv.shutdown (5s).result_for (5s);
    ASSERT_TRUE (stopped && *stopped);
}

// A worker owns only the record it runs (08-messaging-hot-path §4.3). Handlers that block
// synchronously therefore run together when their records arrive in one receive batch, even while
// no idle worker exists yet.
TEST (ClientServerServerQueue, BlockedHandlerDoesNotHoldRecordsOfItsBatch)
{
    constexpr int kCount = 3;
    fw::completion_owner_t completion_owner;
    auto builder = fw::test::runtime_failure_builder ();
    builder.channel ("rendezvous").enable_server ().bind ("tcp://127.0.0.1:0");
    auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
    auto context = std::make_shared<zlink::context_t> ();
    runtime.bind_core_context (context);
    fw::serializer_registry_t serializers;
    runtime.bind_serializers (serializers);

    auto state = std::make_shared<rendezvous_state_t> ();
    state->expected = kCount;
    fw::service_collection_t services;
    services.add_factory<rendezvous_state_t> ([state] (fw::service_provider_t &) { return state; },
                                              fw::service_lifetime_t::singleton);
    auto provider = services.build_provider ();
    fw::handler_registry_t handlers;
    handlers.on_request<rendezvous_handler_t, int, int> (
      "rendezvous", "", &rendezvous_handler_t::handle, {.packet_name = "meet"});

    auto jobs = std::make_shared<fw::runtime::application_job_queue_t> (
      fw::runtime::application_job_queue_configuration_t{
        fw::application_job_queue_profile_t::balanced, std::nullopt, 1, 64});
    auto listeners = std::make_shared<fw::runtime::listener_status_registry_t> ();
    std::atomic_bool stopping{false};
    // One worker holds the receive role; the others start only when work is submitted.
    fw::runtime::manual_channel_server_test_access_t server (
      builder.message_bus (), runtime.channel_snapshots ().front (), provider, serializers,
      handlers, stopping, jobs, listeners,
      std::make_unique<fw::runtime::offload_executor_t> (1, 1 + kCount, 100ms, "rendezvous",
                                                         kCount));

    const auto ep = listeners->find (fw::listener_kind_t::client_server, "rendezvous")->endpoint;
    zlink::dealer_socket_t dealer (*context);
    dealer.options ().linger (0ms);
    auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
    fw::test::completion_poller_driver_t completions (dealer);
    dealer.connect (ep);
    ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

    std::vector<fw::task_t<std::vector<zlink::message_t>>> replies;
    for (int i = 0; i < kCount; ++i) {
        auto record = make_channel_record (messaging::message_kind_t::request, "rendezvous", "meet",
                                           "1", "meet-" + std::to_string (i));
        auto submission = dealer.request ().message (record).timeout (10s).async ();
        auto admitted = await_native_result (std::move (submission.admitted)).result_for (5s);
        ASSERT_TRUE (admitted && *admitted);
        replies.push_back (await_raw_reply (std::move (submission.reply)));
    }
    // The receiver starts after every request was admitted, so one receive turn takes them all.
    std::thread receiver ([&] { server.run (); });
    fw::test::scope_exit_t stop ([&] {
        stopping.store (true, std::memory_order_release);
        server.signal_activity ();
        receiver.join ();
    });
    for (auto &pending : replies) {
        const auto reply = pending.result_for (15s);
        ASSERT_TRUE (reply && *reply);
        const auto wire =
          protocol::decode_record (reply->value (), protocol::record_kind_t::channel);
        const auto payload = std::as_bytes (std::span (wire.payload));
        ASSERT_EQ (1u, payload.size ());
        EXPECT_EQ ('1', static_cast<char> (payload[0]))
          << "a handler ran alone while records of its batch waited";
    }
}

#if defined(__linux__) && defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
// The permit of a record that ends without a handler is back before its reply leaves. The error
// observer cannot show this, because it runs later on a thread of its own.
TEST (ClientServerServerQueue, StorePathReturnsUnenteredPermitBeforeReply)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto state = std::make_shared<queue_behavior_state_t> ();
    auto srv = fw::app_t::create ();
    srv.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.services ().add_factory<queue_behavior_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("unentered")
          .server ()
          .listen ()
          .add_send_handler<queue_behavior_send_handler_t, cs_oneway_t> ();
    });
    auto prov_s = srv.advanced ().services ().build_provider ();
    running_app_t run_s (srv);
    ASSERT_TRUE (run_s.wait_ready ());
    auto &server_runtime = dynamic_cast<cs::client_server_location_runtime_t &> (
      prov_s.get_required<fw::client_server_runtime_t> ());
    const auto jobs =
      cs::client_server_location_runtime_test_access_t::application_jobs (server_runtime);
    ASSERT_NE (nullptr, jobs);

    auto cli = fw::app_t::create ();
    cli.add_zlink_framework ([store] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.add_client_server_channel ("unentered").client ();
    });
    auto prov_c = cli.advanced ().services ().build_provider ();
    running_app_t run_c (cli);
    ASSERT_TRUE (run_c.wait_ready ());
    auto &cs_runtime = prov_c.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("unentered"); }));

    // Jobs of accepted records only: receive supply that is reserved in advance is not counted.
    std::atomic<int> replies{0};
    std::atomic<std::uint32_t> queued_at_reply{0};
    native_reply_observer_t observe ([&] {
        queued_at_reply += jobs->snapshot ().queued_application_jobs;
        ++replies;
    });
    const auto reply = prov_c.get_required<fw::channel_client_t> ()
                         .request ("unentered", cs_echo_request_t{1, "r"})
                         .timeout (5s)
                         .async<cs_echo_reply_t> ()
                         .result_for (6s);
    ASSERT_TRUE (reply);
    EXPECT_FALSE (*reply);
    // The reply has arrived, so the call that sent it has already looked.
    ASSERT_EQ (1, replies.load ());
    EXPECT_EQ (0u, queued_at_reply.load ()) << "the reply left before the permit returned";
    const auto stopped = srv.shutdown (5s).result_for (6s);
    ASSERT_TRUE (stopped && *stopped);
}
#endif

// 5. Continuation after handler exception (both request and one-way send on Manual and Store).
TEST (ClientServerServerQueue, HandlerExceptionContinuesProcessingSubsequentWork)
{
    for (const bool use_store : {false, true}) {
        SCOPED_TRACE (use_store ? "store" : "manual");
        auto store =
          use_store ? std::make_shared<fw::runtime::in_memory_location_store_t> () : nullptr;
        auto state = std::make_shared<queue_behavior_state_t> ();
        state->throw_on_negative = true;
        dispatch_error_capture_t errors;

        auto app = fw::app_t::create ();
        app.add_zlink_framework ([store, state, &errors] (fw::zlink_framework_options_t &options) {
            if (store)
                options.add_location_store (store);
            errors.attach (options.configure_dispatch ());
            options.services ().add_factory<queue_behavior_state_t> (
              [state] (fw::service_provider_t &) { return state; },
              fw::service_lifetime_t::singleton);
            auto ch = options.add_client_server_channel ("ex-cont");
            ch.server ()
              .listen ()
              .add_request_handler<queue_behavior_request_handler_t, cs_echo_request_t,
                                   cs_echo_reply_t> ()
              .add_send_handler<queue_behavior_send_handler_t, cs_oneway_t> ();
            ch.client ();
        });
        auto prov = app.advanced ().services ().build_provider ();
        running_app_t run (app);
        ASSERT_TRUE (run.wait_ready ());
        auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
        ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("ex-cont"); }));
        auto &channels = prov.get_required<fw::channel_client_t> ();

        // Failing request must return an error without stalling the server.
        const auto bad_req = channels.request ("ex-cont", cs_echo_request_t{-1, "boom"})
                               .timeout (5s)
                               .async<cs_echo_reply_t> ()
                               .result_for (5s);
        ASSERT_TRUE (bad_req.has_value ());
        EXPECT_FALSE (*bad_req);

        // Failing one-way send must be recorded as a drop without stalling the server.
        const auto bad_send =
          channels.send ("ex-cont", cs_oneway_t{-2, "boom"}).async ().result_for (5s);
        ASSERT_TRUE (bad_send && *bad_send);
        ASSERT_TRUE (errors.wait_for_count (2u, 5s));

        // Subsequent valid request and send must succeed normally.
        const auto ok_send =
          channels.send ("ex-cont", cs_oneway_t{7, "ok"}).async ().result_for (5s);
        ASSERT_TRUE (ok_send && *ok_send);
        const auto ok_req = channels.request ("ex-cont", cs_echo_request_t{8, "ok"})
                              .timeout (5s)
                              .async<cs_echo_reply_t> ()
                              .result_for (5s);
        ASSERT_TRUE (ok_req && *ok_req);
        EXPECT_EQ (8, ok_req->value ().seq);
        state->wait_send_count (2u);

        auto &fw_runtime = prov.get_required<fw::framework_runtime_t> ();
        ASSERT_TRUE (wait_until (
          [&] { return fw_runtime.status ().capacity.application_job_queue.permits_in_use == 0u; },
          2s));
    }
}

// 6. Cancellation:
// - Client request timeout while server handler is blocked delivers DeadlineExceeded, and after
//   unblocking the server continues serving subsequent requests cleanly.
// - Server shutdown while Application Job Queue is saturated (max_queued_application_jobs = 1)
//   unblocks and stops cleanly when the active pipeline completes.
TEST (ClientServerServerQueue, CancellationAndTimeoutCleanUpWithoutStallingServer)
{
    for (const bool use_store : {false, true}) {
        SCOPED_TRACE (use_store ? "store" : "manual");

        // 6a. Request timeout while handler is blocked, then subsequent request succeeds.
        {
            auto store =
              use_store ? std::make_shared<fw::runtime::in_memory_location_store_t> () : nullptr;
            auto state = std::make_shared<queue_behavior_state_t> ();
            state->block_first_request = true;

            auto app = fw::app_t::create ();
            app.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
                if (store)
                    options.add_location_store (store);
                options.services ().add_factory<queue_behavior_state_t> (
                  [state] (fw::service_provider_t &) { return state; },
                  fw::service_lifetime_t::singleton);
                auto ch = options.add_client_server_channel ("cancel-timeout");
                ch.server ()
                  .listen ()
                  .add_request_handler<queue_behavior_request_handler_t, cs_echo_request_t,
                                       cs_echo_reply_t> ();
                ch.client ();
            });
            auto prov = app.advanced ().services ().build_provider ();
            running_app_t run (app);
            struct release_guard_t
            {
                std::shared_ptr<queue_behavior_state_t> state;
                ~release_guard_t () { state->release (); }
            } release_guard{state};
            ASSERT_TRUE (run.wait_ready ());
            auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
            ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("cancel-timeout"); }));
            auto &channels = prov.get_required<fw::channel_client_t> ();

            auto timed_out = channels.request ("cancel-timeout", cs_echo_request_t{1, "slow"})
                               .timeout (150ms)
                               .async<cs_echo_reply_t> ();
            state->wait_first_entered (5s);
            const auto res1 = timed_out.result_for (5s);
            ASSERT_TRUE (res1.has_value ());
            ASSERT_FALSE (*res1);
            EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, res1->error_kind ());

            state->release ();
            const auto res2 = channels.request ("cancel-timeout", cs_echo_request_t{2, "fast"})
                                .timeout (5s)
                                .async<cs_echo_reply_t> ()
                                .result_for (5s);
            ASSERT_TRUE (res2 && *res2);
            EXPECT_EQ (2, res2->value ().seq);

            auto &fw_runtime = prov.get_required<fw::framework_runtime_t> ();
            ASSERT_TRUE (wait_until (
              [&] {
                  return fw_runtime.status ().capacity.application_job_queue.permits_in_use == 0u;
              },
              2s));
        }

        // 6b. Shutdown while backpressured on max_queued_application_jobs = 1 cancels supply wait
        //     cleanly once the active filter releases.
        {
            auto store =
              use_store ? std::make_shared<fw::runtime::in_memory_location_store_t> () : nullptr;
            auto state = std::make_shared<queue_behavior_state_t> ();
            auto gate = std::make_shared<permit_gate_state_t> ();

            auto srv = fw::app_t::create ();
            srv.add_zlink_framework ([store, state, gate] (fw::zlink_framework_options_t &options) {
                if (store)
                    options.add_location_store (store);
                options.configure_inbound_dispatch ().set_max_queued_application_jobs (1u);
                options.services ().add_factory<queue_behavior_state_t> (
                  [state] (fw::service_provider_t &) { return state; },
                  fw::service_lifetime_t::singleton);
                options.services ().add_factory<permit_gate_state_t> (
                  [gate] (fw::service_provider_t &) { return gate; },
                  fw::service_lifetime_t::singleton);
                options.use_filter<permit_gate_filter_t> ();
                options.add_client_server_channel ("cancel-supply")
                  .server ()
                  .listen ()
                  .add_request_handler<queue_behavior_request_handler_t, cs_echo_request_t,
                                       cs_echo_reply_t> ();
            });
            auto prov = srv.advanced ().services ().build_provider ();
            running_app_t run_srv (srv);
            struct release_guard_t
            {
                std::shared_ptr<permit_gate_state_t> gate;
                ~release_guard_t () { gate->release (); }
            } release_guard{gate};
            ASSERT_TRUE (run_srv.wait_ready ());
            auto &fw_runtime = prov.get_required<fw::framework_runtime_t> ();
            const auto ep =
              fw_runtime.listener_status (fw::listener_kind_t::client_server, "cancel-supply")
                .endpoint;

            zlink::context_t ctx;
            zlink::dealer_socket_t dealer (ctx);
            dealer.options ().linger (0ms);
            auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
            fw::test::completion_poller_driver_t completions (dealer);
            dealer.connect (ep);
            ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

            auto req1 = make_channel_record (messaging::message_kind_t::request, "cancel-supply",
                                             cs_echo_request_t::packet_name,
                                             R"({"seq":1,"payload":"hold"})", "cs-1");
            auto req2 = make_channel_record (messaging::message_kind_t::request, "cancel-supply",
                                             cs_echo_request_t::packet_name,
                                             R"({"seq":2,"payload":"wait"})", "cs-2");
            auto rep1 =
              await_raw_reply (dealer.request ().message (req1).timeout (5s).async ().reply);
            gate->wait_entered (5s);
            ASSERT_TRUE (wait_until (
              [&] {
                  return fw_runtime.status ().capacity.application_job_queue.permits_in_use == 1u;
              },
              2s));

            // Second request sits behind saturated permit queue.
            auto rep2 =
              await_raw_reply (dealer.request ().message (req2).timeout (2s).async ().reply);
            auto shutdown_task = srv.shutdown (5s);
            gate->release ();

            const auto r1 = rep1.result_for (5s);
            ASSERT_TRUE (r1 && *r1);
            const auto stopped = shutdown_task.result_for (5s);
            ASSERT_TRUE (stopped && *stopped);
            (void) rep2.result_for (5s);
            mon.close ();
            dealer.close ();
        }
    }
}

// 7. Direct unit tests for client_server_record_t and client_server_dispatch_queue_t invariants.
TEST (ClientServerServerQueue, DispatchQueueMaintainsFifoPermitsInFlightAndCoalescedWake)
{
    auto jobs = std::make_shared<fw::runtime::application_job_queue_t> (
      fw::runtime::application_job_queue_configuration_t{
        fw::application_job_queue_profile_t::balanced, std::nullopt, 1, 16});
    const auto fixed_time =
      std::chrono::system_clock::time_point{std::chrono::seconds (1'800'000'000)};
    cs::client_server_dispatch_queue_t queue ([&] { return fixed_time; });

    std::atomic_int ready_calls{0};
    queue.bind_dispatch ([&] {
        ready_calls.fetch_add (1, std::memory_order_acq_rel);
        return true;
    });

    // Coalesce a batch of 4 enqueues into 1 wake notification.
    queue.begin_receive_turn ();
    for (int i = 0; i < 4; ++i) {
        auto permit = jobs->try_reserve_supply ();
        ASSERT_TRUE (permit.has_value ());
        cs::client_server_record_t record{};
        record.header.correlation_id = std::to_string (i);
        record.permit = std::move (*permit);
        ASSERT_TRUE (queue.try_enqueue (record));
    }
    EXPECT_EQ (0, ready_calls.load ());
    EXPECT_EQ (4u, queue.pending_count ());
    EXPECT_EQ (0u, queue.in_flight_count ());
    EXPECT_EQ (4u, jobs->snapshot ().queued_application_jobs);
    EXPECT_FALSE (queue.wait_until_drained (std::chrono::steady_clock::now ()));

    queue.end_receive_turn ();
    EXPECT_EQ (1, ready_calls.load ());

    // Popping head atomically decrements pending and increments in-flight;
    // entering drain schedules at most one successor while more records remain.
    auto first = queue.try_pop (true);
    ASSERT_TRUE (first.has_value ());
    EXPECT_EQ ("0", std::string_view (first->record.header.correlation_id));
    EXPECT_EQ (fixed_time, first->record.received_at);
    EXPECT_EQ (3u, queue.pending_count ());
    EXPECT_EQ (1u, queue.in_flight_count ());
    EXPECT_EQ (2, ready_calls.load ());

    // Subsequent pops within the same drain do not post duplicate wakes while one is pending.
    std::vector<cs::client_server_dispatch_queue_t::active_record_t> active;
    active.push_back (std::move (*first));
    for (int i = 1; i < 4; ++i) {
        auto next = queue.try_pop (false);
        ASSERT_TRUE (next.has_value ());
        EXPECT_EQ (std::to_string (i), std::string_view (next->record.header.correlation_id));
        active.push_back (std::move (*next));
    }
    EXPECT_EQ (2, ready_calls.load ());
    EXPECT_EQ (0u, queue.pending_count ());
    EXPECT_EQ (4u, queue.in_flight_count ());
    EXPECT_FALSE (queue.try_pop (false).has_value ());

    // Still not drained while active guards remain live.
    EXPECT_FALSE (queue.wait_until_drained (std::chrono::steady_clock::now ()));

    // Releasing records releases both permits and in-flight count.
    active.clear ();
    EXPECT_EQ (0u, queue.in_flight_count ());
    EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);
    EXPECT_TRUE (queue.wait_until_drained (std::chrono::steady_clock::now ()));

    // Closed queue rejects without marking permit queued or modifying record.
    queue.close ();
    EXPECT_TRUE (queue.is_closed ());
    auto rejected_permit = jobs->try_reserve_supply ();
    ASSERT_TRUE (rejected_permit.has_value ());
    cs::client_server_record_t rejected{};
    rejected.header.correlation_id = "after-close";
    rejected.permit = std::move (*rejected_permit);
    EXPECT_FALSE (queue.try_enqueue (rejected));
    EXPECT_EQ ("after-close", std::string_view (rejected.header.correlation_id));
    EXPECT_EQ (0u, queue.pending_count ());
    EXPECT_EQ (0u, jobs->snapshot ().queued_application_jobs);
    EXPECT_EQ (1u, jobs->snapshot ().permits_in_use);
    rejected.permit.release_without_handler ();
    EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);
}

// 8. Stress test for atomic close + enqueue invariant:
// Every record accepted by try_enqueue MUST execute before wait_until_drained returns;
// every record rejected by try_enqueue MUST NOT execute; no record may be stranded after close.
TEST (ClientServerServerQueue, DispatchQueueConcurrentCloseAndEnqueueIsAtomic)
{
    constexpr int kRounds = 500;
    constexpr int kProducers = 4;
    constexpr int kRecordsPerProducer = 128;

    fw::runtime::offload_executor_t executor (4, "cs-queue-race");
    for (int round = 0; round < kRounds; ++round) {
        auto jobs = std::make_shared<fw::runtime::application_job_queue_t> (
          fw::runtime::application_job_queue_configuration_t{
            fw::application_job_queue_profile_t::balanced, std::nullopt, 1,
            static_cast<std::uint32_t> (kProducers * kRecordsPerProducer + 8)});
        cs::client_server_dispatch_queue_t queue;

        std::mutex state_mutex;
        std::set<int> executed;
        std::atomic_bool drained_flag{false};
        std::atomic_int executed_after_drain{0};

        std::function<void ()> drain = [&] {
            bool first = true;
            for (;;) {
                auto claimed = queue.try_pop (first);
                first = false;
                if (!claimed)
                    break;
                const int id = std::stoi (std::string (claimed->record.header.correlation_id));
                if (drained_flag.load (std::memory_order_acquire))
                    executed_after_drain.fetch_add (1, std::memory_order_acq_rel);
                claimed->record.permit.release_for_handler_entry ();
                {
                    std::lock_guard lock (state_mutex);
                    EXPECT_TRUE (executed.insert (id).second) << "duplicate id=" << id;
                }
            }
        };

        queue.bind_dispatch ([&] { return executor.try_submit_internal (drain); });

        std::atomic_int active_producers{0};
        std::atomic_int attempts{0};
        std::promise<void> go_promise;
        auto go = go_promise.get_future ().share ();
        std::vector<std::set<int>> accepted (kProducers);
        std::vector<std::set<int>> rejected (kProducers);
        std::vector<std::thread> producers;
        producers.reserve (kProducers);

        for (int p = 0; p < kProducers; ++p) {
            producers.emplace_back ([&, p] {
                go.wait ();
                active_producers.fetch_add (1, std::memory_order_release);
                for (int i = 0; i < kRecordsPerProducer; ++i) {
                    const int id = p * kRecordsPerProducer + i;
                    auto permit = jobs->try_reserve_supply ();
                    ASSERT_TRUE (permit.has_value ());
                    cs::client_server_record_t record{};
                    record.header.correlation_id = std::to_string (id);
                    record.permit = std::move (*permit);
                    attempts.fetch_add (1, std::memory_order_relaxed);
                    if (queue.try_enqueue (record)) {
                        accepted[p].insert (id);
                    } else {
                        rejected[p].insert (id);
                    }
                }
            });
        }

        go_promise.set_value ();

        // Wait until all producers are actively hammering try_enqueue before closing.
        const int target_attempts = kProducers + (round % 32);
        while (active_producers.load (std::memory_order_acquire) < kProducers
               || attempts.load (std::memory_order_relaxed) < target_attempts) {
            std::this_thread::yield ();
        }
        queue.close ();
        ASSERT_TRUE (queue.wait_until_drained (std::chrono::steady_clock::now () + 5s));
        drained_flag.store (true, std::memory_order_release);
        queue.bind_dispatch ({});

        for (auto &t : producers)
            t.join ();
        ASSERT_TRUE (executor.wait_for_application_until (std::chrono::steady_clock::now () + 5s));

        EXPECT_EQ (0u, queue.pending_count ()) << "round=" << round << " stranded pending record";
        EXPECT_EQ (0u, queue.in_flight_count ()) << "round=" << round;
        EXPECT_EQ (0, executed_after_drain.load ()) << "round=" << round;
        EXPECT_EQ (0u, jobs->snapshot ().permits_in_use) << "round=" << round;

        std::set<int> all_accepted;
        std::set<int> all_rejected;
        for (int p = 0; p < kProducers; ++p) {
            all_accepted.insert (accepted[p].begin (), accepted[p].end ());
            all_rejected.insert (rejected[p].begin (), rejected[p].end ());
        }
        {
            std::lock_guard lock (state_mutex);
            EXPECT_EQ (all_accepted, executed) << "round=" << round;
            for (int id : all_rejected)
                EXPECT_FALSE (executed.contains (id))
                  << "round=" << round << " rejected id=" << id << " executed";
        }
    }
    executor.drain ();
}

// 9. Defect 2 regression: copying the dispatch callback must never strand drain_scheduled = true.
TEST (ClientServerServerQueue, DispatchQueueThrowingCallbackCopyDoesNotStrandScheduledFlag)
{
    struct throwing_copy_callback_t
    {
        std::shared_ptr<std::atomic_int> calls;
        std::shared_ptr<std::atomic_bool> throw_on_copy;
        // Larger than std::function SBO so copying std::function copies this object.
        std::array<std::uint64_t, 8> pad{};

        throwing_copy_callback_t (std::shared_ptr<std::atomic_int> c,
                                  std::shared_ptr<std::atomic_bool> t) :
            calls (std::move (c)), throw_on_copy (std::move (t))
        {
        }
        throwing_copy_callback_t (throwing_copy_callback_t &&) noexcept = default;
        throwing_copy_callback_t &operator= (throwing_copy_callback_t &&) noexcept = default;
        throwing_copy_callback_t (const throwing_copy_callback_t &other) :
            calls (other.calls), throw_on_copy (other.throw_on_copy), pad (other.pad)
        {
            if (throw_on_copy && throw_on_copy->exchange (false, std::memory_order_acq_rel))
                throw std::runtime_error ("injected callback copy failure");
        }
        throwing_copy_callback_t &operator= (const throwing_copy_callback_t &) = default;

        bool operator() () const
        {
            calls->fetch_add (1, std::memory_order_acq_rel);
            return true;
        }
    };

    auto jobs = std::make_shared<fw::runtime::application_job_queue_t> (
      fw::runtime::application_job_queue_configuration_t{
        fw::application_job_queue_profile_t::balanced, std::nullopt, 1, 8});
    cs::client_server_dispatch_queue_t queue;
    auto calls = std::make_shared<std::atomic_int> (0);
    auto throw_on_copy = std::make_shared<std::atomic_bool> (true);
    queue.bind_dispatch (throwing_copy_callback_t (calls, throw_on_copy));

    auto make_record = [&] (const char *id) {
        cs::client_server_record_t record{};
        record.header.correlation_id = id;
        auto permit = jobs->try_reserve_supply ();
        EXPECT_TRUE (permit.has_value ());
        record.permit = std::move (*permit);
        return record;
    };

    auto r1 = make_record ("copy-1");
    try {
        EXPECT_TRUE (queue.try_enqueue (r1));
    }
    catch (const std::runtime_error &) {
        // Expected only if the implementation copies std::function on enqueue.
    }

    auto r2 = make_record ("copy-2");
    EXPECT_TRUE (queue.try_enqueue (r2));
    EXPECT_GE (calls->load (std::memory_order_acquire), 1)
      << "drain_scheduled must not stay stranded after callback copy";

    while (auto claimed = queue.try_pop (true))
        claimed->record.permit.release_for_handler_entry ();
    EXPECT_EQ (0u, queue.pending_count ());
    EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);
}

// 10. Defect 1 regression: when dispatch returns false or throws, drain_scheduled is cleared
// and remaining records are either rescheduled (no on_reject) or drained through on_reject.
TEST (ClientServerServerQueue, DispatchQueueClearsFlagAndRejectsWhenDispatchReturnsFalseOrThrows)
{
    auto jobs = std::make_shared<fw::runtime::application_job_queue_t> (
      fw::runtime::application_job_queue_configuration_t{
        fw::application_job_queue_profile_t::balanced, std::nullopt, 1, 8});
    auto make_record = [&] (const char *id) {
        cs::client_server_record_t record{};
        record.header.correlation_id = id;
        auto permit = jobs->try_reserve_supply ();
        EXPECT_TRUE (permit.has_value ());
        record.permit = std::move (*permit);
        return record;
    };

    // 10a. Without on_reject: returning false clears drain_scheduled so the next enqueue retries.
    {
        cs::client_server_dispatch_queue_t queue;
        std::atomic_int calls{0};
        queue.bind_dispatch ([&] {
            const int n = calls.fetch_add (1, std::memory_order_acq_rel);
            return n >= 1;
        });

        auto r1 = make_record ("retry-1");
        ASSERT_TRUE (queue.try_enqueue (r1));
        EXPECT_EQ (1, calls.load (std::memory_order_acquire));
        EXPECT_EQ (1u, queue.pending_count ());

        auto r2 = make_record ("retry-2");
        ASSERT_TRUE (queue.try_enqueue (r2));
        EXPECT_EQ (2, calls.load (std::memory_order_acquire));
        EXPECT_EQ (2u, queue.pending_count ());

        while (auto claimed = queue.try_pop (true))
            claimed->record.permit.release_for_handler_entry ();
        EXPECT_EQ (0u, queue.pending_count ());
        EXPECT_EQ (0u, queue.in_flight_count ());
    }

    // 10b. With on_reject: returning false clears drain_scheduled and rejects queued records once.
    {
        cs::client_server_dispatch_queue_t queue;
        std::vector<std::string> rejected;
        queue.bind_dispatch ([&] { return false; },
                             [&] (cs::client_server_record_t &record) {
                                 rejected.emplace_back (record.header.correlation_id);
                                 record.permit.release_without_handler ();
                             });

        queue.begin_receive_turn ();
        auto r1 = make_record ("rej-1");
        auto r2 = make_record ("rej-2");
        ASSERT_TRUE (queue.try_enqueue (r1));
        ASSERT_TRUE (queue.try_enqueue (r2));
        queue.end_receive_turn ();

        EXPECT_EQ ((std::vector<std::string>{"rej-1", "rej-2"}), rejected);
        EXPECT_EQ (0u, queue.pending_count ());
        EXPECT_EQ (0u, queue.in_flight_count ());
    }

    // 10c. With on_reject: throwing callback still clears drain_scheduled, rejects queued records,
    // and rethrows the original exception.
    {
        cs::client_server_dispatch_queue_t queue;
        std::vector<std::string> rejected;
        queue.bind_dispatch (
          [] () -> bool { throw std::runtime_error ("injected submit failure"); },
          [&] (cs::client_server_record_t &record) {
              rejected.emplace_back (record.header.correlation_id);
              record.permit.release_without_handler ();
          });

        auto r1 = make_record ("throw-1");
        EXPECT_THROW ((void) queue.try_enqueue (r1), std::runtime_error);
        EXPECT_EQ ((std::vector<std::string>{"throw-1"}), rejected);
        EXPECT_EQ (0u, queue.pending_count ());
        EXPECT_EQ (0u, queue.in_flight_count ());
    }

    EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
// 11. Defect 1 end-to-end regression: injecting an exception during Store drain submit must
// clear drain_scheduled, reject queued requests with shutting_down (instead of stranding them),
// and allow subsequent requests to be scheduled and completed normally.
TEST (ClientServerServerQueue, StorePathHandlesDrainSubmitFailureWithoutStranding)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto state = std::make_shared<queue_behavior_state_t> ();

    auto srv = fw::app_t::create ();
    srv.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.services ().add_factory<queue_behavior_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("store-submit-fail")
          .server ()
          .listen ()
          .add_request_handler<queue_behavior_request_handler_t, cs_echo_request_t,
                               cs_echo_reply_t> ();
    });
    auto prov_s = srv.advanced ().services ().build_provider ();
    running_app_t run_s (srv);
    ASSERT_TRUE (run_s.wait_ready ());

    auto &loc_rt = dynamic_cast<cs::client_server_location_runtime_t &> (
      prov_s.get_required<fw::client_server_runtime_t> ());
    std::atomic_int submits{0};
    cs::client_server_location_runtime_test_access_t::set_before_drain_submit_hook (loc_rt, [&] {
        const auto submit = submits.fetch_add (1, std::memory_order_acq_rel);
        if (submit == 0)
            throw std::runtime_error ("injected store drain submit failure");
        if (submit == 1)
            throw submit;
    });

    auto cli = fw::app_t::create ();
    cli.add_zlink_framework ([store] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.add_client_server_channel ("store-submit-fail").client ();
    });
    auto prov_c = cli.advanced ().services ().build_provider ();
    running_app_t run_c (cli);
    ASSERT_TRUE (run_c.wait_ready ());
    auto &cs_runtime = prov_c.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("store-submit-fail"); }));

    auto &channels = prov_c.get_required<fw::channel_client_t> ();
    for (const char *thrown : {"std::exception", "another type"}) {
        SCOPED_TRACE (thrown);
        const auto failed = channels.request ("store-submit-fail", cs_echo_request_t{1, "first"})
                              .timeout (5s)
                              .async<cs_echo_reply_t> ()
                              .result_for (5s);
        ASSERT_TRUE (failed.has_value ());
        ASSERT_FALSE (*failed) << "a request must fail when drain submit throws";
        EXPECT_EQ (fw::framework_error_kind_t::shutting_down, failed->error_kind ());
    }

    const auto second = channels.request ("store-submit-fail", cs_echo_request_t{2, "second"})
                          .timeout (5s)
                          .async<cs_echo_reply_t> ()
                          .result_for (5s);
    ASSERT_TRUE (second && *second)
      << "second request must not be stranded behind stuck drain_scheduled flag";
    EXPECT_EQ (2, second->value ().seq);

    auto owner =
      cs::client_server_location_runtime_test_access_t::server_owner (loc_rt, "store-submit-fail");
    ASSERT_NE (nullptr, owner);
    EXPECT_EQ (0u, owner->queue ().pending_count ());
    EXPECT_EQ (0u, owner->queue ().in_flight_count ());

    const auto stopped = srv.shutdown (5s).result_for (5s);
    ASSERT_TRUE (stopped && *stopped);
}
#endif

} // namespace

#if defined(__linux__)
extern "C" zlink_submit_result_t __real_zlink_reply (void *router,
                                                     const zlink_routing_id_t *source_rid,
                                                     zlink_reply_token_t reply_token,
                                                     zlink_msg_t *parts,
                                                     size_t part_count);

extern "C" zlink_submit_result_t __wrap_zlink_reply (void *router,
                                                     const zlink_routing_id_t *source_rid,
                                                     zlink_reply_token_t reply_token,
                                                     zlink_msg_t *parts,
                                                     size_t part_count)
{
    native_reply_observer_t::notify ();
    return __real_zlink_reply (router, source_rid, reply_token, parts, part_count);
}
#endif
