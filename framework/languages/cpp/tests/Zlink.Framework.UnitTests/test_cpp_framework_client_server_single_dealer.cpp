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
#include "../support/allocation_counter.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "test_completion_poller_driver.hpp"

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

cs_echo_request_t parse_echo_request (std::span<const std::byte> payload)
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

fw::task_t<std::vector<zlink::message_t>>
await_raw_reply (zlink::async_result_t<std::vector<zlink::message_t>> pending)
{
    co_return co_await std::move (pending);
}

zlink::message_t make_channel_record (messaging::message_kind_t kind,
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

bool wait_for_monitor (zlink::socket_monitor_t &monitor,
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

// Design §5.2 #4 + Spec 03 §3, §4, §9 + 06-wire-protocol "ClientServer 방향":
// One DEALER per ChannelName connected to multiple raw ROUTER servers:
// - ZERO kind=0x01 ServiceRecord frames (no hello/admit/update/probe)
// - Ready via Core CONNECTION_READY + weight > 0 without any hello/admit exchange
// - Weighted distribution (100 vs 300 -> 1:3) performed by Core DEALER
// - Idle connection survives past 6s with 0 framework control frames
TEST (ClientServerSingleDealer, UsesOneSocketAndZeroServiceControlFrames)
{
    zlink::context_t ctx;
    zlink::router_socket_t router_a (ctx);
    zlink::router_socket_t router_b (ctx);
    router_a.options ().linger (0ms);
    router_b.options ().linger (0ms);
    router_a.set_routing_id (zlink::routing_id_t::from ("raw-srv-a"));
    router_b.set_routing_id (zlink::routing_id_t::from ("raw-srv-b"));
    router_a.options ().peer_weight (zlink::peer_weight_t::value (100));
    router_b.options ().peer_weight (zlink::peer_weight_t::value (300));
    router_a.bind ("tcp://127.0.0.1:0");
    router_b.bind ("tcp://127.0.0.1:0");
    const auto ep_a = router_a.options ().last_endpoint ();
    const auto ep_b = router_b.options ().last_endpoint ();

    std::atomic_bool stop_routers{false};
    std::atomic_int service_control_frames{0};
    std::atomic_int app_a{0};
    std::atomic_int app_b{0};
    std::mutex rid_mutex;
    std::set<std::string> seen_client_rids;

    const auto serve_router = [&] (zlink::router_socket_t &router,
                                   const char *tag,
                                   std::atomic_int &counter) {
        zlink::poller_t poller;
        poller.add (router, zlink::poll_event_flag_t::pollin, 1);
        while (!stop_routers.load (std::memory_order_acquire)) {
            zlink::poll_event_t ev;
            if (poller.wait (&ev, 1, 20ms) != 1)
                continue;
            for (;;) {
                zlink::received_t rec;
                if (router.recv (rec, zlink::recv_flags_t::dontwait) != 0)
                    break;
                const auto wire = protocol::decode_record (rec.parts ());
                if (wire.kind == protocol::record_kind_t::service) {
                    service_control_frames.fetch_add (1, std::memory_order_acq_rel);
                    rec.close ();
                    continue;
                }
                if (rec.routing_id ()) {
                    std::lock_guard lock (rid_mutex);
                    seen_client_rids.insert (rec.routing_id ()->to_hex ());
                }
                const auto header = messaging::envelope_codec_t{}.decode_header (wire.head, false);
                if (header && rec.reply_token () && rec.routing_id ()) {
                    counter.fetch_add (1, std::memory_order_acq_rel);
                    const auto req = parse_echo_request (wire.payload);
                    const auto reply_body =
                      zlink::message_t::from_json (cs_echo_reply_t{req.seq, tag, req.payload.size ()});
                    messaging::envelope_header_t reply_header;
                    reply_header.kind = messaging::message_kind_t::response;
                    reply_header.channel_name = header.value ().channel_name;
                    reply_header.message_name = header.value ().message_name;
                    reply_header.content_type = "application/json";
                    reply_header.correlation_id = header.value ().correlation_id;
                    auto wire_reply = messaging::envelope_codec_t{}.encode_channel_record (
                      reply_header, reply_body.bytes ());
                    router.reply (*rec.routing_id (), *rec.reply_token ())
                      .message (wire_reply)
                      .submit ();
                }
                rec.close ();
            }
        }
    };

    std::thread th_a (serve_router, std::ref (router_a), "A", std::ref (app_a));
    std::thread th_b (serve_router, std::ref (router_b), "B", std::ref (app_b));
    thread_stop_guard_t guard{stop_routers, {&th_a, &th_b}};

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        options.add_client_server_channel ("single-zero-ctrl")
          .client ()
          .connect (ep_a)
          .connect (ep_b);
    });
    auto provider = client.advanced ().services ().build_provider ();
    running_app_t running (client);
    ASSERT_TRUE (running.wait_ready ());

    auto &cs_runtime = provider.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until (
      [&] { return cs_runtime.snapshot ("single-zero-ctrl").ready_target_count == 2u; }, 5s))
      << "client did not reach 2 ready targets without hello/admit; service_control_frames="
      << service_control_frames.load ();

    auto &channels = provider.get_required<fw::channel_client_t> ();
    for (int i = 0; i < 20; ++i) {
        const auto res = channels.request ("single-zero-ctrl", cs_echo_request_t{i, "hi"})
                           .timeout (2s)
                           .async<cs_echo_reply_t> ()
                           .result ();
        ASSERT_TRUE (res) << (res.error () ? res.error ()->what () : "request failed");
        EXPECT_EQ (i, res.value ().seq);
    }

    EXPECT_EQ (0, service_control_frames.load ())
      << "ClientServer connection emitted forbidden kind=0x01 control frames";
    EXPECT_EQ (5, app_a.load ()) << "expected 100:300 ratio -> 5 on A";
    EXPECT_EQ (15, app_b.load ()) << "expected 100:300 ratio -> 15 on B";
    {
        std::lock_guard lock (rid_mutex);
        EXPECT_EQ (1u, seen_client_rids.size ())
          << "all servers must see the single channel DEALER routing id";
    }

    client.stop ();
    running.join ();
    stop_routers.store (true, std::memory_order_release);
    th_a.join ();
    th_b.join ();
    router_a.close ();
    router_b.close ();
}

// Spec 03 §3.1, §9: manual and automatic pointing to the same endpoint deduplicate to one
// connection so weight does not double.
TEST (ClientServerSingleDealer, DeduplicatesManualAndAutomaticEndpointSoWeightDoesNotDouble)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto state_a = std::make_shared<tagged_server_state_t> ();
    state_a->tag = "A";
    auto state_b = std::make_shared<tagged_server_state_t> ();
    state_b->tag = "B";

    auto make_server = [&] (std::shared_ptr<tagged_server_state_t> st) {
        auto app = fw::app_t::create ();
        app.add_zlink_framework ([store, st] (fw::zlink_framework_options_t &options) {
            options.add_location_store (store);
            options.services ().add_factory<tagged_server_state_t> (
              [st] (fw::service_provider_t &) { return st; }, fw::service_lifetime_t::singleton);
            options.add_client_server_channel ("dedup-ep")
              .server ()
              .listen ()
              .set_weight (100)
              .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
        });
        return app;
    };

    auto srv_a = make_server (state_a);
    auto srv_b = make_server (state_b);
    auto prov_a = srv_a.advanced ().services ().build_provider ();
    auto prov_b = srv_b.advanced ().services ().build_provider ();
    running_app_t run_a (srv_a);
    running_app_t run_b (srv_b);
    ASSERT_TRUE (run_a.wait_ready ());
    ASSERT_TRUE (run_b.wait_ready ());
    const auto ep_a = prov_a.get_required<fw::framework_runtime_t> ()
                        .listener_status (fw::listener_kind_t::client_server, "dedup-ep")
                        .endpoint;
    // S9: supply non-canonical spelling (uppercase scheme, leading zero on port, trailing slash,
    // surrounding whitespace) so normalization is actively exercised.
    const auto colon = ep_a.rfind (':');
    ASSERT_NE (std::string::npos, colon);
    const std::string unnormalized_ep_a =
      "  TCP://" + ep_a.substr (6, colon - 6) + ":0" + ep_a.substr (colon + 1) + "/  ";

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([store, unnormalized_ep_a] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.add_client_server_channel ("dedup-ep").client ().connect (unnormalized_ep_a);
    });
    auto prov_c = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &cs_runtime = prov_c.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] {
        const auto snap = cs_runtime.snapshot ("dedup-ep");
        return snap.targets.size () == 2u && snap.ready_target_count == 2u;
    }));

    auto &channels = prov_c.get_required<fw::channel_client_t> ();
    for (int i = 0; i < 40; ++i) {
        const auto res = channels.request ("dedup-ep", cs_echo_request_t{i, "x"})
                           .timeout (3s)
                           .async<cs_echo_reply_t> ()
                           .result ();
        ASSERT_TRUE (res) << (res.error () ? res.error ()->what () : "failed");
    }
    EXPECT_EQ (20, state_a->request_count.load ());
    EXPECT_EQ (20, state_b->request_count.load ());
    EXPECT_EQ (2u, cs_runtime.snapshot ("dedup-ep").targets.size ());
}

// Design §5.2 #5 + Spec 03 §4.2, §6, §9:
// Server drain sets ZLINK_ROUTER_OPT_WEIGHT = 0 (including Store mode!).
// A raw Core DEALER (or manual client) stops sending new requests to draining Server A
// immediately while Server A's in-flight request completes with its reply.
TEST (ClientServerSingleDealer, StoreServerDrainPublishesRouterWeightZeroAndPreservesInflightReply)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto state_a = std::make_shared<tagged_server_state_t> ();
    state_a->tag = "A";
    state_a->block_requests = true;
    auto state_b = std::make_shared<tagged_server_state_t> ();
    state_b->tag = "B";

    auto make_server = [&] (std::shared_ptr<tagged_server_state_t> st) {
        auto app = fw::app_t::create ();
        app.add_zlink_framework ([store, st] (fw::zlink_framework_options_t &options) {
            options.add_location_store (store);
            options.services ().add_factory<tagged_server_state_t> (
              [st] (fw::service_provider_t &) { return st; }, fw::service_lifetime_t::singleton);
            options.add_client_server_channel ("drain-weight")
              .server ()
              .listen ()
              .set_weight (100)
              .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
        });
        return app;
    };

    auto srv_a = make_server (state_a);
    auto srv_b = make_server (state_b);
    auto prov_a = srv_a.advanced ().services ().build_provider ();
    auto prov_b = srv_b.advanced ().services ().build_provider ();
    running_app_t run_a (srv_a);
    running_app_t run_b (srv_b);
    ASSERT_TRUE (run_a.wait_ready ());
    ASSERT_TRUE (run_b.wait_ready ());
    const auto ep_a = prov_a.get_required<fw::framework_runtime_t> ()
                        .listener_status (fw::listener_kind_t::client_server, "drain-weight")
                        .endpoint;
    const auto ep_b = prov_b.get_required<fw::framework_runtime_t> ()
                        .listener_status (fw::listener_kind_t::client_server, "drain-weight")
                        .endpoint;

    // Observe Store Server A directly from a raw Core DEALER to prove ZLINK_ROUTER_OPT_WEIGHT=0
    // travels on the Core wire without Store polling or kUpdate.
    zlink::context_t raw_ctx;
    zlink::dealer_socket_t raw_dealer (raw_ctx);
    raw_dealer.options ().linger (0ms);
    auto raw_monitor = raw_dealer.monitor_open (zlink::monitor_event::connection_ready
                                                | zlink::monitor_event::peer_weight_changed);
    fw::test::completion_poller_driver_t completions (raw_dealer);
    raw_dealer.connect (ep_a);
    ASSERT_TRUE (wait_for_monitor (raw_monitor, zlink::monitor_event::connection_ready));
    raw_dealer.connect (ep_b);
    ASSERT_TRUE (wait_for_monitor (raw_monitor, zlink::monitor_event::connection_ready));

    // Also attach a Framework automatic Client to verify draining descriptor does not disconnect.
    auto client = fw::app_t::create ();
    client.add_zlink_framework ([store] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.add_client_server_channel ("drain-weight").client ();
    });
    auto prov_c = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());
    auto &cs_runtime = prov_c.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (
      wait_until ([&] { return cs_runtime.snapshot ("drain-weight").ready_target_count == 2u; }));

    // Send requests through Framework client until one lands in Server A's blocked handler.
    auto &channels = prov_c.get_required<fw::channel_client_t> ();
    std::vector<fw::request_task_t<cs_echo_reply_t>> inflight;
    for (int i = 0; i < 4; ++i) {
        inflight.push_back (channels.request ("drain-weight", cs_echo_request_t{i, "inflight"})
                              .timeout (5s)
                              .async<cs_echo_reply_t> ());
        if (state_a->request_count.load (std::memory_order_acquire) > 0)
            break;
        std::this_thread::sleep_for (10ms);
    }
    ASSERT_GT (state_a->request_count.load (std::memory_order_acquire), 0);
    state_a->wait_entered (3s);

    // Begin drain on Server A.
    auto shutdown_a = srv_a.shutdown ();

    // Raw Core DEALER MUST receive ZLINK_EVENT_PEER_WEIGHT_CHANGED with value 0.
    std::uint64_t weight_val = 999;
    ASSERT_TRUE (
      wait_for_monitor (raw_monitor, zlink::monitor_event::peer_weight_changed, 3s, &weight_val))
      << "Store server did not set ZLINK_ROUTER_OPT_WEIGHT=0 on drain";
    EXPECT_EQ (0u, weight_val);

    // Wait for any non-blocked inflight request on Server B to finish before snapshotting b_before.
    const int expected_initial_b = static_cast<int> (inflight.size ()) - 1;
    ASSERT_TRUE (wait_until ([&] {
        return state_b->request_count.load (std::memory_order_acquire) >= expected_initial_b;
    }));

    // Next 10 requests via Framework client must all go to Server B (0 new requests to A).
    const int a_before = state_a->request_count.load (std::memory_order_acquire);
    const int b_before = state_b->request_count.load (std::memory_order_acquire);
    for (int i = 100; i < 110; ++i) {
        const auto res = channels.request ("drain-weight", cs_echo_request_t{i, "after-drain"})
                           .timeout (3s)
                           .async<cs_echo_reply_t> ()
                           .result ();
        ASSERT_TRUE (res) << (res.error () ? res.error ()->what () : "failed");
        EXPECT_EQ ("B", res.value ().server_tag);
    }
    EXPECT_EQ (a_before, state_a->request_count.load (std::memory_order_acquire));
    EXPECT_EQ (b_before + 10, state_b->request_count.load (std::memory_order_acquire));

    // Release Server A's blocked handler: in-flight request MUST receive its reply!
    state_a->release ();
    for (auto &req : inflight) {
        const auto res = req.result_for (5s);
        ASSERT_TRUE (res && *res) << "in-flight request on draining server did not complete";
    }
    const auto stopped = shutdown_a.result_for (5s);
    ASSERT_TRUE (stopped && *stopped);
    raw_monitor.close ();
    raw_dealer.close ();
}

// Spec 03 §4, §9 + 06-framework-api §6:
// When all servers have weight 0, calls wait (NOT immediate Unavailable).
// Raising weight to positive allows pending send and request to succeed.
// Request with short timeout expires with DeadlineExceeded.
TEST (ClientServerSingleDealer, AllWeightZeroWaitsUntilPositiveWeightRestored)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "W0";

    auto srv = fw::app_t::create ();
    srv.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("w0-wait")
          .server ()
          .listen ()
          .set_weight (0)
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ()
          .add_send_handler<tagged_send_handler_t, cs_oneway_t> ();
    });
    auto prov_s = srv.advanced ().services ().build_provider ();
    running_app_t run_s (srv);
    ASSERT_TRUE (run_s.wait_ready ());

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([store] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.add_client_server_channel ("w0-wait").client ();
    });
    auto prov_c = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &cs_runtime = prov_c.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] {
        const auto s = cs_runtime.snapshot ("w0-wait");
        return !s.targets.empty () && s.targets.front ().state == fw::peer_state_t::ready
               && s.targets.front ().weight == 0;
    }));
    EXPECT_FALSE (cs_runtime.snapshot ("w0-wait").is_ready);
    EXPECT_EQ (0, cs_runtime.snapshot ("w0-wait").targets.front ().weight);

    auto &channels = prov_c.get_required<fw::channel_client_t> ();

    // Short-timeout request must end with DeadlineExceeded (not immediate Unavailable).
    const auto short_req = channels.request ("w0-wait", cs_echo_request_t{1, "short"})
                             .timeout (150ms)
                             .async<cs_echo_reply_t> ()
                             .result ();
    ASSERT_FALSE (short_req);
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, short_req.error_kind ());

    // Pending send and request wait while weight == 0.
    auto pending_send = channels.send ("w0-wait", cs_oneway_t{2}).async ();
    auto pending_req = channels.request ("w0-wait", cs_echo_request_t{3, "wait"})
                         .timeout (5s)
                         .async<cs_echo_reply_t> ();
    EXPECT_FALSE (pending_send.result_for (200ms).has_value ())
      << "one-way send must wait when all servers have weight 0";
    EXPECT_FALSE (pending_req.result_for (50ms).has_value ())
      << "request must wait when all servers have weight 0";

    // Restore weight to 100 at runtime -> both pending operations complete.
    prov_s.get_required<fw::channel_runtime_options_t> ()
      .client_server_channel ("w0-wait")
      .configure_server_socket ()
      .peer_weight (zlink::peer_weight_t::value (100));

    const auto send_res = pending_send.result_for (5s);
    const auto req_res = pending_req.result_for (5s);
    ASSERT_TRUE (send_res && *send_res);
    ASSERT_TRUE (req_res && *req_res);
    EXPECT_EQ (3, req_res->value ().seq);
    ASSERT_TRUE (wait_until ([&] { return state->send_count.load () == 1; }));
}

// Spec 03 §3.4, §9 + 06-wire-protocol "ClientServer 방향":
// Wrong-channel message received by server:
// - Handler does NOT run
// - Request gets ProtocolError reply
// - One-way send is dropped
// - Error log emitted for EVERY message (never suppressed/batched) with:
//   server ChannelName, message ChannelName, sender RID, sender remote address
// - kind=0x01 ServiceRecord is rejected as protocol error (no admit)
TEST (ClientServerSingleDealer, WrongChannelDropsLogsPerMessageAndRepliesProtocolError)
{
    for (const bool use_store : {true, false}) {
        SCOPED_TRACE (use_store ? "store-server" : "manual-server");
        auto state = std::make_shared<tagged_server_state_t> ();
        state->tag = "billing";

        std::mutex log_mutex;
        std::vector<fw::log_record_t> error_logs;

        auto srv = fw::app_t::create ();
        srv.logging ().set_min_level (fw::log_level_t::error).use_callback_sink (
          [&] (const fw::log_record_t &rec) {
              if (rec.level == fw::log_level_t::error) {
                  std::lock_guard lock (log_mutex);
                  error_logs.push_back (rec);
              }
          });
        srv.add_zlink_framework ([use_store, state] (fw::zlink_framework_options_t &options) {
            if (use_store)
                options.add_location_store (
                  std::make_shared<fw::runtime::in_memory_location_store_t> ());
            options.services ().add_factory<tagged_server_state_t> (
              [state] (fw::service_provider_t &) { return state; },
              fw::service_lifetime_t::singleton);
            options.add_client_server_channel ("billing")
              .server ()
              .listen ()
              .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ()
              .add_send_handler<tagged_send_handler_t, cs_oneway_t> ();
        });
        auto prov = srv.advanced ().services ().build_provider ();
        running_app_t run_srv (srv);
        ASSERT_TRUE (run_srv.wait_ready ());
        const auto ep = prov.get_required<fw::framework_runtime_t> ()
                          .listener_status (fw::listener_kind_t::client_server, "billing")
                          .endpoint;

        zlink::context_t ctx;
        zlink::dealer_socket_t dealer (ctx);
        dealer.options ().linger (0ms);
        const auto sender_rid = zlink::routing_id_t::from ("wrong-chan-peer");
        dealer.set_routing_id (sender_rid);
        auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
        fw::test::completion_poller_driver_t completions (dealer);
        dealer.connect (ep);
        ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

        // 2 wrong-channel requests -> both must receive ProtocolError reply.
        for (int i = 0; i < 2; ++i) {
            auto rec = make_channel_record (messaging::message_kind_t::request, "orders",
                                            cs_echo_request_t::packet_name,
                                            R"({"seq":1,"payload":"x"})", "c" + std::to_string (i));
            const auto reply =
              await_raw_reply (dealer.request ().message (rec).timeout (3s).async ().reply)
                .result ();
            ASSERT_TRUE (reply) << "wrong-channel request must receive ProtocolError reply";
            const auto wire = protocol::decode_record (reply.value (), protocol::record_kind_t::channel);
            const auto header = messaging::envelope_codec_t{}.decode_header (wire.head, false);
            ASSERT_TRUE (header);
            EXPECT_EQ (messaging::message_kind_t::error, header.value ().kind);
            EXPECT_EQ ("protocol_error", header.value ().error_code.value_or (""));
        }

        // 2 wrong-channel one-way sends -> dropped, still logged per message.
        for (int i = 0; i < 2; ++i) {
            auto rec = make_channel_record (messaging::message_kind_t::command, "orders",
                                            cs_oneway_t::packet_name, R"({"seq":2})");
            dealer.send ().message (rec).submit ();
        }

        // Send a valid request afterward to fence processing of the 2 preceding one-way sends.
        {
            auto rec = make_channel_record (messaging::message_kind_t::request, "billing",
                                            cs_echo_request_t::packet_name,
                                            R"({"seq":99,"payload":"ok"})", "ok-fence");
            const auto reply =
              await_raw_reply (dealer.request ().message (rec).timeout (3s).async ().reply)
                .result ();
            ASSERT_TRUE (reply);
            EXPECT_EQ (1, state->request_count.load ());
        }
        EXPECT_EQ (0, state->send_count.load ()) << "wrong-channel sends must not run handler";

        // Verify ALL 4 wrong-channel messages produced individual error logs (not suppressed).
        ASSERT_TRUE (wait_until ([&] {
            std::lock_guard lock (log_mutex);
            return error_logs.size () >= 4u;
        }));
        {
            std::lock_guard lock (log_mutex);
            int matched = 0;
            for (const auto &entry : error_logs) {
                std::map<std::string, std::string> fields;
                for (const auto &f : entry.fields)
                    fields.emplace (f.key, f.value);
                // S9 + P6: verify exact event name, exact sender RID, and real remote address.
                const bool has_event = entry.message == "zlink.runtime.client_server.wrong_channel";
                const bool has_server = fields["server_channel"] == "billing";
                const bool has_msg = fields["message_channel"] == "orders";
                const bool has_rid = fields["sender_rid"] == "wrong-chan-peer";
                const bool has_addr = fields["sender_address"].rfind ("tcp://", 0) == 0;
                if (has_event && has_server && has_msg && has_rid && has_addr)
                    ++matched;
            }
            EXPECT_EQ (4, matched) << "expected 4 zlink.runtime.client_server.wrong_channel logs "
                                      "with server_channel=billing, message_channel=orders, "
                                      "sender_rid=wrong-chan-peer, and tcp:// sender_address";
        }

        // kind=0x01 ServiceRecord (hello) must NOT receive an admit reply.
        {
            auto hello = zlink::message_t::from (
              protocol::encode_control_record (protocol::encode_client_server_client_admission (
                protocol::service_command_t::kHello, {"billing", "default", 16 * 1024 * 1024})));
            const auto hello_reply =
              await_raw_reply (dealer.request ().message (hello).timeout (300ms).async ().reply)
                .result ();
            if (hello_reply) {
                const auto wire = protocol::decode_record (hello_reply.value ());
                EXPECT_NE (protocol::record_kind_t::service, wire.kind)
                  << "Server must not answer hello with kind=0x01 admit";
            }
        }

        mon.close ();
        dealer.close ();
    }
}

// Spec 05-transport-liveness.ko.md §3.1:
// ClientServer client and server sockets set the 5 TCP keepalive / maxrt options:
// KEEPALIVE=1, IDLE=5s, INTVL=5s, CNT=2, MAXRT=15000ms.
TEST (ClientServerSingleDealer, TcpKeepaliveAndMaxRtOptionsAppliedToServerSocket)
{
    protocol::client_server_server_admission_t desc{
      "tcp-opts", {'s', 'r', 'v'}, 1, 1, 100, fw::runtime::mesh::service_node_state_t::serving,
      "default", 16 * 1024 * 1024, "tcp://127.0.0.1:0"};
    cs::raw_client_server_server_t server (
      fw::test::runtime_failure_options (cs::raw_client_server_server_options_t{desc}));
    server.start ();

    const auto opts = server.router ().options ();
    EXPECT_EQ (zlink::tcp_keepalive_mode_t::on, opts.tcp_keepalive ());
    EXPECT_EQ (std::chrono::seconds (5), opts.tcp_keepalive_idle ());
    EXPECT_EQ (std::chrono::seconds (5), opts.tcp_keepalive_interval ());
    EXPECT_EQ (2, opts.tcp_keepalive_count ());
    EXPECT_EQ (std::chrono::milliseconds (15000), opts.tcp_max_rt ());
    EXPECT_EQ (100u, opts.peer_weight ().value ());

    server.close ();
}

// Spec 03 §5 + 06-wire-protocol §2:
// - Client does not re-check reply correlation_id (Core matches request/reply by sequence)
// - Client does not enforce sender's own max_message_size on outbound messages
TEST (ClientServerSingleDealer, ClientSkipsCorrelationIdRecheckAndSenderMaxMessageSizeCheck)
{
    zlink::context_t ctx;
    zlink::router_socket_t router (ctx);
    router.options ().linger (0ms);
    router.options ().max_message_size (zlink::byte_size_t::bytes (16 * 1024 * 1024));
    router.set_routing_id (zlink::routing_id_t::from ("raw-no-recheck"));
    router.bind ("tcp://127.0.0.1:0");
    const auto ep = router.options ().last_endpoint ();

    std::atomic_bool stop{false};
    std::thread srv_thread ([&] {
        zlink::poller_t poller;
        poller.add (router, zlink::poll_event_flag_t::pollin, 1);
        while (!stop.load (std::memory_order_acquire)) {
            zlink::poll_event_t ev;
            if (poller.wait (&ev, 1, 20ms) != 1)
                continue;
            zlink::received_t rec;
            while (router.recv (rec, zlink::recv_flags_t::dontwait) == 0) {
                const auto wire = protocol::decode_record (rec.parts ());
                if (wire.kind == protocol::record_kind_t::channel && rec.reply_token ()
                    && rec.routing_id ()) {
                    const auto header =
                      messaging::envelope_codec_t{}.decode_header (wire.head, false);
                    if (header) {
                        const auto req = parse_echo_request (wire.payload);
                        // Deliberately put a DIFFERENT correlation_id in the reply!
                        messaging::envelope_header_t reply_header;
                        reply_header.kind = messaging::message_kind_t::response;
                        reply_header.channel_name = header.value ().channel_name;
                        reply_header.message_name = header.value ().message_name;
                        reply_header.content_type = "application/json";
                        reply_header.correlation_id = "different-corr-id";
                        const auto body = zlink::message_t::from_json (
                          cs_echo_reply_t{req.seq, "raw", req.payload.size ()});
                        auto reply_msg = messaging::envelope_codec_t{}.encode_channel_record (
                          reply_header, body.bytes ());
                        router.reply (*rec.routing_id (), *rec.reply_token ())
                          .message (reply_msg)
                          .submit ();
                    }
                }
                rec.close ();
            }
        }
    });
    thread_stop_guard_t guard{stop, {&srv_thread}};

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        options.add_client_server_channel ("no-recheck").client ().connect (ep);
    });
    auto prov = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &channels = prov.get_required<fw::channel_client_t> ();
    const auto res = channels.request ("no-recheck", cs_echo_request_t{7, std::string (4096, 'a')})
                       .timeout (3s)
                       .async<cs_echo_reply_t> ()
                       .result ();
    ASSERT_TRUE (res) << (res.error () ? res.error ()->what () : "failed");
    EXPECT_EQ (7, res.value ().seq);
    EXPECT_EQ (4096u, res.value ().payload_size);

    // Also verify sender max_message_size does not block outbound requests in Framework
    // (Dup C: Core max_message_size is an inbound limit per socket).
    {
        fw::zlink_builder_t builder;
        builder.channel ("no-recheck-size")
          .enable_client ()
          .connect (ep)
          .max_message_size (zlink::byte_size_t::bytes (512));
        auto bus = builder.message_bus ();
        fw::serializer_registry_t serializers;
        fw::detail::channel_runtime_t::from (bus).bind_serializers (serializers);
        fw::detail::channel_runtime_t::from (bus).bind_core_context (
          std::make_shared<zlink::context_t> ());
        fw::detail::channel_runtime_t::from (bus).add_client_manual_connection ("no-recheck-size",
                                                                                ep);
        fw::channel_client_t raw_client (bus);
        const auto size_res =
          raw_client.request ("no-recheck-size", cs_echo_request_t{8, std::string (4096, 'b')})
            .timeout (3s)
            .async<cs_echo_reply_t> ()
            .result ();
        ASSERT_TRUE (size_res) << (size_res.error () ? size_res.error ()->what ()
                                                     : "sender max_message_size blocked outbound");
        EXPECT_EQ (8, size_res.value ().seq);
        EXPECT_EQ (4096u, size_res.value ().payload_size);
        fw::detail::channel_runtime_t::from (bus).close ();
    }

    client.stop ();
    run_c.join ();
    stop.store (true, std::memory_order_release);
    srv_thread.join ();
    router.close ();
}

// Spec 03 §7, §9:
// When one server disconnects abruptly, only in-flight requests on that server fail with
// Unavailable; in-flight requests on another server complete normally.
// Spec 03 §7, §9:
// When one of two connected servers abruptly disconnects (socket closed without replying),
// only the in-flight request routed to that server fails; the in-flight request on the
// surviving server still completes normally.
TEST (ClientServerSingleDealer, SingleServerDisconnectFailsOnlyThatServersInflightRequest)
{
    zlink::context_t raw_ctx;
    auto router_a = std::make_unique<zlink::router_socket_t> (raw_ctx);
    router_a->options ().linger (0ms);
    router_a->options ().peer_weight (zlink::peer_weight_t::value (100));
    router_a->set_routing_id (zlink::routing_id_t::from ("partial-disc-A"));
    router_a->bind ("tcp://127.0.0.1:0");
    const auto ep_a = router_a->options ().last_endpoint ();

    auto state_b = std::make_shared<tagged_server_state_t> ();
    state_b->tag = "B";
    state_b->block_requests = true;

    auto srv_b = fw::app_t::create ();
    srv_b.add_zlink_framework ([state_b] (fw::zlink_framework_options_t &options) {
        options.services ().add_factory<tagged_server_state_t> (
          [state_b] (fw::service_provider_t &) { return state_b; },
          fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("partial-disc")
          .server ()
          .listen ()
          .set_weight (100)
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
    });
    auto prov_b = srv_b.advanced ().services ().build_provider ();
    running_app_t run_b (srv_b);
    ASSERT_TRUE (run_b.wait_ready ());
    const auto ep_b = prov_b.get_required<fw::framework_runtime_t> ()
                        .listener_status (fw::listener_kind_t::client_server, "partial-disc")
                        .endpoint;

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        options.add_client_server_channel ("partial-disc")
          .client ()
          .connect (ep_a)
          .connect (ep_b);
    });
    auto prov_c = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());
    auto &cs_runtime = prov_c.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (
      wait_until ([&] { return cs_runtime.snapshot ("partial-disc").ready_target_count == 2u; }));

    auto &channels = prov_c.get_required<fw::channel_client_t> ();
    auto req_1 = channels.request ("partial-disc", cs_echo_request_t{1, "one"})
                   .timeout (5s)
                   .async<cs_echo_reply_t> ();
    auto req_2 = channels.request ("partial-disc", cs_echo_request_t{2, "two"})
                   .timeout (5s)
                   .async<cs_echo_reply_t> ();

    // Receive the request that landed on raw Server A and hold it without replying.
    zlink::received_t held_on_a;
    router_a->options ().recv_timeout (3s);
    ASSERT_EQ (0, router_a->recv (held_on_a));
    held_on_a.close ();
    state_b->wait_entered (3s);

    // Abruptly close Server A without sending a reply.
    router_a->close ();
    router_a.reset ();

    // Release Server B: one request fails (Server A disconnected), the other succeeds on B!
    state_b->release ();
    const auto r1 = req_1.result_for (5s);
    const auto r2 = req_2.result_for (5s);
    ASSERT_TRUE (r1.has_value () && r2.has_value ());
    const int succeeded_on_b =
      ((*r1 && r1->value ().server_tag == "B") ? 1 : 0)
      + ((*r2 && r2->value ().server_tag == "B") ? 1 : 0);
    const int failed_on_a = (!*r1 ? 1 : 0) + (!*r2 ? 1 : 0);
    EXPECT_EQ (1, succeeded_on_b);
    EXPECT_EQ (1, failed_on_a);
    const auto &failed_result = !*r1 ? *r1 : *r2;
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, failed_result.error_kind ())
      << (failed_result.error () ? failed_result.error ()->what () : "no error");
}

// Spec 03 §4, §9: Weight bounds 0, 100, 10000 accepted; -1 and 10001 rejected at startup & runtime.
TEST (ClientServerSingleDealer, WeightBoundsValidatedAtStartupAndRuntime)
{
    for (const int invalid : {-1, 10001}) {
        auto app = fw::app_t::create ();
        EXPECT_THROW (
          app.add_zlink_framework ([invalid] (fw::zlink_framework_options_t &options) {
              options.add_client_server_channel ("weight-bounds")
                .server ()
                .listen ()
                .set_weight (invalid);
          }),
          std::exception);
    }

    auto state = std::make_shared<tagged_server_state_t> ();
    auto app = fw::app_t::create ();
    app.add_zlink_framework ([state] (fw::zlink_framework_options_t &options) {
        options.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("weight-bounds")
          .server ()
          .listen ()
          .set_weight (10000)
          .add_send_handler<tagged_send_handler_t, cs_oneway_t> ();
    });
    auto prov = app.advanced ().services ().build_provider ();
    running_app_t run (app);
    ASSERT_TRUE (run.wait_ready ());

    auto &opts = prov.get_required<fw::channel_runtime_options_t> ();
    EXPECT_NO_THROW (opts.client_server_channel ("weight-bounds")
                       .configure_server_socket ()
                       .peer_weight (zlink::peer_weight_t::value (0)));
    EXPECT_NO_THROW (opts.client_server_channel ("weight-bounds")
                       .configure_server_socket ()
                       .peer_weight (zlink::peer_weight_t::value (10000)));
    EXPECT_THROW (opts.client_server_channel ("weight-bounds")
                    .configure_server_socket ()
                    .peer_weight (zlink::peer_weight_t::value (10001)),
                  std::invalid_argument);
}

// Design §5.2 #3 + Spec 03 §4, §9 (one-way send):
// One server is PAUSED (receive_flow_state::paused), the other has room -> sends bypass paused server.
TEST (ClientServerSingleDealer, SendBypassesPausedServer)
{
    zlink::context_t ctx;
    zlink::router_socket_t router_a (ctx);
    zlink::router_socket_t router_b (ctx);
    router_a.options ().linger (0ms);
    router_b.options ().linger (0ms);
    router_a.set_routing_id (zlink::routing_id_t::from ("pause-send-a"));
    router_b.set_routing_id (zlink::routing_id_t::from ("pause-send-b"));
    router_a.options ().peer_weight (zlink::peer_weight_t::value (100));
    router_b.options ().peer_weight (zlink::peer_weight_t::value (300));
    router_a.bind ("tcp://127.0.0.1:0");
    router_b.bind ("tcp://127.0.0.1:0");
    const auto ep_a = router_a.options ().last_endpoint ();
    const auto ep_b = router_b.options ().last_endpoint ();

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        options.add_client_server_channel ("bypass-send")
          .client ()
          .connect (ep_a)
          .connect (ep_b);
    });
    auto prov = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());
    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (
      wait_until ([&] { return cs_runtime.snapshot ("bypass-send").ready_target_count == 2u; }));

    // Pause router_b (weight 300).
    router_b.set_receive_flow_state (zlink::receive_flow_state_t::paused);
    std::this_thread::sleep_for (100ms);

    auto &channels = prov.get_required<fw::channel_client_t> ();
    for (int i = 0; i < 20; ++i) {
        const auto sent = channels.send ("bypass-send", cs_oneway_t{i}).async ().result_for (2s);
        ASSERT_TRUE (sent && *sent) << "send " << i << " blocked on paused server";
    }

    int received_a = 0;
    const auto deadline = std::chrono::steady_clock::now () + 3s;
    while (received_a < 20 && std::chrono::steady_clock::now () < deadline) {
        zlink::received_t rec;
        if (router_a.recv (rec, zlink::recv_flags_t::dontwait) == 0) {
            ++received_a;
            rec.close ();
        } else {
            std::this_thread::sleep_for (2ms);
        }
    }
    EXPECT_EQ (20, received_a) << "all 20 sends must bypass paused server B and land on A";

    client.stop ();
    run_c.join ();
    router_a.close ();
    router_b.close ();
}

// Design §5.2 #3 + Spec 03 §4, §9 (request):
// NOTE: Depends on Core fix from D:/t/wt/coresel (zlink_request(DONTWAIT) skipping paused/full
// pipe). Expected to fail until that Core commit is merged.
TEST (ClientServerSingleDealer, RequestBypassesPausedServer)
{
    zlink::context_t ctx;
    zlink::router_socket_t router_a (ctx);
    zlink::router_socket_t router_b (ctx);
    router_a.options ().linger (0ms);
    router_b.options ().linger (0ms);
    router_a.set_routing_id (zlink::routing_id_t::from ("pause-req-a"));
    router_b.set_routing_id (zlink::routing_id_t::from ("pause-req-b"));
    router_a.options ().peer_weight (zlink::peer_weight_t::value (100));
    router_b.options ().peer_weight (zlink::peer_weight_t::value (300));
    router_a.bind ("tcp://127.0.0.1:0");
    router_b.bind ("tcp://127.0.0.1:0");
    const auto ep_a = router_a.options ().last_endpoint ();
    const auto ep_b = router_b.options ().last_endpoint ();

    std::atomic_bool stop{false};
    std::atomic_int app_a{0};
    std::thread th_a ([&] {
        zlink::poller_t poller;
        poller.add (router_a, zlink::poll_event_flag_t::pollin, 1);
        while (!stop.load (std::memory_order_acquire)) {
            zlink::poll_event_t ev;
            if (poller.wait (&ev, 1, 20ms) != 1)
                continue;
            zlink::received_t rec;
            while (router_a.recv (rec, zlink::recv_flags_t::dontwait) == 0) {
                const auto wire = protocol::decode_record (rec.parts ());
                if (wire.kind == protocol::record_kind_t::channel && rec.reply_token ()
                    && rec.routing_id ()) {
                    const auto header =
                      messaging::envelope_codec_t{}.decode_header (wire.head, false);
                    if (header) {
                        app_a.fetch_add (1, std::memory_order_acq_rel);
                        const auto req = parse_echo_request (wire.payload);
                        messaging::envelope_header_t rh;
                        rh.kind = messaging::message_kind_t::response;
                        rh.channel_name = header.value ().channel_name;
                        rh.message_name = header.value ().message_name;
                        rh.content_type = "application/json";
                        const auto body =
                          zlink::message_t::from_json (cs_echo_reply_t{req.seq, "A", 0});
                        auto reply_msg =
                          messaging::envelope_codec_t{}.encode_channel_record (rh, body.bytes ());
                        router_a.reply (*rec.routing_id (), *rec.reply_token ())
                          .message (reply_msg)
                          .submit ();
                    }
                }
                rec.close ();
            }
        }
    });
    thread_stop_guard_t guard{stop, {&th_a}};

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        options.add_client_server_channel ("bypass-req")
          .client ()
          .connect (ep_a)
          .connect (ep_b);
    });
    auto prov = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());
    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (
      wait_until ([&] { return cs_runtime.snapshot ("bypass-req").ready_target_count == 2u; }));

    // Pause router_b (weight 300).
    router_b.set_receive_flow_state (zlink::receive_flow_state_t::paused);
    std::this_thread::sleep_for (100ms);

    auto &channels = prov.get_required<fw::channel_client_t> ();
    for (int i = 0; i < 20; ++i) {
        const auto res = channels.request ("bypass-req", cs_echo_request_t{i, ""})
                           .timeout (1s)
                           .async<cs_echo_reply_t> ()
                           .result ();
        ASSERT_TRUE (res) << "request " << i << " failed instead of bypassing paused server B: "
                          << (res.error () ? res.error ()->what () : "unknown");
        EXPECT_EQ ("A", res.value ().server_tag);
    }
    EXPECT_EQ (20, app_a.load ());

    client.stop ();
    run_c.join ();
    stop.store (true, std::memory_order_release);
    th_a.join ();
    router_a.close ();
    router_b.close ();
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

// Spec 03 §8:
// When a Store server passes fencing deadline without renewing its owner lease,
// it sets ZLINK_ROUTER_OPT_WEIGHT = 0 and rejects new work. When the lease recovers,
// it restores ZLINK_ROUTER_OPT_WEIGHT > 0.
TEST (ClientServerSingleDealer, FencingDeadlineSetsRouterWeightZeroAndRestoresOnRenew)
{
    auto store = std::make_shared<fault_injectable_store_t> ();
    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "FENCE";

    auto srv = fw::app_t::create ();
    srv.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
        auto &loc = options.configure_locations ();
        loc.owner_lease_ttl = 600ms;
        loc.owner_lease_renew_interval = 100ms;
        loc.owner_lease_renew_timeout = 120ms;
        loc.owner_lease_fencing_margin = 100ms;
        loc.polling_interval = 100ms;
        options.add_location_store (store);
        options.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("fence-weight")
          .server ()
          .listen ()
          .set_weight (100)
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
    });
    auto prov = srv.advanced ().services ().build_provider ();
    running_app_t run_srv (srv);
    ASSERT_TRUE (run_srv.wait_ready ());
    const auto ep = prov.get_required<fw::framework_runtime_t> ()
                      .listener_status (fw::listener_kind_t::client_server, "fence-weight")
                      .endpoint;

    zlink::context_t ctx;
    zlink::dealer_socket_t dealer (ctx);
    dealer.options ().linger (0ms);
    auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready
                                    | zlink::monitor_event::peer_weight_changed);
    dealer.connect (ep);
    ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

    // Inject Store outage so owner lease expires past fencing deadline.
    store->fail_writes.store (true, std::memory_order_release);
    std::uint64_t weight_val = 999;
    ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::peer_weight_changed, 3s, &weight_val))
      << "server did not publish ZLINK_ROUTER_OPT_WEIGHT=0 after fencing deadline";
    EXPECT_EQ (0u, weight_val);

    // S9 + P6: A request arriving while fenced must end with Rejected (not Unavailable) without
    // invoking the handler, and a fenced one-way send must be dropped and recorded once.
    {
        protocol::client_server_server_admission_t fdesc{
          "fence-inflight", {'f', 'n'}, 1, 1, 100, fw::runtime::mesh::service_node_state_t::serving,
          "default", 16 * 1024 * 1024, "tcp://127.0.0.1:0"};
        cs::raw_client_server_server_t fserver (
          fw::test::runtime_failure_options (cs::raw_client_server_server_options_t{fdesc}));
        fserver.start ();

        std::mutex err_mutex;
        std::vector<fw::message_dispatch_error_event_t> errors;
        fw::dispatch_options_t dispatch_opts;
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          dispatch_opts, [&] (const fw::message_dispatch_error_event_t &ev) {
              std::lock_guard lock (err_mutex);
              errors.push_back (ev);
          });

        zlink::dealer_socket_t fdealer (ctx);
        fdealer.options ().linger (0ms);
        fdealer.set_routing_id (zlink::routing_id_t::from ("fence-inflight-cli"));
        auto fmon = fdealer.monitor_open (zlink::monitor_event::connection_ready);
        fw::test::completion_poller_driver_t fcompletions (fdealer);
        fdealer.connect (fserver.endpoint ());
        ASSERT_TRUE (wait_for_monitor (fmon, zlink::monitor_event::connection_ready));

        // Send a request and a one-way send BEFORE fencing takes effect (in-flight on the wire).
        auto req_rec = make_channel_record (messaging::message_kind_t::request, "fence-inflight",
                                            cs_echo_request_t::packet_name,
                                            R"({"seq":77,"payload":"fenced"})", "fence-c1");
        auto pending =
          await_raw_reply (fdealer.request ().message (req_rec).timeout (2s).async ().reply);
        auto send_rec = make_channel_record (messaging::message_kind_t::command, "fence-inflight",
                                             cs_oneway_t::packet_name,
                                             R"({"seq":78,"payload":"fenced-ow"})");
        fdealer.send ().message (send_rec).submit ();
        // Wait until the frames reach the server socket, then fence the server before pumping.
        ASSERT_TRUE (fserver.poll (2s).has_value ());
        fserver.set_fenced (true);

        int pumped = 0;
        const auto pump_dl = std::chrono::steady_clock::now () + 2s;
        while (pumped < 2 && std::chrono::steady_clock::now () < pump_dl) {
            const auto r =
              fserver.pump_one (nullptr, nullptr, nullptr, &dispatch_opts).result ().value ();
            if (r != cs::client_server_pump_result_t::no_data)
                ++pumped;
            else
                std::this_thread::sleep_for (1ms);
        }
        ASSERT_EQ (2, pumped);

        const auto reply = pending.result ();
        ASSERT_TRUE (reply) << "fenced server must reply Rejected rather than timing out";
        const auto wire = protocol::decode_record (reply.value (), protocol::record_kind_t::channel);
        const auto decoded = messaging::envelope_codec_t{}.decode_header (wire.head, false);
        ASSERT_TRUE (decoded);
        EXPECT_EQ (messaging::message_kind_t::error, decoded.value ().kind);
        EXPECT_EQ ("rejected", decoded.value ().error_code.value_or (""))
          << "fenced request must return Rejected, not Unavailable";

        {
            std::lock_guard lock (err_mutex);
            const auto send_drops = std::count_if (
              errors.begin (), errors.end (), [] (const auto &ev) {
                  return ev.message_kind == fw::dispatch_message_kind_t::send
                         && ev.action == fw::dispatch_error_action_t::drop;
              });
            EXPECT_EQ (1, send_drops)
              << "fenced one-way send must be dropped and recorded once (spec 03:522)";
        }

        fmon.close ();
        fdealer.close ();
        fserver.close ();
    }

    // Recover Store so owner lease renews and weight restores to 100.
    store->fail_writes.store (false, std::memory_order_release);
    weight_val = 0;
    ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::peer_weight_changed, 3s, &weight_val))
      << "server did not restore ZLINK_ROUTER_OPT_WEIGHT after lease recovery";
    EXPECT_EQ (100u, weight_val);

    mon.close ();
    dealer.close ();
}

// Spec 03 §3.1, §4.1, §9:
// Same-process Client and Server on the same ChannelName without manual Connect() or Store:
// the channel's single DEALER connects to the local server endpoint and dispatches over transport.
TEST (ClientServerSingleDealer, SameProcessLocalServerCommunicatesViaSingleDealer)
{
    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "LOCAL";

    auto app = fw::app_t::create ();
    app.add_zlink_framework ([state] (fw::zlink_framework_options_t &options) {
        options.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        auto ch = options.add_client_server_channel ("local-single");
        ch.server ()
          .listen ()
          .set_weight (100)
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
        ch.client ();
    });
    auto prov = app.advanced ().services ().build_provider ();
    running_app_t run_app (app);
    ASSERT_TRUE (run_app.wait_ready ());

    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("local-single"); }));

    auto &channels = prov.get_required<fw::channel_client_t> ();
    const auto res = channels.request ("local-single", cs_echo_request_t{42, "self"})
                       .timeout (3s)
                       .async<cs_echo_reply_t> ()
                       .result ();
    ASSERT_TRUE (res) << (res.error () ? res.error ()->what () : "local request failed");
    EXPECT_EQ (42, res.value ().seq);
    EXPECT_EQ ("LOCAL", res.value ().server_tag);
    EXPECT_EQ (1, state->request_count.load ());
}

// Spec 05-transport-liveness.ko.md §3.1:
// ClientServer client DEALER socket sets the 5 TCP keepalive / maxrt options and linger(0ms).
TEST (ClientServerSingleDealer, TcpKeepaliveAndMaxRtOptionsAppliedToClientSocket)
{
    cs::raw_client_server_client_options_t opts;
    opts.channel_name = "tcp-client-opts";
    opts.runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ();
    cs::raw_client_server_client_t client (std::move (opts));
    client.start ();

    const auto socket_opts = client.dealer ().options ();
    EXPECT_EQ (zlink::tcp_keepalive_mode_t::on, socket_opts.tcp_keepalive ());
    EXPECT_EQ (std::chrono::seconds (5), socket_opts.tcp_keepalive_idle ());
    EXPECT_EQ (std::chrono::seconds (5), socket_opts.tcp_keepalive_interval ());
    EXPECT_EQ (2, socket_opts.tcp_keepalive_count ());
    EXPECT_EQ (std::chrono::milliseconds (15000), socket_opts.tcp_max_rt ());
    EXPECT_EQ (std::chrono::milliseconds (0), socket_opts.linger ());

    client.close ();
}

// Spec 02-channel-messaging.ko.md §8 (reply-route-remains) & 06-wire-protocol.ko.md:191:
// - Request with unparseable ChannelHeader: server MUST NOT reply, records failure once.
// - Request with parseable header & valid correlation_id but invalid field (missing message_name):
//   server replies ProtocolError and records failure once.
TEST (ClientServerSingleDealer, MalformedHeaderRequestReceivesNoReplyAndRecordsErrorOnce)
{
    for (const bool manual_path : {false, true}) {
        SCOPED_TRACE (manual_path ? "manual-accept" : "store-pump");
        protocol::client_server_server_admission_t desc{
          "malformed-hdr", {'m', 'h', 's'}, 1, 1, 100,
          fw::runtime::mesh::service_node_state_t::serving, "default", 16 * 1024 * 1024,
          "tcp://127.0.0.1:0"};
        cs::raw_client_server_server_t server (
          fw::test::runtime_failure_options (cs::raw_client_server_server_options_t{desc}));
        server.start ();

        std::mutex err_mutex;
        std::vector<fw::message_dispatch_error_event_t> errors;
        fw::dispatch_options_t dispatch_options;
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          dispatch_options, [&] (const fw::message_dispatch_error_event_t &event) {
              std::lock_guard lock (err_mutex);
              errors.push_back (event);
          });

        zlink::context_t ctx;
        zlink::dealer_socket_t dealer (ctx);
        dealer.options ().linger (0ms);
        dealer.set_routing_id (zlink::routing_id_t::from ("malformed-client"));
        auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
        fw::test::completion_poller_driver_t completions (dealer);
        dealer.connect (server.endpoint ());
        ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

        const auto pump_one_inbound = [&] {
            const auto deadline = std::chrono::steady_clock::now () + 3s;
            while (std::chrono::steady_clock::now () < deadline) {
                if (manual_path) {
                    zlink::received_t rec;
                    if (server.router ().recv (rec, zlink::recv_flags_t::dontwait) == 0) {
                        const bool accepted = server.accept_manual_inbound (rec, &dispatch_options);
                        rec.close ();
                        EXPECT_FALSE (accepted);
                        return true;
                    }
                } else {
                    const auto res =
                      server.pump_one (nullptr, nullptr, nullptr, &dispatch_options).result ().value ();
                    if (res != cs::client_server_pump_result_t::no_data) {
                        EXPECT_EQ (cs::client_server_pump_result_t::protocol_error, res);
                        return true;
                    }
                }
                std::this_thread::sleep_for (1ms);
            }
            return false;
        };

        // Case 1: unparseable header bytes ("{") -> NO reply, 1 dispatch error (action=drop).
        {
            auto bad_wire = protocol::encode_record (
              protocol::record_kind_t::channel,
              std::as_bytes (std::span<const char> ("{", 1)),
              std::as_bytes (std::span<const char> ("{}", 2)));
            auto pending =
              await_raw_reply (dealer.request ().message (bad_wire).timeout (300ms).async ().reply);
            ASSERT_TRUE (pump_one_inbound ());
            const auto reply = pending.result ();
            EXPECT_FALSE (reply) << "unparseable ChannelHeader request must NOT receive a reply";
            std::lock_guard lock (err_mutex);
            ASSERT_EQ (1u, errors.size ());
            EXPECT_EQ (fw::dispatch_error_reason_t::invalid_frame, errors[0].reason);
            EXPECT_EQ (fw::dispatch_error_action_t::drop, errors[0].action);
        }

        // Case 2: parseable header with valid correlation_id but invalid metadata (empty key) ->
        // ProtocolError reply + 1 dispatch error (action=reply_error).
        {
            zlink::framework::channel::v1::ChannelHeader proto_hdr;
            proto_hdr.set_kind (zlink::framework::channel::v1::REQUEST);
            proto_hdr.set_channel_name ("malformed-hdr");
            proto_hdr.set_message_name ("malformed.req");
            proto_hdr.set_content_type ("application/json");
            proto_hdr.set_correlation_id ("corr-ok-1");
            auto *bad_meta = proto_hdr.add_metadata ();
            bad_meta->set_key ("");
            bad_meta->set_value ("empty-key");
            const auto encoded_hdr = proto_hdr.SerializeAsString ();
            auto bad_field_wire = protocol::encode_record (
              protocol::record_kind_t::channel,
              std::as_bytes (std::span (encoded_hdr.data (), encoded_hdr.size ())),
              std::as_bytes (std::span<const char> ("{}", 2)));
            auto pending = await_raw_reply (
              dealer.request ().message (bad_field_wire).timeout (3s).async ().reply);
            ASSERT_TRUE (pump_one_inbound ());
            const auto reply = pending.result ();
            ASSERT_TRUE (reply) << "parseable header with valid correlation_id must get error reply";
            const auto wire = protocol::decode_record (reply.value (), protocol::record_kind_t::channel);
            const auto decoded = messaging::envelope_codec_t{}.decode_header (wire.head, false);
            ASSERT_TRUE (decoded);
            EXPECT_EQ (messaging::message_kind_t::error, decoded.value ().kind);
            EXPECT_EQ ("protocol_error", decoded.value ().error_code.value_or (""));
            EXPECT_EQ ("corr-ok-1", std::string_view (decoded.value ().correlation_id));
            std::lock_guard lock (err_mutex);
            ASSERT_EQ (2u, errors.size ());
            EXPECT_EQ (fw::dispatch_error_reason_t::invalid_frame, errors[1].reason);
            EXPECT_EQ (fw::dispatch_error_action_t::reply_error, errors[1].action);
        }

        mon.close ();
        dealer.close ();
        server.close ();
    }
}

// Measures wire frames and transport sockets per message on the single-DEALER path.
TEST (ClientServerSingleDealer, SingleDealerHotPathStepsMeasurement)
{
    zlink::context_t ctx;
    zlink::router_socket_t router (ctx);
    router.options ().linger (0ms);
    router.options ().peer_weight (zlink::peer_weight_t::value (100));
    router.set_routing_id (zlink::routing_id_t::from ("step-srv"));
    router.bind ("tcp://127.0.0.1:0");
    const auto ep = router.options ().last_endpoint ();

    std::atomic_int total_frames{0};
    std::atomic_int control_frames{0};
    std::atomic_int app_frames{0};
    std::atomic_bool stop{false};
    std::set<std::string> peer_rids;
    std::mutex rid_mutex;

    std::thread srv_thread ([&] {
        zlink::poller_t poller;
        poller.add (router, zlink::poll_event_flag_t::pollin, 1);
        while (!stop.load (std::memory_order_acquire)) {
            zlink::poll_event_t ev;
            if (poller.wait (&ev, 1, 10ms) != 1)
                continue;
            zlink::received_t rec;
            while (router.recv (rec, zlink::recv_flags_t::dontwait) == 0) {
                ++total_frames;
                if (rec.routing_id ()) {
                    std::lock_guard lock (rid_mutex);
                    peer_rids.insert (rec.routing_id ()->to_string ());
                }
                const auto wire = protocol::decode_record (rec.parts ());
                if (wire.kind == protocol::record_kind_t::service) {
                    ++control_frames;
                } else if (wire.kind == protocol::record_kind_t::channel && rec.reply_token ()
                           && rec.routing_id ()) {
                    ++app_frames;
                    const auto header =
                      messaging::envelope_codec_t{}.decode_header (wire.head, false);
                    if (header) {
                        messaging::envelope_header_t reply_hdr;
                        reply_hdr.kind = messaging::message_kind_t::response;
                        reply_hdr.channel_name = header.value ().channel_name;
                        reply_hdr.message_name = header.value ().message_name;
                        reply_hdr.content_type = "application/json";
                        reply_hdr.correlation_id = header.value ().correlation_id;
                        const auto body =
                          zlink::message_t::from_json (cs_echo_reply_t{1, "step", 2});
                        auto msg = messaging::envelope_codec_t{}.encode_channel_record (
                          reply_hdr, body.bytes ());
                        router.reply (*rec.routing_id (), *rec.reply_token ())
                          .message (msg)
                          .submit ();
                    }
                }
                rec.close ();
            }
        }
    });
    thread_stop_guard_t guard{stop, {&srv_thread}};

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        options.add_client_server_channel ("step-measure").client ().connect (ep);
    });
    auto prov = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &channels = prov.get_required<fw::channel_client_t> ();
    constexpr int kRequests = 50;
    for (int i = 0; i < kRequests; ++i) {
        const auto res = channels.request ("step-measure", cs_echo_request_t{i, "ok"})
                           .timeout (3s)
                           .async<cs_echo_reply_t> ()
                           .result ();
        ASSERT_TRUE (res) << (res.error () ? res.error ()->what () : "failed");
    }

    stop.store (true, std::memory_order_release);
    srv_thread.join ();
    router.close ();

    std::size_t distinct_sockets = 0;
    {
        std::lock_guard lock (rid_mutex);
        distinct_sockets = peer_rids.size ();
    }
    EXPECT_EQ (1u, distinct_sockets);
    EXPECT_EQ (0, control_frames.load ());
    EXPECT_EQ (kRequests, app_frames.load ());
    EXPECT_EQ (kRequests, total_frames.load ());
    std::printf (
      "[STEP_MEASURE] requests=%d total_wire_frames=%d control_frames=%d client_sockets=%zu\n",
      kRequests, total_frames.load (), control_frames.load (), distinct_sockets);
}

// Spec 06-wire-protocol.ko.md:208-210 (Follow-up 2 item 5):
// Core rejects a message exceeding the receiver's ZLINK_OPT_MAXMSGSIZE with
// INVALID_ARGUMENT / EMSGSIZE. Both ClientServer send and request must end as Rejected.
TEST (ClientServerSingleDealer, OversizedMessageEndsRejectedOnSendAndRequest)
{
    zlink::context_t ctx;
    zlink::router_socket_t router (ctx);
    router.options ().linger (0ms);
    router.options ().max_message_size (zlink::byte_size_t::bytes (512));
    router.set_routing_id (zlink::routing_id_t::from ("raw-max-512"));
    router.bind ("tcp://127.0.0.1:0");
    const auto ep = router.options ().last_endpoint ();

    std::atomic_bool stop{false};
    std::thread srv_thread ([&] {
        zlink::poller_t poller;
        poller.add (router, zlink::poll_event_flag_t::pollin, 1);
        while (!stop.load (std::memory_order_acquire)) {
            zlink::poll_event_t ev;
            if (poller.wait (&ev, 1, 20ms) != 1)
                continue;
            zlink::received_t rec;
            while (router.recv (rec, zlink::recv_flags_t::dontwait) == 0) {
                const auto wire = protocol::decode_record (rec.parts ());
                if (wire.kind == protocol::record_kind_t::channel && rec.reply_token ()
                    && rec.routing_id ()) {
                    const auto header =
                      messaging::envelope_codec_t{}.decode_header (wire.head, false);
                    if (header) {
                        const auto req = parse_echo_request (wire.payload);
                        messaging::envelope_header_t rh;
                        rh.kind = messaging::message_kind_t::response;
                        rh.channel_name = header.value ().channel_name;
                        rh.message_name = header.value ().message_name;
                        rh.content_type = "application/json";
                        const auto body =
                          zlink::message_t::from_json (cs_echo_reply_t{req.seq, "512", 0});
                        auto reply_msg =
                          messaging::envelope_codec_t{}.encode_channel_record (rh, body.bytes ());
                        router.reply (*rec.routing_id (), *rec.reply_token ())
                          .message (reply_msg)
                          .submit ();
                    }
                }
                rec.close ();
            }
        }
    });
    thread_stop_guard_t guard{stop, {&srv_thread}};

    // Path A: app_t ClientServer runtime (raw_client_server_client_t -> raw_dealer_port_t).
    {
        auto client = fw::app_t::create ();
        client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
            options.add_client_server_channel ("oversize-app").client ().connect (ep);
        });
        auto prov = client.advanced ().services ().build_provider ();
        running_app_t run_c (client);
        ASSERT_TRUE (run_c.wait_ready ());
        auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
        ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("oversize-app"); }));

        auto &channels = prov.get_required<fw::channel_client_t> ();
        const auto small_ok = channels.request ("oversize-app", cs_echo_request_t{1, "ok"})
                                .timeout (2s)
                                .async<cs_echo_reply_t> ()
                                .result ();
        ASSERT_TRUE (small_ok);

        const auto big_send =
          channels.send ("oversize-app", cs_oneway_t{2, std::string (4096, 's')})
            .async ()
            .result ();
        ASSERT_FALSE (big_send);
        EXPECT_EQ (fw::framework_error_kind_t::rejected, big_send.error_kind ())
          << (big_send.error () ? big_send.error ()->what () : "no error");

        const auto big_req =
          channels.request ("oversize-app", cs_echo_request_t{3, std::string (4096, 'r')})
            .timeout (2s)
            .async<cs_echo_reply_t> ()
            .result ();
        ASSERT_FALSE (big_req);
        EXPECT_EQ (fw::framework_error_kind_t::rejected, big_req.error_kind ())
          << (big_req.error () ? big_req.error ()->what () : "no error");
    }

    // Path B: zlink_builder_t channel_native_client_t (channel_outbound_exchange.cpp).
    {
        fw::zlink_builder_t builder;
        builder.channel ("oversize-raw").enable_client ().connect (ep);
        auto bus = builder.message_bus ();
        fw::serializer_registry_t serializers;
        fw::detail::channel_runtime_t::from (bus).bind_serializers (serializers);
        fw::detail::channel_runtime_t::from (bus).bind_core_context (
          std::make_shared<zlink::context_t> ());
        fw::detail::channel_runtime_t::from (bus).add_client_manual_connection ("oversize-raw", ep);
        fw::channel_client_t raw_client (bus);

        const auto small_ok = raw_client.request ("oversize-raw", cs_echo_request_t{4, "ok"})
                                .timeout (2s)
                                .async<cs_echo_reply_t> ()
                                .result ();
        ASSERT_TRUE (small_ok);

        const auto big_send =
          raw_client.send ("oversize-raw", cs_oneway_t{5, std::string (4096, 's')})
            .async ()
            .result ();
        ASSERT_FALSE (big_send);
        EXPECT_EQ (fw::framework_error_kind_t::rejected, big_send.error_kind ())
          << (big_send.error () ? big_send.error ()->what () : "no error");

        const auto big_req =
          raw_client.request ("oversize-raw", cs_echo_request_t{6, std::string (4096, 'r')})
            .timeout (2s)
            .async<cs_echo_reply_t> ()
            .result ();
        ASSERT_FALSE (big_req);
        EXPECT_EQ (fw::framework_error_kind_t::rejected, big_req.error_kind ())
          << (big_req.error () ? big_req.error ()->what () : "no error");

        fw::detail::channel_runtime_t::from (bus).close ();
    }

    stop.store (true, std::memory_order_release);
    srv_thread.join ();
    router.close ();
}

// Spec 03-client-server-channel.ko.md §7 (Follow-up 2 item 7):
// When Client disconnects an endpoint while a request is in flight on that endpoint,
// Core completes the request with ZLINK_REQUEST_NOT_FOUND, which ClientServer must
// map to Unavailable (not NotFound).
TEST (ClientServerSingleDealer, ClientDisconnectFailsInflightRequestWithUnavailable)
{
    zlink::context_t ctx;
    zlink::router_socket_t router (ctx);
    router.options ().linger (0ms);
    router.options ().peer_weight (zlink::peer_weight_t::value (100));
    router.set_routing_id (zlink::routing_id_t::from ("raw-cli-disc"));
    router.bind ("tcp://127.0.0.1:0");
    const auto ep = router.options ().last_endpoint ();

    zlink::poller_t client_poller;
    cs::raw_client_server_client_options_t opts;
    opts.channel_name = "cli-disc-unavail";
    opts.runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ();
    opts.transport_poller = &client_poller;
    opts.transport_poller_slot = 1;
    opts.transport_monitor_slot = 2;
    cs::raw_client_server_client_t client (std::move (opts));
    client.start ();
    ASSERT_TRUE (client.connect_endpoint_task (ep).result ().value ());

    std::atomic_bool stop_poll{false};
    std::thread poll_thread ([&] {
        while (!stop_poll.load (std::memory_order_acquire)) {
            zlink::poll_event_t ev;
            (void) client_poller.wait (&ev, 1, 5ms);
        }
    });
    thread_stop_guard_t guard{stop_poll, {&poll_thread}};

    ASSERT_TRUE (wait_until ([&] {
        (void) client.drain_monitor_events ().result ();
        const auto targets = client.snapshot_targets_task ().result ().value ();
        return !targets.empty () && targets.front ().ready;
    }));

    // Submit a request via request_with_receiver and hold it on the server without replying.
    auto req_source = std::make_shared<fw::task_completion_source_t<fw::encoded_payload_t>> ();
    auto admitted_source = std::make_shared<fw::task_completion_source_t<void>> ();
    auto body = zlink::message_t::from (R"({"seq":1,"payload":"hold"})");
    fw::detail::request_receiver_t<fw::encoded_payload_t> receiver{
      admitted_source,
      fw::detail::request_callback_t<const fw::result_t<fw::encoded_payload_t> &> (
        [req_source] (const fw::result_t<fw::encoded_payload_t> &res) {
            req_source->complete (res);
        })};
    client.request_with_receiver (cs_echo_request_t::packet_name, "application/json",
                                  fw::detail::wire_body_t (std::move (body)),
                                  std::chrono::steady_clock::now () + 5s, {}, std::move (receiver));

    zlink::received_t held;
    router.options ().recv_timeout (3s);
    ASSERT_EQ (0, router.recv (held));
    held.close ();

    // Client disconnects the endpoint while the request is in flight -> Core returns
    // ZLINK_REQUEST_NOT_FOUND -> Framework must complete with Unavailable.
    ASSERT_TRUE (client.disconnect_endpoint_task (ep).result ().value ());
    const auto res = req_source->task ().result_for (3s);
    ASSERT_TRUE (res.has_value ());
    ASSERT_FALSE (*res);
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, res->error_kind ())
      << (res->error () ? res->error ()->what () : "no error");

    stop_poll.store (true, std::memory_order_release);
    poll_thread.join ();
    client.close ();
    router.close ();
}

// Spec 01-submit-and-completion.ko.md §10.1 (Follow-up 2 item 1):
// A request that waits in BACKPRESSURED for more than half its timeout, then is admitted
// to a server that never replies, must expire at its ORIGINAL absolute deadline
// (not admission_time + original_timeout).
TEST (ClientServerSingleDealer, WaitedRequestExpiresAtOriginalDeadlineAfterLateAdmission)
{
    zlink::context_t ctx;
    zlink::router_socket_t router (ctx);
    router.options ().linger (0ms);
    router.options ().peer_weight (zlink::peer_weight_t::value (0));
    router.set_routing_id (zlink::routing_id_t::from ("raw-late-admit"));
    router.bind ("tcp://127.0.0.1:0");
    const auto ep = router.options ().last_endpoint ();

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        options.add_client_server_channel ("waited-deadline").client ().connect (ep);
    });
    auto prov = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] {
        const auto s = cs_runtime.snapshot ("waited-deadline");
        return !s.targets.empty () && s.targets.front ().state == fw::peer_state_t::ready
               && s.targets.front ().weight == 0;
    }));

    auto &channels = prov.get_required<fw::channel_client_t> ();
    const auto started = std::chrono::steady_clock::now ();
    auto pending = channels.request ("waited-deadline", cs_echo_request_t{1, "wait"})
                     .timeout (600ms)
                     .async<cs_echo_reply_t> ();

    // Wait more than half the timeout (350ms > 300ms) with no eligible server.
    std::this_thread::sleep_for (350ms);
    ASSERT_FALSE (pending.result_for (0ms).has_value ());

    // Make the server eligible; receive the request on the server and DO NOT reply.
    router.options ().peer_weight (zlink::peer_weight_t::value (100));
    zlink::received_t rec;
    router.options ().recv_timeout (2s);
    ASSERT_EQ (0, router.recv (rec)) << "server did not receive waited request after weight > 0";
    rec.close ();

    // The request must expire at the original ~600ms deadline, NOT at ~950ms (350ms + 600ms).
    const auto res = pending.result_for (2s);
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
      std::chrono::steady_clock::now () - started);
    ASSERT_TRUE (res.has_value ());
    ASSERT_FALSE (*res);
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, res->error_kind ())
      << (res->error () ? res->error ()->what () : "no error");
    EXPECT_LT (elapsed.count (), 850)
      << "waited request expired at " << elapsed.count ()
      << "ms instead of original ~600ms deadline";

    client.stop ();
    run_c.join ();
    router.close ();
}

// Spec 01-submit-and-completion.ko.md §10.1 (Follow-up 2 item 9):
// Immediately-OK requests register NO deadline entry; BACKPRESSURED requests use the
// operation owner's deadline index (at most 1 scheduled visit across N requests with
// non-decreasing deadlines, NOT 1 timer callback per request).
TEST (ClientServerSingleDealer, BackpressuredRequestsUseOwnerDeadlineIndexNotPerRequestTimers)
{
    zlink::context_t ctx;
    ctx.options ().auto_hwm_enabled (false);
    zlink::router_socket_t target (ctx);
    zlink::dealer_socket_t source (ctx);
    target.options ().linger (0ms);
    source.options ().linger (0ms);
    source.options ().send_hwm (zlink::byte_count_t::bytes (64));
    target.options ().recv_hwm (zlink::byte_count_t::bytes (64));
    target.set_routing_id (zlink::routing_id_t::from ("idx-target"));
    source.set_routing_id (zlink::routing_id_t::from ("idx-source"));
    const std::string ep = "inproc://cs-single-dealer-owner-deadline-index";
    target.bind (ep);

    auto target_mon = target.monitor_open (zlink::monitor_event::connection_ready);
    auto source_mon = source.monitor_open (zlink::monitor_event::connection_ready);
    source.connect (ep);
    ASSERT_TRUE (wait_for_monitor (source_mon, zlink::monitor_event::connection_ready));
    ASSERT_TRUE (wait_for_monitor (target_mon, zlink::monitor_event::connection_ready));

    zlink::poller_t source_poller;
    fw::detail::backend::raw_dealer_port_t source_port (source, nullptr, &source_poller);

    auto &scheduler = fw::detail::deadline_scheduler_t::instance ();

    // Immediately-OK request must not touch deadline_scheduler at all.
    {
        const auto before_ok = scheduler.scheduled_count ();
        fw::detail::backend::raw_message_t parts{fw::detail::backend::raw_bytes_t (16, 0x41)};
        auto ok_req = source_port.request (parts, 2s);
        zlink::received_t rec;
        target.options ().recv_timeout (2s);
        ASSERT_EQ (0, target.recv (rec));
        auto reply = zlink::message_t::from ("ok");
        target.reply (*rec.routing_id (), *rec.reply_token ()).message (reply).submit ();
        rec.close ();
        const auto deadline = std::chrono::steady_clock::now () + 2s;
        while (!ok_req.await_ready () && std::chrono::steady_clock::now () < deadline) {
            zlink::poll_event_t ev;
            (void) source_poller.wait (&ev, 1, 5ms);
        }
        ASSERT_TRUE (ok_req.await_ready ());
        EXPECT_EQ (zlink::request_result_t::ok, ok_req.result ().value ().terminal);
        EXPECT_EQ (before_ok, scheduler.scheduled_count ())
          << "immediately-OK request must not schedule a Framework deadline entry";
    }

    // Pause target and fill HWM so subsequent requests enter BACKPRESSURED.
    target.set_receive_flow_state (zlink::receive_flow_state_t::paused);
    ASSERT_TRUE (wait_until ([&] { return source_mon.status ().flow_paused_connections == 1u; }));

    std::optional<fw::task_t<zlink::submit_result_t>> parked_send;
    fw::detail::backend::raw_message_t filler{fw::detail::backend::raw_bytes_t (256, 0x42)};
    for (int i = 0; i < 4096 && !parked_send; ++i) {
        auto sent = source_port.send_result (filler);
        if (!sent.await_ready ())
            parked_send.emplace (std::move (sent));
    }
    ASSERT_TRUE (parked_send.has_value ());

    // Submit 12 backpressured requests with increasing deadlines -> at most 1 scheduler visit!
    const auto before = scheduler.scheduled_count ();
    const auto base_deadline = std::chrono::steady_clock::now () + 200ms;
    std::vector<fw::task_t<fw::detail::backend::raw_request_completion_t>> requests;
    constexpr int kCount = 12;
    requests.reserve (kCount);
    for (int i = 0; i < kCount; ++i) {
        const auto dl = base_deadline + std::chrono::milliseconds (i * 10);
        requests.push_back (source_port.request (filler, 500ms, {}, {}, dl));
    }
    const auto scheduled_delta = scheduler.scheduled_count () - before;
    EXPECT_LE (scheduled_delta, 1u)
      << "expected owner deadline index (<=1 scheduled visit for " << kCount
      << " non-decreasing deadlines), got " << scheduled_delta;

    // Wait for all 12 to expire with deadline_exceeded.
    const auto wait_limit = std::chrono::steady_clock::now () + 2s;
    while (std::chrono::steady_clock::now () < wait_limit) {
        const bool all_done = std::all_of (
          requests.begin (), requests.end (), [] (const auto &r) { return r.await_ready (); });
        if (all_done)
            break;
        zlink::poll_event_t ev;
        (void) source_poller.wait (&ev, 1, 5ms);
    }
    for (int i = 0; i < kCount; ++i) {
        ASSERT_TRUE (requests[i].await_ready ()) << "request " << i << " did not expire";
        ASSERT_FALSE (requests[i].result ());
        EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded,
                   requests[i].result ().error_kind ());
    }

    source_port.close ();
    source_mon.close ();
    target_mon.close ();
    source.close ();
    target.close ();
}

// Spec 06-observability/01-runtime-monitoring.ko.md:255-256 (Follow-up 2 item 2):
// Target weight defaults to 100 until Core notifies a change via ZLINK_EVENT_PEER_WEIGHT_CHANGED.
TEST (ClientServerSingleDealer, UnconnectedTargetDefaultsWeightTo100UntilCoreNotifies)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto client = fw::app_t::create ();
    client.add_zlink_framework ([store] (fw::zlink_framework_options_t &options) {
        options.configure_locations ().polling_interval = 50ms;
        options.add_location_store (store);
        options.add_client_server_channel ("default-w100").client ();
    });
    auto prov = client.advanced ().services ().build_provider ();
    // Publish a live owner lease and a ClientServer Server descriptor with weight=50
    // on an unreachable endpoint so the client observes it while connecting (before Core weight).
    auto &repo = prov.get_required<fw::location_repository_t> ();
    const auto claim = repo.claim_owner_lease ("unreachable-owner", 60s).result ().value ();
    const auto *claimed = std::get_if<fw::owner_lease_claimed_t> (&claim);
    ASSERT_NE (nullptr, claimed);
    fw::client_server_server_descriptor_t desc;
    desc.channel_name = "default-w100";
    desc.server_rid = zlink::routing_id_t::from ("unreach-srv");
    desc.lifecycle_generation = 1;
    desc.descriptor_revision = 1;
    desc.endpoint = "tcp://127.0.0.1:1";
    desc.weight = 50;
    desc.state = fw::framework_runtime_state_t::serving;
    desc.owner_id = claimed->token.owner_id;
    desc.lease_generation = claimed->token.lease_generation;
    const auto written =
      repo.update_client_server (desc, fw::location_write_intent_t::new_claim).result ().value ();
    ASSERT_EQ (fw::location_write_status_t::stored, written.status);

    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] {
        return !cs_runtime.snapshot ("default-w100").targets.empty ();
    }));
    const auto snap = cs_runtime.snapshot ("default-w100");
    ASSERT_EQ (1u, snap.targets.size ());
    EXPECT_EQ (100, snap.targets.front ().weight)
      << "target weight must default to 100 until Core notifies peer_weight_changed";
}

} // namespace

namespace zlink::framework::runtime
{
struct location_auto_connect_test_access_t
{
    static std::chrono::steady_clock::time_point
    stop_deadline (const location_auto_connect_host_service_t &service)
    {
        return service.stop_deadline ();
    }
};
} // namespace zlink::framework::runtime

namespace zlink::framework::runtime::client_server
{
struct client_server_location_runtime_test_access_t
{
    static void set_after_claim_hook (client_server_location_runtime_t &runtime,
                                      std::function<void ()> hook)
    {
        runtime._after_claim_hook_for_tests = std::move (hook);
    }

    static std::shared_ptr<raw_client_server_server_t>
    server_owner (client_server_location_runtime_t &runtime, const std::string &channel)
    {
        return runtime.server_owner_for_tests (channel);
    }

    static std::shared_ptr<raw_client_server_client_t>
    client_owner (client_server_location_runtime_t &runtime, const std::string &channel)
    {
        return runtime.client_owner_for_tests (channel);
    }

    static task_t<void> drain (client_server_location_runtime_t &runtime,
                               std::shared_ptr<raw_client_server_server_t> owner,
                               std::string channel)
    {
        return runtime::handler_coroutine_executor ().submit<void> (
          [&runtime, owner = std::move (owner), channel = std::move (channel)] () mutable {
              return runtime.drain_server_owner (std::move (owner), std::move (channel));
          });
    }
};
} // namespace zlink::framework::runtime::client_server

namespace
{

// M1: Ready must come from connection_attempts_snapshot() == CONNECTED, even if the monitor's
// CONNECTION_READY event was dropped (e.g. monitor queue overflow).
TEST (ClientServerSingleDealer, TargetReadyDerivedFromConnectionAttemptsWhenMonitorEventDropped)
{
    zlink::context_t ctx;
    zlink::router_socket_t router (ctx);
    router.options ().linger (0ms);
    router.set_routing_id (zlink::routing_id_t::from ("m1-drop-srv"));
    router.bind ("tcp://127.0.0.1:0");
    const auto ep = router.options ().last_endpoint ();

    zlink::poller_t poller;
    cs::raw_client_server_client_options_t opts;
    opts.channel_name = "m1-drop";
    opts.runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ();
    opts.transport_poller = &poller;
    opts.transport_poller_slot = 1;
    opts.transport_monitor_slot = 2;
    cs::raw_client_server_client_t client (std::move (opts));
    client.start ();
    ASSERT_TRUE (client.connect_endpoint_task (ep).result ().value ());

    // Wait until Core connection_attempts_snapshot() reports CONNECTED, without letting client
    // observe the monitor event; then drop all queued monitor events to simulate monitor overflow.
    ASSERT_TRUE (wait_until ([&] {
        for (const auto &attempt : client.dealer ().connection_attempts_snapshot ()) {
            if (attempt.state == zlink::connection_attempt_state_t::connected)
                return true;
        }
        return false;
    }, 5s));
    client.drop_monitor_events_for_tests ();

    const auto targets = client.snapshot_targets_task ().result ().value ();
    ASSERT_EQ (1u, targets.size ());
    EXPECT_TRUE (targets.front ().ready)
      << "ready must be derived from connection_attempts_snapshot()==CONNECTED, not monitor events";
    EXPECT_FALSE (targets.front ().connecting);

    client.close ();
    router.close ();
}

// M1: Hostname endpoint ("tcp://localhost:<port>") reconnects after server restart on the same
// port and restores ready state, new server RID, and updated weight.
TEST (ClientServerSingleDealer, HostnameEndpointReconnectRestoresReadyRidAndWeight)
{
    zlink::context_t ctx;
    auto make_responder = [&] (zlink::router_socket_t &router,
                               const char *tag,
                               std::atomic_bool &stop_flag) {
        return std::thread ([&router, tag, &stop_flag] {
            zlink::poller_t poller;
            poller.add (router, zlink::poll_event_flag_t::pollin, 1);
            while (!stop_flag.load (std::memory_order_acquire)) {
                zlink::poll_event_t ev;
                if (poller.wait (&ev, 1, 20ms) != 1)
                    continue;
                zlink::received_t rec;
                while (router.recv (rec, zlink::recv_flags_t::dontwait) == 0) {
                    const auto wire = protocol::decode_record (rec.parts ());
                    if (wire.kind == protocol::record_kind_t::channel && rec.reply_token ()
                        && rec.routing_id ()) {
                        const auto header =
                          messaging::envelope_codec_t{}.decode_header (wire.head, false);
                        if (header) {
                            const auto req = parse_echo_request (wire.payload);
                            messaging::envelope_header_t rh;
                            rh.kind = messaging::message_kind_t::response;
                            rh.channel_name = header.value ().channel_name;
                            rh.message_name = header.value ().message_name;
                            rh.content_type = "application/json";
                            const auto body =
                              zlink::message_t::from_json (cs_echo_reply_t{req.seq, tag, 0});
                            auto msg = messaging::envelope_codec_t{}.encode_channel_record (
                              rh, body.bytes ());
                            router.reply (*rec.routing_id (), *rec.reply_token ())
                              .message (msg)
                              .submit ();
                        }
                    }
                    rec.close ();
                }
            }
        });
    };

    auto router1 = std::make_unique<zlink::router_socket_t> (ctx);
    router1->options ().linger (0ms);
    const auto rid1 = zlink::routing_id_t::from ("host-srv-1");
    router1->set_routing_id (rid1);
    router1->options ().peer_weight (zlink::peer_weight_t::value (100));
    router1->bind ("tcp://127.0.0.1:0");
    const auto bound_ep = router1->options ().last_endpoint ();
    const auto port_str = bound_ep.substr (bound_ep.rfind (':') + 1);
    const std::string localhost_ep = "tcp://localhost:" + port_str;

    std::atomic_bool stop1{false};
    auto th1 = make_responder (*router1, "S1", stop1);

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        options.add_client_server_channel ("host-reconnect").client ().connect (localhost_ep);
    });
    auto prov = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] {
        const auto s = cs_runtime.snapshot ("host-reconnect");
        return s.is_ready && s.ready_target_count == 1u && s.targets.size () == 1u
               && s.targets.front ().node_rid == rid1 && s.targets.front ().weight == 100;
    }));

    auto &channels = prov.get_required<fw::channel_client_t> ();
    {
        const auto r = channels.request ("host-reconnect", cs_echo_request_t{1, "a"})
                         .timeout (2s)
                         .async<cs_echo_reply_t> ()
                         .result ();
        ASSERT_TRUE (r);
        EXPECT_EQ ("S1", r.value ().server_tag);
    }

    // Stop server 1 and restart server 2 on the SAME port with new RID and weight 200.
    stop1.store (true, std::memory_order_release);
    th1.join ();
    router1->close ();
    router1.reset ();

    ASSERT_TRUE (wait_until ([&] { return !cs_runtime.is_ready ("host-reconnect"); }, 5s));

    auto router2 = std::make_unique<zlink::router_socket_t> (ctx);
    router2->options ().linger (0ms);
    const auto rid2 = zlink::routing_id_t::from ("host-srv-2");
    router2->set_routing_id (rid2);
    router2->options ().peer_weight (zlink::peer_weight_t::value (200));
    router2->bind (bound_ep);
    std::atomic_bool stop2{false};
    auto th2 = make_responder (*router2, "S2", stop2);
    thread_stop_guard_t guard2{stop2, {&th2}};

    ASSERT_TRUE (wait_until ([&] {
        const auto s = cs_runtime.snapshot ("host-reconnect");
        return s.is_ready && s.ready_target_count == 1u && s.targets.size () == 1u
               && s.targets.front ().state == fw::peer_state_t::ready
               && s.targets.front ().node_rid == rid2 && s.targets.front ().weight == 200;
    }, 5s))
      << "client failed to restore ready/RID/weight after localhost server restart";

    {
        const auto r = channels.request ("host-reconnect", cs_echo_request_t{2, "b"})
                         .timeout (2s)
                         .async<cs_echo_reply_t> ()
                         .result ();
        ASSERT_TRUE (r);
        EXPECT_EQ ("S2", r.value ().server_tag);
    }

    client.stop ();
    run_c.join ();
    stop2.store (true, std::memory_order_release);
    th2.join ();
    router2->close ();
}

// M2: Store path location_auto_connect_host_service_t preserves the shutdown deadline passed to
// wait_for_accepted_callbacks_until() for stop_deadline() / listener linger (not owner_lease_renew_timeout).
TEST (ClientServerSingleDealer, StoreServerShutdownPreservesShutdownDeadlineForLinger)
{
    auto failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ();
    fw::zlink_builder_t builder;
    fw::handler_registry_t handlers;
    fw::serializer_registry_t serializers;
    fw::runtime::location_auto_connect_host_service_t service (
      failures, builder.message_bus (), {}, handlers, serializers,
      [] { return fw::framework_runtime_state_t::serving; }, {}, {}, {}, {}, {});

    const auto future_deadline = std::chrono::steady_clock::now () + 12s;
    ASSERT_TRUE (service.wait_for_accepted_callbacks_until (future_deadline));
    const auto observed_future =
      fw::runtime::location_auto_connect_test_access_t::stop_deadline (service);
    EXPECT_EQ (future_deadline, observed_future)
      << "stop_deadline must return saved shutdown deadline rather than owner_lease_renew_timeout";

    const auto expired_deadline = std::chrono::steady_clock::now () - 1s;
    ASSERT_TRUE (service.wait_for_accepted_callbacks_until (expired_deadline));
    const auto observed_expired =
      fw::runtime::location_auto_connect_test_access_t::stop_deadline (service);
    EXPECT_EQ (expired_deadline, observed_expired)
      << "expired shutdown deadline must remain expired so listener linger is 0";
}

// S3: Stale DISCONNECTED event from an older connection_id must NOT erase a reconnected peer's
// remote address on the Server.
TEST (ClientServerSingleDealer, StaleDisconnectDoesNotEraseReconnectedPeerAddress)
{
    std::mutex log_mutex;
    std::vector<fw::log_record_t> error_logs;
    auto log_app = fw::app_t::create ();
    log_app.logging ().set_min_level (fw::log_level_t::error).use_callback_sink (
      [&] (const fw::log_record_t &rec) {
          if (rec.level == fw::log_level_t::error) {
              std::lock_guard lock (log_mutex);
              error_logs.push_back (rec);
          }
      });
    auto logger = log_app.logging ().create_logger ("s3-test");

    protocol::client_server_server_admission_t desc{
      "s3-chan", {'s', '3'}, 1, 1, 100, fw::runtime::mesh::service_node_state_t::serving,
      "default", 16 * 1024 * 1024, "tcp://127.0.0.1:0"};
    auto opts = fw::test::runtime_failure_options (cs::raw_client_server_server_options_t{desc});
    opts.diagnostics_logger = logger;
    cs::raw_client_server_server_t server (std::move (opts));
    server.start ();

    zlink::context_t ctx;
    zlink::dealer_socket_t dealer (ctx);
    dealer.options ().linger (0ms);
    const auto peer_rid = zlink::routing_id_t::from ("reconn-peer");
    dealer.set_routing_id (peer_rid);
    auto cli_mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
    dealer.connect (server.endpoint ());
    ASSERT_TRUE (wait_for_monitor (cli_mon, zlink::monitor_event::connection_ready));
    // Drain real server monitor event first, then inject deterministic connection_id sequence.
    std::this_thread::sleep_for (20ms);
    (void) server.drain_monitor_events ();

    zlink::monitor_event_t ev1{};
    ev1.event = zlink::monitor_event::connection_ready;
    ev1.flags = static_cast<std::uint32_t> (zlink::monitor_event_flag_t::connection_ready_edge);
    ev1.connection_id = 101;
    ev1.routing_id = peer_rid;
    ev1.remote_addr = "tcp://127.0.0.1:41001";
    server.observe_monitor_event (ev1);

    zlink::monitor_event_t ev2 = ev1;
    ev2.connection_id = 202;
    ev2.remote_addr = "tcp://127.0.0.1:42002";
    server.observe_monitor_event (ev2);

    // Stale disconnect from connection_id=101 arrives after connection_id=202 is ready.
    zlink::monitor_event_t stale_disc{};
    stale_disc.event = zlink::monitor_event::disconnected;
    stale_disc.connection_id = 101;
    stale_disc.routing_id = peer_rid;
    server.observe_monitor_event (stale_disc);

    // Send a real wrong-channel message from peer_rid -> must still log 42002, not "(unknown)".
    auto bad = make_channel_record (
      messaging::message_kind_t::command, "other-chan", cs_oneway_t::packet_name, R"({"seq":1})");
    dealer.send ().message (bad).submit ();
    zlink::received_t rec;
    server.router ().options ().recv_timeout (2s);
    ASSERT_EQ (0, server.router ().recv (rec));
    EXPECT_FALSE (server.accept_manual_inbound (rec));
    rec.close ();

    std::lock_guard lock (log_mutex);
    ASSERT_EQ (1u, error_logs.size ());
    std::map<std::string, std::string> fields;
    for (const auto &f : error_logs[0].fields)
        fields.emplace (f.key, f.value);
    EXPECT_EQ ("zlink.runtime.client_server.wrong_channel", error_logs[0].message);
    EXPECT_EQ ("tcp://127.0.0.1:42002", fields["sender_address"]);

    cli_mon.close ();
    dealer.close ();
    server.close ();
}

// S2: Manual inbound wrong-channel lookup must NOT drain/steal queued socket monitor events.
TEST (ClientServerSingleDealer, ManualWrongChannelDoesNotStealMonitorSocketEvents)
{
    protocol::client_server_server_admission_t desc{
      "s2-chan", {'s', '2'}, 1, 1, 100, fw::runtime::mesh::service_node_state_t::serving,
      "default", 16 * 1024 * 1024, "tcp://127.0.0.1:0"};
    cs::raw_client_server_server_t server (
      fw::test::runtime_failure_options (cs::raw_client_server_server_options_t{desc}));
    fw::channel_capability_snapshot_t manual_cap;
    manual_cap.enabled = true;
    server.start (&manual_cap);

    zlink::context_t ctx;
    zlink::dealer_socket_t dealer (ctx);
    dealer.options ().linger (0ms);
    dealer.set_routing_id (zlink::routing_id_t::from ("s2-client"));
    auto cli_mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
    dealer.connect (server.endpoint ());
    ASSERT_TRUE (wait_for_monitor (cli_mon, zlink::monitor_event::connection_ready));
    // Give Core a moment to enqueue server monitor events without draining server.monitor().
    std::this_thread::sleep_for (20ms);

    // Send a real wrong-channel message from the connected peer whose address is not cached yet.
    auto bad = make_channel_record (
      messaging::message_kind_t::command, "other-chan", cs_oneway_t::packet_name, R"({"seq":1})");
    dealer.send ().message (bad).submit ();
    zlink::received_t rec;
    server.router ().options ().recv_timeout (2s);
    ASSERT_EQ (0, server.router ().recv (rec));
    EXPECT_FALSE (server.accept_manual_inbound (rec));
    rec.close ();

    // Server's monitor queue must STILL contain its unread events (not stolen by lookup).
    const auto event = server.monitor ().recv (zlink::recv_flags_t::dontwait);
    EXPECT_TRUE (event.has_value ())
      << "accept_manual_inbound drained server.monitor() and stole socket monitor events";

    cli_mon.close ();
    dealer.close ();
    server.close ();
}

// S4: Client receiving an unsolicited non-reply message from a Server records ProtocolError.
TEST (ClientServerSingleDealer, ClientRecordsProtocolErrorOnUnexpectedServerNonReplyMessage)
{
    zlink::context_t ctx;
    zlink::router_socket_t router (ctx);
    router.options ().linger (0ms);
    router.set_routing_id (zlink::routing_id_t::from ("s4-rogue-srv"));
    router.bind ("tcp://127.0.0.1:0");
    const auto ep = router.options ().last_endpoint ();

    auto srv_mon = router.monitor_open (zlink::monitor_event::connection_ready);

    std::mutex err_mutex;
    std::vector<fw::message_dispatch_error_event_t> errors;

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          options.configure_dispatch (), [&] (const fw::message_dispatch_error_event_t &ev) {
              std::lock_guard lock (err_mutex);
              errors.push_back (ev);
          });
        options.add_client_server_channel ("s4-unsolicited")
          .client ()
          .connect (ep);
    });
    auto prov = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    // Wait for server monitor to report client's routing_id on CONNECTION_READY.
    std::optional<zlink::routing_id_t> client_rid;
    {
        zlink::poller_t poller;
        poller.add (srv_mon, zlink::poll_event_flag_t::pollin, 1);
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (!client_rid && std::chrono::steady_clock::now () < deadline) {
            zlink::poll_event_t ev;
            if (poller.wait (&ev, 1, 20ms) != 1)
                continue;
            for (;;) {
                const auto e = srv_mon.recv (zlink::recv_flags_t::dontwait);
                if (!e)
                    break;
                if (e->event == zlink::monitor_event::connection_ready && e->routing_id) {
                    client_rid = *e->routing_id;
                    break;
                }
            }
        }
    }
    ASSERT_TRUE (client_rid.has_value ());

    // Rogue server sends an unsolicited one-way message directly to the client DEALER.
    auto rogue_msg = make_channel_record (
      messaging::message_kind_t::command, "s4-unsolicited", cs_oneway_t::packet_name, R"({"seq":1})");
    router.send (*client_rid).message (rogue_msg).submit ();

    ASSERT_TRUE (wait_until ([&] {
        std::lock_guard lock (err_mutex);
        return !errors.empty ();
    }, 2s))
      << "client did not record ProtocolError when receiving unsolicited non-reply message";

    {
        std::lock_guard lock (err_mutex);
        EXPECT_EQ (fw::dispatch_error_reason_t::invalid_frame, errors[0].reason);
        EXPECT_EQ (fw::dispatch_error_action_t::drop, errors[0].action);
        EXPECT_EQ ("s4-unsolicited", errors[0].channel_name.value_or (""));
    }

    client.stop ();
    run_c.join ();
    srv_mon.close ();
    router.close ();
}

// S5: Invalid inbound ChannelHeader kind (e.g. RESPONSE sent as request) must reply ProtocolError
// (when reply_token + valid correlation_id exist) and record dispatch error once on BOTH Manual and Store.
TEST (ClientServerSingleDealer, InvalidInboundKindRepliesProtocolErrorAndRecordsOnce)
{
    for (const bool manual_path : {false, true}) {
        SCOPED_TRACE (manual_path ? "manual" : "store");
        protocol::client_server_server_admission_t desc{
          "s5-kind", {'s', '5'}, 1, 1, 100, fw::runtime::mesh::service_node_state_t::serving,
          "default", 16 * 1024 * 1024, "tcp://127.0.0.1:0"};
        cs::raw_client_server_server_t server (
          fw::test::runtime_failure_options (cs::raw_client_server_server_options_t{desc}));
        server.start ();

        std::mutex err_mutex;
        std::vector<fw::message_dispatch_error_event_t> errors;
        fw::dispatch_options_t dispatch_opts;
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          dispatch_opts, [&] (const fw::message_dispatch_error_event_t &ev) {
              std::lock_guard lock (err_mutex);
              errors.push_back (ev);
          });

        zlink::context_t ctx;
        zlink::dealer_socket_t dealer (ctx);
        dealer.options ().linger (0ms);
        dealer.set_routing_id (zlink::routing_id_t::from ("s5-cli"));
        auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
        fw::test::completion_poller_driver_t completions (dealer);
        dealer.connect (server.endpoint ());
        ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

        // Send a request whose ChannelHeader kind is RESPONSE (invalid inbound kind).
        auto bad_kind = make_channel_record (messaging::message_kind_t::response, "s5-kind",
                                             cs_echo_request_t::packet_name,
                                             R"({"seq":1,"payload":"x"})", "s5-corr-1");
        auto pending =
          await_raw_reply (dealer.request ().message (bad_kind).timeout (2s).async ().reply);

        const auto deadline = std::chrono::steady_clock::now () + 3s;
        bool pumped = false;
        while (!pumped && std::chrono::steady_clock::now () < deadline) {
            if (manual_path) {
                zlink::received_t rec;
                if (server.router ().recv (rec, zlink::recv_flags_t::dontwait) == 0) {
                    EXPECT_FALSE (server.accept_manual_inbound (rec, &dispatch_opts));
                    rec.close ();
                    pumped = true;
                }
            } else {
                const auto r =
                  server.pump_one (nullptr, nullptr, nullptr, &dispatch_opts).result ().value ();
                if (r != cs::client_server_pump_result_t::no_data) {
                    EXPECT_EQ (cs::client_server_pump_result_t::protocol_error, r);
                    pumped = true;
                }
            }
            if (!pumped)
                std::this_thread::sleep_for (1ms);
        }
        ASSERT_TRUE (pumped);

        const auto reply = pending.result ();
        ASSERT_TRUE (reply) << "invalid inbound kind with reply_token must receive ProtocolError reply";
        const auto wire = protocol::decode_record (reply.value (), protocol::record_kind_t::channel);
        const auto decoded = messaging::envelope_codec_t{}.decode_header (wire.head, false);
        ASSERT_TRUE (decoded);
        EXPECT_EQ (messaging::message_kind_t::error, decoded.value ().kind);
        EXPECT_EQ ("protocol_error", decoded.value ().error_code.value_or (""));
        EXPECT_EQ ("s5-corr-1", std::string_view (decoded.value ().correlation_id));

        std::lock_guard lock (err_mutex);
        ASSERT_EQ (1u, errors.size ());
        EXPECT_EQ (fw::dispatch_error_reason_t::invalid_frame, errors[0].reason);
        EXPECT_EQ (fw::dispatch_error_action_t::reply_error, errors[0].action);

        mon.close ();
        dealer.close ();
        server.close ();
    }
}

// P6: When a Server's reply exceeds the Client's ZLINK_OPT_MAXMSGSIZE, the Server's reply submit
// fails with EMSGSIZE and the Server must send a Rejected error reply instead of letting the
// Client wait until timeout.
TEST (ClientServerSingleDealer, OversizedServerReplyReturnsRejectedErrorReplyToClient)
{
    struct big_reply_handler_t
    {
        using request_type = cs_echo_request_t;
        using reply_type = cs_echo_reply_t;
        cs_echo_reply_t handle (const cs_echo_request_t &req)
        {
            return cs_echo_reply_t{req.seq, std::string (4096, 'R'), 4096};
        }
    };

    for (const bool use_store : {true, false}) {
        SCOPED_TRACE (use_store ? "store-server" : "manual-server");
        auto srv = fw::app_t::create ();
        srv.add_zlink_framework ([use_store] (fw::zlink_framework_options_t &options) {
            if (use_store)
                options.add_location_store (
                  std::make_shared<fw::runtime::in_memory_location_store_t> ());
            options.add_client_server_channel ("big-reply")
              .server ()
              .listen ()
              .add_request_handler<big_reply_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
        });
        auto prov = srv.advanced ().services ().build_provider ();
        running_app_t run_srv (srv);
        ASSERT_TRUE (run_srv.wait_ready ());
        const auto ep = prov.get_required<fw::framework_runtime_t> ()
                          .listener_status (fw::listener_kind_t::client_server, "big-reply")
                          .endpoint;

        // Raw DEALER client with max_message_size = 512 bytes.
        zlink::context_t ctx;
        zlink::dealer_socket_t dealer (ctx);
        dealer.options ().linger (0ms);
        dealer.options ().max_message_size (zlink::byte_size_t::bytes (512));
        auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
        fw::test::completion_poller_driver_t completions (dealer);
        dealer.connect (ep);
        ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

        auto req = make_channel_record (messaging::message_kind_t::request, "big-reply",
                                        cs_echo_request_t::packet_name,
                                        R"({"seq":1,"payload":"small"})", "big-rep-1");
        const auto started = std::chrono::steady_clock::now ();
        const auto reply =
          await_raw_reply (dealer.request ().message (req).timeout (2s).async ().reply).result ();
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds> (
          std::chrono::steady_clock::now () - started);
        ASSERT_TRUE (reply) << "client timed out instead of receiving Rejected error reply";
        EXPECT_LT (elapsed.count (), 1000);
        const auto wire = protocol::decode_record (reply.value (), protocol::record_kind_t::channel);
        const auto decoded = messaging::envelope_codec_t{}.decode_header (wire.head, false);
        ASSERT_TRUE (decoded);
        EXPECT_EQ (messaging::message_kind_t::error, decoded.value ().kind);
        EXPECT_EQ ("rejected", decoded.value ().error_code.value_or (""));

        mon.close ();
        dealer.close ();
    }
}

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

// S6: Fencing sets ZLINK_ROUTER_OPT_WEIGHT = 0 promptly at fencing_deadline even while a Store
// call (reconcile list_client_servers / publish write) hangs indefinitely.
TEST (ClientServerSingleDealer, FencingDeadlineSetsWeightZeroEvenWhileStoreCallHangs)
{
    auto store = std::make_shared<hanging_location_store_t> ();
    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "HANG";

    auto app = fw::app_t::create ();
    app.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
        auto &loc = options.configure_locations ();
        loc.owner_lease_ttl = 600ms;
        loc.owner_lease_renew_interval = 100ms;
        loc.owner_lease_renew_timeout = 120ms;
        loc.owner_lease_fencing_margin = 100ms;
        loc.polling_interval = 50ms;
        options.add_location_store (store);
        options.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        auto ch = options.add_client_server_channel ("hang-fence");
        ch.server ()
          .listen ()
          .set_weight (100)
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
        ch.client ();
    });
    auto prov = app.advanced ().services ().build_provider ();
    running_app_t run_app (app);
    ASSERT_TRUE (run_app.wait_ready ());
    const auto ep = prov.get_required<fw::framework_runtime_t> ()
                      .listener_status (fw::listener_kind_t::client_server, "hang-fence")
                      .endpoint;

    zlink::context_t ctx;
    zlink::dealer_socket_t dealer (ctx);
    dealer.options ().linger (0ms);
    auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready
                                    | zlink::monitor_event::peer_weight_changed);
    dealer.connect (ep);
    ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

    // Hang ALL Store operations indefinitely (reconcile/publish will never finish).
    struct release_store_guard_t
    {
        std::shared_ptr<hanging_location_store_t> store;
        ~release_store_guard_t ()
        {
            store->hang_all.store (false, std::memory_order_release);
            store->release_all ();
        }
    } release_guard{store};
    store->hang_all.store (true, std::memory_order_release);
    std::uint64_t weight_val = 999;
    ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::peer_weight_changed, 3s, &weight_val))
      << "fencing did not set ZLINK_ROUTER_OPT_WEIGHT=0 while Store call was hanging";
    EXPECT_EQ (0u, weight_val);

    // S7: On the same client+server channel, snapshot must reflect DEALER's weight=0 and !is_ready
    // (NOT overwrite with local_admission weight=100!).
    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] {
        const auto s = cs_runtime.snapshot ("hang-fence");
        return s.targets.size () == 1u && s.targets.front ().weight == 0 && !s.is_ready;
    }, 2s))
      << "client_and_server snapshot ignored DEALER weight=0 by overwriting with local_admission";

    store->hang_all.store (false, std::memory_order_release);
    store->release_all ();
    mon.close ();
    dealer.close ();
}

// P6: A manual target that has never connected (RID unknown) must be omitted from snapshot targets
// instead of fabricating a node_rid from the endpoint string.
TEST (ClientServerSingleDealer, NeverConnectedManualTargetOmittedFromSnapshotUntilRidKnown)
{
    auto client = fw::app_t::create ();
    client.add_zlink_framework ([] (fw::zlink_framework_options_t &options) {
        options.add_client_server_channel ("unknown-rid-manual")
          .client ()
          .connect ("tcp://127.0.0.1:1");
    });
    auto prov = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    const auto snap = cs_runtime.snapshot ("unknown-rid-manual");
    EXPECT_TRUE (snap.targets.empty ())
      << "never-connected manual target with unknown RID must not appear in snapshot.targets";
    EXPECT_EQ (0u, snap.ready_target_count);
    EXPECT_FALSE (snap.is_ready);
}

// S8: One malformed Store descriptor endpoint must NOT prevent connecting valid endpoints on the
// same channel or on other channels.
TEST (ClientServerSingleDealer, MalformedDescriptorEndpointDoesNotBlockOtherEndpointsOrChannels)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto state_a = std::make_shared<tagged_server_state_t> ();
    state_a->tag = "VA";
    auto state_b = std::make_shared<tagged_server_state_t> ();
    state_b->tag = "VB";

    auto srv_a = fw::app_t::create ();
    srv_a.add_zlink_framework ([store, state_a] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.services ().add_factory<tagged_server_state_t> (
          [state_a] (fw::service_provider_t &) { return state_a; },
          fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("s8-chan-a")
          .server ()
          .listen ()
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
    });
    auto srv_b = fw::app_t::create ();
    srv_b.add_zlink_framework ([store, state_b] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.services ().add_factory<tagged_server_state_t> (
          [state_b] (fw::service_provider_t &) { return state_b; },
          fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("s8-chan-b")
          .server ()
          .listen ()
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
    });
    auto prov_a = srv_a.advanced ().services ().build_provider ();
    auto prov_b = srv_b.advanced ().services ().build_provider ();
    running_app_t run_a (srv_a);
    running_app_t run_b (srv_b);
    ASSERT_TRUE (run_a.wait_ready ());
    ASSERT_TRUE (run_b.wait_ready ());

    // Insert a malformed descriptor that sorts BEFORE "tcp://127.0.0.1:..." on s8-chan-a.
    auto &repo = prov_a.get_required<fw::location_repository_t> ();
    const auto claim = repo.claim_owner_lease ("bad-ep-owner", 60s).result ().value ();
    const auto *claimed = std::get_if<fw::owner_lease_claimed_t> (&claim);
    ASSERT_NE (nullptr, claimed);
    fw::client_server_server_descriptor_t bad_desc;
    bad_desc.channel_name = "s8-chan-a";
    bad_desc.server_rid = zlink::routing_id_t::from ("bad-srv");
    bad_desc.lifecycle_generation = 1;
    bad_desc.descriptor_revision = 1;
    bad_desc.endpoint = "tcp://127.0.0.1"; // Missing port -> Core rejects with EINVAL!
    bad_desc.weight = 100;
    bad_desc.state = fw::framework_runtime_state_t::serving;
    bad_desc.owner_id = claimed->token.owner_id;
    bad_desc.lease_generation = claimed->token.lease_generation;
    ASSERT_EQ (fw::location_write_status_t::stored,
               repo.update_client_server (bad_desc, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([store] (fw::zlink_framework_options_t &options) {
        options.configure_locations ().polling_interval = 50ms;
        options.add_location_store (store);
        options.add_client_server_channel ("s8-chan-a").client ();
        options.add_client_server_channel ("s8-chan-b").client ();
    });
    auto prov_c = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &channels = prov_c.get_required<fw::channel_client_t> ();
    const auto ra = channels.request ("s8-chan-a", cs_echo_request_t{1, "a"})
                      .timeout (3s)
                      .async<cs_echo_reply_t> ()
                      .result ();
    const auto rb = channels.request ("s8-chan-b", cs_echo_request_t{2, "b"})
                      .timeout (3s)
                      .async<cs_echo_reply_t> ()
                      .result ();
    ASSERT_TRUE (ra) << (ra.error () ? ra.error ()->what () : "s8-chan-a failed");
    ASSERT_TRUE (rb) << (rb.error () ? rb.error ()->what () : "s8-chan-b failed");
    EXPECT_EQ ("VA", ra.value ().server_tag);
    EXPECT_EQ ("VB", rb.value ().server_tag);
}

// Q1 + P6: Same-process Server bound on loopback/wildcard with manual Client connecting to
// "tcp://localhost:<port>" deduplicates to ONE connection using the manual endpoint string,
// while non-loopback binds or mismatched numeric IPv4/IPv6 families do NOT merge.
TEST (ClientServerSingleDealer, SameProcessLocalhostManualEndpointMergesWithLocalLoopbackServer)
{
    namespace transport = fw::runtime::transport;
    // Unit-level verification of spec 03-client-server-channel.ko.md:172-176:
    EXPECT_TRUE (transport::manual_matches_local_server ("tcp://localhost:7200", "tcp://127.0.0.1:7200"));
    EXPECT_TRUE (transport::manual_matches_local_server ("tcp://localhost:7200", "tcp://0.0.0.0:7200"));
    EXPECT_TRUE (transport::manual_matches_local_server ("tcp://localhost:7200", "tcp://[::]:7200"));
    EXPECT_TRUE (transport::manual_matches_local_server ("tcp://127.0.0.1:7200", "tcp://0.0.0.0:7200"));
    EXPECT_TRUE (transport::manual_matches_local_server ("tcp://127.0.0.2:7200", "tcp://0.0.0.0:7200"));
    EXPECT_TRUE (transport::manual_matches_local_server ("tcp://[::1]:7200", "tcp://[::]:7200"));
    // Numeric addresses must match the listener's IPv4/IPv6 address family:
    EXPECT_FALSE (transport::manual_matches_local_server ("tcp://[::1]:7200", "tcp://127.0.0.1:7200"));
    EXPECT_FALSE (transport::manual_matches_local_server ("tcp://[::1]:7200", "tcp://0.0.0.0:7200"));
    EXPECT_FALSE (transport::manual_matches_local_server ("tcp://127.0.0.1:7200", "tcp://[::1]:7200"));
    EXPECT_FALSE (transport::manual_matches_local_server ("tcp://127.0.0.1:7200", "tcp://[::]:7200"));
    // Concrete non-loopback server bind must NOT merge with localhost/loopback:
    EXPECT_FALSE (transport::manual_matches_local_server ("tcp://localhost:7200", "tcp://192.168.1.10:7200"));
    EXPECT_FALSE (transport::manual_matches_local_server ("tcp://127.0.0.1:7200", "tcp://192.168.1.10:7200"));
    // Different port or scheme must NOT merge:
    EXPECT_FALSE (transport::manual_matches_local_server ("tcp://localhost:7201", "tcp://127.0.0.1:7200"));
    EXPECT_FALSE (transport::manual_matches_local_server ("tls://localhost:7200", "tcp://127.0.0.1:7200"));

    // Pick an available local port first.
    int chosen_port = 0;
    {
        zlink::context_t tmp_ctx;
        zlink::router_socket_t tmp_router (tmp_ctx);
        tmp_router.options ().linger (0ms);
        tmp_router.bind ("tcp://127.0.0.1:0");
        const auto ep = tmp_router.options ().last_endpoint ();
        chosen_port = std::stoi (ep.substr (ep.rfind (':') + 1));
        tmp_router.close ();
    }
    ASSERT_GT (chosen_port, 0);
    const std::string localhost_ep = "tcp://localhost:" + std::to_string (chosen_port);

    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "SELF-LH";

    auto app = fw::app_t::create ();
    app.add_zlink_framework ([state, chosen_port, localhost_ep] (fw::zlink_framework_options_t &o) {
        o.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        auto ch = o.add_client_server_channel ("self-localhost");
        ch.server ()
          .set_bind_host ("127.0.0.1")
          .listen (chosen_port)
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
        ch.client ().connect (localhost_ep);
    });
    auto prov = app.advanced ().services ().build_provider ();
    running_app_t run_app (app);
    ASSERT_TRUE (run_app.wait_ready ());

    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("self-localhost"); }, 5s));
    const auto snap = cs_runtime.snapshot ("self-localhost");
    EXPECT_EQ (1u, snap.targets.size ())
      << "localhost manual endpoint must merge with same-process loopback server into 1 target";
    EXPECT_EQ (1u, snap.ready_target_count);

    auto &channels = prov.get_required<fw::channel_client_t> ();
    for (int i = 0; i < 10; ++i) {
        const auto res = channels.request ("self-localhost", cs_echo_request_t{i, "self"})
                           .timeout (2s)
                           .async<cs_echo_reply_t> ()
                           .result ();
        ASSERT_TRUE (res) << (res.error () ? res.error ()->what () : "failed");
        EXPECT_EQ ("SELF-LH", res.value ().server_tag);
    }
}

// P1 + S10: Immediately-admitted request_with_receiver must NOT allocate per-request
// admitted_credit_t / admitted_bridge / observe_task_terminal wrappers, and must increment
// outbound_pending BEFORE submitting.
TEST (ClientServerSingleDealer, ImmediateRequestSubmitAllocationsHaveZeroExtraWrapperOverhead)
{
    zlink::context_t ctx;
    zlink::router_socket_t router (ctx);
    router.options ().linger (0ms);
    router.options ().peer_weight (zlink::peer_weight_t::value (100));
    router.set_routing_id (zlink::routing_id_t::from ("p1-srv"));
    router.bind ("tcp://127.0.0.1:0");
    const auto ep = router.options ().last_endpoint ();

    std::atomic_bool stop{false};
    std::thread srv_thread ([&] {
        zlink::poller_t poller;
        poller.add (router, zlink::poll_event_flag_t::pollin, 1);
        while (!stop.load (std::memory_order_acquire)) {
            zlink::poll_event_t ev;
            if (poller.wait (&ev, 1, 10ms) != 1)
                continue;
            zlink::received_t rec;
            while (router.recv (rec, zlink::recv_flags_t::dontwait) == 0) {
                const auto wire = protocol::decode_record (rec.parts ());
                if (wire.kind == protocol::record_kind_t::channel && rec.reply_token ()
                    && rec.routing_id ()) {
                    const auto header =
                      messaging::envelope_codec_t{}.decode_header (wire.head, false);
                    if (header) {
                        messaging::envelope_header_t rh;
                        rh.kind = messaging::message_kind_t::response;
                        rh.channel_name = header.value ().channel_name;
                        rh.message_name = header.value ().message_name;
                        rh.content_type = "application/json";
                        const auto body = zlink::message_t::from (R"({"seq":1,"server_tag":"P1","payload_size":0})");
                        auto msg = messaging::envelope_codec_t{}.encode_channel_record (
                          rh, body.bytes ());
                        router.reply (*rec.routing_id (), *rec.reply_token ())
                          .message (msg)
                          .submit ();
                    }
                }
                rec.close ();
            }
        }
    });
    thread_stop_guard_t guard{stop, {&srv_thread}};

    zlink::poller_t client_poller;
    auto outbound_pending = std::make_shared<std::atomic_size_t> (0);
    cs::raw_client_server_client_options_t opts;
    opts.channel_name = "p1-alloc";
    opts.runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ();
    opts.outbound_pending = outbound_pending;
    opts.transport_poller = &client_poller;
    opts.transport_poller_slot = 1;
    opts.transport_monitor_slot = 2;
    cs::raw_client_server_client_t client (std::move (opts));
    client.start ();
    ASSERT_TRUE (client.connect_endpoint_task (ep).result ().value ());

    std::atomic_bool stop_poll{false};
    std::thread poll_thread ([&] {
        while (!stop_poll.load (std::memory_order_acquire)) {
            zlink::poll_event_t ev;
            (void) client_poller.wait (&ev, 1, 5ms);
        }
    });
    thread_stop_guard_t poll_guard{stop_poll, {&poll_thread}};

    ASSERT_TRUE (wait_until ([&] {
        (void) client.drain_monitor_events ().result ();
        const auto targets = client.snapshot_targets_task ().result ().value ();
        return !targets.empty () && targets.front ().ready;
    }));

    const std::string payload_str = R"({"seq":1,"payload":"hi"})";
    const auto payload_span =
      std::as_bytes (std::span<const char> (payload_str.data (), payload_str.size ()));

    const auto run_one = [&] (std::size_t *allocs_out) {
        auto req_src = std::make_shared<fw::task_completion_source_t<fw::encoded_payload_t>> ();
        auto adm_src = std::make_shared<fw::task_completion_source_t<void>> ();
        fw::detail::wire_body_t body;
        body.borrowed = payload_span;
        body.is_borrowed = true;
        fw::detail::request_receiver_t<fw::encoded_payload_t> receiver{
          adm_src,
          fw::detail::request_callback_t<const fw::result_t<fw::encoded_payload_t> &> (
            [req_src] (const fw::result_t<fw::encoded_payload_t> &res) {
                req_src->complete (res);
            })};
        const auto dl = std::chrono::steady_clock::now () + 2s;
        const std::size_t n = fw::tests::count_allocations ([&] {
            client.request_with_receiver (cs_echo_request_t::packet_name, "application/json",
                                          std::move (body), dl, {}, std::move (receiver));
        });
        if (allocs_out)
            *allocs_out = n;
        const auto res = req_src->task ().result_for (2s);
        ASSERT_TRUE (res && *res);
        ASSERT_TRUE (adm_src->task ().result_for (2s).has_value ());
    };

    // Warm up once, then measure.
    run_one (nullptr);
    std::size_t measured_allocs = 0;
    run_one (&measured_allocs);
    std::printf ("[P1_ALLOC_MEASURE] request_with_receiver_immediate_allocs=%zu\n", measured_allocs);
    // Before P1: admitted_credit_t + admitted_bridge + admitted_task/observe_task_terminal add >= 4
    // heap allocations on top of the minimal wire/binding path (which is <= 4 allocs).
    EXPECT_LE (measured_allocs, 5u)
      << "immediately-admitted request_with_receiver made " << measured_allocs
      << " heap allocations (expected <= 5 without per-request credit/bridge wrappers)";
    EXPECT_TRUE (wait_until ([&] { return outbound_pending->load () == 0u; }));

    stop_poll.store (true, std::memory_order_release);
    poll_thread.join ();
    stop.store (true, std::memory_order_release);
    srv_thread.join ();
    client.close ();
    router.close ();
}

// P2 (Q3): Manual Server parses ChannelHeader ONCE per received message (not once in
// accept_manual_inbound and again in channel_packet_dispatcher).
TEST (ClientServerSingleDealer, ManualServerParsesChannelHeaderExactlyOncePerMessage)
{
    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "P2";

    auto srv = fw::app_t::create ();
    srv.add_zlink_framework ([state] (fw::zlink_framework_options_t &options) {
        options.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("p2-once")
          .server ()
          .listen ()
          .add_send_handler<tagged_send_handler_t, cs_oneway_t> ();
    });
    auto prov = srv.advanced ().services ().build_provider ();
    running_app_t run_srv (srv);
    ASSERT_TRUE (run_srv.wait_ready ());
    const auto ep = prov.get_required<fw::framework_runtime_t> ()
                      .listener_status (fw::listener_kind_t::client_server, "p2-once")
                      .endpoint;

    zlink::context_t ctx;
    zlink::dealer_socket_t dealer (ctx);
    dealer.options ().linger (0ms);
    auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
    dealer.connect (ep);
    ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

    // Pre-encode 10 wire messages before reading the decode counter.
    constexpr int kCount = 10;
    std::vector<zlink::message_t> wires;
    wires.reserve (kCount);
    for (int i = 0; i < kCount; ++i)
        wires.push_back (make_channel_record (
          messaging::message_kind_t::command, "p2-once", cs_oneway_t::packet_name,
          R"({"seq":1,"payload":"x"})"));

    const auto before = messaging::envelope_header_decode_count_for_tests ();
    for (int i = 0; i < kCount; ++i)
        dealer.send ().message (wires[i]).submit ();

    ASSERT_TRUE (wait_until ([&] { return state->send_count.load () == kCount; }, 5s));
    const auto parses = messaging::envelope_header_decode_count_for_tests () - before;
    std::printf ("[P2_PARSE_MEASURE] messages=%d header_parses=%zu\n", kCount, parses);
    EXPECT_EQ (static_cast<std::size_t> (kCount), parses)
      << "manual server parsed ChannelHeader " << parses << " times for " << kCount << " messages";

    mon.close ();
    dealer.close ();
}

// P5: Shutdown wait_for_accepted_callbacks_until() must NOT observe pending==0 && active_drains==0
// in the window between mailbox.try_claim_owner() and dispatch_server_record().
TEST (ClientServerSingleDealer, ShutdownWaitDoesNotReturnEarlyBetweenMailboxClaimAndDispatch)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "P5";

    auto srv = fw::app_t::create ();
    srv.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("p5-race")
          .server ()
          .listen ()
          .add_send_handler<tagged_send_handler_t, cs_oneway_t> ();
    });
    auto prov = srv.advanced ().services ().build_provider ();
    running_app_t run_srv (srv);
    ASSERT_TRUE (run_srv.wait_ready ());

    auto &cs_runtime = dynamic_cast<cs::client_server_location_runtime_t &> (
      prov.get_required<fw::client_server_runtime_t> ());
    auto owner = cs::client_server_location_runtime_test_access_t::server_owner (cs_runtime, "p5-race");
    ASSERT_NE (nullptr, owner);

    // Pause right after try_claim_owner removes the sole message from the mailbox.
    std::promise<void> entered_gap;
    auto gap_entered = entered_gap.get_future ();
    std::promise<void> release_gap;
    auto gap_released = release_gap.get_future ().share ();
    std::once_flag once;
    cs::client_server_location_runtime_test_access_t::set_after_claim_hook (
      cs_runtime, [&] {
          std::call_once (once, [&] {
              entered_gap.set_value ();
              gap_released.wait ();
          });
      });

    // Enqueue one synthetic record directly into the server mailbox without going through
    // bind_application_dispatch's outer wrapper, then call drain_server_owner directly.
    owner->mailbox ().bind_application_dispatch ({}, {});
    fw::runtime::mesh::service_mailbox_record_t record;
    record.owner = "p5-race";
    record.domain = fw::runtime::mesh::service_mailbox_domain_t::application;
    record.envelope_header.kind = messaging::message_kind_t::command;
    record.envelope_header.channel_name = "p5-race";
    record.envelope_header.message_name = cs_oneway_t::packet_name;
    record.envelope_header.content_type = "application/json";
    std::vector<zlink::message_t> parts;
    parts.push_back (zlink::message_t::from (""));
    parts.push_back (zlink::message_t::from (R"({"seq":1})"));
    record.replace_parts (std::move (parts));
    ASSERT_TRUE (owner->mailbox ().try_enqueue (std::move (record)));

    auto drain_task =
      cs::client_server_location_runtime_test_access_t::drain (cs_runtime, owner, "p5-race");
    ASSERT_EQ (std::future_status::ready, gap_entered.wait_for (2s));

    // While paused between try_claim_owner and dispatch, wait_for_accepted_callbacks_until MUST NOT
    // report settled=true!
    const bool settled_during_gap =
      cs_runtime.wait_for_accepted_callbacks_until (std::chrono::steady_clock::now () + 80ms);
    release_gap.set_value ();
    ASSERT_TRUE (drain_task.result_for (2s).has_value ());
    cs::client_server_location_runtime_test_access_t::set_after_claim_hook (cs_runtime, {});

    EXPECT_FALSE (settled_during_gap)
      << "wait_for_accepted_callbacks_until falsely returned true between claim and dispatch";
}

// S9 missing tests:
// 1) Descriptor removal disconnects that endpoint (03:172).
// 2) Store outage preserves already-ready connections (03:559).
// 3) Store server keeps descriptor until in-flight handler finishes (P6 #8).
TEST (ClientServerSingleDealer, RemovedDescriptorDisconnectsAndStoreOutagePreservesReadyConnection)
{
    auto store = std::make_shared<fault_injectable_store_t> ();
    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "LIFECYCLE";
    state->block_requests = true;

    auto srv = fw::app_t::create ();
    srv.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
        options.configure_locations ().polling_interval = 50ms;
        options.add_location_store (store);
        options.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("s9-lifecycle")
          .server ()
          .listen ()
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
    });
    auto prov_s = srv.advanced ().services ().build_provider ();
    running_app_t run_s (srv);
    ASSERT_TRUE (run_s.wait_ready ());

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([store] (fw::zlink_framework_options_t &options) {
        options.configure_locations ().polling_interval = 50ms;
        options.add_location_store (store);
        options.add_client_server_channel ("s9-lifecycle").client ();
    });
    auto prov_c = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &cs_runtime = prov_c.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("s9-lifecycle"); }, 5s));

    // Store outage (both reads/scans and writes fail across multiple polling intervals):
    // already-ready connection must remain ready!
    store->fail_reads.store (true, std::memory_order_release);
    store->fail_writes.store (true, std::memory_order_release);
    std::this_thread::sleep_for (200ms);
    EXPECT_TRUE (cs_runtime.is_ready ("s9-lifecycle"));
    store->fail_reads.store (false, std::memory_order_release);
    store->fail_writes.store (false, std::memory_order_release);

    // Send a request that blocks in handler, then start server shutdown:
    // P6 #8: Store server must KEEP its descriptor (state==draining) until the handler finishes!
    auto &channels = prov_c.get_required<fw::channel_client_t> ();
    auto pending = channels.request ("s9-lifecycle", cs_echo_request_t{1, "hold"})
                     .timeout (5s)
                     .async<cs_echo_reply_t> ();
    state->wait_entered (3s);

    auto shutdown = srv.shutdown ();
    std::this_thread::sleep_for (100ms);
    auto &repo = prov_s.get_required<fw::location_repository_t> ();
    const auto during_drain = repo.list_client_servers ("s9-lifecycle").result ().value ();
    EXPECT_EQ (1u, during_drain.items.size ())
      << "Store server must not remove descriptor before in-flight handler completes";
    if (!during_drain.items.empty ())
        EXPECT_EQ (fw::framework_runtime_state_t::draining, during_drain.items.front ().state);

    // Release handler -> reply succeeds, server stops, descriptor is removed, client disconnects.
    state->release ();
    const auto res = pending.result_for (5s);
    ASSERT_TRUE (res && *res);
    EXPECT_EQ ("LIFECYCLE", res->value ().server_tag);
    ASSERT_TRUE (shutdown.result_for (5s).has_value ());
    run_s.join ();

    // After descriptor removal, client disconnects that endpoint and targets becomes empty.
    ASSERT_TRUE (wait_until ([&] {
        const auto s = cs_runtime.snapshot ("s9-lifecycle");
        return s.targets.empty () && !s.is_ready;
    }, 5s))
      << "client did not disconnect endpoint after server descriptor was removed";
}

// ============================================================================
// Follow-up 4 tests
// ============================================================================

// Follow-up 4 #1: dealer_deadline_index_t with 10,000 entries expiring 1 due entry must inspect
// O(1) entries (independent of N=10,000), not scan all 10,000 entries.
TEST (ClientServerSingleDealer, DealerDeadlineIndex10kExpiresOneInConstantInspections)
{
    const auto probe = fw::detail::backend::probe_dealer_deadline_index_10k_for_tests (10000);
    std::printf ("[F4_DEADLINE_10K] expired=%zu inspected=%zu scheduled_delta=%zu\n",
                 probe.expired_count, probe.inspected_count, probe.scheduled_delta);
    EXPECT_EQ (1u, probe.expired_count);
    EXPECT_LE (probe.inspected_count, 4u)
      << "expiring 1 of 10,000 entries inspected " << probe.inspected_count
      << " entries (expected O(1), independent of N)";
    EXPECT_LE (probe.scheduled_delta, 2u);
}

// Follow-up 4 #4a: Receive role must not stop for the rest of its lifetime when an observe()
// subscriber throws or monitor drain raises an exception.
TEST (ClientServerSingleDealer, ReceiveRoleSurvivesSubscriberAndMonitorExceptions)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "F4A";

    auto app = fw::app_t::create ();
    app.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
        options.configure_locations ().polling_interval = 50ms;
        options.add_location_store (store);
        options.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        auto ch = options.add_client_server_channel ("f4a-resilient");
        ch.server ()
          .listen ()
          .set_weight (100)
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
        ch.client ();
    });
    auto prov = app.advanced ().services ().build_provider ();
    running_app_t run_app (app);
    ASSERT_TRUE (run_app.wait_ready ());

    auto &cs_runtime = dynamic_cast<cs::client_server_location_runtime_t &> (
      prov.get_required<fw::client_server_runtime_t> ());
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("f4a-resilient"); }, 5s));

    // Register a throwing observer and a healthy observer.
    std::atomic_int healthy_count{0};
    auto bad_obs = cs_runtime.observe ("f4a-resilient", 8, [] (const auto &) {
        throw std::runtime_error ("observer boom");
    });
    auto good_obs = cs_runtime.observe ("f4a-resilient", 8, [&] (const auto &) {
        healthy_count.fetch_add (1, std::memory_order_release);
    });
    ASSERT_TRUE (wait_until ([&] { return healthy_count.load () >= 1; }, 2s));

    // Inject a monitor drain exception on the Store server and verify pump_server_transport
    // STILL drains and delivers the next application request!
    auto server =
      cs::client_server_location_runtime_test_access_t::server_owner (cs_runtime, "f4a-resilient");
    ASSERT_NE (nullptr, server);
    server->fail_next_monitor_drain_for_tests ();

    // Directly invoke pump_server_transport with a queued request on the server socket:
    // if drain_monitor_events_owned() throws uncaught, pump_server_transport throws before
    // pump_one() can even read the request!
    auto &channels = prov.get_required<fw::channel_client_t> ();
    const auto res = channels.request ("f4a-resilient", cs_echo_request_t{1, "after-mon-err"})
                       .timeout (2s)
                       .async<cs_echo_reply_t> ()
                       .result ();
    ASSERT_TRUE (res) << (res.error () ? res.error ()->what () : "request failed");
    EXPECT_EQ ("F4A", res.value ().server_tag);

    // Also verify drain_monitor_events() directly does not propagate the injected failure.
    server->fail_next_monitor_drain_for_tests ();
    EXPECT_NO_THROW ((void) server->drain_monitor_events ());

    good_obs->close ();
    bad_obs->close ();
}

// Follow-up 4 #4b (Spec 03 §3.1): Two manual endpoints pointing to the same-process Server
// (localhost + 127.0.0.1) produce ONE connection using the first-registered address; removing
// that address moves the connection to the remaining address.
TEST (ClientServerSingleDealer, TwoManualEndpointsToSameProcessServerUseFirstRegisteredAndFailoverOnRemoval)
{
    int chosen_port = 0;
    {
        zlink::context_t tmp_ctx;
        zlink::router_socket_t tmp_router (tmp_ctx);
        tmp_router.options ().linger (0ms);
        tmp_router.bind ("tcp://127.0.0.1:0");
        const auto ep = tmp_router.options ().last_endpoint ();
        chosen_port = std::stoi (ep.substr (ep.rfind (':') + 1));
        tmp_router.close ();
    }
    ASSERT_GT (chosen_port, 0);
    const std::string localhost_ep = "tcp://localhost:" + std::to_string (chosen_port);
    const std::string ipv4_ep = "tcp://127.0.0.1:" + std::to_string (chosen_port);

    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "SELF-TWO";

    fw::endpoint_connections_t *live_connections = nullptr;
    auto app = fw::app_t::create ();
    app.add_zlink_framework ([&] (fw::zlink_framework_options_t &o) {
        o.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        auto ch = o.add_client_server_channel ("self-two-manual");
        ch.server ()
          .set_bind_host ("127.0.0.1")
          .listen (chosen_port)
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
        // Register localhost FIRST, then 127.0.0.1 SECOND.
        ch.client ().connect (localhost_ep).connect (ipv4_ep);
        live_connections = &o.client_endpoint_connections ().at ("self-two-manual");
    });
    auto prov = app.advanced ().services ().build_provider ();
    running_app_t run_app (app);
    ASSERT_TRUE (run_app.wait_ready ());

    auto &cs_runtime = dynamic_cast<cs::client_server_location_runtime_t &> (
      prov.get_required<fw::client_server_runtime_t> ());
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("self-two-manual"); }, 5s));

    auto cli = cs::client_server_location_runtime_test_access_t::client_owner (
      cs_runtime, "self-two-manual");
    ASSERT_NE (nullptr, cli);

    // Must connect ONLY ONE endpoint: the first-registered localhost_ep!
    const auto connected_before = cli->connected_endpoints_task ().result ().value ();
    EXPECT_EQ (std::set<std::string>{localhost_ep}, connected_before)
      << "expected single connection using first-registered localhost endpoint";
    EXPECT_EQ (1u, cs_runtime.snapshot ("self-two-manual").targets.size ());

    auto &channels = prov.get_required<fw::channel_client_t> ();
    {
        const auto r = channels.request ("self-two-manual", cs_echo_request_t{1, "first"})
                         .timeout (2s)
                         .async<cs_echo_reply_t> ()
                         .result ();
        ASSERT_TRUE (r);
        EXPECT_EQ ("SELF-TWO", r.value ().server_tag);
    }

    // Remove the first-registered localhost endpoint -> must switch to the remaining 127.0.0.1!
    ASSERT_NE (nullptr, live_connections);
    live_connections->disconnect (localhost_ep);

    ASSERT_TRUE (wait_until ([&] {
        const auto eps = cli->connected_endpoints_task ().result ().value ();
        return eps == std::set<std::string>{ipv4_ep};
    }, 3s))
      << "removing first-registered endpoint did not fail over to remaining 127.0.0.1 endpoint";

    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("self-two-manual"); }, 5s));
    {
        const auto r = channels.request ("self-two-manual", cs_echo_request_t{2, "second"})
                         .timeout (2s)
                         .async<cs_echo_reply_t> ()
                         .result ();
        ASSERT_TRUE (r);
        EXPECT_EQ ("SELF-TWO", r.value ().server_tag);
    }
}

// Follow-up 4 #4c: Calling snapshot() must NOT swallow state-change notifications to observe().
TEST (ClientServerSingleDealer, StatusQueryDoesNotSwallowObserverStateChangeNotification)
{
    zlink::context_t ctx;
    zlink::router_socket_t router (ctx);
    router.options ().linger (0ms);
    router.options ().peer_weight (zlink::peer_weight_t::value (100));
    router.set_routing_id (zlink::routing_id_t::from ("f4c-srv"));
    router.bind ("tcp://127.0.0.1:0");
    const auto ep = router.options ().last_endpoint ();

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        options.add_client_server_channel ("f4c-notify").client ().connect (ep);
    });
    auto prov = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("f4c-notify"); }, 5s));

    std::mutex obs_mutex;
    std::vector<int> observed_weights;
    auto obs = cs_runtime.observe ("f4c-notify", 16, [&] (const auto &item) {
        if (!item.status.targets.empty ()) {
            std::lock_guard lock (obs_mutex);
            observed_weights.push_back (item.status.targets.front ().weight);
        }
    });

    // Change weight to 42 and aggressively poll snapshot() so snapshot() observes it first.
    router.options ().peer_weight (zlink::peer_weight_t::value (42));
    ASSERT_TRUE (wait_until ([&] {
        const auto s = cs_runtime.snapshot ("f4c-notify");
        return !s.targets.empty () && s.targets.front ().weight == 42;
    }, 5s));

    // Observer MUST still receive weight == 42!
    ASSERT_TRUE (wait_until ([&] {
        std::lock_guard lock (obs_mutex);
        return std::find (observed_weights.begin (), observed_weights.end (), 42)
               != observed_weights.end ();
    }, 3s))
      << "snapshot() swallowed the weight=42 change notification before observe() received it";

    obs->close ();
    client.stop ();
    run_c.join ();
    router.close ();
}

// Follow-up 4 #4d: Late monitor events for an endpoint removed from _connected_endpoints must
// be ignored (must not recreate a zombie observation that poisons a subsequent reconnect).
TEST (ClientServerSingleDealer, LateMonitorEventsForDisconnectedEndpointAreIgnored)
{
    zlink::context_t ctx;
    auto router = std::make_unique<zlink::router_socket_t> (ctx);
    router->options ().linger (0ms);
    router->options ().peer_weight (zlink::peer_weight_t::value (250));
    router->set_routing_id (zlink::routing_id_t::from ("late-mon-srv"));
    router->bind ("tcp://127.0.0.1:0");
    const auto ep = router->options ().last_endpoint ();

    zlink::poller_t poller;
    cs::raw_client_server_client_options_t opts;
    opts.channel_name = "f4d-late-mon";
    opts.runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ();
    opts.transport_poller = &poller;
    opts.transport_poller_slot = 1;
    opts.transport_monitor_slot = 2;
    cs::raw_client_server_client_t client (std::move (opts));
    client.start ();
    ASSERT_TRUE (client.connect_endpoint_task (ep).result ().value ());

    // Wait until Core has connected and queued CONNECTION_READY + PEER_WEIGHT_CHANGED(250) on
    // client's monitor socket WITHOUT draining the monitor yet.
    ASSERT_TRUE (wait_until ([&] {
        for (const auto &attempt : client.dealer ().connection_attempts_snapshot ()) {
            if (attempt.state == zlink::connection_attempt_state_t::connected)
                return true;
        }
        return false;
    }, 5s));
    std::this_thread::sleep_for (30ms);

    // Disconnect endpoint BEFORE draining monitor, then drain those late monitor events.
    ASSERT_TRUE (client.disconnect_endpoint_task (ep).result ().value ());
    ASSERT_GT (client.drain_monitor_events ().result ().value (), 0u);

    // Stop the server so reconnecting cannot succeed, then re-add the endpoint:
    // snapshot_targets_task() must NOT see stale server_rid or weight=250 from late events!
    router->close ();
    router.reset ();
    ASSERT_TRUE (client.connect_endpoint_task (ep).result ().value ());
    const auto targets = client.snapshot_targets_task ().result ().value ();
    ASSERT_EQ (1u, targets.size ());
    EXPECT_FALSE (targets.front ().server_rid.has_value ())
      << "late CONNECTION_READY from disconnected endpoint poisoned server_rid";
    EXPECT_FALSE (targets.front ().weight.has_value ())
      << "late PEER_WEIGHT_CHANGED from disconnected endpoint poisoned weight="
      << targets.front ().weight.value_or (-1);

    client.close ();
}

// Follow-up 4 #4e: A rogue Server flooding non-reply messages must not starve request
// completions on a healthy Server (bounded per-turn receive budget, per-message error log).
TEST (ClientServerSingleDealer, NonReplyMessageFloodDoesNotBlockRequestCompletions)
{
    zlink::context_t ctx;
    // Healthy Server A (weight 100)
    zlink::router_socket_t healthy (ctx);
    healthy.options ().linger (0ms);
    healthy.options ().peer_weight (zlink::peer_weight_t::value (100));
    healthy.set_routing_id (zlink::routing_id_t::from ("f4e-healthy"));
    healthy.bind ("tcp://127.0.0.1:0");
    const auto ep_healthy = healthy.options ().last_endpoint ();

    // Rogue Server B (weight 0 so requests route to A, while B floods unsolicited sends)
    zlink::router_socket_t rogue (ctx);
    rogue.options ().linger (0ms);
    rogue.options ().peer_weight (zlink::peer_weight_t::value (0));
    rogue.set_routing_id (zlink::routing_id_t::from ("f4e-rogue"));
    rogue.bind ("tcp://127.0.0.1:0");
    const auto ep_rogue = rogue.options ().last_endpoint ();
    auto rogue_mon = rogue.monitor_open (zlink::monitor_event::connection_ready);

    std::atomic_bool stop_srv{false};
    std::thread healthy_thread ([&] {
        zlink::poller_t p;
        p.add (healthy, zlink::poll_event_flag_t::pollin, 1);
        while (!stop_srv.load (std::memory_order_acquire)) {
            zlink::poll_event_t ev;
            if (p.wait (&ev, 1, 10ms) != 1)
                continue;
            zlink::received_t rec;
            while (healthy.recv (rec, zlink::recv_flags_t::dontwait) == 0) {
                const auto wire = protocol::decode_record (rec.parts ());
                if (wire.kind == protocol::record_kind_t::channel && rec.reply_token ()
                    && rec.routing_id ()) {
                    const auto header =
                      messaging::envelope_codec_t{}.decode_header (wire.head, false);
                    if (header) {
                        const auto req = parse_echo_request (wire.payload);
                        messaging::envelope_header_t rh;
                        rh.kind = messaging::message_kind_t::response;
                        rh.channel_name = header.value ().channel_name;
                        rh.message_name = header.value ().message_name;
                        rh.content_type = "application/json";
                        const auto body =
                          zlink::message_t::from_json (cs_echo_reply_t{req.seq, "OK", 0});
                        auto msg =
                          messaging::envelope_codec_t{}.encode_channel_record (rh, body.bytes ());
                        healthy.reply (*rec.routing_id (), *rec.reply_token ())
                          .message (msg)
                          .submit ();
                    }
                }
                rec.close ();
            }
        }
    });
    thread_stop_guard_t guard{stop_srv, {&healthy_thread}};

    std::atomic_int rogue_errors{0};
    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          options.configure_dispatch (), [&] (const fw::message_dispatch_error_event_t &ev) {
              if (ev.reason == fw::dispatch_error_reason_t::invalid_frame
                  && ev.channel_name == "f4e-flood")
                  rogue_errors.fetch_add (1, std::memory_order_release);
          });
        options.add_client_server_channel ("f4e-flood")
          .client ()
          .connect (ep_healthy)
          .connect (ep_rogue);
    });
    auto prov = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] {
        return cs_runtime.snapshot ("f4e-flood").ready_target_count == 2u
               && cs_runtime.is_ready ("f4e-flood");
    }, 5s));

    // Obtain client's routing_id from rogue's monitor.
    std::optional<zlink::routing_id_t> cli_rid;
    {
        zlink::poller_t p;
        p.add (rogue_mon, zlink::poll_event_flag_t::pollin, 1);
        const auto dl = std::chrono::steady_clock::now () + 3s;
        while (!cli_rid && std::chrono::steady_clock::now () < dl) {
            zlink::poll_event_t ev;
            if (p.wait (&ev, 1, 20ms) != 1)
                continue;
            while (const auto e = rogue_mon.recv (zlink::recv_flags_t::dontwait)) {
                if (e->event == zlink::monitor_event::connection_ready && e->routing_id) {
                    cli_rid = *e->routing_id;
                    break;
                }
            }
        }
    }
    ASSERT_TRUE (cli_rid.has_value ());

    // Flood 200 unsolicited non-reply messages (> 3x receive_batch_messages=64) while issuing
    // 10 requests to Healthy Server A.
    constexpr int kFlood = 200;
    for (int i = 0; i < kFlood; ++i) {
        auto rogue_msg = make_channel_record (
          messaging::message_kind_t::command, "f4e-flood", cs_oneway_t::packet_name,
          R"({"seq":1,"payload":"spam"})");
        rogue.send (*cli_rid).message (rogue_msg).submit ();
    }

    auto &channels = prov.get_required<fw::channel_client_t> ();
    for (int i = 0; i < 10; ++i) {
        const auto r = channels.request ("f4e-flood", cs_echo_request_t{i, "req"})
                         .timeout (2s)
                         .async<cs_echo_reply_t> ()
                         .result ();
        ASSERT_TRUE (r) << "request " << i << " blocked by non-reply flood";
        EXPECT_EQ ("OK", r.value ().server_tag);
    }

    // Every single one of the 200 non-reply messages must still be recorded!
    ASSERT_TRUE (wait_until ([&] { return rogue_errors.load () == kFlood; }, 5s))
      << "expected " << kFlood << " recorded ProtocolError events, got " << rogue_errors.load ();

    client.stop ();
    run_c.join ();
    stop_srv.store (true, std::memory_order_release);
    healthy_thread.join ();
    rogue_mon.close ();
    rogue.close ();
    healthy.close ();
}

// Follow-up 4 #4f: When a Server restarts on the SAME endpoint with a NEW RID and new generation,
// monitoring must NEVER pair the OLD RID with the new Server's descriptor/generation while
// reconnecting.
TEST (ClientServerSingleDealer, ServerRestartWithNewRidDoesNotAttachNewDescriptorToOldRid)
{
    zlink::context_t ctx;
    auto router1 = std::make_unique<zlink::router_socket_t> (ctx);
    router1->options ().linger (0ms);
    const auto old_rid = zlink::routing_id_t::from ("f4f-old-rid");
    const auto new_rid = zlink::routing_id_t::from ("f4f-new-rid");
    router1->set_routing_id (old_rid);
    router1->options ().peer_weight (zlink::peer_weight_t::value (100));
    router1->bind ("tcp://127.0.0.1:0");
    const auto ep = router1->options ().last_endpoint ();

    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto client = fw::app_t::create ();
    client.add_zlink_framework ([store] (fw::zlink_framework_options_t &options) {
        options.configure_locations ().polling_interval = 50ms;
        options.add_location_store (store);
        options.add_client_server_channel ("f4f-restart").client ();
    });
    auto prov = client.advanced ().services ().build_provider ();
    auto &repo = prov.get_required<fw::location_repository_t> ();
    const auto claim1 = repo.claim_owner_lease ("f4f-owner-1", 60s).result ().value ();
    const auto *owner1 = std::get_if<fw::owner_lease_claimed_t> (&claim1);
    ASSERT_NE (nullptr, owner1);
    fw::client_server_server_descriptor_t desc1;
    desc1.channel_name = "f4f-restart";
    desc1.server_rid = old_rid;
    desc1.lifecycle_generation = 1;
    desc1.descriptor_revision = 1;
    desc1.endpoint = ep;
    desc1.weight = 100;
    desc1.state = fw::framework_runtime_state_t::serving;
    desc1.owner_id = owner1->token.owner_id;
    desc1.lease_generation = owner1->token.lease_generation;
    ASSERT_EQ (fw::location_write_status_t::stored,
               repo.update_client_server (desc1, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);

    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] {
        const auto s = cs_runtime.snapshot ("f4f-restart");
        return s.is_ready && s.targets.size () == 1u && s.targets.front ().node_rid == old_rid;
    }, 5s));

    // Stop Server 1, remove its descriptor, and publish Server 2 (NEW RID, gen=2) on the SAME
    // endpoint BEFORE Server 2 finishes binding/reconnecting!
    router1->close ();
    router1.reset ();
    ASSERT_TRUE (wait_until ([&] { return !cs_runtime.is_ready ("f4f-restart"); }, 5s));

    ASSERT_EQ (fw::location_write_status_t::stored,
               repo.remove_client_server ({"f4f-restart", old_rid},
                                          {owner1->token.owner_id, owner1->token.lease_generation})
                 .result ()
                 .value ());
    const auto claim2 = repo.claim_owner_lease ("f4f-owner-2", 60s).result ().value ();
    const auto *owner2 = std::get_if<fw::owner_lease_claimed_t> (&claim2);
    ASSERT_NE (nullptr, owner2);
    fw::client_server_server_descriptor_t desc2;
    desc2.channel_name = "f4f-restart";
    desc2.server_rid = new_rid;
    desc2.lifecycle_generation = 2;
    desc2.descriptor_revision = 1;
    desc2.endpoint = ep;
    desc2.weight = 100;
    desc2.state = fw::framework_runtime_state_t::serving;
    desc2.owner_id = owner2->token.owner_id;
    desc2.lease_generation = owner2->token.lease_generation;
    ASSERT_EQ (fw::location_write_status_t::stored,
               repo.update_client_server (desc2, fw::location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status);

    // Wait for reconcile to pick up desc2, then verify snapshot reports new_rid (NOT old_rid!).
    ASSERT_TRUE (wait_until ([&] {
        const auto s = cs_runtime.snapshot ("f4f-restart");
        return s.targets.size () == 1u && s.targets.front ().node_rid == new_rid;
    }, 2s))
      << "snapshot still paired old_rid with restarted Server 2's descriptor";
}

// Follow-up 5 #1 (Spec 03-client-server-channel.ko.md §6):
// During drain (after publish_draining(), before mailbox close), newly arriving requests must end
// with Rejected and one-way sends must be dropped & recorded once, while requests accepted before
// drain finish and reply normally on BOTH Store and Manual paths. Once the application queue
// (mailbox) is closed for host shutdown, newly arriving requests end with ShuttingDown.
TEST (ClientServerSingleDealer, DrainRejectsNewRequestAndSendWhileCompletingInflightOnStoreAndManual)
{
    for (const bool manual_path : {false, true}) {
        SCOPED_TRACE (manual_path ? "manual" : "store");
        protocol::client_server_server_admission_t desc{
          "f5-drain", {'f', '5'}, 1, 1, 100, fw::runtime::mesh::service_node_state_t::serving,
          "default", 16 * 1024 * 1024, "tcp://127.0.0.1:0"};
        cs::raw_client_server_server_t server (
          fw::test::runtime_failure_options (cs::raw_client_server_server_options_t{desc}));
        server.start ();

        std::mutex err_mutex;
        std::vector<fw::message_dispatch_error_event_t> errors;
        fw::dispatch_options_t dispatch_opts;
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          dispatch_opts, [&] (const fw::message_dispatch_error_event_t &ev) {
              std::lock_guard lock (err_mutex);
              errors.push_back (ev);
          });

        zlink::context_t ctx;
        zlink::dealer_socket_t dealer (ctx);
        dealer.options ().linger (0ms);
        dealer.set_routing_id (zlink::routing_id_t::from ("f5-cli"));
        auto mon = dealer.monitor_open (zlink::monitor_event::connection_ready);
        fw::test::completion_poller_driver_t completions (dealer);
        dealer.connect (server.endpoint ());
        ASSERT_TRUE (wait_for_monitor (mon, zlink::monitor_event::connection_ready));

        // 1. Send request #1 BEFORE drain and accept it on the server without replying yet.
        auto pre_req = make_channel_record (messaging::message_kind_t::request, "f5-drain",
                                            cs_echo_request_t::packet_name,
                                            R"({"seq":1,"payload":"pre"})", "f5-pre-1");
        auto pre_pending =
          await_raw_reply (dealer.request ().message (pre_req).timeout (3s).async ().reply);

        std::optional<zlink::routing_id_t> manual_pre_rid;
        std::optional<zlink::reply_token_t> manual_pre_token;
        messaging::envelope_header_t manual_pre_header;

        const auto accept_deadline = std::chrono::steady_clock::now () + 3s;
        bool accepted_pre = false;
        while (!accepted_pre && std::chrono::steady_clock::now () < accept_deadline) {
            if (manual_path) {
                zlink::received_t rec;
                if (server.router ().recv (rec, zlink::recv_flags_t::dontwait) == 0) {
                    ASSERT_TRUE (
                      server.accept_manual_inbound (rec, &dispatch_opts, &manual_pre_header));
                    ASSERT_TRUE (rec.routing_id ().has_value ());
                    ASSERT_TRUE (rec.reply_token ().has_value ());
                    manual_pre_rid = *rec.routing_id ();
                    manual_pre_token = *rec.reply_token ();
                    rec.close ();
                    accepted_pre = true;
                }
            } else {
                const auto r =
                  server.pump_one (nullptr, nullptr, nullptr, &dispatch_opts).result ().value ();
                if (r != cs::client_server_pump_result_t::no_data) {
                    ASSERT_EQ (cs::client_server_pump_result_t::application, r);
                    accepted_pre = true;
                }
            }
            if (!accepted_pre)
                std::this_thread::sleep_for (1ms);
        }
        ASSERT_TRUE (accepted_pre);

        // 2. Submit request #2, one-way send #3, and (on store path) request #4 onto the wire
        //    before weight=0 reaches the client (reproducing the Spec 03 §6 race).
        auto drain_req = make_channel_record (messaging::message_kind_t::request, "f5-drain",
                                              cs_echo_request_t::packet_name,
                                              R"({"seq":2,"payload":"during-drain"})", "f5-drain-2");
        auto drain_pending =
          await_raw_reply (dealer.request ().message (drain_req).timeout (2s).async ().reply);

        auto drain_send = make_channel_record (messaging::message_kind_t::command, "f5-drain",
                                               cs_oneway_t::packet_name, R"({"seq":3})");
        dealer.send ().message (drain_send).submit ();

        std::optional<fw::task_t<std::vector<zlink::message_t>>> shutdown_pending;
        if (!manual_path) {
            auto shutdown_req = make_channel_record (
              messaging::message_kind_t::request, "f5-drain", cs_echo_request_t::packet_name,
              R"({"seq":4,"payload":"after-seal"})", "f5-seal-4");
            shutdown_pending.emplace (
              await_raw_reply (dealer.request ().message (shutdown_req).timeout (2s).async ().reply));
        }

        // Wait until the queued frames have reached the server socket, then begin drain.
        ASSERT_TRUE (wait_until ([&] {
            const auto ready = server.poll (10ms, true);
            return ready.has_value () && *ready != zlink::poll_event_flag_t::none;
        }, 2s));
        server.publish_draining ();

        // 3. Pump request #2 (must be rejected with Rejected and NOT enter mailbox) and
        //    one-way send #3 (must be dropped and recorded once).
        const auto pump_next = [&] () -> bool {
            const auto deadline = std::chrono::steady_clock::now () + 2s;
            while (std::chrono::steady_clock::now () < deadline) {
                if (manual_path) {
                    zlink::received_t rec;
                    if (server.router ().recv (rec, zlink::recv_flags_t::dontwait) == 0) {
                        const bool accepted = server.accept_manual_inbound (rec, &dispatch_opts);
                        rec.close ();
                        return accepted;
                    }
                } else {
                    const auto r = server.pump_one (nullptr, nullptr, nullptr, &dispatch_opts)
                                     .result ()
                                     .value ();
                    if (r != cs::client_server_pump_result_t::no_data)
                        return r == cs::client_server_pump_result_t::application;
                }
                std::this_thread::sleep_for (1ms);
            }
            ADD_FAILURE () << "timed out waiting for inbound frame";
            return true;
        };

        EXPECT_FALSE (pump_next ()) << "request arriving during drain must not be accepted";
        EXPECT_FALSE (pump_next ()) << "one-way send arriving during drain must not be accepted";

        const auto drain_reply = drain_pending.result ();
        ASSERT_TRUE (drain_reply) << "draining request must receive Rejected error reply";
        const auto drain_wire =
          protocol::decode_record (drain_reply.value (), protocol::record_kind_t::channel);
        const auto drain_header =
          messaging::envelope_codec_t{}.decode_header (drain_wire.head, false);
        ASSERT_TRUE (drain_header);
        EXPECT_EQ (messaging::message_kind_t::error, drain_header.value ().kind);
        EXPECT_EQ ("rejected", drain_header.value ().error_code.value_or (""));
        EXPECT_EQ ("f5-drain-2", std::string_view (drain_header.value ().correlation_id));

        {
            std::lock_guard lock (err_mutex);
            ASSERT_EQ (1u, errors.size ())
              << "draining one-way send must be dropped and recorded once";
            EXPECT_EQ (fw::dispatch_message_kind_t::send, errors[0].message_kind);
            EXPECT_EQ (fw::dispatch_error_action_t::drop, errors[0].action);
            EXPECT_EQ ("f5-drain", errors[0].channel_name.value_or (""));
        }

        // 4. Complete and reply to in-flight request #1 accepted BEFORE drain.
        if (manual_path) {
            fw::detail::channel_reply_writer_t writer;
            auto reply_header = writer.create_reply_header (
              messaging::message_kind_t::response, "f5-drain", manual_pre_header);
            reply_header.content_type = "application/json";
            const auto body = zlink::message_t::from (R"({"seq":1,"server":"manual-ok"})");
            auto wire_reply =
              messaging::envelope_codec_t{}.encode_channel_record (reply_header, body.bytes ());
            server.router ()
              .reply (*manual_pre_rid, *manual_pre_token)
              .message (wire_reply)
              .submit ();
        } else {
            EXPECT_EQ (1u, server.mailbox ().pending_messages (
                             fw::runtime::mesh::service_mailbox_domain_t::application));
            const std::string owner = "f5-drain";
            ASSERT_TRUE (server.mailbox ().begin_application_drain (owner));
            std::optional<fw::runtime::mesh::service_mailbox_record_t> record;
            auto claim = server.mailbox ().try_claim_owner (
              fw::runtime::mesh::service_mailbox_domain_t::application, owner, 8, 1024 * 1024,
              [&] (const auto &c) {
                  record.emplace (std::move (*c->records.front ()));
              });
            ASSERT_NE (nullptr, claim);
            ASSERT_TRUE (record.has_value ());
            EXPECT_EQ ("f5-pre-1", record->envelope_header.correlation_id);
            ASSERT_TRUE (server
                           .reply (*record, zlink::message_t::from (R"({"seq":1,"server":"store-ok"})"),
                                   "application/json")
                           .result ()
                           .value ());
            server.mailbox ().release (*claim);
            server.mailbox ().end_application_drain (owner);
        }

        const auto pre_reply = pre_pending.result ();
        ASSERT_TRUE (pre_reply) << "in-flight request accepted before drain must receive reply";
        const auto pre_wire =
          protocol::decode_record (pre_reply.value (), protocol::record_kind_t::channel);
        const auto pre_header = messaging::envelope_codec_t{}.decode_header (pre_wire.head, false);
        ASSERT_TRUE (pre_header);
        EXPECT_EQ (messaging::message_kind_t::response, pre_header.value ().kind);
        EXPECT_EQ ("f5-pre-1", std::string_view (pre_header.value ().correlation_id));

        // 5. After host closes the application queue (mailbox.close()), a newly arriving request
        //    ends with ShuttingDown (Spec 03 §6 final sentence).
        if (!manual_path) {
            server.mailbox ().close ();
            const auto deadline = std::chrono::steady_clock::now () + 2s;
            bool pumped_sealed = false;
            while (!pumped_sealed && std::chrono::steady_clock::now () < deadline) {
                const auto r = server.pump_one (nullptr, nullptr, nullptr, &dispatch_opts)
                                 .result ()
                                 .value ();
                if (r != cs::client_server_pump_result_t::no_data) {
                    EXPECT_EQ (cs::client_server_pump_result_t::backpressured, r);
                    pumped_sealed = true;
                } else {
                    std::this_thread::sleep_for (1ms);
                }
            }
            ASSERT_TRUE (pumped_sealed);
            const auto seal_reply = shutdown_pending->result ();
            ASSERT_TRUE (seal_reply);
            const auto seal_wire =
              protocol::decode_record (seal_reply.value (), protocol::record_kind_t::channel);
            const auto seal_header =
              messaging::envelope_codec_t{}.decode_header (seal_wire.head, false);
            ASSERT_TRUE (seal_header);
            EXPECT_EQ (messaging::message_kind_t::error, seal_header.value ().kind);
            EXPECT_EQ ("shutting_down", seal_header.value ().error_code.value_or (""));
            EXPECT_EQ ("f5-seal-4", std::string_view (seal_header.value ().correlation_id));
        }

        mon.close ();
        dealer.close ();
        server.close ();
    }
}

} // namespace
