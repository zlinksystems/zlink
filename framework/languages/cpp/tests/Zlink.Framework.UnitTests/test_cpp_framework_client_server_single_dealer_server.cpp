/* SPDX-License-Identifier: Elastic-2.0 */

#include "../support/owner_lease_options.hpp"
#include "client_server_single_dealer_test_support.hpp"
#include "runtime/client_server/server_owner_registry.hpp"

#include <google/protobuf/wrappers.pb.h>

#include <algorithm>
#include <limits>

namespace
{

bool is_wrong_channel_log (const fw::log_record_t &log)
{
    return log.message == "zlink.runtime.client_server.wrong_channel";
}

std::string log_field (const fw::log_record_t &log, std::string_view key)
{
    const auto found = std::find_if (log.fields.begin (), log.fields.end (),
                                     [&] (const auto &field) { return field.key == key; });
    return found == log.fields.end () ? std::string () : found->value;
}

auto invalid_frame_with (fw::dispatch_error_action_t action)
{
    return [action] (const fw::message_dispatch_error_event_t &ev) {
        return ev.reason == fw::dispatch_error_reason_t::invalid_frame && ev.action == action;
    };
}

bool is_send_drop (const fw::message_dispatch_error_event_t &ev)
{
    return ev.message_kind == fw::dispatch_message_kind_t::send
           && ev.action == fw::dispatch_error_action_t::drop;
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
    struct release_guard_t
    {
        std::shared_ptr<tagged_server_state_t> state;
        ~release_guard_t () { state->release (); }
    } release_a_guard{state_a};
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
    std::optional<std::uint64_t> startup_weight;
    ASSERT_TRUE (wait_for_monitor_connection_ready (raw_monitor, &startup_weight));
    if (startup_weight.has_value () && *startup_weight == 0u)
        ASSERT_TRUE (wait_for_monitor_weight (raw_monitor, 100u, 3s));
    raw_dealer.connect (ep_b);
    startup_weight.reset ();
    ASSERT_TRUE (wait_for_monitor_connection_ready (raw_monitor, &startup_weight));
    if (startup_weight.has_value () && *startup_weight == 0u)
        ASSERT_TRUE (wait_for_monitor_weight (raw_monitor, 100u, 3s));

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

    // Send requests one at a time until one enters Server A's blocked handler.
    // Waiting on observed server counts eliminates fixed-sleep routing assumptions.
    auto &channels = prov_c.get_required<fw::channel_client_t> ();
    std::vector<fw::request_task_t<cs_echo_reply_t>> inflight;
    for (int i = 0; i < 8; ++i) {
        inflight.push_back (channels.request ("drain-weight", cs_echo_request_t{i, "inflight"})
                              .timeout (5s)
                              .async<cs_echo_reply_t> ());
        const int sent = static_cast<int> (inflight.size ());
        ASSERT_TRUE (wait_until ([&] {
            return state_a->request_count.load (std::memory_order_acquire)
                     + state_b->request_count.load (std::memory_order_acquire)
                   >= sent;
        }));
        if (state_a->request_count.load (std::memory_order_acquire) > 0)
            break;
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

    // Wait until the Framework client's DEALER has also observed weight 0 while keeping
    // the draining target connected, and all initial requests are accounted for on A or B.
    ASSERT_TRUE (wait_until ([&] {
        const auto snap = cs_runtime.snapshot ("drain-weight");
        return snap.ready_target_count == 2u
               && std::any_of (snap.targets.begin (), snap.targets.end (),
                               [] (const auto &t) { return t.weight == 0; });
    }));
    const int initial_sent = static_cast<int> (inflight.size ());
    ASSERT_TRUE (wait_until ([&] {
        return state_a->request_count.load (std::memory_order_acquire)
                 + state_b->request_count.load (std::memory_order_acquire)
               >= initial_sent;
    }));

    // Next 10 requests via Framework client must all go to Server B (0 new requests to A).
    const int a_before = state_a->request_count.load (std::memory_order_acquire);
    const int b_before = state_b->request_count.load (std::memory_order_acquire);
    EXPECT_EQ (initial_sent, a_before + b_before);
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

        log_record_capture_t error_logs;

        auto srv = fw::app_t::create ();
        error_logs.attach (srv.logging (), fw::log_level_t::error);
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

        const auto wrong_channel_log_for = [] (std::string_view message_channel) {
            return [message_channel] (const fw::log_record_t &log) {
                return is_wrong_channel_log (log) && log_field (log, "server_channel") == "billing"
                       && log_field (log, "message_channel") == message_channel
                       && log_field (log, "sender_rid") == "wrong-chan-peer"
                       && log_field (log, "sender_address").starts_with ("tcp://");
            };
        };

        // Spec 03 §3.4: the server learns the sender address from Core monitoring and logs it as
        // unknown until then, and that event may come after the first messages. Only its
        // wrong-channel log shows what it knows, so probe on another channel name until the address
        // is there. The four messages below are sent once, after that.
        bool address_known = false;
        const auto probe_deadline = std::chrono::steady_clock::now () + 5s;
        while (!address_known && std::chrono::steady_clock::now () < probe_deadline) {
            auto probe = make_channel_record (messaging::message_kind_t::command, "address-probe",
                                              cs_oneway_t::packet_name, R"({"seq":0})");
            dealer.send ().message (probe).submit ();
            address_known =
              !error_logs.wait_for_matching (1u, wrong_channel_log_for ("address-probe"), 20ms)
                 .empty ();
        }
        ASSERT_TRUE (address_known) << "no wrong-channel log with the sender address in 5 s";

        // 2 wrong-channel requests -> both must receive ProtocolError reply.
        for (int i = 0; i < 2; ++i) {
            auto rec = make_channel_record (messaging::message_kind_t::request, "orders",
                                            cs_echo_request_t::packet_name,
                                            R"({"seq":1,"payload":"x"})", "c" + std::to_string (i));
            const auto reply =
              await_raw_reply (dealer.request ().message (rec).timeout (3s).async ().reply)
                .result ();
            ASSERT_TRUE (reply) << "wrong-channel request must receive ProtocolError reply";
            const auto wire =
              protocol::decode_record (reply.value (), protocol::record_kind_t::channel);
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
        // S9 + P6: exact event name, exact sender RID, and real remote address.
        EXPECT_EQ (4u,
                   error_logs.wait_for_matching (4u, wrong_channel_log_for ("orders"), 5s).size ())
          << "expected 4 zlink.runtime.client_server.wrong_channel logs with "
             "server_channel=billing, message_channel=orders, sender_rid=wrong-chan-peer, and "
             "tcp:// sender_address";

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
        loc.owner_lease_ttl = zlink::framework::test::short_owner_lease_fencing_margin + 500ms;
        loc.owner_lease_renew_interval = 100ms;
        loc.owner_lease_renew_timeout = 120ms;
        loc.owner_lease_fencing_margin = zlink::framework::test::short_owner_lease_fencing_margin;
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
    std::optional<std::uint64_t> startup_weight;
    ASSERT_TRUE (wait_for_monitor_connection_ready (mon, &startup_weight));
    if (startup_weight.has_value () && *startup_weight == 0u) {
        ASSERT_TRUE (wait_for_monitor_weight (mon, 100u, 3s))
          << "server did not restore its startup weight before Store outage";
    }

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
          "fence-inflight",
          {'f', 'n'},
          1,
          1,
          100,
          fw::runtime::mesh::service_node_state_t::serving,
          "default",
          16 * 1024 * 1024,
          "tcp://127.0.0.1:0"};
        cs::raw_client_server_server_t fserver (
          fw::test::runtime_failure_options (cs::raw_client_server_server_options_t{fdesc}));
        fserver.start ();

        dispatch_error_capture_t errors;
        fw::dispatch_options_t dispatch_opts;
        errors.attach (dispatch_opts);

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
        auto send_rec =
          make_channel_record (messaging::message_kind_t::command, "fence-inflight",
                               cs_oneway_t::packet_name, R"({"seq":78,"payload":"fenced-ow"})");
        fdealer.send ().message (send_rec).submit ();
        // Wait until the frames reach the server socket, then fence the server before pumping.
        ASSERT_TRUE (fserver.poll (2s).has_value ());
        fserver.set_fenced (true);
        // Force the single-threaded "zlink-telemetry" worker to still be busy with a prior item
        // when Pump #2 enqueues the fenced one-way send drop record.
        ASSERT_TRUE (stall_telemetry_worker_once (20ms));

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
        const auto wire =
          protocol::decode_record (reply.value (), protocol::record_kind_t::channel);
        const auto decoded = messaging::envelope_codec_t{}.decode_header (wire.head, false);
        ASSERT_TRUE (decoded);
        EXPECT_EQ (messaging::message_kind_t::error, decoded.value ().kind);
        EXPECT_EQ ("rejected", decoded.value ().error_code.value_or (""))
          << "fenced request must return Rejected, not Unavailable";

        EXPECT_EQ (1u, errors.wait_for_matching (1u, is_send_drop).size ())
          << "fenced one-way send must be dropped and recorded once (spec 03:522)";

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

// Spec 02-channel-messaging.ko.md §8 (reply-route-remains) & 06-wire-protocol.ko.md:191:
// - Request with unparseable ChannelHeader: server MUST NOT reply, records failure once.
// - Request with parseable header & valid correlation_id but invalid field (missing message_name):
//   server replies ProtocolError and records failure once.
TEST (ClientServerSingleDealer, MalformedHeaderRequestReceivesNoReplyAndRecordsErrorOnce)
{
    for (const bool manual_path : {false, true}) {
        SCOPED_TRACE (manual_path ? "manual-accept" : "store-pump");
        protocol::client_server_server_admission_t desc{
          "malformed-hdr",
          {'m', 'h', 's'},
          1,
          1,
          100,
          fw::runtime::mesh::service_node_state_t::serving,
          "default",
          16 * 1024 * 1024,
          "tcp://127.0.0.1:0"};
        cs::raw_client_server_server_t server (
          fw::test::runtime_failure_options (cs::raw_client_server_server_options_t{desc}));
        server.start ();

        dispatch_error_capture_t errors;
        fw::dispatch_options_t dispatch_options;
        errors.attach (dispatch_options);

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
                    const auto res = server.pump_one (nullptr, nullptr, nullptr, &dispatch_options)
                                       .result ()
                                       .value ();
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
              protocol::record_kind_t::channel, std::as_bytes (std::span<const char> ("{", 1)),
              std::as_bytes (std::span<const char> ("{}", 2)));
            auto pending =
              await_raw_reply (dealer.request ().message (bad_wire).timeout (300ms).async ().reply);
            ASSERT_TRUE (pump_one_inbound ());
            const auto reply = pending.result ();
            EXPECT_FALSE (reply) << "unparseable ChannelHeader request must NOT receive a reply";
            ASSERT_EQ (
              1u,
              errors.wait_for_matching (1u, invalid_frame_with (fw::dispatch_error_action_t::drop))
                .size ());
            ASSERT_EQ (1u, errors.snapshot ().size ()) << "nothing else may be recorded";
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
            ASSERT_TRUE (reply)
              << "parseable header with valid correlation_id must get error reply";
            const auto wire =
              protocol::decode_record (reply.value (), protocol::record_kind_t::channel);
            const auto decoded = messaging::envelope_codec_t{}.decode_header (wire.head, false);
            ASSERT_TRUE (decoded);
            EXPECT_EQ (messaging::message_kind_t::error, decoded.value ().kind);
            EXPECT_EQ ("protocol_error", decoded.value ().error_code.value_or (""));
            EXPECT_EQ ("corr-ok-1", std::string_view (decoded.value ().correlation_id));
            ASSERT_EQ (1u, errors
                             .wait_for_matching (
                               1u, invalid_frame_with (fw::dispatch_error_action_t::reply_error))
                             .size ());
            ASSERT_EQ (2u, errors.snapshot ().size ())
              << "nothing but the drop of case 1 and this reply may be recorded";
        }

        mon.close ();
        dealer.close ();
        server.close ();
    }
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
    log_record_capture_t error_logs;
    auto log_app = fw::app_t::create ();
    error_logs.attach (log_app.logging (), fw::log_level_t::error);
    auto logger = log_app.logging ().create_logger ("s3-test");

    protocol::client_server_server_admission_t desc{
      "s3-chan",
      {'s', '3'},
      1,
      1,
      100,
      fw::runtime::mesh::service_node_state_t::serving,
      "default",
      16 * 1024 * 1024,
      "tcp://127.0.0.1:0"};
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
    // Wait for and drain the real server monitor event first, then inject deterministic
    // connection_id sequence.
    std::size_t initial_drained = 0;
    ASSERT_TRUE (wait_until (
      [&] {
          initial_drained += server.drain_monitor_events ();
          return initial_drained > 0u;
      },
      2s));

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
    auto bad = make_channel_record (messaging::message_kind_t::command, "other-chan",
                                    cs_oneway_t::packet_name, R"({"seq":1})");
    dealer.send ().message (bad).submit ();
    zlink::received_t rec;
    server.router ().options ().recv_timeout (2s);
    ASSERT_EQ (0, server.router ().recv (rec));
    EXPECT_FALSE (server.accept_manual_inbound (rec));
    rec.close ();

    const auto logs = error_logs.wait_for_matching (1u, is_wrong_channel_log);
    ASSERT_EQ (1u, logs.size ());
    ASSERT_EQ (1u, error_logs.snapshot ().size ()) << "nothing else may be logged";
    EXPECT_EQ ("tcp://127.0.0.1:42002", log_field (logs[0], "sender_address"));

    cli_mon.close ();
    dealer.close ();
    server.close ();
}

// S2: Manual inbound wrong-channel lookup must NOT drain/steal queued socket monitor events.
TEST (ClientServerSingleDealer, ManualWrongChannelDoesNotStealMonitorSocketEvents)
{
    protocol::client_server_server_admission_t desc{
      "s2-chan",
      {'s', '2'},
      1,
      1,
      100,
      fw::runtime::mesh::service_node_state_t::serving,
      "default",
      16 * 1024 * 1024,
      "tcp://127.0.0.1:0"};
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
    // Wait until Core has queued server monitor events WITHOUT draining server.monitor().
    ASSERT_TRUE (wait_for_monitor_readable (server.monitor (), 2s));

    // Send a real wrong-channel message from the connected peer whose address is not cached yet.
    auto bad = make_channel_record (messaging::message_kind_t::command, "other-chan",
                                    cs_oneway_t::packet_name, R"({"seq":1})");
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

    dispatch_error_capture_t errors;

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        errors.attach (options.configure_dispatch ());
        options.add_client_server_channel ("s4-unsolicited").client ().connect (ep);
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
    auto rogue_msg = make_channel_record (messaging::message_kind_t::command, "s4-unsolicited",
                                          cs_oneway_t::packet_name, R"({"seq":1})");
    router.send (*client_rid).message (rogue_msg).submit ();

    const auto is_unsolicited_drop = [] (const fw::message_dispatch_error_event_t &ev) {
        return invalid_frame_with (fw::dispatch_error_action_t::drop) (ev)
               && ev.channel_name == "s4-unsolicited";
    };
    ASSERT_FALSE (errors.wait_for_matching (1u, is_unsolicited_drop).empty ())
      << "client did not record ProtocolError when receiving unsolicited non-reply message";
    EXPECT_TRUE (is_unsolicited_drop (errors.snapshot ().front ()))
      << "nothing else may be recorded before it";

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
          "s5-kind",
          {'s', '5'},
          1,
          1,
          100,
          fw::runtime::mesh::service_node_state_t::serving,
          "default",
          16 * 1024 * 1024,
          "tcp://127.0.0.1:0"};
        cs::raw_client_server_server_t server (
          fw::test::runtime_failure_options (cs::raw_client_server_server_options_t{desc}));
        server.start ();

        dispatch_error_capture_t errors;
        fw::dispatch_options_t dispatch_opts;
        errors.attach (dispatch_opts);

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
        ASSERT_TRUE (reply)
          << "invalid inbound kind with reply_token must receive ProtocolError reply";
        const auto wire =
          protocol::decode_record (reply.value (), protocol::record_kind_t::channel);
        const auto decoded = messaging::envelope_codec_t{}.decode_header (wire.head, false);
        ASSERT_TRUE (decoded);
        EXPECT_EQ (messaging::message_kind_t::error, decoded.value ().kind);
        EXPECT_EQ ("protocol_error", decoded.value ().error_code.value_or (""));
        EXPECT_EQ ("s5-corr-1", std::string_view (decoded.value ().correlation_id));

        ASSERT_EQ (1u, errors
                         .wait_for_matching (
                           1u, invalid_frame_with (fw::dispatch_error_action_t::reply_error))
                         .size ());
        ASSERT_EQ (1u, errors.snapshot ().size ()) << "nothing else may be recorded";

        mon.close ();
        dealer.close ();
        server.close ();
    }
}

// P6: When a Server's reply exceeds the Client's ZLINK_OPT_MAXMSGSIZE, the Server's reply submit
// fails with EMSGSIZE and the Server must send a Rejected error reply instead of letting the
// Client wait until timeout. The Server records the replaced reply once.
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
        const dispatch_error_capture_t errors;
        auto srv = fw::app_t::create ();
        srv.add_zlink_framework ([use_store, &errors] (fw::zlink_framework_options_t &options) {
            errors.attach (options.configure_dispatch ());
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
        const auto wire =
          protocol::decode_record (reply.value (), protocol::record_kind_t::channel);
        const auto decoded = messaging::envelope_codec_t{}.decode_header (wire.head, false);
        ASSERT_TRUE (decoded);
        EXPECT_EQ (messaging::message_kind_t::error, decoded.value ().kind);
        EXPECT_EQ ("rejected", decoded.value ().error_code.value_or (""));

        const auto any = [] (const fw::message_dispatch_error_event_t &) { return true; };
        ASSERT_EQ (1u, errors.wait_for_matching (1u, any).size ());
        const auto records = errors.wait_for_matching (2u, any, 300ms);
        ASSERT_EQ (1u, records.size ()) << "nothing else may be recorded";
        EXPECT_EQ (fw::dispatch_message_kind_t::response, records.front ().message_kind);
        EXPECT_EQ (fw::dispatch_error_reason_t::reply_path_missing, records.front ().reason);
        EXPECT_EQ (fw::dispatch_error_action_t::reply_error, records.front ().action);
        EXPECT_TRUE (records.front ().exception) << "the error of Core has to be kept";

        mon.close ();
        dealer.close ();
    }
}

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
        loc.owner_lease_ttl = zlink::framework::test::short_owner_lease_fencing_margin + 500ms;
        loc.owner_lease_renew_interval = 100ms;
        loc.owner_lease_renew_timeout = 120ms;
        loc.owner_lease_fencing_margin = zlink::framework::test::short_owner_lease_fencing_margin;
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
    std::optional<std::uint64_t> startup_weight;
    ASSERT_TRUE (wait_for_monitor_connection_ready (mon, &startup_weight));
    if (startup_weight.has_value () && *startup_weight == 0u) {
        ASSERT_TRUE (wait_for_monitor_weight (mon, 100u, 3s))
          << "server did not restore its startup weight before Store hang";
    }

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
    ASSERT_TRUE (wait_until (
      [&] {
          const auto s = cs_runtime.snapshot ("hang-fence");
          return s.targets.size () == 1u && s.targets.front ().weight == 0 && !s.is_ready;
      },
      2s))
      << "client_and_server snapshot ignored DEALER weight=0 by overwriting with local_admission";

    store->hang_all.store (false, std::memory_order_release);
    store->release_all ();
    mon.close ();
    dealer.close ();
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
        wires.push_back (make_channel_record (messaging::message_kind_t::command, "p2-once",
                                              cs_oneway_t::packet_name,
                                              R"({"seq":1,"payload":"x"})"));

#ifndef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    GTEST_SKIP () << "requires ZLINK_FRAMEWORK_TEST_CREATION_PROBE";
#else
    const auto before = messaging::envelope_header_decode_count_for_tests ();
    for (int i = 0; i < kCount; ++i)
        dealer.send ().message (wires[i]).submit ();

    ASSERT_TRUE (wait_until ([&] { return state->send_count.load () == kCount; }, 5s));
    const auto parses = messaging::envelope_header_decode_count_for_tests () - before;
    std::printf ("[P2_PARSE_MEASURE] messages=%d header_parses=%zu\n", kCount, parses);
    EXPECT_EQ (static_cast<std::size_t> (kCount), parses)
      << "manual server parsed ChannelHeader " << parses << " times for " << kCount << " messages";
#endif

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
    auto owner =
      cs::client_server_location_runtime_test_access_t::server_owner (cs_runtime, "p5-race");
    ASSERT_NE (nullptr, owner);

    // Pause right after try_claim_owner removes the sole message from the mailbox.
    std::promise<void> entered_gap;
    auto gap_entered = entered_gap.get_future ();
    std::promise<void> release_gap;
    auto gap_released = release_gap.get_future ().share ();
    std::once_flag once;
    cs::client_server_location_runtime_test_access_t::set_after_claim_hook (cs_runtime, [&] {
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

    auto drain_task = cs::client_server_location_runtime_test_access_t::drain_on_handler_executor (
      cs_runtime, owner, "p5-race");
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

// Follow-up 5 #1 (Spec 03-client-server-channel.ko.md §6):
// During drain (after publish_draining(), before mailbox close), newly arriving requests must end
// with Rejected and one-way sends must be dropped & recorded once, while requests accepted before
// drain finish and reply normally on BOTH Store and Manual paths. Once the application queue
// (mailbox) is closed for host shutdown, newly arriving requests end with ShuttingDown.
TEST (ClientServerSingleDealer,
      DrainRejectsNewRequestAndSendWhileCompletingInflightOnStoreAndManual)
{
    for (const bool manual_path : {false, true}) {
        SCOPED_TRACE (manual_path ? "manual" : "store");
        protocol::client_server_server_admission_t desc{
          "f5-drain",
          {'f', '5'},
          1,
          1,
          100,
          fw::runtime::mesh::service_node_state_t::serving,
          "default",
          16 * 1024 * 1024,
          "tcp://127.0.0.1:0"};
        cs::raw_client_server_server_t server (
          fw::test::runtime_failure_options (cs::raw_client_server_server_options_t{desc}));
        server.start ();

        dispatch_error_capture_t errors;
        fw::dispatch_options_t dispatch_opts;
        errors.attach (dispatch_opts);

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
        auto drain_req = make_channel_record (
          messaging::message_kind_t::request, "f5-drain", cs_echo_request_t::packet_name,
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
            shutdown_pending.emplace (await_raw_reply (
              dealer.request ().message (shutdown_req).timeout (2s).async ().reply));
        }

        // Wait until the queued frames have reached the server socket, then begin drain.
        ASSERT_TRUE (wait_until (
          [&] {
              const auto ready = server.poll (10ms, true);
              return ready.has_value () && *ready != zlink::poll_event_flag_t::none;
          },
          2s));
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

        const auto is_draining_send_drop = [] (const fw::message_dispatch_error_event_t &ev) {
            return is_send_drop (ev) && ev.channel_name == "f5-drain";
        };
        ASSERT_EQ (1u, errors.wait_for_matching (1u, is_draining_send_drop).size ())
          << "draining one-way send must be dropped and recorded once";
        ASSERT_EQ (1u, errors.snapshot ().size ()) << "nothing else may be recorded";

        // 4. Complete and reply to in-flight request #1 accepted BEFORE drain.
        if (manual_path) {
            fw::detail::channel_reply_writer_t writer;
            auto reply_header = writer.create_reply_header (messaging::message_kind_t::response,
                                                            "f5-drain", manual_pre_header);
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
              [&] (const auto &c) { record.emplace (std::move (*c->records.front ())); });
            ASSERT_NE (nullptr, claim);
            ASSERT_TRUE (record.has_value ());
            EXPECT_EQ ("f5-pre-1", record->envelope_header.correlation_id);
            ASSERT_TRUE (server
                           .reply (*record,
                                   zlink::message_t::from (R"({"seq":1,"server":"store-ok"})"),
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
                const auto r =
                  server.pump_one (nullptr, nullptr, nullptr, &dispatch_opts).result ().value ();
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

// Spec 00-foundation/06-framework-api.ko.md §4 + 03-client-server-channel.ko.md §9:
// Without configured max_message_size, Server and Client do not impose a 16 MiB default cap.
// A 17 MiB send, request, and reply must arrive byte-for-byte intact on both Store and Manual paths.
TEST (ClientServerSingleDealer, Transfers17MiBSendRequestAndReplyWithoutConfiguredMaxMessageSize)
{
    constexpr std::size_t payload_size = 17u * 1024u * 1024u;

    const auto make_pattern = [] (std::size_t multiplier, std::size_t shift, std::size_t offset) {
        auto bytes = std::make_shared<std::string> ();
        bytes->resize (payload_size);
        for (std::size_t i = 0; i < payload_size; ++i) {
            (*bytes)[i] = static_cast<char> ((i * multiplier + (i >> shift) + offset) & 0xFFu);
        }
        return bytes;
    };

    struct large_payload_state_t
    {
        static std::optional<std::size_t> first_mismatch (const std::string &expected,
                                                          const std::string &actual) noexcept
        {
            const auto common = std::min (expected.size (), actual.size ());
            for (std::size_t i = 0; i < common; ++i) {
                if (expected[i] != actual[i])
                    return i;
            }
            return expected.size () == actual.size () ? std::nullopt
                                                      : std::optional<std::size_t> (common);
        }

        std::shared_ptr<const std::string> expected_send;
        std::shared_ptr<const std::string> expected_request;
        std::shared_ptr<const std::string> reply_payload;
        std::mutex mutex;
        std::condition_variable changed;
        bool send_received = false;
        std::size_t send_size = 0;
        std::optional<std::size_t> send_mismatch;
        bool request_received = false;
        std::size_t request_size = 0;
        std::optional<std::size_t> request_mismatch;
    };

    struct large_send_handler_t
    {
        using message_type = google::protobuf::StringValue;
        explicit large_send_handler_t (large_payload_state_t &state) : state (state) {}

        void handle (const google::protobuf::StringValue &msg)
        {
            const auto &actual = msg.value ();
            const auto mismatch =
              large_payload_state_t::first_mismatch (*state.expected_send, actual);
            {
                std::lock_guard lock (state.mutex);
                state.send_size = actual.size ();
                state.send_mismatch = mismatch;
                state.send_received = true;
            }
            state.changed.notify_all ();
        }

        large_payload_state_t &state;
    };

    struct large_request_handler_t
    {
        using request_type = google::protobuf::BytesValue;
        using reply_type = google::protobuf::BytesValue;
        explicit large_request_handler_t (large_payload_state_t &state) : state (state) {}

        google::protobuf::BytesValue handle (const google::protobuf::BytesValue &req)
        {
            const auto &actual = req.value ();
            const auto mismatch =
              large_payload_state_t::first_mismatch (*state.expected_request, actual);
            {
                std::lock_guard lock (state.mutex);
                state.request_size = actual.size ();
                state.request_mismatch = mismatch;
                state.request_received = true;
            }
            google::protobuf::BytesValue reply;
            reply.set_value (*state.reply_payload);
            return reply;
        }

        large_payload_state_t &state;
    };

    auto make_ascii_pattern = [&] (std::uint32_t mul, unsigned shift, std::uint32_t offset) {
        auto out = std::make_shared<std::string> (payload_size, '\0');
        for (std::size_t i = 0; i < payload_size; ++i) {
            const auto mixed =
              static_cast<std::uint32_t> (((i * mul) ^ (i >> shift) ^ offset) & 0xFFu);
            (*out)[i] = static_cast<char> (0x21u + (mixed % 94u));
        }
        return out;
    };

    const auto expected_send = make_ascii_pattern (131u, 10u, 0x00u);
    const auto expected_request = make_pattern (137u, 9u, 0x33u);
    const auto expected_reply = make_pattern (197u, 8u, 0x5Au);

    for (const bool use_store : {true, false}) {
        SCOPED_TRACE (use_store ? "store-backed" : "manual");
        const std::string channel_name = use_store ? "cs-17m-store" : "cs-17m-manual";
        auto store = use_store ? std::make_shared<fw::runtime::in_memory_location_store_t> ()
                               : std::shared_ptr<fw::runtime::in_memory_location_store_t>{};
        auto state = std::make_shared<large_payload_state_t> ();
        state->expected_send = expected_send;
        state->expected_request = expected_request;
        state->reply_payload = expected_reply;

        auto srv = fw::app_t::create ();
        srv.add_zlink_framework (
          [store, state, &channel_name] (fw::zlink_framework_options_t &options) {
              if (store)
                  options.add_location_store (store);
              options.services ().add_factory<large_payload_state_t> (
                [state] (fw::service_provider_t &) { return state; },
                fw::service_lifetime_t::singleton);
              options.add_client_server_channel (channel_name)
                .server ()
                .listen ()
                .add_send_handler<large_send_handler_t, google::protobuf::StringValue> ()
                .add_request_handler<large_request_handler_t, google::protobuf::BytesValue,
                                     google::protobuf::BytesValue> ();
          });
        auto prov_srv = srv.advanced ().services ().build_provider ();
        running_app_t run_srv (srv);
        ASSERT_TRUE (run_srv.wait_ready ());
        const auto ep = prov_srv.get_required<fw::framework_runtime_t> ()
                          .listener_status (fw::listener_kind_t::client_server, channel_name)
                          .endpoint;

        auto client = fw::app_t::create ();
        client.add_zlink_framework (
          [store, &ep, &channel_name] (fw::zlink_framework_options_t &options) {
              if (store) {
                  options.add_location_store (store);
                  options.add_client_server_channel (channel_name).client ();
              } else {
                  options.add_client_server_channel (channel_name).client ().connect (ep);
              }
          });
        auto prov_cli = client.advanced ().services ().build_provider ();
        running_app_t run_cli (client);
        ASSERT_TRUE (run_cli.wait_ready ());

        auto &cs_runtime = prov_cli.get_required<fw::client_server_runtime_t> ();
        ASSERT_TRUE (wait_until ([&] {
            const auto snap = cs_runtime.snapshot (channel_name);
            return snap.is_ready && snap.ready_target_count == 1u;
        }));

        auto &channels = prov_cli.get_required<fw::channel_client_t> ();

        google::protobuf::StringValue send_msg;
        send_msg.set_value (*expected_send);
        const auto sent = channels.send (channel_name, send_msg).async ().result ();
        ASSERT_TRUE (sent) << (sent.error () ? sent.error ()->what () : "17 MiB send failed");
        {
            std::unique_lock lock (state->mutex);
            ASSERT_TRUE (state->changed.wait_for (lock, 15s, [&] { return state->send_received; }))
              << "timed out waiting for 17 MiB send handler";
            EXPECT_EQ (payload_size, state->send_size);
            EXPECT_FALSE (state->send_mismatch.has_value ())
              << "17 MiB send payload mismatch at byte " << state->send_mismatch.value_or (0);
        }

        google::protobuf::BytesValue req_msg;
        req_msg.set_value (*expected_request);
        const auto reply = channels.request (channel_name, req_msg)
                             .timeout (15s)
                             .async<google::protobuf::BytesValue> ()
                             .result ();
        ASSERT_TRUE (reply) << (reply.error () ? reply.error ()->what () : "17 MiB request failed");
        {
            std::lock_guard lock (state->mutex);
            ASSERT_TRUE (state->request_received);
            EXPECT_EQ (payload_size, state->request_size);
            EXPECT_FALSE (state->request_mismatch.has_value ())
              << "17 MiB request payload mismatch at byte " << state->request_mismatch.value_or (0);
        }
        const auto &reply_bytes = reply.value ().value ();
        EXPECT_EQ (payload_size, reply_bytes.size ());
        const auto reply_mismatch =
          large_payload_state_t::first_mismatch (*expected_reply, reply_bytes);
        EXPECT_FALSE (reply_mismatch.has_value ())
          << "17 MiB reply payload mismatch at byte " << reply_mismatch.value_or (0);
    }
}

// Spec 00-foundation/06-framework-api.ko.md §4:
// Store-backed Server applies positive max_message_size verbatim as a 64-bit byte limit
// without uint32_t truncation, saturates the 32-bit wire descriptor field at UINT32_MAX,
// and leaves Core at -1 (unlimited) when unset or 0.
TEST (ClientServerSingleDealer, StoreServerApplies64BitMaxMessageSizeWithoutTruncation)
{
    constexpr auto u32_max_u = std::numeric_limits<std::uint32_t>::max ();
    constexpr auto u32_max = static_cast<std::int64_t> (u32_max_u);

    struct case_t
    {
        const char *label;
        std::optional<std::int64_t> configured;
        std::int64_t expected_socket_bytes;
        std::uint32_t expected_descriptor_bytes;
    };

    const case_t cases[] = {
      {"unset", std::nullopt, -1, 0u},
      {"zero", 0, -1, 0u},
      {"uint32_max", u32_max, u32_max, u32_max_u},
      {"4GiB", u32_max + 1, u32_max + 1, u32_max_u},
      {"4GiB_plus_1", u32_max + 2, u32_max + 2, u32_max_u},
    };

    for (const auto &tc : cases) {
        SCOPED_TRACE (tc.label);
        const std::string channel_name = std::string ("store-max-bytes-") + tc.label;
        auto builder = fw::test::runtime_failure_builder ();
        auto cap = builder.channel (channel_name).enable_server ().bind ("tcp://127.0.0.1:0");
        if (tc.configured.has_value ())
            cap.max_message_size (zlink::byte_size_t::bytes (*tc.configured));
        auto channel_runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
        channel_runtime.bind_core_context (std::make_shared<zlink::context_t> ());
        const auto channel = channel_runtime.channel_snapshots ().front ();

        zlink::poller_t poller;
        auto registry = std::make_shared<cs::server_owner_registry_t> (
          builder.message_bus (), true, std::map<std::string, std::string>{}, nullptr);
        ASSERT_EQ (cs::server_owner_registry_t::path_t::store, registry->path_for (channel));

        cs::raw_client_server_server_options_t transport;
        transport.transport_poller = &poller;
        transport.transport_poller_slot = 1;
        transport.transport_monitor_slot = 2;
        const auto server = registry->start (channel, std::move (transport));
        ASSERT_NE (nullptr, server);

        EXPECT_EQ (tc.expected_socket_bytes,
                   server->router ().options ().max_message_size ().bytes ());
        EXPECT_EQ (tc.expected_descriptor_bytes, server->descriptor ().effective_max_message_bytes);

        registry->finish_stop (channel.name);
    }
}

} // namespace
