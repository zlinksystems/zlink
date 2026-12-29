/* SPDX-License-Identifier: Elastic-2.0 */

#include "client_server_single_dealer_test_support.hpp"
#include "runtime/channels/channel_host_service.hpp"
#include "runtime/client_server/server_owner_registry.hpp"

namespace
{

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
    client.add_zlink_framework (
      [store, unnormalized_ep_a] (fw::zlink_framework_options_t &options) {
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

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
TEST (ClientServerSingleDealer, AutomaticPublicationLifecycle)
{
    using access = cs::client_server_location_runtime_test_access_t;
    auto store = std::make_shared<fault_injectable_store_t> ();
    auto state = std::make_shared<tagged_server_state_t> ();
    std::atomic<std::shared_ptr<cs::raw_client_server_server_t>> owner;
    std::atomic_bool observed{false};
    store->removing_server = [&] {
        auto server = owner.load ();
        ASSERT_TRUE (server);
        EXPECT_TRUE (access::replies_finished (*server));
        EXPECT_TRUE (server->router ().valid ());
        observed = true;
    };
    auto app = fw::app_t::create ();
    app.add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("publication")
          .server ()
          .listen ()
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
    });
    auto services = app.advanced ().services ().build_provider ();
    running_app_t running (app);
    ASSERT_TRUE (running.wait_ready ());
    auto &runtime = dynamic_cast<cs::client_server_location_runtime_t &> (
      services.get_required<fw::client_server_runtime_t> ());
    owner.store (access::server_owner (runtime, "publication"));
    ASSERT_TRUE (owner.load ());
    EXPECT_FALSE (access::replies_finished (*owner.load ()));
    auto shutdown = app.shutdown ();
    EXPECT_TRUE (shutdown.result_for (5s).has_value ());
    running.join ();
    EXPECT_TRUE (observed.load ());
}
#endif

TEST (ClientServerSingleDealer, AutomaticChannelLifecycle)
{
    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "automatic";
    state->block_requests = true;
    auto server = fw::app_t::create ();
    server.add_zlink_framework ([state] (fw::zlink_framework_options_t &options) {
        options.add_location_store (std::make_shared<fw::runtime::in_memory_location_store_t> ());
        options.services ().add_factory<tagged_server_state_t> (
          [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("automatic")
          .server ()
          .listen ()
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
    });
    auto servers = server.advanced ().services ().build_provider ();
    running_app_t serving (server);
    ASSERT_TRUE (serving.wait_ready ());

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([] (fw::zlink_framework_options_t &options) {
        options.add_location_store (std::make_shared<fw::runtime::in_memory_location_store_t> ());
        options.add_client_server_channel ("automatic").client ();
    });
    auto clients = client.advanced ().services ().build_provider ();
    auto &repo = clients.get_required<fw::location_repository_t> ();
    auto claim = repo.claim_owner_lease ("automatic-owner", 60s).result ().value ();
    auto token = std::get<fw::owner_lease_claimed_t> (claim).token;
    fw::client_server_server_descriptor_t row;
    row.channel_name = "automatic";
    row.server_rid = zlink::routing_id_t::from ("automatic");
    row.lifecycle_generation = row.descriptor_revision = 1;
    row.endpoint = servers.get_required<fw::framework_runtime_t> ()
                     .listener_status (fw::listener_kind_t::client_server, "automatic")
                     .endpoint;
    row.weight = 100;
    row.state = fw::framework_runtime_state_t::serving;
    row.owner_id = token.owner_id;
    row.lease_generation = token.lease_generation;
    auto publish = [&] {
        return repo.update_client_server (row, fw::location_write_intent_t::new_claim)
          .result ()
          .value ()
          .status;
    };
    ASSERT_EQ (fw::location_write_status_t::stored, publish ());
    running_app_t consuming (client);
    ASSERT_TRUE (consuming.wait_ready ());
    auto &runtime = dynamic_cast<cs::client_server_location_runtime_t &> (
      clients.get_required<fw::client_server_runtime_t> ());
    auto reconcile = [&] { cs::client_server_location_runtime_test_access_t::reconcile (runtime); };
    auto remove = [&] {
        repo.remove_client_server ({row.channel_name, row.server_rid}, token).result ().value ();
        EXPECT_TRUE (repo.list_client_servers ("automatic").result ().value ().items.empty ());
        reconcile ();
    };
    ASSERT_TRUE (wait_until ([&] { return runtime.is_ready ("automatic"); }));
    remove ();
    EXPECT_TRUE (runtime.snapshot ("automatic").targets.empty ());
    ASSERT_EQ (fw::location_write_status_t::stored, publish ());
    reconcile ();
    ASSERT_TRUE (wait_until ([&] { return runtime.is_ready ("automatic"); }));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    using access = cs::client_server_location_runtime_test_access_t;
    auto dealer = access::client_owner (runtime, "automatic");
    auto &publisher = dynamic_cast<cs::client_server_location_runtime_t &> (
      servers.get_required<fw::client_server_runtime_t> ());
    auto router = access::server_owner (publisher, "automatic");
    ASSERT_TRUE (dealer);
    ASSERT_TRUE (router);
    auto registered = [&] { return dealer->connected_endpoints_task ().result ().value (); };
    router->set_descriptor_weight (0);
    ASSERT_TRUE (wait_until ([&] {
        const auto snapshot = runtime.snapshot ("automatic");
        return snapshot.targets.size () == 1 && snapshot.targets.front ().weight == 0;
    }));
    remove ();
    EXPECT_EQ (1u, registered ().size ());
    router->set_descriptor_weight (100);
    ASSERT_TRUE (wait_until ([&] {
        reconcile ();
        return registered ().empty ();
    }));
    ASSERT_EQ (fw::location_write_status_t::stored, publish ());
    reconcile ();
    ASSERT_TRUE (wait_until ([&] { return runtime.is_ready ("automatic"); }));
#endif
    auto pending = clients.get_required<fw::channel_client_t> ()
                     .request ("automatic", cs_echo_request_t{1, "hold"})
                     .timeout (5s)
                     .async<cs_echo_reply_t> ();
    state->wait_entered (3s);
    auto shutdown = server.shutdown ();
    EXPECT_TRUE (wait_until ([&] {
        const auto snapshot = runtime.snapshot ("automatic");
        return snapshot.targets.size () == 1 && snapshot.targets.front ().weight == 0;
    }));
    remove ();
    EXPECT_EQ (1u, runtime.snapshot ("automatic").targets.size ());
    state->release ();
    const auto result = pending.result_for (5s);
    EXPECT_TRUE (result && *result);
    EXPECT_TRUE (shutdown.result_for (5s).has_value ());
    serving.join ();
    EXPECT_TRUE (wait_until ([&] {
        reconcile ();
        return runtime.snapshot ("automatic").targets.empty ();
    }));
    reconcile ();
    EXPECT_TRUE (runtime.snapshot ("automatic").targets.empty ());
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    EXPECT_TRUE (registered ().empty ());
#endif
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
    ASSERT_TRUE (
      wait_until ([&] { return !cs_runtime.snapshot ("default-w100").targets.empty (); }));
    const auto snap = cs_runtime.snapshot ("default-w100");
    ASSERT_EQ (1u, snap.targets.size ());
    EXPECT_EQ (100, snap.targets.front ().weight)
      << "target weight must default to 100 until Core notifies peer_weight_changed";
}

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
    ASSERT_TRUE (wait_until (
      [&] {
          for (const auto &attempt : client.dealer ().connection_attempts_snapshot ()) {
              if (attempt.state == zlink::connection_attempt_state_t::connected)
                  return true;
          }
          return false;
      },
      5s));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    client.drop_monitor_events_for_tests ();
#else
    GTEST_SKIP () << "requires ZLINK_FRAMEWORK_TEST_CREATION_PROBE";
#endif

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
    auto make_responder = [&] (zlink::router_socket_t &router, const char *tag,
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

    ASSERT_TRUE (wait_until (
      [&] {
          const auto s = cs_runtime.snapshot ("host-reconnect");
          return s.is_ready && s.ready_target_count == 1u && s.targets.size () == 1u
                 && s.targets.front ().state == fw::peer_state_t::ready
                 && s.targets.front ().node_rid == rid2 && s.targets.front ().weight == 200;
      },
      5s))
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
    EXPECT_TRUE (
      transport::manual_matches_local_server ("tcp://localhost:7200", "tcp://127.0.0.1:7200"));
    EXPECT_TRUE (
      transport::manual_matches_local_server ("tcp://localhost:7200", "tcp://0.0.0.0:7200"));
    EXPECT_TRUE (
      transport::manual_matches_local_server ("tcp://localhost:7200", "tcp://[::]:7200"));
    EXPECT_TRUE (
      transport::manual_matches_local_server ("tcp://127.0.0.1:7200", "tcp://0.0.0.0:7200"));
    EXPECT_TRUE (
      transport::manual_matches_local_server ("tcp://127.0.0.2:7200", "tcp://0.0.0.0:7200"));
    EXPECT_TRUE (transport::manual_matches_local_server ("tcp://[::1]:7200", "tcp://[::]:7200"));
    // Numeric addresses must match the listener's IPv4/IPv6 address family:
    EXPECT_FALSE (
      transport::manual_matches_local_server ("tcp://[::1]:7200", "tcp://127.0.0.1:7200"));
    EXPECT_FALSE (
      transport::manual_matches_local_server ("tcp://[::1]:7200", "tcp://0.0.0.0:7200"));
    EXPECT_FALSE (
      transport::manual_matches_local_server ("tcp://127.0.0.1:7200", "tcp://[::1]:7200"));
    EXPECT_FALSE (
      transport::manual_matches_local_server ("tcp://127.0.0.1:7200", "tcp://[::]:7200"));
    // Concrete non-loopback server bind must NOT merge with localhost/loopback:
    EXPECT_FALSE (
      transport::manual_matches_local_server ("tcp://localhost:7200", "tcp://192.168.1.10:7200"));
    EXPECT_FALSE (
      transport::manual_matches_local_server ("tcp://127.0.0.1:7200", "tcp://192.168.1.10:7200"));
    // Different port or scheme must NOT merge:
    EXPECT_FALSE (
      transport::manual_matches_local_server ("tcp://localhost:7201", "tcp://127.0.0.1:7200"));
    EXPECT_FALSE (
      transport::manual_matches_local_server ("tls://localhost:7200", "tcp://127.0.0.1:7200"));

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
    auto &discovery = dynamic_cast<cs::client_server_location_runtime_t &> (cs_runtime);
    using access = cs::client_server_location_runtime_test_access_t;
    access::reconcile (discovery);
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
    auto &repo = prov_s.get_required<fw::location_repository_t> ();
    EXPECT_TRUE (wait_until ([&] {
        auto listed = repo.list_client_servers ("s9-lifecycle").result ().value ();
        return listed.items.size () == 1
               && listed.items.front ().state == fw::framework_runtime_state_t::draining;
    }));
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

    access::reconcile (discovery);
    EXPECT_TRUE (repo.list_client_servers ("s9-lifecycle").result ().value ().items.empty ());
    EXPECT_EQ (1u, cs_runtime.snapshot ("s9-lifecycle").targets.size ());
    EXPECT_TRUE (access::expire_recovery (discovery, "s9-lifecycle"));
    access::reconcile (discovery);
    ASSERT_TRUE (wait_until (
      [&] {
          const auto s = cs_runtime.snapshot ("s9-lifecycle");
          return s.targets.empty () && !s.is_ready;
      },
      5s))
      << "client did not disconnect endpoint after server descriptor was removed";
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
    auto bad_obs = cs_runtime.observe (
      "f4a-resilient", 8, [] (const auto &) { throw std::runtime_error ("observer boom"); });
    auto good_obs = cs_runtime.observe ("f4a-resilient", 8, [&] (const auto &) {
        healthy_count.fetch_add (1, std::memory_order_release);
    });
    ASSERT_TRUE (wait_until ([&] { return healthy_count.load () >= 1; }, 2s));

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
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
#endif

    good_obs->close ();
    bad_obs->close ();
}

// Follow-up 4 #4b (Spec 03 §3.1): Two manual endpoints pointing to the same-process Server
// (localhost + 127.0.0.1) produce ONE connection using the first-registered address; removing
// that address moves the connection to the remaining address.
TEST (ClientServerSingleDealer,
      TwoManualEndpointsToSameProcessServerUseFirstRegisteredAndFailoverOnRemoval)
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

    auto cli = cs::client_server_location_runtime_test_access_t::client_owner (cs_runtime,
                                                                               "self-two-manual");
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

    ASSERT_TRUE (wait_until (
      [&] {
          const auto eps = cli->connected_endpoints_task ().result ().value ();
          return eps == std::set<std::string>{ipv4_ep};
      },
      3s))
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
    ASSERT_TRUE (wait_until (
      [&] {
          const auto s = cs_runtime.snapshot ("f4c-notify");
          return !s.targets.empty () && s.targets.front ().weight == 42;
      },
      5s));

    // Observer MUST still receive weight == 42!
    ASSERT_TRUE (wait_until (
      [&] {
          std::lock_guard lock (obs_mutex);
          return std::find (observed_weights.begin (), observed_weights.end (), 42)
                 != observed_weights.end ();
      },
      3s))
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
    ASSERT_TRUE (wait_until (
      [&] {
          for (const auto &attempt : client.dealer ().connection_attempts_snapshot ()) {
              if (attempt.state == zlink::connection_attempt_state_t::connected)
                  return true;
          }
          return false;
      },
      5s));
    ASSERT_TRUE (wait_until (
      [&] {
          zlink::poll_event_t evs[2];
          const auto n = poller.wait (evs, 2, 10ms);
          for (std::size_t i = 0; i < n; ++i) {
              if (evs[i].slot == 2)
                  return true;
          }
          return false;
      },
      2s));

    // Disconnect endpoint BEFORE draining monitor, then drain those late monitor events.
    ASSERT_TRUE (client.disconnect_endpoint_task (ep).result ().value ());
    std::size_t drained = 0;
    ASSERT_TRUE (wait_until (
      [&] {
          drained += client.drain_monitor_events ().result ().value ();
          return drained > 0u;
      },
      2s));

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

    auto rogue_errors = std::make_shared<std::atomic_int> (0);
    auto client = fw::app_t::create ();
    client.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          options.configure_dispatch (),
          [rogue_errors] (const fw::message_dispatch_error_event_t &ev) {
              if (ev.reason == fw::dispatch_error_reason_t::invalid_frame
                  && ev.channel_name == "f4e-flood")
                  rogue_errors->fetch_add (1, std::memory_order_release);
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
    ASSERT_TRUE (wait_until (
      [&] {
          return cs_runtime.snapshot ("f4e-flood").ready_target_count == 2u
                 && cs_runtime.is_ready ("f4e-flood");
      },
      5s));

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
        auto rogue_msg =
          make_channel_record (messaging::message_kind_t::command, "f4e-flood",
                               cs_oneway_t::packet_name, R"({"seq":1,"payload":"spam"})");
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
    ASSERT_TRUE (wait_until ([&] { return rogue_errors->load () == kFlood; }, 5s))
      << "expected " << kFlood << " recorded ProtocolError events, got " << rogue_errors->load ();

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
    ASSERT_TRUE (wait_until (
      [&] {
          const auto s = cs_runtime.snapshot ("f4f-restart");
          return s.is_ready && s.targets.size () == 1u && s.targets.front ().node_rid == old_rid;
      },
      5s));

    // Stop Server 1, remove its descriptor, and publish Server 2 (NEW RID, gen=2) on the SAME
    // endpoint BEFORE Server 2 finishes binding/reconnecting!
    router1->close ();
    router1.reset ();
    ASSERT_TRUE (wait_until ([&] { return !cs_runtime.is_ready ("f4f-restart"); }, 5s));

    ASSERT_EQ (fw::location_write_status_t::stored,
               repo
                 .remove_client_server ({"f4f-restart", old_rid},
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
    ASSERT_TRUE (wait_until (
      [&] {
          const auto s = cs_runtime.snapshot ("f4f-restart");
          return s.targets.size () == 1u && s.targets.front ().node_rid == new_rid;
      },
      2s))
      << "snapshot still paired old_rid with restarted Server 2's descriptor";
}

// Follow-up 6 M1 + M2:
// Multiple threads concurrently adding and removing manual endpoints while the receive role runs
// (run_worker_turn + reconcile_task) and while the host stops and destroys the runtime must be
// free of data races (manual_endpoints / _clients accessed outside lane) and use-after-free
// (copied manual-connection hook invoked after runtime stop/destruction).
TEST (ClientServerSingleDealer, ConcurrentManualEndpointAddRemoveDuringReceiveAndHostStopIsRaceFree)
{
    for (int round = 0; round < 4; ++round) {
        auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
        auto state = std::make_shared<tagged_server_state_t> ();
        state->tag = "f6-race";
        std::optional<fw::app_t> app = fw::app_t::create ();
        app->add_zlink_framework ([store, state] (fw::zlink_framework_options_t &options) {
            options.add_location_store (store);
            options.configure_locations ().polling_interval = 10ms;
            options.services ().add_factory<tagged_server_state_t> (
              [state] (fw::service_provider_t &) { return state; },
              fw::service_lifetime_t::singleton);
            options.add_client_server_channel ("f6-race")
              .server ()
              .listen ()
              .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
            options.add_client_server_channel ("f6-race").client ();
        });
        auto prov = app->advanced ().services ().build_provider ();
        auto runtime =
          fw::detail::channel_runtime_t::from (app->advanced ().zlink ().message_bus ());
        auto &cs_runtime = prov.get_required<fw::client_server_runtime_t> ();

        auto run = std::make_unique<running_app_t> (*app);
        ASSERT_TRUE (run->wait_ready ());
        ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("f6-race"); }, 5s));

        std::atomic_bool stop_mutators{false};
        std::vector<std::thread> mutators;
        for (int t = 0; t < 3; ++t) {
            mutators.emplace_back ([&, t] {
                int iter = 0;
                while (!stop_mutators.load (std::memory_order_acquire)) {
                    const int port = 45100 + ((t * 24 + (iter % 24)) % 72);
                    const std::string ep = "tcp://127.0.0.1:" + std::to_string (port);
                    runtime.add_client_manual_connection ("f6-race", ep);
                    if ((iter & 3) == 0) {
                        const int remove_port = 45100 + ((t * 24 + ((iter + 12) % 24)) % 72);
                        runtime.remove_client_manual_connection (
                          "f6-race", "tcp://127.0.0.1:" + std::to_string (remove_port));
                    }
                    ++iter;
                }
            });
        }

        // Let mutators and the transport receive role race concurrently, then stop and destroy
        // the host while mutators are STILL invoking add/remove on channel_runtime_t.
        std::this_thread::sleep_for (80ms);
        run.reset ();
        app.reset ();
        std::this_thread::sleep_for (20ms);
        stop_mutators.store (true, std::memory_order_release);
        for (auto &t : mutators)
            t.join ();
    }
}

TEST (ClientServerSingleDealer, NumericLoopbackMonitorEndpointMapsToActiveLocalhostIntent)
{
    using fw::runtime::client_server::resolve_connected_monitor_endpoint;

    const std::set<std::string> localhost_only{"tcp://localhost:9977"};
    EXPECT_EQ ("tcp://localhost:9977",
               resolve_connected_monitor_endpoint (localhost_only, "tcp://localhost:9977"));
    EXPECT_EQ ("tcp://localhost:9977",
               resolve_connected_monitor_endpoint (localhost_only, "tcp://127.0.0.1:9977"));
    EXPECT_EQ ("tcp://localhost:9977",
               resolve_connected_monitor_endpoint (localhost_only, "tcp://[::1]:9977"));
    EXPECT_TRUE (
      resolve_connected_monitor_endpoint (localhost_only, "tcp://127.0.0.1:9978").empty ());
    EXPECT_TRUE (
      resolve_connected_monitor_endpoint (localhost_only, "tcp://10.0.0.1:9977").empty ());

    const std::set<std::string> empty_connected{};
    EXPECT_TRUE (
      resolve_connected_monitor_endpoint (empty_connected, "tcp://127.0.0.1:9977").empty ());
    EXPECT_TRUE (resolve_connected_monitor_endpoint (empty_connected, "tcp://[::1]:9977").empty ());

    const std::set<std::string> both{"tcp://127.0.0.1:9977", "tcp://localhost:9977"};
    EXPECT_EQ ("tcp://127.0.0.1:9977",
               resolve_connected_monitor_endpoint (both, "tcp://127.0.0.1:9977"));
}

// Regression for shared _transport_poller starvation (CI 50583137207):
// When an earlier channel ("poller-chan-a") arms Core send_recovery via BACKPRESSURED
// and then connects (without retrying on poller-chan-a), its DEALER socket must neither
// spin on unused POLLOUT nor starve completions of later channels ("poller-chan-b")
// registered on the same _transport_poller.
TEST (ClientServerSingleDealer,
      BackpressureRecoveryOnFirstChannelDoesNotStarveSecondChannelOnSharedPoller)
{
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    auto state_a = std::make_shared<tagged_server_state_t> ();
    state_a->tag = "PA";
    auto state_b = std::make_shared<tagged_server_state_t> ();
    state_b->tag = "PB";

    auto srv_b = fw::app_t::create ();
    srv_b.add_zlink_framework ([store, state_b] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.services ().add_factory<tagged_server_state_t> (
          [state_b] (fw::service_provider_t &) { return state_b; },
          fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("poller-chan-b")
          .server ()
          .listen ()
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
    });
    running_app_t run_b (srv_b);
    ASSERT_TRUE (run_b.wait_ready ());

    auto client = fw::app_t::create ();
    client.add_zlink_framework ([store] (fw::zlink_framework_options_t &options) {
        options.configure_locations ().polling_interval = 50ms;
        options.add_location_store (store);
        options.add_client_server_channel ("poller-chan-a").client ();
        options.add_client_server_channel ("poller-chan-b").client ();
    });
    auto prov_c = client.advanced ().services ().build_provider ();
    running_app_t run_c (client);
    ASSERT_TRUE (run_c.wait_ready ());

    auto &cs_runtime = prov_c.get_required<fw::client_server_runtime_t> ();
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("poller-chan-b"); }, 5s));

    // Park a request on poller-chan-a before any server exists (arms Core send_recovery_pending),
    // and let it expire via Framework deadline so no retry clears send_recovery on poller-chan-a.
    auto &channels = prov_c.get_required<fw::channel_client_t> ();
    const auto expired = channels.request ("poller-chan-a", cs_echo_request_t{1, "no-srv"})
                           .timeout (80ms)
                           .async<cs_echo_reply_t> ()
                           .result_for (2s);
    ASSERT_TRUE (expired.has_value ());
    ASSERT_FALSE (*expired);
    EXPECT_EQ (fw::framework_error_kind_t::deadline_exceeded, expired->error_kind ());

    // Now start srv_a so poller-chan-a connects and flips send_recovery_ready = true.
    auto srv_a = fw::app_t::create ();
    srv_a.add_zlink_framework ([store, state_a] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.services ().add_factory<tagged_server_state_t> (
          [state_a] (fw::service_provider_t &) { return state_a; },
          fw::service_lifetime_t::singleton);
        options.add_client_server_channel ("poller-chan-a")
          .server ()
          .listen ()
          .add_request_handler<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> ();
    });
    running_app_t run_a (srv_a);
    ASSERT_TRUE (run_a.wait_ready ());
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready ("poller-chan-a"); }, 5s));

    // Request on poller-chan-b (registered AFTER poller-chan-a on _transport_poller) must
    // complete promptly instead of hanging past its timeout due to poller starvation.
    const auto rb = channels.request ("poller-chan-b", cs_echo_request_t{2, "b-after-a-recovery"})
                      .timeout (1s)
                      .async<cs_echo_reply_t> ()
                      .result_for (2s);
    ASSERT_TRUE (rb.has_value ())
      << "poller-chan-b request hung (starved by poller-chan-a on shared _transport_poller)";
    ASSERT_TRUE (*rb) << (rb->error () ? rb->error ()->what () : "poller-chan-b failed");
    EXPECT_EQ ("PB", rb->value ().server_tag);
}

// Regression for 850df1396b: a same-process Server that starts AFTER client_server_location_runtime
// completes its initial reconcile() must still be connected immediately via
// server_owner_registry_t::bind_started_listener -> request_reconcile() -> reconcile_channel_task()
// and become Ready well before the default 1s polling interval.
TEST (ClientServerSingleDealer,
      LateSameProcessServerStartedAfterInitialReconcileConnectsAndBecomesReady)
{
    const std::string channel = "late-local-srv";
    auto context = std::make_shared<zlink::context_t> ();
    auto failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ();
    auto listeners = std::make_shared<fw::runtime::listener_status_registry_t> ();

    auto builder = fw::test::runtime_failure_builder ();
    auto ch = builder.channel (channel);
    ch.enable_client ();
    ch.enable_server ().bind ("tcp://127.0.0.1:0");
    auto channel_runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
    channel_runtime.bind_core_context (context);

    fw::serializer_registry_t serializers;
    serializers.add<cs_echo_request_t> (
      [] (const cs_echo_request_t &req) {
          nlohmann::json j{{"seq", req.seq}, {"payload", req.payload}};
          return fw::encoded_payload_t::from_string (j.dump ());
      },
      [] (const fw::encoded_payload_t &payload) { return parse_echo_request (payload.bytes ()); },
      "application/json");
    serializers.add<cs_echo_reply_t> (
      [] (const cs_echo_reply_t &rep) {
          nlohmann::json j{
            {"seq", rep.seq}, {"server_tag", rep.server_tag}, {"payload_size", rep.payload_size}};
          return fw::encoded_payload_t::from_string (j.dump ());
      },
      [] (const fw::encoded_payload_t &payload) {
          const auto j = nlohmann::json::parse (payload.to_string ());
          return cs_echo_reply_t{j.value ("seq", 0), j.value ("server_tag", std::string{}),
                                 j.value ("payload_size", std::size_t{0})};
      },
      "application/json");
    channel_runtime.bind_serializers (serializers);

    auto state = std::make_shared<tagged_server_state_t> ();
    state->tag = "LATE-LOCAL";
    fw::service_collection_t services;
    services.add_factory<tagged_server_state_t> (
      [state] (fw::service_provider_t &) { return state; }, fw::service_lifetime_t::singleton);
    auto provider = services.build_provider ();

    fw::handler_registry_t handlers;
    handlers.on_request<tagged_request_handler_t, cs_echo_request_t, cs_echo_reply_t> (
      channel, "late-local-echo", &tagged_request_handler_t::handle,
      {.packet_name = cs_echo_request_t::packet_name});

    auto server_owners = std::make_shared<cs::server_owner_registry_t> (
      builder.message_bus (), false, std::map<std::string, std::string>{}, listeners);

    // Start the Client runtime FIRST with no same-process Server listening yet.
    cs::client_server_location_runtime_t cs_runtime (
      builder.message_bus (), channel_runtime.channel_snapshots (), nullptr, nullptr, nullptr,
      provider, serializers, handlers, [] { return fw::framework_runtime_state_t::serving; }, {},
      listeners, {}, server_owners);
    cs_runtime.start ();

    struct runtime_stop_guard_t
    {
        cs::client_server_location_runtime_t &runtime;
        ~runtime_stop_guard_t () { runtime.stop (); }
    } stop_client{cs_runtime};

    // Initial reconcile() has already completed with no Server -> not ready, 0 targets.
    std::this_thread::sleep_for (50ms);
    EXPECT_FALSE (cs_runtime.is_ready (channel));
    EXPECT_TRUE (cs_runtime.snapshot (channel).targets.empty ());

    // Start the same-process Server LATER (after initial reconcile and while receive() sleeps
    // on the default 1s polling interval).
    fw::runtime::channel_host_service_t server_host (failures, builder.message_bus (),
                                                     channel_runtime.channel_snapshots (), handlers,
                                                     serializers, {}, {}, listeners, server_owners);
    server_host.start (provider).result ().value ();

    struct server_stop_guard_t
    {
        fw::runtime::channel_host_service_t &host;
        ~server_stop_guard_t ()
        {
            host.request_stop ();
            host.stop ();
        }
    } stop_server{server_host};

    // _started_listener -> request_reconcile() -> reconcile_channel_task() must connect
    // well before the 1s default polling interval.
    ASSERT_TRUE (wait_until ([&] { return cs_runtime.is_ready (channel); }, 500ms))
      << "Client did not connect to late-started same-process Server within 500ms";
    const auto snap = cs_runtime.snapshot (channel);
    EXPECT_EQ (1u, snap.targets.size ());
    EXPECT_EQ (1u, snap.ready_target_count);

    fw::channel_client_t client (builder.message_bus ());
    const auto res = client.request (channel, cs_echo_request_t{7, "late-ping"})
                       .timeout (2s)
                       .async<cs_echo_reply_t> ()
                       .result_for (3s);
    ASSERT_TRUE (res.has_value ());
    ASSERT_TRUE (*res) << (res->error () ? res->error ()->what () : "late-local request failed");
    EXPECT_EQ ("LATE-LOCAL", res->value ().server_tag);
    EXPECT_EQ (7, res->value ().seq);
}

} // namespace
