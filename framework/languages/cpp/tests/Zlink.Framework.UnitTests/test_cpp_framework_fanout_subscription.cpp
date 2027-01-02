/* SPDX-License-Identifier: Elastic-2.0 */
#include <zlink/json.hpp>
#include "../support/host_lifecycle_wait.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/scope_exit.hpp"
#include "../support/telemetry_observation.hpp"

#include <zlink/framework.hpp>
#include <zlink.hpp>

#include "runtime/channels/channel_runtime.hpp"
#include "runtime/fanout/publish_test_probe.hpp"
#include "runtime/channels/channel_host_service.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/utils/available_processor_count.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/fanout/fanout_location_runtime.hpp"
#include "runtime/fanout/fanout_subscription.hpp"
#include "runtime/fanout/raw_fanout_owner.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "../support/fanout_location_runtime_test_access.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <atomic>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace
{

using namespace std::chrono_literals;
namespace fanout = zlink::framework::runtime::fanout;
namespace mesh = zlink::framework::runtime::mesh;
namespace protocol = zlink::framework::runtime::protocol;

struct gate_event_t
{
    static constexpr const char *packet_name = "fanout.gate.event";
    int value{};
};

}

template <> struct zlink::json::dto_traits<gate_event_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &gate_event_t::value)};
};

namespace
{

struct gate_state_t
{
    zlink::framework::task_completion_source_t<void> first_terminal;
    std::promise<void> first_started;
    std::promise<void> other_started;
    std::atomic_int first_count{0};
    std::atomic_int first_completed{0};
    std::atomic_int cancelled_waits{0};
    std::atomic_int other_count{0};
    std::atomic_int later_started{0};
    std::promise<void> later_completed;
    std::mutex mutex;
    std::vector<int> starts;
    std::vector<int> completions;
    std::atomic_int scopes_created{0};
    std::atomic_int scopes_destroyed{0};
    std::atomic_int scopes_live{0};
    std::atomic_int failures{0};
    bool fail_first = false;
    std::atomic_bool hold_destructor{false};
    std::promise<void> destructor_entered;
    std::promise<void> destructor_release;
    std::shared_future<void> destructor_released = destructor_release.get_future ().share ();
    std::chrono::steady_clock::time_point destructor_deadline;
    std::atomic_bool destructor_timed_out{false};
};

std::shared_ptr<gate_state_t> gate_state;

struct gate_scope_t
{
    std::shared_ptr<gate_state_t> state = gate_state;
    gate_scope_t ()
    {
        ++state->scopes_created;
        ++state->scopes_live;
    }
    ~gate_scope_t ()
    {
        if (state->hold_destructor.load (std::memory_order_acquire)) {
            state->destructor_entered.set_value ();
            state->destructor_timed_out =
              state->destructor_released.wait_until (state->destructor_deadline)
              != std::future_status::ready;
        }
        ++state->scopes_destroyed;
        --state->scopes_live;
    }
    int marker = 73;
};

class gate_handler_t
{
  public:
    using event_type = gate_event_t;
    explicit gate_handler_t (gate_scope_t &scope) : _scope (scope) {}

    zlink::framework::task_t<void>
    handle (const gate_event_t &event, const zlink::framework::publish_message_context_t &context)
    {
        if (event.value == 1) {
            if (gate_state->first_count.fetch_add (1, std::memory_order_acq_rel) == 0) {
                {
                    std::lock_guard lock (gate_state->mutex);
                    gate_state->starts.push_back (event.value);
                }
                gate_state->first_started.set_value ();
                try {
                    co_await gate_state->first_terminal.task ();
                }
                catch (const zlink::framework::framework_exception_t &error) {
                    if (error.kind () == zlink::framework::framework_error_kind_t::shutting_down)
                        ++gate_state->cancelled_waits;
                    throw;
                }
                EXPECT_EQ (event.value, 1);
                EXPECT_EQ (context.channel_name, "gate-a");
                EXPECT_EQ (_scope.marker, 73);
                {
                    std::lock_guard lock (gate_state->mutex);
                    gate_state->completions.push_back (event.value);
                }
                gate_state->first_completed.fetch_add (1, std::memory_order_acq_rel);
                if (gate_state->fail_first)
                    throw zlink::framework::framework_exception_t (
                      zlink::framework::framework_error_kind_t::internal_failure,
                      "fanout first terminal failed");
                co_return;
            }
        }
        if (event.value == 2) {
            {
                std::lock_guard lock (gate_state->mutex);
                gate_state->starts.push_back (event.value);
                gate_state->completions.push_back (event.value);
            }
            gate_state->later_started.fetch_add (1, std::memory_order_acq_rel);
            gate_state->later_completed.set_value ();
        }
        if (event.value == 3
            && gate_state->other_count.fetch_add (1, std::memory_order_acq_rel) == 0)
            gate_state->other_started.set_value ();
        co_return;
    }

  private:
    gate_scope_t &_scope;
};

class gate_publish_client_t final
{
  public:
    explicit gate_publish_client_t (zlink::framework::app_t &app) : _app (&app) {}

    // An application record proves the subscription before the first beacon. The handler
    // records nothing for value 0.
    void prepare (zlink::framework::service_provider_t &services)
    {
        auto publisher = _app->advanced ().zlink ().publisher ();
        wait_until_ready (services, [&] (const char *channel) {
            publisher.publish (channel, "gate", gate_event_t{0}).async ().result ().value ();
        });
    }

    // Only the beacon that the host sends every 5 s can make the subscription ready here.
    void prepare_from_beacon (zlink::framework::service_provider_t &services)
    {
        wait_until_ready (services, [] (const char *) {});
    }

    zlink::framework::task_t<void> start ()
    {
        auto publisher = _app->advanced ().zlink ().publisher ();
        auto first = gate_state->first_started.get_future ();
        auto other = gate_state->other_started.get_future ();
        auto later = gate_state->later_completed.get_future ();
        try {
            co_await publisher.publish ("gate-a", "gate", gate_event_t{1}).async ();
            first_submitted = true;
        }
        catch (const zlink::framework::framework_exception_t &error) {
            last_error = error.what ();
        }
        // Preserve the previous 80 * 25 ms receive budget without republishing.
        first_received = first.wait_for (2s) == std::future_status::ready;
        if (first_received) {
            try {
                co_await publisher.publish ("gate-a", "gate", gate_event_t{2}).async ();
                later_submitted = true;
            }
            catch (const zlink::framework::framework_exception_t &error) {
                last_error = error.what ();
            }
            if (later_submitted) {
                later_received = later.wait_for (2s) == std::future_status::ready;
                try {
                    co_await publisher.publish ("gate-b", "gate", gate_event_t{3}).async ();
                    other_submitted = true;
                }
                catch (const zlink::framework::framework_exception_t &error) {
                    last_error = error.what ();
                }
                other_completed =
                  other_submitted && other.wait_for (2s) == std::future_status::ready;
                if (other_completed) {
                    const auto deadline = std::chrono::steady_clock::now () + 2s;
                    while (gate_state->scopes_live.load () != 1
                           && std::chrono::steady_clock::now () < deadline)
                        std::this_thread::sleep_for (1ms);
                    later_before_release =
                      gate_state->later_started.load (std::memory_order_acquire);
                }
            }
        }
        co_return;
    }

    bool first_submitted = false;
    bool first_received = false;
    bool later_submitted = false;
    bool later_received = false;
    bool other_submitted = false;
    bool other_completed = false;
    int later_before_release = -1;
    bool later_completed = false;
    bool terminal_completed_once = false;
    bool terminal_repeated = false;
    std::string last_error;

  private:
    template <typename probe_t>
    static void wait_until_ready (zlink::framework::service_provider_t &services, probe_t probe)
    {
        auto &runtime = services.get_required<zlink::framework::fanout_runtime_t> ();
        for (const auto *channel : {"gate-a", "gate-b"}) {
            auto ready = std::make_shared<zlink::framework::task_completion_source_t<void>> ();
            auto observation = runtime.observe (channel, 1, [ready] (const auto &event) {
                if (event.status.is_ready)
                    ready->complete (zlink::framework::result_t<void>::success ());
            });
            // CTest owns the fixture deadline; observe readiness without another timer.
            while (!ready->task ().result_for (10ms))
                probe (channel);
            observation->close ();
        }
    }

    zlink::framework::app_t *_app;
};

void configure_gate_app (
  zlink::framework::app_t &app,
  const std::shared_ptr<zlink::framework::runtime::in_memory_location_store_t> &store,
  bool blocked_publisher = false)
{
    app.add_zlink_framework ([&] (zlink::framework::zlink_framework_options_t &options) {
        options.add_location_store (store);
        if (blocked_publisher) {
            options.add_fanout_channel ("blocked")
              .set_routing_id (zlink::routing_id_t::from ("blocked-publisher"))
              .enable_publisher ("tcp://127.0.0.1:0")
              .set_no_drop ()
              .set_send_timeout (8s);
        }
        options.services ().add_scoped<gate_scope_t> ();
        zlink::framework::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
          options.configure_dispatch (), [state = gate_state] (const auto &event) {
              if (event.channel_name == "gate-a")
                  ++state->failures;
          });
        options.handlers ().group ("gate").add_publish<gate_handler_t> ();
        options.add_fanout_channel ("gate-a")
          .set_routing_id (zlink::routing_id_t::from ("gate-a-publisher"))
          .enable_publisher ("tcp://127.0.0.1:0")
          .enable_subscriber ()
          .use_handler_group ("gate");
        options.add_fanout_channel ("gate-b")
          .set_routing_id (zlink::routing_id_t::from ("gate-b-publisher"))
          .enable_publisher ("tcp://127.0.0.1:0")
          .enable_subscriber ()
          .use_handler_group ("gate");
    });
}

std::vector<std::uint8_t> bytes (std::string value)
{
    return {value.begin (), value.end ()};
}

std::vector<std::string> configured_subscription_topics (std::vector<std::string> topics)
{
    auto options = std::make_shared<zlink::framework::detail::framework_options_state_t> ();
    auto handler_groups =
      std::make_shared<zlink::framework::detail::handler_group_options_state_t> ();
    zlink::framework::fanout_channel_builder_t channel ("events", options, handler_groups);
    channel.enable_subscriber ();
    for (auto &topic : topics) {
        channel.subscribe (std::move (topic));
    }

    zlink::framework::zlink_builder_t zlink = zlink::framework::test::runtime_failure_builder ();
    options->keyed_zlink_actions.at ("fanout_channel:events") (zlink);
    const auto channels =
      zlink::framework::detail::channel_runtime_t::from (zlink.message_bus ()).channel_snapshots ();
    EXPECT_EQ (channels.size (), 1u);
    if (channels.size () != 1) {
        return {};
    }
    return channels.front ().subscriber.subscription_topics;
}

bool rejects_as_call_argument (const std::function<void ()> &call)
{
    try {
        call ();
    }
    catch (const zlink::framework::framework_exception_t &error) {
        return error.kind () == zlink::framework::framework_error_kind_t::protocol_error;
    }
    return false;
}

void wait_for_beacon (fanout::raw_fanout_publisher_t &publisher,
                      fanout::raw_fanout_subscriber_t &subscriber,
                      const std::vector<std::uint8_t> &publisher_id,
                      std::chrono::steady_clock::time_point receive_now)
{
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    std::size_t beacon_tick = 1;
    while (!subscriber.ready (publisher_id) && std::chrono::steady_clock::now () < deadline) {
        (void) publisher.tick (receive_now
                               + fanout::fanout_beacon_interval * static_cast<int> (beacon_tick++));
        (void) subscriber.try_receive (receive_now);
        if (!subscriber.ready (publisher_id)) {
            std::this_thread::sleep_for (2ms);
        }
    }
    ASSERT_TRUE (subscriber.ready (publisher_id));
}

void publish (fanout::raw_fanout_publisher_t &publisher, const std::string &topic)
{
    publisher.publish ("events", topic, {"FanoutEvent", "application/json", bytes (topic)})
      .result ()
      .value ();
}

// Reads everything the publisher has sent: its marker comes after all its beacons.
void read_all (fanout::raw_fanout_publisher_t &publisher,
               fanout::raw_fanout_subscriber_t &subscriber,
               std::chrono::steady_clock::time_point receive_now)
{
    publish (publisher, "order");
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    auto status = fanout::fanout_receive_status_t::no_data;
    while (status != fanout::fanout_receive_status_t::application
           && std::chrono::steady_clock::now () < deadline)
        status = subscriber.try_receive (receive_now).first;
    ASSERT_EQ (fanout::fanout_receive_status_t::application, status);
}

} // namespace

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
TEST (CppFrameworkFanoutSubscription, BusyPublisherRetriesMissedBeaconPromptly)
{
    namespace fw = zlink::framework;
    fanout::raw_fanout_publisher_t publisher (
      "tcp://127.0.0.1:0", {}, false, std::nullopt,
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
    publisher.start ();
    const auto due = publisher.next_activity ();
    std::promise<void> entered, release;
    auto sending = std::async (std::launch::async, [&] {
        fw::detail::before_native_publish = [&] {
            entered.set_value ();
            release.get_future ().wait ();
        };
        fw::test::scope_exit_t reset ([] { fw::detail::before_native_publish = {}; });
        publish (publisher, "order");
    });
    {
        fw::test::scope_exit_t unblock ([&] { release.set_value (); });
        ASSERT_EQ (entered.get_future ().wait_for (2s), std::future_status::ready);
        EXPECT_FALSE (publisher.tick (due));
        EXPECT_LE (publisher.next_activity (), std::chrono::steady_clock::now () + 100ms);
    }
    sending.get ();
    EXPECT_TRUE (publisher.tick (due + 100ms));
    EXPECT_GT (publisher.next_activity (), due + 100ms);
}
#endif

TEST (CppFrameworkFanoutSubscription, NoApplicationSubscriptionReceivesDifferentTopics)
{
    fanout::raw_fanout_publisher_t publisher (
      "tcp://127.0.0.1:0", {}, false, std::nullopt,
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
    publisher.start ();
    const auto publisher_id = bytes ("publisher-default");
    fanout::raw_fanout_subscriber_t subscriber (
      nullptr, configured_subscription_topics ({}),
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
    ASSERT_TRUE (subscriber.connect_manual (publisher_id, publisher.endpoint ()));
    const auto receive_now = std::chrono::steady_clock::now ();
    wait_for_beacon (publisher, subscriber, publisher_id, receive_now);

    std::set<std::string> received_topics;
    for (std::size_t attempt = 0; attempt < 100 && received_topics.size () != 2; ++attempt) {
        publish (publisher, "order.created");
        publish (publisher, "payment");
        for (std::size_t receive = 0; receive < 2; ++receive) {
            const auto [status, record] = subscriber.try_receive (receive_now);
            if (status == fanout::fanout_receive_status_t::application) {
                ASSERT_TRUE (record);
                received_topics.insert (record->topic);
            }
        }
        if (received_topics.size () != 2) {
            std::this_thread::sleep_for (2ms);
        }
    }

    EXPECT_EQ (received_topics, (std::set<std::string>{"order.created", "payment"}));
}

TEST (CppFrameworkFanoutSubscription, PrefixSubscriptionReceivesMatchingTopicAndRejectsOtherTopic)
{
    fanout::raw_fanout_publisher_t publisher (
      "tcp://127.0.0.1:0", {}, false, std::nullopt,
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
    publisher.start ();
    const auto publisher_id = bytes ("publisher-prefix");
    fanout::raw_fanout_subscriber_t subscriber (
      nullptr, configured_subscription_topics ({"order"}),
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
    ASSERT_TRUE (subscriber.connect_manual (publisher_id, publisher.endpoint ()));
    const auto receive_now = std::chrono::steady_clock::now ();
    wait_for_beacon (publisher, subscriber, publisher_id, receive_now);

    std::optional<std::string> received_topic;
    for (std::size_t attempt = 0; attempt < 100 && !received_topic; ++attempt) {
        publish (publisher, "payment");
        publish (publisher, "order.created");
        const auto [status, record] = subscriber.try_receive (receive_now);
        if (status == fanout::fanout_receive_status_t::application) {
            ASSERT_TRUE (record);
            received_topic = record->topic;
        } else {
            std::this_thread::sleep_for (2ms);
        }
    }

    ASSERT_TRUE (received_topic);
    EXPECT_EQ (*received_topic, "order.created");
}

TEST (CppFrameworkFanoutSubscription, RestrictedAutomaticSubscriberStaysReadyFromBeacon)
{
    fanout::raw_fanout_publisher_t publisher (
      "tcp://127.0.0.1:0", {}, false, std::nullopt,
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
    publisher.start ();
    const auto publisher_id = bytes ("publisher-liveness");
    fanout::raw_fanout_subscriber_t subscriber (
      nullptr, configured_subscription_topics ({"order"}),
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ());
    subscriber.reconcile_automatic ({fanout::fanout_publisher_intent_t{
      publisher_id, 1, publisher.endpoint (), mesh::service_node_state_t::serving}});
    const auto receive_now = std::chrono::steady_clock::now ();

    wait_for_beacon (publisher, subscriber, publisher_id, receive_now);
    EXPECT_TRUE (subscriber.tick (receive_now + fanout::fanout_receive_deadline - 1ms).empty ());
    EXPECT_TRUE (subscriber.ready (publisher_id));
}

TEST (CppFrameworkFanoutSubscription, ReservedPrefixIsRejectedByPublishAndSubscribe)
{
    const auto reserved = fanout::raw_fanout_publisher_t::reserved_topic ();
    const auto extended = reserved + std::string (1, '\0');
    const auto shorter = reserved.substr (0, reserved.size () - 1);
    auto different = reserved;
    different.back () = static_cast<char> (0x32);

    auto options = std::make_shared<zlink::framework::detail::framework_options_state_t> ();
    auto handler_groups =
      std::make_shared<zlink::framework::detail::handler_group_options_state_t> ();
    zlink::framework::fanout_channel_builder_t channel ("events", options, handler_groups);
    EXPECT_TRUE (rejects_as_call_argument ([&] { channel.subscribe (reserved); }));
    EXPECT_TRUE (rejects_as_call_argument ([&] { channel.subscribe (extended); }));
    EXPECT_FALSE (rejects_as_call_argument ([&] { channel.subscribe (shorter); }));
    EXPECT_FALSE (rejects_as_call_argument ([&] { channel.subscribe (different); }));
    ASSERT_TRUE (options->fanout_subscription_topics.contains ("events"));
    EXPECT_EQ (options->fanout_subscription_topics.at ("events").size (), 2u);

    zlink::framework::zlink_builder_t zlink = zlink::framework::test::runtime_failure_builder ();
    auto publisher = zlink.publisher ();
    EXPECT_TRUE (rejects_as_call_argument (
      [&] { (void) publisher.publish ("events", reserved, std::string ("value")); }));
    EXPECT_TRUE (rejects_as_call_argument (
      [&] { (void) publisher.publish ("events", extended, std::string ("value")); }));
    EXPECT_FALSE (rejects_as_call_argument (
      [&] { (void) publisher.publish ("events", shorter, std::string ("value")); }));
    EXPECT_FALSE (rejects_as_call_argument (
      [&] { (void) publisher.publish ("events", different, std::string ("value")); }));
}

TEST (CppFrameworkFanoutSubscription, DuplicateSubscriptionHasSameEffectiveTransportSet)
{
    const auto once = configured_subscription_topics ({"order"});
    const auto twice = configured_subscription_topics ({"order", "order"});

    EXPECT_EQ (once, twice);
    EXPECT_EQ (fanout::fanout_subscription_topics (once),
               fanout::fanout_subscription_topics (twice));
    EXPECT_EQ (fanout::fanout_subscription_topics (twice).size (), 2u);
}

class startup_stop_service_t final : public zlink::framework::hosted_service_t
{
  public:
    explicit startup_stop_service_t (zlink::framework::app_t &app) : _app (app) {}

    zlink::framework::task_t<void> start (zlink::framework::service_provider_t &) override
    {
        started = true;
        _app.request_stop ();
        co_return;
    }

    void stop () noexcept override {}

    bool started = false;

  private:
    zlink::framework::app_t &_app;
};

TEST (CppFrameworkFanoutSubscription, StartupBindsBeforeFirstPublish)
{
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.add_fanout_channel ("startup-events").enable_publisher ("tcp://127.0.0.1:0");
    });
    int exit_code = -1;
    std::jthread host ([&] (std::stop_token stop) {
        std::stop_callback request_stop (stop, [&] { app.request_stop (); });
        exit_code = app.run (0, nullptr);
    });
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (10ms);
    ASSERT_TRUE (app.is_ready ());

    auto provider = app.advanced ().services ().build_provider ();
    const auto listener =
      provider.get_required<zlink::framework::framework_runtime_t> ().listener_status (
        zlink::framework::listener_kind_t::fanout, "startup-events");
    zlink::context_t context;
    zlink::sub_socket_t subscriber (context);
    subscriber.options ().linger (0ms);
    auto monitor = subscriber.monitor_open (zlink::monitor_event::connection_ready);
    zlink::poller_t poller;
    poller.add (monitor, zlink::poll_event_flag_t::pollin, 1);
    subscriber.set_subscription ("startup");
    subscriber.connect (listener.endpoint);
    zlink::poll_event_t event;
    EXPECT_EQ (poller.wait (&event, 1, 2s), 1);
    const auto notification = monitor.recv (zlink::recv_flags_t::dontwait);
    EXPECT_TRUE (notification && notification->event == zlink::monitor_event::connection_ready);
    host.request_stop ();
    host.join ();
    EXPECT_EQ (exit_code, 0);
    provider.close ();
}

TEST (CppFrameworkFanoutSubscription, BindFailureFailsStartupBeforeApplicationService)
{
    zlink::context_t context;
    zlink::xpub_socket_t occupied (context);
    occupied.options ().linger (0ms);
    occupied.bind ("tcp://127.0.0.1:0");
    const auto endpoint = occupied.options ().last_endpoint ();
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([&] (zlink::framework::zlink_framework_options_t &options) {
        options.add_fanout_channel ("startup-events").enable_publisher (endpoint);
    });
    auto service = std::make_unique<startup_stop_service_t> (app);
    const auto *application_service = service.get ();
    app.add_hosted_service (std::move (service));
    EXPECT_NE (app.run (0, nullptr), 0);
    EXPECT_FALSE (application_service->started);
    EXPECT_EQ (app.runtime_state (), zlink::framework::framework_runtime_state_t::error);
}

TEST (CppFrameworkFanoutSubscription, PublishDoesNotBindOutsideStartup)
{
    auto app = zlink::framework::app_t::create ();
    app.add_zlink_framework ([] (zlink::framework::zlink_framework_options_t &options) {
        options.handlers ().group ("startup").add_publish<gate_handler_t> ();
        options.add_fanout_channel ("startup-events").enable_publisher ("tcp://127.0.0.1:0");
    });
    const auto result = app.advanced ()
                          .zlink ()
                          .publisher ()
                          .publish ("startup-events", "startup", gate_event_t{1})
                          .async ()
                          .result ();
    ASSERT_FALSE (result.has_value ());
    EXPECT_EQ (result.error_kind (), zlink::framework::framework_error_kind_t::invalid_operation);
    auto provider = app.advanced ().services ().build_provider ();
    EXPECT_THROW (provider.get_required<zlink::framework::framework_runtime_t> ().listener_status (
                    zlink::framework::listener_kind_t::fanout, "startup-events"),
                  zlink::framework::framework_exception_t);
    provider.close ();
}

TEST (CppFrameworkFanoutSubscription, AsyncHandlersStartInFifoAndOwnTheirTerminals)
{
    for (bool fail_first : {false, true}) {
        gate_state = std::make_shared<gate_state_t> ();
        gate_state->fail_first = fail_first;
        auto app = zlink::framework::app_t::create ();
        auto store = std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
        configure_gate_app (app, store);
        auto client = std::make_unique<gate_publish_client_t> (app);

        int exit_code = -1;
        std::jthread host ([&] (std::stop_token stop) {
            std::stop_callback request_stop (stop, [&] { app.request_stop (); });
            exit_code = app.run (0, nullptr);
        });
        const auto ready_deadline = std::chrono::steady_clock::now () + 2s;
        while (!app.is_ready () && std::chrono::steady_clock::now () < ready_deadline)
            std::this_thread::sleep_for (1ms);
        ASSERT_TRUE (app.is_ready ());
        auto provider = app.advanced ().services ().build_provider ();
        client->prepare (provider);
        const auto observed = client->start ().result_for (5s);
        EXPECT_TRUE (observed && *observed);
        {
            std::lock_guard lock (gate_state->mutex);
            EXPECT_EQ (gate_state->starts, (std::vector<int>{1, 2}));
            EXPECT_EQ (gate_state->completions, (std::vector<int>{2}));
        }
        EXPECT_EQ (gate_state->first_completed.load (), 0);
        EXPECT_EQ (gate_state->scopes_live.load (), 1);
        auto shutdown = app.shutdown ();
        EXPECT_FALSE (shutdown.result_for (20ms));
        const auto state = gate_state;
        state->destructor_deadline = std::chrono::steady_clock::now () + 5s;
        auto destructor_entered = state->destructor_entered.get_future ();
        state->hold_destructor.store (true, std::memory_order_release);
        struct completion_results_t
        {
            bool once = false;
            bool repeated = false;
        };
        auto completed = std::make_shared<completion_results_t> ();
        std::jthread completion ([state, completed] {
            completed->once =
              state->first_terminal.complete (zlink::framework::result_t<void>::success ());
            completed->repeated =
              state->first_terminal.complete (zlink::framework::result_t<void>::success ());
        });
        const auto release_destructor = [state] (gate_state_t *) {
            state->destructor_release.set_value ();
        };
        std::unique_ptr<gate_state_t, decltype (release_destructor)> release_guard (
          state.get (), release_destructor);
        const bool entered =
          destructor_entered.wait_until (state->destructor_deadline) == std::future_status::ready;
        EXPECT_TRUE (entered);
        if (entered) {
            zlink::framework::test::acknowledge_delivery (state->destructor_deadline);
            EXPECT_EQ (state->failures.load (), fail_first ? 1 : 0);
        }
        release_guard.reset ();
        completion.join ();
        client->terminal_completed_once = completed->once;
        client->terminal_repeated = completed->repeated;
        EXPECT_FALSE (state->destructor_timed_out.load ());
        EXPECT_TRUE (shutdown.result_for (5s));
        host.request_stop ();
        host.join ();
        EXPECT_EQ (exit_code, 0);
        client->later_completed = gate_state->later_started.load () == 1;
        {
            std::lock_guard lock (gate_state->mutex);
            EXPECT_EQ (gate_state->completions, (std::vector<int>{2, 1}));
        }
        EXPECT_EQ (gate_state->scopes_live.load (), 0);
        EXPECT_EQ (gate_state->scopes_created.load (), gate_state->scopes_destroyed.load ());
        EXPECT_TRUE (client->first_submitted);
        EXPECT_TRUE (client->first_received);
        EXPECT_TRUE (client->last_error.empty ()) << client->last_error;
        EXPECT_TRUE (client->later_submitted);
        EXPECT_TRUE (client->later_received);
        EXPECT_TRUE (client->other_submitted);
        EXPECT_TRUE (client->other_completed);
        EXPECT_EQ (client->later_before_release, 1);
        EXPECT_TRUE (client->later_completed);
        EXPECT_TRUE (client->terminal_completed_once);
        EXPECT_FALSE (client->terminal_repeated);
        EXPECT_EQ (gate_state->first_completed.load (std::memory_order_acquire), 1);
    }
}


TEST (CppFrameworkFanoutSubscription, ForcedShutdownCancelsOwnedCompletionWait)
{
    gate_state = std::make_shared<gate_state_t> ();
    auto app = zlink::framework::app_t::create ();
    auto store = std::make_shared<zlink::framework::runtime::in_memory_location_store_t> ();
    configure_gate_app (app, store);
    auto service = std::make_unique<gate_publish_client_t> (app);
    int exit_code = -1;
    std::promise<void> run_exited;
    auto exited = run_exited.get_future ();
    std::jthread host ([&] (std::stop_token stop) {
        std::stop_callback request_stop (stop, [&] { app.request_stop (); });
        exit_code = app.run (0, nullptr);
        run_exited.set_value ();
    });
    const auto ready_deadline = std::chrono::steady_clock::now () + 2s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < ready_deadline)
        std::this_thread::sleep_for (1ms);
    ASSERT_TRUE (app.is_ready ());
    auto provider = app.advanced ().services ().build_provider ();
    service->prepare_from_beacon (provider);
    const auto observed = service->start ().result_for (5s);
    EXPECT_TRUE (observed && *observed);
    EXPECT_EQ (gate_state->scopes_live.load (), 1);
    auto shutdown = app.shutdown (100ms);
    EXPECT_FALSE (shutdown.result_for (20ms));
    const auto terminal = shutdown.result_for (5s);
    EXPECT_TRUE (terminal.has_value ());
    if (terminal && *terminal) {
        EXPECT_EQ (terminal->value ().outcome,
                   zlink::framework::termination_outcome_t::force_stopped);
        EXPECT_EQ (terminal->value ().reason,
                   zlink::framework::termination_reason_t::deadline_exceeded);
    }
    const bool run_completed = exited.wait_for (5s) == std::future_status::ready;
    EXPECT_TRUE (run_completed);
    EXPECT_EQ (gate_state->cancelled_waits.load (), 1);
    EXPECT_EQ (gate_state->first_completed.load (), 0);
    EXPECT_EQ (gate_state->scopes_live.load (), 0);
    EXPECT_FALSE (gate_state->first_terminal.task ().result_for (0ms));
    // Completing the original source remains valid after its registered owner ended the wait.
    EXPECT_TRUE (
      gate_state->first_terminal.complete (zlink::framework::result_t<void>::success ()));
    EXPECT_FALSE (
      gate_state->first_terminal.complete (zlink::framework::result_t<void>::success ()));
    host.join ();
    EXPECT_EQ (exit_code, 0);
    EXPECT_EQ (gate_state->scopes_created.load (), gate_state->scopes_destroyed.load ());
}

namespace
{
struct manual_suspend_state_t
{
    zlink::framework::task_completion_source_t<void> release;
    std::vector<std::promise<void>> entered = std::vector<std::promise<void>> (
      std::min (8u, zlink::framework::runtime::available_processor_count ()));
    std::atomic_size_t completed{0};
    std::atomic_size_t scopes_live{0};
    std::atomic_size_t scopes_destroyed{0};
    std::promise<void> all_completed;
    bool fail_first = false;
};

struct manual_suspend_scope_t
{
    explicit manual_suspend_scope_t (manual_suspend_state_t &state) : state (state)
    {
        ++state.scopes_live;
    }
    ~manual_suspend_scope_t ()
    {
        --state.scopes_live;
        ++state.scopes_destroyed;
    }
    manual_suspend_state_t &state;
    const int marker = 4772;
};

class manual_suspend_handler_t
{
  public:
    using event_type = gate_event_t;
    manual_suspend_handler_t (manual_suspend_state_t &state, manual_suspend_scope_t &scope) :
        _state (state), _scope (scope)
    {
    }

    zlink::framework::task_t<void>
    handle (const gate_event_t &event, const zlink::framework::publish_message_context_t &context)
    {
        if (static_cast<std::size_t> (event.value) < _state.entered.size ()) {
            _state.entered[event.value].set_value ();
            co_await _state.release.task ();
        } else {
            _state.release.complete (zlink::framework::result_t<void>::success ());
        }
        EXPECT_EQ (_scope.marker, 4772);
        EXPECT_EQ (context.channel_name, "manual-suspend");
        EXPECT_EQ (context.topic, "suspend");
        EXPECT_GE (event.value, 0);
        if (++_state.completed == _state.entered.size () + 1)
            _state.all_completed.set_value ();
        if (_state.fail_first && event.value == 0)
            throw zlink::framework::framework_exception_t (
              zlink::framework::framework_error_kind_t::internal_failure,
              "manual fanout resumed handler failed");
    }

  private:
    manual_suspend_state_t &_state;
    manual_suspend_scope_t &_scope;
};
void verify_manual_subscriber_suspend (bool fail_first, bool drain_suspended)
{
    namespace fw = zlink::framework;
    auto context = std::make_shared<zlink::context_t> ();
    zlink::xpub_socket_t publisher (*context);
    publisher.options ().linger (0ms);
    publisher.options ().recv_timeout (2s);
    publisher.options ().verbose (true);
    publisher.bind ("tcp://127.0.0.1:0");
    const auto endpoint = publisher.options ().last_endpoint ();

    auto builder = fw::test::runtime_failure_builder ();
    fw::serializer_registry_t serializers;
    fw::service_collection_t services;
    fw::handler_registry_t handlers;
    fw::zlink_framework_options_t options (services, handlers, serializers, builder);
    options.add_fanout_channel ("manual-suspend")
      .connect (endpoint)
      .use_handler_group ("manual-suspend");
    options.handlers ().group ("manual-suspend").add_publish<manual_suspend_handler_t> ();
    auto &dispatch = options.configure_dispatch ();
    dispatch.message_flow (fw::message_flow_log_mode_t::normal);
    auto flows = std::make_shared<fw::test::telemetry_observations_t<fw::message_flow_event_t>> ();
    fw::detail::dispatch_options_access_t::set_observer_for_tests (
      dispatch, [flows] (const auto &event) { flows->record (event); });
    auto errors =
      std::make_shared<fw::test::telemetry_observations_t<fw::message_dispatch_error_event_t>> ();
    fw::detail::dispatch_options_access_t::set_dispatch_error_observer_for_tests (
      dispatch, [errors] (const auto &event) { errors->record (event); });
    auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);
    runtime.bind_serializers (serializers);
    services.add_singleton<manual_suspend_state_t> ();
    services.add_scoped<manual_suspend_scope_t, manual_suspend_state_t> ();
    services
      .add_transient<manual_suspend_handler_t, manual_suspend_state_t, manual_suspend_scope_t> ();
    options.apply ();
    auto provider = services.build_provider ();
    auto &state = provider.get_required<manual_suspend_state_t> ();
    state.fail_first = fail_first;
    auto completed = state.all_completed.get_future ();
    fw::runtime::channel_host_service_t host (runtime.runtime_failures (), builder.message_bus (),
                                              runtime.channel_snapshots (), handlers, serializers,
                                              {});
    host.start (provider).result ().value ();

    // Observe the subscription before publishing; no delivery retry is needed.
    zlink::subscription_event_t subscription;
    const auto subscribed = publisher.receive_subscription_event (subscription);
    EXPECT_EQ (subscribed, static_cast<int> (zlink::recv_result_t::ok));
    EXPECT_TRUE (subscription.subscribed);
    const auto publish = [&] (int value) {
        fw::runtime::messaging::envelope_header_t header;
        header.kind = fw::runtime::messaging::message_kind_t::publish;
        header.channel_name = "manual-suspend";
        header.message_name = gate_event_t::packet_name;
        header.topic = "suspend";
        header.correlation_id = "manual-suspend-" + std::to_string (value);
        auto parts = fw::runtime::messaging::envelope_codec_t{}.encode_parts (
          header, gate_event_t{value}, serializers);
        auto first = parts[0];
        auto second = parts[1];
        publisher.publish ("suspend").message (first).message (second).submit ();
    };
    bool all_entered = true;
    for (std::size_t index = 0; index < state.entered.size (); ++index) {
        auto entered = state.entered[index].get_future ();
        publish (static_cast<int> (index));
        const bool ready = entered.wait_for (2s) == std::future_status::ready;
        EXPECT_TRUE (ready) << "handler " << index << " did not enter";
        all_entered = all_entered && ready;
        if (!ready)
            break;
    }
    EXPECT_EQ (state.scopes_live.load (), state.entered.size ());
    if (drain_suspended) {
        auto stopped = std::async (std::launch::async, [&] { host.stop (); });
        EXPECT_EQ (stopped.wait_for (20ms), std::future_status::timeout);
        EXPECT_EQ (state.scopes_live.load (), state.entered.size ());
        state.release.complete (fw::result_t<void>::success ());
        EXPECT_EQ (stopped.wait_for (2s), std::future_status::ready);
        stopped.get ();
    } else {
        if (all_entered)
            publish (static_cast<int> (state.entered.size ()));
        const bool terminal = completed.wait_for (2s) == std::future_status::ready;
        EXPECT_TRUE (terminal) << "the signal-completing handler could not acquire a worker";
        // Release failed fixtures before drain, preserving the failed terminal assertion.
        state.release.complete (fw::result_t<void>::success ());
        host.stop ();
    }
    const auto expected_count = state.entered.size () + (drain_suspended ? 0u : 1u);
    EXPECT_EQ (state.completed.load (), expected_count);
    EXPECT_EQ (state.scopes_live.load (), 0u);
    EXPECT_EQ (state.scopes_destroyed.load (), expected_count);
    EXPECT_NO_THROW (runtime.runtime_failures ()->rethrow_if_failed ());
    fw::test::acknowledge_delivery ();
    const auto observed = flows->snapshot ();
    std::string trace;
    for (const auto &event : observed) {
        trace += "flow=" + event.flow_id.value_or ("")
                 + " outcome=" + std::to_string (static_cast<int> (event.outcome)) + "\n";
    }
    ::testing::Test::RecordProperty ("message_flow", trace);
    const auto failures = errors->snapshot ();
    ASSERT_EQ (failures.size (), fail_first ? 1u : 0u);
    if (fail_first) {
        EXPECT_EQ (failures.front ().reason, fw::dispatch_error_reason_t::handler_exception);
        EXPECT_EQ (failures.front ().channel_name, "manual-suspend");
        EXPECT_NE (failures.front ().exception, nullptr);
    }
    publisher.close ();
    provider.close ();
}
}

TEST (CppFrameworkFanoutSubscription, ManualSubscriberReturnsWorkersWhileHandlersSuspend)
{
    verify_manual_subscriber_suspend (false, false);
}

TEST (CppFrameworkFanoutSubscription, ManualSubscriberReportsResumedHandlerFailure)
{
    verify_manual_subscriber_suspend (true, false);
}

TEST (CppFrameworkFanoutSubscription, ManualSubscriberDrainsSuspendedHandlerScopes)
{
    verify_manual_subscriber_suspend (false, true);
}

TEST (CppFrameworkFanoutSubscription, PumpTicksSilentPublisherAndReconnectsAtDeadline)
{
    namespace fw = zlink::framework;
    namespace rt = fw::runtime;
    auto builder = fw::test::runtime_failure_builder ();
    fw::service_collection_t services;
    auto provider = services.build_provider ();
    fw::serializer_registry_t serializers;
    fw::handler_registry_t handlers;
    rt::in_memory_location_repository_t store;
    store.configure_release_wait (std::chrono::milliseconds::zero ());
    rt::location_runtime_t locations (store);
    fw::channel_snapshot_t channel;
    channel.name = "silent-pub";
    channel.subscriber.enabled = true;
    channel.subscriber.discovery = true;
    channel.subscriber.subscription_topics = configured_subscription_topics ({"order"});
    auto executor = std::make_shared<rt::offload_executor_t> ();
    auto jobs =
      std::make_shared<rt::application_job_queue_t> (rt::application_job_queue_configuration_t{});
    fanout::fanout_location_runtime_t runtime (
      builder.message_bus (), {channel}, locations, store, store, provider, serializers, handlers,
      [] { return fw::framework_runtime_state_t::serving; }, executor, {}, {}, jobs);

    fanout::raw_fanout_publisher_t publisher ("tcp://127.0.0.1:0", {}, false, std::nullopt,
                                              std::make_shared<rt::runtime_failure_collector_t> ());
    publisher.start ();
    const auto publisher_id = bytes ("silent-publisher");

    fanout::fanout_location_runtime_test_access_t::start_subscriber (runtime, channel);
    auto subscriber =
      fanout::fanout_location_runtime_test_access_t::subscriber (runtime, channel.name);
    subscriber->reconcile_automatic ({fanout::fanout_publisher_intent_t{
      publisher_id, 1, publisher.endpoint (), mesh::service_node_state_t::serving}});

    const auto receive_now = std::chrono::steady_clock::now ();
    wait_for_beacon (publisher, *subscriber, publisher_id, receive_now);
    publisher.close ();

    // No POLLIN arrives after the publisher disappears, yet pump() must still
    // run subscriber->tick(now) so the dead connection is closed and reopened.
    fanout::fanout_location_runtime_test_access_t::pump_at (
      runtime, receive_now + fanout::fanout_receive_deadline - 1ms);
    EXPECT_TRUE (subscriber->ready (publisher_id));
    EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);

    fanout::fanout_location_runtime_test_access_t::pump_at (
      runtime, receive_now + fanout::fanout_receive_deadline);
    EXPECT_FALSE (subscriber->ready (publisher_id));
    const auto snapshots = subscriber->connection_snapshots ();
    ASSERT_EQ (1u, snapshots.size ());
    EXPECT_EQ (fanout::raw_fanout_connection_state_t::reconnecting, snapshots.front ().state);
    EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);
    executor->drain ();
}

TEST (CppFrameworkFanoutSubscription, PausedSubscriberFreezesDeadlineAndResumesRemainingTime)
{
    namespace fw = zlink::framework;
    namespace rt = fw::runtime;
    auto builder = fw::test::runtime_failure_builder ();
    fw::service_collection_t services;
    auto provider = services.build_provider ();
    fw::serializer_registry_t serializers;
    fw::handler_registry_t handlers;
    rt::in_memory_location_repository_t store;
    store.configure_release_wait (std::chrono::milliseconds::zero ());
    rt::location_runtime_t locations (store);
    fw::channel_snapshot_t channel;
    channel.name = "paused-pub";
    channel.subscriber.enabled = true;
    channel.subscriber.discovery = true;
    channel.subscriber.subscription_topics = configured_subscription_topics ({"order"});
    auto executor = std::make_shared<rt::offload_executor_t> ();
    auto jobs =
      std::make_shared<rt::application_job_queue_t> (rt::application_job_queue_configuration_t{});
    fanout::fanout_location_runtime_t runtime (
      builder.message_bus (), {channel}, locations, store, store, provider, serializers, handlers,
      [] { return fw::framework_runtime_state_t::serving; }, executor, {}, {}, jobs);

    fanout::fanout_location_runtime_test_access_t::start_subscriber (runtime, channel);
    auto subscriber =
      fanout::fanout_location_runtime_test_access_t::subscriber (runtime, channel.name);

    // (1) 10s quiet -> 20s pause -> resume with nothing received -> expires at +5s.
    {
        fanout::raw_fanout_publisher_t publisher (
          "tcp://127.0.0.1:0", {}, false, std::nullopt,
          std::make_shared<rt::runtime_failure_collector_t> ());
        publisher.start ();
        const auto publisher_id = bytes ("paused-pub-1");
        subscriber->reconcile_automatic ({fanout::fanout_publisher_intent_t{
          publisher_id, 1, publisher.endpoint (), mesh::service_node_state_t::serving}});
        const auto t0 = std::chrono::steady_clock::now ();
        wait_for_beacon (publisher, *subscriber, publisher_id, t0);
        read_all (publisher, *subscriber, t0);
        publisher.close ();

        const auto pause_at = t0 + 10s;
        subscriber->set_pollin_enabled (false, pause_at);
        EXPECT_TRUE (subscriber->tick (pause_at + 20s).empty ());
        EXPECT_TRUE (subscriber->ready (publisher_id));

        const auto resume_at = pause_at + 20s;
        subscriber->set_pollin_enabled (true, resume_at);
        EXPECT_EQ (fanout::fanout_receive_status_t::no_data,
                   subscriber->try_receive (resume_at).first);
        EXPECT_FALSE (subscriber->first_read_pending ());
        EXPECT_TRUE (subscriber->tick (resume_at + 5s - 1ms).empty ());
        EXPECT_TRUE (subscriber->ready (publisher_id));
        EXPECT_EQ (std::vector<std::vector<std::uint8_t>>{publisher_id},
                   subscriber->tick (resume_at + 5s));
        EXPECT_FALSE (subscriber->ready (publisher_id));
    }

    // (2) Cycling pause/resume every 3s still expires after 15s total active time.
    {
        fanout::raw_fanout_publisher_t publisher (
          "tcp://127.0.0.1:0", {}, false, std::nullopt,
          std::make_shared<rt::runtime_failure_collector_t> ());
        publisher.start ();
        const auto publisher_id = bytes ("paused-pub-2");
        subscriber->reconcile_automatic ({fanout::fanout_publisher_intent_t{
          publisher_id, 2, publisher.endpoint (), mesh::service_node_state_t::serving}});
        const auto t0 = std::chrono::steady_clock::now ();
        wait_for_beacon (publisher, *subscriber, publisher_id, t0);
        read_all (publisher, *subscriber, t0);
        publisher.close ();

        for (int i = 0; i < 4; ++i) {
            const auto cycle_start = t0 + i * 6s;
            EXPECT_TRUE (subscriber->tick (cycle_start + 3s).empty ());
            subscriber->set_pollin_enabled (false, cycle_start + 3s);
            EXPECT_TRUE (subscriber->tick (cycle_start + 6s).empty ());
            subscriber->set_pollin_enabled (true, cycle_start + 6s);
            (void) subscriber->try_receive (cycle_start + 6s);
            EXPECT_TRUE (subscriber->ready (publisher_id));
        }
        const auto after_cycles = t0 + 24s; // 12s active, 12s paused -> 3s remaining.
        EXPECT_TRUE (subscriber->tick (after_cycles + 3s - 1ms).empty ());
        EXPECT_TRUE (subscriber->ready (publisher_id));
        EXPECT_EQ (std::vector<std::vector<std::uint8_t>>{publisher_id},
                   subscriber->tick (after_cycles + 3s));
        EXPECT_FALSE (subscriber->ready (publisher_id));
    }

    // (3) Paused 20s at cap -> resume receives buffered message and resets to 15s.
    {
        fanout::raw_fanout_publisher_t publisher (
          "tcp://127.0.0.1:0", {}, false, std::nullopt,
          std::make_shared<rt::runtime_failure_collector_t> ());
        publisher.start ();
        const auto publisher_id = bytes ("paused-pub-3");
        subscriber->reconcile_automatic ({fanout::fanout_publisher_intent_t{
          publisher_id, 3, publisher.endpoint (), mesh::service_node_state_t::serving}});
        const auto t0 = std::chrono::steady_clock::now ();
        wait_for_beacon (publisher, *subscriber, publisher_id, t0);

        subscriber->set_pollin_enabled (false, t0);
        publisher
          .publish (channel.name, "order",
                    protocol::application_payload_t{"Order", "text/plain", bytes ("ok")})
          .result ()
          .value ();
        EXPECT_TRUE (subscriber->tick (t0 + 20s).empty ());
        EXPECT_TRUE (subscriber->ready (publisher_id));

        const auto resume_at = t0 + 20s;
        subscriber->set_pollin_enabled (true, resume_at);
        bool received_application = false;
        const auto wait_deadline = std::chrono::steady_clock::now () + 2s;
        while (!received_application && std::chrono::steady_clock::now () < wait_deadline) {
            auto [status, message] = subscriber->try_receive (resume_at);
            if (status == fanout::fanout_receive_status_t::application && message) {
                EXPECT_EQ (bytes ("ok"), message->payload.payload_bytes ());
                received_application = true;
                break;
            }
            std::this_thread::sleep_for (1ms);
        }
        EXPECT_TRUE (received_application);
        publisher.close ();
        EXPECT_TRUE (subscriber->tick (resume_at + fanout::fanout_receive_deadline - 1ms).empty ());
        EXPECT_TRUE (subscriber->ready (publisher_id));
        EXPECT_EQ (std::vector<std::vector<std::uint8_t>>{publisher_id},
                   subscriber->tick (resume_at + fanout::fanout_receive_deadline));
        EXPECT_FALSE (subscriber->ready (publisher_id));
    }
    executor->drain ();
}

namespace
{
struct paused_pair_t
{
    std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now ();
    fanout::raw_fanout_publisher_t busy{
      "tcp://127.0.0.1:0",
      {},
      false,
      std::nullopt,
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()};
    fanout::raw_fanout_publisher_t quiet{
      "tcp://127.0.0.1:0",
      {},
      false,
      std::nullopt,
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()};
    // The poller and the connection map both see the busy publisher first.
    const std::vector<std::uint8_t> busy_id = bytes ("a-busy");
    const std::vector<std::uint8_t> quiet_id = bytes ("b-quiet");
    fanout::raw_fanout_subscriber_t subscriber{
      nullptr,
      {"order"},
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> ()};

    void connect ()
    {
        busy.start ();
        quiet.start ();
        subscriber.reconcile_automatic (
          {fanout::fanout_publisher_intent_t{busy_id, 1, busy.endpoint (),
                                             mesh::service_node_state_t::serving},
           fanout::fanout_publisher_intent_t{quiet_id, 1, quiet.endpoint (),
                                             mesh::service_node_state_t::serving}});
        wait_for_beacon (busy, subscriber, busy_id, start);
        wait_for_beacon (quiet, subscriber, quiet_id, start);
        // Both sockets are empty afterwards and the next read starts at the busy one.
        for (auto *publisher : {&busy, &quiet})
            read_all (*publisher, subscriber, start);
    }
};
} // namespace

// Transport liveness section 3: a pause ends for one publisher when that
// publisher's socket is read, not when supply returns or another one is read.
TEST (CppFrameworkFanoutSubscription, BacklogDoesNotExpirePausedPublisher)
{
    paused_pair_t pair;
    pair.connect ();
    auto &subscriber = pair.subscriber;
    // 1ms remains for both when supply ends.
    subscriber.set_pollin_enabled (false, pair.start + fanout::fanout_receive_deadline - 1ms);
    for (int count = 0; count < 200; ++count)
        publish (pair.busy, "order");

    // No clock passes while the backlog is in flight: a publisher read as empty
    // is paused again with the 1ms it had.
    const auto resume_at = pair.start + 60s;
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    auto status = fanout::fanout_receive_status_t::no_data;
    while (status != fanout::fanout_receive_status_t::application
           && std::chrono::steady_clock::now () < deadline) {
        subscriber.set_pollin_enabled (false, resume_at);
        subscriber.set_pollin_enabled (true, resume_at);
        ASSERT_TRUE (subscriber.first_read_pending ());
        // Supply is back, nothing was read: neither publisher may expire.
        ASSERT_TRUE (subscriber.tick (resume_at + 2ms).empty ());
        status = subscriber.try_receive (resume_at).first;
    }
    ASSERT_EQ (fanout::fanout_receive_status_t::application, status);
    // The busy publisher was read and the quiet one was not.
    EXPECT_TRUE (subscriber.tick (resume_at + 2ms).empty ());
    EXPECT_TRUE (subscriber.ready (pair.quiet_id));

    // Its own turn comes next. With nothing to read it has 1ms left again.
    (void) subscriber.try_receive (resume_at + 2ms);
    EXPECT_TRUE (subscriber.tick (resume_at + 3ms - 1ns).empty ());
    EXPECT_EQ (std::vector<std::vector<std::uint8_t>>{pair.quiet_id},
               subscriber.tick (resume_at + 3ms));
    EXPECT_TRUE (subscriber.ready (pair.busy_id));
}

// A publisher that always has a record must not hide the others from the reader.
TEST (CppFrameworkFanoutSubscription, BusyPublisherDoesNotStarveAnotherPublisher)
{
    paused_pair_t pair;
    pair.connect ();
    auto &subscriber = pair.subscriber;
    const auto received_at = pair.start + 10s;
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    bool beacon = false;
    int round = 0;
    while (!beacon && std::chrono::steady_clock::now () < deadline) {
        // More records than reads: the busy socket never empties.
        for (int count = 0; count < 4; ++count)
            publish (pair.busy, "order");
        (void) pair.quiet.tick (pair.start + ++round * 1h);
        for (int count = 0; count < 2; ++count)
            beacon = beacon
                     || subscriber.try_receive (received_at).first
                          == fanout::fanout_receive_status_t::beacon;
        std::this_thread::sleep_for (1ms);
    }
    EXPECT_TRUE (beacon);
    EXPECT_TRUE (subscriber.tick (pair.start + fanout::fanout_receive_deadline).empty ());
    EXPECT_TRUE (subscriber.ready (pair.quiet_id));
}

// A deadline that already passed when supply ends is an expiry, not a pause.
TEST (CppFrameworkFanoutSubscription, ExpiredPublisherDoesNotPause)
{
    paused_pair_t pair;
    pair.connect ();
    auto &subscriber = pair.subscriber;
    const auto expired_at = pair.start + fanout::fanout_receive_deadline;
    subscriber.set_pollin_enabled (false, expired_at);
    EXPECT_EQ ((std::vector<std::vector<std::uint8_t>>{pair.busy_id, pair.quiet_id}),
               subscriber.tick (expired_at));
    EXPECT_FALSE (subscriber.ready (pair.busy_id));
    EXPECT_FALSE (subscriber.ready (pair.quiet_id));
}

namespace
{
struct sized_event_t
{
    static constexpr const char *packet_name = "fanout.sized.event";
    int sequence{};
    std::string body;
};
}

template <> struct zlink::json::dto_traits<sized_event_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("sequence", &sized_event_t::sequence),
                 zlink::json::field ("body", &sized_event_t::body)};
};

namespace
{
std::string sized_body (std::size_t size)
{
    std::string body (size, 'm');
    body.front () = 'a';
    body.back () = 'z';
    return body;
}

// The sequence, the length and both ends of the body, in a form that a failed
// comparison prints as it is.
std::string describe (const sized_event_t &event)
{
    auto text =
      std::to_string (event.sequence) + ": " + std::to_string (event.body.size ()) + " bytes";
    if (!event.body.empty ())
        text += std::string (" ") + event.body.front () + ".." + event.body.back ();
    return text;
}

struct sized_event_log_t
{
    std::promise<void> first_entered;
    std::promise<void> release;
    std::shared_future<void> released = release.get_future ().share ();

    void add (const sized_event_t &event)
    {
        std::lock_guard lock (_mutex);
        _handled.push_back (describe (event));
    }

    std::vector<std::string> handled () const
    {
        std::lock_guard lock (_mutex);
        return _handled;
    }

  private:
    mutable std::mutex _mutex;
    std::vector<std::string> _handled;
};

// Holds its worker, not a suspended task: a suspended handler lets the next
// event of the channel enter its handler and return the job permit.
class sized_event_handler_t
{
  public:
    using event_type = sized_event_t;
    explicit sized_event_handler_t (sized_event_log_t &log) : _log (log) {}

    void handle (const event_type &event)
    {
        if (event.sequence == 0)
            return; // readiness probe
        _log.add (event);
        if (event.sequence == 1) {
            _log.first_entered.set_value ();
            _log.released.wait ();
        }
    }

  private:
    sized_event_log_t &_log;
};

class sized_event_host_t final
{
  public:
    explicit sized_event_host_t (
      std::function<void (zlink::framework::zlink_framework_options_t &)> configure)
    {
        app.add_zlink_framework (std::move (configure));
        services = app.advanced ().services ().build_provider ();
        _run = std::async (std::launch::async, [this] { return app.run (0, nullptr); });
    }
    ~sized_event_host_t () { (void) stop (); }
    sized_event_host_t (const sized_event_host_t &) = delete;
    sized_event_host_t &operator= (const sized_event_host_t &) = delete;

    bool wait_ready ()
    {
        return zlink::framework::test::host_lifecycle::wait_until ([&] { return app.is_ready (); },
                                                                   5s);
    }

    int stop ()
    {
        app.request_stop ();
        if (_run.valid ())
            _exit_code = _run.get ();
        return _exit_code;
    }

    zlink::framework::app_t app = zlink::framework::app_t::create ();
    zlink::framework::service_provider_t services;

  private:
    std::future<int> _run;
    int _exit_code = -1;
};
}

// Core 1.34.0 never delivered an event above the receive HWM, nor anything
// after it, when an earlier event was still unread as it arrived.
TEST (CppFrameworkFanoutSubscription, ReceivesEachEventExactlyOnceAcrossReceiveHwm)
{
    namespace fw = zlink::framework;
    using fw::test::host_lifecycle::wait_until;
    constexpr const char *channel = "sized-events";
    // Longer than a whole beacon topic frame, so the provisional bytes below
    // can only belong to an event of this test.
    const std::string topic (128, 't');
    const auto small_body = sized_body (1024);
    // The smallest receive HWM the public options give is 32 KiB: the Compact
    // minimum, which a budget too small for every queue leaves in force.
    const auto large_body = sized_body (256 * 1024);

    const auto log = std::make_shared<sized_event_log_t> ();
    const auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    // A host of its own gives the publisher a send HWM that holds every event.
    sized_event_host_t publisher ([&] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.configure_core_hwm ()
          .set_core_hwm_profile (zlink::auto_hwm_profile::throughput)
          .set_core_hwm_budget_bytes (64 * 1024 * 1024);
        options.add_fanout_channel (channel)
          .set_routing_id (zlink::routing_id_t::from ("sized-events-publisher"))
          .enable_publisher ("tcp://127.0.0.1:0")
          .set_no_drop ();
    });
    ASSERT_TRUE (publisher.wait_ready ());
    sized_event_host_t subscriber ([&] (fw::zlink_framework_options_t &options) {
        options.add_location_store (store);
        options.configure_core_hwm ()
          .set_core_hwm_profile (zlink::auto_hwm_profile::compact)
          .set_core_hwm_budget_bytes (1);
        options.configure_inbound_dispatch ().set_max_queued_application_jobs (1);
        options.services ().add_factory<sized_event_log_t> (
          [log] (fw::service_provider_t &) { return log; }, fw::service_lifetime_t::singleton);
        options.handlers ().group ("sized").add_publish<sized_event_handler_t> ();
        options.add_fanout_channel (channel).enable_subscriber ().use_handler_group ("sized");
    });
    // Runs before the hosts stop, so a failed check cannot leave the handler held.
    fw::test::scope_exit_t release ([log] { log->release.set_value (); });
    ASSERT_TRUE (subscriber.wait_ready ());

    const auto publish = [&] (int sequence, const std::string &body) {
        publisher.app.advanced ()
          .zlink ()
          .publisher ()
          .publish (channel, topic, sized_event_t{sequence, body})
          .async ()
          .result ()
          .value ();
    };
    {
        auto ready = std::make_shared<fw::task_completion_source_t<void>> ();
        auto observation = subscriber.services.get_required<fw::fanout_runtime_t> ().observe (
          channel, 1, [ready] (const auto &event) {
              if (event.status.is_ready)
                  ready->complete (fw::result_t<void>::success ());
          });
        const auto deadline = std::chrono::steady_clock::now () + 5s;
        while (!ready->task ().result_for (10ms) && std::chrono::steady_clock::now () < deadline)
            publish (0, {});
        const bool subscribed = ready->task ().result_for (0ms).has_value ();
        observation->close ();
        ASSERT_TRUE (subscribed);
    }

    auto &runtime = subscriber.services.get_required<fw::framework_runtime_t> ();
    const auto capacity = [&] { return runtime.status ().capacity; };
    const auto progress = [&] {
        const auto current = capacity ();
        std::string text = "handled events:";
        for (const auto &event : log->handled ())
            text += " [" + event + "]";
        return text + "; queued jobs "
               + std::to_string (current.application_job_queue.queued_application_jobs)
               + ", Core queue bytes "
               + std::to_string (current.core_hwm.core_queue_accounted_bytes) + " (provisional "
               + std::to_string (current.core_hwm.provisional_accounted_bytes) + "), applied HWM "
               + std::to_string (current.core_hwm.total_applied_hwm_bytes);
    };
    // The total covers both directions of the only socket of this host, so it
    // bounds its receive HWM from above.
    ASSERT_GT (capacity ().core_hwm.total_applied_hwm_bytes, 0u);
    ASSERT_LT (capacity ().core_hwm.total_applied_hwm_bytes, large_body.size ());

    auto first_entered = log->first_entered.get_future ();
    publish (1, small_body);
    // Readiness events still in flight take the only job permit first.
    ASSERT_EQ (first_entered.wait_for (20s), std::future_status::ready) << progress ();
    // The second event waits for the held handler with the only job permit. The
    // Framework takes a permit before it receives, so it reads no further event.
    publish (2, small_body);
    ASSERT_TRUE (wait_until (
      [&] { return capacity ().application_job_queue.queued_application_jobs == 1; }, 5s))
      << progress ();
    publish (3, small_body);
    ASSERT_TRUE (wait_until (
      [&] {
          const auto core = capacity ().core_hwm;
          return core.core_queue_accounted_bytes - core.provisional_accounted_bytes
                 >= small_body.size ();
      },
      5s))
      << "the third event is not unread in the socket; " << progress ();
    // The head of the large event is in the queue and its body is refused. Only
    // from here on has Core judged it against the unread third event.
    publish (4, large_body);
    ASSERT_TRUE (wait_until (
      [&] { return capacity ().core_hwm.provisional_accounted_bytes >= topic.size (); }, 5s))
      << "the large event did not reach the socket; " << progress ();
    publish (5, small_body);
    ASSERT_EQ (log->handled ().size (), 1u) << progress ();
    ASSERT_EQ (capacity ().application_job_queue.queued_application_jobs, 1u) << progress ();

    release.run ();
    std::vector<std::string> expected{describe ({1, small_body}), describe ({2, small_body}),
                                      describe ({3, small_body}), describe ({4, large_body}),
                                      describe ({5, small_body})};
    EXPECT_TRUE (wait_until ([&] { return log->handled ().size () >= expected.size (); }, 8s))
      << progress ();
    EXPECT_EQ (subscriber.stop (), 0);
    // Interaction Model §6 (Classic Fanout) does not guarantee handler recording order.
    auto actual = log->handled ();
    std::sort (actual.begin (), actual.end ());
    std::sort (expected.begin (), expected.end ());
    EXPECT_EQ (actual, expected);
}

TEST (CppFrameworkFanoutSubscription, ForcedShutdownReleasesExternalPublisher)
{
    namespace fw = zlink::framework;
    gate_state = std::make_shared<gate_state_t> ();
    auto app = fw::app_t::create ();
    auto store = std::make_shared<fw::runtime::in_memory_location_store_t> ();
    configure_gate_app (app, store, true);
    std::jthread host ([&] (std::stop_token stop) {
        std::stop_callback request_stop (stop, [&] { app.request_stop (); });
        app.run (0, nullptr);
    });
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return app.is_ready (); }, 5s));
    auto provider = app.advanced ().services ().build_provider ();
    // Hold an independent handler until expiry so the host takes the forced path.
    gate_publish_client_t client (app);
    client.prepare_from_beacon (provider);
    const auto observed = client.start ().result_for (5s);
    fw::test::scope_exit_t release (
      [] { gate_state->first_terminal.complete (fw::result_t<void>::success ()); });
    ASSERT_TRUE (observed && *observed);
    ASSERT_TRUE (client.first_received);
    const auto listener = provider.get_required<fw::framework_runtime_t> ().listener_status (
      fw::listener_kind_t::fanout, "blocked");
    zlink::context_t context;
    context.options ().auto_hwm_enabled (false);
    zlink::sub_socket_t slow (context);
    slow.options ().linger (0ms);
    slow.options ().recv_hwm (zlink::byte_count_t::bytes (32768));
    slow.set_subscription ("blocked");
    slow.connect (listener.endpoint);
    std::atomic_int submitted{0};
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    std::atomic_int started{0};
#endif
    std::atomic_bool stop{false};
    auto sending = std::async (std::launch::async, [&] {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        fw::detail::before_native_publish = [&] { ++started; };
        fw::test::scope_exit_t reset ([] { fw::detail::before_native_publish = {}; });
#endif
        const sized_event_t event{1, sized_body (64 * 1024)};
        for (;;) {
            auto result = app.advanced ()
                            .zlink ()
                            .publisher ()
                            .publish ("blocked", "blocked", event)
                            .async ()
                            .result ();
            if (!result || stop.load ())
                return result;
            ++submitted;
        }
    });
    fw::test::scope_exit_t stop_sender ([&] {
        stop = true;
        if (sending.valid ())
            (void) app.shutdown (100ms);
    });
    int completed = 0;
    const auto publish_blocked = [&] {
        completed = submitted.load ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (started.load () != completed + 1)
            return false;
#endif
        return completed > 0 && sending.wait_for (150ms) == std::future_status::timeout
               && submitted.load () == completed;
    };
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until (publish_blocked, 5s));
    auto shutdown = app.shutdown (100ms);
    EXPECT_EQ (sending.wait_for (3s), std::future_status::ready);
    const auto result = sending.get ();
    EXPECT_EQ (submitted.load (), completed);
    ASSERT_FALSE (result);
    EXPECT_EQ (result.error_kind (), fw::framework_error_kind_t::shutting_down);
    const auto terminal = shutdown.result_for (5s);
    ASSERT_TRUE (terminal && *terminal);
    EXPECT_EQ (terminal->value ().reason, fw::termination_reason_t::deadline_exceeded);
}
