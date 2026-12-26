/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/utils/available_processor_count.hpp"
#include <zlink/json.hpp>
#include "../support/owner_lease_options.hpp"
#include "../support/stateful_object_sync.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "../support/one_job_capacity.hpp"
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <concepts>
#include <condition_variable>
#include <future>
#include <latch>
#include <mutex>
#include <semaphore>
#include <thread>
#include <utility>
#include <zlink/framework.hpp>

using zlink::framework::test::begin_reserved_object;

namespace
{
namespace fw = zlink::framework;
namespace detail = fw::detail;
namespace messaging = fw::runtime::messaging;
constexpr auto channel = "border";
constexpr auto other_channel = "other";

struct event_t
{
    static constexpr const char *packet_name = "NamedChannelEvent";
    int value = 0;
};
}

template <> struct zlink::json::dto_traits<event_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &event_t::value)};
};

namespace
{

template <typename TContext>
concept accepts_implicit_publish =
  requires (TContext &context, event_t event) { context.publish (std::string{}, event); };
static_assert (!accepts_implicit_publish<fw::spot_context_t>);
static_assert (std::same_as<decltype (std::declval<fw::spot_context_t &> ().publish (
                              std::string{}, std::string{}, event_t{})),
                            fw::publish_call_t>);

struct subscriber_t
{
    std::vector<std::string> channels;
    std::vector<std::string> topics;
    std::vector<int> values;
    int other_calls = 0;
    std::shared_ptr<std::atomic_size_t> received_calls;
    void receive (const fw::publish_message_context_t &context, const event_t &event)
    {
        channels.push_back (context.channel_name.value_or (""));
        topics.push_back (context.topic);
        values.push_back (event.value);
        if (received_calls)
            received_calls->fetch_add (1, std::memory_order_release);
    }
    void receive_other (const fw::publish_message_context_t &context, const event_t &event)
    {
        ++other_calls;
        receive (context, event);
    }
};

class SpotSubscribe : public testing::Test
{
  protected:
    SpotSubscribe () :
        node (fw::test::runtime_failure_fixture<detail::spot_node_builder_state_t> ("mesh")),
        state (std::make_shared<detail::spot_context_state_t> ()),
        context (detail::spot_context_access_t::create (state)),
        subscriber (std::make_shared<subscriber_t> ()),
        provider (services.build_provider ())
    {
        state->node = node;
        state->spot_id = fw::spot_id_t ("subscriber");
        state->serial_executor =
          std::make_shared<fw::runtime::offload_executor_t> (1, "subscribe-test");
        state->spot_instance = subscriber;
    }

    void subscribe (const std::string &target_channel, const std::string &topic)
    {
        context.handlers ().add_subscribe<&subscriber_t::receive> (target_channel, topic);
    }

    void TearDown () override
    {
        node->lane.run ([this] { node->spot_contexts_by_id.clear (); }).get ();
    }

    void verify_pre_ready (bool reject, bool fail_initialize);

    fw::result_t<bool> deliver (const std::string &target_channel,
                                const std::string &topic,
                                const std::string &packet_name = event_t::packet_name)
    {
        messaging::envelope_header_t header;
        header.kind = messaging::message_kind_t::publish;
        header.channel_name = target_channel;
        header.topic = topic;
        header.message_name = packet_name;
        header.content_type = messaging::envelope_codec_t::default_content_type;
        auto parts = messaging::envelope_codec_t{}.encode_raw_body_parts (
          header, zlink::message_t::from (std::string ("{\"value\":1}")));
        auto submitted = detail::spot_node_runtime_t (node).dispatch_subscription (
          context, topic, parts.items (), provider, serializers);
        if (!submitted)
            return fw::result_t<bool>::failure (submitted.error_kind (),
                                                submitted.error ()->what ());
        if (!submitted.value ())
            return fw::result_t<bool>::success (false);
        const auto completed = submitted.value ()->result ();
        if (!completed)
            return fw::result_t<bool>::failure (completed.error_kind (),
                                                completed.error ()->what ());
        return fw::result_t<bool>::success (true);
    }

    std::shared_ptr<detail::spot_node_builder_state_t> node;
    std::shared_ptr<detail::spot_context_state_t> state;
    fw::spot_context_t context;
    std::shared_ptr<subscriber_t> subscriber;
    fw::service_collection_t services;
    fw::service_provider_t provider;
    fw::serializer_registry_t serializers;
};

TEST_F (SpotSubscribe, ClosedTurnDoesNotEnterApplicationHandler)
{
    subscribe (channel, "closed-turn");
    state->serial_queue =
      std::make_shared<fw::runtime::serial_execution_queue_t> (*state->serial_executor);
    std::latch worker_started{1};
    std::latch release_worker{1};
    ASSERT_TRUE (state->serial_executor->try_submit_internal ([&] {
        worker_started.count_down ();
        release_worker.wait ();
    }));
    worker_started.wait ();
    std::shared_ptr<void> release_on_exit (nullptr, [&] (void *) { release_worker.count_down (); });

    messaging::envelope_header_t header;
    header.kind = messaging::message_kind_t::publish;
    header.channel_name = channel;
    header.topic = "closed-turn";
    header.message_name = event_t::packet_name;
    header.content_type = messaging::envelope_codec_t::default_content_type;
    auto parts = messaging::envelope_codec_t{}.encode_raw_body_parts (
      header, zlink::message_t::from (std::string ("{\"value\":1}")));
    std::atomic_int handler_entries{0};
    auto submitted = detail::spot_node_runtime_t (node).dispatch_subscription (
      context, "closed-turn", parts.items (), provider, serializers,
      [&] { handler_entries.fetch_add (1, std::memory_order_relaxed); });
    node->lane.run ([this] { state->closed = fw::spot_close_reason_t::explicit_close; }).get ();
    // The admitted turn must observe the closed incarnation before handler entry.
    release_on_exit.reset ();
    ASSERT_TRUE (submitted);
    ASSERT_TRUE (submitted.value ());
    const auto result = submitted.value ()->result ();
    EXPECT_EQ (0, handler_entries.load (std::memory_order_relaxed));
    EXPECT_TRUE (subscriber->values.empty ());
    ASSERT_FALSE (result);
    EXPECT_EQ (fw::framework_error_kind_t::not_found, result.error_kind ());
}

TEST_F (SpotSubscribe, RuntimeTopicReachesNamedChannel)
{
    const auto topic = std::string ("spot:") + std::to_string (7);
    subscribe (channel, topic);
    ASSERT_TRUE (deliver (channel, topic));
    EXPECT_EQ ((std::vector<std::string>{channel}), subscriber->channels);
    EXPECT_EQ ((std::vector<std::string>{topic}), subscriber->topics);
}

TEST_F (SpotSubscribe, PublishThatIsNotAHeaderAndABodyIsDroppedAndReported)
{
    constexpr auto topic = "invalid-frame";
    subscribe (channel, topic);
    // The telemetry worker can outlive this test, so the provider owns what it writes.
    auto reported = std::make_shared<std::counting_semaphore<>> (0);
    fw::logging_builder_t logging;
    logging.use_provider ("invalid-frame", [reported] (const fw::log_record_t &record) {
        const auto has_field = [&] (std::string_view key, std::string_view value) {
            return std::ranges::any_of (record.fields, [&] (const auto &field) {
                return field.key == key && field.value == value;
            });
        };
        if (has_field ("event_id", "zlink.dispatch_error") && has_field ("reason", "invalid_frame"))
            reported->release ();
    });
    detail::dispatch_options_access_t::set_logger (node->dispatch,
                                                   logging.create_logger ("invalid-frame"));
    const auto header = [&] (messaging::message_kind_t kind) {
        messaging::envelope_header_t value;
        value.kind = kind;
        value.channel_name = channel;
        value.topic = topic;
        value.message_name = event_t::packet_name;
        return messaging::envelope_codec_t{}.encode_header (value);
    };
    const auto publish = header (messaging::message_kind_t::publish);
    const auto body = zlink::message_t::from (std::string ("{\"value\":1}"));
    const std::vector<std::vector<zlink::message_t>> invalid{
      {},
      {body},
      {publish, body, body},
      {body, body},
      {header (messaging::message_kind_t::command), body}};
    for (std::size_t index = 0; index < invalid.size (); ++index) {
        const auto submitted = detail::spot_node_runtime_t (node).dispatch_subscription (
          context, topic, invalid[index], provider, serializers);
        ASSERT_TRUE (submitted);
        EXPECT_FALSE (submitted.value ()) << index;
        EXPECT_TRUE (reported->try_acquire_for (std::chrono::seconds (5))) << index;
    }
    EXPECT_TRUE (subscriber->values.empty ());

    const auto delivered = deliver (channel, topic);
    ASSERT_TRUE (delivered);
    EXPECT_TRUE (delivered.value ()) << "a publish of a header and a body must run";
    EXPECT_EQ (subscriber->values.size (), 1u);
}

TEST_F (SpotSubscribe, ContextFrameKeepsNamedChannelThroughLocalDelivery)
{
    namespace host = fw::runtime::host;
    namespace mesh = fw::runtime::mesh;
    fw::logging_builder_t logging;
    logging.use_file ("spot-subscribe.flow").set_min_level (fw::log_level_t::debug);
    node->dispatch.message_flow (fw::message_flow_log_mode_t::detailed);
    detail::dispatch_options_access_t::set_logger (node->dispatch,
                                                   logging.create_logger ("spot-subscribe"));
    auto jobs = std::make_shared<fw::runtime::application_job_queue_t> (
      zlink::framework::test::one_job_capacity ());
    auto held_supply =
      jobs->try_reserve_supply (fw::runtime::application_job_queue_t::source_kind_t::pausable);
    ASSERT_TRUE (held_supply);
    held_supply->mark_queued (0);
    mesh::service_node_descriptor_t descriptor;
    descriptor.mesh_name = "mesh";
    descriptor.node_routing_id = zlink::routing_id_t::from ("publisher").to_bytes ();
    descriptor.lifecycle_generation = 1;
    descriptor.descriptor_revision = 1;
    descriptor.advertised_endpoint = "tcp://127.0.0.1:0";
    descriptor.channels = {{channel, 100}, {other_channel, 100}};
    auto native = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh =
        mesh::raw_mesh_node_options_t{
          .descriptor = std::move (descriptor),
          .application_jobs = jobs,
          .dispatch = node->dispatch,
          .runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ()},
      .object_stable_types = {"framework.spot"}});
    native->start ();
    detail::spot_node_runtime_t runtime (node);
    runtime.attach_native_node (native);
    auto native_subscriber = std::make_shared<detail::service::spot_t> (
      native->get_or_create_spot (std::string (state->spot_id)));
    node->lane
      .run ([&] {
          state->native_spot = native_subscriber;
          node->spot_contexts_by_id.emplace (state->spot_id,
                                             detail::spot_context_access_t::create (state));
      })
      .get ();
    const auto topic = std::string ("spot:") + std::to_string (7);
    subscribe (channel, topic);
    node->channel_runtime = std::make_shared<detail::channel_runtime_state_t> ();
    node->channel_runtime->serializers = &serializers;
    std::weak_ptr<detail::spot_context_state_t> source_lifetime;
    std::optional<fw::task_t<void>> publication;
    {
        // Occupy the existing multicast workers so the temporary call dies
        // before the worker can submit its frame. No timing wait is needed.
        const auto worker_count =
          std::max<std::size_t> (2, zlink::framework::runtime::available_processor_count ());
        std::latch finished (static_cast<std::ptrdiff_t> (worker_count));
        std::promise<void> release;
        const auto released = release.get_future ().share ();
        struct release_guard_t
        {
            std::promise<void> &release;
            std::latch &finished;
            std::ptrdiff_t remaining;
            ~release_guard_t ()
            {
                finished.count_down (remaining);
                release.set_value ();
                finished.wait ();
            }
        } guard{release, finished, static_cast<std::ptrdiff_t> (worker_count)};
        for (std::size_t index = 0; index < worker_count; ++index) {
            fw::publish_call_t occupied ([&finished, released] (const auto &) {
                released.wait ();
                finished.count_down ();
                return fw::result_t<void>::success ();
            });
            ASSERT_TRUE (occupied.async ().result ());
            --guard.remaining;
        }
        publication.emplace ([&] {
            auto source = std::make_shared<detail::spot_context_state_t> ();
            source->node = node;
            source->channel_runtime = node->channel_runtime;
            source_lifetime = source;
            auto publisher_context = detail::spot_context_access_t::create (source);
            return publisher_context.publish (channel, topic, event_t{1}).async ();
        }());
        EXPECT_FALSE (source_lifetime.expired ());
    }
    ASSERT_TRUE (publication->result ());
    std::size_t received = 0;
    const auto receive = [&] (const auto &owner, const auto &record,
                              std::vector<zlink::message_t> parts, auto permit) {
        ++received;
        auto header = fw::runtime::decode_mesh_record_header (record, parts, true, node->dispatch);
        EXPECT_TRUE (header) << (header.error () ? header.error ()->what () : "");
        if (!header)
            return;
        EXPECT_TRUE (runtime.dispatch_mesh_record (
          owner, record, parts, header.value (), provider, serializers, {}, nullptr,
          fw::runtime::handler_entry_t (record.before_application_handler, std::move (permit))));
    };
    // Submit/completion §6: source commit precedes target submission. Keep one
    // job waiting at the memory limit to expose that ordering without a timing wait.
    auto before_release = native->next_dispatch_activity_async ().result ();
    ASSERT_TRUE (before_release);
    EXPECT_FALSE (before_release.value ().first);
    ASSERT_TRUE (native->dispatch_ready (receive).result ());
    EXPECT_EQ (0u, received);
    held_supply->release_without_handler ();

    // Drive the receiver's existing activity protocol; the publish is submitted once.
    while (received == 0) {
        auto activity = native->next_dispatch_activity_async ().result ();
        ASSERT_TRUE (activity);
        if (!activity.value ().first)
            (void) native->wait_for_dispatch_activity (std::chrono::milliseconds{-1}, true,
                                                       activity.value ().second);
        ASSERT_TRUE (native->dispatch_ready (receive).result ());
    }
    EXPECT_EQ (1u, received);
    state->drain_serial ();
    EXPECT_EQ ((std::vector<std::string>{channel}), subscriber->channels);
    EXPECT_EQ ((std::vector<std::string>{topic}), subscriber->topics);
    EXPECT_EQ ((std::vector<int>{1}), subscriber->values);
    native->close ();
}

TEST_F (SpotSubscribe, ContextPublishChecksRelocationReadinessAtSubmission)
{
    state->channel_runtime = std::make_shared<detail::channel_runtime_state_t> ();
    state->channel_runtime->serializers = &serializers;
    state->relocation_coordination_mode =
      fw::spot_relocation_coordination_mode_t::application_signaled;
    state->relocation_boundary_active = true;
    state->serial_queue = std::make_shared<fw::runtime::serial_execution_queue_t> (
      *state->serial_executor, fw::runtime::serial_execution_queue_options_t{},
      fw::runtime::serial_execution_queue_t::error_handler_t{},
      fw::runtime::serial_lane_policy_t::spot_wide ());
    std::optional<fw::result_t<void>> result;
    const auto ran = state->run_serial_sync ("publish-after-relocation-ready", [&] {
        auto call = context.publish (channel, "runtime-topic", event_t{1});
        context.relocation_ready ().defer ();
        result = call.async ().result ();
    });
    state->complete_relocation_ready (fw::spot_relocation_ready_outcome_t::continued);
    state->serial_queue->drain ();
    ASSERT_TRUE (ran);
    ASSERT_TRUE (result);
    EXPECT_FALSE (*result);
    EXPECT_EQ (fw::framework_error_kind_t::invalid_operation, result->error_kind ());
}

TEST_F (SpotSubscribe, OtherChannelDoesNotInvokeSameTopic)
{
    const auto topic = std::string ("spot:") + std::to_string (7);
    subscribe (channel, topic);
    ASSERT_TRUE (deliver (other_channel, topic));
    EXPECT_TRUE (subscriber->channels.empty ());
}

TEST_F (SpotSubscribe, SameTopicRegistersIndependentlyOnTwoChannels)
{
    const auto topic = std::string ("spot:") + std::to_string (7);
    subscribe (channel, topic);
    context.handlers ().add_subscribe<&subscriber_t::receive_other> (other_channel, topic);
    ASSERT_TRUE (deliver (other_channel, topic));
    ASSERT_TRUE (deliver (channel, topic));
    EXPECT_EQ ((std::vector<std::string>{other_channel, channel}), subscriber->channels);
    EXPECT_EQ ((std::vector<std::string>{topic, topic}), subscriber->topics);
    EXPECT_EQ (1, subscriber->other_calls);
}

TEST_F (SpotSubscribe, WirePacketNameIsPartOfTheSubscriptionKey)
{
    const auto topic = std::string ("spot:") + std::to_string (7);
    subscribe (channel, topic);
    auto rejected = deliver (channel, topic, std::string (event_t::packet_name) + ".other");
    ASSERT_TRUE (rejected);
    EXPECT_FALSE (rejected.value ());
    EXPECT_TRUE (subscriber->channels.empty ());
    auto accepted = deliver (channel, topic);
    ASSERT_TRUE (accepted);
    EXPECT_TRUE (accepted.value ());
    EXPECT_EQ ((std::vector<std::string>{channel}), subscriber->channels);
    EXPECT_EQ ((std::vector<std::string>{topic}), subscriber->topics);
}

TEST_F (SpotSubscribe, DescriptorPreservesRegistrationAndRejectsEmptyChannel)
{
    const auto topic = std::string ("spot:") + std::to_string (7);
    EXPECT_THROW (subscribe ("", topic), fw::framework_exception_t);
    EXPECT_TRUE (context.handlers ().descriptors ().empty ());
    subscribe (channel, topic);
    const auto descriptors = context.handlers ().descriptors ();
    ASSERT_EQ (1u, descriptors.size ());
    EXPECT_EQ (channel, descriptors.front ().channel_name);
    EXPECT_EQ (topic, descriptors.front ().topic);
}

TEST_F (SpotSubscribe, DuplicateRegistrationIsRejected)
{
    const auto topic = std::string ("spot:") + std::to_string (7);
    subscribe (channel, topic);
    try {
        subscribe (channel, topic);
        FAIL () << "duplicate subscription accepted";
    }
    catch (const fw::framework_exception_t &error) {
        EXPECT_EQ (fw::framework_error_kind_t::invalid_operation, error.kind ());
    }
    EXPECT_EQ (1u, context.handlers ().descriptors ().size ());
}

void SpotSubscribe::verify_pre_ready (bool reject, bool fail_initialize)
{
    namespace host = fw::runtime::host;
    namespace mesh = fw::runtime::mesh;
    constexpr auto topic = "pre-ready";
    fw::logging_builder_t logging;
    logging.use_file ("pre-ready-multicast.flow").set_min_level (fw::log_level_t::debug);
    node->dispatch.message_flow (fw::message_flow_log_mode_t::detailed);
    detail::dispatch_options_access_t::set_logger (node->dispatch,
                                                   logging.create_logger ("pre-ready-multicast"));
    node->worker_executor = std::make_shared<fw::runtime::offload_executor_t> (1);
    node->channel_runtime = std::make_shared<detail::channel_runtime_state_t> ();
    node->channel_runtime->serializers = &serializers;
    auto native = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh =
        mesh::raw_mesh_node_options_t{
          .descriptor = {.mesh_name = "mesh",
                         .node_routing_id = zlink::routing_id_t::from ("publisher").to_bytes (),
                         .lifecycle_generation = 1,
                         .descriptor_revision = 1,
                         .advertised_endpoint = "tcp://127.0.0.1:0",
                         .channels = {{channel, 100}}},
          .dispatch = node->dispatch,
          .runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ()},
      .object_stable_types = {"framework.spot"}});
    native->start ();
    detail::spot_node_runtime_t runtime (node);
    runtime.attach_native_node (native);
    namespace stateful = fw::runtime::stateful;
    const stateful::object_ref_t reference{
      stateful::object_kind_t::user_spot, "pre-ready-spot", 7, 1, "mesh", "publisher"};
    const auto reservation =
      begin_reserved_object (native->objects (), reference, "framework.spot", {});
    ASSERT_TRUE (reservation.factory_owner);
    std::function<fw::task_t<void> (bool)> preparation_terminal;
    fw::task_completion_source_t<void> entered;
    auto started = entered.task ();
    fw::task_completion_source_t<fw::spot_create_response_t> release_create;
    fw::task_completion_source_t<void> release_initialize;
    std::shared_ptr<detail::spot_context_state_t> preparing;
    std::weak_ptr<subscriber_t> instance;
    auto received_calls = std::make_shared<std::atomic_size_t> (0);
    detail::spot_lifecycle_callbacks_t lifecycle;
    lifecycle.create_spot_context_instance = [&] (fw::spot_context_t value,
                                                  fw::service_provider_t &) {
        preparing = detail::spot_context_access_t::state (value);
        auto created = std::make_shared<subscriber_t> ();
        created->received_calls = received_calls;
        instance = created;
        // The public factory adapter calls Configure before returning the instance.
        value.handlers ().add_subscribe<&subscriber_t::receive> (channel, topic);
        return created;
    };
    lifecycle.on_create = [&] (void *, const zlink::message_t &, fw::serializer_registry_t &,
                               std::string_view) {
        if (!fail_initialize) {
            entered.complete (fw::result_t<void>::success ());
            return release_create.task ();
        }
        return fw::task_t<fw::spot_create_response_t> (
          fw::result_t<fw::spot_create_response_t>::success (
            fw::spot_create_response_t::accept ()));
    };
    lifecycle.on_initialize = [&] (void *) -> fw::task_t<void> {
        if (fail_initialize) {
            entered.complete (fw::result_t<void>::success ());
            co_await release_initialize.task ();
            throw std::runtime_error ("fixture initialization failure");
        }
        co_return;
    };
    node->spot_lifecycles.emplace ("pre-ready", std::move (lifecycle));
    node->spot_factories.emplace ("pre-ready", std::type_index (typeid (subscriber_t)));
    auto creating = std::async (std::launch::async, [&] {
        try {
            return runtime.get_or_create_spot (
              "pre-ready", fw::spot_id_t ("pre-ready-spot"), {}, reference.object_generation,
              reference.mesh_name, reference.authority_owner_generation, &preparation_terminal);
        }
        catch (const std::exception &error) {
            entered.complete (fw::result_t<void>::failure (
              fw::framework_error_kind_t::internal_failure, error.what ()));
            throw;
        }
    });
    const std::shared_ptr<void> release_on_exit (nullptr, [&] (void *) {
        release_create.complete (fw::result_t<fw::spot_create_response_t>::success (
          fw::spot_create_response_t::accept ()));
        release_initialize.complete (fw::result_t<void>::success ());
    });
    started.result ().value ();
    messaging::envelope_header_t header;
    header.kind = messaging::message_kind_t::publish;
    header.channel_name = channel;
    header.topic = topic;
    header.message_name = event_t::packet_name;
    header.content_type = messaging::envelope_codec_t::default_content_type;
    auto parts = messaging::envelope_codec_t{}.encode_raw_body_parts (
      header, zlink::message_t::from (std::string ("{\"value\":37}")));
    auto entry = native->entry_spot ();
    const auto published =
      entry.publish (channel, topic, std::move (parts).take_items ()).result ();
    std::size_t received = 0;
    const auto receive = [&] (const auto &owner, const auto &record,
                              std::vector<zlink::message_t> frames, auto permit) {
        ++received;
        auto decoded =
          fw::runtime::decode_mesh_record_header (record, frames, true, node->dispatch);
        EXPECT_TRUE (decoded);
        if (decoded)
            EXPECT_TRUE (runtime.dispatch_mesh_record (
              owner, record, frames, decoded.value (), provider, serializers, {}, nullptr,
              fw::runtime::handler_entry_t (record.before_application_handler,
                                            std::move (permit))));
    };
    const auto dispatched = native->dispatch_ready (receive).result ();
    EXPECT_FALSE (native->objects ().find (reference.kind, reference.key));
    const auto queued_before_ready =
      preparing->serial_queue->pending_count (fw::runtime::serial_work_lane_t::application);
    const auto calls_before_ready = received_calls->load (std::memory_order_acquire);
    release_create.complete (fw::result_t<fw::spot_create_response_t>::success (
      reject ? fw::spot_create_response_t::reject () : fw::spot_create_response_t::accept ()));
    release_initialize.complete (fw::result_t<void>::success ());
    bool initialization_failed = false;
    std::optional<detail::local_spot_create_result_t> created;
    try {
        created.emplace (creating.get ());
    }
    catch (const std::exception &error) {
        initialization_failed = true;
        EXPECT_NE (std::string::npos,
                   std::string (error.what ()).find ("fixture initialization failure"));
    }
    if (!reject && !fail_initialize && created) {
        EXPECT_FALSE (native->objects ().find (reference.kind, reference.key));
        EXPECT_EQ (0u, received_calls->load (std::memory_order_acquire));
        EXPECT_EQ (1u, preparing->serial_queue->pending_count (
                         fw::runtime::serial_work_lane_t::application));
        EXPECT_EQ (stateful::stateful_error_t::none,
                   native->objects ().commit_create (reservation.attempt));
        EXPECT_TRUE (preparation_terminal);
        if (preparation_terminal)
            EXPECT_TRUE (preparation_terminal (true).result ());
    }
    preparing->serial_queue->drain ();
    EXPECT_TRUE (published);
    EXPECT_TRUE (dispatched);
    EXPECT_EQ (1u, received);
    EXPECT_EQ (1u, queued_before_ready)
      << "received multicast must remain in the Spot application queue";
    EXPECT_EQ (0u, calls_before_ready);
    EXPECT_EQ (fail_initialize, initialization_failed);
    EXPECT_EQ (
      0u, preparing->serial_queue->pending_count (fw::runtime::serial_work_lane_t::application));
    EXPECT_EQ (0u, node->lane.run ([&] { return preparing->callback_depth; }).get ());
    if (reject || fail_initialize) {
        EXPECT_EQ (0u, received_calls->load (std::memory_order_acquire));
        EXPECT_TRUE (instance.expired ());
        EXPECT_TRUE (
          native->objects ().multicast_local_targets (channel, topic).result ().value ().empty ());
        EXPECT_FALSE (
          node->lane.run ([&] { return node->spot_contexts_by_id.contains ("pre-ready-spot"); })
            .get ());
        if (created)
            EXPECT_EQ (fw::spot_create_state_t::rejected, created->state);
    } else {
        EXPECT_EQ (1u, received_calls->load (std::memory_order_acquire));
        EXPECT_TRUE (
          node->lane.run ([&] { return node->spot_contexts_by_id.contains ("pre-ready-spot"); })
            .get ());
        EXPECT_EQ ((std::vector<int>{37}), instance.lock ()->values);
        EXPECT_TRUE (created);
        if (created)
            EXPECT_EQ (fw::spot_create_state_t::created, created->state);
    }
    preparing->spot_serial_executor->close ();
    native->close ();
}

TEST_F (SpotSubscribe, MulticastDuringCreationRunsExactlyOnceAfterReady)
{
    verify_pre_ready (false, false);
}
TEST_F (SpotSubscribe, MulticastDuringRejectedCreationIsReleasedWithoutHandler)
{
    verify_pre_ready (true, false);
}
TEST_F (SpotSubscribe, MulticastDuringFailedInitializationIsReleasedWithoutHandler)
{
    verify_pre_ready (false, true);
}

class membership_entry_t final : public fw::entry_spot_t<fw::actor_t>
{
  public:
    membership_entry_t (fw::entry_spot_context_t context, std::string subscription_channel) :
        _context (std::move (context)), _channel (std::move (subscription_channel))
    {
    }
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_subscribe<&membership_entry_t::receive> (_channel,
                                                                          "runtime-topic");
    }
    void receive (const event_t &) {}
    fw::task_t<void> on_actor_joined (fw::actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (fw::actor_t &) override { co_return; }

  private:
    fw::entry_spot_context_t _context;
    std::string _channel;
};

class membership_stop_service_t final : public fw::hosted_service_t
{
  public:
    membership_stop_service_t (fw::app_t &app, bool &started) : _app (app), _started (started) {}
    fw::task_t<void> start (fw::service_provider_t &) override
    {
        _started = true;
        _app.stop ();
        co_return;
    }
    void stop () noexcept override {}

  private:
    fw::app_t &_app;
    bool &_started;
};

TEST (SpotSubscriptionMembership, EntryActivationRejectsUnjoinedChannelBeforeHostStarts)
{
    for (const auto &subscription_channel : {std::string (channel), std::string (other_channel)}) {
        SCOPED_TRACE (subscription_channel);
        auto app = fw::app_t::create ();
        app.logging ().use_file ("spot-membership.flow").set_min_level (fw::log_level_t::debug);
        app.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
            options.configure_dispatch ().message_flow (fw::message_flow_log_mode_t::detailed);
            options.configure_locations ().owner_lease_renew_interval =
              std::chrono::milliseconds (10);
            options.configure_locations ().owner_lease_fencing_margin =
              zlink::framework::test::short_owner_lease_fencing_margin;
            options.add_location_store (
              std::make_shared<fw::runtime::in_memory_location_store_t> ());
            auto mesh = options.add_route_mesh ("membership");
            mesh.set_object_role (fw::object_role_t::server)
              .set_routing_id (zlink::routing_id_t::from ("membership-node"))
              .listen ("tcp://127.0.0.1:0")
              .add_entry_spot<membership_entry_t> ([&] (fw::entry_spot_context_t context) {
                  return std::make_shared<membership_entry_t> (std::move (context),
                                                               subscription_channel);
              });
            mesh.channel_name (channel).server ().set_weight (0);
        });
        bool started = false;
        app.add_hosted_service (std::make_unique<membership_stop_service_t> (app, started));
        const auto exit_code = app.run (0, nullptr);
        if (subscription_channel == channel) {
            EXPECT_EQ (0, exit_code);
            EXPECT_TRUE (started);
        } else {
            EXPECT_EQ (1, exit_code);
            EXPECT_FALSE (started);
        }
    }
}
TEST (SpotSubscriptionMembership, NativeRegistrationRejectsUnjoinedChannel)
{
    namespace host = fw::runtime::host;
    auto native = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
      .mesh = {.descriptor = {.mesh_name = "membership-native",
                              .node_routing_id =
                                zlink::routing_id_t::from ("membership-native").to_bytes (),
                              .lifecycle_generation = 1,
                              .descriptor_revision = 1,
                              .advertised_endpoint = "tcp://127.0.0.1:0",
                              .channels = {{channel, 0}}},
               .runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ()},
      .object_stable_types = {"framework.spot"}});
    native->start ();
    auto spot = native->get_or_create_spot ("subscriber");
    EXPECT_NO_THROW (spot.set_subscription (channel, "runtime-topic"));
    std::optional<fw::framework_error_kind_t> rejected;
    try {
        spot.set_subscription (other_channel, "runtime-topic");
    }
    catch (const fw::framework_exception_t &error) {
        rejected = error.kind ();
    }
    auto node =
      fw::test::runtime_failure_fixture<detail::spot_node_builder_state_t> ("membership-native");
    auto state = std::make_shared<detail::spot_context_state_t> ();
    state->node = node;
    auto attached = std::make_shared<host::spot_handle_t> (std::move (spot));
    state->native_spot = attached;
    auto context = detail::spot_context_access_t::create (state);
    context.handlers ().add_subscribe<&subscriber_t::receive> (channel, "runtime-topic");
    const auto descriptors_before = context.handlers ().descriptors ().size ();
    EXPECT_THROW (
      context.handlers ().add_subscribe<&subscriber_t::receive> (other_channel, "runtime-topic"),
      fw::framework_exception_t);
    EXPECT_EQ (descriptors_before, context.handlers ().descriptors ().size ());
    native->close ();
    EXPECT_EQ (fw::framework_error_kind_t::invalid_operation, rejected);
}

struct sub_turn_signal_t
{
    std::mutex mutex;
    std::condition_variable cv;
    bool set = false;

    void signal ()
    {
        {
            std::lock_guard lock (mutex);
            set = true;
        }
        cv.notify_all ();
    }

    bool is_set ()
    {
        std::lock_guard lock (mutex);
        return set;
    }

    void reset ()
    {
        std::lock_guard lock (mutex);
        set = false;
    }

    bool wait_for (std::chrono::milliseconds limit = std::chrono::seconds (5))
    {
        std::unique_lock lock (mutex);
        return cv.wait_for (lock, limit, [this] { return set; });
    }
};

struct sub_turn_probe_state_t
{
    std::weak_ptr<detail::spot_context_state_t> context_state;
    std::mutex events_mutex;
    std::vector<std::string> events;

    std::atomic<int> active_turns{0};
    std::atomic<int> max_concurrent_turns{0};
    std::atomic<bool> sub_owns_turn{false};
    std::atomic<bool> packet_owns_turn{false};
    std::atomic<bool> sub_finished{false};
    std::atomic<bool> packet_finished{false};
    std::atomic<bool> packet_saw_sub_finished{false};
    std::atomic<bool> timer_saw_sub_finished{false};
    std::atomic<bool> sub_saw_packet_finished{false};
    std::atomic<bool> hold_sub{false};
    std::atomic<bool> hold_packet{false};
    std::atomic<bool> sub_release_timed_out{false};
    std::atomic<bool> packet_release_timed_out{false};
    std::atomic<bool> call_defer_in_sub{false};
    std::atomic<bool> defer_threw{false};
    std::atomic<fw::framework_error_kind_t> defer_error{
      fw::framework_error_kind_t::internal_failure};
    std::atomic<int> ready_callback_count{0};

    sub_turn_signal_t sub_entered;
    sub_turn_signal_t sub_release;
    sub_turn_signal_t sub_done;
    sub_turn_signal_t packet_entered;
    sub_turn_signal_t packet_release;
    sub_turn_signal_t packet_done;
    sub_turn_signal_t timer_entered;
    sub_turn_signal_t timer_done;
    sub_turn_signal_t ready_completed;

    void release_all ()
    {
        sub_release.signal ();
        packet_release.signal ();
    }

    void record_event (std::string value)
    {
        std::lock_guard lock (events_mutex);
        events.push_back (std::move (value));
    }

    std::vector<std::string> snapshot_events ()
    {
        std::lock_guard lock (events_mutex);
        return events;
    }

    void enter_turn ()
    {
        const int now = active_turns.fetch_add (1, std::memory_order_acq_rel) + 1;
        int prev = max_concurrent_turns.load (std::memory_order_acquire);
        while (
          now > prev
          && !max_concurrent_turns.compare_exchange_weak (prev, now, std::memory_order_acq_rel)) {
        }
    }

    void leave_turn () { active_turns.fetch_sub (1, std::memory_order_acq_rel); }
};

struct sub_turn_fixture_guard_t
{
    std::shared_ptr<sub_turn_probe_state_t> probe;
    std::shared_ptr<detail::spot_node_builder_state_t> node;
    std::shared_ptr<detail::spot_context_state_t> case_state;
    std::shared_ptr<fw::runtime::offload_executor_t> exec;
    std::string registered_spot_id;

    ~sub_turn_fixture_guard_t ()
    {
        if (probe)
            probe->release_all ();
        if (case_state) {
            case_state->cancel_timers ();
            case_state->end_relocation_ready ();
            if (case_state->serial_queue)
                case_state->serial_queue->drain ();
        }
        if (node && !registered_spot_id.empty ()) {
            try {
                node->lane.run ([this] { node->spot_contexts_by_id.erase (registered_spot_id); })
                  .get ();
            }
            catch (...) {
            }
        }
        if (case_state) {
            case_state->lifecycle.on_relocation_ready_completed = {};
            case_state->spot_instance.reset ();
        }
        if (exec)
            exec->drain ();
    }
};

struct sub_turn_scope_t
{
    sub_turn_probe_state_t &probe;
    std::atomic<bool> &finished;
    sub_turn_signal_t &done;

    sub_turn_scope_t (sub_turn_probe_state_t &p, std::atomic<bool> &f, sub_turn_signal_t &d) :
        probe (p), finished (f), done (d)
    {
        probe.enter_turn ();
    }

    ~sub_turn_scope_t ()
    {
        probe.leave_turn ();
        finished.store (true, std::memory_order_release);
        done.signal ();
    }
};

struct turn_probe_spot_t
{
    std::shared_ptr<sub_turn_probe_state_t> probe;
    std::atomic<bool> ignored_finished{false};

    void on_sub (const event_t &)
    {
        sub_turn_scope_t scope (*probe, probe->sub_finished, probe->sub_done);
        const auto state = probe->context_state.lock ();
        probe->sub_owns_turn.store (state && state->owns_current_serial_turn (),
                                    std::memory_order_release);
        probe->sub_saw_packet_finished.store (
          probe->packet_finished.load (std::memory_order_acquire), std::memory_order_release);
        probe->record_event ("sub:entered");
        if (probe->call_defer_in_sub.load (std::memory_order_acquire) && state) {
            try {
                auto ctx = detail::spot_context_access_t::create (state);
                ctx.relocation_ready ().defer ();
            }
            catch (const fw::framework_exception_t &error) {
                probe->defer_threw.store (true, std::memory_order_release);
                probe->defer_error.store (error.kind (), std::memory_order_release);
            }
        }
        probe->sub_entered.signal ();
        if (probe->hold_sub.load (std::memory_order_acquire) && !probe->sub_release.wait_for ())
            probe->sub_release_timed_out.store (true, std::memory_order_release);
    }

    void on_packet (const event_t &)
    {
        sub_turn_scope_t scope (*probe, probe->packet_finished, probe->packet_done);
        const auto state = probe->context_state.lock ();
        probe->packet_owns_turn.store (state && state->owns_current_serial_turn (),
                                       std::memory_order_release);
        probe->packet_saw_sub_finished.store (probe->sub_finished.load (std::memory_order_acquire),
                                              std::memory_order_release);
        probe->packet_entered.signal ();
        if (probe->hold_packet.load (std::memory_order_acquire)
            && !probe->packet_release.wait_for ())
            probe->packet_release_timed_out.store (true, std::memory_order_release);
    }

    void on_timer ()
    {
        sub_turn_scope_t scope (*probe, ignored_finished, probe->timer_done);
        if (!probe->timer_entered.is_set ()) {
            probe->timer_saw_sub_finished.store (
              probe->sub_finished.load (std::memory_order_acquire), std::memory_order_release);
            probe->timer_entered.signal ();
        }
    }
};

struct turn_probe_timer_t
{
    fw::task_t<void> handle (turn_probe_spot_t &spot, const fw::timer_tick_t &)
    {
        spot.on_timer ();
        co_return;
    }
};

fw::task_t<void> signal_barrier_reached (std::shared_ptr<sub_turn_signal_t> reached)
{
    reached->signal ();
    co_return;
}

std::vector<zlink::message_t> make_sub_event_parts (const std::string &target_channel,
                                                    const std::string &topic)
{
    messaging::envelope_header_t header;
    header.kind = messaging::message_kind_t::publish;
    header.channel_name = target_channel;
    header.topic = topic;
    header.message_name = event_t::packet_name;
    header.content_type = messaging::envelope_codec_t::default_content_type;
    return messaging::envelope_codec_t{}
      .encode_raw_body_parts (header, zlink::message_t::from (std::string ("{\"value\":1}")))
      .take_items ();
}

struct dispatch_packet_result_t
{
    bool dispatched = false;
    bool terminal_deferred = false;
    std::shared_ptr<sub_turn_signal_t> done = std::make_shared<sub_turn_signal_t> ();
};

dispatch_packet_result_t
dispatch_spot_packet (const std::shared_ptr<detail::spot_node_builder_state_t> &target_node,
                      const std::shared_ptr<detail::spot_context_state_t> &target_state,
                      const std::string &payload_json,
                      fw::service_provider_t &target_provider,
                      fw::serializer_registry_t &target_serializers)
{
    dispatch_packet_result_t out;
    messaging::envelope_header_t header;
    header.kind = messaging::message_kind_t::command;
    header.channel_name = channel;
    header.message_name = event_t::packet_name;
    header.content_type = messaging::envelope_codec_t::default_content_type;
    auto parts = messaging::envelope_codec_t{}
                   .encode_raw_body_parts (header, zlink::message_t::from (payload_json))
                   .take_items ();
    fw::runtime::host::ready_record_t owner{.owner_kind = fw::runtime::host::owner_kind_t::spot,
                                            .domain =
                                              fw::runtime::host::ready_domain_t::application,
                                            .spot_id = std::string (target_state->spot_id)};
    fw::runtime::host::receive_record_t record{.kind = fw::runtime::host::record_kind_t::spot_send,
                                               .domain =
                                                 fw::runtime::host::ready_domain_t::application};
    auto decoded =
      fw::runtime::decode_mesh_record_header (record, parts, false, target_node->dispatch);
    if (!decoded || !decoded.value ())
        return out;
    out.dispatched =
      detail::spot_node_runtime_t (target_node)
        .dispatch_mesh_record (
          owner, record, parts, decoded.value (), target_provider, target_serializers,
          [done = out.done] { done->signal (); }, &out.terminal_deferred);
    return out;
}

bool wait_for_pending_application_work (const std::shared_ptr<detail::spot_context_state_t> &state,
                                        std::size_t baseline,
                                        const std::function<bool ()> &also_done)
{
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (std::chrono::steady_clock::now () < deadline) {
        if (also_done ()
            || state->serial_queue->pending_count (fw::runtime::serial_work_lane_t::application)
                 > baseline)
            return true;
        std::this_thread::yield ();
    }
    return false;
}

TEST_F (SpotSubscribe, SubscriptionTurnIsMutuallyExclusiveWithSpotHandlerAndTimer)
{
    constexpr auto topic = "turn-mx";
    auto probe = std::make_shared<sub_turn_probe_state_t> ();
    auto exec = std::make_shared<fw::runtime::offload_executor_t> (2, "sub-turn-mx");
    auto case_state = std::make_shared<detail::spot_context_state_t> ();
    fw::service_collection_t turn_services;
    turn_services.add_singleton<detail::actor_gateway_runtime_t> ();
    auto turn_provider = turn_services.build_provider ();
    sub_turn_fixture_guard_t guard{probe, node, case_state, exec, {}};
    case_state->node = node;
    case_state->spot_id = fw::spot_id_t ("sub-turn-mx");
    case_state->channel_runtime = std::make_shared<detail::channel_runtime_state_t> ();
    case_state->channel_runtime->serializers = &serializers;
    case_state->serial_executor = exec;
    case_state->serial_queue = std::make_shared<fw::runtime::serial_execution_queue_t> (
      *exec, fw::runtime::serial_execution_queue_options_t{},
      fw::runtime::serial_execution_queue_t::error_handler_t{},
      fw::runtime::serial_lane_policy_t::spot_wide ());
    auto spot = std::make_shared<turn_probe_spot_t> ();
    spot->probe = probe;
    case_state->spot_instance = spot;
    probe->context_state = case_state;
    auto case_context = detail::spot_context_access_t::create (case_state);
    case_context.handlers ().add_subscribe<&turn_probe_spot_t::on_sub> (channel, topic);
    case_context.handlers ().add_handler<&turn_probe_spot_t::on_packet> ();
    detail::spot_node_runtime_t (node).set_route_client (fw::route_client_t{});
    const auto spot_key = std::string (case_state->spot_id);
    node->lane
      .run ([&] {
          node->spot_contexts_by_id.emplace (spot_key,
                                             detail::spot_context_access_t::create (case_state));
      })
      .get ();
    guard.registered_spot_id = spot_key;

    // Direction A: active subscription blocks regular Spot handler and Spot timer.
    probe->hold_sub.store (true, std::memory_order_release);
    const auto parts = make_sub_event_parts (channel, topic);
    auto sub_a = detail::spot_node_runtime_t (node).dispatch_subscription (
      case_context, topic, parts, turn_provider, serializers);
    ASSERT_TRUE (sub_a && sub_a.value ());
    ASSERT_TRUE (probe->sub_entered.wait_for ());
    EXPECT_TRUE (probe->sub_owns_turn.load (std::memory_order_acquire));

    const auto pending_before_packet =
      case_state->serial_queue->pending_count (fw::runtime::serial_work_lane_t::application);
    auto packet_a =
      dispatch_spot_packet (node, case_state, "{\"value\":2}", turn_provider, serializers);
    ASSERT_TRUE (packet_a.dispatched);
    ASSERT_TRUE (packet_a.terminal_deferred);
    ASSERT_TRUE (wait_for_pending_application_work (
      case_state, pending_before_packet, [&] { return probe->packet_entered.is_set (); }));
    EXPECT_FALSE (probe->packet_entered.is_set ())
      << "Spot handler overlapped with active subscription turn";
    const auto pending_after_packet =
      case_state->serial_queue->pending_count (fw::runtime::serial_work_lane_t::application);
    ASSERT_GT (pending_after_packet, pending_before_packet);

    auto timer =
      case_context.add_timer<turn_probe_timer_t> ("sub-mx-timer", std::chrono::milliseconds (5));
    ASSERT_TRUE (wait_for_pending_application_work (
      case_state, pending_after_packet, [&] { return probe->timer_entered.is_set (); }));
    EXPECT_FALSE (probe->packet_entered.is_set ())
      << "Spot handler overlapped with active subscription turn";
    EXPECT_FALSE (probe->timer_entered.is_set ())
      << "Spot timer overlapped with active subscription turn";
    EXPECT_FALSE (probe->sub_done.is_set ())
      << "Subscription turn finished before explicit release";

    probe->sub_release.signal ();
    ASSERT_TRUE (probe->sub_done.wait_for ());
    ASSERT_TRUE (probe->packet_entered.wait_for ());
    ASSERT_TRUE (probe->packet_done.wait_for ());
    ASSERT_TRUE (packet_a.done->wait_for ());
    ASSERT_TRUE (probe->timer_entered.wait_for ());
    ASSERT_TRUE (probe->timer_done.wait_for ());
    const auto canceled = timer.cancel ().result_for (std::chrono::seconds (5));
    EXPECT_TRUE (canceled && *canceled);
    const auto sub_a_result = sub_a.value ()->result_for (std::chrono::seconds (5));
    ASSERT_TRUE (sub_a_result && *sub_a_result);
    EXPECT_FALSE (probe->sub_release_timed_out.load (std::memory_order_acquire));
    EXPECT_TRUE (probe->packet_owns_turn.load (std::memory_order_acquire));
    EXPECT_TRUE (probe->packet_saw_sub_finished.load (std::memory_order_acquire));
    EXPECT_TRUE (probe->timer_saw_sub_finished.load (std::memory_order_acquire));
    EXPECT_EQ (1, probe->max_concurrent_turns.load (std::memory_order_acquire));

    // Direction B: active regular Spot handler blocks subscription turn.
    probe->hold_sub.store (false, std::memory_order_release);
    probe->hold_packet.store (true, std::memory_order_release);
    probe->sub_finished.store (false, std::memory_order_release);
    probe->packet_finished.store (false, std::memory_order_release);
    probe->sub_release_timed_out.store (false, std::memory_order_release);
    probe->packet_release_timed_out.store (false, std::memory_order_release);
    probe->sub_entered.reset ();
    probe->sub_done.reset ();
    probe->packet_entered.reset ();
    probe->packet_done.reset ();
    probe->packet_release.reset ();

    auto packet_b =
      dispatch_spot_packet (node, case_state, "{\"value\":3}", turn_provider, serializers);
    ASSERT_TRUE (packet_b.dispatched);
    ASSERT_TRUE (packet_b.terminal_deferred);
    ASSERT_TRUE (probe->packet_entered.wait_for ());
    EXPECT_TRUE (probe->packet_owns_turn.load (std::memory_order_acquire));

    const auto pending_before_sub =
      case_state->serial_queue->pending_count (fw::runtime::serial_work_lane_t::application);
    auto sub_b = detail::spot_node_runtime_t (node).dispatch_subscription (
      case_context, topic, parts, provider, serializers);
    ASSERT_TRUE (sub_b && sub_b.value ());
    ASSERT_TRUE (wait_for_pending_application_work (case_state, pending_before_sub,
                                                    [&] { return probe->sub_entered.is_set (); }));
    EXPECT_FALSE (probe->sub_entered.is_set ())
      << "Subscription handler overlapped with active Spot handler turn";
    EXPECT_FALSE (probe->packet_done.is_set ())
      << "Spot handler turn finished before explicit release";

    probe->packet_release.signal ();
    ASSERT_TRUE (probe->packet_done.wait_for ());
    ASSERT_TRUE (packet_b.done->wait_for ());
    ASSERT_TRUE (probe->sub_entered.wait_for ());
    ASSERT_TRUE (probe->sub_done.wait_for ());
    const auto sub_b_result = sub_b.value ()->result_for (std::chrono::seconds (5));
    ASSERT_TRUE (sub_b_result && *sub_b_result);
    EXPECT_FALSE (probe->packet_release_timed_out.load (std::memory_order_acquire));
    EXPECT_TRUE (probe->sub_saw_packet_finished.load (std::memory_order_acquire));
    EXPECT_EQ (1, probe->max_concurrent_turns.load (std::memory_order_acquire));
}

TEST_F (SpotSubscribe,
        ApplicationSignaledSpotWideSubscriptionDeferHoldsReadinessAndRunsCompletionBeforeNext)
{
    constexpr auto topic = "sub-defer";
    auto probe = std::make_shared<sub_turn_probe_state_t> ();
    auto exec = std::make_shared<fw::runtime::offload_executor_t> (2, "sub-turn-defer");
    auto case_state = std::make_shared<detail::spot_context_state_t> ();
    sub_turn_fixture_guard_t guard{probe, node, case_state, exec, {}};
    case_state->node = node;
    case_state->spot_id = fw::spot_id_t ("sub-turn-defer");
    case_state->execution_mode = fw::user_spot_execution_mode_t::spot_wide;
    case_state->relocation_coordination_mode =
      fw::spot_relocation_coordination_mode_t::application_signaled;
    case_state->relocation_boundary_active = true;
    case_state->serial_executor = exec;
    case_state->serial_queue = std::make_shared<fw::runtime::serial_execution_queue_t> (
      *exec, fw::runtime::serial_execution_queue_options_t{},
      fw::runtime::serial_execution_queue_t::error_handler_t{},
      fw::runtime::serial_lane_policy_t::spot_wide ());
    case_state->lifecycle.on_relocation_ready_completed =
      [probe] (void *, const fw::spot_relocation_ready_completion_t &completion) {
          probe->ready_callback_count.fetch_add (1, std::memory_order_release);
          probe->record_event (completion.outcome == fw::spot_relocation_ready_outcome_t::continued
                                 ? "ready:continued"
                                 : "ready:relocated");
          probe->ready_completed.signal ();
      };
    auto spot = std::make_shared<turn_probe_spot_t> ();
    spot->probe = probe;
    case_state->spot_instance = spot;
    probe->context_state = case_state;
    probe->hold_sub.store (true, std::memory_order_release);
    probe->call_defer_in_sub.store (true, std::memory_order_release);
    auto case_context = detail::spot_context_access_t::create (case_state);
    case_context.handlers ().add_subscribe<&turn_probe_spot_t::on_sub> (channel, topic);

    const auto parts = make_sub_event_parts (channel, topic);
    auto submitted = detail::spot_node_runtime_t (node).dispatch_subscription (
      case_context, topic, parts, provider, serializers);
    ASSERT_TRUE (submitted && submitted.value ());
    ASSERT_TRUE (probe->sub_entered.wait_for ());
    EXPECT_TRUE (probe->sub_owns_turn.load (std::memory_order_acquire));
    EXPECT_FALSE (probe->defer_threw.load (std::memory_order_acquire));
    EXPECT_FALSE (probe->ready_completed.is_set ());

    std::shared_ptr<detail::deferred_barrier_t> barrier;
    detail::relocation_ready_phase_t phase = detail::relocation_ready_phase_t::unregistered;
    std::tie (phase, barrier) = node->lane
                                  .run ([&] {
                                      return std::make_pair (case_state->relocation_ready.phase,
                                                             case_state->relocation_ready.barrier);
                                  })
                                  .get ();
    ASSERT_EQ (detail::relocation_ready_phase_t::source_registered, phase);
    ASSERT_TRUE (barrier);

    auto next_ran = std::make_shared<sub_turn_signal_t> ();
    ASSERT_TRUE (case_state->try_post_serial ("next-after-defer", [probe, next_ran] {
        probe->record_event ("next");
        next_ran->signal ();
    }));
    EXPECT_FALSE (probe->sub_done.is_set ())
      << "Subscription turn finished before explicit release";

    probe->sub_release.signal ();
    ASSERT_TRUE (probe->sub_done.wait_for ());
    const auto submitted_result = submitted.value ()->result_for (std::chrono::seconds (5));
    ASSERT_TRUE (submitted_result && *submitted_result);
    EXPECT_FALSE (probe->sub_release_timed_out.load (std::memory_order_acquire));

    auto barrier_reached = std::make_shared<sub_turn_signal_t> ();
    auto barrier_task =
      barrier->run ([barrier_reached] { return signal_barrier_reached (barrier_reached); });
    ASSERT_TRUE (barrier_reached->wait_for ());
    const auto barrier_result = barrier_task.result_for (std::chrono::seconds (5));
    ASSERT_TRUE (barrier_result && *barrier_result);
    EXPECT_FALSE (probe->ready_completed.is_set ())
      << "relocation readiness must stay deferred until completed";
    EXPECT_FALSE (next_ran->is_set ())
      << "subsequent Spot work must wait behind deferred relocation readiness";

    case_state->complete_relocation_ready (fw::spot_relocation_ready_outcome_t::continued);
    ASSERT_TRUE (probe->ready_completed.wait_for ());
    ASSERT_TRUE (next_ran->wait_for ());
    case_state->serial_queue->drain ();
    EXPECT_EQ (1, probe->ready_callback_count.load (std::memory_order_acquire));
    EXPECT_EQ ((std::vector<std::string>{"sub:entered", "ready:continued", "next"}),
               probe->snapshot_events ());
}

TEST_F (SpotSubscribe, SubscriptionDeferRejectedForPerActorEntryAndInstanceSpots)
{
    struct reject_case_t
    {
        const char *name;
        fw::user_spot_execution_mode_t execution_mode;
        fw::spot_relocation_coordination_mode_t coordination_mode;
        detail::spot_lifecycle_domain_t domain;
    };
    const std::vector<reject_case_t> cases{
      {"spot_wide_framework_managed", fw::user_spot_execution_mode_t::spot_wide,
       fw::spot_relocation_coordination_mode_t::framework_managed,
       detail::spot_lifecycle_domain_t::user ()},
      {"per_actor_application_signaled", fw::user_spot_execution_mode_t::per_actor,
       fw::spot_relocation_coordination_mode_t::application_signaled,
       detail::spot_lifecycle_domain_t::user ()},
      {"entry_spot", fw::user_spot_execution_mode_t::spot_wide,
       fw::spot_relocation_coordination_mode_t::application_signaled,
       detail::spot_lifecycle_domain_t::entry ()},
      {"instance_spot", fw::user_spot_execution_mode_t::spot_wide,
       fw::spot_relocation_coordination_mode_t::application_signaled,
       detail::spot_lifecycle_domain_t::instance ()}};

    for (const auto &entry : cases) {
        SCOPED_TRACE (entry.name);
        const auto topic = std::string ("defer-reject:") + entry.name;
        auto probe = std::make_shared<sub_turn_probe_state_t> ();
        auto exec = std::make_shared<fw::runtime::offload_executor_t> (2, "sub-defer-reject");
        auto case_state = std::make_shared<detail::spot_context_state_t> ();
        sub_turn_fixture_guard_t guard{probe, node, case_state, exec, {}};
        case_state->node = node;
        case_state->spot_id = fw::spot_id_t (std::string ("sub-reject-") + entry.name);
        case_state->execution_mode = entry.execution_mode;
        case_state->relocation_coordination_mode = entry.coordination_mode;
        case_state->lifecycle_domain = entry.domain;
        case_state->serial_executor = exec;
        case_state->serial_queue = std::make_shared<fw::runtime::serial_execution_queue_t> (
          *exec, fw::runtime::serial_execution_queue_options_t{},
          fw::runtime::serial_execution_queue_t::error_handler_t{},
          entry.execution_mode == fw::user_spot_execution_mode_t::per_actor
            ? fw::runtime::serial_lane_policy_t::per_actor_spot ()
            : fw::runtime::serial_lane_policy_t::spot_wide ());
        case_state->lifecycle.on_relocation_ready_completed =
          [probe] (void *, const fw::spot_relocation_ready_completion_t &) {
              probe->ready_callback_count.fetch_add (1, std::memory_order_release);
          };
        auto spot = std::make_shared<turn_probe_spot_t> ();
        spot->probe = probe;
        case_state->spot_instance = spot;
        probe->context_state = case_state;
        probe->call_defer_in_sub.store (true, std::memory_order_release);
        auto case_context = detail::spot_context_access_t::create (case_state);
        case_context.handlers ().add_subscribe<&turn_probe_spot_t::on_sub> (channel, topic);

        const auto parts = make_sub_event_parts (channel, topic);
        auto submitted = detail::spot_node_runtime_t (node).dispatch_subscription (
          case_context, topic, parts, provider, serializers);
        ASSERT_TRUE (submitted && submitted.value ());
        ASSERT_TRUE (probe->sub_done.wait_for ());
        const auto submitted_result = submitted.value ()->result_for (std::chrono::seconds (5));
        ASSERT_TRUE (submitted_result && *submitted_result);
        EXPECT_TRUE (probe->sub_owns_turn.load (std::memory_order_acquire));
        EXPECT_TRUE (probe->defer_threw.load (std::memory_order_acquire));
        EXPECT_EQ (fw::framework_error_kind_t::invalid_operation,
                   probe->defer_error.load (std::memory_order_acquire));
        EXPECT_EQ (0, probe->ready_callback_count.load (std::memory_order_acquire));
    }
}
} // namespace
