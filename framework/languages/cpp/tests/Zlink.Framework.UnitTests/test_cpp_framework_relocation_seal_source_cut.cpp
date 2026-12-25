/* SPDX-License-Identifier: Elastic-2.0 */
#include "mailbox_claim_fixture.hpp"
#include "../support/telemetry_observation.hpp"
#include "../support/stateful_object_sync.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/exception_payload.hpp"
#include "../support/manual_internal_scheduler.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "../support/stateful_ingress_fixture.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <tuple>
#include <string>
#include <utility>
#include <type_traits>
#include <variant>
#include <vector>
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/relocation_seal_execution_fixture.hpp"
#include "../support/relocation_seal_native_records.hpp"

using namespace framework_relocation_seal_fixture;

using zlink::framework::test::begin_reserved_object;

using namespace zlink::framework;

using namespace zlink::framework::detail;

namespace host = zlink::framework::runtime::host;

namespace mesh = zlink::framework::runtime::mesh;

namespace protocol = zlink::framework::runtime::protocol;

namespace stateful = zlink::framework::runtime::stateful;

TEST (FrameworkRelocationSealContract, sealed_scheduled_timer_keeps_pending_count_without_failure)
{
    auto context = std::make_shared<spot_context_state_t> ();
    context->node = zlink::framework::test::runtime_failure_fixture<spot_node_builder_state_t> (
      "sealed-timer-node");
    auto executor = std::make_shared<runtime::offload_executor_t> (1);
    context->serial_executor = executor;
    context->serial_queue = std::make_shared<runtime::serial_execution_queue_t> (
      *executor, runtime::serial_execution_queue_options_t{});
    serializer_registry_t serializers;
    context->channel_runtime = std::make_shared<channel_runtime_state_t> ();
    context->channel_runtime->serializers = &serializers;
    context->spot_instance = std::make_shared<int> (1);
    auto timer = std::make_shared<timer_state_t> ();
    timer->name = "pending-sealed-tick";
    timer->period = std::chrono::milliseconds (1);
    auto handler = std::make_shared<int> (1);
    timer->handler_instance = handler;
    std::vector<timer_tick_t> delivered;
    timer->handler_invoker = [&] (void *, void *, serializer_registry_t &,
                                  const timer_tick_t &tick) -> task_t<zlink::message_t> {
        delivered.push_back (tick);
        co_return zlink::message_t{};
    };
    context->node->lane.run ([&] { context->admission_sealed = true; }).get ();
    timer_runtime_t::post_fire_count (context, timer, context->serial_queue, 1);
    timer_runtime_t::post_fire_count (context, timer, context->serial_queue, 1);
    context->drain_serial ();
    EXPECT_TRUE (delivered.empty ());
    EXPECT_EQ (timer->pending_fire_count, 2u);
    EXPECT_EQ (timer->delivery_index, 0u);
    EXPECT_TRUE (timer->failure_events.empty ());

    context->node->lane.run ([&] { context->admission_sealed = false; }).get ();
    timer_runtime_t::post_fire_count (context, timer, context->serial_queue, 0);
    context->drain_serial ();
    ASSERT_EQ (delivered.size (), 1u);
    EXPECT_EQ (delivered.front ().delivery_index, 1u);
    EXPECT_EQ (delivered.front ().scheduled_index, 2u);
    EXPECT_EQ (delivered.front ().skipped_ticks, 1u);
    EXPECT_EQ (timer->pending_fire_count, 0u);
    EXPECT_TRUE (timer->failure_events.empty ());
}

// Relocation flow §4.2: a due fire is application work of the Spot. The sealed queue holds none,
// the timer keeps the count, and the source that keeps its owner delivers it.
TEST (FrameworkRelocationSealContract, relocation_seal_returns_due_fires_to_their_timer)
{
    using runtime::serial_work_lane_t;
    auto context = std::make_shared<spot_context_state_t> ();
    context->node = zlink::framework::test::runtime_failure_fixture<spot_node_builder_state_t> (
      "relocating-timer-node");
    auto executor = std::make_shared<runtime::offload_executor_t> (1);
    context->serial_executor = executor;
    context->serial_queue = std::make_shared<runtime::serial_execution_queue_t> (
      *executor, runtime::serial_execution_queue_options_t{});
    serializer_registry_t serializers;
    context->channel_runtime = std::make_shared<channel_runtime_state_t> ();
    context->channel_runtime->serializers = &serializers;
    context->spot_instance = std::make_shared<int> (1);
    auto timer = std::make_shared<timer_state_t> ();
    timer->name = "relocating-tick";
    timer->period = std::chrono::milliseconds (1);
    auto handler = std::make_shared<int> (1);
    timer->handler_instance = handler;
    std::vector<timer_tick_t> delivered;
    timer->handler_invoker = [&] (void *, void *, serializer_registry_t &,
                                  const timer_tick_t &tick) -> task_t<zlink::message_t> {
        delivered.push_back (tick);
        co_return zlink::message_t{};
    };
    (void) context->timers.push_back (timer);
    const auto &queue = context->serial_queue;
    queue->set_application_start_policy ([] (const auto &) { return false; });
    timer_runtime_t::post_fire_count (context, timer, {}, 1);
    ASSERT_EQ (queue->pending_count (serial_work_lane_t::application), 1u);
    ASSERT_TRUE (context->has_active_callback ());

    auto binding = std::make_shared<stateful::relocation_seal_binding_t> ();
    const auto suffix =
      queue
        ->take_application_suffix ([&] { binding->bound.store (true, std::memory_order_release); },
                                   {}, binding)
        .result ()
        .value ();
    EXPECT_TRUE (suffix.empty ());
    EXPECT_TRUE (binding->bound.load (std::memory_order_acquire));
    queue->set_application_start_policy ({});
    timer_runtime_t::post_fire_count (context, timer, {}, 1);
    context->drain_serial ();
    EXPECT_TRUE (delivered.empty ());
    EXPECT_EQ (queue->pending_count (), 0u);
    EXPECT_EQ (timer->pending_fire_count, 2u);
    EXPECT_FALSE (timer->pending_fire);
    EXPECT_FALSE (context->has_active_callback ()) << "a returned fire must hold no claim";

    ASSERT_TRUE (queue->release_relocation_seal (binding).result ().value ());
    timer_runtime_t::post_pending (context);
    context->drain_serial ();
    ASSERT_EQ (delivered.size (), 1u);
    EXPECT_EQ (delivered.front ().delivery_index, 1u);
    EXPECT_EQ (delivered.front ().scheduled_index, 2u);
    EXPECT_EQ (timer->pending_fire_count, 0u);
    EXPECT_TRUE (timer->failure_events.empty ());
}

// The queue refuses a due fire, and its owner opens it again before the refused submission has
// returned the claim. The kept count is then submitted once, by one of the two.
TEST (FrameworkRelocationSealContract, reopening_meets_the_claim_of_a_refused_fire)
{
    auto context = std::make_shared<spot_context_state_t> ();
    context->node = zlink::framework::test::runtime_failure_fixture<spot_node_builder_state_t> (
      "reopening-timer-node");
    auto executor = std::make_shared<runtime::offload_executor_t> (1);
    context->serial_executor = executor;
    context->serial_queue = std::make_shared<runtime::serial_execution_queue_t> (
      *executor, runtime::serial_execution_queue_options_t{});
    serializer_registry_t serializers;
    context->channel_runtime = std::make_shared<channel_runtime_state_t> ();
    context->channel_runtime->serializers = &serializers;
    context->spot_instance = std::make_shared<int> (1);
    auto timer = std::make_shared<timer_state_t> ();
    timer->name = "reopened-tick";
    timer->period = std::chrono::milliseconds (1);
    auto handler = std::make_shared<int> (1);
    timer->handler_instance = handler;
    std::vector<timer_tick_t> delivered;
    timer->handler_invoker = [&] (void *, void *, serializer_registry_t &,
                                  const timer_tick_t &tick) -> task_t<zlink::message_t> {
        delivered.push_back (tick);
        co_return zlink::message_t{};
    };
    (void) context->timers.push_back (timer);
    const auto firing = std::this_thread::get_id ();
    std::atomic_bool refuses{false};
    // The queue asks this policy once the timer has its claim. The answer refuses the fire, and
    // the owner reopens the queue before the answer reaches the timer.
    context->serial_queue->set_execution_policy ([&] {
        if (std::this_thread::get_id () != firing || context->node->lane.is_on_lane ()
            || !refuses.exchange (false))
            return true;
        timer_runtime_t::post_pending (context);
        return false;
    });
    context->drain_serial ();
    refuses = true;
    timer_runtime_t::post_fire_count (context, timer, {}, 1);
    EXPECT_FALSE (refuses.load ()) << "the queue must have refused the fire";
    context->drain_serial ();
    EXPECT_EQ (delivered.size (), 1u) << "the refused fire must run without a later one";
    EXPECT_EQ (timer->pending_fire_count, 0u);
    EXPECT_FALSE (timer->pending_fire);
    EXPECT_FALSE (context->has_active_callback ());
    EXPECT_TRUE (timer->failure_events.empty ());
    context->serial_queue->set_execution_policy (std::function<bool ()>{});
    context->drain_serial ();
}

// Relocation flow §4.2: every accepted item leaves with the cut. The cut does not run while the
// Spot or one of its Actors holds an item that cannot leave, and that item keeps its place.
TEST (FrameworkRelocationSealContract, relocation_cut_refuses_work_that_cannot_leave)
{
    using namespace zlink::framework::runtime;
    for (const int placement : {0, 1, 2}) {
        SCOPED_TRACE (placement);
        zlink::framework::test::manual_internal_scheduler_t worker;
        auto gate = std::make_shared<serial_execution_queue_t> (
          worker, serial_execution_queue_options_t{}, serial_execution_queue_t::error_handler_t{},
          serial_lane_policy_t::spot_wide ());
        auto actor = std::make_shared<serial_execution_queue_t> (worker);
        actor->attach_spot_gate (gate);
        std::vector<int> ran;
        const auto post = [&] (serial_execution_queue_t &queue, int item, bool movable) {
            serial_work_options_t options;
            if (movable) {
                options.application_record = std::make_shared<serial_application_record_t> ();
                options.application_record->payload ().emplace ();
            }
            return queue.try_post (
              "item", [&ran, item] { ran.push_back (item); }, std::move (options));
        };
        gate->set_application_start_policy ([] (const auto &) { return false; });
        ASSERT_TRUE (post (*gate, 1, true));
        if (placement == 1)
            ASSERT_TRUE (post (*actor, 2, false));
        ASSERT_TRUE (post (*gate, 3, true));
        worker.run_all ();
        auto binding = std::make_shared<stateful::relocation_seal_binding_t> ();
        bool cut_ran = false;
        auto cut = gate->take_application_suffix (
          [&] { binding->bound.store (true, std::memory_order_release); },
          [&] (const std::function<bool ()> &step) {
              cut_ran = true;
              // Work accepted until the step runs is part of its decision.
              if (placement == 0)
                  EXPECT_TRUE (post (*gate, 2, false));
              if (placement == 2)
                  EXPECT_TRUE (std::async (std::launch::async, [&] {
                                   return post (*actor, 2, false);
                               }).get ());
              return step ();
          },
          binding);
        worker.run_until (cut);
        EXPECT_TRUE (cut.result ().value ().empty ());
        EXPECT_TRUE (cut_ran);
        EXPECT_FALSE (binding->bound.load (std::memory_order_acquire));
        EXPECT_FALSE (gate->relocation_sealed ());
        gate->set_application_start_policy ({});
        worker.run_all ();
        EXPECT_EQ (ran, placement == 1 ? (std::vector<int>{1, 2, 3}) : (std::vector<int>{1, 3, 2}));
        gate->drain ();
        actor.reset ();
        worker.run_all ();
    }
}

TEST (FrameworkRelocationSealContract, relocation_cut_refreshes_late_actor_registration)
{
    using namespace zlink::framework::runtime;
    for (const bool has_bound_work : {false, true}) {
        SCOPED_TRACE (has_bound_work);
        zlink::framework::test::manual_internal_scheduler_t worker;
        auto gate = std::make_shared<serial_execution_queue_t> (
          worker, serial_execution_queue_options_t{}, serial_execution_queue_t::error_handler_t{},
          serial_lane_policy_t::spot_wide ());
        auto actor = std::make_shared<serial_execution_queue_t> (worker);
        auto binding = std::make_shared<stateful::relocation_seal_binding_t> ();
        bool cut_succeeded = false;
        auto cut = gate->take_application_suffix (
          [&] { binding->bound.store (true, std::memory_order_release); },
          [&] (const std::function<bool ()> &step) {
              actor->attach_spot_gate (gate);
              if (has_bound_work)
                  EXPECT_TRUE (actor->try_post ("bound work", [] {}));
              cut_succeeded = step ();
              return cut_succeeded;
          },
          binding);
        worker.run_until (cut);
        EXPECT_TRUE (cut.result ().value ().empty ());
        EXPECT_EQ (cut_succeeded, !has_bound_work);
        EXPECT_EQ (gate->relocation_sealed (), !has_bound_work);
        if (cut_succeeded) {
            auto released = gate->release_relocation_seal (binding);
            worker.run_until (released);
            EXPECT_TRUE (released.result ().value ());
        }
        worker.run_all ();
        gate->drain ();
        actor.reset ();
        worker.run_all ();
    }
}

// The same seal admission applies to Actors inside and outside the cut inventory.
TEST (FrameworkRelocationSealContract, sealed_gate_rejects_recordless_actor_work_until_reopen)
{
    using namespace zlink::framework::runtime;
    zlink::framework::test::manual_internal_scheduler_t worker;
    auto gate = std::make_shared<serial_execution_queue_t> (
      worker, serial_execution_queue_options_t{}, serial_execution_queue_t::error_handler_t{},
      serial_lane_policy_t::spot_wide ());
    auto member = std::make_shared<serial_execution_queue_t> (worker);
    auto other = std::make_shared<serial_execution_queue_t> (worker);
    member->attach_spot_gate (gate);
    other->attach_spot_gate (gate);
    auto binding = std::make_shared<stateful::relocation_seal_binding_t> ();
    auto sealing = gate->take_application_suffix (
      [&] { binding->bound.store (true, std::memory_order_release); }, {}, binding);
    worker.run_until (sealing);
    ASSERT_TRUE (gate->relocation_sealed ());
    auto cut = member->take_application_suffix ({}, {}, binding);
    worker.run_until (cut);
    ASSERT_TRUE (cut.result ().value ().empty ());

    int application = 0, lifecycle = 0;
    for (const auto &actor : {member, other}) {
        EXPECT_TRUE (actor->relocation_sealed ());
        EXPECT_FALSE (actor->try_post ("recordless", [&] { ++application; }));
        serial_work_options_t returned;
        returned.application_record = std::make_shared<serial_application_record_t> ();
        returned.application_record->payload ().emplace ();
        EXPECT_TRUE (actor->try_post ("returned", [&] { ++application; }, std::move (returned)));
        serial_work_options_t control;
        control.lane = serial_work_lane_t::lifecycle;
        EXPECT_TRUE (actor->try_post ("lifecycle", [&] { ++lifecycle; }, std::move (control)));
    }
    worker.run_all ();
    EXPECT_EQ (application, 0);
    EXPECT_EQ (lifecycle, 2);

    auto released = gate->release_relocation_seal (binding);
    worker.run_until (released);
    ASSERT_TRUE (released.result ().value ());
    for (const auto &actor : {member, other})
        EXPECT_TRUE (actor->try_post ("recordless", [&] { ++application; }));
    worker.run_all ();
    EXPECT_EQ (application, 4);
    gate->drain ();
    member.reset ();
    other.reset ();
    worker.run_all ();
}

// Handler turn and execution gate: a queue starts the item it selected. Whether an item may start
// can change at any time, so the queue does not ask again before it takes the item.
TEST (FrameworkRelocationSealContract, queue_starts_the_item_it_selected)
{
    using namespace zlink::framework::runtime;
    for (const bool shared : {false, true})
        for (int allowed = 0; allowed != 8; ++allowed) {
            SCOPED_TRACE (testing::Message () << "shared=" << shared << " allowed=" << allowed);
            zlink::framework::test::manual_internal_scheduler_t worker;
            auto queue = std::make_shared<serial_execution_queue_t> (
              worker, serial_execution_queue_options_t{},
              serial_execution_queue_t::error_handler_t{},
              shared ? serial_lane_policy_t::spot_wide ()
                     : serial_lane_policy_t::per_actor_spot ());
            int asked = 0, ran = 0;
            queue->set_application_start_policy ([&] (const auto &) { return ++asked <= allowed; });
            worker.run_all ();
            ASSERT_TRUE (queue->try_post ("item", [&ran] { ++ran; }));
            worker.run_all ();
            queue->set_application_start_policy ({});
            worker.run_all ();
            EXPECT_EQ (ran, 1);
            EXPECT_EQ (queue->pending_count (), 0u);
            queue->drain ();
            worker.run_all ();
        }
}

TEST (FrameworkRelocationSealContract, shared_actor_relinks_lifecycle_when_take_is_empty)
{
    using namespace zlink::framework::runtime;
    for (int allowed = 0; allowed != 16; ++allowed) {
        SCOPED_TRACE (allowed);
        zlink::framework::test::manual_internal_scheduler_t worker;
        auto gate = std::make_shared<serial_execution_queue_t> (
          worker, serial_execution_queue_options_t{}, serial_execution_queue_t::error_handler_t{},
          serial_lane_policy_t::spot_wide ());
        auto actor = std::make_shared<serial_execution_queue_t> (
          worker, serial_execution_queue_options_t{.lifecycle_burst_limit = 1});
        actor->attach_spot_gate (gate);
        int asked = 0, lifecycle = 0;
        actor->set_application_start_policy (
          [&] (const auto &) { return lifecycle == 0 || ++asked <= allowed; });
        serial_work_options_t control;
        control.lane = serial_work_lane_t::lifecycle;
        ASSERT_TRUE (actor->try_post ("first lifecycle", [&] { ++lifecycle; }, control));
        ASSERT_TRUE (actor->try_post ("application", [] {}));
        ASSERT_TRUE (
          actor->try_post ("second lifecycle", [&] { ++lifecycle; }, std::move (control)));
        worker.run_all ();
        EXPECT_EQ (lifecycle, 2);

        actor->set_application_start_policy ({});
        worker.run_all ();
        gate->drain ();
        actor.reset ();
        worker.run_all ();
    }
}

// Relocation flow §4.4: a publish that waits in the Spot's queue leaves in its place, and a sealed
// queue gives a later one back to the relocation.
TEST (FrameworkRelocationSealContract, relocation_cut_takes_a_queued_publish_in_its_place)
{
    for (const bool fails : {false, true}) {
        SCOPED_TRACE (fails);
        using namespace zlink::framework::runtime;
        struct publish_t final : relocatable_work_t
        {
            std::shared_ptr<serial_application_record_t> leave () const override
            {
                if (fails)
                    throw std::runtime_error ("publish cannot leave");
                return record;
            }
            void finish_leave () override { ++finished; }
            bool fails = false;
            int finished = 0;
            std::shared_ptr<serial_application_record_t> record =
              std::make_shared<serial_application_record_t> ();
        };
        zlink::framework::test::manual_internal_scheduler_t worker;
        auto gate = std::make_shared<serial_execution_queue_t> (
          worker, serial_execution_queue_options_t{}, serial_execution_queue_t::error_handler_t{},
          serial_lane_policy_t::spot_wide ());
        gate->set_application_start_policy ([] (const auto &) { return false; });
        std::vector<int> ran;
        int next = 0;
        const auto post = [&] (std::shared_ptr<serial_application_record_t> record,
                               std::shared_ptr<relocatable_work_t> publish) {
            serial_work_options_t options;
            options.application_record = std::move (record);
            options.relocatable = std::move (publish);
            return gate->try_post (
              "item", [&ran, item = ++next] { ran.push_back (item); }, std::move (options));
        };
        const auto first = std::make_shared<serial_application_record_t> ();
        const auto last = std::make_shared<serial_application_record_t> ();
        const auto publish = std::make_shared<publish_t> ();
        publish->fails = fails;
        ASSERT_TRUE (post (first, nullptr));
        ASSERT_TRUE (post (nullptr, publish));
        ASSERT_TRUE (post (last, nullptr));
        worker.run_all ();
        auto binding = std::make_shared<stateful::relocation_seal_binding_t> ();
        auto cut = gate->take_application_suffix (
          [&] { binding->bound.store (true, std::memory_order_release); },
          [] (const std::function<bool ()> &step) { return step (); }, binding);
        worker.run_until (cut);
        if (fails) {
            EXPECT_TRUE (cut.result ().value ().empty ());
            EXPECT_FALSE (binding->bound.load (std::memory_order_acquire));
            EXPECT_FALSE (gate->relocation_sealed ());
            EXPECT_EQ (publish->finished, 0);
            gate->set_application_start_policy ({});
            worker.run_all ();
            EXPECT_EQ (ran, (std::vector<int>{1, 2, 3}));
            gate->drain ();
            continue;
        }
        EXPECT_EQ (cut.result ().value (),
                   (std::vector<std::shared_ptr<serial_application_record_t>>{
                     first, publish->record, last}));
        EXPECT_EQ (publish->finished, 1) << "the original ends once";
        EXPECT_FALSE (post (nullptr, std::make_shared<publish_t> ()));
        gate->set_application_start_policy ({});
        auto released = gate->release_relocation_seal (binding);
        worker.run_until (released);
        ASSERT_TRUE (released.result ().value ());
        EXPECT_TRUE (post (nullptr, std::make_shared<publish_t> ()));
        worker.run_all ();
        EXPECT_EQ (ran, (std::vector<int>{5}));
        gate->drain ();
    }
}

// Relocation flow §4.2, §4.4: the cut takes the publishes and messages that the Spot's mailbox
// holds in one accepted order, and counts none of them as waiting on this host.
TEST (FrameworkRelocationSealContract, relocation_cut_takes_mailbox_publishes_in_accepted_order)
{
    using namespace zlink::framework::runtime;
    auto host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("\x01"),
        .runtime_failures = std::make_shared<runtime_failure_collector_t> ()}});
    const auto lease = std::make_shared<const location_owner_token_t> (
      location_owner_token_t{"relocating-owner", 3});
    host->configure_stateful_dispatch ([lease] { return lease; });
    const stateful::object_ref_t spot{
      stateful::object_kind_t::user_spot, "publish-spot", 1, 1, "mesh", "source"};
    const auto created = begin_reserved_object (host->objects (), spot, "room", {});
    ASSERT_EQ (host->objects ().commit_create (created.attempt), stateful::stateful_error_t::none);
    auto &mailbox = host->transport ().mailbox ();
    int waiting = 0;
    mailbox.bind_application_dispatch ([&] (auto &) { ++waiting; }, [] (const auto &) {}, {},
                                       [&] { --waiting; });
    const auto publish = [&] (std::string topic) {
        host::local_application_dispatch_t dispatch;
        dispatch.owner.owner_kind = host::owner_kind_t::spot;
        dispatch.owner.spot_id = spot.key;
        dispatch.record.kind = host::record_kind_t::spot_multicast;
        dispatch.record.channel_name = "events";
        dispatch.record.topic = std::move (topic);
        dispatch.record.spot_route = protocol::spot_route_fence_t{spot.key, 1, {1}, 1, 1, 3};
        dispatch.parts.push_back (zlink::message_t::from ("published"));
        mesh::service_mailbox_record_t record;
        record.owner = mesh::service_mailbox_t::application_owner (dispatch.owner);
        record.domain = mesh::service_mailbox_domain_t::application;
        record.application.emplace (std::move (dispatch));
        return mailbox.try_enqueue (std::move (record));
    };
    ASSERT_TRUE (publish ("first"));
    auto message = native_spot_record (*host, spot, 1, std::nullopt);
    message.source_original = mesh::local_request_source_t{lease, nullptr};
    ASSERT_TRUE (mailbox.try_enqueue (std::move (message)));
    ASSERT_TRUE (publish ("last"));
    ASSERT_EQ (waiting, 3);

    const auto sealed = host->objects ().try_seal_relocation_aggregate ({spot}).result ().value ();
    ASSERT_EQ (sealed.error, stateful::stateful_error_t::none);
    EXPECT_EQ (waiting, 0);
    std::vector<std::string> saved;
    for (const auto &turn : sealed.seal.participants.front ().pending_application) {
        ASSERT_TRUE (turn.frozen_record);
        const auto record = protocol::project_saved_record (*turn.frozen_record);
        const bool published = record.kind == protocol::frozen_record_kind_t::spot_multicast;
        saved.push_back (published ? record.topic : "message");
        if (!published)
            continue;
        EXPECT_EQ (record.source, (protocol::request_source_fence_t{"relocating-owner", 3, {1}, 1}))
          << "the relocating host is the source";
        EXPECT_FALSE (record.reply_route_id);
        ASSERT_TRUE (record.application);
        const auto parts = protocol::decode_application_parts (*record.application);
        ASSERT_EQ (parts.size (), 1u);
        EXPECT_EQ (parts.front ().to_string (), "published");
    }
    EXPECT_EQ (saved, (std::vector<std::string>{"first", "message", "last"}));
    mailbox.bind_application_dispatch ({}, {});
    ASSERT_EQ (
      host->objects ().abort_relocation_before_cutover (sealed.seal.token).result ().value (),
      stateful::stateful_error_t::none);
    host->close ();
}

// Relocation flow §4.2, §4.4: the mailbox accepted a publish that its consumer still carries to
// the Spot's queue. The cut waits for it, and it precedes the later publishes.
TEST (FrameworkRelocationSealContract, relocation_cut_waits_for_a_publish_on_its_way_to_the_queue)
{
    using namespace zlink::framework::runtime;
    using access_t = host::public_host_runtime_test_access_t;
    const auto local = test_descriptor ("source");
    auto host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = local,
        .runtime_failures = std::make_shared<runtime_failure_collector_t> ()}});
    zlink::framework::test::manual_internal_scheduler_t worker;
    auto gate = std::make_shared<serial_execution_queue_t> (
      worker, serial_execution_queue_options_t{}, serial_execution_queue_t::error_handler_t{},
      serial_lane_policy_t::spot_wide ());
    host->configure_relocation_gate (
      [gate] (const auto &) -> task_t<std::shared_ptr<serial_execution_queue_t>> {
          co_return gate;
      });
    const auto lease = std::make_shared<const location_owner_token_t> (
      location_owner_token_t{"relocating-owner", 3});
    host->configure_stateful_dispatch ([lease] { return lease; });
    const std::vector<stateful::object_ref_t> participants{
      {stateful::object_kind_t::user_spot, "publish-spot", 1, 1, local.mesh_name,
       zlink::routing_id_t::from (local.node_routing_id).to_string ()}};
    const auto &spot = participants.front ();
    const auto created = begin_reserved_object (host->objects (), spot, "room", {});
    ASSERT_EQ (host->objects ().commit_create (created.attempt), stateful::stateful_error_t::none);
    std::vector<mesh::service_mailbox_record_t> publishes;
    for (const char *topic : {"first", "last"}) {
        host::local_application_dispatch_t dispatch;
        dispatch.owner.owner_kind = host::owner_kind_t::spot;
        dispatch.owner.spot_id = spot.key;
        dispatch.record.kind = host::record_kind_t::spot_multicast;
        dispatch.record.channel_name = "events";
        dispatch.record.topic = topic;
        dispatch.record.spot_route = protocol::spot_route_fence_t{
          spot.key, 1, local.node_routing_id, local.lifecycle_generation, 1, 3};
        dispatch.parts.push_back (zlink::message_t::from ("published"));
        publishes.emplace_back ().application.emplace (std::move (dispatch));
    }
    const auto claim = zlink::framework::test::publish_stateful_claims (host->transport (), spot,
                                                                        std::move (publishes));

    std::promise<void> entered, release;
    auto carrying = entered.get_future ();
    auto released = release.get_future ();
    const mesh::service_mailbox_t::application_dispatch_t carry =
      [&] (const auto &, host::receive_record_t &record, std::vector<zlink::message_t> parts,
           auto) {
          entered.set_value ();
          released.wait ();
          // The Spot's queue was sealed meanwhile and refuses the publish.
          record.application_record = std::make_shared<serial_application_record_t> ();
          record.application_record->payload () = stateful::accepted_publish_turn (
            record.channel_name, record.topic, {},
            protocol::application_payload_t::from_parts (std::move (parts)));
      };
    auto dispatching = std::async (std::launch::async, [&] {
        return access_t::dispatch_claim (*host, claim, carry).result ().value ();
    });
    carrying.wait ();
    const std::vector<std::string> owners{
      mesh::service_mailbox_t::application_owner (host::owner_kind_t::spot, spot.key)};
    std::vector<task_t<void>> first_waiters, next_waiters;
    const auto refuse = [] { return false; };
    auto &mailbox = host->transport ().mailbox ();
    EXPECT_FALSE (mailbox.cut_owners (owners, {}, refuse, &first_waiters));
    EXPECT_FALSE (mailbox.cut_owners (owners, {}, refuse, &next_waiters));
    EXPECT_EQ (first_waiters.size (), 1u);
    EXPECT_EQ (next_waiters.size (), 1u);

    auto sealing = host->objects ().try_seal_relocation_aggregate (participants);
    worker.run_until ([&] { return gate->relocation_sealed (); });
    EXPECT_FALSE (sealing.await_ready ());
    release.set_value ();
    EXPECT_EQ (dispatching.get (), 1u);

    worker.run_until (sealing);
    const auto sealed = sealing.result ().value ();
    ASSERT_EQ (sealed.error, stateful::stateful_error_t::none);
    std::vector<std::string> saved;
    for (const auto &turn : sealed.seal.participants.front ().pending_application) {
        ASSERT_TRUE (turn.frozen_record);
        saved.push_back (protocol::project_saved_record (*turn.frozen_record).topic);
    }
    EXPECT_EQ (saved, (std::vector<std::string>{"first", "last"}));
    EXPECT_EQ (claim->outstanding (), 0u) << "the mailbox gets every credit back";
    auto reopened = host->objects ().abort_relocation_before_cutover (sealed.seal.token);
    worker.run_until (reopened);
    ASSERT_EQ (reopened.result ().value (), stateful::stateful_error_t::none);
    worker.run_all ();
    gate->drain ();
    host->close ();
}

// Relocation flow §4.4: the unit that moves a Spot's authority moves its subscription.
TEST (FrameworkRelocationSealContract, relocation_moves_the_subscription_with_its_spot)
{
    using route_t = stateful::stateful_object_runtime_t::publish_route_t;
    stateful::stateful_object_runtime_t objects;
    objects.replace_placement_candidates ({{.mesh_name = "mesh",
                                            .node_id = "node",
                                            .stable_types = {"room", "member"},
                                            .active_capacity = 4,
                                            .pending_capacity = 4}});
    objects.configure_relocation_state (
      [] (const auto &, const auto &, std::stop_token) -> task_t<stateful::frozen_object_state_t> {
          co_return stateful::frozen_object_state_t{};
      },
      [] (const auto &, const auto &, std::stop_token) -> task_t<bool> { co_return true; });
    const auto create = [&] (stateful::object_kind_t kind, const char *type) {
        const auto created = objects.begin_create ({.kind = kind,
                                                    .key = type,
                                                    .stable_type = type,
                                                    .mesh_name = std::string ("mesh"),
                                                    .exclusive = true});
        EXPECT_EQ (objects.commit_create (created.attempt), stateful::stateful_error_t::none);
        return created.object;
    };
    const auto matches = [&] {
        return !objects.multicast_local_targets ("events", "items").result ().value ().empty ();
    };
    const auto route = [&] (const stateful::object_ref_t &spot) {
        return objects.publish_route_async (spot).result ().value ();
    };
    const auto accepts = [&] (const stateful::object_ref_t &spot) {
        return objects
          .accept_publish_async (
            spot, stateful::accepted_publish_turn ("events", "items", {{"trace", "1"}},
                                                   protocol::application_payload_t::from_parts (
                                                     std::vector{zlink::message_t::from ("item")})))
          .result ()
          .value ();
    };
    const auto seal = [&] (const stateful::object_ref_t &owner) {
        const auto sealed = objects.try_seal_relocation_aggregate ({owner}).result ().value ();
        EXPECT_EQ (sealed.error, stateful::stateful_error_t::none);
        return sealed.seal.token;
    };
    const auto bound = [&] (std::uint64_t token) {
        const auto [error, batch] = objects.begin_relocation_boundary (token, {});
        EXPECT_EQ (error, stateful::stateful_error_t::none);
        return batch.participants.front ().records.size ();
    };
    const auto room = create (stateful::object_kind_t::user_spot, "room");
    const auto member = create (stateful::object_kind_t::actor, "member");
    ASSERT_EQ (objects.set_subscription (room, "events", "items"),
               stateful::stateful_error_t::none);
    ASSERT_TRUE (matches ());

    const auto actor_token = seal (member);
    (void) bound (actor_token);
    EXPECT_TRUE (matches ()) << "a unit without the Spot leaves its subscription";
    ASSERT_EQ (objects.abort_relocation_before_cutover (actor_token).result ().value (),
               stateful::stateful_error_t::none);

    const auto undone = seal (room);
    EXPECT_TRUE (matches ());
    EXPECT_TRUE (accepts (room)) << "a sealed source holds a publish until its boundary";
    EXPECT_EQ (bound (undone), 1u);
    EXPECT_FALSE (matches ());
    EXPECT_EQ (route (room), route_t::closed);
    EXPECT_FALSE (accepts (room));
    ASSERT_EQ (objects.abort_relocation_before_cutover (undone).result ().value (),
               stateful::stateful_error_t::none);
    EXPECT_TRUE (matches ()) << "the source that keeps the Spot matches its publishes again";
    EXPECT_EQ (route (room), route_t::execution_queue);
    EXPECT_TRUE (objects.try_claim (room, stateful::turn_domain_t::application).second)
      << "the held publish returns to the source";
    ASSERT_EQ (objects.complete_claim (room, stateful::turn_domain_t::application),
               stateful::stateful_error_t::none);

    const auto committed = seal (room);
    EXPECT_EQ (bound (committed), 0u);
    ASSERT_EQ (objects.finalize_relocation_cutover (committed).result ().value (),
               stateful::stateful_error_t::none);
    EXPECT_FALSE (matches ());
    EXPECT_EQ (route (room), route_t::closed);

    // The target side of the same rule.
    const stateful::relocation_restore_identity_t identity{"subscription", 1};
    const stateful::object_ref_t source{
      stateful::object_kind_t::user_spot, "arriving", 1, 1, "mesh", "other"};
    auto target = source;
    target.node_id = "node";
    ++target.authority_owner_generation;
    for (const bool commits : {false, true}) {
        SCOPED_TRACE (commits);
        ASSERT_EQ (
          objects.restore_relocation ({source, "room"}, target, identity).result ().value (),
          stateful::stateful_error_t::none);
        ASSERT_EQ (objects.set_subscription (target, "events", "items"),
                   stateful::stateful_error_t::none);
        EXPECT_FALSE (matches ());
        objects.open_subscriptions_async ({target}, {"another relocation", 1}).result ().value ();
        EXPECT_FALSE (matches ());
        objects.open_subscriptions_async ({target}, identity).result ().value ();
        EXPECT_TRUE (matches ());
        EXPECT_EQ (route (target), route_t::object_queue);
        EXPECT_TRUE (accepts (target));
        EXPECT_EQ (objects.try_claim (target, stateful::turn_domain_t::application).first,
                   stateful::stateful_error_t::moving);
        if (!commits) {
            ASSERT_EQ (objects.abort_relocation_restore_async (target, identity).result ().value (),
                       stateful::stateful_error_t::none);
            EXPECT_FALSE (matches ());
            continue;
        }
        ASSERT_EQ (objects.commit_relocation_restore (target, identity),
                   stateful::stateful_error_t::none);
        EXPECT_TRUE (matches ());
        EXPECT_EQ (route (target), route_t::execution_queue);
        EXPECT_EQ (objects.pending (target, stateful::turn_domain_t::application), 1u);
    }
}

TEST (FrameworkRelocationSealContract, relocation_callbacks_are_immutable_after_transport_start)
{
    auto host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("startup-relocation-callbacks"),
        .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    EXPECT_NO_THROW (host->configure_relocation_gate ({}));
    host->start ();
    // Force the former write/read overlap boundary: transport is already running.
    // Even clearing callbacks must be rejected before mutating the published set.
    EXPECT_THROW (host->configure_relocation_gate ({}), std::logic_error);
    host->close ();
}

TEST (FrameworkRelocationSealContract, aggregate_cut_uses_spot_gate_after_actor)
{
    zlink::framework::test::manual_internal_scheduler_t worker;
    auto gate = std::make_shared<runtime::serial_execution_queue_t> (
      worker, runtime::serial_execution_queue_options_t{},
      runtime::serial_execution_queue_t::error_handler_t{},
      runtime::serial_lane_policy_t::spot_wide ());
    auto host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("aggregate-cut"),
        .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    host->configure_relocation_gate (
      [gate] (const auto &owner) -> task_t<std::shared_ptr<runtime::serial_execution_queue_t>> {
          co_return owner.kind == stateful::object_kind_t::actor ? nullptr : gate;
      });
    runtime::serial_execution_queue_t::async_completion_t finish;
    ASSERT_TRUE (
      gate->try_post_async ("active", [&] (auto complete) { finish = std::move (complete); }));
    worker.run_all ();
    ASSERT_TRUE (finish);
    auto record = std::make_shared<runtime::serial_application_record_t> ();
    record->payload ().emplace (stateful::turn_record_t{42, {1}});
    runtime::serial_work_options_t options;
    options.application_record = record;
    bool ran = false;
    ASSERT_TRUE (gate->try_post ("suffix", [&] { ran = true; }, std::move (options)));
    worker.run_all ();
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "actor", 1, 1, "mesh", "source"};
    const stateful::object_ref_t spot{
      stateful::object_kind_t::user_spot, "spot", 1, 1, "mesh", "source"};
    std::vector<std::vector<stateful::turn_record_t>> exported (2);
    auto cutting = host::public_host_runtime_test_access_t::cut (*host, {actor, spot}, exported);
    worker.run_until (cutting);
    ASSERT_TRUE (cutting.result ().value ());
    ASSERT_EQ (exported.size (), 2u);
    EXPECT_TRUE (exported[0].empty ());
    ASSERT_EQ (exported[1].size (), 1u);
    // A Spot exports the accepted owner. Only an Actor copies its ingress sequence to
    // the outer turn for merging with its source FIFO.
    ASSERT_EQ (exported[1][0].accepted_owner, record);
    ASSERT_NE (record->identity (), nullptr);
    EXPECT_EQ (record->identity ()->sequence, 42u);
    finish ([] {});
    worker.run_all ();
    EXPECT_FALSE (ran);
    gate->drain ();
    worker.run_all ();
    host->close ();
}

TEST (FrameworkRelocationSealContract, cut_exception_preserves_cause_after_abort)
{
    stateful::stateful_object_runtime_t objects;
    const stateful::object_ref_t spot{
      stateful::object_kind_t::user_spot, "spot", 1, 1, "mesh", "source"};
    const auto created = begin_reserved_object (objects, spot, "room", {});
    ASSERT_EQ (objects.commit_create (created.attempt), stateful::stateful_error_t::none);
    objects.configure_relocation_cut ([] (auto, auto, auto, auto &exported) -> task_t<bool> {
        // The queue gave this item up before the cut failed.
        auto &turn = exported.front ().emplace_back ();
        turn.accepted_owner = std::make_shared<runtime::serial_application_record_t> ();
        throw std::runtime_error ("source cut failed");
        co_return false;
    });
    const auto failed = objects.try_seal_relocation_aggregate ({spot}).result ();
    ASSERT_FALSE (failed.has_value ());
    try {
        (void) failed.value ();
        FAIL () << "cut failure must retain its exception";
    }
    catch (const std::runtime_error &error) {
        EXPECT_STREQ (error.what (), "source cut failed");
    }
    EXPECT_TRUE (objects.find (spot.kind, spot.key, stateful::object_state_t::ready));
    EXPECT_EQ (objects.pending (spot, stateful::turn_domain_t::application), 1u)
      << "the source keeps what its queue gave up";
}

TEST (FrameworkRelocationSealContract, cut_local_exception_reports_original_cause)
{
    auto failures = std::make_shared<runtime::runtime_failure_collector_t> ();
    int reports = 0;
    failures->bind_runtime_reporter ([&] (std::exception_ptr cause) {
        ++reports;
        try {
            std::rethrow_exception (cause);
        }
        catch (const std::runtime_error &error) {
            EXPECT_STREQ (error.what (), "source lookup failed");
        }
    });
    auto host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("cut-error"), .runtime_failures = failures}});
    host->configure_stateful_dispatch (
      [] (const auto &) -> task_t<std::optional<stateful::accepted_record_authority_t>> {
          throw std::runtime_error ("source lookup failed");
          co_return std::nullopt;
      });
    const stateful::object_ref_t spot{
      stateful::object_kind_t::user_spot, "spot", 1, 1, "mesh", "source"};
    const auto created = begin_reserved_object (host->objects (), spot, "room", {});
    ASSERT_EQ (host->objects ().commit_create (created.attempt), stateful::stateful_error_t::none);
    auto application = std::make_shared<host::local_application_dispatch_t> ();
    application->owner.spot_id = spot.key;
    application->record.kind = host::record_kind_t::spot_request;
    application->record.spot_route = protocol::spot_route_fence_t{spot.key, 1, {1}, 1, 1, 3};
    application->record.operation_id = {1, 1};
    application->record.reply_route_id = 1;
    mesh::service_mailbox_record_t original;
    original.domain = mesh::service_mailbox_domain_t::application;
    original.application.emplace (std::move (*application));
    ASSERT_TRUE (
      host::public_host_runtime_test_access_t::ingest_cut (*host, spot, std::move (original))
        .result ());
    EXPECT_EQ (reports, 1);
    host->close ();
}

// Relocation flow §4.2 cut S: an accepted, unstarted original is saved exactly once wherever it
// waits — the source FIFO (B), a claim suspended on its source authority (C) or the mailbox
// (D). The started turn (A) reaches its terminal on the source first, and a record published
// after the cut (E) takes the ingress hold.
TEST (FrameworkRelocationSealContract, seal_cut_saves_each_unstarted_original_once)
{
    using namespace std::chrono_literals;
    using access_t = host::public_host_runtime_test_access_t;
    auto host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("cut-owner"),
        .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    const protocol::request_source_fence_t fence{"source-owner", 3, {2}, 1};
    const auto claim_authority = std::make_shared<task_completion_source_t<void>> ();
    const auto suspended = std::make_shared<std::atomic_int> (0);
    host->configure_stateful_dispatch (
      [fence, claim_authority, suspended] (const stateful::accepted_record_authority_query_t &query)
        -> task_t<std::optional<stateful::accepted_record_authority_t>> {
          // C's claim, the first query from source 3, waits at an explicit barrier.
          if (query.source_node_routing_id == std::vector<std::uint8_t>{3}
              && suspended->fetch_add (1) == 0)
              co_await claim_authority->task ();
          co_return stateful::accepted_record_authority_t{fence, 3};
      });
    auto &objects = host->objects ();
    auto &dispatch = access_t::stateful_dispatch (*host);
    auto &mailbox = host->transport ().mailbox ();
    const stateful::object_ref_t spot{
      stateful::object_kind_t::user_spot, "cut-spot", 1, 1, "mesh", "source"};
    const auto created = begin_reserved_object (objects, spot, "room", {});
    ASSERT_EQ (created.error, stateful::stateful_error_t::none);
    ASSERT_EQ (objects.commit_create (created.attempt), stateful::stateful_error_t::none);
    std::vector<mesh::service_mailbox_record_t> claimed;
    claimed.push_back (spot_send (*host, spot, 1, 2));
    claimed.push_back (spot_send (*host, spot, 2, 2));
    claimed.push_back (spot_send (*host, spot, 3, 3));
    const auto claim = zlink::framework::test::publish_stateful_claims (host->transport (), spot,
                                                                        std::move (claimed));
    const auto retained = zlink::framework::test::retained_ingress_snapshot (objects, spot);
    const auto slot = [&] (std::size_t index) {
        return mesh::service_mailbox_t::claim_handle_t{claim, index};
    };
    ASSERT_EQ (dispatch.ingest_claimed (spot, slot (0), retained).result ().value (),
               stateful::stateful_error_t::none);
    // A starts: the state lane hands its turn to the execution owner.
    const auto [started_error, started] = dispatch.try_claim (spot);
    ASSERT_EQ (started_error, stateful::stateful_error_t::none);
    ASSERT_TRUE (started);
    // B waits in the source FIFO, C in its claim, D in the mailbox behind that claim.
    ASSERT_EQ (dispatch.ingest_claimed (spot, slot (1), retained).result ().value (),
               stateful::stateful_error_t::none);
    auto late = dispatch.ingest_claimed (spot, slot (2), retained);
    ASSERT_FALSE (late.await_ready ());
    ASSERT_TRUE (mailbox.try_enqueue (spot_send (*host, spot, 4, 2)));
    auto sealing = std::async (std::launch::async, [&] {
        return objects.try_seal_relocation_aggregate ({spot}).result ().value ();
    });
    // The cut moves C and D behind B in the source FIFO; the seal then waits for A.
    EXPECT_TRUE (eventually (
      [&] { return objects.pending (spot, stateful::turn_domain_t::application) == 3u; }));
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), 0u);
    ASSERT_TRUE (mailbox.try_enqueue (spot_send (*host, spot, 5, 2)));
    EXPECT_EQ (sealing.wait_for (100ms), std::future_status::timeout);
    // C's claim lost its take: no second admission and no settlement of the cut credit.
    const auto outstanding = claim->outstanding ();
    claim_authority->complete (result_t<void>::success ());
    EXPECT_EQ (late.result ().value (), stateful::stateful_error_t::not_found);
    EXPECT_EQ (claim->outstanding (), outstanding);
    // A's terminal releases the seal.
    ASSERT_EQ (dispatch.complete (*started, std::nullopt), stateful::stateful_error_t::none);
    const auto sealed = sealing.get ();
    ASSERT_EQ (sealed.error, stateful::stateful_error_t::none);
    ASSERT_EQ (sealed.seal.participants.size (), 1u);
    EXPECT_EQ (operations_of (sealed.seal.participants.front ().pending_application),
               (std::vector<std::uint64_t>{2, 3, 4}));
    // The saved credits return once relocation owns their payloads; E is claimed next and
    // takes the ingress hold.
    dispatch.release_relocated_payloads (spot,
                                         sealed.seal.participants.front ().pending_application);
    EXPECT_EQ (zlink::framework::test::ingest_stateful_mailbox_record (objects, host->transport (),
                                                                       dispatch, spot)
                 .result ()
                 .value (),
               stateful::stateful_error_t::none);
    const auto [boundary_error, batch] = objects.begin_relocation_boundary (sealed.seal.token);
    ASSERT_EQ (boundary_error, stateful::stateful_error_t::none);
    ASSERT_EQ (batch.participants.size (), 1u);
    EXPECT_EQ (operations_of (batch.participants.front ().records),
               (std::vector<std::uint64_t>{5}));
    host->close ();
}

TEST (FrameworkRelocationSealContract, seal_conversion_failure_restores_fifo_once)
{
    using access_t = host::public_host_runtime_test_access_t;
    auto host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("cut-restore"),
        .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    const protocol::request_source_fence_t fence{"source-owner", 3, {2}, 1};
    host->configure_stateful_dispatch (
      [fence] (const auto &) -> task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return stateful::accepted_record_authority_t{fence, 3};
      });
    auto &objects = host->objects ();
    auto &dispatch = access_t::stateful_dispatch (*host);
    auto &mailbox = host->transport ().mailbox ();
    const stateful::object_ref_t spot{
      stateful::object_kind_t::user_spot, "restore-spot", 1, 1, "mesh", "source"};
    const auto created = begin_reserved_object (objects, spot, "room", {});
    ASSERT_EQ (created.error, stateful::stateful_error_t::none);
    ASSERT_EQ (objects.commit_create (created.attempt), stateful::stateful_error_t::none);
    std::vector<mesh::service_mailbox_record_t> claimed;
    claimed.push_back (spot_send (*host, spot, 1, 2, 11));
    const auto claim = zlink::framework::test::publish_stateful_claims (host->transport (), spot,
                                                                        std::move (claimed));
    ASSERT_EQ (dispatch
                 .ingest_claimed (spot, mesh::service_mailbox_t::claim_handle_t{claim, 0},
                                  zlink::framework::test::retained_ingress_snapshot (objects, spot))
                 .result ()
                 .value (),
               stateful::stateful_error_t::none);
    // The second record has no canonical form: its reply route ID is zero.
    protocol::spot_message_header_t header;
    header.target = {spot.key, spot.object_generation, {1}, 1, 1, 3};
    header.operation = {1, 2};
    header.correlation = 12;
    auto invalid = stateful::accepted_spot_record (header, fence,
                                                   {"Probe", "application/json", {'{', '}'}}, true);
    invalid.reply_route_id = 0;
    ASSERT_EQ (objects.enqueue (spot, stateful::turn_domain_t::application,
                                stateful::turn_record_t{1000, {}, 1, std::move (invalid)}),
               stateful::stateful_error_t::none);
    // D waits in the mailbox behind the active claim.
    ASSERT_TRUE (mailbox.try_enqueue (spot_send (*host, spot, 3, 2, 13)));
    const auto outstanding = claim->outstanding ();
    const auto sealed = objects.try_seal_relocation_aggregate ({spot}).result ().value ();
    EXPECT_EQ (sealed.error, stateful::stateful_error_t::conflict);
    // Abort restored the source FIFO with the cut original after the earlier ones; the claim
    // credit of B is still outstanding and the binding no longer holds new ingress.
    EXPECT_EQ (claim->outstanding (), outstanding);
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), 0u);
    std::vector<std::uint64_t> order;
    while (true) {
        const auto [error, turn] = objects.try_claim (spot, stateful::turn_domain_t::application);
        ASSERT_EQ (error, stateful::stateful_error_t::none);
        if (!turn)
            break;
        order.push_back (operation_of (*turn));
        ASSERT_EQ (objects.complete_claim (spot, stateful::turn_domain_t::application),
                   stateful::stateful_error_t::none);
    }
    EXPECT_EQ (order, (std::vector<std::uint64_t>{1, 2, 3}));
    host->close ();
}

// One failed participant capture aborts the aggregate: every participant returns to Ready
// with its own queued turn.
TEST (FrameworkRelocationSealContract, aggregate_participant_failure_aborts_every_participant)
{
    stateful::stateful_object_runtime_t objects;
    objects.replace_placement_candidates ({{.mesh_name = "mesh",
                                            .node_id = "source",
                                            .stable_types = {"actor"},
                                            .active_capacity = 2,
                                            .pending_capacity = 2}});
    std::vector<stateful::object_ref_t> participants;
    for (const auto *key : {"first", "second"}) {
        const auto created = objects.begin_create ({.kind = stateful::object_kind_t::actor,
                                                    .key = key,
                                                    .stable_type = "actor",
                                                    .mesh_name = std::string ("mesh"),
                                                    .exclusive = true});
        ASSERT_EQ (created.status, stateful::create_status_t::reserved);
        ASSERT_EQ (objects.commit_create (created.attempt), stateful::stateful_error_t::none);
        ASSERT_EQ (objects.enqueue (created.object, stateful::turn_domain_t::application, {1, {1}}),
                   stateful::stateful_error_t::none);
        participants.push_back (created.object);
    }
    int captures = 0;
    objects.configure_relocation_state (
      [&] (const stateful::object_ref_t &owner, const std::string &stable_type,
           std::stop_token) -> task_t<stateful::frozen_object_state_t> {
          ++captures;
          if (owner.key == "second")
              throw std::runtime_error ("second participant capture failed");
          co_return stateful::frozen_object_state_t{.owner = owner, .stable_type = stable_type};
      },
      [] (const auto &, const auto &, std::stop_token) -> zlink::framework::task_t<bool> {
          co_return true;
      });
    const auto sealed = objects.try_seal_relocation_aggregate (participants).result ().value ();
    EXPECT_EQ (sealed.error, stateful::stateful_error_t::conflict);
    EXPECT_EQ (captures, 2);
    for (const auto &participant : participants) {
        SCOPED_TRACE (participant.key);
        const auto [error, turn] =
          objects.try_claim (participant, stateful::turn_domain_t::application);
        EXPECT_EQ (error, stateful::stateful_error_t::none);
        ASSERT_TRUE (turn);
        EXPECT_EQ (turn->sequence, 1u);
    }
    for (const auto &participant : participants)
        EXPECT_EQ (objects.complete_claim (participant, stateful::turn_domain_t::application),
                   stateful::stateful_error_t::none);
}
