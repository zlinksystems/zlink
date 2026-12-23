/* SPDX-License-Identifier: Elastic-2.0 */
#include <gtest/gtest.h>
#include <zlink/framework.hpp>
#include <zlink/json.hpp>
#include "runtime/channels/channel_packet_dispatcher.hpp"
#include "runtime/channels/route_handler_invoker.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/mesh/mesh_record_dispatcher.hpp"
#include "runtime/protocol/record_envelope.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime_failure_fixture.hpp"
#include "scope_exit.hpp"
#include "stateful_ingress_fixture.hpp"
#include <atomic>
#include <barrier>
#include <future>

namespace zlink::framework::runtime::host
{
struct public_host_runtime_test_access_t
{
    static std::weak_ptr<mesh::service_mailbox_claim_t>
    claim_of (const mailbox_callback_t &callback)
    {
        const auto *settlement = std::get_if<mesh::service_mailbox_settlement_t> (&callback._value);
        return settlement ? settlement->_claim : std::weak_ptr<mesh::service_mailbox_claim_t>{};
    }
};
}

namespace
{
using namespace zlink::framework;
namespace host = runtime::host;
namespace mesh = runtime::mesh;
namespace stateful = runtime::stateful;
namespace protocol = runtime::protocol;
using queue_t = runtime::application_job_queue_t;
constexpr auto domain = mesh::service_mailbox_domain_t::application;

struct permit_handler_state_t
{
    task_completion_source_t<void> resume;
    std::shared_ptr<queue_t> jobs;
    bool filter_entered = false;
    bool call_next = true;
    int handler_calls = 0;
    int permit_returns = 0;
    bool throw_filter = false;
    bool throw_handler = false;

    void handle (const int &value, const route_message_context_t &)
    {
        EXPECT_EQ (17, value);
        EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);
        EXPECT_EQ (1, permit_returns);
        ++handler_calls;
        if (throw_handler)
            throw std::runtime_error ("handler failure after permit entry");
    }
};

struct permit_handler_t
{
    explicit permit_handler_t (permit_handler_state_t &invocation) : invocation (invocation) {}

    permit_handler_state_t &invocation;
    void handle (const int &value, const route_message_context_t &context)
    {
        invocation.handle (value, context);
    }
};

class HandlerEntryPermit : public ::testing::Test
{
  protected:
    HandlerEntryPermit () :
        jobs (std::make_shared<queue_t> (runtime::application_job_queue_configuration_t{
          application_job_queue_profile_t::balanced, std::uint32_t{1}, 1, 1}))
    {
        invocation->jobs = jobs;
        services.add_factory<permit_handler_state_t> (
          [this] (service_provider_t &) { return invocation; }, service_lifetime_t::singleton);
        provider.emplace (services.build_provider ());
        detail::route_handler_registry_t typed_handlers;
        typed_handlers.on_send<permit_handler_t, int> ("permit-mesh", "packet",
                                                       &permit_handler_t::handle);
        const auto typed = *typed_handlers.resolve (
          "permit-mesh", runtime::messaging::message_kind_t::command, "packet");
        handlers.add_handler (
          typed.descriptor,
          [this, invoke = typed.invoker] (
            service_provider_t &services, serializer_registry_t &serializers,
            const zlink::message_t &message, const route_message_context_t &context,
            detail::handler_start_callback_ref_t before) -> task_t<zlink::message_t> {
              const auto duplicate_entry = [&] {
                  before ();
                  check_duplicate_entry (before);
                  ++duplicate_entries;
              };
              co_return co_await invoke (services, serializers, message, context,
                                         detail::handler_start_callback_ref_t (duplicate_entry));
          });
        filters.add_filter ([this] (service_provider_t &, serializer_registry_t &,
                                    const handler_filter_context_t &,
                                    handler_next_t next) -> task_t<void> {
            invocation->filter_entered = true;
            co_await invocation->resume.task ();
            if (invocation->throw_filter)
                throw std::runtime_error ("filter failure before handler entry");
            if (invocation->call_next)
                co_await next ();
        });
    }

    mesh::service_mailbox_record_t queued (const std::string &owner)
    {
        mesh::service_mailbox_record_t record;
        record.owner = owner;
        record.domain = domain;
        record.application_permit = jobs->try_reserve_supply ();
        EXPECT_TRUE (record.application_permit);
        record.application_permit->mark_queued ();
        return record;
    }

    void check_duplicate_entry (detail::handler_start_callback_ref_t before)
    {
        auto next = jobs->try_reserve_supply ();
        ASSERT_TRUE (next);
        before ();
        EXPECT_EQ (1u, jobs->snapshot ().permits_in_use);
        next.reset ();
        EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);
        EXPECT_EQ (1, invocation->permit_returns);
    }

    void node_case (bool call_next)
    {
        invocation->call_next = call_next;
        auto options = test::runtime_failure_options (
          mesh::raw_mesh_node_options_t{.descriptor = {"permit-mesh",
                                                       {'p', 'e', 'r', 'm', 'i', 't'},
                                                       1,
                                                       1,
                                                       "tcp://127.0.0.1:0",
                                                       {},
                                                       mesh::service_node_state_t::preparing}});
        host::public_host_runtime_t target (host::host_options_t{std::move (options)});
        target.start ();
        test::scope_exit_t cleanup ([&] {
            invocation->call_next = false;
            invocation->resume.complete (result_t<void>::success ());
            target.close ();
        });
        auto &mailbox = target.transport ().mailbox ();
        const auto owner = mesh::service_mailbox_t::application_owner (host::owner_kind_t::node);
        runtime::messaging::envelope_header_t header;
        header.kind = runtime::messaging::message_kind_t::command;
        header.channel_name = "permit-mesh";
        header.message_name = "packet";
        header.content_type = "application/json";
        auto parts = runtime::messaging::envelope_codec_t{}
                       .encode_raw_body_parts (header, zlink::message_t::from ("17"))
                       .take_items ();
        auto record = queued (owner);
        const auto payload = protocol::application_payload_t::from_parts (std::move (parts));
        auto body = protocol::encode_service_payload_frame (payload);
        record.replace_parts (
          {protocol::encode_route_mesh_send (std::nullopt, payload, body.size ()),
           std::move (body)});
        record.source_routing_id = {'p', 'e', 'e', 'r'};
        ASSERT_TRUE (mailbox.try_enqueue (std::move (record)));
        auto waiter = jobs->wait_for_supply (
          [&] (auto supplied) {
              EXPECT_TRUE (supplied);
              ++invocation->permit_returns;
          },
          queue_t::origin_t::remote);
        std::weak_ptr<mesh::service_mailbox_claim_t> claim_lifetime;
        std::size_t dispatched_records = 0;
        std::optional<task_t<std::optional<detail::route_dispatch_reply_t>>> pending;
        auto dispatched = target.dispatch_application_owner (
          owner,
          [&] (const auto &, const auto &received, auto payload, auto permit) {
              ++dispatched_records;
              claim_lifetime = host::public_host_runtime_test_access_t::claim_of (
                received.release_mailbox_reservation);
              EXPECT_FALSE (claim_lifetime.expired ());
              EXPECT_EQ (host::record_kind_t::node_send, received.kind);
              EXPECT_EQ ("peer", received.source_node_rid.to_string ());
              // This is the hosted Node pipeline handoff. Its ordinary prefix
              // credit settles when this callback returns, before filter resume.
              detail::mesh_record_dispatcher_t dispatcher (
                *provider, serializers, handlers, filters, {}, received.before_application_handler);
              runtime::application_dispatch_terminal_owner_t terminal ({}, {}, {},
                                                                       std::move (permit));
              pending.emplace (
                dispatcher.dispatch (received, std::move (payload), header, std::move (terminal)));
          },
          [] {}, [] {});
        ASSERT_TRUE (test::application_owner_ready (dispatched));
        ASSERT_TRUE (test::application_owner_result (dispatched).value ());
        ASSERT_EQ (1u, dispatched_records);
        EXPECT_TRUE (claim_lifetime.expired ());
        RecordProperty ("claim_destroyed_before_resume", claim_lifetime.expired ());
        EXPECT_EQ (0u, mailbox.pending_messages (domain));
        ASSERT_TRUE (invocation->filter_entered);
        ASSERT_TRUE (pending && !pending->await_ready ());
        RecordProperty ("permits_before_handler", jobs->snapshot ().permits_in_use);
        ASSERT_EQ (1u, jobs->snapshot ().permits_in_use)
          << "claim credit settlement returned the pre-handler permit";
        EXPECT_EQ (0, invocation->permit_returns);
        invocation->resume.complete (result_t<void>::success ());
        if (invocation->throw_filter || invocation->throw_handler)
            EXPECT_FALSE (pending->result ());
        else
            ASSERT_TRUE (pending->result ());
        pending.reset ();
        const bool handler_entered = call_next && !invocation->throw_filter;
        EXPECT_EQ (handler_entered ? 1 : 0, invocation->handler_calls);
        EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);
        EXPECT_EQ (1, invocation->permit_returns);
        RecordProperty ("permit_returns", invocation->permit_returns);
        EXPECT_EQ (handler_entered ? 1 : 0, duplicate_entries);
    }

    std::shared_ptr<queue_t> jobs;
    std::shared_ptr<permit_handler_state_t> invocation =
      std::make_shared<permit_handler_state_t> ();
    int duplicate_entries = 0;
    service_collection_t services;
    std::optional<service_provider_t> provider;
    serializer_registry_t serializers;
    detail::route_handler_registry_t handlers;
    handler_registry_t filters;
};

TEST_F (HandlerEntryPermit, RemoteNodeAsyncFilterOutlivesClaim)
{
    node_case (true);
}

TEST_F (HandlerEntryPermit, RemoteNodeFilterTerminalWithoutHandlerReturnsPermit)
{
    node_case (false);
}

TEST_F (HandlerEntryPermit, RemoteNodeFilterExceptionReturnsPermit)
{
    invocation->throw_filter = true;
    node_case (true);
}

TEST_F (HandlerEntryPermit, RemoteNodeHandlerExceptionReturnsPermit)
{
    invocation->throw_handler = true;
    node_case (true);
}

TEST_F (HandlerEntryPermit, StatefulAcceptedRecordAsyncFilterOutlivesClaim)
{
    auto options = test::runtime_failure_options (
      mesh::raw_mesh_node_options_t{.descriptor = {"permit-mesh",
                                                   {'s', 't', 'a', 't', 'e'},
                                                   1,
                                                   1,
                                                   "tcp://127.0.0.1:0",
                                                   {},
                                                   mesh::service_node_state_t::preparing}});
    mesh::raw_mesh_node_owner_t transport (std::move (options));
    transport.start ();
    test::scope_exit_t cleanup ([&] {
        invocation->call_next = false;
        invocation->resume.complete (result_t<void>::success ());
        transport.close ();
    });
    stateful::stateful_object_runtime_t objects;
    objects.replace_placement_candidates ({{"permit-mesh", "state", {"player"}, 100, 16, 0, 8, 0}});
    const auto reserved = objects.begin_create (
      {stateful::object_kind_t::actor, "actor", "player", std::nullopt, {}, false, false});
    ASSERT_EQ (stateful::create_status_t::reserved, reserved.status);
    ASSERT_EQ (stateful::stateful_error_t::none, objects.commit_create (reserved.attempt));
    const auto actor = objects.find (stateful::object_kind_t::actor, "actor");
    ASSERT_TRUE (actor);
    stateful::raw_stateful_dispatch_t dispatch (objects, transport);
    const auto descriptor = transport.topology ().local_descriptor ();
    protocol::actor_message_header_t header;
    header.operation = {1, 17};
    header.target = {actor->key,
                     actor->object_generation,
                     descriptor.node_routing_id,
                     descriptor.lifecycle_generation,
                     actor->authority_owner_generation,
                     1};
    auto accepted = std::make_shared<runtime::serial_application_record_t> ();
    accepted->payload ().emplace ();
    accepted->payload ()->application_record = stateful::accepted_actor_record (
      header, {"source", 1, {'p', 'e', 'e', 'r'}, 1},
      protocol::application_payload_t{"packet", "application/json", {'1', '7'}}, false);
    auto original =
      queued (mesh::service_mailbox_t::application_owner (host::owner_kind_t::actor, actor->key));
    original.application.emplace ();
    auto slot = test::publish_stateful_claim (transport, *actor, std::move (original));
    auto waiter = jobs->wait_for_supply (
      [&] (auto supplied) {
          EXPECT_TRUE (supplied);
          ++invocation->permit_returns;
      },
      queue_t::origin_t::remote);
    std::weak_ptr<mesh::service_mailbox_claim_t> claim_lifetime = slot.claim;
    std::optional<mesh::service_mailbox_record_t> taken;
    ASSERT_EQ (stateful::stateful_error_t::none,
               dispatch.accept_local (*actor, std::move (accepted), std::move (slot), taken, {})
                 .result ()
                 .value ());
    taken.reset ();
    EXPECT_TRUE (claim_lifetime.expired ());
    RecordProperty ("claim_destroyed_before_resume", claim_lifetime.expired ());
    auto delivery = dispatch.try_claim_async (*actor).result ().value ();
    ASSERT_EQ (stateful::stateful_error_t::none, delivery.error);
    ASSERT_TRUE (delivery.delivery && delivery.delivery->application_record);
    const auto accepted_owner = delivery.delivery->application_record;
    ASSERT_TRUE (std::get<runtime::serial_application_admission_t::initial_t> (
      accepted_owner->admission.reservation));
    const auto before = [accepted_owner] { accepted_owner->admission.enter_handler (); };
    const auto *handler =
      handlers.resolve ("permit-mesh", runtime::messaging::message_kind_t::command, "packet");
    ASSERT_NE (nullptr, handler);
    route_message_context_t context{{}, zlink::routing_id_t::from ("source")};
    context.content_type = "application/json";
    auto pending = detail::route_handler_invoker_t::invoke (
      *handler, filters, handler_dispatch_kind_t::node_direct_send, *provider, serializers,
      zlink::message_t::from ("17"), std::move (context), before);
    ASSERT_TRUE (invocation->filter_entered);
    ASSERT_FALSE (pending.await_ready ());
    RecordProperty ("permits_before_handler", jobs->snapshot ().permits_in_use);
    ASSERT_EQ (1u, jobs->snapshot ().permits_in_use)
      << "stateful accept settled the permit with its mailbox credit";
    EXPECT_EQ (0, invocation->permit_returns);
    invocation->resume.complete (result_t<void>::success ());
    ASSERT_TRUE (pending.result ());
    EXPECT_EQ (1, invocation->handler_calls);
    EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);
    EXPECT_EQ (1, invocation->permit_returns);
    RecordProperty ("permit_returns", invocation->permit_returns);
    EXPECT_EQ (1, duplicate_entries);
    EXPECT_EQ (stateful::stateful_error_t::none,
               dispatch.complete_async (*delivery.delivery).result ().value ());
}

// How one channel message ends. Only the last two enter the handler before the outcome.
enum class channel_end_t
{
    async_filter_failure,
    sync_filter_failure,
    filter_without_next,
    filter_abandons_next,
    body_missing,
    handler_missing,
    handler_failure_after_async_filter,
    handler_success
};

struct channel_permit_state_t
{
    std::shared_ptr<queue_t> jobs;
    channel_end_t end = channel_end_t::handler_success;
    int handler_calls = 0;
    std::uint32_t queued_at_entry = 0;
    std::promise<void> entered;
};

struct channel_permit_handler_t
{
    explicit channel_permit_handler_t (channel_permit_state_t &state) : state (state) {}

    int request (const int &value, const message_context_t &)
    {
        enter ();
        return value;
    }
    void send (const int &, const message_context_t &) { enter (); }
    void enter ()
    {
        ++state.handler_calls;
        state.queued_at_entry = state.jobs->snapshot ().queued_application_jobs;
        state.entered.set_value ();
        if (state.end == channel_end_t::handler_failure_after_async_filter)
            throw std::runtime_error ("handler failure after permit entry");
    }

    channel_permit_state_t &state;
};

// Returns after every completion worker has unwound the frames it was running.
void drain_completion_workers ()
{
    const auto workers = detail::completion_dispatcher_worker_count ();
    std::barrier idle (static_cast<std::ptrdiff_t> (workers + 1));
    std::vector<std::future<void>> passed;
    for (std::size_t index = 0; index < workers; ++index) {
        auto done = std::make_shared<std::promise<void>> ();
        passed.push_back (done->get_future ());
        detail::dispatch_completion ([&idle, done] {
            idle.arrive_and_wait ();
            done->set_value ();
        });
    }
    idle.arrive_and_wait ();
    for (auto &worker : passed)
        worker.get ();
}

enum class channel_path_t
{
    server_message,
    client_server,
    client_server_without_filters
};

// Channel dispatch reports its outcome through the completion callback that writes the reply. The
// callback runs nested in the frame that finished the pipeline, so a permit that frame still holds
// is visible as a queued job.
void check_channel_permit (channel_path_t path, channel_end_t end, bool request)
{
    // An abandoned next() still reaches the handler, after the outcome of its filter.
    const bool calls_handler = end == channel_end_t::filter_abandons_next
                               || end >= channel_end_t::handler_failure_after_async_filter;
    const bool succeeds = end == channel_end_t::handler_success;
    const bool suspends = end == channel_end_t::async_filter_failure
                          || end == channel_end_t::handler_failure_after_async_filter;

    auto jobs = std::make_shared<queue_t> (runtime::application_job_queue_configuration_t{
      application_job_queue_profile_t::balanced, std::uint32_t{2}, 1, 2});
    // Another job stays queued throughout, so returning anything but the measured permit would show.
    auto waiting = jobs->try_reserve_supply ();
    ASSERT_TRUE (waiting);
    waiting->mark_queued ();
    auto reserved = jobs->try_reserve_supply ();
    ASSERT_TRUE (reserved);
    reserved->mark_queued ();
    auto permit = std::make_shared<queue_t::permit_t> (std::move (*reserved));
    ASSERT_EQ (2u, jobs->snapshot ().queued_application_jobs);

    zlink_builder_t builder;
    builder.channel ("manual").enable_server ().bind ("inproc://channel-permit-unused");
    auto runtime = detail::channel_runtime_t::from (builder.message_bus ());
    detail::channel_packet_dispatcher_t dispatcher (runtime);
    serializer_registry_t serializers;
    runtime.bind_serializers (serializers);
    auto state = std::make_shared<channel_permit_state_t> ();
    state->jobs = jobs;
    state->end = end;
    service_collection_t services;
    services.add_factory<channel_permit_state_t> ([state] (service_provider_t &) { return state; },
                                                  service_lifetime_t::singleton);
    auto provider = services.build_provider ();
    handler_registry_t handlers;
    handlers.on_request<channel_permit_handler_t, int, int> (
      "manual", "", &channel_permit_handler_t::request, {.packet_name = "packet"});
    handlers.on_send<channel_permit_handler_t, int> ("manual", "", &channel_permit_handler_t::send,
                                                     {.packet_name = "event"});
    task_completion_source_t<void> resume;
    const bool filtered = path != channel_path_t::client_server_without_filters;
    if (filtered)
        handlers.add_filter ([&] (service_provider_t &, serializer_registry_t &,
                                  const handler_filter_context_t &,
                                  handler_next_t next) -> task_t<void> {
            if (end == channel_end_t::filter_abandons_next) {
                static_cast<void> (next ());
                co_return;
            }
            co_await next ();
        });
    if (filtered)
        handlers.add_filter ([&] (service_provider_t &, serializer_registry_t &,
                                  const handler_filter_context_t &,
                                  handler_next_t next) -> task_t<void> {
            if (suspends || end == channel_end_t::filter_abandons_next)
                co_await resume.task ();
            if (end == channel_end_t::async_filter_failure
                || end == channel_end_t::sync_filter_failure)
                throw std::runtime_error ("filter failure before handler entry");
            if (end != channel_end_t::filter_without_next)
                co_await next ();
        });

    runtime::messaging::envelope_header_t header;
    header.kind = request ? runtime::messaging::message_kind_t::request
                          : runtime::messaging::message_kind_t::command;
    header.channel_name = "manual";
    header.message_name = end == channel_end_t::handler_missing ? "missing"
                          : request                             ? "packet"
                                                                : "event";
    header.content_type = "application/json";
    header.correlation_id = "permit";
    const runtime::messaging::envelope_codec_t codec;
    auto parts = end == channel_end_t::body_missing
                   ? runtime::messaging::message_parts_t (
                       std::vector<zlink::message_t>{codec.encode_header (header)})
                   : codec.encode_raw_body_parts (header, zlink::message_t::from ("17"));

    // A second call would return nothing more, because the permit is already released. Count calls.
    auto entry_calls = std::make_shared<std::atomic<int>> (0);
    int completions = 0;
    std::uint32_t queued_at_completion = 0;
    std::optional<runtime::messaging::message_kind_t> reply_kind;
    std::promise<void> published;
    // Awaits registered under an infrastructure wait resume on the completing stack. The outcome is
    // therefore always published inside the filter pipeline's final suspension, whatever the timing.
    const bool previous = detail::exchange_infrastructure_wait (true);
    std::function<void (const result_t<runtime::messaging::message_parts_t> &)> publish =
      [&] (const result_t<runtime::messaging::message_parts_t> &result) {
          ++completions;
          queued_at_completion = jobs->snapshot ().queued_application_jobs;
          if (result && result.value ().size () != 0) {
              const auto wire = protocol::decode_record (result.value ().items (),
                                                         protocol::record_kind_t::channel);
              const auto reply = codec.decode_header (runtime::messaging::message_parts_t (
                zlink::message_t::from (wire.head), zlink::message_t::from (wire.payload)));
              if (reply)
                  reply_kind = reply.value ().kind;
          }
          published.set_value ();
      };
    std::optional<task_t<runtime::messaging::message_parts_t>> pending;
    if (path == channel_path_t::server_message)
        pending.emplace (dispatcher.dispatch_server_message_in_handler (
          "manual", std::move (parts), provider, serializers, handlers,
          [job = std::exchange (permit, {}), entry_calls] {
              ++*entry_calls;
              job->release_for_handler_entry ();
          },
          {}, nullptr,
          [&] (const result_t<runtime::messaging::message_parts_t> &result,
               const runtime::messaging::envelope_header_t *) { publish (result); }));
    else {
        dispatcher.dispatch_client_server_message_in_handler (
          "manual", std::move (header), zlink::message_t::from ("17"), provider, serializers,
          handlers, std::move (*permit), {}, std::nullopt, std::nullopt, std::nullopt, nullptr,
          {&publish,
           [] (void *context, std::optional<zlink::routing_id_t> &&,
               std::optional<zlink::reply_token_t> &&,
               const result_t<runtime::messaging::message_parts_t> &result,
               const runtime::messaging::envelope_header_t &) {
               (*static_cast<decltype (publish) *> (context)) (result);
           }},
          std::chrono::system_clock::now ());
        permit.reset ();
    }
    detail::exchange_infrastructure_wait (previous);
    if (pending)
        EXPECT_EQ (!suspends, pending->await_ready ());
    EXPECT_EQ (suspends ? 0 : 1, completions);
    if (suspends)
        EXPECT_EQ (2u, jobs->snapshot ().queued_application_jobs)
          << "a suspended filter must keep the permit of its queued job";
    resume.complete (result_t<void>::success ());
    published.get_future ().get ();
    if (calls_handler)
        state->entered.get_future ().get ();
    drain_completion_workers ();
    if (pending)
        EXPECT_TRUE (pending->await_ready ());
    EXPECT_EQ (1, completions);
    EXPECT_EQ (1u, queued_at_completion) << "the outcome was published before the permit returned";
    if (request) {
        ASSERT_TRUE (reply_kind);
        EXPECT_EQ (succeeds ? runtime::messaging::message_kind_t::response
                            : runtime::messaging::message_kind_t::error,
                   *reply_kind);
    }
    EXPECT_EQ (calls_handler ? 1 : 0, state->handler_calls);
    // An abandoned next() enters after the outcome has already returned the permit.
    const bool enters_with_permit = calls_handler && end != channel_end_t::filter_abandons_next;
    if (path == channel_path_t::server_message)
        EXPECT_EQ (enters_with_permit ? 1 : 0, entry_calls->load ());
    if (calls_handler)
        EXPECT_EQ (1u, state->queued_at_entry);
    // Every frame and callback that carried the permit is gone; only the other job remains.
    EXPECT_EQ (1u, jobs->snapshot ().queued_application_jobs);
    EXPECT_EQ (1u, jobs->snapshot ().permits_in_use);
    waiting.reset ();
    EXPECT_EQ (0u, jobs->snapshot ().queued_application_jobs);
    EXPECT_EQ (0u, jobs->snapshot ().permits_in_use);
}

class ChannelEntryPermit
    : public ::testing::TestWithParam<std::tuple<channel_path_t, channel_end_t, bool>>
{
};

TEST_P (ChannelEntryPermit, ReturnsOnceBeforeOutcomeIsPublished)
{
    const auto [path, end, request] = GetParam ();
    check_channel_permit (path, end, request);
}

std::string
channel_permit_case_name (const ::testing::TestParamInfo<ChannelEntryPermit::ParamType> &info)
{
    constexpr const char *names[] = {"AsyncFilterFailure", "SyncFilterFailure", "FilterWithoutNext",
                                     "FilterAbandonsNext", "BodyMissing",       "HandlerMissing",
                                     "HandlerFailure",     "HandlerSuccess"};
    constexpr const char *paths[] = {"", "ClientServer", "ClientServerNoFilter"};
    return std::string (paths[static_cast<std::size_t> (std::get<0> (info.param))])
           + names[static_cast<std::size_t> (std::get<1> (info.param))]
           + (std::get<2> (info.param) ? "Request" : "Send");
}

INSTANTIATE_TEST_SUITE_P (
  Outcomes,
  ChannelEntryPermit,
  ::testing::Combine (::testing::Values (channel_path_t::server_message),
                      ::testing::Values (channel_end_t::async_filter_failure,
                                         channel_end_t::sync_filter_failure,
                                         channel_end_t::filter_without_next,
                                         channel_end_t::filter_abandons_next,
                                         channel_end_t::body_missing,
                                         channel_end_t::handler_missing,
                                         channel_end_t::handler_failure_after_async_filter,
                                         channel_end_t::handler_success),
                      ::testing::Bool ()),
  channel_permit_case_name);

// The ClientServer server hands over a record whose body ingress has already located.
INSTANTIATE_TEST_SUITE_P (
  ClientServer,
  ChannelEntryPermit,
  ::testing::Combine (::testing::Values (channel_path_t::client_server),
                      ::testing::Values (channel_end_t::async_filter_failure,
                                         channel_end_t::sync_filter_failure,
                                         channel_end_t::filter_without_next,
                                         channel_end_t::filter_abandons_next,
                                         channel_end_t::handler_missing,
                                         channel_end_t::handler_failure_after_async_filter,
                                         channel_end_t::handler_success),
                      ::testing::Bool ()),
  channel_permit_case_name);

// Without a filter the permit stays on the dispatch stack until the handler enters.
INSTANTIATE_TEST_SUITE_P (
  ClientServerNoFilter,
  ChannelEntryPermit,
  ::testing::Combine (::testing::Values (channel_path_t::client_server_without_filters),
                      ::testing::Values (channel_end_t::handler_missing,
                                         channel_end_t::handler_success),
                      ::testing::Bool ()),
  channel_permit_case_name);
}
