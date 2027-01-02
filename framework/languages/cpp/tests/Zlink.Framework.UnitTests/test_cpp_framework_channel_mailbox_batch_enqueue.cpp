/* SPDX-License-Identifier: Elastic-2.0 */
#include "allocation_counter.hpp"
#include "runtime/channels/channel_host_service.hpp"
#include "runtime/channels/channel_host_service_test_access.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/mesh/service_mailbox.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/protocol/record_envelope.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "test_completion_poller_driver.hpp"

#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink/framework.hpp>
#include <zlink/json.hpp>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace
{
using namespace std::chrono_literals;
namespace fw = zlink::framework;
namespace rt = fw::runtime;
namespace mesh = rt::mesh;

constexpr auto kSafetyTimeout = 30s;

struct batch_request_t
{
    static constexpr const char *packet_name = "channel.batch.enqueue.request";
    int value = 0;
};

struct batch_reply_t
{
    int value = 0;
};
} // namespace

template <> struct zlink::json::dto_traits<batch_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("value", &batch_request_t::value)};
};

template <> struct zlink::json::dto_traits<batch_reply_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("value", &batch_reply_t::value)};
};

namespace
{
mesh::service_mailbox_record_t make_record (const std::string &owner, std::uint32_t seq)
{
    std::vector<zlink::message_t> parts;
    parts.emplace_back (sizeof (seq));
    std::memcpy (parts.front ().data (), &seq, sizeof (seq));
    return mesh::service_mailbox_record_t::from_parts (
      owner, mesh::service_mailbox_domain_t::application, std::move (parts));
}

std::uint32_t read_seq (const mesh::service_mailbox_record_t &record)
{
    std::uint32_t value = 0;
    const auto &parts = record.parts ();
    if (!parts.empty () && parts.front ().size () == sizeof (value))
        std::memcpy (&value, parts.front ().data (), sizeof (value));
    return value;
}

std::string unique_inproc_endpoint (const char *tag)
{
    static std::atomic<unsigned> counter{0};
    std::ostringstream value;
    value << "inproc://framework-channel-batch-enqueue-" << tag << "-"
          << counter.fetch_add (1, std::memory_order_relaxed);
    return value.str ();
}

bool wait_for_monitor_event (zlink::socket_monitor_t &monitor,
                             zlink::monitor_event expected,
                             std::chrono::milliseconds timeout)
{
    zlink::poller_t poller;
    poller.add (monitor, zlink::poll_event_flag_t::pollin, 1);
    const auto deadline = std::chrono::steady_clock::now () + timeout;
    while (std::chrono::steady_clock::now () < deadline) {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          deadline - std::chrono::steady_clock::now ());
        zlink::poll_event_t ready;
        if (poller.wait (&ready, 1, remaining) != 1)
            continue;
        while (auto event = monitor.recv (zlink::recv_flags_t::dontwait)) {
            if (event->event == expected)
                return true;
        }
    }
    return false;
}

using pending_reply_t = decltype (std::declval<zlink::dealer_socket_t &> ()
                                    .request ()
                                    .message (std::declval<zlink::message_t &> ())
                                    .timeout (kSafetyTimeout)
                                    .async ()
                                    .reply);

using reply_result_t =
  decltype (std::declval<pending_reply_t &&> ().operator co_await().await_resume ());

fw::task_t<reply_result_t> await_reply_parts (pending_reply_t pending)
{
    co_return co_await std::move (pending);
}

fw::serializer_registry_t make_serializers (const std::string &content_type = "application/json")
{
    fw::serializer_registry_t serializers;
    serializers.add<batch_request_t> (
      [] (const batch_request_t &request) {
          return fw::encoded_payload_t::from_string (std::to_string (request.value));
      },
      [] (const fw::encoded_payload_t &payload) {
          return batch_request_t{std::stoi (payload.to_string ())};
      },
      content_type);
    serializers.add<batch_reply_t> (
      [] (const batch_reply_t &reply) {
          return fw::encoded_payload_t::from_string (std::to_string (reply.value));
      },
      [] (const fw::encoded_payload_t &payload) {
          return batch_reply_t{std::stoi (payload.to_string ())};
      },
      content_type);
    return serializers;
}

rt::messaging::message_parts_t
encode_request (const fw::serializer_registry_t &serializers,
                const std::string &channel_name,
                int value,
                const std::string &correlation_id,
                const std::string &packet_name = batch_request_t::packet_name)
{
    rt::messaging::envelope_header_t header;
    header.kind = rt::messaging::message_kind_t::request;
    header.channel_name = channel_name;
    header.message_name = packet_name;
    header.topic = "request";
    header.correlation_id = correlation_id;
    return rt::messaging::envelope_codec_t{}.encode_parts (header, batch_request_t{value},
                                                           serializers);
}

struct blocking_handler_state_t
{
    bool wait_blocking_entered (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        return changed.wait_for (lock, timeout, [this] { return blocking_entered; });
    }

    bool wait_fast_completed (std::size_t expected, std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        return changed.wait_for (lock, timeout,
                                 [this, expected] { return fast_completed >= expected; });
    }

    void release_blocking ()
    {
        std::lock_guard lock (mutex);
        release = true;
        changed.notify_all ();
    }

    std::mutex mutex;
    std::condition_variable changed;
    bool blocking_entered = false;
    bool release = false;
    std::size_t fast_completed = 0;
};

class blocking_and_fast_handler_t
{
  public:
    explicit blocking_and_fast_handler_t (blocking_handler_state_t &state) : _state (state) {}

    batch_reply_t handle (const batch_request_t &request)
    {
        if (request.value == 0) {
            std::unique_lock lock (_state.mutex);
            _state.blocking_entered = true;
            _state.changed.notify_all ();
            _state.changed.wait (lock, [this] { return _state.release; });
            return {1000};
        }
        {
            std::lock_guard lock (_state.mutex);
            ++_state.fast_completed;
            _state.changed.notify_all ();
        }
        return {request.value + 1};
    }

  private:
    blocking_handler_state_t &_state;
};

TEST (ChannelMailboxBatchEnqueueTest, SplicesBatchAndPreservesFifoAndSingleClaim)
{
    mesh::service_mailbox_t mailbox ("orders");
    std::size_t ready_notifications = 0;
    mailbox.bind_application_dispatch ({}, [&] (const std::string &owner) {
        EXPECT_EQ (owner, "orders");
        ++ready_notifications;
    });

    constexpr std::size_t kBatchSize = 64;
    mesh::service_mailbox_record_list_t batch;
    mesh::service_mailbox_t probe ("orders");
    ASSERT_TRUE (probe.try_enqueue_for_owner ("orders", make_record ("", 0)));
    const std::size_t single_record_bytes =
      probe.pending_bytes (mesh::service_mailbox_domain_t::application);
    ASSERT_GT (single_record_bytes, 0u);

    const std::size_t expected_bytes = single_record_bytes * kBatchSize;
    for (std::uint32_t i = 0; i < kBatchSize; ++i) {
        batch.push_back (make_record ("", i));
    }

    std::size_t admitted_calls = 0;
    mailbox.begin_application_receive_turn ();
    ASSERT_TRUE (mailbox.try_enqueue_batch_for_owner (
      "orders", batch, [&] (mesh::service_mailbox_record_t &, std::size_t index) {
          EXPECT_EQ (index, admitted_calls);
          ++admitted_calls;
      }));
    EXPECT_EQ (admitted_calls, kBatchSize);
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), kBatchSize);
    EXPECT_EQ (mailbox.pending_bytes (mesh::service_mailbox_domain_t::application), expected_bytes);
    EXPECT_EQ (ready_notifications, 0u);

    mailbox.end_application_receive_turn ();
    EXPECT_EQ (ready_notifications, 1u);

    ASSERT_TRUE (mailbox.begin_application_drain ("orders"));
    for (std::uint32_t i = 0; i < kBatchSize; ++i) {
        std::unique_ptr<mesh::service_mailbox_record_node_t> node;
        auto claim = mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, "orders",
                                              kBatchSize, expected_bytes, {}, &node);
        ASSERT_TRUE (claim);
        EXPECT_EQ (claim->claimed_messages, 1u);
        ASSERT_TRUE (node);
        EXPECT_EQ (read_seq (node->value), i);
        EXPECT_TRUE (mailbox.release (*claim));
    }
    std::unique_ptr<mesh::service_mailbox_record_node_t> empty_node;
    EXPECT_EQ (mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, "orders",
                                        kBatchSize, expected_bytes, {}, &empty_node),
               nullptr);
    mailbox.end_application_drain ("orders");
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), 0u);
    EXPECT_EQ (mailbox.pending_bytes (mesh::service_mailbox_domain_t::application), 0u);
}

TEST (ChannelMailboxBatchEnqueueTest, ClosedMailboxPreservesRecordsAndReturnsPermits)
{
    mesh::service_mailbox_t mailbox ("orders");
    mailbox.bind_application_dispatch ({}, [] (const std::string &) {});
    rt::application_job_queue_configuration_t job_cfg{};
    job_cfg.effective_max_queued_application_jobs = 8;
    job_cfg.memory_limit_bytes = 1024 * 1024;
    auto jobs = std::make_shared<rt::application_job_queue_t> (job_cfg);
    rt::application_job_queue_t::supply_request_t supply;

    auto batch_permit = supply.take_batch (
      *jobs, 0ms, [] {}, rt::application_job_queue_t::origin_t::remote, 4,
      rt::application_job_queue_t::source_kind_t::pausable);
    ASSERT_TRUE (batch_permit && *batch_permit);

    mesh::service_mailbox_record_list_t records;
    for (std::uint32_t i = 0; i < 4; ++i) {
        auto permit = (**batch_permit).take ();
        ASSERT_TRUE (permit);
        auto record = make_record ("", i);
        record.application_permit.emplace (std::move (permit));
        records.push_back (std::move (record));
    }

    mailbox.close ();

    std::size_t admitted_calls = 0;
    EXPECT_FALSE (mailbox.try_enqueue_batch_for_owner (
      "orders", records, [&] (mesh::service_mailbox_record_t &rec, std::size_t) {
          ++admitted_calls;
          rec.application_permit->mark_queued (sizeof (std::uint32_t));
      }));
    EXPECT_EQ (admitted_calls, 0u);
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), 0u);
    std::uint32_t idx = 0;
    for (auto &rec : records) {
        EXPECT_TRUE (rec.has_received_parts ());
        EXPECT_EQ (read_seq (rec), idx);
        ASSERT_TRUE (rec.application_permit.has_value ());
        ++idx;
    }
    EXPECT_EQ (idx, 4u);

    // Releasing rejected records must return every permit to the job queue.
    records.clear ();
    batch_permit.reset ();

    // Queue capacity was 8; taking all 8 confirms zero leaked permits.
    auto full = supply.take_batch (
      *jobs, 0ms, [] {}, rt::application_job_queue_t::origin_t::remote, 8,
      rt::application_job_queue_t::source_kind_t::pausable);
    ASSERT_TRUE (full && *full);
    std::size_t taken = 0;
    while (auto p = (**full).take ())
        ++taken;
    EXPECT_EQ (taken, 8u);
}

TEST (ChannelMailboxBatchEnqueueTest, NodeAllocationFailureOffLockLosesZeroMessages)
{
    mesh::service_mailbox_t mailbox ("orders");
    mailbox.bind_application_dispatch ({}, [] (const std::string &) {});

    constexpr std::size_t kCount = 5;
    mesh::service_mailbox_record_list_t records;
    for (std::uint32_t i = 0; i < kCount; ++i)
        records.push_back (make_record ("", i + 10));

    std::size_t admitted_calls = 0;
    bool threw_bad_alloc = false;
    try {
        // Fail mid-batch on the 3rd record (index 2); splice_back must not have run.
        (void) mailbox.try_enqueue_batch_for_owner (
          "orders", records, [&] (mesh::service_mailbox_record_t &, std::size_t index) {
              if (index == 2)
                  throw std::bad_alloc ();
              ++admitted_calls;
          });
    }
    catch (const std::bad_alloc &) {
        threw_bad_alloc = true;
    }
    EXPECT_TRUE (threw_bad_alloc);
    EXPECT_EQ (admitted_calls, 2u);
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), 0u);
    EXPECT_EQ (mailbox.pending_bytes (mesh::service_mailbox_domain_t::application), 0u);

    // Every original must remain intact in exact order so a retry loses zero messages.
    {
        std::uint32_t i = 0;
        for (auto &rec : records) {
            ASSERT_TRUE (rec.has_received_parts ());
            EXPECT_EQ (read_seq (rec), i + 10);
            ++i;
        }
        EXPECT_EQ (i, kCount);
    }

    admitted_calls = 0;
    ASSERT_TRUE (mailbox.try_enqueue_batch_for_owner (
      "orders", records,
      [&] (mesh::service_mailbox_record_t &, std::size_t) { ++admitted_calls; }));
    EXPECT_EQ (admitted_calls, kCount);
    ASSERT_TRUE (mailbox.begin_application_drain ("orders"));
    for (std::uint32_t i = 0; i < kCount; ++i) {
        std::unique_ptr<mesh::service_mailbox_record_node_t> node;
        auto claim = mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, "orders",
                                              kCount, 1024 * kCount, {}, &node);
        ASSERT_TRUE (claim && node);
        EXPECT_EQ (read_seq (node->value), i + 10);
        EXPECT_TRUE (mailbox.release (*claim));
    }
    mailbox.end_application_drain ("orders");
}

TEST (ChannelMailboxBatchEnqueueTest, ConcurrentBatchEnqueueNeverMissesWakeup)
{
    mesh::service_mailbox_t mailbox ("orders");
    std::mutex wake_mutex;
    std::condition_variable wake_cv;
    bool woken = false;
    bool stop_consumer = false;
    std::atomic<std::size_t> drained{0};

    constexpr std::size_t kRounds = 150;
    constexpr std::size_t kBatchSize = 8;
    constexpr std::size_t kTotal = kRounds * kBatchSize;

    mailbox.bind_application_dispatch ({}, [&] (const std::string &) {
        std::lock_guard lock (wake_mutex);
        woken = true;
        wake_cv.notify_one ();
    });

    std::thread consumer ([&] {
        for (;;) {
            {
                std::unique_lock lock (wake_mutex);
                wake_cv.wait (lock, [&] { return woken || stop_consumer; });
                if (stop_consumer && !woken)
                    break;
                woken = false;
            }
            if (!mailbox.begin_application_drain ("orders"))
                continue;
            for (;;) {
                std::unique_ptr<mesh::service_mailbox_record_node_t> node;
                auto claim = mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application,
                                                      "orders", 64, 1024 * 1024, {}, &node);
                if (!claim)
                    break;
                mailbox.release (*claim);
                if (drained.fetch_add (1, std::memory_order_acq_rel) + 1 == kTotal) {
                    std::lock_guard lock (wake_mutex);
                    wake_cv.notify_all ();
                }
            }
            mailbox.end_application_drain ("orders");
        }
    });

    for (std::size_t round = 0; round < kRounds; ++round) {
        mesh::service_mailbox_record_list_t batch;
        for (std::size_t i = 0; i < kBatchSize; ++i)
            batch.push_back (make_record ("", static_cast<std::uint32_t> (round * kBatchSize + i)));
        mailbox.begin_application_receive_turn ();
        ASSERT_TRUE (mailbox.try_enqueue_batch_for_owner ("orders", batch));
        mailbox.end_application_receive_turn ();
        if (round % 5 == 0)
            std::this_thread::yield ();
    }

    {
        std::unique_lock lock (wake_mutex);
        const bool all_drained = wake_cv.wait_for (
          lock, kSafetyTimeout, [&] { return drained.load (std::memory_order_acquire) == kTotal; });
        stop_consumer = true;
        wake_cv.notify_all ();
        EXPECT_TRUE (all_drained);
    }
    consumer.join ();
    EXPECT_EQ (drained.load (std::memory_order_acquire), kTotal);
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), 0u);
}

TEST (ChannelMailboxBatchEnqueueTest,
      LongRunningHandlerDoesNotBlockFastBatchMessagesAndStopsCleanly)
{
    auto context = std::make_shared<zlink::context_t> ();
    context->options ().auto_hwm_enabled (false);

    const std::string endpoint = unique_inproc_endpoint ("long-handler");
    const std::string channel_name = "batch-long-handler";
    const auto server_rid = zlink::routing_id_t::from ("framework-batch-long-handler-server");

    auto builder = fw::test::runtime_failure_builder ();
    builder.channel (channel_name).enable_server ().set_routing_id (server_rid).bind (endpoint);
    auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);
    auto serializers = make_serializers ();
    runtime.bind_serializers (serializers);

    fw::service_collection_t services;
    services.add_singleton<blocking_handler_state_t> ();
    auto provider = services.build_provider ();
    auto &state = provider.get_required<blocking_handler_state_t> ();
    fw::handler_registry_t handlers;
    handlers.on_request<blocking_and_fast_handler_t, batch_request_t, batch_reply_t> (
      channel_name, "request", &blocking_and_fast_handler_t::handle,
      {.packet_name = batch_request_t::packet_name});

    rt::channel_host_service_t host (std::make_shared<rt::runtime_failure_collector_t> (),
                                     builder.message_bus (), runtime.channel_snapshots (), handlers,
                                     serializers, {});
    host.start (provider);

    struct cleanup_t
    {
        blocking_handler_state_t &state;
        rt::channel_host_service_t &host;
        ~cleanup_t ()
        {
            state.release_blocking ();
            host.stop ();
        }
    } cleanup{state, host};

    zlink::dealer_socket_t client (*context);
    client.options ().linger (0ms);
    fw::test::completion_poller_driver_t completions (client);
    auto monitor = client.monitor_open (zlink::monitor_event::connection_ready);
    client.connect (endpoint);
    ASSERT_TRUE (
      wait_for_monitor_event (monitor, zlink::monitor_event::connection_ready, kSafetyTimeout));

    // Send 1 blocking request (value 0) followed by 32 fast requests in one burst.
    constexpr int kFastCount = 32;
    std::vector<pending_reply_t> pending;
    pending.reserve (kFastCount + 1);
    for (int value = 0; value <= kFastCount; ++value) {
        auto parts =
          encode_request (serializers, channel_name, value, "corr-" + std::to_string (value));
        auto record =
          rt::protocol::encode_record_parts (rt::protocol::record_kind_t::channel, parts.items ());
        pending.push_back (
          client.request ().message (record).timeout (kSafetyTimeout).async ().reply);
    }

    ASSERT_TRUE (state.wait_blocking_entered (kSafetyTimeout));
    // All 32 fast requests must finish while the blocking handler is still held.
    ASSERT_TRUE (state.wait_fast_completed (kFastCount, kSafetyTimeout));

    // Now release the blocking handler and verify all 33 replies succeed.
    state.release_blocking ();
    for (int value = 0; value <= kFastCount; ++value) {
        const auto response = await_reply_parts (std::move (pending[value])).result ();
        ASSERT_TRUE (response && response.value ().size () == 1);
        const auto view =
          rt::protocol::decode_record (response.value (), rt::protocol::record_kind_t::channel);
        const std::string payload (reinterpret_cast<const char *> (view.payload.data ()),
                                   view.payload.size ());
        const int expected = value == 0 ? 1000 : value + 1;
        EXPECT_EQ (payload, std::to_string (expected));
    }

    const auto drain_deadline = std::chrono::steady_clock::now () + kSafetyTimeout;
    host.begin_drain (drain_deadline);
    host.seal_application_dispatch ();
    EXPECT_TRUE (host.wait_for_accepted_callbacks_until (drain_deadline));
    host.stop ();
}

TEST (ChannelMailboxBatchEnqueueTest, ShutdownAndStopDuringBurstCompletesCleanly)
{
    auto context = std::make_shared<zlink::context_t> ();
    context->options ().auto_hwm_enabled (false);

    const std::string endpoint = unique_inproc_endpoint ("shutdown-burst");
    const std::string channel_name = "batch-shutdown-burst";
    const auto server_rid = zlink::routing_id_t::from ("framework-batch-shutdown-server");

    auto builder = fw::test::runtime_failure_builder ();
    builder.channel (channel_name).enable_server ().set_routing_id (server_rid).bind (endpoint);
    auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);
    auto serializers = make_serializers ();
    runtime.bind_serializers (serializers);

    fw::service_collection_t services;
    services.add_singleton<blocking_handler_state_t> ();
    auto provider = services.build_provider ();
    auto &state = provider.get_required<blocking_handler_state_t> ();
    fw::handler_registry_t handlers;
    handlers.on_request<blocking_and_fast_handler_t, batch_request_t, batch_reply_t> (
      channel_name, "request", &blocking_and_fast_handler_t::handle,
      {.packet_name = batch_request_t::packet_name});

    rt::channel_host_service_t host (std::make_shared<rt::runtime_failure_collector_t> (),
                                     builder.message_bus (), runtime.channel_snapshots (), handlers,
                                     serializers, {});
    host.start (provider);

    zlink::dealer_socket_t client (*context);
    client.options ().linger (0ms);
    fw::test::completion_poller_driver_t completions (client);
    auto monitor = client.monitor_open (zlink::monitor_event::connection_ready);
    client.connect (endpoint);
    ASSERT_TRUE (
      wait_for_monitor_event (monitor, zlink::monitor_event::connection_ready, kSafetyTimeout));

    // Seal the mailbox, then send a burst of requests to exercise batch rejection on closed mailbox.
    host.begin_drain (std::chrono::steady_clock::now () + kSafetyTimeout);
    host.seal_application_dispatch ();

    constexpr int kBurstCount = 16;
    std::vector<pending_reply_t> pending;
    pending.reserve (kBurstCount);
    for (int value = 1; value <= kBurstCount; ++value) {
        auto parts =
          encode_request (serializers, channel_name, value, "closed-" + std::to_string (value));
        auto record =
          rt::protocol::encode_record_parts (rt::protocol::record_kind_t::channel, parts.items ());
        pending.push_back (
          client.request ().message (record).timeout (kSafetyTimeout).async ().reply);
    }

    for (int i = 0; i < kBurstCount; ++i) {
        const auto response = await_reply_parts (std::move (pending[i])).result ();
        ASSERT_TRUE (response && response.value ().size () == 1);
        const auto view =
          rt::protocol::decode_record (response.value (), rt::protocol::record_kind_t::channel);
        const auto header = rt::messaging::envelope_codec_t{}.decode_header (view.head, false);
        ASSERT_TRUE (header);
        EXPECT_EQ (header.value ().kind, rt::messaging::message_kind_t::error);
        ASSERT_TRUE (header.value ().error_code.has_value ());
        EXPECT_EQ (*header.value ().error_code, "shutting_down");
    }

    state.release_blocking ();
    EXPECT_TRUE (
      host.wait_for_accepted_callbacks_until (std::chrono::steady_clock::now () + kSafetyTimeout));
    host.stop ();
}

TEST (ChannelMailboxBatchEnqueueTest, MidBatchExceptionStillProcessesEarlierMessages)
{
    auto context = std::make_shared<zlink::context_t> ();
    context->options ().auto_hwm_enabled (false);

    const std::string endpoint = unique_inproc_endpoint ("mid-batch-exception");
    const std::string channel_name = "batch-exc";
    const auto server_rid = zlink::routing_id_t::from ("framework-batch-mid-exc-server");

    fw::dispatch_options_t options;
    options.message_flow (fw::message_flow_log_mode_t::normal);
    options.trace_sample_rate (0.0);
    fw::detail::dispatch_options_access_t::set_observer_for_tests (
      options, [] (const fw::message_flow_event_t &) {});

    auto builder = fw::test::runtime_failure_builder ();
    fw::detail::apply_dispatch_options (builder, options);
    builder.channel (channel_name).enable_server ().set_routing_id (server_rid).bind (endpoint);
    auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);
    auto serializers = make_serializers ("text/plain");
    runtime.bind_serializers (serializers);

    fw::service_collection_t services;
    services.add_singleton<blocking_handler_state_t> ();
    auto provider = services.build_provider ();
    fw::handler_registry_t handlers;
    handlers.on_request<blocking_and_fast_handler_t, batch_request_t, batch_reply_t> (
      channel_name, "request", &blocking_and_fast_handler_t::handle, {.packet_name = "batch.req"});

    std::atomic_size_t diagnostic_count{0};
    if (auto runtime_failures = runtime.runtime_failures ()) {
        runtime_failures->bind_runtime_reporter (
          [&] (std::exception_ptr) { diagnostic_count.fetch_add (1, std::memory_order_relaxed); });
    }

    auto jobs =
      std::make_shared<rt::application_job_queue_t> (rt::application_job_queue_configuration_t{
        fw::application_job_queue_profile_t::balanced, std::nullopt, 1, 128});
    auto listeners = std::make_shared<rt::listener_status_registry_t> ();
    std::atomic_bool stop{false};
    rt::manual_channel_server_test_access_t server (
      builder.message_bus (), runtime.channel_snapshots ().front (), provider, serializers,
      handlers, stop, jobs, listeners, std::make_unique<rt::offload_executor_t> ());

    zlink::dealer_socket_t client (*context);
    client.options ().linger (0ms);
    fw::test::completion_poller_driver_t completions (client);
    auto monitor = client.monitor_open (zlink::monitor_event::connection_ready);
    client.connect (endpoint);
    ASSERT_TRUE (
      wait_for_monitor_event (monitor, zlink::monitor_event::connection_ready, kSafetyTimeout));

    auto send_request = [&] (int value, const std::string &corr) {
        auto parts = encode_request (serializers, channel_name, value, corr, "batch.req");
        auto record =
          rt::protocol::encode_record_parts (rt::protocol::record_kind_t::channel, parts.items ());
        auto submission = client.request ().message (record).timeout (kSafetyTimeout).async ();
        EXPECT_EQ (submission.result, ZLINK_SUBMIT_OK);
        return std::move (submission.reply);
    };

    // Turn 1 (warmup): drains connect monitor events, reserves _receive_batch, and warms up
    // telemetry so subsequent turns have zero one-time allocations.
    {
        auto warmup = send_request (100, "warm-1");
        ASSERT_TRUE (server.run_turn ());
        const auto response = await_reply_parts (std::move (warmup)).result ();
        ASSERT_TRUE (response && response.value ().size () == 1);
    }

    // Turn 2 (calibration): measure the exact receive-loop allocations for one message
    // (before the mailbox node allocation in try_enqueue_batch_for_owner).
    std::array<fw::tests::allocation_event_t, 64> events{};
    fw::tests::allocation_event_log_t log{events.data (), events.size ()};
    {
        auto cal = send_request (101, "cal-1");
        fw::tests::allocation_event_log = &log;
        (void) fw::tests::measure_allocations ([&] { ASSERT_TRUE (server.run_turn ()); });
        fw::tests::allocation_event_log = nullptr;
        const auto response = await_reply_parts (std::move (cal)).result ();
        ASSERT_TRUE (response && response.value ().size () == 1);
    }
    ASSERT_FALSE (log.overflow);
    std::size_t per_message_allocs = 0;
    while (per_message_allocs < log.count
           && events[per_message_allocs].size != sizeof (mesh::service_mailbox_record_node_t)) {
        ++per_message_allocs;
    }
    ASSERT_GT (per_message_allocs, 1u);
    ASSERT_LT (per_message_allocs, log.count);

    // Queue 4 requests together so they arrive in one receive batch.
    constexpr int kCount = 4;
    std::vector<pending_reply_t> pending;
    pending.reserve (kCount);
    // request().async() calls submit_raw_request_state() synchronously on the calling thread and
    // flushes directly into the inproc peer pipe (ZLINK_SUBMIT_OK above), so all 4 requests are
    // already queued on the server socket without sleeping.
    for (int value = 1; value <= kCount; ++value) {
        pending.push_back (send_request (value, "mid-" + std::to_string (value)));
    }

    // Turn 3: fail on the 3rd message prepare_application() allocation (after messages 1 and 2
    // are already in _receive_batch). The catch block must enqueue messages 1 and 2 first rather
    // than rejecting them as shutting_down, then Turn 4 delivers message 4.
    fw::tests::allocations_before_failure = 2 * per_message_allocs + 2;
    ASSERT_TRUE (server.run_turn ());
    const bool failure_triggered = !fw::tests::allocations_before_failure.has_value ();
    fw::tests::allocations_before_failure.reset ();
    EXPECT_TRUE (failure_triggered);
    EXPECT_GT (diagnostic_count.load (std::memory_order_relaxed), 0u);

    for (int idx : {0, 1, 3}) {
        const auto response = await_reply_parts (std::move (pending[idx])).result ();
        ASSERT_TRUE (response && response.value ().size () == 1) << "idx=" << idx;
        const auto view =
          rt::protocol::decode_record (response.value (), rt::protocol::record_kind_t::channel);
        const auto header = rt::messaging::envelope_codec_t{}.decode_header (view.head, false);
        ASSERT_TRUE (header) << "idx=" << idx;
        EXPECT_EQ (header.value ().kind, rt::messaging::message_kind_t::response)
          << "idx=" << idx << " error_code="
          << (header.value ().error_code ? std::string_view (*header.value ().error_code)
                                         : std::string_view ("<none>"));
        if (header.value ().kind == rt::messaging::message_kind_t::response) {
            const std::string payload (reinterpret_cast<const char *> (view.payload.data ()),
                                       view.payload.size ());
            EXPECT_EQ (payload, std::to_string ((idx + 1) + 1)) << "idx=" << idx;
        }
    }

    stop.store (true, std::memory_order_release);
    server.stop ();
}

TEST (ChannelMailboxBatchEnqueueTest,
      RejectsNonApplicationDomainAndClearsRecordsImmediatelyAfterSplice)
{
    mesh::service_mailbox_t mailbox ("orders");
    bool throw_on_ready = false;
    mailbox.bind_application_dispatch ({}, [&] (const std::string &) {
        if (throw_on_ready)
            throw std::runtime_error ("injected ready callback failure");
    });

    // Infrastructure domain records must be rejected with invalid_argument and stay intact.
    mesh::service_mailbox_record_list_t infra_records;
    auto infra_it = infra_records.push_back (make_record ("", 1));
    infra_it->domain = mesh::service_mailbox_domain_t::infrastructure;
    EXPECT_THROW ((void) mailbox.try_enqueue_batch_for_owner ("orders", infra_records),
                  std::invalid_argument);
    ASSERT_EQ (infra_records.size (), 1u);
    EXPECT_TRUE (infra_records.begin ()->has_received_parts ());

    // When an exception occurs after splice_back (e.g. ready callback throws), records must
    // already be empty so the caller never double-rejects already-enqueued originals.
    mesh::service_mailbox_record_list_t app_records;
    app_records.push_back (make_record ("", 10));
    app_records.push_back (make_record ("", 11));
    throw_on_ready = true;
    EXPECT_THROW ((void) mailbox.try_enqueue_batch_for_owner ("orders", app_records),
                  std::runtime_error);
    EXPECT_TRUE (app_records.empty ());
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), 2u);
}
TEST (ChannelMailboxBatchEnqueueTest, MetadataStoragePreservesValueSemanticsAndNothrowMove)
{
    static_assert (std::is_nothrow_move_constructible_v<mesh::service_mailbox_record_t>);
    static_assert (std::is_nothrow_move_constructible_v<rt::messaging::envelope_metadata_t>);
    static_assert (std::is_nothrow_move_constructible_v<fw::detail::stream_metadata_t>);

    rt::messaging::envelope_metadata_t empty_env;
    rt::messaging::envelope_metadata_t env{{"k1", "v1"}};
    EXPECT_FALSE (env.empty ());
    EXPECT_EQ (env.size (), 1u);
    EXPECT_NE (env, empty_env);

    rt::messaging::envelope_metadata_t env_copy (env);
    env_copy.insert_or_assign ("k1", "v2");
    EXPECT_EQ (env.at ("k1"), "v1");
    EXPECT_EQ (env_copy.at ("k1"), "v2");

    rt::messaging::envelope_metadata_t env_moved (std::move (env_copy));
    EXPECT_TRUE (env_copy.empty ());
    EXPECT_EQ (env_moved.at ("k1"), "v2");
    const auto taken = std::move (env_moved).take_values ();
    EXPECT_EQ (taken.at ("k1"), "v2");
    EXPECT_TRUE (env_moved.empty ());

    fw::detail::stream_metadata_t stream_meta;
    stream_meta.with ("s1", "a");
    fw::detail::stream_metadata_t stream_copy (stream_meta);
    stream_copy.with ("s1", "b");
    EXPECT_EQ (stream_meta.find ("s1"), "a");
    EXPECT_EQ (stream_copy.find ("s1"), "b");

    fw::detail::stream_metadata_t stream_moved (std::move (stream_copy));
    EXPECT_TRUE (stream_copy.empty ());
    EXPECT_EQ (stream_moved.find ("s1"), "b");
}
} // namespace

#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
TEST (ChannelMailboxBatchEnqueueTest, ChannelHostServiceZeroRecordMovesOnInboundPath)
{
    auto context = std::make_shared<zlink::context_t> ();
    context->options ().auto_hwm_enabled (false);

    const std::string endpoint = unique_inproc_endpoint ("zero-move-e2e");
    const std::string channel_name = "batch-zero-move";
    const auto server_rid = zlink::routing_id_t::from ("framework-batch-zero-move-server");

    auto builder = fw::test::runtime_failure_builder ();
    builder.channel (channel_name).enable_server ().set_routing_id (server_rid).bind (endpoint);
    auto runtime = fw::detail::channel_runtime_t::from (builder.message_bus ());
    runtime.bind_core_context (context);
    auto serializers = make_serializers ();
    runtime.bind_serializers (serializers);

    fw::service_collection_t services;
    services.add_singleton<blocking_handler_state_t> ();
    auto provider = services.build_provider ();
    auto &state = provider.get_required<blocking_handler_state_t> ();
    fw::handler_registry_t handlers;
    handlers.on_request<blocking_and_fast_handler_t, batch_request_t, batch_reply_t> (
      channel_name, "request", &blocking_and_fast_handler_t::handle,
      {.packet_name = batch_request_t::packet_name});

    constexpr int kCount = 16;
    std::atomic<std::size_t> record_moves{0};
    struct probe_guard_t
    {
        explicit probe_guard_t (std::atomic<std::size_t> &counter)
        {
            mesh::service_mailbox_record_move_counter.store (&counter, std::memory_order_release);
        }
        ~probe_guard_t ()
        {
            mesh::service_mailbox_record_move_counter.store (nullptr, std::memory_order_release);
        }
    } guard (record_moves);

    rt::channel_host_service_t host (std::make_shared<rt::runtime_failure_collector_t> (),
                                     builder.message_bus (), runtime.channel_snapshots (), handlers,
                                     serializers, {});
    host.start (provider);

    zlink::dealer_socket_t client (*context);
    client.options ().linger (0ms);
    fw::test::completion_poller_driver_t completions (client);
    auto monitor = client.monitor_open (zlink::monitor_event::connection_ready);
    client.connect (endpoint);
    ASSERT_TRUE (
      wait_for_monitor_event (monitor, zlink::monitor_event::connection_ready, kSafetyTimeout));

    record_moves.store (0, std::memory_order_release);
    std::vector<pending_reply_t> pending;
    pending.reserve (kCount);
    for (int value = 1; value <= kCount; ++value) {
        auto parts =
          encode_request (serializers, channel_name, value, "zm-" + std::to_string (value));
        auto record =
          rt::protocol::encode_record_parts (rt::protocol::record_kind_t::channel, parts.items ());
        pending.push_back (
          client.request ().message (record).timeout (kSafetyTimeout).async ().reply);
    }
    for (int i = 0; i < kCount; ++i) {
        const auto response = await_reply_parts (std::move (pending[i])).result ();
        ASSERT_TRUE (response && response.value ().size () == 1);
    }
    const auto observed_moves = record_moves.load (std::memory_order_acquire);
    host.stop ();
    EXPECT_EQ (observed_moves, 0u)
      << "service_mailbox_record_t moves for " << kCount << " requests = " << observed_moves;
}
#endif

TEST (ChannelMailboxBatchEnqueueTest,
      IndependentClaimReadyCallbackThrowReleasesCreditOnceAndDestroysNodeOffLock)
{
    mesh::service_mailbox_t mailbox ("orders");
    bool throw_on_ready = false;
    mailbox.bind_application_dispatch ({}, [&] (const std::string &) {
        if (throw_on_ready)
            throw std::runtime_error ("injected ready callback failure on claim");
    });

    bool destroyed_off_lock = false;
    std::atomic<int> destroyed_count{0};
    struct off_lock_guard_t
    {
        mesh::service_mailbox_t *mailbox;
        bool *destroyed_off_lock;
        std::atomic<int> *destroyed_count;
        ~off_lock_guard_t ()
        {
            // Calling pending_messages acquires mailbox mutex; if destroyed under lock this would
            // deadlock.
            (void) mailbox->pending_messages (mesh::service_mailbox_domain_t::application);
            *destroyed_off_lock = true;
            destroyed_count->fetch_add (1, std::memory_order_acq_rel);
        }
    };

    mesh::service_mailbox_record_list_t batch;
    auto first = std::make_unique<mesh::service_mailbox_record_node_t> ();
    first->value = make_record ("", 100);
    std::shared_ptr<off_lock_guard_t> guard (
      new off_lock_guard_t{&mailbox, &destroyed_off_lock, &destroyed_count});
    first->value.before_application_handler = [guard] {};
    guard.reset ();
    batch.push_back (std::move (first));
    batch.push_back (make_record ("", 101));

    ASSERT_TRUE (mailbox.try_enqueue_batch_for_owner ("orders", batch));
    ASSERT_TRUE (batch.empty ());
    ASSERT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), 2u);

    // Claiming the first record republishes "orders" for the second record; throw in ready callback.
    ASSERT_TRUE (mailbox.begin_application_drain ("orders"));
    throw_on_ready = true;
    std::unique_ptr<mesh::service_mailbox_record_node_t> node;
    EXPECT_THROW ((void) mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application,
                                                  "orders", 1, 1024 * 1024, {}, &node),
                  std::runtime_error);
    EXPECT_EQ (node, nullptr);
    EXPECT_TRUE (destroyed_off_lock);
    EXPECT_EQ (destroyed_count.load (std::memory_order_acquire), 1);
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), 1u);

    // The second record must still be claimable cleanly.
    throw_on_ready = false;
    auto claim = mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, "orders", 1,
                                          1024 * 1024, {}, &node);
    ASSERT_TRUE (claim && node);
    EXPECT_EQ (read_seq (node->value), 101u);
    EXPECT_TRUE (mailbox.release (*claim));
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), 0u);
}

TEST (ChannelMailboxBatchEnqueueTest, IndependentClaimUnlinksSlotSafelyWithoutOwnershipCycle)
{
    mesh::service_mailbox_t mailbox ("orders");
    mailbox.bind_application_dispatch ({}, [] (const std::string &) {});

    auto lifetime = std::make_shared<int> (7);
    std::weak_ptr<int> weak_payload = lifetime;
    auto node_in = std::make_unique<mesh::service_mailbox_record_node_t> ();
    node_in->value = make_record ("", 55);
    node_in->value.before_application_handler = [lifetime] {};
    lifetime.reset ();

    ASSERT_TRUE (mailbox.try_enqueue_for_owner ("orders", node_in));
    EXPECT_EQ (node_in, nullptr);

    std::unique_ptr<mesh::service_mailbox_record_node_t> node_out;
    auto claim = mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, "orders", 1,
                                          1024 * 1024, {}, &node_out);
    ASSERT_TRUE (claim && node_out);
    std::weak_ptr<mesh::service_mailbox_claim_t> weak_claim = claim;

    // Unlinked slot iterator must be null-guarded in take/prepare/release.
    EXPECT_FALSE (mailbox.take ({claim, 0}).has_value ());
    EXPECT_FALSE (mailbox.prepare ({claim, 0}, [] (auto &) { return 1; }).has_value ());
    EXPECT_TRUE (mailbox.release (*claim));
    EXPECT_FALSE (mailbox.release (*claim));
    EXPECT_FALSE (node_out->value.transferred ());

    // Dropping claim before node leaves node alive; dropping node destroys both without a cycle.
    claim.reset ();
    EXPECT_FALSE (weak_payload.expired ());
    node_out.reset ();
    EXPECT_TRUE (weak_payload.expired ());
    EXPECT_TRUE (weak_claim.expired ());
}

#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
TEST (ChannelMailboxBatchEnqueueTest, ZeroRecordMovesOnListBatchEnqueueAndIndependentClaim)
{
    mesh::service_mailbox_t mailbox ("orders");
    mailbox.bind_application_dispatch ({}, [] (const std::string &) {});

    constexpr std::uint32_t kCount = 16;
    std::atomic<std::size_t> moves{0};
    struct probe_guard_t
    {
        explicit probe_guard_t (std::atomic<std::size_t> &c)
        {
            mesh::service_mailbox_record_move_counter.store (&c, std::memory_order_release);
        }
        ~probe_guard_t ()
        {
            mesh::service_mailbox_record_move_counter.store (nullptr, std::memory_order_release);
        }
    } guard (moves);

    mesh::service_mailbox_record_list_t batch;
    for (std::uint32_t i = 0; i < kCount; ++i) {
        auto node = std::make_unique<mesh::service_mailbox_record_node_t> ();
        node->value.domain = mesh::service_mailbox_domain_t::application;
        std::vector<zlink::message_t> parts;
        parts.emplace_back (sizeof (i));
        std::memcpy (parts.front ().data (), &i, sizeof (i));
        node->value.replace_parts (std::move (parts));
        batch.push_back (std::move (node));
    }

    ASSERT_TRUE (mailbox.try_enqueue_batch_for_owner ("orders", batch));
    ASSERT_TRUE (batch.empty ());

    ASSERT_TRUE (mailbox.begin_application_drain ("orders"));
    for (std::uint32_t i = 0; i < kCount; ++i) {
        std::unique_ptr<mesh::service_mailbox_record_node_t> node;
        auto claim = mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, "orders",
                                              kCount, 1024 * kCount, {}, &node);
        ASSERT_TRUE (claim && node);
        EXPECT_EQ (read_seq (node->value), i);
        EXPECT_TRUE (mailbox.release (*claim));
    }
    mailbox.end_application_drain ("orders");
    EXPECT_EQ (moves.load (std::memory_order_acquire), 0u);
}
#endif
