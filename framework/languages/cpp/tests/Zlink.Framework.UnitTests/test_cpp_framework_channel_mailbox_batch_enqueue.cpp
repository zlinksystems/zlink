/* SPDX-License-Identifier: Elastic-2.0 */
#include "allocation_counter.hpp"
#include "runtime/channels/channel_host_service.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/mesh/service_mailbox.hpp"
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

fw::serializer_registry_t make_serializers ()
{
    fw::serializer_registry_t serializers;
    serializers.add<batch_request_t> (
      [] (const batch_request_t &request) {
          return fw::encoded_payload_t::from_string (std::to_string (request.value));
      },
      [] (const fw::encoded_payload_t &payload) {
          return batch_request_t{std::stoi (payload.to_string ())};
      },
      "application/json");
    serializers.add<batch_reply_t> (
      [] (const batch_reply_t &reply) {
          return fw::encoded_payload_t::from_string (std::to_string (reply.value));
      },
      [] (const fw::encoded_payload_t &payload) {
          return batch_reply_t{std::stoi (payload.to_string ())};
      },
      "application/json");
    return serializers;
}

rt::messaging::message_parts_t encode_request (const fw::serializer_registry_t &serializers,
                                               const std::string &channel_name,
                                               int value,
                                               const std::string &correlation_id)
{
    rt::messaging::envelope_header_t header;
    header.kind = rt::messaging::message_kind_t::request;
    header.channel_name = channel_name;
    header.message_name = batch_request_t::packet_name;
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
    std::vector<mesh::service_mailbox_record_t> batch;
    batch.reserve (kBatchSize);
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
        std::optional<mesh::service_mailbox_record_t> original;
        auto claim =
          mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, "orders",
                                   kBatchSize, expected_bytes, [&] (const auto &c) {
                                       original.emplace (std::move (*c->records.front ()));
                                       c->records.front ()->application.reset ();
                                   });
        ASSERT_TRUE (claim);
        EXPECT_EQ (claim->claimed_messages, 1u);
        ASSERT_TRUE (original);
        EXPECT_EQ (read_seq (*original), i);
        EXPECT_TRUE (mailbox.release (*claim));
    }
    EXPECT_EQ (mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, "orders",
                                        kBatchSize, expected_bytes, [] (const auto &) {}),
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

    std::vector<mesh::service_mailbox_record_t> records;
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
    for (std::uint32_t i = 0; i < 4; ++i) {
        EXPECT_TRUE (records[i].has_received_parts ());
        EXPECT_EQ (read_seq (records[i]), i);
        ASSERT_TRUE (records[i].application_permit.has_value ());
    }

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
    std::vector<mesh::service_mailbox_record_t> records;
    records.reserve (kCount);
    for (std::uint32_t i = 0; i < kCount; ++i)
        records.push_back (make_record ("", i + 10));

    std::size_t admitted_calls = 0;
    bool threw_bad_alloc = false;
    {
        // Fail on the 3rd node allocation (index 2).
        fw::tests::allocations_before_failure = 2;
        try {
            (void) mailbox.try_enqueue_batch_for_owner (
              "orders", records,
              [&] (mesh::service_mailbox_record_t &, std::size_t) { ++admitted_calls; });
        }
        catch (const std::bad_alloc &) {
            threw_bad_alloc = true;
        }
        fw::tests::allocations_before_failure.reset ();
    }
    EXPECT_TRUE (threw_bad_alloc);
    EXPECT_EQ (admitted_calls, 0u);
    EXPECT_EQ (mailbox.pending_messages (mesh::service_mailbox_domain_t::application), 0u);
    EXPECT_EQ (mailbox.pending_bytes (mesh::service_mailbox_domain_t::application), 0u);

    // Every original must remain intact so a retry loses zero messages.
    for (std::uint32_t i = 0; i < kCount; ++i) {
        ASSERT_TRUE (records[i].has_received_parts ());
        EXPECT_EQ (read_seq (records[i]), i + 10);
    }

    ASSERT_TRUE (mailbox.try_enqueue_batch_for_owner (
      "orders", records,
      [&] (mesh::service_mailbox_record_t &, std::size_t) { ++admitted_calls; }));
    EXPECT_EQ (admitted_calls, kCount);
    ASSERT_TRUE (mailbox.begin_application_drain ("orders"));
    for (std::uint32_t i = 0; i < kCount; ++i) {
        std::optional<mesh::service_mailbox_record_t> original;
        auto claim =
          mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, "orders", kCount,
                                   1024 * kCount, [&] (const auto &c) {
                                       original.emplace (std::move (*c->records.front ()));
                                       c->records.front ()->application.reset ();
                                   });
        ASSERT_TRUE (claim && original);
        EXPECT_EQ (read_seq (*original), i + 10);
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
                std::optional<mesh::service_mailbox_record_t> original;
                auto claim =
                  mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, "orders",
                                           64, 1024 * 1024, [&] (const auto &c) {
                                               original.emplace (std::move (*c->records.front ()));
                                               c->records.front ()->application.reset ();
                                           });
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
        std::vector<mesh::service_mailbox_record_t> batch;
        batch.reserve (kBatchSize);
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
    ASSERT_TRUE (wait_for_monitor_event (monitor, zlink::monitor_event::connection_ready, 5s));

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
    ASSERT_TRUE (wait_for_monitor_event (monitor, zlink::monitor_event::connection_ready, 5s));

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
    }

    state.release_blocking ();
    EXPECT_TRUE (
      host.wait_for_accepted_callbacks_until (std::chrono::steady_clock::now () + kSafetyTimeout));
    host.stop ();
}
} // namespace
