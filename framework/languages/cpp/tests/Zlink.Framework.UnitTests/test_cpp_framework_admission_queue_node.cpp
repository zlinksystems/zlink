/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/host/runtime_failure_collector.hpp"
#include "runtime/streams/admission_queue_node.hpp"
#include "runtime/streams/admission_queue_state.hpp"
#include "runtime/streams/stream_host_ingress.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "../support/cpp_source_root.hpp"

#include <zlink/framework.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <deque>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <utility>
#include <vector>

namespace zlink::framework::detail
{
void configure_stream_dispatch_executor ();
void shutdown_stream_dispatch_executor () noexcept;
}

namespace
{
namespace fw = zlink::framework;
namespace aq = fw::runtime::admission_queue;
using aq::json_t;
using namespace std::chrono_literals;

void require (bool condition, std::string_view message)
{
    if (!condition)
        throw std::runtime_error (std::string (message));
}

struct session_t final : fw::packet_stream_session_t
{
    explicit session_t (bool fail) : fail_handler (fail) {}

    fw::task_t<void> on_connected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }
    fw::task_t<void> on_packet (fw::stream_t &,
                                const fw::session_message_context_t &,
                                const fw::message_t &) override
    {
        ++calls;
        if (fail_handler)
            throw fw::framework_exception_t (fw::framework_error_kind_t::internal_failure,
                                             "test authentication failure");
        co_return;
    }

    std::atomic_int calls{0};
    bool fail_handler;
};

struct outcome_t
{
    fw::result_t<void> result;
    fw::detail::stream_metadata_t metadata;
};

constexpr int enqueue_limit = 16;

struct spot_t
{
    struct request_t
    {
        std::string packet;
        json_t message;
        fw::task_completion_source_t<json_t> reply;
    };

    aq::queue_node_t::clock_t::time_point now{};
    aq::queue_node_t::clock_t::time_point due{};
    unsigned deadline_generation{};
    struct timer_t
    {
        unsigned generation;
        aq::queue_node_t::clock_t::time_point due;
        std::function<void ()> wake;
    };
    std::vector<timer_t> timers;
    bool throw_next_schedule{};
    std::function<void ()> before_submit;
    std::function<void ()> before_request;
    std::vector<std::chrono::milliseconds> budgets;
    std::deque<request_t> pending;
    std::vector<aq::connection_t> submitted;
    int outstanding{};
    int peak{};
    int released{};
    aq::queue_state_t state{nullptr, std::nullopt, 42};

    std::shared_ptr<aq::queue_node_t> node (unsigned char id)
    {
        aq::queue_node_t::ports_t ports{
          [id] { return aq::node_t{{std::byte{id}}, 1}; },
          [] { return aq::owner_t{"owner", 1}; },
          [this] (const char *packet, json_t message, std::chrono::milliseconds timeout) {
              if (auto action = std::exchange (before_request, {}))
                  action ();
              if (std::string_view (packet) == aq::enqueue_packet) {
                  budgets.push_back (timeout);
                  submitted.push_back (aq::read_enqueue (message));
                  peak = std::max (peak, ++outstanding);
              }
              pending.push_back ({packet, std::move (message), {}});
              return pending.back ().reply.task ();
          },
          [this] (const aq::release_t &release) {
              require (release.permit_id == 7, "wrong permit");
              ++released;
              return fw::task_t<void> (fw::result_t<void>::success ());
          },
          30s,
          [this] { return now; },
          [this] (auto at, auto callback) {
              if (std::exchange (throw_next_schedule, false))
                  throw std::runtime_error ("test timer scheduling failure");
              const auto generation = ++deadline_generation;
              due = at;
              timers.push_back ({generation, at, std::move (callback)});
              return [this, generation] {
                  const auto timer =
                    std::find_if (timers.begin (), timers.end (), [generation] (const auto &item) {
                        return item.generation == generation;
                    });
                  if (timer != timers.end ())
                      timer->wake = {};
              };
          },
          [this] (const aq::connection_t &identity) {
              auto payload = aq::write_enqueue (identity);
              if (auto action = std::exchange (before_submit, {}))
                  action ();
              return payload;
          }};
        return std::make_shared<aq::queue_node_t> (aq::settings_t{"queue", nullptr, 1},
                                                   std::move (ports));
    }

    void advance (std::chrono::milliseconds elapsed)
    {
        now += elapsed;
        while (true) {
            const auto timer =
              std::find_if (timers.begin (), timers.end (),
                            [this] (const auto &item) { return item.wake && item.due <= now; });
            if (timer == timers.end ())
                break;
            auto callback = std::exchange (timer->wake, {});
            callback ();
        }
    }

    bool has_active_timer () const
    {
        return std::any_of (timers.begin (), timers.end (),
                            [] (const auto &timer) { return static_cast<bool> (timer.wake); });
    }

    void next ()
    {
        require (!pending.empty (), "no pending Spot request");
        auto request = std::move (pending.front ());
        pending.pop_front ();
        json_t response;
        if (request.packet == aq::enqueue_packet) {
            --outstanding;
            response = aq::write_admission_message (
              state.enqueue (aq::read_enqueue (request.message), aq::queue_time_t::now ()));
        } else if (request.packet == aq::report_packet) {
            response = aq::write_admission_message (aq::report_reply_t{42, {}});
        } else {
            require (request.packet == aq::admit_packet, "unexpected request");
            response = aq::write_admit_reply (7);
        }
        request.reply.complete (fw::result_t<json_t>::success (std::move (response)));
    }

    void drain ()
    {
        while (!pending.empty ())
            next ();
    }
};

aq::connection_t connection (unsigned char node, int session)
{
    return {{std::byte{node}},
            1,
            "login",
            {static_cast<std::byte> (session >> 8), static_cast<std::byte> (session & 255)}};
}

void control_progress ()
{
    spot_t spot;
    auto node = spot.node (1);
    auto initial = node->report (1, 0);
    spot.next ();
    initial.result ().value ();
    std::vector<fw::task_t<aq::delivery_value_t>> requests;
    for (int i = 1; i <= 512; ++i)
        requests.push_back (node->enqueue (connection (1, i)));
    auto report = node->report (1, 0);
    auto permit = [&] {
        auto admit = node->admit (connection (1, 0), 42);
        for (int i = 0; i < enqueue_limit + 2; ++i)
            spot.next ();
        const bool progress =
          report.await_ready () && admit.await_ready () && !requests.back ().await_ready ();
        std::cout << "control progress: report=" << report.await_ready ()
                  << " admit=" << admit.await_ready () << " peak=" << spot.peak << '\n';
        spot.drain ();
        require (progress, "control requests did not progress within the enqueue window");
        report.result ().value ();
        auto result = admit.result ().value ();
        require (result != nullptr && spot.released == 0, "permit was not granted");
        return result;
    }();
    permit.reset ();
    require (spot.released == 1, "permit was not released exactly once");
}

void node_windows ()
{
    spot_t spot;
    constexpr int count = 3;
    std::vector<std::shared_ptr<aq::queue_node_t>> nodes;
    for (int id = 1; id <= count; ++id)
        nodes.push_back (spot.node (id));
    std::vector<fw::task_t<aq::delivery_value_t>> requests;
    for (int id = 1; id <= count; ++id) {
        for (int i = 1; i <= 256; ++i)
            requests.push_back (nodes[id - 1]->enqueue (connection (id, i)));
        require (spot.outstanding == id * enqueue_limit, "unexpected node enqueue window");
    }
    const auto initial = spot.outstanding;
    spot.drain ();
    std::cout << "nodes=" << count << " peak=" << spot.peak << '\n';
    require (initial == count * enqueue_limit && spot.peak == initial,
             "unexpected aggregate enqueue window");
    require (spot.submitted.size () == requests.size (), "missing registration");
    std::vector<int> sequence (count + 1);
    for (const auto &item : spot.submitted) {
        const auto id = std::to_integer<unsigned char> (item.node_rid.front ());
        require (item == connection (id, ++sequence.at (id)), "node FIFO changed");
    }
    for (auto &request : requests)
        require (request.await_ready () && request.result ().has_value (), "missing reply");
}

void session_end ()
{
    spot_t spot;
    auto node = spot.node (1);
    for (int i = 1; i <= enqueue_limit; ++i)
        (void) node->enqueue (connection (1, i));
    const auto closed = connection (1, 100);
    const auto waiting = connection (1, 101);
    auto first = node->enqueue (closed);
    auto second = node->enqueue (waiting);
    auto third = node->enqueue (closed);
    auto duplicate = node->enqueue (waiting);
    node->ended (closed);
    require (first.await_ready () && !first.result () && third.await_ready () && !third.result (),
             "closed session was not cancelled");
    spot.drain ();
    auto again = node->enqueue (waiting);
    spot.drain ();
    require (spot.submitted.size () == enqueue_limit + 2
               && second.result ().value () == duplicate.result ().value ()
               && second.result ().value () == again.result ().value (),
             "session re-registration changed position");
}

void registration_deadlines ()
{
    spot_t spot;
    auto node = spot.node (1);
    for (int i = 1; i <= enqueue_limit; ++i)
        (void) node->enqueue (connection (1, i));
    auto expired = node->enqueue (connection (1, 17));
    const auto first = connection (1, 18);
    auto early = node->enqueue (first);
    spot.advance (5s);
    auto second = node->enqueue (connection (1, 19));
    auto late = node->enqueue (first);
    spot.advance (25s);
    require (expired.await_ready () && early.await_ready ()
               && expired.result ().error_kind () == fw::framework_error_kind_t::deadline_exceeded
               && early.result ().error_kind () == fw::framework_error_kind_t::deadline_exceeded
               && !late.await_ready (),
             "registration deadlines did not follow arrival order");
    spot.next ();
    require (spot.submitted.back () == first && spot.budgets.back () == 5s,
             "registration did not retain its position and remaining budget");
    auto active = node->enqueue (first);
    spot.drain ();
    require (spot.submitted.size () == enqueue_limit + 2 && second.result ()
               && late.result ().value () == active.result ().value (),
             "unexpected registration delivery");
}

void earlier_registration_deadline_reschedules_watch ()
{
    spot_t spot;
    auto node = spot.node (1);
    spot.now = aq::queue_node_t::clock_t::time_point{100s};
    for (int i = 1; i <= enqueue_limit; ++i)
        (void) node->enqueue (connection (1, i));

    spot.now = aq::queue_node_t::clock_t::time_point{25s};
    auto later = node->enqueue (connection (1, 17));
    require (spot.due == aq::queue_node_t::clock_t::time_point{55s},
             "unexpected initial deadline timer");

    spot.now = aq::queue_node_t::clock_t::time_point{0s};
    auto earlier = node->enqueue (connection (1, 18));
    require (spot.due == aq::queue_node_t::clock_t::time_point{30s},
             "earlier deadline did not reschedule the timer");

    spot.advance (30s);
    require (earlier.await_ready () && !earlier.result () && !later.await_ready (),
             "earlier registration deadline was delayed");
    spot.advance (25s);
    require (later.await_ready () && !later.result (), "later registration deadline was delayed");
    spot.drain ();
}

void failed_earlier_registration_deadline_keeps_existing_watch ()
{
    spot_t spot;
    auto node = spot.node (1);
    spot.now = aq::queue_node_t::clock_t::time_point{100s};
    for (int i = 1; i <= enqueue_limit; ++i)
        (void) node->enqueue (connection (1, i));

    spot.now = aq::queue_node_t::clock_t::time_point{25s};
    auto later = node->enqueue (connection (1, 17));
    require (spot.due == aq::queue_node_t::clock_t::time_point{55s},
             "unexpected initial deadline timer");

    spot.now = aq::queue_node_t::clock_t::time_point{0s};
    spot.throw_next_schedule = true;
    bool threw = false;
    try {
        (void) node->enqueue (connection (1, 18));
    }
    catch (const std::runtime_error &) {
        threw = true;
    }
    require (threw && spot.due == aq::queue_node_t::clock_t::time_point{55s},
             "failed reschedule changed the existing timer");

    spot.advance (55s);
    require (later.await_ready () && !later.result (),
             "existing registration deadline was lost after a failed reschedule");
    spot.drain ();
}

void shared_registrations ()
{
    spot_t spot;
    auto node = spot.node (1);
    for (int i = 1; i <= enqueue_limit; ++i)
        (void) node->enqueue (connection (1, i));
    const auto first = connection (1, 17);
    auto original = node->enqueue (first);
    spot.advance (7s);
    auto next = node->enqueue (connection (1, 18));
    auto duplicate = node->enqueue (first);
    spot.next ();
    require (spot.submitted.back () == first && spot.budgets.back () == 30s,
             "unexpected registration order or budget");
    spot.drain ();
    require (spot.submitted.size () == enqueue_limit + 2 && next.result ()
               && original.result ().value () == duplicate.result ().value (),
             "duplicate registration did not share delivery");
}

void registration_batch ()
{
    spot_t spot;
    auto node = spot.node (1);
    std::vector<fw::task_t<aq::delivery_value_t>> requests;
    for (int i = 1; i <= 1000; ++i) {
        requests.push_back (node->enqueue (connection (1, i)));
        spot.advance (1ms);
    }
    auto duplicate = node->enqueue (connection (1, 501));
    node->ended (connection (1, 800));
    spot.advance (29500ms);
    require (requests[500].await_ready () && !requests[500].result ()
               && !requests[501].await_ready () && !duplicate.await_ready ()
               && requests[799].await_ready () && !requests[799].result (),
             "unexpected registration lifetime");
    spot.next ();
    require (spot.submitted.back () == connection (1, 501) && spot.budgets.back () == 500ms,
             "unexpected first live registration");
    spot.advance (500ms);
    spot.drain ();
    require (!spot.has_active_timer () && spot.submitted.size () == enqueue_limit + 1
               && !duplicate.result (),
             "unexpected batch submissions");
}

void deadline_at_submission ()
{
    spot_t spot;
    auto node = spot.node (1);
    for (int i = 1; i <= enqueue_limit; ++i)
        (void) node->enqueue (connection (1, i));
    auto waiting = node->enqueue (connection (1, 17));
    spot.now += 30s;
    spot.next ();
    require (waiting.await_ready () && !waiting.result ()
               && spot.submitted.size () == enqueue_limit,
             "registration advanced beyond its deadline");
    spot.advance (0ms);
    spot.drain ();
}

void latest_registration_budget_at_submission ()
{
    spot_t spot;
    auto node = spot.node (1);
    for (int i = 1; i <= enqueue_limit; ++i)
        (void) node->enqueue (connection (1, i));
    const auto identity = connection (1, enqueue_limit + 1);
    auto first = node->enqueue (identity);
    spot.advance (25s);
    auto latest = node->enqueue (identity);
    spot.advance (1s);
    spot.next ();
    require (!first.await_ready () && !latest.await_ready () && spot.submitted.back () == identity
               && spot.budgets.back () == 29s,
             "Spot request did not use the latest live registration budget");
    spot.drain ();
    require (first.result () && latest.result (), "shared registrations did not complete");
}

void removal_before_submission ()
{
    for (bool timeout : {false, true}) {
        spot_t spot;
        auto node = spot.node (1);
        const auto first = connection (1, 1);
        spot.before_submit = [&] {
            if (timeout)
                spot.advance (30s);
            else
                node->ended (first);
        };
        auto removed = node->enqueue (first);
        require (removed.await_ready () && !removed.result () && spot.submitted.empty (),
                 "removed registration reached Spot");
        for (int i = 2; i <= enqueue_limit + 1; ++i)
            (void) node->enqueue (connection (1, i));
        require (spot.outstanding == enqueue_limit, "submission slot was not returned");
        spot.drain ();
    }
}

void reentrant_end_during_request ()
{
    spot_t spot;
    auto node = spot.node (1);
    const auto identity = connection (1, 1);
    spot.before_request = [&] { node->ended (identity); };
    auto removed = node->enqueue (identity);
    require (removed.await_ready () && !removed.result (),
             "reentrant end did not close the queued registration");
    spot.next ();
    for (int i = 2; i <= enqueue_limit + 1; ++i)
        (void) node->enqueue (connection (1, i));
    require (spot.submitted.size () == enqueue_limit + 1, "reentrant end leaked an enqueue slot");
    spot.drain ();
}

void in_flight_timeout ()
{
    for (bool timer_first : {false, true}) {
        spot_t spot;
        auto node = spot.node (1);
        const auto identity = connection (1, 0);
        auto first = node->enqueue (identity);
        for (int i = 1; i < enqueue_limit; ++i)
            (void) node->enqueue (connection (1, i));
        spot.advance (25s);
        auto late = node->enqueue (identity);
        const auto competitor_identity = connection (1, enqueue_limit);
        auto competitor = node->enqueue (competitor_identity);
        require (spot.submitted.size () == enqueue_limit && spot.budgets.front () == 30s
                   && spot.submitted.back () == connection (1, enqueue_limit - 1),
                 "registration did not join the active request");
        if (timer_first)
            spot.advance (5s);
        else
            spot.now += 5s;
        auto failed = std::move (spot.pending.front ());
        spot.pending.pop_front ();
        --spot.outstanding;
        failed.reply.complete (fw::result_t<json_t>::failure (
          fw::framework_error_kind_t::deadline_exceeded, "Spot request timed out"));
        require (first.await_ready () && !first.result ()
                   && first.result ().error_kind () == fw::framework_error_kind_t::deadline_exceeded
                   && !late.await_ready () && spot.submitted.size () == enqueue_limit + 1
                   && spot.submitted[enqueue_limit] == identity
                   && spot.budgets[enqueue_limit] == 25s,
                 "live registration did not retain FIFO priority and remaining budget");
        auto sibling = std::move (spot.pending.front ());
        spot.pending.pop_front ();
        --spot.outstanding;
        sibling.reply.complete (fw::result_t<json_t>::failure (
          fw::framework_error_kind_t::deadline_exceeded, "Spot request timed out"));
        require (spot.submitted.size () == enqueue_limit + 2
                   && spot.submitted[enqueue_limit + 1] == competitor_identity,
                 "competing session did not follow the live registration");
        spot.drain ();
        require (late.await_ready () && late.result () && competitor.await_ready ()
                   && competitor.result (),
                 "resubmitted or competing registration failed");
        spot.advance (0ms);
    }
}

void enqueue_failure ()
{
    spot_t spot;
    auto node = spot.node (1);
    auto first = node->enqueue (connection (1, 1));
    auto shared = node->enqueue (connection (1, 1));
    for (int i = 2; i <= enqueue_limit; ++i)
        (void) node->enqueue (connection (1, i));
    const auto next = connection (1, enqueue_limit + 1);
    auto waiting = node->enqueue (next);
    require (spot.submitted.size () == enqueue_limit, "unexpected initial window");
    auto failed = std::move (spot.pending.front ());
    spot.pending.pop_front ();
    --spot.outstanding;
    failed.reply.complete (
      fw::result_t<json_t>::failure (fw::framework_error_kind_t::unavailable, "Spot unavailable"));
    require (first.await_ready () && !first.result () && shared.await_ready ()
               && shared.result ().error_kind () == first.result ().error_kind (),
             "missing shared enqueue failure");
    require (spot.submitted.size () == enqueue_limit + 1 && spot.submitted.back () == next,
             "waiting registration did not advance");
    spot.drain ();
    require (waiting.await_ready () && waiting.result (), "missing registration reply");
}

void connection_end ()
{
    spot_t spot;
    auto node = spot.node (1);
    fw::zlink_builder_t builder;
    builder.stream ("login").bind ("tcp://127.0.0.1:*");
    fw::serializer_registry_t serializers;
    fw::detail::bind_stream_serializers (builder, serializers);
    const auto runtime = fw::detail::stream_runtime_t::from (builder);
    auto stream = runtime.open_session ("login");
    runtime.mark_connection_open (stream);
    const auto closed = runtime.session_closed (stream);
    const auto identity = connection (1, 100);
    for (int i = 1; i <= enqueue_limit; ++i)
        (void) node->enqueue (connection (1, i));
    auto submit = [&] {
        return node->enqueue (identity, closed, runtime.connection_closed (stream));
    };
    auto waiting = submit ();
    runtime.mark_connection_closed (stream);
    spot.next ();
    require (waiting.await_ready () && !waiting.result (),
             "disconnected registration still queued");
    node->ended (identity);
    auto late = submit ();
    require (!closed.stop_requested () && late.await_ready () && !late.result (),
             "registration accepted after disconnect");
    spot.drain ();
    require (spot.submitted.size () == enqueue_limit, "disconnected request reached Spot");
}

void host_stop ()
{
    spot_t spot;
    auto node = spot.node (1);
    std::weak_ptr<aq::queue_node_t> lifetime = node;
    std::vector<fw::task_t<aq::delivery_value_t>> requests;
    for (int i = 1; i <= enqueue_limit * 2; ++i)
        requests.push_back (node->enqueue (connection (1, i)));
    {
        fw::zlink_builder_t builder;
        const auto runtime = fw::detail::stream_runtime_t::from (builder);
        fw::runtime::stream_host_service_t host (
          std::make_shared<fw::runtime::runtime_failure_collector_t> (), runtime, {}, {}, 1s);
        host.bind_admission_queue (node);
        host.request_stop ();
    }
    auto late = node->enqueue (connection (1, 99));
    require (late.await_ready () && !late.result (), "registration accepted after stop");
    for (int i = enqueue_limit; i < enqueue_limit * 2; ++i)
        require (requests[i].await_ready () && !requests[i].result (), "registration still queued");
    node.reset ();
    spot.drain ();
    require (lifetime.expired () && spot.submitted.size () == enqueue_limit,
             "stopped node did not drain");
    for (int i = 0; i < enqueue_limit; ++i)
        require (requests[i].await_ready () && requests[i].result (), "missing in-flight reply");
}

void exercise (const json_t &fixture)
{
    const auto &given = fixture.at ("given");
    const auto &steps = fixture.at ("steps");
    const auto &expected = steps.at (0).at ("expect");
    const auto expected_auth = expected.value ("handlerCalls", 1);
    const auto spot_outcome = given.value ("spotPermit", std::string{});
    const auto has_report = !given.at ("reportedEpoch").is_null ();
    const auto epoch = has_report ? given.at ("reportedEpoch").get<std::uint64_t> () : 42;
    const auto fail_handler =
      steps.size () > 1 && steps.at (1).value ("outcome", "") == std::string ("failure");
    const auto max = given.value ("globalLimit", json_t{});
    const auto limit = max.is_null () ? std::nullopt : std::optional (max.get<std::int32_t> ());
    auto signer = std::make_shared<aq::ticket_signer_t> (
      "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8", std::nullopt);
    const aq::node_t node_identity{{std::byte{1}}, 1};
    std::atomic_int acquisitions{0};
    std::atomic_int releases{0};
    std::atomic_uint64_t submitted_seq{0};
    aq::node_report_t latest_report;
    session_t session (fail_handler);

    aq::queue_node_t::ports_t ports{
      [&] { return node_identity; }, [] { return aq::owner_t{"owner", 1}; },
      [&] (const char *packet, json_t message, std::chrono::milliseconds) -> fw::task_t<json_t> {
          if (std::string_view (packet) == aq::report_packet) {
              latest_report = aq::read_report (message);
              return fw::task_t<json_t> (fw::result_t<json_t>::success (
                aq::write_admission_message (aq::report_reply_t{epoch, {}})));
          }
          require (std::string_view (packet) == aq::admit_packet, "unexpected Spot packet");
          require (session.calls == 0, "handler ran before AdmitPermit");
          ++acquisitions;
          submitted_seq = aq::read_admit (message).request_seq;
          if (spot_outcome == "noResponseWithinSpotRequestTimeout")
              return fw::task_t<json_t> (fw::result_t<json_t>::failure (
                fw::framework_error_kind_t::unavailable, "fake Spot request timeout"));
          return fw::task_t<json_t> (fw::result_t<json_t>::success (
            aq::write_admit_reply (spot_outcome == "granted" ? 1 : 0)));
      },
      [&] (const aq::release_t &message) {
          require (message.node == node_identity && message.permit_id == 1,
                   "ReleasePermit identities changed");
          ++releases;
          return fw::task_t<void> (fw::result_t<void>::success ());
      },
      30s};
    auto queue = std::make_shared<aq::queue_node_t> (aq::settings_t{"fixture", signer, limit},
                                                     std::move (ports));
    if (has_report)
        queue->report (1, 0).result ().value ();

    fw::stream_snapshot_t snapshot{.name = "login"};
    snapshot.authentication.packet_name = "login";
    fw::runtime::stream_host_ingress_t ingress ({snapshot});
    ingress.bind_queue (queue);

    fw::zlink_builder_t builder;
    builder.stream (snapshot.name).bind ("tcp://127.0.0.1:*");
    fw::serializer_registry_t serializers;
    fw::detail::bind_stream_serializers (builder, serializers);
    const auto runtime = fw::detail::stream_runtime_t::from (builder);
    auto stream = runtime.open_session (snapshot.name);
    const auto session_rid = zlink::routing_id_t::from ("a");
    runtime.set_session_identity (stream, session_rid);
    const auto identity = queue->connection (snapshot.name, session_rid);
    require (identity.has_value (), "fixture node identity is missing");

    const auto ticket_state = given.at ("ticketState").get<std::string> ();
    fw::detail::stream_metadata_t metadata;
    if (ticket_state != "missing") {
        const auto now = aq::queue_time_t::now ().unix_ms;
        auto signed_for = *identity;
        if (ticket_state == "bad-signature")
            signed_for.session_rid = {std::byte{2}};
        metadata.with (
          aq::client_ticket_key,
          signer->issue (signed_for, ticket_state == "wrong-epoch" ? epoch + 1 : epoch,
                         ticket_state == "expired" ? now - 2001 : now + aq::ticket_lifetime_ms));
    }
    const fw::detail::stream_header_t header (
      fw::detail::stream_message_kind_t::request, fw::stream_codec_t::raw,
      fw::detail::stream_header_flags_t::has_request_seq, 1, "login", std::move (metadata));

    std::promise<outcome_t> completion;
    auto future = completion.get_future ();
    auto settle = [&] (const fw::result_t<void> &result,
                       fw::detail::stream_metadata_t metadata = {}) {
        completion.set_value ({result, std::move (metadata)});
    };
    const auto dispatched = ingress.publish (
      runtime, session, stream, snapshot.name, header, zlink::message_t{}, {}, settle,
      [] { return false; }, settle, [] (auto work) { work ({}); });
    require (dispatched.has_value (), "STREAM ingress failed synchronously");
    if (expected.contains ("handlerCallsBeforeStageOne"))
        require (acquisitions == 0, "valid ticket did not take stage one");
    require (future.wait_for (3s) == std::future_status::ready, "STREAM ingress did not finish");
    const auto result = future.get ();
    runtime.drain_async_dispatch (stream);
    require (session.calls == expected_auth, "unexpected authentication handler count");

    if (expected.contains ("errorCode"))
        require (!result.result
                   && result.result.error_kind () == fw::framework_error_kind_t::unavailable,
                 "expected unavailable authentication response");
    if (expected.contains ("metadata")) {
        const auto &want = expected.at ("metadata");
        require (result.metadata.values () == want.get<std::map<std::string, std::string>> (),
                 "unexpected queueRequired metadata");
    }
    if (expected.contains ("stageOneInFlightDelta"))
        require (ingress.in_flight () == expected.at ("stageOneInFlightDelta").get<unsigned> (),
                 "ticket rejection entered stage one");
    if (expected.contains ("admitPermitRequests"))
        require (acquisitions == expected.at ("admitPermitRequests").get<int> (),
                 "unexpected AdmitPermit count");
    if (expected.contains ("admitPermitRequestSeq"))
        require (submitted_seq == expected.at ("admitPermitRequestSeq").get<unsigned> (),
                 "unexpected AdmitPermit sequence");
    const auto release_count = fail_handler
                                 ? steps.at (1).at ("expect").at ("releasePermitSends").get<int> ()
                                 : expected.value ("releasePermitSends", 0);
    require (releases == release_count, "unexpected ReleasePermit count");

    if (steps.size () > 1 && steps.at (1).at ("action") == "nodeReport") {
        queue->report (1, 0).result ().value ();
        const auto &report_expected = steps.at (1).at ("expect");
        require (latest_report.resolved_request_seq
                     == report_expected.at ("resolvedRequestSeq").get<unsigned> ()
                   && json_t (latest_report.held) == report_expected.at ("heldPermits"),
                 "unexpected resolved permit report");
    }
}
} // namespace

int main (int, char **)
{
    fw::completion_owner_t completion_owner;
    // The fake Spot drives each continuation before checking the next queue state.
    const fw::detail::ambient_context_scope_t scope ({}, nullptr, {}, true, true);
    fw::detail::configure_stream_dispatch_executor ();
    const auto shutdown = std::shared_ptr<void> (
      nullptr, [] (void *) { fw::detail::shutdown_stream_dispatch_executor (); });
    try {
        int failed = 0;
        for (auto test :
             {control_progress, node_windows, session_end, enqueue_failure, connection_end,
              host_stop, registration_deadlines, earlier_registration_deadline_reschedules_watch,
              failed_earlier_registration_deadline_keeps_existing_watch, shared_registrations,
              registration_batch, deadline_at_submission, latest_registration_budget_at_submission,
              removal_before_submission, reentrant_end_during_request, in_flight_timeout}) {
            try {
                test ();
            }
            catch (const std::exception &error) {
                std::cerr << "FAIL " << error.what () << '\n';
                ++failed;
            }
        }
        if (failed)
            return 1;
        const auto fixture = json_t::parse (std::ifstream (
          zlink::framework::test::runtime_fixture ("conformance/login-admission-queue-v1.json")));
        const auto &scenarios = fixture.at ("nodeScenarios");
        require (scenarios.size () == 10, "Expected ten node scenarios");
        for (const auto &scenario : scenarios) {
            try {
                exercise (scenario);
            }
            catch (const std::exception &error) {
                throw std::runtime_error (scenario.at ("name").get<std::string> () + ": "
                                          + error.what ());
            }
            std::cout << "PASS " << scenario.at ("name").get<std::string> () << '\n';
        }
    }
    catch (const std::exception &error) {
        std::cerr << "FAIL " << error.what () << '\n';
        return 1;
    }
    return 0;
}
