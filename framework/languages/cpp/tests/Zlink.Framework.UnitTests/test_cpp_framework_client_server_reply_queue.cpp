/* SPDX-License-Identifier: Elastic-2.0 */

// Spec 03-client-server-channel.ko.md §5.4: the queue of replies that wait for room.
// Most tests script the submit result and the clock. The last one uses real sockets.

#include "runtime/backend/raw_route_port.hpp"
#include "runtime/client_server/client_server_reply_queue.hpp"
#include "runtime/protocol/record_envelope.hpp"
#include "test_completion_poller_driver.hpp"

#include <zlink/framework.hpp>
#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/socket_options.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace
{

namespace fw = zlink::framework;
namespace backend = fw::detail::backend;
namespace cs = fw::runtime::client_server;
namespace messaging = fw::runtime::messaging;
namespace protocol = fw::runtime::protocol;
using namespace std::chrono_literals;
using event_t = cs::reply_event_t;
using issue_t = cs::reply_issue_t;
using steady_t = std::chrono::steady_clock;

fw::task_t<std::vector<zlink::message_t>>
await_reply (zlink::async_result_t<std::vector<zlink::message_t>> pending)
{
    co_return co_await std::move (pending);
}

// A ROUTER that never waits for room, and a DEALER whose requests give real reply tokens.
class sockets_t
{
  public:
    sockets_t () : router (_context), dealer (_context), _completions (std::in_place, dealer)
    {
        router.options ().linger (0ms);
        router.options ().send_timeout (0ms);
        dealer.options ().linger (0ms);
        dealer.set_routing_id (zlink::routing_id_t::from ("client"));
        router.bind ("tcp://127.0.0.1:*");
        port.emplace (router);
        dealer.connect (router.options ().last_endpoint ());
    }

    ~sockets_t ()
    {
        close_dealer ();
        port->close ();
        router.close ();
    }

    void close_dealer ()
    {
        if (!_completions)
            return;
        _completions.reset ();
        dealer.close ();
    }

    fw::task_t<std::vector<zlink::message_t>> request ()
    {
        auto message = zlink::message_t::from (std::string ("request"));
        return await_reply (dealer.request ().message (message).timeout (30s).async ().reply);
    }

    std::optional<zlink::received_t> receive_for (std::chrono::milliseconds timeout)
    {
        zlink::received_t received;
        const auto deadline = steady_t::now () + timeout;
        while (steady_t::now () < deadline) {
            const auto ready = port->poll (10ms);
            if (ready && port->receive_if_ready (received, *ready))
                return received;
        }
        return std::nullopt;
    }

    zlink::received_t receive ()
    {
        auto received = receive_for (5s);
        if (!received)
            throw std::runtime_error ("no request in 5 s");
        return std::move (*received);
    }

  private:
    zlink::context_t _context;

  public:
    zlink::router_socket_t router;
    zlink::dealer_socket_t dealer;
    std::optional<backend::raw_route_port_t> port;

  private:
    std::optional<fw::test::completion_poller_driver_t> _completions;
};

class ClientServerReplyQueue : public ::testing::Test
{
  protected:
    static void SetUpTestSuite ()
    {
        sockets_t sockets;
        auto pending = sockets.request ();
        token = std::make_unique<zlink::reply_token_t> (*sockets.receive ().reply_token ());
    }

    static void TearDownTestSuite () { token.reset (); }

    static cs::reply_connection_t connection (std::uint64_t generation,
                                              const std::string &client = "client")
    {
        return {zlink::routing_id_t::from (client), generation};
    }

    static messaging::envelope_header_t header (std::optional<std::string> deadline = {})
    {
        messaging::envelope_header_t request;
        request.channel_name = "channel";
        request.message_name = "packet";
        request.correlation_id = "correlation";
        if (deadline)
            request.deadline = messaging::header_text_t (*deadline);
        return request;
    }

    static std::string error_code (const std::string &sent)
    {
        const auto message = zlink::message_t::from (sent);
        const auto wire = protocol::decode_record (message, protocol::record_kind_t::channel);
        const auto decoded = messaging::envelope_codec_t{}.decode_header (wire.head, false);
        return decoded ? std::string (decoded.value ().error_code.value_or ("")) : "(unreadable)";
    }

    cs::client_server_reply_queue_t::hooks_t hooks ()
    {
        return {
          .submit = [this] (const cs::reply_connection_t &to, const zlink::reply_token_t &,
                            zlink::message_t &message,
                            std::exception_ptr &error) { return submit (to, message, error); },
          .now = [this] { return clock; },
          .wake = [this] { ++wakes; },
          .charge_memory = [this] (std::uint64_t bytes) { memory += bytes; },
          .release_memory = [this] (std::uint64_t bytes) { memory -= bytes; },
          .disconnect =
            [this] (const cs::reply_connection_t &target) {
                disconnected.push_back (target.route_generation);
                if (while_disconnecting)
                    while_disconnecting ();
                return can_disconnect;
            },
          .report =
            [this] (const messaging::envelope_header_t &, event_t event,
                    const std::exception_ptr &error) {
                events.push_back (event);
                last_error = error;
            },
          .before_error_reply =
            [this] {
                ++error_reply_attempts;
                if (fail_error_reply)
                    throw std::bad_alloc ();
            }};
    }

    // Core refuses small messages of a connection only while small_refusals is not zero.
    cs::reply_submit_t
    submit (const cs::reply_connection_t &to, zlink::message_t &message, std::exception_ptr &error)
    {
        ++submits;
        const auto text = message.to_string ();
        auto &rooms = room[to.route_generation];
        const auto scripted = results.find (to.route_generation);
        auto result = scripted == results.end () ? cs::reply_submit_t::sent : scripted->second;
        if (result == cs::reply_submit_t::no_room && rooms != 0) {
            --rooms;
            result = cs::reply_submit_t::sent;
        }
        const bool refused =
          result == cs::reply_submit_t::too_large || result == cs::reply_submit_t::failed;
        if (refused && text.size () < large_bytes) {
            if (small_refusals == 0)
                result = cs::reply_submit_t::sent;
            else
                --small_refusals;
        }
        if (result == cs::reply_submit_t::sent)
            sent.push_back (text);
        if (result == cs::reply_submit_t::failed)
            error = std::make_exception_ptr (std::runtime_error ("scripted"));
        return result;
    }

    issue_t issue (std::uint64_t generation,
                   const std::string &text,
                   std::optional<std::string> deadline = {})
    {
        return queue.issue (
          connection (generation), *token, zlink::message_t::from (text),
          [&deadline] { return header (deadline); }, receipt);
    }

    // What the receiving thread does once per turn of its loop.
    void turn (steady_t::time_point now)
    {
        clock = now;
        queue.flush (now);
        (void) queue.retry (now);
    }

    static constexpr std::size_t large_bytes = 4096;
    inline static std::unique_ptr<zlink::reply_token_t> token;

    std::map<std::uint64_t, cs::reply_submit_t> results;
    std::map<std::uint64_t, int> room;
    int small_refusals = 0;
    std::vector<std::string> sent;
    std::vector<event_t> events;
    std::vector<std::uint64_t> disconnected;
    std::function<void ()> while_disconnecting;
    bool can_disconnect = true;
    bool fail_error_reply = false;
    int error_reply_attempts = 0;
    std::exception_ptr last_error;
    std::uint64_t memory = 0;
    int submits = 0;
    int wakes = 0;
    const steady_t::time_point start = steady_t::now ();
    steady_t::time_point clock = start;
    // Requests are received at 2026-12-25T00:00:00Z.
    static constexpr std::chrono::sys_days received_day{std::chrono::year (2026) / 12 / 25};
    const cs::request_receipt_t receipt{received_day, start};
    cs::client_server_reply_queue_t queue{hooks ()};
};

TEST_F (ClientServerReplyQueue, ReplyWithRoomDoesNotTouchTheQueue)
{
    EXPECT_EQ (issue_t::sent, issue (1, "a"));
    EXPECT_EQ (std::vector<std::string>{"a"}, sent);
    EXPECT_EQ (0, wakes);
    EXPECT_EQ (0u, memory);
    EXPECT_TRUE (events.empty ());
    EXPECT_FALSE (queue.retry (start).at) << "no timer may run while nothing waits";
}

TEST_F (ClientServerReplyQueue, OnlyTheSameConnectionWaitsAndKeepsItsOrder)
{
    results[1] = cs::reply_submit_t::no_room;
    EXPECT_EQ (issue_t::waiting, issue (1, "a"));
    EXPECT_EQ (1, wakes);
    EXPECT_EQ (issue_t::waiting, issue (1, "b"));
    EXPECT_EQ (1, wakes);
    EXPECT_EQ (1, submits) << "a reply behind a waiting one must not be submitted";
    EXPECT_EQ (2u, memory);

    // The same RID on a new connection does not wait for the replies of the old one.
    EXPECT_EQ (issue_t::sent, issue (2, "new connection"));

    results.clear ();
    EXPECT_EQ (issue_t::waiting, issue (1, "c")) << "a new reply must not overtake";
    turn (start);
    EXPECT_EQ ((std::vector<std::string>{"new connection", "a", "b", "c"}), sent);
    EXPECT_TRUE (events.empty ()) << "a reply that went out has no record";
    EXPECT_EQ (0u, memory);
    EXPECT_FALSE (queue.retry (start + 5ms).at);
}

TEST_F (ClientServerReplyQueue, RoundThatMovesNothingRestsAlthoughPolloutStaysReady)
{
    results[1] = cs::reply_submit_t::no_room;
    (void) issue (1, "a");
    EXPECT_TRUE (queue.retry (start).watch_pollout);
    turn (start);
    EXPECT_EQ (2, submits) << "the first wakeup starts a round";
    EXPECT_FALSE (queue.retry (start).watch_pollout);
    for (int index = 0; index < 100; ++index)
        turn (start + 4ms);
    EXPECT_EQ (2, submits);
    EXPECT_EQ (start + 5ms, queue.retry (start + 4ms).at);
    turn (start + 5ms);
    EXPECT_EQ (3, submits);
}

TEST_F (ClientServerReplyQueue, LongQueueNeitherHoldsReceivingNorOtherConnections)
{
    results[1] = results[2] = cs::reply_submit_t::no_room;
    for (int index = 0; index < 200; ++index)
        (void) issue (1, "long");
    (void) issue (2, "other");
    results.clear ();
    turn (start);
    EXPECT_EQ (64u, sent.size ());
    EXPECT_EQ (start, queue.retry (start).at) << "the rest goes on at once";
    turn (start);
    EXPECT_EQ (1, std::count (sent.begin (), sent.end (), "other"));
    for (int index = 0; index < 8; ++index)
        turn (start);
    EXPECT_EQ (201u, sent.size ());
    EXPECT_EQ (0u, queue.waiting ());
}

TEST_F (ClientServerReplyQueue, RoundSendsOnlyRepliesThatWaitedWhenItBegan)
{
    for (std::uint64_t client = 1; client <= 70; ++client) {
        results[client] = cs::reply_submit_t::no_room;
        (void) issue (client, "early");
    }
    results.clear ();
    turn (start); // The round stops after 64 connections and goes on in the next call.
    ASSERT_EQ (6u, queue.waiting ());
    std::size_t queued = 0;
    for (std::uint64_t client = 1; client <= 70; ++client)
        queued += issue (client, "late") == issue_t::waiting ? 1 : 0;
    ASSERT_EQ (6u, queued);
    turn (start);
    EXPECT_EQ (70, std::count (sent.begin (), sent.end (), "early"));
    EXPECT_EQ (6u, queue.waiting ()) << "a reply that came during the round went out with it";
    turn (start);
    EXPECT_EQ (0u, queue.waiting ());
}

TEST_F (ClientServerReplyQueue, ManyStalledConnectionsShareTheSubmitsOfSeveralCalls)
{
    for (std::uint64_t client = 1; client <= 200; ++client) {
        results[client] = cs::reply_submit_t::no_room;
        (void) issue (client, "a");
    }
    for (const int expected : {264, 328, 392, 400}) {
        ASSERT_EQ (start, clock);
        turn (start);
        EXPECT_EQ (expected, submits);
    }
    EXPECT_EQ (start + 5ms, queue.retry (start).at);
    EXPECT_FALSE (queue.retry (start).watch_pollout);
    turn (start + 4ms);
    EXPECT_EQ (400, submits) << "a round that moved nothing has to rest";
}

TEST_F (ClientServerReplyQueue, ExpiredReplyBecomesOneSmallErrorInItsPlace)
{
    results[1] = cs::reply_submit_t::no_room;
    const std::string large (100000, 'x');
    (void) issue (1, "first");
    (void) issue (1, large, "2026-12-25T00:00:01Z");
    (void) issue (1, "last", "2026-12-24T23:59:59Z"); // already past: no deadline
    turn (start);
    turn (start + 2990ms);
    EXPECT_TRUE (events.empty ());
    turn (start + 3000ms);
    EXPECT_EQ (std::vector<event_t>{event_t::expired}, events);
    EXPECT_LT (memory, 1000u) << "the payload has to be released";
    EXPECT_EQ (3u, queue.waiting ());
    turn (start + 30s);
    EXPECT_EQ (1u, events.size ()) << "a reply is replaced only once";

    results.clear ();
    turn (start + 31s);
    ASSERT_EQ (3u, sent.size ());
    EXPECT_EQ ("first", sent[0]);
    EXPECT_EQ ("deadline_exceeded", error_code (sent[1]));
    EXPECT_EQ ("last", sent[2]);
    EXPECT_EQ (0u, memory);
}

TEST_F (ClientServerReplyQueue, ExpiryLooksOnlyAtRepliesWithADeadline)
{
    results[1] = results[2] = cs::reply_submit_t::no_room;
    for (int index = 0; index < 5000; ++index)
        (void) issue (1, "no deadline");
    (void) issue (1, "deadline", "2026-12-25T00:00:01Z");
    for (int index = 0; index < 5000; ++index)
        (void) issue (1, "no deadline");
    EXPECT_EQ (1u, queue.waiting_with_deadline ()) << "expiry may look at this one reply only";

    turn (start + 3s);
    EXPECT_EQ (std::vector<event_t>{event_t::expired}, events);
    EXPECT_EQ (0u, queue.waiting_with_deadline ()) << "a replaced reply has no deadline";
    EXPECT_EQ (10001u, queue.waiting ());

    // A reply that leaves its queue leaves the deadlines too.
    (void) issue (2, "sent in time", "2026-12-25T00:01:00Z");
    EXPECT_EQ (1u, queue.waiting_with_deadline ());
    results.clear ();
    for (int index = 0; index < 400 && queue.waiting () != 0; ++index)
        turn (start + 4s);
    EXPECT_EQ (0u, queue.waiting ());
    EXPECT_EQ (0u, queue.waiting_with_deadline ());
    EXPECT_EQ (0u, memory);
}

TEST_F (ClientServerReplyQueue, ManyExpiredRepliesAreReplacedInBatchesWithoutNewSubmits)
{
    results[1] = cs::reply_submit_t::no_room;
    for (int index = 0; index < 200; ++index)
        (void) issue (1, "a", "2026-12-25T00:00:01Z");
    turn (start + 2998ms);
    const auto now = start + 3s; // inside the rest that ends at 3003 ms
    ASSERT_EQ (now, queue.retry (now).at) << "an expired reply is due at once";
    const auto submitted = submits;
    for (const std::size_t replaced : {64u, 128u, 192u, 200u}) {
        ASSERT_EQ (now, queue.retry (now).at);
        queue.flush (now);
        EXPECT_EQ (replaced, events.size ());
    }
    EXPECT_EQ (start + 3003ms, queue.retry (now).at);
    EXPECT_EQ (submitted, submits) << "expiry must not cut the rest between two rounds";
    EXPECT_EQ (200u, queue.waiting ());
}

// The result of a submit comes first; only "no room" makes the deadline count.
TEST_F (ClientServerReplyQueue, DeadlineCountsOnlyWhenTheReplyHasToWait)
{
    const std::string large (100000, 'x');
    const std::string deadline = "2026-12-25T00:00:01Z";
    clock = start + 3s;
    EXPECT_EQ (issue_t::sent, issue (1, "late", deadline));
    EXPECT_EQ (std::vector<std::string>{"late"}, sent);
    EXPECT_TRUE (events.empty ());

    results[1] = cs::reply_submit_t::no_room;
    EXPECT_EQ (issue_t::waiting, issue (1, large, deadline)) << "it was submitted once";
    EXPECT_EQ (2, submits);
    EXPECT_EQ (issue_t::waiting, issue (1, large, deadline)) << "it stood behind another reply";
    EXPECT_EQ (2, submits);
    EXPECT_EQ (std::vector<event_t> (2, event_t::expired), events);
    EXPECT_LT (memory, 1000u);
    EXPECT_EQ (0u, queue.waiting_with_deadline ());
    clock = start + 2999ms;
    EXPECT_EQ (issue_t::waiting, issue (1, "in time", deadline));
    EXPECT_EQ (1u, queue.waiting_with_deadline ());
    EXPECT_EQ (2u, events.size ());
}

TEST_F (ClientServerReplyQueue, TooLargeReplyBecomesRejectedOnce)
{
    const std::string large (large_bytes, 'x');
    results[1] = cs::reply_submit_t::too_large;
    EXPECT_EQ (issue_t::sent, issue (1, large));
    ASSERT_EQ (1u, sent.size ());
    EXPECT_EQ ("rejected", error_code (sent[0]));

    results[1] = cs::reply_submit_t::no_room;
    (void) issue (1, large, "2026-12-25T00:00:01Z");
    results[1] = cs::reply_submit_t::too_large;
    turn (start);
    ASSERT_EQ (2u, sent.size ());
    EXPECT_EQ ("rejected", error_code (sent[1]));
    EXPECT_EQ (std::vector<event_t> (2, event_t::too_large), events);
    EXPECT_EQ (0u, memory);
}

TEST_F (ClientServerReplyQueue, RefusedReplyBecomesInternalFailureAndIsSubmittedAgain)
{
    const std::string large (large_bytes, 'x');
    for (const auto refusal : {cs::reply_submit_t::failed, cs::reply_submit_t::too_large}) {
        SCOPED_TRACE (static_cast<int> (refusal));
        const auto event =
          refusal == cs::reply_submit_t::failed ? event_t::failed : event_t::too_large;
        const auto begin = clock;
        submits = 0;
        events.clear ();
        sent.clear ();
        results[1] = refusal;
        small_refusals = 2;
        EXPECT_EQ (issue_t::waiting, issue (1, large));
        EXPECT_EQ (std::vector<event_t>{event}, events);
        EXPECT_EQ (refusal == cs::reply_submit_t::failed, static_cast<bool> (last_error));
        EXPECT_LT (memory, 1000u);
        EXPECT_EQ (2, submits);
        turn (begin);
        EXPECT_EQ (3, submits);
        for (int index = 0; index < 100; ++index)
            turn (begin + 4ms);
        EXPECT_EQ (3, submits) << "a refused reply may not keep the thread running";
        turn (begin + 5ms);
        EXPECT_EQ (4, submits);
        ASSERT_EQ (1u, sent.size ());
        EXPECT_EQ (refusal == cs::reply_submit_t::failed ? "internal_failure" : "rejected",
                   error_code (sent[0]));
        EXPECT_EQ (1u, events.size ());
        EXPECT_EQ (0u, memory);
    }
}

TEST_F (ClientServerReplyQueue, EndedConnectionAndClosedSocketDropEachReplyOnce)
{
    for (const auto result : {cs::reply_submit_t::target_gone, cs::reply_submit_t::terminated}) {
        SCOPED_TRACE (static_cast<int> (result));
        const auto event =
          result == cs::reply_submit_t::target_gone ? event_t::target_gone : event_t::shutdown;
        events.clear ();
        results[1] = cs::reply_submit_t::no_room;
        (void) issue (1, "a");
        (void) issue (1, "b");
        results[1] = result;
        turn (clock);
        EXPECT_EQ (std::vector<event_t> (2, event), events);
        EXPECT_EQ (0u, memory);
        EXPECT_EQ (issue_t::dropped, issue (1, "first submit"));
        EXPECT_EQ (std::vector<event_t> (3, event), events);
        EXPECT_EQ (0u, queue.waiting ());
    }
}

// The UTC clock of this machine is decades away from the one at the receipt, as if it had been
// changed after the request was received. The time that is left does not change.
TEST_F (ClientServerReplyQueue, UtcClockChangedAfterTheReceiptDoesNotMoveTheDeadline)
{
    for (const int year : {2000, 2100}) {
        SCOPED_TRACE (year);
        events.clear ();
        const auto begin = clock;
        const cs::request_receipt_t received{
          std::chrono::sys_days (std::chrono::year (year) / 1 / 1), begin};
        const auto deadline = std::to_string (year) + "-01-01T00:00:01Z";
        results[1] = cs::reply_submit_t::no_room;
        ASSERT_EQ (issue_t::waiting,
                   queue.issue (
                     connection (1), *token, zlink::message_t::from (std::string ("a")),
                     [&] { return header (deadline); }, received));
        EXPECT_EQ (1u, queue.waiting_with_deadline ());
        turn (begin + 2999ms);
        EXPECT_TRUE (events.empty ());
        turn (begin + 3s);
        EXPECT_EQ (std::vector<event_t>{event_t::expired}, events);
        results.clear ();
        turn (begin + 4s);
        EXPECT_EQ (0u, queue.waiting ());
    }
}

// One record says that an error took the place of the reply, the other that this error was dropped.
TEST_F (ClientServerReplyQueue, ReplacedReplyThatIsDroppedHasOneRecordOfEach)
{
    const std::string large (large_bytes, 'x');
    const std::string deadline = "2026-12-25T00:00:01Z";
    clock = start + 3s;
    for (const auto replaced : {event_t::expired, event_t::too_large, event_t::failed}) {
        for (const auto dropped : {event_t::target_gone, event_t::shutdown}) {
            SCOPED_TRACE (static_cast<int> (replaced) * 10 + static_cast<int> (dropped));
            events.clear ();
            results[1] = replaced == event_t::expired     ? cs::reply_submit_t::no_room
                         : replaced == event_t::too_large ? cs::reply_submit_t::too_large
                                                          : cs::reply_submit_t::failed;
            small_refusals = 2;
            ASSERT_EQ (issue_t::waiting, issue (1, large, deadline));
            turn (clock); // Refused again: no further record.
            EXPECT_EQ (std::vector<event_t>{replaced}, events);
            results[1] = dropped == event_t::target_gone ? cs::reply_submit_t::target_gone
                                                         : cs::reply_submit_t::terminated;
            turn (clock + 5ms);
            turn (clock + 5ms);
            EXPECT_EQ ((std::vector<event_t>{replaced, dropped}), events);
            EXPECT_EQ (0u, queue.waiting ());
            EXPECT_EQ (0u, memory);
        }
    }

    // finish() drops the replaced reply in the same way, and a second one adds nothing.
    events.clear ();
    results[1] = cs::reply_submit_t::no_room;
    (void) issue (1, large, deadline);
    queue.finish ();
    queue.finish ();
    EXPECT_EQ ((std::vector<event_t>{event_t::expired, event_t::shutdown}), events);
    EXPECT_EQ (0u, memory);
}

TEST_F (ClientServerReplyQueue, ConnectionThatAcceptsNothingFor60SecondsIsDisconnected)
{
    results[1] = results[2] = cs::reply_submit_t::no_room;
    (void) issue (1, "a");
    (void) issue (1, "b", "2026-12-25T00:00:10Z");
    turn (start + 30s);
    EXPECT_EQ (std::vector<event_t>{event_t::expired}, events);
    (void) issue (1, "c");
    (void) issue (2, "another connection");
    turn (start + 59999ms);
    EXPECT_TRUE (disconnected.empty ());
    // Neither the replaced nor the new reply started the time again.
    while_disconnecting = [this] {
        EXPECT_EQ (issue_t::waiting, issue (1, "during")) << "it may not overtake the others";
    };
    turn (start + 60004ms);
    EXPECT_EQ (std::vector<std::uint64_t>{1}, disconnected);
    EXPECT_EQ ((std::vector<event_t>{event_t::expired, event_t::target_gone, event_t::target_gone,
                                     event_t::target_gone, event_t::target_gone}),
               events);
    EXPECT_EQ (1u, queue.waiting ()) << "the other connection keeps its reply";
    EXPECT_EQ (std::string ("another connection").size (), memory);
    EXPECT_TRUE (sent.empty ());
}

TEST_F (ClientServerReplyQueue, AcceptedReplyStartsThe60SecondsAgain)
{
    results[1] = cs::reply_submit_t::no_room;
    (void) issue (1, "a");
    (void) issue (1, "b");
    turn (start);
    room[1] = 1;
    turn (start + 50s);
    ASSERT_EQ (std::vector<std::string>{"a"}, sent);
    turn (start + 60s);
    turn (start + 109999ms);
    EXPECT_TRUE (disconnected.empty ());
    turn (start + 110004ms);
    EXPECT_EQ (std::vector<std::uint64_t>{1}, disconnected);
    EXPECT_EQ (std::vector<event_t>{event_t::target_gone}, events);
}

TEST_F (ClientServerReplyQueue, EmptiedQueueStartsThe60SecondsWithItsNextReply)
{
    results[1] = cs::reply_submit_t::no_room;
    (void) issue (1, "a");
    room[1] = 1;
    turn (start + 40s);
    ASSERT_EQ (0u, queue.waiting ());
    clock = start + 70s;
    (void) issue (1, "b");
    turn (start + 100s);
    turn (start + 129999ms);
    EXPECT_TRUE (disconnected.empty ());
    turn (start + 130004ms);
    EXPECT_EQ (std::vector<std::uint64_t>{1}, disconnected);
}

TEST_F (ClientServerReplyQueue, FailedDisconnectIsTriedAgainAfterAnother60Seconds)
{
    results[1] = cs::reply_submit_t::no_room;
    can_disconnect = false;
    while_disconnecting = [this] { clock += 10s; };
    (void) issue (1, "a");
    turn (start + 60s);
    EXPECT_EQ (1u, disconnected.size ());
    EXPECT_EQ (start + 70s, clock);
    // Each try can hold the receiving thread up and leaves a record. The next 60 s starts after
    // the failed call returns (70 s), not when flush began (60 s).
    for (int index = 1; index < 100; ++index)
        turn (start + 70s + index * 5ms);
    turn (start + 120s);
    EXPECT_EQ (1u, disconnected.size ());
    turn (start + 129995ms);
    EXPECT_EQ (1u, disconnected.size ());
    EXPECT_TRUE (events.empty ()) << "the connection has not ended";
    EXPECT_EQ (1u, queue.waiting ());
    can_disconnect = true;
    while_disconnecting = {};
    turn (start + 130s);
    EXPECT_EQ (2u, disconnected.size ());
    EXPECT_EQ (std::vector<event_t>{event_t::target_gone}, events);
    EXPECT_EQ (0u, memory);
}

TEST_F (ClientServerReplyQueue, ExpiredReplyIsNotSentWhileErrorReplyReplacementFails)
{
    results[1] = results[2] = cs::reply_submit_t::no_room;
    const std::string original = "expired original";
    (void) issue (1, original, "2026-12-25T00:00:01Z");
    (void) issue (2, "other");
    ASSERT_EQ (2u, queue.waiting ());
    const auto initial_memory = memory;
    ASSERT_EQ (original.size () + std::string ("other").size (), initial_memory);

    fail_error_reply = true;
    results.clear ();
    const auto before_failure_submits = submits;
    turn (start + 3s);
    EXPECT_EQ (std::vector<std::string>{"other"}, sent);
    EXPECT_EQ (before_failure_submits + 1, submits) << "expired original must not be submitted";
    EXPECT_TRUE (events.empty ());
    EXPECT_EQ (1u, queue.waiting ());
    EXPECT_EQ (original.size (), memory);
    EXPECT_GT (error_reply_attempts, 0);
    EXPECT_EQ (start + 3005ms, queue.retry (start + 3s).at);

    const auto attempts_after_first = error_reply_attempts;
    turn (start + 3005ms);
    EXPECT_EQ (std::vector<std::string>{"other"}, sent);
    EXPECT_EQ (before_failure_submits + 1, submits) << "expired original must not be submitted";
    EXPECT_TRUE (events.empty ());
    EXPECT_EQ (1u, queue.waiting ());
    EXPECT_EQ (original.size (), memory);
    EXPECT_GT (error_reply_attempts, attempts_after_first);

    fail_error_reply = false;
    turn (start + 3010ms);
    ASSERT_EQ (2u, sent.size ());
    EXPECT_EQ ("other", sent[0]);
    EXPECT_EQ ("deadline_exceeded", error_code (sent[1]));
    EXPECT_EQ (before_failure_submits + 2, submits);
    EXPECT_EQ (std::vector<event_t>{event_t::expired}, events);
    EXPECT_EQ (0u, queue.waiting ());
    EXPECT_EQ (0u, memory);
}

TEST_F (ClientServerReplyQueue, ShutdownWaitsForTheQueueAndDropsTheRestAtTheDeadline)
{
    EXPECT_TRUE (queue.wait_empty_until (start)) << "nothing waits, so nothing is waited for";

    results[1] = cs::reply_submit_t::no_room;
    (void) issue (1, "a");
    results.clear ();
    std::thread receiver ([this] {
        while (queue.waiting () != 0)
            turn (steady_t::now ());
    });
    EXPECT_TRUE (queue.wait_empty_until (steady_t::now () + 30s));
    receiver.join ();
    EXPECT_EQ (std::vector<std::string>{"a"}, sent);
    EXPECT_TRUE (events.empty ());

    results[1] = cs::reply_submit_t::no_room;
    (void) issue (1, "b");
    EXPECT_FALSE (queue.wait_empty_until (steady_t::now ()));
    EXPECT_EQ (std::vector<event_t>{event_t::shutdown}, events);
    EXPECT_EQ (0u, memory);

    // A handler that ends after the deadline does not submit its reply any more.
    results.clear ();
    const auto before = submits;
    EXPECT_EQ (issue_t::dropped, issue (1, "c"));
    EXPECT_EQ (before, submits);
    EXPECT_EQ (std::vector<event_t> (2, event_t::shutdown), events);
    EXPECT_EQ (0u, queue.waiting ());
}

// finish() waits for the submit in progress, so one reply is never both sent and dropped.
TEST_F (ClientServerReplyQueue, FinishDuringASubmitGivesOneResult)
{
    for (const auto result : {cs::reply_submit_t::sent, cs::reply_submit_t::no_room}) {
        SCOPED_TRACE (static_cast<int> (result));
        events.clear ();
        std::promise<void> entered;
        std::promise<void> release;
        auto released = release.get_future ();
        auto scripted = hooks ();
        scripted.submit = [&] (const cs::reply_connection_t &, const zlink::reply_token_t &,
                               zlink::message_t &, std::exception_ptr &) {
            entered.set_value ();
            released.wait ();
            return result;
        };
        cs::client_server_reply_queue_t shared (std::move (scripted));
        auto handler = std::async (std::launch::async, [&] {
            return shared.issue (
              connection (1), *token, zlink::message_t::from (std::string ("a")),
              [] { return header (); }, receipt);
        });
        entered.get_future ().wait ();
        auto stopping = std::async (std::launch::async, [&] { shared.finish (); });
        EXPECT_EQ (std::future_status::timeout, stopping.wait_for (50ms));
        release.set_value ();
        const bool went_out = result == cs::reply_submit_t::sent;
        EXPECT_EQ (went_out ? issue_t::sent : issue_t::waiting, handler.get ());
        stopping.get ();
        EXPECT_EQ (went_out ? std::vector<event_t>{} : std::vector<event_t>{event_t::shutdown},
                   events);
        EXPECT_EQ (0u, memory);
        EXPECT_EQ (0u, shared.waiting ());
    }
}

TEST_F (ClientServerReplyQueue, ConcurrentRepliesAreSentOnceAndInTheOrderOfEachThread)
{
    constexpr int threads = 4;
    constexpr int replies = 2000;
    std::atomic_int inside{0};
    std::atomic_bool overlapped{false};
    std::atomic_uint64_t charged{0};
    int calls = 0;
    auto scripted = hooks ();
    scripted.submit = [&] (const cs::reply_connection_t &, const zlink::reply_token_t &,
                           zlink::message_t &message, std::exception_ptr &) {
        if (inside.fetch_add (1) != 0)
            overlapped = true;
        const bool room = ++calls % 3 != 0;
        if (room)
            sent.push_back (message.to_string ());
        inside.fetch_sub (1);
        return room ? cs::reply_submit_t::sent : cs::reply_submit_t::no_room;
    };
    scripted.wake = [] {};
    scripted.charge_memory = [&] (std::uint64_t bytes) { charged += bytes; };
    scripted.release_memory = [&] (std::uint64_t bytes) { charged -= bytes; };
    scripted.report = [] (const auto &, auto, const auto &) {};
    cs::client_server_reply_queue_t shared (std::move (scripted));

    std::atomic_int running{threads};
    std::vector<std::thread> handlers;
    for (int thread = 0; thread < threads; ++thread)
        handlers.emplace_back ([&, thread] {
            for (int index = 0; index < replies; ++index)
                (void) shared.issue (
                  connection (1), *token,
                  zlink::message_t::from (std::to_string (thread) + ":" + std::to_string (index)),
                  [] { return header (); }, receipt);
            --running;
        });
    while (running != 0 || shared.waiting () != 0) {
        const auto now = steady_t::now ();
        shared.flush (now);
        (void) shared.retry (now);
    }
    for (auto &handler : handlers)
        handler.join ();

    EXPECT_FALSE (overlapped);
    EXPECT_EQ (0u, charged.load ());
    ASSERT_EQ (static_cast<std::size_t> (threads * replies), sent.size ());
    std::vector<int> next (threads, 0);
    for (const auto &text : sent) {
        const auto separator = text.find (':');
        const auto thread = static_cast<std::size_t> (std::stoi (text.substr (0, separator)));
        ASSERT_EQ (next[thread]++, std::stoi (text.substr (separator + 1)));
    }
}

TEST_F (ClientServerReplyQueue, DeadlineTextIsReadInEveryRfc3339Form)
{
    const auto after = [&] (std::chrono::milliseconds expected, std::string_view text) {
        const auto deadline = cs::request_deadline (text, receipt);
        ASSERT_TRUE (deadline) << text;
        EXPECT_EQ (expected, *deadline - start) << text;
    };
    after (1s, "2026-12-25T00:00:01Z");
    after (1500ms, "2026-12-25T00:00:01.5Z");
    after (1123ms, "2026-12-25T00:00:01.123456789Z");
    after (1s, "2026-12-25T09:00:01+09:00");
    after (1250ms, "2026-12-24T18:30:01.25-05:30");
    after (24h * 365, "9999-12-31T23:59:59Z");

    EXPECT_FALSE (cs::request_deadline (std::nullopt, receipt));
    for (const auto *text :
         {"", "2026-12-25T00:00:00Z", "2026-12-24T23:59:59Z", "2026-12-25T00:00:01",
          "2026-12-25T00:00:01.Z", "2026-13-25T00:00:01Z", "2026-12-25 00:00:01Z",
          "2026-12-25T00:00:01+0900", "2026-12-25T00:00:01Zx", "soon"})
        EXPECT_FALSE (cs::request_deadline (text, receipt)) << text;
}

// The port tells "no room" from "the connection ended" and keeps the message for another submit.
TEST (ClientServerReplyQueueSocket, PausedClientGetsTheKeptReplyAndEndedClientIsReported)
{
    sockets_t sockets;
    sockets.dealer.set_receive_flow_state (zlink::receive_flow_state_t::paused);
    auto first = sockets.request ();
    auto second = sockets.request ();
    const auto first_request = sockets.receive ();
    const auto second_request = sockets.receive ();
    EXPECT_NE (0u, first_request.route_generation ());
    EXPECT_EQ (first_request.route_generation (), second_request.route_generation ());

    const auto submit = [&] (const zlink::received_t &request, zlink::message_t &message) {
        std::exception_ptr error;
        return sockets.port->reply_with_outcome (*request.routing_id (), *request.reply_token (),
                                                 message, error);
    };
    auto message = zlink::message_t::from (std::string ("reply"));
    const auto started = steady_t::now ();
    EXPECT_EQ (backend::raw_reply_outcome_t::no_room, submit (first_request, message));
    EXPECT_LT (steady_t::now () - started, 500ms) << "the submit waited for room";
    ASSERT_EQ ("reply", message.to_string ()) << "a failed submit has to keep the message";

    sockets.dealer.set_receive_flow_state (zlink::receive_flow_state_t::running);
    const auto wait_for = [&] (const zlink::received_t &request, zlink::message_t &reply) {
        auto outcome = submit (request, reply);
        const auto deadline = steady_t::now () + 5s;
        while (outcome == backend::raw_reply_outcome_t::no_room && steady_t::now () < deadline) {
            std::this_thread::sleep_for (1ms);
            outcome = submit (request, reply);
        }
        return outcome;
    };
    EXPECT_EQ (backend::raw_reply_outcome_t::delivered, wait_for (first_request, message));
    const auto arrived = first.result_for (5s);
    ASSERT_TRUE (arrived && *arrived && arrived->value ().size () == 1);
    EXPECT_EQ ("reply", arrived->value ().front ().to_string ());

    sockets.dealer.set_receive_flow_state (zlink::receive_flow_state_t::paused);
    auto third = sockets.request ();
    const auto third_request = sockets.receive ();
    auto kept = zlink::message_t::from (std::string ("kept"));
    EXPECT_EQ (backend::raw_reply_outcome_t::no_room, submit (third_request, kept));
    sockets.close_dealer ();
    EXPECT_EQ (backend::raw_reply_outcome_t::target_gone, wait_for (third_request, kept));
    EXPECT_EQ ("kept", kept.to_string ());
}

// The 60-second rule on real sockets, with a clock that the test moves.
TEST (ClientServerReplyQueueSocket, StalledClientIsDisconnectedAndItsNextRequestIsAnswered)
{
    sockets_t sockets;
    auto clock = steady_t::now ();
    std::uint64_t memory = 0;
    std::vector<event_t> events;
    int disconnects = 0;
    cs::client_server_reply_queue_t queue (
      {.submit =
         [&] (const cs::reply_connection_t &to, const zlink::reply_token_t &token,
              zlink::message_t &message, std::exception_ptr &error) {
             switch (sockets.port->reply_with_outcome (to.client, token, message, error)) {
                 case backend::raw_reply_outcome_t::delivered:
                     return cs::reply_submit_t::sent;
                 case backend::raw_reply_outcome_t::no_room:
                     return cs::reply_submit_t::no_room;
                 case backend::raw_reply_outcome_t::target_gone:
                     return cs::reply_submit_t::target_gone;
                 default:
                     return cs::reply_submit_t::failed;
             }
         },
       .now = [&] { return clock; },
       .wake = [] {},
       .charge_memory = [&] (std::uint64_t bytes) { memory += bytes; },
       .release_memory = [&] (std::uint64_t bytes) { memory -= bytes; },
       .disconnect =
         [&] (const cs::reply_connection_t &to) {
             const auto started = steady_t::now ();
             disconnects += sockets.port->disconnect_route (to.client, to.route_generation) ? 1 : 0;
             const auto elapsed = steady_t::now () - started;
             EXPECT_LT (elapsed, 1s) << "the receiving thread waits for this";
             std::printf ("OUT: disconnect_rid %.3f ms\n",
                          std::chrono::duration<double, std::milli> (elapsed).count ());
             return true;
         },
       .report = [&] (const auto &, event_t event, const auto &) { events.push_back (event); }});
    const auto issue = [&] (const zlink::received_t &request) {
        return queue.issue (
          {*request.routing_id (), request.route_generation ()}, *request.reply_token (),
          zlink::message_t::from (std::string ("reply")),
          [] { return messaging::envelope_header_t{}; }, messaging::request_receipt_t::now ());
    };

    sockets.dealer.set_receive_flow_state (zlink::receive_flow_state_t::paused);
    auto stalled = sockets.request ();
    const auto old_request = sockets.receive ();
    ASSERT_EQ (issue_t::waiting, issue (old_request));
    EXPECT_FALSE (sockets.port->disconnect_route (*old_request.routing_id (),
                                                  old_request.route_generation () + 1))
      << "a new connection of the RID may not be disconnected for the old one";
    clock += 61s;
    queue.flush (clock);
    EXPECT_EQ (1, disconnects);
    EXPECT_EQ (std::vector<event_t>{event_t::target_gone}, events);
    EXPECT_EQ (0u, memory);
    EXPECT_EQ (issue_t::dropped, issue (old_request)) << "the reply token has to end";

    // §9: after the disconnect a new request of another Client is answered.
    {
        zlink::context_t context;
        zlink::dealer_socket_t other (context);
        other.options ().linger (0ms);
        other.set_routing_id (zlink::routing_id_t::from ("other"));
        other.connect (sockets.router.options ().last_endpoint ());
        {
            fw::test::completion_poller_driver_t completions (other);
            auto message = zlink::message_t::from (std::string ("request"));
            auto pending =
              await_reply (other.request ().message (message).timeout (10s).async ().reply);
            const auto other_request = sockets.receive ();
            EXPECT_EQ (issue_t::sent, issue (other_request));
            const auto arrived = pending.result_for (5s);
            EXPECT_TRUE (arrived && *arrived && arrived->value ().size () == 1);
        }
        other.close ();
    }

    sockets.dealer.set_receive_flow_state (zlink::receive_flow_state_t::running);
    // The Client connects again by itself. Requests that met the old connection end without a reply.
    std::vector<fw::task_t<std::vector<zlink::message_t>>> pending;
    std::optional<zlink::received_t> request;
    const auto deadline = steady_t::now () + 10s;
    while (!request && steady_t::now () < deadline) {
        pending.push_back (sockets.request ());
        request = sockets.receive_for (200ms);
    }
    ASSERT_TRUE (request);
    EXPECT_NE (old_request.route_generation (), request->route_generation ());
    EXPECT_FALSE (
      sockets.port->disconnect_route (*old_request.routing_id (), old_request.route_generation ()));
    ASSERT_NE (issue_t::dropped, issue (*request));
    const auto answered = [&] {
        return std::any_of (pending.begin (), pending.end (), [] (auto &task) {
            const auto result = task.result_for (0ms);
            return result && *result && result->value ().size () == 1
                   && result->value ().front ().to_string () == "reply";
        });
    };
    bool arrived = false;
    while (!arrived && steady_t::now () < deadline + 5s) {
        queue.flush (clock += 5ms);
        std::this_thread::sleep_for (1ms);
        arrived = answered ();
    }
    EXPECT_TRUE (arrived);
}

} // namespace
