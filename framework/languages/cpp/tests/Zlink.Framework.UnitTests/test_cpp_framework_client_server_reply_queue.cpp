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
#include <map>
#include <memory>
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
using event_t = cs::waiting_reply_event_t;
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

    zlink::received_t receive ()
    {
        zlink::received_t received;
        const auto deadline = steady_t::now () + 5s;
        while (steady_t::now () < deadline) {
            const auto ready = port->poll (100ms);
            if (ready && port->receive_if_ready (received, *ready))
                return received;
        }
        throw std::runtime_error ("no request in 5 s");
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
        return {.submit =
                  [this] (const cs::reply_connection_t &to, const zlink::reply_token_t &,
                          zlink::message_t &message, std::exception_ptr &error) {
                      ++submits;
                      const auto scripted = results.find (to.route_generation);
                      const auto result =
                        scripted == results.end () ? cs::reply_submit_t::sent : scripted->second;
                      const auto text = message.to_string ();
                      if (result == cs::reply_submit_t::too_large && text.size () < large_bytes) {
                          sent.push_back (text);
                          return cs::reply_submit_t::sent;
                      }
                      if (result == cs::reply_submit_t::sent)
                          sent.push_back (text);
                      if (result == cs::reply_submit_t::failed)
                          error = std::make_exception_ptr (std::runtime_error ("scripted"));
                      return result;
                  },
                .wake = [this] { ++wakes; },
                .charge_memory = [this] (std::uint64_t bytes) { memory += bytes; },
                .release_memory = [this] (std::uint64_t bytes) { memory -= bytes; },
                .report =
                  [this] (const messaging::envelope_header_t &, event_t event,
                          const std::exception_ptr &error) {
                      events.push_back (event);
                      last_error = error;
                  }};
    }

    cs::reply_issue_t issue (std::uint64_t generation,
                             const std::string &text,
                             std::optional<std::string> deadline = {})
    {
        return queue
          .issue (connection (generation), *token, zlink::message_t::from (text),
                  header (std::move (deadline)), receipt)
          .state;
    }

    // What the receiving thread does once per turn of its loop.
    void turn (steady_t::time_point now, bool pollout_ready = false)
    {
        queue.flush (now, pollout_ready);
        (void) queue.retry (now);
    }

    static constexpr std::size_t large_bytes = 4096;
    inline static std::unique_ptr<zlink::reply_token_t> token;

    std::map<std::uint64_t, cs::reply_submit_t> results;
    std::vector<std::string> sent;
    std::vector<event_t> events;
    std::exception_ptr last_error;
    std::uint64_t memory = 0;
    int submits = 0;
    int wakes = 0;
    const steady_t::time_point start = steady_t::now ();
    // Requests are received at 2026-12-25T00:00:00Z.
    static constexpr std::chrono::sys_days received_day{std::chrono::year (2026) / 12 / 25};
    const cs::request_receipt_t receipt{received_day, start};
    cs::client_server_reply_queue_t queue{hooks ()};
};

TEST_F (ClientServerReplyQueue, ReplyWithRoomDoesNotTouchTheQueue)
{
    EXPECT_EQ (cs::reply_issue_t::sent, issue (1, "a"));
    EXPECT_EQ (std::vector<std::string>{"a"}, sent);
    EXPECT_EQ (0, wakes);
    EXPECT_EQ (0u, memory);
    EXPECT_TRUE (events.empty ());
    EXPECT_FALSE (queue.retry (start).at) << "no timer may run while nothing waits";
}

TEST_F (ClientServerReplyQueue, OnlyTheSameConnectionWaitsAndKeepsItsOrder)
{
    results[1] = cs::reply_submit_t::no_room;
    EXPECT_EQ (cs::reply_issue_t::waiting, issue (1, "a"));
    EXPECT_EQ (1, wakes);
    EXPECT_EQ (cs::reply_issue_t::waiting, issue (1, "b"));
    EXPECT_EQ (1, wakes);
    EXPECT_EQ (1, submits) << "a reply behind a waiting one must not be submitted";
    EXPECT_EQ (2u, memory);

    // The same RID on a new connection does not wait for the replies of the old one.
    EXPECT_EQ (cs::reply_issue_t::sent, issue (2, "new connection"));

    results.clear ();
    EXPECT_EQ (cs::reply_issue_t::waiting, issue (1, "c")) << "a new reply must not overtake";
    turn (start);
    turn (start + 5ms);
    EXPECT_EQ ((std::vector<std::string>{"new connection", "a", "b", "c"}), sent);
    EXPECT_EQ (std::vector<event_t> (3, event_t::sent), events);
    EXPECT_EQ (0u, memory);
    EXPECT_FALSE (queue.retry (start + 5ms).at);
}

TEST_F (ClientServerReplyQueue, RoundThatMovesNothingRestsAlthoughPolloutStaysReady)
{
    results[1] = cs::reply_submit_t::no_room;
    (void) issue (1, "a");
    EXPECT_TRUE (queue.retry (start).watch_pollout);
    turn (start, true);
    EXPECT_EQ (2, submits) << "the first POLLOUT starts a round";
    EXPECT_FALSE (queue.retry (start).watch_pollout);
    for (int index = 0; index < 100; ++index)
        turn (start + 4ms, true);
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
    turn (start + 5ms);
    EXPECT_LE (sent.size (), 65u);
    EXPECT_EQ (start + 5ms, queue.retry (start + 5ms).at) << "the rest goes on at once";
    turn (start + 5ms);
    EXPECT_EQ (1, std::count (sent.begin (), sent.end (), "other"));
    for (int index = 0; index < 8; ++index)
        turn (start + 5ms);
    EXPECT_EQ (201u, sent.size ());
    EXPECT_EQ (0u, queue.waiting ());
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
    turn (start + 1h);
    EXPECT_EQ (1u, events.size ()) << "a reply is replaced only once";

    results.clear ();
    turn (start + 2h);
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
    turn (start + 2998ms, true);
    const auto now = start + 3s; // inside the rest that ends at 3003 ms
    ASSERT_EQ (now, queue.retry (now).at) << "an expired reply is due at once";
    const auto submitted = submits;
    for (const std::size_t replaced : {64u, 128u, 192u, 200u}) {
        ASSERT_EQ (now, queue.retry (now).at);
        queue.flush (now, true);
        EXPECT_EQ (replaced, events.size ());
    }
    EXPECT_EQ (start + 3003ms, queue.retry (now).at);
    EXPECT_EQ (submitted, submits) << "expiry must not cut the rest between two rounds";
    EXPECT_EQ (200u, queue.waiting ());
}

TEST_F (ClientServerReplyQueue, TooLargeReplyBecomesRejectedOnce)
{
    const std::string large (large_bytes, 'x');
    results[1] = cs::reply_submit_t::too_large;
    EXPECT_EQ (cs::reply_issue_t::sent, issue (1, large));
    ASSERT_EQ (1u, sent.size ());
    EXPECT_EQ ("rejected", error_code (sent[0]));

    results[1] = cs::reply_submit_t::no_room;
    (void) issue (1, large, "2026-12-25T00:00:01Z");
    results[1] = cs::reply_submit_t::too_large;
    turn (start);
    turn (start + 5ms);
    ASSERT_EQ (2u, sent.size ());
    EXPECT_EQ ("rejected", error_code (sent[1]));
    EXPECT_EQ ((std::vector<event_t>{event_t::too_large, event_t::sent}), events);
    EXPECT_EQ (0u, memory);
}

TEST_F (ClientServerReplyQueue, EndedConnectionAndOtherFailureDropEachReplyOnce)
{
    results[1] = results[2] = cs::reply_submit_t::no_room;
    (void) issue (1, "a");
    (void) issue (1, "b");
    results[1] = cs::reply_submit_t::target_gone;
    turn (start);
    turn (start + 5ms);
    EXPECT_EQ (std::vector<event_t> (2, event_t::target_gone), events);
    EXPECT_EQ (0u, memory);

    (void) issue (2, "c");
    results[2] = cs::reply_submit_t::failed;
    turn (start + 5ms);
    turn (start + 10ms);
    EXPECT_EQ (event_t::failed, events.back ());
    EXPECT_TRUE (last_error);
    EXPECT_EQ (3u, events.size ());

    // The caller records a first submit that fails.
    EXPECT_EQ (cs::reply_issue_t::failed, issue (1, "d"));
    EXPECT_EQ (3u, events.size ());
    EXPECT_EQ (0u, queue.waiting ());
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
    EXPECT_EQ (std::vector<event_t>{event_t::sent}, events);

    results[1] = cs::reply_submit_t::no_room;
    (void) issue (1, "b");
    EXPECT_FALSE (queue.wait_empty_until (steady_t::now ()));
    EXPECT_EQ (event_t::shutdown, events.back ());
    EXPECT_EQ (0u, memory);

    // A handler that ends after the deadline does not queue its reply any more.
    EXPECT_EQ (cs::reply_issue_t::dropped, issue (1, "c"));
    EXPECT_EQ ((std::vector<event_t>{event_t::sent, event_t::shutdown, event_t::shutdown}), events);
    EXPECT_EQ (0u, queue.waiting ());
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
            const auto request = header ();
            for (int index = 0; index < replies; ++index)
                (void) shared.issue (
                  connection (1), *token,
                  zlink::message_t::from (std::to_string (thread) + ":" + std::to_string (index)),
                  request, receipt);
            --running;
        });
    while (running != 0 || shared.waiting () != 0) {
        const auto now = steady_t::now ();
        shared.flush (now, true);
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

} // namespace
