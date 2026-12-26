/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/streams/admission_queue_state.hpp"
#include "../support/cpp_source_root.hpp"

#include <algorithm>
#include <fstream>
#include <iostream>
#include <ranges>
#include <stdexcept>

namespace zlink::framework::runtime::admission_queue
{
namespace
{
using namespace std::chrono_literals;
constexpr char signing_key[] = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";

bytes_t bytes (std::string_view value)
{
    const auto raw = std::as_bytes (std::span (value));
    return {raw.begin (), raw.end ()};
}

std::string text (const bytes_t &value)
{
    return {reinterpret_cast<const char *> (value.data ()), value.size ()};
}

connection_t connection (const json_t &value, std::string fallback_node = "n")
{
    if (value.is_string ())
        return {bytes (fallback_node), 1, "login", bytes (value.get<std::string> ())};
    return {bytes (value.value ("node", fallback_node)),
            value.value ("nodeLifecycleGeneration", 1u),
            value.value ("streamName", std::string ("login")),
            bytes (value.value ("sessionRid", std::string ("a")))};
}

session_t session (const json_t &value)
{
    return session_of (connection (value));
}

std::optional<std::int32_t> global_limit (const json_t &value)
{
    if (value.contains ("globalLimit"))
        return value.at ("globalLimit").get<std::int32_t> ();
    return {};
}

void test_used_ticket_can_admit_until_expiry ()
{
    constexpr std::uint64_t epoch = 42;
    const auto signer = std::make_shared<ticket_signer_t> (signing_key, std::nullopt);
    queue_state_t state (signer, 1, epoch);
    queue_time_t now{std::chrono::steady_clock::time_point (10s), 1'700'000'000'000};
    const auto first = connection ("first");
    const auto second = connection ("second");
    const auto third = connection ("third");
    const auto node = node_of (first);
    auto report = node_report_t{.node = node, .limit = 3};
    auto admit = [&] (const connection_t &identity, std::uint64_t seq) {
        return state.admit ({identity, {"owner", 1}, epoch, seq}, now);
    };

    if (!state.accept_report (report, now).empty ()
        || !std::holds_alternative<issued_ticket_t> (state.enqueue (first, now).delivery.value)
        || std::get<position_t> (state.enqueue (second, now).delivery.value).position != 1
        || std::get<position_t> (state.enqueue (third, now).delivery.value).position != 2)
        throw std::runtime_error ("used-ticket: expected first ticket and two queued sessions");
    const auto permit = admit (first, 1);
    if (permit == 0)
        throw std::runtime_error ("used-ticket: first permit denied");
    state.release ({node, permit});

    report.used = {session_of (first)};
    if (!state.accept_report (report, now).empty ())
        throw std::runtime_error ("used-ticket: unexpected lease lookup");
    const auto deliveries = state.finish_report (node, now).deliveries;
    if (deliveries.size () != 2 || deliveries[0].session != session_of (second)
        || !std::holds_alternative<issued_ticket_t> (deliveries[0].value)
        || deliveries[1].session != session_of (third)
        || std::get<position_t> (deliveries[1].value).position != 1)
        throw std::runtime_error ("used-ticket: expected second ticket and third at position 1");

    auto other_incarnation = first;
    ++other_incarnation.node_generation;
    if (admit (other_incarnation, 2) != 0)
        throw std::runtime_error ("used-ticket: permit granted to a different node incarnation");
    const auto retry = admit (first, 2);
    if (retry == 0)
        throw std::runtime_error ("used-ticket: same-connection permit denied before expiry");
    state.release ({node, retry});

    now.steady += std::chrono::milliseconds (ticket_lifetime_ms + 1);
    now.unix_ms += ticket_lifetime_ms + 1;
    if (admit (first, 3) != 0)
        throw std::runtime_error ("used-ticket: permit granted after expiry");
}

struct queue_client_t
{
    explicit queue_client_t (std::optional<std::int32_t> limit) :
        state (std::make_shared<ticket_signer_t> (signing_key, std::nullopt), limit, epoch)
    {
    }

    static connection_t on (const std::string &node, const std::string &session)
    {
        return connection ({{"node", node}, {"sessionRid", session}});
    }

    void require (bool value, const char *what) const
    {
        if (!value)
            throw std::runtime_error (what);
    }

    // The position in the reply, or 0 for a ticket.
    std::int32_t enqueue (const connection_t &identity)
    {
        const auto reply = state.enqueue (identity, now);
        require (reply.delivery.session == session_of (identity), "enqueue: wrong session");
        const auto *position = std::get_if<position_t> (&reply.delivery.value);
        return position ? position->position : 0;
    }

    bool admit (const connection_t &identity)
    {
        return state.admit ({identity, {"owner", 1}, epoch, ++seq}, now) != 0;
    }

    // Reports a node and returns "session:position" for each delivery, with position 0 for a ticket.
    std::vector<std::string> report (const std::string &node,
                                     std::int32_t free,
                                     std::vector<session_t> used = {},
                                     std::vector<session_t> ended = {})
    {
        node_report_t report{.node = node_of (on (node, "")),
                             .limit = free,
                             .used = std::move (used),
                             .ended = std::move (ended)};
        (void) state.accept_report (report, now);
        std::vector<std::string> result;
        for (const auto &delivery : state.finish_report (report.node, now).deliveries) {
            const auto *position = std::get_if<position_t> (&delivery.value);
            result.push_back (text (delivery.session.rid) + ":"
                              + std::to_string (position ? position->position : 0));
        }
        return result;
    }

    void advance (std::chrono::milliseconds time)
    {
        now.steady += time;
        now.unix_ms += static_cast<std::uint64_t> (time.count ());
    }

    static constexpr std::uint64_t epoch = 42;
    queue_state_t state;
    queue_time_t now{std::chrono::steady_clock::time_point (10s), 1'700'000'000'000};
    std::uint64_t seq = 0;
};

using deliveries_t = std::vector<std::string>;

void test_global_budget_goes_to_the_oldest_waiter_of_any_node ()
{
    queue_client_t queue (2);
    const auto a1 = queue.on ("a", "a1"), b1 = queue.on ("b", "b1"), a2 = queue.on ("a", "a2"),
               c1 = queue.on ("c", "c1"), b2 = queue.on ("b", "b2");
    std::int32_t position = 0;
    for (const auto &identity : {a1, b1, a2, c1, b2})
        queue.require (queue.enqueue (identity) == ++position, "fifo: position");

    // Only b has reported, so it takes the global budget although a1 is older.
    queue.require (queue.report ("b", 1) == deliveries_t{"b1:0", "b2:4"}, "fifo: node b");
    // One global place is left: a1 before a2, and c1 waits behind a2.
    queue.require (queue.report ("a", 5) == deliveries_t{"a1:0", "a2:1"}, "fifo: node a");
    queue.require (queue.report ("c", 5) == deliveries_t{"c1:2"}, "fifo: node c");
    // Both a and c have a node budget; the place that a1 leaves goes to the older a2.
    queue.require (queue.report ("a", 5, {session_of (a1)}) == deliveries_t{"a2:0"},
                   "fifo: a2 before c1");
    queue.require (queue.report ("b", 5, {session_of (b1)}) == deliveries_t{"b2:1"},
                   "fifo: c1 before b2");
    queue.require (queue.report ("c", 5) == deliveries_t{"c1:0"}, "fifo: ticket of c1");
}

void test_each_ticket_expires_at_its_own_time ()
{
    queue_client_t queue (std::nullopt);
    const auto first = queue.on ("a", "first"), second = queue.on ("a", "second"),
               third = queue.on ("a", "third");
    (void) queue.report ("a", 1);
    queue.require (queue.enqueue (first) == 0, "expiry: first ticket");
    queue.advance (1s);
    // The wall clock may step back between two tickets.
    queue.now.unix_ms -= 5'000;
    (void) queue.report ("a", 1);
    queue.require (queue.enqueue (second) == 0 && queue.enqueue (third) == 1,
                   "expiry: second ticket");
    queue.advance (std::chrono::milliseconds (ticket_lifetime_ms - 1));
    queue.require (queue.enqueue (second) == 0 && queue.enqueue (third) == 1,
                   "expiry: ticket still valid");
    queue.advance (1ms);
    queue.require (queue.enqueue (third) == 1 && queue.enqueue (second) == 2,
                   "expiry: second waits behind third");
    queue.require (queue.enqueue (first) == 0, "expiry: first ticket is still valid");
    queue.advance (4s);
    queue.require (queue.enqueue (first) == 3, "expiry: first waits last");
}

void test_denied_waiter_returns_to_the_front_of_its_node ()
{
    queue_client_t queue (3);
    const auto a1 = queue.on ("a", "a1"), a2 = queue.on ("a", "a2"), a3 = queue.on ("a", "a3"),
               b1 = queue.on ("b", "b1"), b2 = queue.on ("b", "b2");
    (void) queue.report ("a", 2);
    queue.require (queue.enqueue (a1) == 0 && queue.enqueue (b1) == 1 && queue.enqueue (a2) == 0
                     && queue.enqueue (b2) == 2 && queue.enqueue (a3) == 3,
                   "denied: initial order");
    // a1 is used and keeps its place in front of b1. It fills the limit, so a2 is denied.
    queue.require (queue.admit (a1) && queue.admit (a1) && queue.admit (a1), "denied: permits");
    (void) queue.report ("a", 0, {session_of (a1)});
    queue.require (!queue.admit (a2), "denied: a2 got a permit");
    queue.require (queue.enqueue (a2) == 2 && queue.enqueue (b1) == 1 && queue.enqueue (b2) == 3
                     && queue.enqueue (a3) == 4,
                   "denied: a2 stays behind b1");
    queue.require (!queue.admit (a2), "denied: the old ticket of a2 is still valid");
    // The first queued waiter of node a is a1 itself again, so it stays in front of b1.
    queue.require (!queue.admit (a1), "denied: a1 got a permit");
    queue.require (queue.enqueue (a1) == 1 && queue.enqueue (b1) == 2 && queue.enqueue (a2) == 3,
                   "denied: a1 is in front of b1");

    queue.state.owner_lease_ended ({"owner", 1});
    queue.require (queue.report ("a", 2) == deliveries_t{"a1:0", "a2:0", "a3:3"},
                   "denied: node a gets its tickets in order");
}

void test_denied_waiter_moves_in_front_of_a_waiter_with_a_ticket ()
{
    queue_client_t queue (3);
    const auto b1 = queue.on ("b", "b1"), a1 = queue.on ("a", "a1"), b2 = queue.on ("b", "b2"),
               a2 = queue.on ("a", "a2");
    (void) queue.report ("a", 3);
    queue.require (queue.enqueue (b1) == 1 && queue.enqueue (a1) == 0 && queue.enqueue (b2) == 2
                     && queue.enqueue (a2) == 0,
                   "denied: initial tickets");
    (void) queue.report ("a", 0);
    queue.require (queue.admit (a1) && queue.admit (a1) && queue.admit (a1), "denied: permits");
    queue.require (!queue.admit (a2) && queue.enqueue (a2) == 2 && queue.enqueue (b2) == 3,
                   "denied: a2 is in front of a1");
    queue.require (!queue.admit (a1) && queue.enqueue (a1) == 2 && queue.enqueue (a2) == 3
                     && queue.enqueue (b2) == 4 && queue.enqueue (b1) == 1,
                   "denied: a1 is in front of a2");
}

void test_repeated_enqueue_keeps_the_place ()
{
    queue_client_t queue (1);
    const std::vector waiting{queue.on ("a", "a1"), queue.on ("b", "b1"), queue.on ("a", "a2"),
                              queue.on ("b", "b2")};
    for (int round = 0; round < 3; ++round)
        for (std::size_t index = 0; index < waiting.size (); ++index)
            queue.require (queue.enqueue (waiting[index]) == static_cast<std::int32_t> (index + 1),
                           "repeated: position");
    (void) queue.report ("a", 1);
    const auto ticket = queue.state.enqueue (waiting[0], queue.now).delivery.value;
    queue.require (std::holds_alternative<issued_ticket_t> (ticket)
                     && queue.state.enqueue (waiting[0], queue.now).delivery.value == ticket,
                   "repeated: same ticket");
    queue.require (queue.enqueue (waiting[3]) == 3 && queue.enqueue (waiting[1]) == 1,
                   "repeated: position without the ticket holder");
    (void) queue.report ("b", 0, {}, {session_of (waiting[1])});
    queue.require (queue.enqueue (waiting[1]) == 3, "repeated: a new waiter goes last");
}

void test_many_waiters_keep_fifo_and_enqueue_stays_cheap ()
{
    constexpr std::int32_t count = 40'000;
    constexpr std::int32_t tickets = 100;
    const std::string nodes[] = {"a", "b", "c"};
    queue_client_t queue (tickets);
    for (const auto &node : nodes)
        (void) queue.report (node, tickets);
    std::vector<connection_t> waiting;
    for (std::int32_t index = 0; index < count; ++index)
        waiting.push_back (queue.on (nodes[index % 3], std::to_string (index)));

    const auto begin = std::chrono::steady_clock::now ();
    for (std::int32_t index = 0; index < count; ++index)
        queue.require (queue.enqueue (waiting[index]) == std::max (0, index + 1 - tickets),
                       "many: position");
    const std::chrono::duration<double, std::milli> elapsed =
      std::chrono::steady_clock::now () - begin;
    std::cout << "many-waiters enqueue ms=" << elapsed.count () << '\n';

    // Without a node budget no ticket is issued while the waiters below are removed.
    for (const auto &node : nodes)
        (void) queue.report (node, 0);
    // The first round of tickets is used and every fifth waiting session ends.
    std::map<std::string, std::vector<session_t>> used, ended;
    std::vector<std::int32_t> left;
    for (std::int32_t index = 0; index < count; ++index) {
        auto &node = nodes[index % 3];
        if (index < tickets)
            used[node].push_back (session_of (waiting[index]));
        else if (index % 5 == 0)
            ended[node].push_back (session_of (waiting[index]));
        else
            left.push_back (index);
    }
    for (const auto &node : nodes)
        (void) queue.report (node, 0, used[node], ended[node]);
    std::map<std::string, deliveries_t> expected;
    for (std::size_t rank = 0; rank < left.size (); ++rank)
        expected[nodes[left[rank] % 3]].push_back (std::to_string (left[rank]) + ":"
                                                   + std::to_string (rank + 1));
    queue.advance (6s);
    for (const auto &node : nodes)
        queue.require (queue.report (node, 0) == expected[node], "many: order after removal");
    for (const auto rank : {std::size_t{0}, left.size () / 2, left.size () - 1})
        queue.require (queue.enqueue (waiting[left[rank]]) == static_cast<std::int32_t> (rank + 1),
                       "many: position after removal");
}
} // namespace

struct queue_fixture_t
{
    explicit queue_fixture_t (const json_t &entry) :
        fixture (entry),
        given (entry.at ("given")),
        signer (std::make_shared<ticket_signer_t> (signing_key, std::nullopt)),
        state (signer, global_limit (given), given.value ("epoch", 42u)),
        now{std::chrono::steady_clock::time_point (10s), 1'700'000'000'000}
    {
        for (const auto &row : given.value ("waiting", json_t::array ())) {
            const auto waiter = wait (connection (row));
            if (row.is_object () && row.value ("ticket", false))
                seed_ticket (waiter, now.unix_ms + ticket_lifetime_ms);
        }
        for (const auto &row : given.value ("waiters", json_t::array ()))
            wait (connection (row));
        for (const auto &row : given.value ("validTickets", json_t::array ()))
            seed_ticket (wait (connection (row)), now.unix_ms + ticket_lifetime_ms);
        if (given.contains ("position")) {
            for (int index = 1; index < given.at ("position").get<int> (); ++index)
                wait (connection (std::to_string (index), "earlier"));
            wait (connection (given));
        }
        if (given.contains ("reports")) {
            for (const auto &row : given.at ("reports"))
                state._reports.emplace (
                  node_of (connection (row)),
                  queue_state_t::report_state_t{
                    now.steady, row.at ("limit").get<int> () - row.at ("inFlight").get<int> ()
                                  - row.at ("issuedSinceReport").get<int> ()});
        }
        if (given.contains ("reportAgeMs"))
            state._reports.emplace (
              node_of (connection ("a")),
              queue_state_t::report_state_t{
                now.steady - std::chrono::milliseconds (given.at ("reportAgeMs").get<int> ()), 1});
        if (given.contains ("runningPermits")) {
            auto running = given.at ("runningPermits");
            if (running.is_number_integer ()) {
                const auto count = running.get<int> ();
                running = json_t::array ();
                for (int index = 0; index < count; ++index)
                    running.push_back ({{"node", "existing-node"}});
            }
            std::uint64_t id = 0;
            for (const auto &row : running) {
                state._permits.emplace (
                  ++id, queue_state_t::permit_t{node_of (connection (row)),
                                                {row.value ("ownerId", "existing-owner"),
                                                 row.value ("leaseGeneration", 1u)},
                                                row.value ("requestSeq", 1u)});
                if (row.contains ("permit"))
                    permit_names[row.at ("permit").get<std::string> ()] = id;
                last = id;
            }
        }
        if (given.contains ("waiters") && fixture.at ("name") == "delete-waiters")
            seed_ticket (wait (connection ("expired")), now.unix_ms + 1);
    }

    auto queued_waiters () const
    {
        return state._waiters | std::views::values
               | std::views::filter (&queue_state_t::waiter_t::is_queued);
    }

    void run ()
    {
        for (const auto &step : fixture.at ("steps")) {
            const auto action = step.at ("action").get<std::string> ();
            const auto &expect = step.at ("expect");
            if (action == "enqueue") {
                const auto before = std::ranges::distance (queued_waiters ());
                const auto identity = connection (step.contains ("sessionRid") ? step : given);
                auto reply = state.enqueue (identity, now);
                if (expect.contains ("position"))
                    check (std::get<position_t> (reply.delivery.value).position
                           == expect.at ("position"));
                if (expect.contains ("newWaiters"))
                    check (std::ranges::distance (queued_waiters ()) - before
                           == expect.at ("newWaiters"));
                if (expect.contains ("ticket") && !expect.at ("ticket").is_null ())
                    check (std::get<issued_ticket_t> (reply.delivery.value).ticket
                           == issued_ticket);
                if (expect.contains ("ticket") && expect.at ("ticket").is_null ())
                    check (std::holds_alternative<position_t> (reply.delivery.value));
            } else if (action == "issueTicket") {
                auto reply = apply_report ({.node = node_of (connection (given)), .limit = 1});
                check (reply.deliveries.size () == 1);
                issued_ticket = std::get<issued_ticket_t> (reply.deliveries.front ().value).ticket;
            } else if (action == "nodeReport") {
                node_report_t report{.node = node_of (connection (step)), .limit = 1};
                for (const auto &used : step.value (
                       "usedTickets", step.value ("usedTicketSessions", json_t::array ())))
                    report.used.push_back (session (used));
                for (const auto &ended : step.value ("endedSessions", json_t::array ()))
                    report.ended.push_back (session (ended));
                for (const auto &permit : step.value ("heldPermits", json_t::array ()))
                    report.held.push_back (permit_names.at (permit.get<std::string> ()));
                report.resolved_request_seq = step.value ("resolvedRequestSeq", 0u);
                const auto reply = apply_report (report, expect);
                if (expect.contains ("ticketSessions")) {
                    auto ticket_sessions = json_t::array ();
                    for (const auto &delivery : reply.deliveries) {
                        if (std::holds_alternative<issued_ticket_t> (delivery.value))
                            ticket_sessions.push_back (text (delivery.session.rid));
                    }
                    check (ticket_sessions == expect.at ("ticketSessions"));
                }
                if (expect.contains ("waiting")) {
                    json_t waiting = json_t::array ();
                    for (const auto &waiter : queued_waiters ())
                        waiting.push_back ({{"node", text (waiter.connection.node_rid)},
                                            {"sessionRid", text (waiter.connection.session_rid)}});
                    check (waiting == expect.at ("waiting"));
                }
            } else if (action == "calculateBudget") {
                const auto found = state._reports.find (node_of (connection ("a")));
                check (found != state._reports.end ());
                check (
                  std::min (static_cast<std::size_t> (found->second.budget), state.global_budget ())
                  == expect.at ("budget"));
            } else if (action == "issue") {
                if (given.contains ("invalidatedTickets"))
                    state._reports.emplace (node_of (state._waiters.begin ()->second.connection),
                                            queue_state_t::report_state_t{now.steady, 1});
                state.expire (now);
                state.issue (now);
                check (sessions (true) == expect.at ("ticketSessions"));
                if (expect.contains ("remaining"))
                    check (sessions (false) == expect.at ("remaining"));
            } else if (action == "admitPermit") {
                const auto id = state.admit ({connection (step),
                                              {step.at ("ownerId"), step.at ("leaseGeneration")},
                                              step.at ("epoch"),
                                              step.at ("requestSeq")},
                                             now);
                check ((id != 0) == expect.at ("granted"));
                if (id) {
                    last = id;
                    if (step.contains ("permit"))
                        permit_names[step.at ("permit").get<std::string> ()] = id;
                }
            } else if (action == "releasePermit") {
                if (const auto permit = state._permits.find (last); permit != state._permits.end ())
                    last_node = permit->second.node;
                state.release ({last_node, last});
            } else if (action == "ownerLeaseEnded") {
                state.owner_lease_ended ({step.at ("ownerId"), step.at ("leaseGeneration")});
            } else if (action == "nodeWaiters") {
                json_t order = json_t::array ();
                for (const auto &waiter : queued_waiters ())
                    if (text (waiter.connection.node_rid) == step.at ("node").get<std::string> ())
                        order.push_back (text (waiter.connection.session_rid));
                check (order == expect.at ("order"));
            } else if (action == "estimate") {
                check (queue_state_t::estimate_wait_ms (step.at ("position"),
                                                        step.at ("ticketsLast30Seconds"))
                       == expect.at ("estimatedWaitMs"));
            } else if (action == "ticketExpires") {
                ++now.unix_ms;
                state.expire (now);
            } else if (action == "reinitialize") {
                state = queue_state_t (signer, global_limit (given), expect.at ("epoch"));
                check (state._waiters.empty ());
            } else if (action == "verifyOldTicket") {
                const auto identity = connection ("a");
                const auto ticket = signer->issue (identity, step.at ("ticketEpoch"),
                                                   now.unix_ms + ticket_lifetime_ms);
                check (signer->verify (identity, ticket, state._epoch, now.unix_ms)
                       == expect.at ("accept"));
            } else {
                throw std::runtime_error ("Unknown admission queue action " + action);
            }
            if (expect.contains ("runningPermits"))
                check (state._permits.size () == expect.at ("runningPermits"));
            if (expect.contains ("waiters")) {
                auto waiters = sessions (false);
                for (auto &ticketed : sessions (true))
                    waiters.push_back (ticketed);
                check (waiters == expect.at ("waiters"));
            }
        }
    }

  private:
    void check (bool value) const
    {
        if (!value)
            throw std::runtime_error (fixture.at ("name").get<std::string> ());
    }

    report_reply_t apply_report (const node_report_t &report,
                                 const json_t &expect = json_t::object ())
    {
        const auto owners = state.accept_report (report, now);
        if (expect.contains ("ownerLeaseChecks"))
            check (owners.size () == expect.at ("ownerLeaseChecks"));
        const auto leases = given.value ("ownerLeases", json_t::object ());
        std::set<owner_t> ended;
        for (const auto &owner : owners) {
            if (leases.value (owner.id + ":" + std::to_string (owner.generation), "live")
                == "ended")
                ended.insert (owner);
        }
        return state.finish_report (report.node, now, ended);
    }

    queue_state_t::waiters_t::iterator wait (connection_t identity)
    {
        const auto found = state.find (identity);
        return found != state._waiters.end () ? found : state.add (std::move (identity));
    }

    void seed_ticket (queue_state_t::waiters_t::iterator place, std::uint64_t expires)
    {
        state.set_ticket (place,
                          {signer->issue (place->second.connection, state._epoch, expires),
                           static_cast<std::int32_t> (ticket_lifetime_ms)},
                          expires);
    }

    json_t sessions (bool ticketed) const
    {
        auto result = json_t::array ();
        for (const auto &waiter : queued_waiters ())
            if (waiter.ticket.has_value () == ticketed)
                result.push_back (text (waiter.connection.session_rid));
        return result;
    }

    const json_t &fixture;
    const json_t &given;
    std::shared_ptr<ticket_signer_t> signer;
    queue_state_t state;
    queue_time_t now;
    std::string issued_ticket;
    std::uint64_t last = 0;
    node_t last_node;
    std::map<std::string, std::uint64_t> permit_names;
};

} // namespace zlink::framework::runtime::admission_queue

int main (int argc, char **argv)
{
    using namespace zlink::framework::runtime::admission_queue;
    try {
        const auto fixture = json_t::parse (
          std::ifstream (argc == 2 ? std::filesystem::path (argv[1])
                                   : zlink::framework::test::runtime_fixture (
                                       "conformance/login-admission-queue-v1.json")));
        const auto &scenarios = fixture.at ("queueScenarios");
        if (scenarios.size () != 22)
            throw std::runtime_error ("Expected 22 queue scenarios");
        for (const auto &scenario : scenarios) {
            queue_fixture_t (scenario).run ();
            std::cout << "PASS " << scenario.at ("name").get<std::string> () << '\n';
        }
        const std::pair<const char *, void (*) ()> tests[] = {
          {"used-ticket-can-admit-until-expiry", test_used_ticket_can_admit_until_expiry},
          {"global-budget-goes-to-the-oldest-waiter-of-any-node",
           test_global_budget_goes_to_the_oldest_waiter_of_any_node},
          {"each-ticket-expires-at-its-own-time", test_each_ticket_expires_at_its_own_time},
          {"denied-waiter-returns-to-the-front-of-its-node",
           test_denied_waiter_returns_to_the_front_of_its_node},
          {"denied-waiter-moves-in-front-of-a-waiter-with-a-ticket",
           test_denied_waiter_moves_in_front_of_a_waiter_with_a_ticket},
          {"repeated-enqueue-keeps-the-place", test_repeated_enqueue_keeps_the_place},
          {"many-waiters-keep-fifo-and-enqueue-stays-cheap",
           test_many_waiters_keep_fifo_and_enqueue_stays_cheap}};
        for (const auto &[name, test] : tests) {
            test ();
            std::cout << "PASS " << name << '\n';
        }
    }
    catch (const std::exception &error) {
        std::cerr << "FAIL " << error.what () << '\n';
        return 1;
    }
    return 0;
}
