/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/allocation_counter.hpp"

#include "runtime/locations/execution_right.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <latch>
#include <optional>
#include <thread>
#include <type_traits>
#include <vector>

#if defined(__linux__)
#include <ctime>
#endif

namespace
{

using namespace std::chrono_literals;
using zlink::framework::location_owner_token_t;
using zlink::framework::store_id_t;
using zlink::framework::runtime::execution_clock_t;
using zlink::framework::runtime::execution_right_t;
using zlink::framework::runtime::peer_connection_t;
using zlink::framework::runtime::store_time_t;
using admission_t = execution_right_t::admission_t;
using state_t = execution_right_t::state_t;
using store_clock_t = std::chrono::system_clock;

// A clock value of another clock must not reach the execution right.
static_assert (
  !std::is_convertible_v<std::chrono::steady_clock::time_point, execution_clock_t::time_point>);
static_assert (
  !std::is_constructible_v<execution_clock_t::time_point, std::chrono::system_clock::time_point>);

constexpr store_id_t this_store{{std::byte{1}}};
constexpr store_id_t other_store{{std::byte{2}}};

peer_connection_t peer (std::uint8_t node, std::uint8_t connection = 1)
{
    return {"mesh", {node}, {connection}};
}

// One host with the default lease settings: TTL 30 s, interval 5 s, timeout 3 s, isolation 60 s.
// at () is the time since the first claim started, on the execution clock. Store times count from
// the same moment, so the first lease expires at Store time 30 s.
struct host_t
{
    explicit host_t (bool creates_objects = true) :
        right (
          {5s, 3s, 60s, creates_objects},
          [this] { ++changes; },
          [this] { return now; },
          [this] { return std::chrono::steady_clock::time_point (now.time_since_epoch ()); })
    {
    }

    static store_clock_t::time_point store (std::chrono::milliseconds at)
    {
        return store_clock_t::time_point (std::chrono::hours (24 * 365)) + at;
    }

    void at (std::chrono::nanoseconds time) { now = origin + time; }

    // Runs to the given time as a healthy renewal timer does, but without any answer.
    void attempts_until (std::chrono::milliseconds from, std::chrono::milliseconds until)
    {
        for (auto time = from; time <= until; time += 5s) {
            at (time);
            right.lease_attempt_unresolved (right.start_lease_attempt ());
        }
        at (until);
    }

    void claim (location_owner_token_t next = {"host", 1},
                std::chrono::milliseconds store_now = 0ms)
    {
        token = std::move (next);
        const auto attempt = right.start_lease_attempt ();
        right.lease_claimed (attempt, token, store (store_now + 30s), store (store_now));
    }

    void renew (std::chrono::milliseconds store_now)
    {
        const auto attempt = right.start_lease_attempt ();
        right.lease_renewed (attempt, token, store (store_now + 30s), store (store_now));
    }

    // An open host at time 0 with a lease until Store time 30 s.
    void open ()
    {
        right.store_identified (this_store);
        claim ();
        right.descriptor_published (token);
        term = right.decision ().term;
    }

    void ready_companion (const peer_connection_t &connection, std::chrono::milliseconds time = 0ms)
    {
        right.peer_ready (connection);
        news (connection, time);
    }

    void news (const peer_connection_t &connection,
               std::chrono::milliseconds time,
               store_id_t from = this_store,
               std::uint64_t confirmation = execution_right_t::no_confirmation)
    {
        right.probe_acknowledged (connection, confirmation, store_time_t{from, store (time)});
    }

    admission_t check () { return right.check (term); }
    std::uint64_t confirmation_number () { return right.confirmation ().value ().number; }
    bool accepts_new_objects ()
    {
        return right.check (right.decision ().term) == admission_t::allowed;
    }

    const execution_clock_t::time_point origin{1h};
    execution_clock_t::time_point now = origin;
    int changes = 0;
    location_owner_token_t token;
    std::uint64_t term = 0;
    execution_right_t right;
};

#define EXPECT_ALLOWED(host) EXPECT_EQ ((host).check (), admission_t::allowed)
#define EXPECT_PAUSED(host) EXPECT_EQ ((host).check (), admission_t::paused)
#define EXPECT_DISCARDED(host) EXPECT_EQ ((host).check (), admission_t::discarded)

TEST (ZLinkFrameworkExecutionRight, FirstClaimStaysClosedUntilItsDescriptorIsPublished)
{
    host_t host;
    host.term = host.right.decision ().term;
    EXPECT_PAUSED (host);
    host.right.store_identified (this_store);
    host.claim ();
    EXPECT_PAUSED (host);
    host.right.descriptor_published ({"host", 2});
    EXPECT_PAUSED (host);
    host.right.descriptor_published (host.token);
    EXPECT_ALLOWED (host);
}

// Rule 1.

TEST (ZLinkFrameworkExecutionRight, FoundOtherOwnerDiscardsAndANewClaimOpensOnlyNewObjects)
{
    host_t host;
    host.open ();
    host.at (5s);
    const auto attempt = host.right.start_lease_attempt ();
    host.right.lease_attempt_found_other_owner (attempt, host.token);
    EXPECT_DISCARDED (host);
    EXPECT_EQ (host.right.decision ().state, state_t::closed);

    host.at (6s);
    host.claim ({"host", 2}, 6s);
    EXPECT_DISCARDED (host);
    EXPECT_FALSE (host.accepts_new_objects ());
    // The publication of the old token says nothing about the new one.
    host.right.descriptor_published ({"host", 1});
    EXPECT_FALSE (host.accepts_new_objects ());
    host.right.descriptor_published (host.token);
    EXPECT_TRUE (host.accepts_new_objects ());
    EXPECT_DISCARDED (host);
}

TEST (ZLinkFrameworkExecutionRight, AnExactReadDiscardsOnlyTheTokenItNames)
{
    host_t host;
    host.open ();
    host.right.lease_lost ({"host", 0});
    host.right.lease_lost ({"other", 1});
    EXPECT_ALLOWED (host);
    host.right.lease_lost (host.token);
    EXPECT_DISCARDED (host);
}

TEST (ZLinkFrameworkExecutionRight, AnUnresolvedAttemptDiscardsNothing)
{
    host_t host;
    host.open ();
    host.at (5s);
    host.right.lease_attempt_unresolved (host.right.start_lease_attempt ());
    EXPECT_ALLOWED (host);
}

TEST (ZLinkFrameworkExecutionRight, ClaimOfAnotherTokenDiscardsObjectsOfTheOldLease)
{
    host_t host;
    host.open ();
    host.at (1s);
    host.claim ({"host", 2}, 1s);
    host.right.descriptor_published (host.token);
    EXPECT_DISCARDED (host);
    EXPECT_TRUE (host.accepts_new_objects ());
}

TEST (ZLinkFrameworkExecutionRight, LateAnswerToAnOlderAttemptIsIgnored)
{
    host_t host;
    host.right.store_identified (this_store);
    const auto older = host.right.start_lease_attempt ();
    host.at (1s);
    host.claim ({"host", 2}, 1s);
    host.right.descriptor_published (host.token);
    host.term = host.right.decision ().term;
    host.right.lease_claimed (older, {"host", 1}, host.store (30s), host.store (0ms));
    EXPECT_ALLOWED (host);
    // It stays ignored after the newer lease is gone.
    host.right.lease_lost (host.token);
    host.right.lease_claimed (older, {"host", 1}, host.store (30s), host.store (0ms));
    host.right.descriptor_published ({"host", 1});
    EXPECT_FALSE (host.accepts_new_objects ());

    // An attempt that found another owner settles the older ones too.
    host_t replaced;
    replaced.right.store_identified (this_store);
    const auto slow_claim = replaced.right.start_lease_attempt ();
    replaced.right.lease_attempt_found_other_owner (replaced.right.start_lease_attempt (),
                                                    {"host", 2});
    replaced.right.lease_claimed (slow_claim, {"host", 1}, replaced.store (30s),
                                  replaced.store (0ms));
    replaced.right.descriptor_published ({"host", 1});
    EXPECT_FALSE (replaced.accepts_new_objects ());

    host_t renewed;
    renewed.open ();
    renewed.at (4s);
    const auto slow = renewed.right.start_lease_attempt ();
    renewed.at (5s);
    renewed.renew (5s);
    renewed.right.lease_renewed (slow, renewed.token, renewed.store (34s), renewed.store (4s));
    renewed.ready_companion (peer (1), 34s);
    EXPECT_ALLOWED (renewed);
    renewed.news (peer (1), 35s);
    EXPECT_DISCARDED (renewed);
}

// Rule 2.

TEST (ZLinkFrameworkExecutionRight, NewsOfTheExpiryDiscards)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1), 30s - 1ms);
    EXPECT_ALLOWED (host);
    host.news (peer (1), 30s);
    EXPECT_DISCARDED (host);
    EXPECT_EQ (host.right.decision ().state, state_t::closed);
}

TEST (ZLinkFrameworkExecutionRight, AStoreAnswerThatReachesTheExpiryDiscards)
{
    host_t host;
    host.open ();
    host.right.store_answered ({this_store, host.store (30s)});
    EXPECT_DISCARDED (host);
}

TEST (ZLinkFrameworkExecutionRight, AnUnresolvedRenewalWithinTenSecondsPostponesTheExpiry)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (5s);
    host.right.lease_attempt_unresolved (host.right.start_lease_attempt ());
    // 30 s + 5 s + the renew timeout of 3 s.
    host.news (peer (1), 38s - 1ms);
    EXPECT_ALLOWED (host);
    // Exactly 10 s is still inside, and 43 s is the latest expiry there is.
    host.at (10s);
    host.right.lease_attempt_unresolved (host.right.start_lease_attempt ());
    host.news (peer (1), 43s - 1ms);
    EXPECT_ALLOWED (host);
    host.at (15s);
    host.right.lease_attempt_unresolved (host.right.start_lease_attempt ());
    EXPECT_ALLOWED (host);
    host.news (peer (1), 43s);
    EXPECT_DISCARDED (host);
}

TEST (ZLinkFrameworkExecutionRight, ARenewalStartedAfterTenSecondsDoesNotPostponeTheExpiry)
{
    for (const auto start :
         {execution_clock_t::duration (10s), execution_clock_t::duration (10s) + 1ns}) {
        host_t host;
        host.open ();
        host.ready_companion (peer (1));
        // The attempt at 5 s ended with an exact answer about nothing; only the later one counts.
        host.at (4s);
        host.renew (4s);
        host.at (4s + 5s);
        host.at (4s + start);
        const auto attempt = host.right.start_lease_attempt ();
        const auto confirmation = host.right.confirmation ();
        ASSERT_TRUE (confirmation) << "more than 8 s without an attempt is also a stall";
        host.news (peer (1), 34s, this_store, confirmation->number);
        EXPECT_EQ (host.check (), start == 10s ? admission_t::paused : admission_t::discarded);
        host.right.lease_attempt_unresolved (attempt);
        EXPECT_EQ (host.check (), start == 10s ? admission_t::allowed : admission_t::discarded);
    }
}

TEST (ZLinkFrameworkExecutionRight, NewsDuringARenewalInFlightWaitsForItsResult)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (5s);
    const auto attempt = host.right.start_lease_attempt ();
    host.news (peer (1), 31s);
    EXPECT_ALLOWED (host);
    host.right.lease_renewed (attempt, host.token, host.store (59s), host.store (29s));
    EXPECT_ALLOWED (host);
    // The result settles the postponement too.
    host.news (peer (1), 59s);
    EXPECT_DISCARDED (host);
}

TEST (ZLinkFrameworkExecutionRight, ASuccessLeavesANewerAttemptUnresolved)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (5s);
    const auto first = host.right.start_lease_attempt ();
    host.at (7s);
    (void) host.right.start_lease_attempt ();
    host.right.lease_renewed (first, host.token, host.store (35s), host.store (5s));
    // 35 s + 2 s + 3 s.
    host.news (peer (1), 40s - 1ms);
    EXPECT_ALLOWED (host);
    host.news (peer (1), 40s);
    EXPECT_DISCARDED (host);
}

TEST (ZLinkFrameworkExecutionRight, ALateRenewalOfAnExpiredLeaseOpensOnlyNewObjects)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1), 30s);
    EXPECT_DISCARDED (host);
    host.at (5s);
    host.renew (31s);
    EXPECT_DISCARDED (host);
    EXPECT_TRUE (host.accepts_new_objects ());
}

// News, companions and the confirmed Store time.

TEST (ZLinkFrameworkExecutionRight, NewsOfAnotherStoreNeitherExpiresNorMakesACompanion)
{
    host_t host;
    host.open ();
    host.right.peer_ready (peer (1));
    host.news (peer (1), 100s, other_store);
    EXPECT_ALLOWED (host);
    EXPECT_EQ (host.right.confirmed_store_time (), host.store (0ms));
    host.attempts_until (5s, 60s);
    EXPECT_PAUSED (host);
}

TEST (ZLinkFrameworkExecutionRight, NewsOfAClosedConnectionCountsOnlyAsStoreTime)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1), 1s);
    host.right.peer_closed (peer (1));
    host.news (peer (1), 20s);
    EXPECT_EQ (host.right.confirmed_store_time (), host.store (20s));
    // Duplicate and older news never lower it.
    host.news (peer (1), 19s);
    host.news (peer (1), 20s);
    EXPECT_EQ (host.right.confirmed_store_time (), host.store (20s));
    host.attempts_until (5s, 60s);
    EXPECT_PAUSED (host) << "a closed connection is no companion";

    host_t expired;
    expired.open ();
    expired.news (peer (1), 30s);
    EXPECT_DISCARDED (expired);
}

TEST (ZLinkFrameworkExecutionRight, AcknowledgmentsCarryOnlyWhatTheStoreItselfAnswered)
{
    host_t host;
    EXPECT_FALSE (host.right.direct_store_time ());
    EXPECT_FALSE (host.right.confirmed_store_time ());
    host.open ();
    host.ready_companion (peer (1), 20s);
    EXPECT_EQ (host.right.direct_store_time (), (store_time_t{this_store, host.store (0ms)}));
    EXPECT_EQ (host.right.confirmed_store_time (), host.store (20s));
    host.right.store_answered ({this_store, host.store (3s)});
    host.right.store_answered ({this_store, host.store (2s)});
    host.right.store_answered ({other_store, host.store (9s)});
    EXPECT_EQ (host.right.direct_store_time (), (store_time_t{this_store, host.store (3s)}));
    EXPECT_EQ (host.right.confirmed_store_time (), host.store (20s));
}

TEST (ZLinkFrameworkExecutionRight, NewsHeardBeforeTheStoreWasIdentifiedCountsAfterwards)
{
    host_t host;
    host.ready_companion (peer (1), 10s);
    EXPECT_FALSE (host.right.confirmed_store_time ());
    host.open ();
    EXPECT_EQ (host.right.confirmed_store_time (), host.store (10s));
    host.attempts_until (5s, 60s);
    EXPECT_ALLOWED (host);
}

TEST (ZLinkFrameworkExecutionRight, OnlyTheLatestReopeningMovesTheRequestCutoff)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.attempts_until (5s, 100s);
    host.right.peer_closed (peer (1));
    EXPECT_PAUSED (host);
    EXPECT_EQ (host.origin.time_since_epoch (),
               host.right.decision ().last_opened_at.time_since_epoch ());
    host.at (101s);
    host.ready_companion (peer (2));
    EXPECT_ALLOWED (host);
    EXPECT_EQ (host.now.time_since_epoch (),
               host.right.decision ().last_opened_at.time_since_epoch ());
    host.at (105s);
    host.news (peer (2), 5s);
    EXPECT_EQ (host.origin.time_since_epoch () + 101s,
               host.right.decision ().last_opened_at.time_since_epoch ());
    host.right.peer_closed (peer (2));
    EXPECT_PAUSED (host);
    host.ready_companion (peer (3));
    EXPECT_ALLOWED (host);
    EXPECT_EQ (host.now.time_since_epoch (),
               host.right.decision ().last_opened_at.time_since_epoch ());
}

// Rule 3.

TEST (ZLinkFrameworkExecutionRight, ALoneHostClosesAtTheIsolationTimeoutAndDiscardsLater)
{
    host_t host;
    host.open ();
    host.attempts_until (5s, 55s);
    host.at (60s - 1ns);
    EXPECT_ALLOWED (host);
    host.at (60s);
    EXPECT_PAUSED (host);
    (void) host.right.start_lease_attempt ();
    host.attempts_until (65s, 70s);
    host.at (75s - 1ns);
    EXPECT_PAUSED (host);
    host.at (75s);
    EXPECT_DISCARDED (host);
    // It discards once, not every 15 s.
    const auto discarded = host.right.decision ().term;
    host.attempts_until (75s, 120s);
    EXPECT_EQ (host.right.decision ().term, discarded);
    EXPECT_EQ (host.right.decision ().state, state_t::closed);
    // The Store returns: the lease and its descriptor are still those of this host.
    host.renew (31s);
    EXPECT_DISCARDED (host);
    EXPECT_TRUE (host.accepts_new_objects ());
}

TEST (ZLinkFrameworkExecutionRight, AHostWithACompanionOutlivesALongStoreOutage)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1), 5s);
    host.attempts_until (5s, 600s);
    EXPECT_ALLOWED (host);
    host.at (605s);
    host.renew (6s);
    EXPECT_ALLOWED (host);
}

TEST (ZLinkFrameworkExecutionRight, ACompanionLostAfterTheTimeoutClosesAtOnceWithTheFullDelay)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.attempts_until (5s, 100s);
    EXPECT_ALLOWED (host);
    host.right.peer_closed (peer (1));
    EXPECT_PAUSED (host);
    host.attempts_until (105s, 110s);
    host.at (115s - 1ns);
    EXPECT_PAUSED (host);
    host.at (115s);
    EXPECT_DISCARDED (host);
}

TEST (ZLinkFrameworkExecutionRight, NewsReopensUntilJustBeforeFifteenSeconds)
{
    for (const auto delay : {14999ms, 15000ms}) {
        host_t host;
        host.open ();
        host.attempts_until (5s, 60s);
        EXPECT_PAUSED (host);
        host.right.peer_ready (peer (1, 2));
        host.attempts_until (65s, 70s);
        // Nothing asked between the deadline and the news: the time that passed is judged first.
        host.at (60s + delay);
        host.news (peer (1, 2), 5s);
        EXPECT_EQ (host.check (), delay == 15s ? admission_t::discarded : admission_t::allowed);
        EXPECT_TRUE (host.accepts_new_objects ());
    }
}

TEST (ZLinkFrameworkExecutionRight, APeerThatOnlyReconnectsIsNoCompanion)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1, 1));
    host.right.peer_closed (peer (1, 1));
    host.right.peer_ready (peer (1, 2));
    host.right.probe_acknowledged (peer (1, 2), execution_right_t::no_confirmation, std::nullopt);
    // Late news of the old connection does not speak for the new one.
    host.news (peer (1, 1), 6s);
    host.attempts_until (5s, 60s);
    EXPECT_PAUSED (host);
    host.news (peer (1, 2), 6s);
    EXPECT_ALLOWED (host);
}

TEST (ZLinkFrameworkExecutionRight, ASuccessfulRenewalReopensALoneHost)
{
    host_t host;
    host.open ();
    host.attempts_until (5s, 60s);
    EXPECT_PAUSED (host);
    host.at (65s);
    host.renew (6s);
    EXPECT_ALLOWED (host);
}

TEST (ZLinkFrameworkExecutionRight, AHostThatNoOtherCanReplaceNeverClosesAlone)
{
    host_t client (false);
    client.open ();
    client.attempts_until (5s, 600s);
    EXPECT_ALLOWED (client);

    host_t single;
    single.open ();
    single.right.other_object_hosts_listed (false);
    single.attempts_until (5s, 600s);
    EXPECT_ALLOWED (single);
    // The last complete list decides, and a host that appears is one again.
    single.right.other_object_hosts_listed (true);
    EXPECT_PAUSED (single);
    single.right.other_object_hosts_listed (false);
    EXPECT_ALLOWED (single);
}

// Rule 4.

TEST (ZLinkFrameworkExecutionRight, MoreThanTheRenewalWindowWithoutAnAttemptIsAStall)
{
    host_t host;
    host.open ();
    host.at (8s);
    EXPECT_ALLOWED (host);
    host.at (8s + 1ns);
    EXPECT_PAUSED (host);
    ASSERT_TRUE (host.right.confirmation ());
    EXPECT_TRUE (host.right.confirmation ()->renewal_needed);
}

TEST (ZLinkFrameworkExecutionRight, TheAttemptThatRunsFirstAfterAStallCannotHideIt)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (9s);
    const auto attempt = host.right.start_lease_attempt ();
    EXPECT_PAUSED (host);
    const auto confirmation = host.right.confirmation ();
    ASSERT_TRUE (confirmation);
    EXPECT_FALSE (confirmation->renewal_needed) << "this attempt is the one the stall asks for";
    EXPECT_EQ (confirmation->unanswered, std::vector{peer (1)});
    host.right.lease_renewed (attempt, host.token, host.store (39s), host.store (9s));
    EXPECT_PAUSED (host);
    host.news (peer (1), 9s, this_store, confirmation->number);
    EXPECT_ALLOWED (host);
    EXPECT_FALSE (host.right.confirmation ());
}

TEST (ZLinkFrameworkExecutionRight, AnAnswerBeforeTheRenewalEndsDoesNotOpen)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    const auto before = [&] {
        host.at (4s);
        return host.right.start_lease_attempt ();
    }();
    host.at (20s);
    EXPECT_PAUSED (host);
    const auto number = host.confirmation_number ();
    host.news (peer (1), 9s, this_store, number);
    EXPECT_PAUSED (host);
    // A renewal that started before the stall does not confirm it.
    host.right.lease_renewed (before, host.token, host.store (34s), host.store (4s));
    EXPECT_PAUSED (host);
    const auto attempt = host.right.start_lease_attempt ();
    EXPECT_PAUSED (host);
    host.right.lease_attempt_unresolved (attempt);
    EXPECT_ALLOWED (host) << "an unresolved end is an end";
}

TEST (ZLinkFrameworkExecutionRight, OnlyConnectedCompanionsAreAwaited)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.ready_companion (peer (2));
    host.right.peer_ready (peer (3));
    host.at (9s);
    EXPECT_PAUSED (host);
    EXPECT_EQ (host.right.confirmation ()->unanswered, (std::vector{peer (1), peer (2)}));
    host.renew (9s);
    host.news (peer (1), 9s, this_store, host.confirmation_number ());
    EXPECT_PAUSED (host);
    host.right.peer_closed (peer (2));
    EXPECT_ALLOWED (host);
}

TEST (ZLinkFrameworkExecutionRight, ALateAckOfAProbeSentBeforeTheStallDoesNotCount)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (9s);
    // The ACK is the first event after the host wakes up.
    host.news (peer (1), 1s, this_store, execution_right_t::no_confirmation);
    EXPECT_PAUSED (host);
    const auto first = host.confirmation_number ();
    host.renew (9s);
    host.news (peer (1), 1s);
    EXPECT_PAUSED (host);

    // A second stall during the confirmation: the answer to its first probe is late as well.
    host.at (18s);
    host.news (peer (1), 9s, this_store, first);
    EXPECT_PAUSED (host);
    const auto second = host.confirmation_number ();
    EXPECT_NE (second, first);
    host.renew (18s);
    EXPECT_PAUSED (host);
    host.news (peer (1), 18s, this_store, second);
    EXPECT_ALLOWED (host);
}

TEST (ZLinkFrameworkExecutionRight, NewsOfTheExpiryInTheLastAnswerDiscardsInsteadOfOpening)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (20s);
    host.right.lease_attempt_unresolved (host.right.start_lease_attempt ());
    EXPECT_PAUSED (host);
    host.news (peer (1), 30s, this_store, host.confirmation_number ());
    EXPECT_DISCARDED (host);
    EXPECT_FALSE (host.accepts_new_objects ());
}

TEST (ZLinkFrameworkExecutionRight, TheConfirmationEndsAfterFifteenSeconds)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (9s);
    EXPECT_PAUSED (host);
    host.attempts_until (9s, 19s);
    host.at (24s - 1ns);
    EXPECT_PAUSED (host);
    host.at (24s);
    EXPECT_ALLOWED (host);
    EXPECT_FALSE (host.right.confirmation ());
}

TEST (ZLinkFrameworkExecutionRight, ASecondStallKeepsTheFirstFifteenSeconds)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (9s);
    host.right.lease_attempt_unresolved (host.right.start_lease_attempt ());
    const auto first = host.confirmation_number ();
    host.at (18s);
    EXPECT_PAUSED (host);
    EXPECT_NE (host.confirmation_number (), first);
    EXPECT_TRUE (host.right.confirmation ()->renewal_needed);
    host.at (20s);
    (void) host.right.start_lease_attempt ();
    host.at (24s - 1ns);
    EXPECT_PAUSED (host);
    host.at (24s);
    EXPECT_ALLOWED (host);
}

TEST (ZLinkFrameworkExecutionRight, AnswersOfTheFirstStallDoNotEndTheSecondOne)
{
    for (const bool ack_is_late : {true, false}) {
        host_t host;
        host.open ();
        host.ready_companion (peer (1));
        host.at (9s);
        const auto attempt = host.right.start_lease_attempt ();
        const auto first = host.confirmation_number ();
        // One of the two answers came before the second stall, the other one is read after it.
        if (ack_is_late)
            host.right.lease_renewed (attempt, host.token, host.store (39s), host.store (9s));
        else
            host.news (peer (1), 9s, this_store, first);
        EXPECT_PAUSED (host);
        host.at (21s);
        if (ack_is_late)
            host.news (peer (1), 9s, this_store, first);
        else
            host.right.lease_renewed (attempt, host.token, host.store (39s), host.store (9s));
        EXPECT_PAUSED (host);
        const auto second = host.right.confirmation ();
        ASSERT_TRUE (second);
        EXPECT_NE (second->number, first);
        EXPECT_TRUE (second->renewal_needed);
        EXPECT_EQ (second->unanswered, std::vector{peer (1)});

        host.renew (21s);
        EXPECT_PAUSED (host);
        host.news (peer (1), 21s, this_store, second->number);
        EXPECT_ALLOWED (host);
    }
}

TEST (ZLinkFrameworkExecutionRight, AStallBeforeTheConfirmingRenewalStartsNeedsNewAnswers)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (9s);
    const auto first = host.confirmation_number ();
    // The time since the last attempt still shows the first stall until 8 s after it was noticed.
    host.at (17s);
    EXPECT_EQ (host.confirmation_number (), first);
    host.at (17s + 1ns);
    EXPECT_NE (host.confirmation_number (), first);
}

TEST (ZLinkFrameworkExecutionRight, AStallThatOutlastsTheConfirmationIsANewStall)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (9s);
    host.right.lease_attempt_unresolved (host.right.start_lease_attempt ());
    EXPECT_PAUSED (host);
    host.at (40s);
    EXPECT_PAUSED (host);
    host.attempts_until (40s, 50s);
    host.at (55s - 1ns);
    EXPECT_PAUSED (host);
    host.at (55s);
    EXPECT_ALLOWED (host);
}

TEST (ZLinkFrameworkExecutionRight, ASuspendIsOneStepOfTheClock)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (1h);
    EXPECT_PAUSED (host);
    EXPECT_TRUE (host.right.confirmation ());
    host.renew (20s);
    host.news (peer (1), 20s, this_store, host.confirmation_number ());
    EXPECT_ALLOWED (host);

    host_t alone;
    alone.open ();
    alone.at (1h);
    EXPECT_PAUSED (alone) << "the 15 s start when the host closes";
    alone.renew (20s);
    EXPECT_ALLOWED (alone);
}

// The reasons to close are independent.

TEST (ZLinkFrameworkExecutionRight, RulesThreeAndFourMustBothEnd)
{
    // Rule 3 ends first.
    host_t host;
    host.open ();
    host.at (60s);
    EXPECT_PAUSED (host);
    host.ready_companion (peer (1), 5s);
    EXPECT_PAUSED (host);
    host.right.lease_attempt_unresolved (host.right.start_lease_attempt ());
    EXPECT_ALLOWED (host) << "a peer that came after the stall is not awaited";

    // Rule 4 ends first.
    host_t other;
    other.open ();
    other.at (60s);
    other.right.lease_attempt_unresolved (other.right.start_lease_attempt ());
    EXPECT_FALSE (other.right.confirmation ());
    EXPECT_PAUSED (other);
    other.ready_companion (peer (1), 5s);
    EXPECT_ALLOWED (other);
}

TEST (ZLinkFrameworkExecutionRight, ALostCompanionThatIsAwaitedMayCloseTheHostAlone)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1));
    host.at (60s);
    host.right.lease_attempt_unresolved (host.right.start_lease_attempt ());
    EXPECT_PAUSED (host);
    // Rule 4 ends here, and judging again finds rule 3.
    host.right.peer_closed (peer (1));
    EXPECT_FALSE (host.right.confirmation ());
    EXPECT_PAUSED (host);
    host.attempts_until (65s, 70s);
    host.at (75s);
    EXPECT_DISCARDED (host);
}

TEST (ZLinkFrameworkExecutionRight, AnUnpublishedDescriptorKeepsAConfirmedHostClosed)
{
    host_t host;
    host.right.store_identified (this_store);
    host.claim ();
    host.at (9s);
    host.renew (9s);
    EXPECT_FALSE (host.right.confirmation ());
    EXPECT_FALSE (host.accepts_new_objects ());
    host.right.descriptor_published (host.token);
    EXPECT_TRUE (host.accepts_new_objects ());
}

// The Store was replaced.

TEST (ZLinkFrameworkExecutionRight, AReplacedStoreDropsEverythingReadFromTheOldOne)
{
    host_t host;
    host.open ();
    host.ready_companion (peer (1), 20s);
    host.at (5s);
    const auto in_flight = host.right.start_lease_attempt ();
    host.right.store_replaced ();
    EXPECT_DISCARDED (host);
    EXPECT_FALSE (host.right.direct_store_time ());
    EXPECT_FALSE (host.right.confirmed_store_time ());

    host.right.store_identified (other_store);
    // Late answers of the old Store: the attempt, a read and an old token.
    host.right.lease_claimed (in_flight, {"host", 9}, host.store (99s), host.store (69s));
    host.right.descriptor_published ({"host", 9});
    host.right.store_answered ({this_store, host.store (99s)});
    EXPECT_FALSE (host.accepts_new_objects ());
    EXPECT_FALSE (host.right.direct_store_time ());

    host.claim ({"new host", 1}, 1s);
    host.right.descriptor_published (host.token);
    EXPECT_DISCARDED (host);
    EXPECT_TRUE (host.accepts_new_objects ());
    EXPECT_EQ (host.right.confirmed_store_time (), host.store (1s));
}

TEST (ZLinkFrameworkExecutionRight, AReplacedStoreForgetsThatNoOtherObjectHostExisted)
{
    host_t host;
    host.open ();
    host.right.other_object_hosts_listed (false);
    host.right.store_replaced ();
    host.right.store_identified (other_store);
    host.claim ({"new host", 1});
    host.right.descriptor_published (host.token);
    host.term = host.right.decision ().term;
    EXPECT_ALLOWED (host);
    host.attempts_until (5s, 60s);
    EXPECT_PAUSED (host);
}

TEST (ZLinkFrameworkExecutionRight, AnotherStoreIdIsAReplacedStore)
{
    host_t host;
    host.open ();
    host.right.store_identified (this_store);
    EXPECT_ALLOWED (host);
    host.right.store_identified (other_store);
    EXPECT_DISCARDED (host);
    EXPECT_FALSE (host.right.confirmed_store_time ());
}

// The value that goes out.

TEST (ZLinkFrameworkExecutionRight, ValidUntilIsTheNextTimeTheClockAloneCanDecide)
{
    host_t host;
    const auto valid_until = [&] { return host.right.decision ().valid_until - host.origin; };
    EXPECT_EQ (host.right.decision ().valid_until, execution_clock_t::time_point::max ());
    host.open ();
    EXPECT_EQ (valid_until (), 8s + 1ns);
    host.attempts_until (5s, 55s);
    EXPECT_EQ (valid_until (), 60s) << "rule 3 comes before the next stall at 63 s";
    host.right.other_object_hosts_listed (false);
    EXPECT_EQ (valid_until (), 63s + 1ns);
    host.right.other_object_hosts_listed (true);
    host.at (60s);
    (void) host.right.start_lease_attempt ();
    host.attempts_until (65s, 70s);
    EXPECT_EQ (valid_until (), 75s) << "the discard of rule 3";
    host.at (79s);
    host.ready_companion (peer (1));
    EXPECT_TRUE (host.right.confirmation ());
    EXPECT_EQ (valid_until (), 87s + 1ns) << "a further stall";
    (void) host.right.start_lease_attempt ();
    host.at (86s);
    (void) host.right.start_lease_attempt ();
    EXPECT_EQ (valid_until (), 94s) << "15 s after the first close";
}

TEST (ZLinkFrameworkExecutionRight, TheListenerHearsChangesOutsideTheMutex)
{
    execution_clock_t::time_point now{1h};
    std::vector<execution_right_t::decision_t> heard;
    std::optional<execution_right_t> right;
    right.emplace (
      execution_right_t::options_t{5s, 3s, 60s, true},
      [&] {
          // Another thread can read, so no lock of the caller is held.
          heard.push_back (std::async (std::launch::async, [&] {
                               (void) right->confirmation ();
                               return right->decision ();
                           }).get ());
      },
      [&] { return now; });
    right->store_identified (this_store);
    EXPECT_TRUE (heard.empty ()) << "nothing changed yet";
    const auto attempt = right->start_lease_attempt ();
    const location_owner_token_t token{"host", 1};
    right->lease_claimed (attempt, token, host_t::store (30s), host_t::store (0ms));
    right->descriptor_published (token);
    ASSERT_FALSE (heard.empty ());
    EXPECT_EQ (heard.back ().state, state_t::open);

    // An earlier deadline is a change: whoever waits for valid_until has to wait less.
    right->peer_ready (peer (1));
    right->probe_acknowledged (peer (1), 0, store_time_t{this_store, host_t::store (1s)});
    now += 5s;
    (void) right->start_lease_attempt ();
    heard.clear ();
    right->store_answered ({this_store, host_t::store (2s)});
    EXPECT_TRUE (heard.empty ());
    now += 9s;
    EXPECT_EQ (right->check (1), admission_t::paused);
    ASSERT_EQ (heard.size (), 1u) << "the check that noticed the stall reports it";
    EXPECT_EQ (heard.back ().state, state_t::closed);
    right->lease_lost (token);
    EXPECT_EQ (heard.size (), 2u);
}

// Several threads.

TEST (ZLinkFrameworkExecutionRight, ACheckThatStartsAfterADiscardNeverAllowsTheOldTerm)
{
    constexpr int rounds = 2000;
    constexpr int readers = 3;
    host_t host;
    host.open ();
    // The highest term that was discarded before the store, so a check that starts after loading
    // it starts after the discard was recorded.
    std::atomic<std::uint64_t> discarded{0};
    std::atomic_bool stop = false;
    std::atomic<int> violations = 0;
    std::atomic<std::uint64_t> allowed = 0;
    std::latch started (readers);
    std::vector<std::thread> threads;
    for (int reader = 0; reader < readers; ++reader)
        threads.emplace_back ([&] {
            started.count_down ();
            while (!stop.load (std::memory_order_acquire)) {
                const auto old = discarded.load (std::memory_order_acquire);
                if (old != 0 && host.right.check (old) != admission_t::discarded)
                    ++violations;
                const auto current = host.right.decision ().term;
                if (host.right.check (current) == admission_t::allowed)
                    ++allowed;
            }
        });
    started.wait ();
    for (int round = 0; round < rounds; ++round) {
        const auto term = host.right.decision ().term;
        host.right.lease_lost (host.token);
        discarded.store (term, std::memory_order_release);
        host.claim ({"host", host.token.lease_generation + 1});
        host.right.descriptor_published (host.token);
    }
    // The last round leaves the host open, so every reader can see an allowed term.
    while (allowed.load () == 0)
        std::this_thread::yield ();
    stop.store (true, std::memory_order_release);
    for (auto &thread : threads)
        thread.join ();
    EXPECT_EQ (violations.load (), 0);
    EXPECT_EQ (host.right.decision ().term, host.term + rounds);
}

TEST (ZLinkFrameworkExecutionRight, ChecksThatMeetTheDeadlineTogetherDiscardOnce)
{
    constexpr int threads = 8;
    host_t host;
    host.open ();
    host.attempts_until (5s, 60s);
    EXPECT_PAUSED (host);
    host.attempts_until (65s, 70s);
    host.at (75s);
    std::latch ready (threads);
    std::vector<std::future<admission_t>> results;
    for (int thread = 0; thread < threads; ++thread)
        results.push_back (std::async (std::launch::async, [&] {
            ready.arrive_and_wait ();
            return host.right.check (host.term);
        }));
    for (auto &result : results)
        EXPECT_EQ (result.get (), admission_t::discarded);
    EXPECT_EQ (host.right.decision ().term, host.term + 1);
}

TEST (ZLinkFrameworkExecutionRight, AnOrdinaryCheckAllocatesNothing)
{
    host_t host;
    host.open ();
    std::size_t allowed = 0;
    EXPECT_EQ (zlink::framework::tests::count_allocations ([&] {
                   for (int turn = 0; turn < 1000; ++turn)
                       allowed += host.right.check (host.term) == admission_t::allowed;
               }),
               0u);
    EXPECT_EQ (allowed, 1000u);
}

#if defined(__linux__)
TEST (ZLinkFrameworkExecutionRight, TheClockCountsTheTimeTheHostSleeps)
{
    const auto boot_time = [] {
        timespec value{};
        EXPECT_EQ (::clock_gettime (CLOCK_BOOTTIME, &value), 0);
        return execution_clock_t::time_point (std::chrono::seconds (value.tv_sec)
                                              + std::chrono::nanoseconds (value.tv_nsec));
    };
    const auto before = boot_time ();
    const auto now = execution_clock_t::now ();
    const auto after = boot_time ();
    EXPECT_LE (before, now);
    EXPECT_LE (now, after);
}
#endif

} // namespace
