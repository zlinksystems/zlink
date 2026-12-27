/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/store_observation.hpp"

#include <gtest/gtest.h>

#include <limits>

namespace
{
using namespace std::chrono_literals;
using namespace zlink::framework;
using namespace zlink::framework::runtime;
using counter_t = store_observation_t::counter_t;

const store_key_t owner_counter{"owner"};
const store_key_t record{"record"};

store_key_t id_counter (int number)
{
    return {"id" + std::to_string (number)};
}

counter_t classify (const store_key_t &key)
{
    if (key.value == owner_counter.value)
        return counter_t::owner;
    return key.value.starts_with ("id") ? counter_t::id : counter_t::none;
}

store_id_t store (unsigned char number)
{
    store_id_t id{};
    id.bytes.front () = static_cast<std::byte> (number);
    return id;
}

std::vector<std::byte> bytes (const std::string &text)
{
    const auto *first = reinterpret_cast<const std::byte *> (text.data ());
    return {first, first + text.size ()};
}

std::chrono::system_clock::time_point at (std::chrono::seconds seconds)
{
    return std::chrono::system_clock::time_point{seconds};
}

store_read_result_t found (const std::string &text, std::chrono::seconds now = 0s)
{
    return store_found_t{{bytes (text), {"1"}, std::nullopt, at (now)}};
}

class StoreObservation : public testing::Test
{
  protected:
    void SetUp () override
    {
        auto listener = std::make_shared<store_observation_t::listener_t> ();
        listener->answered = [this] (const store_time_t &time) { times.push_back (time); };
        listener->went_back = [this] { ++went_back; };
        observation.listen (std::move (listener));
        observation.identified (store (1));
    }

    void read (const store_key_t &key, const store_read_result_t &answer)
    {
        observation.answered (observation.read_started (key), key, answer);
    }

    store_observation_t observation{&classify};
    std::vector<store_time_t> times;
    int went_back = 0;
};

TEST_F (StoreObservation, EveryAnswerGivesItsStoreTime)
{
    read (record, found ("value", 1s));
    read (record, store_missing_t{at (2s)});
    const store_write_request_t request;
    observation.answered (observation.started (), request, store_write_applied_t{{}, at (3s)});
    observation.answered (observation.started (), request, store_write_conflict_t{at (4s)});
    observation.answered (observation.started (), request, store_write_corrupt_t{at (5s)});
    observation.answered (observation.started (), store_scan_page_t{{}, std::nullopt, at (6s)});
    observation.answered (observation.started (), store_scan_expired_t{});
    ASSERT_EQ (times.size (), 6U);
    for (std::size_t index = 0; index != times.size (); ++index)
        EXPECT_EQ (times[index], (store_time_t{store (1), at (std::chrono::seconds (index + 1))}));
}

TEST_F (StoreObservation, AnAnswerCountsOnlyForTheStoreItsRequestWasSentTo)
{
    const auto old = observation.read_started (owner_counter);
    observation.forget ();
    observation.answered (old, owner_counter, found ("9", 1s));
    const auto unknown = observation.read_started (owner_counter);
    observation.identified (store (2));
    observation.answered (old, owner_counter, found ("9", 1s));
    observation.answered (unknown, owner_counter, found ("9", 1s));
    EXPECT_TRUE (times.empty ());

    // The values of the old Store are gone with it.
    read (owner_counter, found ("1", 2s));
    EXPECT_EQ (went_back, 0);
    ASSERT_EQ (times.size (), 1U);
    EXPECT_EQ (times.front ().store_id, store (2));
}

TEST_F (StoreObservation, IdentifyingTheSameStoreKeepsItsCounters)
{
    read (owner_counter, found ("5"));
    observation.identified (store (1));
    read (owner_counter, found ("4"));
    EXPECT_EQ (went_back, 1);
}

TEST_F (StoreObservation, ASmallerCounterShowsThatTheStoreWentBack)
{
    for (const auto &key : {owner_counter, id_counter (1)}) {
        observation.forget ();
        observation.identified (store (1));
        went_back = 0;
        read (key, found ("5"));
        read (key, found ("5"));
        read (key, found ("6"));
        EXPECT_EQ (went_back, 0) << key.value;
        read (key, found ("5"));
        EXPECT_EQ (went_back, 1) << key.value;
    }
}

TEST_F (StoreObservation, ACounterAtItsLargestValueStillShowsIt)
{
    const auto largest = std::numeric_limits<std::int64_t>::max ();
    read (owner_counter, found (std::to_string (largest)));
    read (owner_counter, found (std::to_string (largest)));
    EXPECT_EQ (went_back, 0);
    read (owner_counter, found (std::to_string (largest - 1)));
    EXPECT_EQ (went_back, 1);
}

TEST_F (StoreObservation, AKnownCounterThatIsMissingShowsIt)
{
    read (owner_counter, store_missing_t{});
    EXPECT_EQ (went_back, 0);
    read (owner_counter, found ("1"));
    read (owner_counter, store_missing_t{});
    EXPECT_EQ (went_back, 1);
}

TEST_F (StoreObservation, AnAppliedWriteIsAnObservationAndARejectedOneIsNot)
{
    const store_write_request_t request{{}, {store_put_t{owner_counter, bytes ("7"), {}}}};
    observation.answered (observation.started (), request, store_write_conflict_t{});
    read (owner_counter, found ("6"));
    EXPECT_EQ (went_back, 0);
    observation.answered (observation.started (), request, store_write_applied_t{});
    read (owner_counter, found ("6"));
    EXPECT_EQ (went_back, 1);
}

// The read started before 6 arrived, so its answer may simply be the older one.
TEST_F (StoreObservation, AnswersOfConcurrentReadsMayArriveInAnyOrder)
{
    read (owner_counter, found ("4"));
    const auto first = observation.read_started (owner_counter);
    const auto second = observation.read_started (owner_counter);
    observation.answered (second, owner_counter, found ("6"));
    observation.answered (first, owner_counter, found ("5"));
    EXPECT_EQ (went_back, 0);
    // The late answer did not lower the remembered value.
    read (owner_counter, found ("5"));
    EXPECT_EQ (went_back, 1);
}

TEST_F (StoreObservation, OnlyIssuingCountersAreCompared)
{
    read (record, found ("5"));
    read (record, found ("4"));
    read (record, store_missing_t{});
    EXPECT_EQ (went_back, 0);
}

TEST_F (StoreObservation, AnUnreadableCounterShowsNothing)
{
    read (owner_counter, found ("5"));
    for (const auto *text : {"", "04", "-1", "x", "9223372036854775808"})
        read (owner_counter, found (text));
    EXPECT_EQ (went_back, 0);
    read (owner_counter, found ("4"));
    EXPECT_EQ (went_back, 1);
}

TEST_F (StoreObservation, GoingBackIsReportedOnceAndForgetsTheStore)
{
    read (owner_counter, found ("5"));
    const auto first = observation.read_started (owner_counter);
    const auto second = observation.read_started (owner_counter);
    observation.answered (first, owner_counter, found ("1"));
    times.clear ();
    observation.answered (second, owner_counter, found ("1", 1s));
    EXPECT_EQ (went_back, 1);
    EXPECT_TRUE (times.empty ());
}

TEST_F (StoreObservation, TheLeastRecentlyUsedIdCounterIsForgottenFirst)
{
    read (owner_counter, found ("5"));
    constexpr auto limit = static_cast<int> (store_observation_t::remembered_id_counters);
    for (int number = 0; number != limit; ++number)
        read (id_counter (number), found ("5"));
    read (id_counter (0), found ("5"));
    read (id_counter (limit), found ("5"));

    read (id_counter (1), found ("4"));
    EXPECT_EQ (went_back, 0) << "the least recently used counter was still remembered";
    read (id_counter (0), found ("4"));
    EXPECT_EQ (went_back, 1) << "a counter in use was forgotten";

    observation.identified (store (1));
    read (owner_counter, found ("5"));
    for (int number = 0; number <= limit; ++number)
        read (id_counter (number), found ("5"));
    read (owner_counter, found ("4"));
    EXPECT_EQ (went_back, 2) << "the owner counter was forgotten";
}

// The listener may use the observation again, for example to join the Store anew.
TEST_F (StoreObservation, TheListenerMayCallBack)
{
    auto listener = std::make_shared<store_observation_t::listener_t> ();
    listener->went_back = [this] { observation.identified (store (3)); };
    observation.listen (std::move (listener));
    read (owner_counter, found ("5"));
    read (owner_counter, found ("4"));
    SetUp ();
    observation.identified (store (3));
    read (record, found ("value", 1s));
    ASSERT_EQ (times.size (), 1U);
    EXPECT_EQ (times.front ().store_id, store (3));
}
} // namespace
