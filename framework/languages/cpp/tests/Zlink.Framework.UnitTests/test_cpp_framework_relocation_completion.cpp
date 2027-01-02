/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/location_store_limits.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/relocation_completion_store.hpp"
#include "../support/opaque_store_record_fixture.hpp"
#include "../support/cpp_source_root.hpp"
#include "../support/location_runtime_test_access.hpp"
#include "../support/fd_capture.hpp"
#include "../support/telemetry_observation.hpp"

#include <fstream>
#include <atomic>
#include <future>

namespace
{
using namespace zlink::framework::test::opaque_store;
using namespace zlink::framework::runtime::relocation_completion;

constexpr auto reply_scan_start_timeout = 5s;
constexpr auto stop_observation_window = 50ms;

class observed_store_t final : public location_store_t
{
  public:
    std::shared_ptr<std::atomic_uint> destruction_count;
    std::shared_ptr<std::atomic_uint> reply_access_count;
    bool lose_next_write = false;
    unsigned reply_writes = 0;
    unsigned reply_reads = 0;
    unsigned other_reads = 0;
    std::atomic_uint reply_scans{0};
    std::atomic_bool expire_next_scan{false};
    bool hold_scan = false;
    task_completion_source_t<void> scan_release;
    std::chrono::system_clock::time_point clock{};

    ~observed_store_t () override
    {
        if (destruction_count)
            ++*destruction_count;
    }

    task_t<store_read_result_t> read (store_key_t key) override
    {
        if (reply_access_count && is_reply (key))
            ++*reply_access_count;
        auto result = co_await _store.read (key);
        if (!is_reply (key)) {
            ++other_reads;
            co_return result;
        }
        ++reply_reads;
        if (auto *found = std::get_if<store_found_t> (&result)) {
            if (_expires <= clock)
                co_return store_missing_t{clock};
            found->value.store_now = clock;
            found->value.expires_at = _expires;
        }
        co_return result;
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        std::optional<std::chrono::milliseconds> ttl;
        for (const auto &mutation : request.mutations)
            if (const auto *put = std::get_if<store_put_t> (&mutation); put && is_reply (put->key))
                ttl = put->retention;
        if (reply_access_count && ttl)
            ++*reply_access_count;
        auto result = co_await _store.write (std::move (request));
        if (ttl && std::holds_alternative<store_write_applied_t> (result)) {
            ++reply_writes;
            _expires = clock + *ttl;
            if (std::exchange (lose_next_write, false))
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "Lost row CAS response");
        }
        co_return result;
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        const bool reply_prefix = request.prefix.starts_with ("$zlink/relocation-reply/");
        if (reply_prefix) {
            if (reply_access_count)
                ++*reply_access_count;
            ++reply_scans;
            if (expire_next_scan.exchange (false))
                co_return store_scan_expired_t{};
            if (hold_scan)
                co_await scan_release.task ();
        }
        if (reply_prefix && _expires <= clock)
            co_return store_scan_page_t{{}, {}, clock};
        auto result = co_await _store.scan (std::move (request));
        if (auto *page = std::get_if<store_scan_page_t> (&result)) {
            if (reply_prefix) {
                page->store_now = clock;
                for (auto &item : page->items)
                    item.value.expires_at = _expires;
            }
        }
        co_return result;
    }

  private:
    static bool is_reply (const store_key_t &key)
    {
        return key.value.starts_with ("$zlink/relocation-reply/");
    }

    std::chrono::system_clock::time_point _expires{};
    in_memory_location_store_t _store;
};

class RelocationReplyRow : public ::testing::Test
{
  protected:
    observed_store_t store;
    provider_location_repository_t locations{store};
    repository_t replies{locations};
    row_t row;

    void SetUp () override
    {
        const auto lease = [&] (std::string id) {
            return std::get<owner_lease_claimed_t> (
                     locations.claim_owner_lease (std::move (id), 30s).result ().value ())
              .token;
        };
        const auto source = lease ("requester");
        row = {"00000000-0000-0001-0000-000000000002",
               actor_authority_key ("actor").value,
               {source.owner_id, static_cast<std::uint64_t> (source.lease_generation), "73", 3},
               "00000000000000010000000000000002",
               17,
               lease ("target")};
        store_write_request_t batch;
        const auto put = accepted (row);
        append_accepted (batch, std::span (&put, 1));
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          store.write (std::move (batch)).result ().value ()));
    }

    row_t record (std::vector<std::byte> reply = bytes ("result"))
    {
        return replies.record_result (row, std::move (reply), bytes ("failure"))
          .result ()
          .value ()
          .value ();
    }

    store_value_t read ()
    {
        return std::get<store_found_t> (store.read (key (row)).result ().value ()).value;
    }
};

template <typename Action>
void expect_data_lost (Action &&action, std::string_view expected_message = {})
{
    bool threw = false;
    try {
        action ();
    }
    catch (const framework_exception_t &error) {
        threw = true;
        EXPECT_EQ (error.kind (), framework_error_kind_t::data_lost);
        if (!expected_message.empty ())
            EXPECT_EQ (std::string_view{error.what ()}, expected_message);
    }
    catch (...) {
        threw = true;
        ADD_FAILURE () << "Expected a DataLost framework exception";
    }
    EXPECT_TRUE (threw) << "Expected malformed saved data to be rejected";
}

TEST_F (RelocationReplyRow, JavaGoldenRowsRoundTripAndRejectNumericFormatVersion)
{
    const auto golden_path =
      zlink::framework::test::cpp_source_root () / "tests/fixtures/relocation-reply-row-v1.json";
    std::ifstream input (golden_path);
    ASSERT_TRUE (input.good ()) << golden_path.string ();
    const auto vectors = nlohmann::json::parse (input);
    std::string accepted_bytes;
    std::string pending_bytes;
    for (const auto &vector : vectors.at ("cases")) {
        if (vector.at ("expect") != "accept")
            continue;
        if (vector.at ("state") == "accepted")
            accepted_bytes = vector.at ("bytes").get<std::string> ();
        else if (vector.at ("state") == "pending")
            pending_bytes = vector.at ("bytes").get<std::string> ();
    }
    ASSERT_FALSE (accepted_bytes.empty ());
    ASSERT_FALSE (pending_bytes.empty ());
    auto golden_row = row;
    golden_row.source.lease_generation = 1;
    golden_row.writer.lease_generation = 2;
    EXPECT_EQ (accepted (golden_row).bytes, bytes (accepted_bytes));
    const auto rebase_generations = [&] (std::string encoded) {
        const std::string source_old = R"("source":{"leaseGeneration":"1")";
        const std::string source_new =
          R"("source":{"leaseGeneration":")" + std::to_string (row.source.lease_generation) + "\"";
        const auto source_pos = encoded.find (source_old);
        EXPECT_NE (source_pos, std::string::npos);
        if (source_pos != std::string::npos)
            encoded.replace (source_pos, source_old.size (), source_new);
        const std::string writer_old = R"("writer":{"leaseGeneration":"2")";
        const std::string writer_new =
          R"("writer":{"leaseGeneration":")" + std::to_string (row.writer.lease_generation) + "\"";
        const auto writer_pos = encoded.find (writer_old);
        EXPECT_NE (writer_pos, std::string::npos);
        if (writer_pos != std::string::npos)
            encoded.replace (writer_pos, writer_old.size (), writer_new);
        return encoded;
    };
    const auto rebased_pending_bytes = rebase_generations (pending_bytes);
    for (const auto &vector : vectors.at ("cases")) {
        if (vector.at ("expect") != "accept")
            continue;
        const auto encoded = rebase_generations (vector.at ("bytes").get<std::string> ());
        const auto expected_state = vector.at ("state").get<std::string> ();
        store.clock = {};
        const auto content = bytes (encoded);
        const auto seeded =
          store.write ({{}, {store_put_t{key (row), content, std::chrono::hours (24)}}}).result ();
        ASSERT_TRUE (seeded);
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (seeded.value ()))
          << expected_state;
        if (expected_state == "pending")
            store.clock += std::chrono::hours (12);
        const auto decoded =
          replies.record_result (row, bytes ("result"), bytes ("failure")).result ().value ();
        ASSERT_TRUE (decoded) << expected_state;
        if (expected_state == "accepted")
            EXPECT_EQ (decoded->state, delivery_t::pending);
        else
            EXPECT_EQ (decoded->state, vector.at ("state") == "pending"
                                         ? delivery_t::pending
                                         : delivery_t::terminal_received);
        const auto written = store.read (key (row)).result ().value ();
        ASSERT_TRUE (std::holds_alternative<store_found_t> (written));
        const auto &stored = std::get<store_found_t> (written).value.bytes;
        EXPECT_EQ (stored, expected_state == "accepted" ? bytes (rebased_pending_bytes) : content);
    }

    for (const auto &vector : vectors.at ("cases")) {
        if (vector.at ("expect") != "reject")
            continue;
        const auto content = bytes (vector.at ("bytes").get<std::string> ());
        const auto seeded =
          store.write ({{}, {store_put_t{key (row), content, std::chrono::hours (24)}}}).result ();
        ASSERT_TRUE (seeded);
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (seeded.value ()));
        expect_data_lost ([&] {
            (void) replies.record_result (row, bytes ("result"), bytes ("failure"))
              .result ()
              .value ();
        });
    }
}

TEST_F (RelocationReplyRow, MalformedAuthorityObjectKeyInSavedRowIsDataLost)
{
    auto malformed_identity = row;
    malformed_identity.object_key = "zla1:a:x";
    const auto valid = accepted (row);
    std::string malformed (reinterpret_cast<const char *> (valid.bytes.data ()),
                           valid.bytes.size ());
    const auto authority_key = malformed.find (row.object_key);
    ASSERT_NE (authority_key, std::string::npos);
    malformed.replace (authority_key, row.object_key.size (), "zla1:a:x");
    const auto seeded =
      store.write ({{}, {store_put_t{key (row), bytes (malformed), std::chrono::hours (24)}}})
        .result ();
    ASSERT_TRUE (seeded);
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (seeded.value ()));

    expect_data_lost ([&] {
        (void) replies.record_result (malformed_identity, bytes ("result"), bytes ("failure"))
          .result ()
          .value ();
    });
}

TEST_F (RelocationReplyRow, LostResultCASIsConfirmedByRereading)
{
    EXPECT_EQ (key (row).value, "$zlink/relocation-reply/"
                                "00000000-0000-0001-0000-000000000002/requester."
                                  + std::to_string (row.source.lease_generation)
                                  + ".73.3/00000000000000010000000000000002");
    store.lose_next_write = true;
    const auto reads = store.reply_reads;
    const auto stored = record ();
    EXPECT_GT (store.reply_reads, reads + 1);
    EXPECT_EQ (stored.state, delivery_t::pending);
    EXPECT_EQ (record (bytes ("different result")).reply, stored.reply);
    EXPECT_EQ (store.reply_writes, 2u);
}

TEST_F (RelocationReplyRow, AuthenticatedAckKeepsFirstTerminalAndExpiresInFiveMinutes)
{
    record ();
    store.lose_next_write = true;
    EXPECT_TRUE (replies.confirm (row, delivery_t::terminal_received).result ().value ());
    EXPECT_TRUE (replies.confirm (row, delivery_t::already_terminal).result ().value ());
    EXPECT_EQ (record ().state, delivery_t::terminal_received);
    EXPECT_EQ (store.reply_writes, 3u);
    EXPECT_EQ (*read ().expires_at - store.clock, 5min);
    store.clock += 5min - 1ms;
    EXPECT_TRUE (std::holds_alternative<store_found_t> (store.read (key (row)).result ().value ()));
    store.clock += 1ms;
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (store.read (key (row)).result ().value ()));
}

TEST_F (RelocationReplyRow, SourceLeaseExpiryRequiresExactFence)
{
    record ();
    EXPECT_FALSE (replies.confirm (row, delivery_t::source_lease_expired).result ().value ());
    locations
      .release_owner_lease (
        {row.source.owner_id, static_cast<std::int64_t> (row.source.lease_generation)})
      .result ()
      .value ();
    const auto replacement = std::get<owner_lease_claimed_t> (
      locations.claim_owner_lease (row.source.owner_id, 30s).result ().value ());
    EXPECT_NE (static_cast<std::uint64_t> (replacement.token.lease_generation),
               row.source.lease_generation);
    EXPECT_TRUE (replies.confirm (row, delivery_t::source_lease_expired).result ().value ());
    EXPECT_EQ (record ().state, delivery_t::source_lease_expired);
}

TEST_F (RelocationReplyRow, WriterLeaseExpiryPreventsResultAndAcknowledgement)
{
    record ();
    locations.release_owner_lease (row.writer).result ().value ();
    const auto replacement = std::get<owner_lease_claimed_t> (
      locations.claim_owner_lease (row.writer.owner_id, 30s).result ().value ());
    EXPECT_NE (replacement.token.lease_generation, row.writer.lease_generation);
    EXPECT_FALSE (
      replies.record_result (row, bytes ("result"), bytes ("failure")).result ().value ());
    EXPECT_TRUE (replies.confirm (row, delivery_t::terminal_received).result ().value ());
    EXPECT_EQ (store.reply_writes, 2u);
}

TEST_F (RelocationReplyRow, PendingRenewsAtTwelveHoursOfStoreTime)
{
    record ();
    store.clock += 12h - 1ms;
    EXPECT_EQ (record ().reply, bytes ("result"));
    EXPECT_EQ (store.reply_writes, 2u);
    store.clock += 1ms;
    EXPECT_EQ (record ().reply, bytes ("result"));
    EXPECT_EQ (store.reply_writes, 3u);
    EXPECT_EQ (*read ().expires_at - store.clock, 24h);
}

TEST_F (RelocationReplyRow, AcceptedSurvivesLeaseRenewalUntilResultCAS)
{
    const auto original = read ().bytes;
    store.clock += 12h - 1ms;
    ASSERT_TRUE (std::holds_alternative<store_found_t> (store.read (key (row)).result ().value ()));
    zlink::framework::runtime::location_runtime_t runtime (locations, {}, row.writer.owner_id);
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, std::chrono::steady_clock::now (),
      false);
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (runtime);
    EXPECT_EQ (store.reply_writes, 1u);
    store.clock += 1ms;
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, std::chrono::steady_clock::now (), true);
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (runtime);
    EXPECT_EQ (store.reply_writes, 2u);
    EXPECT_EQ (read ().bytes, original);
    EXPECT_EQ (*read ().expires_at - store.clock, 24h);
    store.clock += 12h;
    const auto saved =
      replies.record_result (row, bytes ("result"), bytes ("failure")).result ().value ();
    ASSERT_TRUE (saved) << "Accepted row expired before result CAS";
    EXPECT_EQ (saved->state, delivery_t::pending);
}

TEST_F (RelocationReplyRow, PendingRenewsOnWriterLeaseSuccessWithSameValue)
{
    record ();
    const auto original = read ().bytes;
    zlink::framework::runtime::location_runtime_t runtime (locations, {}, row.writer.owner_id);
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, std::chrono::steady_clock::now (),
      false);
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (runtime);
    EXPECT_EQ (store.reply_scans.load (), 1u);
    EXPECT_EQ (store.reply_writes, 2u);
    store.clock += 12h;
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, std::chrono::steady_clock::now (), true);
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (runtime);
    EXPECT_EQ (store.reply_scans.load (), 2u);
    EXPECT_EQ (store.reply_writes, 3u);
    EXPECT_EQ (read ().bytes, original);
    EXPECT_EQ (*read ().expires_at - store.clock, 24h);
    store.clock += 12h;
    EXPECT_TRUE (replies.confirm (row, delivery_t::terminal_received).result ().value ());
    EXPECT_EQ (store.reply_writes, 4u);
    EXPECT_EQ (*read ().expires_at - store.clock, 5min);
}

TEST_F (RelocationReplyRow, SlowReplyScanDoesNotDelayLeaseSuccessOrStartAnotherScan)
{
    store.clock += 12h;
    store.hold_scan = true;
    zlink::framework::runtime::location_runtime_t runtime (locations, {}, row.writer.owner_id);
    const auto accepted_at = std::chrono::steady_clock::now ();
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, accepted_at, false);
    const auto scan_deadline = std::chrono::steady_clock::now () + reply_scan_start_timeout;
    while (store.reply_scans.load () == 0 && std::chrono::steady_clock::now () < scan_deadline)
        std::this_thread::yield ();
    EXPECT_EQ (store.reply_scans.load (), 1u);
    EXPECT_EQ (
      zlink::framework::runtime::location_runtime_test_access_t::snapshot (runtime)->renewed_at,
      store.clock);
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, accepted_at, true);
    EXPECT_EQ (store.reply_scans.load (), 1u);
    store.scan_release.complete (result_t<void>::success ());
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (runtime);
    EXPECT_EQ (store.reply_scans.load (), 1u);
    EXPECT_EQ (store.reply_writes, 2u);
}

TEST_F (RelocationReplyRow, ExpiredScanCursorDoesNotFailLeaseAndRetriesOnNextSuccess)
{
    store.clock += 12h;
    store.expire_next_scan = true;
    zlink::framework::test::fd_stderr_capture_t stderr_capture;
    zlink::framework::runtime::location_runtime_t runtime (locations, {}, row.writer.owner_id);
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, std::chrono::steady_clock::now (),
      false);
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (runtime);
    EXPECT_EQ (store.reply_scans.load (), 1u);
    EXPECT_EQ (store.reply_writes, 1u);
    EXPECT_FALSE (runtime.last_error ());
    zlink::framework::test::acknowledge_delivery ();
    stderr_capture.close ();
    EXPECT_NE (stderr_capture.text ().find ("zlink relocation reply renewal failed"),
               std::string::npos);
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, std::chrono::steady_clock::now (), true);
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (runtime);
    EXPECT_EQ (store.reply_scans.load (), 2u);
    EXPECT_EQ (store.reply_writes, 2u);
    EXPECT_FALSE (runtime.last_error ());
}

TEST_F (RelocationReplyRow, LeaseSuccessBeforeNextDueDoesNotScan)
{
    zlink::framework::runtime::location_runtime_t runtime (locations, {}, row.writer.owner_id);
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, std::chrono::steady_clock::now (),
      false);
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (runtime);
    EXPECT_EQ (store.reply_scans.load (), 1u);
    store.clock += 12h - 1ms;
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, std::chrono::steady_clock::now (), true);
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (runtime);
    EXPECT_EQ (store.reply_scans.load (), 1u);
    store.clock += 1ms;
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, std::chrono::steady_clock::now (), true);
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (runtime);
    EXPECT_EQ (store.reply_scans.load (), 2u);
    EXPECT_EQ (store.reply_writes, 2u);
}

TEST_F (RelocationReplyRow, DrainingRuntimeDoesNotStartReplyScanOnLeaseSuccess)
{
    store.clock += 12h;
    zlink::framework::runtime::location_runtime_t runtime (locations, {}, row.writer.owner_id);
    runtime.set_draining (true);
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      runtime, row.writer, store.clock + 30s, store.clock, std::chrono::steady_clock::now (),
      false);
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (runtime);
    EXPECT_EQ (store.reply_scans.load (), 0u);
}

TEST_F (RelocationReplyRow, StopWaitsForInFlightReplyScanBeforeStoreDestruction)
{
    auto destructions = std::make_shared<std::atomic_uint> (0);
    auto reply_accesses = std::make_shared<std::atomic_uint> (0);
    auto watched_store = std::make_unique<observed_store_t> ();
    watched_store->destruction_count = destructions;
    watched_store->reply_access_count = reply_accesses;
    auto watched_locations = std::make_unique<provider_location_repository_t> (*watched_store);
    auto runtime = std::make_unique<zlink::framework::runtime::location_runtime_t> (
      *watched_locations, zlink::framework::location_options_t{}, "target");
    runtime->start (zlink::routing_id_t::from ("reply-stop"));
    zlink::framework::runtime::location_runtime_test_access_t::wait_reply_renewal (*runtime);

    const auto owner =
      zlink::framework::runtime::location_runtime_test_access_t::snapshot (*runtime);
    ASSERT_TRUE (owner->token);
    auto watched_row = row;
    watched_row.writer = *owner->token;
    const auto accepted_row = accepted (watched_row);
    store_write_request_t batch;
    append_accepted (batch, std::span (&accepted_row, 1));
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      watched_store->write (std::move (batch)).result ().value ()));
    watched_store->clock += 12h;
    const auto scans_before_accept = watched_store->reply_scans.load ();
    watched_store->hold_scan = true;
    zlink::framework::runtime::location_runtime_test_access_t::accept (
      *runtime, watched_row.writer, watched_store->clock + 30s, watched_store->clock,
      std::chrono::steady_clock::now (), true);
    const auto scan_deadline = std::chrono::steady_clock::now () + reply_scan_start_timeout;
    while (watched_store->reply_scans.load () == scans_before_accept
           && std::chrono::steady_clock::now () < scan_deadline)
        std::this_thread::yield ();
    if (watched_store->reply_scans.load () == scans_before_accept)
        watched_store->scan_release.complete (result_t<void>::success ());
    ASSERT_EQ (watched_store->reply_scans.load (), scans_before_accept + 1);

    std::promise<void> stopped;
    auto stop_finished = stopped.get_future ();
    std::atomic_bool stop_entered{false};
    std::thread stopping ([&] {
        stop_entered.store (true, std::memory_order_release);
        runtime->stop ();
        stopped.set_value ();
    });
    while (!stop_entered.load (std::memory_order_acquire))
        std::this_thread::yield ();
    EXPECT_EQ (stop_finished.wait_for (stop_observation_window), std::future_status::timeout);

    watched_store->scan_release.complete (result_t<void>::success ());
    stopping.join ();
    EXPECT_EQ (stop_finished.wait_for (0ms), std::future_status::ready);
    EXPECT_EQ (watched_store->reply_scans.load (), scans_before_accept + 1);
    EXPECT_EQ (watched_store->reply_writes, 2u);

    runtime.reset ();
    watched_locations.reset ();
    const auto accesses_at_release = reply_accesses->load ();
    watched_store.reset ();
    // Detached work no longer accesses the store after runtime and repository release; the final owner destroys it once.
    EXPECT_EQ (destructions->load (), 1u);
    EXPECT_EQ (reply_accesses->load (), accesses_at_release);
}

TEST_F (RelocationReplyRow, EndedWriterLeaseDoesNotRenewActiveRow)
{
    store.clock += 12h;
    locations.release_owner_lease (row.writer).result ().value ();
    replies.renew_active (row.writer).result ().value ();
    EXPECT_EQ (store.reply_writes, 1u);
    EXPECT_EQ (*read ().expires_at - store.clock, 12h);
}

TEST_F (RelocationReplyRow, DirectRenewDoesNotRenewRowFromAnotherLeaseGeneration)
{
    store.clock += 12h;
    auto stale_writer = row;
    ++stale_writer.writer.lease_generation;
    store_write_request_t batch;
    const auto current = read ();
    batch.conditions.emplace_back (store_version_condition_t{key (row), current.version});
    batch.mutations.emplace_back (accepted (stale_writer));
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      store.write (std::move (batch)).result ().value ()));
    store.clock += 12h;
    const auto writes_before_renew = store.reply_writes;
    const auto expires_before_renew = read ().expires_at;
    const auto other_reads_before_renew = store.other_reads;
    replies.renew_active (row.writer).result ().value ();
    EXPECT_EQ (store.reply_writes, writes_before_renew);
    EXPECT_EQ (store.other_reads, other_reads_before_renew);
    EXPECT_EQ (read ().expires_at, expires_before_renew);
}

TEST_F (RelocationReplyRow, DirectRenewDoesNotRenewTerminalRow)
{
    record ();
    EXPECT_TRUE (replies.confirm (row, delivery_t::terminal_received).result ().value ());
    replies.renew_active (row.writer).result ().value ();
    EXPECT_EQ (store.reply_writes, 3u);
    EXPECT_EQ (*read ().expires_at - store.clock, 5min);
}

TEST_F (RelocationReplyRow, OversizedResultStoresFailure)
{
    const auto saved = record (std::vector<std::byte> (location_store_limits::value_bytes));
    EXPECT_EQ (saved.reply, bytes ("failure"));
    EXPECT_EQ (store.reply_writes, 2u);
}

}
