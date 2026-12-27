/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/discarded_authority_fixture.hpp"
#include "../support/location_runtime_wait.hpp"
#include "../support/provider_location_repository_test_access.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/base64.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <nlohmann/json.hpp>
#include <optional>
#include <span>

namespace
{
void seed_isolation_markers (in_memory_location_store_t &store,
                             std::size_t count,
                             std::string_view id_prefix,
                             nlohmann::json isolated_at)
{
    store_write_request_t seed;
    seed.mutations.reserve (2048);
    for (std::size_t index = 0; index < count; ++index) {
        const auto id = std::string (id_prefix) + std::to_string (index);
        const store_key_t key{std::string ("authority-isolation") + '\0' + "actor" + '\0' + id};
        const nlohmann::ordered_json marker{
          {"recordVersion", 1},
          {"kind", "actor"},
          {"id", id},
          {"isolationGeneration", "00112233445566778899aabbccddeeff"},
          {"brokenRawVersion", "17"},
          {"isolatedAtStoreMs", isolated_at}};
        const auto encoded = marker.dump ();
        const auto bytes = std::as_bytes (std::span (encoded));
        seed.mutations.emplace_back (
          store_put_t{key, {bytes.begin (), bytes.end ()}, std::nullopt});
        if (seed.mutations.size () == 2048) {
            ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
              store.write (std::move (seed)).result ().value ()))
              << "marker fixture chunk must fit in one seed batch";
            seed = {};
            seed.mutations.reserve (2048);
        }
    }
    if (!seed.mutations.empty ())
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          store.write (std::move (seed)).result ().value ()))
          << "marker fixture tail must fit in one seed batch";
}

class delayed_isolation_cleanup_store_t final : public location_store_t
{
  public:
    task_t<store_read_result_t> read (store_key_t key) override
    {
        if (delay_next_isolation_read
            && key.value.starts_with (std::string ("authority-isolation") + '\0')) {
            {
                const std::lock_guard lock (mutex);
                delay_next_isolation_read = false;
                pending_read_key = std::move (key);
                cleanup_read_started = true;
            }
            changed.notify_all ();
            return zlink::framework::detail::with_task_resume_scheduler (
              blocked_read.task (), [this] (std::function<void ()> resume) {
                  ++cleanup_read_resumptions;
                  resume ();
              });
        }
        return inner.read (std::move (key));
    }

    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        return inner.write (std::move (request));
    }

    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        if (request.prefix == std::string ("owner-lease") + '\0') {
            ++owner_lease_scan_count;
            if (fail_owner_lease_scan)
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "injected owner-lease scan failure");
            if (!block_owner_lease_scan)
                co_return co_await inner.scan (std::move (request));
            {
                const std::lock_guard lock (mutex);
                blocked_request = request;
                owner_scan_started = true;
            }
            changed.notify_all ();
            co_return co_await blocked_scan.task ();
        }
        co_return co_await inner.scan (std::move (request));
    }

    bool wait_for_owner_scan (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        return changed.wait_for (lock, timeout, [&] { return owner_scan_started; });
    }

    void delay_next_cleanup_read () { delay_next_isolation_read = true; }

    bool wait_for_cleanup_read (std::chrono::milliseconds timeout)
    {
        std::unique_lock lock (mutex);
        return changed.wait_for (lock, timeout, [&] { return cleanup_read_started; });
    }

    bool complete_cleanup_read ()
    {
        store_key_t key;
        {
            const std::lock_guard lock (mutex);
            key = *pending_read_key;
        }
        return blocked_read.complete (
          result_t<store_read_result_t>::success (inner.read (std::move (key)).result ().value ()));
    }

    void release_owner_scan ()
    {
        store_scan_request_t request;
        {
            const std::lock_guard lock (mutex);
            request = *blocked_request;
        }
        auto result = inner.scan (std::move (request)).result ().value ();
        blocked_scan.complete (result_t<store_scan_result_t>::success (std::move (result)));
    }

    in_memory_location_store_t inner;
    std::atomic<unsigned> cleanup_read_resumptions{0};
    task_completion_source_t<store_read_result_t> blocked_read;
    task_completion_source_t<store_scan_result_t> blocked_scan;
    std::mutex mutex;
    std::condition_variable changed;
    std::optional<store_scan_request_t> blocked_request;
    std::optional<store_key_t> pending_read_key;
    bool block_owner_lease_scan = false;
    bool fail_owner_lease_scan = false;
    bool owner_scan_started = false;
    bool delay_next_isolation_read = false;
    bool cleanup_read_started = false;
    std::size_t owner_lease_scan_count = 0;
};

TEST (DiscardedAuthorityStore, IsolatesTheSameBrokenVersionOnceWithoutChangingTheAuthority)
{
    observed_store_t store;
    provider_location_repository_t repository (store);
    ASSERT_TRUE (repository.ensure_store_format ({}).result ());
    store.writes.clear ();
    const auto key = actor_authority_key ("broken");
    const store_key_t raw{std::string ("authority") + '\0' + "actor" + '\0' + "broken"};
    const std::vector<std::byte> bytes{std::byte{'{'}};
    store_write_request_t seed;
    seed.mutations.emplace_back (store_put_t{raw, bytes, std::nullopt});
    const auto seeded = store.inner.write (std::move (seed)).result ().value ();
    const auto version = std::get<store_write_applied_t> (seeded).put_versions.front ().version;

    const auto missing = repository.read_authority (actor_authority_key ("other")).result ();
    ASSERT_TRUE (missing);
    EXPECT_TRUE (std::holds_alternative<authority_missing_t> (missing.value ()));
    ASSERT_TRUE (store.writes.empty ());
    for (int attempt = 0; attempt < 2; ++attempt) {
        const auto lookup = repository.read_authority (key).result ();
        ASSERT_FALSE (lookup);
        EXPECT_EQ (lookup.error_kind (), framework_error_kind_t::data_lost);
        const auto after = std::get<store_found_t> (store.inner.read (raw).result ().value ());
        EXPECT_EQ (after.value.version.value, version.value);
        EXPECT_EQ (after.value.bytes, bytes);
        ASSERT_EQ (store.writes.size (), 2u);
    }

    const auto &batch = store.writes.front ();
    EXPECT_TRUE (std::ranges::any_of (batch.conditions, [&] (const auto &condition) {
        const auto *match = std::get_if<store_version_condition_t> (&condition);
        return match && match->key.value == raw.value && match->expected.value == version.value;
    }));
    ASSERT_EQ (batch.mutations.size (), 2u);
    const auto *first = std::get_if<store_put_t> (&batch.mutations.front ());
    const auto *second = std::get_if<store_put_t> (&batch.mutations.back ());
    ASSERT_NE (first, nullptr);
    ASSERT_NE (second, nullptr);
    const auto pending = nlohmann::json::parse (first->bytes);
    EXPECT_TRUE (pending.at ("isolatedAtStoreMs").is_null ());
    const auto &stamp = store.writes.back ();
    ASSERT_EQ (stamp.conditions.size (), 1u);
    EXPECT_EQ (std::get<store_version_condition_t> (stamp.conditions.front ()).key.value,
               first->key.value);
    ASSERT_EQ (stamp.mutations.size (), 1u);
    const auto confirmed =
      nlohmann::json::parse (std::get<store_put_t> (stamp.mutations.front ()).bytes);
    EXPECT_TRUE (confirmed.at ("isolatedAtStoreMs").is_number_integer ());
    EXPECT_EQ (pending.at ("isolationGeneration"), confirmed.at ("isolationGeneration"));
    EXPECT_NE (first->key.value, second->key.value);
    EXPECT_TRUE (std::ranges::any_of (batch.conditions, [&] (const auto &condition) {
        const auto *absent = std::get_if<store_missing_condition_t> (&condition);
        return absent
               && (absent->key.value == first->key.value || absent->key.value == second->key.value);
    }));
}

TEST (DiscardedAuthorityStore, RevisionRaceRescansBeforeAckAndIncompleteScanCannotRenew)
{
    observed_store_t store;
    provider_location_repository_t repository (store);
    const auto claim = repository.claim_owner_lease ("host", 1h).result ().value ();
    const auto token = std::get<owner_lease_claimed_t> (claim).token;
    auto access = std::make_shared<location_repository_t::access_t> ();
    std::set<std::string> discarded;
    access->isolate = [&] (isolated_authorities_t ids,
                           isolation_attempt_t) -> task_t<std::set<std::string>> {
        discarded = *ids;
        co_return std::set<std::string>{};
    };
    repository.configure_access (access);
    const auto break_row = [&] (std::string id) -> task_t<void> {
        const store_key_t raw{std::string ("authority") + '\0' + "actor" + '\0' + id};
        store_write_request_t seed;
        seed.mutations.push_back (store_put_t{raw, {std::byte{'{'}}, std::nullopt});
        (void) co_await store.inner.write (std::move (seed));
        const auto failed =
          co_await await_result (repository.read_authority (actor_authority_key (id)));
        EXPECT_FALSE (failed);
        EXPECT_EQ (failed.error_kind (), framework_error_kind_t::data_lost);
    };
    store.before_write = [&] { return break_row ("first"); };
    const auto renewed = repository.renew_owner_lease (token, 1h).result ().value ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (renewed));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_EQ (discarded, std::set<std::string>{actor_authority_key ("first").value});
    ASSERT_TRUE (break_row ("second").result ());
    const store_key_t lease{std::string ("owner-lease") + '\0' + "host"};
    const auto before = std::get<store_found_t> (store.inner.read (lease).result ().value ());
    store.expire_scan = true;
    EXPECT_FALSE (repository.renew_owner_lease (token, 1h).result ());
    const auto after = std::get<store_found_t> (store.inner.read (lease).result ().value ());
    EXPECT_EQ (after.value.version.value, before.value.version.value);
    EXPECT_EQ (after.value.expires_at, before.value.expires_at);
    store.expire_scan = false;
    ASSERT_TRUE (repository.renew_owner_lease (token, 1h).result ());
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_EQ (discarded.size (), 2u);
}

// Location runtime §3.5, step 3: an unfinished cleanup puts off its own acknowledgment only.
TEST (DiscardedAuthorityStore, UnfinishedCleanupPutsOffOnlyItsAcknowledgment)
{
    observed_store_t store;
    provider_location_repository_t repository (store);
    const auto token =
      std::get<owner_lease_claimed_t> (repository.claim_owner_lease ("host", 1h).result ().value ())
        .token;
    seed_isolation_markers (store.inner, 2, "actor-", nullptr);
    std::set<std::string> unfinished{actor_authority_key ("actor-0").value};
    bool admission_closes = false;
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->isolate = [&] (isolated_authorities_t,
                           isolation_attempt_t) -> task_t<std::set<std::string>> {
        if (!admission_closes)
            throw framework_exception_t (framework_error_kind_t::unavailable, "admission is open");
        co_return unfinished;
    };
    repository.configure_access (access);
    const auto acknowledged = [&] (const std::string &id) {
        const auto suffix = std::string (1, '\0') + "actor" + '\0' + id + '\0';
        const auto scan =
          store.inner.scan ({"authority-isolation-ack" + suffix, {}, 10}).result ().value ();
        return !std::get<store_scan_page_t> (scan).items.empty ();
    };
    const store_key_t lease{std::string ("owner-lease") + '\0' + "host"};
    const auto version = [&] {
        return std::get<store_found_t> (store.inner.read (lease).result ().value ())
          .value.version.value;
    };

    const auto claimed = version ();
    EXPECT_FALSE (repository.renew_owner_lease (token, 1h).result ());
    EXPECT_EQ (version (), claimed) << "an open admission must stop the renewal";

    admission_closes = true;
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      repository.renew_owner_lease (token, 1h).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_NE (version (), claimed);
    EXPECT_FALSE (acknowledged ("actor-0"));
    EXPECT_TRUE (acknowledged ("actor-1"));

    unfinished.clear ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      repository.renew_owner_lease (token, 1h).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_TRUE (acknowledged ("actor-0"));
}

TEST (DiscardedAuthorityStore, RevisionRaceAfterPartialAckRescansBeforeRenewal)
{
    observed_store_t store;
    provider_location_repository_t repository (store);
    constexpr std::size_t initial_markers = 2049;
    const auto token =
      std::get<owner_lease_claimed_t> (repository.claim_owner_lease ("host", 1h).result ().value ())
        .token;

    seed_isolation_markers (store.inner, initial_markers, "batch-", nullptr);

    bool injected = false;
    bool renewal_after_rescan = false;
    std::size_t committed_ack_mutations = 0;
    std::size_t scans_before_injection = 0;
    store.after_write = [&] (const store_write_request_t &request,
                             const store_write_result_t &result) -> task_t<void> {
        const bool applied = std::holds_alternative<store_write_applied_t> (result);
        const auto ack_mutations =
          std::ranges::count_if (request.mutations, [] (const auto &mutation) {
              const auto *put = std::get_if<store_put_t> (&mutation);
              return put && put->key.value.starts_with ("authority-isolation-ack");
          });
        const bool renewal = std::ranges::any_of (request.mutations, [] (const auto &mutation) {
            const auto *put = std::get_if<store_put_t> (&mutation);
            return put && put->key.value.starts_with (std::string_view ("owner-lease\0", 12));
        });
        if (applied)
            committed_ack_mutations += static_cast<std::size_t> (ack_mutations);
        if (applied && renewal)
            renewal_after_rescan = injected && store.scan_prefixes.size () > scans_before_injection;
        if (injected || !applied || ack_mutations == 0)
            co_return;

        injected = true;
        scans_before_injection = store.scan_prefixes.size ();
        const store_key_t raw{std::string ("authority") + '\0' + "actor" + '\0' + "during-batch"};
        store_write_request_t broken;
        broken.mutations.emplace_back (store_put_t{raw, {std::byte{'{'}}, std::nullopt});
        (void) co_await store.inner.write (std::move (broken));
        const auto read =
          co_await await_result (repository.read_authority (actor_authority_key ("during-batch")));
        EXPECT_FALSE (read);
        EXPECT_EQ (read.error_kind (), framework_error_kind_t::data_lost);
        co_return;
    };

    const auto renewed = repository.renew_owner_lease (token, 1h).result ().value ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (renewed));
    ASSERT_TRUE (injected);
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_GT (store.scan_prefixes.size (), scans_before_injection);
    EXPECT_TRUE (renewal_after_rescan);
    EXPECT_EQ (committed_ack_mutations, initial_markers + 1);

    std::size_t ack_count = 0;
    store_scan_request_t ack_scan{"authority-isolation-ack" + std::string (1, '\0') + "actor"
                                    + std::string (1, '\0'),
                                  {},
                                  1000};
    do {
        const auto page = store.inner.scan (ack_scan).result ().value ();
        ASSERT_TRUE (std::holds_alternative<store_scan_page_t> (page));
        const auto &result = std::get<store_scan_page_t> (page);
        ack_count += result.items.size ();
        ack_scan.cursor = result.next_cursor;
    } while (ack_scan.cursor);
    EXPECT_EQ (ack_count, initial_markers + 1);
}

TEST (DiscardedAuthorityStore, DestructionCancelsWaitWithoutResumingReleasedFrame)
{
    delayed_isolation_cleanup_store_t store;
    auto repository = std::make_unique<provider_location_repository_t> (store);
    const auto token = std::get<owner_lease_claimed_t> (
                         repository->claim_owner_lease ("host", 1h).result ().value ())
                         .token;
    const store_key_t raw{std::string ("authority") + '\0' + "actor" + '\0' + "late-read"};
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      store.inner.write ({{}, {store_put_t{raw, {std::byte{'{'}}, std::nullopt}}})
        .result ()
        .value ()))
      << "broken authority fixture must commit";
    const auto broken = repository->read_authority (actor_authority_key ("late-read")).result ();
    ASSERT_FALSE (broken);
    EXPECT_EQ (broken.error_kind (), framework_error_kind_t::data_lost);
    const store_key_t marker{std::string ("authority-isolation") + '\0' + "actor" + '\0'
                             + "late-read"};
    auto marker_record = nlohmann::ordered_json::parse (
      std::get<store_found_t> (store.inner.read (marker).result ().value ()).value.bytes);
    marker_record["isolatedAtStoreMs"] = nullptr;
    const auto marker_bytes = marker_record.dump ();
    const auto marker_payload = std::as_bytes (std::span (marker_bytes));
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
      store.inner
        .write ({{}, {store_put_t{marker, {marker_payload.begin (), marker_payload.end ()}, {}}}})
        .result ()
        .value ()))
      << "isolation marker fixture must remain undated";
    store.delay_next_cleanup_read ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      repository->renew_owner_lease (token, 1h).result ().value ()))
      << "lease renewal must complete before cleanup starts";
    ASSERT_TRUE (store.wait_for_cleanup_read (auto_connect_wait));

    auto destruction = std::async (std::launch::async, [&] { repository.reset (); });
    const bool returned_before_provider_completion =
      destruction.wait_for (auto_connect_wait) == std::future_status::ready;
    if (!returned_before_provider_completion)
        store.complete_cleanup_read ();
    destruction.wait ();
    destruction.get ();
    EXPECT_TRUE (returned_before_provider_completion)
      << "cleanup must stop waiting when the repository is destroyed";
    if (returned_before_provider_completion) {
        ASSERT_TRUE (store.complete_cleanup_read ());
        EXPECT_EQ (store.cleanup_read_resumptions.load (), 0u);
    }
}

TEST (DiscardedAuthorityStore, RenewalAcknowledgmentsStayWithinProviderBatchLimit)
{
    for (const auto marker_count : {2045u, 2046u, 2047u, 2048u, 2049u}) {
        SCOPED_TRACE (marker_count);
        observed_store_t store;
        provider_location_repository_t repository (store);
        const auto token = std::get<owner_lease_claimed_t> (
                             repository.claim_owner_lease ("host", 1h).result ().value ())
                             .token;
        const store_key_t revision_key{"authority-isolation-revision"};
        const std::string revision = R"({"recordVersion":1,"revision":"1"})";
        const auto revision_bytes = std::as_bytes (std::span (revision));
        ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (
          store.inner
            .write (
              {{store_missing_condition_t{revision_key}},
               {store_put_t{
                 revision_key, {revision_bytes.begin (), revision_bytes.end ()}, std::nullopt}}})
            .result ()
            .value ()));
        seed_isolation_markers (store.inner, marker_count, "", 2000000000000LL);

        // Joining the Store and claiming the lease came before the markers. Only the renewal counts.
        store.writes.clear ();
        const auto renewed = repository.renew_owner_lease (token, 1h).result ().value ();
        ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (renewed));
        provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
        const auto &renewal = store.writes.back ();
        const auto has_revision_fence = [] (const auto &request, const auto &key) {
            return std::ranges::any_of (request.conditions, [&] (const auto &condition) {
                const auto *version = std::get_if<store_version_condition_t> (&condition);
                return version && version->key.value == key.value;
            });
        };
        const auto renewal_mutations =
          std::ranges::count_if (renewal.mutations, [] (const auto &mutation) {
              const auto *put = std::get_if<store_put_t> (&mutation);
              return put && put->key.value.starts_with (std::string_view ("owner-lease\0", 12));
          });
        EXPECT_EQ (renewal_mutations, 1);
        EXPECT_TRUE (has_revision_fence (renewal, revision_key));
        for (auto iterator = store.writes.begin (); iterator != store.writes.end (); ++iterator)
            EXPECT_TRUE (has_revision_fence (*iterator, revision_key));
        if (marker_count <= 2046) {
            EXPECT_EQ (renewal.mutations.size (), marker_count + 1);
        } else {
            EXPECT_EQ (renewal.mutations.size (), 1u);
            EXPECT_GT (store.writes.size (), 1u);
            for (auto iterator = store.writes.begin (); iterator != store.writes.end () - 1;
                 ++iterator)
                EXPECT_LE (iterator->mutations.size (), 2047u);
        }

        store.writes.clear ();
        const auto repeated = repository.renew_owner_lease (token, 1h).result ().value ();
        ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (repeated));
        provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
        ASSERT_EQ (store.writes.size (), 1u);
        EXPECT_EQ (store.writes.front ().mutations.size (), 1u);
        EXPECT_TRUE (has_revision_fence (store.writes.front (), revision_key));
    }
}

TEST (DiscardedAuthorityStore, CleanupStoreDelayDoesNotDelayLeaseRenewal)
{
    delayed_isolation_cleanup_store_t store;
    provider_location_repository_t repository (store);
    location_reclaim_test_access_t clock;
    clock.bind (repository);
    clock.bind (store.inner);
    const auto token =
      std::get<owner_lease_claimed_t> (repository.claim_owner_lease ("host", 1h).result ().value ())
        .token;
    // The second lease never acknowledges, so the cleanup waits after it is first seen expired.
    (void) std::get<owner_lease_claimed_t> (
      repository.claim_owner_lease ("other", 1min).result ().value ())
      .token;
    const store_key_t revision_key{"authority-isolation-revision"};
    const store_key_t raw{std::string ("authority") + '\0' + "actor" + '\0' + "damaged"};
    const auto put = [&] (const store_key_t &key, const std::string &value) {
        const auto bytes = std::as_bytes (std::span (value));
        return store.inner.write ({{}, {store_put_t{key, {bytes.begin (), bytes.end ()}, {}}}})
          .result ();
    };
    ASSERT_TRUE (put (revision_key, R"({"recordVersion":1,"revision":"1"})"));
    ASSERT_TRUE (put (raw, "{"));
    const auto version =
      std::get<store_found_t> (store.inner.read (raw).result ().value ()).value.version.value;
    const store_key_t marker{std::string ("authority-isolation") + '\0' + "actor" + '\0'
                             + "damaged"};
    const nlohmann::ordered_json record{{"recordVersion", 1},
                                        {"kind", "actor"},
                                        {"id", "damaged"},
                                        {"isolationGeneration", "00112233445566778899aabbccddeeff"},
                                        {"brokenRawVersion", version},
                                        {"isolatedAtStoreMs", 0}};
    ASSERT_TRUE (put (marker, record.dump ()));

    store.block_owner_lease_scan = true;
    const auto result = repository.renew_owner_lease (token, 1h).result ().value ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (result));
    const bool cleanup_started = store.wait_for_owner_scan (5s);
    if (cleanup_started)
        store.release_owner_scan ();
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_TRUE (cleanup_started);
    // The held scan answers with its old page from now on; the next cleanups need a new one.
    store.block_owner_lease_scan = false;

    clock.advance (1min);
    ASSERT_TRUE (repository.renew_owner_lease (token, 1h).result ());
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_TRUE (
      std::holds_alternative<store_found_t> (store.inner.read (marker).result ().value ()));
    clock.advance (location_reclaim_test_access_t::default_wait);
    store.fail_owner_lease_scan = true;
    const auto scans_before_failure = store.owner_lease_scan_count;
    const auto after_cleanup_failure = repository.renew_owner_lease (token, 1h).result ().value ();
    EXPECT_TRUE (std::holds_alternative<owner_lease_renewed_t> (after_cleanup_failure));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_TRUE (
      std::holds_alternative<store_found_t> (store.inner.read (marker).result ().value ()));
    EXPECT_EQ (store.owner_lease_scan_count, scans_before_failure + 1);

    store.fail_owner_lease_scan = false;
    const auto retry = repository.renew_owner_lease (token, 1h).result ().value ();
    EXPECT_TRUE (std::holds_alternative<owner_lease_renewed_t> (retry));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (store.inner.read (marker).result ().value ()));
}

class IsolatedRecordRemoval : public ::testing::Test
{
  protected:
    static constexpr auto unacknowledged_ttl = 10min;
    static constexpr auto wait = location_reclaim_test_access_t::default_wait;

    observed_store_t store;
    provider_location_repository_t repository{store};
    location_reclaim_test_access_t clock;
    location_owner_token_t local;
    location_owner_token_t other;
    const std::string suffix = std::string (1, '\0') + "actor" + '\0' + "stale";
    const store_key_t authority{"authority" + suffix};
    const store_key_t marker{"authority-isolation" + suffix};

    void SetUp () override
    {
        clock.bind (repository);
        clock.bind (store.inner);
        local = claim ("local", 10h);
        // This host claims before the marker and never acknowledges it.
        other = claim ("other", unacknowledged_ttl);
        put (authority, "{");
        ASSERT_FALSE (repository.read_authority (actor_authority_key ("stale")).result ());
    }

    location_owner_token_t claim (const std::string &id, std::chrono::milliseconds ttl)
    {
        return std::get<owner_lease_claimed_t> (
                 repository.claim_owner_lease (id, ttl).result ().value ())
          .token;
    }

    void put (const store_key_t &key,
              std::string value,
              std::optional<std::chrono::milliseconds> retention = std::nullopt)
    {
        const auto bytes = std::as_bytes (std::span (value));
        ASSERT_TRUE (
          store.inner.write ({{}, {store_put_t{key, {bytes.begin (), bytes.end ()}, retention}}})
            .result ());
    }

    bool found (const store_key_t &key)
    {
        return std::holds_alternative<store_found_t> (store.inner.read (key).result ().value ());
    }

    void heartbeat (provider_location_repository_t &host)
    {
        ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
          host.renew_owner_lease (local, 10h).result ().value ()));
        provider_location_repository_test_access_t::wait_isolation_cleanup (host);
    }

    void expect_retained (provider_location_repository_t &host)
    {
        heartbeat (host);
        EXPECT_TRUE (found (authority));
        EXPECT_TRUE (found (marker));
    }

    void expect_removed (provider_location_repository_t &host)
    {
        heartbeat (host);
        EXPECT_FALSE (found (authority));
        EXPECT_FALSE (found (marker));
    }

    // This heartbeat is the first to see an unacknowledged lease ended, however late it is.
    void expect_removed_after_wait ()
    {
        expect_retained (repository);
        clock.advance (wait - 1ms);
        expect_retained (repository);
        clock.advance (1ms);
        expect_removed (repository);
    }

    // A lease that was live at the isolation renews or expires within this time.
    static std::chrono::milliseconds isolation_age ()
    {
        return zlink::framework::detail::default_owner_lease_renew_interval ()
               + zlink::framework::detail::default_owner_lease_ttl ();
    }
};

// Location runtime §3.5, step 4 and §6.1: the wait starts when this host first sees the lease ended.
TEST_F (IsolatedRecordRemoval, WaitsOnTheStoreClockFromTheFirstEndedObservation)
{
    expect_retained (repository);
    ASSERT_TRUE (repository.release_owner_lease (other).result ());
    clock.advance (unacknowledged_ttl + wait);
    expect_retained (repository);
    clock.advance_monotonic (wait);
    expect_retained (repository);
    clock.advance_store (wait - 1ms);
    expect_retained (repository);
    clock.advance_store (1ms);
    expect_removed (repository);
}

TEST_F (IsolatedRecordRemoval, WaitsOnTheMonotonicClockFromTheFirstEndedObservation)
{
    expect_retained (repository);
    clock.advance (unacknowledged_ttl + wait);
    expect_retained (repository);
    clock.advance_store (wait);
    expect_retained (repository);
    clock.advance_monotonic (wait - 1ms);
    expect_retained (repository);
    clock.advance_monotonic (1ms);
    expect_removed (repository);
}

TEST_F (IsolatedRecordRemoval, SharesTheEndedObservationOfTheOwnerToken)
{
    expect_retained (repository);
    ASSERT_TRUE (repository.release_owner_lease (other).result ());
    // Another record of this owner was read first.
    const auto read = store.inner.read (marker).result ().value ();
    EXPECT_FALSE (location_reclaim_test_access_t::observe (
      repository, other, std::get<store_found_t> (read).value.store_now));
    clock.advance (std::max<std::chrono::milliseconds> (wait, isolation_age ()));
    expect_removed (repository);
}

TEST_F (IsolatedRecordRemoval, LeaseThatAcknowledgedLaterNeedsNoWait)
{
    expect_retained (repository);
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      repository.renew_owner_lease (other, unacknowledged_ttl).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    ASSERT_TRUE (repository.release_owner_lease (other).result ());
    clock.advance_store (isolation_age ());
    expect_removed (repository);
}

TEST_F (IsolatedRecordRemoval, RestartedHostDoesNotWaitForALeaseItNeverSaw)
{
    expect_retained (repository);
    clock.advance (unacknowledged_ttl);
    // Only the host that saw the lease alive waits after its expiry.
    expect_retained (repository);
    provider_location_repository_t restarted (store);
    clock.bind (restarted);
    expect_removed (restarted);
}

TEST_F (IsolatedRecordRemoval, NewLiveLeaseWithoutAcknowledgmentAddsItsOwnWait)
{
    expect_retained (repository);
    clock.advance (unacknowledged_ttl + wait);
    const store_key_t unknown{std::string ("owner-lease") + '\0' + "unknown"};
    put (unknown, R"({"recordVersion":1,"ownerId":"unknown","leaseGeneration":"99"})", 1min);
    expect_retained (repository);
    // The wait of the first lease has passed, but the new one is alive.
    clock.advance (wait);
    expect_retained (repository);
    clock.advance (1min);
    expect_removed_after_wait ();
}

TEST_F (IsolatedRecordRemoval, RenewalWithoutAcknowledgmentMovesTheRemoval)
{
    // The other host renews, but its cleanup has not ended.
    provider_location_repository_t unfinished (store);
    clock.bind (unfinished);
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->isolate = [] (isolated_authorities_t ids,
                          isolation_attempt_t) -> task_t<std::set<std::string>> { co_return *ids; };
    unfinished.configure_access (access);

    expect_retained (repository);
    clock.advance (unacknowledged_ttl / 2);
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      unfinished.renew_owner_lease (other, unacknowledged_ttl).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (unfinished);
    expect_retained (repository);
    // The first expiry and its wait have passed, but the renewed lease is alive.
    clock.advance (unacknowledged_ttl / 2 + wait);
    expect_retained (repository);
    clock.advance (unacknowledged_ttl);
    expect_removed_after_wait ();
}

TEST_F (IsolatedRecordRemoval, WaitsForLeasesOlderThanTheIsolationWithoutSeeingThem)
{
    ASSERT_TRUE (repository.release_owner_lease (other).result ());
    expect_retained (repository);
    clock.advance_store (isolation_age () - 1ms);
    expect_retained (repository);
    clock.advance_store (1ms);
    expect_removed (repository);
}

TEST_F (IsolatedRecordRemoval, NeedsAReadableIsolationTimeBeforeTheScan)
{
    const auto set_time = [&] (nlohmann::ordered_json value) {
        auto record = nlohmann::ordered_json::parse (
          std::get<store_found_t> (store.inner.read (marker).result ().value ()).value.bytes);
        record["isolatedAtStoreMs"] = std::move (value);
        put (marker, record.dump ());
    };
    set_time (nullptr);
    expect_retained (repository);
    const auto dated = nlohmann::json::parse (
      std::get<store_found_t> (store.inner.read (marker).result ().value ()).value.bytes);
    const auto isolated_at = dated.at ("isolatedAtStoreMs").get<std::int64_t> ();
    set_time (isolated_at + 1);
    expect_retained (repository);
    clock.advance (unacknowledged_ttl);
    expect_retained (repository);
    clock.advance (wait - 1ms);
    expect_retained (repository);
    clock.advance (1ms);
    set_time ("not-an-integer");
    expect_retained (repository);
    set_time (isolated_at + 1);
    expect_removed (repository);
}

class ProviderIsolation : public DiscardedAuthority
{
  protected:
    const store_key_t raw{std::string ("authority") + '\0' + "actor" + '\0' + "actor"};
    const store_key_t marker{std::string ("authority-isolation") + '\0' + "actor" + '\0' + "actor"};
    const authority_key_t key = actor_authority_key ("actor");

    store_value_t value (const store_key_t &id)
    {
        return std::get<store_found_t> (opaque.inner.read (id).result ().value ()).value;
    }

    void put (const store_key_t &id, const nlohmann::ordered_json &record)
    {
        const auto text = record.dump ();
        const auto bytes = std::as_bytes (std::span (text));
        ASSERT_TRUE (
          opaque.inner.write ({{}, {store_put_t{id, {bytes.begin (), bytes.end ()}, {}}}})
            .result ());
    }

    void expect_isolated ()
    {
        const auto result = provider.read_authority (key).result ();
        ASSERT_FALSE (result);
        EXPECT_EQ (result.error_kind (), framework_error_kind_t::data_lost);
    }

    void damage_payload (std::string payload = "WkxBVQ==")
    {
        auto damaged = nlohmann::ordered_json::parse (value (raw).bytes);
        damaged["payload"] = std::move (payload);
        put (raw, damaged);
        expect_isolated ();
        auto record = nlohmann::ordered_json::parse (value (marker).bytes);
        record["isolatedAtStoreMs"] = 0;
        put (marker, record);
    }
};

TEST_P (ProviderIsolation, ReleasesActiveAllocationAndPreservesIssuedGenerations)
{
    const auto before = create ("actor");
    damage_payload ();
    ASSERT_TRUE (provider.renew_owner_lease (owner, 1h).result ());
    provider_location_repository_test_access_t::wait_isolation_cleanup (provider);
    ASSERT_TRUE (
      std::holds_alternative<store_missing_t> (opaque.inner.read (raw).result ().value ()));
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (opaque.inner.read (marker).result ().value ()));
    const auto after = create ("actor");
    EXPECT_EQ (after.object_generation, before.object_generation + 1);
    EXPECT_EQ (after.authority_owner_generation, before.authority_owner_generation + 1);
    const auto nodes = provider.list_mesh_nodes_core (descriptor.mesh_name).result ().value ();
    ASSERT_EQ (nodes.items.size (), 1u);
    EXPECT_EQ (nodes.items.front ().capacity.actors.active, 1u);
}

TEST_P (ProviderIsolation, ChecksumOnlyDamageAllowsRenewalAndReleasesActiveAllocation)
{
    auto payload = create ("actor").payload;
    ASSERT_GT (payload.size (), 4u);
    ASSERT_EQ (std::string_view (reinterpret_cast<const char *> (payload.data ()), 4), "ZLAU");
    payload.back () ^= std::byte{1};
    damage_payload (base64_encode (payload));
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (
      provider.renew_owner_lease (owner, 1h).result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (provider);
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (opaque.inner.read (raw).result ().value ()));
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (opaque.inner.read (marker).result ().value ()));
    const auto nodes = provider.list_mesh_nodes_core (descriptor.mesh_name).result ().value ();
    ASSERT_EQ (nodes.items.size (), 1u);
    EXPECT_EQ (nodes.items.front ().capacity.actors.active, 0u);
}

TEST_P (ProviderIsolation, InconsistentAllocationCannotDebitAnotherActor)
{
    (void) create ("actor");
    (void) create ("other");
    auto damaged = nlohmann::ordered_json::parse (value (raw).bytes);
    damaged.at ("allocation").at ("capacity").at ("actors") = 2;
    put (raw, damaged);
    damage_payload ();
    const auto version = value (raw).version;
    ASSERT_TRUE (provider.renew_owner_lease (owner, 1h).result ());
    provider_location_repository_test_access_t::wait_isolation_cleanup (provider);
    EXPECT_EQ (value (raw).version.value, version.value);
    EXPECT_TRUE (
      std::holds_alternative<store_found_t> (opaque.inner.read (marker).result ().value ()));
    const auto nodes = provider.list_mesh_nodes_core (descriptor.mesh_name).result ().value ();
    ASSERT_EQ (nodes.items.size (), 1u);
    EXPECT_EQ (nodes.items.front ().capacity.actors.active, 2u);
}

TEST_P (ProviderIsolation, ChangedRequestCannotBeRemovedWithDamagedReservation)
{
    auto reservation = request ("actor");
    reservation.creation_request = {std::byte{1}};
    ASSERT_TRUE (std::holds_alternative<object_reserved_t> (
      provider.reserve (reservation).result ().value ()));
    const auto pending = nlohmann::json::parse (value (raw).bytes).at ("pendingCreation");
    const store_key_t index{std::string ("creation-request") + '\0'
                            + pending.at ("reservationId").get<std::string> ()};
    damage_payload ("!");
    put (index, 2);
    const auto request_version = value (index).version;
    ASSERT_TRUE (provider.renew_owner_lease (owner, 1h).result ());
    provider_location_repository_test_access_t::wait_isolation_cleanup (provider);
    EXPECT_EQ (value (index).version.value, request_version.value);
    // Target-owned creation (§7) does not bind a creation-request record to a reservation,
    // so isolation cleanup releases the damaged reservation and marker without touching index.
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (opaque.inner.read (raw).result ().value ()));
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (opaque.inner.read (marker).result ().value ()));
    const auto nodes = provider.list_mesh_nodes_core (descriptor.mesh_name).result ().value ();
    ASSERT_EQ (nodes.items.size (), 1u);
    EXPECT_EQ (nodes.items.front ().capacity.actors.reserved, 0u);
}

TEST_P (ProviderIsolation, ReplacementOrMissingAloneCannotEndIsolation)
{
    (void) create ("actor");
    const auto original = value (raw);
    damage_payload ();
    ASSERT_TRUE (opaque.inner.write ({{}, {store_put_t{raw, original.bytes, {}}}}).result ());
    const auto replacement = value (raw).version;
    expect_isolated ();
    ASSERT_TRUE (provider.renew_owner_lease (owner, 1h).result ());
    provider_location_repository_test_access_t::wait_isolation_cleanup (provider);
    EXPECT_EQ (value (raw).version.value, replacement.value);
    ASSERT_TRUE (opaque.inner.write ({{}, {store_delete_t{raw}}}).result ());
    expect_isolated ();
    const auto reserve = provider.reserve (request ("actor")).result ();
    ASSERT_FALSE (reserve);
    EXPECT_EQ (reserve.error_kind (), framework_error_kind_t::data_lost);
}

INSTANTIATE_TEST_SUITE_P (Opaque, ProviderIsolation, ::testing::Values (true));

TEST_P (DiscardedAuthority, PreserveReplacesOnlyLeaseToken)
{
    const auto before = create ("actor");
    const auto key = actor_authority_key ("actor");
    const auto next = replace_owner ();
    const auto result = repository
                          ->compare_exchange_authority (key, before.store_version,
                                                        authority_put_t::preserve (before, next))
                          .result ()
                          .value ();
    ASSERT_TRUE (std::holds_alternative<authority_stored_t> (result));
    const auto after = read (key);
    EXPECT_EQ (after.object_generation, before.object_generation);
    EXPECT_EQ (after.authority_owner_generation, before.authority_owner_generation);
    EXPECT_EQ (after.allocation.capacity_bundle, before.allocation.capacity_bundle);
    EXPECT_EQ (after.owner.lease_generation, next.lease_generation);
    EXPECT_EQ (after.allocation.target.owner.lease_generation, next.lease_generation);
    EXPECT_EQ (decode_direct_actor_authority_payload (after.payload)->owner_lease_generation,
               static_cast<std::uint64_t> (next.lease_generation));
    EXPECT_NE (after.store_version, before.store_version);
    const auto capacity = repository->list_mesh_nodes_core (descriptor.mesh_name)
                            .result ()
                            .value ()
                            .items.front ()
                            .capacity;
    EXPECT_EQ (capacity.actors.active, 1u);
    EXPECT_EQ (capacity.actors.reserved, 0u);
    EXPECT_TRUE (repository->cleanup_discarded (key, before, next).result ().value ());
    const auto released = repository->list_mesh_nodes_core (descriptor.mesh_name)
                            .result ()
                            .value ()
                            .items.front ()
                            .capacity;
    EXPECT_EQ (released.actors.active, 0u);
    owner = next;
    const auto later = create ("actor");
    EXPECT_EQ (later.object_generation, before.object_generation + 1);
    EXPECT_EQ (later.authority_owner_generation, before.authority_owner_generation + 1);
}

TEST_P (DiscardedAuthority, InvalidOldTokenCleanupDoesNotRequireCreationOrDisabledPolicy)
{
    const auto before = create ("actor");
    const auto key = actor_authority_key ("actor");
    const auto next = replace_owner ();
    // §6.1: this process recorded the discard itself, so the release wait does not apply.
    repository->configure_release_wait (35s);
    EXPECT_TRUE (repository->cleanup_discarded (key, before, next).result ().value ());
    EXPECT_TRUE (std::holds_alternative<authority_missing_t> (
      repository->read_authority_core (key).result ().value ()));
    EXPECT_TRUE (repository->cleanup_discarded (key, before, next).result ().value ());
}

TEST_P (DiscardedAuthority, LiveTokenCleanupUsesCurrentVersionAndPreservesOtherActor)
{
    const auto before = create ("actor");
    const auto other = create ("other");
    const auto key = actor_authority_key ("actor");
    ASSERT_TRUE (std::holds_alternative<authority_stored_t> (
      repository
        ->compare_exchange_authority (key, before.store_version, authority_put_t{before.payload})
        .result ()
        .value ()));
    EXPECT_TRUE (repository->cleanup_discarded (key, before, owner).result ().value ());
    EXPECT_EQ (read (actor_authority_key ("other")).store_version, other.store_version);
}

TEST_P (DiscardedAuthority, OtherIncarnationCompletesWithoutDeleting)
{
    const auto before = create ("actor");
    const auto key = actor_authority_key ("actor");
    ASSERT_TRUE (std::holds_alternative<authority_stored_t> (
      repository
        ->compare_exchange_authority (key, before.store_version,
                                      authority_reincarnate_t{before.payload})
        .result ()
        .value ()));
    const auto current = read (key);
    EXPECT_TRUE (repository->cleanup_discarded (key, before, owner).result ().value ());
    EXPECT_EQ (read (key).store_version, current.store_version);
}

TEST_P (DiscardedAuthority, PreserveRejectsStaleOrChangedEvidenceWithoutMutation)
{
    const auto before = create ("actor");
    const auto key = actor_authority_key ("actor");
    const auto next = replace_owner ();
    for (int scenario = 0; scenario != 13; ++scenario) {
        SCOPED_TRACE (scenario);
        auto evidence = before;
        auto replacement = next;
        auto version = before.store_version;
        switch (scenario) {
            case 0:
                version += "stale";
                break;
            case 1:
                ++evidence.object_generation;
                break;
            case 2:
                ++evidence.authority_owner_generation;
                break;
            case 3:
                ++evidence.allocation.target.node_lifecycle_generation;
                break;
            case 4:
                ++evidence.allocation.capacity_bundle.actor_slots;
                break;
            case 5:
                evidence.owner.owner_id = "another-owner";
                break;
            case 6:
                evidence.allocation.state = placement_allocation_state_t::reserved;
                break;
            case 7:
                evidence.allocation.stable_type = "other";
                break;
            case 8:
                evidence.payload.push_back (std::byte{1});
                break;
            case 9:
                replacement.owner_id = "another-owner";
                break;
            case 10:
                replacement = owner;
                break;
            case 11:
                ++replacement.lease_generation;
                break;
            case 12:
                ++evidence.allocation.target.owner.lease_generation;
                break;
        }
        const auto result = repository
                              ->compare_exchange_authority (
                                key, version, authority_put_t::preserve (evidence, replacement))
                              .result ()
                              .value ();
        EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (result));
        const auto after = read (key);
        EXPECT_EQ (after.store_version, before.store_version);
        EXPECT_EQ (after.payload, before.payload);
    }
}

TEST_P (DiscardedAuthority, PreserveRequiresDifferentGenerationEvenWhenCurrentTokenIsLive)
{
    const auto before = create ("actor");
    const auto result =
      repository
        ->compare_exchange_authority (actor_authority_key ("actor"), before.store_version,
                                      authority_put_t::preserve (before, owner))
        .result ()
        .value ();
    EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (result));
    EXPECT_EQ (read (actor_authority_key ("actor")).store_version, before.store_version);
}

TEST_P (DiscardedAuthority, ReservedAuthorityRejectsPreserveAndReleasesEndedOwner)
{
    const auto r = request ("reserved");
    const auto reserved = std::get<object_reserved_t> (repository->reserve (r).result ().value ());
    const auto key = actor_authority_key ("reserved");
    const auto before = read (key);
    const auto next = replace_owner ();
    const auto result = repository
                          ->compare_exchange_authority (key, before.store_version,
                                                        authority_put_t::preserve (before, next))
                          .result ()
                          .value ();
    EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (result));
    EXPECT_TRUE (repository->cleanup_discarded (key, before, next).result ().value ());
    const auto after = repository->read_authority (key).result ().value ();
    EXPECT_TRUE (std::holds_alternative<authority_missing_t> (after));
}

TEST_P (DiscardedAuthority, SpotCleanupRequiresEveryMemberToBeRemoved)
{
    const auto spot = create ("room", nullptr, true);
    const auto actor = create ("actor", &spot);
    const auto other = create ("other", &spot);
    const auto key = spot_authority_key ("room");
    EXPECT_FALSE (repository->cleanup_discarded (key, spot, owner).result ().value ());
    EXPECT_TRUE (repository->cleanup_discarded (actor_authority_key ("actor"), actor, owner)
                   .result ()
                   .value ());
    EXPECT_EQ (read (actor_authority_key ("other")).store_version, other.store_version);
    EXPECT_FALSE (repository->cleanup_discarded (key, spot, owner).result ().value ());
    EXPECT_TRUE (repository->cleanup_discarded (actor_authority_key ("other"), other, owner)
                   .result ()
                   .value ());
    EXPECT_TRUE (repository->cleanup_discarded (key, spot, owner).result ().value ());
}

TEST_P (DiscardedAuthority, StaleCleanupKeepsOtherActorAndGenerationCapacity)
{
    const auto other = create ("other");
    const auto before = create ("actor");
    const auto next = replace_owner ();
    const auto writes = opaque.writes.size ();
    EXPECT_TRUE (repository->cleanup_discarded (actor_authority_key ("actor"), before, next)
                   .result ()
                   .value ());
    EXPECT_EQ (read (actor_authority_key ("other")).store_version, other.store_version);
    if (GetParam ()) {
        for (auto i = writes; i < opaque.writes.size (); ++i)
            for (const auto &mutation : opaque.writes[i].mutations)
                if (const auto *deleted = std::get_if<store_delete_t> (&mutation))
                    EXPECT_EQ (deleted->key.value,
                               std::string ("authority") + '\0' + "actor" + '\0' + "actor");
    }
    owner = next;
    const auto after = create ("actor");
    EXPECT_EQ (after.object_generation, before.object_generation + 1);
    EXPECT_EQ (after.authority_owner_generation, before.authority_owner_generation + 1);
}

TEST_P (DiscardedAuthority, SpotScanFailureOrExpiryNeverMeansZeroRows)
{
    if (!GetParam ())
        return; // The lane owns a complete in-memory membership snapshot.
    const auto spot = create ("room", nullptr, true);
    create ("unrelated");
    create ("unrelated-next-page");
    const auto key = spot_authority_key ("room");
    opaque.fail_scan = true;
    const auto failed = repository->cleanup_discarded (key, spot, owner).result ();
    EXPECT_FALSE (failed.has_value ());
    opaque.fail_scan = false;
    opaque.expire_scan = true;
    EXPECT_FALSE (repository->cleanup_discarded (key, spot, owner).result ().value ());
    EXPECT_EQ (read (key).store_version, spot.store_version);
    opaque.expire_scan = false;
    EXPECT_TRUE (repository->cleanup_discarded (key, spot, owner).result ().value ());
}

TEST_P (DiscardedAuthority, SpotMembershipSnapshotReadsOnlyActorAuthorities)
{
    if (!GetParam ())
        return; // The lane owns a complete in-memory membership snapshot.
    const auto spot = create ("room", nullptr, true);
    for (const auto *unrelated : {"spot-a", "spot-b", "spot-c"})
        create (unrelated, nullptr, true);
    create ("actor-a");
    create ("actor-b");
    opaque.scan_prefixes.clear ();
    opaque.scanned_items = 0;
    EXPECT_TRUE (
      repository->cleanup_discarded (spot_authority_key ("room"), spot, owner).result ().value ());
    ASSERT_FALSE (opaque.scan_prefixes.empty ());
    for (const auto &prefix : opaque.scan_prefixes)
        EXPECT_EQ (prefix, std::string ("authority") + '\0' + "actor" + '\0');
    EXPECT_EQ (opaque.scanned_items, 2U);
}

TEST_P (DiscardedAuthority, DeleteRetriesUnrelatedDescriptorRepublish)
{
    if (!GetParam ())
        return;
    const auto before = create ("actor");
    const auto writes_before = opaque.writes.size ();
    opaque.before_write = [&] () -> task_t<void> {
        ++descriptor.descriptor_revision;
        EXPECT_EQ (
          (co_await repository->update_mesh_node (descriptor, location_write_intent_t::renew))
            .status,
          location_write_status_t::stored);
    };
    EXPECT_TRUE (repository->cleanup_discarded (actor_authority_key ("actor"), before, owner)
                   .result ()
                   .value ());
    EXPECT_FALSE (static_cast<bool> (opaque.before_write));
    std::size_t deletes = 0;
    for (auto i = writes_before; i < opaque.writes.size (); ++i)
        for (const auto &mutation : opaque.writes[i].mutations)
            if (const auto *deleted = std::get_if<store_delete_t> (&mutation);
                deleted
                && deleted->key.value
                     == std::string ("authority") + '\0' + "actor" + '\0' + "actor")
                ++deletes;
    EXPECT_EQ (deletes, 2u);
}

TEST_P (DiscardedAuthority, PreserveDoesNotWaitForDescriptorLeaseRepublish)
{
    const auto before = create ("actor");
    ASSERT_TRUE (std::holds_alternative<owner_lease_released_t> (
      repository->release_owner_lease (owner).result ().value ()));
    const auto next = std::get<owner_lease_claimed_t> (
                        repository->claim_owner_lease (owner.owner_id, 1h).result ().value ())
                        .token;
    const auto result =
      repository
        ->compare_exchange_authority (actor_authority_key ("actor"), before.store_version,
                                      authority_put_t::preserve (before, next))
        .result ()
        .value ();
    ASSERT_TRUE (std::holds_alternative<authority_stored_t> (result));
    EXPECT_EQ (read (actor_authority_key ("actor")).owner.lease_generation, next.lease_generation);
    EXPECT_TRUE (repository->cleanup_discarded (actor_authority_key ("actor"), before, next)
                   .result ()
                   .value ());
}

TEST_P (DiscardedAuthority, PreserveRejectsChangedDescriptorLifecycleOrOwner)
{
    const auto before = create ("actor");
    const auto next = replace_owner ();
    ASSERT_EQ (repository->remove_mesh_node ({descriptor.mesh_name, descriptor.rid}, next)
                 .result ()
                 .value (),
               location_write_status_t::stored);
    ++descriptor.lifecycle_generation;
    ++descriptor.descriptor_revision;
    publish ();
    const auto result =
      repository
        ->compare_exchange_authority (actor_authority_key ("actor"), before.store_version,
                                      authority_put_t::preserve (before, next))
        .result ()
        .value ();
    EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (result));
    EXPECT_EQ (read (actor_authority_key ("actor")).store_version, before.store_version);
}

// Location runtime §6.1: a creation shares the wait that the cleanup observed, and the relocation
// policy (Recreate in this fixture) does not decide the release.
TEST_P (DiscardedAuthority, CreationReleasesAfterTheCleanupObservation)
{
    const auto before = create ("actor");
    const auto next = replace_owner ();
    const auto key = actor_authority_key ("actor");
    auto r = request ("actor");
    ASSERT_EQ (descriptor.object_capabilities.front ().policy, maintenance_policy_kind_t::recreate);
    EXPECT_TRUE (
      repository->release_ended_reservation (key, before.store_version, {}, r).result ().value ());
    EXPECT_TRUE (std::holds_alternative<authority_missing_t> (
      repository->read_authority (key).result ().value ()));
}

TEST_P (DiscardedAuthority, StaleSpotCleanupDoesNotReleaseAnyMember)
{
    const auto spot = create ("room", nullptr, true);
    const auto member = create ("actor", &spot);
    const auto next = replace_owner ();
    const auto key = spot_authority_key ("room");
    EXPECT_FALSE (repository->cleanup_discarded (key, spot, next).result ().value ());
    EXPECT_EQ (read (actor_authority_key ("actor")).store_version, member.store_version);
    EXPECT_TRUE (repository->cleanup_discarded (actor_authority_key ("actor"), member, next)
                   .result ()
                   .value ());
    EXPECT_TRUE (repository->cleanup_discarded (key, spot, next).result ().value ());
}

TEST_P (DiscardedAuthority, SpotRetainsRemoteOwnerMembershipUntilThatActorCleanup)
{
    const auto spot = create ("room", nullptr, true);
    const auto local = create ("local", &spot);
    const auto local_owner = owner;
    owner = std::get<owner_lease_claimed_t> (
              repository->claim_owner_lease ("remote-owner", 1h).result ().value ())
              .token;
    descriptor.owner_id = owner.owner_id;
    descriptor.lease_generation = owner.lease_generation;
    descriptor.rid = zlink::routing_id_t::from ("remote-node");
    descriptor.entry_spot_id = "remote-entry";
    descriptor.security_identity = "remote-node";
    publish ();
    const auto remote = create ("remote", &spot);
    ASSERT_TRUE (repository->cleanup_discarded (actor_authority_key ("local"), local, local_owner)
                   .result ()
                   .value ());
    const auto key = spot_authority_key ("room");
    EXPECT_FALSE (repository->cleanup_discarded (key, spot, local_owner).result ().value ());
    EXPECT_EQ (read (actor_authority_key ("remote")).store_version, remote.store_version);
    ASSERT_TRUE (std::holds_alternative<owner_lease_released_t> (
      repository->release_owner_lease (owner).result ().value ()));
    EXPECT_FALSE (repository->cleanup_discarded (key, spot, local_owner).result ().value ());
    EXPECT_EQ (read (actor_authority_key ("remote")).store_version, remote.store_version);
    EXPECT_TRUE (repository->cleanup_discarded (actor_authority_key ("remote"), remote, owner)
                   .result ()
                   .value ());
    EXPECT_TRUE (repository->cleanup_discarded (key, spot, local_owner).result ().value ());
}

TEST_P (DiscardedAuthority, CleanupWinsAgainstPreserveAtTheSameVersion)
{
    const auto before = create ("actor");
    const auto key = actor_authority_key ("actor");
    const auto next = replace_owner ();
    ASSERT_TRUE (repository->cleanup_discarded (key, before, next).result ().value ());
    EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (
      repository
        ->compare_exchange_authority (key, before.store_version,
                                      authority_put_t::preserve (before, next))
        .result ()
        .value ()));
    EXPECT_TRUE (std::holds_alternative<authority_missing_t> (
      repository->read_authority_core (key).result ().value ()));
}

TEST_P (DiscardedAuthority, StaleCleanupDoesNotDeletePreserveWinner)
{
    if (!GetParam ())
        return;
    const auto before = create ("actor");
    const auto key = actor_authority_key ("actor");
    const auto next = replace_owner ();
    opaque.before_write = [&] () -> task_t<void> {
        const auto result = co_await repository->compare_exchange_authority (
          key, before.store_version, authority_put_t::preserve (before, next));
        EXPECT_TRUE (std::holds_alternative<authority_stored_t> (result));
    };
    EXPECT_FALSE (repository->cleanup_discarded (key, before, next).result ().value ());
    EXPECT_EQ (read (key).owner.lease_generation, next.lease_generation);
    EXPECT_TRUE (repository->cleanup_discarded (key, before, next).result ().value ());
}

TEST_P (DiscardedAuthority, LiveCleanupUsesObservedDescriptorIncludingMissingOrNewLifecycle)
{
    const auto before = create ("actor");
    ASSERT_EQ (repository->remove_mesh_node ({descriptor.mesh_name, descriptor.rid}, owner)
                 .result ()
                 .value (),
               location_write_status_t::stored);
    ++descriptor.lifecycle_generation;
    ++descriptor.descriptor_revision;
    publish ();
    EXPECT_TRUE (repository->cleanup_discarded (actor_authority_key ("actor"), before, owner)
                   .result ()
                   .value ());
    ASSERT_EQ (repository->remove_mesh_node ({descriptor.mesh_name, descriptor.rid}, owner)
                 .result ()
                 .value (),
               location_write_status_t::stored);
    descriptor.lifecycle_generation = 1;
    ++descriptor.descriptor_revision;
    publish ();
    const auto second = create ("second");
    EXPECT_EQ (repository->remove_mesh_node ({descriptor.mesh_name, descriptor.rid}, owner)
                 .result ()
                 .value (),
               location_write_status_t::stored);
    EXPECT_TRUE (repository->cleanup_discarded (actor_authority_key ("second"), second, owner)
                   .result ()
                   .value ());
}

TEST_P (DiscardedAuthority, UserSpotPreserveMaintainsIncarnationAndCapacity)
{
    const auto before = create ("room", nullptr, true);
    const auto next = replace_owner ();
    const auto key = spot_authority_key ("room");
    ASSERT_TRUE (std::holds_alternative<authority_stored_t> (
      repository
        ->compare_exchange_authority (key, before.store_version,
                                      authority_put_t::preserve (before, next))
        .result ()
        .value ()));
    const auto after = read (key);
    EXPECT_EQ (after.object_generation, before.object_generation);
    EXPECT_EQ (after.authority_owner_generation, before.authority_owner_generation);
    EXPECT_EQ (after.allocation.capacity_bundle, before.allocation.capacity_bundle);
    EXPECT_EQ (decode_direct_user_spot_authority_payload (after.payload)->owner_lease_generation,
               static_cast<std::uint64_t> (next.lease_generation));
    EXPECT_TRUE (repository->cleanup_discarded (key, before, next).result ().value ());
}

TEST_P (DiscardedAuthority, InstanceSpotPreserveMaintainsIncarnationAndCapacity)
{
    auto r = request ("instance", true);
    r.key.kind = placement_object_kind_t::instance_spot;
    r.intent.stable_type = "instance";
    r.capacity_bundle.spot_type =
      spot_type_capacity_delta_t{placement_object_kind_t::instance_spot, "instance", 1};
    r.creating_payload = zlink::framework::test::spot_authority_fixture (r, true);
    const auto reserved = std::get<object_reserved_t> (repository->reserve (r).result ().value ());
    const auto payload = encode_instance_spot_authority_payload (
      {.stable_type = "instance",
       .spot_id = "instance",
       .owner_id = owner.owner_id,
       .owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation),
       .mesh_name = descriptor.mesh_name,
       .node_rid = r.target.node_rid,
       .node_generation = 1});
    const auto before = std::get<object_committed_t> (
                          repository->commit ({r.key, reserved.fence, payload}).result ().value ())
                          .ready;
    const auto next = replace_owner ();
    const auto key = spot_authority_key ("instance");
    ASSERT_TRUE (std::holds_alternative<authority_stored_t> (
      repository
        ->compare_exchange_authority (key, before.store_version,
                                      authority_put_t::preserve (before, next))
        .result ()
        .value ()));
    const auto after = read (key);
    EXPECT_EQ (after.object_generation, before.object_generation);
    EXPECT_EQ (after.authority_owner_generation, before.authority_owner_generation);
    EXPECT_EQ (after.allocation.capacity_bundle, before.allocation.capacity_bundle);
    EXPECT_EQ (decode_instance_spot_authority_payload (after.payload)->owner_lease_generation,
               static_cast<std::uint64_t> (next.lease_generation));
    EXPECT_TRUE (repository->cleanup_discarded (key, before, next).result ().value ());
}

TEST_P (DiscardedAuthority, PreserveRejectsActiveCreatingLifecycle)
{
    const auto before = create ("actor");
    const auto key = actor_authority_key ("actor");
    auto actor = *decode_direct_actor_authority_payload (before.payload);
    actor.state = actor_authority_state_t::creating;
    ASSERT_TRUE (std::holds_alternative<authority_stored_t> (
      repository
        ->compare_exchange_authority (key, before.store_version,
                                      authority_put_t{encode_actor_authority_payload (actor)})
        .result ()
        .value ()));
    const auto creating = read (key);
    const auto next = replace_owner ();
    EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (
      repository
        ->compare_exchange_authority (key, creating.store_version,
                                      authority_put_t::preserve (creating, next))
        .result ()
        .value ()));
    EXPECT_EQ (read (key).store_version, creating.store_version);
}

TEST_P (DiscardedAuthority, CleanupUsesCoreWhenStoreAdmissionIsClosed)
{
    const auto before = create ("actor");
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->admit = [] { return false; };
    repository->configure_access (access);
    EXPECT_TRUE (repository->cleanup_discarded (actor_authority_key ("actor"), before, owner)
                   .result ()
                   .value ());
    EXPECT_TRUE (std::holds_alternative<authority_missing_t> (
      repository->read_authority_core (actor_authority_key ("actor")).result ().value ()));
}

TEST_P (DiscardedAuthority, PreserveRejectsReleasedReplacementToken)
{
    const auto before = create ("actor");
    const auto next = replace_owner ();
    ASSERT_TRUE (std::holds_alternative<owner_lease_released_t> (
      repository->release_owner_lease (next).result ().value ()));
    const auto key = actor_authority_key ("actor");
    EXPECT_TRUE (std::holds_alternative<authority_conflict_t> (
      repository
        ->compare_exchange_authority (key, before.store_version,
                                      authority_put_t::preserve (before, next))
        .result ()
        .value ()));
    EXPECT_EQ (read (key).store_version, before.store_version);
}

TEST (DiscardedAuthorityStore, SupersededOrExpiredScanLeavesAcknowledgmentAndLeaseUnchanged)
{
    class gated_scan_store_t final : public location_store_t
    {
      public:
        task_t<store_read_result_t> read (store_key_t key) override
        {
            return inner.read (std::move (key));
        }

        task_t<store_write_result_t> write (store_write_request_t request) override
        {
            return inner.write (std::move (request));
        }

        task_t<store_scan_result_t> scan (store_scan_request_t request) override
        {
            auto result = co_await inner.scan (request);
            if (pause_next_isolation_scan
                && request.prefix == std::string ("authority-isolation") + '\0') {
                pause_next_isolation_scan = false;
                paused.complete (result_t<void>::success ());
                co_await release.task ();
            }
            co_return result;
        }

        void arm_pause ()
        {
            paused = {};
            release = {};
            pause_next_isolation_scan = true;
        }

        in_memory_location_store_t inner;
        bool pause_next_isolation_scan = false;
        task_completion_source_t<void> paused;
        task_completion_source_t<void> release;
    };

    gated_scan_store_t store;
    provider_location_repository_t repository (store);
    const auto token =
      std::get<owner_lease_claimed_t> (repository.claim_owner_lease ("host", 1h).result ().value ())
        .token;
    seed_isolation_markers (store.inner, 1, "reused-", nullptr);
    const auto target = actor_authority_key ("reused-0").value;
    const store_key_t lease_key{std::string ("owner-lease") + '\0' + "host"};
    const auto lease_version = [&] {
        return std::get<store_found_t> (store.inner.read (lease_key).result ().value ())
          .value.version.value;
    };
    const auto acknowledgments = [&] {
        const auto scan =
          store.inner.scan ({"authority-isolation-ack" + std::string (1, '\0'), {}, 10})
            .result ()
            .value ();
        return std::get<store_scan_page_t> (scan).items.size ();
    };

    std::vector<std::uint64_t> isolate_sequences;
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->isolate = [&] (isolated_authorities_t,
                           isolation_attempt_t attempt) -> task_t<std::set<std::string>> {
        isolate_sequences.push_back (attempt.sequence);
        co_return std::set<std::string>{};
    };
    repository.configure_access (access);

    // A superseded scan neither invokes isolation nor writes an acknowledgment or lease update.
    store.arm_pause ();
    auto superseded = repository.renew_owner_lease (token, 1h);
    ASSERT_TRUE (store.paused.task ().await_ready ());
    const auto before_second = lease_version ();
    auto current = repository.renew_owner_lease (token, 1h);
    ASSERT_TRUE (std::holds_alternative<owner_lease_renewed_t> (current.result ().value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    const auto after_second = lease_version ();
    EXPECT_NE (after_second, before_second);
    EXPECT_EQ (isolate_sequences.size (), 1u);
    EXPECT_EQ (acknowledgments (), 1u);

    store.release.complete (result_t<void>::success ());
    const auto superseded_result = superseded.result ();
    EXPECT_FALSE (superseded_result);
    EXPECT_EQ (superseded_result.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_EQ (isolate_sequences.size (), 1u);
    EXPECT_EQ (lease_version (), after_second);
    EXPECT_EQ (acknowledgments (), 1u);

    // An attempt whose active predicate turns false during the scan stops before isolation.
    isolate_sequences.clear ();
    std::atomic<bool> still_active = true;
    isolation_attempt_t expiring;
    expiring.is_current = [&] { return still_active.load (std::memory_order_acquire); };
    store.arm_pause ();
    auto expired = repository.renew_owner_lease (token, 1h, expiring);
    ASSERT_TRUE (store.paused.task ().await_ready ());
    still_active.store (false, std::memory_order_release);
    store.release.complete (result_t<void>::success ());
    const auto expired_result = expired.result ();
    EXPECT_FALSE (expired_result);
    EXPECT_EQ (expired_result.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_TRUE (isolate_sequences.empty ());
    EXPECT_EQ (lease_version (), after_second);
    EXPECT_EQ (acknowledgments (), 1u);

    // An already-expired deadline stops before scanning.
    isolation_attempt_t past_deadline;
    past_deadline.deadline = std::chrono::steady_clock::now () - 1ms;
    const auto past_result = repository.renew_owner_lease (token, 1h, past_deadline).result ();
    EXPECT_FALSE (past_result);
    EXPECT_EQ (past_result.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_TRUE (isolate_sequences.empty ());
    EXPECT_EQ (lease_version (), after_second);
    EXPECT_EQ (acknowledgments (), 1u);
    (void) target;
}

TEST (DiscardedAuthorityStore, EarlierRenewPausedOnKeyReadDoesNotSupersedeLaterRenew)
{
    class gated_order_store_t final : public location_store_t
    {
      public:
        task_t<store_read_result_t> read (store_key_t key) override
        {
            const bool pause = pause_next_read && key.value == gated_read_key;
            if (pause)
                pause_next_read = false;
            auto result = co_await inner.read (std::move (key));
            if (pause) {
                read_paused.complete (result_t<void>::success ());
                co_await read_release.task ();
            }
            co_return result;
        }

        task_t<store_write_result_t> write (store_write_request_t request) override
        {
            return inner.write (std::move (request));
        }

        task_t<store_scan_result_t> scan (store_scan_request_t request) override
        {
            const bool pause =
              pause_next_scan && request.prefix == std::string ("authority-isolation") + '\0';
            if (pause)
                pause_next_scan = false;
            auto result = co_await inner.scan (request);
            if (pause) {
                scan_paused.complete (result_t<void>::success ());
                co_await scan_release.task ();
            }
            co_return result;
        }

        in_memory_location_store_t inner;
        std::string gated_read_key;
        bool pause_next_read = false;
        bool pause_next_scan = false;
        task_completion_source_t<void> read_paused;
        task_completion_source_t<void> read_release;
        task_completion_source_t<void> scan_paused;
        task_completion_source_t<void> scan_release;
    };

    gated_order_store_t store;
    const store_key_t lease_key{std::string ("owner-lease") + '\0' + "host"};
    store.gated_read_key = lease_key.value;
    provider_location_repository_t repository (store);
    const auto token =
      std::get<owner_lease_claimed_t> (repository.claim_owner_lease ("host", 1h).result ().value ())
        .token;
    seed_isolation_markers (store.inner, 1, "ordered-", nullptr);
    const auto lease_version = [&] {
        return std::get<store_found_t> (store.inner.read (lease_key).result ().value ())
          .value.version.value;
    };
    const auto acknowledgments = [&] {
        const auto scan =
          store.inner.scan ({"authority-isolation-ack" + std::string (1, '\0'), {}, 10})
            .result ()
            .value ();
        return std::get<store_scan_page_t> (scan).items.size ();
    };

    std::vector<std::uint64_t> isolate_sequences;
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->isolate = [&] (isolated_authorities_t,
                           isolation_attempt_t attempt) -> task_t<std::set<std::string>> {
        isolate_sequences.push_back (attempt.sequence);
        co_return std::set<std::string>{};
    };
    repository.configure_access (access);

    const auto initial_version = lease_version ();
    store.pause_next_read = true;
    auto first = repository.renew_owner_lease (token, 1h);
    ASSERT_TRUE (store.read_paused.task ().await_ready ());

    store.pause_next_scan = true;
    auto second = repository.renew_owner_lease (token, 1h);
    ASSERT_TRUE (store.scan_paused.task ().await_ready ());

    store.read_release.complete (result_t<void>::success ());
    const auto first_result = first.result ();
    EXPECT_FALSE (first_result);
    EXPECT_EQ (first_result.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_TRUE (isolate_sequences.empty ());
    EXPECT_EQ (acknowledgments (), 0u);
    EXPECT_EQ (lease_version (), initial_version);

    store.scan_release.complete (result_t<void>::success ());
    const auto second_result = second.result ();
    ASSERT_TRUE (second_result);
    EXPECT_TRUE (std::holds_alternative<owner_lease_renewed_t> (second_result.value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_EQ (isolate_sequences.size (), 1u);
    EXPECT_EQ (acknowledgments (), 1u);
    EXPECT_NE (lease_version (), initial_version);
}

TEST (DiscardedAuthorityStore, StaleTokenRenewDoesNotCancelInFlightCurrentOwnerRenew)
{
    class gated_scan_store_t final : public location_store_t
    {
      public:
        task_t<store_read_result_t> read (store_key_t key) override
        {
            if (key.value == owner_key)
                ++owner_reads;
            return inner.read (std::move (key));
        }

        task_t<store_write_result_t> write (store_write_request_t request) override
        {
            return inner.write (std::move (request));
        }

        task_t<store_scan_result_t> scan (store_scan_request_t request) override
        {
            const bool pause =
              pause_next_scan && request.prefix == std::string ("authority-isolation") + '\0';
            if (pause)
                pause_next_scan = false;
            auto result = co_await inner.scan (request);
            if (pause) {
                scan_paused.complete (result_t<void>::success ());
                co_await scan_release.task ();
            }
            co_return result;
        }

        in_memory_location_store_t inner;
        std::string owner_key;
        int owner_reads = 0;
        bool pause_next_scan = false;
        task_completion_source_t<void> scan_paused;
        task_completion_source_t<void> scan_release;
    };

    gated_scan_store_t store;
    const store_key_t lease_key{std::string ("owner-lease") + '\0' + "host"};
    store.owner_key = lease_key.value;
    provider_location_repository_t repository (store);
    const auto token_a =
      std::get<owner_lease_claimed_t> (repository.claim_owner_lease ("host", 1h).result ().value ())
        .token;
    ASSERT_TRUE (std::holds_alternative<owner_lease_released_t> (
      repository.release_owner_lease (token_a).result ().value ()));
    const auto token_b =
      std::get<owner_lease_claimed_t> (repository.claim_owner_lease ("host", 1h).result ().value ())
        .token;
    ASSERT_NE (token_a.lease_generation, token_b.lease_generation);
    seed_isolation_markers (store.inner, 1, "stale-token-", nullptr);
    const auto lease_version = [&] {
        return std::get<store_found_t> (store.inner.read (lease_key).result ().value ())
          .value.version.value;
    };
    const auto acknowledgments = [&] {
        const auto scan =
          store.inner.scan ({"authority-isolation-ack" + std::string (1, '\0'), {}, 10})
            .result ()
            .value ();
        return std::get<store_scan_page_t> (scan).items.size ();
    };

    std::vector<std::uint64_t> isolate_sequences;
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->owner = [&] () -> std::optional<location_owner_token_t> { return token_b; };
    access->isolate = [&] (isolated_authorities_t,
                           isolation_attempt_t attempt) -> task_t<std::set<std::string>> {
        isolate_sequences.push_back (attempt.sequence);
        co_return std::set<std::string>{};
    };
    repository.configure_access (access);

    const auto initial_version = lease_version ();
    store.pause_next_scan = true;
    auto current = repository.renew_owner_lease (token_b, 1h);
    ASSERT_TRUE (store.scan_paused.task ().await_ready ());

    const auto reads_before_stale = store.owner_reads;
    const auto stale_result = repository.renew_owner_lease (token_a, 1h).result ();
    EXPECT_FALSE (stale_result);
    EXPECT_EQ (stale_result.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_EQ (store.owner_reads, reads_before_stale);
    EXPECT_TRUE (isolate_sequences.empty ());
    EXPECT_EQ (acknowledgments (), 0u);
    EXPECT_EQ (lease_version (), initial_version);

    store.scan_release.complete (result_t<void>::success ());
    const auto current_result = current.result ();
    ASSERT_TRUE (current_result);
    EXPECT_TRUE (std::holds_alternative<owner_lease_renewed_t> (current_result.value ()));
    provider_location_repository_test_access_t::wait_isolation_cleanup (repository);
    EXPECT_EQ (isolate_sequences.size (), 1u);
    EXPECT_EQ (acknowledgments (), 1u);
    EXPECT_NE (lease_version (), initial_version);
}

TEST (DiscardedAuthorityStore, InactiveAttemptBlocksFinalAckAndTransientRetryWrite)
{
    class write_guard_store_t final : public location_store_t
    {
      public:
        task_t<store_read_result_t> read (store_key_t key) override
        {
            if (on_next_owner_read && key.value == owner_key)
                std::exchange (on_next_owner_read, {}) ();
            return inner.read (std::move (key));
        }

        task_t<store_write_result_t> write (store_write_request_t request) override
        {
            ++write_calls;
            if (fail_next_write_transient) {
                fail_next_write_transient = false;
                if (after_transient_error)
                    std::exchange (after_transient_error, {}) ();
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "transient write failure");
            }
            auto result = co_await inner.write (std::move (request));
            if (on_next_write_complete)
                std::exchange (on_next_write_complete, {}) ();
            co_return result;
        }

        task_t<store_scan_result_t> scan (store_scan_request_t request) override
        {
            const bool is_isolation_scan =
              request.prefix == std::string ("authority-isolation") + '\0';
            auto result = co_await inner.scan (std::move (request));
            if (is_isolation_scan && on_isolation_scan_complete) {
                if (const auto *page = std::get_if<store_scan_page_t> (&result);
                    page && !page->next_cursor)
                    std::exchange (on_isolation_scan_complete, {}) ();
            }
            co_return result;
        }

        in_memory_location_store_t inner;
        std::string owner_key;
        int write_calls = 0;
        bool fail_next_write_transient = false;
        std::function<void ()> on_next_owner_read;
        std::function<void ()> after_transient_error;
        std::function<void ()> on_isolation_scan_complete;
        std::function<void ()> on_next_write_complete;
    };

    const auto count_acks = [] (in_memory_location_store_t &inner) {
        std::size_t total = 0;
        store_scan_request_t request{"authority-isolation-ack" + std::string (1, '\0'),
                                     {},
                                     static_cast<std::uint32_t> (location_page_item_limit)};
        do {
            const auto scan = inner.scan (request).result ().value ();
            const auto &page = std::get<store_scan_page_t> (scan);
            total += page.items.size ();
            request.cursor = page.next_cursor;
        } while (request.cursor);
        return total;
    };

    // Combined batch: isolate returns normally; invalidation triggers at the 6th post-isolate
    // check (apply_write_async immediately before _store.write_as), so removing any check submits.
    write_guard_store_t store;
    const store_key_t lease_key{std::string ("owner-lease") + '\0' + "host"};
    store.owner_key = lease_key.value;
    provider_location_repository_t repository (store);
    const auto token =
      std::get<owner_lease_claimed_t> (repository.claim_owner_lease ("host", 1h).result ().value ())
        .token;
    seed_isolation_markers (store.inner, 1, "final-ack-", nullptr);
    const auto lease_version = [&] {
        return std::get<store_found_t> (store.inner.read (lease_key).result ().value ())
          .value.version.value;
    };

    std::atomic<bool> post_isolate_armed = false;
    int post_isolate_checks = 0;
    auto access = std::make_shared<location_repository_t::access_t> ();
    access->isolate = [&] (isolated_authorities_t,
                           isolation_attempt_t) -> task_t<std::set<std::string>> {
        post_isolate_armed.store (true, std::memory_order_release);
        co_return std::set<std::string>{};
    };
    repository.configure_access (access);
    store.write_calls = 0;
    const auto before_renew = lease_version ();
    isolation_attempt_t renew_attempt;
    renew_attempt.is_current = [&] {
        if (post_isolate_armed.load (std::memory_order_acquire))
            return ++post_isolate_checks < 6;
        return true;
    };
    const auto renew_result = repository.renew_owner_lease (token, 1h, renew_attempt).result ();
    EXPECT_FALSE (renew_result);
    EXPECT_EQ (renew_result.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_TRUE (post_isolate_armed.load (std::memory_order_acquire));
    EXPECT_EQ (post_isolate_checks, 6);
    EXPECT_EQ (store.write_calls, 0);
    EXPECT_EQ (count_acks (store.inner), 0u);
    EXPECT_EQ (lease_version (), before_renew);

    // Empty marker path: scan completes normally; invalidation triggers at the 5th post-scan check
    // (apply_write_async immediately before _store.write_as), so removing any check submits.
    write_guard_store_t empty_store;
    const store_key_t empty_key{std::string ("owner-lease") + '\0' + "host-empty"};
    empty_store.owner_key = empty_key.value;
    provider_location_repository_t empty_repository (empty_store);
    const auto empty_token =
      std::get<owner_lease_claimed_t> (
        empty_repository.claim_owner_lease ("host-empty", 1h).result ().value ())
        .token;
    const auto empty_version = [&] {
        return std::get<store_found_t> (empty_store.inner.read (empty_key).result ().value ())
          .value.version.value;
    };
    std::atomic<bool> post_scan_armed = false;
    int post_scan_checks = 0;
    empty_store.on_isolation_scan_complete = [&] {
        post_scan_armed.store (true, std::memory_order_release);
    };
    empty_store.write_calls = 0;
    const auto before_empty = empty_version ();
    isolation_attempt_t empty_attempt;
    empty_attempt.is_current = [&] {
        if (post_scan_armed.load (std::memory_order_acquire))
            return ++post_scan_checks < 5;
        return true;
    };
    const auto empty_result =
      empty_repository.renew_owner_lease (empty_token, 1h, empty_attempt).result ();
    EXPECT_FALSE (empty_result);
    EXPECT_EQ (empty_result.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_TRUE (post_scan_armed.load (std::memory_order_acquire));
    EXPECT_EQ (post_scan_checks, 5);
    EXPECT_EQ (empty_store.write_calls, 0);
    EXPECT_EQ (empty_version (), before_empty);

    // Split ACK path (2048 markers): chunk 1 and tail chunk each stop immediately before submit.
    write_guard_store_t split_store;
    const store_key_t split_key{std::string ("owner-lease") + '\0' + "host-split"};
    split_store.owner_key = split_key.value;
    provider_location_repository_t split_repository (split_store);
    const auto split_token =
      std::get<owner_lease_claimed_t> (
        split_repository.claim_owner_lease ("host-split", 1h).result ().value ())
        .token;
    seed_isolation_markers (split_store.inner, 2048, "split-ack-", nullptr);
    const auto split_version = [&] {
        return std::get<store_found_t> (split_store.inner.read (split_key).result ().value ())
          .value.version.value;
    };
    std::atomic<bool> split_armed = false;
    int split_checks = 0;
    bool arm_split_after_isolate = true;
    auto split_access = std::make_shared<location_repository_t::access_t> ();
    split_access->isolate = [&] (isolated_authorities_t,
                                 isolation_attempt_t) -> task_t<std::set<std::string>> {
        if (arm_split_after_isolate)
            split_armed.store (true, std::memory_order_release);
        co_return std::set<std::string>{};
    };
    split_repository.configure_access (split_access);
    split_store.write_calls = 0;
    const auto before_split = split_version ();
    isolation_attempt_t split_first_attempt;
    split_first_attempt.is_current = [&] {
        if (split_armed.load (std::memory_order_acquire))
            return ++split_checks < 5;
        return true;
    };
    const auto split_first_result =
      split_repository.renew_owner_lease (split_token, 1h, split_first_attempt).result ();
    EXPECT_FALSE (split_first_result);
    EXPECT_EQ (split_first_result.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_TRUE (split_armed.load (std::memory_order_acquire));
    EXPECT_EQ (split_checks, 5);
    EXPECT_EQ (split_store.write_calls, 0);
    EXPECT_EQ (count_acks (split_store.inner), 0u);
    EXPECT_EQ (split_version (), before_split);

    arm_split_after_isolate = false;
    split_armed.store (false, std::memory_order_release);
    split_checks = 0;
    split_store.write_calls = 0;
    split_store.on_next_write_complete = [&] {
        split_armed.store (true, std::memory_order_release);
    };
    isolation_attempt_t split_tail_attempt;
    split_tail_attempt.is_current = [&] {
        if (split_armed.load (std::memory_order_acquire))
            return ++split_checks < 4;
        return true;
    };
    const auto split_tail_result =
      split_repository.renew_owner_lease (split_token, 1h, split_tail_attempt).result ();
    EXPECT_FALSE (split_tail_result);
    EXPECT_EQ (split_tail_result.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_TRUE (split_armed.load (std::memory_order_acquire));
    EXPECT_EQ (split_checks, 4);
    EXPECT_EQ (split_store.write_calls, 1);
    EXPECT_EQ (count_acks (split_store.inner), 2047u);
    EXPECT_EQ (split_version (), before_split);

    // Claim transient failure followed by invalidation during reconciliation blocks resubmission.
    write_guard_store_t claim_store;
    const store_key_t claim_key{std::string ("owner-lease") + '\0' + "host-claim"};
    claim_store.owner_key = claim_key.value;
    provider_location_repository_t claim_repository (claim_store);
    claim_repository.ensure_store_format ({}).result ().value ();
    seed_isolation_markers (claim_store.inner, 1, "claim-retry-", nullptr);
    std::atomic<bool> claim_active = true;
    auto claim_access = std::make_shared<location_repository_t::access_t> ();
    claim_access->isolate = [] (isolated_authorities_t,
                                isolation_attempt_t) -> task_t<std::set<std::string>> {
        co_return std::set<std::string>{};
    };
    claim_repository.configure_access (claim_access);
    claim_store.write_calls = 0;
    claim_store.fail_next_write_transient = true;
    claim_store.after_transient_error = [&] {
        claim_store.on_next_owner_read = [&] {
            claim_active.store (false, std::memory_order_release);
        };
    };
    isolation_attempt_t claim_attempt;
    claim_attempt.is_current = [&] { return claim_active.load (std::memory_order_acquire); };
    const auto claim_result =
      claim_repository.claim_owner_lease ("host-claim", 1h, claim_attempt).result ();
    EXPECT_FALSE (claim_result);
    EXPECT_EQ (claim_result.error_kind (), framework_error_kind_t::deadline_exceeded);
    EXPECT_EQ (claim_store.write_calls, 1);
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (
      claim_store.inner.read (claim_key).result ().value ()));
    EXPECT_EQ (count_acks (claim_store.inner), 0u);
}

INSTANTIATE_TEST_SUITE_P (ProviderAndMemory, DiscardedAuthority, ::testing::Bool ());
} // namespace
