/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "provider_response_proxy.hpp"
#include "provider_spi_boundaries.hpp"

#include <algorithm>
#include <utility>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <thread>

namespace zlink::framework::test
{
inline constexpr auto response_deadline = 1s;
inline constexpr auto scan_observation_deadline = 20s;

template <typename Store> struct held_response_store_t
{
    std::shared_ptr<provider_response_proxy_t> proxy;
    std::unique_ptr<Store> store;
};

template <typename Store> struct provider_spi_fixture_t
{
    std::function<void (std::chrono::system_clock::time_point)> advance_clock;
    std::function<std::unique_ptr<Store> ()> open_store;
    std::function<held_response_store_t<Store> (response_loss_t)> hold_response;
    std::function<std::shared_ptr<Store> (std::chrono::system_clock::time_point)> open_store_at;
};
using location_spi_fixture_t = provider_spi_fixture_t<location_store_t>;
using relocation_spi_fixture_t = provider_spi_fixture_t<relocation_store_t>;

template <typename T> void expect_store_failure (const result_t<T> &result)
{
    ASSERT_FALSE (result);
    ASSERT_NE (result.error (), nullptr);
    EXPECT_EQ (result.error_kind (), framework_error_kind_t::internal_failure);
}

template <typename Observe>
void visit_scan_pages (location_store_t &store, store_scan_request_t request, Observe observe)
{
    const auto until = std::chrono::steady_clock::now () + scan_observation_deadline;
    do {
        ASSERT_LT (std::chrono::steady_clock::now (), until);
        const auto result = store.scan (request).result ().value ();
        const auto *page = std::get_if<store_scan_page_t> (&result);
        ASSERT_NE (page, nullptr);
        observe (*page);
        request.cursor = page->next_cursor;
    } while (request.cursor);
}

inline constexpr auto close_from_completion_deadline = 500ms;
inline constexpr auto close_cleanup_deadline = 5s;
static_assert (close_from_completion_deadline < response_deadline);

inline bool wait_for_held_response (const provider_response_proxy_t &proxy)
{
    const auto until = std::chrono::steady_clock::now () + response_deadline;
    while (!proxy.held () && std::chrono::steady_clock::now () < until)
        std::this_thread::sleep_for (1ms);
    return proxy.held ();
}

inline void expect_closed_connections (const provider_response_proxy_t &proxy)
{
    const auto deadline = std::chrono::steady_clock::now () + close_cleanup_deadline;
    while (!proxy.idle () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    EXPECT_TRUE (proxy.idle ());
}

template <typename Store, typename Start>
void expect_close_drains (const provider_spi_fixture_t<Store> &fixture, Start start)
{
    auto affected = fixture.hold_response (response_loss_t::timeout);
    auto pending = start (*affected.store);
    ASSERT_TRUE (wait_for_held_response (*affected.proxy));
    std::packaged_task close (
      [store = std::move (affected.store), pending = std::move (pending)] () mutable {
          store.reset ();
          return pending.result_for (0ms);
      });
    auto closed = close.get_future ();
    std::jthread closing (std::move (close));
    const auto status = closed.wait_for (close_from_completion_deadline / 2);
    affected.proxy->release ();
    EXPECT_EQ (status, std::future_status::timeout);
    ASSERT_EQ (closed.wait_for (close_cleanup_deadline), std::future_status::ready);
    const auto result = closed.get ();
    ASSERT_TRUE (result.has_value ());
    EXPECT_TRUE (
      *result
      || (result->error () && result->error_kind () == framework_error_kind_t::deadline_exceeded));
    expect_closed_connections (*affected.proxy);
}

template <typename Store, typename Start>
void expect_close_from_completion (const provider_spi_fixture_t<Store> &fixture, Start start)
{
    auto affected = fixture.hold_response (response_loss_t::timeout);
    auto pending = start (*affected.store);
    ASSERT_TRUE (wait_for_held_response (*affected.proxy));
    using task_type = decltype (pending);
    std::promise<task_type> drained;
    auto closed = drained.get_future ();
    detail::observe_task_terminal (
      pending, [start, store = std::move (affected.store),
                drained = std::move (drained)] (const auto &result) mutable {
          EXPECT_TRUE (result);
          auto followup = start (*store);
          const auto before = std::chrono::steady_clock::now ();
          store.reset ();
          EXPECT_LT (std::chrono::steady_clock::now () - before, close_from_completion_deadline);
          drained.set_value (std::move (followup));
      });
    const auto released_at = std::chrono::steady_clock::now ();
    affected.proxy->release ();
    ASSERT_EQ (closed.wait_until (released_at + response_deadline), std::future_status::ready);
    const auto result = closed.get ().result_for (response_deadline);
    ASSERT_TRUE (result.has_value ());
    EXPECT_TRUE (*result);

    expect_closed_connections (*affected.proxy);
}

inline auto write_for_close (location_store_t &store)
{
    return store.write ({{}, {store_put_t{{"close"}, spi_bytes ("payload"), {}}}});
}

inline auto put_for_close (relocation_store_t &store)
{
    return store.put ({"close"}, spi_bytes ("payload"), 30s);
}

using scan_contents_t = std::vector<std::pair<std::string, std::vector<std::byte>>>;

inline void append_items (scan_contents_t &contents, const store_scan_page_t &page)
{
    for (const auto &item : page.items)
        contents.emplace_back (item.key.value, item.value.bytes);
}

class LocationSpiContract : public testing::TestWithParam<location_spi_fixture_t (*) ()>
{
  protected:
    void SetUp () override
    {
        fixture = GetParam () ();
        if (!fixture.open_store)
            GTEST_SKIP () << "Location Store server is unavailable";
        store = fixture.open_store ();
    }

    store_read_result_t read (std::string key)
    {
        return store->read ({std::move (key)}).result ().value ();
    }

    store_write_result_t write (store_write_request_t request)
    {
        return store->write (std::move (request)).result ().value ();
    }

    store_value_t put (std::string key,
                       std::string_view value,
                       std::optional<std::chrono::milliseconds> retention = {})
    {
        write ({{}, {store_put_t{{key}, spi_bytes (value), retention}}});
        return std::get<store_found_t> (read (key)).value;
    }

    location_spi_fixture_t fixture;
    std::unique_ptr<location_store_t> store;
};

// spi.exact-read-observation — Location SPI §3:121, §10:422-437.
TEST_P (LocationSpiContract, ExactReadObservation)
{
    const auto missing = std::get<store_missing_t> (read ("key"));
    EXPECT_NE (missing.store_now, std::chrono::system_clock::time_point{});
    const std::string_view bytes ("\0\xff", 2);
    const auto applied = std::get<store_write_applied_t> (
      write ({{}, {store_put_t{{"key"}, spi_bytes (bytes), 301ms}}}));
    const auto value = std::get<store_found_t> (read ("key")).value;
    EXPECT_EQ (value.bytes, spi_bytes (bytes));
    EXPECT_EQ (value.version.value, applied.put_versions.at (0).version.value);
    EXPECT_EQ (value.expires_at, applied.store_now + 301ms);
    EXPECT_GE (value.store_now, applied.store_now);
    EXPECT_FALSE (put ("durable", "bytes").expires_at);
}

// spi.expired-and-durable — Location SPI §3, §10:422-437.
TEST_P (LocationSpiContract, ExpiredAndDurable)
{
    const auto timed = put ("ephemeral", "a", 200ms);
    const auto durable = put ("durable", "b");
    fixture.advance_clock (*timed.expires_at);
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (read ("ephemeral")));
    const auto live = std::get<store_found_t> (read ("durable")).value;
    EXPECT_EQ (live.bytes, durable.bytes);
    EXPECT_EQ (live.version.value, durable.version.value);
    write ({{}, {store_delete_t{{"durable"}}}});
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (read ("durable")));
}

// spi.atomic-conflict — Location SPI §4, §10:422-437.
TEST_P (LocationSpiContract, AtomicConflict)
{
    const auto original = put ("source", "original");
    const auto current = put ("source", "current");
    const auto other = put ("other", "untouched");
    const std::vector<store_mutation_t> mutations{
      store_put_t{{"source"}, spi_bytes ("updated"), {}}, store_delete_t{{"other"}},
      store_put_t{{"new"}, spi_bytes ("created"), {}}};
    const auto unchanged = [&] {
        for (const auto &[key, previous] : {std::pair{"source", current}, {"other", other}}) {
            const auto value = std::get<store_found_t> (read (key)).value;
            EXPECT_EQ (value.version.value, previous.version.value);
            EXPECT_EQ (value.bytes, previous.bytes);
        }
        EXPECT_TRUE (std::holds_alternative<store_missing_t> (read ("new")));
    };
    EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (write (
      {{store_missing_condition_t{{"new"}}, store_missing_condition_t{{"other"}}}, mutations})));
    unchanged ();
    EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (
      write ({{store_missing_condition_t{{"new"}},
               store_version_condition_t{{"source"}, original.version}},
              mutations})));
    unchanged ();
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (write (
      {{store_missing_condition_t{{"new"}}, store_version_condition_t{{"source"}, current.version}},
       mutations})));
    EXPECT_NE (std::get<store_found_t> (read ("source")).value.version.value,
               current.version.value);
}

// spi.expired-version-conflict — Location SPI §3–4, §10:422-437.
TEST_P (LocationSpiContract, ExpiredVersionConflict)
{
    const auto original = put ("source", "original", 200ms);
    const auto unchanged = put ("other", "retained");
    fixture.advance_clock (*original.expires_at);
    const std::vector<store_mutation_t> mutations{store_put_t{{"new"}, {}, {}},
                                                  store_delete_t{{"other"}}};
    EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (
      write ({{store_version_condition_t{{"source"}, original.version}}, mutations})));
    EXPECT_TRUE (std::holds_alternative<store_missing_t> (read ("new")));
    const auto retained = std::get<store_found_t> (read ("other")).value;
    EXPECT_EQ (retained.bytes, unchanged.bytes);
    EXPECT_EQ (retained.version.value, unchanged.version.value);
    EXPECT_TRUE (std::holds_alternative<store_write_applied_t> (
      write ({{store_missing_condition_t{{"source"}}}, mutations})));
}

// spi.value-condition-identity — Location SPI §4, §10:422-437.
TEST_P (LocationSpiContract, ValueConditionIdentity)
{
    const auto original = put ("key", "same");
    const auto replaced = put ("key", "same", 30s);
    EXPECT_NE (original.version.value, replaced.version.value);
    EXPECT_NE (original.expires_at, replaced.expires_at);
    const auto conditional = [&] {
        return write ({{store_value_condition_t{{"key"}, spi_bytes ("same")}},
                       {store_put_t{{"output"}, spi_bytes ("written"), {}}}});
    };
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (conditional ()));
    const auto output = std::get<store_found_t> (read ("output")).value;
    const auto verify_conflict = [&] {
        EXPECT_TRUE (std::holds_alternative<store_write_conflict_t> (conditional ()));
        const auto unchanged = std::get<store_found_t> (read ("output")).value;
        EXPECT_EQ (unchanged.version.value, output.version.value);
        EXPECT_EQ (unchanged.bytes, output.bytes);
    };
    put ("key", "diff");
    verify_conflict ();
    write ({{}, {store_delete_t{{"key"}}}});
    verify_conflict ();
    const auto expiring = put ("key", "same", 200ms);
    fixture.advance_clock (*expiring.expires_at);
    verify_conflict ();
}

inline store_write_request_t maximum_location_batch ()
{
    store_write_request_t request;
    std::size_t remaining = write_bytes;
    for (std::size_t i = 0; i < write_keys; ++i) {
        auto key = "batch/" + std::to_string (write_keys + i);
        const auto bytes = remaining / (write_keys - i);
        remaining -= bytes;
        request.mutations.emplace_back (store_put_t{
          {key}, std::vector<std::byte> (bytes - key.size (), std::byte (i % 256)), {}});
    }
    EXPECT_EQ (remaining, 0U);
    return request;
}

// spi.maximum-atomic-batch — Location SPI §4, §10:422-437.
TEST_P (LocationSpiContract, MaximumAtomicBatch)
{
    auto request = maximum_location_batch ();
    scan_contents_t expected;
    for (const auto &mutation : request.mutations) {
        const auto &item = std::get<store_put_t> (mutation);
        expected.emplace_back (item.key.value, item.bytes);
    }
    const auto applied = std::get<store_write_applied_t> (write (std::move (request)));
    ASSERT_EQ (applied.put_versions.size (), expected.size ());
    std::map<std::string, std::string> versions;
    for (const auto &put : applied.put_versions)
        EXPECT_TRUE (versions.emplace (put.key.value, put.version.value).second);
    scan_contents_t actual;
    visit_scan_pages (*store, {.prefix = "batch/", .limit = scan_page_items},
                      [&] (const auto &page) {
                          append_items (actual, page);
                          for (const auto &item : page.items) {
                              EXPECT_FALSE (item.value.version.value.empty ());
                              EXPECT_EQ (item.value.version.value, versions.at (item.key.value));
                          }
                      });
    EXPECT_EQ (actual, expected);
}

// spi.snapshot-validity — Location SPI §5:206-209, §10:422-437.
TEST_P (LocationSpiContract, SnapshotValidity)
{
    put ("p/a", "initial");
    put ("p/b", "old");
    put ("p/c", "deleted");
    scan_contents_t actual;
    bool first = true;
    visit_scan_pages (*store, {.prefix = "p/", .limit = 1}, [&] (const auto &page) {
        append_items (actual, page);
        if (std::exchange (first, false)) {
            write ({{},
                    {store_put_t{{"p/b"}, spi_bytes ("changed"), {}}, store_delete_t{{"p/c"}},
                     store_put_t{{"p/d"}, {}, {}}}});
        }
    });
    const scan_contents_t expected{
      {"p/a", spi_bytes ("initial")}, {"p/b", spi_bytes ("old")}, {"p/c", spi_bytes ("deleted")}};
    EXPECT_EQ (actual, expected);
    EXPECT_TRUE (std::holds_alternative<store_scan_expired_t> (
      store->scan ({.prefix = "p/", .cursor = store_scan_cursor_t{"invalid cursor"}, .limit = 1})
        .result ()
        .value ()));
}

// spi.snapshot-clock — Location SPI §5:210-213, §10:422-437.
TEST_P (LocationSpiContract, SnapshotClock)
{
    const auto first = put ("p/a", "a", 30s);
    // Redis uses real Store time, so retention allows for scheduling delays before the first page.
    const auto timed = put ("p/b", "b", 3s);
    std::optional<std::chrono::system_clock::time_point> snapshot_now;
    scan_contents_t actual;
    visit_scan_pages (*store, {.prefix = "p/", .limit = 1}, [&] (const auto &page) {
        if (!snapshot_now) {
            snapshot_now = page.store_now;
            ASSERT_LT (*snapshot_now, *timed.expires_at);
            fixture.advance_clock (*timed.expires_at);
            EXPECT_TRUE (std::holds_alternative<store_missing_t> (read ("p/b")));
        }
        EXPECT_EQ (page.store_now, *snapshot_now);
        for (const auto &item : page.items) {
            EXPECT_EQ (item.value.store_now, *snapshot_now);
            EXPECT_EQ (item.value.expires_at,
                       item.key.value == "p/a" ? first.expires_at : timed.expires_at);
        }
        append_items (actual, page);
    });
    const scan_contents_t expected{{"p/a", spi_bytes ("a")}, {"p/b", spi_bytes ("b")}};
    EXPECT_EQ (actual, expected);
}

// spi.cursor-page-bounds — Location SPI §5:203-219, §10:422-437.
TEST_P (LocationSpiContract, CursorPageBounds)
{
    EXPECT_THROW ((void) store->scan ({.cursor = store_scan_cursor_t{}}).result ().value (),
                  std::invalid_argument);
    EXPECT_TRUE (std::holds_alternative<store_scan_expired_t> (
      store->scan ({.cursor = store_scan_cursor_t{std::string (scan_cursor_bytes, 'x')}})
        .result ()
        .value ()));
    EXPECT_THROW (
      (void) store->scan ({.cursor = store_scan_cursor_t{std::string (scan_cursor_bytes + 1, 'x')}})
        .result ()
        .value (),
      std::invalid_argument);

    const auto verify_pages = [&] (std::string_view prefix, const scan_contents_t &expected) {
        scan_contents_t contents;
        visit_scan_pages (*store, {.prefix = std::string (prefix), .limit = scan_page_items},
                          [&] (const auto &page) {
                              EXPECT_LE (page.items.size (), scan_page_items);
                              std::size_t bytes = 0;
                              for (const auto &item : page.items)
                                  bytes += encoded_scan_item_bytes (item.key.value.size (),
                                                                    item.value.bytes.size ());
                              EXPECT_LE (bytes, scan_page_bytes);
                              append_items (contents, page);
                          });
        std::ranges::sort (contents, {}, &scan_contents_t::value_type::first);
        EXPECT_EQ (contents, expected);
    };

    store_write_request_t count_batch;
    scan_contents_t count_expected;
    constexpr std::string_view count_prefix = "count/";
    for (std::size_t i = 0; i <= scan_page_items; ++i) {
        const auto key = std::string (count_prefix) + std::to_string (scan_page_items + i);
        count_batch.mutations.emplace_back (store_put_t{{key}, {}, {}});
        count_expected.emplace_back (key, std::vector<std::byte>{});
    }
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (write (std::move (count_batch))));
    verify_pages (count_prefix, count_expected);

    const auto prefix = "\xc3\xa9" + std::string (key_bytes - 3, 'p');
    const std::string payload (value_bytes, 'x');
    const auto last_size = scan_page_bytes - 3 * encoded_scan_item_bytes (key_bytes, value_bytes)
                           - encoded_scan_item_bytes (key_bytes, 0) + 1;
    scan_contents_t bytes_expected;
    for (const auto suffix : std::string_view ("abcd")) {
        const auto key = prefix + suffix;
        const auto value =
          std::string_view (payload).substr (0, suffix == 'd' ? last_size : value_bytes);
        put (key, value);
        bytes_expected.emplace_back (key, spi_bytes (value));
    }
    const auto full_key = prefix + 'a';
    EXPECT_TRUE (std::holds_alternative<store_scan_page_t> (
      store->scan ({.prefix = full_key}).result ().value ()));
    EXPECT_THROW ((void) store->scan ({.prefix = full_key + 'x'}).result ().value (),
                  std::invalid_argument);
    verify_pages (prefix, bytes_expected);
}

// spi.unknown-commit-reconstruction — Location SPI §10:422-437.
TEST_P (LocationSpiContract, UnknownCommitReconstruction)
{
    const auto before = put ("key", "before");
    auto affected = fixture.hold_response (response_loss_t::disconnect);
    const auto result = affected.store
                          ->write ({{store_version_condition_t{{"key"}, before.version}},
                                    {store_put_t{{"key"}, spi_bytes ("committed"), {}}}})
                          .result ();
    expect_store_failure (result);
    ASSERT_TRUE (affected.proxy->held ());
    const auto after = std::get<store_found_t> (read ("key")).value;
    EXPECT_NE (after.version.value, before.version.value);
    EXPECT_EQ (after.bytes, spi_bytes ("committed"));
}

// spi.retention-upper-bound — Location SPI §3 Retention and §10.
TEST_P (LocationSpiContract, RetentionUpperBound)
{
    expect_location_retention_upper_bound (*fixture.open_store_at (retention_boundary_now));
}

class RelocationSpiContract : public testing::TestWithParam<relocation_spi_fixture_t (*) ()>
{
  protected:
    void SetUp () override
    {
        fixture = GetParam () ();
        if (!fixture.open_store)
            GTEST_SKIP () << "Relocation Store server is unavailable";
        store = fixture.open_store ();
    }

    relocation_spi_fixture_t fixture;
    std::unique_ptr<relocation_store_t> store;
    const blob_reference_t reference{"payload"};
};

// relocation.put-identity — Relocation SPI §9:290-309.
TEST_P (RelocationSpiContract, PutIdentity)
{
    const auto payload = spi_bytes ("first");
    const auto stored =
      std::get<blob_stored_t> (store->put (reference, payload, 30s).result ().value ());
    EXPECT_GT (stored.expires_at, stored.store_now);
    constexpr auto longer_retention = 60s;
    const auto duplicate = store->put (reference, payload, longer_retention).result ().value ();
    ASSERT_TRUE (std::holds_alternative<blob_already_stored_t> (duplicate));
    const auto &already_stored = std::get<blob_already_stored_t> (duplicate);
    const auto expected_expiry = already_stored.store_now + longer_retention;
    EXPECT_EQ (already_stored.expires_at, expected_expiry);
    const auto read = std::get<blob_found_t> (store->read (reference).result ().value ());
    EXPECT_EQ (read.expires_at, expected_expiry);
    EXPECT_TRUE (std::holds_alternative<blob_conflict_t> (
      store->put (reference, spi_bytes ("different"), 30s).result ().value ()));
}

// relocation.maximum-blob — Relocation SPI §9:290-309.
// At load <= 16 with direct connections, 64 MiB put/read peaked at 556 ms (4 combinations x 30 runs). The default 5 s gives about 9x headroom. Overloaded-host results reflect host load. NAS logs/start/mbm1/ws1-20261210T081243Z-*
TEST_P (RelocationSpiContract, MaximumBlob)
{
    const std::vector<std::byte> payload (relocation_blob_bytes, std::byte{0xa5});
    ASSERT_TRUE (std::holds_alternative<blob_stored_t> (
      store->put (reference, payload, 30s).result ().value ()));
    EXPECT_EQ (std::get<blob_found_t> (store->read (reference).result ().value ()).bytes, payload);
}

// relocation.unknown-put-reconstruction — Relocation SPI §9:290-309.
TEST_P (RelocationSpiContract, UnknownPutReconstruction)
{
    const auto payload = spi_bytes ("committed");
    auto affected = fixture.hold_response (response_loss_t::disconnect);
    expect_store_failure (affected.store->put (reference, payload, 30s).result ());
    ASSERT_TRUE (affected.proxy->held ());
    EXPECT_EQ (std::get<blob_found_t> (store->read (reference).result ().value ()).bytes, payload);
}

// relocation.timeout-reconstruction — Relocation SPI §9:290-309.
TEST_P (RelocationSpiContract, TimeoutReconstruction)
{
    const auto payload = spi_bytes ("committed");
    auto affected = fixture.hold_response (response_loss_t::timeout);
    expect_store_failure (affected.store->put (reference, payload, 30s).result ());
    ASSERT_TRUE (affected.proxy->held ());
    EXPECT_TRUE (std::holds_alternative<blob_already_stored_t> (
      store->put (reference, payload, 30s).result ().value ()));
}

// relocation.stable-read-bytes — Relocation SPI §9:290-309.
TEST_P (RelocationSpiContract, StableReadBytes)
{
    const auto payload = spi_bytes ("first");
    store->put (reference, payload, 30s).result ().value ();
    const auto read = std::get<blob_found_t> (store->read (reference).result ().value ());
    store->erase (reference).result ().value ();
    store->put (reference, spi_bytes ("second"), 30s).result ().value ();
    EXPECT_EQ (read.bytes, payload);
}

// relocation.renew-delete-expiry — Relocation SPI §9:290-309.
TEST_P (RelocationSpiContract, RenewDeleteExpiry)
{
    const auto payload = spi_bytes ("first");
    const auto initial =
      std::get<blob_stored_t> (store->put (reference, payload, 500ms).result ().value ());
    store->renew (reference, 2s).result ().value ();
    const auto renewed = std::get<blob_renewed_t> (store->renew (reference, 2s).result ().value ());
    fixture.advance_clock (initial.expires_at + 1ms);
    EXPECT_EQ (std::get<blob_found_t> (store->read (reference).result ().value ()).bytes, payload);
    auto frozen = fixture.open_store_at (renewed.expires_at);
    const auto read = frozen->read (reference).result ().value ();
    ASSERT_TRUE (std::holds_alternative<blob_missing_t> (read));
    EXPECT_EQ (std::get<blob_missing_t> (read).store_now, renewed.expires_at);
    const auto renew = frozen->renew (reference, 2s).result ().value ();
    ASSERT_TRUE (std::holds_alternative<blob_missing_t> (renew));
    EXPECT_EQ (std::get<blob_missing_t> (renew).store_now, renewed.expires_at);
    EXPECT_TRUE (
      std::holds_alternative<blob_missing_t> (frozen->read (reference).result ().value ()));
    const auto put = frozen->put (reference, payload, 2s).result ().value ();
    ASSERT_TRUE (std::holds_alternative<blob_stored_t> (put));
    EXPECT_EQ (std::get<blob_stored_t> (put).store_now, renewed.expires_at);
    store->erase (reference).result ().value ();
    store->erase (reference).result ().value ();
    EXPECT_TRUE (
      std::holds_alternative<blob_missing_t> (store->read (reference).result ().value ()));
}

// relocation.orphan-expiry — Relocation SPI §9:290-309.
TEST_P (RelocationSpiContract, OrphanExpiry)
{
    const auto stored = std::get<blob_stored_t> (
      store->put (reference, spi_bytes ("orphan"), 5ms).result ().value ());
    fixture.advance_clock (stored.expires_at);
    EXPECT_TRUE (
      std::holds_alternative<blob_missing_t> (store->read (reference).result ().value ()));
}
// relocation.retention-upper-bound — Relocation SPI input contract and §9.
TEST_P (RelocationSpiContract, RetentionUpperBound)
{
    expect_relocation_retention_upper_bound (*fixture.open_store_at (retention_boundary_now));
}

// relocation.reference-bounds — Relocation SPI §3 Blob reference.
TEST_P (RelocationSpiContract, ReferenceBounds)
{
    expect_relocation_reference_bounds (*store);
}

// store.close-drains — Location SPI §7:250-254.
TEST_P (LocationSpiContract, CloseDrains)
{
    expect_close_drains (fixture, write_for_close);
}

// store.close-from-completion — Location SPI §7:250-254.
TEST_P (LocationSpiContract, CloseFromCompletion)
{
    expect_close_from_completion (fixture, write_for_close);
}

// store.close-drains — Location SPI §7:250-254.
TEST_P (RelocationSpiContract, CloseDrains)
{
    expect_close_drains (fixture, put_for_close);
}

// store.close-from-completion — Location SPI §7:250-254.
TEST_P (RelocationSpiContract, CloseFromCompletion)
{
    expect_close_from_completion (fixture, put_for_close);
}

} // namespace zlink::framework::test
