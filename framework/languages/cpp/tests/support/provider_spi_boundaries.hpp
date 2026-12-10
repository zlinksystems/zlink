/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/location_store_limits.hpp"

#include <zlink/framework/contracts/locations/stores.hpp>

#include <gtest/gtest.h>

namespace zlink::framework::test
{
using namespace std::chrono_literals;
using namespace runtime::location_store_limits;

inline std::vector<std::byte> spi_bytes (std::string_view value)
{
    const auto input = std::as_bytes (std::span (value));
    return {input.begin (), input.end ()};
}

inline constexpr auto expiry_upper_bound = std::chrono::system_clock::time_point (1ms * max_time);
inline constexpr auto retention_at_upper_bound = 30s;
inline constexpr auto retention_boundary_now = expiry_upper_bound - retention_at_upper_bound;

inline void expect_location_retention_upper_bound (location_store_t &store)
{
    const auto bytes = spi_bytes ("value");
    const auto applied =
      store.write ({{}, {store_put_t{{"accepted"}, bytes, retention_at_upper_bound}}})
        .result ()
        .value ();
    ASSERT_TRUE (std::holds_alternative<store_write_applied_t> (applied));
    const auto stored = store.read ({"accepted"}).result ().value ();
    ASSERT_TRUE (std::holds_alternative<store_found_t> (stored));
    EXPECT_EQ (std::get<store_found_t> (stored).value.expires_at, expiry_upper_bound);

    EXPECT_THROW (store
                    .write ({{},
                             {store_put_t{{"other"}, bytes, {}},
                              store_put_t{{"rejected"}, bytes, retention_at_upper_bound + 1ms}}})
                    .result ()
                    .value (),
                  std::invalid_argument);
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (store.read ({"rejected"}).result ().value ()));
    EXPECT_TRUE (
      std::holds_alternative<store_missing_t> (store.read ({"other"}).result ().value ()));
}

inline void expect_relocation_retention_upper_bound (relocation_store_t &store)
{
    const blob_reference_t reference{"payload"};
    const auto payload = spi_bytes ("value");
    const auto stored = store.put (reference, payload, retention_at_upper_bound).result ().value ();
    ASSERT_TRUE (std::holds_alternative<blob_stored_t> (stored));
    EXPECT_EQ (std::get<blob_stored_t> (stored).expires_at, expiry_upper_bound);

    const blob_reference_t rejected{"rejected"};
    EXPECT_THROW (store.put (rejected, payload, retention_at_upper_bound + 1ms).result ().value (),
                  std::invalid_argument);
    EXPECT_TRUE (std::holds_alternative<blob_missing_t> (store.read (rejected).result ().value ()));

    const blob_reference_t renewable{"renewable"};
    const auto initial =
      std::get<blob_stored_t> (store.put (renewable, payload, 1s).result ().value ());
    EXPECT_THROW (store.renew (renewable, retention_at_upper_bound + 1ms).result ().value (),
                  std::invalid_argument);
    const auto unchanged = std::get<blob_found_t> (store.read (renewable).result ().value ());
    EXPECT_EQ (unchanged.expires_at, initial.expires_at);
    EXPECT_EQ (unchanged.bytes, payload);
    const auto renewed = store.renew (renewable, retention_at_upper_bound).result ().value ();
    ASSERT_TRUE (std::holds_alternative<blob_renewed_t> (renewed));
    EXPECT_EQ (std::get<blob_renewed_t> (renewed).expires_at, expiry_upper_bound);
}

inline void expect_relocation_reference_bounds (relocation_store_t &store)
{
    const auto payload = spi_bytes ("value");
    blob_reference_t reference{std::string (relocation_reference_bytes, 'r')};
    reference.value[reference.value.size () / 2] = '\0';
    EXPECT_TRUE (std::holds_alternative<blob_stored_t> (
      store.put (reference, payload, 30s).result ().value ()));
    EXPECT_EQ (std::get<blob_found_t> (store.read (reference).result ().value ()).bytes, payload);
    EXPECT_TRUE (
      std::holds_alternative<blob_renewed_t> (store.renew (reference, 30s).result ().value ()));
    store.erase (reference).result ().value ();
    EXPECT_TRUE (
      std::holds_alternative<blob_missing_t> (store.read (reference).result ().value ()));

    for (const auto &invalid : {blob_reference_t{reference.value + 'r'}, blob_reference_t{""},
                                blob_reference_t{"\xff"}}) {
        SCOPED_TRACE (invalid.value.size ());
        EXPECT_THROW (store.put (invalid, payload, 30s), std::invalid_argument);
        EXPECT_THROW (store.read (invalid), std::invalid_argument);
        EXPECT_THROW (store.renew (invalid, 30s), std::invalid_argument);
        EXPECT_THROW (store.erase (invalid), std::invalid_argument);
    }
}

} // namespace zlink::framework::test
