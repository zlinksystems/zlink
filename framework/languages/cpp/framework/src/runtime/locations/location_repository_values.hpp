/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <utility>
#include <variant>

namespace zlink::framework
{

// Framework-private values used by the domain repository above the opaque
// public Store SPI.

enum class location_write_intent_t
{
    new_claim = 1,
    renew = 2,
    takeover = 3,
    fixed_rid_new_claim = 4,
    // The descriptor of a running execution generation under the owner ID that a replaced Store
    // required (Location runtime §5.1).
    rejoin = 5
};

enum class location_write_status_t
{
    stored = 1,
    ignored_stale = 2,
    rejected_conflict = 3,
    waiting = 4
};

struct location_write_result_t
{
    location_write_status_t status = location_write_status_t::ignored_stale;
    std::int64_t generation = 0;
    std::chrono::system_clock::time_point updated_at{};

    static location_write_result_t stored (std::int64_t generation,
                                           std::chrono::system_clock::time_point updated_at)
    {
        return location_write_result_t{location_write_status_t::stored, generation,
                                       std::move (updated_at)};
    }
};

// Location Store §8.1. Names one namespace of one Location Store.
struct store_id_t
{
    std::array<std::byte, 16> bytes{};
    friend bool operator== (const store_id_t &, const store_id_t &) = default;
};

enum class store_format_result_t
{
    ready = 1,
    store_changed = 2
};

struct location_owner_token_t
{
    std::string owner_id;
    std::int64_t lease_generation = 0;
};

struct owner_lease_claimed_t
{
    location_owner_token_t token;
    std::chrono::system_clock::time_point lease_expires_at{};
    std::chrono::system_clock::time_point store_now{};
};
struct owner_lease_conflict_t
{
};
struct owner_lease_generation_exhausted_t
{
};
// The Store no longer holds the Store ID this process remembers (Location runtime §5.1).
struct owner_lease_store_changed_t
{
};
using owner_lease_claim_result_t = std::variant<owner_lease_claimed_t,
                                                owner_lease_conflict_t,
                                                owner_lease_generation_exhausted_t,
                                                owner_lease_store_changed_t>;

struct owner_lease_renewed_t
{
    std::chrono::system_clock::time_point lease_expires_at{};
    std::chrono::system_clock::time_point store_now{};
};
struct owner_lease_stale_t
{
};
using owner_lease_renew_result_t = std::variant<owner_lease_renewed_t, owner_lease_stale_t>;

struct owner_lease_released_t
{
};
using owner_lease_release_result_t = std::variant<owner_lease_released_t, owner_lease_stale_t>;

struct owner_lease_found_t
{
    location_owner_token_t token;
    std::chrono::system_clock::time_point lease_expires_at{};
    std::chrono::system_clock::time_point store_now{};
};
struct owner_lease_missing_t
{
    std::chrono::system_clock::time_point store_now{};
};
using owner_lease_read_result_t = std::variant<owner_lease_found_t, owner_lease_missing_t>;

namespace runtime
{

std::uint64_t next_local_object_sequence () noexcept;
std::uint64_t current_local_object_sequence () noexcept;

// Attempt context fixed before reading the isolation marker list.
struct isolation_attempt_t
{
    std::uint64_t sequence = 0;
    std::uint64_t renewal_number = 0;
    std::uint64_t creation_watermark = 0;
    std::optional<store_id_t> expected_store_id;
    std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::time_point::max ();
    std::function<bool ()> is_current;

    bool active () const
    {
        return std::chrono::steady_clock::now () < deadline && (!is_current || is_current ());
    }

    bool created_after_start (std::uint64_t object_sequence) const noexcept
    {
        return creation_watermark != 0 && object_sequence > creation_watermark;
    }
};

} // namespace runtime

} // namespace zlink::framework
