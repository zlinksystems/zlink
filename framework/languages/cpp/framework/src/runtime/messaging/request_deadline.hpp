/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <algorithm>
#include <chrono>

#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>

namespace zlink::framework::runtime::messaging
{

inline std::chrono::milliseconds
remaining_request_timeout (std::chrono::steady_clock::time_point deadline)
{
    return std::max (
      std::chrono::milliseconds::zero (),
      std::chrono::ceil<std::chrono::milliseconds> (deadline - std::chrono::steady_clock::now ()));
}

// Preserve the source operation's deadline across the steady/system clock boundary.
inline std::uint64_t request_deadline_unix_ms (std::chrono::steady_clock::time_point at)
{
    using milliseconds_t = std::chrono::duration<long double, std::milli>;
    const auto steady_now = std::chrono::steady_clock::now ();
    const auto unix_now = std::chrono::system_clock::now ();
    const auto unix_ms = std::ceil (milliseconds_t (unix_now.time_since_epoch ()).count ()
                                    + milliseconds_t (at.time_since_epoch ()).count ()
                                    - milliseconds_t (steady_now.time_since_epoch ()).count ());
    if (unix_ms <= 1)
        return 1;
    if (unix_ms >= static_cast<long double> (std::numeric_limits<std::uint64_t>::max ()))
        return std::numeric_limits<std::uint64_t>::max ();
    return static_cast<std::uint64_t> (unix_ms);
}

inline std::chrono::system_clock::time_point
request_deadline_utc_from_unix_ms (std::uint64_t unix_ms)
{
    using clock_t = std::chrono::system_clock;
    using milliseconds_t = std::chrono::duration<long double, std::milli>;
    const auto available =
      milliseconds_t (clock_t::time_point::max ().time_since_epoch ()).count ();
    if (static_cast<long double> (unix_ms) >= available)
        return clock_t::time_point::max ();
    return clock_t::time_point{std::chrono::duration_cast<clock_t::duration> (
      std::chrono::duration<std::uint64_t, std::milli>{unix_ms})};
}

inline std::chrono::steady_clock::time_point request_deadline_from_unix_ms (std::uint64_t unix_ms)
{
    using clock_t = std::chrono::steady_clock;
    using milliseconds_t = std::chrono::duration<long double, std::milli>;
    const auto now = clock_t::now ();
    const auto remaining =
      static_cast<long double> (unix_ms)
      - milliseconds_t (std::chrono::system_clock::now ().time_since_epoch ()).count ();
    if (remaining <= 0)
        return now;
    const auto available = milliseconds_t (clock_t::time_point::max ().time_since_epoch ()).count ()
                           - milliseconds_t (now.time_since_epoch ()).count ();
    if (remaining >= available)
        return clock_t::time_point::max ();
    return now + std::chrono::duration_cast<clock_t::duration> (milliseconds_t{remaining});
}

inline std::optional<std::chrono::steady_clock::time_point> capture_wire_request_deadline (
  std::optional<std::uint64_t> deadline_unix_ms,
  std::chrono::system_clock::time_point received_utc = std::chrono::system_clock::now (),
  std::chrono::steady_clock::time_point received_steady = std::chrono::steady_clock::now ())
{
    if (!deadline_unix_ms || *deadline_unix_ms == 0
        || *deadline_unix_ms
             > static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ()))
        return std::nullopt;
    const auto received_utc_ms =
      std::chrono::duration_cast<std::chrono::milliseconds> (received_utc.time_since_epoch ())
        .count ();
    const auto remaining_ms = static_cast<std::int64_t> (*deadline_unix_ms) - received_utc_ms;
    if (remaining_ms <= 0)
        return std::nullopt;
    const auto max_remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
                                 std::chrono::steady_clock::time_point::max () - received_steady)
                                 .count ();
    if (remaining_ms >= max_remaining)
        return std::chrono::steady_clock::time_point::max ();
    return received_steady + std::chrono::milliseconds (remaining_ms);
}

} // namespace zlink::framework::runtime::messaging
