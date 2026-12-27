/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <chrono>
#include <ratio>

namespace zlink::framework::runtime
{

// The clock of the execution right (Location runtime §5.1). It never goes back and it counts the
// time the host sleeps. steady_clock does not count that time on Linux, so its time points must
// not mix with these; being a clock type of its own makes the compiler reject that.
struct execution_clock_t
{
    using rep = std::chrono::nanoseconds::rep;
    using period = std::nano;
    using duration = std::chrono::nanoseconds;
    using time_point = std::chrono::time_point<execution_clock_t>;
    static constexpr bool is_steady = true;

    static time_point now () noexcept;
};

} // namespace zlink::framework::runtime
