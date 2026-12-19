#ifndef BENCH_MULTI_START_DELAY_HPP
#define BENCH_MULTI_START_DELAY_HPP

#include <chrono>

// SENDSEND clients start without a runner gate. Both libraries wait this long between
// the last ready connection and the first window, so the server can settle its limits.
inline constexpr std::chrono::milliseconds sendsend_start_delay (100);

#endif
