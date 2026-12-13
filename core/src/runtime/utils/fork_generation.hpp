/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_FORK_GENERATION_HPP_INCLUDED__
#define __ZLINK_FORK_GENERATION_HPP_INCLUDED__

#ifdef HAVE_FORK
#include <atomic>
#include <cstdint>

namespace zlink
{
namespace fork_generation
{
// Capture during construction. In a forked child, inherited signalers
// neither send nor wait for signals, and newly constructed objects can do both.
// Only forks that run pthread_atfork handlers (such as fork(3)) are detected.
// A child created by clone or a raw fork system call is not detected.
uint64_t capture ();

extern std::atomic<uint64_t> generation;

inline uint64_t current ()
{
    return generation.load (std::memory_order_relaxed);
}
}
}
#endif

#endif
