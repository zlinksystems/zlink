/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "utils/fork_generation.hpp"

#ifdef HAVE_FORK
#include "utils/err.hpp"

#include <mutex>
#include <pthread.h>

std::atomic<uint64_t> zlink::fork_generation::generation {0};

namespace
{
void advance_generation_in_child ()
{
    // The atfork handler performs only an async-signal-safe lock-free increment.
    static_assert (std::atomic<uint64_t>::is_always_lock_free,
                   "The fork generation counter must be lock-free");
    zlink::fork_generation::generation.fetch_add (1, std::memory_order_relaxed);
}
}

uint64_t zlink::fork_generation::capture ()
{
    static std::once_flag registration;
    std::call_once (registration, [] {
        const int rc = pthread_atfork (nullptr, nullptr, advance_generation_in_child);
        posix_assert (rc);
    });
    return current ();
}
#endif
