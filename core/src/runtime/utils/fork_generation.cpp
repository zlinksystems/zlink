/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "utils/fork_generation.hpp"

#ifdef HAVE_FORK
#include "utils/err.hpp"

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
    // A function-local static runs the registration once through the
    // __cxa_guard path. std::call_once is not used because libstdc++
    // implements it with initial-exec thread_local state (__once_call), which
    // breaks the no-static-TLS rule for a dlopen-able libzlink
    // (core_external_ie_tls).
    static const int registration = [] {
        const int rc = pthread_atfork (nullptr, nullptr, advance_generation_in_child);
        posix_assert (rc);
        return rc;
    }();
    (void) registration;
    return current ();
}
#endif
