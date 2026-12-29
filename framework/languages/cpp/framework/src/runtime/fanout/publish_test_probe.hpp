/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include <atomic>

namespace zlink::framework::detail
{
// Set only on the external publishing thread in the shutdown test.
inline thread_local std::atomic_int *native_publish_started = nullptr;
}
#endif
