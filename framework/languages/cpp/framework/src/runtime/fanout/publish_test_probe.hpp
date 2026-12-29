/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include <functional>

namespace zlink::framework::detail
{
// Set only on the external publishing thread in fanout tests.
inline thread_local std::function<void ()> before_native_publish;
}
#endif
