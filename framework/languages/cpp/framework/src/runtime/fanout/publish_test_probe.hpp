/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include <functional>

namespace zlink::framework::detail
{
// Set only on the external publishing thread in fanout tests.
inline thread_local std::function<void ()> before_native_publish;

// Installed before starting the hosts and cleared after both have stopped.
inline std::function<void ()> after_server_reply_submission;
inline std::function<void ()> before_publisher_context_shutdown;
}
#endif
