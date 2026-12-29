/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include <zlink/framework.hpp>
#include <functional>

namespace zlink::framework::detail
{
// Install before starting the hosts and remove after both hosts stop.
inline std::function<task_t<void> ()> before_unsettled_join_delivery;
}
#endif
