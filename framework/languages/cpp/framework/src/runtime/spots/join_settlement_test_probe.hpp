/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include <zlink/framework.hpp>
#include <functional>

namespace zlink::framework::detail
{
// Install before starting the hosts and remove after both hosts stop.
inline std::function<task_t<void> ()> before_preserved_join_delivery;
inline std::function<bool ()> fail_relocation_ready_submit;
inline std::function<task_t<void> ()> before_relocation_ready_reply_submit;
inline std::function<void (const spot_id_t &)> host_close_waiting_for_callbacks;
}
#endif
