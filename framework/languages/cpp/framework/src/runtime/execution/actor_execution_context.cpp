/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/execution/actor_execution_context.hpp"

namespace zlink::framework::runtime
{

thread_local actor_execution_context_t current_actor_execution;

} // namespace zlink::framework::runtime
