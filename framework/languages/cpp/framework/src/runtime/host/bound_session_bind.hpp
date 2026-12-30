/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/timers/async_delay.hpp"

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>

namespace zlink::framework::detail
{

class mesh_node_runtime_t;

task_t<runtime::host::bound_session_bind_operation_result_t> apply_bound_session_bind_async (
  std::weak_ptr<actor_gateway_state_t> weak_actor_gateway_runtime,
  std::function<std::shared_ptr<runtime::host::public_host_runtime_t> ()> native_owner,
  std::shared_ptr<spot_node_builder_state_t> spot_state,
  actor_ref_t actor,
  runtime::protocol::bound_session_bind_t bind,
  zlink::routing_id_t session_owner,
  std::uint64_t session_owner_generation,
  location_owner_token_t session_owner_token,
  std::function<
    bool (std::uint32_t, std::uint32_t, std::optional<runtime::protocol::stream_bind_reply_tail_t>)>
    submit_terminal_reply,
  delay_owner_t &delays,
  std::chrono::milliseconds callback_timeout,
  std::string mesh_name = {},
  std::weak_ptr<mesh_node_runtime_t> mesh_node = {});

} // namespace zlink::framework::detail
