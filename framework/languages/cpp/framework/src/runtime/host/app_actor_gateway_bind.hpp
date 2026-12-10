/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/host/bound_session_bind.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/timers/async_delay.hpp"

namespace zlink::framework::detail
{

std::vector<zlink::message_t> encode_bound_session_frame (const stream_runtime_t &runtime,
                                                          const stream_header_t &header,
                                                          const zlink::message_t &payload);

zlink::framework::task_t<zlink::framework::runtime::host::bound_session_bind_operation_result_t>
apply_bound_session_bind_async (
  std::weak_ptr<zlink::framework::detail::actor_gateway_state_t> weak_actor_gateway_runtime,
  std::weak_ptr<zlink::framework::detail::mesh_node_runtime_t> weak_application_mesh,
  std::shared_ptr<zlink::framework::detail::spot_node_builder_state_t> spot_state,
  zlink::framework::detail::stream_runtime_t stream_runtime,
  zlink::framework::actor_ref_t actor,
  zlink::framework::runtime::protocol::bound_session_bind_t bind,
  zlink::routing_id_t session_owner,
  std::uint64_t session_owner_generation,
  zlink::framework::location_owner_token_t session_owner_token,
  std::function<bool (std::uint32_t,
                      std::uint32_t,
                      std::optional<zlink::framework::runtime::protocol::stream_bind_reply_tail_t>)>
    submit_terminal_reply,
  zlink::framework::detail::delay_owner_t &delays,
  std::chrono::milliseconds callback_timeout);

} // namespace zlink::framework::detail
