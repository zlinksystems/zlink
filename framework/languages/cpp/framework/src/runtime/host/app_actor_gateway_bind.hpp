/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/host/bound_session_bind.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/timers/async_delay.hpp"

namespace zlink::framework::detail
{

runtime::protocol::application_payload_t encode_bound_session_frame (const stream_header_t &header,
                                             const zlink::message_t &payload);

} // namespace zlink::framework::detail
