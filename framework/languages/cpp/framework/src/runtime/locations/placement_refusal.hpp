/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"

namespace zlink::framework::runtime
{

enum class placement_refusal_t
{
    exclude_run,
    refresh_authority,
    terminal
};

// Location runtime §§7–7.1. Only a confirmed target reply can establish refusal.
inline placement_refusal_t placement_refusal (std::uint32_t code) noexcept
{
    switch (code) {
        case protocol::pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED:
            return placement_refusal_t::exclude_run;
        case protocol::pb::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE:
        case protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING:
        case protocol::pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE:
            return placement_refusal_t::refresh_authority;
        default:
            return placement_refusal_t::terminal;
    }
}

} // namespace zlink::framework::runtime
