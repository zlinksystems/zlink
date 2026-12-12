/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/protocol/service_enum_mapping.hpp"
#include "service_wire_validator.generated.hpp"

namespace zlink::framework::test
{
inline bool valid_service_reply_failure (
  service::v1::RequestTerminalResult terminal,
  service::v1::FrameworkErrorCode failure = service::v1::FRAMEWORK_ERROR_CODE_UNSPECIFIED)
{
    service::v1::Reply reply;
    reply.set_correlation (1);
    reply.set_terminal_result (terminal);
    if (failure != service::v1::FRAMEWORK_ERROR_CODE_UNSPECIFIED)
        reply.set_failure_code (failure);
    (void) reply.mutable_tail ()->mutable_otherwise_case ();
    runtime::protocol::service_wire::ValidatorContext context;
    context.frameCount = 1;
    context.originalOperationKind = service::v1::MESH_OPERATION_KIND_NODE_REQUEST;
    return !runtime::protocol::service_wire::validate (reply, context);
}

inline bool valid_service_reply_failure (const runtime::messaging::request_wire_failure_t &failure)
{
    namespace wire = runtime::protocol;
    const auto terminal = wire::wire_enum::encode (
      static_cast<wire::request_terminal_result> (failure.terminal_result),
      wire::wire_enum::terminal_results);
    if (failure.failure_code == 0)
        return valid_service_reply_failure (terminal);
    return valid_service_reply_failure (
      terminal, wire::wire_enum::encode (
                  static_cast<wire::framework_error_code> (failure.failure_code),
                  wire::wire_enum::failure_codes));
}
}
