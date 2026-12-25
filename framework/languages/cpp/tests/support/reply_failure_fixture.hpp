/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/messaging/request_failure_mapper.hpp"
#include "service_wire_validator.generated.hpp"

namespace zlink::framework::test
{
// The shared error-mapping fixture records the pre-protobuf numeric contract.
inline std::uint32_t conformance_terminal_result (std::uint32_t fixture_value)
{
    switch (fixture_value) {
        case 0:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_OK;
        case 101:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_TIMED_OUT;
        case 102:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_NOT_FOUND;
        case 103:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_TERMINATED;
        case 104:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR;
        case 105:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR;
        case 106:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_REJECTED;
        case 107:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_CONFLICT;
        case 108:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_BUSY;
        case 109:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_NOT_CONNECTED;
        case 110:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_INVALID_ARGUMENT;
        case 111:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_INVALID_STATE;
        case 112:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_NOT_SUPPORTED;
        case 113:
            return ::zlink::framework::service::v1::REQUEST_TERMINAL_RESULT_BACKPRESSURED;
    }
    throw std::invalid_argument ("Unknown error mapping fixture value");
}

inline std::uint32_t conformance_failure_code (std::uint32_t fixture_value)
{
    switch (fixture_value) {
        case 0:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_UNSPECIFIED;
        case 1:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND;
        case 2:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED;
        case 3:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS;
        case 4:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH;
        case 5:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED;
        case 6:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_SPOT_ROUTE_NOT_FOUND;
        case 7:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH;
        case 8:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND;
        case 9:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND;
        case 10:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_ROUTE_HANDLER_NOT_FOUND;
        case 11:
            return ::zlink::framework::service::v1::
              FRAMEWORK_ERROR_CODE_ACTOR_DISPATCH_HANDLER_NOT_FOUND;
        case 12:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED;
        case 13:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED;
        case 14:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND;
        case 15:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED;
        case 16:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR;
        case 17:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_REQUEST_FAILED;
        case 18:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL;
        case 19:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT;
        case 20:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_WORKER_FAILED;
        case 21:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE;
        case 22:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_REJECTED;
        case 33:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE;
        case 34:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_SPOT_MOVING;
        case 35:
            return ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST;
    }
    throw std::invalid_argument ("Unknown error mapping fixture value");
}

inline bool
valid_service_reply_failure (::zlink::framework::service::v1::RequestTerminalResult terminal,
                             ::zlink::framework::service::v1::FrameworkErrorCode failure =
                               ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_UNSPECIFIED)
{
    ::zlink::framework::service::v1::Reply reply;
    reply.set_correlation (1);
    reply.set_terminal_result (terminal);
    if (failure != ::zlink::framework::service::v1::FRAMEWORK_ERROR_CODE_UNSPECIFIED)
        reply.set_failure_code (failure);
    (void) reply.mutable_tail ()->mutable_otherwise_case ();
    runtime::protocol::service_wire::ValidatorContext context;
    context.originalOperationKind =
      ::zlink::framework::service::v1::MESH_OPERATION_KIND_NODE_REQUEST;
    return !runtime::protocol::service_wire::validate (reply, context);
}

inline bool valid_service_reply_failure (const runtime::messaging::request_wire_failure_t &failure)
{
    return valid_service_reply_failure (
      static_cast<::zlink::framework::service::v1::RequestTerminalResult> (failure.terminal_result),
      static_cast<::zlink::framework::service::v1::FrameworkErrorCode> (failure.failure_code));
}
}
