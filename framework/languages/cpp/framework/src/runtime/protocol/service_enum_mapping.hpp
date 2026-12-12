/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/protocol/service_wire_codec.hpp"
#include "service-wire-v1.pb.h"

#include <algorithm>
#include <array>
#include <utility>

namespace zlink::framework::runtime::protocol::wire_enum
{
template <class Native, class Wire, std::size_t Size>
Wire encode (Native value, const std::pair<Native, Wire> (&table)[Size])
{
    const auto found = std::ranges::find (table, value, &std::pair<Native, Wire>::first);
    if (found == std::end (table))
        throw service_wire_error_t ("Value has no ServiceRecord enum mapping");
    return found->second;
}

template <class Native, class Wire, std::size_t Size>
Native decode (Wire value, const std::pair<Native, Wire> (&table)[Size])
{
    const auto found = std::ranges::find (table, value, &std::pair<Native, Wire>::second);
    if (found == std::end (table))
        throw service_wire_error_t ("Unknown ServiceRecord enum value");
    return found->first;
}

inline constexpr std::pair<request_terminal_result, service::v1::RequestTerminalResult> terminal_results[]{
  {request_terminal_result::ok, service::v1::REQUEST_TERMINAL_RESULT_OK},
  {request_terminal_result::timedOut, service::v1::REQUEST_TERMINAL_RESULT_TIMED_OUT},
  {request_terminal_result::notFound, service::v1::REQUEST_TERMINAL_RESULT_NOT_FOUND},
  {request_terminal_result::terminated, service::v1::REQUEST_TERMINAL_RESULT_TERMINATED},
  {request_terminal_result::protocolError, service::v1::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR},
  {request_terminal_result::internalError, service::v1::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR},
  {request_terminal_result::rejected, service::v1::REQUEST_TERMINAL_RESULT_REJECTED},
  {request_terminal_result::conflict, service::v1::REQUEST_TERMINAL_RESULT_CONFLICT},
  {request_terminal_result::busy, service::v1::REQUEST_TERMINAL_RESULT_BUSY},
  {request_terminal_result::notConnected, service::v1::REQUEST_TERMINAL_RESULT_NOT_CONNECTED},
  {request_terminal_result::invalidArgument, service::v1::REQUEST_TERMINAL_RESULT_INVALID_ARGUMENT},
  {request_terminal_result::invalidState, service::v1::REQUEST_TERMINAL_RESULT_INVALID_STATE},
  {request_terminal_result::notSupported, service::v1::REQUEST_TERMINAL_RESULT_NOT_SUPPORTED},
  {request_terminal_result::backpressured, service::v1::REQUEST_TERMINAL_RESULT_BACKPRESSURED},
};

inline constexpr std::pair<framework_error_code, service::v1::FrameworkErrorCode> failure_codes[]{
  {framework_error_code::actorRouteNotFound, service::v1::FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND},
  {framework_error_code::actorCreateFailed, service::v1::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED},
  {framework_error_code::actorAlreadyExists, service::v1::FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS},
  {framework_error_code::actorTypeMismatch, service::v1::FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH},
  {framework_error_code::spotCreateFailed, service::v1::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED},
  {framework_error_code::spotRouteNotFound, service::v1::FRAMEWORK_ERROR_CODE_SPOT_ROUTE_NOT_FOUND},
  {framework_error_code::spotTypeMismatch, service::v1::FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH},
  {framework_error_code::actorSessionNotBound, service::v1::FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND},
  {framework_error_code::handlerNotFound, service::v1::FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND},
  {framework_error_code::routeHandlerNotFound, service::v1::FRAMEWORK_ERROR_CODE_ROUTE_HANDLER_NOT_FOUND},
  {framework_error_code::actorDispatchHandlerNotFound, service::v1::FRAMEWORK_ERROR_CODE_ACTOR_DISPATCH_HANDLER_NOT_FOUND},
  {framework_error_code::payloadDecodeFailed, service::v1::FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED},
  {framework_error_code::routeNotConnected, service::v1::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED},
  {framework_error_code::requestTargetNotFound, service::v1::FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND},
  {framework_error_code::requestRejected, service::v1::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED},
  {framework_error_code::requestProtocolError, service::v1::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR},
  {framework_error_code::requestFailed, service::v1::FRAMEWORK_ERROR_CODE_REQUEST_FAILED},
  {framework_error_code::workerQueueFull, service::v1::FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL},
  {framework_error_code::workerTimedOut, service::v1::FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT},
  {framework_error_code::workerFailed, service::v1::FRAMEWORK_ERROR_CODE_WORKER_FAILED},
  {framework_error_code::actorLocationStale, service::v1::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE},
  {framework_error_code::actorCreateRejected, service::v1::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_REJECTED},
  {framework_error_code::spotGenerationStale, service::v1::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE},
  {framework_error_code::spotMoving, service::v1::FRAMEWORK_ERROR_CODE_SPOT_MOVING},
  {framework_error_code::relocationDataLost, service::v1::FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST},
};

inline constexpr std::pair<relocation_role_t, service::v1::RelocationRole> relocation_roles[]{
  {relocation_role_t::source, service::v1::RELOCATION_ROLE_SOURCE},
  {relocation_role_t::target, service::v1::RELOCATION_ROLE_TARGET},
  {relocation_role_t::coordinator, service::v1::RELOCATION_ROLE_COORDINATOR},
};

inline constexpr std::pair<session_relocation_seal_result_t, service::v1::SessionSealResult> seal_results[]{
  {session_relocation_seal_result_t::sealed, service::v1::SESSION_SEAL_RESULT_SEALED},
  {session_relocation_seal_result_t::binding_absent, service::v1::SESSION_SEAL_RESULT_BINDING_ABSENT},
};

inline constexpr std::pair<user_spot_create_result_t, service::v1::UserSpotCreateResult> spot_create_results[]{
  {user_spot_create_result_t::existing, service::v1::USER_SPOT_CREATE_RESULT_EXISTING},
  {user_spot_create_result_t::created, service::v1::USER_SPOT_CREATE_RESULT_CREATED},
  {user_spot_create_result_t::rejected, service::v1::USER_SPOT_CREATE_RESULT_REJECTED},
};

inline constexpr std::pair<mesh::service_node_state_t, service::v1::RuntimeState> node_states[]{
  {mesh::service_node_state_t::preparing, service::v1::RUNTIME_STATE_PREPARING},
  {mesh::service_node_state_t::serving, service::v1::RUNTIME_STATE_SERVING},
  {mesh::service_node_state_t::draining, service::v1::RUNTIME_STATE_DRAINING},
  {mesh::service_node_state_t::stopped, service::v1::RUNTIME_STATE_STOPPED},
  {mesh::service_node_state_t::error, service::v1::RUNTIME_STATE_ERROR},
};

inline constexpr std::pair<mesh::service_object_role_t, service::v1::ObjectRole> object_roles[]{
  {mesh::service_object_role_t::none, service::v1::OBJECT_ROLE_NONE},
  {mesh::service_object_role_t::client, service::v1::OBJECT_ROLE_CLIENT},
  {mesh::service_object_role_t::server, service::v1::OBJECT_ROLE_SERVER},
};

}
