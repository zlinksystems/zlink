/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/protocol/operation_reply.hpp"


namespace zlink::framework::runtime::messaging
{

namespace pb = protocol::pb;

namespace
{
using kind_t = framework_error_kind_t;

// The first entry for each ErrorKind is its outgoing representation. Later entries
// retain incoming fine-code aliases and their existing diagnostic text.
struct wire_failure_mapping_t
{
    kind_t kind;
    pb::FrameworkErrorCode failure;
    pb::RequestTerminalResult terminal;
    const char *message;
    bool receive = true;
    pb::FrameworkErrorCode code_only_failure = failure;
};
constexpr wire_failure_mapping_t wire_failure_mapping[] = {
  {kind_t::not_found, pb::FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND,
   pb::REQUEST_TERMINAL_RESULT_NOT_FOUND, " failed because the target was not found."},
  {kind_t::not_found, pb::FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND,
   pb::REQUEST_TERMINAL_RESULT_NOT_FOUND, " failed because the actor route was not found."},
  {kind_t::not_found, pb::FRAMEWORK_ERROR_CODE_SPOT_ROUTE_NOT_FOUND,
   pb::REQUEST_TERMINAL_RESULT_NOT_FOUND, " failed because the spot route was not found."},
  {kind_t::not_found, pb::FRAMEWORK_ERROR_CODE_ROUTE_HANDLER_NOT_FOUND,
   pb::REQUEST_TERMINAL_RESULT_NOT_FOUND, " failed because the route handler was not found."},
  {kind_t::not_found, pb::FRAMEWORK_ERROR_CODE_ACTOR_DISPATCH_HANDLER_NOT_FOUND,
   pb::REQUEST_TERMINAL_RESULT_NOT_FOUND, " failed because the actor handler was not found."},
  {kind_t::already_exists, pb::FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS,
   pb::REQUEST_TERMINAL_RESULT_CONFLICT, " failed because the actor already exists."},
  {kind_t::type_mismatch, pb::FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH,
   pb::REQUEST_TERMINAL_RESULT_CONFLICT, " failed because the object type did not match."},
  {kind_t::type_mismatch, pb::FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH,
   pb::REQUEST_TERMINAL_RESULT_CONFLICT, " failed because the object type did not match."},
  {kind_t::not_configured, pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED,
   pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR, " failed.", false},
  {kind_t::rejected, pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED,
   pb::REQUEST_TERMINAL_RESULT_REJECTED, " was rejected."},
  {kind_t::rejected, pb::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_REJECTED,
   pb::REQUEST_TERMINAL_RESULT_REJECTED, " was rejected."},
  {kind_t::unavailable, pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED,
   pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR,
   " failed because the target route is not connected."},
  {kind_t::deadline_exceeded, pb::FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT,
   pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR, " timed out inside the worker."},
  {kind_t::shutting_down, pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
   pb::REQUEST_TERMINAL_RESULT_TERMINATED, nullptr, true,
   pb::FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED},
  {kind_t::protocol_error, pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR,
   pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR, " failed with a protocol error."},
  {kind_t::invalid_operation, pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED,
   pb::REQUEST_TERMINAL_RESULT_INVALID_STATE, nullptr, true,
   pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED},
  {kind_t::data_lost, pb::FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST,
   pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR, " failed because relocation data was lost."},
  {kind_t::internal_failure, pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED,
   pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR, " failed."},
  {kind_t::invalid_operation, pb::FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND,
   pb::REQUEST_TERMINAL_RESULT_NOT_FOUND, " failed because the actor session is not bound."},
  {kind_t::not_found, pb::FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND,
   pb::REQUEST_TERMINAL_RESULT_NOT_FOUND, " failed because the handler was not found."},
  {kind_t::protocol_error, pb::FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED,
   pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR, " failed because the payload could not be decoded."},
  // Legacy peers may still report an unavailable target as workerQueueFull.
  {kind_t::unavailable, pb::FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL,
   pb::REQUEST_TERMINAL_RESULT_REJECTED, " failed because the remote worker queue is full."},
  {kind_t::internal_failure, pb::FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED,
   pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR, " failed because actor creation failed."},
  {kind_t::internal_failure, pb::FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED,
   pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR, " failed because spot creation failed."},
  {kind_t::internal_failure, pb::FRAMEWORK_ERROR_CODE_WORKER_FAILED,
   pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR, " failed inside the worker."},
  {kind_t::unavailable, pb::FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE,
   pb::REQUEST_TERMINAL_RESULT_CONFLICT, " failed because the actor location was stale."},
  {kind_t::invalid_operation, pb::FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE,
   pb::REQUEST_TERMINAL_RESULT_CONFLICT, " failed because the spot generation was stale."},
  {kind_t::unavailable, pb::FRAMEWORK_ERROR_CODE_SPOT_MOVING, pb::REQUEST_TERMINAL_RESULT_CONFLICT,
   " failed because the spot is moving."}};

const wire_failure_mapping_t *outgoing_mapping (kind_t kind, std::uint32_t cause_code) noexcept
{
    const wire_failure_mapping_t *representative = nullptr;
    for (const auto &row : wire_failure_mapping) {
        if (row.kind != kind)
            continue;
        if (!representative)
            representative = &row;
        if (cause_code == pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED
            || (row.receive && cause_code == static_cast<std::uint32_t> (row.failure)))
            return &row;
    }
    return representative;
}
}

std::uint32_t wire_terminal_result (zlink::request_result_t result) noexcept
{
    switch (result) {
        case zlink::request_result_t::ok:
            return pb::REQUEST_TERMINAL_RESULT_OK;
        case zlink::request_result_t::timed_out:
            return pb::REQUEST_TERMINAL_RESULT_TIMED_OUT;
        case zlink::request_result_t::not_found:
            return pb::REQUEST_TERMINAL_RESULT_NOT_FOUND;
        case zlink::request_result_t::terminated:
            return pb::REQUEST_TERMINAL_RESULT_TERMINATED;
        case zlink::request_result_t::protocol_error:
            return pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR;
        case zlink::request_result_t::internal_error:
            return pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR;
        case zlink::request_result_t::rejected:
            return pb::REQUEST_TERMINAL_RESULT_REJECTED;
        case zlink::request_result_t::conflict:
            return pb::REQUEST_TERMINAL_RESULT_CONFLICT;
        case zlink::request_result_t::busy:
            return pb::REQUEST_TERMINAL_RESULT_BUSY;
        case zlink::request_result_t::not_connected:
            return pb::REQUEST_TERMINAL_RESULT_NOT_CONNECTED;
        case zlink::request_result_t::invalid_argument:
            return pb::REQUEST_TERMINAL_RESULT_INVALID_ARGUMENT;
        case zlink::request_result_t::invalid_state:
            return pb::REQUEST_TERMINAL_RESULT_INVALID_STATE;
        case zlink::request_result_t::not_supported:
            return pb::REQUEST_TERMINAL_RESULT_NOT_SUPPORTED;
        case zlink::request_result_t::backpressured:
            return pb::REQUEST_TERMINAL_RESULT_BACKPRESSURED;
    }
    return pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR;
}

std::optional<request_wire_failure_t>
request_failure_mapper_t::target_failure_reply (framework_error_kind_t kind,
                                                std::uint32_t cause_code) const
{
    const auto *row = outgoing_mapping (kind, cause_code);
    if (!row)
        return std::nullopt;
    return request_wire_failure_t{static_cast<std::uint32_t> (row->terminal),
                                  static_cast<std::uint32_t> (row->failure)};
}

std::optional<request_wire_failure_t>
request_failure_mapper_t::target_failure_reply (const std::exception_ptr &error) const
{
    if (error) {
        try {
            std::rethrow_exception (error);
        }
        catch (const framework_exception_t &typed) {
            return target_failure_reply (typed);
        }
        catch (const std::exception &failure) {
            return target_failure_reply (detail::is_cancellation_exception (failure)
                                           ? framework_error_kind_t::shutting_down
                                           : framework_error_kind_t::internal_failure);
        }
        catch (...) {
            // The caller retains the original exception; this selects only its wire terminal.
        }
    }
    return target_failure_reply (framework_error_kind_t::internal_failure);
}

std::uint32_t
request_failure_mapper_t::target_failure_code (framework_error_kind_t kind,
                                               std::uint32_t cause_code) const noexcept
{
    const auto *row = outgoing_mapping (kind, cause_code);
    return static_cast<std::uint32_t> (row ? row->code_only_failure
                                           : pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED);
}

framework_error_kind_t
request_failure_mapper_t::failure_code_kind (std::uint32_t failure_code) const noexcept
{
    for (const auto &row : wire_failure_mapping) {
        if (row.receive && failure_code != pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED
            && failure_code == static_cast<std::uint32_t> (row.failure))
            return row.kind;
    }
    return framework_error_kind_t::internal_failure;
}

std::optional<foundation::operation_terminal_t>
request_failure_mapper_t::transport_terminal (zlink::request_result_t terminal) const noexcept
{
    switch (terminal) {
        case zlink::request_result_t::timed_out:
            return foundation::operation_terminal_t::timed_out;
        case zlink::request_result_t::terminated:
            return foundation::operation_terminal_t::shutdown;
        case zlink::request_result_t::not_connected:
        case zlink::request_result_t::conflict:
        case zlink::request_result_t::busy:
        case zlink::request_result_t::backpressured:
            return foundation::operation_terminal_t::transport_failed;
        default:
            return std::nullopt;
    }
}

std::uint32_t
request_failure_mapper_t::reply_failure_code (std::uint32_t terminal_result) const noexcept
{
    pb::FrameworkErrorCode failure;
    switch (static_cast<pb::RequestTerminalResult> (terminal_result)) {
        case pb::REQUEST_TERMINAL_RESULT_NOT_FOUND:
            failure = pb::FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND;
            break;
        case pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR:
            failure = pb::FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR;
            break;
        case pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR:
            failure = pb::FRAMEWORK_ERROR_CODE_REQUEST_FAILED;
            break;
        case pb::REQUEST_TERMINAL_RESULT_REJECTED:
            failure = pb::FRAMEWORK_ERROR_CODE_REQUEST_REJECTED;
            break;
        default:
            failure = pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED;
            break;
    }
    return static_cast<std::uint32_t> (failure);
}

framework_exception_t
request_failure_mapper_t::completion_exception (request_result_t result,
                                                const std::string &operation_name) const
{
    switch (result) {
        case request_result_t::timed_out:
            return detail::make_boundary_exception (detail::boundary_error_t::timed_out,
                                                    operation_name + " timed out.");
        case request_result_t::not_connected:
            return detail::make_boundary_exception (
              detail::boundary_error_t::disconnected,
              operation_name + " failed because the target route is not connected.");
        case request_result_t::not_found:
            return framework_exception_t (framework_error_kind_t::not_found,
                                          operation_name
                                            + " failed because the target was not found.");
        case request_result_t::rejected:
            return framework_exception_t (framework_error_kind_t::rejected,
                                          operation_name + " was rejected.");
        case request_result_t::conflict:
        case request_result_t::busy:
            return framework_exception_t (framework_error_kind_t::unavailable,
                                          operation_name + " target is unavailable.");
        case request_result_t::protocol_error:
            return framework_exception_t (framework_error_kind_t::protocol_error,
                                          operation_name + " failed with a protocol error.");
        case request_result_t::invalid_argument:
        case request_result_t::invalid_state:
            return framework_exception_t (framework_error_kind_t::invalid_operation,
                                          operation_name + " is invalid in the current state.");
        case request_result_t::not_supported:
        case request_result_t::internal_error:
            return framework_exception_t (framework_error_kind_t::internal_failure,
                                          operation_name + " failed.");
        case request_result_t::terminated:
            return detail::make_boundary_exception (
              detail::boundary_error_t::shutdown,
              operation_name + " stopped because the runtime is shutting down.");
    }
    return framework_exception_t (framework_error_kind_t::internal_failure,
                                  operation_name + " failed.");
}

framework_exception_t
request_failure_mapper_t::error_header_exception (const std::string &error_code,
                                                  const std::string &error_message,
                                                  const std::string &operation_name) const
{
    if (error_code == "timeout") {
        return detail::make_boundary_exception (
          detail::boundary_error_t::timed_out,
          error_message.empty () ? operation_name + " timed out." : error_message);
    }
    if (error_code == "not_found") {
        return framework_exception_t (
          framework_error_kind_t::not_found,
          error_message.empty () ? operation_name + " failed because the target was not found."
                                 : error_message);
    }
    if (error_code == "already_exists") {
        return framework_exception_t (
          framework_error_kind_t::already_exists,
          error_message.empty () ? operation_name + " failed because the object already exists."
                                 : error_message);
    }
    if (error_code == "type_mismatch") {
        return framework_exception_t (
          framework_error_kind_t::type_mismatch,
          error_message.empty () ? operation_name + " failed because the type does not match."
                                 : error_message);
    }
    if (error_code == "not_configured") {
        return framework_exception_t (
          framework_error_kind_t::not_configured,
          error_message.empty () ? operation_name + " is not configured." : error_message);
    }
    if (error_code == "rejected") {
        return framework_exception_t (framework_error_kind_t::rejected,
                                      error_message.empty () ? operation_name + " was rejected."
                                                             : error_message);
    }
    if (error_code == "unavailable") {
        return detail::make_boundary_exception (
          detail::boundary_error_t::disconnected,
          error_message.empty () ? operation_name + " is unavailable." : error_message);
    }
    if (error_code == "not_connected") {
        return detail::make_boundary_exception (
          detail::boundary_error_t::disconnected,
          error_message.empty ()
            ? operation_name + " failed because the target route is not connected."
            : error_message);
    }
    if (error_code == "deadline_exceeded") {
        return detail::make_boundary_exception (
          detail::boundary_error_t::timed_out,
          error_message.empty () ? operation_name + " exceeded its deadline." : error_message);
    }
    if (error_code == "shutting_down") {
        return detail::make_boundary_exception (
          detail::boundary_error_t::shutdown,
          error_message.empty () ? operation_name + " stopped because the runtime is shutting down."
                                 : error_message);
    }
    if (error_code == "protocol_error") {
        return framework_exception_t (framework_error_kind_t::protocol_error,
                                      error_message.empty ()
                                        ? operation_name + " failed with a protocol error."
                                        : error_message);
    }
    if (error_code == "invalid_operation") {
        return framework_exception_t (framework_error_kind_t::invalid_operation,
                                      error_message.empty ()
                                        ? operation_name + " is invalid in the current state."
                                        : error_message);
    }
    if (error_code == "data_lost") {
        return framework_exception_t (framework_error_kind_t::data_lost,
                                      error_message.empty ()
                                        ? operation_name + " failed because required data was lost."
                                        : error_message);
    }
    if (error_code == "internal_failure") {
        return framework_exception_t (framework_error_kind_t::internal_failure,
                                      error_message.empty () ? operation_name + " failed."
                                                             : error_message);
    }
    if (error_code == "route_not_connected") {
        return detail::make_boundary_exception (
          detail::boundary_error_t::disconnected,
          error_message.empty ()
            ? operation_name + " failed because the target route is not connected."
            : error_message);
    }
    if (error_code == "request_target_not_found") {
        return framework_exception_t (
          framework_error_kind_t::not_found,
          error_message.empty () ? operation_name + " failed because the target was not found."
                                 : error_message);
    }
    if (error_code == "request_rejected") {
        return framework_exception_t (framework_error_kind_t::rejected,
                                      error_message.empty () ? operation_name + " was rejected."
                                                             : error_message);
    }
    if (error_code == "request_protocol_error") {
        return framework_exception_t (framework_error_kind_t::protocol_error,
                                      error_message.empty ()
                                        ? operation_name + " failed with a protocol error."
                                        : error_message);
    }
    if (error_code == "handler_not_found") {
        return framework_exception_t (
          framework_error_kind_t::not_found,
          error_message.empty () ? operation_name + " failed because the handler was not found."
                                 : error_message);
    }
    if (error_code == "payload_decode_failed") {
        return framework_exception_t (framework_error_kind_t::protocol_error,
                                      error_message.empty ()
                                        ? operation_name
                                            + " failed because the payload could not be decoded."
                                        : error_message);
    }
    return framework_exception_t (framework_error_kind_t::internal_failure,
                                  error_message.empty () ? operation_name + " failed."
                                                         : error_message);
}

framework_exception_t
request_failure_mapper_t::reply_header_exception (std::uint32_t terminal_result,
                                                  std::uint32_t failure_code,
                                                  const std::string &operation_name) const
{
    // Fine codes retain precedence even for an invalid terminal/code combination.
    // A reply without a fine code is classified by its terminal result.
    if (failure_code != static_cast<std::uint32_t> (pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED)) {
        for (const auto &row : wire_failure_mapping) {
            if (row.receive && failure_code == static_cast<std::uint32_t> (row.failure))
                return detail::with_failure_code (
                  framework_exception_t (row.kind, operation_name + row.message), failure_code);
        }
    }
    switch (static_cast<pb::RequestTerminalResult> (terminal_result)) {
        case pb::REQUEST_TERMINAL_RESULT_TIMED_OUT:
            return completion_exception (request_result_t::timed_out, operation_name);
        case pb::REQUEST_TERMINAL_RESULT_NOT_FOUND:
            return completion_exception (request_result_t::not_found, operation_name);
        case pb::REQUEST_TERMINAL_RESULT_TERMINATED:
            return completion_exception (request_result_t::terminated, operation_name);
        case pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR:
            return completion_exception (request_result_t::protocol_error, operation_name);
        case pb::REQUEST_TERMINAL_RESULT_REJECTED:
            return completion_exception (request_result_t::rejected, operation_name);
        case pb::REQUEST_TERMINAL_RESULT_CONFLICT:
        case pb::REQUEST_TERMINAL_RESULT_BUSY:
            // A terminal-only conflict/busy reply identifies an unavailable
            // remote target. Fine failures are handled above.
            return framework_exception_t (framework_error_kind_t::unavailable,
                                          operation_name
                                            + " failed because the remote target was busy.");
        case pb::REQUEST_TERMINAL_RESULT_BACKPRESSURED:
            return framework_exception_t (
              framework_error_kind_t::unavailable,
              operation_name + " failed because submission capacity is unavailable.");
        case pb::REQUEST_TERMINAL_RESULT_NOT_CONNECTED:
            return completion_exception (request_result_t::not_connected, operation_name);
        case pb::REQUEST_TERMINAL_RESULT_INVALID_ARGUMENT:
            return completion_exception (request_result_t::invalid_argument, operation_name);
        case pb::REQUEST_TERMINAL_RESULT_INVALID_STATE:
            return completion_exception (request_result_t::invalid_state, operation_name);
        case pb::REQUEST_TERMINAL_RESULT_NOT_SUPPORTED:
            return completion_exception (request_result_t::not_supported, operation_name);
        default:
            return completion_exception (request_result_t::internal_error, operation_name);
    }
}

} // namespace zlink::framework::runtime::messaging
