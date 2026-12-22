/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/foundation/operation_registry.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"

#include <zlink/Contracts/Messaging/request_result.hpp>
#include <zlink/framework/contracts/errors/error.hpp>

#include <optional>
#include <string>
#include <utility>

namespace zlink::framework::runtime::client_server
{

inline std::exception_ptr
client_server_operation_exception (foundation::operation_terminal_t terminal, std::string operation)
{
    switch (terminal) {
        case foundation::operation_terminal_t::timed_out:
            return std::make_exception_ptr (detail::make_boundary_exception (
              detail::boundary_error_t::timed_out, std::move (operation) + " timed out"));
        case foundation::operation_terminal_t::cancelled:
            return detail::make_cancellation_exception (std::move (operation) + " was cancelled");
        case foundation::operation_terminal_t::transport_failed:
        case foundation::operation_terminal_t::route_unavailable:
            return std::make_exception_ptr (
              detail::make_boundary_exception (detail::boundary_error_t::disconnected,
                                               std::move (operation) + " lost its connection"));
        case foundation::operation_terminal_t::shutdown:
            return std::make_exception_ptr (detail::make_boundary_exception (
              detail::boundary_error_t::shutdown,
              std::move (operation) + " stopped because the runtime is shutting down"));
        case foundation::operation_terminal_t::completed:
            break;
    }
    return std::make_exception_ptr (framework_exception_t (
      framework_error_kind_t::internal_failure, std::move (operation) + " did not complete"));
}

// Spec 03-client-server-channel.ko.md §7:
// ClientServer DEALER never addresses a named target RID. Core completes pending
// requests with ZLINK_REQUEST_NOT_FOUND on pipe disconnect or client disconnect(endpoint),
// both of which map to Unavailable (operation_terminal_t::transport_failed).
inline std::optional<foundation::operation_terminal_t>
client_server_transport_terminal (zlink::request_result_t terminal) noexcept
{
    if (terminal == zlink::request_result_t::not_found)
        return foundation::operation_terminal_t::transport_failed;
    return messaging::request_failure_mapper_t{}.transport_terminal (terminal);
}

} // namespace zlink::framework::runtime::client_server
