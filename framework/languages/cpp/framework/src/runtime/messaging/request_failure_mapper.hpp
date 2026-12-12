/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "service-wire-v1.pb.h"
#include <zlink/framework/contracts/errors/result.hpp>
#include <zlink/Contracts/Messaging/request_result.hpp>
#include "runtime/foundation/operation_terminal.hpp"

#include <cstdint>
#include <optional>
#include <string>

namespace zlink
{
class message_t;
}

namespace zlink::framework::runtime::protocol
{
struct reply_header_t;
}

namespace zlink::framework::runtime::messaging
{

enum class request_result_t
{
    timed_out,
    not_connected,
    not_found,
    rejected,
    conflict,
    busy,
    protocol_error,
    invalid_argument,
    invalid_state,
    not_supported,
    terminated,
    internal_error
};

std::uint32_t wire_terminal_result (zlink::request_result_t result) noexcept;

struct request_wire_failure_t
{
    std::uint32_t terminal_result = service::v1::REQUEST_TERMINAL_RESULT_OK;
    std::uint32_t failure_code = service::v1::FRAMEWORK_ERROR_CODE_UNSPECIFIED;
};

class request_failure_mapper_t
{
  public:
    std::optional<foundation::operation_terminal_t>
    transport_terminal (zlink::request_result_t terminal) const noexcept;
    std::uint32_t reply_failure_code (std::uint32_t terminal_result) const noexcept;
    framework_exception_t completion_exception (request_result_t result,
                                                const std::string &operation_name) const;
    framework_exception_t error_header_exception (const std::string &error_code,
                                                  const std::string &error_message,
                                                  const std::string &operation_name) const;
    result_t<request_wire_failure_t>
    operation_reply_status (foundation::operation_terminal_t terminal,
                            const protocol::reply_header_t *reply) const;
    framework_exception_t reply_header_exception (std::uint32_t terminal_result,
                                                  std::uint32_t failure_code,
                                                  const std::string &operation_name) const;
    // Encodes a target Framework failure; source/native completion uses its own mapper.
    std::optional<request_wire_failure_t> target_failure_reply (
      framework_error_kind_t kind,
      std::uint32_t cause_code = service::v1::FRAMEWORK_ERROR_CODE_UNSPECIFIED) const;
    std::optional<request_wire_failure_t>
    target_failure_reply (const framework_exception_t &error) const
    {
        return target_failure_reply (error.kind (), detail::failure_code (error));
    }
    std::optional<request_wire_failure_t>
    target_failure_reply (const std::exception_ptr &error) const;
    std::uint32_t target_failure_code (
      framework_error_kind_t kind,
      std::uint32_t cause_code = service::v1::FRAMEWORK_ERROR_CODE_UNSPECIFIED) const noexcept;
    framework_error_kind_t failure_code_kind (std::uint32_t failure_code) const noexcept;
};

} // namespace zlink::framework::runtime::messaging
