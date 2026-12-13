/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/protocol/service_wire_codec.hpp"

namespace zlink::framework::runtime::messaging
{
result_t<request_wire_failure_t>
request_failure_mapper_t::operation_reply_status (foundation::operation_terminal_t terminal,
                                                  const protocol::reply_header_t *reply) const
{
    using operation_terminal_t = foundation::operation_terminal_t;
    using result_type = result_t<request_wire_failure_t>;
    auto status = protocol::pb::REQUEST_TERMINAL_RESULT_INTERNAL_ERROR;
    switch (terminal) {
        case operation_terminal_t::completed:
            return result_type::success ({protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                          protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED});
        case operation_terminal_t::shutdown:
            return detail::boundary_failure<request_wire_failure_t> (
              detail::boundary_error_t::shutdown, "MeshNode operation owner is closed");
        case operation_terminal_t::timed_out:
            status = protocol::pb::REQUEST_TERMINAL_RESULT_TIMED_OUT;
            break;
        case operation_terminal_t::route_unavailable:
            status = protocol::pb::REQUEST_TERMINAL_RESULT_NOT_CONNECTED;
            break;
        case operation_terminal_t::protocol_error:
            status = protocol::pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR;
            break;
        default:
            break;
    }

    if (reply)
        return result_type::success ({reply->terminal_result, reply->failure_code});
    return result_type::success (
      {static_cast<std::uint32_t> (status), protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED});
}
} // namespace zlink::framework::runtime::messaging
