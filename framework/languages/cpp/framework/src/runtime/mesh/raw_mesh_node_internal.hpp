/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/diagnostics/mesh_trace.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"

namespace zlink::framework::runtime::mesh
{

namespace receive_detail
{
void trace_mesh_enabled (const std::string &message);
std::size_t raw_received_bytes (const service_mailbox_record_t &received) noexcept;
} // namespace receive_detail

namespace raw_mesh_reply_detail
{
foundation::operation_terminal_t
request_metric_terminal (const protocol::reply_header_t &reply) noexcept;
} // namespace raw_mesh_reply_detail

} // namespace zlink::framework::runtime::mesh

// Keep all string composition behind the opt-in gate. A function call would
// evaluate concatenation arguments before entering the function.
#define trace_mesh(message)                                                                        \
    do {                                                                                           \
        if (::zlink::framework::detail::mesh_trace_enabled ())                                     \
            ::zlink::framework::runtime::mesh::receive_detail::trace_mesh_enabled (message);       \
    } while (false)
