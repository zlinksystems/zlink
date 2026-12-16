/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include "runtime/transport/transport_connection.hpp"
#include <zlink/stream_connector/contracts/zlink_stream_connector_options.hpp>
#include <zlink/stream_connector/contracts/zlink_stream_models.hpp>

#include <string>

namespace zlink::stream_connector::detail
{

struct quic_endpoint_t
{
    std::string host;
    std::uint16_t port;
};

std::optional<quic_endpoint_t> parse_quic_endpoint (const std::string &endpoint);
bool quic_requires_ca () noexcept;
std::optional<error_t> quic_module_residency_error (bool resident);
std::optional<error_t> keep_native_module_loaded ();

struct quic_failure_t
{
    std::optional<error_code_t> connect_error;
    close_reason_t connect_close_reason;
    std::optional<close_reason_t> connected_close_reason; // Empty defers to session-closing.
    bool fallback_eligible;

    error_code_t connected_error () const noexcept
    {
        return connected_close_reason == close_reason_t::protocol_error
                 ? error_code_t::frame_decode_failed
                 : error_code_t::disconnected;
    }
};

boost::system::error_code quic_disconnect_error (int reason) noexcept;
std::optional<int> quic_disconnect_reason (const boost::system::error_code &error) noexcept;
quic_failure_t classify_quic_failure (int reason) noexcept;
std::optional<quic_failure_t> quic_failure (const boost::system::error_code &error) noexcept;

void connect_quic_async (
  boost::asio::io_context &io_context,
  const quic_endpoint_t &endpoint,
  const connector_options_t &options,
  std::shared_ptr<transport_connect_control_t> control,
  std::function<void (boost::system::error_code, std::unique_ptr<stream_connection_t>)> completion);

} // namespace zlink::stream_connector::detail
