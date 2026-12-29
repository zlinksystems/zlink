/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <zlink/http_client/contracts/client.hpp>

#include <boost/system/error_code.hpp>

#include <chrono>
#include <exception>
#include <string>

namespace zlink::http_client::detail
{

zlink::framework::framework_exception_t request_internal_failure_error (const std::string &message);
zlink::framework::framework_exception_t request_protocol_error (const std::string &message);
zlink::framework::framework_exception_t request_unavailable_error (const std::string &message);
zlink::framework::framework_exception_t response_body_limit_error (const std::string &message);
zlink::framework::result_t<raw_http_response_t> request_timeout_error (const std::string &message);
zlink::framework::result_t<raw_http_response_t> timeout_before_exchange ();
bool deadline_passed (std::chrono::steady_clock::time_point deadline);
[[noreturn]] void throw_deadline_error ();
void throw_if_system_error (const boost::system::error_code &error);
zlink::framework::result_t<raw_http_response_t> map_transport_exception (const std::exception &ex);
zlink::framework::result_t<raw_http_response_t> map_unexpected_exception (const std::exception &ex);

} // namespace zlink::http_client::detail
