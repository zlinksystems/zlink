/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/errors/error.hpp>

#include <exception>
#include <string>
#include <string_view>
#include <utility>

namespace zlink::framework::runtime::messaging
{

inline constexpr std::string_view remote_application_failure_message = "The request failed.";

inline framework_exception_t application_failure_from_current_exception (
  framework_error_kind_t kind = framework_error_kind_t::internal_failure)
{
    std::string message (remote_application_failure_message);
    try {
        throw;
    }
    catch (const std::exception &error) {
        message = error.what ();
    }
    catch (...) {
    }
    return detail::with_error_origin (
      framework_exception_t (kind, std::move (message)),
      zlink::framework::detail::error_origin_t::application);
}

inline std::string_view remote_failure_message (const framework_exception_t &error) noexcept
{
    return detail::error_origin (error) == zlink::framework::detail::error_origin_t::application
             ? remote_application_failure_message
             : std::string_view (error.what ());
}

} // namespace zlink::framework::runtime::messaging
