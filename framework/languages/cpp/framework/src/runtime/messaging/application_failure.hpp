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

inline std::string_view remote_failure_message (const framework_exception_t &error) noexcept
{
    return detail::cause (error) ? remote_application_failure_message
                                 : std::string_view (error.what ());
}

inline framework_exception_t handler_failure (framework_exception_t error)
{
    if (!detail::cause (error))
        return error;
    return detail_with_message (std::move (error),
                                std::string (remote_application_failure_message));
}

inline framework_exception_t application_failure_from_current_exception (
  framework_error_kind_t kind = framework_error_kind_t::internal_failure)
{
    return detail::with_cause (detail::with_error_origin (
      framework_exception_t (kind, std::string (remote_application_failure_message)),
      detail::error_origin_t::application));
}

inline framework_exception_t handler_failure (const std::exception_ptr &failure)
{
    try {
        std::rethrow_exception (failure);
    }
    catch (const framework_exception_t &error) {
        return handler_failure (error);
    }
    catch (...) {
        return application_failure_from_current_exception ();
    }
}

} // namespace zlink::framework::runtime::messaging
