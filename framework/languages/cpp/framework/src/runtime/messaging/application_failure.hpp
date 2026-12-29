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

inline framework_exception_t application_failure_from_current_exception (
  framework_error_kind_t kind = framework_error_kind_t::internal_failure)
{
    return detail::with_cause (detail::with_error_origin (
      framework_exception_t (kind, std::string (remote_application_failure_message)),
      detail::error_origin_t::application));
}

inline std::exception_ptr adjusted_handler_failure (framework_exception_t adjusted,
                                                    const framework_exception_t &original)
{
    // A codec can attach a typed cause with throw_with_nested. Carry that same object
    // when the reply message or Spot origin must change.
    const auto *nested = dynamic_cast<const std::nested_exception *> (&original);
    if (!nested || !nested->nested_ptr ())
        return std::make_exception_ptr (std::move (adjusted));
    try {
        nested->rethrow_nested ();
    }
    catch (...) {
        try {
            std::throw_with_nested (std::move (adjusted));
        }
        catch (...) {
            return std::current_exception ();
        }
    }
}

inline std::exception_ptr handler_failure (const std::exception_ptr &failure,
                                           bool application_origin = false)
{
    try {
        std::rethrow_exception (failure);
    }
    catch (const framework_exception_t &error) {
        const bool redact =
          detail::cause (error) && error.what () != remote_application_failure_message;
        const bool mark =
          application_origin && detail::error_origin (error) != detail::error_origin_t::application;
        if (!redact && !mark)
            return failure;
        auto adjusted = error;
        if (redact)
            adjusted = detail_with_message (std::move (adjusted),
                                            std::string (remote_application_failure_message));
        if (mark)
            adjusted =
              detail::with_error_origin (std::move (adjusted), detail::error_origin_t::application);

        return adjusted_handler_failure (std::move (adjusted), error);
    }
    catch (...) {
        return std::make_exception_ptr (application_failure_from_current_exception ());
    }
}

} // namespace zlink::framework::runtime::messaging
