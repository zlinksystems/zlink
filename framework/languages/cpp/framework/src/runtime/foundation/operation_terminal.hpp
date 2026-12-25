/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <exception>

namespace zlink::framework::runtime::foundation
{

enum class operation_terminal_t
{
    completed,
    timed_out,
    cancelled,
    transport_failed,
    protocol_error,
    shutdown,
    route_unavailable
};

// The submission of one pending operation while it still waits for admission.
// Withdrawing it after admission, or twice, does nothing.
class waiting_submission_t
{
  public:
    virtual ~waiting_submission_t () = default;
    virtual void withdraw (std::exception_ptr failure) noexcept = 0;
};

} // namespace zlink::framework::runtime::foundation
