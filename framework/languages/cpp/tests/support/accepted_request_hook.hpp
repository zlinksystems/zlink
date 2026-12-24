/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <functional>

namespace zlink::framework::test
{
// Runs a step once, inside the binding's submission: after Core accepted the next
// request and before the binding learns it. A cancellation from this step is one that
// meets a resubmission already started. The target links with zlink_request wrapped.
class accepted_request_hook_t
{
  public:
    explicit accepted_request_hook_t (std::function<void ()> step);
    ~accepted_request_hook_t ();
    accepted_request_hook_t (const accepted_request_hook_t &) = delete;
    accepted_request_hook_t &operator= (const accepted_request_hook_t &) = delete;

    bool ran () const noexcept;

  private:
    std::function<void ()> _step;
};
} // namespace zlink::framework::test
