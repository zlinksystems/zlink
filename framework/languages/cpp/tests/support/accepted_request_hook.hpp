/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <functional>

namespace zlink::framework::test
{
// Runs a step once, on the submitting thread, between the return of Core's zlink_request
// and the moment the binding learns its result.
// - accepted: Core took the request. A cancellation from this step is one that meets a
//   resubmission already started.
// - backpressured: the request has to wait. A cancellation from this step comes before the
//   submission has returned to the framework.
// The target links with zlink_request wrapped.
class accepted_request_hook_t
{
  public:
    enum class after_t
    {
        accepted,
        backpressured
    };

    explicit accepted_request_hook_t (std::function<void ()> step,
                                      after_t after = after_t::accepted);
    // Waits for a step that has started, so a test may leave this scope at any time.
    ~accepted_request_hook_t ();
    accepted_request_hook_t (const accepted_request_hook_t &) = delete;
    accepted_request_hook_t &operator= (const accepted_request_hook_t &) = delete;

    // The step has run to its end.
    bool ran () const;

  private:
    std::function<void ()> _step;
};
} // namespace zlink::framework::test
