/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/dispatch/offload_executor.hpp"

#include <memory>

namespace zlink::framework::detail
{

std::shared_ptr<runtime::offload_executor_t> handler_invocation_executor ();

// Allows the ClientServer synchronous fast path to keep permit_t on the stack
// while promoting it to heap storage only when handler filters are active.
runtime::application_job_queue_t::permit_t *&current_pending_permit_slot () noexcept;

class pending_permit_scope_t
{
  public:
    explicit pending_permit_scope_t (runtime::application_job_queue_t::permit_t *permit) noexcept :
        _previous (current_pending_permit_slot ())
    {
        current_pending_permit_slot () = permit;
    }

    ~pending_permit_scope_t () noexcept { current_pending_permit_slot () = _previous; }

    pending_permit_scope_t (const pending_permit_scope_t &) = delete;
    pending_permit_scope_t &operator= (const pending_permit_scope_t &) = delete;

  private:
    runtime::application_job_queue_t::permit_t *_previous;
};

} // namespace zlink::framework::detail
