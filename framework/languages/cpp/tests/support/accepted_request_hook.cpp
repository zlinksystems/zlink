/* SPDX-License-Identifier: Elastic-2.0 */
#include "accepted_request_hook.hpp"

#include <zlink.h>

#include <atomic>
#include <utility>

namespace
{
std::atomic<const std::function<void ()> *> pending_step{nullptr};
}

namespace zlink::framework::test
{
accepted_request_hook_t::accepted_request_hook_t (std::function<void ()> step) :
    _step (std::move (step))
{
    pending_step.store (&_step);
}

accepted_request_hook_t::~accepted_request_hook_t ()
{
    pending_step.store (nullptr);
}

bool accepted_request_hook_t::ran () const noexcept
{
    return pending_step.load () != &_step;
}
} // namespace zlink::framework::test

extern "C" {
zlink_submit_result_t __real_zlink_request (void *,
                                            const zlink_routing_id_t *,
                                            zlink_msg_t *,
                                            size_t,
                                            zlink_send_flags_t,
                                            uint32_t,
                                            void *,
                                            zlink_completion_id_t *);
zlink_submit_result_t __wrap_zlink_request (void *socket,
                                            const zlink_routing_id_t *target,
                                            zlink_msg_t *parts,
                                            size_t part_count,
                                            zlink_send_flags_t flags,
                                            uint32_t timeout_ms,
                                            void *user_context,
                                            zlink_completion_id_t *completion_id)
{
    const auto result = __real_zlink_request (socket, target, parts, part_count, flags, timeout_ms,
                                              user_context, completion_id);
    if (result == ZLINK_SUBMIT_OK)
        if (const auto *step = pending_step.exchange (nullptr))
            (*step) ();
    return result;
}
}
