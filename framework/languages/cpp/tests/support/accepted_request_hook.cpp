/* SPDX-License-Identifier: Elastic-2.0 */
#include "accepted_request_hook.hpp"

#include <zlink.h>

#include <condition_variable>
#include <mutex>
#include <utility>

namespace
{
// The hook object can go away as soon as its step ends, so what the two sides share lives here.
struct hook_state_t
{
    std::mutex mutex;
    std::condition_variable step_ended;
    const std::function<void ()> *pending = nullptr;
    const std::function<void ()> *running = nullptr;
    zlink_submit_result_t after = ZLINK_SUBMIT_OK;
};
hook_state_t hook;
}

namespace zlink::framework::test
{
accepted_request_hook_t::accepted_request_hook_t (std::function<void ()> step, after_t after) :
    _step (std::move (step))
{
    const std::lock_guard lock (hook.mutex);
    hook.pending = &_step;
    hook.after = after == after_t::accepted ? ZLINK_SUBMIT_OK : ZLINK_SUBMIT_BACKPRESSURED;
}

accepted_request_hook_t::~accepted_request_hook_t ()
{
    std::unique_lock lock (hook.mutex);
    if (hook.pending == &_step)
        hook.pending = nullptr;
    hook.step_ended.wait (lock, [this] { return hook.running != &_step; });
}

bool accepted_request_hook_t::ran () const
{
    std::unique_lock lock (hook.mutex);
    if (hook.pending == &_step)
        return false;
    hook.step_ended.wait (lock, [this] { return hook.running != &_step; });
    return true;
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
    std::unique_lock lock (hook.mutex);
    if (!hook.pending || result != hook.after)
        return result;
    hook.running = std::exchange (hook.pending, nullptr);
    lock.unlock ();
    (*hook.running) ();
    lock.lock ();
    hook.running = nullptr;
    hook.step_ended.notify_all ();
    return result;
}
}
