/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <functional>
#include <utility>

namespace zlink::framework::runtime
{

void enter_framework_thread () noexcept;
void leave_framework_thread () noexcept;
bool is_framework_thread () noexcept;

class framework_thread_scope_t
{
  public:
    framework_thread_scope_t () noexcept { enter_framework_thread (); }
    framework_thread_scope_t (const framework_thread_scope_t &) = delete;
    framework_thread_scope_t &operator= (const framework_thread_scope_t &) = delete;
    ~framework_thread_scope_t () { leave_framework_thread (); }
};

template <typename Work> auto framework_thread_entry (Work &&work)
{
    return [work = std::forward<Work> (work)] () mutable {
        framework_thread_scope_t framework_thread;
        std::invoke (work);
    };
}

} // namespace zlink::framework::runtime
