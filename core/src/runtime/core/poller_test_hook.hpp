/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_POLLER_TEST_HOOK_HPP_INCLUDED
#define ZLINK_POLLER_TEST_HOOK_HPP_INCLUDED

#if defined ZLINK_BUILD_TESTS && defined ZLINK_HAVE_EVENTFD
#include "utils/fd.hpp"

namespace zlink
{
enum class poller_test_phase_t
{
    before_kernel_wait,
    before_primary_ack,
    after_primary_ack,
    mailbox_flushed,
    before_eventfd_write
};

using poller_test_hook_t = void (*) (poller_test_phase_t, fd_t, void *);
void test_set_poller_hook (poller_test_hook_t hook_, void *data_);
void test_poller_phase (poller_test_phase_t phase_, fd_t fd_ = retired_fd);
}
#endif

#endif
