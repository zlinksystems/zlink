/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_BLOCKING_RECEIVE_TEST_HOOK_HPP_INCLUDED
#define ZLINK_BLOCKING_RECEIVE_TEST_HOOK_HPP_INCLUDED

#ifdef ZLINK_BUILD_TESTS
namespace zlink
{
enum class blocking_receive_test_phase_t
{
    after_first_miss,
    before_mailbox_wait
};

using blocking_receive_test_hook_t = void (*) (blocking_receive_test_phase_t,
                                               void *);
// The receiver installs the hook on its own thread.
void test_set_blocking_receive_hook (blocking_receive_test_hook_t hook_,
                                     void *data_);
void test_blocking_receive_phase (blocking_receive_test_phase_t phase_);
}
#endif

#endif
