/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_PROXY_HPP_INCLUDED__
#define __ZLINK_PROXY_HPP_INCLUDED__

namespace zlink
{
int proxy (class socket_base_t *frontend_,
           class socket_base_t *backend_,
           class socket_base_t *capture_);

#ifdef ZLINK_BUILD_TESTS
//  Which poller the proxy loop is about to block on.
enum test_proxy_wait_kind_t
{
    test_proxy_wait_in,
    test_proxy_wait_receive_blocked,
    test_proxy_wait_send_blocked,
    test_proxy_wait_both_blocked,
    test_proxy_wait_frontend_only,
    test_proxy_wait_backend_only
};
typedef void (*test_proxy_wait_hook_t) (test_proxy_wait_kind_t kind_,
                                        void *user_data_);

void test_fail_next_proxy_destination_send ();
//  Called on the proxy thread right before every blocking poller wait.
void test_set_proxy_wait_hook (test_proxy_wait_hook_t hook_, void *user_data_);
void test_reset_proxy_state ();
#endif
}

#endif
