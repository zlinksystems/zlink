/* SPDX-License-Identifier: MPL-2.0 */

#include "stream_quic_listener_fixture.hpp"

#include <cerrno>

namespace
{
void *context;
void *server;
void *monitor;
tls_test_files_t certificates;

void test_unassigned_addresses ()
{
    const char *const endpoints[] = {"udp://192.0.2.1:*", "udp://[2001:db8::1]:*"};
    zlink_bind_result_t results[2];
    int errors[2];
    for (int ipv6 = 0; ipv6 < 2; ++ipv6) {
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (server, ZLINK_OPT_IPV6, &ipv6, sizeof ipv6));
        results[ipv6] = zlink_bind (server, endpoints[ipv6]);
        errors[ipv6] = zlink_errno ();
    }
    for (int i = 0; i < 2; ++i) {
        TEST_ASSERT_EQUAL_INT_MESSAGE (ZLINK_BIND_INTERNAL_ERROR, results[i], endpoints[i]);
        TEST_ASSERT_EQUAL_INT_MESSAGE (EADDRNOTAVAIL, errors[i], endpoints[i]);
    }
}
}

void setUp ()
{
    certificates = make_tls_test_files ();
    open_stream_quic_test_listener (context, server, monitor, certificates, 1000);
}

void tearDown ()
{
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_monitor_close (&monitor));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_close (server));
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, zlink_ctx_term (context));
    cleanup_tls_test_files (certificates);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_unassigned_addresses);
    return UNITY_END ();
}
