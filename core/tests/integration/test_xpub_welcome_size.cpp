/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

SETUP_TEARDOWN_TESTCONTEXT

void test ()
{
    void *pub = test_context_socket (ZLINK_SOCKET_XPUB);
    const std::string welcome (300, 'L');
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_pub_option (
      pub, ZLINK_PUB_OPT_WELCOME_MSG, welcome.data (), welcome.size ()));

    char small_buffer[16] = {};
    size_t buffer_size = sizeof (small_buffer);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_INVALID_ARGUMENT,
      zlink_get_pub_option (pub, ZLINK_PUB_OPT_WELCOME_MSG, small_buffer, &buffer_size));
    TEST_ASSERT_EQUAL_UINT (welcome.size (), buffer_size);

    std::string buffer (buffer_size, '\0');
    TEST_ASSERT_SUCCESS_ERRNO (zlink_get_pub_option (
      pub, ZLINK_PUB_OPT_WELCOME_MSG, &buffer[0], &buffer_size));
    TEST_ASSERT_EQUAL_UINT (welcome.size (), buffer_size);
    TEST_ASSERT_EQUAL_STRING_LEN (welcome.data (), buffer.data (), welcome.size ());

    test_context_socket_close (pub);
}

int main ()
{
    setup_test_environment ();

    UNITY_BEGIN ();
    RUN_TEST (test);
    return UNITY_END ();
}
