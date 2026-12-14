/* SPDX-License-Identifier: MPL-2.0 */

#include <zlink/message/api.h>

#include <cstdint>
#include <cstring>
#include <unity.h>

namespace
{
int external_free_count = 0;

void count_external_free (void *, void *)
{
    ++external_free_count;
}

void assert_relocated_payload (zlink_msg_t *message_, const void *expected_,
                               size_t expected_size_)
{
    TEST_ASSERT_EQUAL_UINT64 (expected_size_, zlink_msg_size (message_));
    TEST_ASSERT_EQUAL_MEMORY (expected_, zlink_msg_data (message_),
                              expected_size_);
}

void test_inline_message_can_be_relocated_byte_for_byte ()
{
    const unsigned char payload[] = "inline payload";
    zlink_msg_t original;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&original, sizeof (payload)));
    memcpy (zlink_msg_data (&original), payload, sizeof (payload));
    void *const original_data = zlink_msg_data (&original);
    const size_t original_size = zlink_msg_size (&original);

    zlink_msg_t relocated;
    memcpy (&relocated, &original, sizeof (relocated));

    assert_relocated_payload (&relocated, payload, sizeof (payload));
    const uintptr_t relocated_address = reinterpret_cast<uintptr_t> (
      zlink_msg_data (&relocated));
    const uintptr_t relocated_begin = reinterpret_cast<uintptr_t> (&relocated);
    TEST_ASSERT_TRUE (zlink_msg_data (&relocated) != original_data);
    TEST_ASSERT_TRUE (relocated_address >= relocated_begin);
    TEST_ASSERT_TRUE (relocated_address + original_size
                      <= relocated_begin + sizeof (relocated));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&relocated));
}

void test_large_message_can_be_relocated_byte_for_byte ()
{
    const unsigned char payload[128] = "large heap payload";
    zlink_msg_t original;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK,
                           zlink_msg_init_size (&original, sizeof (payload)));
    memcpy (zlink_msg_data (&original), payload, sizeof (payload));
    void *const original_data = zlink_msg_data (&original);
    const size_t original_size = zlink_msg_size (&original);

    zlink_msg_t copy;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_init (&copy));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_copy (&copy, &original));
    zlink_config_result_t error = ZLINK_CONFIG_OK;
    TEST_ASSERT_EQUAL_INT (2, zlink_msg_refcnt (&original, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);

    zlink_msg_t relocated;
    memcpy (&relocated, &original, sizeof (relocated));

    assert_relocated_payload (&relocated, payload, sizeof (payload));
    TEST_ASSERT_EQUAL_PTR (original_data, zlink_msg_data (&relocated));
    TEST_ASSERT_EQUAL_UINT64 (original_size, zlink_msg_size (&relocated));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&relocated));
    TEST_ASSERT_EQUAL_INT (1, zlink_msg_refcnt (&copy, &error));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, error);
    assert_relocated_payload (&copy, payload, sizeof (payload));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&copy));
}

void test_zero_copy_message_can_be_relocated_byte_for_byte ()
{
    unsigned char payload[] = "zero-copy payload";
    const size_t payload_size = sizeof (payload);
    external_free_count = 0;
    zlink_msg_t original;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONFIG_OK,
      zlink_msg_init_data (&original, payload, payload_size,
                           count_external_free, NULL));
    void *const original_data = zlink_msg_data (&original);
    const size_t original_size = zlink_msg_size (&original);

    zlink_msg_t relocated;
    memcpy (&relocated, &original, sizeof (relocated));

    assert_relocated_payload (&relocated, payload, payload_size);
    TEST_ASSERT_EQUAL_PTR (original_data, zlink_msg_data (&relocated));
    TEST_ASSERT_EQUAL_UINT64 (original_size, zlink_msg_size (&relocated));
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_OK, zlink_msg_close (&relocated));
    TEST_ASSERT_EQUAL_INT (1, external_free_count);
}
}

void setUp ()
{
}

void tearDown ()
{
}

int main ()
{
    UNITY_BEGIN ();
    RUN_TEST (test_inline_message_can_be_relocated_byte_for_byte);
    RUN_TEST (test_large_message_can_be_relocated_byte_for_byte);
    RUN_TEST (test_zero_copy_message_can_be_relocated_byte_for_byte);
    return UNITY_END ();
}
