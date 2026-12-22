/* SPDX-License-Identifier: MPL-2.0 */

#include "testutil.hpp"
#include "testutil_unity.hpp"

#include "api/monitoring/timer_api_internal.hpp"

#include <atomic>
#include <chrono>
#include <thread>

void setUp () {}
void tearDown () {}

namespace
{
void test_timer_start_rejects_destroyed_handle_during_destroy_wait ()
{
    void *handle = zlink_timer_new ();
    TEST_ASSERT_NOT_NULL (handle);

    timer_handle_t *timer = as_timer_handle (handle);
    TEST_ASSERT_NOT_NULL (timer);

    {
        std::lock_guard<std::mutex> lock (timer->mutex);
        timer->scheduler_busy_refs = 1;
    }

    std::atomic<zlink_close_result_t> destroy_rc (ZLINK_CLOSE_INVALID_HANDLE);
    std::thread destroy_thread (
      [&handle, &destroy_rc] () { destroy_rc.store (zlink_timer_destroy (&handle)); });

    bool observed_destroyed = false;
    const auto deadline =
      std::chrono::steady_clock::now () + std::chrono::seconds (5);
    while (std::chrono::steady_clock::now () < deadline) {
        {
            std::lock_guard<std::mutex> lock (timer->mutex);
            if (timer->destroyed) {
                observed_destroyed = true;
                break;
            }
        }
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }
    TEST_ASSERT_TRUE (observed_destroyed);

    const zlink_config_result_t start_rc =
      zlink_timer_start (timer, 10 * 1000 * 1000ULL, 1);
    const int start_errno = zlink_errno ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CONFIG_INVALID_HANDLE, start_rc);
    TEST_ASSERT_EQUAL_INT (EFAULT, start_errno);

    {
        std::lock_guard<std::mutex> lock (timer->mutex);
        TEST_ASSERT_TRUE (timer->destroyed);
        TEST_ASSERT_FALSE (timer->running);
        TEST_ASSERT_FALSE (timer->scheduler_registered);
        timer->scheduler_busy_refs = 0;
        // The destroying thread frees the timer once it can take this lock.
        timer->cv.notify_all ();
    }

    destroy_thread.join ();
    TEST_ASSERT_EQUAL_INT (ZLINK_CLOSE_OK, destroy_rc.load ());
    TEST_ASSERT_NULL (handle);
}
} // namespace

int main ()
{
    setup_test_environment ();

    UNITY_BEGIN ();
    RUN_TEST (test_timer_start_rejects_destroyed_handle_during_destroy_wait);
    return UNITY_END ();
}
