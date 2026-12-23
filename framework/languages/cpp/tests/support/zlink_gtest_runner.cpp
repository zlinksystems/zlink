/* SPDX-License-Identifier: Elastic-2.0 */

// The test harness calls RUN_ALL_TESTS itself so that test registration and the
// run resolve to the same GoogleTest instance.
//
// vcpkg's x64-windows gmock.dll carries its own copy of GoogleTest and
// exports MakeAndRegisterTestInfo itself, while gtest_main.dll binds to
// gtest.dll and gmock_main.dll is self-contained again. Borrowing a packaged
// main therefore splits the registry: every TEST registers into one instance
// and the borrowed main runs zero tests from another, printing "does NOT link
// in any test case" and exiting 0 - which ctest reports as a pass.
//
// With this file compiled into the test binary, both the registrations and this
// call resolve through the same import, so there is one registry.

#include "zlink_gtest_runner.hpp"

#include <gtest/gtest.h>
#include <zlink/framework/contracts/dispatch/task.hpp>

#ifdef __linux__
#include "linux_thread_counts.hpp"
#include <cstdlib>
#include <iostream>

namespace
{
using zlink::framework::test::thread_counts;

class core_context_listener_t final : public testing::EmptyTestEventListener
{
  public:
    void OnTestProgramStart (const testing::UnitTest &) override
    {
        _baseline = thread_counts ().contexts;
    }

    void OnTestStart (const testing::TestInfo &) override { _before = thread_counts ().contexts; }

    void OnTestEnd (const testing::TestInfo &test) override
    {
        const auto counts = thread_counts ();
        std::cout << "[ CONTEXTS ] " << test.test_suite_name () << '.' << test.name ()
                  << " before=" << _before << " after=" << counts.contexts
                  << " threads=" << counts.threads << std::endl;
        if (counts.contexts != _baseline) {
            for (const auto &thread : counts.core_threads)
                std::cout << "[ CORE THREAD ] " << thread << std::endl;
        }
        EXPECT_EQ (counts.contexts, _baseline) << "Core contexts survived test teardown";
    }

  private:
    int _baseline = 0;
    int _before = 0;
};
} // namespace
#endif

namespace zlink::framework::test
{
namespace
{
completion_owner_t *test_completion_owner = nullptr;
}

void close_test_completion_owner ()
{
    // Only close the harness owner in a re-executed death-test child.
    test_completion_owner->close ();
}

int run_google_tests (int argc, char **argv, const std::function<bool ()> &select_cases)
{
    // The completion owner starts workers. Death-test children need a fresh
    // runtime instead of inheriting a dispatcher whose threads did not survive fork.
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    completion_owner_t completion_owner;
    test_completion_owner = &completion_owner;
    testing::InitGoogleTest (&argc, argv);
    if (select_cases && !select_cases ())
        return 1;
#ifdef __linux__
    if (std::getenv ("ZLINK_TEST_CHECK_CORE_CONTEXTS"))
        testing::UnitTest::GetInstance ()->listeners ().Append (new core_context_listener_t);
#endif
    return RUN_ALL_TESTS ();
}
}
