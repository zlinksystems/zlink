/* SPDX-License-Identifier: Elastic-2.0 */

#include "zlink_gtest_runner.hpp"

int main (int argc, char **argv)
{
    return zlink::framework::test::run_google_tests (argc, argv);
}
