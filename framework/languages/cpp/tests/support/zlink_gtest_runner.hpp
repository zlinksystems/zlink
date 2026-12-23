/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <functional>

namespace zlink::framework::test
{
// Runs the GoogleTest cases of this process under one live completion owner.
// `select_cases` runs after every case is registered and before any case runs;
// the run fails when it returns false.
int run_google_tests (int argc, char **argv, const std::function<bool ()> &select_cases = {});
} // namespace zlink::framework::test
