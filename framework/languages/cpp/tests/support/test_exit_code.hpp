/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include <cstdlib>
#include <iostream>

namespace zlink::framework::test
{

// Reports a failure number and returns EXIT_FAILURE in its place. POSIX keeps only the low
// 8 bits of an exit code, so a multiple of 256 would read as success.
inline int exit_code (int result)
{
    if (result == 0)
        return EXIT_SUCCESS;
    std::cerr << "test failed: result " << result << '\n';
    return EXIT_FAILURE;
}

} // namespace zlink::framework::test
