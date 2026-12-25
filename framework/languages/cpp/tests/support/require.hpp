/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <source_location>
#include <stdexcept>
#include <string>

namespace zlink::framework::test
{
// A check that every build runs. An assert disappears with NDEBUG, and what it calls with it.
inline void require (bool condition,
                     const std::source_location where = std::source_location::current ())
{
    if (!condition)
        throw std::runtime_error (std::string ("FAILED: ") + where.file_name () + ":"
                                  + std::to_string (where.line ()));
}
}
