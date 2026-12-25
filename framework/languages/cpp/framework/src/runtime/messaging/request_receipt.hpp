/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <chrono>

namespace zlink::framework::runtime::messaging
{

// Both clocks, read together when a request was received.
struct request_receipt_t
{
    std::chrono::system_clock::time_point utc;
    std::chrono::steady_clock::time_point at;

    static request_receipt_t now () noexcept
    {
        return {std::chrono::system_clock::now (), std::chrono::steady_clock::now ()};
    }
};

} // namespace zlink::framework::runtime::messaging
