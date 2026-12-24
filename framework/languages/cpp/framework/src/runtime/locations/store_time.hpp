/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <array>
#include <chrono>
#include <cstdint>

namespace zlink::framework::runtime
{

// Location Store §8.1: the random value that names one Store namespace.
using store_id_t = std::array<std::uint8_t, 16>;

// A Store time together with the Store that gave it. A livenessAck carries it.
struct store_time_t
{
    store_id_t store_id;
    std::chrono::system_clock::time_point store_now;

    bool operator== (const store_time_t &) const = default;
};

} // namespace zlink::framework::runtime
