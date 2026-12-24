/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <array>
#include <chrono>
#include <cstddef>

namespace zlink::framework
{

// Location Store §8.1. Names one namespace of one Location Store.
struct store_id_t
{
    std::array<std::byte, 16> bytes{};
    friend bool operator== (const store_id_t &, const store_id_t &) = default;
};

} // namespace zlink::framework

namespace zlink::framework::runtime
{

// A Store time together with the Store that gave it. A livenessAck carries it.
struct store_time_t
{
    store_id_t store_id;
    std::chrono::system_clock::time_point store_now;

    bool operator== (const store_time_t &) const = default;
};

} // namespace zlink::framework::runtime
