/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/location_repository_values.hpp"

#include <chrono>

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
