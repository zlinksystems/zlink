/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/location_repository.hpp"

#include <optional>

namespace zlink::framework::runtime
{

// Location Store §8.1. Reading and creating are separate: a process that already remembers a
// Store ID only reads, because creating one in an emptied Store would hide that the Store changed.
store_id_t new_store_id ();
task_t<std::optional<store_id_t>> read_store_id (location_store_t &store);
task_t<store_id_t> read_or_create_store_id (location_store_t &store);

// Compares bytes, not the provider version: a rebuilt Store may issue the same version again.
store_condition_t store_id_condition (const store_id_t &id);

} // namespace zlink::framework::runtime
