/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/locations/location_repository.hpp"

#include <functional>
#include <optional>
#include <string>

namespace zlink::framework::runtime
{

// What the Location runtime gives the object owner to confirm its objects after an outage.
struct execution_recovery_t
{
    // Reads the authority this host remembers for the object. A given snapshot first replaces
    // it if it still has the expected Store version.
    using record_t = std::function<task_t<std::optional<authority_snapshot_t>> (
      std::string, std::optional<authority_snapshot_t>)>;

    // The token that the host holds now. A remembered record that names an older one needs a
    // new confirmation, even if this outage confirmed it before.
    location_owner_token_t owner;
    std::function<task_t<serial_execution_queue_t::execution_operation_t> (
      authority_key_t, authority_snapshot_t, record_t)>
      confirm;
};

} // namespace zlink::framework::runtime
