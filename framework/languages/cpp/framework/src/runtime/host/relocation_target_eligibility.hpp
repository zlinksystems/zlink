#pragma once

#include "runtime/locations/location_records.hpp"

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace zlink::framework
{

// During host preflight (05-host-relocation-flow §4), require every capability
// advertised by the source before closing admission. Apply the descriptor
// checks in §5, then have the caller confirm current peer admission. The
// caller also checks descriptor liveness.
bool relocation_host_target_eligible (const mesh_node_descriptor_t &source,
                                      const mesh_node_descriptor_t &candidate,
                                      std::int64_t effective_target_application_version);

struct relocation_spot_requirement_t
{
    placement_object_kind_t kind;
    std::string_view stable_type;
};

// After host preflight (§4), narrow candidates for one unit (§5) using only
// that unit's Spot (if any) and Actor types. The caller confirms current peer
// admission before applying placement weight.
bool relocation_unit_target_eligible (const mesh_node_descriptor_t &source,
                                      const mesh_node_descriptor_t &candidate,
                                      std::int64_t effective_target_application_version,
                                      std::optional<relocation_spot_requirement_t> spot,
                                      const std::vector<std::string> &actor_types);

// Applies node-wide placement weight to the final eligible candidate set (spec
// step 6) and returns the selected candidate key. Uses the framework's
// deterministic smooth weighted selector (no randomness), so a higher weight is
// preferred and the choice is reproducible. `candidates` are (key, weight)
// pairs; a zero weight is excluded. Returns nullopt when the set is empty or all
// weights are zero.
std::optional<std::string> select_weighted_relocation_target (
  std::span<const std::pair<std::string, std::uint32_t>> candidates);

}
