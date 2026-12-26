/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <chrono>

namespace zlink::framework::test
{

// A margin close to the shortest one that startup accepts. Location runtime section 5 requires at
// least one second plus 0.05% of the isolation timeout and the margin, so this value fits an
// isolation timeout up to 198 seconds.
inline constexpr std::chrono::milliseconds short_owner_lease_fencing_margin{1100};

} // namespace zlink::framework::test
