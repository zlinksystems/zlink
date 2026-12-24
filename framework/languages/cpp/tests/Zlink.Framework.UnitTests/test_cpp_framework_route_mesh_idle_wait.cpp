/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/route_mesh_runtime_service_test_access.hpp"

#include <cassert>
#include <chrono>

int main (int, char **)
{
    using clock = std::chrono::steady_clock;
    using namespace std::chrono_literals;
    auto now = clock::time_point (10s);
    int refreshed = 0;
    int waits = 0;
    zlink::framework::runtime::route_mesh_runtime_service_test_access_t::pump_management (
      [&] { return now; },
      [&] {
          ++refreshed;
          now += 7s; // Store work may finish much later than its deadline.
      },
      [&] (clock::time_point due) {
          ++waits;
          assert (due == now + 100ms);
          if (waits == 2)
              return false; // Shutdown does not run another Store query.
          now = due;
          return true;
      });
    assert (waits == 2 && refreshed == 1);
    return 0;
}
