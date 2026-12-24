/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/actors/actor_ref_access.hpp"

#include <cstddef>
#include <cstdio>
#include <stdexcept>
#include <vector>

using namespace zlink::framework;

namespace
{
bool check (bool condition, const char *what)
{
    if (!condition)
        std::fprintf (stderr, "closed raw message check failed: %s\n", what);
    return condition;
}
}

int main (int, char **)
{
    detail::actor_gateway_runtime_t gateway;
    std::size_t dispatched = 0;
    bool dispatched_payload_valid = false;
    gateway.on_create (
      [&] (std::string, std::string, const std::optional<zlink::message_t> &request) {
          ++dispatched;
          dispatched_payload_valid = request && request->valid ();
          return result_t<actor_ref_t>::failure (framework_error_kind_t::rejected, "probe");
      });
    auto manager = gateway.manager ();

    auto empty = zlink::message_t::from (std::vector<std::uint8_t>{});
    if (!check (empty.valid () && empty.size () == 0, "live empty message"))
        return 1;
    const auto empty_result = manager.create ("probe", "empty", empty);
    if (!check (!empty_result && dispatched == 1 && dispatched_payload_valid,
                "live empty message reaches create dispatch"))
        return 1;

    auto closed = zlink::message_t::from (std::vector<std::uint8_t>{});
    closed.close ();
    if (!check (!closed.valid (), "closed message is invalid"))
        return 1;
    bool create_rejected = false;
    try {
        (void) manager.create ("probe", "closed-create", closed);
    }
    catch (const std::invalid_argument &) {
        create_rejected = true;
    }
    if (!check (create_rejected && dispatched == 1, "closed create rejected before dispatch"))
        return 1;

    bool get_or_create_rejected = false;
    try {
        (void) manager.get_or_create ("probe", "closed-get-or-create", closed);
    }
    catch (const std::invalid_argument &) {
        get_or_create_rejected = true;
    }
    if (!check (get_or_create_rejected && dispatched == 1,
                "closed get_or_create rejected before dispatch"))
        return 1;
    return 0;
}
