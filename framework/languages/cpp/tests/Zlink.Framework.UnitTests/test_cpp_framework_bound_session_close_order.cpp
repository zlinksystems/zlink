/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include "runtime/stateful/public_host_runtime.hpp"

#include <zlink/framework.hpp>

#include <iostream>
#include <memory>

namespace
{
namespace host = zlink::framework::runtime::host;
using namespace zlink::framework;
using namespace zlink::framework::detail;

int reply_submission_precedes_close ()
{
    unsigned failures = 0;
    for (unsigned iteration = 0; iteration != 40; ++iteration) {
        const auto owner_rid = zlink::routing_id_t::from ("ordered-session-owner");
        const auto actor_rid = zlink::routing_id_t::from ("ordered-actor-owner");
        const auto client_rid = zlink::routing_id_t::from ("ordered-client");
        auto owner = std::make_shared<host::public_host_runtime_t> (host::host_options_t{
          .mesh = {.descriptor = {.mesh_name = "ordered-close",
                                  .node_routing_id = owner_rid.to_bytes (),
                                  .lifecycle_generation = 11,
                                  .descriptor_revision = 1,
                                  .advertised_endpoint = "tcp://127.0.0.1:0"},
                   .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
        const runtime::stateful::object_ref_t actor{runtime::stateful::object_kind_t::actor,
                                                    "ordered-actor",
                                                    7,
                                                    13,
                                                    "ordered-close",
                                                    actor_rid.to_string ()};
        unsigned closes = 0;
        const auto connection =
          owner->sessions ().open (client_rid.to_hex (), {}, owner_rid, 11, [&] () -> task_t<void> {
              ++closes;
              co_return;
          });
        const auto [bind_error, binding] =
          owner->sessions ().bind_remote (connection, actor, 11, 19);
        if (bind_error != runtime::stateful::stateful_error_t::none)
            return 1;
        const runtime::protocol::retired_bound_session_route_fence_t fence{
          owner_rid.to_bytes (),     11, "session-owner", 23, client_rid.to_bytes (),
          binding.binding_generation};
        const runtime::protocol::bound_session_close_t close{0, actor.key, actor.object_generation,
                                                             fence};
        auto [admission, dispatch] = owner->sessions ().admit_inbound (binding);
        if (admission != runtime::stateful::stateful_error_t::none || !dispatch)
            return 2;

        // This active ingress stands for the reply that the Session handler
        // has received from the bound Actor but has not yet submitted to STREAM.
        auto pending_close = owner->sessions ().close_current (close, fence);
        const bool overtaken = closes != 0 || pending_close.await_ready ();

        (void) owner->sessions ().complete_inbound (*dispatch);
        const auto terminal = pending_close.result ();
        if (overtaken || !terminal || closes != 1)
            ++failures;
        owner->close ();
    }
    std::cerr << "reply submission -> close: " << failures << "/40 ordering failures\n";
    return failures == 0 ? 0 : 1;
}

} // namespace

int main (int, char **)
{
    completion_owner_t completion_owner;
    runtime::install_host_context_hooks ();
    return reply_submission_precedes_close ();
}
