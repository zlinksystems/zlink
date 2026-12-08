/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/mesh_node_vertical_cases.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include "../support/mesh_node_vertical_transport_fixture.hpp"
#include <cassert>
#include <chrono>
#include <string>
#include <vector>

using namespace std::chrono_literals;
using namespace framework_mesh_node_vertical_fixture;

namespace framework_mesh_node_vertical_tests
{
void verify_source_id_spot_send_request_during_maintenance ()
{
    // Standalone runtime: the caller holds the completion owner (01-common-runtime §4.1).
    zlink::framework::completion_owner_t completion_owner;
    auto state = make_node ("tcp://127.0.0.1:0", "source-id-maintenance");
    zlink::framework::detail::mesh_node_runtime_t node (state);
    node.configure_spot_route_fence_resolver (
      [&node] (zlink::routing_id_t target, std::string, std::uint64_t)
        -> zlink::framework::task_t<std::optional<zlink::framework::runtime::host::route_fence_t>> {
          const auto local = node.status ();
          if (target != local.routing_id ())
              co_return std::nullopt;
          co_return zlink::framework::runtime::host::route_fence_t{1, 1,
                                                                   local.lifecycle_generation ()};
      });
    node.start ().result ().value ();
    auto target =
      node.native_node ().get_or_create_spot_async ("maintenance-target").result ().value ();
    const auto local_rid = node.status ().routing_id ();
    const auto target_generation = target.status ().lifecycle_generation ();
    auto inventory = node.native_node ().objects ().try_begin_maintenance_inventory ();
    assert (inventory.result ().value ());

    const std::string source_id = "application-source-not-an-object";
    const std::vector<zlink::message_t> send_parts{
      zlink::message_t::from (std::string ("source-id-send"))};
    assert (std::move (node.send_to_spot (source_id, local_rid, "maintenance-target",
                                          target_generation, send_parts))
              .result ()
              .value ()
            == zlink::submit_result_t::ok);
    bool delivered = false;
    (void) std::move (
      node.dispatch_ready ([&] (const auto &owner, const auto &record, auto parts, auto) {
          delivered = owner.owner_kind == zlink::framework::runtime::host::owner_kind_t::spot
                      && owner.spot_id == "maintenance-target"
                      && record.kind == zlink::framework::runtime::host::record_kind_t::spot_send
                      && !parts.empty () && parts.front ().to_string () == "source-id-send";
      }))
      .result ()
      .value ();
    assert (delivered);

    zlink::framework::runtime::host::pending_operation_t operation;
    const std::vector<zlink::message_t> request_parts{
      zlink::message_t::from (std::string ("source-id-request"))};
    assert (std::move (node.request_to_spot (source_id, local_rid, "maintenance-target",
                                             target_generation, request_parts, operation, 2s))
              .result ()
              .value ()
            == zlink::submit_result_t::ok);
    bool replied = false;
    (void) std::move (
      node.dispatch_ready ([&] (const auto &owner, const auto &record, auto parts, auto) {
          if (owner.owner_kind == zlink::framework::runtime::host::owner_kind_t::spot
              && owner.spot_id == "maintenance-target"
              && record.kind == zlink::framework::runtime::host::record_kind_t::spot_request
              && !parts.empty () && parts.front ().to_string () == "source-id-request") {
              const std::vector<zlink::message_t> reply_parts{
                zlink::message_t::from (std::string ("source-id-reply"))};
              replied = zlink::framework::runtime::host::reply (record.reply_token, reply_parts)
                        == zlink::submit_result_t::ok;
          }
      }))
      .result ()
      .value ();
    assert (replied);
    const auto completion = node.wait_for_completion (operation, 2s);
    assert (completion);
    assert (completion.value ().parts.front ().to_string () == "source-id-reply");
    assert (!node.native_node ().objects ().resolve_spot_async (source_id).result ().value ());

    node.native_node ().objects ().end_maintenance_inventory ().result ().value ();
    node.stop ();
}
} // namespace framework_mesh_node_vertical_tests
