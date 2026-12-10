/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/mesh/mesh_node_runtime.hpp"
#include <zlink/framework/contracts/actors/actor.hpp>

namespace zlink::framework::runtime
{
class actor_location_observer_t;
class live_location_reader_t;
} // namespace zlink::framework::runtime

namespace zlink::framework::detail
{

class store_actor_directory_t final : public actor_directory_t
{
  public:
    store_actor_directory_t (runtime::live_location_reader_t &store,
                             std::shared_ptr<runtime::actor_location_observer_t> actor_locations,
                             std::shared_ptr<std::string> actor_mesh_name);

    task_t<std::optional<actor_ref_t>> find (std::string actor_id) override;

  private:
    runtime::live_location_reader_t &_store;
    std::shared_ptr<runtime::actor_location_observer_t> _actor_locations;
    std::shared_ptr<std::string> _actor_mesh_name;
};

void validate_object_store_configuration (
  const std::vector<std::shared_ptr<mesh_node_builder_state_t>> &registrations,
  bool has_location_store,
  bool has_relocation_store);

zlink::framework::request_task_t<
  zlink::framework::result_t<zlink::framework::runtime::messaging::message_parts_t>>
request_mesh_spot_from_app_task (
  std::shared_ptr<zlink::framework::detail::mesh_node_runtime_t> mesh,
  std::string source_spot_id,
  zlink::routing_id_t target_node,
  std::string target_spot,
  std::uint64_t target_spot_generation,
  zlink::framework::runtime::messaging::message_parts_t parts,
  std::chrono::milliseconds timeout);

zlink::framework::request_task_t<
  zlink::framework::result_t<zlink::framework::runtime::messaging::message_parts_t>>
request_mesh_channel_from_app_task (
  std::shared_ptr<zlink::framework::detail::mesh_node_runtime_t> mesh,
  std::string channel_name,
  zlink::framework::runtime::messaging::message_parts_t parts,
  std::chrono::milliseconds timeout);

} // namespace zlink::framework::detail
