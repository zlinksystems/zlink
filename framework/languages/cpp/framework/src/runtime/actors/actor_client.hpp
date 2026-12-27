/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/actors/actor.hpp>
#include "runtime/actors/actor_gateway_runtime.hpp"
#include <zlink/framework/contracts/codecs/serializer.hpp>
#include <zlink/framework/contracts/locations/options.hpp>
#include <zlink/framework/contracts/locations/stores.hpp>

#include <cstddef>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace zlink::framework::detail
{
class mesh_node_runtime_t;
}

namespace zlink::framework::runtime
{

class actor_location_observer_t;
class live_location_reader_t;

bool actor_request_requires_current_spot_gate (std::string_view target_spot_id, bool release_turn);

std::shared_ptr<actor_client_t>
make_actor_client (live_location_reader_t &store,
                   serializer_registry_t &serializers,
                   std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> mesh_nodes,
                   std::shared_ptr<actor_location_observer_t> actor_locations,
                   location_options_t options,
                   std::function<void ()> admit_call = {},
                   dispatch_options_t dispatch = {});

std::shared_ptr<actor_client_t>
make_actor_client (std::shared_ptr<live_location_reader_t> store,
                   serializer_registry_t &serializers,
                   std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> mesh_nodes,
                   std::shared_ptr<actor_location_observer_t> actor_locations,
                   location_options_t options,
                   std::function<void ()> admit_call = {},
                   dispatch_options_t dispatch = {});

// Internal fixture access to the production cache and prepared receiver.
struct actor_client_test_access_t
{
    static void cache (actor_client_t &client, const protocol::actor_route_fence_t &fence);
    static bool cached (actor_client_t &client, const std::string &actor_id);
    static void set_after_authority_hook (actor_client_t &client, std::function<void ()> hook);
    static std::size_t in_flight_attempt_count (actor_client_t &client);
    static detail::request_receiver_t<result_t<messaging::message_parts_t>>
    prepare (actor_client_t &client,
             const protocol::actor_route_fence_t &fence,
             detail::request_receiver_t<result_t<message_t>> receiver);
};

// Internal transport fixture used by relocation process tests. It preserves
// the supplied ActorRef route while still applying the current authority
// fence. Public Actor calls continue to resolve by Actor ID.
task_t<void> send_to_actor_ref (actor_client_t &client,
                                actor_ref_t actor,
                                std::string packet_name,
                                message_t message);

task_t<message_t> request_to_actor_ref (actor_client_t &client,
                                        actor_ref_t actor,
                                        std::string packet_name,
                                        message_t message,
                                        std::chrono::milliseconds timeout);

} // namespace zlink::framework::runtime
