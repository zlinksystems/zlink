/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/actor_maintenance_join_host_fixture.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>
#include <zlink/framework.hpp>
#include <zlink/codecs/messagepack.hpp>

#include <future>

namespace
{
namespace fw = zlink::framework;
namespace fixture = fw::test::actor_maintenance_join;
using zlink::framework_codecs::messagepack;

struct delivery
{
    std::promise<std::string> received;
};

struct note_handler
{
    explicit note_handler (delivery &result) : result (result) {}
    delivery &result;
    void handle (const int &value, const fw::route_message_context_t &context)
    {
        result.received.set_value (context.content_type.value_or ("") + std::to_string (value));
    }
};

struct echo_handler
{
    std::string handle (const std::string &value, const fw::route_message_context_t &context)
    {
        return context.content_type.value_or ("") + value;
    }
};

TEST (MessagePackHost, TypedRouteMessages)
{
    fixture::host_t owner, caller;
    auto result = std::make_unique<delivery> ();
    auto received = result->received.get_future ();
    owner.app.advanced ().services ().add_singleton<delivery> (std::move (result));
    const auto target = zlink::routing_id_t::from (fixture::second_rid);
    auto &server = owner.app.add_zlink_framework ();
    server.codecs ().use (messagepack ());
    server.add_route_mesh (fixture::mesh_name)
      .set_object_role (fw::object_role_t::none)
      .set_routing_id (target)
      .listen ("tcp://127.0.0.1:0")
      .add_route_send_handler<note_handler, int> ()
      .add_route_request_handler<echo_handler, std::string, std::string> ();
    owner.start ();
    ASSERT_TRUE (fixture::ready (owner));
    auto owner_services = owner.app.advanced ().services ().build_provider ();
    const auto endpoint = owner_services.get_required<fw::framework_runtime_t> ()
                            .listener_status (fw::listener_kind_t::route_mesh, fixture::mesh_name)
                            .endpoint;

    auto &client = caller.app.add_zlink_framework ();
    client.codecs ().use (messagepack ());
    client.add_route_mesh (fixture::mesh_name)
      .set_object_role (fw::object_role_t::none)
      .set_routing_id (zlink::routing_id_t::from (fixture::first_rid))
      .listen ("tcp://127.0.0.1:0")
      .peer_connections ()
      .connect (target, endpoint);
    caller.start ();
    ASSERT_TRUE (fixture::ready (caller));
    auto services = caller.app.advanced ().services ().build_provider ();
    ASSERT_TRUE (fixture::peer_ready (services.get_required<fw::route_mesh_runtime_t> (),
                                      fixture::second_rid));
    auto &routes = services.get_required<fw::route_client_t> ();
    const auto sent = routes.send_to_node (fixture::mesh_name, target, 42).async ().result ();
    ASSERT_TRUE (sent);
    ASSERT_EQ (std::future_status::ready, received.wait_for (fixture::wait_budget));
    EXPECT_EQ ("application/x-msgpack42", received.get ());
    const auto reply = routes.request_to_node (fixture::mesh_name, target, std::string ("hello"))
                         .timeout (fixture::wait_budget)
                         .async<std::string> ()
                         .result ();
    ASSERT_TRUE (reply);
    EXPECT_EQ ("application/x-msgpackhello", reply.value ());
}

struct custom
{
    void register_framework_codecs (fw::codec_registration_context_t &context) const
    {
        context.add_serializer<int> (
          [] (int) { return fw::encoded_payload_t::from_string ("custom"); },
          [] (const fw::encoded_payload_t &) { return 9; }, "application/custom");
    }
};

TEST (MessagePackHost, RegistrySelection)
{
    fw::serializer_registry_t registry;
    fw::codec_options_builder_t options (registry);
    fw::detail::handler_codec_plan_t<int> plan;
    try {
        (void) plan.deserialize (registry, zlink::message_t::from ("7"), "application/x-msgpack");
        FAIL ();
    }
    catch (const fw::framework_exception_t &error) {
        EXPECT_EQ (error.kind (), fw::framework_error_kind_t::protocol_error);
    }

    options.use (custom{});
    EXPECT_EQ ("custom", registry.get<int> ().serialize (7).to_string ());
    options.use (messagepack ());
    EXPECT_EQ (std::vector<std::uint8_t>{7}, registry.get<int> ().serialize (7).to_bytes ());
    EXPECT_EQ ("application/x-protobuf",
               registry.get<google::protobuf::StringValue> ().content_type ());
    EXPECT_EQ ("application/json",
               registry.get<fw::detail::spot_actor_admission_route_request_t> ().content_type ());
    struct unsupported
    {
    };
    EXPECT_THROW ((void) registry.get<unsupported> (), fw::framework_exception_t);
    options.use (custom{});
    EXPECT_EQ ("custom", registry.get<int> ().serialize (7).to_string ());
    EXPECT_EQ ("application/x-msgpack", registry.get<std::string> ().content_type ());
}
} // namespace
