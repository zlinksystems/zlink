/* SPDX-License-Identifier: Elastic-2.0 */

#include "spot_handler_same_name.hpp"

namespace
{
namespace fw = zlink::framework;
namespace same_name = fw::test::spot_handler_same_name;

// The first file has the same names in its own unnamed namespace.
class room_t final : public same_name::handler_spot_t
{
  public:
    void packet (const int &) { packet_file = "second"; }
    void subscribed (const int &) {}
    void actor_send (same_name::guest_t &, fw::message_context_t &, const int &)
    {
        actor_send_file = "second";
    }
    int actor_request (same_name::guest_t &, fw::message_context_t &, const int &request)
    {
        actor_request_file = "second";
        return request;
    }

    std::string packet_file;
    std::string actor_send_file;
    std::string actor_request_file;
};
}

// Spot interfaces: a registered member function is the one that the registering file names.
TEST (SpotHandlerSameName, SecondFileRunsItsOwnHandlers)
{
    fw::spot_handler_registry_t handlers;
    handlers.add_handler<&room_t::packet> ("packet");
    handlers.add_subscribe<&room_t::subscribed> ("channel", "topic");
    handlers.add_actor_send<&room_t::actor_send> ("actor-send");
    handlers.add_actor_request<&room_t::actor_request> ("actor-request");
    same_name::expect_handlers_of_file<room_t> (handlers, "second");
}
