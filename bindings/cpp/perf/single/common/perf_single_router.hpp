#ifndef PERF_SINGLE_ROUTER_HPP
#define PERF_SINGLE_ROUTER_HPP

#include "perf_single_common.hpp"

namespace perf::single
{

inline void check_router_route (zlink::router_socket_t &sender, zlink::router_socket_t &receiver,
                                const zlink::routing_id_t &target)
{
    zlink::received_t message;
    sender.send (target).message (zlink::message_t::from ("PING")).submit ();
    check_receive (receiver.recv (message, zlink::recv_flags_t::none));
    require (message.routing_id () && message.parts ().size () == 1
               && message.parts ().front ().to_string () == "PING",
             "invalid routing self-check PING");
    receiver.send (*message.routing_id ()).message (zlink::message_t::from ("PONG")).submit ();
    message.close ();
    check_receive (sender.recv (message, zlink::recv_flags_t::none));
    require (message.routing_id () && *message.routing_id () == target && message.parts ().size () == 1
               && message.parts ().front ().to_string () == "PONG",
             "invalid routing self-check PONG");
}

} // namespace perf::single

#endif
