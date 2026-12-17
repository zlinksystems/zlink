#ifndef PERF_SINGLE_ROUTER_HPP
#define PERF_SINGLE_ROUTER_HPP

#include "perf_single_common.hpp"

namespace perf::single
{

inline const auto sender_id = zlink::routing_id_t::from (std::string ("SENDER"));
inline const auto receiver_id = zlink::routing_id_t::from (std::string ("RECEIVER"));

inline void configure_route (zlink::dealer_socket_t &sender, zlink::router_socket_t &)
{
    sender.set_routing_id (sender_id);
}

inline void configure_route (zlink::router_socket_t &sender, zlink::router_socket_t &receiver)
{
    sender.set_routing_id (sender_id);
    receiver.set_routing_id (receiver_id);
    sender.options ().mandatory (true);
}

} // namespace perf::single

#endif
