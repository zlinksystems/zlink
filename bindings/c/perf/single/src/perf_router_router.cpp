#include "../common/perf_single_one_way.hpp"

using namespace perf_single;

namespace
{
const zlink_routing_id_t sender_id = {6, {'S', 'E', 'N', 'D', 'E', 'R'}};
const zlink_routing_id_t receiver_id = {8, {'R', 'E', 'C', 'E', 'I', 'V', 'E', 'R'}};
}

int main (int argc, char **argv)
{
    return run_case (
      argc, argv, "ROUTER_ROUTER", ZLINK_SOCKET_ROUTER, ZLINK_SOCKET_ROUTER,
      [] (void *sender, void *receiver, const std::string &transport, const std::string &id) {
          configure_routing_id (sender, sender_id);
          configure_routing_id (receiver, receiver_id);
          configure_router_mandatory (sender);
          require_single (setup_connected_pair (receiver, sender, transport, id, receiver, sender),
                          "wait for CONNECTION_READY");
      },
      [] (void *sender, void *receiver, batch_t &batch, const single_socket_options_t &options) {
          run_one_way_batch (
            batch, receiver, options.rcvtimeo,
            [&] (zlink_msg_t *payload) {
                return perf_zlink_send_rid_measurement_parts (sender, &receiver_id, payload,
                                                             ZLINK_SEND_FLAGS_NONE);
            },
            [&] (received_parts_t &message, zlink_recv_flags_t flags) {
                return receive_router_one_way (receiver, sender_id, message, flags);
            });
      });
}
