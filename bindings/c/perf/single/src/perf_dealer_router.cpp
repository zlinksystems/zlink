#include "../common/perf_single_one_way.hpp"

using namespace perf_single;

namespace
{
const zlink_routing_id_t sender_id = {6, {'S', 'E', 'N', 'D', 'E', 'R'}};
}

int main (int argc, char **argv)
{
    return run_case (
      argc, argv, "DEALER_ROUTER", ZLINK_SOCKET_DEALER, ZLINK_SOCKET_ROUTER,
      [] (void *sender, void *receiver, const std::string &transport, const std::string &id) {
          configure_routing_id (sender, sender_id);
          require_single (setup_connected_pair (receiver, sender, transport, id, receiver),
                          "wait for CONNECTION_READY");
      },
      [] (void *sender, void *receiver, batch_t &batch, const single_socket_options_t &options) {
          run_one_way_batch (
            batch, receiver, options.rcvtimeo,
            [&] (zlink_msg_t *payload) {
                return perf_zlink_send_measurement_parts (sender, payload, ZLINK_SEND_FLAGS_NONE);
            },
            [&] (received_parts_t &message, zlink_recv_flags_t flags) {
                return receive_router_one_way (receiver, sender_id, message, flags);
            });
      });
}
