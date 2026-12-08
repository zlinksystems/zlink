#include "../common/perf_single_reqrep.hpp"

using namespace perf_single;

namespace
{
const zlink_routing_id_t sender_id = {6, {'S', 'E', 'N', 'D', 'E', 'R'}};
const zlink_routing_id_t receiver_id = {8, {'R', 'E', 'C', 'E', 'I', 'V', 'E', 'R'}};
}

int main (int argc, char **argv)
{
    return run_case (
      argc, argv, "ROUTER_ROUTER_REQREP", ZLINK_SOCKET_ROUTER, ZLINK_SOCKET_ROUTER,
      [] (void *sender, void *receiver, const std::string &transport, const std::string &id) {
          configure_routing_id (sender, sender_id);
          configure_routing_id (receiver, receiver_id);
          configure_router_mandatory (sender);
          require_single (setup_connected_pair (receiver, sender, transport, id, receiver, sender),
                          "wait for CONNECTION_READY");
      },
      [] (void *sender, void *receiver, batch_t &batch, const single_socket_options_t &options) {
          run_reqrep_batch (sender, receiver, sender_id, batch, options.rcvtimeo, [&] (zlink_msg_t *payload) {
              zlink_completion_id_t completion_id = 0;
              return perf_zlink_router_request_measurement_part (sender, &receiver_id, payload,
                                                            ZLINK_SEND_FLAGS_NONE, USE_CORE_REQUEST_TIMEOUT,
                                                            NULL, &completion_id);
          });
      }, reqrep_batch_size);
}
