#include "../common/perf_single_reqrep.hpp"

using namespace perf_single;

namespace
{
const zlink_routing_id_t sender_id = {6, {'S', 'E', 'N', 'D', 'E', 'R'}};
}

int main (int argc, char **argv)
{
    return run_case (
      argc, argv, "DEALER_ROUTER_REQREP", ZLINK_SOCKET_DEALER, ZLINK_SOCKET_ROUTER,
      [] (void *sender, void *receiver, const std::string &transport, const std::string &id) {
          configure_routing_id (sender, sender_id);
          require_single (setup_connected_pair (receiver, sender, transport, id, receiver),
                          "wait for CONNECTION_READY");
      },
      [] (void *sender, void *receiver, batch_t &batch, const single_socket_options_t &options) {
          run_reqrep_batch (sender, receiver, sender_id, batch, options.rcvtimeo, [&] (zlink_msg_t *payload) {
              zlink_completion_id_t completion_id = 0;
              return perf_zlink_dealer_request_measurement_part (sender, payload,
                                                            ZLINK_SEND_FLAGS_NONE, USE_CORE_REQUEST_TIMEOUT,
                                                            NULL, &completion_id);
          });
      }, reqrep_batch_size);
}
