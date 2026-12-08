#include "../common/perf_single_one_way.hpp"

using namespace perf_single;

namespace
{
const char topic[] = "bench";
}

int main (int argc, char **argv)
{
    return run_case (
      argc, argv, "PUBSUB", ZLINK_SOCKET_PUB, ZLINK_SOCKET_SUB,
      [] (void *sender, void *receiver, const std::string &transport, const std::string &id) {
          const int nodrop = resolve_single_nonnegative_env ("PERF_SINGLE_PUBSUB_XPUB_NODROP", 1) != 0;
          require_single (set_pub_opt_int (sender, ZLINK_PUB_OPT_NODROP, nodrop, "ZLINK_PUB_OPT_NODROP"),
                          "configure PUB NODROP");
          require_single (zlink_set_subscription (receiver, "") == ZLINK_CONFIG_OK,
                          "subscribe to benchmark topic");
          require_single (setup_connected_pair (sender, receiver, transport, id),
                          "wait for CONNECTION_READY");
          require_single (perf_idle_wait_ms (resolve_single_pubsub_ready_settle_ms ()) >= 0,
                          "wait for PUBSUB subscription propagation");
      },
      [] (void *sender, void *receiver, batch_t &batch, const single_socket_options_t &options) {
          run_one_way_batch (
            batch, receiver, options.sub_rcvtimeo,
            [&] (zlink_msg_t *payload) {
                return perf_zlink_publish_measurement_parts (sender, topic, payload, ZLINK_SEND_FLAGS_NONE);
            },
            [&] (received_parts_t &message, zlink_recv_flags_t flags) {
                const zlink_routing_id_t *source = NULL;
                char received_topic[sizeof (topic)];
                size_t length = 0;
                const auto result = zlink_subscribe (receiver, &source, received_topic,
                                                     sizeof (received_topic), &length,
                                                     message.data (), message.capacity (), &message.count, flags);
                if (result == ZLINK_RECV_OK
                    && (source || length != sizeof (topic) - 1
                        || std::memcmp (received_topic, topic, length) != 0)) {
                    message.owns_parts = true;
                    throw std::runtime_error ("invalid PUBSUB receive metadata");
                }
                return result;
            });
      });
}
