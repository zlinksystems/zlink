/* SPDX-License-Identifier: MPL-2.0 */
#include "comparison_target.hpp"

namespace perf::comparison
{
namespace
{
constexpr std::chrono::milliseconds wait_forever{-1};
} // namespace

void run_peer (const std::string &mode,
               int size,
               const std::string &run,
               const std::string &cell,
               const std::string &handling)
{
    const auto workers = worker_count (handling);
    zlink::context_t context;
    configure_hwm (context);
    zlink::router_socket_t socket (context);
    socket.options ().recv_timeout (wait_forever);
    socket.options ().send_timeout (wait_forever);
    socket.bind ("tcp://127.0.0.1:*");
    target_t target (context, socket, mode, size, run, cell);
    const auto handle = [&target] (zlink::received_t &envelope) { target.handle (envelope); };
    ready (socket.options ().last_endpoint ());
    const auto finish = [&] (auto &&structure) { return serve (target, socket, structure); };
    auto result =
      workers ? finish (workers_t (workers, handle)) : finish (receive_thread_t (handle));
    result.text ("targetHandling", handling);
    result.number ("targetWorkers", workers);
    if (workers)
        result.number ("targetQueueLimit", workers * queue_limit_per_worker);
    else
        result.null ("targetQueueLimit");
    print (result);
}
} // namespace perf::comparison
