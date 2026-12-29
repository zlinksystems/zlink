/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/client_server/client_server_location_runtime_worker.hpp"
#include "runtime/dispatch/coroutine_executor.hpp"
#include <functional>
#include <memory>
#include <string>
#include <utility>

namespace zlink::framework::runtime::client_server
{
struct client_server_location_runtime_test_access_t
{
    // The product members behind these three exist only in a test probe build, so
    // client_server_single_dealer_test_support.hpp defines them for its tests.
    static inline void set_after_claim_hook (client_server_location_runtime_t &runtime,
                                             std::function<void ()> hook);
    static inline std::shared_ptr<raw_client_server_server_t>
    server_owner (client_server_location_runtime_t &runtime, const std::string &channel);
    static inline std::shared_ptr<raw_client_server_client_t>
    client_owner (client_server_location_runtime_t &runtime, const std::string &channel);

    static bool replies_finished (raw_client_server_server_t &server)
    {
        std::lock_guard lock (server._replies._mutex);
        return server._replies._finished;
    }

    static bool expire_recovery (client_server_location_runtime_t &runtime,
                                 const std::string &channel)
    {
        return runtime._lane
          .run_checked ([&] {
              auto &recovered = runtime._clients.at (channel)->recovered_at;
              if (!recovered)
                  return false;
              *recovered -=
                location_runtime_worker::location_options_of (runtime._locations).owner_lease_ttl;
              return true;
          })
          .get ();
    }

    static void reconcile (client_server_location_runtime_t &runtime) { runtime.reconcile (); }

    static bool stop_requested (const client_server_location_runtime_t &runtime)
    {
        return runtime._stopping.load (std::memory_order_acquire);
    }

    // Drains on the executor of the awaiting coroutine.
    static boost::asio::awaitable<result_t<void>>
    drain (client_server_location_runtime_t &runtime,
           std::shared_ptr<raw_client_server_server_t> owner,
           std::string channel)
    {
        return runtime.drain_server_owner (std::move (owner), std::move (channel));
    }

    static task_t<void>
    drain_on_handler_executor (client_server_location_runtime_t &runtime,
                               std::shared_ptr<raw_client_server_server_t> owner,
                               std::string channel)
    {
        return handler_coroutine_executor ().submit<void> (
          [&runtime, owner = std::move (owner), channel = std::move (channel)] () mutable {
              return runtime.drain_server_owner (std::move (owner), std::move (channel));
          });
    }

    // query_projection and complete_query are the two steps of one status query,
    // so a test can order two queries between them.
    static client_server_channel_snapshot_t
    query_projection (const client_server_location_runtime_t &runtime, std::string channel_name)
    {
        return runtime.query_projection_task (std::move (channel_name)).result ().value ();
    }

    static client_server_channel_snapshot_t
    complete_query (const client_server_location_runtime_t &runtime,
                    client_server_channel_snapshot_t projection)
    {
        return runtime.complete_query_task (std::move (projection)).result ().value ();
    }
};
} // namespace zlink::framework::runtime::client_server
