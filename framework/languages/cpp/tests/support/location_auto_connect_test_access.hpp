/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/location_auto_connect_host_service.hpp"
#include <chrono>
#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

namespace zlink::framework::runtime
{
struct location_auto_connect_test_access_t
{
    using service_t = location_auto_connect_host_service_t;
    using target_t = service_t::target_t;
    using loop_t = service_t::loop_t;
    using mesh_sources_t = live_location_reader_t::mesh_sources_t;

    static std::chrono::steady_clock::time_point stop_deadline (const service_t &service)
    {
        return service.stop_deadline ();
    }

    static std::vector<std::string> desired_rids (std::shared_ptr<const mesh_sources_t> sources)
    {
        loop_t local;
        local.mesh_name = "mesh";
        local.local_rid = zlink::routing_id_t::from ("local");
        local.local_endpoint = "tcp://shared:1";
        std::vector<std::string> rids;
        for (const auto &[key, target] : compute_desired (local, std::move (sources)))
            rids.push_back (target.node_rid.to_string ());
        return rids;
    }

    static std::map<std::string, target_t>
    compute_desired (const loop_t &loop, std::shared_ptr<const mesh_sources_t> sources)
    {
        return service_t::compute_desired (loop, std::move (sources));
    }

    static std::stop_source &stop_source (service_t &service) { return service._stop_requested; }

    static loop_t &first_loop (service_t &service) { return service._loops.front (); }

    static std::size_t loop_count (const service_t &service) { return service._loops.size (); }

    static bool has_tick_failure (const service_t &service)
    {
        return service._loops.front ().failure_started_at.has_value ();
    }

    static void bind_runtime (service_t &service, location_runtime_t &runtime)
    {
        service._runtime = &runtime;
    }

    static void bind_stores (service_t &service,
                             location_repository_t &store,
                             live_location_reader_t &reader,
                             store_location_resolvers_t *cache)
    {
        service._store = &store;
        service._live_store = &reader;
        service._route_cache = cache;
    }

    static void set_store_recovery_publisher (
      service_t &service,
      std::function<task_t<bool> (
        location_write_intent_t, std::stop_token, std::chrono::steady_clock::time_point)> publish)
    {
        service._republish_after_store_recovery = std::move (publish);
    }

    static void add_loop (service_t &service,
                          std::function<task_t<void> (target_t)> connect_target,
                          std::function<task_t<void> (target_t)> disconnect_target,
                          std::function<void (const target_t &)> disconnect_target_sync)
    {
        service.add_loop ("l4-mesh", std::nullopt, {}, std::nullopt, false,
                          std::move (connect_target), std::move (disconnect_target),
                          std::move (disconnect_target_sync));
    }

    static void add_test_loop (service_t &service,
                               std::function<void (std::string)> connected,
                               std::function<void ()> disconnected,
                               bool refresh_capacity = false)
    {
        service.add_loop (
          "ordered-mesh",
          refresh_capacity ? std::optional{zlink::routing_id_t::from ("local")} : std::nullopt, {},
          std::nullopt, false,
          [connected] (const auto &target) {
              connected (target.node_rid.to_string ());
              return task_t<void> (result_t<void>::success ());
          },
          [disconnected] (const auto &) {
              disconnected ();
              return task_t<void> (result_t<void>::success ());
          },
          [disconnected] (const auto &) { disconnected (); });
    }

    static target_t peer_target ()
    {
        target_t target;
        target.node_rid = zlink::routing_id_t::from ("remote");
        target.endpoint = "inproc://l4-peer";
        target.lifecycle_generation = 1;
        target.security_identity = "default";
        return target;
    }

    static task_t<void> update_route_target (service_t &service,
                                             detail::route_channel_runtime_t &route,
                                             target_t target,
                                             bool remove)
    {
        return service_t::update_route_target (&service, &route, {}, std::move (target), remove);
    }

    static void disconnect_route_target (service_t &service,
                                         detail::route_channel_runtime_t &route,
                                         const target_t &target)
    {
        service_t::disconnect_route_target (&service, route, {}, target);
    }

    static task_t<void>
    route_target (service_t &service, detail::route_channel_runtime_t &route, bool remove)
    {
        return update_route_target (service, route, peer_target (), remove);
    }

    static task_t<void> mesh_target (std::shared_ptr<detail::mesh_node_runtime_t> node, bool remove)
    {
        return service_t::update_mesh_target (std::move (node), peer_target (), remove);
    }

    static void register_stop_probe (service_t &service,
                                     detail::route_channel_runtime_t &route,
                                     std::shared_ptr<detail::mesh_node_runtime_t> node,
                                     bool mesh)
    {
        if (mesh)
            service.add_mesh_loop (node);
        else
            service.add_route_loop (route, std::nullopt, std::nullopt, false, {});
        service._loops.front ().active.emplace ("remote", peer_target ());
    }

    static void configure_probe (service_t &service,
                                 location_runtime_t &runtime,
                                 location_repository_t &store,
                                 live_location_reader_t &reader,
                                 detail::route_channel_runtime_t &route,
                                 unsigned &calls,
                                 bool later,
                                 store_location_resolvers_t *cache)
    {
        bind_runtime (service, runtime);
        bind_stores (service, store, reader, cache);
        add_loop (
          service,
          [&service, &route, &calls, &runtime, later, cache] (const auto &target) {
              ++calls;
              if (cache) {
                  service._stop_requested.request_stop ();
                  return task_t<void> (result_t<void>::success ());
              }
              if (later && calls == 1) {
                  runtime.peer_reconcile_requester () ({});
                  return task_t<void> (result_t<void>::success ());
              }
              return finish_probe (&service, &route, target);
          },
          [] (const auto &) { return task_t<void> (result_t<void>::success ()); },
          [] (const auto &) {});
        service._loops.front ().recovering_from_store_failure = cache != nullptr;
    }

    static task_t<void>
    finish_probe (service_t *service, detail::route_channel_runtime_t *route, target_t target)
    {
        co_await update_route_target (*service, *route, std::move (target), false);
        service->_stop_requested.request_stop ();
    }

    static task_t<void> run_probe (service_t &service)
    {
        return service.run_loop (service._runtime->owner_lease_observation ());
    }

    static task_t<void> reconcile (service_t &service,
                                   loop_t &loop,
                                   std::shared_ptr<const mesh_sources_t> sources,
                                   bool published = true)
    {
        return service.reconcile (&loop, std::move (sources), published);
    }

    static task_t<void> finish_loop (service_t &service, task_t<void> pending)
    {
        return service.finish_loop (std::move (pending));
    }

    // Makes stop () wait for the returned completion.
    static std::shared_ptr<task_completion_source_t<void>>
    hold_loop_completion (service_t &service, location_runtime_t &runtime)
    {
        bind_runtime (service, runtime);
        service._loop_finished = std::make_shared<task_completion_source_t<void>> ();
        return service._loop_finished;
    }

    static task_t<bool> publish_without_start (service_t &service, location_runtime_t &runtime)
    {
        bind_runtime (service, runtime);
        co_return (co_await service.republish_after_store_recovery (location_write_intent_t::renew))
          .has_value ();
    }
};
} // namespace zlink::framework::runtime
