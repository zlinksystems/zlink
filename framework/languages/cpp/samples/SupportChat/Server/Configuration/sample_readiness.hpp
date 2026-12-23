/* SPDX-License-Identifier: Apache-2.0 */
#pragma once

#include <zlink/framework.hpp>

#include "sample_names.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <utility>

namespace zlink::samples::supportchat
{

/* These markers belong to the sample. Route readiness is derived from the
 * public RouteMesh runtime, never from Framework diagnostics. */
class sample_readiness_service_t final : public framework::hosted_service_t
{
  public:
    sample_readiness_service_t (std::string kind, std::string node_name) :
        _kind (std::move (kind)), _node_name (std::move (node_name))
    {
    }

    framework::task_t<void> start (framework::service_provider_t &) override
    {
        // One write per line: other threads report at the same time, and the runner reads whole lines.
        std::cout << "supportchat-ready kind=" + _kind + " node=" + _node_name + "\n" << std::flush;
        co_return;
    }

    void request_stop () noexcept override {}
    void stop () noexcept override {}

  private:
    std::string _kind;
    std::string _node_name;
};

class spot_route_readiness_service_t final : public framework::hosted_service_t
{
  private:
    struct state_t
    {
        std::atomic_bool reported{false};
        std::atomic_bool stopping{false};
    };

  public:
    spot_route_readiness_service_t (std::string mesh_name, std::string node_name) :
        _mesh_name (std::move (mesh_name)), _node_name (std::move (node_name))
    {
    }

    framework::task_t<void> start (framework::service_provider_t &services) override
    {
        auto state = std::make_shared<state_t> ();
        _state = state;
        auto &runtime = services.get_required<framework::route_mesh_runtime_t> ();
        _observation = runtime.observe (
          _mesh_name,
          64,
          [state, node_name = _node_name, mesh_name = _mesh_name] (
            const framework::observed_status_t<framework::mesh_node_snapshot_t> &observed) {
              report_if_ready (state, node_name, mesh_name, observed.status);
          });
        /* A mesh can become ready while observation is installed. Poll the
         * same public snapshot to close that registration race. */
        _worker = std::thread (
          [state, runtime = &runtime, mesh_name = _mesh_name, node_name = _node_name] () mutable {
              while (!state->stopping.load (std::memory_order_acquire)) {
                  report_if_ready (state, node_name, mesh_name, *runtime->snapshot (mesh_name));
                  if (state->reported.load (std::memory_order_acquire))
                      return;
                  std::this_thread::sleep_for (std::chrono::milliseconds (50));
              }
          });
        co_return;
    }

    void request_stop () noexcept override
    {
        if (_state)
            _state->stopping.store (true, std::memory_order_release);
        if (_observation)
            _observation->close ();
    }

    void stop () noexcept override
    {
        request_stop ();
        if (_worker.joinable ())
            _worker.join ();
        _observation.reset ();
        _state.reset ();
    }

  private:
    static void report_if_ready (const std::shared_ptr<state_t> &state,
                                 const std::string &node_name,
                                 const std::string &mesh_name,
                                 const framework::mesh_node_snapshot_t &snapshot)
    {
        const auto support_peer_ready = std::any_of (
          snapshot.peers.begin (),
          snapshot.peers.end (),
          [] (const framework::mesh_peer_snapshot_t &peer) {
              return peer.node_rid.to_string () == sample_names_t::support_node_routing_id
                     && peer.state == framework::peer_state_t::ready;
          });
        if (!support_peer_ready || state->reported.exchange (true, std::memory_order_acq_rel))
            return;
        std::cout << "supportchat-ready kind=spot-route node=" + node_name + " mesh=" + mesh_name
                       + "\n"
                  << std::flush;
    }

    std::string _mesh_name;
    std::string _node_name;
    std::shared_ptr<state_t> _state;
    std::unique_ptr<framework::mesh_runtime_observation_t> _observation;
    std::thread _worker;
};

} // namespace zlink::samples::supportchat
