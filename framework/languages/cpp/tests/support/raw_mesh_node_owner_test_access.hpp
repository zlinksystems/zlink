/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include <zlink/Contracts/Core/byte_count.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace zlink::framework::runtime::mesh
{
struct raw_mesh_node_owner_test_access_t
{
    static std::string owner_key (const std::vector<std::uint8_t> &routing_id)
    {
        return raw_mesh_node_owner_t::owner_key (routing_id);
    }

    static auto lease (raw_mesh_node_owner_t &node) { return node.lease_receive_port (); }

    static zlink::socket_monitor_t monitor (raw_mesh_node_owner_t &owner)
    {
        return owner._router->monitor_open (zlink::monitor_event::connection_ready);
    }

    static std::uint64_t selected_generation (raw_mesh_node_owner_t &owner,
                                              const std::vector<std::uint8_t> &rid)
    {
        std::lock_guard lifecycle_lock (owner._lifecycle_mutex);
        std::lock_guard socket_lock (*owner._socket_mutex);
        for (const auto &route : owner._router->routes_snapshot ())
            if (route.routing_id.to_bytes () == rid)
                return route.route_generation;
        return 0;
    }

    static std::size_t router_send_hwm_bytes (raw_mesh_node_owner_t &owner)
    {
        std::lock_guard lifecycle_lock (owner._lifecycle_mutex);
        if (!owner._router || !owner._router->valid ())
            return 0;
        std::lock_guard socket_lock (*owner._socket_mutex);
        return owner._router->options ().send_hwm ().bytes ();
    }

    static void set_router_send_hwm (raw_mesh_node_owner_t &owner, zlink::byte_count_t hwm)
    {
        std::lock_guard lifecycle_lock (owner._lifecycle_mutex);
        if (!owner._router || !owner._router->valid ())
            return;
        std::lock_guard socket_lock (*owner._socket_mutex);
        owner._router->options ().send_hwm (hwm);
    }

    static std::uint64_t next_reply_route_id (raw_mesh_node_owner_t &owner)
    {
        std::lock_guard lock (owner._lifecycle_mutex);
        return owner._next_reply_route_id;
    }

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    static task_t<bool> send_admit (raw_mesh_node_owner_t &owner,
                                    const std::vector<std::uint8_t> &destination)
    {
        return owner.send_header_only (destination, protocol::encode_route_mesh_admission (
                                                      protocol::service_command_t::kAdmit,
                                                      owner.topology ().local_descriptor ()));
    }

    static void set_hello_submit_probe (
      raw_mesh_node_owner_t &owner,
      std::function<std::shared_ptr<task_t<zlink::submit_result_t>> (std::span<const std::uint8_t>)>
        probe)
    {
        owner._lane.run_sync ([&owner, probe = std::move (probe)] () mutable {
            owner._hello_submit_probe = std::move (probe);
        });
    }

    static std::chrono::milliseconds router_linger (raw_mesh_node_owner_t &owner)
    {
        std::lock_guard lifecycle_lock (owner._lifecycle_mutex);
        if (!owner._router || !owner._router->valid ())
            return std::chrono::milliseconds (-1);
        std::lock_guard socket_lock (*owner._socket_mutex);
        return owner._router->options ().linger ();
    }

    static void set_before_router_close (raw_mesh_node_owner_t &owner,
                                         std::function<void (zlink::router_socket_t &)> hook)
    {
        std::lock_guard lock (owner._lifecycle_mutex);
        owner._before_router_close = std::move (hook);
    }

    static std::size_t peer_disconnect_calls (const raw_mesh_node_owner_t &owner) noexcept
    {
        return owner._peer_disconnect_calls.load (std::memory_order_acquire);
    }
#endif

    static task_t<zlink::submit_result_t> push (raw_mesh_node_owner_t &source,
                                                const std::vector<std::uint8_t> &target,
                                                zlink::message_t head,
                                                const protocol::application_payload_t &payload,
                                                bool extra_body_part)
    {
        std::vector<zlink::message_t> parts;
        parts.reserve (extra_body_part ? 2 : 1);
        parts.push_back (protocol::encode_service_application_record (
          payload, [&] (std::size_t) { return std::move (head); }));
        if (extra_body_part)
            parts.push_back (protocol::encode_service_payload_frame (payload));
        return source.submit_owned_send_result (target, parts, {});
    }

    static void close_registry (raw_mesh_node_owner_t &owner) { owner._operations->shutdown (); }

    // Publish the first terminal synchronously, before admission can start.
    static auto fail_first_registration (raw_mesh_node_owner_t &owner,
                                         zlink::routing_id_t first,
                                         zlink::routing_id_t second)
    {
        auto excluded = std::make_shared<std::optional<zlink::routing_id_t>> ();
        owner._operations = std::make_shared<foundation::operation_registry_t> (
          &foundation::operation_registry_t::clock_t::now, [&owner, first, second, excluded] {
              if (*excluded)
                  return;
              for (const auto &rid : {first, second}) {
                  *excluded = rid;
                  if (owner._operations->fail_target (
                        rid.to_bytes (), foundation::operation_terminal_t::route_unavailable))
                      return;
              }
              assert (false);
          });
        return excluded;
    }

    static void observe_registration (raw_mesh_node_owner_t &owner, std::atomic_bool &registered)
    {
        owner._operations = std::make_shared<foundation::operation_registry_t> (
          owner._lane, &foundation::operation_registry_t::clock_t::now, [&owner, &registered] {
              if (owner._operations->size () != 0)
                  registered = true;
          });
    }

    static void fail_publication (raw_mesh_node_owner_t &owner, std::atomic_bool &registered)
    {
        owner._operations = std::make_shared<foundation::operation_registry_t> (
          &foundation::operation_registry_t::clock_t::now, [&owner, &registered] {
              if (owner._operations->size () != 0)
                  registered = true;
              throw std::bad_alloc ();
          });
    }

    static void set_registry_clock (raw_mesh_node_owner_t &owner,
                                    foundation::operation_registry_t::now_t now)
    {
        owner._operations = std::make_shared<foundation::operation_registry_t> (owner._lane, now);
    }

    static void schedule_registry (raw_mesh_node_owner_t &owner)
    {
        owner._operations = foundation::operation_registry_t::create_scheduled (owner._lane);
    }

    static task_t<bool>
    submit_unadmitted (raw_mesh_node_owner_t &owner,
                       std::shared_ptr<foundation::operation_registry_t> registry,
                       foundation::operation_registry_t::callback_t callback,
                       raw_mesh_node_owner_t::physical_receiver_t receiver,
                       bool expired_deadline)
    {
        owner._operations = std::move (registry);
        auto expected = owner._options.descriptor;
        expected.node_routing_id = {'n'};
        expected.advertised_endpoint = "tcp://127.0.0.1:1";
        owner.expect_peer (std::move (expected));
        const std::array<std::uint8_t, 1> target{'n'};
        const protocol::application_payload_t application{
          "request", "application/json", {123, 125}};
        return owner.request_with_header (
          target,
          [application] (std::uint64_t correlation, std::size_t payload_size) {
              return protocol::encode_route_mesh_actor (
                {{1, correlation}, 0, correlation, {}, {"actor", 3, {'n'}, 5, 7, 11}}, application,
                payload_size);
          },
          protocol::service_command_t::kActorRequest, application,
          foundation::operation_registry_t::clock_t::now ()
            + (expired_deadline ? -std::chrono::hours (1) : std::chrono::hours (1)),
          std::move (callback), 17, true, {}, {}, {}, std::move (receiver));
    }

    static void deliver (std::shared_ptr<foundation::operation_registry_t> registry,
                         foundation::call_id_t operation,
                         result_t<detail::backend::raw_request_completion_t> result,
                         raw_mesh_node_owner_t::physical_receiver_t receiver)
    {
        raw_mesh_node_owner_t::observe_request (
          std::move (registry), operation, 17, std::move (result),
          protocol::service_command_t::kActorRequest, std::move (receiver));
    }
};
} // namespace zlink::framework::runtime::mesh
