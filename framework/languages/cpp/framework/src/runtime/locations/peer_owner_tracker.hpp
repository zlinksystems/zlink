/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/location_records.hpp"
#include "runtime/locations/location_repository_values.hpp"
#include "runtime/locations/owner_lease_read_order.hpp"

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace zlink::framework
{
class location_repository_t;
}

namespace zlink::framework::runtime
{

// Receives Store read observations relevant to tracked peer owners (Location runtime §4.1).
class peer_owner_observer_t
{
  public:
    virtual ~peer_owner_observer_t () = default;
    virtual std::uint64_t store_epoch () const noexcept = 0;
    virtual void on_owner_lease_read (const std::string &owner_id,
                                      owner_lease_read_order_t::read_identity_t read_identity,
                                      const owner_lease_read_result_t &result) = 0;
    virtual void on_mesh_nodes_read (owner_lease_read_order_t::read_identity_t read_identity,
                                     const std::vector<mesh_node_descriptor_t> &descriptors) = 0;
};

// Single decision owner for remembered peer owner values (OwnerId, LeaseGeneration, ExpiresAt),
// read start ordering, Store replacement invalidation, and per-peer singleflight verification
// (Location runtime §4.1, §5.1, §9.3).
class peer_owner_tracker_t final : public peer_owner_observer_t
{
  public:
    using descriptor_ptr_t = std::shared_ptr<const mesh_node_descriptor_t>;
    using store_time_reached_t = std::function<bool (std::chrono::system_clock::time_point)>;
    using local_lease_t = std::function<std::shared_ptr<const location_owner_token_t> ()>;
    using is_connected_t = std::function<bool (const zlink::routing_id_t &, std::uint64_t)>;
    using route_retention_t =
      std::function<bool (const std::vector<std::uint8_t> &, std::uint64_t)>;
    using completion_executor_t = std::function<void (std::function<void ()>)>;

    explicit peer_owner_tracker_t (location_repository_t &store,
                                   store_time_reached_t store_time_reached = {},
                                   local_lease_t local_lease = {},
                                   completion_executor_t completion_executor = {});

    void configure_store_time_reached (store_time_reached_t store_time_reached);
    void configure_local_lease (local_lease_t local_lease);
    void configure_completion_executor (completion_executor_t completion_executor);
    void bind_route_retention (const std::string &mesh_name, route_retention_t retains);
    void unbind_route_retention (const std::string &mesh_name);

    // Current Store epoch, captured before starting a Store read.
    std::uint64_t store_epoch () const noexcept override;

    // Invalidates all remembered peer values and unblocks waiting singleflight callers off-lock
    // (§4.1 rule 4, §5.1).
    void store_replaced ();

    // Returns this host's currently held owner lease without querying the Store (§4.1).
    std::optional<location_owner_token_t> resolve_self (const std::vector<std::uint8_t> &rid,
                                                        std::uint64_t node_generation) const;

    // A lane-owned reader follows one admission across owner and Store changes.
    std::function<bool ()> channel_exclusion (const std::string &mesh_name,
                                              const std::vector<std::uint8_t> &rid,
                                              std::uint64_t generation,
                                              bool check_missing = true) const;

    bool is_descriptor_missing_from_scan (const std::string &mesh_name,
                                          const std::vector<std::uint8_t> &rid,
                                          std::uint64_t node_generation) const;

    void on_ended_admission_removed (const std::string &mesh_name,
                                     const std::vector<std::uint8_t> &rid,
                                     std::uint64_t node_generation);

    // Returns the remembered verified descriptor without querying or waiting on the Store (§4.1).
    descriptor_ptr_t cached (const std::string &mesh_name,
                             const std::vector<std::uint8_t> &rid,
                             std::uint64_t node_generation) const;

    // Starts background verification when an admitted peer has no remembered value. Never waits.
    void prefetch (const std::string &mesh_name,
                   const std::vector<std::uint8_t> &rid,
                   std::uint64_t node_generation);

    // Returns the remembered verified descriptor if present, otherwise joins or starts the peer's
    // singleflight verification. Unrelated peers never wait on one another (§4.1).
    task_t<descriptor_ptr_t> resolve (const std::string &mesh_name,
                                      const std::vector<std::uint8_t> &rid,
                                      std::uint64_t node_generation);

    // Applies descriptors from a discovery/polling read. Connected peers gain an entry without
    // extra reads; absent entries are pruned only when disconnected, without a usable value,
    // without a newer observation, and without a waiting request.
    void observe_descriptors (const std::string &mesh_name,
                              owner_lease_read_order_t::read_identity_t read_identity,
                              const std::vector<mesh_node_descriptor_t> &descriptors,
                              const is_connected_t &is_connected);

    // Only the discovery observer can confirm absence after a complete scan (§10).
    void confirm_absence (const std::string &mesh_name,
                          owner_lease_read_order_t::read_identity_t read_identity);

    // Applies descriptors read from any Store path to already-tracked entries only (§4.1).
    void on_mesh_nodes_read (owner_lease_read_order_t::read_identity_t read_identity,
                             const std::vector<mesh_node_descriptor_t> &descriptors) override;

    // Applies one owner's lease answer directly to already-tracked peers indexed under that owner.
    void on_owner_lease_read (const std::string &owner_id,
                              owner_lease_read_order_t::read_identity_t read_identity,
                              const owner_lease_read_result_t &result) override;

  private:
    struct context_t;
    std::shared_ptr<context_t> _ctx;
};

} // namespace zlink::framework::runtime
