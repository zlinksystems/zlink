/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/client_server/client_server_location_runtime.hpp"
#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/client_server/weighted_selector.hpp"

namespace zlink::framework::runtime::client_server::location_runtime_worker
{

inline constexpr std::string_view default_security_identity = "default";

std::uintptr_t next_transport_poller_slot () noexcept;
std::string stable_key (const client_server_server_descriptor_t &descriptor);
const location_options_t &location_options_of (const location_runtime_t *locations);

} // namespace zlink::framework::runtime::client_server::location_runtime_worker

namespace zlink::framework::runtime::client_server
{

struct client_server_location_runtime_t::server_entry_t
{
    channel_capability_snapshot_t capability;
    std::weak_ptr<raw_client_server_server_t> owner;
    std::optional<client_server_server_descriptor_t> published_descriptor;
    std::shared_ptr<pump_task_state_t> pump_task;
};

struct client_server_location_runtime_t::client_connection_t
{
    client_server_server_descriptor_t descriptor;
    std::shared_ptr<raw_client_server_client_t> owner;
    raw_client_server_client_t::route_t route;
    std::shared_ptr<pump_task_state_t> pump_task;
};

struct client_server_location_runtime_t::snapshot_connection_t
{
    client_server_server_descriptor_t descriptor;
    std::shared_ptr<raw_client_server_client_t> owner;
    bool manual;
    raw_client_server_client_t::snapshot_status_t transport{};
};

struct client_server_location_runtime_t::snapshot_source_t
{
    std::string channel_name;
    client_server_role_t role = client_server_role_t::client;
    framework_runtime_state_t host_state = framework_runtime_state_t::preparing;
    std::vector<snapshot_connection_t> connections;
    listener_status_registry_t::client_server_descriptor_ptr_t local_admission;
    std::uint64_t sequence = 0;
};

struct client_server_location_runtime_t::worker_lane_snapshot_t
{
    std::vector<client_connection_t *> connections;
    std::vector<std::shared_ptr<raw_client_server_client_t>> owners;
    std::vector<std::shared_ptr<raw_client_server_server_t>> servers;
    std::optional<std::chrono::steady_clock::time_point> ready_deadline;
    std::optional<mesh::service_liveness_registry_t::clock_t::time_point> next_activity;

    std::optional<std::chrono::steady_clock::time_point> next_deadline () const
    {
        if (!ready_deadline)
            return next_activity;
        if (!next_activity)
            return ready_deadline;
        return std::min (*ready_deadline, *next_activity);
    }
};

struct client_server_location_runtime_t::pump_task_state_t
{
    std::shared_ptr<task_t<bool>> task;

    bool needs_publication ()
    {
        if (!task || !task->await_ready ())
            return false;
        const auto &result = detail::task_result_access_t::read (*task);
        return !result || result.value ();
    }
};

struct client_server_location_runtime_t::worker_request_t
{
    std::function<void ()> transport_turn;
    location_write_intent_t intent = location_write_intent_t::renew;
    task_completion_source_t<bool> completion;
};

struct client_server_location_runtime_t::ready_waiter_t
{
    std::string channel_name;
    std::optional<std::chrono::steady_clock::time_point> deadline;
    std::shared_ptr<task_completion_source_t<const target_t *>> completion;
};

struct client_server_location_runtime_t::target_t
{
    std::shared_ptr<raw_client_server_client_t> owner;
    raw_client_server_client_t::route_t route;
};

struct client_server_location_runtime_t::client_channel_t
{
    struct selection_t
    {
        explicit selection_t (const smooth_weighted_selector_t &previous) : selector (previous) {}
        smooth_weighted_selector_t selector;
        std::vector<target_t> targets;
    };

    void publish_selection ();

    channel_snapshot_t snapshot;
    std::vector<std::uint8_t> routing_id;
    std::map<std::string, client_connection_t> connections;
    // Readers borrow a target for the duration of the bound transport call.
    // Unbinding and releasing the final transport retires the channel's plans.
    std::vector<std::unique_ptr<selection_t>> plans;
    std::atomic<selection_t *> published{nullptr};
};

} // namespace zlink::framework::runtime::client_server
