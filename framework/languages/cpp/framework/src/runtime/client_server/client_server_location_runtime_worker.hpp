/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/client_server/client_server_location_runtime.hpp"
#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/execution/task_result.hpp"

#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace zlink::framework::runtime::client_server::location_runtime_worker
{

inline constexpr std::string_view default_security_identity = "default";

std::uintptr_t next_transport_poller_slot () noexcept;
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

struct client_server_location_runtime_t::snapshot_source_t
{
    std::string channel_name;
    client_server_role_t role = client_server_role_t::client;
    framework_runtime_state_t host_state = framework_runtime_state_t::preparing;
    std::shared_ptr<raw_client_server_client_t> client;
    std::map<std::string, client_server_server_descriptor_t> descriptors_by_endpoint;
    std::vector<raw_client_server_client_t::target_observation_t> transport_targets;
    listener_status_registry_t::client_server_descriptor_ptr_t local_admission;
    std::uint64_t sequence = 0;
};

struct client_server_location_runtime_t::worker_lane_snapshot_t
{
    std::vector<client_channel_t *> client_channels;
    std::vector<std::pair<std::string, std::shared_ptr<raw_client_server_server_t>>> servers;
    std::optional<std::chrono::steady_clock::time_point> fencing_deadline;

    std::optional<std::chrono::steady_clock::time_point> next_deadline () const
    {
        return fencing_deadline;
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

struct client_server_location_runtime_t::client_channel_t
{
    channel_snapshot_t snapshot;
    std::shared_ptr<raw_client_server_client_t> client;
    std::shared_ptr<pump_task_state_t> pump_task;
    // Preserve registration order so multiple manual endpoints matching the same-process
    // local Server pick the first-registered address (spec 03-client-server-channel.ko.md §3.1).
    std::vector<std::string> manual_endpoints;
    std::map<std::string, client_server_server_descriptor_t> descriptors_by_endpoint;
};

} // namespace zlink::framework::runtime::client_server
