/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/client_server/client_server_location_runtime.hpp"
#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/transport/endpoint_notation.hpp"

#include <map>
#include <mutex>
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

// Shared between channel_runtime_t manual-endpoint hooks and the runtime so a hook copied
// before stop() remains memory-safe even after client_server_location_runtime_t is destroyed,
// while preserving FIFO ordering of concurrent add/remove calls for lane-owned application.
struct client_server_location_runtime_t::manual_endpoint_queue_t
{
    struct op_t
    {
        bool add = true;
        std::string channel_name;
        std::string endpoint;
    };

    std::mutex mutex;
    std::vector<op_t> pending;
    bool reconcile_needed = false;
    bool stopped = false;

    bool enqueue (bool add, const std::string &channel_name, const std::string &endpoint)
    {
        auto normalized = transport::normalize_endpoint (endpoint);
        if (normalized.empty ())
            return false;
        std::lock_guard lock (mutex);
        if (stopped)
            return false;
        pending.push_back (op_t{add, channel_name, std::move (normalized)});
        reconcile_needed = true;
        return true;
    }

    bool request_reconcile ()
    {
        std::lock_guard lock (mutex);
        if (stopped)
            return false;
        reconcile_needed = true;
        return true;
    }

    bool consume_reconcile_needed ()
    {
        std::lock_guard lock (mutex);
        const bool needed = reconcile_needed;
        reconcile_needed = false;
        return needed;
    }

    std::vector<op_t> take_pending (const std::string &channel)
    {
        std::vector<op_t> out;
        std::lock_guard lock (mutex);
        std::erase_if (pending, [&] (const op_t &op) {
            if (op.channel_name != channel)
                return false;
            out.push_back (op);
            return true;
        });
        return out;
    }

    void reset_for_start ()
    {
        std::lock_guard lock (mutex);
        stopped = false;
        reconcile_needed = false;
        pending.clear ();
    }

    void stop ()
    {
        std::lock_guard lock (mutex);
        stopped = true;
        reconcile_needed = false;
        pending.clear ();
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
    bool store_failed = false;
    std::optional<std::chrono::steady_clock::time_point> recovered_at;
    std::map<std::string, client_server_server_descriptor_t> descriptors_by_endpoint;
};

} // namespace zlink::framework::runtime::client_server
