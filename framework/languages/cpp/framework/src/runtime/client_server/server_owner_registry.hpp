/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include <zlink/Contracts/Eventing/poller.hpp>

#include <map>
#include <memory>
#include <mutex>
#include <string>

namespace zlink::framework::runtime::client_server
{

class server_owner_registry_t final : public std::enable_shared_from_this<server_owner_registry_t>
{
  public:
    enum class path_t
    {
        none,
        store,
        manual
    };

    server_owner_registry_t (message_bus_t bus,
                             bool has_store,
                             std::map<std::string, std::string> advertise_hosts,
                             std::shared_ptr<listener_status_registry_t> listeners);

    path_t path_for (const channel_snapshot_t &channel) const noexcept;

    // Retained cleanup and host lifecycle calls share the same entry registry.
    std::shared_ptr<raw_client_server_server_t>
    start (const channel_snapshot_t &channel,
           raw_client_server_server_options_t options = {},
           offload_executor_t *executor = nullptr);
    void publish_started (const raw_client_server_server_t &owner);
    void finish_stop (const std::string &channel_name,
                      std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt);
    void bind_started_listener (std::function<void (const std::string &)> notify);

    listener_status_registry_t::client_server_descriptor_ptr_t
    published (const std::string &channel_name) const;
    std::optional<std::string> bound_endpoint (const std::string &channel_name) const;

  private:
    struct entry_t
    {
        std::unique_ptr<zlink::poller_t> manual_poller;
        std::shared_ptr<raw_client_server_server_t> owner;
        std::string bound_endpoint;
    };

    message_bus_t _bus;
    const bool _has_store;
    std::map<std::string, std::string> _advertise_hosts;
    std::shared_ptr<listener_status_registry_t> _listeners;
    // Keep a channel registered through native close, including a failed close.
    mutable std::mutex _owners_mutex;
    std::map<std::string, entry_t> _owners;
    std::function<void (const std::string &)> _started_listener;
};

} // namespace zlink::framework::runtime::client_server
