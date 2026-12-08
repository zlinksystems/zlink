/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/channels/channel.hpp>
#include <zlink/framework/contracts/configuration/module.hpp>
#include <zlink/framework/contracts/handlers/handler_registry.hpp>
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"

#include <atomic>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace zlink
{
class context_t;
}

namespace zlink::framework::runtime
{

class location_auto_connect_host_service_t;

class channel_host_service_t final : public hosted_service_t, public hosted_service_lifecycle_t
{
  public:
    channel_host_service_t (std::shared_ptr<runtime_failure_collector_t> failures,
                            message_bus_t bus,
                            std::vector<channel_snapshot_t> channels,
                            handler_registry_t &handlers,
                            serializer_registry_t &serializers,
                            std::map<std::string, std::string> advertise_hosts,
                            std::shared_ptr<application_job_queue_t> application_jobs = {},
                            std::shared_ptr<listener_status_registry_t> listener_statuses = {},
                            const location_auto_connect_host_service_t *auto_connect = nullptr);
    ~channel_host_service_t () override;

    task_t<void> start (service_provider_t &services) override;
    void request_stop () noexcept override;
    void stop () noexcept override;

  private:
    friend struct manual_channel_server_test_access_t;
    class server_loop_t;
    class subscriber_loop_t;

    message_bus_t _bus;
    std::vector<channel_snapshot_t> _channels;
    std::map<std::string, std::string> _advertise_hosts;
    handler_registry_t *_handlers;
    serializer_registry_t *_serializers;
    std::shared_ptr<zlink::context_t> _core_context;
    std::shared_ptr<application_job_queue_t> _application_jobs;
    std::shared_ptr<listener_status_registry_t> _listener_statuses;
    // The app owns the location host and starts it before this service.
    const location_auto_connect_host_service_t *_auto_connect;
    service_provider_t *_services = nullptr;
    std::atomic_bool _stop{false};
    std::vector<std::unique_ptr<server_loop_t>> _loops;
    std::vector<std::unique_ptr<subscriber_loop_t>> _subscriber_loops;
    std::vector<std::thread> _threads;
};

} // namespace zlink::framework::runtime
