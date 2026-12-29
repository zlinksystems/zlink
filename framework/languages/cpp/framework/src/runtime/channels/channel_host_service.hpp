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

namespace client_server
{
class server_owner_registry_t;
}

class channel_host_service_t final : public hosted_service_t, public hosted_service_lifecycle_t
{
  public:
    channel_host_service_t (
      std::shared_ptr<runtime_failure_collector_t> failures,
      message_bus_t bus,
      std::vector<channel_snapshot_t> channels,
      handler_registry_t &handlers,
      serializer_registry_t &serializers,
      std::map<std::string, std::string> advertise_hosts,
      std::shared_ptr<application_job_queue_t> application_jobs = {},
      std::shared_ptr<listener_status_registry_t> listener_statuses = {},
      std::shared_ptr<client_server::server_owner_registry_t> server_owners = {});
    ~channel_host_service_t () override;

    task_t<void> start (service_provider_t &services) override;
    void seal_application_dispatch () noexcept override;
    bool publish_descriptor_state (framework_runtime_state_t state) noexcept override;
    void cancel_execution_waits () noexcept override;
    void wait_for_application_return () noexcept override;
    std::string running_application () override;
    bool wait_for_accepted_callbacks_until (
      std::chrono::steady_clock::time_point deadline) noexcept override;
    void request_stop () noexcept override;
    void stop () noexcept override;

  private:
    friend struct manual_channel_server_test_access_t;
    class server_loop_t;
    class subscriber_loop_t;

    message_bus_t _bus;
    std::vector<channel_snapshot_t> _channels;
    handler_registry_t *_handlers;
    serializer_registry_t *_serializers;
    std::shared_ptr<zlink::context_t> _core_context;
    std::shared_ptr<application_job_queue_t> _application_jobs;
    std::shared_ptr<client_server::server_owner_registry_t> _server_owners;
    service_provider_t *_services = nullptr;
    std::atomic_bool _stop{false};
    std::vector<std::unique_ptr<server_loop_t>> _loops;
    std::vector<std::unique_ptr<subscriber_loop_t>> _subscriber_loops;
    std::vector<std::thread> _threads;
};

} // namespace zlink::framework::runtime
