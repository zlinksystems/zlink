/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/channels/channel_runtime.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/diagnostics/runtime_observation.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/dispatch/receive_batch_budget.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/fanout/raw_fanout_owner.hpp"
#include "runtime/eventing/runtime_wake_timer.hpp"
#include "runtime/locations/location_runtime.hpp"

#include <zlink/framework/contracts/channels/channel.hpp>
#include <zlink/framework/contracts/configuration/services.hpp>
#include <zlink/framework/contracts/handlers/handler_registry.hpp>
#include <zlink/framework/contracts/locations/stores.hpp>
#include <zlink/framework/contracts/monitoring/fanout_runtime.hpp>
#include <zlink/framework/contracts/monitoring/framework_runtime.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace zlink::framework::runtime
{
class serial_execution_queue_t;
}

namespace zlink::framework::runtime::fanout
{

class fanout_location_runtime_t final : public fanout_runtime_t
{
  public:
    fanout_location_runtime_t (message_bus_t bus,
                               std::vector<channel_snapshot_t> channels,
                               location_runtime_t &locations,
                               location_repository_t &store,
                               location_repository_t &leases,
                               service_provider_t &services,
                               serializer_registry_t &serializers,
                               const handler_registry_t &handlers,
                               std::function<framework_runtime_state_t ()> framework_state,
                               std::shared_ptr<offload_executor_t> dispatch_executor,
                               std::map<std::string, std::string> publisher_advertise_hosts = {},
                               std::shared_ptr<listener_status_registry_t> listener_statuses = {},
                               std::shared_ptr<application_job_queue_t> application_jobs = {});
    ~fanout_location_runtime_t () noexcept;

    fanout_location_runtime_t (const fanout_location_runtime_t &) = delete;
    fanout_location_runtime_t &operator= (const fanout_location_runtime_t &) = delete;

    void start ();
    void request_stop () noexcept;
    void stop (std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt,
               const std::function<void ()> &before_publisher_close = {});
    void seal_application_dispatch () noexcept;
    void expire_application () noexcept;
    std::string running_application ();
    bool
    wait_for_accepted_callbacks_until (std::chrono::steady_clock::time_point deadline) noexcept;
    task_t<bool> republish_after_store_recovery (
      location_write_intent_t intent = location_write_intent_t::new_claim,
      std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt);
    bool empty () const noexcept;

    fanout_channel_snapshot_t snapshot (std::string channel_name) const override;
    std::unique_ptr<fanout_runtime_observation_t> observe (
      std::string channel_name,
      std::size_t capacity,
      std::function<void (const observed_status_t<fanout_channel_snapshot_t> &)> observer) override;

    using observer_t =
      zlink::framework::observation_detail::runtime_observer_state_t<fanout_channel_snapshot_t>;

  private:
    friend struct fanout_location_runtime_test_access_t;
    struct publisher_entry_t;
    struct subscriber_entry_t;
    struct subscriber_resource_t
    {
        std::string channel_name;
        std::shared_ptr<raw_fanout_subscriber_t> owner;
        std::shared_ptr<serial_execution_queue_t> dispatch_queue;
        std::shared_ptr<std::atomic_size_t> active_dispatches =
          std::make_shared<std::atomic_size_t> (0);
    };
    struct resource_snapshot_t
    {
        std::vector<std::shared_ptr<raw_fanout_publisher_t>> publishers;
        std::vector<subscriber_resource_t> subscribers;
    };

    static bool accepted_callbacks_drained (const resource_snapshot_t &resources);
    void publish_resources_on_lane ();

    void start_publisher (const channel_snapshot_t &channel,
                          const std::optional<location_owner_token_t> &owner);
    void start_subscriber (const channel_snapshot_t &channel);
    void run ();
    task_t<bool> publish_descriptors (
      location_write_intent_t intent,
      std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt);
    void reconcile_subscribers ();
    void reconcile_subscriber (const subscriber_resource_t &subscriber);
    void publish_snapshot_changes ();
    void publish_snapshot_changes_on_lane () const;
    void request_snapshot_changes ();
    fanout_channel_snapshot_t
    publish_snapshot_on_lane (fanout_channel_snapshot_t current,
                              const std::shared_ptr<observer_t> &initial_observer = {}) const;
    fanout_channel_snapshot_t build_snapshot_on_lane (const std::string &channel_name) const;
    bool is_observable_channel (std::string_view channel_name) const noexcept;
    static bool snapshot_equivalent (const fanout_channel_snapshot_t &left,
                                     const fanout_channel_snapshot_t &right) noexcept;
    void pump (bool had_pollin = false,
               std::optional<std::chrono::steady_clock::time_point> now_override = std::nullopt);
    bool wait_for_activity (std::chrono::milliseconds timeout) noexcept;
    void stop_publishers (std::chrono::steady_clock::time_point deadline);
    void stop_subscribers ();
    task_t<void> publish (const std::string &channel_name,
                          std::string topic,
                          std::string packet_name,
                          std::string content_type,
                          zlink::message_t message);
    bool owner_is_live (const fanout_publisher_descriptor_t &descriptor) const;
    static std::uint64_t make_lifecycle_generation ();

    message_bus_t _bus;
    detail::channel_runtime_t _channel_runtime;
    std::vector<channel_snapshot_t> _channels;
    std::map<std::string, std::string> _publisher_advertise_hosts;
    std::shared_ptr<listener_status_registry_t> _listener_statuses;
    location_runtime_t *_locations;
    location_repository_t *_store;
    location_repository_t *_leases;
    service_provider_t _services;
    // Resolved once during configuration. The service registry is not a concurrent
    // structure, so snapshot reads use this reference instead of resolving again.
    const std::function<framework_runtime_state_t ()> _framework_state;
    serializer_registry_t *_serializers;
    const handler_registry_t *_handlers;
    std::shared_ptr<application_job_queue_t> _application_jobs;
    std::unique_ptr<application_supply_slot_t> _application_supply;
    struct dispatch_progress_t
    {
        std::mutex mutex;
        std::condition_variable changed;
    };
    const std::shared_ptr<dispatch_progress_t> _dispatch_progress =
      std::make_shared<dispatch_progress_t> ();
    std::shared_ptr<offload_executor_t> _dispatch_executor;
    std::unique_ptr<zlink::poller_t> _subscriber_poller;
    eventing::runtime_wake_timer_t _wake_timer;
    mutable state_lane_t _lane;
    std::shared_ptr<task_completion_source_t<void>> _descriptor_publication;
    std::optional<task_t<bool>> _descriptor_renewal;
    std::optional<task_t<void>> _snapshot_publication;
    std::shared_ptr<const resource_snapshot_t> _resources;
    std::map<std::string, std::unique_ptr<publisher_entry_t>> _publishers;
    std::map<std::string, std::unique_ptr<subscriber_entry_t>> _subscribers;
    mutable std::map<std::string, std::uint64_t> _snapshot_sequences;
    mutable std::map<std::string, fanout_channel_snapshot_t> _last_snapshots;
    mutable std::map<std::string, std::vector<std::weak_ptr<observer_t>>> _observers;
    std::size_t _subscriber_pump_cursor = 0;
    bool _subscriber_pollin_enabled = true;
    std::stop_source _stop;
    std::thread _thread;
};

} // namespace zlink::framework::runtime::fanout
