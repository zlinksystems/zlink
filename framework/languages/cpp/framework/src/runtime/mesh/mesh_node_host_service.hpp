/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include "runtime/diagnostics/dispatch_options_access.hpp"

#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/mesh/application_dispatch_terminal_owner.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/host/hosted_service_lifecycle.hpp"
#include "runtime/diagnostics/listener_status_registry.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/locations/target_reservation.hpp"
#include "runtime/locations/object_creation.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"

#include <zlink/framework/contracts/configuration/module.hpp>
#include <zlink/framework/contracts/dispatch/execution.hpp>
#include <zlink/framework/contracts/handlers/handler_registry.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <vector>

namespace zlink::framework::detail
{
class route_handler_registry_t;
struct app_state_access_t;
}

namespace zlink::framework::runtime
{

class location_runtime_t;
class live_location_reader_t;

result_t<std::optional<messaging::envelope_header_t>>
decode_mesh_record_header (const host::receive_record_t &record,
                           std::vector<zlink::message_t> &parts,
                           bool capture_flow,
                           const dispatch_options_t &dispatch_options = {});

class mesh_node_host_service_t final : public hosted_service_t, public hosted_service_lifecycle_t
{
  public:
    mesh_node_host_service_t (
      std::shared_ptr<runtime_failure_collector_t> failures,
      std::vector<std::shared_ptr<detail::mesh_node_builder_state_t>> registrations,
      serializer_registry_t &serializers,
      dispatch_options_t dispatch_options = {},
      std::shared_ptr<listener_status_registry_t> listener_statuses = {},
      std::shared_ptr<application_job_queue_t> application_jobs = {},
      std::shared_ptr<detail::app_state_access_t> status_access = {});
    mesh_node_host_service_t (
      std::shared_ptr<runtime_failure_collector_t> failures,
      std::vector<std::shared_ptr<detail::mesh_node_builder_state_t>> registrations,
      serializer_registry_t &serializers,
      handler_registry_t &filters,
      dispatch_options_t dispatch_options = {},
      std::shared_ptr<listener_status_registry_t> listener_statuses = {},
      std::shared_ptr<application_job_queue_t> application_jobs = {},
      std::shared_ptr<detail::app_state_access_t> status_access = {});
    ~mesh_node_host_service_t () override;

    task_t<void> start (service_provider_t &services) override;
    void request_stop () noexcept override;
    void stop () noexcept override;
    std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> nodes () const;
    // Called once if another process took an Automatic RID of this host while its Store was
    // replaced (Location runtime §5.1). Set before start ().
    void on_routing_id_lost (std::function<void ()> lost) { _routing_id_lost = std::move (lost); }
    result_t<std::shared_ptr<detail::mesh_node_runtime_t>>
    select_object_mesh (const std::optional<std::string> &mesh_name) const;
    actor_manager_t actor_manager ();
    static task_t<mesh_node_descriptor_t>
    select_actor_entry_spot (std::shared_ptr<detail::mesh_node_runtime_t> source,
                             std::shared_ptr<live_location_reader_t> discovery,
                             actor_ref_t actor,
                             std::chrono::steady_clock::time_point deadline);
    struct mesh_lookup_t
    {
        std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> nodes;
        std::map<std::string, std::shared_ptr<detail::mesh_node_runtime_t>, std::less<>>
          nodes_by_mesh;
        std::map<std::string, std::shared_ptr<detail::spot_node_builder_state_t>, std::less<>>
          spot_states_by_mesh;

        std::shared_ptr<detail::mesh_node_runtime_t>
        find_mesh_node (std::string_view mesh_name) const noexcept;
        std::shared_ptr<detail::spot_node_builder_state_t>
        find_spot_state (std::string_view mesh_name) const noexcept;
    };

    std::shared_ptr<detail::mesh_node_runtime_t>
    find_mesh_node (std::string_view mesh_name) const noexcept;
    std::shared_ptr<detail::spot_node_builder_state_t>
    find_spot_state (std::string_view mesh_name) const noexcept;
    std::weak_ptr<const mesh_lookup_t> weak_lookup () const noexcept { return _lookup; }
    task_t<zlink::submit_result_t>
    submit_local_node_send (std::shared_ptr<detail::mesh_node_runtime_t> node,
                            std::vector<zlink::message_t> parts);
    void begin_drain (std::chrono::steady_clock::time_point deadline) noexcept override;
    void seal_application_dispatch () noexcept override;
    void force_close_sessions () noexcept override;
    void cancel_execution_waits () noexcept override;
    void wait_for_application_return () noexcept override;
    std::string running_application () override;
    bool wait_for_accepted_callbacks_until (
      std::chrono::steady_clock::time_point deadline) noexcept override;
    bool publish_descriptor_state (framework_runtime_state_t state) noexcept override;
    void visit_relocation_nodes (
      const std::function<void (const std::shared_ptr<detail::mesh_node_runtime_t> &)> &visitor)
      const override;
    task_t<bool> activate_mesh_descriptors (location_write_intent_t intent,
                                            std::stop_token cancellation,
                                            std::chrono::steady_clock::time_point deadline);
    task_t<bool> republish_after_store_recovery (location_write_intent_t intent,
                                                 std::stop_token cancellation,
                                                 std::chrono::steady_clock::time_point deadline);

  private:
    friend struct mesh_node_host_service_test_access_t;
    friend struct object_creation_mesh_error_test_access_t;
    struct actor_destroy_callback_gate_t;
    struct node_receive_role_t;
    struct target_lease_lifetime_t;

    task_t<spot_create_result_t> create_user_spot (bool exclusive,
                                                   std::optional<spot_id_t> spot_id,
                                                   std::string stable_type,
                                                   std::optional<std::string> mesh_name,
                                                   std::optional<message_t> request,
                                                   std::chrono::milliseconds timeout);
    task_t<std::optional<spot_ref_t>> find_user_spot (spot_id_t spot_id);
    task_t<bool> close_user_spot (std::shared_ptr<detail::mesh_node_runtime_t> source,
                                  spot_ref_t spot,
                                  std::chrono::steady_clock::time_point deadline,
                                  std::uint64_t wire_deadline);
    task_t<actor_create_result_t> create_actor (bool exclusive,
                                                actor_id_t actor_id,
                                                std::string stable_type,
                                                std::optional<std::string> mesh_name,
                                                std::optional<message_t> request,
                                                std::chrono::milliseconds timeout,
                                                creation_operation_identity_t operation);
    //  Target-owned Actor creation: source does not reserve; target reserves itself
    //  and settles the creation terminal. Returns empty when target answered
    //  routeNotConnected (exclude host run), or stale outcome via optional sentinel.
    task_t<std::optional<actor_create_result_t>>
    complete_remote_actor_creation (std::shared_ptr<host::public_host_runtime_t> source,
                                    host::node_status_t source_status,
                                    mesh_node_descriptor_t target,
                                    std::chrono::steady_clock::time_point deadline,
                                    std::chrono::system_clock::time_point operation_deadline,
                                    actor_id_t actor_id,
                                    std::string stable_type,
                                    std::vector<std::uint8_t> creation_payload,
                                    std::string content_type,
                                    creation_operation_identity_t operation,
                                    std::stop_token cancellation,
                                    bool &stale_authority_retry);
    // The reference parameters point into the caller's coroutine frame: the caller
    // must co_await this task at once (mesh_node_host_operations.cpp does), never store or detach it.
    task_t<actor_create_result_t>
    create_local_actor (std::shared_ptr<detail::mesh_node_runtime_t> node,
                        std::shared_ptr<host::public_host_runtime_t> owner,
                        const mesh_node_descriptor_t &target,
                        actor_id_t &actor_id,
                        std::string &stable_type,
                        std::vector<std::uint8_t> creation_payload,
                        std::string content_type,
                        std::chrono::steady_clock::time_point deadline,
                        const object_creation_key_t &reserve_key,
                        const object_reservation_fence_t &fence,
                        const creation_operation_identity_t &operation,
                        std::chrono::system_clock::time_point operation_deadline,
                        unconfirmed_reservation_tracker_t::handle_t tracked,
                        object_creation_t attempt);
    static task_t<actor_create_result_t>
    complete_local_actor_creation (task_t<zlink::framework::detail::actor_join_reply_t> joining,
                                   target_reservation_ops_t ops,
                                   std::shared_ptr<location_repository_t> store,
                                   std::shared_ptr<detail::mesh_node_runtime_t> node,
                                   std::shared_ptr<host::public_host_runtime_t> owner,
                                   std::shared_ptr<void> admission,
                                   serializer_registry_t *serializers,
                                   std::chrono::steady_clock::time_point deadline,
                                   mesh_node_descriptor_t target,
                                   actor_ref_t created,
                                   actor_id_t actor_id,
                                   std::string stable_type,
                                   object_creation_key_t reserve_key,
                                   object_reservation_fence_t fence,
                                   authority_snapshot_t creating_snapshot,
                                   creation_operation_identity_t operation,
                                   std::chrono::system_clock::time_point operation_deadline,
                                   unconfirmed_reservation_tracker_t::handle_t tracked,
                                   object_creation_t attempt);
    task_t<std::optional<actor_ref_t>> find_actor (actor_id_t actor_id);
    task_t<std::optional<spot_ref_t>> find_actor_spot (actor_id_t actor_id);
    task_t<std::shared_ptr<detail::mesh_node_runtime_t>>
    find_local_actor_node_async (std::string_view mesh_name, node_rid_t actor_node);
    task_t<void> update_actor_destroy_authority (actor_ref_t actor,
                                                 bool closing,
                                                 std::string expected_store_version);
    task_t<bool> destroy_actor (actor_ref_t actor);

    static void
    dispatch_application (const std::shared_ptr<detail::mesh_node_runtime_t> &node,
                          const std::shared_ptr<detail::mesh_node_builder_state_t> &registration,
                          const host::ready_record_t &owner,
                          host::receive_record_t &record,
                          std::vector<zlink::message_t> parts,
                          bool reject_only,
                          service_provider_t *services,
                          serializer_registry_t *serializers,
                          const handler_registry_t *filters,
                          const detail::retained_dispatch_options_t &dispatch_options,
                          serial_execution_queue_t::async_completion_t application_completed = {},
                          offload_executor_t *executor = nullptr,
                          application_job_queue_t::permit_t application_permit = {});
    static task_t<void>
    drain_application_owner (std::shared_ptr<detail::mesh_node_runtime_t> node,
                             std::shared_ptr<detail::mesh_node_builder_state_t> registration,
                             std::string owner,
                             bool reject_only,
                             service_provider_t *services,
                             serializer_registry_t *serializers,
                             const handler_registry_t *filters,
                             detail::retained_dispatch_options_t dispatch_options,
                             offload_executor_t *executor);

    std::vector<std::shared_ptr<detail::mesh_node_builder_state_t>> _registrations;
    std::shared_ptr<mesh_lookup_t> _lookup;
    serializer_registry_t *_serializers;
    handler_registry_t *_filters;
    detail::retained_dispatch_options_t _dispatch_options;
    service_provider_t *_services = nullptr;
    std::shared_ptr<location_repository_t> _location_store;
    location_runtime_t *_location_runtime = nullptr;
    std::shared_ptr<target_lease_lifetime_t> _target_lease_lifetime;
    std::shared_ptr<unconfirmed_reservation_tracker_t> _unconfirmed_reservations =
      unconfirmed_reservation_tracker_t::create ();
    std::vector<mesh_node_descriptor_key_t> _published_mesh_nodes;
    std::vector<mesh_node_descriptor_t> _published_mesh_descriptors;
    // Meshes with option changes that the Store has not confirmed.
    std::set<std::string> _changed_mesh_descriptors;
    std::mutex _descriptor_publish_mutex;
    std::shared_ptr<task_completion_source_t<bool>> _descriptor_publication;
    std::stop_source _descriptor_stop;
    std::atomic_bool _stop{false};
    std::atomic_bool _accept_application_dispatch{false};
    mutable std::mutex _dispatch_gate_mutex;
    std::condition_variable _dispatch_gate_changed;
    std::uint64_t _active_direct_dispatch = 0;
    std::optional<std::chrono::steady_clock::time_point> _shutdown_deadline;
    bool _linger_disabled = false;
    detail::completion_dispatcher_borrow_t _completion_dispatcher{};
    std::shared_ptr<offload_executor_t> _application_dispatch;
    std::shared_ptr<application_job_queue_t> _application_jobs;
    std::shared_ptr<listener_status_registry_t> _listener_statuses;
    std::shared_ptr<detail::app_state_access_t> _status_access;
    std::shared_ptr<actor_destroy_callback_gate_t> _actor_destroy_gate;
    std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> _nodes;

    auto
    make_application_owner_work (std::shared_ptr<detail::mesh_node_runtime_t> node,
                                 std::shared_ptr<detail::mesh_node_builder_state_t> registration,
                                 std::string owner);
    std::shared_ptr<offload_executor_t::role_t> make_node_receive_role (
      const std::shared_ptr<detail::mesh_node_runtime_t> &node,
      const std::shared_ptr<detail::mesh_node_builder_state_t> &registration,
      const std::shared_ptr<std::optional<application_job_queue_t::permit_t>> &receive_permit);
    std::optional<location_owner_token_t> current_location_owner () const;
    void init_target_lease_lifetime ();
    std::function<bool ()> make_target_owns_live (
      std::optional<location_owner_token_t> expected_owner = std::nullopt) const;
    on_owner_lease_ended_fn make_target_on_owner_lease_ended () const;
    std::function<std::optional<location_owner_token_t> ()>
    make_target_owner_getter (bool require_publication = true) const;
    bool write_mesh_descriptor_state (framework_runtime_state_t state) noexcept;
    void request_descriptor_publication ();
    task_t<bool> publish_requested_descriptors (location_write_intent_t intent,
                                                std::stop_token cancellation,
                                                std::chrono::steady_clock::time_point deadline,
                                                bool background);
    task_t<bool> publish_mesh_descriptors (location_write_intent_t intent,
                                           std::stop_token cancellation,
                                           std::chrono::steady_clock::time_point deadline);
    task_t<bool> write_mesh_descriptors (const std::vector<mesh_node_descriptor_t> &descriptors,
                                         const std::set<std::string> &changed,
                                         location_write_intent_t intent,
                                         std::stop_token cancellation,
                                         std::chrono::steady_clock::time_point deadline);
    task_t<location_write_result_t> rejoin_descriptor (mesh_node_descriptor_t descriptor);
    // Another process holds an Automatic RID of this host, so its descriptors are not published
    // any more.
    std::atomic_bool _routing_id_taken = false;
    std::function<void ()> _routing_id_lost;
    // Caller holds _descriptor_publish_mutex. Null once a concurrent publication
    // replaced the descriptor copied before a Store write.
    mesh_node_descriptor_t *unchanged_published_descriptor (const mesh_node_descriptor_t &copied);
};

} // namespace zlink::framework::runtime
