/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_host_service_start_internal.hpp"
#include "runtime/mesh/mesh_node_host_service_internal.hpp"

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/route_handler_registry.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/mesh/mesh_record_dispatcher.hpp"
#include "runtime/mesh/receive_management_test_probe.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/spots/spot_route_packets.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include "runtime/utils/available_processor_count.hpp"
#include "runtime/utils/weak_runtime_owner.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <limits>
#include <tuple>
#include <utility>

namespace zlink::framework::runtime
{

using mesh_node_host_service_detail::execute_actor_create_operation_target;
using mesh_node_host_service_detail::mesh_new_claim_intent;
using mesh_node_host_service_detail::reject_application_request;
using mesh_node_host_service_detail::terminal_callback_guard_t;
using mesh_node_host_service_detail::trace_mesh_application;

namespace
{
} // namespace

application_dispatch_terminal_owner_t::application_dispatch_terminal_owner_t (
  std::shared_ptr<detail::mesh_node_runtime_t> node,
  std::function<void ()> complete_stateful_dispatch,
  host::mailbox_callback_t release_mailbox_reservation,
  handler_entry_t application_entry) :
    _application_entry (std::move (application_entry)),
    _node (std::move (node)),
    _complete_stateful_dispatch (std::move (complete_stateful_dispatch)),
    _release_mailbox_reservation (std::move (release_mailbox_reservation))
{
}

application_dispatch_terminal_owner_t::application_dispatch_terminal_owner_t (
  application_dispatch_terminal_owner_t &&other) noexcept :
    _application_entry (std::move (other._application_entry)),
    _settled (other._settled.exchange (true, std::memory_order_acq_rel)),
    _node (std::move (other._node)),
    _physical_work (std::move (other._physical_work)),
    _complete_stateful_dispatch (std::move (other._complete_stateful_dispatch)),
    _release_mailbox_reservation (std::move (other._release_mailbox_reservation))
{
    other._complete_stateful_dispatch = {};
    other._release_mailbox_reservation = {};
}

application_dispatch_terminal_owner_t::~application_dispatch_terminal_owner_t () noexcept
{
    settle ();
}

void application_dispatch_terminal_owner_t::settle () noexcept
{
    if (_settled.exchange (true, std::memory_order_acq_rel))
        return;

    _application_entry = {};
    invoke (_complete_stateful_dispatch);
    invoke (_release_mailbox_reservation);
    auto node = std::move (_node);
    _complete_stateful_dispatch = {};
    _release_mailbox_reservation = {};
    if (node)
        node->application_work_finished ();
    node.reset ();
    _physical_work.reset ();
}

host::mailbox_callback_t application_dispatch_terminal_owner_t::take_mailbox_reservation () noexcept
{
    return std::exchange (_release_mailbox_reservation, {});
}

void application_dispatch_terminal_owner_t::retain_physical_work (
  offload_executor_t::retained_work_t work) noexcept
{
    _physical_work = std::move (work);
}

template <typename Callback>
void application_dispatch_terminal_owner_t::invoke (const Callback &callback) noexcept
{
    if (!callback)
        return;
    try {
        callback ();
    }
    catch (...) {
    }
}

namespace
{
handler_registry_t &empty_handler_filters ()
{
    static handler_registry_t filters;
    return filters;
}
} // namespace

mesh_node_host_service_t::mesh_node_host_service_t (
  std::shared_ptr<runtime_failure_collector_t> failures,
  std::vector<std::shared_ptr<detail::mesh_node_builder_state_t>> registrations,
  serializer_registry_t &serializers,
  dispatch_options_t dispatch_options,
  std::shared_ptr<listener_status_registry_t> listener_statuses,
  std::shared_ptr<application_job_queue_t> application_jobs,
  std::shared_ptr<detail::app_state_access_t> status_access) :
    mesh_node_host_service_t (std::move (failures),
                              std::move (registrations),
                              serializers,
                              empty_handler_filters (),
                              std::move (dispatch_options),
                              std::move (listener_statuses),
                              std::move (application_jobs),
                              std::move (status_access))
{
}

mesh_node_host_service_t::mesh_node_host_service_t (
  std::shared_ptr<runtime_failure_collector_t> failures,
  std::vector<std::shared_ptr<detail::mesh_node_builder_state_t>> registrations,
  serializer_registry_t &serializers,
  handler_registry_t &filters,
  dispatch_options_t dispatch_options,
  std::shared_ptr<listener_status_registry_t> listener_statuses,
  std::shared_ptr<application_job_queue_t> application_jobs,
  std::shared_ptr<detail::app_state_access_t> status_access) :
    hosted_service_lifecycle_t (std::move (failures)),
    _registrations (std::move (registrations)),
    _serializers (&serializers),
    _filters (&filters),
    _dispatch_options (std::make_shared<const dispatch_options_t> (std::move (dispatch_options))),
    _application_dispatch ([&] {
        const auto app_workers =
          ::zlink::framework::runtime::default_channel_handler_worker_count ();
        return std::make_shared<offload_executor_t> (
          _registrations.size () + 1, _registrations.size () + app_workers,
          ::zlink::framework::runtime::default_worker_idle_timeout, "zlink-mesh-app", app_workers,
          ::zlink::framework::runtime::default_application_worker_budget ());
    }()),
    _application_jobs (
      application_jobs
        ? std::move (application_jobs)
        : std::make_shared<application_job_queue_t> (application_job_queue_configuration_t{
            application_job_queue_profile_t::balanced, std::nullopt, 1,
            static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ())})),
    _listener_statuses (std::move (listener_statuses)),
    _status_access (std::move (status_access))
{
    _lookup = std::make_shared<mesh_lookup_t> ();
    _nodes.reserve (_registrations.size ());
    _lookup->nodes.reserve (_registrations.size ());
    for (const auto &registration : _registrations) {
        auto node = std::make_shared<detail::mesh_node_runtime_t> (registration);
        node->bind_serializers (serializers);
        if (registration) {
            _lookup->nodes_by_mesh.emplace (registration->mesh_name, node);
            if (registration->spot_state)
                _lookup->spot_states_by_mesh.emplace (registration->mesh_name,
                                                      registration->spot_state);
        }
        _lookup->nodes.push_back (node);
        _nodes.push_back (std::move (node));
    }
}

std::shared_ptr<detail::mesh_node_runtime_t>
mesh_node_host_service_t::mesh_lookup_t::find_mesh_node (std::string_view mesh_name) const noexcept
{
    if (mesh_name.empty ())
        return nodes.size () == 1 ? nodes.front () : nullptr;
    const auto found = nodes_by_mesh.find (mesh_name);
    return found != nodes_by_mesh.end () ? found->second : nullptr;
}

std::shared_ptr<detail::spot_node_builder_state_t>
mesh_node_host_service_t::mesh_lookup_t::find_spot_state (std::string_view mesh_name) const noexcept
{
    const auto node = find_mesh_node (mesh_name);
    if (!node)
        return nullptr;
    const auto found = spot_states_by_mesh.find (node->mesh_name ());
    return found != spot_states_by_mesh.end () ? found->second : nullptr;
}

std::shared_ptr<detail::mesh_node_runtime_t>
mesh_node_host_service_t::find_mesh_node (std::string_view mesh_name) const noexcept
{
    return _lookup ? _lookup->find_mesh_node (mesh_name) : nullptr;
}

std::shared_ptr<detail::spot_node_builder_state_t>
mesh_node_host_service_t::find_spot_state (std::string_view mesh_name) const noexcept
{
    return _lookup ? _lookup->find_spot_state (mesh_name) : nullptr;
}

mesh_node_host_service_t::~mesh_node_host_service_t ()
{
    stop ();
}

result_t<std::shared_ptr<detail::mesh_node_runtime_t>>
mesh_node_host_service_t::select_object_mesh (const std::optional<std::string> &mesh_name) const
{
    std::shared_ptr<detail::mesh_node_runtime_t> selected;
    std::size_t object_mesh_count = 0;
    for (std::size_t index = 0; index < _nodes.size (); ++index) {
        const auto &node = _nodes[index];
        if (!node || index >= _registrations.size () || !_registrations[index]
            || _registrations[index]->object_role == object_role_t::none)
            continue;
        ++object_mesh_count;
        if (!mesh_name || node->mesh_name () == *mesh_name)
            selected = node;
    }
    if (mesh_name) {
        if (selected)
            return result_t<std::shared_ptr<detail::mesh_node_runtime_t>>::success (
              std::move (selected));
        return result_t<std::shared_ptr<detail::mesh_node_runtime_t>>::failure (
          framework_error_kind_t::not_found, "The selected object Mesh is not registered");
    }
    if (object_mesh_count == 0)
        return result_t<std::shared_ptr<detail::mesh_node_runtime_t>>::failure (
          framework_error_kind_t::not_configured, "No object Client or Server Mesh is registered");
    if (object_mesh_count > 1)
        return result_t<std::shared_ptr<detail::mesh_node_runtime_t>>::failure (
          framework_error_kind_t::invalid_operation,
          "More than one object Mesh is registered; select one with in_mesh");
    return result_t<std::shared_ptr<detail::mesh_node_runtime_t>>::success (std::move (selected));
}

void mesh_node_host_service_t::request_stop () noexcept
{
    _descriptor_stop.request_stop ();
    seal_application_dispatch ();
    if (_application_jobs)
        _application_jobs->stop ();
}

void mesh_node_host_service_t::begin_drain (std::chrono::steady_clock::time_point deadline) noexcept
{
    {
        std::lock_guard lock (_dispatch_gate_mutex);
        if (!_linger_disabled)
            _shutdown_deadline = deadline;
    }
    for (const auto &node : _nodes) {
        if (node)
            node->cancel_unsent_operations (deadline);
    }
}

void mesh_node_host_service_t::force_close_sessions () noexcept
{
    {
        std::lock_guard lock (_dispatch_gate_mutex);
        _shutdown_deadline.reset ();
        _linger_disabled = true;
    }
    for (auto &node : _nodes)
        _runtime_failures->capture ([&] { node->disable_shutdown_linger (); });
}

void mesh_node_host_service_t::seal_application_dispatch () noexcept
{
    {
        std::lock_guard lock (_dispatch_gate_mutex);
        _accept_application_dispatch.store (false, std::memory_order_release);
    }
    _dispatch_gate_changed.notify_all ();
}

bool mesh_node_host_service_t::wait_for_accepted_callbacks_until (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    std::unique_lock lock (_dispatch_gate_mutex);
    auto settled = [this] {
        if (_active_direct_dispatch != 0)
            return false;
        return std::all_of (_nodes.begin (), _nodes.end (), [] (const auto &node) {
            return node->pending_application_callbacks () == 0
                   && node->active_application_callbacks () == 0
                   && node->pending_transport_operations () == 0
                   && node->active_completion_waiters () == 0;
        });
    };
    for (;;) {
        if (settled ())
            return true;
        if (std::chrono::steady_clock::now () >= deadline)
            return false;
        _dispatch_gate_changed.wait_until (
          lock,
          std::min (deadline, std::chrono::steady_clock::now () + std::chrono::milliseconds (1)));
    }
}

struct mesh_node_host_service_t::target_lease_lifetime_t
{
    explicit target_lease_lifetime_t (location_runtime_t *runtime) : location_runtime (runtime) {}

    bool owns_live (const std::optional<location_owner_token_t> &expected = std::nullopt) noexcept
    {
        std::lock_guard lock (mutex);
        if (!alive)
            return false;
        if (!location_runtime)
            return true;
        if (!expected)
            return location_runtime->owner_lease_usable ();
        const auto current = location_runtime->current_owner_observation ();
        return current && current->owner_id == expected->owner_id
               && current->lease_generation == expected->lease_generation;
    }

    std::optional<location_owner_token_t> current_owner (bool require_publication) noexcept
    {
        std::lock_guard lock (mutex);
        if (!alive || !location_runtime)
            return std::nullopt;
        return require_publication ? location_runtime->current_owner_token ()
                                   : location_runtime->descriptor_publication_owner ();
    }

    std::function<void ()> on_owner_lease_ended (owner_lease_ended_listener_t listener)
    {
        std::lock_guard lock (mutex);
        if (!alive || !location_runtime)
            return [] {};
        return location_runtime->on_owner_lease_ended (std::move (listener));
    }

    void close () noexcept
    {
        std::lock_guard lock (mutex);
        alive = false;
        location_runtime = nullptr;
    }

    std::mutex mutex;
    bool alive = true;
    location_runtime_t *location_runtime = nullptr;
};

void mesh_node_host_service_t::init_target_lease_lifetime ()
{
    _target_lease_lifetime = std::make_shared<target_lease_lifetime_t> (_location_runtime);
}

std::function<bool ()> mesh_node_host_service_t::make_target_owns_live (
  std::optional<location_owner_token_t> expected_owner) const
{
    return [weak = std::weak_ptr<target_lease_lifetime_t> (_target_lease_lifetime),
            expected_owner = std::move (expected_owner)] {
        const auto active = weak.lock ();
        return active && active->owns_live (expected_owner);
    };
}

on_owner_lease_ended_fn mesh_node_host_service_t::make_target_on_owner_lease_ended () const
{
    return [weak = std::weak_ptr<target_lease_lifetime_t> (_target_lease_lifetime)] (
             owner_lease_ended_listener_t listener) -> std::function<void ()> {
        const auto active = weak.lock ();
        return active ? active->on_owner_lease_ended (std::move (listener))
                      : std::function<void ()>{[] {}};
    };
}

std::function<std::optional<location_owner_token_t> ()>
mesh_node_host_service_t::make_target_owner_getter (bool require_publication) const
{
    return [weak = std::weak_ptr<target_lease_lifetime_t> (_target_lease_lifetime),
            require_publication] {
        const auto active = weak.lock ();
        return active ? active->current_owner (require_publication)
                      : std::optional<location_owner_token_t>{};
    };
}

void mesh_node_host_service_t::cancel_execution_waits () noexcept
{
    if (_application_dispatch)
        _application_dispatch->expire_application ();
}

std::string mesh_node_host_service_t::running_application ()
{
    return _application_dispatch ? _application_dispatch->running_application ("mesh") : "";
}

void mesh_node_host_service_t::wait_for_application_return () noexcept
{
    std::unique_lock lock (_dispatch_gate_mutex);
    while (_active_direct_dispatch != 0 || std::ranges::any_of (_nodes, [] (const auto &node) {
               return node->pending_application_callbacks () != 0
                      || node->active_application_callbacks () != 0;
           }))
        _dispatch_gate_changed.wait_for (lock, std::chrono::milliseconds (1));
}

void mesh_node_host_service_t::stop () noexcept
{
    if (_target_lease_lifetime) {
        _target_lease_lifetime->close ();
        _target_lease_lifetime.reset ();
    }
    if (_actor_destroy_gate)
        _runtime_failures->capture ([&] {
            _actor_destroy_gate->stop_and_wait ();
            _actor_destroy_gate.reset ();
        });
    request_stop ();
    if (_application_dispatch)
        _runtime_failures->capture ([&] { _application_dispatch->drain_application (); });
    _stop.store (true, std::memory_order_release);
    for (const auto &node : _nodes)
        node->signal_dispatch_activity ();
    if (_application_dispatch)
        _runtime_failures->capture ([&] { _application_dispatch->drain (); });
    _completion_dispatcher.reset ();
    for (auto &node : _nodes)
        _runtime_failures->capture ([&] { node->bind_descriptor_publisher ({}); });
    if (_location_runtime)
        _runtime_failures->capture ([&] {
            infrastructure_result ([&] {
                return _location_runtime->set_descriptor_activation ({});
            }).value ();
            infrastructure_result ([&] {
                return _location_runtime->set_descriptor_renewal ({});
            }).value ();
            infrastructure_result ([&] {
                return _location_runtime->set_unconfirmed_reservation_renewal ({});
            }).value ();
        });
    std::shared_ptr<task_completion_source_t<bool>> publication;
    {
        std::lock_guard lock (_descriptor_publish_mutex);
        publication = _descriptor_publication;
    }
    if (publication)
        _runtime_failures->capture ([&] { publication->task ().result (); });
    if (_location_store)
        for (const auto &descriptor : _published_mesh_descriptors) {
            if (descriptor.owner_id.empty ())
                continue;
            _runtime_failures->capture ([&] {
                auto deadline = std::chrono::steady_clock::time_point::max ();
                const auto &lifecycle = _registrations.at (0)->spot_state->host_lifecycle;
                if (lifecycle) {
                    const auto shutdown = lifecycle ();
                    if (shutdown.shutdown_deadline) {
                        deadline =
                          std::chrono::steady_clock::now ()
                          + (*shutdown.shutdown_deadline - std::chrono::system_clock::now ());
                    }
                }
                if (std::chrono::steady_clock::now () >= deadline)
                    return;
                infrastructure_result ([&] {
                    return _location_store->remove_mesh_node (
                      {descriptor.mesh_name, descriptor.rid},
                      {descriptor.owner_id, descriptor.lease_generation}, deadline);
                }).value ();
            });
        }
    {
        std::lock_guard lock (_descriptor_publish_mutex);
        _published_mesh_nodes.clear ();
        _published_mesh_descriptors.clear ();
        _changed_mesh_descriptors.clear ();
        _location_runtime = nullptr;
    }
    std::optional<std::chrono::steady_clock::time_point> shutdown_deadline;
    {
        std::lock_guard lock (_dispatch_gate_mutex);
        if (_linger_disabled)
            shutdown_deadline = std::chrono::steady_clock::now ();
        else
            shutdown_deadline = _shutdown_deadline;
    }
    for (auto &node : _nodes) {
        _runtime_failures->capture ([&] { node->stop (shutdown_deadline); });
        if (_listener_statuses)
            _runtime_failures->capture ([&] {
                _listener_statuses->remove (listener_kind_t::route_mesh, node->mesh_name ());
            });
    }
}

void mesh_node_host_service_t::visit_relocation_nodes (
  const std::function<void (const std::shared_ptr<detail::mesh_node_runtime_t> &)> &visitor) const
{
    if (!visitor)
        return;
    for (const auto &node : _nodes)
        visitor (node);
}

std::vector<std::shared_ptr<detail::mesh_node_runtime_t>> mesh_node_host_service_t::nodes () const
{
    return _nodes;
}

task_t<void> mesh_node_host_service_t::drain_application_owner (
  std::shared_ptr<detail::mesh_node_runtime_t> node,
  std::shared_ptr<detail::mesh_node_builder_state_t> registration,
  std::string owner,
  bool reject_only,
  service_provider_t *services,
  serializer_registry_t *serializers,
  const handler_registry_t *filters,
  detail::retained_dispatch_options_t dispatch_options,
  offload_executor_t *executor)
{
    offload_executor_t::retained_work_t physical_work;
    // Move parameter dependencies into locals so they are destroyed before credit.
    auto owned_node = std::move (node);
    auto owned_registration = std::move (registration);
    auto &mailbox = owned_node->native_node ().transport ().mailbox ();
    if (!mailbox.begin_application_drain (owner))
        co_return;
    const auto deadline = std::chrono::steady_clock::now () + dispatch_limits::owner_time_budget;
    try {
        const mesh::service_mailbox_t::application_dispatch_t dispatch =
          [&] (const host::ready_record_t &ready, host::receive_record_t &record,
               std::vector<zlink::message_t> parts, application_job_queue_t::permit_t permit) {
              dispatch_application (
                owned_node, owned_registration, ready, record, std::move (parts),
                reject_only || (executor && executor->application_expired ()), services,
                serializers, filters, dispatch_options, {}, executor, std::move (permit));
          };
        const std::function<void ()> started = [&owned_node] {
            owned_node->application_work_started ();
        };
        const std::function<void ()> rejected = [&owned_node] {
            owned_node->application_work_finished ();
        };
        while (true) {
            auto pending = owned_node->native_node ().dispatch_application_owner (
              owner, dispatch, started, rejected);
            bool claimed;
            if (const auto ready = std::get_if<bool> (&pending))
                claimed = *ready;
            else {
                auto &task = std::get<task_t<bool>> (pending);
                if (!task.await_ready () && !physical_work && executor)
                    physical_work = executor->retain_internal_work ();
                claimed = co_await task;
            }
            if (!claimed)
                break;
            // Shutdown rejection leaves no executor to reschedule records, so reject-only drain must reach empty.
            if (!reject_only && std::chrono::steady_clock::now () >= deadline)
                break;
        }
    }
    catch (...) {
        mailbox.end_application_drain (owner);
        throw;
    }
    mailbox.end_application_drain (owner);
}

task_t<zlink::submit_result_t>
mesh_node_host_service_t::submit_local_node_send (std::shared_ptr<detail::mesh_node_runtime_t> node,
                                                  std::vector<zlink::message_t> parts)
{
    const auto found = std::find (_nodes.begin (), _nodes.end (), node);
    if (found == _nodes.end () || _services == nullptr || _serializers == nullptr)
        co_return zlink::submit_result_t::not_found;
    const auto index = static_cast<std::size_t> (std::distance (_nodes.begin (), found));
    const auto registration = _registrations[index];
    const auto source_rid = co_await node->routing_id_async ();
    if (!source_rid)
        co_return zlink::submit_result_t::not_found;
    node->note_local_node_submit_attempt ();

    {
        std::lock_guard lock (_dispatch_gate_mutex);
        if (!_accept_application_dispatch.load (std::memory_order_relaxed)
            || (_location_runtime && !_location_runtime->owner_lease_usable ()))
            co_return zlink::submit_result_t::terminated;
    }
    using permit_t = application_job_queue_t::permit_t;
    auto supplied = std::make_shared<task_completion_source_t<std::shared_ptr<permit_t>>> ();
    auto waiter = _application_jobs->wait_for_job (
      [supplied] (std::optional<permit_t> permit) {
          supplied->complete (result_t<std::shared_ptr<permit_t>>::success (
            permit ? std::make_shared<permit_t> (std::move (*permit)) : nullptr));
      },
      sum_part_bytes (parts));
    auto application_job = co_await supplied->task ();
    if (!application_job)
        co_return zlink::submit_result_t::terminated;
    {
        std::lock_guard lock (_dispatch_gate_mutex);
        if (!_accept_application_dispatch.load (std::memory_order_relaxed)
            || (_location_runtime && !_location_runtime->owner_lease_usable ()))
            co_return zlink::submit_result_t::terminated;
    }
    _application_jobs->publish_pressure ();

    host::ready_record_t owner;
    host::receive_record_t record;
    record.kind = host::record_kind_t::node_send;
    record.domain = host::ready_domain_t::application;
    record.source_node_rid = *source_rid;
    mesh::service_mailbox_record_t mailbox_record;
    mailbox_record.owner = mesh::service_mailbox_t::application_owner (owner);
    mailbox_record.domain = mesh::service_mailbox_domain_t::application;
    mailbox_record.application_permit.emplace (std::move (*application_job));
    mailbox_record.application.emplace (
      host::local_application_dispatch_t{std::move (owner), std::move (record), std::move (parts)});
    if (!node->native_node ().transport ().mailbox ().try_enqueue (std::move (mailbox_record)))
        co_return zlink::submit_result_t::terminated;
    co_return zlink::submit_result_t::ok;
}

} // namespace zlink::framework::runtime
