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
#include <cstdlib>
#include <functional>
#include <iostream>
#include <limits>
#include <string_view>
#include <tuple>
#include <utility>

namespace zlink::framework::runtime
{

using mesh_node_host_service_detail::reject_application_request;
using mesh_node_host_service_detail::terminal_callback_guard_t;
using mesh_node_host_service_detail::trace_mesh_application;

using receive_activity_t = std::pair<bool, std::optional<std::chrono::steady_clock::time_point>>;

task_t<receive_activity_t>
next_receive_activity_async (std::shared_ptr<detail::mesh_node_runtime_t> node,
                             std::shared_ptr<detail::spot_node_builder_state_t> spot_state,
                             bool include_next_activity)
{
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
    if (mesh::receive_management_test_probe)
        mesh::receive_management_test_probe->started ();
#endif
    detail::spot_node_runtime_t maintenance (std::move (spot_state));
    const auto management_next =
      co_await maintenance.advance_management_async (include_next_activity);
    if (!include_next_activity)
        co_return receive_activity_t{false, std::nullopt};
    auto [local_pending, next] = co_await node->native_node ().next_dispatch_activity_async ();
    if (management_next && (!next || *management_next < *next))
        next = management_next;
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
    if (mesh::receive_management_test_probe)
        co_await mesh::receive_management_test_probe->calculated (next);
#endif
    co_return receive_activity_t{local_pending, next};
}

struct mesh_node_host_service_t::node_receive_role_t final : offload_executor_t::role_t
{
    node_receive_role_t (
      mesh_node_host_service_t &host,
      std::shared_ptr<detail::mesh_node_runtime_t> node,
      std::shared_ptr<detail::mesh_node_builder_state_t> registration,
      std::shared_ptr<std::optional<application_job_queue_t::permit_t>> receive_permit) :
        host (host),
        node (std::move (node)),
        registration (std::move (registration)),
        receive_permit (std::move (receive_permit)),
        supply (
          host._application_jobs,
          [weak = this->node->native_node ().weak_from_this ()] {
              if (const auto native = weak.lock ())
                  native->transport ().wake_activity_waiter ();
          },
          application_job_queue_t::source_kind_t::pausable)
    {
    }

    bool run () override
    {
        if (host._stop.load (std::memory_order_acquire)) {
            supply.close ();
            return false;
        }
        return rotate ();
    }

    bool stop_receiving (std::exception_ptr failure)
    {
        if (failure)
            host._runtime_failures->report_diagnostic (std::move (failure));
        if (pending_management && pending_management->armed)
            pending_management->armed->store (false, std::memory_order_release);
        pending_management.reset ();
        readiness.reset ();
        ready_batch.reset ();
        if (receive_permit)
            receive_permit->reset ();
        supply.close ();
        node->native_node ().transport ().mailbox ().close ();
        if (host._listener_statuses)
            host._runtime_failures->capture ([&] {
                host._listener_statuses->remove (listener_kind_t::route_mesh, node->mesh_name ());
            });
        return false;
    }

    bool publish () override
    {
        auto ready = std::move (ready_batch);
        ready_batch.reset ();
        const bool published = ready && !ready->first.empty ();
        mesh::service_mailbox_t::notify_application_ready (ready);
        return published;
    }

    bool rotate ()
    {
        auto &application_permit = *receive_permit;
        auto &native_node = node->native_node ();
        auto &transport = native_node.transport ();
        auto &mailbox = transport.mailbox ();
        const auto observe_management = [&] {
            pending_management->armed = std::make_shared<std::atomic_bool> (false);
            detail::observe_task_completion (
              pending_management->activity, [weak = native_node.weak_from_this (),
                                             armed = pending_management->armed] (const auto &) {
                  if (!armed->exchange (false, std::memory_order_acq_rel))
                      return;
                  if (const auto native = weak.lock ())
                      native->transport ().wake_activity_waiter ();
              });
        };
        const auto start_management = [&] (bool include_next_activity) {
            pending_management.emplace (pending_management_t{
              transport.activity_sequence (),
              next_receive_activity_async (node, registration->spot_state, include_next_activity),
              {},
              !include_next_activity});
            if (include_next_activity)
                observe_management ();
        };
        supply.ensure_waiter (dispatch_limits::receive_batch_messages);
        auto budget = supply.take_budget ();
        application_permit = budget
                               ? std::optional<application_job_queue_t::permit_t> (budget->take ())
                               : std::nullopt;
        auto application_permit_budget =
          budget ? std::move (*budget) : application_job_queue_t::permit_batch_t{};
        const auto next_application_receive = [&] {
            application_permit.reset ();
            if (host._stop.load (std::memory_order_acquire))
                return false;
            if (!application_permit_budget)
                return false;
            application_permit.emplace (application_permit_budget.take ());
            return static_cast<bool> (application_permit);
        };
        const bool accept_application_receive = static_cast<bool> (application_permit);
        mailbox.begin_application_receive_turn ();
        terminal_callback_guard_t receive_turn (
          [&mailbox] { mailbox.end_application_receive_turn (); });

        auto dispatch_result =
          std::move (
            node->dispatch_hosted_ready (
              [&] (const host::ready_record_t &owner, host::receive_record_t &record,
                   std::vector<zlink::message_t> parts, application_job_queue_t::permit_t permit) {
                  record.received_at = std::chrono::system_clock::now ();
                  trace_mesh_application ("callback", record, parts.size (), {},
                                          host._dispatch_options);
                  detail::spot_node_runtime_t spot_runtime (registration->spot_state);
                  const bool transfer_dispatch =
                    owner.owner_kind == host::owner_kind_t::actor
                    && (record.kind == host::record_kind_t::actor_send
                        || record.kind == host::record_kind_t::actor_request)
                    && owner.actor && spot_runtime.actor_transfer_in_progress (*owner.actor);
                  const bool framework_object_dispatch =
                    (owner.owner_kind == host::owner_kind_t::actor
                     && (record.kind == host::record_kind_t::actor_send
                         || record.kind == host::record_kind_t::actor_request))
                    || (owner.owner_kind == host::owner_kind_t::spot
                        && (record.kind == host::record_kind_t::spot_send
                            || record.kind == host::record_kind_t::spot_request
                            || record.kind == host::record_kind_t::spot_multicast
                            || record.kind == host::record_kind_t::spot_control));
                  const auto retain_mailbox_reservation = record.retain_mailbox_reservation;
                  const auto release_mailbox_reservation = record.release_mailbox_reservation;
                  const auto release_mailbox = [&] {
                      if (release_mailbox_reservation) {
                          release_mailbox_reservation ();
                      }
                  };
                  terminal_callback_guard_t release_guard (release_mailbox_reservation);
                  terminal_callback_guard_t stateful_guard ([&record] {
                      if (record.complete_stateful_dispatch)
                          record.complete_stateful_dispatch ();
                  });
                  auto run_direct = [this] (auto &&work) {
                      {
                          std::lock_guard lock (host._dispatch_gate_mutex);
                          ++host._active_direct_dispatch;
                      }
                      try {
                          work ();
                      }
                      catch (...) {
                          {
                              std::lock_guard lock (host._dispatch_gate_mutex);
                              --host._active_direct_dispatch;
                          }
                          host._dispatch_gate_changed.notify_all ();
                          throw;
                      }
                      {
                          std::lock_guard lock (host._dispatch_gate_mutex);
                          --host._active_direct_dispatch;
                      }
                      host._dispatch_gate_changed.notify_all ();
                  };
                  if (framework_object_dispatch && transfer_dispatch) {
                      bool handled = false;
                      try {
                          run_direct ([&] {
                              const auto header = decode_mesh_record_header (
                                record, parts,
                                detail::message_flow_tracer_t (host._dispatch_options)
                                  .flow_tracing (),
                                host._dispatch_options);
                              if (!header) {
                                  return;
                              }
                              handled = spot_runtime.dispatch_mesh_record (
                                owner, record, parts, header.value (), *host._services,
                                *host._serializers, {}, nullptr,
                                handler_entry_t (std::move (record.before_application_handler),
                                                 std::move (permit)));
                          });
                      }
                      catch (...) {
                          release_mailbox ();
                          throw;
                      }
                      if (handled || transfer_dispatch) {
                          release_mailbox ();
                          return;
                      }
                  }
                  if (owner.domain == host::ready_domain_t::application) {
                      mesh::service_mailbox_record_t mailbox_record;
                      mailbox_record.owner = mesh::service_mailbox_t::application_owner (owner);
                      mailbox_record.domain = mesh::service_mailbox_domain_t::application;
                      mailbox_record.application_permit.emplace (std::move (permit));
                      auto &application =
                        mailbox_record.application.emplace (host::local_application_dispatch_t{
                          owner, std::move (record), std::move (parts)});
                      mailbox_record.before_application_handler =
                        std::move (application.record.before_application_handler);
                      stateful_guard.dismiss ();
                      terminal_callback_guard_t queued_stateful_guard ([&mailbox_record] {
                          if (mailbox_record.application
                              && mailbox_record.application->record.complete_stateful_dispatch)
                              mailbox_record.application->record.complete_stateful_dispatch ();
                      });
                      const auto accepted =
                        node->native_node ().transport ().mailbox ().try_enqueue (
                          std::move (mailbox_record));
                      if (accepted && host._application_jobs)
                          host._application_jobs->publish_pressure ();
                      if (!accepted) {
                          reject_application_request (
                            application.record.kind, application.record.reply_token,
                            std::move (application.parts), framework_error_kind_t::shutting_down,
                            "MeshNode application mailbox is closed");
                          return;
                      }
                      if (retain_mailbox_reservation)
                          retain_mailbox_reservation ();
                      queued_stateful_guard.dismiss ();
                      release_guard.dismiss ();
                      return;
                  }
                  run_direct ([&] {
                      auto decoded_header = decode_mesh_record_header (
                        record, parts,
                        detail::message_flow_tracer_t (host._dispatch_options).flow_tracing (),
                        host._dispatch_options);
                      if (!decoded_header)
                          return;
                      std::function<void ()> direct_terminal;
                      if (record.kind == host::record_kind_t::node_send) {
                          // Native receives already own their work; this transfers only
                          // the existing terminal callbacks, without an application job.
                          auto terminal = std::make_shared<application_dispatch_terminal_owner_t> (
                            nullptr, std::move (record.complete_stateful_dispatch),
                            release_mailbox_reservation, handler_entry_t{});
                          stateful_guard.dismiss ();
                          release_guard.dismiss ();
                          if (retain_mailbox_reservation)
                              retain_mailbox_reservation ();
                          direct_terminal = [terminal] { terminal->settle (); };
                      }
                      const auto handled = spot_runtime.dispatch_mesh_record (
                        owner, record, parts, decoded_header.value (), *host._services,
                        *host._serializers, direct_terminal);
                      if (handled || !decoded_header.value ()) {
                          return;
                      }
                      detail::mesh_record_dispatcher_t dispatcher (
                        *host._services, *host._serializers, registration->handlers, *host._filters,
                        host._dispatch_options, {}, registration);
                      auto pending = dispatcher.dispatch (record, std::move (parts),
                                                          std::move (*decoded_header.value ()), {},
                                                          host._application_dispatch.get ());
                  });
              },
              accept_application_receive, next_application_receive, readiness))
            .result ();
        ready_batch = mailbox.take_application_receive_turn ();
        receive_turn.dismiss ();
        application_permit.reset ();
        application_permit_budget.release_without_handler ();
        readiness.reset ();
        if (!dispatch_result)
            return stop_receiving (dispatch_result.exception ());
        const auto count = dispatch_result.value ();
        if (count != 0 && pending_management) {
            if (pending_management->armed)
                pending_management->armed->store (false, std::memory_order_release);
            pending_management->stale = true;
            if (pending_management->activity.await_ready ()) {
                (void) detail::task_result_access_t::read (pending_management->activity).value ();
                pending_management.reset ();
            }
        }
        if (!pending_management)
            start_management (count == 0);
        bool local_pending = count != 0;
        std::optional<std::chrono::steady_clock::time_point> next_activity;
        if (count == 0) {
            if (!pending_management->armed)
                observe_management ();
            if (!pending_management->activity.await_ready ()) {
                pending_management->armed->store (true, std::memory_order_release);
            }
            if (pending_management->activity.await_ready ()) {
                pending_management->armed->store (false, std::memory_order_release);
                const auto activity =
                  detail::task_result_access_t::read (pending_management->activity).value ();
                const bool stale =
                  pending_management->stale
                  || pending_management->activity_sequence != transport.activity_sequence ();
                pending_management.reset ();
                // A wake may already have been consumed while management was in flight.
                if (stale)
                    return true;
                local_pending = activity.first && accept_application_receive;
                next_activity = activity.second;
            }
        }
        // A pump may consume the wake for supply delivered after this turn's
        // take. Recheck its owner state before waiting for the next rotation.
        if (!local_pending && !ready_batch && !host._stop.load (std::memory_order_acquire)
            && !supply.has_supply ()) {
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
            if (mesh::receive_management_test_probe)
                mesh::receive_management_test_probe->waiting (next_activity);
#endif
            readiness = native_node.wait_for_hosted_dispatch_activity (
              std::chrono::milliseconds (-1), accept_application_receive, next_activity);
            if (!readiness) {
                if (auto failure = transport.take_receive_poll_failure ())
                    return stop_receiving (std::move (failure));
            }
        }
        return true;
    }

    struct pending_management_t
    {
        std::uint64_t activity_sequence;
        task_t<receive_activity_t> activity;
        std::shared_ptr<std::atomic_bool> armed;
        bool stale = false;
    };
    mesh_node_host_service_t &host;
    const std::shared_ptr<detail::mesh_node_runtime_t> node;
    const std::shared_ptr<detail::mesh_node_builder_state_t> registration;
    const std::shared_ptr<std::optional<application_job_queue_t::permit_t>> receive_permit;
    std::optional<zlink::poll_event_flag_t> readiness;
    mesh::service_mailbox_t::application_ready_batch_t ready_batch;
    application_supply_slot_t supply;
    std::optional<pending_management_t> pending_management;
};

std::shared_ptr<offload_executor_t::role_t> mesh_node_host_service_t::make_node_receive_role (
  const std::shared_ptr<detail::mesh_node_runtime_t> &node,
  const std::shared_ptr<detail::mesh_node_builder_state_t> &registration,
  const std::shared_ptr<std::optional<application_job_queue_t::permit_t>> &receive_permit)
{
    return std::make_shared<node_receive_role_t> (*this, node, registration, receive_permit);
}

} // namespace zlink::framework::runtime
