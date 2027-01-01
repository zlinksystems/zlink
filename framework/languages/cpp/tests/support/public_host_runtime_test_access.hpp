/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "raw_stateful_dispatch_test_access.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::runtime::host
{
struct public_host_runtime_test_access_t
{
    static auto staged_restore (public_host_runtime_t &host)
    {
        return host._relocation_session_terminal_lane
          .run_task ([&host] {
              using stage_t = std::pair<protocol::relocation_prepare_t,
                                        std::shared_ptr<task_completion_source_t<void>>>;
              for (const auto &[key, attempt] : host._relocation_target_attempts)
                  if (!attempt.targets.empty ())
                      return stage_t{attempt.prepare, attempt.terminal};
              return stage_t{};
          })
          .result ()
          .value ();
    }

    static user_spot_materializer_t exchange_materializer (public_host_runtime_t &host,
                                                           user_spot_materializer_t next)
    {
        user_spot_materializer_t prior;
        host._lifecycle_configuration_lane
          .run_task (
            [&] { prior = std::exchange (host._user_spot_materializer, std::move (next)); })
          .result ()
          .value ();
        return prior;
    }

    static state_lane_t &actor_lookup_lane (public_host_runtime_t &host)
    {
        return host._spot_actor_index_lane;
    }

    static void observe_store_ready (public_host_runtime_t &host,
                                     serial_execution_queue_t::ready_confirmation_t confirm)
    {
        host._location_execution_clock = [] { return std::chrono::steady_clock::now (); };
        host._store_ready_observer = [confirm = std::move (confirm)] (stateful::object_ref_t)
          -> task_t<serial_execution_queue_t::ready_confirmation_t> { co_return confirm; };
    }

    static void cancel_target_prepare (public_host_runtime_t &host, protocol::relocation_id_t id)
    {
        auto stop = host._relocation_session_terminal_lane.run_sync ([&] {
            return host._relocation_target_attempts.at ({id.high, id.low, 1}).pending->cancellation;
        });
        stop->request_stop ();
    }

    static bool waiting_for_cutover_warning (public_host_runtime_t &host,
                                             protocol::relocation_id_t id)
    {
        return host._relocation_session_terminal_lane.run_sync ([&] {
            const auto &attempt = host._relocation_target_attempts.at ({id.high, id.low, 1});
            return attempt.waiters == 0 && attempt.next_finalize_at == attempt.warning_at;
        });
    }

    static void advance_target_generation (public_host_runtime_t &host,
                                           protocol::relocation_id_t id)
    {
        host._relocation_session_terminal_lane.run_sync ([&] {
            auto &attempt = host._relocation_target_attempts.at ({id.high, id.low, 1});
            ++attempt.targets.front ().object_generation;
        });
    }

    static void discard_target (public_host_runtime_t &host,
                                std::shared_ptr<stateful::authority_relocation_port_t> authority,
                                const protocol::relocation_prepare_t &prepare,
                                const stateful::object_ref_t &source,
                                const stateful::object_ref_t &target)
    {
        host._relocation_authority = std::move (authority);
        public_host_runtime_t::relocation_target_attempt_t attempt;
        attempt.prepare = prepare;
        std::string version;
        if (!host._relocation_authority->record_target_prepared (source, prepare, &version)
               .result ()
               .value ())
            throw std::logic_error ("Target preparation was rejected");
        attempt.sources = {source};
        attempt.targets = {target};
        attempt.terminal = std::make_shared<task_completion_source_t<void>> ();
        attempt.prepared_actor = std::make_shared<public_host_runtime_t::prepared_actor_t> (
          public_host_runtime_t::prepared_actor_t{host.relocation_target_fence (attempt), version});
        host._relocation_target_attempts.emplace (
          public_host_runtime_t::relocation_attempt_key_t{
            prepare.relocation.high, prepare.relocation.low, prepare.target_attempt_generation},
          std::move (attempt));
        host.seal_relocation_targets ().result ().value ();
    }

    static void hold_spot_admission (public_host_runtime_t &host,
                                     std::shared_ptr<task_completion_source_t<void>> prepared,
                                     std::shared_ptr<task_completion_source_t<void>> release)
    {
        host._lifecycle_configuration_lane.run_sync ([&] {
            auto &target = host._native_spot_target;
            target = [prepare = target, prepared, release] (auto key, auto route) mutable
              -> task_t<std::shared_ptr<runtime::serial_application_target_t>> {
                auto result = co_await prepare (std::move (key), std::move (route));
                (void) prepared->complete (result_t<void>::success ());
                co_await release->task ();
                co_return result;
            };
        });
    }

    static auto count_spot_fence_lookups (public_host_runtime_t &host)
    {
        auto count = std::make_shared<std::atomic_uint> (0);
        host._lifecycle_configuration_lane.run_sync ([&] {
            auto &resolver = host._spot_route_fence_resolver;
            resolver = [resolve = resolver, count] (auto node, auto id, auto generation) {
                ++*count;
                return resolve (std::move (node), std::move (id), generation);
            };
        });
        return count;
    }

    using target_outcome_t = public_host_runtime_t::relocation_target_settlement_t;
    static target_outcome_t
    observe_target (public_host_runtime_t &host,
                    std::shared_ptr<stateful::authority_relocation_port_t> authority,
                    const stateful::relocation_authority_fence_t &fence)
    {
        host._relocation_authority = std::move (authority);
        return host.observe_relocation_target (fence);
    }

    static bool holds_publication (public_host_runtime_t &host)
    {
        return host.has_finishing_relocation_target ().result ().value ();
    }

    static task_t<bool>
    finalize_session_routes (public_host_runtime_t &host,
                             const std::vector<stateful::frozen_object_state_t> &frozen,
                             const std::vector<stateful::object_ref_t> &targets,
                             const stateful::relocation_restore_identity_t &identity,
                             const std::vector<protocol::session_relocation_route_t> &routes)
    {
        const public_host_runtime_t::relocation_attempt_key_t key{31, 37, 1};
        host._relocation_session_terminal_lane.run_sync ([&] {
            auto &attempt = host._relocation_target_attempts[key];
            attempt.prepare.relocation = {31, 37};
            attempt.prepare.target_attempt_generation = 1;
            attempt.prepare.coordinator = {"source-owner", 1, {'s'}, 1, "v1"};
            attempt.prepare.target = {{'t'}, 1, "target-owner", 9};
            for (const auto &object : frozen)
                attempt.sources.push_back (object.owner);
            attempt.targets = targets;
            attempt.restore_identity = identity;
            attempt.phase = public_host_runtime_t::relocation_target_phase_t::cutover_received;
            attempt.next_finalize_at = std::chrono::steady_clock::now ();
            attempt.terminal = std::make_shared<task_completion_source_t<void>> ();
            attempt.replies = std::make_shared<std::vector<store_put_t>> ();
            for (const auto &route : routes)
                attempt.session_routes.push_back ({route});
        });
        return host.try_finalize_relocation_target (key);
    }

    // Application claims and Stateful dispatch.

    static stateful::raw_stateful_dispatch_t &stateful_dispatch (public_host_runtime_t &host)
    {
        return *host._stateful_dispatch;
    }

    static std::array<std::size_t, 3> accepted_records (public_host_runtime_t &host,
                                                        std::optional<std::string_view> actor = {})
    {
        return stateful::raw_stateful_dispatch_test_access_t::accepted_records (
          *host._stateful_dispatch, actor);
    }

    static task_t<std::size_t>
    dispatch_claim (public_host_runtime_t &host,
                    std::shared_ptr<mesh::service_mailbox_claim_t> claim,
                    mesh::service_mailbox_t::application_dispatch_t dispatch)
    {
        return host.dispatch_application_claim (std::move (claim), std::move (dispatch));
    }

    static task_t<std::size_t> dispatch_claim (public_host_runtime_t &host,
                                               std::shared_ptr<mesh::service_mailbox_claim_t> claim)
    {
        return host.dispatch_application_claim (
          std::move (claim), [] (const auto &, const auto &record, auto, auto permit) {
              handler_entry_t terminal (record.before_application_handler, std::move (permit));
          });
    }

    static std::weak_ptr<mesh::service_mailbox_claim_t>
    claim_of (const mailbox_callback_t &callback)
    {
        const auto *settlement = std::get_if<mesh::service_mailbox_settlement_t> (&callback._value);
        return settlement ? settlement->_claim : std::weak_ptr<mesh::service_mailbox_claim_t>{};
    }

    // Shows `observe` the payload of every actorJoin this host receives, then handles it as before.
    static void observe_actor_join_requests (
      public_host_runtime_t &host,
      std::function<void (const std::optional<protocol::application_payload_t> &)> observe)
    {
        host._lifecycle_configuration_lane.run_sync ([&] {
            host._actor_join_target =
              [target = std::move (host._actor_join_target),
               observe = std::move (observe)] (const auto &request, auto payload, auto complete) {
                  observe (payload);
                  target (request, std::move (payload), std::move (complete));
              };
        });
    }

    static task_t<bool> dispatch_owner (public_host_runtime_t &host,
                                        stateful::object_ref_t owner,
                                        mesh::service_mailbox_t::application_dispatch_t dispatch)
    {
        return host.dispatch_stateful_owner (owner, dispatch);
    }

    // A retained source makes the call return on its first line, before any record path.
    static task_t<bool>
    dispatch_retained_native_spot (public_host_runtime_t &host,
                                   const stateful::object_ref_t &object,
                                   const mesh::service_mailbox_t::application_dispatch_t &dispatch)
    {
        return host.dispatch_native_spot (object, {}, {}, nullptr,
                                          stateful::retained_relocation_source_t{}, dispatch);
    }

    static task_t<bool> dispatch_bound_session_send (public_host_runtime_t &host,
                                                     mesh::service_mailbox_record_t &record)
    {
        return host.dispatch_bound_session_send (record);
    }

    static std::shared_ptr<void> reserve_owned_infrastructure_task (public_host_runtime_t &host)
    {
        return host.reserve_owned_infrastructure_task ();
    }

    static void observe_owned_infrastructure_task (public_host_runtime_t &host, task_t<void> task)
    {
        host.observe_owned_infrastructure_task (std::move (task));
    }

    static void drain_owned_infrastructure_tasks (public_host_runtime_t &host)
    {
        host.drain_owned_infrastructure_tasks ();
    }

    static std::size_t owned_infrastructure_tasks (public_host_runtime_t &host)
    {
        const std::lock_guard lock (host._owned_infrastructure_mutex);
        return host._owned_infrastructure_task_count;
    }

    static void wait_for_infrastructure_closing (public_host_runtime_t &host)
    {
        std::unique_lock lock (host._owned_infrastructure_mutex);
        host._owned_infrastructure_changed.wait (
          lock, [&host] { return host._owned_infrastructure_closing; });
    }

    static void admit_local (public_host_runtime_t &host,
                             local_application_dispatch_t dispatch,
                             std::shared_ptr<task_completion_source_t<void>> admitted = {})
    {
        host.admit_local_application (std::move (dispatch), {}, std::move (admitted));
    }

    static void close_completion_lane (public_host_runtime_t &host)
    {
        host._local_dispatch_completion_lane.close ();
    }

    static task_t<void>
    forward_multicast (public_host_runtime_t &host,
                       task_t<std::vector<stateful::multicast_target_t>> targets,
                       runtime::application_job_queue_t::permit_t permit)
    {
        return host.enqueue_local_multicast (std::move (targets), "c", "topic", {}, {},
                                             host.status ().routing_id (), {}, std::move (permit));
    }

    // Actor index and Actor requests.

    static task_t<stateful::stateful_error_t>
    advance_authority (public_host_runtime_t &host,
                       stateful::object_ref_t committed,
                       std::optional<authority_snapshot_t> ready = std::nullopt)
    {
        return host.advance_local_actor_authority (std::move (committed), std::move (ready));
    }

    static task_t<void> publish_reserved (public_host_runtime_t &host,
                                          stateful::object_ref_t created,
                                          stateful::object_ref_t next)
    {
        host._spot_actor_index_lane.run_sync (
          [&] { host._actors.insert_or_assign (next.key, std::make_pair ("player", next)); });
        return host.publish_reserved_actor_async ("player", created, std::nullopt, true);
    }

    static stateful::object_ref_t published_actor (public_host_runtime_t &host,
                                                   const std::string &id)
    {
        return host._spot_actor_index_lane.run_sync ([&] { return host._actors.at (id).second; });
    }

    static void erase_actor_reference (public_host_runtime_t &host, const std::string &id)
    {
        host._spot_actor_index_lane.run ([&] { host._actors.erase (id); }).get ();
    }

    static void count_actor_create_requests (public_host_runtime_t &host,
                                             std::shared_ptr<std::atomic<unsigned>> calls)
    {
        host._lifecycle_configuration_lane
          .run_task ([&] {
              host._actor_create_target =
                [target = std::move (host._actor_create_target), calls = std::move (calls)] (
                  const protocol::actor_create_header_t &request, std::vector<std::uint8_t> payload,
                  actor_create_operation_target_completion_t done) {
                    ++*calls;
                    target (request, std::move (payload), std::move (done));
                };
          })
          .result ()
          .value ();
    }

    static void register_local_actor_request (
      public_host_runtime_t &host,
      pending_operation_t &operation,
      const mesh::raw_mesh_node_owner_t::local_operation_reservation_t &reservation)
    {
        (void) host.register_local_completion (
          operation, reservation, std::chrono::steady_clock::now () + std::chrono::seconds (5), {},
          {}, mesh_request_surface_t::actor);
    }

    static void complete (public_host_runtime_t &host,
                          const pending_operation_t &operation,
                          foundation::operation_terminal_t terminal,
                          foundation::completion_payload_t payload)
    {
        auto record = host.decode_operation_record (operation.id, operation_kind_t::none, terminal,
                                                    payload.reply_status ());
        operation.completion->complete (
          record ? result_t<operation_completion_t>::success ({record.value (), {}})
                 : zlink::framework::detail::result_access_t::failure<operation_completion_t> (
                     record.exception ()));
    }

    static void receive (public_host_runtime_t &host,
                         const pending_operation_t &operation,
                         foundation::operation_terminal_t terminal,
                         foundation::completion_payload_t payload,
                         bool claimed)
    {
        operation.receive (host.decode_operation_completion (operation, operation_kind_t::none,
                                                             terminal, std::move (payload)),
                           claimed);
    }

    static bool complete_join (public_host_runtime_t &host,
                               pending_operation_t operation,
                               const std::vector<zlink::message_t> &parts)
    {
        return host.complete_local_actor_join (
          std::move (operation), "count-actor", {},
          result_t<actor_join_operation_result_t>::failure (framework_error_kind_t::unavailable,
                                                            "counted join failure"),
          parts);
    }

    // Instance Spot activation.

    static task_t<void> activate (public_host_runtime_t &host,
                                  protocol::instance_activation_message_t command,
                                  std::function<void (instance_spot_activation_result_t)> done,
                                  std::optional<mesh::service_mailbox_record_t> input = {})
    {
        return host.dispatch_instance_spot_activation (std::move (command), {}, std::move (done),
                                                       std::move (input));
    }

    static task_t<void>
    activate_claimed (public_host_runtime_t &host,
                      protocol::instance_activation_message_t command,
                      mesh::service_mailbox_t::claim_handle_t slot,
                      std::function<void (instance_spot_activation_result_t)> done)
    {
        return activate (host, std::move (command), std::move (done),
                         host._transport->mailbox ().take (slot).value ());
    }

    // The last operation that waits for the creation of this Spot. Null without one.
    static const void *latest_activation (public_host_runtime_t &host, const std::string &spot_id)
    {
        return host._lifecycle_configuration_lane
          .run ([&] () -> const void * {
              const auto found = host._instance_spot_activation_admissions.find (spot_id);
              return found == host._instance_spot_activation_admissions.end ()
                       ? nullptr
                       : found->second.get ();
          })
          .get ();
    }

    static void add_expired_activation_received_keys (public_host_runtime_t &host,
                                                      const std::string &spot_id,
                                                      std::size_t count)
    {
        host._lifecycle_configuration_lane.run_sync ([&] {
            const auto found = host._instance_spot_activation_admissions.find (spot_id);
            if (found == host._instance_spot_activation_admissions.end ()
                || !found->second->received)
                return;
            for (std::size_t index = 0; index < count; ++index)
                found->second->received->insert_or_assign (
                  "expired-test-" + std::to_string (index),
                  std::weak_ptr<public_host_runtime_t::instance_activation_operation_t>{});
        });
    }

    static std::array<std::size_t, 3> activation_received_state (public_host_runtime_t &host,
                                                                 const std::string &spot_id)
    {
        return host._lifecycle_configuration_lane
          .run ([&] {
              const auto found = host._instance_spot_activation_admissions.find (spot_id);
              if (found == host._instance_spot_activation_admissions.end ())
                  return std::array<std::size_t, 3>{};
              const auto &tail = found->second;
              const auto creator = tail->creator.lock ();
              return std::array<std::size_t, 3>{
                tail->received ? tail->received->size () : 0, creator ? 1u : 0u,
                creator && creator->admission.task ().await_ready () ? 1u : 0u};
          })
          .get ();
    }

    static task_t<stateful::stateful_error_t>
    dispatch_ready_instance_spot (public_host_runtime_t &host,
                                  const protocol::instance_activation_message_t &command,
                                  const mesh::service_mailbox_t::claim_handle_t &slot,
                                  std::shared_ptr<const mesh::service_mailbox_reply_target_t> reply)
    {
        return host.dispatch_ready_instance_spot (
          command, host._transport->mailbox ().take (slot).value (), std::move (reply));
    }

    static bool expire_activation (public_host_runtime_t &host, const std::string &spot_id)
    {
        const auto operation =
          host._lifecycle_configuration_lane
            .run ([&] { return host._instance_spot_activation_admissions.at (spot_id); })
            .get ();
        return operation->admission.complete (
          result_t<public_host_runtime_t::instance_activation_admission_t>::failure (
            framework_error_kind_t::deadline_exceeded, "Activation admission expired"));
    }

    // Relocation source and target.

    static auto cut (public_host_runtime_t &host, std::vector<stateful::object_ref_t> owners)
    {
        return host.cut_relocation_source (
          std::move (owners), std::make_shared<stateful::relocation_seal_binding_t> ());
    }

    static task_t<void> ingest_cut (public_host_runtime_t &host,
                                    stateful::object_ref_t owner,
                                    mesh::service_mailbox_record_t original)
    {
        return host.ingest_cut_original (std::move (owner), std::move (original));
    }

    static void stage_relay (public_host_runtime_t &host,
                             const protocol::relocation_prepare_t &prepare,
                             const stateful::object_ref_t &source,
                             const stateful::object_ref_t &target,
                             stateful::relocation_restore_identity_t verified_restore = {})
    {
        public_host_runtime_t::relocation_target_attempt_t attempt;
        attempt.prepare = prepare;
        if (!verified_restore.reference.empty ())
            attempt.phase = public_host_runtime_t::relocation_target_phase_t::cutover_received;
        attempt.restore_identity = std::move (verified_restore);
        attempt.sources = {source};
        attempt.targets = {target};
        host._relocation_target_attempts[{1, 2, 1}] = std::move (attempt);
    }

    static bool try_post_terminal_turn (public_host_runtime_t &host, std::function<void ()> work)
    {
        return host._relocation_session_terminal_lane.try_post (std::move (work));
    }

    // Defined in actor_maintenance_join_host_access.cpp.

    static std::pair<std::shared_ptr<task_completion_source_t<void>>,
                     std::shared_ptr<task_completion_source_t<void>>>
    track_previous_target (public_host_runtime_t &host,
                           const stateful::object_ref_t &object,
                           bool pending_request);

    static void observe_finishing_relocation_target_wait (public_host_runtime_t &host,
                                                          std::function<void ()> on_waiting);

    enum class authority_interleaving_t
    {
        unchanged,
        superseded,
        erased,
        duplicate
    };

    static std::future<std::optional<stateful::object_ref_t>>
    probe_actor_index (public_host_runtime_t &host,
                       stateful::object_ref_t replacement,
                       authority_interleaving_t change);

    static std::promise<void> hold_objects (public_host_runtime_t &host);

    static std::promise<void> hold_actor_index (public_host_runtime_t &host);

    static std::string entry_id (public_host_runtime_t &host);

    static std::promise<void> hold_dispatch (public_host_runtime_t &host);

    static void lifecycle_turn (public_host_runtime_t &host, std::function<void ()> work);

    static void
    observe_remote_join (public_host_runtime_t &host,
                         std::string actor_id,
                         bool entry,
                         std::function<void ()> dispatched,
                         std::function<void (const actor_join_operation_result_t &)> replied,
                         std::function<void ()> prepared,
                         std::function<void ()> restoring,
                         std::function<void ()> recovery_observed = {});

    enum class join_prepare_stage_t
    {
        received,
        accepted
    };
    static void observe_actor_join_prepare (
      public_host_runtime_t &host,
      std::string actor_id,
      join_prepare_stage_t stage,
      std::function<task_t<void> (std::chrono::steady_clock::time_point)> pause,
      std::shared_ptr<task_completion_source_t<std::optional<result_t<void>>>> verdict = {});

    static task_t<void>
    expire_actor_join_source_deadline_during_assembly (public_host_runtime_t &host,
                                                       std::string actor_id);

    static task_t<zlink::submit_result_t> join (actor_handle_t &actor,
                                                const zlink::routing_id_t &rid,
                                                const std::string &spot,
                                                std::uint64_t generation,
                                                pending_operation_t &operation,
                                                std::chrono::milliseconds timeout);

    static task_t<bool> restore_member (public_host_runtime_t &host,
                                        stateful::frozen_object_state_t source,
                                        stateful::object_ref_t target,
                                        stateful::relocation_restore_identity_t identity,
                                        stateful::actor_relocation_spot_t spot)
    {
        auto pending = std::make_shared<public_host_runtime_t::pending_relocation_assembly_t> (
          public_host_runtime_t::pending_relocation_assembly_t{
            .assembly = stateful::relocation_state_assembly_t{{}, 0, {}, {}, {}}});
        auto staging = std::make_shared<public_host_runtime_t::relocation_assembly_staging_t> ();
        staging->sources.push_back (source.owner);
        staging->targets.push_back (target);
        staging->wire_objects.push_back ({protocol::relocation_object_kind_t::actor,
                                          source.stable_type, target.key, target.object_generation,
                                          source.owner.authority_owner_generation});
        staging->frozen.push_back (std::move (source));
        staging->restore_identity = std::move (identity);
        if (!co_await host.restore_relocation_assembly (pending, staging, spot))
            co_return false;
        co_await host.publish_reserved_actor_async (staging->wire_objects.front ().stable_type,
                                                    target, std::nullopt, false);
        co_return true;
    }

    static task_t<bool> restore_accepted_spot (public_host_runtime_t &host,
                                               std::shared_ptr<location_repository_t> store,
                                               const protocol::request_source_fence_t &source,
                                               std::shared_ptr<std::atomic<int>> materialized);

    // Reproduce a superseded assembly at the activation boundary without timing races.
    static task_t<bool> activate_stale_actor_attempt (public_host_runtime_t &host,
                                                      bool replaced,
                                                      bool activation_started,
                                                      const stateful::object_ref_t &target,
                                                      std::string stable_type);

    // Defined in m6b_host_access.cpp. These drive the relocation terminal lane directly so a
    // test can build the state between two management passes without waiting for time to pass.

    static std::pair<bool, std::optional<protocol::session_relocation_sealed_t>>
    admit_seal (public_host_runtime_t &host, const protocol::session_relocation_seal_t &seal);
    static void expire_seal_results (public_host_runtime_t &host);

    static void set_dispatch (public_host_runtime_t &host, dispatch_options_t options);
    static bool post_terminal_turn (public_host_runtime_t &host, std::function<void ()> work);
    static bool on_terminal_lane (public_host_runtime_t &host);
    static std::size_t session_journal_terminal_count (public_host_runtime_t &host)
    {
        return host._relocation_session_terminal_lane
          .run ([&] { return host._session_journal_terminals.size (); })
          .get ();
    }
    static void seed_session_journal_terminal (public_host_runtime_t &host,
                                               protocol::session_relocation_seal_t seal,
                                               session_relocation_seal_result_t result)
    {
        const public_host_runtime_t::session_relocation_key_t key{
          seal.relocation.high, seal.relocation.low, seal.actor.actor_id};
        host._relocation_session_terminal_lane
          .run ([&] {
              host._session_journal_terminals.insert_or_assign (
                key, std::pair{std::move (seal), std::move (result)});
          })
          .get ();
    }
    static void enqueue_lifetime_probe (public_host_runtime_t &host);

    static bool restore_saved (public_host_runtime_t &host,
                               const protocol::relocation_prepare_t &prepare,
                               std::vector<stateful::frozen_object_state_t> frozen,
                               std::vector<stateful::object_ref_t> targets,
                               const stateful::relocation_restore_identity_t &identity,
                               location_store_t &store);

    static bool complete_saved (public_host_runtime_t &host,
                                const stateful::object_ref_t &owner,
                                const protocol::application_payload_t &reply);

    static bool
    register_relocation_completion (public_host_runtime_t &host,
                                    relocation_completion::row_t identity,
                                    const protocol::request_source_fence_t &source,
                                    protocol::reply_relay_t relay,
                                    const std::optional<protocol::application_payload_t> &reply,
                                    std::function<bool ()> binding_turn = {});

    static bool dispatch_saved (public_host_runtime_t &host,
                                stateful::stateful_delivery_t delivery,
                                const mesh::service_mailbox_t::application_dispatch_t &dispatch);

    using key_t = public_host_runtime_t::relocation_attempt_key_t;

    // The Store step that ends a committed target attempt.
    static result_t<bool>
    finish_relocation_target (public_host_runtime_t &host,
                              stateful::object_ref_t target,
                              ::zlink::framework::location_owner_token_t target_owner = {})
    {
        public_host_runtime_t::relocation_target_attempt_t attempt;
        attempt.prepare.target.target_owner_id = std::move (target_owner.owner_id);
        attempt.prepare.target.target_owner_lease_generation =
          static_cast<std::uint64_t> (target_owner.lease_generation);
        attempt.sources.push_back (target);
        attempt.targets.push_back (std::move (target));
        return host.finish_relocation_target (key_t{}, attempt, true).result ();
    }

    static void insert_unscheduled_target_attempt (public_host_runtime_t &host, const key_t &key);

    static void publish_relocation_bound (public_host_runtime_t &host);

    static void schedule_finalize (public_host_runtime_t &host,
                                   const key_t &key,
                                   std::chrono::steady_clock::time_point at);

    static bool relocation_due (const public_host_runtime_t &host,
                                std::chrono::steady_clock::time_point now);

    // User Spot creation in-flight attempt tracking helpers.
    using user_spot_create_waiters_t = public_host_runtime_t::user_spot_create_waiters_t;
    static bool register_or_join_user_spot_create_attempt (
      public_host_runtime_t &host,
      const std::string &operation_key,
      std::uint64_t deadline_unix_ms,
      std::shared_ptr<const mesh::service_mailbox_reply_target_t> reply_source,
      std::uint64_t correlation,
      std::uint64_t &attempt_id)
    {
        return host._user_spot_terminal_lane
          .run ([&] {
              return host.register_or_join_user_spot_create_attempt_on_lane (
                operation_key, deadline_unix_ms, std::move (reply_source), correlation, attempt_id);
          })
          .get ();
    }

    static void erase_user_spot_create_attempt (
      public_host_runtime_t &host,
      const std::string &operation_key,
      std::uint64_t attempt_id,
      public_host_runtime_t::user_spot_create_waiters_t *waiting = nullptr)
    {
        host.erase_user_spot_create_attempt (operation_key, attempt_id, waiting);
    }

    static std::optional<std::size_t> user_spot_create_waiter_count (public_host_runtime_t &host,
                                                                     const std::string &op_key)
    {
        return host._user_spot_terminal_lane
          .run ([&] () -> std::optional<std::size_t> {
              const auto found = host._user_spot_terminals.find (op_key);
              if (found == host._user_spot_terminals.end ()
                  || found->second.kind != protocol::service_command_t::kUserSpotCreate)
                  return std::nullopt;
              return found->second.waiting.size ();
          })
          .get ();
    }
};
} // namespace zlink::framework::runtime::host
