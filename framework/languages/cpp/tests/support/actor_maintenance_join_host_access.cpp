/* SPDX-License-Identifier: Elastic-2.0 */

#include "actor_maintenance_join_host_access.hpp"
#include "stateful_object_lane_test_access.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/stateful/raw_stateful_dispatch.hpp"
#include <gtest/gtest.h>
#include <utility>

namespace zlink::framework::runtime::stateful
{
struct raw_stateful_dispatch_test_access_t
{
    static std::array<std::size_t, 3> spot_records (raw_stateful_dispatch_t &raw);
};

std::array<std::size_t, 3>
raw_stateful_dispatch_test_access_t::spot_records (raw_stateful_dispatch_t &raw)
{
    std::lock_guard lock (raw._mutex);
    std::array<std::size_t, 3> counts{};
    for (const auto &[key, pending] : raw._pending) {
        if (key.kind == object_kind_t::actor)
            continue;
        ++counts[0]; // A committed pending entry has an accepted frozen body.
        ++counts[1]; // The same entry stores its frozen summary.
    }
    for (const auto &[key, next] : raw._next_sequence)
        if (key.first != object_kind_t::actor)
            counts[2] += next - 1;
    return counts;
}
} // namespace zlink::framework::runtime::stateful

namespace zlink::framework::runtime::host
{
std::pair<std::shared_ptr<task_completion_source_t<void>>,
          std::shared_ptr<task_completion_source_t<void>>>
public_host_runtime_test_access_t::track_previous_target (public_host_runtime_t &host,
                                                          const stateful::object_ref_t &object,
                                                          bool pending_request)
{
    return host._relocation_session_terminal_lane.run_sync ([&] {
        auto &attempt = host._relocation_target_attempts[{31, 7, 1}];
        attempt.targets = {object};
        std::shared_ptr<task_completion_source_t<void>> delivery;
        if (pending_request) {
            delivery = std::make_shared<task_completion_source_t<void>> ();
            attempt.captured_requests.push_back ({object.kind, object.key, delivery});
        }
        attempt.authority_committed_at = std::chrono::steady_clock::now ();
        attempt.terminal = std::make_shared<task_completion_source_t<void>> ();
        return std::pair{attempt.terminal, delivery};
    });
}

task_t<stateful::stateful_error_t>
public_host_runtime_test_access_t::advance_authority (public_host_runtime_t &host,
                                                      stateful::object_ref_t committed)
{
    return host.advance_local_actor_authority (std::move (committed));
}

std::future<std::optional<stateful::object_ref_t>>
public_host_runtime_test_access_t::probe_actor_index (public_host_runtime_t &host,
                                                      stateful::object_ref_t replacement,
                                                      authority_interleaving_t change)
{
    return host._spot_actor_index_lane.run (
      [&host, replacement, change] () -> std::optional<stateful::object_ref_t> {
          if (change == authority_interleaving_t::erased) {
              host._actors.erase (replacement.key);
              return std::nullopt;
          }
          const auto found = host._actors.find (replacement.key);
          if (found == host._actors.end ())
              return std::nullopt;
          if (change != authority_interleaving_t::unchanged)
              found->second.second = replacement;
          return found->second.second;
      });
}

std::promise<void> public_host_runtime_test_access_t::hold_objects (public_host_runtime_t &host)
{
    return stateful::stateful_object_runtime_test_access_t::hold_lane (host._objects);
}

std::promise<void> public_host_runtime_test_access_t::hold_actor_index (public_host_runtime_t &host)
{
    return stateful::stateful_object_runtime_test_access_t::hold_lane (host._spot_actor_index_lane);
}

bool public_host_runtime_test_access_t::actor_index_waits (public_host_runtime_t &host)
{
    return state_lane_test_access_t::pending_work (host._spot_actor_index_lane);
}

std::string public_host_runtime_test_access_t::entry_id (public_host_runtime_t &host)
{
    return host._entry_spot_id;
}

std::promise<void> public_host_runtime_test_access_t::hold_dispatch (public_host_runtime_t &host)
{
    return stateful::stateful_object_runtime_test_access_t::hold_lane (
      host._local_dispatch_completion_lane);
}

void public_host_runtime_test_access_t::lifecycle_turn (public_host_runtime_t &host,
                                                        std::function<void ()> work)
{
    host._lifecycle_configuration_lane.run (std::move (work)).get ();
}

void public_host_runtime_test_access_t::observe_remote_join (
  public_host_runtime_t &host,
  std::string actor_id,
  bool entry,
  std::function<void ()> dispatched,
  std::function<void (const actor_join_operation_result_t &)> replied,
  std::function<void ()> prepared,
  std::function<void ()> restoring,
  std::function<void ()> recovery_observed)
{
    lifecycle_turn (host, [&] {
        host._actor_join_target = [target = std::move (host._actor_join_target), actor_id, entry,
                                   dispatched = std::move (dispatched),
                                   replied = std::move (replied)] (const auto &request,
                                                                   auto payload, auto complete) {
            if (request.entry != entry || request.actor.actor_id != actor_id) {
                target (request, std::move (payload), std::move (complete));
                return;
            }
            target (request, std::move (payload),
                    [replied, complete = std::move (complete)] (auto result) {
                        replied (result);
                        complete (std::move (result));
                    });
            dispatched ();
        };
        host._actor_join_relocation_prepare_validator =
          [validate = std::move (host._actor_join_relocation_prepare_validator), actor_id,
           prepared = std::move (prepared)] (const auto &prepare, auto received_at, auto deadline,
                                             auto ready) {
              if (prepare.object.kind == protocol::relocation_object_kind_t::actor
                  && prepare.object.object_id == actor_id)
                  prepared ();
              return validate (prepare, received_at, deadline, std::move (ready));
          };
        host._actor_join_recovery_consumer =
          [consume = std::move (host._actor_join_recovery_consumer),
           actor_id = std::move (actor_id), restoring = std::move (restoring),
           recovery_observed = std::move (recovery_observed)] (auto &frozen, const auto &target,
                                                               const auto &prepare, auto deadline,
                                                               auto cancellation) {
              auto result = consume (frozen, target, prepare, deadline, cancellation);
              if (target.key != actor_id)
                  return result;
              restoring ();
              if (!recovery_observed)
                  return result;
              const auto observe = [] (auto pending,
                                       std::function<void ()> observed) -> decltype (pending) {
                  auto ready = co_await runtime::await_result (std::move (pending));
                  observed ();
                  co_return ready;
              };
              return observe (std::move (result), recovery_observed);
          };
    });
}

void public_host_runtime_test_access_t::observe_actor_join_prepare (
  public_host_runtime_t &host,
  std::string actor_id,
  join_prepare_stage_t stage,
  std::function<task_t<void> (std::chrono::steady_clock::time_point)> pause,
  std::shared_ptr<task_completion_source_t<std::optional<result_t<void>>>> verdict)
{
    lifecycle_turn (host, [&] {
        host._actor_join_relocation_prepare_validator =
          [validate = std::move (host._actor_join_relocation_prepare_validator),
           actor_id = std::move (actor_id), stage, pause = std::move (pause),
           verdict = std::move (verdict)] (const auto &prepare, auto received_at, auto deadline,
                                           auto ready) -> task_t<std::optional<result_t<void>>> {
            const bool matches = ready
                                 && prepare.object.kind == protocol::relocation_object_kind_t::actor
                                 && prepare.object.object_id == actor_id;
            if (matches && stage == join_prepare_stage_t::received)
                co_await pause (received_at);
            const auto valid =
              co_await validate (prepare, received_at, deadline, std::move (ready));
            if (matches && stage == join_prepare_stage_t::accepted && valid && *valid)
                co_await pause (received_at);
            if (matches && verdict)
                verdict->complete (result_t<std::optional<result_t<void>>>::success (valid));
            co_return valid;
        };
    });
}

task_t<void> public_host_runtime_test_access_t::expire_actor_join_source_deadline_during_assembly (
  public_host_runtime_t &host, std::string actor_id)
{
    auto terminal = std::make_shared<task_completion_source_t<void>> ();
    lifecycle_turn (host, [&] {
        host._actor_join_recovery_consumer =
          [&host, consume = std::move (host._actor_join_recovery_consumer),
           actor_id = std::move (actor_id),
           terminal] (auto &frozen, const auto &target, const auto &prepare, auto deadline,
                      auto cancellation) -> task_t<bool> {
            if (target.key == actor_id) {
                const public_host_runtime_t::relocation_attempt_key_t key{
                  prepare.relocation.high, prepare.relocation.low,
                  prepare.target_attempt_generation};
                const auto ready = co_await host._relocation_session_terminal_lane.run_task (
                  [&] { return host._relocation_target_attempts.at (key).pending->ready; });
                auto ready_task = ready->task ();
                detail::observe_task_terminal (
                  ready_task,
                  [terminal] (const result_t<void> &result) { terminal->complete (result); });

                // Shift the source deadline as seen by recovery after PREPARE
                // and State have been accepted. Keep the source request's timer
                // live so the target assembly determines its terminal result.
                const auto now = std::chrono::steady_clock::now ();
                EXPECT_GT (deadline, now);
                deadline = now;
            }
            co_return co_await consume (frozen, target, prepare, deadline, cancellation);
        };
    });
    return terminal->task ();
}

task_t<zlink::submit_result_t>
public_host_runtime_test_access_t::join (actor_handle_t &actor,
                                         const zlink::routing_id_t &rid,
                                         const std::string &spot,
                                         std::uint64_t generation,
                                         pending_operation_t &operation,
                                         std::chrono::milliseconds timeout)
{
    co_return co_await actor.join_spot (rid, spot, generation, {}, operation,
                                        std::chrono::steady_clock::now () + timeout);
}

task_t<std::size_t> public_host_runtime_test_access_t::dispatch_claim (
  public_host_runtime_t &host,
  std::shared_ptr<mesh::service_mailbox_claim_t> claim,
  const mesh::service_mailbox_t::application_dispatch_t &dispatch)
{
    return host.dispatch_application_claim (std::move (claim), dispatch);
}

task_t<void> public_host_runtime_test_access_t::ingest_cut (public_host_runtime_t &host,
                                                            stateful::object_ref_t owner,
                                                            mesh::service_mailbox_record_t original)
{
    return host.ingest_cut_original (std::move (owner), std::move (original));
}

std::array<std::size_t, 3>
public_host_runtime_test_access_t::spot_records (public_host_runtime_t &host)
{
    return stateful::raw_stateful_dispatch_test_access_t::spot_records (*host._stateful_dispatch);
}

task_t<bool> public_host_runtime_test_access_t::restore_accepted_spot (
  public_host_runtime_t &host,
  std::shared_ptr<location_repository_t> store,
  const protocol::request_source_fence_t &source,
  std::shared_ptr<std::atomic<int>> materialized)
{
    host._user_spot_store = std::move (store);
    host._objects.configure_relocation_state (
      [] (const stateful::object_ref_t &owner, const std::string &type, std::stop_token)
        -> zlink::framework::task_t<zlink::framework::runtime::stateful::frozen_object_state_t> {
          co_return stateful::frozen_object_state_t{owner, type};
      },
      [materialized, source] (const auto &frozen, const auto &,
                              std::stop_token) -> zlink::framework::task_t<bool> {
          ++*materialized;
          EXPECT_EQ (frozen.pending_application.size (), 1u);
          if (!frozen.pending_application.empty ()) {
              const auto &turn = frozen.pending_application.front ();
              EXPECT_TRUE (turn.frozen_record.has_value ());
              if (turn.frozen_record)
                  EXPECT_EQ (protocol::project_saved_record (*turn.frozen_record).source, source);
          }
          co_return true;
      });
    auto pending = std::make_shared<public_host_runtime_t::pending_relocation_assembly_t> (
      public_host_runtime_t::pending_relocation_assembly_t{
        .assembly = stateful::relocation_state_assembly_t{{}, 0, {}, {}, {}}});
    auto staging = std::make_shared<public_host_runtime_t::relocation_assembly_staging_t> ();
    stateful::object_ref_t owner{
      stateful::object_kind_t::user_spot, "accepted-spot", 1, 1, "source-boundary", "source-node"};
    auto target = owner;
    target.node_id = "target-node";
    target.authority_owner_generation = 2;
    const protocol::spot_message_header_t header{
      .operation = {1, 1},
      .source_spot_id = "requester-spot",
      .target = {owner.key, owner.object_generation,
                 zlink::routing_id_t::from (owner.node_id).to_bytes (), 1,
                 owner.authority_owner_generation, 1}};
    stateful::turn_record_t turn;
    turn.sequence = 1;
    turn.frozen_record = protocol::freeze_saved_record (stateful::accepted_spot_record (
      header, source, {"Probe", "application/json", {'{', '}'}}, false));
    staging->frozen.push_back ({owner, "room", {}, {std::move (turn)}, {}});
    staging->sources.push_back (owner);
    staging->targets.push_back (target);
    staging->wire_objects.push_back ({protocol::relocation_object_kind_t::user_spot, "room",
                                      owner.key, owner.object_generation,
                                      owner.authority_owner_generation});
    staging->restore_identity.reference = "accepted-source-boundary";
    return host.restore_relocation_assembly (pending, staging, std::nullopt);
}

task_t<bool> public_host_runtime_test_access_t::activate_stale_actor_attempt (
  public_host_runtime_t &host,
  bool replaced,
  bool activation_started,
  const stateful::object_ref_t &target,
  std::string stable_type)
{
    const public_host_runtime_t::relocation_attempt_key_t key{1, 2, 3};
    const auto empty_assembly = [] {
        return stateful::relocation_state_assembly_t{{}, 0, {}, {}, {}};
    };
    auto pending = std::make_shared<public_host_runtime_t::pending_relocation_assembly_t> (
      public_host_runtime_t::pending_relocation_assembly_t{.assembly = empty_assembly ()});
    pending->prepare.relocation = {1, 2};
    pending->prepare.target_attempt_generation = 3;
    auto staging = std::make_shared<public_host_runtime_t::relocation_assembly_staging_t> ();
    staging->targets.push_back (target);
    staging->wire_objects.emplace_back ();
    staging->wire_objects.back ().stable_type = std::move (stable_type);
    host._relocation_session_terminal_lane
      .run ([&] {
          auto &attempt = host._relocation_target_attempts[key];
          attempt.prepare = pending->prepare;
          attempt.pending = pending;
          attempt.terminal = std::make_shared<task_completion_source_t<void>> ();
      })
      .get ();
    std::optional<task_t<bool>> activated;
    std::optional<public_host_runtime_t::relocation_target_attempt_t> discarded;
    // Keep registration pending behind this index turn. Attempt removal or
    // replacement happens before the index FIFO advances, without waiting
    // for an external completion from inside a state lane.
    host._spot_actor_index_lane
      .run ([&] {
          if (activation_started) {
              activated.emplace (host.activate_relocation_assembly (key, pending, staging));
              EXPECT_FALSE (activated->await_ready ());
          }
          discarded =
            host._relocation_session_terminal_lane
              .run ([&] {
                  auto &attempt = host._relocation_target_attempts.at (key);
                  auto cleanup = host.take_relocation_target_discard (attempt);
                  if (!cleanup)
                      attempt.terminal->complete (result_t<void>::success ());
                  if (replaced) {
                      attempt = public_host_runtime_t::relocation_target_attempt_t{};
                      EXPECT_TRUE (pending->request.parts ().empty ());
                      EXPECT_FALSE (pending->request.application);
                      EXPECT_FALSE (pending->request.application_permit);
                      EXPECT_FALSE (pending->request.transferred);
                      attempt.pending =
                        std::make_shared<public_host_runtime_t::pending_relocation_assembly_t> (
                          public_host_runtime_t::pending_relocation_assembly_t{
                            .prepare = pending->prepare,
                            .assembly = empty_assembly (),
                            .expires_at = pending->expires_at,
                            .ready = pending->ready,
                            .cancellation = pending->cancellation});
                  } else
                      host._relocation_target_attempts.erase (key);
                  return cleanup;
              })
              .get ();
          if (!activation_started)
              activated.emplace (host.activate_relocation_assembly (key, pending, staging));
      })
      .get ();
    if (discarded) {
        std::vector<public_host_runtime_t::relocation_target_attempt_t> cleanup;
        cleanup.push_back (std::move (*discarded));
        host.discard_relocation_target_attempts (std::move (cleanup));
    }
    co_return co_await *activated;
}
} // namespace zlink::framework::runtime::host
