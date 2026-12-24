/* SPDX-License-Identifier: Elastic-2.0 */
#include "mailbox_claim_fixture.hpp"
#include "../support/telemetry_observation.hpp"
#include "../support/stateful_object_sync.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/exception_payload.hpp"
#include "../support/manual_internal_scheduler.hpp"
#include "runtime/execution/serial_application_record.hpp"
#include "../support/stateful_ingress_fixture.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/actors/actor_ref_access.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/spots/instance_spot_application.hpp"
#include "runtime/stateful/maintenance_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include "runtime/timers/timer_runtime.hpp"
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <thread>
#include <tuple>
#include <string>
#include <utility>
#include <type_traits>
#include <variant>
#include <vector>
#include "../support/public_host_runtime_test_access.hpp"
#include "../support/relocation_seal_execution_fixture.hpp"
#include "../support/relocation_seal_native_records.hpp"

using namespace framework_relocation_seal_fixture;

using zlink::framework::test::begin_reserved_object;

using namespace zlink::framework;

using namespace zlink::framework::detail;

namespace host = zlink::framework::runtime::host;

namespace mesh = zlink::framework::runtime::mesh;

namespace protocol = zlink::framework::runtime::protocol;

namespace stateful = zlink::framework::runtime::stateful;

// Relocation flow §4.2 step 10: when the second saved record fails its conversion, the attempt
// aborts and every original returns to the same source FIFO in order, with no reply and with
// its own mailbox credit still outstanding.
void verify_native_spot_seal (bool fail_second,
                              bool per_actor = false,
                              bool detached = false,
                              bool without_ingress = false)
{
    using namespace zlink::framework::runtime;
    using access_t = host::public_host_runtime_test_access_t;
    auto host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("native-cut"),
        .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    const protocol::request_source_fence_t source{"requester-A", 3, {2}, 1};
    host->configure_stateful_dispatch (
      [source] (const auto &) -> task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return stateful::accepted_record_authority_t{source, 3};
      });
    const stateful::object_ref_t spot{
      stateful::object_kind_t::user_spot, "native-spot", 1, 1, "mesh", "source"};
    auto &objects = host->objects ();
    const auto created = begin_reserved_object (objects, spot, "room", {});
    ASSERT_EQ (created.error, stateful::stateful_error_t::none);
    ASSERT_EQ (objects.commit_create (created.attempt), stateful::stateful_error_t::none);
    offload_executor_t worker (1, "native-cut-test");
    auto gate = std::make_shared<serial_execution_queue_t> (
      worker, serial_execution_queue_options_t{}, serial_execution_queue_t::error_handler_t{},
      per_actor ? serial_lane_policy_t::per_actor_spot () : serial_lane_policy_t::spot_wide ());
    gate->set_application_start_policy ([] (const auto &) { return false; });
    auto located_gate = std::make_shared<std::shared_ptr<serial_execution_queue_t>> (gate);
    std::vector<std::shared_ptr<serial_application_record_t>> accepted;
    int handlers = 0;
    std::vector<std::uint64_t> executed;
    const auto native_wire = [&] (std::uint64_t operation,
                                  std::optional<std::uint64_t> correlation) {
        return native_spot_record (*host, spot, operation, correlation);
    };
    const mesh::service_mailbox_t::application_dispatch_t publish =
      [&] (const auto &, const host::receive_record_t &record, std::vector<zlink::message_t> parts,
           auto permit) {
          ASSERT_TRUE (record.application_record);
          auto owner = record.application_record;
          if (record.before_application_handler || permit)
              owner->admission.retain_initial (
                runtime::handler_entry_t (record.before_application_handler, std::move (permit)));
          if (fail_second && record.operation_id.low == 2) {
              const auto wire = native_wire (2, 77);
              ASSERT_EQ (wire.service_header ().kind, protocol::service_command_t::kSpotRequest);
              auto invalid =
                std::get<protocol::spot_message_header_t> (wire.application_route->route);
              invalid.correlation = 0;
              owner->set_spot_identity ({std::move (invalid), source}, parts.front ().copy ());
          }
          owner->set_invocation (parts.back ().copy (), {});
          accepted.push_back (owner);
          serial_work_options_t options;
          options.application_record = owner;
          ASSERT_TRUE (gate->try_post (
            "typed-native",
            [&, owner, operation = record.operation_id.low] {
                owner->admission.enter_handler ();
                ++handlers;
                executed.push_back (operation);
                (void) owner->complete_native (std::nullopt);
            },
            std::move (options)));
      };
    host->configure_relocation_gate (
      [located_gate] (const auto &) -> task_t<std::shared_ptr<serial_execution_queue_t>> {
          co_return *located_gate;
      },
      [located_gate] (std::string, std::optional<protocol::spot_route_fence_t>)
        -> task_t<std::shared_ptr<serial_application_target_t>> {
          if (!*located_gate)
              throw detail::make_framework_origin_exception (framework_error_kind_t::not_found,
                                                             "source activation was retired");
          co_return nullptr;
      },
      without_ingress ? publish : mesh::service_mailbox_t::application_dispatch_t{});
    for (std::uint64_t operation : {1u, 2u}) {
        const auto claim = zlink::framework::test::publish_stateful_claim (
          host->transport (), spot,
          native_wire (operation,
                       operation == 2 ? std::optional<std::uint64_t>{77} : std::nullopt));
        ASSERT_EQ (access_t::dispatch_claim (*host, claim.claim, publish).result ().value (), 1u);
        // Admission can publish before the gate imports its FIFO. The next claim
        // requires that import to return this original's native credit first.
        (void) gate->admit_native_application ({}).result ().value ();
        EXPECT_EQ (claim.claim->outstanding (), 0u);
    }
    ASSERT_EQ (accepted.size (), 2u);
    for (const auto &record : accepted)
        EXPECT_EQ (record->identity (), nullptr);
    EXPECT_EQ (objects.pending (spot, stateful::turn_domain_t::application), 0u);
    EXPECT_EQ (handlers, 0);
    const auto sealed = objects.try_seal_relocation_aggregate ({spot}).result ().value ();
    if (fail_second) {
        EXPECT_EQ (sealed.error, stateful::stateful_error_t::conflict);
    } else {
        ASSERT_EQ (sealed.error, stateful::stateful_error_t::none);
        ASSERT_EQ (sealed.seal.participants.size (), 1u);
        const auto &saved = sealed.seal.participants.front ().pending_application;
        ASSERT_EQ (saved.size (), 2u);
        EXPECT_EQ (operations_of (saved), (std::vector<std::uint64_t>{1, 2}));
        for (const auto &turn : saved) {
            ASSERT_TRUE (turn.frozen_record);
            EXPECT_FALSE (protocol::message_bytes (turn.frozen_record->payload).empty ());
            EXPECT_EQ (protocol::project_saved_record (*turn.frozen_record).source, source);
        }
        EXPECT_EQ (protocol::project_saved_record (*saved.back ().frozen_record).reply_route_id,
                   77u);
        std::vector<std::uint64_t> forwarded;
        if (detached) {
            const protocol::request_source_fence_t retained{"source-owner", 3, {1}, 1};
            ASSERT_EQ (objects
                         .begin_relocation_boundary (
                           sealed.seal.token,
                           [&] (const auto &, const auto &turn) {
                               forwarded.push_back (operation_of (turn));
                           },
                           retained)
                         .first,
                       stateful::stateful_error_t::none);
            located_gate->reset ();
        }
        const auto late = zlink::framework::test::publish_stateful_claim (host->transport (), spot,
                                                                          native_wire (3, 78));
        ASSERT_EQ (access_t::dispatch_claim (*host, late.claim, publish).result ().value (), 1u);
        EXPECT_EQ (accepted.size (), 2u);
        if (detached) {
            EXPECT_EQ (forwarded, (std::vector<std::uint64_t>{3}));
            *located_gate = gate;
        } else {
            const auto [error, boundary] = objects.begin_relocation_boundary (sealed.seal.token);
            ASSERT_EQ (error, stateful::stateful_error_t::none);
            EXPECT_EQ (operations_of (boundary.participants.front ().records),
                       (std::vector<std::uint64_t>{3}));
        }
        EXPECT_EQ (handlers, 0);
        ASSERT_EQ (objects.abort_relocation_before_cutover (sealed.seal.token).result ().value (),
                   stateful::stateful_error_t::none);
    }
    if (without_ingress) {
        // A production host binds its mailbox dispatcher and has no inventory scan.
        host->transport ().mailbox ().bind_application_dispatch ([] (auto &) {},
                                                                 [] (const auto &) {});
        (void) host->dispatch_ready (publish).result ().value ();
    } else {
        // Fresh native ingress may not pass the originals restored by this abort.
        const auto fresh = zlink::framework::test::publish_stateful_claim (
          host->transport (), spot, native_wire (4, std::nullopt));
        ASSERT_EQ (access_t::dispatch_claim (*host, fresh.claim, publish).result ().value (), 1u);
        while (access_t::dispatch_owner (*host, spot, publish).result ().value ()) {
        }
    }
    gate->set_application_start_policy ([] (const auto &) { return true; });
    gate->drain ();
    EXPECT_EQ (executed, without_ingress ? (std::vector<std::uint64_t>{1, 2, 3})
                         : fail_second   ? (std::vector<std::uint64_t>{1, 2, 4})
                                         : (std::vector<std::uint64_t>{1, 2, 3, 4}));
    EXPECT_EQ (objects.pending (spot, stateful::turn_domain_t::application), 0u);
    gate->close ();
    gate->drain ();
    worker.request_stop ();
    worker.drain ();
    host->close ();
}

TEST (FrameworkRelocationSealContract, native_spot_abort_executes_prefix_without_new_ingress)
{
    verify_native_spot_seal (false, false, false, true);
}

TEST (FrameworkRelocationSealContract,
      native_spot_materializes_only_at_seal_and_holds_later_ingress)
{
    verify_native_spot_seal (false);
}

TEST (FrameworkRelocationSealContract,
      native_spot_retained_ingress_survives_activation_gate_removal)
{
    verify_native_spot_seal (false, false, true);
    verify_native_spot_seal (false, true, true);
}

TEST (FrameworkRelocationSealContract, native_spot_second_conversion_failure_restores_originals)
{
    verify_native_spot_seal (true);
}

TEST (FrameworkRelocationSealContract, per_actor_spot_abort_restores_originals_before_fresh_native)
{
    verify_native_spot_seal (false, true);
    verify_native_spot_seal (true, true);
}

TEST (FrameworkRelocationSealContract, native_spot_commit_releases_source_gate)
{
    using namespace zlink::framework::runtime;
    auto host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("native-commit"),
        .runtime_failures = std::make_shared<runtime_failure_collector_t> ()}});
    host->configure_stateful_dispatch (
      [] (const auto &) -> task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return std::nullopt;
      });
    const stateful::object_ref_t spot{
      stateful::object_kind_t::user_spot, "committed-spot", 1, 1, "mesh", "source"};
    const auto created = begin_reserved_object (host->objects (), spot, "room", {});
    ASSERT_EQ (host->objects ().commit_create (created.attempt), stateful::stateful_error_t::none);
    offload_executor_t worker (1, "source-commit");
    auto gate = std::make_shared<serial_execution_queue_t> (
      worker, serial_execution_queue_options_t{}, serial_execution_queue_t::error_handler_t{},
      serial_lane_policy_t::spot_wide ());
    host->configure_relocation_gate (
      [gate] (const auto &) -> task_t<std::shared_ptr<serial_execution_queue_t>> {
          co_return gate;
      });
    const auto sealed = host->objects ().try_seal_relocation_aggregate ({spot}).result ().value ();
    ASSERT_EQ (sealed.error, stateful::stateful_error_t::none);
    ASSERT_EQ (host->objects ().begin_relocation_boundary (sealed.seal.token).first,
               stateful::stateful_error_t::none);
    ASSERT_EQ (host->objects ().finalize_relocation_cutover (sealed.seal.token).result ().value (),
               stateful::stateful_error_t::none);
    int executed = 0;
    ASSERT_TRUE (gate->try_post ("ordinary-after-commit", [&] { ++executed; }));
    std::promise<void> observed;
    auto completed = observed.get_future ();
    ASSERT_TRUE (worker.try_submit_internal ([&] { observed.set_value (); }));
    completed.get ();
    EXPECT_EQ (executed, 1);
    gate->cancel_pending ();
    gate->close ();
    gate->drain ();
    worker.request_stop ();
    worker.drain ();
    host->close ();
}

TEST (FrameworkRelocationSealContract, native_spot_fallback_rereads_remote_and_local_original)
{
    using namespace zlink::framework::runtime;
    for (const bool local : {false, true}) {
        for (const bool reject_first_authority : {false, true}) {
            SCOPED_TRACE (local);
            SCOPED_TRACE (reject_first_authority);
            auto host = std::make_shared<host::public_host_runtime_t> (
              host::host_options_t{mesh::raw_mesh_node_options_t{
                .descriptor = test_descriptor ("native-fallback"),
                .runtime_failures = std::make_shared<runtime_failure_collector_t> ()}});
            const protocol::request_source_fence_t source{"requester", 3, {2}, 1};
            int resolutions = 0;
            host->configure_stateful_dispatch (
              [&] (const stateful::accepted_record_authority_query_t &query)
                -> task_t<std::optional<stateful::accepted_record_authority_t>> {
                  EXPECT_EQ (query.source_node_routing_id, (std::vector<std::uint8_t>{2}));
                  ++resolutions;
                  if (reject_first_authority && resolutions == 1)
                      co_return std::nullopt;
                  co_return stateful::accepted_record_authority_t{source, 3};
              });
            const stateful::object_ref_t spot{
              stateful::object_kind_t::user_spot, "fallback-spot", 1, 1, "mesh", "source"};
            const auto created = begin_reserved_object (host->objects (), spot, "room", {});
            ASSERT_EQ (host->objects ().commit_create (created.attempt),
                       stateful::stateful_error_t::none);
            auto original = native_spot_record (*host, spot, 91, std::nullopt);
            if (local) {
                auto application = std::make_shared<host::local_application_dispatch_t> ();
                application->owner.owner_kind = host::owner_kind_t::spot;
                application->owner.spot_id = spot.key;
                application->record.kind = host::record_kind_t::spot_send;
                application->record.operation_id = {1, 91};
                application->record.source_node_rid =
                  zlink::routing_id_t::from (original.source_routing_id);
                application->record.spot_route =
                  protocol::spot_route_fence_t{spot.key, 1, {1}, 1, 1, 3};
                application->parts =
                  protocol::decode_service_multipart (std::move (original.body_parts ().back ()));
                original.application.emplace (std::move (*application));
                original.replace_parts ({});
            }
            const auto slot = zlink::framework::test::publish_stateful_claim (
              host->transport (), spot, std::move (original));
            int dispatched = 0;
            EXPECT_EQ (host::public_host_runtime_test_access_t::dispatch_claim (
                         *host, slot.claim,
                         [&] (const auto &, const host::receive_record_t &record,
                              std::vector<zlink::message_t> parts, auto) {
                             ++dispatched;
                             EXPECT_EQ (record.operation_id.low, 91u);
                             ASSERT_EQ (parts.size (), 2u);
                             EXPECT_EQ (parts.back ().to_string (), "{}");
                             if (record.complete_stateful_dispatch)
                                 record.complete_stateful_dispatch ();
                             if (record.release_mailbox_reservation)
                                 record.release_mailbox_reservation ();
                         })
                         .result ()
                         .value (),
                       1u);
            EXPECT_EQ (resolutions, 2);
            EXPECT_EQ (dispatched, 1);
            EXPECT_EQ (slot.claim->outstanding (), 0u);
            host->close ();
        }
    }
}

TEST (FrameworkRelocationSealContract, native_spot_target_wait_keeps_original_and_gate_free)
{
    using namespace zlink::framework::runtime;
    auto host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("native-target"),
        .runtime_failures = std::make_shared<runtime::runtime_failure_collector_t> ()}});
    const protocol::request_source_fence_t source{"requester", 3, {2}, 1};
    host->configure_stateful_dispatch (
      [source] (const auto &) -> task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return stateful::accepted_record_authority_t{source, 3};
      });
    const stateful::object_ref_t spot{
      stateful::object_kind_t::user_spot, "target-spot", 1, 1, "mesh", "source"};
    const auto created = begin_reserved_object (host->objects (), spot, "room", {});
    ASSERT_EQ (created.error, stateful::stateful_error_t::none);
    ASSERT_EQ (host->objects ().commit_create (created.attempt), stateful::stateful_error_t::none);
    offload_executor_t worker (1, "target-owner");
    auto gate = std::make_shared<serial_execution_queue_t> (
      worker, serial_execution_queue_options_t{}, serial_execution_queue_t::error_handler_t{},
      serial_lane_policy_t::spot_wide ());
    task_completion_source_t<void> entered;
    task_completion_source_t<std::shared_ptr<serial_application_target_t>> release;
    host->configure_relocation_gate (
      [gate] (const auto &) -> task_t<std::shared_ptr<serial_execution_queue_t>> {
          co_return gate;
      },
      [&] (std::string, std::optional<protocol::spot_route_fence_t>)
        -> task_t<std::shared_ptr<serial_application_target_t>> {
          entered.complete (result_t<void>::success ());
          co_return co_await release.task ();
      });
    const auto slot = zlink::framework::test::publish_stateful_claim (
      host->transport (), spot, native_spot_record (*host, spot, 1, std::nullopt));
    int dispatched = 0;
    auto pending = host::public_host_runtime_test_access_t::dispatch_claim (
      *host, slot.claim,
      [&] (const auto &, const host::receive_record_t &record, std::vector<zlink::message_t>,
           auto) {
          ++dispatched;
          record.release_mailbox_reservation ();
      });
    entered.task ().result ().value ();
    EXPECT_FALSE (pending.await_ready ());
    EXPECT_TRUE (
      host->transport ()
        .mailbox ()
        .prepare (slot, [] (const auto &original) { return !original.parts ().empty (); })
        .value_or (false));
    auto pulse = gate->admit_native_application ({});
    // A pending target projection must not retain the execution gate.
    EXPECT_TRUE (pulse.result ());
    EXPECT_EQ (dispatched, 0);
    release.complete (result_t<std::shared_ptr<serial_application_target_t>>::success (nullptr));
    EXPECT_EQ (pending.result ().value (), 1u);
    EXPECT_EQ (dispatched, 1);
    EXPECT_EQ (slot.claim->outstanding (), 0u);
    gate->close ();
    gate->drain ();
    worker.request_stop ();
    worker.drain ();
    host->close ();
}

namespace
{
// Every settlement of this source authority reports the same outcome.
class settled_authority_t final : public stateful::authority_relocation_port_t
{
  public:
    explicit settled_authority_t (stateful::relocation_authority_t value) : outcome (value) {}
    stateful::source_relocation_settlement_t
    settle_source_relocation (const stateful::relocation_authority_fence_t &,
                              const std::vector<stateful::object_ref_t> &,
                              bool,
                              location_store_cancellation_t) override
    {
        return {outcome};
    }
    task_t<bool> cancel_source_capture (const stateful::relocation_authority_fence_t &) override
    {
        co_return false;
    }
    stateful::authority_publish_result_t
    publish (const stateful::object_ref_t &,
             const stateful::object_ref_t &,
             location_owner_token_t,
             object_creation_target_t,
             std::string,
             std::uint32_t,
             stateful::inventory_digest_t,
             std::string,
             protocol::relocation_id_t,
             location_owner_token_t,
             const protocol::relocation_prepare_t *,
             const std::optional<stateful::actor_relocation_spot_t> &,
             std::vector<std::byte>,
             std::span<const store_put_t>) override
    {
        return {};
    }
    std::optional<stateful::authority_relocation_reference_t> read (stateful::object_kind_t,
                                                                    const std::string &) override
    {
        return std::nullopt;
    }
    const stateful::relocation_authority_t outcome;
};

class unused_relocation_store_t final : public stateful::relocation_store_port_t
{
  public:
    stateful::relocation_stored_t put (const std::vector<std::uint8_t> &,
                                       std::chrono::hours,
                                       std::chrono::steady_clock::time_point) override
    {
        return {};
    }
    std::optional<std::vector<std::uint8_t>> get (const std::string &) override
    {
        return std::nullopt;
    }
    void remove (const std::string &) override {}
};

class unused_aggregate_authority_t final : public stateful::aggregate_authority_port_t
{
  public:
    stateful::aggregate_publish_result_t prepare (const std::vector<stateful::object_ref_t> &,
                                                  std::string,
                                                  location_owner_token_t,
                                                  std::string,
                                                  std::uint32_t,
                                                  stateful::inventory_digest_t,
                                                  stateful::relocation_authority_fence_t,
                                                  std::span<const store_put_t>) override
    {
        return {};
    }
    stateful::aggregate_publish_result_t commit (stateful::aggregate_relocation_fence_t) override
    {
        return {};
    }
    void abort (stateful::aggregate_relocation_fence_t) override {}
};

using lost_answer_t = std::optional<framework_error_kind_t>;

lost_answer_t envelope_answer (std::vector<zlink::message_t> parts)
{
    // An Actor reply is one STREAM frame; a Spot reply is a channel envelope.
    if (parts.size () == 1) {
        const auto reply =
          detail::decode_actor_reply (runtime::messaging::message_parts_t (std::move (parts)));
        return reply ? lost_answer_t{} : reply.error_kind ();
    }
    const auto header =
      runtime::messaging::envelope_codec_t{}.decode_header (parts.front (), false);
    if (!header)
        return header.error_kind ();
    if (header.value ().kind != runtime::messaging::message_kind_t::error)
        return std::nullopt;
    return runtime::messaging::request_failure_mapper_t{}
      .error_header_exception (header.value ().error_code.value_or (""), "", "lost relocation")
      .kind ();
}

lost_answer_t completion_answer (runtime::foundation::operation_terminal_t terminal,
                                 const runtime::foundation::completion_payload_t &payload)
{
    const auto *status = payload.reply_status ();
    if (status && status->terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK)
        return runtime::messaging::request_failure_mapper_t{}
          .reply_header_exception (status->terminal_result, status->failure_code, "lost relocation")
          .kind ();
    if (payload.application ())
        return envelope_answer (protocol::decode_application_parts (*payload.application ()));
    if (!payload.frame ())
        return payload.frame ().error_kind ();
    if (terminal == runtime::foundation::operation_terminal_t::completed)
        return std::nullopt;
    return terminal == runtime::foundation::operation_terminal_t::timed_out
             ? framework_error_kind_t::deadline_exceeded
             : framework_error_kind_t::internal_failure;
}
} // namespace

// Relocation flow §4.4 and Location runtime §10: when the relocation ends
// without a source or a target that can run the unit, each request the source
// accepted before that end and each request that arrives after it receives
// Unavailable once, inside its own deadline.
void verify_lost_relocation_requests (std::vector<stateful::object_ref_t> unit,
                                      stateful::relocation_authority_t outcome,
                                      bool before_cutover)
{
    using namespace std::chrono_literals;
    using namespace zlink::framework::runtime;
    using access_t = host::public_host_runtime_test_access_t;
    auto host = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{mesh::raw_mesh_node_options_t{
        .descriptor = test_descriptor ("lost-source"),
        .runtime_failures = std::make_shared<runtime_failure_collector_t> ()}});
    mesh::raw_mesh_node_owner_t requester (mesh::raw_mesh_node_options_t{
      .descriptor = test_descriptor ("lost-requester"),
      .runtime_failures = std::make_shared<runtime_failure_collector_t> ()});
    host->configure_stateful_dispatch (
      [] (const stateful::accepted_record_authority_query_t &query)
        -> task_t<std::optional<stateful::accepted_record_authority_t>> {
          co_return stateful::accepted_record_authority_t{
            {"requester-owner", 3, query.source_node_routing_id, query.source_node_generation}, 3};
      });
    auto &objects = host->objects ();
    for (const auto &owner : unit) {
        const auto created = begin_reserved_object (objects, owner, "room", {});
        ASSERT_EQ (created.error, stateful::stateful_error_t::none);
        ASSERT_EQ (objects.commit_create (created.attempt), stateful::stateful_error_t::none);
    }
    offload_executor_t worker (1, "lost-source");
    auto gate = std::make_shared<serial_execution_queue_t> (
      worker, serial_execution_queue_options_t{}, serial_execution_queue_t::error_handler_t{},
      serial_lane_policy_t::spot_wide ());
    gate->set_application_start_policy ([] (const auto &) { return false; });
    std::atomic_size_t queued{0};
    const mesh::service_mailbox_t::application_dispatch_t publish =
      [&] (const auto &, const host::receive_record_t &record, std::vector<zlink::message_t> parts,
           auto) {
          auto owner = record.application_record;
          if (!owner->identity ())
              owner->set_invocation (parts.back ().copy (), {});
          serial_work_options_t options;
          options.application_record = owner;
          ASSERT_TRUE (gate->try_post ("lost-source", [owner] {}, std::move (options)));
          ++queued;
      };
    host->configure_relocation_gate (
      [gate] (
        const stateful::object_ref_t &owner) -> task_t<std::shared_ptr<serial_execution_queue_t>> {
          co_return owner.kind == stateful::object_kind_t::actor ? nullptr : gate;
      },
      {}, publish);
    host->start ();
    requester.start ();
    const auto source = host->transport ().topology ().local_descriptor ();
    const auto remote = requester.topology ().local_descriptor ();
    ASSERT_TRUE (requester.connect_peer (source.advertised_endpoint, source));

    std::mutex answers_mutex;
    std::map<std::uint64_t, std::pair<std::string, std::vector<lost_answer_t>>> answers;
    const auto answer = [&] (std::uint64_t id, lost_answer_t value) {
        std::lock_guard lock (answers_mutex);
        answers.at (id).second.push_back (value);
    };
    const auto pump_until = [&] (const auto &done) {
        const auto deadline = std::chrono::steady_clock::now () + 2s;
        while (!done () && std::chrono::steady_clock::now () < deadline) {
            (void) requester.pump_one (std::chrono::steady_clock::now ()).result ().value ();
            (void) host->dispatch_ready (publish).result ().value ();
            std::this_thread::yield ();
        }
        return done ();
    };
    ASSERT_TRUE (pump_until ([&] {
        const auto to = requester.topology ().peer (source.node_routing_id);
        const auto from = host->transport ().topology ().peer (remote.node_routing_id);
        return to && to->ready && from && from->ready;
    }));

    const auto accepted_total = [&] {
        auto total = queued.load () + access_t::accepted_records (*host)[2];
        for (const auto &owner : unit)
            if (owner.kind == stateful::object_kind_t::actor)
                total += access_t::accepted_records (*host, owner.key)[2];
        return total;
    };
    std::uint64_t next_id = 1000;
    const auto application = [] {
        messaging::envelope_header_t envelope;
        envelope.kind = messaging::message_kind_t::request;
        envelope.channel_name = "mesh";
        envelope.message_name = "LostProbe";
        return envelope;
    };
    const auto parts = [&] {
        std::vector<zlink::message_t> value;
        value.push_back (messaging::envelope_codec_t{}.encode_header (application ()));
        value.push_back (zlink::message_t::from ("{}"));
        return value;
    };
    // Submits one request and returns once the source owns it or has answered it.
    const auto ask = [&] (const stateful::object_ref_t &owner, bool local, const char *moment) {
        const auto id = ++next_id;
        {
            std::lock_guard lock (answers_mutex);
            answers[id].first = owner.key + (local ? " same-node " : " remote ") + moment;
        }
        const auto before = accepted_total ();
        const bool actor = owner.kind == stateful::object_kind_t::actor;
        const protocol::actor_route_fence_t actor_route{owner.key,
                                                        owner.object_generation,
                                                        source.node_routing_id,
                                                        source.lifecycle_generation,
                                                        owner.authority_owner_generation,
                                                        3};
        const protocol::spot_route_fence_t spot_route{owner.key,
                                                      owner.object_generation,
                                                      source.node_routing_id,
                                                      source.lifecycle_generation,
                                                      owner.authority_owner_generation,
                                                      3};
        auto completed = foundation::completion_sink_t::with_reply (
          [&answer, id] (foundation::operation_terminal_t terminal,
                         foundation::completion_payload_t payload) {
              answer (id, completion_answer (terminal, payload));
          });
        if (!local) {
            const auto payload = protocol::application_payload_t::from_parts (parts ());
            ASSERT_TRUE (
              (actor ? requester.request_to_actor (source.node_routing_id, std::nullopt,
                                                   actor_route, payload, 60s, std::move (completed))
                     : requester.request_to_spot (source.node_routing_id, "", spot_route, payload,
                                                  60s, std::move (completed)))
                .result ()
                .value ());
        } else {
            const foundation::call_id_t operation{source.lifecycle_generation, id};
            ASSERT_TRUE (host->transport ()
                           .register_local_operation_async (std::chrono::steady_clock::now () + 60s,
                                                            std::move (completed), operation)
                           .result ()
                           .value ());
            if (owner.kind == stateful::object_kind_t::instance_spot) {
                protocol::instance_activation_recovery_t command;
                command.activation.target = {.target_node_routing_id = source.node_routing_id,
                                             .target_node_generation = source.lifecycle_generation,
                                             .spot_id = owner.key,
                                             .mesh_name = owner.mesh_name,
                                             .stable_type = "room",
                                             .object_generation = owner.object_generation,
                                             .authority_owner_generation =
                                               owner.authority_owner_generation,
                                             .owner_id = "source-owner",
                                             .owner_lease_generation = 3,
                                             .store_version = "authority-v1"};
                command.activation.source_node_generation = source.lifecycle_generation;
                command.activation.source_node_routing_id = source.node_routing_id;
                command.activation.request = true;
                command.activation.operation = {operation.high, operation.low};
                command.activation.reply_route_id = id;
                command.application_payload = messaging::encode_instance_spot_application (
                  application (), zlink::message_t::from ("{}"));
                mesh::service_mailbox_record_t record;
                record.source_routing_id = source.node_routing_id;
                record.correlation = id;
                auto reply = std::make_shared<const mesh::service_mailbox_reply_target_t> (record);
                const auto slot = zlink::framework::test::publish_stateful_claim (
                  host->transport (), owner, std::move (record));
                const auto admitted =
                  access_t::dispatch_ready_instance (*host, command, slot, reply)
                    .result ()
                    .value ();
                // The activation owner replies with the admission error of a refused
                // request.
                if (admitted != stateful::stateful_error_t::none)
                    answer (id, admitted == stateful::stateful_error_t::unavailable
                                  ? framework_error_kind_t::unavailable
                                  : framework_error_kind_t::internal_failure);
            } else {
                host::local_application_dispatch_t dispatch;
                dispatch.owner.owner_kind =
                  actor ? host::owner_kind_t::actor : host::owner_kind_t::spot;
                if (actor)
                    dispatch.owner.actor =
                      detail::actor_ref_access_t::make (node_rid_t::from_string (owner.node_id),
                                                        "room", owner.key, owner.object_generation);
                else
                    dispatch.owner.spot_id = owner.key;
                dispatch.record.kind =
                  actor ? host::record_kind_t::actor_request : host::record_kind_t::spot_request;
                dispatch.record.operation_id = operation;
                dispatch.record.reply_route_id = id;
                dispatch.record.source_node_rid =
                  zlink::routing_id_t::from (source.node_routing_id);
                if (actor)
                    dispatch.record.actor_route = actor_route;
                else
                    dispatch.record.spot_route = spot_route;
                dispatch.record.reply_token.host = host;
                dispatch.record.reply_token.local_reply =
                  [&, id, operation] (const std::vector<zlink::message_t> &reply) {
                      return host->transport ().complete_local_operation (
                        operation, [&] { answer (id, envelope_answer (reply)); });
                  };
                dispatch.parts = parts ();
                access_t::admit_local (*host, std::move (dispatch));
            }
        }
        const bool taken = pump_until ([&] {
            std::lock_guard lock (answers_mutex);
            return accepted_total () != before || !answers.at (id).second.empty ();
        });
        EXPECT_TRUE (taken) << answers.at (id).first;
    };
    const auto ask_every_owner = [&] (const char *moment) {
        for (const auto &owner : unit) {
            ask (owner, true, moment);
            if (owner.kind != stateful::object_kind_t::instance_spot)
                ask (owner, false, moment);
        }
    };

    stateful::maintenance_runtime_t relocation (
      objects, std::make_shared<settled_authority_t> (outcome),
      std::make_shared<unused_relocation_store_t> (), {}, {},
      std::make_shared<unused_aggregate_authority_t> ());
    access_t::attach_relocation_terminals (*host, relocation);
    std::atomic_bool sealed{false};
    std::atomic_bool cutover{false};
    task_completion_source_t<void> prepare;
    task_completion_source_t<void> cut;
    const auto forward = [&] (const stateful::object_ref_t &owner,
                              const stateful::turn_record_t &turn,
                              std::optional<std::uint64_t> generation) {
        host->forward_relocation_application (owner, turn, {'n', 'o', 'n', 'e'}, 1, 9, 1s,
                                              generation);
    };
    stateful::eligible_relocation_unit_t::canonical_wire_context_t wire{
      .relocation = {0x678, 1},
      .target_attempt_generation = 1,
      .coordinator = {"source-owner", 3, source.node_routing_id, source.lifecycle_generation,
                      "authority-v1"},
      .target_node_routing_id = {'n', 'o', 'n', 'e'},
      .target_node_generation = 1,
      .application_version = 1,
      .prepare_target = [&] (const auto &,
                             const auto &) -> task_t<stateful::relocation_prepare_result_t> {
          sealed = true;
          co_await prepare.task ();
          co_return before_cutover ? stateful::relocation_reason_t::restore_failed
                                   : stateful::relocation_reason_t::none;
      },
      .send_state_chunk = [] (const protocol::relocation_state_t &) -> task_t<bool> {
          co_return true;
      },
      .send_relocation_data = [] (const std::vector<protocol::relocation_data_t> &,
                                  const stateful::relocation_ingress_batch_t &) -> task_t<bool> {
          co_return true;
      },
      .send_application = forward,
      .send_cutover = [&] (const protocol::relocation_cutover_t &) -> task_t<bool> {
          cutover = true;
          co_await cut.task ();
          co_return true;
      },
      .restore_deadline = std::chrono::steady_clock::now (),
      .abort_target_before_cutover = [] { return true; }};

    // Accepted work of a Spot waits in its execution queue before the seal.
    for (const auto &owner : unit)
        if (owner.kind != stateful::object_kind_t::actor) {
            ask (owner, true, "queued");
            if (owner.kind != stateful::object_kind_t::instance_spot)
                ask (owner, false, "queued");
        }
    std::function<stateful::relocation_terminal_t ()> finish;
    std::function<bool ()> finished;
    if (unit.size () == 1) {
        auto moving = std::make_shared<task_t<stateful::relocation_result_t>> (
          relocation.relocate (unit.front (), "none", {"target-owner", 9}, 1024 * 1024, {}, wire));
        finished = [moving] { return moving->await_ready (); };
        finish = [moving] { return moving->result ().value ().terminal; };
    } else {
        auto moving = std::make_shared<task_t<stateful::aggregate_relocation_result_t>> (
          relocation.relocate_aggregate (unit, "none", {"target-owner", 9}, 1024 * 1024, {}, wire));
        finished = [moving] { return moving->await_ready (); };
        finish = [moving] { return moving->result ().value ().terminal; };
    }
    ASSERT_TRUE (eventually ([&] { return sealed || finished (); }));
    ASSERT_TRUE (sealed) << "terminal " << static_cast<int> (finish ());
    ask_every_owner ("held");
    prepare.complete (result_t<void>::success ());
    if (!before_cutover) {
        ASSERT_TRUE (eventually ([&] { return cutover || finished (); }));
        ASSERT_TRUE (cutover) << "terminal " << static_cast<int> (finish ());
        ask_every_owner ("after-boundary");
        cut.complete (result_t<void>::success ());
    }
    EXPECT_EQ (finish (), before_cutover ? stateful::relocation_terminal_t::blocked
                          : outcome == stateful::relocation_authority_t::data_lost
                            ? stateful::relocation_terminal_t::data_lost
                            : stateful::relocation_terminal_t::recovery_required);
    ask_every_owner ("late");

    (void) pump_until ([&] {
        std::lock_guard lock (answers_mutex);
        return std::all_of (answers.begin (), answers.end (),
                            [] (const auto &entry) { return !entry.second.second.empty (); });
    });
    {
        std::lock_guard lock (answers_mutex);
        std::string wrong;
        for (const auto &[id, entry] : answers) {
            const auto &[request, received] = entry;
            if (received == std::vector<lost_answer_t>{framework_error_kind_t::unavailable})
                continue;
            wrong += " [" + request + ":";
            for (const auto &value : received)
                wrong += " " + (value ? std::to_string (static_cast<int> (*value)) : "completed");
            wrong += received.empty () ? " no answer]" : "]";
        }
        if (!wrong.empty ())
            ADD_FAILURE () << "requests that did not receive Unavailable once:" << wrong;
    }
    gate->cancel_pending ();
    gate->close ();
    gate->drain ();
    worker.request_stop ();
    worker.drain ();
    requester.close ();
    host->close ();
}

class lost_relocation_requests_t
    : public testing::TestWithParam<std::tuple<int, stateful::relocation_authority_t, bool>>
{
};

TEST_P (lost_relocation_requests_t, each_request_receives_unavailable_once)
{
    const auto [shape, outcome, before_cutover] = GetParam ();
    const stateful::object_ref_t actor{
      stateful::object_kind_t::actor, "lost-actor", 1, 1, "mesh", "source"};
    const stateful::object_ref_t user_spot{
      stateful::object_kind_t::user_spot, "lost-user-spot", 1, 1, "mesh", "source"};
    const stateful::object_ref_t instance_spot{
      stateful::object_kind_t::instance_spot, "lost-instance-spot", 1, 1, "mesh", "source"};
    const std::vector<std::vector<stateful::object_ref_t>> units{
      {actor}, {user_spot, actor}, {user_spot}, {instance_spot}};
    verify_lost_relocation_requests (units.at (shape), outcome, before_cutover);
}

std::string
lost_relocation_name (const testing::TestParamInfo<lost_relocation_requests_t::ParamType> &info)
{
    static constexpr const char *shapes[] = {"actor", "spot_wide_member", "user_spot",
                                             "instance_spot"};
    const auto [shape, outcome, before_cutover] = info.param;
    return std::string (shapes[shape])
           + (outcome == stateful::relocation_authority_t::data_lost ? "_data_lost"
                                                                     : "_lease_expired")
           + (before_cutover ? "_before_cutover" : "_after_cutover");
}

INSTANTIATE_TEST_SUITE_P (
  FrameworkRelocationSealContract,
  lost_relocation_requests_t,
  testing::Combine (testing::Range (0, 4),
                    testing::Values (stateful::relocation_authority_t::data_lost,
                                     stateful::relocation_authority_t::source_lease_expired),
                    testing::Bool ()),
  lost_relocation_name);
