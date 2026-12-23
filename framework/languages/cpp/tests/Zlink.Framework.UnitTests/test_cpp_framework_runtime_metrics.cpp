/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/spot_authority_fixture.hpp"
#include "../support/runtime_failure_fixture.hpp"
#include "../support/runtime_metric_contract.hpp"
#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/dispatch/completion_turn.hpp"
#include "runtime/locations/provider_location_repository.hpp"
#include "runtime/locations/provider_relocation_repository.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/spots/activation_admission.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include "runtime/stateful/public_host_runtime.hpp"
#include <future>
#include <zlink/framework.hpp>
#include <algorithm>
#include <cmath>
#include <iostream>
#include <latch>
#include <memory>
#include <string_view>
#include <thread>

namespace zlink::framework::runtime
{
struct state_lane_test_access_t
{
    static bool has_pending_work (state_lane_t &lane)
    {
        const std::lock_guard lock (lane._mailbox_mutex);
        return !lane._mailbox.empty ();
    }
};
} // namespace zlink::framework::runtime

namespace zlink::framework::runtime::stateful
{
struct stateful_object_runtime_test_access_t
{
    static state_lane_t &lane (stateful_object_runtime_t &objects) { return objects._lane; }

    static std::promise<void> hold_lane (stateful_object_runtime_t &objects)
    {
        std::promise<void> release;
        std::promise<void> entered;
        auto held = release.get_future ().share ();
        auto running = entered.get_future ();
        if (!objects._lane.try_post ([held, &entered] {
                entered.set_value ();
                held.wait ();
            }))
            throw std::runtime_error ("object lane is closed");
        running.wait ();
        return release;
    }
};
} // namespace zlink::framework::runtime::stateful

using namespace zlink::framework;
using namespace zlink::framework::runtime;
using namespace std::chrono_literals;
namespace
{
void require (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}
using tags_t = std::map<std::string, std::string>;
std::optional<double>
point (metric_test::provider_t &provider, const std::string &name, const tags_t &tags)
{
    const auto data = provider.collect ();
    metric_test::validate_metric_contract (data);
    for (const auto &metric : data) {
        if (metric.instrument_descriptor.name_ != name)
            continue;
        for (const auto &point : metric.point_data_attr_) {
            tags_t actual;
            for (const auto &[key, value] : point.attributes)
                actual.emplace (key, opentelemetry::nostd::get<std::string> (value));
            if (actual != tags)
                continue;
            if (const auto *gauge =
                  opentelemetry::nostd::get_if<metric_test::sdk::LastValuePointData> (
                    &point.point_data))
                return opentelemetry::nostd::get<double> (gauge->value_);
            if (const auto *sum =
                  opentelemetry::nostd::get_if<metric_test::sdk::SumPointData> (&point.point_data))
                return opentelemetry::nostd::get<double> (sum->value_);
            if (const auto *histogram =
                  opentelemetry::nostd::get_if<metric_test::sdk::HistogramPointData> (
                    &point.point_data))
                return static_cast<double> (histogram->count_);
        }
    }
    return std::nullopt;
}
void require_one_current_host_state (metric_test::provider_t &provider)
{
    double total = 0;
    const auto data = provider.collect ();
    metric_test::validate_metric_contract (data);
    for (const auto &metric : data) {
        if (metric.instrument_descriptor.name_ != "zlink.host.state")
            continue;
        for (const auto &point : metric.point_data_attr_) {
            const auto &gauge =
              opentelemetry::nostd::get<metric_test::sdk::LastValuePointData> (point.point_data);
            total += opentelemetry::nostd::get<double> (gauge.value_);
        }
    }
    require (total == 1, "host has more than one current state");
}
void host_close_does_not_wait_for_population_retirement ()
{
    metric_test::provider_t provider;
    const auto rid = zlink::routing_id_t::from ("population-close-node");
    auto node = std::make_shared<host::public_host_runtime_t> (
      host::host_options_t{test::runtime_failure_options (
        mesh::raw_mesh_node_options_t{.descriptor = {"population-close-mesh",
                                                     rid.to_bytes (),
                                                     1,
                                                     1,
                                                     "tcp://127.0.0.1:0",
                                                     {},
                                                     mesh::service_node_state_t::preparing}})});
    node->start ();
    (void) node
      ->create_reserved_actor_async ("player", {stateful::object_kind_t::actor, "actor", 1, 1,
                                                "population-close-mesh", rid.to_string ()})
      .result ()
      .value ();
    require (point (provider, "zlink.actor.count", {{"mesh_name", "population-close-mesh"}}) == 1,
             "host Actor population was not recorded");
    auto release = stateful::stateful_object_runtime_test_access_t::hold_lane (node->objects ());
    node->close ();
    release.set_value ();
    (void) node->objects ().find (stateful::object_kind_t::actor, "actor");
    require (point (provider, "zlink.actor.count", {{"mesh_name", "population-close-mesh"}}) == 0,
             "closed host retained its Actor population after the object lane drained");
}

void population_retirement_orders_after_pending_configuration ()
{
    metric_test::provider_t provider;
    stateful::stateful_object_runtime_t objects;
    objects.replace_placement_candidates ({{.mesh_name = "population-mesh",
                                            .node_id = "local-node",
                                            .stable_types = {"player"},
                                            .active_capacity = 1,
                                            .pending_capacity = 1}});
    const auto created = objects.begin_create ({.kind = stateful::object_kind_t::actor,
                                                .key = "actor",
                                                .stable_type = "player",
                                                .mesh_name = "population-mesh"});
    require (created.status == stateful::create_status_t::reserved, "Actor reservation failed");
    require (objects.commit_create (created.attempt) == stateful::stateful_error_t::none,
             "Actor commit failed");
    auto release = stateful::stateful_object_runtime_test_access_t::hold_lane (objects);
    auto configured = objects.configure_population_metrics ("population-mesh", provider.api ());
    auto retirement = objects.retire_population_metrics_async ();
    const bool ordered = retirement.wait_for (0ms) == std::future_status::timeout;
    release.set_value ();
    retirement.get ();
    configured.result ().value ();
    require (point (provider, "zlink.actor.count", {{"mesh_name", "population-mesh"}}) == 0,
             "retirement left a population counter from pending configuration");
    require (ordered, "retirement bypassed the pending object lane configuration");
}

void stopped_population_retirement ()
{
    metric_test::provider_t provider (false);
    completion_owner_t owner;
    auto objects = std::make_unique<stateful::stateful_object_runtime_t> ();
    objects->configure_population_metrics ("stopped-population", provider.api ())
      .result ()
      .value ();
    objects->replace_placement_candidates ({{.mesh_name = "stopped-population",
                                             .node_id = "node",
                                             .stable_types = {"player"},
                                             .active_capacity = 10,
                                             .pending_capacity = 10}});
    const auto created = objects->begin_create ({.kind = stateful::object_kind_t::actor,
                                                 .key = "actor",
                                                 .stable_type = "player",
                                                 .mesh_name = "stopped-population"});
    require (created.status == stateful::create_status_t::reserved, "Actor reservation failed");
    require (objects->commit_create (created.attempt) == stateful::stateful_error_t::none,
             "Actor commit failed");
    require (point (provider, "zlink.actor.count", {{"mesh_name", "stopped-population"}}) == 1,
             "Actor population was not recorded before owner shutdown");

    std::latch entered (1), release (1);
    auto &lane = stateful::stateful_object_runtime_test_access_t::lane (*objects);
    require (lane.try_post ([&] {
        entered.count_down ();
        release.wait ();
    }),
             "object lane is closed");
    entered.wait ();
    require (!state_lane_test_access_t::has_pending_work (lane),
             "unexpected work precedes population teardown");
    owner.close ();
    require (detail::completion_dispatcher_worker_count () == 0,
             "another completion owner masks stopped teardown");
    // Teardown must enqueue behind this accepted turn without borrowing a new
    // completion dispatcher. Only that enqueue releases the held predecessor.
    std::jthread unblock ([&] {
        while (!state_lane_test_access_t::has_pending_work (lane))
            std::this_thread::yield ();
        release.count_down ();
    });
    objects.reset ();
    unblock.join ();
    require (point (provider, "zlink.actor.count", {{"mesh_name", "stopped-population"}}) == 0,
             "stopped object teardown did not retire Actor population");
}

void activation_metrics_configured_once ()
{
    metric_test::provider_t provider;
    auto admission = std::make_shared<detail::activation_admission_t> ();
    admission->configure_metrics ("first-mesh", provider.api ());
    admission->configure_metrics ("second-mesh", provider.api ());
    require (admission->try_enter ("actor:test"), "activation was rejected");
    require (point (provider, "zlink.object.activation.active", {{"mesh_name", "first-mesh"}}) == 1,
             "reconfiguration replaced the activation callback owner");
    require (!point (provider, "zlink.object.activation.active", {{"mesh_name", "second-mesh"}}),
             "reconfiguration registered another callback");
    admission.reset ();
    metric_test::validate_metric_contract (provider.collect ());
}

void host_lifecycle ()
{
    metric_test::provider_t provider;
    auto app = app_t::create ();
    app.use_metric_provider (provider.api ());
    require (point (provider, "zlink.host.state", {{"state", "preparing"}}) == 1,
             "host Preparing state missing");
    const auto relocation = app.relocate ({}).result ().value ();
    require (relocation.outcome == relocation_outcome_t::blocked, "unstarted relocation result");
    require (point (provider, "zlink.host.relocation.blocked",
                    {{"mode", "planned_maintenance"}, {"reason", "runtime_not_ready"}})
               == 1,
             "host relocation blocker not recorded exactly once");
    const auto shutdown = app.shutdown (1s).result ().value ();
    require (shutdown.outcome == termination_outcome_t::stopped, "host shutdown failed");
    require (point (provider, "zlink.host.shutdown.duration", {{"outcome", "stopped"}}) == 1,
             "host shutdown duration missing");
    (void) app.shutdown (1s).result ().value ();
    for (unsigned i = 0; i != 2; ++i) {
        require (point (provider, "zlink.host.state", {{"state", "stopped"}}) == 1,
                 "Stopped state was not retained");
        require_one_current_host_state (provider);
        require (point (provider, "zlink.host.state", {{"state", "preparing"}}).value_or (0) == 0,
                 "departed Preparing state remained at one");
        require (point (provider, "zlink.host.shutdown.duration", {{"outcome", "stopped"}}) == 1,
                 "joined shutdown double counted");
    }
}

void serving_relocated_stopped ()
{
    metric_test::provider_t provider;
    auto app = app_t::create ();
    app.use_metric_provider (provider.api ());
    struct runner_t
    {
        app_t &app;
        std::thread thread;
        ~runner_t ()
        {
            app.stop ();
            if (thread.joinable ())
                thread.join ();
        }
    } runner{app, std::thread ([&] {
                 char program[] = "runtime-metrics";
                 char *arguments[] = {program, nullptr};
                 (void) app.run (1, arguments);
             })};
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    require (app.is_ready (), "host did not enter Serving");
    require (point (provider, "zlink.host.state", {{"state", "serving"}}) == 1,
             "Serving state missing");
    const auto relocated = app.relocate ({}).result ().value ();
    require (relocated.outcome == relocation_outcome_t::relocated, "empty host relocation failed");
    require (point (provider, "zlink.host.state", {{"state", "relocated"}}) == 1,
             "Relocated state missing");
    require_one_current_host_state (provider);
    require (point (provider, "zlink.host.state", {{"state", "serving"}}).value_or (0) == 0,
             "departed Serving state remained at one");
    require (point (provider, "zlink.host.relocation.duration",
                    {{"mode", "planned_maintenance"}, {"outcome", "relocated"}})
               == 1,
             "successful host relocation duration not recorded once");
    (void) app.shutdown (1s).result ().value ();
    require (point (provider, "zlink.host.state", {{"state", "stopped"}}) == 1,
             "Stopped state missing after active host shutdown");
}

class fault_store_t final : public location_store_t
{
  public:
    in_memory_location_store_t inner;
    bool fail_capacity = false;
    unsigned capacity_reads = 0;
    task_t<store_read_result_t> read (store_key_t key) override
    {
        return inner.read (std::move (key));
    }
    task_t<store_write_result_t> write (store_write_request_t request) override
    {
        return inner.write (std::move (request));
    }
    task_t<store_scan_result_t> scan (store_scan_request_t request) override
    {
        if (request.prefix.starts_with (std::string ("zlink:v12:capacity") + '\0')) {
            ++capacity_reads;
            if (fail_capacity)
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "injected capacity scan failure");
        }
        co_return co_await inner.scan (std::move (request));
    }
};
std::vector<std::byte> bytes (std::string_view text)
{
    return {reinterpret_cast<const std::byte *> (text.data ()),
            reinterpret_cast<const std::byte *> (text.data () + text.size ())};
}
void capacity_transitions ()
{
    metric_test::provider_t provider;
    fault_store_t store;
    auto monitoring = test::runtime_failure_monitoring ();
    provider_location_repository_t local (store, monitoring);
    local.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    // A second host writes the same Store, with its own repository cache.
    provider_location_repository_t remote (store);
    remote.configure_reclaim_margin (std::chrono::milliseconds::zero ());
    const auto owner = std::get<owner_lease_claimed_t> (
                         local.claim_owner_lease ("metrics-owner", 30s).result ().value ())
                         .token;
    mesh_node_descriptor_t descriptor;
    descriptor.mesh_name = "capacity-mesh";
    descriptor.rid = zlink::routing_id_t::from (std::string ("capacity-local"));
    descriptor.lifecycle_generation = descriptor.descriptor_revision = 1;
    descriptor.endpoint = "tcp://127.0.0.1:7001";
    descriptor.owner_id = owner.owner_id;
    descriptor.lease_generation = owner.lease_generation;
    descriptor.object_role = object_role_t::server;
    descriptor.state = framework_runtime_state_t::serving;
    descriptor.object_capabilities.push_back (
      {placement_object_kind_t::actor, "player", maintenance_policy_kind_t::recreate, false, 0});
    descriptor.capacity.actors.limit = 10;
    descriptor.capacity.spots.limit = 10;
    descriptor.object_capabilities.push_back (
      {placement_object_kind_t::user_spot, "room", maintenance_policy_kind_t::recreate, false, 0});
    descriptor.capacity.spot_types.push_back (
      {placement_object_kind_t::user_spot, "room", {0, 0, 7}});
    require (local.update_mesh_node (descriptor, location_write_intent_t::new_claim)
                 .result ()
                 .value ()
                 .status
               == location_write_status_t::stored,
             "descriptor publication failed");
    const tags_t labels{{"mesh_name", "capacity-mesh"}, {"capacity_scope", "actor"}};
    require (!point (provider, "zlink.object.capacity.active", labels),
             "unconfirmed capacity emitted");
    const auto reads_before_collection = store.capacity_reads;
    (void) provider.collect ();
    require (store.capacity_reads == reads_before_collection, "observable performed Store read");
    local.refresh_capacity_metrics (descriptor.mesh_name, descriptor.rid).result ().value ();
    require (store.capacity_reads == reads_before_collection + 1, "poll read more than once");
    require (point (provider, "zlink.object.capacity.active", labels) == 0,
             "empty capacity not confirmed");
    require (point (provider, "zlink.object.capacity.limit", labels) == 10,
             "capacity limit missing");
    object_reserve_request_t request;
    request.key = {placement_object_kind_t::actor, "metrics-actor"};
    request.intent.stable_type = "player";
    request.target = {descriptor.mesh_name, node_rid_t::from_string (descriptor.rid.to_string ()),
                      1, owner};
    request.creating_payload = bytes ("creating");
    request.capacity_bundle.actor_slots = 1;
    const auto reservation =
      std::get<object_reserved_t> (local.reserve (request).result ().value ());
    require (point (provider, "zlink.object.capacity.reserved", labels) == 1,
             "successful reservation CAS not observed");
    actor_authority_payload_t payload;
    payload.state = actor_authority_state_t::ready;
    payload.stable_type = "player";
    payload.actor_id = "metrics-actor";
    payload.current_spot_id = "entry";
    payload.current_spot_generation = 1;
    payload.current_spot_kind = actor_authority_spot_kind_t::entry;
    payload.owner_id = owner.owner_id;
    payload.owner_lease_generation = owner.lease_generation;
    payload.mesh_name = descriptor.mesh_name;
    payload.node_rid = request.target.node_rid;
    payload.node_generation = 1;
    require (
      std::holds_alternative<object_committed_t> (
        local.commit ({request.key, reservation.fence, encode_actor_authority_payload (payload)})
          .result ()
          .value ()),
      "capacity commit failed");
    require (point (provider, "zlink.object.capacity.active", labels) == 1,
             "commit active capacity missing");
    require (point (provider, "zlink.object.capacity.reserved", labels) == 0,
             "commit reservation retained");
    request.key.global_id = "metrics-remote-actor";
    (void) std::get<object_reserved_t> (remote.reserve (request).result ().value ());
    require (point (provider, "zlink.object.capacity.reserved", labels) == 0,
             "remote host changed local cache without poll");
    request.key = {placement_object_kind_t::user_spot, "metrics-remote-room"};
    request.intent.stable_type = "room";
    request.creating_payload = zlink::framework::test::spot_authority_fixture (request, true);
    request.capacity_bundle = {
      0, 1, spot_type_capacity_delta_t{placement_object_kind_t::user_spot, "room", 1}};
    (void) std::get<object_reserved_t> (remote.reserve (request).result ().value ());
    local.refresh_capacity_metrics (descriptor.mesh_name, descriptor.rid).result ().value ();
    require (point (provider, "zlink.object.capacity.reserved", labels) == 1,
             "next poll missed remote reservation");
    const tags_t typed{
      {"mesh_name", "capacity-mesh"}, {"spot_kind", "user"}, {"stable_type", "room"}};
    require (point (provider, "zlink.spot.type.capacity.active", typed) == 0,
             "typed active population incorrect");
    require (point (provider, "zlink.spot.type.capacity.reserved", typed) == 1,
             "typed reservation missing");
    require (point (provider, "zlink.spot.type.capacity.limit", typed) == 7, "typed limit missing");
    store.fail_capacity = true;
    const auto failed =
      local.refresh_capacity_metrics (descriptor.mesh_name, descriptor.rid).result ();
    require (!failed, "injected read failure was accepted");
    require (point (provider, "zlink.object.capacity.reserved", labels) == 1,
             "read failure erased last confirmed value");
    require (point (provider, "zlink.location.store.errors", {{"operation", "read"}}) == 1,
             "failed read was not counted exactly once");
}
class slow_erase_store_t final : public relocation_store_t
{
  public:
    task_completion_source_t<void> erased;
    task_t<blob_put_result_t>
    put (blob_reference_t, std::span<const std::byte>, std::chrono::milliseconds) override
    {
        throw std::logic_error ("put is not used");
    }
    task_t<blob_read_result_t> read (blob_reference_t) override
    {
        throw std::logic_error ("read is not used");
    }
    task_t<blob_renew_result_t> renew (blob_reference_t, std::chrono::milliseconds) override
    {
        throw std::logic_error ("renew is not used");
    }
    task_t<void> erase (blob_reference_t) override { return erased.task (); }
};
// Nothing waits for the removal of a stored first message, so its failure can arrive after the
// repository is gone. The memory is cleared to show a late access to the repository.
void removal_failure_after_the_repository_is_gone ()
{
    metric_test::provider_t provider;
    slow_erase_store_t store;
    const auto monitoring = test::runtime_failure_monitoring ();
    alignas (provider_relocation_repository_t)
      std::byte memory[sizeof (provider_relocation_repository_t)];
    auto *const repository = std::construct_at (
      reinterpret_cast<provider_relocation_repository_t *> (memory), store, monitoring);
    auto removal = repository->delete_relocation ("first-message");
    std::destroy_at (repository);
    std::ranges::fill (memory, std::byte{0});
    store.erased.complete (
      result_t<void>::failure (framework_error_kind_t::unavailable, "injected erase failure"));
    require (!removal.result (), "the failed removal was accepted");
    require (point (provider, "zlink.location.store.errors", {{"operation", "relocation_delete"}})
               == 1,
             "the late removal failure was not counted exactly once");
}
class unavailable_meter_provider_t final : public opentelemetry::metrics::MeterProvider
{
  public:
#if OPENTELEMETRY_ABI_VERSION_NO >= 2
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::Meter>
    GetMeter (opentelemetry::nostd::string_view,
              opentelemetry::nostd::string_view,
              opentelemetry::nostd::string_view,
              const opentelemetry::common::KeyValueIterable *) noexcept override
    {
        return {};
    }
    void RemoveMeter (opentelemetry::nostd::string_view,
                      opentelemetry::nostd::string_view,
                      opentelemetry::nostd::string_view) noexcept override
    {
    }
#else
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::Meter>
    GetMeter (opentelemetry::nostd::string_view,
              opentelemetry::nostd::string_view,
              opentelemetry::nostd::string_view) noexcept override
    {
        return {};
    }
#endif
};
void provider_failure_preserves_shutdown ()
{
    struct provider_scope_t
    {
        opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider> previous =
          opentelemetry::metrics::Provider::GetMeterProvider ();
        ~provider_scope_t () { opentelemetry::metrics::Provider::SetMeterProvider (previous); }
    } scope;
    mesh::raw_mesh_node_options_t options;
    options.descriptor.mesh_name = "unavailable-meter";
    options.descriptor.node_routing_id = {'m', 'e', 't', 'e', 'r'};
    options.descriptor.lifecycle_generation = options.descriptor.descriptor_revision = 1;
    options.descriptor.advertised_endpoint = "tcp://127.0.0.1:0";
    options.metric_channel_names = {"unavailable-channel"};
    zlink::framework::runtime::state_lane_t available_lane;
    mesh::service_topology_registry_t available (available_lane, options.descriptor,
                                                 options.metric_channel_names);
    const auto expected_missing = available.select ("unavailable-channel");
    require (!expected_missing, "missing channel unexpectedly selected a member");
    opentelemetry::metrics::Provider::SetMeterProvider (
      opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider> (
        std::static_pointer_cast<opentelemetry::metrics::MeterProvider> (
          std::make_shared<unavailable_meter_provider_t> ())));
    mesh::raw_mesh_node_owner_t node (test::runtime_failure_options (std::move (options)));
    node.start ();
    const auto missing = node.topology ().select ("unavailable-channel");
    require (!missing && missing.error_kind () == expected_missing.error_kind (),
             "unavailable meter changed the missing-member result");
    node.close ();
    auto app = app_t::create ();
    app.use_metric_provider (opentelemetry::metrics::Provider::GetMeterProvider ());
    require (app.shutdown (1s).result ().value ().outcome == termination_outcome_t::stopped,
             "unavailable meter changed host Shutdown result");
}

void contract_rejects_real_bad_label ()
{
    metric_test::provider_t provider;
    runtime_metrics_t metrics (test::runtime_failure_monitoring ());
    metrics.counter ("zlink.location.store.errors", "{error}", 1,
                     {{"operation", "not_an_operation"}});
    bool rejected = false;
    try {
        metric_test::validate_metric_contract (provider.collect ());
    }
    catch (const std::runtime_error &error) {
        rejected = std::string (error.what ()).find ("not_an_operation") != std::string::npos;
    }
    require (rejected, "contract accepted real invalid operation label");
    std::cout << "negative contract: rejected operation=not_an_operation\n";
}

void contract_rejects_wrong_metadata ()
{
    const auto rejects = [] (auto emit, const char *expected) {
        metric_test::provider_t provider;
        runtime_metrics_t metrics (test::runtime_failure_monitoring ());
        emit (metrics);
        try {
            metric_test::validate_metric_contract (provider.collect ());
        }
        catch (const std::runtime_error &error) {
            require (std::string (error.what ()).find (expected) != std::string::npos,
                     "contract rejected measurement for the wrong reason");
            return;
        }
        throw std::runtime_error ("contract accepted invalid metric metadata");
    };
    rejects (
      [] (auto &metrics) {
          metrics.counter ("zlink.location.store.errors", "s", 1, {{"operation", "read"}});
      },
      "metric unit:");
    rejects (
      [] (auto &metrics) {
          metrics.histogram ("zlink.location.store.errors", "{error}", 1, {{"operation", "read"}});
      },
      "metric kind:");
    rejects ([] (auto &metrics) { metrics.counter ("zlink.location.store.errors", "{error}", 1); },
             "missing metric label:");
    rejects (
      [] (auto &metrics) {
          metrics.counter ("zlink.location.store.errors", "{error}", 1,
                           {{"operation", "read"}, {"actor_id", "unbounded"}});
      },
      "metric label outside contract:");
    std::cout << "negative contract: rejected wrong unit, kind, missing and extra labels\n";
}
} // namespace
int main (int argc, char **argv)
{
    if (argc == 2 && std::string_view (argv[1]) == "--stopped-population-retirement") {
        stopped_population_retirement ();
        return 0;
    }
    completion_owner_t completion_owner;
    if (argc == 2 && std::string_view (argv[1]) == "--population-retirement") {
        population_retirement_orders_after_pending_configuration ();
        return 0;
    }
    try {
        host_close_does_not_wait_for_population_retirement ();
        population_retirement_orders_after_pending_configuration ();
        activation_metrics_configured_once ();
        host_lifecycle ();
        serving_relocated_stopped ();
        capacity_transitions ();
        removal_failure_after_the_repository_is_gone ();
        provider_failure_preserves_shutdown ();
        contract_rejects_real_bad_label ();
        contract_rejects_wrong_metadata ();
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
    std::cout << "host lifecycle, capacity transitions, negative metric contract passed\n";
}
