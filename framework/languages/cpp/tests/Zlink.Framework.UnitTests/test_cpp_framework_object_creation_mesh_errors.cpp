/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/host/app_internal.hpp"
#include "runtime/locations/in_memory_location_store.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_host_service.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"

#include <zlink/framework.hpp>

#include "../support/instance_spot_activation_messages.hpp"
#include "../support/owner_lease_options.hpp"
#include "../support/require.hpp"
#include "../support/spot_authority_fixture.hpp"

#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace zlink::framework::runtime
{
struct object_creation_mesh_error_test_access_t
{
    static void configure_store (mesh_node_host_service_t &service, bool configured)
    {
        if (configured)
            service._location_store = std::make_shared<in_memory_location_repository_t> ();
    }

    static auto select_object_mesh (const mesh_node_host_service_t &service,
                                    const std::optional<std::string> &mesh_name)
    {
        return service.select_object_mesh (mesh_name);
    }

    static task_t<spot_create_result_t> create_user_spot (mesh_node_host_service_t &service,
                                                          bool exclusive,
                                                          std::optional<std::string> mesh_name,
                                                          std::optional<spot_id_t> spot_id)
    {
        return service.create_user_spot (exclusive, std::move (spot_id), "test-spot",
                                         std::move (mesh_name), std::nullopt,
                                         std::chrono::milliseconds (10));
    }

    static task_t<actor_create_result_t> create_actor (mesh_node_host_service_t &service,
                                                       bool get_or_create,
                                                       std::optional<std::string> mesh_name)
    {
        auto actors = service.actor_manager ();
        auto call = get_or_create ? actors.get_or_create (actor_id_t ("test-actor"), "test-actor")
                                  : actors.create (actor_id_t ("test-actor"), "test-actor");
        if (mesh_name)
            call.in_mesh (std::move (*mesh_name));
        return call.async ();
    }
};
} // namespace zlink::framework::runtime

namespace zlink::framework::test::m6a
{
namespace
{
using runtime::object_creation_mesh_error_test_access_t;

struct mesh_spec_t
{
    std::string name;
    object_role_t role = object_role_t::none;
};

std::unique_ptr<runtime::mesh_node_host_service_t>
make_service (const std::vector<mesh_spec_t> &meshes, bool with_store)
{
    zlink_builder_t builder;
    for (const auto &spec : meshes) {
        auto mesh = builder.add_route_mesh (spec.name);
        mesh.set_object_role (spec.role).listen ("tcp://127.0.0.1:0");
    }
    auto registrations = detail::mesh_node_runtime_t::registrations (builder);
    static std::vector<std::unique_ptr<serializer_registry_t>> serializer_owners;
    serializer_owners.push_back (std::make_unique<serializer_registry_t> ());
    auto &serializers = *serializer_owners.back ();
    static std::vector<std::unique_ptr<detail::app_state_t>> app_state_owners;
    app_state_owners.push_back (std::make_unique<detail::app_state_t> ());
    auto &app_state = *app_state_owners.back ();
    app_state.runtime_state.store (framework_runtime_state_t::serving, std::memory_order_release);
    auto service = std::make_unique<runtime::mesh_node_host_service_t> (
      std::make_shared<runtime::runtime_failure_collector_t> (), std::move (registrations),
      serializers, dispatch_options_t{}, std::shared_ptr<runtime::listener_status_registry_t>{},
      std::shared_ptr<runtime::application_job_queue_t>{}, app_state.status_access);
    object_creation_mesh_error_test_access_t::configure_store (*service, with_store);
    return service;
}

template <typename Result> void assert_error (task_t<Result> task, framework_error_kind_t expected)
{
    const auto result = std::move (task).result ();
    require (!result);
    require (result.error_kind () == expected);
}

void assert_create_variants (runtime::mesh_node_host_service_t &service,
                             std::optional<std::string> mesh_name,
                             framework_error_kind_t expected)
{
    assert_error (object_creation_mesh_error_test_access_t::create_user_spot (
                    service, true, mesh_name, std::nullopt),
                  expected);
    assert_error (object_creation_mesh_error_test_access_t::create_user_spot (
                    service, false, mesh_name, spot_id_t ("test-spot")),
                  expected);
    assert_error (
      object_creation_mesh_error_test_access_t::create_actor (service, false, mesh_name), expected);
    assert_error (object_creation_mesh_error_test_access_t::create_actor (service, true, mesh_name),
                  expected);
}

class creation_actor_t final : public actor_t
{
  public:
    explicit creation_actor_t (actor_context_t context) : _context (std::move (context)) {}
    actor_context_t &context () noexcept override { return _context; }
    const actor_context_t &context () const noexcept override { return _context; }

  private:
    actor_context_t _context;
};

class creation_factory_t final : public actor_factory_t<creation_actor_t>
{
  public:
    task_t<std::shared_ptr<creation_actor_t>> create (actor_context_t context,
                                                      std::stop_token) override
    {
        co_return std::make_shared<creation_actor_t> (std::move (context));
    }
};

class creation_entry_t final : public entry_spot_t<creation_actor_t>
{
  public:
    explicit creation_entry_t (entry_spot_context_t context) : _context (std::move (context)) {}
    entry_spot_context_t &context () noexcept override { return _context; }
    const entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override {}
    task_t<void> on_actor_joined (creation_actor_t &) override { co_return; }
    task_t<void> on_leave_actor (creation_actor_t &) override { co_return; }

  private:
    entry_spot_context_t _context;
};

class creation_spot_t final : public spot_t<creation_actor_t>
{
  public:
    explicit creation_spot_t (spot_context_t context) : _context (std::move (context)) {}
    spot_context_t &context () noexcept override { return _context; }
    const spot_context_t &context () const noexcept override { return _context; }
    void configure () override {}
    task_t<spot_actor_join_result_t> on_actor_join (std::string_view, const message_t &) override
    {
        co_return spot_actor_join_result_t::reject ();
    }
    task_t<void> on_actor_joined (creation_actor_t &) override { co_return; }
    task_t<void> on_leave_actor (creation_actor_t &) override { co_return; }

  private:
    spot_context_t _context;
};

class placement_store_t final : public runtime::in_memory_location_repository_t
{
  public:
    task_t<object_reserve_result_t> reserve_core (object_reserve_request_t request,
                                                  std::stop_token cancellation) override
    {
        if (request.operation) {
            std::lock_guard lock (mutex);
            sources.emplace_back (request.operation->source_node_rid.value ());
        }
        return runtime::in_memory_location_repository_t::reserve_core (std::move (request),
                                                                       cancellation);
    }

    std::mutex mutex;
    std::vector<std::string> sources;
};

void verify_ended_type_mismatch (location_repository_t &store, route_client_t &client)
{
    using namespace std::chrono_literals;
    using namespace framework_instance_spot_activation_fixture;
    const auto owner =
      std::get<owner_lease_claimed_t> (store.claim_owner_lease ("previous", 60s).result ().value ())
        .token;
    mesh_node_descriptor_t node;
    node.mesh_name = "absent";
    node.rid = zlink::routing_id_t::from ("previous-node");
    node.lifecycle_generation = 1;
    node.descriptor_revision = 1;
    node.endpoint = "tcp://127.0.0.1:7101";
    node.security_identity = "previous-node";
    node.owner_id = owner.owner_id;
    node.lease_generation = owner.lease_generation;
    node.object_role = object_role_t::server;
    node.state = framework_runtime_state_t::serving;
    constexpr auto kind = placement_object_kind_t::instance_spot;
    node.object_capabilities.push_back (
      {kind, "previous-room", maintenance_policy_kind_t::disabled, false, 1});
    node.capacity.spot_types.push_back ({kind, "previous-room", {0, 0, 1}});
    require (
      store.update_mesh_node (node, location_write_intent_t::new_claim).result ().value ().status
      == location_write_status_t::stored);
    object_reserve_request_t request;
    request.key = {kind, "ended-room"};
    request.intent.stable_type = "previous-room";
    request.target = {node.mesh_name, node_rid_t::from_string (node.rid.to_string ()),
                      node.lifecycle_generation, owner};
    request.creating_payload = spot_authority_fixture (request, true);
    request.capacity_bundle = {0, 1, spot_type_capacity_delta_t{kind, "previous-room", 1}};
    const auto reserved = std::get<object_reserved_t> (store.reserve (request).result ().value ());
    const auto committed =
      store.commit ({request.key, reserved.fence, spot_authority_fixture (request, false)})
        .result ()
        .value ();
    require (std::holds_alternative<object_committed_t> (committed));
    require (std::holds_alternative<owner_lease_released_t> (
      store.release_owner_lease (owner).result ().value ()));

    const auto reply = client.request_to_spot ("ended-room", traced_request_t{1})
                         .instance_spot ("room")
                         .async<traced_reply_t> ()
                         .result ();
    require (!reply);
    if (reply.error_kind () != framework_error_kind_t::type_mismatch)
        throw std::runtime_error (std::string ("Expected TypeMismatch, got ")
                                  + reply.error ()->what ());
}

void verify_missing_placement (const std::vector<mesh_spec_t> &meshes,
                               std::optional<std::string> mesh_name,
                               framework_error_kind_t expected,
                               std::optional<std::string> expected_source = {})
{
    using namespace std::chrono_literals;
    using namespace framework_instance_spot_activation_fixture;
    auto app = app_t::create ();
    auto &options = app.add_zlink_framework ();
    options.configure_locations ().owner_lease_renew_interval = 10ms;
    options.configure_locations ().owner_lease_fencing_margin =
      zlink::framework::test::short_owner_lease_fencing_margin;
    options.configure_locations ().polling_interval = 10ms;
    options.add_location_store (std::make_shared<runtime::in_memory_location_store_t> ());
    auto store = std::make_shared<placement_store_t> ();
    app.advanced ().services ().add_factory<location_repository_t> (
      [store] (service_provider_t &) {
          return std::static_pointer_cast<location_repository_t> (store);
      },
      service_lifetime_t::singleton);
    for (const auto &spec : meshes) {
        auto mesh = options.add_route_mesh (spec.name);
        mesh.set_object_role (spec.role)
          .set_routing_id (zlink::routing_id_t::from (spec.name))
          .listen ("tcp://127.0.0.1:0");
        if (spec.role == object_role_t::server) {
            mesh
              .add_instance_spot_factory<traced_instance_spot_t> (
                "room",
                [] (instance_spot_context_t context) {
                    return std::make_shared<traced_instance_spot_t> (std::move (context));
                },
                [] (auto &factory) { factory.disable_relocation (); })
              .add_spot_factory<creation_spot_t> (
                "user-room",
                [] (spot_context_t context) {
                    return std::make_shared<creation_spot_t> (std::move (context));
                },
                [] (auto &factory) { factory.disable_relocation (); })
              .add_entry_spot<creation_entry_t> ([] (entry_spot_context_t context) {
                  return std::make_shared<creation_entry_t> (std::move (context));
              })
              .add_actor_factory<creation_actor_t, creation_factory_t> (
                "actor", std::make_shared<creation_factory_t> (),
                [] (auto &factory) { factory.recreate_on_relocation (); });
        }
    }
    std::thread host ([&] { app.run (0, nullptr); });
    const auto cleanup =
      std::unique_ptr<app_t, std::function<void (app_t *)>> (&app, [&] (auto *running) {
          running->stop ();
          host.join ();
      });
    const auto deadline = std::chrono::steady_clock::now () + 5s;
    while (!app.is_ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    require (app.is_ready ());
    auto provider = app.advanced ().services ().build_provider ();
    auto &client = provider.get_required<route_client_t> ();
    auto request = client.request_to_spot ("missing-room", traced_request_t{1});
    request.instance_spot ("room");
    if (mesh_name)
        request.in_mesh (*mesh_name);
    const auto reply = request.async<traced_reply_t> ().result ();
    if (!expected_source) {
        require (!reply);
        require (reply.error_kind () == expected);
        if (mesh_name)
            require (std::string_view (reply.error ()->what ())
                       .find ("The selected object Mesh is not registered")
                     != std::string_view::npos);
        return;
    }
    if (!reply)
        throw std::runtime_error (reply.error ()->what ());
    require (reply.value ().value == 2);
    verify_ended_type_mismatch (*store, client);
    {
        auto actor =
          provider.get_required<actor_manager_t> ().create (actor_id_t ("actor-a"), "actor");
        auto spot = provider.get_required<spot_manager_t> ().create ("user-room");
        if (mesh_name) {
            actor.in_mesh (*mesh_name);
            spot.in_mesh (*mesh_name);
        }
        const auto created_actor = actor.async ().result ();
        if (!created_actor)
            throw std::runtime_error (created_actor.error ()->what ());
        const auto created_spot = spot.async ().result ();
        if (!created_spot)
            throw std::runtime_error (created_spot.error ()->what ());
        std::lock_guard lock (store->mutex);
        require (store->sources == std::vector<std::string> ({*expected_source, *expected_source}));
    }
}
} // namespace

void verify_object_creation_mesh_configuration_errors ()
{
    using enum object_role_t;
    using enum framework_error_kind_t;

    auto missing_store = make_service ({{"object", client}}, false);
    assert_create_variants (*missing_store, std::nullopt, not_configured);

    auto no_object_mesh = make_service ({{"route-only", none}}, true);
    const auto no_object_selection =
      object_creation_mesh_error_test_access_t::select_object_mesh (*no_object_mesh, std::nullopt);
    require (!no_object_selection);
    require (no_object_selection.error_kind () == not_configured);
    const auto missing_in_empty_object_set =
      object_creation_mesh_error_test_access_t::select_object_mesh (*no_object_mesh, "missing");
    require (!missing_in_empty_object_set);
    require (missing_in_empty_object_set.error_kind () == not_found);
    assert_create_variants (*no_object_mesh, std::nullopt, not_configured);
    assert_create_variants (*no_object_mesh, "missing", not_found);

    auto no_meshes = make_service ({}, true);
    assert_create_variants (*no_meshes, std::nullopt, not_configured);
    assert_create_variants (*no_meshes, "missing", not_found);
    auto actors = no_meshes->actor_manager ();
    assert_error (actors.create (actor_id_t ("async-create"), "test-actor").async (),
                  not_configured);
    assert_error (actors.get_or_create (actor_id_t ("async-get-or-create"), "test-actor").async (),
                  not_configured);

    auto multiple_object_meshes =
      make_service ({{"object-a", client}, {"object-b", server}, {"route-only", none}}, true);
    const auto multiple_selection = object_creation_mesh_error_test_access_t::select_object_mesh (
      *multiple_object_meshes, std::nullopt);
    require (!multiple_selection);
    require (multiple_selection.error_kind () == invalid_operation);
    assert_create_variants (*multiple_object_meshes, std::nullopt, invalid_operation);
    assert_create_variants (*multiple_object_meshes, "missing", not_found);
    assert_create_variants (*multiple_object_meshes, "route-only", not_found);

    const std::vector<mesh_spec_t> mixed{{"route-only", none}, {"object", client}};
    auto single_object_with_route = make_service (mixed, true);
    const auto selected = object_creation_mesh_error_test_access_t::select_object_mesh (
      *single_object_with_route, std::nullopt);
    require (static_cast<bool> (selected));
    require (static_cast<bool> (selected.value ()));
    require (selected.value ()->mesh_name () == "object");
    const auto selected_explicit = object_creation_mesh_error_test_access_t::select_object_mesh (
      *single_object_with_route, "object");
    require (selected_explicit && selected_explicit.value ());
    require (selected_explicit.value ()->mesh_name () == "object");
    const auto selected_from_multiple =
      object_creation_mesh_error_test_access_t::select_object_mesh (*multiple_object_meshes,
                                                                    "object-b");
    require (selected_from_multiple && selected_from_multiple.value ());
    require (selected_from_multiple.value ()->mesh_name () == "object-b");
    assert_create_variants (*single_object_with_route, "missing", not_found);
    assert_create_variants (*single_object_with_route, "route-only", not_found);

    auto route_only_only = make_service ({{"route-only", none}}, true);
    const auto route_only_selection =
      object_creation_mesh_error_test_access_t::select_object_mesh (*route_only_only, std::nullopt);
    require (!route_only_selection);
    require (route_only_selection.error_kind () == not_configured);

    auto multiple_with_route =
      make_service ({{"object-a", client}, {"object-b", server}, {"route-only", none}}, true);
    assert_create_variants (*multiple_with_route, std::nullopt, invalid_operation);

    verify_missing_placement (mixed, "route-only", not_found);
    verify_missing_placement ({{"route-only", none}, {"object", server}}, std::nullopt, not_found,
                              "object");

    verify_missing_placement ({{"route-only", none}}, std::nullopt, not_configured);
    const std::vector<mesh_spec_t> multiple{
      {"route-only", none}, {"object-a", client}, {"object-b", server}};
    verify_missing_placement (multiple, std::nullopt, invalid_operation);
    verify_missing_placement (multiple, "object-b", not_found, "object-b");
}
} // namespace zlink::framework::test::m6a
