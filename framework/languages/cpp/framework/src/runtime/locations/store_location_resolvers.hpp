/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <runtime/locations/location_repository.hpp>

#include "runtime/execution/state_lane.hpp"
#include "runtime/locations/relocation_authority_payload.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_key_codec.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/spot_address_resolvers.hpp"

#include <zlink/framework/contracts/locations/resolvers.hpp>
#include <zlink/framework/contracts/locations/runtime_query.hpp>

#include <algorithm>
#include <chrono>
#include <map>
#include <memory>
#include <string_view>
#include <utility>

namespace zlink::framework::runtime
{

class actor_location_observer_t
{
  public:
    bool accepts (const actor_location_t &row)
    {
        return _lane
          .run ([&] {
              const auto key = location_key_codec_t::encode_actor_key (
                actor_location_key_t{row.mesh_name, row.actor_id});
              const auto version =
                std::pair{row.membership_epoch,
                          row.actor_ref ? row.actor_ref->object_generation () : std::uint64_t{0}};
              auto &observed = _generations[key];
              if (version < observed) {
                  return false;
              }
              observed = version;
              return row.actor_ref
                     && !::zlink::framework::detail::actor_ref_access_t::empty (*row.actor_ref);
          })
          .get ();
    }

  private:
    state_lane_t _lane;
    std::map<std::string, std::pair<std::uint64_t, std::uint64_t>> _generations;
};

class store_location_resolvers_t final : public spot_address_resolver_t,
                                         public actor_address_resolver_t,
                                         public location_readiness_t
{
    friend struct auto_connect_cache_test_access_t;

  public:
    explicit store_location_resolvers_t (
      location_repository_t &store,
      location_options_t options = {},
      std::shared_ptr<actor_location_observer_t> actor_locations =
        std::make_shared<actor_location_observer_t> (),
      std::string actor_mesh_name = {}) :
        _owned_reader (std::make_unique<live_location_reader_t> (store, options)),
        _store (_owned_reader.get ()),
        _options (std::move (options)),
        _actor_locations (std::move (actor_locations)),
        _actor_mesh_name (std::move (actor_mesh_name))
    {
    }

    void set_actor_mesh_name (std::string mesh_name)
    {
        _lane.run ([&] { _actor_mesh_name = std::move (mesh_name); }).get ();
    }

    explicit store_location_resolvers_t (
      live_location_reader_t &store,
      location_options_t options = {},
      std::shared_ptr<actor_location_observer_t> actor_locations =
        std::make_shared<actor_location_observer_t> (),
      std::string actor_mesh_name = {}) :
        _store (&store),
        _options (std::move (options)),
        _actor_locations (std::move (actor_locations)),
        _actor_mesh_name (std::move (actor_mesh_name))
    {
    }

    task_t<std::vector<mesh_node_descriptor_t>> list_live_mesh_nodes (std::string mesh_name)
    {
        try {
            std::vector<mesh_node_descriptor_t> descriptors;
            location_page_request_t page;
            do {
                auto current_result =
                  co_await await_result (_store->list_mesh_nodes (mesh_name, page));
                if (!current_result.has_value ()) {
                    co_return detail::propagate_failure<std::vector<mesh_node_descriptor_t>> (
                      current_result, "live MeshNode lookup failed");
                }
                auto current = std::move (current_result).value ();
                for (auto &descriptor : current.items) {
                    if (descriptor.state == framework_runtime_state_t::stopped
                        || descriptor.state == framework_runtime_state_t::error)
                        continue;
                    location_owner_token_t owner{descriptor.owner_id, descriptor.lease_generation};
                    if (co_await _store->owner_admission_lifetime (std::move (owner)))
                        descriptors.push_back (std::move (descriptor));
                }
                page.continuation_token = current.continuation_token;
            } while (page.continuation_token);
            co_return std::move (descriptors);
        }
        catch (const std::invalid_argument &error) {
            co_return result_t<std::vector<mesh_node_descriptor_t>>::failure (
              framework_error_kind_t::internal_failure, error.what ());
        }
    }

    task_t<std::optional<spot_address_t>> resolve_spot_address (std::string mesh_name,
                                                                std::string spot_id) override
    {
        return resolve_spot_address (std::move (mesh_name), std::move (spot_id), false);
    }

    task_t<std::optional<spot_address_t>>
    resolve_spot_address (std::string mesh_name, std::string spot_id, bool instance_intent) override
    {
        if (auto cached = cached_route (_spot_routes, spot_id)) {
            co_return std::optional<spot_address_t>{std::move (*cached)};
        }
        const auto read = std::make_shared<spot_route_read_t> ();
        _lane.run ([&] { _spot_route_reads[spot_id] = read; }).get ();
        const std::shared_ptr<void> finish_read (nullptr, [this, spot_id, read] (void *) {
            _lane
              .run ([&] {
                  const auto found = _spot_route_reads.find (spot_id);
                  if (found != _spot_route_reads.end () && found->second == read)
                      _spot_route_reads.erase (found);
              })
              .get ();
        });
        auto snapshot_read = co_await _store->read_authority (spot_authority_key (spot_id));
        if (const auto *snapshot = std::get_if<authority_snapshot_t> (&snapshot_read);
            instance_intent && snapshot
            && snapshot->allocation.object_kind == placement_object_kind_t::instance_spot
            && snapshot->allocation.state == placement_allocation_state_t::reserved
            && snapshot->pending_creation) {
            const auto &target = snapshot->allocation.target;
            if (co_await creation_target_is_live (target)) {
                spot_address_t address{
                  target.mesh_name,
                  zlink::routing_id_t::from (std::string (target.node_rid.value ())), spot_id,
                  snapshot->object_generation};
                address.node_generation = target.node_lifecycle_generation;
                address.store_version = snapshot->store_version;
                address.stable_type = snapshot->allocation.stable_type;
                address.authority_state = user_spot_authority_state_t::creating;
                co_return std::optional<spot_address_t>{std::move (address)};
            }
        }
        if (const auto authority =
              co_await admit_ready_authority (std::move (snapshot_read), false, instance_intent)) {
            const auto &snapshot = authority->snapshot;
            const auto projected_id = decode_spot_id (snapshot.payload);
            if (!projected_id || *projected_id != spot_id)
                co_return std::optional<spot_address_t>{};
            auto address = spot_address_t{snapshot.allocation.target.mesh_name,
                                          zlink::routing_id_t::from (std::string (
                                            snapshot.allocation.target.node_rid.value ())),
                                          *projected_id, snapshot.object_generation};
            address.node_generation = snapshot.allocation.target.node_lifecycle_generation;
            apply_authority (address, snapshot);
            if (snapshot.authority_owner_generation == 0) {
                address.stable_type = snapshot.allocation.stable_type;
                co_return std::optional<spot_address_t>{std::move (address)};
            }
            // Closing retains its exact owner route, but is never a Ready cache entry.
            const auto ready_user = decode_ready_user_spot_authority_payload (snapshot.payload);
            const auto instance = ready_user
                                    ? std::optional<instance_spot_authority_payload_t>{}
                                    : decode_instance_spot_authority_payload (snapshot.payload);
            address.authority_state =
              ready_user || (instance && instance->state == instance_spot_authority_state_t::ready)
                ? user_spot_authority_state_t::ready
                : user_spot_authority_state_t::closing;
            if (address.authority_state == user_spot_authority_state_t::ready)
                co_await cache_ready_route (_spot_routes, spot_id, address,
                                            authority->owner_admission_deadline, read);
            co_return std::optional<spot_address_t>{std::move (address)};
        }
        if (!mesh_name.empty ()) {
            const auto descriptors = co_await _store->list_mesh_nodes (mesh_name, {});
            const auto found =
              std::find_if (descriptors.items.begin (), descriptors.items.end (),
                            [&] (const mesh_node_descriptor_t &descriptor) {
                                return descriptor.entry_spot_id
                                       && *descriptor.entry_spot_id == spot_id
                                       && descriptor.state != framework_runtime_state_t::stopped
                                       && descriptor.state != framework_runtime_state_t::error;
                            });
            if (found != descriptors.items.end ())
                co_return std::optional<spot_address_t>{
                  spot_address_t{found->mesh_name,
                                 found->rid,
                                 spot_id,
                                 found->lifecycle_generation,
                                 {},
                                 0,
                                 0,
                                 {},
                                 found->lifecycle_generation}};
        }
        co_return std::optional<spot_address_t>{};
    }

    void invalidate_spot_address (std::string_view spot_id) override
    {
        _lane
          .run ([&] {
              _spot_route_reads.erase (std::string (spot_id));
              _spot_routes.erase (std::string (spot_id));
          })
          .get ();
    }

    bool invalidate_spot_address_if_matches (std::string_view spot_id,
                                             const spot_address_t &expected) override
    {
        return _lane
          .run ([&] {
              const auto found = _spot_routes.find (std::string (spot_id));
              if (found == _spot_routes.end ())
                  return false;
              const auto &cached = found->second.address;
              if (cached.spot_id != spot_id || cached.node_rid != expected.node_rid
                  || cached.node_generation != expected.node_generation
                  || cached.object_generation != expected.object_generation
                  || cached.authority_owner_generation != expected.authority_owner_generation
                  || (!expected.owner.owner_id.empty ()
                      && cached.owner.owner_id != expected.owner.owner_id)
                  || cached.owner.lease_generation != expected.owner.lease_generation)
                  return false;
              _spot_route_reads.erase (std::string (spot_id));
              _spot_routes.erase (found);
              return true;
          })
          .get ();
    }

    void observe_authority_version (const authority_key_t &key, std::optional<std::string> version)
    {
        const auto identity = authority_key_codec_detail::decode_authority_key (key.value);
        if (!identity || identity->kind != 's')
            return;
        _lane
          .run ([&] {
              const auto &id = identity->object_id;
              if (const auto found = _spot_route_reads.find (id);
                  found != _spot_route_reads.end ()) {
                  auto &read = *found->second;
                  if (!version || (read.version && read.version != version))
                      _spot_route_reads.erase (found);
                  else
                      read.version = version;
              }
              const auto cached = _spot_routes.find (id);
              if (cached != _spot_routes.end ()
                  && (!version || cached->second.address.store_version != *version))
                  _spot_routes.erase (cached);
          })
          .get ();
    }

    void invalidate_all_routes_after_store_recovery () override
    {
        _lane.run ([this] { invalidate_routes_after_recovery_owned (); }).get ();
    }

    task_t<void> invalidate_all_routes_after_store_recovery_async ()
    {
        return _lane.run_task ([this] { invalidate_routes_after_recovery_owned (); });
    }

    task_t<std::optional<spot_address_t>> resolve_actor_address (std::string actor_id) override
    {
        if (auto cached = cached_route (_actor_routes, actor_id)) {
            co_return std::optional<spot_address_t>{std::move (*cached)};
        }
        auto read = co_await _store->read_authority (actor_authority_key (actor_id));
        auto resolved = co_await project_actor_address (actor_id, std::move (read));
        if (!resolved)
            co_return std::optional<spot_address_t>{};
        co_await cache_ready_route (_actor_routes, actor_id, resolved->address,
                                    resolved->owner_admission_deadline);
        co_return std::optional<spot_address_t>{std::move (resolved->address)};
    }

    task_t<std::optional<spot_address_t>>
    resolve_actor_session_binding_address (actor_ref_t actor) override
    {
        const auto matches_actor = [&actor] (const spot_address_t &address) {
            return address.node_rid
                     == zlink::routing_id_t::from (std::string (actor.node_rid ().value ()))
                   && (actor.mesh_name ().empty () || address.mesh_name == actor.mesh_name ())
                   && address.authority_owner_generation != 0 && address.node_generation != 0
                   && address.owner.lease_generation > 0;
        };
        const auto actor_id = std::string (actor.actor_id ().value ());
        auto read = co_await _store->read_authority (actor_authority_key (actor_id));
        if (std::holds_alternative<authority_missing_t> (read)) {
            throw framework_exception_t (framework_error_kind_t::not_found,
                                         "Actor session binding authority was not found");
        }
        auto resolved = co_await project_actor_address (actor_id, std::move (read));
        if (resolved && resolved->address.object_generation != actor.object_generation ()) {
            throw framework_exception_t (
              framework_error_kind_t::invalid_operation,
              "Actor session binding ObjectGeneration differs from the current Actor");
        }
        if (!resolved || !matches_actor (resolved->address))
            co_return std::nullopt;
        co_await cache_ready_route (_actor_routes, actor_id, resolved->address,
                                    resolved->owner_admission_deadline);
        co_return std::optional<spot_address_t>{std::move (resolved->address)};
    }

    void invalidate_actor_address (std::string_view actor_id) override
    {
        _lane.run ([&] { _actor_routes.erase (std::string (actor_id)); }).get ();
    }

    bool invalidate_actor_address_if_matches (std::string_view actor_id,
                                              const spot_address_t &expected) override
    {
        return invalidate_actor_address_if_matches_async (std::string (actor_id), expected)
          .result ()
          .value ();
    }

    task_t<bool> invalidate_actor_address_if_matches_async (std::string actor_id,
                                                            spot_address_t expected) override
    {
        return _lane.run_task (
          [this, actor_id = std::move (actor_id), expected = std::move (expected)] {
              const auto found = _actor_routes.find (std::string (actor_id));
              if (found == _actor_routes.end ())
                  return false;
              const auto &cached = found->second.address;
              if (cached.node_rid != expected.node_rid
                  || cached.node_generation != expected.node_generation
                  || cached.object_generation != expected.object_generation
                  || cached.authority_owner_generation != expected.authority_owner_generation
                  || (!expected.owner.owner_id.empty ()
                      && cached.owner.owner_id != expected.owner.owner_id)
                  || cached.owner.lease_generation != expected.owner.lease_generation)
                  return false;
              _actor_routes.erase (found);
              return true;
          });
    }

    task_t<bool> is_peer_ready (std::string mesh_name,
                                location_role_t role,
                                std::optional<zlink::routing_id_t> node_rid = std::nullopt) override
    {
        auto descriptors = co_await await_result (list_live_mesh_nodes (std::move (mesh_name)));
        if (!descriptors || (role != location_role_t::router && role != location_role_t::spot))
            co_return false;
        co_return std::any_of (
          descriptors.value ().begin (), descriptors.value ().end (), [&] (const auto &descriptor) {
              return !node_rid || descriptor.rid.to_hex () == node_rid->to_hex ();
          });
    }

  private:
    void invalidate_routes_after_recovery_owned ()
    {
        _spot_route_reads.clear ();
        _spot_routes.clear ();
        _actor_routes.clear ();
        ++_store_recovery_generation;
    }

    struct ready_authority_t
    {
        authority_snapshot_t snapshot;
        std::optional<std::chrono::steady_clock::time_point> owner_admission_deadline;
    };

    struct resolved_actor_address_t
    {
        spot_address_t address;
        std::optional<std::chrono::steady_clock::time_point> owner_admission_deadline;
    };

    task_t<std::optional<resolved_actor_address_t>>
    project_actor_address (std::string actor_id, authority_read_result_t read)
    {
        const auto authority = co_await admit_ready_authority (std::move (read), true);
        if (!authority) {
            co_return std::optional<resolved_actor_address_t>{};
        }
        const auto &snapshot = authority->snapshot;
        const auto projection =
          decode_actor_authority_payload (snapshot.payload, snapshot.object_generation);
        if (!projection || projection->actor.actor_id ().value () != actor_id)
            co_return std::optional<resolved_actor_address_t>{};
        auto address = spot_address_t{
          snapshot.allocation.target.mesh_name,
          zlink::routing_id_t::from (std::string (snapshot.allocation.target.node_rid.value ())),
          projection->spot_id, projection->spot_generation};
        address.node_generation = snapshot.allocation.target.node_lifecycle_generation;
        apply_authority (address, snapshot);
        co_return std::optional<resolved_actor_address_t>{
          resolved_actor_address_t{std::move (address), authority->owner_admission_deadline}};
    }

    struct spot_route_read_t
    {
        std::optional<std::string> version;
    };

    struct cached_address_t
    {
        spot_address_t address;
        std::chrono::steady_clock::time_point expires_at;
        std::uint64_t store_recovery_generation = 0;
    };

    std::optional<spot_address_t> cached_route (std::map<std::string, cached_address_t> &routes,
                                                std::string_view key)
    {
        if (_options.route_cache_max_age <= std::chrono::milliseconds::zero ()) {
            return std::nullopt;
        }
        return _lane
          .run ([&] {
              const auto found = routes.find (std::string (key));
              if (found == routes.end ()) {
                  return std::optional<spot_address_t>{};
              }
              if (std::chrono::steady_clock::now () >= found->second.expires_at
                  || found->second.store_recovery_generation != _store_recovery_generation) {
                  routes.erase (found);
                  return std::optional<spot_address_t>{};
              }
              return std::optional<spot_address_t>{found->second.address};
          })
          .get ();
    }

    task_t<void> cache_ready_route (
      std::map<std::string, cached_address_t> &routes,
      std::string key,
      spot_address_t address,
      std::optional<std::chrono::steady_clock::time_point> owner_admission_deadline,
      std::shared_ptr<spot_route_read_t> read = {})
    {
        const auto max_age = _options.route_cache_max_age;
        if (max_age <= std::chrono::milliseconds::zero ()) {
            co_return;
        }
        const auto now = std::chrono::steady_clock::now ();
        if (address.store_version.empty () || address.object_generation == 0
            || address.authority_owner_generation == 0 || address.owner.owner_id.empty ()
            || address.owner.lease_generation <= 0) {
            co_return;
        }
        if (!owner_admission_deadline) {
            co_return;
        }
        const auto expires_at =
          std::min (now + std::chrono::duration_cast<std::chrono::steady_clock::duration> (max_age),
                    *owner_admission_deadline);
        if (expires_at <= now) {
            co_return;
        }
        _lane
          .run ([&] {
              if (read) {
                  const auto found = _spot_route_reads.find (key);
                  if (found == _spot_route_reads.end () || found->second != read
                      || (read->version && *read->version != address.store_version))
                      return;
              }
              routes.insert_or_assign (
                std::move (key), cached_address_t{address, expires_at, _store_recovery_generation});
          })
          .get ();
    }

    task_t<bool> creation_target_is_live (const object_creation_target_t &target)
    {
        // A reservation remains live up to lease expiry. Ready route admission
        // stops earlier at the fencing margin.
        if (!co_await _store->owner_available (target.owner))
            co_return false;
        const auto rid = zlink::routing_id_t::from (std::string (target.node_rid.value ()));
        location_page_request_t page;
        do {
            const auto descriptors =
              co_await _store->list_stored_mesh_nodes (target.mesh_name, page);
            if (std::any_of (descriptors.items.begin (), descriptors.items.end (),
                             [&] (const auto &descriptor) {
                                 return descriptor.rid == rid
                                        && descriptor.lifecycle_generation
                                             == target.node_lifecycle_generation;
                             }))
                co_return true;
            page.continuation_token = descriptors.continuation_token;
        } while (page.continuation_token);
        co_return false;
    }

    task_t<std::optional<ready_authority_t>>
    admit_ready_authority (authority_read_result_t read, bool actor, bool instance_intent = false)
    {
        auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        if (snapshot == nullptr)
            co_return std::nullopt;
        const auto expected_kind = snapshot->allocation.object_kind;
        if (snapshot->allocation.state != placement_allocation_state_t::active
            || (!actor && expected_kind != placement_object_kind_t::user_spot
                && expected_kind != placement_object_kind_t::instance_spot)) {
            co_return std::nullopt;
        }
        if (!actor)
            stateful::authority_relocation_payload_codec_t::project_application_payload (*snapshot);
        const auto owner_admission_lifetime =
          co_await _store->owner_admission_lifetime (snapshot->owner);
        const auto owner_admission_deadline =
          owner_admission_lifetime
            ? std::optional<std::chrono::steady_clock::time_point>{std::chrono::steady_clock::now ()
                                                                   + *owner_admission_lifetime}
            : std::nullopt;
        if (!owner_admission_lifetime) {
            const auto instance =
              instance_intent && !actor && expected_kind == placement_object_kind_t::instance_spot
                ? decode_instance_spot_authority_payload (snapshot->payload)
                : std::nullopt;
            if (instance && instance->state == instance_spot_authority_state_t::ready) {
                snapshot->store_version.clear ();
                snapshot->object_generation = 0;
                snapshot->authority_owner_generation = 0;
                snapshot->owner = {};
                co_return ready_authority_t{std::move (*snapshot), std::nullopt};
            }
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "Location authority owner lease is unavailable");
        }
        co_return ready_authority_t{std::move (*snapshot), owner_admission_deadline};
    }

    static void apply_authority (spot_address_t &address, const authority_snapshot_t &authority)
    {
        address.store_version = authority.store_version;
        address.object_generation = authority.object_generation;
        address.authority_owner_generation = authority.authority_owner_generation;
        address.owner = authority.owner;
    }

    static std::optional<std::string> decode_spot_id (const std::vector<std::byte> &payload)
    {
        if (const auto user = decode_direct_user_spot_authority_payload (payload);
            user
            && (user->state == user_spot_authority_state_t::ready
                || user->state == user_spot_authority_state_t::closing))
            return user->spot_id;
        if (const auto instance = decode_instance_spot_authority_payload (payload);
            instance && instance->state == instance_spot_authority_state_t::ready)
            return instance->spot_id;
        if (const auto closing = decode_instance_closing_state (payload))
            return closing->spot_id;
        return std::nullopt;
    }

    static std::string router_channel_for (const location_options_t &options,
                                           const std::string &mesh_name)
    {
        const auto found = options.spot_router_channels.find (mesh_name);
        return found == options.spot_router_channels.end () ? mesh_name : found->second;
    }

    std::string router_channel_for (const std::string &mesh_name) const
    {
        return router_channel_for (_options, mesh_name);
    }

    std::unique_ptr<live_location_reader_t> _owned_reader;
    live_location_reader_t *_store;
    location_options_t _options;
    std::shared_ptr<actor_location_observer_t> _actor_locations;
    std::string _actor_mesh_name;

    mutable state_lane_t _lane;
    std::map<std::string, std::shared_ptr<spot_route_read_t>> _spot_route_reads;
    std::map<std::string, cached_address_t> _spot_routes;
    std::map<std::string, cached_address_t> _actor_routes;
    std::uint64_t _store_recovery_generation = 0;
};

class store_location_runtime_query_t final : public location_runtime_query_t
{
  public:
    store_location_runtime_query_t (location_repository_t &store,
                                    location_runtime_t &runtime,
                                    const location_options_t &options,
                                    std::shared_ptr<actor_location_observer_t> actor_locations =
                                      std::make_shared<actor_location_observer_t> ()) :
        _owned_reader (std::make_unique<live_location_reader_t> (store, options)),
        _store (_owned_reader.get ()),
        _runtime (&runtime),
        _options (options),
        _actor_locations (std::move (actor_locations))
    {
    }

    store_location_runtime_query_t (live_location_reader_t &store,
                                    location_runtime_t &runtime,
                                    const location_options_t &options,
                                    std::shared_ptr<actor_location_observer_t> actor_locations =
                                      std::make_shared<actor_location_observer_t> ()) :
        _store (&store),
        _runtime (&runtime),
        _options (options),
        _actor_locations (std::move (actor_locations))
    {
    }

    task_t<location_runtime_status_t> get_status () override
    {
        location_runtime_status_t value;
        value.watch_enabled = false;
        value.polling_interval = _options.polling_interval;
        value.owner_lease_healthy = _runtime->owner_lease_healthy ();
        value.owner_lease_renewed_at = _runtime->owner_lease_renewed_at ();
        value.last_refresh_at = value.owner_lease_renewed_at;
        value.last_error = _runtime->last_error ();
        value.store_healthy = !value.last_error.has_value ();
        return completed (std::move (value));
    }

    task_t<location_page_t<location_topology_entry_t>>
    list_topology (location_topology_filter_t filter, location_page_request_t page = {}) override
    {
        auto rows = co_await _store->list_mesh_nodes (filter.mesh_name.value_or (""), {});
        std::vector<location_topology_entry_t> entries;
        entries.reserve (rows.items.size ());
        for (const auto &row : rows.items) {
            const auto state = topology_state (row.state);
            location_topology_entry_t entry{.mesh_name = row.mesh_name,
                                            .node_rid = row.rid,
                                            .endpoint = row.endpoint,
                                            .draining =
                                              row.state == framework_runtime_state_t::draining,
                                            .state = state,
                                            .updated_at = row.updated_at};
            if (matches (entry, filter))
                entries.push_back (std::move (entry));
        }
        co_return page_in_memory (std::move (entries), page);
    }

    task_t<location_page_t<location_service_summary_t>>
    list_service_summaries (location_service_summary_filter_t filter,
                            location_page_request_t page = {}) override
    {
        using summary_page_t = location_page_t<location_service_summary_t>;
        std::map<std::string, location_service_summary_t> grouped;
        location_page_request_t descriptor_page;
        do {
            auto listed = co_await await_result (
              _store->list_stored_mesh_nodes (filter.mesh_name.value_or (""), descriptor_page));
            if (!listed.has_value ())
                co_return detail::propagate_failure<summary_page_t> (
                  listed, "Location Store MeshNode lookup failed");
            auto descriptors = std::move (listed).value ();
            for (const auto &descriptor : descriptors.items) {
                /* Location runtime §7.4: the owner lease alone classifies a
                 * descriptor, and a lease lookup failure fails the query. */
                location_owner_token_t owner{descriptor.owner_id, descriptor.lease_generation};
                auto live = co_await await_result (_store->owner_available (std::move (owner)));
                if (!live.has_value ())
                    co_return detail::propagate_failure<summary_page_t> (
                      live, "Location Store owner lease lookup failed");
                auto &summary = grouped[descriptor.mesh_name];
                summary.mesh_name = descriptor.mesh_name;
                ++summary.total_count;
                if (live.value ())
                    ++summary.ready_count;
                else
                    ++summary.stopped_count;
                summary.last_updated_at = std::max (summary.last_updated_at, descriptor.updated_at);
            }
            descriptor_page.continuation_token = descriptors.continuation_token;
        } while (descriptor_page.continuation_token);
        std::vector<location_service_summary_t> result;
        result.reserve (grouped.size ());
        for (auto &[_, summary] : grouped) {
            result.push_back (std::move (summary));
        }
        co_return page_in_memory (std::move (result), page);
    }

    task_t<std::optional<location_object_entry_t>>
    find_actor_location (actor_id_t actor_id) override
    {
        return find_object (actor_authority_key (actor_id.value ()),
                            std::string (actor_id.value ()));
    }

    task_t<std::optional<location_object_entry_t>> find_spot_location (spot_id_t spot_id) override
    {
        zlink::framework::detail::require_spot_id (spot_id);
        auto key = spot_authority_key (spot_id);
        return find_object (std::move (key), std::move (spot_id));
    }

    task_t<location_page_t<location_object_entry_t>>
    list_object_locations (location_object_filter_t filter,
                           location_page_request_t page = {}) override
    {
        validate_page (page);
        if (filter.object_kind != location_object_kind_t::actor
            && filter.object_kind != location_object_kind_t::user_spot
            && filter.object_kind != location_object_kind_t::instance_spot) {
            throw std::invalid_argument ("location object kind is invalid");
        }
        return scan_object_locations (std::move (filter), std::move (page));
    }

  private:
    friend struct store_location_runtime_query_test_access_t;

    // Argument errors above throw at the call; the Store scan runs as a coroutine.
    task_t<location_page_t<location_object_entry_t>>
    scan_object_locations (location_object_filter_t filter, location_page_request_t page)
    {
        const auto authority_kind = filter.object_kind == location_object_kind_t::actor ? 'a' : 's';
        std::optional<authority_scan_cursor_t> cursor;
        if (page.continuation_token)
            cursor.emplace (*page.continuation_token);
        location_page_t<location_object_entry_t> output;
        output.items.reserve (static_cast<std::size_t> (page.page_size));
        std::vector<std::pair<std::optional<authority_scan_cursor_t>, std::size_t>> item_rows;
        const auto prefix = std::string (authority_key_codec_detail::prefix) + authority_kind + ":";
        std::size_t encoded_items_bytes = 0;
        do {
            const auto batch_cursor = cursor;
            const auto remaining = static_cast<std::size_t> (page.page_size) - output.items.size ();
            auto read = co_await _store->list_authorities (prefix, batch_cursor, remaining);
            const auto *stored_page = std::get_if<authority_page_t> (&read);
            if (stored_page == nullptr)
                co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                  "Location Store object scan cursor expired");
            std::size_t index = 0;
            for (; index < stored_page->items.size ()
                   && output.items.size () < static_cast<std::size_t> (page.page_size);
                 ++index) {
                const auto &item = stored_page->items[index];
                const auto decoded =
                  authority_key_codec_detail::decode_authority_key (item.key.value);
                if (!decoded || decoded->kind != authority_kind || !matches (item.snapshot, filter))
                    continue;
                auto projected = co_await project_object (decoded->object_id, item.snapshot);
                const auto entry_bytes = encoded_object_size (projected);
                const auto candidate_items_bytes = encoded_items_bytes + entry_bytes;
                const auto continuation =
                  stored_page->next_cursor
                    ? std::optional<std::string_view> (stored_page->next_cursor->encoded ())
                    : std::nullopt;
                if (!encoded_object_page_fits (candidate_items_bytes, output.items.size () + 1,
                                               continuation)) {
                    if (output.items.empty ())
                        co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                          "Location Store encoded object entry exceeds 4 MiB");
                    break;
                }
                output.items.push_back (std::move (projected));
                item_rows.emplace_back (batch_cursor, index + 1);
                encoded_items_bytes = candidate_items_bytes;
            }
            cursor = stored_page->next_cursor;
            if (index < stored_page->items.size ()) {
                if (index == 0)
                    cursor = batch_cursor;
                else {
                    auto consumed = co_await _store->list_authorities (prefix, batch_cursor, index);
                    const auto *consumed_page = std::get_if<authority_page_t> (&consumed);
                    if (consumed_page == nullptr)
                        co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                          "Location Store object scan cursor expired");
                    cursor = consumed_page->next_cursor;
                }
                while (!encoded_object_page_fits (
                  encoded_items_bytes, output.items.size (),
                  cursor ? std::optional<std::string_view> (cursor->encoded ()) : std::nullopt)) {
                    const auto entry_bytes = encoded_object_size (output.items.back ());
                    output.items.pop_back ();
                    encoded_items_bytes -= entry_bytes;
                    const auto [start, rows] = item_rows.back ();
                    item_rows.pop_back ();
                    if (output.items.empty ())
                        co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                          "Location Store encoded object entry exceeds 4 MiB");
                    if (rows == 1) {
                        cursor = start;
                        continue;
                    }
                    auto prior = co_await _store->list_authorities (prefix, start, rows - 1);
                    const auto *prior_page = std::get_if<authority_page_t> (&prior);
                    if (prior_page == nullptr)
                        co_return co_await unavailable<location_page_t<location_object_entry_t>> (
                          "Location Store object scan cursor expired");
                    cursor = prior_page->next_cursor;
                }
                break;
            }
        } while (output.items.size () < static_cast<std::size_t> (page.page_size) && cursor);
        if (cursor)
            output.continuation_token = std::string (cursor->encoded ());
        co_return std::move (output);
    }

    template <typename T> static task_t<T> completed (T value)
    {
        return task_t<T> (result_t<T>::success (std::move (value)));
    }

    std::unique_ptr<live_location_reader_t> _owned_reader;
    live_location_reader_t *_store;
    location_runtime_t *_runtime;
    location_options_t _options;
    std::shared_ptr<actor_location_observer_t> _actor_locations;

    task_t<std::optional<location_object_entry_t>> find_object (authority_key_t key,
                                                                std::string global_id)
    {
        auto read = co_await _store->read_authority (std::move (key));
        const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
        if (snapshot == nullptr)
            co_return std::optional<location_object_entry_t>{};
        auto projected = co_await project_object (std::move (global_id), *snapshot);
        co_return std::optional<location_object_entry_t>{std::move (projected)};
    }

    task_t<location_object_entry_t> project_object (std::string global_id,
                                                    authority_snapshot_t snapshot)
    {
        if (snapshot.allocation.state == placement_allocation_state_t::reserved) {
            co_return location_object_entry_t{.global_id = std::move (global_id),
                                              .object_generation = snapshot.object_generation,
                                              .mesh_name = snapshot.allocation.target.mesh_name,
                                              .node_rid = zlink::routing_id_t::from (std::string (
                                                snapshot.allocation.target.node_rid.value ())),
                                              .state = location_object_state_t::creating,
                                              .stable_type = snapshot.allocation.stable_type};
        }
        auto owner = co_await _store->owner_available (snapshot.owner);
        co_return location_object_entry_t{
          .global_id = std::move (global_id),
          .object_generation = snapshot.object_generation,
          .mesh_name = snapshot.allocation.target.mesh_name,
          .node_rid =
            zlink::routing_id_t::from (std::string (snapshot.allocation.target.node_rid.value ())),
          .state = owner ? location_object_state_t::ready : location_object_state_t::unavailable,
          .stable_type = snapshot.allocation.stable_type};
    }

    static std::size_t json_string_size (std::string_view value)
    {
        std::size_t bytes = value.size () + 2;
        for (const auto character : value) {
            const auto byte = static_cast<unsigned char> (character);
            if (byte == '"' || byte == '\\')
                ++bytes;
            else if (byte < 0x20)
                bytes +=
                  byte == '\b' || byte == '\t' || byte == '\n' || byte == '\f' || byte == '\r' ? 1
                                                                                               : 5;
        }
        return bytes;
    }

    static std::string_view object_state_name (location_object_state_t state)
    {
        switch (state) {
            case location_object_state_t::creating:
                return "creating";
            case location_object_state_t::ready:
                return "ready";
            case location_object_state_t::unavailable:
                return "unavailable";
        }
        return "unavailable";
    }

    static std::size_t encoded_object_size (const location_object_entry_t &entry)
    {
        const auto rid = entry.node_rid.to_string ();
        return std::string_view ("{\"globalId\":").size () + json_string_size (entry.global_id)
               + std::string_view (",\"objectGeneration\":").size ()
               + std::to_string (entry.object_generation).size ()
               + std::string_view (",\"meshName\":").size () + json_string_size (entry.mesh_name)
               + std::string_view (",\"nodeRid\":").size () + json_string_size (rid)
               + std::string_view (",\"state\":").size ()
               + json_string_size (object_state_name (entry.state))
               + std::string_view (",\"stableType\":").size ()
               + json_string_size (entry.stable_type) + 1;
    }

    static bool encoded_object_page_fits (std::size_t encoded_items_bytes,
                                          std::size_t item_count,
                                          std::optional<std::string_view> continuation_token)
    {
        return std::string_view ("{\"items\":[").size () + encoded_items_bytes
                 + (item_count == 0 ? 0 : item_count - 1)
                 + std::string_view ("],\"continuationToken\":").size ()
                 + (continuation_token ? json_string_size (*continuation_token) : 4) + 1
               <= 4u * 1024u * 1024u;
    }

    static bool matches (const authority_snapshot_t &snapshot,
                         const location_object_filter_t &filter)
    {
        const auto expected_kind = [&] {
            switch (filter.object_kind) {
                case location_object_kind_t::actor:
                    return placement_object_kind_t::actor;
                case location_object_kind_t::user_spot:
                    return placement_object_kind_t::user_spot;
                case location_object_kind_t::instance_spot:
                    return placement_object_kind_t::instance_spot;
            }
            return placement_object_kind_t::actor;
        }();
        return snapshot.allocation.object_kind == expected_kind
               && (!filter.stable_type || snapshot.allocation.stable_type == *filter.stable_type)
               && (!filter.mesh_name || snapshot.allocation.target.mesh_name == *filter.mesh_name);
    }

    static void validate_page (const location_page_request_t &page)
    {
        if (page.page_size < 1 || page.page_size > location_page_item_limit)
            throw std::invalid_argument ("location query page size must be between 1 and 1000");
    }

    template <typename T> static task_t<T> unavailable (std::string message)
    {
        return task_t<T> (
          result_t<T>::failure (framework_error_kind_t::unavailable, std::move (message)));
    }

    static bool matches (const location_topology_entry_t &entry,
                         const location_topology_filter_t &filter)
    {
        return (!filter.mesh_name || entry.mesh_name == *filter.mesh_name)
               && (!filter.node_rid || entry.node_rid == *filter.node_rid)
               && (!filter.state || entry.state == *filter.state);
    }

    static location_topology_state_t topology_state (framework_runtime_state_t state)
    {
        switch (state) {
            case framework_runtime_state_t::serving:
            case framework_runtime_state_t::draining:
                return location_topology_state_t::ready;
            case framework_runtime_state_t::stopped:
                return location_topology_state_t::stopped;
            case framework_runtime_state_t::error:
                return location_topology_state_t::error;
            default:
                return location_topology_state_t::discovered;
        }
    }

    template <typename T>
    static location_page_t<T> page_in_memory (std::vector<T> entries,
                                              const location_page_request_t &page)
    {
        location_page_t<T> result;
        const auto offset = page.continuation_token ? parse_offset (*page.continuation_token) : 0;
        const auto page_size =
          page.page_size > 0 ? static_cast<std::size_t> (page.page_size) : entries.size ();
        for (std::size_t i = offset; i < entries.size () && result.items.size () < page_size; ++i) {
            result.items.push_back (std::move (entries[i]));
        }
        const auto next = offset + result.items.size ();
        if (next < entries.size ()) {
            result.continuation_token = std::to_string (next);
        }
        return result;
    }

    static std::size_t parse_offset (const std::string &value)
    {
        try {
            return static_cast<std::size_t> (std::stoull (value));
        }
        catch (...) {
            return 0;
        }
    }
};

} // namespace zlink::framework::runtime
