/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/store_location_resolvers.hpp"

namespace zlink::framework::runtime
{

bool actor_location_observer_t::accepts (const actor_location_t &row)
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

store_location_resolvers_t::store_location_resolvers_t (
  location_repository_t &store,
  location_options_t options,
  std::shared_ptr<actor_location_observer_t> actor_locations,
  std::string actor_mesh_name) :
    _owned_reader (std::make_unique<live_location_reader_t> (store, options)),
    _store (_owned_reader.get ()),
    _options (std::move (options)),
    _actor_locations (std::move (actor_locations)),
    _actor_mesh_name (std::move (actor_mesh_name))
{
}

void store_location_resolvers_t::set_actor_mesh_name (std::string mesh_name)
{
    _lane.run ([&] { _actor_mesh_name = std::move (mesh_name); }).get ();
}

store_location_resolvers_t::store_location_resolvers_t (
  live_location_reader_t &store,
  location_options_t options,
  std::shared_ptr<actor_location_observer_t> actor_locations,
  std::string actor_mesh_name) :
    _store (&store),
    _options (std::move (options)),
    _actor_locations (std::move (actor_locations)),
    _actor_mesh_name (std::move (actor_mesh_name))
{
}


void store_location_resolvers_t::invalidate_spot_address (std::string_view spot_id)
{
    _lane
      .run ([&] {
          _spot_route_reads.erase (std::string (spot_id));
          _spot_routes.erase (std::string (spot_id));
      })
      .get ();
}

bool store_location_resolvers_t::invalidate_spot_address_if_matches (std::string_view spot_id,
                                                                     const spot_address_t &expected)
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

void store_location_resolvers_t::observe_authority_version (const authority_key_t &key,
                                                            std::optional<std::string> version)
{
    const auto identity = authority_key_codec_detail::decode_authority_key (key.value);
    if (!identity || identity->kind != 's')
        return;
    _lane
      .run ([&] {
          const auto &id = identity->object_id;
          if (const auto found = _spot_route_reads.find (id); found != _spot_route_reads.end ()) {
              auto &read = *found->second;
              if (!version || (read.version && read.version != version))
                  _spot_route_reads.erase (found);
              else
                  read.version = version;
          }
          const auto cached = _spot_routes.find (id);
          if (cached != _spot_routes.end ()
              && (!version
                  || route_cache_policy_t::is_higher_store_version (
                    cached->second.meta.store_version, *version)))
              _spot_routes.erase (cached);
      })
      .get ();
}

void store_location_resolvers_t::invalidate_all_routes_after_store_recovery ()
{
    _lane.run ([this] { invalidate_routes_after_recovery_owned (); }).get ();
}

task_t<void> store_location_resolvers_t::invalidate_all_routes_after_store_recovery_async ()
{
    return _lane.run_task ([this] { invalidate_routes_after_recovery_owned (); });
}


void store_location_resolvers_t::invalidate_actor_address (std::string_view actor_id)
{
    _lane.run ([&] { _actor_routes.erase (std::string (actor_id)); }).get ();
}

bool store_location_resolvers_t::invalidate_actor_address_if_matches (
  std::string_view actor_id, const spot_address_t &expected)
{
    return invalidate_actor_address_if_matches_async (std::string (actor_id), expected)
      .result ()
      .value ();
}

task_t<bool>
store_location_resolvers_t::invalidate_actor_address_if_matches_async (std::string actor_id,
                                                                       spot_address_t expected)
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


void store_location_resolvers_t::invalidate_routes_after_recovery_owned ()
{
    _spot_route_reads.clear ();
    _spot_routes.clear ();
    _actor_routes.clear ();
    ++_store_recovery_generation;
}

} // namespace zlink::framework::runtime
