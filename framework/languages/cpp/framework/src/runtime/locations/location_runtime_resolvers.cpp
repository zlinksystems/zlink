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
  std::shared_ptr<actor_location_observer_t> actor_locations) :
    _owned_reader (std::make_unique<live_location_reader_t> (store, options)),
    _store (_owned_reader.get ()),
    _options (std::move (options)),
    _actor_locations (std::move (actor_locations))
{
}

store_location_resolvers_t::store_location_resolvers_t (
  live_location_reader_t &store,
  location_options_t options,
  std::shared_ptr<actor_location_observer_t> actor_locations) :
    _store (&store), _options (std::move (options)), _actor_locations (std::move (actor_locations))
{
}

store_location_resolvers_t::~store_location_resolvers_t ()
{
    std::vector<std::shared_ptr<spot_in_flight_read_t>> pending;
    _lane
      .run ([&] {
          for (auto &[key, state] : _spot_in_flight) {
              (void) key;
              for (auto &entry : state.active) {
                  if (entry)
                      pending.push_back (std::move (entry));
              }
          }
          _spot_in_flight.clear ();
      })
      .get ();
    for (auto &entry : pending) {
        if (entry && entry->completion) {
            entry->completion->complete (
              result_t<spot_in_flight_outcome_t>::success (spot_in_flight_outcome_t{
                false, std::nullopt,
                result_t<std::optional<spot_address_t>>::failure (
                  framework_error_kind_t::shutting_down, "location resolver is shutting down")}));
        }
    }
}

void store_location_resolvers_t::detach_spot_in_flight_owned (std::string_view spot_id,
                                                              bool mark_superseded)
{
    const auto it = _spot_in_flight.find (spot_id);
    if (it == _spot_in_flight.end ())
        return;
    it->second.joinable.reset ();
    if (mark_superseded) {
        for (auto &entry : it->second.active) {
            if (entry)
                entry->superseded = true;
        }
    }
    if (it->second.active.empty ())
        _spot_in_flight.erase (it);
}

void store_location_resolvers_t::detach_spot_in_flight_on_observation_owned (
  std::string_view spot_id, const std::optional<std::string> &version)
{
    const auto it = _spot_in_flight.find (spot_id);
    if (it == _spot_in_flight.end ())
        return;
    if (!version) {
        it->second.joinable.reset ();
        for (auto &entry : it->second.active) {
            if (entry)
                entry->superseded = true;
        }
        return;
    }
    for (auto &entry : it->second.active) {
        if (!entry)
            continue;
        if (!entry->observed_version) {
            entry->observed_version = *version;
            entry->externally_observed = true;
        } else if (!route_cache_policy_t::store_versions_equal (*entry->observed_version,
                                                                *version)) {
            entry->superseded = true;
            if (it->second.joinable == entry)
                it->second.joinable.reset ();
        }
    }
}

void store_location_resolvers_t::finish_spot_in_flight_owned (
  const std::shared_ptr<spot_in_flight_read_t> &entry)
{
    if (!entry)
        return;
    const auto it = _spot_in_flight.find (entry->spot_id);
    if (it == _spot_in_flight.end ())
        return;
    if (it->second.joinable == entry)
        it->second.joinable.reset ();
    auto &active = it->second.active;
    active.erase (std::remove (active.begin (), active.end (), entry), active.end ());
    if (active.empty () && !it->second.joinable)
        _spot_in_flight.erase (it);
}

void store_location_resolvers_t::invalidate_spot_address (std::string_view spot_id)
{
    _lane
      .run ([&] {
          _spot_routes.erase (spot_id);
          detach_spot_in_flight_owned (spot_id, true);
      })
      .get ();
}

bool store_location_resolvers_t::invalidate_spot_address_if_matches (std::string_view spot_id,
                                                                     const spot_address_t &expected)
{
    return _lane
      .run ([&] {
          const bool erased = _spot_routes.erase_if_matches (spot_id, [&] (const auto &entry) {
              const auto &cached = entry.value;
              return cached.spot_id == spot_id && cached.node_rid == expected.node_rid
                     && cached.node_generation == expected.node_generation
                     && cached.object_generation == expected.object_generation
                     && cached.authority_owner_generation == expected.authority_owner_generation
                     && (expected.owner.owner_id.empty ()
                         || cached.owner.owner_id == expected.owner.owner_id)
                     && cached.owner.lease_generation == expected.owner.lease_generation;
          });
          if (erased)
              detach_spot_in_flight_owned (spot_id, true);
          return erased;
      })
      .get ();
}

void store_location_resolvers_t::observe_authority_version (
  const authority_key_t &key,
  std::optional<std::string> version,
  std::optional<std::uint64_t> read_sequence)
{
    const auto identity = authority_key_codec_detail::decode_authority_key (key.value);
    if (!identity || identity->kind != 's')
        return;
    _lane
      .run ([&] {
          (void) _spot_routes.observe_version (
            identity->object_id, current_recovery_generation_owned (), version, read_sequence);
          detach_spot_in_flight_on_observation_owned (identity->object_id, version);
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
          return _actor_routes.erase_if_matches (actor_id, [&] (const auto &entry) {
              const auto &cached = entry.value;
              return cached.node_rid == expected.node_rid
                     && cached.node_generation == expected.node_generation
                     && cached.object_generation == expected.object_generation
                     && cached.authority_owner_generation == expected.authority_owner_generation
                     && (expected.owner.owner_id.empty ()
                         || cached.owner.owner_id == expected.owner.owner_id)
                     && cached.owner.lease_generation == expected.owner.lease_generation;
          });
      });
}


void store_location_resolvers_t::invalidate_routes_after_recovery_owned ()
{
    _spot_routes.clear ();
    _actor_routes.clear ();
    ++_store_recovery_generation;
    for (auto it = _spot_in_flight.begin (); it != _spot_in_flight.end ();) {
        it->second.joinable.reset ();
        for (auto &entry : it->second.active) {
            if (entry)
                entry->superseded = true;
        }
        if (it->second.active.empty ())
            it = _spot_in_flight.erase (it);
        else
            ++it;
    }
}

} // namespace zlink::framework::runtime
