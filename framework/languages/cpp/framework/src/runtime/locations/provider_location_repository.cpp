/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/locations/provider_location_repository.hpp"

#include "runtime/diagnostics/runtime_metrics.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/aggregate_commit_payload.hpp"
#include "runtime/locations/aggregate_inventory.hpp"
#include "runtime/locations/authority_aggregate_relocation.hpp"
#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/base64.hpp"
#include "runtime/locations/location_record_fields.hpp"
#include "runtime/locations/location_store_write.hpp"
#include "runtime/locations/relocation_authority_payload.hpp"
#include "runtime/locations/sha256.hpp"
#include "runtime/transport/endpoint_notation.hpp"
#include "runtime/utils/uuid.hpp"

#include <zlink/framework/detail/binary_text_codec.hpp>

#include <nlohmann/json.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::runtime
{
namespace
{
constexpr std::string_view authority_domain = "authority";

constexpr std::string_view capacity_domain = "zlink:v12:capacity";

constexpr std::array<std::pair<placement_object_kind_t, const char *>, 3> object_kind_names{{
  {placement_object_kind_t::actor, "actor"},
  {placement_object_kind_t::instance_spot, "instanceSpot"},
  {placement_object_kind_t::user_spot, "userSpot"},
}};

constexpr std::array<std::pair<placement_allocation_state_t, const char *>, 2>
  allocation_state_names{{
    {placement_allocation_state_t::active, "active"},
    {placement_allocation_state_t::reserved, "reserved"},
  }};

constexpr std::array<std::pair<framework_runtime_state_t, const char *>, 7> runtime_state_names{{
  {framework_runtime_state_t::preparing, "preparing"},
  {framework_runtime_state_t::serving, "serving"},
  {framework_runtime_state_t::relocating, "relocating"},
  {framework_runtime_state_t::relocated, "relocated"},
  {framework_runtime_state_t::draining, "draining"},
  {framework_runtime_state_t::stopped, "stopped"},
  {framework_runtime_state_t::error, "error"},
}};

constexpr std::array<std::pair<maintenance_policy_kind_t, const char *>, 4>
  maintenance_policy_names{{
    {maintenance_policy_kind_t::unspecified, "unspecified"},
    {maintenance_policy_kind_t::disabled, "disabled"},
    {maintenance_policy_kind_t::recreate, "recreate"},
    {maintenance_policy_kind_t::snapshot, "snapshot"},
  }};

constexpr std::array<const char *, 3> object_role_names{"none", "client", "server"};
} // namespace

enum class provider_location_repository_t::stale_authority_reclaim_result_t
{
    owner_live,
    reclaimed,
    conflict,
    recovery_required
};

enum class provider_location_repository_t::generation_kind_t
{
    object,
    owner
};

struct provider_location_repository_t::stored_target_t
{
    store_key_t key;
    std::string provider_version;
    bool owner_present;
    mesh_node_descriptor_t descriptor;
};

struct provider_location_repository_t::stored_aggregate_t
{
    store_key_t key;
    store_version_t version;
    json_t record;
};

struct provider_location_repository_t::resolved_authority_t
{
    authority_snapshot_t snapshot;
    std::optional<stored_aggregate_t> participation;
};

class provider_location_repository_t::capacity_changes_t
{
  public:
    void change (const object_creation_target_t &target,
                 const placement_capacity_bundle_t &bundle,
                 std::int64_t pending,
                 std::int64_t active)
    {
        for_each_dimension (bundle, [&] (std::string_view dimension, std::uint32_t slots) {
            add (target, dimension, slots, pending, active, 0);
        });
    }

    bool reserve (const object_creation_target_t &target,
                  const placement_capacity_bundle_t &bundle,
                  const mesh_node_descriptor_t &descriptor)
    {
        std::int32_t spot_type_limit = 0;
        if (bundle.spot_type) {
            const auto &type = *bundle.spot_type;
            const auto &types = descriptor.capacity.spot_types;
            const auto entry = std::find_if (types.begin (), types.end (), [&] (const auto &item) {
                return item.object_kind == type.object_kind && item.stable_type == type.stable_type;
            });
            if (entry == types.end ())
                return false;
            spot_type_limit = entry->usage.limit;
        }
        for_each_dimension (bundle, [&] (std::string_view dimension, std::uint32_t slots) {
            const auto limit = [&] {
                if (dimension == "actors")
                    return descriptor.capacity.actors.limit;
                if (dimension == "spots")
                    return descriptor.capacity.spots.limit;
                return spot_type_limit;
            }();
            add (target, dimension, slots, 1, 0, limit);
        });
        return true;
    }

    bool limited () const { return !limits.empty (); }

    void append_to (store_write_request_t &request) const
    {
        request.conditions.insert (request.conditions.end (), limits.begin (), limits.end ());
        for (const auto &[key, delta] : deltas)
            if (delta != 0)
                request.mutations.push_back (store_add_t{{key}, delta});
    }

    store_write_request_t recheck () const { return {limits, {}}; }

  private:
    template <typename Visit>
    static void for_each_dimension (const placement_capacity_bundle_t &bundle, Visit visit)
    {
        if (bundle.actor_slots != 0)
            visit ("actors", bundle.actor_slots);
        if (bundle.spot_slots != 0)
            visit ("spots", bundle.spot_slots);
        if (bundle.spot_type && bundle.spot_type->slots != 0)
            visit (capacity_type_dimension (bundle.spot_type->object_kind,
                                            bundle.spot_type->stable_type),
                   bundle.spot_type->slots);
    }

    void add (const object_creation_target_t &target,
              std::string_view dimension,
              std::uint32_t slots,
              std::int64_t pending,
              std::int64_t active,
              std::int32_t limit)
    {
        const auto scope = capacity_scope (target);
        const auto active_key = capacity_counter_key (scope, dimension, "active");
        const auto pending_key = capacity_counter_key (scope, dimension, "pending");
        if (limit != 0)
            limits.push_back (
              store_sum_at_most_condition_t{{{active_key}, {pending_key}}, slots, limit});
        if (active != 0)
            deltas[active_key] += active * slots;
        if (pending != 0)
            deltas[pending_key] += pending * slots;
    }

    std::vector<store_condition_t> limits;
    std::map<std::string, std::int64_t> deltas;
};

template <typename T, typename TDecode>
task_t<location_page_t<T>> provider_location_repository_t::list_descriptors (
  std::string row_prefix, location_page_request_t page, TDecode decode)
{
    store_scan_request_t request{
      std::move (row_prefix),
      page.continuation_token
        ? std::optional<store_scan_cursor_t>{store_scan_cursor_t{*page.continuation_token}}
        : std::nullopt,
      page.page_size > 0 ? static_cast<std::uint32_t> (page.page_size) : 256u};
    auto result = co_await _store.scan (std::move (request));
    const auto *found = std::get_if<store_scan_page_t> (&result);
    if (!found)
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "Location Store scan cursor expired");
    location_page_t<T> output;
    output.items.reserve (found->items.size ());
    for (const auto &item : found->items)
        output.items.push_back (
          decode (parse_canonical_record (item.value.bytes, location_record_fields::descriptor)));
    if (found->next_cursor)
        output.continuation_token = found->next_cursor->value;
    co_return std::move (output);
}

// 21-location-runtime.md#2.4's canonical objectKind spelling for the
// three-way placement kind (actor|userSpot|instanceSpot), shared by
// encode_bundle's spotType and encode_allocation below.
template <typename T, std::size_t N>
const char *provider_location_repository_t::store_enum_name (
  T value, const std::array<std::pair<T, const char *>, N> &names, T fallback)
{
    for (const auto &[kind, name] : names)
        if (kind == value)
            return name;
    return std::find_if (names.begin (), names.end (),
                         [fallback] (const auto &entry) { return entry.first == fallback; })
      ->second;
}

template <typename T, std::size_t N>
T provider_location_repository_t::parse_store_enum (
  std::string_view value, const std::array<std::pair<T, const char *>, N> &names, T fallback)
{
    for (const auto &[kind, name] : names)
        if (value == name)
            return kind;
    return fallback;
}

template <typename T> task_t<T> provider_location_repository_t::completed (T value)
{
    return task_t<T> (result_t<T>::success (std::move (value)));
}

template <typename T> task_t<T> provider_location_repository_t::unavailable (std::string message)
{
    return task_t<T> (
      result_t<T>::failure (framework_error_kind_t::internal_failure, std::move (message)));
}

template <typename T> task_t<T> provider_location_repository_t::cancelled ()
{
    return task_t<T> (detail::result_access_t::failure<T> (
      detail::make_cancellation_exception ("location store operation was cancelled")));
}

provider_location_repository_t::provider_boundary_t::provider_boundary_t (
  location_store_t &provider, provider_location_repository_t &repository) noexcept :
    _provider (provider), _repository (repository)
{
}

task_t<store_read_result_t>
provider_location_repository_t::provider_boundary_t::read (store_key_t key)
{
    try {
        co_return co_await _provider.read (std::move (key));
    }
    catch (...) {
        _repository.record_store_error ("read");
        rethrow_provider_failure ();
    }
}

task_t<store_write_result_t>
provider_location_repository_t::provider_boundary_t::write (store_write_request_t request)
{
    return write_as (std::move (request), "compare_exchange");
}

task_t<store_write_result_t>
provider_location_repository_t::provider_boundary_t::write_as (store_write_request_t request,
                                                               const char *operation)
{
    try {
        co_return co_await _provider.write (std::move (request));
    }
    catch (...) {
        _repository.record_store_error (operation);
        rethrow_provider_failure ();
    }
}

task_t<store_scan_result_t>
provider_location_repository_t::provider_boundary_t::scan (store_scan_request_t request)
{
    try {
        co_return co_await _provider.scan (std::move (request));
    }
    catch (...) {
        _repository.record_store_error ("read");
        rethrow_provider_failure ();
    }
}

void provider_location_repository_t::provider_boundary_t::rethrow_provider_failure ()
{
    try {
        throw;
    }
    catch (const framework_exception_t &) {
        throw;
    }
    catch (const std::invalid_argument &) {
        throw;
    }
    catch (const std::out_of_range &) {
        throw;
    }
    catch (const std::exception &error) {
        if (detail::is_cancellation_exception (error))
            throw;
    }
    catch (...) {
        // The active provider exception is retained by throw_with_nested below.
    }
    std::throw_with_nested (framework_exception_t (framework_error_kind_t::unavailable,
                                                   "Location Store provider is unavailable."));
}

provider_location_repository_t::provider_location_repository_t (
  location_store_t &store,
  std::shared_ptr<framework::detail::monitoring_runtime_state_t> monitoring) :
    _monitoring (monitoring ? std::move (monitoring)
                            : std::make_shared<framework::detail::monitoring_runtime_state_t> ()),
    _capacity_metrics (_monitoring),
    _store (store, *this)
{
}

task_t<void> provider_location_repository_t::refresh_capacity_metrics (std::string mesh_name,
                                                                       zlink::routing_id_t rid)
{
    const auto scope = capacity_prefix (mesh_name, rid.to_hex ());
    if (_capacity_metrics.contains (scope))
        co_await confirm_capacity (scope);
}

task_t<owner_lease_claim_result_t>
provider_location_repository_t::claim_owner_lease (std::string owner_id,
                                                   std::chrono::milliseconds lease_ttl)
{
    if (owner_id.empty () || lease_ttl <= std::chrono::milliseconds::zero ())
        throw std::invalid_argument ("owner lease claim is incomplete");
    const auto owner_key = key_owner (owner_id);
    for (;;) {
        auto owner = co_await _store.read (owner_key);
        if (std::holds_alternative<store_found_t> (owner))
            co_return owner_lease_claim_result_t{owner_lease_conflict_t{}};

        auto counter = co_await _store.read (counter_key);
        std::int64_t generation = 1;
        if (const auto *found = std::get_if<store_found_t> (&counter))
            generation = parse_i64 (found->value.bytes);
        if (generation == std::numeric_limits<std::int64_t>::max ())
            co_return owner_lease_claim_result_t{owner_lease_generation_exhausted_t{}};

        const auto payload = owner_lease_bytes ({owner_id, generation});
        store_write_request_t request;
        request.conditions.push_back (missing_condition (owner_key));
        request.conditions.push_back (condition_for (counter_key, counter));
        request.mutations.push_back (store_put_t{owner_key, payload, lease_ttl});
        request.mutations.push_back (
          store_put_t{counter_key, to_bytes (std::to_string (generation + 1)), std::nullopt});
        auto written = co_await write_async (std::move (request));
        if (std::holds_alternative<store_write_conflict_t> (written))
            continue;
        const auto &applied = std::get<store_write_applied_t> (written);
        co_return owner_lease_claim_result_t{owner_lease_claimed_t{
          {std::move (owner_id), generation}, applied.store_now + lease_ttl, applied.store_now}};
    }
}

task_t<owner_lease_read_result_t>
provider_location_repository_t::read_owner_lease (std::string owner_id)
{
    auto result = co_await _store.read (key_owner (owner_id));
    const auto *found = std::get_if<store_found_t> (&result);
    if (!found)
        co_return owner_lease_read_result_t{owner_lease_missing_t{}};
    auto lease = decode_owner_lease (*found);
    if (lease.token.owner_id != owner_id)
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "Location Store owner lease record is invalid");
    co_return owner_lease_read_result_t{std::move (lease)};
}

task_t<owner_lease_renew_result_t>
provider_location_repository_t::renew_owner_lease (location_owner_token_t token,
                                                   std::chrono::milliseconds lease_ttl)
{
    if (lease_ttl <= std::chrono::milliseconds::zero ())
        throw std::invalid_argument ("owner lease TTL must be positive");
    const auto key = key_owner (token.owner_id);
    auto current = co_await _store.read (key);
    const auto *found = std::get_if<store_found_t> (&current);
    if (!found || owner_generation (found->value.bytes) != token.lease_generation)
        co_return owner_lease_renew_result_t{owner_lease_stale_t{}};
    store_write_request_t request;
    request.conditions.push_back (version_condition (key, found->value.version));
    request.mutations.push_back (store_put_t{key, found->value.bytes, lease_ttl});
    auto result = co_await write_async (std::move (request), nullptr, {}, "lease_renew");
    if (std::holds_alternative<store_write_conflict_t> (result))
        co_return owner_lease_renew_result_t{owner_lease_stale_t{}};
    const auto &applied = std::get<store_write_applied_t> (result);
    co_return owner_lease_renew_result_t{
      owner_lease_renewed_t{applied.store_now + lease_ttl, applied.store_now}};
}

task_t<owner_lease_release_result_t>
provider_location_repository_t::release_owner_lease (location_owner_token_t token)
{
    return release_owner_lease (std::move (token), std::chrono::steady_clock::time_point::max ());
}

task_t<owner_lease_release_result_t>
provider_location_repository_t::release_owner_lease (location_owner_token_t token,
                                                     std::chrono::steady_clock::time_point deadline)
{
    if (std::chrono::steady_clock::now () >= deadline)
        throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                     "owner cleanup deadline expired");
    const auto key = key_owner (token.owner_id);
    auto current = co_await _store.read (key);
    const auto *found = std::get_if<store_found_t> (&current);
    if (!found || owner_generation (found->value.bytes) != token.lease_generation)
        co_return owner_lease_release_result_t{owner_lease_stale_t{}};
    store_write_request_t result_request{{version_condition (key, found->value.version)},
                                         {store_delete_t{key}}};
    if (std::chrono::steady_clock::now () >= deadline)
        throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                     "owner cleanup deadline expired");
    auto result =
      co_await write_async (std::move (result_request), nullptr, {}, "release", deadline);
    co_return std::holds_alternative<store_write_applied_t> (result)
      ? owner_lease_release_result_t{owner_lease_released_t{}}
      : owner_lease_release_result_t{owner_lease_stale_t{}};
}

task_t<location_write_result_t>
provider_location_repository_t::update_mesh_node (mesh_node_descriptor_t descriptor,
                                                  location_write_intent_t intent)
{
    _capacity_metrics.register_local (
      capacity_prefix (descriptor.mesh_name, descriptor.rid.to_hex ()), descriptor);
    const auto key = key_mesh (descriptor.mesh_name, descriptor.rid);
    co_return co_await update_descriptor (
      key, descriptor.owner_id, descriptor.lease_generation, descriptor.lifecycle_generation,
      descriptor.descriptor_revision, encode_mesh_record (1, descriptor), intent,
      [descriptor] (const nlohmann::json &record) {
          return same_mesh_immutable (
            decode_mesh_descriptor (record.at (location_record_fields::descriptor)), descriptor);
      });
}

task_t<location_write_status_t>
provider_location_repository_t::remove_mesh_node (mesh_node_descriptor_key_t key,
                                                  location_owner_token_t owner)
{
    return remove_mesh_node (std::move (key), std::move (owner),
                             std::chrono::steady_clock::time_point::max ());
}

task_t<location_write_status_t>
provider_location_repository_t::remove_mesh_node (mesh_node_descriptor_key_t key,
                                                  location_owner_token_t owner,
                                                  std::chrono::steady_clock::time_point deadline)
{
    return remove_descriptor (key_mesh (key.mesh_name, key.rid), std::move (owner), deadline);
}

task_t<location_page_t<mesh_node_descriptor_t>>
provider_location_repository_t::list_mesh_nodes_core (std::string mesh_name,
                                                      location_page_request_t page)
{
    auto listed = co_await list_descriptors<mesh_node_descriptor_t> (
      prefix_mesh (mesh_name), std::move (page), [] (const nlohmann::json &record) {
          return decode_mesh_descriptor (record.at (location_record_fields::descriptor));
      });
    for (auto &descriptor : listed.items) {
        const auto scope = capacity_prefix (descriptor.mesh_name, descriptor.rid.to_hex ());
        project_capacity (scope, descriptor.capacity, co_await read_capacity (scope));
    }
    co_return listed;
}

task_t<location_write_result_t>
provider_location_repository_t::update_client_server (client_server_server_descriptor_t descriptor,
                                                      location_write_intent_t intent)
{
    const auto key = key_client_server (descriptor.channel_name, descriptor.server_rid);
    return update_descriptor (
      key, descriptor.owner_id, descriptor.lease_generation, descriptor.lifecycle_generation,
      descriptor.descriptor_revision,
      encode_descriptor_record (1, descriptor.owner_id, descriptor.lease_generation,
                                descriptor.lifecycle_generation, descriptor.descriptor_revision,
                                encode (descriptor)),
      intent, [descriptor] (const nlohmann::json &record) {
          const auto current =
            decode_client_server (record.at (location_record_fields::descriptor));
          return current.endpoint == descriptor.endpoint
                 && current.security_identity == descriptor.security_identity;
      });
}

task_t<location_write_status_t>
provider_location_repository_t::remove_client_server (client_server_server_descriptor_key_t key,
                                                      location_owner_token_t owner)
{
    return remove_descriptor (key_client_server (key.channel_name, key.server_rid),
                              std::move (owner));
}

task_t<location_page_t<client_server_server_descriptor_t>>
provider_location_repository_t::list_client_servers (std::string channel_name,
                                                     location_page_request_t page)
{
    return list_descriptors<client_server_server_descriptor_t> (
      prefix_client_server (channel_name), std::move (page), [] (const nlohmann::json &record) {
          return decode_client_server (record.at (location_record_fields::descriptor));
      });
}

task_t<location_write_result_t>
provider_location_repository_t::update_fanout_publisher (fanout_publisher_descriptor_t descriptor,
                                                         location_write_intent_t intent)
{
    const auto key = key_fanout (descriptor.channel_name, descriptor.publisher_rid);
    return update_descriptor (
      key, descriptor.owner_id, descriptor.lease_generation, descriptor.lifecycle_generation,
      descriptor.descriptor_revision,
      encode_descriptor_record (1, descriptor.owner_id, descriptor.lease_generation,
                                descriptor.lifecycle_generation, descriptor.descriptor_revision,
                                encode (descriptor)),
      intent, [descriptor] (const nlohmann::json &record) {
          const auto current = decode_fanout (record.at (location_record_fields::descriptor));
          return current.endpoint == descriptor.endpoint
                 && current.security_identity == descriptor.security_identity;
      });
}

task_t<location_write_status_t>
provider_location_repository_t::remove_fanout_publisher (fanout_publisher_descriptor_key_t key,
                                                         location_owner_token_t owner)
{
    return remove_descriptor (key_fanout (key.channel_name, key.publisher_rid), std::move (owner));
}

task_t<location_page_t<fanout_publisher_descriptor_t>>
provider_location_repository_t::list_fanout_publishers (std::string channel_name,
                                                        location_page_request_t page)
{
    return list_descriptors<fanout_publisher_descriptor_t> (
      prefix_fanout (channel_name), std::move (page), [] (const nlohmann::json &record) {
          return decode_fanout (record.at (location_record_fields::descriptor));
      });
}

task_t<authority_read_result_t>
provider_location_repository_t::read_authority_core (authority_key_t key,
                                                     std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        co_return co_await cancelled<authority_read_result_t> ();
    co_return co_await read_authority_value_async (std::move (key.value));
}

task_t<authority_compare_exchange_result_t>
provider_location_repository_t::compare_exchange_authority_core (authority_key_t key,
                                                                 std::string expected_store_version,
                                                                 authority_mutation_t mutation,
                                                                 std::stop_token cancellation)
{
    return compare_exchange_authority_core (std::move (key), std::move (expected_store_version),
                                            std::move (mutation), cancellation, std::nullopt);
}

task_t<authority_compare_exchange_result_t>
provider_location_repository_t::compare_exchange_authority_core (
  authority_key_t key,
  std::string expected_store_version,
  authority_mutation_t mutation,
  std::stop_token cancellation,
  std::optional<std::chrono::steady_clock::time_point> deadline)
{
    const auto *put = std::get_if<authority_put_t> (&mutation);
    const auto operation_deadline = put ? put->operation_deadline : deadline;
    const auto check_deadline = [&] {
        if (operation_deadline && std::chrono::steady_clock::now () >= *operation_deadline)
            throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                         "Actor membership operation deadline expired");
    };
    for (;;) {
        if (cancellation.stop_requested ())
            co_return co_await cancelled<authority_compare_exchange_result_t> ();
        check_deadline ();
        const auto row_key = key_authority (key.value);
        auto current = co_await _store.read (row_key);
        auto resolved = co_await resolve_authority_async (row_key, current);
        if (!resolved)
            co_return co_await authority_conflict (row_key, std::move (current));
        const auto *found = &std::get<store_found_t> (current);
        auto observed = std::move (*resolved);
        auto snapshot = std::move (observed.snapshot);
        const auto conflict_kind = observed.participation
                                     ? std::optional{framework_error_kind_t::unavailable}
                                     : std::nullopt;
        if (snapshot.store_version != expected_store_version)
            co_return co_await authority_conflict (row_key, std::move (current), conflict_kind);
        const bool replaces_attempt =
          observed.participation && snapshot.aggregate->relocation
          && snapshot.aggregate->relocation->relocation_id
               == authority_aggregate_codec::text (observed.participation->record,
                                                   location_record_fields::aggregateId)
          && authority_aggregate_codec::replaces_prepared_attempt (snapshot, put);
        if (observed.participation && !replaces_attempt
            && !matches_aggregate_source_preserve (snapshot, *observed.participation, put))
            co_return authority_compare_exchange_result_t{
              authority_conflict_t{std::move (snapshot), conflict_kind}};

        const auto old_member = snapshot.allocation.object_kind == placement_object_kind_t::actor
                                  ? decode_direct_actor_authority_payload (snapshot.payload)
                                  : std::nullopt;
        const auto *retarget = std::get_if<authority_retarget_t> (&mutation);
        const auto qualification_owner = retarget                   ? retarget->target.owner
                                         : put && put->preservation ? put->preservation->second
                                                                    : snapshot.owner;
        store_write_request_t write_request;
        std::optional<placement_allocation_t> source_allocation;
        std::optional<stored_target_t> relocation_target;
        if (std::holds_alternative<authority_delete_t> (mutation)) {
            if (snapshot.allocation.state != placement_allocation_state_t::active)
                co_return co_await authority_conflict (row_key, std::move (current));
            if (!co_await owner_is_live_async (snapshot.owner))
                co_return co_await authority_conflict (row_key, std::move (current));
            const auto descriptor_key = key_mesh (snapshot.allocation.target.mesh_name,
                                                  zlink::routing_id_t::from (std::string (
                                                    snapshot.allocation.target.node_rid.value ())));
            const auto descriptor = co_await _store.read (descriptor_key);
            const auto decoded_key = authority_key_codec_detail::decode_authority_key (key.value);
            if (!decoded_key)
                co_return co_await authority_conflict (row_key, std::move (current));
            write_request.conditions = {version_condition (row_key, found->value.version),
                                        owner_condition (snapshot.owner),
                                        condition_for (descriptor_key, descriptor)};
            write_request.mutations = {store_delete_t{row_key}};
            capacity_changes_t capacity;
            capacity.change (snapshot.allocation.target, snapshot.allocation.capacity_bundle, 0,
                             -1);
            capacity.append_to (write_request);
        } else if (put && put->preservation) {
            if (!put->matches_preserved (snapshot))
                co_return co_await authority_conflict (row_key, std::move (current));
            if (!co_await owner_is_live_async (qualification_owner))
                co_return co_await authority_conflict (row_key, std::move (current));
            auto target = snapshot.allocation.target;
            target.owner = qualification_owner;
            const auto descriptor = co_await read_target_descriptor_async (target, false, false);
            if (!descriptor || descriptor->descriptor.owner_id != qualification_owner.owner_id
                || descriptor->descriptor.lifecycle_generation != target.node_lifecycle_generation)
                co_return co_await authority_conflict (row_key, std::move (current));
            snapshot.owner = qualification_owner;
            snapshot.allocation.target.owner = qualification_owner;
            snapshot.payload = put->payload;
            write_request = {{version_condition (row_key, found->value.version),
                              owner_condition (qualification_owner),
                              version_condition (descriptor->key, descriptor->provider_version)},
                             {store_put_t{row_key, encode_authority (snapshot), std::nullopt}}};
        } else if (const auto *restore = std::get_if<authority_restore_t> (&mutation)) {
            if (!same_owner (snapshot.owner, restore->expected_owner))
                co_return co_await authority_conflict (row_key, std::move (current));
            snapshot.payload = restore->payload;
            write_request = {{version_condition (row_key, found->value.version)},
                             {store_put_t{row_key, encode_authority (snapshot), std::nullopt}}};
        } else if (retarget) {
            if (snapshot.allocation.state != placement_allocation_state_t::active)
                co_return co_await authority_conflict (row_key, std::move (current));
            auto target_descriptor = co_await read_target_descriptor_async (retarget->target);
            if (!target_descriptor
                || !target_accepts (target_descriptor->descriptor, snapshot.allocation.object_kind,
                                    snapshot.allocation.stable_type))
                co_return co_await authority_conflict (row_key, std::move (current));
            if (capacity_scope (snapshot.allocation.target) != capacity_scope (retarget->target)) {
                source_allocation = snapshot.allocation;
                relocation_target = target_descriptor;
            }
            write_request.conditions = {version_condition (row_key, found->value.version),
                                        owner_condition (retarget->target.owner)};
            if (!source_allocation)
                write_request.conditions.push_back (
                  version_condition (target_descriptor->key, target_descriptor->provider_version));
            const auto owner_generation =
              co_await issue_generation (row_key, generation_kind_t::owner, write_request);
            if (!owner_generation)
                co_return authority_compare_exchange_result_t{authority_generation_exhausted_t{}};
            snapshot.authority_owner_generation = *owner_generation;
            snapshot.owner = retarget->target.owner;
            snapshot.allocation.target = retarget->target;
            snapshot.payload = retarget->payload;
            if (retarget->replace_aggregate)
                snapshot.aggregate = *retarget->replace_aggregate;
            write_request.mutations.insert (
              write_request.mutations.begin (),
              store_put_t{row_key, encode_authority (snapshot), std::nullopt});
        } else {
            if (snapshot.allocation.state != placement_allocation_state_t::active)
                co_return co_await authority_conflict (row_key, std::move (current), conflict_kind);
            auto live_owner = co_await read_live_owner_async (snapshot.owner);
            if (!live_owner)
                co_return co_await authority_conflict (row_key, std::move (current), conflict_kind);
            write_request.conditions = {version_condition (row_key, found->value.version),
                                        owner_condition (snapshot.owner)};
            if (auto *reincarnate = std::get_if<authority_reincarnate_t> (&mutation)) {
                const auto object_generation =
                  co_await issue_generation (row_key, generation_kind_t::object, write_request);
                const auto owner_generation =
                  co_await issue_generation (row_key, generation_kind_t::owner, write_request);
                if (!object_generation || !owner_generation)
                    co_return authority_compare_exchange_result_t{
                      authority_generation_exhausted_t{}};
                snapshot.object_generation = *object_generation;
                snapshot.authority_owner_generation = *owner_generation;
                snapshot.payload = reincarnate->payload;
            } else {
                const auto &replacement = std::get<authority_put_t> (mutation);
                snapshot.payload = replacement.payload;
                if (replacement.replace_aggregate)
                    snapshot.aggregate = *replacement.replace_aggregate;
            }
            const std::string_view visible_version =
              replaces_attempt ? std::string_view (snapshot.store_version) : std::string_view{};
            write_request.mutations.push_back (
              store_put_t{row_key, encode_authority (snapshot, visible_version), std::nullopt});
            if (replaces_attempt) {
                const auto &aggregate = *observed.participation;
                write_request.conditions.push_back (
                  version_condition (aggregate.key, aggregate.version));
            } else if (observed.participation) {
                append_aggregate_abort (write_request, std::move (*observed.participation));
            }
        }
        if (!observed.participation
            && snapshot.allocation.object_kind == placement_object_kind_t::actor) {
            const auto membership_failure = co_await append_user_membership_conditions (
              old_member, snapshot.payload, write_request);
            if (membership_failure)
                co_return co_await authority_conflict (row_key, std::move (current),
                                                       membership_failure);
        }
        if (retarget)
            relocation_completion::append_accepted (write_request, retarget->relocation_replies);
        check_deadline ();
        if (source_allocation) {
            co_return co_await publish_retarget (
              key, row_key, found->value.version, std::move (snapshot), *source_allocation,
              *relocation_target, std::move (write_request), cancellation,
              operation_deadline.value_or (std::chrono::steady_clock::time_point::max ()));
        }
        auto written = co_await write_async (
          std::move (write_request), nullptr, {}, "compare_exchange",
          operation_deadline.value_or (std::chrono::steady_clock::time_point::max ()));
        const auto *applied = std::get_if<store_write_applied_t> (&written);
        if (!applied) {
            if (!observed.participation) {
                if (co_await conflict_qualification_unchanged (row_key, found->value.version,
                                                               qualification_owner, std::nullopt))
                    continue;
            }
            co_return co_await authority_conflict (row_key, co_await _store.read (row_key),
                                                   conflict_kind);
        }
        if (std::holds_alternative<authority_delete_t> (mutation)) {
            co_return authority_compare_exchange_result_t{
              authority_deleted_t{snapshot.store_version, applied->store_now}};
        }
        snapshot.store_now = applied->store_now;
        if (!replaces_attempt)
            snapshot.store_version = version_of (*applied, row_key);
        co_return authority_compare_exchange_result_t{authority_stored_t{std::move (snapshot)}};
    }
}

task_t<authority_scan_result_t>
provider_location_repository_t::list_authorities (std::string key_prefix,
                                                  std::optional<authority_scan_cursor_t> cursor,
                                                  std::size_t limit,
                                                  std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        co_return co_await cancelled<authority_scan_result_t> ();
    if (limit == 0 || limit > location_page_item_limit)
        throw std::invalid_argument ("authority scan limit must be between 1 and 1000");
    store_scan_request_t scan_request{
      prefix_authority (key_prefix),
      cursor
        ? std::optional<store_scan_cursor_t>{store_scan_cursor_t{std::string (cursor->encoded ())}}
        : std::nullopt,
      static_cast<std::uint32_t> (limit)};
    auto result = co_await _store.scan (std::move (scan_request));
    const auto *page = std::get_if<store_scan_page_t> (&result);
    if (!page)
        co_return authority_scan_result_t{authority_scan_expired_t{}};
    authority_page_t output;
    output.items.reserve (page->items.size ());
    for (const auto &item : page->items) {
        const auto key = authority_from_store_key (item.key);
        if (!key)
            continue;
        const auto &logical_key = key->value;
        auto row = store_read_result_t{store_found_t{item.value}};
        std::get<store_found_t> (row).value.store_now = page->store_now;
        if (auto observed = co_await resolve_authority_async (item.key, row))
            output.items.push_back ({{logical_key}, std::move (observed->snapshot)});
    }
    if (page->next_cursor)
        output.next_cursor = authority_scan_cursor_t{page->next_cursor->value};
    co_return authority_scan_result_t{std::move (output)};
}

task_t<std ::optional<creation_terminal_record_t>>
provider_location_repository_t::read_creation_terminal (creation_operation_identity_t operation,
                                                        std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        co_return detail::result_access_t::failure<std::optional<creation_terminal_record_t>> (
          detail::make_cancellation_exception ("location store operation was cancelled"));
    auto result = co_await _store.read (key_creation_terminal (operation));
    const auto *found = std::get_if<store_found_t> (&result);
    if (!found)
        co_return std::optional<creation_terminal_record_t>{};
    if (!found->value.expires_at)
        throw std::invalid_argument ("creation terminal record is missing expiry");
    co_return std::optional<creation_terminal_record_t>{creation_terminal_record_t{
      operation, found->value.bytes,
      std::chrono::time_point_cast<std::chrono::milliseconds> (*found->value.expires_at)}};
}

task_t<object_reserve_result_t>
provider_location_repository_t::reserve_core (object_reserve_request_t request,
                                              std::stop_token cancellation)
{
    object_reservation_fence_t fence;
    std::optional<std::string> reclaim_version;
    for (;;) {
        bool retry_reclaim = false;
        auto result = co_await await_result (
          reserve_once (request, cancellation, &retry_reclaim, fence, reclaim_version));
        if (!result)
            co_return std::move (result);

        if (!retry_reclaim)
            co_return std::move (result);
    }
}

bool provider_location_repository_t::matches_store_version (
  const store_read_result_t &current, const std::optional<store_version_t> &original_version)
{
    const auto *found = std::get_if<store_found_t> (&current);
    return original_version ? found && found->value.version.value == original_version->value
                            : std::holds_alternative<store_missing_t> (current);
}

task_t<bool> provider_location_repository_t::conflict_qualification_unchanged (
  store_key_t key,
  std::optional<store_version_t> original_version,
  location_owner_token_t owner,
  std::optional<std::chrono::system_clock::time_point> operation_deadline,
  const creation_terminal_record_t *terminal,
  std::chrono::system_clock::time_point *terminal_store_now)
{
    if (terminal) {
        const auto completed = co_await _store.read (key_creation_terminal (terminal->operation));
        if (std::holds_alternative<store_found_t> (completed))
            co_return false;
        if (terminal_store_now)
            *terminal_store_now = std::get<store_missing_t> (completed).store_now;
    }
    const auto current = co_await _store.read (std::move (key));
    const auto *found = std::get_if<store_found_t> (&current);
    const bool unchanged = matches_store_version (current, original_version);
    const auto store_now =
      found ? found->value.store_now : std::get<store_missing_t> (current).store_now;
    // The unchanged opaque version also preserves the reservation identity
    // checked before the operation constructs its conditional write. Direct
    // reserve/commit/abort calls use the epoch as the default (no deadline).
    if (!unchanged
        || (operation_deadline && *operation_deadline != decltype (store_now){}
            && store_now >= *operation_deadline))
        co_return false;
    co_return co_await owner_is_live_async (owner);
}

task_t<std ::optional<framework_error_kind_t>>
provider_location_repository_t::append_user_membership_conditions (
  const std::optional<actor_authority_payload_t> &old_member,
  const std::vector<std::byte> &payload,
  store_write_request_t &write_request)
{
    const auto member = decode_direct_actor_authority_payload (payload);
    if (member && member->current_spot_kind == actor_authority_spot_kind_t::user
        && (!old_member || old_member->current_spot_kind != member->current_spot_kind
            || old_member->current_spot_id != member->current_spot_id
            || old_member->current_spot_generation != member->current_spot_generation)) {
        const auto spot_key = key_authority (spot_authority_key (member->current_spot_id).value);
        auto spot_read = co_await _store.read (spot_key);
        const auto observed = co_await resolve_authority_async (spot_key, spot_read);
        if (!observed)
            co_return framework_error_kind_t::not_found;
        const auto *spot_row = &std::get<store_found_t> (spot_read);
        if (observed->participation)
            co_return framework_error_kind_t::unavailable;
        const auto &spot = observed->snapshot;
        const auto ready =
          stateful::authority_relocation_payload_codec_t::decode_ready_user_spot (spot);
        if (!ready || ready->spot_id != member->current_spot_id
            || spot.allocation.object_kind != placement_object_kind_t::user_spot
            || spot.allocation.state != placement_allocation_state_t::active
            || spot.object_generation != member->current_spot_generation)
            co_return framework_error_kind_t::unavailable;
        const auto owner_live = co_await owner_is_live_async (spot.owner);
        if (!owner_live)
            co_return framework_error_kind_t::unavailable;
        write_request.conditions.push_back (version_condition (spot_key, spot_row->value.version));
        auto required_owner = owner_condition (spot.owner);
        const auto &owner_value = std::get<store_value_condition_t> (required_owner);
        const auto existing_owner =
          std::find_if (write_request.conditions.begin (), write_request.conditions.end (),
                        [&] (const auto &condition) {
                            return std::visit (
                              [&] (const auto &value) {
                                  if constexpr (std::is_same_v<std::decay_t<decltype (value)>,
                                                               store_sum_at_most_condition_t>)
                                      return false;
                                  else
                                      return value.key.value == owner_value.key.value;
                              },
                              condition);
                        });
        if (existing_owner == write_request.conditions.end ())
            write_request.conditions.push_back (std::move (required_owner));
        else {
            const auto *existing_value = std::get_if<store_value_condition_t> (&*existing_owner);
            if (!existing_value || existing_value->expected != owner_value.expected)
                co_return framework_error_kind_t::unavailable;
        }
    }
    co_return std::nullopt;
}

task_t<object_reserve_result_t>
provider_location_repository_t::reserve_once (const object_reserve_request_t &request,
                                              std::stop_token cancellation,
                                              bool *retry_reclaim,
                                              object_reservation_fence_t &fence,
                                              std::optional<std::string> &reclaim_version)
{
    if (cancellation.stop_requested ())
        co_return detail::result_access_t::failure<object_reserve_result_t> (
          detail::make_cancellation_exception ("location store operation was cancelled"));
    if (request.creating_payload.size () > location_record_payload_limit
        || request.intent.request_encoded_size > location_record_payload_limit)
        throw std::invalid_argument ("object reservation payload exceeds 1 MiB");
    if (!bundle_matches (request.capacity_bundle, request.key.kind, request.intent.stable_type))
        throw std::invalid_argument (
          "object reservation capacity bundle does not match the object");

    auto creation_target = request.target;
    const auto authority_key = key_authority (object_key (request.key));
    auto authority = co_await _store.read (authority_key);
    const auto store_now = std::holds_alternative<store_found_t> (authority)
                             ? std::get<store_found_t> (authority).value.store_now
                             : std::get<store_missing_t> (authority).store_now;
    if (request.operation_deadline != std::chrono::system_clock::time_point{}
        && std::chrono::system_clock::now () >= request.operation_deadline)
        co_return detail::result_access_t::failure<object_reserve_result_t> (
          std::make_exception_ptr (framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                                          "Object creation deadline expired")));
    std::optional<authority_snapshot_t> decoded_current;
    if (auto observed = co_await resolve_authority_async (authority_key, authority)) {
        decoded_current = std::move (observed->snapshot);
        if (!authority_matches_creation_type (*decoded_current, request))
            co_return object_reserve_result_t{object_type_mismatch_t{std::move (*decoded_current)}};
    }
    if (const auto *found = std::get_if<store_found_t> (&authority)) {
        auto current = std::move (*decoded_current);
        // An aggregate marker can advance the provider CAS token while the
        // same public authority remains eligible for the reclaim decision.
        if (reclaim_version && current.store_version != *reclaim_version)
            co_return object_reserve_result_t{object_reserve_conflict_t{std::move (current)}};
        const auto reclaim = co_await try_reclaim_reserved_authority_async (
          authority_key, *found, current, &request, cancellation);
        if (reclaim == stale_authority_reclaim_result_t::reclaimed
            || reclaim == stale_authority_reclaim_result_t::conflict) {
            reclaim_version = reclaim == stale_authority_reclaim_result_t::conflict
                                ? std::make_optional (current.store_version)
                                : std::nullopt;
            *retry_reclaim = true;
            co_return object_reserve_result_t{object_reserve_conflict_t{std::move (current)}};
        }
        if (current.allocation.state == placement_allocation_state_t::active)
            co_return object_reserve_result_t{object_already_exists_t{std::move (current)}};
        co_return object_reserve_result_t{object_reserve_conflict_t{std::move (current)}};
    }

    if (reclaim_version)
        co_return object_reserve_result_t{
          object_reserve_conflict_t{authority_missing_t{store_now}}};

    auto target = co_await read_target_descriptor_async (creation_target);
    if (!target) {
        // A node lease renewal or descriptor publication can advance the
        // lifecycle/owner version between candidate enumeration and the
        // reservation CAS. Refresh the target by its stable node key
        // before classifying the candidate as unavailable.
        auto refreshed = co_await read_target_descriptor_async (creation_target, true, false);
        if (refreshed
            && target_accepts (refreshed->descriptor, request.key.kind,
                               request.intent.stable_type)) {
            creation_target.node_lifecycle_generation = refreshed->descriptor.lifecycle_generation;
            creation_target.owner = {refreshed->descriptor.owner_id,
                                     refreshed->descriptor.lease_generation};
            target = std::move (refreshed);
        }
    }
    bool target_available =
      target && target_accepts (target->descriptor, request.key.kind, request.intent.stable_type);
    if (target_available)
        target_available = co_await owner_is_live_async (creation_target.owner);
    if (!target_available)
        co_return object_reserve_result_t{object_reserve_conflict_t{
          authority_missing_t{std::get<store_missing_t> (authority).store_now}}};
    store_write_request_t write_request{{missing_condition (authority_key),
                                         version_condition (target->key, target->provider_version),
                                         owner_condition (creation_target.owner)},
                                        {}};
    const auto object_generation =
      co_await issue_generation (authority_key, generation_kind_t::object, write_request);
    const auto owner_generation =
      co_await issue_generation (authority_key, generation_kind_t::owner, write_request);
    if (!object_generation || !owner_generation)
        co_return object_reserve_result_t{authority_generation_exhausted_t{}};

    // The authority write assigns the opaque version.  The returned
    // fence receives it after the write; pendingCreation is the durable
    // reservation identity while the row remains reserved.
    if (fence.reservation_id.empty ())
        fence.reservation_id = detail::new_uuid_v4 ();
    fence.expected_store_version = aggregate_status::pending;
    fence.object_generation = *object_generation;
    fence.authority_owner_generation = *owner_generation;
    fence.target = creation_target;
    fence.capacity_bundle = request.capacity_bundle;
    authority_snapshot_t creating{
      aggregate_status::pending,
      request.creating_payload,
      *object_generation,
      *owner_generation,
      creation_target.owner,
      {},
      {placement_allocation_state_t::reserved, request.key.kind, request.intent.stable_type,
       creation_target, request.capacity_bundle},
      pending_object_creation_t{fence.reservation_id, request.intent.request_content_reference,
                                request.intent.request_sha256,
                                static_cast<std::uint32_t> (request.intent.request_encoded_size)}};
    write_request.mutations.insert (
      write_request.mutations.begin (),
      store_put_t{authority_key, encode_authority (creating), std::nullopt});
    capacity_changes_t capacity;
    if (!capacity.reserve (creation_target, request.capacity_bundle, target->descriptor))
        co_return object_reserve_result_t{object_placement_capacity_exhausted_t{}};
    capacity.append_to (write_request);
    auto written = co_await write_async (std::move (write_request));
    const auto *applied = std::get_if<store_write_applied_t> (&written);
    if (!applied) {
        *retry_reclaim = co_await conflict_qualification_unchanged (
          authority_key, std::nullopt, creation_target.owner, request.operation_deadline);
        if (*retry_reclaim && capacity.limited ()) {
            const auto qualified = co_await read_target_descriptor_async (creation_target);
            *retry_reclaim = qualified
                             && target_accepts (qualified->descriptor, request.key.kind,
                                                request.intent.stable_type);
            if (*retry_reclaim && qualified->provider_version == target->provider_version) {
                const auto available = co_await capacity_still_available (capacity);
                if (!available) {
                    *retry_reclaim = false;
                    co_return object_reserve_result_t{object_placement_capacity_exhausted_t{}};
                }
            }
        }
        auto observed = co_await read_authority_value_async (object_key (request.key));
        co_return object_reserve_result_t{object_reserve_conflict_t{std::move (observed)}};
    }
    creating.store_now = applied->store_now;
    creating.store_version = version_of (*applied, authority_key);
    fence.expected_store_version = creating.store_version;
    co_return object_reserve_result_t{object_reserved_t{std::move (fence), std::move (creating)}};
}

task_t<provider_location_repository_t::stale_authority_reclaim_result_t>
provider_location_repository_t::try_reclaim_reserved_authority_async (
  store_key_t authority_key,
  store_found_t stored_authority,
  authority_snapshot_t current,
  const object_reserve_request_t *request,
  std::stop_token cancellation,
  const location_owner_token_t *required_owner,
  const authority_snapshot_t *discarded)
{
    const bool active = current.allocation.state == placement_allocation_state_t::active;
    if (discarded && (!active || !discarded->same_incarnation (current)))
        co_return stale_authority_reclaim_result_t::recovery_required;
    const auto actor = decode_direct_actor_authority_payload (current.payload);
    const bool closing_actor = actor && actor->state == actor_authority_state_t::closing;
    if (active && !request && !discarded && !closing_actor)
        co_return stale_authority_reclaim_result_t::recovery_required;
    // Relocation authority retains its own recovery protocol.
    if (!active && (current.aggregate || (actor && actor->has_relocation_state)))
        co_return stale_authority_reclaim_result_t::recovery_required;
    const auto owner_key = key_owner (current.owner.owner_id);
    auto owner = co_await _store.read (owner_key);
    auto stale_owner_condition = missing_condition (owner_key);
    bool owner_live = false;
    if (const auto *found = std::get_if<store_found_t> (&owner)) {
        const auto lease = decode_owner_lease (*found);
        if (lease.token.owner_id != current.owner.owner_id)
            throw framework_exception_t (framework_error_kind_t::data_lost,
                                         "Location Store owner lease record is invalid");
        owner_live = owner_lease_is_live (lease, current.owner);
        stale_owner_condition = version_condition (owner_key, found->value.version);
    }
    if (required_owner && (!owner_live || !same_owner (current.owner, *required_owner)))
        co_return stale_authority_reclaim_result_t::recovery_required;
    if (active && owner_live)
        co_return stale_authority_reclaim_result_t::owner_live;
    const auto descriptor_key = key_mesh (
      current.allocation.target.mesh_name,
      zlink::routing_id_t::from (std::string (current.allocation.target.node_rid.value ())));
    std::optional<store_condition_t> descriptor_condition;
    std::optional<store_condition_t> target_descriptor_condition;
    std::vector<authority_entry_t> members;
    if (active) {
        if (current.aggregate || (actor && actor->has_relocation_state))
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "Object authority requires relocation recovery");
        if (!discarded && !closing_actor) {
            const auto target_key = key_mesh (
              request->target.mesh_name,
              zlink::routing_id_t::from (std::string (request->target.node_rid.value ())));
            const auto read = co_await _store.read (target_key);
            const auto *found = std::get_if<store_found_t> (&read);
            std::optional<mesh_node_descriptor_t> target_descriptor;
            if (found) {
                const auto record =
                  parse_canonical_record (found->value.bytes, "MeshNode descriptor");
                target_descriptor =
                  decode_mesh_descriptor (record.at (location_record_fields::descriptor));
                auto &condition = target_key.value == descriptor_key.value
                                    ? descriptor_condition
                                    : target_descriptor_condition;
                condition = version_condition (target_key, found->value.version);
            }
            require_disabled_creation_policy (*request,
                                              target_descriptor ? &*target_descriptor : nullptr);
        }
        if (!discarded && !closing_actor
            && current.allocation.object_kind == placement_object_kind_t::actor
            && (!actor || actor->state != actor_authority_state_t::ready
                || actor->actor_id != request->key.global_id
                || actor->stable_type != request->intent.stable_type))
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "Actor is not steady Ready");
        if (!discarded && current.allocation.object_kind == placement_object_kind_t::user_spot) {
            const auto spot =
              stateful::authority_relocation_payload_codec_t::decode_ready_user_spot (current);
            if (!spot || spot->spot_id != request->key.global_id
                || spot->stable_type != request->intent.stable_type)
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "User Spot is not steady Ready");
            // Location runtime §6.1: read every membership of this incarnation from one
            // complete snapshot; an expired snapshot discards earlier pages and restarts.
            std::optional<authority_scan_cursor_t> cursor;
            do {
                if (request->operation_deadline != std::chrono::system_clock::time_point{}
                    && std::chrono::system_clock::now () >= request->operation_deadline)
                    throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                                 "User Spot membership scan deadline elapsed");
                auto scanned =
                  co_await list_authorities ("", cursor, location_page_item_limit, cancellation);
                const auto *page = std::get_if<authority_page_t> (&scanned);
                if (!page) {
                    cursor.reset ();
                    members.clear ();
                    continue;
                }
                for (const auto &entry : page->items) {
                    const auto member =
                      decode_direct_actor_authority_payload (entry.snapshot.payload);
                    if (!member || member->current_spot_kind != actor_authority_spot_kind_t::user
                        || member->current_spot_id != spot->spot_id
                        || member->current_spot_generation != current.object_generation)
                        continue;
                    if (entry.snapshot.allocation.state != placement_allocation_state_t::active
                        || member->state != actor_authority_state_t::ready
                        || member->has_relocation_state || entry.snapshot.aggregate)
                        throw framework_exception_t (
                          framework_error_kind_t::unavailable,
                          "User Spot still has a relocating or unactivated member");
                    members.push_back (entry);
                }
                cursor = page->next_cursor;
                if (!cursor)
                    break;
            } while (true);
        } else if (!discarded
                   && current.allocation.object_kind == placement_object_kind_t::instance_spot) {
            const auto spot = decode_instance_spot_authority_payload (current.payload);
            if (!spot || spot->state != instance_spot_authority_state_t::ready
                || spot->activation_recovery || spot->spot_id != request->key.global_id
                || spot->stable_type != request->intent.stable_type)
                throw framework_exception_t (framework_error_kind_t::unavailable,
                                             "Instance Spot is not steady Ready");
        }
    }
    const bool wait_elapsed =
      !active || closing_actor || authority_release_wait_elapsed (current.owner);
    if (!wait_elapsed) {
        const auto observed = co_await _store.read (authority_key);
        if (!matches_store_version (observed, stored_authority.value.version))
            co_return stale_authority_reclaim_result_t::conflict;
    }
    if (!descriptor_condition) {
        const auto descriptor_read = co_await _store.read (descriptor_key);
        descriptor_condition = missing_condition (descriptor_key);
        if (const auto *found = std::get_if<store_found_t> (&descriptor_read)) {
            const auto record = parse_canonical_record (found->value.bytes, "MeshNode descriptor");
            const auto descriptor =
              decode_mesh_descriptor (record.at (location_record_fields::descriptor));
            if (owner_live
                && descriptor.lifecycle_generation
                     == current.allocation.target.node_lifecycle_generation)
                co_return stale_authority_reclaim_result_t::owner_live;
            descriptor_condition = version_condition (descriptor_key, found->value.version);
        }
    }

    if (!active && !current.pending_creation)
        co_return stale_authority_reclaim_result_t::recovery_required;

    store_write_request_t write_request{
      {version_condition (authority_key, stored_authority.value.version),
       std::move (stale_owner_condition), std::move (*descriptor_condition)},
      {store_delete_t{authority_key}}};
    if (target_descriptor_condition)
        write_request.conditions.push_back (std::move (*target_descriptor_condition));
    // §6.1: each ended-owner member is released in the same batch, fenced by its
    // authority version and the observed (invalid) state of its own owner lease.
    const auto *spot_owner = std::get_if<store_found_t> (&owner);
    std::map<std::string, std::optional<store_found_t>> member_owners{
      {current.owner.owner_id,
       spot_owner ? std::optional<store_found_t>{*spot_owner} : std::nullopt}};
    bool members_wait_elapsed = true;
    for (const auto &member : members) {
        const auto member_key = key_authority (member.key.value);
        const auto &member_owner = member.snapshot.owner;
        if (!member_owners.contains (member_owner.owner_id)) {
            const auto member_owner_key = key_owner (member_owner.owner_id);
            auto lease_read = co_await _store.read (member_owner_key);
            const auto *found = std::get_if<store_found_t> (&lease_read);
            write_request.conditions.push_back (
              found ? version_condition (member_owner_key, found->value.version)
                    : missing_condition (member_owner_key));
            member_owners.emplace (member_owner.owner_id,
                                   found ? std::optional<store_found_t>{*found} : std::nullopt);
        }
        if (const auto &found = member_owners.at (member_owner.owner_id)) {
            const auto lease = decode_owner_lease (*found);
            if (lease.token.owner_id != member_owner.owner_id)
                throw framework_exception_t (framework_error_kind_t::data_lost,
                                             "Location Store owner lease record is invalid");
            if (owner_lease_is_live (lease, member_owner))
                throw framework_exception_t (
                  framework_error_kind_t::unavailable,
                  "User Spot still has a member with a live owner lease");
        }
        if (!authority_release_wait_elapsed (member_owner)) {
            const auto observed = co_await _store.read (member_key);
            if (!matches_store_version (observed, store_version_t{member.snapshot.store_version}))
                co_return stale_authority_reclaim_result_t::conflict;
            members_wait_elapsed = false;
        }
        write_request.conditions.push_back (
          version_condition (member_key, store_version_t{member.snapshot.store_version}));
        write_request.mutations.push_back (store_delete_t{member_key});
    }
    if (discarded && !wait_elapsed)
        co_return stale_authority_reclaim_result_t::recovery_required;
    if (!wait_elapsed || !members_wait_elapsed)
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "Owner lease release observation is still waiting");
    capacity_changes_t capacity;
    capacity.change (current.allocation.target, current.allocation.capacity_bundle, active ? 0 : -1,
                     active ? -1 : 0);
    for (const auto &member : members)
        capacity.change (member.snapshot.allocation.target,
                         member.snapshot.allocation.capacity_bundle, 0, -1);
    capacity.append_to (write_request);
    if (!batch_fits (write_request))
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "User Spot member release exceeds one Location Store batch");
    const auto result = co_await await_result (write_async (std::move (write_request)));
    if (request)
        record_instance_takeover (
          *request, !result                                                           ? "failed"
                    : std::holds_alternative<store_write_applied_t> (result.value ()) ? "claimed"
                                                                                      : "lost");
    const auto written = result.value ();
    co_return std::holds_alternative<store_write_applied_t> (written)
      ? stale_authority_reclaim_result_t::reclaimed
      : stale_authority_reclaim_result_t::conflict;
}

task_t<bool> provider_location_repository_t::release_ended_reservation (
  authority_key_t key,
  std::string expected_store_version,
  std::stop_token cancellation,
  std::optional<object_reserve_request_t> request,
  std::optional<authority_snapshot_t> discarded)
{
    return release_ended_reservation (std::move (key), std::move (expected_store_version),
                                      cancellation, std::move (request), std::nullopt,
                                      std::move (discarded));
}

task_t<bool> provider_location_repository_t::release_ended_reservation (
  authority_key_t key,
  std::string expected_store_version,
  std::stop_token cancellation,
  std::optional<object_reserve_request_t> request,
  std::optional<location_owner_token_t> required_owner,
  std::optional<authority_snapshot_t> discarded)
{
    const auto row_key = key_authority (key.value);
    for (;;) {
        if (cancellation.stop_requested ())
            co_return co_await cancelled<bool> ();
        if (request && request->operation_deadline != std::chrono::system_clock::time_point{}
            && std::chrono::system_clock::now () >= request->operation_deadline)
            throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                         "Object authority release deadline expired");
        auto read = co_await _store.read (row_key);
        const auto observed = co_await resolve_authority_async (row_key, read);
        if (!observed)
            co_return false;
        const auto *found = &std::get<store_found_t> (read);
        const auto &current = observed->snapshot;
        if (current.store_version != expected_store_version)
            co_return false;
        if (request && !authority_matches_creation_type (current, *request))
            throw framework_exception_t (framework_error_kind_t::type_mismatch,
                                         "Object type does not match the current authority");
        const auto reclaimed = co_await try_reclaim_reserved_authority_async (
          row_key, *found, current, request ? &*request : nullptr, cancellation,
          required_owner ? &*required_owner : nullptr, discarded ? &*discarded : nullptr);
        if (reclaimed == stale_authority_reclaim_result_t::conflict)
            continue;
        co_return reclaimed == stale_authority_reclaim_result_t::reclaimed;
    }
}

task_t<object_complete_creation_result_t>
provider_location_repository_t::complete_creation_core (object_complete_creation_request_t request,
                                                        std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        co_return detail::result_access_t::failure<object_complete_creation_result_t> (
          detail::make_cancellation_exception ("location store operation was cancelled"));
    const auto publication =
      std::visit ([] (const auto &value) { return value.terminal; }, request.completion);
    if (publication.terminal_envelope.size () > location_record_payload_limit)
        throw std::invalid_argument ("creation terminal envelope is too large");
    const auto expires_at = publication.operation_deadline + creation_terminal_retention;
    const auto terminal_key = key_creation_terminal (publication.operation);
    auto existing = co_await _store.read (terminal_key);
    if (const auto *found = std::get_if<store_found_t> (&existing)) {
        if (!found->value.expires_at)
            throw std::invalid_argument ("creation terminal record is missing expiry");
        std::optional<authority_snapshot_t> ready;
        if (std::holds_alternative<object_creation_completed_t> (request.completion))
            ready = creation_replay_ready (
              request, co_await read_authority_core (authority_key_t{object_key (request.key)},
                                                     cancellation));
        co_return object_complete_creation_result_t{object_creation_already_completed_result_t{
          creation_terminal_record_t{
            publication.operation, found->value.bytes,
            std::chrono::time_point_cast<std::chrono::milliseconds> (*found->value.expires_at)},
          std::move (ready)}};
    }

    const auto store_now = std::get<store_missing_t> (existing).store_now;
    if (expires_at <= store_now)
        throw std::invalid_argument ("creation terminal expiry is not in the future");
    creation_terminal_record_t terminal{publication.operation, publication.terminal_envelope,
                                        expires_at};
    object_complete_creation_result_t result{object_creation_completion_stale_t{}};
    std::optional<authority_snapshot_t> observed_ready;
    if (const auto *created = std::get_if<object_creation_completed_t> (&request.completion)) {
        object_commit_request_t commit_request{request.key, request.fence, created->ready_payload};
        const auto committed =
          co_await commit_core (std::move (commit_request), cancellation, &terminal, store_now,
                                publication.operation_deadline);
        if (const auto *value = std::get_if<object_committed_t> (&committed))
            co_return object_complete_creation_result_t{
              object_creation_completed_result_t{std::move (terminal), value->ready}};
        if (const auto *already = std::get_if<object_already_committed_t> (&committed))
            observed_ready = creation_replay_ready (request, already->ready);
        if (const auto *conflict = std::get_if<object_commit_conflict_t> (&committed)) {
            observed_ready = creation_replay_ready (request, conflict->current);
            result = object_creation_completion_conflict_t{conflict->current};
        } else if (std::holds_alternative<authority_generation_exhausted_t> (committed))
            result = authority_generation_exhausted_t{};
    } else {
        object_abort_request_t abort_request{request.key, request.fence};
        const auto aborted = co_await abort (std::move (abort_request), cancellation, &terminal,
                                             store_now, publication.operation_deadline);
        if (std::holds_alternative<object_aborted_t> (aborted))
            co_return object_complete_creation_result_t{
              object_creation_completed_result_t{std::move (terminal), std::nullopt}};
        if (const auto *conflict = std::get_if<object_abort_conflict_t> (&aborted))
            result = object_creation_completion_conflict_t{conflict->current};
    }
    // A competing completion may have won the same conditional write.
    // Only its stored terminal can resolve replay; Ready alone cannot.
    auto concurrent = co_await _store.read (terminal_key);
    if (const auto *found = std::get_if<store_found_t> (&concurrent)) {
        if (!found->value.expires_at)
            throw std::invalid_argument ("creation terminal record is missing expiry");
        auto ready = std::move (observed_ready);
        if (!ready && std::holds_alternative<object_creation_completed_t> (request.completion))
            ready = creation_replay_ready (
              request, co_await read_authority_core (authority_key_t{object_key (request.key)},
                                                     cancellation));
        co_return object_complete_creation_result_t{object_creation_already_completed_result_t{
          creation_terminal_record_t{
            publication.operation, found->value.bytes,
            std::chrono::time_point_cast<std::chrono::milliseconds> (*found->value.expires_at)},
          std::move (ready)}};
    }
    co_return result;
}

task_t<object_commit_result_t> provider_location_repository_t::commit_core (
  object_commit_request_t request,
  std::stop_token cancellation,
  std::chrono::system_clock::time_point operation_deadline)
{
    return commit_core (std::move (request), cancellation, nullptr, {}, operation_deadline);
}

task_t<object_abort_result_t>
provider_location_repository_t::abort (object_abort_request_t request,
                                       std::stop_token cancellation,
                                       std::chrono::system_clock::time_point operation_deadline)
{
    return abort (std::move (request), cancellation, nullptr, {}, operation_deadline);
}

task_t<object_commit_result_t> provider_location_repository_t::commit_core (
  object_commit_request_t request,
  std::stop_token cancellation,
  const creation_terminal_record_t *terminal,
  std::chrono::system_clock::time_point terminal_store_now,
  std::chrono::system_clock::time_point operation_deadline)
{
    for (;;) {
        if (cancellation.stop_requested ())
            co_return detail::result_access_t::failure<object_commit_result_t> (
              detail::make_cancellation_exception ("location store operation was cancelled"));
        if (request.ready_payload.size () > location_record_payload_limit)
            throw std::invalid_argument ("object commit payload exceeds 1 MiB");
        const auto authority_key = key_authority (object_key (request.key));
        auto authority = co_await _store.read (authority_key);
        auto observed = co_await resolve_authority_async (authority_key, authority);
        if (!observed)
            co_return object_commit_result_t{object_commit_conflict_t{
              authority_missing_t{std::get<store_missing_t> (authority).store_now}}};
        const auto *stored_authority = &std::get<store_found_t> (authority);
        auto snapshot = std::move (observed->snapshot);
        if (observed->participation)
            co_return object_commit_result_t{object_commit_conflict_t{std::move (snapshot)}};
        const auto matches_reservation =
          snapshot.pending_creation && snapshot.object_generation == request.fence.object_generation
          && snapshot.authority_owner_generation == request.fence.authority_owner_generation
          && same_owner (snapshot.owner, request.fence.target.owner)
          && snapshot.pending_creation->reservation_id == request.fence.reservation_id;
        if (!matches_reservation) {
            if (!snapshot.pending_creation)
                co_return object_commit_result_t{object_already_committed_t{std::move (snapshot)}};
            co_return object_commit_result_t{object_commit_stale_t{}};
        }
        if (snapshot.allocation.state != placement_allocation_state_t::reserved)
            co_return object_commit_result_t{object_commit_conflict_t{std::move (snapshot)}};
        auto target = co_await read_target_descriptor_async (request.fence.target, false);
        if (!target)
            co_return object_commit_result_t{object_commit_conflict_t{std::move (snapshot)}};
        store_write_request_t write_request{
          {version_condition (authority_key, stored_authority->value.version),
           owner_condition (request.fence.target.owner),
           version_condition (target->key, target->provider_version)},
          {}};
        if (snapshot.allocation.object_kind == placement_object_kind_t::actor) {
            const auto membership_failure = co_await append_user_membership_conditions (
              std::nullopt, request.ready_payload, write_request);
            if (membership_failure)
                co_return object_commit_result_t{object_commit_conflict_t{std::move (snapshot)}};
        }
        snapshot.payload = std::move (request.ready_payload);
        snapshot.allocation.state = placement_allocation_state_t::active;
        snapshot.pending_creation.reset ();
        write_request.mutations.push_back (
          store_put_t{authority_key, encode_authority (snapshot), std::nullopt});
        capacity_changes_t capacity;
        capacity.change (snapshot.allocation.target, snapshot.allocation.capacity_bundle, -1, 1);
        capacity.append_to (write_request);
        if (operation_deadline != std::chrono::system_clock::time_point{}
            && std::chrono::system_clock::now () >= operation_deadline)
            throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                         "Object creation deadline expired");
        auto written =
          co_await write_async (std::move (write_request), terminal, terminal_store_now);
        const auto *applied = std::get_if<store_write_applied_t> (&written);
        if (!applied) {
            if (co_await conflict_qualification_unchanged (
                  authority_key, stored_authority->value.version, request.fence.target.owner,
                  operation_deadline, terminal, &terminal_store_now)) {
                request.ready_payload = std::move (snapshot.payload);
                continue;
            }
            auto current = co_await read_authority_value_async (object_key (request.key));
            co_return object_commit_result_t{object_commit_conflict_t{std::move (current)}};
        }
        snapshot.store_now = applied->store_now;
        snapshot.store_version = version_of (*applied, authority_key);
        co_return object_commit_result_t{object_committed_t{std::move (snapshot)}};
    }
}

task_t<object_abort_result_t>
provider_location_repository_t::abort (object_abort_request_t request,
                                       std::stop_token cancellation,
                                       const creation_terminal_record_t *terminal,
                                       std::chrono::system_clock::time_point terminal_store_now,
                                       std::chrono::system_clock::time_point operation_deadline,
                                       std::chrono::steady_clock::time_point deadline)
{
    for (;;) {
        if (cancellation.stop_requested ())
            co_return detail::result_access_t::failure<object_abort_result_t> (
              detail::make_cancellation_exception ("location store operation was cancelled"));
        const auto authority_key = key_authority (object_key (request.key));
        auto authority = co_await _store.read (authority_key);
        auto observed = co_await resolve_authority_async (authority_key, authority);
        if (!observed)
            co_return object_abort_result_t{object_abort_conflict_t{
              authority_missing_t{std::get<store_missing_t> (authority).store_now}}};
        const auto *stored_authority = &std::get<store_found_t> (authority);
        auto snapshot = std::move (observed->snapshot);
        if (observed->participation)
            co_return object_abort_result_t{object_abort_conflict_t{std::move (snapshot)}};
        const auto matches_reservation =
          snapshot.pending_creation && snapshot.object_generation == request.fence.object_generation
          && snapshot.authority_owner_generation == request.fence.authority_owner_generation
          && same_owner (snapshot.owner, request.fence.target.owner)
          && snapshot.pending_creation->reservation_id == request.fence.reservation_id;
        if (!matches_reservation)
            co_return object_abort_result_t{object_abort_stale_t{}};
        auto target = co_await read_target_descriptor_async (request.fence.target, false);
        if (!target)
            co_return object_abort_result_t{object_abort_conflict_t{snapshot}};
        store_write_request_t write_request{
          {version_condition (authority_key, stored_authority->value.version),
           owner_condition (request.fence.target.owner),
           version_condition (target->key, target->provider_version)},
          {store_delete_t{authority_key}}};
        capacity_changes_t capacity;
        capacity.change (snapshot.allocation.target, snapshot.allocation.capacity_bundle, -1, 0);
        capacity.append_to (write_request);
        auto written = co_await write_async (std::move (write_request), terminal,
                                             terminal_store_now, "compare_exchange", deadline);
        if (!std::holds_alternative<store_write_applied_t> (written)) {
            if (co_await conflict_qualification_unchanged (
                  authority_key, stored_authority->value.version, request.fence.target.owner,
                  operation_deadline, terminal, &terminal_store_now))
                continue;
            auto current = co_await read_authority_value_async (object_key (request.key));
            co_return object_abort_result_t{object_abort_conflict_t{std::move (current)}};
        }
        co_return object_abort_result_t{object_aborted_t{}};
    }
}

task_t<aggregate_prepare_result_t>
provider_location_repository_t::prepare_aggregate_core (aggregate_prepare_request_t request,
                                                        std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        co_return co_await cancelled<aggregate_prepare_result_t> ();
    if (request.aggregate_generation == 0 || request.participants.empty ()
        || request.aggregate_id.value == aggregate_id_t{}.value
        || request.target_owner.owner_id.empty () || request.target_owner.lease_generation <= 0
        || request.capacity_bundle.spot_slots != 1 || !request.capacity_bundle.spot_type
        || request.capacity_bundle.spot_type->object_kind != placement_object_kind_t::user_spot)
        co_return aggregate_prepare_conflict_t{};
    std::string_view previous;
    for (const auto &participant : request.participants) {
        if (participant.key.value <= previous || participant.expected_store_version.empty ()
            || (participant.owner_transition != authority_generation_transition_t::new_owner
                && participant.owner_transition != authority_generation_transition_t::preserve)
            || !participant.membership_mutation.empty ()
            || participant.authority_payload.size () > location_store_limits::value_bytes)
            co_return aggregate_prepare_conflict_t{};
        previous = participant.key.value;
    }

    const auto inventory = aggregate_inventory::build_tree (request.participants);
    const aggregate_fence_t fence{
      request.aggregate_id,
      request.aggregate_generation,
      inventory_digest_t{unhex_array<32> (
        inventory.root.at (location_record_fields::digestSha256).get<std::string> ())},
      {},
      request.relocation_attempt};
    const auto key = key_aggregate (fence);
    const auto prepared = encode_aggregate (request, aggregate_status::prepared, inventory);
    const auto target = decode_aggregate_target (prepared);
    if (fence.relocation_attempt) {
        const auto attempt = co_await aggregate_attempt_condition (fence, target, false);
        if (!attempt)
            co_return aggregate_prepare_conflict_t{};
    }
    auto preparing = prepared;
    preparing[location_record_fields::state] = aggregate_status::preparing;
    auto current = co_await _store.read (key);
    if (std::holds_alternative<store_missing_t> (current)) {
        if (!co_await write_inventory (fence, request.participants, inventory))
            co_return aggregate_prepare_conflict_t{};
        store_write_request_t claim{{missing_condition (key)},
                                    {store_put_t{key, to_bytes (preparing.dump ()), std::nullopt}}};
        (void) co_await write_async (std::move (claim));
        current = co_await _store.read (key);
    }
    const auto *found = std::get_if<store_found_t> (&current);
    if (!found)
        co_return aggregate_prepare_conflict_t{};
    auto record = parse_json (found->value.bytes);
    const auto state = record.at (location_record_fields::state).get<std::string> ();
    record[location_record_fields::state] = aggregate_status::prepared;
    if (record != prepared || state == aggregate_status::aborted)
        co_return aggregate_prepare_stale_t{};
    if (state == aggregate_status::prepared || state == aggregate_status::committed)
        co_return aggregate_already_prepared_t{fence};
    if (state != aggregate_status::preparing)
        co_return aggregate_prepare_stale_t{};

    const auto descriptor = co_await read_target_descriptor_async (target);
    bool target_live = false;
    if (descriptor)
        target_live = co_await owner_is_live_async (target.owner);
    if (!target_live) {
        (void) co_await abort_aggregate (fence, cancellation);
        co_return aggregate_prepare_conflict_t{};
    }

    placement_capacity_bundle_t total;
    for (std::size_t index = 0; index != request.participants.size (); ++index) {
        if (cancellation.stop_requested ())
            co_return co_await cancelled<aggregate_prepare_result_t> ();
        const auto &participant = request.participants[index];
        const bool moves_owner =
          participant.owner_transition == authority_generation_transition_t::new_owner;
        const auto authority_key = key_authority (participant.key.value);
        const auto marker = aggregate_inventory::entry (participant, index);
        bool marked = false;
        while (!marked) {
            auto read = co_await _store.read (authority_key);
            const auto observed = co_await resolve_authority_async (authority_key, read);
            if (!observed)
                break;
            const auto *row = &std::get<store_found_t> (read);
            const auto &snapshot = observed->snapshot;
            if (observed->participation) {
                if (!matches_aggregate_marker (snapshot.aggregate->encoded, fence, marker))
                    break;
            } else {
                if (snapshot.store_version != participant.qualification_store_version ()
                    || snapshot.allocation.state != placement_allocation_state_t::active)
                    break;
                store_write_request_t install{
                  {version_condition (key, found->value.version),
                   version_condition (authority_key, row->value.version)},
                  {}};
                auto generation = std::optional{snapshot.authority_owner_generation};
                if (moves_owner)
                    generation =
                      co_await issue_generation (authority_key, generation_kind_t::owner, install);
                if (!generation) {
                    (void) co_await abort_aggregate (fence, cancellation);
                    co_return authority_generation_exhausted_t{};
                }
                auto aggregate = marker;
                aggregate.erase (location_record_fields::authorityKey);
                aggregate[location_record_fields::aggregateId] =
                  aggregate_inventory::uuid (fence.aggregate_id);
                aggregate[location_record_fields::aggregateGeneration] =
                  std::to_string (fence.aggregate_generation);
                aggregate[location_record_fields::targetAuthorityOwnerGeneration] =
                  std::to_string (*generation);
                if (snapshot.aggregate && snapshot.aggregate->relocation)
                    aggregate[location_record_fields::relocation] =
                      snapshot.aggregate->encoded.at (location_record_fields::relocation);
                auto next = snapshot;
                next.aggregate = authority_aggregate_codec::read (std::move (aggregate));
                install.mutations.push_back (store_put_t{
                  authority_key, encode_authority (next, snapshot.store_version), std::nullopt});
                if (!std::holds_alternative<store_write_applied_t> (
                      co_await write_async (std::move (install)))) {
                    const auto aggregate_after = co_await _store.read (key);
                    const auto *updated = std::get_if<store_found_t> (&aggregate_after);
                    if (!updated || updated->value.version.value != found->value.version.value) {
                        if (updated && updated->value.bytes == to_bytes (prepared.dump ()))
                            co_return aggregate_already_prepared_t{fence};
                        co_return aggregate_prepare_conflict_t{};
                    }
                    continue;
                }
            }
            if (moves_owner) {
                const auto &capacity = snapshot.allocation.capacity_bundle;
                total.actor_slots += capacity.actor_slots;
                total.spot_slots += capacity.spot_slots;
                if (capacity.spot_type)
                    total.spot_type = capacity.spot_type;
            }
            marked = true;
        }
        if (!marked) {
            (void) co_await abort_aggregate (fence, cancellation);
            co_return aggregate_prepare_conflict_t{};
        }
    }
    if (encode_bundle (total) != encode_bundle (request.capacity_bundle)) {
        (void) co_await abort_aggregate (fence, cancellation);
        co_return aggregate_prepare_conflict_t{};
    }
    auto qualified = descriptor;
    while (qualified) {
        if (cancellation.stop_requested ())
            co_return co_await cancelled<aggregate_prepare_result_t> ();
        capacity_changes_t capacity;
        if (!capacity.reserve (target, request.capacity_bundle, qualified->descriptor))
            break;
        store_write_request_t publish{
          {version_condition (key, found->value.version),
           version_condition (qualified->key, qualified->provider_version),
           owner_condition (target.owner)},
          {store_put_t{key, to_bytes (prepared.dump ()), std::nullopt}}};
        if (fence.relocation_attempt) {
            const auto attempt = co_await aggregate_attempt_condition (fence, target, false);
            if (!attempt)
                co_return aggregate_prepare_conflict_t{};
            publish.conditions.push_back (*attempt);
        }
        capacity.append_to (publish);
        if (std::holds_alternative<store_write_applied_t> (
              co_await write_async (std::move (publish))))
            co_return aggregate_prepared_t{fence};
        const auto after = co_await _store.read (key);
        if (!matches_store_version (after, found->value.version)) {
            if (const auto *applied = std::get_if<store_found_t> (&after)) {
                auto durable = parse_json (applied->value.bytes);
                const auto durable_state = durable.at (location_record_fields::state);
                durable[location_record_fields::state] = aggregate_status::prepared;
                if (durable == prepared
                    && (durable_state == aggregate_status::prepared
                        || durable_state == aggregate_status::committed))
                    co_return aggregate_already_prepared_t{fence};
            }
            co_return aggregate_prepare_conflict_t{};
        }
        auto refreshed = co_await read_target_descriptor_async (target);
        if (refreshed && refreshed->provider_version == qualified->provider_version) {
            if (!co_await capacity_still_available (capacity))
                break;
        }
        qualified = std::move (refreshed);
    }
    (void) co_await abort_aggregate (fence, cancellation);
    co_return aggregate_prepare_conflict_t{};
}

task_t<std::optional<store_version_condition_t>>
provider_location_repository_t::aggregate_attempt_condition (const aggregate_fence_t &fence,
                                                             const object_creation_target_t &target,
                                                             bool committed)
{
    const auto &attempt = *fence.relocation_attempt;
    auto key = key_authority (attempt.representative.value);
    const auto read = co_await _store.read (key);
    const auto *row = std::get_if<store_found_t> (&read);
    if (!row)
        co_return std::nullopt;
    const auto snapshot =
      decode_authority (row->value.bytes, row->value.version, row->value.store_now);
    if (!authority_aggregate_codec::holds_aggregate_attempt (
          snapshot, aggregate_inventory::uuid (fence.aggregate_id), attempt.generation, target,
          committed))
        co_return std::nullopt;
    co_return store_version_condition_t{std::move (key), row->value.version};
}

task_t<aggregate_commit_result_t>
provider_location_repository_t::commit_aggregate (aggregate_fence_t fence,
                                                  std::stop_token cancellation)
{
    const auto key = key_aggregate (fence);
    for (;;) {
        if (cancellation.stop_requested ())
            co_return co_await cancelled<aggregate_commit_result_t> ();
        const auto current = co_await _store.read (key);
        const auto *found = std::get_if<store_found_t> (&current);
        if (!found)
            co_return aggregate_commit_result_t::stale;
        auto record = parse_json (found->value.bytes);
        if (!matches_aggregate_fence (record, fence))
            co_return aggregate_commit_result_t::stale;
        const auto state = record.at (location_record_fields::state).get<std::string> ();
        if (state != aggregate_status::prepared && state != aggregate_status::committed)
            co_return aggregate_commit_result_t::stale;
        const auto target = decode_aggregate_target (record);
        std::optional<store_version_condition_t> attempt;
        if (fence.relocation_attempt) {
            attempt = co_await aggregate_attempt_condition (fence, target,
                                                            state == aggregate_status::committed);
            if (!attempt)
                co_return aggregate_commit_result_t::stale;
        }
        if (state == aggregate_status::committed)
            co_return aggregate_commit_result_t::already_committed;
        const auto participants = co_await read_inventory (
          fence, record.at (location_record_fields::inventoryDigestSha256).get<std::string> ());
        if (!participants
            || participants->size ()
                 != record.at (location_record_fields::participantCount).get<std::size_t> ())
            co_return aggregate_commit_result_t::stale;
        if (!(co_await owner_is_live_async (target.owner)))
            co_return aggregate_commit_result_t::stale;
        std::map<std::string, stored_target_t> descriptors;
        capacity_changes_t capacity;
        capacity.change (target, decode_bundle (record.at (location_record_fields::capacity)), -1,
                         1);

        record[location_record_fields::state] = aggregate_status::committed;
        store_write_request_t commit{
          {version_condition (key, found->value.version), owner_condition (target.owner)},
          {store_put_t{key, to_bytes (record.dump ()), std::nullopt}}};
        if (attempt)
            commit.conditions.push_back (*attempt);
        for (std::size_t index = 0; index != participants->size (); ++index) {
            const auto &participant = (*participants)[index];
            const auto authority_key = key_authority (participant.key.value);
            const auto read = co_await _store.read (authority_key);
            const auto *row = std::get_if<store_found_t> (&read);
            if (!row)
                co_return aggregate_commit_result_t::stale;
            const auto authority =
              parse_canonical_record (row->value.bytes, location_record_fields::authority);
            const auto snapshot =
              decode_authority (authority, row->value.version.value, row->value.store_now);
            if (!snapshot.aggregate
                || !matches_aggregate_marker (snapshot.aggregate->encoded, fence,
                                              aggregate_inventory::entry (participant, index)))
                co_return aggregate_commit_result_t::stale;
            (void) aggregate_commit_payload (participant, snapshot.allocation.object_kind, target,
                                             fence.relocation_attempt.has_value ());
            if (participant.owner_transition != authority_generation_transition_t::new_owner)
                continue;
            const auto &source_target = snapshot.allocation.target;
            const auto source = co_await read_target_descriptor_async (source_target, false, false);
            if (source) {
                auto [position, inserted] = descriptors.emplace (source->key.value, *source);
                if (!inserted && position->second.provider_version != source->provider_version)
                    co_return aggregate_commit_result_t::stale;
            }
            capacity.change (source_target, snapshot.allocation.capacity_bundle, 0, -1);
        }
        for (const auto &[name, value] : descriptors)
            commit.conditions.push_back (version_condition (value.key, value.provider_version));
        capacity.append_to (commit);
        relocation_completion::append_accepted (commit, fence.relocation_replies);
        if (!batch_fits (commit))
            co_return aggregate_commit_result_t::relocation_reply_batch_rejected;
        if (std::holds_alternative<store_write_applied_t> (
              co_await write_async (std::move (commit))))
            co_return aggregate_commit_result_t::committed;
    }
}

task_t<aggregate_abort_result_t>
provider_location_repository_t::abort_aggregate (aggregate_fence_t fence,
                                                 std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        co_return co_await cancelled<aggregate_abort_result_t> ();
    const auto key = key_aggregate (fence);
    const auto current = co_await _store.read (key);
    const auto *found = std::get_if<store_found_t> (&current);
    if (!found)
        co_return aggregate_abort_result_t::stale;
    auto record = parse_json (found->value.bytes);
    if (!matches_aggregate_fence (record, fence))
        co_return aggregate_abort_result_t::stale;
    const auto state = record.at (location_record_fields::state).get<std::string> ();
    if (state == aggregate_status::aborted)
        co_return aggregate_abort_result_t::already_aborted;
    if (state != aggregate_status::preparing && state != aggregate_status::prepared)
        co_return aggregate_abort_result_t::stale;
    store_write_request_t abort;
    if (fence.relocation_attempt) {
        const auto attempt =
          co_await aggregate_attempt_condition (fence, decode_aggregate_target (record), false);
        if (!attempt)
            co_return aggregate_abort_result_t::stale;
        abort.conditions.push_back (*attempt);
    }
    append_aggregate_abort (abort,
                            stored_aggregate_t{key, found->value.version, std::move (record)});
    co_return std::holds_alternative<store_write_applied_t> (
      co_await write_async (std::move (abort)))
      ? aggregate_abort_result_t::aborted
      : aggregate_abort_result_t::stale;
}

task_t<std ::optional<std ::vector<aggregate_participant_t>>>
provider_location_repository_t::read_aggregate_participants (aggregate_fence_t fence,
                                                             std::stop_token cancellation)
{
    if (cancellation.stop_requested ())
        co_return co_await cancelled<std::optional<std::vector<aggregate_participant_t>>> ();
    const auto current = co_await _store.read (key_aggregate (fence));
    const auto *found = std::get_if<store_found_t> (&current);
    if (found) {
        const auto record = parse_json (found->value.bytes);
        if (matches_aggregate_fence (record, fence))
            co_return co_await read_inventory (
              fence, record.at (location_record_fields::inventoryDigestSha256).get<std::string> ());
    }
    co_return std::nullopt;
}

task_t<bool> provider_location_repository_t::seal_relocation_inventory (
  aggregate_fence_t fence, std::string digest, std::vector<aggregate_participant_t> participants)
{
    const auto inventory = aggregate_inventory::build_tree (participants);
    if (inventory.root.at (location_record_fields::digestSha256) != digest)
        co_return false;
    co_return co_await write_inventory (fence, participants, inventory);
}

task_t<std ::optional<std ::vector<aggregate_participant_t>>>
provider_location_repository_t::read_relocation_inventory (aggregate_fence_t fence,
                                                           std::string digest)
{
    co_return co_await read_inventory (fence, digest);
}

task_t<std::optional<std::vector<aggregate_participant_t>>>
provider_location_repository_t::read_relocation_inventory (aggregate_fence_t fence,
                                                           std::string digest,
                                                           inventory_rejection_t &rejection)
{
    co_return co_await read_inventory (fence, digest, &rejection);
}

task_t<bool> provider_location_repository_t::delete_relocation_inventory (aggregate_fence_t fence)
{
    const auto aggregate_key = key_aggregate (fence);
    const auto aggregate = co_await _store.read (aggregate_key);
    const auto condition = condition_for (aggregate_key, aggregate);
    const auto *terminal = std::get_if<store_found_t> (&aggregate);
    if (terminal) {
        const auto record = parse_json (terminal->value.bytes);
        if (!matches_aggregate_fence (record, fence))
            co_return false;
        const auto state = record.at (location_record_fields::state);
        if (state != aggregate_status::committed && state != aggregate_status::aborted)
            co_return true;
        if (std::holds_alternative<store_found_t> (
              co_await _store.read (key_inventory_root (fence)))) {
            const auto participants = co_await read_inventory (
              fence, record.at (location_record_fields::inventoryDigestSha256).get<std::string> ());
            if (!participants)
                co_return false;
            const auto id = aggregate_inventory::uuid (fence.aggregate_id);
            for (std::size_t index = 0; index < participants->size (); ++index) {
                const auto &participant = (*participants)[index];
                const auto key = key_authority (participant.key.value);
                auto row = co_await _store.read (key);
                const auto observed = co_await resolve_authority_async (key, row);
                if (!observed)
                    continue;
                const auto &snapshot = observed->snapshot;
                if (snapshot.aggregate && snapshot.aggregate->relocation
                    && snapshot.aggregate->relocation->relocation_id == id)
                    co_return true;
                const auto &found = std::get<store_found_t> (row);
                const auto authority = parse_json (found.value.bytes);
                const auto marker = authority.find (location_record_fields::aggregate);
                if (marker == authority.end ()
                    || marker->value (location_record_fields::aggregateId, "") != id
                    || marker->at (location_record_fields::aggregateGeneration)
                         != std::to_string (fence.aggregate_generation))
                    continue;
                if (!matches_aggregate_marker (*marker, fence,
                                               aggregate_inventory::entry (participant, index)))
                    co_return false;
                // Detach the authority before deleting the records that its marker references.
                store_write_request_t normalize{
                  {condition, version_condition (key, found.value.version)},
                  {store_put_t{key, encode_authority (snapshot), std::nullopt}}};
                if (!std::holds_alternative<store_write_applied_t> (
                      co_await write_async (std::move (normalize))))
                    co_return false;
            }
        }
    }
    const auto prefix = inventory_prefix (aggregate_inventory::key_suffix (fence)) + ":";
    std::vector<store_version_condition_t> records;
    std::optional<store_scan_cursor_t> cursor;
    do {
        auto result = co_await _store.scan ({prefix, cursor, location_page_item_limit});
        auto *page = std::get_if<store_scan_page_t> (&result);
        if (!page)
            co_return false;
        for (auto &item : page->items)
            records.push_back ({std::move (item.key), std::move (item.value.version)});
        cursor = std::move (page->next_cursor);
    } while (cursor);

    std::ranges::partition (
      records, [] (const auto &record) { return !record.key.value.ends_with (":root"); });
    for (const auto &record : records) {
        store_write_request_t remove{{condition, record}, {store_delete_t{record.key}}};
        if (std::holds_alternative<store_write_applied_t> (
              co_await write_async (std::move (remove))))
            continue;
        const auto current = co_await _store.read (record.key);
        if (!std::holds_alternative<store_missing_t> (current))
            co_return false;
    }
    if (terminal) {
        store_write_request_t remove{{condition}, {store_delete_t{aggregate_key}}};
        const auto written = co_await write_async (std::move (remove));
        if (!std::holds_alternative<store_write_applied_t> (written))
            co_return std::holds_alternative<store_missing_t> (
              co_await _store.read (aggregate_key));
    }
    co_return true;
}

task_t<std ::int64_t>
provider_location_repository_t::remove_all_by_owner (location_owner_token_t owner)
{
    return remove_all_by_owner (std::move (owner), std::chrono::steady_clock::time_point::max ());
}

task_t<std ::int64_t>
provider_location_repository_t::remove_all_by_owner (location_owner_token_t owner,
                                                     std::chrono::steady_clock::time_point deadline)
{
    const auto check_deadline = [&] {
        if (std::chrono::steady_clock::now () >= deadline)
            throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                         "owner cleanup deadline expired");
    };
    std::vector<store_scan_item_t> rows;
    std::optional<store_scan_cursor_t> cursor;
    do {
        check_deadline ();
        auto scan = co_await _store.scan ({prefix_authority (), cursor, location_page_item_limit});
        const auto *page = std::get_if<store_scan_page_t> (&scan);
        if (!page)
            throw framework_exception_t (framework_error_kind_t::internal_failure,
                                         "Location Store scan cursor expired");
        rows.insert (rows.end (), page->items.begin (), page->items.end ());
        cursor = page->next_cursor;
    } while (cursor);
    std::int64_t removed = 0;
    for (const auto &row : rows) {
        auto read = store_read_result_t{store_found_t{row.value}};
        const auto observed = co_await resolve_authority_async (row.key, read);
        if (!observed)
            continue;
        const auto &snapshot = observed->snapshot;
        if (!same_owner (snapshot.owner, owner))
            continue;
        const auto logical = authority_from_store_key (row.key);
        if (!logical)
            continue;
        check_deadline ();
        if (snapshot.allocation.state == placement_allocation_state_t::active) {
            auto result = co_await compare_exchange_authority_core (
              *logical, snapshot.store_version, authority_delete_t{}, {}, deadline);
            if (std::holds_alternative<authority_deleted_t> (result))
                ++removed;
        } else if (snapshot.pending_creation) {
            const auto decoded =
              authority_key_codec_detail::decode_authority_key (logical->value).value ();
            object_abort_request_t request{
              {snapshot.allocation.object_kind, decoded.object_id},
              {snapshot.pending_creation->reservation_id, snapshot.store_version,
               snapshot.object_generation, snapshot.authority_owner_generation,
               snapshot.allocation.target, snapshot.allocation.capacity_bundle}};
            auto result = co_await abort (std::move (request), {}, nullptr, {}, {}, deadline);
            if (std::holds_alternative<object_aborted_t> (result))
                ++removed;
            else if (std::holds_alternative<object_abort_conflict_t> (result)) {
                const auto released = co_await release_ended_reservation (
                  *logical, snapshot.store_version, {}, std::nullopt, owner);
                if (released)
                    ++removed;
            }
        }
    }
    co_return removed;
}

bool provider_location_repository_t::matches_aggregate_source_preserve (
  const authority_snapshot_t &snapshot,
  const stored_aggregate_t &aggregate,
  const authority_put_t *put)
{
    if (!put || put->preservation || !put->replace_aggregate || !*put->replace_aggregate
        || put->payload != snapshot.payload || !snapshot.aggregate->relocation
        || snapshot.aggregate->relocation->phase != "prepared"
        || aggregate.record.at (location_record_fields::state) != aggregate_status::prepared
        || snapshot.aggregate->relocation->relocation_id
             != authority_aggregate_codec::text (aggregate.record,
                                                 location_record_fields::aggregateId)
        || authority_aggregate_codec::number (snapshot.aggregate->encoded,
                                              location_record_fields::aggregateGeneration)
             != aggregate_inventory::sealed_inventory_generation)
        return false;
    return (*put->replace_aggregate)->encoded
           == authority_aggregate_codec::aborted_participant_record<json_t> (*snapshot.aggregate);
}

void provider_location_repository_t::append_aggregate_abort (store_write_request_t &write,
                                                             stored_aggregate_t aggregate)
{
    const bool prepared =
      aggregate.record.at (location_record_fields::state) == aggregate_status::prepared;
    aggregate.record[location_record_fields::state] = aggregate_status::aborted;
    write.conditions.push_back (version_condition (aggregate.key, aggregate.version));
    write.mutations.push_back (
      store_put_t{std::move (aggregate.key), to_bytes (aggregate.record.dump ()), std::nullopt});
    if (prepared) {
        const auto target = decode_aggregate_target (aggregate.record);
        capacity_changes_t capacity;
        capacity.change (
          target, decode_bundle (aggregate.record.at (location_record_fields::capacity)), -1, 0);
        capacity.append_to (write);
    }
}

bool provider_location_repository_t::matches_aggregate_fence (const json_t &record,
                                                              const aggregate_fence_t &fence)
{
    return record.at (location_record_fields::aggregateId)
             == aggregate_inventory::uuid (fence.aggregate_id)
           && record.at (location_record_fields::aggregateGeneration)
                == std::to_string (fence.aggregate_generation)
           && (!fence.inventory_digest
               || record.at (location_record_fields::inventoryDigestSha256)
                    == hex (fence.inventory_digest->value));
}

bool provider_location_repository_t::matches_aggregate_marker (const nlohmann::ordered_json &marker,
                                                               const aggregate_fence_t &fence,
                                                               json_t entry)
{
    if (marker.value (location_record_fields::aggregateId, "")
          != aggregate_inventory::uuid (fence.aggregate_id)
        || marker.at (location_record_fields::aggregateGeneration)
             != std::to_string (fence.aggregate_generation))
        return false;
    entry.erase (location_record_fields::authorityKey);
    return std::ranges::all_of (entry.items (), [&] (const auto &field) {
        return json_t (marker.at (field.key ())) == field.value ();
    });
}

object_creation_target_t
provider_location_repository_t::decode_aggregate_target (const json_t &record)
{
    const auto &owner = record.at (location_record_fields::targetOwner);
    return decode_target_descriptor (
      record.at (location_record_fields::targetDescriptor),
      {owner.at (location_record_fields::ownerId).get<std::string> (),
       parse_i64_field (owner.at (location_record_fields::ownerLeaseGeneration))},
      parse_u64_field (record.at (location_record_fields::targetDescriptorLifecycleGeneration)));
}

task_t<bool> provider_location_repository_t::put_inventory_record (store_key_t key,
                                                                   std::vector<std::byte> bytes)
{
    auto current = co_await _store.read (key);
    if (const auto *found = std::get_if<store_found_t> (&current))
        co_return found->value.bytes == bytes;
    store_write_request_t write{{missing_condition (key)}, {store_put_t{key, bytes, std::nullopt}}};
    const auto applied = co_await write_async (std::move (write));
    if (std::holds_alternative<store_write_applied_t> (applied))
        co_return true;
    current = co_await _store.read (key);
    const auto *found = std::get_if<store_found_t> (&current);
    co_return found && found->value.bytes == bytes;
}

task_t<bool> provider_location_repository_t::write_inventory (
  const aggregate_fence_t &fence,
  const std::vector<aggregate_participant_t> &participants,
  const aggregate_inventory::tree_t &inventory)
{
    for (std::size_t index = 0; index != participants.size (); ++index) {
        const auto &participant = participants[index];
        if (!co_await put_inventory_record (key_inventory_payload (fence, index),
                                            participant.authority_payload))
            co_return false;
        const auto membership =
          aggregate_inventory::membership_bytes (participant.membership_mutation);
        if (!co_await put_inventory_record (key_inventory_membership (fence, index),
                                            {membership.begin (), membership.end ()}))
            co_return false;
    }
    for (const auto &page : inventory.pages) {
        if (!co_await put_inventory_record (key_inventory_page (fence, page.body),
                                            to_bytes (page.body.dump ())))
            co_return false;
    }
    co_return co_await put_inventory_record (key_inventory_root (fence),
                                             to_bytes (inventory.root.dump ()));
}

task_t<std ::optional<std ::vector<aggregate_participant_t>>>
provider_location_repository_t::read_inventory (const aggregate_fence_t &fence,
                                                const std::string &digest,
                                                inventory_rejection_t *rejection)
{
    using reason_t = inventory_rejection_t::reason_t;
    const auto reject = [rejection] (reason_t reason, const store_key_t &key) {
        if (rejection)
            *rejection = {reason, key};
        return std::nullopt;
    };
    const auto read_record = [this, rejection] (store_key_t &key) {
        return _store.read (rejection ? key : std::move (key));
    };
    auto record_key = key_inventory_root (fence);
    try {
        const auto root_read = co_await read_record (record_key);
        const auto *root_row = std::get_if<store_found_t> (&root_read);
        if (!root_row)
            co_return reject (reason_t::missing_record, record_key);
        const auto root = parse_json (root_row->value.bytes);
        if (root.at (location_record_fields::digestSha256) != digest)
            co_return reject (reason_t::invalid_record, record_key);
        auto root_input = root;
        root_input.erase (location_record_fields::digestSha256);
        if (detail::sha256_hex (root_input.dump ()) != digest)
            co_return reject (reason_t::invalid_record, record_key);
        std::vector<aggregate_participant_t> participants;
        std::vector<json_t> pending =
          root.at (location_record_fields::topPages).get<std::vector<json_t>> ();
        std::size_t page_count = 0;
        while (!pending.empty ()) {
            auto reference = std::move (pending.back ());
            pending.pop_back ();
            record_key = key_inventory_page (fence, reference);
            const auto read = co_await read_record (record_key);
            const auto *row = std::get_if<store_found_t> (&read);
            if (!row)
                co_return reject (reason_t::missing_record, record_key);
            if (aggregate_inventory::digest_hex (row->value.bytes)
                != reference.at (location_record_fields::sha256).get<std::string> ())
                co_return reject (reason_t::page_checksum, record_key);
            auto page = parse_json (row->value.bytes);
            for (const auto *field :
                 {location_record_fields::level, location_record_fields::index,
                  location_record_fields::startIndex, location_record_fields::entryCount})
                if (page.at (field) != reference.at (field))
                    co_return reject (reason_t::invalid_record, record_key);
            if (page.at (location_record_fields::startIndex).get<std::size_t> ()
                != participants.size ())
                co_return reject (reason_t::page_order, record_key);
            const auto level = page.at (location_record_fields::level).get<std::size_t> ();
            const auto &children = page.at (location_record_fields::children);
            for (auto child = children.rbegin (); child != children.rend (); ++child) {
                if (level == 0 || child->at (location_record_fields::level) != level - 1)
                    co_return reject (reason_t::invalid_record, record_key);
                pending.push_back (*child);
            }
            for (const auto &entry : page.at (location_record_fields::entries)) {
                const auto index = participants.size ();
                auto payload_key = key_inventory_payload (fence, index);
                auto membership_key = key_inventory_membership (fence, index);
                const auto authority = co_await read_record (payload_key);
                const auto membership = co_await read_record (membership_key);
                const auto *payload = std::get_if<store_found_t> (&authority);
                const auto *mutation = std::get_if<store_found_t> (&membership);
                if (!payload)
                    co_return reject (reason_t::missing_record, payload_key);
                if (!mutation)
                    co_return reject (reason_t::missing_record, membership_key);
                if (mutation->value.bytes.empty ())
                    co_return reject (reason_t::invalid_record, membership_key);
                auto &participant = participants.emplace_back (aggregate_participant_t{
                  {entry.at (location_record_fields::authorityKey).get<std::string> ()},
                  entry.at (location_record_fields::expectedStoreVersion).get<std::string> (),
                  entry.at (location_record_fields::ownerTransition) == "newOwner"
                    ? authority_generation_transition_t::new_owner
                    : authority_generation_transition_t::preserve,
                  payload->value.bytes,
                  mutation->value.bytes});
                if (std::ranges::equal (participant.membership_mutation,
                                        aggregate_inventory::membership_bytes ({})))
                    participant.membership_mutation.clear ();
                const auto expected_entry = aggregate_inventory::entry (participant, index);
                if (expected_entry != entry) {
                    if (!rejection)
                        co_return std::nullopt;
                    if (expected_entry.at (location_record_fields::index)
                        != entry.at (location_record_fields::index))
                        co_return reject (reason_t::entry_order, record_key);
                    if (expected_entry.at (location_record_fields::authorityPayloadSha256)
                        != entry.at (location_record_fields::authorityPayloadSha256))
                        co_return reject (reason_t::participant_checksum, payload_key);
                    if (expected_entry.at (location_record_fields::membershipMutationSha256)
                        != entry.at (location_record_fields::membershipMutationSha256))
                        co_return reject (reason_t::participant_checksum, membership_key);
                    co_return reject (reason_t::invalid_record, record_key);
                }
                if (index != 0 && participants[index - 1].key.value >= participant.key.value)
                    co_return reject (reason_t::entry_order, record_key);
            }
            ++page_count;
        }
        const auto expected = aggregate_inventory::build_tree (participants);
        if (to_bytes (expected.root.dump ()) != root_row->value.bytes
            || expected.pages.size () != page_count)
            co_return reject (reason_t::invalid_record, key_inventory_root (fence));
        co_return participants;
    }
    catch (const nlohmann::json::exception &) {
        co_return reject (reason_t::invalid_record, record_key);
    }
}

task_t<std::optional<provider_location_repository_t::resolved_authority_t>>
provider_location_repository_t::resolve_authority_async (const store_key_t &key,
                                                         store_read_result_t &read)
{
    while (const auto *row = std::get_if<store_found_t> (&read)) {
        if (auto authority = co_await project_authority_async (*row))
            co_return authority;
        // A cleanup can retire the aggregate between reading a participant and
        // its dependent records. The unchanged participant is the corruption case.
        auto current = co_await _store.read (key);
        if (matches_store_version (current, row->value.version))
            authority_aggregate_codec::invalid_record ();
        read = std::move (current);
    }
    co_return std::nullopt;
}

task_t<std::optional<provider_location_repository_t::resolved_authority_t>>
provider_location_repository_t::project_authority_async (const store_found_t &row)
{
    const auto record = parse_canonical_record (row.value.bytes, location_record_fields::authority);
    auto snapshot = decode_authority (record, row.value.version.value, row.value.store_now);
    if (!snapshot.aggregate
        || !snapshot.aggregate->encoded.contains (location_record_fields::aggregateId))
        co_return resolved_authority_t{std::move (snapshot), {}};
    const auto &aggregate = snapshot.aggregate->encoded;
    const auto &id =
      authority_aggregate_codec::text (aggregate, location_record_fields::aggregateId);
    if (!detail::is_lowercase_uuid_text (id))
        authority_aggregate_codec::invalid_record ();
    const auto generation =
      authority_aggregate_codec::number (aggregate, location_record_fields::aggregateGeneration);
    const auto suffix = aggregate_inventory::key_suffix (id, generation);
    auto key = key_aggregate (suffix);
    const auto read = co_await _store.read (key);
    const auto *found = std::get_if<store_found_t> (&read);
    if (!found)
        co_return std::nullopt;
    auto state = parse_json (found->value.bytes);
    if (state.at (location_record_fields::aggregateId) != id
        || state.at (location_record_fields::aggregateGeneration) != std::to_string (generation))
        authority_aggregate_codec::invalid_record ();
    const auto status = state.at (location_record_fields::state).get<std::string> ();
    if (status == aggregate_status::preparing || status == aggregate_status::prepared) {
        snapshot.store_version =
          record.at (location_record_fields::visibleStoreVersion).get<std::string> ();
        co_return resolved_authority_t{
          std::move (snapshot),
          stored_aggregate_t{std::move (key), found->value.version, std::move (state)}};
    }
    if (status == aggregate_status::committed) {
        const auto target = decode_aggregate_target (state);
        const auto index = aggregate.at (location_record_fields::index).get<std::size_t> ();
        const auto payload = co_await _store.read (key_inventory_payload (suffix, index));
        const auto *stored = std::get_if<store_found_t> (&payload);
        if (!stored)
            co_return std::nullopt;
        if (aggregate_inventory::digest_hex (stored->value.bytes)
            != authority_aggregate_codec::text (aggregate,
                                                location_record_fields::authorityPayloadSha256))
            authority_aggregate_codec::invalid_record ();
        const auto &transition =
          authority_aggregate_codec::text (aggregate, location_record_fields::ownerTransition);
        if (transition == "newOwner") {
            // Relocation commit validates projection before publishing the root.
            // The same durable format also stores opaque application aggregates.
            snapshot.payload = project_aggregate_authority_payload (
              stored->value.bytes, snapshot.allocation.object_kind, target,
              /*require_projection=*/false);
            snapshot.owner = target.owner;
            snapshot.allocation.target = target;
            snapshot.authority_owner_generation = authority_aggregate_codec::number (
              aggregate, location_record_fields::targetAuthorityOwnerGeneration);
        } else if (transition == "preserve") {
            snapshot.payload = stored->value.bytes;
        } else {
            authority_aggregate_codec::invalid_record ();
        }
        // A participant read may precede the atomic commit observed in the root read.
        // Older writers also left the prepared participant bytes after committing the root.
        snapshot.aggregate =
          authority_aggregate_codec::commit_aggregate_authority (snapshot.aggregate);
    } else if (status != aggregate_status::aborted) {
        authority_aggregate_codec::invalid_record ();
    }
    snapshot.aggregate =
      snapshot.aggregate && snapshot.aggregate->relocation
        ? authority_aggregate_codec::replace (
            nullptr, snapshot.aggregate->encoded.at (location_record_fields::relocation))
        : nullptr;
    co_return resolved_authority_t{std::move (snapshot), {}};
}

task_t<store_write_result_t> provider_location_repository_t::write_async (
  store_write_request_t request,
  const creation_terminal_record_t *terminal,
  std::chrono::system_clock::time_point terminal_store_now,
  const char *operation,
  std::chrono::steady_clock::time_point deadline)
{
    if (terminal) {
        const auto terminal_retention =
          std::chrono::ceil<std::chrono::milliseconds> (terminal->expires_at - terminal_store_now);
        if (terminal_retention <= std::chrono::milliseconds::zero ())
            throw std::invalid_argument ("creation terminal retention elapsed before publication");
        const auto terminal_key = key_creation_terminal (terminal->operation);
        request.conditions.push_back (missing_condition (terminal_key));
        request.mutations.push_back (
          store_put_t{terminal_key, terminal->terminal_envelope, terminal_retention});
    }
    if (std::chrono::steady_clock::now () >= deadline)
        throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                     "Store cleanup deadline expired");
    auto result = co_await await_result (_store.write_as (request, operation));
    if (!result) {
        if (auto applied = co_await reconcile_write_async (request, deadline))
            co_return store_write_result_t{std::move (*applied)};
        if (result.error () != nullptr && detail::is_transient_error (result.error ()->kind ())) {
            if (std::chrono::steady_clock::now () >= deadline)
                throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                             "Store cleanup deadline expired");
            result = co_await await_result (_store.write_as (request, operation));
            if (!result)
                if (auto applied = co_await reconcile_write_async (request, deadline))
                    co_return store_write_result_t{std::move (*applied)};
        }
    }
    const auto &written = result.value ();
    if (std::holds_alternative<store_write_corrupt_t> (written))
        throw framework_exception_t (framework_error_kind_t::data_lost,
                                     "Location Store write reported corrupt data");
    if (_capacity_metrics.enabled () && std::holds_alternative<store_write_applied_t> (written)) {
        std::set<std::string> scopes;
        for (const auto &mutation : request.mutations) {
            const auto *add = std::get_if<store_add_t> (&mutation);
            if (!add)
                continue;
            const auto scope = capacity_scope_from_key (add->key.value);
            if (scope && _capacity_metrics.contains (*scope))
                scopes.insert (*scope);
        }
        for (const auto &scope : scopes)
            (void) co_await await_result (confirm_capacity (scope));
    }
    co_return written;
}

task_t<std ::optional<store_write_applied_t>>
provider_location_repository_t::reconcile_write_async (
  const store_write_request_t &request, std::chrono::steady_clock::time_point deadline)
{
    if (std::all_of (
          request.mutations.begin (), request.mutations.end (),
          [] (const auto &mutation) { return std::holds_alternative<store_add_t> (mutation); }))
        co_return std::nullopt;
    store_write_applied_t applied;
    for (const auto &mutation : request.mutations) {
        if (std::holds_alternative<store_add_t> (mutation))
            continue;
        const auto key = std::visit ([] (const auto &value) { return value.key; }, mutation);
        if (std::chrono::steady_clock::now () >= deadline)
            throw framework_exception_t (framework_error_kind_t::deadline_exceeded,
                                         "Store cleanup deadline expired");
        auto observed = co_await await_result (_store.read (key));
        if (!observed)
            co_return std::nullopt;
        const auto &read = observed.value ();
        if (const auto *put = std::get_if<store_put_t> (&mutation)) {
            const auto *found = std::get_if<store_found_t> (&read);
            if (found == nullptr || found->value.bytes != put->bytes
                || static_cast<bool> (found->value.expires_at)
                     != static_cast<bool> (put->retention))
                co_return std::nullopt;
            if (put->retention && *found->value.expires_at <= found->value.store_now)
                co_return std::nullopt;
            applied.put_versions.push_back ({key, found->value.version});
            applied.store_now = std::max (applied.store_now, found->value.store_now);
        } else {
            const auto *missing = std::get_if<store_missing_t> (&read);
            if (missing == nullptr)
                co_return std::nullopt;
            applied.store_now = std::max (applied.store_now, missing->store_now);
        }
    }
    co_return applied;
}

store_condition_t provider_location_repository_t::missing_condition (store_key_t key)
{
    return store_missing_condition_t{std::move (key)};
}

store_condition_t provider_location_repository_t::version_condition (store_key_t key,
                                                                     store_version_t version)
{
    return store_version_condition_t{std::move (key), std::move (version)};
}

store_condition_t provider_location_repository_t::version_condition (store_key_t key,
                                                                     std::string version)
{
    return version_condition (std::move (key), store_version_t{std::move (version)});
}

store_condition_t provider_location_repository_t::value_condition (store_key_t key,
                                                                   std::vector<std::byte> expected)
{
    return store_value_condition_t{std::move (key), std::move (expected)};
}

// Value conditions compare these bytes with the lease other languages
// wrote, so the field order is the golden's (store-record-v1.json).
std ::vector<std ::byte>
provider_location_repository_t::owner_lease_bytes (const location_owner_token_t &owner)
{
    const nlohmann::ordered_json record{
      {location_record_fields::recordVersion, 1},
      {location_record_fields::ownerId, owner.owner_id},
      {location_record_fields::leaseGeneration, std::to_string (owner.lease_generation)}};
    return to_bytes (record.dump ());
}

store_condition_t
provider_location_repository_t::owner_condition (const location_owner_token_t &owner)
{
    return value_condition (key_owner (owner.owner_id), owner_lease_bytes (owner));
}

store_condition_t provider_location_repository_t::condition_for (const store_key_t &key,
                                                                 const store_read_result_t &result)
{
    if (const auto *found = std::get_if<store_found_t> (&result))
        return version_condition (key, found->value.version);
    return missing_condition (key);
}

std ::vector<std ::byte> provider_location_repository_t::to_bytes (std::string_view value)
{
    const auto *first = reinterpret_cast<const std::byte *> (value.data ());
    return {first, first + value.size ()};
}

std ::string provider_location_repository_t::to_string (const std::vector<std::byte> &value)
{
    return {reinterpret_cast<const char *> (value.data ()), value.size ()};
}

provider_location_repository_t::json_t
provider_location_repository_t::parse_json (const std::vector<std::byte> &value)
{
    return json_t::parse (to_string (value));
}

// 21-location-runtime.md §2.4: the framework checks `recordVersion` on
// every canonical opaque record and fails explicitly on an unrecognized
// value instead of guessing how to read the record. A MISSING
// recordVersion is just as unrecognized as a wrong one (fail-closed --
// java is strict; dotnet went strict in f2dfa809e8). Every writer of
// the five canonical rows (MeshNode, owner lease, ClientServer, fanout
// publisher, authority) provably always emits the field, so this can
// never fire on a record this repository wrote. Provider-private rows
// (reservation, aggregate, terminal, counters, ...) are outside the
// canonical contract and are not funneled through here.
void provider_location_repository_t::require_record_version (const json_t &record,
                                                             const char *record_name)
{
    if (!record.contains (location_record_fields::recordVersion)
        || !record.at (location_record_fields::recordVersion).is_number_integer ()
        || record.at (location_record_fields::recordVersion).get<std::int64_t> () != 1) {
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     std::string ("unrecognized ") + record_name
                                       + " recordVersion");
    }
}

provider_location_repository_t::json_t
provider_location_repository_t::parse_canonical_record (const std::vector<std::byte> &value,
                                                        const char *record_name)
{
    auto record = parse_json (value);
    require_record_version (record, record_name);
    return record;
}

std ::int64_t provider_location_repository_t::parse_i64 (const std::vector<std::byte> &value)
{
    const auto decimal = to_string (value);
    if (decimal.empty () || decimal.front () == '0'
        || !std::all_of (decimal.begin (), decimal.end (), [] (unsigned char character) {
               return character >= '0' && character <= '9';
           }))
        throw std::invalid_argument ("counter is not canonical decimal");
    const auto parsed = std::stoll (decimal);
    if (parsed <= 0)
        throw std::invalid_argument ("counter is outside its valid range");
    return parsed;
}

std ::uint64_t provider_location_repository_t::read_counter (const std::vector<std::byte> &bytes,
                                                             bool generation)
{
    const auto value = parse_location_counter (to_string (bytes));
    if (!value || (generation && *value == 0))
        throw framework_exception_t (framework_error_kind_t::data_lost,
                                     "Location Store counter is invalid");
    return static_cast<std::uint64_t> (*value);
}

task_t<std ::uint64_t> provider_location_repository_t::generation_floor ()
{
    const auto cached = _generation_floor.load (std::memory_order_relaxed);
    if (cached != 0)
        co_return cached;
    const auto row = co_await _store.read (generation_floor_key);
    const auto *found = std::get_if<store_found_t> (&row);
    co_return found ? read_counter (found->value.bytes, true) : std::uint64_t{1};
}

task_t<std ::optional<std ::uint64_t>> provider_location_repository_t::issue_generation (
  const store_key_t &authority, generation_kind_t kind, store_write_request_t &write_request)
{
    const auto domain = kind == generation_kind_t::object ? "zlink:v12:object-counter"
                                                          : "zlink:v12:authority-owner-counter";
    // The authority store key already contains the canonical kind and public ID.
    const store_key_t key{domain + authority.value.substr (authority_domain.size ())};
    const auto counter = co_await _store.read (key);
    const auto *found = std::get_if<store_found_t> (&counter);
    std::uint64_t next;
    if (found)
        next = read_counter (found->value.bytes, true);
    else
        next = co_await generation_floor ();
    if (next == max_generation)
        co_return std::nullopt;
    write_request.conditions.push_back (condition_for (key, counter));
    write_request.mutations.push_back (
      store_put_t{key, to_bytes (std::to_string (next + 1)), std::nullopt});
    co_return next;
}

std ::int64_t provider_location_repository_t::owner_generation (const std::vector<std::byte> &value)
{
    return parse_i64_field (
      parse_canonical_record (value, "owner lease").at (location_record_fields::leaseGeneration));
}

owner_lease_found_t provider_location_repository_t::decode_owner_lease (const store_found_t &found)
{
    if (!found.value.expires_at)
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "Location Store owner lease record is invalid");
    const auto record = parse_canonical_record (found.value.bytes, "owner lease");
    return {{record.at (location_record_fields::ownerId).get<std::string> (),
             parse_i64_field (record.at (location_record_fields::leaseGeneration))},
            *found.value.expires_at,
            found.value.store_now};
}

std ::string provider_location_repository_t::segment (std::string_view value)
{
    return std::to_string (value.size ()) + ":" + std::string (value) + ":";
}

// NUL-delimited logical-key preimages, 21-location-runtime.md#3.4. These
// preimages -- not the internal "zlink:v11:..." scheme below -- are the
// cross-language public contract for the opaque records (MeshNode, owner
// lease, ClientServer, fanout publisher, authority, creation terminal).
// The provider hashes whatever store_key_t it receives with SHA-256, so
// provider-private keys (reservation, aggregate, lock, ...)
// keep the existing "zlink:v11:" scheme unchanged -- only these records
// need a byte-exact, cross-language preimage.
std ::string
provider_location_repository_t::preimage (std::initializer_list<std::string_view> segments)
{
    std::string result;
    std::size_t size = segments.size () == 0 ? 0 : segments.size () - 1;
    for (const auto segment : segments)
        size += segment.size ();
    result.reserve (size);
    bool first = true;
    for (const auto segment : segments) {
        if (!first)
            result.push_back ('\0');
        result.append (segment);
        first = false;
    }
    return result;
}

store_key_t provider_location_repository_t::key_owner (std::string_view owner_id)
{
    return {preimage ({"owner-lease", owner_id})};
}

std ::optional<authority_key_t>
provider_location_repository_t::authority_from_store_key (const store_key_t &key)
{
    const auto &value = key.value;
    const auto domain_end = authority_domain.size ();
    if (value.size () <= domain_end + 1 || value.compare (0, domain_end, authority_domain) != 0
        || value[domain_end] != '\0')
        return std::nullopt;
    const auto kind_start = domain_end + 1;
    const auto kind_end = value.find ('\0', kind_start);
    if (kind_end == std::string::npos)
        return std::nullopt;
    const auto kind = value.substr (kind_start, kind_end - kind_start);
    const auto id = value.substr (kind_end + 1);
    if (kind == "actor")
        return actor_authority_key (id);
    if (kind == "spot")
        return spot_authority_key (id);
    return std::nullopt;
}

std ::string provider_location_repository_t::prefix_authority (std::string_view key_prefix)
{
    if (key_prefix.empty ())
        return preimage ({authority_domain, ""});
    // A kind prefix is the codec prefix followed by one kind byte and ':'.
    const auto &codec_prefix = authority_key_codec_detail::prefix;
    if (key_prefix.size () != codec_prefix.size () + 2 || !key_prefix.starts_with (codec_prefix)
        || key_prefix.back () != ':')
        throw std::invalid_argument ("unsupported authority scan prefix");
    return preimage (
      {authority_domain, authority_kind_name (key_prefix[codec_prefix.size ()]), ""});
}

std ::string_view provider_location_repository_t::authority_kind_name (char kind)
{
    if (kind == 'a')
        return "actor";
    if (kind == 's')
        return "spot";
    throw std::invalid_argument ("unsupported authority kind");
}

store_key_t provider_location_repository_t::key_authority (std::string_view value)
{
    const auto decoded = authority_key_codec_detail::decode_authority_key (value);
    if (!decoded)
        throw std::invalid_argument ("authority store key requires a valid identity");
    return {preimage ({authority_domain, authority_kind_name (decoded->kind), decoded->object_id})};
}

store_key_t provider_location_repository_t::key_creation_terminal (
  const creation_operation_identity_t &operation)
{
    const auto fixed_hex = [] (std::uint64_t value) {
        std::string result;
        result.reserve (16);
        for (int shift = 60; shift >= 0; shift -= 4)
            result.push_back (
              zlink::framework::detail::lowercase_hex_digits[(value >> shift) & 0x0f]);
        return result;
    };
    const auto source_rid = hex (to_bytes (operation.source_node_rid.value ()));
    const auto source_generation = std::to_string (operation.source_node_generation);
    const auto operation_id =
      fixed_hex (operation.operation_id.high) + fixed_hex (operation.operation_id.low);
    return {preimage ({"creation-terminal", source_rid, source_generation, operation_id})};
}

store_key_t provider_location_repository_t::key_aggregate (std::string_view suffix)
{
    return {std::string (prefix) + "aggregate:" + std::string (suffix)};
}

store_key_t provider_location_repository_t::key_aggregate (const aggregate_fence_t &fence)
{
    return key_aggregate (aggregate_inventory::key_suffix (fence));
}

std ::string provider_location_repository_t::inventory_prefix (std::string_view suffix)
{
    return std::string (prefix) + "aggregate-inventory:" + std::string (suffix);
}

store_key_t provider_location_repository_t::key_inventory_root (const aggregate_fence_t &fence)
{
    return {inventory_prefix (aggregate_inventory::key_suffix (fence)) + ":root"};
}

store_key_t provider_location_repository_t::key_inventory_page (const aggregate_fence_t &fence,
                                                                const json_t &page)
{
    return {inventory_prefix (aggregate_inventory::key_suffix (fence))
            + ":page:" + page.at (location_record_fields::level).dump () + ":"
            + page.at (location_record_fields::index).dump ()};
}

store_key_t provider_location_repository_t::key_inventory_payload (std::string_view suffix,
                                                                   std::size_t index)
{
    return {inventory_prefix (suffix) + ":participant:" + std::to_string (index)
            + ":authorityPayload"};
}

store_key_t provider_location_repository_t::key_inventory_payload (const aggregate_fence_t &fence,
                                                                   std::size_t index)
{
    return key_inventory_payload (aggregate_inventory::key_suffix (fence), index);
}

store_key_t
provider_location_repository_t::key_inventory_membership (const aggregate_fence_t &fence,
                                                          std::size_t index)
{
    return {inventory_prefix (aggregate_inventory::key_suffix (fence))
            + ":participant:" + std::to_string (index) + ":membershipMutation"};
}

std ::string provider_location_repository_t::object_key (const object_creation_key_t &key)
{
    return (key.kind == placement_object_kind_t::actor ? actor_authority_key (key.global_id)
                                                       : spot_authority_key (key.global_id))
      .value;
}

std ::string provider_location_repository_t::hex (const std::vector<std::byte> &value)
{
    return zlink::framework::detail::encode_hex (std::span<const std::byte> (value));
}

std ::vector<std ::byte> provider_location_repository_t::unhex (std::string_view value)
{
    if (value.size () % 2 != 0)
        throw std::invalid_argument ("hex payload has an odd length");
    const auto digit = [] (char item) -> unsigned {
        if (item >= '0' && item <= '9')
            return static_cast<unsigned> (item - '0');
        if (item >= 'a' && item <= 'f')
            return static_cast<unsigned> (item - 'a' + 10);
        if (item >= 'A' && item <= 'F')
            return static_cast<unsigned> (item - 'A' + 10);
        throw std::invalid_argument ("hex payload contains an invalid digit");
    };
    std::vector<std::byte> result;
    result.reserve (value.size () / 2);
    for (std::size_t index = 0; index < value.size (); index += 2)
        result.push_back (
          static_cast<std::byte> ((digit (value[index]) << 4) | digit (value[index + 1])));
    return result;
}

std ::string provider_location_repository_t::prefix_mesh (std::string_view mesh_name)
{
    return preimage ({"mesh-node", mesh_name, ""});
}

store_key_t provider_location_repository_t::key_mesh (std::string_view mesh_name,
                                                      const zlink::routing_id_t &rid)
{
    const auto rid_hex = rid.to_hex ();
    return {preimage ({"mesh-node", mesh_name, rid_hex})};
}

std ::string provider_location_repository_t::raw_rid (const zlink::routing_id_t &rid)
{
    return {reinterpret_cast<const char *> (rid.data ()), rid.size ()};
}

std ::string provider_location_repository_t::capacity_prefix (std::string_view mesh_name,
                                                              std::string_view rid_hex)
{
    return preimage ({capacity_domain, mesh_name, rid_hex, ""});
}

std ::optional<std ::string>
provider_location_repository_t::capacity_scope_from_key (std::string_view key)
{
    const auto prefix_length = capacity_domain.size () + 1;
    if (!key.starts_with (capacity_domain) || key.size () <= prefix_length
        || key[capacity_domain.size ()] != '\0')
        return std::nullopt;
    const auto mesh_end = key.find ('\0', prefix_length);
    const auto rid_end = key.find ('\0', mesh_end + 1);
    return std::string (key.substr (0, rid_end + 1));
}

std ::string provider_location_repository_t::capacity_counter_key (std::string_view scope,
                                                                   std::string_view dimension,
                                                                   std::string_view state)
{
    return std::string (scope) + std::string (dimension) + '\0' + std::string (state);
}

std ::string provider_location_repository_t::capacity_scope (const object_creation_target_t &target)
{
    return capacity_prefix (target.mesh_name, hex (to_bytes (target.node_rid.value ())));
}

std ::string provider_location_repository_t::prefix_client_server (std::string_view channel_name)
{
    return preimage ({"client-server", channel_name, ""});
}

store_key_t provider_location_repository_t::key_client_server (std::string_view channel_name,
                                                               const zlink::routing_id_t &rid)
{
    const auto rid_hex = rid.to_hex ();
    return {preimage ({"client-server", channel_name, rid_hex})};
}

std ::string provider_location_repository_t::prefix_fanout (std::string_view channel_name)
{
    return preimage ({"fanout-publisher", channel_name, ""});
}

store_key_t provider_location_repository_t::key_fanout (std::string_view channel_name,
                                                        const zlink::routing_id_t &rid)
{
    const auto rid_hex = rid.to_hex ();
    return {preimage ({"fanout-publisher", channel_name, rid_hex})};
}

task_t<location_write_result_t> provider_location_repository_t::update_descriptor (
  store_key_t row_key,
  std::string owner_id,
  std::int64_t lease_generation,
  std::uint64_t lifecycle_generation,
  std::uint64_t descriptor_revision,
  json_t record,
  location_write_intent_t intent,
  std::function<bool (const json_t &)> immutable_fields_equal)
{
    const auto read_sequence = reclaim_read_sequence ();
    const bool mesh =
      record.at (location_record_fields::descriptor).contains (location_record_fields::meshName);
    const auto lease_key = key_owner (owner_id);
    auto lease = co_await _store.read (lease_key);
    const auto *live_lease = std::get_if<store_found_t> (&lease);
    if (!live_lease || owner_generation (live_lease->value.bytes) != lease_generation)
        co_return location_write_result_t{location_write_status_t::ignored_stale, 0, {}};

    auto current = co_await _store.read (row_key);
    // The write-generation counter is provider-private bookkeeping (it
    // only gates exhaustion on non-renew intents; §2.4's canonical
    // record shape has no room for it) reparented onto the provider's
    // own opaque per-key version -- the same trick checklist C-4d
    // applies to the authority store's store_version -- instead of a
    // value this store used to persist inside the record body as
    // "generation". `generation` here is therefore no longer 1:1 with
    // any prior call's return value; it is a best-effort exhaustion
    // bound, skipped when the provider version isn't a plain integer.
    std::uint64_t generation = 1;
    store_condition_t row_condition;
    location_owner_token_t observed_owner;
    if (const auto *found = std::get_if<store_found_t> (&current)) {
        auto stored =
          parse_canonical_record (found->value.bytes, location_record_fields::descriptor);
        std::uint64_t provider_generation = 0;
        bool provider_generation_known = false;
        try {
            provider_generation = std::stoull (found->value.version.value);
            provider_generation_known = true;
        }
        catch (...) {
        }
        const auto stored_owner = record_owner_id (stored);
        const auto stored_lease = record_lease_generation (stored);
        observed_owner = {stored_owner, stored_lease};
        const auto previous_owner = co_await _store.read (key_owner (stored_owner));
        const auto *previous_lease = std::get_if<store_found_t> (&previous_owner);
        const auto previous_owner_live =
          previous_lease
          && owner_lease_is_live (decode_owner_lease (*previous_lease),
                                  {stored_owner, stored_lease});
        if (intent == location_write_intent_t::new_claim
            || intent == location_write_intent_t::fixed_rid_new_claim
            || (intent == location_write_intent_t::renew && mesh)) {
            auto previous = stored;
            auto requested = record;
            previous.at (location_record_fields::descriptor)
              .erase (location_record_fields::updatedAt);
            previous.at (location_record_fields::descriptor)
              .erase (location_record_fields::updatedAtEpochMs);
            requested.at (location_record_fields::descriptor)
              .erase (location_record_fields::updatedAt);
            requested.at (location_record_fields::descriptor)
              .erase (location_record_fields::updatedAtEpochMs);
            if (previous == requested) {
                retain_reclaim_observation (row_key.value, std::nullopt, read_sequence);
                co_return location_write_result_t::stored (
                  static_cast<std::int64_t> (provider_generation_known ? provider_generation : 1),
                  found->value.store_now);
            }
        }
        if ((intent == location_write_intent_t::new_claim
             || intent == location_write_intent_t::fixed_rid_new_claim)
            && previous_owner_live) {
            retain_reclaim_observation (row_key.value, std::nullopt, read_sequence);
            co_return location_write_result_t{location_write_status_t::rejected_conflict, 0, {}};
        }
        if (intent == location_write_intent_t::fixed_rid_new_claim
            && !reclaim_wait_elapsed (row_key.value, {stored_owner, stored_lease}, false,
                                      read_sequence)) {
            const auto observed = co_await _store.read (row_key);
            if (!matches_store_version (observed, found->value.version))
                co_return location_write_result_t{location_write_status_t::ignored_stale, 0, {}};
            co_return location_write_result_t{location_write_status_t::waiting, 0, {}};
        }
        if (intent == location_write_intent_t::takeover && previous_owner_live)
            co_return location_write_result_t{location_write_status_t::ignored_stale, 0, {}};
        if (intent == location_write_intent_t::renew) {
            if (stored_owner != owner_id
                || (mesh ? stored_lease > lease_generation : stored_lease != lease_generation)
                || record_lifecycle_generation (stored) != lifecycle_generation
                || descriptor_revision <= record_descriptor_revision (stored)
                || !immutable_fields_equal (stored))
                co_return location_write_result_t{location_write_status_t::ignored_stale, 0, {}};
        } else if (provider_generation_known
                   && provider_generation == std::numeric_limits<std::uint64_t>::max ()) {
            throw framework_exception_t (framework_error_kind_t::internal_failure,
                                         "descriptor generation exhausted");
        }
        generation = provider_generation_known ? provider_generation + 1 : 1;
        row_condition = version_condition (row_key, found->value.version);
    } else {
        if (intent == location_write_intent_t::fixed_rid_new_claim) {
            if (!reclaim_wait_elapsed (row_key.value, {}, false, read_sequence))
                co_return location_write_result_t{location_write_status_t::waiting, 0, {}};
        } else
            retain_reclaim_observation (row_key.value, std::nullopt, read_sequence);
        if (intent == location_write_intent_t::renew)
            co_return location_write_result_t{location_write_status_t::ignored_stale, 0, {}};
        row_condition = missing_condition (row_key);
    }
    auto encoded = to_bytes (record.dump ());
    store_write_request_t write_request{
      {owner_condition ({owner_id, lease_generation}), std::move (row_condition)},
      {store_put_t{row_key, std::move (encoded), std::nullopt}}};
    auto result = co_await write_async (std::move (write_request));
    if (const auto *applied = std::get_if<store_write_applied_t> (&result)) {
        if (observed_owner.owner_id != owner_id
            || observed_owner.lease_generation != lease_generation)
            remove_reclaim_observation (row_key.value, observed_owner);
        co_return location_write_result_t::stored (static_cast<std::int64_t> (generation),
                                                   applied->store_now);
    }
    co_return location_write_result_t{location_write_status_t::ignored_stale, 0, {}};
}

task_t<location_write_status_t> provider_location_repository_t::remove_descriptor (
  store_key_t row_key, location_owner_token_t owner, std::chrono::steady_clock::time_point deadline)
{
    const auto read_sequence = reclaim_read_sequence ();
    auto current = co_await _store.read (row_key);
    const auto *found = std::get_if<store_found_t> (&current);
    if (!found) {
        remove_reclaim_observation (row_key.value, owner, read_sequence);
        co_return location_write_status_t::ignored_stale;
    }
    const auto record =
      parse_canonical_record (found->value.bytes, location_record_fields::descriptor);
    if (record_owner_id (record) != owner.owner_id
        || record_lease_generation (record) != owner.lease_generation)
        co_return location_write_status_t::ignored_stale;
    store_write_request_t result_request{{version_condition (row_key, found->value.version)},
                                         {store_delete_t{row_key}}};
    auto result =
      co_await write_async (std::move (result_request), nullptr, {}, "compare_exchange", deadline);
    if (std::holds_alternative<store_write_applied_t> (result)) {
        remove_reclaim_observation (row_key.value, owner);
        co_return location_write_status_t::stored;
    }
    co_return location_write_status_t::ignored_stale;
}

// §2.4 generation fields are JSON strings; the descriptor sub-object's
// own copies of these fields (kept for `same_mesh_immutable`/decode
// round-tripping) still use plain JSON numbers, so this accepts both.
std ::int64_t provider_location_repository_t::parse_i64_field (const json_t &value)
{
    return value.is_string () ? std::stoll (value.get<std::string> ()) : value.get<std::int64_t> ();
}

std ::uint64_t provider_location_repository_t::parse_u64_field (const json_t &value)
{
    return value.is_string () ? std::stoull (value.get<std::string> ())
                              : value.get<std::uint64_t> ();
}

std ::string provider_location_repository_t::record_owner_id (const json_t &record)
{
    if (record.contains (location_record_fields::ownerId))
        return record.at (location_record_fields::ownerId).get<std::string> ();
    return record.at (location_record_fields::descriptor)
      .at (location_record_fields::ownerId)
      .get<std::string> ();
}

std ::int64_t provider_location_repository_t::record_lease_generation (const json_t &record)
{
    if (record.contains (location_record_fields::leaseGeneration))
        return parse_i64_field (record.at (location_record_fields::leaseGeneration));
    return parse_i64_field (
      record.at (location_record_fields::descriptor).at (location_record_fields::leaseGeneration));
}

std ::uint64_t provider_location_repository_t::record_lifecycle_generation (const json_t &record)
{
    if (record.contains (location_record_fields::lifecycleGeneration))
        return parse_u64_field (record.at (location_record_fields::lifecycleGeneration));
    return parse_u64_field (record.at (location_record_fields::descriptor)
                              .at (location_record_fields::lifecycleGeneration));
}

std ::uint64_t provider_location_repository_t::record_descriptor_revision (const json_t &record)
{
    if (record.contains (location_record_fields::descriptorRevision))
        return parse_u64_field (record.at (location_record_fields::descriptorRevision));
    return parse_u64_field (record.at (location_record_fields::descriptor)
                              .at (location_record_fields::descriptorRevision));
}

std ::int64_t provider_location_repository_t::unix_ms (std::chrono::system_clock::time_point value)
{
    return std::chrono::duration_cast<std::chrono::milliseconds> (value.time_since_epoch ())
      .count ();
}

std ::chrono ::system_clock ::time_point
provider_location_repository_t::from_unix_ms (std::int64_t value)
{
    return std::chrono::system_clock::time_point{std::chrono::milliseconds{value}};
}

provider_location_repository_t::json_t
provider_location_repository_t::encode_owner (const location_owner_token_t &value)
{
    return {{location_record_fields::ownerId, value.owner_id},
            {location_record_fields::leaseGeneration, value.lease_generation}};
}

location_owner_token_t provider_location_repository_t::decode_owner (const json_t &value)
{
    return {value.at (location_record_fields::ownerId).get<std::string> (),
            parse_i64_field (value.at (location_record_fields::leaseGeneration))};
}

bool provider_location_repository_t::same_owner (const location_owner_token_t &left,
                                                 const location_owner_token_t &right)
{
    return left.owner_id == right.owner_id && left.lease_generation == right.lease_generation;
}

bool provider_location_repository_t::owner_lease_is_live (const owner_lease_found_t &lease,
                                                          const location_owner_token_t &owner)
{
    return same_owner (lease.token, owner) && lease.lease_expires_at > lease.store_now;
}

task_t<bool> provider_location_repository_t::owner_is_live_async (location_owner_token_t owner)
{
    co_return (co_await read_live_owner_async (std::move (owner))).has_value ();
}

task_t<std ::optional<store_found_t>>
provider_location_repository_t::read_live_owner_async (location_owner_token_t owner)
{
    auto current = co_await _store.read (key_owner (owner.owner_id));
    const auto *found = std::get_if<store_found_t> (&current);
    if (!found)
        co_return std::nullopt;
    const auto lease = decode_owner_lease (*found);
    if (lease.token.owner_id != owner.owner_id)
        throw framework_exception_t (framework_error_kind_t::internal_failure,
                                     "Location Store owner lease record is invalid");
    if (!owner_lease_is_live (lease, owner))
        co_return std::nullopt;
    co_return *found;
}

provider_location_repository_t::json_t
provider_location_repository_t::encode_target (const object_creation_target_t &value)
{
    // nodeGeneration is the 21-location-runtime.md#2.4 canonical alias
    // for nodeLifecycleGeneration (kept for decode_target/same_target).
    return {
      {location_record_fields::meshName, value.mesh_name},
      {location_record_fields::nodeRid, value.node_rid.value ()},
      {location_record_fields::nodeLifecycleGeneration, value.node_lifecycle_generation},
      {location_record_fields::nodeGeneration, generation_string (value.node_lifecycle_generation)},
      {location_record_fields::owner, encode_owner (value.owner)}};
}

object_creation_target_t provider_location_repository_t::decode_target (const json_t &value)
{
    return {
      value.at (location_record_fields::meshName).get<std::string> (),
      node_rid_t::from_string (value.at (location_record_fields::nodeRid).get<std::string> ()),
      value.contains (location_record_fields::nodeLifecycleGeneration)
        ? value.at (location_record_fields::nodeLifecycleGeneration).get<std::uint64_t> ()
        : parse_u64_field (value.at (location_record_fields::nodeGeneration)),
      decode_owner (value.at (location_record_fields::owner))};
}

const char *provider_location_repository_t::object_kind3_name (placement_object_kind_t value)
{
    return store_enum_name (value, object_kind_names, placement_object_kind_t::user_spot);
}

placement_object_kind_t
provider_location_repository_t::parse_object_kind3 (const std::string &value)
{
    return parse_store_enum (value, object_kind_names, placement_object_kind_t::user_spot);
}

// `actorSlots`/`spotSlots`/`spotType{objectKind:int,...,slots}`).
provider_location_repository_t::json_t
provider_location_repository_t::encode_bundle (const placement_capacity_bundle_t &value)
{
    json_t spot_type = nullptr;
    if (value.spot_type)
        spot_type = {
          {location_record_fields::objectKind, object_kind3_name (value.spot_type->object_kind)},
          {location_record_fields::stableType, value.spot_type->stable_type},
          {location_record_fields::count, value.spot_type->slots}};
    return {{location_record_fields::actors, value.actor_slots},
            {location_record_fields::spots, value.spot_slots},
            {location_record_fields::spotType, std::move (spot_type)}};
}

placement_capacity_bundle_t provider_location_repository_t::decode_bundle (const json_t &value)
{
    placement_capacity_bundle_t result;
    result.actor_slots = value.at (location_record_fields::actors).get<std::uint32_t> ();
    result.spot_slots = value.at (location_record_fields::spots).get<std::uint32_t> ();
    if (value.contains (location_record_fields::spotType)
        && !value.at (location_record_fields::spotType).is_null ()) {
        const auto &spot = value.at (location_record_fields::spotType);
        result.spot_type = spot_type_capacity_delta_t{
          parse_object_kind3 (spot.at (location_record_fields::objectKind).get<std::string> ()),
          spot.at (location_record_fields::stableType).get<std::string> (),
          static_cast<std::uint32_t> (
            spot.at (location_record_fields::count).get<std::uint64_t> ())};
    }
    return result;
}

const char *
provider_location_repository_t::allocation_state_name (placement_allocation_state_t value)
{
    return store_enum_name (value, allocation_state_names, placement_allocation_state_t::reserved);
}

placement_allocation_state_t
provider_location_repository_t::parse_allocation_state (const json_t &value)
{
    if (value.is_string ())
        return parse_store_enum (value.get<std::string> (), allocation_state_names,
                                 placement_allocation_state_t::reserved);
    return static_cast<placement_allocation_state_t> (value.get<int> ());
}

// §2.4's canonical allocation.descriptor is just {meshName,routingIdHex}
// -- no owner, no nodeLifecycleGeneration -- because the allocation is
// always written together with the authority envelope's ownerId/
// ownerLeaseGeneration, and authority_retarget_t/reserve_once/aggregate
// commit all set snapshot.owner and snapshot.allocation.target.owner to
// the identical owner token in the same mutation, so the envelope owner
// losslessly reconstructs it on decode. This is a separate helper from
// encode_target (kept for the fence/terminal-record shape, which is not
// golden-pinned and still needs owner+nodeLifecycleGeneration for its
// own CAS bookkeeping).
//
// object_creation_target_t::node_rid is an opaque raw-bytes token
// (read_target_descriptor reconstructs a routing_id_t from it via
// `routing_id_t::from(std::string(node_rid.value()))`, i.e. the bytes
// are used verbatim, not parsed as hex/decimal/UTF-8) -- so the decode
// side below must hand back those same raw bytes, not
// routing_id_t::to_string()'s printable/4-byte-decimal/UUID
// special-casing, or a non-printable/non-4/16-byte id round-trips to a
// node_rid_t that no longer resolves to the same mesh row.
provider_location_repository_t::json_t
provider_location_repository_t::encode_target_descriptor (const object_creation_target_t &value)
{
    return {{location_record_fields::meshName, value.mesh_name},
            {location_record_fields::routingIdHex,
             zlink::routing_id_t::from (std::string (value.node_rid.value ())).to_hex ()}};
}

object_creation_target_t provider_location_repository_t::decode_target_descriptor (
  const json_t &value, location_owner_token_t owner, std::uint64_t node_lifecycle_generation)
{
    const auto rid = zlink::routing_id_t::from_hex (
      value.at (location_record_fields::routingIdHex).get<std::string> ());
    return {value.at (location_record_fields::meshName).get<std::string> (),
            node_rid_t::from_string (
              std::string (reinterpret_cast<const char *> (rid.data ()), rid.size ())),
            node_lifecycle_generation, std::move (owner)};
}

// §2.4's canonical allocation shape uses `state`/`objectKind` as strings
// (objectKind is the three-way actor|userSpot|instanceSpot spelling,
// shared with encode_bundle's spotType -- no separate spotKind field).
provider_location_repository_t::json_t
provider_location_repository_t::encode_allocation (const placement_allocation_t &value)
{
    return {{location_record_fields::state, allocation_state_name (value.state)},
            {location_record_fields::objectKind, object_kind3_name (value.object_kind)},
            {location_record_fields::stableType, value.stable_type},
            {location_record_fields::descriptor, encode_target_descriptor (value.target)},
            {location_record_fields::descriptorLifecycleGeneration,
             generation_string (value.target.node_lifecycle_generation)},
            {location_record_fields::capacity, encode_bundle (value.capacity_bundle)}};
}

placement_allocation_t
provider_location_repository_t::decode_allocation (const json_t &value,
                                                   const location_owner_token_t &owner)
{
    return {parse_allocation_state (value.at (location_record_fields::state)),
            parse_object_kind3 (value.at (location_record_fields::objectKind).get<std::string> ()),
            value.at (location_record_fields::stableType).get<std::string> (),
            decode_target_descriptor (
              value.at (location_record_fields::descriptor), owner,
              parse_u64_field (value.at (location_record_fields::descriptorLifecycleGeneration))),
            decode_bundle (value.at (location_record_fields::capacity))};
}

provider_location_repository_t::json_t provider_location_repository_t::encode_pending (
  const std::optional<pending_object_creation_t> &value)
{
    if (!value)
        return nullptr;
    return {{location_record_fields::reservationId, value->reservation_id},
            {location_record_fields::requestContentReference, value->request_content_reference},
            {location_record_fields::requestSha256, hex (value->request_sha256)},
            {location_record_fields::requestEncodedSize,
             static_cast<std::uint64_t> (value->request_encoded_size)}};
}

std ::optional<pending_object_creation_t>
provider_location_repository_t::decode_pending (const json_t &value)
{
    if (value.is_null ())
        return std::nullopt;
    return pending_object_creation_t{
      value.at (location_record_fields::reservationId).get<std::string> (),
      value.at (location_record_fields::requestContentReference).get<std::string> (),
      unhex_array<32> (value.at (location_record_fields::requestSha256).get<std::string> ()),
      static_cast<std::uint32_t> (
        parse_u64_field (value.at (location_record_fields::requestEncodedSize)))};
}

// 21-location-runtime.md#2.4's canonical authority envelope. `payload`
// is base64 (was hex -- checklist C-4's explicitly named cpp
// conversion); `objectGeneration`/`authorityOwnerGeneration` and the
// flat `ownerId`/`ownerLeaseGeneration` (not a nested `owner` object,
// unlike the generic record) are JSON strings. There is no `storeVersion`
// field (checklist C-4d): the CAS token is reparented onto the
// provider's own opaque per-key version (store_found_t.value.version /
// store_write_applied_t.put_versions), threaded in via decode_authority's
// `provider_version` parameter and compare_exchange_authority's post-write
// lookup, instead of a counter this store used to maintain inside
// the record body.
std ::vector<std ::byte>
provider_location_repository_t::encode_authority (const authority_snapshot_t &value,
                                                  std::string_view visible_version)
{
    json_t encoded{
      {location_record_fields::recordVersion, 1},
      {location_record_fields::payload, base64_encode (value.payload)},
      {location_record_fields::objectGeneration, generation_string (value.object_generation)},
      {location_record_fields::authorityOwnerGeneration,
       generation_string (value.authority_owner_generation)},
      {location_record_fields::ownerId, value.owner.owner_id},
      {location_record_fields::ownerLeaseGeneration,
       generation_string (value.owner.lease_generation)},
      {location_record_fields::allocation, encode_allocation (value.allocation)},
      {location_record_fields::pendingCreation, encode_pending (value.pending_creation)}};
    if (value.aggregate)
        encoded[location_record_fields::aggregate] = value.aggregate->encoded;
    if (!visible_version.empty ())
        encoded[location_record_fields::visibleStoreVersion] = visible_version;
    return to_bytes (encoded.dump ());
}

authority_snapshot_t
provider_location_repository_t::decode_authority (const json_t &value,
                                                  std::string provider_version,
                                                  std::chrono::system_clock::time_point store_now)
{
    // Fail-closed on absent AND present-unknown recordVersion (spec 21
    // §2.4); tolerating absence would guess at the record layout.
    const auto owner =
      value.contains (location_record_fields::owner)
        ? decode_owner (value.at (location_record_fields::owner))
        : location_owner_token_t{
            value.at (location_record_fields::ownerId).get<std::string> (),
            parse_i64_field (value.at (location_record_fields::ownerLeaseGeneration))};
    // Clean break (checklist C-4): payload was hex, now base64. There is
    // no dual-read fallback -- the whole opaque-record key/value scheme
    // changed in the same conversion, so no pre-conversion record can be
    // found under these keys to begin with.
    return {std::move (provider_version),
            base64_decode (value.at (location_record_fields::payload).get<std::string> ()),
            parse_u64_field (value.at (location_record_fields::objectGeneration)),
            parse_u64_field (value.at (location_record_fields::authorityOwnerGeneration)),
            owner,
            store_now,
            decode_allocation (value.at (location_record_fields::allocation), owner),
            decode_pending (value.at (location_record_fields::pendingCreation)),
            value.contains (location_record_fields::aggregate)
              ? authority_aggregate_codec::read (value.at (location_record_fields::aggregate))
              : nullptr};
}

authority_snapshot_t
provider_location_repository_t::decode_authority (const std::vector<std::byte> &bytes,
                                                  const store_version_t &provider_version,
                                                  std::chrono::system_clock::time_point store_now)
{
    return decode_authority (parse_canonical_record (bytes, location_record_fields::authority),
                             provider_version.value, store_now);
}

// checklist C-4d's matches_reservation(): identifies a reservation by
// reservation_id (already unique per attempt -- derived from
// object_generation/authority_owner_generation, both also compared
// below) rather than the placeholder expected_store_version the
// reservation record was written with before the real value was known
// (see reserve_once).
bool provider_location_repository_t::same_fence (const object_reservation_fence_t &left,
                                                 const object_reservation_fence_t &right)
{
    return left.reservation_id == right.reservation_id
           && left.object_generation == right.object_generation
           && left.authority_owner_generation == right.authority_owner_generation
           && left.target.mesh_name == right.target.mesh_name
           && left.target.node_rid.value () == right.target.node_rid.value ()
           && left.target.node_lifecycle_generation == right.target.node_lifecycle_generation
           && same_owner (left.target.owner, right.target.owner)
           && encode_bundle (left.capacity_bundle) == encode_bundle (right.capacity_bundle);
}

task_t<authority_compare_exchange_result_t> provider_location_repository_t::authority_conflict (
  const store_key_t &key,
  store_read_result_t current,
  std::optional<framework_error_kind_t> membership_failure)
{
    if (auto observed = co_await resolve_authority_async (key, current))
        co_return authority_compare_exchange_result_t{
          authority_conflict_t{std::move (observed->snapshot), membership_failure}};
    co_return authority_compare_exchange_result_t{authority_conflict_t{
      authority_missing_t{std::get<store_missing_t> (current).store_now}, membership_failure}};
}

// The post-write CAS token for a row: the provider's own opaque
// per-key version for `key` out of a successful write's put_versions,
// i.e. the value this store now uses as authority_snapshot_t::
// store_version (checklist C-4d's reparenting away from a record-body
// counter).
std ::string provider_location_repository_t::version_of (const store_write_applied_t &applied,
                                                         const store_key_t &key)
{
    for (const auto &entry : applied.put_versions)
        if (entry.key.value == key.value)
            return entry.version.value;
    return {};
}

provider_location_repository_t::json_t
provider_location_repository_t::encode (const capacity_usage_t &value)
{
    return {{location_record_fields::active, value.active},
            {location_record_fields::reserved, value.reserved},
            {location_record_fields::limit, value.limit}};
}

capacity_usage_t provider_location_repository_t::decode_capacity_usage (const json_t &value)
{
    return {value.at (location_record_fields::active).get<std::uint64_t> (),
            value.at (location_record_fields::reserved).get<std::uint64_t> (),
            value.at (location_record_fields::limit).get<std::int32_t> ()};
}

const char *provider_location_repository_t::runtime_state_name (framework_runtime_state_t value)
{
    return store_enum_name (value, runtime_state_names, framework_runtime_state_t::preparing);
}

framework_runtime_state_t
provider_location_repository_t::parse_runtime_state (const std::string &value)
{
    return parse_store_enum (value, runtime_state_names, framework_runtime_state_t::preparing);
}

const char *
provider_location_repository_t::maintenance_policy_name (maintenance_policy_kind_t value)
{
    return store_enum_name (value, maintenance_policy_names,
                            maintenance_policy_kind_t::unspecified);
}

maintenance_policy_kind_t
provider_location_repository_t::parse_maintenance_policy (const std::string &value)
{
    return parse_store_enum (value, maintenance_policy_names,
                             maintenance_policy_kind_t::unspecified);
}

const char *provider_location_repository_t::object_role_name (object_role_t value)
{
    return object_role_names.at (static_cast<std::size_t> (value));
}

object_role_t provider_location_repository_t::parse_object_role (const std::string &value)
{
    const auto found = std::find (object_role_names.begin (), object_role_names.end (), value);
    return found == object_role_names.end ()
             ? object_role_t::none
             : static_cast<object_role_t> (std::distance (object_role_names.begin (), found));
}

// 21-location-runtime.md#2.4's canonical mesh node descriptor shape:
// camelCase field names, generation-typed fields as JSON strings,
// enums spelled out (objectKind/policy/objectRole/state), capacity's
// spotTypes entries flattened (no nested "usage"), and no `rid`/
// `nodeGeneration`/`role` provider-internal aliases (checklist C-4d).
provider_location_repository_t::json_t
provider_location_repository_t::encode (const mesh_node_descriptor_t &value)
{
    json_t capabilities = json_t::array ();
    for (const auto &item : value.object_capabilities)
        capabilities.push_back (
          {{location_record_fields::objectKind, object_kind3_name (item.object_kind)},
           {location_record_fields::stableType, item.stable_type},
           {location_record_fields::policy, maintenance_policy_name (item.policy)},
           {location_record_fields::hasSnapshotAdapter, item.has_snapshot_adapter},
           {location_record_fields::limit, item.spot_limit},
           {location_record_fields::entryAccepted, item.entry_accepted}});
    json_t spot_types = json_t::array ();
    for (const auto &item : value.capacity.spot_types)
        spot_types.push_back (
          {{location_record_fields::objectKind, object_kind3_name (item.object_kind)},
           {location_record_fields::stableType, item.stable_type},
           {location_record_fields::active, item.usage.active},
           {location_record_fields::reserved, item.usage.reserved},
           {location_record_fields::limit, item.usage.limit}});
    return {
      {location_record_fields::meshName, value.mesh_name},
      {location_record_fields::routingIdHex, value.rid.to_hex ()},
      {location_record_fields::lifecycleGeneration, generation_string (value.lifecycle_generation)},
      {location_record_fields::descriptorRevision, generation_string (value.descriptor_revision)},
      {location_record_fields::endpoint, value.endpoint},
      {location_record_fields::entrySpotId,
       value.entry_spot_id ? json_t (*value.entry_spot_id) : json_t (nullptr)},
      {location_record_fields::channelWeights, value.channel_weights},
      {location_record_fields::applicationVersion, generation_string (value.application_version)},
      {location_record_fields::objectCapabilities, std::move (capabilities)},
      {location_record_fields::objectRole, object_role_name (value.object_role)},
      {location_record_fields::placementWeight, value.placement_weight},
      {location_record_fields::capacity,
       {{location_record_fields::actors, encode (value.capacity.actors)},
        {location_record_fields::spots, encode (value.capacity.spots)},
        {location_record_fields::spotTypes, std::move (spot_types)}}},
      {location_record_fields::activationConcurrency,
       {{location_record_fields::active, value.activation_concurrency.active},
        {location_record_fields::limit, value.activation_concurrency.limit}}},
      {location_record_fields::maintenanceWave,
       value.maintenance_wave ? json_t (*value.maintenance_wave) : json_t (nullptr)},
      {location_record_fields::state, runtime_state_name (value.state)},
      {location_record_fields::securityIdentity, value.security_identity},
      {location_record_fields::ownerId, value.owner_id},
      {location_record_fields::leaseGeneration, generation_string (value.lease_generation)},
      {location_record_fields::updatedAtEpochMs, generation_string (unix_ms (value.updated_at))}};
}

bool provider_location_repository_t::same_mesh_immutable (const mesh_node_descriptor_t &left,
                                                          const mesh_node_descriptor_t &right)
{
    if (left.mesh_name != right.mesh_name || left.rid.to_hex () != right.rid.to_hex ()
        || left.lifecycle_generation != right.lifecycle_generation
        || left.endpoint != right.endpoint || left.entry_spot_id != right.entry_spot_id
        || left.security_identity != right.security_identity
        || left.application_version != right.application_version
        || left.object_role != right.object_role
        || left.capacity.actors.limit != right.capacity.actors.limit
        || left.capacity.spots.limit != right.capacity.spots.limit
        || left.activation_concurrency.limit != right.activation_concurrency.limit
        || left.object_capabilities.size () != right.object_capabilities.size ()
        || left.capacity.spot_types.size () != right.capacity.spot_types.size ())
        return false;
    const auto capabilities_equal = [] (const object_capability_t &lhs,
                                        const object_capability_t &rhs) {
        return lhs.object_kind == rhs.object_kind && lhs.stable_type == rhs.stable_type
               && lhs.policy == rhs.policy && lhs.has_snapshot_adapter == rhs.has_snapshot_adapter
               && lhs.spot_limit == rhs.spot_limit && lhs.entry_accepted == rhs.entry_accepted;
    };
    return std::equal (left.object_capabilities.begin (), left.object_capabilities.end (),
                       right.object_capabilities.begin (), capabilities_equal)
           && std::equal (left.capacity.spot_types.begin (), left.capacity.spot_types.end (),
                          right.capacity.spot_types.begin (),
                          [] (const spot_type_capacity_t &lhs, const spot_type_capacity_t &rhs) {
                              return lhs.object_kind == rhs.object_kind
                                     && lhs.stable_type == rhs.stable_type
                                     && lhs.usage.limit == rhs.usage.limit;
                          });
}

task_t<std ::optional<provider_location_repository_t::stored_target_t>>
provider_location_repository_t::read_target_descriptor_async (object_creation_target_t target,
                                                              bool require_live,
                                                              bool require_identity)
{
    const auto row_key = key_mesh (
      target.mesh_name, zlink::routing_id_t::from (std::string (target.node_rid.value ())));
    auto row = co_await _store.read (row_key);
    const auto *found = std::get_if<store_found_t> (&row);
    if (!found)
        co_return std::nullopt;
    const auto record = parse_canonical_record (found->value.bytes, "MeshNode descriptor");
    auto descriptor = decode_mesh_descriptor (record.at (location_record_fields::descriptor));
    if ((require_identity
         && (descriptor.lifecycle_generation != target.node_lifecycle_generation
             || descriptor.owner_id != target.owner.owner_id
             || descriptor.lease_generation != target.owner.lease_generation))
        || (require_live && descriptor.state != framework_runtime_state_t::serving))
        co_return std::nullopt;
    const auto owner_id = require_identity ? target.owner.owner_id : descriptor.owner_id;
    const auto owner = co_await _store.read (key_owner (owner_id));
    const auto *live = std::get_if<store_found_t> (&owner);
    if (require_live
        && (!live || owner_generation (live->value.bytes) != descriptor.lease_generation))
        co_return std::nullopt;
    co_return stored_target_t{row_key, found->value.version.value, live != nullptr,
                              std::move (descriptor)};
}

bool provider_location_repository_t::target_accepts (const mesh_node_descriptor_t &descriptor,
                                                     placement_object_kind_t kind,
                                                     const std::string &stable_type)
{
    return find_object_capability (descriptor, kind, stable_type) != nullptr;
}

bool provider_location_repository_t::bundle_matches (const placement_capacity_bundle_t &bundle,
                                                     placement_object_kind_t kind,
                                                     const std::string &stable_type)
{
    if (kind == placement_object_kind_t::actor)
        return bundle.actor_slots == 1 && bundle.spot_slots == 0 && !bundle.spot_type;
    return bundle.actor_slots == 0 && bundle.spot_slots == 1 && bundle.spot_type
           && bundle.spot_type->object_kind == kind && bundle.spot_type->stable_type == stable_type
           && bundle.spot_type->slots == 1;
}

std ::string provider_location_repository_t::capacity_type_dimension (placement_object_kind_t kind,
                                                                      std::string_view stable_type)
{
    return preimage ({"spot-type", object_kind3_name (kind), stable_type});
}

task_t<bool>
provider_location_repository_t::capacity_still_available (const capacity_changes_t &changes)
{
    if (!changes.limited ())
        co_return true;
    const auto result = co_await write_async (changes.recheck ());
    co_return std::holds_alternative<store_write_applied_t> (result);
}

task_t<authority_compare_exchange_result_t>
provider_location_repository_t::publish_retarget (const authority_key_t &authority,
                                                  const store_key_t &authority_key,
                                                  const store_version_t &authority_version,
                                                  authority_snapshot_t target,
                                                  const placement_allocation_t &source,
                                                  stored_target_t descriptor,
                                                  store_write_request_t commit,
                                                  std::stop_token cancellation,
                                                  std::chrono::steady_clock::time_point deadline)
{
    const auto &placement = target.allocation.target;
    aggregate_prepare_request_t reservation;
    reservation.aggregate_generation = target.object_generation;
    reservation.participants.push_back (
      {authority, authority_version.value, authority_generation_transition_t::new_owner, {}, {}});
    reservation.target_descriptor = {placement.mesh_name, descriptor.descriptor.rid};
    reservation.target_descriptor_lifecycle_generation = placement.node_lifecycle_generation;
    reservation.target_owner = placement.owner;
    reservation.capacity_bundle = source.capacity_bundle;
    const auto inventory = aggregate_inventory::build_tree (reservation.participants);
    // The source version identifies the attempt and fences its final write.
    const auto digest = runtime::sha256 (
      to_bytes (encode_aggregate (reservation, aggregate_status::prepared, inventory).dump ()));
    std::copy_n (digest.begin (), reservation.aggregate_id.value.size (),
                 reservation.aggregate_id.value.begin ());
    const aggregate_fence_t fence{
      reservation.aggregate_id, reservation.aggregate_generation,
      inventory_digest_t{unhex_array<32> (
        inventory.root.at (location_record_fields::digestSha256).get<std::string> ())}};
    const auto row_key = key_aggregate (fence);
    auto prepared = encode_aggregate (reservation, aggregate_status::prepared, inventory);
    const auto prepared_bytes = to_bytes (prepared.dump ());
    if (!co_await write_inventory (fence, reservation.participants, inventory))
        co_return co_await authority_conflict (authority_key, co_await _store.read (authority_key));
    store_version_t version;
    for (;;) {
        if (cancellation.stop_requested ())
            co_return co_await cancelled<authority_compare_exchange_result_t> ();
        const auto current = co_await _store.read (row_key);
        if (const auto *found = std::get_if<store_found_t> (&current)) {
            if (found->value.bytes != prepared_bytes)
                co_return co_await authority_conflict (authority_key,
                                                       co_await _store.read (authority_key));
            version = found->value.version;
            break;
        }
        store_write_request_t reserve{
          {missing_condition (row_key), version_condition (authority_key, authority_version),
           version_condition (descriptor.key, descriptor.provider_version),
           owner_condition (placement.owner)},
          {store_put_t{row_key, prepared_bytes, std::nullopt}}};
        capacity_changes_t capacity;
        if (!capacity.reserve (placement, source.capacity_bundle, descriptor.descriptor))
            co_return co_await authority_conflict (authority_key,
                                                   co_await _store.read (authority_key));
        capacity.append_to (reserve);
        const auto result =
          co_await write_async (std::move (reserve), nullptr, {}, "compare_exchange", deadline);
        if (const auto *applied = std::get_if<store_write_applied_t> (&result)) {
            version = {version_of (*applied, row_key)};
            break;
        }
        if (!matches_store_version (co_await _store.read (row_key), std::nullopt))
            continue;
        const auto current_authority = co_await _store.read (authority_key);
        if (!matches_store_version (current_authority, authority_version))
            co_return co_await authority_conflict (authority_key, current_authority);
        auto qualified = co_await read_target_descriptor_async (placement);
        if (!qualified
            || !target_accepts (qualified->descriptor, source.object_kind, source.stable_type))
            co_return co_await authority_conflict (authority_key, current_authority);
        if (qualified->provider_version == descriptor.provider_version) {
            const auto available = co_await capacity_still_available (capacity);
            if (!available)
                co_return co_await authority_conflict (authority_key, current_authority);
        }
        descriptor = std::move (*qualified);
    }

    prepared[location_record_fields::state] = aggregate_status::committed;
    commit.conditions.push_back (version_condition (row_key, version));
    commit.mutations.push_back (store_put_t{row_key, to_bytes (prepared.dump ()), std::nullopt});
    capacity_changes_t capacity;
    capacity.change (source.target, source.capacity_bundle, 0, -1);
    capacity.change (placement, source.capacity_bundle, -1, 1);
    capacity.append_to (commit);
    for (;;) {
        const auto qualified = co_await read_target_descriptor_async (placement, false);
        if (!qualified || cancellation.stop_requested ()) {
            (void) co_await abort_aggregate (fence);
            co_return co_await authority_conflict (authority_key,
                                                   co_await _store.read (authority_key));
        }
        auto attempt = commit;
        attempt.conditions.push_back (
          version_condition (qualified->key, qualified->provider_version));
        if (!batch_fits (attempt)) {
            (void) co_await abort_aggregate (fence);
            co_return relocation_reply_batch_rejected_t{};
        }
        const auto written = co_await await_result (
          write_async (std::move (attempt), nullptr, {}, "compare_exchange", deadline));
        if (const auto *applied =
              written ? std::get_if<store_write_applied_t> (&written.value ()) : nullptr) {
            target.store_now = applied->store_now;
            target.store_version = version_of (*applied, authority_key);
            co_return authority_compare_exchange_result_t{authority_stored_t{std::move (target)}};
        }
        const auto durable = co_await _store.read (row_key);
        const auto current = co_await _store.read (authority_key);
        // A lost reply is resolved by the reservation's committed state
        // and the target authority, independently of the shared counters.
        if (matches_store_version (durable, version)) {
            if (written && matches_store_version (current, authority_version)) {
                const auto unchanged = co_await retarget_fences_unchanged (commit.conditions);
                if (unchanged)
                    continue;
            }
            (void) co_await abort_aggregate (fence);
        } else if (const auto *stored = std::get_if<store_found_t> (&current);
                   stored && stored->value.bytes == encode_authority (target)) {
            const auto *record = std::get_if<store_found_t> (&durable);
            if (record
                && parse_json (record->value.bytes).value (location_record_fields::state, "")
                     == aggregate_status::committed) {
                target.store_version = stored->value.version.value;
                target.store_now = stored->value.store_now;
                co_return authority_compare_exchange_result_t{
                  authority_stored_t{std::move (target)}};
            }
        }
        if (!written)
            co_return detail::result_access_t::failure<authority_compare_exchange_result_t> (
              written.exception ());
        co_return co_await authority_conflict (authority_key, current);
    }
}

task_t<bool> provider_location_repository_t::retarget_fences_unchanged (
  const std::vector<store_condition_t> &conditions)
{
    for (const auto &condition : conditions) {
        if (const auto *version = std::get_if<store_version_condition_t> (&condition)) {
            const auto observed = co_await _store.read (version->key);
            if (!matches_store_version (observed, version->expected))
                co_return false;
        } else if (const auto *missing = std::get_if<store_missing_condition_t> (&condition)) {
            const auto observed = co_await _store.read (missing->key);
            if (!matches_store_version (observed, std::nullopt))
                co_return false;
        } else if (const auto *value = std::get_if<store_value_condition_t> (&condition)) {
            const auto observed = co_await _store.read (value->key);
            const auto *found = std::get_if<store_found_t> (&observed);
            if (!found || found->value.bytes != value->expected)
                co_return false;
        }
    }
    co_return true;
}

bool provider_location_repository_t::batch_fits (const store_write_request_t &request)
{
    try {
        validate_location_write (request, [] (std::string_view key) {
            if (key.empty () || key.size () > location_store_limits::key_bytes)
                throw std::invalid_argument ("Location Store key exceeds batch limits");
        });
        return true;
    }
    catch (const std::invalid_argument &) {
        return false;
    }
}

task_t<authority_read_result_t>
provider_location_repository_t::read_authority_value_async (std::string key)
{
    const auto row_key = key_authority (key);
    auto current = co_await _store.read (row_key);
    if (auto observed = co_await resolve_authority_async (row_key, current))
        co_return authority_read_result_t{std::move (observed->snapshot)};
    co_return authority_read_result_t{
      authority_missing_t{std::get<store_missing_t> (current).store_now}};
}

provider_location_repository_t::json_t
provider_location_repository_t::encode_aggregate (const aggregate_prepare_request_t &request,
                                                  std::string_view state,
                                                  const aggregate_inventory::tree_t &inventory)
{
    return {
      {location_record_fields::state, state},
      {location_record_fields::aggregateId, aggregate_inventory::uuid (request.aggregate_id)},
      {location_record_fields::aggregateGeneration, std::to_string (request.aggregate_generation)},
      {location_record_fields::participantCount,
       inventory.root.at (location_record_fields::totalCount)},
      {location_record_fields::inventoryDigestSha256,
       inventory.root.at (location_record_fields::digestSha256)},
      {location_record_fields::targetDescriptor,
       {{location_record_fields::meshName, request.target_descriptor.mesh_name},
        {location_record_fields::routingIdHex, request.target_descriptor.rid.to_hex ()}}},
      {location_record_fields::targetDescriptorLifecycleGeneration,
       std::to_string (request.target_descriptor_lifecycle_generation)},
      {location_record_fields::targetOwner,
       {{location_record_fields::ownerId, request.target_owner.owner_id},
        {location_record_fields::ownerLeaseGeneration,
         std::to_string (request.target_owner.lease_generation)}}},
      {location_record_fields::capacity, encode_bundle (request.capacity_bundle)}};
}

mesh_node_descriptor_t provider_location_repository_t::decode_mesh_descriptor (const json_t &value)
{
    mesh_node_descriptor_t result;
    result.mesh_name = value.at (location_record_fields::meshName).get<std::string> ();
    result.rid = zlink::routing_id_t::from_hex (
      value.at (location_record_fields::routingIdHex).get<std::string> ());
    result.lifecycle_generation =
      parse_u64_field (value.at (location_record_fields::lifecycleGeneration));
    result.descriptor_revision =
      parse_u64_field (value.at (location_record_fields::descriptorRevision));
    result.endpoint = transport::normalize_endpoint (
      value.at (location_record_fields::endpoint).get<std::string> ());
    if (value.contains (location_record_fields::entrySpotId)
        && !value.at (location_record_fields::entrySpotId).is_null ())
        result.entry_spot_id = value.at (location_record_fields::entrySpotId).get<std::string> ();
    result.channel_weights =
      value.at (location_record_fields::channelWeights).get<std::map<std::string, int>> ();
    result.application_version = static_cast<std::int64_t> (
      parse_u64_field (value.at (location_record_fields::applicationVersion)));
    for (const auto &item : value.at (location_record_fields::objectCapabilities))
        result.object_capabilities.push_back (
          {parse_object_kind3 (item.at (location_record_fields::objectKind).get<std::string> ()),
           item.at (location_record_fields::stableType).get<std::string> (),
           parse_maintenance_policy (item.at (location_record_fields::policy).get<std::string> ()),
           item.at (location_record_fields::hasSnapshotAdapter).get<bool> (),
           item.at (location_record_fields::limit).get<std::int32_t> (),
           item.value (location_record_fields::entryAccepted, false)});
    result.object_role =
      parse_object_role (value.at (location_record_fields::objectRole).get<std::string> ());
    result.placement_weight = value.at (location_record_fields::placementWeight).get<int> ();
    const auto &capacity = value.at (location_record_fields::capacity);
    result.capacity.actors = decode_capacity_usage (capacity.at (location_record_fields::actors));
    result.capacity.spots = decode_capacity_usage (capacity.at (location_record_fields::spots));
    for (const auto &item : capacity.at (location_record_fields::spotTypes))
        result.capacity.spot_types.push_back (
          {parse_object_kind3 (item.at (location_record_fields::objectKind).get<std::string> ()),
           item.at (location_record_fields::stableType).get<std::string> (),
           {item.at (location_record_fields::active).get<std::uint64_t> (),
            item.at (location_record_fields::reserved).get<std::uint64_t> (),
            item.at (location_record_fields::limit).get<std::int32_t> ()}});
    const auto &activation = value.at (location_record_fields::activationConcurrency);
    result.activation_concurrency.active =
      activation.at (location_record_fields::active).get<std::uint32_t> ();
    result.activation_concurrency.limit =
      activation.at (location_record_fields::limit).get<std::int32_t> ();
    if (value.contains (location_record_fields::maintenanceWave)
        && !value.at (location_record_fields::maintenanceWave).is_null ())
        result.maintenance_wave =
          value.at (location_record_fields::maintenanceWave).get<std::string> ();
    result.state =
      parse_runtime_state (value.at (location_record_fields::state).get<std::string> ());
    result.security_identity =
      value.at (location_record_fields::securityIdentity).get<std::string> ();
    result.owner_id = value.at (location_record_fields::ownerId).get<std::string> ();
    result.lease_generation = static_cast<std::int64_t> (
      parse_u64_field (value.at (location_record_fields::leaseGeneration)));
    result.updated_at = from_unix_ms (static_cast<std::int64_t> (
      parse_u64_field (value.at (location_record_fields::updatedAtEpochMs))));
    return result;
}

provider_location_repository_t::json_t
provider_location_repository_t::encode (const client_server_server_descriptor_t &value)
{
    return {{location_record_fields::channelName, value.channel_name},
            {location_record_fields::serverRid, value.server_rid.to_hex ()},
            {location_record_fields::lifecycleGeneration, value.lifecycle_generation},
            {location_record_fields::descriptorRevision, value.descriptor_revision},
            {location_record_fields::endpoint, value.endpoint},
            {location_record_fields::weight, value.weight},
            {location_record_fields::state, static_cast<int> (value.state)},
            {location_record_fields::securityIdentity, value.security_identity},
            {location_record_fields::ownerId, value.owner_id},
            {location_record_fields::leaseGeneration, value.lease_generation},
            {location_record_fields::updatedAt, unix_ms (value.updated_at)}};
}

client_server_server_descriptor_t
provider_location_repository_t::decode_client_server (const json_t &value)
{
    client_server_server_descriptor_t result;
    result.channel_name = value.at (location_record_fields::channelName).get<std::string> ();
    result.server_rid = zlink::routing_id_t::from_hex (
      value.at (location_record_fields::serverRid).get<std::string> ());
    result.lifecycle_generation =
      value.at (location_record_fields::lifecycleGeneration).get<std::uint64_t> ();
    result.descriptor_revision =
      value.at (location_record_fields::descriptorRevision).get<std::uint64_t> ();
    result.endpoint = transport::normalize_endpoint (
      value.at (location_record_fields::endpoint).get<std::string> ());
    result.weight = value.at (location_record_fields::weight).get<int> ();
    result.state =
      static_cast<framework_runtime_state_t> (value.at (location_record_fields::state).get<int> ());
    result.security_identity =
      value.at (location_record_fields::securityIdentity).get<std::string> ();
    result.owner_id = value.at (location_record_fields::ownerId).get<std::string> ();
    result.lease_generation =
      value.at (location_record_fields::leaseGeneration).get<std::int64_t> ();
    result.updated_at =
      from_unix_ms (value.at (location_record_fields::updatedAt).get<std::int64_t> ());
    return result;
}

provider_location_repository_t::json_t
provider_location_repository_t::encode (const fanout_publisher_descriptor_t &value)
{
    return {{location_record_fields::channelName, value.channel_name},
            {location_record_fields::publisherRid, value.publisher_rid.to_hex ()},
            {location_record_fields::lifecycleGeneration, value.lifecycle_generation},
            {location_record_fields::descriptorRevision, value.descriptor_revision},
            {location_record_fields::endpoint, value.endpoint},
            {location_record_fields::state, static_cast<int> (value.state)},
            {location_record_fields::securityIdentity, value.security_identity},
            {location_record_fields::ownerId, value.owner_id},
            {location_record_fields::leaseGeneration, value.lease_generation},
            {location_record_fields::updatedAt, unix_ms (value.updated_at)}};
}

fanout_publisher_descriptor_t provider_location_repository_t::decode_fanout (const json_t &value)
{
    fanout_publisher_descriptor_t result;
    result.channel_name = value.at (location_record_fields::channelName).get<std::string> ();
    result.publisher_rid = zlink::routing_id_t::from_hex (
      value.at (location_record_fields::publisherRid).get<std::string> ());
    result.lifecycle_generation =
      value.at (location_record_fields::lifecycleGeneration).get<std::uint64_t> ();
    result.descriptor_revision =
      value.at (location_record_fields::descriptorRevision).get<std::uint64_t> ();
    result.endpoint = transport::normalize_endpoint (
      value.at (location_record_fields::endpoint).get<std::string> ());
    result.state =
      static_cast<framework_runtime_state_t> (value.at (location_record_fields::state).get<int> ());
    result.security_identity =
      value.at (location_record_fields::securityIdentity).get<std::string> ();
    result.owner_id = value.at (location_record_fields::ownerId).get<std::string> ();
    result.lease_generation =
      value.at (location_record_fields::leaseGeneration).get<std::int64_t> ();
    result.updated_at =
      from_unix_ms (value.at (location_record_fields::updatedAt).get<std::int64_t> ());
    return result;
}

// §2.4 requires generation-typed fields as JSON strings (64-bit values
// can exceed JSON number precision), while `recordVersion` and plain
// counters like `placementWeight`/capacity slots stay JSON numbers.
std ::string provider_location_repository_t::generation_string (std::uint64_t value)
{
    return std::to_string (value);
}

std ::string provider_location_repository_t::generation_string (std::int64_t value)
{
    return std::to_string (value);
}

// §2.4's canonical envelope for the generic opaque record (MeshNode,
// ClientServer, fanout publisher). The internal write-generation counter
// (distinct from the host-issued `descriptorRevision`; used to gate
// `renew` intent and exhaustion) is no longer persisted here -- it is
// reparented onto the provider's own opaque per-key version by
// update_descriptor (checklist C-4d), so the `generation` parameter is
// unused; kept only so call sites don't need touching.
provider_location_repository_t::json_t
provider_location_repository_t::encode_mesh_record (std::uint64_t generation,
                                                    const mesh_node_descriptor_t &descriptor)
{
    (void) generation;
    return {
      {location_record_fields::recordVersion, 1},
      {location_record_fields::ownerId, descriptor.owner_id},
      {location_record_fields::leaseGeneration, generation_string (descriptor.lease_generation)},
      {location_record_fields::descriptorRevision,
       generation_string (descriptor.descriptor_revision)},
      {location_record_fields::descriptor, encode (descriptor)}};
}

provider_location_repository_t::json_t
provider_location_repository_t::encode_descriptor_record (std::uint64_t generation,
                                                          std::string owner_id,
                                                          std::int64_t lease_generation,
                                                          std::uint64_t lifecycle_generation,
                                                          std::uint64_t descriptor_revision,
                                                          json_t descriptor)
{
    (void) generation;
    return {{location_record_fields::recordVersion, 1},
            {location_record_fields::ownerId, std::move (owner_id)},
            {location_record_fields::leaseGeneration, generation_string (lease_generation)},
            {location_record_fields::lifecycleGeneration, lifecycle_generation},
            {location_record_fields::descriptorRevision, generation_string (descriptor_revision)},
            {location_record_fields::descriptor, std::move (descriptor)}};
}

void provider_location_repository_t::record_instance_takeover (
  const object_reserve_request_t &request, const char *outcome) const
{
    runtime_metrics_t metrics (_monitoring);
    if (metrics.enabled () && request.key.kind == placement_object_kind_t::instance_spot)
        metrics.counter ("zlink.instance_spot.takeovers", "{takeover}", 1,
                         {{"mesh_name", request.target.mesh_name},
                          {"instance_spot_type", request.intent.stable_type},
                          {"outcome", outcome}});
}

void provider_location_repository_t::record_store_error (const char *operation) const
{
    runtime_metrics_t metrics (_monitoring);
    if (metrics.enabled ())
        metrics.counter ("zlink.location.store.errors", "{error}", 1, {{"operation", operation}});
}

task_t<provider_location_repository_t::capacity_snapshot_t>
provider_location_repository_t::read_capacity (const std::string &scope)
{
    for (;;) {
        capacity_snapshot_t counters;
        std::optional<store_scan_cursor_t> cursor;
        do {
            store_scan_request_t request{scope, cursor, location_page_item_limit};
            auto result = co_await _store.scan (std::move (request));
            const auto *page = std::get_if<store_scan_page_t> (&result);
            if (!page)
                break;
            for (const auto &entry : page->items)
                counters.emplace (entry.key.value, read_counter (entry.value.bytes, false));
            cursor = page->next_cursor;
            if (!cursor)
                co_return counters;
        } while (cursor);
    }
}

void provider_location_repository_t::project_capacity (const std::string &scope,
                                                       placement_capacity_t &value,
                                                       const capacity_snapshot_t &counters)
{
    const auto lookup = [&] (const std::string &key) {
        const auto found = counters.find (key);
        return found == counters.end () ? std::uint64_t{0} : found->second;
    };
    const auto project = [&] (capacity_usage_t &usage, std::string_view dimension) {
        usage.active = lookup (capacity_counter_key (scope, dimension, "active"));
        usage.reserved = lookup (capacity_counter_key (scope, dimension, "pending"));
    };
    project (value.actors, "actors");
    project (value.spots, "spots");
    for (auto &type : value.spot_types)
        project (type.usage, capacity_type_dimension (type.object_kind, type.stable_type));
}

task_t<void> provider_location_repository_t::confirm_capacity (const std::string &scope)
{
    const auto counters = co_await read_capacity (scope);
    _capacity_metrics.confirm (
      scope, [&] (placement_capacity_t &value) { project_capacity (scope, value, counters); });
}

} // namespace zlink::framework::runtime
