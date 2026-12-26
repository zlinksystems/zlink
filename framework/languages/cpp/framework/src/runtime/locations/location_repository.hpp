/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/operations/call_id.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/sha256.hpp"

#include <zlink/framework/contracts/dispatch/task.hpp>
#include <zlink/framework/contracts/locations/diagnostics.hpp>
#include <zlink/framework/contracts/locations/values.hpp>
#include <zlink/framework/contracts/locations/stores.hpp>
#include <zlink/framework/contracts/locations/options.hpp>
#include <runtime/locations/location_records.hpp>
#include <runtime/locations/location_repository_values.hpp>
#include <zlink/framework/contracts/placement.hpp>
#include <zlink/framework/contracts/spots/spot_identity.hpp>
#include <zlink/framework/contracts/spots/spot.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <memory>
#include <functional>
#include <limits>
#include <map>
#include <mutex>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <set>
#include <vector>

namespace zlink::framework::runtime::relocation_completion
{
class repository_t;
}

namespace zlink::framework
{

// Framework-private domain repository contracts. Store providers implement
// only the opaque location_store_t and relocation_store_t public SPI.

inline constexpr std::size_t location_page_item_limit = 1000;
extern const std::chrono::milliseconds creation_terminal_retention;
inline constexpr std::size_t location_record_payload_limit = 1024u * 1024u;

struct authority_key_t
{
    std::string value;
};

using isolated_authorities_t = std::shared_ptr<const std::set<std::string>>;

struct object_creation_target_t
{
    std::string mesh_name;
    node_rid_t node_rid;
    std::uint64_t node_lifecycle_generation = 0;
    location_owner_token_t owner;
};

enum class placement_allocation_state_t : std::uint8_t
{
    reserved = 1,
    active = 2
};

struct spot_type_capacity_delta_t
{
    placement_object_kind_t object_kind = placement_object_kind_t::user_spot;
    std::string stable_type;
    std::uint32_t slots = 0;

    bool operator== (const spot_type_capacity_delta_t &) const = default;
};

struct placement_capacity_bundle_t
{
    std::uint32_t actor_slots = 0;
    std::uint32_t spot_slots = 0;
    std::optional<spot_type_capacity_delta_t> spot_type;

    bool operator== (const placement_capacity_bundle_t &) const = default;
};

struct placement_allocation_t
{
    placement_allocation_state_t state = placement_allocation_state_t::reserved;
    placement_object_kind_t object_kind = placement_object_kind_t::actor;
    std::string stable_type;
    object_creation_target_t target;
    placement_capacity_bundle_t capacity_bundle;
};

inline bool stores_creation_request_record (placement_object_kind_t kind)
{
    return kind == placement_object_kind_t::actor || kind == placement_object_kind_t::user_spot;
}

struct pending_object_creation_t
{
    static constexpr std::string_view record_reference = "record-v1";

    std::string reservation_id;
    std::string request_content_reference;
    std::array<std::byte, 32> request_sha256{};
    std::uint32_t request_encoded_size = 0;

    // Readers only interpret the record-v1 reference.
    bool uses_creation_request_record () const
    {
        return request_content_reference == record_reference;
    }

    bool matches_request (const std::vector<std::byte> &bytes) const
    {
        return bytes.size () == request_encoded_size && runtime::sha256 (bytes) == request_sha256;
    }

    bool operator== (const pending_object_creation_t &) const = default;
};

struct authority_aggregate_t;

struct authority_snapshot_t
{
    std::string store_version;
    std::vector<std::byte> payload;
    std::uint64_t object_generation = 0;
    std::uint64_t authority_owner_generation = 0;
    location_owner_token_t owner;
    std::chrono::system_clock::time_point store_now;
    placement_allocation_t allocation;
    std::optional<pending_object_creation_t> pending_creation;
    std::shared_ptr<const authority_aggregate_t> aggregate{};

    bool same_incarnation (const authority_snapshot_t &other) const
    {
        const auto &target = allocation.target;
        const auto &next = other.allocation.target;
        return object_generation == other.object_generation
               && authority_owner_generation == other.authority_owner_generation
               && owner.owner_id == other.owner.owner_id && target.mesh_name == next.mesh_name
               && target.node_rid.value () == next.node_rid.value ()
               && target.node_lifecycle_generation == next.node_lifecycle_generation;
    }
};

namespace runtime
{
inline std::optional<instance_closing_state_t>
decode_instance_closing_state (const authority_snapshot_t &snapshot)
{
    if (const auto instance = decode_instance_spot_authority_payload (snapshot.payload);
        instance && instance->state == instance_spot_authority_state_t::closing)
        return instance_closing_state_t{instance->stable_type, instance->spot_id,
                                        snapshot.object_generation,
                                        snapshot.authority_owner_generation};
    return std::nullopt;
}

} // namespace runtime

inline const pending_object_creation_t *
creation_request_to_delete (const authority_snapshot_t &snapshot)
{
    return snapshot.pending_creation
               && stores_creation_request_record (snapshot.allocation.object_kind)
             ? &*snapshot.pending_creation
             : nullptr;
}

struct authority_missing_t
{
    std::chrono::system_clock::time_point store_now;
};

using authority_read_result_t = std::variant<authority_missing_t, authority_snapshot_t>;

enum class authority_generation_transition_t
{
    preserve = 1,
    new_owner = 2
};

struct authority_entry_t
{
    authority_key_t key;
    authority_snapshot_t snapshot;
};

class authority_scan_cursor_t final
{
  public:
    explicit authority_scan_cursor_t (std::string encoded) : _encoded (std::move (encoded))
    {
        if (_encoded.empty () || _encoded.size () > maximum_encoded_bytes)
            throw std::invalid_argument ("authority scan cursor must contain 1..4096 bytes");
    }

    std::string_view encoded () const noexcept { return _encoded; }

  private:
    static constexpr std::size_t maximum_encoded_bytes = 4096;
    std::string _encoded;
};

struct authority_page_t
{
    std::vector<authority_entry_t> items;
    std::optional<authority_scan_cursor_t> next_cursor;
};
struct authority_scan_expired_t
{
};
using authority_scan_result_t = std::variant<authority_page_t, authority_scan_expired_t>;

struct authority_put_t
{
    std::vector<std::byte> payload;
    std::optional<std::chrono::steady_clock::time_point> operation_deadline;
    std::shared_ptr<const std::pair<authority_snapshot_t, location_owner_token_t>> preservation;
    std::optional<std::shared_ptr<const authority_aggregate_t>> replace_aggregate{};

    static authority_put_t preserve (authority_snapshot_t snapshot, location_owner_token_t owner)
    {
        auto payload = snapshot.payload;
        const auto replace = [&] (auto value, auto encode) {
            value.owner_id = owner.owner_id;
            value.owner_lease_generation = static_cast<std::uint64_t> (owner.lease_generation);
            return encode (value);
        };
        if (const auto actor = runtime::decode_direct_actor_authority_payload (payload))
            payload = replace (
              *actor, [] (const auto &v) { return runtime::encode_actor_authority_payload (v); });
        else if (const auto spot = runtime::decode_direct_user_spot_authority_payload (payload))
            payload = replace (*spot, [] (const auto &v) {
                return runtime::encode_user_spot_authority_payload (v);
            });
        else if (const auto spot = runtime::decode_instance_spot_authority_payload (payload))
            payload = replace (*spot, [] (const auto &v) {
                return runtime::encode_instance_spot_authority_payload (v);
            });
        return {std::move (payload), std::nullopt,
                std::make_shared<const std::pair<authority_snapshot_t, location_owner_token_t>> (
                  std::move (snapshot), std::move (owner))};
    }

    bool matches_preserved (const authority_snapshot_t &current) const
    {
        if (!preservation)
            return false;
        const auto &[before, owner] = *preservation;
        bool ready = false;
        if (!current.pending_creation) {
            if (current.allocation.object_kind == placement_object_kind_t::actor) {
                const auto actor = runtime::decode_direct_actor_authority_payload (current.payload);
                ready = actor && actor->state == runtime::actor_authority_state_t::ready
                        && !actor->has_relocation_state;
            } else if (current.allocation.object_kind == placement_object_kind_t::user_spot) {
                ready =
                  runtime::decode_ready_user_spot_authority_payload (current.payload).has_value ();
            } else if (current.allocation.object_kind == placement_object_kind_t::instance_spot) {
                const auto spot = runtime::decode_instance_spot_authority_payload (current.payload);
                ready = spot && spot->state == runtime::instance_spot_authority_state_t::ready;
            }
        }
        if (!ready)
            return false;
        const auto &a = before.allocation;
        const auto &b = current.allocation;
        return before.same_incarnation (current) && before.store_version == current.store_version
               && before.owner.lease_generation == current.owner.lease_generation
               && before.pending_creation == current.pending_creation
               && before.payload == current.payload
               && a.state == placement_allocation_state_t::active && a.state == b.state
               && a.object_kind == b.object_kind && a.stable_type == b.stable_type
               && a.capacity_bundle == b.capacity_bundle
               && a.target.owner.owner_id == b.target.owner.owner_id
               && a.target.owner.lease_generation == b.target.owner.lease_generation
               && current.owner.owner_id == owner.owner_id
               && current.owner.lease_generation != owner.lease_generation
               && payload == preserve (before, owner).payload;
    }
};
struct authority_reincarnate_t
{
    std::vector<std::byte> payload;
};
struct authority_retarget_t
{
    std::vector<std::byte> payload;
    object_creation_target_t target;
    std::optional<std::shared_ptr<const authority_aggregate_t>> replace_aggregate{};
    std::vector<store_put_t> relocation_replies;
};
struct authority_restore_t
{
    std::vector<std::byte> payload;
    location_owner_token_t expected_owner;
};
struct authority_delete_t
{
};
using authority_mutation_t = std::variant<authority_put_t,
                                          authority_retarget_t,
                                          authority_restore_t,
                                          authority_delete_t,
                                          authority_reincarnate_t>;

struct authority_stored_t
{
    authority_snapshot_t snapshot;
};
struct authority_deleted_t
{
    std::string store_version;
    std::chrono::system_clock::time_point store_now;
};
struct authority_conflict_t
{
    authority_read_result_t current;
    std::optional<framework_error_kind_t> membership_failure;
};
struct authority_generation_exhausted_t
{
};
struct relocation_reply_batch_rejected_t
{
};

using authority_compare_exchange_result_t = std::variant<authority_stored_t,
                                                         authority_deleted_t,
                                                         authority_conflict_t,
                                                         authority_generation_exhausted_t,
                                                         relocation_reply_batch_rejected_t>;

struct object_creation_key_t
{
    placement_object_kind_t kind = placement_object_kind_t::actor;
    std::string global_id;
};
struct object_creation_intent_t
{
    std::string stable_type;
};

using creation_operation_id_t = runtime::call_id_t;

struct creation_operation_identity_t
{
    node_rid_t source_node_rid;
    std::uint64_t source_node_generation = 0;
    creation_operation_id_t operation_id;
};

// One reservation as its caller knows it before the Store answers (location runtime §7.1).
struct object_reservation_attempt_t
{
    std::string reservation_id;
    // The last Reserve submitted a write and got no answer to it, so the write can still land.
    bool unanswered = false;
};

struct object_reserve_request_t
{
    object_creation_key_t key;
    object_creation_intent_t intent;
    object_creation_target_t target;
    std::vector<std::byte> creating_payload;
    placement_capacity_bundle_t capacity_bundle;
    std::chrono::system_clock::time_point operation_deadline{};
    std::vector<std::byte> creation_request;
    // Without it, the repository issues the reservation identity.
    std::shared_ptr<object_reservation_attempt_t> attempt;

    // The only place that maps an object kind to where its request bytes live. An Instance
    // Spot keeps its first message in memory, so its reservation names no request.
    pending_object_creation_t describe_creation (const std::string &reservation_id) const
    {
        if (!stores_creation_request_record (key.kind))
            return {.reservation_id = reservation_id};
        return {reservation_id, std::string (pending_object_creation_t::record_reference),
                runtime::sha256 (creation_request),
                static_cast<std::uint32_t> (creation_request.size ())};
    }
};
inline bool authority_matches_creation_type (const authority_snapshot_t &authority,
                                             const object_reserve_request_t &request)
{
    return authority.allocation.object_kind == request.key.kind
           && authority.allocation.stable_type == request.intent.stable_type;
}

inline const object_capability_t *find_object_capability (const mesh_node_descriptor_t &descriptor,
                                                          placement_object_kind_t kind,
                                                          std::string_view stable_type)
{
    const auto found = std::find_if (
      descriptor.object_capabilities.begin (), descriptor.object_capabilities.end (),
      [&] (const object_capability_t &capability) {
          return capability.object_kind == kind && capability.stable_type == stable_type;
      });
    return found == descriptor.object_capabilities.end () ? nullptr : &*found;
}

struct object_reservation_fence_t
{
    std::string reservation_id;
    std::string expected_store_version;
    std::uint64_t object_generation = 0;
    std::uint64_t authority_owner_generation = 0;
    object_creation_target_t target;
    placement_capacity_bundle_t capacity_bundle;
};
struct object_reserved_t
{
    object_reservation_fence_t fence;
    authority_snapshot_t creating;
};
// The fence of the reservation that a Creating record names.
inline std::optional<object_reservation_fence_t>
reservation_fence (const authority_snapshot_t &creating)
{
    if (!creating.pending_creation)
        return std::nullopt;
    object_reservation_fence_t fence;
    fence.reservation_id = creating.pending_creation->reservation_id;
    fence.expected_store_version = creating.store_version;
    fence.object_generation = creating.object_generation;
    fence.authority_owner_generation = creating.authority_owner_generation;
    fence.target = creating.allocation.target;
    fence.capacity_bundle = creating.allocation.capacity_bundle;
    return fence;
}
// A reservation that no activation of its owner uses any more.
struct discarded_reservation_t
{
    object_creation_key_t key;
    authority_key_t authority_key;
    std::string reservation_id;
    location_owner_token_t owner;
    // The owner saw this reservation in the Store, so no write of it is still under way.
    bool stored = false;
};
struct object_already_exists_t
{
    authority_snapshot_t current;
};
struct object_type_mismatch_t
{
    authority_snapshot_t current;
};
struct object_placement_capacity_exhausted_t
{
};
struct object_reserve_conflict_t
{
    authority_read_result_t current;
};

struct creation_terminal_publication_t
{
    creation_operation_identity_t operation;
    std::vector<std::byte> terminal_envelope;
    std::chrono::system_clock::time_point operation_deadline{};
};

struct creation_terminal_record_t
{
    creation_operation_identity_t operation;
    std::vector<std::byte> terminal_envelope;
    std::chrono::system_clock::time_point expires_at{};
};

using object_reserve_result_t = std::variant<object_reserved_t,
                                             object_already_exists_t,
                                             object_type_mismatch_t,
                                             object_placement_capacity_exhausted_t,
                                             object_reserve_conflict_t,
                                             authority_generation_exhausted_t>;

struct object_creation_completed_t
{
    std::vector<std::byte> ready_payload;
    creation_terminal_publication_t terminal;
};
struct object_creation_rejected_t
{
    creation_terminal_publication_t terminal;
};
struct object_creation_failed_t
{
    creation_terminal_publication_t terminal;
};
using object_creation_completion_t =
  std::variant<object_creation_completed_t, object_creation_rejected_t, object_creation_failed_t>;

struct object_complete_creation_request_t
{
    object_creation_key_t key;
    object_reservation_fence_t fence;
    object_creation_completion_t completion;
};

struct object_creation_completed_result_t
{
    creation_terminal_record_t terminal;
    std::optional<authority_snapshot_t> ready;
};
struct object_creation_already_completed_result_t
{
    creation_terminal_record_t terminal;
    std::optional<authority_snapshot_t> ready;
};
inline std::optional<authority_snapshot_t>
creation_replay_ready (const object_complete_creation_request_t &request,
                       const authority_read_result_t &read)
{
    const auto *snapshot = std::get_if<authority_snapshot_t> (&read);
    const auto &fence = request.fence;
    if (!std::holds_alternative<object_creation_completed_t> (request.completion) || !snapshot
        || snapshot->allocation.state != placement_allocation_state_t::active
        || snapshot->object_generation != fence.object_generation
        || snapshot->authority_owner_generation != fence.authority_owner_generation
        || snapshot->owner.owner_id != fence.target.owner.owner_id
        || snapshot->owner.lease_generation != fence.target.owner.lease_generation
        || snapshot->allocation.target.mesh_name != fence.target.mesh_name
        || snapshot->allocation.target.node_rid.value () != fence.target.node_rid.value ()
        || snapshot->allocation.target.node_lifecycle_generation
             != fence.target.node_lifecycle_generation)
        return std::nullopt;
    return *snapshot;
}

struct object_creation_completion_stale_t
{
};
struct object_creation_completion_conflict_t
{
    authority_read_result_t current;
};
using object_complete_creation_result_t = std::variant<object_creation_completed_result_t,
                                                       object_creation_already_completed_result_t,
                                                       object_creation_completion_stale_t,
                                                       object_creation_completion_conflict_t,
                                                       authority_generation_exhausted_t>;

struct object_commit_request_t
{
    object_creation_key_t key;
    object_reservation_fence_t fence;
    std::vector<std::byte> ready_payload;
};
struct object_committed_t
{
    authority_snapshot_t ready;
};
struct object_already_committed_t
{
    authority_snapshot_t ready;
};
struct object_commit_stale_t
{
};
struct object_commit_conflict_t
{
    authority_read_result_t current;
};
using object_commit_result_t = std::variant<object_committed_t,
                                            object_already_committed_t,
                                            object_commit_stale_t,
                                            object_commit_conflict_t,
                                            authority_generation_exhausted_t>;

struct object_abort_request_t
{
    object_creation_key_t key;
    object_reservation_fence_t fence;
};
struct object_aborted_t
{
};
struct object_already_aborted_t
{
};
struct object_abort_stale_t
{
};
struct object_abort_conflict_t
{
    authority_read_result_t current;
};
using object_abort_result_t = std::variant<object_aborted_t,
                                           object_already_aborted_t,
                                           object_abort_stale_t,
                                           object_abort_conflict_t,
                                           authority_generation_exhausted_t>;

struct aggregate_id_t
{
    std::array<std::byte, 16> value{};
};
struct inventory_digest_t
{
    std::array<std::byte, 32> value{};
};
struct aggregate_participant_t
{
    authority_key_t key;
    std::string expected_store_version;
    authority_generation_transition_t owner_transition =
      authority_generation_transition_t::new_owner;
    std::vector<std::byte> authority_payload;
    std::vector<std::byte> membership_mutation;
    // The coordinator's phase writes advance the authority version after sealing the inventory.
    std::optional<std::string> prepared_store_version{};

    const std::string &qualification_store_version () const
    {
        return prepared_store_version ? *prepared_store_version : expected_store_version;
    }
};
struct aggregate_relocation_attempt_t
{
    authority_key_t representative;
    std::uint64_t generation;
};

struct aggregate_prepare_request_t
{
    aggregate_id_t aggregate_id;
    std::uint64_t aggregate_generation = 0;
    std::vector<aggregate_participant_t> participants;
    inventory_digest_t inventory_digest;
    mesh_node_descriptor_key_t target_descriptor;
    std::uint64_t target_descriptor_lifecycle_generation = 0;
    placement_capacity_bundle_t capacity_bundle;
    location_owner_token_t target_owner;
    std::optional<aggregate_relocation_attempt_t> relocation_attempt{};
};
struct aggregate_fence_t
{
    aggregate_id_t aggregate_id;
    std::uint64_t aggregate_generation = 0;
    // Carries the manifest digest across private aggregate retries.
    std::optional<inventory_digest_t> inventory_digest;
    std::vector<store_put_t> relocation_replies;
    std::optional<aggregate_relocation_attempt_t> relocation_attempt{};
};
struct aggregate_prepared_t
{
    aggregate_fence_t fence;
};
struct aggregate_already_prepared_t
{
    aggregate_fence_t fence;
};
struct aggregate_prepare_conflict_t
{
};
struct aggregate_prepare_stale_t
{
};
using aggregate_prepare_result_t = std::variant<aggregate_prepared_t,
                                                aggregate_already_prepared_t,
                                                aggregate_prepare_conflict_t,
                                                aggregate_prepare_stale_t,
                                                authority_generation_exhausted_t>;

enum class aggregate_commit_result_t : std::uint8_t
{
    committed = 1,
    already_committed = 2,
    stale = 3,
    generation_exhausted = 4,
    relocation_reply_batch_rejected
};
enum class aggregate_abort_result_t : std::uint8_t
{
    aborted = 1,
    already_aborted = 2,
    stale = 3
};

struct relocation_stored_t
{
    std::string reference;
    std::uint32_t checksum_crc32c = 0;
    std::chrono::system_clock::time_point expires_at;
    std::chrono::system_clock::time_point store_now;
};
struct relocation_found_t
{
    std::vector<std::byte> payload;
};
struct relocation_missing_t
{
};
using relocation_read_result_t = std::variant<relocation_found_t, relocation_missing_t>;
enum class relocation_delete_result_t
{
    deleted = 0,
    missing = 1
};
struct relocation_renewed_t
{
    std::chrono::system_clock::time_point expires_at;
    std::chrono::system_clock::time_point store_now;
};
struct relocation_renew_missing_t
{
};
using relocation_renew_result_t = std::variant<relocation_renewed_t, relocation_renew_missing_t>;

// Settlement refreshes the token at submission time if the deadline worker
// has not yet run. Other operations can pass a plain stop token.
struct location_store_cancellation_t
{
    location_store_cancellation_t () = default;
    location_store_cancellation_t (std::stop_token token) : token (std::move (token)) {}
    location_store_cancellation_t (std::stop_token token,
                                   std::shared_ptr<const std::function<void ()>> refresh) :
        token (std::move (token)), refresh (std::move (refresh))
    {
    }

    bool stop_requested () const
    {
        if (refresh && !token.stop_requested ())
            (*refresh) ();
        return token.stop_requested ();
    }

    std::stop_token token;
    std::shared_ptr<const std::function<void ()>> refresh;
};

class location_repository_t
{
    friend struct location_reclaim_test_access_t;

  public:
    struct access_t
    {
        std::function<bool ()> admit;
        std::function<void (authority_key_t, authority_snapshot_t)> observe;
        std::function<void (authority_key_t, std::optional<std::string>)> observe_route;
        std::function<task_t<void> (isolated_authorities_t)> isolate;
        std::chrono::milliseconds renew_interval{};
    };

  private:
    // Independent lifetime slot so detached/replaced observers are never invoked after
    // configure_access returns and suspended lookups do not retain old access objects.
    // Waiting tracks only the previous registration's other-thread observers, so
    // re-entrant updates from an active observer do not deadlock and newer registrations
    // do not prolong retirement of older ones.
    struct access_slot_t
    {
        struct registration_t
        {
            std::shared_ptr<const access_t> access;
            std::uint64_t generation = 0;
            std::size_t active_observers = 0;
            std::map<std::thread::id, std::size_t> active_threads;
        };

        struct snapshot_t
        {
            std::shared_ptr<const access_t> access;
            std::uint64_t generation = 0;
        };

        mutable std::mutex mutex;
        std::condition_variable idle;
        std::shared_ptr<registration_t> current;
        std::uint64_t next_generation = 0;

        std::shared_ptr<const access_t> load () const
        {
            const std::lock_guard lock (mutex);
            return current ? current->access : nullptr;
        }

        snapshot_t snapshot_for_admission () const
        {
            const std::lock_guard lock (mutex);
            if (!current)
                return {nullptr, next_generation};
            return {current->access, current->generation};
        }

        void configure (std::shared_ptr<const access_t> access)
        {
            std::shared_ptr<registration_t> next;
            if (access)
                next = std::make_shared<registration_t> (registration_t{std::move (access), 0});
            std::shared_ptr<registration_t> previous;
            {
                std::unique_lock lock (mutex);
                ++next_generation;
                if (next)
                    next->generation = next_generation;
                previous = std::exchange (current, std::move (next));
                if (previous) {
                    const auto self = std::this_thread::get_id ();
                    idle.wait (lock, [&] {
                        const auto it = previous->active_threads.find (self);
                        const std::size_t self_depth =
                          it == previous->active_threads.end () ? 0 : it->second;
                        return previous->active_observers <= self_depth;
                    });
                }
            }
        }

        template <typename Fn> void observe_if_active (std::uint64_t expected_generation, Fn &&fn)
        {
            std::shared_ptr<registration_t> reg;
            const auto self = std::this_thread::get_id ();
            {
                const std::lock_guard lock (mutex);
                if (!current || current->generation != expected_generation)
                    return;
                reg = current;
                ++reg->active_threads[self];
                ++reg->active_observers;
            }
            struct guard_t
            {
                access_slot_t *slot;
                registration_t *reg;
                std::thread::id self;
                ~guard_t ()
                {
                    const std::lock_guard lock (slot->mutex);
                    --reg->active_observers;
                    const auto it = reg->active_threads.find (self);
                    if (it != reg->active_threads.end () && --it->second == 0)
                        reg->active_threads.erase (it);
                    slot->idle.notify_all ();
                }
            } guard{this, reg.get (), self};
            std::forward<Fn> (fn) (*reg->access);
        }
    };

  public:
    void configure_access (std::shared_ptr<const access_t> access)
    {
        _access_slot->configure (std::move (access));
    }
    virtual ~location_repository_t () { configure_access ({}); }

    task_t<std::optional<std::vector<std::byte>>>
    read_creation_request (const pending_object_creation_t &pending)
    {
        if (!pending.uses_creation_request_record ())
            co_return std::nullopt;
        auto bytes = co_await read_creation_request_bytes (pending.reservation_id);
        if (!bytes || !pending.matches_request (*bytes))
            co_return std::nullopt;
        co_return std::move (bytes);
    }
    virtual runtime::relocation_completion::repository_t *relocation_replies () noexcept
    {
        return nullptr;
    }

    void configure_reclaim_margin (std::chrono::milliseconds margin)
    {
        const std::lock_guard lock (_reclaim_mutex);
        _reclaim_margin = margin;
    }
    virtual task_t<void> ensure_store_format (std::stop_token) { co_return; }

    virtual task_t<void> refresh_capacity_metrics (std::string mesh_name, zlink::routing_id_t rid)
    {
        co_return;
    }

    virtual task_t<location_write_result_t> update_mesh_node (mesh_node_descriptor_t descriptor,
                                                              location_write_intent_t intent) = 0;
    virtual task_t<location_write_status_t> remove_mesh_node (mesh_node_descriptor_key_t key,
                                                              location_owner_token_t owner) = 0;
    virtual task_t<location_write_status_t>
    remove_mesh_node (mesh_node_descriptor_key_t key,
                      location_owner_token_t owner,
                      std::chrono::steady_clock::time_point deadline)
    {
        return remove_mesh_node (std::move (key), std::move (owner));
    }
    task_t<location_page_t<mesh_node_descriptor_t>>
    list_mesh_nodes (std::string mesh_name, location_page_request_t page = {})
    {
        require_admission ();
        co_return co_await list_mesh_nodes_core (std::move (mesh_name), std::move (page));
    }
    virtual task_t<location_page_t<mesh_node_descriptor_t>>
    list_mesh_nodes_core (std::string mesh_name, location_page_request_t page = {}) = 0;
    virtual task_t<location_write_result_t>
    update_client_server (client_server_server_descriptor_t descriptor,
                          location_write_intent_t intent) = 0;
    virtual task_t<location_write_status_t>
    remove_client_server (client_server_server_descriptor_key_t key,
                          location_owner_token_t owner) = 0;
    virtual task_t<location_page_t<client_server_server_descriptor_t>>
    list_client_servers (std::string channel_name, location_page_request_t page = {}) = 0;
    virtual task_t<location_write_result_t>
    update_fanout_publisher (fanout_publisher_descriptor_t descriptor,
                             location_write_intent_t intent) = 0;
    virtual task_t<location_write_status_t>
    remove_fanout_publisher (fanout_publisher_descriptor_key_t key,
                             location_owner_token_t owner) = 0;
    virtual task_t<location_page_t<fanout_publisher_descriptor_t>>
    list_fanout_publishers (std::string channel_name, location_page_request_t page = {}) = 0;
    virtual task_t<owner_lease_claim_result_t>
    claim_owner_lease (std::string owner_id, std::chrono::milliseconds lease_ttl) = 0;
    virtual task_t<owner_lease_read_result_t>
    read_owner_lease (std::string owner_id, location_store_cancellation_t cancellation = {}) = 0;
    virtual task_t<owner_lease_renew_result_t>
    renew_owner_lease (location_owner_token_t token, std::chrono::milliseconds lease_ttl) = 0;
    virtual task_t<owner_lease_release_result_t>
    release_owner_lease (location_owner_token_t token) = 0;
    task_t<authority_read_result_t> read_authority (authority_key_t key,
                                                    location_store_cancellation_t cancellation = {})
    {
        const auto slot = _access_slot;
        std::uint64_t started_generation = 0;
        {
            auto admission = slot->snapshot_for_admission ();
            started_generation = admission.generation;
            if (admission.access && admission.access->admit && !admission.access->admit ())
                throw framework_exception_t (framework_error_kind_t::shutting_down,
                                             "Location admission is closed");
        }
        auto result = co_await read_authority_core (key, cancellation);
        if (cancellation.stop_requested ()) {
            co_return result_t<authority_read_result_t>::failure (
              framework_error_kind_t::shutting_down, "location lookup cancelled");
        }
        const auto *snapshot = std::get_if<authority_snapshot_t> (&result);
        slot->observe_if_active (started_generation, [&] (const access_t &access) {
            if (access.observe_route)
                access.observe_route (key, snapshot ? std::make_optional (snapshot->store_version)
                                                    : std::nullopt);
        });
        if (snapshot) {
            slot->observe_if_active (started_generation, [&] (const access_t &access) {
                if (access.observe)
                    access.observe (std::move (key), *snapshot);
            });
        }
        co_return result;
    }
    virtual task_t<authority_read_result_t>
    read_authority_core (authority_key_t key, location_store_cancellation_t cancellation = {}) = 0;
    task_t<authority_compare_exchange_result_t>
    compare_exchange_authority (authority_key_t key,
                                std::string expected_store_version,
                                authority_mutation_t mutation,
                                location_store_cancellation_t cancellation = {})
    {
        const auto slot = _access_slot;
        std::uint64_t started_generation = 0;
        {
            auto admission = slot->snapshot_for_admission ();
            started_generation = admission.generation;
            if (!std::holds_alternative<authority_delete_t> (mutation) && admission.access
                && admission.access->admit && !admission.access->admit ())
                throw framework_exception_t (framework_error_kind_t::shutting_down,
                                             "Location admission is closed");
        }
        auto result = co_await compare_exchange_authority_core (
          key, std::move (expected_store_version), std::move (mutation), cancellation);
        slot->observe_if_active (started_generation, [&] (const access_t &access) {
            if (!access.observe_route)
                return;
            if (const auto *stored = std::get_if<authority_stored_t> (&result))
                access.observe_route (key, stored->snapshot.store_version);
            else if (std::holds_alternative<authority_deleted_t> (result))
                access.observe_route (key, std::nullopt);
            else if (const auto *conflict = std::get_if<authority_conflict_t> (&result)) {
                const auto *current = std::get_if<authority_snapshot_t> (&conflict->current);
                access.observe_route (key, current ? std::make_optional (current->store_version)
                                                   : std::nullopt);
            }
        });
        co_return result;
    }
    virtual task_t<authority_compare_exchange_result_t>
    compare_exchange_authority_core (authority_key_t key,
                                     std::string expected_store_version,
                                     authority_mutation_t mutation,
                                     location_store_cancellation_t cancellation = {}) = 0;
    virtual task_t<authority_scan_result_t>
    list_authorities (std::string prefix,
                      std::optional<authority_scan_cursor_t> cursor,
                      std::size_t limit,
                      std::stop_token cancellation = {}) = 0;
    virtual task_t<std::optional<creation_terminal_record_t>>
    read_creation_terminal (creation_operation_identity_t operation,
                            std::stop_token cancellation = {}) = 0;
    virtual task_t<bool>
    release_ended_reservation (authority_key_t key,
                               std::string expected_store_version,
                               std::stop_token cancellation = {},
                               std::optional<object_reserve_request_t> request = std::nullopt,
                               std::optional<authority_snapshot_t> discarded = std::nullopt)
    {
        throw std::logic_error ("Reservation lifecycle recovery is not supported");
        co_return false;
    }
    task_t<bool> cleanup_discarded (authority_key_t key,
                                    authority_snapshot_t discarded,
                                    location_owner_token_t current_owner,
                                    std::stop_token cancellation = {})
    {
        if (current_owner.owner_id != discarded.owner.owner_id)
            throw std::invalid_argument ("Discard cleanup requires the same owner identity");
        const auto read = co_await read_authority_core (key, cancellation);
        const auto *current = std::get_if<authority_snapshot_t> (&read);
        if (!current || !discarded.same_incarnation (*current))
            co_return true;
        if (current->allocation.state != placement_allocation_state_t::active)
            co_return false;
        if (current->allocation.object_kind == placement_object_kind_t::user_spot) {
            const auto spot = runtime::decode_direct_user_spot_authority_payload (current->payload);
            if (!spot)
                co_return false;
            // Membership lives in Actor authority records, so the snapshot reads the Actor kind
            // prefix only (location runtime §3.4).
            std::optional<authority_scan_cursor_t> cursor;
            do {
                const auto scanned = co_await list_authorities (
                  "zla1:a:", cursor, location_page_item_limit, cancellation);
                const auto *page = std::get_if<authority_page_t> (&scanned);
                if (!page)
                    co_return false;
                for (const auto &entry : page->items) {
                    const auto member =
                      runtime::decode_direct_actor_authority_payload (entry.snapshot.payload);
                    if (member
                        && member->current_spot_kind == runtime::actor_authority_spot_kind_t::user
                        && member->current_spot_id == spot->spot_id
                        && member->current_spot_generation == current->object_generation)
                        co_return false;
                }
                cursor = page->next_cursor;
            } while (cursor);
        }
        const auto lease = co_await read_owner_lease (current->owner.owner_id);
        const auto *found = std::get_if<owner_lease_found_t> (&lease);
        const bool live = found && found->token.lease_generation == current->owner.lease_generation
                          && found->lease_expires_at > found->store_now;
        if (live) {
            if (current->owner.lease_generation != current_owner.lease_generation)
                co_return false;
            const auto deleted = co_await compare_exchange_authority_core (
              key, current->store_version, authority_delete_t{}, cancellation);
            co_return std::holds_alternative<authority_deleted_t> (deleted);
        }
        co_return co_await release_ended_reservation (key, current->store_version, cancellation,
                                                      std::nullopt, std::move (discarded));
    }
    // Location runtime §7.1: the target deletes its own reservations of one object. Returns those
    // that can still appear. The release of an ended owner belongs to §6.1.
    task_t<std::vector<discarded_reservation_t>>
    cleanup_reservations (std::vector<discarded_reservation_t> discarded,
                          location_owner_token_t current_owner)
    {
        std::erase_if (discarded, [&] (const auto &item) {
            return item.owner.owner_id != current_owner.owner_id
                   || item.owner.lease_generation != current_owner.lease_generation;
        });
        if (discarded.empty ())
            co_return discarded;
        const auto read = co_await read_authority_core (discarded.front ().authority_key);
        const auto *current = std::get_if<authority_snapshot_t> (&read);
        auto fence = current ? reservation_fence (*current) : std::nullopt;
        const auto stored = fence ? fence->reservation_id : std::string{};
        const auto own =
          std::ranges::find (discarded, stored, &discarded_reservation_t::reservation_id);
        bool deleted = false;
        if (own != discarded.end ()) {
            object_abort_request_t request{own->key, std::move (*fence)};
            const auto result = co_await abort (std::move (request));
            deleted = std::holds_alternative<object_aborted_t> (result)
                      || std::holds_alternative<object_already_aborted_t> (result);
        }
        std::erase_if (discarded, [&] (const auto &item) {
            return item.reservation_id == stored ? deleted : item.stored;
        });
        co_return discarded;
    }
    task_t<object_reserve_result_t> reserve (object_reserve_request_t request,
                                             std::stop_token cancellation = {})
    {
        require_admission ();
        co_return co_await reserve_core (std::move (request), cancellation);
    }
    virtual task_t<object_reserve_result_t> reserve_core (object_reserve_request_t request,
                                                          std::stop_token cancellation = {}) = 0;
    task_t<object_complete_creation_result_t>
    complete_creation (object_complete_creation_request_t request,
                       std::stop_token cancellation = {})
    {
        require_admission ();
        co_return co_await complete_creation_core (std::move (request), cancellation);
    }
    virtual task_t<object_complete_creation_result_t>
    complete_creation_core (object_complete_creation_request_t request,
                            std::stop_token cancellation = {}) = 0;
    task_t<object_commit_result_t>
    commit (object_commit_request_t request,
            std::stop_token cancellation = {},
            std::chrono::system_clock::time_point operation_deadline = {})
    {
        require_admission ();
        co_return co_await commit_core (std::move (request), cancellation, operation_deadline);
    }
    virtual task_t<object_commit_result_t>
    commit_core (object_commit_request_t request,
                 std::stop_token cancellation = {},
                 std::chrono::system_clock::time_point operation_deadline = {}) = 0;
    virtual task_t<object_abort_result_t>
    abort (object_abort_request_t request,
           std::stop_token cancellation = {},
           std::chrono::system_clock::time_point operation_deadline = {}) = 0;
    task_t<aggregate_prepare_result_t> prepare_aggregate (aggregate_prepare_request_t request,
                                                          std::stop_token cancellation = {})
    {
        require_admission ();
        co_return co_await prepare_aggregate_core (std::move (request), cancellation);
    }
    virtual task_t<aggregate_prepare_result_t>
    prepare_aggregate_core (aggregate_prepare_request_t request,
                            std::stop_token cancellation = {}) = 0;
    virtual task_t<aggregate_commit_result_t>
    commit_aggregate (aggregate_fence_t fence, std::stop_token cancellation = {}) = 0;
    virtual task_t<aggregate_abort_result_t>
    abort_aggregate (aggregate_fence_t fence, std::stop_token cancellation = {}) = 0;
    virtual task_t<std::optional<std::vector<aggregate_participant_t>>>
    read_aggregate_participants (aggregate_fence_t fence, std::stop_token cancellation = {})
    {
        if (cancellation.stop_requested ())
            return task_t<std::optional<std::vector<aggregate_participant_t>>> (
              detail::result_access_t::failure<
                std::optional<std::vector<aggregate_participant_t>>> (
                detail::make_cancellation_exception ("aggregate read cancelled")));
        return task_t<std::optional<std::vector<aggregate_participant_t>>> (
          result_t<std::optional<std::vector<aggregate_participant_t>>>::success (std::nullopt));
    }
    virtual task_t<bool>
    seal_relocation_inventory (aggregate_fence_t, std::string, std::vector<aggregate_participant_t>)
    {
        co_return false;
    }
    virtual task_t<std::optional<std::vector<aggregate_participant_t>>>
    read_relocation_inventory (aggregate_fence_t, std::string)
    {
        co_return std::nullopt;
    }
    virtual task_t<bool> delete_relocation_inventory (aggregate_fence_t,
                                                      location_store_cancellation_t = {})
    {
        co_return false;
    }
    virtual task_t<std::int64_t> remove_all_by_owner (location_owner_token_t owner) = 0;
    virtual task_t<std::int64_t>
    remove_all_by_owner (location_owner_token_t owner,
                         std::chrono::steady_clock::time_point deadline)
    {
        if (std::chrono::steady_clock::now () >= deadline)
            return task_t<std::int64_t> (result_t<std::int64_t>::failure (
              framework_error_kind_t::deadline_exceeded, "owner cleanup deadline expired"));
        return remove_all_by_owner (std::move (owner));
    }
    virtual task_t<owner_lease_release_result_t>
    release_owner_lease (location_owner_token_t owner,
                         std::chrono::steady_clock::time_point deadline)
    {
        if (std::chrono::steady_clock::now () >= deadline)
            return task_t<owner_lease_release_result_t> (
              result_t<owner_lease_release_result_t>::failure (
                framework_error_kind_t::deadline_exceeded, "owner cleanup deadline expired"));
        return release_owner_lease (std::move (owner));
    }

    virtual task_t<std::optional<std::uint64_t>> get_mesh_node_change_stamp (std::string mesh_name)
    {
        (void) mesh_name;
        return task_t<std::optional<std::uint64_t>> (
          result_t<std::optional<std::uint64_t>>::success (std::nullopt));
    }

  protected:
    std::shared_ptr<const access_t> host_access () const { return _access_slot->load (); }

  private:
    virtual task_t<std::optional<std::vector<std::byte>>>
    read_creation_request_bytes (std::string reservation_id) = 0;
    std::shared_ptr<access_slot_t> _access_slot = std::make_shared<access_slot_t> ();
    void require_admission () const
    {
        const auto access = _access_slot->load ();
        if (access && access->admit && !access->admit ())
            throw framework_exception_t (framework_error_kind_t::shutting_down,
                                         "Location admission is closed");
    }

  protected:
    // An invalid authority owner token keeps its first observation for this repository.
    bool authority_release_wait_elapsed (const location_owner_token_t &owner)
    {
        const std::lock_guard lock (_reclaim_mutex);
        const auto now = _reclaim_now ();
        const auto first = _authority_reclaim_observations
                             .try_emplace (std::pair{owner.owner_id, owner.lease_generation}, now)
                             .first;
        return reclaim_delay_elapsed (now - first->second);
    }

    using holder_set_t = std::set<std::pair<std::string, std::int64_t>>;
    // Remember only tokens actually seen without an ACK. A later empty lease scan
    // cannot erase their obligation to pass the invalid-owner wait in §6.1.
    holder_set_t pending_isolation_holders (const std::string &generation,
                                            const holder_set_t &missing)
    {
        const std::lock_guard lock (_reclaim_mutex);
        auto &pending = _unacknowledged[generation];
        pending.insert (missing.begin (), missing.end ());
        return pending;
    }

    void retire_isolation_holders (const std::set<std::string> &active)
    {
        const std::lock_guard lock (_reclaim_mutex);
        std::erase_if (_unacknowledged,
                       [&] (const auto &item) { return !active.contains (item.first); });
    }

    // Fixed RID claims retain the descriptor-scoped observation.
    // Capture the sequence before Store I/O; older continuations cannot replace newer observations.
    std::uint64_t reclaim_read_sequence ()
    {
        const std::lock_guard lock (_reclaim_mutex);
        return ++_reclaim_sequence;
    }

    bool
    reclaim_wait_elapsed (const std::string &key,
                          const location_owner_token_t &owner,
                          bool owner_live,
                          std::uint64_t read_sequence = std::numeric_limits<std::uint64_t>::max ())
    {
        const std::lock_guard lock (_reclaim_mutex);
        if (read_sequence == std::numeric_limits<std::uint64_t>::max ())
            read_sequence = ++_reclaim_sequence;
        auto found = _reclaim_observations.find (key);
        if (found != _reclaim_observations.end () && found->second.sequence > read_sequence) {
            if (owner_live || found->second.owner.owner_id != owner.owner_id
                || found->second.owner.lease_generation != owner.lease_generation)
                return false;
            read_sequence = found->second.sequence;
        }
        if (owner_live) {
            _reclaim_observations.erase (key);
            return false;
        }
        const auto now = _reclaim_now ();
        if (found == _reclaim_observations.end ())
            found =
              _reclaim_observations.emplace (key, reclaim_observation_t{owner, now, read_sequence})
                .first;
        else if (found->second.owner.owner_id != owner.owner_id
                 || found->second.owner.lease_generation != owner.lease_generation)
            found->second = {owner, now, read_sequence};
        else
            found->second.sequence = read_sequence;
        return reclaim_delay_elapsed (now - found->second.at);
    }

    void retain_reclaim_observation (
      const std::string &key,
      std::optional<location_owner_token_t> owner = std::nullopt,
      std::uint64_t read_sequence = std::numeric_limits<std::uint64_t>::max ())
    {
        const std::lock_guard lock (_reclaim_mutex);
        const auto found = _reclaim_observations.find (key);
        if (found != _reclaim_observations.end () && found->second.sequence <= read_sequence
            && (!owner || found->second.owner.owner_id != owner->owner_id
                || found->second.owner.lease_generation != owner->lease_generation))
            _reclaim_observations.erase (found);
    }

    void remove_reclaim_observation (
      const std::string &key,
      const location_owner_token_t &owner,
      std::uint64_t read_sequence = std::numeric_limits<std::uint64_t>::max ())
    {
        const std::lock_guard lock (_reclaim_mutex);
        const auto found = _reclaim_observations.find (key);
        if (found != _reclaim_observations.end () && found->second.sequence <= read_sequence
            && found->second.owner.owner_id == owner.owner_id
            && found->second.owner.lease_generation == owner.lease_generation)
            _reclaim_observations.erase (found);
    }

  private:
    bool reclaim_delay_elapsed (std::chrono::steady_clock::duration elapsed) const
    {
        return std::chrono::duration_cast<std::chrono::milliseconds> (elapsed) / 3
               >= _reclaim_margin;
    }

    struct reclaim_observation_t
    {
        location_owner_token_t owner;
        std::chrono::steady_clock::time_point at;
        std::uint64_t sequence;
    };
    std::mutex _reclaim_mutex;
    std::map<std::string, reclaim_observation_t> _reclaim_observations;
    std::map<std::string, holder_set_t> _unacknowledged;
    std::map<std::pair<std::string, std::int64_t>, std::chrono::steady_clock::time_point>
      _authority_reclaim_observations;
    std::uint64_t _reclaim_sequence = 0;
    std::chrono::milliseconds _reclaim_margin{detail::default_owner_lease_fencing_margin ()};
    std::function<std::chrono::steady_clock::time_point ()> _reclaim_now{
      std::chrono::steady_clock::now};
};

class relocation_repository_t
{
  public:
    static constexpr auto default_retention = std::chrono::hours (24);

    virtual ~relocation_repository_t () = default;
    virtual task_t<relocation_stored_t>
    put_relocation (std::vector<std::byte> payload,
                    std::chrono::hours retention,
                    std::chrono::steady_clock::time_point operation_deadline,
                    std::stop_token cancellation = {}) = 0;
    virtual task_t<relocation_read_result_t> get_relocation (std::string reference,
                                                             std::stop_token cancellation = {}) = 0;
    virtual task_t<relocation_renew_result_t> renew_relocation (
      std::string reference, std::chrono::hours retention, std::stop_token cancellation = {}) = 0;
    virtual task_t<relocation_delete_result_t>
    delete_relocation (std::string reference, std::stop_token cancellation = {}) = 0;
};

} // namespace zlink::framework
