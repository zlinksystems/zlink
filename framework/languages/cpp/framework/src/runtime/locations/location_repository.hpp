/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/operations/call_id.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/owner_lease_read_order.hpp"
#include "runtime/locations/store_time.hpp"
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

namespace zlink::framework::runtime
{
class peer_owner_observer_t;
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

// The object ID an authority key was made from; empty when the key is not in that form.
std::optional<std::string> authority_object_id (const authority_key_t &key);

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

inline bool stores_creation_request_record (placement_object_kind_t)
{
    // Target-owned creation (§7) carries creation payloads on cmd 47/49 frame 2
    // and never stores creation-request records in Location Store.
    return false;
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
    // Set for Actor and User Spot target-owned creation (§7) so Reserve atomically
    // requires creation-terminal Missing. Empty for Instance Spot (§7.1).
    std::optional<creation_operation_identity_t> operation;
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
    std::shared_ptr<task_completion_source_t<void>> removed = {};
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

struct object_already_completed_t
{
    creation_terminal_record_t terminal;
};

using object_reserve_result_t = std::variant<object_reserved_t,
                                             object_already_completed_t,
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

struct location_reclaim_test_access_t;

// Location runtime §5: the owner isolation timeout of a host that does not set one.
inline std::chrono::milliseconds default_owner_isolation_timeout (std::chrono::milliseconds ttl)
{
    return ttl + std::chrono::seconds (30);
}

// Location runtime §6.1: how long a releaser waits after it first reads an owner lease as invalid.
inline std::chrono::milliseconds owner_release_wait (std::chrono::milliseconds isolation_timeout,
                                                     std::chrono::milliseconds fencing_margin,
                                                     std::chrono::milliseconds lease_ttl)
{
    return isolation_timeout + fencing_margin - lease_ttl;
}

class location_repository_t
{
    friend struct location_reclaim_test_access_t;

  public:
    struct access_t
    {
        std::function<bool ()> admit;
        std::function<void (authority_key_t, authority_snapshot_t)> observe;
        // Reports a Spot or Actor authority version with the operation's start sequence.
        std::function<void (
          authority_key_t, std::optional<std::string>, std::optional<std::uint64_t>)>
          observe_route;
        // Close admission for each isolated ID and return the IDs still awaiting cleanup.
        std::function<task_t<std::set<std::string>> (isolated_authorities_t,
                                                     runtime::isolation_attempt_t)>
          isolate;
        // The owner lease this host holds now; empty while it holds none.
        std::function<std::optional<location_owner_token_t> ()> owner;
        // The Store answered a request, whatever the answer was.
        std::function<void (const runtime::store_time_t &)> store_answered;
        // The Store returned an older counter value than it did before (Location Store §1).
        std::function<void ()> store_went_back;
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

        mutable std::mutex mutex;
        std::condition_variable idle;
        std::shared_ptr<registration_t> current;
        std::uint64_t next_generation = 0;

        std::shared_ptr<const access_t> load () const
        {
            const std::lock_guard lock (mutex);
            return current ? current->access : nullptr;
        }

        std::uint64_t begin_access (bool check_admission) const
        {
            std::shared_ptr<const access_t> access;
            std::uint64_t generation;
            {
                const std::lock_guard lock (mutex);
                if (!current)
                    return next_generation;
                generation = current->generation;
                access = current->access;
            }
            if (check_admission && access->admit && !access->admit ())
                throw framework_exception_t (framework_error_kind_t::shutting_down,
                                             "Location admission is closed");
            return generation;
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
    virtual void configure_access (std::shared_ptr<const access_t> access)
    {
        _access_slot->configure (std::move (access));
    }
    virtual void set_peer_owner_observer (std::shared_ptr<runtime::peer_owner_observer_t>) {}
    virtual std::shared_ptr<runtime::peer_owner_observer_t> peer_owner_observer () const
    {
        return {};
    }
    // Location runtime §5, §5.1: stop new work before it reads the Store if admission is closed.
    // The operational queries of §7.4 read the rows without this check.
    void require_admission () const { _access_slot->begin_access (true); }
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

    void configure_release_wait (std::chrono::milliseconds wait)
    {
        const std::lock_guard lock (_reclaim_mutex);
        _release_wait = wait;
    }

    // Location runtime §3.5, step 4: the least age of an isolation marker at its removal.
    void configure_isolation_age (std::chrono::milliseconds age)
    {
        const std::lock_guard lock (_reclaim_mutex);
        _isolation_age = age;
    }

    // The Store ID this process remembers, and the one the Store holds now. Reading never creates
    // an ID; only the first format preparation or claim of a process without one does (§5.1).
    virtual std::optional<store_id_t> remembered_store_id () const { return std::nullopt; }
    virtual task_t<std::optional<store_id_t>> read_store_id (location_store_cancellation_t = {})
    {
        co_return remembered_store_id ();
    }
    // Drops everything read from the old Store, so the next start may join the new one.
    virtual void forget_store ()
    {
        const std::lock_guard lock (_reclaim_mutex);
        _release_observations.clear ();
    }
    virtual task_t<store_format_result_t> ensure_store_format (std::stop_token)
    {
        co_return store_format_result_t::ready;
    }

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
    // The descriptors of every MeshName in the namespace, for the Framework's own decisions.
    virtual task_t<location_page_t<mesh_node_descriptor_t>>
    list_all_mesh_nodes_core (location_page_request_t page = {}) = 0;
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
    virtual task_t<owner_lease_claim_result_t>
    claim_owner_lease (std::string owner_id,
                       std::chrono::milliseconds lease_ttl,
                       runtime::isolation_attempt_t attempt)
    {
        if (!attempt.active ())
            return task_t<owner_lease_claim_result_t> (
              result_t<owner_lease_claim_result_t>::failure (
                framework_error_kind_t::deadline_exceeded,
                "owner lease claim is no longer active"));
        return claim_owner_lease (std::move (owner_id), lease_ttl);
    }
    virtual task_t<owner_lease_read_result_t>
    read_owner_lease (std::string owner_id, location_store_cancellation_t cancellation = {}) = 0;
    virtual task_t<owner_lease_renew_result_t>
    renew_owner_lease (location_owner_token_t token, std::chrono::milliseconds lease_ttl) = 0;
    virtual task_t<owner_lease_renew_result_t>
    renew_owner_lease (location_owner_token_t token,
                       std::chrono::milliseconds lease_ttl,
                       runtime::isolation_attempt_t attempt)
    {
        if (!attempt.active ())
            return task_t<owner_lease_renew_result_t> (
              result_t<owner_lease_renew_result_t>::failure (
                framework_error_kind_t::deadline_exceeded,
                "owner lease renewal is no longer active"));
        return renew_owner_lease (std::move (token), lease_ttl);
    }
    virtual task_t<owner_lease_release_result_t>
    release_owner_lease (location_owner_token_t token) = 0;
    task_t<authority_read_result_t> read_authority (authority_key_t key,
                                                    location_store_cancellation_t cancellation = {},
                                                    std::uint64_t read_sequence = 0)
    {
        return read_authority_with_access (std::move (key), std::move (cancellation), true,
                                           read_sequence);
    }
    task_t<authority_read_result_t>
    read_stored_authority (authority_key_t key,
                           location_store_cancellation_t cancellation = {},
                           std::uint64_t read_sequence = 0)
    {
        return read_authority_with_access (std::move (key), std::move (cancellation), false,
                                           read_sequence);
    }

  private:
    task_t<authority_read_result_t>
    read_authority_with_access (authority_key_t key,
                                location_store_cancellation_t cancellation,
                                bool check_admission,
                                std::uint64_t read_sequence)
    {
        const auto slot = _access_slot;
        const auto started_generation = slot->begin_access (check_admission);
        const auto effective_sequence = read_sequence != 0
                                          ? read_sequence
                                          : runtime::owner_lease_read_order_t::begin (0).sequence;
        auto result = co_await read_authority_core (key, cancellation);
        if (cancellation.stop_requested ()) {
            co_return result_t<authority_read_result_t>::failure (
              framework_error_kind_t::shutting_down, "location lookup cancelled");
        }
        const auto *snapshot = std::get_if<authority_snapshot_t> (&result);
        slot->observe_if_active (started_generation, [&] (const access_t &access) {
            if (access.observe_route)
                access.observe_route (
                  key, snapshot ? std::make_optional (snapshot->store_version) : std::nullopt,
                  effective_sequence);
        });
        if (snapshot) {
            slot->observe_if_active (started_generation, [&] (const access_t &access) {
                if (access.observe)
                    access.observe (std::move (key), *snapshot);
            });
        }
        co_return result;
    }

  public:
    virtual task_t<authority_read_result_t>
    read_authority_core (authority_key_t key, location_store_cancellation_t cancellation = {}) = 0;
    task_t<authority_compare_exchange_result_t>
    compare_exchange_authority (authority_key_t key,
                                std::string expected_store_version,
                                authority_mutation_t mutation,
                                location_store_cancellation_t cancellation = {})
    {
        const auto slot = _access_slot;
        const auto started_generation =
          slot->begin_access (!std::holds_alternative<authority_delete_t> (mutation));
        const auto read_sequence = runtime::owner_lease_read_order_t::begin (0).sequence;
        auto result = co_await compare_exchange_authority_core (
          key, std::move (expected_store_version), std::move (mutation), cancellation);
        slot->observe_if_active (started_generation, [&] (const access_t &access) {
            if (!access.observe_route)
                return;
            if (const auto *stored = std::get_if<authority_stored_t> (&result))
                access.observe_route (key, stored->snapshot.store_version, read_sequence);
            else if (std::holds_alternative<authority_deleted_t> (result))
                access.observe_route (key, std::nullopt, read_sequence);
            else if (const auto *conflict = std::get_if<authority_conflict_t> (&result)) {
                const auto *current = std::get_if<authority_snapshot_t> (&conflict->current);
                access.observe_route (
                  key, current ? std::make_optional (current->store_version) : std::nullopt,
                  read_sequence);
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
    // The first read of a creation request that a target received. A retained result answers a
    // repeated request also while admission is closed; a failed read then ends the new work with
    // ShuttingDown (Location runtime §5.1).
    task_t<std::optional<creation_terminal_record_t>>
    read_creation_terminal_for_new_work (creation_operation_identity_t operation,
                                         std::stop_token cancellation = {})
    {
        try {
            co_return co_await read_creation_terminal (std::move (operation), cancellation);
        }
        catch (...) {
            require_admission ();
            throw;
        }
    }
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
        const auto read = co_await read_authority_core (key, cancellation);
        const auto *current = std::get_if<authority_snapshot_t> (&read);
        if (!current || !discarded.same_incarnation (*current))
            co_return true;
        // Another host leaves no reservation of its own under this incarnation.
        const bool creating = current->allocation.state == placement_allocation_state_t::reserved
                              && current->pending_creation;
        if (!creating && current->allocation.state != placement_allocation_state_t::active)
            co_return false;
        if (!creating && current->allocation.object_kind == placement_object_kind_t::user_spot) {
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
            // A host that joined its Store again has another owner ID than its old records.
            if (current->owner.owner_id != current_owner.owner_id
                || current->owner.lease_generation != current_owner.lease_generation)
                co_return false;
            if (creating) {
                const auto &allocation = current->allocation;
                const auto object_id = authority_object_id (key);
                if (!object_id)
                    co_return false;
                const auto aborted = co_await abort (
                  {{allocation.object_kind, *object_id},
                   {current->pending_creation->reservation_id, current->store_version,
                    current->object_generation, current->authority_owner_generation,
                    allocation.target, allocation.capacity_bundle}},
                  cancellation);
                co_return std::holds_alternative<object_aborted_t> (aborted);
            }
            const auto deleted = co_await compare_exchange_authority_core (
              key, current->store_version, authority_delete_t{}, cancellation);
            co_return std::holds_alternative<authority_deleted_t> (deleted);
        }
        std::optional<authority_snapshot_t> object;
        if (!creating)
            object = std::move (discarded);
        co_return co_await release_ended_reservation (key, current->store_version, cancellation,
                                                      std::nullopt, std::move (object));
    }
    // Location runtime §7.1: the target deletes its own reservations of one object. Returns those
    // that can still appear. The release of an ended owner belongs to §6.1.
    task_t<std::vector<discarded_reservation_t>>
    cleanup_reservations (std::vector<discarded_reservation_t> discarded,
                          location_owner_token_t current_owner)
    {
        if (discarded.empty ())
            co_return discarded;
        const auto read = co_await read_authority_core (discarded.front ().authority_key);
        const auto *current = std::get_if<authority_snapshot_t> (&read);
        auto fence = current ? reservation_fence (*current) : std::nullopt;
        const auto stored = fence ? fence->reservation_id : std::string{};
        const auto own =
          std::ranges::find (discarded, stored, &discarded_reservation_t::reservation_id);
        bool deleted = false;
        const auto same_lease = [&] (const auto &item) {
            return item.owner.owner_id == current_owner.owner_id
                   && item.owner.lease_generation == current_owner.lease_generation;
        };
        if (own != discarded.end () && !same_lease (*own)) {
            deleted =
              co_await release_ended_reservation (own->authority_key, current->store_version);
        } else if (own != discarded.end ()) {
            object_abort_request_t request{own->key, std::move (*fence)};
            const auto result = co_await abort (std::move (request));
            deleted = std::holds_alternative<object_aborted_t> (result)
                      || std::holds_alternative<object_already_aborted_t> (result);
        }
        const auto released = [&] (const auto &item) {
            return item.reservation_id == stored ? deleted : item.stored || !same_lease (item);
        };
        for (const auto &item : discarded)
            if (item.removed && released (item))
                item.removed->complete (result_t<void>::success ());
        std::erase_if (discarded, released);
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

    // Location runtime §6.1: a batch that creates a record without the version of a record it read
    // carries the writing host's own lease. A repository without a host has no lease to carry.
    std::optional<location_owner_token_t> writing_owner () const
    {
        const auto access = host_access ();
        if (!access || !access->owner)
            return std::nullopt;
        auto owner = access->owner ();
        if (!owner)
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "The host holds no owner lease for a new Location record");
        return owner;
    }

  private:
    virtual task_t<std::optional<std::vector<std::byte>>>
    read_creation_request_bytes (std::string reservation_id) = 0;
    std::shared_ptr<access_slot_t> _access_slot = std::make_shared<access_slot_t> ();

  protected:
    // Location runtime §6.1. The caller read `owner` as invalid at `store_now`. Each token
    // keeps the first such observation: an invalid token never becomes valid again, so a delayed
    // read can neither restart nor shorten the wait, and every record of the token shares it.
    bool release_wait_elapsed (const location_owner_token_t &owner,
                               std::chrono::system_clock::time_point store_now)
    {
        const std::lock_guard lock (_reclaim_mutex);
        const auto now = _reclaim_now ();
        const auto &first = _release_observations
                              .try_emplace (std::pair{owner.owner_id, owner.lease_generation},
                                            release_observation_t{now, store_now})
                              .first->second;
        return now - first.at >= _release_wait && store_now - first.store_now >= _release_wait;
    }

    std::chrono::milliseconds isolation_age ()
    {
        const std::lock_guard lock (_reclaim_mutex);
        return _isolation_age;
    }

  private:
    struct release_observation_t
    {
        std::chrono::steady_clock::time_point at;
        std::chrono::system_clock::time_point store_now;
    };
    std::mutex _reclaim_mutex;
    std::map<std::pair<std::string, std::int64_t>, release_observation_t> _release_observations;
    std::chrono::milliseconds _release_wait{
      owner_release_wait (default_owner_isolation_timeout (detail::default_owner_lease_ttl ()),
                          detail::default_owner_lease_fencing_margin (),
                          detail::default_owner_lease_ttl ())};
    std::chrono::milliseconds _isolation_age{detail::default_owner_lease_renew_interval ()
                                             + detail::default_owner_lease_ttl ()};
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
