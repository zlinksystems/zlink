/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/peer_owner_tracker.hpp"

#include "runtime/locations/location_repository.hpp"

#include <algorithm>
#include <cstddef>
#include <exception>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>

namespace zlink::framework::runtime
{
namespace
{
using descriptor_ptr_t = peer_owner_tracker_t::descriptor_ptr_t;
using completion_t = task_completion_source_t<descriptor_ptr_t>;
using completion_ptr_t = std::shared_ptr<completion_t>;

constexpr std::size_t k_descriptor_page_size = 128;

struct owner_token_t
{
    std::string owner_id;
    std::int64_t lease_generation = 0;

    bool operator== (const owner_token_t &) const = default;

    bool matches (const location_owner_token_t &other) const noexcept
    {
        return owner_id == other.owner_id && lease_generation == other.lease_generation;
    }
};

owner_token_t token_of (const mesh_node_descriptor_t &descriptor)
{
    return {descriptor.owner_id, descriptor.lease_generation};
}

struct peer_key_t
{
    std::string mesh_name;
    std::vector<std::uint8_t> node_rid;
    std::uint64_t node_generation = 0;

    bool operator== (const peer_key_t &) const = default;
};

struct peer_key_hash_t
{
    std::size_t operator() (const peer_key_t &key) const noexcept
    {
        std::size_t seed = std::hash<std::string>{}(key.mesh_name);
        auto mix = [&seed] (std::size_t value) noexcept {
            seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
        };
        mix (std::hash<std::uint64_t>{}(key.node_generation));
        for (const auto byte : key.node_rid)
            mix (static_cast<std::size_t> (byte));
        return seed;
    }
};

struct verified_owner_t
{
    owner_token_t token;
    std::chrono::system_clock::time_point expires_at{};
    descriptor_ptr_t descriptor;
};

struct peer_entry_t
{
    std::mutex mutex;
    descriptor_ptr_t descriptor;
    std::uint64_t applied_descriptor_seq = 0;
    std::optional<verified_owner_t> verified;
    std::uint64_t applied_lease_seq = 0;
    completion_ptr_t in_flight;
    bool removed = false;
};

struct store_state_t
{
    explicit store_state_t (std::uint64_t epoch_value) : epoch (epoch_value) {}

    const std::uint64_t epoch;
    std::mutex map_mutex;
    std::unordered_map<peer_key_t, std::shared_ptr<peer_entry_t>, peer_key_hash_t> peers;
    // Leaf mutex: never acquire map_mutex or entry->mutex while holding owner_index_mutex.
    std::mutex owner_index_mutex;
    std::unordered_map<std::string, std::unordered_set<peer_key_t, peer_key_hash_t>> peers_by_owner;
};

using store_state_ptr_t = std::shared_ptr<store_state_t>;

void index_owner (const store_state_ptr_t &state,
                  const std::string &owner_id,
                  const peer_key_t &key)
{
    const std::lock_guard lock (state->owner_index_mutex);
    state->peers_by_owner[owner_id].insert (key);
}

void unindex_owner (const store_state_ptr_t &state,
                    const std::string &owner_id,
                    const peer_key_t &key)
{
    const std::lock_guard lock (state->owner_index_mutex);
    const auto found = state->peers_by_owner.find (owner_id);
    if (found == state->peers_by_owner.end ())
        return;
    found->second.erase (key);
    if (found->second.empty ())
        state->peers_by_owner.erase (found);
}

std::vector<peer_key_t> indexed_keys (const store_state_ptr_t &state, const std::string &owner_id)
{
    const std::lock_guard lock (state->owner_index_mutex);
    const auto found = state->peers_by_owner.find (owner_id);
    if (found == state->peers_by_owner.end ())
        return {};
    return {found->second.begin (), found->second.end ()};
}

void dispatch_completion (const peer_owner_tracker_t::completion_executor_t &executor,
                          std::function<void ()> action)
{
    if (executor)
        executor (std::move (action));
    else
        action ();
}

} // namespace

struct peer_owner_tracker_t::context_t
{
    explicit context_t (location_repository_t &store_ref,
                        store_time_reached_t store_time_reached_fn,
                        local_lease_t local_lease_fn,
                        completion_executor_t completion_executor_fn) :
        store (&store_ref),
        store_time_reached (std::move (store_time_reached_fn)),
        local_lease (std::move (local_lease_fn)),
        completion_executor (std::move (completion_executor_fn)),
        state (std::make_shared<store_state_t> (0))
    {
    }

    store_state_ptr_t current_state () const
    {
        const std::lock_guard lock (state_mutex);
        return state;
    }

    bool is_current_state (const store_state_ptr_t &expected) const
    {
        const std::lock_guard lock (state_mutex);
        return state == expected;
    }

    bool has_store_time_reached (std::chrono::system_clock::time_point expires_at) const
    {
        store_time_reached_t fn;
        {
            const std::lock_guard lock (config_mutex);
            fn = store_time_reached;
        }
        return fn && fn (expires_at);
    }

    local_lease_t get_local_lease () const
    {
        const std::lock_guard lock (config_mutex);
        return local_lease;
    }

    completion_executor_t get_completion_executor () const
    {
        const std::lock_guard lock (config_mutex);
        return completion_executor;
    }

    // Must be called with entry->mutex held.
    bool is_current_entry (const store_state_ptr_t &expected, const peer_entry_t &entry) const
    {
        return !entry.removed && is_current_state (expected);
    }

    // Checks expiry outside entry->mutex so store_time_reached never runs under a lock.
    std::optional<verified_owner_t>
    load_usable_verified (const std::shared_ptr<peer_entry_t> &entry) const
    {
        std::optional<verified_owner_t> candidate;
        {
            const std::lock_guard lock (entry->mutex);
            candidate = entry->verified;
        }
        if (!candidate)
            return std::nullopt;
        if (!has_store_time_reached (candidate->expires_at))
            return candidate;
        const std::lock_guard lock (entry->mutex);
        if (entry->verified && entry->verified->token == candidate->token
            && entry->verified->expires_at == candidate->expires_at) {
            entry->verified.reset ();
            return std::nullopt;
        }
        return entry->verified;
    }

    // Must be called with entry->mutex held. Returns {old_owner_to_unindex, new_owner_to_index}
    // so owner index mutations happen outside entry->mutex.
    std::pair<std::optional<std::string>, std::optional<std::string>> apply_descriptor_locked (
      peer_entry_t &entry, std::uint64_t sequence, const descriptor_ptr_t &descriptor) const
    {
        std::pair<std::optional<std::string>, std::optional<std::string>> reindex;
        if (!owner_lease_read_order_t::should_apply (entry.applied_descriptor_seq, sequence))
            return reindex;
        const auto previous = entry.descriptor;
        entry.applied_descriptor_seq = sequence;
        entry.descriptor = descriptor;
        if (!previous || previous->owner_id != descriptor->owner_id) {
            if (previous)
                reindex.first = previous->owner_id;
            reindex.second = descriptor->owner_id;
        }
        if (entry.verified && entry.verified->token != token_of (*descriptor))
            entry.verified.reset ();
        else if (entry.verified && entry.verified->token == token_of (*descriptor))
            entry.verified->descriptor = descriptor;
        return reindex;
    }

    void update_owner_index (
      const store_state_ptr_t &expected_state,
      const peer_key_t &key,
      const std::pair<std::optional<std::string>, std::optional<std::string>> &reindex) const
    {
        if (reindex.first)
            unindex_owner (expected_state, *reindex.first, key);
        if (reindex.second)
            index_owner (expected_state, *reindex.second, key);
    }

    // Must be called with entry->mutex held.
    // `reached_expiry` is evaluated outside the mutex before calling when a Found lease is valid.
    std::optional<verified_owner_t> apply_lease_locked (peer_entry_t &entry,
                                                        std::uint64_t sequence,
                                                        const owner_token_t &expected_token,
                                                        const owner_lease_read_result_t &result,
                                                        bool reached_expiry,
                                                        bool *lease_token_mismatch = nullptr) const
    {
        if (lease_token_mismatch)
            *lease_token_mismatch = false;
        if (!entry.descriptor || token_of (*entry.descriptor) != expected_token
            || !owner_lease_read_order_t::should_apply (entry.applied_lease_seq, sequence)) {
            return std::nullopt;
        }
        entry.applied_lease_seq = sequence;
        const auto *found = std::get_if<owner_lease_found_t> (&result);
        if (found) {
            if (!expected_token.matches (found->token)) {
                if (lease_token_mismatch)
                    *lease_token_mismatch = true;
                entry.verified.reset ();
                return std::nullopt;
            }
            if (found->lease_expires_at > found->store_now && !reached_expiry) {
                verified_owner_t next{expected_token, found->lease_expires_at, entry.descriptor};
                entry.verified = next;
                return next;
            }
        }
        entry.verified.reset ();
        return std::nullopt;
    }

    bool lease_reached_expiry (const owner_lease_read_result_t &result) const
    {
        const auto *found = std::get_if<owner_lease_found_t> (&result);
        return found && has_store_time_reached (found->lease_expires_at);
    }

    void finish_validation (const store_state_ptr_t &expected_state,
                            const std::shared_ptr<peer_entry_t> &entry,
                            const completion_ptr_t &target,
                            std::exception_ptr failure) const
    {
        const auto current = load_usable_verified (entry);
        descriptor_ptr_t value;
        std::exception_ptr to_fail;
        {
            const std::lock_guard lock (entry->mutex);
            if (entry->in_flight == target)
                entry->in_flight.reset ();
            if (is_current_entry (expected_state, *entry)) {
                if (current && entry->verified && entry->verified->token == current->token)
                    value = entry->verified->descriptor;
                else if (failure)
                    to_fail = std::move (failure);
            }
        }
        if (to_fail)
            target->complete (detail::result_access_t::failure<descriptor_ptr_t> (to_fail));
        else
            target->complete (result_t<descriptor_ptr_t>::success (std::move (value)));
    }

    static task_t<descriptor_ptr_t> find_descriptor_coro (location_repository_t *store,
                                                          peer_key_t key)
    {
        location_page_request_t page;
        page.page_size = k_descriptor_page_size;
        do {
            auto listed = co_await store->list_mesh_nodes_core (key.mesh_name, page);
            for (auto &descriptor : listed.items) {
                if (descriptor.lifecycle_generation == key.node_generation
                    && descriptor.rid.to_bytes () == key.node_rid) {
                    co_return std::make_shared<const mesh_node_descriptor_t> (
                      std::move (descriptor));
                }
            }
            page.continuation_token = std::move (listed.continuation_token);
        } while (page.continuation_token);
        co_return descriptor_ptr_t{};
    }

    static void verify_lease (const std::shared_ptr<context_t> &ctx,
                              const store_state_ptr_t &expected_state,
                              const peer_key_t &key,
                              const std::shared_ptr<peer_entry_t> &entry,
                              const descriptor_ptr_t &descriptor,
                              const completion_ptr_t &target,
                              bool allow_reread_on_mismatch)
    {
        const auto expected_token = token_of (*descriptor);
        const auto lease_identity = owner_lease_read_order_t::begin (expected_state->epoch);
        auto pending = std::make_shared<task_t<owner_lease_read_result_t>> ();
        try {
            *pending = ctx->store->read_owner_lease (descriptor->owner_id);
        }
        catch (...) {
            ctx->finish_validation (expected_state, entry, target, std::current_exception ());
            return;
        }
        detail::observe_task_terminal (
          *pending,
          [pending, ctx, expected_state, key, entry, expected_token, lease_identity, target,
           allow_reread_on_mismatch] (const result_t<owner_lease_read_result_t> &result) {
              if (!result.has_value ()) {
                  ctx->finish_validation (expected_state, entry, target, result.exception ());
                  return;
              }
              bool reread_descriptor = false;
              descriptor_ptr_t updated_descriptor;
              const bool reached_expiry = ctx->lease_reached_expiry (result.value ());
              {
                  const std::lock_guard lock (entry->mutex);
                  if (ctx->is_current_entry (expected_state, *entry)) {
                      bool lease_token_mismatch = false;
                      (void) ctx->apply_lease_locked (*entry, lease_identity.sequence,
                                                      expected_token, result.value (),
                                                      reached_expiry, &lease_token_mismatch);
                      if (!entry->verified && allow_reread_on_mismatch) {
                          const bool descriptor_token_changed =
                            entry->descriptor && token_of (*entry->descriptor) != expected_token;
                          if (descriptor_token_changed)
                              updated_descriptor = entry->descriptor;
                          else if (lease_token_mismatch)
                              reread_descriptor = true;
                      }
                  }
              }
              if (updated_descriptor) {
                  verify_lease (ctx, expected_state, key, entry, updated_descriptor, target, false);
              } else if (reread_descriptor) {
                  find_and_verify (ctx, expected_state, key, entry, target, false);
              } else {
                  ctx->finish_validation (expected_state, entry, target, {});
              }
          });
    }

    static void find_and_verify (const std::shared_ptr<context_t> &ctx,
                                 const store_state_ptr_t &expected_state,
                                 const peer_key_t &key,
                                 const std::shared_ptr<peer_entry_t> &entry,
                                 const completion_ptr_t &target,
                                 bool allow_reread_on_mismatch)
    {
        const auto desc_identity = owner_lease_read_order_t::begin (expected_state->epoch);
        auto pending = std::make_shared<task_t<descriptor_ptr_t>> ();
        try {
            *pending = find_descriptor_coro (ctx->store, key);
        }
        catch (...) {
            ctx->finish_validation (expected_state, entry, target, std::current_exception ());
            return;
        }
        detail::observe_task_terminal (*pending, [pending, ctx, expected_state, key, entry,
                                                  desc_identity, target, allow_reread_on_mismatch] (
                                                   const result_t<descriptor_ptr_t> &result) {
            if (!result.has_value ()) {
                ctx->finish_validation (expected_state, entry, target, result.exception ());
                return;
            }
            const auto &found = result.value ();
            if (!found) {
                ctx->finish_validation (expected_state, entry, target, {});
                return;
            }
            descriptor_ptr_t next_descriptor;
            std::pair<std::optional<std::string>, std::optional<std::string>> reindex;
            bool current = false;
            {
                const std::lock_guard lock (entry->mutex);
                current = ctx->is_current_entry (expected_state, *entry);
                if (current) {
                    reindex = ctx->apply_descriptor_locked (*entry, desc_identity.sequence, found);
                    if (!entry->verified)
                        next_descriptor = entry->descriptor;
                }
            }
            if (current)
                ctx->update_owner_index (expected_state, key, reindex);
            if (current && !next_descriptor && !ctx->load_usable_verified (entry)) {
                const std::lock_guard lock (entry->mutex);
                if (ctx->is_current_entry (expected_state, *entry))
                    next_descriptor = entry->descriptor;
            }
            if (!current || !next_descriptor) {
                ctx->finish_validation (expected_state, entry, target, {});
                return;
            }
            verify_lease (ctx, expected_state, key, entry, next_descriptor, target,
                          allow_reread_on_mismatch);
        });
    }

    static void complete_if_still_current (const std::shared_ptr<context_t> &ctx,
                                           const store_state_ptr_t &expected_state,
                                           const std::shared_ptr<peer_entry_t> &entry,
                                           const completion_ptr_t &expected_waiter,
                                           const owner_token_t &expected_token)
    {
        const auto current = ctx->load_usable_verified (entry);
        descriptor_ptr_t value;
        bool should_complete = false;
        {
            const std::lock_guard lock (entry->mutex);
            if (ctx->is_current_entry (expected_state, *entry)
                && entry->in_flight == expected_waiter && entry->descriptor
                && token_of (*entry->descriptor) == expected_token && current
                && current->token == expected_token && entry->verified
                && entry->verified->token == expected_token) {
                entry->in_flight.reset ();
                value = entry->verified->descriptor;
                should_complete = true;
            }
        }
        if (should_complete)
            expected_waiter->complete (result_t<descriptor_ptr_t>::success (std::move (value)));
    }

    void prune_absent_entries (const store_state_ptr_t &expected_state,
                               const std::string &mesh_name,
                               owner_lease_read_order_t::read_identity_t read_identity,
                               const std::unordered_set<peer_key_t, peer_key_hash_t> &seen,
                               const is_connected_t &is_connected) const
    {
        std::vector<std::pair<peer_key_t, std::shared_ptr<peer_entry_t>>> candidates;
        {
            const std::lock_guard map_lock (expected_state->map_mutex);
            for (const auto &[key, entry] : expected_state->peers) {
                if (key.mesh_name == mesh_name && !seen.contains (key))
                    candidates.emplace_back (key, entry);
            }
        }
        std::vector<std::pair<peer_key_t, std::string>> unindexed;
        for (const auto &[key, entry] : candidates) {
            if (is_connected
                && is_connected (zlink::routing_id_t::from (key.node_rid), key.node_generation))
                continue;
            const auto usable = load_usable_verified (entry);
            if (usable)
                continue;
            std::optional<std::string> owner_to_unindex;
            {
                const std::lock_guard map_lock (expected_state->map_mutex);
                const auto found = expected_state->peers.find (key);
                if (found == expected_state->peers.end () || found->second != entry)
                    continue;
                const std::lock_guard entry_lock (entry->mutex);
                if (entry->applied_descriptor_seq > read_identity.sequence
                    || entry->applied_lease_seq > read_identity.sequence || entry->verified
                    || entry->in_flight) {
                    continue;
                }
                if (entry->descriptor)
                    owner_to_unindex = entry->descriptor->owner_id;
                entry->removed = true;
                expected_state->peers.erase (found);
            }
            if (owner_to_unindex)
                unindexed.emplace_back (key, std::move (*owner_to_unindex));
        }
        for (const auto &[key, owner_id] : unindexed)
            unindex_owner (expected_state, owner_id, key);
    }

    location_repository_t *const store;
    mutable std::mutex config_mutex;
    store_time_reached_t store_time_reached;
    local_lease_t local_lease;
    completion_executor_t completion_executor;
    mutable std::mutex state_mutex;
    store_state_ptr_t state;
};

peer_owner_tracker_t::peer_owner_tracker_t (location_repository_t &store,
                                            store_time_reached_t store_time_reached,
                                            local_lease_t local_lease,
                                            completion_executor_t completion_executor) :
    _ctx (std::make_shared<context_t> (store,
                                       std::move (store_time_reached),
                                       std::move (local_lease),
                                       std::move (completion_executor)))
{
}

void peer_owner_tracker_t::configure_store_time_reached (store_time_reached_t store_time_reached)
{
    const std::lock_guard lock (_ctx->config_mutex);
    _ctx->store_time_reached = std::move (store_time_reached);
}

void peer_owner_tracker_t::configure_local_lease (local_lease_t local_lease)
{
    const std::lock_guard lock (_ctx->config_mutex);
    _ctx->local_lease = std::move (local_lease);
}

void peer_owner_tracker_t::configure_completion_executor (completion_executor_t completion_executor)
{
    const std::lock_guard lock (_ctx->config_mutex);
    _ctx->completion_executor = std::move (completion_executor);
}

std::uint64_t peer_owner_tracker_t::store_epoch () const noexcept
{
    return _ctx->current_state ()->epoch;
}

void peer_owner_tracker_t::store_replaced ()
{
    store_state_ptr_t replaced;
    {
        const std::lock_guard lock (_ctx->state_mutex);
        replaced = _ctx->state;
        _ctx->state = std::make_shared<store_state_t> (replaced->epoch + 1);
    }
    std::vector<std::shared_ptr<peer_entry_t>> entries;
    {
        const std::lock_guard lock (replaced->map_mutex);
        entries.reserve (replaced->peers.size ());
        for (const auto &[_, entry] : replaced->peers)
            entries.push_back (entry);
    }
    std::vector<completion_ptr_t> waiters;
    for (const auto &entry : entries) {
        const std::lock_guard lock (entry->mutex);
        entry->removed = true;
        entry->verified.reset ();
        if (entry->in_flight) {
            waiters.push_back (std::move (entry->in_flight));
            entry->in_flight.reset ();
        }
    }
    if (!waiters.empty ()) {
        dispatch_completion (_ctx->get_completion_executor (),
                             [waiters = std::move (waiters)] () mutable {
                                 for (const auto &waiter : waiters)
                                     waiter->complete (result_t<descriptor_ptr_t>::success ({}));
                             });
    }
}

std::optional<location_owner_token_t>
peer_owner_tracker_t::resolve_self (const std::vector<std::uint8_t> &rid,
                                    std::uint64_t node_generation) const
{
    if (rid.empty () || node_generation == 0)
        return std::nullopt;
    const auto local_lease = _ctx->get_local_lease ();
    if (!local_lease)
        return std::nullopt;
    const auto token = local_lease ();
    if (!token || token->owner_id.empty () || token->lease_generation <= 0)
        return std::nullopt;
    return *token;
}

peer_owner_tracker_t::descriptor_ptr_t
peer_owner_tracker_t::cached (const std::string &mesh_name,
                              const std::vector<std::uint8_t> &rid,
                              std::uint64_t node_generation) const
{
    if (mesh_name.empty () || rid.empty () || node_generation == 0)
        return {};
    const auto state = _ctx->current_state ();
    const peer_key_t key{mesh_name, rid, node_generation};
    std::shared_ptr<peer_entry_t> entry;
    {
        const std::lock_guard lock (state->map_mutex);
        const auto found = state->peers.find (key);
        if (found == state->peers.end ())
            return {};
        entry = found->second;
    }
    const auto current = _ctx->load_usable_verified (entry);
    const std::lock_guard lock (entry->mutex);
    if (!_ctx->is_current_entry (state, *entry) || !current || !entry->verified
        || entry->verified->token != current->token)
        return {};
    return entry->verified->descriptor;
}

void peer_owner_tracker_t::prefetch (const std::string &mesh_name,
                                     const std::vector<std::uint8_t> &rid,
                                     std::uint64_t node_generation)
{
    if (mesh_name.empty () || rid.empty () || node_generation == 0)
        return;
    auto pending =
      std::make_shared<task_t<descriptor_ptr_t>> (resolve (mesh_name, rid, node_generation));
    detail::observe_task_terminal (*pending,
                                   [pending] (const result_t<descriptor_ptr_t> &) noexcept {});
}

task_t<peer_owner_tracker_t::descriptor_ptr_t> peer_owner_tracker_t::resolve (
  const std::string &mesh_name, const std::vector<std::uint8_t> &rid, std::uint64_t node_generation)
{
    if (mesh_name.empty () || rid.empty () || node_generation == 0)
        return task_t<descriptor_ptr_t> (result_t<descriptor_ptr_t>::success ({}));
    const peer_key_t key{mesh_name, rid, node_generation};
    for (;;) {
        const auto state = _ctx->current_state ();
        std::shared_ptr<peer_entry_t> entry;
        {
            const std::lock_guard lock (state->map_mutex);
            if (!_ctx->is_current_state (state))
                continue;
            auto &slot = state->peers[key];
            if (!slot)
                slot = std::make_shared<peer_entry_t> ();
            entry = slot;
        }
        const auto current = _ctx->load_usable_verified (entry);
        completion_ptr_t existing;
        completion_ptr_t created;
        descriptor_ptr_t descriptor;
        {
            const std::lock_guard lock (entry->mutex);
            if (!_ctx->is_current_entry (state, *entry))
                continue;
            if (current && entry->verified && entry->verified->token == current->token)
                return task_t<descriptor_ptr_t> (
                  result_t<descriptor_ptr_t>::success (entry->verified->descriptor));
            if (entry->in_flight) {
                existing = entry->in_flight;
            } else {
                created = std::make_shared<completion_t> ();
                entry->in_flight = created;
                existing = created;
                descriptor = entry->descriptor;
            }
        }
        if (!created)
            return existing->task ();
        auto task = created->task ();
        if (descriptor)
            context_t::verify_lease (_ctx, state, key, entry, descriptor, created, true);
        else
            context_t::find_and_verify (_ctx, state, key, entry, created, true);
        return task;
    }
}

void peer_owner_tracker_t::observe_descriptors (
  const std::string &mesh_name,
  owner_lease_read_order_t::read_identity_t read_identity,
  const std::vector<mesh_node_descriptor_t> &descriptors,
  const is_connected_t &is_connected)
{
    const auto state = _ctx->current_state ();
    if (mesh_name.empty () || read_identity.store_epoch != state->epoch)
        return;
    std::unordered_set<peer_key_t, peer_key_hash_t> seen;
    seen.reserve (descriptors.size ());
    for (const auto &descriptor : descriptors) {
        const peer_key_t key{mesh_name, descriptor.rid.to_bytes (),
                             descriptor.lifecycle_generation};
        seen.insert (key);
        const bool connected =
          is_connected && is_connected (descriptor.rid, descriptor.lifecycle_generation);
        std::shared_ptr<peer_entry_t> entry;
        {
            const std::lock_guard lock (state->map_mutex);
            if (!_ctx->is_current_state (state))
                return;
            if (connected) {
                auto &slot = state->peers[key];
                if (!slot)
                    slot = std::make_shared<peer_entry_t> ();
                entry = slot;
            } else {
                const auto found = state->peers.find (key);
                if (found != state->peers.end ())
                    entry = found->second;
            }
        }
        if (!entry)
            continue;
        std::pair<std::optional<std::string>, std::optional<std::string>> reindex;
        bool current = false;
        const auto shared_descriptor = std::make_shared<const mesh_node_descriptor_t> (descriptor);
        {
            const std::lock_guard lock (entry->mutex);
            current = _ctx->is_current_entry (state, *entry);
            if (current)
                reindex =
                  _ctx->apply_descriptor_locked (*entry, read_identity.sequence, shared_descriptor);
        }
        if (current)
            _ctx->update_owner_index (state, key, reindex);
    }
    _ctx->prune_absent_entries (state, mesh_name, read_identity, seen, is_connected);
}

void peer_owner_tracker_t::on_mesh_nodes_read (
  owner_lease_read_order_t::read_identity_t read_identity,
  const std::vector<mesh_node_descriptor_t> &descriptors)
{
    const auto state = _ctx->current_state ();
    if (read_identity.store_epoch != state->epoch)
        return;
    for (const auto &descriptor : descriptors) {
        const peer_key_t key{descriptor.mesh_name, descriptor.rid.to_bytes (),
                             descriptor.lifecycle_generation};
        std::shared_ptr<peer_entry_t> entry;
        {
            const std::lock_guard lock (state->map_mutex);
            const auto found = state->peers.find (key);
            if (found == state->peers.end ())
                continue;
            entry = found->second;
        }
        std::pair<std::optional<std::string>, std::optional<std::string>> reindex;
        bool current = false;
        const auto shared_descriptor = std::make_shared<const mesh_node_descriptor_t> (descriptor);
        {
            const std::lock_guard lock (entry->mutex);
            current = _ctx->is_current_entry (state, *entry);
            if (current)
                reindex =
                  _ctx->apply_descriptor_locked (*entry, read_identity.sequence, shared_descriptor);
        }
        if (current)
            _ctx->update_owner_index (state, key, reindex);
    }
}

void peer_owner_tracker_t::on_owner_lease_read (
  const std::string &owner_id,
  owner_lease_read_order_t::read_identity_t read_identity,
  const owner_lease_read_result_t &result)
{
    const auto state = _ctx->current_state ();
    if (owner_id.empty () || read_identity.store_epoch != state->epoch)
        return;
    const auto keys = indexed_keys (state, owner_id);
    if (keys.empty ())
        return;
    const bool reached_expiry = _ctx->lease_reached_expiry (result);
    std::vector<std::function<void ()>> completions;
    for (const auto &key : keys) {
        std::shared_ptr<peer_entry_t> entry;
        {
            const std::lock_guard lock (state->map_mutex);
            const auto found = state->peers.find (key);
            if (found == state->peers.end ())
                continue;
            entry = found->second;
        }
        completion_ptr_t waiter;
        std::optional<verified_owner_t> updated;
        {
            const std::lock_guard lock (entry->mutex);
            if (!_ctx->is_current_entry (state, *entry) || !entry->descriptor
                || entry->descriptor->owner_id != owner_id) {
                continue;
            }
            updated =
              _ctx->apply_lease_locked (*entry, read_identity.sequence,
                                        token_of (*entry->descriptor), result, reached_expiry);
            if (updated && entry->in_flight)
                waiter = entry->in_flight;
        }
        if (waiter && updated) {
            completions.push_back ([ctx = _ctx, state, entry, waiter, token = updated->token] {
                context_t::complete_if_still_current (ctx, state, entry, waiter, token);
            });
        }
    }
    if (!completions.empty ()) {
        dispatch_completion (_ctx->get_completion_executor (),
                             [completions = std::move (completions)] {
                                 for (const auto &complete : completions)
                                     complete ();
                             });
    }
}

} // namespace zlink::framework::runtime
