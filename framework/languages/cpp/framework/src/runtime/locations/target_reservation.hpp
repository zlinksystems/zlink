/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/authority_key_codec.hpp"
#include "runtime/locations/location_repository.hpp"

#include <zlink/framework/contracts/dispatch/task.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <unordered_map>
#include <variant>
#include <vector>

namespace zlink::framework::runtime
{

inline constexpr std::chrono::milliseconds kCreationRetryInitialDelay{10};
inline constexpr std::chrono::milliseconds kCreationRetryMaxDelay{1000};

// Exponential backoff from 10 ms up to 1000 ms (Location Runtime §7, §7.1).
std::chrono::milliseconds next_creation_retry_delay (std::chrono::milliseconds current) noexcept;

// Returns true when an exception represents an indeterminate Store outcome
// (transport/timeout/transient failure) rather than a definitive contract rejection.
bool is_indeterminate_creation_error (const std::exception_ptr &failure) noexcept;

// Signals transport dispatch to suppress the wire reply because the target owner
// lease or lifecycle ended before a creation settlement write was confirmed (§7).
class target_outcome_unconfirmed_exception_t final : public framework_exception_t
{
  public:
    target_outcome_unconfirmed_exception_t ();
};

// Wraps an exception thrown by Reserve before any Store write was submitted so
// reserve_target_creation rethrows the original failure instead of retrying it
// as an ambiguous write outcome.
class target_definite_reserve_failure_exception_t final : public std::exception
{
  public:
    explicit target_definite_reserve_failure_exception_t (std::exception_ptr cause) :
        _cause (std::move (cause))
    {
    }
    const char *what () const noexcept override { return "Reserve failed before submitting write"; }
    std::exception_ptr cause () const noexcept { return _cause; }

  private:
    std::exception_ptr _cause;
};

// Target-side Reserve result carrying the Stage A/B adapter alternative for a
// pre-existing creation terminal record (Location Runtime §7).
struct target_reserve_already_completed_t
{
    creation_terminal_record_t terminal;
};

using target_reserve_result_t = std::variant<object_reserved_t,
                                             target_reserve_already_completed_t,
                                             object_already_exists_t,
                                             object_type_mismatch_t,
                                             object_placement_capacity_exhausted_t,
                                             object_reserve_conflict_t,
                                             authority_generation_exhausted_t>;

// Callback signatures aligned with location_runtime_t::discarded_reservation_cleanup()
// and location_runtime_t::on_owner_lease_ended().
using cleanup_discarded_reservation_fn = std::function<task_t<void> (discarded_reservation_t)>;
using cleanup_discarded_reservation_bool_fn =
  std::function<task_t<bool> (const discarded_reservation_t &)>;
using owner_lease_ended_listener_t = std::function<void ()>;
using on_owner_lease_ended_fn =
  std::function<std::function<void ()> (owner_lease_ended_listener_t)>;

// Dependency-injected repository/clock/lease operations for target-owned creation.
// Stage B wires these directly to location_repository_t and location_runtime_t.
struct target_reservation_ops_t
{
    std::function<std::optional<location_owner_token_t> ()> target_owner;

    std::function<task_t<target_reserve_result_t> (const object_reserve_request_t &,
                                                   const std::string &reservation_id)>
      reserve;
    std::function<task_t<object_abort_result_t> (const object_abort_request_t &)> abort;
    std::function<task_t<authority_read_result_t> (const authority_key_t &)> read_authority;
    std::function<task_t<std::optional<creation_terminal_record_t>> (
      const creation_operation_identity_t &)>
      read_creation_terminal;
    std::function<bool ()> owns_live;
    on_owner_lease_ended_fn on_owner_lease_ended;
    cleanup_discarded_reservation_fn cleanup_discarded_reservation;
    std::function<task_t<void> (std::chrono::milliseconds, std::stop_token)> delay;
    std::function<std::chrono::steady_clock::time_point ()> now;
    std::function<std::string ()> new_reservation_id;
};

// Tracks target-owned reservations whose submitted Reserve writes have not all been
// confirmed so owner lease renewals clean up late writes left behind by ended
// creations without ever deleting live processing or confirmed Ready reservations
// (Location Runtime §7, §7.1).
class unconfirmed_reservation_tracker_t final
    : public std::enable_shared_from_this<unconfirmed_reservation_tracker_t>
{
  public:
    class write_handle_t final
    {
      public:
        write_handle_t () = default;
        void answered ();
        void unanswered ();
        explicit operator bool () const noexcept { return _finish != nullptr; }

      private:
        friend class unconfirmed_reservation_tracker_t;
        explicit write_handle_t (std::function<void (bool)> finish);
        std::shared_ptr<std::atomic_bool> _settled;
        std::function<void (bool)> _finish;
    };

  private:
    struct entry_t;

  public:
    class handle_t final
    {
      public:
        handle_t () = default;
        std::optional<write_handle_t> write_submitted ();
        bool try_continue ();
        void mark_creation_finished ();
        void finish_processing ();
        void finish_unconfirmed_cleanup ();
        explicit operator bool () const noexcept { return _entry != nullptr; }

      private:
        friend class unconfirmed_reservation_tracker_t;
        handle_t (std::weak_ptr<unconfirmed_reservation_tracker_t> tracker,
                  std::shared_ptr<entry_t> entry);
        std::weak_ptr<unconfirmed_reservation_tracker_t> _tracker;
        std::shared_ptr<entry_t> _entry;
    };

    static std::shared_ptr<unconfirmed_reservation_tracker_t> create ();

    handle_t track (object_creation_key_t key,
                    authority_key_t authority_key,
                    std::string reservation_id,
                    location_owner_token_t owner);

    void finish_reservation (const std::string &reservation_id);

    std::size_t size () const;

    // Runs renewal cleanup ONLY for reservations whose creation processing ended
    // with unanswered writes (or continued reservations whose owner changed) and
    // with zero in-flight writes. Never cleans live processing or Ready entries.
    task_t<void> settle_on_renewal (cleanup_discarded_reservation_fn cleanup,
                                    std::function<std::optional<location_owner_token_t> ()> owner);

    task_t<void>
    settle_on_renewal_checked (cleanup_discarded_reservation_bool_fn cleanup,
                               std::function<std::optional<location_owner_token_t> ()> owner);

  private:
    enum class state_t
    {
        processing,
        continued,
        awaiting_cleanup,
        cleaning,
        resolved
    };

    struct entry_t
    {
        object_creation_key_t key;
        authority_key_t authority_key;
        std::string reservation_id;
        location_owner_token_t owner;
        state_t state = state_t::processing;
        std::size_t in_flight_writes = 0;
        std::size_t unanswered_writes = 0;
        bool processing_ended = false;
    };

    void resolve_or_await_cleanup_locked (const std::shared_ptr<entry_t> &entry);
    bool try_begin_cleanup_locked (const std::shared_ptr<entry_t> &entry,
                                   const std::optional<location_owner_token_t> &current_owner);
    void end_cleanup_locked (const std::shared_ptr<entry_t> &entry, bool resolved);

    mutable std::mutex _mutex;
    std::unordered_map<std::string, std::shared_ptr<entry_t>> _entries;
    bool _settling = false;
};

struct target_reserve_context_t
{
    target_reservation_ops_t ops;
    std::shared_ptr<unconfirmed_reservation_tracker_t> tracker;
    object_reserve_request_t request;
    std::optional<creation_operation_identity_t> operation;
    std::chrono::steady_clock::time_point deadline{};
    std::stop_token cancellation{};
};

struct target_reserve_outcome_t
{
    target_reserve_result_t result;
    unconfirmed_reservation_tracker_t::handle_t tracked;
    bool unconfirmed_on_lease_loss = false;
};

// Reserves the object as its own owner on the target node (§7, §7.1).
// Generates one reservation_id before the first write and reuses it across retries.
// On Reserve conflict or unanswered write, reads authority FIRST then creation terminal.
// On unanswered write with Missing authority, backs off 10 ms..1000 ms clamped to deadline.
task_t<target_reserve_outcome_t> reserve_target_creation (target_reserve_context_t context);

// Pre-callback abort helper: cancels the reservation only without writing a Failed terminal.
// Marks the tracked entry finished if deletion is confirmed, otherwise leaves it for
// renewal cleanup. Returns true if deletion was confirmed or already superseded.
task_t<bool>
abort_reservation_without_terminal (target_reservation_ops_t ops,
                                    unconfirmed_reservation_tracker_t::handle_t tracked,
                                    object_creation_key_t key,
                                    object_reservation_fence_t fence);

task_t<result_t<std::optional<creation_terminal_record_t>>>
confirm_remote_abort (target_reservation_ops_t ops,
                      unconfirmed_reservation_tracker_t::handle_t tracked,
                      object_creation_key_t key,
                      object_reservation_fence_t fence,
                      creation_operation_identity_t operation,
                      std::chrono::steady_clock::time_point deadline);

enum class settle_outcome_t
{
    // The creation completion or abort batch was applied and owner lease remained live.
    applied,
    // A creation terminal record was found on authority-then-terminal recovery while live.
    terminal_found,
    // The reservation ended without a terminal record while live (reply stale/moving).
    reservation_ended,
    // Target owner lease or lifecycle ended before outcome was confirmed (send NO reply).
    lease_ended
};

struct target_settle_result_t
{
    settle_outcome_t outcome = settle_outcome_t::reservation_ended;
    std::optional<creation_terminal_record_t> terminal;
    std::optional<authority_read_result_t> authority;

    std::optional<authority_snapshot_t> ready_snapshot () const
    {
        if (authority) {
            const auto *snapshot = std::get_if<authority_snapshot_t> (&*authority);
            if (snapshot && snapshot->allocation.state == placement_allocation_state_t::active)
                return *snapshot;
        }
        return std::nullopt;
    }
};

// Location runtime §7, §10. A lost delete reply requires a read before another write.
// A newer version belongs to its current owner even if the SpotId was reused.
task_t<void> release_uncommitted_spot (std::shared_ptr<location_repository_t> store,
                                       target_reservation_ops_t ops,
                                       authority_key_t key,
                                       authority_snapshot_t ready);

struct target_settle_context_t
{
    target_reservation_ops_t ops;
    authority_key_t authority_key;
    authority_snapshot_t initial_authority;
    std::string reservation_id;
    std::optional<creation_operation_identity_t> operation;
    // Submits one settlement attempt using the refreshed authority snapshot (caller
    // re-reads capacity as needed). Returns true when the batch applied cleanly.
    std::function<task_t<bool> (const authority_snapshot_t &)> submit;
};

// Validates the stored result against the submitted Created publication and reservation.
bool matches_own_created_terminal (const target_settle_result_t &settled,
                                   const creation_operation_identity_t &operation,
                                   const std::vector<std::byte> &created_envelope,
                                   placement_object_kind_t kind,
                                   const object_reservation_fence_t &fence) noexcept;

// Settles a target-owned creation result or cancellation batch with NO operation deadline (§7).
// Races every write, recovery read, and retry delay against on_owner_lease_ended so lease loss
// exits immediately with settle_outcome_t::lease_ended even if the Store never answers.
// Checks owns_live() immediately after every returning write or read.
task_t<target_settle_result_t> settle_target_creation (target_settle_context_t context);

enum class stored_terminal_status_t
{
    found,
    missing,
    renew_timeout,
    unreachable,
    deadline_exceeded,
    cancelled,
    data_lost
};

struct stored_terminal_read_result_t
{
    stored_terminal_status_t status = stored_terminal_status_t::missing;
    std::optional<creation_terminal_record_t> terminal;
    std::string error_message;
};

inline constexpr std::chrono::milliseconds default_stored_terminal_renew_timeout{3000};

struct stored_terminal_read_context_t
{
    std::function<task_t<std::optional<creation_terminal_record_t>> (
      const creation_operation_identity_t &)>
      read_creation_terminal;
    creation_operation_identity_t operation;
    std::chrono::steady_clock::time_point caller_deadline{};
    std::chrono::milliseconds renew_timeout = default_stored_terminal_renew_timeout;
    std::stop_token caller_cancellation{};
    std::function<std::chrono::steady_clock::time_point ()> now;
    std::function<task_t<void> (std::chrono::milliseconds, std::stop_token)> delay;
};

// Reads a stored creation terminal once after a lost reply (Location Runtime §7).
// Bounds the Store lookup by renew_timeout using a separate timer from caller_deadline
// so a deadline collision deterministically returns deadline_exceeded rather than
// falling back to the original failure. Caller cancellation skips/aborts immediately.
task_t<stored_terminal_read_result_t>
read_stored_creation_terminal_once (stored_terminal_read_context_t context);

} // namespace zlink::framework::runtime
