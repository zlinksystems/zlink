/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <deque>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::runtime
{

inline constexpr auto default_offload_executor_drain_grace = std::chrono::seconds (1);

// Process-wide S1 worker budget shared across default application pools.
// Each pool retains a floor of 2 workers (per S1 split-pool minimum) while
// additional workers above that floor share the process application budget.
class shared_worker_budget_t
{
  public:
    explicit shared_worker_budget_t (std::size_t capacity) noexcept : _capacity (capacity) {}

    bool try_acquire (std::size_t current_pool_non_role_workers,
                      std::size_t floor_count = 2) noexcept
    {
        if (current_pool_non_role_workers < floor_count) {
            _claimed.fetch_add (1, std::memory_order_acq_rel);
            return true;
        }
        std::size_t current = _claimed.load (std::memory_order_acquire);
        while (current < _capacity) {
            if (_claimed.compare_exchange_weak (current, current + 1, std::memory_order_acq_rel,
                                                std::memory_order_acquire))
                return true;
        }
        return false;
    }

    void release () noexcept { _claimed.fetch_sub (1, std::memory_order_acq_rel); }

    std::size_t capacity () const noexcept { return _capacity; }
    std::size_t claimed () const noexcept { return _claimed.load (std::memory_order_acquire); }

  private:
    std::size_t _capacity;
    std::atomic<std::size_t> _claimed{0};
};

std::shared_ptr<shared_worker_budget_t> default_application_worker_budget ();

class offload_executor_t
{
    struct impl_t;

  public:
    using turns_t = std::vector<std::function<void ()>>;
    class role_t
    {
      public:
        virtual ~role_t () = default;
        // Exceptions preserve the dedicated receive thread's terminate policy.
        // One complete receive rotation; false means the role has stopped.
        virtual bool run () = 0;
        // Publication returns before worker assignment or application entry.
        virtual bool publish () { return false; }
        virtual turns_t *completions () { return nullptr; }
        virtual void dispatch_remaining () {}

      private:
        friend class offload_executor_t;
        // A role is unannounced until its first receive_pause_t.
        enum class receive_state_t
        {
            unannounced,
            receiving,
            paused
        };
        // Shared with the batches the role handed over, which may outlive it.
        // Written by the thread holding the role, under the pool mutex.
        std::shared_ptr<receive_state_t> _receive_state =
          std::make_shared<receive_state_t> (receive_state_t::unannounced);
    };

    // Surrounds whatever may hold a receive role: its blocking wait and calls
    // into application code. Outside such a pause the role ends its rotations
    // without outside help, so no idle worker is woken for the continuations it
    // handed over. Each rotation end brings one worker to the unclaimed items,
    // by handoff or by a wake, and so does entering a pause. The batches of a
    // role that never uses this scope always have a worker on its way. Scopes
    // nest: the role receives again when the outermost one ends.
    class receive_pause_t
    {
      public:
        receive_pause_t (offload_executor_t &executor, role_t &role) noexcept;
        ~receive_pause_t ();
        receive_pause_t (const receive_pause_t &) = delete;
        receive_pause_t &operator= (const receive_pause_t &) = delete;

      private:
        offload_executor_t &_executor;
        role_t &_role;
        const role_t::receive_state_t _entered;
    };

    template <typename Work> static void run_application_turn (Work &&work) noexcept
    {
        try {
            work ();
        }
        catch (...) {
            // The application owner converts failures into task completions.
        }
    }

    explicit offload_executor_t (std::size_t worker_count = 1,
                                 std::string thread_name = "zlink-offload",
                                 std::size_t max_batch_parallelism = 0,
                                 std::shared_ptr<shared_worker_budget_t> shared_budget = nullptr);
    offload_executor_t (std::size_t min_worker_count,
                        std::size_t max_worker_count,
                        std::chrono::milliseconds idle_timeout,
                        std::string thread_name = "zlink-offload",
                        std::size_t max_batch_parallelism = 0,
                        std::shared_ptr<shared_worker_budget_t> shared_budget = nullptr);
    virtual ~offload_executor_t ();

    offload_executor_t (const offload_executor_t &) = delete;
    offload_executor_t &operator= (const offload_executor_t &) = delete;

    // Defer internal submission notifications on the calling thread until scope exit.
    class deferred_wake_scope_t
    {
      public:
        explicit deferred_wake_scope_t (offload_executor_t &executor) noexcept :
            _executor (executor),
            _previous (std::exchange (_publishing_executor, executor.worker_identity ()))
        {
        }
        ~deferred_wake_scope_t ()
        {
            _publishing_executor = _previous;
            _executor.dispatch_pending ();
        }
        deferred_wake_scope_t (const deferred_wake_scope_t &) = delete;
        deferred_wake_scope_t &operator= (const deferred_wake_scope_t &) = delete;

      private:
        offload_executor_t &_executor;
        offload_executor_t *_previous;
    };

    bool try_submit (std::function<void ()> &work);
    bool try_submit (std::function<void ()> &&work);
    bool try_submit_internal_preserving (std::function<void ()> &work);
    bool try_submit_cancellable (std::function<void (std::stop_token)> work);
    // Internal scheduling retains its separate entry point because shutdown
    // handling differs from public worker submission.
    virtual bool try_submit_internal (std::function<void ()> work);
    // Native continuations: an escaping exception is a delivery defect and
    // terminates, as the former noexcept pool post did. The batch form queues
    // each item separately under one lock and clears the vector on success.
    bool try_submit_native (std::function<void ()> work);
    bool try_submit_native_batch (turns_t &work);
    // Retains already-started asynchronous work in the existing drain count
    // without retaining a worker. The caller releases it at physical terminal.
    class retained_work_t
    {
      public:
        retained_work_t () noexcept = default;
        retained_work_t (retained_work_t &&other) noexcept;
        retained_work_t &operator= (retained_work_t &&other) noexcept;
        retained_work_t (const retained_work_t &) = delete;
        retained_work_t &operator= (const retained_work_t &) = delete;
        ~retained_work_t () noexcept;
        void reset () noexcept;
        explicit operator bool () const noexcept { return _executor != nullptr; }

      private:
        friend class offload_executor_t;
        explicit retained_work_t (offload_executor_t &executor) noexcept;
        std::shared_ptr<impl_t> _owner;
        offload_executor_t *_executor = nullptr;
    };
    retained_work_t retain_internal_work () noexcept;
    // Initial placement uses the workers already created by the constructor.
    bool start_role (std::shared_ptr<role_t> role);
    // A transport contributes its former dedicated poller thread to this pool.
    void start_transport (std::shared_ptr<role_t> role);
    // Seals submission and drains application work while receive roles keep
    // progressing.
    void drain_application (
      std::chrono::steady_clock::time_point deadline = std::chrono::steady_clock::now ()
                                                       + default_offload_executor_drain_grace);
    void submit (std::function<void ()> work);
    void request_stop () noexcept;
    void drain ();
    bool drain_until (std::chrono::steady_clock::time_point deadline);
    void detach () noexcept;
    bool detached () const noexcept { return _detached.load (std::memory_order_acquire); }
    bool wait_for_application_until (std::chrono::steady_clock::time_point deadline);
    bool wait_for_idle_until (std::chrono::steady_clock::time_point deadline);
    bool drained () const;
    std::size_t live_worker_count () const;
    std::size_t max_worker_count () const noexcept;
    std::chrono::milliseconds idle_timeout () const noexcept;
    std::size_t max_batch_parallelism () const noexcept;
    const std::shared_ptr<shared_worker_budget_t> &shared_budget () const noexcept;
    // Threads this executor still owns: running workers and returned workers
    // that the next worker start or drain joins.
    std::size_t owned_thread_count () const;
    static const offload_executor_t *current_worker_executor () noexcept;
    offload_executor_t *worker_identity () noexcept;

  private:
    struct impl_tag_t
    {
    };
    explicit offload_executor_t (impl_tag_t,
                                 std::size_t min_worker_count,
                                 std::size_t max_worker_count,
                                 std::chrono::milliseconds idle_timeout,
                                 std::string thread_name,
                                 std::size_t max_batch_parallelism,
                                 std::shared_ptr<shared_worker_budget_t> shared_budget);
    std::shared_ptr<impl_t> _impl;
    std::atomic<bool> _detached{false};
    std::weak_ptr<impl_t> _worker_owner;
    void start_owned_workers (const std::shared_ptr<impl_t> &owner);
    void detach_workers () noexcept;
    offload_executor_t &implementation () noexcept;
    const offload_executor_t &implementation () const noexcept;
    friend struct offload_executor_test_access_t;

    bool wait_for_idle_locked_until (std::unique_lock<std::mutex> &lock,
                                     std::chrono::steady_clock::time_point deadline);

    static thread_local const offload_executor_t *_current_worker_executor;
    // A receive rotation's continuations. Workers claim items with one atomic
    // increment each; the queue lock is taken per claimer, not per item.
    // While items are unclaimed, either the role that handed the batch over is
    // between its pauses or one idle worker is on its way: an arriving worker
    // wakes the next one before it runs an item. A blocked continuation never
    // holds the others.
    struct native_batch_t
    {
        native_batch_t (turns_t &&work,
                        std::shared_ptr<const role_t::receive_state_t> receive_state_) :
            items (std::move (work)), receive_state (std::move (receive_state_))
        {
        }
        std::size_t unclaimed () const noexcept
        {
            const auto claimed = next.load (std::memory_order_relaxed);
            return claimed < items.size () ? items.size () - claimed : 0;
        }
        turns_t items;
        std::atomic<std::size_t> next{0};
        // Workers that were woken for the batch and have not arrived yet.
        // Protected by the pool mutex.
        std::size_t assigned = 0;
        // Empty for a batch that no receive role handed over.
        std::shared_ptr<const role_t::receive_state_t> receive_state;
    };
    using work_t = std::variant<std::function<void ()>,
                                std::function<void (std::stop_token)>,
                                std::shared_ptr<role_t>,
                                std::shared_ptr<native_batch_t>>;
    struct work_item_t
    {
        work_t work;
        std::optional<std::stop_source> cancellation;
        bool native = false;
    };

    struct worker_t : std::enable_shared_from_this<worker_t>
    {
        std::thread thread;
        std::condition_variable ready;
        std::optional<work_item_t> assignment;
        std::size_t first_batch_index = 0;
        worker_t *previous_idle = nullptr;
        worker_t *next_idle = nullptr;
        bool budget_claimed = false;
    };
    struct retired_worker_joiner_t
    {
        std::vector<std::shared_ptr<worker_t>> workers;
        ~retired_worker_joiner_t ();
    };
    static thread_local offload_executor_t *_publishing_executor;
    bool try_submit_application (work_t work);
    bool publishing_role () const noexcept;
    bool idle_workers_exceed_locked (std::size_t count) const noexcept;
    void add_idle_locked (worker_t &worker) noexcept;
    void remove_idle_locked (worker_t &worker) noexcept;
    std::shared_ptr<worker_t> assign_worker_locked (worker_t *current, bool rotation_ended = false);
    std::shared_ptr<worker_t> assign_after_rotation (const role_t &role);
    void drop_exhausted_batches_locked () noexcept;
    std::deque<work_item_t>::iterator next_assignable_locked (bool rotating = false) noexcept;
    void begin_batch_locked (worker_t &worker) noexcept;
    role_t::receive_state_t pause_receiving (role_t &role);
    void push_batch_locked (turns_t &work,
                            std::vector<std::shared_ptr<worker_t>> &retired_workers,
                            std::shared_ptr<const role_t::receive_state_t> receive_state = {});
    void dispatch_pending ();
    void wake_workers ();
    std::shared_ptr<worker_t> try_handoff (worker_t &worker);
    void worker_loop (worker_t &worker);
    bool application_queue_empty_locked () const noexcept;
    void complete_work_locked ();
    void start_worker_locked (std::vector<std::shared_ptr<worker_t>> &retired_workers,
                              bool budget_claimed = false,
                              std::shared_ptr<role_t> role = {});
    void
    maybe_start_non_role_worker_locked (std::vector<std::shared_ptr<worker_t>> &retired_workers);
    void retire_current_worker_locked (worker_t &worker);
    void take_retired_workers_locked (std::vector<std::shared_ptr<worker_t>> &out);

    mutable std::mutex _mutex;
    std::condition_variable _empty;
    std::deque<work_item_t> _queue;
    // [0, _live_workers) run worker_loop; the rest have returned.
    std::vector<std::shared_ptr<worker_t>> _workers;
    worker_t *_idle_head = nullptr;
    std::vector<std::stop_source *> _active_cancellations;
    std::size_t _min_worker_count = 1;
    std::size_t _max_worker_count = 1;
    std::size_t _max_batch_parallelism = 2;
    std::shared_ptr<shared_worker_budget_t> _shared_budget;
    std::chrono::milliseconds _idle_timeout{0};
    std::string _thread_name;
    bool _stopping = false;
    std::size_t _active = 0;
    std::size_t _role_active = 0;
    std::size_t _running_non_role = 0;
    std::size_t _live_workers = 0;
    std::atomic<bool> _drain_join_safe{false};
};

// Runtimes share one process pool and retain it until their lanes have drained.
std::shared_ptr<offload_executor_t> infrastructure_executor ();
void drain_or_retire (std::shared_ptr<offload_executor_t> executor,
                      std::chrono::steady_clock::time_point deadline) noexcept;

} // namespace zlink::framework::runtime
