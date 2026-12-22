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
  public:
    class role_t
    {
      public:
        virtual ~role_t () = default;
        // Exceptions preserve the dedicated receive thread's terminate policy.
        // One complete receive rotation; false means the role has stopped.
        virtual bool run () = 0;
        // Publication returns before worker assignment or application entry.
        virtual bool publish () { return false; }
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
            _executor (executor), _previous (std::exchange (_publishing_executor, &executor))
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

    bool try_submit (std::function<void ()> work);
    bool try_submit_cancellable (std::function<void (std::stop_token)> work);
    // Internal scheduling retains its separate entry point because shutdown
    // handling differs from public worker submission.
    virtual bool try_submit_internal (std::function<void ()> work);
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
        offload_executor_t *_executor = nullptr;
    };
    retained_work_t retain_internal_work () noexcept;
    // Initial placement uses the workers already created by the constructor.
    bool start_role (std::shared_ptr<role_t> role);
    // Seals submission and drains application work while receive roles keep
    // progressing.
    void drain_application ();
    void submit (std::function<void ()> work);
    void request_stop () noexcept;
    void drain ();
    bool drain_until (std::chrono::steady_clock::time_point deadline);
    bool wait_for_idle_until (std::chrono::steady_clock::time_point deadline);
    bool drained () const;
    std::size_t live_worker_count () const;
    std::size_t max_worker_count () const noexcept { return _max_worker_count; }
    std::chrono::milliseconds idle_timeout () const noexcept { return _idle_timeout; }
    std::size_t max_batch_parallelism () const noexcept { return _max_batch_parallelism; }
    const std::shared_ptr<shared_worker_budget_t> &shared_budget () const noexcept
    {
        return _shared_budget;
    }
    // Threads this executor still owns: running workers and returned workers
    // that the next worker start or drain joins.
    std::size_t owned_thread_count () const;
#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
    static const offload_executor_t *current_worker_executor () noexcept;
#endif

  private:
    friend struct offload_executor_test_access_t;

    bool wait_for_idle_locked_until (std::unique_lock<std::mutex> &lock,
                                     std::chrono::steady_clock::time_point deadline);

#ifdef ZLINK_FRAMEWORK_DEBUG_WAIT_GUARD
    static thread_local const offload_executor_t *_current_worker_executor;
#endif
    using work_t = std::variant<std::function<void ()>,
                                std::function<void (std::stop_token)>,
                                std::shared_ptr<role_t>>;
    struct work_item_t
    {
        work_t work;
        std::optional<std::stop_source> cancellation;
    };

    struct worker_t : std::enable_shared_from_this<worker_t>
    {
        std::thread thread;
        std::condition_variable ready;
        std::optional<work_item_t> assignment;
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
    std::shared_ptr<worker_t> assign_worker_locked (worker_t *current);
    void dispatch_pending ();
    void wake_workers ();
    std::shared_ptr<worker_t> try_handoff (worker_t &worker);
    void worker_loop (worker_t &worker);
    bool application_queue_empty_locked () const noexcept;
    void complete_work_locked ();
    void start_worker_locked (std::vector<std::shared_ptr<worker_t>> &retired_workers,
                              bool budget_claimed = false);
    void
    maybe_start_non_role_worker_locked (std::vector<std::shared_ptr<worker_t>> &retired_workers);
    void retire_current_worker_locked ();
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
};

// Runtimes share one process pool and retain it until their lanes have drained.
std::shared_ptr<offload_executor_t> infrastructure_executor ();

} // namespace zlink::framework::runtime
