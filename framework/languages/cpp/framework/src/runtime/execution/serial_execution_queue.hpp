/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"

#include <zlink/framework/contracts/dispatch/task.hpp>

#include <atomic>
#include <condition_variable>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace zlink::framework::runtime
{

namespace stateful
{
struct relocation_seal_binding_t;
}
struct serial_application_record_t;
class serial_handler_participant_t;
class serial_turn_handle_impl_t;
struct serial_prefix_work_t;
class serial_deferred_barrier_t;
struct serial_turn_chain_t;

enum class serial_work_lane_t
{
    application,
    lifecycle
};

enum class spot_lane_execution_t
{
    entry,
    spot_wide,
    per_actor
};

enum class spot_lane_lifecycle_t
{
    active,
    return_wait,
    relocation_sealed
};

struct spot_lane_policy_t
{
    spot_lane_execution_t execution = spot_lane_execution_t::entry;
    spot_lane_lifecycle_t lifecycle = spot_lane_lifecycle_t::active;
};

enum class session_lane_lifecycle_t
{
    open,
    connection_closed
};

struct session_lane_policy_t
{
    session_lane_lifecycle_t lifecycle = session_lane_lifecycle_t::open;
};

struct actor_delivery_lane_policy_t
{
};

class serial_lane_policy_t
{
  public:
    using value_t =
      std::variant<spot_lane_policy_t, session_lane_policy_t, actor_delivery_lane_policy_t>;

    static serial_lane_policy_t entry_spot ()
    {
        return serial_lane_policy_t (spot_lane_policy_t{spot_lane_execution_t::entry});
    }
    static serial_lane_policy_t spot_wide ()
    {
        return serial_lane_policy_t (spot_lane_policy_t{spot_lane_execution_t::spot_wide});
    }
    static serial_lane_policy_t per_actor_spot ()
    {
        return serial_lane_policy_t (spot_lane_policy_t{spot_lane_execution_t::per_actor});
    }
    static serial_lane_policy_t session ()
    {
        return serial_lane_policy_t (session_lane_policy_t{});
    }
    static serial_lane_policy_t actor_delivery ()
    {
        return serial_lane_policy_t (actor_delivery_lane_policy_t{});
    }

    bool allows_turn_yield () const noexcept
    {
        const auto *spot = std::get_if<spot_lane_policy_t> (&_value);
        return spot && spot->execution == spot_lane_execution_t::spot_wide;
    }

    bool owns_spot_gate () const noexcept
    {
        return std::holds_alternative<spot_lane_policy_t> (_value);
    }

    const value_t &value () const noexcept { return _value; }

  private:
    template <typename Policy> explicit serial_lane_policy_t (Policy policy) : _value (policy) {}

    value_t _value;
};

struct serial_execution_queue_options_t
{
    std::chrono::milliseconds owner_time_budget = dispatch_limits::owner_time_budget;
    std::size_t lifecycle_burst_limit = dispatch_limits::lifecycle_burst_limit;
};

// Application work that becomes an accepted record only when it leaves with a relocation.
class relocatable_work_t
{
  public:
    virtual ~relocatable_work_t () = default;
    // Prepare a record under the producer boundary without changing the original or calling out.
    virtual std::shared_ptr<serial_application_record_t> leave () const = 0;
    // End the original after the cut removes it and releases its producer boundary.
    virtual void finish_leave () {}
};

struct serial_work_options_t
{
    serial_work_lane_t lane = serial_work_lane_t::application;
    // Retained for diagnostics and ownership-transfer accounting only; bytes
    // never participate in Framework queue admission.
    std::size_t byte_cost = dispatch_limits::fixed_work_byte_cost;
    // A record claimed from the receiving owner mailbox keeps that claim until
    // the serial queue owns the record.
    std::function<void ()> transfer_owner_reservation;
    // A lifecycle item that waits outside a user callback returns its turn, so
    // runnable application work proceeds (handler turn and execution gate §7).
    // A relocation readiness boundary instead holds application jobs until it
    // completes (Spot model §5.1).
    bool holds_application_while_waiting = false;
    // application dispatcher가 소유한 원본 메시지를 그대로 보존한다.
    std::shared_ptr<const void> retained_message;
    std::shared_ptr<serial_application_record_t> application_record;
    std::function<void (result_t<void>)> completion;
    // Work that its owner keeps and submits again, such as the due fires of a timer. A queue
    // sealed for a relocation hands it back here and refuses it until the seal opens.
    std::function<void ()> withdraw;
    // Work that a relocation cut takes in this form. A sealed queue refuses it, and its owner
    // gives it to the relocation instead.
    std::shared_ptr<relocatable_work_t> relocatable;
};

using serial_submission_id_t = std::uint64_t;

enum class serial_cancel_submission_outcome_t
{
    queued_cancelled,
    active_cancel_requested,
    already_terminal
};

class serial_execution_queue_t : public std::enable_shared_from_this<serial_execution_queue_t>
{
  public:
    static constexpr std::size_t fixed_work_byte_cost = dispatch_limits::fixed_work_byte_cost;
    using error_handler_t = std::function<void (const std::string &, const std::exception_ptr &)>;
    using async_completion_t = std::function<void (std::function<void ()>)>;
    using async_work_t = std::function<void (async_completion_t)>;

    serial_execution_queue_t (
      offload_executor_t &executor,
      serial_execution_queue_options_t options = {},
      error_handler_t error_handler = {},
      serial_lane_policy_t policy = serial_lane_policy_t::actor_delivery ());
    /* Shares ownership of the executor so a retained queue never submits to an
     * executor the node already released. */
    serial_execution_queue_t (
      std::shared_ptr<offload_executor_t> executor,
      serial_execution_queue_options_t options = {},
      error_handler_t error_handler = {},
      serial_lane_policy_t policy = serial_lane_policy_t::actor_delivery ());
    ~serial_execution_queue_t ();

    serial_execution_queue_t (const serial_execution_queue_t &) = delete;
    serial_execution_queue_t &operator= (const serial_execution_queue_t &) = delete;

    task_t<bool>
    accept_application_ready (std::function<std::optional<serial_prefix_work_t> ()> take);
    task_t<void> dispatch_application_ready (std::function<task_t<void> ()> ready);
    void notify_control (std::string name, std::function<void ()> control);
    task_t<bool>
    adopt_application_prefix (std::function<std::vector<serial_prefix_work_t> ()> take);
    // Takes the accepted, unstarted application records. seal runs in the step that fixes
    // the producer boundary. A relocation cut (relocation flow §4.2) passes producer_cut,
    // which encloses that step in its own producer boundary (mailbox before this queue's
    // producer mutex) and returns false when it does not run it; published records not yet
    // imported are taken from their nodes too. binding seals this queue, or marks the cut of an
    // Actor that its Spot's seal already stops. While the queue, or an Actor queue on its gate,
    // holds unstarted application work that cannot leave with the relocation, the step takes
    // nothing, seals nothing and returns false.
    using producer_cut_t = std::function<bool (const std::function<bool ()> &)>;
    task_t<std::vector<std::shared_ptr<serial_application_record_t>>>
    take_application_suffix (std::function<void ()> seal = {},
                             producer_cut_t producer_cut = {},
                             std::shared_ptr<stateful::relocation_seal_binding_t> binding = {});
    // The native handoff and relocation cut share the actual execution owner.
    task_t<std::shared_ptr<stateful::relocation_seal_binding_t>>
    admit_native_application (std::function<void (bool)> publish);
    task_t<std::shared_ptr<stateful::relocation_seal_binding_t>> hold_relocation_restore ();
    // Only a relocation that keeps its owner here opens the seal.
    task_t<bool>
    release_relocation_seal (std::shared_ptr<stateful::relocation_seal_binding_t> binding);
    // Whether a relocation seal holds application starts of this queue.
    bool relocation_sealed () const noexcept;
    bool try_post (std::string name, std::function<void ()> work);
    bool try_post (std::string name, std::function<void ()> work, serial_work_options_t options);
    bool try_post_async (std::string name, async_work_t work);
    bool try_post_async (std::string name, async_work_t work, serial_work_options_t options);
    result_t<serial_submission_id_t>
    try_post_cancellable_async (std::string name,
                                async_work_t work,
                                std::function<void ()> cancel,
                                serial_work_options_t options = {});
    task_t<serial_cancel_submission_outcome_t>
    cancel_submission (serial_submission_id_t submission_id);
    bool post_async_wait (std::string name,
                          async_work_t work,
                          std::function<bool ()> stop_requested = {});
    bool post_async_wait (std::string name,
                          async_work_t work,
                          serial_work_options_t options,
                          std::function<bool ()> stop_requested = {});
    bool try_post_deferred (std::string name, std::function<void ()> work);
    bool try_post_deferred_task (std::string name, std::function<task_t<void> ()> work);
    result_t<std::shared_ptr<detail::deferred_barrier_t>> reserve_deferred_barrier_next (
      std::string name,
      std::function<void ()> cancel = {},
      std::function<void (detail::deferred_barrier_t::async_completion_t)> settle = {});
    result_t<std::shared_ptr<detail::deferred_barrier_t>> reserve_barrier_next (
      std::string name,
      bool holds_application_while_waiting = false,
      std::function<task_t<std::vector<std::shared_ptr<serial_execution_queue_t>>> ()>
        participants = {});
    result_t<std::shared_ptr<serial_handler_participant_t>> observe_handler_terminal ();
    result_t<void> retain_mailbox_until (task_t<void> terminal, std::function<void ()> cancel = {});
    // Continues an already accepted turn, including its shutdown completion.
    bool try_post_continuation (std::string name,
                                async_work_t work,
                                const std::shared_ptr<detail::serial_turn_t> &accepted_turn,
                                bool holds_application_while_waiting = false);
    void post (std::string name, std::function<void ()> work);
    void post (std::string name, std::function<void ()> work, serial_work_options_t options);
    void post_async (std::string name, async_work_t work);
    void post_async (std::string name, async_work_t work, serial_work_options_t options);
    void run (std::string name, std::function<void ()> work);
    void drain ();
    void close ();
    void cancel_waits () noexcept;
    enum class execution_status_t
    {
        allowed,
        stopped,
        ownership_lost
    };
    void cancel_pending (execution_status_t status = execution_status_t::stopped) noexcept;
    task_t<void> cancel_pending_async (execution_status_t status = execution_status_t::stopped);

    std::size_t pending_count () const;
    std::size_t pending_count (serial_work_lane_t lane) const;
    std::size_t pending_bytes () const;
    bool closed () const;
    /* Spot address messaging §7 step 3 under this queue's mutex: the first
     * retained message waiting behind a Close, or none, in which case the
     * queue closes in the same decision and refuses later work. */
    task_t<std::shared_ptr<const void>> first_pending_message_or_close ();
    task_t<std::vector<std::shared_ptr<const void>>> pending_messages () const;
    bool is_current_lifecycle_turn () const noexcept;
    bool allows_yield () const noexcept { return _lane_policy.allows_turn_yield (); }
    using application_start_policy_t = std::function<bool (const std::shared_ptr<const void> &)>;
    void set_application_start_policy (application_start_policy_t policy);
    // Installs the Location owner's nonblocking, nonthrowing execution decision.
    // Readiness and accepted-turn completion remain owned by the existing gate.
    void set_execution_policy (std::function<bool ()> policy);
    using execution_admission_t =
      std::function<execution_status_t (const serial_execution_queue_t &)>;
    void set_execution_policy (execution_admission_t policy);
    using execution_operation_t =
      std::pair<execution_status_t, std::chrono::steady_clock::time_point>;
    void set_execution_operation (task_t<execution_operation_t> operation);
    void execution_operation_changed ();
    std::optional<task_t<execution_operation_t>> pending_execution_operation () const;
    using ready_confirmation_t = std::function<void (std::chrono::steady_clock::time_point)>;
    ready_confirmation_t ready_confirmation () const;
    void confirm_execution_ready (std::chrono::steady_clock::time_point at);
    void invalidate_execution_ready ();
    std::optional<std::chrono::steady_clock::time_point> execution_ready_at () const;
    // Keeps the last confirmed Ready time while a verification is in flight.
    std::optional<std::chrono::steady_clock::time_point> confirmed_execution_ready_at () const;
    execution_status_t execution_status () const;
    bool fence_execution ();
    bool execution_allowed () const;
    bool execution_paused () const;
    // Installs the SpotWide owner before an Actor mailbox accepts work.
    void attach_spot_gate (std::shared_ptr<serial_execution_queue_t> gate);

  private:
    friend class serial_turn_handle_impl_t;
    friend struct serial_execution_queue_test_access_t;

    struct new_handler_t
    {
        std::shared_ptr<serial_turn_chain_t> handler;
        std::function<void ()> withdraw;
        std::shared_ptr<relocatable_work_t> relocatable;
    };
    struct handler_resume_t
    {
        std::shared_ptr<serial_turn_handle_impl_t> handler;
        std::optional<framework_error_kind_t> failure;
    };
    struct borrowed_callback_t
    {
        std::shared_ptr<serial_turn_chain_t> fifo;
        std::shared_ptr<serial_turn_chain_t> handler;
    };
    struct barrier_origin_t
    {
        std::shared_ptr<serial_deferred_barrier_t> barrier;
        std::shared_ptr<serial_turn_chain_t> handler;
    };
    struct readiness_barrier_origin_t
    {
        std::shared_ptr<serial_turn_chain_t> handler;
    };
    using item_origin_t = std::variant<new_handler_t,
                                       handler_resume_t,
                                       borrowed_callback_t,
                                       barrier_origin_t,
                                       readiness_barrier_origin_t>;

    struct work_item_t
    {
        std::string name;
        async_work_t work;
        serial_work_lane_t lane = serial_work_lane_t::application;
        bool cancel_requested = false;
        std::size_t byte_cost = fixed_work_byte_cost;
        serial_submission_id_t submission_id = 0;
        std::function<void ()> cancel;
        std::shared_ptr<serial_turn_handle_impl_t> turn;
        std::optional<std::function<void ()>> suspended_completion;
        std::shared_ptr<const void> retained_message;
        std::shared_ptr<serial_application_record_t> application_record;
        std::shared_ptr<serial_execution_queue_t> actor_mailbox;
        std::function<void (result_t<void>)> completion;
    };

    struct publication_node_t
    {
        std::atomic<publication_node_t *> next{nullptr};
        std::optional<work_item_t> item;
        std::function<void ()> control;
    };

    struct lane_state_t
    {
        std::deque<work_item_t> queue;
        std::atomic<std::size_t> messages{0};
        std::atomic<std::size_t> bytes{0};
    };

    void bind_completion (work_item_t &item, std::function<void (result_t<void>)> completion);
    void retire_work_locked (lane_state_t &lane, std::size_t messages, std::size_t bytes);

    struct active_turn_t
    {
        serial_submission_id_t submission_id = 0;
        std::shared_ptr<serial_turn_handle_impl_t> turn;
        std::function<void ()> cancel;
        async_work_t ready_continuation;
        bool cancel_requested = false;
    };
    active_turn_t *current_turn_locked () noexcept;
    bool schedule_drain_locked (const std::function<void ()> &on_wake_rejected);
    bool publish_locked (std::unique_ptr<publication_node_t> node,
                         std::function<void ()> *continuation,
                         work_item_t *rejected,
                         const std::function<void ()> &on_wake_rejected,
                         std::unique_lock<std::mutex> gate_producer = {});
    void import_publications ();
    void import_publications_until (publication_node_t *cut);
    void run_shared_gate ();
    void release_shared_gate ();
    bool submit_control (std::function<void ()> control,
                         std::function<void ()> *continuation,
                         const std::function<void ()> &on_wake_rejected,
                         std::unique_lock<std::mutex> gate_producer = {});
    template <typename T, typename TControl> task_t<T> control_async (TControl control)
    {
        auto completion = std::make_shared<task_completion_source_t<T>> ();
        auto task = completion->task ();
        if (!submit_control (
              [retained = weak_from_this ().lock (), completion,
               control = std::move (control)] () mutable {
                  try {
                      if constexpr (std::is_same_v<std::invoke_result_t<TControl &>, task_t<T>>) {
                          auto work = control ();
                          detail::observe_task_terminal (work,
                                                         [completion] (const result_t<T> &result) {
                                                             completion->complete (result);
                                                         });
                      } else if constexpr (std::is_void_v<T>) {
                          control ();
                          completion->complete (result_t<void>::success ());
                      } else {
                          completion->complete (result_t<T>::success (control ()));
                      }
                  }
                  catch (const framework_exception_t &error) {
                      completion->complete (detail::result_access_t::failure<T> (error));
                  }
                  catch (const std::exception &error) {
                      completion->complete (result_t<T>::failure (
                        framework_error_kind_t::internal_failure, error.what ()));
                  }
              },
              nullptr, {}))
            completion->complete (result_t<T>::failure (framework_error_kind_t::shutting_down,
                                                        "shared Spot gate executor is stopping"));
        return task;
    }
    serial_cancel_submission_outcome_t
    cancel_submission_owned (serial_submission_id_t submission_id) noexcept;
    std::shared_ptr<const void> first_pending_message_or_close_owned ();
    std::vector<std::shared_ptr<const void>> pending_messages_owned () const;
    void cancel_waits_owned () noexcept;
    void cancel_pending_owned () noexcept;
    void hold_lifecycle_owned (std::shared_ptr<serial_turn_chain_t> chain);
    void release_lifecycle_hold_owned (const serial_turn_chain_t *chain);
    void schedule_after_settle_owned ();
    bool resume_suspended_owned (const std::shared_ptr<serial_turn_handle_impl_t> &turn,
                                 std::function<void ()> work);
    bool prepare_application_head_owned ();
    // Whether this queue or an Actor queue on its gate holds unstarted application work that
    // cannot leave with a relocation. The execution owner asks it under _mutex.
    bool holds_bound_application_locked () const;
    // The Actor queues whose application work runs through this gate.
    std::vector<std::shared_ptr<serial_execution_queue_t>> gate_actors_locked () const;
    std::pair<runtime::handler_entry_t, std::function<void ()>>
    accept_application_locked (work_item_t &item, bool tail_blocks) noexcept;
    bool application_tail_blocks () const noexcept;
    void refresh_application_tail () noexcept;
    template <typename Mutation>
    void mutate_fifo_locked (lane_state_t &lane,
                             Mutation &&mutation,
                             const work_item_t *removed = nullptr,
                             const work_item_t *appended = nullptr);
    void connect_actor_head (const std::shared_ptr<serial_execution_queue_t> &actor);
    void disconnect_actor_head (const std::shared_ptr<serial_execution_queue_t> &actor);
    void execute_actor_head (work_item_t spot_item);
    bool owns_shared_gate () const noexcept;
    serial_execution_queue_t *shared_spot_gate () const noexcept;
    void close (execution_status_t status);
    void close_locked (execution_status_t status = execution_status_t::stopped);
    void install_execution_policy_locked (execution_admission_t policy);
    void drain_loop ();
    void execute_item (work_item_t item);
    void complete_one (std::string name,
                       std::function<void ()> completion,
                       bool allow_inline_claim = true,
                       std::unique_lock<std::mutex> claim = {});
    void complete_turn (std::string name,
                        std::function<void ()> completion,
                        const std::shared_ptr<serial_turn_handle_impl_t> &turn,
                        bool allow_inline_claim);
    void suspend_lifecycle (work_item_t item);
    task_t<bool> try_resume_suspended (const std::shared_ptr<serial_turn_handle_impl_t> &turn,
                                       std::function<void ()> work);
    lane_state_t &lane_locked (serial_work_lane_t lane) noexcept;
    const lane_state_t &lane_locked (serial_work_lane_t lane) const noexcept;
    // Shared Actor admission settles callbacks after releasing producer.
    bool enqueue_locked (std::unique_lock<std::mutex> &producer,
                         std::string name,
                         async_work_t work,
                         serial_work_options_t options,
                         serial_submission_id_t submission_id = 0,
                         std::function<void ()> cancel = {},
                         item_origin_t origin = {},
                         std::function<void ()> resume = {});
    result_t<serial_submission_id_t> try_post_cancellable_async (std::string name,
                                                                 async_work_t work,
                                                                 std::function<void ()> cancel,
                                                                 serial_work_options_t options,
                                                                 item_origin_t origin);
    /* A lifecycle operation that released its turn (Yield) keeps the lifecycle
     * lane until its terminal (§7): only its own continuation runs there. */
    void hold_lifecycle (std::shared_ptr<serial_turn_chain_t> chain);
    void release_lifecycle_hold (std::shared_ptr<serial_turn_chain_t> chain);
    void schedule_after_settle ();
    std::shared_ptr<serial_turn_handle_impl_t>
    create_turn (const std::string &name,
                 serial_work_lane_t lane,
                 item_origin_t origin,
                 bool holds_application_while_waiting = false);
    void post_resume (std::string name,
                      std::function<void ()> continuation,
                      const std::shared_ptr<serial_turn_handle_impl_t> &handler,
                      bool holds_application_while_waiting);
    void activate_turn_locked (work_item_t &item) noexcept;
    std::deque<work_item_t>::iterator next_lifecycle_locked () noexcept;
    bool has_queued_locked () const noexcept;
    bool has_ready_locked () noexcept;
    struct application_selection_t
    {
        std::deque<work_item_t>::iterator next;
        bool ready;
    };
    application_selection_t next_application_locked () noexcept;
    // Asks once what may start and takes that item, or none. Execution, readiness and another
    // queue's seal can change between two questions.
    std::optional<work_item_t>
    take_next_locked (std::optional<serial_work_lane_t> forced_lane = {});
    serial_work_lane_t select_next_lane_locked (bool application_ready) noexcept;
    template <typename Callback>
    void settle_application_owned (const std::string &name,
                                   std::exception_ptr &primary,
                                   Callback callback) noexcept;
    void report_deferred_error (const std::string &name,
                                const std::exception_ptr &error) const noexcept;

    offload_executor_t &_executor;
    std::shared_ptr<offload_executor_t> _executor_owner;
    const serial_execution_queue_options_t _options;
    const serial_lane_policy_t _lane_policy;
    error_handler_t _error_handler;
    application_start_policy_t _application_start_policy;
    struct execution_policy_t : std::enable_shared_from_this<execution_policy_t>
    {
        explicit execution_policy_t (execution_admission_t admit) : admit (std::move (admit)) {}
        const execution_admission_t admit;
        std::shared_ptr<task_t<execution_operation_t>> operation;
        execution_status_t status (const serial_execution_queue_t &queue) const
        {
            const auto base = admit (queue);
            if (base != execution_status_t::allowed)
                return base;
            const auto at = ready_at.load (std::memory_order_acquire);
            if (at == verifying || at == failed)
                return execution_status_t::stopped;
            return at == lost ? execution_status_t::ownership_lost : base;
        }
        static constexpr auto unready =
          std::chrono::steady_clock::time_point::min ().time_since_epoch ().count ();
        static constexpr auto verifying = unready + 1;
        static constexpr auto failed = unready + 2;
        static constexpr auto lost = unready + 3;
        // Only lifecycle writers serialize here; turn selection reads ready_at directly.
        std::mutex ready_mutex;
        std::shared_ptr<const unsigned char> incarnation =
          std::make_shared<const unsigned char> (0);
        std::atomic<std::chrono::steady_clock::rep> ready_at{
          std::chrono::steady_clock::time_point::min ().time_since_epoch ().count ()};
        std::atomic<std::chrono::steady_clock::rep> confirmed_ready_at{unready};
    };
    // Published entries remain valid until queue destruction, including during replacement.
    // Ready callbacks independently retain the entry they were issued for.
    std::vector<std::shared_ptr<execution_policy_t>> _execution_policies;
    std::atomic<execution_policy_t *> _execution_policy{nullptr};
    mutable std::mutex _mutex;
    std::condition_variable _empty;
    lane_state_t _application;
    lane_state_t _lifecycle;
    // The producer mutex guards only publication (tail, cursor hand-off, close).
    // Pending membership and these indexes belong to the execution gate in every
    // gated mode; a standalone queue still shares them with its producers.
    // Derived FIFO membership indexes; mutable barrier phases are read by
    // the readiness decision and never copied here.
    // The one decision a producer takes from the tail: (generation << 1) | whether the
    // last accepted application record is durable or waiting, so its successors take over.
    // Producers store it at acceptance; the gate owner lowers it by compare-exchange
    // and raises it only inside the producer boundary.
    std::atomic<std::uint64_t> _application_tail{0};
    // The execution owner writes it under _mutex and reads it. A producer of this queue reads it
    // under _mutex, and any other thread through relocation_sealed.
    std::shared_ptr<stateful::relocation_seal_binding_t> _relocation_seal;
    std::size_t _application_barriers = 0;
    // P changes tail; the shared-gate consumer changes cursor. The cursor
    // node is retained while the producer tail can still point to it.
    publication_node_t *_publication_tail = nullptr;
    publication_node_t *_publication_cursor = nullptr;
    std::shared_ptr<serial_execution_queue_t> _spot_gate;
    // Reverse of attach_spot_gate; lifecycle notifications only, never turn selection.
    std::vector<std::weak_ptr<serial_execution_queue_t>> _execution_children;
    enum class gate_state_t : unsigned char
    {
        idle,
        scheduled,
        running
    };
    // idle -> scheduled is the single uncontended successful gate CAS.
    std::atomic<gate_state_t> _gate_state{gate_state_t::idle};
    std::shared_ptr<serial_turn_chain_t> _lifecycle_hold;
    std::vector<active_turn_t> _handler_turns;
    std::optional<work_item_t> _suspended_lifecycle;
    std::optional<serial_work_lane_t> _active_lane;
    std::size_t _active_bytes = 0;
    std::optional<std::chrono::steady_clock::time_point> _claim_started_at;
    std::size_t _lifecycle_streak = 0;
    bool _lifecycle_debt = false;
    std::atomic<execution_status_t> _closed{execution_status_t::allowed};
    bool _drain_scheduled = false;
    bool _draining = false;
    std::size_t _active = 0;
    serial_submission_id_t _next_submission_id = 1;
};

struct serial_prefix_work_t
{
    std::string name;
    serial_execution_queue_t::async_work_t work;
    serial_work_options_t options;
    std::function<void ()> cancel;
};

} // namespace zlink::framework::runtime
