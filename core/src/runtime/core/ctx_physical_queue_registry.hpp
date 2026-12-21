/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_CTX_PHYSICAL_QUEUE_REGISTRY_HPP_INCLUDED__
#define __ZLINK_CTX_PHYSICAL_QUEUE_REGISTRY_HPP_INCLUDED__

#include <atomic>
#include <map>
#include <memory>
#include <vector>

#include "core/auto_hwm_policy.hpp"
#include "core/options.hpp"
#include "utils/mutex.hpp"
#include "utils/stdint.hpp"

namespace zlink
{
class pipe_t;
class ctx_physical_queue_registry_t;
struct physical_queue_record_t;
typedef std::shared_ptr<physical_queue_record_t> physical_queue_handle_t;

uint64_t compute_physical_queue_lwm (uint64_t hwm_);
uint64_t apply_physical_queue_lwm_hint (uint64_t hwm_, uint64_t lwm_, uint64_t lwm_hint_);


struct decoder_frame_reservation_t
{
    decoder_frame_reservation_t ();
    void reset ();

    uint64_t queue_id;
    uint64_t generation;
    uint64_t frame_bytes;
    uint64_t payload_bytes;
    unsigned char msg_flags;
    bool multipart_started_empty;
    bool active;
};

struct decoder_frame_reservation_request_t
{
    decoder_frame_reservation_request_t ();

    uint64_t payload_bytes;
    unsigned char msg_flags;
    bool multipart_started_empty;
    bool qualify_multipart_from_queue_state;
};

struct physical_queue_registry_snapshot_t
{
    physical_queue_registry_snapshot_t ();

    uint64_t active_application_direction_count;
    uint64_t active_completion_direction_count;
    uint64_t application_current_accounted_bytes;
    uint64_t application_provisional_accounted_bytes;
    uint64_t application_peak_accounted_bytes;
    uint64_t completion_current_accounted_bytes;
    uint64_t completion_peak_accounted_bytes;
    uint64_t completion_pending_message_count;
    uint64_t monitor_applied_hwm_bytes;
    uint64_t monitor_current_accounted_bytes;
    uint64_t oversize_admission_count;
    uint64_t largest_oversize_message_bytes;
    uint64_t total_admission_attempts;
    uint64_t first_blocked_admission_attempts;
    uint32_t blocked_ratio_ppm;
    bool aggregate_overflow;
};

struct physical_queue_endpoint_policy_t
{
    physical_queue_endpoint_policy_t ();

    physical_queue_handle_t queue;
    auto_hwm_role_t role;
    bool writer;
    bool manual;
    bool planning_enabled;
    uint64_t hwm;
};

//  Owns the identity and lifecycle of physical ypipe directions. A record is
//  shared by the reader and writer pipe endpoints of exactly one direction;
//  endpoint objects never maintain independent copies of registry state.
class ctx_physical_queue_registry_t
{
  public:
    ctx_physical_queue_registry_t ();
    ~ctx_physical_queue_registry_t ();

    int create_pipepair_queues (
      uint64_t first_direction_hwm_,
      uint64_t second_direction_hwm_,
      physical_queue_class_t queue_class_,
      auto_hwm_role_t role_,
      bool planning_enabled_,
      const auto_hwm_context_plan_t &context_plan_,
      physical_queue_handle_t *first_direction_,
      physical_queue_handle_t *second_direction_);
    void classify_pipepair_queues (
      const physical_queue_handle_t &first_direction_,
      const physical_queue_handle_t &second_direction_,
      transport_lane_t lane_);
    // Application directions retain their byte ledger in the owning pipe.
    // The registry records both endpoints only so snapshots and replanning can
    // sample that ledger without putting registry work on the frame path.
    void bind_application_pipe_queue (const physical_queue_handle_t &direction_,
                                      pipe_t *writer_,
                                      pipe_t *reader_);
    void unbind_application_pipe_endpoint (
      const physical_queue_handle_t &direction_, pipe_t *pipe_, bool writer_);
    void account_provisional_frame (const physical_queue_handle_t &direction_,
                                    uint64_t frame_bytes_);
    void commit_message (const physical_queue_handle_t &direction_,
                         uint64_t provisional_frame_bytes_,
                         uint64_t final_frame_bytes_,
                         bool counted_message_,
                         bool oversize_admission_);
    void rollback_provisional (const physical_queue_handle_t &direction_,
                               uint64_t frame_bytes_);
    void release_committed_frame (const physical_queue_handle_t &direction_,
                                  uint64_t frame_bytes_,
                                  uint64_t counted_message_count_);
    int reserve_decoder_frame (
      const physical_queue_handle_t &direction_,
      const decoder_frame_reservation_request_t &request_,
      decoder_frame_reservation_t *reservation_storage_,
      decoder_frame_reservation_t **reservation_out_);
    int commit_decoder_frame (
      const physical_queue_handle_t &direction_,
      decoder_frame_reservation_t **reservation_,
      uint64_t provisional_frame_bytes_, uint64_t payload_bytes_,
      unsigned char msg_flags_, bool counted_message_,
      bool *oversize_admission_out_);
    void release_decoder_frame (decoder_frame_reservation_t **reservation_);
    void plan_application_queues (
      auto_hwm_context_plan_t *context_,
      const std::vector<physical_queue_endpoint_policy_t> &policies_);
    //  Attach-path fast path for plan_application_queues(). Extends the last
    //  recorded plan, which it reads from `context_`, with the directions of
    //  exactly one attaching pipe instead of replanning every direction in
    //  the context. It visits only the directions whose queue ID is above the
    //  pipe's. The whole extension is derived from that plan record; the
    //  registry keeps only which directions the record counts.
    //  Uses the full planner's budget and role boundaries. Existing directions
    //  keep their targets until the debounced full pass.
    //  Returns false when the plan cannot be extended; the caller then runs
    //  the full recalculation.
    bool extend_application_plan (auto_hwm_context_plan_t *context_,
                                  const physical_queue_endpoint_policy_t *policies_,
                                  size_t policy_count_);
    void record_endpoint_policy (
      const physical_queue_endpoint_policy_t &policy_);
    void record_admission_attempt (bool blocked_by_target_hwm_);
    void update_hwm_target (const physical_queue_handle_t &direction_,
                            uint64_t target_hwm_);
    void set_lwm_hint (const physical_queue_handle_t &direction_, uint64_t lwm_hint_);
    // Called only at a pipe-local credit publication boundary. This lets a
    // deferred application HWM observe the lazily sampled local ledger.
    void refresh_application_hwm_if_drained (
      const physical_queue_handle_t &direction_);
    static std::shared_ptr<const std::atomic<uint64_t>>
    planned_hwm_atomic (const physical_queue_handle_t &direction_);
    static std::shared_ptr<const std::atomic<uint64_t>>
    planned_lwm_atomic (const physical_queue_handle_t &direction_);
    uint64_t planned_hwm (const physical_queue_handle_t &direction_) const;
    uint64_t applied_hwm (const physical_queue_handle_t &direction_) const;
    uint64_t current_accounted_bytes (
      const physical_queue_handle_t &direction_) const;
    uint64_t generation (const physical_queue_handle_t &direction_) const;
    void advance_generation (const physical_queue_handle_t &direction_);
    void release_endpoint (physical_queue_handle_t *direction_);
    void snapshot (physical_queue_registry_snapshot_t *out_) const;
    void reset_metrics ();

  private:
    uint64_t allocate_queue_id_unlocked ();

    mutable recursive_mutex_t _sync;
    std::map<uint64_t, physical_queue_handle_t> _directions;
    uint64_t _next_queue_id;
    uint64_t _application_reserved_bytes;
    mutable std::atomic<uint64_t> _application_peak_accounted_bytes;
    mutable std::atomic<uint64_t> _completion_peak_accounted_bytes;
    std::atomic<uint64_t> _oversize_admission_count;
    std::atomic<uint64_t> _largest_oversize_message_bytes;
    std::atomic<uint64_t> _total_admission_attempts;
    std::atomic<uint64_t> _first_blocked_admission_attempts;
    std::atomic<bool> _aggregate_overflow;

    struct hwm_change_wake_t
    {
        pipe_t *writer;
        bool grew;
    };

    // Requires _sync already held.
    bool update_hwm_target_locked (const physical_queue_handle_t &direction_,
                                   uint64_t target_hwm_,
                                   bool *grew_out_);
    uint64_t current_accounted_bytes_locked (const physical_queue_handle_t &direction_) const;
    void collect_hwm_change_wake_locked (const physical_queue_handle_t &direction_,
                                         bool grew_,
                                         hwm_change_wake_t *wake_out_);
    static void dispatch_hwm_change_wake (const hwm_change_wake_t &wake_);
    void erase_direction_if_retired_and_drained_unlocked (
      const physical_queue_handle_t &direction_);
    // Requires _sync already held. Returns direction_.get () if it is still
    // the registry's own record for its queue_id, else NULL.
    physical_queue_record_t *find_locked (
      const physical_queue_handle_t &direction_) const;
    bool sample_application_pipe_queue (
      const physical_queue_handle_t &direction_, uint64_t *provisional_out_,
      uint64_t *committed_out_) const;

    ZLINK_NON_COPYABLE_NOR_MOVABLE (ctx_physical_queue_registry_t)
};
}

#endif
