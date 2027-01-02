/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_PIPE_HPP_INCLUDED__
#define __ZLINK_PIPE_HPP_INCLUDED__

#include <atomic>
#include <memory>

#include "core/auto_hwm_policy.hpp"
#include "core/ctx_physical_queue_registry.hpp"
#include "core/ypipe_base.hpp"
#include "core/object.hpp"
#include "utils/stdint.hpp"
#include "utils/array.hpp"
#include "utils/blob.hpp"
#include "core/options.hpp"
#include "core/endpoint.hpp"
#include "core/msg.hpp"
#include "core/pipe_stream_packet_state.hpp"
#include "utils/mutex.hpp"
#include "utils/macros.hpp"

namespace zlink
{
class pipe_t;
enum pipe_write_observer_phase_t
{
    pipe_write_observer_prepare,
    pipe_write_observer_commit,
    pipe_write_observer_finish,
    pipe_write_observer_defer_command,
    pipe_write_observer_has_deferred_command,
    pipe_write_observer_dispatch_deferred_command
};
// A true defer-command result transfers the prepared command's destination
// lifetime reference to the observer; dispatch transfers it to the mailbox.
typedef bool (*pipe_write_observer_fn) (pipe_t *pipe_,
                                        void *userdata_,
                                        pipe_write_observer_phase_t phase_,
                                        command_t *command_);
#ifdef ZLINK_BUILD_TESTS
enum pipe_decoder_credit_test_point_t
{
    pipe_decoder_before_waiter,
    pipe_decoder_after_waiter,
    pipe_decoder_read_ledger_published,
    pipe_decoder_before_activate_write
};
typedef void (*pipe_decoder_credit_test_hook_fn) (
  pipe_t *, pipe_decoder_credit_test_point_t, void *);
void test_set_pipe_decoder_credit_hook (pipe_decoder_credit_test_hook_fn hook_,
                                        void *userdata_);

typedef void (*pipe_write_commit_test_hook_fn) (pipe_t *pipe_, bool more_,
                                                void *userdata_);
void test_set_pipe_write_commit_hook (pipe_write_commit_test_hook_fn hook_,
                                      void *userdata_);
typedef void (*pipe_credit_wait_test_hook_fn) (void *userdata_);
void test_set_pipe_credit_wait_hook (pipe_credit_wait_test_hook_fn hook_,
                                     void *userdata_);
//  Runs on the writer after its record was refused and before the reader can
//  observe the credit wait.
void test_set_pipe_before_credit_wait_hook (pipe_credit_wait_test_hook_fn hook_,
                                            void *userdata_);
typedef void (*pipe_routing_id_read_test_hook_fn) (pipe_t *pipe_,
                                                   bool before_account_,
                                                   void *userdata_);
void test_set_pipe_routing_id_read_hook (
  pipe_routing_id_read_test_hook_fn hook_, void *userdata_);
#endif

//  Sentinel for the deferred absolute peer-weight slot. It lives here so the
//  hot slot-presence predicate can be evaluated inline at its call sites.
const uint32_t pending_peer_weight_unset = UINT32_MAX;

// Admission policy is call input, never a second pipe-owned record state.
// Complete-record writers retain every part until the scoped attempt finishes.
enum pipe_write_mode_t
{
    pipe_write_unchecked,
    pipe_write_final,
    pipe_write_incremental,
    pipe_write_complete_record
};

enum pipe_message_admission_t : int
{
    pipe_message_admission_ready = 0,
    pipe_message_admission_hwm_full,
    pipe_message_admission_request_full,
    pipe_message_admission_transport_wait,
    pipe_message_admission_too_large,
    pipe_message_admission_inactive,
    pipe_message_admission_invalid
};

//  Normalized kind of the first queued application frame. This deliberately
//  separates an empty queue from malformed request/reply metadata so callers
//  can route public receive and socket-local completion work without removing
//  the frame that owns the decision.
enum pipe_normalized_head_kind_t
{
    pipe_head_empty = 0,
    pipe_head_data,
    pipe_head_request,
    pipe_head_reply,
    pipe_head_error_reply,
    pipe_head_control,
    pipe_head_invalid
};

//  Reports whether applying a remote receive-flow state actually changed the
//  pipe's own paused/running record. A stale or duplicate frame that
//  apply_remote_flow_state() already rejected reports no_transition, so the
//  observation layer never sees an event for a frame that changed nothing.
enum flow_state_transition_t
{
    flow_state_no_transition = 0,
    flow_state_transition_paused,
    flow_state_transition_resumed
};

class stream_unreliable_outbox_t;

struct transport_lifetime_t
{
    transport_lifetime_t (uint64_t connection_id_,
                          uint64_t route_incarnation_id_) :
        connection_id (connection_id_),
        route_incarnation_id (route_incarnation_id_),
        stream_routing_id (0),
        stream_route_closed (false),
        stream_connect_event_emitted (false)
    {
    }
    ~transport_lifetime_t ();
    // Published once at INPROC bind. Both pipe halves keep the outbox alive
    // through the connection lifetime, even during concurrent route teardown.
    std::atomic<stream_unreliable_outbox_t *> inproc_stream_outbox{NULL};
    std::atomic<uint64_t> connection_id;
    const uint64_t route_incarnation_id;
    std::atomic<uint32_t> stream_routing_id;
    std::atomic<bool> stream_route_closed;
    std::atomic<bool> stream_connect_event_emitted;
    // Rare physical-transport generation changes and STREAM parser/callback
    // publication share this gate. Hot connection-id reads remain atomic.
    // One transport_lifetime_t is created by pipepair() and shared by both
    // pipes of the pair, so this is a single lock for the pair, not a per-pipe
    // one. It is a plain (non-recursive) mutex: nothing reached under it may
    // take it again -- in particular apply_peer_weight() overrides and every
    // sink callback invoked from a critical section that holds it.
    mutex_t transport_sync;
    pipe_stream_packet_state_t stream_packet_state;
};

//  Create a pipepair for bi-directional transfer of messages.
//  First HWM is for messages passed from first pipe to the second pipe.
//  Second HWM is for messages passed from second pipe to the first pipe.
//  Delay specifies how the pipe behaves when the peer terminates. If true
//  pipe receives all the pending messages before terminating, otherwise it
//  terminates straight away.
//  If conflate is true, only the most recently arrived message could be
//  read (older messages are discarded)
//  If session_pipe is true the ypipes use the smaller
//  session_pipe_granularity chunk (per-connection pipes); otherwise the
//  default message_pipe_granularity is used.
//  Everything about the pair beyond the two ypipes themselves. Defaults
//  describe an application-lane inproc pair; each field is named at the call
//  site so the caller never has to remember a positional boolean.
struct pipepair_options_t
{
    //  True for per-connection (session<->socket) pipes.
    bool session_pipe = false;
    transport_lane_t lane = transport_lane_application;
    auto_hwm_role_t role = auto_hwm_role_none;
    bool planning_enabled = false;
    physical_queue_class_t queue_class = physical_queue_class_application;
    //  Index (0/1) of the pipe owned by the session, or -1 when none.
    //  Only meaningful together with session_pipe.
    int session_owner_index = -1;
};

int pipepair (zlink::object_t *parents_[2],
              zlink::pipe_t *pipes_[2],
              const uint64_t hwms_[2],
              const bool conflate_[2],
              const pipepair_options_t &options_ = pipepair_options_t ());

//  Peer properties exchanged when establishing an inproc connection.
struct inproc_peer_t
{
    inproc_peer_t (const object_t *socket_, const options_t &options_);

    uintptr_t instance;
    int socket_type;
    bool receives_routing_id;
    //  Inbound limit of this socket; 0 means no limit.
    uint64_t max_message_bytes;
    unsigned char routing_id_size;
    unsigned char routing_id[256];
};

struct i_pipe_events
{
    virtual ~i_pipe_events () ZLINK_DEFAULT;

    virtual void read_activated (zlink::pipe_t *pipe_) = 0;
    virtual void write_activated (zlink::pipe_t *pipe_) = 0;
    virtual void request_correlation_released (zlink::pipe_t *pipe_)
    {
        LIBZLINK_UNUSED (pipe_);
    }
    virtual void hiccuped (zlink::pipe_t *pipe_) = 0;
    // Resolve queued replies while the terminating pair still owns its capability.
    virtual void pipe_peer_terminating (zlink::pipe_t *pipe_)
    {
        LIBZLINK_UNUSED (pipe_);
    }
    virtual bool has_prefetched_record (const pipe_t *) const { return false; }
    virtual void pipe_peer_draining (zlink::pipe_t *pipe_, bool) { LIBZLINK_UNUSED (pipe_); }
    virtual void pipe_peer_terminated (zlink::pipe_t *pipe_, bool drain_complete_) = 0;
    virtual void pipe_terminated (zlink::pipe_t *pipe_) = 0;

    //  Reports a real PAUSED/RUNNING transition applied to this pipe's remote
    //  receive-flow record (never a stale or duplicate frame, and never a
    //  repeat of the current state). Called synchronously on this pipe's own
    //  thread right after the mutation, from pipe_t::process_flow_state().
    //  Only socket_base_t overrides this; every other sink keeps the default
    //  no-op because only socket-owned application pipes carry flow state.
    virtual void flow_state_applied (zlink::pipe_t *pipe_, bool paused_,
                                     uint64_t epoch_, bool actual_writable_)
    {
        LIBZLINK_UNUSED (pipe_);
        LIBZLINK_UNUSED (paused_);
        LIBZLINK_UNUSED (epoch_);
        LIBZLINK_UNUSED (actual_writable_);
    }

    //  Delivers a FLOWSTATE owner command that arrived on an inproc count-2
    //  Completion pipe. Socket sinks validate that exact source against the
    //  ready pair, then forward the state to the pair's Application pipe;
    //  other pipe owners ignore it.
    virtual void flow_state_received (zlink::pipe_t *source_pipe_,
                                      unsigned char state_, uint64_t epoch_)
    {
        LIBZLINK_UNUSED (source_pipe_);
        LIBZLINK_UNUSED (state_);
        LIBZLINK_UNUSED (epoch_);
    }

    //  Delivers one peer-weight control command on the destination pipe's
    //  owner thread. Socket sinks validate pair identity before mutating their
    //  scheduler; other pipe owners ignore this control.
    virtual void peer_weight_received (zlink::pipe_t *pipe_, uint32_t weight_)
    {
        LIBZLINK_UNUSED (pipe_);
        LIBZLINK_UNUSED (weight_);
    }
};

//  Note that pipe can be stored in three different arrays.
//  The array of inbound pipes (1), the array of outbound pipes (2) and
//  the generic array of pipes to be deallocated (3).

class pipe_t;

// Identifies a blocking NONE submit so a pipe tracks only its own credit wait
// and preserves waits owned by DONTWAIT refusals or other waiting submits.
struct pipe_record_credit_wait_owner_t
{
    pipe_record_credit_wait_owner_t (uint64_t record_bytes_ = 0) :
        owner_id (0), record_bytes (record_bytes_), registered (false)
    {
    }

    uint64_t owner_id;
    uint64_t record_bytes;
    bool registered;
};

// Activates a blocking NONE submit's ownership on the current thread while it
// performs a physical write attempt. Nested calls restore the previous scope.
class pipe_record_credit_wait_scope_t
{
  public:
    explicit pipe_record_credit_wait_scope_t (
      pipe_record_credit_wait_owner_t *owner_);
    ~pipe_record_credit_wait_scope_t ();

    static pipe_record_credit_wait_owner_t *current ();

  private:
    pipe_record_credit_wait_scope_t (const pipe_record_credit_wait_scope_t &);
    pipe_record_credit_wait_scope_t &operator= (
      const pipe_record_credit_wait_scope_t &);

    pipe_record_credit_wait_owner_t *_prev;
};

class pipe_t ZLINK_FINAL : public object_t,
                           public array_item_t<1>,
                           public array_item_t<2>,
                           public array_item_t<3>
{
    template <typename T> friend void release_heap_owned (T *);
#ifdef ZLINK_BUILD_TESTS
    friend class session_termination_test_access_t;
#endif

    //  This allows pipepair to create pipe objects.
    friend int pipepair (zlink::object_t *parents_[2],
                         zlink::pipe_t *pipes_[2],
                         const uint64_t hwms_[2],
                         const bool conflate_[2],
                         const pipepair_options_t &options_);

  public:
    typedef pipe_stream_packet_state_t stream_packet_state_t;

    //  Specifies the object to send events to.
    void set_event_sink (i_pipe_events *sink_);
    i_pipe_events *published_event_sink () const;

    //  Pipe endpoint can store an routing ID to be used by its clients.
    void set_server_socket_routing_id (uint32_t server_socket_routing_id_);
    uint32_t get_server_socket_routing_id () const;

    //  Pipe endpoint can store an opaque ID to be used by its clients.
    void set_router_socket_routing_id (const blob_t &router_socket_routing_id_);
    //  Copies the routing ID while holding the cold publication lock. Use this
    //  from foreign threads, peer-pipe lookups, and cross-lock/cold paths.
    void snapshot_routing_id (blob_t *routing_id_) const;
    //  Lock-free view allowed ONLY on this pipe's owning socket serialized hot
    //  path (or while holding the owner's route-lifecycle lock); all other
    //  callers must use snapshot_routing_id().
    const blob_t &get_routing_id () const;
    // ROUTER publishes the application-facing source RID once per physical
    // pipe. Current-route publication follows it with an exact-route fence;
    // odd tokens identify a current binding and even tokens are unpublished.
    void publish_router_route_source (
      const blob_t &router_route_source_routing_id_);
    void invalidate_router_route_binding ();
    void publish_router_route_binding (uint64_t generation_);
    bool try_copy_router_route_binding (
      unsigned char *routing_id_out_, size_t routing_id_capacity_,
      size_t *routing_id_size_out_, uint64_t *token_out_) const;
    uint64_t router_route_binding_token () const;
    pipe_t *get_peer () const;
    //  Returns a lifetime-pinned peer snapshot for control/monitor paths. The
    //  caller must release_lifetime_ref() after its last dereference.
    pipe_t *retain_peer_snapshot () const;
    bool is_session_pipe () const;
    bool is_session_io_writer () const;
    void set_peer_routing_id (const unsigned char *data_, size_t size_);
    void set_peer_socket_type (int socket_type_);
    void set_inproc_socket_types (pipe_t *connector_, int connector_type_,
                                 int binder_type_);
    //  Applies the peer's properties to this half of an inproc connection.
    void set_inproc_peer (const inproc_peer_t &peer_, int local_socket_type_,
                          unsigned char lane_count_);
    int get_peer_socket_type () const;
    void set_transport_peer_identity (const unsigned char *data_, size_t size_);
    const blob_t &get_transport_peer_identity () const;
    uint64_t get_msgs_written () const;
    uint64_t get_msgs_read () const;
    uint64_t get_bytes_written () const;
    uint64_t get_bytes_read () const;
    void get_pending_snapshot (uint64_t *snd_msgs_,
                               uint64_t *rcv_msgs_,
                               uint64_t *snd_bytes_,
                               uint64_t *rcv_bytes_) const;
    bool peer_weight (uint32_t *weight_out_) const;
    bool initial_peer_weight (uint32_t *weight_out_) const;
    bool local_advertised_peer_weight (uint32_t *weight_out_) const;
    uint64_t get_snd_pending_msgs () const;
    uint64_t get_rcv_pending_msgs_approx () const;
    uint64_t get_snd_pending_bytes () const;
    uint64_t get_rcv_pending_bytes_approx () const;
    uint64_t get_snd_queue_accounted_bytes () const;
    uint64_t get_rcv_queue_accounted_bytes () const;
    const std::shared_ptr<physical_queue_record_t> &in_physical_queue () const;
    const std::shared_ptr<physical_queue_record_t> &out_physical_queue () const;
    uint64_t planned_out_hwm () const;
    uint64_t applied_out_hwm () const;
    // Request correlation remains live after the application queue releases
    // its byte credit. Keep that second lifetime bounded per physical route so
    // a fast request lane cannot indefinitely outrun its completion lane.
    bool try_reserve_request_correlation (
      uint64_t accounted_bytes_, uint64_t *release_epoch_out_ = NULL);
    uint64_t request_correlation_release_epoch () const;
    // Free correlation count and work on this route for waking refused
    // requests. Re-arms the release edge, so the next reservation return
    // publishes again for the tokens this room leaves asleep.
    void take_request_correlation_room (uint64_t *count_room_,
                                        uint64_t *work_room_,
                                        bool *empty_out_);
    void release_request_correlation (uint64_t accounted_bytes_);
    static uint64_t frame_accounted_bytes (const msg_t *msg_);
    uint64_t planned_in_hwm () const;
    uint64_t applied_in_hwm () const;
    uint64_t get_oversize_message_admission_count () const;
    uint64_t get_oversize_message_admission_max_bytes () const;
    void reset_oversize_message_admission_metrics ();
    void refresh_write_credit (uint64_t peer_msgs_read_, uint64_t peer_bytes_read_);
    bool mark_stream_connect_event_emitted ();
    bool mark_connection_ready_event_emitted ();
    stream_packet_state_t &stream_packet_state ();
    mutex_t &transport_sync ();
    void close_stream_route ();
    bool stream_route_closed () const;

    //  Returns true if there is at least one message to read in the pipe.
    bool check_read ();

    //  Classifies the first queued frame without consuming it. Untyped frames
    //  are DATA. Typed frames require a recognized request/reply kind and a
    //  nonzero request sequence; malformed metadata is INVALID.
    pipe_normalized_head_kind_t probe_normalized_head_kind ();

    //  Reads a message to the underlying pipe.
    bool read (msg_t *msg_);
    // Route retirement transfers even private control frames to its cold
    // cleanup batch, so their close and delimiter processing run after the
    // route lock is released.
    bool read_for_route_discard (msg_t *msg_);
    void complete_route_discard_delimiter ();
    typedef int (read_admission_fn) (pipe_t *pipe_, const msg_t &msg_,
                                     void *userdata_);
    enum
    {
        read_admission_reject_consume = -2
    };
    //  Returns true when the frame starts a record that must acquire receive
    //  admission before it leaves the queue. Raw terminal and private
    //  bookkeeping frames remain on the ordinary dequeue path.
    static bool requires_record_admission (const msg_t &msg_);
    //  Evaluates whole-record admission before removing metadata-bearing or
    //  multipart frames. A capacity rejection leaves the first frame queued.
    bool read_with_record_admission (
      msg_t *msg_, read_admission_fn *admission_, void *userdata_,
      bool *admission_failed_out_, bool *admission_consumed_out_);

    // The parts behind a first part that was just read. Writers publish only
    // complete records, so all of them are already in the reader's prefetched
    // range: counting them needs no dequeue and taking them cannot fail,
    // whatever happens to the peer meanwhile.
    //
    // Returns false when one of them carries request/reply metadata, which only
    // a first part may. The count is valid either way.
    bool inspect_record_tail (size_t *part_count_out_);
    // Moves exactly the counted parts into parts_out_, which need not be
    // initialized, or drops them when parts_out_ is NULL. The inbound ledger is
    // published once, for the whole record.
    void read_record_tail (msg_t *parts_out_, size_t part_count_);
    int reserve_inbound_decoder_frame (
      uint64_t payload_bytes_, unsigned char msg_flags_,
      decoder_frame_reservation_t *reservation_storage_,
      decoder_frame_reservation_t **reservation_out_);
    int write_reserved_decoder_frame (
      msg_t *msg_, decoder_frame_reservation_t **reservation_);
    void release_decoder_frame_reservation (
      decoder_frame_reservation_t **reservation_);

    //  Checks whether messages can be written to the pipe. If the pipe is
    //  closed or if writing the message would cause high watermark the
    //  function returns false.
    bool check_write ();

    pipe_message_admission_t check_write_admission ();
    // Accounted bytes this pipe can still admit: 0 when admission would be
    // refused, UINT64_MAX without a byte HWM, otherwise at least 1 (a record
    // is admitted while in-flight bytes stay below the HWM).
    uint64_t check_write_room ();

    //  Consumes the HWM-credit wake marker. Transport-pair activation also
    //  produces write activation, but must not be reported as credit recovery.
    //  Consumes the request-correlation wake marker. Correlation capacity can
    //  return after an unrelated ordinary send cleared the socket-wide send
    //  recovery flag, so the pipe republishes that distinct cause.
    bool take_hwm_credit_recovery ();
    bool take_request_correlation_recovery ();
    //  Ends the credit wait owned by owner_id_ when that blocking NONE submit
    //  ends, preserving waits held by DONTWAIT refusals or other waiting
    //  submits. Returns true when the pipe became writable and the caller has
    //  to publish that.
    bool withdraw_record_credit_wait (uint64_t owner_id_);
    //  Records the active submission (or merges a non-blocking refusal size)
    //  when a record credit wait is already blocking this pipe.
    void record_blocked_credit_wait (uint64_t fallback_record_bytes_,
                                     bool allow_empty_pipe_exception_);

    // Paired transports expose the Application route before both physical
    // lanes finish their handshake so a blocking send can wait on EAGAIN.
    // The existing outbound-active flag keeps those writes out of the pipe
    // until the pair is validated.
    void hold_writes_until_transport_pair_ready ();
    bool release_writes_for_transport_pair ();
    bool transport_pair_writes_released () const;

    //  Remote receive-flow state, carried by the paired completion lane. It is
    //  an independent send blocker: it never touches the byte HWM counters and
    //  clearing it only removes its own cause. A PAUSE that arrives while a
    //  multipart message is already started applies from the next message, so
    //  the started message keeps its existing atomicity.
    //  Admits the beginning of an owner-held message and records it in the
    //  endpoint owner's C2 turn. A classic ROUTER consumes the
    //  routing-ID part without writing it, so the outbound byte counters alone
    //  cannot tell that a message is in progress. The record clears itself when
    //  the message commits, is rolled back or is discarded by a hiccup.
    pipe_message_admission_t admit_owner_message_start ();
    //  Writes the next part of an owner-started message. The first part reuses
    //  the readiness decision made by admit_owner_message_start(); its actual
    //  byte-HWM admission is still checked while the part is recorded.
    bool write_owner_started_message (
      const msg_t *msg_, pipe_message_admission_t *admission_out_ = NULL,
      pipe_write_mode_t write_mode_ = pipe_write_incremental);
    //  Request correlation must be visible after this exact candidate has
    //  accepted the message but before the first application frame is made
    //  observable. The prepare phase owns the request-state lock before the
    //  endpoint owner's C2 turn records and flushes the frame, so termination
    //  cannot pass between them.
    bool write_owner_started_message_observed (
      const msg_t *msg_, pipe_write_observer_fn observer_,
      void *observer_userdata_,
      pipe_message_admission_t *admission_out_ = NULL,
      pipe_write_mode_t write_mode_ = pipe_write_incremental);
    //  Applies an absolute remote state on the pipe's own thread and reports
    //  whether the caller must publish the write-activated edge. Callers that
    //  already run on that thread use this directly, so the state is in effect
    //  before any admission transition they make next.
    //  out_transition_ reports whether this call actually flipped the pipe's
    //  paused/running record (as opposed to a stale or duplicate epoch, or a
    //  repeat of the same state). out_actual_writable_ is sampled under the
    //  same lock right after the mutation, so a PAUSED->RUNNING transition
    //  reports whether every other send-blocker cause is already clear too.
    bool apply_remote_flow_state (unsigned char state_, uint64_t epoch_,
                                  flow_state_transition_t *out_transition_ = NULL,
                                  bool *out_actual_writable_ = NULL);
    bool remote_flow_paused () const;
    //  Timestamp (ms) at which this pipe's remote flow state most recently
    //  became PAUSED. Set and read only from the socket-owning thread that
    //  processes flow_state commands, so it needs no lock of its own.
    void set_remote_flow_pause_started_ms (uint64_t ms_);
    uint64_t remote_flow_pause_started_ms () const;
    //  Whether the remote state blocks the next message on this pipe. Unlike
    //  remote_flow_paused () this honours the in-progress message exception, so
    //  readiness predicates agree with send admission.
    bool remote_flow_blocks_next_message () const;
#ifdef ZLINK_BUILD_TESTS
    //  Test-only windows onto the pure byte-charge and LWM arithmetic, so the
    //  exact contract can be asserted without standing up a transport.
    static uint64_t test_frame_accounted_bytes (const msg_t *msg_);
    static uint64_t test_compute_lwm (uint64_t hwm_);
    static uint64_t test_apply_lwm_hint (uint64_t hwm_,
                                         uint64_t lwm_,
                                         uint64_t lwm_hint_);
    //  Test-only: reports the send-blocker causes without evaluating any of
    //  them, so observing the pipe cannot change it.
    size_t test_record_credit_waiter_count () const
    {
        return _byte_credit_wait.owner_wait_count.load (
          std::memory_order_acquire);
    }
    void test_flow_probe (bool *out_active_,
                          bool *hwm_full_,
                          bool *remote_paused_,
                          bool *byte_credit_waiter_ = NULL,
                          uint64_t *in_flight_bytes_ = NULL) const;
#endif
    //  Consumes the remote-pause wake marker, mirroring the HWM-credit marker
    //  so a resume publishes exactly one routed send-ready edge.
    bool take_flow_resume_recovery ();

    //  Writes a message to the underlying pipe. Returns false if the
    //  message does not pass check_write. If false, the message object
    //  retains ownership of its message buffer.
    bool write (const msg_t *msg_,
                pipe_message_admission_t *admission_out_ = NULL,
                pipe_write_mode_t write_mode_ = pipe_write_incremental);

    // Writes the transport's routing-id setup frame even while a paired
    // Application lane is held for Completion-lane validation.
    bool write_routing_id_and_flush (const msg_t *msg_);
    bool write_transport_probe_and_flush (const msg_t *msg_);

    //  Accepts the latest absolute peer-weight command on an Application
    //  session pipe after pair admission. It writes immediately at a message
    //  boundary, or stages the weight behind an open multipart and appends it
    //  only after final commit/rollback. Policy bypasses Application HWM and
    //  remote PAUSE, but never the pair hold or ypipe commit boundary.
    bool write_peer_weight_control_and_flush (uint32_t weight_,
                                              bool defer_flush_ = false);

    //  FLOWSTATE uses the topology-selected control connection: Application
    //  for count 1 and Completion for count 2. Keep its latest absolute value
    //  in a slot independent from WEIGHT, then publish surviving controls in
    //  enqueue order at the next record boundary. The control bypasses HWM and
    //  remote PAUSE, but never inactive state, the initial pair hold, or an
    //  open multipart.
    bool write_flow_state_control_and_flush (unsigned char state_,
                                             uint64_t epoch_,
                                             bool defer_flush_ = false);
    // Publishes controls deliberately staged above pipe-local multipart state
    // once the socket-level public multipart lease has ended.
    bool flush_pending_peer_controls ();
    bool has_pending_peer_controls ();

    //  Writes a message and flushes it downstream in the endpoint owner's C2
    //  turn. Use this for final single-part send hot paths.
    bool write_and_flush (const msg_t *msg_,
                          pipe_message_admission_t *admission_out_ = NULL,
                          pipe_write_mode_t write_mode_ = pipe_write_incremental);
    //  Rejects a connection already retired at admission. The endpoint turn
    //  owns the write; stamped records accepted before concurrent retirement
    //  are discarded by session pull if they outlive their connection.
    bool write_and_flush_if_transport_connection (
      const msg_t *msg_, uint64_t connection_id_,
      pipe_message_admission_t *admission_out_ = NULL);

    //  Success-only fast path for an ordinary complete application record.
    //  Returns false without publishing any frame when the current pipe mode
    //  or credit requires the generic per-frame admission path. The caller
    //  transfers source ownership only after a true result.
    bool try_write_complete_record_and_flush (const msg_t *parts_,
                                              size_t part_count_);

    //  Writes a message with the HWM check performed in the already-held
    //  endpoint owner turn without re-entering check_hwm().
    bool write_no_recursive_hwm_check (
      const msg_t *msg_, pipe_message_admission_t *admission_out_ = NULL);
    //  The PUB/XPUB owner has admitted the complete publish record at its
    //  first frame. Charge this frame without a second byte-HWM decision.
    bool write_admitted_publish_frame (const msg_t *msg_);
    pipe_message_admission_t check_admitted_publish_frame_size (
      const msg_t *msg_) const;

    //  Fast path for a single non-routing-id message that is always flushed.
    bool write_single_message_and_flush_no_recursive_hwm_check (
      const msg_t *msg_, pipe_message_admission_t *admission_out_ = NULL);
    bool write_message_observed (
      const msg_t *msg_, pipe_write_observer_fn observer_,
      void *observer_userdata_,
      pipe_message_admission_t *admission_out_ = NULL,
      pipe_write_mode_t write_mode_ = pipe_write_incremental);


    //  Remove unfinished parts of the outbound message from the pipe.
    void rollback ();

    //  Remove an unfinished outbound message, if one exists. Returns true
    //  only when a multipart prefix was actually discarded. This keeps the
    //  normal single-message path free of an owner-side multipart flag while
    //  still allowing a failed continuation to be reported as an atomic
    //  record abort.
    bool rollback_incomplete ();

    //  Flush the messages downstream.
    void flush ();

    //  Temporarily disconnects the inbound message stream and drops
    //  all the messages on the fly. Causes 'hiccuped' event to be generated
    //  in the peer.
    void hiccup ();

    //  Ensure the pipe won't block on receiving pipe_term.
    void set_nodelay ();

    //  Ask the peer session to keep receiving until its EOF or drain deadline.
    void begin_peer_close_drain (bool wait_for_eof_);
    bool is_peer_close_draining () const;
    enum class peer_end_t
    {
        local,
        eof,
        failure
    };
    void set_peer_end (peer_end_t reason_);
    peer_end_t peer_end () const;
    bool try_mark_route_retired ();

    //  Ask pipe to terminate. The termination will happen asynchronously
    //  and user will be notified about actual deallocation by 'terminated'
    //  event. If delay is true, the pending messages will be processed
    //  before actual shutdown.
    void terminate (bool delay_);

    //  Set the high water marks.
    void set_hwms (uint64_t inhwm_, uint64_t outhwm_);
    void set_lwm_hint (uint64_t lwm_hint_);

    //  Set the boost to high water marks, used by inproc sockets so total hwm are sum of connect and bind sockets watermarks

    //  Payload bound for a complete message, or 0 when the reader has no
    //  finite bound. The empty-pipe oversize exception is enabled only when
    //  this value is finite.
    void set_max_message_bytes (uint64_t max_message_bytes_);

    //  Initial peer weight advertised in ZMP READY metadata before attach.
    void set_initial_peer_weight (uint32_t weight_, uint64_t connection_id_);
    //  Local peer weight written into ZMP READY metadata for this connection.
    void set_local_advertised_peer_weight (uint32_t weight_,
                                           uint64_t connection_id_);

    // send command to peer for notify the change of hwm
    void send_hwms_to_peer (uint64_t inhwm_, uint64_t outhwm_);

    //  Returns true if HWM is not reached
    bool check_hwm () const;
    //  Checks whether the pipe is full before a publish record starts. Sets
    //  *wait_ended_out_ when the pipe leaves a credit wait here. Its reader
    //  then sends no wake, so the caller has to wake the other publishers.
    pipe_message_admission_t check_publish_record_hwm (bool *wait_ended_out_);

    // Initialized by session_base before the socket-side pipe is published.
    std::shared_ptr<stream_unreliable_outbox_t> engine_unreliable_outbox;
    stream_unreliable_outbox_t *stream_unreliable_outbox () const;
    // Sends activate_read to the peer once when its reader is parked.
    void wake_peer_reader ();
    void set_endpoint_pair (endpoint_uri_pair_t endpoint_pair_);
    const endpoint_uri_pair_t &get_endpoint_pair () const;
    void set_transport_connection_id (uint64_t connection_id_);
    uint64_t get_transport_connection_id () const;
    // Claims the one physical DISCONNECTED monitor edge owned by this socket
    // endpoint. Engines supply their live connection ID before READY;
    // inproc termination uses the pipe's connection ID.
    bool try_claim_transport_disconnected_event (uint64_t connection_id_ = 0);
    uint64_t get_route_incarnation_id () const;
    void set_transport_pair (transport_lane_t lane_,
                             uint64_t pair_id_,
                             uint64_t generation_);
    void set_transport_lane_count (unsigned char lane_count_);
    transport_lane_t get_transport_lane () const;
    unsigned char get_transport_lane_count () const;
    //  Socket-published mirror of "this pipe is the Application lane of a
    //  ready transport pair". Written by the socket under its pair-table
    //  mutex at admission and detach; read lock-free on the send/recv hot
    //  path so per-message routing does not take that mutex.
    void set_transport_pair_application_ready (bool ready_);
    bool transport_pair_application_ready_cached () const;
    //  A ready count-2 Application lane owns a retained pointer to its
    //  Completion sibling. Replies can snapshot that sibling under the
    //  Application pipe's existing outbound lock instead of resolving the
    //  pair table on every message. Readiness is cleared before this cache is
    //  detached, so a racing reader either obtains a lifetime pin or retries
    //  through the canonical route owner.
    void set_transport_pair_completion_pipe (pipe_t *completion_);
    pipe_t *retain_transport_pair_completion_pipe () const;
    bool public_receive_active_cached () const;
    void set_public_receive_active_cached (bool active_);
    bool uses_registry_accounting () const;
    uint64_t get_transport_pair_id () const;
    uint64_t get_transport_pair_generation () const;
    void set_locally_initiated (bool value_);
    bool is_locally_initiated () const;

    void send_disconnect_msg ();
    void set_disconnect_msg (const std::vector<unsigned char> &disconnect_);

    void send_hiccup_msg (const std::vector<unsigned char> &hiccup_);

    bool retain_lifetime_ref ();
    void release_lifetime_ref ();
    bool has_completed_termination () const;
    //  Completion-lane drains can run outside the socket receive mutex. They
    //  retain the inbound queue separately so process_pipe_term_ack() can
    //  report socket termination immediately while deferring queue deletion
    //  until the last in-flight reader exits.
    bool retain_inbound_read_ref ();
    void release_inbound_read_ref ();
    //  A request/reply target may be published only while the application
    //  pipe is still active. Callers hold a lifetime ref while checking this.
    bool is_lifecycle_active () const;

  private:
    friend class ctx_physical_queue_registry_t;
    friend class socket_base_t;

    enum count1_completion_ready_state_t
    {
        count1_completion_idle = 0,
        count1_completion_queued,
        count1_completion_draining
    };

    enum lifecycle_state_t
    {
        active,
        delimiter_received,
        waiting_for_delimiter,
        term_ack_sent,
        term_req_sent1,
        term_req_sent2
    };

    //  Type of the underlying lock-free pipe.
    typedef ypipe_base_t<msg_t> upipe_t;

    //  Command handlers.
    void process_flow_state (unsigned char state_,
                             uint64_t epoch_) ZLINK_OVERRIDE;
    void process_peer_weight (uint32_t weight_,
                              uint64_t connection_id_) ZLINK_OVERRIDE;
    void process_activate_read () ZLINK_OVERRIDE;
    void process_activate_write (uint64_t generation_,
                                 uint64_t msgs_read_,
                                 uint64_t bytes_read_) ZLINK_OVERRIDE;
    void process_hiccup (void *pipe_, uint64_t generation_) ZLINK_OVERRIDE;
    void process_pipe_drain (bool wait_for_eof_) ZLINK_OVERRIDE;
    void process_pipe_term () ZLINK_OVERRIDE;
    void process_pipe_term_ack () ZLINK_OVERRIDE;
    void process_pipe_hwm (uint64_t inhwm_, uint64_t outhwm_) ZLINK_OVERRIDE;

    //  Handler for delimiter read from the pipe.
    void process_delimiter ();

    //  These helpers require endpoint-owner exclusion: the socket lifecycle
    //  turn for socket endpoints and the I/O thread for session endpoints.
    //  Cross-owner policy state is published through the atomic fields below.
    // Incremental input checks each accumulated MORE charge. A complete
    // record may use the same empty-queue exception for all its frames.
    // Pre-admitted writers check only FINAL; unchecked writers already own
    // the record's byte admission.
    bool write_message_unlocked (const msg_t *msg_,
                                 pipe_write_mode_t write_mode_,
                                 pipe_message_admission_t *admission_out_ = NULL);
    //  Queues every part of a record that this owner turn already admitted and
    //  publishes its ledger once. It decides nothing and cannot fail.
    void write_admitted_record_unlocked (const msg_t *parts_,
                                         size_t part_count_,
                                         uint64_t record_bytes_);
    void commit_outbound_message_unlocked (uint64_t bytes_written_,
                                           uint64_t message_bytes_,
                                           bool counts_message_);
    //  Test observation point after one frame of a message entered the queue.
    void observe_write_commit (bool more_);
    pipe_message_admission_t write_state_admission_unlocked () const;
    bool remote_flow_blocked_unlocked () const;
    bool write_state_ready_unlocked (
      pipe_message_admission_t *admission_out_) const;
    bool admit_write_unlocked (
      pipe_message_admission_t *admission_out_);
    bool admit_owner_started_write_unlocked (
      pipe_message_admission_t *admission_out_);
    bool hwm_credit_ready_unlocked (
      pipe_message_admission_t *admission_out_);
    void arm_hwm_credit_wait_unlocked (uint64_t record_bytes_ = 0,
                                       bool allow_empty_pipe_exception_ = false);
    void upsert_owner_credit_wait_unlocked (
      pipe_record_credit_wait_owner_t *owner_,
      uint64_t record_bytes_,
      bool allow_empty_pipe_exception_);
    void merge_sticky_credit_wait_unlocked (uint64_t record_bytes_,
                                            bool allow_empty_pipe_exception_);
    bool remove_owner_credit_wait_unlocked (uint64_t owner_id_);
    void recompute_effective_record_credit_wait_unlocked ();
    void clear_record_credit_wait_sources_unlocked ();
    bool wait_for_record_credit_unlocked (uint64_t record_bytes_,
                                          bool allow_empty_pipe_exception_);
    void publish_credit_wait_unlocked ();
    void discard_credit_wait_unlocked ();
    bool credit_wait_ready_unlocked () const;
    bool needs_hwm_change_wake (bool hwm_grew_) const;
    void notify_out_hwm_changed (bool hwm_grew_);
    void recheck_record_credit_wait_unlocked ();
    void clear_hwm_credit_wait_unlocked ();
    void rollback_unlocked (bool publish_peer_control_ = true);
    void flush_unlocked (pipe_write_observer_fn observer_ = NULL, void *observer_userdata_ = NULL);
    static bool is_internal_unaccounted_flags (unsigned char flags_)
    {
        return (flags_ & (msg_t::routing_id | msg_t::credential)) != 0;
    }
    static bool is_internal_unaccounted_frame (const msg_t &msg_,
                                               unsigned char flags_)
    {
        return msg_.is_delimiter () || is_internal_unaccounted_flags (flags_);
    }
    static bool is_internal_unaccounted_frame (const msg_t &msg_)
    {
        return is_internal_unaccounted_frame (msg_, msg_.flags ());
    }
    static uint64_t committed_frame_accounted_bytes_ref (const msg_t &msg_);
    static bool counted_pending_message_ref (const msg_t &msg_);
    void publish_outbound_frame_unlocked (const msg_t &msg_, bool more_);
    void release_discarded_pipe_accounting (upipe_t *pipe_,
                                            const std::shared_ptr<physical_queue_record_t> &queue_);
    bool append_outbound_frame_bytes_unlocked (const msg_t *msg_);
    bool peer_uses_routed_protocol_unlocked () const;
    bool peer_control_slots_enabled_unlocked () const;
    uint64_t next_peer_control_sequence_unlocked ();
    bool stage_peer_weight_control_unlocked (uint32_t weight_);
    bool stage_flow_state_control_unlocked (unsigned char state_,
                                            uint64_t epoch_);
    bool append_pending_peer_controls_unlocked ();
    bool dispatch_pending_inproc_controls_unlocked ();
    bool flush_pending_peer_controls_unlocked ();
    bool pending_peer_controls_unlocked () const;
    void discard_pending_peer_controls_unlocked ();
    bool record_credit_requirement_unlocked (
      uint64_t record_bytes_, bool allow_empty_pipe_exception_,
      uint64_t &required_credit_) const;
    bool can_commit_bytes_unlocked (uint64_t message_bytes_,
                                    uint64_t payload_bytes_,
                                    bool allow_empty_pipe_exception_,
                                    const uint64_t *max_message_bytes_snapshot_ = NULL) const;
    bool can_commit_bytes_with_peer_snapshot_unlocked (
      uint64_t message_bytes_,
      uint64_t payload_bytes_,
      bool allow_empty_pipe_exception_,
      const uint64_t *max_message_bytes_snapshot_ = NULL);
    bool check_hwm_with_peer_snapshot_unlocked ();
    void refresh_peer_credit_snapshot_unlocked ();
    void apply_peer_credit_unlocked (uint64_t msgs_read_,
                                     uint64_t bytes_read_);
    pipe_t *retain_peer_snapshot_unlocked () const;
    //  The peer pipe and the socket owning it cannot be destroyed before this
    //  endpoint acknowledges the peer's termination. In a state for which this
    //  returns true they may already be gone.
    static bool peer_termination_acknowledged (lifecycle_state_t state_);
    //  Same snapshot, but NULL once the peer's termination is acknowledged.
    pipe_t *retain_unacknowledged_peer_unlocked () const;
    void add_inbound_incomplete_bytes (uint64_t bytes_);
    //  state_ is the lifecycle state this read observed in its socket turn.
    void complete_inbound_record (bool counted_message_,
                                  bool prefetched_batch_exhausted_,
                                  lifecycle_state_t state_);
    void account_inbound_frame (const msg_t *msg_,
                                unsigned char msg_flags_,
                                bool prefetched_batch_exhausted_,
                                lifecycle_state_t state_);
    void snapshot_outbound_queue_accounting (const pipe_t *reader_,
                                             uint64_t *provisional_out_,
                                             uint64_t *committed_out_) const;
    void publish_outbound_provisional_unlocked ();
    static void publish_ledger_unlocked (
      std::atomic<uint64_t> *sequence_, std::atomic<uint64_t> *msgs_,
      std::atomic<uint64_t> *bytes_, uint64_t msgs_value_,
      uint64_t bytes_value_);
    void publish_outbound_ledger_unlocked (uint64_t msgs_written_,
                                           uint64_t bytes_written_);
    static void snapshot_ledger (const std::atomic<uint64_t> &sequence_,
                                 const std::atomic<uint64_t> &msgs_,
                                 const std::atomic<uint64_t> &bytes_,
                                 uint64_t *msgs_value_,
                                 uint64_t *bytes_value_);
    void record_oversize_message_admission (uint64_t message_bytes_);
    template <bool WithAdmission, bool DeferControl = false>
    bool read_internal (msg_t *msg_, read_admission_fn *admission_,
                        void *userdata_, bool *admission_failed_out_,
                        bool *admission_consumed_out_);
    void publish_router_route_source_unlocked (
      const blob_t &router_route_source_routing_id_);
    void transition_to_inactive_state_unlocked (lifecycle_state_t state_);
    stream_unreliable_outbox_t *inproc_inbound_stream_outbox () const;
    bool check_reliable_read ();
    void acknowledge_peer_termination_unlocked (lifecycle_state_t state_);

    //  Constructor is private. Pipe can only be created using
    //  pipepair function.
    pipe_t (object_t *parent_,
            upipe_t *inpipe_,
            upipe_t *outpipe_,
            bool conflate_,
            bool session_pipe_,
            const std::shared_ptr<transport_lifetime_t> &transport_lifetime_,
            const std::shared_ptr<physical_queue_record_t> &in_physical_queue_,
            const std::shared_ptr<physical_queue_record_t> &out_physical_queue_,
            bool registry_accounting_,
            bool session_io_writer_);

    //  Pipepair uses this function to let us know about
    //  the peer pipe object.
    void set_peer (pipe_t *peer_);
    pipe_t *detach_peer_link ();
    void retire_physical_queue_endpoints ();
    void cleanup_inbound_pipe ();

    //  Destructor is private. Pipe objects destroy themselves.
    ~pipe_t () ZLINK_OVERRIDE;

    //  Underlying pipes for both directions.
    //  `_out_pipe`, `_state`, `_out_active`, and peer credit are a single
    //  outbound state cluster. The endpoint owner is its sole C2 writer:
    //  socket lifecycle turn for socket endpoints and I/O thread for session
    //  endpoints.
    upipe_t *_in_pipe;
    upipe_t *_out_pipe;

    //  Can the pipe be read from / written to?
    //  `_in_active` is the inbound reader's "the queue looked empty" hint.
    //  Two owners touch it: the lock-free public receive lease
    //  (check_read()/read_internal()/probe_normalized_head_kind()) and the
    //  command owner (process_activate_read()). Socket endpoints use the same
    //  lifecycle turn, while session endpoints publish from their I/O owner.
    //  The value is atomic because the peer command crosses that boundary; it
    //  carries no payload -- the frames themselves
    //  cross through the inbound ypipe's own release/acquire -- so a stale
    //  read only costs the reader one extra `_in_pipe->check_read()`.
    std::atomic<bool> _in_active;
    std::atomic<bool> _out_active;
    //  Mirrors membership in the socket's active public receive partition.
    //  The socket owner publishes transitions here so count-1 head
    //  reclassification can avoid scheduler and route-table work when the
    //  classification did not change.
    std::atomic<bool> _public_receive_active;
    //  A count-1 reader arms this before a non-sleeping head probe. The
    //  writer changes armed->queued when it publishes a later record and
    //  sends one explicit activate_read even if the underlying ypipe reader
    //  is still awake.
    std::atomic<unsigned char> _head_reclassify_wake;
    //  Ready count-1 Application pipes carry private completion records on the
    //  same physical FIFO as public DATA/REQUEST. The socket's completion-ready
    //  queue owns one object and one inbound-reader reference while this state
    //  is queued. Only the completion owner changes queued->draining; a later
    //  whole-record reclassification either returns it to idle or republishes
    //  it at the ready-queue tail.
    std::atomic<unsigned char> _count1_completion_ready_state;
    std::atomic<pipe_t *> _count1_completion_ready_next;
    //  Owned by the endpoint C2 writer. True after at least one complete
    //  record was appended and before the flush that publishes it.
    bool _out_complete_record_pending;
    bool _transport_pair_write_held;
    //  Remote receive-flow state applied by this endpoint's C2 owner.
    bool _remote_flow_paused;
    // A request-only admission miss does not remove this pipe from ordinary
    // send scheduling. It still needs one owner-thread wake when terminal
    // completion returns correlation capacity.
    std::atomic<uint64_t> _request_correlation_release_epoch;
    bool _request_correlation_waiting;
    bool _request_correlation_activation_pending;
    //  Set while the endpoint owner holds an accepted message that has not
    //  been written yet.
    bool _out_owner_message_started;
    //  The first owner message part can reuse the readiness check performed
    //  when the owner consumed its routing identifier.
    bool _out_owner_message_start_pending;
    //  Epoch of the last applied remote state. A command that does not advance
    //  it is a stale replay: the attach-time replay and a freshly accepted
    //  frame can be queued in either order.
    uint64_t _remote_flow_epoch;
    //  See set_remote_flow_pause_started_ms(); only touched from the
    //  socket-owning thread, never under _out_sync.
    uint64_t _remote_flow_pause_started_ms;
    // Positive inbound credit starts at one frame charge. Reserve two values
    // below that charge for the wait modes and keep zero as a valid threshold
    // when an HWM increase makes the record admissible without another read.
    enum : uint64_t
    {
        credit_wait_none = 1,
        credit_wait_batched = 2
    };
    struct owned_byte_credit_wait_t
    {
        uint64_t owner_id;
        uint64_t record_bytes;
        bool allow_empty_pipe_exception;
    };
    struct byte_credit_wait_t
    {
        byte_credit_wait_t () :
            required (credit_wait_none),
            record_bytes (0),
            allow_empty_pipe_exception (false),
            sticky_record_bytes (0),
            sticky_allow_empty_pipe_exception (false),
            owner_wait_count (0)
        {
        }

        // Only the threshold is shared with the reader. The writer uses the
        // accounted charge and admission mode to recalculate it on replan.
        std::atomic<uint64_t> required;
        // Effective strictest wait currently driving `required`.
        uint64_t record_bytes;
        bool allow_empty_pipe_exception;
        // Sticky wait from a DONTWAIT / SNDTIMEO=0 refusal.
        uint64_t sticky_record_bytes;
        bool sticky_allow_empty_pipe_exception;
        // Active waits owned by still-waiting NONE submissions.
        std::vector<owned_byte_credit_wait_t> owner_waits;
        // Fast atomic mirror of owner_waits.size() so withdraw skips _out_sync.
        std::atomic<size_t> owner_wait_count;
    };
    byte_credit_wait_t _byte_credit_wait;
    std::atomic<bool> _request_correlation_recovery;
    mutable std::atomic<bool> _waiting_for_flow_resume;

    //  Direct views into the physical queue record's single-owner planned HWM
    //  and LWM. Aliasing shared_ptrs keep the record storage alive through
    //  ~pipe_t() even after retire_physical_queue_endpoints() unregisters it,
    //  so hot-path loads never branch for null and never see stale endpoint
    //  copies.
    const std::shared_ptr<const std::atomic<uint64_t>> _out_planned_hwm;
    const std::shared_ptr<const std::atomic<uint64_t>> _in_planned_lwm;
    uint64_t _request_correlation_bytes;
    uint64_t _request_correlation_work;
    uint64_t _request_correlation_count;

    //  Number of messages read and written so far.
    uint64_t _msgs_read;
    std::atomic<uint64_t> _msgs_written;
    uint64_t _bytes_read;
    std::atomic<uint64_t> _bytes_written;
    //  Monitor status requires message and byte totals from one coherent
    //  publication in each direction. Even values are stable; odd values
    //  delimit the sole writer's two release stores without narrowing either
    //  64-bit counter.
    std::atomic<uint64_t> _outbound_ledger_sequence;
    std::atomic<uint64_t> _inbound_ledger_sequence;
    std::atomic<uint64_t> _published_msgs_read;
    std::atomic<uint64_t> _published_bytes_read;
    // Only multipart reads need this extra publication. Single-part traffic
    // remains on the existing complete-message credit publication path.
    std::atomic<uint64_t> _published_incomplete_bytes_read;
    // Committed outbound bytes are published once via _bytes_written
    // (publish_outbound_ledger_unlocked). Only in-flight multipart prefix bytes
    // use this separate provisional publication, cleared before _bytes_written
    // advances so concurrent snapshots never double-count the staged prefix.
    std::atomic<uint64_t> _published_outbound_provisional_bytes;
#ifdef ZLINK_BUILD_TESTS
    std::atomic<uint64_t> _test_outbound_provisional_publish_count;
  public:
    uint64_t test_outbound_provisional_publish_count () const
    {
        return _test_outbound_provisional_publish_count.load (
          std::memory_order_acquire);
    }
    uint64_t test_outbound_ledger_publish_count () const
    {
        return _outbound_ledger_sequence.load (std::memory_order_acquire) / 2;
    }
    void test_snapshot_outbound_queue_accounting (
      const pipe_t *reader_, uint64_t *provisional_out_,
      uint64_t *committed_out_) const
    {
        snapshot_outbound_queue_accounting (reader_, provisional_out_,
                                            committed_out_);
    }
  private:
#endif
    uint64_t _last_credit_bytes_read;
    uint64_t _in_generation;
    std::atomic<uint64_t> _out_generation;
    uint64_t _in_incomplete_bytes;
    uint64_t _out_incomplete_bytes;
    uint64_t _out_incomplete_payload_bytes;
    //  Public payload bound for one complete message, or 0 when unlimited.
    std::atomic<uint64_t> _max_message_bytes;
    std::atomic<uint64_t> _oversize_message_admission_count;
    std::atomic<uint64_t> _oversize_message_admission_max_bytes;
    //  Last received peer's msgs_read. The actual number in the peer
    //  can be higher at the moment.
    std::atomic<uint64_t> _peers_msgs_read;
    std::atomic<uint64_t> _peers_bytes_read;

    //  The pipe object on the other side of the pipepair. Each non-null link
    //  owns one lifetime reference on the pointed-to endpoint. Termination
    //  detaches the link atomically and releases (or transfers) that reference
    //  only after its final peer access.
    std::atomic<pipe_t *> _peer;

    //  Sink to send events to.
    i_pipe_events *_sink;
    //  Same value for the socket on the other side: it can end the connection
    //  while this pipe's own socket is still assigning the sink. The owner
    //  keeps the plain member because every message reads it.
    std::atomic<i_pipe_events *> _published_sink;

    //  Lifecycle state. Written only by the pipe's own owner (every write
    //  goes through transition_to_inactive_state_unlocked() under
    //  `_out_sync`), but read without that lock from the inbound receive
    //  lease (check_read()/read_internal()) and from is_lifecycle_active()
    //  on other threads, so the member itself carries the ordering. This
    //  replaces the former `_state_active` mirror.
    std::atomic<lifecycle_state_t> _state;

    //  If true, we receive all the pending inbound messages before
    //  terminating. If false, we terminate immediately when the peer
    //  asks us to.
    bool _delay;

    //  Routing id of the writer. Used uniquely by the reader side.
    blob_t _router_socket_routing_id;
    //  Immutable application-facing identity for this physical ROUTER pipe.
    //  The release/acquire flag makes its blob storage lock-free to readers.
    blob_t _router_route_source_routing_id;
    std::atomic<bool> _router_route_source_published;
    blob_t _transport_peer_identity;
    std::atomic<uint64_t> _router_route_binding_token;
    std::atomic<bool> _connection_ready_event_emitted;
    class lifetime_state_t
    {
      public:
        enum transition_t
        {
            transition_invalid,
            transition_complete,
            transition_delete_owner
        };

        lifetime_state_t ();
        bool retain ();
        transition_t release ();
        transition_t complete_termination ();
        bool terminal () const;
        uint32_t refs () const;

      private:
        friend class session_termination_test_access_t;
        static const uint32_t terminal_bit = 0x80000000U;
        static const uint32_t refs_mask = terminal_bit - 1U;
        std::atomic<uint32_t> _state;
    };

    lifetime_state_t _lifetime;
    lifetime_state_t _inbound_read_lifetime;
    // Intrusive, allocation-free link used while socket-message teardown is
    // deferred beyond the outer receive-command critical section.
    pipe_t *_deferred_socket_msg_termination_next;

    bool check_hwm_unlocked () const;

    const bool _conflate;

    //  True for session<->socket pipes; hiccup() recreates the inpipe with
    //  the matching (smaller) chunk granularity.
    const bool _session_pipe;
    //  True only for the endpoint owned by session_base_t's I/O thread. The
    //  peer endpoint is owned by the socket lifecycle turn.
    const bool _session_io_writer;

    // The endpoints of this pipe.
    endpoint_uri_pair_t _endpoint_pair;
    std::shared_ptr<transport_lifetime_t> _transport_lifetime;
    std::shared_ptr<physical_queue_record_t> _in_physical_queue;
    std::shared_ptr<physical_queue_record_t> _out_physical_queue;
    transport_lane_t _transport_lane;
    std::atomic<unsigned char> _transport_lane_count;
    std::atomic<bool> _transport_pair_application_ready;
    std::atomic<peer_end_t> _peer_end;
    std::atomic<bool> _peer_close_draining;
    std::atomic<bool> _route_retired;
    pipe_t *_transport_pair_completion_pipe;
    const bool _registry_accounting;
    uint64_t _transport_pair_id;
    uint64_t _transport_pair_generation;
    bool _locally_initiated;
    std::atomic<int> _peer_socket_type;
    std::atomic<uint64_t> _peer_weight_connection_id;
    std::atomic<uint32_t> _peer_weight;
    std::atomic<uint64_t> _initial_peer_weight_connection_id;
    std::atomic<uint32_t> _initial_peer_weight;
    std::atomic<uint64_t> _local_advertised_peer_weight_connection_id;
    std::atomic<uint32_t> _local_advertised_peer_weight;
    std::atomic<uint64_t> _transport_disconnected_event_connection_id;

    // Disconnect msg
    msg_t _disconnect_msg;
    // Latest absolute controls deferred behind an open Application multipart.
    // Each update moves its slot to a shared monotonic sequence. Wire frames
    // (or inproc owner commands) are materialised only at the next boundary.
    uint32_t _pending_peer_weight;
    uint64_t _pending_peer_weight_sequence;
    unsigned char _pending_flow_state;
    uint64_t _pending_flow_state_epoch;
    uint64_t _pending_flow_state_sequence;
    bool _pending_flow_state_valid;
    uint64_t _pending_peer_control_sequence;
    mutable mutex_t _out_sync;

    ZLINK_NON_COPYABLE_NOR_MOVABLE (pipe_t)
};

//  Inline hot-path definitions.
//
//  These are the one-rule predicates and ledger steps that every public send
//  and receive evaluates exactly once per message. Each stayed out of line in
//  pipe.cpp only because its callers (write_message_unlocked, flush_unlocked,
//  read_internal) are far past the inliner's growth budget, so a three-line
//  predicate cost a call frame. Moving the bodies here changes no rule and no
//  order of evaluation; it only lets the caller keep them.

inline bool
pipe_t::peer_termination_acknowledged (lifecycle_state_t state_)
{
    return state_ == term_ack_sent || state_ == term_req_sent2;
}

inline pipe_t *pipe_t::get_peer () const
{
    return _peer.load (std::memory_order_acquire);
}

inline stream_unreliable_outbox_t *pipe_t::inproc_inbound_stream_outbox () const
{
    if (_session_pipe
        || _peer_socket_type.load (std::memory_order_acquire) != ZLINK_CORE_SOCKET_STREAM)
        return NULL;
    return _transport_lifetime->inproc_stream_outbox.load (std::memory_order_acquire);
}

inline bool pipe_t::remote_flow_blocked_unlocked () const
{
    //  A started message keeps its existing atomicity: the remote PAUSE only
    //  blocks from the next message boundary. A message counts as started once
    //  bytes reached the pipe, and also once the pipe's owner accepted a part
    //  it has not written yet - the classic ROUTER routing-ID part.
    return _remote_flow_paused && _out_incomplete_bytes == 0
           && !_out_owner_message_started;
}

inline pipe_message_admission_t pipe_t::write_state_admission_unlocked () const
{
    if (_state != active)
        return pipe_message_admission_inactive;
    if (_transport_pair_write_held)
        return pipe_message_admission_transport_wait;
    if (remote_flow_blocked_unlocked ()) {
        _waiting_for_flow_resume.store (true, std::memory_order_release);
        return pipe_message_admission_transport_wait;
    }
    if (!_out_active.load (std::memory_order_acquire))
        return pipe_message_admission_hwm_full;
    return pipe_message_admission_ready;
}

inline bool
pipe_t::write_state_ready_unlocked (pipe_message_admission_t *admission_out_) const
{
    const pipe_message_admission_t admission =
      write_state_admission_unlocked ();
    if (admission_out_)
        *admission_out_ = admission;
    return admission == pipe_message_admission_ready;
}

inline bool pipe_t::check_hwm_unlocked () const
{
    const uint64_t hwm = _out_planned_hwm->load (std::memory_order_acquire);
    const uint64_t bytes_written =
      _bytes_written.load (std::memory_order_acquire);
    const uint64_t peers_bytes_read =
      _peers_bytes_read.load (std::memory_order_acquire);
    const uint64_t in_flight =
      bytes_written > peers_bytes_read ? bytes_written - peers_bytes_read : 0;
    const bool full = hwm > 0 && in_flight >= hwm;
    return !full;
}

inline bool pipe_t::check_hwm_with_peer_snapshot_unlocked ()
{
    if (check_hwm_unlocked ())
        return true;
    refresh_peer_credit_snapshot_unlocked ();
    return check_hwm_unlocked ();
}

inline bool
pipe_t::hwm_credit_ready_unlocked (pipe_message_admission_t *admission_out_)
{
    if (check_hwm_with_peer_snapshot_unlocked ())
        return true;
    arm_hwm_credit_wait_unlocked ();
    if (check_hwm_with_peer_snapshot_unlocked ()) {
        clear_hwm_credit_wait_unlocked ();
        return true;
    }
    if (admission_out_)
        *admission_out_ = pipe_message_admission_hwm_full;
    return false;
}

inline bool pipe_t::admit_write_unlocked (pipe_message_admission_t *admission_out_)
{
    return write_state_ready_unlocked (admission_out_)
           && hwm_credit_ready_unlocked (admission_out_);
}

inline bool pipe_t::pending_peer_controls_unlocked () const
{
    // The aggregate sequence is a monotonic allocator, not a slot-presence
    // marker: it is reset only after a drain finishes.  During that drain the
    // final slot is cleared before the reset, so using the aggregate here
    // would manufacture another control forever.  Presence is owned by the
    // two slots themselves.
    return _pending_peer_weight != pending_peer_weight_unset
           || _pending_flow_state_valid;
}

inline bool pipe_t::peer_uses_routed_protocol_unlocked () const
{
    const int peer_type =
      _peer_socket_type.load (std::memory_order_acquire);
    return peer_type == ZLINK_CORE_SOCKET_DEALER
           || peer_type == ZLINK_CORE_SOCKET_ROUTER;
}

inline bool pipe_t::append_outbound_frame_bytes_unlocked (const msg_t *msg_)
{
    const uint64_t frame_bytes = frame_accounted_bytes (msg_);
    if (frame_bytes == UINT64_MAX
        || UINT64_MAX - _out_incomplete_bytes < frame_bytes) {
        errno = EMSGSIZE;
        return false;
    }
    _out_incomplete_bytes += frame_bytes;
    return true;
}

inline bool pipe_t::record_credit_requirement_unlocked (
  uint64_t record_bytes_, bool allow_empty_pipe_exception_,
  uint64_t &required_credit_) const
{
    const uint64_t hwm = _out_planned_hwm->load (std::memory_order_acquire);
    required_credit_ = 0;
    if (hwm == 0)
        return true;
    if (record_bytes_ > hwm && !allow_empty_pipe_exception_)
        return false;

    // An empty pipe can admit one eligible oversize record. Its retained
    // budget is zero, so it needs credit for every byte already written.
    const uint64_t retained_budget =
      record_bytes_ < hwm ? hwm - record_bytes_ : 0;
    const uint64_t written = _bytes_written.load (std::memory_order_acquire);
    if (written > retained_budget) {
        const uint64_t deficit = written - retained_budget;
        required_credit_ = deficit < sizeof (msg_t) ? sizeof (msg_t) : deficit;
    }
    return true;
}

inline bool pipe_t::can_commit_bytes_unlocked (
  uint64_t message_bytes_, uint64_t payload_bytes_,
  bool allow_empty_pipe_exception_,
  const uint64_t *max_message_bytes_snapshot_) const
{
    const uint64_t max_message_bytes = max_message_bytes_snapshot_
                                         ? *max_message_bytes_snapshot_
                                         : _max_message_bytes.load (
                                             std::memory_order_acquire);
    uint64_t required_credit;
    return (max_message_bytes == 0 || payload_bytes_ <= max_message_bytes)
           && record_credit_requirement_unlocked (
             message_bytes_, allow_empty_pipe_exception_, required_credit)
           && (required_credit == 0
               || _peers_bytes_read.load (std::memory_order_acquire)
                    >= required_credit);
}

inline bool pipe_t::can_commit_bytes_with_peer_snapshot_unlocked (
  uint64_t message_bytes_,
  uint64_t payload_bytes_,
  bool allow_empty_pipe_exception_,
  const uint64_t *max_message_bytes_snapshot_)
{
    if (can_commit_bytes_unlocked (
          message_bytes_, payload_bytes_, allow_empty_pipe_exception_,
          max_message_bytes_snapshot_))
        return true;
    refresh_peer_credit_snapshot_unlocked ();
    return can_commit_bytes_unlocked (
      message_bytes_, payload_bytes_, allow_empty_pipe_exception_,
      max_message_bytes_snapshot_);
}

void send_routing_id (pipe_t *pipe_, const options_t &options_);
}

#endif
