/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_API_SOCKET_COMPLETION_QUEUE_INTERNAL_HPP_INCLUDED__
#define __ZLINK_API_SOCKET_COMPLETION_QUEUE_INTERNAL_HPP_INCLUDED__

#include <zlink.h>

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>

namespace zlink
{
int send_terminal_errno (zlink_send_complete_result_t result_);
class pipe_t;
namespace socket_completion
{
struct writable_wait_list_t;
// Refused candidates (distinct pipes per submit attempt) and their pipe-owned
// reservation-return edge. No payload.
typedef std::vector<std::pair<std::shared_ptr<pipe_t>, uint64_t> >
  request_writable_wait_t;
// A reservation is counted from REQUEST FINAL acceptance or WRITABLE wait-token
// issuance until the public completion record is dequeued. Terminal publication
// is allocation-free.
static const size_t max_outstanding_completions = 65536;
// Keep dequeued/cancelled reservation nodes for reuse. The cache grows only
// to observed concurrent demand instead of eagerly allocating the outstanding
// limit, while steady request/reply traffic avoids allocator churn.
static const size_t inline_cached_reservations = 64;
static const size_t max_cached_reservations = max_outstanding_completions;

struct reservation_t
{
    reservation_t ();

    zlink_completion_t completion;
    reservation_t *ready_next;
    reservation_t *writable_wait_previous;
    reservation_t *writable_wait_next;
    reservation_t *rid_bucket_previous;
    reservation_t *rid_bucket_next;
    reservation_t *outstanding_previous;
    reservation_t *outstanding_next;
    bool ready;
    // The FIFO this token waits in; NULL when not waiting.
    writable_wait_list_t *writable_wait_list;
    bool heap_owned;
    // Immutable while linked in writable_wait_list; link/unlink owns per-pipe counts.
    request_writable_wait_t request_wait;
    // Accounted bytes of the refused record behind a WRITABLE wait token. It
    // sizes the token's share of the target's credit; the payload stays with
    // the caller.
    uint64_t writable_bytes;
    // The route whose correlation room this woken token took; a key only.
    const pipe_t *correlation_claim_pipe;
};

// FIFO of WRITABLE wait tokens of one kind. A token waits either for target
// credit or, when request correlation room refused it, for that room. The
// kinds wake on different events, so each publication walks only its own FIFO
// instead of skipping the other kind's tokens.
struct writable_wait_list_t
{
    writable_wait_list_t ();

    reservation_t *head;
    reservation_t *tail;
    std::atomic<size_t> count;
};

struct queue_state_t
{
    queue_state_t ();
    ~queue_state_t ();

    std::mutex mutex;
    std::condition_variable changed;
    reservation_t *ready_head;
    reservation_t *ready_tail;
    writable_wait_list_t credit_waits;
    writable_wait_list_t correlation_waits;
    // Inline routing-id key for O(1) per-target credit waiter buckets without
    // heap allocation on lookup.
    struct rid_key_t
    {
        uint8_t size;
        uint8_t data[255];

        rid_key_t () : size (0)
        {
        }

        explicit rid_key_t (const zlink_routing_id_t &rid_) : size (rid_.size)
        {
            if (size != 0)
                memcpy (data, rid_.data, size);
        }

        bool operator== (const rid_key_t &other_) const
        {
            return size == other_.size
                   && (size == 0 || memcmp (data, other_.data, size) == 0);
        }
    };
    struct rid_key_hash_t
    {
        size_t operator() (const rid_key_t &key_) const
        {
            uint64_t hash = 14695981039346656037ULL ^ key_.size;
            for (size_t i = 0; i != key_.size; ++i) {
                hash ^= static_cast<uint64_t> (key_.data[i]);
                hash *= 1099511628211ULL;
            }
            return static_cast<size_t> (hash);
        }
    };
    struct rid_bucket_t
    {
        rid_bucket_t () : head (NULL), tail (NULL)
        {
        }

        reservation_t *head;
        reservation_t *tail;
    };
    typedef std::unordered_map<rid_key_t, rid_bucket_t, rid_key_hash_t>
      rid_bucket_map_t;
    // Unrouted (peer_rid.size == 0) and routed (peer_rid.size > 0) buckets for
    // credit_waits; empty buckets are erased on unlink.
    rid_bucket_t credit_unrouted_waits;
    rid_bucket_map_t credit_rid_buckets;
    reservation_t *outstanding_head;
    reservation_t *cached_head;
    reservation_t inline_cache[inline_cached_reservations];
    size_t outstanding;
    size_t cached;
    uint64_t next_id;
    int lifecycle_errno;
    std::atomic<bool> lifecycle_closed;
    std::atomic<bool> ready_available;
    std::atomic<size_t> ready_writable_count;

    // Credit wake budget per target (05-polling §3): bytes of ADMITTED
    // WRITABLE records published but not yet received, and whether the caller
    // received one since its last NO_DATA. Entries exist only while either is
    // nonzero, so the vector stays as small as the targets being woken.
    struct writable_claim_t
    {
        zlink_routing_id_t target;
        uint64_t unreceived_bytes;
        bool recheck_at_no_data;
    };
    std::vector<writable_claim_t> writable_claims;
    // The same budget for correlation room, per refusing route (key only):
    // woken-but-unreceived count and work, and the NO_DATA recheck mark.
    struct correlation_claim_t
    {
        const pipe_t *pipe;
        uint64_t unreceived_count;
        uint64_t unreceived_work;
        uint64_t unreceived_bytes;
        bool recheck_at_no_data;
    };
    std::vector<correlation_claim_t> correlation_claims;
    // Per-pipe count of waiters currently linked in correlation_waits whose
    // request_wait includes pipe (opaque key only; waiters hold the pipe
    // lifetime). Entries exist only while total_count > 0.
    struct correlation_wait_pipe_count_t
    {
        correlation_wait_pipe_count_t () : total_count (0), unrouted_count (0)
        {
        }

        size_t total_count;
        size_t unrouted_count;
    };
#ifdef ZLINK_BUILD_TESTS
    struct correlation_wait_pipe_equal_t
    {
        bool operator() (const pipe_t *lhs_, const pipe_t *rhs_) const;
    };
    typedef std::unordered_map<const pipe_t *,
                               correlation_wait_pipe_count_t,
                               std::hash<const pipe_t *>,
                               correlation_wait_pipe_equal_t>
      correlation_wait_pipe_count_map_t;
#else
    typedef std::unordered_map<const pipe_t *, correlation_wait_pipe_count_t>
      correlation_wait_pipe_count_map_t;
#endif
    correlation_wait_pipe_count_map_t correlation_wait_pipe_counts;
    // Waiters currently linked in correlation_waits with peer_rid.size == 0.
    size_t unrouted_correlation_waits;
    std::atomic<bool> writable_recheck_pending;
};

void release_payload (zlink_completion_t *completion_);

// Room a refused record needs again, in the accounted bytes of pipe
// admission (payload plus frame metadata per frame).
uint64_t record_bytes (const zlink_msg_t *parts_, size_t part_count_);

int reserve (queue_state_t *state_,
             zlink_completion_kind_t kind_,
             void *user_context_,
             const zlink_routing_id_t *peer_rid_,
             reservation_t **reservation_out_,
             zlink_completion_id_t *completion_id_out_);
// Correlation recheck and linking share the queue mutex. published_out_ tells
// the socket owner to notify a token that was already made ready by recheck.
int reserve_writable_wait (queue_state_t *state_,
                           void *user_context_,
                           const zlink_routing_id_t *peer_rid_,
                           reservation_t **reservation_out_,
                           zlink_completion_id_t *completion_id_out_,
                           request_writable_wait_t *request_wait_ = NULL,
                           bool *published_out_ = NULL,
                           uint64_t record_bytes_ = 0);
void release (queue_state_t *state_, reservation_t *reservation_);
// Physical credit and terminal publication match the target (NULL means the
// size-zero PAIR/DEALER group). Correlation publication instead checks each
// refused pipe's return edge, independently of physical readiness and routes.
int publish_writable_waiters (queue_state_t *state_,
                              const zlink_routing_id_t *target_rid_or_null_,
                              zlink_send_complete_result_t result_,
                              int terminal_errno_,
                              bool correlation_released_ = false,
                              uint64_t room_bytes_ = UINT64_MAX);
// Free correlation room of one route, read by the caller outside the queue
// mutex (the queue mutex is never held while a pipe lock is taken).
struct correlation_room_t
{
    const pipe_t *route;
    uint64_t count;
    uint64_t work;
    bool empty;
};
// Wakes the released tokens that refer to room_.route, in FIFO order, while
// room_ minus what woken-but-unreceived tokens of that route took still
// admits them.
int publish_correlation_waiters (queue_state_t *state_,
                                 const correlation_room_t &room_);
// Wakes unrouted (DEALER) request waiters when another eligible ROUTER
// pipe (not in the waiter's refused request_wait set) has both write room
// and correlation room.
int publish_correlation_waiters_for_other_pipe (queue_state_t *state_,
                                                const correlation_room_t &corr_room_,
                                                uint64_t write_room_bytes_);
// A live reference to route_ held by one of its waiting tokens, so a caller
// can read the route's room without the queue mutex; empty if none waits.
std::shared_ptr<pipe_t> retain_correlation_route (queue_state_t *state_,
                                                  const pipe_t *route_);
// A credit publication with room_bytes_ below UINT64_MAX wakes the target's
// FIFO head only while the woken tokens' bytes stay below room_bytes_ minus the
// bytes already woken but not yet received.

// After a NO_DATA receive: the targets whose woken records the caller received
// since its previous NO_DATA. The socket rechecks their credit, so a caller
// that stops waiting without resubmitting never leaves later tokens asleep.
size_t take_writable_recheck_targets (
  queue_state_t *state_, std::vector<zlink_routing_id_t> *targets_out_,
  std::vector<const pipe_t *> *correlation_pipes_out_);
int publish_request (queue_state_t *state_,
                     reservation_t *reservation_,
                     zlink_request_result_t result_,
                     zlink_msg_t *parts_,
                     size_t part_count_,
                     bool *became_ready_out_ = NULL);
int recv (queue_state_t *state_,
          zlink_completion_t *completion_out_,
          zlink_recv_flags_t flags_,
          int timeout_ms_);
bool has_ready (queue_state_t *state_);
bool has_ready_writable (queue_state_t *state_);
bool has_writable_wait (queue_state_t *state_);
// A token waits for target credit; only credit or a terminal result wakes it.
bool has_credit_writable_wait (queue_state_t *state_);
// A token waits for request correlation room or another eligible ROUTER pipe.
bool has_correlation_writable_wait (queue_state_t *state_);
// True when an unrouted (DEALER) correlation waiter is not refused by route_.
bool has_correlation_writable_wait_for_other_pipe (queue_state_t *state_,
                                                   const pipe_t *route_);
// True when any correlation waiter refers to route_.
bool has_correlation_writable_wait_for_route (queue_state_t *state_,
                                              const pipe_t *route_);
#ifdef ZLINK_BUILD_TESTS
void test_reset_correlation_waiter_scan_counts ();
uint64_t test_other_pipe_waiter_visit_count ();
uint64_t test_correlation_waiter_visit_count ();
uint64_t test_correlation_wait_pipe_op_count ();
#endif
size_t outstanding (queue_state_t *state_);
void close (queue_state_t *state_, int lifecycle_errno_);
}
}

#endif
