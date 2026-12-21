/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include <chrono>
#include <cstring>
#include <new>

#include "api/socket/socket_completion_queue_internal.hpp"
#include "core/msg.hpp"
#include "core/pipe.hpp"
#include "core/transport_pair_policy.hpp"
#include "sockets/common/socket_base.hpp"
#include "utils/allocator.hpp"
#include "utils/err.hpp"

void zlink::socket_completion::release_payload (
  zlink_completion_t *completion_)
{
    if (!completion_ || !completion_->reply_parts)
        return;
    zlink_multipart_close (completion_->reply_parts,
                           completion_->reply_part_count);
    zlink::dealloc (completion_->reply_parts);
    completion_->reply_parts = NULL;
    completion_->reply_part_count = 0;
}

namespace
{
#ifdef ZLINK_BUILD_TESTS
std::atomic<uint64_t> test_other_pipe_waiter_visits (0);
std::atomic<uint64_t> test_correlation_waiter_visits (0);
std::atomic<uint64_t> test_correlation_wait_pipe_ops (0);
#endif

typedef zlink::socket_completion::queue_state_t::correlation_wait_pipe_count_t
  correlation_wait_pipe_count_t;
typedef zlink::socket_completion::queue_state_t::correlation_wait_pipe_count_map_t
  correlation_wait_pipe_count_map_t;
typedef zlink::socket_completion::queue_state_t::rid_key_t rid_key_t;
typedef zlink::socket_completion::queue_state_t::rid_bucket_t rid_bucket_t;
typedef zlink::socket_completion::queue_state_t::rid_bucket_map_t
  rid_bucket_map_t;

void append_to_rid_bucket (rid_bucket_t *bucket_,
                           zlink::socket_completion::reservation_t *node_)
{
    node_->rid_bucket_previous = bucket_->tail;
    node_->rid_bucket_next = NULL;
    if (bucket_->tail)
        bucket_->tail->rid_bucket_next = node_;
    else
        bucket_->head = node_;
    bucket_->tail = node_;
}

void remove_from_rid_bucket (rid_bucket_t *bucket_,
                             zlink::socket_completion::reservation_t *node_)
{
    if (node_->rid_bucket_previous)
        node_->rid_bucket_previous->rid_bucket_next = node_->rid_bucket_next;
    else
        bucket_->head = node_->rid_bucket_next;
    if (node_->rid_bucket_next)
        node_->rid_bucket_next->rid_bucket_previous =
          node_->rid_bucket_previous;
    if (bucket_->tail == node_)
        bucket_->tail = node_->rid_bucket_previous;
    node_->rid_bucket_previous = NULL;
    node_->rid_bucket_next = NULL;
}

rid_bucket_t *find_credit_bucket_locked (
  zlink::socket_completion::queue_state_t *state_,
  const zlink_routing_id_t *target_rid_or_null_)
{
    if (!target_rid_or_null_ || target_rid_or_null_->size == 0)
        return state_->credit_unrouted_waits.head
                 ? &state_->credit_unrouted_waits
                 : NULL;
    const rid_bucket_map_t::iterator it =
      state_->credit_rid_buckets.find (rid_key_t (*target_rid_or_null_));
    return it != state_->credit_rid_buckets.end () ? &it->second : NULL;
}

bool is_unrouted_waiter (const zlink::socket_completion::reservation_t *node_)
{
    return node_->completion.peer_rid.size == 0;
}

const correlation_wait_pipe_count_t *find_correlation_wait_pipe_count_locked (
  const zlink::socket_completion::queue_state_t *state_,
  const zlink::pipe_t *pipe_)
{
    const correlation_wait_pipe_count_map_t::const_iterator it =
      state_->correlation_wait_pipe_counts.find (pipe_);
    return it != state_->correlation_wait_pipe_counts.end () ? &it->second
                                                             : NULL;
}

size_t correlation_wait_pipe_total_count_locked (
  const zlink::socket_completion::queue_state_t *state_,
  const zlink::pipe_t *pipe_)
{
    const correlation_wait_pipe_count_t *const entry =
      find_correlation_wait_pipe_count_locked (state_, pipe_);
    return entry ? entry->total_count : 0;
}

size_t eligible_other_pipe_waiter_count_locked (
  const zlink::socket_completion::queue_state_t *state_,
  const zlink::pipe_t *pipe_)
{
    const correlation_wait_pipe_count_t *const entry =
      find_correlation_wait_pipe_count_locked (state_, pipe_);
    const size_t refused = entry ? entry->unrouted_count : 0;
    zlink_assert (state_->unrouted_correlation_waits >= refused);
    return state_->unrouted_correlation_waits - refused;
}

void decrement_correlation_wait_pipe_count_locked (
  zlink::socket_completion::queue_state_t *state_,
  const zlink::pipe_t *pipe_,
  bool unrouted_)
{
    correlation_wait_pipe_count_map_t &counts =
      state_->correlation_wait_pipe_counts;
    const correlation_wait_pipe_count_map_t::iterator it = counts.find (pipe_);
    zlink_assert (it != counts.end ());
    zlink_assert (it->second.total_count > 0);
    --it->second.total_count;
    if (unrouted_) {
        zlink_assert (it->second.unrouted_count > 0);
        --it->second.unrouted_count;
    }
    if (it->second.total_count == 0) {
        zlink_assert (it->second.unrouted_count == 0);
        counts.erase (it);
    }
}

void unlink_outstanding_locked (
  zlink::socket_completion::queue_state_t *state_,
  zlink::socket_completion::reservation_t *node_)
{
    if (node_->outstanding_previous)
        node_->outstanding_previous->outstanding_next =
          node_->outstanding_next;
    else
        state_->outstanding_head = node_->outstanding_next;
    if (node_->outstanding_next)
        node_->outstanding_next->outstanding_previous =
          node_->outstanding_previous;
    node_->outstanding_previous = NULL;
    node_->outstanding_next = NULL;
    zlink_assert (state_->outstanding > 0);
    --state_->outstanding;
}

void destroy_outstanding_chain (
  zlink::socket_completion::reservation_t *head_)
{
    while (head_) {
        zlink::socket_completion::reservation_t *next =
          head_->outstanding_next;
        zlink::socket_completion::release_payload (&head_->completion);
        if (head_->heap_owned)
            delete head_;
        head_ = next;
    }
}

void destroy_cached_chain (zlink::socket_completion::reservation_t *head_)
{
    while (head_) {
        zlink::socket_completion::reservation_t *next = head_->ready_next;
        if (head_->heap_owned)
            delete head_;
        head_ = next;
    }
}

void reset_reservation (
  zlink::socket_completion::reservation_t *node_)
{
    memset (&node_->completion, 0, sizeof (node_->completion));
    node_->completion.struct_size = sizeof (node_->completion);
    node_->ready_next = NULL;
    node_->writable_wait_previous = NULL;
    node_->writable_wait_next = NULL;
    node_->rid_bucket_previous = NULL;
    node_->rid_bucket_next = NULL;
    node_->outstanding_previous = NULL;
    node_->outstanding_next = NULL;
    node_->ready = false;
    node_->writable_wait_list = NULL;
    node_->request_wait.clear ();
    node_->writable_bytes = 0;
    node_->correlation_claim_pipe = NULL;
}

zlink::socket_completion::reservation_t *recycle_reservation_locked (
  zlink::socket_completion::queue_state_t *state_,
  zlink::socket_completion::reservation_t *node_)
{
    reset_reservation (node_);
    if (state_->cached >= zlink::socket_completion::max_cached_reservations)
        return node_;
    node_->ready_next = state_->cached_head;
    state_->cached_head = node_;
    ++state_->cached;
    return NULL;
}

int acquire_reservation_locked (
  zlink::socket_completion::queue_state_t *state_,
  zlink_completion_kind_t kind_, void *user_context_,
  const zlink_routing_id_t *peer_rid_,
  zlink::socket_completion::reservation_t **reservation_out_,
  zlink_completion_id_t *completion_id_out_)
{
    if (state_->lifecycle_errno != 0) {
        errno = state_->lifecycle_errno;
        return -1;
    }
    if (state_->outstanding
        >= zlink::socket_completion::max_outstanding_completions) {
        errno = EAGAIN;
        return -1;
    }
    if (state_->next_id == 0) {
        errno = EOVERFLOW;
        return -1;
    }

    // Capacity and sequence exhaustion are contract outcomes, independent of
    // allocator state. Allocate only after those checks while retaining the
    // same mutex so the accepted reservation cannot race the 65,536 bound.
    zlink::socket_completion::reservation_t *node = state_->cached_head;
    if (node) {
        state_->cached_head = node->ready_next;
        --state_->cached;
    } else {
        node = new (std::nothrow) zlink::socket_completion::reservation_t ();
        if (!node) {
            errno = ENOMEM;
            return -1;
        }
    }

    node->completion.kind = kind_;
    node->completion.completion_id = state_->next_id++;
    node->completion.user_context = user_context_;
    if (peer_rid_)
        node->completion.peer_rid = *peer_rid_;
    node->outstanding_next = state_->outstanding_head;
    if (state_->outstanding_head)
        state_->outstanding_head->outstanding_previous = node;
    state_->outstanding_head = node;
    ++state_->outstanding;

    *reservation_out_ = node;
    *completion_id_out_ = node->completion.completion_id;
    errno = 0;
    return 0;
}

// Single insertion point for credit_waits and correlation_waits; keeps the
// per-pipe refusal counts and unrouted waiter count in sync with the FIFO.
int link_writable_wait_locked (
  zlink::socket_completion::queue_state_t *state_,
  zlink::socket_completion::writable_wait_list_t *list_,
  zlink::socket_completion::reservation_t *node_)
{
    zlink_assert (state_ && list_ && node_ && !node_->writable_wait_list);
    if (list_ == &state_->correlation_waits) {
        const bool unrouted = is_unrouted_waiter (node_);
        const zlink::socket_completion::request_writable_wait_t &wait =
          node_->request_wait;
        size_t updated = 0;
        try {
            for (; updated != wait.size (); ++updated) {
                const zlink::pipe_t *const pipe = wait[updated].first.get ();
                if (!pipe)
                    continue;
#ifdef ZLINK_BUILD_TESTS
                test_correlation_wait_pipe_ops.fetch_add (
                  1, std::memory_order_relaxed);
#endif
                correlation_wait_pipe_count_t &entry =
                  state_->correlation_wait_pipe_counts[pipe];
                ++entry.total_count;
                if (unrouted)
                    ++entry.unrouted_count;
            }
        } catch (const std::bad_alloc &) {
            for (size_t i = 0; i != updated; ++i) {
                const zlink::pipe_t *const pipe = wait[i].first.get ();
                if (!pipe)
                    continue;
                decrement_correlation_wait_pipe_count_locked (
                  state_, pipe, unrouted);
            }
            errno = ENOMEM;
            return -1;
        }
        if (unrouted)
            ++state_->unrouted_correlation_waits;
    } else if (list_ == &state_->credit_waits) {
        if (is_unrouted_waiter (node_)) {
            append_to_rid_bucket (&state_->credit_unrouted_waits, node_);
        } else {
            try {
                rid_bucket_t &bucket = state_->credit_rid_buckets[rid_key_t (
                  node_->completion.peer_rid)];
                append_to_rid_bucket (&bucket, node_);
            } catch (const std::bad_alloc &) {
                errno = ENOMEM;
                return -1;
            }
        }
    }

    node_->writable_wait_previous = list_->tail;
    node_->writable_wait_next = NULL;
    node_->writable_wait_list = list_;
    if (list_->tail)
        list_->tail->writable_wait_next = node_;
    else
        list_->head = node_;
    list_->tail = node_;
    list_->count.fetch_add (1, std::memory_order_seq_cst);
    // Dekker fence: pair with publish_writable_waiters() / notify_send_writable()
    // so a subsequent acquire room recheck (pipe_write.cpp:256-267) cannot be
    // reordered before the waiter count increment on weak memory models.
    std::atomic_thread_fence (std::memory_order_seq_cst);
    return 0;
}

// Single removal point for credit_waits and correlation_waits; decrements
// per-pipe refusal counts and erases entries whose count reaches zero.
void unlink_writable_wait_locked (
  zlink::socket_completion::queue_state_t *state_,
  zlink::socket_completion::reservation_t *node_)
{
    zlink::socket_completion::writable_wait_list_t *const list =
      node_->writable_wait_list;
    if (!list)
        return;

    if (list == &state_->correlation_waits) {
        const bool unrouted = is_unrouted_waiter (node_);
        if (unrouted) {
            zlink_assert (state_->unrouted_correlation_waits > 0);
            --state_->unrouted_correlation_waits;
        }
        const zlink::socket_completion::request_writable_wait_t &wait =
          node_->request_wait;
        for (size_t i = 0; i != wait.size (); ++i) {
            const zlink::pipe_t *const pipe = wait[i].first.get ();
            if (!pipe)
                continue;
#ifdef ZLINK_BUILD_TESTS
            test_correlation_wait_pipe_ops.fetch_add (
              1, std::memory_order_relaxed);
#endif
            decrement_correlation_wait_pipe_count_locked (
              state_, pipe, unrouted);
        }
    } else if (list == &state_->credit_waits) {
        if (is_unrouted_waiter (node_)) {
            remove_from_rid_bucket (&state_->credit_unrouted_waits, node_);
        } else {
            const rid_bucket_map_t::iterator it =
              state_->credit_rid_buckets.find (
                rid_key_t (node_->completion.peer_rid));
            zlink_assert (it != state_->credit_rid_buckets.end ());
            remove_from_rid_bucket (&it->second, node_);
            if (!it->second.head)
                state_->credit_rid_buckets.erase (it);
        }
    }

    if (node_->writable_wait_previous)
        node_->writable_wait_previous->writable_wait_next =
          node_->writable_wait_next;
    else
        list->head = node_->writable_wait_next;
    if (node_->writable_wait_next)
        node_->writable_wait_next->writable_wait_previous =
          node_->writable_wait_previous;
    if (list->tail == node_)
        list->tail = node_->writable_wait_previous;
    node_->writable_wait_previous = NULL;
    node_->writable_wait_next = NULL;
    node_->writable_wait_list = NULL;
    const size_t previous_count =
      list->count.fetch_sub (1, std::memory_order_release);
    zlink_assert (previous_count > 0);
}

bool request_correlation_released (const zlink::socket_completion::reservation_t *reservation_)
{
    for (zlink::socket_completion::request_writable_wait_t::const_iterator it =
           reservation_->request_wait.begin ();
         it != reservation_->request_wait.end (); ++it) {
        if (it->first->request_correlation_release_epoch () != it->second)
            return true;
    }
    return false;
}

bool request_wait_contains_pipe (const zlink::socket_completion::reservation_t *reservation_,
                                 const zlink::pipe_t *pipe_)
{
    for (zlink::socket_completion::request_writable_wait_t::const_iterator it =
           reservation_->request_wait.begin ();
         it != reservation_->request_wait.end (); ++it) {
        if (it->first.get () == pipe_)
            return true;
    }
    return false;
}

void finish_writable_wait_locked (zlink::socket_completion::queue_state_t *state_,
                                  zlink::socket_completion::reservation_t *current_,
                                  zlink_send_complete_result_t result_,
                                  int terminal_errno_);

typedef zlink::socket_completion::queue_state_t::writable_claim_t
  writable_claim_t;

bool same_target (const zlink_routing_id_t &a_, const zlink_routing_id_t &b_)
{
    return a_.size == b_.size
           && (a_.size == 0 || memcmp (a_.data, b_.data, a_.size) == 0);
}

writable_claim_t *find_writable_claim_locked (
  zlink::socket_completion::queue_state_t *state_,
  const zlink_routing_id_t &target_)
{
    for (size_t i = 0; i != state_->writable_claims.size (); ++i)
        if (same_target (state_->writable_claims[i].target, target_))
            return &state_->writable_claims[i];
    return NULL;
}

writable_claim_t *writable_claim_locked (
  zlink::socket_completion::queue_state_t *state_,
  const zlink_routing_id_t &target_)
{
    writable_claim_t *const found = find_writable_claim_locked (state_, target_);
    if (found)
        return found;
    writable_claim_t claim;
    memset (&claim, 0, sizeof (claim));
    claim.target = target_;
    state_->writable_claims.push_back (claim);
    return &state_->writable_claims.back ();
}

typedef zlink::socket_completion::queue_state_t::correlation_claim_t
  correlation_claim_t;

correlation_claim_t *correlation_claim_locked (
  zlink::socket_completion::queue_state_t *state_, const zlink::pipe_t *pipe_,
  bool create_)
{
    for (size_t i = 0; i != state_->correlation_claims.size (); ++i)
        if (state_->correlation_claims[i].pipe == pipe_)
            return &state_->correlation_claims[i];
    if (!create_)
        return NULL;
    correlation_claim_t claim;
    memset (&claim, 0, sizeof (claim));
    claim.pipe = pipe_;
    state_->correlation_claims.push_back (claim);
    return &state_->correlation_claims.back ();
}

// The released route of a correlation token that names pipe_, or NULL.
// Sets *refers_pipe_out_ when pipe_ appears in reservation_->request_wait.
zlink::pipe_t *released_correlation_pipe (
  const zlink::socket_completion::reservation_t *reservation_,
  const zlink::pipe_t *pipe_,
  bool *refers_pipe_out_)
{
    bool refers = false;
    zlink::pipe_t *released = NULL;
    for (zlink::socket_completion::request_writable_wait_t::const_iterator it =
           reservation_->request_wait.begin ();
         it != reservation_->request_wait.end (); ++it) {
        if (it->first.get () != pipe_)
            continue;
        refers = true;
        if (it->first->request_correlation_release_epoch () != it->second) {
            released = it->first.get ();
            break;
        }
    }
    if (refers_pipe_out_)
        *refers_pipe_out_ = refers;
    return released;
}

}

uint64_t zlink::socket_completion::record_bytes (const zlink_msg_t *parts_,
                                                size_t part_count_)
{
    uint64_t total = 0;
    for (size_t i = 0; i != part_count_; ++i) {
        const msg_t *const part = reinterpret_cast<const msg_t *> (&parts_[i]);
        // Submit validation owns invalid parts; they size nothing here.
        if (!part->check ())
            continue;
        const uint64_t frame = pipe_t::frame_accounted_bytes (part);
        total = UINT64_MAX - total > frame ? total + frame : UINT64_MAX;
    }
    return total;
}

zlink::socket_completion::reservation_t::reservation_t () :
    ready_next (NULL),
    writable_wait_previous (NULL),
    writable_wait_next (NULL),
    rid_bucket_previous (NULL),
    rid_bucket_next (NULL),
    outstanding_previous (NULL),
    outstanding_next (NULL),
    ready (false),
    writable_wait_list (NULL),
    heap_owned (true),
    writable_bytes (0),
    correlation_claim_pipe (NULL)
{
    memset (&completion, 0, sizeof (completion));
    completion.struct_size = sizeof (completion);
}

zlink::socket_completion::writable_wait_list_t::writable_wait_list_t () :
    head (NULL), tail (NULL), count (0)
{
}

zlink::socket_completion::queue_state_t::queue_state_t () :
    ready_head (NULL),
    ready_tail (NULL),
    outstanding_head (NULL),
    cached_head (NULL),
    outstanding (0),
    cached (0),
    next_id (1),
    lifecycle_errno (0),
    lifecycle_closed (false),
    ready_available (false),
    ready_writable_count (0),
    unrouted_correlation_waits (0),
    writable_recheck_pending (false)
{
    for (size_t i = 0; i != inline_cached_reservations; ++i) {
        inline_cache[i].heap_owned = false;
        inline_cache[i].ready_next = cached_head;
        cached_head = &inline_cache[i];
        ++cached;
    }
}

zlink::socket_completion::queue_state_t::~queue_state_t ()
{
    destroy_outstanding_chain (outstanding_head);
    destroy_cached_chain (cached_head);
}

int zlink::socket_completion::reserve (
  queue_state_t *state_, zlink_completion_kind_t kind_, void *user_context_,
  const zlink_routing_id_t *peer_rid_, reservation_t **reservation_out_,
  zlink_completion_id_t *completion_id_out_)
{
    if (!state_ || !reservation_out_ || !completion_id_out_) {
        errno = EFAULT;
        return -1;
    }
    *reservation_out_ = NULL;
    *completion_id_out_ = 0;

    std::lock_guard<std::mutex> lock (state_->mutex);
    return acquire_reservation_locked (state_, kind_, user_context_, peer_rid_,
                                       reservation_out_, completion_id_out_);
}

int zlink::socket_completion::reserve_writable_wait (queue_state_t *state_,
                                                     void *user_context_,
                                                     const zlink_routing_id_t *peer_rid_,
                                                     reservation_t **reservation_out_,
                                                     zlink_completion_id_t *completion_id_out_,
                                                     request_writable_wait_t *request_wait_,
                                                     bool *published_out_,
                                                     uint64_t record_bytes_)
{
    if (published_out_)
        *published_out_ = false;
    if (!state_ || !reservation_out_ || !completion_id_out_) {
        errno = EFAULT;
        return -1;
    }
    *reservation_out_ = NULL;
    *completion_id_out_ = 0;

    std::unique_lock<std::mutex> lock (state_->mutex);
    if (acquire_reservation_locked (
          state_, ZLINK_COMPLETION_WRITABLE, user_context_, peer_rid_,
          reservation_out_, completion_id_out_)
        != 0) {
        return -1;
    }

    reservation_t *const node = *reservation_out_;
    if (request_wait_)
        node->request_wait.swap (*request_wait_);
    node->writable_bytes = record_bytes_;
    // Unrouted (DEALER) REQUEST wait tokens wait on the request candidate set
    // (ROUTER peers with both write room and correlation room), never on
    // socket-wide send credit (which includes non-ROUTER peers and
    // correlation-saturated ROUTERs). Ordinary SEND passes request_wait_ == NULL;
    // routed ROUTER REQUEST passes peer_rid_ != NULL.
    const bool dealer_request_wait = !peer_rid_ && request_wait_ != NULL;
    writable_wait_list_t *const list = dealer_request_wait || !node->request_wait.empty ()
                                         ? &state_->correlation_waits
                                         : &state_->credit_waits;
    if (link_writable_wait_locked (state_, list, node) != 0) {
        const int link_errno = errno;
        if (request_wait_)
            node->request_wait.swap (*request_wait_);
        unlink_outstanding_locked (state_, node);
        reservation_t *const node_to_delete =
          recycle_reservation_locked (state_, node);
        lock.unlock ();
        delete node_to_delete;
        *reservation_out_ = NULL;
        *completion_id_out_ = 0;
        errno = link_errno;
        return -1;
    }
    std::atomic_thread_fence (std::memory_order_seq_cst);
    // Check only this token while the queue mutex still owns its lifetime.
    // An earlier release is observed here; a later publisher finds the linked
    // token under the same mutex. No dequeue can recycle it during the check.
    if (request_correlation_released (node)) {
        finish_writable_wait_locked (state_, node, ZLINK_SEND_ADMITTED, 0);
        state_->changed.notify_all ();
        if (published_out_)
            *published_out_ = true;
    }
    return 0;
}

void zlink::socket_completion::release (queue_state_t *state_,
                                        reservation_t *reservation_)
{
    if (!state_ || !reservation_)
        return;
    {
        std::lock_guard<std::mutex> lock (state_->mutex);
        if (reservation_->ready)
            return;
        unlink_writable_wait_locked (state_, reservation_);
        unlink_outstanding_locked (state_, reservation_);
    }

    // Closing a message may invoke an application-owned free callback. Keep
    // that callback outside the queue mutex so it can safely re-enter public
    // completion APIs. The socket operation still owns the detached node.
    release_payload (&reservation_->completion);
    reservation_t *node_to_delete = NULL;
    {
        std::lock_guard<std::mutex> lock (state_->mutex);
        node_to_delete = recycle_reservation_locked (state_, reservation_);
    }
    delete node_to_delete;
}

namespace
{
bool append_ready_locked (
  zlink::socket_completion::queue_state_t *state_,
  zlink::socket_completion::reservation_t *reservation_)
{
    const bool was_empty = state_->ready_head == NULL;
    reservation_->ready = true;
    reservation_->ready_next = NULL;
    if (state_->ready_tail)
        state_->ready_tail->ready_next = reservation_;
    else
        state_->ready_head = reservation_;
    state_->ready_tail = reservation_;
    if (reservation_->completion.kind == ZLINK_COMPLETION_WRITABLE)
        state_->ready_writable_count.fetch_add (1,
                                                std::memory_order_release);
    if (was_empty)
        state_->ready_available.store (true, std::memory_order_release);
    return was_empty;
}

bool writable_target_matches (
  const zlink::socket_completion::reservation_t *reservation_,
  const zlink_routing_id_t *target_rid_or_null_)
{
    const zlink_routing_id_t &reserved = reservation_->completion.peer_rid;
    if (!target_rid_or_null_)
        return reserved.size == 0;
    return reserved.size == target_rid_or_null_->size
           && (reserved.size == 0
               || memcmp (reserved.data, target_rid_or_null_->data,
                          reserved.size)
                    == 0);
}

int enqueue_ready (zlink::socket_completion::queue_state_t *state_,
                   zlink::socket_completion::reservation_t *reservation_,
                   bool *became_ready_out_)
{
    if (!state_ || !reservation_) {
        errno = EFAULT;
        return -1;
    }
    std::lock_guard<std::mutex> lock (state_->mutex);
    if (state_->lifecycle_errno != 0) {
        errno = state_->lifecycle_errno;
        return -1;
    }
    if (reservation_->ready) {
        errno = EALREADY;
        return -1;
    }
    const bool became_ready = append_ready_locked (state_, reservation_);
    if (became_ready_out_)
        *became_ready_out_ = became_ready;
    state_->changed.notify_all ();
    errno = 0;
    return 0;
}

void finish_writable_wait_locked (
  zlink::socket_completion::queue_state_t *state_,
  zlink::socket_completion::reservation_t *current_,
  zlink_send_complete_result_t result_, int terminal_errno_)
{
    unlink_writable_wait_locked (state_, current_);
    current_->request_wait.clear ();
    if (result_ == ZLINK_SEND_ADMITTED && !current_->correlation_claim_pipe)
        writable_claim_locked (state_, current_->completion.peer_rid)
          ->unreceived_bytes += current_->writable_bytes;
    current_->completion.send_result = result_;
    current_->completion.send_terminal_errno = terminal_errno_;
    append_ready_locked (state_, current_);
}
}

int zlink::socket_completion::publish_writable_waiters (
  queue_state_t *state_, const zlink_routing_id_t *target_rid_or_null_,
  zlink_send_complete_result_t result_, int terminal_errno_,
  bool correlation_released_, uint64_t room_bytes_)
{
    if (!state_) {
        errno = EFAULT;
        return -1;
    }

    const bool need_credit =
      result_ != ZLINK_SEND_ADMITTED || !correlation_released_;
    const bool need_correlation =
      result_ != ZLINK_SEND_ADMITTED || correlation_released_;
    // Dekker fence: ensure prior room publication (pipe_transport.cpp:137) is
    // visible before the lock-free 0-waiter count check.
    std::atomic_thread_fence (std::memory_order_seq_cst);
    if (!state_->lifecycle_closed.load (std::memory_order_acquire)
        && (!need_credit
            || state_->credit_waits.count.load (std::memory_order_seq_cst)
                 == 0)
        && (!need_correlation
            || state_->correlation_waits.count.load (std::memory_order_seq_cst)
                 == 0)) {
        errno = 0;
        return 0;
    }

    std::lock_guard<std::mutex> lock (state_->mutex);
    if (state_->lifecycle_errno != 0) {
        errno = state_->lifecycle_errno;
        return -1;
    }
    // Only a credit publication is limited by room. Correlation return and
    // terminal results finish every matching token.
    uint64_t budget = UINT64_MAX;
    if (result_ == ZLINK_SEND_ADMITTED && !correlation_released_
        && room_bytes_ != UINT64_MAX) {
        zlink_routing_id_t target;
        memset (&target, 0, sizeof (target));
        if (target_rid_or_null_)
            target = *target_rid_or_null_;
        const writable_claim_t *const claim =
          find_writable_claim_locked (state_, target);
        const uint64_t claimed = claim ? claim->unreceived_bytes : 0;
        budget = room_bytes_ > claimed ? room_bytes_ - claimed : 0;
    }
    // Credit wakes only credit waiters (O(1) target bucket lookup) and a
    // correlation release only correlation waiters; a terminal result ends
    // every token of the target across both sets.
    int published = 0;
    uint64_t woken_bytes = 0;
    if (need_credit) {
        rid_bucket_t *const bucket =
          find_credit_bucket_locked (state_, target_rid_or_null_);
        if (bucket) {
            reservation_t *current = bucket->head;
            while (current && woken_bytes < budget) {
                reservation_t *const next = current->rid_bucket_next;
                if (budget != UINT64_MAX)
                    woken_bytes += current->writable_bytes;
                finish_writable_wait_locked (state_, current, result_,
                                             terminal_errno_);
                ++published;
                current = next;
            }
        }
    }
    if (need_correlation) {
        reservation_t *current = state_->correlation_waits.head;
        while (current && woken_bytes < budget) {
            reservation_t *const next = current->writable_wait_next;
            const bool matches = result_ == ZLINK_SEND_ADMITTED && correlation_released_
                                   ? request_correlation_released (current)
                                   : writable_target_matches (current, target_rid_or_null_);
            if (matches) {
                if (budget != UINT64_MAX)
                    woken_bytes += current->writable_bytes;
                finish_writable_wait_locked (state_, current, result_, terminal_errno_);
                ++published;
            }
            current = next;
        }
    }

    if (published != 0)
        state_->changed.notify_all ();
    errno = 0;
    return published;
}

int zlink::socket_completion::publish_correlation_waiters_for_other_pipe (
  queue_state_t *state_, const correlation_room_t &corr_room_, uint64_t write_room_bytes_)
{
    if (!state_ || !corr_room_.route) {
        errno = EFAULT;
        return -1;
    }
    if (write_room_bytes_ == 0 || corr_room_.count == 0) {
        errno = 0;
        return 0;
    }

    std::lock_guard<std::mutex> lock (state_->mutex);
    if (state_->lifecycle_errno != 0) {
        errno = state_->lifecycle_errno;
        return -1;
    }

    size_t remaining_eligible =
      eligible_other_pipe_waiter_count_locked (state_, corr_room_.route);
    if (remaining_eligible == 0) {
        errno = 0;
        return 0;
    }

    uint64_t count_room = corr_room_.count;
    uint64_t work_room = corr_room_.work;
    bool empty = corr_room_.empty;
    uint64_t write_budget = write_room_bytes_;
    const correlation_claim_t *const existing_claim =
      correlation_claim_locked (state_, corr_room_.route, false);
    if (existing_claim) {
        count_room = count_room > existing_claim->unreceived_count
                       ? count_room - existing_claim->unreceived_count
                       : 0;
        work_room = work_room > existing_claim->unreceived_work
                      ? work_room - existing_claim->unreceived_work
                      : 0;
        empty = empty && existing_claim->unreceived_count == 0;
        if (write_budget != UINT64_MAX)
            write_budget = write_budget > existing_claim->unreceived_bytes
                             ? write_budget - existing_claim->unreceived_bytes
                             : 0;
    }

    int published = 0;
    uint64_t woken_bytes = 0;
    for (reservation_t *current = state_->correlation_waits.head;
         current && remaining_eligible != 0 && count_room != 0
         && woken_bytes < write_budget;) {
#ifdef ZLINK_BUILD_TESTS
        test_other_pipe_waiter_visits.fetch_add (1, std::memory_order_relaxed);
#endif
        reservation_t *const next = current->writable_wait_next;
        if (writable_target_matches (current, NULL)
            && !request_wait_contains_pipe (current, corr_room_.route)) {
            const uint64_t charge =
              transport_pair_policy::request_correlation_work_charge (current->writable_bytes);
            if (charge > work_room && !(empty && published == 0))
                break;
            --remaining_eligible;
            --count_room;
            work_room = work_room > charge ? work_room - charge : 0;
            if (write_budget != UINT64_MAX)
                woken_bytes += current->writable_bytes;
            correlation_claim_t *const route_claim =
              correlation_claim_locked (state_, corr_room_.route, true);
            ++route_claim->unreceived_count;
            route_claim->unreceived_work += charge;
            route_claim->unreceived_bytes += current->writable_bytes;
            current->correlation_claim_pipe = corr_room_.route;
            finish_writable_wait_locked (state_, current, ZLINK_SEND_ADMITTED, 0);
            ++published;
        }
        current = next;
    }

    if (published != 0)
        state_->changed.notify_all ();
    errno = 0;
    return published;
}

int zlink::socket_completion::publish_correlation_waiters (
  queue_state_t *state_, const correlation_room_t &room_)
{
    if (!state_) {
        errno = EFAULT;
        return -1;
    }
    std::lock_guard<std::mutex> lock (state_->mutex);
    if (state_->lifecycle_errno != 0) {
        errno = state_->lifecycle_errno;
        return -1;
    }
    size_t remaining_for_route =
      correlation_wait_pipe_total_count_locked (state_, room_.route);
    if (remaining_for_route == 0) {
        errno = 0;
        return 0;
    }
    uint64_t count_room = room_.count;
    uint64_t work_room = room_.work;
    bool empty = room_.empty;
    const correlation_claim_t *const claim =
      correlation_claim_locked (state_, room_.route, false);
    if (claim) {
        count_room = count_room > claim->unreceived_count
                       ? count_room - claim->unreceived_count
                       : 0;
        work_room = work_room > claim->unreceived_work
                      ? work_room - claim->unreceived_work
                      : 0;
        empty = empty && claim->unreceived_count == 0;
    }
    int woken = 0;
    for (reservation_t *node = state_->correlation_waits.head;
         node && remaining_for_route != 0 && count_room != 0;) {
#ifdef ZLINK_BUILD_TESTS
        test_correlation_waiter_visits.fetch_add (1, std::memory_order_relaxed);
#endif
        reservation_t *const next = node->writable_wait_next;
        bool refers_route = false;
        pipe_t *const route =
          released_correlation_pipe (node, room_.route, &refers_route);
        if (refers_route)
            --remaining_for_route;
        if (route) {
            const uint64_t charge =
              transport_pair_policy::request_correlation_work_charge (
                node->writable_bytes);
            // Same predicate as try_reserve_request_correlation: the empty
            // route admits one request above the work budget.
            if (charge > work_room && !(empty && woken == 0))
                break;
            --count_room;
            work_room = work_room > charge ? work_room - charge : 0;
            correlation_claim_t *const route_claim =
              correlation_claim_locked (state_, route, true);
            ++route_claim->unreceived_count;
            route_claim->unreceived_work += charge;
            route_claim->unreceived_bytes += node->writable_bytes;
            node->correlation_claim_pipe = route;
            finish_writable_wait_locked (state_, node, ZLINK_SEND_ADMITTED, 0);
            ++woken;
        }
        node = next;
    }
    if (woken != 0)
        state_->changed.notify_all ();
    errno = 0;
    return woken;
}

std::shared_ptr<zlink::pipe_t> zlink::socket_completion::retain_correlation_route (
  queue_state_t *state_, const pipe_t *route_)
{
    if (!state_ || !route_)
        return std::shared_ptr<pipe_t> ();
    std::lock_guard<std::mutex> lock (state_->mutex);
    if (correlation_wait_pipe_total_count_locked (state_, route_) == 0)
        return std::shared_ptr<pipe_t> ();
    for (const reservation_t *node = state_->correlation_waits.head; node;
         node = node->writable_wait_next)
        for (request_writable_wait_t::const_iterator it =
               node->request_wait.begin ();
             it != node->request_wait.end (); ++it)
            if (it->first.get () == route_)
                return it->first;
    return std::shared_ptr<pipe_t> ();
}

int zlink::socket_completion::publish_request (
  queue_state_t *state_, reservation_t *reservation_,
  zlink_request_result_t result_, zlink_msg_t *parts_, size_t part_count_,
  bool *became_ready_out_)
{
    if (became_ready_out_)
        *became_ready_out_ = false;
    if (!reservation_ || (!parts_ && part_count_ != 0)) {
        errno = EFAULT;
        return -1;
    }
    reservation_->completion.request_result = result_;
    reservation_->completion.reply_parts = parts_;
    reservation_->completion.reply_part_count = part_count_;
    return enqueue_ready (state_, reservation_, became_ready_out_);
}

int zlink::socket_completion::recv (queue_state_t *state_,
                                    zlink_completion_t *completion_out_,
                                    zlink_recv_flags_t flags_, int timeout_ms_)
{
    if (!state_ || !completion_out_) {
        errno = EFAULT;
        return -1;
    }

    std::unique_lock<std::mutex> lock (state_->mutex);
    if (!state_->ready_head && state_->lifecycle_errno == 0
        && flags_ != ZLINK_RECV_FLAGS_DONTWAIT && timeout_ms_ != 0) {
        if (timeout_ms_ < 0) {
            state_->changed.wait (lock, [state_] {
                return state_->ready_head != NULL
                       || state_->lifecycle_errno != 0;
            });
        } else {
            state_->changed.wait_for (
              lock, std::chrono::milliseconds (timeout_ms_), [state_] {
                  return state_->ready_head != NULL
                         || state_->lifecycle_errno != 0;
              });
        }
    }

    if (!state_->ready_head) {
        errno = state_->lifecycle_errno != 0 ? state_->lifecycle_errno : EAGAIN;
        return -1;
    }

    reservation_t *node = state_->ready_head;
    state_->ready_head = node->ready_next;
    if (!state_->ready_head) {
        state_->ready_tail = NULL;
        state_->ready_available.store (false, std::memory_order_release);
    }
    node->ready_next = NULL;
    if (node->completion.kind == ZLINK_COMPLETION_WRITABLE) {
        const size_t previous_count = state_->ready_writable_count.fetch_sub (
          1, std::memory_order_release);
        zlink_assert (previous_count > 0);
        if (node->completion.send_result == ZLINK_SEND_ADMITTED
            && node->correlation_claim_pipe) {
            correlation_claim_t *const claim = correlation_claim_locked (
              state_, node->correlation_claim_pipe, true);
            const uint64_t charge =
              transport_pair_policy::request_correlation_work_charge (
                node->writable_bytes);
            if (claim->unreceived_count != 0)
                --claim->unreceived_count;
            claim->unreceived_work = claim->unreceived_work > charge
                                       ? claim->unreceived_work - charge
                                       : 0;
            claim->unreceived_bytes = claim->unreceived_bytes > node->writable_bytes
                                        ? claim->unreceived_bytes - node->writable_bytes
                                        : 0;
            claim->recheck_at_no_data = true;
            state_->writable_recheck_pending.store (
              true, std::memory_order_release);
        } else if (node->completion.send_result == ZLINK_SEND_ADMITTED) {
            writable_claim_t *const claim =
              writable_claim_locked (state_, node->completion.peer_rid);
            const uint64_t bytes = node->writable_bytes;
            claim->unreceived_bytes = claim->unreceived_bytes > bytes
                                        ? claim->unreceived_bytes - bytes
                                        : 0;
            claim->recheck_at_no_data = true;
            state_->writable_recheck_pending.store (
              true, std::memory_order_release);
        }
    }
    unlink_outstanding_locked (state_, node);

    *completion_out_ = node->completion;
    node->completion.reply_parts = NULL;
    node->completion.reply_part_count = 0;
    reservation_t *node_to_delete =
      recycle_reservation_locked (state_, node);
    lock.unlock ();
    delete node_to_delete;
    errno = 0;
    return 0;
}

size_t zlink::socket_completion::take_writable_recheck_targets (
  queue_state_t *state_, std::vector<zlink_routing_id_t> *targets_out_,
  std::vector<const pipe_t *> *correlation_pipes_out_)
{
    targets_out_->clear ();
    correlation_pipes_out_->clear ();
    if (!state_
        || !state_->writable_recheck_pending.load (std::memory_order_acquire))
        return 0;
    std::lock_guard<std::mutex> lock (state_->mutex);
    state_->writable_recheck_pending.store (false, std::memory_order_relaxed);
    std::vector<writable_claim_t> &claims = state_->writable_claims;
    for (size_t i = 0; i != claims.size ();) {
        if (claims[i].recheck_at_no_data) {
            targets_out_->push_back (claims[i].target);
            claims[i].recheck_at_no_data = false;
        }
        if (claims[i].unreceived_bytes == 0) {
            claims[i] = claims.back ();
            claims.pop_back ();
        } else
            ++i;
    }
    std::vector<correlation_claim_t> &routes = state_->correlation_claims;
    for (size_t i = 0; i != routes.size ();) {
        if (routes[i].recheck_at_no_data) {
            correlation_pipes_out_->push_back (routes[i].pipe);
            routes[i].recheck_at_no_data = false;
        }
        if (routes[i].unreceived_count == 0) {
            routes[i] = routes.back ();
            routes.pop_back ();
        } else
            ++i;
    }
    return targets_out_->size () + correlation_pipes_out_->size ();
}

bool zlink::socket_completion::has_ready (queue_state_t *state_)
{
    if (!state_)
        return false;
    return state_->ready_available.load (std::memory_order_acquire);
}

bool zlink::socket_completion::has_ready_writable (queue_state_t *state_)
{
    if (!state_)
        return false;
    return state_->ready_writable_count.load (std::memory_order_acquire) != 0;
}

bool zlink::socket_completion::has_writable_wait (queue_state_t *state_)
{
    if (!state_)
        return false;
    return state_->credit_waits.count.load (std::memory_order_acquire) != 0
           || state_->correlation_waits.count.load (std::memory_order_acquire) != 0;
}

bool zlink::socket_completion::has_credit_writable_wait (queue_state_t *state_)
{
    if (!state_)
        return false;
    return state_->credit_waits.count.load (std::memory_order_acquire) != 0;
}

bool zlink::socket_completion::has_correlation_writable_wait (queue_state_t *state_)
{
    if (!state_)
        return false;
    return state_->correlation_waits.count.load (std::memory_order_acquire) != 0;
}

bool zlink::socket_completion::has_correlation_writable_wait_for_other_pipe (
  queue_state_t *state_, const pipe_t *route_)
{
    if (!state_ || !route_
        || state_->correlation_waits.count.load (std::memory_order_acquire)
             == 0)
        return false;
    std::lock_guard<std::mutex> lock (state_->mutex);
    return eligible_other_pipe_waiter_count_locked (state_, route_) != 0;
}

bool zlink::socket_completion::has_correlation_writable_wait_for_route (
  queue_state_t *state_, const pipe_t *route_)
{
    if (!state_ || !route_
        || state_->correlation_waits.count.load (std::memory_order_acquire)
             == 0)
        return false;
    std::lock_guard<std::mutex> lock (state_->mutex);
    return correlation_wait_pipe_total_count_locked (state_, route_) != 0;
}

#ifdef ZLINK_BUILD_TESTS
bool zlink::socket_completion::queue_state_t::correlation_wait_pipe_equal_t::
operator() (const pipe_t *lhs_, const pipe_t *rhs_) const
{
    test_correlation_wait_pipe_ops.fetch_add (1, std::memory_order_relaxed);
    return lhs_ == rhs_;
}

void zlink::socket_completion::test_reset_correlation_waiter_scan_counts ()
{
    test_other_pipe_waiter_visits.store (0, std::memory_order_relaxed);
    test_correlation_waiter_visits.store (0, std::memory_order_relaxed);
    test_correlation_wait_pipe_ops.store (0, std::memory_order_relaxed);
}

uint64_t zlink::socket_completion::test_other_pipe_waiter_visit_count ()
{
    return test_other_pipe_waiter_visits.load (std::memory_order_relaxed);
}

uint64_t zlink::socket_completion::test_correlation_waiter_visit_count ()
{
    return test_correlation_waiter_visits.load (std::memory_order_relaxed);
}

uint64_t zlink::socket_completion::test_correlation_wait_pipe_op_count ()
{
    return test_correlation_wait_pipe_ops.load (std::memory_order_relaxed);
}
#endif

size_t zlink::socket_completion::outstanding (queue_state_t *state_)
{
    if (!state_)
        return 0;
    std::lock_guard<std::mutex> lock (state_->mutex);
    return state_->outstanding;
}

void zlink::socket_completion::close (queue_state_t *state_,
                                      int lifecycle_errno_)
{
    if (!state_)
        return;
    {
        std::lock_guard<std::mutex> lock (state_->mutex);
        if (state_->lifecycle_errno == 0) {
            state_->lifecycle_errno = lifecycle_errno_;
            state_->lifecycle_closed.store (true, std::memory_order_release);
        }

        writable_wait_list_t *const lists[] = {&state_->credit_waits, &state_->correlation_waits};
        for (size_t i = 0; i != sizeof (lists) / sizeof (lists[0]); ++i) {
            while (reservation_t *const waiter = lists[i]->head) {
                unlink_writable_wait_locked (state_, waiter);
                waiter->request_wait.clear ();
                append_ready_locked (state_, waiter);
            }
        }
        zlink_assert (state_->unrouted_correlation_waits == 0);
        zlink_assert (state_->correlation_wait_pipe_counts.empty ());
        zlink_assert (state_->credit_unrouted_waits.head == NULL);
        zlink_assert (state_->credit_unrouted_waits.tail == NULL);
        zlink_assert (state_->credit_rid_buckets.empty ());

        // Close drops public delivery, but keeps reservation nodes alive until
        // their in-flight resolver releases them or the socket is destroyed.
        // This avoids freeing a node held by an admission attempt that lost the
        // close race after the lifecycle gate was sealed.
        state_->ready_head = NULL;
        state_->ready_tail = NULL;
        state_->ready_available.store (false, std::memory_order_release);
        state_->ready_writable_count.store (0, std::memory_order_release);
        state_->writable_claims.clear ();
        state_->correlation_claims.clear ();
        state_->writable_recheck_pending.store (false,
                                                std::memory_order_release);
        state_->changed.notify_all ();
    }
}
