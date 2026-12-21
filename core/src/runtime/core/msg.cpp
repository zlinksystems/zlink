/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"
#include "utils/compat.hpp"
#include "utils/macros.hpp"
#include "core/msg.hpp"

#include <string.h>
#include <stdlib.h>
#include <stddef.h>
#if defined(_WIN32)
#include <malloc.h>
#endif
#include <algorithm>
#include <atomic>
#include <limits>
#include <new>

#include "utils/stdint.hpp"
#include "utils/likely.hpp"
#include "utils/err.hpp"
#include "utils/env.hpp"

//  Check whether the sizes of public representation of the message (zlink_msg_t)
//  and private representation of the message (zlink::msg_t) match.

typedef char zlink_msg_size_check[2 * ((sizeof (zlink::msg_t) == sizeof (zlink_msg_t)) != 0) - 1];

namespace
{
const size_t large_content_reuse_bytes_per_thread = 4 * 1024 * 1024;
const size_t large_content_remote_batch_bytes = 64 * 1024;
const size_t large_content_tiny_buckets = 4;    // 64..256 B, step 64 B
const size_t large_content_small_buckets = 15;  // 512..4096 B, step 256 B
const size_t large_content_medium_buckets = 12; // 5120..16384 B, step 1024 B
const size_t large_content_large_buckets = 8;   // 32 KB..4 MB, power of 2
const size_t large_content_bucket_count = large_content_tiny_buckets + large_content_small_buckets
                                          + large_content_medium_buckets
                                          + large_content_large_buckets;
const uintptr_t large_content_closed_sentinel = static_cast<uintptr_t> (1);

thread_local bool large_content_shard_closed = false;
thread_local bool remote_batch_cache_closed = false;

struct large_content_shard_t;

struct large_content_block_t
{
    large_content_shard_t *owner;
    large_content_block_t *next;
    size_t capacity;
    size_t bucket;
    alignas (16) zlink::msg_t::content_t content;
};

struct large_content_shard_t
{
    //  Owner-only fields.
    large_content_block_t *local_heads[large_content_bucket_count] = {};
    size_t local_bytes = 0;

#ifdef ZLINK_BUILD_TESTS
    size_t reuse_hits = 0;
    size_t max_search = 0;
#endif

    //  Remote shared fields on separate 64 B cache lines to avoid false sharing.
    alignas (64) std::atomic<uintptr_t> remote_heads[large_content_bucket_count];

    alignas (64) std::atomic<int64_t> remote_bytes{0};

    //  1 for the owning thread's holder, plus 1 for each live block owned here.
    alignas (64) std::atomic<size_t> refcount{1};

    large_content_shard_t ()
    {
        for (size_t i = 0; i < large_content_bucket_count; ++i)
            remote_heads[i].store (0, std::memory_order_relaxed);
    }
};

struct large_content_bucket_info_t
{
    size_t bucket;
    size_t capacity;
};

//  Maps a requested payload size to a reusable bucket.
//  - size_ <= 256: 64 B step (4 buckets: 64..256)
//  - 256 < size_ <= 4096: 256 B step (15 buckets: 512..4096)
//  - 4096 < size_ <= 16384: 1024 B step (12 buckets: 5120..16384)
//  - 16384 < size_ <= 4 MB: power-of-two (8 buckets: 32 KB..4 MB)
//  Returns false when sizeof(large_content_block_t) + capacity > 4 MB
//  (caller must bypass the pool with owner = nullptr).
bool large_content_bucket (size_t size_, large_content_bucket_info_t *out_)
{
    size_t bucket = 0;
    size_t capacity = 0;
    if (size_ <= 256) {
        const size_t idx = size_ == 0 ? 0 : (size_ - 1) >> 6;
        bucket = idx;
        capacity = (idx + 1) << 6;
    } else if (size_ <= 4096) {
        const size_t idx = (size_ - 256 - 1) >> 8;
        bucket = large_content_tiny_buckets + idx;
        capacity = 256 + ((idx + 1) << 8);
    } else if (size_ <= 16384) {
        const size_t idx = (size_ - 4096 - 1) >> 10;
        bucket = large_content_tiny_buckets + large_content_small_buckets + idx;
        capacity = 4096 + ((idx + 1) << 10);
    } else if (size_ <= large_content_reuse_bytes_per_thread) {
        const size_t shifted = size_ - 1;
#if defined(__GNUC__) || defined(__clang__)
        const size_t log2_floor =
          std::numeric_limits<unsigned long long>::digits - 1
          - __builtin_clzll (static_cast<unsigned long long> (shifted));
#else
        size_t log2_floor = 0;
        size_t tmp = shifted;
        while (tmp > 1) {
            tmp >>= 1;
            ++log2_floor;
        }
#endif
        const size_t exp = log2_floor + 1;  // 15..22 for (16 KB, 4 MB]
        bucket = large_content_tiny_buckets + large_content_small_buckets
                 + large_content_medium_buckets + (exp - 15);
        capacity = static_cast<size_t> (1) << exp;
    } else {
        return false;
    }

    if (capacity > large_content_reuse_bytes_per_thread
        || sizeof (large_content_block_t)
             > large_content_reuse_bytes_per_thread - capacity) {
        return false;
    }

    if (out_) {
        out_->bucket = bucket;
        out_->capacity = capacity;
    }
    return true;
}

large_content_block_t *block_from_content (zlink::msg_t::content_t *content_)
{
    return reinterpret_cast<large_content_block_t *> (
      reinterpret_cast<unsigned char *> (content_)
      - offsetof (large_content_block_t, content));
}

void destroy_large_content_shard (large_content_shard_t *shard_)
{
    if (!shard_)
        return;
    shard_->~large_content_shard_t ();
#if defined(_WIN32)
    _aligned_free (shard_);
#else
    std::free (shard_);
#endif
}

void free_large_content_block (large_content_block_t *block_)
{
    large_content_shard_t *const owner = block_->owner;
    std::free (block_);
    if (owner && owner->refcount.fetch_sub (1, std::memory_order_acq_rel) == 1)
        destroy_large_content_shard (owner);
}

struct remote_batch_slot_t
{
    large_content_shard_t *owner = NULL;
    size_t pending_bytes = 0;
};

struct remote_batch_cache_t
{
    static const size_t slot_count = 8;
    remote_batch_slot_t slots[slot_count];
    size_t evict_cursor = 0;

    remote_batch_slot_t *find (large_content_shard_t *owner_)
    {
        for (size_t i = 0; i < slot_count; ++i) {
            if (slots[i].owner == owner_)
                return &slots[i];
        }
        return NULL;
    }

    void flush_and_release_slot (remote_batch_slot_t &slot_)
    {
        large_content_shard_t *const owner = slot_.owner;
        if (!owner)
            return;
        const size_t pending = slot_.pending_bytes;
        slot_.owner = NULL;
        slot_.pending_bytes = 0;
        if (pending > 0)
            owner->remote_bytes.fetch_add (static_cast<int64_t> (pending),
                                           std::memory_order_relaxed);
        if (owner->refcount.fetch_sub (1, std::memory_order_acq_rel) == 1)
            destroy_large_content_shard (owner);
    }

    remote_batch_slot_t &acquire_slot (large_content_shard_t *owner_)
    {
        for (size_t i = 0; i < slot_count; ++i) {
            if (!slots[i].owner) {
                owner_->refcount.fetch_add (1, std::memory_order_relaxed);
                slots[i].owner = owner_;
                slots[i].pending_bytes = 0;
                return slots[i];
            }
        }
        remote_batch_slot_t &slot = slots[evict_cursor++ % slot_count];
        flush_and_release_slot (slot);
        owner_->refcount.fetch_add (1, std::memory_order_relaxed);
        slot.owner = owner_;
        slot.pending_bytes = 0;
        return slot;
    }

    ~remote_batch_cache_t ()
    {
        remote_batch_cache_closed = true;
        for (size_t i = 0; i < slot_count; ++i)
            flush_and_release_slot (slots[i]);
    }
};

remote_batch_cache_t *remote_batch_cache ()
{
    if (unlikely (remote_batch_cache_closed))
        return NULL;
    static thread_local remote_batch_cache_t cache;
    return &cache;
}

struct shard_holder_t
{
    large_content_shard_t *shard = NULL;

    ~shard_holder_t ()
    {
        large_content_shard_closed = true;
        large_content_shard_t *const s = shard;
        if (!s)
            return;
        shard = NULL;

        size_t freed_blocks = 0;
        for (size_t i = 0; i < large_content_bucket_count; ++i) {
            large_content_block_t *node = s->local_heads[i];
            s->local_heads[i] = NULL;
            while (node) {
                large_content_block_t *next = node->next;
                std::free (node);
                ++freed_blocks;
                node = next;
            }

            const uintptr_t raw = s->remote_heads[i].exchange (
              large_content_closed_sentinel, std::memory_order_acq_rel);
            if (raw != 0 && raw != large_content_closed_sentinel) {
                node = reinterpret_cast<large_content_block_t *> (raw);
                while (node) {
                    large_content_block_t *next = node->next;
                    std::free (node);
                    ++freed_blocks;
                    node = next;
                }
            }
        }
        s->local_bytes = 0;

        const size_t total_drop = freed_blocks + 1;
        if (s->refcount.fetch_sub (total_drop, std::memory_order_acq_rel)
            == total_drop) {
            destroy_large_content_shard (s);
        }
    }
};

large_content_shard_t *current_large_content_shard (bool create_ = false)
{
    //  A caller's thread-local destructor may close a message after shard cleanup.
    if (large_content_shard_closed)
        return NULL;
    static thread_local shard_holder_t holder;
    if (!holder.shard && create_) {
        void *mem = NULL;
#if defined(_WIN32)
        mem = _aligned_malloc (sizeof (large_content_shard_t), 64);
#elif defined HAVE_POSIX_MEMALIGN
        if (posix_memalign (&mem, 64, sizeof (large_content_shard_t)) != 0)
            mem = NULL;
#else
        mem = std::malloc (sizeof (large_content_shard_t));
#endif
        if (mem)
            holder.shard = new (mem) large_content_shard_t ();
    }
    return holder.shard;
}

void reclaim_remote_bucket (large_content_shard_t *shard_, size_t bucket_)
{
    std::atomic<uintptr_t> &remote_head = shard_->remote_heads[bucket_];
    if (remote_head.load (std::memory_order_relaxed) == 0)
        return;

    const uintptr_t raw = remote_head.exchange (0, std::memory_order_acq_rel);
    if (raw == 0 || raw == large_content_closed_sentinel)
        return;

    size_t reclaimed_bytes = 0;
    large_content_block_t *node =
      reinterpret_cast<large_content_block_t *> (raw);
    while (node) {
        large_content_block_t *const next = node->next;
        const size_t node_size =
          sizeof (large_content_block_t) + node->capacity;
        reclaimed_bytes += node_size;
        if (shard_->local_bytes <= large_content_reuse_bytes_per_thread
            && node_size <= large_content_reuse_bytes_per_thread
                              - shard_->local_bytes) {
            node->next = shard_->local_heads[bucket_];
            shard_->local_heads[bucket_] = node;
            shard_->local_bytes += node_size;
        } else {
            free_large_content_block (node);
        }
        node = next;
    }

    if (reclaimed_bytes > 0)
        shard_->remote_bytes.fetch_sub (static_cast<int64_t> (reclaimed_bytes),
                                        std::memory_order_relaxed);
}

zlink::msg_t::content_t *acquire_large_content (size_t size_)
{
    large_content_bucket_info_t info;
    const bool pooled = large_content_bucket (size_, &info);
    if (!pooled) {
        if (size_ > std::numeric_limits<size_t>::max ()
                      - sizeof (large_content_block_t)) {
            return NULL;
        }
        large_content_block_t *block = static_cast<large_content_block_t *> (
          std::malloc (sizeof (large_content_block_t) + size_));
        if (!block)
            return NULL;
        block->owner = NULL;
        block->next = NULL;
        block->capacity = size_;
        block->bucket = large_content_bucket_count;
        return &block->content;
    }

    large_content_shard_t *const shard = current_large_content_shard (true);
    if (shard) {
        large_content_block_t *&head = shard->local_heads[info.bucket];
        if (!head)
            reclaim_remote_bucket (shard, info.bucket);
        if (head) {
            large_content_block_t *const block = head;
            head = block->next;
            block->next = NULL;
            const size_t block_size =
              sizeof (large_content_block_t) + block->capacity;
            shard->local_bytes -= block_size;
#ifdef ZLINK_BUILD_TESTS
            ++shard->reuse_hits;
            shard->max_search = std::max (shard->max_search, size_t (1));
#endif
            return &block->content;
        }
    }

    const size_t alloc_size = sizeof (large_content_block_t) + info.capacity;
    large_content_block_t *block =
      static_cast<large_content_block_t *> (std::malloc (alloc_size));
    if (!block)
        return NULL;

    block->owner = shard;
    block->next = NULL;
    block->capacity = info.capacity;
    block->bucket = info.bucket;
    if (shard)
        shard->refcount.fetch_add (1, std::memory_order_relaxed);
    return &block->content;
}

void release_large_content (zlink::msg_t::content_t *content_)
{
    large_content_block_t *const block = block_from_content (content_);
    large_content_shard_t *const owner = block->owner;
    if (!owner) {
        free_large_content_block (block);
        return;
    }

    const size_t block_size = sizeof (large_content_block_t) + block->capacity;
    large_content_shard_t *const current = current_large_content_shard (false);
    if (owner == current) {
        if (owner->local_bytes <= large_content_reuse_bytes_per_thread
            && block_size <= large_content_reuse_bytes_per_thread
                               - owner->local_bytes) {
            block->next = owner->local_heads[block->bucket];
            owner->local_heads[block->bucket] = block;
            owner->local_bytes += block_size;
            return;
        }
        free_large_content_block (block);
        return;
    }

    //  Per-owner 8-slot refcounted batch cache so one owner's large blocks
    //  cannot flush or consume another owner's pending byte accounting.
    remote_batch_cache_t *cache = remote_batch_cache ();
    remote_batch_slot_t *slot = cache ? cache->find (owner) : NULL;

    //  Read-only budget check first (0 RMW) so an idle owner cannot accumulate
    //  unbounded remote blocks. When an owner reclaims sub-batch blocks before a
    //  returning thread flushes its slot, remote_bytes may temporarily go negative;
    //  the resulting cap slack is bounded by < 64 KB per returning thread for this
    //  owner (and <= 8 * 64 KB total pending across all owners per returning thread).
    const int64_t current_remote = owner->remote_bytes.load (std::memory_order_relaxed);
    const int64_t pending_total =
      current_remote
      + static_cast<int64_t> (slot ? slot->pending_bytes : 0)
      + static_cast<int64_t> (block_size);
    if (pending_total > static_cast<int64_t> (large_content_reuse_bytes_per_thread)) {
        free_large_content_block (block);
        return;
    }

    if (slot) {
        slot->pending_bytes += block_size;
        if (slot->pending_bytes >= large_content_remote_batch_bytes) {
            const size_t charge = slot->pending_bytes;
            slot->pending_bytes = 0;
            owner->remote_bytes.fetch_add (static_cast<int64_t> (charge),
                                           std::memory_order_relaxed);
        }
    } else if (!cache || block_size >= large_content_remote_batch_bytes) {
        owner->remote_bytes.fetch_add (static_cast<int64_t> (block_size),
                                       std::memory_order_relaxed);
    } else {
        slot = &cache->acquire_slot (owner);
        slot->pending_bytes = block_size;
    }

    //  Remote return path: single lock-free CAS push; owner enforces budget on reclaim.
    std::atomic<uintptr_t> &remote_head = owner->remote_heads[block->bucket];
    uintptr_t expected = remote_head.load (std::memory_order_relaxed);
    while (expected != large_content_closed_sentinel) {
        block->next = reinterpret_cast<large_content_block_t *> (expected);
        if (remote_head.compare_exchange_weak (
              expected, reinterpret_cast<uintptr_t> (block),
              std::memory_order_release, std::memory_order_relaxed)) {
            return;
        }
    }

    //  Owner exited before push completed.
    if (cache && slot)
        cache->flush_and_release_slot (*slot);
    free_large_content_block (block);
}

const uintptr_t slice_lmsg_flag = static_cast<uintptr_t> (1);

const size_t slice_content_pool_max =
  static_cast<size_t> (zlink::env::positive_int ("ZLINK_MSG_SLICE_CONTENT_POOL_MAX", 32768));

//  Frees cached entries at thread exit; without this the pooled contents
//  become unreachable when the owning thread's storage is destroyed.
struct slice_content_pool_t : std::vector<zlink::msg_t::content_t *>
{
    ~slice_content_pool_t ()
    {
        for (size_t i = 0; i < size (); ++i)
            std::free ((*this)[i]);
    }
};

slice_content_pool_t &slice_content_pool ()
{
    static thread_local slice_content_pool_t pool;
    return pool;
}

zlink::msg_t::content_t *acquire_slice_content ()
{
    slice_content_pool_t &pool = slice_content_pool ();
    if (!pool.empty ()) {
        zlink::msg_t::content_t *content = pool.back ();
        pool.pop_back ();
        return content;
    }

    zlink::msg_t::content_t *content =
      static_cast<zlink::msg_t::content_t *> (std::malloc (sizeof (zlink::msg_t::content_t)));
    if (!content)
        errno = ENOMEM;
    return content;
}

void release_slice_content (zlink::msg_t::content_t *content_)
{
    if (!content_)
        return;

    slice_content_pool_t &pool = slice_content_pool ();
    if (pool.size () < slice_content_pool_max)
        pool.push_back (content_);
    else
        std::free (content_);
}

void *encode_slice_hint (zlink::msg_t::content_t *content_, bool lmsg_owner_)
{
    return reinterpret_cast<void *> (reinterpret_cast<uintptr_t> (content_)
                                     | (lmsg_owner_ ? slice_lmsg_flag : 0));
}

zlink::msg_t::content_t *decode_slice_hint (void *hint_, bool *lmsg_owner_out_)
{
    const uintptr_t encoded = reinterpret_cast<uintptr_t> (hint_);
    if (lmsg_owner_out_)
        *lmsg_owner_out_ = (encoded & slice_lmsg_flag) != 0;
    return reinterpret_cast<zlink::msg_t::content_t *> (encoded & ~slice_lmsg_flag);
}
}

#ifdef ZLINK_BUILD_TESTS
namespace zlink
{
size_t test_large_content_reuse_hits ()
{
    const large_content_shard_t *shard = current_large_content_shard (false);
    return shard ? shard->reuse_hits : 0;
}

size_t test_large_content_reuse_bytes ()
{
    const large_content_shard_t *shard = current_large_content_shard (false);
    return shard ? shard->local_bytes : 0;
}

size_t test_large_content_remote_bytes ()
{
    const large_content_shard_t *shard = current_large_content_shard (false);
    if (!shard)
        return 0;
    size_t total = 0;
    for (size_t i = 0; i < large_content_bucket_count; ++i) {
        const uintptr_t raw = shard->remote_heads[i].load (std::memory_order_acquire);
        if (raw == 0 || raw == large_content_closed_sentinel)
            continue;
        const large_content_block_t *node = reinterpret_cast<const large_content_block_t *> (raw);
        while (node) {
            total += sizeof (large_content_block_t) + node->capacity;
            node = node->next;
        }
    }
    return total;
}

int64_t test_large_content_remote_bytes_counter ()
{
    const large_content_shard_t *shard = current_large_content_shard (false);
    return shard ? shard->remote_bytes.load (std::memory_order_relaxed) : 0;
}

size_t test_large_content_reuse_max_search ()
{
    const large_content_shard_t *shard = current_large_content_shard (false);
    return shard ? shard->max_search : 0;
}

size_t test_large_content_block_size (size_t payload_size_)
{
    large_content_bucket_info_t info;
    if (large_content_bucket (payload_size_, &info))
        return sizeof (large_content_block_t) + info.capacity;
    return sizeof (large_content_block_t) + payload_size_;
}
}
#endif

constexpr unsigned char
  zlink::msg_t::_validity_signature[zlink::msg_t::validity_signature_size];

void zlink::msg_t::report_invalid (const char *what_)
{
    fprintf (stderr, "Assertion failed: %s (%s)\n", what_, "core/msg.hpp");
    fflush (stderr);
    zlink::zlink_abort (what_);
    abort ();
}

void zlink::msg_t::mark_valid (type_t type_)
{
    std::memcpy (_u.base.validity_signature, _validity_signature,
                 validity_signature_size);
    _u.base.type = static_cast<unsigned char> (type_);
}

void zlink::msg_t::invalidate ()
{
    memset (_u.base.validity_signature, 0,
            sizeof (_u.base.validity_signature));
    _u.base.type = 0;
}

void zlink::msg_t::initialize_auxiliary ()
{
    _u.base.auxiliary.bytes[0] = auxiliary_none;
}

void zlink::msg_t::clear_auxiliary ()
{
    if (_u.base.auxiliary.bytes[0] == auxiliary_group_long) {
        long_group_t *content = _u.base.auxiliary.group_long.content;
        zlink_assert (content);
        if (!content->refcnt.sub (1)) {
            content->refcnt.~atomic_counter_t ();
            free (content);
        }
    }
    initialize_auxiliary ();
}

int zlink::msg_t::init (
  void *data_, size_t size_, msg_free_fn *ffn_, void *hint_, content_t *content_)
{
    if (size_ < max_vsm_size) {
        const int rc = init_size (size_);

        if (rc != -1) {
            memcpy (data (), data_, size_);
            return 0;
        }
        return -1;
    }
    if (content_) {
        return init_external_storage (content_, data_, size_, ffn_, hint_);
    }
    return init_data (data_, size_, ffn_, hint_);
}

int zlink::msg_t::init_size (size_t size_)
{
    if (size_ <= max_vsm_size) {
        _u.vsm.flags = 0;
        _u.vsm.size = static_cast<unsigned char> (size_);
        initialize_auxiliary ();
        _u.vsm.routing_id = 0;
        _u.vsm.transport_connection_id = 0;
        mark_valid (type_vsm);
    } else {
        _u.lmsg.flags = 0;
        initialize_auxiliary ();
        _u.lmsg.routing_id = 0;
        _u.lmsg.transport_connection_id = 0;
        _u.lmsg.content = NULL;
        _u.lmsg.content = acquire_large_content (size_);
        if (unlikely (!_u.lmsg.content)) {
            //  Allocation failed: the message must not stay valid.
            invalidate ();
            errno = ENOMEM;
            return -1;
        }

        _u.lmsg.content->data = _u.lmsg.content + 1;
        _u.lmsg.content->size = size_;
        _u.lmsg.content->ffn = NULL;
        _u.lmsg.content->hint = NULL;
        new (&_u.lmsg.content->refcnt) zlink::atomic_counter_t ();
        mark_valid (type_lmsg);
    }
    return 0;
}

int zlink::msg_t::init_buffer (const void *buf_, size_t size_)
{
    const int rc = init_size (size_);
    if (unlikely (rc < 0)) {
        return -1;
    }
    if (size_) {
        // NULL and zero size is allowed
        assert (NULL != buf_);
        memcpy (data (), buf_, size_);
    }
    return 0;
}

bool zlink::msg_t::release_content (content_t *content_, bool lmsg_owner_, int refs_, bool shared_)
{
    if (shared_ && content_->refcnt.sub (refs_))
        return true;

    //  External callbacks may recycle caller-owned metadata, so inspect its
    //  ownership before invoking the callback and never read it afterwards.
    msg_free_fn *const ffn = content_->ffn;
    const bool pooled_slice_content = ffn == &msg_t::call_dec_ref_on_slice;
    const bool pooled_lmsg =
      lmsg_owner_ && !ffn && content_->data == content_ + 1;
    content_->refcnt.~atomic_counter_t ();
    if (ffn)
        ffn (content_->data, content_->hint);
    if (lmsg_owner_) {
        if (pooled_lmsg)
            release_large_content (content_);
        else
            std::free (content_);
    } else if (pooled_slice_content)
        release_slice_content (content_);
    return false;
}

void zlink::msg_t::call_dec_ref_on_slice (void *data_, void *hint_)
{
    LIBZLINK_UNUSED (data_);

    if (!hint_)
        return;

    bool lmsg_owner = false;
    content_t *content = decode_slice_hint (hint_, &lmsg_owner);
    if (!content)
        return;

    release_content (content, lmsg_owner, 1);
}

int zlink::msg_t::init_view (msg_t &src_, size_t offset_, size_t size_)
{
    //  Check the validity of the source.
    if (unlikely (!src_.check ())) {
        errno = EFAULT;
        return -1;
    }

    const size_t src_size = src_.size ();
    if (offset_ > src_size || size_ > src_size - offset_) {
        errno = EINVAL;
        return -1;
    }

    int rc = close ();
    if (unlikely (rc < 0))
        return rc;

    if (size_ == 0)
        return init_size (0);

    unsigned char *src_data = static_cast<unsigned char *> (src_.data ());
    if (!src_data) {
        errno = EFAULT;
        return -1;
    }
    void *view_data = src_data + offset_;

    if (src_.is_lmsg () || src_.is_zcmsg ()) {
        content_t *content = src_.is_lmsg () ? src_._u.lmsg.content : src_._u.zclmsg.content;
        if (!content) {
            errno = EFAULT;
            return -1;
        }

        const bool promoted_to_shared = !(src_._u.base.flags & msg_t::shared);
        if (!promoted_to_shared)
            content->refcnt.add (1);
        else {
            content->refcnt.set (2);
            src_._u.base.flags |= msg_t::shared;
        }

        const bool lmsg_owner = src_.is_lmsg ();
        content_t *view_content = acquire_slice_content ();
        if (!view_content) {
            if (release_content (content, lmsg_owner, 1) && promoted_to_shared) {
                src_._u.base.flags &= ~msg_t::shared;
            }
            const int init_rc = init ();
            errno_assert (init_rc == 0);
            return -1;
        }

        rc = init_external_storage (view_content, view_data, size_, &msg_t::call_dec_ref_on_slice,
                                    encode_slice_hint (content, lmsg_owner));
        if (likely (rc == 0))
            return 0;

        const int saved_errno = errno;
        release_slice_content (view_content);
        if (release_content (content, lmsg_owner, 1) && promoted_to_shared) {
            src_._u.base.flags &= ~msg_t::shared;
        }
        const int init_rc = init ();
        errno_assert (init_rc == 0);
        errno = saved_errno;
        return -1;
    }

    rc = init_size (size_);
    if (unlikely (rc < 0)) {
        const int saved_errno = errno;
        const int init_rc = init ();
        errno_assert (init_rc == 0);
        errno = saved_errno;
        return -1;
    }

    memcpy (data (), view_data, size_);
    return 0;
}

int zlink::msg_t::init_external_storage (
  content_t *content_, void *data_, size_t size_, msg_free_fn *ffn_, void *hint_)
{
    zlink_assert (NULL != data_);
    zlink_assert (NULL != content_);

    _u.zclmsg.flags = 0;
    initialize_auxiliary ();
    _u.zclmsg.routing_id = 0;
    _u.zclmsg.transport_connection_id = 0;

    _u.zclmsg.content = content_;
    _u.zclmsg.content->data = data_;
    _u.zclmsg.content->size = size_;
    _u.zclmsg.content->ffn = ffn_;
    _u.zclmsg.content->hint = hint_;
    new (&_u.zclmsg.content->refcnt) zlink::atomic_counter_t ();
    mark_valid (type_zclmsg);

    return 0;
}

int zlink::msg_t::init_data (void *data_, size_t size_, msg_free_fn *ffn_, void *hint_)
{
    //  If data is NULL and size is not 0, a segfault
    //  would occur once the data is accessed
    zlink_assert (data_ != NULL || size_ == 0);

    //  Initialize constant message if there's no need to deallocate
    if (ffn_ == NULL) {
        _u.cmsg.flags = 0;
        _u.cmsg.data = data_;
        _u.cmsg.size = size_;
        initialize_auxiliary ();
        _u.cmsg.routing_id = 0;
        _u.cmsg.transport_connection_id = 0;
        mark_valid (type_cmsg);
    } else {
        _u.lmsg.flags = 0;
        initialize_auxiliary ();
        _u.lmsg.routing_id = 0;
        _u.lmsg.transport_connection_id = 0;
        _u.lmsg.content = static_cast<content_t *> (malloc (sizeof (content_t)));
        if (!_u.lmsg.content) {
            //  Allocation failed: the message must not stay valid.
            invalidate ();
            errno = ENOMEM;
            return -1;
        }

        _u.lmsg.content->data = data_;
        _u.lmsg.content->size = size_;
        _u.lmsg.content->ffn = ffn_;
        _u.lmsg.content->hint = hint_;
        new (&_u.lmsg.content->refcnt) zlink::atomic_counter_t ();
        mark_valid (type_lmsg);
    }
    return 0;
}

int zlink::msg_t::init_delimiter ()
{
    _u.delimiter.flags = 0;
    initialize_auxiliary ();
    _u.delimiter.routing_id = 0;
    _u.delimiter.transport_connection_id = 0;
    mark_valid (type_delimiter);
    return 0;
}

int zlink::msg_t::init_subscribe (const size_t size_, const unsigned char *topic_)
{
    int rc = init_size (size_);
    if (rc == 0) {
        set_flags (zlink::msg_t::subscribe);

        //  We explicitly allow a NULL subscription with size zero
        if (size_) {
            assert (topic_);
            memcpy (data (), topic_, size_);
        }
    }
    return rc;
}

int zlink::msg_t::init_cancel (const size_t size_, const unsigned char *topic_)
{
    int rc = init_size (size_);
    if (rc == 0) {
        set_flags (zlink::msg_t::cancel);

        //  We explicitly allow a NULL subscription with size zero
        if (size_) {
            assert (topic_);
            memcpy (data (), topic_, size_);
        }
    }
    return rc;
}

int zlink::msg_t::close ()
{
    //  Check the validity of the message.
    if (unlikely (!check ())) {
        errno = EFAULT;
        return -1;
    }

    if (is_lmsg () || is_zcmsg ()) {
        content_t *content = is_lmsg () ? _u.lmsg.content : _u.zclmsg.content;
        if (is_zcmsg ())
            zlink_assert (content->ffn);
        release_content (content, is_lmsg (), 1, (_u.base.flags & msg_t::shared) != 0);
    }

    clear_auxiliary ();

    //  Make the message invalid.
    invalidate ();

    return 0;
}

int zlink::msg_t::move (msg_t &src_)
{
    if (unlikely (this == &src_)) {
        errno = EINVAL;
        return -1;
    }

    //  Check the validity of the source.
    if (unlikely (!src_.check ())) {
        errno = EFAULT;
        return -1;
    }

    if (check ()) {
        int rc = close ();
        if (unlikely (rc < 0))
            return rc;
    }

    *this = src_;

    const int rc = src_.init ();
    if (unlikely (rc < 0))
        return rc;

    return 0;
}

int zlink::msg_t::copy (msg_t &src_)
{
    if (unlikely (this == &src_)) {
        errno = EINVAL;
        return -1;
    }

    //  Check the validity of the source.
    if (unlikely (!src_.check ())) {
        errno = EFAULT;
        return -1;
    }

    const int rc = close ();
    if (unlikely (rc < 0))
        return rc;

    // The initial reference count, when a non-shared message is initially
    // shared (between the original and the copy we create here).
    const atomic_counter_t::integer_t initial_shared_refcnt = 2;

    if (src_.is_lmsg () || src_.is_zcmsg ()) {
        //  One reference is added to shared messages. Non-shared messages
        //  are turned into shared messages.
        if (src_.flags () & msg_t::shared)
            src_.refcnt ()->add (1);
        else {
            src_.set_flags (msg_t::shared);
            src_.refcnt ()->set (initial_shared_refcnt);
        }
    }

    if (src_.has_long_group ())
        src_._u.base.auxiliary.group_long.content->refcnt.add (1);

    *this = src_;

    return 0;
}

uint32_t zlink::msg_t::refcnt_value () const
{
    //  Check the validity of the message.
    zlink_assert (check ());

    if (_u.base.type == type_lmsg) {
        if (_u.lmsg.flags & msg_t::shared)
            return _u.lmsg.content->refcnt.get ();
        return 1;
    }

    if (_u.base.type == type_zclmsg) {
        if (_u.zclmsg.flags & msg_t::shared)
            return _u.zclmsg.content->refcnt.get ();
        return 1;
    }

    return 1;
}

unsigned char zlink::msg_t::flags () const
{
    return _u.base.flags;
}

void zlink::msg_t::set_flags (unsigned char flags_)
{
    _u.base.flags |= flags_;
}

void zlink::msg_t::reset_flags (unsigned char flags_)
{
    _u.base.flags &= ~flags_;
}

bool zlink::msg_t::is_routing_id () const
{
    return (_u.base.flags & routing_id) == routing_id;
}

bool zlink::msg_t::is_credential () const
{
    return (_u.base.flags & credential) == credential;
}

bool zlink::msg_t::is_delimiter () const
{
    return _u.base.type == type_delimiter;
}

bool zlink::msg_t::is_vsm () const
{
    return _u.base.type == type_vsm;
}

bool zlink::msg_t::is_cmsg () const
{
    return _u.base.type == type_cmsg;
}

bool zlink::msg_t::is_lmsg () const
{
    return _u.base.type == type_lmsg;
}

bool zlink::msg_t::is_zcmsg () const
{
    return _u.base.type == type_zclmsg;
}

bool zlink::msg_t::is_ping () const
{
    return (_u.base.flags & CMD_TYPE_MASK) == ping;
}

bool zlink::msg_t::is_pong () const
{
    return (_u.base.flags & CMD_TYPE_MASK) == pong;
}

bool zlink::msg_t::is_close_cmd () const
{
    return (_u.base.flags & CMD_TYPE_MASK) == close_cmd;
}

namespace
{
size_t command_body_size_after_prefix (const zlink::msg_t &msg_, const size_t prefix_size_)
{
    const size_t size = msg_.size ();
    return size >= prefix_size_ ? size - prefix_size_ : 0;
}

unsigned char *command_body_after_prefix (zlink::msg_t *msg_, const size_t prefix_size_)
{
    if (msg_->size () < prefix_size_)
        return NULL;
    return static_cast<unsigned char *> (msg_->data ()) + prefix_size_;
}
}

size_t zlink::msg_t::command_body_size () const
{
    if (this->is_ping () || this->is_pong ())
        return command_body_size_after_prefix (*this, ping_cmd_name_size);
    else if (!(this->flags () & msg_t::command) && (this->is_subscribe () || this->is_cancel ()))
        return this->size ();
    else if (this->is_subscribe ())
        return command_body_size_after_prefix (*this, sub_cmd_name_size);
    else if (this->is_cancel ())
        return command_body_size_after_prefix (*this, cancel_cmd_name_size);

    return 0;
}

void *zlink::msg_t::command_body ()
{
    unsigned char *data = NULL;

    if (this->is_ping () || this->is_pong ())
        data = command_body_after_prefix (this, ping_cmd_name_size);
    //  With inproc, command flag is not set for sub/cancel
    else if (!(this->flags () & msg_t::command) && (this->is_subscribe () || this->is_cancel ()))
        data = static_cast<unsigned char *> (this->data ());
    else if (this->is_subscribe ())
        data = command_body_after_prefix (this, sub_cmd_name_size);
    else if (this->is_cancel ())
        data = command_body_after_prefix (this, cancel_cmd_name_size);

    return data;
}

void zlink::msg_t::add_refs (int refs_)
{
    zlink_assert (refs_ >= 0);

    //  No copies required.
    if (!refs_)
        return;

    //  Auxiliary ownership follows every POD-style message copy, regardless
    //  of whether the payload itself is reference-counted.
    if (has_long_group ())
        _u.base.auxiliary.group_long.content->refcnt.add (refs_);

    //  VSMs, CMSGs and delimiters have no shared payload ownership. LMSG and
    //  zero-copy payloads require their existing reference accounting too.
    if (_u.base.type == type_lmsg || is_zcmsg ()) {
        if (_u.base.flags & msg_t::shared)
            refcnt ()->add (refs_);
        else {
            refcnt ()->set (refs_ + 1);
            _u.base.flags |= msg_t::shared;
        }
    }
}

bool zlink::msg_t::rm_refs (int refs_)
{
    zlink_assert (refs_ >= 0);

    //  No copies required.
    if (!refs_)
        return true;

    const bool refcounted_payload =
      _u.base.type == type_zclmsg || _u.base.type == type_lmsg;

    //  A non-shared payload has only the reference represented by this
    //  message. close() releases that payload and its auxiliary together.
    if (refcounted_payload && !(_u.base.flags & msg_t::shared)) {
        close ();
        return false;
    }

    //  Messages without a reference-counted payload still need the long-group
    //  counter when distributor/queue copies were made bitwise.
    if (!refcounted_payload && !has_long_group ()) {
        close ();
        return false;
    }

    bool payload_alive = true;
    if (refcounted_payload) {
        content_t *content = is_lmsg () ? _u.lmsg.content : _u.zclmsg.content;
        payload_alive = release_content (content, is_lmsg (), refs_);
    }

    bool auxiliary_alive = true;
    if (has_long_group ()) {
        long_group_t *content = _u.base.auxiliary.group_long.content;
        if (!content->refcnt.sub (refs_)) {
            content->refcnt.~atomic_counter_t ();
            free (content);
            initialize_auxiliary ();
            auxiliary_alive = false;
        }
    }

    return payload_alive && auxiliary_alive;
}

uint32_t zlink::msg_t::get_routing_id () const
{
    return _u.base.routing_id;
}

int zlink::msg_t::set_routing_id (uint32_t routing_id_)
{
    if (routing_id_) {
        _u.base.routing_id = routing_id_;
        return 0;
    }
    errno = EINVAL;
    return -1;
}

int zlink::msg_t::reset_routing_id ()
{
    _u.base.routing_id = 0;
    return 0;
}

uint64_t zlink::msg_t::transport_connection_id () const
{
    return _u.base.transport_connection_id;
}

void zlink::msg_t::set_transport_connection_id (uint64_t connection_id_)
{
    _u.base.transport_connection_id = connection_id_;
}

const char *zlink::msg_t::group () const
{
    if (_u.base.auxiliary.bytes[0] == auxiliary_group_long) {
        const long_group_t *content =
          _u.base.auxiliary.group_long.content;
        return content ? content->group : "";
    }
    if (_u.base.auxiliary.bytes[0] == auxiliary_group_short)
        return _u.base.auxiliary.group_short.group;
    return "";
}

int zlink::msg_t::set_group (const char *group_)
{
    size_t length = strnlen (group_, ZLINK_GROUP_MAX_LENGTH);

    return set_group (group_, length);
}

int zlink::msg_t::set_group (const char *group_, size_t length_)
{
    if (length_ > ZLINK_GROUP_MAX_LENGTH) {
        errno = EINVAL;
        return -1;
    }

    if (_u.base.auxiliary.bytes[0] == auxiliary_request_reply) {
        errno = EINVAL;
        return -1;
    }

    if (length_ > 14) {
        long_group_t *content =
          static_cast<long_group_t *> (malloc (sizeof (long_group_t)));
        if (!content) {
            errno = ENOMEM;
            return -1;
        }
        memcpy (content->group, group_, length_);
        content->group[length_] = '\0';
        new (&content->refcnt) zlink::atomic_counter_t (1);

        clear_auxiliary ();
        _u.base.auxiliary.group_long.type = auxiliary_group_long;
        _u.base.auxiliary.group_long.content = content;
    } else {
        char short_group[15];
        if (length_)
            memcpy (short_group, group_, length_);
        short_group[length_] = '\0';

        clear_auxiliary ();
        _u.base.auxiliary.group_short.type = auxiliary_group_short;
        memcpy (_u.base.auxiliary.group_short.group, short_group, length_ + 1);
    }

    return 0;
}

bool zlink::msg_t::has_long_group () const
{
    return _u.base.auxiliary.bytes[0] == auxiliary_group_long;
}

int zlink::msg_t::set_request_reply_metadata (unsigned char kind_,
                                               uint64_t sequence_)
{
    if (kind_ == 0 || sequence_ == 0) {
        errno = EINVAL;
        return -1;
    }

    if (_u.base.auxiliary.bytes[0] == auxiliary_group_long
        || (_u.base.auxiliary.bytes[0] == auxiliary_group_short
            && _u.base.auxiliary.group_short.group[0] != '\0')) {
        errno = EINVAL;
        return -1;
    }

    initialize_auxiliary ();
    _u.base.auxiliary.request_reply.type = auxiliary_request_reply;
    _u.base.auxiliary.request_reply.kind = kind_;
    _u.base.auxiliary.request_reply.sequence = sequence_;
    return 0;
}

bool zlink::msg_t::get_request_reply_metadata (
  unsigned char *kind_out_, uint64_t *sequence_out_) const
{
    if (kind_out_)
        *kind_out_ = 0;
    if (sequence_out_)
        *sequence_out_ = 0;

    if (_u.base.auxiliary.bytes[0] != auxiliary_request_reply)
        return false;

    if (kind_out_)
        *kind_out_ = _u.base.auxiliary.request_reply.kind;
    if (sequence_out_)
        *sequence_out_ = _u.base.auxiliary.request_reply.sequence;
    return true;
}

void zlink::msg_t::reset_request_reply_metadata ()
{
    if (_u.base.auxiliary.bytes[0] == auxiliary_request_reply)
        initialize_auxiliary ();
}

zlink::atomic_counter_t *zlink::msg_t::refcnt ()
{
    switch (_u.base.type) {
        case type_lmsg:
            return &_u.lmsg.content->refcnt;
        case type_zclmsg:
            return &_u.zclmsg.content->refcnt;
        default:
            zlink_assert (false);
            return NULL;
    }
}

void zlink::msg_t::set_stream_udp_message_info (
  const zlink_stream_udp_message_info_t &info_)
{
    initialize_auxiliary ();
    _u.base.auxiliary.stream_udp.type = auxiliary_stream_udp;
    _u.base.auxiliary.stream_udp.info = info_;
}

zlink_stream_udp_message_info_t zlink::msg_t::stream_udp_message_info () const
{
    if (_u.base.auxiliary.bytes[0] == auxiliary_stream_udp)
        return _u.base.auxiliary.stream_udp.info;
    return {};
}
