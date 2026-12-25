/* SPDX-License-Identifier: MPL-2.0 */

#include "addon_core_api.h"

#include <uv.h>
#ifdef _WIN32
#include <windows.h>
#include <process.h>
#else
#include <dlfcn.h>
#include <pthread.h>
#endif
#include "addon_core_options.h"
#include "addon_monitor_status_values.h"
#include "addon_message_values.h"
#include "addon_message_parts.h"
#include <errno.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace
{

// The test hook observes completions consumed by the calling Node thread.
static thread_local uint64_t completion_close_count = 0;

// Core handles a Node environment created and has not destroyed yet, listed in
// teardown order: a poller holds registrations of sockets and timers, and a
// monitor observes a socket.
enum owned_kind_t
{
    owned_poller,
    owned_poll_events,
    owned_timer,
    owned_stopwatch,
    owned_atomic_counter,
    owned_monitor,
    owned_socket,
    owned_kind_count
};

// Non-throwing pointer set backed by calloc/free so insertion failure can be
// reported cleanly when C++ exceptions are disabled.
class handle_set_t
{
  public:
    handle_set_t () : slots_ (NULL), capacity_ (0), size_ (0) {}
    ~handle_set_t () { std::free (slots_); }

    handle_set_t (const handle_set_t &) = delete;
    handle_set_t &operator= (const handle_set_t &) = delete;

    bool insert (void *handle)
    {
        if (!handle)
            return false;
        if (contains (handle))
            return true;
        if (size_ * 2 >= capacity_ && !grow (capacity_ ? capacity_ * 2 : 16))
            return false;
        place (handle);
        ++size_;
        return true;
    }

    void erase (void *handle)
    {
        if (!handle || capacity_ == 0)
            return;
        size_t idx = hash (handle) & (capacity_ - 1);
        for (;;) {
            void *cur = slots_[idx];
            if (!cur)
                return;
            if (cur == handle)
                break;
            idx = (idx + 1) & (capacity_ - 1);
        }
        // Backward-shift deletion preserves probe chains without tombstones.
        size_t hole = idx;
        size_t scan = (hole + 1) & (capacity_ - 1);
        while (slots_[scan]) {
            const size_t home = hash (slots_[scan]) & (capacity_ - 1);
            const bool between = (hole <= scan)
              ? (hole < home && home <= scan)
              : (hole < home || home <= scan);
            if (!between) {
                slots_[hole] = slots_[scan];
                hole = scan;
            }
            scan = (scan + 1) & (capacity_ - 1);
        }
        slots_[hole] = NULL;
        --size_;
    }

    void clear ()
    {
        if (slots_)
            std::memset (slots_, 0, capacity_ * sizeof (*slots_));
        size_ = 0;
    }

    template <typename Fn> void for_each (Fn &&fn) const
    {
        for (size_t i = 0; i < capacity_; ++i) {
            if (slots_[i])
                fn (slots_[i]);
        }
    }

  private:
    static size_t hash (void *ptr)
    {
        uintptr_t x = reinterpret_cast<uintptr_t> (ptr);
        return static_cast<size_t> (
          ((x >> 3) * static_cast<uintptr_t> (2654435761u)) ^ (x >> 16));
    }

    bool contains (void *handle) const
    {
        if (capacity_ == 0)
            return false;
        size_t idx = hash (handle) & (capacity_ - 1);
        while (slots_[idx]) {
            if (slots_[idx] == handle)
                return true;
            idx = (idx + 1) & (capacity_ - 1);
        }
        return false;
    }

    void place (void *handle)
    {
        size_t idx = hash (handle) & (capacity_ - 1);
        while (slots_[idx])
            idx = (idx + 1) & (capacity_ - 1);
        slots_[idx] = handle;
    }

    bool grow (size_t next_capacity)
    {
        void **next = static_cast<void **> (
          std::calloc (next_capacity, sizeof (*next)));
        if (!next)
            return false;
        void **old = slots_;
        const size_t old_capacity = capacity_;
        slots_ = next;
        capacity_ = next_capacity;
        for (size_t i = 0; i < old_capacity; ++i) {
            if (old[i])
                place (old[i]);
        }
        std::free (old);
        return true;
    }

    void **slots_;
    size_t capacity_;
    size_t size_;
};

struct background_termination_t
{
    void *context;
    background_termination_t *next;
};

// Non-throwing map from Core context handle to its pre-allocated background
// termination slot, so Worker exit never needs to allocate memory.
class context_map_t
{
  public:
    context_map_t () : slots_ (NULL), capacity_ (0), size_ (0) {}
    ~context_map_t () { std::free (slots_); }

    context_map_t (const context_map_t &) = delete;
    context_map_t &operator= (const context_map_t &) = delete;

    bool insert (void *context, background_termination_t *node)
    {
        if (!context || !node)
            return false;
        if (find_slot (context) < capacity_)
            return true;
        if (size_ * 2 >= capacity_ && !grow (capacity_ ? capacity_ * 2 : 16))
            return false;
        place (context, node);
        ++size_;
        return true;
    }

    background_termination_t *take (void *context)
    {
        if (!context || capacity_ == 0)
            return NULL;
        size_t idx = find_slot (context);
        if (idx >= capacity_)
            return NULL;
        background_termination_t *const removed = slots_[idx].node;
        // Backward-shift deletion preserves probe chains without tombstones.
        size_t hole = idx;
        size_t scan = (hole + 1) & (capacity_ - 1);
        while (slots_[scan].context) {
            const size_t home = hash (slots_[scan].context) & (capacity_ - 1);
            const bool between = (hole <= scan)
              ? (hole < home && home <= scan)
              : (hole < home || home <= scan);
            if (!between) {
                slots_[hole] = slots_[scan];
                hole = scan;
            }
            scan = (scan + 1) & (capacity_ - 1);
        }
        slots_[hole].context = NULL;
        slots_[hole].node = NULL;
        --size_;
        return removed;
    }

    void clear_and_delete ()
    {
        for (size_t i = 0; i < capacity_; ++i) {
            if (slots_[i].node) {
                delete slots_[i].node;
                slots_[i].node = NULL;
            }
            slots_[i].context = NULL;
        }
        size_ = 0;
    }

    template <typename Fn> void for_each (Fn &&fn) const
    {
        for (size_t i = 0; i < capacity_; ++i) {
            if (slots_[i].node)
                fn (slots_[i].node);
        }
    }

  private:
    struct entry_t
    {
        void *context;
        background_termination_t *node;
    };

    static size_t hash (void *ptr)
    {
        uintptr_t x = reinterpret_cast<uintptr_t> (ptr);
        return static_cast<size_t> (
          ((x >> 3) * static_cast<uintptr_t> (2654435761u)) ^ (x >> 16));
    }

    size_t find_slot (void *context) const
    {
        if (capacity_ == 0)
            return 0;
        size_t idx = hash (context) & (capacity_ - 1);
        while (slots_[idx].context) {
            if (slots_[idx].context == context)
                return idx;
            idx = (idx + 1) & (capacity_ - 1);
        }
        return capacity_;
    }

    void place (void *context, background_termination_t *node)
    {
        size_t idx = hash (context) & (capacity_ - 1);
        while (slots_[idx].context)
            idx = (idx + 1) & (capacity_ - 1);
        slots_[idx].context = context;
        slots_[idx].node = node;
    }

    bool grow (size_t next_capacity)
    {
        entry_t *next = static_cast<entry_t *> (
          std::calloc (next_capacity, sizeof (*next)));
        if (!next)
            return false;
        entry_t *old = slots_;
        const size_t old_capacity = capacity_;
        slots_ = next;
        capacity_ = next_capacity;
        for (size_t i = 0; i < old_capacity; ++i) {
            if (old[i].context)
                place (old[i].context, old[i].node);
        }
        std::free (old);
        return true;
    }

    entry_t *slots_;
    size_t capacity_;
    size_t size_;
};

// The addon has one instance per Node environment. Only environments that
// request the shared context hold a reference to the process-wide Core handle.
struct env_state_t
{
    bool main_thread = false;
    bool shared_context_attached = false;
    handle_set_t owned[owned_kind_count];
    context_map_t contexts;
    // Readable watches whose uv handles are not all closed yet. The
    // environment must outlive their close callbacks.
    size_t open_watches = 0;
    napi_async_cleanup_hook_handle cleanup = NULL;
};

static std::mutex g_shared_context_mutex;
static void *g_shared_context = NULL;
static background_termination_t *g_shared_context_termination = NULL;
static size_t g_shared_context_refs = 0;

env_state_t *get_env_state (napi_env env)
{
    void *state = NULL;
    napi_get_instance_data (env, &state);
    return static_cast<env_state_t *> (state);
}

void destroy_owned_handle (owned_kind_t kind, void *handle);

napi_value create_owned_handle (napi_env env, owned_kind_t kind, void *handle)
{
    env_state_t *state = get_env_state (env);
    if (!state->owned[kind].insert (handle)) {
        destroy_owned_handle (kind, handle);
        napi_throw_error (env, NULL, "handle tracking failed");
        return NULL;
    }
    napi_value out;
    if (napi_create_external (env, handle, NULL, NULL, &out) != napi_ok) {
        state->owned[kind].erase (handle);
        destroy_owned_handle (kind, handle);
        bool pending = false;
        if (napi_is_exception_pending (env, &pending) != napi_ok || !pending)
            napi_throw_error (env, NULL, "handle wrap failed");
        return NULL;
    }
    return out;
}

void forget_owned_handle (napi_env env, owned_kind_t kind, void *handle)
{
    get_env_state (env)->owned[kind].erase (handle);
}

void destroy_owned_handle (owned_kind_t kind, void *handle)
{
    switch (kind) {
        case owned_poller:
            zlink_poller_destroy (&handle);
            break;
        case owned_poll_events:
            delete[] static_cast<zlink_poller_event_t *> (handle);
            break;
        case owned_timer:
            zlink_timer_destroy (&handle);
            break;
        case owned_stopwatch:
            zlink_stopwatch_stop (handle);
            break;
        case owned_atomic_counter:
            zlink_atomic_counter_destroy (&handle);
            break;
        case owned_monitor:
            zlink_monitor_close (&handle);
            break;
        case owned_socket:
            zlink_close (handle);
            break;
        case owned_kind_count:
            break;
    }
}

void terminate_context (void *context)
{
    zlink_ctx_shutdown (context);
    zlink_ctx_term (context);
}

// Context terminations that a Worker left to background threads. Never freed:
// such a thread can outlive every static object.
struct background_terminations_t
{
    std::mutex sync;
    std::condition_variable idle;
    std::condition_variable work;
    bool standby_started = false;
    bool standby_active = false;
    size_t running = 0;
    background_termination_t *pending_head = NULL;
    background_termination_t *pending_tail = NULL;
};

background_terminations_t &background_terminations ()
{
    static background_terminations_t *const terminations =
      new background_terminations_t ();
    return *terminations;
}

#ifndef _WIN32
// The end of a termination uses static objects of Core, which exit() destroys
// after this handler. A termination still waiting for an unread peer does not
// reach that point and must not keep the process, so the wait is bounded.
void wait_for_background_terminations ()
{
    background_terminations_t &terminations = background_terminations ();
    std::unique_lock<std::mutex> lock (terminations.sync);
    terminations.idle.wait_for (lock, std::chrono::seconds (1), [&terminations] {
        return terminations.running == 0
               && !terminations.standby_active
               && terminations.pending_head == NULL;
    });
}
#endif

void drain_background_terminations (background_termination_t *task)
{
    background_terminations_t &terminations = background_terminations ();
    while (task) {
        void *const context = task->context;
        delete task;
        terminate_context (context);
        std::lock_guard<std::mutex> lock (terminations.sync);
        task = terminations.pending_head;
        if (task) {
            terminations.pending_head = task->next;
            if (!terminations.pending_head)
                terminations.pending_tail = NULL;
        } else {
            --terminations.running;
            if (terminations.running == 0 && !terminations.standby_active)
                terminations.idle.notify_all ();
        }
    }
}

void run_background_standby ()
{
    background_terminations_t &terminations = background_terminations ();
    for (;;) {
        background_termination_t *task = NULL;
        {
            std::unique_lock<std::mutex> lock (terminations.sync);
            terminations.work.wait (lock, [&terminations] {
                return terminations.pending_head != NULL;
            });
            task = terminations.pending_head;
            terminations.pending_head = task->next;
            if (!terminations.pending_head)
                terminations.pending_tail = NULL;
            terminations.standby_active = true;
        }
        void *const context = task->context;
        delete task;
        terminate_context (context);
        {
            std::lock_guard<std::mutex> lock (terminations.sync);
            terminations.standby_active = false;
            if (terminations.running == 0 && !terminations.pending_head)
                terminations.idle.notify_all ();
        }
    }
}

#ifdef _WIN32
using thread_entry_t = unsigned (__stdcall *) (void *);
unsigned __stdcall background_termination_main (void *arg)
{
    drain_background_terminations (
      static_cast<background_termination_t *> (arg));
    return 0;
}
unsigned __stdcall background_standby_main (void *)
{
    run_background_standby ();
    return 0;
}
#else
using thread_entry_t = void *(*) (void *);
void *background_termination_main (void *arg)
{
    drain_background_terminations (
      static_cast<background_termination_t *> (arg));
    return NULL;
}
void *background_standby_main (void *)
{
    run_background_standby ();
    return NULL;
}
#endif

bool start_detached_thread (thread_entry_t entry, void *arg)
{
#ifdef _WIN32
    const uintptr_t handle = _beginthreadex (NULL, 0, entry, arg, 0, NULL);
    if (handle == 0)
        return false;
    CloseHandle (reinterpret_cast<HANDLE> (handle));
    return true;
#else
    pthread_attr_t attr;
    if (pthread_attr_init (&attr) != 0)
        return false;
    const int attr_rc =
      pthread_attr_setdetachstate (&attr, PTHREAD_CREATE_DETACHED);
    pthread_t thread;
    const int rc = attr_rc == 0
      ? pthread_create (&thread, &attr, entry, arg)
      : attr_rc;
    pthread_attr_destroy (&attr);
    return rc == 0;
#endif
}

bool ensure_background_termination_worker ()
{
    background_terminations_t &terminations = background_terminations ();
    {
        std::lock_guard<std::mutex> lock (terminations.sync);
        if (terminations.standby_started)
            return true;
    }
#ifndef _WIN32
    // Windows ends the other threads before it destroys static objects.
    static std::once_flag once;
    std::call_once (once, [] { atexit (wait_for_background_terminations); });
#endif
    std::lock_guard<std::mutex> lock (terminations.sync);
    if (terminations.standby_started)
        return true;
    if (!start_detached_thread (background_standby_main, NULL))
        return false;
    terminations.standby_started = true;
    return true;
}

void terminate_context_in_background (background_termination_t *task)
{
    task->next = NULL;
    background_terminations_t &terminations = background_terminations ();
    {
        std::lock_guard<std::mutex> lock (terminations.sync);
        ++terminations.running;
    }
    if (start_detached_thread (background_termination_main, task))
        return;
    std::lock_guard<std::mutex> lock (terminations.sync);
    --terminations.running;
    if (terminations.pending_tail)
        terminations.pending_tail->next = task;
    else
        terminations.pending_head = task;
    terminations.pending_tail = task;
    terminations.work.notify_one ();
}

// Runs after JavaScript has ended and after every readable watch has closed.
void release_env_state (napi_env, void *data, void *)
{
    std::unique_ptr<env_state_t> state (static_cast<env_state_t *> (data));
    // The process end reclaims what the main thread left open, as it does for
    // process.exit(). Only the shared context is released there.
    if (state->main_thread && !state->shared_context_attached) {
        state->contexts.clear_and_delete ();
        return;
    }
    for (int kind = 0; kind < owned_kind_count; ++kind) {
        state->owned[kind].for_each ([kind] (void *handle) {
            destroy_owned_handle (static_cast<owned_kind_t> (kind), handle);
        });
    }
    if (state->main_thread)
        state->contexts.clear_and_delete ();
    background_termination_t *shared_node = NULL;
    if (state->shared_context_attached) {
        std::lock_guard<std::mutex> lock (g_shared_context_mutex);
        if (--g_shared_context_refs == 0) {
            shared_node = g_shared_context_termination;
            g_shared_context = NULL;
            g_shared_context_termination = NULL;
        }
    }
    const bool main_thread = state->main_thread;
    auto release_context = [main_thread] (background_termination_t *node) {
        // Termination waits for each socket's linger, which has no limit by
        // default. An unread peer must not keep a Worker from ending.
        if (main_thread) {
            void *const context = node->context;
            delete node;
            terminate_context (context);
        } else {
            terminate_context_in_background (node);
        }
    };
    state->contexts.for_each (release_context);
    if (shared_node)
        release_context (shared_node);
}

void finish_env_cleanup_when_closed (env_state_t *state)
{
    if (!state->cleanup || state->open_watches != 0)
        return;
    napi_async_cleanup_hook_handle cleanup = state->cleanup;
    state->cleanup = NULL;
    napi_remove_async_cleanup_hook (cleanup);
}

// A Worker drops its library reference when it ends, but Core threads that
// serve the whole process or finish a context's linger still run its code.
bool keep_addon_loaded ()
{
    static std::once_flag once;
    static bool pinned = false;
    std::call_once (once, [] {
#ifdef _WIN32
        HMODULE module = NULL;
        pinned = GetModuleHandleExW (GET_MODULE_HANDLE_EX_FLAG_PIN
                                       | GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS,
                                     reinterpret_cast<LPCWSTR> (&g_shared_context),
                                     &module)
                 != 0
                 && module != NULL;
#else
        Dl_info info;
        if (dladdr (&g_shared_context, &info) != 0 && info.dli_fname != NULL)
            pinned = dlopen (info.dli_fname, RTLD_LAZY | RTLD_NOLOAD) != NULL;
#endif
    });
    return pinned;
}

void close_readable_watches (napi_async_cleanup_hook_handle handle, void *data);

// Inline slots cover common records. Each receive owns its staging because
// the JavaScript buffer allocator can reenter a receive before copying finishes.
// Send staging releases ownership after Core consumes every slot, even on error.
class small_msg_storage_t
{
  public:
    small_msg_storage_t () : capacity_ (k_inline_message_part_count), size_ (0) {}
    ~small_msg_storage_t () { close (); }

    bool reserve (size_t count)
    {
        if (count <= capacity_)
            return true;
        if (count > (std::numeric_limits<size_t>::max) () / sizeof (zlink_msg_t)) {
            errno = ENOMEM;
            return false;
        }
        std::unique_ptr<zlink_msg_t[]> candidate (
          new (std::nothrow) zlink_msg_t[count]);
        if (!candidate) {
            errno = ENOMEM;
            return false;
        }
        // Growth only occurs before initialization or after a non-consuming
        // BUFFER_TOO_SMALL result, so no live frames need relocation.
        heap_ = std::move (candidate);
        capacity_ = count;
        return true;
    }

    bool prepare (napi_env env, size_t count)
    {
        if (!reserve (count)) {
            napi_throw_error (env, NULL, "message parts allocation failed");
            return false;
        }
        size_ = count;
        return true;
    }

    zlink_msg_t *data () { return heap_ ? heap_.get () : stack_; }
    size_t capacity () const { return capacity_; }
    size_t size () const { return size_; }
    zlink_msg_t &operator[] (size_t index) { return data ()[index]; }
    void own (size_t count) { size_ = count; }
    void release () { size_ = 0; }

    void close ()
    {
        if (size_ > 0)
            zlink_multipart_close (data (), size_);
        release ();
    }

  private:
    zlink_msg_t stack_[k_inline_message_part_count];
    std::unique_ptr<zlink_msg_t[]> heap_;
    size_t capacity_;
    size_t size_;
};

template <typename Receive>
int collect_recv_parts (small_msg_storage_t *parts, Receive receive)
{
    size_t count = 0;
    for (;;) {
        const int rc = receive (parts->data (), parts->capacity (), &count);
        if (rc == ZLINK_RECV_OK) {
            parts->own (count);
            return rc;
        }
        if (rc != ZLINK_RECV_BUFFER_TOO_SMALL || count <= parts->capacity ())
            return rc;
        // Core retains the entire record; retry only after growing the array.
        if (!parts->reserve (count))
            return ZLINK_RECV_INTERNAL_ERROR;
    }
}

struct send_close_stress_counts_t
{
    send_close_stress_counts_t ()
        : attempts (0), single_attempts (0), multipart_attempts (0),
          submitted (0), rejected_einval (0), shutdown (0),
          backpressured (0), other_submit (0), received_records (0),
          bad_records (0), bad_first_parts (0), bad_mixed_parts (0),
          bad_part_counts (0),
          close_ok (0), close_busy (0),
          close_shutdown (0), close_other (0)
    {
    }

    std::atomic<uint64_t> attempts;
    std::atomic<uint64_t> single_attempts;
    std::atomic<uint64_t> multipart_attempts;
    std::atomic<uint64_t> submitted;
    std::atomic<uint64_t> rejected_einval;
    std::atomic<uint64_t> shutdown;
    std::atomic<uint64_t> backpressured;
    std::atomic<uint64_t> other_submit;
    std::atomic<uint64_t> received_records;
    std::atomic<uint64_t> bad_records;
    std::atomic<uint64_t> bad_first_parts;
    std::atomic<uint64_t> bad_mixed_parts;
    std::atomic<uint64_t> bad_part_counts;
    std::atomic<uint64_t> close_ok;
    std::atomic<uint64_t> close_busy;
    std::atomic<uint64_t> close_shutdown;
    std::atomic<uint64_t> close_other;
};

struct stress_part_payload_t
{
    uint32_t magic;
    uint32_t sender;
    uint32_t sequence;
    uint32_t part_index;
    uint32_t part_count;
    uint32_t checksum;
};

static const uint32_t k_stress_payload_magic = 0x5a4c4e4b;

zlink_socket_type_t translate_socket_type (int32_t type)
{
    switch (type) {
        case ZLINK_SOCKET_PAIR:
            return ZLINK_SOCKET_PAIR;
        case ZLINK_SOCKET_PUB:
            return ZLINK_SOCKET_PUB;
        case ZLINK_SOCKET_SUB:
            return ZLINK_SOCKET_SUB;
        case ZLINK_SOCKET_DEALER:
            return ZLINK_SOCKET_DEALER;
        case ZLINK_SOCKET_ROUTER:
            return ZLINK_SOCKET_ROUTER;
        case ZLINK_SOCKET_XPUB:
            return ZLINK_SOCKET_XPUB;
        case ZLINK_SOCKET_XSUB:
            return ZLINK_SOCKET_XSUB;
        case ZLINK_SOCKET_STREAM:
            return ZLINK_SOCKET_STREAM;
        default:
            return static_cast<zlink_socket_type_t> (type);
    }
}

bool init_msg_from_bytes (zlink_msg_t *msg, const void *data, size_t len,
                          int *failure_result = NULL)
{
    const int result = zlink_msg_init_size (msg, len);
    if (result != ZLINK_CONFIG_OK) {
        if (failure_result)
            *failure_result = result;
        return false;
    }
    if (len > 0 && data)
        memcpy (zlink_msg_data (msg), data, len);
    return true;
}

int subscribe_parts (void *sock,
                     zlink_routing_id_t *routing_id,
                     char *topic,
                     size_t topic_capacity,
                     size_t *topic_len,
                     small_msg_storage_t *parts,
                     int32_t flags)
{
    const zlink_routing_id_t *source_rid = NULL;
    const int rc = collect_recv_parts (
      parts, [&] (zlink_msg_t *buffer, size_t capacity, size_t *count) {
          return zlink_subscribe (
            sock, &source_rid, topic, topic_capacity, topic_len,
            buffer, capacity, count, static_cast<zlink_recv_flags_t> (flags));
      });
    if (rc == ZLINK_RECV_OK)
        copy_routing_id (routing_id, source_rid);
    return rc;
}

uint32_t stress_payload_checksum (const stress_part_payload_t &payload)
{
    return payload.magic ^ payload.sender ^ payload.sequence
           ^ payload.part_index ^ payload.part_count;
}

bool init_stress_part (zlink_msg_t *part,
                       uint32_t sender,
                       uint32_t sequence,
                       uint32_t part_index,
                       uint32_t part_count)
{
    stress_part_payload_t payload;
    payload.magic = k_stress_payload_magic;
    payload.sender = sender;
    payload.sequence = sequence;
    payload.part_index = part_index;
    payload.part_count = part_count;
    payload.checksum = stress_payload_checksum (payload);
    return init_msg_from_bytes (part, &payload, sizeof (payload));
}

bool read_stress_part (zlink_msg_t *part, stress_part_payload_t *payload)
{
    if (!part || !payload || zlink_msg_size (part) != sizeof (*payload))
        return false;
    memcpy (payload, zlink_msg_data (part), sizeof (*payload));
    return payload->magic == k_stress_payload_magic
           && payload->checksum == stress_payload_checksum (*payload);
}

void run_send_close_stress_sender (void *sender,
                                   uint32_t sender_index,
                                   uint32_t iterations,
                                   uint64_t total_attempts,
                                   std::atomic<uint32_t> *ready,
                                   std::atomic<bool> *start,
                                   std::atomic<bool> *close_finished,
                                   send_close_stress_counts_t *counts)
{
    ready->fetch_add (1, std::memory_order_release);
    while (!start->load (std::memory_order_acquire))
        std::this_thread::yield ();

    for (uint32_t sequence = 0; sequence < iterations; ++sequence) {
        const uint32_t part_count = (sequence & 1u) == 0 ? 1u : 3u;
        if (part_count == 1)
            counts->single_attempts.fetch_add (1, std::memory_order_relaxed);
        else
            counts->multipart_attempts.fetch_add (1, std::memory_order_relaxed);
        const uint64_t attempt_number =
          counts->attempts.fetch_add (1, std::memory_order_release) + 1u;

        // Hold one known submit outside Core until close has sealed the
        // public handle. This makes the post-close ESHUTDOWN edge observable
        // without depending on scheduler timing or send throughput.
        if (attempt_number == total_attempts) {
            while (!close_finished->load (std::memory_order_acquire))
                std::this_thread::yield ();
        }

        zlink_msg_t parts[3];
        uint32_t initialized = 0;
        for (; initialized < part_count; ++initialized) {
            if (!init_stress_part (&parts[initialized], sender_index, sequence,
                                   initialized, part_count))
                break;
        }
        if (initialized != part_count) {
            zlink_multipart_close (parts, initialized);
            counts->other_submit.fetch_add (1, std::memory_order_relaxed);
            continue;
        }

        const int result = zlink_send (
          sender, parts, part_count, ZLINK_SEND_FLAGS_DONTWAIT, NULL, NULL);
        const int native_errno = result == ZLINK_SUBMIT_OK ? 0 : zlink_errno ();
        if (result == ZLINK_SUBMIT_OK) {
            counts->submitted.fetch_add (1, std::memory_order_relaxed);
        } else if ((result == ZLINK_SUBMIT_INVALID_ARGUMENT
                    || result == ZLINK_SUBMIT_INVALID_STATE)
                   && native_errno == EINVAL) {
            counts->rejected_einval.fetch_add (1, std::memory_order_relaxed);
        } else if (result == ZLINK_SUBMIT_TERMINATED && native_errno == ESHUTDOWN) {
            counts->shutdown.fetch_add (1, std::memory_order_relaxed);
        } else if (result == ZLINK_SUBMIT_BACKPRESSURED) {
            counts->backpressured.fetch_add (1, std::memory_order_relaxed);
        } else {
            counts->other_submit.fetch_add (1, std::memory_order_relaxed);
        }
    }
}

void run_send_close_stress_receiver (void *receiver,
                                     std::atomic<bool> *senders_done,
                                     send_close_stress_counts_t *counts)
{
    small_msg_storage_t parts;
    uint32_t empty_after_done = 0;
    while (!senders_done->load (std::memory_order_acquire)
           || empty_after_done < 10000u) {
        const zlink_routing_id_t *source_routing_id = NULL;
        const int result = collect_recv_parts (
          &parts, [&] (zlink_msg_t *buffer, size_t capacity, size_t *count) {
              return zlink_recv (receiver, &source_routing_id, buffer, capacity,
                                 count, ZLINK_RECV_FLAGS_DONTWAIT);
          });
        if (result == ZLINK_RECV_NO_DATA) {
            if (senders_done->load (std::memory_order_acquire))
                ++empty_after_done;
            std::this_thread::yield ();
            continue;
        }
        empty_after_done = 0;
        if (result != ZLINK_RECV_OK) {
            counts->bad_records.fetch_add (1, std::memory_order_relaxed);
            continue;
        }

        stress_part_payload_t first_payload = {};
        bool valid = parts.size () > 0
                     && read_stress_part (&parts[0], &first_payload)
                     && first_payload.part_index == 0;
        if (!valid)
            counts->bad_first_parts.fetch_add (1, std::memory_order_relaxed);
        for (size_t index = 1; index < parts.size (); ++index) {
            stress_part_payload_t payload;
            if (!read_stress_part (&parts[index], &payload)
                || payload.sender != first_payload.sender
                || payload.sequence != first_payload.sequence
                || payload.part_count != first_payload.part_count
                || payload.part_index != index) {
                counts->bad_mixed_parts.fetch_add (1, std::memory_order_relaxed);
                valid = false;
            }
        }
        if (parts.size () != first_payload.part_count) {
            counts->bad_part_counts.fetch_add (1, std::memory_order_relaxed);
            valid = false;
        }
        parts.close ();
        counts->received_records.fetch_add (1, std::memory_order_relaxed);
        if (!valid)
            counts->bad_records.fetch_add (1, std::memory_order_relaxed);
    }
}

void run_send_close_stress_closer (void *sender,
                                   uint64_t close_after_attempts,
                                   std::atomic<bool> *close_finished,
                                   send_close_stress_counts_t *counts)
{
    while (counts->attempts.load (std::memory_order_acquire)
           < close_after_attempts)
        std::this_thread::yield ();

    for (;;) {
        const int result = zlink_close (sender);
        if (result == ZLINK_CLOSE_OK) {
            counts->close_ok.fetch_add (1, std::memory_order_relaxed);
            break;
        }
        if (result == ZLINK_CLOSE_BUSY) {
            counts->close_busy.fetch_add (1, std::memory_order_relaxed);
            std::this_thread::yield ();
            continue;
        }
        if (result == ZLINK_CLOSE_SHUTDOWN) {
            counts->close_shutdown.fetch_add (1, std::memory_order_relaxed);
            break;
        }
        counts->close_other.fetch_add (1, std::memory_order_relaxed);
        break;
    }
    close_finished->store (true, std::memory_order_release);
}

napi_value create_recv_message_value (napi_env env,
                                      const zlink_routing_id_t &routing_id,
                                      zlink_msg_t *parts,
                                      size_t part_count,
                                      napi_value allocator,
                                      napi_value routing_id_storage = NULL)
{
    // Hot path: this is an internal raw shape consumed by the TypeScript
    // materializer, not a public Received object. Do not add unused per-
    // message fields here; each property set is paid on every recv().
    if (part_count > 1 && routing_id.size == 0) {
        // Plain multipart receives need only their owned payload Buffers.
        // Returning the array directly avoids an envelope and one snapshot
        // object per part while preserving the public Message[] shape.
        return create_received_message_buffers (env, parts, part_count, allocator);
    }

    napi_value obj;
    napi_create_object (env, &obj);

    if (part_count == 1) {
        // A one-part receive needs neither a parts array nor a part snapshot.
        // Allocate the payload as a JS-owned Buffer immediately. This keeps
        // data() and close() on the JS side for every payload size.
        napi_value data = create_received_message_buffer (env, &parts[0], allocator);
        if (!data)
            return NULL;
        napi_set_named_property (env, obj, "data", data);
        if (routing_id.size > 0) {
            napi_value rid = create_routing_id_value_reusing (
              env, routing_id, routing_id_storage);
            napi_set_named_property (env, obj, "routingId", rid);
        }
        return obj;
    }

    napi_value parts_array;
    napi_create_array_with_length (env, part_count, &parts_array);
    for (size_t i = 0; i < part_count; ++i) {
        napi_value part;
        if (routing_id.size > 0) {
            // Routed relays usually submit these parts again without reading
            // their payload. Preserve each native frame until Message.data()
            // is requested instead of copying it into a Buffer eagerly.
            napi_create_object (env, &part);
            napi_value native_message = adopt_message_as_native_frame_value (
              env, &parts[i]);
            if (!native_message)
                return NULL;
            napi_set_named_property (env, part, "nativeMessage", native_message);
        } else {
            part = create_message_snapshot_value (env, &parts[i], allocator);
        }
        if (!part)
            return NULL;
        napi_set_element (env, parts_array, static_cast<uint32_t> (i), part);
    }

    napi_set_named_property (env, obj, "parts", parts_array);
    if (routing_id.size > 0) {
        napi_value rid = create_routing_id_value_reusing (
          env, routing_id, routing_id_storage);
        napi_set_named_property (env, obj, "routingId", rid);
    }
    return obj;
}

napi_value create_router_recv_message_value (napi_env env,
                                             const zlink_routing_id_t &routing_id,
                                             uint64_t reply_token,
                                             uint64_t route_generation,
                                             zlink_msg_t *parts,
                                             size_t part_count,
                                             napi_value allocator,
                                             uint32_t managed_part_limit,
                                             napi_value routing_id_storage)
{
    // managed_part_limit is the caller's runtime Buffer pool threshold, and
    // zero keeps every part native. A part at or above the threshold would not
    // come from Node's small-buffer pool, so an eager copy gains nothing.
    const bool prefers_managed = managed_part_limit != 0;
    const bool use_managed_parts = prefers_managed
      && std::none_of (parts, parts + part_count, [managed_part_limit] (const zlink_msg_t &part) {
          return zlink_msg_size (&part) >= managed_part_limit;
      });
    // A reader that asked for managed storage but holds a large part keeps
    // the unchanged multipart receive shape.
    const bool uses_snapshot_parts =
      prefers_managed && !use_managed_parts && part_count > 1;
    napi_value obj = NULL;
    napi_property_descriptor properties[4];
    size_t property_count = 0;

    if (uses_snapshot_parts) {
        obj = create_recv_message_value (
          env, routing_id, parts, part_count, allocator, routing_id_storage);
    } else if (use_managed_parts) {
        // Terminal readers own JS Buffers for the whole record. Materialize
        // every part before returning so payload access and close stay on the
        // JS side regardless of multipart width.
        obj = create_received_message_buffers (env, parts, part_count, allocator);
    } else {
        napi_value payload;
        const char *payload_name;
        if (part_count == 1) {
            payload = adopt_message_as_native_frame_value (env, &parts[0]);
            if (!payload)
                return NULL;
            payload_name = "nativeMessage";
        } else {
            if (napi_create_array_with_length (env, part_count, &payload) != napi_ok)
                return NULL;
            for (size_t i = 0; i < part_count; ++i) {
                napi_value frame = adopt_message_as_native_frame_value (env, &parts[i]);
                if (!frame
                    || napi_set_element (env, payload, static_cast<uint32_t> (i), frame)
                         != napi_ok)
                    return NULL;
            }
            payload_name = "nativeFrames";
        }
        if (napi_create_object (env, &obj) != napi_ok)
            return NULL;
        properties[property_count++] =
          {payload_name, NULL, NULL, NULL, NULL, payload, napi_default_jsproperty, NULL};
    }
    if (!obj)
        return NULL;
    if (!uses_snapshot_parts) {
        napi_value rid = create_routing_id_value_reusing (
          env, routing_id, routing_id_storage);
        if (!rid)
            return NULL;
        properties[property_count++] =
          {"routingId", NULL, NULL, NULL, NULL, rid, napi_default_jsproperty, NULL};
    }
    if (reply_token != 0) {
        napi_value value;
        if (napi_create_bigint_uint64 (env, reply_token, &value) != napi_ok)
            return NULL;
        properties[property_count++] =
          {"replyToken", NULL, NULL, NULL, NULL, value, napi_default_jsproperty, NULL};
    }
    napi_value generation;
    if (napi_create_bigint_uint64 (env, route_generation, &generation) != napi_ok)
        return NULL;
    properties[property_count++] =
      {"routeGeneration", NULL, NULL, NULL, NULL, generation, napi_default_jsproperty, NULL};
    // One define call owns the envelope's root fields; defining (not assigning)
    // also keeps inherited setters out of the receive path.
    if (napi_define_properties (env, obj, property_count, properties) != napi_ok)
        return NULL;
    return obj;
}

int router_recv_message_value (napi_env env,
                               void *router,
                               int32_t flags,
                               napi_value allocator,
                               uint32_t managed_part_limit,
                               napi_value routing_id_storage,
                               napi_value *out)
{
    const zlink_routing_id_t *peer_rid_ptr = NULL;
    zlink_routing_id_t peer_rid;
    uint64_t reply_token = 0;
    small_msg_storage_t parts;
    const int rc = collect_recv_parts (
      &parts, [&] (zlink_msg_t *buffer, size_t capacity, size_t *count) {
          return zlink_router_recv (
            router, &peer_rid_ptr, &reply_token, buffer, capacity, count,
            static_cast<zlink_recv_flags_t> (flags));
      });
    if (rc != ZLINK_RECV_OK)
        return rc;
    // Core keeps this value only until the next data receive on the socket.
    const uint64_t route_generation = zlink_router_recv_route_generation (router);
    copy_routing_id (&peer_rid, peer_rid_ptr);
    *out = create_router_recv_message_value (
      env, peer_rid, reply_token, route_generation, parts.data (), parts.size (),
      allocator, managed_part_limit, routing_id_storage);
    parts.close ();
    if (!*out)
        return ZLINK_RECV_INTERNAL_ERROR;
    return ZLINK_RECV_OK;
}

napi_value create_subscription_event_value (napi_env env,
                                            const zlink_routing_id_t &routing_id,
                                            int subscribed,
                                            const char *topic,
                                            size_t topic_len)
{
    napi_value obj;
    napi_create_object (env, &obj);

    napi_value rid = create_routing_id_value (env, routing_id);
    napi_value topic_value;
    napi_create_string_utf8 (env, topic ? topic : "", topic ? topic_len : 0, &topic_value);
    napi_value subscribed_value;
    napi_get_boolean (env, subscribed != 0, &subscribed_value);

    napi_set_named_property (env, obj, "routingId", rid);
    napi_set_named_property (env, obj, "topic", topic_value);
    napi_set_named_property (env, obj, "subscribed", subscribed_value);
    return obj;
}

napi_value create_socket_monitor_event_value (napi_env env, const zlink_monitor_event_t &event)
{
    napi_value obj;
    napi_create_object (env, &obj);

    napi_value value;
    napi_create_int64 (env, static_cast<int64_t> (event.event), &value);
    napi_set_named_property (env, obj, "event", value);

    napi_create_bigint_uint64 (env, event.value, &value);
    napi_set_named_property (env, obj, "value", value);

    napi_value routing_id = create_routing_id_value (env, event.routing_id);
    napi_set_named_property (env, obj, "routingId", routing_id);

    napi_value local;
    napi_create_string_utf8 (env, event.local_addr, NAPI_AUTO_LENGTH, &local);
    napi_set_named_property (env, obj, "local", local);

    napi_value remote;
    napi_create_string_utf8 (env, event.remote_addr, NAPI_AUTO_LENGTH, &remote);
    napi_set_named_property (env, obj, "remote", remote);

    napi_value bigint;
    napi_create_bigint_uint64 (env, event.connection_id, &bigint);
    napi_set_named_property (env, obj, "connectionId", bigint);

    napi_create_uint32 (env, event.transport_lane, &value);
    napi_set_named_property (env, obj, "transportLane", value);

    napi_create_uint32 (env, event.flags, &value);
    napi_set_named_property (env, obj, "flags", value);

    return obj;
}

napi_value create_subscribed_value (napi_env env,
                                    const zlink_routing_id_t &routing_id,
                                    const char *topic,
                                    size_t topic_len,
                                    zlink_msg_t *parts,
                                    size_t part_count, napi_value allocator)
{
    napi_value obj;

    if (routing_id.size == 0) {
        napi_value payload = part_count == 1
          ? create_received_message_buffer (env, &parts[0], allocator)
          : create_received_message_buffers (env, parts, part_count, allocator);
        if (!payload)
            return NULL;
        napi_value topic_value;
        napi_create_string_utf8 (env, topic ? topic : "", topic ? topic_len : 0, &topic_value);
        napi_create_array_with_length (env, 2, &obj);
        napi_set_element (env, obj, 0, payload);
        napi_set_element (env, obj, 1, topic_value);
        return obj;
    }

    napi_create_object (env, &obj);
    if (part_count == 1) {
        napi_value data = create_received_message_buffer (env, &parts[0], allocator);
        if (!data)
            return NULL;
        napi_set_named_property (env, obj, "data", data);
    } else {
        napi_value parts_array;
        napi_create_array_with_length (env, part_count, &parts_array);
        for (size_t i = 0; i < part_count; ++i) {
            napi_value part = create_message_snapshot_value (env, &parts[i], allocator);
            napi_set_element (env, parts_array, static_cast<uint32_t> (i), part);
        }
        napi_set_named_property (env, obj, "parts", parts_array);
    }

    napi_value topic_value;
    napi_create_string_utf8 (env, topic ? topic : "", topic ? topic_len : 0, &topic_value);

    napi_value rid = create_routing_id_value (env, routing_id);
    napi_set_named_property (env, obj, "routingId", rid);
    napi_set_named_property (env, obj, "topic", topic_value);
    return obj;
}

} // namespace

namespace
{
// Throws an Error that carries the errno read right after the failed Core call.
// JavaScript reads that property, never a later zlink_errno(): N-API and V8
// work between the throw and the catch may overwrite errno.
napi_value throw_native_error (napi_env env, const char *message, int native_errno, const int *result)
{
    napi_value text;
    napi_value error;
    napi_create_string_utf8 (env, message, NAPI_AUTO_LENGTH, &text);
    napi_create_error (env, NULL, text, &error);
    napi_value errno_value;
    napi_create_int32 (env, native_errno, &errno_value);
    napi_set_named_property (env, error, "nativeErrno", errno_value);
    if (result)
        set_int64_property (env, error, "nativeResult", *result);
    napi_throw (env, error);
    return NULL;
}
} // namespace

napi_value throw_last_error (napi_env env, const char *prefix)
{
    const int err = zlink_errno ();
    const char *msg = zlink_strerror (err);
    char buf[256];
    snprintf (buf, sizeof (buf), "%s: %s", prefix, msg ? msg : "error");
    return throw_native_error (env, buf, err, NULL);
}

napi_value throw_result_error (napi_env env, const char *prefix, int result)
{
    const int err = zlink_errno ();
    const char *msg = zlink_strerror (err);
    char buf[256];
    snprintf (buf, sizeof (buf), "%s: %s", prefix, msg ? msg : "error");
    return throw_native_error (env, buf, err, &result);
}

std::string get_string (napi_env env, napi_value val)
{
    size_t len = 0;
    napi_get_value_string_utf8 (env, val, NULL, 0, &len);
    std::string out (len, '\0');
    napi_get_value_string_utf8 (env, val, out.data (), len + 1, &len);
    return out;
}

const char *get_c_string_arg (
  napi_env env, napi_value val, char *stack_buf, size_t stack_buf_size, std::string *heap_buf)
{
    size_t len = 0;
    napi_get_value_string_utf8 (env, val, NULL, 0, &len);
    if (len + 1 <= stack_buf_size) {
        napi_get_value_string_utf8 (env, val, stack_buf, stack_buf_size, &len);
        return stack_buf;
    }
    heap_buf->assign (len, '\0');
    napi_get_value_string_utf8 (env, val, heap_buf->data (), len + 1, &len);
    return heap_buf->c_str ();
}

bool get_uint64_like (napi_env env, napi_value value, uint64_t *out);

static void close_built_msg_vector (std::vector<zlink_msg_t> *parts, size_t built)
{
    if (!parts)
        return;
    for (size_t i = 0; i < built; ++i)
        zlink_msg_close (&(*parts)[i]);
    parts->clear ();
}

static void close_built_msg_storage (small_msg_storage_t *parts, size_t built)
{
    if (!parts)
        return;
    for (size_t index = 0; index < built; ++index)
        zlink_msg_close (&(*parts)[index]);
    parts->release ();
}

bool build_msg_vector (napi_env env, napi_value arr, std::vector<zlink_msg_t> *out)
{
    uint32_t len = 0;
    if (napi_get_array_length (env, arr, &len) != napi_ok) {
        napi_throw_type_error (env, NULL, "parts must be an array");
        return false;
    }
    out->clear ();
    out->resize (len);
    size_t built = 0;
    for (uint32_t i = 0; i < len; i++) {
        napi_value val;
        if (napi_get_element (env, arr, i, &val) != napi_ok) {
            for (size_t j = 0; j < built; j++)
                zlink_msg_close (&(*out)[j]);
            napi_throw_type_error (env, NULL, "parts element read failed");
            return false;
        }
        if (!init_msg_from_value (env, val, &(*out)[i])) {
            close_built_msg_vector (out, built);
            return false;
        }
        built++;
    }
    return true;
}

bool build_msg_vector_or_single (napi_env env, napi_value value, std::vector<zlink_msg_t> *out)
{
    bool is_array = false;
    if (napi_is_array (env, value, &is_array) == napi_ok && is_array)
        return build_msg_vector (env, value, out);

    out->clear ();
    out->resize (1);
    if (!init_msg_from_value (env, value, &(*out)[0])) {
        out->clear ();
        return false;
    }
    return true;
}

struct send_source_frame_t
{
    native_message_frame_handle_t *handle;
    napi_value snapshot;
};

// Keep the source handles found during staging alive through the submit call.
class send_source_frames_t
{
  public:
    bool add (napi_env env, const send_source_frame_t &source, size_t part_count)
    {
        if (count_ == k_inline_message_part_count) {
            overflow_.reset (new (std::nothrow)
              send_source_frame_t[part_count - k_inline_message_part_count]);
            if (!overflow_) {
                napi_throw_error (env, NULL, "send source frames allocation failed");
                return false;
            }
        }
        if (count_ < k_inline_message_part_count)
            inline_[count_] = source;
        else
            overflow_[count_ - k_inline_message_part_count] = source;
        ++count_;
        return true;
    }

    void consume (napi_env env);

  private:
    send_source_frame_t inline_[k_inline_message_part_count];
    std::unique_ptr<send_source_frame_t[]> overflow_;
    size_t count_ = 0;
};

static bool init_msg_from_value_with_source (
  napi_env env, napi_value value, zlink_msg_t *msg, send_source_frame_t *source);

static bool stage_msg_part (napi_env env, napi_value value, zlink_msg_t *slot,
                            bool *contains_native_frame,
                            send_source_frames_t *send_sources, size_t part_count)
{
    send_source_frame_t source = {};
    if (!init_msg_from_value_with_source (env, value, slot, &source))
        return false;
    if (source.handle) {
        if (contains_native_frame)
            *contains_native_frame = true;
        if (send_sources && !send_sources->add (env, source, part_count)) {
            zlink_msg_close (slot);
            return false;
        }
    }
    return true;
}

static bool build_msg_vector (napi_env env, napi_value arr, small_msg_storage_t *out,
                              bool *contains_native_frame,
                              send_source_frames_t *send_sources)
{
    uint32_t len = 0;
    if (napi_get_array_length (env, arr, &len) != napi_ok) {
        napi_throw_type_error (env, NULL, "parts must be an array");
        return false;
    }
    if (!out->prepare (env, len))
        return false;
    size_t built = 0;
    for (uint32_t index = 0; index < len; ++index) {
        napi_value value;
        if (napi_get_element (env, arr, index, &value) != napi_ok) {
            close_built_msg_storage (out, built);
            napi_throw_type_error (env, NULL, "parts element read failed");
            return false;
        }
        if (!stage_msg_part (env, value, &(*out)[index], contains_native_frame,
                             send_sources, len)) {
            close_built_msg_storage (out, built);
            return false;
        }
        ++built;
    }
    return true;
}

static bool build_msg_vector_or_single (
  napi_env env, napi_value value, small_msg_storage_t *out,
  bool *contains_native_frame, send_source_frames_t *send_sources = NULL)
{
    if (contains_native_frame)
        *contains_native_frame = false;
    bool is_array = false;
    if (napi_is_array (env, value, &is_array) == napi_ok && is_array)
        return build_msg_vector (env, value, out, contains_native_frame, send_sources);

    if (!out->prepare (env, 1))
        return false;
    if (!stage_msg_part (env, value, &(*out)[0], contains_native_frame, send_sources, 1)) {
        out->release ();
        return false;
    }
    return true;
}

void close_msg_vector (std::vector<zlink_msg_t> &parts)
{
    for (size_t i = 0; i < parts.size (); i++)
        zlink_msg_close (&parts[i]);
}

bool get_uint64_like (napi_env env, napi_value value, uint64_t *out)
{
    bool lossless = false;
    if (napi_get_value_bigint_uint64 (env, value, out, &lossless) == napi_ok)
        return true;

    napi_valuetype type = napi_undefined;
    if (napi_typeof (env, value, &type) != napi_ok)
        return false;
    if (type == napi_number) {
        double number = 0;
        if (napi_get_value_double (env, value, &number) != napi_ok || number < 0)
            return false;
        *out = static_cast<uint64_t> (number);
        return true;
    }

    napi_value coerced;
    if (napi_coerce_to_string (env, value, &coerced) != napi_ok)
        return false;
    std::string text = get_string (env, coerced);
    char *end = NULL;
    errno = 0;
    unsigned long long parsed = strtoull (text.c_str (), &end, 10);
    if (errno != 0 || end == text.c_str () || (end && *end != '\0'))
        return false;
    *out = static_cast<uint64_t> (parsed);
    return true;
}

bool init_msg_from_value (napi_env env,
                          napi_value value,
                          zlink_msg_t *msg,
                          bool *contains_native_frame)
{
    send_source_frame_t source = {};
    const bool initialized =
      init_msg_from_value_with_source (env, value, msg, &source);
    if (contains_native_frame)
        *contains_native_frame = source.handle != NULL;
    return initialized;
}

static bool init_msg_from_value_with_source (
  napi_env env, napi_value value, zlink_msg_t *msg, send_source_frame_t *source)
{
    bool is_buf = false;
    if (napi_is_buffer (env, value, &is_buf) == napi_ok && is_buf) {
        void *data = NULL;
        size_t len = 0;
        if (napi_get_buffer_info (env, value, &data, &len) != napi_ok) {
            napi_throw_type_error (env, NULL, "send buffer invalid");
            return false;
        }
        int failure_result = ZLINK_CONFIG_OK;
        if (!init_msg_from_bytes (msg, data, len, &failure_result)) {
            throw_result_error (env, "message initialization failed", failure_result);
            return false;
        }
        return true;
    }

    native_message_frame_handle_t *handle = NULL;
    napi_get_value_external (env, value, reinterpret_cast<void **> (&handle));
    napi_value snapshot = NULL;
    if (!handle || !handle->frame) {
        handle = NULL;
        bool has_native_message = false;
        if (napi_has_named_property (env, value, "nativeMessage", &has_native_message) != napi_ok) {
            napi_throw_type_error (env, NULL, "message snapshot native frame lookup failed");
            return false;
        }
        if (has_native_message) {
            napi_value native_message;
            if (napi_get_named_property (env, value, "nativeMessage", &native_message) != napi_ok) {
                napi_throw_type_error (env, NULL, "message snapshot native frame read failed");
                return false;
            }
            if (napi_get_value_external (
                  env, native_message, reinterpret_cast<void **> (&handle)) != napi_ok
                || !handle || !handle->frame) {
                napi_throw_type_error (env, NULL, "message snapshot native frame is invalid");
                return false;
            }
            snapshot = value;
        }
    }
    if (handle) {
        const int init_result = zlink_msg_init (msg);
        if (init_result != ZLINK_CONFIG_OK) {
            throw_result_error (env, "message initialization failed", init_result);
            return false;
        }
        const int copy_result = zlink_msg_copy (msg, &handle->frame->message);
        if (copy_result != ZLINK_CONFIG_OK) {
            throw_result_error (env, "message copy failed", copy_result);
            zlink_msg_close (msg);
            return false;
        }
        *source = {handle, snapshot};
        return true;
    }

    napi_value data_value;
    if (napi_get_named_property (env, value, "data", &data_value) != napi_ok) {
        napi_throw_type_error (env, NULL, "message must be a Buffer or message snapshot");
        return false;
    }
    void *data = NULL;
    size_t len = 0;
    if (napi_get_buffer_info (env, data_value, &data, &len) != napi_ok) {
        napi_throw_type_error (env, NULL, "message snapshot data must be a Buffer");
        return false;
    }
    int failure_result = ZLINK_CONFIG_OK;
    if (!init_msg_from_bytes (msg, data, len, &failure_result)) {
        throw_result_error (env, "message initialization failed", failure_result);
        return false;
    }

    return true;
}

static void detach_native_message_view (napi_env env, napi_value snapshot)
{
    napi_value data;
    bool has_data = false;
    if (napi_has_named_property (env, snapshot, "data", &has_data) == napi_ok && has_data
        && napi_get_named_property (env, snapshot, "data", &data) == napi_ok) {
        napi_value array_buffer;
        if (napi_get_named_property (env, data, "buffer", &array_buffer) == napi_ok)
            napi_detach_arraybuffer (env, array_buffer);
    }
}

static void close_native_message_handle (native_message_frame_handle_t *handle)
{
    native_message_frame_t *frame = handle->frame;
    handle->frame = NULL;
    release_native_message_frame (frame);
}

void send_source_frames_t::consume (napi_env env)
{
    for (size_t index = 0; index < count_; ++index) {
        const send_source_frame_t &source = index < k_inline_message_part_count
          ? inline_[index] : overflow_[index - k_inline_message_part_count];
        native_message_frame_handle_t *handle = source.handle;
        native_message_frame_t *frame = handle->frame;
        if (!frame)
            continue; // The same Message can occur in multiple slots.
        if (source.snapshot)
            detach_native_message_view (env, source.snapshot);
        // A detached external Buffer may keep the frame allocation alive
        // until its finalizer runs. Release the Core payload now in that case.
        if (frame->references.load (std::memory_order_relaxed) > 1) {
            zlink_msg_close (&frame->message);
            zlink_msg_init (&frame->message);
        }
        close_native_message_handle (handle);
    }
}

void consume_native_message_value (napi_env env, napi_value value)
{
    bool is_array = false;
    if (napi_is_array (env, value, &is_array) == napi_ok && is_array) {
        uint32_t length = 0;
        napi_get_array_length (env, value, &length);
        for (uint32_t index = 0; index < length; ++index) {
            napi_value part;
            if (napi_get_element (env, value, index, &part) == napi_ok)
                consume_native_message_value (env, part);
        }
        return;
    }
    native_message_frame_handle_t *direct_handle = NULL;
    if (napi_get_value_external (
          env, value, reinterpret_cast<void **> (&direct_handle)) == napi_ok
        && direct_handle && direct_handle->frame) {
        zlink_msg_close (&direct_handle->frame->message);
        zlink_msg_init (&direct_handle->frame->message);
        return;
    }
    napi_valuetype value_type = napi_undefined;
    if (napi_typeof (env, value, &value_type) != napi_ok || value_type != napi_object)
        return;
    // HOT PATH: init_msg_from_value copies napi_is_buffer parts as
    // bytes, so they never carry Message ownership. Skip the property probe,
    // which walks the whole Buffer prototype chain on every successful send.
    bool is_buffer = false;
    if (napi_is_buffer (env, value, &is_buffer) == napi_ok && is_buffer)
        return;
    bool has_native_message = false;
    if (napi_has_named_property (env, value, "nativeMessage", &has_native_message) != napi_ok
        || !has_native_message)
        return;
    napi_value native_message;
    native_message_frame_handle_t *handle = NULL;
    if (napi_get_named_property (env, value, "nativeMessage", &native_message) != napi_ok
        || napi_get_value_external (
             env, native_message, reinterpret_cast<void **> (&handle)) != napi_ok
        || !handle || !handle->frame)
        return;
    detach_native_message_view (env, value);
    zlink_msg_close (&handle->frame->message);
    zlink_msg_init (&handle->frame->message);
}

napi_value message_from_buffer (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 1) {
        napi_throw_type_error (env, NULL, "messageFromBuffer requires a Buffer");
        return NULL;
    }
    void *data = NULL;
    size_t size = 0;
    if (napi_get_buffer_info (env, argv[0], &data, &size) != napi_ok) {
        napi_throw_type_error (env, NULL, "messageFromBuffer requires a Buffer");
        return NULL;
    }
    native_message_frame_t *frame = new (std::nothrow) native_message_frame_t;
    if (!frame) {
        napi_throw_error (env, NULL, "native message frame allocation failed");
        return NULL;
    }
    int init_result = ZLINK_CONFIG_OK;
    if (!init_msg_from_bytes (&frame->message, data, size, &init_result)) {
        napi_value failure = throw_result_error (env, "message native allocation failed", init_result);
        delete frame;
        return failure;
    }
    // Message.from() can be submitted without exposing data().  Defer the
    // external Buffer view until JavaScript actually asks for it.
    return create_native_message_value (env, frame, false);
}

napi_value message_allocate (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    int64_t size = 0;
    if (argc < 1 || napi_get_value_int64 (env, argv[0], &size) != napi_ok || size < 0) {
        napi_throw_range_error (env, NULL, "messageAllocate requires a non-negative size");
        return NULL;
    }
    native_message_frame_t *frame = new (std::nothrow) native_message_frame_t;
    if (!frame) {
        napi_throw_error (env, NULL, "native message frame allocation failed");
        return NULL;
    }
    const int init_result = zlink_msg_init_size (&frame->message, static_cast<size_t> (size));
    if (init_result != ZLINK_CONFIG_OK) {
        const int native_errno = zlink_errno ();
        delete frame;
        return throw_native_error (env, "message native allocation failed", native_errno,
                                   &init_result);
    }
    // Allocation owns native storage immediately; its JavaScript Buffer view
    // is created lazily by Message.data().
    return create_native_message_value (env, frame, false);
}

napi_value message_frame_data (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 1) {
        napi_throw_type_error (env, NULL, "messageFrameData requires a native message frame");
        return NULL;
    }
    native_message_frame_t *frame = get_native_message_frame (
      env, argv[0], "messageFrameData requires a native message frame");
    if (!frame)
        return NULL;
    return create_native_message_data_buffer (env, frame);
}

napi_value message_frame_copy_data (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 1) {
        napi_throw_type_error (env, NULL, "messageFrameCopyData requires a native message frame");
        return NULL;
    }
    native_message_frame_t *frame = get_native_message_frame (
      env, argv[0], "messageFrameCopyData requires a native message frame");
    if (!frame)
        return NULL;
    return create_buffer_copy_or_empty (
      env, zlink_msg_data (&frame->message), zlink_msg_size (&frame->message));
}

napi_value message_frame_copy (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 1) {
        napi_throw_type_error (env, NULL, "messageFrameCopy requires a native message frame");
        return NULL;
    }
    native_message_frame_t *source = get_native_message_frame (
      env, argv[0], "messageFrameCopy requires a native message frame");
    if (!source)
        return NULL;

    native_message_frame_t *copy = acquire_native_message_frame ();
    if (!copy) {
        napi_throw_error (env, NULL, "native message frame allocation failed");
        return NULL;
    }
    const int init_result = zlink_msg_init (&copy->message);
    if (init_result != ZLINK_CONFIG_OK) {
        const int native_errno = zlink_errno ();
        recycle_native_message_frame (copy);
        return throw_native_error (env, "message copy destination init failed", native_errno,
                                   &init_result);
    }
    const int copy_result = zlink_msg_copy (&copy->message, &source->message);
    if (copy_result != ZLINK_CONFIG_OK) {
        const int native_errno = zlink_errno ();
        zlink_msg_close (&copy->message);
        recycle_native_message_frame (copy);
        return throw_native_error (env, "message copy failed", native_errno, &copy_result);
    }
    return create_native_message_value (env, copy, false);
}

static void detach_message_buffer (napi_env env, napi_value value)
{
    if (value == NULL)
        return;
    bool is_buffer = false;
    if (napi_is_buffer (env, value, &is_buffer) != napi_ok || !is_buffer)
        return;
    napi_value array_buffer;
    if (napi_get_named_property (env, value, "buffer", &array_buffer) == napi_ok)
        napi_detach_arraybuffer (env, array_buffer);
}

napi_value message_frame_move (napi_env env, napi_callback_info info)
{
    napi_value argv[4];
    size_t argc = 4;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 2) {
        napi_throw_type_error (
          env, NULL,
          "messageFrameMove requires destination and source native message frames");
        return NULL;
    }
    native_message_frame_t *destination = get_native_message_frame (
      env, argv[0], "messageFrameMove destination is invalid");
    if (!destination)
        return NULL;
    native_message_frame_t *source = get_native_message_frame (
      env, argv[1], "messageFrameMove source is invalid");
    if (!source)
        return NULL;
    if (destination == source) {
        napi_throw_type_error (env, NULL, "messageFrameMove requires distinct frames");
        return NULL;
    }
    const int move_result = zlink_msg_move (&destination->message, &source->message);
    if (move_result != ZLINK_CONFIG_OK)
        return throw_result_error (env, "message move failed", move_result);

    // Any previously exposed Buffer points at the pre-move storage. Invalidate
    // those views after the ownership transfer before JavaScript can observe
    // either wrapper again.
    if (argc > 2)
        detach_message_buffer (env, argv[2]);
    if (argc > 3)
        detach_message_buffer (env, argv[3]);

    napi_value out;
    napi_get_undefined (env, &out);
    return out;
}

napi_value message_frame_ref_count (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 1) {
        napi_throw_type_error (
          env, NULL, "messageFrameRefCount requires a native message frame");
        return NULL;
    }
    native_message_frame_t *frame = get_native_message_frame (
      env, argv[0], "messageFrameRefCount requires a native message frame");
    if (!frame)
        return NULL;
    zlink_config_result_t error = ZLINK_CONFIG_OK;
    const int ref_count = zlink_msg_refcnt (&frame->message, &error);
    if (error != ZLINK_CONFIG_OK)
        return throw_result_error (env, "message refcount failed", error);
    napi_value out;
    napi_create_int32 (env, ref_count, &out);
    return out;
}

napi_value message_frame_size (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 1) {
        napi_throw_type_error (env, NULL, "messageFrameSize requires a native message frame");
        return NULL;
    }
    native_message_frame_t *frame = get_native_message_frame (
      env, argv[0], "messageFrameSize requires a native message frame");
    if (!frame)
        return NULL;
    napi_value size;
    napi_create_double (env, static_cast<double> (zlink_msg_size (&frame->message)), &size);
    return size;
}

napi_value message_frame_close (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    native_message_frame_handle_t *handle = NULL;
    if (argc < 1
        || napi_get_value_external (
             env, argv[0], reinterpret_cast<void **> (&handle)) != napi_ok
        || !handle) {
        napi_throw_type_error (env, NULL, "messageFrameClose requires a native message frame");
        return NULL;
    }
    close_native_message_handle (handle);
    napi_value out;
    napi_get_undefined (env, &out);
    return out;
}

napi_value version (napi_env env, napi_callback_info info)
{
    int major = 0, minor = 0, patch = 0;
    zlink_version (&major, &minor, &patch);
    napi_value arr;
    napi_create_array_with_length (env, 3, &arr);
    napi_value v0, v1, v2;
    napi_create_int32 (env, major, &v0);
    napi_create_int32 (env, minor, &v1);
    napi_create_int32 (env, patch, &v2);
    napi_set_element (env, arr, 0, v0);
    napi_set_element (env, arr, 1, v1);
    napi_set_element (env, arr, 2, v2);
    return arr;
}

napi_value strerror_value (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    int32_t errnum = 0;
    if (argc >= 1)
        napi_get_value_int32 (env, argv[0], &errnum);

    const char *message = zlink_strerror (errnum);
    napi_value out;
    napi_create_string_utf8 (env, message ? message : "", NAPI_AUTO_LENGTH, &out);
    return out;
}

napi_value has (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 1) {
        napi_throw_type_error (env, NULL, "has requires a capability string");
        return NULL;
    }

    std::string capability = get_string (env, argv[0]);
    napi_value out;
    napi_get_boolean (env, zlink_has (capability.c_str ()), &out);
    return out;
}

napi_value proxy (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 2) {
        napi_throw_type_error (env, NULL, "proxy requires frontend and backend");
        return NULL;
    }

    void *frontend = NULL;
    void *backend = NULL;
    void *capture = NULL;
    napi_get_value_external (env, argv[0], &frontend);
    napi_get_value_external (env, argv[1], &backend);
    if (argc >= 3) {
        napi_valuetype capture_type = napi_undefined;
        napi_typeof (env, argv[2], &capture_type);
        if (capture_type != napi_undefined && capture_type != napi_null)
            napi_get_value_external (env, argv[2], &capture);
    }

    const zlink_config_result_t result = zlink_proxy (frontend, backend, capture);
    if (result != ZLINK_CONFIG_OK)
        return throw_result_error (env, "proxy failed", result);
    napi_value out;
    napi_get_undefined (env, &out);
    return out;
}

napi_value sleep (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    int32_t seconds = 0;
    if (argc >= 1)
        napi_get_value_int32 (env, argv[0], &seconds);

    zlink_sleep (seconds);
    napi_value out;
    napi_get_undefined (env, &out);
    return out;
}

napi_value ctx_new (napi_env env, napi_callback_info info)
{
    background_termination_t *node =
      new (std::nothrow) background_termination_t {NULL, NULL};
    if (!node) {
        napi_throw_error (env, NULL, "context termination slot allocation failed");
        return NULL;
    }
    void *ctx = zlink_ctx_new ();
    if (!ctx) {
        delete node;
        return throw_last_error (env, "ctx_new failed");
    }
    node->context = ctx;
    env_state_t *state = get_env_state (env);
    if (!state->contexts.insert (ctx, node)) {
        delete node;
        terminate_context (ctx);
        napi_throw_error (env, NULL, "context tracking failed");
        return NULL;
    }
    napi_value ext;
    if (napi_create_external (env, ctx, NULL, NULL, &ext) != napi_ok) {
        delete state->contexts.take (ctx);
        terminate_context (ctx);
        bool pending = false;
        if (napi_is_exception_pending (env, &pending) != napi_ok || !pending)
            napi_throw_error (env, NULL, "context handle wrap failed");
        return NULL;
    }
    return ext;
}

bool init_env_state (napi_env env)
{
    if (!keep_addon_loaded ()) {
        napi_throw_error (env, NULL, "addon module pin failed");
        return false;
    }
    if (!ensure_background_termination_worker ()) {
        napi_throw_error (env, NULL, "addon background terminator start failed");
        return false;
    }
    uv_loop_t *loop = NULL;
    if (napi_get_uv_event_loop (env, &loop) != napi_ok) {
        napi_throw_error (env, NULL, "Node event loop is unavailable");
        return false;
    }
    env_state_t *state = new (std::nothrow) env_state_t ();
    if (!state) {
        napi_throw_error (env, NULL, "environment state allocation failed");
        return false;
    }
    state->main_thread = loop == uv_default_loop ();
    if (napi_set_instance_data (env, state, release_env_state, NULL) != napi_ok) {
        delete state;
        napi_throw_error (env, NULL, "environment state registration failed");
        return false;
    }
    // The hook holds the environment until the watches' uv close callbacks,
    // which release Node-API resources, have run.
    if (napi_add_async_cleanup_hook (env, close_readable_watches, state, NULL)
        != napi_ok) {
        napi_throw_error (env, NULL, "environment cleanup registration failed");
        return false;
    }
    return true;
}

napi_value ctx_shared (napi_env env, napi_callback_info)
{
    env_state_t *state = get_env_state (env);
    void *ctx = NULL;
    bool attached_here = false;
    {
        std::lock_guard<std::mutex> lock (g_shared_context_mutex);
        if (!g_shared_context) {
            background_termination_t *node =
              new (std::nothrow) background_termination_t {NULL, NULL};
            if (!node) {
                napi_throw_error (
                  env, NULL, "shared context termination slot allocation failed");
                return NULL;
            }
            void *created = zlink_ctx_new ();
            if (!created) {
                delete node;
                return throw_last_error (env, "shared context creation failed");
            }
            node->context = created;
            g_shared_context = created;
            g_shared_context_termination = node;
        }
        ctx = g_shared_context;
        if (!state->shared_context_attached) {
            state->shared_context_attached = true;
            ++g_shared_context_refs;
            attached_here = true;
        }
    }
    napi_value ext;
    if (napi_create_external (env, ctx, NULL, NULL, &ext) != napi_ok) {
        if (attached_here) {
            background_termination_t *to_terminate = NULL;
            {
                std::lock_guard<std::mutex> lock (g_shared_context_mutex);
                state->shared_context_attached = false;
                if (--g_shared_context_refs == 0) {
                    to_terminate = g_shared_context_termination;
                    g_shared_context = NULL;
                    g_shared_context_termination = NULL;
                }
            }
            if (to_terminate) {
                void *const raw = to_terminate->context;
                delete to_terminate;
                terminate_context (raw);
            }
        }
        bool pending = false;
        if (napi_is_exception_pending (env, &pending) != napi_ok || !pending)
            napi_throw_error (env, NULL, "shared context handle wrap failed");
        return NULL;
    }
    return ext;
}

napi_value ctx_shutdown (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *ctx = NULL;
    napi_get_value_external (env, argv[0], &ctx);
    int rc = zlink_ctx_shutdown (ctx);
    if (rc != 0)
        return throw_result_error (env, "ctx_shutdown failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value ctx_term (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *ctx = NULL;
    napi_get_value_external (env, argv[0], &ctx);
    // Core continues the term wait across a signal; its result is final.
    const int rc = zlink_ctx_term (ctx);
    if (rc != 0)
        return throw_result_error (env, "ctx_term failed", rc);
    delete get_env_state (env)->contexts.take (ctx);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value ctx_setopt (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *ctx = NULL;
    napi_get_value_external (env, argv[0], &ctx);
    int32_t opt = 0;
    int32_t value = 0;
    napi_get_value_int32 (env, argv[1], &opt);
    bool is_buffer = false;
    napi_is_buffer (env, argv[2], &is_buffer);
    if (is_buffer) {
        void *data = NULL;
        size_t length = 0;
        napi_get_buffer_info (env, argv[2], &data, &length);
        zlink_config_result_t rc =
          zlink_ctx_set_data (ctx, static_cast<zlink_ctx_option_t> (opt), data, length);
        if (rc != ZLINK_CONFIG_OK)
            return throw_result_error (env, "ctx_setopt failed", rc);
        napi_value ok;
        napi_get_undefined (env, &ok);
        return ok;
    }
    napi_get_value_int32 (env, argv[2], &value);
    int rc = zlink_ctx_set (ctx, static_cast<zlink_ctx_option_t> (opt), value);
    if (rc != 0)
        return throw_result_error (env, "ctx_setopt failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value ctx_getopt (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *ctx = NULL;
    napi_get_value_external (env, argv[0], &ctx);
    int32_t opt = 0;
    napi_get_value_int32 (env, argv[1], &opt);
    zlink_config_result_t err = ZLINK_CONFIG_OK;
    const int rc = zlink_ctx_get (ctx, static_cast<zlink_ctx_option_t> (opt), &err);
    if (err != ZLINK_CONFIG_OK)
        return throw_result_error (env, "ctx_getopt failed", err);
    napi_value out;
    napi_create_int32 (env, rc, &out);
    return out;
}

napi_value ctx_getopt_data (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *ctx = NULL;
    napi_get_value_external (env, argv[0], &ctx);
    int32_t opt = 0;
    napi_get_value_int32 (env, argv[1], &opt);
    if (opt == ZLINK_THREAD_NAME_PREFIX) {
        char prefix[16] = {};
        size_t size = sizeof (prefix);
        const zlink_config_result_t rc = zlink_ctx_get_data (
          ctx, static_cast<zlink_ctx_option_t> (opt), prefix, &size);
        if (rc != ZLINK_CONFIG_OK)
            return throw_result_error (env, "ctx_getopt_data failed", rc);
        napi_value out;
        napi_create_buffer_copy (env, size, prefix, NULL, &out);
        return out;
    }
    uint64_t value = 0;
    size_t size = sizeof (value);
    const zlink_config_result_t rc = zlink_ctx_get_data (
      ctx, static_cast<zlink_ctx_option_t> (opt), &value, &size);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "ctx_getopt_data failed", rc);
    if (size != sizeof (value)) {
        napi_throw_error (env, NULL, "ctx_getopt_data returned an unexpected value size");
        return NULL;
    }
    napi_value out;
    napi_create_buffer_copy (env, sizeof (value), &value, NULL, &out);
    return out;
}

napi_value ctx_recalculate_auto_hwm (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *ctx = NULL;
    napi_get_value_external (env, argv[0], &ctx);
    zlink_config_result_t rc = zlink_ctx_auto_hwm_recalculate (ctx);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "ctx_auto_hwm_recalculate failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value ctx_get_auto_hwm_budget_snapshot (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *ctx = NULL;
    napi_get_value_external (env, argv[0], &ctx);
    zlink_auto_hwm_budget_snapshot_t snapshot;
    memset (&snapshot, 0, sizeof (snapshot));
    snapshot.abi_version = ZLINK_AUTO_HWM_BUDGET_SNAPSHOT_ABI_V1;
    snapshot.struct_size = sizeof (snapshot);
    const zlink_config_result_t rc =
      zlink_ctx_get_auto_hwm_budget_snapshot (ctx, &snapshot);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "ctx_get_auto_hwm_budget_snapshot failed", rc);

    napi_value out;
    napi_create_object (env, &out);
    set_uint32_property (env, out, "abiVersion", snapshot.abi_version);
    set_uint32_property (env, out, "structSize", snapshot.struct_size);
    set_uint64_bigint_property (env, out, "budgetGeneration", snapshot.budget_generation);
    set_uint64_bigint_property (env, out, "measurementEpoch", snapshot.measurement_epoch);
    set_uint64_bigint_property (env, out, "configuredMemoryLimitBytes",
                                snapshot.configured_memory_limit_bytes);
    set_uint64_bigint_property (env, out, "resolvedMemoryLimitBytes",
                                snapshot.resolved_memory_limit_bytes);
    set_uint64_bigint_property (env, out, "configuredCoreBudgetBytes",
                                snapshot.configured_core_budget_bytes);
    set_uint64_bigint_property (env, out, "effectiveCoreBudgetBytes",
                                snapshot.effective_core_budget_bytes);
    set_uint64_bigint_property (env, out, "totalPlannedHwmBytes",
                                snapshot.total_planned_hwm_bytes);
    set_uint64_bigint_property (env, out, "totalAppliedHwmBytes",
                                snapshot.total_applied_hwm_bytes);
    set_uint64_bigint_property (env, out, "manualReservedHwmBytes",
                                snapshot.manual_reserved_hwm_bytes);
    set_uint64_bigint_property (env, out, "coreQueueAccountedBytes",
                                snapshot.core_queue_accounted_bytes);
    set_uint64_bigint_property (env, out, "applicationAccountedBytes",
                                snapshot.application_accounted_bytes);
    set_uint64_bigint_property (env, out, "currentAccountedBytes",
                                snapshot.current_accounted_bytes);
    set_uint64_bigint_property (env, out, "provisionalAccountedBytes",
                                snapshot.provisional_accounted_bytes);
    set_uint64_bigint_property (env, out, "peakAccountedBytes",
                                snapshot.peak_accounted_bytes);
    set_uint64_bigint_property (env, out, "completionCurrentAccountedBytes",
                                snapshot.completion_current_accounted_bytes);
    set_uint64_bigint_property (env, out, "completionPeakAccountedBytes",
                                snapshot.completion_peak_accounted_bytes);
    set_uint64_bigint_property (env, out, "completionPendingMessageCount",
                                snapshot.completion_pending_message_count);
    set_uint64_bigint_property (env, out, "totalMessagingAccountedBytes",
                                snapshot.total_messaging_accounted_bytes);
    set_uint64_bigint_property (env, out, "monitorQueueAppliedHwmBytes",
                                snapshot.monitor_queue_applied_hwm_bytes);
    set_uint64_bigint_property (env, out, "monitorQueueAccountedBytes",
                                snapshot.monitor_queue_accounted_bytes);
    set_uint64_bigint_property (env, out, "totalInstanceAppliedHwmBytes",
                                snapshot.total_instance_applied_hwm_bytes);
    set_uint64_bigint_property (env, out, "totalInstanceAccountedBytes",
                                snapshot.total_instance_accounted_bytes);
    set_uint64_bigint_property (env, out, "oversizeAdmissionCount",
                                snapshot.oversize_admission_count);
    set_uint64_bigint_property (env, out, "largestOversizeMessageBytes",
                                snapshot.largest_oversize_message_bytes);
    set_uint64_bigint_property (env, out, "activeDirectionalQueueCount",
                                snapshot.active_directional_queue_count);
    set_uint64_bigint_property (env, out, "activeCompletionDirectionalQueueCount",
                                snapshot.active_completion_directional_queue_count);
    set_uint64_bigint_property (env, out, "activeSendQueueCount",
                                snapshot.active_send_queue_count);
    set_uint64_bigint_property (env, out, "activeReceiveQueueCount",
                                snapshot.active_receive_queue_count);
    set_uint64_bigint_property (env, out, "outstandingApplicationLeaseCount",
                                snapshot.outstanding_application_lease_count);
    set_uint64_bigint_property (env, out, "retiredQueueCount",
                                snapshot.retired_queue_count);
    set_uint64_bigint_property (env, out, "deferredOriginCreditBytes",
                                snapshot.deferred_origin_credit_bytes);
    set_uint64_bigint_property (env, out, "unlimitedManualQueueCount",
                                snapshot.unlimited_manual_queue_count);
    set_uint32_property (env, out, "blockedRatioPpm", snapshot.blocked_ratio_ppm);
    set_uint32_property (env, out, "flags", snapshot.flags);
    napi_value reserved;
    napi_create_array_with_length (env, 8, &reserved);
    for (uint32_t index = 0; index < 8; ++index) {
        napi_value value;
        napi_create_bigint_uint64 (env, snapshot.reserved_u64[index], &value);
        napi_set_element (env, reserved, index, value);
    }
    napi_set_named_property (env, out, "reservedUInt64", reserved);
    return out;
}

napi_value ctx_reset_auto_hwm_budget_metrics (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *ctx = NULL;
    napi_get_value_external (env, argv[0], &ctx);
    const zlink_config_result_t rc = zlink_ctx_reset_auto_hwm_budget_metrics (ctx);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "ctx_reset_auto_hwm_budget_metrics failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value socket_new (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *ctx = NULL;
    int32_t type = 0;
    napi_get_value_external (env, argv[0], &ctx);
    napi_get_value_int32 (env, argv[1], &type);
    void *sock = zlink_socket (ctx, translate_socket_type (type));
    if (!sock)
        return throw_last_error (env, "socket failed");
    return create_owned_handle (env, owned_socket, sock);
}

napi_value socket_close (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    int rc = zlink_close (sock);
    // SHUTDOWN means Core already accepted a close of this handle.
    if (rc == ZLINK_CLOSE_OK || rc == ZLINK_CLOSE_SHUTDOWN)
        forget_owned_handle (env, owned_socket, sock);
    if (rc != 0)
        return throw_result_error (env, "close failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value test_run_send_close_stress (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    uint32_t thread_count = 4;
    uint32_t iterations = 10000;
    if (argc >= 1)
        napi_get_value_uint32 (env, argv[0], &thread_count);
    if (argc >= 2)
        napi_get_value_uint32 (env, argv[1], &iterations);
    if (thread_count == 0 || thread_count > 32 || iterations == 0) {
        napi_throw_range_error (env, NULL, "stress dimensions are invalid");
        return NULL;
    }

    void *context = zlink_ctx_new ();
    void *sender = context ? zlink_socket (context, ZLINK_SOCKET_PAIR) : NULL;
    void *receiver = context ? zlink_socket (context, ZLINK_SOCKET_PAIR) : NULL;
    if (!context || !sender || !receiver) {
        napi_value failure = throw_last_error (env, "stress setup failed");
        if (sender)
            zlink_close (sender);
        if (receiver)
            zlink_close (receiver);
        if (context)
            zlink_ctx_term (context);
        return failure;
    }

    static std::atomic<uint64_t> next_endpoint (1);
    char endpoint[96];
    snprintf (endpoint, sizeof (endpoint), "inproc://node-send-close-stress-%llu",
              static_cast<unsigned long long> (
                next_endpoint.fetch_add (1, std::memory_order_relaxed)));
    const int bind_result = zlink_bind (receiver, endpoint);
    const int connect_result = bind_result == ZLINK_BIND_OK
      ? zlink_connect (sender, endpoint) : ZLINK_CONNECT_OK;
    if (bind_result != ZLINK_BIND_OK || connect_result != ZLINK_CONNECT_OK) {
        napi_value failure = bind_result != ZLINK_BIND_OK
          ? throw_result_error (env, "stress bind failed", bind_result)
          : throw_result_error (env, "stress connect failed", connect_result);
        zlink_close (sender);
        zlink_close (receiver);
        zlink_ctx_term (context);
        return failure;
    }

    send_close_stress_counts_t counts;
    std::atomic<uint32_t> ready (0);
    std::atomic<bool> start (false);
    std::atomic<bool> close_finished (false);
    std::atomic<bool> senders_done (false);
    const uint64_t total_attempts =
      static_cast<uint64_t> (thread_count) * iterations;
    std::vector<std::thread> senders;
    senders.reserve (thread_count);
    for (uint32_t index = 0; index < thread_count; ++index) {
        senders.emplace_back (
          run_send_close_stress_sender, sender, index, iterations,
          total_attempts, &ready, &start, &close_finished, &counts);
    }
    std::thread receiver_thread (
      run_send_close_stress_receiver, receiver, &senders_done, &counts);
    std::thread closer_thread (
      run_send_close_stress_closer, sender, total_attempts,
      &close_finished, &counts);

    while (ready.load (std::memory_order_acquire) != thread_count)
        std::this_thread::yield ();
    start.store (true, std::memory_order_release);
    for (size_t index = 0; index < senders.size (); ++index)
        senders[index].join ();
    closer_thread.join ();
    senders_done.store (true, std::memory_order_release);
    receiver_thread.join ();

    zlink_close (receiver);
    zlink_ctx_term (context);

    napi_value out;
    napi_create_object (env, &out);
#define SET_STRESS_COUNT(name)                                                                    \
    set_uint64_bigint_property (                                                                  \
      env, out, #name, counts.name.load (std::memory_order_relaxed))
    SET_STRESS_COUNT (attempts);
    SET_STRESS_COUNT (single_attempts);
    SET_STRESS_COUNT (multipart_attempts);
    SET_STRESS_COUNT (submitted);
    SET_STRESS_COUNT (rejected_einval);
    SET_STRESS_COUNT (shutdown);
    SET_STRESS_COUNT (backpressured);
    SET_STRESS_COUNT (other_submit);
    SET_STRESS_COUNT (received_records);
    SET_STRESS_COUNT (bad_records);
    SET_STRESS_COUNT (bad_first_parts);
    SET_STRESS_COUNT (bad_mixed_parts);
    SET_STRESS_COUNT (bad_part_counts);
    SET_STRESS_COUNT (close_ok);
    SET_STRESS_COUNT (close_busy);
    SET_STRESS_COUNT (close_shutdown);
    SET_STRESS_COUNT (close_other);
#undef SET_STRESS_COUNT
    return out;
}

napi_value socket_bind (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    std::string addr = get_string (env, argv[1]);
    int rc = zlink_bind (sock, addr.c_str ());
    if (rc != 0)
        return throw_result_error (env, "bind failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value socket_unbind (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    std::string addr = get_string (env, argv[1]);
    int rc = zlink_unbind (sock, addr.c_str ());
    if (rc != 0)
        return throw_result_error (env, "unbind failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value socket_connect (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    std::string addr = get_string (env, argv[1]);
    int rc = zlink_connect (sock, addr.c_str ());
    if (rc != 0)
        return throw_result_error (env, "connect failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value socket_disconnect (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    std::string addr = get_string (env, argv[1]);
    int rc = zlink_disconnect (sock, addr.c_str ());
    if (rc != 0)
        return throw_result_error (env, "disconnect failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value socket_disconnect_rid (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    zlink_routing_id_t peer_rid;
    if (!parse_routing_id_value (env, argv[1], &peer_rid))
        return NULL;
    int rc = zlink_disconnect_rid (sock, &peer_rid);
    if (rc != 0)
        return throw_result_error (env, "disconnect_rid failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value socket_set_tls_server (napi_env env, napi_callback_info info)
{
    napi_value argv[4];
    size_t argc = 4;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    std::string cert = get_string (env, argv[1]);
    std::string key = get_string (env, argv[2]);
    int32_t require_client = 0;
    if (argc >= 4)
        napi_get_value_int32 (env, argv[3], &require_client);
    int rc = zlink_set_tls_server (sock, cert.c_str (), key.c_str (), require_client);
    if (rc != 0)
        return throw_result_error (env, "socket_set_tls_server failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value socket_set_tls_client (napi_env env, napi_callback_info info)
{
    napi_value argv[4];
    size_t argc = 4;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    std::string ca = get_string (env, argv[1]);
    std::string host = get_string (env, argv[2]);
    int32_t trust = 0;
    if (argc >= 4)
        napi_get_value_int32 (env, argv[3], &trust);
    int rc = zlink_set_tls_client (sock, ca.c_str (), host.c_str (), trust);
    if (rc != 0)
        return throw_result_error (env, "socket_set_tls_client failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}


static napi_value create_send_submit_result (napi_env env,
                                             int result,
                                             int native_errno)
{
    napi_value out;
    napi_create_object (env, &out);
    set_int64_property (env, out, "result", result);
    set_int64_property (env, out, "nativeErrno", native_errno);
    return out;
}

static napi_value create_completion_submit_result (
  napi_env env, int result, int native_errno, uint64_t completion_id)
{
    napi_value out = create_send_submit_result (env, result, native_errno);
    set_uint64_bigint_property (env, out, "completionId", completion_id);
    return out;
}

static bool parse_optional_routing_id (
  napi_env env, napi_value value, zlink_routing_id_t *storage,
  const zlink_routing_id_t **out)
{
    napi_value null_value;
    bool is_null = false;
    napi_get_null (env, &null_value);
    napi_strict_equals (env, value, null_value, &is_null);
    if (is_null) {
        *out = NULL;
        return true;
    }
    if (!parse_routing_id_value (env, value, storage))
        return false;
    *out = storage;
    return true;
}

static int submit_send_parts_016 (
  void *socket, const zlink_routing_id_t *target, zlink_msg_t *parts,
  size_t part_count, zlink_send_flags_t flags, void *user_context,
  zlink_completion_id_t *completion_id)
{
    return target
      ? zlink_send_rid (socket, target, parts, part_count, flags,
                        user_context, completion_id)
      : zlink_send (socket, parts, part_count, flags, user_context, completion_id);
}

napi_value socket_submit_send (napi_env env, napi_callback_info info)
{
    napi_value argv[5];
    size_t argc = 5;
    void *success_ref = NULL;
    napi_get_cb_info (env, info, &argc, argv, NULL, &success_ref);
    if (argc < 5) {
        napi_throw_type_error (
          env, NULL,
          "socketSubmitSend requires (socket, parts, routingIdOrNull, flags, token)");
        return NULL;
    }
    void *socket = NULL;
    napi_get_value_external (env, argv[0], &socket);
    zlink_routing_id_t target_storage;
    const zlink_routing_id_t *target = NULL;
    if (!parse_optional_routing_id (env, argv[2], &target_storage, &target))
        return NULL;
    int32_t flags = 0;
    if (napi_get_value_int32 (env, argv[3], &flags) != napi_ok) {
        napi_throw_type_error (env, NULL, "send flags must be int32");
        return NULL;
    }
    uint64_t token = 0;
    if (!get_uint64_like (env, argv[4], &token)) {
        napi_throw_type_error (env, NULL, "completion token must be uint64");
        return NULL;
    }
    small_msg_storage_t parts;
    send_source_frames_t sources;
    if (!build_msg_vector_or_single (env, argv[1], &parts, NULL, &sources))
        return NULL;
    zlink_completion_id_t completion_id = 0;
    void *user_context = token == 0
      ? NULL : reinterpret_cast<void *> (static_cast<uintptr_t> (token));
    const int result = submit_send_parts_016 (
      socket, target, parts.data (), parts.size (),
      static_cast<zlink_send_flags_t> (flags), user_context, &completion_id);
    const int native_errno = result == ZLINK_SUBMIT_OK ? 0 : zlink_errno ();
    parts.release ();
    if (result == ZLINK_SUBMIT_OK) {
        sources.consume (env);
        if (completion_id == 0) {
            napi_value success;
            napi_get_reference_value (env, static_cast<napi_ref> (success_ref), &success);
            return success;
        }
    }
    return create_completion_submit_result (
      env, result, native_errno, completion_id);
}

napi_value socket_submit_request (napi_env env, napi_callback_info info)
{
    napi_value argv[6];
    size_t argc = 6;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 6) {
        napi_throw_type_error (
          env, NULL,
          "socketSubmitRequest requires (socket, targetOrNull, parts, timeoutMs, flags, token)");
        return NULL;
    }
    void *socket = NULL;
    napi_get_value_external (env, argv[0], &socket);
    zlink_routing_id_t target_storage;
    const zlink_routing_id_t *target = NULL;
    if (!parse_optional_routing_id (env, argv[1], &target_storage, &target))
        return NULL;
    int32_t timeout_ms = 0;
    int32_t flags = 0;
    if (napi_get_value_int32 (env, argv[3], &timeout_ms) != napi_ok
        || timeout_ms < 0) {
        napi_throw_range_error (env, NULL, "request timeout must not be negative");
        return NULL;
    }
    if (napi_get_value_int32 (env, argv[4], &flags) != napi_ok) {
        napi_throw_type_error (env, NULL, "request flags must be int32");
        return NULL;
    }
    uint64_t token = 0;
    if (!get_uint64_like (env, argv[5], &token)) {
        napi_throw_type_error (env, NULL, "completion token must be uint64");
        return NULL;
    }
    small_msg_storage_t parts;
    send_source_frames_t sources;
    if (!build_msg_vector_or_single (env, argv[2], &parts, NULL, &sources))
        return NULL;
    zlink_completion_id_t completion_id = 0;
    void *user_context = token == 0
      ? NULL : reinterpret_cast<void *> (static_cast<uintptr_t> (token));
    const int result = zlink_request (
      socket, target, parts.data (), parts.size (),
      static_cast<zlink_send_flags_t> (flags),
      static_cast<uint32_t> (timeout_ms), user_context, &completion_id);
    const int native_errno = result == ZLINK_SUBMIT_OK ? 0 : zlink_errno ();
    parts.release ();
    if (result == ZLINK_SUBMIT_OK)
        sources.consume (env);
    return create_completion_submit_result (
      env, result, native_errno, completion_id);
}

class completion_close_guard_t
{
  public:
    explicit completion_close_guard_t (zlink_completion_t *value) : value_ (value) {}
    ~completion_close_guard_t ()
    {
        zlink_completion_close (value_);
        ++completion_close_count;
    }
  private:
    zlink_completion_t *value_;
};

static bool project_completion (
  napi_env env, zlink_completion_t *completion, napi_value allocator,
  napi_value receiver, napi_value *args, bool include_peer)
{
    completion_close_guard_t guard (completion);
    napi_create_int64 (env, completion->kind, &args[0]);
    napi_create_bigint_uint64 (env, completion->completion_id, &args[1]);
    napi_create_bigint_uint64 (
      env, static_cast<uint64_t> (
        reinterpret_cast<uintptr_t> (completion->user_context)), &args[2]);
    args[3] = include_peer ? create_routing_id_value (env, completion->peer_rid) : receiver;
    if (!args[3])
        return false;
    napi_create_int64 (env, completion->send_result, &args[4]);
    napi_create_int64 (env, completion->send_terminal_errno, &args[5]);
    napi_create_int64 (env, completion->request_result, &args[6]);
    args[7] = receiver;
    if (completion->kind == ZLINK_COMPLETION_REQUEST
        && completion->request_result == ZLINK_REQUEST_OK) {
        args[7] = create_received_message_buffers (
          env, completion->reply_parts, completion->reply_part_count, allocator);
        if (!args[7])
            return false;
    }
    return true;
}

static napi_value create_completion_value (
  napi_env env, zlink_completion_t *completion, napi_value allocator,
  napi_value create_value, bool include_peer = true)
{
    napi_value receiver;
    napi_get_undefined (env, &receiver);
    napi_value args[8];
    if (!project_completion (env, completion, allocator, receiver, args, include_peer))
        return NULL;
    napi_value out;
    if (napi_call_function (env, receiver, create_value, 8, args, &out) != napi_ok)
        return NULL;
    return out;
}

static zlink_recv_result_t read_completion (
  void *socket, zlink_completion_t *completion, zlink_recv_flags_t flags)
{
    memset (completion, 0, sizeof (*completion));
    completion->struct_size = sizeof (*completion);
    return zlink_completion_recv (socket, completion, flags);
}

napi_value socket_completion_drain (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 3) {
        napi_throw_type_error (
          env, NULL, "socketCompletionDrain requires (socket, allocator, capture)");
        return NULL;
    }
    void *socket = NULL;
    napi_get_value_external (env, argv[0], &socket);
    size_t processed = 0;
    for (;;) {
        zlink_completion_t completion;
        const int result = read_completion (socket, &completion, ZLINK_RECV_FLAGS_DONTWAIT);
        if (result == ZLINK_RECV_NO_DATA)
            break;
        if (result != ZLINK_RECV_OK)
            return throw_result_error (env, "completion recv failed", result);
        napi_handle_scope scope;
        if (napi_open_handle_scope (env, &scope) != napi_ok) {
            completion_close_guard_t guard (&completion);
            napi_throw_error (env, NULL, "completion drain handle scope failed");
            return NULL;
        }
        const napi_value next_handle = create_completion_value (
          env, &completion, argv[1], argv[2], false);
        // Promise settlement may enter JS. Re-read the owner's handle before
        // the next Core pull, just as the single-record drain did.
        socket = NULL;
        if (next_handle)
            napi_get_value_external (env, next_handle, &socket);
        napi_close_handle_scope (env, scope);
        if (!next_handle)
            return NULL;
        ++processed;
    }
    napi_value count;
    napi_create_double (env, static_cast<double> (processed), &count);
    return count;
}

namespace
{

struct socket_readable_watch_t
{
    uv_poll_t poll;
    uv_idle_t dispatch;
    napi_env env;
    env_state_t *state;
    void *socket;
    napi_ref callback;
    napi_async_context async_context;
    bool closing;
    unsigned int open_handles;
    bool finalized;
    int status;
    int native_errno;
};

// Only watch registration allocates entries. All access is on the owning Node
// thread, including Worker environments; no receive call consults this index.
static thread_local std::unordered_map<void *, socket_readable_watch_t *> readable_watches;

static void delete_socket_readable_watch_if_finalized (
  socket_readable_watch_t *watch)
{
    if (watch->open_handles == 0 && watch->finalized)
        delete watch;
}

static void socket_readable_watch_closed (uv_handle_t *handle)
{
    socket_readable_watch_t *watch =
      static_cast<socket_readable_watch_t *> (handle->data);
    if (--watch->open_handles != 0)
        return;
    if (watch->async_context) {
        napi_async_destroy (watch->env, watch->async_context);
        watch->async_context = NULL;
    }
    if (watch->callback) {
        napi_delete_reference (watch->env, watch->callback);
        watch->callback = NULL;
    }
    env_state_t *const state = watch->state;
    delete_socket_readable_watch_if_finalized (watch);
    --state->open_watches;
    finish_env_cleanup_when_closed (state);
}

static void close_socket_readable_watch (socket_readable_watch_t *watch)
{
    if (watch->closing)
        return;
    watch->closing = true;
    readable_watches.erase (watch->socket);
    uv_idle_stop (&watch->dispatch);
    uv_poll_stop (&watch->poll);
    uv_close (
      reinterpret_cast<uv_handle_t *> (&watch->dispatch),
      socket_readable_watch_closed);
    uv_close (
      reinterpret_cast<uv_handle_t *> (&watch->poll),
      socket_readable_watch_closed);
}

static void socket_readable_watch_finalize (
  napi_env, void *data, void *)
{
    socket_readable_watch_t *watch =
      static_cast<socket_readable_watch_t *> (data);
    watch->finalized = true;
    if (!watch->closing)
        close_socket_readable_watch (watch);
    else
        delete_socket_readable_watch_if_finalized (watch);
}

static void socket_readable_watch_dispatch (uv_idle_t *dispatch)
{
    socket_readable_watch_t *watch =
      static_cast<socket_readable_watch_t *> (dispatch->data);
    // This is a coalesced delivery of observed progress, not an idle poll.
    // Stop before JS so work submitted by the handler gets a later loop turn.
    uv_idle_stop (dispatch);
    if (watch->closing || !watch->callback)
        return;
    const int status = watch->status;
    const int native_errno = watch->native_errno;
    watch->status = 0;
    watch->native_errno = 0;
    napi_handle_scope scope;
    if (napi_open_handle_scope (watch->env, &scope) != napi_ok)
        return;
    napi_value callback;
    napi_value receiver;
    napi_value status_value;
    napi_value errno_value;
    napi_get_reference_value (watch->env, watch->callback, &callback);
    napi_get_global (watch->env, &receiver);
    napi_create_int32 (watch->env, status, &status_value);
    napi_create_int32 (watch->env, native_errno, &errno_value);
    napi_value argv[] = {status_value, errno_value};
    napi_value ignored;
    // This callback enters JavaScript from libuv, not from a JavaScript call.
    // MakeCallback completes the Node callback scope, including its Promise
    // microtasks, before another event-loop callback starts.
    napi_make_callback (
      watch->env, watch->async_context, receiver, callback,
      sizeof (argv) / sizeof (*argv), argv,
      &ignored);
    napi_close_handle_scope (watch->env, scope);
}

static void schedule_socket_readable_watch (socket_readable_watch_t *watch)
{
    if (!watch->closing)
        uv_idle_start (&watch->dispatch, socket_readable_watch_dispatch);
}

static void socket_readable_watch_ready (uv_poll_t *poll, int status, int)
{
    socket_readable_watch_t *watch =
      static_cast<socket_readable_watch_t *> (poll->data);
    if (watch->closing)
        return;
    int native_errno = 0;
    if (status >= 0) {
        // Retire the mailbox edge without consuming DATA. Socket operations
        // can retire it too, so FD and local progress share the same dispatch.
        int events = 0;
        size_t events_size = sizeof (events);
        const int result = zlink_get_option (
          watch->socket, ZLINK_OPT_EVENTS, &events, &events_size);
        if (result != ZLINK_CONFIG_OK) {
            native_errno = zlink_errno ();
            status = result;
        }
    }
    if (status != 0 && watch->status == 0) {
        watch->status = status;
        watch->native_errno = native_errno;
        uv_poll_stop (&watch->poll);
    }
    schedule_socket_readable_watch (watch);
}

void close_readable_watches (napi_async_cleanup_hook_handle handle, void *data)
{
    env_state_t *const state = static_cast<env_state_t *> (data);
    state->cleanup = handle;
    while (!readable_watches.empty ())
        close_socket_readable_watch (readable_watches.begin ()->second);
    finish_env_cleanup_when_closed (state);
}

} // namespace

void socket_readable_watch_progress (napi_env env, napi_callback_info info)
{
    if (readable_watches.empty ())
        return;
    napi_value socket_arg;
    size_t argc = 1;
    void *socket = NULL;
    if (napi_get_cb_info (env, info, &argc, &socket_arg, NULL, NULL) != napi_ok
        || argc == 0
        || napi_get_value_external (env, socket_arg, &socket) != napi_ok)
        return;
    const auto it = readable_watches.find (socket);
    if (it != readable_watches.end ())
        schedule_socket_readable_watch (it->second);
}

napi_value socket_readable_watch_start (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 2) {
        napi_throw_type_error (
          env, NULL, "socketReadableWatchStart requires (socket, callback)");
        return NULL;
    }
    void *socket = NULL;
    napi_get_value_external (env, argv[0], &socket);
    napi_valuetype callback_type = napi_undefined;
    napi_typeof (env, argv[1], &callback_type);
    if (!socket || callback_type != napi_function) {
        napi_throw_type_error (env, NULL, "invalid readable watch arguments");
        return NULL;
    }
    if (readable_watches.find (socket) != readable_watches.end ()) {
        napi_throw_error (env, NULL, "socket already has a readable watch");
        return NULL;
    }

    zlink_fd_t fd;
    size_t fd_size = sizeof (fd);
    const zlink_config_result_t get_result =
      zlink_get_option (socket, ZLINK_OPT_FD, &fd, &fd_size);
    if (get_result != ZLINK_CONFIG_OK)
        return throw_result_error (env, "socket readable fd lookup failed", get_result);

    uv_loop_t *loop = NULL;
    if (napi_get_uv_event_loop (env, &loop) != napi_ok || !loop) {
        napi_throw_error (env, NULL, "Node event loop is unavailable");
        return NULL;
    }
    socket_readable_watch_t *watch = new (std::nothrow) socket_readable_watch_t;
    if (!watch) {
        napi_throw_error (env, NULL, "socket readable watch allocation failed");
        return NULL;
    }
    memset (&watch->poll, 0, sizeof (watch->poll));
    watch->env = env;
    watch->state = get_env_state (env);
    watch->socket = socket;
    watch->callback = NULL;
    watch->async_context = NULL;
    watch->closing = false;
    watch->open_handles = 0;
    watch->finalized = false;
    watch->status = 0;
    watch->native_errno = 0;
    const int init_result = uv_poll_init_socket (loop, &watch->poll, fd);
    if (init_result != 0) {
        napi_throw_error (env, NULL, "socket readable watch start failed");
        delete watch;
        return NULL;
    }
    watch->poll.data = watch;
    watch->open_handles = 1;
    ++watch->state->open_watches;
    const int dispatch_result = uv_idle_init (loop, &watch->dispatch);
    if (dispatch_result != 0) {
        watch->closing = true;
        watch->finalized = true;
        uv_close (reinterpret_cast<uv_handle_t *> (&watch->poll),
                  socket_readable_watch_closed);
        napi_throw_error (env, NULL, "socket readable dispatch start failed");
        return NULL;
    }
    watch->dispatch.data = watch;
    watch->open_handles = 2;
    if (napi_create_reference (env, argv[1], 1, &watch->callback) != napi_ok) {
        watch->finalized = true;
        close_socket_readable_watch (watch);
        napi_throw_error (env, NULL, "socket readable watch callback retention failed");
        return NULL;
    }
    // The retained callback is also the async resource, so its existing
    // reference keeps that resource alive until the uv handle closes.
    napi_value resource_name;
    if (napi_create_string_utf8 (
          env, "zlink:completion", NAPI_AUTO_LENGTH, &resource_name) != napi_ok
        || napi_async_init (
          env, argv[1], resource_name, &watch->async_context) != napi_ok) {
        watch->finalized = true;
        close_socket_readable_watch (watch);
        napi_throw_error (env, NULL, "completion async resource creation failed");
        return NULL;
    }
    const int start_result = uv_poll_start (
      &watch->poll, UV_READABLE, socket_readable_watch_ready);
    if (start_result != 0) {
        watch->finalized = true;
        close_socket_readable_watch (watch);
        napi_throw_error (env, NULL, "socket readable watch start failed");
        return NULL;
    }

    napi_value out;
    if (napi_create_external (
          env, watch, socket_readable_watch_finalize, NULL, &out)
        != napi_ok) {
        watch->finalized = true;
        close_socket_readable_watch (watch);
        bool pending = false;
        if (napi_is_exception_pending (env, &pending) != napi_ok || !pending)
            napi_throw_error (env, NULL, "socket readable watch wrap failed");
        return NULL;
    }
    readable_watches.emplace (socket, watch);
    return out;
}

napi_value socket_readable_watch_stop (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 1) {
        napi_throw_type_error (
          env, NULL, "socketReadableWatchStop requires (watch)");
        return NULL;
    }
    void *data = NULL;
    if (napi_get_value_external (env, argv[0], &data) != napi_ok || !data) {
        napi_throw_type_error (env, NULL, "invalid socket readable watch");
        return NULL;
    }
    close_socket_readable_watch (
      static_cast<socket_readable_watch_t *> (data));
    napi_value out;
    napi_get_undefined (env, &out);
    return out;
}

napi_value test_completion_close_count (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    bool reset = false;
    if (argc > 0)
        napi_get_value_bool (env, argv[0], &reset);
    const uint64_t value = completion_close_count;
    if (reset)
        completion_close_count = 0;
    napi_value out;
    napi_create_bigint_uint64 (env, value, &out);
    return out;
}

napi_value socket_request_sync (napi_env env, napi_callback_info info)
{
    napi_value argv[6];
    size_t argc = 6;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 6) {
        napi_throw_type_error (
          env, NULL,
          "socketRequestSync requires (socket, targetOrNull, parts, timeoutMs, allocator, createCompletion)");
        return NULL;
    }
    void *socket = NULL;
    napi_get_value_external (env, argv[0], &socket);
    zlink_routing_id_t target_storage;
    const zlink_routing_id_t *target = NULL;
    if (!parse_optional_routing_id (env, argv[1], &target_storage, &target))
        return NULL;
    int32_t timeout_ms = 0;
    if (napi_get_value_int32 (env, argv[3], &timeout_ms) != napi_ok
        || timeout_ms < 0) {
        napi_throw_range_error (env, NULL, "request timeout must not be negative");
        return NULL;
    }
    small_msg_storage_t parts;
    bool contains_native_frame;
    if (!build_msg_vector_or_single (env, argv[2], &parts, &contains_native_frame))
        return NULL;
    zlink_completion_id_t completion_id = 0;
    const int result = zlink_request (
      socket, target, parts.data (), parts.size (),
      ZLINK_SEND_FLAGS_NONE, static_cast<uint32_t> (timeout_ms),
      NULL, &completion_id);
    const int native_errno = result == ZLINK_SUBMIT_OK ? 0 : zlink_errno ();
    parts.release ();
    if (result == ZLINK_SUBMIT_OK && contains_native_frame)
        consume_native_message_value (env, argv[2]);

    napi_value out = create_completion_submit_result (
      env, result, native_errno, completion_id);
    napi_value completions;
    napi_create_array (env, &completions);
    napi_set_named_property (env, out, "completions", completions);
    if (result != ZLINK_SUBMIT_OK)
        return out;

    uint32_t index = 0;
    bool found = false;
    while (!found) {
        zlink_completion_t completion;
        const int recv_result = read_completion (
          socket, &completion, ZLINK_RECV_FLAGS_NONE);
        if (recv_result == ZLINK_RECV_NO_DATA)
            continue;
        if (recv_result != ZLINK_RECV_OK)
            return throw_result_error (env, "request completion recv failed", recv_result);
        found = completion.completion_id == completion_id;
        napi_value value = create_completion_value (env, &completion, argv[4], argv[5]);
        if (!value)
            return NULL;
        napi_set_element (env, completions, index++, value);
    }
    return out;
}

napi_value socket_publish (napi_env env, napi_callback_info info)
{
    napi_value argv[4];
    size_t argc = 4;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    char topic_stack[256];
    std::string topic_heap;
    const char *topic =
      get_c_string_arg (env, argv[1], topic_stack, sizeof (topic_stack), &topic_heap);

    std::vector<zlink_msg_t> parts;
    zlink_msg_t single_part;
    bool use_single_part = false;
    bool is_buf = false;
    bool is_array = false;
    bool contains_native_frame = false;
    if (napi_is_buffer (env, argv[2], &is_buf) == napi_ok && is_buf) {
        if (!init_msg_from_value (env, argv[2], &single_part,
                                  &contains_native_frame))
            return NULL;
        use_single_part = true;
    } else {
        napi_is_array (env, argv[2], &is_array);
        napi_valuetype payload_type = napi_undefined;
        napi_typeof (env, argv[2], &payload_type);
        if (is_array) {
            if (!build_msg_vector (env, argv[2], &parts))
                return NULL;
        } else if (payload_type == napi_object || payload_type == napi_external) {
            if (!init_msg_from_value (env, argv[2], &single_part,
                                      &contains_native_frame))
                return NULL;
            use_single_part = true;
        } else if (!build_msg_vector (env, argv[2], &parts)) {
            return NULL;
        }
    }

    int32_t flags = 0;
    napi_get_value_int32 (env, argv[3], &flags);
    size_t total = 0;
    if (use_single_part) {
        total = zlink_msg_size (&single_part);
    } else {
        for (size_t i = 0; i < parts.size (); ++i)
            total += zlink_msg_size (&parts[i]);
    }
    int rc =
      zlink_publish (sock, topic, use_single_part ? &single_part : parts.data (),
                     use_single_part ? 1 : parts.size (), static_cast<zlink_send_flags_t> (flags));
    if (rc != ZLINK_SUBMIT_OK) {
        return throw_result_error (env, "publish failed", rc);
    }
    if (is_array || contains_native_frame)
        consume_native_message_value (env, argv[2]);

    napi_value out;
    napi_create_int32 (env, static_cast<int32_t> (total), &out);
    return out;
}

napi_value socket_try_publish (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    char topic_stack[256];
    std::string topic_heap;
    const char *topic =
      get_c_string_arg (env, argv[1], topic_stack, sizeof (topic_stack), &topic_heap);

    std::vector<zlink_msg_t> parts;
    zlink_msg_t single_part;
    bool use_single_part = false;
    bool is_buf = false;
    bool is_array = false;
    bool contains_native_frame = false;
    if (napi_is_buffer (env, argv[2], &is_buf) == napi_ok && is_buf) {
        void *data = NULL;
        size_t len = 0;
        if (napi_get_buffer_info (env, argv[2], &data, &len) != napi_ok) {
            napi_throw_type_error (env, NULL, "publish buffer invalid");
            return NULL;
        }
        int init_result = ZLINK_CONFIG_OK;
        if (!init_msg_from_bytes (&single_part, data, len, &init_result))
            return throw_result_error (env, "publishNoWaitResult failed", init_result);
        use_single_part = true;
    } else {
        napi_is_array (env, argv[2], &is_array);
        napi_valuetype payload_type = napi_undefined;
        napi_typeof (env, argv[2], &payload_type);
        if (is_array) {
            if (!build_msg_vector (env, argv[2], &parts))
                return NULL;
        } else if (payload_type == napi_object || payload_type == napi_external) {
            if (!init_msg_from_value (env, argv[2], &single_part,
                                      &contains_native_frame))
                return NULL;
            use_single_part = true;
        } else if (!build_msg_vector (env, argv[2], &parts)) {
            return NULL;
        }
    }

    const int rc = zlink_publish (sock, topic, use_single_part ? &single_part : parts.data (),
                            use_single_part ? 1 : parts.size (), ZLINK_SEND_FLAGS_DONTWAIT);
    if (rc == ZLINK_SUBMIT_OK && (is_array || contains_native_frame))
        consume_native_message_value (env, argv[2]);
    napi_value out;
    napi_create_int32 (env, rc, &out);
    return out;
}

int recv_message_value (napi_env env,
                        void *sock,
                        int32_t flags,
                        napi_value allocator,
                        napi_value *out,
                        size_t *received_bytes = NULL)
{
    if (!out)
        return ZLINK_RECV_INTERNAL_ERROR;

    *out = NULL;
    zlink_routing_id_t routing_id;
    const zlink_routing_id_t *source_rid = NULL;
    small_msg_storage_t parts;
    const int rc = collect_recv_parts (
      &parts, [&] (zlink_msg_t *buffer, size_t capacity, size_t *count) {
          return zlink_recv (sock, &source_rid, buffer, capacity, count,
                             static_cast<zlink_recv_flags_t> (flags));
      });
    if (rc != ZLINK_RECV_OK)
        return rc;
    copy_routing_id (&routing_id, source_rid);
    if (received_bytes) {
        *received_bytes = 0;
        for (size_t index = 0; index < parts.size (); ++index)
            *received_bytes += zlink_msg_size (&parts[index]);
    }
    *out = parts.size () == 1 && routing_id.size == 0
             ? create_received_message_buffer (env, &parts[0], allocator)
             : create_recv_message_value (env, routing_id, parts.data (), parts.size (), allocator);
    parts.close ();
    return *out ? ZLINK_RECV_OK : ZLINK_RECV_INTERNAL_ERROR;
}

napi_value socket_recv_message (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    int32_t flags = 0;
    if (argc >= 2)
        napi_get_value_int32 (env, argv[1], &flags);

    napi_value out;
    int rc = recv_message_value (env, sock, flags, argv[2], &out);
    if (rc != ZLINK_RECV_OK)
        return throw_result_error (env, "recv failed", rc);
    return out;
}

napi_value socket_try_recv_message (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);

    napi_value out;
    int rc = recv_message_value (env, sock, static_cast<int32_t> (ZLINK_RECV_FLAGS_DONTWAIT),
                                 argv[1], &out);
    if (rc != ZLINK_RECV_OK) {
        if (rc == ZLINK_RECV_NO_DATA) {
            napi_value none;
            napi_get_null (env, &none);
            return none;
        }
        return throw_result_error (env, "tryReceive failed", rc);
    }
    return out;
}

class subscribe_topic_buffer_t
{
  public:
    subscribe_topic_buffer_t () : data_ (stack_), size_ (sizeof (stack_)) {}

    char *data () { return data_; }
    size_t size () const { return size_; }

    void resize (size_t required_size)
    {
        heap_.assign (required_size > 0 ? required_size : 1, '\0');
        data_ = heap_.data ();
        size_ = heap_.size ();
    }

  private:
    char stack_[256] = {};
    std::vector<char> heap_;
    char *data_;
    size_t size_;
};

napi_value socket_subscribe_message (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);

    subscribe_topic_buffer_t topic;
    zlink_routing_id_t routing_id;
    small_msg_storage_t parts;
    size_t topic_len = topic.size ();

    for (;;) {
        memset (&routing_id, 0, sizeof (routing_id));
        int rc = subscribe_parts (sock, &routing_id, topic.data (), topic.size (), &topic_len,
                                  &parts, ZLINK_RECV_FLAGS_NONE);
        if (rc == ZLINK_RECV_OK) {
            napi_value out = create_subscribed_value (env, routing_id, topic.data (), topic_len,
                                                      parts.data (), parts.size (), argv[2]);
            parts.close ();
            return out;
        }
        if (rc != ZLINK_RECV_BUFFER_TOO_SMALL || topic_len <= topic.size ())
            return throw_result_error (env, "subscribe failed", rc);
        topic.resize (topic_len);
    }
}

int try_subscribe_message_value (napi_env env,
                                 void *sock,
                                 napi_value allocator,
                                 napi_value *out,
                                 size_t *received_bytes = NULL)
{
    subscribe_topic_buffer_t topic;
    zlink_routing_id_t routing_id;
    size_t topic_len = topic.size ();

    for (;;) {
        memset (&routing_id, 0, sizeof (routing_id));
        small_msg_storage_t parts;
        const int rc = subscribe_parts (sock, &routing_id, topic.data (), topic.size (), &topic_len,
                                        &parts, ZLINK_RECV_FLAGS_DONTWAIT);
        if (rc == ZLINK_RECV_OK) {
            if (received_bytes) {
                *received_bytes = 0;
                for (size_t index = 0; index < parts.size (); ++index)
                    *received_bytes += zlink_msg_size (&parts[index]);
            }
            *out = create_subscribed_value (env, routing_id, topic.data (), topic_len,
                                            parts.data (), parts.size (), allocator);
            parts.close ();
            return *out ? ZLINK_RECV_OK : ZLINK_RECV_INTERNAL_ERROR;
        }
        if (rc == ZLINK_RECV_NO_DATA)
            return rc;
        if (rc != ZLINK_RECV_BUFFER_TOO_SMALL || topic_len <= topic.size ())
            return rc;
        topic.resize (topic_len);
    }
}

napi_value socket_try_subscribe_message (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    napi_value out = NULL;
    const int rc = try_subscribe_message_value (env, sock, argv[1], &out);
    if (rc == ZLINK_RECV_OK)
        return out;
    if (rc == ZLINK_RECV_NO_DATA) {
        napi_value none;
        napi_get_null (env, &none);
        return none;
    }
    return throw_result_error (env, "subscribeNoWait failed", rc);
}

napi_value socket_subscription_event (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);

    std::vector<char> topic (256, '\0');
    zlink_routing_id_t routing_id;
    int subscribed = 0;
    size_t topic_len = topic.size ();

    for (;;) {
        const zlink_routing_id_t *source_rid = NULL;
        memset (&routing_id, 0, sizeof (routing_id));
        int rc = zlink_xpub_recv (sock, &source_rid, &subscribed, topic.data (), topic.size (),
                                       &topic_len, ZLINK_RECV_FLAGS_NONE);
        if (rc == ZLINK_RECV_OK) {
            copy_routing_id (&routing_id, source_rid);
            return create_subscription_event_value (env, routing_id, subscribed, topic.data (),
                                                    topic_len);
        }
        if (rc != ZLINK_RECV_BUFFER_TOO_SMALL)
            return throw_result_error (env, "receiveSubscriptionEvent failed", rc);
        topic.assign (topic_len > 0 ? topic_len : 1, '\0');
    }
}

napi_value socket_try_subscription_event (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);

    std::vector<char> topic (256, '\0');
    zlink_routing_id_t routing_id;
    int subscribed = 0;
    size_t topic_len = topic.size ();

    for (;;) {
        const zlink_routing_id_t *source_rid = NULL;
        memset (&routing_id, 0, sizeof (routing_id));
        int rc = zlink_xpub_recv (sock, &source_rid, &subscribed, topic.data (), topic.size (),
                                       &topic_len, ZLINK_RECV_FLAGS_DONTWAIT);
        if (rc == ZLINK_RECV_OK) {
            copy_routing_id (&routing_id, source_rid);
            return create_subscription_event_value (env, routing_id, subscribed, topic.data (),
                                                    topic_len);
        }
        if (rc == ZLINK_RECV_NO_DATA) {
            napi_value none;
            napi_get_null (env, &none);
            return none;
        }
        if (rc != ZLINK_RECV_BUFFER_TOO_SMALL)
            return throw_result_error (env, "tryReceiveSubscriptionEvent failed", rc);
        topic.assign (topic_len > 0 ? topic_len : 1, '\0');
    }
}

// Same default as the other bindings use for option and subscription queries.
constexpr size_t k_default_option_buffer_size = 256;

napi_value subscription_at (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 2) {
        napi_throw_type_error (env, NULL, "subscriptionAt expects handle, index");
        return NULL;
    }

    void *handle = NULL;
    napi_get_value_external (env, argv[0], &handle);
    uint32_t index = 0;
    napi_get_value_uint32 (env, argv[1], &index);

    std::vector<char> filter (k_default_option_buffer_size, '\0');
    size_t filter_len = filter.size ();
    int is_pattern = 0;
    const size_t native_index = static_cast<size_t> (index);
    zlink_config_result_t rc =
      zlink_subscription_at (handle, native_index, filter.data (), &filter_len, &is_pattern);
    if (rc == ZLINK_CONFIG_BUFFER_TOO_SMALL) {
        filter.resize (filter_len);
        rc = zlink_subscription_at (handle, native_index, filter.data (), &filter_len, &is_pattern);
    }

    if (rc == ZLINK_CONFIG_NOT_FOUND) {
        napi_value none;
        napi_get_null (env, &none);
        return none;
    }
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "subscription_at failed", rc);

    napi_value obj;
    napi_create_object (env, &obj);
    napi_value filter_value;
    napi_create_string_utf8 (env, filter.data (), filter_len, &filter_value);
    napi_set_named_property (env, obj, "filter", filter_value);
    napi_value pattern_value;
    napi_get_boolean (env, is_pattern != 0, &pattern_value);
    napi_set_named_property (env, obj, "isPattern", pattern_value);
    return obj;
}

napi_value socket_stream_configure_udp (napi_env env, napi_callback_info info)
{
    napi_value argv[5];
    size_t argc = 5;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);

    void *socket = NULL;
    void *key = NULL;
    size_t key_size = 0;
    void *previous = NULL;
    size_t previous_size = 0;
    uint64_t protocol = 0;
    bool lossless = false;
    napi_valuetype previous_type;
    napi_valuetype address_type = napi_undefined;
    size_t address_size = 0;
    if (argc < 4
        || napi_get_value_external (env, argv[0], &socket) != napi_ok
        || napi_get_buffer_info (env, argv[1], &key, &key_size) != napi_ok
        || napi_typeof (env, argv[2], &previous_type) != napi_ok
        || (previous_type != napi_undefined
            && napi_get_buffer_info (env, argv[2], &previous, &previous_size) != napi_ok)
        || napi_get_value_bigint_uint64 (env, argv[3], &protocol, &lossless) != napi_ok
        || !lossless
        || (argc == 5 && napi_typeof (env, argv[4], &address_type) != napi_ok)
        || (address_type != napi_undefined
            && napi_get_value_string_utf8 (env, argv[4], NULL, 0, &address_size) != napi_ok)) {
        napi_throw_type_error (env, NULL, "Invalid STREAM UDP configuration");
        return NULL;
    }

    // Only an omitted previous key requests Core's NULL/0 reset.
    unsigned char empty_previous_key = 0;
    if (previous_type != napi_undefined && !previous)
        previous = &empty_previous_key;

    std::vector<char> address;
    if (address_type != napi_undefined) {
        address.resize (address_size + 1);
        if (napi_get_value_string_utf8 (
              env, argv[4], address.data (), address.size (), &address_size) != napi_ok)
            return NULL;
    }
    const struct
    {
        zlink_stream_option_t option;
        const void *value;
        size_t size;
    } options[] = {
      {ZLINK_STREAM_OPT_UDP_PRIVATE_KEY, key, key_size},
      {ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY, previous, previous_size},
      {ZLINK_STREAM_OPT_UDP_PROTOCOL_ID, &protocol, sizeof protocol},
      {ZLINK_STREAM_OPT_UDP_PUBLIC_ADDRESS, address.data (), address_size}
    };
    for (const auto &option : options) {
        if (option.option == ZLINK_STREAM_OPT_UDP_PUBLIC_ADDRESS && address.empty ())
            continue;
        const int result = zlink_set_stream_option (socket, option.option, option.value, option.size);
        if (result != ZLINK_CONFIG_OK)
            return throw_result_error (env, "STREAM UDP option failed", result);
    }
    napi_value result;
    napi_get_undefined (env, &result);
    return result;
}

napi_value socket_stream_send_unreliable (napi_env env, napi_callback_info info)
{
    napi_value argv[6];
    size_t argc = 6;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);

    void *socket = NULL;
    zlink_routing_id_t rid;
    double channel = 0;
    double generation = 0;
    double header_size = 0;
    void *body = NULL;
    size_t body_size = 0;
    if (argc != 6
        || napi_get_value_external (env, argv[0], &socket) != napi_ok
        || !parse_routing_id_value (env, argv[1], &rid)
        || napi_get_value_double (env, argv[2], &channel) != napi_ok
        || napi_get_value_double (env, argv[3], &generation) != napi_ok
        || napi_get_value_double (env, argv[4], &header_size) != napi_ok
        || !(channel >= 0 && channel <= UINT8_MAX && channel == static_cast<uint8_t> (channel))
        || !(generation >= 0 && generation <= UINT16_MAX
             && generation == static_cast<uint16_t> (generation))
        || !(header_size >= 0 && header_size <= UINT16_MAX
             && header_size == static_cast<uint16_t> (header_size))
        || napi_get_buffer_info (env, argv[5], &body, &body_size) != napi_ok) {
        napi_throw_type_error (env, NULL, "Invalid STREAM unreliable send arguments");
        return NULL;
    }

    const int result = zlink_stream_send_unreliable (
      socket, &rid, static_cast<uint8_t> (channel), static_cast<uint16_t> (generation),
      static_cast<uint16_t> (header_size), body, body_size);
    if (result != ZLINK_SUBMIT_OK && result != ZLINK_SUBMIT_NOT_SUPPORTED)
        return throw_result_error (env, "STREAM unreliable send failed", result);
    napi_value accepted;
    napi_get_boolean (env, result == ZLINK_SUBMIT_OK, &accepted);
    return accepted;
}

napi_value socket_stream_recv_packet (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 3) {
        napi_throw_type_error (
          env, NULL, "socketStreamRecvPacket requires (socket, flags, allocator)");
        return NULL;
    }
    void *socket = NULL;
    napi_get_value_external (env, argv[0], &socket);
    int32_t flags = 0;
    napi_get_value_int32 (env, argv[1], &flags);
    const zlink_routing_id_t *source_rid = NULL;
    zlink_msg_t header;
    zlink_msg_t body;
    const int header_result = zlink_msg_init (&header);
    if (header_result != ZLINK_CONFIG_OK)
        return throw_result_error (env, "stream packet init failed", header_result);
    const int body_result = zlink_msg_init (&body);
    if (body_result != ZLINK_CONFIG_OK) {
        napi_value failure = throw_result_error (env, "stream packet init failed", body_result);
        zlink_msg_close (&header);
        return failure;
    }
    const int result = zlink_stream_recv_packet (
      socket, &source_rid, &header, &body,
      static_cast<zlink_recv_flags_t> (flags));
    if (result == ZLINK_RECV_NO_DATA) {
        zlink_msg_close (&header);
        zlink_msg_close (&body);
        napi_value null_value;
        napi_get_null (env, &null_value);
        return null_value;
    }
    if (result != ZLINK_RECV_OK) {
        napi_value failure = throw_result_error (env, "stream packet recv failed", result);
        zlink_msg_close (&header);
        zlink_msg_close (&body);
        return failure;
    }
    zlink_stream_udp_message_info_t udp_info = {};
    udp_info.size = sizeof udp_info;
    const int info_result = zlink_stream_get_udp_message_info (&header, &udp_info);
    if (info_result != ZLINK_CONFIG_OK) {
        napi_value failure = throw_result_error (env, "STREAM UDP message info failed", info_result);
        zlink_msg_close (&header);
        zlink_msg_close (&body);
        return failure;
    }
    napi_value out;
    napi_create_object (env, &out);
    napi_value rid = create_routing_id_value (env, *source_rid);
    napi_value header_value = create_received_message_buffer (env, &header, argv[2]);
    napi_value body_value = create_received_message_buffer (env, &body, argv[2]);
    zlink_msg_close (&header);
    zlink_msg_close (&body);
    if (!rid || !header_value || !body_value)
        return NULL;
    napi_set_named_property (env, out, "routingId", rid);
    napi_set_named_property (env, out, "header", header_value);
    napi_set_named_property (env, out, "body", body_value);
    if (udp_info.unreliable) {
        napi_value unreliable;
        napi_create_object (env, &unreliable);
        set_int64_property (env, unreliable, "channel", udp_info.channel);
        set_int64_property (env, unreliable, "sequence", udp_info.sequence);
        set_int64_property (env, unreliable, "bindingGeneration", udp_info.binding_generation);
        napi_set_named_property (env, out, "unreliable", unreliable);
    }
    return out;
}

napi_value socket_setopt (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    int32_t opt = 0;
    napi_get_value_int32 (env, argv[1], &opt);
    void *data = NULL;
    size_t len = 0;
    if (napi_get_buffer_info (env, argv[2], &data, &len) != napi_ok) {
        napi_throw_type_error (env, NULL, "option value must be Buffer");
        return NULL;
    }
    int rc = set_socket_option (sock, opt, data, len);
    if (rc != 0)
        return throw_result_error (env, "setsockopt failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value socket_set_receive_flow_state (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    int32_t state = 0;
    napi_get_value_int32 (env, argv[1], &state);
    const zlink_config_result_t rc = zlink_socket_set_receive_flow_state (
      sock, static_cast<zlink_receive_flow_state_t> (state));
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "socket_set_receive_flow_state failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value socket_getopt (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    int32_t opt = 0;
    napi_get_value_int32 (env, argv[1], &opt);
    size_t len = initial_getopt_buffer_len (opt);
    void *data = NULL;
    napi_value buf;
    napi_create_buffer (env, len, &data, &buf);
    int rc = get_socket_option (sock, opt, data, &len);
    if (rc != 0 && opt == ZLINK_PUB_OPT_WELCOME_MSG && len > initial_getopt_buffer_len (opt)
        && len <= 64 * 1024) {
        const size_t required_len = len;
        napi_value retry_buf;
        void *retry_data = NULL;
        napi_create_buffer (env, required_len, &retry_data, &retry_buf);
        len = required_len;
        rc = get_socket_option (sock, opt, retry_data, &len);
        if (rc == 0) {
            napi_value out;
            napi_create_buffer_copy (env, len, retry_data, NULL, &out);
            return out;
        }
    }
    if (rc != 0)
        return throw_result_error (env, "getsockopt failed", rc);
    if (len == initial_getopt_buffer_len (opt))
        return buf;
    napi_value out;
    napi_create_buffer_copy (env, len, data, NULL, &out);
    return out;
}

napi_value socket_set_subscription (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    char topic_stack[256];
    std::string topic_heap;
    const char *topic =
      get_c_string_arg (env, argv[1], topic_stack, sizeof (topic_stack), &topic_heap);
    int rc = zlink_set_subscription (sock, topic);
    if (rc != 0)
        return throw_result_error (env, "set subscription failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value socket_unset_subscription (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    char topic_stack[256];
    std::string topic_heap;
    const char *topic =
      get_c_string_arg (env, argv[1], topic_stack, sizeof (topic_stack), &topic_heap);
    int rc = zlink_unset_subscription (sock, topic);
    if (rc != 0)
        return throw_result_error (env, "unset subscription failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value handle_set_routing_id (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *handle = NULL;
    napi_get_value_external (env, argv[0], &handle);
    zlink_routing_id_t routing_id;
    if (!parse_routing_id_value (env, argv[1], &routing_id))
        return NULL;
    int rc = zlink_set_routing_id (handle, routing_id.data, routing_id.size);
    if (rc != 0)
        return throw_result_error (env, "set_routing_id failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value handle_get_routing_id (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *handle = NULL;
    napi_get_value_external (env, argv[0], &handle);
    zlink_routing_id_t routing_id;
    memset (&routing_id, 0, sizeof (routing_id));
    int rc = zlink_get_routing_id (handle, &routing_id);
    if (rc != 0)
        return throw_result_error (env, "get_routing_id failed", rc);
    return create_routing_id_value (env, routing_id);
}

napi_value socket_reply (napi_env env, napi_callback_info info)
{
    napi_value argv[4];
    size_t argc = 4;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    if (argc < 4) {
        napi_throw_type_error (
          env, NULL, "socketReply requires (socket, sourceRid, token, parts)");
        return NULL;
    }
    void *router = NULL;
    napi_get_value_external (env, argv[0], &router);
    zlink_routing_id_t source_rid;
    if (!parse_routing_id_value (env, argv[1], &source_rid))
        return NULL;
    uint64_t reply_token = 0;
    if (!get_uint64_like (env, argv[2], &reply_token)
        || reply_token == 0) {
        napi_throw_type_error (env, NULL, "reply token must be nonzero uint64");
        return NULL;
    }
    small_msg_storage_t parts;
    send_source_frames_t sources;
    if (!build_msg_vector_or_single (env, argv[3], &parts, NULL, &sources))
        return NULL;
    const int result = zlink_reply (
      router, &source_rid, reply_token, parts.data (), parts.size ());
    parts.release ();
    if (result != ZLINK_SUBMIT_OK)
        return throw_result_error (env, "reply failed", result);
    sources.consume (env);
    napi_value out;
    napi_get_undefined (env, &out);
    return out;
}

napi_value socket_connection_attempts_snapshot (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *socket = NULL;
    napi_get_value_external (env, argv[0], &socket);
    std::vector<zlink_connection_attempt_t> attempts (8);
    std::vector<char> endpoints (256);
    size_t count = 0;
    size_t endpoint_bytes = 0;
    for (;;) {
        const zlink_config_result_t rc = zlink_socket_connection_attempts_snapshot (
          socket, attempts.data (), attempts.size (), &count,
          endpoints.data (), endpoints.size (), &endpoint_bytes);
        if (rc == ZLINK_CONFIG_OK)
            break;
        if (rc != ZLINK_CONFIG_BUFFER_TOO_SMALL)
            return throw_result_error (env, "connection snapshot query failed", rc);
        // Both capacities describe the same complete snapshot. Only a successful
        // query releases readiness; insufficient buffers never publish rows.
        attempts.resize (count);
        endpoints.resize (endpoint_bytes);
    }
    napi_value out;
    napi_create_array_with_length (env, count, &out);
    for (size_t i = 0; i < count; ++i) {
        const zlink_connection_attempt_t &attempt = attempts[i];
        napi_value row, failure, value;
        napi_create_object (env, &row);
        napi_create_string_utf8 (env, endpoints.data () + attempt.endpoint_offset,
                                 attempt.endpoint_length, &value);
        napi_set_named_property (env, row, "endpoint", value);
        napi_create_bigint_uint64 (env, attempt.intent_id, &value);
        napi_set_named_property (env, row, "intentId", value);
        napi_create_bigint_uint64 (env, attempt.revision, &value);
        napi_set_named_property (env, row, "revision", value);
        napi_create_bigint_uint64 (env, attempt.last_failure_id, &value);
        napi_set_named_property (env, row, "lastFailureId", value);
        napi_create_uint32 (env, attempt.state, &value);
        napi_set_named_property (env, row, "state", value);
        napi_create_object (env, &failure);
        napi_create_uint32 (env, attempt.last_failure.kind, &value);
        napi_set_named_property (env, failure, "kind", value);
        napi_create_uint32 (env, attempt.last_failure.stage, &value);
        napi_set_named_property (env, failure, "stage", value);
        napi_create_int32 (env, attempt.last_failure.normalized_errno, &value);
        napi_set_named_property (env, failure, "normalizedErrno", value);
        napi_create_uint32 (env, attempt.last_failure.disconnect_reason, &value);
        napi_set_named_property (env, failure, "disconnectReason", value);
        napi_set_named_property (env, row, "lastFailure", failure);
        napi_set_element (env, out, static_cast<uint32_t> (i), row);
    }
    return out;
}

napi_value router_routes_snapshot (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *router = NULL;
    napi_get_value_external (env, argv[0], &router);
    std::vector<zlink_router_route_t> routes (8);
    size_t count = 0;
    for (;;) {
        const zlink_config_result_t rc = zlink_router_routes_snapshot (
          router, routes.data (), routes.size (), &count);
        if (rc == ZLINK_CONFIG_OK)
            break;
        if (rc != ZLINK_CONFIG_BUFFER_TOO_SMALL)
            return throw_result_error (env, "routerRoutesSnapshot failed", rc);
        // Core reports the current route count; the snapshot is taken again
        // with that capacity and readiness is released only by the success.
        routes.resize (count);
    }
    napi_value out;
    napi_create_array_with_length (env, count, &out);
    for (size_t i = 0; i < count; ++i) {
        napi_value row;
        napi_create_object (env, &row);
        napi_set_named_property (env, row, "routingId",
                                 create_routing_id_value (env, routes[i].rid));
        napi_value generation;
        napi_create_bigint_uint64 (env, routes[i].route_generation, &generation);
        napi_set_named_property (env, row, "routeGeneration", generation);
        napi_set_element (env, out, static_cast<uint32_t> (i), row);
    }
    return out;
}

napi_value router_recv_message (napi_env env, napi_callback_info info)
{
    napi_value argv[5];
    size_t argc = 5;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *router = NULL;
    napi_get_value_external (env, argv[0], &router);
    int32_t flags = 0;
    if (argc >= 2)
        napi_get_value_int32 (env, argv[1], &flags);
    uint32_t managed_part_limit = 0;
    if (argc >= 3)
        napi_get_value_uint32 (env, argv[2], &managed_part_limit);
    napi_value routing_id_storage = argc >= 4 ? argv[3] : NULL;

    napi_value out = NULL;
    const int rc = router_recv_message_value (
      env, router, flags, argv[4], managed_part_limit, routing_id_storage, &out);
    if (rc != ZLINK_RECV_OK)
        return throw_result_error (env, "routerRecvMessage failed", rc);
    return out;
}

napi_value router_try_recv_message (napi_env env, napi_callback_info info)
{
    napi_value argv[4];
    size_t argc = 4;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *router = NULL;
    napi_get_value_external (env, argv[0], &router);
    uint32_t managed_part_limit = 0;
    if (argc >= 2)
        napi_get_value_uint32 (env, argv[1], &managed_part_limit);
    napi_value routing_id_storage = argc >= 3 ? argv[2] : NULL;

    napi_value out = NULL;
    const int rc = router_recv_message_value (
      env, router, ZLINK_RECV_FLAGS_DONTWAIT, argv[3], managed_part_limit,
      routing_id_storage, &out);
    if (rc != ZLINK_RECV_OK) {
        if (rc == ZLINK_RECV_NO_DATA) {
            napi_value none;
            napi_get_null (env, &none);
            return none;
        }
        return throw_result_error (env, "routerRecvMessageNoWait failed", rc);
    }

    return out;
}

napi_value monitor_open (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *sock = NULL;
    napi_get_value_external (env, argv[0], &sock);
    int32_t events = 0;
    napi_get_value_int32 (env, argv[1], &events);
    uint64_t monitor_hwm_bytes = 0;
    bool monitor_hwm_lossless = false;
    if (argc < 3
        || napi_get_value_bigint_uint64 (
             env, argv[2], &monitor_hwm_bytes, &monitor_hwm_lossless)
             != napi_ok
        || !monitor_hwm_lossless) {
        napi_throw_type_error (
          env, NULL, "monitorHwmBytes must be a lossless uint64 bigint");
        return NULL;
    }
    zlink_socket_monitor_open_options_t options{};
    options.events = static_cast<zlink_socket_monitor_event_mask_t> (events);
    options.monitor_hwm_bytes = monitor_hwm_bytes;
    void *mon = zlink_socket_monitor_open (sock, &options);
    if (!mon)
        return throw_last_error (env, "monitor_open failed");
    return create_owned_handle (env, owned_monitor, mon);
}

napi_value monitor_recv (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *mon = NULL;
    napi_get_value_external (env, argv[0], &mon);
    (void) argv;
    zlink_monitor_event_t evt;
    int rc = zlink_socket_monitor_recv (mon, &evt, ZLINK_RECV_FLAGS_NONE);
    if (rc != 0)
        return throw_result_error (env, "monitor_recv failed", rc);
    return create_socket_monitor_event_value (env, evt);
}

napi_value monitor_try_recv (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *mon = NULL;
    napi_get_value_external (env, argv[0], &mon);

    zlink_monitor_event_t evt;
    int rc = zlink_socket_monitor_recv (mon, &evt, ZLINK_RECV_FLAGS_DONTWAIT);
    if (rc != 0) {
        if (rc == ZLINK_RECV_NO_DATA) {
            napi_value none;
            napi_get_null (env, &none);
            return none;
        }
        return throw_result_error (env, "monitor_try_recv failed", rc);
    }

    return create_socket_monitor_event_value (env, evt);
}

napi_value monitor_status (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *monitor = NULL;
    napi_get_value_external (env, argv[0], &monitor);

    zlink_monitor_status_t snapshot;
    memset (&snapshot, 0, sizeof (snapshot));
    int rc = zlink_monitor_status (monitor, &snapshot);
    if (rc != 0)
        return throw_result_error (env, "monitor_status failed", rc);
    if (snapshot.abi_version != ZLINK_MONITOR_STATUS_ABI_VERSION
        || snapshot.struct_size != sizeof (zlink_monitor_status_t)) {
        napi_throw_error (env, NULL, "monitor_status returned an incompatible ABI snapshot");
        return NULL;
    }

    return create_monitor_status_value (env, snapshot);
}

napi_value monitor_close (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *monitor = NULL;
    napi_get_value_external (env, argv[0], &monitor);
    void *tmp = monitor;
    int rc = zlink_monitor_close (&tmp);
    if (rc != 0)
        return throw_result_error (env, "monitor_close failed", rc);
    forget_owned_handle (env, owned_monitor, monitor);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

static napi_value create_external_or_null (napi_env env, void *ptr)
{
    napi_value out;
    if (!ptr) {
        napi_get_null (env, &out);
        return out;
    }
    napi_create_external (env, ptr, NULL, NULL, &out);
    return out;
}

static napi_value create_userdata_value (napi_env env, void *ptr)
{
    napi_value out;
    if (!ptr) {
        napi_get_null (env, &out);
        return out;
    }
    napi_create_bigint_uint64 (env, static_cast<uint64_t> (reinterpret_cast<uintptr_t> (ptr)),
                               &out);
    return out;
}

static void *get_external_or_null (napi_env env, napi_value value)
{
    if (!value)
        return NULL;
    napi_valuetype type;
    if (napi_typeof (env, value, &type) != napi_ok)
        return NULL;
    if (type == napi_null || type == napi_undefined)
        return NULL;
    if (type == napi_bigint) {
        uint64_t raw = 0;
        bool lossless = false;
        if (napi_get_value_bigint_uint64 (env, value, &raw, &lossless) == napi_ok && lossless)
            return reinterpret_cast<void *> (static_cast<uintptr_t> (raw));
        return NULL;
    }
    if (type == napi_number) {
        uint32_t raw = 0;
        if (napi_get_value_uint32 (env, value, &raw) == napi_ok)
            return reinterpret_cast<void *> (static_cast<uintptr_t> (raw));
        return NULL;
    }
    if (type != napi_external)
        return NULL;
    void *ptr = NULL;
    if (napi_get_value_external (env, value, &ptr) != napi_ok)
        return NULL;
    return ptr;
}

static napi_value create_poller_event_value (napi_env env, const zlink_poller_event_t &event)
{
    napi_value obj;
    napi_create_object (env, &obj);

    napi_value value;
    napi_create_uint32 (env, static_cast<uint32_t> (event.source_kind), &value);
    napi_set_named_property (env, obj, "sourceKind", value);
    napi_set_named_property (env, obj, "socket", create_external_or_null (env, event.socket));
    napi_create_int64 (env, static_cast<int64_t> (event.fd), &value);
    napi_set_named_property (env, obj, "fd", value);
    napi_set_named_property (env, obj, "timer", create_external_or_null (env, event.timer));
    napi_set_named_property (env, obj, "userData", create_userdata_value (env, event.user_data));
    napi_create_int32 (env, static_cast<int32_t> (event.events), &value);
    napi_set_named_property (env, obj, "events", value);
    return obj;
}

static napi_value
create_poller_event_result (napi_env env, const zlink_poller_event_t &event, int rc)
{
    if (rc <= 0) {
        napi_value none;
        napi_get_null (env, &none);
        return none;
    }
    return create_poller_event_value (env, event);
}

static napi_value create_stopwatch_value (napi_env env, unsigned long value)
{
    napi_value out;
    napi_create_double (env, static_cast<double> (value), &out);
    return out;
}

napi_value poller_new (napi_env env, napi_callback_info info)
{
    (void) info;
    void *poller = zlink_poller_new ();
    if (!poller)
        return throw_last_error (env, "poller_new failed");
    return create_owned_handle (env, owned_poller, poller);
}

napi_value poller_destroy (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    napi_get_value_external (env, argv[0], &poller);
    void *tmp = poller;
    int rc = zlink_poller_destroy (&tmp);
    if (rc != 0)
        return throw_result_error (env, "poller_destroy failed", rc);
    forget_owned_handle (env, owned_poller, poller);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value poller_size (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    napi_get_value_external (env, argv[0], &poller);
    zlink_config_result_t err = ZLINK_CONFIG_OK;
    int size = zlink_poller_size (poller, &err);
    if (err != ZLINK_CONFIG_OK)
        return throw_result_error (env, "poller_size failed", err);
    napi_value out;
    napi_create_int32 (env, size, &out);
    return out;
}

napi_value poller_add (napi_env env, napi_callback_info info)
{
    napi_value argv[4];
    size_t argc = 4;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    void *socket = NULL;
    napi_get_value_external (env, argv[0], &poller);
    napi_get_value_external (env, argv[1], &socket);
    int32_t events = 0;
    napi_get_value_int32 (env, argv[3], &events);
    void *user_data = argc >= 3 ? get_external_or_null (env, argv[2]) : NULL;
    zlink_config_result_t rc = zlink_poller_add (poller, socket, user_data, (short) events);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "poller_add failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value poller_modify (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    void *socket = NULL;
    napi_get_value_external (env, argv[0], &poller);
    napi_get_value_external (env, argv[1], &socket);
    int32_t events = 0;
    napi_get_value_int32 (env, argv[2], &events);
    zlink_config_result_t rc = zlink_poller_modify (poller, socket, (short) events);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "poller_modify failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value poller_remove (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    void *socket = NULL;
    napi_get_value_external (env, argv[0], &poller);
    napi_get_value_external (env, argv[1], &socket);
    zlink_config_result_t rc = zlink_poller_remove (poller, socket);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "poller_remove failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value poller_add_fd (napi_env env, napi_callback_info info)
{
    napi_value argv[4];
    size_t argc = 4;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    napi_get_value_external (env, argv[0], &poller);
    int32_t fd = 0, events = 0;
    napi_get_value_int32 (env, argv[1], &fd);
    napi_get_value_int32 (env, argv[3], &events);
    void *user_data = argc >= 3 ? get_external_or_null (env, argv[2]) : NULL;
    zlink_config_result_t rc = zlink_poller_add_fd (poller, fd, user_data, (short) events);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "poller_add_fd failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value poller_modify_fd (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    napi_get_value_external (env, argv[0], &poller);
    int32_t fd = 0, events = 0;
    napi_get_value_int32 (env, argv[1], &fd);
    napi_get_value_int32 (env, argv[2], &events);
    zlink_config_result_t rc = zlink_poller_modify_fd (poller, fd, (short) events);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "poller_modify_fd failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value poller_remove_fd (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    napi_get_value_external (env, argv[0], &poller);
    int32_t fd = 0;
    napi_get_value_int32 (env, argv[1], &fd);
    zlink_config_result_t rc = zlink_poller_remove_fd (poller, fd);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "poller_remove_fd failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value poller_add_timer (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    void *timer = NULL;
    napi_get_value_external (env, argv[0], &poller);
    napi_get_value_external (env, argv[1], &timer);
    void *user_data = argc >= 3 ? get_external_or_null (env, argv[2]) : NULL;
    zlink_config_result_t rc = zlink_poller_add_timer (poller, timer, user_data);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "poller_add_timer failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value poller_remove_timer (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    void *timer = NULL;
    napi_get_value_external (env, argv[0], &poller);
    napi_get_value_external (env, argv[1], &timer);
    zlink_config_result_t rc = zlink_poller_remove_timer (poller, timer);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "poller_remove_timer failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value poller_wait (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    napi_get_value_external (env, argv[0], &poller);
    int32_t timeout = 0;
    napi_get_value_int32 (env, argv[1], &timeout);
    zlink_poller_event_t event;
    memset (&event, 0, sizeof (event));
    zlink_config_result_t err = ZLINK_CONFIG_OK;
    int rc = zlink_poller_wait (poller, &event, 1, timeout, &err);
    if (err != ZLINK_CONFIG_OK)
        return throw_result_error (env, "poller_wait failed", err);
    return create_poller_event_result (env, event, rc);
}

napi_value poll_events_new (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    int32_t capacity = 0;
    napi_get_value_int32 (env, argv[0], &capacity);
    if (capacity <= 0) {
        napi_throw_range_error (env, NULL, "capacity must be a positive integer");
        return NULL;
    }
    zlink_poller_event_t *events = new zlink_poller_event_t[static_cast<size_t> (capacity)]();
    return create_owned_handle (env, owned_poll_events, events);
}

napi_value poll_events_destroy (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *ptr = NULL;
    napi_get_value_external (env, argv[0], &ptr);
    forget_owned_handle (env, owned_poll_events, ptr);
    delete[] static_cast<zlink_poller_event_t *> (ptr);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

static bool poll_events_args (napi_env env,
                              napi_callback_info info,
                              zlink_poller_event_t **events,
                              int32_t *index)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *ptr = NULL;
    napi_get_value_external (env, argv[0], &ptr);
    napi_get_value_int32 (env, argv[1], index);
    if (!ptr || *index < 0) {
        napi_throw_range_error (env, NULL, "invalid poll event index");
        return false;
    }
    *events = static_cast<zlink_poller_event_t *> (ptr);
    return true;
}

napi_value poll_events_source_kind (napi_env env, napi_callback_info info)
{
    zlink_poller_event_t *events = NULL;
    int32_t index = 0;
    if (!poll_events_args (env, info, &events, &index))
        return NULL;
    napi_value out;
    napi_create_int32 (env, static_cast<int32_t> (events[index].source_kind), &out);
    return out;
}

napi_value poll_events_slot (napi_env env, napi_callback_info info)
{
    zlink_poller_event_t *events = NULL;
    int32_t index = 0;
    if (!poll_events_args (env, info, &events, &index))
        return NULL;
    napi_value out;
    napi_create_double (
      env, static_cast<double> (reinterpret_cast<uintptr_t> (events[index].user_data)), &out);
    return out;
}

napi_value poll_events_revents (napi_env env, napi_callback_info info)
{
    zlink_poller_event_t *events = NULL;
    int32_t index = 0;
    if (!poll_events_args (env, info, &events, &index))
        return NULL;
    napi_value out;
    napi_create_int32 (env, static_cast<int32_t> (events[index].events), &out);
    return out;
}

napi_value poll_events_fd (napi_env env, napi_callback_info info)
{
    zlink_poller_event_t *events = NULL;
    int32_t index = 0;
    if (!poll_events_args (env, info, &events, &index))
        return NULL;
    napi_value out;
    napi_create_int64 (env, static_cast<int64_t> (events[index].fd), &out);
    return out;
}

napi_value poller_wait_into (napi_env env, napi_callback_info info)
{
    napi_value argv[4];
    size_t argc = 4;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *poller = NULL;
    void *events_ptr = NULL;
    int32_t capacity = 0;
    int32_t timeout = 0;
    napi_get_value_external (env, argv[0], &poller);
    napi_get_value_external (env, argv[1], &events_ptr);
    napi_get_value_int32 (env, argv[2], &capacity);
    napi_get_value_int32 (env, argv[3], &timeout);
    zlink_config_result_t err = ZLINK_CONFIG_OK;
    int rc = zlink_poller_wait (poller, static_cast<zlink_poller_event_t *> (events_ptr), capacity,
                                timeout, &err);
    if (err != ZLINK_CONFIG_OK)
        return throw_result_error (env, "poller_wait_into failed", err);
    napi_value out;
    napi_create_int32 (env, rc, &out);
    return out;
}

napi_value timer_new (napi_env env, napi_callback_info info)
{
    (void) info;
    void *timer = zlink_timer_new ();
    if (!timer)
        return throw_last_error (env, "timer_new failed");
    return create_owned_handle (env, owned_timer, timer);
}

napi_value timer_destroy (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *timer = NULL;
    napi_get_value_external (env, argv[0], &timer);
    void *tmp = timer;
    int rc = zlink_timer_destroy (&tmp);
    if (rc != 0)
        return throw_result_error (env, "timer_destroy failed", rc);
    forget_owned_handle (env, owned_timer, timer);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value timer_start (napi_env env, napi_callback_info info)
{
    napi_value argv[3];
    size_t argc = 3;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *timer = NULL;
    napi_get_value_external (env, argv[0], &timer);
    bool lossless = false;
    uint64_t interval = 0;
    uint64_t repeat = 0;
    napi_get_value_bigint_uint64 (env, argv[1], &interval, &lossless);
    napi_get_value_bigint_uint64 (env, argv[2], &repeat, &lossless);
    zlink_config_result_t rc = zlink_timer_start (timer, interval, repeat);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "timer_start failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value timer_stop (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *timer = NULL;
    napi_get_value_external (env, argv[0], &timer);
    zlink_config_result_t rc = zlink_timer_stop (timer);
    if (rc != ZLINK_CONFIG_OK)
        return throw_result_error (env, "timer_stop failed", rc);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value timer_recv (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *timer = NULL;
    napi_get_value_external (env, argv[0], &timer);
    int32_t flags = 0;
    if (argc >= 2)
        napi_get_value_int32 (env, argv[1], &flags);
    uint64_t fire_count = 0;
    zlink_recv_result_t rc = zlink_timer_recv (timer, &fire_count);
    if (rc != ZLINK_RECV_OK)
        return throw_result_error (env, "timer_recv failed", rc);
    napi_value out;
    napi_create_bigint_uint64 (env, fire_count, &out);
    return out;
}

napi_value stopwatch_start (napi_env env, napi_callback_info info)
{
    (void) info;
    void *watch = zlink_stopwatch_start ();
    if (!watch)
        return throw_last_error (env, "stopwatch_start failed");
    return create_owned_handle (env, owned_stopwatch, watch);
}

napi_value stopwatch_intermediate (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *watch = NULL;
    napi_get_value_external (env, argv[0], &watch);
    unsigned long value = zlink_stopwatch_intermediate (watch);
    return create_stopwatch_value (env, value);
}

napi_value stopwatch_stop (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *watch = NULL;
    napi_get_value_external (env, argv[0], &watch);
    forget_owned_handle (env, owned_stopwatch, watch);
    unsigned long value = zlink_stopwatch_stop (watch);
    return create_stopwatch_value (env, value);
}

napi_value atomic_counter_new (napi_env env, napi_callback_info info)
{
    (void) info;
    void *counter = zlink_atomic_counter_new ();
    if (!counter)
        return throw_last_error (env, "atomic_counter_new failed");
    return create_owned_handle (env, owned_atomic_counter, counter);
}

napi_value atomic_counter_set (napi_env env, napi_callback_info info)
{
    napi_value argv[2];
    size_t argc = 2;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *counter = NULL;
    int32_t value = 0;
    napi_get_value_external (env, argv[0], &counter);
    napi_get_value_int32 (env, argv[1], &value);
    zlink_atomic_counter_set (counter, value);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}

napi_value atomic_counter_inc (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *counter = NULL;
    napi_get_value_external (env, argv[0], &counter);
    napi_value out;
    napi_create_int32 (env, zlink_atomic_counter_inc (counter), &out);
    return out;
}

napi_value atomic_counter_dec (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *counter = NULL;
    napi_get_value_external (env, argv[0], &counter);
    napi_value out;
    napi_create_int32 (env, zlink_atomic_counter_dec (counter), &out);
    return out;
}

napi_value atomic_counter_value (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *counter = NULL;
    napi_get_value_external (env, argv[0], &counter);
    napi_value out;
    napi_create_int32 (env, zlink_atomic_counter_value (counter), &out);
    return out;
}

napi_value atomic_counter_destroy (napi_env env, napi_callback_info info)
{
    napi_value argv[1];
    size_t argc = 1;
    napi_get_cb_info (env, info, &argc, argv, NULL, NULL);
    void *counter = NULL;
    napi_get_value_external (env, argv[0], &counter);
    forget_owned_handle (env, owned_atomic_counter, counter);
    zlink_atomic_counter_destroy (&counter);
    napi_value ok;
    napi_get_undefined (env, &ok);
    return ok;
}
