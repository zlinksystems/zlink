/* SPDX-License-Identifier: MPL-2.0 */

#pragma once

#include "addon_common_api.h"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <new>
#include <vector>

static const size_t k_inline_message_part_count = 8;

// A Message owns this frame. Its Buffer is only a JavaScript view of the
// zlink_msg_t storage; it is never the owning payload allocation.
struct native_message_frame_t
{
    native_message_frame_t () : references (1) {}
    zlink_msg_t message;
    std::atomic<uint32_t> references;
};

struct native_message_frame_handle_t
{
    explicit native_message_frame_handle_t (native_message_frame_t *frame_) : frame (frame_) {}
    native_message_frame_t *frame;
};

class native_message_frame_pool_t
{
  public:
    native_message_frame_pool_t () { frames_.reserve (64); }

    ~native_message_frame_pool_t ()
    {
        for (size_t index = 0; index < frames_.size (); ++index)
            delete frames_[index];
    }

    native_message_frame_t *acquire ()
    {
        if (frames_.empty ())
            return new (std::nothrow) native_message_frame_t ();
        native_message_frame_t *frame = frames_.back ();
        frames_.pop_back ();
        frame->references.store (1, std::memory_order_relaxed);
        return frame;
    }

    void recycle (native_message_frame_t *frame)
    {
        // Routed single-part receive creates one frame per message. N-API
        // receive and finalizers run on the owning JS thread, so a bounded
        // thread-local reserve removes allocator traffic without a lock.
        if (frames_.size () < 64) {
            frames_.push_back (frame);
            return;
        }
        delete frame;
    }

  private:
    std::vector<native_message_frame_t *> frames_;
};

inline native_message_frame_pool_t &native_message_frame_pool ()
{
    static thread_local native_message_frame_pool_t pool;
    return pool;
}

inline native_message_frame_t *acquire_native_message_frame ()
{
    return native_message_frame_pool ().acquire ();
}

inline void recycle_native_message_frame (native_message_frame_t *frame)
{
    native_message_frame_pool ().recycle (frame);
}

inline void retain_native_message_frame (native_message_frame_t *frame)
{
    frame->references.fetch_add (1, std::memory_order_relaxed);
}

inline void release_native_message_frame (native_message_frame_t *frame)
{
    if (!frame || frame->references.fetch_sub (1, std::memory_order_acq_rel) != 1)
        return;
    zlink_msg_close (&frame->message);
    recycle_native_message_frame (frame);
}

inline native_message_frame_t *get_native_message_frame (napi_env env, napi_value value,
                                                          const char *error_message)
{
    native_message_frame_handle_t *handle = NULL;
    if (napi_get_value_external (env, value, reinterpret_cast<void **> (&handle)) != napi_ok
        || !handle || !handle->frame) {
        napi_throw_type_error (env, NULL, error_message);
        return NULL;
    }
    return handle->frame;
}

inline void finalize_native_message_frame (napi_env env, void *data, void *hint)
{
    (void) env;
    (void) hint;
    native_message_frame_handle_t *handle =
      static_cast<native_message_frame_handle_t *> (data);
    if (!handle)
        return;
    release_native_message_frame (handle->frame);
    delete handle;
}

inline void finalize_native_message_buffer (napi_env env, void *data, void *hint)
{
    (void) env;
    (void) data;
    release_native_message_frame (static_cast<native_message_frame_t *> (hint));
}

inline napi_value create_native_message_data_buffer (napi_env env, native_message_frame_t *frame)
{
    napi_value data;
    retain_native_message_frame (frame);
    const napi_status status = napi_create_external_buffer (
      env, zlink_msg_size (&frame->message), zlink_msg_data (&frame->message),
      finalize_native_message_buffer, frame, &data);
    if (status != napi_ok) {
        release_native_message_frame (frame);
        napi_throw_error (env, NULL, "native message buffer creation failed");
        return NULL;
    }
    return data;
}

inline napi_value create_native_message_frame_handle (napi_env env, native_message_frame_t *frame)
{
    native_message_frame_handle_t *handle =
      new (std::nothrow) native_message_frame_handle_t (frame);
    if (!handle) {
        napi_throw_error (env, NULL, "native message frame handle allocation failed");
        return NULL;
    }
    napi_value native_message;
    retain_native_message_frame (frame);
    const napi_status status = napi_create_external (
      env, handle, finalize_native_message_frame, NULL, &native_message);
    if (status != napi_ok) {
        release_native_message_frame (frame);
        delete handle;
        napi_throw_error (env, NULL, "native message frame creation failed");
        return NULL;
    }
    return native_message;
}

inline napi_value create_native_message_value (napi_env env, native_message_frame_t *frame,
                                               bool include_data = true)
{
    napi_value data = NULL;
    if (include_data) {
        data = create_native_message_data_buffer (env, frame);
        if (!data) {
            release_native_message_frame (frame);
            return NULL;
        }
    }
    napi_value native_message = create_native_message_frame_handle (env, frame);
    if (!native_message) {
        release_native_message_frame (frame);
        return NULL;
    }

    napi_value out;
    napi_create_object (env, &out);
    if (include_data)
        napi_set_named_property (env, out, "data", data);
    napi_set_named_property (env, out, "nativeMessage", native_message);
    release_native_message_frame (frame);
    return out;
}

inline napi_value move_message_to_native_value (napi_env env, zlink_msg_t *source)
{
    native_message_frame_t *frame = acquire_native_message_frame ();
    if (!frame) {
        napi_throw_error (env, NULL, "native message frame allocation failed");
        return NULL;
    }
    const int init_result = zlink_msg_init (&frame->message);
    if (init_result != ZLINK_CONFIG_OK) {
        napi_value failure = throw_result_error (env, "native message frame init failed", init_result);
        recycle_native_message_frame (frame);
        return failure;
    }
    const int move_result = zlink_msg_move (&frame->message, source);
    if (move_result != ZLINK_CONFIG_OK) {
        napi_value failure = throw_result_error (env, "native message frame move failed", move_result);
        zlink_msg_close (&frame->message);
        recycle_native_message_frame (frame);
        return failure;
    }
    return create_native_message_value (env, frame);
}

inline napi_value move_message_to_native_frame_value (napi_env env, zlink_msg_t *source)
{
    native_message_frame_t *frame = acquire_native_message_frame ();
    if (!frame) {
        napi_throw_error (env, NULL, "native message frame allocation failed");
        return NULL;
    }
    const int init_result = zlink_msg_init (&frame->message);
    if (init_result != ZLINK_CONFIG_OK) {
        napi_value failure = throw_result_error (env, "native message frame init failed", init_result);
        recycle_native_message_frame (frame);
        return failure;
    }
    const int move_result = zlink_msg_move (&frame->message, source);
    if (move_result != ZLINK_CONFIG_OK) {
        napi_value failure = throw_result_error (env, "native message frame move failed", move_result);
        zlink_msg_close (&frame->message);
        recycle_native_message_frame (frame);
        return failure;
    }
    napi_value native_message = create_native_message_frame_handle (env, frame);
    release_native_message_frame (frame);
    return native_message;
}

inline napi_value create_buffer_copy_or_empty (napi_env env, const void *data, size_t len)
{
    napi_value out = NULL;
    const napi_status status =
      napi_create_buffer_copy (env, len, len == 0 ? NULL : data, NULL, &out);
    if (status != napi_ok) {
        napi_throw_error (env, NULL, "message buffer allocation failed");
        return NULL;
    }
    return out;
}

// Fill the Node-owned Buffer before releasing the received frame.
inline bool copy_received_message_buffer (napi_env env, zlink_msg_t *msg, napi_value buffer)
{
    const size_t size = zlink_msg_size (msg);
    void *bytes = NULL;
    size_t capacity = 0;
    if (napi_get_buffer_info (env, buffer, &bytes, &capacity) != napi_ok
        || capacity < size) {
        napi_throw_error (env, NULL, "message buffer allocation failed");
        return false;
    }
    std::copy_n (static_cast<const unsigned char *> (zlink_msg_data (msg)),
                 size, static_cast<unsigned char *> (bytes));
    return true;
}

inline napi_value create_received_message_buffer (napi_env env, zlink_msg_t *msg,
                                                  napi_value allocator)
{
    napi_value out, length, receiver;
    napi_create_double (env, static_cast<double> (zlink_msg_size (msg)), &length);
    napi_get_undefined (env, &receiver);
    if (napi_call_function (env, receiver, allocator, 1, &length, &out) != napi_ok) {
        napi_throw_error (env, NULL, "message buffer allocation failed");
        return NULL;
    }
    return copy_received_message_buffer (env, msg, out) ? out : NULL;
}

inline napi_value create_received_message_buffers (napi_env env, zlink_msg_t *parts,
                                                   size_t count, napi_value allocator)
{
    napi_value receiver, buffers;
    napi_get_undefined (env, &receiver);
    napi_status status;
    if (count <= k_inline_message_part_count) {
        // Inline records pass sizes directly and avoid N-API array writes.
        napi_value args[1 + k_inline_message_part_count];
        args[0] = receiver;
        for (size_t i = 0; i < count; ++i)
            napi_create_double (env, static_cast<double> (zlink_msg_size (&parts[i])), &args[i + 1]);
        status = napi_call_function (env, receiver, allocator, count + 1, args, &buffers);
    } else {
        // Keep the argument count bounded for records with arbitrary part counts.
        napi_value sizes;
        if (napi_create_array_with_length (env, count, &sizes) != napi_ok)
            return NULL;
        for (size_t i = 0; i < count; ++i) {
            napi_value size;
            napi_create_double (env, static_cast<double> (zlink_msg_size (&parts[i])), &size);
            if (napi_set_element (env, sizes, static_cast<uint32_t> (i), size) != napi_ok)
                return NULL;
        }
        status = napi_call_function (env, receiver, allocator, 1, &sizes, &buffers);
    }
    if (status != napi_ok) {
        napi_throw_error (env, NULL, "message buffer allocation failed");
        return NULL;
    }
    for (size_t i = 0; i < count; ++i) {
        napi_value buffer;
        if (napi_get_element (env, buffers, static_cast<uint32_t> (i), &buffer) != napi_ok
            || !copy_received_message_buffer (env, &parts[i], buffer))
            return NULL;
    }
    return buffers;
}

inline napi_value create_routing_id_value (napi_env env, const zlink_routing_id_t &rid)
{
    if (rid.size == 0) {
        napi_value none;
        napi_get_null (env, &none);
        return none;
    }
    return create_buffer_copy_or_empty (env, rid.data, rid.size);
}

inline napi_value create_routing_id_value_reusing (
  napi_env env, const zlink_routing_id_t &rid, napi_value candidate)
{
    if (candidate != NULL && rid.size > 0) {
        bool is_buffer = false;
        if (napi_is_buffer (env, candidate, &is_buffer) == napi_ok && is_buffer) {
            void *data = NULL;
            size_t size = 0;
            if (napi_get_buffer_info (env, candidate, &data, &size) == napi_ok
                && size == rid.size
                && std::memcmp (data, rid.data, size) == 0) {
                // HOT PATH: stable routed peers repeat the same small identity
                // on every receive. Reuse the caller-held Buffer after byte
                // validation instead of allocating and copying it again.
                return candidate;
            }
        }
    }
    return create_routing_id_value (env, rid);
}

enum message_snapshot_flags_t
{
    MESSAGE_SNAPSHOT_DEFAULT = 0,
    MESSAGE_SNAPSHOT_ALWAYS_REF_COUNT = 1 << 0
};

inline napi_value create_message_snapshot_value (napi_env env,
                                                 zlink_msg_t *msg,
                                                 napi_value allocator,
                                                 int flags = MESSAGE_SNAPSHOT_DEFAULT)
{
    napi_value obj;
    napi_create_object (env, &obj);

    // A freshly received message is solely owned by the binding, so its
    // reference count is always 1 on the receive path and the "refCount" field
    // is omitted. Only query the library when a caller explicitly asks for the
    // count to be surfaced by an explicit diagnostic path.
    int refcnt = 1;
    if (flags & MESSAGE_SNAPSHOT_ALWAYS_REF_COUNT) {
        zlink_config_result_t refcnt_err = ZLINK_CONFIG_OK;
        refcnt = zlink_msg_refcnt (msg, &refcnt_err);
        if (refcnt_err != ZLINK_CONFIG_OK)
            return throw_result_error (env, "message refcnt failed", refcnt_err);
    }

    napi_value data = create_received_message_buffer (env, msg, allocator);
    if (!data)
        return NULL;

    napi_set_named_property (env, obj, "data", data);
    if (refcnt != 1 || (flags & MESSAGE_SNAPSHOT_ALWAYS_REF_COUNT)) {
        napi_value ref_count;
        napi_create_int32 (env, refcnt, &ref_count);
        napi_set_named_property (env, obj, "refCount", ref_count);
    }
    return obj;
}
