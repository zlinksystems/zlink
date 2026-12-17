/* SPDX-License-Identifier: MPL-2.0 */
/* Included by _zlink_native.c. Each ctypes message keeps its original address;
 * multipart submission never relocates or memcpy-copies an initialized msg. */

/* Attribute identifiers are immutable module-lifetime constants. They avoid
 * allocating and hashing the same attribute names on every native entry. */
#define HOTPATH_NAMES(X)                                                                           \
    X (_receive_lock)                                                                              \
    X (header)                                                                                     \
    X (body)                                                                                       \
    X (INVALID_STATE)                                                                              \
    X (RecvResult)                                                                                 \
    X (_data_view_cache)                                                                           \
    X (_captured_context)                                                                          \
    X (_captured_completion_id)                                                                    \
    X (_claim_attempt)                                                                             \
    X (_release_contended)                                                                         \
    X (_early_records)                                                                             \
    X (_finish_early)                                                                              \
    X (waiting_native)                                                                             \
    X (settled)                                                                                    \
    X (releasable)                                                                                 \
    X (_shutdown)                                                                                  \
    X (ConfigError)                                                                                \
    X (Message)                                                                                    \
    X (RecvError)                                                                                  \
    X (ReceivedMessage)                                                                            \
    X (SubmitError)                                                                                \
    X (ZlinkCompletion)                                                                            \
    X (_DrainResult)                                                                               \
    X (_RequestEntry)                                                                              \
    X (_SendEntry)                                                                                 \
    X (_abandon)                                                                                   \
    X (_as_bytes_view)                                                                             \
    X (_attempt_request)                                                                           \
    X (_attempt_send)                                                                              \
    X (_begin_send)                                                                                \
    X (_completed_sends)                                                                           \
    X (_consume_submitted_messages)                                                                \
    X (_finish_initial_send)                                                                       \
    X (_initial_send_payload)                                                                      \
    X (_submit_initial_send)                                                                       \
    X (get_running_loop)                                                                           \
    X (setdefault)                                                                                 \
    X (to_bytes)                                                                                   \
    X (_capture_writable)                                                                          \
    X (_captured)                                                                                  \
    X (_clone_native_for_send)                                                                     \
    X (_detached)                                                                                  \
    X (_dispatch_retry)                                                                            \
    X (_entries)                                                                                   \
    X (set_result)                                                                                 \
    X (cancelled)                                                                                  \
    X (cancel)                                                                                     \
    X (_submit_failed)                                                                             \
    X (RequestError)                                                                               \
    X (_entries_by_id)                                                                             \
    X (_submitted)                                                                                 \
    X (_parts)                                                                                     \
    X (_completion_owner)                                                                          \
    X (_target)                                                                                    \
    X (submit_request)                                                                             \
    X (_timeout)                                                                                   \
    X (detach)                                                                                     \
    X (_value2member_map_)                                                                         \
    X (_early_writable)                                                                            \
    X (_error)                                                                                     \
    X (ZlinkMsg)                                                                                   \
    X (_native_extension)                                                                          \
    X (completion_messages)                                                                        \
    X (set)                                                                                        \
    X (set_exception)                                                                              \
    X (pop)                                                                                        \
    X (_finish_rejected_submit)                                                                    \
    X (_abort_rejected_submit)                                                                     \
    X (_handle)                                                                                    \
    X (_socket_handle)                                                                             \
    X (handle)                                                                                     \
    X (_index)                                                                                     \
    X (_keepalive)                                                                                 \
    X (_msg)                                                                                       \
    X (_native_wait)                                                                               \
    X (_owner)                                                                                     \
    X (_part_count)                                                                                \
    X (_public_owner)                                                                              \
    X (_public)                                                                                    \
    X (_key)                                                                                       \
    X (read)                                                                                       \
    X (_publish_writable)                                                                          \
    X (_process_completion)                                                                        \
    X (_published)                                                                                 \
    X (_release_native_wait)                                                                       \
    X (_release_payload)                                                                           \
    X (_reply_owner)                                                                               \
    X (_raw)                                                                                       \
    X (_reply_payload)                                                                             \
    X (_router_socket)                                                                             \
    X (_settled)                                                                                   \
    X (_settled_event)                                                                             \
    X (_socket)                                                                                    \
    X (_submit_parts)                                                                              \
    X (_submit_send)                                                                               \
    X (_thread_id)                                                                                 \
    X (_topic)                                                                                     \
    X (_topic_raw)                                                                                 \
    X (_track_native_wait)                                                                         \
    X (_unregister)                                                                                \
    X (_valid)                                                                                     \
    X (_value)                                                                                     \
    X (abandoned)                                                                                  \
    X (acquire)                                                                                    \
    X (admitted)                                                                                   \
    X (await_writable)                                                                             \
    X (byref)                                                                                      \
    X (call_soon_threadsafe)                                                                       \
    X (capture)                                                                                    \
    X (close)                                                                                      \
    X (completion_id)                                                                              \
    X (context)                                                                                    \
    X (create_future)                                                                              \
    X (ctypes)                                                                                     \
    X (done)                                                                                       \
    X (exception)                                                                                  \
    X (fail)                                                                                       \
    X (_from_trusted_bytes)                                                                        \
    X (future)                                                                                     \
    X (flags)                                                                                      \
    X (get)                                                                                        \
    X (kind)                                                                                       \
    X (lib)                                                                                        \
    X (loop)                                                                                       \
    X (parts)                                                                                      \
    X (payload)                                                                                    \
    X (publish_request)                                                                            \
    X (succeed_admission)                                                                          \
    X (release)                                                                                    \
    X (reply_token)                                                                                \
    X (route_generation)                                                                           \
    X (routing_id)                                                                                 \
    X (succeed_send)                                                                               \
    X (target)                                                                                     \
    X (timeout_ms)                                                                                 \
    X (_direct_completion_io)                                                                      \
    X (zlink_completion_close)                                                                     \
    X (zlink_completion_recv)                                                                      \
    X (zlink_errno)
#define DECLARE_NAME(name) static PyObject *hp_##name;
HOTPATH_NAMES(DECLARE_NAME)
#undef DECLARE_NAME

static int init_hotpath_names (void)
{
#define INIT_NAME(name) \
    if (!hp_##name) { \
        hp_##name = PyUnicode_InternFromString (#name); \
        if (!hp_##name) return -1; \
    }
    HOTPATH_NAMES(INIT_NAME)
#undef INIT_NAME
    return 0;
}
#undef HOTPATH_NAMES

static PyObject *hot_call (PyObject *object, PyObject *name, const char *format, ...)
{
    PyObject *callable = PyObject_GetAttr (object, name);
    if (!callable)
        return NULL;
    PyObject *args = NULL;
    if (format) {
        va_list ap;
        va_start (ap, format);
        args = Py_VaBuildValue (format, ap);
        va_end (ap);
        if (!args) {
            Py_DECREF (callable);
            return NULL;
        }
        if (!PyTuple_Check (args)) {
            PyObject *tuple = PyTuple_Pack (1, args);
            Py_DECREF (args);
            args = tuple;
            if (!args) {
                Py_DECREF (callable);
                return NULL;
            }
        }
    }
    PyObject *result = PyObject_CallObject (callable, args);
    Py_XDECREF (args);
    Py_DECREF (callable);
    return result;
}

/* The name is interned. Generic setters can use it directly, while custom
 * __setattr__ implementations still go through the normal dispatch. */
static setattrofunc interned_setter (PyObject *object)
{
    return Py_TYPE (object)->tp_setattro == PyObject_GenericSetAttr
      ? PyObject_GenericSetAttr : PyObject_SetAttr;
}

static void close_storage_list (PyObject *parts, Py_ssize_t start)
{
    for (Py_ssize_t i = start; i < PyList_GET_SIZE (parts); ++i) {
        Py_buffer view;
        if (PyObject_GetBuffer (PyList_GET_ITEM (parts, i), &view,
                                PyBUF_WRITABLE) == 0) {
            if (view.len == sizeof (zlink_msg_t))
                zlink_msg_close ((zlink_msg_t *) view.buf);
            PyBuffer_Release (&view);
        }
    }
}

/* Parts submitted without a heap array. */
#define SUBMIT_INLINE_PARTS 8

static Py_ssize_t payload_part_count (PyObject *payload, int sequence)
{
    Py_ssize_t count = sequence ? PySequence_Size (payload) : 1;
    if (count == 0) {
        PyErr_SetString (PyExc_ValueError, "payload must not be empty");
        return -1;
    }
    return count;
}

static int init_copied_part (zlink_msg_t *part, const char *data,
                             size_t size, int *err)
{
    int rc = zlink_msg_init_size (part, size);
    if (rc != ZLINK_CONFIG_OK)
        *err = zlink_errno ();
    else if (size)
        memcpy (zlink_msg_data (part), data, size);
    return rc;
}

static void set_part_config_error (int rc, int err)
{
    PyObject *module = PyImport_ImportModule ("zlink.contracts.errors.errors");
    PyObject *type = module ? PyObject_GetAttr (module, hp_ConfigError) : NULL;
    Py_XDECREF (module);
    PyObject *error = type ? PyObject_CallFunction (type, "ii", rc, err) : NULL;
    Py_XDECREF (type);
    if (error) {
        PyErr_SetObject ((PyObject *) Py_TYPE (error), error);
        Py_DECREF (error);
    }
}

static PyObject *part_bytes_view (PyObject *part, PyObject *as_view)
{
    if (as_view)
        return PyObject_CallOneArg (as_view, part);
    PyObject *module = PyImport_ImportModule ("zlink._runtime.handles.native_support");
    if (!module)
        return NULL;
    PyObject *view = PyObject_CallMethodObjArgs (module, hp__as_bytes_view, part, NULL);
    Py_DECREF (module);
    return view;
}

/* Borrowed owner of a native-owned received part, or NULL (no error set) for
 * any other object. */
static native_parts_owner_t *native_received_owner (PyObject *part)
{
    if (!PyObject_TypeCheck (part, &received_part_base_type))
        return NULL;
    return received_part_owner ((received_part_t *) part);
}

/* Clone one open native received part into the caller's slot; the received
 * message keeps its own part open. Returns 1 when the part is not natively
 * owned, so the caller falls back to the generic path. */
static int clone_native_received_part (PyObject *part, zlink_msg_t *destination)
{
    native_parts_owner_t *owner = native_received_owner (part);
    if (!owner)
        return 1;
    Py_ssize_t index = ((received_part_t *) part)->index;
    if (native_parts_owner_check_index (owner, index) != 0)
        return -1;
    int err = 0;
    int rc = init_cloned_message (destination, &owner->parts[index], &err);
    if (rc == 0)
        return 0;
    set_part_config_error (rc, err);
    return -1;
}

/* Initialize the caller's slot, or return a separately owned ctypes slot for
 * a submission whose parts must survive this native call. */
static int materialize_part (PyObject *part, PyObject *storage_type,
                             PyObject *message_type, PyObject *received_type,
                             PyObject *as_view, zlink_msg_t *destination,
                             PyObject **result)
{
    if (destination) {
        int cloned = clone_native_received_part (part, destination);
        if (cloned <= 0)
            return cloned;
    }
    if (destination && (PyBytes_CheckExact (part) || PyByteArray_CheckExact (part))) {
        const int is_bytes = PyBytes_CheckExact (part);
        const char *data = is_bytes ? PyBytes_AS_STRING (part)
                                    : PyByteArray_AS_STRING (part);
        Py_ssize_t size = is_bytes ? PyBytes_GET_SIZE (part)
                                   : PyByteArray_GET_SIZE (part);
        int err = 0;
        int rc = init_copied_part (destination, data, size, &err);
        if (rc == ZLINK_CONFIG_OK)
            return 0;
        set_part_config_error (rc, err);
        return -1;
    }

    PyObject *storage = NULL;
    Py_buffer dst;
    const int clone = message_type && PyObject_TypeCheck (part, (PyTypeObject *) message_type);
    if (received_type && PyObject_TypeCheck (part, (PyTypeObject *) received_type)) {
        storage = PyObject_CallMethodNoArgs (part, hp__clone_native_for_send);
        if (!storage)
            return -1;
        if (storage == Py_None)
            Py_CLEAR (storage);
    }
    if (storage) {
        if (!destination) {
            *result = storage;
            return 0;
        }
        if (PyObject_GetBuffer (storage, &dst, PyBUF_WRITABLE) != 0) {
            Py_DECREF (storage);
            return -1;
        }
        int rc = ZLINK_CONFIG_INVALID_ARGUMENT;
        if (dst.len == sizeof (zlink_msg_t)) {
            rc = zlink_msg_move (destination, (zlink_msg_t *) dst.buf);
            int err = rc == 0 ? 0 : zlink_errno ();
            zlink_msg_close ((zlink_msg_t *) dst.buf);
            if (rc != 0) {
                errno = err;
                PyErr_SetFromErrno (PyExc_OSError);
            }
        } else {
            PyErr_SetString (PyExc_ValueError, "invalid native message storage");
        }
        PyBuffer_Release (&dst);
        Py_DECREF (storage);
        return rc == 0 ? 0 : -1;
    }

    PyObject *source = clone ? PyObject_GetAttr (part, hp__msg)
      : (PyBytes_CheckExact (part) || PyByteArray_CheckExact (part)
           ? Py_NewRef (part) : part_bytes_view (part, as_view));
    if (!source)
        return -1;
    if (!destination) {
        storage = PyObject_CallNoArgs (storage_type);
        if (!storage || PyObject_GetBuffer (storage, &dst, PyBUF_WRITABLE) != 0) {
            Py_XDECREF (storage);
            Py_DECREF (source);
            return -1;
        }
        destination = (zlink_msg_t *) dst.buf;
    }
    Py_buffer src;
    if (PyObject_GetBuffer (source, &src, PyBUF_SIMPLE) != 0) {
        if (storage)
            PyBuffer_Release (&dst);
        Py_XDECREF (storage);
        Py_DECREF (source);
        return -1;
    }
    int err = 0;
    int rc = clone ? init_cloned_message (destination, (zlink_msg_t *) src.buf, &err)
                   : init_copied_part (destination, src.buf, src.len, &err);
    PyBuffer_Release (&src);
    if (storage)
        PyBuffer_Release (&dst);
    Py_DECREF (source);
    if (rc != 0) {
        Py_XDECREF (storage);
        set_part_config_error (rc, err);
        return -1;
    }
    if (result)
        *result = storage;
    return 0;
}

static PyObject *materialize_parts (PyObject *payload, PyObject *storage_type,
                                    PyObject *message_type, PyObject *received_type,
                                    PyObject *as_view)
{
    int sequence = PyList_Check (payload) || PyTuple_Check (payload);
    Py_ssize_t count = payload_part_count (payload, sequence);
    if (count < 0)
        return NULL;
    PyObject *parts = PyList_New (0);
    if (!parts)
        return NULL;
    for (Py_ssize_t i = 0; i < count; ++i) {
        PyObject *part = sequence ? PySequence_Fast_GET_ITEM (payload, i) : payload;
        PyObject *storage;
        if (materialize_part (part, storage_type, message_type, received_type,
                              as_view, NULL, &storage) != 0)
            goto fail;
        if (PyList_Append (parts, storage) != 0) {
            Py_buffer view;
            if (PyObject_GetBuffer (storage, &view, PyBUF_WRITABLE) == 0) {
                zlink_msg_close ((zlink_msg_t *) view.buf);
                PyBuffer_Release (&view);
            }
            Py_DECREF (storage);
            goto fail;
        }
        Py_DECREF (storage);
    }
    return parts;
fail:;
    PyObject *type, *value, *tb;
    PyErr_Fetch (&type, &value, &tb);
    close_storage_list (parts, 0);
    Py_DECREF (parts);
    PyErr_Restore (type, value, tb);
    return NULL;
}

static PyObject *py_materialize_parts (PyObject *self, PyObject *args)
{
    PyObject *payload, *storage_type, *message_type, *received_type, *as_view;
    (void) self;
    if (!PyArg_ParseTuple (args, "OOOOO", &payload, &storage_type,
                          &message_type, &received_type, &as_view))
        return NULL;
    return materialize_parts (payload, storage_type, message_type, received_type, as_view);
}

static int parse_submit_target (PyObject *target, zlink_routing_id_t *rid)
{
    Py_buffer view;
    if (PyObject_GetBuffer (target, &view, PyBUF_SIMPLE) != 0)
        return -1;
    int rc = copy_routing_id (&view, rid);
    PyBuffer_Release (&view);
    return rc;
}

static int send_native_parts (void *handle, const zlink_routing_id_t *rid,
                              zlink_msg_t *parts, size_t count, int flags,
                              void *context, uint64_t *completion_out)
{
    return rid ? zlink_send_rid (handle, rid, parts, count, flags, context, completion_out)
               : zlink_send (handle, parts, count, flags, context, completion_out);
}

static int submit_native_parts (void *handle, zlink_routing_id_t *rid,
                                zlink_msg_t *parts, size_t count, int flags,
                                void *context, uint64_t *completion_out,
                                int is_request, uint32_t timeout_ms,
                                int is_reply, uint64_t reply_token,
                                const char *publish_topic, int *err)
{
    int rc;
    Py_BEGIN_ALLOW_THREADS
    if (publish_topic)
        rc = zlink_publish (handle, publish_topic, parts, count, flags);
    else if (is_reply)
        rc = zlink_reply (handle, rid, reply_token, parts, count);
    else if (is_request)
        rc = zlink_request (handle, rid, parts, count, flags, timeout_ms,
                            context, completion_out);
    else
        rc = send_native_parts (handle, rid, parts, count, flags, context, completion_out);
    *err = rc == ZLINK_SUBMIT_OK ? 0 : zlink_errno ();
    Py_END_ALLOW_THREADS
    return rc;
}

/* The entry and an in-flight attempt can pin the same immutable staging.
 * Only this object owns these slots. Core receives a separate array. */
typedef struct {
    PyObject_VAR_HEAD
    zlink_msg_t parts[];
} staged_parts_t;

static void staged_parts_dealloc (staged_parts_t *record)
{
    if (Py_SIZE (record) > 0)
        zlink_multipart_close (record->parts, (size_t) Py_SIZE (record));
    PyObject_Free (record);
}

static Py_ssize_t staged_parts_size (PyObject *parts)
{
    return Py_SIZE ((staged_parts_t *) parts);
}

static PySequenceMethods staged_parts_sequence = {
  .sq_length = staged_parts_size,
};

static PyTypeObject staged_parts_type = {
  PyVarObject_HEAD_INIT (NULL, 0)
  .tp_name = "zlink._native._StagedParts",
  .tp_basicsize = offsetof (staged_parts_t, parts),
  .tp_itemsize = sizeof (zlink_msg_t),
  .tp_dealloc = (destructor) staged_parts_dealloc,
  .tp_as_sequence = &staged_parts_sequence,
  .tp_flags = Py_TPFLAGS_DEFAULT,
};

static int copy_staged_parts (PyObject *parts, zlink_msg_t *destination,
                              Py_ssize_t count, Py_ssize_t *prepared)
{
    staged_parts_t *record = (staged_parts_t *) parts;
    for (; *prepared < count; ++*prepared) {
        int err = 0;
        int rc = init_cloned_message (&destination[*prepared],
                                      &record->parts[*prepared], &err);
        if (rc != ZLINK_CONFIG_OK) {
            set_part_config_error (rc, err);
            return -1;
        }
    }
    return 0;
}

/* A request record holds immutable snapshots until admission or terminal cleanup.
 * Every attempt constructs its own Core-owned array. */
typedef struct {
    PyObject_VAR_HEAD
    PyObject *parts[];
} retained_request_parts_t;

static void retained_request_parts_dealloc (retained_request_parts_t *record)
{
    for (Py_ssize_t i = 0; i < Py_SIZE (record); ++i)
        Py_DECREF (record->parts[i]);
    PyObject_Free (record);
}

static Py_ssize_t retained_request_parts_size (PyObject *parts)
{
    return Py_SIZE ((retained_request_parts_t *) parts);
}

static PySequenceMethods retained_request_parts_sequence = {
  .sq_length = retained_request_parts_size,
};

static PyTypeObject retained_request_parts_type = {
  PyVarObject_HEAD_INIT (NULL, 0)
  .tp_name = "zlink._native._RetainedRequestParts",
  .tp_basicsize = offsetof (retained_request_parts_t, parts),
  .tp_itemsize = sizeof (PyObject *),
  .tp_dealloc = (destructor) retained_request_parts_dealloc,
  .tp_as_sequence = &retained_request_parts_sequence,
  .tp_flags = Py_TPFLAGS_DEFAULT,
};

static int copy_retained_parts (PyObject *parts, zlink_msg_t *destination,
                                Py_ssize_t count, Py_ssize_t *prepared)
{
    retained_request_parts_t *record = (retained_request_parts_t *) parts;
    for (; *prepared < count; ++*prepared) {
        PyObject *part = record->parts[*prepared];
        int err = 0;
        int rc = init_copied_part (&destination[*prepared], PyBytes_AS_STRING (part),
                                   PyBytes_GET_SIZE (part), &err);
        if (rc != ZLINK_CONFIG_OK) {
            set_part_config_error (rc, err);
            return -1;
        }
    }
    return 0;
}

static int move_storage_parts (PyObject *parts, zlink_msg_t *destination,
                               Py_ssize_t count, Py_ssize_t *prepared)
{
    for (; *prepared < count; ++*prepared) {
        Py_buffer view;
        if (PyObject_GetBuffer (PyList_GET_ITEM (parts, *prepared), &view,
                                PyBUF_WRITABLE) != 0)
            return -1;
        if (view.len != sizeof (zlink_msg_t)) {
            PyBuffer_Release (&view);
            PyErr_SetString (PyExc_ValueError, "invalid native message storage");
            return -1;
        }
        int rc = zlink_msg_move (&destination[*prepared], (zlink_msg_t *) view.buf);
        int err = rc == ZLINK_CONFIG_OK ? 0 : zlink_errno ();
        PyBuffer_Release (&view);
        if (rc != ZLINK_CONFIG_OK) {
            errno = err;
            PyErr_SetFromErrnoWithFilename (PyExc_OSError, NULL);
            return -1;
        }
    }
    return 0;
}

typedef struct {
    Py_ssize_t (*size) (PyObject *);
    int (*prepare) (PyObject *, zlink_msg_t *, Py_ssize_t, Py_ssize_t *);
    void (*close) (PyObject *, Py_ssize_t);
} submit_parts_ops_t;

static const submit_parts_ops_t *submit_parts_ops (PyObject *parts)
{
    static const submit_parts_ops_t storage = {
      PyList_Size, move_storage_parts, close_storage_list,
    };
    static const submit_parts_ops_t staged = {
      staged_parts_size, copy_staged_parts, NULL,
    };
    static const submit_parts_ops_t retained = {
      retained_request_parts_size, copy_retained_parts, NULL,
    };
    if (Py_TYPE (parts) == &staged_parts_type)
        return &staged;
    if (Py_TYPE (parts) == &retained_request_parts_type)
        return &retained;
    if (PyList_Check (parts))
        return &storage;
    PyErr_SetString (PyExc_TypeError, "invalid native parts storage");
    return NULL;
}

static void close_submit_parts (PyObject *parts, Py_ssize_t start)
{
    const submit_parts_ops_t *ops = submit_parts_ops (parts);
    if (ops && ops->close) {
        if (start < 0) {
            start += ops->size (parts);
            if (start < 0)
                start = 0;
        }
        ops->close (parts, start);
    }
}

static PyObject *owner_close_unsubmitted (PyObject *self, PyObject *args)
{
    PyObject *parts;
    Py_ssize_t start = 0;
    (void) self;
    if (!PyArg_ParseTuple (args, "O|n", &parts, &start))
        return NULL;
    close_submit_parts (parts, start);
    if (PyErr_Occurred ())
        return NULL;
    Py_RETURN_NONE;
}

static PyObject *py_submit_storage (PyObject *self, PyObject *args)
{
    unsigned long long handle, context;
    PyObject *target, *parts, *timeout;
    unsigned long long reply_token = 0;
    const char *publish_topic = NULL;
    int flags;
    (void) self;
    if (!PyArg_ParseTuple (args, "KOOiKO|Ky", &handle, &target, &parts, &flags,
                          &context, &timeout, &reply_token, &publish_topic))
        return NULL;
    const int is_reply = PyTuple_GET_SIZE (args) == 7;
    const submit_parts_ops_t *ops = submit_parts_ops (parts);
    if (!ops)
        return NULL;
    zlink_routing_id_t rid;
    if (target != Py_None && parse_submit_target (target, &rid) != 0)
        goto fail;
    zlink_routing_id_t *rid_ptr = target == Py_None ? NULL : &rid;
    /* Core takes a uint32_t millisecond timeout. unsigned long is 32 bits on
       Windows, so read 64 bits and range-check explicitly. */
    unsigned long long timeout_ms =
      timeout == Py_None ? 0 : PyLong_AsUnsignedLongLong (timeout);
    if (PyErr_Occurred ())
        goto fail;
    if (timeout_ms > UINT32_MAX) {
        PyErr_SetString (PyExc_OverflowError, "timeout exceeds UINT32_MAX milliseconds");
        goto fail;
    }
    Py_ssize_t count = ops->size (parts);
    zlink_msg_t inline_parts[SUBMIT_INLINE_PARTS];
    zlink_msg_t *native_parts = count <= SUBMIT_INLINE_PARTS
                                  ? inline_parts
                                  : PyMem_New (zlink_msg_t, count);
    if (!native_parts) {
        PyErr_NoMemory ();
        goto fail;
    }
    /* Fresh copies and moved storage both transfer ownership to this array. */
    Py_ssize_t moved = 0;
    int failed = ops->prepare (parts, native_parts, count, &moved);
    int rc = ZLINK_SUBMIT_OK, err = 0;
    uint64_t completion_id = 0;
    if (!failed) {
        void *ctx = context ? (void *) (uintptr_t) context : NULL;
        uint64_t *out = context ? &completion_id : NULL;
        rc = submit_native_parts ((void *) (uintptr_t) handle, rid_ptr,
                                  native_parts, (size_t) count, flags, ctx, out,
                                  timeout != Py_None, (uint32_t) timeout_ms,
                                  is_reply, reply_token, publish_topic, &err);
    } else if (moved > 0) {
        zlink_multipart_close (native_parts, (size_t) moved);
    }
    if (native_parts != inline_parts)
        PyMem_Free (native_parts);
    if (PyErr_Occurred ())
        goto fail;
    return Py_BuildValue ("iiK", rc, err, (unsigned long long) completion_id);
fail:;
    PyObject *type, *value, *tb;
    PyErr_Fetch (&type, &value, &tb);
    if (ops->close)
        ops->close (parts, 0);
    PyErr_Restore (type, value, tb);
    return NULL;
}

static int prepare_payload_parts (PyObject *payload, int sequence, Py_ssize_t count,
                                  PyObject *message_type, PyObject *received_type,
                                  PyObject *as_view, zlink_msg_t *parts,
                                  Py_ssize_t *initialized)
{
    for (; *initialized < count; ++*initialized) {
        PyObject *part = sequence
          ? PySequence_Fast_GET_ITEM (payload, *initialized) : payload;
        if (materialize_part (part, NULL, message_type, received_type, as_view,
                              &parts[*initialized], NULL) != 0)
            return -1;
    }
    return 0;
}

static int submit_payload_parts (unsigned long long handle, PyObject *target,
                                 PyObject *payload, int sequence, Py_ssize_t count,
                                 PyObject *message_type, PyObject *received_type,
                                 PyObject *as_view, int flags, uint64_t reply_token,
                                 void *context, uint64_t *completion_out,
                                 int *rc, int *err)
{
    zlink_msg_t inline_parts[SUBMIT_INLINE_PARTS];
    zlink_msg_t *parts = count <= SUBMIT_INLINE_PARTS ? inline_parts
      : PyMem_New (zlink_msg_t, count);
    if (!parts) {
        PyErr_NoMemory ();
        return -1;
    }
    int result = -1;
    Py_ssize_t initialized = 0;
    if (prepare_payload_parts (payload, sequence, count, message_type, received_type,
                               as_view, parts, &initialized) != 0)
        goto done;

    zlink_routing_id_t rid;
    if (target != Py_None && parse_submit_target (target, &rid) != 0)
        goto done;
    *rc = submit_native_parts ((void *) (uintptr_t) handle,
                               target == Py_None ? NULL : &rid, parts,
                               (size_t) count, flags,
                               context, completion_out, 0, 0, reply_token != 0,
                               reply_token, NULL, err);
    /* The Core terminal consumes the entire input array on every result. */
    initialized = 0;
    result = 0;
done:
    if (initialized > 0)
        zlink_multipart_close (parts, (size_t) initialized);
    if (parts != inline_parts)
        PyMem_Free (parts);
    return result;
}

static PyObject *py_submit_payload_sync (PyObject *self, PyObject *args)
{
    unsigned long long handle;
    PyObject *target, *payload, *message_type, *received_type, *as_view;
    (void) self;
    if (!PyArg_ParseTuple (args, "KOOOOO", &handle, &target, &payload,
                          &message_type, &received_type, &as_view))
        return NULL;
    int sequence = PyList_Check (payload) || PyTuple_Check (payload);
    Py_ssize_t count = payload_part_count (payload, sequence);
    int rc, err;
    if (count < 0 || submit_payload_parts (handle, target, payload, sequence, count,
                                            message_type, received_type, as_view, ZLINK_SEND_FLAGS_NONE,
                                            0, NULL, NULL, &rc, &err) < 0)
        return NULL;
    return Py_BuildValue ("ii", rc, err);
}

typedef struct managed_send_op_t
{
    PyObject_HEAD
    PyObject *socket;
    PyObject *target;
    PyObject *payload;
    PyObject *parts;
    int submitted;
} managed_send_op_t;

static int managed_send_op_traverse (managed_send_op_t *op, visitproc visit, void *arg)
{
    Py_VISIT (op->socket);
    Py_VISIT (op->target);
    Py_VISIT (op->payload);
    Py_VISIT (op->parts);
    return 0;
}

static int managed_send_op_clear (managed_send_op_t *op)
{
    Py_CLEAR (op->socket);
    Py_CLEAR (op->target);
    Py_CLEAR (op->payload);
    Py_CLEAR (op->parts);
    return 0;
}

static void managed_send_op_dealloc (managed_send_op_t *op)
{
    PyObject_GC_UnTrack (op);
    managed_send_op_clear (op);
    PyObject_GC_Del (op);
}

static int managed_send_op_check_open (managed_send_op_t *op)
{
    if (op->submitted)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, 0);
    return 0;
}

static PyObject *managed_send_op_add (managed_send_op_t *op, PyObject *payload,
                                      PyObject *batch)
{
    if (managed_send_op_check_open (op) < 0)
        return NULL;
    if (!op->parts && !op->payload) {
        Py_XINCREF (payload);
        Py_XINCREF (batch);
        op->payload = payload;
        op->parts = batch;
        return Py_NewRef ((PyObject *) op);
    }

    /* Keep messages() in tuple storage even for zero or one added part. */
    Py_ssize_t prior = op->parts ? PyTuple_GET_SIZE (op->parts) : 1;
    Py_ssize_t added = batch ? PyTuple_GET_SIZE (batch) : 1;
    if (!op->parts || added) {
        if (added > PY_SSIZE_T_MAX - prior)
            return PyErr_NoMemory ();
        PyObject *parts = PyTuple_New (prior + added);
        if (!parts)
            return NULL;
        for (Py_ssize_t i = 0; i < prior; ++i) {
            PyObject *part = op->parts ? PyTuple_GET_ITEM (op->parts, i) : op->payload;
            PyTuple_SET_ITEM (parts, i, Py_NewRef (part));
        }
        for (Py_ssize_t i = 0; i < added; ++i) {
            PyObject *part = batch ? PyTuple_GET_ITEM (batch, i) : payload;
            PyTuple_SET_ITEM (parts, prior + i, Py_NewRef (part));
        }
        Py_XSETREF (op->parts, parts);
        Py_CLEAR (op->payload);
    }
    return Py_NewRef ((PyObject *) op);
}

static PyObject *managed_send_op_message (managed_send_op_t *op,
                                          PyObject *const *args, Py_ssize_t nargs,
                                          PyObject *kwnames)
{
    /* The positional case receives the payload directly through vectorcall. */
    if (nargs == 1 && (!kwnames || PyTuple_GET_SIZE (kwnames) == 0))
        return managed_send_op_add (op, args[0], NULL);
    if (nargs == 0 && kwnames && PyTuple_GET_SIZE (kwnames) == 1
        && PyUnicode_CompareWithASCIIString (PyTuple_GET_ITEM (kwnames, 0), "payload") == 0)
        return managed_send_op_add (op, args[0], NULL);
    PyErr_SetString (PyExc_TypeError, "message() requires one payload argument");
    return NULL;
}

static PyObject *managed_send_op_messages (managed_send_op_t *op, PyObject *args)
{
    return managed_send_op_add (op, NULL, args);
}

static PyObject *socket_handle_object (PyObject *socket);

static PyObject *managed_send_op_submit_buffers (managed_send_op_t *op,
                                                 PyObject *payload, Py_ssize_t count)
{
    PyObject *handle_obj = socket_handle_object (op->socket);
    if (!handle_obj)
        return NULL;
    if (!PyLong_Check (handle_obj)) {
        PyErr_Format (PyExc_TypeError, "argument 1 must be int, not %.50s",
                      Py_TYPE (handle_obj)->tp_name);
        Py_DECREF (handle_obj);
        return NULL;
    }
    unsigned long long handle = PyLong_AsUnsignedLongLongMask (handle_obj);
    Py_DECREF (handle_obj);

    int rc, err;
    if (submit_payload_parts (handle, op->target, payload, count > 1, count,
                              NULL, NULL, NULL, ZLINK_SEND_FLAGS_NONE,
                              0, NULL, NULL, &rc, &err) < 0)
        return NULL;
    if (rc == ZLINK_SUBMIT_OK)
        Py_RETURN_NONE;
    raise_submit_error (rc, err);
    return NULL;
}

static int managed_send_op_can_copy_part (PyObject *part)
{
    if (PyBytes_CheckExact (part) || PyByteArray_CheckExact (part)
        || PyMemoryView_Check (part))
        return 1;
    if (!PyObject_CheckBuffer (part))
        return 0;

    /* Message subclasses can export a buffer and still require native
     * message ownership handling. */
    PyObject *module = PyImport_ImportModule ("zlink._runtime.messaging.native_parts");
    if (!module)
        return -1;
    PyObject *message_type = PyObject_GetAttr (module, hp_Message);
    PyObject *received_type = message_type
      ? PyObject_GetAttr (module, hp_ReceivedMessage) : NULL;
    Py_DECREF (module);
    int result = received_type
      ? !PyObject_TypeCheck (part, (PyTypeObject *) message_type)
        && !PyObject_TypeCheck (part, (PyTypeObject *) received_type)
      : -1;
    Py_XDECREF (received_type);
    Py_XDECREF (message_type);
    return result;
}

static int managed_send_op_can_copy_payload (PyObject *payload, Py_ssize_t count)
{
    /* A single list or tuple keeps its legacy interpretation in the owner. */
    if (count == 1)
        return PyList_Check (payload) || PyTuple_Check (payload)
          ? 0 : managed_send_op_can_copy_part (payload);
    /* Select the owner before acquiring any buffer or invoking conversion. */
    for (Py_ssize_t i = 0; i < count; ++i) {
        int copy = managed_send_op_can_copy_part (PyTuple_GET_ITEM (payload, i));
        if (copy <= 0)
            return copy;
    }
    return 1;
}

static PyObject *managed_send_op_submit (managed_send_op_t *op, int synchronous)
{
    if (managed_send_op_check_open (op) < 0)
        return NULL;
    Py_ssize_t count = op->parts ? PyTuple_GET_SIZE (op->parts) : (op->payload != NULL);
    if (count == 0)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_ARGUMENT, 0), NULL;
    op->submitted = 1;

    PyObject *payload = op->payload;
    if (op->parts)
        payload = count == 1
          ? PyTuple_GET_ITEM (op->parts, 0) : op->parts;
    int copy = synchronous ? managed_send_op_can_copy_payload (payload, count) : 0;
    if (copy < 0)
        return NULL;
    if (copy)
        return managed_send_op_submit_buffers (op, payload, count);
    return PyObject_CallMethodObjArgs (op->socket, hp__submit_send, op->target,
                                       payload, synchronous ? Py_True : Py_False, NULL);
}

static PyObject *managed_send_op_submit_async (managed_send_op_t *op,
                                               PyObject *Py_UNUSED (ignored))
{
    return managed_send_op_submit (op, 0);
}

static PyObject *managed_send_op_submit_sync (managed_send_op_t *op,
                                              PyObject *Py_UNUSED (ignored))
{
    return managed_send_op_submit (op, 1);
}

static PyMethodDef managed_send_op_methods[] = {
  {"message", (PyCFunction) (void (*)(void)) managed_send_op_message,
   METH_FASTCALL | METH_KEYWORDS, "message($self, /, payload)\n--\n\nAdd one payload part."},
  {"messages", (PyCFunction) managed_send_op_messages, METH_VARARGS,
   "messages($self, /, *payloads)\n--\n\nAdd payload parts in order."},
  {"submit", (PyCFunction) managed_send_op_submit_async, METH_NOARGS,
   "submit($self, /)\n--\n\nSubmit and return the admission stage."},
  {"submit_sync", (PyCFunction) managed_send_op_submit_sync, METH_NOARGS,
   "submit_sync($self, /)\n--\n\nSubmit and wait for admission."},
  {NULL, NULL, 0, NULL},
};

static PyTypeObject managed_send_op_type = {
  PyVarObject_HEAD_INIT (NULL, 0)
  .tp_name = "zlink._native._zlink_native.ManagedSendOp",
  .tp_basicsize = sizeof (managed_send_op_t),
  .tp_dealloc = (destructor) managed_send_op_dealloc,
  .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC,
  .tp_traverse = (traverseproc) managed_send_op_traverse,
  .tp_clear = (inquiry) managed_send_op_clear,
  .tp_methods = managed_send_op_methods,
};

static PyObject *py_managed_send_op (PyObject *self, PyObject *const *args,
                                     Py_ssize_t nargs)
{
    (void) self;
    if (nargs < 1 || nargs > 2) {
        PyErr_SetString (PyExc_TypeError, "managed_send_op requires a socket and optional target");
        return NULL;
    }
    managed_send_op_t *op = PyObject_GC_New (managed_send_op_t, &managed_send_op_type);
    if (!op)
        return NULL;
    op->socket = Py_NewRef (args[0]);
    op->target = Py_NewRef (nargs == 2 ? args[1] : Py_None);
    op->payload = NULL;
    op->parts = NULL;
    op->submitted = 0;
    PyObject_GC_Track (op);
    return (PyObject *) op;
}

/* ROUTER reply builder. Plain byte parts are submitted in one native call
 * without a Python frame; every other payload keeps the socket's Python
 * `_reply_payload` path, so ownership and error contracts are unchanged. */
static PyObject *bound_routing_type;

typedef struct managed_reply_op_t
{
    managed_send_op_t send;
    PyObject *token;
} managed_reply_op_t;

static int managed_reply_op_traverse (managed_reply_op_t *op, visitproc visit, void *arg)
{
    Py_VISIT (op->token);
    return managed_send_op_traverse (&op->send, visit, arg);
}

static int managed_reply_op_clear (managed_reply_op_t *op)
{
    Py_CLEAR (op->token);
    return managed_send_op_clear (&op->send);
}

static void managed_reply_op_dealloc (managed_reply_op_t *op)
{
    PyObject_GC_UnTrack (op);
    managed_reply_op_clear (op);
    PyObject_GC_Del (op);
}

/* Only bytes, bytearray and natively owned received parts take the native
 * path; Message, memoryview and everything else keep the Python path. */
static int managed_reply_op_native_payload (PyObject *payload, Py_ssize_t count)
{
    for (Py_ssize_t i = 0; i < count; ++i) {
        PyObject *part = count == 1 ? payload : PyTuple_GET_ITEM (payload, i);
        if (!PyBytes_CheckExact (part) && !PyByteArray_CheckExact (part)
            && !native_received_owner (part))
            return 0;
    }
    return 1;
}

static PyObject *managed_reply_op_python_submit (managed_reply_op_t *op)
{
    PyObject *parts = NULL;
    if (op->send.parts) {
        parts = PySequence_List (op->send.parts);
    } else {
        parts = PyList_New (1);
        if (parts)
            PyList_SET_ITEM (parts, 0, Py_NewRef (op->send.payload));
    }
    if (!parts)
        return NULL;
    PyObject *result = PyObject_CallMethodObjArgs (
      op->send.socket, hp__reply_payload, op->send.target, op->token, parts, NULL);
    Py_DECREF (parts);
    return result;
}

static PyObject *managed_reply_op_submit (managed_reply_op_t *op,
                                          PyObject *Py_UNUSED (ignored))
{
    if (managed_send_op_check_open (&op->send) < 0)
        return NULL;
    Py_ssize_t count = op->send.parts ? PyTuple_GET_SIZE (op->send.parts)
                                      : (op->send.payload != NULL);
    if (count == 0)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_ARGUMENT, 0), NULL;
    op->send.submitted = 1;

    PyObject *payload = op->send.payload;
    if (op->send.parts)
        payload = count == 1 ? PyTuple_GET_ITEM (op->send.parts, 0) : op->send.parts;
    int copy = managed_reply_op_native_payload (payload, count);

    PyObject *rid = op->send.target;
    PyObject *raw = NULL;
    if (copy && !PyBytes_CheckExact (rid)) {
        copy = bound_routing_type
          && PyObject_TypeCheck (rid, (PyTypeObject *) bound_routing_type);
        if (copy) {
            raw = PyObject_GetAttr (rid, hp__raw);
            if (!raw)
                return NULL;
            rid = raw;
        }
    }
    if (copy && !(PyBytes_CheckExact (rid) && PyBytes_GET_SIZE (rid) > 0
                  && PyBytes_GET_SIZE (rid) <= 255))
        copy = 0;

    unsigned long long handle = 0, token = 0;
    if (copy) {
        PyObject *handle_obj = socket_handle_object (op->send.socket);
        if (!handle_obj) {
            Py_XDECREF (raw);
            return NULL;
        }
        copy = PyLong_Check (handle_obj);
        if (copy)
            handle = PyLong_AsUnsignedLongLongMask (handle_obj);
        Py_DECREF (handle_obj);
    }
    if (copy) {
        PyObject *value = PyObject_GetAttr (op->token, hp__value);
        if (!value) {
            Py_XDECREF (raw);
            return NULL;
        }
        token = PyLong_AsUnsignedLongLong (value);
        Py_DECREF (value);
        if (token == (unsigned long long) -1 && PyErr_Occurred ()) {
            Py_XDECREF (raw);
            return NULL;
        }
        copy = token != 0;
    }
    if (!copy) {
        Py_XDECREF (raw);
        return managed_reply_op_python_submit (op);
    }

    int rc, err;
    int failed = submit_payload_parts (handle, rid, payload, count > 1, count,
                                       NULL, NULL, NULL, ZLINK_SEND_FLAGS_NONE,
                                       token, NULL, NULL, &rc, &err);
    Py_XDECREF (raw);
    if (failed < 0)
        return NULL;
    if (rc == ZLINK_SUBMIT_OK)
        Py_RETURN_NONE;
    raise_submit_error (rc, err);
    return NULL;
}

static PyMethodDef managed_reply_op_methods[] = {
  {"message", (PyCFunction) (void (*)(void)) managed_send_op_message,
   METH_FASTCALL | METH_KEYWORDS, "message($self, /, payload)\n--\n\nAdd one payload part."},
  {"messages", (PyCFunction) managed_send_op_messages, METH_VARARGS,
   "messages($self, /, *payloads)\n--\n\nAdd payload parts in order."},
  {"submit", (PyCFunction) managed_reply_op_submit, METH_NOARGS,
   "submit($self, /)\n--\n\nSubmit the reply."},
  {NULL, NULL, 0, NULL},
};

static PyTypeObject managed_reply_op_type = {
  PyVarObject_HEAD_INIT (NULL, 0)
  .tp_name = "zlink._native._zlink_native.ManagedReplyOp",
  .tp_basicsize = sizeof (managed_reply_op_t),
  .tp_dealloc = (destructor) managed_reply_op_dealloc,
  .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC,
  .tp_traverse = (traverseproc) managed_reply_op_traverse,
  .tp_clear = (inquiry) managed_reply_op_clear,
  .tp_methods = managed_reply_op_methods,
};

static PyObject *py_managed_reply_op (PyObject *self, PyObject *const *args,
                                      Py_ssize_t nargs)
{
    (void) self;
    if (nargs != 3) {
        PyErr_SetString (PyExc_TypeError,
                         "managed_reply_op requires a socket, routing id and token");
        return NULL;
    }
    managed_reply_op_t *op = PyObject_GC_New (managed_reply_op_t, &managed_reply_op_type);
    if (!op)
        return NULL;
    op->send.socket = Py_NewRef (args[0]);
    op->send.target = Py_NewRef (args[1]);
    op->send.payload = NULL;
    op->send.parts = NULL;
    op->send.submitted = 0;
    op->token = Py_NewRef (args[2]);
    PyObject_GC_Track (op);
    return (PyObject *) op;
}

static PyObject *build_native_received_parts (native_parts_owner_t *owner,
                                              PyTypeObject *type)
{
    if (!PyType_IsSubtype (type, &received_part_base_type)) {
        PyErr_SetString (PyExc_TypeError, "expected a native received part type");
        return NULL;
    }
    PyObject *parts = PyTuple_New (owner->part_count);
    if (!parts)
        return NULL;
    for (Py_ssize_t i = 0; i < owner->part_count; ++i) {
        received_part_t *part = (received_part_t *) type->tp_alloc (type, 0);
        if (!part) {
            Py_DECREF (parts);
            return NULL;
        }
        part->owner = Py_NewRef ((PyObject *) owner);
        part->index = i;
        PyTuple_SET_ITEM (parts, i, (PyObject *) part);
    }
    return parts;
}

static PyObject *build_received_parts_with_count (PyObject *owner, PyTypeObject *type,
                                                  Py_ssize_t count)
{
    PyObject *parts = PyTuple_New (count);
    if (!parts)
        return NULL;
    for (Py_ssize_t i = 0; i < count; ++i) {
        PyObject *message = type->tp_alloc (type, 0);
        PyObject *index = PyLong_FromSsize_t (i);
        if (!message || !index
            || PyObject_SetAttr (message, hp__owner, owner) < 0
            || PyObject_SetAttr (message, hp__index, index) < 0
            || PyObject_SetAttr (message, hp_routing_id, Py_None) < 0) {
            Py_XDECREF (message);
            Py_XDECREF (index);
            Py_DECREF (parts);
            return NULL;
        }
        Py_DECREF (index);
        PyTuple_SET_ITEM (parts, i, message);
    }
    return parts;
}

static PyObject *build_received_parts (PyObject *owner, PyTypeObject *type)
{
    PyObject *size = PyObject_GetAttr (owner, hp__part_count);
    if (!size)
        return NULL;
    Py_ssize_t count = PyLong_AsSsize_t (size);
    Py_DECREF (size);
    if (count < 0)
        return NULL;
    return build_received_parts_with_count (owner, type, count);
}

static PyObject *py_build_received_parts (PyObject *self, PyObject *args)
{
    PyObject *owner;
    PyTypeObject *type, *native_type;
    (void) self;
    if (!PyArg_ParseTuple (args, "OO!O!", &owner, &PyType_Type, &type,
                           &PyType_Type, &native_type))
        return NULL;
    if (Py_TYPE (owner) == &native_parts_owner_type)
        return build_native_received_parts ((native_parts_owner_t *) owner, native_type);
    return build_received_parts (owner, type);
}

/* Same phases as routed_async._CompletionEntry. Shutdown requests cleanup
 * by setting STOP. The current writer completes it before relinquishing
 * the entry. No other request shares the word. */
enum
{
    ENTRY_SUBMIT = 1,
    ENTRY_RECORD = 2,
    ENTRY_STOP = 4
};

static int claim_writer (PyObject *entry, int phase)
{
    return PyObject_TypeCheck (entry, &word_type)
           && phase_cas (&((atomic_word_t *) entry)->phase, 0, phase);
}

static int claim_attempt (PyObject *entry)
{
    if (claim_writer (entry, ENTRY_SUBMIT))
        return 1;
    PyObject *claimed = PyObject_CallMethodNoArgs (entry, hp__claim_attempt);
    if (!claimed)
        return -1;
    int result = PyObject_IsTrue (claimed);
    Py_DECREF (claimed);
    return result;
}

static int release_writer (PyObject *owner, PyObject *entry, int phase)
{
    int rc = 0;
    if (phase == ENTRY_SUBMIT && !PyErr_Occurred ()) {
        PyObject *pending = PyObject_GetAttr (owner, hp__early_records);
        if (pending && PyDict_Size (pending) > 0) {
            PyObject *joined = PyObject_CallMethodOneArg (owner, hp__finish_early, entry);
            Py_XDECREF (joined);
        }
        Py_XDECREF (pending);
        rc = PyErr_Occurred () ? -1 : 0;
    }
    if (phase_cas (&((atomic_word_t *) entry)->phase, phase, 0))
        return rc;
    PyObject *type, *value, *tb;
    PyErr_Fetch (&type, &value, &tb);
    PyObject *result = PyObject_CallMethodOneArg (owner, hp__release_contended, entry);
    Py_XDECREF (result);
    if (type)
        PyErr_Restore (type, value, tb);
    return result ? rc : -1;
}

static int entry_truth (PyObject *entry, PyObject *name)
{
    PyObject *value = PyObject_GetAttr (entry, name);
    if (!value)
        return -1;
    int result = PyObject_IsTrue (value);
    Py_DECREF (value);
    return result;
}

static PyObject *entry_init_impl (PyObject *entry, int kind, PyObject *loop)
{
    setattrofunc set_attr = interned_setter (entry);
    PyObject *future = NULL, *admitted = NULL;
    PyObject *settled_event = NULL;
    if (loop == Py_None) {
        PyObject *threading = PyImport_ImportModule ("threading");
        settled_event = threading ? PyObject_CallMethod (threading, "Event", NULL) : NULL;
        Py_XDECREF (threading);
        if (!settled_event) {
            return NULL;
        }
    }
    admitted = loop != Py_None
      ? PyObject_CallMethodNoArgs (loop, hp_create_future) : Py_NewRef (Py_None);
    future = !admitted ? NULL : kind == ZLINK_COMPLETION_SEND
      ? Py_NewRef (admitted)
      : loop != Py_None ? PyObject_CallMethodNoArgs (loop, hp_create_future) : Py_NewRef (Py_None);
    PyObject *kind_obj = PyLong_FromLong (kind);
    PyObject *zero = PyLong_FromLong (0);
    if (!admitted || !future || !kind_obj || !zero)
        goto done;
    if (set_attr (entry, hp_kind, kind_obj) < 0
        || set_attr (entry, hp_loop, loop) < 0
        || set_attr (entry, hp_future, future) < 0
        || set_attr (entry, hp_admitted, admitted) < 0
        || (settled_event && PyObject_SetAttrString (entry, "_settled_event", settled_event) < 0))
        goto done;
    PyObject *false_fields[] = {hp__published, hp__captured, hp__settled, hp__detached, hp__native_wait, NULL};
    PyObject *none_fields[] = {hp__value, hp__error, NULL};
    PyObject *zero_fields[] = {hp__captured_completion_id, hp__captured_context, hp_completion_id, NULL};
    for (PyObject **field = false_fields; *field; ++field)
        if (set_attr (entry, *field, Py_False) < 0)
            goto done;
    for (PyObject **field = none_fields; *field; ++field)
        if (set_attr (entry, *field, Py_None) < 0)
            goto done;
    for (PyObject **field = zero_fields; *field; ++field)
        if (set_attr (entry, *field, zero) < 0)
            goto done;
done:
    Py_XDECREF (settled_event);
    Py_XDECREF (future);
    Py_XDECREF (admitted);
    Py_XDECREF (kind_obj);
    Py_XDECREF (zero);
    if (PyErr_Occurred ())
        return NULL;
    Py_RETURN_NONE;
}

static PyObject *entry_init (PyObject *entry, PyObject *args, PyObject *kwargs)
{
    static char *keywords[] = {"kind", "loop", NULL};
    int kind;
    PyObject *loop = Py_None;
    if (!PyArg_ParseTupleAndKeywords (args, kwargs, "i|O", keywords, &kind, &loop))
        return NULL;
    return entry_init_impl (entry, kind, loop);
}

typedef enum {
    REQUEST_PUBLISH,
    REQUEST_RECORD,
    REQUEST_SUBMIT_FAILED,
    REQUEST_ABANDON,
    REQUEST_TERMINAL_FAILED,
    REQUEST_CLOSE,
} request_entry_event_t;

typedef struct {
    zlink_completion_t *record;
    PyObject *completion;
    PyObject *module;
    PyObject *native;
    PyObject *id;
    PyObject *context;
} request_record_t;

static PyObject *request_entry_transition (PyObject *entry, request_entry_event_t event,
                                           PyObject *arg, const request_record_t *record);

static PyObject *send_entry_succeed (PyObject *entry, PyObject *Py_UNUSED (unused))
{
    return request_entry_transition (entry, REQUEST_PUBLISH, NULL, NULL);
}

static PyMethodDef entry_init_def = {"__init__", (PyCFunction) entry_init, METH_VARARGS | METH_KEYWORDS, NULL};
static PyMethodDef send_succeed_def = {"succeed_send", send_entry_succeed, METH_NOARGS, NULL};

/* The active writer publishes settled only after the result and token. */
static PyObject *entry_state (PyObject *entry, void *closure)
{
    PyObject *field = closure ? *(PyObject **) closure : hp__settled;
    PyObject *result = PyObject_GetAttr (entry, field);
    if (!closure && result && PyObject_IsTrue (result)) {
        int waiting = entry_truth (entry, hp__native_wait);
        Py_CLEAR (result);
        if (waiting >= 0)
            result = PyBool_FromLong (!waiting);
    }
    return result;
}

static PyGetSetDef entry_properties[] = {
  {"settled", entry_state, NULL, NULL, &hp__settled},
  {"waiting_native", entry_state, NULL, NULL, &hp__native_wait},
  {"releasable", entry_state, NULL, NULL, NULL},
  {NULL}
};

static PyObject *send_entry_init (PyObject *entry, PyObject *args, PyObject *kwargs)
{
    static char *keywords[] = {"loop", "target", "native_parts", NULL};
    PyObject *loop, *target, *parts;
    if (!PyArg_ParseTupleAndKeywords (args, kwargs, "OOO", keywords, &loop, &target, &parts))
        return NULL;
    PyObject *result = entry_init_impl (entry, ZLINK_COMPLETION_SEND, loop);
    if (!result)
        return NULL;
    Py_DECREF (result);
    PyObject *retained_target = target == Py_None ? Py_NewRef (Py_None) : PyObject_Bytes (target);
    if (!retained_target)
        return NULL;
    int rc = PyObject_SetAttr (entry, hp_target, retained_target);
    Py_DECREF (retained_target);
    if (rc < 0 || PyObject_SetAttr (entry, hp_payload, parts) < 0)
        return NULL;
    Py_RETURN_NONE;
}

static PyMethodDef send_init_def = {"__init__", (PyCFunction) send_entry_init, METH_VARARGS | METH_KEYWORDS, NULL};

static PyObject *materialize_payload (PyObject *payload);

static PyObject *materialize_request_payload (PyObject *payload)
{
    if (payload == Py_None)
        return Py_NewRef (Py_None);

    int sequence = PyList_CheckExact (payload) || PyTuple_CheckExact (payload);
    Py_ssize_t count = sequence ? PySequence_Fast_GET_SIZE (payload) : 1;
    if (!count)
        return materialize_payload (payload);
    /* Every exact bytes or bytearray part is retained as a bytes snapshot, with no
     * size threshold. A bytearray costs one extra copy of its own length (about
     * length / memory bandwidth), while the native staging path costs a fixed
     * per-part setup (storage object, Core init, move) plus the same single copy
     * into Core. Request/reply measurements of always-snapshot against never-
     * snapshot (3 to 9 pairs per cell, 64 B to 65536 B requests, inproc and tcp)
     * found snapshot faster up to 4096 B and no slower at 16384 B and 65536 B, so
     * no size makes staging the better choice. Other buffer types keep native
     * staging. */
    for (Py_ssize_t i = 0; i < count; ++i) {
        PyObject *part = sequence ? PySequence_Fast_GET_ITEM (payload, i) : payload;
        if (!PyBytes_CheckExact (part) && !PyByteArray_CheckExact (part))
            return materialize_payload (payload);
    }

    retained_request_parts_t *record =
      PyObject_NewVar (retained_request_parts_t, &retained_request_parts_type, count);
    if (!record)
        return NULL;
    for (Py_ssize_t i = 0; i < count; ++i) {
        PyObject *part = sequence ? PySequence_Fast_GET_ITEM (payload, i) : payload;
        PyObject *snapshot = PyBytes_CheckExact (part) ? Py_NewRef (part)
          : PyBytes_FromStringAndSize (PyByteArray_AS_STRING (part), PyByteArray_GET_SIZE (part));
        if (!snapshot) {
            Py_SET_SIZE (record, i);
            Py_DECREF (record);
            return NULL;
        }
        record->parts[i] = snapshot;
    }
    return (PyObject *) record;
}


static PyObject *request_entry_init (PyObject *entry, PyObject *args, PyObject *kwargs)
{
    static char *keywords[] = {"loop", "timeout_ms", "target", "payload", NULL};
    PyObject *loop, *timeout_ms, *target = Py_None, *payload = Py_None;
    if (!PyArg_ParseTupleAndKeywords (args, kwargs, "OO|OO", keywords, &loop, &timeout_ms, &target,
                                      &payload))
        return NULL;
    PyObject *result = entry_init_impl (entry, ZLINK_COMPLETION_REQUEST, loop);
    if (!result)
        return NULL;
    Py_DECREF (result);
    /* Same order and same first failure as the Python __init__: target, timeout, then payload. */
    PyObject *retained_target = target == Py_None ? Py_NewRef (Py_None) : PyObject_Bytes (target);
    if (!retained_target)
        return NULL;
    PyObject *retained_timeout = PyNumber_Long (timeout_ms);
    if (!retained_timeout) {
        Py_DECREF (retained_target);
        return NULL;
    }
    PyObject *parts = materialize_request_payload (payload);
    setattrofunc set_attr = interned_setter (entry);
    int rc = -1;
    if (parts)
        rc = (set_attr (entry, hp_target, retained_target) < 0
              || set_attr (entry, hp_timeout_ms, retained_timeout) < 0
              || set_attr (entry, hp_payload, parts) < 0) ? -1 : 0;
    Py_DECREF (retained_target);
    Py_DECREF (retained_timeout);
    Py_XDECREF (parts);
    if (rc < 0)
        return NULL;
    Py_RETURN_NONE;
}

static PyMethodDef request_init_def = {"__init__", (PyCFunction) request_entry_init, METH_VARARGS | METH_KEYWORDS, NULL};

static PyObject *entry_release_payload (PyObject *entry, PyObject *Py_UNUSED (unused))
{
    PyObject *parts = PyObject_GetAttr (entry, hp_payload);
    PyObject *target = parts ? PyObject_GetAttr (entry, hp_target) : NULL;
    int rc = target && PyObject_SetAttr (entry, hp_payload, Py_None) == 0
      ? PyObject_SetAttr (entry, hp_target, Py_None) : -1;
    Py_XDECREF (target);
    Py_XDECREF (parts);
    if (rc < 0)
        return NULL;
    Py_RETURN_NONE;
}

/* A caller that cancelled or dropped an awaitable stage abandons the request. */
static int request_abandoned (PyObject *entry)
{
    PyObject *fields[2] = {hp_admitted, hp_future};
    for (int i = 0; i < 2; ++i) {
        PyObject *future = PyObject_GetAttr (entry, fields[i]);
        if (!future)
            return -1;
        if (future != Py_None) {
            PyObject *cancelled = PyObject_CallMethodNoArgs (future, hp_cancelled);
            Py_DECREF (future);
            if (!cancelled)
                return -1;
            int truth = PyObject_IsTrue (cancelled);
            Py_DECREF (cancelled);
            if (truth)
                return truth;
        } else
            Py_DECREF (future);
    }
    return 0;
}

/* Resolves the admission future on its own loop thread, otherwise through the loop. */
static int request_succeed_admission (PyObject *entry)
{
    PyObject *future = PyObject_GetAttr (entry, hp_admitted);
    if (!future)
        return -1;
    int rc = 0;
    if (future == Py_None)
        goto done;
    PyObject *done_flag = PyObject_CallMethodNoArgs (future, hp_done);
    if (!done_flag) {
        rc = -1;
        goto done;
    }
    int already = PyObject_IsTrue (done_flag);
    Py_DECREF (done_flag);
    if (already)
        goto done;
    PyObject *loop = PyObject_GetAttr (entry, hp_loop);
    if (!loop) {
        rc = -1;
        goto done;
    }
    PyObject *thread_id = PyObject_GetAttr (loop, hp__thread_id);
    if (!thread_id)
        PyErr_Clear ();
    int same_thread = thread_id && PyLong_Check (thread_id)
      && PyLong_AsUnsignedLong (thread_id) == PyThread_get_thread_ident ();
    if (PyErr_Occurred ())
        PyErr_Clear ();
    Py_XDECREF (thread_id);
    if (same_thread) {
        PyObject *set = PyObject_CallMethodOneArg (future, hp_set_result, Py_None);
        if (!set)
            rc = -1;
        Py_XDECREF (set);
    } else {
        /* Decision owner: _RequestEntry.succeed_admission (routed_async.py) decides the
         * cross-thread hand-off to the entry loop; C only decides the same-thread case above. */
        PyObject *scheduled = PyObject_CallMethodNoArgs (entry, hp_succeed_admission);
        if (!scheduled)
            rc = -1;
        Py_XDECREF (scheduled);
    }
    Py_DECREF (loop);
done:
    Py_DECREF (future);
    return rc;
}

static PyObject *entry_publish (PyObject *entry, PyObject *id)
{
    return request_entry_transition (entry, REQUEST_PUBLISH, id, NULL);
}

/* The staged request is released before admission and token publication. */
static PyObject *request_entry_publish (PyObject *entry, PyObject *id)
{
    PyObject *released = entry_release_payload (entry, NULL);
    if (!released)
        return NULL;
    Py_DECREF (released);
    if (request_succeed_admission (entry) < 0)
        return NULL;
    return entry_publish (entry, id);
}

static PyObject *entry_publish_request (PyObject *entry, PyObject *id)
{
    if (request_succeed_admission (entry) < 0)
        return NULL;
    return entry_publish (entry, id);
}

static PyObject *entry_submit_failed (PyObject *entry, PyObject *error)
{
    return request_entry_transition (entry, REQUEST_SUBMIT_FAILED, error, NULL);
}

static PyObject *entry_fail (PyObject *entry, PyObject *error)
{
    return request_entry_transition (entry, REQUEST_TERMINAL_FAILED, error, NULL);
}

static PyObject *entry_abandon (PyObject *entry, PyObject *Py_UNUSED (unused))
{
    return request_entry_transition (entry, REQUEST_ABANDON, NULL, NULL);
}

static PyObject *entry_shutdown (PyObject *entry, PyObject *Py_UNUSED (unused))
{
    return request_entry_transition (entry, REQUEST_CLOSE, NULL, NULL);
}

static PyObject *entry_retire_native (PyObject *entry, PyObject *id)
{
    /* The owner has already closed this record. */
    return request_entry_transition (entry, REQUEST_RECORD, id, NULL);
}

static PyMethodDef entry_release_def = {"_release_payload", entry_release_payload, METH_NOARGS, NULL};
static PyMethodDef entry_publish_def = {"publish", entry_publish, METH_O, NULL};
static PyMethodDef entry_publish_request_def = {"publish_request", entry_publish_request, METH_O, NULL};
static PyMethodDef request_publish_def = {"publish_request", request_entry_publish, METH_O, NULL};
static PyMethodDef entry_submit_failed_def = {"_submit_failed", entry_submit_failed, METH_O, NULL};
static PyMethodDef entry_fail_def = {"fail", entry_fail, METH_O, NULL};
static PyMethodDef entry_abandon_def = {"abandon", entry_abandon, METH_NOARGS, NULL};
static PyMethodDef entry_shutdown_def = {"shutdown", entry_shutdown, METH_NOARGS, NULL};
static PyMethodDef entry_retire_def = {"retire_native", entry_retire_native, METH_O, NULL};

static int close_message_values (PyObject *messages)
{
    if (!messages || !PyList_Check (messages))
        return 0;
    for (Py_ssize_t i = 0; i < PyList_GET_SIZE (messages); ++i) {
        PyObject *message = PyList_GET_ITEM (messages, i);
        /* A completion list can be partially initialized on an allocation failure. */
        if (!message)
            break;
        PyObject *result = PyObject_CallMethodNoArgs (message, hp_close);
        if (!result) {
            /* Preserve _close_messages' Exception boundary: process-control
             * BaseExceptions must still propagate. */
            if (!PyErr_ExceptionMatches (PyExc_Exception))
                return -1;
            PyErr_Clear ();
        }
        Py_XDECREF (result);
    }
    return 0;
}

static PyObject *finish_delivery (PyObject *entry, PyObject *value, PyObject *error)
{
    int detached = entry_truth (entry, hp__detached);
    if (detached < 0)
        return NULL;
    PyObject *future = PyObject_GetAttr (entry, hp_future);
    PyObject *admitted = PyObject_GetAttr (entry, hp_admitted);
    if (!future || !admitted) {
        Py_XDECREF (future);
        Py_XDECREF (admitted);
        return NULL;
    }
    PyObject *admission_args[] = {admitted, error};
    PyObject *admitted_done = PyObject_VectorcallMethod (hp_done, admission_args, 1, NULL);
    if (!admitted_done) {
        Py_DECREF (future);
        Py_DECREF (admitted);
        return NULL;
    }
    int admission_completed = PyObject_IsTrue (admitted_done);
    Py_DECREF (admitted_done);
    if (!detached && !admission_completed) {
        PyObject *admission_result = PyObject_VectorcallMethod (
          error == Py_None ? hp_set_result : hp_set_exception, admission_args, 2, NULL);
        if (!admission_result) {
            Py_DECREF (future);
            Py_DECREF (admitted);
            return NULL;
        }
        Py_DECREF (admission_result);
        if (error != Py_None && admitted != future) {
            PyObject *observed = PyObject_CallMethodNoArgs (admitted, hp_exception);
            if (!observed) {
                Py_DECREF (future);
                Py_DECREF (admitted);
                return NULL;
            }
            Py_DECREF (observed);
        }
    }
    Py_DECREF (admitted);
    PyObject *future_args[] = {future, error == Py_None ? value : error};
    PyObject *done = PyObject_VectorcallMethod (hp_done, future_args, 1, NULL);
    if (!done) {
        Py_DECREF (future);
        return NULL;
    }
    int completed = PyObject_IsTrue (done);
    Py_DECREF (done);
    PyObject *result;
    if (detached || completed) {
        result = close_message_values (value) == 0 ? Py_NewRef (Py_None) : NULL;
    } else {
        result = PyObject_VectorcallMethod (error == Py_None ? hp_set_result : hp_set_exception,
                                           future_args, 2, NULL);
    }
    Py_DECREF (future);
    return result;
}

static PyObject *entry_finish_delivery (PyObject *state, PyObject *Py_UNUSED (unused))
{
    return finish_delivery (PyTuple_GET_ITEM (state, 0), PyTuple_GET_ITEM (state, 1),
                            PyTuple_GET_ITEM (state, 2));
}

static PyMethodDef finish_delivery_def = {"_finish_delivery", entry_finish_delivery, METH_NOARGS, NULL};

static PyObject *entry_deliver_values (PyObject *entry, PyObject *value,
                                       PyObject *error, PyObject *detached)
{
    PyObject *future = PyObject_GetAttr (entry, hp_future);
    if (!future)
        return NULL;
    int no_future = future == Py_None;
    Py_DECREF (future);
    if (no_future)
        Py_RETURN_NONE;
    if (PyObject_IsTrue (detached)) {
        if (close_message_values (value) < 0)
            return NULL;
        Py_RETURN_NONE;
    }
    PyObject *loop = PyObject_GetAttr (entry, hp_loop);
    if (!loop)
        return NULL;
    PyObject *thread_id = PyObject_GetAttr (loop, hp__thread_id);
    if (!thread_id && PyErr_ExceptionMatches (PyExc_AttributeError)) {
        PyErr_Clear ();
        thread_id = Py_NewRef (Py_None);
    }
    if (!thread_id) {
        Py_DECREF (loop);
        return NULL;
    }
    int same_thread = thread_id != Py_None
      && PyLong_AsUnsignedLong (thread_id) == PyThread_get_thread_ident ();
    Py_DECREF (thread_id);
    PyObject *result = NULL;
    if (same_thread)
        result = finish_delivery (entry, value, error);
    else {
        PyObject *state = PyTuple_Pack (3, entry, value, error);
        PyObject *finish = state ? PyCFunction_New (&finish_delivery_def, state) : NULL;
        Py_XDECREF (state);
        if (finish) {
            result = PyObject_CallMethodOneArg (loop, hp_call_soon_threadsafe, finish);
            Py_DECREF (finish);
            if (!result && PyErr_ExceptionMatches (PyExc_RuntimeError)) {
                PyErr_Clear ();
                result = close_message_values (value) == 0
                  ? Py_NewRef (Py_None) : NULL;
            }
        }
    }
    Py_DECREF (loop);
    if (!result)
        return NULL;
    Py_DECREF (result);
    Py_RETURN_NONE;
}

static PyObject *entry_deliver (PyObject *entry, PyObject *deliver)
{
    if (deliver == Py_None)
        Py_RETURN_NONE;
    return entry_deliver_values (entry, PyTuple_GET_ITEM (deliver, 0),
                                 PyTuple_GET_ITEM (deliver, 1), PyTuple_GET_ITEM (deliver, 2));
}

static PyMethodDef entry_deliver_def = {"_deliver", entry_deliver, METH_O, NULL};
static PyObject *entry_capture (PyObject *, PyObject *);
static PyObject *entry_capture_impl (PyObject *, zlink_completion_t *, PyObject *,
                                      PyObject *, PyObject *, PyObject *, PyObject *);
static PyObject *py_completion_messages (PyObject *, PyObject *);
static PyObject *completion_messages_record (zlink_completion_t *, PyTypeObject *, PyObject *, int);
static PyMethodDef entry_capture_def = {"capture", entry_capture, METH_O, NULL};

static int install_static_method (PyObject *type, PyMethodDef *method)
{
    PyObject *function = PyCFunction_New (method, NULL);
    PyObject *descriptor = function ? PyStaticMethod_New (function) : NULL;
    Py_XDECREF (function);
    if (!descriptor)
        return -1;
    int rc = PyObject_SetAttrString (type, method->ml_name, descriptor);
    Py_DECREF (descriptor);
    return rc;
}

static int install_entry_method (PyObject *type, PyMethodDef *method)
{
    PyObject *descriptor = PyDescr_NewMethod ((PyTypeObject *) type, method);
    if (!descriptor)
        return -1;
    int rc = PyObject_SetAttrString (type, method->ml_name, descriptor);
    Py_DECREF (descriptor);
    return rc;
}

static PyObject *py_install_entry_methods (PyObject *self, PyObject *args)
{
    PyObject *base, *send, *request;
    (void) self;
    if (!PyArg_ParseTuple (args, "O!O!O!", &PyType_Type, &base,
                          &PyType_Type, &send, &PyType_Type, &request))
        return NULL;
    if (install_entry_method (base, &entry_init_def) < 0
        || install_entry_method (base, &entry_publish_def) < 0
        || install_entry_method (base, &entry_publish_request_def) < 0
        || install_entry_method (base, &entry_submit_failed_def) < 0
        || install_entry_method (base, &entry_fail_def) < 0
        || install_entry_method (base, &entry_abandon_def) < 0
        || install_entry_method (base, &entry_shutdown_def) < 0
        || install_entry_method (base, &entry_retire_def) < 0
        || install_entry_method (base, &entry_deliver_def) < 0
        || install_entry_method (base, &entry_capture_def) < 0
        || install_entry_method (send, &send_init_def) < 0
        || install_entry_method (request, &request_init_def) < 0
        || install_entry_method (request, &entry_release_def) < 0
        || install_entry_method (request, &request_publish_def) < 0
        || install_entry_method (request, &entry_fail_def) < 0
        || install_entry_method (request, &entry_shutdown_def) < 0
        || install_entry_method (send, &send_succeed_def) < 0)
        return NULL;
    for (PyGetSetDef *property = entry_properties; property->name; ++property) {
        PyObject *descriptor = PyDescr_NewGetSet ((PyTypeObject *) base, property);
        if (!descriptor)
            return NULL;
        int rc = PyObject_SetAttrString (base, property->name, descriptor);
        Py_DECREF (descriptor);
        if (rc < 0)
            return NULL;
    }
    Py_RETURN_NONE;
}

static void raise_recv_error (int rc, int err)
{
    PyObject *module = PyImport_ImportModule ("zlink.contracts.errors.errors");
    PyObject *error = module ? hot_call (module, hp_RecvError, "ii", rc, err) : NULL;
    Py_XDECREF (module);
    if (error) {
        PyErr_SetObject ((PyObject *) Py_TYPE (error), error);
        Py_DECREF (error);
    }
}

static PyObject *build_stream_packet (PyObject *routing, zlink_msg_t parts[2],
                                      PyTypeObject *message_type, PyObject *storage_type)
{
    PyObject *packet = PyTuple_New (3);
    if (!packet)
        return NULL;
    PyTuple_SET_ITEM (packet, 0, Py_NewRef (routing));

    Py_buffer storage[2] = {0};
    size_t adopted = 0;
    for (; adopted < 2; ++adopted) {
        PyObject *message = message_type->tp_alloc (message_type, 0);
        if (!message)
            break;
        PyTuple_SET_ITEM (packet, adopted + 1, message);
        PyObject *cell = PyObject_CallNoArgs (storage_type);
        if (!cell)
            break;
        const int exported = PyObject_GetBuffer (cell, &storage[adopted], PyBUF_WRITABLE);
        Py_DECREF (cell);
        if (exported < 0)
            break;
        if (storage[adopted].len != sizeof (zlink_msg_t)) {
            PyErr_SetString (PyExc_ValueError, "invalid native message storage");
            break;
        }
        setattrofunc set = interned_setter (message);
        if (set (message, hp__msg, storage[adopted].obj) < 0
            || set (message, hp__keepalive, Py_None) < 0
            || set (message, hp__valid, Py_True) < 0)
            break;
        if (zlink_msg_adopt ((zlink_msg_t *) storage[adopted].buf, &parts[adopted])
            != ZLINK_CONFIG_OK) {
            raise_recv_error (ZLINK_RECV_INTERNAL_ERROR, zlink_errno ());
            break;
        }
    }
    if (adopted != 2) {
        for (size_t i = 0; i < adopted; ++i)
            zlink_msg_close ((zlink_msg_t *) storage[i].buf);
        Py_CLEAR (packet);
    }
    for (size_t i = 0; i < 2; ++i)
        PyBuffer_Release (&storage[i]);
    return packet;
}

static PyObject *populate_received (PyObject *out, PyObject *owner, PyObject *rid,
                                    PyObject *token_value, PyObject *generation,
                                    PyTypeObject *message_type, PyTypeObject *native_message_type,
                                    PyObject *routing_type, PyObject *socket,
                                    PyObject *token_factory, int mode,
                                    PyObject **routing_factory, zlink_msg_t *packet_parts,
                                    PyObject *packet_storage_type)
{
    PyObject *routing;
    if (rid == Py_None) {
        routing = Py_NewRef (Py_None);
    } else if (routing_factory) {
        /* Reuse the trusted constructor across the records of one batch. */
        if (!*routing_factory)
            *routing_factory = PyObject_GetAttr (routing_type, hp__from_trusted_bytes);
        routing = *routing_factory ? PyObject_CallOneArg (*routing_factory, rid) : NULL;
    } else {
        routing = PyObject_CallMethodOneArg (routing_type, hp__from_trusted_bytes, rid);
    }
    if (packet_parts) {
        PyObject *packet = routing
          ? build_stream_packet (routing, packet_parts, message_type, packet_storage_type)
          : NULL;
        Py_XDECREF (routing);
        return packet;
    }
    PyObject *parts = NULL, *token = Py_NewRef (Py_None);
    if (routing) {
        if (Py_TYPE (owner) == &native_parts_owner_type) {
            parts = build_native_received_parts ((native_parts_owner_t *) owner,
                                                 native_message_type);
        } else {
            parts = build_received_parts (owner, message_type);
        }
    }
    if (!routing || !parts)
        goto fail;
    if (mode == 1 && token_value != Py_None) {
        PyObject *token_owner = PyObject_GetAttr (socket, hp__reply_owner);
        Py_CLEAR (token);
        if (token_owner) {
            token = PyObject_CallFunctionObjArgs (token_factory, token_owner,
                                                  token_value, NULL);
            Py_DECREF (token_owner);
        }
        if (!token)
            goto fail;
    }
    PyObject *old_owner = PyObject_GetAttr (out, hp__owner);
    if (!old_owner)
        goto fail;
    PyObject *closed;
    if (Py_TYPE (old_owner) == &native_parts_owner_type) {
        native_parts_owner_close_all ((native_parts_owner_t *) old_owner);
        closed = Py_NewRef (Py_None);
    } else {
        closed = old_owner == Py_None ? Py_NewRef (Py_None)
          : PyObject_CallMethodNoArgs (old_owner, hp_close);
    }
    Py_DECREF (old_owner);
    if (!closed)
        goto fail;
    Py_DECREF (closed);
    setattrofunc set_attr = interned_setter (out);
    if (set_attr (out, hp__owner, owner) < 0
        || set_attr (out, hp_parts, parts) < 0
        || set_attr (out, hp_routing_id, routing) < 0)
        goto fail;
    /* Core reports the route generation only on a ROUTER receive (mode 1,
     * tuple index 5); every other receive resets it to 0 so a reused
     * Received never carries a stale generation across socket kinds. */
    if (set_attr (out, hp_route_generation, generation) < 0)
        goto fail;
    if (mode == 2) {
        PyObject *empty = PyUnicode_FromString ("");
        int set = empty ? set_attr (out, hp__topic, empty) : -1;
        Py_XDECREF (empty);
        if (set < 0 || set_attr (out, hp__topic_raw, token_value) < 0)
            goto fail;
    } else if (set_attr (out, hp_reply_token, token) < 0
               || set_attr (out, hp__router_socket, socket) < 0)
        goto fail;
    Py_DECREF (routing);
    Py_DECREF (token);
    Py_DECREF (parts);
    Py_RETURN_TRUE;
fail:;
    PyObject *error_type, *value, *tb;
    PyErr_Fetch (&error_type, &value, &tb);
    PyObject *released = PyObject_CallMethodNoArgs (owner, hp_close);
    Py_XDECREF (released);
    Py_XDECREF (routing);
    Py_XDECREF (token);
    Py_XDECREF (parts);
    PyErr_Restore (error_type, value, tb);
    return NULL;
}

static PyObject *receive_into_impl (unsigned long long handle, int flags,
                                    PyObject *out, PyTypeObject *message_type,
                                    PyTypeObject *native_message_type,
                                    PyObject *routing_type, PyObject *socket,
                                    PyObject *token_factory, int mode);

static PyObject *receive_into (PyObject *args, int mode)
{
    unsigned long long handle;
    int flags;
    PyObject *out, *routing_type;
    PyTypeObject *message_type, *native_message_type;
    PyObject *socket = Py_None, *token_factory = Py_None;
    if (!PyArg_ParseTuple (args, "KiOO!O!O|OO", &handle, &flags, &out,
                          &PyType_Type, &message_type,
                          &PyType_Type, &native_message_type, &routing_type,
                          &socket, &token_factory))
        return NULL;
    return receive_into_impl (handle, flags, out, message_type,
                              native_message_type, routing_type, socket,
                              token_factory, mode);
}

static PyObject *receive_into_impl (unsigned long long handle, int flags,
                                    PyObject *out, PyTypeObject *message_type,
                                    PyTypeObject *native_message_type,
                                    PyObject *routing_type, PyObject *socket,
                                    PyObject *token_factory, int mode)
{
    int rc, err;
    PyObject *received = NULL, *owner = NULL, *rid = NULL;
    if (mode == 0) {
        if (recv_owner (handle, flags, &rc, &err, &owner, &rid) < 0)
            return NULL;
        if ((flags & ZLINK_DONTWAIT) && is_recv_no_data_result (rc))
            Py_RETURN_FALSE;
    } else {
        received = mode == 1 ? router_recv_owner (handle, flags)
                             : subscribe_owner (handle, flags);
        if (!received || received == Py_False)
            return received;
        rc = (int) PyLong_AsLong (PyTuple_GET_ITEM (received, 0));
        err = (int) PyLong_AsLong (PyTuple_GET_ITEM (received, 1));
        if (rc == ZLINK_RECV_OK) {
            owner = Py_NewRef (PyTuple_GET_ITEM (received, 4));
            rid = Py_NewRef (PyTuple_GET_ITEM (received, 2));
        }
    }
    if (rc != ZLINK_RECV_OK) {
        Py_XDECREF (received);
        raise_recv_error (rc, err);
        return NULL;
    }
    PyObject *generation = mode == 1 ? Py_NewRef (PyTuple_GET_ITEM (received, 5))
                                     : PyLong_FromLong (0);
    PyObject *token = mode == 0 ? Py_None : PyTuple_GET_ITEM (received, 3);
    if (mode == 1 && PyLong_AsUnsignedLongLong (token) == 0)
        token = Py_None;
    PyObject *result = generation
      ? populate_received (out, owner, rid, token, generation, message_type,
                           native_message_type, routing_type, socket, token_factory, mode,
                           NULL, NULL, NULL)
      : NULL;
    Py_XDECREF (generation);
    Py_DECREF (rid);
    Py_DECREF (owner);
    Py_XDECREF (received);
    return result;
}

#define RECV_BATCH_PART_CAPACITY 8
/* Start small and double as records arrive. */
#define RECV_BATCH_INITIAL_RECORDS 4

typedef struct {
    received_metadata_t metadata;
    zlink_msg_t parts[RECV_BATCH_PART_CAPACITY];
    size_t count;
} recv_batch_record_t;

static PyObject *recv_batch_owner (recv_batch_record_t *record)
{
    received_parts_t received = {.count = (Py_ssize_t) record->count};
    if (record->count <= RECEIVED_INLINE_PARTS) {
        /* The owner's inline slots can take the record directly. */
        received.parts = record->parts;
    } else {
        if (ensure_received_capacity (&received, record->count) != 0)
            return PyErr_NoMemory ();
        memcpy (received.parts, record->parts, record->count * sizeof (zlink_msg_t));
        record->count = 0;
    }
    PyObject *owner = build_native_parts_owner (&received);
    if (owner)
        record->count = 0;
    else if (received.parts != record->parts)
        close_received_parts (&received);
    return owner;
}

static int receive_packet_record (void *handle, zlink_recv_flags_t flags,
                                  zlink_msg_t *parts, received_metadata_t *metadata,
                                  size_t *count, int *err)
{
    size_t initialized = 0;
    int rc = ZLINK_RECV_INTERNAL_ERROR;
    const zlink_routing_id_t *source = NULL;
    *count = 0;
    for (; initialized < 2; ++initialized) {
        if (zlink_msg_init (&parts[initialized]) != ZLINK_CONFIG_OK)
            goto fail;
    }
    rc = zlink_stream_recv_packet (handle, &source, &parts[0], &parts[1], flags);
    if (rc != ZLINK_RECV_OK)
        goto fail;
    /* Copy only the live bytes while Core's borrowed route is valid. */
    if (!source || !source->size) {
        *err = EPROTO;
        zlink_multipart_close (parts, initialized);
        return ZLINK_RECV_INTERNAL_ERROR;
    }
    metadata->routing.size = source->size;
    memcpy (metadata->routing.data, source->data, source->size);
    *count = initialized;
    *err = 0;
    return rc;
fail:
    *err = zlink_errno ();
    zlink_multipart_close (parts, initialized);
    return rc;
}

static PyObject *py_stream_recv_packet (PyObject *self, PyObject *args)
{
    (void) self;
    PyObject *handle, *storage_type, *routing_factory;
    PyTypeObject *message_type;
    unsigned int flags;
    if (!PyArg_ParseTuple (args, "OIO!OO", &handle, &flags,
                          &PyType_Type, &message_type, &storage_type, &routing_factory))
        return NULL;
    void *socket = handle == Py_None ? NULL : PyLong_AsVoidPtr (handle);
    if (PyErr_Occurred ())
        return NULL;

    zlink_msg_t parts[2];
    received_metadata_t metadata;
    size_t count;
    int rc, err;
    Py_BEGIN_ALLOW_THREADS
    rc = receive_packet_record (socket, (zlink_recv_flags_t) flags, parts, &metadata,
                                &count, &err);
    Py_END_ALLOW_THREADS

    if (rc == ZLINK_RECV_NO_DATA)
        Py_RETURN_NONE;
    if (rc != ZLINK_RECV_OK) {
        raise_recv_error (rc, err);
        return NULL;
    }
    PyObject *rid = received_routing_bytes (&metadata);
    PyObject *result = rid ? populate_received (
      NULL, NULL, rid, NULL, NULL, message_type, NULL, NULL, NULL, NULL, 0,
      &routing_factory, parts, storage_type) : NULL;
    Py_XDECREF (rid);
    zlink_multipart_close (parts, count);
    return result;
}

static PyObject *py_recv_batch (PyObject *self, PyObject *args)
{
    unsigned long long handle;
    Py_ssize_t limit;
    int router, packet;
    PyObject *out_type, *routing_type, *socket, *token_factory;
    PyTypeObject *message_type, *native_message_type;
    (void) self;
    if (!PyArg_ParseTuple (args, "KnppOO!O!OOO", &handle, &limit, &router, &packet, &out_type,
                          &PyType_Type, &message_type, &PyType_Type, &native_message_type,
                          &routing_type, &socket, &token_factory))
        return NULL;
    if (limit < 1) {
        PyErr_SetString (PyExc_ValueError, "max_records must be at least 1");
        return NULL;
    }
    Py_ssize_t capacity = limit < RECV_BATCH_INITIAL_RECORDS
      ? limit : RECV_BATCH_INITIAL_RECORDS;
    /* malloc-family storage is safe to free after leaving the GIL-free region. */
    recv_batch_record_t *records = calloc ((size_t) capacity, sizeof (*records));
    if (!records)
        return PyErr_NoMemory ();

    Py_ssize_t count = 0;
    int rc = ZLINK_RECV_OK, err = 0;
    Py_BEGIN_ALLOW_THREADS
    for (; count < limit; ++count) {
        if (count == capacity) {
            Py_ssize_t next = capacity > PY_SSIZE_T_MAX / 2 ? limit : capacity * 2;
            if (next > limit)
                next = limit;
            recv_batch_record_t *grown = realloc (
              records, (size_t) next * sizeof (*records));
            if (!grown) {
                rc = ZLINK_RECV_INTERNAL_ERROR;
                err = ENOMEM;
                break;
            }
            memset (grown + capacity, 0,
                    (size_t) (next - capacity) * sizeof (*records));
            records = grown;
            capacity = next;
        }
        recv_batch_record_t *record = &records[count];
        void *socket_handle = (void *) (uintptr_t) handle;
        rc = packet ? receive_packet_record (socket_handle, ZLINK_DONTWAIT, record->parts,
                                              &record->metadata, &record->count, &err)
          : receive_record (socket_handle, ZLINK_DONTWAIT, router,
                            record->parts, RECV_BATCH_PART_CAPACITY, &record->count,
                            &record->metadata, &err);
        if (rc != ZLINK_RECV_OK)
            break;
    }
    Py_END_ALLOW_THREADS

    PyObject *rows = PyList_New (count);
    PyObject *routing_factory = NULL;
    if (rows) {
        for (Py_ssize_t i = 0; i < count; ++i) {
            recv_batch_record_t *record = &records[i];
            PyObject *owner = recv_batch_owner (record);
            PyObject *rid = owner ? received_routing_bytes (&record->metadata) : NULL;
            PyObject *token = rid ? (record->metadata.token
                ? PyLong_FromUnsignedLongLong (record->metadata.token)
                : Py_NewRef (Py_None)) : NULL;
            PyObject *generation = token
              ? PyLong_FromUnsignedLongLong (record->metadata.generation) : NULL;
            PyObject *out = generation ? PyObject_CallNoArgs (out_type) : NULL;
            PyObject *filled = out ? populate_received (
                out, owner, rid, token, generation, message_type, native_message_type,
                routing_type, socket, token_factory, router, &routing_factory, NULL, NULL)
              : NULL;
            Py_XDECREF (generation);
            Py_XDECREF (token);
            Py_XDECREF (rid);
            Py_XDECREF (owner);
            if (!filled) {
                Py_XDECREF (out);
                Py_CLEAR (rows);
                break;
            }
            Py_DECREF (filled);
            PyList_SET_ITEM (rows, i, out);
        }
    }
    for (Py_ssize_t i = 0; i < count; ++i) {
        if (records[i].count)
            zlink_multipart_close (records[i].parts, records[i].count);
    }
    Py_XDECREF (routing_factory);
    free (records);
    return rows ? Py_BuildValue ("Nii", rows, rc, err) : NULL;
}

static PyObject *py_router_recv_into (PyObject *self, PyObject *args)
{
    (void) self;
    return receive_into (args, 1);
}

static PyObject *py_subscribe_into (PyObject *self, PyObject *args)
{
    (void) self;
    return receive_into (args, 2);
}

/* Reads the live native handle through the socket's handle holder, the same
 * value the `_handle` property returns, without a Python frame. */
static PyObject *socket_handle_object (PyObject *socket)
{
    PyObject *holder = PyObject_GetAttr (socket, hp__socket_handle);
    if (!holder)
        return NULL;
    PyObject *handle = PyObject_GetAttr (holder, hp_handle);
    Py_DECREF (holder);
    return handle;
}

/* Receive wrapper classes, registered once by the Python runtime so that the
 * socket-bound recv_into needs no per-call class arguments. */
static PyObject *bound_owned_type = NULL;
static PyObject *bound_native_type = NULL;
static PyObject *bound_routing_type = NULL;

static PyObject *py_bind_recv_types (PyObject *self, PyObject *args)
{
    (void) self;
    PyObject *owned, *native, *routing;
    if (!PyArg_ParseTuple (args, "O!O!O", &PyType_Type, &owned, &PyType_Type,
                           &native, &routing))
        return NULL;
    Py_XSETREF (bound_owned_type, Py_NewRef (owned));
    Py_XSETREF (bound_native_type, Py_NewRef (native));
    Py_XSETREF (bound_routing_type, Py_NewRef (routing));
    Py_RETURN_NONE;
}

/* `recv_into(self, received, *, flags=0)` as a native method of the socket
 * class, so a call skips the Python frame, int(flags), the argument tuple and
 * PyArg_ParseTuple. Behavior matches the Python wrapper it replaces. */
static PyObject *socket_recv_into (PyObject *self, PyObject *const *args,
                                   Py_ssize_t nargs, PyObject *kwnames)
{
    PyObject *flags_obj = NULL, *out = NULL;
    if (nargs > 1) {
        PyErr_Format (PyExc_TypeError,
                      "recv_into() takes at most one positional argument (%zd given)", nargs);
        return NULL;
    }
    if (nargs == 1)
        out = args[0];
    if (kwnames) {
        for (Py_ssize_t i = 0; i < PyTuple_GET_SIZE (kwnames); ++i) {
            PyObject *name = PyTuple_GET_ITEM (kwnames, i);
            if (name == hp_flags || PyUnicode_CompareWithASCIIString (name, "flags") == 0)
                flags_obj = args[nargs + i];
            else if (PyUnicode_CompareWithASCIIString (name, "received") == 0 && !out)
                out = args[nargs + i];
            else {
                PyErr_Format (PyExc_TypeError,
                              "recv_into() got an unexpected or duplicate keyword argument '%U'", name);
                return NULL;
            }
        }
    }
    if (!out) {
        PyErr_SetString (PyExc_TypeError, "recv_into() missing required argument: 'received'");
        return NULL;
    }
    if (out == Py_None) {
        PyErr_SetString (PyExc_TypeError, "received must be a Received");
        return NULL;
    }
    long flags = 0;
    if (flags_obj) {
        PyObject *as_int = PyLong_CheckExact (flags_obj) ? Py_NewRef (flags_obj)
                                                         : PyNumber_Long (flags_obj);
        if (!as_int)
            return NULL;
        flags = PyLong_AsLong (as_int);
        Py_DECREF (as_int);
        if (flags == -1 && PyErr_Occurred ())
            return NULL;
        if (flags < INT_MIN || flags > INT_MAX) {
            PyErr_SetString (PyExc_OverflowError, "flags out of range");
            return NULL;
        }
    }
    PyObject *handle_obj = socket_handle_object (self);
    if (!handle_obj)
        return NULL;
    unsigned long long handle = PyLong_AsUnsignedLongLongMask (handle_obj);
    Py_DECREF (handle_obj);
    if (handle == (unsigned long long) -1 && PyErr_Occurred ())
        return NULL;
    return receive_into_impl (handle, (int) flags, out,
                              (PyTypeObject *) bound_owned_type,
                              (PyTypeObject *) bound_native_type,
                              bound_routing_type, Py_None, Py_None, 0);
}

static PyMethodDef socket_recv_methods[] = {
  {"recv_into", (PyCFunction) (void (*)(void)) socket_recv_into,
   METH_FASTCALL | METH_KEYWORDS,
   "recv_into($self, /, received, *, flags=0)\n--\n\nReceive into a caller-provided Received."},
  {NULL, NULL, 0, NULL},
};

static PyTypeObject socket_recv_mixin_type = {
  PyVarObject_HEAD_INIT (NULL, 0)
  .tp_name = "zlink._native._zlink_native.SocketRecvMixin",
  .tp_basicsize = sizeof (PyObject),
  .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE,
  .tp_methods = socket_recv_methods,
};

/* `send(self)` as a native method of the PAIR/DEALER socket classes. */
static PyObject *socket_send (PyObject *self, PyObject *unused)
{
    (void) unused;
    PyObject *socket = self;
    return py_managed_send_op (NULL, &socket, 1);
}

static PyMethodDef socket_send_methods[] = {
  {"send", socket_send, METH_NOARGS, "send($self, /)\n--\n\nBegin a send."},
  {NULL, NULL, 0, NULL},
};

static PyTypeObject socket_send_mixin_type = {
  PyVarObject_HEAD_INIT (NULL, 0)
  .tp_name = "zlink._native._zlink_native.SocketSendMixin",
  .tp_basicsize = sizeof (PyObject),
  .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE,
  .tp_methods = socket_send_methods,
};

/* Registry helpers for the completion owner, installed over the Python
 * `_unregister` / `_release_native_wait` so the drain needs no Python
 * frame. Same decisions as the Python bodies (kept as the extension-free
 * fallback): drop the entry by context, its early WRITABLE record and its
 * token index only while that index still names this entry. */
static int dict_discard (PyObject *mapping, PyObject *key)
{
    if (PyDict_CheckExact (mapping)) {
        PyObject *args[] = {mapping, key, Py_None};
        PyObject *popped = PyObject_VectorcallMethod (hp_pop, args, 3, NULL);
        if (!popped)
            return -1;
        Py_DECREF (popped);
        return 0;
    }
    if (PyDict_Check (mapping)) {
        if (PyDict_DelItem (mapping, key) < 0) {
            if (!PyErr_ExceptionMatches (PyExc_KeyError))
                return -1;
            PyErr_Clear ();
        }
        return 0;
    }
    PyObject *popped = PyObject_CallMethod (mapping, "pop", "OO", key, Py_None);
    if (!popped)
        return -1;
    Py_DECREF (popped);
    return 0;
}

static PyObject *completion_lookup (PyObject *mapping, PyObject *key)
{
    if (PyDict_CheckExact (mapping)) {
#if PY_VERSION_HEX >= 0x030D0000
        PyObject *value;
        int found = PyDict_GetItemRef (mapping, key, &value);
        return found < 0 ? NULL : found ? value : Py_NewRef (Py_None);
#else
        PyObject *value = PyDict_GetItemWithError (mapping, key);
        if (value)
            return Py_NewRef (value);
        return PyErr_Occurred () ? NULL : Py_NewRef (Py_None);
#endif
    }
    return PyObject_CallMethodOneArg (mapping, hp_get, key);
}

static int release_token_index (PyObject *owner, PyObject *entry, PyObject *completion_id)
{
    PyObject *by_id = PyObject_GetAttr (owner, hp__entries_by_id);
    if (!by_id)
        return -1;
    PyObject *key = PyLong_CheckExact (completion_id)
      ? Py_NewRef (completion_id) : PyNumber_Long (completion_id);
    int rc = -1;
    if (key) {
        PyObject *current = completion_lookup (by_id, key);
        if (current) {
            rc = current == entry ? dict_discard (by_id, key) : 0;
            Py_DECREF (current);
        }
    }
    Py_XDECREF (key);
    Py_DECREF (by_id);
    return rc;
}

static PyObject *owner_release_native_wait (PyObject *owner, PyObject *args)
{
    PyObject *entry, *completion_id;
    if (!PyArg_ParseTuple (args, "OO", &entry, &completion_id))
        return NULL;
    if (release_token_index (owner, entry, completion_id) < 0)
        return NULL;
    Py_RETURN_NONE;
}

static PyObject *owner_unregister (PyObject *owner, PyObject *entry)
{
    PyObject *entries = PyObject_GetAttr (owner, hp__entries);
    PyObject *early = PyObject_GetAttr (owner, hp__early_writable);
    PyObject *context = PyObject_GetAttr (entry, hp_context);
    PyObject *completion_id = PyObject_GetAttr (entry, hp_completion_id);
    int rc = entries && early && context && completion_id ? 0 : -1;
    if (rc == 0)
        rc = dict_discard (entries, context);
    if (rc == 0)
        rc = dict_discard (early, context);
    if (rc == 0)
        rc = release_token_index (owner, entry, completion_id);
    Py_XDECREF (entries);
    Py_XDECREF (early);
    Py_XDECREF (context);
    Py_XDECREF (completion_id);
    if (rc < 0)
        return NULL;
    Py_RETURN_NONE;
}

static PyMethodDef owner_release_native_wait_def = {"_release_native_wait",
                                                    owner_release_native_wait, METH_VARARGS, NULL};
static PyMethodDef owner_unregister_def = {"_unregister", owner_unregister, METH_O, NULL};

/* The socket handle the `_handle` property returns, read without its frame. */
static PyObject *owner_socket_handle (PyObject *socket)
{
    PyObject *handle = socket_handle_object (socket);
    if (!handle && PyErr_ExceptionMatches (PyExc_AttributeError)) {
        PyErr_Clear ();
        handle = PyObject_GetAttr (socket, hp__handle);
    }
    return handle;
}

/* Calls entry.capture(completion). The native capture body is entered
 * directly, sharing the drain FFI module, unless the entry overrides it. */
static PyObject *completion_object_from_record (PyObject *module, zlink_completion_t *rec)
{
    PyObject *type = PyObject_GetAttr (module, hp_ZlinkCompletion);
    PyObject *completion = type ? PyObject_CallObject (type, NULL) : NULL;
    Py_XDECREF (type);
    if (!completion)
        return NULL;
    Py_buffer view;
    if (PyObject_GetBuffer (completion, &view, PyBUF_WRITABLE) < 0) {
        Py_DECREF (completion);
        return NULL;
    }
    if (view.len != sizeof (zlink_completion_t)) {
        PyBuffer_Release (&view);
        Py_DECREF (completion);
        PyErr_SetString (PyExc_ValueError, "invalid completion storage");
        return NULL;
    }
    memcpy (view.buf, rec, sizeof (zlink_completion_t));
    PyBuffer_Release (&view);
    return completion;
}

static PyObject *drain_capture (PyObject *entry, zlink_completion_t *rec, PyObject *completion,
                                PyObject *module, PyObject *native, PyObject *id, PyObject *context,
                                int *live)
{
    /* Decision owner: the entry class. A subclass that overrides capture decides;
     * otherwise entry_capture_impl runs the same body in C. */
    PyObject *method = PyObject_GetAttr (entry, hp_capture);
    if (!method)
        return NULL;
    PyObject *result;
    if (PyCFunction_Check (method) && PyCFunction_GET_FUNCTION (method) == (PyCFunction) entry_capture) {
        *live = 0;
        result = entry_capture_impl (entry, rec, completion, module, native, id, context);
    } else {
        PyObject *own = completion ? Py_NewRef (completion) : completion_object_from_record (module, rec);
        result = NULL;
        if (own) {
            *live = 0;
            result = PyObject_CallOneArg (method, own);
            Py_DECREF (own);
        }
    }
    Py_DECREF (method);
    return result;
}

/* Closes the record the drain holds: straight into libzlink when it was
 * received directly, through the ctypes callable otherwise (the seam tests
 * and fault injection patch). */
static PyObject *drain_close (int direct, PyObject *close, PyObject *pointer, zlink_completion_t *record)
{
    if (direct) {
        Py_BEGIN_ALLOW_THREADS
        zlink_completion_close (record);
        Py_END_ALLOW_THREADS
        Py_RETURN_NONE;
    }
    return PyObject_CallFunctionObjArgs (close, pointer, NULL);
}

/* The address a ctypes function object calls, 0 when it is not one. */
static uintptr_t ffi_function_address (PyObject *ctypes, PyObject *function)
{
    PyObject *cfunc_type = PyObject_GetAttrString (ctypes, "_CFuncPtr");
    PyObject *pointer_type = PyObject_GetAttrString (ctypes, "c_void_p");
    uintptr_t address = 0;
    if (cfunc_type && pointer_type && PyType_Check (cfunc_type)
        && PyObject_TypeCheck (function, (PyTypeObject *) cfunc_type)) {
        PyObject *cast = PyObject_CallMethod (ctypes, "cast", "OO", function, pointer_type);
        PyObject *value = cast ? PyObject_GetAttrString (cast, "value") : NULL;
        if (value && value != Py_None)
            address = (uintptr_t) PyLong_AsVoidPtr (value);
        Py_XDECREF (value);
        Py_XDECREF (cast);
    }
    Py_XDECREF (cfunc_type);
    Py_XDECREF (pointer_type);
    if (PyErr_Occurred ())
        PyErr_Clear ();
    return address;
}

/* Resolve the linked Core ABI once for each loaded FFI library. Keep the
 * original callables so replacement of either one still uses the FFI path. */
static PyObject *py_bind_completion_io (PyObject *self, PyObject *args)
{
    PyObject *ctypes, *receive, *close;
    (void) self;
    if (!PyArg_ParseTuple (args, "OOO", &ctypes, &receive, &close))
        return NULL;
    if (ffi_function_address (ctypes, receive) == (uintptr_t) &zlink_completion_recv
        && ffi_function_address (ctypes, close) == (uintptr_t) &zlink_completion_close)
        return PyTuple_Pack (2, receive, close);
    Py_RETURN_NONE;
}

static PyObject *owner_drain (PyObject *owner, PyObject *args, PyObject *kwargs)
{
    static char *keywords[] = {"caller", NULL};
    PyObject *caller = Py_None;
    if (!PyArg_ParseTupleAndKeywords (args, kwargs, "|O", keywords, &caller))
        return NULL;
    PyObject *module = PyImport_ImportModule ("zlink._runtime.messaging.routed_async");
    PyObject *native = module ? PyObject_CallMethodNoArgs (module, hp_lib) : NULL;
    PyObject *receive = native ? PyObject_GetAttr (native, hp_zlink_completion_recv) : NULL;
    PyObject *close = native ? PyObject_GetAttr (native, hp_zlink_completion_close) : NULL;
    PyObject *completion_type = NULL, *ctypes = NULL, *byref = NULL;
    PyObject *send_type = module ? PyObject_GetAttr (module, hp__SendEntry) : NULL;
    PyObject *request_type = module ? PyObject_GetAttr (module, hp__RequestEntry) : NULL;
    PyObject *retries = PyList_New (0);
    PyObject *flags = NULL;
    PyObject *completion = NULL, *pointer = NULL, *entry = NULL, *id = NULL, *context = NULL;
    PyObject *result = NULL;
    PyObject *public_key = NULL, *snapshot = NULL, *registration = NULL;
    int claimed = 0;
    int live = 0;
    Py_ssize_t processed = 0;
    zlink_completion_t record;
    int direct = 0, direct_errno = 0;
    if (!native || !receive || !close || !send_type || !request_type || !retries)
        goto done;
    PyObject *bound = PyObject_GetAttr (native, hp__direct_completion_io);
    if (bound) {
        direct = PyTuple_CheckExact (bound) && PyTuple_GET_SIZE (bound) == 2
          && PyTuple_GET_ITEM (bound, 0) == receive && PyTuple_GET_ITEM (bound, 1) == close;
        Py_DECREF (bound);
    } else if (PyErr_ExceptionMatches (PyExc_AttributeError)) {
        PyErr_Clear ();
    } else {
        goto done;
    }
    if (!direct) {
        completion_type = PyObject_GetAttr (module, hp_ZlinkCompletion);
        ctypes = PyObject_GetAttr (module, hp_ctypes);
        byref = ctypes ? PyObject_GetAttr (ctypes, hp_byref) : NULL;
        flags = PyLong_FromLong (ZLINK_DONTWAIT);
        if (!completion_type || !byref || !flags)
            goto done;
    }
    /* Check public ownership again after a transfer, without a Python
     * property call per record. The snapshot owns the atomic key. */
    snapshot = PyObject_GetAttr (owner, hp__public);
    public_key = snapshot ? PyObject_GetAttr (snapshot, hp__key) : NULL;
    if (!public_key || !PyObject_TypeCheck (public_key, &word_type))
        goto done;
    while (entry_truth (owner, hp__shutdown) == 0) {
        uint64_t current = phase_load (&((atomic_word_t *) public_key)->phase);
        if (current != (uintptr_t) registration) {
            /* Holding the tuple prevents its id from being reused. */
            Py_XSETREF (registration, PyObject_CallMethodNoArgs (snapshot, hp_read));
            if (!registration)
                goto done;
            PyObject *public_owner = PyTuple_GetItem (registration, 0);
            if (public_owner != Py_None && public_owner != caller)
                break;
        }
        long rc;
        PyObject *socket = PyObject_GetAttr (owner, hp__socket);
        PyObject *handle = socket ? owner_socket_handle (socket) : NULL;
        Py_XDECREF (socket);
        if (direct) {
            void *raw = NULL;
            if (!handle)
                goto done;
            if (handle != Py_None) {
                unsigned long long value = PyLong_AsUnsignedLongLongMask (handle);
                if (value == (unsigned long long) -1 && PyErr_Occurred ()) {
                    Py_DECREF (handle);
                    goto done;
                }
                raw = (void *) (uintptr_t) value;
            }
            Py_DECREF (handle);
            record = (zlink_completion_t) { .struct_size = sizeof (record) };
            /* ctypes releases the GIL around the foreign call; so does this. */
            Py_BEGIN_ALLOW_THREADS
            rc = (long) zlink_completion_recv (raw, &record, ZLINK_DONTWAIT);
            /* Read where Core set it: the ctypes zlink_errno swaps in its own saved errno first. */
            direct_errno = rc == ZLINK_RECV_OK || rc == ZLINK_RECV_NO_DATA ? 0 : zlink_errno ();
            Py_END_ALLOW_THREADS
        } else {
            completion = PyObject_CallObject (completion_type, NULL);
            if (!completion) {
                Py_XDECREF (handle);
                goto done;
            }
            Py_buffer view;
            if (PyObject_GetBuffer (completion, &view, PyBUF_WRITABLE) < 0) {
                Py_XDECREF (handle);
                goto done;
            }
            if (view.len != sizeof (zlink_completion_t)) {
                PyBuffer_Release (&view);
                Py_XDECREF (handle);
                PyErr_SetString (PyExc_ValueError, "invalid completion storage");
                goto done;
            }
            ((zlink_completion_t *) view.buf)->struct_size = sizeof (zlink_completion_t);
            pointer = PyObject_CallFunctionObjArgs (byref, completion, NULL);
            /* Use the binding's existing FFI callable: it releases the GIL during
             * native entry and keeps fault injection at the same transport seam. */
            PyObject *rc_obj = pointer && handle
              ? PyObject_CallFunctionObjArgs (receive, handle, pointer, flags, NULL) : NULL;
            Py_XDECREF (handle);
            if (!rc_obj) {
                PyBuffer_Release (&view);
                goto done;
            }
            rc = PyLong_AsLong (rc_obj);
            Py_DECREF (rc_obj);
            record = *(zlink_completion_t *) view.buf;
            PyBuffer_Release (&view);
        }
        if (rc == ZLINK_RECV_NO_DATA)
            break;
        if (rc != ZLINK_RECV_OK) {
            PyObject *err = direct ? PyLong_FromLong (direct_errno) : PyObject_CallMethodNoArgs (native, hp_zlink_errno);
            /* Decision owner: Python RecvError/RecvResult map the recv code; C only reports it. */
            PyObject *error = err ? hot_call (module, hp_RecvError, "lO", rc, err) : NULL;
            Py_XDECREF (err);
            if (error) {
                PyErr_SetObject ((PyObject *) Py_TYPE (error), error);
                Py_DECREF (error);
            }
            goto done;
        }
        live = 1;
        context = PyLong_FromVoidPtr (record.user_context);
        if (!context)
            goto done;
        PyObject *entries = PyObject_GetAttr (owner, hp__entries);
        entry = entries ? completion_lookup (entries, context) : NULL;
        Py_XDECREF (entries);
        if (!entry)
            goto done;
        claimed = entry != Py_None && claim_writer (entry, ENTRY_RECORD);
        if (claimed && !(id = PyLong_FromUnsignedLongLong (record.completion_id)))
            goto done;
        if (!claimed) {
            if (!completion && !(completion = completion_object_from_record (module, &record)))
                goto done;
            live = 0;
            /* Offer the record to the submitter before joining publication. */
            PyObject *processed = hot_call (owner, hp__process_completion, "OO", completion, retries);
            if (!processed)
                goto done;
            Py_DECREF (processed);
        } else if (entry_truth (entry, hp_settled) && entry_truth (entry, hp_waiting_native)) {
            live = 0;
            PyObject *closed = drain_close (direct, close, pointer, &record);
            if (!closed)
                goto done;
            Py_DECREF (closed);
            /* The entry transition decides if the token retires. */
            PyObject *retired = entry_retire_native (entry, id);
            if (!retired)
                goto done;
            int retire = PyObject_IsTrue (retired);
            Py_DECREF (retired);
            if (retire) {
                /* Decision owner: owner_release_native_wait (C, installed over the Python def);
                 * the Python def runs only without the extension. */
                PyObject *release_args[] = {owner, entry, id};
                PyObject *released =
                  PyObject_VectorcallMethod (hp__release_native_wait, release_args, 3, NULL);
                if (!released)
                    goto done;
                Py_DECREF (released);
                /* Decision owner: owner_unregister (C, installed over the Python def);
                 * the Python def runs only without the extension. */
                PyObject *unregistered = PyObject_CallMethodOneArg (owner, hp__unregister, entry);
                if (!unregistered)
                    goto done;
                Py_DECREF (unregistered);
            }
        } else {
            if (record.kind == ZLINK_COMPLETION_WRITABLE
                && (PyObject_TypeCheck (entry, (PyTypeObject *) send_type)
                    || PyObject_TypeCheck (entry, (PyTypeObject *) request_type))) {
                /* The record stays live (closed at done) until its copy exists. */
                if (!completion && !(completion = completion_object_from_record (module, &record)))
                    goto done;
                live = 0;
                /* Decision owner: owner._capture_writable (Python) decides whether a
                 * WRITABLE record needs a retry; C only queues the entry. */
                PyObject *retry = hot_call (owner, hp__capture_writable, "OO", entry, completion);
                if (!retry)
                    goto done;
                int should_retry = PyObject_IsTrue (retry);
                Py_DECREF (retry);
                if (should_retry && PyList_Append (retries, entry) < 0)
                    goto done;
            } else {
                PyObject *entry_id = PyObject_GetAttr (entry, hp_completion_id);
                int matches = entry_id ? PyObject_RichCompareBool (id, entry_id, Py_EQ) : -1;
                Py_XDECREF (entry_id);
                /* Decision owner: owner_release_native_wait (C), as above. */
                PyObject *release_args[] = {owner, entry, id};
                PyObject *released =
                  matches == 1
                    ? PyObject_VectorcallMethod (hp__release_native_wait, release_args, 3, NULL)
                  : matches == 0 ? Py_NewRef (Py_None)
                                 : NULL;
                if (!released)
                    goto done;
                Py_DECREF (released);
                PyObject *captured = drain_capture (entry, &record, completion, module, native,
                                                   id, context, &live);
                if (!captured)
                    goto done;
                Py_DECREF (captured);
            }
            if (entry_truth (entry, hp_releasable)) {
                /* Decision owner: entry.releasable (Python property) says when; owner_unregister (C) acts. */
                PyObject *unregistered = PyObject_CallMethodOneArg (owner, hp__unregister, entry);
                if (!unregistered)
                    goto done;
                Py_DECREF (unregistered);
            }
        }
        if (claimed) {
            claimed = 0;
            if (release_writer (owner, entry, ENTRY_RECORD) < 0)
                goto done;
        }
        ++processed;
        Py_CLEAR (completion);
        Py_CLEAR (pointer);
        Py_CLEAR (entry);
        Py_CLEAR (id);
        Py_CLEAR (context);
    }
    if (PyErr_Occurred ())
        goto done;
    for (Py_ssize_t i = 0; i < PyList_GET_SIZE (retries); ++i) {
        /* Decision owner: owner._dispatch_retry (Python) re-submits; C only runs it after the drain. */
        PyObject *retried = hot_call (owner, hp__dispatch_retry, "(O)", PyList_GET_ITEM (retries, i));
        if (!retried)
            goto done;
        Py_DECREF (retried);
    }
    result = hot_call (module, hp__DrainResult, "n", processed);
done:
    Py_XDECREF (public_key);
    Py_XDECREF (registration);
    Py_XDECREF (snapshot);
    if (claimed && release_writer (owner, entry, ENTRY_RECORD) < 0)
        Py_CLEAR (result);
    if (live) {
        PyObject *type, *value, *tb;
        PyErr_Fetch (&type, &value, &tb);
        PyObject *closed = drain_close (direct, close, pointer, &record);
        Py_XDECREF (closed);
        PyErr_Restore (type, value, tb);
    }
    Py_XDECREF (module);
    Py_XDECREF (native);
    Py_XDECREF (completion_type);
    Py_XDECREF (ctypes);
    Py_XDECREF (receive);
    Py_XDECREF (close);
    Py_XDECREF (byref);
    Py_XDECREF (send_type);
    Py_XDECREF (request_type);
    Py_XDECREF (retries);
    Py_XDECREF (flags);
    Py_XDECREF (completion);
    Py_XDECREF (pointer);
    Py_XDECREF (entry);
    Py_XDECREF (id);
    Py_XDECREF (context);
    return result;
}

static PyMethodDef owner_drain_def = {"_drain", (PyCFunction) owner_drain, METH_VARARGS | METH_KEYWORDS, NULL};

static int owner_stopped (PyObject *owner, PyObject *entry)
{
    int shutdown = entry_truth (owner, hp__shutdown);
    return shutdown == 0 ? entry_truth (entry, hp_settled) : shutdown;
}

static PyObject *owner_attempt_send (PyObject *owner, PyObject *entry)
{
    int claimed = claim_attempt (entry);
    if (claimed <= 0)
        return claimed == 0 ? Py_NewRef (Py_None) : NULL;
    PyObject *parts = NULL, *submitted = NULL, *outcome = NULL, *result = NULL;
    PyObject *target = NULL;
    int abandoned = 0;

    int stopped = owner_stopped (owner, entry);
    if (stopped == 0) {
        abandoned = entry_truth (entry, hp_abandoned);
        if (abandoned == 0) {
            parts = PyObject_GetAttr (entry, hp_payload);
            target = parts ? PyObject_GetAttr (entry, hp_target) : NULL;
        }
    }
    if (stopped < 0 || abandoned < 0)
        goto done;
    if (stopped) {
        result = PyObject_CallMethodNoArgs (entry, hp__release_payload);
        goto done;
    }
    if (abandoned) {
        PyObject *released = hot_call (owner, hp__abandon, "(O)", entry);
        if (released)
            result = Py_NewRef (Py_None);
        Py_XDECREF (released);
        goto done;
    }
    if (!parts || !target)
        goto done;
    if (parts == Py_None) {
        result = Py_NewRef (Py_None);
        goto done;
    }
    submitted = hot_call (owner, hp__submit_parts, "OOiO", target, parts, ZLINK_DONTWAIT, entry);
    Py_CLEAR (parts);
    if (!submitted) {
        PyObject *type, *error, *tb;
        PyErr_Fetch (&type, &error, &tb);
        PyErr_NormalizeException (&type, &error, &tb);
        PyObject *failed = hot_call (entry, hp_fail, "(O)", error);
        Py_XDECREF (failed);
        if (!PyErr_Occurred ())
            result = hot_call (owner, hp__unregister, "(O)", entry);
        Py_XDECREF (type);
        Py_XDECREF (error);
        Py_XDECREF (tb);
        goto done;
    }
    int rc, err;
    unsigned long long completion_id;
    if (!PyArg_ParseTuple (submitted, "iiK", &rc, &err, &completion_id))
        goto done;

    if (rc != ZLINK_SUBMIT_OK) {
        outcome =
          hot_call (owner, hp__finish_rejected_submit, "OiiK", entry, rc, err, completion_id);
        if (!outcome) {
            PyObject *type, *error, *tb;
            PyErr_Fetch (&type, &error, &tb);
            PyObject *aborted = hot_call (owner, hp__abort_rejected_submit, "(O)", entry);
            Py_XDECREF (aborted);
            PyErr_Restore (type, error, tb);
            goto done;
        }
    } else if (completion_id) {
        PyObject *published = hot_call (owner, hp__publish_writable, "OK", entry, completion_id);
        if (!published)
            goto done;
        Py_DECREF (published);
        PyObject *module = PyImport_ImportModule ("zlink.contracts.errors.errors");
        PyObject *error = module ? hot_call (module, hp_SubmitError, "ii", ZLINK_SUBMIT_INTERNAL_ERROR, EPROTO) : NULL;
        Py_XDECREF (module);
        if (!error)
            goto done;
        PyObject *failed = hot_call (entry, hp_fail, "(O)", error);
        Py_DECREF (error);
        if (!failed)
            goto done;
        Py_DECREF (failed);
    } else {
        PyObject *succeeded = PyObject_CallMethodNoArgs (entry, hp_succeed_send);
        if (!succeeded)
            goto done;
        Py_DECREF (succeeded);
    }
    if (rc == ZLINK_SUBMIT_OK)
        outcome = PyLong_FromLong (rc);
    if (!outcome)
        goto done;
    int releasable = entry_truth (entry, hp_releasable);
    if (releasable < 0)
        goto done;
    if (releasable) {
        PyObject *unregistered = PyObject_CallMethodOneArg (owner, hp__unregister, entry);
        if (!unregistered)
            goto done;
        Py_DECREF (unregistered);
    }
    result = outcome;
    outcome = NULL;
done:
    if (release_writer (owner, entry, ENTRY_SUBMIT) < 0)
        Py_CLEAR (result);
    Py_XDECREF (target);
    Py_XDECREF (parts);
    Py_XDECREF (submitted);
    Py_XDECREF (outcome);
    return result;
}

static PyMethodDef owner_attempt_send_def = {"_attempt_send", owner_attempt_send, METH_O, NULL};

/* Registers the token of a waiting request; a token owned by another entry takes the Python path. */
static PyObject *track_native_wait (PyObject *owner, PyObject *entry)
{
    PyObject *by_id = PyObject_GetAttr (owner, hp__entries_by_id);
    PyObject *token = by_id ? PyObject_GetAttr (entry, hp_completion_id) : NULL;
    PyObject *result = NULL;
    if (token && PyDict_Check (by_id)) {
        /* completion_id is a uint64 (Core README zlink_completion_id_t): test for zero without a C integer. */
        int has_token = PyObject_IsTrue (token);
        if (has_token == 0) {
            result = Py_NewRef (Py_None);
        } else if (has_token > 0) {
            PyObject *args[] = {by_id, token, entry};
            PyObject *previous = PyObject_VectorcallMethod (hp_setdefault, args, 3, NULL);
            if (previous == entry)
                result = Py_NewRef (Py_None);
            else if (previous)
                result = PyObject_CallMethodOneArg (owner, hp__track_native_wait, entry);
            Py_XDECREF (previous);
        }
    } else if (token && !PyErr_Occurred ()) {
        result = PyObject_CallMethodOneArg (owner, hp__track_native_wait, entry);
    }
    Py_XDECREF (by_id);
    Py_XDECREF (token);
    return result;
}

/* Publishes the Core token of an admitted request and tracks its native wait. */
static PyObject *finish_request_submit (PyObject *owner, PyObject *entry,
                                       PyObject *completion_id)
{
    PyObject *published = PyObject_CallMethodOneArg (entry, hp_publish_request, completion_id);
    if (!published)
        return NULL;
    int accepted = PyObject_IsTrue (published);
    Py_DECREF (published);
    if (accepted <= 0) {
        if (accepted < 0)
            return NULL;
        Py_RETURN_NONE;
    }

    PyObject *followup = NULL;
    int shutdown = entry_truth (owner, hp__shutdown);
    PyObject *entries = shutdown == 0 ? PyObject_GetAttr (owner, hp__entries) : NULL;
    PyObject *context = entries ? PyObject_GetAttr (entry, hp_context) : NULL;
    PyObject *found = context ? completion_lookup (entries, context) : NULL;
    int ours = found == entry;
    Py_XDECREF (found);
    Py_XDECREF (context);
    Py_XDECREF (entries);
    int failed = shutdown < 0 || (shutdown == 0 && !found && PyErr_Occurred ());
    if (!failed && shutdown == 0 && ours) {
        int releasable = entry_truth (entry, hp_releasable);
        if (releasable < 0)
            failed = 1;
        else if (releasable)
            followup = PyObject_CallMethodOneArg (owner, hp__unregister, entry);
        else
            followup = track_native_wait (owner, entry);
        if (!followup)
            failed = 1;
    }
    Py_XDECREF (followup);
    if (failed)
        return NULL;
    Py_RETURN_NONE;
}

static PyObject *owner_finish_request_submit (PyObject *owner, PyObject *args)
{
    PyObject *entry, *completion_id;
    if (!PyArg_ParseTuple (args, "OO", &entry, &completion_id))
        return NULL;
    return finish_request_submit (owner, entry, completion_id);
}

static PyMethodDef owner_finish_request_def = {"_finish_request_submit", owner_finish_request_submit, METH_VARARGS, NULL};

/* One REQUEST admission attempt; mirrors the Python `_attempt_request` step for step. */
static PyObject *owner_attempt_request (PyObject *owner, PyObject *entry)
{
    int claimed = claim_attempt (entry);
    if (claimed <= 0)
        return claimed == 0 ? Py_NewRef (Py_None) : NULL;
    PyObject *parts = NULL, *submitted = NULL, *outcome = NULL, *result = NULL;
    PyObject *target = NULL, *timeout = NULL;
    int abandoned = 0;

    int stopped = owner_stopped (owner, entry);
    if (stopped == 0) {
        abandoned = request_abandoned (entry);
        if (abandoned == 0) {
            parts = PyObject_GetAttr (entry, hp_payload);
            target = parts ? PyObject_GetAttr (entry, hp_target) : NULL;
            timeout = target ? PyObject_GetAttr (entry, hp_timeout_ms) : NULL;
        }
    }
    if (stopped < 0 || abandoned < 0)
        goto done;
    if (stopped) {
        result = Py_NewRef (Py_None);
        goto done;
    }
    if (abandoned) {
        PyObject *released = PyObject_CallMethodOneArg (owner, hp__abandon, entry);
        if (released)
            result = Py_NewRef (Py_None);
        Py_XDECREF (released);
        goto done;
    }
    if (!parts || !target || !timeout)
        goto done;
    if (parts == Py_None) {
        result = Py_NewRef (Py_None);
        goto done;
    }
    /* Decision owner: CompletionOwner._submit_parts (routed_async.py) selects
     * the binding's submit path and converts the routing target. */
    PyObject *flags = PyLong_FromLong (ZLINK_DONTWAIT);
    if (flags) {
        PyObject *submit_args[] = {owner, target, parts, flags, entry, timeout};
        submitted = PyObject_VectorcallMethod (hp__submit_parts, submit_args, 6, NULL);
        Py_DECREF (flags);
    }
    Py_CLEAR (parts);
    if (!submitted) {
        PyObject *type, *error, *tb;
        PyErr_Fetch (&type, &error, &tb);
        PyErr_NormalizeException (&type, &error, &tb);
        PyObject *failed = PyObject_CallMethodOneArg (entry, hp__submit_failed, error);
        Py_XDECREF (failed);
        if (!PyErr_Occurred ())
            result = PyObject_CallMethodOneArg (owner, hp__unregister, entry);
        Py_XDECREF (type);
        Py_XDECREF (error);
        Py_XDECREF (tb);
        goto done;
    }
    int rc, err;
    unsigned long long completion_id;
    if (!PyArg_ParseTuple (submitted, "iiK", &rc, &err, &completion_id))
        goto done;

    if (rc == ZLINK_SUBMIT_OK) {
        if (!completion_id) {
            PyObject *module = PyImport_ImportModule ("zlink.contracts.errors.errors");
            PyObject *error = module
              ? hot_call (module, hp_SubmitError, "ii", ZLINK_SUBMIT_INTERNAL_ERROR, EPROTO) : NULL;
            Py_XDECREF (module);
            if (!error)
                goto done;
            PyObject *failed = PyObject_CallMethodOneArg (entry, hp__submit_failed, error);
            if (!failed) {
                Py_DECREF (error);
                goto done;
            }
            Py_DECREF (failed);
            outcome = error;
        } else {
            PyObject *cid = PyLong_FromUnsignedLongLong (completion_id);
            PyObject *finished = cid ? finish_request_submit (owner, entry, cid) : NULL;
            Py_XDECREF (cid);
            if (!finished)
                goto done;
            Py_DECREF (finished);
            outcome = PyLong_FromLong (rc);
        }
    } else {
        /* Decision owner: CompletionOwner._finish_rejected_submit
         * (routed_async.py) projects rejection and decides whether to retry. */
        outcome =
          hot_call (owner, hp__finish_rejected_submit, "OiiK", entry, rc, err, completion_id);
        if (!outcome) {
            PyObject *type, *error, *tb;
            PyErr_Fetch (&type, &error, &tb);
            PyObject *aborted = PyObject_CallMethodOneArg (owner, hp__abort_rejected_submit, entry);
            Py_XDECREF (aborted);
            PyErr_Restore (type, error, tb);
            goto done;
        }
    }
    if (!outcome)
        goto done;
    int releasable = entry_truth (entry, hp_releasable);
    if (releasable < 0)
        goto done;
    if (releasable) {
        PyObject *unregistered = PyObject_CallMethodOneArg (owner, hp__unregister, entry);
        if (!unregistered)
            goto done;
        Py_DECREF (unregistered);
    }
    result = outcome;
    outcome = NULL;
done:
    if (release_writer (owner, entry, ENTRY_SUBMIT) < 0)
        Py_CLEAR (result);
    Py_XDECREF (target);
    Py_XDECREF (timeout);
    Py_XDECREF (parts);
    Py_XDECREF (submitted);
    Py_XDECREF (outcome);
    return result;
}

static PyMethodDef owner_attempt_request_def = {"_attempt_request", owner_attempt_request, METH_O, NULL};

static PyObject *materialize_payload (PyObject *payload)
{
    /* Live attribute reads (no static type cache); sys.modules avoids the import machinery. */
    static PyObject *module_name;
    if (!module_name && !(module_name = PyUnicode_InternFromString ("zlink._runtime.messaging.native_parts")))
        return NULL;
    PyObject *materializer = PyImport_GetModule (module_name);
    if (!materializer && !PyErr_Occurred ())
        materializer = PyImport_ImportModule ("zlink._runtime.messaging.native_parts");
    if (!materializer)
        return NULL;
    /* Buffer conversion can execute Python. Own the type and converter
     * references until every part has been materialized. */
    PyObject *message_type = PyObject_GetAttr (materializer, hp_Message);
    PyObject *received_type = message_type ? PyObject_GetAttr (materializer, hp_ReceivedMessage) : NULL;
    PyObject *as_view = received_type ? PyObject_GetAttr (materializer, hp__as_bytes_view) : NULL;
    Py_DECREF (materializer);
    staged_parts_t *record = NULL;
    if (!as_view)
        goto done;
    int sequence = PyList_Check (payload) || PyTuple_Check (payload);
    Py_ssize_t count = payload_part_count (payload, sequence);
    if (count < 0)
        goto done;
    record = PyObject_NewVar (staged_parts_t, &staged_parts_type, count);
    if (!record)
        goto done;
    for (Py_ssize_t i = 0; i < count; ++i) {
        PyObject *part = sequence ? PySequence_Fast_GET_ITEM (payload, i) : payload;
        if (materialize_part (part, NULL, message_type, received_type,
                              as_view, &record->parts[i], NULL) != 0) {
            Py_SET_SIZE (record, i);
            Py_CLEAR (record);
            break;
        }
    }
done:
    Py_XDECREF (as_view);
    Py_XDECREF (received_type);
    Py_XDECREF (message_type);
    return (PyObject *) record;
}

/* The entry class owns initialization and can still be replaced in the
 * runtime module. Its positional arguments differ between SEND and REQUEST. */
static PyObject *call_entry_constructor (PyObject *owner, PyObject *class_name,
                                         PyObject **args, size_t nargs)
{
    static PyObject *module_name;
    if (!module_name && !(module_name = PyUnicode_InternFromString ("zlink._runtime.messaging.routed_async")))
        return NULL;
    PyObject *module = PyImport_GetModule (module_name);
    if (!module && !PyErr_Occurred ())
        module = PyImport_ImportModule ("zlink._runtime.messaging.routed_async");
    if (!module)
        return NULL;
    PyObject *type = PyObject_GetAttr (module, class_name);
    Py_DECREF (module);
    if (!type)
        return NULL;
    PyObject *entry = PyObject_Vectorcall (type, args, nargs, NULL);
    Py_DECREF (type);
    return entry;
}

static PyObject *py_stage_send_parts (PyObject *self, PyObject *payload)
{
    (void) self;
    return materialize_payload (payload);
}

static void raise_shutdown_state (void)
{
#ifdef ESHUTDOWN
    raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, ESHUTDOWN);
#else
    raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, ECANCELED);
#endif
}

/* The caller will not receive the submission. Preserve the original error
 * while disposing of the staged payload and any undelivered reply. */
static void discard_failed_request (PyObject *owner, PyObject *entry)
{
    PyObject *type, *error, *tb;
    PyErr_Fetch (&type, &error, &tb);
    PyObject *detached = PyObject_CallMethodNoArgs (entry, hp_detach);
    if (!detached)
        PyErr_WriteUnraisable (entry);
    Py_XDECREF (detached);
    /* Decision owner: CompletionOwner._abandon (routed_async.py) releases
     * staging and keeps the registry entry while its Core token is live. */
    PyObject *abandoned = PyObject_CallMethodOneArg (owner, hp__abandon, entry);
    if (!abandoned)
        PyErr_WriteUnraisable (entry);
    Py_XDECREF (abandoned);
    PyErr_Restore (type, error, tb);
}

static PyObject *start_request_impl (PyObject *owner,
                                     PyObject *target,
                                     PyObject *payload,
                                     PyObject *timeout_ms,
                                     PyObject *loop,
                                     PyObject **entry_out)
{
    int shutdown = entry_truth (owner, hp__shutdown);
    PyObject *public_owner = shutdown == 0 ? PyObject_GetAttr (owner, hp__public_owner) : NULL;
    int no_public_owner = public_owner == Py_None;
    int failed_read = shutdown < 0 || (shutdown == 0 && !public_owner);
    Py_XDECREF (public_owner);
    if (failed_read)
        return NULL;
    if (shutdown > 0) {
        raise_shutdown_state ();
        return NULL;
    }
    if (no_public_owner) {
        raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, 0);
        return NULL;
    }
    PyObject *entry_args[] = {loop, timeout_ms, target, payload, NULL};
    PyObject *entry = call_entry_constructor (owner, hp__RequestEntry, entry_args, 4);
    if (!entry)
        return NULL;

    PyObject *entries = shutdown == 0 ? PyObject_GetAttr (owner, hp__entries) : NULL;
    PyObject *context = entries ? PyObject_GetAttr (entry, hp_context) : NULL;
    int registered = context ? PyObject_SetItem (entries, context, entry) : -1;
    Py_XDECREF (entries);
    Py_XDECREF (context);
    if (registered == 0 && (shutdown = entry_truth (owner, hp__shutdown)) != 0) {
        PyObject *removed = PyObject_CallMethodOneArg (owner, hp__unregister, entry);
        Py_XDECREF (removed);
    }
    if (shutdown != 0 || registered < 0) {
        PyObject *err_type, *err_value, *err_tb;
        PyErr_Fetch (&err_type, &err_value, &err_tb);
        PyObject *released = PyObject_CallMethodNoArgs (entry, hp__release_payload);
        if (!released)
            PyErr_WriteUnraisable (entry);
        Py_XDECREF (released);
        PyErr_Restore (err_type, err_value, err_tb);
        if (shutdown > 0 && !PyErr_Occurred ())
            raise_shutdown_state ();
        Py_DECREF (entry);
        return NULL;
    }
    PyObject *submitted = PyObject_CallMethodOneArg (owner, hp__attempt_request, entry);
    if (submitted)
        *entry_out = entry;
    else {
        discard_failed_request (owner, entry);
        Py_DECREF (entry);
    }
    return submitted;
}

static PyObject *py_start_request (PyObject *self, PyObject *args)
{
    PyObject *owner, *target, *payload, *timeout_ms, *loop;
    (void) self;
    if (!PyArg_ParseTuple (args, "OOOOO", &owner, &target, &payload, &timeout_ms, &loop))
        return NULL;
    /* Allocate the Python result before submission can hand a token to Core. */
    PyObject *result = PyTuple_New (2);
    PyObject *entry;
    PyObject *submitted =
      result ? start_request_impl (owner, target, payload, timeout_ms, loop, &entry) : NULL;
    if (!submitted) {
        Py_XDECREF (result);
        return NULL;
    }
    PyTuple_SET_ITEM (result, 0, submitted);
    PyTuple_SET_ITEM (result, 1, entry);
    return result;
}

/* Types the request lifetime needs, resolved on first use and never changed
 * afterwards (the classes are module singletons). */
static PyObject *req_submit_result_type, *req_submit_result_map, *req_submit_error_type;
static PyObject *req_message_type, *req_submission_type, *req_running_loop;

static int request_types_ready (void)
{
    if (req_running_loop)
        return 0;
    PyObject *codes = PyImport_ImportModule ("zlink.contracts.sockets.codes");
    PyObject *errors = PyImport_ImportModule ("zlink.contracts.errors.errors");
    PyObject *materializer = PyImport_ImportModule ("zlink._runtime.messaging.message_materializer");
    PyObject *operations = PyImport_ImportModule ("zlink.contracts.sockets.operations");
    PyObject *asyncio_c = PyImport_ImportModule ("_asyncio");
    PyObject *result_type = codes ? PyObject_GetAttrString (codes, "SubmitResult") : NULL;
    PyObject *result_map = result_type ? PyObject_GetAttr (result_type, hp__value2member_map_) : NULL;
    PyObject *error_type = errors ? PyObject_GetAttr (errors, hp_SubmitError) : NULL;
    PyObject *message_type = materializer ? PyObject_GetAttr (materializer, hp_Message) : NULL;
    PyObject *submission_type = operations ? PyObject_GetAttrString (operations, "RequestSubmission") : NULL;
    PyObject *running_loop = asyncio_c ? PyObject_GetAttrString (asyncio_c, "get_running_loop") : NULL;
    Py_XDECREF (codes);
    Py_XDECREF (errors);
    Py_XDECREF (materializer);
    Py_XDECREF (operations);
    Py_XDECREF (asyncio_c);
    if (!result_map || !error_type || !message_type || !submission_type || !running_loop) {
        Py_XDECREF (result_type);
        Py_XDECREF (result_map);
        Py_XDECREF (error_type);
        Py_XDECREF (message_type);
        Py_XDECREF (submission_type);
        Py_XDECREF (running_loop);
        return -1;
    }
    req_submit_result_type = result_type;
    req_submit_result_map = result_map;
    req_submit_error_type = error_type;
    req_message_type = message_type;
    req_submission_type = submission_type;
    req_running_loop = running_loop;
    return 0;
}

/* `_timeout_to_ms`: None/0 -> 0, else whole milliseconds, at least 1. */
static PyObject *py_timeout_to_ms (PyObject *self, PyObject *timeout)
{
    (void) self;
    /* `timeout in (None, 0)`: identity or equality against None and 0. */
    int is_zero = PyObject_RichCompareBool (Py_None, timeout, Py_EQ);
    if (is_zero < 0)
        return NULL;
    if (!is_zero) {
        PyObject *zero = PyLong_FromLong (0);
        if (!zero)
            return NULL;
        is_zero = PyObject_RichCompareBool (zero, timeout, Py_EQ);
        Py_DECREF (zero);
        if (is_zero < 0)
            return NULL;
    }
    if (is_zero)
        return PyLong_FromLong (0);
    PyObject *seconds = PyNumber_Float (timeout);
    if (!seconds)
        return NULL;
    double milliseconds = PyFloat_AS_DOUBLE (seconds) * 1000;
    Py_DECREF (seconds);
    if (!(0 <= milliseconds && milliseconds <= 4294967295.0)) {
        PyObject *limit = PyFloat_FromDouble (4294967295.0 / 1000);
        if (limit) {
            PyErr_Format (PyExc_ValueError, "timeout must be between 0 and %S seconds", limit);
            Py_DECREF (limit);
        }
        return NULL;
    }
    unsigned long whole = (unsigned long) milliseconds;
    return PyLong_FromUnsignedLong (whole < 1 ? 1 : whole);
}

/* Close caller Messages after admission or managed retention. */
static int consume_payload_messages (PyObject *payload)
{
    if (PyBytes_CheckExact (payload))
        return 0;
    int sequence = PyList_Check (payload) || PyTuple_Check (payload);
    if (payload_part_count (payload, sequence) < 0)
        return -1;
    PyObject *single = sequence ? NULL : PyTuple_Pack (1, payload);
    PyObject *iter = sequence ? PyObject_GetIter (payload) : single ? PyObject_GetIter (single) : NULL;
    Py_XDECREF (single);
    if (!iter)
        return -1;
    PyObject *error_type = NULL, *error = NULL, *traceback = NULL;
    PyObject *part;
    while ((part = PyIter_Next (iter))) {
        int is_message = PyBytes_CheckExact (part) ? 0 : PyObject_IsInstance (part, req_message_type);
        if (is_message > 0) {
            PyObject *closed = PyObject_CallMethodNoArgs (part, hp_close);
            Py_XDECREF (closed);
        }
        Py_DECREF (part);
        if (PyErr_Occurred ()) {
            if (!error_type)
                PyErr_Fetch (&error_type, &error, &traceback);
            else
                PyErr_Clear ();
        }
    }
    Py_DECREF (iter);
    if (error_type)
        PyErr_Restore (error_type, error, traceback);
    return PyErr_Occurred () ? -1 : 0;
}

static int consume_submitted_impl (PyObject *payload, PyObject *result, int retry_retained)
{
    PyObject *ok = PyLong_FromLong (ZLINK_SUBMIT_OK);
    if (!ok)
        return -1;
    int consume = PyObject_RichCompareBool (result, ok, Py_EQ);
    Py_DECREF (ok);
    if (consume < 0)
        return -1;
    return consume || retry_retained ? consume_payload_messages (payload) : 0;
}

typedef struct {
    zlink_routing_id_t rid;
    zlink_msg_t *parts;
    zlink_msg_t inline_parts[2];
    Py_ssize_t count;
} send_batch_record_t;

static PyObject *py_send_batch (PyObject *self, PyObject *args)
{
    unsigned long long handle;
    PyObject *inputs, *received_type, *as_view;
    (void) self;
    if (!PyArg_ParseTuple (args, "KO!OO", &handle, &PyTuple_Type, &inputs,
                          &received_type, &as_view))
        return NULL;
    if (request_types_ready () < 0)
        return NULL;
    Py_ssize_t length = PyTuple_GET_SIZE (inputs);
    if (length == 0)
        return Py_BuildValue ("nii", (Py_ssize_t) 0, ZLINK_SUBMIT_OK, 0);

    send_batch_record_t *records = PyMem_Calloc ((size_t) length, sizeof (*records));
    if (!records)
        return PyErr_NoMemory ();
    PyObject *result = NULL;
    Py_ssize_t prepared = 0;
    for (; prepared < length; ++prepared) {
        send_batch_record_t *record = &records[prepared];
        PyObject *input = PyTuple_GET_ITEM (inputs, prepared);
        if (!PyTuple_CheckExact (input) || PyTuple_GET_SIZE (input) != 2
            || !PyTuple_CheckExact (PyTuple_GET_ITEM (input, 1))) {
            PyErr_SetString (PyExc_TypeError, "expected (target, parts) tuples");
            goto done;
        }
        PyObject *target = PyTuple_GET_ITEM (input, 0);
        PyObject *payload = PyTuple_GET_ITEM (input, 1);
        Py_ssize_t count = payload_part_count (payload, 1);
        if (count < 0)
            goto done;
        if (target != Py_None && parse_submit_target (target, &record->rid) != 0)
            goto done;
        record->parts = count <= 2 ? record->inline_parts : PyMem_New (zlink_msg_t, count);
        if (!record->parts) {
            PyErr_NoMemory ();
            goto done;
        }
        if (prepare_payload_parts (payload, 1, count, req_message_type, received_type,
                                   as_view, record->parts, &record->count) != 0)
            goto done;
    }

    Py_ssize_t accepted = 0;
    int rc = ZLINK_SUBMIT_OK, err = 0;
    Py_BEGIN_ALLOW_THREADS
    for (; accepted < length; ++accepted) {
        send_batch_record_t *record = &records[accepted];
        const zlink_routing_id_t *target = record->rid.size ? &record->rid : NULL;
        rc = send_native_parts ((void *) (uintptr_t) handle, target, record->parts,
                                (size_t) record->count, ZLINK_DONTWAIT,
                                NULL, NULL);
        record->count = 0; /* Core consumed every slot regardless of result. */
        if (rc != ZLINK_SUBMIT_OK) {
            err = zlink_errno ();
            break;
        }
    }
    Py_END_ALLOW_THREADS

    PyObject *error_type = NULL, *error = NULL, *traceback = NULL;
    for (Py_ssize_t i = 0; i < accepted; ++i) {
        PyObject *payload = PyTuple_GET_ITEM (PyTuple_GET_ITEM (inputs, i), 1);
        if (consume_payload_messages (payload) < 0) {
            if (!error_type)
                PyErr_Fetch (&error_type, &error, &traceback);
            else
                PyErr_Clear ();
        }
    }
    if (error_type)
        PyErr_Restore (error_type, error, traceback);
    else
        result = Py_BuildValue ("nii", accepted, rc, err);
done:
    for (Py_ssize_t i = 0; i < length; ++i) {
        if (records[i].count)
            zlink_multipart_close (records[i].parts, (size_t) records[i].count);
        if (records[i].parts != records[i].inline_parts)
            PyMem_Free (records[i].parts);
    }
    PyMem_Free (records);
    return result;
}

static PyObject *py_consume_submitted_messages (PyObject *self, PyObject *args, PyObject *kwargs)
{
    static char *keywords[] = {"payload", "result", "retry_retained", NULL};
    PyObject *payload, *result;
    int retry_retained = 0;
    (void) self;
    if (!PyArg_ParseTupleAndKeywords (args, kwargs, "OO|$p", keywords, &payload, &result, &retry_retained))
        return NULL;
    if (request_types_ready () < 0 || consume_submitted_impl (payload, result, retry_retained) < 0)
        return NULL;
    Py_RETURN_NONE;
}

/* `CompletionOwner._finish_initial_submit`. */
static PyObject *finish_initial_submit_impl (PyObject *owner, PyObject *entry,
                                            PyObject *payload, PyObject *outcome)
{
    int failed = outcome == Py_None;
    if (!failed && !PyLong_Check (outcome)) {
        failed = PyObject_IsInstance (outcome, req_submit_error_type);
        if (failed < 0)
            return NULL;
    }
    if (failed) {
        PyObject *error = outcome == Py_None ? PyObject_GetAttr (entry, hp__error) : Py_NewRef (outcome);
        if (!error)
            return NULL;
        PyObject *detached = PyObject_CallMethodNoArgs (entry, hp_detach);
        if (!detached) {
            Py_DECREF (error);
            return NULL;
        }
        Py_DECREF (detached);
        if (error != Py_None)
            PyErr_SetObject ((PyObject *) Py_TYPE (error), error);
        else
            raise_submit_error (ZLINK_SUBMIT_INTERNAL_ERROR, EIO);
        Py_DECREF (error);
        return NULL;
    }
    int retry_retained = PyLong_AsLong (outcome) == ZLINK_SUBMIT_BACKPRESSURED;
    PyObject *result = NULL;
    if (!PyErr_Occurred () && consume_submitted_impl (payload, outcome, retry_retained) == 0) {
        PyObject *member = PyDict_GetItemWithError (req_submit_result_map, outcome);
        if (member)
            result = Py_NewRef (member);
        else if (!PyErr_Occurred ())
            /* Decision owner: SubmitResult handles values absent from its member map. */
            result = PyObject_CallOneArg (req_submit_result_type, outcome);
    }
    if (!result && owner)
        discard_failed_request (owner, entry);
    return result;
}

static PyObject *owner_finish_initial_submit (PyObject *unused, PyObject *args)
{
    PyObject *entry, *payload, *outcome;
    (void) unused;
    if (!PyArg_ParseTuple (args, "OOO", &entry, &payload, &outcome))
        return NULL;
    if (request_types_ready () < 0)
        return NULL;
    return finish_initial_submit_impl (NULL, entry, payload, outcome);
}

static PyMethodDef owner_finish_initial_submit_def = {"_finish_initial_submit", owner_finish_initial_submit, METH_VARARGS, NULL};

/* Objects the SEND start reads from routed_async. Resolved on first use and
 * never changed afterwards (module singletons; `_completion_contexts` is the
 * one context counter shared with every completion entry). */
static PyObject *send_routed_module, *send_routing_id_type, *send_admission_type;
static PyObject *send_contexts, *send_result_ok, *send_dontwait, *send_asyncio_module;

static int send_types_ready (void)
{
    if (send_dontwait)
        return 0;
    if (request_types_ready () < 0)
        return -1;
    PyObject *module = PyImport_ImportModule ("zlink._runtime.messaging.routed_async");
    PyObject *rid_type = module ? PyObject_GetAttrString (module, "RoutingId") : NULL;
    PyObject *admission_type = rid_type ? PyObject_GetAttrString (module, "_CompletedSendAdmission") : NULL;
    PyObject *contexts = admission_type ? PyObject_GetAttrString (module, "_completion_contexts") : NULL;
    PyObject *ok = contexts ? PyObject_GetAttrString (req_submit_result_type, "OK") : NULL;
    PyObject *asyncio_module = ok ? PyImport_ImportModule ("asyncio") : NULL;
    PyObject *dontwait = asyncio_module ? PyLong_FromLong (ZLINK_DONTWAIT) : NULL;
    if (!dontwait) {
        Py_XDECREF (asyncio_module);
        Py_XDECREF (module);
        Py_XDECREF (rid_type);
        Py_XDECREF (admission_type);
        Py_XDECREF (contexts);
        Py_XDECREF (ok);
        return -1;
    }
    send_routed_module = module;
    send_routing_id_type = rid_type;
    send_admission_type = admission_type;
    send_contexts = contexts;
    send_result_ok = ok;
    send_asyncio_module = asyncio_module;
    send_dontwait = dontwait;
    return 0;
}

/* Calls a routed_async module function by name: the Python helpers for the
 * paths this file does not finish (Message parts, other buffer types). */
static PyObject *call_routed_function (PyObject *name, PyObject *const *args, size_t nargs)
{
    PyObject *function = PyObject_GetAttr (send_routed_module, name);
    if (!function)
        return NULL;
    PyObject *result = PyObject_Vectorcall (function, args, nargs, NULL);
    Py_DECREF (function);
    return result;
}

/* bytes(part) for the part types `_snapshot_send_part` freezes without
 * Python: bytes as is, bytearray and memoryview copied. NULL without an
 * error for every other part (Message, other buffers), which keeps the
 * Python snapshot. */
static PyObject *snapshot_bytes_part (PyObject *part)
{
    if (PyBytes_CheckExact (part))
        return Py_NewRef (part);
    if (PyByteArray_CheckExact (part))
        return PyBytes_FromStringAndSize (PyByteArray_AS_STRING (part),
                                          PyByteArray_GET_SIZE (part));
    if (Py_IS_TYPE (part, &PyMemoryView_Type))
        /* bytes(_as_bytes_view(view)): the C-order bytes of the view. */
        return PyBytes_FromObject (part);
    return NULL;
}

/* `_initial_send_payload` for payloads made only of bytes, bytearray and
 * memoryview parts: one bytes object, or a new list for a list/tuple. NULL
 * without an error when any part needs the Python snapshot. */
static PyObject *snapshot_bytes_payload (PyObject *payload)
{
    if (!PyList_CheckExact (payload) && !PyTuple_CheckExact (payload))
        return snapshot_bytes_part (payload);
    Py_ssize_t count = PySequence_Fast_GET_SIZE (payload);
    for (Py_ssize_t i = 0; i < count; ++i) {
        PyObject *part = PySequence_Fast_GET_ITEM (payload, i);
        if (!PyBytes_CheckExact (part) && !PyByteArray_CheckExact (part)
            && !Py_IS_TYPE (part, &PyMemoryView_Type))
            return NULL;
    }
    if (count == 0) {
        PyErr_SetString (PyExc_ValueError, "payload must not be empty");
        return NULL;
    }
    PyObject *parts = PyList_New (count);
    for (Py_ssize_t i = 0; parts && i < count; ++i) {
        /* Each copy runs no Python code, so the payload cannot change here. */
        PyObject *snapshot = snapshot_bytes_part (PySequence_Fast_GET_ITEM (payload, i));
        if (!snapshot)
            Py_CLEAR (parts);
        else
            PyList_SET_ITEM (parts, i, snapshot);
    }
    return parts;
}

/* Reserve a unique context until first SEND publication. */
static PyObject *owner_begin_send (PyObject *owner, PyObject *unused)
{
    (void) unused;
    if (send_types_ready () < 0)
        return NULL;

    PyObject *context = NULL;
    int shutdown = entry_truth (owner, hp__shutdown);
    if (shutdown > 0)
        raise_shutdown_state ();
    else if (shutdown == 0) {
        context = PyIter_Next (send_contexts);
        PyObject *early = context ? PyObject_GetAttr (owner, hp__early_writable) : NULL;
        if (!early || PyObject_SetItem (early, context, Py_None) < 0)
            Py_CLEAR (context);
        Py_XDECREF (early);
        if (!context && !PyErr_Occurred ())
            PyErr_SetString (PyExc_RuntimeError, "completion context counter ended");
    }
    return context;
}

/* `CompletionOwner._submit_initial_send(target, parts, flags, context)`:
 * the first Core SEND. Returns (result, errno, completion_id). */
static PyObject *owner_submit_initial_send (PyObject *owner, PyObject *const *args, Py_ssize_t nargs)
{
    if (nargs != 4) {
        PyErr_Format (PyExc_TypeError, "_submit_initial_send expected 4 arguments, got %zd", nargs);
        return NULL;
    }
    if (send_types_ready () < 0)
        return NULL;
    PyObject *target = args[0], *parts = args[1];
    int flags = (int) PyLong_AsLong (args[2]);
    unsigned long long context = PyLong_AsUnsignedLongLong (args[3]);
    if (PyErr_Occurred ())
        return NULL;
    PyObject *rid = NULL;
    if (target != Py_None && !PyBytes_CheckExact (target)) {
        int is_rid = PyObject_IsInstance (target, send_routing_id_type);
        if (is_rid < 0)
            return NULL;
        if (is_rid && !(target = rid = PyObject_CallMethodNoArgs (target, hp_to_bytes)))
            return NULL;
    }
    /* `self._socket._handle or 0`. */
    PyObject *socket = PyObject_GetAttr (owner, hp__socket);
    PyObject *handle_obj = socket ? owner_socket_handle (socket) : NULL;
    Py_XDECREF (socket);
    unsigned long long handle = 0;
    int open = handle_obj ? PyObject_IsTrue (handle_obj) : -1;
    if (open > 0)
        handle = PyLong_AsUnsignedLongLongMask (handle_obj);
    Py_XDECREF (handle_obj);
    PyObject *result = NULL;
    if (open < 0 || PyErr_Occurred ())
        goto done;
    int sequence = PyList_Check (parts);
    Py_ssize_t count = payload_part_count (parts, sequence);
    int rc, err;
    uint64_t completion_id = 0;
    if (count < 0 || submit_payload_parts (handle, target, parts, sequence, count,
                                            req_message_type, NULL, NULL, flags, 0,
                                            (void *) (uintptr_t) context, &completion_id,
                                            &rc, &err) < 0)
        goto done;
    result = Py_BuildValue ("iiK", rc, err, (unsigned long long) completion_id);
done:
    Py_XDECREF (rid);
    return result;
}

/* The SubmitResult.OK admission for `loop`: the owner's per-loop completed
 * admission (`_finish_initial_send` OK branch, same TypeError fallbacks). */
static PyObject *completed_send_admission (PyObject *owner, PyObject *loop)
{
    PyObject *sends = PyObject_GetAttr (owner, hp__completed_sends);
    if (!sends)
        return NULL;
    PyObject *admission = PyObject_CallMethodOneArg (sends, hp_get, loop);
    if (!admission && PyErr_ExceptionMatches (PyExc_TypeError)) {
        PyErr_Clear ();
        admission = PyObject_CallOneArg (send_admission_type, loop);
    } else if (admission == Py_None) {
        Py_DECREF (admission);
        PyObject *fresh = PyObject_CallOneArg (send_admission_type, loop);
        PyObject *setdefault_args[] = {sends, loop, fresh};
        admission = fresh ? PyObject_VectorcallMethod (hp_setdefault, setdefault_args,
                                                       3 | PY_VECTORCALL_ARGUMENTS_OFFSET, NULL)
                          : NULL;
        if (!admission && fresh && PyErr_ExceptionMatches (PyExc_TypeError)) {
            PyErr_Clear ();
            admission = PyObject_CallOneArg (send_admission_type, loop);
        }
        Py_XDECREF (fresh);
    }
    Py_DECREF (sends);
    return admission;
}

/* True when `submitted` is (OK, errno, 0): the SEND completed at submission. */
static int submitted_ok_without_token (PyObject *submitted)
{
    if (!PyTuple_CheckExact (submitted) || PyTuple_GET_SIZE (submitted) != 3)
        return 0;
    PyObject *result = PyTuple_GET_ITEM (submitted, 0);
    PyObject *completion_id = PyTuple_GET_ITEM (submitted, 2);
    if (!PyLong_CheckExact (result) || !PyLong_CheckExact (completion_id))
        return 0;
    int overflow;
    long value = PyLong_AsLongAndOverflow (result, &overflow);
    if (overflow || value != ZLINK_SUBMIT_OK)
        return 0;
    value = PyLong_AsLongAndOverflow (completion_id, &overflow);
    return !overflow && value == 0;
}

/* `CompletionOwner.submit_send(target, payload)`: the Python body's steps in
 * its order — snapshot, `_begin_send`, `_submit_initial_send`, finish, retire
 * the early slot, consume Message snapshots. The steps run through method
 * lookup, so an owner seam replaces them here as in Python. A successful SEND
 * without Message parts is finished here; every other result goes to the
 * Python `_finish_initial_send`. */
static PyObject *owner_submit_send (PyObject *owner, PyObject *const *args, Py_ssize_t nargs)
{
    if (nargs != 2) {
        PyErr_Format (PyExc_TypeError, "submit_send expected 2 arguments, got %zd", nargs);
        return NULL;
    }
    if (send_types_ready () < 0)
        return NULL;
    PyObject *target = args[0], *payload = args[1];
    /* `asyncio.get_running_loop()`, read from the module on every call as the
     * Python body does. */
    PyObject *loop_args[] = {send_asyncio_module};
    PyObject *loop = PyObject_VectorcallMethod (hp_get_running_loop, loop_args,
                                                1 | PY_VECTORCALL_ARGUMENTS_OFFSET, NULL);
    if (!loop)
        return NULL;

    /* Snapshot: bytes-like parts here; Message and other parts in Python,
     * which records each Message snapshot in `snapshots`. */
    PyObject *snapshots = NULL, *context = NULL, *submitted = NULL, *result = NULL;
    PyObject *parts = snapshot_bytes_payload (payload);
    if (!parts && !PyErr_Occurred ()) {
        snapshots = PyList_New (0);
        PyObject *snapshot_args[] = {payload, snapshots};
        parts = snapshots ? call_routed_function (hp__initial_send_payload, snapshot_args, 2) : NULL;
    }
    if (!parts)
        goto consume;

    PyObject *begin_args[] = {owner};
    context = PyObject_VectorcallMethod (hp__begin_send, begin_args,
                                         1 | PY_VECTORCALL_ARGUMENTS_OFFSET, NULL);
    if (!context)
        goto consume;
    PyObject *submit_args[] = {owner, target, parts, send_dontwait, context};
    submitted = PyObject_VectorcallMethod (hp__submit_initial_send, submit_args,
                                           5 | PY_VECTORCALL_ARGUMENTS_OFFSET, NULL);
    if (submitted && !snapshots && submitted_ok_without_token (submitted)) {
        PyObject *admission = completed_send_admission (owner, loop);
        result = admission ? PyTuple_Pack (2, send_result_ok, admission) : NULL;
        Py_XDECREF (admission);
    } else if (submitted) {
        if (!snapshots)
            snapshots = PyList_New (0);
        PyObject *finish_args[] = {owner, target, payload, parts, snapshots, loop, context, submitted};
        result = snapshots ? PyObject_VectorcallMethod (hp__finish_initial_send, finish_args,
                                                        8 | PY_VECTORCALL_ARGUMENTS_OFFSET, NULL)
                           : NULL;
    }

    /* Publish the staged token or retire this context. */
    {
        PyObject *type, *value, *tb;
        PyErr_Fetch (&type, &value, &tb);
        PyObject *early = PyObject_GetAttr (owner, hp__early_writable);
        if (!early || dict_discard (early, context) < 0)
            Py_CLEAR (result);
        Py_XDECREF (early);
        if (type) {
            PyErr_Clear ();
            PyErr_Restore (type, value, tb);
        }
    }
consume:
    /* finally: Message snapshots are closed on every outcome. */
    if (snapshots && PyList_GET_SIZE (snapshots) > 0) {
        PyObject *type, *value, *tb;
        PyErr_Fetch (&type, &value, &tb);
        PyObject *consume_args[] = {snapshots, send_result_ok};
        PyObject *consumed = call_routed_function (hp__consume_submitted_messages, consume_args, 2);
        if (consumed) {
            Py_DECREF (consumed);
            PyErr_Restore (type, value, tb);
        } else {
            /* As in a Python finally block, the cleanup error replaces the outcome. */
            Py_XDECREF (type);
            Py_XDECREF (value);
            Py_XDECREF (tb);
            Py_CLEAR (result);
        }
    }
    Py_XDECREF (snapshots);
    Py_XDECREF (parts);
    Py_XDECREF (context);
    Py_XDECREF (submitted);
    Py_DECREF (loop);
    return result;
}

static PyMethodDef owner_begin_send_def = {"_begin_send", owner_begin_send, METH_NOARGS, NULL};
static PyMethodDef owner_submit_initial_send_def = {"_submit_initial_send", (PyCFunction) (void (*)(void)) owner_submit_initial_send, METH_FASTCALL, NULL};
static PyMethodDef owner_submit_send_def = {"submit_send", (PyCFunction) (void (*)(void)) owner_submit_send, METH_FASTCALL, NULL};

/* `CompletionOwner.submit_request`: start, register, submit and project the
 * first result in one native call. Returns (result, admitted, reply). */
static PyObject *owner_submit_request (PyObject *owner, PyObject *args)
{
    PyObject *target, *payload, *timeout_ms;
    if (!PyArg_ParseTuple (args, "OOO", &target, &payload, &timeout_ms))
        return NULL;
    if (request_types_ready () < 0)
        return NULL;
    PyObject *loop = PyObject_CallNoArgs (req_running_loop);
    if (!loop)
        return NULL;
    PyObject *triple = PyTuple_New (3);
    PyObject *entry;
    PyObject *submitted =
      triple ? start_request_impl (owner, target, payload, timeout_ms, loop, &entry) : NULL;
    Py_DECREF (loop);
    if (!submitted) {
        Py_XDECREF (triple);
        return NULL;
    }
    PyObject *result = finish_initial_submit_impl (owner, entry, payload, submitted);
    PyObject *admitted = result ? PyObject_GetAttr (entry, hp_admitted) : NULL;
    PyObject *future = admitted ? PyObject_GetAttr (entry, hp_future) : NULL;
    if (future) {
        PyTuple_SET_ITEM (triple, 0, result);
        PyTuple_SET_ITEM (triple, 1, admitted);
        PyTuple_SET_ITEM (triple, 2, future);
    } else {
        if (result)
            discard_failed_request (owner, entry);
        Py_XDECREF (result);
        Py_XDECREF (admitted);
        Py_CLEAR (triple);
    }
    Py_DECREF (entry);
    Py_DECREF (submitted);
    return triple;
}

static PyMethodDef owner_submit_request_def = {"submit_request", owner_submit_request, METH_VARARGS, NULL};

/* `_RequestOp.submit`: same checks, same order, then the owner call and the
 * RequestSubmission projection. */
static PyObject *request_op_submit (PyObject *op, PyObject *Py_UNUSED (unused))
{
    int submitted = entry_truth (op, hp__submitted);
    if (submitted < 0)
        return NULL;
    if (submitted) {
        raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, 0);
        return NULL;
    }
    PyObject *parts = PyObject_GetAttr (op, hp__parts);
    int has_parts = parts ? PyObject_IsTrue (parts) : -1;
    if (has_parts <= 0) {
        Py_XDECREF (parts);
        if (has_parts == 0)
            raise_submit_error (ZLINK_SUBMIT_INVALID_ARGUMENT, 0);
        return NULL;
    }
    if (PyObject_SetAttr (op, hp__submitted, Py_True) < 0) {
        Py_DECREF (parts);
        return NULL;
    }
    PyObject *timeout = PyObject_GetAttr (op, hp__timeout);
    PyObject *milliseconds = timeout ? py_timeout_to_ms (NULL, timeout) : NULL;
    Py_XDECREF (timeout);
    PyObject *socket = milliseconds ? PyObject_GetAttr (op, hp__socket) : NULL;
    PyObject *owner = socket ? PyObject_GetAttr (socket, hp__completion_owner) : NULL;
    PyObject *target = owner ? PyObject_GetAttr (op, hp__target) : NULL;
    PyObject *args[] = {owner, target, parts, milliseconds};
    PyObject *outcome = target ? PyObject_VectorcallMethod (hp_submit_request, args, 4, NULL) : NULL;
    Py_XDECREF (target);
    Py_XDECREF (owner);
    Py_XDECREF (socket);
    Py_XDECREF (milliseconds);
    Py_DECREF (parts);
    if (!outcome)
        return NULL;
    PyObject *triple = PySequence_Tuple (outcome);
    Py_DECREF (outcome);
    if (!triple)
        return NULL;
    if (PyTuple_GET_SIZE (triple) != 3) {
        PyErr_Format (PyExc_ValueError, "request submit returned %zd values, expected 3",
                      PyTuple_GET_SIZE (triple));
        Py_DECREF (triple);
        return NULL;
    }
    PyObject *submission = req_submission_type || request_types_ready () == 0
      ? PyObject_Call (req_submission_type, triple, NULL) : NULL;
    Py_DECREF (triple);
    return submission;
}

static PyMethodDef request_op_submit_def = {"submit", request_op_submit, METH_NOARGS, "submit($self, /)\n--\n\nSubmit the request."};
static PyMethodDef owner_close_unsubmitted_def = {"_close_unsubmitted", owner_close_unsubmitted, METH_VARARGS, NULL};

static PyObject *py_install_request_op (PyObject *self, PyObject *type)
{
    (void) self;
    if (!PyType_Check (type)) {
        PyErr_SetString (PyExc_TypeError, "request op must be a type");
        return NULL;
    }
    if (install_entry_method (type, &request_op_submit_def) < 0)
        return NULL;
    Py_RETURN_NONE;
}

static PyObject *py_install_owner_methods (PyObject *self, PyObject *type)
{
    (void) self;
    if (!PyType_Check (type)) {
        PyErr_SetString (PyExc_TypeError, "completion owner must be a type");
        return NULL;
    }
    if (install_entry_method (type, &owner_drain_def) < 0
        || install_entry_method (type, &owner_attempt_send_def) < 0
        || install_entry_method (type, &owner_attempt_request_def) < 0
        || install_entry_method (type, &owner_finish_request_def) < 0
        || install_entry_method (type, &owner_unregister_def) < 0
        || install_entry_method (type, &owner_submit_request_def) < 0
        || install_entry_method (type, &owner_begin_send_def) < 0
        || install_entry_method (type, &owner_submit_initial_send_def) < 0
        || install_entry_method (type, &owner_submit_send_def) < 0
        || install_static_method (type, &owner_finish_initial_submit_def) < 0
        || install_static_method (type, &owner_close_unsubmitted_def) < 0
        || install_entry_method (type, &owner_release_native_wait_def) < 0)
        return NULL;
    Py_RETURN_NONE;
}

/* A record pulled directly by the owner can give up its parts before close. */
static PyObject *completion_messages_record (zlink_completion_t *completion,
                                             PyTypeObject *message_type,
                                             PyObject *storage_type,
                                             int adopt)
{
    if (completion->reply_part_count > PY_SSIZE_T_MAX)
        return PyErr_NoMemory ();
    Py_ssize_t count = (Py_ssize_t) completion->reply_part_count;
    PyObject *messages = PyList_New (count);
    if (!messages)
        return NULL;
    for (Py_ssize_t i = 0; i < count; ++i) {
        PyObject *message = message_type->tp_alloc (message_type, 0);
        PyObject *storage = PyObject_CallNoArgs (storage_type);
        if (!message || !storage) {
            Py_XDECREF (message);
            Py_XDECREF (storage);
            goto fail;
        }
        Py_buffer dst;
        if (PyObject_GetBuffer (storage, &dst, PyBUF_WRITABLE) < 0) {
            Py_DECREF (message);
            Py_DECREF (storage);
            goto fail;
        }
        int err = 0;
        int failed = 1;
        if (dst.len == sizeof (zlink_msg_t)) {
            zlink_msg_t *source = &completion->reply_parts[i];
            zlink_msg_t *destination = (zlink_msg_t *) dst.buf;
            failed = adopt ? zlink_msg_adopt (destination, source) != ZLINK_CONFIG_OK
                           : init_cloned_message (destination, source, &err) != 0;
        }
        if (failed) {
            PyBuffer_Release (&dst);
            Py_DECREF (message);
            Py_DECREF (storage);
            if (!PyErr_Occurred ())
                PyErr_SetString (PyExc_RuntimeError, "cannot materialize completion message");
            goto fail;
        }
        setattrofunc set = interned_setter (message);
        if (set (message, hp__msg, storage) < 0
            || set (message, hp__keepalive, Py_None) < 0
            || set (message, hp__valid, Py_True) < 0) {
            zlink_msg_close ((zlink_msg_t *) dst.buf);
            PyBuffer_Release (&dst);
            Py_DECREF (message);
            Py_DECREF (storage);
            goto fail;
        }
        PyBuffer_Release (&dst);
        PyList_SET_ITEM (messages, i, message);
        Py_DECREF (storage);
    }
    return messages;
fail:;
    PyObject *type, *value, *tb;
    PyErr_Fetch (&type, &value, &tb);
    int cleanup = close_message_values (messages);
    Py_DECREF (messages);
    if (cleanup == 0)
        PyErr_Restore (type, value, tb);
    else {
        Py_XDECREF (type);
        Py_XDECREF (value);
        Py_XDECREF (tb);
    }
    return NULL;
}

static PyObject *py_completion_messages (PyObject *self, PyObject *args)
{
    Py_buffer view;
    PyTypeObject *message_type;
    PyObject *storage_type;
    (void) self;
    if (!PyArg_ParseTuple (args, "y*O!O", &view, &PyType_Type, &message_type, &storage_type))
        return NULL;
    if (view.len != sizeof (zlink_completion_t)) {
        PyBuffer_Release (&view);
        PyErr_SetString (PyExc_ValueError, "invalid completion storage");
        return NULL;
    }
    PyObject *messages =
      completion_messages_record ((zlink_completion_t *) view.buf, message_type, storage_type, 0);
    PyBuffer_Release (&view);
    return messages;
}

static PyObject *py_message_data (PyObject *self, PyObject *message)
{
    (void) self;
    PyObject *storage = PyObject_GetAttr (message, hp__msg);
    if (!storage)
        return NULL;
    Py_buffer native;
    int acquired = PyObject_GetBuffer (storage, &native, PyBUF_SIMPLE);
    Py_DECREF (storage);
    if (acquired < 0)
        return NULL;
    if (native.len != sizeof (zlink_msg_t)) {
        PyBuffer_Release (&native);
        PyErr_SetString (PyExc_ValueError, "invalid native message storage");
        return NULL;
    }
    void *data = zlink_msg_data ((zlink_msg_t *) native.buf);
    size_t size = zlink_msg_size ((zlink_msg_t *) native.buf);
    PyBuffer_Release (&native);
    if (!data || !size) {
        PyObject *empty = PyBytes_FromStringAndSize ("", 0);
        if (!empty)
            return NULL;
        PyObject *view = PyMemoryView_FromObject (empty);
        Py_DECREF (empty);
        return view;
    }
    if (size > PY_SSIZE_T_MAX) {
        PyErr_SetString (PyExc_OverflowError, "message data is too large for a memoryview");
        return NULL;
    }
    PyObject *cached = PyObject_GetAttr (message, hp__data_view_cache);
    if (!cached && PyErr_ExceptionMatches (PyExc_AttributeError))
        PyErr_Clear ();
    if (PyErr_Occurred ())
        return NULL;
    if (cached && cached != Py_None
        && PyLong_AsVoidPtr (PyTuple_GET_ITEM (cached, 0)) == data
        && PyLong_AsSize_t (PyTuple_GET_ITEM (cached, 1)) == size) {
        PyObject *view = Py_NewRef (PyTuple_GET_ITEM (cached, 2));
        Py_DECREF (cached);
        return view;
    }
    Py_XDECREF (cached);
    PyObject *length = PyLong_FromSize_t (size);
    PyObject *address = PyLong_FromVoidPtr (data);
    /* The Message owns this payload. Like the ctypes view, this writable
     * byte view is valid only while the Message still holds the payload. */
    PyObject *view = length && address
      ? PyMemoryView_FromMemory (data, (Py_ssize_t) size, PyBUF_WRITE) : NULL;
    PyObject *cache = view && address && length ? PyTuple_Pack (3, address, length, view) : NULL;
    Py_XDECREF (address);
    Py_XDECREF (length);
    if (!cache || PyObject_SetAttr (message, hp__data_view_cache, cache) < 0)
        Py_CLEAR (view);
    Py_XDECREF (cache);
    return view;
}

/* Closes the zlink_msg_t held in a writable buffer of exactly that size. */
static int close_msg_storage (PyObject *storage, int *rc, int *err)
{
    Py_buffer native;
    if (PyObject_GetBuffer (storage, &native, PyBUF_WRITABLE) < 0)
        return -1;
    if (native.len != sizeof (zlink_msg_t)) {
        PyBuffer_Release (&native);
        PyErr_SetString (PyExc_ValueError, "invalid native message storage");
        return -1;
    }
    *rc = zlink_msg_close ((zlink_msg_t *) native.buf);
    *err = *rc == 0 ? 0 : zlink_errno ();
    PyBuffer_Release (&native);
    return 0;
}

static PyObject *py_msg_close (PyObject *self, PyObject *storage)
{
    int rc, err;
    (void) self;
    if (close_msg_storage (storage, &rc, &err) < 0)
        return NULL;
    return result_tuple (rc, err);
}

/* Message.close with the native extension: the same steps as the Python body
 * in message_materializer.py (which ctypes-only installs keep), without a
 * Python frame per close. A failed close raises through that module's
 * _raise_result_error(CloseError, CloseResult, ...) and leaves the message
 * valid, as the Python body does. */
static PyObject *message_close (PyObject *message, PyObject *Py_UNUSED (unused))
{
    int valid = entry_truth (message, hp__valid);
    if (valid <= 0)
        return valid < 0 ? NULL : Py_NewRef (Py_None);
    PyObject *storage = PyObject_GetAttr (message, hp__msg);
    if (!storage)
        return NULL;
    int rc = 0, err = 0;
    int failed = close_msg_storage (storage, &rc, &err);
    Py_DECREF (storage);
    if (failed < 0)
        return NULL;
    if (rc != 0) {
        PyObject *module = PyImport_ImportModule ("zlink._runtime.messaging.message_materializer");
        if (!module)
            return NULL;
        PyObject *error_type = PyObject_GetAttrString (module, "CloseError");
        PyObject *result_type = error_type ? PyObject_GetAttrString (module, "CloseResult") : NULL;
        PyObject *raised = result_type
          ? PyObject_CallMethod (module, "_raise_result_error", "OOii", error_type, result_type, rc, err)
          : NULL;
        Py_XDECREF (raised);
        Py_XDECREF (result_type);
        Py_XDECREF (error_type);
        Py_DECREF (module);
        if (!PyErr_Occurred ())
            PyErr_SetString (PyExc_RuntimeError, "native message close failed");
        return NULL;
    }
    if (PyObject_SetAttr (message, hp__valid, Py_False) < 0
        || PyObject_SetAttr (message, hp__keepalive, Py_None) < 0
        || PyObject_SetAttr (message, hp__data_view_cache, Py_None) < 0)
        return NULL;
    Py_RETURN_NONE;
}

static PyMethodDef message_close_def = {"close", message_close, METH_NOARGS, NULL};

/* StreamPacket's private receive lifecycle (contracts/messaging/stream_packet.py),
 * installed by the runtime when the extension is present. Each function performs
 * the same steps, in the same order, with the same exceptions as the Python body
 * it replaces. Both paths use the same atomic receive state. */

static PyObject *packet_release (PyObject *state)
{
    if (PyObject_TypeCheck (state, &word_type)
        && phase_cas (&((atomic_word_t *) state)->phase, 1, 0))
        Py_RETURN_NONE;
    return PyObject_CallMethodNoArgs (state, hp_release);
}

/* Release the packet after a failed step. The step's exception is raised again
 * unless the release itself fails; then the release error is raised with the
 * step's exception as its __context__, as a failing release inside the Python
 * except block or with statement does. */
static void packet_release_after_failure (PyObject *lock)
{
    PyObject *type, *value, *tb;
    PyErr_Fetch (&type, &value, &tb);
    PyErr_NormalizeException (&type, &value, &tb);
    if (tb && value)
        PyException_SetTraceback (value, tb);
    PyObject *released = packet_release (lock);
    if (released) {
        Py_DECREF (released);
        PyErr_Restore (type, value, tb);
        return;
    }
    PyObject *release_type, *release_value, *release_tb;
    PyErr_Fetch (&release_type, &release_value, &release_tb);
    PyErr_NormalizeException (&release_type, &release_value, &release_tb);
    if (release_value && value)
        PyException_SetContext (release_value, Py_NewRef (value));
    PyErr_Restore (release_type, release_value, release_tb);
    Py_XDECREF (type);
    Py_XDECREF (value);
    Py_XDECREF (tb);
}

/* _reset_unlocked: header = self.header; body = self.body; clear routing_id,
 * header and body; then header.close() and body.close() for present parts. */
static int packet_reset_unlocked (PyObject *packet)
{
    PyObject *header = PyObject_GetAttr (packet, hp_header);
    if (!header)
        return -1;
    PyObject *body = PyObject_GetAttr (packet, hp_body);
    if (!body) {
        Py_DECREF (header);
        return -1;
    }
    int rc = -1;
    if (PyObject_SetAttr (packet, hp_routing_id, Py_None) < 0
        || PyObject_SetAttr (packet, hp_header, Py_None) < 0
        || PyObject_SetAttr (packet, hp_body, Py_None) < 0)
        goto done;
    PyObject *parts[] = {header, body};
    for (int i = 0; i < 2; ++i) {
        if (parts[i] == Py_None)
            continue;
        PyObject *closed = PyObject_CallMethodNoArgs (parts[i], hp_close);
        if (!closed)
            goto done;
        Py_DECREF (closed);
    }
    rc = 0;
done:
    Py_DECREF (header);
    Py_DECREF (body);
    return rc;
}

static PyObject *packet_reset_method (PyObject *packet, PyObject *Py_UNUSED (unused))
{
    if (packet_reset_unlocked (packet) < 0)
        return NULL;
    Py_RETURN_NONE;
}

/* raise RecvError(RecvResult.INVALID_STATE, errno.EBUSY), with the names the
 * Python body resolves in its own module. */
static void packet_raise_busy (void)
{
    PyObject *module = PyImport_ImportModule ("zlink.contracts.messaging.stream_packet");
    PyObject *error_type = module ? PyObject_GetAttr (module, hp_RecvError) : NULL;
    PyObject *results = module ? PyObject_GetAttr (module, hp_RecvResult) : NULL;
    PyObject *invalid = results ? PyObject_GetAttr (results, hp_INVALID_STATE) : NULL;
    PyObject *error = invalid && error_type
      ? PyObject_CallFunction (error_type, "Oi", invalid, EBUSY) : NULL;
    if (error)
        PyErr_SetObject ((PyObject *) Py_TYPE (error), error);
    Py_XDECREF (error);
    Py_XDECREF (invalid);
    Py_XDECREF (results);
    Py_XDECREF (error_type);
    Py_XDECREF (module);
}

/* Only the writer that claims the packet may reset its fields. */
static PyObject *packet_begin_receive (PyObject *packet, PyObject *Py_UNUSED (unused))
{
    PyObject *lock = PyObject_GetAttr (packet, hp__receive_lock);
    if (!lock)
        return NULL;
    PyObject *acquired = PyObject_TypeCheck (lock, &word_type)
                           ? PyBool_FromLong (phase_cas (&((atomic_word_t *) lock)->phase, 0, 1))
                           : PyObject_CallMethodOneArg (lock, hp_acquire, Py_False);
    int got = acquired ? PyObject_IsTrue (acquired) : -1;
    Py_XDECREF (acquired);
    if (got <= 0) {
        if (got == 0)
            packet_raise_busy ();
        Py_DECREF (lock);
        return NULL;
    }
    if (packet_reset_unlocked (packet) < 0) {
        packet_release_after_failure (lock);
        Py_DECREF (lock);
        return NULL;
    }
    Py_DECREF (lock);
    Py_RETURN_NONE;
}

/* _finish_receive(routing_id=None, header=None, body=None): store, then release. */
static PyObject *packet_finish_receive (PyObject *packet, PyObject *args, PyObject *kwargs)
{
    static char *keywords[] = {"routing_id", "header", "body", NULL};
    PyObject *routing_id = Py_None, *header = Py_None, *body = Py_None;
    if (!PyArg_ParseTupleAndKeywords (args, kwargs, "|OOO", keywords,
                                     &routing_id, &header, &body))
        return NULL;
    if (PyObject_SetAttr (packet, hp_routing_id, routing_id) < 0
        || PyObject_SetAttr (packet, hp_header, header) < 0
        || PyObject_SetAttr (packet, hp_body, body) < 0)
        return NULL;
    PyObject *lock = PyObject_GetAttr (packet, hp__receive_lock);
    PyObject *released = lock ? packet_release (lock) : NULL;
    Py_XDECREF (lock);
    if (!released)
        return NULL;
    Py_DECREF (released);
    Py_RETURN_NONE;
}

/* close: with self._receive_lock: self._reset_unlocked() */
static PyObject *packet_close (PyObject *packet, PyObject *Py_UNUSED (unused))
{
    PyObject *lock = PyObject_GetAttr (packet, hp__receive_lock);
    if (!lock)
        return NULL;
    PyObject *acquired =
      PyObject_TypeCheck (lock, &word_type) && phase_cas (&((atomic_word_t *) lock)->phase, 0, 1)
        ? Py_NewRef (Py_True)
        : PyObject_CallMethodNoArgs (lock, hp_acquire);
    if (!acquired) {
        Py_DECREF (lock);
        return NULL;
    }
    Py_DECREF (acquired);
    if (packet_reset_unlocked (packet) < 0) {
        packet_release_after_failure (lock);
        Py_DECREF (lock);
        return NULL;
    }
    PyObject *released = packet_release (lock);
    Py_DECREF (lock);
    if (!released)
        return NULL;
    Py_DECREF (released);
    Py_RETURN_NONE;
}

static PyMethodDef packet_reset_def = {"_reset_unlocked", packet_reset_method, METH_NOARGS, NULL};
static PyMethodDef packet_begin_def = {"_begin_receive", packet_begin_receive, METH_NOARGS, NULL};
static PyMethodDef packet_finish_def = {"_finish_receive", (PyCFunction) packet_finish_receive,
                                        METH_VARARGS | METH_KEYWORDS, NULL};
static PyMethodDef packet_close_def = {"close", packet_close, METH_NOARGS, NULL};

static PyObject *py_install_stream_packet_methods (PyObject *self, PyObject *type)
{
    (void) self;
    if (!PyType_Check (type)) {
        PyErr_SetString (PyExc_TypeError, "stream packet must be a type");
        return NULL;
    }
    if (install_entry_method (type, &packet_reset_def) < 0
        || install_entry_method (type, &packet_begin_def) < 0
        || install_entry_method (type, &packet_finish_def) < 0
        || install_entry_method (type, &packet_close_def) < 0)
        return NULL;
    Py_RETURN_NONE;
}

static PyObject *py_install_message_methods (PyObject *self, PyObject *type)
{
    (void) self;
    if (!PyType_Check (type)) {
        PyErr_SetString (PyExc_TypeError, "message must be a type");
        return NULL;
    }
    if (install_entry_method (type, &message_close_def) < 0)
        return NULL;
    Py_RETURN_NONE;
}

static PyObject *request_failure (PyObject *module, int result, int err)
{
    return PyObject_CallMethod (module, "RequestError", "ii", result, err);
}

static PyObject *entry_capture (PyObject *entry, PyObject *completion)
{
    PyObject *module = PyImport_ImportModule ("zlink._runtime.messaging.routed_async");
    if (!module)
        return NULL;
    Py_buffer view;
    if (PyObject_GetBuffer (completion, &view, PyBUF_SIMPLE) < 0) {
        Py_DECREF (module);
        return NULL;
    }
    if (view.len != sizeof (zlink_completion_t)) {
        PyBuffer_Release (&view);
        Py_DECREF (module);
        PyErr_SetString (PyExc_ValueError, "invalid completion storage");
        return NULL;
    }
    zlink_completion_t record = *(zlink_completion_t *) view.buf;
    PyBuffer_Release (&view);
    PyObject *result = entry_capture_impl (entry, &record, completion, module, NULL, NULL, NULL);
    Py_DECREF (module);
    return result;
}

/* Materialize the reply before closing the native record. */
static void request_record_values (const request_record_t *input, int correlation_invalid,
                                  PyObject **reply, PyObject **error)
{
    zlink_completion_t *rec = input->record;
    PyObject *module = input->module;
    PyObject *completion = input->completion;
    PyObject *value = Py_NewRef (Py_None), *failure = Py_NewRef (Py_None);
    if (correlation_invalid || rec->kind != ZLINK_COMPLETION_REQUEST) {
        Py_SETREF (failure, request_failure (module, ZLINK_REQUEST_INTERNAL_ERROR, EPROTO));
    } else if (rec->request_result != ZLINK_REQUEST_OK) {
        /* Decision owner: Python _request_errno maps request_result to errno; C stores it. */
        PyObject *err = PyObject_CallMethod (module, "_request_errno", "i", rec->request_result);
        if (err) {
            int code = (int) PyLong_AsLong (err);
            Py_DECREF (err);
            Py_SETREF (failure, request_failure (module, rec->request_result, code));
        }
    } else {
        PyObject *extension = PyObject_GetAttr (module, hp__native_extension);
        PyObject *message_type = PyObject_GetAttr (module, hp_Message);
        PyObject *storage_type = PyObject_GetAttr (module, hp_ZlinkMsg);
        PyObject *messages = NULL;
        if (extension && message_type && storage_type) {
            PyObject *clone = PyObject_GetAttr (extension, hp_completion_messages);
            if (clone && !completion && PyCFunction_Check (clone)
                && PyCFunction_GET_FUNCTION (clone) == py_completion_messages
                && PyType_Check (message_type))
                messages =
                  completion_messages_record (rec, (PyTypeObject *) message_type, storage_type, 1);
            else if (clone) {
                PyObject *own = completion ? Py_NewRef (completion)
                  : completion_object_from_record (module, rec);
                messages = own ? PyObject_CallFunctionObjArgs (clone, own, message_type, storage_type, NULL) : NULL;
                Py_XDECREF (own);
            }
            Py_XDECREF (clone);
        }
        Py_XDECREF (extension);
        Py_XDECREF (message_type);
        Py_XDECREF (storage_type);
        if (messages)
            Py_SETREF (value, messages);
        else {
            /* Preserve capture's typed INTERNAL_ERROR boundary, including
             * cleanup failures from materializing a Core-owned reply array. */
            PyErr_Clear ();
            Py_SETREF (failure, request_failure (module, ZLINK_REQUEST_INTERNAL_ERROR, EIO));
        }
    }
    *reply = value;
    *error = failure;
}

static int close_request_record (const request_record_t *input)
{
    zlink_completion_t *rec = input->record;
    PyObject *completion = input->completion;
    PyObject *module = input->module;
    PyObject *native_in = input->native;
    /* Keep the same close seam as drain and the extension-free owner. */
    PyObject *error_type, *error_value, *error_tb;
    PyErr_Fetch (&error_type, &error_value, &error_tb);
    PyObject *closed;
    if (!completion) {
        /* Direct record: the same libzlink call the ctypes function makes. */
        Py_BEGIN_ALLOW_THREADS
        zlink_completion_close (rec);
        Py_END_ALLOW_THREADS
        closed = Py_NewRef (Py_None);
    } else {
        PyObject *native = native_in ? Py_NewRef (native_in) : PyObject_CallMethodNoArgs (module, hp_lib);
        PyObject *ctypes = PyObject_GetAttr (module, hp_ctypes);
        PyObject *pointer = ctypes ? PyObject_CallMethodOneArg (ctypes, hp_byref, completion) : NULL;
        closed = native && pointer ? PyObject_CallMethodOneArg (native, hp_zlink_completion_close, pointer) : NULL;
        Py_XDECREF (native);
        Py_XDECREF (ctypes);
        Py_XDECREF (pointer);
    }
    if (closed && error_type)
        PyErr_Restore (error_type, error_value, error_tb);
    else {
        Py_XDECREF (error_type);
        Py_XDECREF (error_value);
        Py_XDECREF (error_tb);
    }
    Py_XDECREF (closed);
    return closed && !PyErr_Occurred () ? 0 : -1;
}

static long entry_long (PyObject *entry, PyObject *name)
{
    PyObject *value = PyObject_GetAttr (entry, name);
    if (!value)
        return -1;
    long result = PyLong_AsLong (value);
    Py_DECREF (value);
    return result;
}

static int entry_equal (PyObject *entry, PyObject *name, PyObject *expected)
{
    PyObject *value = PyObject_GetAttr (entry, name);
    if (!value)
        return -1;
    int result = PyObject_RichCompareBool (value, expected, Py_EQ);
    Py_DECREF (value);
    return result;
}

static int cancel_entry_waiters (PyObject *entry, int admission_first)
{
    PyObject *fields[] = {hp_future, hp_admitted};
    for (int i = 0; i < 2; ++i) {
        PyObject *future = PyObject_GetAttr (entry, fields[admission_first ? 1 - i : i]);
        if (!future)
            return -1;
        PyObject *args[] = {future};
        PyObject *done = future == Py_None ? Py_NewRef (Py_True)
          : PyObject_VectorcallMethod (hp_done, args, 1, NULL);
        int completed = done ? PyObject_IsTrue (done) : -1;
        Py_XDECREF (done);
        if (completed == 0) {
            PyObject *cancelled = PyObject_VectorcallMethod (hp_cancel, args, 1, NULL);
            completed = cancelled ? 1 : -1;
            Py_XDECREF (cancelled);
        }
        Py_DECREF (future);
        if (completed < 0)
            return -1;
    }
    return 0;
}

/* The flags also represent WRITABLE waits. A settled entry can still own
 * a token, and a captured entry without publication holds an early reply. */
static PyObject *request_entry_transition (PyObject *entry, request_entry_event_t event,
                                           PyObject *arg, const request_record_t *input)
{
    PyObject *result = NULL;
    PyObject *value = NULL, *error = NULL, *discarded = NULL, *detached = NULL;
    PyObject *id = NULL, *context = NULL, *module = NULL;
    PyObject *notify = NULL, *protocol_error = NULL;
    int cancel = 0, deliver = 0, accepted = 0, submit_close = 0;
    int published, captured, settled, matches = 0, context_matches = 0;

    if (event == REQUEST_CLOSE || event == REQUEST_TERMINAL_FAILED || event == REQUEST_ABANDON
        || event == REQUEST_SUBMIT_FAILED || (event == REQUEST_PUBLISH && !arg)) {
        /* Request staging is optional on synchronous entries. Close uses
         * presence of the staged payload even before the token is posted. */

        PyObject *parts = PyObject_GetAttr (entry, hp_payload);

        if (!parts) {
            if (!PyErr_ExceptionMatches (PyExc_AttributeError))
                goto done;
            PyErr_Clear ();
        } else {
            long kind = entry_long (entry, hp_kind);
            submit_close = event == REQUEST_CLOSE
              && (kind == ZLINK_COMPLETION_SEND || parts != Py_None);
            Py_DECREF (parts);
            if (PyErr_Occurred ())
                goto done;
            if (kind == ZLINK_COMPLETION_REQUEST || event == REQUEST_ABANDON
                || event == REQUEST_PUBLISH || event == REQUEST_SUBMIT_FAILED) {
                PyObject *released = event == REQUEST_PUBLISH ? entry_release_payload (entry, NULL)
                  : PyObject_CallMethodNoArgs (entry, hp__release_payload);
                if (!released)
                    goto done;
                Py_DECREF (released);
            }
        }
    }
    if (event == REQUEST_CLOSE) {
        long kind = entry_long (entry, hp_kind);
        if (PyErr_Occurred ())
            goto done;
        submit_close |= kind == ZLINK_COMPLETION_SEND;
        module = PyImport_ImportModule ("zlink._runtime.messaging.routed_async");
        if (!module)
            goto done;
        error = hot_call (module, submit_close ? hp_SubmitError : hp_RequestError,
                          "ii", submit_close ? ZLINK_SUBMIT_TERMINATED : ZLINK_REQUEST_TERMINATED,
#ifdef ESHUTDOWN
                          ESHUTDOWN);
#else
                          ECANCELED);
#endif
        if (!error)
            goto done;
    }


    if (input) {
        /* Shutdown may claim the result while the reply is materialized. */
        id = input->id ? Py_NewRef (input->id)
          : PyLong_FromUnsignedLongLong (input->record->completion_id);
        context = input->context ? Py_NewRef (input->context)
          : PyLong_FromVoidPtr (input->record->user_context);
        captured = entry_truth (entry, hp__captured);
        published = entry_truth (entry, hp__published);
        if (id && context && published > 0) {
            matches = entry_equal (entry, hp_completion_id, id);
            context_matches = entry_equal (entry, hp_context, context);
        }
        if (id && context && captured >= 0 && published >= 0
            && matches >= 0 && context_matches >= 0 && !PyErr_Occurred ()) {
            if (captured) {
                value = Py_NewRef (Py_None);
                error = Py_NewRef (Py_None);
            } else {
                request_record_values (input, published && (!matches || !context_matches),
                                       &value, &error);
            }
        }
        if (close_request_record (input) < 0)
            goto done;
        if (phase_load (&((atomic_word_t *) entry)->phase) & ENTRY_STOP)
            goto unchanged;
    }

commit:
    settled = entry_truth (entry, hp__settled);
    if (settled < 0)
        goto done;
    if (event == REQUEST_RECORD && !input) {
        /* This record went through the owner's settled-token branch. */
        int token_live = entry_truth (entry, hp__native_wait);
        if (token_live < 0)
            goto done;
        matches = token_live ? entry_equal (entry, hp_completion_id, arg) : 0;
        if (matches < 0)
            goto done;
        if (matches) {
            id = PyLong_FromLong (0);
            if (!id || PyObject_SetAttr (entry, hp_completion_id, id) < 0
                || PyObject_SetAttr (entry, hp__native_wait, Py_False) < 0)
                goto done;
        }
        result = PyBool_FromLong (matches);
        goto done;
    }
    if (settled)
        goto unchanged;

    switch (event) {
    case REQUEST_PUBLISH:
        accepted = 1;
        if (!arg) {
            /* A SEND that succeeded without a completion token. */
            if (PyObject_SetAttr (entry, hp__native_wait, Py_False) < 0)
                goto done;
            break;
        }
        if (!id && !(id = PyNumber_Long (arg)))
            goto done;
        captured = entry_truth (entry, hp__captured);
        if (captured < 0)
            goto done;
        long kind = captured ? entry_long (entry, hp_kind) : 0;
        if (PyErr_Occurred ())
            goto done;
        if (captured && kind == ZLINK_COMPLETION_REQUEST) {
            matches = entry_equal (entry, hp__captured_completion_id, id);
            if (!context)
                context = PyObject_GetAttr (entry, hp_context);
            context_matches = context ? entry_equal (entry, hp__captured_context, context) : -1;
            if (matches < 0 || context_matches < 0)
                goto done;
            if ((!matches || !context_matches) && !protocol_error)
                goto make_protocol_error;
        }
        int live = PyObject_IsTrue (id);
        if (live < 0 || PyObject_SetAttr (entry, hp_completion_id, id) < 0
            || PyObject_SetAttr (entry, hp__published, Py_True) < 0
            || PyObject_SetAttr (entry, hp__native_wait,
                                 live && !(captured && matches) ? Py_True : Py_False) < 0)
            goto done;
        if (!captured)
            goto unchanged;
        if (kind == ZLINK_COMPLETION_REQUEST && (!matches || !context_matches))
            goto bad_correlation;
        break;

    case REQUEST_RECORD:
        captured = entry_truth (entry, hp__captured);
        published = entry_truth (entry, hp__published);
        if (captured < 0 || published < 0)
            goto done;
        if (captured)
            goto unchanged;
        if (published) {
            matches = entry_equal (entry, hp_completion_id, id);
            context_matches = entry_equal (entry, hp_context, context);
            if (matches < 0 || context_matches < 0)
                goto done;
            if ((!matches || !context_matches) && !protocol_error)
                goto make_protocol_error;
        }
        if (!value || !error
            || PyObject_SetAttr (entry, hp__value, value) < 0
            || PyObject_SetAttr (entry, hp__captured_completion_id, id) < 0
            || PyObject_SetAttr (entry, hp__captured_context, context) < 0)
            goto done;
        Py_CLEAR (value);
        if (!published) {
            if (PyObject_SetAttr (entry, hp__error, error) < 0
                || PyObject_SetAttr (entry, hp__captured, Py_True) < 0)
                goto done;
            goto unchanged;
        }
        if (matches && PyObject_SetAttr (entry, hp__native_wait, Py_False) < 0)
            goto done;
        if (!matches || !context_matches)
            goto bad_correlation;
        break;

    case REQUEST_ABANDON:
        cancel = 1;
        if (PyObject_SetAttr (entry, hp__detached, Py_True) < 0)
            goto done;
        break;

    case REQUEST_SUBMIT_FAILED:
    case REQUEST_TERMINAL_FAILED:
        error = Py_NewRef (arg);
        break;

    case REQUEST_CLOSE:
        /* A pre-admission shutdown used fail(), retaining any WRITABLE
         * token until socket disposal. The owner has cleared its indexes. */
        if ((entry_long (entry, hp_kind) == ZLINK_COMPLETION_SEND || !submit_close)
            && PyObject_SetAttr (entry, hp__native_wait, Py_False) < 0)
            goto done;
        if (PyErr_Occurred ())
            goto done;
        break;
    }
    goto finish;

make_protocol_error:
    module = input ? Py_NewRef (input->module)
      : PyImport_ImportModule ("zlink._runtime.messaging.routed_async");
    protocol_error = module ? request_failure (module, ZLINK_REQUEST_INTERNAL_ERROR, EPROTO) : NULL;
    if (!protocol_error)
        goto done;
    goto commit;

bad_correlation:
    discarded = PyObject_GetAttr (entry, hp__value);
    if (!discarded || PyObject_SetAttr (entry, hp__value, Py_None) < 0)
        goto done;
    Py_XSETREF (error, Py_NewRef (protocol_error));

finish:
    if (error && PyObject_SetAttr (entry, hp__error, error) < 0)
        goto done;
    if (PyObject_SetAttr (entry, hp__published, Py_True) < 0
        || PyObject_SetAttr (entry, hp__captured, Py_True) < 0
        || PyObject_SetAttr (entry, hp__settled, Py_True) < 0)
        goto done;
    if (!cancel) {
        value = PyObject_GetAttr (entry, hp__value);
        detached = PyObject_GetAttr (entry, hp__detached);
        if (!value || !detached)
            goto done;
        if (!error) {
            error = PyObject_GetAttr (entry, hp__error);
            if (!error)
                goto done;
        }
        deliver = 1;
    }
    int synchronous = entry_equal (entry, hp_loop, Py_None);
    if (synchronous < 0)
        goto done;
    if (synchronous && !(notify = PyObject_GetAttr (entry, hp__settled_event)))
        goto done;

unchanged:
    if (close_message_values (discarded) < 0)
        goto done;
    if (notify && notify != Py_None) {
        PyObject *set = PyObject_CallMethodNoArgs (notify, hp_set);
        if (!set)
            goto done;
        Py_DECREF (set);
    }
    if (cancel && cancel_entry_waiters (entry, event == REQUEST_ABANDON) < 0)
        goto done;
    if (deliver) {
        PyObject *delivered = entry_deliver_values (entry, value, error, detached);
        if (!delivered)
            goto done;
        Py_DECREF (delivered);
    } else if (value && close_message_values (value) < 0) {
        goto done;
    }
    result = event == REQUEST_PUBLISH && arg ? PyBool_FromLong (accepted) : Py_NewRef (Py_None);

done:

    Py_XDECREF (notify);
    Py_XDECREF (protocol_error);
    Py_XDECREF (module);
    Py_XDECREF (context);
    Py_XDECREF (id);
    Py_XDECREF (detached);
    Py_XDECREF (discarded);
    Py_XDECREF (error);
    Py_XDECREF (value);
    return result;
}

static PyObject *entry_capture_impl (PyObject *entry, zlink_completion_t *rec, PyObject *completion,
                                      PyObject *module, PyObject *native,
                                      PyObject *record_id, PyObject *record_context)
{
    request_record_t record = {rec, completion, module, native, record_id, record_context};
    return request_entry_transition (entry, REQUEST_RECORD, NULL, &record);
}
