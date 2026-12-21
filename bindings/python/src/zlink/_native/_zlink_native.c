/* SPDX-License-Identifier: MPL-2.0 */

#define PY_SSIZE_T_CLEAN
#if !defined(_WIN32) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#endif
#include <Python.h>
#include <structmember.h>

#ifdef _WIN32
#include <windows.h>
#else
#include <dlfcn.h>
#endif

#include <errno.h>
#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

#include <zlink.h>

#if PY_VERSION_HEX < 0x030A0000
static PyObject *Py_NewRef (PyObject *object)
{
    Py_INCREF (object);
    return object;
}
#endif

static int copy_routing_id (Py_buffer *view, zlink_routing_id_t *rid);

#define RECEIVED_INLINE_PARTS 2

typedef struct prepared_parts_t
{
    zlink_msg_t *parts;
    Py_buffer *views;
    Py_ssize_t count;
} prepared_parts_t;

typedef struct received_parts_t
{
    zlink_msg_t *parts;
    /* The benchmark wire shape and common routed messages use two parts. */
    zlink_msg_t inline_parts[RECEIVED_INLINE_PARTS];
    Py_ssize_t count;
    Py_ssize_t capacity;
} received_parts_t;

typedef struct socket_send_op_t
{
    PyObject_HEAD void *handle;
    PyObject *payload;
    PyObject *parts;
    int flags;
    int submitted;
} socket_send_op_t;

typedef struct routed_send_op_t
{
    PyObject_HEAD void *handle;
    zlink_routing_id_t routing_id;
    PyObject *payload;
    PyObject *parts;
    int flags;
    int submitted;
} routed_send_op_t;

typedef struct native_parts_owner_t
{
    PyObject_HEAD zlink_msg_t *parts;
    zlink_msg_t inline_parts[RECEIVED_INLINE_PARTS];
    char *open_parts;
    char inline_open_parts[RECEIVED_INLINE_PARTS];
    Py_ssize_t part_count;
    int closed;
} native_parts_owner_t;

static int is_recv_no_data_result (int rc)
{
    return rc == ZLINK_RECV_NO_DATA;
}


static int copy_routing_id (Py_buffer *view, zlink_routing_id_t *rid);

static void release_prepared_parts (prepared_parts_t *prepared, Py_ssize_t close_from)
{
    if (!prepared)
        return;
    if (prepared->parts) {
        for (Py_ssize_t i = close_from; i < prepared->count; ++i)
            zlink_msg_close (&prepared->parts[i]);
        PyMem_Free (prepared->parts);
        prepared->parts = NULL;
    }
    if (prepared->views) {
        for (Py_ssize_t i = 0; i < prepared->count; ++i) {
            if (prepared->views[i].obj)
                PyBuffer_Release (&prepared->views[i]);
        }
        PyMem_Free (prepared->views);
        prepared->views = NULL;
    }
    prepared->count = 0;
}

static int payload_items (PyObject *payload, PyObject ***items_out, Py_ssize_t *count_out)
{
    PyObject **items = NULL;
    Py_ssize_t count = 1;

    if (PyList_Check (payload) || PyTuple_Check (payload)) {
        count = PySequence_Size (payload);
        if (count <= 0) {
            PyErr_SetString (PyExc_ValueError, "parts must not be empty");
            return -1;
        }
        items = PyMem_Calloc ((size_t) count, sizeof (PyObject *));
        if (!items) {
            PyErr_NoMemory ();
            return -1;
        }
        for (Py_ssize_t i = 0; i < count; ++i) {
            items[i] = PySequence_Fast_GET_ITEM (payload, i);
        }
    } else {
        items = PyMem_Calloc (1, sizeof (PyObject *));
        if (!items) {
            PyErr_NoMemory ();
            return -1;
        }
        items[0] = payload;
    }

    *items_out = items;
    *count_out = count;
    return 0;
}

static int prepare_parts (PyObject *payload, prepared_parts_t *prepared)
{
    PyObject **items = NULL;
    Py_ssize_t count = 0;

    memset (prepared, 0, sizeof (*prepared));
    if (payload_items (payload, &items, &count) != 0)
        return -1;

    prepared->parts = PyMem_Calloc ((size_t) count, sizeof (zlink_msg_t));
    prepared->views = PyMem_Calloc ((size_t) count, sizeof (Py_buffer));
    prepared->count = count;
    if (!prepared->parts || !prepared->views) {
        PyMem_Free (items);
        release_prepared_parts (prepared, 0);
        PyErr_NoMemory ();
        return -1;
    }

    for (Py_ssize_t i = 0; i < count; ++i) {
        if (PyObject_GetBuffer (items[i], &prepared->views[i], PyBUF_CONTIG_RO) != 0) {
            PyMem_Free (items);
            release_prepared_parts (prepared, 0);
            return -1;
        }

        if (zlink_msg_init_size (&prepared->parts[i], (size_t) prepared->views[i].len)
            != ZLINK_CONFIG_OK) {
            int err = zlink_errno ();
            PyMem_Free (items);
            release_prepared_parts (prepared, 0);
            if (err != 0)
                errno = err;
            PyErr_SetFromErrnoWithFilename (PyExc_OSError, NULL);
            return -1;
        }
        if (prepared->views[i].len > 0) {
            memcpy (zlink_msg_data (&prepared->parts[i]), prepared->views[i].buf,
                    (size_t) prepared->views[i].len);
        }
    }

    PyMem_Free (items);
    return 0;
}

static PyObject *result_tuple (int rc, int err)
{
    return Py_BuildValue ("ii", rc, err);
}

static void native_parts_owner_close_all (native_parts_owner_t *owner)
{
    if (owner->closed)
        return;
    owner->closed = 1;
    if (owner->parts) {
        for (Py_ssize_t i = 0; i < owner->part_count; ++i) {
            if (owner->open_parts && owner->open_parts[i]) {
                zlink_msg_close (&owner->parts[i]);
                owner->open_parts[i] = 0;
            }
        }
        if (owner->parts != owner->inline_parts)
            free (owner->parts);
        owner->parts = NULL;
    }
}

static void native_parts_owner_dealloc (native_parts_owner_t *owner)
{
    native_parts_owner_close_all (owner);
    if (owner->open_parts != owner->inline_open_parts)
        PyMem_Free (owner->open_parts);
    Py_TYPE (owner)->tp_free ((PyObject *) owner);
}

static int native_parts_owner_check_index (native_parts_owner_t *owner, Py_ssize_t index)
{
    if (index < 0 || index >= owner->part_count) {
        PyErr_SetString (PyExc_IndexError, "received part index out of range");
        return -1;
    }
    if (owner->closed || !owner->parts || !owner->open_parts[index]) {
        PyErr_SetString (PyExc_RuntimeError, "received message is closed");
        return -1;
    }
    return 0;
}

static int
native_parts_owner_index (native_parts_owner_t *owner, PyObject *index_obj, Py_ssize_t *index_out)
{
    Py_ssize_t index = PyLong_AsSsize_t (index_obj);
    if (index == -1 && PyErr_Occurred ())
        return -1;
    if (native_parts_owner_check_index (owner, index) != 0)
        return -1;
    *index_out = index;
    return 0;
}

static PyObject *native_parts_owner_part_count (native_parts_owner_t *owner, void *closure)
{
    (void) closure;
    return PyLong_FromSsize_t (owner->part_count);
}

static PyObject *native_parts_owner_size (native_parts_owner_t *owner, PyObject *index_obj)
{
    Py_ssize_t index = 0;
    if (native_parts_owner_index (owner, index_obj, &index) != 0)
        return NULL;
    return PyLong_FromSize_t (zlink_msg_size (&owner->parts[index]));
}

static PyObject *native_parts_owner_data (native_parts_owner_t *owner, PyObject *index_obj)
{
    Py_ssize_t index = 0;
    void *data = NULL;
    Py_ssize_t size = 0;
    PyObject *snapshot = NULL;
    PyObject *view_obj = NULL;

    if (native_parts_owner_index (owner, index_obj, &index) != 0)
        return NULL;
    data = zlink_msg_data (&owner->parts[index]);
    size = (Py_ssize_t) zlink_msg_size (&owner->parts[index]);
    /* HOT PATH: return a Python-owned snapshot so a memoryview remains valid
     * after the received part is closed; do not replace this with a native
     * zero-copy view unless the public lifetime contract changes. */
    if (!data || size <= 0)
        snapshot = PyBytes_FromStringAndSize ("", 0);
    else
        snapshot = PyBytes_FromStringAndSize ((const char *) data, size);
    if (!snapshot)
        return NULL;
    view_obj = PyMemoryView_FromObject (snapshot);
    Py_DECREF (snapshot);
    return view_obj;
}

static PyObject *native_parts_owner_to_bytes (native_parts_owner_t *owner, PyObject *index_obj)
{
    Py_ssize_t index = 0;
    void *data = NULL;
    size_t size = 0;

    if (native_parts_owner_index (owner, index_obj, &index) != 0)
        return NULL;
    data = zlink_msg_data (&owner->parts[index]);
    size = zlink_msg_size (&owner->parts[index]);
    return PyBytes_FromStringAndSize ((const char *) data, (Py_ssize_t) size);
}

static PyObject *received_part_copy (native_parts_owner_t *owner, Py_ssize_t index,
                                     PyObject *buffer, Py_ssize_t offset);

static PyObject *native_parts_owner_read_into (native_parts_owner_t *owner, PyObject *args)
{
    Py_ssize_t index = 0;
    Py_ssize_t offset = 0;
    PyObject *index_obj = NULL;
    PyObject *buffer = NULL;

    if (!PyArg_ParseTuple (args, "OOn", &index_obj, &buffer, &offset))
        return NULL;
    index = PyLong_AsSsize_t (index_obj);
    if (index == -1 && PyErr_Occurred ())
        return NULL;
    return received_part_copy (owner, index, buffer, offset);
}

static int init_cloned_message (zlink_msg_t *destination,
                                zlink_msg_t *source,
                                int *err)
{
    int rc = zlink_msg_init (destination);
    *err = rc == 0 ? 0 : zlink_errno ();
    if (rc == 0) {
        rc = zlink_msg_copy (destination, source);
        *err = rc == 0 ? 0 : zlink_errno ();
        if (rc != 0)
            zlink_msg_close (destination);
    }
    return rc;
}

static PyObject *native_parts_owner_copy_native_to (native_parts_owner_t *owner,
                                                    PyObject *args)
{
    Py_ssize_t index = 0;
    unsigned long long destination_value = 0;
    zlink_msg_t *destination = NULL;
    int rc = 0;
    int err = 0;

    if (!PyArg_ParseTuple (args, "nK", &index, &destination_value))
        return NULL;
    if (native_parts_owner_check_index (owner, index) != 0)
        return NULL;
    if (destination_value == 0) {
        PyErr_SetString (PyExc_ValueError, "native message destination is null");
        return NULL;
    }

    destination = (zlink_msg_t *) (uintptr_t) destination_value;
    rc = init_cloned_message (destination, &owner->parts[index], &err);
    return result_tuple (rc, err);
}

static PyObject *native_parts_owner_close_part (native_parts_owner_t *owner, PyObject *index_obj)
{
    Py_ssize_t index = PyLong_AsSsize_t (index_obj);
    int any_open = 0;
    if (index == -1 && PyErr_Occurred ())
        return NULL;
    if (owner->closed || !owner->parts || index < 0 || index >= owner->part_count)
        Py_RETURN_NONE;
    if (owner->open_parts[index]) {
        zlink_msg_close (&owner->parts[index]);
        owner->open_parts[index] = 0;
    }
    for (Py_ssize_t i = 0; i < owner->part_count; ++i) {
        if (owner->open_parts[i]) {
            any_open = 1;
            break;
        }
    }
    if (!any_open) {
        if (owner->parts != owner->inline_parts)
            free (owner->parts);
        owner->parts = NULL;
        owner->closed = 1;
    }
    Py_RETURN_NONE;
}

static PyObject *native_parts_owner_close (native_parts_owner_t *owner,
                                           PyObject *Py_UNUSED (ignored))
{
    native_parts_owner_close_all (owner);
    Py_RETURN_NONE;
}

static PyMethodDef native_parts_owner_methods[] = {
  {"size", (PyCFunction) native_parts_owner_size, METH_O, "Return part size."},
  {"data", (PyCFunction) native_parts_owner_data, METH_O, "Return part memoryview."},
  {"to_bytes", (PyCFunction) native_parts_owner_to_bytes, METH_O, "Return part bytes."},
  {"read_into", (PyCFunction) native_parts_owner_read_into, METH_VARARGS,
   "Copy part bytes into a writable buffer."},
  {"_copy_native_to", (PyCFunction) native_parts_owner_copy_native_to, METH_VARARGS,
   "Initialize internal storage with a shared received part."},
  {"close_part", (PyCFunction) native_parts_owner_close_part, METH_O, "Close one part."},
  {"close", (PyCFunction) native_parts_owner_close, METH_NOARGS, "Close all parts."},
  {NULL, NULL, 0, NULL},
};

static PyGetSetDef native_parts_owner_getset[] = {
  {"_part_count", (getter) native_parts_owner_part_count, NULL, "part count", NULL},
  {NULL, NULL, NULL, NULL, NULL},
};

static PyTypeObject native_parts_owner_type = {
  PyVarObject_HEAD_INIT (NULL, 0).tp_name = "zlink._native._zlink_native.NativeReceivedPartsOwner",
  .tp_basicsize = sizeof (native_parts_owner_t),
  .tp_dealloc = (destructor) native_parts_owner_dealloc,
  .tp_flags = Py_TPFLAGS_DEFAULT,
  .tp_methods = native_parts_owner_methods,
  .tp_getset = native_parts_owner_getset,
};

typedef struct received_part_t
{
    PyObject_HEAD
    PyObject *owner;
    Py_ssize_t index;
} received_part_t;

static int received_part_traverse (received_part_t *part, visitproc visit, void *arg)
{
    Py_VISIT (part->owner);
    return 0;
}

static int received_part_clear (received_part_t *part)
{
    Py_CLEAR (part->owner);
    return 0;
}

static void received_part_dealloc (received_part_t *part)
{
    PyObject_GC_UnTrack (part);
    received_part_clear (part);
    Py_TYPE (part)->tp_free ((PyObject *) part);
}

static native_parts_owner_t *received_part_owner (received_part_t *part)
{
    if (part->owner && Py_TYPE (part->owner) == &native_parts_owner_type)
        return (native_parts_owner_t *) part->owner;
    return NULL;
}

static native_parts_owner_t *require_received_part_owner (received_part_t *part)
{
    native_parts_owner_t *owner = received_part_owner (part);
    if (!owner)
        PyErr_SetString (PyExc_TypeError, "received part owner is not a native owner");
    return owner;
}

static Py_ssize_t received_part_length (PyObject *object)
{
    received_part_t *part = (received_part_t *) object;
    native_parts_owner_t *owner = require_received_part_owner (part);
    if (!owner || native_parts_owner_check_index (owner, part->index) < 0)
        return -1;
    return (Py_ssize_t) zlink_msg_size (&owner->parts[part->index]);
}

static PyObject *received_part_copy (native_parts_owner_t *owner, Py_ssize_t index,
                                     PyObject *buffer, Py_ssize_t offset)
{
    Py_buffer view;
    const int is_bytearray = PyByteArray_CheckExact (buffer);
    if (!is_bytearray && PyObject_GetBuffer (buffer, &view, PyBUF_WRITABLE) != 0) {
        if (PyErr_ExceptionMatches (PyExc_BufferError)) {
            PyErr_Clear ();
            PyErr_SetString (PyExc_TypeError, "read_into requires a writable buffer");
        }
        return NULL;
    }

    /* A custom exporter can close the part during PyObject_GetBuffer. Exact
     * bytearrays need no export while the GIL is held and no Python runs. */
    Py_ssize_t count = -1;
    if (native_parts_owner_check_index (owner, index) == 0) {
        zlink_msg_t *part = &owner->parts[index];
        Py_ssize_t size = (Py_ssize_t) zlink_msg_size (part);
        if (offset < 0 || offset > size) {
            PyErr_SetString (PyExc_ValueError, "offset is outside the message");
        } else {
            Py_ssize_t capacity = is_bytearray ? PyByteArray_GET_SIZE (buffer) : view.len;
            count = capacity < size - offset ? capacity : size - offset;
            if (count > 0) {
                char *target = is_bytearray ? PyByteArray_AS_STRING (buffer) : view.buf;
                const char *data = zlink_msg_data (part);
                memcpy (target, data + offset, (size_t) count);
            }
        }
    }
    if (!is_bytearray)
        PyBuffer_Release (&view);
    return count < 0 ? NULL : PyLong_FromSsize_t (count);
}

static PyObject *received_part_read_into (PyObject *object, PyObject *args,
                                          PyObject *kwargs)
{
    static char *names[] = {"buffer", "offset", NULL};
    PyObject *buffer;
    Py_ssize_t offset = 0;
    if (!PyArg_ParseTupleAndKeywords (args, kwargs, "O|n:read_into", names,
                                      &buffer, &offset))
        return NULL;
    received_part_t *part = (received_part_t *) object;
    native_parts_owner_t *owner = require_received_part_owner (part);
    if (!owner)
        return NULL;
    Py_INCREF (owner);
    PyObject *result = received_part_copy (owner, part->index, buffer, offset);
    Py_DECREF (owner);
    return result;
}

/* Python lifecycle and snapshot methods use the same native fields. */
static PyMemberDef received_part_members[] = {
  {"_owner", T_OBJECT_EX, offsetof (received_part_t, owner), 0, NULL},
  {"_index", T_PYSSIZET, offsetof (received_part_t, index), READONLY, NULL},
  {NULL, 0, 0, 0, NULL},
};
static PyMethodDef received_part_methods[] = {
  {"read_into", (PyCFunction) received_part_read_into,
   METH_VARARGS | METH_KEYWORDS, "Copy bytes into a writable buffer."},
  {NULL, NULL, 0, NULL},
};
static PySequenceMethods received_part_sequence = {
  .sq_length = received_part_length,
};
static PyTypeObject received_part_base_type = {
  PyVarObject_HEAD_INIT (NULL, 0).tp_name = "zlink._native._zlink_native.ReceivedPartBase",
  .tp_basicsize = sizeof (received_part_t),
  .tp_dealloc = (destructor) received_part_dealloc,
  .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE | Py_TPFLAGS_HAVE_GC,
  .tp_traverse = (traverseproc) received_part_traverse,
  .tp_clear = (inquiry) received_part_clear,
  .tp_members = received_part_members,
  .tp_methods = received_part_methods,
  .tp_as_sequence = &received_part_sequence,
  .tp_new = PyType_GenericNew,
};

static PyObject *build_native_parts_owner (received_parts_t *received)
{
    native_parts_owner_t *owner = NULL;

    owner = PyObject_New (native_parts_owner_t, &native_parts_owner_type);
    if (!owner)
        return NULL;
    owner->part_count = received->count;
    owner->closed = 0;
    owner->parts = NULL;
    owner->open_parts = NULL;
    memset (owner->inline_open_parts, 0, sizeof (owner->inline_open_parts));
    if (received->count <= RECEIVED_INLINE_PARTS) {
        for (Py_ssize_t i = 0; i < received->count; ++i) {
            owner->inline_parts[i] = received->parts[i];
            owner->inline_open_parts[i] = 1;
        }
        owner->parts = owner->inline_parts;
        owner->open_parts = owner->inline_open_parts;
    } else {
        owner->open_parts = PyMem_Calloc ((size_t) received->count, sizeof (char));
        if (!owner->open_parts) {
            Py_DECREF (owner);
            PyErr_NoMemory ();
            return NULL;
        }
        memset (owner->open_parts, 1, (size_t) received->count);
        owner->parts = received->parts;
    }
    received->parts = NULL;
    received->count = 0;
    received->capacity = 0;
    return (PyObject *) owner;
}

static int raise_submit_error (int result, int err)
{
    PyObject *module = PyImport_ImportModule ("zlink.contracts.errors.errors");
    PyObject *error_type = NULL;
    PyObject *error = NULL;

    if (!module)
        return -1;
    error_type = PyObject_GetAttrString (module, "SubmitError");
    Py_DECREF (module);
    if (!error_type)
        return -1;
    error = PyObject_CallFunction (error_type, "ii", result, err);
    Py_DECREF (error_type);
    if (!error)
        return -1;
    PyErr_SetObject ((PyObject *) Py_TYPE (error), error);
    Py_DECREF (error);
    return -1;
}

static PyObject *submit_single_part (void *handle,
                                     const zlink_routing_id_t *routing_id,
                                     PyObject *payload,
                                     int flags)
{
    Py_buffer view = {0};
    const char *payload_data = NULL;
    Py_ssize_t payload_size = 0;
    int has_view = 0;
    int rc = ZLINK_SUBMIT_OK;
    int err = 0;
    zlink_msg_t part;

    if (PyByteArray_Check (payload)) {
        payload_data = PyByteArray_AS_STRING (payload);
        payload_size = PyByteArray_GET_SIZE (payload);
    } else if (PyBytes_Check (payload)) {
        payload_data = PyBytes_AS_STRING (payload);
        payload_size = PyBytes_GET_SIZE (payload);
    } else {
        if (PyObject_GetBuffer (payload, &view, PyBUF_CONTIG_RO) != 0)
            return NULL;
        payload_data = (const char *) view.buf;
        payload_size = view.len;
        has_view = 1;
    }

    /* HOT PATH: copy into a native message so a failed simple or routed send
     * leaves the caller buffer unchanged. Do not replace this with a
     * move/borrow shortcut for perf-only loops. */
    if (zlink_msg_init_size (&part, (size_t) payload_size) != ZLINK_CONFIG_OK) {
        err = zlink_errno ();
        if (has_view)
            PyBuffer_Release (&view);
        if (err != 0)
            errno = err;
        PyErr_SetFromErrnoWithFilename (PyExc_OSError, NULL);
        return NULL;
    }
    if (payload_size > 0)
        memcpy (zlink_msg_data (&part), payload_data, (size_t) payload_size);

    Py_BEGIN_ALLOW_THREADS if (routing_id) rc = zlink_send_rid (
      handle, routing_id, &part, 1, (zlink_send_flags_t) flags, NULL, NULL);
    else rc = zlink_send (
      handle, &part, 1, (zlink_send_flags_t) flags, NULL, NULL);
    if (rc != ZLINK_SUBMIT_OK)
        err = zlink_errno ();
    Py_END_ALLOW_THREADS

      if (has_view) PyBuffer_Release (&view);
    if (rc == ZLINK_SUBMIT_OK)
        Py_RETURN_TRUE;
    if ((flags & ZLINK_DONTWAIT) && rc == ZLINK_SUBMIT_BACKPRESSURED)
        Py_RETURN_FALSE;
    raise_submit_error (rc, err);
    return NULL;
}

static int socket_send_op_add_message (socket_send_op_t *op, PyObject *payload)
{
    if (op->parts) {
        return PyList_Append (op->parts, payload);
    }
    if (!op->payload) {
        Py_INCREF (payload);
        op->payload = payload;
        return 0;
    }

    PyObject *parts = PyList_New (2);
    if (!parts)
        return -1;
    PyList_SET_ITEM (parts, 0, op->payload);
    Py_INCREF (payload);
    PyList_SET_ITEM (parts, 1, payload);
    op->payload = NULL;
    op->parts = parts;
    return 0;
}

static void socket_send_op_dealloc (socket_send_op_t *op)
{
    Py_XDECREF (op->payload);
    Py_XDECREF (op->parts);
    Py_TYPE (op)->tp_free ((PyObject *) op);
}

static PyObject *socket_send_op_message (socket_send_op_t *op, PyObject *payload)
{
    if (op->submitted)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, 0), NULL;
    if (socket_send_op_add_message (op, payload) != 0)
        return NULL;
    Py_INCREF (op);
    return (PyObject *) op;
}

static PyObject *socket_send_op_messages (socket_send_op_t *op, PyObject *args)
{
    Py_ssize_t count = PyTuple_GET_SIZE (args);
    if (op->submitted)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, 0), NULL;
    for (Py_ssize_t i = 0; i < count; ++i) {
        if (socket_send_op_add_message (op, PyTuple_GET_ITEM (args, i)) != 0)
            return NULL;
    }
    Py_INCREF (op);
    return (PyObject *) op;
}

static PyObject *socket_send_op_flags (socket_send_op_t *op, PyObject *flags)
{
    long value = 0;
    if (op->submitted)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, 0), NULL;
    value = PyLong_AsLong (flags);
    if (value == -1 && PyErr_Occurred ())
        return NULL;
    op->flags = (int) value;
    Py_INCREF (op);
    return (PyObject *) op;
}

static PyObject *socket_send_op_submit (socket_send_op_t *op, PyObject *Py_UNUSED (ignored))
{
    PyObject *payload = NULL;
    prepared_parts_t prepared;
    Py_ssize_t close_from = 0;
    int rc = ZLINK_SUBMIT_OK;
    int err = 0;

    if (op->submitted)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, 0), NULL;
    payload = op->parts ? op->parts : op->payload;
    if (!payload)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_ARGUMENT, 0), NULL;

    op->submitted = 1;
    if (!op->parts)
        return submit_single_part (op->handle, NULL, payload, op->flags);

    if (prepare_parts (payload, &prepared) != 0)
        return NULL;
    close_from = prepared.count;

    Py_BEGIN_ALLOW_THREADS rc = zlink_send (
      op->handle, prepared.parts, (size_t) prepared.count,
      (zlink_send_flags_t) op->flags, NULL, NULL);
    if (rc != ZLINK_SUBMIT_OK)
        err = zlink_errno ();
    Py_END_ALLOW_THREADS

      release_prepared_parts (&prepared, close_from);
    if (rc == ZLINK_SUBMIT_OK)
        Py_RETURN_TRUE;
    if ((op->flags & ZLINK_DONTWAIT) && rc == ZLINK_SUBMIT_BACKPRESSURED)
        Py_RETURN_FALSE;
    raise_submit_error (rc, err);
    return NULL;
}

static PyMethodDef socket_send_op_methods[] = {
  {"message", (PyCFunction) socket_send_op_message, METH_O, "Add one payload part."},
  {"messages", (PyCFunction) socket_send_op_messages, METH_VARARGS, "Add payload parts."},
  {"flags", (PyCFunction) socket_send_op_flags, METH_O, "Set send flags."},
  {"submit", (PyCFunction) socket_send_op_submit, METH_NOARGS, "Submit payload parts."},
  {NULL, NULL, 0, NULL},
};

static PyTypeObject socket_send_op_type = {
  PyVarObject_HEAD_INIT (NULL, 0).tp_name = "zlink._native._zlink_native.SocketSendOp",
  .tp_basicsize = sizeof (socket_send_op_t),
  .tp_dealloc = (destructor) socket_send_op_dealloc,
  .tp_flags = Py_TPFLAGS_DEFAULT,
  .tp_methods = socket_send_op_methods,
};

static PyObject *py_socket_send_op (PyObject *self, PyObject *handle_obj)
{
    unsigned long long handle_value = 0;
    socket_send_op_t *op = NULL;

    (void) self;
    handle_value = PyLong_AsUnsignedLongLong (handle_obj);
    if (handle_value == (unsigned long long) -1 && PyErr_Occurred ())
        return NULL;
    op = PyObject_New (socket_send_op_t, &socket_send_op_type);
    if (!op)
        return NULL;
    op->handle = (void *) (uintptr_t) handle_value;
    op->payload = NULL;
    op->parts = NULL;
    op->flags = 0;
    op->submitted = 0;
    return (PyObject *) op;
}

static int routed_send_op_add_message (routed_send_op_t *op, PyObject *payload)
{
    if (op->parts)
        return PyList_Append (op->parts, payload);
    if (!op->payload) {
        Py_INCREF (payload);
        op->payload = payload;
        return 0;
    }

    PyObject *parts = PyList_New (2);
    if (!parts)
        return -1;
    PyList_SET_ITEM (parts, 0, op->payload);
    Py_INCREF (payload);
    PyList_SET_ITEM (parts, 1, payload);
    op->payload = NULL;
    op->parts = parts;
    return 0;
}

static void routed_send_op_dealloc (routed_send_op_t *op)
{
    Py_XDECREF (op->payload);
    Py_XDECREF (op->parts);
    Py_TYPE (op)->tp_free ((PyObject *) op);
}

static PyObject *routed_send_op_message (routed_send_op_t *op, PyObject *payload)
{
    if (op->submitted)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, 0), NULL;
    if (routed_send_op_add_message (op, payload) != 0)
        return NULL;
    Py_INCREF (op);
    return (PyObject *) op;
}

static PyObject *routed_send_op_messages (routed_send_op_t *op, PyObject *args)
{
    Py_ssize_t count = PyTuple_GET_SIZE (args);
    if (op->submitted)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, 0), NULL;
    for (Py_ssize_t i = 0; i < count; ++i) {
        if (routed_send_op_add_message (op, PyTuple_GET_ITEM (args, i)) != 0)
            return NULL;
    }
    Py_INCREF (op);
    return (PyObject *) op;
}

static PyObject *routed_send_op_flags (routed_send_op_t *op, PyObject *flags)
{
    long value = 0;
    if (op->submitted)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, 0), NULL;
    value = PyLong_AsLong (flags);
    if (value == -1 && PyErr_Occurred ())
        return NULL;
    op->flags = (int) value;
    Py_INCREF (op);
    return (PyObject *) op;
}

static PyObject *routed_send_op_submit (routed_send_op_t *op, PyObject *Py_UNUSED (ignored))
{
    PyObject *payload = NULL;
    prepared_parts_t prepared;
    Py_ssize_t close_from = 0;
    int rc = ZLINK_SUBMIT_OK;
    int err = 0;

    if (op->submitted)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_STATE, 0), NULL;
    payload = op->parts ? op->parts : op->payload;
    if (!payload)
        return raise_submit_error (ZLINK_SUBMIT_INVALID_ARGUMENT, 0), NULL;

    op->submitted = 1;
    if (!op->parts)
        return submit_single_part (op->handle, &op->routing_id, payload, op->flags);

    if (prepare_parts (payload, &prepared) != 0)
        return NULL;
    close_from = prepared.count;

    Py_BEGIN_ALLOW_THREADS rc = zlink_send_rid (
      op->handle, &op->routing_id, prepared.parts, (size_t) prepared.count,
      (zlink_send_flags_t) op->flags, NULL, NULL);
    if (rc != ZLINK_SUBMIT_OK)
        err = zlink_errno ();
    Py_END_ALLOW_THREADS

      release_prepared_parts (&prepared, close_from);
    if (rc == ZLINK_SUBMIT_OK)
        Py_RETURN_TRUE;
    if ((op->flags & ZLINK_DONTWAIT) && rc == ZLINK_SUBMIT_BACKPRESSURED)
        Py_RETURN_FALSE;
    raise_submit_error (rc, err);
    return NULL;
}

static PyMethodDef routed_send_op_methods[] = {
  {"message", (PyCFunction) routed_send_op_message, METH_O, "Add one payload part."},
  {"messages", (PyCFunction) routed_send_op_messages, METH_VARARGS, "Add payload parts."},
  {"flags", (PyCFunction) routed_send_op_flags, METH_O, "Set send flags."},
  {"submit", (PyCFunction) routed_send_op_submit, METH_NOARGS, "Submit routed payload parts."},
  {NULL, NULL, 0, NULL},
};

static PyTypeObject routed_send_op_type = {
  PyVarObject_HEAD_INIT (NULL, 0).tp_name = "zlink._native._zlink_native.TargetSendOp",
  .tp_basicsize = sizeof (routed_send_op_t),
  .tp_dealloc = (destructor) routed_send_op_dealloc,
  .tp_flags = Py_TPFLAGS_DEFAULT,
  .tp_methods = routed_send_op_methods,
};

static PyObject *py_routed_send_op (PyObject *self, PyObject *args)
{
    unsigned long long handle_value = 0;
    PyObject *routing_id_obj = NULL;
    Py_buffer rid_view = {0};
    routed_send_op_t *op = NULL;

    (void) self;
    if (!PyArg_ParseTuple (args, "KO", &handle_value, &routing_id_obj))
        return NULL;
    op = PyObject_New (routed_send_op_t, &routed_send_op_type);
    if (!op)
        return NULL;
    op->handle = (void *) (uintptr_t) handle_value;
    op->payload = NULL;
    op->parts = NULL;
    op->flags = 0;
    op->submitted = 0;
    if (PyObject_GetBuffer (routing_id_obj, &rid_view, PyBUF_CONTIG_RO) != 0) {
        Py_DECREF (op);
        return NULL;
    }
    if (copy_routing_id (&rid_view, &op->routing_id) != 0) {
        PyBuffer_Release (&rid_view);
        Py_DECREF (op);
        return NULL;
    }
    PyBuffer_Release (&rid_view);
    return (PyObject *) op;
}

static PyObject *validated_topic_bytes (PyObject *topic)
{
    PyObject *topic_bytes = NULL;
    Py_buffer view = {0};

    if (PyUnicode_Check (topic)) {
        topic_bytes = PyUnicode_AsUTF8String (topic);
        if (!topic_bytes)
            return NULL;
    } else if (PyBytes_Check (topic)) {
        Py_INCREF (topic);
        topic_bytes = topic;
    } else {
        if (PyObject_GetBuffer (topic, &view, PyBUF_CONTIG_RO) != 0)
            return NULL;
        topic_bytes = PyBytes_FromStringAndSize ((const char *) view.buf, view.len);
        PyBuffer_Release (&view);
        if (!topic_bytes)
            return NULL;
    }

    if (memchr (PyBytes_AS_STRING (topic_bytes), '\0', (size_t) PyBytes_GET_SIZE (topic_bytes))) {
        Py_DECREF (topic_bytes);
        PyErr_SetString (PyExc_ValueError, "topic must not contain NUL bytes");
        return NULL;
    }
    return topic_bytes;
}

static PyObject *publish_payload_sync (void *handle, const char *topic,
                                       PyObject *payload, int multipart, int flags)
{
    prepared_parts_t prepared;
    int rc = ZLINK_SUBMIT_OK;
    int err = 0;

    if (!multipart) {
        Py_buffer view = {0};
        const char *payload_data = NULL;
        Py_ssize_t payload_size = 0;
        int has_view = 0;
        zlink_msg_t part;

        if (PyByteArray_Check (payload)) {
            payload_data = PyByteArray_AS_STRING (payload);
            payload_size = PyByteArray_GET_SIZE (payload);
        } else if (PyBytes_Check (payload)) {
            payload_data = PyBytes_AS_STRING (payload);
            payload_size = PyBytes_GET_SIZE (payload);
        } else {
            if (PyObject_GetBuffer (payload, &view, PyBUF_CONTIG_RO) != 0)
                return NULL;
            payload_data = (const char *) view.buf;
            payload_size = view.len;
            has_view = 1;
        }
        /* HOT PATH: copy the caller buffer into a native message so a failed
         * publish leaves the Python payload unchanged. Do not replace this
         * with a move/borrow shortcut for perf-only loops. */
        if (zlink_msg_init_size (&part, (size_t) payload_size) != ZLINK_CONFIG_OK) {
            err = zlink_errno ();
            if (has_view)
                PyBuffer_Release (&view);
            if (err != 0)
                errno = err;
            PyErr_SetFromErrnoWithFilename (PyExc_OSError, NULL);
            return NULL;
        }
        if (payload_size > 0)
            memcpy (zlink_msg_data (&part), payload_data, (size_t) payload_size);

        Py_BEGIN_ALLOW_THREADS rc = zlink_publish (
          handle, topic, &part, 1, (zlink_send_flags_t) flags);
        if (rc != ZLINK_SUBMIT_OK)
            err = zlink_errno ();
        Py_END_ALLOW_THREADS

        if (has_view)
            PyBuffer_Release (&view);
        goto project_result;
    }

    /* Buffer exporters may reenter Python. Hold every staged part while
     * preparing native storage, even if the caller changes its list. */
    PyObject *parts = PyList_AsTuple (payload);
    if (!parts)
        return NULL;
    int prepared_ok = prepare_parts (parts, &prepared);
    Py_DECREF (parts);
    if (prepared_ok != 0)
        return NULL;

    Py_BEGIN_ALLOW_THREADS rc = zlink_publish (
      handle, topic, prepared.parts, (size_t) prepared.count,
      (zlink_send_flags_t) flags);
    if (rc != ZLINK_SUBMIT_OK)
        err = zlink_errno ();
    Py_END_ALLOW_THREADS

    release_prepared_parts (&prepared, prepared.count);
project_result:
    if (rc == ZLINK_SUBMIT_OK)
        Py_RETURN_NONE;
    if ((flags & ZLINK_DONTWAIT) && rc == ZLINK_SUBMIT_BACKPRESSURED)
        err = EAGAIN;
    raise_submit_error (rc, err);
    return NULL;
}

static PyObject *py_publish_payload_sync (PyObject *self, PyObject *const *args,
                                          Py_ssize_t nargs)
{
    (void) self;
    if (nargs != 5) {
        PyErr_SetString (PyExc_TypeError, "publish_payload_sync takes five arguments");
        return NULL;
    }
    unsigned long long handle = PyLong_AsUnsignedLongLongMask (args[0]);
    if (handle == (unsigned long long) -1 && PyErr_Occurred ())
        return NULL;
    PyObject *topic_bytes = validated_topic_bytes (args[1]);
    if (!topic_bytes)
        return NULL;
    long flags = PyLong_AsLong (args[4]);
    PyObject *result = NULL;
    if (flags != -1 || !PyErr_Occurred ())
        result = publish_payload_sync ((void *) (uintptr_t) handle,
                                       PyBytes_AS_STRING (topic_bytes), args[2],
                                       args[3] == Py_True, (int) flags);
    Py_DECREF (topic_bytes);
    return result;
}

static void close_received_parts (received_parts_t *received)
{
    if (!received)
        return;
    if (received->parts) {
        for (Py_ssize_t i = 0; i < received->count; ++i)
            zlink_msg_close (&received->parts[i]);
        if (received->parts != received->inline_parts)
            free (received->parts);
    }
    received->parts = NULL;
    received->count = 0;
    received->capacity = 0;
}

static int ensure_received_capacity (received_parts_t *received, size_t required)
{
    if (required == 0)
        required = 1;
    if (required > (size_t) PY_SSIZE_T_MAX) {
        errno = EOVERFLOW;
        return -1;
    }
    if ((size_t) received->capacity >= required)
        return 0;
    if (received->capacity == 0 && required <= RECEIVED_INLINE_PARTS) {
        received->parts = received->inline_parts;
        received->capacity = RECEIVED_INLINE_PARTS;
        return 0;
    }
    zlink_msg_t *next = received->parts == received->inline_parts
                          ? malloc (required * sizeof (zlink_msg_t))
                          : realloc (received->parts, required * sizeof (zlink_msg_t));
    if (!next)
        return -1;
    received->parts = next;
    received->capacity = (Py_ssize_t) required;
    return 0;
}

static int grow_received_capacity_for_retry (received_parts_t *received,
                                             size_t required)
{
    if (required <= (size_t) received->capacity) {
        errno = EPROTO;
        return -1;
    }
    return ensure_received_capacity (received, required);
}

static PyObject *py_send_parts (PyObject *self, PyObject *args)
{
    unsigned long long handle_value = 0;
    PyObject *payload = NULL;
    int flags = 0;
    prepared_parts_t prepared;
    int rc = ZLINK_SUBMIT_OK;
    int err = 0;
    Py_ssize_t close_from = 0;

    (void) self;
    if (!PyArg_ParseTuple (args, "KOi", &handle_value, &payload, &flags))
        return NULL;
    if (prepare_parts (payload, &prepared) != 0)
        return NULL;
    close_from = prepared.count;

    void *handle = (void *) (uintptr_t) handle_value;
    Py_BEGIN_ALLOW_THREADS rc = zlink_send (
      handle, prepared.parts, (size_t) prepared.count,
      (zlink_send_flags_t) flags, NULL, NULL);
    if (rc != ZLINK_SUBMIT_OK)
        err = zlink_errno ();
    Py_END_ALLOW_THREADS

      release_prepared_parts (&prepared, close_from);
    return result_tuple (rc, err);
}

static int copy_routing_id (Py_buffer *view, zlink_routing_id_t *rid)
{
    if (view->len <= 0 || view->len > 255) {
        PyErr_SetString (PyExc_ValueError, "routing_id length must be between 1 and 255");
        return -1;
    }
    rid->size = (uint8_t) view->len;
    memcpy (rid->data, view->buf, (size_t) view->len);
    return 0;
}

static PyObject *py_send_parts_rid (PyObject *self, PyObject *args)
{
    unsigned long long handle_value = 0;
    PyObject *routing_id_obj = NULL;
    PyObject *payload = NULL;
    int flags = 0;
    Py_buffer rid_view = {0};
    zlink_routing_id_t rid;
    prepared_parts_t prepared;
    int rc = ZLINK_SUBMIT_OK;
    int err = 0;
    Py_ssize_t close_from = 0;

    (void) self;
    if (!PyArg_ParseTuple (args, "KOOi", &handle_value, &routing_id_obj, &payload, &flags))
        return NULL;
    if (PyObject_GetBuffer (routing_id_obj, &rid_view, PyBUF_CONTIG_RO) != 0)
        return NULL;
    if (copy_routing_id (&rid_view, &rid) != 0) {
        PyBuffer_Release (&rid_view);
        return NULL;
    }
    PyBuffer_Release (&rid_view);
    if (prepare_parts (payload, &prepared) != 0)
        return NULL;
    close_from = prepared.count;

    void *handle = (void *) (uintptr_t) handle_value;
    Py_BEGIN_ALLOW_THREADS rc = zlink_send_rid (
      handle, &rid, prepared.parts, (size_t) prepared.count,
      (zlink_send_flags_t) flags, NULL, NULL);
    if (rc != ZLINK_SUBMIT_OK)
        err = zlink_errno ();
    Py_END_ALLOW_THREADS

      release_prepared_parts (&prepared, close_from);
    return result_tuple (rc, err);
}

static PyObject *py_publish_parts (PyObject *self, PyObject *args)
{
    unsigned long long handle_value = 0;
    const char *topic = NULL;
    Py_ssize_t topic_len = 0;
    PyObject *payload = NULL;
    int flags = 0;
    prepared_parts_t prepared;
    int rc = ZLINK_SUBMIT_OK;
    int err = 0;
    Py_ssize_t close_from = 0;

    (void) self;
    if (!PyArg_ParseTuple (args, "Ky#Oi", &handle_value, &topic, &topic_len, &payload, &flags))
        return NULL;
    if (prepare_parts (payload, &prepared) != 0)
        return NULL;
    close_from = prepared.count;

    void *handle = (void *) (uintptr_t) handle_value;
    const int release_gil = (flags & ZLINK_DONTWAIT) == 0;
    PyThreadState *_save = NULL;
    if (release_gil)
        _save = PyEval_SaveThread ();
    rc = zlink_publish (handle, topic, prepared.parts, (size_t) prepared.count,
                        (zlink_send_flags_t) flags);
    if (rc != ZLINK_SUBMIT_OK)
        err = zlink_errno ();
    if (release_gil)
        PyEval_RestoreThread (_save);

    release_prepared_parts (&prepared, close_from);
    return result_tuple (rc, err);
}


typedef struct {
    zlink_routing_id_t routing;
    zlink_reply_token_t token;
    uint64_t generation;
} received_metadata_t;

/* Read exactly one record. Copy Core's borrowed metadata before another receive. */
static int receive_record (void *handle, int flags, int router,
                           zlink_msg_t *parts, size_t capacity, size_t *count,
                           received_metadata_t *metadata, int *err)
{
    const zlink_routing_id_t *source = NULL;
    int rc = router
      ? zlink_router_recv (handle, &source, &metadata->token, parts, capacity,
                           count, (zlink_recv_flags_t) flags)
      : zlink_recv (handle, &source, parts, capacity, count,
                    (zlink_recv_flags_t) flags);
    *err = rc == ZLINK_RECV_OK ? 0 : zlink_errno ();
    if (rc == ZLINK_RECV_OK) {
        if (*count == 0 || *count > capacity) {
            *err = EPROTO;
            return ZLINK_RECV_INTERNAL_ERROR;
        }
        if (source)
            metadata->routing = *source;
        if (router)
            metadata->generation = zlink_router_recv_route_generation (handle);
    }
    return rc;
}

static PyObject *received_routing_bytes (const received_metadata_t *metadata)
{
    return metadata->routing.size
      ? PyBytes_FromStringAndSize ((const char *) metadata->routing.data,
                                   metadata->routing.size)
      : Py_NewRef (Py_None);
}

static int receive_parts (void *handle, int flags, int router,
                          received_parts_t *received, received_metadata_t *metadata,
                          int *err)
{
    int rc;
    const int release_gil = (flags & ZLINK_DONTWAIT) == 0;
    PyThreadState *thread = release_gil ? PyEval_SaveThread () : NULL;
    while (1) {
        size_t count = 0;
        rc = receive_record (handle, flags, router, received->parts,
                             (size_t) received->capacity, &count, metadata, err);
        if (rc != ZLINK_RECV_BUFFER_TOO_SMALL) {
            if (rc == ZLINK_RECV_OK)
                received->count = (Py_ssize_t) count;
            break;
        }
        if (grow_received_capacity_for_retry (received, count) != 0) {
            *err = errno;
            rc = ZLINK_RECV_INTERNAL_ERROR;
            break;
        }
    }
    if (release_gil)
        PyEval_RestoreThread (thread);
    return rc;
}

static int recv_owner (unsigned long long handle, int flags,
                       int *result, int *internal_errno,
                       PyObject **owner, PyObject **routing)
{
    received_parts_t received = {0};
    received_metadata_t metadata = {0};
    ensure_received_capacity (&received, RECEIVED_INLINE_PARTS);
    *result = receive_parts ((void *) (uintptr_t) handle, flags, 0, &received,
                             &metadata, internal_errno);
    if (*result == ZLINK_RECV_OK)
        *owner = build_native_parts_owner (&received);
    close_received_parts (&received);
    if (*result != ZLINK_RECV_OK)
        return 0;
    if (!*owner)
        return -1;
    *routing = received_routing_bytes (&metadata);
    if (!*routing) {
        Py_CLEAR (*owner);
        return -1;
    }
    return 0;
}

static PyObject *py_recv_owner (PyObject *self, PyObject *args)
{
    unsigned long long handle;
    int flags, rc, err;
    PyObject *owner = NULL, *routing = NULL;
    (void) self;
    if (!PyArg_ParseTuple (args, "Ki", &handle, &flags)
        || recv_owner (handle, flags, &rc, &err, &owner, &routing) < 0)
        return NULL;
    if ((flags & ZLINK_DONTWAIT) && is_recv_no_data_result (rc))
        Py_RETURN_FALSE;
    if (rc != ZLINK_RECV_OK)
        return Py_BuildValue ("iiOO", rc, err, Py_None, Py_None);
    return Py_BuildValue ("iiNN", rc, err, routing, owner);
}

static PyObject *router_recv_owner (unsigned long long handle, int flags)
{
    received_parts_t received = {0};
    received_metadata_t metadata = {0};
    ensure_received_capacity (&received, RECEIVED_INLINE_PARTS);
    int err;
    int rc = receive_parts ((void *) (uintptr_t) handle, flags, 1, &received,
                            &metadata, &err);
    if (rc != ZLINK_RECV_OK) {
        close_received_parts (&received);
        if ((flags & ZLINK_DONTWAIT) && is_recv_no_data_result (rc))
            Py_RETURN_FALSE;
        return Py_BuildValue ("iiOOOO", rc, err, Py_None, Py_None, Py_None, Py_None);
    }

    PyObject *owner = build_native_parts_owner (&received);
    close_received_parts (&received);
    if (!owner)
        return NULL;
    PyObject *routing = received_routing_bytes (&metadata);
    if (!routing) {
        Py_DECREF (owner);
        return NULL;
    }
    return Py_BuildValue ("iiNKNK", rc, err, routing,
                          (unsigned long long) metadata.token, owner,
                          (unsigned long long) metadata.generation);
}

static PyObject *py_router_recv_owner (PyObject *self, PyObject *args)
{
    unsigned long long handle;
    int flags;
    (void) self;
    if (!PyArg_ParseTuple (args, "Ki", &handle, &flags))
        return NULL;
    return router_recv_owner (handle, flags);
}

static PyObject *call_topic_receive_helper (unsigned long long handle_value,
                                            int flags)
{
    char topic[256];
    PyObject *module = PyImport_ImportModule ("zlink._runtime.sockets.socket_base");
    PyObject *helper = NULL;
    PyObject *topic_view = NULL;
    PyObject *result = NULL;
    if (!module)
        return NULL;
    helper = PyObject_GetAttrString (module, "_receive_subscribe_owner");
    Py_DECREF (module);
    if (!helper)
        return NULL;
    topic_view = PyMemoryView_FromMemory (topic, (Py_ssize_t) sizeof (topic),
                                          PyBUF_WRITE);
    if (!topic_view) {
        Py_DECREF (helper);
        return NULL;
    }
    result = PyObject_CallFunction (helper, "KiO", handle_value,
                                    flags, topic_view);
    Py_DECREF (topic_view);
    Py_DECREF (helper);
    return result;
}

static PyObject *subscribe_owner (unsigned long long handle_value, int flags)
{
    int rc = ZLINK_RECV_OK;
    int err = 0;
    zlink_routing_id_t routing_copy;
    int has_routing = 0;
    char topic[256];
    size_t topic_len = 0;
    received_parts_t received = {0};
    size_t part_count = 0;
    int use_topic_helper = 0;
    int retry_failed = 0;

    memset (&routing_copy, 0, sizeof (routing_copy));
    memset (topic, 0, sizeof (topic));
    if (ensure_received_capacity (&received, RECEIVED_INLINE_PARTS) != 0) {
        PyErr_NoMemory ();
        return NULL;
    }

    void *handle = (void *) (uintptr_t) handle_value;
    const int release_gil = (flags & ZLINK_DONTWAIT) == 0;
    PyThreadState *_save = NULL;
    if (release_gil)
        _save = PyEval_SaveThread ();
    while (1) {
        const zlink_routing_id_t *source_rid = NULL;
        part_count = 0;
        rc = zlink_subscribe (handle, &source_rid, topic, sizeof (topic),
                              &topic_len, received.parts,
                              (size_t) received.capacity, &part_count,
                              (zlink_recv_flags_t) flags);
        if (rc == ZLINK_RECV_BUFFER_TOO_SMALL) {
            if (topic_len > sizeof (topic)) {
                use_topic_helper = 1;
                break;
            }
            if (grow_received_capacity_for_retry (&received, part_count) != 0) {
                err = errno;
                rc = ZLINK_RECV_INTERNAL_ERROR;
                retry_failed = 1;
                break;
            }
            continue;
        }
        if (rc == ZLINK_RECV_OK && source_rid && source_rid->size > 0) {
            routing_copy = *source_rid;
            has_routing = 1;
        }
        break;
    }
    if (release_gil)
        PyEval_RestoreThread (_save);

    if (use_topic_helper) {
        close_received_parts (&received);
        return call_topic_receive_helper (handle_value, flags);
    }
    if (rc != ZLINK_RECV_OK) {
        if (!retry_failed)
            err = zlink_errno ();
        close_received_parts (&received);
        if ((flags & ZLINK_DONTWAIT) && is_recv_no_data_result (rc))
            Py_RETURN_FALSE;
        Py_INCREF (Py_None);
        Py_INCREF (Py_None);
        Py_INCREF (Py_None);
        return Py_BuildValue ("iiNNN", rc, err, Py_None, Py_None, Py_None);
    }
    if (part_count == 0 || part_count > (size_t) received.capacity
        || topic_len > sizeof (topic)) {
        err = EPROTO;
        rc = ZLINK_RECV_INTERNAL_ERROR;
        close_received_parts (&received);
        Py_INCREF (Py_None);
        Py_INCREF (Py_None);
        Py_INCREF (Py_None);
        return Py_BuildValue ("iiNNN", rc, err, Py_None, Py_None, Py_None);
    }

    received.count = (Py_ssize_t) part_count;
    PyObject *topic_obj = PyBytes_FromStringAndSize (topic, (Py_ssize_t) topic_len);
    PyObject *owner_obj = build_native_parts_owner (&received);
    PyObject *routing_obj = Py_None;
    if (!topic_obj || !owner_obj) {
        Py_XDECREF (topic_obj);
        Py_XDECREF (owner_obj);
        close_received_parts (&received);
        return NULL;
    }
    if (has_routing) {
        routing_obj = PyBytes_FromStringAndSize (
          (const char *) routing_copy.data, (Py_ssize_t) routing_copy.size);
        if (!routing_obj) {
            Py_DECREF (topic_obj);
            Py_DECREF (owner_obj);
            return NULL;
        }
    } else {
        Py_INCREF (Py_None);
    }
    return Py_BuildValue ("iiNNN", rc, err, routing_obj, topic_obj, owner_obj);
}

static PyObject *py_subscribe_owner (PyObject *self, PyObject *args)
{
    unsigned long long handle;
    int flags;
    (void) self;
    if (!PyArg_ParseTuple (args, "Ki", &handle, &flags))
        return NULL;
    return subscribe_owner (handle, flags);
}

/* Single-message storage operations. No socket call or multipart staging lives
 * here; Python retains the storage and the existing completion owner. */
static PyObject *py_msg_init_buffer (PyObject *self, PyObject *args)
{
    Py_buffer destination, source;
    int rc, err;
    (void) self;
    if (!PyArg_ParseTuple (args, "w*y*", &destination, &source))
        return NULL;
    if (destination.len != sizeof (zlink_msg_t)) {
        PyBuffer_Release (&source);
        PyBuffer_Release (&destination);
        PyErr_SetString (PyExc_ValueError, "invalid native message storage");
        return NULL;
    }
    zlink_msg_t *msg = (zlink_msg_t *) destination.buf;
    rc = zlink_msg_init_size (msg, (size_t) source.len);
    err = rc == 0 ? 0 : zlink_errno ();
    if (rc == 0 && source.len)
        memcpy (zlink_msg_data (msg), source.buf, (size_t) source.len);
    PyBuffer_Release (&source);
    PyBuffer_Release (&destination);
    return result_tuple (rc, err);
}

static PyObject *py_msg_clone (PyObject *self, PyObject *args)
{
    Py_buffer destination, source;
    int rc, err;
    (void) self;
    if (!PyArg_ParseTuple (args, "w*y*", &destination, &source))
        return NULL;
    if (destination.len != sizeof (zlink_msg_t)
        || source.len != sizeof (zlink_msg_t)) {
        PyBuffer_Release (&source);
        PyBuffer_Release (&destination);
        PyErr_SetString (PyExc_ValueError, "invalid native message storage");
        return NULL;
    }
    zlink_msg_t *msg = (zlink_msg_t *) destination.buf;
    rc = init_cloned_message (msg, (zlink_msg_t *) source.buf, &err);
    PyBuffer_Release (&source);
    PyBuffer_Release (&destination);
    return result_tuple (rc, err);
}

static PyObject *py_msg_bytes (PyObject *self, PyObject *arg)
{
    Py_buffer source;
    (void) self;
    if (PyObject_GetBuffer (arg, &source, PyBUF_SIMPLE) != 0)
        return NULL;
    if (source.len != sizeof (zlink_msg_t)) {
        PyBuffer_Release (&source);
        PyErr_SetString (PyExc_ValueError, "invalid native message storage");
        return NULL;
    }
    zlink_msg_t *msg = (zlink_msg_t *) source.buf;
    PyObject *result = PyBytes_FromStringAndSize (
      zlink_msg_data (msg), (Py_ssize_t) zlink_msg_size (msg));
    PyBuffer_Release (&source);
    return result;
}

static PyObject *py_msg_size (PyObject *self, PyObject *arg)
{
    Py_buffer source;
    (void) self;
    if (PyObject_GetBuffer (arg, &source, PyBUF_SIMPLE) != 0)
        return NULL;
    if (source.len != sizeof (zlink_msg_t)) {
        PyBuffer_Release (&source);
        PyErr_SetString (PyExc_ValueError, "invalid native message storage");
        return NULL;
    }
    size_t size = zlink_msg_size ((zlink_msg_t *) source.buf);
    PyBuffer_Release (&source);
    return PyLong_FromSize_t (size);
}

/* Each entry embeds its phase. Native and Python callers use the same word. */
#ifdef _MSC_VER
#include <intrin.h>
typedef volatile __int64 phase_t;
static uint64_t phase_load (phase_t *word)
{
    return _InterlockedCompareExchange64 (word, 0, 0);
}
static int phase_cas (phase_t *word, uint64_t old, uint64_t next)
{
    return (uint64_t) _InterlockedCompareExchange64 (word, next, old) == old;
}
#else
#include <stdatomic.h>
typedef _Atomic uint64_t phase_t;
_Static_assert (ATOMIC_LLONG_LOCK_FREE == 2, "requires lock-free 64-bit atomics");
static uint64_t phase_load (phase_t *word)
{
    return atomic_load (word);
}
static int phase_cas (phase_t *word, uint64_t old, uint64_t next)
{
    return atomic_compare_exchange_strong (word, &old, next);
}
#endif

typedef struct
{
    PyObject_HEAD phase_t phase;
} atomic_word_t;

static PyObject *word_new (PyTypeObject *type, PyObject *args, PyObject *kwargs)
{
    atomic_word_t *word = (atomic_word_t *) type->tp_alloc (type, 0);
#ifndef _MSC_VER
    if (word)
        atomic_init (&word->phase, 0);
#endif
    return (PyObject *) word;
}

static PyObject *word_load (atomic_word_t *word, PyObject *unused)
{
    return PyLong_FromUnsignedLongLong (phase_load (&word->phase));
}

static PyObject *word_cas (atomic_word_t *word, PyObject *const *args, Py_ssize_t n)
{
    if (n != 2) {
        PyErr_SetString (PyExc_TypeError, "cas expects two integers");
        return NULL;
    }
    uint64_t old = PyLong_AsUnsignedLongLong (args[0]);
    uint64_t next = PyLong_AsUnsignedLongLong (args[1]);
    if (PyErr_Occurred ())
        return NULL;
    return PyBool_FromLong (phase_cas (&word->phase, old, next));
}

static PyMethodDef word_methods[] = {
  {"load", (PyCFunction) word_load, METH_NOARGS, NULL},
  {"cas", (PyCFunction) (void (*) (void)) word_cas, METH_FASTCALL, NULL},
  {NULL}};

static PyTypeObject word_type = {
  PyVarObject_HEAD_INIT (NULL, 0).tp_name = "zlink._native._zlink_native.AtomicWord",
  .tp_basicsize = sizeof (atomic_word_t), .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE,
  .tp_methods = word_methods, .tp_new = word_new};

#include "hotpath.h"

static PyObject *py_core_errno_address (PyObject *self, PyObject *Py_UNUSED (ignored))
{
    (void) self;
    return PyLong_FromVoidPtr ((void *) (uintptr_t) &zlink_errno);
}

static PyObject *py_core_library_path (PyObject *self, PyObject *Py_UNUSED (ignored))
{
    (void) self;
#ifdef _WIN32
    HMODULE module = NULL;
    if (!GetModuleHandleExW (GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS
                               | GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT,
                             (LPCWSTR) (uintptr_t) &zlink_errno, &module)
        || !module)
        Py_RETURN_NONE;
    DWORD capacity = MAX_PATH;
    for (;;) {
        wchar_t *buffer = PyMem_Malloc ((size_t) capacity * sizeof (wchar_t));
        if (!buffer)
            return PyErr_NoMemory ();
        DWORD length = GetModuleFileNameW (module, buffer, capacity);
        if (length == 0) {
            PyMem_Free (buffer);
            Py_RETURN_NONE;
        }
        if (length < capacity) {
            PyObject *result = PyUnicode_FromWideChar (buffer, (Py_ssize_t) length);
            PyMem_Free (buffer);
            return result;
        }
        PyMem_Free (buffer);
        if (capacity >= 32768)
            Py_RETURN_NONE;
        capacity *= 2;
    }
#else
    Dl_info info;
    if (dladdr ((const void *) (uintptr_t) &zlink_errno, &info) == 0
        || !info.dli_fname || !info.dli_fname[0])
        Py_RETURN_NONE;
    return PyUnicode_DecodeFSDefault (info.dli_fname);
#endif
}

static PyMethodDef zlink_native_methods[] = {
  {"core_errno_address", py_core_errno_address, METH_NOARGS,
   "Return the address of zlink_errno linked by _zlink_native."},
  {"core_library_path", py_core_library_path, METH_NOARGS,
   "Return the path of the Core library linked by _zlink_native."},
  {"message_data", py_message_data, METH_O, "Build the writable Message payload view."},
  {"msg_size", py_msg_size, METH_O, "Read the size of one native message."},
  {"msg_close", py_msg_close, METH_O, "Close one native message."},
  {"install_message_methods", py_install_message_methods, METH_O, "Install the native Message.close."},
  {"install_stream_packet_methods", py_install_stream_packet_methods, METH_O, "Install the native StreamPacket receive lifecycle."},
  {"stream_recv_packet", py_stream_recv_packet, METH_VARARGS, "Receive one STREAM packet."},
  {"stage_send_parts", py_stage_send_parts, METH_O, "Retain native parts for a backpressured SEND."},
  {"start_request", py_start_request, METH_VARARGS, "Materialize, register and submit one managed request."},
  {"completion_messages", py_completion_messages, METH_VARARGS, "Clone completion payload into independent Messages."},
  {"bind_completion_io", py_bind_completion_io, METH_VARARGS, "Verify direct Core completion symbols."},
  {"install_owner_methods", py_install_owner_methods, METH_O, "Install the native completion drain loop."},
  {"install_request_op", py_install_request_op, METH_O, "Install the native request builder submit."},
  {"timeout_to_ms", py_timeout_to_ms, METH_O, "Convert a request timeout in seconds to milliseconds."},
  {"consume_submitted_messages", (PyCFunction) (void (*)(void)) py_consume_submitted_messages,
   METH_VARARGS | METH_KEYWORDS, "Close caller Message parts after Core took them."},
  {"bind_recv_types", py_bind_recv_types, METH_VARARGS, "Register the receive wrapper classes."},
  {"router_recv_into", py_router_recv_into, METH_VARARGS, "Receive routing and reply metadata into public storage."},
  {"subscribe_into", py_subscribe_into, METH_VARARGS, "Receive a topic into public storage."},
  {"install_entry_methods", py_install_entry_methods, METH_VARARGS, "Install native completion entry operations."},
  {"materialize_parts", py_materialize_parts, METH_VARARGS, "Build independently owned native parts."},
  {"managed_send_op", (PyCFunction) (void (*)(void)) py_managed_send_op,
   METH_FASTCALL, "Create a native managed send builder."},
  {"managed_reply_op", (PyCFunction) (void (*)(void)) py_managed_reply_op,
   METH_FASTCALL, "Create a native ROUTER reply builder."},
  {"submit_payload_sync", py_submit_payload_sync, METH_VARARGS,
   "Build and submit native parts in one blocking call."},
  {"submit_storage", py_submit_storage, METH_VARARGS, "Submit stable native part storage."},
  {"build_received_parts", py_build_received_parts, METH_VARARGS, "Build fresh received message wrappers."},
  {"msg_init_buffer", py_msg_init_buffer, METH_VARARGS, "Initialize one copied message."},
  {"msg_clone", py_msg_clone, METH_VARARGS, "Initialize one shared native clone."},
  {"msg_bytes", py_msg_bytes, METH_O, "Copy one message into Python bytes."},
  {"socket_send_op", py_socket_send_op, METH_O, "Create a native simple socket send builder."},
  {"routed_send_op", py_routed_send_op, METH_VARARGS,
   "Create a native routed socket send builder."},
  {"publish_payload_sync", (PyCFunction) (void (*)(void)) py_publish_payload_sync,
   METH_FASTCALL, "Submit payload staged by PublishOp."},
  {"send_parts", py_send_parts, METH_VARARGS,
   "Submit multipart payload parts through zlink_send."},
  {"send_parts_rid", py_send_parts_rid, METH_VARARGS,
   "Submit routed multipart payload parts through zlink_send_rid."},
  {"publish_parts", py_publish_parts, METH_VARARGS,
   "Submit topic multipart payload parts through zlink_publish."},
  {"recv_batch", py_recv_batch, METH_VARARGS, "Receive a bounded batch of whole messages."},
  {"send_batch", py_send_batch, METH_VARARGS, "Submit a batch of whole messages."},
  {"recv_owner", py_recv_owner, METH_VARARGS,
   "Receive multipart payload parts as a native owner."},
  {"router_recv_owner", py_router_recv_owner, METH_VARARGS,
   "Receive routed multipart payload parts as a native owner."},
  {"subscribe_owner", py_subscribe_owner, METH_VARARGS,
   "Receive topic multipart payload parts through the shared receiver."},
  {NULL, NULL, 0, NULL},
};

static struct PyModuleDef zlink_native_module = {
  PyModuleDef_HEAD_INIT, "_zlink_native", "Private native bridge for zlink Python hot paths.", -1,
  zlink_native_methods,
};

PyMODINIT_FUNC PyInit__zlink_native (void)
{
    PyObject *module = NULL;
    if (PyType_Ready (&staged_parts_type) < 0
        || PyType_Ready (&retained_request_parts_type) < 0)
        return NULL;
    if (PyType_Ready (&managed_send_op_type) < 0)
        return NULL;
    if (PyType_Ready (&managed_reply_op_type) < 0)
        return NULL;
    if (PyType_Ready (&socket_send_op_type) < 0)
        return NULL;
    if (PyType_Ready (&routed_send_op_type) < 0)
        return NULL;
    if (PyType_Ready (&native_parts_owner_type) < 0)
        return NULL;
    if (PyType_Ready (&received_part_base_type) < 0)
        return NULL;
    /* Plain object layout: keep object.__new__ valid for subclasses. */
    socket_recv_mixin_type.tp_new = PyBaseObject_Type.tp_new;
    socket_send_mixin_type.tp_new = PyBaseObject_Type.tp_new;
    if (PyType_Ready (&socket_recv_mixin_type) < 0)
        return NULL;
    if (PyType_Ready (&socket_send_mixin_type) < 0)
        return NULL;
    module = PyModule_Create (&zlink_native_module);
    if (!module)
        return NULL;
    if (PyType_Ready (&word_type) < 0
        || PyModule_AddObject (module, "AtomicWord", Py_NewRef (&word_type)) < 0
        || init_hotpath_names () < 0) {
        Py_DECREF (module);
        return NULL;
    }
    Py_INCREF (&socket_send_op_type);
    if (PyModule_AddObject (module, "SocketSendOp", (PyObject *) &socket_send_op_type) != 0) {
        Py_DECREF (&socket_send_op_type);
        Py_DECREF (module);
        return NULL;
    }
    Py_INCREF (&routed_send_op_type);
    if (PyModule_AddObject (module, "TargetSendOp", (PyObject *) &routed_send_op_type) != 0) {
        Py_DECREF (&routed_send_op_type);
        Py_DECREF (module);
        return NULL;
    }
    Py_INCREF (&native_parts_owner_type);
    if (PyModule_AddObject (module, "NativeReceivedPartsOwner",
                            (PyObject *) &native_parts_owner_type)
        != 0) {
        Py_DECREF (&native_parts_owner_type);
        Py_DECREF (module);
        return NULL;
    }
    Py_INCREF (&socket_recv_mixin_type);
    if (PyModule_AddObject (module, "SocketRecvMixin",
                            (PyObject *) &socket_recv_mixin_type) != 0) {
        Py_DECREF (&socket_recv_mixin_type);
        Py_DECREF (module);
        return NULL;
    }
    Py_INCREF (&socket_send_mixin_type);
    if (PyModule_AddObject (module, "SocketSendMixin",
                            (PyObject *) &socket_send_mixin_type) != 0) {
        Py_DECREF (&socket_send_mixin_type);
        Py_DECREF (module);
        return NULL;
    }
    Py_INCREF (&received_part_base_type);
    if (PyModule_AddObject (module, "ReceivedPartBase",
                            (PyObject *) &received_part_base_type) != 0) {
        Py_DECREF (&received_part_base_type);
        Py_DECREF (module);
        return NULL;
    }
    return module;
}
