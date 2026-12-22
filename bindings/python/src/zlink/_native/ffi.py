# SPDX-License-Identifier: MPL-2.0

import ctypes
import os
from enum import IntEnum

from ._native_loader import load_native_library

try:
    from . import _zlink_native as _native_extension
except ImportError:  # Extension-free installations retain the ctypes path.
    _native_extension = None


class ContextOption(IntEnum):
    """Raw native context option codes used by the runtime."""
    IO_THREADS = 1
    MAX_SOCKETS = 2
    SOCKET_LIMIT = 3
    THREAD_PRIORITY = 22
    THREAD_SCHED_POLICY = 4
    MSG_T_SIZE = 6
    THREAD_AFFINITY_CPU_ADD = 7
    THREAD_AFFINITY_CPU_REMOVE = 8
    THREAD_NAME_PREFIX = 9
    CTX_OPT_BLOCKY = 10
    AUTO_HWM_ENABLE = 12
    AUTO_HWM_RECALC_DEBOUNCE_MS = 14
    AUTO_HWM_PROFILE = 17
    AUTO_HWM_MEMORY_LIMIT_BYTES = 19
    AUTO_HWM_CORE_BUDGET_BYTES = 21


class ZlinkMsg(ctypes.Union):
    """The opaque 64-byte ``zlink_msg_t`` storage used by Core."""

    _fields_ = [
        ("_", ctypes.c_ubyte * 64),
        ("_align", ctypes.c_void_p),
    ]


class ZlinkRoutingId(ctypes.Structure):
    _fields_ = [("size", ctypes.c_uint8), ("data", ctypes.c_uint8 * 255)]


class ZlinkRouterRoute(ctypes.Structure):
    _fields_ = [("rid", ZlinkRoutingId), ("route_generation", ctypes.c_uint64)]


# Completion constants and layout mirror ``core/include/zlink/socket/api.h``.
ZLINK_SEND_ADMITTED = 0
ZLINK_SEND_NOT_FOUND = 801
ZLINK_SEND_NOT_CONNECTED = 802
ZLINK_SEND_TIMED_OUT = 803
ZLINK_COMPLETION_SEND = 1
ZLINK_COMPLETION_REQUEST = 2
ZLINK_COMPLETION_WRITABLE = 3


class ZlinkCompletion(ctypes.Structure):
    _fields_ = [
        ("struct_size", ctypes.c_uint32),
        ("kind", ctypes.c_int),
        ("completion_id", ctypes.c_uint64),
        ("user_context", ctypes.c_void_p),
        ("peer_rid", ZlinkRoutingId),
        ("send_result", ctypes.c_int),
        ("send_terminal_errno", ctypes.c_int),
        ("request_result", ctypes.c_int),
        ("reply_parts", ctypes.POINTER(ZlinkMsg)),
        ("reply_part_count", ctypes.c_size_t),
    ]


class ZlinkConnectionFailure(ctypes.Structure):
    _fields_ = [
        ("kind", ctypes.c_uint32),
        ("stage", ctypes.c_uint32),
        ("normalized_errno", ctypes.c_int32),
        ("disconnect_reason", ctypes.c_uint32),
    ]


class ZlinkConnectionAttempt(ctypes.Structure):
    _fields_ = [
        ("endpoint_offset", ctypes.c_size_t),
        ("endpoint_length", ctypes.c_size_t),
        ("intent_id", ctypes.c_uint64),
        ("revision", ctypes.c_uint64),
        ("last_failure_id", ctypes.c_uint64),
        ("state", ctypes.c_uint32),
        ("last_failure", ZlinkConnectionFailure),
    ]


class ZlinkMonitorEvent(ctypes.Structure):
    _fields_ = [
        ("event", ctypes.c_uint64),
        ("value", ctypes.c_uint64),
        ("routing_id", ZlinkRoutingId),
        ("local_addr", ctypes.c_char * 256),
        ("remote_addr", ctypes.c_char * 256),
        ("connection_id", ctypes.c_uint64),
        ("transport_lane", ctypes.c_uint32),
        ("flags", ctypes.c_uint32),
    ]


class ZlinkSocketMonitorOpenOptions(ctypes.Structure):
    _fields_ = [
        ("events", ctypes.c_uint32),
        ("monitor_hwm_bytes", ctypes.c_uint64),
    ]


class ZlinkAutoHwmBudgetSnapshot(ctypes.Structure):
    _fields_ = [
        ("abi_version", ctypes.c_uint32),
        ("struct_size", ctypes.c_uint32),
        ("budget_generation", ctypes.c_uint64),
        ("measurement_epoch", ctypes.c_uint64),
        ("configured_memory_limit_bytes", ctypes.c_uint64),
        ("runtime_memory_limit_bytes", ctypes.c_uint64),
        ("resolved_memory_limit_bytes", ctypes.c_uint64),
        ("configured_core_budget_bytes", ctypes.c_uint64),
        ("effective_core_budget_bytes", ctypes.c_uint64),
        ("total_planned_hwm_bytes", ctypes.c_uint64),
        ("total_applied_hwm_bytes", ctypes.c_uint64),
        ("manual_reserved_hwm_bytes", ctypes.c_uint64),
        ("core_queue_accounted_bytes", ctypes.c_uint64),
        ("application_accounted_bytes", ctypes.c_uint64),
        ("current_accounted_bytes", ctypes.c_uint64),
        ("provisional_accounted_bytes", ctypes.c_uint64),
        ("peak_accounted_bytes", ctypes.c_uint64),
        ("completion_current_accounted_bytes", ctypes.c_uint64),
        ("completion_peak_accounted_bytes", ctypes.c_uint64),
        ("completion_pending_message_count", ctypes.c_uint64),
        ("total_messaging_accounted_bytes", ctypes.c_uint64),
        ("monitor_queue_applied_hwm_bytes", ctypes.c_uint64),
        ("monitor_queue_accounted_bytes", ctypes.c_uint64),
        ("total_instance_applied_hwm_bytes", ctypes.c_uint64),
        ("total_instance_accounted_bytes", ctypes.c_uint64),
        ("oversize_admission_count", ctypes.c_uint64),
        ("largest_oversize_message_bytes", ctypes.c_uint64),
        ("active_directional_queue_count", ctypes.c_uint64),
        ("active_completion_directional_queue_count", ctypes.c_uint64),
        ("active_send_queue_count", ctypes.c_uint64),
        ("active_receive_queue_count", ctypes.c_uint64),
        ("outstanding_application_lease_count", ctypes.c_uint64),
        ("retired_queue_count", ctypes.c_uint64),
        ("deferred_origin_credit_bytes", ctypes.c_uint64),
        ("unlimited_manual_queue_count", ctypes.c_uint64),
        ("blocked_ratio_ppm", ctypes.c_uint32),
        ("flags", ctypes.c_uint32),
        ("reserved_u64", ctypes.c_uint64 * 8),
    ]


class ZlinkMonitorStatus(ctypes.Structure):
    _fields_ = [
        ("abi_version", ctypes.c_uint32),
        ("struct_size", ctypes.c_uint32),
        ("source_kind", ctypes.c_uint32),
        ("state_flags", ctypes.c_uint32),
        ("detail_flags", ctypes.c_uint32),
        ("snd_pending_msgs", ctypes.c_uint64),
        ("rcv_pending_msgs", ctypes.c_uint64),
        ("snd_pending_bytes", ctypes.c_uint64),
        ("rcv_pending_bytes", ctypes.c_uint64),
        ("auto_hwm_enabled", ctypes.c_uint32),
        ("auto_hwm_profile", ctypes.c_uint32),
        ("auto_hwm_role", ctypes.c_uint32),
        ("auto_hwm_policy_class", ctypes.c_uint32),
        ("auto_hwm_planned_sndhwm_bytes", ctypes.c_uint64),
        ("auto_hwm_planned_rcvhwm_bytes", ctypes.c_uint64),
        ("auto_hwm_applied_sndhwm_bytes", ctypes.c_uint64),
        ("auto_hwm_applied_rcvhwm_bytes", ctypes.c_uint64),
        ("auto_hwm_effective_sndbuf", ctypes.c_int32),
        ("auto_hwm_effective_rcvbuf", ctypes.c_int32),
        ("auto_hwm_last_recalc_ms", ctypes.c_uint64),
        ("auto_hwm_last_recalc_reason", ctypes.c_uint32),
        ("auto_hwm_send_blocked_ratio_ppm", ctypes.c_uint32),
        ("auto_hwm_deferred_sndhwm_bytes", ctypes.c_uint64),
        ("auto_hwm_deferred_rcvhwm_bytes", ctypes.c_uint64),
        ("auto_hwm_deferred_sndhwm_valid", ctypes.c_uint32),
        ("auto_hwm_deferred_rcvhwm_valid", ctypes.c_uint32),
        ("snd_bytes_in_flight", ctypes.c_uint64),
        ("rcv_bytes_in_flight", ctypes.c_uint64),
        ("minimum_core_message_charge_bytes", ctypes.c_uint64),
        ("oversize_message_admission_count", ctypes.c_uint64),
        ("oversize_message_admission_max_bytes", ctypes.c_uint64),
        # DEALER/ROUTER receive-flow observation for affected Application pipes.
        # Control uses the Application connection for count-1 peers and the
        # Completion connection for count-2 ROUTER-ROUTER peers. Present since ABI 4.
        ("flow_paused_connections", ctypes.c_uint64),
        ("flow_pause_applied_total", ctypes.c_uint64),
        ("flow_resume_applied_total", ctypes.c_uint64),
        ("flow_state_stale_total", ctypes.c_uint64),
        ("flow_pause_duration_ms", ctypes.c_uint64),
    ]


if os.name == "nt":
    ZlinkFD = ctypes.c_ulonglong if ctypes.sizeof(ctypes.c_void_p) == 8 else ctypes.c_uint
else:
    ZlinkFD = ctypes.c_int


class ZlinkPollItem(ctypes.Structure):
    _fields_ = [
        ("socket", ctypes.c_void_p),
        ("fd", ZlinkFD),
        ("events", ctypes.c_short),
        ("revents", ctypes.c_short),
    ]


class ZlinkPollerEvent(ctypes.Structure):
    _fields_ = [
        ("source_kind", ctypes.c_uint32),
        ("socket", ctypes.c_void_p),
        ("fd", ZlinkFD),
        ("timer", ctypes.c_void_p),
        ("user_data", ctypes.c_void_p),
        ("events", ctypes.c_short),
    ]


ZLINK_DONTWAIT = 1


class _Lib:
    """Declare the Core ABI symbols and layouts used by Python."""

    def __init__(self):
        core_path = getattr(_native_extension, "core_library_path", None)
        preferred_path = core_path() if callable(core_path) else None
        self.lib = load_native_library(
            self._bind_loaded, preferred_path=preferred_path
        )

    def _bind_loaded(self, loaded):
        self.lib = loaded
        self._bind()
        if _native_extension is not None:
            ext_errno = getattr(_native_extension, "core_errno_address", None)
            if callable(ext_errno):
                ctypes_errno = ctypes.cast(loaded.zlink_errno, ctypes.c_void_p).value
                if ctypes_errno != ext_errno():
                    raise OSError(
                        "zlink ctypes library does not match the Core library loaded by _zlink_native"
                    )
            loaded._direct_completion_io = _native_extension.bind_completion_io(
                ctypes, loaded.zlink_completion_recv, loaded.zlink_completion_close
            )

    def _require(self, name, argtypes, restype):
        function = getattr(self.lib, name)
        function.argtypes = argtypes
        function.restype = restype
        return function

    def _bind(self):
        p_msg = ctypes.POINTER(ZlinkMsg)
        p_rid = ctypes.POINTER(ZlinkRoutingId)
        p_rid_ptr = ctypes.POINTER(p_rid)
        p_int = ctypes.POINTER(ctypes.c_int)
        p_size = ctypes.POINTER(ctypes.c_size_t)
        p_completion_id = ctypes.POINTER(ctypes.c_uint64)

        specs = [
            ("zlink_version", [p_int, p_int, p_int], None),
            ("zlink_errno", [], ctypes.c_int),
            ("zlink_strerror", [ctypes.c_int], ctypes.c_char_p),
            ("zlink_ctx_new", [], ctypes.c_void_p),
            ("zlink_ctx_term", [ctypes.c_void_p], ctypes.c_int),
            ("zlink_ctx_shutdown", [ctypes.c_void_p], ctypes.c_int),
            ("zlink_ctx_set", [ctypes.c_void_p, ctypes.c_int, ctypes.c_int], ctypes.c_int),
            ("zlink_ctx_set_data", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t], ctypes.c_int),
            ("zlink_ctx_get_data", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, p_size], ctypes.c_int),
            ("zlink_ctx_get", [ctypes.c_void_p, ctypes.c_int, p_int], ctypes.c_int),
            ("zlink_ctx_auto_hwm_recalculate", [ctypes.c_void_p], ctypes.c_int),
            ("zlink_ctx_get_auto_hwm_budget_snapshot", [ctypes.c_void_p, ctypes.POINTER(ZlinkAutoHwmBudgetSnapshot)], ctypes.c_int),
            ("zlink_ctx_reset_auto_hwm_budget_metrics", [ctypes.c_void_p], ctypes.c_int),
            ("zlink_proxy", [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p], ctypes.c_int),
            ("zlink_has", [ctypes.c_char_p], ctypes.c_bool),
            ("zlink_atomic_counter_new", [], ctypes.c_void_p),
            ("zlink_atomic_counter_set", [ctypes.c_void_p, ctypes.c_int], None),
            ("zlink_atomic_counter_inc", [ctypes.c_void_p], ctypes.c_int),
            ("zlink_atomic_counter_dec", [ctypes.c_void_p], ctypes.c_int),
            ("zlink_atomic_counter_value", [ctypes.c_void_p], ctypes.c_int),
            ("zlink_atomic_counter_destroy", [ctypes.POINTER(ctypes.c_void_p)], None),
            ("zlink_stopwatch_start", [], ctypes.c_void_p),
            ("zlink_stopwatch_intermediate", [ctypes.c_void_p], ctypes.c_ulong),
            ("zlink_stopwatch_stop", [ctypes.c_void_p], ctypes.c_ulong),
            ("zlink_sleep", [ctypes.c_int], None),
            ("zlink_thread_start", [ctypes.c_void_p, ctypes.c_void_p], ctypes.c_void_p),
            ("zlink_thread_join", [ctypes.c_void_p], None),
            ("zlink_msg_init", [p_msg], ctypes.c_int),
            ("zlink_msg_init_size", [p_msg, ctypes.c_size_t], ctypes.c_int),
            ("zlink_msg_init_data", [p_msg, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_void_p], ctypes.c_int),
            ("zlink_msg_close", [p_msg], ctypes.c_int),
            ("zlink_msg_move", [p_msg, p_msg], ctypes.c_int),
            ("zlink_msg_copy", [p_msg, p_msg], ctypes.c_int),
            ("zlink_msg_adopt", [p_msg, p_msg], ctypes.c_int),
            ("zlink_msg_data", [p_msg], ctypes.c_void_p),
            ("zlink_msg_size", [p_msg], ctypes.c_size_t),
            ("zlink_msg_refcnt", [p_msg, p_int], ctypes.c_int),
            ("zlink_multipart_close", [p_msg, ctypes.c_size_t], None),
            ("zlink_socket", [ctypes.c_void_p, ctypes.c_int], ctypes.c_void_p),
            ("zlink_socket_set_receive_flow_state", [ctypes.c_void_p, ctypes.c_int], ctypes.c_int),
            ("zlink_close", [ctypes.c_void_p], ctypes.c_int),
            ("zlink_set_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t], ctypes.c_int),
            ("zlink_get_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, p_size], ctypes.c_int),
            ("zlink_set_routing_id", [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_size_t], ctypes.c_int),
            ("zlink_get_routing_id", [ctypes.c_void_p, p_rid], ctypes.c_int),
            ("zlink_set_tls_server", [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_int], ctypes.c_int),
            ("zlink_set_tls_client", [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_int], ctypes.c_int),
            ("zlink_set_router_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t], ctypes.c_int),
            ("zlink_get_router_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, p_size], ctypes.c_int),
            ("zlink_set_dealer_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t], ctypes.c_int),
            ("zlink_get_dealer_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, p_size], ctypes.c_int),
            ("zlink_set_stream_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t], ctypes.c_int),
            ("zlink_get_stream_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, p_size], ctypes.c_int),
            ("zlink_set_pub_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t], ctypes.c_int),
            ("zlink_get_pub_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, p_size], ctypes.c_int),
            ("zlink_set_sub_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t], ctypes.c_int),
            ("zlink_get_sub_option", [ctypes.c_void_p, ctypes.c_int, ctypes.c_void_p, p_size], ctypes.c_int),
            ("zlink_bind", [ctypes.c_void_p, ctypes.c_char_p], ctypes.c_int),
            ("zlink_connect", [ctypes.c_void_p, ctypes.c_char_p], ctypes.c_int),
            ("zlink_unbind", [ctypes.c_void_p, ctypes.c_char_p], ctypes.c_int),
            ("zlink_disconnect", [ctypes.c_void_p, ctypes.c_char_p], ctypes.c_int),
            ("zlink_disconnect_rid", [ctypes.c_void_p, p_rid], ctypes.c_int),
            (
                "zlink_socket_connection_attempts_snapshot",
                [
                    ctypes.c_void_p,
                    ctypes.POINTER(ZlinkConnectionAttempt),
                    ctypes.c_size_t,
                    p_size,
                    ctypes.c_char_p,
                    ctypes.c_size_t,
                    p_size,
                ],
                ctypes.c_int,
            ),
            ("zlink_send", [ctypes.c_void_p, p_msg, ctypes.c_size_t, ctypes.c_int, ctypes.c_void_p, p_completion_id], ctypes.c_int),
            ("zlink_send_rid", [ctypes.c_void_p, p_rid, p_msg, ctypes.c_size_t, ctypes.c_int, ctypes.c_void_p, p_completion_id], ctypes.c_int),
            ("zlink_request", [ctypes.c_void_p, p_rid, p_msg, ctypes.c_size_t, ctypes.c_int, ctypes.c_uint32, ctypes.c_void_p, p_completion_id], ctypes.c_int),
            ("zlink_reply", [ctypes.c_void_p, p_rid, ctypes.c_uint64, p_msg, ctypes.c_size_t], ctypes.c_int),
            ("zlink_router_recv", [ctypes.c_void_p, p_rid_ptr, ctypes.POINTER(ctypes.c_uint64), p_msg, ctypes.c_size_t, p_size, ctypes.c_int], ctypes.c_int),
            ("zlink_router_recv_route_generation", [ctypes.c_void_p], ctypes.c_uint64),
            (
                "zlink_router_routes_snapshot",
                [ctypes.c_void_p, ctypes.POINTER(ZlinkRouterRoute), ctypes.c_size_t, p_size],
                ctypes.c_int,
            ),
            ("zlink_recv", [ctypes.c_void_p, p_rid_ptr, p_msg, ctypes.c_size_t, p_size, ctypes.c_int], ctypes.c_int),
            ("zlink_stream_recv_packet", [ctypes.c_void_p, p_rid_ptr, p_msg, p_msg, ctypes.c_int], ctypes.c_int),
            ("zlink_completion_recv", [ctypes.c_void_p, ctypes.POINTER(ZlinkCompletion), ctypes.c_int], ctypes.c_int),
            ("zlink_completion_close", [ctypes.POINTER(ZlinkCompletion)], None),
            ("zlink_publish", [ctypes.c_void_p, ctypes.c_char_p, p_msg, ctypes.c_size_t, ctypes.c_int], ctypes.c_int),
            ("zlink_set_subscription", [ctypes.c_void_p, ctypes.c_char_p], ctypes.c_int),
            ("zlink_unset_subscription", [ctypes.c_void_p, ctypes.c_char_p], ctypes.c_int),
            ("zlink_subscription_at", [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, p_size, p_int], ctypes.c_int),
            ("zlink_subscribe", [ctypes.c_void_p, p_rid_ptr, ctypes.POINTER(ctypes.c_char), ctypes.c_size_t, p_size, p_msg, ctypes.c_size_t, p_size, ctypes.c_int], ctypes.c_int),
            ("zlink_xpub_recv", [ctypes.c_void_p, p_rid_ptr, p_int, ctypes.POINTER(ctypes.c_char), ctypes.c_size_t, p_size, ctypes.c_int], ctypes.c_int),
            ("zlink_socket_monitor_open", [ctypes.c_void_p, ctypes.POINTER(ZlinkSocketMonitorOpenOptions)], ctypes.c_void_p),
            ("zlink_socket_monitor_recv", [ctypes.c_void_p, ctypes.POINTER(ZlinkMonitorEvent), ctypes.c_int], ctypes.c_int),
            ("zlink_monitor_status", [ctypes.c_void_p, ctypes.POINTER(ZlinkMonitorStatus)], ctypes.c_int),
            ("zlink_monitor_close", [ctypes.POINTER(ctypes.c_void_p)], ctypes.c_int),
            ("zlink_poll", [ctypes.POINTER(ZlinkPollItem), ctypes.c_int, ctypes.c_long, p_int], ctypes.c_int),
            ("zlink_poller_new", [], ctypes.c_void_p),
            ("zlink_poller_destroy", [ctypes.POINTER(ctypes.c_void_p)], ctypes.c_int),
            ("zlink_poller_size", [ctypes.c_void_p, p_int], ctypes.c_int),
            ("zlink_poller_add", [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_short], ctypes.c_int),
            ("zlink_poller_modify", [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_short], ctypes.c_int),
            ("zlink_poller_remove", [ctypes.c_void_p, ctypes.c_void_p], ctypes.c_int),
            ("zlink_poller_add_fd", [ctypes.c_void_p, ZlinkFD, ctypes.c_void_p, ctypes.c_short], ctypes.c_int),
            ("zlink_poller_add_timer", [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p], ctypes.c_int),
            ("zlink_poller_modify_fd", [ctypes.c_void_p, ZlinkFD, ctypes.c_short], ctypes.c_int),
            ("zlink_poller_remove_fd", [ctypes.c_void_p, ZlinkFD], ctypes.c_int),
            ("zlink_poller_remove_timer", [ctypes.c_void_p, ctypes.c_void_p], ctypes.c_int),
            ("zlink_poller_wait", [ctypes.c_void_p, ctypes.POINTER(ZlinkPollerEvent), ctypes.c_int, ctypes.c_long, p_int], ctypes.c_int),
            ("zlink_timer_new", [], ctypes.c_void_p),
            ("zlink_timer_destroy", [ctypes.POINTER(ctypes.c_void_p)], ctypes.c_int),
            ("zlink_timer_start", [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_uint64], ctypes.c_int),
            ("zlink_timer_stop", [ctypes.c_void_p], ctypes.c_int),
            ("zlink_timer_recv", [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint64)], ctypes.c_int),
        ]
        for name, argtypes, restype in specs:
            self._require(name, argtypes, restype)


_lib = None


def lib():
    global _lib
    if _lib is None:
        _lib = _Lib()
    return _lib.lib
