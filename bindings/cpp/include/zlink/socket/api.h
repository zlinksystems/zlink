/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_SOCKET_API_H_INCLUDED
#define ZLINK_SOCKET_API_H_INCLUDED

#include <zlink/common.h>
#include <zlink/message/api.h>

#ifdef __cplusplus
extern "C" {
#endif

/******************************************************************************/
/*  Raw socket definition.                                                    */
/******************************************************************************/
#define ZLINK_DONTWAIT ZLINK_SEND_FLAGS_DONTWAIT

#define ZLINK_NULL 0
#define ZLINK_PLAIN 1

/* HWM option values are uint64_t byte counts. */
#define ZLINK_HWM_BYTES_DFLT ((uint64_t) 4096000)

/******************************************************************************/
/*  Raw socket events and monitoring                                          */
/******************************************************************************/

#define ZLINK_DISCONNECT_UNKNOWN ZLINK_DISCONNECT_REASON_UNKNOWN
#define ZLINK_DISCONNECT_HANDSHAKE_FAILED ZLINK_DISCONNECT_REASON_HANDSHAKE_FAILED
#define ZLINK_DISCONNECT_TRANSPORT_ERROR ZLINK_DISCONNECT_REASON_TRANSPORT_ERROR
#define ZLINK_DISCONNECT_CTX_TERM ZLINK_DISCONNECT_REASON_CTX_TERM

typedef enum zlink_send_complete_result_t
{
    ZLINK_SEND_ADMITTED = 0,
    ZLINK_SEND_NOT_FOUND = 801,
    ZLINK_SEND_NOT_CONNECTED = 802,
    ZLINK_SEND_TIMED_OUT = 803 /* ABI preservation only; Core does not emit this result. */
} zlink_send_complete_result_t;

typedef uint64_t zlink_completion_id_t;
/* Opaque socket-local capability. Applications only test zero/nonzero and
 * pass the value back to zlink_reply(). */
typedef uint64_t zlink_reply_token_t;

typedef enum zlink_completion_kind_t
{
    ZLINK_COMPLETION_SEND = 1,
    ZLINK_COMPLETION_REQUEST = 2,
    ZLINK_COMPLETION_WRITABLE = 3
} zlink_completion_kind_t;

typedef struct zlink_completion_t
{
    /* Caller sets this to sizeof(zlink_completion_t) before receive. */
    uint32_t struct_size;
    zlink_completion_kind_t kind;
    zlink_completion_id_t completion_id;
    void *user_context;
    zlink_routing_id_t peer_rid;
    zlink_send_complete_result_t send_result;
    int send_terminal_errno;
    zlink_request_result_t request_result;
    /* Core-owned contiguous REQUEST reply array; release with
     * zlink_completion_close(), never free directly. */
    zlink_msg_t *reply_parts;
    size_t reply_part_count;
} zlink_completion_t;


/**
 * @brief Create a socket.
 * @param context_  Context handle (return value of zlink_ctx_new()).
 * @param type_     Socket type.
 * @return Socket handle, or NULL on failure (errno is set).
 */
ZLINK_EXPORT void *zlink_socket (void *, zlink_socket_type_t type_);

/**
 * @brief Close a socket and release its resources.
 *
 * Public handles use a tiered concurrency contract: send/publish hot paths
 * allow same-handle concurrent use, low-frequency control paths serialize for
 * correctness, and close/destroy uses a stricter lifecycle gate. If another
 * thread has an admitted API on the same handle, close fails with errno=EBUSY.
 * Once close is accepted, new API entry fails with errno=ESHUTDOWN.
 */
ZLINK_EXPORT zlink_close_result_t zlink_close (void *s_);

/**
 * @brief Set a common socket option.
 *
 * `ZLINK_OPT_SNDHWM` and `ZLINK_OPT_RCVHWM` require an exact `uint64_t`
 * value. HWM values are bytes and `0` means unlimited. Four-byte legacy
 * values fail with `ZLINK_CONFIG_INVALID_ARGUMENT`.
 */
ZLINK_EXPORT zlink_config_result_t zlink_set_option (void *handle_,
                                                     zlink_option_t option_,
                                                     const void *optval_,
                                                     size_t optvallen_);

/**
 * @brief Get a common socket option.
 *
 * The two byte-count options documented by zlink_set_option() require an
 * exact `uint64_t` output buffer and return a size of `sizeof(uint64_t)`.
 */
ZLINK_EXPORT zlink_config_result_t zlink_get_option (void *handle_,
                                                     zlink_option_t option_,
                                                     void *optval_,
                                                     size_t *optvallen_);
ZLINK_EXPORT zlink_config_result_t zlink_set_routing_id (void *handle_,
                                                         const void *data_,
                                                         size_t size_);
ZLINK_EXPORT zlink_config_result_t zlink_get_routing_id (void *handle_, zlink_routing_id_t *out_);
ZLINK_EXPORT zlink_config_result_t zlink_set_tls_server (void *handle_,
                                                         const char *cert_,
                                                         const char *key_,
                                                         int require_client_cert_);
ZLINK_EXPORT zlink_config_result_t zlink_set_tls_client (void *handle_,
                                                         const char *ca_cert_,
                                                         const char *hostname_,
                                                         int trust_system_);
ZLINK_EXPORT zlink_config_result_t zlink_set_router_option (void *handle_,
                                                            zlink_router_option_t option_,
                                                            const void *optval_,
                                                            size_t optvallen_);
ZLINK_EXPORT zlink_config_result_t zlink_get_router_option (void *handle_,
                                                            zlink_router_option_t option_,
                                                            void *optval_,
                                                            size_t *optvallen_);
ZLINK_EXPORT zlink_config_result_t zlink_set_dealer_option (void *handle_,
                                                            zlink_dealer_option_t option_,
                                                            const void *optval_,
                                                            size_t optvallen_);
ZLINK_EXPORT zlink_config_result_t zlink_get_dealer_option (void *handle_,
                                                            zlink_dealer_option_t option_,
                                                            void *optval_,
                                                            size_t *optvallen_);
ZLINK_EXPORT zlink_config_result_t zlink_set_stream_option (void *handle_,
                                                            zlink_stream_option_t option_,
                                                            const void *optval_,
                                                            size_t optvallen_);
ZLINK_EXPORT zlink_config_result_t zlink_get_stream_option (void *handle_,
                                                            zlink_stream_option_t option_,
                                                            void *optval_,
                                                            size_t *optvallen_);

/*
 * PUB/XPUB socket:
 * - zlink_pub_option_t for pub-specific options
 * - use zlink_set_option()/zlink_get_option() for common options
 */
ZLINK_EXPORT zlink_config_result_t zlink_set_pub_option (void *handle_,
                                                         zlink_pub_option_t option_,
                                                         const void *optval_,
                                                         size_t optvallen_);
ZLINK_EXPORT zlink_config_result_t zlink_get_pub_option (void *handle_,
                                                         zlink_pub_option_t option_,
                                                         void *optval_,
                                                         size_t *optvallen_);

/*
 * SUB/XSUB socket:
 * - zlink_sub_option_t for sub-specific options
 * - use zlink_set_option()/zlink_get_option() for common options
 */
ZLINK_EXPORT zlink_config_result_t zlink_set_sub_option (void *handle_,
                                                         zlink_sub_option_t option_,
                                                         const void *optval_,
                                                         size_t optvallen_);
ZLINK_EXPORT zlink_config_result_t zlink_get_sub_option (void *handle_,
                                                         zlink_sub_option_t option_,
                                                         void *optval_,
                                                         size_t *optvallen_);

/**
 * @brief Set this socket's local receive-flow state for a paired DEALER or
 * ROUTER peer. DEALER-DEALER and DEALER-ROUTER pairs use their Application
 * connection; ROUTER-ROUTER pairs use their Completion connection.
 *
 * RUNNING/PAUSED is an absolute state, not a counter: repeating the current
 * state succeeds and resynchronises nothing new. Completion is the point
 * where the socket-owning runtime thread stores the local state; it does not
 * mean the remote peer has already observed it.
 *
 * @return ZLINK_CONFIG_OK on success (including a repeat of the current
 *   state). ZLINK_CONFIG_INVALID_HANDLE for a NULL or invalid handle.
 *   ZLINK_CONFIG_INVALID_ARGUMENT for a state outside
 *   zlink_receive_flow_state_t. ZLINK_CONFIG_NOT_SUPPORTED for a socket type
 *   other than DEALER/ROUTER, which does not participate in paired receive
 *   flow control and keeps its existing byte HWM and transport backpressure
 *   unchanged.
 *   ZLINK_CONFIG_INVALID_STATE when a concurrent close is admitted first.
 */
ZLINK_EXPORT zlink_config_result_t zlink_socket_set_receive_flow_state (
  void *handle_, zlink_receive_flow_state_t state_);

/**
 * @brief Bind a socket to an address.
 * @param addr_  Endpoint (e.g. @c tcp://host:5555, @c inproc://name).
 */
ZLINK_EXPORT zlink_bind_result_t zlink_bind (void *s_, const char *addr_);

/** @brief Connect a socket to a remote address. */
ZLINK_EXPORT zlink_connect_result_t zlink_connect (void *s_, const char *addr_);

/** @brief Unbind a socket from an address. */
ZLINK_EXPORT zlink_connect_result_t zlink_unbind (void *s_, const char *addr_);

/** @brief Disconnect a socket from a remote address. */
ZLINK_EXPORT zlink_connect_result_t zlink_disconnect (void *s_, const char *addr_);

/**
 * @brief Disconnect the connected peer whose source routing id matches peer_rid_.
 *
 * Success means the matching pipe was asked to terminate asynchronously.
 */
ZLINK_EXPORT zlink_connect_result_t zlink_disconnect_rid (void *s_,
                                                          const zlink_routing_id_t *peer_rid_);

/* ========== Whole-message send ========== */
/* Each call consumes every input slot on success and failure. The array is
 * one atomic record; retry by rebuilding and resubmitting the entire record.
 * part_count_ must be positive (EINVAL); required NULL arguments give EFAULT.
 * DONTWAIT makes one admission attempt: success returns ID 0 without a
 * completion; backpressure returns EAGAIN and a nonzero payload-free WRITABLE
 * wait token retaining the target and user_context_. Credit recovery reports
 * ZLINK_SEND_ADMITTED; explicit target removal reports ZLINK_SEND_NOT_FOUND
 * with ENOENT; STREAM physical disconnect reports ZLINK_SEND_NOT_CONNECTED
 * with ENOTCONN. SNDTIMEO applies only to a blocking NONE submission; a
 * DONTWAIT wait token has no deadline.
 * Close and context termination discard pending tokens and
 * unread records without delivery. A missing ROUTER/STREAM route
 * returns NOT_CONNECTED without a token; a DEALER with no peers gets a token.
 * NONE send/send_rid require user_context_ == NULL. Publish has no completion.
 * STREAM uses send_rid with exactly one part; a zero-length part disconnects
 * its target peer. Multipart STREAM sends return ENOTSUP. */
ZLINK_EXPORT zlink_submit_result_t zlink_send (
  void *s_, zlink_msg_t *parts_, size_t part_count_,
  zlink_send_flags_t flags_, void *user_context_,
  zlink_completion_id_t *completion_id_out_);
ZLINK_EXPORT zlink_submit_result_t zlink_send_rid (
  void *s_, const zlink_routing_id_t *target_rid_,
  zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
  void *user_context_, zlink_completion_id_t *completion_id_out_);
/* Copy header | payload into the UDP peer's latest-only channel queue.
 * Success means queued. Oversize returns INVALID_ARGUMENT with EMSGSIZE. */
ZLINK_EXPORT zlink_submit_result_t zlink_stream_send_unreliable (
  void *stream_, const zlink_routing_id_t *target_rid_, uint8_t channel_,
  uint16_t binding_generation_, uint16_t header_length_,
  const void *body_, size_t body_size_);

typedef struct zlink_stream_udp_message_info_t
{
    uint32_t size;
    uint32_t sequence;
    uint16_t binding_generation;
    uint8_t channel;
    uint8_t unreliable;
} zlink_stream_udp_message_info_t;

/* Pass the header from zlink_stream_recv_packet and set info_->size to
 * sizeof (*info_) before calling. Reliable headers return zero in every
 * field except size. */
ZLINK_EXPORT zlink_config_result_t zlink_stream_get_udp_message_info (
  const zlink_msg_t *header_, zlink_stream_udp_message_info_t *info_);

/* A DEALER uses a NULL target; a ROUTER requires a target RID. The timeout
 * starts at admission of the whole request. user_context_ belongs to its
 * REQUEST completion or, on backpressure, its WRITABLE wait token. */
ZLINK_EXPORT zlink_submit_result_t zlink_request (
  void *s_, const zlink_routing_id_t *target_router_rid_or_null_,
  zlink_msg_t *parts_, size_t part_count_, zlink_send_flags_t flags_,
  uint32_t timeout_ms_, void *user_context_,
  zlink_completion_id_t *completion_id_out_);
/* Successful submission alone consumes the opaque reply token. */
ZLINK_EXPORT zlink_submit_result_t zlink_reply (
  void *router_, const zlink_routing_id_t *source_rid_,
  zlink_reply_token_t reply_token_, zlink_msg_t *parts_, size_t part_count_);
ZLINK_EXPORT zlink_submit_result_t zlink_publish (
  void *subject_, const char *topic_id_, zlink_msg_t *parts_,
  size_t part_count_, zlink_send_flags_t flags_);

/* source_rid_out_ values are socket-owned borrowed views. They remain valid
 * until the same socket's next data-recv entry (success or failure) or close;
 * recv on another socket and completion/monitor/poller operations do not
 * invalidate them. */
/* Receives one complete PAIR, DEALER or RAW STREAM record into caller-owned slots. The
 * slots need not be initialized. On success, close the returned prefix with
 * zlink_multipart_close(). If capacity is insufficient, only
 * part_count_out_ is changed and the record remains available for retry. */
ZLINK_EXPORT zlink_recv_result_t zlink_recv (
  void *s_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *parts_out_,
  size_t parts_capacity_,
  size_t *part_count_out_,
  zlink_recv_flags_t flags_);
/* Receives one complete ROUTER DATA or REQUEST record into caller-owned
 * slots. The source RID is borrowed under the same lifetime as zlink_recv;
 * DATA has reply token 0 and REQUEST has a nonzero opaque reply token. */
ZLINK_EXPORT zlink_recv_result_t zlink_router_recv (
  void *router_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_reply_token_t *reply_token_out_,
  zlink_msg_t *parts_out_,
  size_t parts_capacity_,
  size_t *part_count_out_,
  zlink_recv_flags_t flags_);

typedef enum zlink_connection_attempt_state_t
{
    ZLINK_CONNECTION_CONNECTING = 0,    /* 아직 성공·실패 결과가 없다 */
    ZLINK_CONNECTION_CONNECTED = 1,     /* 이 등록의 Core 연결이 준비되어 있다 */
    ZLINK_CONNECTION_ATTEMPT_FAILED = 2 /* 준비된 연결이 없고 최근 시도가 실패했다 */
} zlink_connection_attempt_state_t;

typedef enum zlink_connection_failure_kind_t
{
    ZLINK_CONNECTION_FAILURE_NONE = 0,
    ZLINK_CONNECTION_FAILURE_REFUSED = 1, /* 상대가 연결을 거부했다(ECONNREFUSED 등) */
    ZLINK_CONNECTION_FAILURE_ENDPOINT_MISSING = 2, /* IPC 경로가 없다(ENOENT) */
    ZLINK_CONNECTION_FAILURE_TIMED_OUT = 3,   /* Core의 connect·handshake 기한이 지났다 */
    ZLINK_CONNECTION_FAILURE_UNREACHABLE = 4, /* network·host에 닿지 않는다 */
    ZLINK_CONNECTION_FAILURE_NAME_RESOLUTION = 5, /* 주소 해석에 실패했다 */
    ZLINK_CONNECTION_FAILURE_AUTH_FAILED = 6,     /* TLS 인증이 실패했다 */
    ZLINK_CONNECTION_FAILURE_PROTOCOL_FAILED = 7, /* Core protocol·TLS·WS handshake가 실패했다 */
    ZLINK_CONNECTION_FAILURE_CONNECTION_LOST = 8, /* 준비된 연결이 끝났다 */
    ZLINK_CONNECTION_FAILURE_OTHER = 9
} zlink_connection_failure_kind_t;

typedef enum zlink_connection_failure_stage_t
{
    ZLINK_CONNECTION_STAGE_NONE = 0,
    ZLINK_CONNECTION_STAGE_RESOLVE = 1,
    ZLINK_CONNECTION_STAGE_TRANSPORT = 2,
    ZLINK_CONNECTION_STAGE_TLS = 3,
    ZLINK_CONNECTION_STAGE_WEBSOCKET = 4,
    ZLINK_CONNECTION_STAGE_CORE_HANDSHAKE = 5,
    ZLINK_CONNECTION_STAGE_ESTABLISHED = 6
} zlink_connection_failure_stage_t;

typedef struct zlink_connection_failure_t
{
    uint32_t kind;              /* zlink_connection_failure_kind_t */
    uint32_t stage;             /* zlink_connection_failure_stage_t */
    int32_t normalized_errno;   /* 진단용. 0이면 없음 */
    uint32_t disconnect_reason; /* CONNECTION_LOST일 때 Monitoring의 disconnect reason */
} zlink_connection_failure_t;

typedef struct zlink_connection_attempt_t
{
    size_t endpoint_offset;   /* endpoint_bytes_out_ 안의 시작 위치 */
    size_t endpoint_length;   /* NUL을 뺀 UTF-8 byte 수 */
    uint64_t intent_id;       /* 0이 아닌 opaque 값. 동등성만 비교한다 */
    uint64_t revision;        /* 0이 아닌 opaque 값. 동등성만 비교한다 */
    uint64_t last_failure_id; /* 실패가 없으면 0. 동등성만 비교한다 */
    uint32_t state;           /* zlink_connection_attempt_state_t */
    zlink_connection_failure_t last_failure;
} zlink_connection_attempt_t;

ZLINK_EXPORT zlink_config_result_t
zlink_socket_connection_attempts_snapshot (void *s_,
                                           zlink_connection_attempt_t *attempts_out_,
                                           size_t capacity_,
                                           size_t *attempt_count_out_,
                                           char *endpoint_bytes_out_,
                                           size_t endpoint_bytes_capacity_,
                                           size_t *endpoint_bytes_required_out_);

typedef struct zlink_router_route_t
{
    zlink_routing_id_t rid;
    uint64_t route_generation;
} zlink_router_route_t;

ZLINK_EXPORT zlink_config_result_t zlink_router_routes_snapshot (
  void *router_, zlink_router_route_t *routes_out_, size_t capacity_,
  size_t *route_count_out_);
ZLINK_EXPORT uint64_t zlink_router_recv_route_generation (void *router_);

/* ========== Raw subscription configuration ========== */
ZLINK_EXPORT zlink_config_result_t zlink_set_subscription (void *handle_, const char *filter_);
ZLINK_EXPORT zlink_config_result_t zlink_unset_subscription (void *handle_, const char *filter_);
ZLINK_EXPORT zlink_config_result_t zlink_subscription_at (
  void *handle_, size_t index_, char *filter_out_, size_t *filter_len_inout_, int *is_pattern_out_);

/* Receives a topic and complete payload into caller-owned, uninitialized
 * slots. On insufficient topic or parts capacity, returns BUFFER_TOO_SMALL
 * with the required lengths; buffers and source RID remain unchanged and
 * the same record is retained for retry. Close the returned parts prefix
 * with zlink_multipart_close(). Topic bytes are not NUL-terminated. */
ZLINK_EXPORT zlink_recv_result_t zlink_subscribe (
  void *sub_, const zlink_routing_id_t **source_rid_out_,
  char *topic_id_buf_, size_t topic_id_capacity_, size_t *topic_id_len_out_,
  zlink_msg_t *parts_out_, size_t parts_capacity_, size_t *part_count_out_,
  zlink_recv_flags_t flags_);
/* Receives one subscription event. The source RID follows the borrowed view
 * lifetime above; topic bytes are not NUL-terminated. */
ZLINK_EXPORT zlink_recv_result_t zlink_xpub_recv (
  void *xpub_, const zlink_routing_id_t **source_rid_out_,
  int *subscribed_out_, char *topic_id_buf_, size_t topic_id_capacity_,
  size_t *topic_id_len_out_, zlink_recv_flags_t flags_);


/* A returned source RID is borrowed from the socket until that same socket's
 * next data-recv entry or close. STREAM receive mode must be set to RAW or
 * PACKET before the first successful bind/connect and is then immutable. */
/* Copy header | payload into the UDP peer's latest-only channel queue.
 * Success means queued. Oversize returns INVALID_ARGUMENT with EMSGSIZE. */
ZLINK_EXPORT zlink_submit_result_t zlink_stream_send_unreliable (
  void *stream_, const zlink_routing_id_t *target_rid_, uint8_t channel_,
  uint16_t binding_generation_, uint16_t header_length_,
  const void *body_, size_t body_size_);

typedef struct zlink_stream_udp_message_info_t
{
    uint32_t size;
    uint32_t sequence;
    uint16_t binding_generation;
    uint8_t channel;
    uint8_t unreliable;
} zlink_stream_udp_message_info_t;

/* Pass the header from zlink_stream_recv_packet and set info_->size to
 * sizeof (*info_) before calling. Reliable headers return zero in every
 * field except size. */
ZLINK_EXPORT zlink_config_result_t zlink_stream_get_udp_message_info (
  const zlink_msg_t *header_, zlink_stream_udp_message_info_t *info_);

ZLINK_EXPORT zlink_recv_result_t zlink_stream_recv_packet (
  void *stream_,
  const zlink_routing_id_t **source_rid_out_,
  zlink_msg_t *header_out_,
  zlink_msg_t *body_out_,
  zlink_recv_flags_t flags_);

/* completion_out_ must be empty: exact struct_size and every other public
 * member zero/empty/NULL. Failures leave an initially empty output empty. */
ZLINK_EXPORT zlink_recv_result_t zlink_completion_recv (
  void *s_, zlink_completion_t *completion_out_, zlink_recv_flags_t flags_);

/* Idempotently closes REQUEST reply storage and resets every field except the
 * preserved struct_size. NULL is a no-op. */
ZLINK_EXPORT void zlink_completion_close (zlink_completion_t *completion_);


#ifdef __cplusplus
}
#endif

#endif
