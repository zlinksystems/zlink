/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_STREAM_HPP_INCLUDED__
#define __ZLINK_STREAM_HPP_INCLUDED__

#include <atomic>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "sockets/common/socket_base.hpp"
#include "sockets/internal/fq.hpp"
#include "core/ctx_physical_queue_registry.hpp"
#include "utils/mutex.hpp"
#include "utils/stdint.hpp"

namespace zlink
{
class ctx_t;
class pipe_t;

class stream_t ZLINK_FINAL : public routing_socket_base_t
{
  protected:
    uint64_t pipe_monitor_ready_event_mask () const ZLINK_OVERRIDE;

  public:
    stream_t (zlink::ctx_t *parent_, uint32_t tid_, int sid_);
    ~stream_t () ZLINK_OVERRIDE;

    void xattach_pipe (zlink::pipe_t *pipe_,
                       bool subscribe_to_all_,
                       bool locally_initiated_) ZLINK_FINAL;
    int xsend (zlink::msg_t *msg_,
               pipe_message_admission_t *admission_out_ = NULL,
               pipe_write_mode_t write_mode_ = pipe_write_incremental) ZLINK_OVERRIDE;
    int xsend_routed (const zlink_routing_id_t *target_rid_,
                      zlink::msg_t *msg_,
                      uint64_t *connection_id_out_,
                      uint64_t expected_connection_id_,
                      zlink::pipe_t **pipe_out_,
                      uint64_t expected_transport_pair_id_ = 0,
                      uint64_t expected_transport_pair_generation_ = 0,
                      pipe_message_admission_t *admission_out_ = NULL,
                      pipe_write_observer_fn observer_ = NULL,
                      void *observer_userdata_ = NULL,
                      routed_send_attempt_identity_t
                        *attempt_identity_out_ = NULL,
                      uint64_t expected_route_incarnation_id_ = 0,
                      bool request_only_ = false,
                      pipe_write_mode_t write_mode_ = pipe_write_incremental)
      ZLINK_OVERRIDE;
    int xselect_routed_submit_target (
      const zlink_routing_id_t *router_rid_or_null_,
      zlink_routed_submit_target_t *target_out_) ZLINK_OVERRIDE;
    int xterm_peer_rid (const zlink_routing_id_t *peer_rid_,
                        pipe_t **target_out_,
                        bool *delay_out_) ZLINK_OVERRIDE;
    int xrecv (zlink::msg_t *msg_) ZLINK_OVERRIDE;
    int xrecv_routed (zlink::msg_t *msg_,
                      zlink_routing_id_t *source_rid_out_,
                      uint64_t *connection_id_out_,
                      zlink::pipe_t **source_pipe_out_,
                      pipe_t::read_admission_fn *admission_,
                      void *admission_userdata_,
                      uint64_t *route_binding_token_out_) ZLINK_OVERRIDE;
    bool xhas_in () ZLINK_OVERRIDE;
    bool xhas_out () ZLINK_OVERRIDE;
    void xread_activated (zlink::pipe_t *pipe_) ZLINK_FINAL;
    void xpipe_terminated (zlink::pipe_t *pipe_) ZLINK_FINAL;
    int xsetsockopt (int option_, const void *optval_, size_t optvallen_) ZLINK_FINAL;
    int stream_mark_raw_part_receive () ZLINK_OVERRIDE;
    std::recursive_mutex *api_sync_mutex () ZLINK_OVERRIDE;
#ifdef ZLINK_HAVE_UDP
    int send_unreliable (const zlink_routing_id_t *target_, uint8_t channel_,
                         uint16_t generation_, uint16_t header_length_,
                         const void *body_, size_t size_);
#endif

    // Pull one decoded PACKET-mode record. The public C adapter validates its
    // aggregate outputs, then calls this owner to apply the ordinary socket
    // receive timeout and transfer header/body ownership together.
    int recv_packet (zlink_routing_id_t *source_rid_out_,
                     zlink::msg_t *header_out_,
                     zlink::msg_t *body_out_,
                     int flags_);

  private:
    bool xsend_writable_target_ready (
      const zlink_routing_id_t *target_rid_or_null_) ZLINK_OVERRIDE;
    bool xsend_writable_target_known (
      const zlink_routing_id_t *target_rid_or_null_) ZLINK_OVERRIDE;
    bool xsend_writable_target_for_pipe (
      zlink::pipe_t *pipe_, zlink_routing_id_t *target_rid_out_) ZLINK_OVERRIDE;

    enum
    {
        route_shard_count = 64
    };

    // One shared route reference owns one pipe lifetime reference. Immutable
    // shard snapshots share these references while a writer replaces a map.
    struct route_pipe_release_t
    {
        void operator() (zlink::pipe_t *pipe_) const;
    };

    struct route_shard_t
    {
        typedef std::shared_ptr<zlink::pipe_t> route_ref_t;
        typedef std::map<uint32_t, route_ref_t> routes_t;

        route_shard_t () : snapshot (new routes_t) {}

        std::shared_ptr<const routes_t> snapshot;
    };

    typedef std::shared_ptr<const route_shard_t::routes_t> route_snapshot_t;

    struct packet_record_t
    {
        // Only ever constructed in place (std::deque::emplace_back) and
        // accessed by reference (front/back); std::deque never relocates
        // existing elements on push/pop at its ends, so this record is never
        // copied or moved.
        packet_record_t ();
        ~packet_record_t ();

        uint32_t source_rid;
        zlink::msg_t header;
        zlink::msg_t body;
        uint64_t accounted_bytes;

        ZLINK_NON_COPYABLE_NOR_MOVABLE (packet_record_t)
    };

    route_shard_t &route_shard_for (uint32_t routing_id_);
    // The caller owns the lifecycle public turn, which serializes snapshot
    // acquisition and publication without a hot-path shard mutex.
    static zlink::pipe_t *find_route (const route_shard_t &shard_,
                                      uint32_t routing_id_);
    bool publish_route_locked (uint32_t routing_id_,
                               zlink::pipe_t *pipe_);
    void unpublish_routes_for_pipe_locked (
      zlink::pipe_t *pipe_, std::vector<route_snapshot_t> *retired_snapshots_);
    bool identify_peer (pipe_t *pipe_, bool locally_initiated_);
    void maybe_emit_connect_event (pipe_t *pipe_);
    void queue_stream_notify (uint32_t routing_id_);
    bool packet_queue_at_limit () const;
    int enqueue_packet (uint32_t source_rid_,
                        zlink::msg_t *header_,
                        zlink::msg_t *body_);
    int decode_packet_bytes (uint32_t source_rid_,
                             zlink::msg_t *raw_,
                             zlink::pipe_t *source_pipe_,
                             size_t start_offset_,
                             size_t *next_offset_out_);
    int pump_packet_receive_queue ();
    int xrecv_packet_header (zlink::msg_t *header_out_);
    void clear_packet_receive_queue ();
    void clear_pending_packet_input ();
    fq_t _fq;

    std::deque<uint32_t> _stream_notify_routing_ids;

    std::deque<packet_record_t> _packet_receive_queue;
    uint64_t _packet_receive_accounted_bytes;
    zlink::msg_t _packet_pending_input;
    size_t _packet_pending_input_offset;
    zlink::pipe_t *_packet_pending_input_pipe;
    uint32_t _packet_pending_input_rid;
    bool _packet_pending_input_valid;
    zlink::msg_t _packet_recv_body;
    uint32_t _packet_recv_rid;
    bool _packet_recv_body_ready;

    zlink::pipe_t *_current_out;
    bool _more_out;

    std::atomic<uint32_t> _next_integral_routing_id;
    std::mutex _route_publication_mutex;
    route_shard_t _route_shards[route_shard_count];

    mutable std::recursive_mutex _api_mutex;

    ZLINK_NON_COPYABLE_NOR_MOVABLE (stream_t)
};
}

#endif
