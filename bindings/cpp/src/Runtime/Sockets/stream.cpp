/* SPDX-License-Identifier: MPL-2.0 */

#include <zlink/Contracts/Sockets/stream_socket.hpp>
#include <Runtime/Core/routing_id_access.hpp>
#include <Runtime/Native/message_access.hpp>
#include <Runtime/Native/socket_handle.hpp>
#include <Runtime/Sockets/detail.hpp>
#include <Runtime/Sockets/socket_access.hpp>
#include <Runtime/Messaging/operation_state.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>

#include <stdexcept>
#include <utility>

namespace zlink
{

stream_socket_t::stream_socket_t (context_t &ctx_) :
    routed_message_socket_t (ctx_, socket_type::stream)
{
}

send_operation_t stream_socket_t::send (const routing_id_t &target_rid_)
{
    auto state_ptr = detail::acquire_state ();
    state_ptr->kind = detail::operation_kind_t::raw_routed_send;
    detail::bind_runtime_state (state_ptr->raw, detail::runtime_state (*this));
    state_ptr->raw.target.first_rid = target_rid_;
    return send_operation_t (std::move (state_ptr));
}

bool stream_socket_t::send_unreliable (const routing_id_t &target_rid_,
                                       uint8_t channel_,
                                       uint16_t binding_generation_,
                                       uint16_t header_length_,
                                       std::span<const uint8_t> body_)
{
    auto *owner = detail::socket_access_t::native_owner (*this);
    detail::require_submit_open (owner != nullptr);
    detail::socket_call_t call (*owner);
    const auto rid = detail::routing_id_native_value (target_rid_);
    const auto result = static_cast<submit_result_t> (zlink_stream_send_unreliable (
      call.handle (), &rid, channel_, binding_generation_, header_length_, body_.data (), body_.size ()));
    if (result == submit_result_t::not_supported)
        return false;
    if (result != submit_result_t::ok)
        throw submit_error_t (result, zlink_errno ());
    return true;
}

std::optional<stream_udp_message_info_t> stream_packet_t::udp_message_info () const
{
    if (!_header)
        return std::nullopt;
    zlink_stream_udp_message_info_t info{};
    info.size = sizeof (info);
    const auto result = static_cast<config_result_t> (
      zlink_stream_get_udp_message_info (detail::native_handle (*_header), &info));
    if (result != config_result_t::ok)
        throw config_error_t (result, zlink_errno ());
    if (!info.unreliable)
        return std::nullopt;
    return stream_udp_message_info_t{info.sequence, info.binding_generation, info.channel};
}

int stream_socket_t::recv (received_t &out_, recv_flags_t flags_)
{
    return socket_t::receive (out_, flags_);
}

stream_packet_t::~stream_packet_t ()
{
    close ();
}

stream_packet_t::stream_packet_t (stream_packet_t &&other_) noexcept
{
    if (!other_._receiving.load (std::memory_order_acquire)) {
        _routing_id = std::exchange (other_._routing_id, std::nullopt);
        _header = std::exchange (other_._header, std::nullopt);
        _body = std::exchange (other_._body, std::nullopt);
    }
}

stream_packet_t &stream_packet_t::operator= (stream_packet_t &&other_) noexcept
{
    if (this == &other_)
        return *this;
    close ();
    if (!other_._receiving.load (std::memory_order_acquire)) {
        _routing_id = std::exchange (other_._routing_id, std::nullopt);
        _header = std::exchange (other_._header, std::nullopt);
        _body = std::exchange (other_._body, std::nullopt);
    }
    return *this;
}

bool stream_packet_t::empty () const noexcept
{
    return !_routing_id && !_header && !_body;
}

const std::optional<routing_id_t> &stream_packet_t::routing_id () const noexcept
{
    return _routing_id;
}

message_t &stream_packet_t::header ()
{
    if (!_header)
        throw std::logic_error ("stream packet has no header");
    return *_header;
}

message_t &stream_packet_t::body ()
{
    if (!_body)
        throw std::logic_error ("stream packet has no body");
    return *_body;
}

void stream_packet_t::close () noexcept
{
    _routing_id.reset ();
    _header.reset ();
    _body.reset ();
}

bool stream_socket_t::recv_packet (stream_packet_t &out_, recv_flags_t flags_)
{
    bool expected = false;
    if (!out_._receiving.compare_exchange_strong (
          expected, true, std::memory_order_acq_rel, std::memory_order_acquire))
        throw recv_error_t (recv_result_t::invalid_state, EBUSY);

    struct receive_claim_t
    {
        std::atomic<bool> &claim;
        ~receive_claim_t () { claim.store (false, std::memory_order_release); }
    } claim{out_._receiving};

    out_.close ();
    recv_result_t admission;
    detail::socket_call_t call (detail::socket_access_t::native_owner (*this), admission);
    if (admission != recv_result_t::ok)
        throw recv_error_t (admission, zlink_errno ());
    message_t header;
    message_t body;
    const zlink_routing_id_t *source_rid = nullptr;
    const recv_result_t result = static_cast<recv_result_t> (zlink_stream_recv_packet (
      call.handle (), &source_rid, detail::native_handle (header),
      detail::native_handle (body),
      static_cast<zlink_recv_flags_t> (static_cast<int> (flags_))));
    if (result == recv_result_t::no_data)
        return false;
    if (result != recv_result_t::ok)
        throw recv_error_t (result, zlink_errno ());
    if (!source_rid || source_rid->size == 0)
        throw recv_error_t (recv_result_t::internal_error, EPROTO);

    detail::refresh_payload_presence (header);
    detail::refresh_payload_presence (body);
    out_._routing_id.emplace (detail::native_routing_id (*source_rid));
    out_._header.emplace (std::move (header));
    out_._body.emplace (std::move (body));
    return true;
}

void stream_socket_t::set_routing_id (const routing_id_t &routing_id_)
{
    detail::set_routing_id_or_throw (detail::native_handle (*this), routing_id_);
}

void stream_socket_t::get_routing_id (routing_id_t &routing_id_) const
{
    detail::get_routing_id_or_throw (const_cast<void *> (detail::native_handle (*this)),
                                     routing_id_);
}

} // namespace zlink
