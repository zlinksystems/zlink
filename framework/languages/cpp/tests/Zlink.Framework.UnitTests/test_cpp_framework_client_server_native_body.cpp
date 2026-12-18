/* SPDX-License-Identifier: Elastic-2.0 */
#include "runtime/backend/raw_dealer_port.hpp"
#include "runtime/client_server/raw_client_server_owner.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/protocol/record_envelope.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <type_traits>

using namespace zlink::framework;

int main ()
{
    // Compile-time coverage ensures the backend accepts native parts directly.
    using parts_t = std::vector<zlink::message_t>;
    using send_t = task_t<zlink::submit_result_t> (detail::backend::raw_dealer_port_t::*) (parts_t);
    using reply_t = bool (detail::backend::raw_route_port_t::*) (
      const detail::backend::raw_received_t &, parts_t);
    [[maybe_unused]] send_t send = &detail::backend::raw_dealer_port_t::send_result;
    [[maybe_unused]] reply_t reply_api = &detail::backend::raw_route_port_t::reply;
    static_assert (std::is_same_v<
                   decltype (runtime::client_server::client_server_request_completion_t{}.payload),
                   zlink::message_t>);

    namespace protocol = runtime::protocol;
    const auto typed = serializer_registry_t{}.get<std::string> ();
    const std::string value (128 * 1024, 'Z');
    runtime::messaging::envelope_header_t header;
    header.kind = runtime::messaging::message_kind_t::response;
    header.channel_name = "native-body";
    header.message_name = "native.reply";

    // The default serializer writes into the final record backing storage.
    auto body = typed.serialize (value);
    const auto *address = body.bytes ().data ();
    std::array parts{
      runtime::messaging::envelope_codec_t{}.encode_channel_record (header, std::move (body))};
    const auto wire = protocol::decode_record (parts, protocol::record_kind_t::channel);
    assert (wire.payload.data () == address);
    runtime::client_server::client_server_request_completion_t completion;
    completion.payload = protocol::take_record_payload (std::move (parts.front ()), wire);
    assert (completion.payload.data () == address);
    assert (typed.deserialize (detail::encoded_payload_from_raw (completion.payload)) == value);

    auto serialized_reply = typed.serialize (value);
    const auto *reply_address = serialized_reply.bytes ().data ();
    auto filter_body = detail::encoded_payload_to_raw (serialized_reply);
    std::array reply{runtime::messaging::envelope_codec_t{}.encode_channel_record (
      header, std::move (filter_body), std::move (serialized_reply))};
    const auto reply_wire = protocol::decode_record (reply, protocol::record_kind_t::channel);
    assert (reply_wire.payload.data () == reply_address);

    std::array replaced{runtime::messaging::envelope_codec_t{}.encode_channel_record (
      header, zlink::message_t::from ("42"), typed.serialize (value))};
    const auto replaced_wire = protocol::decode_record (replaced, protocol::record_kind_t::channel);
    assert (std::ranges::equal (replaced_wire.payload,
                                std::as_bytes (std::span (std::string_view ("42")))));

    // A large valid header outgrows the reserved prefix and keeps the exact payload bytes.
    header.metadata = {{"tag", std::string (600, 'a')}};
    auto large_body = typed.serialize (value);
    std::array large{runtime::messaging::envelope_codec_t{}.encode_channel_record (
      header, std::move (large_body))};
    const auto fallback = protocol::decode_record (large, protocol::record_kind_t::channel);
    auto moved = protocol::take_record_payload (std::move (large.front ()), fallback);
    assert (typed.deserialize (detail::encoded_payload_from_raw (moved)) == value);
}
