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

int main (int, char **)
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

    // The experiment's serializer stages bytes separately. The received payload must retain
    // its address in the Core record even after the original message is transferred.
    auto body = typed.serialize (value);
    std::array parts{
      runtime::messaging::envelope_codec_t{}.encode_channel_record (header, body.bytes ())};
    const auto wire = protocol::decode_record (parts, protocol::record_kind_t::channel);
    const auto *address = wire.payload.data ();
    runtime::client_server::client_server_request_completion_t completion;
    completion.payload = protocol::take_record_payload (std::move (parts.front ()), wire);
    assert (completion.payload.data () == address);
    assert (typed.deserialize (detail::encoded_payload_from_raw (completion.payload)) == value);

    // A large valid header keeps the exact payload bytes.
    header.metadata = {{"tag", std::string (600, 'a')}};
    auto large_body = typed.serialize (value);
    std::array large{
      runtime::messaging::envelope_codec_t{}.encode_channel_record (header, large_body.bytes ())};
    const auto fallback = protocol::decode_record (large, protocol::record_kind_t::channel);
    auto moved = protocol::take_record_payload (std::move (large.front ()), fallback);
    assert (typed.deserialize (detail::encoded_payload_from_raw (moved)) == value);
    return 0;
}
