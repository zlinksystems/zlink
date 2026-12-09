/* SPDX-License-Identifier: MPL-2.0 */
#include <Runtime/Options/socket_options_detail.hpp>

namespace zlink
{

bool stream_socket_options_t::notify () const
{
    return detail::get_typed_option_value<int> (detail::native_option_handle (_socket),
                                                 detail::stream_option_id::notify)
           != 0;
}

void stream_socket_options_t::notify (bool value)
{
    detail::set_typed_option_value<int> (detail::native_option_handle (_socket),
                                          detail::stream_option_id::notify, value ? 1 : 0);
}

stream_recv_mode_t stream_socket_options_t::recv_mode () const
{
    return static_cast<stream_recv_mode_t> (detail::get_typed_option_value<int> (
      detail::native_option_handle (_socket), detail::stream_option_id::recv_mode));
}

void stream_socket_options_t::recv_mode (stream_recv_mode_t mode)
{
    if (mode != stream_recv_mode_t::raw && mode != stream_recv_mode_t::packet)
        throw config_error_t (config_result_t::invalid_argument, EINVAL);
    detail::set_typed_option_value<int> (
      detail::native_option_handle (_socket), detail::stream_option_id::recv_mode,
      static_cast<int> (mode));
}

void stream_socket_options_t::udp_server_settings (std::span<const uint8_t, 32> key,
                                                   std::span<const uint8_t> previous_key,
                                                   uint64_t protocol_id,
                                                   std::string_view public_address)
{
    auto *handle = detail::native_option_handle (_socket);
    detail::ensure_config_handle (handle);
    const auto set = [handle] (zlink_stream_option_t option, const void *value, size_t size) {
        detail::throw_if_failed<config_error_t> (
          static_cast<config_result_t> (zlink_set_stream_option (handle, option, value, size)));
    };
    set (ZLINK_STREAM_OPT_UDP_PRIVATE_KEY, key.data (), key.size ());
    set (ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY,
         previous_key.empty () ? nullptr : previous_key.data (), previous_key.size ());
    set (ZLINK_STREAM_OPT_UDP_PROTOCOL_ID, &protocol_id, sizeof (protocol_id));
    if (!public_address.empty ())
        set (ZLINK_STREAM_OPT_UDP_PUBLIC_ADDRESS, public_address.data (), public_address.size ());
}

} // namespace zlink
