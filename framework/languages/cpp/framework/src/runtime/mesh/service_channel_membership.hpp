/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/mesh/service_topology_registry.hpp"
#include <algorithm>
#include <memory>
#include <string>

namespace zlink::framework::runtime::mesh
{

template <typename Channels>
auto find_service_channel_in (Channels &channels, const std::string &channel_name)
{
    const auto found =
      std::lower_bound (channels.begin (), channels.end (), channel_name,
                        [] (const service_channel_descriptor_t &channel, const std::string &name) {
                            return channel.name < name;
                        });
    return found != channels.end () && found->name == channel_name ? std::addressof (*found)
                                                                   : nullptr;
}

template <typename Descriptor>
auto find_service_channel (Descriptor &descriptor, const std::string &channel_name)
{
    return find_service_channel_in (descriptor.channels, channel_name);
}

} // namespace zlink::framework::runtime::mesh
