/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework.hpp>

#include <gtest/gtest.h>

#include <cstddef>
#include <exception>
#include <string>
#include <string_view>
#include <typeindex>

namespace zlink::framework::test::spot_handler_same_name
{
class guest_t final : public actor_t
{
  public:
    actor_context_t &context () noexcept override { std::terminate (); }
    const actor_context_t &context () const noexcept override { std::terminate (); }
};

// What a Spot needs besides its handlers. No runtime opens it, so nothing calls these.
class handler_spot_t : public entry_spot_t<guest_t>
{
  public:
    entry_spot_context_t &context () noexcept override { std::terminate (); }
    const entry_spot_context_t &context () const noexcept override { std::terminate (); }
    void configure () override {}
    task_t<void> on_actor_joined (guest_t &) override { co_return; }
    task_t<void> on_leave_actor (guest_t &) override { co_return; }
};

// TSpot is in the unnamed namespace of the calling file, whose handlers record its name.
template <typename TSpot>
void expect_handlers_of_file (const spot_handler_registry_t &handlers, std::string_view file)
{
    service_collection_t services;
    auto provider = services.build_provider ();
    serializer_registry_t serializers;
    TSpot spot;
    guest_t guest;
    const auto message = zlink::message_t::from (std::string ("1"));

    EXPECT_TRUE (handlers.invoke_packet ("packet", spot, provider, serializers, message));
    EXPECT_EQ (file, spot.packet_file);
    EXPECT_TRUE (
      handlers.invoke_actor_packet ("actor-send", spot, guest, provider, serializers, message));
    EXPECT_EQ (file, spot.actor_send_file);
    EXPECT_TRUE (
      handlers.invoke_actor_packet ("actor-request", spot, guest, provider, serializers, message));
    EXPECT_EQ (file, spot.actor_request_file);

    // Registering an Actor type also adds the handlers of the Framework, which belong to no Spot.
    std::size_t registered = 0;
    for (const auto &handler : handlers.descriptors ()) {
        if (handler.handler_type == std::type_index (typeid (void)))
            continue;
        ++registered;
        EXPECT_EQ (std::type_index (typeid (TSpot)), handler.handler_type) << handler.packet_name;
    }
    EXPECT_EQ (4u, registered);
}
} // namespace zlink::framework::test::spot_handler_same_name
