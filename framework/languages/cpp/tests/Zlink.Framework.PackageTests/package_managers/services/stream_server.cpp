#include "messages.hpp"

#include <zlink/framework.hpp>

#include <string>

namespace fw = zlink::framework;

// Answers the Ping of connector_client.
class ping_session_t final : public fw::packet_stream_session_t
{
  public:
    fw::task_t<void> on_connected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }

    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &context,
                                const fw::message_t &payload) override
    {
        if (std::string (context.packet_name) == ping_t::packet_name) {
            const auto ping = payload.decode<ping_t> ();
            stream.reply_packet (fw::message_t::from (pong_t{"pong: " + ping.text})).async ();
        }
        co_return;
    }
};

int main (int argc, char **argv)
{
    auto app = fw::app_t::create ();
    app.add_zlink_framework ([] (fw::zlink_framework_options_t &options) {
        options.add_route_mesh ("stream")
          .listen ("tcp://127.0.0.1:7313")
          .set_object_role (fw::object_role_t::none)
          .set_routing_id (zlink::routing_id_t::from ("stream-server"))
          .set_advertise_host ("127.0.0.1");
        options.add_stream_node ("client-stream")
          .bind ("tcp://127.0.0.1:7421")
          .register_session<ping_session_t> ();
    });
    return app.run (argc, argv);
}
