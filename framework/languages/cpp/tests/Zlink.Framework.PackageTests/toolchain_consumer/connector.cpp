#include <zlink/stream_connector.hpp>
#include <zlink/stream_connector/codecs/auto_codec.hpp>

#include <string>
#include <tuple>

struct ping_t
{
    static constexpr const char *packet_name = "a-name-too-long-for-the-small-string-buffer";
    std::string text;
};
template <> struct zlink::json::dto_traits<ping_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("text", &ping_t::text)};
};

int main ()
{
    namespace connector = zlink::stream_connector;
    // Strings and vectors cross the library boundary in both directions.
    const auto packet = connector::codecs::encode_packet (ping_t{std::string (200, 'x')});
    auto client = connector::connector_factory_t::create (connector::connector_options_t{});
    const auto subscription = client.on<ping_t> ([] (const connector::message_t<ping_t> &) {});
    (void) subscription;
    return packet.name == ping_t::packet_name ? 0 : 1;
}
