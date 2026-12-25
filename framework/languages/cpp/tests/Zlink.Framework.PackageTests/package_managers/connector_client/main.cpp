#include "../services/messages.hpp"

#include <zlink/stream_connector.hpp>
#include <zlink/stream_connector/codecs/auto_codec.hpp>

#include <chrono>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>

namespace sc = zlink::stream_connector;

template <typename TResult> void require (const TResult &result, const char *what)
{
    if (!result)
        throw std::runtime_error (std::string (what) + ": "
                                  + (result.error () ? result.error ()->message : "failed"));
}

int main ()
{
    try {
        sc::connector_options_t options;
        options.typed_codec = sc::json_typed_codec ();
        options.endpoint = "tcp://127.0.0.1:7421";
        options.connect_timeout = std::chrono::seconds (5);
        options.request_timeout = std::chrono::seconds (5);
        options.dispatch_mode = sc::dispatch_mode_t::immediate;

        auto connector = sc::connector_factory_t::create (options);
        require (connector.connect (), "connect");
        auto reply = connector.request (ping_t{"installed connector"}).submit<pong_t> ();
        require (reply, "request");
        const std::string text = reply.value ().text;
        require (connector.close (), "close");
        std::cout << "reply: " << text << std::endl;
        return text == "pong: installed connector" ? 0 : 1;
    }
    catch (const std::exception &error) {
        std::cerr << "connector client failed: " << error.what () << std::endl;
        return 1;
    }
}
