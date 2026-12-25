#include "orders.pb.h"

#include <zlink/framework.hpp>

#include <string>

namespace fw = zlink::framework;
using zlink::package_test::PriceOrderReq;
using zlink::package_test::PriceOrderRes;

// GET /orders/{id} asks the order server for a price over Protobuf.
class order_http_handler_t
{
  public:
    explicit order_http_handler_t (fw::route_client_t &routes) : _routes (routes) {}

    fw::task_t<fw::http_response_t> handle (const fw::http_request_t &request)
    {
        PriceOrderReq order;
        order.set_order_id (request.route_values.at ("id"));
        for (const std::int64_t price : {1200, 300, 45})
            order.add_item_prices (price);
        auto reply =
          co_await _routes.request_to_channel ("pricing", order).template async<PriceOrderRes> ();
        co_return fw::http_response_t{200,
                                      "\"order=" + reply.order_id ()
                                        + " total=" + std::to_string (reply.total ()) + " lines="
                                        + std::to_string (reply.lines ().size ()) + "\"",
                                      "application/json"};
    }

  private:
    fw::route_client_t &_routes;
};

int main (int argc, char **argv)
{
    auto app = fw::app_t::create ();
    app.add_zlink_framework ([] (fw::zlink_framework_options_t &options) {
        auto mesh = options.add_route_mesh ("orders")
                      .listen ("tcp://127.0.0.1:7312")
                      .set_object_role (fw::object_role_t::none)
                      .set_routing_id (zlink::routing_id_t::from ("order-client"))
                      .set_advertise_host ("127.0.0.1");
        mesh.channel_name ("pricing").client ();
        mesh.peer_connections ().connect ("tcp://127.0.0.1:7311");
        options.http ()
          .listen ("http://127.0.0.1:5093")
          .map_get<order_http_handler_t> ("/orders/{id}");
    });
    return app.run (argc, argv);
}
