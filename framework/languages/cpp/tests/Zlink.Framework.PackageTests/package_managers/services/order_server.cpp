#include "orders.pb.h"

#include <zlink/framework.hpp>

namespace fw = zlink::framework;
using zlink::package_test::PriceOrderReq;
using zlink::package_test::PriceOrderRes;

class price_order_handler_t
{
  public:
    using request_type = PriceOrderReq;
    using reply_type = PriceOrderRes;

    reply_type handle (const request_type &request)
    {
        PriceOrderRes reply;
        reply.set_order_id (request.order_id ());
        std::int64_t total = 0;
        for (int index = 0; index < request.item_prices_size (); ++index) {
            total += request.item_prices (index);
            (*reply.mutable_lines ())["item-" + std::to_string (index)] =
              request.item_prices (index);
        }
        reply.set_total (total);
        return reply;
    }
};

int main (int argc, char **argv)
{
    auto app = fw::app_t::create ();
    app.add_zlink_framework ([] (fw::zlink_framework_options_t &options) {
        auto mesh = options.add_route_mesh ("orders")
                      .listen ("tcp://127.0.0.1:7311")
                      .set_object_role (fw::object_role_t::none)
                      .set_routing_id (zlink::routing_id_t::from ("order-server"))
                      .set_advertise_host ("127.0.0.1");
        mesh.channel_name ("pricing")
          .server ()
          .add_request_handler<price_order_handler_t, PriceOrderReq, PriceOrderRes> ();
    });
    return app.run (argc, argv);
}
