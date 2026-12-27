#include <zlink/locations/etcd.hpp>

#include <cstdlib>
#include <utility>

int main ()
{
    zlink::framework::etcd::etcd_location_options_t options;
    if (const char *endpoints = std::getenv ("ZLINK_ETCD_ENDPOINTS"); endpoints && *endpoints)
        options.endpoints.emplace_back (endpoints);
    else
        options.endpoints.emplace_back ("http://127.0.0.1:2379");
    options.key_namespace = "zlink-package-consumer";
    zlink::framework::etcd::etcd_location_store_t store (std::move (options));
    return 0;
}
