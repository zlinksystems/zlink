#include <zlink/locations/etcd.hpp>
#include <zlink/framework/contracts/dispatch/task.hpp>
#include <zlink/framework/contracts/locations/stores.hpp>

#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <string>
#include <utility>
#include <variant>
#include <vector>

int main ()
{
    zlink::framework::etcd::etcd_location_options_t options;
    const char *endpoints = std::getenv ("ZLINK_ETCD_ENDPOINTS");
    if (endpoints && *endpoints)
        options.endpoints.emplace_back (endpoints);
    else
        options.endpoints.emplace_back ("http://127.0.0.1:2379");
    const char *ns = std::getenv ("ZLINK_ETCD_NAMESPACE");
    options.key_namespace = ns && *ns ? ns : "zlink-package-consumer";
    zlink::framework::completion_owner_t completion_owner;
    zlink::framework::etcd::etcd_location_store_t store (std::move (options));

    if (!endpoints || !*endpoints)
        return 0;

    using namespace zlink::framework;
    const store_key_t key{"prebuilt-consumer-roundtrip"};
    const std::string value = "zlink-etcd-package-consumer";
    std::vector<std::byte> bytes (value.size ());
    for (std::size_t i = 0; i < value.size (); ++i)
        bytes[i] = static_cast<std::byte> (value[i]);

    auto write = store.write ({.mutations = {store_put_t{key, bytes, {}}}})
                   .result_for (std::chrono::seconds (10));
    if (!write || !std::holds_alternative<store_write_applied_t> (write->value ()))
        return 1;

    auto read = store.read (key).result_for (std::chrono::seconds (10));
    if (!read || !std::holds_alternative<store_found_t> (read->value ()))
        return 1;
    if (std::get<store_found_t> (read->value ()).value.bytes != bytes)
        return 1;
    return 0;
}
