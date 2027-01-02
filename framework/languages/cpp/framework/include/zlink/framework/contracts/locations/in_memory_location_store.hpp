/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/locations/stores.hpp>

#include <memory>

namespace zlink::framework
{

namespace detail
{
struct in_memory_location_store_access_t;
}

class in_memory_location_store_t final : public location_store_t
{
    friend struct detail::in_memory_location_store_access_t;

  public:
    in_memory_location_store_t ();
    ~in_memory_location_store_t () override;

    in_memory_location_store_t (const in_memory_location_store_t &) = delete;
    in_memory_location_store_t &operator= (const in_memory_location_store_t &) = delete;
    in_memory_location_store_t (in_memory_location_store_t &&) = delete;
    in_memory_location_store_t &operator= (in_memory_location_store_t &&) = delete;

    task_t<store_read_result_t> read (store_key_t key) override;
    task_t<store_write_result_t> write (store_write_request_t request) override;
    task_t<store_scan_result_t> scan (store_scan_request_t request) override;

  private:
    struct impl_t;
    explicit in_memory_location_store_t (std::shared_ptr<impl_t> impl);
    std::shared_ptr<impl_t> _impl;
};

} // namespace zlink::framework
