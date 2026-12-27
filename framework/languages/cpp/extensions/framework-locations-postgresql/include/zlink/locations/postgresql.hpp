/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/locations/stores.hpp>
#include <memory>

namespace zlink::framework::postgresql
{
struct postgresql_location_options_t
{
    std::string connection_string;
    std::string schema{"zlink"};
    std::string key_namespace;
    std::chrono::milliseconds operation_timeout{5000};
};

class postgresql_location_store_t final : public location_store_t
{
  public:
    explicit postgresql_location_store_t (postgresql_location_options_t options);
    ~postgresql_location_store_t () override;

    task_t<store_read_result_t> read (store_key_t key) override;
    task_t<store_write_result_t> write (store_write_request_t request) override;
    task_t<store_scan_result_t> scan (store_scan_request_t request) override;

  private:
    postgresql_location_store_t (const postgresql_location_store_t &) = delete;
    postgresql_location_store_t &operator= (const postgresql_location_store_t &) = delete;
    struct impl_t;
    std::shared_ptr<impl_t> _impl;
};

;
} // namespace zlink::framework::postgresql
