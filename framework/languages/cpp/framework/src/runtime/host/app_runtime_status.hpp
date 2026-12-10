/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include <zlink/framework/contracts/monitoring/framework_runtime.hpp>

#include <memory>

namespace zlink::framework::runtime
{
class listener_status_registry_t;
} // namespace zlink::framework::runtime

namespace zlink::framework::detail
{

struct app_state_t;
class framework_runtime_status_source_t;

class public_framework_runtime_t final : public framework_runtime_t
{
  public:
    explicit public_framework_runtime_t (app_state_t &state);

    ~public_framework_runtime_t () override;

    framework_runtime_status_t status () const override;

    void reset_capacity_metrics () override;

    listener_status_t listener_status (listener_kind_t kind, std::string name) const override;

    std::vector<http_listener_status_t> http_listener_statuses () const override;

    std::unique_ptr<runtime_observation_t>
    observe (std::size_t capacity,
             std::function<void (const observed_status_t<framework_runtime_status_t> &)> observer)
      override;

  private:
    std::shared_ptr<framework_runtime_status_source_t> _source;
    std::shared_ptr<runtime::listener_status_registry_t> _listeners;
};

} // namespace zlink::framework::detail
