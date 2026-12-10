/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/monitoring/framework_runtime.hpp>

#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/execution/state_lane.hpp"

#include <chrono>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace zlink::framework::runtime::protocol
{
// Defined in runtime/protocol/service_wire_codec.hpp; this header only holds it by
// pointer so its includers do not inherit the wire codec's include set.
struct client_server_server_admission_t;
} // namespace zlink::framework::runtime::protocol

namespace zlink::framework::runtime
{
class listener_status_registry_t final
{
  public:
    // Published ClientServer Server descriptor: an immutable value replaced as a whole.
    using client_server_descriptor_ptr_t =
      std::shared_ptr<const protocol::client_server_server_admission_t>;

    void update (listener_kind_t kind,
                 std::string name,
                 std::string endpoint,
                 client_server_descriptor_ptr_t client_server_descriptor = {})
    {
        if (name.empty () || endpoint.empty ())
            return;
        _lane
          .run ([&] {
              listener_status_t status{kind, name, std::move (endpoint),
                                       std::chrono::system_clock::now ()};
              _listeners[kind].insert_or_assign (
                std::move (name),
                entry_t{std::move (status), std::move (client_server_descriptor)});
          })
          .get ();
    }

    void update_client_server_descriptor (const std::string &name,
                                          client_server_descriptor_ptr_t descriptor)
    {
        _lane
          .run ([&] {
              const auto kind = _listeners.find (listener_kind_t::client_server);
              if (kind == _listeners.end ())
                  return;
              const auto found = kind->second.find (name);
              if (found != kind->second.end ())
                  found->second.client_server_descriptor = std::move (descriptor);
          })
          .get ();
    }

    void remove (listener_kind_t kind, const std::string &name) noexcept
    {
        _lane
          .run ([&] {
              const auto found = _listeners.find (kind);
              if (found == _listeners.end ())
                  return;
              found->second.erase (name);
              if (found->second.empty ())
                  _listeners.erase (found);
          })
          .get ();
    }

    std::optional<listener_status_t> find (listener_kind_t kind, const std::string &name) const
    {
        return _lane
          .run ([&] () -> std::optional<listener_status_t> {
              const auto kind_found = _listeners.find (kind);
              if (kind_found == _listeners.end ())
                  return std::nullopt;
              const auto found = kind_found->second.find (name);
              if (found == kind_found->second.end ())
                  return std::nullopt;
              auto status = found->second.status;
              status.observed_at = std::chrono::system_clock::now ();
              return status;
          })
          .get ();
    }

    // Null when no Server descriptor is published under this name.
    client_server_descriptor_ptr_t client_server_descriptor (const std::string &name) const
    {
        return _lane
          .run ([&] () -> client_server_descriptor_ptr_t {
              const auto kind = _listeners.find (listener_kind_t::client_server);
              if (kind == _listeners.end ())
                  return nullptr;
              const auto found = kind->second.find (name);
              if (found == kind->second.end ())
                  return nullptr;
              return found->second.client_server_descriptor;
          })
          .get ();
    }

    void add_http (http_listener_status_t status)
    {
        _lane.run ([&] { _http_listeners.push_back (std::move (status)); }).get ();
    }

    void clear_http () noexcept
    {
        _lane.run ([&] { _http_listeners.clear (); }).get ();
    }

    std::vector<http_listener_status_t> http_listeners () const
    {
        return _lane.run ([&] { return _http_listeners; }).get ();
    }

  private:
    struct entry_t
    {
        listener_status_t status;
        client_server_descriptor_ptr_t client_server_descriptor;
    };

    mutable runtime::state_lane_t _lane;
    std::map<listener_kind_t, std::map<std::string, entry_t>> _listeners;
    std::vector<http_listener_status_t> _http_listeners;
};

} // namespace zlink::framework::runtime
