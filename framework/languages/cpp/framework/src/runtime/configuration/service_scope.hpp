/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/configuration/services.hpp>

namespace zlink::framework::detail
{

enum class service_scope_kind_t
{
    handler_invocation = 0,
    stream_session = 1,
    spot_activation = 2,
    entry_spot = 3,
    actor_creation = 4
};

class service_scope_access_t
{
  public:
    template <typename T> static std::shared_ptr<T> resolve_shared (service_provider_t &provider)
    {
        return std::static_pointer_cast<T> (provider.resolve (std::type_index (typeid (T))));
    }

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    static inline thread_local void (*before_store_release_for_test) () = nullptr;
    static void with_registry_turn (service_provider_t &provider,
                                    const std::function<void ()> &action);
#endif

    static void release_store_instances (service_provider_t &provider);

    static service_provider_t create_child (service_provider_t &provider,
                                            service_scope_kind_t kind);
    static void close_and_recycle (service_provider_t &provider) noexcept;
    static service_scope_kind_t kind (const service_provider_t &provider) noexcept;
    // Shares the resolved instance's ownership with a runtime whose late
    // operations may outlive the provider handle that resolved it.
    template <typename T>
    static std::shared_ptr<T> get_required_shared (service_provider_t &provider)
    {
        return std::static_pointer_cast<T> (provider.resolve (std::type_index (typeid (T))));
    }
};

class service_scope_t
{
  public:
    static service_scope_t
    create (service_provider_t &provider,
            service_scope_kind_t kind = service_scope_kind_t::handler_invocation);

    explicit service_scope_t (service_provider_t provider);
    ~service_scope_t ();

    service_scope_t (service_scope_t &&) noexcept;
    service_scope_t &operator= (service_scope_t &&) noexcept;
    service_scope_t (const service_scope_t &) = delete;
    service_scope_t &operator= (const service_scope_t &) = delete;

    template <typename T> T &get_required () { return _provider.get_required<T> (); }

    service_provider_t &provider () noexcept { return _provider; }
    service_scope_kind_t kind () const noexcept;
    void close () noexcept;

  private:
    service_provider_t _provider;
};

} // namespace zlink::framework::detail
