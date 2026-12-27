/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

namespace zlink::framework::runtime
{

template <typename T, typename Tag = T> T &process_lifetime_storage ()
{
#if defined(_WIN32) && defined(ZLINK_FRAMEWORK_CPP_SHARED)
    static auto *storage = new T ();
    return *storage;
#else
    static T storage;
    return storage;
#endif
}

} // namespace zlink::framework::runtime
