/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/locations/redis.hpp>
#include <gtest/gtest.h>
#include <sw/redis++/redis++.h>

namespace zlink::framework::test
{
class redis_test_namespace_t
{
  public:
    explicit redis_test_namespace_t (redis::redis_location_options_t options) :
        options (std::move (options))
    {
    }

    ~redis_test_namespace_t ()
    {
        try {
            sw::redis::Redis redis (
              redis::detail::normalize_connection_string (options.connection_string));
            sw::redis::Cursor cursor = 0;
            do {
                std::vector<std::string> keys;
                cursor = redis.scan (cursor, options.key_prefix + ":*", std::back_inserter (keys));
                if (!keys.empty ())
                    redis.del (keys.begin (), keys.end ());
            } while (cursor != 0);
        }
        catch (const sw::redis::Error &error) {
            ADD_FAILURE () << "Removing test Redis keys failed: " << error.what ();
        }
    }

    const redis::redis_location_options_t options;
};
} // namespace zlink::framework::test
