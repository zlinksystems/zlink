/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_ROUTING_ID_HASH_HPP_INCLUDED__
#define __ZLINK_ROUTING_ID_HASH_HPP_INCLUDED__

#include <random>
#include <stddef.h>
#include <stdint.h>

namespace zlink
{
inline uint64_t routing_id_hash_seed ()
{
    static const uint64_t seed = [] () {
        std::random_device random;
        return (static_cast<uint64_t> (random ()) << 32) ^ random ();
    }();
    return seed;
}

inline size_t routing_id_hash (const unsigned char *data_, size_t size_)
{
    uint64_t hash = 14695981039346656037ULL ^ routing_id_hash_seed ();
    for (size_t i = 0; i < size_; ++i) {
        hash ^= data_[i];
        hash *= 1099511628211ULL;
    }
    return static_cast<size_t> (hash);
}
}

#endif
