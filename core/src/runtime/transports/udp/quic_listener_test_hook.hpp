/* SPDX-License-Identifier: MPL-2.0 */

#pragma once

#ifdef ZLINK_BUILD_TESTS
#include <cstddef>

namespace zlink
{
using quic_receive_blocked_test_hook_fn = void (*) (std::size_t pending_chunk_bytes_);
void set_quic_receive_blocked_test_hook (quic_receive_blocked_test_hook_fn hook_);
}
#endif
