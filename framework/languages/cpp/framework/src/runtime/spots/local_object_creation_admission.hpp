/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

namespace zlink::framework::detail
{
struct local_object_creation_admission_t
{
    bool owns;
    bool waited;
};
} // namespace zlink::framework::detail
