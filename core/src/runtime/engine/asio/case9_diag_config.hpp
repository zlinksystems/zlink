/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

// Force-included by the macOS Intel repeat job so all Asio translation units
// have the same handler tracking configuration.
#ifdef ZLINK_CASE9_DIAG
#define BOOST_ASIO_CUSTOM_HANDLER_TRACKING "case9_asio_tracking.hpp"
#endif
