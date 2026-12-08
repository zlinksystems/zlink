# SPDX-License-Identifier: MPL-2.0
# Shared source locations for the UDP tree and standalone Unity builds.
if(NOT DEFINED ZLINK_UDP_EXTERNAL_DIR)
    set(ZLINK_UDP_EXTERNAL_DIR "${UDP_DIR}/external")
endif()
if(NOT DEFINED ZLINK_UDP_BOOST_DIR)
    set(ZLINK_UDP_BOOST_DIR "${UDP_DIR}/../external/boost")
endif()
