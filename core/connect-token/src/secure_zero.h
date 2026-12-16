/* SPDX-License-Identifier: MPL-2.0 */
#ifndef ZLINK_UDP_ISSUER_SECURE_ZERO_H
#define ZLINK_UDP_ISSUER_SECURE_ZERO_H

#include <stddef.h>
#include <string.h>
#ifdef _WIN32
#  include <windows.h>
#endif

static inline void zlink_udp_secure_zero(void *buffer, size_t size)
{
#if defined(_WIN32)
    SecureZeroMemory(buffer, size);
#elif defined(ZLINK_UDP_HAVE_EXPLICIT_BZERO)
    explicit_bzero(buffer, size);
#else
    volatile unsigned char *bytes = (volatile unsigned char *) buffer;
    while (size != 0) {
        *bytes++ = 0;
        --size;
    }
#endif
}

#endif
