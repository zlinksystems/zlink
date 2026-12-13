/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_WINDOWS_HPP_INCLUDED__
#define __ZLINK_WINDOWS_HPP_INCLUDED__

#ifndef _CRT_SECURE_NO_WARNINGS
#define _CRT_SECURE_NO_WARNINGS
#endif
#ifndef NOMINMAX
#define NOMINMAX // Macros min(a,b) and max(a,b)
#endif

//  Set target version to Windows Server 2008, Windows Vista or higher.
//  Windows XP (0x0501) is supported but without client & server socket types.
#if !defined _WIN32_WINNT && !defined ZLINK_HAVE_WINDOWS_UWP
#define _WIN32_WINNT 0x0600
#endif

#ifdef __MINGW32__
//  Require Windows XP or higher with MinGW for getaddrinfo().
#if (_WIN32_WINNT >= 0x0501)
#else
#error You need at least Windows XP target
#endif
#endif

#include <winsock2.h>
#include <windows.h>
#include <mswsock.h>
#include <iphlpapi.h>

#if !defined __MINGW32__
// mstcpip.h declares the RtlIpv6* string helpers that msquic.h uses only when
// ws2ipdef.h came first (#ifdef _WS2IPDEF_); include it before mstcpip.h.
#include <ws2ipdef.h>
#include <mstcpip.h>
#endif

//  Workaround missing mstcpip.h in mingw32 (MinGW64 provides this)
//  __MINGW64_VERSION_MAJOR is only defined when using in mingw-w64
#if defined __MINGW32__ && !defined SIO_KEEPALIVE_VALS && !defined __MINGW64_VERSION_MAJOR
struct tcp_keepalive
{
    u_long onoff;
    u_long keepalivetime;
    u_long keepaliveinterval;
};
#define SIO_KEEPALIVE_VALS _WSAIOW (IOC_VENDOR, 4)
#endif

#include <ws2tcpip.h>
#include <ipexport.h>
#if !defined _WIN32_WCE
#include <process.h>
#endif

// Windows 10 1709 and later expose AF_UNIX sockets through Winsock.  Keep
// this capability separate from ZLINK_HAVE_IPC: IPC transport remains a
// public feature decision, while the internal signaler can use AF_UNIX when
// the running Windows SDK provides it.
#if !defined ZLINK_HAVE_WINDOWS_UWP && defined AF_UNIX
#define ZLINK_HAVE_WINDOWS_AF_UNIX
#endif

#if defined ZLINK_IOTHREAD_POLLER_USE_POLL || defined ZLINK_POLL_BASED_ON_POLL
static inline int poll (struct pollfd *pfd, unsigned long nfds, int timeout)
{
    return WSAPoll (pfd, nfds, timeout);
}
#endif

//  In MinGW environment AI_NUMERICSERV is not defined.
#ifndef AI_NUMERICSERV
#define AI_NUMERICSERV 0x0400
#endif

//  In MSVC prior to v14, snprintf is not available
//  The closest implementation is the _snprintf_s function
#if defined(_MSC_VER) && _MSC_VER < 1900
#define snprintf(buffer_, count_, format_, ...)                                                    \
    _snprintf_s (buffer_, count_, _TRUNCATE, format_, __VA_ARGS__)
#endif

//  Workaround missing struct sockaddr_un in afunix.h.
//  Fix #3949.
#if (defined(ZLINK_HAVE_IPC) || defined(ZLINK_HAVE_WINDOWS_AF_UNIX))                    \
  && !defined(ZLINK_HAVE_STRUCT_SOCKADDR_UN)
struct sockaddr_un
{
    ADDRESS_FAMILY sun_family; /* AF_UNIX */
    char sun_path[108];        /* pathname */
};
#define ZLINK_HAVE_STRUCT_SOCKADDR_UN
#endif

#endif
