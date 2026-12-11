/* SPDX-License-Identifier: MPL-2.0 */

#include "precomp.h"

// MsQuic processes the peer transport parameters before the listener accepts
// the connection (crypto.c:1957-1979). Its event requires an external owner
// (datagram.c:293), and GetParam exposes only DATAGRAM_SEND_ENABLED.
// Compile with the embedded MsQuic target so the connection layout matches.
uint16_t zlink_msquic_datagram_max_send_length (HQUIC handle_)
{
    const QUIC_CONNECTION *connection = (const QUIC_CONNECTION *) handle_;
    return connection->Datagram.MaxSendLength;
}
