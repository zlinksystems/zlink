# Connect Token Verification

> Scope: the server Framework for STREAM sessions, and connect token issuers
> Issue: #85

When an assignment service sends a client to a particular server, that server has to check that a connection it
has never seen belongs to the assigned client. A connect token is a short-lived, sealed admission ticket from the
assignment service. The server opens the token inside its authentication handler, checks who it was issued to, for
which server, and when, and lets one token admit only one connection.

This document defines the values in a token, how the server verifies and consumes it, and what a session with token
verification may do before it is authenticated. All four language Frameworks behave the same way.

## 1. Where It Applies

- Verification is turned on per STREAM node registration. It is off by default, and this document does not affect a
  registration where it is off.
- A STREAM node opened on `udp://` must turn verification on. Otherwise startup fails with a configuration error.
- It is optional for a node opened on TCP, TLS, WS, or WSS. The rules are the same for every transport.
- Core does not open or check the token. A failed verification leaves the transport connection open.

## 2. Token

### 2.1 Issuing

A token is always 2,048 bytes. The `zlink_udp_issuer` library issues it through the C ABI function
`zlink_udp_issue_connect_token` (header `zlink_udp_issuer.h`). The Framework has no public issuing API in 0.37.0.

The issuer supplies the following.

| Value | Rule |
|---|---|
| Protocol ID | The same `uint64` as the server's `ProtocolId` setting |
| Client ID | The assigned client's `uint64` ID |
| Spot address | The one server address the client connects to. It must match the server's `SpotAddress` setting character for character |
| Lifetime | 1 to 60 seconds |
| User data | 256 bytes in the format of [§2.2](#22-user-data) |
| Sealing key | The same 32 bytes as the server's `Key` setting. While keys are being changed, it may equal `PreviousKey` instead ([§8](#8-changing-keys)) |

### 2.2 User Data

The 256 bytes of user data are protected by the seal. **The issuer fills them in the format below.** The C ABI does not
interpret this area, so a token that does not follow the format can be issued but ends verification with
`invalid_or_expired`.

| Position | Content |
|---|---|
| First 8 bytes | The current time at the call to the issuing function, in Unix seconds, `uint64` little-endian |
| Next 2 bytes | Application data length N, `uint16` little-endian, 0 to 246 |
| Next N bytes | Application data |
| Rest | 0 |

**Only this value is used as the issue time.** The public area of the token also carries a creation time, but the seal does
not protect it, so anyone can change it.

### 2.3 Delivery

The client puts the token in the payload of its authentication request. The application chooses the field. The token
does not go in the STREAM header metadata, whose size limit is smaller than the token.

A client gets a new token when it connects again. A client that tries several transport paths at once authenticates only on
the one connection it chooses.

## 3. Settings

The settings belong to the STREAM node registration options. The table gives their common meaning; each language's
interface document defines the names.

| Setting | Meaning | Default |
|---|---|---|
| `Enabled` | Verifies connect tokens for this registration | Off |
| `Key` | The current sealing key, 32 bytes. Required when enabled | None |
| `PreviousKey` | The previous key, 32 bytes, also accepted while keys are being changed | None |
| `ProtocolId` | The same `uint64` as the issuer. Required when enabled | None |
| `SpotAddress` | The canonical address of this server, `ip:port` or `[IPv6]:port`. The port is not 0. Required when enabled | None |

When verification is on, `AuthenticationPacketName` of [Authentication Admission §1.1](03-authentication-admission.en.md#11-settings)
is also required. The Framework treats the handler of a request with that name as the authentication handler.

A canonical address is an IP address and a decimal port. A host name or an IPv6 scope (`%`) is not allowed. The port and each
IPv4 number have no leading zeros. IPv6 is lowercase and shortened as in [RFC 5952](https://www.rfc-editor.org/rfc/rfc5952).
Examples: `203.0.113.10:7000`, `[2001:db8::1]:7000`.

A missing required value, a key of another length, or an address that is not in canonical form fails startup with a
configuration error.

## 4. Verification

The authentication handler passes the received token and **the client ID that it confirmed itself** to the verification call.
Passing the client ID written in the token would not detect another client's token.

Verification checks the following in order and ends with the result of the first check that fails.

| Order | Check | Result |
|---|---|---|
| 1 | Whether this connection already reserved a token or finished authenticating | `spent` |
| 2 | Whether the length is 2,048 bytes and the seal opens with `Key` or `PreviousKey` and `ProtocolId` | `invalid_or_expired` |
| 3 | Whether the user data has the format of [§2.2](#22-user-data) | `invalid_or_expired` |
| 4 | Whether the times satisfy [§4.1](#41-times) | `invalid_or_expired` |
| 5 | Whether the token's client ID equals the client ID passed in | `wrong_client` |
| 6 | Whether the token's Spot address equals `SpotAddress` | `wrong_server` |
| 7 | Whether another connection reserved or already used the same token | `spent` |
| 8 | Everything passed. The token is reserved | `accepted` |

`accepted` returns the client ID, Spot address, issue time, and application data. Every other result looks like the same
failure to the caller. The reason appears only in logs and metrics ([§7](#7-observation-and-secrets)).

One connection runs one authentication handler at a time. If the earlier authentication failed, the next authentication
request can verify again. If it succeeded, the next verification ends with `spent`.

The following calls return failure without opening the token and are not counted as a result: a registration without
verification, a call outside the authentication handler, and a connection that is already closed.

### 4.1 Times

The clocks of the issuer and the server can differ slightly, so there is a **clock allowance**. It is the smaller of the
token's lifetime and 5 seconds, and at least 1 second. The lifetime here is the expiry time minus the issue time.

- A token is not accepted from its expiry time on. The allowance does not apply to expiry.
- A token is not accepted when its issue time is ahead of now by more than the allowance.
- A token is not accepted when its issue time is earlier than the start of this server by more than the allowance. A
  restarted server does not remember the tokens used before, so refusing tokens from before the start reduces reuse. It
  does not stop a token issued within the allowance before the start.
- A token is not accepted when its lifetime is over 61 seconds. This is the issuing limit of 60 seconds plus the 1-second
  difference that comes from writing times in whole seconds.

## 5. One Token, One Connection

A token goes through reservation, then commit or release.

| Step | When | Effect |
|---|---|---|
| Reservation | Verification ends with `accepted` | Another connection gets `spent` for this token. One connection holds at most one reservation |
| Commit | Authentication succeeds | The token cannot be used again |
| Release | Authentication fails | The same token can authenticate again until it expires |

**Authentication succeeds when the verified token has bound at least one Actor to the session and the handler ended
normally.** If some binds of one handler failed but at least one succeeded, authentication succeeds. The following are
failures.

- The handler ended with an exception or a cancellation.
- The handler ended without a successful bind.
- The connection dropped before authentication succeeded.

Only the way the handler ended decides between success and failure. Whether an error reply was sent to the client does not
matter. To refuse authentication after a bind, the handler must end with an exception.

**When authentication fails, every bind made by that authentication is undone first, and then the reservation is released.**
In the other order, another connection could enter with the same token and bind an Actor that the first connection still
holds. A bind that finishes after the failure is also undone and ends with `InvalidOperation`. A request whose handler
ended with an exception gets its error reply after the release. The connection stays open, so the client can authenticate
again on it.

### 5.1 Record of Used Tokens

- Only the sealed area (the nonce and the sealed data) decides whether two tokens are the same. Changing a byte of the public
  area, which the seal does not protect, does not make a different token.
- The record is kept in the memory of the server process and is dropped when the token expires. It is not written to the
  Location Store.
- STREAM nodes of one Framework host with the same `SpotAddress`, `Key`, and `ProtocolId` share one record even when their
  transports differ. A token used on `udp://` is therefore `spent` on TLS and WSS as well.

## 6. A Session Before Authentication

Until a session with verification has authenticated, it behaves as follows.

| Operation | Behavior |
|---|---|
| Binding an Actor | Done inside the authentication handler, after the token is reserved and before that authentication ends. Without a reservation, or after the authentication has failed, it fails with `InvalidOperation` |
| Receiving an unreliable message | Dropped before the handler until the verified token's first bind has finished |
| Sending an unreliable message | Dropped, not sent, for the same period. The caller gets no error |
| Reliable messages | Not affected. The application's handler refuses packets that it does not accept before authentication |

These rules do not depend on the transport. When a failed authentication undoes its binds, unreliable messages are dropped
again.

**A connection that has authenticated once stays authenticated until it drops.** Unbinding every Actor does not make it drop
unreliable messages again. When the authentication handler runs again on the same connection, it can bind without a new
token. If that handler fails, both the earlier binds and the binds it completed stay.

## 7. Observation and Secrets

- The verification result is recorded in the `result` of
  [`zlink.stream.connect_token.validations`](../06-observability/02-runtime-metrics.en.md) and in the log.
- Unreliable messages dropped before the first bind are counted in `zlink.stream.unreliable.dropped` as `stale_binding`.
- Tokens, keys, and application data do not appear in logs, metrics, diagnostics, or exception messages.

## 8. Changing Keys

1. Set the new key as `Key` and the old key as `PreviousKey` on every server. A server accepts tokens sealed with either.
2. Make the issuer seal with the new key.
3. Remove `PreviousKey` after the last token sealed with the old key has expired.

A token sealed with the new key ends with `invalid_or_expired` on a server that does not know that key. That is why every
server changes before the issuer.

**Change the `Key` of the STREAM nodes of one host together.** Each `Key` has its own record ([§5.1](#51-record-of-used-tokens)), so
while two nodes have different `Key` values, one token can pass once on each node.

## 9. What This Document Does Not Prevent

- The record is lost when the server restarts. A token issued within the clock allowance before the start can be used once
  more.
- Each process has its own record. If separate processes are configured with the same `SpotAddress`, one token passes once in
  each process.
- A token shows only that the connection belongs to the assigned client. The authentication handler checks the user's login
  and permissions.

## 10. Verification Requirements

All four language Frameworks check the following with the same token vectors.

- The five results in the table of [§4](#4-verification) and the order of checks. A token with two faults gives the result of the
  earlier check.
- Time boundaries: the exact expiry time, inside and outside the allowance for future issue times and for issue times before
  the start, lifetimes of 61 and 62 seconds, and the 1-second allowance for a lifetime of 0 seconds.
- Application data of 0, 246, and 247 bytes, and user data with a wrong length.
- A token that differs only in bytes of the public area is `spent`.
- When two connections present the same token at once, only one gets `accepted`. The same holds for two nodes with different
  transports.
- After a handler exception, a cancellation, a handler without a bind, or a dropped connection, no bind remains and the same
  token is `accepted` again.
- A handler in which one bind fails and another succeeds authenticates successfully. So does a handler that binds, sends an
  error reply, and ends normally.
- Unreliable messages are dropped in both directions before the first bind, and are not dropped again after an unbind that
  follows a successful authentication.
- A token sealed with the previous key is accepted through `PreviousKey`.
- A missing required setting or a wrong value is a startup error, including an address that is not canonical and an IPv6 address
  with a scope. Turning verification off on a `udp://` node is a startup error.
- Tokens, keys, and application data do not appear in logs or exception messages.
