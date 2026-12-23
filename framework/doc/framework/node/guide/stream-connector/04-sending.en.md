---
title: "Sending Packets · Node/TypeScript"
---

<!-- generated:start -->
<!-- This file is generated from `common/guide/stream-connector/04-sending.en.md`. Do not edit directly.
     Edit the common source instead, then regenerate with `python3 doc/site/scripts/generate_language_guides.py`. -->
<!-- generated:end -->

# Sending Packets

<!-- framework-adapter-nav:start -->
[Contents](README.en.md) | [Previous: Connector Options](03-connector-options.en.md) | [Next: Receiving Packets](05-receiving.en.md)
<!-- framework-adapter-nav:end -->

<!-- language-switch:start -->
View in another language — [C++](../../../cpp/guide/stream-connector/04-sending.en.md) · [C#/.NET](../../../dotnet/guide/stream-connector/04-sending.en.md) · [Java](../../../java/guide/stream-connector/04-sending.en.md) · [Kotlin](../../../kotlin/guide/stream-connector/04-sending.en.md) · **Node/TypeScript**
{ .zlink-langswitch }
<!-- language-switch:end -->

!!! info "After reading this chapter"

    You can tell a send that waits for an answer from one that does not, and you can fix the
    packet name and the metadata a packet carries.

A send call does not transmit immediately; it returns a builder. After the name, metadata,
compression, and timeout are set, **the terminal call starts the transmission.** A builder whose
terminal is never called does nothing.

## 1. send — Transmission Without an Answer

Packets such as position updates or input, where the server's answer is not needed, are sent with
send. The terminal reports completion and failure only; it carries nothing about what the server
did with the packet.

```typescript
await connector
  .send(new PositionUpdate(102.5, 0.0, -44.3))
  .packetName('player.position')
  .submit();
```

## 2. request — Transmission That Waits for an Answer

Packets such as a login or a lookup, where the server's answer is needed, are sent with request.
An answer is matched by the sequence assigned to each request rather than by the packet name, so
several requests may be in flight and each completes on its own regardless of arrival order.

A timeout can be given per call; without one, the connector's default request timeout applies.

```typescript
const reply = await connector
  .request(new LoginRequest('player-1', 'tok-abc123'))
  .packetName('auth.login')
  .timeout(5_000)
  .submit<LoginReply>();

const sessionId = reply.sessionId;
```

When the connection drops, every pending request fails. None of them is retransmitted after a
reconnect, so the application decides which requests to send again.

### Request Hooks

Register a request sending hook to add common metadata to every request. It runs synchronously
during the request call, before the frame is built. Register a reply received hook to log
every request result. It runs through the dispatch mode when the request ends with a reply, failure,
timeout, or connection close. Both hooks also cover requests sent through an Actor handle.

The registration signatures are:

```typescript
onRequestSending(handler: (context: ZlinkStreamRequestSendingContext) => void): Disposable;
onReplyReceived(
  handler: (context: ZlinkStreamReplyReceivedContext, signal?: AbortSignal) => Promise<void> | void
): Disposable;
```

The request sending hook adds metadata to the frame. The reply received hook reads the result
without changing it.

## 3. How the Packet Name Is Decided

The server picks its handler by packet name. The name is decided in this order.

`send` and `request` can take an explicit packet name or derive one from the payload type.

Set an explicit name with the builder's `packetName(name)`.

1. The name the caller set on the builder
2. The name declared on the payload type
3. The simple name of the payload type

No namespace or package qualifier is added. Names that vary with the build environment, such as a
compiler-generated name, are not used either — the server would fail to find a handler for the same
type.

When the same name is sent from several places, declaring it on the type is the better choice: the
name is then not repeated at every call site.

```typescript
class OrderChanged {
  static readonly packetName = 'order.changed';
  constructor(readonly orderId: string) {}
}
```

Set the name at the call site only when sending an already encoded payload for an external
protocol.

## 4. Metadata

Metadata is a set of key-value pairs attached to a packet. It is the place for small values that
do not belong in the payload, such as a trace id, a locale, or a client version. The values are
copied at transmission time, so editing the original afterwards does not change the packet that
went out.

```typescript
await connector
  .send(new ChatMessage('room-42', 'hello'))
  .metadata('x-locale', 'ko-KR')
  .metadata('x-client-version', '2.4.1')
  .submit();
```

Metadata cannot exceed 1024 bytes in total, and that limit is not adjustable through an option. A
packet that carries the same key twice, or an empty key, is rejected as well. Larger values belong
in the payload.

## 5. Asking for Compression

The compression algorithm is fixed when the connector is created, but that setting alone does not
compress every packet. **Only a send that asks for compression is compressed.** Asking for it on
large payloads such as a map chunk avoids paying the cost on small packets.

```typescript
await connector
  .send(new WorldChunk(chunkData))
  .packetName('world.chunk')
  .compress()
  .submit();
```

In a configuration with compression turned off, asking for compression fails that send. Compression
applies to the payload only, never to the header.

## 6. Codec

The codec that turns a payload into bytes is chosen once, when the connector is created. There is
no surface for choosing one per call, so sending code deals only with the payload type and the
name. The default codec is JSON; MessagePack and Protobuf are provided by optional packages.
With JSON, putting a Protobuf message in a field of a record or class fails before anything is sent.

An integration that must forward already encoded bytes keeps the codec number recorded in the
payload.

## 7. Message Size and Send Validation

When a client sends a message that exceeds the server’s `maxMessageSize`, the server rejects
the message and closes the connection. The connector observes a connection close.

If metadata exceeds its limit or a length cannot fit in its wire field, the call fails with
`ValidationFailed` before the transport write. The connection stays open.

A UDP connection has only the physical limits set by its transport: 64 KiB for one reliable
message and 890 bytes of header and payload for an unreliable one. A send over them fails with
`ValidationFailed` before the transport write, and the connection stays open.

## 8. Next Chapters

- Receiving what the server sends — [Receiving Packets](05-receiving.en.md)
- Where a send fails and with which code — [Error Handling](07-error-handling.en.md)
