# .NET STREAM Server Session Public Interface

[.NET per-language interface table of contents](README.en.md)

## 1. STREAM Server Session

A STREAM session owns lifecycle and typed packet handlers. The
framework's internal recv loop receives Core's raw STREAM parts, puts
them on a managed queue, and then runs the application callback. Queue
admission isn't bypassed by a transport callback.

```csharp
public interface IZLinkSession
{
 IZLinkSessionContext Context { get; }
 void Configure() { }
 ValueTask OnConnectedAsync(CancellationToken cancellationToken);
 ValueTask OnDisconnectedAsync(CancellationToken cancellationToken);
 ValueTask OnActorBindingReplacedAsync(
 string actorId,
 CancellationToken cancellationToken)
 {
 return ValueTask.CompletedTask;
 }
 ValueTask OnErrorAsync(
 ZLinkStreamError error,
 CancellationToken cancellationToken);
 ValueTask OnDispatchAsync(
 ZLinkSessionDispatchContext dispatch,
 ZLinkMessage payload,
 CancellationToken cancellationToken)
 {
 return ValueTask.CompletedTask;
 }
}

public interface IZLinkSessionContext
{
 string SessionId { get; }
 RoutingId? RoutingId { get; }
 string? LocalAddr { get; }
 string? RemoteAddr { get; }
 IZLinkSessionClient Client { get; }
 IZLinkSessionActors Actors { get; }
 IZLinkSessionHandlerRegistry Handlers { get; }
 IZLinkConnectTokens ConnectTokens { get; }
 ValueTask CloseAsync();
}

public interface IZLinkConnectTokens
{
 bool TryVerify(ReadOnlySpan<byte> token, ulong clientId, out ZLinkConnectTokenClaims claims);
}

public readonly record struct ZLinkConnectTokenClaims(
 ulong ClientId,
 string SpotAddress,
 DateTimeOffset IssuedAt,
 ReadOnlyMemory<byte> ApplicationData);

public interface IZLinkSessionHandlerRegistry
{
 void AddHandler<THandler>() where THandler : class;
 void AddHandler<THandler>(string packetName) where THandler : class;
 ValueTask<bool> TryHandleAsync(
 ZLinkSessionDispatchContext dispatch,
 ZLinkMessage payload,
 CancellationToken cancellationToken = default);
}

public interface IZLinkSessionPacketHandler<in TSessionContext, TMessage>
{
 ValueTask HandleAsync(
 TSessionContext context,
 ZLinkSessionDispatchContext dispatch,
 TMessage message,
 CancellationToken cancellationToken);
}

public interface IZLinkSessionClient
{
 IZLinkSessionSendCall Send<TMessage>(TMessage message);
 IZLinkSessionReplyCall Reply<TMessage>(TMessage message);
}

public interface IZLinkSessionSendCall
 : IZLinkMetadataCall<IZLinkSessionSendCall>
{
 IZLinkSessionSendCall Unreliable(byte channel);
 IZLinkSessionSendCall Compress();
 ValueTask Async();
 void Submit();
}

public interface IZLinkSessionReplyCall
{
 IZLinkSessionReplyCall Compress();
 ValueTask Async();
 void Submit();
}

public interface IZLinkSessionActors
{
 IReadOnlyCollection<IZLinkSessionActor> Bound { get; }
 ValueTask<IZLinkSessionActor> BindAsync(
 ActorRef actor,
 CancellationToken cancellationToken = default);
 ValueTask<IZLinkSessionActor> BindOrGetAsync(
 ActorRef actor,
 CancellationToken cancellationToken = default);
 IZLinkSessionActor? Find(string actorId);
}

public interface IZLinkSessionActor
{
 string ActorId => Ref.ActorId;
 ActorRef Ref { get; }
 ValueTask RelayAsync(
 ZLinkMessage payload);
 ValueTask NotifyDisconnectedAsync(
 CancellationToken cancellationToken = default);
}

public enum ZLinkStreamSessionError
{
 Internal = 0,
 TransportError = 1,
 HandshakeFailed = 2
}

public enum ZLinkDisconnectReason
{
 Unknown = 0,
 HandshakeFailed = 3,
 TransportError = 4,
 ContextTerminated = 5
}

public readonly record struct ZLinkStreamError(
 ZLinkStreamSessionError Error,
 string? Message,
 ZLinkDisconnectReason? DisconnectReason = null);

public sealed class ZLinkSessionDispatchContext
{
 public ZLinkSessionDispatchContext(
 string packetName,
 ZLinkMessageMetadata? metadata = null,
 bool canReply = false,
 IZLinkSessionActor? actor = null) { }
 public string PacketName { get; }
 public ZLinkMessageMetadata Metadata { get; }
 public bool CanReply { get; }
 public IZLinkSessionActor? Actor { get; } // the current binding the packet's Actor slot points at; null when there is none
}
```

`TryVerify` verifies the token in the authentication dispatch and returns the claims on success. It always returns `false`
when the registration did not enable verification, when it is called outside the authentication dispatch, or when the
connection is already closed. `ConnectTokens` returns a disabled verifier through the default interface implementation, so an existing
implementation that does not configure verification keeps compiling and `TryVerify` always returns `false`. The five verification
results do not appear in any response and are recorded only in logs and metrics. The Framework commits or releases the reservation.
The replay (spent) key of a connect token is derived only from the AEAD-authenticated bytes (the nonce and the sealed private block). A change to unauthenticated public bytes such as create_timestamp or timeout does not make it a different token. Every language Framework follows the same rule.

`IZLinkSessionReplyCall` validates the current request sequence and
one-shot reply token before sending. A valid first terminator atomically
claims and consumes the token before starting transport. If two calls
created from the same token race, the one that fails the claim doesn't
attempt transport and ends with exceptional completion. A reply created
from a send packet, an already-used token, and a duplicate submit are
rejected the same way. Even if the call that consumed the token ends with a
failure, the token can't be used again. The wait of a send, reply, or relay
has no time limit and no `CancellationToken`
([Submit and completion §7](../../../01-execution/01-submit-and-completion.en.md#7-one-way-send-wait-termination-and-classic-fanout-send-timeout)). The caller request timeout isn't delivered
over the wire and doesn't end the reply's wait.

`OnActorBindingReplacedAsync(...)`, `RelayAsync(...)`, and `NotifyDisconnectedAsync(...)`
are the .NET callback and call surface. [Session–Actor binding](../../../04-session/02-session-actor-binding.en.md)
defines replacement, relay completion, disconnect, and relocation route updates.
`IZLinkSessionActor.Ref` has type `ActorRef`.

**`IZLinkSessionContext.Client.Send(...)` may be called outside callbacks and from several threads at once.** An
application may keep the context it received in a callback and send from another execution context such as a
background service. Each call is submitted and completed independently (the concurrent-submit rule of
[Submit and completion §2](../../../01-execution/01-submit-and-completion.en.md)), and arrival order isn't guaranteed
between calls submitted concurrently from different threads or between calls inside and outside callbacks. When order
matters, submit the next call from one execution context after the previous call's `Async()` finishes. A send after
the session closes fails with `ShuttingDown`. A reply can be created only inside the callback that dispatched its
request.

**Framework creates one DI scope per STREAM session and disposes it when that session ends.** The session handler
and session packet handlers are created once from this scope on first use and reused until the session ends, so a
scoped service injected into a handler (for example an Entity Framework `DbContext`) is the same instance for as long
as the connection lasts. If each request needs a fresh scoped service, inject `IServiceScopeFactory` and create a
scope inside the handler.

## 2. STREAM Transport Handle

```csharp
public interface IZLinkStream
{
 string SessionId { get; }
 RoutingId? RoutingId { get; }
 string? LocalAddr { get; }
 string? RemoteAddr { get; }
 bool Write(
 ZLinkMessage payload,
 SendFlags flags = SendFlags.None);
 ValueTask CloseAsync();
}

public interface IZLinkMessageMetadataPolicy
{
 bool CanForward(string key);
}
```

`IZLinkStream` provides transport-facing operations in the session
callback. Bound session and the typed call have a separate
responsibility from this interface.
