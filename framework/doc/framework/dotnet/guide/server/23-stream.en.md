---
title: "STREAM · C#/.NET"
---

<!-- generated:start -->
<!-- This file is generated from `common/guide/server/23-stream.en.md`. Do not edit directly.
     Edit the common source instead, then regenerate with `python3 doc/site/scripts/generate_language_guides.py`. -->
<!-- generated:end -->

# STREAM

<!-- framework-adapter-nav:start -->
[Guide Home](README.en.md) | [Previous: Actor](22-actor.en.md) | [Next: Session and Actor](24-actor-session.en.md)
<!-- framework-adapter-nav:end -->

<!-- language-switch:start -->
View in another language — [C++](../../../cpp/guide/server/23-stream.en.md) · **C#/.NET** · [Java](../../../java/guide/server/23-stream.en.md) · [Kotlin](../../../kotlin/guide/server/23-stream.en.md) · [Node/TypeScript](../../../node/guide/server/23-stream.en.md)
{ .zlink-langswitch }
<!-- language-switch:end -->

!!! info "What you get from this chapter"

    You can let a program outside the mesh attach over one connection, send requests and
    receive answers. The code comes from the [tutorial README in the examples repository](https://github.com/zlinksystems/zlink-dotnet-examples/blob/main/tutorial/README.md); follow its Download, Build, and Run sections to reproduce the results below.

A client that reaches a STREAM node uses its language's stream connector. [Client stream connector](../../../install.en.md#client-stream-connector) covers installation for Unity, Unreal, browser, Node, .NET, Java, and C++ clients, and the [stream connector guide](../stream-connector/README.en.md) for that language covers connection and packet handling.

Every call so far ran between nodes inside the mesh. A game client or an app is outside it and
references no Framework at all. **STREAM is where such a program attaches**, and while the one
connection is open both sides send to each other. This chapter goes as far as accepting a
connection and answering one packet; binding that connection to an Actor is covered by
[Session and Actor](24-actor-session.en.md).

## 1. The Role of STREAM

STREAM is the boundary where a client outside the mesh exchanges packets with it over one
connection. Channels, Spots and Actors are all **paths called from inside the mesh**. The caller
has to be a member of the mesh and to reference the Framework. A client running on a player's
device meets neither condition.

STREAM narrows that boundary to a single connection. The client needs one address and the packet
names, and it never learns how many nodes the mesh has.

<iframe class="zlink-diagram" src="/common/diagrams/23-stream-boundary-en.html" title="STREAM is the mesh outer edge" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/23-stream-boundary-en.html" target="_blank">↗ View larger</a></p>

**One session object stands for one connection.** Packets arriving on that connection are handled
one at a time in that session, so a session's fields are the place to keep the state of that
connection.

## 2. Deciding the Packets

These are no different from the contracts of a mesh call. They travel to a client outside the
mesh, though, so the names have to be the ones that client uses.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Shared/Contracts.cs:stream-contracts"
```

## 3. The Receiving Side — the Node That Accepts Connections

!!! note "The receiving process"

    The code in this section goes into the process that **accepts** the connection.

### 3.1 Writing the Session

A session stands for one connection. Connect, disconnect, error and packet arrival all come as
callbacks, and the callbacks for one connection run in order.

**Call `Context.Handlers.TryHandleAsync` from `OnDispatchAsync` to run registered packet handlers.**

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Sessions/GameSession.cs:session-class"
```

**The packet-arrival callback is the gate.** Registering handlers is not enough on its own; nothing
is handled unless this callback routes the packet to them.

!!! warning "Where handlers are registered differs by language"

    .NET and Node register from the session; Java and Kotlin register alongside the stream node.
    **C++ has no registration surface at all** — every packet arrives at one callback, and telling
    them apart by name is the application's own code.

### 3.2 Writing a Packet Handler

Instead of returning a value, a handler **writes the answer itself.** A packet that arrived as a
request is answered with reply; pushing to a client that is waiting for none uses send.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Sessions/PingHandler.cs:session-handler"
```

An application exception (not a Framework exception) thrown by a handler reaches the client as `InternalFailure` with the exception message.
Send a business rejection (for example, the user is not a conversation member) as a result field in the typed reply payload instead of throwing.
The client reads that result field ([Error handling](../stream-connector/07-error-handling.en.md) §3).

### 3.3 Registration

A stream node opens a port and takes one session type. It is a registration of its own, separate from a mesh node.

```csharp
--8<-- "framework/languages/dotnet/tutorial/Server/Program.cs:stream-register"
```

Manual registration with `Context.Handlers.AddHandler<T>(name)` registers the first `IZLinkSessionPacketHandler<,>` interface on `T`.
When specifying packet names manually, implement one such interface per handler type.
With `AddHandlersFromAssemblyOf`, each handler interface that matches the session context is registered under the name derived from its payload type.

`Context.Client.Send(...)` can be called outside callbacks and from many threads at once. Sends from different execution contexts have no arrival order between them, so when order matters, send the next call from one context after the previous call's `Async()` completes.
The Framework creates one DI scope per session and disposes it when the session ends. A scoped service injected into a handler (for example `DbContext`) stays the same instance while the connection lasts; when each request needs a fresh scope, create one inside the handler with `IServiceScopeFactory` ([STREAM session interface §1](../../../common/spec/server/languages/dotnet/interfaces/07-stream-session.en.md#1-stream-server-session)).

### 3.4 Receiving Large Messages {#max-message-size}

One message from a client can be up to **64 KiB** by default. Above that, the server closes the connection, and the client
sees only the close, with no error code. To receive larger data such as files or images, raise `MaxMessageSize` when you
register the stream node.

```csharp
options
    .AddStreamNode("client-stream")
    .Bind("tcp://127.0.0.1:7301")
    .MaxMessageSize(4 * 1024 * 1024)
    .AddSession<GameSession>();
```

This value limits the combined header and payload size of one message from a client. `0` removes this limit. On a port open to
the internet, set **the largest size you actually receive** instead of `0`, so that one message from a client cannot take up server
memory without bound. The value does not apply to messages the server sends to a client. Unreliable messages and UDP connections
have separate limits ([size limits](04-capabilities.en.md#size-limits)).

## 4. The Attaching Side — a Client Outside the Mesh

!!! info "The attaching process"

    The code in this section goes into the process that **attaches** from outside the mesh. It
    pairs with the section above.

This process references no Framework. It references one separately published **connector** and nothing else.

```csharp
--8<-- "framework/languages/dotnet/tutorial/StreamClient/Program.cs:stream-client"
```

!!! warning "The Node connector attaches over a WebSocket"

    The connector in the other four languages speaks TCP and names a `tcp://` endpoint. The Node
    connector is published for the browser and speaks WebSocket, so **both the stream node and the
    client name a `ws://` endpoint.**

## 5. What You See When You Run It

With the tutorial Server running as the README's Run section specifies, start StreamClient with the command below: the request it sends and response it receives appear on the StreamClient process's stdout, while connection and handler records appear on the Server process's stdout or in `server.log`.

```bash
dotnet run --project StreamClient/StreamClient.csproj
# connected: True
# round trip: 56ms
```

`connected` turning true means the connection was established, and the round trip is measured by
the server echoing back the instant the client sent. Those two lines are the outside and the
inside joined.

## 6. The Difference from a Mesh Call — the Connection Is the Target

In a mesh call the caller is a member of the mesh and the target is a name or an id. In STREAM
**the connection itself is the target.** Nothing chooses among clients, and the server can send
first.

When the connection drops that session ends. To carry state beyond one connection, bind the
connection to an Actor — covered by [Session and Actor](24-actor-session.en.md).

## 7. Related Documents

- Binding a connection to an entity — [Session and Actor](24-actor-session.en.md)
- State objects called by id — [Spot](21-spot.en.md) · [Actor](22-actor.en.md)
- The whole session lifecycle and its options — [STREAM](23-stream.en.md)
- A running version of this chapter's code — [the tutorial README in the examples repository](https://github.com/zlinksystems/zlink-dotnet-examples/blob/main/tutorial/README.md)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>
