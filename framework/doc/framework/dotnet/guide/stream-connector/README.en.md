# .NET Stream Connector

The guide to the `.NET` STREAM client connector. It targets desktop and server
applications and natively built game engines (Unity, Godot C#).

Web builds do not use this connector. Unity WebGL and Godot Web use the
[Node/TypeScript connector](../../../node/guide/stream-connector/README.en.md).

| Order | Document | Content |
|----|------|------|
| 1 | [Stream Connector Overview](01-overview.en.md) | What it is for and where it runs, and its boundary with the server framework |
| 2 | [Installation and the First Connection](02-getting-started.en.md) | Installing the package, the smallest connection, a first send and receive |
| 3 | [Connector Options](03-connector-options.en.md) | The options, their defaults, and when a value is checked |
| 4 | [Sending Packets](04-sending.en.md) | send and request, how a packet name is settled, codecs |
| 5 | [Receiving Packets](05-receiving.en.md) | Registering and unregistering, dispatch mode, the receive queue and its count |
| 6 | [Connection Lifecycle](06-lifecycle.en.md) | Connection state, reconnecting, heartbeat, the close reason |
| 7 | [Error Handling](07-error-handling.en.md) | The closed set of error codes and how each language delivers them |
| 8 | [Unity](08-unity.en.md) | Using it from a native Unity build |
| 9 | [Godot C#](09-godot-csharp.en.md) | Using it from a Godot C# project |
| 10 | [Game Engine Integration](12-engine-integration.en.md) | Connector choice by engine and the Engine Lobby sample |
| 11 | [Node Protobuf Messaging](../../../node/guide/stream-connector/40-protobuf.en.md) | protobufjs generation, fixed-type pushes, explicit reply types |
| 12 | [Node Protobuf Codecs and Types](../../../node/guide/stream-connector/41-protobuf-codecs.en.md) | Codec selection, multiple-message limits, server packet names |

The file number identifies the same chapter in every language. Chapters 1 to 7 are
shared across all five.

## Actors on a chat connection {#chat-connection-actors}

When a connection binds one Actor per channel, use each Actor's [handle](05-receiving.en.md#82-get-handles-from-the-bound-notice) to send messages to its channel.
The application can keep a default Actor in the Entry Spot bound throughout the connection to handle channel lists and join requests before any channel is joined and after all channels have been left.
When several Actors are bound, select the default Actor by its handle as well.
See the [server guide](../server/README.en.md#chat-client-actors) for the binding and cleanup sequence.

## Related Documents

- Public contract: [`.NET` public contract](../../../common/spec/stream-connector/languages/dotnet/03-stream-connector.en.md)
- Server guide: [`.NET` server guide](../server/README.en.md)
