[English](./framework-dotnet-0.36.3.md) | [한국어](./framework-dotnet-0.36.3.ko.md)

# ZLink .NET Framework 0.36.3 Release Notes

Framework 0.36.3 uses the .NET binding 1.34.2 and Core 1.34.2. The public API of the Framework is the same as in 0.36.2.

## Bug Fixes

- The host process could end with an assertion failure in Core when a connection ended. Core 1.34.2 fixes this. (#1069)
- Stopping a host with a ClientServer server could fail to finish. (#56)
- The first request of a Stream client that connected just as the address opened could be lost. (#836)
- Messages sent right after a new Stream connection could reach the handler out of order. (#846)
- When a Session relayed a packet that the client had compressed to its Actor, a request failed and a send didn't arrive. (#56)
- The first Actor or Spot created right after the host started could wait up to one second. (#56)
- A one-way message to an Instance Spot that was already running could be dropped because its activation deadline had passed. (#56)
- When a Location Store write failed as an Actor left a User Spot, the Actor disappeared from that Spot. The Actor now stays. (#856)
- Subscribers didn't receive the metadata of a message published to a Spot. (#56)
- When application code serialized another value inside a MessagePack serializer, the content of the outer message changed. (#56)
- Creating an Actor or a User Spot past its deadline now always ends with `DeadlineExceeded`. It sometimes ended with `TaskCanceledException` or `TimeoutException`. (#56)

## Behavior Change

When an Actor leaves a User Spot and the result of the Location Store write is unknown, the leave now waits until the stored value shows the result. It waits at most until the next lease renewal or the end of the host. In 0.36.2 it failed at once.

## Tests

The full test suite passed on Windows x64, Linux x64 and Linux ARM64. On macOS ARM64 one test failed, and we are looking for the cause.

## Install

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.3" />
```

If your app pins the `Zlink` package itself, set it to `1.34.2`.

The release tag is [`framework-dotnet/v0.36.3`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.3).
