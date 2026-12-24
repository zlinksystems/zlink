[English](./framework-dotnet-0.36.2.md) | [한국어](./framework-dotnet-0.36.2.ko.md)

# ZLink .NET Framework 0.36.2 Release Notes

Framework 0.36.2 uses the .NET binding 1.34.1 and Core 1.34.1. The public API of the Framework is the same as in 0.36.1.

## Bug Fixes

- While large replies were exchanged, a ClientServer channel could stop for about a second and replies could fail with `zlink error code 1 (errno 11)`. The server now goes on receiving other messages while one of its control replies waits for room to be sent. (#56)
- A reply of more than one part could fail with `error code 12 (errno 5)` instead of waiting when there was no room to send it. This showed up now and then when large and small replies were exchanged at the same time. The reply now waits within `SNDTIMEO`, and the whole reply is sent again. (#56, #450)
- When requests or replies larger than the HWM (up to 1 MiB for each connection by default) overlapped, every reply on that connection could stop and never resume. This was rare and showed up when the CPU was busy. (#56)
- When a fanout event larger than the HWM reached a subscriber that still had unread events, the subscriber didn't receive that event or any event after it. (#56)

## Install

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.2" />
```

If your app pins the `Zlink` package itself, set it to `1.34.1`. **Do not use this release with `Zlink` 1.34.0:** we saw it stop responding on a 1,400 KiB reply.

The release tag is [`framework-dotnet/v0.36.2`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.2).
