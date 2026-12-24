[English](./framework-dotnet-0.36.2.md) | [한국어](./framework-dotnet-0.36.2.ko.md)

# ZLink .NET Framework 0.36.2 Release Notes

Framework 0.36.2 uses the .NET binding 1.32.0 and Core 1.32.0. The public API and the code of the Framework are the same as in 0.36.1.

## Bug Fixes

- A reply of more than one part could fail with `error code 12 (errno 5)` instead of waiting when there was no room to send it. This showed up now and then when large and small replies were exchanged at the same time. The reply now waits within `SNDTIMEO`, and the whole reply is sent again. (#56, #450)

## Install

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.2" />
```

If your app pins the `Zlink` package itself, set it to `1.32.0`. **Do not use this release with `Zlink` 1.34.0:** we saw it stop responding on a 1,400 KiB reply.

The release tag is [`framework-dotnet/v0.36.2`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.2).
