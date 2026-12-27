[English](./framework-dotnet-0.36.7.md) | [한국어](./framework-dotnet-0.36.7.ko.md)

# ZLink .NET Framework 0.36.7 Release Notes

Framework 0.36.7 uses .NET binding 1.34.3 and Core 1.34.3, the same as 0.36.6. The public Framework API is the same as in 0.36.6.

## Changes

- When an Actor in a User Spot replies to a Session request and then pushes to the same Session, the client is now sent the reply first and the push after it (#1582).

This fix applies when the Session and the Actor are on the same host.

## Upgrading

The wire format and the data stored in the Location Store are the same as in 0.36.6, so hosts on both versions can run together while you upgrade them one at a time. No application code changes are needed.

## Installation

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.7" />
```

The release tag is [`framework-dotnet/v0.36.7`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.7).
