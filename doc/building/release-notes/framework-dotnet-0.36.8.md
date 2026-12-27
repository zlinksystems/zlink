[English](./framework-dotnet-0.36.8.md) | [한국어](./framework-dotnet-0.36.8.ko.md)

# ZLink .NET Framework 0.36.8 Release Notes

Framework 0.36.8 uses .NET binding 1.34.3 and Core 1.34.3, the same versions as 0.36.7. The public Framework API is unchanged from 0.36.7.

## Changes

- A push or Session close request sent right after an Actor is bound to a Session is no longer dropped when it arrives before the bind completes. It is processed in arrival order after the bind completes (#1589).

This fix applies when the Session and the Actor are on different hosts. The host that owns the Session must run 0.36.8.

## Upgrading

The wire format and the data stored in the Location Store are the same as in 0.36.7, so hosts of both versions can run together during a rolling upgrade. No application code changes are required.

## Installation

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.8" />
```

The release tag is [`framework-dotnet/v0.36.8`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.8).
