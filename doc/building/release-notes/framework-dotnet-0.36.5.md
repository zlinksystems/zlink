[English](./framework-dotnet-0.36.5.md) | [한국어](./framework-dotnet-0.36.5.ko.md)

# ZLink .NET Framework 0.36.5 Release Notes

Framework 0.36.5 updates to .NET binding 1.34.3 and Core 1.34.3. The public API of the Framework is the same as in 0.36.4.

## Changes

- Updates the `Zlink` dependency to `1.34.3` (Core `1.34.3`). See the [.NET binding 1.34.3 release](https://github.com/zlinksystems/zlink/releases/tag/dotnet%2Fv1.34.3) and [Core 1.34.3 release](https://github.com/zlinksystems/zlink/releases/tag/core%2Fv1.34.3) for details, including the result-code updates in Core `1.34.3`.
- Releases application job queue cancellation registrations outside the queue lane.
- Fixed excluding closing objects from relocation targets during host relocation (#1147).

## Install

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.5" />
```

If your app pins the `Zlink` package itself, update it to `1.34.3`.

The release tag is [`framework-dotnet/v0.36.5`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.5).
