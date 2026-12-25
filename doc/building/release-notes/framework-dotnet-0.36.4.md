[English](./framework-dotnet-0.36.4.md) | [한국어](./framework-dotnet-0.36.4.ko.md)

# ZLink .NET Framework 0.36.4 Release Notes

Framework 0.36.4 uses the .NET binding 1.34.2 and Core 1.34.2, the same as 0.36.3. The public API of the Framework is the same as in 0.36.3.

## Bug Fixes

- While the host is draining, objects that the app closes or destroys are left out of the relocation, and the host relocates the others. (#1147)

If a closing callback such as `OnClosing` is still running, the relocation waits for it to end. When the callback takes longer than the relocation deadline, the result is `Blocked`.

## Install

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.4" />
```

If your app pins the `Zlink` package itself, keep it at `1.34.2`.

The release tag is [`framework-dotnet/v0.36.4`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.4).
