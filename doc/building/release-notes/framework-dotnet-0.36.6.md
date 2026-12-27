[English](./framework-dotnet-0.36.6.md) | [한국어](./framework-dotnet-0.36.6.ko.md)

# ZLink .NET Framework 0.36.6 Release Notes

Framework 0.36.6 uses .NET binding 1.34.3 and Core 1.34.3, the same as 0.36.5. The public Framework API is the same as in 0.36.5.

## Changes

- Fixed `RelocateAsync` failing to move a `PerActor` User Spot that has Actors in it to another host. The Spot moves first, then its Actors, and each Actor remains in its original User Spot (#1549).

Relocation of `SpotWide` User Spots, Instance Spots and Actors in an Entry Spot is unchanged.

## Upgrading

The wire format and the data stored in the Location Store are the same as in 0.36.5, so hosts on both versions can run together while you upgrade them one at a time. The fix takes effect on the host that receives the Spot: a `PerActor` User Spot can only move to a host that already runs 0.36.6.

## Installation

```xml
<PackageReference Include="Zlink.Framework" Version="0.36.6" />
```

The release tag is [`framework-dotnet/v0.36.6`](https://github.com/zlinksystems/zlink/releases/tag/framework-dotnet%2Fv0.36.6).
