[English](./framework-dotnet-0.35.1.md) | [한국어](./framework-dotnet-0.35.1.ko.md)

# ZLink .NET Framework 0.35.1 Release Notes

Framework 0.35.1 uses the .NET binding 1.27.0 and Core 1.27.0.

## Defect Fixes

- Actor Join preparation validity is measured from the target's `Accepted` decision. Time spent in the acceptance callback does not consume that validity period. An Actor Restore request that arrives after the preparation expires ends with `Unavailable`. (#6572, #6575)

## Verification and Internal Changes

- Actor frozen record source, reply, target, and payload decoding now share the relocation codec. The public API and wire format are unchanged. (#6576)
- The cross-language test host has its Entry Spot Join handler restored. (#6578)
- The StartupStoreStall test identifies the owner-counter key through the production constant. (#6574)
- .NET templates use the published Framework 0.35.0 and binding 1.27.0. Some e2e scenarios now start a fresh deadline per scenario, and mmo-world-channels checks for the relevant player. (#6586)

## Install

```xml
<PackageReference Include="Zlink.Framework" Version="0.35.1" />
<PackageReference Include="Zlink.HttpClient" Version="0.35.1" />
```

The release tag is [`framework-dotnet/v0.35.1`](https://github.com/zlink-systems/zlink/releases/tag/framework-dotnet%2Fv0.35.1).
