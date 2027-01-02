[English](./framework-dotnet-0.37.0.md) | [한국어](./framework-dotnet-0.37.0.ko.md)

# ZLink .NET Framework 0.37.0 Release Notes

## Public API Changes

- Adds `Zlink.Framework.Contracts.Locations.ZLinkInMemoryLocationStore`, the official single-process in-memory `IZLinkLocationStore` provider with monotonic store time, wall-clock-seeded initial counters, per-instance version prefixes, and amortized cleanup of expired entries and scan snapshots (Location Store §7.1).

## Behavior changes

- A new server can take up to the Location runtime’s `PollingInterval` to appear in Mesh status queries. (#1803)
