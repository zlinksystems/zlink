[English](./framework-dotnet-0.37.0.md) | [한국어](./framework-dotnet-0.37.0.ko.md)

# ZLink .NET Framework 0.37.0 Release Notes

## Upgrade

- The inter-server wire format has changed to protobuf, so 0.37.0 servers do not connect to 0.36.x or older servers. Do not mix 0.36.x and 0.37.0 servers; upgrade all servers together. (#66)
- The Location Store creation terminal record (`creation-operation-terminal-v2`) also moved to protobuf. With no migration, deploy after the deadline plus five minutes of any in-flight creation. (#66)

## Public API Changes

- Adds the official in-memory Location Store `Zlink.Framework.Contracts.Locations.ZLinkInMemoryLocationStore`. A server running all roles in a single process can register it with `options.AddLocationStore(new ZLinkInMemoryLocationStore());` without an external store. Stored data is lost when the process ends, and it should not be used when multiple processes need to discover one another. (#2083)

## Behavior changes

- A new server can take up to the Location runtime’s `PollingInterval` to appear in Mesh status queries. (#1803)
