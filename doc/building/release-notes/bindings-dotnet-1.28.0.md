[English](./bindings-dotnet-1.28.0.md) | [한국어](./bindings-dotnet-1.28.0.ko.md)

# ZLink .NET binding 1.28.0 release notes

Uses Core 1.28.0.

## Changes

- Include the UDP issuer in the Zlink binding NuGet package under `runtimes/<RID>/native/` (#6601).
- Removed send reservation; Core now makes the close race decision in one place (#6621).

## Core 1.28.0 included

- A backpressured anonymous `DONTWAIT` SEND returns `ZLINK_SUBMIT_BACKPRESSURED`/`EAGAIN` without reserving a completion slot or registering a WRITABLE wait token (#6637). Public API and ABI are unchanged.
