# Java Location Store Document Location

<!-- framework-adapter-nav:start -->
[Java contract table of contents](README.en.md) | [Language interface table of contents](../README.en.md) | [Previous: Java handler interface](02-handler-interfaces.en.md)
<!-- framework-adapter-nav:end -->
The Java Location Store and maintenance public signature is provided in
[Location And Maintenance](interfaces/location-maintenance.en.md).
Common behavior follows
[Location Runtime](../../05-location-relocation/01-location-runtime.en.md) and
[Redis Location Store](../../05-location-relocation/02-location-store-redis.en.md). The
Location provider stores the Framework's opaque record as a
version-conditional atomic batch, and the Relocation Store separately
stores an immutable blob at a Framework-issued reference. The Framework stores nothing in the Relocation Store. The state handoff payload of an Actor/Spot relocation is
transferred as chunks directly from source to target, and the result of a request completed after relocation is stored
in the Location Store.

---
<!-- framework-adapter-nav:bottom:start -->
[Java contract table of contents](README.en.md) | [Language interface table of contents](../README.en.md) | [Previous: Java handler interface](02-handler-interfaces.en.md)
<!-- framework-adapter-nav:bottom:end -->
