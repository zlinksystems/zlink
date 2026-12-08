[English](./framework-java-0.35.0.md) | [한국어](./framework-java-0.35.0.ko.md)

# ZLink Java·Kotlin Framework 0.35.0 Release Notes

Framework 0.35.0 uses the Java binding 1.27.0 and Core 1.27.0.

## Behavior Changes

- STREAM authentication can use a node-wide concurrent admission limit and a queued admission stage with a global limit. The connector honors the server's retry delay and waits in the queue up to its configured limit. (#4546, #5568; #4546, #5962)
- A local session Actor one-way send completes when its mailbox accepts the message; it no longer waits for the handler to finish. (#5833, #5941)
- Ready Instance Spot one-way Message Follow uses the `instanceSpotFollow` command across languages. (#5452, #6221)
- A Creating Instance Spot send keeps waiting for the authority to change beyond the activation deadline; a request retains its own deadline, and runtime shutdown ends the wait. (#4546, #6279)
- Actor creation stops at the caller's deadline and does not hand off a reservation after that operation has ended. (#6065, #6268; #6065, #6336)
- A command 42 relocation seal request is submitted once. If command 43 does not arrive by the seal wait deadline, relocation fails instead of resending command 42. (#5996, #6435)

## Defect Fixes

- Actor creation preserves typed failure causes, so a temporarily unavailable owner is reported as Unavailable and callers can retry. (#5461, #5492)
- A STREAM connector disconnect now fails requests and writes owned by that transport only; it no longer disrupts work on a newer connection. (#5513, #5523)
- A committed Actor Join can complete without waiting for source leave notification submission, and an exception from the target's post-commit `OnJoinedActor` callback no longer changes the accepted Join result. (#5479, #5531; #5040, #6381)
- User Spot placement can select a target again after a competing creation releases its reservation. (#5530, #5546)
- A reservation conflict is classified from one authority re-read, so the caller can distinguish a stale target from an exhausted capacity. (#5530, #5765)
- Requests arriving after relocation commits but before the target dispatch opens are held for the target instead of being rejected as stale. (#5576, #5626)
- A Join to an Actor with relocation disabled is rejected by the source, and failed Join completion makes later messages to that Actor unavailable. (#5593, #5608; #5788, #5866)
- Relocation runs its shell, Actor, and aggregate batches in order, and shutdown preserves eligible relocation work before stopping. (#5475, #5596; #5475, #5633; #5797, #5816)
- Instance Spot Follow messages received by a committed target are accepted during relocation staging. (#5846, #5938)
- A deferred remote Join whose source has no authority by the stop deadline fails with Unavailable. (#5797, #6008)
- At the host stop deadline, unresolved relocation units end with Unavailable and their Join records are cleaned up without another Store request. (#5797, #5890)
- STREAM reader idle and no-data expiry is decided by the reader, preventing it from expiring a live connection based on stale observations. (#5637, #5657)
- Session bindings remain routable until their disconnect tombstone is reached. (#4397, #5767)
- Spot Context Close calls for the same registration join the existing close result instead of submitting a second close transition. (#5947, #6242)
- `ZLinkFrameworkRuntime.close()` called from a runtime execution context now fails immediately with `IllegalStateException` rather than waiting on itself. (#5996, #6295)

## Known Limitations

- In the measured 1 Mbps transfer of four 64 KiB reliable messages with a one-message window and 5% packet loss, completion took 1.633–1.656 times the theoretical receipt-only transfer time. (#3816)

## Install

```kotlin
dependencies {
    implementation("systems.zlink:zlink-framework-core:0.35.0")
    implementation("systems.zlink:zlink-http-client:0.35.0")
}
```

The release tag is [`framework-java/v0.35.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-java%2Fv0.35.0).
