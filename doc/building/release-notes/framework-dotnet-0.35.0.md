[English](./framework-dotnet-0.35.0.md) | [한국어](./framework-dotnet-0.35.0.ko.md)

# ZLink .NET Framework 0.35.0 Release Notes

Framework 0.35.0 uses the .NET binding 1.27.0 and Core 1.27.0.

## Compatibility Changes

- The Location Store uses the v12 format with per-ID generation counters and capacity counters. The Provider SPI gains `ZLinkStoreCondition.SumAtMost`, `ZLinkStoreMutation.Add`, and `ZLinkStoreWriteResult.Corrupt`. At startup, the conversion moves v11 data to v12; if the conversion batch conflicts or its response is lost, it rereads the old record and the target counter keys and then ends, retries, or stops with a startup configuration error. (#4522, #5548, #5737)
- Aggregate Location records use the shared §8.3 storage format. On startup, the store conversion reads and settles legacy v11 aggregates left by 0.34.x before removing their roots. (#5354, #6355)
- Standalone Actor relocation writes the target authority instead of the legacy `ZLAP` wrapper. Multi-participant relocation keeps the participant record as the sealed source bytes, and only the aggregate commit changes the owner location values to the target; legacy `ZLAR`/`ZLAP` input is read and written in the current format. (#5354, #6314, #6323)
- Actor saved work uses the shared `ZLinkFrameworkMultipart` payload (`application/x-zlink-multipart`) instead of the private `application/x-zlink-actor-frame-v1` frame. The new reader accepts the earlier .NET frame and Node.js JSON formats, but older readers do not accept the new payload. (#4789, #6457)
- The encoded size limit of a relocation data chunk is now `64 MiB + 23 bytes` (67,108,887); before, a chunk filled to 64 MiB was rejected by the decoder with `limit`. (#5040, #5466)
- STREAM login admission adds five settings: `AdmissionQueueEnabled`, `AdmissionQueueKey`, `AdmissionQueuePreviousKey`, `AdmissionGlobalLimit`, and `AdmissionQueueMeshName`. The connector gains the `ZlinkStreamAdmissionWaiting` event with the request packet name, the Actor ID (when present), and the retry delay. (#4546, #5566, #5937)

## Behavior Changes

- STREAM nodes can optionally verify UDP connect tokens on TLS/WSS fallback connections. Configure `ConnectTokenVerification` with the current key and enable it; `IZLinkSessionContext.ConnectTokens.TryVerify` verifies a token, and a token is consumed only after authentication succeeds and the Actor bind completes. Verification is disabled by default. The registry allows a one-second difference between the issuer clock and the netcode expiry clock, so a token with an observed age of 61 seconds is accepted and 62 seconds is rejected. (#3816, #6530)
- STREAM login admission limits concurrent authentication per node (default: effective cores × 8). When admission is full, the server returns an `unavailable` error with a retry delay before the handler runs, and the connector retries the same request after that delay within `MaxAdmissionWait`. The second stage adds a queue Instance Spot, `$zlink.AdmissionQueue`, with a node budget and a global limit. (#4546, #5566, #5937)
- The server STREAM heartbeat uses one one-shot timer per session instead of a node-wide sweep. The first ping is sent at the connection time plus the interval, and the no-receive deadline is measured from the later of the connection time and the last inbound frame. (#5315, #5494)
- The STREAM reader confirms no-receive and idle expiry after it applies received frames, and it stops judging these deadlines while it waits for an application permit, measuring again from the time the permit is acquired. (#5583, #5637, #5642, #5660)
- A STREAM session creation failure is settled once for that connection, reported through the runtime logger and message flow, and closes only that connection. (#5394, #5574)
- After a same-process owner lease re-claim, the host admits new work only after the new owner descriptor has been published. (#3877, #5565)
- Relocation progress is written to `aggregate.relocation`, and the recovery that resumed an in-progress relocation from the durable payload after a restart is removed. (#5353, #5427)
- A session bind to an Actor whose authority does not exist returns `NotFound`; it was `Unavailable`. (#5403, #5453)
- A cross-node Actor Join on an Actor with relocation disabled fails at the source with `Rejected`, before the remote request. (#5593, #5613)
- A local session Actor SEND relay completes when the Actor's mailbox accepts the message, not when the handler finishes. A sealed Actor mailbox rejects with `Rejected` instead of `NotFound`. (#5833, #5983, #6325)
- When a Join completion callback fails, the Actor is sealed, and a late ordinary message is rejected with `Unavailable` on the same node and from other nodes; before, the handler could run and reply normally. (#5788, #5829, #5857)
- A target `OnJoinedActor` exception after the Join commit no longer changes the accepted Join result; it is reported through flow diagnostics and the unhandled callback error. (#5040, #6391)
- A Ready Instance Spot one-way send that reaches the previous owner is followed to the new owner with command 55 `instanceSpotFollow`. (#5452, #5782, #6221)
- An Instance Spot send waits for a `Creating` Spot with no time limit, while a request keeps its own deadline, which now applies from the first authority read. (#4546, #6273, #6322, #6379)
- An Actor creation caller ends at its deadline with `DeadlineExceeded` without waiting for the Store response, and an Actor creation whose caller deadline has already fired is not handed off to the target. (#6065, #6280, #6324)
- A command 42 relocation seal request is submitted once; if command 43 does not arrive by the seal wait deadline, relocation fails instead of resending command 42. (#5996, #6435)
- A remote Actor destroy is sent once as a one-way command 27 to the admitted owner. Actor destroy publishes `Closing` first, so `GetOrCreate` and `Find` follow §6.8 while it is closing. (#4397, #5697, #5731)
- Public Actor and Spot lifecycle results are completed in a new turn of the completion dispatcher, not on the Store or transport I/O call stack. (#5905, #5948)
- A closed Message passed to the Framework application ingress is rejected with `ObjectDisposedException` instead of being copied as an empty payload. (#5971, #6240)
- A Context Close that joins an in-progress Close ends only with the shared result or its own cancellation, and the Close registration is released after the result is decided. (#5674, #5947, #5953, #6227)
- A User Spot Close goes to the current owner and is rejected with `SpotMoving` while the Spot is moving; before, it could be rejected with `RouteNotConnected`. (#5675, #5702)
- Relocation results for captured requests are recorded and delivered as per-request Location Store reply rows, and the target persists completion results before delivering them. (#5040, #5379, #5651, #5766, #6085)
- In-memory Location Store no longer checks Entry Spot ID claims, so it matches the provider. (#4046, #5470)
- MeshNode placement and Entry Spot Join target selection use the existing discovery observation: when a candidate is still `Preparing`, the caller waits for the next discovery update, and the Store is reread once only when there is no candidate. (#4222, #4789, #4910, #5457, #6504)
- An `encode_error` on an Actor send and an exception from a one-way Spot handler are recorded in flow logs and stderr with typed diagnostics. A telemetry provider failure fallback record is written as one line. (#5522, #5622; #5996, #6230)

## Defect Fixes

- A failure to accept the source-leave notification of a remote Actor Join is now recorded as a runtime error instead of being lost. (#5440, #5474)
- A connector disconnect fails only the pending requests of the disconnected session. (#5433, #5512)
- The Location heartbeat no longer runs later than scheduled when the clock advances between reading the time and registering the timer. (#5448, #5532)
- An Actor Join waits for the previous relocation cleanup to finish before it starts. (#5373, #5557)
- Releasing an ended owner uses the descriptor policy of the node that creates the next incarnation, so a remote `GetOrCreate` is no longer stuck on `Unavailable` when the requesting node has no factory. (#5400, #5570)
- After a SpotWide relocation, `FindAsync` projects the Spot from the target's dispatch readiness, and requests that arrive after the Store commit but before dispatch opens are admitted rather than rejected. (#5556, #5576, #5602, #5615)
- A Spot whose preparation ends in a stop is no longer rolled back; the stop close cleans it up. (#5620, #5650)
- Automatic connection does not create a second connection intent for a peer that already has a selected route or a manual intent. (#5439, #5607)
- A reconciliation call no longer picks up a relocation target attempt that was aborted, which could hang target shutdown. (#5609, #5661)
- Generation shutdown waits for accepted discard cleanup before closing the transport, a discard confirmed after the drain treats the closed transport as a normal terminal, and waiting routes of a Spot discard are released locally. (#5655, #5670, #5717, #5741)
- Application metadata size is judged once, as the sum of field 13 values, for envelope and packed-frame paths. (#4752, #5692)
- Application receive on a selected route requires only local admission, not the peer's ADMIT. (#5431, #5716)
- A Node to .NET Entry Spot Join checks the target fence against the node descriptor and no longer returns `InvalidState(111)`. (#4789, #6437)
- An Actor `Closing` whose owner lease has expired no longer waits for the release wait. (#4397, #5836)
- With a prepared aggregate, a source `Preserve` at the Restore deadline competes with the target `NewOwner` instead of being rejected. (#5797, #5847)
- Instance Spot messages received during relocation are carried as `instanceSpotActivation` records and replayed on the target, and a `Relocating` peer remains a direct send target. (#5739, #5770, #6388)
- Relocation staging accepts an Instance Spot Follow that carries the committed target fence. (#5846, #5874)
- The source writes the relocation target list and progress to the authority, and the side that clears the progress cleans the list. (#5354, #5739, #6385)
- A relocation unit left unresolved at the stop deadline does not call the Store again, and its Join caller receives `Unavailable`; accepted-but-unclaimed Actor handoffs are discarded at shutdown drain. (#5797, #5914, #6023, #6220)
- A forced stop observes the cleanup of accepted Actor and Spot target attempts before it returns `ForceStopped`. (#6029, #6340, #6354)
- A confirmed target commit is the result of a unit, and source cleanup only reports. (#6029, #6236)
- An internal deadline expiry in an uncertain aggregate Store step returns `Unavailable` with the cause preserved, instead of leaking a cancellation exception. (#6029, #6093)
- The serial execution queue publishes its completion after the close registration, so drain cannot finish before the close enters the queue. (#6029, #6183)
- Startup claim cleanup waits for the provider's original task until the Stop deadline and releases the claim when it is confirmed as its own. (#5950, #6196)
- An Actor Join is bounded by the host shutdown deadline, and a Spot closing terminal is decided once. (#5996, #6182)
- STREAM diagnostics and processing-path logs go through the process telemetry worker, so a blocked logging provider no longer delays heartbeat pongs and session-closing frames. (#5996, #6103, #6459)
- A standalone Actor commit hashes the source authority payload, its `NewOwner` commit checks the target's remaining capacity, and the aggregate and `NewOwner` commits check only the Store version, the target owner lease, and capacity. (#5354, #6253, #6289, #6344)
- InMemory capacity is recorded once per Mesh name and RID across lifecycles. (#5354, #6309)
- A new attempt for the same target is accepted through one conditional write on the representative authority record. (#5354, #6365)
- An aggregate commit rejects a preserved participant whose owner location differs from the target, with `DataLost`, without partially updating the aggregate. (#5354, #6423)
- An accepted UserSpot or Actor create operation runs its callback even if the deadline passes before the callback starts. (#5961, #6311)
- Removing the Location recovery record and opening admission are published together, so Actor work accepted between the two is no longer rejected with `OwnershipLost`. (#5322, #6518)
- Source cleanup after relocation no longer waits for the command 29 completion; the source registry owns the notification. (#4789, #6472)
- A rejection while owner lease admission has not yet opened is no longer reported as an expired deadline. (#5970, #6042)

## Performance Improvements

- The server STREAM heartbeat no longer sweeps the whole node on every tick; each session has its own timer, so the cost per tick no longer grows with the session count, and pings are no longer concentrated on the same tick. (#5315, #5494)
- The connector reuses pooled request frame buffers; in the measured case, allocation for 1,000 requests fell from 35.1 MB to 2.6 MB. (#4546, #5566)
- Capacity admission uses a Store-side `SumAtMost` condition, which removes the shared capacity record compare-and-set retry. (#4522, #5548)

## Known Limitations

- In the measured 1 Mbps transfer of 64 KiB reliable blocks, 5% packet loss produced a median receipt-only completion time of 1.633–1.656 times the 2.097152-second theoretical time across 200–250 ms retransmission intervals; this exceeded the 1.5× target. (#3816)
- Reuse of the same connect token across the UDP path and the TLS/WSS fallback path is a known limitation of the specification; the .NET registry judges token reuse on the TLS/WSS path only. (#3816, #6530)
- UDP connect-token verification (`ConnectTokenVerification`) is disabled by default (`Enabled` is off). (#3816, #6530)
- NetworkSync is optional: the `fps-entry-lobby` default profile does not use it. (#3774, #5783)
- iOS real-device behavior (connection, long-running use, suspend/resume, close during shutdown) and Unity IL2CPP `__Internal` linking are a known limitation: real devices not verified. The iOS simulator run passed (run 47225201648). (#3816)

## Install

```xml
<PackageReference Include="Zlink.Framework" Version="0.35.0" />
<PackageReference Include="Zlink.HttpClient" Version="0.35.0" />
```

The release tag is [`framework-dotnet/v0.35.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-dotnet%2Fv0.35.0).
