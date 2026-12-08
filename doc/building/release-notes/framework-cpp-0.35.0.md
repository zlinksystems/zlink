[English](./framework-cpp-0.35.0.md) | [한국어](./framework-cpp-0.35.0.ko.md)

# ZLink C++ Framework 0.35.0 Release Notes

Framework 0.35.0 uses the C++ binding 1.27.0 and Core 1.27.0.

## Compatibility Changes

- The C++ Location Store moves to format v12: per-Actor owner and object generation counter rows, and per-node, per-dimension active/pending capacity counter rows. Existing v11 rows are converted once at startup, after which the v12 format marker is read. (#4522, #5867)
- The Location Store SPI adds the capacity counter operations `SumAtMost`, `Add`, and `Corrupt`; the in-memory, Redis, and etcd providers apply the same semantics. (#4522, #5524)
- `logging_builder_t::captured_records()` now returns a `std::vector<log_record_t>` snapshot by value instead of a const reference, and is no longer `noexcept`. This changes the C++ binding ABI; applications must be rebuilt. (#5994, #6202)
- Relocation results are stored as per-request reply rows in the Location Store instead of a relocation completion blob. (#5379, #6082)
- SpotWide aggregate relocation uses the shared sealed member list and the authority row's `aggregate` marker and `visibleStoreVersion`; the C++-only lock row and commit page are removed. (#4718, #5728)
- The relocation chunk encoded limit `relocationChunkEnvelopeBytes` is 64 MiB + 23 bytes (67,108,887), so a chunk filled to 64 MiB is no longer rejected with `limit`. (#5040, #5466)
- A standalone Actor relocation commit hashes the source authority payload, and the target rebuilds a one-entry inventory to compare digests. (#5354, #6253, #4789, #6090)

## Behavior Changes

- STREAM login admission limits concurrent authentication per node; a rejected connector retries the same request after the server's retry delay. Object Servers add a login queue (`$zlink.AdmissionQueue`), which the connector joins and waits in. (#4546, #5582, #5907)
- After a same-process owner lease re-claim, the host admits new work only after the new descriptor is republished. (#3877, #5565)
- A cross-node Join of an Actor with relocation disabled ends as `Rejected` at the source before the remote request. (#5593, #5624)
- An Instance Spot call waits for a live `Creating` attempt. (#4546, #6361)
- A Join preparation expires after the target's default request timeout. (#4789, #6353)
- A Spot Context Close called after local activation is released, or on a Spot detached from its node, joins an in-progress Close. (#5947, #6212; #6031, #6370)
- The in-memory Location Store no longer checks Entry Spot ID claims; uniqueness relies on UUID v4 issuance and reservation format rejection, as in the other providers. (#4046, #5470)
- Actor destroy publishes `Closing`; `Find` and `GetOrCreate` no longer return an Actor being destroyed, a second destroy joins the in-progress one, and a remote destroy goes through the owner instead of deleting the authority. (#4397, #5722)
- A Ready Instance Spot one-way sent to the previous owner after a move is forwarded to the new owner with command 55 `instanceSpotFollow`. (#5452, #5782, #6221)
- If command 43 does not arrive by the seal wait deadline, C++ relocation sends command 44 to participants that are already sealed instead of leaving them sealed. (#5996, #6436)
- The application metadata limit of 1,024 bytes is judged by the size of ChannelHeader field 13, for both send and receive. (#4752, #5726)
- A RouteMesh started without a routing ID picks `<prefix>-<lowercase UUID v4>` at startup, using the MeshName when no prefix is given. (#5676, #5856)
- An Actor Join stays `Accepted` when the target's `OnJoinedActor` callback throws after the commit, and Join finalize runs the callback after the commit. (#5040, #6396, #6419)
- A closed raw `Message` is rejected from Actor `create` and `get_or_create` input before dispatch with the standard argument error. (#5971, #6249)
- A session bind to an ActorRef whose authority is missing is reported as `NotFound`. (#5403, #5453)
- MeshNode placement selects the target from the existing discovery observation and re-reads the Store once only when no candidate exists, instead of re-reading it on every request. (#4222, #4910, #5457)
- Actor creation ends at the caller's deadline, and a remote creation is not handed off to the target after that deadline; on expiry the host does not wait for the Store abort. (#6065, #6386, #6404, #6411)
- A late ordinary message to an Actor whose Join completion failed is rejected immediately with `Unavailable`, and a late send is dropped. (#5788, #5843, #5978)
- While a STREAM reader waits for an application permit, the no-receive and idle deadlines are not evaluated; they restart from the time the permit is granted. Server pings continue. (#5583, #5635)
- With `use_async`, application logs are written on a worker according to the overflow policy; Framework diagnostics and Host shutdown states are recorded through the process telemetry worker. (#5994, #6367, #6202; #5957, #6200)
- Actor payload encode failures and Spot handler failures are recorded in their message flow as dispatch errors, and typed JSON errors include the message name and field path. (#5522, #5819)
- A local Spot or Actor send that is accepted but cannot be published because the queue, owner, or lane has stopped records one dispatch error (`shutdown` or `drop`). (#5833, #6363)
- `stream_t::close()` completes after the connection has closed and the closed metric is recorded; a `close()` inside a session callback turn still returns immediately. (#5996, #6405)
- STREAM session creation failure is settled once in that connection's admission, logged as an error, and fails the triggering message flow with `session_creation_failed`. (#5394, #5574)

## Defect Fixes

- Relocation records `Preparing` on the source and `Prepared` on the target in the Location authority, and the source starts no application capture when the `Preparing` write fails. (#4761, #5467)
- Releasing an ended owner uses the descriptor policy of the node that will create the next incarnation. (#5553, #5594)
- A relocation target receives requests carrying the committed owner generation before dispatch opens, instead of rejecting them as `stale_generation`. (#5576, #5646)
- An application record already received over a route that has since ended is delivered using the route's admitted generation, and a receiver processes records from a peer admitted on the current route. (#5431, #5634; #5662, #5707)
- STREAM no-receive and idle expiry is decided by the reader after a receive rotation, and the plain TCP reader no longer expires a connection before applying a frame that already arrived. (#5637, #5668; #5855, #6099)
- Host shutdown no longer waits behind a STREAM WS/TLS session callback that does not finish; session waits and worker joins follow the Host shutdown deadline. (#5518, #5545)
- A Spot timer retired by cancel or same-name re-registration is removed from the timer list. (#5477, #5544)
- Stopping the Location runtime runs once, and an unstarted Location runtime destructor and move/quiescence completions no longer borrow a closed completion dispatcher, which ended the process. (#5506, #5559; #5535, #5616; #5648, #5705)
- A synchronous `close()` inside a Stream Connector `wait_for` predicate returns instead of blocking on its own strand. (#5432, #5639)
- Host `Relocate` no longer reports `Blocked/ManualTopologyUnsupported` for an addressless ClientServer client or Fanout subscriber. (#5663, #5718)
- The STREAM and HTTP listener lists are written at one boundary by startup rollback and the shutdown worker. (#5684, #5778, #5848)
- On Windows, a Stream listener no longer sets `SO_REUSEADDR`, so binding a port that is already in use fails. (#6065, #6155)
- Spot node drain and host stop wait for Actor Join delivery work, including deferred Join barriers, before releasing Spot resources. (#3940, #5756; #5278, #6109)
- A preparation terminal is emitted after the lifecycle barrier, so a shutdown after a startup failure no longer overtakes a late drain. (#5860, #5884)
- A host relocation carries Instance Spots in its execution inventory, and Instance Spot requests keep their operation ID and deadline when re-delivered after a stale route. (#5690, #6078; #5739, #6446)
- Relocation carries Instance Spot messages and replays them on the target; replies for requests during relocation complete to the original caller, and a sealed Instance Spot's Ready command 39 input joins the ordinary Spot ingress hold. A Ready Instance Spot request that arrives after the seal is answered `Unavailable` once, and a retry with the same operation ID succeeds on the target. (#5739, #6351, #6397, #6403, #6409)
- A remote Entry Spot Join passes the Actor ID so it waits for the previous source cleanup (#4789, #6090; #5373, #5557), and Entry Spot target selection follows the MeshNode §5.2 wait and re-read when the replacement is Serving but not yet admitted. (#4789, #6500)
- A deferred remote Join whose authority is unsettled at the stop deadline ends as `Unavailable`, with the original OperationId in the `Accepted` completion; unclaimed Accepted Actor joins are discarded at the host shutdown seal. (#5797, #5844, #6050, #6205, #6233, #6399)
- A Relocation `Preserve` submitted at the Restore deadline competes with the target `NewOwner` even for a source row bound to a prepared aggregate; an Actor restore no longer rejects an install target holding only a Message Follow cache. (#5797, #6105, #6467)
- Aggregate commit checks the target owner lease rather than the live target descriptor, and the InMemory capacity record is kept per Mesh name and RID. (#5354, #6338, #6298)
- Relocation keeps the source owner location in the seal record and accepts the next attempt to the same target. (#5354, #6466)
- A target adopts committed authority written by the new relocation writer, and v11 committed aggregates keep their relocation fields. (#5354, #6410, #6424)
- C++ startup no longer fails on old Java v11 `Aborted` aggregates; terminal aggregate lists are removed after progress fields, and direct prepare seals the list before publishing `preparing`. (#5354, #6433, #6434, #6438)
- Internal senders (route origin, message follow) no longer create a Spot object named after the sender Spot ID. (#4522, #6383)
- The receive role no longer sleeps until the deadline of a maintenance calculation started before a state change. (#4397, #6389)
- Conan builds of the C++ Framework use the protoc selected by Conan, and the Redis Location Store target finds Boost headers through the shared helper in prebuilt archives. (#5414, #5443; #5597, #5610)
- A failed or unsupported instrumented-install build is rejected before dependencies are downloaded. (#5804)

## Performance Improvements

- Server STREAM heartbeat uses one one-shot timer per session, phased from the connection time, replacing a node-wide sweep each tick. (#5315, #5494)
- Redis Location scripts run with `EVALSHA` and fall back to `EVAL` only after `NOSCRIPT`. (#5458, #5564)
- The stream connector request path reduces moves and copies of packets, headers, and results. (#5845, #6100)

## Known Limitations

- In the measured 1 Mbps transfer of four 64 KiB reliable blocks (acknowledgment window 1 and 4) at the product default send intervals (server 16 ms, client 2 ms), 5% packet loss produced a median receipt-only completion time of 1.53–1.57 times the 2.097152-second baseline over ten seeds, which does not reach the 1.5 target. Some seeds exceed 1.5 (maximum 1.695). A shorter server send interval meets the target in the test but costs considerably more server CPU, so this stays a known limit. (#3816, #6533)

## Install

Choose the Framework archive for your platform from the [GitHub Release](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.35.0).

The release tag is [`framework-cpp/v0.35.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.35.0).
