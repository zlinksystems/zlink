---
title: "Location · Java"
---

<!-- generated:start -->
<!-- This file is generated from `common/guide/server/25-location.en.md`. Do not edit directly.
     Edit the common source instead, then regenerate with `python3 doc/site/scripts/generate_language_guides.py`. -->
<!-- generated:end -->

# Location

<!-- framework-adapter-nav:start -->
[Guide Home](README.en.md) | [Previous: Session and Actor](24-actor-session.en.md) | [Next: Monitoring](26-monitoring.en.md)
<!-- framework-adapter-nav:end -->

<!-- language-switch:start -->
View in another language — [C++](../../../cpp/guide/server/25-location.en.md) · [C#/.NET](../../../dotnet/guide/server/25-location.en.md) · **Java** · [Kotlin](../../../kotlin/guide/server/25-location.en.md) · [Node/TypeScript](../../../node/guide/server/25-location.en.md)
{ .zlink-langswitch }
<!-- language-switch:end -->

!!! info "What you get from this chapter"

    You can ask which node a Spot or Actor is on right now, holding nothing but its id.
    The code comes from the [tutorial README in the examples repository](https://github.com/zlinksystems/zlink-java-examples/blob/main/tutorial/README.md); follow its Download, Build, and Run sections to reproduce the results below.

[Spot](21-spot.en.md) and [Actor](22-actor.en.md) were called by id alone, and the Framework
found which node they were on. The place that holds that record is the **Location Store**. This
chapter covers reading that record from an application; what the Store writes down, and how
processes find each other through it, is covered by
[How Channels Work](30-channel-patterns.en.md#61-location-store--where-who-is-where-is-written-down).

## 1. Lookup Against Call — a Lookup Changes No State

A call makes the target do something. A lookup **reads the location without touching the
target.** Use it to show which server a room is on right now on an operations screen, or to
confirm that the record changed after a target was moved.

<iframe class="zlink-diagram" src="/common/diagrams/25-location-find-en.html" title="find asks the Store and stops there" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/25-location-find-en.html" target="_blank">↗ View larger</a></p>

What comes back is the record as it stands at that moment. It does not confirm that the target
actually answers, so **when you have to know whether it is alive, send a request rather than a
lookup.**

## 2. The Store Requirement on a Node That Looks Up

A lookup reads the Store, so the process doing the lookup has to have that Store registered
**under the same prefix**. See [Store plugin setup](#store-setup) for registration.

A node that runs neither Spots nor Actors and only calls them needs the Location Store alone.
The Relocation Store is required only on a node that registers an Instance Spot factory or any
factory using `RecreateOnRelocation` or `PreserveStateWith`. A node with no Instance Spot factory
where every factory uses `DisableRelocation` may omit it.

### 2.1 Store Plugin Setup {#store-setup}

Choose **Redis** or **Redis with etcd**. Register each of the two Stores once with the existing APIs.

| Plugin | Location Store | Relocation Store | Use when |
| --- | --- | --- | --- |
| Redis | Redis | Redis (same server) | Deployments meeting the [Redis durability condition](../../../common/spec/server/05-location-relocation/02-location-store-redis.en.md#1-scope-and-audience). |
| Redis with etcd | etcd (3 voters) | Redis | Deployments needing automatic failover. |

Run the registration code in the server's Framework configuration callback. Place `using`, `import` and `#include` declarations at file scope. Processes share the Location prefix or etcd namespace; the two Redis Stores use distinct key prefixes.

#### Redis

Production Redis must meet the [durability condition that successful changes never roll back](../../../common/spec/server/05-location-relocation/02-location-store-redis.en.md#1-scope-and-audience). Both Stores use the same Redis server.

Use the same version as Framework core. Kotlin installs the same Java packages.

```kotlin
implementation("systems.zlink:zlink-framework-locations-redis:$zlinkFrameworkVersion")
```

```java
import systems.zlink.framework.locations.redis.ZLinkRedisLocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationStore;
import systems.zlink.framework.locations.redis.ZLinkRedisRelocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisRelocationStore;

options.addLocationStore(new ZLinkRedisLocationStore(new ZLinkRedisLocationOptions()
    .setConnectionString("127.0.0.1:6379").setKeyPrefix("game:location:")));
options.addRelocationStore(new ZLinkRedisRelocationStore(new ZLinkRedisRelocationOptions()
    .setConnectionString("127.0.0.1:6379").setKeyPrefix("game:relocation:")));
```

The Framework owns Store lifetime after registration.

#### Redis with etcd

Use this choice for deployments needing automatic failover. Place the Location Store on three etcd voters on separate physical hosts and the Relocation Store on Redis. Install the Redis package as well. Initialize the namespace before use and run the Store management process as described in the [etcd operations requirements](../../../common/spec/server/05-location-relocation/07-location-store-etcd.en.md). The HTTP endpoints below assume a trusted development network; configure production TLS and authentication through the options in that document.

Use the same version as Framework core. Kotlin installs the same Java packages.

```kotlin
implementation("systems.zlink:zlink-framework-locations-redis:$zlinkFrameworkVersion")
implementation("systems.zlink:zlink-framework-locations-etcd:$zlinkFrameworkVersion")
```

```java
import java.util.List;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;
import systems.zlink.framework.locations.redis.ZLinkRedisRelocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisRelocationStore;

options.addLocationStore(new ZLinkEtcdLocationStore(new ZLinkEtcdLocationOptions()
    .setEndpoints(List.of("http://etcd-1:2379", "http://etcd-2:2379", "http://etcd-3:2379"))
    .setNamespace("game")));
options.addRelocationStore(new ZLinkRedisRelocationStore(new ZLinkRedisRelocationOptions()
    .setConnectionString("127.0.0.1:6379").setKeyPrefix("game:relocation:")));
```

The Framework owns Store lifetime after registration.

## 3. Asking Where an Id Is

A Spot is asked of the spot manager and an Actor of the actor manager. Both take the id alone,
and neither names a node to ask.

```java
--8<-- "framework/languages/java/tutorial/java/Client/src/main/java/systems/zlink/tutorial/client/ClientApplication.java:location-find"
```

What comes back is one reference carrying the id and the node name, and an empty result when
nothing is found. A lookup answers **only for a target that can receive a message now**, so a
target still being created, or in the middle of a move, comes back empty as well. One empty
result is therefore not a verdict that no such id exists.

## 4. What You See When You Run It

With the tutorial Server and Client running as the README's Run section specifies, send these `curl` requests to the Client's HTTP surface: each HTTP response appears on `curl` stdout, and the creation and lookup handler records appear on the Server process's stdout or in `server.log`.

```bash
curl -X POST http://127.0.0.1:5080/rooms \
  -H 'Content-Type: application/json' -d '{"title":"lobby"}'
# "5ce8339b-ec20-42d8-a117-a74677ad9af0"

curl http://127.0.0.1:5080/locations/rooms/5ce8339b-ec20-42d8-a117-a74677ad9af0
# {"spotId":"5ce8339b-ec20-42d8-a117-a74677ad9af0","generation":1,"node":"game-server-1"}

curl -X POST http://127.0.0.1:5080/players/p7 \
  -H 'Content-Type: application/json' -d '{"nickname":"rookie"}'
# "created"

curl http://127.0.0.1:5080/locations/players/p7
# {"actorId":"p7","generation":1,"node":"game-server-1"}

curl http://127.0.0.1:5080/locations/players/ghost
# 404
```

Both the room and the player answered `game-server-1`. The last call asked for an id that was
never created, and the empty result became a 404.

## 5. The Scope of a Lookup Result — a Node Name Is Not a Call Address

The node name a lookup returns is **the location at that instant**, not a call address. A call
gives the id alone, exactly as in [Spot](21-spot.en.md) and [Actor](22-actor.en.md). The
Framework reads the same record again on every call, so a target that moves to another node
after the lookup is still reached. Take the node name and send through
[calling a node directly](20-channel-messaging.en.md#36-calling-a-node-directly) and that
following is lost.

There is a place where the reference itself is passed on. A call that closes or destroys takes
only the [generation that reference points at](22-actor.en.md#33-generation-in-a-reference) and
leaves a target recreated under the same id untouched.

## 6. Creation under load {#creation-load}

When concurrent calls try to create the same Actor ID or Spot ID, only the target that obtains
creation authority from the Location Store runs the factory. Calls that do not obtain that
authority start no separate factory.

During a login surge with distinct Actor IDs, each new ID requires a Location Store round trip
to reserve creation authority and a write to commit the approved creation. Throughput and latency
depend on Store performance and placement and capacity at the target nodes. Measure end-to-end
creation latency under the expected login load and use those results to set the deadline.

## 7. Related Documents

- State objects called by id — [Spot](21-spot.en.md) · [Actor](22-actor.en.md)
- What the Store writes down — [How Channels Work](30-channel-patterns.en.md#61-location-store--where-who-is-where-is-written-down)
- Operational queries — [Operations and Lifecycle](12-operations.en.md#6-location-readiness-and-operational-queries)
- A running version of this chapter's code — [the tutorial README in the examples repository](https://github.com/zlinksystems/zlink-java-examples/blob/main/tutorial/README.md)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>
