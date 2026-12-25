# Location

!!! info "What you get from this chapter"

    You can ask which node a Spot or Actor is on right now, holding nothing but its id.
    The code comes from the [tutorial README in the examples repository](https://github.com/zlinksystems/zlink-<language>-examples/blob/main/tutorial/README.md); follow its Download, Build, and Run sections to reproduce the results below.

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
**under the same namespace**. Nodes that run Spots and Actors and nodes that only call them register the
same single Store. See [The Location server and Store registration](#store-setup) for the code.

### 2.1 The Location Server and Store Registration {#store-setup}

For the Location Store, we recommend the **Location server** `zlink-location` that ZLink provides. It has etcd
embedded. Start the server and register its address in your app. The server initializes the store, advances its
clock, and cleans up expired records. To use another store, implement the Location Store interface yourself and
register it.

**Start the server.** For development and for a small service, this one command is enough.

```sh
zlink-location --data ./location-data
```

It listens on `127.0.0.1:2379`. Records stay in the `--data` folder and continue after the server restarts.

**Register it in the application.** Run the registration code in the server's Framework configuration
callback. Place `using`, `import` and `#include` declarations at file scope. All processes that have to find
each other use the same Location server and the same namespace. The namespace `zlink` in the code below is the
server's default. If you changed it on the server, give the application the same value.

=== "C#/.NET"

    ```sh
    dotnet add package Zlink.Framework.Locations.Etcd
    ```

    ```csharp
    using Zlink.Framework.Locations.Etcd;

    options.AddLocationStore(new ZLinkEtcdLocationStore(o =>
    {
        o.Endpoints.Add("http://127.0.0.1:2379");
        o.Namespace = "zlink";
    }));
    ```

=== "C++"

    Import from a `zlink_framework` package installed with the `framework-locations-etcd` extension.

    ```cmake
    find_package(zlink_framework CONFIG REQUIRED)
    target_link_libraries(my_server PRIVATE zlink::framework zlink::framework_locations_etcd)
    ```

    ```cpp
    #include <zlink/locations/etcd.hpp>
    namespace fw = zlink::framework;

    fw::etcd::etcd_location_options_t location;
    location.endpoints = {"http://127.0.0.1:2379"};
    location.key_namespace = "zlink";
    options.add_location_store(
      std::make_shared<fw::etcd::etcd_location_store_t>(location));
    ```

=== "Java"

    Use the same version as Framework core. Kotlin installs the same Java package.

    ```kotlin
    implementation("systems.zlink:zlink-framework-locations-etcd:$zlinkFrameworkVersion")
    ```

    ```java
    import java.util.List;
    import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions;
    import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;

    options.addLocationStore(new ZLinkEtcdLocationStore(new ZLinkEtcdLocationOptions()
        .setEndpoints(List.of("http://127.0.0.1:2379"))
        .setNamespace("zlink")));
    ```

=== "Kotlin"

    Use the same version as Framework core. Kotlin installs the same Java package.

    ```kotlin
    implementation("systems.zlink:zlink-framework-locations-etcd:$zlinkFrameworkVersion")
    ```

    ```kotlin
    import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions
    import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore

    options.addLocationStore(ZLinkEtcdLocationStore(ZLinkEtcdLocationOptions()
        .setEndpoints(listOf("http://127.0.0.1:2379"))
        .setNamespace("zlink")))
    ```

=== "Node/TypeScript"

    ```sh
    npm install @zlink-systems/framework-locations-etcd
    ```

    ```typescript
    import { ZLinkEtcdLocationStore } from '@zlink-systems/framework-locations-etcd';

    builder.addLocationStore(new ZLinkEtcdLocationStore({
      endpoints: ['http://127.0.0.1:2379'],
      namespace: 'zlink'
    }));
    ```

After registration, the Framework manages the Store's lifetime.

**In production, add the following.**

- **When applications connect from other computers,** configure the server's listen address and TLS
  certificates, and give the applications the `https://` address. An application trusts the CAs that the
  operating system trusts; for a CA of your own, give its certificate as PEM in the TLS options of your language. You can also give a user name and a password,
  or a client certificate.
- **Don't run the provided container image in production as it is.** Its default configuration is for development and accepts
  unencrypted connections. Replace `/etc/zlink-location/location.json` with a configuration file that sets the listen
  address, the TLS certificates, and the users. With TLS on, the health check of the image only checks that the
  server accepts connections.
- **When the service must survive the loss of one computer,** join three Location servers on different computers
  into one cluster, and register all three addresses in the applications. This isn't the same as listing the
  addresses of three servers that were started separately: each of those is a store of its own.
- **Keep the `--data` folder on a disk that survives a power loss.** If the folder is lost, there is no way to
  bring back everything up to the last record. When only one of three servers lost its folder, remove that server
  and add a new one. When a single server lost its folder, stop every application and then start with a new
  folder. The location records up to then are gone, and the applications start empty.

The meaning and conditions of each option are defined by the
[etcd Location Store](../../../common/spec/server/05-location-relocation/07-location-store-etcd.en.md#11-public-options).

## 3. Asking Where an Id Is

A Spot is asked of the spot manager and an Actor of the actor manager. Both take the id alone,
and neither names a node to ask.

=== "C#/.NET"

    ```csharp
    --8<-- "framework/languages/dotnet/tutorial/Client/Program.cs:location-find"
    ```

=== "C++"

    ```cpp
    --8<-- "framework/languages/cpp/tutorial/Client/main.cpp:location-find"
    ```

=== "Java"

    ```java
    --8<-- "framework/languages/java/tutorial/java/Client/src/main/java/systems/zlink/tutorial/client/ClientApplication.java:location-find"
    ```

=== "Kotlin"

    ```kotlin
    --8<-- "framework/languages/java/tutorial/kotlin/Client/src/main/kotlin/systems/zlink/tutorial/client/LocationEndpoints.kt:location-find"
    ```

=== "Node/TypeScript"

    ```typescript
    --8<-- "framework/languages/node/tutorial/Client/main.ts:location-find"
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
- A running version of this chapter's code — [the tutorial README in the examples repository](https://github.com/zlinksystems/zlink-<language>-examples/blob/main/tutorial/README.md)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>
