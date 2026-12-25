---
title: "Network Listener Identity"
---

# Network Listener Identity

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 03. ClientServer Channel](03-client-server-channel.en.md) · [Next: 05. Transport Liveness](05-transport-liveness.en.md)

> Defines the contract for when a network listener has two different addresses
> for different purposes, and the policy for issuing transport RID and Spot ID
> system-wide.

## 1. Listener Address Overview

A [network listener](../00-foundation/02-glossary.en.md#network-listener) (a transport
component in the current process that binds a network endpoint and accepts
remote connections) may need two addresses for different purposes.

| Address | Who uses it | Purpose |
|---|---|---|
| Bind address | The current process's listener | Determines which local network interface and port to accept connections on. |
| Advertised address | A remote process | Provides the host and confirmed port a remote process actually connects to for this listener. |

[RouteMesh](../00-foundation/02-glossary.en.md#routemesh) (the scope in which multiple
MeshNodes participate to exchange node-to-node and Channel messages),
[ClientServer Channel](../00-foundation/02-glossary.en.md#clientserver-channel) (the
unidirectional service boundary where the Client starts a send/request and the
Server runs the handler and replies), classic fanout publisher, and STREAM
server all use the same process-default network values. If a specific
listener needs a different value, specify a listener override.

The HTTP listener uses the server hosting package's URL contract and
isn't subject to the automatic [Location Store](../00-foundation/02-glossary.en.md#location-store)
(a store that keeps each Spot's current owner and state where multiple nodes
can check it together) recording described in this document.

The C# code below is reference material showing how the common contract
appears in the .NET public API. It doesn't require the same signature in
other languages. The precise .NET signature is defined by the
[.NET Topology Public Interface](../languages/dotnet/interfaces/03-configuration-topology.en.md).

```csharp
public interface IZLinkFrameworkOptions
{
    // configures the network identity every listener uses by default.
    IZLinkNetworkOptions ConfigureNetwork();

    IZLinkMeshNodeBuilder AddRouteMesh(string meshName);
    IZLinkClientServerChannelRoleBuilder AddClientServerChannel(
        string channelName);
    IZLinkFanoutChannelBuilder AddFanoutChannel(string channelName);
    IZLinkStreamNodeBuilder AddStreamNode(string streamNodeName);
}

public interface IZLinkNetworkOptions
{
    string BindHost { get; set; }
    string? AdvertiseHost { get; set; }
}

public interface IZLinkMeshNodeBuilder
{
    IZLinkMeshNodeBuilder Listen(int port = 0);

    // overrides the process default only for this MeshNode listener.
    IZLinkMeshNodeBuilder SetBindHost(string bindHost);
    IZLinkMeshNodeBuilder SetAdvertiseHost(string advertiseHost);
    IZLinkMeshNodeBuilder SetRoutingIdPrefix(string prefix);
}

public interface IZLinkClientServerChannelServerBuilder
{
    IZLinkClientServerChannelServerBuilder Listen(int port = 0);
    IZLinkClientServerChannelServerBuilder SetBindHost(string bindHost);
    IZLinkClientServerChannelServerBuilder SetAdvertiseHost(
        string advertiseHost);
}

public interface IZLinkFanoutChannelBuilder
{
    IZLinkFanoutChannelBuilder EnablePublisher(int port = 0);
    IZLinkFanoutChannelBuilder SetBindHost(string bindHost);
    IZLinkFanoutChannelBuilder SetAdvertiseHost(string advertiseHost);
}

public interface IZLinkStreamNodeBuilder
{
    IZLinkStreamNodeBuilder Bind(int port = 0);
    IZLinkStreamNodeBuilder SetBindHost(string bindHost);
    IZLinkStreamNodeBuilder SetAdvertiseHost(string advertiseHost);
    IZLinkSocketConfig ConfigureSocket();
}
```

If the local address a listener opens on differs from the address a
remote process connects to, specify
[`BindHost`](../00-foundation/02-glossary.en.md#bindhost) (the address that says which
local network interface on the current host the listener accepts connections
on) and
[`AdvertiseHost`](../00-foundation/02-glossary.en.md#advertisehost) (the host/address a
remote process actually uses to connect to this listener)
separately. This distinction isn't limited to containers. The same
setting is used in any environment where the local bind address can't be
given directly as the remote connection address — for example, a host
using multiple network interfaces.

```csharp
var network = options.ConfigureNetwork();
network.BindHost = "0.0.0.0"; // the local interface the current process opens the listener on.
network.AdvertiseHost = "node-a.example.net";
                               // the address another process can actually connect to.

options
    .AddRouteMesh("game-mesh")
    .Listen(); // binds to port 0 and publishes the actual port to the MeshNode descriptor.
```

## 2. Process Defaults and Listener Override

The Framework root has process-default `BindHost` and `AdvertiseHost`.

| Value | Plain description |
|---|---|
| `BindHost` | Determines which network interface on the current host the listener accepts connections on. |
| `AdvertiseHost` | The host or address other processes use to connect to this listener. |

If `SetBindHost(...)` or `SetAdvertiseHost(...)` is specified on a
listener, it only applies to that listener. An unspecified value uses the
process default.

An override on one [RouteMesh](../00-foundation/02-glossary.en.md#routemesh) listener
doesn't change the endpoint of a different ClientServer, fanout, or
STREAM listener.

### 2.1 Defaults

The process-default BindHost is `127.0.0.1`.

If AdvertiseHost is omitted, a non-wildcard
[BindHost](../00-foundation/02-glossary.en.md#bindhost) is used as the remote connection
address. If BindHost is a wildcard, the loopback address of the same address family is
used — `127.0.0.1` for `0.0.0.0`, `::1` for `::`. The effective BindHost is the listener
override, then the process default; the effective AdvertiseHost is the listener override,
then the process AdvertiseHost, then this default computed from the effective BindHost. An
IPv6 advertised host is bracketed in the endpoint (for example `tcp://[::1]:7400`). This
default is meant for a local environment running on one host. When
deploying to containers or multiple hosts, an
[AdvertiseHost](../00-foundation/02-glossary.en.md#advertisehost) a remote process can
actually connect to must be specified.

### 2.2 Wildcard Address

`0.0.0.0` and `::` are
[wildcard addresses](../00-foundation/02-glossary.en.md#wildcard-address) for accepting
connections on multiple local network interfaces.

| Where used | Wildcard allowed |
|---|---|
| Local BindHost | Allowed. |
| AdvertiseHost | Not allowed, because a remote process can't know which address to connect to. |

The wildcards are the unspecified addresses `0.0.0.0` and `::`, including equivalent spellings
of the same address such as `0:0:0:0:0:0:0:0`; any other value is an ordinary host. When AdvertiseHost is omitted on a wildcard BindHost, the loopback default of
§2.1 is advertised, so no wildcard host remains in an advertised endpoint or a discovery
record.

## 3. How the Port Is Finalized

A listener can use a fixed port or let the framework choose an available
port. If bound to port `0`, the operating system chooses an available port
and the framework reads the actual bound port.

The following diagram shows how the port finalized by the bind at the
physical layer becomes the advertised endpoint the remote peer actually sees.

```mermaid
flowchart LR
    A["BindHost and configured port<br/>(the value the local socket binds to)"] -->|bind the listener| B["confirm the actual bound port"]
    B -->|combine with AdvertiseHost| C["advertised endpoint remote will use<br/>(the value the remote peer sees)"]
    C -->|record per listener kind| D["descriptor or manual configuration"]
```

The endpoint is built as follows.

```text
Bind endpoint       = BindHost + configured or allocated port
Advertised endpoint = AdvertiseHost + actual bound port
```

If port is omitted, an
[automatic discovery](../00-foundation/02-glossary.en.md#automatic-discovery) (finding a
remote endpoint and identity by querying a descriptor published to the
Location Store) listener uses port `0`. The
framework confirms the actual port and records it in the descriptor, so
a remote process can connect.

In manual mode, if there's no separate discovery source to provide the
endpoint, both the server listen endpoint and the client remote endpoint
must be specified explicitly.

- **Wildcard host and port `0` can only be used for local bind input.**
  If they remain in a location that remote processes read, such as a
  [Location Store](../00-foundation/02-glossary.en.md#location-store) record or manual
  peer configuration, it's a startup configuration error, because remote
  must only read a confirmed value it can actually connect to.

### 3.1 Listener State the Publisher Checks

A publisher application can confirm the endpoint the current listener
provides to remote processes through the listener state query provided by the
publisher capability. The returned port isn't
the port entered in configuration — it's the bound port the operating
system actually chose.

The endpoint in the query result is the advertised endpoint combining
`AdvertiseHost` and the actual bound port. If `AdvertiseHost` wasn't
specified, the advertised host determined by §2.1 is combined with the actual bound port. This result is a value
for confirming the current process's publisher listener, and doesn't
expose the internal generation or discovery state of a remote publisher
descriptor.

If the listener restarts, the endpoint in the query result may change.

- **The application doesn't copy this value into subscriber
  configuration.** It only uses the value to observe
  whether an automatic subscriber is following the current descriptor.

The common query identifies a local listener by its listener kind and
configured name. Its result contains the kind, name, advertised endpoint,
and observation time. The result is determined by that listener's bound
record alone. The record is created when the listener completes binding and
is retained while that listener remains bound. The query reads the record once: it succeeds if the record exists
and returns a configuration error otherwise. This covers an unknown listener
and a listener that hasn't completed binding. The precise method and value types are fixed by each language
interface, but every implementation exposes the same four listener kinds:
`ROUTE_MESH`, `CLIENT_SERVER`, `FANOUT`, and `STREAM`.

## 4. Record Per Listener Kind

The confirmed
[advertised endpoint](../00-foundation/02-glossary.en.md#advertised-endpoint) is only
recorded in the [descriptor](../00-foundation/02-glossary.en.md#descriptor) or
configuration that matches the listener kind, such as a RouteMesh
[MeshNode](../00-foundation/02-glossary.en.md#meshnode) (a runtime node that participates in
a RouteMesh to send or receive messages between nodes).

| Listener | Where it is provided to remote processes | Where it must not be recorded |
|---|---|---|
| RouteMesh MeshNode | Records the endpoint in the [MeshNode descriptor](../00-foundation/02-glossary.en.md#meshnode-descriptor) identified by [MeshName](../00-foundation/02-glossary.en.md#meshname) (the name that identifies one RouteMesh physical connection group) and RID. | Not recorded in the ClientServer Server descriptor. |
| ClientServer Server | Records the endpoint in the [ClientServer Server descriptor](../00-foundation/02-glossary.en.md#clientserver-server-descriptor) identified by ChannelName and Server identity. | Not recorded in the MeshNode descriptor or a [Spot](../00-foundation/02-glossary.en.md#spot) (a logical instance with an address and state)/Actor location row. |
| [Classic fanout](../00-foundation/02-glossary.en.md#classic-fanout) publisher | Records the endpoint in the [fanout publisher descriptor](../00-foundation/02-glossary.en.md#fanout-publisher-descriptor) identified by [ChannelName](../00-foundation/02-glossary.en.md#channelname) and Publisher RID. | Not recorded in the MeshNode or ClientServer Server descriptor. |
| STREAM server | Uses the explicitly specified STREAM endpoint configuration, or the discovery contract the STREAM feature defines separately. | Not recorded in the MeshNode or ClientServer Server descriptor. |

A classic fanout publisher participating in
[automatic discovery](../00-foundation/02-glossary.en.md#automatic-discovery) publishes a
fanout publisher descriptor to the Location Store. A subscriber only
looks up the fanout publisher descriptor of the same ChannelName.

A publisher not using the Location Store doesn't publish a fanout
publisher descriptor. It provides the fixed endpoint a manual subscriber
uses via application configuration.

A STREAM endpoint isn't automatically published to the Location Store.

## 5. Listener Restart and Lifecycle

If a listener restarts after its AdvertiseHost or actual bound port has changed,
the new endpoint and new lifecycle generation are recorded together in
the same
[descriptor revision](../00-foundation/02-glossary.en.md#descriptor-revision).

- **Changing only the endpoint doesn't keep the previous
  [lifecycle generation](../00-foundation/02-glossary.en.md#lifecycle-generation).** On RouteMesh, a
  remote runtime confirms that the identity and generation read from the
  descriptor match the actual transport connection's values before treating
  the connection as ready.

Even if RouteMesh, ClientServer, and classic fanout listeners are in the
same process, each listener has its own descriptor and lifecycle
generation.

One listener's endpoint change isn't interpreted as a generation change
for a different topology.

## 6. System-Wide Transport RID and Spot ID Policy

This section covers a system-wide identity issuance policy — including
MeshNode RID, the Framework [diagnostic prefix](../00-foundation/02-glossary.en.md#routing-id-prefix), and Entry
[Spot ID](../00-foundation/02-glossary.en.md#spot-id) (the global logical address that
identifies a Spot)
issuance — not an individual listener's configuration.

Core has no separate public type called `NID`. A
[Routing ID](../00-foundation/02-glossary.en.md#routing-id) is a 1..255-byte binary-safe
opaque value, and `Node RID` is a role name for a Routing ID used to
identify a MeshNode. The application and provider don't use the RID's
string format as input for computing routing, placement, or owner
relationships.

If the caller doesn't set an RID, the Core raw socket issues a 16-byte
binary RID with the RFC 4122 UUID v4 bit layout. The framework also uses
UUID v4 as the random identity for automatic RID. A Framework topology
that needs a diagnostic prefix represents the UUID as a 36-character
lowercase canonical string and uses the UTF-8 value with the prefix
attached as the RID. A transport identity, such as a MeshNode RID, is
explicitly set as the complete UTF-8 RID on the Core socket. A logical
identity, such as an Entry Spot ID, isn't set on the Core socket — it's
recorded in the descriptor and Location Store authority.

| Category | Issuance and representation |
|---|---|
| Core raw socket automatic RID | 16-byte binary UUID v4 |
| Framework-issued RID with a diagnostic prefix | `<prefix>-<lowercase-canonical-uuid-v4>` |
| Entry Spot ID | `<prefix>-entry-<lowercase-canonical-uuid-v4>` |
| Fixed transport RID the caller specifies | A 1..255-byte binary-safe opaque value Core's `RoutingId` allows |
| User/Instance Spot ID the caller specifies | A string compared verbatim, case-sensitive, with a UTF-8-encoded size of 1..255 bytes |
| STREAM connection RID | A connection-local 4-byte RID the Core STREAM contract issues |

When a different Framework topology provides both automatic RID and a
diagnostic prefix, it uses the same UUID v4 representation and conflict
handling rule. Each topology's namespace, descriptor key, and default
prefix are determined by that topology's document. UUID format isn't
enforced on caller-provided RID and STREAM connection RID.

### 6.1 Diagnostic Prefix and UUID Representation

The RID of a MeshNode participating in automatic discovery is transport
identity that the Framework generates anew for each lifecycle. The caller can only
specify a readable prefix for diagnostics.

| Item | Limit |
|---|---|
| Prefix characters | Only ASCII `A-Z`, `a-z`, `0-9`, `.`, `_`, `-` are allowed. |
| Prefix length | `1..64` characters. |
| UUID | RFC 4122 UUID v4 represented as a 36-character lowercase canonical string in `8-4-4-4-12` digit groups. |
| Full RID | Uses the format `prefix-<uuid-v4>` and is at most 255 UTF-8 bytes. |

Prefix and UUID are diagnostic information. They aren't interpreted as
application identity, object placement, shard, or a stable host name
persisting across a restart.

### 6.2 RID Collision and Lifecycle

When publishing a MeshNode descriptor, the Location Store checks whether
the same `(MeshName, RID)` is already in use.

- **A UUID conflict isn't treated as a normal operating situation.** If
  [an active conflict is confirmed](../00-foundation/02-glossary.en.md#routing-id-conflict), the Framework doesn't change the
  existing descriptor, doesn't attempt a new UUID claim, and ends
  immediately with a startup configuration error, because if a stale
  claim were silently replaced, an already-connected peer couldn't know
  which descriptor is valid. If a host that is already running confirms the conflict while it rejoins
  the Location Store, it switches to `Error` and stops publishing instead of ending with a startup
  error ([Location runtime
  §5.1](../05-location-relocation/01-location-runtime.en.md#51-decide-the-execution-right-and-rejoin)).

A replacement MeshNode with an automatic RID uses a new lifecycle and a new UUID RID even if
the endpoint is the same. UUID doesn't replace
[lifecycle generation](../00-foundation/02-glossary.en.md#lifecycle-generation).
Generation continues to be used as the fence blocking a stale descriptor,
connection, and owner transition.

[MeshNode §3.3](../03-spot-actor/03-mesh-node.en.md#33-fixed-rid) defines where a fixed RID can
be used and how its restart conflicts are handled.

### 6.3 Entry Spot ID

When an Object Server MeshNode starts, the framework separately issues an
Entry Spot ID using the same diagnostic prefix.

```text
MeshNode RID:    <prefix>-<node-uuid-v4>
Entry Spot ID:  <prefix>-entry-<entry-uuid-v4>
```

The MeshNode and Entry Spot each generate a separate UUID v4. The difference
between the two UUIDs isn't used to determine the relationship between the
node and the Entry Spot. The full Entry Spot ID
must be at most 255 UTF-8 bytes, and if the prefix is omitted, the same
default diagnostic prefix used for the MeshNode's automatic RID is also used.
The same Entry Spot ID is kept for the same MeshNode lifecycle,
and a new UUID-based Spot ID is issued on a replacement lifecycle.

- **Entry Spot ID uniqueness isn't recorded separately in the Location Store.** Only the
  Framework issues it, each lifecycle uses a new UUID v4, and a caller-provided User/Instance
  Spot ID in the reserved format below is rejected before Store access, so it can't collide
  with another Spot. Store authority records and MeshNode descriptor writes don't judge Entry
  Spot ID conflicts, and this is the same with every provider (#4046).
  The MeshNode descriptor publishes the mapping between the lifecycle
  generation and that Entry Spot ID. Actor placement, Entry Spot
  join, and relocation use this mapping and don't parse the Spot ID
  string.

`<prefix>-entry-<lowercase-canonical-uuid-v4>` is reserved for the Entry
Spot identity the Framework issues.

- **If a caller specifies this format as a User/Instance Spot ID, the ID is
  rejected with `InvalidOperation` before the Location Store or factory
  runs.** The prefix and `entry` marker are diagnostic information, not a
  stable host identity, shard, or application domain identifier.

ClientServer and classic fanout identity namespaces and descriptor keys follow
their respective topology contracts.

## 7. Kubernetes Deployment

In Kubernetes, the following values can be used as AdvertiseHost.

- Pod IP
- Per-pod DNS name

- **A listener that needs to distinguish individual RID,
  [Server identity](../00-foundation/02-glossary.en.md#server-identity), weight, message
  admission, and drain doesn't use one generic Service virtual address to
  represent multiple pods.** A remote runtime must be able to discover
  and connect to each pod endpoint separately.

## 8. Verification Requirements

Confirm the following using only the network configuration API, the
listener state query, the endpoint recorded in the
MeshNode/ClientServer/fanout descriptor, and the RID/Spot ID issuance
result.

**Bind and Advertise**

- RouteMesh, ClientServer, classic fanout, and STREAM listeners apply
  process defaults and listener override priority the same way.
- After a port-0 bind, the advertised endpoint's port matches the actual
  bound port.
- Wildcard host and port 0 don't remain in a remote endpoint or Location
  Store record.

**Descriptor Recording and Restart**

- RouteMesh, ClientServer, and fanout endpoints are recorded in different
  descriptor kinds.
- The listener endpoint isn't duplicated into a
  [Spot](../00-foundation/02-glossary.en.md#spot)/Actor location row.
- On a restart where the advertised endpoint changed, only the new
  generation becomes [ready](../00-foundation/02-glossary.en.md#ready).

**RID and Spot ID Issuance**

- The Core raw socket's automatic RID uses a 16-byte binary UUID v4.
- The Framework automatic MeshNode RID uses the prefix and lowercase
  canonical UUID v4 format.
- If an active RID conflict occurs, the existing descriptor is kept and
  it ends with a startup configuration error without a second claim. If a running host confirms it
  while rejoining, the host switches to `Error`.
- A replacement MeshNode using an automatic RID uses a new RID.
- The Entry Spot ID uses the same diagnostic prefix and a separately
  generated UUID v4.
- A replacement MeshNode lifecycle issues a new Entry Spot ID and the
  descriptor publishes that mapping.
- A caller-provided Spot ID in the reserved format is rejected before Store
  access, and no provider leads to an Entry
  Spot ID conflict being judged on a MeshNode descriptor write.

**Kubernetes Deployment**

- Multiple pods using the same container port are directly reachable at
  different AdvertiseHosts.

---

[Channel·Transport topic table of contents](README.en.md) · [Spec table of contents](../README.en.md) · [Previous: 03. ClientServer Channel](03-client-server-channel.en.md) · [Next: 05. Transport Liveness](05-transport-liveness.en.md)
