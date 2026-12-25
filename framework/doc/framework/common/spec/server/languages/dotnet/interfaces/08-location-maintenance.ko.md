# .NET Location 설정과 운영 공개 인터페이스

[.NET 언어별 interface 목차](README.ko.md) · [Location runtime](../../../05-location-relocation/01-location-runtime.ko.md) ·
[Provider SPI](08-authority-relocation.ko.md) · [Host monitoring](10-topology-monitoring.ko.md)

## 1. 범위

이 문서는 application이 사용하는 Location 설정, readiness와 운영 query만 정의한다. Store provider가
구현하는 기술적 primitive는 [provider SPI](08-authority-relocation.ko.md)가 소유한다.

Authority key·version, owner token, descriptor record, capacity fence, reservation, aggregate와 relocation
reference는 Framework 내부 정보이므로 이 application contract에 선언하지 않는다.

## 2. Location option

```csharp
public sealed class ZLinkLocationOptions
{
 public TimeSpan OwnerLeaseRenewInterval { get; set; }
 = TimeSpan.FromSeconds(5);
 public TimeSpan OwnerLeaseTtl { get; set; }
 = TimeSpan.FromSeconds(30);
 public TimeSpan? OwnerIsolationTimeout { get; set; }
 public TimeSpan PollingInterval { get; set; }
 = TimeSpan.FromSeconds(1);
 public TimeSpan StoreFailureGrace { get; set; }
 = TimeSpan.FromSeconds(30);
 public TimeSpan OwnerLeaseFencingMargin { get; set; }
 = TimeSpan.FromSeconds(5);
 public TimeSpan OwnerLeaseRenewTimeout { get; set; }
 = TimeSpan.FromSeconds(3);
 public TimeSpan RouteCacheMaxAge { get; set; }
 = TimeSpan.FromSeconds(15);
 public TimeSpan MessageFollowDuration { get; set; }
 = TimeSpan.FromSeconds(30);
 public TimeSpan SessionRelocationSealTimeout { get; set; }
 = TimeSpan.FromSeconds(3);
 public long RelocationPayloadChunkLimit { get; set; }
 = 256 * 1024;
 public long RelocationInFlightPayloadBudget { get; set; }
 = 16 * 1024 * 1024;
 public long RelocationNodeInFlightPayloadBudget { get; set; }
 = 0;
 public TimeSpan RelocationCutoverWaitTimeout { get; set; }
 = TimeSpan.FromSeconds(1);
}
```

`OwnerIsolationTimeout`은 Location Store에 닿지 못하고 다른 host와도 이어져 있지 않은 host가 새 작업을 닫을 때까지의 시간이다.
Startup에만 정하며, 지정하지 않으면 owner lease TTL에 30초를 더한 값이다. 허용 범위와 같은 namespace의 host들이 맞춰야 하는 조건은
[Location runtime §5](../../../05-location-relocation/01-location-runtime.ko.md#5-store-장애-중-실행권과-새-작업-수용)가 정한다.

Root의 `AddLocationStore(...)`와 `ConfigureLocations()` signature는
[Topology configuration](03-configuration-topology.ko.md#2-등록-인터페이스)가 소유한다. Store는
정확히 하나 등록한다. 두 번 등록하면 socket bind 전에 `ZLinkConfigurationException`으로
startup을 실패한다.

Lease와 polling option은 0보다 커야 한다. 모든 Location host는 다음 관계를 만족해야 한다.

```text
max(OwnerLeaseRenewInterval, OwnerLeaseRenewTimeout) + OwnerLeaseRenewTimeout
 < OwnerLeaseTtl - OwnerLeaseFencingMargin
```

`RouteCacheMaxAge`와 `MessageFollowDuration`은 0 이상이다. 둘 다 양수이면 cache age가 Message Follow
duration보다 최소 5초 작아야 한다. 0은 해당 기능을 끈다.

`SessionRelocationSealTimeout`은 startup-only 양수 duration이고 기본값은 3초다. 0, 음수, 무한대와
`TimeSpan`을 유한 millisecond로 표현할 수 없는 값은 socket bind 전에 configuration error다.

`RelocationPayloadChunkLimit`은 relocation payload를 나눈 encoded chunk 하나의 최대 크기(byte)이고
기본값은 256 KiB다. Transport가 협상한 frame 한도를 넘게 설정하면 socket bind 전에 startup
configuration error다. `RelocationInFlightPayloadBudget`은 peer 연결 하나에 대해 동시에 전송 중인
relocation chunk byte 합계의 상한이고 기본값은 16 MiB이며 `0`은 예산을 적용하지 않는다.
`RelocationNodeInFlightPayloadBudget`은 같은 계상 규칙을 node 전체 합계에 적용하며 기본값 `0`은
미적용이다. `RelocationCutoverWaitTimeout`은 cutover 대기 Warning 임계값이고 기본값은 1초다.
Source 사본 유지와 authority CAS는 [공통 relocation §4.4](../../../05-location-relocation/04-relocation-flow.ko.md#44-ordered-relay와-one-way-cutover)를 따른다. 네 값 모두 startup-only이며 음수는 socket
bind 전에 configuration error다.

## 3. Readiness와 운영 query

```csharp
public sealed record ZLinkLocationRuntimeStatus(
 bool StoreHealthy,
 bool OwnerLeaseHealthy,
 DateTimeOffset? LastRefreshAt,
 DateTimeOffset? OwnerLeaseRenewedAt);

public enum ZLinkLocationTopologyState
{
 Discovered = 1,
 Connecting = 2,
 Ready = 3,
 Lost = 4,
 Error = 5,
 Stopped = 6
}

public sealed record ZLinkLocationTopologyFilter(
 string? MeshName = null,
 RoutingId? NodeRid = null,
 ZLinkLocationTopologyState? State = null);

public sealed record ZLinkLocationTopologyEntry(
 string MeshName,
 RoutingId NodeRid,
 string Endpoint,
 bool Draining,
 ZLinkLocationTopologyState State,
 DateTimeOffset UpdatedAt);

public sealed record ZLinkLocationServiceSummaryFilter(
 string? MeshName = null);

public sealed record ZLinkLocationServiceSummary(
 string MeshName,
 uint TotalCount,
 uint ReadyCount,
 uint ErrorCount,
 uint StoppedCount,
 DateTimeOffset LastUpdatedAt);

public enum ZLinkLocationObjectKind
{
 Actor = 0,
 UserSpot = 1,
 InstanceSpot = 2
}

public enum ZLinkLocationObjectState
{
 Creating = 0,
 Ready = 1,
 Unavailable = 2
}

public sealed record ZLinkLocationObjectEntry(
 string GlobalId,
 ulong ObjectGeneration,
 string MeshName,
 RoutingId NodeRid,
 ZLinkLocationObjectState State,
 string StableType);

public sealed record ZLinkLocationObjectFilter(
 ZLinkLocationObjectKind ObjectKind,
 string? StableType = null,
 string? MeshName = null);

public readonly record struct ZLinkPageRequest(
 int PageSize = 100,
 string? ContinuationToken = null);

public sealed record ZLinkLocationPage<T>(
 IReadOnlyList<T> Items,
 string? ContinuationToken);

public interface IZLinkLocationReadiness
{
 ValueTask<bool> IsPeerReadyAsync(
 string meshName,
 ZLinkLocationRole role,
 RoutingId? nodeRid = null,
 CancellationToken cancellationToken = default);
}

public interface IZLinkLocationRuntimeQuery
{
 ValueTask<ZLinkLocationRuntimeStatus> GetStatusAsync(
 CancellationToken cancellationToken = default);

 ValueTask<ZLinkLocationPage<ZLinkLocationTopologyEntry>> ListTopologyAsync(
 ZLinkLocationTopologyFilter filter,
 ZLinkPageRequest page = default,
 CancellationToken cancellationToken = default);

 ValueTask<ZLinkLocationPage<ZLinkLocationServiceSummary>>
 ListServiceSummariesAsync(
 ZLinkLocationServiceSummaryFilter filter,
 ZLinkPageRequest page = default,
 CancellationToken cancellationToken = default);

 ValueTask<ZLinkLocationObjectEntry?> FindActorLocationAsync(
 string actorId,
 CancellationToken cancellationToken = default);

 ValueTask<ZLinkLocationObjectEntry?> FindSpotLocationAsync(
 string spotId,
 CancellationToken cancellationToken = default);

 ValueTask<ZLinkLocationPage<ZLinkLocationObjectEntry>>
 ListObjectLocationsAsync(
 ZLinkLocationObjectFilter filter,
 ZLinkPageRequest page = default,
 CancellationToken cancellationToken = default);
}

public enum ZLinkLocationRole : ushort
{
 Invalid = 0,
 Spot = 2,
 Router = 3,
 Dealer = 4,
 Pub = 5,
 Sub = 6
}
```

운영 query의 필드와 공개 범위는 [Location runtime §7.4](../../../05-location-relocation/01-location-runtime.ko.md)가 정한다.

Page, token, state와 실패 규칙은 [Location runtime §7.4](../../../05-location-relocation/01-location-runtime.ko.md)가 정한다. .NET은 Store 실패를 `ZLinkFrameworkErrorKind.Unavailable`로 표현한다.

Actor ID와 Spot ID의 직접 lookup은 각각 현재 object location 하나를 조회한다. Missing이면 `null`,
Creating이면 `Creating`, Ready이면 `Ready`, commit 뒤 current owner를 사용할 수 없으면 `Unavailable`
entry를 반환한다. Spot 직접 lookup은 User Spot과 Instance Spot을 같은 Spot ID 조회 계약으로 다룬다.
List query의 `ObjectKind`는 필수이며 `StableType`과 `MeshName`은 선택 filter다. Encoded page는 최대
4 MiB다. Store 조회 실패는 `ZLinkFrameworkErrorKind.Unavailable`이며 page 일부를 반환하지 않는다.

## 4. Host maintenance

`IZLinkFrameworkRuntime.RelocateAsync(...)`와 `ShutdownAsync(...)`는 host maintenance 표면이다. Target 선택, deadline과 결과는 [Host relocation과 shutdown](../../../05-location-relocation/05-host-relocation-flow.ko.md)이 정한다.
