<!-- SPDX-License-Identifier: LicenseRef-Zlink -->
# Network sync server plugin

`Zlink.NetworkSync.Server`는 ZLink Framework의 User Spot 하나에서 매치 하나를 돌리는 서버 plugin입니다. `Simulation/`은 Framework를 참조하지 않는 매치 틱·입력 버퍼 코어이고, `Server/`는 그 코어를 공개 Framework API(Spot timer, SpotWide 실행, typed Actor packet handler, `BoundSession.Send`)에 연결합니다. wire 형식은 [`../protocol/`](../protocol/README.ko.md)이 정합니다.

## 사용

- 매치 Spot은 `NetworkSyncSpot<TSpot, TActor, TInput, TAction, TState>`를 상속하고 `OnActorJoinAsync`, `Step(in NetworkSyncStep)`, `Capture()`를 재정의합니다(`Capture()` 대신 `INetworkSyncInterest<TState>`를 구현해도 됩니다). `Options`를 재정의해 `NetworkSyncOptions`(틱·스냅샷 속도, `InputHold`, 늦은 행동·되감기 실패 정책, 코덱)를 정합니다. Framework 생명주기 이름(`Configure`, `OnInitializeAsync`, `OnJoinedActorAsync`, `OnLeaveActorAsync`, `OnDisconnectActorAsync`, `OnClosingAsync`)은 protected virtual이며 기반 클래스의 처리 뒤에 불립니다. SpotWide 실행 방식과 재배치 끄기로 등록합니다.
- 옛 이름(`ConfigureMatch`, `OnMatchInitializeAsync`, `AdmitPlayerAsync`, `OnPlayerJoinedAsync`, `OnPlayerLeftAsync`, `OnPlayerDisconnectedAsync`, `OnMatchClosingAsync`, `GetMissingInput`, `NetworkSyncMatchBuilder` 메서드, `UsedFallbackInput`)은 한 릴리스 동안 `[Obsolete]`이며, 새 이름의 기본 구현이 옛 이름을 부릅니다.
- `Options.Codec`은 `application/json`만 지원합니다. 다른 Framework 코덱은 구성 단계에서 `NotSupportedException`입니다.
- **Session dispatch는 반드시 `NetworkSyncSession.TryRelayAsync`를 거쳐야 합니다.** 입력 바이트 한도는 typed Spot handler가 원본 바이트를 받지 못하므로 Session 입구에서 원본 payload 길이로만 검사합니다. 이 호출 없이 Actor로 넘긴 입력은 크기 검사를 건너뜁니다.
- 수신자마다 진행 중인 send admission 하나와 아직 보내지 않은 최신 스냅샷 하나만 보관합니다. 틱은 admission을 기다리지 않으므로 느린 client가 Spot을 막지 않습니다.
- 시뮬레이션(`Step`·`Capture`)이 예외를 던지면 timer를 멈추고 Spot을 닫습니다.
- Spot이 `INetworkSyncDeltaEncoder<TState, TDelta>`를 구현하면 client가 `last_snapshot_tick`으로 확인한 스냅샷을 기준으로 델타를 보냅니다. 첫 스냅샷, 기준이 없거나 모르는 경우, 새 epoch, 전체 상태보다 작지 않은 델타는 전체 상태로 보냅니다.

### 행동 보기 시각 되감기

Spot에서 `INetworkSyncRewindable<TRewind>`를 구현합니다. plugin이 시뮬레이션 틱마다 `CaptureRewind()`를 부릅니다. `Step`에서 행동마다 `TryGetRewound`로 되감은 상태를 물어 있으면 보간한 상태로, 없으면 현재 상태로 판정합니다(`action.Validation`으로 `Rejected`와 `Current`를 구분).

```csharp
public int CaptureRewind() => CapturePositions();

public override void Step(in NetworkSyncStep<Input, Action> step)
{
    foreach (var player in step.Players)
        foreach (var action in player.Actions)
        {
            if (action.TryGetRewound<Positions>(out var f))
                Hit(Lerp(f.From, f.To, f.Fraction));
            else
                Hit(current);
        }
}
```

어떤 상태를 기록하고 어떻게 보간할지는 게임이 정합니다. 틱 기록의 크기 제한과 검증된 인접 기록 반환은 plugin이 맡습니다.

## Metrics

서버 plugin은 plugin 어셈블리 버전을 사용하는 `zlink.network_sync` Meter를 소유합니다. `zlink.network_sync.actions.late_dropped` counter는 단위 `{action}`이며, target tick보다 늦게 도착해 `LateActionPolicy.Drop`으로 버린 일회성 행동 수를 셉니다. tag는 없습니다. `MeterListener` 또는 OpenTelemetry `AddMeter("zlink.network_sync")`로 구독할 수 있습니다.

## 검증

`dotnet test Simulation.Tests`와 `dotnet test Server.Tests`(Server.Tests는 `ZLINK_REDIS_TEST_ENDPOINT`의 Redis가 필요합니다. 기본 `127.0.0.1:6379`). CI는 `.github/workflows/network-sync-server.yml`입니다.

`plugins/network-sync/server`에서 현재 checkout으로 만든 package를 사용해 빌드하고 시험합니다. 같은 버전의 package가 이미 캐시에 있으면 `NUGET_PACKAGES`를 새로운 디렉터리로 지정합니다:

```bash
source_dir=$(bash ../../../scripts/local-package/dotnet/build-framework-wsl.sh)
export RestoreAdditionalProjectSources="$source_dir"
dotnet build Server && dotnet test Server.Tests
```
