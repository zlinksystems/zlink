<!-- SPDX-License-Identifier: LicenseRef-Zlink -->
# Network sync server plugin

`Zlink.NetworkSync.Server`는 ZLink Framework의 User Spot 하나에서 매치 하나를 돌리는 서버 plugin입니다. `Simulation/`은 Framework를 참조하지 않는 매치 틱·입력 버퍼 코어이고, `Server/`는 그 코어를 공개 Framework API(Spot timer, SpotWide 실행, typed Actor packet handler, `BoundSession.Send`)에 연결합니다. wire 형식은 [`../protocol/`](../protocol/README.ko.md)이 정합니다.

## 사용

- Spot은 SpotWide 실행 방식으로 등록하고 재배치를 끈다. 호스트 설정에서 `options.Codecs.Use(new NetworkSyncWireCodec())`를 한 번 호출한다.
- `NetworkSyncSpot<TSpot, TActor, TInput, TAction, TObject>`를 상속하고 `OnActorJoinAsync`, `Step(in NetworkSyncStep)`, `CaptureObjects(writer)`를 구현한다. 스냅샷 기회마다 존재하는 모든 객체를 `writer.Put(id, value)`로 넣는다. 다음 기회에 빠진 ID는 삭제한다. 캡처한 값은 불변 값으로 취급한다.
- 수신자별 가시성과 배율을 정하려면 `INetworkSyncInterest<TObject>.Select`를 구현한다. `Options`로 틱 속도, 스냅샷 속도, 조각 예산, 입력 유지, 행동 정책 및 게임 값의 코덱을 지정한다. 코덱은 JSON, Protobuf, MessagePack을 지원한다.
- session 패킷은 `NetworkSyncSession.TryRelayAsync`로 전달한다. 이 메서드는 typed Actor dispatch 전에 원본 입력의 크기를 검사한다.
- 객체 선택기는 새로 보이는 객체와 누적 우선순위에 따라 수신자별 조각 예산을 쓴다. 초기 상태와 삭제는 신뢰 Send로 보낸다. 비신뢰 조각의 크기는 Core의 거부 결과에 따라 줄인다.
- 시뮬레이션, 캡처 또는 관심 영역 선택에서 예외가 발생하면 틱 처리를 멈추고 Spot을 닫는다.

### 행동 보기 시각 되감기

Spot에서 `INetworkSyncRewindable<TRewind>`를 구현합니다. plugin이 시뮬레이션 틱마다 `CaptureRewind()`를 부릅니다. `Step`에서 행동마다 `TryGetRewound`로 되감은 상태를 물어 있으면 보간한 상태로, 없으면 현재 상태로 판정합니다(`action.Validation`으로 `Rejected`와 `Current`를 구분).

```csharp
public Positions CaptureRewind() => CapturePositions();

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

서버 plugin은 plugin 어셈블리 버전을 사용하는 `zlink.network_sync` Meter를 소유합니다. `zlink.network_sync.actions.late_dropped` counter는 단위 `{action}`이며, target tick보다 늦게 도착해 `LateActionPolicy.Drop`으로 버린 일회성 행동 수를 셉니다. `zlink.network_sync.objects.too_large` counter는 Core가 단일 객체의 비신뢰 조각 크기를 거부해 신뢰 Send로 돌린 객체 수를 셉니다. 두 counter에는 tag가 없습니다. `MeterListener` 또는 OpenTelemetry `AddMeter("zlink.network_sync")`로 구독할 수 있습니다.

## 검증

`dotnet test Simulation.Tests`와 `dotnet test Server.Tests`(Server.Tests는 `ZLINK_REDIS_TEST_ENDPOINT`의 Redis가 필요합니다. 기본 `127.0.0.1:6379`). CI는 `.github/workflows/network-sync-server.yml`입니다.

`plugins/network-sync/server`에서 현재 checkout으로 만든 package를 사용해 빌드하고 시험합니다. 같은 버전의 package가 이미 캐시에 있으면 `NUGET_PACKAGES`를 새로운 디렉터리로 지정합니다:

```bash
source_dir=$(bash ../../../scripts/local-package/dotnet/build-framework-wsl.sh)
export RestoreAdditionalProjectSources="$source_dir"
dotnet build Server && dotnet test Server.Tests
```
