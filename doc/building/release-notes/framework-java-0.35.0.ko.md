[English](./framework-java-0.35.0.md) | [한국어](./framework-java-0.35.0.ko.md)

# ZLink Java·Kotlin Framework 0.35.0 릴리스 노트

Framework 0.35.0은 Java binding 1.27.0과 Core 1.27.0을 사용합니다.

## 동작 변경

- STREAM 인증에 node 전체가 공유하는 동시 입장 한도와 전역 한도가 있는 대기열 단계를 사용할 수 있습니다. connector는 서버가 알린 재시도 지연을 따르고 설정된 한도까지 대기열에서 기다립니다. (#4546, #5568; #4546, #5962)
- 로컬 session Actor의 one-way send는 mailbox가 메시지를 수락하면 완료됩니다. handler 실행 완료까지 기다리지 않습니다. (#5833, #5941)
- 준비된 Instance Spot의 one-way Message Follow는 언어 간에 `instanceSpotFollow` command를 사용합니다. (#5452, #6221)
- Creating authority를 본 Instance Spot send는 activation deadline 뒤에도 authority 변경을 기다립니다. request에는 기존 기한을 적용하며 runtime을 종료하면 대기를 끝냅니다. (#4546, #6279)
- Actor 생성은 호출자 기한에 끝나며, operation이 끝난 뒤에는 reservation을 handoff하지 않습니다. (#6065, #6268; #6065, #6336)
- relocation의 command 42 seal request를 한 번 제출합니다. seal 대기 기한까지 command 43을 받지 못하면 command 42를 다시 보내지 않고 relocation을 실패로 끝냅니다. (#5996, #6435)

## 결함 수정

- Actor 생성이 typed failure 원인을 유지합니다. owner를 일시적으로 사용할 수 없으면 Unavailable을 반환해 호출자가 재시도할 수 있습니다. (#5461, #5492)
- STREAM connector는 연결이 끊긴 transport가 소유한 request와 write만 실패시킵니다. 새 연결의 작업에는 영향을 주지 않습니다. (#5513, #5523)
- commit된 Actor Join은 source leave 통지 제출을 기다리지 않고 완료될 수 있으며, commit 뒤 target의 `OnJoinedActor` callback이 예외를 던져도 수락된 Join 결과를 바꾸지 않습니다. (#5479, #5531; #5040, #6381)
- 경쟁 중인 생성이 reservation을 반환하면 User Spot 배치가 해당 target을 다시 선택할 수 있습니다. (#5530, #5546)
- reservation conflict를 authority 한 번 재조회해 분류하므로 호출자는 오래된 target과 capacity 소진을 구분할 수 있습니다. (#5530, #5765)
- relocation commit 뒤 target dispatch가 열리기 전에 도착한 request를 stale로 거절하지 않고 target에서 처리하도록 보관합니다. (#5576, #5626)
- relocation이 꺼진 Actor에 대한 Join은 source가 거절하고, 실패한 Join 뒤 해당 Actor로 온 메시지는 Unavailable로 거절합니다. (#5593, #5608; #5788, #5866)
- relocation은 shell, Actor, aggregate batch 순서로 실행하고, 종료 때 조건에 맞는 relocation 작업을 보존합니다. (#5475, #5596; #5475, #5633; #5797, #5816)
- commit된 target으로 온 Instance Spot Follow 메시지를 relocation staging에서 받습니다. (#5846, #5938)
- 정지 기한까지 source authority를 확인하지 못한 원격 Deferred Join은 Unavailable로 끝납니다. (#5797, #6008)
- host 정지 기한에 미정인 relocation unit은 Unavailable로 끝내고 Join 기록을 정리하며 Store를 다시 호출하지 않습니다. (#5797, #5890)
- STREAM reader가 idle·무수신 만료를 판정해, 오래된 관찰값으로 살아 있는 연결을 만료시키지 않습니다. (#5637, #5657)
- disconnect tombstone에 이를 때까지 Session binding route를 유지합니다. (#4397, #5767)
- 같은 registration에 대한 Spot Context Close는 두 번째 close transition을 제출하지 않고 기존 close 결과에 합류합니다. (#5947, #6242)
- runtime execution context에서 `ZLinkFrameworkRuntime.close()`를 부르면 스스로를 기다리지 않고 즉시 `IllegalStateException`으로 끝납니다. (#5996, #6295)

## 알려진 한계

- 1 Mbps에서 reliable 메시지 64 KiB 네 개를 window 1로 전송하고 packet loss 5%를 적용한 측정에서 완료 시간은 이론상 receipt-only 전송 시간의 1.633~1.656배였습니다. (#3816)

## 설치

```kotlin
dependencies {
    implementation("systems.zlink:zlink-framework-core:0.35.0")
    implementation("systems.zlink:zlink-http-client:0.35.0")
}
```

릴리스 태그는 [`framework-java/v0.35.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-java%2Fv0.35.0)입니다.
