# Location

!!! info "이 장을 읽고 나면"

    id만 가지고 그 Spot·Actor가 지금 어느 node에 있는지 물어볼 수 있다.
    이 장의 코드는 [예제 저장소의 tutorial README](https://github.com/zlinksystems/zlink-<언어>-examples/blob/main/tutorial/README.ko.md)에서 가져왔으며, README의 「내려받기와 설치」·「빌드」·「실행」 절을 따르면 아래 결과를 재현할 수 있다.

[Spot](21-spot.ko.md)과 [Actor](22-actor.ko.md)는 id로만 호출했다. 그것이 지금 어느 node에
있는지는 Framework가 찾는다. 그 기록을 보관하는 곳이 **Location Store**다. 이 장은
application이 그 기록을 직접 읽는 방법을 다루며, Store가 무엇을 적어 두고 process들이 그것으로
어떻게 서로를 찾는지는
[Channel 동작 원리](30-channel-patterns.ko.md#61-location-store--누가-어디-있는지-적어-두는-곳)가
다룬다.

## 1. 조회와 호출의 차이 — 조회는 대상의 상태를 바꾸지 않는다

호출은 대상에게 동작을 실행하게 한다. 조회는 **대상의 상태를 바꾸지 않고 위치만 읽는다.** 운영 화면에
"이 방이 지금 어느 서버에 있는가"를 표시할 때, 또는 대상을 옮긴 뒤 기록이 실제로 바뀌었는지
확인할 때 사용한다.

<iframe class="zlink-diagram" src="/common/diagrams/25-location-find.html" title="find는 Store에 묻고 끝난다" style="width:100%;border:0"></iframe>
<p><a href="/common/diagrams/25-location-find.html" target="_blank">↗ 크게 보기</a></p>

돌아오는 값은 그 시점의 기록이다. 대상이 실제로 응답하는지까지 확인하지 않으므로, **살아
있는지를 알아야 하면 조회가 아니라 요청을 보낸다.**

## 2. 조회하는 node의 Store 등록 요건

조회는 Store를 읽는 일이므로, 조회하는 process가 그 Store를 **같은 namespace로** 등록하고 있어야 한다. Spot과 Actor를 실행하는
node와 호출만 하는 node가 같은 Store 하나를 등록한다. 등록 코드는 [Location 서버와 Store 등록](#store-setup)에 있다.

### 2.1 Location 서버와 Store 등록 {#store-setup}

Location Store로는 ZLink가 제공하는 **Location 서버** `zlink-location`을 권장한다. etcd를 안에 품은 서버이며, 서버를 켜고 앱에 그 주소를
등록하면 된다. 저장소의 초기화, 시각 갱신과 만료된 기록의 정리는 서버가 한다. 다른 저장소를 쓰려면 Location Store 인터페이스를 직접
구현해 등록한다.

**서버를 켠다.** 개발할 때와 소규모 서비스는 이 명령 하나면 된다.

```sh
zlink-location --data ./location-data
```

`127.0.0.1:2379`에서 받는다. 기록은 `--data` 폴더에 남아 서버를 다시 켜도 이어진다.

**앱에 등록한다.** 아래 코드는 server의 Framework 설정 callback 안에서 실행한다. `using`·`import`·`#include`는 파일 맨 위에 둔다.
서로를 찾아야 하는 process는 모두 같은 Location 서버와 같은 namespace를 쓴다. 아래 코드의 namespace `zlink`는 서버의 기본값과 같다.
서버의 namespace를 바꿨으면 앱에도 그 값을 준다.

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

    `framework-locations-etcd` extension을 설치한 `zlink_framework` package에서 가져온다.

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

    Framework core와 같은 version을 사용한다. Kotlin도 같은 Java package를 설치한다.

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

    Framework core와 같은 version을 사용한다. Kotlin도 같은 Java package를 설치한다.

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

등록 뒤 Store 수명은 Framework가 관리한다.

**운영 환경에서는 다음을 더한다.**

- **앱이 다른 컴퓨터에서 붙으면** 서버에 받는 주소와 TLS 인증서를 설정하고, 앱에는 `https://` 주소를 준다. 앱은 운영체제가 믿는 CA를
  쓰며, 직접 만든 CA면 그 인증서를 언어별 TLS option에 PEM으로 준다. 사용자 이름과 비밀번호, client 인증서도 줄 수 있다.
- **제공하는 container image를 그대로 운영에 쓰지 않는다.** Image의 기본 설정은 개발용이라 암호화하지 않은 연결을 받는다. 받는 주소, TLS
  인증서와 사용자를 적은 설정 파일로 `/etc/zlink-location/location.json`을 덮는다. TLS를 켜면 image의 상태 확인은 서버에 접속되는지까지만
  본다.
- **컴퓨터 한 대가 고장 나도 멈추면 안 되면** 서로 다른 컴퓨터에 띄운 Location 서버 3대를 cluster 하나로 묶고, 앱에 세 주소를 모두
  등록한다. 따로 켠 서버 3대의 주소를 함께 적는 것이 아니다. 따로 켠 서버는 저마다 다른 저장소다.
- **`--data` 폴더는 전원이 꺼져도 남는 디스크에 둔다.** 폴더를 잃으면 마지막 기록까지 되살릴 방법이 없다. 3대 가운데 한 대만 잃었으면
  그 서버를 빼고 새 서버로 넣는다. 한 대로 쓰던 서버의 폴더를 잃었으면 앱을 모두 끈 뒤 새 폴더로 켠다. 그때까지의 위치 기록은
  없어지고, 앱은 빈 상태에서 시작한다.

Option의 뜻과 조건은 [etcd Location Store](../../../common/spec/server/05-location-relocation/07-location-store-etcd.ko.md#11-공개-option)가 정한다.

## 3. id로 위치 조회

Spot은 spot manager에, Actor는 actor manager에 조회한다. 둘 다 id 하나만 받으며, 어느 node에
물을지는 정하지 않는다.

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

돌려주는 것은 id와 node 이름을 담은 참조 하나다. 찾지 못하면 빈 값을 돌려준다. 조회는 **지금
메시지를 받을 수 있는 대상만** 답하므로, 아직 만들어지는 중이거나 옮겨 가는 중인 대상도
빈 값으로 온다. 그래서 빈 값 하나를 "그런 id는 없다"로 단정하지 않는다.

## 4. 실행 결과

tutorial README의 「실행」 절을 따라 띄운 상태에서 Server와 Client를 실행한 상태에서 Client의 HTTP 표면에 아래 `curl` 요청을 보내면, 각 HTTP 응답은 `curl` stdout에 나오고 생성·조회 handler 기록은 Server process의 stdout 또는 `server.log`에 나온다.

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

방과 플레이어 둘 다 `game-server-1`에 있다고 답했다. 마지막 호출은 만든 적 없는 id를 조회했다. 빈 값은 404가 된다.

## 5. 조회 결과의 사용 범위 — node 이름은 호출 주소가 아니다

조회가 돌려준 node 이름은 **그 순간의 위치**이지 호출 주소가 아니다. 호출은 [Spot](21-spot.ko.md)과
[Actor](22-actor.ko.md)에서 한 그대로 id만 준다. Framework가 호출할 때마다 같은 기록을 다시 읽기
때문에, 조회한 뒤 대상이 다른 node로 옮겨 가도 호출은 옮겨 간 node로 전달된다. node 이름을 받아
[node를 직접 호출하기](20-channel-messaging.ko.md#36-node를-직접-호출하기)로 보내면 그 따라가기를
잃는다.

참조를 그대로 넘기는 자리는 따로 있다. 닫거나 지우는 호출은 **그 참조가 가리키는
[generation](22-actor.ko.md#33-참조의-generation)**만 대상으로 삼으며, 같은 id로 다시 만들어진
대상은 그대로 둔다.

## 6. 생성이 몰릴 때 {#creation-load}

여러 호출이 같은 Actor ID나 Spot ID를 동시에 생성하려 하면 Location Store에서 생성 권한을
얻은 target만 factory를 실행한다. 생성 권한을 얻지 못한 호출은 별도 factory를 실행하지 않는다.

로그인이 집중되어 서로 다른 Actor ID를 생성하면 새 ID마다 Location Store에 생성 권한을 예약하는 왕복이 발생하며,
승인된 생성 결과도 Store에 기록한다. 처리량과 지연은 Store 처리 성능과 target node의 배치 및 수용량에 따라
달라진다. 예상 로그인 부하에서 생성 완료까지 걸리는 시간을 측정하고 그 결과로 deadline을 정한다.

## 7. 관련 문서

- id로 호출하는 상태 객체 — [Spot](21-spot.ko.md) · [Actor](22-actor.ko.md)
- Store가 무엇을 적어 두는가 — [Channel 동작 원리](30-channel-patterns.ko.md#61-location-store--누가-어디-있는지-적어-두는-곳)
- 운영 조회 — [운영과 lifecycle](12-operations.ko.md#6-location-readiness와-운영-조회)
- 이 장 코드의 실행본 — [예제 저장소의 tutorial README](https://github.com/zlinksystems/zlink-<언어>-examples/blob/main/tutorial/README.ko.md)

<script>
(function(){function s(f){try{var d=f.contentDocument;var h=d.body?d.body.scrollHeight:0;if(h>40)f.style.height=h+"px";}catch(e){}}document.querySelectorAll("iframe.zlink-diagram").forEach(function(f){f.addEventListener("load",function(){setTimeout(function(){s(f);},250);});});[400,1000,2000].forEach(function(t){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},t);});window.addEventListener("resize",function(){setTimeout(function(){document.querySelectorAll("iframe.zlink-diagram").forEach(s);},150);});})();
</script>
