# MyGame (Kotlin Starter)

ZLink Framework 최소 시작 템플릿입니다. 인자 없이 실행하면 메모리 위치 저장소로 Docker 없이 한 대로 켜집니다. 여러 대로 나눌 때는 같은 실행 파일에 구성 이름(`session`, `room`, `api`)만 넘기고 etcd 위치 저장소를 사용합니다.

## 준비

JDK 25를 설치합니다. Bash 또는 Windows용 PowerShell 7에서 스크립트를 실행합니다. Docker는 여러 대 구성에서 `docker-compose.yml`의 etcd를 띄울 때만 필요합니다.

`build.gradle.kts`는 ZLink Framework `0.34.2`과 binding `1.26.0`을 사용합니다. 템플릿 디렉터리만으로 빌드할 수 있습니다.

## 코드 구성

- [server/app/src/main/kotlin/MyGame/server/Program.kt](server/app/src/main/kotlin/MyGame/server/Program.kt): 구성 이름(`single`, `session`, `room`, `api`)을 `when` 한 곳에서 나눕니다. 모르는 구성 이름이면 서버를 열지 않고 오류로 종료합니다.
- [server/app/src/main/kotlin/MyGame/server/Parts.kt](server/app/src/main/kotlin/MyGame/server/Parts.kt): 역할별 등록(`rooms`, `roomCalls`, `players`, `api`, `apiCalls`)을 한 대와 여러 대가 함께 씁니다.
- [server/app/src/main/kotlin/MyGame/server/PlayerSession.kt](server/app/src/main/kotlin/MyGame/server/PlayerSession.kt): 시작용 WebSocket STREAM 세션입니다.
- [server/app/src/main/kotlin/MyGame/server/PingHandler.kt](server/app/src/main/kotlin/MyGame/server/PingHandler.kt): 시작용 `api` ClientServer 요청 핸들러입니다.

## 한 대로 실행 (Docker 없음)

```bash
./run-server.sh
```

직접 실행:

```bash
./gradlew :server:app:run
```

시작하면 고른 구성, 저장소 종류, 등록한 역할, 여는 주소를 로그 한 줄로 찍습니다.

```text
Started layout=single store=in-memory roles=rooms,api,api-calls,players listeners=game=tcp://127.0.0.1:...,api=tcp://127.0.0.1:...,players=ws://0.0.0.0:7000
```

모르는 구성 이름을 주면 시작하지 않고 오류를 냅니다.

```bash
./gradlew :server:app:run --args="unknown"
```

## 여러 대로 실행

etcd 위치 저장소를 띄운 뒤(예: `docker compose up -d location`) `HOST_IP`를 지정해 같은 실행 파일로 각 구성을 실행합니다.

```bash
HOST_IP=127.0.0.1 ./gradlew :server:app:run --args="api"
HOST_IP=127.0.0.1 ./gradlew :server:app:run --args="room"
HOST_IP=127.0.0.1 ./gradlew :server:app:run --args="session"
```

`STREAM_BIND`(기본 `ws://0.0.0.0:7000`)와 `ETCD_ENDPOINT`(기본 `http://127.0.0.1:2379`)는 환경 변수로 바꿀 수 있습니다.

## 로컬 E2E (Docker 없음)

```bash
./run-e2e.sh
./run-e2e.sh --scenario connect
./run-e2e.sh --check-structure
```

`connect` 시나리오는 Docker 없이 한 대 서버를 띄우고, 공개 STREAM connector 연결, `api` 채널 `PingHandler` 호출, drain 및 정상 종료를 확인합니다.
