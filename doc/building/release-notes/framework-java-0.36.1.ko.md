[English](./framework-java-0.36.1.md) | [한국어](./framework-java-0.36.1.ko.md)

# ZLink Java·Kotlin Framework 0.36.1 릴리스 노트

Framework 0.36.1은 Java binding 1.30.0과 Core 1.30.0을 사용합니다. 0.36.0에 수정 하나를 더한 패치 릴리스입니다.

## 0.35.x에서 올릴 때

- 0.35.x에서 올리면 [0.36.0 공개 API 변경](./framework-java-0.36.0.ko.md#공개-api-변경)(connector 메시지 크기 옵션 제거, #6793)을 따릅니다.

## 수정

- 고정 MeshNode RID claim이 정상 release wait(MeshNode §3.3) 안에 있으면, 미확인 게시 WARNING(스택 포함) 대신 INFO("Startup descriptor publication waits for the fixed RID release wait")로 남깁니다. Store가 확인하지 않은 게시는 그대로 WARNING입니다. (#401)

## 설치

```kotlin
dependencies {
    implementation("systems.zlink:zlink-framework-core:0.36.1")
    implementation("systems.zlink:zlink-http-client:0.36.1")
}
```

릴리스 태그는 [`framework-java/v0.36.1`](https://github.com/zlink-systems/zlink/releases/tag/framework-java%2Fv0.36.1)입니다.
