[English](./framework-java-0.35.1.md) | [한국어](./framework-java-0.35.1.ko.md)

# ZLink Java·Kotlin Framework 0.35.1 릴리스 노트

Framework 0.35.1은 Java binding 1.27.0과 Core 1.27.0을 사용합니다.

## 검증 및 내부 정리

- 준비 유효시간이 지난 뒤 Actor Restore 요청이 도착하면 source Join이 `Unavailable`로 끝나는 동작을 결정적 시험으로 확인합니다. (#6572, #6573)
- 교차언어 시험 호스트의 Entry Spot Join 처리기를 복원했습니다. 운영 코드는 바뀌지 않습니다. (#6578)

## 설치

```kotlin
dependencies {
    implementation("systems.zlink:zlink-framework-core:0.35.1")
    implementation("systems.zlink:zlink-http-client:0.35.1")
}
```

릴리스 태그는 [`framework-java/v0.35.1`](https://github.com/zlink-systems/zlink/releases/tag/framework-java%2Fv0.35.1)입니다.
