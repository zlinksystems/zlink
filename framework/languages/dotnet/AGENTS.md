# .NET Framework Guidelines

- `bindings/dotnet/`은 public API로만 사용한다.
- `System.Reflection`, `NonPublic`, `MethodInfo.Invoke`, private field access와 임의의
  `InternalsVisibleTo`로 binding 내부를 우회하지 않는다.
- 필요한 binding 기능이 public API에 없으면 reflection adapter를 만들지 않는다. 계약 근거를
  확인한 뒤 binding public API로 추가하고 Framework에서 직접 호출한다.
- wire 파일(생성 codec, schema, golden)은 이 저장소에 없다. 빌드·시험 전에 저장소 루트에서
  `bash scripts/wire/fetch-wire.sh`를 실행한다. `framework/runtime/wire/`에 풀리고 경로는
  `Directory.Build.props`의 `ZLinkWireDir` 한 곳에서 정한다.
