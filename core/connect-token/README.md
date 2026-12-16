# UDP 접속 토큰 발급·열기 C ABI

`include/zlink_udp_issuer.h`는 2,048바이트 토큰을 발급하고 여는 C ABI다.
`src/netcode_token.c`는 netcode 1.02에서 필요한 토큰 코덱을 가져온다.
`src/token_crypto.c`는 OpenSSL Crypto로 난수를 만들고 XChaCha20-Poly1305를
처리한다. netcode 라이선스는 `NOTICE`에 있다.

```sh
cmake -S core/connect-token -B build-connect-token -DBUILD_SHARED_LIBS=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build-connect-token --config Release
ctest --test-dir build-connect-token -C Release --output-on-failure
cmake --install build-connect-token --config Release --prefix /path/to/prefix
```

설치한 공유 라이브러리는 `find_package(zlink_udp_issuer CONFIG)`와
`zlink::udp_issuer`로 연결한다. 빌드 트리에서 정적으로 연결하려면
`BUILD_SHARED_LIBS=OFF`를 설정한다. macOS 공유 라이브러리는 정적 OpenSSL
Crypto를 사용한다. 배포 빌드에서 시험 대상을 제외하려면
`ZLINK_CONNECT_TOKEN_BUILD_TESTS=OFF`를 설정한다.

레거시 UDP 트리의 `udp_issuer_layout` 시험은 netcode 원본과 토큰 구조체의
크기 및 필드 오프셋을 대조한다.
