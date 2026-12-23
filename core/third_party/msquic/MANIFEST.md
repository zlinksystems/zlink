# MsQuic v2.6.5

| Item | Value |
| --- | --- |
| Upstream tag | [v2.6.5](https://github.com/microsoft/msquic/releases/tag/v2.6.5) |
| Upstream commit | `a184457bfdc955bf06591583e8b95e0c84267bcb` |
| Source archive | [v2.6.5 tar.gz](https://codeload.github.com/microsoft/msquic/tar.gz/refs/tags/v2.6.5) |
| Source archive SHA-256 | `9ebc4eeca8556cf2a4ea45584abaf6db4b776bb57572ed975cb7065e2f3635e3` |
| License | [MIT](LICENSE) |

The server uses external OpenSSL 3.5.0 or newer with
`QUIC_TLS_LIB=openssl` and `QUIC_USE_EXTERNAL_OPENSSL=ON`.
This configuration requires no upstream submodule.
The import excludes the entire upstream `submodules/` directory, including
OpenSSL, QuicTLS, clog, GoogleTest and XDP for Windows.

The checkout contains the patched sources. To refresh the import, verify the
pristine archive before extracting it and apply the patches in order from the
extracted source root with `patch -p1`.

1. [0001-disable-linux-recv-gro.patch](patches/0001-disable-linux-recv-gro.patch)
   clears only receive coalescing after Linux epoll datapath feature detection.
   SHA-256 `71c0a0feec49118fe3c5383eb32780adc1a3bf02caf789d3a39d3f007d53cd86`.
2. [0002-embed-in-zlink.patch](patches/0002-embed-in-zlink.patch)
   provides object targets for static embedding and uses Core's OpenSSL targets.
   SHA-256 `5f312dee257e7c6134fb36b6767155800eed23e0a2a2ebdba11e78f53e5cf763`.
3. [0003-use-winsock-without-xdp.patch](patches/0003-use-winsock-without-xdp.patch)
   uses the Windows Winsock datapath with raw stubs.
   SHA-256 `d25a78256e7416015174281bf7d1056d8c7d18415077be09f3f1aaf7d0ce73f0`.
4. [0004-use-partition-heaps-for-windows-receive.patch](patches/0004-use-partition-heaps-for-windows-receive.patch)
   allocates Windows receive pool buffers from a private heap per datapath partition.
   SHA-256 `4b2f051f4262fb94001c28d42a29c0f718bb1e12c7ed03aa1ce73998eca618e6`.
5. [0005-disable-windows-recv-uro.patch](patches/0005-disable-windows-recv-uro.patch)
   clears only receive coalescing after Windows datapath feature detection, so that
   a small datagram does not hold a 75 KB receive block.
   SHA-256 `61158f5f54d33ce79204719771363f62a51ea37d81dc2829c0ca80c5a004a2d3`.
