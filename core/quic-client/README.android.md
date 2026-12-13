# Android native QUIC client

Build on Linux or WSL with CMake, Ninja, Perl, make and NDK r27c
(`27.2.12479018`). The Linux x86_64 archive
(`https://dl.google.com/android/repository/android-ndk-r27c-linux.zip`) has
SHA-256 `59c2f6dc96743b5daf5d1626684640b20a6bd2b1d85b13156b90333741bad5cc`.

From the repository root in Linux or WSL:

```sh
ANDROID_NDK_ROOT=/path/to/android-ndk-r27c \
  bash core/quic-client/build-android.sh /path/to/build /path/to/package
```

The script builds API 26 Release libraries for `arm64-v8a` and `x86_64`.
It verifies and builds static OpenSSL 3.5.10 for each ABI. Set
`QUIC_OPENSSL_ARCHIVE` to the absolute path of a local archive to use it
as the source. The same SHA-256 check applies. The package contains
`include/zlink_quic_client.h` and `lib/<ABI>/libzlink_quic_client.so`, with
executables, the fixture CA and the CTest manifest in `tests/<ABI>`.
The build checks every library LOAD segment for 16 KiB alignment and
runs the shared C ABI symbol check. Applications supply a PEM CA file.

Build the Linux S1 fixture from the same checkout:

```sh
bash core/quic-client/build-v2-s1.sh "$PWD" /path/to/s1 /path/to/linux-openssl
```

On Windows, use SDK Manager to install `emulator` and
`system-images;android-35;google_apis_ps16k;x86_64`. Boot an AVD with
that image. Put the package on a Windows-accessible path, then run
the harness from Windows with Python 3.9 or later:

```powershell
python core/quic-client/run-v2-android.py --adb C:/path/to/platform-tools/adb.exe `
  --serial emulator-5554 --package D:/path/to/package --distro Ubuntu-24.04 `
  --wsl-address 172.18.0.2 --fixture /path/to/s1/core/bin/test_zlink_quic_v2_server
```

Use the WSL guest IPv4 reachable from Windows (see `hostname -I` in WSL).
The harness checks the emulator ABI and page size, pushes the native tests,
runs the CTest manifest, and runs the shared V2 vectors ten times. Each V2
trial creates a Windows loopback UDP relay. The emulator reaches that relay
through `10.0.2.2`, and the relay sends datagrams to the S1 listener in WSL.
The harness reports native exit status and tagged logcat output.
