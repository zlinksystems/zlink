# Android native QUIC client

Build on Linux or WSL with CMake, Ninja, Perl, make, curl, unzip and the
Android NDK pinned in [build-android.sh](build-android.sh). The script owns
the NDK release, revision, URL and SHA-256; `--download-ndk` fetches and
verifies that archive, extracts it, and prints the two variables the build
reads.

From the repository root in Linux or WSL:

```sh
eval "$(bash core/quic-client/build-android.sh --download-ndk /path/to/ndk)"
export ANDROID_NDK_ARCHIVE ANDROID_NDK_ROOT
bash core/quic-client/build-android.sh /path/to/build /path/to/package
```

The script builds API 26 Release libraries for `arm64-v8a` and `x86_64`.
It verifies and builds the pinned static OpenSSL for each ABI. The OpenSSL builder reports the inputs with
`bash core/quic-client/build-openssl-linux.sh --print-inputs`. Set
`QUIC_OPENSSL_ARCHIVE` to the absolute path of a local archive to use it
as the source. The same SHA-256 check applies. The package contains
`include/zlink_quic_client.h` and `lib/<ABI>/libzlink_quic_client.so`, with
executables, the fixture CA and the CTest manifest in `tests/<ABI>`.
The build checks that every LOAD segment in the library and native test
executables has at least 16 KiB alignment. It runs the shared C ABI symbol
check on the library. Applications supply a PEM CA file.

Build the Linux Core fixture from the same checkout:

```sh
bash core/quic-client/build-interop-server.sh "$PWD" /path/to/server /path/to/linux-openssl
```

## Windows host and 16 KiB emulator

On Windows, use SDK Manager to install `emulator` and
`system-images;android-35;google_apis_ps16k;x86_64`. Boot an AVD with
that image. Put the package on a Windows-accessible path, then run
the harness from Windows with Python 3.9 or later:

```powershell
python core/quic-client/run-interop-android.py --adb C:/path/to/platform-tools/adb.exe `
  --serial emulator-5554 --package D:/path/to/package --distro Ubuntu-24.04 `
  --wsl-address 172.18.0.2 --fixture /path/to/server/core/bin/test_zlink_quic_interop_server `
  --fixture-address 10.0.2.2 --page-size 16384
```

Use the WSL guest IPv4 reachable from Windows (see `hostname -I` in WSL).
The harness selects the package ABI from ADB, checks the kernel page size,
and checks the CTest list against the build's test count before staging the
tests. It runs the native tests and ten interop trials and reports native exit
status and tagged logcat output. Both device types use the same Windows
UDP relay to reach the Core listener in WSL. The emulator reaches the relay
on the host loopback through `10.0.2.2`.

## USB arm64-v8a device with a 4 KiB kernel

1. Enable Developer options and USB debugging, connect the phone over USB,
   accept its authorization prompt, and copy its serial from `adb devices -l`.
2. Connect the phone to the same LAN as the Windows PC. Use `ipconfig` to
   find the IPv4 address of the PC interface on that LAN. Pass that address
   as `--fixture-address`, and keep using the WSL guest address for
   `--wsl-address`.
3. Choose a free UDP port on Windows. Allow inbound UDP to that port in
   Windows Defender Firewall on the active LAN profile, scoped to the
   local subnet. Pass the same port as `--relay-port`. If the relay receives
   no packets, check that the phone can reach the PC's LAN address and
   that the firewall rule covers the chosen port.

```powershell
python core/quic-client/run-interop-android.py --adb C:/path/to/platform-tools/adb.exe `
  --serial YOUR_DEVICE_SERIAL --package D:/path/to/package --distro Ubuntu-24.04 `
  --wsl-address 172.18.0.2 --fixture /path/to/server/core/bin/test_zlink_quic_interop_server `
  --device-mode --fixture-address 192.168.1.25 --relay-port 35426 --page-size 4096
```

This runs the 16 KiB-aligned arm64-v8a module on the device's 4 KiB
kernel. The x86_64 emulator run covers execution on a 16 KiB kernel.
