#!/usr/bin/env bash
# Starts a headless x86_64 Android emulator on a GitHub Linux runner and waits until it has booted.
set -euo pipefail
image='system-images;android-30;aosp_atd;x86_64'
tools="${ANDROID_HOME}/cmdline-tools/latest/bin"
export ANDROID_AVD_HOME="${RUNNER_TEMP}/avd"
mkdir -p "${ANDROID_AVD_HOME}"
echo 'KERNEL=="kvm", GROUP="kvm", MODE="0666", OPTIONS+="static_node=kvm"' \
  | sudo tee /etc/udev/rules.d/99-kvm.rules >/dev/null
sudo udevadm control --reload-rules
sudo udevadm trigger --name-match=kvm
(yes 2>/dev/null || true) | "${tools}/sdkmanager" --install emulator platform-tools "${image}" >/dev/null
echo no | "${tools}/avdmanager" create avd --force --name zlink --package "${image}"
echo "${ANDROID_HOME}/platform-tools" >> "${GITHUB_PATH}"
export PATH="${ANDROID_HOME}/platform-tools:${PATH}"
nohup "${ANDROID_HOME}/emulator/emulator" -avd zlink -no-window -no-audio -no-boot-anim \
  -no-snapshot -gpu swiftshader_indirect > "${RUNNER_TEMP}/emulator.log" 2>&1 &
if ! timeout 300 adb wait-for-device shell \
  'while [ "$(getprop sys.boot_completed)" != 1 ]; do sleep 1; done'; then
  tail -50 "${RUNNER_TEMP}/emulator.log"
  exit 1
fi
