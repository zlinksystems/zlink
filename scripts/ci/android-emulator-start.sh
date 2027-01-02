#!/usr/bin/env bash
# Starts a headless x86_64 Android emulator on a GitHub Linux runner and waits until it is ready
# to serve package manager commands.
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
# A package lookup can succeed before the installer accepts sessions. Exercise
# the installer without sending the APK or retrying the application's install.
ready_check='
for property in sys.boot_completed dev.bootcomplete init.svc.zygote init.svc.bootanim; do
  value=$(getprop "$property")
  case "$property:$value" in
    sys.boot_completed:1|dev.bootcomplete:1|init.svc.zygote:running) continue ;;
    init.svc.bootanim:running) ;;
    init.svc.bootanim:*) continue ;;
  esac
  echo "$property=$value"
  exit 1
done
case "$(cmd package path android)" in
  package:*) ;;
  *) echo "package path android unavailable"; exit 1 ;;
esac
session=$(cmd package install-create -r) || { echo "package install-create: $session"; exit 1; }
echo "$session"
'

session_pattern='^Success: created install session \[([0-9]+)\]$'
deadline=$((SECONDS + 300))
while (( SECONDS < deadline )); do
  remaining=$((deadline - SECONDS))
  if (( remaining <= 0 )); then break; fi
  if result=$(timeout "$((remaining < 15 ? remaining : 15))" adb shell "$ready_check" 2>&1); then
    result=${result//$'\r'/}
    if [[ $result =~ $session_pattern ]]; then
      # Never create more sessions if cleanup fails.
      session_id=${BASH_REMATCH[1]}
      if ! cleanup=$(timeout 15 adb shell cmd package install-abandon "$session_id" 2>&1) ||
        [[ ${cleanup//$'\r'/} != Success ]]; then
        echo "package install-abandon $session_id failed: $cleanup" >&2
        exit 1
      fi
      exit 0
    fi
  elif (( $? == 124 )); then
    result="adb shell timed out waiting for package readiness"
  fi
  sleep 1
done
echo "Android package service not ready within 300s: ${result:-no adb response}" >&2
tail -50 "${RUNNER_TEMP}/emulator.log"
exit 1
