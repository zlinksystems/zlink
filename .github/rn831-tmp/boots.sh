# Boots a fresh emulator several times, runs the application each time and keeps the device log.
set +e
export RUNNER_TEMP ANDROID_HOME; export PATH="$ANDROID_HOME/platform-tools:$PATH"; ok=0; bad=0
for n in 1 2 3 4; do
  s=$(date +%s); bash scripts/ci/android-emulator-start.sh > /tmp/start.log 2>&1 || { echo "BOOT $n failed"; tail -20 /tmp/start.log; bad=$((bad+1)); continue; }
  echo "BOOT $n $(( $(date +%s)-s ))s uptime=$(adb shell cat /proc/uptime | cut -d' ' -f1) system_server=$(adb shell pidof system_server)"
  adb logcat -b all -v threadtime > /tmp/dev-$n.log 2>/dev/null & L=$!
  timeout 200 node framework/languages/node/test/react-native/run-android.js "$1" > /tmp/run-$n.log 2>&1; r=$?
  echo "BOOT $n APP rc=$r system_server=$(adb shell pidof system_server) $(grep -c '"ok":true' /tmp/run-$n.log)"; grep -E "^ZLINK_REACT|adb: failed" /tmp/run-$n.log | cut -c1-600
  if [ $r = 0 ]; then ok=$((ok+1)); else bad=$((bad+1)); adb shell getprop | grep -iE "boot|crash|init.svc.zygote|system_server"; adb shell df /data | tail -1; free -m | head -2
    sleep 5; echo "AGAIN $(adb install -r "$1" 2>&1 | tail -1)"
    echo "--- device log"; grep -nE "FATAL|WATCHDOG|Watchdog|system_server|PackageManager|PackageInstaller|installd|Zygote|DEBUG +:|lowmemory|lmkd|boot_progress|boot_completed|BOOT_COMPLETED|am_crash|Broken pipe" /tmp/dev-$n.log | grep -v " D \| V " | tail -130 | cut -c1-260; fi
  kill $L; adb emu kill >/dev/null 2>&1; for i in $(seq 30); do pgrep -f qemu-system >/dev/null || break; sleep 1; done; adb kill-server >/dev/null 2>&1
done
echo "RESULT boots ok=$ok bad=$bad"; [ $bad = 0 ]
