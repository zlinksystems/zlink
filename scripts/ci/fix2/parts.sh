order=$(n StreamListenOrderTests)
member=$(n ActorLeaveStoreFailureTests CommittedJoinCallbackTests)
loops() { [ "$RUNNER_OS" = Linux ] && echo 50 || echo 20; }
# mutate <patch> <filter>: the fixed source with one rule removed
mutate() { git apply "scripts/ci/fix2/$1.patch" || { echo "@@MUTATE FAILED $1"; return; }; build "$1"; cell "$1" fail "$2"; git apply -R "scripts/ci/fix2/$1.patch"; }
case "$PART" in
  order-loop) build now; loop order "$(loops)" "$order" ;;
  order-revert) revert dn-monitor; cell order-revert fail "$order" ;;
  related-stream) build now; related stream "$(n Stream Session Listener Connector)" ;;
  member-now) build now; cell member pass "$member"; related member "$(n Actor Spot Join Leave Membership)" ;;
  member-loop) build now; loop member "$(loops)" "$member" ;;
  member-mut)
    revert dn-membership-src; cell member-revert fail "$member"; restore dn-membership-src
    for m in memory-first no-settle callback-fails-move left-first no-move-runs-callbacks deadline-ends-callback deadline-ends-commit; do mutate "m-$m" "$member"; done ;;
esac
